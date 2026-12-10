#include "shim.h"
#include <stddef.h>

_Static_assert(sizeof(clj_route_log_event_t) == 120,
               "FFM route log event size");
_Static_assert(offsetof(clj_route_log_event_t, authority) == 0,
               "FFM route log authority offset");
_Static_assert(offsetof(clj_route_log_event_t, method) == 16,
               "FFM route log method offset");
_Static_assert(offsetof(clj_route_log_event_t, original_path) == 32,
               "FFM route log original path offset");
_Static_assert(offsetof(clj_route_log_event_t, path) == 48,
               "FFM route log path offset");
_Static_assert(offsetof(clj_route_log_event_t, bytes_sent) == 64,
               "FFM route log bytes sent offset");
_Static_assert(offsetof(clj_route_log_event_t, req_body_bytes_received) == 72,
               "FFM route log req body bytes offset");
_Static_assert(offsetof(clj_route_log_event_t, upstream_bytes_sent) == 80,
               "FFM route log upstream sent offset");
_Static_assert(offsetof(clj_route_log_event_t, upstream_bytes_received) == 88,
               "FFM route log upstream received offset");
_Static_assert(offsetof(clj_route_log_event_t, duration_ns) == 96,
               "FFM route log duration offset");
_Static_assert(offsetof(clj_route_log_event_t, route_index) == 104,
               "FFM route log route index offset");
_Static_assert(offsetof(clj_route_log_event_t, status) == 108,
               "FFM route log status offset");
_Static_assert(offsetof(clj_route_log_event_t, http_version) == 112,
               "FFM route log http version offset");

/* Static header commands live in one block of storage that the caller
 * allocates for the life of the global configuration:
 *
 *   h2o_headers_command_t cmds[count + 1];  terminated by H2O_HEADERS_CMD_NULL
 *   h2o_headers_command_arg_t args[count];  one argument per command
 *   h2o_iovec_t names[count];               names that are not H2O tokens
 *   char bytes[];                           copied names and values
 *
 * headers.c does not free commands that h2o_headers_register takes, so the
 * block needs no H2O allocator. */

static size_t header_commands_bytes_offset(size_t count) {
  return (count + 1) * sizeof(h2o_headers_command_t) +
         count * sizeof(h2o_headers_command_arg_t) +
         count * sizeof(h2o_iovec_t);
}

size_t clj_h2o_header_commands_size(const clj_header_command_t *cmds,
                                    size_t count) {
  size_t size = header_commands_bytes_offset(count);
  for (size_t i = 0; i < count; ++i)
    size += cmds[i].name_len + cmds[i].value_len;
  return size;
}

static int header_command_supported(int32_t cmd) {
  return cmd == H2O_HEADERS_CMD_ADD || cmd == H2O_HEADERS_CMD_MERGE ||
         cmd == H2O_HEADERS_CMD_SET || cmd == H2O_HEADERS_CMD_UNSET;
}

h2o_headers_command_t *
clj_h2o_header_commands_init(char *storage, const clj_header_command_t *cmds,
                             size_t count) {
  if (storage == NULL || (count != 0 && cmds == NULL))
    return NULL;
  h2o_headers_command_t *commands = (h2o_headers_command_t *)storage;
  h2o_headers_command_arg_t *args =
      (h2o_headers_command_arg_t *)(commands + count + 1);
  h2o_iovec_t *names = (h2o_iovec_t *)(args + count);
  char *bytes = storage + header_commands_bytes_offset(count);

  for (size_t i = 0; i < count; ++i) {
    const clj_header_command_t *src = &cmds[i];
    if (!header_command_supported(src->cmd) || src->name_len == 0)
      return NULL;
    char *name = bytes;
    memcpy(name, src->name, src->name_len);
    bytes += src->name_len;
    char *value = bytes;
    if (src->value_len != 0)
      memcpy(value, src->value, src->value_len);
    bytes += src->value_len;

    /* headers_util.c compares a token name by address and any other name by
       bytes, as copy_headers_to_response adds them */
    const h2o_token_t *token = h2o_lookup_token(name, src->name_len);
    if (token != NULL) {
      if (h2o_headers_is_prohibited_name(token))
        return NULL;
      args[i].name = (h2o_iovec_t *)&token->buf;
    } else {
      names[i] = h2o_iovec_init(name, src->name_len);
      args[i].name = &names[i];
    }
    args[i].value = h2o_iovec_init(value, src->value_len);
    /* WHEN_FINAL keeps h2o_headers_register from adding its early-hints
       handler in front of the route's handler */
    commands[i] = (h2o_headers_command_t){.cmd = src->cmd,
                                          .args = &args[i],
                                          .num_args = 1,
                                          .when = H2O_HEADERS_CMD_WHEN_FINAL};
  }
  commands[count] = (h2o_headers_command_t){.cmd = H2O_HEADERS_CMD_NULL};
  return commands;
}

static int is_external_request(const h2o_req_t *req) {
  return req->conn == NULL || req->conn->ctx == NULL ||
         req->conn->ctx->globalconf == NULL ||
         req->remaining_reprocesses ==
             req->conn->ctx->globalconf->max_reprocesses;
}

/* Reject direct external requests on `:internal? true` routes immediately on
 * headers, without buffering uploads or sending 100 Continue, while allowing
 * requests that entered via h2o_reprocess_request, which decrements
 * remaining_reprocesses below max_reprocesses. */
static int internal_only_on_req(h2o_handler_t *self, h2o_req_t *req) {
  (void)self;
  if (!is_external_request(req))
    return -1;
  if (req->hostconf != NULL)
    h2o_req_bind_conf(req, req->hostconf, &req->hostconf->fallback_path);
  static h2o_generator_t generator = {NULL, NULL};
  static const char body_str[] = "not found";
  h2o_iovec_t body = h2o_iovec_init(body_str, sizeof(body_str) - 1);
  int allows_body = !h2o_memis(req->input.method.base, req->input.method.len,
                               H2O_STRLIT("HEAD"));
  req->res.status = 404;
  req->res.reason = "Not Found";
  req->res.content_length = body.len;
  req->compress_hint = H2O_COMPRESS_HINT_DISABLE;
  memset(&req->res.headers, 0, sizeof(req->res.headers));
  h2o_add_header(&req->pool, &req->res.headers, H2O_TOKEN_CONTENT_TYPE, NULL,
                 H2O_STRLIT("text/plain; charset=utf-8"));
  if (req->proceed_req != NULL && req->version < 0x200)
    req->http1_is_persistent = 0;
  h2o_start_response(req, &generator);
  if (req->proceed_req != NULL) {
    if (req->version < 0x200) {
      req->http1_is_persistent = 0;
      req->proceed_req(req, "request body discarded");
    } else if (req->version < 0x300) {
      req->proceed_req(req, h2o_httpclient_error_is_eos);
    }
  }
  h2o_send(req, allows_body ? &body : NULL, allows_body ? 1 : 0,
           H2O_SEND_STATE_FINAL);
  return 0;
}

static int is_internal_only_handler(const h2o_handler_t *handler) {
  return handler != NULL && handler->on_req == internal_only_on_req;
}

/* Skip the route's response filters (compression and :headers) for any
 * external request that fails in libh2o before internal_only_on_req runs. */
static void internal_only_filter_setup(h2o_filter_t *self, h2o_req_t *req,
                                       h2o_ostream_t **slot) {
  (void)self;
  if (is_external_request(req)) {
    req->_next_filter_index = req->num_filters;
    return;
  }
  h2o_setup_next_ostream(req, slot);
}

/* h2o_create_filter puts each new filter first, so compression, registered
 * after headers, sets up its output stream before the header filter. On an
 * internal-only route, internal_only_filter_setup is registered last so it
 * sits at index 0 and suppresses later filters for external requests. */
h2o_pathconf_t *
clj_h2o_register_route_path(h2o_hostconf_t *hostconf, const char *path,
                            h2o_headers_command_t *headers,
                            const clj_h2o_flat_globalconf_t *flat,
                            int internal_only) {
  if (hostconf == NULL || path == NULL || flat == NULL)
    return NULL;
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, path, 0);
  if (internal_only) {
    h2o_handler_t *handler =
        h2o_create_handler(pathconf, sizeof(h2o_handler_t));
    handler->on_req = internal_only_on_req;
    handler->supports_request_streaming = 1;
    handler->handles_expect = 1;
  }
  if (headers != NULL)
    h2o_headers_register(pathconf, headers);
  if (flat->has_compress_args) {
    h2o_compress_args_t comp = {
        .min_size = flat->compress_args_mine_size,
        .gzip = {.quality = flat->compress_args_gzip_quality},
        .brotli = {.quality = flat->compress_args_brotli_quality},
        .zstd = {.quality = flat->compress_args_zstd_quality},
    };
    h2o_compress_register(pathconf, &comp);
  }
  if (internal_only) {
    h2o_filter_t *filter = h2o_create_filter(pathconf, sizeof(h2o_filter_t));
    filter->on_setup_ostream = internal_only_filter_setup;
  }
  return pathconf;
}

static clj_route_metric_t status_metric(int status) {
  if (status < 100 || status > 599)
    return CLJ_ROUTE_METRIC_STATUS_OTHER;
  return (clj_route_metric_t)(CLJ_ROUTE_METRIC_STATUS_1XX + status / 100 - 1);
}

static uint64_t request_duration_ns(h2o_req_t *req) {
  struct timeval *begin = &req->timestamps.request_begin_at;
  if (h2o_timeval_is_null(begin))
    return 0;
  /* An aborted exchange has no response_end_at. Fall back to the loop time
     of this turn when H2O disposes the request. */
  struct timeval end = req->timestamps.response_end_at;
  if (h2o_timeval_is_null(&end))
    end = h2o_gettimeofday(req->conn->ctx->loop);
  int64_t usec = h2o_timeval_subtract(begin, &end);
  return usec > 0 ? (uint64_t)usec * 1000 : 0;
}

/* Runs on the worker loop in h2o_dispose_request, before req->pool is
   freed. Workers of one generation add to the same counters, so every update
   is a relaxed atomic add. Only a route with a log callback calls the JVM. */
static void log_route_access(h2o_logger_t *super, h2o_req_t *req) {
  clj_route_logger_t *logger = (clj_route_logger_t *)super;
  if (logger->internal_only && is_external_request(req))
    return;
  _Atomic uint64_t *counters = logger->metrics->counters;
  uint64_t duration_ns = request_duration_ns(req);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_REQUESTS], 1,
                            memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[status_metric(req->res.status)], 1,
                            memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_BYTES_SENT],
                            req->bytes_sent, memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_REQ_BODY_BYTES_RECEIVED],
                            req->req_body_bytes_received, memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_DURATION_NS],
                            duration_ns, memory_order_relaxed);
  if (logger->on_log == NULL)
    return;
  clj_route_log_event_t event = {
      .authority = req->input.authority,
      .method = req->input.method,
      .original_path = req->input.path,
      .path = req->path,
      .bytes_sent = req->bytes_sent,
      .req_body_bytes_received = req->req_body_bytes_received,
      .upstream_bytes_sent = req->proxy_stats.bytes_written.total,
      .upstream_bytes_received = req->proxy_stats.bytes_read.total,
      .duration_ns = duration_ns,
      .route_index = logger->route_index,
      .status = req->res.status,
      .http_version = req->version,
  };
  logger->on_log(&event);
}

clj_route_logger_t *
clj_h2o_register_route_logger(h2o_pathconf_t *pathconf,
                              clj_route_metrics_t *metrics,
                              uint32_t route_index, clj_route_log_cb on_log) {
  if (pathconf == NULL || metrics == NULL)
    return NULL;
  clj_route_logger_t *logger = (clj_route_logger_t *)h2o_create_logger(
      pathconf, sizeof(clj_route_logger_t));
  logger->super.log_access = log_route_access;
  logger->metrics = metrics;
  logger->on_log = on_log;
  logger->route_index = route_index;
  logger->internal_only =
      pathconf->handlers.size > 0 &&
      is_internal_only_handler(pathconf->handlers.entries[0]);
  return logger;
}

size_t clj_route_metrics_size(void) { return sizeof(clj_route_metrics_t); }

size_t clj_route_log_event_size(void) { return sizeof(clj_route_log_event_t); }
