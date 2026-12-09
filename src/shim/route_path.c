#include "shim.h"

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

/* h2o_create_filter puts each new filter first, so compression, registered
 * last, sets up its output stream before the header filter. The header
 * commands then see the content-encoding, vary and etag that compression
 * set. */
h2o_pathconf_t *
clj_h2o_register_route_path(h2o_hostconf_t *hostconf, const char *path,
                            h2o_headers_command_t *headers,
                            const clj_h2o_flat_globalconf_t *flat) {
  if (hostconf == NULL || path == NULL || flat == NULL)
    return NULL;
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, path, 0);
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
   is a relaxed atomic add with no JVM call. */
static void log_route_access(h2o_logger_t *super, h2o_req_t *req) {
  clj_route_logger_t *logger = (clj_route_logger_t *)super;
  _Atomic uint64_t *counters = logger->metrics->counters;
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_REQUESTS], 1,
                            memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[status_metric(req->res.status)], 1,
                            memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_BYTES_SENT],
                            req->bytes_sent, memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_REQ_BODY_BYTES_RECEIVED],
                            req->req_body_bytes_received, memory_order_relaxed);
  atomic_fetch_add_explicit(&counters[CLJ_ROUTE_METRIC_DURATION_NS],
                            request_duration_ns(req), memory_order_relaxed);
}

clj_route_logger_t *
clj_h2o_register_route_logger(h2o_pathconf_t *pathconf,
                              clj_route_metrics_t *metrics) {
  if (pathconf == NULL || metrics == NULL)
    return NULL;
  clj_route_logger_t *logger = (clj_route_logger_t *)h2o_create_logger(
      pathconf, sizeof(clj_route_logger_t));
  logger->super.log_access = log_route_access;
  logger->metrics = metrics;
  return logger;
}

size_t clj_route_metrics_size(void) { return sizeof(clj_route_metrics_t); }
