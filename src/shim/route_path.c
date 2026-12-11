#include "shim.h"
#include <assert.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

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

/* Per-revision response header commands live in one C-heap block freed when
 * the revision is disposed:
 *
 *   h2o_headers_command_t cmds[count + 1];  terminated by H2O_HEADERS_CMD_NULL
 *   h2o_headers_command_arg_t args[count];  one argument per command
 *   h2o_iovec_t names[count];               names that are not H2O tokens
 *   char bytes[];                           copied names and values */

static size_t header_commands_bytes_offset(size_t count) {
  return (count + 1) * sizeof(h2o_headers_command_t) +
         count * sizeof(h2o_headers_command_arg_t) +
         count * sizeof(h2o_iovec_t);
}

static size_t clj_h2o_header_commands_size(const clj_header_command_t *cmds,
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

static h2o_headers_command_t *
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
    commands[i] = (h2o_headers_command_t){.cmd = src->cmd,
                                          .args = &args[i],
                                          .num_args = 1,
                                          .when = H2O_HEADERS_CMD_WHEN_FINAL};
  }
  commands[count] = (h2o_headers_command_t){.cmd = H2O_HEADERS_CMD_NULL};
  return commands;
}

struct st_clj_headers_desc_t {
  _Atomic uint32_t refs;
  size_t count;
  clj_header_command_t *cmds;
  char *str_buf;
};

typedef struct st_clj_headers_rev_t {
  h2o_linklist_t link;
  h2o_headers_command_t *cmds;
  char *storage;
  uint32_t active_refs;
} clj_headers_rev_t;

typedef struct {
  clj_headers_rev_t *rev;
} clj_headers_rev_pin_t;

typedef struct st_clj_headers_worker_slot_t {
  h2o_context_t *ctx;
  clj_headers_rev_t *current;
  clj_headers_rev_t *prepared;
  h2o_linklist_t retiring;
  uint32_t retiring_count;
  h2o_timer_t reclaim_timer;
} clj_headers_worker_slot_t;

struct st_clj_headers_filter_t {
  h2o_filter_t super;
  clj_headers_desc_t *initial_desc;
};

static clj_headers_desc_t *retain_headers_desc(clj_headers_desc_t *desc) {
  if (desc != NULL)
    atomic_fetch_add_explicit(&desc->refs, 1, memory_order_relaxed);
  return desc;
}

void clj_headers_desc_release(clj_headers_desc_t *desc) {
  if (desc == NULL)
    return;
  if (atomic_fetch_sub_explicit(&desc->refs, 1, memory_order_acq_rel) == 1) {
    free(desc->cmds);
    free(desc->str_buf);
    free(desc);
  }
}

clj_headers_desc_t *
clj_headers_desc_create(const clj_header_command_t *cmds, size_t count) {
  if (count != 0 && cmds == NULL)
    return NULL;
  size_t str_bytes = 0;
  for (size_t i = 0; i < count; ++i) {
    const clj_header_command_t *src = &cmds[i];
    if (!header_command_supported(src->cmd) || src->name == NULL ||
        src->name_len == 0 || (src->value_len != 0 && src->value == NULL))
      return NULL;
    const h2o_token_t *token = h2o_lookup_token(src->name, src->name_len);
    if (token != NULL && h2o_headers_is_prohibited_name(token))
      return NULL;
    str_bytes += src->name_len + src->value_len;
  }

  clj_headers_desc_t *desc = calloc(1, sizeof(*desc));
  if (desc == NULL)
    return NULL;
  atomic_init(&desc->refs, 1);
  desc->count = count;
  if (count == 0)
    return desc;

  desc->cmds = calloc(count, sizeof(*desc->cmds));
  desc->str_buf = str_bytes != 0 ? malloc(str_bytes) : NULL;
  if (desc->cmds == NULL || (str_bytes != 0 && desc->str_buf == NULL)) {
    clj_headers_desc_release(desc);
    return NULL;
  }

  char *dst = desc->str_buf;
  for (size_t i = 0; i < count; ++i) {
    const clj_header_command_t *src = &cmds[i];
    char *name_dst = dst;
    memcpy(name_dst, src->name, src->name_len);
    dst += src->name_len;
    char *value_dst = dst;
    if (src->value_len != 0) {
      memcpy(value_dst, src->value, src->value_len);
      dst += src->value_len;
    }
    desc->cmds[i] = (clj_header_command_t){
        .cmd = src->cmd,
        .name = name_dst,
        .name_len = src->name_len,
        .value = src->value_len != 0 ? value_dst : "",
        .value_len = src->value_len,
    };
  }
  return desc;
}

static void dispose_headers_rev(clj_headers_rev_t *rev) {
  if (rev == NULL)
    return;
  free(rev->storage);
  free(rev);
}

static clj_headers_rev_t *
create_headers_rev(const clj_headers_desc_t *desc) {
  clj_headers_rev_t *rev = calloc(1, sizeof(*rev));
  if (rev == NULL)
    return NULL;
  if (desc == NULL || desc->count == 0)
    return rev;
  size_t storage_size = clj_h2o_header_commands_size(desc->cmds, desc->count);
  rev->storage = malloc(storage_size);
  if (rev->storage == NULL) {
    free(rev);
    return NULL;
  }
  rev->cmds =
      clj_h2o_header_commands_init(rev->storage, desc->cmds, desc->count);
  if (rev->cmds == NULL) {
    dispose_headers_rev(rev);
    return NULL;
  }
  return rev;
}

static void reclaim_headers_retiring(clj_headers_worker_slot_t *slot) {
  h2o_linklist_t *node = slot->retiring.next;
  while (node != &slot->retiring) {
    h2o_linklist_t *next = node->next;
    clj_headers_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_headers_rev_t, link, node);
    if (rev->active_refs == 0) {
      h2o_linklist_unlink(&rev->link);
      assert(slot->retiring_count > 0);
      --slot->retiring_count;
      dispose_headers_rev(rev);
    }
    node = next;
  }
}

static void on_headers_reclaim_timer(h2o_timer_t *timer) {
  clj_headers_worker_slot_t *slot =
      H2O_STRUCT_FROM_MEMBER(clj_headers_worker_slot_t, reclaim_timer, timer);
  reclaim_headers_retiring(slot);
  if (!h2o_linklist_is_empty(&slot->retiring)) {
    h2o_timer_link(slot->ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                   &slot->reclaim_timer);
  }
}

static void on_headers_rev_pin_dispose(void *ptr) {
  clj_headers_rev_pin_t *pin = ptr;
  if (pin->rev != NULL) {
    assert(pin->rev->active_refs > 0);
    --pin->rev->active_refs;
  }
}

static void clj_headers_on_setup_ostream(h2o_filter_t *super, h2o_req_t *req,
                                         h2o_ostream_t **slot_out) {
  clj_headers_filter_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_headers_filter_t, super, super);
  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(req->conn->ctx, &self->super);
  if (slot != NULL && slot->current != NULL && slot->current->cmds != NULL) {
    clj_headers_rev_t *rev = slot->current;
    /* Pin the revision on req->pool so header command string pointers stay
     * valid until the request finishes and req->pool clears. */
    clj_headers_rev_pin_t *pin = h2o_mem_alloc_shared(
        &req->pool, sizeof(*pin), on_headers_rev_pin_dispose);
    pin->rev = rev;
    ++rev->active_refs;
    for (h2o_headers_command_t *cmd = rev->cmds;
         cmd->cmd != H2O_HEADERS_CMD_NULL; ++cmd) {
      if (cmd->when != H2O_HEADERS_CMD_WHEN_EARLY)
        h2o_rewrite_headers(&req->pool, &req->res.headers, cmd);
    }
  }
  h2o_setup_next_ostream(req, slot_out);
}

static void clj_headers_on_context_init(h2o_filter_t *super,
                                        h2o_context_t *ctx) {
  clj_headers_filter_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_headers_filter_t, super, super);
  clj_headers_worker_slot_t *slot = calloc(1, sizeof(*slot));
  if (slot == NULL) {
    h2o_context_set_filter_context(ctx, &self->super, NULL);
    return;
  }
  slot->ctx = ctx;
  h2o_linklist_init_anchor(&slot->retiring);
  h2o_timer_init(&slot->reclaim_timer, on_headers_reclaim_timer);
  if (self->initial_desc != NULL && self->initial_desc->count > 0) {
    slot->current = create_headers_rev(self->initial_desc);
    if (slot->current == NULL) {
      free(slot);
      h2o_context_set_filter_context(ctx, &self->super, NULL);
      return;
    }
  }
  h2o_context_set_filter_context(ctx, &self->super, slot);
}

static void clj_headers_on_context_dispose(h2o_filter_t *super,
                                           h2o_context_t *ctx) {
  clj_headers_filter_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_headers_filter_t, super, super);
  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(ctx, &self->super);
  if (slot == NULL)
    return;
  h2o_timer_unlink(&slot->reclaim_timer);
  dispose_headers_rev(slot->prepared);
  slot->prepared = NULL;
  dispose_headers_rev(slot->current);
  slot->current = NULL;
  while (!h2o_linklist_is_empty(&slot->retiring)) {
    clj_headers_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_headers_rev_t, link, slot->retiring.next);
    h2o_linklist_unlink(&rev->link);
    dispose_headers_rev(rev);
  }
  slot->retiring_count = 0;
  free(slot);
  h2o_context_set_filter_context(ctx, &self->super, NULL);
}

static void clj_headers_on_filter_dispose(h2o_filter_t *super) {
  clj_headers_filter_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_headers_filter_t, super, super);
  clj_headers_desc_release(self->initial_desc);
  self->initial_desc = NULL;
}

typedef int (*headers_slot_visitor_fn)(clj_headers_worker_slot_t *slot);

static int visit_headers_slots(h2o_context_t *ctx,
                               headers_slot_visitor_fn visit) {
  h2o_globalconf_t *conf = ctx->globalconf;
  if (conf == NULL || conf->hosts == NULL)
    return 1;
  for (size_t i = 0; conf->hosts[i] != NULL; ++i) {
    h2o_hostconf_t *hostconf = conf->hosts[i];
    for (size_t j = 0; j < hostconf->paths.size; ++j) {
      h2o_pathconf_t *pathconf = hostconf->paths.entries[j];
      for (size_t k = 0; k < pathconf->_filters.size; ++k) {
        h2o_filter_t *filter = pathconf->_filters.entries[k];
        if (filter->on_setup_ostream != clj_headers_on_setup_ostream)
          continue;
        clj_headers_worker_slot_t *slot =
            h2o_context_get_filter_context(ctx, filter);
        if (!visit(slot))
          return 0;
      }
    }
  }
  return 1;
}

static int headers_slot_is_ready(clj_headers_worker_slot_t *slot) {
  return slot != NULL;
}

static int headers_slot_prepare_drain(clj_headers_worker_slot_t *slot) {
  if (slot == NULL)
    return 1;
  if (slot->prepared != NULL) {
    dispose_headers_rev(slot->prepared);
    slot->prepared = NULL;
  }
  reclaim_headers_retiring(slot);
  return 1;
}

static int headers_slot_is_drained(clj_headers_worker_slot_t *slot) {
  if (slot == NULL)
    return 1;
  reclaim_headers_retiring(slot);
  if (!h2o_linklist_is_empty(&slot->retiring))
    return 0;
  if (slot->current != NULL && slot->current->active_refs != 0)
    return 0;
  return 1;
}

int clj_headers_context_slots_ready(h2o_context_t *ctx) {
  return visit_headers_slots(ctx, headers_slot_is_ready);
}

void clj_headers_prepare_context_drain(h2o_context_t *ctx) {
  (void)visit_headers_slots(ctx, headers_slot_prepare_drain);
}

int clj_headers_context_drained(h2o_context_t *ctx) {
  return visit_headers_slots(ctx, headers_slot_is_drained);
}

clj_proxy_prepare_status_t
clj_headers_worker_prepare(h2o_context_t *ctx, clj_headers_filter_t *filter,
                           const clj_headers_desc_t *desc) {
  if (ctx == NULL || filter == NULL || desc == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(ctx, &filter->super);
  if (slot == NULL || slot->prepared != NULL)
    return CLJ_PROXY_PREPARE_ERR;
  reclaim_headers_retiring(slot);
  if (slot->retiring_count >= CLJ_MAX_RETIRING_REVS)
    return CLJ_PROXY_PREPARE_CAP_FULL;
  clj_headers_rev_t *cand = create_headers_rev(desc);
  if (cand == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  slot->prepared = cand;
  return CLJ_PROXY_PREPARE_OK;
}

void clj_headers_worker_publish(h2o_context_t *ctx,
                                clj_headers_filter_t *filter) {
  if (ctx == NULL || filter == NULL)
    return;
  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(ctx, &filter->super);
  if (slot == NULL || slot->prepared == NULL)
    return;
  clj_headers_rev_t *old = slot->current;
  slot->current = slot->prepared;
  slot->prepared = NULL;
  if (old != NULL) {
    h2o_linklist_insert(&slot->retiring, &old->link);
    ++slot->retiring_count;
    reclaim_headers_retiring(slot);
    if (!h2o_linklist_is_empty(&slot->retiring) &&
        !h2o_timer_is_linked(&slot->reclaim_timer)) {
      h2o_timer_link(ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                     &slot->reclaim_timer);
    }
  }
}

void clj_headers_worker_discard(h2o_context_t *ctx,
                                clj_headers_filter_t *filter) {
  if (ctx == NULL || filter == NULL)
    return;
  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(ctx, &filter->super);
  if (slot == NULL || slot->prepared == NULL)
    return;
  dispose_headers_rev(slot->prepared);
  slot->prepared = NULL;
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
  return clj_h2o_send_plain_response(req, 404, "Not Found",
                                     H2O_STRLIT("not found"), NULL, 0,
                                     h2o_iovec_init(NULL, 0));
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
                            clj_headers_desc_t *headers_desc,
                            const clj_h2o_flat_globalconf_t *flat,
                            int internal_only,
                            clj_headers_filter_t **out_headers_filter) {
  if (out_headers_filter != NULL)
    *out_headers_filter = NULL;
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
  if (headers_desc != NULL || out_headers_filter != NULL) {
    clj_headers_filter_t *filter = (clj_headers_filter_t *)h2o_create_filter(
        pathconf, sizeof(*filter));
    filter->super.on_context_init = clj_headers_on_context_init;
    filter->super.on_context_dispose = clj_headers_on_context_dispose;
    filter->super.dispose = clj_headers_on_filter_dispose;
    filter->super.on_setup_ostream = clj_headers_on_setup_ostream;
    filter->initial_desc = retain_headers_desc(headers_desc);
    if (out_headers_filter != NULL)
      *out_headers_filter = filter;
  }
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
  clj_route_log_cb cb =
      atomic_load_explicit(&logger->on_log, memory_order_acquire);
  if (cb == NULL)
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
  cb(&event);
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
  atomic_init(&logger->on_log, on_log);
  logger->route_index = route_index;
  logger->internal_only =
      pathconf->handlers.size > 0 &&
      is_internal_only_handler(pathconf->handlers.entries[0]);
  return logger;
}

void clj_h2o_route_logger_set_on_log(clj_route_logger_t *logger,
                                     clj_route_log_cb on_log) {
  if (logger == NULL)
    return;
  atomic_store_explicit(&logger->on_log, on_log, memory_order_release);
}

size_t clj_route_metrics_size(void) { return sizeof(clj_route_metrics_t); }

size_t clj_route_log_event_size(void) { return sizeof(clj_route_log_event_t); }
