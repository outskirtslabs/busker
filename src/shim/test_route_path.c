/* Check the header commands, filter order, request counters and log callback
   of a route path. */
#include "route_path.c"
#include "proxy.c"
#include "shim.c"
#include "client.c"
#include <pthread.h>

#define CHECK(condition)                                                       \
  do {                                                                         \
    if (!(condition)) {                                                        \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);          \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

#define COMMAND(c, n, v)                                                       \
  (clj_header_command_t) {                                                     \
    .cmd = (c), .name = (n), .name_len = strlen(n), .value = (v),              \
    .value_len = strlen(v)                                                     \
  }

static h2o_headers_command_t *init_commands(const clj_header_command_t *cmds,
                                            size_t count) {
  char *storage = aligned_alloc(
      16, (clj_h2o_header_commands_size(cmds, count) + 15) & ~(size_t)15);
  CHECK(storage != NULL);
  return clj_h2o_header_commands_init(storage, cmds, count);
}

static int header_value_is(h2o_headers_t *headers, const char *name,
                           const char *value) {
  ssize_t index = h2o_find_header_by_str(headers, name, strlen(name), -1);
  return index != -1 &&
         h2o_memis(headers->entries[index].value.base,
                   headers->entries[index].value.len, value, strlen(value));
}

static void test_rejects_commands(void) {
  const char *prohibited[] = {"connection", "content-length",
                              "transfer-encoding", "date", "server"};
  for (size_t i = 0; i < sizeof(prohibited) / sizeof(prohibited[0]); ++i) {
    clj_header_command_t cmd = COMMAND(H2O_HEADERS_CMD_SET, prohibited[i], "x");
    char storage[256] __attribute__((aligned(16)));
    CHECK(clj_h2o_header_commands_size(&cmd, 1) <= sizeof(storage));
    CHECK(clj_h2o_header_commands_init(storage, &cmd, 1) == NULL);
  }
  char storage[256] __attribute__((aligned(16)));
  clj_header_command_t empty = COMMAND(H2O_HEADERS_CMD_SET, "", "x");
  CHECK(clj_h2o_header_commands_init(storage, &empty, 1) == NULL);
  clj_header_command_t cookie = COMMAND(H2O_HEADERS_CMD_COOKIE_UNSET, "a", "");
  CHECK(clj_h2o_header_commands_init(storage, &cookie, 1) == NULL);
}

static void test_rewrites_headers(void) {
  clj_header_command_t cmds[] = {
      COMMAND(H2O_HEADERS_CMD_UNSET, "x-powered-by", ""),
      COMMAND(H2O_HEADERS_CMD_SET, "x-frame-options", "DENY"),
      COMMAND(H2O_HEADERS_CMD_SET, "cache-control", "no-store"),
      COMMAND(H2O_HEADERS_CMD_ADD, "link", "</a.css>; rel=preload"),
      COMMAND(H2O_HEADERS_CMD_MERGE, "vary", "origin"),
  };
  h2o_headers_command_t *commands = init_commands(cmds, 5);
  CHECK(commands != NULL);
  CHECK(commands[5].cmd == H2O_HEADERS_CMD_NULL);
  for (size_t i = 0; i < 5; ++i)
    CHECK(commands[i].when == H2O_HEADERS_CMD_WHEN_FINAL);

  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  h2o_headers_t headers = {NULL};
  /* As copy_headers_to_response adds them: a token name by its token */
  h2o_add_header_by_str(&pool, &headers, H2O_STRLIT("x-powered-by"), 1, NULL,
                        H2O_STRLIT("app"));
  h2o_add_header_by_str(&pool, &headers, H2O_STRLIT("x-frame-options"), 1, NULL,
                        H2O_STRLIT("SAMEORIGIN"));
  h2o_add_header(&pool, &headers, H2O_TOKEN_CACHE_CONTROL, NULL,
                 H2O_STRLIT("max-age=60"));
  h2o_add_header(&pool, &headers, H2O_TOKEN_VARY, NULL,
                 H2O_STRLIT("accept-encoding"));
  for (h2o_headers_command_t *cmd = commands; cmd->cmd != H2O_HEADERS_CMD_NULL;
       ++cmd)
    h2o_rewrite_headers(&pool, &headers, cmd);

  CHECK(h2o_find_header_by_str(&headers, H2O_STRLIT("x-powered-by"), -1) == -1);
  CHECK(header_value_is(&headers, "x-frame-options", "DENY"));
  CHECK(h2o_find_header_by_str(
            &headers, H2O_STRLIT("x-frame-options"),
            h2o_find_header_by_str(&headers, H2O_STRLIT("x-frame-options"),
                                   -1)) == -1);
  CHECK(header_value_is(&headers, "cache-control", "no-store"));
  CHECK(header_value_is(&headers, "link", "</a.css>; rel=preload"));
  CHECK(header_value_is(&headers, "vary", "accept-encoding, origin"));
  CHECK(headers.size == 4);
  h2o_mem_clear_pool(&pool);
  free(commands);
}

static int ok_request(clj_req_ctx_t *ctx) {
  (void)ctx;
  return CLJ_HANDLER_OK;
}

static void test_registers_route_path(void) {
  h2o_globalconf_t globalconf;
  h2o_config_init(&globalconf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &globalconf, h2o_iovec_init(H2O_STRLIT("example.com")), 65535);
  clj_h2o_flat_globalconf_t flat = {.has_compress_args = 1,
                                    .compress_args_mine_size = 100,
                                    .compress_args_gzip_quality = 1,
                                    .compress_args_brotli_quality = 1,
                                    .compress_args_zstd_quality = 3};
  clj_header_command_t cmd = COMMAND(H2O_HEADERS_CMD_ADD, "link", "</a>");
  clj_headers_desc_t *desc = clj_headers_desc_create(&cmd, 1);
  CHECK(desc != NULL);

  clj_headers_filter_t *filter = NULL;
  h2o_pathconf_t *pathconf =
      clj_h2o_register_route_path(hostconf, "/app", desc, &flat, 0, &filter);
  CHECK(pathconf != NULL);
  CHECK(filter != NULL);
  CHECK(pathconf->handlers.size == 0);
  CHECK(pathconf->_filters.size == 2);
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t *logger =
      clj_h2o_register_route_logger(pathconf, &metrics, 3, NULL);
  CHECK(logger != NULL);
  CHECK(atomic_load(&logger->on_log) == NULL);
  CHECK(pathconf->_loggers.size == 1);
  CHECK(pathconf->_loggers.entries[0] == &logger->super);
  clj_h2o_handler_t *handler =
      clj_h2o_create_handler(pathconf, 3, ok_request, NULL);
  CHECK(handler != NULL);
  CHECK(pathconf->handlers.size == 1);
  CHECK(pathconf->handlers.entries[0] == &handler->super);
  CHECK(handler->route_index == 3);

  clj_headers_filter_t *empty_filter = NULL;
  h2o_pathconf_t *empty_hdr_path = clj_h2o_register_route_path(
      hostconf, "/empty-hdr", NULL, &flat, 0, &empty_filter);
  CHECK(empty_hdr_path != NULL);
  CHECK(empty_filter != NULL);
  CHECK(empty_hdr_path->_filters.size == 2);

  h2o_pathconf_t *plain =
      clj_h2o_register_route_path(hostconf, "/plain", NULL, &flat, 0, NULL);
  CHECK(plain->_filters.size == 1);
  flat.has_compress_args = 0;
  CHECK(clj_h2o_register_route_path(hostconf, "/none", NULL, &flat, 0, NULL)
            ->_filters.size == 0);
  clj_headers_desc_release(desc);
  h2o_config_dispose(&globalconf);
}

typedef struct {
  h2o_ostream_t super;
  int calls;
  int status;
  h2o_send_state_t state;
  char body[64];
  size_t body_len;
} capture_ostream_t;

static void capture_do_send(h2o_ostream_t *super, h2o_req_t *req,
                            h2o_sendvec_t *inbufs, size_t inbufcnt,
                            h2o_send_state_t state) {
  capture_ostream_t *out = (capture_ostream_t *)super;
  out->calls++;
  out->status = req->res.status;
  out->state = state;
  out->body_len = 0;
  for (size_t i = 0; i < inbufcnt; ++i) {
    CHECK(inbufs[i].callbacks->read_ == &h2o_sendvec_read_raw);
    CHECK(out->body_len + inbufs[i].len < sizeof(out->body));
    memcpy(out->body + out->body_len, inbufs[i].raw, inbufs[i].len);
    out->body_len += inbufs[i].len;
  }
  out->body[out->body_len] = '\0';
}

static int proceed_calls;
static const char *last_proceed_err;

static void record_proceed_req(h2o_req_t *req, const char *errstr) {
  (void)req;
  proceed_calls++;
  last_proceed_err = errstr;
}

static void test_internal_only_handler(void) {
  h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_hostconf_t *host = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("pool.internal")), 65535);
  clj_h2o_flat_globalconf_t flat = {0};

  clj_header_command_t header_spec = {
      .cmd = H2O_HEADERS_CMD_SET,
      .name = "x-internal",
      .name_len = strlen("x-internal"),
      .value = "secret",
      .value_len = strlen("secret"),
  };
  clj_headers_desc_t *hdr_desc = clj_headers_desc_create(&header_spec, 1);
  CHECK(hdr_desc != NULL);
  clj_route_metrics_t route_metrics = {0};
  clj_headers_filter_t *ring_filter = NULL;

  h2o_pathconf_t *ring_path = clj_h2o_register_route_path(
      host, "/handler", hdr_desc, &flat, 1, &ring_filter);
  CHECK(ring_path != NULL);
  CHECK(ring_filter != NULL);
  CHECK(clj_h2o_register_route_logger(ring_path, &route_metrics, 0, NULL) !=
        NULL);
  CHECK(ring_path->handlers.size == 1);
  CHECK(ring_path->handlers.entries[0]->on_req == internal_only_on_req);
  CHECK(ring_path->handlers.entries[0]->supports_request_streaming == 1);
  CHECK(ring_path->handlers.entries[0]->handles_expect == 1);
  CHECK(ring_path->_filters.size == 2);
  clj_h2o_handler_t *ring_handler =
      clj_h2o_create_handler(ring_path, 0, ok_request, NULL);
  CHECK(ring_handler != NULL);
  CHECK(ring_path->handlers.size == 2);
  CHECK(ring_path->handlers.entries[1] == &ring_handler->super);
  CHECK(path_has_ring_handler(ring_path));
  CHECK(path_handles_expect(ring_path));

  clj_route_metrics_t proxy_metrics = {0};
  clj_headers_filter_t *proxy_filter = NULL;
  h2o_pathconf_t *proxy_path = clj_h2o_register_route_path(
      host, "/proxy", NULL, &flat, 1, &proxy_filter);
  CHECK(proxy_path != NULL);
  CHECK(proxy_filter != NULL);
  CHECK(clj_h2o_register_route_logger(proxy_path, &proxy_metrics, 1, NULL) !=
        NULL);
  const char *urls[] = {"http://127.0.0.1:9000"};
  uint32_t weights[] = {1};
  clj_proxy_route_t route = {
      .timeouts = {.connect_timeout = 1000,
                   .first_byte_timeout = 1000,
                   .io_timeout = 1000,
                   .keepalive_timeout = 1000,
                   .max_buffer_size = 65536},
      .target_urls = urls,
      .target_weights = weights,
      .target_count = 1,
      .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN,
  };
  CHECK(clj_proxy_register(proxy_path, &route, NULL) != NULL);
  CHECK(proxy_path->handlers.size == 2);
  CHECK(proxy_path->handlers.entries[0]->on_req == internal_only_on_req);
  CHECK(!path_has_ring_handler(proxy_path));
  CHECK(!path_handles_expect(proxy_path));

  h2o_evloop_t *loop = h2o_evloop_create();
  h2o_context_t context;
  h2o_context_init(&context, loop, &conf);
  h2o_conn_t conn = {.ctx = &context};

  h2o_req_t external_req;
  h2o_init_request(&external_req, &conn, NULL);
  h2o_req_bind_conf(&external_req, host, ring_path);
  CHECK(external_req.num_filters == 2);
  CHECK(external_req.num_loggers == 1);
  external_req.version = 0x101;
  external_req.http1_is_persistent = 1;
  external_req.proceed_req = record_proceed_req;
  external_req.input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  capture_ostream_t out = {.super = {.do_send = capture_do_send}};
  external_req._ostr_top = &out.super;
  proceed_calls = 0;
  last_proceed_err = NULL;
  CHECK(external_req.remaining_reprocesses == conf.max_reprocesses);
  CHECK(ring_path->handlers.entries[0]->on_req(
            ring_path->handlers.entries[0], &external_req) == 0);
  CHECK(external_req.pathconf == &host->fallback_path);
  CHECK(external_req.num_filters == 0);
  CHECK(external_req.num_loggers == 0);
  CHECK(external_req.http1_is_persistent == 0);
  CHECK(proceed_calls == 1);
  CHECK(last_proceed_err != NULL);
  CHECK(out.calls == 1);
  CHECK(out.status == 404);
  CHECK(out.state == H2O_SEND_STATE_FINAL);
  CHECK(strcmp(out.body, "not found") == 0);
  h2o_dispose_request(&external_req);
  CHECK(atomic_load(&route_metrics.counters[CLJ_ROUTE_METRIC_REQUESTS]) == 0);

  /* HTTP/2 external upload receives 404 immediately and ends via EOS. */
  h2o_req_t external_h2;
  h2o_init_request(&external_h2, &conn, NULL);
  h2o_req_bind_conf(&external_h2, host, ring_path);
  external_h2.version = 0x200;
  external_h2.proceed_req = record_proceed_req;
  external_h2.input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  out = (capture_ostream_t){.super = {.do_send = capture_do_send}};
  external_h2._ostr_top = &out.super;
  proceed_calls = 0;
  last_proceed_err = NULL;
  CHECK(ring_path->handlers.entries[0]->on_req(
            ring_path->handlers.entries[0], &external_h2) == 0);
  CHECK(proceed_calls == 1);
  CHECK(last_proceed_err == h2o_httpclient_error_is_eos);
  CHECK(out.status == 404);
  h2o_dispose_request(&external_h2);

  /* Early protocol error before on_req still skips filters and route logger. */
  h2o_req_t early_err;
  h2o_init_request(&early_err, &conn, NULL);
  h2o_req_bind_conf(&early_err, host, ring_path);
  early_err.input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  out = (capture_ostream_t){.super = {.do_send = capture_do_send}};
  early_err._ostr_top = &out.super;
  h2o_send_error_400(&early_err, "Bad Request", "broken chunked-encoding", 0);
  CHECK(out.status == 400);
  CHECK(h2o_find_header_by_str(&early_err.res.headers, H2O_STRLIT("x-internal"),
                               -1) == -1);
  h2o_dispose_request(&early_err);
  CHECK(atomic_load(&route_metrics.counters[CLJ_ROUTE_METRIC_REQUESTS]) == 0);

  /* Reprocessed internal request passes the guard, runs filters, and logs. */
  h2o_req_t reprocessed_req;
  h2o_init_request(&reprocessed_req, &conn, NULL);
  h2o_req_bind_conf(&reprocessed_req, host, ring_path);
  reprocessed_req.input.method = h2o_iovec_init(H2O_STRLIT("GET"));
  out = (capture_ostream_t){.super = {.do_send = capture_do_send}};
  reprocessed_req._ostr_top = &out.super;
  reprocessed_req.remaining_reprocesses = conf.max_reprocesses - 1;
  CHECK(ring_path->handlers.entries[0]->on_req(
            ring_path->handlers.entries[0], &reprocessed_req) == -1);
  CHECK(out.calls == 0);
  h2o_send_error_400(&reprocessed_req, "Bad Request", "internal", 0);
  CHECK(h2o_find_header_by_str(&reprocessed_req.res.headers,
                               H2O_STRLIT("x-internal"), -1) != -1);
  h2o_dispose_request(&reprocessed_req);
  CHECK(atomic_load(&route_metrics.counters[CLJ_ROUTE_METRIC_REQUESTS]) == 1);

  clj_headers_desc_release(hdr_desc);
  CHECK(clj_proxy_context_dispose(&context) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

static h2o_req_t *fake_request(h2o_conn_t *conn, int status,
                               uint64_t bytes_sent, size_t body_received,
                               int64_t duration_usec) {
  h2o_req_t *req = calloc(1, sizeof(h2o_req_t));
  CHECK(req != NULL);
  req->conn = conn;
  req->res.status = status;
  req->bytes_sent = bytes_sent;
  req->req_body_bytes_received = body_received;
  req->timestamps.request_begin_at = (struct timeval){.tv_sec = 1000};
  if (duration_usec >= 0)
    req->timestamps.response_end_at =
        (struct timeval){.tv_sec = 1000 + duration_usec / 1000000,
                         .tv_usec = duration_usec % 1000000};
  return req;
}

static void log_request(clj_route_logger_t *logger, h2o_req_t *req) {
  logger->super.log_access(&logger->super, req);
  free(req);
}

static uint64_t counter(clj_route_metrics_t *metrics, clj_route_metric_t m) {
  return atomic_load(&metrics->counters[m]);
}

static void test_counts_requests(h2o_conn_t *conn) {
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t logger = {.super = {.log_access = log_route_access},
                               .metrics = &metrics};
  log_request(&logger, fake_request(conn, 200, 10, 0, 1500));
  log_request(&logger, fake_request(conn, 204, 0, 7, 500));
  log_request(&logger, fake_request(conn, 103, 0, 0, 0));
  log_request(&logger, fake_request(conn, 301, 0, 0, 0));
  log_request(&logger, fake_request(conn, 404, 5, 0, 0));
  log_request(&logger, fake_request(conn, 503, 3, 0, 0));
  log_request(&logger, fake_request(conn, 0, 0, 2, 0));
  log_request(&logger, fake_request(conn, 999, 0, 0, 0));

  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQUESTS) == 8);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_1XX) == 1);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_2XX) == 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_3XX) == 1);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_4XX) == 1);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_5XX) == 1);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_OTHER) == 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_BYTES_SENT) == 18);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQ_BODY_BYTES_RECEIVED) == 9);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_DURATION_NS) == 2000000);
}

static void test_duration_without_response_end(h2o_conn_t *conn) {
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t logger = {.super = {.log_access = log_route_access},
                               .metrics = &metrics};
  struct timeval now = h2o_gettimeofday(conn->ctx->loop);
  h2o_req_t *req = fake_request(conn, 0, 0, 0, -1);
  req->timestamps.request_begin_at =
      (struct timeval){.tv_sec = now.tv_sec - 2, .tv_usec = now.tv_usec};
  log_request(&logger, req);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_DURATION_NS) == 2000000000ULL);

  log_request(&logger, (h2o_req_t *)calloc(1, sizeof(h2o_req_t)));
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQUESTS) == 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_DURATION_NS) == 2000000000ULL);
}

static struct {
  int calls;
  clj_route_log_event_t event;
  char authority[32], method[16], original_path[32], path[32];
} logged;

static void copy_text(char *dst, size_t size, h2o_iovec_t src) {
  CHECK(src.len < size);
  if (src.len != 0)
    memcpy(dst, src.base, src.len);
  dst[src.len] = '\0';
}

/* Copies the strings at once, as the JVM callback must: the test frees the
   request after log_access returns. */
static void record_event(const clj_route_log_event_t *event) {
  logged.calls++;
  logged.event = *event;
  copy_text(logged.authority, sizeof(logged.authority), event->authority);
  copy_text(logged.method, sizeof(logged.method), event->method);
  copy_text(logged.original_path, sizeof(logged.original_path),
            event->original_path);
  copy_text(logged.path, sizeof(logged.path), event->path);
}

static void test_log_callback(h2o_conn_t *conn) {
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t counting = {.super = {.log_access = log_route_access},
                                 .metrics = &metrics};
  logged.calls = 0;
  log_request(&counting, fake_request(conn, 200, 10, 0, 1500));
  CHECK(logged.calls == 0);

  clj_route_logger_t logging = {.super = {.log_access = log_route_access},
                                .metrics = &metrics,
                                .route_index = 7,
                                .on_log = record_event};
  h2o_req_t *req = fake_request(conn, 502, 11, 5, 2500);
  req->input.authority = h2o_iovec_init(H2O_STRLIT("api.example.com"));
  req->input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  req->input.path = h2o_iovec_init(H2O_STRLIT("/v1/items?a=1"));
  req->path = h2o_iovec_init(H2O_STRLIT("/internal/items?a=1"));
  req->version = 0x200;
  req->proxy_stats.bytes_written.total = 120;
  req->proxy_stats.bytes_read.total = 340;
  log_request(&logging, req);

  CHECK(logged.calls == 1);
  CHECK(logged.event.route_index == 7);
  CHECK(logged.event.status == 502);
  CHECK(logged.event.http_version == 0x200);
  CHECK(logged.event.bytes_sent == 11);
  CHECK(logged.event.req_body_bytes_received == 5);
  CHECK(logged.event.upstream_bytes_sent == 120);
  CHECK(logged.event.upstream_bytes_received == 340);
  CHECK(logged.event.duration_ns == 2500000);
  CHECK(strcmp(logged.authority, "api.example.com") == 0);
  CHECK(strcmp(logged.method, "POST") == 0);
  CHECK(strcmp(logged.original_path, "/v1/items?a=1") == 0);
  CHECK(strcmp(logged.path, "/internal/items?a=1") == 0);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQUESTS) == 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_5XX) == 1);

  log_request(&logging, fake_request(conn, 0, 0, 0, 0));
  CHECK(logged.calls == 2);
  CHECK(logged.event.status == 0);
  CHECK(logged.event.upstream_bytes_sent == 0);
  CHECK(logged.event.authority.len == 0);
}

enum { WORKERS = 4, REQUESTS_PER_WORKER = 20000 };

typedef struct {
  clj_route_logger_t *logger;
  h2o_req_t req;
} worker_arg_t;

static void *log_from_worker(void *p) {
  worker_arg_t *arg = p;
  for (int i = 0; i < REQUESTS_PER_WORKER; ++i)
    arg->logger->super.log_access(&arg->logger->super, &arg->req);
  return NULL;
}

/* Workers of a generation log requests of one route at the same time. Under
   ThreadSanitizer this also checks that the counters need no lock. */
static void test_concurrent_workers(void) {
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t logger = {.super = {.log_access = log_route_access},
                               .metrics = &metrics};
  pthread_t threads[WORKERS];
  worker_arg_t args[WORKERS];
  for (int i = 0; i < WORKERS; ++i) {
    args[i] = (worker_arg_t){.logger = &logger};
    args[i].req.res.status = 200 + 100 * (i % 2);
    args[i].req.bytes_sent = 3;
    args[i].req.timestamps.request_begin_at = (struct timeval){.tv_sec = 1};
    args[i].req.timestamps.response_end_at =
        (struct timeval){.tv_sec = 1, .tv_usec = 1};
    CHECK(pthread_create(&threads[i], NULL, log_from_worker, &args[i]) == 0);
  }
  for (int i = 0; i < WORKERS; ++i)
    CHECK(pthread_join(threads[i], NULL) == 0);
  uint64_t total = (uint64_t)WORKERS * REQUESTS_PER_WORKER;
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQUESTS) == total);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_2XX) == total / 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_STATUS_3XX) == total / 2);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_BYTES_SENT) == 3 * total);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_DURATION_NS) == 1000 * total);
}

static void test_dispatch_path_marker(void) {
  h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_hostconf_t *host = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("app.example")), 65535);
  h2o_pathconf_t *challenge =
      h2o_config_register_path(host, "/.well-known/acme-challenge", 0);
  h2o_pathconf_t *route = h2o_config_register_path(host, "/api", 0);
  clj_route_metrics_t metrics = {0};
  CHECK(clj_h2o_register_route_logger(route, &metrics, 0, NULL) != NULL);
  CHECK(clj_h2o_is_dispatch_path(NULL) == 0);
  CHECK(clj_h2o_is_dispatch_path(challenge) == 0);
  CHECK(clj_h2o_is_dispatch_path(route) == 1);
  h2o_config_dispose(&conf);
}

static _Atomic uint64_t toggle_cb_calls;

static void count_toggle_event(const clj_route_log_event_t *event) {
  (void)event;
  atomic_fetch_add_explicit(&toggle_cb_calls, 1, memory_order_relaxed);
}

typedef struct {
  clj_route_logger_t *logger;
  _Atomic int *stop;
} toggle_writer_arg_t;

static void *toggle_on_log_writer(void *p) {
  toggle_writer_arg_t *arg = p;
  int i = 0;
  while (!atomic_load_explicit(arg->stop, memory_order_acquire)) {
    clj_h2o_route_logger_set_on_log(arg->logger,
                                    (i++ & 1) ? count_toggle_event : NULL);
  }
  return NULL;
}

static void test_atomic_on_log_toggle(void) {
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t logger = {.super = {.log_access = log_route_access},
                               .metrics = &metrics};
  atomic_init(&logger.on_log, NULL);
  atomic_store(&toggle_cb_calls, 0);

  h2o_req_t req = {.res = {.status = 200},
                   .timestamps = {.request_begin_at = {.tv_sec = 1},
                                  .response_end_at = {.tv_sec = 1, .tv_usec = 1}}};
  logger.super.log_access(&logger.super, &req);
  CHECK(atomic_load(&toggle_cb_calls) == 0);

  clj_h2o_route_logger_set_on_log(&logger, count_toggle_event);
  logger.super.log_access(&logger.super, &req);
  CHECK(atomic_load(&toggle_cb_calls) == 1);

  clj_h2o_route_logger_set_on_log(&logger, NULL);
  logger.super.log_access(&logger.super, &req);
  CHECK(atomic_load(&toggle_cb_calls) == 1);

  _Atomic int stop = 0;
  pthread_t writer;
  toggle_writer_arg_t warg = {.logger = &logger, .stop = &stop};
  CHECK(pthread_create(&writer, NULL, toggle_on_log_writer, &warg) == 0);

  pthread_t threads[WORKERS];
  worker_arg_t args[WORKERS];
  for (int i = 0; i < WORKERS; ++i) {
    args[i] = (worker_arg_t){.logger = &logger, .req = req};
    CHECK(pthread_create(&threads[i], NULL, log_from_worker, &args[i]) == 0);
  }
  for (int i = 0; i < WORKERS; ++i)
    CHECK(pthread_join(threads[i], NULL) == 0);
  atomic_store_explicit(&stop, 1, memory_order_release);
  CHECK(pthread_join(writer, NULL) == 0);
  CHECK(counter(&metrics, CLJ_ROUTE_METRIC_REQUESTS) ==
        3 + (uint64_t)WORKERS * REQUESTS_PER_WORKER);
}

static void test_dynamic_headers_filter_lifecycle(void) {
  h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_hostconf_t *host = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("hdr.example")), 65535);
  clj_h2o_flat_globalconf_t flat = {0};
  clj_headers_filter_t *filter = NULL;
  h2o_pathconf_t *pathconf =
      clj_h2o_register_route_path(host, "/dyn", NULL, &flat, 0, &filter);
  CHECK(pathconf != NULL && filter != NULL);

  h2o_evloop_t *loop = h2o_evloop_create();
  h2o_context_t ctx;
  CHECK(clj_h2o_context_init(&ctx, loop, &conf) == 0);
  h2o_conn_t conn = {.ctx = &ctx};

  clj_headers_worker_slot_t *slot =
      h2o_context_get_filter_context(&ctx, &filter->super);
  CHECK(slot != NULL && slot->current == NULL);

  h2o_req_t req0;
  h2o_init_request(&req0, &conn, NULL);
  h2o_req_bind_conf(&req0, host, pathconf);
  capture_ostream_t out = {.super = {.do_send = capture_do_send}};
  req0._ostr_top = &out.super;
  req0.input.method = h2o_iovec_init(H2O_STRLIT("GET"));
  clj_h2o_send_plain_response(&req0, 200, "OK", H2O_STRLIT("ok"), NULL, 0,
                              h2o_iovec_init(NULL, 0));
  h2o_dispose_request(&req0);

  clj_header_command_t cmds1[] = {
      COMMAND(H2O_HEADERS_CMD_SET, "x-ver", "v1"),
      COMMAND(H2O_HEADERS_CMD_ADD, "x-tag", "alpha"),
  };
  clj_headers_desc_t *desc1 = clj_headers_desc_create(cmds1, 2);
  CHECK(desc1 != NULL);
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc1) ==
        CLJ_PROXY_PREPARE_OK);
  clj_headers_worker_publish(&ctx, filter);
  clj_headers_desc_release(desc1);
  CHECK(slot->retiring_count == 0);
  clj_headers_rev_t *rev1 = slot->current;

  h2o_req_t req1;
  h2o_init_request(&req1, &conn, NULL);
  h2o_req_bind_conf(&req1, host, pathconf);
  out = (capture_ostream_t){.super = {.do_send = capture_do_send}};
  req1._ostr_top = &out.super;
  req1.input.method = h2o_iovec_init(H2O_STRLIT("GET"));
  clj_h2o_send_plain_response(&req1, 200, "OK", H2O_STRLIT("ok"), NULL, 0,
                              h2o_iovec_init(NULL, 0));
  CHECK(rev1->active_refs == 1);
  CHECK(header_value_is(&req1.res.headers, "x-ver", "v1"));
  CHECK(header_value_is(&req1.res.headers, "x-tag", "alpha"));

  clj_header_command_t cmds_bad = COMMAND(H2O_HEADERS_CMD_SET, "x-ver", "bad");
  clj_headers_desc_t *desc_bad = clj_headers_desc_create(&cmds_bad, 1);
  CHECK(desc_bad != NULL);
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc_bad) ==
        CLJ_PROXY_PREPARE_OK);
  clj_headers_worker_discard(&ctx, filter);
  clj_headers_desc_release(desc_bad);
  CHECK(slot->current == rev1 && slot->prepared == NULL);

  clj_header_command_t cmds2 = COMMAND(H2O_HEADERS_CMD_SET, "x-ver", "v2");
  clj_headers_desc_t *desc2 = clj_headers_desc_create(&cmds2, 1);
  CHECK(desc2 != NULL);
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc2) ==
        CLJ_PROXY_PREPARE_OK);
  clj_headers_worker_publish(&ctx, filter);
  clj_headers_desc_release(desc2);
  CHECK(slot->retiring_count == 1);
  CHECK(header_value_is(&req1.res.headers, "x-ver", "v1"));

  h2o_dispose_request(&req1);
  CHECK(rev1->active_refs == 0);

  clj_headers_desc_t *desc_empty = clj_headers_desc_create(NULL, 0);
  CHECK(desc_empty != NULL);
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc_empty) ==
        CLJ_PROXY_PREPARE_OK);
  CHECK(slot->retiring_count == 0);
  clj_headers_worker_publish(&ctx, filter);
  clj_headers_desc_release(desc_empty);
  CHECK(slot->current->cmds == NULL);

  clj_headers_desc_t *desc_cap = clj_headers_desc_create(&cmds2, 1);
  CHECK(desc_cap != NULL);
  clj_headers_rev_t *pinned[CLJ_MAX_RETIRING_REVS];
  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i) {
    pinned[i] = slot->current;
    pinned[i]->active_refs = 1;
    CHECK(clj_headers_worker_prepare(&ctx, filter, desc_cap) ==
          CLJ_PROXY_PREPARE_OK);
    clj_headers_worker_publish(&ctx, filter);
  }
  CHECK(slot->retiring_count == CLJ_MAX_RETIRING_REVS);
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc_cap) ==
        CLJ_PROXY_PREPARE_CAP_FULL);
  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i)
    pinned[i]->active_refs = 0;
  CHECK(clj_headers_worker_prepare(&ctx, filter, desc_cap) ==
        CLJ_PROXY_PREPARE_OK);
  clj_headers_worker_publish(&ctx, filter);
  clj_headers_desc_release(desc_cap);
  CHECK(slot->retiring_count == 0);

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

int main(void) {
  test_rejects_commands();
  test_rewrites_headers();
  test_registers_route_path();
  test_internal_only_handler();
  test_dispatch_path_marker();
  test_atomic_on_log_toggle();
  test_dynamic_headers_filter_lifecycle();

  h2o_evloop_t *loop = h2o_evloop_create();
  h2o_context_t context = {.loop = loop};
  h2o_conn_t conn = {.ctx = &context};
  test_counts_requests(&conn);
  test_duration_without_response_end(&conn);
  test_log_callback(&conn);
  h2o_evloop_destroy(loop);

  test_concurrent_workers();
  puts("route path tests passed");
  return 0;
}
