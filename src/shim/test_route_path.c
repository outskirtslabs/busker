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
  h2o_headers_command_t *commands = init_commands(&cmd, 1);
  CHECK(commands != NULL);

  h2o_pathconf_t *pathconf =
      clj_h2o_register_route_path(hostconf, "/app", commands, &flat);
  CHECK(pathconf != NULL);
  CHECK(pathconf->handlers.size == 0);
  CHECK(pathconf->_filters.size == 2);
  clj_route_metrics_t metrics = {0};
  clj_route_logger_t *logger =
      clj_h2o_register_route_logger(pathconf, &metrics, 3, NULL);
  CHECK(logger != NULL);
  CHECK(logger->on_log == NULL);
  CHECK(pathconf->_loggers.size == 1);
  CHECK(pathconf->_loggers.entries[0] == &logger->super);
  clj_h2o_handler_t *handler =
      clj_h2o_create_handler(pathconf, 3, ok_request, NULL);
  CHECK(handler != NULL);
  CHECK(pathconf->handlers.size == 1);
  CHECK(pathconf->handlers.entries[0] == &handler->super);
  CHECK(handler->route_index == 3);

  h2o_pathconf_t *plain =
      clj_h2o_register_route_path(hostconf, "/plain", NULL, &flat);
  CHECK(plain->_filters.size == 1);
  flat.has_compress_args = 0;
  CHECK(clj_h2o_register_route_path(hostconf, "/none", NULL, &flat)
            ->_filters.size == 0);
  h2o_config_dispose(&globalconf);
  free(commands);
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

int main(void) {
  test_rejects_commands();
  test_rewrites_headers();
  test_registers_route_path();
  test_dispatch_path_marker();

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
