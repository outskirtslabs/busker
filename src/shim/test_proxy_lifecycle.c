/* Check that a static reverse proxy configuration releases its client SSL_CTX
   and its heap memory in h2o_config_dispose, over many start and stop cycles.
   The pinned H2O keeps about 90 bytes per h2o_config_init and
   h2o_config_dispose pair, so the check compares with cycles without a proxy.
   Argument: a PEM certificate file to trust. */
#include "proxy.c"
#include <stdio.h>

#define CHECK(condition)                                                       \
  do {                                                                         \
    if (!(condition)) {                                                        \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);          \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

#include "test_heap.h"

#define WARMUP_ROUNDS 16
#define ROUNDS 200

static const char *ca_file;
static int marker_index;
static char marker;
static int marked_frees;

static void count_marked_free(void *parent, void *ptr, CRYPTO_EX_DATA *ad,
                              int index, long argl, void *argp) {
  (void)parent, (void)ad, (void)index, (void)argl, (void)argp;
  if (ptr == &marker)
    ++marked_frees;
}

static const clj_proxy_timeouts_t timeouts = {.connect_timeout = 5000,
                                              .first_byte_timeout = 30000,
                                              .io_timeout = 30000,
                                              .keepalive_timeout = 2000,
                                              .max_buffer_size = 1048576};

static const char *const target_urls[] = {"https://localhost:1/",
                                          "http://127.0.0.1:1/base"};
static const uint32_t target_weights[] = {1, 3};
static const int32_t header_cmds[] = {H2O_HEADERS_CMD_SET,
                                      H2O_HEADERS_CMD_UNSET};
static const char *const header_names[] = {"x-proxy", "user-agent"};
static const char *const header_values[] = {"busker", NULL};

static clj_proxy_route_t route_with(uint8_t *storage) {
  return (clj_proxy_route_t){.timeouts = timeouts,
                             .target_urls = target_urls,
                             .target_weights = target_weights,
                             .header_cmds = header_cmds,
                             .header_names = header_names,
                             .header_values = header_values,
                             .headers_storage = storage,
                             .target_count = 2,
                             .header_count = 2,
                             .balancer = CLJ_PROXY_BALANCER_LEAST_CONN,
                             .preserve_host = 1,
                             .tunnel = 1};
}

/* One generation: configure, start and stop a worker context, dispose. The
   pools hold the only references to the SSL_CTX after registration. */
static void start_stop_cycle(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  uint8_t *storage = malloc(clj_proxy_headers_size(2));
  CHECK(storage != NULL);
  int frees_before = marked_frees;

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(1, ca_file);
  CHECK(ssl_ctx != NULL);
  CHECK(SSL_CTX_set_ex_data(ssl_ctx, marker_index, &marker) == 1);
  clj_proxy_configure_global(&conf, &timeouts, ssl_ctx);
  clj_proxy_route_t route = route_with(storage);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == 0);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
  CHECK(marked_frees == frees_before);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  h2o_context_dispose(&ctx);
  h2o_evloop_destroy(loop);
  CHECK(marked_frees == frees_before);

  h2o_config_dispose(&conf);
  CHECK(marked_frees == frees_before + 1);
  free(storage);
}

static void bare_cycle(void) {
  static h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_config_dispose(&conf);
}

static size_t growth(void (*cycle)(void)) {
  for (int i = 0; i < WARMUP_ROUNDS; ++i)
    cycle();
  size_t before = heap_now();
  for (int i = 0; i < ROUNDS; ++i)
    cycle();
  size_t after = heap_now();
  return after > before ? after - before : 0;
}

static void check_rejected_routes(void) {
  static h2o_globalconf_t conf;
  uint8_t *storage = malloc(clj_proxy_headers_size(2));
  CHECK(storage != NULL);
  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/", 0);

  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(0, NULL);
  CHECK(ssl_ctx != NULL);

  clj_proxy_route_t route = route_with(storage);
  CHECK(clj_proxy_register(pathconf, &route, NULL) == -1);

  static const char *const masque_url[] = {"masque://localhost:1/"};
  route = route_with(storage);
  route.target_urls = masque_url;
  route.target_count = 1;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == -1);

  static const uint32_t zero_weight[] = {0, 1};
  route = route_with(storage);
  route.target_weights = zero_weight;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == -1);

  route = route_with(storage);
  route.timeouts.max_buffer_size = 0;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == -1);

  static const int32_t unsetunless[] = {H2O_HEADERS_CMD_UNSETUNLESS,
                                        H2O_HEADERS_CMD_UNSET};
  route = route_with(storage);
  route.header_cmds = unsetunless;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == -1);

  CHECK(pathconf->handlers.size == 0);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
  h2o_config_dispose(&conf);
  free(storage);
}

static void check_target_urls(void) {
  char long_unix[sizeof(((struct sockaddr_un *)0)->sun_path) + 32];
  snprintf(long_unix, sizeof(long_unix), "http://[unix:/%0*d]/",
           (int)sizeof(((struct sockaddr_un *)0)->sun_path), 0);
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_target_url_check("https://example.com") == CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_target_url_check("http://[unix:/run/app.sock]/") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_target_url_check("masque://example.com/") ==
        CLJ_PROXY_URL_SCHEME_UNSUPPORTED);
  CHECK(clj_proxy_target_url_check("ftp://example.com/") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check("example.com:80") == CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/api?a=1") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/api#frag") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/a b") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/a\tb") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_target_url_check(long_unix) ==
        CLJ_PROXY_URL_UNIX_PATH_INVALID);
  CHECK(clj_proxy_target_url_check(NULL) == CLJ_PROXY_URL_INVALID);
}

int main(int argc, char **argv) {
  CHECK(argc == 2);
  ca_file = argv[1];
  marker_index =
      SSL_CTX_get_ex_new_index(0, NULL, NULL, NULL, count_marked_free);
  CHECK(marker_index >= 0);

  check_target_urls();
  check_rejected_routes();
  CHECK(clj_proxy_client_ssl_ctx_create(1, "/nonexistent/ca.pem") == NULL);
  ERR_clear_error();

  const char *skip = heap_skip_reason();
  if (skip != NULL) {
    for (int i = 0; i < WARMUP_ROUNDS; ++i)
      start_stop_cycle();
    printf("proxy lifecycle heap check skipped: %s\n", skip);
    puts("proxy lifecycle tests passed");
    return 0;
  }
  size_t bare = growth(bare_cycle);
  size_t proxy = growth(start_stop_cycle);
  if (proxy > bare + HEAP_ALLOWED_GROWTH) {
    fprintf(stderr,
            "proxy start and stop: heap grew by %zu bytes over %d rounds, "
            "%zu bytes without a proxy\n",
            proxy, ROUNDS, bare);
    return 1;
  }
  puts("proxy lifecycle tests passed");
  return 0;
}
