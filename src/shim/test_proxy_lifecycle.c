/* Check that dynamic per-worker reverse proxy routes release their client
   SSL_CTX and heap memory across start, reload, and stop cycles. The pinned
   H2O keeps about 90 bytes per h2o_config_init and h2o_config_dispose pair,
   so the check compares with cycles without a proxy. Also check that
   clj_proxy_context_dispose drains worker-local proxy revisions and queued
   DNS replies of cancelled lookups, that worker contexts sharing
   global_socketpool dispose one at a time after every worker drained, and
   check URL checks, forward plans, local route matching, and Proxy-Status
   identity formatting.
   Argument: a PEM certificate file to trust. */
#include "proxy.c"
#include "route_path.c"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <sys/socket.h>
#include <unistd.h>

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

static clj_proxy_route_t route_default(void) {
  return (clj_proxy_route_t){.timeouts = timeouts,
                             .target_urls = target_urls,
                             .target_weights = target_weights,
                             .header_cmds = header_cmds,
                             .header_names = header_names,
                             .header_values = header_values,
                             .target_count = 2,
                             .header_count = 2,
                             .balancer = CLJ_PROXY_BALANCER_LEAST_CONN,
                             .tunnel = 1,
                             .host_mode = CLJ_PROXY_HOST_PRESERVE};
}

/* One generation: configure, start and stop a worker context, dispose. The
   pools hold the only references to the SSL_CTX after registration. */
static void start_stop_cycle(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  int frees_before = marked_frees;

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(1, ca_file);
  CHECK(ssl_ctx != NULL);
  CHECK(SSL_CTX_set_ex_data(ssl_ctx, marker_index, &marker) == 1);
  clj_proxy_configure_global(&conf, &timeouts, ssl_ctx);
  clj_proxy_route_t route = route_default();
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) != NULL);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
  CHECK(marked_frees == frees_before);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  CHECK(marked_frees == frees_before);

  h2o_config_dispose(&conf);
  CHECK(marked_frees == frees_before + 1);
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
  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/", 0);

  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(0, NULL);
  CHECK(ssl_ctx != NULL);

  clj_proxy_route_t route = route_default();
  CHECK(clj_proxy_register(pathconf, &route, NULL) == NULL);

  static const char *const masque_url[] = {"masque://localhost:1/"};
  route = route_default();
  route.target_urls = masque_url;
  route.target_count = 1;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == NULL);

  static const uint32_t zero_weight[] = {0, 1};
  route = route_default();
  route.target_weights = zero_weight;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == NULL);

  route = route_default();
  route.timeouts.max_buffer_size = 0;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == NULL);

  static const int32_t unsetunless[] = {H2O_HEADERS_CMD_UNSETUNLESS,
                                        H2O_HEADERS_CMD_UNSET};
  route = route_default();
  route.header_cmds = unsetunless;
  CHECK(clj_proxy_register(pathconf, &route, ssl_ctx) == NULL);

  CHECK(pathconf->handlers.size == 0);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
  h2o_config_dispose(&conf);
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
  CHECK(clj_proxy_target_url_check("http://127.0.0.1:8080/\xc3\xa9") ==
        CLJ_PROXY_URL_INVALID);

  CHECK(clj_proxy_forward_url_check("http://127.0.0.1:8080/api?a=1") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_url_check("https://example.com?a=1") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_url_check("http://[unix:/run/app.sock]/x?y") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_url_check("http://127.0.0.1:8080/api#frag") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_forward_url_check("http://127.0.0.1:8080/a\r\nb") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_forward_url_check("/relative") == CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_forward_url_check("http:///no-host") ==
        CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_forward_url_check("masque://example.com/") ==
        CLJ_PROXY_URL_SCHEME_UNSUPPORTED);
  CHECK(clj_proxy_forward_url_check(long_unix) ==
        CLJ_PROXY_URL_UNIX_PATH_INVALID);
}

static int header_is(const h2o_headers_t *headers, const char *name,
                     const char *value) {
  ssize_t i = h2o_find_header_by_str(headers, name, strlen(name), -1);
  return i != -1 && h2o_memis(headers->entries[i].value.base,
                              headers->entries[i].value.len, value,
                              strlen(value));
}

static const h2o_url_scheme_t *const http = &H2O_URL_SCHEME_HTTP;
static const h2o_iovec_t here = {.base = "app.example", .len = 11};

static void check_forward_plan(void) {
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  h2o_iovec_t get = h2o_iovec_init(H2O_STRLIT("GET"));
  char url[] = "http://127.0.0.1:8080/v2/items?a=1";
  char method[] = "PUT";
  char user_name[] = "x-user";
  char user_value[] = "7";
  int32_t cmds[] = {H2O_HEADERS_CMD_UNSET, H2O_HEADERS_CMD_SET,
                    H2O_HEADERS_CMD_APPEND};
  const char *names[] = {"user-agent", user_name, "x-trace"};
  const char *values[] = {NULL, user_value, "b"};
  clj_proxy_forward_t forward = {.url = url,
                                 .method = method,
                                 .header_cmds = cmds,
                                 .header_names = names,
                                 .header_values = values,
                                 .header_count = 3};
  clj_proxy_forward_plan_t plan;
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == 0);
  /* The plan keeps copies, as lib/core/proxy.c reads them after the JVM
     arguments are freed */
  memset(url, 'x', sizeof(url) - 1);
  method[0] = 'X';
  user_name[0] = 'y';
  user_value[0] = '9';
  CHECK(h2o_memis(plan.method.base, plan.method.len, H2O_STRLIT("PUT")));
  CHECK(plan.scheme == &H2O_URL_SCHEME_HTTP);
  CHECK(plan.request_headers == NULL);
  CHECK(h2o_memis(plan.authority.base, plan.authority.len,
                  H2O_STRLIT("127.0.0.1:8080")));
  CHECK(h2o_memis(plan.path.base, plan.path.len, H2O_STRLIT("/v2/items?a=1")));

  h2o_req_overrides_t *o = plan.overrides;
  CHECK(o->client_ctx == NULL && o->connpool == NULL && o->upstream == NULL);
  CHECK(o->location_rewrite.match == NULL);
  CHECK(h2o_memis(o->location_rewrite.path_prefix.base,
                  o->location_rewrite.path_prefix.len, H2O_STRLIT("/")));
  CHECK(o->proxy_expect_mode == H2O_PROXY_EXPECT_FORWARD);
  CHECK(o->proxy_client_cert_headers == H2O_PROXY_CLIENT_CERT_HEADERS_DROP);
  CHECK(!o->use_proxy_protocol && o->proxy_preserve_host &&
        !o->forward_close_connection);

  h2o_headers_t headers = {NULL};
  h2o_add_header(&pool, &headers, H2O_TOKEN_USER_AGENT, NULL,
                 H2O_STRLIT("curl"));
  h2o_add_header_by_str(&pool, &headers, H2O_STRLIT("x-trace"), 0, NULL,
                        H2O_STRLIT("a"));
  size_t n = 0;
  for (h2o_headers_command_t *cmd = o->headers_cmds;
       cmd->cmd != H2O_HEADERS_CMD_NULL; ++cmd, ++n)
    h2o_rewrite_headers(&pool, &headers, cmd);
  CHECK(n == 3);
  CHECK(h2o_find_header(&headers, H2O_TOKEN_USER_AGENT, -1) == -1);
  CHECK(header_is(&headers, "x-user", "7"));
  CHECK(header_is(&headers, "x-trace", "a, b"));

  forward = (clj_proxy_forward_t){.url = "http://[unix:/run/app.sock]/x"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == 0);
  CHECK(plan.method.base == get.base);
  CHECK(h2o_memis(plan.authority.base, plan.authority.len,
                  H2O_STRLIT("[unix:/run/app.sock]")));
  CHECK(h2o_memis(plan.path.base, plan.path.len, H2O_STRLIT("/x")));
  CHECK(plan.overrides->headers_cmds == NULL);

  forward = (clj_proxy_forward_t){.url = "http://[unix:/run/caf\xc3\xa9.sock]/x"};
  CHECK(clj_proxy_target_url_check(forward.url) == CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_url_check(forward.url) == CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == 0);
  CHECK(clj_proxy_forward_url_check("http://127.0.0.1/caf\xc3\xa9") ==
        CLJ_PROXY_URL_INVALID);

  h2o_iovec_t head = h2o_iovec_init(H2O_STRLIT("HEAD"));
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/", .method = "HEAD"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  CHECK(clj_proxy_forward_plan(&pool, head, http, here, &forward, &plan) == 0);
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/", .method = "GET"};
  CHECK(clj_proxy_forward_plan(&pool, head, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/"};
  CHECK(clj_proxy_forward_plan(&pool, head, http, here, &forward, &plan) == 0);
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/", .method = "GE T"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);

  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/#f"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/", .method = ""};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  int32_t set[] = {H2O_HEADERS_CMD_SET};
  const char *set_names[] = {"x-a"};
  const char *no_values[] = {NULL};
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/",
                                  .header_cmds = set,
                                  .header_names = set_names,
                                  .header_values = no_values,
                                  .header_count = 1};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);

  /* The C check rejects what the JVM check rejects, in case a plan skips it */
  const char *host_names[] = {"host"};
  const char *one[] = {"1"};
  forward = (clj_proxy_forward_t){.url = "http://127.0.0.1/",
                                  .header_cmds = set,
                                  .header_names = host_names,
                                  .header_values = one,
                                  .header_count = 1};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){
      .url = "http://127.0.0.1/", .path = "/x"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){
      .url = "http://127.0.0.1/", .host = "app.example"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){0};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  h2o_mem_clear_pool(&pool);
}

static void check_route_forward_plan(void) {
  CHECK(clj_proxy_forward_path_check("/internal/v2/items?a=1&b=%20") ==
        CLJ_PROXY_URL_OK);
  CHECK(clj_proxy_forward_path_check("/") == CLJ_PROXY_URL_OK);
  const char *bad_paths[] = {NULL, "", "internal", "/a#b", "/a b",
                             "/a\r\nb", "/caf\xc3\xa9", "/\x7f"};
  for (size_t i = 0; i < sizeof(bad_paths) / sizeof(bad_paths[0]); ++i)
    CHECK(clj_proxy_forward_path_check(bad_paths[i]) == CLJ_PROXY_URL_INVALID);
  const char *good_hosts[] = {"api.example", "API.example:8080", "127.0.0.1:1",
                              "sub_1.example-host.net:65534", "[::1]:8443",
                              "[::1]", "[2001:db8::1]"};
  for (size_t i = 0; i < sizeof(good_hosts) / sizeof(good_hosts[0]); ++i) {
    CHECK(clj_proxy_forward_host_check(good_hosts[i]) == CLJ_PROXY_URL_OK);
    CHECK(clj_proxy_host_header_check(good_hosts[i]) == CLJ_PROXY_URL_OK);
  }
  CHECK(clj_proxy_forward_host_check("example.com:") == CLJ_PROXY_URL_OK);
  const char *bad_hosts[] = {NULL,          "",           ":80",
                             "api:",        "api:0",      "api:65535",
                             "api:8x",      "api/x",      "api?x",
                             "api#x",       "user@api",   "api\\x",
                             "api[0]",      "api]0",      "api example",
                             "api\r\nx",    "[::1]x",     "[not-ipv6]",
                             "[::1]:",      "[::1]:0",    "[::1]:65535",
                             "[]",          "caf\xc3\xa9"};
  for (size_t i = 0; i < sizeof(bad_hosts) / sizeof(bad_hosts[0]); ++i)
    CHECK(clj_proxy_host_header_check(bad_hosts[i]) == CLJ_PROXY_URL_INVALID);
  CHECK(clj_proxy_authority_valid("api\0evil", 8) == 0);

  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  h2o_iovec_t get = h2o_iovec_init(H2O_STRLIT("GET"));
  char path[] = "/internal/v2/items?a=1";
  char host[] = "api.example:8080";
  char user_value[] = "7";
  int32_t cmds[] = {H2O_HEADERS_CMD_UNSET, H2O_HEADERS_CMD_SET,
                    H2O_HEADERS_CMD_APPEND};
  const char *names[] = {"authorization", "x-user", "x-trace"};
  const char *values[] = {NULL, user_value, "b"};
  clj_proxy_forward_t forward = {.path = path,
                                 .host = host,
                                 .method = "POST",
                                 .header_cmds = cmds,
                                 .header_names = names,
                                 .header_values = values,
                                 .header_count = 3};
  clj_proxy_forward_plan_t plan;
  CHECK(clj_proxy_forward_plan(&pool, get, &H2O_URL_SCHEME_HTTPS, here,
                               &forward, &plan) == 0);
  memset(path, 'x', sizeof(path) - 1);
  memset(host, 'x', sizeof(host) - 1);
  user_value[0] = '9';
  CHECK(plan.overrides == NULL);
  CHECK(plan.scheme == &H2O_URL_SCHEME_HTTPS);
  CHECK(h2o_memis(plan.method.base, plan.method.len, H2O_STRLIT("POST")));
  CHECK(h2o_memis(plan.authority.base, plan.authority.len,
                  H2O_STRLIT("api.example:8080")));
  CHECK(h2o_memis(plan.path.base, plan.path.len,
                  H2O_STRLIT("/internal/v2/items?a=1")));

  /* The edits become the request headers of the route, so a known name uses
     its token, which h2o_find_header compares by address */
  h2o_headers_t headers = {NULL};
  h2o_add_header(&pool, &headers, H2O_TOKEN_AUTHORIZATION, NULL,
                 H2O_STRLIT("Bearer x"));
  h2o_add_header_by_str(&pool, &headers, H2O_STRLIT("x-trace"), 0, NULL,
                        H2O_STRLIT("a"));
  size_t n = 0;
  for (h2o_headers_command_t *cmd = plan.request_headers;
       cmd->cmd != H2O_HEADERS_CMD_NULL; ++cmd, ++n)
    h2o_rewrite_headers(&pool, &headers, cmd);
  CHECK(n == 3);
  CHECK(h2o_find_header(&headers, H2O_TOKEN_AUTHORIZATION, -1) == -1);
  CHECK(header_is(&headers, "x-user", "7"));
  CHECK(header_is(&headers, "x-trace", "a, b"));

  forward = (clj_proxy_forward_t){.path = "/x"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == 0);
  CHECK(plan.authority.base == here.base && plan.method.base == get.base);
  CHECK(plan.scheme == http && plan.request_headers == NULL);

  h2o_iovec_t head = h2o_iovec_init(H2O_STRLIT("HEAD"));
  forward = (clj_proxy_forward_t){.path = "/x", .method = "GET"};
  CHECK(clj_proxy_forward_plan(&pool, head, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){.path = "/x#y"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){.path = "/x", .host = "a b"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) == -1);
  forward = (clj_proxy_forward_t){.path = "/x"};
  CHECK(clj_proxy_forward_plan(&pool, get, NULL, here, &forward, &plan) == -1);
  const char *framing[] = {"host", "content-length", "transfer-encoding",
                           "connection", "date", "server", "expect", "Host",
                           "X-Upper"};
  int32_t unset[] = {H2O_HEADERS_CMD_UNSET};
  const char *no_value[] = {NULL};
  for (size_t i = 0; i < sizeof(framing) / sizeof(framing[0]); ++i) {
    forward = (clj_proxy_forward_t){.path = "/x",
                                    .header_cmds = unset,
                                    .header_names = &framing[i],
                                    .header_values = no_value,
                                    .header_count = 1};
    CHECK(clj_proxy_forward_plan(&pool, get, http, here, &forward, &plan) ==
          -1);
  }
  /* Omitting :host still validates the inherited request authority in full */
  h2o_iovec_t partial_auth = h2o_iovec_init(H2O_STRLIT("api.example:8080/extra"));
  h2o_iovec_t bad_auth = h2o_iovec_init(H2O_STRLIT("bad host"));
  forward = (clj_proxy_forward_t){.path = "/x"};
  CHECK(clj_proxy_forward_plan(&pool, get, http, partial_auth, &forward,
                               &plan) == -1);
  CHECK(clj_proxy_forward_plan(&pool, get, http, bad_auth, &forward, &plan) ==
        -1);
  h2o_mem_clear_pool(&pool);
}

/* Returns whether h2o_reprocess_request takes the request to a route of
   `entrypoint`, for `scheme`, `authority` and `path` */
static int forward_is_local(h2o_globalconf_t *conf, h2o_hostconf_t **entrypoint,
                            const h2o_url_scheme_t *scheme,
                            const char *authority, const char *path) {
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  clj_proxy_forward_plan_t plan = {
      .scheme = scheme,
      .authority = h2o_iovec_init(authority, strlen(authority)),
      .path = h2o_iovec_init(path, strlen(path)),
  };
  int local = clj_proxy_forward_local_path(&pool, conf->hosts, entrypoint,
                                           &plan) != NULL;
  h2o_mem_clear_pool(&pool);
  return local;
}

static h2o_hostconf_t *register_host(h2o_globalconf_t *conf, const char *name,
                                     uint16_t port, int strict,
                                     const char *path) {
  h2o_hostconf_t *hostconf =
      h2o_config_register_host(conf, h2o_iovec_init(name, strlen(name)), port);
  CHECK(hostconf != NULL);
  hostconf->strict_match = strict;
  if (path != NULL)
    h2o_config_register_path(hostconf, path, 0);
  return hostconf;
}

/* Host tables as ol.busker.routes compiles them: entrypoint `a` has exact,
   wildcard and port-split hosts and ends with globalconf->fallback_host,
   entrypoint `b` has another host and the "*" catch-all. */
static void check_forward_is_local(void) {
  const h2o_url_scheme_t *https = &H2O_URL_SCHEME_HTTPS;
  h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_hostconf_t *app = register_host(&conf, "app.example", 65535, 1, "/");
  h2o_hostconf_t *api80 = register_host(&conf, "api.example", 80, 1, "/v2");
  h2o_hostconf_t *api443 = register_host(&conf, "api.example", 443, 1, "/");
  h2o_hostconf_t *alt = register_host(&conf, "app.example", 8080, 1, "/alt");
  h2o_hostconf_t *bare = register_host(&conf, "bare.example", 65535, 1, NULL);
  h2o_hostconf_t *other = register_host(&conf, "other.example", 65535, 1, "/");
  h2o_hostconf_t *wild = register_host(&conf, "*.example", 65535, 1, "/w");
  h2o_hostconf_t *any = register_host(&conf, "*", 65535, 0, "/");
  h2o_hostconf_t *a[] = {app, api80, api443, alt,
                         bare, wild, conf.fallback_host, NULL};
  h2o_hostconf_t *b[] = {other, any, NULL};

  CHECK(forward_is_local(&conf, a, http, "app.example", "/anything?q=1"));
  CHECK(forward_is_local(&conf, a, https, "APP.example", "/"));
  CHECK(forward_is_local(&conf, a, http, "app.example:80", "/"));
  CHECK(!forward_is_local(&conf, a, https, "app.example:80", "/"));
  CHECK(forward_is_local(&conf, a, http, "app.example:8080", "/alt/x"));
  CHECK(!forward_is_local(&conf, a, http, "app.example:8080", "/"));
  CHECK(!forward_is_local(&conf, a, http, "app.example:8081", "/"));
  CHECK(forward_is_local(&conf, a, http, "api.example", "/v2"));
  CHECK(forward_is_local(&conf, a, http, "api.example", "/v2/items?a=1"));
  CHECK(!forward_is_local(&conf, a, http, "api.example", "/v20"));
  CHECK(!forward_is_local(&conf, a, http, "api.example", "/"));
  CHECK(forward_is_local(&conf, a, https, "api.example", "/"));
  CHECK(forward_is_local(&conf, a, http, "x.example", "/w/1"));
  CHECK(!forward_is_local(&conf, a, http, "x.example", "/v"));
  /* The fallback_path of a hostconf without paths answers 404 */
  CHECK(!forward_is_local(&conf, a, http, "bare.example", "/"));
  /* H2O takes the first match of globalconf->hosts: the "*" hostconf of
     entrypoint b, and never globalconf->fallback_host */
  CHECK(!forward_is_local(&conf, a, http, "unknown.test", "/"));
  CHECK(forward_is_local(&conf, b, http, "unknown.test", "/"));
  CHECK(!forward_is_local(&conf, a, http, "other.example", "/"));
  CHECK(forward_is_local(&conf, b, http, "other.example", "/"));
  /* app.example of entrypoint a comes first, also for entrypoint b's "*" */
  CHECK(!forward_is_local(&conf, b, http, "app.example", "/"));
  CHECK(!forward_is_local(&conf, a, http, "", "/"));
  CHECK(!forward_is_local(&conf, a, http, "app.example:x", "/"));
  h2o_hostconf_t *none[] = {NULL};
  CHECK(!forward_is_local(&conf, none, http, "app.example", "/"));
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  clj_proxy_forward_plan_t url_plan = {
      .scheme = http,
      .authority = h2o_iovec_init(H2O_STRLIT("app.example")),
      .path = h2o_iovec_init(H2O_STRLIT("/")),
      .overrides = &(h2o_req_overrides_t){0}};
  CHECK(clj_proxy_forward_local_path(&pool, conf.hosts, a, &url_plan) == NULL);
  clj_proxy_forward_plan_t route_plan = {
      .scheme = http,
      .authority = h2o_iovec_init(H2O_STRLIT("api.example")),
      .path = h2o_iovec_init(H2O_STRLIT("/v2/items/../x"))};
  CHECK(clj_proxy_forward_local_path(&pool, conf.hosts, a, &route_plan) ==
        api80->paths.entries[0]);
  h2o_mem_clear_pool(&pool);
  h2o_config_dispose(&conf);

  /* A host table without hosts finds nothing, where the lookup of H2O would
     read past its end */
  h2o_config_init(&conf);
  CHECK(!forward_is_local(&conf, a, http, "app.example", "/"));
  h2o_config_dispose(&conf);
}


static void check_queue_layout(void) {
  h2o_loop_t *loop = h2o_evloop_create();
  h2o_multithread_queue_t *queue = h2o_multithread_create_queue(loop);
  clj_queue_fence_t fence;
  h2o_multithread_register_receiver(queue, &fence.receiver, on_queue_fence);
  CHECK(queue->receivers.inactive.next == &fence.receiver._link);
  CHECK(queue->receivers.active.next == &queue->receivers.active);
  CHECK(pthread_mutex_trylock(&queue->mutex) == 0);
  CHECK(pthread_mutex_unlock(&queue->mutex) == 0);
  fence.message = (h2o_multithread_message_t){{NULL}};
  fence.seen = 0;
  h2o_multithread_send_message(&fence.receiver, &fence.message);
  CHECK(queue->receivers.active.next == &fence.receiver._link);
  while (!fence.seen)
    h2o_evloop_run(loop, 10);
  CHECK(queue->receivers.inactive.next == &fence.receiver._link);
  h2o_multithread_unregister_receiver(queue, &fence.receiver);
  h2o_multithread_destroy_queue(queue);
  h2o_evloop_destroy(loop);
}

static void on_cancelled_lookup(h2o_hostinfo_getaddr_req_t *req,
                                const char *errstr, struct addrinfo *res,
                                void *data) {
  (void)req, (void)errstr, (void)res, (void)data;
  fprintf(stderr, "a cancelled lookup called its callback\n");
  exit(1);
}

/* Leaves the reply of a lookup that ended before its cancel queued on the
   hostinfo receiver of `ctx`, which no loop turn delivered. */
static void queue_cancelled_reply(h2o_context_t *ctx) {
  h2o_hostinfo_getaddr_req_t *req = h2o_hostinfo_getaddr(
      &ctx->receivers.hostinfo_getaddr, h2o_iovec_init(H2O_STRLIT("localhost")),
      h2o_iovec_init(H2O_STRLIT("80")), AF_UNSPEC, SOCK_STREAM, IPPROTO_TCP,
      AI_ADDRCONFIG | AI_NUMERICSERV, on_cancelled_lookup, NULL);
  for (int i = 0; !hostinfo_replies_queued(ctx); ++i) {
    CHECK(i < 10000);
    usleep(1000);
  }
  h2o_hostinfo_getaddr_cancel(req);
}

static void cancelled_lookup_cycle(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_config_register_host(&conf, h2o_iovec_init(H2O_STRLIT("default")),
                           65535);
  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  queue_cancelled_reply(&ctx);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

static size_t count_linklist(const h2o_linklist_t *anchor) {
  size_t n = 0;
  for (const h2o_linklist_t *node = anchor->next; node != anchor;
       node = node->next)
    ++n;
  return n;
}

static void check_drain_failure(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_config_register_host(&conf, h2o_iovec_init(H2O_STRLIT("default")),
                           65535);
  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  queue_cancelled_reply(&ctx);

  pthread_mutex_lock(&ctx.queue->mutex);
  size_t active_before = count_linklist(&ctx.queue->receivers.active);
  size_t inactive_before = count_linklist(&ctx.queue->receivers.inactive);
  pthread_mutex_unlock(&ctx.queue->mutex);

  /* Stop the queue's async read socket so the fence never arrives. */
  h2o_socket_cb saved_read = ctx.queue->async.read->_cb.read;
  h2o_socket_read_stop(ctx.queue->async.read);
  CHECK(clj_proxy_context_dispose(&ctx) == -1);

  pthread_mutex_lock(&ctx.queue->mutex);
  CHECK(count_linklist(&ctx.queue->receivers.active) == active_before);
  CHECK(count_linklist(&ctx.queue->receivers.inactive) == inactive_before);
  pthread_mutex_unlock(&ctx.queue->mutex);
  CHECK(hostinfo_replies_queued(&ctx) == 1);

  /* Restore queue delivery and dispose cleanly with no leaked context. */
  h2o_socket_read_start(ctx.queue->async.read, saved_read);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

#define WORKERS 4
#define CONNECTS 16

typedef struct {
  pthread_mutex_t mutex;
  pthread_cond_t cond;
  h2o_globalconf_t conf;
  h2o_context_t ctxs[WORKERS];
  h2o_loop_t *loops[WORKERS];
  h2o_url_t upstream;
  int drained;
  int turn;
} shared_pool_test_t;

typedef struct {
  shared_pool_test_t *test;
  int idx;
  int done;
  int connected;
} pool_worker_t;

static void on_pool_connect(h2o_socket_t *sock, const char *errstr,
                            void *data, h2o_url_t *url) {
  (void)url;
  pool_worker_t *worker = data;
  if (errstr == NULL) {
    ++worker->connected;
    h2o_socketpool_return(&worker->test->conf.proxy.global_socketpool, sock);
  }
  worker->done = 1;
}

static void serve_upstream_requests(pool_worker_t *worker) {
  shared_pool_test_t *test = worker->test;
  h2o_context_t *ctx = &test->ctxs[worker->idx];
  for (int i = 0; i < CONNECTS; ++i) {
    h2o_socketpool_connect_request_t *req;
    worker->done = 0;
    h2o_socketpool_connect(&req, &test->conf.proxy.global_socketpool,
                           &test->upstream, ctx->loop,
                           &ctx->receivers.hostinfo_getaddr,
                           h2o_iovec_init(NULL, 0), on_pool_connect, worker);
    while (!worker->done)
      h2o_evloop_run(ctx->loop, 10);
  }
  CHECK(worker->connected == CONNECTS);
}

static void *run_pool_worker(void *arg) {
  pool_worker_t *worker = arg;
  shared_pool_test_t *test = worker->test;
  /* Workers 1 and up share the global socket pool while worker 0, whose loop
     the pools registered first, does not run. H2O reads the clock of that
     loop with no lock in destroy_expired_locked, so a run of worker 0 here
     would race in H2O itself. */
  if (worker->idx != 0)
    serve_upstream_requests(worker);

  pthread_mutex_lock(&test->mutex);
  ++test->drained;
  pthread_cond_broadcast(&test->cond);
  while (test->drained < WORKERS || test->turn != worker->idx)
    pthread_cond_wait(&test->cond, &test->mutex);
  pthread_mutex_unlock(&test->mutex);

  h2o_context_t *ctx = &test->ctxs[worker->idx];
  queue_cancelled_reply(ctx);
  CHECK(clj_proxy_context_dispose(ctx) == 0);

  pthread_mutex_lock(&test->mutex);
  ++test->turn;
  pthread_cond_broadcast(&test->cond);
  pthread_mutex_unlock(&test->mutex);
  return NULL;
}

static int listen_upstream(uint16_t *port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  struct sockaddr_in addr = {.sin_family = AF_INET,
                             .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
  CHECK(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
  CHECK(listen(fd, 128) == 0);
  socklen_t len = sizeof(addr);
  CHECK(getsockname(fd, (struct sockaddr *)&addr, &len) == 0);
  *port = ntohs(addr.sin_port);
  return fd;
}

/* Worker contexts of one configuration share global_socketpool, and
   h2o_socketpool_unregister_loop changes a pool with no lock. Each worker
   disposes its context on its thread, after every worker drained, one at a
   time. ThreadSanitizer reports a race when two disposals overlap. */
static void check_serialized_disposal(void) {
  static shared_pool_test_t test;
  uint16_t port;
  int upstream_fd = listen_upstream(&port);
  char url[64];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u/", (unsigned)port);
  h2o_mem_pool_t url_pool;
  h2o_mem_init_pool(&url_pool);
  CHECK(h2o_url_parse(&url_pool, url, SIZE_MAX, &test.upstream) == 0);

  pthread_mutex_init(&test.mutex, NULL);
  pthread_cond_init(&test.cond, NULL);
  h2o_config_init(&test.conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &test.conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(1, ca_file);
  CHECK(ssl_ctx != NULL);
  clj_proxy_configure_global(&test.conf, &timeouts, ssl_ctx);
  clj_proxy_route_t route = route_default();
  CHECK(clj_proxy_register(h2o_config_register_path(hostconf, "/api", 0),
                           &route, ssl_ctx) != NULL);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);

  for (int i = 0; i < WORKERS; ++i) {
    test.loops[i] = h2o_evloop_create();
    h2o_context_init(&test.ctxs[i], test.loops[i], &test.conf);
  }
  pthread_t threads[WORKERS];
  pool_worker_t workers[WORKERS];
  for (int i = 0; i < WORKERS; ++i) {
    workers[i] = (pool_worker_t){.test = &test, .idx = i};
    CHECK(pthread_create(&threads[i], NULL, run_pool_worker, &workers[i]) ==
          0);
  }
  for (int i = 0; i < WORKERS; ++i)
    CHECK(pthread_join(threads[i], NULL) == 0);
  CHECK(test.turn == WORKERS);
  CHECK(test.conf.proxy.global_socketpool._interval_cb.loop == NULL);

  for (int i = 0; i < WORKERS; ++i)
    h2o_evloop_destroy(test.loops[i]);
  h2o_config_dispose(&test.conf);
  h2o_mem_clear_pool(&url_pool);
  pthread_cond_destroy(&test.cond);
  pthread_mutex_destroy(&test.mutex);
  close(upstream_fd);
}

typedef struct {
  h2o_socket_t *sock;
  int done;
  int failed;
} lease_state_t;

static void on_lease_connect(h2o_socket_t *sock, const char *errstr,
                             void *data, h2o_url_t *url) {
  (void)url;
  lease_state_t *st = data;
  if (errstr != NULL) {
    st->failed = 1;
  } else {
    st->sock = sock;
  }
  st->done = 1;
}

static void check_revision_prepare_publish_rollback(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  int frees_before = marked_frees;

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);

  SSL_CTX *ssl1 = clj_proxy_client_ssl_ctx_create(1, ca_file);
  CHECK(ssl1 != NULL);
  CHECK(SSL_CTX_set_ex_data(ssl1, marker_index, &marker) == 1);
  clj_proxy_route_t r1 = route_default();
  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &r1, ssl1);
  CHECK(handler != NULL);
  clj_proxy_client_ssl_ctx_release(ssl1);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);
  CHECK(slot != NULL && slot->current != NULL && slot->prepared == NULL);
  clj_proxy_rev_t *initial_rev = slot->current;

  const char *urls2[] = {"http://127.0.0.1:2/"};
  uint32_t weights2[] = {1};
  clj_proxy_route_t r2 = {.timeouts = timeouts,
                          .target_urls = urls2,
                          .target_weights = weights2,
                          .target_count = 1,
                          .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN};
  clj_proxy_desc_t *desc2 = clj_proxy_desc_create(&r2, NULL);
  CHECK(desc2 != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, desc2) == CLJ_PROXY_PREPARE_OK);
  CHECK(slot->prepared != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, desc2) ==
        CLJ_PROXY_PREPARE_ERR);
  clj_proxy_worker_discard(&ctx, handler);
  CHECK(slot->prepared == NULL);
  CHECK(slot->current == initial_rev);

  CHECK(clj_proxy_worker_prepare(&ctx, handler, desc2) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  CHECK(slot->prepared == NULL);
  CHECK(slot->current != initial_rev);
  CHECK(slot->retiring_count == 0);
  CHECK(h2o_linklist_is_empty(&slot->retiring));
  clj_proxy_desc_release(desc2);

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  CHECK(marked_frees == frees_before + 1);
}

static void check_retiring_with_leased_socket_and_pending_dns(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  uint16_t port;
  int upstream_fd = listen_upstream(&port);
  char ip_url[64];
  char named_url[64];
  snprintf(ip_url, sizeof(ip_url), "http://127.0.0.1:%u/", (unsigned)port);
  snprintf(named_url, sizeof(named_url), "http://localhost:%u/", (unsigned)port);

  const char *urls[] = {ip_url, named_url};
  uint32_t weights[] = {1, 1};
  clj_proxy_route_t r1 = {.timeouts = timeouts,
                          .target_urls = urls,
                          .target_weights = weights,
                          .target_count = 2,
                          .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN};

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &r1, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);
  clj_proxy_rev_t *old_rev = slot->current;

  lease_state_t leased = {0};
  h2o_socketpool_connect_request_t *creq1 = NULL;
  h2o_socketpool_connect(&creq1, &old_rev->pool, NULL, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect, &leased);
  for (int i = 0; i < 500 && !leased.done; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(leased.done && !leased.failed && leased.sock != NULL);
  CHECK(old_rev->pool._shared.count == 1);

  lease_state_t dns_connect = {0};
  h2o_socketpool_connect_request_t *creq2 = NULL;
  h2o_socketpool_connect(&creq2, &old_rev->pool, NULL, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect,
                         &dns_connect);
  CHECK(old_rev->pool._shared.count == 2);

  old_rev->active_refs = 1;
  clj_proxy_route_t empty_route = {.timeouts = timeouts, .target_count = 0};
  clj_proxy_desc_t *empty_desc = clj_proxy_desc_create(&empty_route, NULL);
  CHECK(empty_desc != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, empty_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  clj_proxy_desc_release(empty_desc);
  CHECK(slot->retiring_count == 1);

  /* Zero active_refs does not free a revision with live sockets or DNS lookups */
  old_rev->active_refs = 0;
  reclaim_retiring(slot);
  CHECK(slot->retiring_count == 1);

  for (int i = 0; i < 500 && !dns_connect.done; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(dns_connect.done);
  if (dns_connect.sock != NULL)
    h2o_socket_close(dns_connect.sock);
  /* Return the leased socket: timeout was set to 0 so it closes at once */
  h2o_socketpool_return(&old_rev->pool, leased.sock);
  CHECK(old_rev->pool._shared.count == 0);

  for (int i = 0; i < 40 && slot->retiring_count > 0; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(slot->retiring_count == 0);
  CHECK(h2o_linklist_is_empty(&slot->retiring));

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  close(upstream_fd);
}

static void check_retiring_cancelled_dns_connect(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  uint16_t port;
  int upstream_fd = listen_upstream(&port);
  char named_url[64];
  snprintf(named_url, sizeof(named_url), "http://localhost:%u/", (unsigned)port);

  const char *urls[] = {named_url};
  uint32_t weights[] = {1};
  clj_proxy_route_t r1 = {.timeouts = timeouts,
                          .target_urls = urls,
                          .target_weights = weights,
                          .target_count = 1,
                          .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN};

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &r1, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);
  clj_proxy_rev_t *old_rev = slot->current;

  lease_state_t dns_connect = {0};
  h2o_socketpool_connect_request_t *creq = NULL;
  h2o_socketpool_connect(&creq, &old_rev->pool, NULL, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect,
                         &dns_connect);
  CHECK(old_rev->pool._shared.count == 1);

  clj_proxy_route_t empty_route = {.timeouts = timeouts, .target_count = 0};
  clj_proxy_desc_t *empty_desc = clj_proxy_desc_create(&empty_route, NULL);
  CHECK(empty_desc != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, empty_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  clj_proxy_desc_release(empty_desc);
  CHECK(slot->retiring_count == 1);

  if (!dns_connect.done) {
    h2o_socketpool_cancel_connect(creq);
  } else if (dns_connect.sock != NULL) {
    h2o_socket_close(dns_connect.sock);
  }
  CHECK(old_rev->pool._shared.count == 0);
  reclaim_retiring(slot);
  CHECK(slot->retiring_count == 0);
  CHECK(h2o_linklist_is_empty(&slot->retiring));

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  close(upstream_fd);
}

static void check_retiring_idle_socket_long_keepalive_drains(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  uint16_t port;
  int upstream_fd = listen_upstream(&port);
  char ip_url[64];
  snprintf(ip_url, sizeof(ip_url), "http://127.0.0.1:%u/", (unsigned)port);

  clj_proxy_timeouts_t long_ka = timeouts;
  long_ka.keepalive_timeout = 60000;
  const char *urls[] = {ip_url};
  uint32_t weights[] = {1};
  clj_proxy_route_t r1 = {.timeouts = long_ka,
                          .target_urls = urls,
                          .target_weights = weights,
                          .target_count = 1,
                          .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN};

  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &r1, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);
  clj_proxy_rev_t *old_rev = slot->current;

  lease_state_t leased = {0};
  h2o_socketpool_connect_request_t *creq = NULL;
  h2o_socketpool_connect(&creq, &old_rev->pool, NULL, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect, &leased);
  for (int i = 0; i < 500 && !leased.done; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(leased.done && !leased.failed && leased.sock != NULL);

  /* Return the socket while keepalive_timeout is 60 s so the pool holds one
   * idle exported socket and schedules its expiry timer far in the future. */
  h2o_socketpool_return(&old_rev->pool, leased.sock);
  CHECK(old_rev->pool._shared.count == 1);
  CHECK(old_rev->pool._shared.pooled_count == 1);

  clj_proxy_route_t empty_route = {.timeouts = long_ka, .target_count = 0};
  clj_proxy_desc_t *empty_desc = clj_proxy_desc_create(&empty_route, NULL);
  CHECK(empty_desc != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, empty_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  CHECK(slot->retiring_count == 0);
  CHECK(h2o_linklist_is_empty(&slot->retiring));

  /* Also verify a pinned retiring revision holding an idle socket drains at
   * context disposal once active_refs drops. */
  clj_proxy_desc_t *r1_desc = clj_proxy_desc_create(&r1, NULL);
  CHECK(r1_desc != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, r1_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  clj_proxy_desc_release(r1_desc);
  old_rev = slot->current;
  leased = (lease_state_t){0};
  creq = NULL;
  h2o_socketpool_connect(&creq, &old_rev->pool, NULL, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect, &leased);
  for (int i = 0; i < 500 && !leased.done; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(leased.done && !leased.failed && leased.sock != NULL);
  h2o_socketpool_return(&old_rev->pool, leased.sock);
  old_rev->active_refs = 1;
  CHECK(clj_proxy_worker_prepare(&ctx, handler, empty_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  clj_proxy_desc_release(empty_desc);
  CHECK(slot->retiring_count == 1);

  old_rev->active_refs = 0;
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  close(upstream_fd);
}

static void check_proxy_status_identity_formatting(void) {
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);

  h2o_iovec_t tok =
      clj_h2o_format_proxy_status_identity(&pool, H2O_STRLIT("busker-edge"));
  CHECK(h2o_memis(tok.base, tok.len, H2O_STRLIT("busker-edge")));

  h2o_iovec_t quoted =
      clj_h2o_format_proxy_status_identity(&pool, H2O_STRLIT("edge \"west\" \\1"));
  CHECK(h2o_memis(quoted.base, quoted.len,
                  H2O_STRLIT("\"edge \\\"west\\\" \\\\1\"")));

  h2o_iovec_t digit_start =
      clj_h2o_format_proxy_status_identity(&pool, H2O_STRLIT("1edge"));
  CHECK(h2o_memis(digit_start.base, digit_start.len, H2O_STRLIT("\"1edge\"")));

  h2o_iovec_t bad_ctrl =
      clj_h2o_format_proxy_status_identity(&pool, H2O_STRLIT("edge\r\nwest"));
  CHECK(bad_ctrl.base == NULL && bad_ctrl.len == 0);

  h2o_iovec_t bad_del =
      clj_h2o_format_proxy_status_identity(&pool, H2O_STRLIT("edge\x7f"));
  CHECK(bad_del.base == NULL && bad_del.len == 0);

  h2o_mem_clear_pool(&pool);
}

static int empty_upload_proceed_calls;
static const char *empty_upload_proceed_err;

static void record_empty_upload_proceed(h2o_req_t *req, const char *errstr) {
  (void)req;
  ++empty_upload_proceed_calls;
  empty_upload_proceed_err = errstr;
}

static void noop_ostream_send(h2o_ostream_t *self, h2o_req_t *req,
                              h2o_sendvec_t *bufs, size_t bufcnt,
                              h2o_send_state_t state) {
  (void)self, (void)req, (void)bufs, (void)bufcnt, (void)state;
}

static void check_empty_target_503_http1_upload(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  conf.proxy_status_identity =
      clj_h2o_format_proxy_status_identity(NULL, H2O_STRLIT("edge west"));
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  clj_proxy_route_t empty_route = {.timeouts = timeouts, .target_count = 0};
  clj_proxy_handler_t *handler =
      clj_proxy_register(pathconf, &empty_route, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  h2o_conn_t conn = {.ctx = &ctx};
  h2o_req_t req;
  h2o_init_request(&req, &conn, NULL);
  h2o_req_bind_conf(&req, hostconf, pathconf);
  req.version = 0x101;
  req.http1_is_persistent = 1;
  req.proceed_req = record_empty_upload_proceed;
  req.input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  h2o_ostream_t *ostr = h2o_add_ostream(&req, H2O_ALIGNOF(h2o_ostream_t),
                                        sizeof(h2o_ostream_t), &req._ostr_top);
  ostr->do_send = noop_ostream_send;

  empty_upload_proceed_calls = 0;
  empty_upload_proceed_err = NULL;
  CHECK(handler->super.on_req(&handler->super, &req) == 0);
  CHECK(req.res.status == 503);
  CHECK(req.http1_is_persistent == 0);
  CHECK(empty_upload_proceed_calls == 1);
  CHECK(empty_upload_proceed_err != NULL);
  CHECK(header_is(&req.res.headers, "proxy-status",
                  "\"edge west\"; error=destination_unavailable"));

  h2o_dispose_request(&req);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  free(conf.proxy_status_identity.base);
  conf.proxy_status_identity = h2o_iovec_init(NULL, 0);
  h2o_config_dispose(&conf);
}

static void check_invalid_authority_400_http1_upload(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);
  const char *urls[] = {"http://127.0.0.1:9/"};
  uint32_t weights[] = {1};
  clj_proxy_route_t route = {.timeouts = timeouts,
                             .target_urls = urls,
                             .target_weights = weights,
                             .target_count = 1,
                             .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN,
                             .host_mode = CLJ_PROXY_HOST_PRESERVE};
  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &route, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  h2o_conn_t conn = {.ctx = &ctx};
  h2o_req_t req;
  h2o_init_request(&req, &conn, NULL);
  h2o_req_bind_conf(&req, hostconf, pathconf);
  req.version = 0x101;
  req.http1_is_persistent = 1;
  req.proceed_req = record_empty_upload_proceed;
  req.scheme = &H2O_URL_SCHEME_HTTP;
  req.input.method = h2o_iovec_init(H2O_STRLIT("POST"));
  req.input.authority = h2o_iovec_init(H2O_STRLIT("bad:host:99999"));
  req.authority = req.input.authority;
  h2o_ostream_t *ostr = h2o_add_ostream(&req, H2O_ALIGNOF(h2o_ostream_t),
                                        sizeof(h2o_ostream_t), &req._ostr_top);
  ostr->do_send = noop_ostream_send;

  empty_upload_proceed_calls = 0;
  empty_upload_proceed_err = NULL;
  CHECK(handler->super.on_req(&handler->super, &req) == 0);
  CHECK(req.res.status == 400);
  CHECK(req.http1_is_persistent == 0);
  CHECK(empty_upload_proceed_calls == 1);
  CHECK(empty_upload_proceed_err != NULL);

  h2o_dispose_request(&req);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

static void check_host_header_desc_and_rev_lifecycle(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);

  const char *urls[] = {"http://127.0.0.1:9/"};
  uint32_t weights[] = {1};
  char custom_buf[] = "tenant-42.upstream.net:8443";
  clj_proxy_route_t route = {.timeouts = timeouts,
                             .target_urls = urls,
                             .target_weights = weights,
                             .target_count = 1,
                             .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN,
                             .host_header = custom_buf,
                             .host_header_len = strlen(custom_buf),
                             .host_mode = CLJ_PROXY_HOST_CUSTOM};

  /* Invalid host_mode and mismatched host_header fields are rejected. */
  clj_proxy_route_t bad = route;
  bad.host_mode = 3;
  CHECK(clj_proxy_desc_create(&bad, NULL) == NULL);
  bad = route;
  bad.host_header = NULL;
  CHECK(clj_proxy_desc_create(&bad, NULL) == NULL);
  bad = route;
  bad.host_header = "bad:65535";
  bad.host_header_len = strlen(bad.host_header);
  CHECK(clj_proxy_desc_create(&bad, NULL) == NULL);
  bad = route;
  bad.host_mode = CLJ_PROXY_HOST_PRESERVE;
  CHECK(clj_proxy_desc_create(&bad, NULL) == NULL);
  bad = route;
  bad.host_mode = CLJ_PROXY_HOST_TARGET;
  CHECK(clj_proxy_desc_create(&bad, NULL) == NULL);

  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &route, NULL);
  CHECK(handler != NULL);
  /* Overwrite caller buffer to verify descriptor copied bytes onto C heap. */
  memset(custom_buf, 'x', strlen(custom_buf));

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);
  CHECK(slot != NULL && slot->current != NULL);
  CHECK(slot->current->host_mode == CLJ_PROXY_HOST_CUSTOM);
  CHECK(slot->current->host_header != NULL);
  CHECK(h2o_memis(slot->current->host_header, slot->current->host_header_len,
                  H2O_STRLIT("tenant-42.upstream.net:8443")));

  clj_proxy_route_t target_route = {.timeouts = timeouts,
                                    .target_urls = urls,
                                    .target_weights = weights,
                                    .target_count = 1,
                                    .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN,
                                    .host_mode = CLJ_PROXY_HOST_TARGET};
  clj_proxy_desc_t *target_desc = clj_proxy_desc_create(&target_route, NULL);
  CHECK(target_desc != NULL);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, target_desc) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  clj_proxy_desc_release(target_desc);
  CHECK(slot->current->host_mode == CLJ_PROXY_HOST_TARGET);
  CHECK(slot->current->host_header == NULL);
  CHECK(slot->current->host_header_len == 0);

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

static void check_retiring_cap_and_rapid_updates_drain(void) {
  static h2o_globalconf_t conf;
  static h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_hostconf_t *hostconf = h2o_config_register_host(
      &conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  h2o_pathconf_t *pathconf = h2o_config_register_path(hostconf, "/api", 0);

  const char *urls[] = {"http://127.0.0.1:9/"};
  uint32_t weights[] = {1};
  clj_proxy_route_t non_empty = {.timeouts = timeouts,
                                 .target_urls = urls,
                                 .target_weights = weights,
                                 .target_count = 1,
                                 .balancer = CLJ_PROXY_BALANCER_ROUND_ROBIN};
  clj_proxy_route_t empty_route = {.timeouts = timeouts, .target_count = 0};

  clj_proxy_handler_t *handler = clj_proxy_register(pathconf, &non_empty, NULL);
  CHECK(handler != NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  h2o_context_init(&ctx, loop, &conf);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(&ctx, &handler->super);

  clj_proxy_desc_t *desc_full = clj_proxy_desc_create(&non_empty, NULL);
  clj_proxy_desc_t *desc_empty = clj_proxy_desc_create(&empty_route, NULL);
  CHECK(desc_full != NULL && desc_empty != NULL);

  clj_proxy_rev_t *pinned[CLJ_MAX_RETIRING_REVS];
  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i) {
    pinned[i] = slot->current;
    pinned[i]->active_refs = 1;
    CHECK(clj_proxy_worker_prepare(&ctx, handler,
                                   (i % 2 == 0) ? desc_empty : desc_full) ==
          CLJ_PROXY_PREPARE_OK);
    clj_proxy_worker_publish(&ctx, handler);
  }
  CHECK(slot->retiring_count == CLJ_MAX_RETIRING_REVS);
  CHECK(clj_proxy_worker_prepare(&ctx, handler, desc_full) ==
        CLJ_PROXY_PREPARE_CAP_FULL);

  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i)
    pinned[i]->active_refs = 0;
  CHECK(clj_proxy_worker_prepare(&ctx, handler, desc_full) ==
        CLJ_PROXY_PREPARE_OK);
  clj_proxy_worker_publish(&ctx, handler);
  CHECK(slot->retiring_count == 0);

  for (int i = 0; i < 32; ++i) {
    CHECK(clj_proxy_worker_prepare(&ctx, handler,
                                   (i % 2 == 0) ? desc_empty : desc_full) ==
          CLJ_PROXY_PREPARE_OK);
    clj_proxy_worker_publish(&ctx, handler);
  }
  clj_proxy_desc_release(desc_full);
  clj_proxy_desc_release(desc_empty);

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
}

static void check_global_proxy_revision_lifecycle(void) {
  h2o_globalconf_t conf;
  h2o_context_t ctx;
  h2o_config_init(&conf);
  h2o_config_register_host(&conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  SSL_CTX *ssl1 = clj_proxy_client_ssl_ctx_create(1, ca_file);
  CHECK(ssl1 != NULL);
  int frees_before = marked_frees;
  CHECK(SSL_CTX_set_ex_data(ssl1, marker_index, &marker) == 1);
  clj_proxy_configure_global(&conf, &timeouts, ssl1);
  clj_proxy_client_ssl_ctx_release(ssl1);

  h2o_loop_t *loop = h2o_evloop_create();
  CHECK(clj_h2o_context_init(&ctx, loop, &conf) == 0);

  clj_global_proxy_rev_t *rev0 = clj_proxy_global_pin(&ctx);
  CHECK(rev0 != NULL);
  CHECK(rev0->active_refs == 1);
  CHECK(rev0->client_ctx.io_timeout == timeouts.io_timeout);
  CHECK(rev0->client_ctx.protocol_selector.ratio.http2 == 0);
  CHECK(rev0->client_ctx.protocol_selector.ratio.http3 == 0);

  clj_proxy_timeouts_t next_timeouts = timeouts;
  next_timeouts.io_timeout = 1234;
  next_timeouts.keepalive_timeout = 5678;
  SSL_CTX *ssl2 = clj_proxy_client_ssl_ctx_create(0, NULL);
  CHECK(ssl2 != NULL);
  clj_global_proxy_desc_t *desc =
      clj_proxy_global_desc_create(&next_timeouts, ssl2);
  CHECK(desc != NULL);
  clj_proxy_client_ssl_ctx_release(ssl2);

  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_global_worker_discard(&ctx);
  clj_global_proxy_slot_t *slot = find_global_proxy_slot(&ctx);
  CHECK(slot != NULL && slot->current == rev0 && slot->prepared == NULL);

  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_global_worker_publish(&ctx);
  CHECK(slot->current != rev0);
  CHECK(slot->current->client_ctx.io_timeout == 1234);
  CHECK(slot->current->client_ctx.keepalive_timeout == 5678);
  CHECK(slot->retiring_count == 1);
  CHECK(rev0->pool.timeout == 0);

  clj_proxy_global_unpin(rev0);
  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
  CHECK(slot->retiring_count == 0);
  clj_proxy_global_worker_discard(&ctx);

  h2o_conn_t conn = {.ctx = &ctx};
  h2o_ostream_t dummy_ostr = {0};
  h2o_req_t req;
  h2o_init_request(&req, &conn, NULL);
  req._ostr_top = &dummy_ostr;
  clj_global_proxy_rev_t *req_rev = clj_proxy_global_acquire_req(&req);
  CHECK(req_rev == slot->current && req_rev->active_refs == 1);
  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_global_worker_publish(&ctx);
  CHECK(slot->retiring_count == 1);
  h2o_dispose_request(&req);
  CHECK(req_rev->active_refs == 0);

  clj_global_proxy_rev_t *pinned[CLJ_MAX_RETIRING_REVS];
  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i) {
    pinned[i] = slot->current;
    pinned[i]->active_refs = 1;
    CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
    clj_proxy_global_worker_publish(&ctx);
  }
  CHECK(slot->retiring_count == CLJ_MAX_RETIRING_REVS);
  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) ==
        CLJ_PROXY_PREPARE_CAP_FULL);
  for (int i = 0; i < CLJ_MAX_RETIRING_REVS; ++i)
    pinned[i]->active_refs = 0;

  clj_proxy_global_desc_release(desc);
  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  CHECK(marked_frees == frees_before + 1);
}

static void check_global_proxy_retiring_with_leased_socket_and_dns(void) {
  h2o_globalconf_t conf;
  h2o_context_t ctx;
  uint16_t port;
  int upstream_fd = listen_upstream(&port);
  char ip_url_str[64];
  char named_url_str[64];
  snprintf(ip_url_str, sizeof(ip_url_str), "http://127.0.0.1:%u/",
           (unsigned)port);
  snprintf(named_url_str, sizeof(named_url_str), "http://localhost:%u/",
           (unsigned)port);

  h2o_mem_pool_t url_pool;
  h2o_mem_init_pool(&url_pool);
  h2o_url_t ip_url;
  h2o_url_t named_url;
  CHECK(h2o_url_parse(&url_pool, ip_url_str, SIZE_MAX, &ip_url) == 0);
  CHECK(h2o_url_parse(&url_pool, named_url_str, SIZE_MAX, &named_url) == 0);

  h2o_config_init(&conf);
  h2o_config_register_host(&conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  clj_proxy_configure_global(&conf, &timeouts, NULL);

  h2o_loop_t *loop = h2o_evloop_create();
  CHECK(clj_h2o_context_init(&ctx, loop, &conf) == 0);
  clj_global_proxy_slot_t *slot = get_or_init_global_proxy_slot(&ctx);
  CHECK(slot != NULL && slot->current != NULL);
  clj_global_proxy_rev_t *old_rev = slot->current;

  lease_state_t leased = {0};
  h2o_socketpool_connect_request_t *creq1 = NULL;
  h2o_socketpool_connect(&creq1, &old_rev->pool, &ip_url, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect, &leased);
  for (int i = 0; i < 500 && !leased.done; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(leased.done && !leased.failed && leased.sock != NULL);
  CHECK(old_rev->pool._shared.count == 1);

  lease_state_t dns_connect = {0};
  h2o_socketpool_connect_request_t *creq2 = NULL;
  h2o_socketpool_connect(&creq2, &old_rev->pool, &named_url, ctx.loop,
                         &ctx.receivers.hostinfo_getaddr,
                         h2o_iovec_init(NULL, 0), on_lease_connect,
                         &dns_connect);
  CHECK(old_rev->pool._shared.count == 2);

  clj_global_proxy_desc_t *desc =
      clj_proxy_global_desc_create(&timeouts, NULL);
  CHECK(desc != NULL);
  CHECK(clj_proxy_global_worker_prepare(&ctx, desc) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_global_worker_publish(&ctx);
  clj_proxy_global_desc_release(desc);
  CHECK(slot->retiring_count == 1);

  reclaim_global_retiring(slot);
  CHECK(slot->retiring_count == 1);

  if (!dns_connect.done) {
    h2o_socketpool_cancel_connect(creq2);
  } else if (dns_connect.sock != NULL) {
    h2o_socket_close(dns_connect.sock);
  }
  h2o_socketpool_return(&old_rev->pool, leased.sock);
  CHECK(old_rev->pool._shared.count == 0);

  for (int i = 0; i < 40 && slot->retiring_count > 0; ++i)
    h2o_evloop_run(ctx.loop, 10);
  CHECK(slot->retiring_count == 0);
  CHECK(h2o_linklist_is_empty(&slot->retiring));

  CHECK(clj_proxy_context_dispose(&ctx) == 0);
  h2o_evloop_destroy(loop);
  h2o_config_dispose(&conf);
  h2o_mem_clear_pool(&url_pool);
  close(upstream_fd);
}

typedef struct {
  struct sockaddr_storage ss;
  socklen_t ss_len;
  int calls;
} mock_peer_state_t;

static mock_peer_state_t g_mock_peer;

static socklen_t mock_get_peername(h2o_conn_t *conn, struct sockaddr *sa) {
  (void)conn;
  ++g_mock_peer.calls;
  if (g_mock_peer.ss_len == 0)
    return 0;
  memcpy(sa, &g_mock_peer.ss, g_mock_peer.ss_len);
  return g_mock_peer.ss_len;
}

static clj_ipv4_cidr_t make_ipv4_cidr(const char *ip, uint8_t prefix_len) {
  struct in_addr addr;
  CHECK(inet_pton(AF_INET, ip, &addr) == 1);
  uint32_t mask = prefix_len == 0 ? 0u : (~0u << (32u - prefix_len));
  uint32_t host_ip = ntohl(addr.s_addr);
  return (clj_ipv4_cidr_t){.addr = host_ip & mask, .mask = mask};
}

static clj_ipv6_cidr_t make_ipv6_cidr(const char *ip, uint8_t prefix_len) {
  clj_ipv6_cidr_t out;
  memset(&out, 0, sizeof(out));
  CHECK(inet_pton(AF_INET6, ip, out.addr) == 1);
  out.prefix_len = prefix_len;
  return out;
}

static void set_mock_peer_v4(const char *ip) {
  memset(&g_mock_peer, 0, sizeof(g_mock_peer));
  struct sockaddr_in *sin = (struct sockaddr_in *)&g_mock_peer.ss;
  sin->sin_family = AF_INET;
  CHECK(inet_pton(AF_INET, ip, &sin->sin_addr) == 1);
  g_mock_peer.ss_len = sizeof(*sin);
}

static void set_mock_peer_v6(const char *ip) {
  memset(&g_mock_peer, 0, sizeof(g_mock_peer));
  struct sockaddr_in6 *sin6 = (struct sockaddr_in6 *)&g_mock_peer.ss;
  sin6->sin6_family = AF_INET6;
  CHECK(inet_pton(AF_INET6, ip, &sin6->sin6_addr) == 1);
  g_mock_peer.ss_len = sizeof(*sin6);
}

static void set_mock_peer_unix(const char *path) {
  memset(&g_mock_peer, 0, sizeof(g_mock_peer));
  struct sockaddr_un *sun = (struct sockaddr_un *)&g_mock_peer.ss;
  sun->sun_family = AF_UNIX;
  size_t len = strlen(path);
  memcpy(sun->sun_path, path, len + 1);
  g_mock_peer.ss_len = (socklen_t)(offsetof(struct sockaddr_un, sun_path) + len + 1);
}

static size_t count_headers_named(const h2o_headers_t *headers,
                                  const char *name, size_t name_len) {
  size_t n = 0;
  for (size_t i = 0; i < headers->size; ++i) {
    const h2o_iovec_t *entry_name = headers->entries[i].name;
    if (entry_name != NULL && entry_name->len == name_len &&
        h2o_lcstris(entry_name->base, entry_name->len, name, name_len))
      ++n;
  }
  return n;
}

static h2o_iovec_t first_header_named(const h2o_headers_t *headers,
                                      const char *name, size_t name_len) {
  for (size_t i = 0; i < headers->size; ++i) {
    const h2o_iovec_t *entry_name = headers->entries[i].name;
    if (entry_name != NULL && entry_name->len == name_len &&
        h2o_lcstris(entry_name->base, entry_name->len, name, name_len))
      return headers->entries[i].value;
  }
  return h2o_iovec_init(NULL, 0);
}

static void check_trusted_proxy_capture_peer(void) {
  h2o_conn_callbacks_t cbs = {.get_peername = mock_get_peername};
  h2o_conn_t conn = {.callbacks = &cbs};
  char ip_buf[INET6_ADDRSTRLEN];
  int has_ip = 0;
  int trusted = 0;

  clj_ipv4_cidr_t v4_all[] = {make_ipv4_cidr("0.0.0.0", 0)};
  clj_ipv4_cidr_t v4_exact[] = {make_ipv4_cidr("127.0.0.1", 32),
                                make_ipv4_cidr("10.0.0.0", 8)};
  clj_trusted_proxies_t tp_v4_all = {.ipv4 = v4_all, .ipv4_count = 1};
  clj_trusted_proxies_t tp_v4 = {.ipv4 = v4_exact, .ipv4_count = 2};

  set_mock_peer_v4("198.51.100.42");
  clj_proxy_capture_peer(&conn, &tp_v4_all, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(g_mock_peer.calls == 1);
  CHECK(has_ip == 1);
  CHECK(strcmp(ip_buf, "198.51.100.42") == 0);
  CHECK(trusted == 1);

  set_mock_peer_v4("10.25.30.40");
  clj_proxy_capture_peer(&conn, &tp_v4, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(g_mock_peer.calls == 1);
  CHECK(has_ip == 1 && strcmp(ip_buf, "10.25.30.40") == 0 && trusted == 1);

  set_mock_peer_v4("127.0.0.2");
  clj_proxy_capture_peer(&conn, &tp_v4, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && strcmp(ip_buf, "127.0.0.2") == 0 && trusted == 0);

  /* IPv4-mapped IPv6 peer normalizes to IPv4 and matches IPv4 CIDRs. */
  set_mock_peer_v6("::ffff:10.9.8.7");
  clj_proxy_capture_peer(&conn, &tp_v4, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(g_mock_peer.calls == 1);
  CHECK(has_ip == 1 && strcmp(ip_buf, "10.9.8.7") == 0 && trusted == 1);

  /* Non-byte-aligned IPv6 /53 prefix plus /0, /64, /128. */
  clj_ipv6_cidr_t v6_rules[] = {make_ipv6_cidr("2001:db8:abcd:1000::", 53),
                                make_ipv6_cidr("fd00:1234:5678:9abc::", 64),
                                make_ipv6_cidr("::1", 128)};
  clj_trusted_proxies_t tp_v6 = {.ipv6 = v6_rules, .ipv6_count = 3};

  set_mock_peer_v6("2001:db8:abcd:17ff::42");
  clj_proxy_capture_peer(&conn, &tp_v6, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && trusted == 1);

  set_mock_peer_v6("2001:db8:abcd:1800::1");
  clj_proxy_capture_peer(&conn, &tp_v6, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && trusted == 0);

  set_mock_peer_v6("fd00:1234:5678:9abc::1");
  clj_proxy_capture_peer(&conn, &tp_v6, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && trusted == 1);

  set_mock_peer_v6("fd00:1234:5678:9abd::1");
  clj_proxy_capture_peer(&conn, &tp_v6, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && trusted == 0);

  set_mock_peer_v6("::1");
  clj_proxy_capture_peer(&conn, &tp_v6, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && strcmp(ip_buf, "::1") == 0 && trusted == 1);

  clj_ipv6_cidr_t v6_all[] = {make_ipv6_cidr("::", 0)};
  clj_trusted_proxies_t tp_v6_all = {.ipv6 = v6_all, .ipv6_count = 1};
  set_mock_peer_v6("2606:4700:4700::1111");
  clj_proxy_capture_peer(&conn, &tp_v6_all, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && trusted == 1);

  /* IPv4-mapped IPv6 peer must NOT match IPv6 ::/0 because it normalizes to IPv4. */
  set_mock_peer_v6("::ffff:192.0.2.1");
  clj_proxy_capture_peer(&conn, &tp_v6_all, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 1 && strcmp(ip_buf, "192.0.2.1") == 0 && trusted == 0);

  /* Unix socket peers never report an IP string. */
  clj_trusted_proxies_t tp_unix = {.trust_unix = 1};
  set_mock_peer_unix("/tmp/test.sock");
  clj_proxy_capture_peer(&conn, &tp_unix, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 0 && ip_buf[0] == '\0' && trusted == 1);

  clj_trusted_proxies_t tp_empty = {0};
  set_mock_peer_unix("/tmp/test.sock");
  clj_proxy_capture_peer(&conn, &tp_empty, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 0 && ip_buf[0] == '\0' && trusted == 0);

  /* Failed get_peername yields untrusted and no IP. */
  memset(&g_mock_peer, 0, sizeof(g_mock_peer));
  clj_proxy_capture_peer(&conn, &tp_v4_all, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  CHECK(has_ip == 0 && trusted == 0);
}

static void check_prepare_forwarded_headers(void) {
  h2o_globalconf_t conf;
  h2o_config_init(&conf);
  h2o_context_t ctx = {.globalconf = &conf};
  h2o_hostconf_t hostconf = {0};
  h2o_conn_callbacks_t cbs = {.get_peername = mock_get_peername};

  size_t rec_size =
      sizeof(clj_entrypoint_hosts_t) + 2 * sizeof(h2o_hostconf_t *);
  clj_entrypoint_hosts_t *ep = calloc(1, rec_size);
  CHECK(ep != NULL);
  ep->self = ep;
  ep->entrypoint = 0;
  ep->host_count = 1;
  ep->hosts[0] = &hostconf;
  ep->hosts[1] = NULL;

  h2o_conn_t conn = {.ctx = &ctx, .hosts = ep->hosts, .callbacks = &cbs};

  /* 1. Untrusted IPv4 peer with repeated spoofed headers and spoofed scheme. */
  {
    ep->tls_enabled = 0;
    memset(&ep->trusted_proxies, 0, sizeof(ep->trusted_proxies));
    set_mock_peer_v4("198.51.100.7");
    h2o_req_t req;
    memset(&req, 0, sizeof(req));
    h2o_mem_init_pool(&req.pool);
    req.conn = &conn;
    req.input.scheme = &H2O_URL_SCHEME_HTTPS;
    req.input.authority = h2o_iovec_init(H2O_STRLIT("public.example.com"));
    /* Mix tokenized (maybe_token=1) and string-backed (maybe_token=0) entries. */
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          1, NULL, H2O_STRLIT("1.2.3.4"));
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          0, NULL, H2O_STRLIT("5.6.7.8"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-proto"), 1, NULL,
                          H2O_STRLIT("https"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-proto"), 1, NULL,
                          H2O_STRLIT("wss"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-host"), 1, NULL,
                          H2O_STRLIT("evil.example"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-host"), 1, NULL,
                          H2O_STRLIT("evil2.example"));

    clj_proxy_prepare_forwarded_headers(&req);

    CHECK(count_headers_named(&req.headers, H2O_STRLIT("x-forwarded-for")) == 1);
    CHECK(count_headers_named(&req.headers, H2O_STRLIT("x-forwarded-proto")) ==
          1);
    CHECK(count_headers_named(&req.headers, H2O_STRLIT("x-forwarded-host")) ==
          1);
    h2o_iovec_t xff =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-for"));
    h2o_iovec_t xfp =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-proto"));
    h2o_iovec_t xfh =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-host"));
    CHECK(h2o_memis(xff.base, xff.len, H2O_STRLIT("198.51.100.7")));
    CHECK(h2o_memis(xfp.base, xfp.len, H2O_STRLIT("http")));
    CHECK(h2o_memis(xfh.base, xfh.len, H2O_STRLIT("public.example.com")));
    h2o_mem_clear_pool(&req.pool);
  }

  /* 2. Trusted IPv4 peer folds repeated XFF and preserves XFP/XFH. */
  {
    clj_ipv4_cidr_t v4[] = {make_ipv4_cidr("10.0.0.0", 8)};
    ep->tls_enabled = 0;
    ep->trusted_proxies = (clj_trusted_proxies_t){.ipv4 = v4, .ipv4_count = 1};
    set_mock_peer_v4("10.0.0.9");
    h2o_req_t req;
    memset(&req, 0, sizeof(req));
    h2o_mem_init_pool(&req.pool);
    req.conn = &conn;
    req.input.authority = h2o_iovec_init(H2O_STRLIT("internal.local"));
    /* Mix tokenized and string-backed X-Forwarded-For entries. */
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          1, NULL, H2O_STRLIT("203.0.113.1"));
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          0, NULL, H2O_STRLIT("198.51.100.2"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-proto"), 1, NULL,
                          H2O_STRLIT("https"));
    h2o_add_header_by_str(&req.pool, &req.headers,
                          H2O_STRLIT("x-forwarded-host"), 1, NULL,
                          H2O_STRLIT("edge.example.com"));

    clj_proxy_prepare_forwarded_headers(&req);

    CHECK(count_headers_named(&req.headers, H2O_STRLIT("x-forwarded-for")) == 1);
    h2o_iovec_t xff =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-for"));
    h2o_iovec_t xfp =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-proto"));
    h2o_iovec_t xfh =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-host"));
    CHECK(h2o_memis(xff.base, xff.len,
                    H2O_STRLIT("203.0.113.1, 198.51.100.2, 10.0.0.9")));
    CHECK(h2o_memis(xfp.base, xfp.len, H2O_STRLIT("https")));
    CHECK(h2o_memis(xfh.base, xfh.len, H2O_STRLIT("edge.example.com")));
    h2o_mem_clear_pool(&req.pool);
  }

  /* 3. Trusted IPv4 peer fills TLS fallback proto and host when omitted. */
  {
    clj_ipv4_cidr_t v4[] = {make_ipv4_cidr("10.0.0.0", 8)};
    ep->tls_enabled = 1;
    ep->trusted_proxies = (clj_trusted_proxies_t){.ipv4 = v4, .ipv4_count = 1};
    set_mock_peer_v4("10.0.0.9");
    h2o_req_t req;
    memset(&req, 0, sizeof(req));
    h2o_mem_init_pool(&req.pool);
    req.conn = &conn;
    req.input.authority = h2o_iovec_init(H2O_STRLIT("tls.example.com"));

    clj_proxy_prepare_forwarded_headers(&req);

    h2o_iovec_t xff =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-for"));
    h2o_iovec_t xfp =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-proto"));
    h2o_iovec_t xfh =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-host"));
    CHECK(h2o_memis(xff.base, xff.len, H2O_STRLIT("10.0.0.9")));
    CHECK(h2o_memis(xfp.base, xfp.len, H2O_STRLIT("https")));
    CHECK(h2o_memis(xfh.base, xfh.len, H2O_STRLIT("tls.example.com")));
    h2o_mem_clear_pool(&req.pool);
  }

  /* 4. Trusted AF_UNIX peer preserves XFF without appending a Unix suffix. */
  {
    ep->tls_enabled = 0;
    ep->trusted_proxies = (clj_trusted_proxies_t){.trust_unix = 1};
    set_mock_peer_unix("/tmp/proxy.sock");
    h2o_req_t req;
    memset(&req, 0, sizeof(req));
    h2o_mem_init_pool(&req.pool);
    req.conn = &conn;
    req.input.authority = h2o_iovec_init(H2O_STRLIT("unix.example.com"));
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          1, NULL, H2O_STRLIT("203.0.113.5"));

    clj_proxy_prepare_forwarded_headers(&req);

    h2o_iovec_t xff =
        first_header_named(&req.headers, H2O_STRLIT("x-forwarded-for"));
    CHECK(h2o_memis(xff.base, xff.len, H2O_STRLIT("203.0.113.5")));
    h2o_mem_clear_pool(&req.pool);
  }

  /* 5. Untrusted AF_UNIX peer strips spoofed XFF and emits no XFF. */
  {
    ep->tls_enabled = 0;
    ep->trusted_proxies = (clj_trusted_proxies_t){.trust_unix = 0};
    set_mock_peer_unix("/tmp/proxy.sock");
    h2o_req_t req;
    memset(&req, 0, sizeof(req));
    h2o_mem_init_pool(&req.pool);
    req.conn = &conn;
    req.input.authority = h2o_iovec_init(H2O_STRLIT("unix.example.com"));
    h2o_add_header_by_str(&req.pool, &req.headers, H2O_STRLIT("x-forwarded-for"),
                          1, NULL, H2O_STRLIT("203.0.113.5"));

    clj_proxy_prepare_forwarded_headers(&req);

    CHECK(count_headers_named(&req.headers, H2O_STRLIT("x-forwarded-for")) == 0);
    h2o_mem_clear_pool(&req.pool);
  }

  free(ep);
  h2o_config_dispose(&conf);
}

int main(int argc, char **argv) {
  CHECK(argc == 2);
  ca_file = argv[1];
  marker_index =
      SSL_CTX_get_ex_new_index(0, NULL, NULL, NULL, count_marked_free);
  CHECK(marker_index >= 0);

  check_target_urls();
  check_forward_plan();
  check_route_forward_plan();
  check_forward_is_local();
  check_rejected_routes();
  CHECK(clj_proxy_client_ssl_ctx_create(1, "/nonexistent/ca.pem") == NULL);
  ERR_clear_error();
  check_queue_layout();
  check_drain_failure();
  check_serialized_disposal();
  check_revision_prepare_publish_rollback();
  check_retiring_with_leased_socket_and_pending_dns();
  check_retiring_cancelled_dns_connect();
  check_retiring_idle_socket_long_keepalive_drains();
  check_proxy_status_identity_formatting();
  check_empty_target_503_http1_upload();
  check_invalid_authority_400_http1_upload();
  check_host_header_desc_and_rev_lifecycle();
  check_retiring_cap_and_rapid_updates_drain();
  check_global_proxy_revision_lifecycle();
  check_global_proxy_retiring_with_leased_socket_and_dns();
  check_trusted_proxy_capture_peer();
  check_prepare_forwarded_headers();

  const char *skip = heap_skip_reason();
  if (skip != NULL) {
    for (int i = 0; i < WARMUP_ROUNDS; ++i) {
      start_stop_cycle();
      cancelled_lookup_cycle();
    }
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
  size_t cancelled = growth(cancelled_lookup_cycle);
  if (cancelled > bare + HEAP_ALLOWED_GROWTH) {
    fprintf(stderr,
            "cancelled lookups: heap grew by %zu bytes over %d rounds, "
            "%zu bytes without a lookup\n",
            cancelled, ROUNDS, bare);
    return 1;
  }
  puts("proxy lifecycle tests passed");
  return 0;
}
