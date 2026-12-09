#ifndef CLJ_H2O_PROXY_H
#define CLJ_H2O_PROXY_H

#include <h2o.h>
#include <stdint.h>

/* Static reverse proxy routes on stock lib/handler/proxy.c. Busker registers
 * them before h2o_context_init, and requests on them make no JVM upcall. */

typedef enum {
  CLJ_PROXY_URL_OK = 0,
  CLJ_PROXY_URL_INVALID = 1,
  CLJ_PROXY_URL_SCHEME_UNSUPPORTED = 2,
  CLJ_PROXY_URL_UNIX_PATH_INVALID = 3
} clj_proxy_url_status_t;

typedef enum {
  CLJ_PROXY_BALANCER_ROUND_ROBIN = 0,
  CLJ_PROXY_BALANCER_LEAST_CONN = 1
} clj_proxy_balancer_t;

/* Milliseconds, except max_buffer_size in bytes. keepalive_timeout is how
 * long an idle upstream HTTP/1.1 connection stays in its socket pool. */
typedef struct {
  uint64_t connect_timeout;
  uint64_t first_byte_timeout;
  uint64_t io_timeout;
  uint64_t keepalive_timeout;
  uint64_t max_buffer_size;
} clj_proxy_timeouts_t;

/* Header command `i` of a route is the H2O_HEADERS_CMD_* value in
 * `header_cmds[i]`, the lowercase name in `header_names[i]`, and the value in
 * `header_values[i]` (NULL for H2O_HEADERS_CMD_UNSET). */
typedef struct {
  clj_proxy_timeouts_t timeouts;
  const char *const *target_urls;
  const uint32_t *target_weights; /* 1 to H2O_SOCKETPOOL_TARGET_MAX_WEIGHT */
  const int32_t *header_cmds;
  const char *const *header_names;
  const char *const *header_values;
  /* clj_proxy_headers_size(header_count) bytes that H2O reads for as long
     as the global configuration exists */
  uint8_t *headers_storage;
  uint32_t target_count;
  uint32_t header_count;
  uint32_t balancer; /* clj_proxy_balancer_t */
  uint32_t preserve_host;
  uint32_t tunnel;
} clj_proxy_route_t;

/* Returns whether H2O can use `url` as a target of a reverse proxy socket
 * pool: an http or https URL of printable ASCII without a query or fragment,
 * with a Unix socket path that fits sockaddr_un. */
clj_proxy_url_status_t clj_proxy_target_url_check(const char *url);

/* Returns whether clj_proxy_forward_plan accepts `url`: a URL that
 * clj_proxy_target_url_check accepts, which can also have a query. */
clj_proxy_url_status_t clj_proxy_forward_url_check(const char *url);

/* A request that a Ring handler forwards to an external URL. Strings end with
 * NUL. `method` NULL keeps the method of the request. Header command `i` is
 * the H2O_HEADERS_CMD_* value in `header_cmds[i]`, the lowercase name in
 * `header_names[i]` and the value in `header_values[i]`, which is NULL for
 * H2O_HEADERS_CMD_UNSET. */
typedef struct {
  const char *url;
  const char *method;
  const int32_t *header_cmds;
  const char *const *header_names;
  const char *const *header_values;
  uint32_t header_count;
} clj_proxy_forward_t;

/* The arguments of h2o_reprocess_request for a forward. */
typedef struct {
  h2o_iovec_t method;
  const h2o_url_scheme_t *scheme;
  h2o_iovec_t authority;
  h2o_iovec_t path;
  h2o_req_overrides_t *overrides;
} clj_proxy_forward_plan_t;

/* Fills `plan` for `forward`, with `method` when forward->method is NULL.
 * Copies the URL, the method and the header commands into `pool`, because
 * lib/core/proxy.c reads them until the request is disposed. Returns 0, or -1
 * when clj_proxy_forward_url_check rejects the URL or a command is invalid. */
int clj_proxy_forward_plan(h2o_mem_pool_t *pool, h2o_iovec_t method,
                           const clj_proxy_forward_t *forward,
                           clj_proxy_forward_plan_t *plan);

/* Returns a new client SSL_CTX for upstream TLS, or NULL. With `verify_peer`
 * it verifies the peer certificate and name against the PEM bundle at
 * `ca_file`, or against the default trust store when `ca_file` is NULL.
 * Socket pools hold references via h2o_socketpool_set_ssl_ctx.
 * The caller releases its reference with clj_proxy_client_ssl_ctx_release
 * after it attaches the context. */
SSL_CTX *clj_proxy_client_ssl_ctx_create(int verify_peer, const char *ca_file);

void clj_proxy_client_ssl_ctx_release(SSL_CTX *ssl_ctx);

/* Applies the proxy defaults to `conf` and its global socket pool, which
 * uses `ssl_ctx` for https origins. Call it before h2o_context_init. Upstream
 * connections use HTTP/1.1 only. */
void clj_proxy_configure_global(h2o_globalconf_t *conf,
                                const clj_proxy_timeouts_t *timeouts,
                                SSL_CTX *ssl_ctx);

size_t clj_proxy_headers_size(uint32_t header_count);

/* Attaches a reverse proxy handler for `route` to `pathconf`. A pool with
 * an https target uses `ssl_ctx`. Returns 0, or -1 when an argument is
 * invalid. */
int clj_proxy_register(h2o_pathconf_t *pathconf,
                       const clj_proxy_route_t *route, SSL_CTX *ssl_ctx);

/* Runs the loop of `ctx` until every DNS reply queued for it is freed, then
 * calls h2o_context_dispose. Call it while no other thread runs that loop,
 * after every connection of `ctx` closed, so that every lookup is cancelled.
 * Returns 0 on success, or -1 if queued replies could not be drained (leaving
 * `ctx` undisposed and its queue free of temporary references). */
int clj_proxy_context_dispose(h2o_context_t *ctx);

#endif /* CLJ_H2O_PROXY_H */
