#ifndef CLJ_H2O_PROXY_H
#define CLJ_H2O_PROXY_H

#include <h2o.h>
#include <stdint.h>

/* Dynamic per-worker reverse proxy routes built on stock libh2o primitives.
 * Busker registers one stable handler per :proxy route path before
 * h2o_context_init, and each worker holds a private revision with a
 * worker-local socket pool. Also the plans of ol.busker.proxy/forward for
 * h2o_reprocess_request. */

#define CLJ_MAX_RETIRING_REVS 16
#define CLJ_RECLAIM_INTERVAL_MS 50

typedef struct st_clj_proxy_desc_t clj_proxy_desc_t;
typedef struct st_clj_proxy_handler_t clj_proxy_handler_t;
typedef struct st_clj_global_proxy_desc_t clj_global_proxy_desc_t;
typedef struct st_clj_global_proxy_rev_t clj_global_proxy_rev_t;

typedef enum {
  CLJ_PROXY_PREPARE_OK = 0,
  CLJ_PROXY_PREPARE_ERR = -1,
  CLJ_PROXY_PREPARE_CAP_FULL = -2
} clj_proxy_prepare_status_t;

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

typedef enum {
  CLJ_PROXY_HOST_PRESERVE = 0,
  CLJ_PROXY_HOST_TARGET = 1,
  CLJ_PROXY_HOST_CUSTOM = 2
} clj_proxy_host_mode_t;

typedef struct {
  uint32_t addr;
  uint32_t mask;
} clj_ipv4_cidr_t;

typedef struct {
  uint8_t addr[16];
  uint8_t prefix_len;
} clj_ipv6_cidr_t;

typedef struct {
  const clj_ipv4_cidr_t *ipv4;
  size_t ipv4_count;
  const clj_ipv6_cidr_t *ipv6;
  size_t ipv6_count;
  uint8_t trust_unix;
} clj_trusted_proxies_t;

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
  const char *host_header;
  size_t host_header_len;
  uint32_t target_count;
  uint32_t header_count;
  uint32_t balancer; /* clj_proxy_balancer_t */
  uint32_t tunnel;
  uint8_t host_mode; /* clj_proxy_host_mode_t */
} clj_proxy_route_t;

/* Copies `route` and takes a reference on `ssl_ctx` (when an https target is
 * present) into an immutable C-heap descriptor. Returns NULL when `route` is
 * invalid or allocation fails. */
clj_proxy_desc_t *clj_proxy_desc_create(const clj_proxy_route_t *route,
                                        SSL_CTX *ssl_ctx);

/* Releases a descriptor created by clj_proxy_desc_create. */
void clj_proxy_desc_release(clj_proxy_desc_t *desc);

/* Registers a dynamic Busker proxy handler on `pathconf` with `route` as its
 * initial revision. Returns the handler pointer, or NULL on error. */
clj_proxy_handler_t *clj_proxy_register(h2o_pathconf_t *pathconf,
                                        const clj_proxy_route_t *route,
                                        SSL_CTX *ssl_ctx);

/* Prepares a candidate revision from `desc` on `ctx`'s worker slot for
 * `handler`. Must run on `ctx`'s event loop thread. */
clj_proxy_prepare_status_t
clj_proxy_worker_prepare(h2o_context_t *ctx, clj_proxy_handler_t *handler,
                         const clj_proxy_desc_t *desc);

/* Publishes the prepared candidate revision on `ctx`'s worker slot for
 * `handler` and moves the previous revision to the retiring list. Must run on
 * `ctx`'s event loop thread. */
void clj_proxy_worker_publish(h2o_context_t *ctx, clj_proxy_handler_t *handler);

/* Discards the prepared candidate revision on `ctx`'s worker slot for
 * `handler`. Must run on `ctx`'s event loop thread. */
void clj_proxy_worker_discard(h2o_context_t *ctx, clj_proxy_handler_t *handler);

/* Copies `timeouts` and takes a reference on `ssl_ctx` (when non-NULL) into an
 * immutable C-heap descriptor for worker-local global proxy revisions. */
clj_global_proxy_desc_t *
clj_proxy_global_desc_create(const clj_proxy_timeouts_t *timeouts,
                             SSL_CTX *ssl_ctx);

/* Releases a global proxy descriptor created by clj_proxy_global_desc_create. */
void clj_proxy_global_desc_release(clj_global_proxy_desc_t *desc);

/* Prepares a candidate worker-local global proxy revision from `desc` on `ctx`.
 * Must run on `ctx`'s event loop thread. */
clj_proxy_prepare_status_t
clj_proxy_global_worker_prepare(h2o_context_t *ctx,
                                const clj_global_proxy_desc_t *desc);

/* Publishes the prepared worker-local global proxy revision on `ctx` and moves
 * the previous revision to the retiring list. Must run on `ctx`'s event loop
 * thread. */
void clj_proxy_global_worker_publish(h2o_context_t *ctx);

/* Discards the prepared worker-local global proxy revision on `ctx`. Must run
 * on `ctx`'s event loop thread. */
void clj_proxy_global_worker_discard(h2o_context_t *ctx);

/* Pins and returns `ctx`'s current worker-local global proxy revision. Must run
 * on `ctx`'s event loop thread. Pair with clj_proxy_global_unpin. */
clj_global_proxy_rev_t *clj_proxy_global_pin(h2o_context_t *ctx);

/* Releases one pin acquired by clj_proxy_global_pin. Must run on the worker's
 * event loop thread. */
void clj_proxy_global_unpin(clj_global_proxy_rev_t *rev);

/* Pins `req->conn->ctx`'s current worker-local global proxy revision onto
 * `req->pool` (LIFO destructor releases the pin after libh2o cancels any
 * upstream client) and returns the revision, or NULL on allocation failure. */
clj_global_proxy_rev_t *clj_proxy_global_acquire_req(h2o_req_t *req);

h2o_httpclient_ctx_t *clj_proxy_global_client_ctx(clj_global_proxy_rev_t *rev);

h2o_httpclient_connection_pool_t *
clj_proxy_global_connpool(clj_global_proxy_rev_t *rev);

/* Initializes `ctx` with `h2o_context_init` and verifies that every Busker
 * proxy handler and response header filter initialized its worker slot.
 * On allocation failure, disposes `ctx` and returns -1 without aborting. */
int clj_h2o_context_init(h2o_context_t *ctx, h2o_loop_t *loop,
                         h2o_globalconf_t *conf);

/* Direct drain and init-check hooks implemented in route_path.c and called by
 * proxy.c during context initialization and disposal. */
void clj_headers_prepare_context_drain(h2o_context_t *ctx);
int clj_headers_context_drained(h2o_context_t *ctx);
int clj_headers_context_slots_ready(h2o_context_t *ctx);

/* Returns whether H2O can use `url` as a target of a reverse proxy socket
 * pool: an http or https URL of printable ASCII without a query or fragment,
 * with a Unix socket path that fits sockaddr_un. */
clj_proxy_url_status_t clj_proxy_target_url_check(const char *url);

/* Returns whether clj_proxy_forward_plan accepts `url`: a URL that
 * clj_proxy_target_url_check accepts, which can also have a query. */
clj_proxy_url_status_t clj_proxy_forward_url_check(const char *url);

/* Returns whether clj_proxy_forward_plan accepts `path` for a forward to a
 * route: printable ASCII that starts with "/" and has no "#". It can have a
 * query. */
clj_proxy_url_status_t clj_proxy_forward_path_check(const char *path);

/* Returns 1 when `host` of `len` bytes is a valid Host authority (bracketed
 * IPv6 literal or unbracketed host of [A-Za-z0-9._~-], with optional port
 * 1..65534, consumed completely by h2o_url_parse_hostport), else 0. */
int clj_proxy_authority_valid(const char *host, size_t len);

/* Returns whether clj_proxy_forward_plan accepts `host` for a forward to a
 * route. */
clj_proxy_url_status_t clj_proxy_forward_host_check(const char *host);

/* Returns whether `:host-header` accepts `host` as a custom authority. */
clj_proxy_url_status_t clj_proxy_host_header_check(const char *host);

/* A request that a Ring handler forwards. Exactly one of `url` and `path` is
 * set. With `url`, lib/core/proxy.c sends the request to that URL. With
 * `path`, H2O processes the request again for that path and query, at the
 * authority `host`, or at the authority of the request when `host` is NULL.
 * Strings end with NUL. `method` NULL keeps the method of the request. Header
 * command `i` is the H2O_HEADERS_CMD_* value in `header_cmds[i]`, the
 * lowercase name in `header_names[i]` and the value in `header_values[i]`,
 * which is NULL for H2O_HEADERS_CMD_UNSET. */
typedef struct {
  const char *url;
  const char *path;
  const char *host;
  const char *method;
  const int32_t *header_cmds;
  const char *const *header_names;
  const char *const *header_values;
  uint32_t header_count;
} clj_proxy_forward_t;

/* The arguments of h2o_reprocess_request for a forward. A forward to a URL
 * has `overrides`, which carry its header commands. A forward to a route has
 * NULL `overrides`, and its header commands are in `request_headers`, ended by
 * H2O_HEADERS_CMD_NULL, or NULL without commands. They edit req->headers,
 * which the route then gets as the request headers. */
typedef struct {
  h2o_iovec_t method;
  const h2o_url_scheme_t *scheme;
  h2o_iovec_t authority;
  h2o_iovec_t path;
  h2o_req_overrides_t *overrides;
  h2o_headers_command_t *request_headers;
} clj_proxy_forward_plan_t;

/* Fills `plan` for `forward` of a request with `method`, `scheme` and
 * `authority`. A forward to a route keeps `scheme`, and keeps `method` and
 * `authority` unless `forward` sets them. Copies the strings and the header
 * commands into `pool`, because H2O reads them until the request is disposed.
 * Returns 0, or -1 when the target, the method or a command is invalid. A
 * command must not name host, or a header that h2o_headers_is_prohibited_name
 * rejects. */
int clj_proxy_forward_plan(h2o_mem_pool_t *pool, h2o_iovec_t method,
                           const h2o_url_scheme_t *scheme,
                           h2o_iovec_t authority,
                           const clj_proxy_forward_t *forward,
                           clj_proxy_forward_plan_t *plan);

/* Returns the path that h2o_reprocess_request with the route `plan` and no
 * overrides selects, when it is a path of a hostconf of `entrypoint_hosts`,
 * else NULL. h2o_reprocess_request takes the first hostconf of `global_hosts`,
 * which is globalconf->hosts, that matches the authority, as find_hostconf of
 * lib/core/request.c does, and gives the request to lib/core/proxy.c when
 * none matches. `entrypoint_hosts` is the hosts array of the accepting
 * entrypoint, req->conn->hosts. globalconf->fallback_host and the
 * fallback_path of a hostconf never count. Allocates from `pool`. */
h2o_pathconf_t *clj_proxy_forward_local_path(h2o_mem_pool_t *pool,
                                             h2o_hostconf_t **global_hosts,
                                             h2o_hostconf_t **entrypoint_hosts,
                                             const clj_proxy_forward_plan_t *plan);

/* Sends a plain-text response with `status`, `reason`, and `body_str`,
 * optionally adding one extra response header, and terminates any unread
 * upload per protocol so HTTP/1.1 connections do not hang waiting on
 * proceed_req. */
int clj_h2o_send_plain_response(h2o_req_t *req, int status, const char *reason,
                                const char *body_str, size_t body_len,
                                const char *extra_name, size_t extra_name_len,
                                h2o_iovec_t extra_value);

/* Formats a Proxy-Status identity as an RFC 8941 sf-token or sf-string,
 * matching H2O's proxy.proxy-status.identity configurator. Returns an empty
 * iovec when `s` is NULL, empty, or contains non-printable ASCII bytes. */
h2o_iovec_t clj_h2o_format_proxy_status_identity(h2o_mem_pool_t *pool,
                                                 const char *s, size_t len);

/* Takes one peer address snapshot via get_peername, formats any IPv4/IPv6
 * peer into `ip_buf` (normalizing IPv4-mapped IPv6 to IPv4), and reports
 * whether the peer matches `tp`. */
void clj_proxy_capture_peer(h2o_conn_t *conn, const clj_trusted_proxies_t *tp,
                            char *ip_buf, size_t ip_buf_len, int *out_has_ip,
                            int *out_trusted);

/* Sanitizes and populates x-forwarded-for, x-forwarded-proto, and
 * x-forwarded-host on `req->headers` according to the accepting entrypoint's
 * trusted-proxies policy and TLS setting. Call only before an upstream
 * h2o_reprocess_request. */
void clj_proxy_prepare_forwarded_headers(h2o_req_t *req);

#endif /* CLJ_H2O_PROXY_H */
