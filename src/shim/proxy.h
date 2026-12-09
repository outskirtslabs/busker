#ifndef CLJ_H2O_PROXY_H
#define CLJ_H2O_PROXY_H

#include <h2o.h>
#include <stdint.h>

/* Static reverse proxy routes on stock lib/handler/proxy.c. Busker registers
 * them before h2o_context_init, and requests on them make no JVM upcall.
 * Also the plans of ol.busker.proxy/forward for h2o_reprocess_request. */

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

/* Returns whether clj_proxy_forward_plan accepts `path` for a forward to a
 * route: printable ASCII that starts with "/" and has no "#". It can have a
 * query. */
clj_proxy_url_status_t clj_proxy_forward_path_check(const char *path);

/* Returns whether clj_proxy_forward_plan accepts `host` for a forward to a
 * route: printable ASCII without "/", "?", "#" or "@" that
 * h2o_url_parse_hostport reads whole, a host with an optional port below
 * 65535. */
clj_proxy_url_status_t clj_proxy_forward_host_check(const char *host);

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

#endif /* CLJ_H2O_PROXY_H */
