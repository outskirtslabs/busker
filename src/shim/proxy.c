#include "proxy.h"
#include "h2o/balancer.h"
#include "h2o/socketpool.h"
#include <errno.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <stddef.h>
#include <string.h>
#include <sys/un.h>

_Static_assert(offsetof(clj_proxy_route_t, target_urls) == 40,
               "FFM proxy route target offset");
_Static_assert(offsetof(clj_proxy_route_t, target_count) == 88,
               "FFM proxy route count offset");
_Static_assert(offsetof(clj_proxy_route_t, tunnel) == 104,
               "FFM proxy route tunnel offset");
_Static_assert(offsetof(clj_proxy_forward_t, host) == 16,
               "FFM proxy forward host offset");
_Static_assert(offsetof(clj_proxy_forward_t, header_cmds) == 32,
               "FFM proxy forward header offset");
_Static_assert(offsetof(clj_proxy_forward_t, header_count) == 56,
               "FFM proxy forward count offset");
_Static_assert(sizeof(clj_proxy_forward_t) == 64, "FFM proxy forward size");

typedef struct {
  h2o_headers_command_arg_t arg;
  h2o_iovec_t name;
} clj_proxy_header_arg_t;

/* lib/core/proxy.c writes parsed->path onto the HTTP/1.1 request line as it is,
 * so path and query bytes must be printable ASCII. Non-Unix authorities go
 * into the Host header and must also be printable ASCII, while Unix socket
 * authorities allow UTF-8 socket filenames copied by h2o_url_host_to_sun. */
static clj_proxy_url_status_t parse_url(h2o_mem_pool_t *pool, const char *url,
                                        int allow_query, h2o_url_t *parsed) {
  if (url == NULL || url[0] == '\0')
    return CLJ_PROXY_URL_INVALID;
  for (const unsigned char *p = (const unsigned char *)url; *p != '\0'; ++p) {
    if (*p <= 0x20 || *p == 0x7f || *p == '#' || (*p == '?' && !allow_query))
      return CLJ_PROXY_URL_INVALID;
  }
  if (h2o_url_parse(pool, url, SIZE_MAX, parsed) != 0)
    return CLJ_PROXY_URL_INVALID;
  if (parsed->scheme != &H2O_URL_SCHEME_HTTP &&
      parsed->scheme != &H2O_URL_SCHEME_HTTPS)
    return CLJ_PROXY_URL_SCHEME_UNSUPPORTED;
  for (size_t i = 0; i < parsed->path.len; ++i) {
    unsigned char c = (unsigned char)parsed->path.base[i];
    if (c <= 0x20 || c >= 0x7f)
      return CLJ_PROXY_URL_INVALID;
  }
  /* h2o_socketpool_create_target asserts that a Unix socket host converts to
     a sockaddr_un */
  struct sockaddr_un sa;
  const char *err = h2o_url_host_to_sun(parsed->host, &sa);
  if (err != NULL && err != h2o_url_host_to_sun_err_is_not_unix_socket)
    return CLJ_PROXY_URL_UNIX_PATH_INVALID;
  if (err == h2o_url_host_to_sun_err_is_not_unix_socket) {
    for (size_t i = 0; i < parsed->authority.len; ++i) {
      unsigned char c = (unsigned char)parsed->authority.base[i];
      if (c <= 0x20 || c >= 0x7f)
        return CLJ_PROXY_URL_INVALID;
    }
  }
  return CLJ_PROXY_URL_OK;
}

static clj_proxy_url_status_t check_url(const char *url, int allow_query) {
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  h2o_url_t parsed;
  clj_proxy_url_status_t status = parse_url(&pool, url, allow_query, &parsed);
  h2o_mem_clear_pool(&pool);
  return status;
}

clj_proxy_url_status_t clj_proxy_target_url_check(const char *url) {
  return check_url(url, 0);
}

clj_proxy_url_status_t clj_proxy_forward_url_check(const char *url) {
  return check_url(url, 1);
}

static int printable_ascii_without(const char *s, const char *excluded) {
  for (const unsigned char *p = (const unsigned char *)s; *p != '\0'; ++p) {
    if (*p <= 0x20 || *p >= 0x7f || strchr(excluded, *p) != NULL)
      return 0;
  }
  return 1;
}

/* H2O puts the path on the request line of an upstream HTTP/1.1 request as
   it is, as for a URL */
clj_proxy_url_status_t clj_proxy_forward_path_check(const char *path) {
  if (path == NULL || path[0] != '/' || !printable_ascii_without(path, "#"))
    return CLJ_PROXY_URL_INVALID;
  return CLJ_PROXY_URL_OK;
}

static int authority_valid(const char *host, size_t len) {
  if (host == NULL || len == 0)
    return 0;
  for (size_t i = 0; i < len; ++i) {
    unsigned char c = (unsigned char)host[i];
    if (c <= 0x20 || c >= 0x7f || c == '/' || c == '?' || c == '#' ||
        c == '@')
      return 0;
  }
  h2o_iovec_t name;
  uint16_t port;
  return h2o_url_parse_hostport(host, len, &name, &port) == host + len;
}

clj_proxy_url_status_t clj_proxy_forward_host_check(const char *host) {
  if (host == NULL || !authority_valid(host, strlen(host)))
    return CLJ_PROXY_URL_INVALID;
  return CLJ_PROXY_URL_OK;
}

SSL_CTX *clj_proxy_client_ssl_ctx_create(int verify_peer, const char *ca_file) {
  SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
  if (ctx == NULL)
    return NULL;
  SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
  SSL_CTX_set_session_id_context(ctx, H2O_SESSID_CTX, H2O_SESSID_CTX_LEN);
  SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_CLIENT |
                                          SSL_SESS_CACHE_NO_INTERNAL_STORE);
  SSL_CTX_sess_set_new_cb(ctx, h2o_socket_ssl_new_session_cb);
  /* The SSL_CTX ex_data frees the cache with the context */
  h2o_socket_ssl_set_session_cache(
      ctx, h2o_cache_create(H2O_CACHE_FLAG_MULTITHREADED,
                            H2O_DEFAULT_PROXY_SSL_SESSION_CACHE_CAPACITY,
                            H2O_DEFAULT_PROXY_SSL_SESSION_CACHE_DURATION,
                            h2o_socket_ssl_destroy_session_cache_entry));
  if (!verify_peer) {
    SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, NULL);
    return ctx;
  }
  if (ca_file != NULL) {
    if (SSL_CTX_load_verify_locations(ctx, ca_file, NULL) != 1) {
      ERR_clear_error();
      SSL_CTX_free(ctx);
      return NULL;
    }
  } else if (SSL_CTX_set_default_verify_paths(ctx) != 1) {
    /* Without a default trust store every peer fails verification */
    ERR_clear_error();
  }
  SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT,
                     NULL);
  return ctx;
}

void clj_proxy_client_ssl_ctx_release(SSL_CTX *ssl_ctx) {
  if (ssl_ctx != NULL)
    SSL_CTX_free(ssl_ctx);
}

void clj_proxy_configure_global(h2o_globalconf_t *conf,
                                const clj_proxy_timeouts_t *timeouts,
                                SSL_CTX *ssl_ctx) {
  if (conf == NULL || timeouts == NULL)
    return;
  conf->proxy.connect_timeout = timeouts->connect_timeout;
  conf->proxy.first_byte_timeout = timeouts->first_byte_timeout;
  conf->proxy.io_timeout = timeouts->io_timeout;
  conf->proxy.keepalive_timeout = timeouts->keepalive_timeout;
  conf->proxy.max_buffer_size = timeouts->max_buffer_size;
  /* Idle upstream HTTP/2 and HTTP/3 connections do not close when a
     generation is disposed, so upstreams use HTTP/1.1 only */
  conf->proxy.protocol_ratio.http2 = 0;
  conf->proxy.protocol_ratio.http3 = 0;
  h2o_socketpool_set_timeout(&conf->proxy.global_socketpool,
                             timeouts->keepalive_timeout);
  h2o_socketpool_set_ssl_ctx(&conf->proxy.global_socketpool, ssl_ctx);
}

size_t clj_proxy_headers_size(uint32_t header_count) {
  return ((size_t)header_count + 1) * sizeof(h2o_headers_command_t) +
         (size_t)header_count * sizeof(clj_proxy_header_arg_t);
}

/* Fills `storage`, of clj_proxy_headers_size(n) bytes, with `n` commands
 * terminated by H2O_HEADERS_CMD_NULL. The commands point to the names and
 * values. H2O compares a token name by its address, so a name that is a token
 * uses the token's buffer. */
static h2o_headers_command_t *init_headers(uint8_t *storage, uint32_t n,
                                           const int32_t *header_cmds,
                                           const char *const *names,
                                           const char *const *values) {
  h2o_headers_command_t *cmds = (h2o_headers_command_t *)storage;
  clj_proxy_header_arg_t *args = (clj_proxy_header_arg_t *)(cmds + n + 1);
  for (uint32_t i = 0; i < n; ++i) {
    const char *name = names[i];
    const char *value = values[i];
    const h2o_token_t *token = h2o_lookup_token(name, strlen(name));
    args[i].name = h2o_iovec_init(name, strlen(name));
    args[i].arg.name =
        token != NULL ? (h2o_iovec_t *)&token->buf : &args[i].name;
    args[i].arg.value = value != NULL ? h2o_iovec_init(value, strlen(value))
                                      : h2o_iovec_init(NULL, 0);
    cmds[i] = (h2o_headers_command_t){.cmd = header_cmds[i],
                                      .args = &args[i].arg,
                                      .num_args = 1,
                                      .when = H2O_HEADERS_CMD_WHEN_ALL};
  }
  cmds[n] = (h2o_headers_command_t){.cmd = H2O_HEADERS_CMD_NULL};
  return cmds;
}

static int token_char(unsigned char c);

static int canonical_header_name(const char *name) {
  if (name == NULL || name[0] == '\0')
    return 0;
  for (const unsigned char *p = (const unsigned char *)name; *p != '\0'; ++p) {
    if ((*p >= 'A' && *p <= 'Z') || !token_char(*p))
      return 0;
  }
  return 1;
}

/* host is the authority of the target. The other names are framing and
   protocol headers that H2O writes itself. Local route forwards also disallow
   expect because the shim decides 100-continue before applying header edits. */
static int header_name_editable(const char *name, int allow_expect) {
  if (!canonical_header_name(name))
    return 0;
  const h2o_token_t *token = h2o_lookup_token(name, strlen(name));
  return token == NULL ||
         (token != H2O_TOKEN_HOST &&
          (allow_expect || token != H2O_TOKEN_EXPECT) &&
          !h2o_headers_is_prohibited_name(token));
}

static int headers_valid(uint32_t n, const int32_t *cmds,
                         const char *const *names, const char *const *values,
                         int allow_expect) {
  if (n == 0)
    return 1;
  if (cmds == NULL || names == NULL || values == NULL)
    return 0;
  for (uint32_t i = 0; i < n; ++i) {
    if (names[i] == NULL || names[i][0] == '\0' ||
        !header_name_editable(names[i], allow_expect) ||
        cmds[i] <= H2O_HEADERS_CMD_NULL || cmds[i] > H2O_HEADERS_CMD_UNSET ||
        (cmds[i] != H2O_HEADERS_CMD_UNSET && values[i] == NULL))
      return 0;
  }
  return 1;
}

static int has_tls_target(const clj_proxy_route_t *route) {
  for (uint32_t i = 0; i < route->target_count; ++i)
    if (strncmp(route->target_urls[i], "https:", 6) == 0)
      return 1;
  return 0;
}

static int route_valid(const clj_proxy_route_t *route, SSL_CTX *ssl_ctx) {
  if (route->target_count == 0 || route->target_urls == NULL ||
      route->target_weights == NULL ||
      route->timeouts.max_buffer_size == 0 ||
      route->balancer > CLJ_PROXY_BALANCER_LEAST_CONN)
    return 0;
  for (uint32_t i = 0; i < route->target_count; ++i) {
    uint32_t weight = route->target_weights[i];
    if (clj_proxy_target_url_check(route->target_urls[i]) != CLJ_PROXY_URL_OK ||
        weight < 1 || weight > H2O_SOCKETPOOL_TARGET_MAX_WEIGHT)
      return 0;
  }
  if (ssl_ctx == NULL && has_tls_target(route))
    return 0;
  if (route->header_count != 0 && route->headers_storage == NULL)
    return 0;
  return headers_valid(route->header_count, route->header_cmds,
                       route->header_names, route->header_values, 1);
}

/* Returns the target of `url`, which clj_proxy_target_url_check accepts. */
static h2o_socketpool_target_t *create_target(const char *url,
                                              uint32_t weight) {
  h2o_mem_pool_t pool;
  h2o_mem_init_pool(&pool);
  h2o_url_t parsed;
  h2o_url_parse(&pool, url, SIZE_MAX, &parsed);
  h2o_socketpool_target_conf_t conf = {.weight_m1 = weight - 1};
  h2o_socketpool_target_t *target = h2o_socketpool_create_target(&parsed, &conf);
  h2o_mem_clear_pool(&pool);
  return target;
}

int clj_proxy_register(h2o_pathconf_t *pathconf,
                       const clj_proxy_route_t *route, SSL_CTX *ssl_ctx) {
  if (pathconf == NULL || route == NULL || !route_valid(route, ssl_ctx))
    return -1;

  h2o_socketpool_target_t **targets =
      h2o_mem_alloc(sizeof(*targets) * route->target_count);
  for (uint32_t i = 0; i < route->target_count; ++i)
    targets[i] = create_target(route->target_urls[i], route->target_weights[i]);

  /* lib/handler/proxy.c on_handler_dispose disposes the pool and passes it
     to free(), so it comes from the C heap, not the generation arena */
  h2o_socketpool_t *sockpool = h2o_mem_alloc(sizeof(*sockpool));
  h2o_socketpool_init_specific(
      sockpool, SIZE_MAX, targets, route->target_count,
      route->balancer == CLJ_PROXY_BALANCER_LEAST_CONN
          ? h2o_balancer_create_lc()
          : h2o_balancer_create_rr());
  free(targets);
  h2o_socketpool_set_timeout(sockpool, route->timeouts.keepalive_timeout);
  if (has_tls_target(route))
    h2o_socketpool_set_ssl_ctx(sockpool, ssl_ctx);

  h2o_proxy_config_vars_t config = {
      .connect_timeout = route->timeouts.connect_timeout,
      .first_byte_timeout = route->timeouts.first_byte_timeout,
      .io_timeout = route->timeouts.io_timeout,
      .keepalive_timeout = route->timeouts.keepalive_timeout,
      .max_buffer_size = route->timeouts.max_buffer_size,
      .happy_eyeballs =
          {.name_resolution_delay =
               H2O_DEFAULT_HAPPY_EYEBALLS_NAME_RESOLUTION_DELAY,
           .connection_attempt_delay =
               H2O_DEFAULT_HAPPY_EYEBALLS_CONNECTION_ATTEMPT_DELAY},
      .expect_mode = H2O_PROXY_EXPECT_OFF,
      .client_cert_headers = H2O_PROXY_CLIENT_CERT_HEADERS_DROP,
      .preserve_host = route->preserve_host != 0,
      .tunnel_enabled = route->tunnel != 0,
      .headers_cmds = route->header_count > 0
                          ? init_headers(route->headers_storage,
                                         route->header_count,
                                         route->header_cmds,
                                         route->header_names,
                                         route->header_values)
                          : NULL,
      .http2 = {.max_concurrent_streams =
                    H2O_DEFAULT_PROXY_HTTP2_MAX_CONCURRENT_STREAMS},
      .protocol_ratio = {.http2 = 0, .http3 = 0},
  };
  h2o_proxy_register_reverse_proxy(pathconf, &config, sockpool);
  return 0;
}

static h2o_headers_command_t *
copy_forward_headers(h2o_mem_pool_t *pool, const clj_proxy_forward_t *forward) {
  uint32_t n = forward->header_count;
  const char **names = h2o_mem_alloc_pool(pool, const char *, n);
  const char **values = h2o_mem_alloc_pool(pool, const char *, n);
  for (uint32_t i = 0; i < n; ++i) {
    names[i] = h2o_strdup(pool, forward->header_names[i], SIZE_MAX).base;
    values[i] =
        forward->header_values[i] != NULL
            ? h2o_strdup(pool, forward->header_values[i], SIZE_MAX).base
            : NULL;
  }
  uint8_t *storage = h2o_mem_alloc_pool_aligned(
      pool, H2O_ALIGNOF(h2o_headers_command_t), clj_proxy_headers_size(n));
  return init_headers(storage, n, forward->header_cmds, names, values);
}

static int token_char(unsigned char c) {
  if ((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') ||
      (c >= 'a' && c <= 'z'))
    return 1;
  switch (c) {
  case '!':
  case '#':
  case '$':
  case '%':
  case '&':
  case '\'':
  case '*':
  case '+':
  case '-':
  case '.':
  case '^':
  case '_':
  case '`':
  case '|':
  case '~':
    return 1;
  default:
    return 0;
  }
}

static int method_valid(const char *method) {
  if (method == NULL || method[0] == '\0')
    return 0;
  for (const unsigned char *p = (const unsigned char *)method; *p != '\0'; ++p)
    if (!token_char(*p))
      return 0;
  return 1;
}

int clj_proxy_forward_plan(h2o_mem_pool_t *pool, h2o_iovec_t method,
                           const h2o_url_scheme_t *scheme,
                           h2o_iovec_t authority,
                           const clj_proxy_forward_t *forward,
                           clj_proxy_forward_plan_t *plan) {
  if (pool == NULL || forward == NULL || plan == NULL ||
      (forward->url == NULL) == (forward->path == NULL) ||
      (forward->url != NULL && forward->host != NULL) ||
      (forward->method != NULL && !method_valid(forward->method)) ||
      !headers_valid(forward->header_count, forward->header_cmds,
                     forward->header_names, forward->header_values,
                     forward->path == NULL))
    return -1;
  if (forward->method != NULL) {
    int downstream_head = h2o_memis(method.base, method.len, H2O_STRLIT("HEAD"));
    int upstream_head =
        h2o_memis(forward->method, strlen(forward->method), H2O_STRLIT("HEAD"));
    if (downstream_head != upstream_head)
      return -1;
  }
  h2o_iovec_t plan_method = forward->method != NULL
                                ? h2o_strdup(pool, forward->method, SIZE_MAX)
                                : method;
  h2o_headers_command_t *cmds = forward->header_count != 0
                                    ? copy_forward_headers(pool, forward)
                                    : NULL;

  if (forward->path != NULL) {
    h2o_iovec_t effective_authority =
        forward->host != NULL
            ? h2o_iovec_init(forward->host, strlen(forward->host))
            : authority;
    if (scheme == NULL ||
        clj_proxy_forward_path_check(forward->path) != CLJ_PROXY_URL_OK ||
        !authority_valid(effective_authority.base, effective_authority.len))
      return -1;
    *plan = (clj_proxy_forward_plan_t){
        .method = plan_method,
        .scheme = scheme,
        .authority = forward->host != NULL
                         ? h2o_strdup(pool, forward->host, SIZE_MAX)
                         : authority,
        .path = h2o_strdup(pool, forward->path, SIZE_MAX),
        .overrides = NULL,
        .request_headers = cmds,
    };
    return 0;
  }

  /* The parsed authority and path point into this copy */
  h2o_iovec_t url = h2o_strdup(pool, forward->url, SIZE_MAX);
  h2o_url_t parsed;
  if (parse_url(pool, url.base, 1, &parsed) != CLJ_PROXY_URL_OK)
    return -1;
  h2o_req_overrides_t *overrides =
      h2o_mem_alloc_pool(pool, h2o_req_overrides_t, 1);
  /* NULL client_ctx and connpool select the worker's proxy client context and
     global_socketpool. lib/core/proxy.c sets location_rewrite.match to the
     origin, whose path is "/", so the prefix "/" keeps the slash between the
     authority and the path of a rewritten absolute Location. */
  *overrides = (h2o_req_overrides_t){
      .client_ctx = NULL,
      .connpool = NULL,
      .upstream = NULL,
      .location_rewrite = {.match = NULL,
                           .path_prefix = h2o_iovec_init(H2O_STRLIT("/"))},
      .proxy_expect_mode = H2O_PROXY_EXPECT_FORWARD,
      .proxy_client_cert_headers = H2O_PROXY_CLIENT_CERT_HEADERS_DROP,
      .use_proxy_protocol = 0,
      .proxy_preserve_host = 0,
      .forward_close_connection = 0,
      .headers_cmds = cmds,
  };
  *plan = (clj_proxy_forward_plan_t){
      .method = plan_method,
      .scheme = parsed.scheme,
      .authority = parsed.authority,
      .path = parsed.path,
      .overrides = overrides,
      .request_headers = NULL,
  };
  return 0;
}

/* find_hostconf of lib/core/request.c in the pinned H2O, which is static.
   H2O's loop reads hostconfs[0] before it checks for the end, so an empty
   array finds nothing here. */
static h2o_hostconf_t *find_hostconf(h2o_mem_pool_t *pool,
                                     h2o_hostconf_t **hostconfs,
                                     h2o_iovec_t authority,
                                     uint16_t default_port) {
  h2o_iovec_t hostname;
  uint16_t port;
  if (hostconfs == NULL || *hostconfs == NULL ||
      !authority_valid(authority.base, authority.len) ||
      h2o_url_parse_hostport(authority.base, authority.len, &hostname,
                             &port) != authority.base + authority.len)
    return NULL;
  if (port == 65535)
    port = default_port;
  char *hostname_lc = h2o_mem_alloc_pool(pool, char, hostname.len);
  h2o_strcopytolower(hostname_lc, hostname.base, hostname.len);
  for (; *hostconfs != NULL; ++hostconfs) {
    h2o_hostconf_t *hostconf = *hostconfs;
    if (hostconf->authority.port != port &&
        !(hostconf->authority.port == 65535 && port == default_port))
      continue;
    if (hostconf->authority.host.base[0] == '*') {
      size_t cmplen = hostconf->authority.host.len - 1;
      if (cmplen < hostname.len &&
          memcmp(hostconf->authority.host.base + 1,
                 hostname_lc + hostname.len - cmplen, cmplen) == 0)
        return hostconf;
    } else if (h2o_memis(hostconf->authority.host.base,
                         hostconf->authority.host.len, hostname_lc,
                         hostname.len)) {
      return hostconf;
    }
  }
  return NULL;
}

/* The path match of setup_pathconf in lib/core/request.c. Without a match H2O
   uses the hostconf's fallback_path, which answers 404. */
static h2o_pathconf_t *find_path(h2o_mem_pool_t *pool,
                                 const h2o_hostconf_t *hostconf,
                                 h2o_iovec_t path) {
  size_t query_at;
  size_t *norm_indexes;
  int has_null_char;
  h2o_iovec_t normalized = h2o_url_normalize_path(
      pool, path.base, path.len, &query_at, &norm_indexes, &has_null_char);
  for (size_t i = 0; i != hostconf->paths.size; ++i) {
    h2o_pathconf_t *candidate = hostconf->paths.entries[i];
    if (normalized.len >= candidate->path.len &&
        memcmp(normalized.base, candidate->path.base, candidate->path.len) ==
            0 &&
        (candidate->path.base[candidate->path.len - 1] == '/' ||
         normalized.len == candidate->path.len ||
         normalized.base[candidate->path.len] == '/'))
      return candidate;
  }
  return NULL;
}

h2o_pathconf_t *clj_proxy_forward_local_path(h2o_mem_pool_t *pool,
                                             h2o_hostconf_t **global_hosts,
                                             h2o_hostconf_t **entrypoint_hosts,
                                             const clj_proxy_forward_plan_t *plan) {
  if (pool == NULL || plan == NULL || plan->overrides != NULL ||
      plan->scheme == NULL || entrypoint_hosts == NULL)
    return NULL;
  h2o_hostconf_t *hostconf = find_hostconf(pool, global_hosts, plan->authority,
                                           plan->scheme->default_port);
  if (hostconf == NULL)
    return NULL;
  for (h2o_hostconf_t **p = entrypoint_hosts; *p != NULL; ++p) {
    if (*p == hostconf)
      return find_path(pool, hostconf, plan->path);
  }
  return NULL;
}

/* Completes H2O's forward-declared struct st_h2o_multithread_queue_t from
 * lib/common/multithread.c of the pinned H2O evloop build. H2O keeps the
 * definition private, and the drain checks a receiver's message list under
 * the queue mutex, matching how senders write it. test_proxy_lifecycle.c
 * verifies this layout. */
struct st_h2o_multithread_queue_t {
  struct {
    int write;
    h2o_socket_t *read;
  } async;
  pthread_mutex_t mutex;
  struct {
    h2o_linklist_t active;
    h2o_linklist_t inactive;
  } receivers;
};

typedef struct {
  h2o_multithread_receiver_t receiver;
  h2o_multithread_message_t message;
  int seen;
} clj_queue_fence_t;

static void on_queue_fence(h2o_multithread_receiver_t *receiver,
                           h2o_linklist_t *messages) {
  clj_queue_fence_t *fence =
      H2O_STRUCT_FROM_MEMBER(clj_queue_fence_t, receiver, receiver);
  h2o_linklist_unlink(messages->next);
  fence->seen = 1;
}

static int hostinfo_replies_queued(h2o_context_t *ctx) {
  pthread_mutex_lock(&ctx->queue->mutex);
  int queued = !h2o_linklist_is_empty(&ctx->receivers.hostinfo_getaddr._messages);
  pthread_mutex_unlock(&ctx->queue->mutex);
  return queued;
}

static void detach_queue_fence(h2o_multithread_queue_t *queue,
                               clj_queue_fence_t *fence) {
  pthread_mutex_lock(&queue->mutex);
  if (h2o_linklist_is_linked(&fence->message.link))
    h2o_linklist_unlink(&fence->message.link);
  if (h2o_linklist_is_linked(&fence->receiver._link))
    h2o_linklist_unlink(&fence->receiver._link);
  pthread_mutex_unlock(&queue->mutex);
}

/* h2o_context_dispose asserts that the hostinfo receiver holds no message. A
 * lookup that ended before its cancel leaves its reply queued until a loop
 * turn delivers it, and one h2o_evloop_run call does not show that the turn
 * read the queue. The queue delivers active receivers in the order they
 * became active, so the fence arrives after every reply queued before it.
 * Fails cleanly without disposing `ctx` if the event loop errors or the fence
 * does not arrive within bounded polls. */
int clj_proxy_context_dispose(h2o_context_t *ctx) {
  if (ctx == NULL)
    return -1;
  if (!hostinfo_replies_queued(ctx)) {
    h2o_context_dispose(ctx);
    return 0;
  }
  clj_queue_fence_t fence;
  h2o_multithread_register_receiver(ctx->queue, &fence.receiver,
                                    on_queue_fence);
  int ok = 1;
  for (int round = 0; ok && round < 16; ++round) {
    fence.message = (h2o_multithread_message_t){{NULL}};
    fence.seen = 0;
    h2o_multithread_send_message(&fence.receiver, &fence.message);
    int polls = 0;
    while (!fence.seen) {
      errno = 0;
      int rc = h2o_evloop_run(ctx->loop, 10);
      if (rc != 0 && errno != EINTR) {
        ok = 0;
        break;
      }
      if (++polls >= 20 && !fence.seen) {
        ok = 0;
        break;
      }
    }
    if (ok && !hostinfo_replies_queued(ctx))
      break;
  }
  if (ok && hostinfo_replies_queued(ctx))
    ok = 0;
  detach_queue_fence(ctx->queue, &fence);
  if (!ok)
    return -1;
  h2o_context_dispose(ctx);
  return 0;
}
