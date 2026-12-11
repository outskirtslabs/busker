#include "shim.h"
#include "h2o/balancer.h"
#include "h2o/socketpool.h"
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>

_Static_assert(sizeof(clj_ipv4_cidr_t) == 8, "FFM ipv4 cidr size");
_Static_assert(offsetof(clj_ipv4_cidr_t, mask) == 4, "FFM ipv4 cidr mask");
_Static_assert(sizeof(clj_ipv6_cidr_t) == 17, "FFM ipv6 cidr size");
_Static_assert(offsetof(clj_ipv6_cidr_t, prefix_len) == 16,
               "FFM ipv6 cidr prefix_len");
_Static_assert(offsetof(clj_trusted_proxies_t, ipv4) == 0,
               "FFM trusted proxies ipv4 offset");
_Static_assert(offsetof(clj_trusted_proxies_t, ipv4_count) == 8,
               "FFM trusted proxies ipv4_count offset");
_Static_assert(offsetof(clj_trusted_proxies_t, ipv6) == 16,
               "FFM trusted proxies ipv6 offset");
_Static_assert(offsetof(clj_trusted_proxies_t, ipv6_count) == 24,
               "FFM trusted proxies ipv6_count offset");
_Static_assert(offsetof(clj_trusted_proxies_t, trust_unix) == 32,
               "FFM trusted proxies trust_unix offset");
_Static_assert(sizeof(clj_trusted_proxies_t) == 40,
               "FFM trusted proxies size");

_Static_assert(offsetof(clj_proxy_route_t, target_urls) == 40,
               "FFM proxy route target offset");
_Static_assert(offsetof(clj_proxy_route_t, host_header) == 80,
               "FFM proxy route host_header offset");
_Static_assert(offsetof(clj_proxy_route_t, host_header_len) == 88,
               "FFM proxy route host_header_len offset");
_Static_assert(offsetof(clj_proxy_route_t, target_count) == 96,
               "FFM proxy route count offset");
_Static_assert(offsetof(clj_proxy_route_t, tunnel) == 108,
               "FFM proxy route tunnel offset");
_Static_assert(offsetof(clj_proxy_route_t, host_mode) == 112,
               "FFM proxy route host_mode offset");
_Static_assert(sizeof(clj_proxy_route_t) == 120, "FFM proxy route size");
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

static int unbracketed_host_char(unsigned char c) {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
         (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' ||
         c == '~';
}

int clj_proxy_authority_valid(const char *host, size_t len) {
  if (host == NULL || len == 0)
    return 0;
  size_t pos = 0;
  if (host[0] == '[') {
    size_t close_pos = 1;
    while (close_pos < len && host[close_pos] != ']') {
      unsigned char c = (unsigned char)host[close_pos];
      if (c <= 0x20 || c >= 0x7f)
        return 0;
      ++close_pos;
    }
    if (close_pos >= len || close_pos == 1)
      return 0;
    size_t inner_len = close_pos - 1;
    if (inner_len >= INET6_ADDRSTRLEN)
      return 0;
    char addr_buf[INET6_ADDRSTRLEN];
    memcpy(addr_buf, host + 1, inner_len);
    addr_buf[inner_len] = '\0';
    struct in6_addr in6;
    if (inet_pton(AF_INET6, addr_buf, &in6) != 1)
      return 0;
    pos = close_pos + 1;
  } else {
    while (pos < len && host[pos] != ':') {
      if (!unbracketed_host_char((unsigned char)host[pos]))
        return 0;
      ++pos;
    }
    if (pos == 0)
      return 0;
  }
  if (pos < len) {
    if (host[pos] != ':')
      return 0;
    ++pos;
    if (pos >= len)
      return 0;
    uint32_t port_val = 0;
    for (; pos < len; ++pos) {
      unsigned char c = (unsigned char)host[pos];
      if (c < '0' || c > '9')
        return 0;
      port_val = port_val * 10u + (uint32_t)(c - '0');
      if (port_val > 65534u)
        return 0;
    }
    if (port_val == 0)
      return 0;
  }
  h2o_iovec_t name;
  uint16_t port;
  return h2o_url_parse_hostport(host, len, &name, &port) == host + len;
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

clj_proxy_url_status_t clj_proxy_host_header_check(const char *host) {
  if (host == NULL || !clj_proxy_authority_valid(host, strlen(host)))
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
  /* Busker prepares x-forwarded-* headers before upstream reprocessing. */
  conf->proxy.emit_x_forwarded_headers = 0;
  conf->proxy.preserve_x_forwarded_proto = 1;
  h2o_socketpool_set_timeout(&conf->proxy.global_socketpool,
                             timeouts->keepalive_timeout);
  h2o_socketpool_set_ssl_ctx(&conf->proxy.global_socketpool, ssl_ctx);
}

static size_t clj_proxy_headers_size(uint32_t header_count) {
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
  if (route->timeouts.max_buffer_size == 0 ||
      route->balancer > CLJ_PROXY_BALANCER_LEAST_CONN ||
      route->host_mode > CLJ_PROXY_HOST_CUSTOM)
    return 0;
  if (route->host_mode == CLJ_PROXY_HOST_CUSTOM) {
    if (route->host_header == NULL || route->host_header_len == 0 ||
        !clj_proxy_authority_valid(route->host_header, route->host_header_len))
      return 0;
  } else if (route->host_header != NULL || route->host_header_len != 0) {
    return 0;
  }
  if (route->target_count > 0 &&
      (route->target_urls == NULL || route->target_weights == NULL))
    return 0;
  for (uint32_t i = 0; i < route->target_count; ++i) {
    uint32_t weight = route->target_weights[i];
    if (clj_proxy_target_url_check(route->target_urls[i]) != CLJ_PROXY_URL_OK ||
        weight < 1 || weight > H2O_SOCKETPOOL_TARGET_MAX_WEIGHT)
      return 0;
  }
  if (ssl_ctx == NULL && has_tls_target(route))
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

struct st_clj_proxy_desc_t {
  clj_proxy_timeouts_t timeouts;
  char **target_urls;
  uint32_t *target_weights;
  int32_t *header_cmds;
  char **header_names;
  char **header_values;
  char *host_header;
  size_t host_header_len;
  SSL_CTX *ssl_ctx;
  uint32_t target_count;
  uint32_t header_count;
  uint32_t balancer;
  uint32_t tunnel;
  uint8_t host_mode;
};

typedef struct st_clj_proxy_rev_t {
  h2o_linklist_t link;
  h2o_socketpool_t pool;
  h2o_httpclient_connection_pool_t connpool;
  h2o_httpclient_ctx_t client_ctx;
  h2o_headers_command_t *headers_cmds;
  uint8_t *headers_storage;
  char *host_header;
  size_t host_header_len;
  uint32_t target_count;
  uint32_t active_refs;
  int pool_initialized;
  uint8_t host_mode;
} clj_proxy_rev_t;

typedef struct {
  clj_proxy_rev_t *rev;
} clj_proxy_rev_pin_t;

typedef struct st_clj_proxy_worker_slot_t {
  h2o_context_t *ctx;
  clj_proxy_rev_t *current;
  clj_proxy_rev_t *prepared;
  h2o_linklist_t retiring;
  uint32_t retiring_count;
  h2o_timer_t reclaim_timer;
} clj_proxy_worker_slot_t;

struct st_clj_proxy_handler_t {
  h2o_handler_t super;
  clj_proxy_desc_t *initial_desc;
};

static char *dup_cstr(const char *s) {
  size_t len = strlen(s) + 1;
  char *copy = malloc(len);
  if (copy != NULL)
    memcpy(copy, s, len);
  return copy;
}

void clj_proxy_desc_release(clj_proxy_desc_t *desc) {
  if (desc == NULL)
    return;
  if (desc->target_urls != NULL) {
    for (uint32_t i = 0; i < desc->target_count; ++i)
      free(desc->target_urls[i]);
    free(desc->target_urls);
  }
  free(desc->target_weights);
  free(desc->header_cmds);
  if (desc->header_names != NULL) {
    for (uint32_t i = 0; i < desc->header_count; ++i)
      free(desc->header_names[i]);
    free(desc->header_names);
  }
  if (desc->header_values != NULL) {
    for (uint32_t i = 0; i < desc->header_count; ++i)
      free(desc->header_values[i]);
    free(desc->header_values);
  }
  free(desc->host_header);
  if (desc->ssl_ctx != NULL)
    SSL_CTX_free(desc->ssl_ctx);
  free(desc);
}

clj_proxy_desc_t *clj_proxy_desc_create(const clj_proxy_route_t *route,
                                        SSL_CTX *ssl_ctx) {
  if (route == NULL || !route_valid(route, ssl_ctx))
    return NULL;
  clj_proxy_desc_t *desc = calloc(1, sizeof(*desc));
  if (desc == NULL)
    return NULL;
  desc->timeouts = route->timeouts;
  desc->target_count = route->target_count;
  desc->header_count = route->header_count;
  desc->balancer = route->balancer;
  desc->tunnel = route->tunnel;
  desc->host_mode = route->host_mode;
  if (route->host_mode == CLJ_PROXY_HOST_CUSTOM) {
    desc->host_header = malloc(route->host_header_len + 1);
    if (desc->host_header == NULL) {
      clj_proxy_desc_release(desc);
      return NULL;
    }
    memcpy(desc->host_header, route->host_header, route->host_header_len);
    desc->host_header[route->host_header_len] = '\0';
    desc->host_header_len = route->host_header_len;
  }

  if (route->target_count > 0) {
    desc->target_urls = calloc(route->target_count, sizeof(char *));
    desc->target_weights = calloc(route->target_count, sizeof(uint32_t));
    if (desc->target_urls == NULL || desc->target_weights == NULL) {
      clj_proxy_desc_release(desc);
      return NULL;
    }
    for (uint32_t i = 0; i < route->target_count; ++i) {
      desc->target_urls[i] = dup_cstr(route->target_urls[i]);
      if (desc->target_urls[i] == NULL) {
        clj_proxy_desc_release(desc);
        return NULL;
      }
      desc->target_weights[i] = route->target_weights[i];
    }
  }

  if (route->header_count > 0) {
    desc->header_cmds = calloc(route->header_count, sizeof(int32_t));
    desc->header_names = calloc(route->header_count, sizeof(char *));
    desc->header_values = calloc(route->header_count, sizeof(char *));
    if (desc->header_cmds == NULL || desc->header_names == NULL ||
        desc->header_values == NULL) {
      clj_proxy_desc_release(desc);
      return NULL;
    }
    for (uint32_t i = 0; i < route->header_count; ++i) {
      desc->header_cmds[i] = route->header_cmds[i];
      desc->header_names[i] = dup_cstr(route->header_names[i]);
      if (desc->header_names[i] == NULL) {
        clj_proxy_desc_release(desc);
        return NULL;
      }
      if (route->header_values[i] != NULL) {
        desc->header_values[i] = dup_cstr(route->header_values[i]);
        if (desc->header_values[i] == NULL) {
          clj_proxy_desc_release(desc);
          return NULL;
        }
      }
    }
  }

  if (has_tls_target(route)) {
    SSL_CTX_up_ref(ssl_ctx);
    desc->ssl_ctx = ssl_ctx;
  }
  return desc;
}

static h2o_headers_command_t *
init_heap_headers(uint32_t n, const int32_t *header_cmds,
                  char *const *names, char *const *values,
                  uint8_t **out_storage) {
  size_t base_size = clj_proxy_headers_size(n);
  size_t str_bytes = 0;
  for (uint32_t i = 0; i < n; ++i) {
    str_bytes += strlen(names[i]) + 1;
    if (values[i] != NULL)
      str_bytes += strlen(values[i]) + 1;
  }
  uint8_t *storage = malloc(base_size + str_bytes);
  const char **ptrs = malloc(sizeof(*ptrs) * (size_t)n * 2);
  if (storage == NULL || ptrs == NULL) {
    free(storage);
    free(ptrs);
    return NULL;
  }
  const char **name_copies = ptrs;
  const char **value_copies = ptrs + n;
  char *dst = (char *)(storage + base_size);
  for (uint32_t i = 0; i < n; ++i) {
    size_t name_len = strlen(names[i]);
    memcpy(dst, names[i], name_len + 1);
    name_copies[i] = dst;
    dst += name_len + 1;

    if (values[i] != NULL) {
      size_t value_len = strlen(values[i]);
      memcpy(dst, values[i], value_len + 1);
      value_copies[i] = dst;
      dst += value_len + 1;
    } else {
      value_copies[i] = NULL;
    }
  }
  h2o_headers_command_t *cmds =
      init_headers(storage, n, header_cmds, name_copies, value_copies);
  free(ptrs);
  *out_storage = storage;
  return cmds;
}

static void dispose_rev(clj_proxy_rev_t *rev) {
  if (rev == NULL)
    return;
  if (rev->pool_initialized)
    h2o_socketpool_dispose(&rev->pool);
  free(rev->headers_storage);
  free(rev->host_header);
  free(rev);
}

static clj_proxy_rev_t *create_rev(h2o_context_t *ctx,
                                   const clj_proxy_desc_t *desc) {
  clj_proxy_rev_t *rev = calloc(1, sizeof(*rev));
  if (rev == NULL)
    return NULL;
  rev->target_count = desc->target_count;
  rev->host_mode = desc->host_mode;
  if (desc->host_mode == CLJ_PROXY_HOST_CUSTOM) {
    rev->host_header = malloc(desc->host_header_len + 1);
    if (rev->host_header == NULL) {
      dispose_rev(rev);
      return NULL;
    }
    memcpy(rev->host_header, desc->host_header, desc->host_header_len);
    rev->host_header[desc->host_header_len] = '\0';
    rev->host_header_len = desc->host_header_len;
  }

  if (desc->header_count > 0) {
    rev->headers_cmds = init_heap_headers(desc->header_count, desc->header_cmds,
                                          desc->header_names,
                                          desc->header_values,
                                          &rev->headers_storage);
    if (rev->headers_cmds == NULL) {
      dispose_rev(rev);
      return NULL;
    }
  }

  if (desc->target_count > 0) {
    h2o_socketpool_target_t **targets =
        malloc(sizeof(*targets) * desc->target_count);
    if (targets == NULL) {
      dispose_rev(rev);
      return NULL;
    }
    for (uint32_t i = 0; i < desc->target_count; ++i)
      targets[i] = create_target(desc->target_urls[i], desc->target_weights[i]);

    h2o_socketpool_init_specific(
        &rev->pool, SIZE_MAX, targets, desc->target_count,
        desc->balancer == CLJ_PROXY_BALANCER_LEAST_CONN
            ? h2o_balancer_create_lc()
            : h2o_balancer_create_rr());
    free(targets);
    h2o_socketpool_set_timeout(&rev->pool, desc->timeouts.keepalive_timeout);
    if (desc->ssl_ctx != NULL)
      h2o_socketpool_set_ssl_ctx(&rev->pool, desc->ssl_ctx);
    h2o_socketpool_register_loop(&rev->pool, ctx->loop);
    h2o_httpclient_connection_pool_init(&rev->connpool, &rev->pool);

    /* Keep HTTP/2 and HTTP/3 protocol ratios at 0 because revision reclamation
     * counts socketpool sockets and HTTP/3 upstream clients bypass it. */
    rev->client_ctx = (h2o_httpclient_ctx_t){
        .loop = ctx->loop,
        .getaddr_receiver = &ctx->receivers.hostinfo_getaddr,
        .io_timeout = desc->timeouts.io_timeout,
        .connect_timeout = desc->timeouts.connect_timeout,
        .first_byte_timeout = desc->timeouts.first_byte_timeout,
        .keepalive_timeout = desc->timeouts.keepalive_timeout,
        .max_buffer_size = desc->timeouts.max_buffer_size,
        .tunnel_enabled = desc->tunnel != 0,
        .protocol_selector = {.ratio = {.http2 = 0, .http3 = 0}},
        .force_cleartext_http2 = 0,
        .http2 = {.latency_optimization =
                      ctx->globalconf->http2.latency_optimization,
                  .max_concurrent_streams =
                      H2O_DEFAULT_PROXY_HTTP2_MAX_CONCURRENT_STREAMS},
        .http3 = NULL,
    };
    rev->pool_initialized = 1;
  }
  return rev;
}

/* Idle pooled entries are exported sockets destroyed directly by
 * h2o_socketpool_dispose without invoking socket on_close, while leased,
 * connecting, and DNS-pending sockets count in (count - pooled_count). */
static int rev_leased_zero(const clj_proxy_rev_t *rev) {
  return rev->active_refs == 0 &&
         (!rev->pool_initialized ||
          rev->pool._shared.count == rev->pool._shared.pooled_count);
}

static void reclaim_retiring(clj_proxy_worker_slot_t *slot) {
  h2o_linklist_t *node = slot->retiring.next;
  while (node != &slot->retiring) {
    h2o_linklist_t *next = node->next;
    clj_proxy_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_proxy_rev_t, link, node);
    if (rev_leased_zero(rev)) {
      h2o_linklist_unlink(&rev->link);
      assert(slot->retiring_count > 0);
      --slot->retiring_count;
      dispose_rev(rev);
    }
    node = next;
  }
}

static void on_reclaim_timer(h2o_timer_t *timer) {
  clj_proxy_worker_slot_t *slot =
      H2O_STRUCT_FROM_MEMBER(clj_proxy_worker_slot_t, reclaim_timer, timer);
  reclaim_retiring(slot);
  if (!h2o_linklist_is_empty(&slot->retiring)) {
    h2o_timer_link(slot->ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                   &slot->reclaim_timer);
  }
}

static void on_rev_pin_dispose(void *ptr) {
  clj_proxy_rev_pin_t *pin = ptr;
  if (pin->rev != NULL) {
    assert(pin->rev->active_refs > 0);
    --pin->rev->active_refs;
  }
}

h2o_iovec_t clj_h2o_format_proxy_status_identity(h2o_mem_pool_t *pool,
                                                 const char *s, size_t len) {
  static const char tfirst[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz*";
  static const char tchars[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghij"
                               "klmnopqrstuvwxyz!#$%&'*+-.^_`|~:/";
  if (s == NULL || len == 0)
    return h2o_iovec_init(NULL, 0);
  int is_token = strchr(tfirst, (unsigned char)s[0]) != NULL;
  for (size_t i = 0; i < len; ++i) {
    unsigned char b = (unsigned char)s[i];
    if (b < 0x20 || b > 0x7E)
      return h2o_iovec_init(NULL, 0);
    if (is_token && strchr(tchars, b) == NULL)
      is_token = 0;
  }
  if (is_token)
    return h2o_strdup(pool, s, len);
  return h2o_encode_sf_string(pool, s, len);
}

int clj_h2o_send_plain_response(h2o_req_t *req, int status, const char *reason,
                                const char *body_str, size_t body_len,
                                const char *extra_name, size_t extra_name_len,
                                h2o_iovec_t extra_value) {
  static h2o_generator_t generator = {NULL, NULL};
  h2o_iovec_t body = h2o_iovec_init(body_str, body_len);
  int allows_body = !h2o_memis(req->input.method.base, req->input.method.len,
                               H2O_STRLIT("HEAD"));
  req->res.status = status;
  req->res.reason = reason;
  req->res.content_length = body.len;
  req->compress_hint = H2O_COMPRESS_HINT_DISABLE;
  memset(&req->res.headers, 0, sizeof(req->res.headers));
  h2o_add_header(&req->pool, &req->res.headers, H2O_TOKEN_CONTENT_TYPE, NULL,
                 H2O_STRLIT("text/plain; charset=utf-8"));
  if (extra_name != NULL && extra_name_len > 0 && extra_value.base != NULL) {
    h2o_add_header_by_str(&req->pool, &req->res.headers, extra_name,
                          extra_name_len, 0, NULL, extra_value.base,
                          extra_value.len);
  }
  if (req->proceed_req != NULL && req->version < 0x200)
    req->http1_is_persistent = 0;
  h2o_start_response(req, &generator);
  if (req->proceed_req != NULL) {
    if (req->version < 0x200) {
      req->proceed_req(req, "request body discarded");
    } else if (req->version < 0x300) {
      req->proceed_req(req, h2o_httpclient_error_is_eos);
    }
  }
  h2o_send(req, allows_body ? &body : NULL, allows_body ? 1 : 0,
           H2O_SEND_STATE_FINAL);
  return 0;
}

static int ipv6_cidr_match(const uint8_t peer[16],
                           const clj_ipv6_cidr_t *cidr) {
  uint8_t full_bytes = cidr->prefix_len / 8;
  uint8_t rem_bits = cidr->prefix_len % 8;
  if (full_bytes > 0 && memcmp(peer, cidr->addr, full_bytes) != 0)
    return 0;
  if (rem_bits > 0) {
    uint8_t mask = (uint8_t)(0xffu << (8u - rem_bits));
    if ((peer[full_bytes] & mask) != (cidr->addr[full_bytes] & mask))
      return 0;
  }
  return 1;
}

void clj_proxy_capture_peer(h2o_conn_t *conn, const clj_trusted_proxies_t *tp,
                            char *ip_buf, size_t ip_buf_len, int *out_has_ip,
                            int *out_trusted) {
  if (out_has_ip != NULL)
    *out_has_ip = 0;
  if (out_trusted != NULL)
    *out_trusted = 0;
  if (ip_buf != NULL && ip_buf_len > 0)
    ip_buf[0] = '\0';
  if (conn == NULL || conn->callbacks == NULL ||
      conn->callbacks->get_peername == NULL)
    return;

  struct sockaddr_storage ss;
  memset(&ss, 0, sizeof(ss));
  socklen_t ss_len =
      conn->callbacks->get_peername(conn, (struct sockaddr *)&ss);
  if (ss_len == 0)
    return;

  if (ss.ss_family == AF_UNIX) {
    if (out_trusted != NULL)
      *out_trusted = (tp != NULL && tp->trust_unix != 0) ? 1 : 0;
    return;
  }

  if (ss.ss_family == AF_INET) {
    const struct sockaddr_in *sin = (const struct sockaddr_in *)&ss;
    if (ss_len < sizeof(*sin))
      return;
    if (ip_buf != NULL && ip_buf_len > 0 &&
        inet_ntop(AF_INET, &sin->sin_addr, ip_buf, (socklen_t)ip_buf_len) !=
            NULL) {
      if (out_has_ip != NULL)
        *out_has_ip = 1;
    }
    if (out_trusted != NULL && tp != NULL && tp->ipv4_count > 0 &&
        tp->ipv4 != NULL) {
      uint32_t peer_addr = ntohl(sin->sin_addr.s_addr);
      for (size_t i = 0; i < tp->ipv4_count; ++i) {
        if ((peer_addr & tp->ipv4[i].mask) ==
            (tp->ipv4[i].addr & tp->ipv4[i].mask)) {
          *out_trusted = 1;
          break;
        }
      }
    }
    return;
  }

  if (ss.ss_family == AF_INET6) {
    const struct sockaddr_in6 *sin6 = (const struct sockaddr_in6 *)&ss;
    if (ss_len < sizeof(*sin6))
      return;
    if (IN6_IS_ADDR_V4MAPPED(&sin6->sin6_addr)) {
      struct in_addr v4;
      memcpy(&v4.s_addr, sin6->sin6_addr.s6_addr + 12, 4);
      if (ip_buf != NULL && ip_buf_len > 0 &&
          inet_ntop(AF_INET, &v4, ip_buf, (socklen_t)ip_buf_len) != NULL) {
        if (out_has_ip != NULL)
          *out_has_ip = 1;
      }
      if (out_trusted != NULL && tp != NULL && tp->ipv4_count > 0 &&
          tp->ipv4 != NULL) {
        uint32_t peer_addr = ntohl(v4.s_addr);
        for (size_t i = 0; i < tp->ipv4_count; ++i) {
          if ((peer_addr & tp->ipv4[i].mask) ==
              (tp->ipv4[i].addr & tp->ipv4[i].mask)) {
            *out_trusted = 1;
            break;
          }
        }
      }
      return;
    }
    if (ip_buf != NULL && ip_buf_len > 0 &&
        inet_ntop(AF_INET6, &sin6->sin6_addr, ip_buf, (socklen_t)ip_buf_len) !=
            NULL) {
      if (out_has_ip != NULL)
        *out_has_ip = 1;
    }
    if (out_trusted != NULL && tp != NULL && tp->ipv6_count > 0 &&
        tp->ipv6 != NULL) {
      for (size_t i = 0; i < tp->ipv6_count; ++i) {
        if (ipv6_cidr_match(sin6->sin6_addr.s6_addr, &tp->ipv6[i])) {
          *out_trusted = 1;
          break;
        }
      }
    }
  }
}

static ssize_t find_header_by_name(const h2o_headers_t *headers,
                                   const h2o_token_t *token,
                                   const h2o_iovec_t *name, ssize_t cursor) {
  size_t start = cursor < 0 ? 0 : (size_t)cursor + 1;
  for (size_t i = start; i < headers->size; ++i) {
    const h2o_iovec_t *entry_name = headers->entries[i].name;
    if (token != NULL && entry_name == &token->buf)
      return (ssize_t)i;
    if (entry_name != NULL && entry_name->len == name->len &&
        h2o_lcstris(entry_name->base, entry_name->len, name->base, name->len))
      return (ssize_t)i;
  }
  return -1;
}

static void delete_headers_by_name(h2o_headers_t *headers, const char *name,
                                   size_t name_len) {
  const h2o_token_t *token = h2o_lookup_token(name, name_len);
  h2o_iovec_t target = h2o_iovec_init(name, name_len);
  ssize_t cursor = -1;
  while (1) {
    ssize_t idx = find_header_by_name(headers, token, &target, cursor);
    if (idx == -1)
      break;
    h2o_delete_header(headers, idx);
    cursor = idx - 1;
  }
}

static int has_header_by_name(const h2o_headers_t *headers, const char *name,
                              size_t name_len) {
  const h2o_token_t *token = h2o_lookup_token(name, name_len);
  h2o_iovec_t target = h2o_iovec_init(name, name_len);
  return find_header_by_name(headers, token, &target, -1) != -1;
}

static void add_forwarded_header(h2o_mem_pool_t *pool, h2o_headers_t *headers,
                                 const char *name, size_t name_len,
                                 const char *value, size_t value_len) {
  h2o_iovec_t copied = h2o_strdup(pool, value, value_len);
  h2o_add_header_by_str(pool, headers, name, name_len, 1, NULL, copied.base,
                        copied.len);
}

void clj_proxy_prepare_forwarded_headers(h2o_req_t *req) {
  if (req == NULL)
    return;
  const clj_entrypoint_hosts_t *entrypoint =
      clj_h2o_request_entrypoint_hosts(req);
  const clj_trusted_proxies_t *tp =
      entrypoint != NULL ? &entrypoint->trusted_proxies : NULL;
  const char *proto =
      (entrypoint != NULL && entrypoint->tls_enabled) ? "https" : "http";
  size_t proto_len =
      (entrypoint != NULL && entrypoint->tls_enabled) ? 5 : 4;

  char ip_buf[INET6_ADDRSTRLEN];
  int has_ip = 0;
  int trusted = 0;
  clj_proxy_capture_peer(req->conn, tp, ip_buf, sizeof(ip_buf), &has_ip,
                         &trusted);
  size_t ip_len = has_ip ? strlen(ip_buf) : 0;

  if (!trusted) {
    delete_headers_by_name(&req->headers, H2O_STRLIT("x-forwarded-for"));
    delete_headers_by_name(&req->headers, H2O_STRLIT("x-forwarded-proto"));
    delete_headers_by_name(&req->headers, H2O_STRLIT("x-forwarded-host"));
    if (ip_len > 0) {
      add_forwarded_header(&req->pool, &req->headers,
                           H2O_STRLIT("x-forwarded-for"), ip_buf, ip_len);
    }
    add_forwarded_header(&req->pool, &req->headers,
                         H2O_STRLIT("x-forwarded-proto"), proto, proto_len);
    if (req->input.authority.base != NULL && req->input.authority.len > 0) {
      add_forwarded_header(&req->pool, &req->headers,
                           H2O_STRLIT("x-forwarded-host"),
                           req->input.authority.base, req->input.authority.len);
    }
    return;
  }

  const h2o_token_t *xff_token =
      h2o_lookup_token(H2O_STRLIT("x-forwarded-for"));
  h2o_iovec_t xff_name = h2o_iovec_init(H2O_STRLIT("x-forwarded-for"));
  size_t total_len = 0;
  size_t part_count = 0;
  ssize_t cursor = -1;
  while (1) {
    ssize_t idx = find_header_by_name(&req->headers, xff_token, &xff_name,
                                      cursor);
    if (idx == -1)
      break;
    h2o_iovec_t v = req->headers.entries[idx].value;
    if (v.len > 0) {
      if (part_count > 0)
        total_len += 2;
      total_len += v.len;
      ++part_count;
    }
    cursor = idx;
  }
  if (ip_len > 0) {
    if (part_count > 0)
      total_len += 2;
    total_len += ip_len;
    ++part_count;
  }
  char *combined = NULL;
  if (total_len > 0) {
    combined = h2o_mem_alloc_pool(&req->pool, char, total_len);
    char *dst = combined;
    size_t written = 0;
    cursor = -1;
    while (1) {
      ssize_t idx = find_header_by_name(&req->headers, xff_token, &xff_name,
                                        cursor);
      if (idx == -1)
        break;
      h2o_iovec_t v = req->headers.entries[idx].value;
      if (v.len > 0) {
        if (written > 0) {
          memcpy(dst, ", ", 2);
          dst += 2;
        }
        memcpy(dst, v.base, v.len);
        dst += v.len;
        ++written;
      }
      cursor = idx;
    }
    if (ip_len > 0) {
      if (written > 0) {
        memcpy(dst, ", ", 2);
        dst += 2;
      }
      memcpy(dst, ip_buf, ip_len);
    }
  }
  delete_headers_by_name(&req->headers, H2O_STRLIT("x-forwarded-for"));
  if (combined != NULL) {
    h2o_add_header_by_str(&req->pool, &req->headers,
                          H2O_STRLIT("x-forwarded-for"), 1, NULL, combined,
                          total_len);
  }
  if (!has_header_by_name(&req->headers, H2O_STRLIT("x-forwarded-proto"))) {
    add_forwarded_header(&req->pool, &req->headers,
                         H2O_STRLIT("x-forwarded-proto"), proto, proto_len);
  }
  if (!has_header_by_name(&req->headers, H2O_STRLIT("x-forwarded-host")) &&
      req->input.authority.base != NULL && req->input.authority.len > 0) {
    add_forwarded_header(&req->pool, &req->headers,
                         H2O_STRLIT("x-forwarded-host"),
                         req->input.authority.base, req->input.authority.len);
  }
}

static int clj_proxy_on_req(h2o_handler_t *super, h2o_req_t *req) {
  clj_proxy_handler_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_proxy_handler_t, super, super);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(req->conn->ctx, &self->super);
  clj_proxy_rev_t *rev = slot->current;

  if (rev->target_count == 0) {
    h2o_iovec_t proxy_status = h2o_iovec_init(NULL, 0);
    if (req->conn->ctx->globalconf != NULL &&
        req->conn->ctx->globalconf->proxy_status_identity.base != NULL &&
        req->conn->ctx->globalconf->proxy_status_identity.len > 0) {
      h2o_iovec_t identity = req->conn->ctx->globalconf->proxy_status_identity;
      h2o_iovec_t suffix =
          h2o_iovec_init(H2O_STRLIT("; error=destination_unavailable"));
      proxy_status = h2o_concat(&req->pool, identity, suffix);
    }
    return clj_h2o_send_plain_response(
        req, 503, "Service Unavailable", H2O_STRLIT("service unavailable"),
        proxy_status.base != NULL ? "proxy-status" : NULL,
        proxy_status.base != NULL ? sizeof("proxy-status") - 1 : 0,
        proxy_status);
  }

  h2o_iovec_t effective_authority;
  uint8_t preserve_host = 0;
  switch (rev->host_mode) {
  case CLJ_PROXY_HOST_PRESERVE:
    effective_authority = req->input.authority;
    preserve_host = 1;
    break;
  case CLJ_PROXY_HOST_TARGET:
    effective_authority = req->authority;
    preserve_host = 0;
    break;
  case CLJ_PROXY_HOST_CUSTOM:
    effective_authority =
        h2o_strdup(&req->pool, rev->host_header, rev->host_header_len);
    preserve_host = 1;
    break;
  default:
    effective_authority = req->input.authority;
    preserve_host = 1;
    break;
  }

  /* When proxy_preserve_host is 1, lib/core/proxy.c validates effective_authority
   * via h2o_url_init and would send 400 without ending an unread HTTP/1.1
   * streaming upload. Check first so unread uploads end cleanly per protocol. */
  if (preserve_host) {
    h2o_url_t tmp;
    if (h2o_url_init(&tmp, req->scheme, effective_authority,
                     h2o_iovec_init(H2O_STRLIT("/"))) != 0) {
      return clj_h2o_send_plain_response(req, 400, "Bad Request",
                                         "Invalid Request", 15, NULL, 0,
                                         (h2o_iovec_t){NULL, 0});
    }
  }

  /* Allocate the pin before entering libh2o proxy. h2o_mem_clear_pool runs
   * shared destructors in LIFO order, so libh2o disposes the proxy generator
   * and cancels any upstream client before active_refs drops. */
  clj_proxy_rev_pin_t *pin =
      h2o_mem_alloc_shared(&req->pool, sizeof(*pin), on_rev_pin_dispose);
  pin->rev = rev;
  ++rev->active_refs;

  h2o_req_overrides_t *overrides =
      h2o_mem_alloc_pool(&req->pool, h2o_req_overrides_t, 1);
  *overrides = (h2o_req_overrides_t){
      .client_ctx = &rev->client_ctx,
      .connpool = &rev->connpool,
      .upstream = NULL,
      .location_rewrite = {.match = NULL, .path_prefix = req->pathconf->path},
      .proxy_expect_mode = H2O_PROXY_EXPECT_OFF,
      .proxy_client_cert_headers = H2O_PROXY_CLIENT_CERT_HEADERS_DROP,
      .use_proxy_protocol = 0,
      .proxy_preserve_host = preserve_host,
      .forward_close_connection = 0,
      .headers_cmds = rev->headers_cmds,
  };

  h2o_iovec_t path = h2o_build_destination(req, NULL, 0, 0);
  clj_proxy_prepare_forwarded_headers(req);
  h2o_reprocess_request(req, req->method, req->scheme, effective_authority,
                        path, overrides, 0);
  return 0;
}

static void clj_proxy_on_context_init(h2o_handler_t *super,
                                      h2o_context_t *ctx) {
  clj_proxy_handler_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_proxy_handler_t, super, super);
  clj_proxy_worker_slot_t *slot = calloc(1, sizeof(*slot));
  if (slot == NULL) {
    h2o_context_set_handler_context(ctx, &self->super, NULL);
    return;
  }
  slot->ctx = ctx;
  h2o_linklist_init_anchor(&slot->retiring);
  h2o_timer_init(&slot->reclaim_timer, on_reclaim_timer);
  slot->current = create_rev(ctx, self->initial_desc);
  if (slot->current == NULL) {
    free(slot);
    h2o_context_set_handler_context(ctx, &self->super, NULL);
    return;
  }
  h2o_context_set_handler_context(ctx, &self->super, slot);
}

static void clj_proxy_on_context_dispose(h2o_handler_t *super,
                                         h2o_context_t *ctx) {
  clj_proxy_handler_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_proxy_handler_t, super, super);
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(ctx, &self->super);
  if (slot == NULL)
    return;
  h2o_timer_unlink(&slot->reclaim_timer);
  dispose_rev(slot->prepared);
  slot->prepared = NULL;
  dispose_rev(slot->current);
  slot->current = NULL;
  while (!h2o_linklist_is_empty(&slot->retiring)) {
    clj_proxy_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_proxy_rev_t, link, slot->retiring.next);
    h2o_linklist_unlink(&rev->link);
    dispose_rev(rev);
  }
  slot->retiring_count = 0;
  free(slot);
  h2o_context_set_handler_context(ctx, &self->super, NULL);
}

static void clj_proxy_on_handler_dispose(h2o_handler_t *super) {
  clj_proxy_handler_t *self =
      H2O_STRUCT_FROM_MEMBER(clj_proxy_handler_t, super, super);
  clj_proxy_desc_release(self->initial_desc);
  self->initial_desc = NULL;
}

clj_proxy_handler_t *clj_proxy_register(h2o_pathconf_t *pathconf,
                                        const clj_proxy_route_t *route,
                                        SSL_CTX *ssl_ctx) {
  if (pathconf == NULL || route == NULL)
    return NULL;
  clj_proxy_desc_t *desc = clj_proxy_desc_create(route, ssl_ctx);
  if (desc == NULL)
    return NULL;
  clj_proxy_handler_t *self =
      (clj_proxy_handler_t *)h2o_create_handler(pathconf, sizeof(*self));
  self->super.on_context_init = clj_proxy_on_context_init;
  self->super.on_context_dispose = clj_proxy_on_context_dispose;
  self->super.dispose = clj_proxy_on_handler_dispose;
  self->super.on_req = clj_proxy_on_req;
  self->super.supports_request_streaming = 1;
  self->super.handles_expect = 0;
  self->initial_desc = desc;
  return self;
}

clj_proxy_prepare_status_t
clj_proxy_worker_prepare(h2o_context_t *ctx, clj_proxy_handler_t *handler,
                         const clj_proxy_desc_t *desc) {
  if (ctx == NULL || handler == NULL || desc == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(ctx, &handler->super);
  if (slot == NULL || slot->prepared != NULL)
    return CLJ_PROXY_PREPARE_ERR;
  reclaim_retiring(slot);
  if (slot->retiring_count >= CLJ_MAX_RETIRING_REVS)
    return CLJ_PROXY_PREPARE_CAP_FULL;
  clj_proxy_rev_t *cand = create_rev(ctx, desc);
  if (cand == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  slot->prepared = cand;
  return CLJ_PROXY_PREPARE_OK;
}

void clj_proxy_worker_publish(h2o_context_t *ctx,
                              clj_proxy_handler_t *handler) {
  if (ctx == NULL || handler == NULL)
    return;
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(ctx, &handler->super);
  if (slot == NULL || slot->prepared == NULL)
    return;
  clj_proxy_rev_t *old = slot->current;
  slot->current = slot->prepared;
  slot->prepared = NULL;
  if (old != NULL) {
    if (old->pool_initialized)
      h2o_socketpool_set_timeout(&old->pool, 0);
    h2o_linklist_insert(&slot->retiring, &old->link);
    ++slot->retiring_count;
    reclaim_retiring(slot);
    if (!h2o_linklist_is_empty(&slot->retiring) &&
        !h2o_timer_is_linked(&slot->reclaim_timer)) {
      h2o_timer_link(ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                     &slot->reclaim_timer);
    }
  }
}

void clj_proxy_worker_discard(h2o_context_t *ctx,
                              clj_proxy_handler_t *handler) {
  if (ctx == NULL || handler == NULL)
    return;
  clj_proxy_worker_slot_t *slot =
      h2o_context_get_handler_context(ctx, &handler->super);
  if (slot == NULL || slot->prepared == NULL)
    return;
  dispose_rev(slot->prepared);
  slot->prepared = NULL;
}

struct st_clj_global_proxy_desc_t {
  clj_proxy_timeouts_t timeouts;
  SSL_CTX *ssl_ctx;
};

struct st_clj_global_proxy_rev_t {
  h2o_linklist_t link;
  h2o_socketpool_t pool;
  h2o_httpclient_connection_pool_t connpool;
  h2o_httpclient_ctx_t client_ctx;
  uint32_t active_refs;
};

typedef struct {
  clj_global_proxy_rev_t *rev;
} clj_global_proxy_rev_pin_t;

typedef struct {
  h2o_context_t *ctx;
  clj_global_proxy_rev_t *current;
  clj_global_proxy_rev_t *prepared;
  h2o_linklist_t retiring;
  uint32_t retiring_count;
  h2o_timer_t reclaim_timer;
} clj_global_proxy_slot_t;

clj_global_proxy_desc_t *
clj_proxy_global_desc_create(const clj_proxy_timeouts_t *timeouts,
                             SSL_CTX *ssl_ctx) {
  if (timeouts == NULL || timeouts->max_buffer_size == 0)
    return NULL;
  clj_global_proxy_desc_t *desc = calloc(1, sizeof(*desc));
  if (desc == NULL)
    return NULL;
  desc->timeouts = *timeouts;
  if (ssl_ctx != NULL) {
    SSL_CTX_up_ref(ssl_ctx);
    desc->ssl_ctx = ssl_ctx;
  }
  return desc;
}

void clj_proxy_global_desc_release(clj_global_proxy_desc_t *desc) {
  if (desc == NULL)
    return;
  if (desc->ssl_ctx != NULL)
    SSL_CTX_free(desc->ssl_ctx);
  free(desc);
}

static void dispose_global_rev(clj_global_proxy_rev_t *rev) {
  if (rev == NULL)
    return;
  h2o_socketpool_dispose(&rev->pool);
  free(rev);
}

static clj_global_proxy_rev_t *
create_global_rev(h2o_context_t *ctx, const clj_proxy_timeouts_t *timeouts,
                  SSL_CTX *ssl_ctx) {
  clj_global_proxy_rev_t *rev = calloc(1, sizeof(*rev));
  if (rev == NULL)
    return NULL;
  h2o_socketpool_init_global(&rev->pool, SIZE_MAX);
  h2o_socketpool_set_timeout(&rev->pool, timeouts->keepalive_timeout);
  if (ssl_ctx != NULL)
    h2o_socketpool_set_ssl_ctx(&rev->pool, ssl_ctx);
  h2o_socketpool_register_loop(&rev->pool, ctx->loop);
  h2o_httpclient_connection_pool_init(&rev->connpool, &rev->pool);

  rev->client_ctx = (h2o_httpclient_ctx_t){
      .loop = ctx->loop,
      .getaddr_receiver = &ctx->receivers.hostinfo_getaddr,
      .io_timeout = timeouts->io_timeout,
      .connect_timeout = timeouts->connect_timeout,
      .first_byte_timeout = timeouts->first_byte_timeout,
      .keepalive_timeout = timeouts->keepalive_timeout,
      .max_buffer_size = timeouts->max_buffer_size,
      .tunnel_enabled = 0,
      .protocol_selector = {.ratio = {.http2 = 0, .http3 = 0}},
      .force_cleartext_http2 = 0,
      .http2 = {.latency_optimization =
                    ctx->globalconf->http2.latency_optimization,
                .max_concurrent_streams =
                    ctx->globalconf->proxy.http2.max_concurrent_streams},
      .http3 = NULL,
  };
  return rev;
}

static int global_rev_leased_zero(const clj_global_proxy_rev_t *rev) {
  return rev->active_refs == 0 &&
         rev->pool._shared.count == rev->pool._shared.pooled_count;
}

static void reclaim_global_retiring(clj_global_proxy_slot_t *slot) {
  h2o_linklist_t *node = slot->retiring.next;
  while (node != &slot->retiring) {
    h2o_linklist_t *next = node->next;
    clj_global_proxy_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_global_proxy_rev_t, link, node);
    if (global_rev_leased_zero(rev)) {
      h2o_linklist_unlink(&rev->link);
      assert(slot->retiring_count > 0);
      --slot->retiring_count;
      dispose_global_rev(rev);
    }
    node = next;
  }
}

static void on_global_reclaim_timer(h2o_timer_t *timer) {
  clj_global_proxy_slot_t *slot =
      H2O_STRUCT_FROM_MEMBER(clj_global_proxy_slot_t, reclaim_timer, timer);
  reclaim_global_retiring(slot);
  if (!h2o_linklist_is_empty(&slot->retiring)) {
    h2o_timer_link(slot->ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                   &slot->reclaim_timer);
  }
}

static void dispose_global_proxy_slot(void *ptr) {
  clj_global_proxy_slot_t *slot = ptr;
  if (slot == NULL)
    return;
  h2o_timer_unlink(&slot->reclaim_timer);
  dispose_global_rev(slot->prepared);
  slot->prepared = NULL;
  dispose_global_rev(slot->current);
  slot->current = NULL;
  while (!h2o_linklist_is_empty(&slot->retiring)) {
    clj_global_proxy_rev_t *rev =
        H2O_STRUCT_FROM_MEMBER(clj_global_proxy_rev_t, link,
                               slot->retiring.next);
    h2o_linklist_unlink(&rev->link);
    dispose_global_rev(rev);
  }
  slot->retiring_count = 0;
  free(slot);
}

static pthread_mutex_t global_proxy_key_mutex = PTHREAD_MUTEX_INITIALIZER;
static _Atomic size_t global_proxy_storage_key = SIZE_MAX;

static clj_global_proxy_slot_t *find_global_proxy_slot(h2o_context_t *ctx) {
  if (ctx == NULL)
    return NULL;
  size_t key =
      atomic_load_explicit(&global_proxy_storage_key, memory_order_acquire);
  if (key == SIZE_MAX || key >= ctx->storage.size)
    return NULL;
  return ctx->storage.entries[key].data;
}

static clj_global_proxy_slot_t *
get_or_init_global_proxy_slot(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *slot = find_global_proxy_slot(ctx);
  if (slot != NULL || ctx == NULL || ctx->globalconf == NULL)
    return slot;
  slot = calloc(1, sizeof(*slot));
  if (slot == NULL)
    return NULL;
  slot->ctx = ctx;
  h2o_linklist_init_anchor(&slot->retiring);
  h2o_timer_init(&slot->reclaim_timer, on_global_reclaim_timer);
  clj_proxy_timeouts_t timeouts = {
      .connect_timeout = ctx->globalconf->proxy.connect_timeout,
      .first_byte_timeout = ctx->globalconf->proxy.first_byte_timeout,
      .io_timeout = ctx->globalconf->proxy.io_timeout,
      .keepalive_timeout = ctx->globalconf->proxy.keepalive_timeout,
      .max_buffer_size = ctx->globalconf->proxy.max_buffer_size,
  };
  slot->current = create_global_rev(
      ctx, &timeouts, ctx->globalconf->proxy.global_socketpool._ssl_ctx);
  if (slot->current == NULL) {
    free(slot);
    return NULL;
  }
  pthread_mutex_lock(&global_proxy_key_mutex);
  size_t key =
      atomic_load_explicit(&global_proxy_storage_key, memory_order_relaxed);
  void **entry =
      h2o_context_get_storage(ctx, &key, dispose_global_proxy_slot);
  atomic_store_explicit(&global_proxy_storage_key, key, memory_order_release);
  *entry = slot;
  pthread_mutex_unlock(&global_proxy_key_mutex);
  return slot;
}

clj_proxy_prepare_status_t
clj_proxy_global_worker_prepare(h2o_context_t *ctx,
                                const clj_global_proxy_desc_t *desc) {
  if (ctx == NULL || desc == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  clj_global_proxy_slot_t *slot = get_or_init_global_proxy_slot(ctx);
  if (slot == NULL || slot->prepared != NULL)
    return CLJ_PROXY_PREPARE_ERR;
  reclaim_global_retiring(slot);
  if (slot->retiring_count >= CLJ_MAX_RETIRING_REVS)
    return CLJ_PROXY_PREPARE_CAP_FULL;
  clj_global_proxy_rev_t *cand =
      create_global_rev(ctx, &desc->timeouts, desc->ssl_ctx);
  if (cand == NULL)
    return CLJ_PROXY_PREPARE_ERR;
  slot->prepared = cand;
  return CLJ_PROXY_PREPARE_OK;
}

void clj_proxy_global_worker_publish(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *slot = find_global_proxy_slot(ctx);
  if (slot == NULL || slot->prepared == NULL)
    return;
  clj_global_proxy_rev_t *old = slot->current;
  slot->current = slot->prepared;
  slot->prepared = NULL;
  if (old != NULL) {
    h2o_socketpool_set_timeout(&old->pool, 0);
    h2o_linklist_insert(&slot->retiring, &old->link);
    ++slot->retiring_count;
    reclaim_global_retiring(slot);
    if (!h2o_linklist_is_empty(&slot->retiring) &&
        !h2o_timer_is_linked(&slot->reclaim_timer)) {
      h2o_timer_link(ctx->loop, CLJ_RECLAIM_INTERVAL_MS,
                     &slot->reclaim_timer);
    }
  }
}

void clj_proxy_global_worker_discard(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *slot = find_global_proxy_slot(ctx);
  if (slot == NULL || slot->prepared == NULL)
    return;
  dispose_global_rev(slot->prepared);
  slot->prepared = NULL;
}

static void on_global_rev_pin_dispose(void *ptr) {
  clj_global_proxy_rev_pin_t *pin = ptr;
  if (pin->rev != NULL) {
    assert(pin->rev->active_refs > 0);
    --pin->rev->active_refs;
  }
}

clj_global_proxy_rev_t *clj_proxy_global_pin(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *slot = get_or_init_global_proxy_slot(ctx);
  if (slot == NULL || slot->current == NULL)
    return NULL;
  ++slot->current->active_refs;
  return slot->current;
}

void clj_proxy_global_unpin(clj_global_proxy_rev_t *rev) {
  if (rev == NULL)
    return;
  assert(rev->active_refs > 0);
  --rev->active_refs;
}

clj_global_proxy_rev_t *clj_proxy_global_acquire_req(h2o_req_t *req) {
  if (req == NULL || req->conn == NULL || req->conn->ctx == NULL)
    return NULL;
  clj_global_proxy_slot_t *slot =
      get_or_init_global_proxy_slot(req->conn->ctx);
  if (slot == NULL || slot->current == NULL)
    return NULL;
  clj_global_proxy_rev_t *rev = slot->current;
  clj_global_proxy_rev_pin_t *pin = h2o_mem_alloc_shared(
      &req->pool, sizeof(*pin), on_global_rev_pin_dispose);
  pin->rev = rev;
  ++rev->active_refs;
  return rev;
}

h2o_httpclient_ctx_t *clj_proxy_global_client_ctx(clj_global_proxy_rev_t *rev) {
  return rev != NULL ? &rev->client_ctx : NULL;
}

h2o_httpclient_connection_pool_t *
clj_proxy_global_connpool(clj_global_proxy_rev_t *rev) {
  return rev != NULL ? &rev->connpool : NULL;
}

static int proxy_context_slots_ready(h2o_context_t *ctx) {
  h2o_globalconf_t *conf = ctx->globalconf;
  if (conf == NULL || conf->hosts == NULL)
    return 1;
  for (size_t i = 0; conf->hosts[i] != NULL; ++i) {
    h2o_hostconf_t *hostconf = conf->hosts[i];
    for (size_t j = 0; j < hostconf->paths.size; ++j) {
      h2o_pathconf_t *pathconf = hostconf->paths.entries[j];
      for (size_t k = 0; k < pathconf->handlers.size; ++k) {
        h2o_handler_t *handler = pathconf->handlers.entries[k];
        if (handler->on_req != clj_proxy_on_req)
          continue;
        if (h2o_context_get_handler_context(ctx, handler) == NULL)
          return 0;
      }
    }
  }
  return 1;
}

int clj_h2o_context_init(h2o_context_t *ctx, h2o_loop_t *loop,
                         h2o_globalconf_t *conf) {
  if (ctx == NULL || loop == NULL || conf == NULL)
    return -1;
  h2o_context_init(ctx, loop, conf);
  if (!proxy_context_slots_ready(ctx) ||
      !clj_headers_context_slots_ready(ctx)) {
    h2o_context_dispose(ctx);
    return -1;
  }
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
  /* clj_h2o_proxy_forward fills client_ctx and connpool from the worker's
     global proxy revision. proxy_preserve_host is 1 because lib/core/proxy.c
     clears target when overrides->connpool is set unless proxy_preserve_host
     is 1, which would pass NULL to lookup_target on a global socketpool;
     reprocessing already sets req->scheme and req->authority to the URL's
     authority. lib/core/proxy.c sets location_rewrite.match to the origin,
     whose path is "/", so the prefix "/" keeps the slash between the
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
      .proxy_preserve_host = 1,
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

static void prepare_context_proxy_slots_drain(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *global_slot = find_global_proxy_slot(ctx);
  if (global_slot != NULL) {
    if (global_slot->prepared != NULL) {
      dispose_global_rev(global_slot->prepared);
      global_slot->prepared = NULL;
    }
    if (global_slot->current != NULL)
      h2o_socketpool_set_timeout(&global_slot->current->pool, 0);
    reclaim_global_retiring(global_slot);
  }
  clj_headers_prepare_context_drain(ctx);
  h2o_globalconf_t *conf = ctx->globalconf;
  if (conf == NULL || conf->hosts == NULL)
    return;
  for (size_t i = 0; conf->hosts[i] != NULL; ++i) {
    h2o_hostconf_t *hostconf = conf->hosts[i];
    for (size_t j = 0; j < hostconf->paths.size; ++j) {
      h2o_pathconf_t *pathconf = hostconf->paths.entries[j];
      for (size_t k = 0; k < pathconf->handlers.size; ++k) {
        h2o_handler_t *handler = pathconf->handlers.entries[k];
        if (handler->on_req != clj_proxy_on_req)
          continue;
        clj_proxy_worker_slot_t *slot =
            h2o_context_get_handler_context(ctx, handler);
        if (slot == NULL)
          continue;
        if (slot->prepared != NULL) {
          dispose_rev(slot->prepared);
          slot->prepared = NULL;
        }
        if (slot->current != NULL && slot->current->pool_initialized)
          h2o_socketpool_set_timeout(&slot->current->pool, 0);
        reclaim_retiring(slot);
      }
    }
  }
}

static int context_proxy_slots_drained(h2o_context_t *ctx) {
  clj_global_proxy_slot_t *global_slot = find_global_proxy_slot(ctx);
  if (global_slot != NULL) {
    reclaim_global_retiring(global_slot);
    if (!h2o_linklist_is_empty(&global_slot->retiring))
      return 0;
    if (global_slot->current != NULL &&
        !global_rev_leased_zero(global_slot->current))
      return 0;
  }
  if (!clj_headers_context_drained(ctx))
    return 0;
  h2o_globalconf_t *conf = ctx->globalconf;
  if (conf == NULL || conf->hosts == NULL)
    return 1;
  for (size_t i = 0; conf->hosts[i] != NULL; ++i) {
    h2o_hostconf_t *hostconf = conf->hosts[i];
    for (size_t j = 0; j < hostconf->paths.size; ++j) {
      h2o_pathconf_t *pathconf = hostconf->paths.entries[j];
      for (size_t k = 0; k < pathconf->handlers.size; ++k) {
        h2o_handler_t *handler = pathconf->handlers.entries[k];
        if (handler->on_req != clj_proxy_on_req)
          continue;
        clj_proxy_worker_slot_t *slot =
            h2o_context_get_handler_context(ctx, handler);
        if (slot == NULL)
          continue;
        reclaim_retiring(slot);
        if (!h2o_linklist_is_empty(&slot->retiring))
          return 0;
        if (slot->current != NULL && !rev_leased_zero(slot->current))
          return 0;
      }
    }
  }
  return 1;
}

static int drain_context_proxy_slots(h2o_context_t *ctx) {
  prepare_context_proxy_slots_drain(ctx);
  if (context_proxy_slots_drained(ctx))
    return 0;
  for (int polls = 0; polls < 150; ++polls) {
    errno = 0;
    int rc = h2o_evloop_run(ctx->loop, 10);
    if (rc != 0 && errno != EINTR)
      return -1;
    if (context_proxy_slots_drained(ctx))
      return 0;
  }
  return context_proxy_slots_drained(ctx) ? 0 : -1;
}

/* Drains worker-local proxy revisions and any queued hostinfo replies before
 * calling h2o_context_dispose. Fails cleanly without disposing `ctx` if any
 * revision does not drain or the hostinfo fence does not arrive within bounded
 * polls. */
int clj_proxy_context_dispose(h2o_context_t *ctx) {
  if (ctx == NULL)
    return -1;
  if (drain_context_proxy_slots(ctx) != 0)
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
