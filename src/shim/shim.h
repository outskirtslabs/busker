#ifndef CLJ_H2O_SHIM_H
#define CLJ_H2O_SHIM_H

#ifndef CLJ_DEBUG
#define CLJ_DEBUG 0
#endif

#if CLJ_DEBUG
#define DEBUG_LOG(fmt, ...)                                                    \
  fprintf(stderr, "[SHIM DEBUG] " fmt "\n", ##__VA_ARGS__)
#else
#define DEBUG_LOG(fmt, ...)                                                    \
  do {                                                                         \
  } while (0)
#endif

#include "proxy.h"
#include <h2o.h>
#include <h2o/socket/evloop.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef enum {
  CLJ_COMPLETE_OK = 0,
  CLJ_COMPLETE_RESET = 1,
  CLJ_COMPLETE_TIMEOUT = 2,
  CLJ_COMPLETE_ERROR = 3
} clj_complete_reason_t;

typedef enum {
  CLJ_HANDLER_OK = 0,        /* Handler accepted and will process the request */
  CLJ_HANDLER_DECLINED = -1, /* Handler declined; h2o should try next handler */
  CLJ_HANDLER_OVERLOADED = -2,   /* System overloaded; send 503 immediately */
  CLJ_HANDLER_SHUTTING_DOWN = -3, /* System is shutting down */
  CLJ_HANDLER_ERROR = -4 /* Request cannot be dispatched; send 500 immediately */
} clj_handler_status_t;

typedef struct {
  const char *name;
  size_t name_len;
  const char *value;
  size_t value_len;
} clj_header_t;

#define CLJ_RESPONSE_MAX_HEADERS 64


typedef struct {
  uint64_t claim_token;
  uint64_t module_id;
  uint64_t request_seq;
  size_t headers_len;
  size_t content_length;
  size_t body_offset;
  size_t body_len;
  size_t payload_len;
  int status;
  int compress_hint;
  clj_header_t headers[CLJ_RESPONSE_MAX_HEADERS];
} clj_fixed_response_slot_data_t;

typedef struct {
  const uint8_t *authority;
  const uint8_t *method;
  const uint8_t *path;
  const uint8_t *remote_addr;
  const uint8_t *scheme;
  const clj_header_t *headers;

  size_t authority_len;
  size_t method_len;
  size_t path_len;
  size_t remote_addr_len;
  size_t scheme_len;
  size_t headers_len;

  int http_version;
  short int has_body;
  short int is_early_data;  /* 1 if request arrived via 0-RTT */
  /* Index of the entrypoint whose listener accepted the connection, or
     CLJ_ENTRYPOINT_UNKNOWN. */
  uint32_t entrypoint;
  /* Index of the route whose handler H2O selected for the request. */
  uint32_t route_index;
  /* H2O's id of the request's connection (h2o_conn_t.id). One process-wide
     counter numbers HTTP/1, HTTP/2 and HTTP/3 connections from 1 and never
     reuses an id, unlike the connection's address. */
  uint64_t connection_id;
} clj_req_meta_t;

#define CLJ_ENTRYPOINT_UNKNOWN UINT32_MAX

/* The hosts array given to the accept contexts of one entrypoint's listeners.
 * H2O keeps that pointer in every connection it accepts (conn->hosts, for
 * HTTP/1, HTTP/2 including h2c, and HTTP/3), so the request callback finds
 * the record, and the entrypoint index, from req->conn->hosts. The hostconfs
 * are in the global configuration, except globalconf->fallback_host, which
 * an entrypoint without a catch-all host lists last. Allocate
 * clj_h2o_entrypoint_hosts_size(host_count) bytes for a record. */
typedef struct clj_entrypoint_hosts_t {
  const struct clj_entrypoint_hosts_t *self;
  uint32_t entrypoint;
  uint32_t host_count;
  uint8_t tls_enabled;
  clj_trusted_proxies_t trusted_proxies;
  h2o_hostconf_t *hosts[]; /* host_count entries + trailing NULL */
} clj_entrypoint_hosts_t;

static inline const clj_entrypoint_hosts_t *
clj_h2o_request_entrypoint_hosts(h2o_req_t *req) {
  if (req == NULL || req->conn == NULL)
    return NULL;
  h2o_hostconf_t **hosts = req->conn->hosts;
  if (hosts == NULL ||
      (req->conn->ctx != NULL && req->conn->ctx->globalconf != NULL &&
       hosts == req->conn->ctx->globalconf->hosts))
    return NULL;
  const clj_entrypoint_hosts_t *record =
      H2O_STRUCT_FROM_MEMBER(clj_entrypoint_hosts_t, hosts, hosts);
  return record->self == record ? record : NULL;
}

typedef struct clj_req_ctx_t clj_req_ctx_t;
typedef struct clj_mt_receiver_t clj_mt_receiver_t;
typedef struct clj_response_slot_t clj_response_slot_t;
/* Called on the worker with the sequences of `count` requests of `module_id`
   that H2O disposed. `request_seqs` is valid only during the call. */
typedef void (*clj_request_cleanup_cb)(uint64_t module_id,
                                       const uint64_t *request_seqs,
                                       size_t count);
/* Returns 0 when the chunk was delivered; any other value fails the request
   body, and nothing calls proceed for it. */
typedef int (*clj_request_body_chunk_cb)(uint64_t module_id,
                                          uint64_t request_seq, char *chunk,
                                          size_t chunk_len, int is_end_stream);
typedef void (*clj_response_generator_proceed_cb)(uint64_t module_id,
                                                   uint64_t request_seq);
typedef void (*clj_response_generator_stop_cb)(uint64_t module_id,
                                                uint64_t request_seq,
                                                clj_complete_reason_t reason);

/* What the handler did with the request body. Busker gives H2O no upload
   credit until the handler starts to read. */
typedef enum {
  CLJ_BODY_UNREAD = 0,
  CLJ_BODY_READING = 1,
  /* Busker called proceed_req(NULL) and waits for the next upload chunk. */
  CLJ_BODY_AWAITING_CHUNK = 2,
  /* The response ended before the handler read, and Busker ended the upload. */
  CLJ_BODY_DISCARDED = 3,
  CLJ_BODY_CLIENT_STREAM,
  CLJ_BODY_CLIENT_DONE,
  CLJ_BODY_CLIENT_ABORTED
} clj_body_state_t;

struct clj_req_ctx_t {
  h2o_req_t *req;
  clj_req_meta_t meta;
  clj_request_cleanup_cb on_request_cleanup;
  clj_request_body_chunk_cb on_request_body_chunk;
  clj_mt_receiver_t *response_receiver;
  clj_req_ctx_t *response_hash_next;
  clj_response_slot_t *fixed_slot;
  uint64_t fixed_claim;
  h2o_generator_t generator;
  clj_response_generator_proceed_cb on_response_generator_proceed;
  clj_response_generator_stop_cb on_response_generator_stop;
  size_t preferred_chunk_size;
  uint64_t dispatch_module_id;
  uint64_t dispatch_request_seq;
  int cleanup;
  int closing;
  int response_started;
  clj_body_state_t body_state;
  int continue_sent;
  int informational_sent;
  /* Linked while an HTTP/1.1 upload waits for the handler to read or respond,
     or while waiting for upload bytes after an informational send. */
  h2o_timer_t decision_timer;
  /* The client calls of the handler (clj_client_req_t in client.c), which
     request cleanup cancels. The first call links the anchor, so a zeroed
     list holds no call. */
  h2o_linklist_t clients;
  struct clj_client_req_t *upload_client;
};

typedef struct {
  h2o_handler_t super; /* Must be first member for safe casting */
  int (*on_request)(clj_req_ctx_t *);
  clj_request_cleanup_cb on_request_cleanup;
  int shutting_down;
  uint32_t route_index;
} clj_h2o_handler_t;

void clj_h2o_handler_set_shutting_down(clj_h2o_handler_t *handler,
                                       int shutting_down);

/* One static response header rule of a route. `cmd` is H2O_HEADERS_CMD_ADD,
 * H2O_HEADERS_CMD_MERGE, H2O_HEADERS_CMD_SET or H2O_HEADERS_CMD_UNSET, which
 * ignores the value. The name is lowercase. */
typedef struct {
  int32_t cmd;
  const char *name;
  size_t name_len;
  const char *value;
  size_t value_len;
} clj_header_command_t;

/**
 * Flat representation of the subset of h2o_globalconf_t exposed via the shim.
 * Field names follow the <section>__<field> naming convention (e.g.
 * http1__req_timeout). Each value is guarded by a has_* flag so callers can opt
 * into overrides without mutating libh2o defaults unintentionally. String
 * values must be UTF-8 encoded and accompanied by their byte length.
 */
typedef struct {
  int has_server_name;
  const char *server_name;

  int has_proxy_status_identity;
  const char *proxy_status_identity;

  int has_max_request_entity_size;
  size_t max_request_entity_size;

  int has_max_delegations;
  unsigned max_delegations;

  int has_max_reprocesses;
  unsigned max_reprocesses;

  int has_handshake_timeout;
  uint64_t handshake_timeout;

  int has_max_spare_pipes;
  size_t max_spare_pipes;

  int has_http1__req_timeout;
  uint64_t http1__req_timeout;

  int has_http1__req_io_timeout;
  uint64_t http1__req_io_timeout;

  int has_http1__upgrade_to_http2;
  int http1__upgrade_to_http2;

  int has_http1__req_io_timeout_while_generating;
  int http1__req_io_timeout_while_generating;

  int has_http2__idle_timeout;
  uint64_t http2__idle_timeout;

  int has_http2__graceful_shutdown_timeout;
  uint64_t http2__graceful_shutdown_timeout;

  int has_http2__max_streams;
  uint32_t http2__max_streams;

  int has_http2__max_concurrent_requests_per_connection;
  size_t http2__max_concurrent_requests_per_connection;

  int has_http2__max_concurrent_streaming_requests_per_connection;
  size_t http2__max_concurrent_streaming_requests_per_connection;

  int has_http2__max_streams_for_priority;
  size_t http2__max_streams_for_priority;

  int has_http2__active_stream_window_size;
  uint32_t http2__active_stream_window_size;

  int has_http2__dos_delay;
  uint64_t http2__dos_delay;

  int has_http3__idle_timeout;
  uint64_t http3__idle_timeout;

  int has_http3__graceful_shutdown_timeout;
  uint64_t http3__graceful_shutdown_timeout;

  int has_http3__active_stream_window_size;
  uint32_t http3__active_stream_window_size;

  int has_http3__ack_frequency;
  uint16_t http3__ack_frequency;

  int has_compress_args;
  size_t compress_args_mine_size;
  int compress_args_gzip_quality;
  int compress_args_brotli_quality;
  int compress_args_zstd_quality;

} clj_h2o_flat_globalconf_t;

/* 1 if socket has a read callback (i.e. currently reading), else 0 */
int clj_h2o_socket_is_reading(h2o_socket_t *sock);

/* 1 if socket has a write callback (i.e. currently writing), else 0 */
int clj_h2o_socket_is_writing(h2o_socket_t *sock);

/* Optional debug helpers: raw callback pointers (NULL if not set) */
void *clj_h2o_socket_get_read_cb(h2o_socket_t *sock);
void *clj_h2o_socket_get_write_cb(h2o_socket_t *sock);

/* Socket on_close callback support for connection tracking */
void clj_h2o_socket_set_on_close(h2o_socket_t *sock, void *callback,
                                 void *data);

/* Return size of h2o_context_t for FFI allocation */
size_t clj_h2o_context_size(void);
size_t clj_h2o_req_ctx_size(void);

/* Return size of h2o_globalconf_t for FFI allocation */
size_t clj_h2o_globalconf_size(void);

/* Return size of h2o_accept_ctx_t for FFI allocation */
size_t clj_h2o_accept_ctx_size(void);

/* Return the size of a clj_entrypoint_hosts_t record with `host_count`
 * hosts */
size_t clj_h2o_entrypoint_hosts_size(uint32_t host_count);

/* Fill `record` for entrypoint index `entrypoint` with the `host_count`
 * hostconfs of `hosts`, in order, plus its TLS flag and optional trusted
 * proxy policy. Returns the hosts array to put in the accept contexts of the
 * entrypoint's listeners, or NULL on invalid input. `record` and any arrays
 * referenced by `trusted_proxies` must stay allocated as long as the global
 * configuration. */
h2o_hostconf_t **
clj_h2o_entrypoint_hosts_init(clj_entrypoint_hosts_t *record,
                              uint32_t entrypoint,
                              h2o_hostconf_t *const *hosts,
                              uint32_t host_count,
                              int tls_enabled,
                              const clj_trusted_proxies_t *trusted_proxies);

/* Return the hostconf that H2O uses when no host of a connection matches. It
 * answers every request with 404. It is not in globalconf->hosts. */
h2o_hostconf_t *clj_h2o_config_fallback_host(h2o_globalconf_t *globalconf);

/* A strict host is used only when the request authority matches it, never
 * as the default host of a connection. */
void clj_h2o_hostconf_set_strict_match(h2o_hostconf_t *hostconf,
                                       int strict_match);

/* Set on_req callback for handler */
void clj_handler_set_on_req(h2o_handler_t *handler,
                            int (*callback)(h2o_handler_t *, h2o_req_t *));

/* Struct size helpers for FFI layout */
size_t clj_h2o_handler_size(void);

h2o_headers_t *clj_h2o_req_get_res_headers(h2o_req_t *req);

/* Standard tokens and generator for responses */
h2o_token_t *clj_h2o_get_content_type_token(void);
h2o_generator_t *clj_h2o_get_static_generator(void);

/* Runs h2o_evloop_run. The request cleanups of the turn reach the cleanup
   callback in batches, all of them before this returns. */
int clj_h2o_evloop_run(h2o_evloop_t *loop, int32_t max_wait);

/* Event loop and context state access */
uint64_t clj_h2o_evloop_now(h2o_evloop_t *loop);
size_t clj_h2o_context_get_active_conns(h2o_context_t *ctx);
size_t clj_h2o_context_get_idle_conns(h2o_context_t *ctx);
size_t clj_h2o_context_get_shutdown_conns(h2o_context_t *ctx);

/* Returns the preferred_chunk_size by the ostream */
size_t clj_h2o_start_response(
    clj_req_ctx_t *ctx, int status, const clj_header_t *headers,
    size_t headers_len, size_t content_length, int compress_hint,
    clj_response_generator_proceed_cb on_response_generator_proceed,
    clj_response_generator_stop_cb on_response_generator_stop);

/* Starts the final response of `ctx` with a generator of the shim, which
   gives the body without the JVM. With a NULL `generator`, the caller ends
   the response without a body at once with clj_h2o_sendvec. Returns false,
   and starts nothing, when the request ended or its response started. */
bool clj_h2o_start_native_response(clj_req_ctx_t *ctx,
                                   h2o_generator_t *generator, int status,
                                   const clj_header_t *headers,
                                   size_t headers_len, size_t content_length,
                                   int compress_hint);

/* Request cleanup frees JVM memory, such as client calls, when it reaches the
   JVM. Between these two calls a cleanup reaches the JVM only at the end, so a
   downcall that sends can use that memory after the send. Returns whether
   this call started the collection. */
bool clj_h2o_cleanup_batch_begin(void);
void clj_h2o_cleanup_batch_end(bool started);

void clj_h2o_send_informational(clj_req_ctx_t *ctx, int status,
                                const clj_header_t *headers,
                                size_t headers_len);

/* Add to the path `pathconf` from clj_h2o_register_route_path a handler that
 * passes each request to `on_request` with `route_index` in its metadata.
 * on_request_cleanup can be NULL. Returns NULL if `pathconf` is NULL. */
clj_h2o_handler_t *
clj_h2o_create_handler(h2o_pathconf_t *pathconf, uint32_t route_index,
                       int (*on_request)(clj_req_ctx_t *),
                       clj_request_cleanup_cb on_request_cleanup);

int clj_h2o_install_request_dispatch(
    clj_req_ctx_t *ctx, clj_mt_receiver_t *response_receiver,
    uint64_t module_id, uint64_t request_seq,
    clj_request_body_chunk_cb on_request_body_chunk);

void clj_h2o_proceed_req(clj_req_ctx_t *ctx);
void clj_h2o_resume_body(clj_req_ctx_t *ctx);
void clj_h2o_send_continue_if_needed(clj_req_ctx_t *ctx);

/* Starts delivery of the request body after the handler's first read. Sends
   `100 Continue` first when the request expects it. Returns 0 when delivery
   started or failed through the body callback, and -1 when the body is not
   available, for example after the response ended the upload. */
int clj_h2o_start_body_read(clj_req_ctx_t *ctx);

int clj_h2o_cancel_request(clj_req_ctx_t *ctx);

typedef enum {
  CLJ_FORWARD_OK = 0,
  /* Request cleanup already ran, for example after a disconnect or a 408 */
  CLJ_FORWARD_GONE = 1,
  /* A response, a body read or the arguments prevent the forward. The shim
     answered 500 and closes the connection. */
  CLJ_FORWARD_REJECTED = 2,
  /* The path and host of a forward to a route select no route of the
     accepting entrypoint. The shim answered 500 and closes the connection. */
  CLJ_FORWARD_NOT_LOCAL = 3,
  /* The request was processed globalconf->max_reprocesses times. The shim
     answered 502 and closes the connection. */
  CLJ_FORWARD_LOOP = 4
} clj_forward_status_t;

/* Hands the request to H2O for `forward` with h2o_reprocess_request, after
   request cleanup: to lib/core/proxy.c for a URL, or to a route of the
   accepting entrypoint for a path. Call it on the worker loop, only when no
   response has started and the handler did not read the body. Returns a
   clj_forward_status_t. */
int clj_h2o_proxy_forward(clj_req_ctx_t *ctx,
                          const clj_proxy_forward_t *forward);

void clj_h2o_sendvec(clj_req_ctx_t *ctx, h2o_sendvec_t *bufs, size_t bufcnt,
                     h2o_send_state_t state);

clj_mt_receiver_t *clj_h2o_mt_create_wakeup_receiver(h2o_context_t *ctx);
clj_mt_receiver_t *clj_h2o_mt_create_response_receiver(
    h2o_context_t *ctx, size_t ring_capacity, size_t slot_payload_capacity);
void clj_h2o_mt_destroy_wakeup_receiver(clj_mt_receiver_t *receiver);
void clj_h2o_mt_destroy_response_receiver(clj_mt_receiver_t *receiver);
void clj_h2o_mt_wakeup(clj_mt_receiver_t *receiver);
size_t clj_h2o_mt_response_pending(clj_mt_receiver_t *receiver);
int clj_h2o_response_use_acquire(clj_mt_receiver_t *receiver);
void clj_h2o_response_use_release(clj_mt_receiver_t *receiver);
size_t clj_h2o_response_ring_retained(clj_mt_receiver_t *receiver);


size_t clj_h2o_response_slot_data_size(void);
size_t clj_h2o_response_ring_capacity(clj_mt_receiver_t *receiver);
size_t clj_h2o_response_slot_payload_capacity(clj_mt_receiver_t *receiver);
size_t clj_h2o_response_ring_claimed(clj_mt_receiver_t *receiver);
size_t clj_h2o_response_ring_ready(clj_mt_receiver_t *receiver);
clj_fixed_response_slot_data_t *
clj_h2o_response_slot_data(clj_mt_receiver_t *receiver, size_t index);
/* A nonzero claim handle permits one sequential publish attempt or an abort.
 * If publish returns 0, call abort once. If packing fails, skip publish and
 * call abort once. Do not share, reuse, or concurrently call a stale handle;
 * those uses have no supported contract. */
uint64_t clj_h2o_response_try_claim(clj_mt_receiver_t *receiver);
int clj_h2o_response_publish(clj_mt_receiver_t *receiver,
                             uint64_t claim_handle);
int clj_h2o_response_abort(clj_mt_receiver_t *receiver,
                           uint64_t claim_handle);
size_t clj_h2o_response_ring_drain(clj_mt_receiver_t *receiver);
/* Call only on the event-loop thread of `receiver`. The count is not atomic. */
size_t clj_h2o_response_take_freed(clj_mt_receiver_t *receiver);

/* The socket helpers below return the negative errno on failure.
   FFM callers cannot read errno reliably after the call returns. */

/* Open a nonblocking CLOEXEC TCP listener for IPv4 or IPv6.
   `host` may be NULL or empty only when the caller intentionally wants the
   platform default implied by the supplied bind host string. */
int clj_h2o_open_tcp_listener(const char *host, uint16_t port, int backlog,
                              int reuseaddr, int reuseport, int nonblock,
                              int cloexec);

/* Open a nonblocking CLOEXEC Unix domain socket listener.
   Filesystem paths are passed as-is.
   Abstract Linux socket names are prefixed with `@`. */
int clj_h2o_open_unix_listener(const char *path, int backlog, int nonblock,
                               int cloexec);

/* Unlink `path` only if it currently exists and is still a socket.
   Returns 1 when a socket path was removed, 0 when cleanup was skipped,
   and the negative errno on lstat or unlink errors. */
int clj_h2o_unlink_unix_socket_if_still_socket(const char *path);

/* Duplicate `fd` with FD_CLOEXEC set on the duplicate. */
int clj_h2o_dup_cloexec(int fd);

/* Create, initialize, and configure a new h2o_globalconf_t.
 * Allocates memory, calls h2o_config_init, and applies flat config if provided.
 * Returns NULL on allocation failure, otherwise returns configured globalconf
 * pointer.
 */
void clj_h2o_create_globalconf(h2o_globalconf_t *globalconf,
                               const clj_h2o_flat_globalconf_t *flat);

/* TLS certificate lookup callback used during handshake.
 * Return values:
 *   1  success (all out pointers and lengths must be set)
 *   0  certificate not found
 *  -1  internal error
 *
 * The server name can be omitted by clients. In that case:
 *   sni_hostname == NULL and sni_hostname_len == 0.
 *
 * Ownership:
 *   On success, cert_chain_pem_out and private_key_pem_out must point to heap
 *   memory allocated by clj_h2o_tls_memdup (or malloc-compatible allocator).
 *   Native side frees those pointers with free(3) after use.
 */
typedef int (*clj_tls_lookup_cb)(
    const uint8_t *sni_hostname, size_t sni_hostname_len,
    uint8_t **cert_chain_pem_out, size_t *cert_chain_pem_len_out,
    uint8_t **private_key_pem_out, size_t *private_key_pem_len_out,
    void *user_ctx);

/* Heap helpers for Clojure callback marshalling. */
void *clj_h2o_tls_memdup(const void *value, size_t value_len);

/* Create and configure SSL_CTX for TLS listener.
 * Parameters:
 *   cert_file: path to PEM certificate file (optional, must pair with key_file)
 *   key_file: path to PEM private key file (optional, must pair with cert_file)
 *   enable_http2: 1 to register HTTP/2 ALPN protocols, 0 for HTTP/1.1 only
 *   lookup_cb: TLS lookup callback for SNI handshakes, or NULL to disable
 *   lookup_user_ctx: opaque user context passed to lookup_cb
 * Returns: SSL_CTX pointer on success, NULL on error
 * Note: Caller must free with clj_h2o_free_ssl_ctx when done
 */
SSL_CTX *clj_h2o_create_ssl_ctx(const char *cert_file, const char *key_file,
                                int enable_http2, clj_tls_lookup_cb lookup_cb,
                                void *lookup_user_ctx);

/* Free SSL_CTX created by clj_h2o_create_ssl_ctx */
void clj_h2o_free_ssl_ctx(SSL_CTX *ssl_ctx);

/* HTTP/3 support in libh2o uses picotls for TLS 1.3 (separate from OpenSSL
 * SSL_CTX) and quicly for the QUIC transport layer. These functions manage the
 * context lifecycle for QUIC listeners.
 */

/* Forward declarations for QUIC/HTTP3 types */
typedef struct st_ptls_context_t ptls_context_t;
typedef struct st_quicly_context_t quicly_context_t;
typedef struct clj_http3_ctx_t clj_http3_ctx_t;
typedef struct clj_http3_udp_transport_t clj_http3_udp_transport_t;

/* Session ticket key constants */
#define CLJ_TICKET_KEY_NAME_LEN 16   /* bytes */
#define CLJ_TICKET_AES_KEY_LEN  32   /* bytes (AES-256) */
#define CLJ_TICKET_HMAC_KEY_LEN 64   /* bytes (SHA-256 block size) */

/* Session ticket key - matches Clojure key map */
typedef struct clj_session_ticket {
    uint8_t name[CLJ_TICKET_KEY_NAME_LEN];   /* Key identifier (in ticket header) */
    uint8_t aes_key[CLJ_TICKET_AES_KEY_LEN]; /* AES-256 encryption key */
    uint8_t hmac_key[CLJ_TICKET_HMAC_KEY_LEN]; /* HMAC-SHA256 key */
    uint64_t not_before;                     /* Activation time (ms since epoch) */
    uint64_t not_after;                      /* Expiration time (ms since epoch) */
} clj_session_ticket_t;

/* Forward declarations for ticket manager types */
typedef struct clj_ticket_manager clj_ticket_manager_t;
typedef struct clj_encrypt_ticket clj_encrypt_ticket_t;

/* Create picotls context for QUIC TLS 1.3.
 * Uses OpenSSL-backed primitives for cryptographic operations.
 * Configures ALPN callback for HTTP/3 protocol negotiation.
 * Parameters:
 *   cert_file: path to PEM certificate file (optional, must pair with key_file)
 *   key_file: path to PEM private key file (optional, must pair with cert_file)
 *   lookup_cb: TLS lookup callback for SNI handshakes, or NULL to disable
 *   lookup_user_ctx: opaque user context passed to lookup_cb
 * Returns: ptls_context_t pointer on success, NULL on error
 * Note: Caller must free with clj_h2o_free_ptls_ctx when done
 */
ptls_context_t *clj_h2o_create_ptls_ctx(const char *cert_file,
                                        const char *key_file,
                                        clj_tls_lookup_cb lookup_cb,
                                        void *lookup_user_ctx);

/* Free picotls context and associated resources, including the
   encrypt_ticket passed to clj_ptls_ctx_set_tickets */
void clj_h2o_free_ptls_ctx(ptls_context_t *ctx);

/* Create quicly context configured for HTTP/3.
 * Starts from quicly_spec_context and configures:
 *   - TLS context from ptls_ctx
 *   - CID encryptor with random key
 *   - resumption token generator using the address token keys of the
 *     accepting worker
 *   - HTTP/3 transport parameters via h2o_http3_server_amend_quicly_context
 * Parameters:
 *   ptls_ctx: picotls context from clj_h2o_create_ptls_ctx
 *   globalconf: h2o global configuration for HTTP/3 settings
 * Returns: quicly_context_t pointer on success, NULL on error
 * Note: Caller must free with clj_h2o_free_quicly_ctx when done
 */
quicly_context_t *clj_h2o_create_quicly_ctx(ptls_context_t *ptls_ctx,
                                            h2o_globalconf_t *globalconf);

/* Free quicly context and CID encryptor */
void clj_h2o_free_quicly_ctx(quicly_context_t *ctx);

/* Open a pooled UDP transport reservation for HTTP/3.
 * The returned handle owns the pooled transport metadata and reserves the port
 * until worker attachments take over.
 */
clj_http3_udp_transport_t *clj_h2o_http3_open_udp_transport(const char *host,
                                                            uint16_t port);

/* Attach an HTTP/3 worker context to a pooled UDP transport.
 * The worker attachment joins the transport under (node_id, thread_id) but
 * starts non-accepting until the transport activates that generation.
 * Address tokens use keys derived from ticket_mgr's session ticket keys; with
 * a NULL ticket_mgr presented tokens are ignored.
 */
clj_http3_ctx_t *
clj_h2o_http3_attach_udp_transport(h2o_context_t *h2o_ctx, h2o_evloop_t *loop,
                                   quicly_context_t *quic_ctx,
                                   h2o_hostconf_t **hosts,
                                   clj_http3_udp_transport_t *transport,
                                   clj_ticket_manager_t *ticket_mgr,
                                   uint64_t node_id, uint32_t thread_id);

/* Mark one generation as the active acceptor for a pooled UDP transport.
 * Existing connections for older generations continue to route by CID, while
 * new Initial packets are forwarded to the active generation.
 */
void clj_h2o_http3_activate_udp_transport_generation(
    clj_http3_udp_transport_t *transport,
    uint64_t node_id);

/* Release a worker context that was attached to a pooled UDP transport.
 * This closes only the worker-owned dup'd fd.
 */
void clj_h2o_http3_detach_udp_transport(clj_http3_ctx_t *ctx);

/* Close the UDP sockets of a worker context on its listener's port, the
 * listener socket and the sockets connected to clients, so that the port can
 * be bound again and the kernel sends it no datagrams. For a worker whose
 * loop has ended and whose context is kept because it still has connections.
 * Call it from any thread after the loop's thread has ended. The context and
 * its transport stay valid, and clj_h2o_http3_dispose_worker_ctx can still
 * free the context. Returns 0, or -1 when no stand-in socket can be opened, in
 * which case the listener socket stays open.
 */
int clj_h2o_http3_close_worker_sockets(clj_http3_ctx_t *ctx);

/* Release the pooled UDP transport and any reservation socket it still owns. */
void clj_h2o_http3_release_udp_transport(clj_http3_udp_transport_t *transport);

/* Stop accepting new HTTP/3 connections by setting acceptor to NULL.
   Existing connections (including those in handshake) continue to completion.
   Call this before requesting shutdown to prevent new connection attempts. */
void clj_h2o_http3_stop_accepting(clj_http3_ctx_t *ctx);

/* Stop sending new QUIC connections from other workers to this worker, for
   example after its thread failed. Safe to call from any thread. */
void clj_h2o_http3_withdraw_worker(clj_http3_ctx_t *ctx);

/* Get the number of active HTTP/3 connections on this context */
size_t clj_h2o_http3_num_connections(clj_http3_ctx_t *ctx);

/* For tests and diagnostics, from any thread while `transport` is not
   released, also after the worker's context is disposed: the datagrams
   worker `thread_id` of generation `node_id` has forwarded to other
   workers, and the UDP sockets it holds connected to clients whose
   datagrams the kernel delivers to another worker; 0 for an unknown
   worker */
uint64_t clj_h2o_http3_forwarded_datagrams(clj_http3_udp_transport_t *transport,
                                           uint64_t node_id,
                                           uint32_t thread_id);
uint32_t clj_h2o_http3_connected_sockets(clj_http3_udp_transport_t *transport,
                                         uint64_t node_id, uint32_t thread_id);

/* Dispose HTTP/3 worker context and close UDP socket.
   Note: all connections must be closed first (num_connections == 0) */
void clj_h2o_http3_dispose_worker_ctx(clj_http3_ctx_t *ctx);

/* Global connection limit API.
   Process-global counter shared across all workers and listeners in the JVM.
   Used for consistent enforcement of max-connections across HTTP/1.1, HTTP/2, and HTTP/3. */

/* Set the maximum allowed connections. Zero means unlimited. */
void clj_h2o_conn_limit_set_max(uint32_t max);

/* Get current connection count. */
uint32_t clj_h2o_conn_limit_current(void);

/* Atomically try to acquire a connection slot.
   Returns 1 if acquired (count was < max), 0 if at limit. */
int clj_h2o_conn_limit_try_acquire(void);

/* Release a connection slot (decrement counter). */
void clj_h2o_conn_limit_release(void);

/* Session ticket manager lifecycle */

/* Create a new ticket manager. Returns NULL on allocation failure. */
clj_ticket_manager_t *clj_ticket_manager_create(uint32_t ticket_lifetime_seconds);

/* Destroy ticket manager and securely erase all keys. */
void clj_ticket_manager_destroy(clj_ticket_manager_t *mgr);

/* Replace all keys atomically. Thread-safe via copy-on-write.
   Keys are copied, caller retains ownership of input array. */
int clj_ticket_manager_set_keys(
    clj_ticket_manager_t *mgr,
    const clj_session_ticket_t *keys,
    size_t num_keys);

/* Get current key count (for monitoring). */
size_t clj_ticket_manager_key_count(clj_ticket_manager_t *mgr);

/* Set the QUIC transport params hash. Called after quicly_context creation. */
void clj_ticket_manager_set_quic_tag(
    clj_ticket_manager_t *mgr,
    const quicly_context_t *quic_ctx);

/* Wire ticket manager into ptls context for session tickets.
   Creates encrypt_ticket callback structure and configures ticket lifetime. */
clj_encrypt_ticket_t *clj_ticket_manager_create_encrypt_ticket(
    clj_ticket_manager_t *mgr,
    int is_quic);

/* Free an encrypt_ticket that clj_ptls_ctx_set_tickets refused. NULL is a
   no-op. */
void clj_free_encrypt_ticket(clj_encrypt_ticket_t *encrypt_ticket);

/* Configure ptls context for session tickets.
   Sets encrypt_ticket callback, ticket lifetime, and max early data size.
   ctx must come from clj_h2o_create_ptls_ctx. Call it once per context,
   before the context is used. On success clj_h2o_free_ptls_ctx frees
   encrypt_ticket. Returns 0, or -1 without changing anything when ctx is
   NULL or already has an encrypt_ticket; the caller then keeps
   encrypt_ticket. */
int clj_ptls_ctx_set_tickets(
    ptls_context_t *ctx,
    clj_encrypt_ticket_t *encrypt_ticket,
    uint32_t ticket_lifetime,
    uint32_t max_early_data_size);

/* Configure SSL_CTX for TCP TLS session tickets.
   Wires the ticket manager into the OpenSSL ticket key callback. */
void clj_ssl_ctx_set_tickets(
    SSL_CTX *ctx,
    clj_ticket_manager_t *mgr);

/* Route paths (route_path.c) */

typedef struct st_clj_headers_desc_t clj_headers_desc_t;
typedef struct st_clj_headers_filter_t clj_headers_filter_t;

/* Copies `cmds` (0 or more rules) into an immutable C-heap descriptor for
 * dynamic per-worker response header revisions. Returns NULL for an invalid
 * command, empty name, prohibited name, or allocation failure. */
clj_headers_desc_t *
clj_headers_desc_create(const clj_header_command_t *cmds, size_t count);

/* Releases a descriptor created by clj_headers_desc_create. */
void clj_headers_desc_release(clj_headers_desc_t *desc);

/* Prepares a candidate response header revision from `desc` on `ctx`'s worker
 * slot for `filter`. Must run on `ctx`'s event loop thread. */
clj_proxy_prepare_status_t
clj_headers_worker_prepare(h2o_context_t *ctx, clj_headers_filter_t *filter,
                           const clj_headers_desc_t *desc);

/* Publishes the prepared response header revision on `ctx`'s worker slot for
 * `filter` and moves the previous revision to the retiring list. Must run on
 * `ctx`'s event loop thread. */
void clj_headers_worker_publish(h2o_context_t *ctx,
                                clj_headers_filter_t *filter);

/* Discards the prepared response header revision on `ctx`'s worker slot for
 * `filter`. Must run on `ctx`'s event loop thread. */
void clj_headers_worker_discard(h2o_context_t *ctx,
                                clj_headers_filter_t *filter);

/* Registers `path` on `hostconf` with the filters of a route: when
 * `headers_desc` or `out_headers_filter` is non-NULL, registers a dynamic
 * response header filter (storing the filter pointer in `*out_headers_filter`
 * when non-NULL) before response compression and any internal-only guard. When
 * `internal_only` is nonzero, registers a handler first that answers direct
 * external requests with 404 and lets reprocessed requests continue to the
 * route handler. Returns the path for the route's handler. */
h2o_pathconf_t *
clj_h2o_register_route_path(h2o_hostconf_t *hostconf, const char *path,
                            clj_headers_desc_t *headers_desc,
                            const clj_h2o_flat_globalconf_t *flat,
                            int internal_only,
                            clj_headers_filter_t **out_headers_filter);

/* The request counters of one route. Each worker of a generation adds to
 * them in its route logger. Counters only grow. */
typedef enum {
  CLJ_ROUTE_METRIC_REQUESTS,
  /* A status outside 100 to 599, or 0 when the exchange ended before a
     response head. */
  CLJ_ROUTE_METRIC_STATUS_OTHER,
  CLJ_ROUTE_METRIC_STATUS_1XX,
  CLJ_ROUTE_METRIC_STATUS_2XX,
  CLJ_ROUTE_METRIC_STATUS_3XX,
  CLJ_ROUTE_METRIC_STATUS_4XX,
  CLJ_ROUTE_METRIC_STATUS_5XX,
  /* req->bytes_sent: body bytes of the final response. */
  CLJ_ROUTE_METRIC_BYTES_SENT,
  CLJ_ROUTE_METRIC_REQ_BODY_BYTES_RECEIVED,
  /* From request_begin_at to response_end_at, in microsecond steps. */
  CLJ_ROUTE_METRIC_DURATION_NS,
  CLJ_ROUTE_METRIC_COUNT
} clj_route_metric_t;

typedef struct {
  _Atomic uint64_t counters[CLJ_ROUTE_METRIC_COUNT];
} clj_route_metrics_t;

/* The access log event of one request that a route logger gives to its log
 * callback. The strings point into the request's memory pool, which H2O frees
 * when the callback returns, so the callback must copy them. */
typedef struct {
  h2o_iovec_t authority;     /* req->input.authority */
  h2o_iovec_t method;        /* req->input.method */
  h2o_iovec_t original_path; /* req->input.path */
  h2o_iovec_t path;          /* req->path */
  uint64_t bytes_sent;
  uint64_t req_body_bytes_received;
  /* req->proxy_stats of the last upstream exchange, headers included. 0 when
     the request was not proxied. */
  uint64_t upstream_bytes_sent;
  uint64_t upstream_bytes_received;
  uint64_t duration_ns;
  uint32_t route_index;
  int32_t status;       /* 0 when the exchange ended before a response head */
  int32_t http_version; /* req->version, such as 0x101 or 0x200 */
} clj_route_log_event_t;

/* Called on the worker loop. Must copy what it needs and return at once. */
typedef void (*clj_route_log_cb)(const clj_route_log_event_t *event);

typedef struct {
  h2o_logger_t super; /* Must be first member for safe casting */
  clj_route_metrics_t *metrics;
  _Atomic clj_route_log_cb on_log; /* NULL for a route without a log callback */
  uint32_t route_index;
  int internal_only;
} clj_route_logger_t;

/* Adds to `pathconf` a logger that counts each request of the path in
 * `metrics` when H2O disposes it. When `on_log` is not NULL, the logger also
 * passes the event of each request, with `route_index`, to `on_log`. `metrics`
 * and `on_log` must stay valid until every context of the global configuration
 * is disposed. */
clj_route_logger_t *clj_h2o_register_route_logger(h2o_pathconf_t *pathconf,
                                                  clj_route_metrics_t *metrics,
                                                  uint32_t route_index,
                                                  clj_route_log_cb on_log);

/* Atomically updates the log callback pointer of `logger` with release
 * semantics. Setting NULL disables JVM upcalls on subsequent logged requests. */
void clj_h2o_route_logger_set_on_log(clj_route_logger_t *logger,
                                     clj_route_log_cb on_log);

/* Returns 1 when `pathconf` is a compiled :dispatch route path rather than an
   internal non-dispatch path such as an ACME HTTP-01 challenge handler. Only
   compiled :dispatch paths register a route logger on pathconf->_loggers. */
static inline int clj_h2o_is_dispatch_path(const h2o_pathconf_t *pathconf) {
  return pathconf != NULL && pathconf->_loggers.size != 0;
}

static inline int
clj_h2o_is_internal_only_path(const h2o_pathconf_t *pathconf) {
  return clj_h2o_is_dispatch_path(pathconf) &&
         ((const clj_route_logger_t *)pathconf->_loggers.entries[0])
             ->internal_only;
}

size_t clj_route_metrics_size(void);

size_t clj_route_log_event_size(void);

#endif /* CLJ_H2O_SHIM_H */
