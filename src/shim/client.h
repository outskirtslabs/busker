#ifndef CLJ_H2O_CLIENT_H
#define CLJ_H2O_CLIENT_H

#include "shim.h"

/* HTTP client calls that a Ring handler makes with h2o_httpclient_connect on
 * the event loop of its request. Every function runs on that loop.
 *
 * The JVM keeps the only reference to a clj_client_req_t and frees it with
 * clj_client_release, exactly once. Native events change its state and report
 * through the callbacks, which run on the loop inside H2O callbacks. A
 * callback must copy what it needs, return at once and call no function of
 * this file. */

typedef struct clj_client_req_t clj_client_req_t;

/* The response head. `headers` excludes hop-by-hop fields and the fields
 * that the Connection field names. `content_length` is the decoded
 * Content-Length, or UINT64_MAX when the response has none. */
typedef void (*clj_client_head_cb)(uint64_t client_id, int32_t status,
                                   int32_t version,
                                   const clj_header_t *headers,
                                   size_t headers_len,
                                   uint64_t content_length);

typedef enum {
  CLJ_CLIENT_BODY_DATA = 0,
  CLJ_CLIENT_BODY_EOF = 1,
  CLJ_CLIENT_BODY_ERROR = 2
} clj_client_body_state_t;

/* One answer to a clj_client_read: `len` bytes of body, the end of the body,
 * or an error with its message. */
typedef void (*clj_client_body_cb)(uint64_t client_id, const char *bytes,
                                   size_t len, int32_t state,
                                   const char *error);

/* The call ended before a response head: a failed connection, a failed or
 * rejected head, or the deadline. */
typedef void (*clj_client_error_cb)(uint64_t client_id, const char *error);

typedef struct {
  clj_client_head_cb on_head;
  clj_client_body_cb on_body;
  clj_client_error_cb on_error;
} clj_client_callbacks_t;

/* The request of one call. The function copies every string. With
 * `has_body`, the request carries the `body_len` bytes of `body` and a
 * Content-Length. `timeout_ms` of 0 sets no deadline. */
typedef struct {
  uint64_t id;
  uint64_t timeout_ms;
  const char *url;
  size_t url_len;
  const char *method;
  size_t method_len;
  const clj_header_t *headers;
  size_t headers_len;
  const char *body;
  size_t body_len;
  int32_t has_body;
} clj_client_params_t;

typedef enum {
  CLJ_CLIENT_OK = 0,
  CLJ_CLIENT_URL_INVALID = 1,
  CLJ_CLIENT_SCHEME_UNSUPPORTED = 2,
  CLJ_CLIENT_UNIX_PATH_INVALID = 3,
  CLJ_CLIENT_REQUEST_ENDED = 4,
  CLJ_CLIENT_ARGUMENT_INVALID = 5
} clj_client_status_t;

/* Starts the call of `params` on the event loop of the request of `parent`,
 * through the worker's proxy client context and the global socket pool, and
 * attaches it to `parent`. Writes the clj_client_status_t to `status`.
 * Returns the call, or NULL when `status` is not CLJ_CLIENT_OK. A connection
 * that fails at once reports through `on_error` before this returns, and the
 * caller still releases the call. */
clj_client_req_t *clj_client_start(clj_req_ctx_t *parent,
                                   const clj_client_callbacks_t *callbacks,
                                   const clj_client_params_t *params,
                                   int32_t *status);

/* Asks for the next answer of `on_body`. It comes before this returns when
 * body bytes or the end are ready, else when they arrive. Call it once per
 * answer, after the response head. */
void clj_client_read(clj_client_req_t *c);

/* Cancels the native call if it runs and frees `c`. Never call it from a
 * callback of this file. */
void clj_client_release(clj_client_req_t *c);

/* Cancels the native calls of `parent` and detaches them from it. Request
 * cleanup calls it. Their callbacks do not run again, and the JVM still
 * releases each call. */
void clj_client_cancel_all(clj_req_ctx_t *parent);

size_t clj_client_params_size(void);
size_t clj_client_callbacks_size(void);

#endif /* CLJ_H2O_CLIENT_H */
