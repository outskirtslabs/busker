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

typedef enum {
  CLJ_CLIENT_UPLOAD_READY = 0,
  CLJ_CLIENT_UPLOAD_ENDED = 1
} clj_client_upload_state_t;

/* News of a streamed request body: the upstream took the last write, so one
 * clj_client_write may follow (CLJ_CLIENT_UPLOAD_READY), or the upload failed
 * after the response ended and takes no more writes (CLJ_CLIENT_UPLOAD_ENDED).
 * Other failures end the call through the other callbacks. */
typedef void (*clj_client_proceed_cb)(uint64_t client_id, int32_t state);

typedef struct {
  clj_client_head_cb on_head;
  clj_client_body_cb on_body;
  clj_client_error_cb on_error;
  clj_client_proceed_cb on_proceed;
} clj_client_callbacks_t;

typedef enum {
  CLJ_CLIENT_REQ_BODY_NONE = 0,
  CLJ_CLIENT_REQ_BODY_BYTES = 1,
  CLJ_CLIENT_REQ_BODY_STREAM = 2,
  CLJ_CLIENT_REQ_BODY_PARENT = 3
} clj_client_req_body_t;

/* The request of one call. The function copies every string.
 *
 * `body_kind` CLJ_CLIENT_REQ_BODY_BYTES sends the `body_len` bytes of `body`
 * with a Content-Length. CLJ_CLIENT_REQ_BODY_STREAM sends the body with
 * clj_client_write: with a Content-Length of `stream_length`, or chunked when
 * `stream_length` is UINT64_MAX. CLJ_CLIENT_REQ_BODY_PARENT streams the
 * unread body of the parent request. UINT64_MAX then uses the parent's
 * known length, or chunked framing. `timeout_ms` of 0 sets no deadline, and
 * UINT64_MAX uses the worker's pinned global proxy revision io_timeout. */
typedef struct {
  uint64_t id;
  uint64_t timeout_ms;
  const char *url;
  size_t url_len;
  const char *host_header;
  size_t host_header_len;
  const char *method;
  size_t method_len;
  const clj_header_t *headers;
  size_t headers_len;
  const char *body;
  size_t body_len;
  uint64_t stream_length;
  int32_t body_kind;
} clj_client_params_t;

typedef enum {
  CLJ_CLIENT_OK = 0,
  CLJ_CLIENT_URL_INVALID = 1,
  CLJ_CLIENT_SCHEME_UNSUPPORTED = 2,
  CLJ_CLIENT_UNIX_PATH_INVALID = 3,
  CLJ_CLIENT_REQUEST_ENDED = 4,
  CLJ_CLIENT_ARGUMENT_INVALID = 5,
  CLJ_CLIENT_UPLOAD_REFUSED = 6,
  CLJ_CLIENT_WRITE_FAILED = 7,
  CLJ_CLIENT_ALLOC_FAILED = 8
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

/* Writes `len` bytes of the streamed request body of `c`, and ends the body
 * when `is_end` is set. Call it once per CLJ_CLIENT_UPLOAD_READY. `len` is 0
 * only to end the body. The function copies the bytes, and the loop's next
 * turn gives them to H2O. Returns CLJ_CLIENT_OK, CLJ_CLIENT_UPLOAD_REFUSED
 * when the upload has no write credit or the native client is gone,
 * CLJ_CLIENT_ARGUMENT_INVALID when the write breaks the framing of the body,
 * or CLJ_CLIENT_WRITE_FAILED when the copy failed. After any status but
 * CLJ_CLIENT_OK, the upload takes no more writes and the caller releases the
 * call. When H2O refuses the bytes later, the call fails through `on_error`
 * or `on_body`. */
int32_t clj_client_write(clj_client_req_t *c, const char *bytes, size_t len,
                         int32_t is_end);

/* Sends the final response of `parent` with `status` and `headers`, and the
 * response body of its call `c`, which the shim streams from the upstream to
 * the client without the JVM, as lib/core/proxy.c does. Call it once per
 * call, after the response head, when the JVM did not read the body.
 *
 * `content_length` is the downstream Content-Length, or UINT64_MAX when it is
 * unknown. When it is known, a body of another length fails the response.
 * With `suppress_body`, for a HEAD request or a 204, 205 or 304 status, the
 * response has no body and the call is cancelled. `c` is NULL when the call
 * ended before: the response then fails after its head, unless
 * `suppress_body`.
 *
 * A failed upstream body fails the response with H2O_SEND_STATE_ERROR: H2O
 * closes an HTTP/1.1 connection, resets an HTTP/2 stream, and the shim
 * resets an HTTP/3 stream. The end of the request cancels the call. The
 * deadline of the call covers each pause of the body, also when the client
 * is slow. No response-body callback of the call runs after this, so the JVM
 * releases the call after request cleanup.
 *
 * Returns 1 when the response started, and 0 when the request ended or its
 * response started before. */
int32_t clj_client_shortcut(clj_req_ctx_t *parent, clj_client_req_t *c,
                            int32_t status, const clj_header_t *headers,
                            size_t headers_len, uint64_t content_length,
                            int32_t compress_hint, int32_t suppress_body);

/* Cancels the native call if it runs and frees `c`. Never call it from a
 * callback of this file, nor while the response of a shortcut can still
 * send, that is before request cleanup. */
void clj_client_release(clj_client_req_t *c);

/* Cancels the native calls of `parent` and detaches them from it. Request
 * cleanup calls it. Their callbacks do not run again, and the JVM still
 * releases each call. */
void clj_client_cancel_all(clj_req_ctx_t *parent);

/* Stops taking parent body chunks when the downstream response ends. */
void clj_client_detach_parent_upload(clj_client_req_t *c);

size_t clj_client_params_size(void);
size_t clj_client_callbacks_size(void);

#endif /* CLJ_H2O_CLIENT_H */
