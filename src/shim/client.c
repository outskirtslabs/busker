#include "client.h"
#include <inttypes.h>
#include <string.h>
#include <sys/un.h>

/* The largest body answer. A reader asks again for the rest, so a body read
   copies at most this much into the JVM at a time. */
#define CLJ_CLIENT_CHUNK_MAX 65536

static const char client_timed_out[] = "client request timed out";
static const char client_request_ended[] = "the request of the client call ended";
static const char client_write_failed[] = "a request body write failed";
static const char client_body_length_mismatch[] =
    "request body does not match its content length";
static const char client_body_too_long[] =
    "the upstream body is longer than the response content length";

/* Streams the response body of a call to the client of its parent request,
   as lib/core/proxy.c does: H2O calls `super.proceed` when it sent the slice
   of `sending`. The generator is in the pool of the call, and the JVM frees
   the call only after request cleanup reached it, so a send that ends the
   request leaves the generator readable. That replaces the stack flag of
   lib/core/proxy.c, whose generator is in the request pool. */
typedef struct {
  h2o_generator_t super;
  h2o_doublebuffer_t sending;
  clj_client_req_t *call;
  /* NULL once the response ended or the request ended */
  clj_req_ctx_t *parent;
  /* The bytes of the content length that H2O did not finish sending, or
     UINT64_MAX when the length is unknown */
  uint64_t remaining;
  size_t in_flight;
} clj_shortcut_generator_t;

/* One call. The three response events of lib/core/proxy.c decide when the
   native client goes away: the request is sent (`req_done`), the response
   ended (`res_done`), or the response failed (`had_body_error`). A NULL
   `client` never means the end of the response. */
struct clj_client_req_t {
  h2o_mem_pool_t pool;
  uint64_t id;
  const clj_client_callbacks_t *callbacks;
  h2o_context_t *ctx;
  /* NULL once request cleanup detached the call */
  clj_req_ctx_t *parent;
  h2o_linklist_t parent_link;
  /* The native client while H2O can call back for it */
  h2o_httpclient_t *client;
  /* Worker-local global proxy revision pinned from call start until release */
  clj_global_proxy_rev_t *global_rev;
  /* Scheme and authority with path "/". h2o_socketpool_connect keeps the
     first URL of an origin in the global socket pool, and lib/core/proxy.c
     puts the path of that URL in front of later forwarded paths. */
  h2o_url_t origin;
  h2o_url_t url;
  h2o_iovec_t host_header;
  h2o_iovec_t method;
  h2o_headers_t headers;
  h2o_iovec_t body;
  clj_client_req_body_t body_kind;
  /* The bytes of a streamed body still to write, or UINT64_MAX when the body
     is chunked */
  uint64_t upload_left;
  /* The body bytes that the native client held when the response ended or
     failed */
  h2o_buffer_t *after_closed;
  const char *error;
  uint64_t timeout_ms;
  /* Covers the connection and the head together, then each pause of the
     body, also while H2O stops reading because the reader is slow. Each
     write credit of a streamed request body restarts it, so it covers each
     pause of the upload, and the wait for the head after the last write. */
  h2o_timer_t deadline;
  /* The chunk of the last clj_client_write, until `write_timer` gives it to
     write_req inside h2o_evloop_run. A socket write that ends at once links
     the socket to the loop's pending list, and h2o_evloop_run drains that
     list only inside a turn. Outside a turn, a cancel before the next turn
     would let the next turn free the socket while the list still holds it. */
  h2o_buffer_t *upload_buf;
  h2o_timer_t write_timer;
  const char *upload_error;
  /* Set when the shim sends the response body to the client */
  clj_shortcut_generator_t *shortcut;
  /* http1client asserts that no request write is in flight. A write credit
     comes from each proceed callback and allows one clj_client_write. */
  unsigned write_credit : 1;
  unsigned upload_end : 1;
  unsigned end_sent : 1;
  unsigned req_done : 1;
  unsigned res_done : 1;
  unsigned had_body_error : 1;
  unsigned head_done : 1;
  unsigned read_pending : 1;
  unsigned answered_end : 1;
};

size_t clj_client_params_size(void) { return sizeof(clj_client_params_t); }

size_t clj_client_callbacks_size(void) {
  return sizeof(clj_client_callbacks_t);
}

/* A read already scheduled by the transport can still deliver one chunk.
   Do not grant another credit or let the transport abort the response. */
static int ignore_upload_chunk(void *self, int is_end_stream) {
  (void)self;
  (void)is_end_stream;
  return 0;
}

static void detach_parent_upload(clj_client_req_t *c, clj_body_state_t state) {
  clj_req_ctx_t *parent = c->parent;
  if (parent == NULL || parent->upload_client != c)
    return;
  h2o_req_t *req = parent->req;
  if (req->write_req.ctx == c) {
    req->write_req.cb =
        state == CLJ_BODY_CLIENT_ABORTED ? ignore_upload_chunk : NULL;
    req->write_req.ctx = NULL;
  }
  parent->upload_client = NULL;
  parent->body_state = state;
  h2o_timer_unlink(&parent->decision_timer);
}

void clj_client_detach_parent_upload(clj_client_req_t *c) {
  detach_parent_upload(c, CLJ_BODY_CLIENT_ABORTED);
}

/* Forgets the native client. Call it only when H2O calls back for the client
   no more: H2O frees it after the current callback, or it was cancelled. */
static void detach_client(clj_client_req_t *c) {
  clj_client_detach_parent_upload(c);
  if (c->client != NULL)
    c->client->data = NULL;
  c->client = NULL;
  h2o_timer_unlink(&c->write_timer);
}

static void cancel_client(clj_client_req_t *c) {
  h2o_httpclient_t *client = c->client;
  c->write_credit = 0;
  detach_client(c);
  if (client != NULL)
    client->cancel(client);
}

/* Restarts the deadline while the native client still holds a connection. */
static void rearm_deadline(clj_client_req_t *c) {
  h2o_timer_unlink(&c->deadline);
  if (c->client != NULL && c->timeout_ms != 0)
    h2o_timer_link(c->ctx->loop, c->timeout_ms, &c->deadline);
}

static void fail_head(clj_client_req_t *c, const char *errstr) {
  h2o_timer_unlink(&c->deadline);
  c->head_done = 1;
  c->res_done = 1;
  c->had_body_error = 1;
  c->error = errstr;
  c->callbacks->on_error(c->id, errstr);
}

/* While the response runs, its bytes are in the client's buffer. */
static h2o_buffer_t **pending_input(clj_client_req_t *c) {
  return c->res_done || c->had_body_error ? &c->after_closed : c->client->buf;
}

/* Answers a pending read when bytes, the end or an error are ready. Inside a
   body callback of H2O, the client updates its read window itself when the
   callback returns. */
static void answer_read(clj_client_req_t *c, int in_body_callback) {
  if (!c->read_pending)
    return;
  h2o_buffer_t **input = pending_input(c);
  if ((*input)->size != 0) {
    size_t len = (*input)->size < CLJ_CLIENT_CHUNK_MAX ? (*input)->size
                                                       : CLJ_CLIENT_CHUNK_MAX;
    c->read_pending = 0;
    rearm_deadline(c);
    c->callbacks->on_body(c->id, (*input)->bytes, len, CLJ_CLIENT_BODY_DATA,
                          NULL);
    h2o_buffer_consume(input, len);
    if (!in_body_callback && c->client != NULL && !c->res_done &&
        !c->had_body_error)
      c->client->update_window(c->client);
    return;
  }
  if (!c->res_done && !c->had_body_error)
    return;
  c->read_pending = 0;
  c->answered_end = 1;
  if (c->had_body_error)
    c->callbacks->on_body(c->id, NULL, 0, CLJ_CLIENT_BODY_ERROR, c->error);
  else
    c->callbacks->on_body(c->id, NULL, 0, CLJ_CLIENT_BODY_EOF, NULL);
}

/* The response ended or failed. Takes the bytes that the client still holds,
   because the client frees its buffer. After an end, the client still calls
   back for the request until it is written. */
static void close_response(clj_client_req_t *c, h2o_httpclient_t *client,
                           const char *errstr) {
  c->after_closed = *client->buf;
  h2o_buffer_init(client->buf, &h2o_socket_buffer_prototype);
  if (errstr == h2o_httpclient_error_is_eos) {
    c->res_done = 1;
    if (c->req_done)
      detach_client(c);
  } else {
    c->had_body_error = 1;
    c->error = errstr;
    detach_client(c);
  }
  rearm_deadline(c);
}

/* Stops the native client of a call whose response nobody takes any more.
   A response that did not end fails with `errstr`. */
static void end_call(clj_client_req_t *c, const char *errstr) {
  cancel_client(c);
  h2o_timer_unlink(&c->deadline);
  c->head_done = 1;
  c->req_done = 1;
  if (!c->res_done && !c->had_body_error) {
    c->had_body_error = 1;
    c->error = errstr;
  }
}

static int shortcut_overruns(clj_shortcut_generator_t *gen) {
  return gen->remaining != UINT64_MAX &&
         gen->sending.buf->size + (*pending_input(gen->call))->size >
             gen->remaining;
}

/* Hands the next slice to H2O, or ends the response once the upstream body
   ended or failed. A body longer than the content length fails before H2O
   gets any byte past it. Call it only when H2O sends nothing of `sending`.
   The send can end the request and run request cleanup. */
static void shortcut_send(clj_shortcut_generator_t *gen) {
  clj_client_req_t *c = gen->call;
  clj_req_ctx_t *parent = gen->parent;
  h2o_send_state_t state = H2O_SEND_STATE_IN_PROGRESS;
  h2o_iovec_t slice = h2o_iovec_init(NULL, 0);
  if (!c->had_body_error && shortcut_overruns(gen)) {
    c->had_body_error = 1;
    c->error = client_body_too_long;
  }
  if (c->had_body_error) {
    state = H2O_SEND_STATE_ERROR;
  } else {
    h2o_buffer_t **input = pending_input(c);
    slice = h2o_doublebuffer_prepare(&gen->sending, input,
                                     parent->req->preferred_chunk_size);
    if (c->res_done && slice.len == gen->sending.buf->size &&
        (*input)->size == 0) {
      /* A known length that the upstream body does not fill is a
         truncation */
      state = gen->remaining == UINT64_MAX || gen->remaining == slice.len
                  ? H2O_SEND_STATE_FINAL
                  : H2O_SEND_STATE_ERROR;
    } else if (slice.len == 0) {
      return;
    }
  }
  gen->in_flight = slice.len;
  if (h2o_send_state_is_in_progress(state))
    rearm_deadline(c);
  else
    gen->parent = NULL;
  h2o_sendvec_t vec;
  h2o_sendvec_init_raw(&vec, slice.base, slice.len);
  clj_h2o_sendvec(parent, &vec, slice.len != 0 ? 1 : 0, state);
}

static void shortcut_proceed(h2o_generator_t *self, h2o_req_t *req) {
  (void)req;
  clj_shortcut_generator_t *gen =
      H2O_STRUCT_FROM_MEMBER(clj_shortcut_generator_t, super, self);
  clj_client_req_t *c = gen->call;
  if (gen->remaining != UINT64_MAX)
    gen->remaining -= gen->in_flight;
  gen->in_flight = 0;
  h2o_doublebuffer_consume(&gen->sending);
  if (gen->parent == NULL)
    return;
  shortcut_send(gen);
  if (c->client != NULL && !c->res_done && !c->had_body_error) {
    /* Give the upstream a fresh deadline budget when proceeding into a wait
       for more bytes after a slow downstream consume. */
    if (gen->parent != NULL && !gen->sending.inflight)
      rearm_deadline(c);
    c->client->update_window(c->client);
  }
}

/* H2O stops a response whose client went away before the response ended */
static void shortcut_stop(h2o_generator_t *self, h2o_req_t *req) {
  (void)req;
  clj_shortcut_generator_t *gen =
      H2O_STRUCT_FROM_MEMBER(clj_shortcut_generator_t, super, self);
  gen->parent = NULL;
  end_call(gen->call, client_request_ended);
}

static int shortcut_on_body(clj_client_req_t *c, h2o_httpclient_t *client,
                            const char *errstr) {
  clj_shortcut_generator_t *gen = c->shortcut;
  int ret = 0;
  if (errstr != NULL) {
    close_response(c, client, errstr);
  } else if (shortcut_overruns(gen)) {
    /* H2O closes a client whose body callback returns non-zero */
    detach_client(c);
    h2o_timer_unlink(&c->deadline);
    c->had_body_error = 1;
    c->error = client_body_too_long;
    ret = -1;
  }
  if (gen->parent != NULL && !gen->sending.inflight)
    shortcut_send(gen);
  return ret;
}

static int on_body(h2o_httpclient_t *client, const char *errstr,
                   h2o_header_t *trailers, size_t num_trailers) {
  (void)trailers, (void)num_trailers;
  clj_client_req_t *c = client->data;
  if (c->shortcut != NULL)
    return shortcut_on_body(c, client, errstr);
  if (errstr != NULL)
    close_response(c, client, errstr);
  if (c->read_pending) {
    answer_read(c, 1);
  } else if (c->had_body_error && c->after_closed->size == 0 &&
             !c->answered_end) {
    c->answered_end = 1;
    c->callbacks->on_body(c->id, NULL, 0, CLJ_CLIENT_BODY_ERROR, c->error);
  }
  return 0;
}

static int is_hop_by_hop(const h2o_iovec_t *name, h2o_iovec_t connection) {
  static const h2o_iovec_t names[] = {
      {H2O_STRLIT("connection")},         {H2O_STRLIT("keep-alive")},
      {H2O_STRLIT("proxy-authenticate")}, {H2O_STRLIT("proxy-authorization")},
      {H2O_STRLIT("proxy-connection")},   {H2O_STRLIT("te")},
      {H2O_STRLIT("trailer")},            {H2O_STRLIT("transfer-encoding")},
      {H2O_STRLIT("upgrade")}};
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i)
    if (h2o_memis(name->base, name->len, names[i].base, names[i].len))
      return 1;
  return connection.base != NULL &&
         h2o_contains_token(connection.base, connection.len, name->base,
                            name->len, ',');
}

static h2o_httpclient_body_cb on_head(h2o_httpclient_t *client,
                                      const char *errstr,
                                      h2o_httpclient_on_head_t *args) {
  clj_client_req_t *c = client->data;
  if (errstr != NULL && errstr != h2o_httpclient_error_is_eos) {
    detach_client(c);
    fail_head(c, errstr);
    return NULL;
  }
  c->head_done = 1;
  if (errstr == h2o_httpclient_error_is_eos) {
    c->res_done = 1;
    if (c->req_done)
      detach_client(c);
  }
  /* Busker asks for no upgrade, so a 101 cannot start a tunnel. Returning
     NULL makes H2O close a response that has not ended. */
  if (args->status == 101) {
    if (!c->res_done)
      detach_client(c);
    fail_head(c, h2o_httpclient_error_unexpected_101);
    return NULL;
  }

  clj_header_t *headers =
      h2o_mem_alloc_pool(&c->pool, clj_header_t, args->num_headers + 1);
  size_t headers_len = 0;
  for (size_t i = 0; i < args->num_headers; ++i) {
    const h2o_header_t *h = &args->headers[i];
    if (is_hop_by_hop(h->name, args->connection))
      continue;
    headers[headers_len++] = (clj_header_t){.name = h->name->base,
                                            .name_len = h->name->len,
                                            .value = h->value.base,
                                            .value_len = h->value.len};
  }
  rearm_deadline(c);
  c->callbacks->on_head(c->id, args->status, args->version, headers,
                        headers_len,
                        args->content_length == SIZE_MAX
                            ? UINT64_MAX
                            : (uint64_t)args->content_length);
  return c->res_done ? NULL : on_body;
}

static void fail_call(clj_client_req_t *c, const char *errstr);

static void stop_parent_upload(clj_client_req_t *c, const char *errstr) {
  if (c->res_done && !c->had_body_error) {
    cancel_client(c);
    c->req_done = 1;
    h2o_timer_unlink(&c->deadline);
  } else {
    fail_call(c, errstr);
  }
}

static void on_parent_upload_failure(h2o_timer_t *timer) {
  clj_client_req_t *c =
      H2O_STRUCT_FROM_MEMBER(clj_client_req_t, write_timer, timer);
  stop_parent_upload(c, c->upload_error);
}

/* Failing a shortcut can end the parent response. Wait until H2O has
   finished processing the input chunk before ending that response. */
static void fail_parent_upload(clj_client_req_t *c, const char *errstr) {
  clj_client_detach_parent_upload(c);
  c->upload_error = errstr;
  h2o_timer_link(c->ctx->loop, 0, &c->write_timer);
}

static int parent_write_req(void *self, int is_end_stream) {
  clj_client_req_t *c = self;
  clj_req_ctx_t *parent = c->parent;
  h2o_req_t *req = parent->req;
  h2o_timer_unlink(&parent->decision_timer);
  h2o_iovec_t chunk = req->entity;
  if (chunk.len == 0 && !is_end_stream) {
    clj_h2o_resume_body(parent);
    return 0;
  }
  if (c->upload_left != UINT64_MAX) {
    if (chunk.len > c->upload_left ||
        (is_end_stream && chunk.len != c->upload_left)) {
      fail_parent_upload(c, client_body_length_mismatch);
      return 0;
    }
    c->upload_left -= chunk.len;
  }
  c->end_sent = is_end_stream != 0;
  if (c->client->write_req(c->client, chunk, is_end_stream) != 0) {
    fail_parent_upload(c, client_write_failed);
  } else if (is_end_stream) {
    detach_parent_upload(c, CLJ_BODY_CLIENT_DONE);
    /* HTTP/1.1 and HTTP/2 clear proceed_req at EOF. HTTP/3 needs an
       acknowledgment of the final chunk even after it passes EOF. */
    if (req->version >= 0x300)
      clj_h2o_resume_body(parent);
  }
  return 0;
}

/* lib/common/http1client.c calls this after each request write, the head
   included, also after the last one, and with an error when a write fails
   after the response ended. The head that H2O wrote from `c->pool` stays in
   use until then, so the client stays attached until the request is done. */
static void on_proceed(h2o_httpclient_t *client, const char *errstr) {
  clj_client_req_t *c = client->data;
  if (errstr == NULL && !c->end_sent) {
    if (c->body_kind == CLJ_CLIENT_REQ_BODY_STREAM) {
      c->write_credit = 1;
      rearm_deadline(c);
      c->callbacks->on_proceed(c->id, CLJ_CLIENT_UPLOAD_READY);
      return;
    }
    if (c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT) {
      clj_req_ctx_t *parent = c->parent;
      if (parent != NULL && parent->upload_client == c) {
        h2o_req_t *req = parent->req;
        rearm_deadline(c);
        if (req->write_req.ctx != c) {
          if (req->proceed_req == NULL) {
            if (c->upload_left != UINT64_MAX &&
                req->entity.len != c->upload_left) {
              fail_parent_upload(c, client_body_length_mismatch);
              return;
            }
            if (c->upload_left != UINT64_MAX)
              c->upload_left = 0;
            c->end_sent = 1;
            h2o_iovec_t chunk = req->entity;
            detach_parent_upload(c, CLJ_BODY_CLIENT_DONE);
            if (client->write_req(client, chunk, 1) != 0)
              fail_parent_upload(c, client_write_failed);
            return;
          }
          req->write_req.cb = parent_write_req;
          req->write_req.ctx = c;
          clj_h2o_send_continue_if_needed(parent);
          if (req->entity.len != 0) {
            if (c->upload_left != UINT64_MAX) {
              if (req->entity.len > c->upload_left) {
                fail_parent_upload(c, client_body_length_mismatch);
                return;
              }
              c->upload_left -= req->entity.len;
            }
            if (client->write_req(client, req->entity, 0) != 0)
              fail_parent_upload(c, client_write_failed);
            return;
          }
        }
        clj_h2o_resume_body(parent);
        return;
      }
      if (parent == NULL || parent->body_state != CLJ_BODY_CLIENT_DONE) {
        if (parent != NULL && parent->body_state == CLJ_BODY_DISCARDED)
          stop_parent_upload(c, client_request_ended);
        return;
      }
    }
    c->end_sent = 1;
    if (client->write_req(client, h2o_iovec_init(NULL, 0), 1) == 0)
      return;
    if (c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT) {
      fail_parent_upload(c, client_write_failed);
      return;
    }
  }
  c->req_done = 1;
  c->write_credit = 0;
  if (errstr != NULL && c->body_kind == CLJ_CLIENT_REQ_BODY_STREAM)
    c->callbacks->on_proceed(c->id, CLJ_CLIENT_UPLOAD_ENDED);
  if (c->res_done || c->had_body_error) {
    detach_client(c);
    h2o_timer_unlink(&c->deadline);
  } else if (errstr == NULL && c->body_kind >= CLJ_CLIENT_REQ_BODY_STREAM &&
             !c->head_done) {
    /* Restart the head-wait deadline once the final streamed chunk finishes. */
    rearm_deadline(c);
  }
}

static h2o_httpclient_head_cb
on_connect(h2o_httpclient_t *client, const char *errstr, h2o_iovec_t *method,
           h2o_url_t *url, const h2o_header_t **headers, size_t *num_headers,
           h2o_iovec_t *body, h2o_httpclient_proceed_req_cb *proceed_req_cb,
           h2o_httpclient_properties_t *props, h2o_url_t *origin) {
  (void)origin;
  clj_client_req_t *c = client->data;
  if (errstr != NULL) {
    /* H2O frees the client after this returns */
    detach_client(c);
    fail_head(c, errstr);
    return NULL;
  }
  *method = c->method;
  *url = c->url;
  if (c->host_header.base != NULL)
    url->authority = c->host_header;
  *headers = c->headers.entries;
  *num_headers = c->headers.size;
  /* http1client copies this first slice before starting the write. The
     framing was fixed at client start, even if HTTP/2 buffered EOF since. */
  *body = c->body;
  *proceed_req_cb = on_proceed;
  *props->chunked = c->body_kind >= CLJ_CLIENT_REQ_BODY_STREAM &&
                    c->upload_left == UINT64_MAX;
  if (c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT) {
    clj_req_ctx_t *parent = c->parent;
    h2o_req_t *req = parent->req;
    if (parent->upload_client != c) {
      detach_client(c);
      fail_head(c, client_request_ended);
      return NULL;
    }
    bool buffered = req->proceed_req == NULL;
    if (c->upload_left != UINT64_MAX) {
      if (req->entity.len > c->upload_left ||
          (buffered && req->entity.len != c->upload_left)) {
        detach_client(c);
        fail_head(c, client_body_length_mismatch);
        return NULL;
      }
      c->upload_left -= req->entity.len;
    }
    if (buffered) {
      *body = req->entity;
      detach_parent_upload(c, CLJ_BODY_CLIENT_DONE);
    } else if (req->entity.len != 0) {
      *body = req->entity;
      req->write_req.cb = parent_write_req;
      req->write_req.ctx = c;
      clj_h2o_send_continue_if_needed(parent);
    } else {
      /* Defer write_req and 100 Continue until on_proceed so an HTTP/2 client
         cannot queue EOF while entity.len is still 0, which triggers
         assert(written != 0) in lib/http2/connection.c:proceed_request. */
      *body = h2o_iovec_init(NULL, 0);
    }
  }
  return on_head;
}

/* Cancels the native client and fails the call with `errstr`. */
static void fail_call(clj_client_req_t *c, const char *errstr) {
  h2o_timer_unlink(&c->deadline);
  clj_shortcut_generator_t *gen = c->shortcut;
  if (gen != NULL) {
    end_call(c, errstr);
    if (gen->parent != NULL && !gen->sending.inflight)
      shortcut_send(gen);
    return;
  }
  cancel_client(c);
  c->req_done = 1;
  if (!c->head_done) {
    fail_head(c, errstr);
    return;
  }
  if (!c->res_done && !c->had_body_error) {
    c->had_body_error = 1;
    c->error = errstr;
  }
  if (c->read_pending) {
    answer_read(c, 0);
  } else if (!c->answered_end) {
    /* Discard unread buffered bytes and notify the JVM so slots release
       immediately while a later read still throws the timeout error. */
    h2o_buffer_dispose(&c->after_closed);
    h2o_buffer_init(&c->after_closed, &h2o_socket_buffer_prototype);
    c->had_body_error = 1;
    c->error = errstr;
    c->answered_end = 1;
    c->callbacks->on_body(c->id, NULL, 0, CLJ_CLIENT_BODY_ERROR, c->error);
  }
}

static void on_deadline(h2o_timer_t *timer) {
  clj_client_req_t *c = H2O_STRUCT_FROM_MEMBER(clj_client_req_t, deadline, timer);
  if (c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT && !c->req_done)
    stop_parent_upload(c, client_timed_out);
  else
    fail_call(c, client_timed_out);
}

/* Runs inside h2o_evloop_run, which then drains the pending list. */
static void on_write_timer(h2o_timer_t *timer) {
  clj_client_req_t *c =
      H2O_STRUCT_FROM_MEMBER(clj_client_req_t, write_timer, timer);
  if (c->client == NULL)
    return;
  h2o_iovec_t chunk = h2o_iovec_init(c->upload_buf->bytes, c->upload_buf->size);
  int ret = c->client->write_req(c->client, chunk, c->upload_end);
  h2o_buffer_consume(&c->upload_buf, chunk.len);
  if (ret != 0) {
    if (c->res_done && !c->had_body_error) {
      /* Early response already ended cleanly. Cancel the native client so its
         socket and timers are freed while after_closed stays readable. */
      cancel_client(c);
      c->req_done = 1;
      h2o_timer_unlink(&c->deadline);
      c->callbacks->on_proceed(c->id, CLJ_CLIENT_UPLOAD_ENDED);
    } else {
      fail_call(c, client_write_failed);
    }
  }
}

static int url_status(h2o_mem_pool_t *pool, const clj_client_params_t *params,
                      h2o_url_t *url) {
  if (params->url == NULL || params->url_len == 0)
    return CLJ_CLIENT_URL_INVALID;
  for (size_t i = 0; i < params->url_len; ++i) {
    unsigned char ch = (unsigned char)params->url[i];
    if (ch <= 0x20 || ch == 0x7f || ch == '#')
      return CLJ_CLIENT_URL_INVALID;
  }
  /* The parsed URL points into the string it parses */
  h2o_iovec_t copy = h2o_strdup(pool, params->url, params->url_len);
  if (h2o_url_parse(pool, copy.base, copy.len, url) != 0)
    return CLJ_CLIENT_URL_INVALID;
  if (url->scheme != &H2O_URL_SCHEME_HTTP &&
      url->scheme != &H2O_URL_SCHEME_HTTPS)
    return CLJ_CLIENT_SCHEME_UNSUPPORTED;
  /* h2o_socketpool_create_target asserts that a Unix socket host converts
     to a sockaddr_un */
  struct sockaddr_un sa;
  const char *err = h2o_url_host_to_sun(url->host, &sa);
  if (err != NULL && err != h2o_url_host_to_sun_err_is_not_unix_socket)
    return CLJ_CLIENT_UNIX_PATH_INVALID;
  return CLJ_CLIENT_OK;
}

static int params_valid(const clj_client_params_t *params) {
  if (params->method == NULL || params->method_len == 0 ||
      (params->host_header == NULL && params->host_header_len != 0) ||
      (params->host_header != NULL &&
       !clj_proxy_authority_valid(params->host_header,
                                  params->host_header_len)) ||
      (params->headers == NULL && params->headers_len != 0) ||
      (params->body == NULL && params->body_len != 0) ||
      params->body_kind < CLJ_CLIENT_REQ_BODY_NONE ||
      params->body_kind > CLJ_CLIENT_REQ_BODY_PARENT)
    return 0;
  for (size_t i = 0; i < params->headers_len; ++i) {
    const clj_header_t *h = &params->headers[i];
    if (h->name == NULL || h->name_len == 0 ||
        (h->value == NULL && h->value_len != 0))
      return 0;
  }
  return 1;
}

static void copy_request(clj_client_req_t *c,
                         const clj_client_params_t *params) {
  c->method = h2o_strdup(&c->pool, params->method, params->method_len);
  if (params->host_header != NULL && params->host_header_len != 0)
    c->host_header =
        h2o_strdup(&c->pool, params->host_header, params->host_header_len);
  for (size_t i = 0; i < params->headers_len; ++i) {
    const clj_header_t *h = &params->headers[i];
    h2o_iovec_t name = h2o_strdup(&c->pool, h->name, h->name_len);
    h2o_iovec_t value = h2o_strdup(&c->pool, h->value, h->value_len);
    h2o_add_header_by_str(&c->pool, &c->headers, name.base, name.len, 1, NULL,
                          value.base, value.len);
  }
  c->body = h2o_iovec_init(NULL, 0);
  uint64_t length;
  switch (c->body_kind) {
  case CLJ_CLIENT_REQ_BODY_BYTES:
    c->body = h2o_strdup(&c->pool, params->body, params->body_len);
    length = params->body_len;
    break;
  case CLJ_CLIENT_REQ_BODY_PARENT:
  case CLJ_CLIENT_REQ_BODY_STREAM:
    /* http1client frames a chunked body but writes no header for it, as
       lib/core/proxy.c shows */
    if (c->upload_left == UINT64_MAX) {
      h2o_add_header(&c->pool, &c->headers, H2O_TOKEN_TRANSFER_ENCODING, NULL,
                     H2O_STRLIT("chunked"));
      return;
    }
    length = c->upload_left;
    break;
  default:
    return;
  }
  char *len =
      h2o_mem_alloc_pool(&c->pool, char, sizeof(H2O_UINT64_LONGEST_STR));
  int n = sprintf(len, "%" PRIu64, length);
  h2o_add_header(&c->pool, &c->headers, H2O_TOKEN_CONTENT_LENGTH, NULL, len,
                 (size_t)n);
}

static void detach_parent(clj_client_req_t *c);

clj_client_req_t *clj_client_start(clj_req_ctx_t *parent,
                                   const clj_client_callbacks_t *callbacks,
                                   const clj_client_params_t *params,
                                   int32_t *status) {
  if (parent == NULL || parent->cleanup || parent->req == NULL) {
    *status = CLJ_CLIENT_REQUEST_ENDED;
    return NULL;
  }
  if (callbacks == NULL || params == NULL || !params_valid(params)) {
    *status = CLJ_CLIENT_ARGUMENT_INVALID;
    return NULL;
  }
  if (params->body_kind == CLJ_CLIENT_REQ_BODY_PARENT &&
      parent->body_state != CLJ_BODY_UNREAD) {
    *status = CLJ_CLIENT_UPLOAD_REFUSED;
    return NULL;
  }
  clj_client_req_t *c = h2o_mem_alloc(sizeof(*c));
  *c = (clj_client_req_t){.id = params->id,
                          .callbacks = callbacks,
                          .ctx = parent->req->conn->ctx,
                          .parent = parent,
                          .body_kind = params->body_kind,
                          .upload_left = params->stream_length,
                          .timeout_ms = params->timeout_ms};
  h2o_mem_init_pool(&c->pool);
  *status = url_status(&c->pool, params, &c->url);
  if (*status == CLJ_CLIENT_OK &&
      h2o_url_init(&c->origin, c->url.scheme, c->url.authority,
                   h2o_iovec_init(H2O_STRLIT("/"))) != 0)
    *status = CLJ_CLIENT_URL_INVALID;
  if (*status != CLJ_CLIENT_OK) {
    h2o_mem_clear_pool(&c->pool);
    free(c);
    return NULL;
  }
  c->global_rev = clj_proxy_global_pin(c->ctx);
  if (c->global_rev == NULL) {
    h2o_mem_clear_pool(&c->pool);
    free(c);
    *status = CLJ_CLIENT_ALLOC_FAILED;
    return NULL;
  }
  if (c->timeout_ms == UINT64_MAX)
    c->timeout_ms = clj_proxy_global_client_ctx(c->global_rev)->io_timeout;
  if (c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT) {
    h2o_req_t *req = parent->req;
    if (c->upload_left == UINT64_MAX)
      c->upload_left = req->proceed_req == NULL
                           ? req->entity.len
                           : (req->content_length == SIZE_MAX ? UINT64_MAX
                                                              : req->content_length);
    h2o_timer_unlink(&parent->decision_timer);
    parent->body_state = CLJ_BODY_CLIENT_STREAM;
    parent->upload_client = c;
  }
  copy_request(c, params);
  h2o_buffer_init(&c->after_closed, &h2o_socket_buffer_prototype);
  h2o_buffer_init(&c->upload_buf, &h2o_socket_buffer_prototype);
  h2o_timer_init(&c->deadline, on_deadline);
  h2o_timer_init(&c->write_timer, c->body_kind == CLJ_CLIENT_REQ_BODY_PARENT
                                      ? on_parent_upload_failure
                                      : on_write_timer);
  if (parent->clients.next == NULL)
    h2o_linklist_init_anchor(&parent->clients);
  h2o_linklist_insert(&parent->clients, &c->parent_link);
  h2o_httpclient_connect(&c->client, &c->pool, c,
                         clj_proxy_global_client_ctx(c->global_rev),
                         clj_proxy_global_connpool(c->global_rev), &c->origin,
                         NULL, on_connect);
  if (!c->head_done)
    rearm_deadline(c);
  return c;
}

void clj_client_read(clj_client_req_t *c) {
  if (c == NULL || !c->head_done || c->answered_end)
    return;
  c->read_pending = 1;
  rearm_deadline(c);
  answer_read(c, 0);
}

int32_t clj_client_write(clj_client_req_t *c, const char *bytes, size_t len,
                         int32_t is_end) {
  if (c == NULL || !c->write_credit || c->client == NULL)
    return CLJ_CLIENT_UPLOAD_REFUSED;
  c->write_credit = 0;
  /* A chunked body ends at its empty chunk, and a body of known length must
     end at its length, so no write may break either. */
  if ((bytes == NULL && len != 0) || (len == 0 && !is_end) ||
      (c->upload_left != UINT64_MAX &&
       (len > c->upload_left || (is_end && len != c->upload_left))))
    return CLJ_CLIENT_ARGUMENT_INVALID;
  if (len != 0 && !h2o_buffer_try_append(&c->upload_buf, bytes, len))
    return CLJ_CLIENT_WRITE_FAILED;
  if (c->upload_left != UINT64_MAX)
    c->upload_left -= len;
  c->upload_end = is_end != 0;
  c->end_sent = is_end != 0;
  h2o_timer_link(c->ctx->loop, 0, &c->write_timer);
  return CLJ_CLIENT_OK;
}

static void detach_parent(clj_client_req_t *c) {
  clj_client_detach_parent_upload(c);
  if (c->parent == NULL)
    return;
  h2o_linklist_unlink(&c->parent_link);
  c->parent = NULL;
  if (c->shortcut != NULL)
    c->shortcut->parent = NULL;
}

static int32_t start_shortcut(clj_req_ctx_t *parent, clj_client_req_t *c,
                              int32_t status, const clj_header_t *headers,
                              size_t headers_len, uint64_t content_length,
                              int32_t compress_hint, int32_t suppress_body) {
  if (c == NULL || suppress_body) {
    if (c != NULL)
      end_call(c, client_request_ended);
    if (!clj_h2o_start_native_response(parent, NULL, status, headers,
                                       headers_len, content_length,
                                       compress_hint))
      return 0;
    clj_h2o_sendvec(parent, NULL, 0,
                    suppress_body ? H2O_SEND_STATE_FINAL
                                  : H2O_SEND_STATE_ERROR);
    return 1;
  }
  clj_shortcut_generator_t *gen =
      h2o_mem_alloc_pool(&c->pool, clj_shortcut_generator_t, 1);
  *gen = (clj_shortcut_generator_t){
      .super = {.proceed = shortcut_proceed, .stop = shortcut_stop},
      .call = c,
      .parent = parent,
      .remaining = content_length};
  h2o_doublebuffer_init(&gen->sending, &h2o_socket_buffer_prototype);
  if (!clj_h2o_start_native_response(parent, &gen->super, status, headers,
                                     headers_len, content_length,
                                     compress_hint)) {
    end_call(c, client_request_ended);
    return 0;
  }
  c->shortcut = gen;
  if (shortcut_overruns(gen))
    end_call(c, client_body_too_long);
  else
    rearm_deadline(c);
  shortcut_send(gen);
  /* Sends the head at once when no body bytes are ready */
  if (gen->parent != NULL && !gen->sending.inflight) {
    h2o_doublebuffer_prepare_empty(&gen->sending);
    clj_h2o_sendvec(parent, NULL, 0, H2O_SEND_STATE_IN_PROGRESS);
  }
  return 1;
}

int32_t clj_client_shortcut(clj_req_ctx_t *parent, clj_client_req_t *c,
                            int32_t status, const clj_header_t *headers,
                            size_t headers_len, uint64_t content_length,
                            int32_t compress_hint, int32_t suppress_body) {
  if (parent == NULL)
    return 0;
  /* A call of another request is not the JVM's to give */
  if (c != NULL && (c->parent != parent || c->shortcut != NULL))
    c = NULL;
  bool batch = clj_h2o_cleanup_batch_begin();
  int32_t started = start_shortcut(parent, c, status, headers, headers_len,
                                   content_length, compress_hint,
                                   suppress_body);
  clj_h2o_cleanup_batch_end(batch);
  return started;
}

void clj_client_release(clj_client_req_t *c) {
  if (c == NULL)
    return;
  cancel_client(c);
  h2o_timer_unlink(&c->deadline);
  detach_parent(c);
  if (c->shortcut != NULL)
    h2o_doublebuffer_dispose(&c->shortcut->sending);
  h2o_buffer_dispose(&c->after_closed);
  h2o_buffer_dispose(&c->upload_buf);
  h2o_mem_clear_pool(&c->pool);
  clj_proxy_global_unpin(c->global_rev);
  c->global_rev = NULL;
  free(c);
}

void clj_client_cancel_all(clj_req_ctx_t *parent) {
  if (parent->clients.next == NULL)
    return;
  while (!h2o_linklist_is_empty(&parent->clients)) {
    clj_client_req_t *c = H2O_STRUCT_FROM_MEMBER(clj_client_req_t, parent_link,
                                                 parent->clients.next);
    detach_parent(c);
    end_call(c, client_request_ended);
  }
}
