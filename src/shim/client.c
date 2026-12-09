#include "client.h"
#include <string.h>
#include <sys/un.h>

/* The largest body answer. A reader asks again for the rest, so a body read
   copies at most this much into the JVM at a time. */
#define CLJ_CLIENT_CHUNK_MAX 65536

static const char client_timed_out[] = "client request timed out";
static const char client_request_ended[] = "the request of the client call ended";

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
  /* Scheme and authority with path "/". h2o_socketpool_connect keeps the
     first URL of an origin in the global socket pool, and lib/core/proxy.c
     puts the path of that URL in front of later forwarded paths. */
  h2o_url_t origin;
  h2o_url_t url;
  h2o_iovec_t method;
  h2o_headers_t headers;
  h2o_iovec_t body;
  /* The body bytes that the native client held when the response ended or
     failed */
  h2o_buffer_t *after_closed;
  const char *error;
  uint64_t timeout_ms;
  /* Covers the connection and the head together, then each pause of the
     body, also while H2O stops reading because the reader is slow. */
  h2o_timer_t deadline;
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

/* Forgets the native client. Call it only when H2O calls back for the client
   no more: H2O frees it after the current callback, or it was cancelled. */
static void detach_client(clj_client_req_t *c) {
  if (c->client != NULL)
    c->client->data = NULL;
  c->client = NULL;
}

static void cancel_client(clj_client_req_t *c) {
  h2o_httpclient_t *client = c->client;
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

static int on_body(h2o_httpclient_t *client, const char *errstr,
                   h2o_header_t *trailers, size_t num_trailers) {
  (void)trailers, (void)num_trailers;
  clj_client_req_t *c = client->data;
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

/* lib/common/http1client.c calls this after each request write, also after
   the last one, and with an error when a write fails after the response
   ended. The head that H2O wrote from `c->pool` stays in use until then, so
   the client stays attached until the request is done. */
static void on_proceed(h2o_httpclient_t *client, const char *errstr) {
  clj_client_req_t *c = client->data;
  if (errstr == NULL && !c->end_sent) {
    c->end_sent = 1;
    if (client->write_req(client, h2o_iovec_init(NULL, 0), 1) == 0)
      return;
  }
  c->req_done = 1;
  if (c->res_done || c->had_body_error) {
    detach_client(c);
    h2o_timer_unlink(&c->deadline);
  }
}

static h2o_httpclient_head_cb
on_connect(h2o_httpclient_t *client, const char *errstr, h2o_iovec_t *method,
           h2o_url_t *url, const h2o_header_t **headers, size_t *num_headers,
           h2o_iovec_t *body, h2o_httpclient_proceed_req_cb *proceed_req_cb,
           h2o_httpclient_properties_t *props, h2o_url_t *origin) {
  (void)props, (void)origin;
  clj_client_req_t *c = client->data;
  if (errstr != NULL) {
    /* H2O frees the client after this returns */
    detach_client(c);
    fail_head(c, errstr);
    return NULL;
  }
  *method = c->method;
  *url = c->url;
  *headers = c->headers.entries;
  *num_headers = c->headers.size;
  /* With a proceed callback the client copies the body and reports when the
     whole request is written. */
  *body = c->body;
  *proceed_req_cb = on_proceed;
  return on_head;
}

static void on_deadline(h2o_timer_t *timer) {
  clj_client_req_t *c =
      H2O_STRUCT_FROM_MEMBER(clj_client_req_t, deadline, timer);
  cancel_client(c);
  c->req_done = 1;
  if (!c->head_done) {
    fail_head(c, client_timed_out);
    return;
  }
  if (!c->res_done && !c->had_body_error) {
    c->had_body_error = 1;
    c->error = client_timed_out;
  }
  if (c->read_pending) {
    answer_read(c, 0);
  } else if (!c->answered_end) {
    /* Discard unread buffered bytes and notify the JVM so slots release
       immediately while a later read still throws the timeout error. */
    h2o_buffer_dispose(&c->after_closed);
    h2o_buffer_init(&c->after_closed, &h2o_socket_buffer_prototype);
    c->had_body_error = 1;
    c->error = client_timed_out;
    c->answered_end = 1;
    c->callbacks->on_body(c->id, NULL, 0, CLJ_CLIENT_BODY_ERROR, c->error);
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
      (params->headers == NULL && params->headers_len != 0) ||
      (params->body == NULL && params->body_len != 0))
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
  for (size_t i = 0; i < params->headers_len; ++i) {
    const clj_header_t *h = &params->headers[i];
    h2o_iovec_t name = h2o_strdup(&c->pool, h->name, h->name_len);
    h2o_iovec_t value = h2o_strdup(&c->pool, h->value, h->value_len);
    h2o_add_header_by_str(&c->pool, &c->headers, name.base, name.len, 1, NULL,
                          value.base, value.len);
  }
  c->body = h2o_iovec_init(NULL, 0);
  if (params->has_body) {
    c->body = h2o_strdup(&c->pool, params->body, params->body_len);
    char *len =
        h2o_mem_alloc_pool(&c->pool, char, sizeof(H2O_UINT64_LONGEST_STR));
    int n = sprintf(len, "%zu", params->body_len);
    h2o_add_header(&c->pool, &c->headers, H2O_TOKEN_CONTENT_LENGTH, NULL, len,
                   (size_t)n);
  }
}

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
  clj_client_req_t *c = h2o_mem_alloc(sizeof(*c));
  *c = (clj_client_req_t){.id = params->id,
                          .callbacks = callbacks,
                          .ctx = parent->req->conn->ctx,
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
  copy_request(c, params);
  h2o_buffer_init(&c->after_closed, &h2o_socket_buffer_prototype);
  h2o_timer_init(&c->deadline, on_deadline);
  if (parent->clients.next == NULL)
    h2o_linklist_init_anchor(&parent->clients);
  c->parent = parent;
  h2o_linklist_insert(&parent->clients, &c->parent_link);
  h2o_httpclient_connect(&c->client, &c->pool, c, &c->ctx->proxy.client_ctx,
                         &c->ctx->proxy.connpool, &c->origin, NULL,
                         on_connect);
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

static void detach_parent(clj_client_req_t *c) {
  if (c->parent == NULL)
    return;
  h2o_linklist_unlink(&c->parent_link);
  c->parent = NULL;
}

void clj_client_release(clj_client_req_t *c) {
  if (c == NULL)
    return;
  cancel_client(c);
  h2o_timer_unlink(&c->deadline);
  detach_parent(c);
  h2o_buffer_dispose(&c->after_closed);
  h2o_mem_clear_pool(&c->pool);
  free(c);
}

void clj_client_cancel_all(clj_req_ctx_t *parent) {
  if (parent->clients.next == NULL)
    return;
  while (!h2o_linklist_is_empty(&parent->clients)) {
    clj_client_req_t *c = H2O_STRUCT_FROM_MEMBER(clj_client_req_t, parent_link,
                                                 parent->clients.next);
    detach_parent(c);
    cancel_client(c);
    h2o_timer_unlink(&c->deadline);
    c->head_done = 1;
    c->req_done = 1;
    if (!c->res_done && !c->had_body_error) {
      c->had_body_error = 1;
      c->error = client_request_ended;
    }
  }
}
