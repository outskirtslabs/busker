/* Check client calls of client.c against small upstream servers on loopback:
   responses and their headers, body reads with backpressure, streamed request
   bodies, deadlines, errors, cancels, early responses, the shortcut that
   streams a response body to the client, heap use over many calls, and calls
   on several workers that share the global socket pool. */
#include "client.c"
#include "proxy.c"
#include "route_path.c"
#include "shim.c"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <signal.h>
#include <stdio.h>
#include <sys/socket.h>
#include <sys/wait.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <unistd.h>

#define CHECK(condition)                                                       \
  do {                                                                         \
    if (!(condition)) {                                                        \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);          \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

#include "test_heap.h"

#define WARMUP_ROUNDS 16
#define ROUNDS 200

/* ---- upstream servers ---- */

typedef enum {
  /* Reads each request with its body, then writes the response */
  UPSTREAM_RESPOND,
  /* Reads and never answers */
  UPSTREAM_SILENT,
  /* Answers before it reads, then reads nothing until `drain` */
  UPSTREAM_EARLY,
  /* Reads one request, writes the response and closes the connection */
  UPSTREAM_CLOSE,
  /* Like UPSTREAM_RESPOND, with a pause between the head and the body */
  UPSTREAM_PAUSE,
  /* Sends the head and the first 16 body bytes, then waits for `drain` */
  UPSTREAM_HOLD_BODY
} upstream_mode_t;

typedef struct {
  int listen_fd;
  uint16_t port;
  upstream_mode_t mode;
  const char *head;
  size_t body_len;
  atomic_int stop;
  atomic_int drain;
  atomic_int requests;
  atomic_int connections;
  pthread_t thread;
  pthread_mutex_t mutex;
  pthread_t conn_threads[64];
  int conn_threads_len;
  char last_request[4096];
  size_t last_body_len;
  int last_body_matches;
} upstream_t;

typedef struct {
  upstream_t *upstream;
  int fd;
} upstream_conn_t;

static char body_byte(size_t i) { return (char)('a' + i % 26); }

static int wait_readable(upstream_t *up, int fd) {
  while (!atomic_load(&up->stop)) {
    struct pollfd p = {.fd = fd, .events = POLLIN};
    int rc = poll(&p, 1, 20);
    if (rc > 0)
      return 1;
  }
  return 0;
}

static void write_all(int fd, const char *bytes, size_t len) {
  while (len > 0) {
    ssize_t n = send(fd, bytes, len, MSG_NOSIGNAL);
    if (n <= 0)
      return;
    bytes += n;
    len -= (size_t)n;
  }
}

static void write_response(upstream_t *up, int fd) {
  write_all(fd, up->head, strlen(up->head));
  if (up->mode == UPSTREAM_PAUSE)
    usleep(100000);
  char chunk[16384];
  size_t sent = 0;
  if (up->mode == UPSTREAM_HOLD_BODY && up->body_len > 16) {
    for (size_t i = 0; i < 16; ++i)
      chunk[i] = body_byte(i);
    write_all(fd, chunk, 16);
    sent = 16;
    while (!atomic_load(&up->stop) && !atomic_load(&up->drain))
      usleep(1000);
  }
  while (sent < up->body_len) {
    size_t n = up->body_len - sent < sizeof(chunk) ? up->body_len - sent
                                                   : sizeof(chunk);
    for (size_t i = 0; i < n; ++i)
      chunk[i] = body_byte(sent + i);
    write_all(fd, chunk, n);
    sent += n;
  }
}

static size_t request_content_length(const char *head) {
  const char *p = strcasestr(head, "\r\ncontent-length:");
  return p == NULL ? 0 : (size_t)strtoull(p + 17, NULL, 10);
}

typedef struct {
  upstream_t *up;
  int fd;
  char buf[16384];
  size_t pos;
  size_t len;
} conn_input_t;

static int next_byte(conn_input_t *in, char *out) {
  if (in->pos == in->len) {
    if (!wait_readable(in->up, in->fd))
      return 0;
    ssize_t n = recv(in->fd, in->buf, sizeof(in->buf), 0);
    if (n <= 0)
      return 0;
    in->pos = 0;
    in->len = (size_t)n;
  }
  *out = in->buf[in->pos++];
  return 1;
}

/* Reads a line without its CRLF into `line`. */
static int read_line(conn_input_t *in, char *line, size_t cap) {
  size_t len = 0;
  char ch;
  while (next_byte(in, &ch)) {
    if (ch == '\n') {
      line[len > 0 && line[len - 1] == '\r' ? len - 1 : len] = '\0';
      return 1;
    }
    if (len + 1 < cap)
      line[len++] = ch;
  }
  return 0;
}

/* Reads `len` body bytes. `*matches` stays set while every byte follows
   body_byte from `*offset`. */
static int read_body_bytes(conn_input_t *in, size_t len, size_t *offset,
                           int *matches) {
  for (size_t i = 0; i < len; ++i) {
    char ch;
    if (!next_byte(in, &ch))
      return 0;
    if (ch != body_byte(*offset))
      *matches = 0;
    ++*offset;
  }
  return 1;
}

/* Reads one request with its body, chunked or of a Content-Length. Returns 0
   when the peer closed before the request ended. */
static int read_request(conn_input_t *in) {
  upstream_t *up = in->up;
  char head[4096];
  size_t len = 0;
  while (len < 4 || memcmp(head + len - 4, "\r\n\r\n", 4) != 0) {
    if (len + 1 >= sizeof(head) || !next_byte(in, &head[len]))
      return 0;
    ++len;
  }
  head[len] = '\0';
  size_t body_len = 0;
  int matches = 1;
  if (strcasestr(head, "\r\ntransfer-encoding: chunked\r\n") != NULL) {
    char line[64];
    for (;;) {
      if (!read_line(in, line, sizeof(line)))
        return 0;
      size_t n = (size_t)strtoull(line, NULL, 16);
      if (n == 0)
        break;
      if (!read_body_bytes(in, n, &body_len, &matches) ||
          !read_line(in, line, sizeof(line)))
        return 0;
    }
    /* The empty line after the last chunk */
    if (!read_line(in, line, sizeof(line)))
      return 0;
  } else if (!read_body_bytes(in, request_content_length(head), &body_len,
                              &matches)) {
    return 0;
  }
  pthread_mutex_lock(&up->mutex);
  memcpy(up->last_request, head, len + 1);
  up->last_body_len = body_len;
  up->last_body_matches = matches;
  pthread_mutex_unlock(&up->mutex);
  atomic_fetch_add(&up->requests, 1);
  return 1;
}

static void *serve_connection(void *arg) {
  upstream_conn_t *conn = arg;
  upstream_t *up = conn->upstream;
  if (up->mode == UPSTREAM_EARLY) {
    char buf[8192];
    write_response(up, conn->fd);
    while (!atomic_load(&up->stop) && !atomic_load(&up->drain))
      usleep(1000);
    while (wait_readable(up, conn->fd) && recv(conn->fd, buf, sizeof(buf), 0) > 0)
      ;
  } else {
    conn_input_t in = {.up = up, .fd = conn->fd};
    while (read_request(&in)) {
      if (up->mode != UPSTREAM_SILENT)
        write_response(up, conn->fd);
      if (up->mode == UPSTREAM_CLOSE)
        break;
    }
  }
  close(conn->fd);
  free(conn);
  return NULL;
}

static void *accept_loop(void *arg) {
  upstream_t *up = arg;
  while (wait_readable(up, up->listen_fd)) {
    int fd = accept(up->listen_fd, NULL, NULL);
    if (fd < 0)
      continue;
    atomic_fetch_add(&up->connections, 1);
    upstream_conn_t *conn = malloc(sizeof(*conn));
    CHECK(conn != NULL);
    *conn = (upstream_conn_t){.upstream = up, .fd = fd};
    pthread_mutex_lock(&up->mutex);
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, serve_connection, conn) == 0);
    /* Only the upstream processes of the heap check take more connections,
       and they end with a kill */
    if (up->conn_threads_len < 64)
      up->conn_threads[up->conn_threads_len++] = thread;
    else
      CHECK(pthread_detach(thread) == 0);
    pthread_mutex_unlock(&up->mutex);
  }
  return NULL;
}

static int listen_loopback(uint16_t *port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  struct sockaddr_in addr = {.sin_family = AF_INET,
                             .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
  CHECK(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
  CHECK(listen(fd, 128) == 0);
  socklen_t len = sizeof(addr);
  CHECK(getsockname(fd, (struct sockaddr *)&addr, &len) == 0);
  *port = ntohs(addr.sin_port);
  return fd;
}

static void start_upstream(upstream_t *up, upstream_mode_t mode,
                           const char *head, size_t body_len) {
  *up = (upstream_t){.mode = mode, .head = head, .body_len = body_len};
  pthread_mutex_init(&up->mutex, NULL);
  up->listen_fd = listen_loopback(&up->port);
  CHECK(pthread_create(&up->thread, NULL, accept_loop, up) == 0);
}

/* Serves from a child process, so that the heap check sees only the heap of
   the client calls. */
static pid_t start_upstream_process(upstream_t *up, upstream_mode_t mode,
                                    const char *head, size_t body_len) {
  *up = (upstream_t){.mode = mode, .head = head, .body_len = body_len};
  pthread_mutex_init(&up->mutex, NULL);
  up->listen_fd = listen_loopback(&up->port);
  pid_t pid = fork();
  CHECK(pid >= 0);
  if (pid == 0) {
#ifdef __linux__
    /* Ends with the test, also when a check fails */
    prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif
    accept_loop(up);
    _exit(0);
  }
  return pid;
}

static void stop_upstream_process(upstream_t *up, pid_t pid) {
  CHECK(kill(pid, SIGKILL) == 0);
  CHECK(waitpid(pid, NULL, 0) == pid);
  close(up->listen_fd);
  pthread_mutex_destroy(&up->mutex);
}

static void stop_upstream(upstream_t *up) {
  atomic_store(&up->stop, 1);
  CHECK(pthread_join(up->thread, NULL) == 0);
  close(up->listen_fd);
  for (int i = 0; i < up->conn_threads_len; ++i)
    CHECK(pthread_join(up->conn_threads[i], NULL) == 0);
  pthread_mutex_destroy(&up->mutex);
}

/* ---- the worker ---- */

static const clj_proxy_timeouts_t timeouts = {.connect_timeout = 5000,
                                              .first_byte_timeout = 5000,
                                              .io_timeout = 5000,
                                              .keepalive_timeout = 2000,
                                              .max_buffer_size = 65536};

typedef struct {
  h2o_globalconf_t conf;
  h2o_context_t ctx;
  h2o_loop_t *loop;
  h2o_conn_t conn;
  h2o_req_t req;
  clj_req_ctx_t parent;
} worker_t;

static void init_conf(h2o_globalconf_t *conf) {
  h2o_config_init(conf);
  h2o_config_register_host(conf, h2o_iovec_init(H2O_STRLIT("default")), 65535);
  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(0, NULL);
  CHECK(ssl_ctx != NULL);
  clj_proxy_configure_global(conf, &timeouts, ssl_ctx);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
}

static void init_parent(worker_t *w) {
  w->conn = (h2o_conn_t){.ctx = &w->ctx};
  w->req = (h2o_req_t){.conn = &w->conn};
  w->parent = (clj_req_ctx_t){.req = &w->req};
}

static void start_worker(worker_t *w) {
  init_conf(&w->conf);
  w->loop = h2o_evloop_create();
  h2o_context_init(&w->ctx, w->loop, &w->conf);
  init_parent(w);
}

static void stop_worker(worker_t *w) {
  /* A socket that a cancel closed waits for the next turn, and
     h2o_evloop_destroy would close it again */
  h2o_evloop_run(w->loop, 0);
  CHECK(clj_proxy_context_dispose(&w->ctx) == 0);
  h2o_evloop_destroy(w->loop);
  h2o_config_dispose(&w->conf);
}

/* ---- calls and their events ---- */

#define MAX_HEADERS 16

typedef struct {
  int heads;
  int errors;
  int ends;
  int body_errors;
  int answers;
  int status;
  uint64_t content_length;
  size_t headers_len;
  char header_names[MAX_HEADERS][32];
  char header_values[MAX_HEADERS][32];
  const char *error;
  size_t body_bytes;
  size_t largest_chunk;
  int body_matches;
  int credits;
  int upload_ended;
} events_t;

#define MAX_CALLS 64
static events_t events[MAX_CALLS];

static void record_head(uint64_t id, int32_t status, int32_t version,
                        const clj_header_t *headers, size_t headers_len,
                        uint64_t content_length) {
  (void)version;
  events_t *e = &events[id];
  ++e->heads;
  e->status = status;
  e->content_length = content_length;
  e->headers_len = headers_len;
  e->body_matches = 1;
  for (size_t i = 0; i < headers_len && i < MAX_HEADERS; ++i) {
    snprintf(e->header_names[i], 32, "%.*s", (int)headers[i].name_len,
             headers[i].name);
    snprintf(e->header_values[i], 32, "%.*s", (int)headers[i].value_len,
             headers[i].value);
  }
}

static void record_body(uint64_t id, const char *bytes, size_t len,
                        int32_t state, const char *error) {
  events_t *e = &events[id];
  ++e->answers;
  switch (state) {
  case CLJ_CLIENT_BODY_DATA:
    CHECK(len > 0);
    for (size_t i = 0; i < len; ++i)
      if (bytes[i] != body_byte(e->body_bytes + i))
        e->body_matches = 0;
    e->body_bytes += len;
    if (len > e->largest_chunk)
      e->largest_chunk = len;
    break;
  case CLJ_CLIENT_BODY_EOF:
    ++e->ends;
    break;
  default:
    ++e->body_errors;
    e->error = error;
  }
}

static void record_error(uint64_t id, const char *error) {
  ++events[id].errors;
  events[id].error = error;
}

static void record_proceed(uint64_t id, int32_t state) {
  if (state == CLJ_CLIENT_UPLOAD_READY)
    ++events[id].credits;
  else
    ++events[id].upload_ended;
}

static const clj_client_callbacks_t callbacks = {.on_head = record_head,
                                                 .on_body = record_body,
                                                 .on_error = record_error,
                                                 .on_proceed = record_proceed};

static uint64_t next_id;

static uint64_t fresh_id(void) {
  uint64_t id = next_id++ % MAX_CALLS;
  events[id] = (events_t){0};
  return id;
}

typedef struct {
  const char *method;
  const char *host_header;
  const char *body;
  size_t body_len;
  clj_client_req_body_t body_kind;
  uint64_t stream_length;
  uint64_t timeout_ms;
  const clj_header_t *headers;
  size_t headers_len;
} call_opts_t;

static char *scratch_copy(const char *s, size_t len) {
  char *copy = malloc(len + 1);
  CHECK(copy != NULL);
  memcpy(copy, s, len);
  copy[len] = '\0';
  return copy;
}

static void scratch_free(char *s, size_t len) {
  memset(s, 'X', len);
  free(s);
}

/* Passes the request in scratch memory that it overwrites after the start,
   because the shim must copy every string. */
static clj_client_req_t *start_call(worker_t *w, uint64_t id, const char *url,
                                    call_opts_t opts) {
  const char *method = opts.method != NULL ? opts.method : "GET";
  size_t url_len = strlen(url), method_len = strlen(method);
  size_t host_len = opts.host_header != NULL ? strlen(opts.host_header) : 0;
  char *url_copy = scratch_copy(url, url_len);
  char *host_copy =
      opts.host_header != NULL ? scratch_copy(opts.host_header, host_len) : NULL;
  char *method_copy = scratch_copy(method, method_len);
  char *body_copy =
      opts.body != NULL ? scratch_copy(opts.body, opts.body_len) : NULL;
  clj_header_t headers[MAX_HEADERS];
  CHECK(opts.headers_len <= MAX_HEADERS);
  for (size_t i = 0; i < opts.headers_len; ++i)
    headers[i] = (clj_header_t){
        .name = scratch_copy(opts.headers[i].name, opts.headers[i].name_len),
        .name_len = opts.headers[i].name_len,
        .value = scratch_copy(opts.headers[i].value, opts.headers[i].value_len),
        .value_len = opts.headers[i].value_len};
  clj_client_params_t params = {.id = id,
                                .timeout_ms = opts.timeout_ms,
                                .url = url_copy,
                                .url_len = url_len,
                                .host_header = host_copy,
                                .host_header_len = host_len,
                                .method = method_copy,
                                .method_len = method_len,
                                .headers = headers,
                                .headers_len = opts.headers_len,
                                .body = body_copy,
                                .body_len = opts.body_len,
                                .stream_length = opts.stream_length,
                                .body_kind = opts.body_kind};
  int32_t status = -1;
  clj_client_req_t *c = clj_client_start(&w->parent, &callbacks, &params,
                                         &status);
  CHECK(status == CLJ_CLIENT_OK);
  CHECK(c != NULL);
  scratch_free(url_copy, url_len);
  if (host_copy != NULL)
    scratch_free(host_copy, host_len);
  scratch_free(method_copy, method_len);
  if (body_copy != NULL)
    scratch_free(body_copy, opts.body_len);
  for (size_t i = 0; i < opts.headers_len; ++i) {
    scratch_free((char *)headers[i].name, headers[i].name_len);
    scratch_free((char *)headers[i].value, headers[i].value_len);
  }
  return c;
}

static void run_until(worker_t *w, const int *flag) {
  for (int i = 0; *flag == 0; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 10);
  }
}

static void run_for(worker_t *w, int millis) {
  uint64_t until = h2o_now(w->loop) + (uint64_t)millis;
  while (h2o_now(w->loop) < until)
    h2o_evloop_run(w->loop, 5);
}

/* Reads the whole body, until the end or an error answers. */
static void read_body(worker_t *w, clj_client_req_t *c, uint64_t id) {
  events_t *e = &events[id];
  while (e->ends == 0 && e->body_errors == 0) {
    int answers = e->answers;
    clj_client_read(c);
    for (int i = 0; e->answers == answers; ++i) {
      CHECK(i < 1000);
      h2o_evloop_run(w->loop, 10);
    }
  }
}

static char *url_of(const upstream_t *up, const char *path) {
  static char url[128];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u%s", (unsigned)up->port, path);
  return url;
}

static int has_header(const events_t *e, const char *name, const char *value) {
  for (size_t i = 0; i < e->headers_len; ++i)
    if (strcmp(e->header_names[i], name) == 0 &&
        (value == NULL || strcmp(e->header_values[i], value) == 0))
      return 1;
  return 0;
}

static int count_header(const events_t *e, const char *name) {
  int n = 0;
  for (size_t i = 0; i < e->headers_len; ++i)
    n += strcmp(e->header_names[i], name) == 0;
  return n;
}

/* ---- checks ---- */

static void check_url_statuses(worker_t *w) {
  char long_unix[sizeof(((struct sockaddr_un *)0)->sun_path) + 32];
  snprintf(long_unix, sizeof(long_unix), "http://[unix:/%0*d]/",
           (int)sizeof(((struct sockaddr_un *)0)->sun_path), 0);
  struct {
    const char *url;
    int32_t status;
  } cases[] = {{"ftp://example.com/", CLJ_CLIENT_URL_INVALID},
               {"masque://example.com/", CLJ_CLIENT_SCHEME_UNSUPPORTED},
               {"example.com/a", CLJ_CLIENT_URL_INVALID},
               {"http://example.com/a b", CLJ_CLIENT_URL_INVALID},
               {"http://example.com/a#b", CLJ_CLIENT_URL_INVALID},
               {"", CLJ_CLIENT_URL_INVALID},
               {long_unix, CLJ_CLIENT_UNIX_PATH_INVALID}};
  for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
    clj_client_params_t params = {.url = cases[i].url,
                                  .url_len = strlen(cases[i].url),
                                  .method = "GET",
                                  .method_len = 3};
    int32_t status = -1;
    CHECK(clj_client_start(&w->parent, &callbacks, &params, &status) == NULL);
    CHECK(status == cases[i].status);
  }
  clj_client_params_t params = {.url = "http://127.0.0.1:1/",
                                .url_len = 19,
                                .method = "",
                                .method_len = 0};
  int32_t status = -1;
  CHECK(clj_client_start(&w->parent, &callbacks, &params, &status) == NULL);
  CHECK(status == CLJ_CLIENT_ARGUMENT_INVALID);
  clj_req_ctx_t ended = {.req = &w->req, .cleanup = 1};
  params.method = "GET";
  params.method_len = 3;
  CHECK(clj_client_start(&ended, &callbacks, &params, &status) == NULL);
  CHECK(status == CLJ_CLIENT_REQUEST_ENDED);
}

static const char ok_head[] =
    "HTTP/1.1 200 OK\r\n"
    "set-cookie: a=1\r\n"
    "set-cookie: b=2\r\n"
    "connection: x-drop, keep-alive\r\n"
    "keep-alive: timeout=5\r\n"
    "x-drop: gone\r\n"
    "x-keep: yes\r\n"
    "content-length: 300000\r\n"
    "\r\n";

/* A GET and a POST with a body: the request reaches the upstream with the
   full path, a Host of the authority and the body's Content-Length. The
   response keeps repeated headers and drops hop-by-hop headers. Reads come
   in chunks of at most 64 KiB while H2O pauses at 64 KiB of buffered body. */
static void check_round_trip(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND, ok_head, 300000);
  static const clj_header_t headers[] = {
      {.name = "x-test", .name_len = 6, .value = "1", .value_len = 1}};
  for (int post = 0; post < 2; ++post) {
    uint64_t id = fresh_id();
    clj_client_req_t *c = start_call(
        w, id, url_of(&up, "/items?q=1"),
        (call_opts_t){.method = post ? "POST" : "GET",
                      .body = post ? "hello" : NULL,
                      .body_len = post ? 5 : 0,
                      .body_kind = post ? CLJ_CLIENT_REQ_BODY_BYTES
                                        : CLJ_CLIENT_REQ_BODY_NONE,
                      .headers = headers,
                      .headers_len = 1});
    run_until(w, &events[id].heads);
    events_t *e = &events[id];
    CHECK(e->errors == 0);
    CHECK(e->status == 200);
    CHECK(e->content_length == 300000);
    CHECK(count_header(e, "set-cookie") == 2);
    CHECK(has_header(e, "set-cookie", "a=1"));
    CHECK(has_header(e, "set-cookie", "b=2"));
    CHECK(has_header(e, "x-keep", "yes"));
    CHECK(!has_header(e, "x-drop", NULL));
    CHECK(!has_header(e, "keep-alive", NULL));
    CHECK(!has_header(e, "connection", NULL));
    CHECK(!has_header(e, "content-length", NULL));
    /* No read yet: H2O stops reading at max_buffer_size */
    run_for(w, 50);
    CHECK(e->answers == 0);
    read_body(w, c, id);
    CHECK(e->ends == 1);
    CHECK(e->body_errors == 0);
    CHECK(e->body_bytes == 300000);
    CHECK(e->body_matches);
    CHECK(e->largest_chunk <= CLJ_CLIENT_CHUNK_MAX);
    CHECK(c->client == NULL);
    clj_client_release(c);
    pthread_mutex_lock(&up.mutex);
    CHECK(strncmp(up.last_request, post ? "POST /items?q=1 HTTP/1.1\r\n"
                                        : "GET /items?q=1 HTTP/1.1\r\n",
                  post ? 25 : 24) == 0);
    char host[64];
    snprintf(host, sizeof(host), "host: 127.0.0.1:%u\r\n", (unsigned)up.port);
    CHECK(strstr(up.last_request, host) != NULL);
    CHECK(strstr(up.last_request, "x-test: 1\r\n") != NULL);
    CHECK(up.last_body_len == (post ? 5u : 0u));
    pthread_mutex_unlock(&up.mutex);
  }
  CHECK(h2o_linklist_is_empty(&w->parent.clients));
  /* The calls reused one pooled connection */
  CHECK(atomic_load(&up.connections) == 1);
  stop_upstream(&up);
}

/* The global socket pool keeps the first URL of an origin. A call keeps its
   path off that URL. */
static void check_origin_only_target(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND,
                 "HTTP/1.1 204 No Content\r\n\r\n", 0);
  uint64_t id = fresh_id();
  clj_client_req_t *c =
      start_call(w, id, url_of(&up, "/deep/path?x=1"), (call_opts_t){0});
  run_until(w, &events[id].heads);
  CHECK(events[id].status == 204);
  read_body(w, c, id);
  CHECK(events[id].ends == 1);
  clj_client_release(c);
  clj_global_proxy_slot_t *slot = find_global_proxy_slot(&w->ctx);
  CHECK(slot != NULL && slot->current != NULL);
  h2o_socketpool_t *pool = &slot->current->pool;
  int seen = 0;
  for (size_t i = 0; i < pool->targets.size; ++i) {
    h2o_socketpool_target_t *target = pool->targets.entries[i];
    if (h2o_url_get_port(&target->url) == up.port) {
      CHECK(h2o_memis(target->url.path.base, target->url.path.len,
                      H2O_STRLIT("/")));
      seen = 1;
    }
  }
  CHECK(seen);
  stop_upstream(&up);
}

static void check_connect_failure(worker_t *w) {
  uint16_t port;
  close(listen_loopback(&port));
  char url[64];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u/", (unsigned)port);
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(w, id, url, (call_opts_t){0});
  run_until(w, &events[id].errors);
  CHECK(events[id].errors == 1);
  CHECK(events[id].heads == 0);
  CHECK(c->client == NULL);
  run_for(w, 20);
  CHECK(events[id].errors == 1);
  clj_client_release(c);
}

static void check_unexpected_101(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND,
                 "HTTP/1.1 101 Switching Protocols\r\n"
                 "upgrade: websocket\r\nconnection: upgrade\r\n\r\n",
                 0);
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(w, id, url_of(&up, "/"), (call_opts_t){0});
  run_until(w, &events[id].errors);
  CHECK(events[id].heads == 0);
  CHECK(events[id].error == h2o_httpclient_error_unexpected_101);
  clj_client_release(c);
  stop_upstream(&up);
}

/* A call whose upstream does not answer fails at its deadline. Another call
   on the same worker with no deadline answers. */
static void check_deadlines(worker_t *w) {
  upstream_t silent, ok;
  start_upstream(&silent, UPSTREAM_SILENT, NULL, 0);
  start_upstream(&ok, UPSTREAM_RESPOND, ok_head, 300000);
  uint64_t slow = fresh_id();
  clj_client_req_t *s = start_call(w, slow, url_of(&silent, "/"),
                                   (call_opts_t){.timeout_ms = 100});
  uint64_t fast = fresh_id();
  clj_client_req_t *f = start_call(w, fast, url_of(&ok, "/"), (call_opts_t){0});
  run_until(w, &events[slow].errors);
  CHECK(events[slow].error == client_timed_out);
  run_until(w, &events[fast].heads);
  read_body(w, f, fast);
  CHECK(events[fast].body_bytes == 300000);
  clj_client_release(s);
  clj_client_release(f);

  /* A reader that pauses longer than the deadline gets an error at its next
     read, and the connection closes at the deadline. The body is larger
     than what the socket buffers and one read can take, so the response
     cannot end while the reader pauses. */
  upstream_t large;
  start_upstream(&large, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 67108864\r\n\r\n",
                 67108864);
  uint64_t paused = fresh_id();
  clj_client_req_t *p = start_call(w, paused, url_of(&large, "/"),
                                   (call_opts_t){.timeout_ms = 100});
  run_until(w, &events[paused].heads);
  run_for(w, 300);
  CHECK(p->client == NULL);
  CHECK(events[paused].body_errors == 1);
  CHECK(events[paused].error == client_timed_out);
  clj_client_release(p);

  /* Finishing a request upload before the response head must not extend
     the connect-plus-head deadline with a second budget. */
  uint64_t upload_slow = fresh_id();
  const char upload_body[] = "hello";
  clj_client_req_t *u = start_call(
      w, upload_slow, url_of(&silent, "/"),
      (call_opts_t){.method = "POST",
                    .body = upload_body,
                    .body_len = sizeof(upload_body) - 1,
                    .body_kind = CLJ_CLIENT_REQ_BODY_BYTES,
                    .timeout_ms = 200});
  uint64_t initial_expire = u->deadline.expire_at;
  CHECK(h2o_timer_is_linked(&u->deadline));
  for (int i = 0; !u->req_done; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 5);
  }
  CHECK(!u->head_done);
  CHECK(h2o_timer_is_linked(&u->deadline));
  CHECK(u->deadline.expire_at == initial_expire);
  run_until(w, &events[upload_slow].errors);
  CHECK(events[upload_slow].heads == 0);
  CHECK(events[upload_slow].error == client_timed_out);
  clj_client_release(u);

  /* A post-head transport error with no buffered body bytes notifies the JVM
     even when no reader is parked. */
  upstream_t truncated;
  start_upstream(&truncated, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n", 0);
  uint64_t trunc_id = fresh_id();
  clj_client_req_t *tr =
      start_call(w, trunc_id, url_of(&truncated, "/"), (call_opts_t){0});
  run_until(w, &events[trunc_id].body_errors);
  CHECK(events[trunc_id].heads == 1);
  CHECK(events[trunc_id].body_errors == 1);
  CHECK(tr->client == NULL);
  clj_client_release(tr);
  stop_upstream(&truncated);
  stop_upstream(&silent);
  stop_upstream(&ok);
  stop_upstream(&large);
}

/* Release before the end, and request cleanup while calls run, cancel the
   native calls without callbacks. */
static void check_cancels(worker_t *w) {
  upstream_t silent, ok;
  start_upstream(&silent, UPSTREAM_SILENT, NULL, 0);
  start_upstream(&ok, UPSTREAM_RESPOND, ok_head, 300000);

  uint64_t mid = fresh_id();
  clj_client_req_t *c = start_call(w, mid, url_of(&ok, "/"), (call_opts_t){0});
  run_until(w, &events[mid].heads);
  clj_client_read(c);
  run_until(w, &events[mid].answers);
  clj_client_release(c);

  uint64_t waiting = fresh_id(), reading = fresh_id();
  clj_client_req_t *a =
      start_call(w, waiting, url_of(&silent, "/"), (call_opts_t){0});
  clj_client_req_t *b =
      start_call(w, reading, url_of(&ok, "/"), (call_opts_t){0});
  run_until(w, &events[reading].heads);
  clj_client_cancel_all(&w->parent);
  CHECK(h2o_linklist_is_empty(&w->parent.clients));
  CHECK(a->client == NULL && b->client == NULL);
  run_for(w, 50);
  CHECK(events[waiting].heads == 0 && events[waiting].errors == 0);
  CHECK(events[reading].answers == 0);
  clj_client_release(a);
  clj_client_release(b);
  stop_upstream(&silent);
  stop_upstream(&ok);
}

/* The upstream answers before it reads a large upload. The response ends
   while the request is still written, so the native client stays attached
   until the write ends. */
static void check_early_response(worker_t *w) {
  size_t upload_len = 16 * 1024 * 1024;
  char *upload = malloc(upload_len);
  CHECK(upload != NULL);
  memset(upload, 'u', upload_len);
  static const char early_head[] =
      "HTTP/1.1 413 Content Too Large\r\ncontent-length: 2\r\n\r\nno";
  for (int drain = 0; drain < 2; ++drain) {
    upstream_t up;
    start_upstream(&up, UPSTREAM_EARLY, early_head, 0);
    uint64_t id = fresh_id();
    clj_client_req_t *c = start_call(
        w, id, url_of(&up, "/upload"),
        (call_opts_t){.method = "PUT", .body = upload, .body_len = upload_len,
                      .body_kind = CLJ_CLIENT_REQ_BODY_BYTES});
    run_until(w, &events[id].heads);
    CHECK(events[id].status == 413);
    run_for(w, 20);
    CHECK(c->res_done && !c->req_done && c->client != NULL);
    clj_client_read(c);
    run_until(w, &events[id].answers);
    CHECK(events[id].body_bytes == 2);
    clj_client_read(c);
    run_until(w, &events[id].ends);
    if (drain) {
      atomic_store(&up.drain, 1);
      for (int i = 0; c->client != NULL; ++i) {
        CHECK(i < 1000);
        h2o_evloop_run(w->loop, 10);
      }
      CHECK(c->req_done);
    }
    clj_client_release(c);
    stop_upstream(&up);
  }
  free(upload);
}

/* ---- streamed request bodies ---- */

static call_opts_t stream_opts(uint64_t length, uint64_t timeout_ms) {
  return (call_opts_t){.method = "PUT",
                       .body_kind = CLJ_CLIENT_REQ_BODY_STREAM,
                       .stream_length = length,
                       .timeout_ms = timeout_ms};
}

/* Runs the loop until the call has more than `used` write credits. */
static void wait_credit(worker_t *w, uint64_t id, int used) {
  for (int i = 0; events[id].credits <= used; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 10);
  }
}

/* Writes pattern bytes from `*sent` up to `total` in chunks of at most
   `chunk_max`, one write per credit. Ends the body with the last chunk when
   `end_with_data` is set, else with an empty write. Returns the credits
   used. */
static int upload_pattern(worker_t *w, clj_client_req_t *c, uint64_t id,
                          int used, size_t *sent, size_t total,
                          size_t chunk_max, int end_with_data) {
  char *chunk = malloc(chunk_max);
  CHECK(chunk != NULL);
  while (*sent < total) {
    size_t n = total - *sent < chunk_max ? total - *sent : chunk_max;
    for (size_t i = 0; i < n; ++i)
      chunk[i] = body_byte(*sent + i);
    wait_credit(w, id, used++);
    int last = end_with_data && *sent + n == total;
    CHECK(clj_client_write(c, chunk, n, last) == CLJ_CLIENT_OK);
    *sent += n;
  }
  if (!end_with_data || total == 0) {
    wait_credit(w, id, used++);
    CHECK(clj_client_write(c, NULL, 0, 1) == CLJ_CLIENT_OK);
  }
  free(chunk);
  return used;
}

static void wait_detached(worker_t *w, clj_client_req_t *c) {
  for (int i = 0; c->client != NULL; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 10);
  }
}

/* A chunked body and a body of known length reach the upstream whole, one
   write per credit, with their framing headers. A write without a credit, or
   one that breaks the framing, writes nothing. */
static void check_stream_uploads(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND, "HTTP/1.1 204 No Content\r\n\r\n", 0);
  size_t total = 1024 * 1024 + 7;
  for (int known = 0; known < 2; ++known) {
    uint64_t id = fresh_id();
    clj_client_req_t *c = start_call(
        w, id, url_of(&up, "/upload"),
        stream_opts(known ? total : UINT64_MAX, 0));
    CHECK(clj_client_write(c, "x", 1, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
    size_t sent = 0;
    int used = upload_pattern(w, c, id, 0, &sent, total, CLJ_CLIENT_CHUNK_MAX,
                              known);
    CHECK(used == (known ? 17 : 18));
    run_until(w, &events[id].heads);
    CHECK(events[id].status == 204);
    read_body(w, c, id);
    CHECK(events[id].ends == 1);
    wait_detached(w, c);
    CHECK(c->req_done);
    CHECK(events[id].credits == used);
    CHECK(events[id].upload_ended == 0);
    clj_client_release(c);
    pthread_mutex_lock(&up.mutex);
    char length[64];
    snprintf(length, sizeof(length), "content-length: %zu\r\n", total);
    CHECK((strstr(up.last_request, length) != NULL) == known);
    CHECK((strstr(up.last_request, "transfer-encoding: chunked\r\n") !=
           NULL) == !known);
    CHECK(up.last_body_len == total);
    CHECK(up.last_body_matches);
    pthread_mutex_unlock(&up.mutex);
  }
  /* An empty body of known length ends with one empty write */
  uint64_t empty = fresh_id();
  clj_client_req_t *e =
      start_call(w, empty, url_of(&up, "/empty"), stream_opts(0, 0));
  size_t sent = 0;
  CHECK(upload_pattern(w, e, empty, 0, &sent, 0, 1, 1) == 1);
  run_until(w, &events[empty].heads);
  clj_client_release(e);

  int requests = atomic_load(&up.requests);
  struct {
    uint64_t length;
    const char *bytes;
    size_t len;
    int is_end;
  } broken[] = {{10, "abcdefghijk", 11, 0},
                {10, "abc", 3, 1},
                {UINT64_MAX, NULL, 0, 0},
                {UINT64_MAX, NULL, 3, 0}};
  for (size_t i = 0; i < sizeof(broken) / sizeof(broken[0]); ++i) {
    uint64_t id = fresh_id();
    clj_client_req_t *c = start_call(w, id, url_of(&up, "/broken"),
                                     stream_opts(broken[i].length, 0));
    wait_credit(w, id, 0);
    CHECK(clj_client_write(c, broken[i].bytes, broken[i].len,
                           broken[i].is_end) == CLJ_CLIENT_ARGUMENT_INVALID);
    CHECK(clj_client_write(c, "a", 1, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
    clj_client_release(c);
  }
  run_for(w, 50);
  CHECK(atomic_load(&up.requests) == requests);
  stop_upstream(&up);
}

static int refuse_write(h2o_httpclient_t *client, h2o_iovec_t chunk,
                        int is_end_stream) {
  (void)client, (void)chunk, (void)is_end_stream;
  return -1;
}

/* http1client returns -1 when it cannot buffer a chunk. The write takes
   the credit, and the loop's next turn fails the call and cancels it. */
static void check_write_failure(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_SILENT, NULL, 0);
  uint64_t id = fresh_id();
  clj_client_req_t *c =
      start_call(w, id, url_of(&up, "/"), stream_opts(UINT64_MAX, 0));
  wait_credit(w, id, 0);
  c->client->write_req = refuse_write;
  CHECK(clj_client_write(c, "abc", 3, 0) == CLJ_CLIENT_OK);
  CHECK(clj_client_write(c, "abc", 3, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
  run_until(w, &events[id].errors);
  CHECK(events[id].error == client_write_failed);
  CHECK(events[id].heads == 0 && events[id].upload_ended == 0);
  CHECK(c->client == NULL);
  clj_client_release(c);
  stop_upstream(&up);

  /* A write_req failure after a clean early response cancels the native
     client, stops the upload, and leaves the saved response body readable. */
  static const char early_head[] =
      "HTTP/1.1 413 Content Too Large\r\ncontent-length: 2\r\n\r\nno";
  upstream_t early;
  start_upstream(&early, UPSTREAM_EARLY, early_head, 0);
  uint64_t early_id = fresh_id();
  clj_client_req_t *e = start_call(w, early_id, url_of(&early, "/upload"),
                                   stream_opts(UINT64_MAX, 0));
  run_until(w, &events[early_id].heads);
  wait_credit(w, early_id, 0);
  CHECK(e->res_done && !e->req_done && e->client != NULL);
  e->client->write_req = refuse_write;
  CHECK(clj_client_write(e, "abc", 3, 0) == CLJ_CLIENT_OK);
  run_until(w, &events[early_id].upload_ended);
  CHECK(events[early_id].upload_ended == 1 &&
        events[early_id].body_errors == 0 && e->client == NULL && e->req_done);
  run_for(w, 50);
  read_body(w, e, early_id);
  CHECK(events[early_id].ends == 1 && events[early_id].body_bytes == 2 &&
        events[early_id].body_errors == 0);
  clj_client_release(e);
  stop_upstream(&early);
}

/* The upstream answers 413 before it reads the upload. The response ends
   while the upload runs. When the upstream reads again the upload ends
   normally, and when it closes the upload ends with CLJ_CLIENT_UPLOAD_ENDED.
   Either way the native client goes once both sides are done. */
static void check_stream_early_response(worker_t *w) {
  static const char early_head[] =
      "HTTP/1.1 413 Content Too Large\r\ncontent-length: 2\r\n\r\nno";
  for (int drain = 0; drain < 2; ++drain) {
    upstream_t up;
    start_upstream(&up, UPSTREAM_EARLY, early_head, 0);
    uint64_t id = fresh_id();
    clj_client_req_t *c =
        start_call(w, id, url_of(&up, "/upload"), stream_opts(UINT64_MAX, 0));
    run_until(w, &events[id].heads);
    CHECK(events[id].status == 413);
    read_body(w, c, id);
    CHECK(events[id].ends == 1 && events[id].body_bytes == 2);
    CHECK(c->res_done && !c->req_done && c->client != NULL);
    size_t sent = 0;
    if (drain) {
      atomic_store(&up.drain, 1);
      upload_pattern(w, c, id, 0, &sent, 4 * CLJ_CLIENT_CHUNK_MAX,
                     CLJ_CLIENT_CHUNK_MAX, 0);
      wait_detached(w, c);
      CHECK(events[id].upload_ended == 0);
    } else {
      /* Fill the socket buffers, then close the upstream with unread bytes */
      static char chunk[CLJ_CLIENT_CHUNK_MAX];
      int used = 0;
      for (int idle = 0; idle < 20; ++idle) {
        if (events[id].credits > used) {
          CHECK(clj_client_write(c, chunk, sizeof(chunk), 0) == CLJ_CLIENT_OK);
          ++used;
          idle = 0;
        }
        h2o_evloop_run(w->loop, 10);
      }
      stop_upstream(&up);
      for (int i = 0; events[id].upload_ended == 0; ++i) {
        CHECK(i < 1000);
        if (events[id].credits > used) {
          CHECK(clj_client_write(c, chunk, sizeof(chunk), 0) == CLJ_CLIENT_OK);
          ++used;
        }
        h2o_evloop_run(w->loop, 10);
      }
      CHECK(events[id].upload_ended == 1);
      CHECK(c->client == NULL);
    }
    CHECK(c->req_done);
    CHECK(clj_client_write(c, "a", 1, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
    clj_client_release(c);
    if (drain)
      stop_upstream(&up);
  }
}

/* Each write credit restarts the deadline, so an upload that keeps moving
   outlives it, and one that stalls fails at it. A deadline, a request
   cleanup or a release while the upload holds a credit, waits for the turn
   of its write, or has a write in flight takes the credit away without a
   callback. */
static void check_stream_cancels(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_SILENT, NULL, 0);
  uint64_t moving = fresh_id();
  clj_client_req_t *m =
      start_call(w, moving, url_of(&up, "/"), stream_opts(UINT64_MAX, 100));
  for (int used = 0; used < 8; ++used) {
    wait_credit(w, moving, used);
    run_for(w, 40);
    CHECK(clj_client_write(m, "abc", 3, 0) == CLJ_CLIENT_OK);
  }
  CHECK(events[moving].errors == 0);
  run_until(w, &events[moving].errors);
  CHECK(events[moving].error == client_timed_out);
  CHECK(m->client == NULL);
  CHECK(clj_client_write(m, "abc", 3, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
  clj_client_release(m);

  uint64_t held = fresh_id();
  clj_client_req_t *h =
      start_call(w, held, url_of(&up, "/"), stream_opts(UINT64_MAX, 0));
  wait_credit(w, held, 0);
  clj_client_cancel_all(&w->parent);
  CHECK(clj_client_write(h, "abc", 3, 0) == CLJ_CLIENT_UPLOAD_REFUSED);
  run_for(w, 20);
  CHECK(events[held].errors == 0 && events[held].upload_ended == 0);
  clj_client_release(h);

  /* Released before the turn of its write, after a small write that the
     socket took at once in that turn, and with a large write in flight */
  size_t big = 1 << 22;
  char *bytes = calloc(1, big);
  CHECK(bytes != NULL);
  size_t sizes[] = {3, 3, big};
  for (int i = 0; i < 3; ++i) {
    uint64_t id = fresh_id();
    clj_client_req_t *f =
        start_call(w, id, url_of(&up, "/"), stream_opts(1 << 24, 0));
    wait_credit(w, id, 0);
    CHECK(clj_client_write(f, bytes, sizes[i], 0) == CLJ_CLIENT_OK);
    if (i > 0)
      h2o_evloop_run(w->loop, 0);
    clj_client_release(f);
    run_for(w, 20);
    CHECK(events[id].errors == 0);
  }
  free(bytes);
  stop_upstream(&up);
}

/* ---- the shortcut ---- */

/* The client of the parent request. H2O asks the generator for the next
   slice only when the test calls `proceed`, like a client that reads at the
   pace it sets. */
typedef struct {
  h2o_ostream_t super;
  worker_t *w;
  int sends;
  int ended;
  h2o_send_state_t end_state;
  int wants_proceed;
  size_t bytes;
  int body_matches;
  /* Ends the request inside the send that ends the response, as an HTTP/2
     reset can */
  int dispose_at_end;
  /* Request cleanup had released the call when that send returned */
  int released_in_send;
} downstream_t;

static downstream_t downstream;
static clj_client_req_t *release_at_cleanup;
static int cleanups;

/* Request cleanup as the JVM does it: it releases the calls of the request */
static void on_parent_cleanup(uint64_t module_id, const uint64_t *request_seqs,
                              size_t count) {
  (void)module_id, (void)request_seqs, (void)count;
  ++cleanups;
  clj_client_release(release_at_cleanup);
  release_at_cleanup = NULL;
}

/* What h2o_dispose_request does to the generator and to the request pool */
static void dispose_parent(worker_t *w) {
  h2o_req_t *req = &w->req;
  if (req->_generator != NULL) {
    if (req->_generator->stop != NULL)
      req->_generator->stop(req->_generator, req);
    req->_generator = NULL;
  }
  cleanup_request(&w->parent);
}

static void downstream_send(h2o_ostream_t *self, h2o_req_t *req,
                            h2o_sendvec_t *bufs, size_t count,
                            h2o_send_state_t state) {
  (void)req;
  downstream_t *d = (downstream_t *)self;
  ++d->sends;
  for (size_t i = 0; i < count; ++i) {
    for (size_t j = 0; j < bufs[i].len; ++j)
      if (bufs[i].raw[j] != body_byte(d->bytes + j))
        d->body_matches = 0;
    d->bytes += bufs[i].len;
  }
  if (h2o_send_state_is_in_progress(state)) {
    d->wants_proceed = 1;
    return;
  }
  d->ended = 1;
  d->end_state = state;
  if (d->dispose_at_end) {
    clj_client_req_t *call = release_at_cleanup;
    dispose_parent(d->w);
    d->released_in_send = call != NULL && release_at_cleanup == NULL;
  }
}

/* Gives the parent request of `w` the state of a new request whose client is
   `downstream` */
static void open_parent(worker_t *w, const char *method) {
  w->req = (h2o_req_t){.conn = &w->conn,
                       .version = 0x101,
                       .preferred_chunk_size = 16384,
                       ._ostr_top = &downstream.super};
  h2o_mem_init_pool(&w->req.pool);
  w->req.input.method = h2o_iovec_init(method, strlen(method));
  w->parent = (clj_req_ctx_t){.req = &w->req};
  downstream = (downstream_t){
      .super = {.do_send = downstream_send}, .w = w, .body_matches = 1};
}

static void close_parent(worker_t *w) {
  if (!w->parent.cleanup)
    dispose_parent(w);
  h2o_mem_clear_pool(&w->req.pool);
  init_parent(w);
}

/* Lets the client take one slice. Cleanups reach the JVM after a loop turn,
   as in clj_h2o_evloop_run. */
static void proceed(worker_t *w) {
  downstream.wants_proceed = 0;
  bool batch = clj_h2o_cleanup_batch_begin();
  h2o_proceed_response(&w->req);
  clj_h2o_cleanup_batch_end(batch);
}

/* Runs the loop and lets the client take each slice until the response
   ends */
static void pump(worker_t *w) {
  for (int i = 0; !downstream.ended; ++i) {
    CHECK(i < 100000);
    if (downstream.wants_proceed)
      proceed(w);
    else
      clj_h2o_evloop_run(w->loop, 10);
  }
}

static int32_t shortcut(worker_t *w, clj_client_req_t *c, int32_t status,
                        uint64_t content_length, int32_t suppress_body) {
  static const clj_header_t headers[] = {
      {.name = "x-via", .name_len = 5, .value = "shortcut", .value_len = 8}};
  return clj_client_shortcut(&w->parent, c, status, headers, 1, content_length,
                             H2O_COMPRESS_HINT_AUTO, suppress_body);
}

typedef struct {
  size_t sent;
  size_t length;
  size_t credits;
  int paused;
  int discarded;
  char chunk[65536];
} parent_upload_t;

static parent_upload_t parent_upload;

static void provide_parent_chunk(h2o_req_t *req) {
  parent_upload_t *upload = &parent_upload;
  size_t len = upload->length - upload->sent;
  if (len > sizeof(upload->chunk))
    len = sizeof(upload->chunk);
  for (size_t i = 0; i < len; ++i)
    upload->chunk[i] = body_byte(upload->sent + i);
  upload->sent += len;
  req->entity = h2o_iovec_init(upload->chunk, len);
  int end = upload->sent == upload->length;
  if (end)
    req->proceed_req = NULL;
  CHECK(req->write_req.cb(req->write_req.ctx, end) == 0);
}

static void parent_proceed(h2o_req_t *req, const char *error) {
  if (error != NULL) {
    CHECK(error == h2o_httpclient_error_is_eos);
    req->proceed_req = NULL;
    parent_upload.discarded = 1;
    return;
  }
  ++parent_upload.credits;
  if (!parent_upload.paused)
    provide_parent_chunk(req);
}

static clj_client_req_t *start_parent_upload(worker_t *w, uint64_t id,
                                              const upstream_t *up,
                                              uint64_t length,
                                              uint64_t timeout_ms) {
  call_opts_t opts = stream_opts(length, timeout_ms);
  opts.body_kind = CLJ_CLIENT_REQ_BODY_PARENT;
  return start_call(w, id, url_of(up, "/parent-upload"), opts);
}

static void check_parent_uploads(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_CLOSE,
                 "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n", 0);
  for (int mode = 0; mode < 4; ++mode) {
    uint64_t id = fresh_id();
    open_parent(w, "POST");
    w->req.version = 0x200;
    w->req.content_length = SIZE_MAX;
    w->req.entity = h2o_iovec_init("abc", 3);
    parent_upload = (parent_upload_t){
        .sent = 3, .length = sizeof(parent_upload.chunk) * 16 + 7, .paused = 1};
    if (mode != 0)
      w->req.proceed_req = parent_proceed;
    if (mode == 3)
      w->req.content_length = parent_upload.length;
    clj_client_req_t *c = start_parent_upload(w, id, &up, UINT64_MAX, 5000);
    if (mode == 1)
      w->req.proceed_req = NULL; /* HTTP/2 received EOF before on_connect */
    if (mode >= 2) {
      run_for(w, 50);
      CHECK(parent_upload.credits == 1);
      CHECK(parent_upload.sent == 3);
      CHECK(w->parent.upload_client == c);
      parent_upload.paused = 0;
      provide_parent_chunk(&w->req);
    }
    run_until(w, &events[id].heads);
    wait_detached(w, c);
    CHECK(events[id].status == 204);
    CHECK(events[id].credits == 0);
    CHECK(w->parent.body_state == CLJ_BODY_CLIENT_DONE);
    CHECK(w->parent.upload_client == NULL && w->req.write_req.ctx == NULL);
    pthread_mutex_lock(&up.mutex);
    CHECK(up.last_body_len == (mode >= 2 ? parent_upload.length : 3));
    CHECK(up.last_body_matches);
    CHECK((strstr(up.last_request, "transfer-encoding: chunked\r\n") !=
           NULL) == (mode == 1 || mode == 2));
    pthread_mutex_unlock(&up.mutex);
    clj_client_release(c);
    close_parent(w);
  }

  open_parent(w, "POST");
  w->req.entity = h2o_iovec_init("abc", 3);
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_parent_upload(w, id, &up, 2, 5000);
  run_until(w, &events[id].errors);
  CHECK(w->parent.body_state == CLJ_BODY_CLIENT_ABORTED);
  clj_client_release(c);
  close_parent(w);
  stop_upstream(&up);
}

static void check_parent_upload_stops(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_EARLY,
                 "HTTP/1.1 413 Content Too Large\r\nContent-Length: 3\r\n\r\n", 3);
  uint64_t id = fresh_id();
  open_parent(w, "POST");
  w->req.version = 0x200;
  w->req.proceed_req = parent_proceed;
  w->req.content_length = SIZE_MAX;
  w->req.entity = h2o_iovec_init("a", 1);
  parent_upload = (parent_upload_t){.paused = 1};
  clj_client_req_t *c = start_parent_upload(w, id, &up, UINT64_MAX, 5000);
  run_until(w, &events[id].heads);
  CHECK(events[id].status == 413);
  for (int i = 0; !c->res_done; ++i) {
    CHECK(i < 1000);
    clj_h2o_evloop_run(w->loop, 10);
  }
  CHECK(parent_upload.credits == 1);
  c->client->write_req = refuse_write;
  CHECK(w->req.write_req.cb(w->req.write_req.ctx, 0) == 0);
  wait_detached(w, c);
  CHECK(w->parent.body_state == CLJ_BODY_CLIENT_ABORTED);
  CHECK(w->req.write_req.ctx == NULL);
  CHECK(shortcut(w, c, 413, 3, 0) == 1);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_FINAL);
  CHECK(downstream.bytes == 3 && downstream.body_matches);
  CHECK(parent_upload.discarded);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&up);

  start_upstream(&up, UPSTREAM_SILENT, NULL, 0);
  for (int cancel = 0; cancel < 2; ++cancel) {
    id = fresh_id();
    open_parent(w, "POST");
    w->req.proceed_req = parent_proceed;
    w->req.content_length = SIZE_MAX;
    w->req.entity = h2o_iovec_init("a", 1);
    parent_upload = (parent_upload_t){.paused = 1};
    c = start_parent_upload(w, id, &up, UINT64_MAX, cancel ? 0 : 200);
    for (int i = 0; parent_upload.credits == 0; ++i) {
      CHECK(i < 1000);
      clj_h2o_evloop_run(w->loop, 10);
    }
    if (cancel)
      dispose_parent(w);
    else
      run_until(w, &events[id].errors);
    CHECK(w->parent.upload_client == NULL && w->req.write_req.ctx == NULL);
    CHECK(w->req.write_req.cb(w->req.write_req.ctx, 0) == 0);
    CHECK(c->client == NULL);
    clj_client_release(c);
    close_parent(w);
  }
  stop_upstream(&up);
}

/* Starts a call and waits for its head */
static clj_client_req_t *call_head(worker_t *w, uint64_t id, const char *url,
                                   uint64_t timeout_ms) {
  clj_client_req_t *c =
      start_call(w, id, url, (call_opts_t){.timeout_ms = timeout_ms});
  run_until(w, &events[id].heads);
  CHECK(events[id].errors == 0);
  return c;
}

static const char close_delimited_head[] =
    "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n";

/* The body goes from the upstream to the client without a body callback, in
   slices of the client's preferred size, with the head of the response. A
   known length ends the response when the body fills it. */
static void check_shortcut_stream(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND, ok_head, 300000);
  uint64_t id = fresh_id();
  open_parent(w, "GET");
  clj_client_req_t *c = call_head(w, id, url_of(&up, "/"), 0);
  CHECK(shortcut(w, c, 201, 300000, 0) == 1);
  CHECK(w->req.res.status == 201);
  CHECK(w->req.res.content_length == 300000);
  CHECK(h2o_find_header_by_str(&w->req.res.headers, H2O_STRLIT("x-via"), -1) !=
        -1);
  CHECK(h2o_find_header(&w->req.res.headers, H2O_TOKEN_DATE, -1) != -1);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_FINAL);
  CHECK(downstream.bytes == 300000);
  CHECK(downstream.body_matches);
  CHECK(events[id].answers == 0);
  /* The connection went back to the pool */
  CHECK(c->client == NULL && c->req_done && c->res_done);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&up);

  /* A body without a length, with no length or the length that it has */
  upstream_t open;
  start_upstream(&open, UPSTREAM_CLOSE, close_delimited_head, 300000);
  uint64_t lengths[] = {UINT64_MAX, 300000};
  for (size_t i = 0; i < 2; ++i) {
    id = fresh_id();
    open_parent(w, "GET");
    c = call_head(w, id, url_of(&open, "/"), 0);
    CHECK(events[id].content_length == UINT64_MAX);
    CHECK(shortcut(w, c, 200, lengths[i], 0) == 1);
    pump(w);
    CHECK(downstream.end_state == H2O_SEND_STATE_FINAL);
    CHECK(downstream.bytes == 300000);
    CHECK(downstream.body_matches);
    close_parent(w);
    clj_client_release(c);
  }
  stop_upstream(&open);
}

/* A body that does not have the declared length, an upstream that fails or
   stalls, and a client that stalls fail the response with an error send. */
static void check_shortcut_failures(worker_t *w) {
  upstream_t open;
  start_upstream(&open, UPSTREAM_CLOSE, close_delimited_head, 300000);
  uint64_t declared[] = {299999, 300001};
  for (size_t i = 0; i < 2; ++i) {
    uint64_t id = fresh_id();
    open_parent(w, "GET");
    clj_client_req_t *c = call_head(w, id, url_of(&open, "/"), 0);
    CHECK(shortcut(w, c, 200, declared[i], 0) == 1);
    pump(w);
    CHECK(downstream.end_state == H2O_SEND_STATE_ERROR);
    CHECK(downstream.bytes <= declared[i] && downstream.bytes <= 300000);
    CHECK(c->client == NULL);
    close_parent(w);
    clj_client_release(c);
  }
  stop_upstream(&open);

  /* The upstream closes before its body fills its content length */
  upstream_t cut;
  start_upstream(&cut, UPSTREAM_CLOSE,
                 "HTTP/1.1 200 OK\r\ncontent-length: 300000\r\n\r\n", 1000);
  uint64_t id = fresh_id();
  open_parent(w, "GET");
  clj_client_req_t *c = call_head(w, id, url_of(&cut, "/"), 0);
  CHECK(shortcut(w, c, 200, 300000, 0) == 1);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(downstream.bytes <= 1000);
  CHECK(events[id].answers == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&cut);

  /* The upstream stops sending and keeps its connection open */
  upstream_t stall;
  start_upstream(&stall, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 300000\r\n\r\n", 1000);
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&stall, "/"), 100);
  CHECK(shortcut(w, c, 200, 300000, 0) == 1);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(c->client == NULL && c->error == client_timed_out);
  CHECK(events[id].answers == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&stall);

  /* The client stops taking slices: the deadline closes the upstream
     connection, and the next slice the client asks for is the error */
  upstream_t large;
  start_upstream(&large, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 67108864\r\n\r\n",
                 67108864);
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&large, "/"), 100);
  CHECK(shortcut(w, c, 200, 67108864, 0) == 1);
  run_for(w, 300);
  CHECK(c->client == NULL && c->error == client_timed_out);
  CHECK(!downstream.ended && downstream.wants_proceed);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(downstream.bytes < 67108864);
  CHECK(events[id].answers == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&large);

  /* Back-to-back downstream and upstream pauses each below the timeout
     both succeed because proceeding into an upstream wait rearms the deadline */
  upstream_t held;
  start_upstream(&held, UPSTREAM_HOLD_BODY,
                 "HTTP/1.1 200 OK\r\ncontent-length: 32\r\n\r\n", 32);
  h2o_evloop_run(w->loop, 0);
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&held, "/"), 300);
  CHECK(shortcut(w, c, 200, 32, 0) == 1);
  for (int i = 0; downstream.bytes < 16; ++i) {
    CHECK(i < 1000);
    if (downstream.wants_proceed)
      proceed(w);
    else
      clj_h2o_evloop_run(w->loop, 10);
  }
  CHECK(downstream.bytes == 16 && downstream.wants_proceed);
  uint64_t expire_before = c->deadline.expire_at;
  run_for(w, 180);
  CHECK(!downstream.ended && c->client != NULL);
  proceed(w);
  CHECK(!downstream.wants_proceed);
  CHECK(c->deadline.expire_at > expire_before);
  run_for(w, 180);
  CHECK(!downstream.ended && c->client != NULL);
  atomic_store(&held.drain, 1);
  pump(w);
  CHECK(downstream.ended && downstream.end_state == H2O_SEND_STATE_FINAL);
  CHECK(downstream.bytes == 32 && downstream.body_matches);
  CHECK(events[id].answers == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&held);

  /* A body that ended before the shortcut and is longer than the length
     sends nothing of it */
  upstream_t small;
  start_upstream(&small, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n", 10);
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&small, "/"), 0);
  for (int i = 0; c->client != NULL; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 10);
  }
  CHECK(c->res_done);
  CHECK(shortcut(w, c, 200, 9, 0) == 1);
  CHECK(downstream.ended && downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(downstream.bytes == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&small);

  /* The same body when it ends, in one read, after the shortcut started */
  upstream_t paused;
  start_upstream(&paused, UPSTREAM_PAUSE,
                 "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n", 10);
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&paused, "/"), 0);
  CHECK(!c->res_done);
  CHECK(shortcut(w, c, 200, 9, 0) == 1);
  pump(w);
  CHECK(downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(downstream.bytes == 0);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&paused);
}

/* A client that goes away stops the shortcut and cancels the call, and a
   response without a body, or of a call that ended before, does not stream. */
static void check_shortcut_ends(worker_t *w) {
  upstream_t large;
  start_upstream(&large, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 67108864\r\n\r\n",
                 67108864);
  uint64_t id = fresh_id();
  open_parent(w, "GET");
  clj_client_req_t *c = call_head(w, id, url_of(&large, "/"), 0);
  CHECK(shortcut(w, c, 200, 67108864, 0) == 1);
  for (int i = 0; i < 8; ++i) {
    for (int j = 0; !downstream.wants_proceed; ++j) {
      CHECK(j < 1000);
      clj_h2o_evloop_run(w->loop, 10);
    }
    proceed(w);
  }
  dispose_parent(w);
  CHECK(c->client == NULL && c->parent == NULL);
  CHECK(c->shortcut->parent == NULL);
  int sends = downstream.sends;
  run_for(w, 50);
  CHECK(downstream.sends == sends && !downstream.ended);
  CHECK(events[id].answers == 0);
  close_parent(w);
  clj_client_release(c);

  /* HEAD, or a status without a body, sends the head and ends */
  upstream_t ok;
  start_upstream(&ok, UPSTREAM_RESPOND, ok_head, 300000);
  const char *methods[] = {"HEAD", "GET"};
  int32_t statuses[] = {200, 304};
  for (size_t i = 0; i < 2; ++i) {
    id = fresh_id();
    open_parent(w, methods[i]);
    c = call_head(w, id, url_of(&ok, "/"), 0);
    CHECK(shortcut(w, c, statuses[i], 300000, 1) == 1);
    CHECK(downstream.ended && downstream.end_state == H2O_SEND_STATE_FINAL);
    CHECK(downstream.bytes == 0);
    CHECK(c->client == NULL);
    CHECK(w->req.res.content_length == 300000);
    close_parent(w);
    clj_client_release(c);
  }

  /* A call that ended before fails the response after its head */
  open_parent(w, "GET");
  CHECK(shortcut(w, NULL, 200, UINT64_MAX, 0) == 1);
  CHECK(downstream.ended && downstream.end_state == H2O_SEND_STATE_ERROR);
  CHECK(downstream.bytes == 0);
  close_parent(w);

  /* An ended request sends nothing and cancels the call */
  id = fresh_id();
  open_parent(w, "GET");
  c = call_head(w, id, url_of(&ok, "/"), 0);
  dispose_parent(w);
  CHECK(shortcut(w, c, 200, 300000, 0) == 0);
  CHECK(downstream.sends == 0 && c->client == NULL);
  close_parent(w);
  clj_client_release(c);
  stop_upstream(&ok);
  stop_upstream(&large);
}

/* The send that ends the response can end the request at once, and request
   cleanup then releases the call. The cleanup reaches the JVM only after the
   shortcut stopped using the call. */
static void check_shortcut_disposal(worker_t *w) {
  upstream_t small;
  start_upstream(&small, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n", 10);
  for (int buffered = 0; buffered < 2; ++buffered) {
    uint64_t id = fresh_id();
    open_parent(w, "GET");
    clj_client_req_t *c = call_head(w, id, url_of(&small, "/"), 0);
    if (buffered) {
      for (int i = 0; c->client != NULL; ++i) {
        CHECK(i < 1000);
        h2o_evloop_run(w->loop, 10);
      }
    }
    w->parent.on_request_cleanup = on_parent_cleanup;
    w->parent.dispatch_module_id = 1;
    w->parent.dispatch_request_seq = 1;
    downstream.dispose_at_end = 1;
    release_at_cleanup = c;
    cleanups = 0;
    CHECK(shortcut(w, c, 200, 10, 0) == 1);
    pump(w);
    CHECK(downstream.end_state == H2O_SEND_STATE_FINAL);
    CHECK(downstream.bytes == 10 && downstream.body_matches);
    CHECK(!downstream.released_in_send);
    CHECK(cleanups == 1 && release_at_cleanup == NULL);
    close_parent(w);
  }
  stop_upstream(&small);
}

/* ---- heap ---- */

/* Small enough that the socket buffers do not grow, which H2O's buffer
   recycling would keep and the heap check would see as growth */
static const char heap_head[] = "HTTP/1.1 200 OK\r\ncontent-length: 4000\r\n\r\n";

static worker_t heap_worker;
static upstream_t heap_ok, heap_silent;
static char heap_ok_url[64], heap_silent_url[64], heap_refused_url[64];

static void heap_round_trip(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_ok_url,
                                   (call_opts_t){.method = "POST",
                                                 .body = "x",
                                                 .body_len = 1,
                                                 .body_kind =
                                                     CLJ_CLIENT_REQ_BODY_BYTES});
  run_until(&heap_worker, &events[id].heads);
  read_body(&heap_worker, c, id);
  CHECK(events[id].body_bytes == 4000);
  clj_client_release(c);
}

static void heap_cancel(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_ok_url,
                                   (call_opts_t){0});
  run_until(&heap_worker, &events[id].heads);
  clj_client_read(c);
  run_until(&heap_worker, &events[id].answers);
  clj_client_cancel_all(&heap_worker.parent);
  clj_client_release(c);
}

static void heap_timeout(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_silent_url,
                                   (call_opts_t){.timeout_ms = 1});
  run_until(&heap_worker, &events[id].errors);
  clj_client_release(c);
}

static void heap_refused(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_refused_url,
                                   (call_opts_t){0});
  run_until(&heap_worker, &events[id].errors);
  clj_client_release(c);
}

static void heap_stream_upload(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_ok_url,
                                   stream_opts(UINT64_MAX, 0));
  size_t sent = 0;
  upload_pattern(&heap_worker, c, id, 0, &sent, 3000, 1000, 0);
  run_until(&heap_worker, &events[id].heads);
  read_body(&heap_worker, c, id);
  CHECK(events[id].body_bytes == 4000);
  clj_client_release(c);
}

static void heap_stream_cancel(void) {
  uint64_t id = fresh_id();
  clj_client_req_t *c = start_call(&heap_worker, id, heap_silent_url,
                                   stream_opts(2000, 0));
  wait_credit(&heap_worker, id, 0);
  CHECK(clj_client_write(c, "abcd", 4, 0) == CLJ_CLIENT_OK);
  clj_client_release(c);
}

static void heap_shortcut(void) {
  uint64_t id = fresh_id();
  open_parent(&heap_worker, "GET");
  clj_client_req_t *c = call_head(&heap_worker, id, heap_ok_url, 0);
  CHECK(shortcut(&heap_worker, c, 200, 4000, 0) == 1);
  pump(&heap_worker);
  CHECK(downstream.end_state == H2O_SEND_STATE_FINAL);
  close_parent(&heap_worker);
  clj_client_release(c);
}

static void heap_idle(void) { h2o_evloop_run(heap_worker.loop, 0); }

static size_t growth(void (*cycle)(void)) {
  for (int i = 0; i < WARMUP_ROUNDS; ++i)
    cycle();
  size_t before = heap_now();
  for (int i = 0; i < ROUNDS; ++i)
    cycle();
  size_t after = heap_now();
  return after > before ? after - before : 0;
}

static void check_heap(void) {
  const char *skip = heap_skip_reason();
  if (skip != NULL) {
    printf("client heap check skipped: %s\n", skip);
    return;
  }
  pid_t ok_pid =
      start_upstream_process(&heap_ok, UPSTREAM_RESPOND, heap_head, 4000);
  pid_t silent_pid =
      start_upstream_process(&heap_silent, UPSTREAM_SILENT, NULL, 0);
  start_worker(&heap_worker);
  uint16_t port;
  close(listen_loopback(&port));
  snprintf(heap_ok_url, sizeof(heap_ok_url), "http://127.0.0.1:%u/",
           (unsigned)heap_ok.port);
  snprintf(heap_silent_url, sizeof(heap_silent_url), "http://127.0.0.1:%u/",
           (unsigned)heap_silent.port);
  snprintf(heap_refused_url, sizeof(heap_refused_url), "http://127.0.0.1:%u/",
           (unsigned)port);
  size_t idle = growth(heap_idle);
  void (*cycles[])(void) = {heap_round_trip,    heap_cancel,
                            heap_timeout,       heap_refused,
                            heap_stream_upload, heap_stream_cancel,
                            heap_shortcut};
  const char *names[] = {"round trip",    "cancel",       "timeout",
                         "refused",       "stream upload", "stream cancel",
                         "shortcut"};
  /* The first calls grow H2O's buffer recycling and the allocator's arenas
     once, so every kind of call warms up before any is measured */
  for (size_t i = 0; i < sizeof(cycles) / sizeof(cycles[0]); ++i)
    for (int j = 0; j < WARMUP_ROUNDS; ++j)
      cycles[i]();
  for (size_t i = 0; i < sizeof(cycles) / sizeof(cycles[0]); ++i) {
    /* H2O keeps a freed socket buffer for reuse, so a read that needs a
       larger buffer than before grows the heap once. A leak grows it in
       every window. */
    size_t first = growth(cycles[i]);
    size_t second = growth(cycles[i]);
    if (first > idle + HEAP_ALLOWED_GROWTH &&
        second > idle + HEAP_ALLOWED_GROWTH) {
      fprintf(stderr,
              "client %s: heap grew by %zu and %zu bytes over two windows of "
              "%d rounds\n",
              names[i], first, second, ROUNDS);
      exit(1);
    }
  }
  stop_worker(&heap_worker);
  stop_upstream_process(&heap_ok, ok_pid);
  stop_upstream_process(&heap_silent, silent_pid);
}

/* ---- workers that share the global socket pool ---- */

#define WORKERS 4
#define CALLS 16

typedef struct {
  pthread_mutex_t mutex;
  pthread_cond_t cond;
  h2o_globalconf_t conf;
  worker_t workers[WORKERS];
  const upstream_t *upstream;
  int drained;
  int turn;
} shared_test_t;

typedef struct {
  shared_test_t *test;
  int idx;
} shared_worker_t;

typedef struct {
  int heads;
  int done;
  size_t bytes;
} thread_events_t;

static __thread thread_events_t *thread_events;

static void thread_head(uint64_t id, int32_t status, int32_t version,
                        const clj_header_t *headers, size_t headers_len,
                        uint64_t content_length) {
  (void)id, (void)version, (void)headers, (void)headers_len,
      (void)content_length;
  CHECK(status == 200);
  ++thread_events->heads;
}

static void thread_body(uint64_t id, const char *bytes, size_t len,
                        int32_t state, const char *error) {
  (void)id, (void)bytes, (void)error;
  CHECK(state != CLJ_CLIENT_BODY_ERROR);
  thread_events->bytes += len;
  if (state == CLJ_CLIENT_BODY_EOF)
    ++thread_events->done;
}

static void thread_error(uint64_t id, const char *error) {
  (void)id;
  fprintf(stderr, "client call failed: %s\n", error);
  exit(1);
}

static const clj_client_callbacks_t thread_callbacks = {
    .on_head = thread_head, .on_body = thread_body, .on_error = thread_error};

static void run_calls(shared_test_t *test, worker_t *w) {
  char url[64];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u/shared",
           (unsigned)test->upstream->port);
  clj_client_req_t *calls[CALLS];
  thread_events_t local = {0};
  thread_events = &local;
  for (int i = 0; i < CALLS; ++i) {
    clj_client_params_t params = {.id = (uint64_t)i,
                                  .url = url,
                                  .url_len = strlen(url),
                                  .method = "GET",
                                  .method_len = 3,
                                  .timeout_ms = 5000};
    int32_t status;
    calls[i] = clj_client_start(&w->parent, &thread_callbacks, &params,
                                &status);
    CHECK(calls[i] != NULL);
  }
  for (int i = 0; local.heads < CALLS; ++i) {
    CHECK(i < 1000);
    h2o_evloop_run(w->loop, 10);
  }
  while (local.done < CALLS) {
    int done = local.done;
    size_t bytes = local.bytes;
    for (int i = 0; i < CALLS; ++i)
      clj_client_read(calls[i]);
    for (int i = 0; local.done == done && local.bytes == bytes; ++i) {
      CHECK(i < 1000);
      h2o_evloop_run(w->loop, 10);
    }
  }
  CHECK(local.bytes == (size_t)CALLS * 300000);
  for (int i = 0; i < CALLS; ++i)
    clj_client_release(calls[i]);
}

static void *run_shared_worker(void *arg) {
  shared_worker_t *sw = arg;
  shared_test_t *test = sw->test;
  worker_t *w = &test->workers[sw->idx];
  /* Worker 0 stays idle here, matching test_proxy_lifecycle.c: pinned
     upstream h2o-zig reads pool->_interval_cb.loop->_now_millisec without a
     lock in destroy_expired_locked, which races under TSan if worker 0 runs
     concurrently with other workers. */
  if (sw->idx != 0)
    run_calls(test, w);

  pthread_mutex_lock(&test->mutex);
  ++test->drained;
  pthread_cond_broadcast(&test->cond);
  while (test->drained < WORKERS || test->turn != sw->idx)
    pthread_cond_wait(&test->cond, &test->mutex);
  pthread_mutex_unlock(&test->mutex);

  CHECK(clj_proxy_context_dispose(&w->ctx) == 0);

  pthread_mutex_lock(&test->mutex);
  ++test->turn;
  pthread_cond_broadcast(&test->cond);
  pthread_mutex_unlock(&test->mutex);
  return NULL;
}

static void check_shared_pool(void) {
  static shared_test_t test;
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND, ok_head, 300000);
  test.upstream = &up;
  pthread_mutex_init(&test.mutex, NULL);
  pthread_cond_init(&test.cond, NULL);
  init_conf(&test.conf);
  for (int i = 0; i < WORKERS; ++i) {
    worker_t *w = &test.workers[i];
    w->loop = h2o_evloop_create();
    h2o_context_init(&w->ctx, w->loop, &test.conf);
    init_parent(w);
  }
  pthread_t threads[WORKERS];
  shared_worker_t workers[WORKERS];
  for (int i = 0; i < WORKERS; ++i) {
    workers[i] = (shared_worker_t){.test = &test, .idx = i};
    CHECK(pthread_create(&threads[i], NULL, run_shared_worker, &workers[i]) ==
          0);
  }
  for (int i = 0; i < WORKERS; ++i)
    CHECK(pthread_join(threads[i], NULL) == 0);
  CHECK(test.turn == WORKERS);
  CHECK(atomic_load(&up.requests) == (WORKERS - 1) * CALLS);
  for (int i = 0; i < WORKERS; ++i)
    h2o_evloop_destroy(test.workers[i].loop);
  h2o_config_dispose(&test.conf);
  pthread_cond_destroy(&test.cond);
  pthread_mutex_destroy(&test.mutex);
  stop_upstream(&up);
}

static void check_global_proxy_revision_reload(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND, ok_head, 0);
  char url[64];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u/reloaded", up.port);

  uint64_t id1 = fresh_id();
  clj_client_req_t *c1 = start_call(w, id1, url, (call_opts_t){0});
  clj_global_proxy_rev_t *rev1 = c1->global_rev;
  CHECK(rev1 != NULL && rev1->active_refs >= 1);

  clj_proxy_timeouts_t next_timeouts = timeouts;
  next_timeouts.io_timeout = 2345;
  SSL_CTX *ssl_ctx = clj_proxy_client_ssl_ctx_create(0, NULL);
  CHECK(ssl_ctx != NULL);
  clj_global_proxy_desc_t *desc =
      clj_proxy_global_desc_create(&next_timeouts, ssl_ctx);
  CHECK(desc != NULL);
  clj_proxy_client_ssl_ctx_release(ssl_ctx);
  CHECK(clj_proxy_global_worker_prepare(&w->ctx, desc) == CLJ_PROXY_PREPARE_OK);
  clj_proxy_global_worker_publish(&w->ctx);
  clj_proxy_global_desc_release(desc);

  for (int i = 0; i < 200 && !events[id1].heads; ++i)
    h2o_evloop_run(w->loop, 10);
  CHECK(events[id1].heads == 1 && events[id1].status == 200);
  clj_client_release(c1);
  CHECK(rev1->active_refs == 0);

  uint64_t id2 = fresh_id();
  clj_client_req_t *c2 =
      start_call(w, id2, url, (call_opts_t){.timeout_ms = UINT64_MAX});
  CHECK(c2->global_rev != rev1);
  CHECK(c2->global_rev->client_ctx.io_timeout == 2345);
  CHECK(c2->timeout_ms == 2345);
  for (int i = 0; i < 200 && !events[id2].heads; ++i)
    h2o_evloop_run(w->loop, 10);
  CHECK(events[id2].heads == 1 && events[id2].status == 200);
  clj_client_release(c2);

  stop_upstream(&up);
}

static void check_host_header(worker_t *w) {
  upstream_t up;
  start_upstream(&up, UPSTREAM_RESPOND,
                 "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n", 2);
  char url[64];
  snprintf(url, sizeof(url), "http://127.0.0.1:%u/host-check", up.port);

  /* Invalid host_header values fail with CLJ_CLIENT_ARGUMENT_INVALID. */
  const char *bad[] = {"", "bad:0", "bad:65535", "bad:", "[not-ipv6]",
                       "bad/path", "bad host"};
  for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); ++i) {
    int32_t status = -1;
    clj_client_params_t params = {.id = fresh_id(),
                                  .url = url,
                                  .url_len = strlen(url),
                                  .host_header = bad[i],
                                  .host_header_len = strlen(bad[i]),
                                  .method = "GET",
                                  .method_len = 3};
    CHECK(clj_client_start(&w->parent, &callbacks, &params, &status) == NULL);
    CHECK(status == CLJ_CLIENT_ARGUMENT_INVALID);
  }
  {
    int32_t status = -1;
    clj_client_params_t params = {.id = fresh_id(),
                                  .url = url,
                                  .url_len = strlen(url),
                                  .host_header = "a\0b",
                                  .host_header_len = 3,
                                  .method = "GET",
                                  .method_len = 3};
    CHECK(clj_client_start(&w->parent, &callbacks, &params, &status) == NULL);
    CHECK(status == CLJ_CLIENT_ARGUMENT_INVALID);
  }

  uint64_t id1 = fresh_id();
  clj_client_req_t *c1 =
      start_call(w, id1, url,
                 (call_opts_t){.host_header = "tenant-a.upstream.net:8443"});
  run_until(w, &events[id1].heads);
  read_body(w, c1, id1);
  CHECK(events[id1].status == 200);
  CHECK(events[id1].ends == 1 && events[id1].body_errors == 0);
  pthread_mutex_lock(&up.mutex);
  CHECK(strstr(up.last_request, "\r\nhost: tenant-a.upstream.net:8443\r\n") !=
        NULL);
  pthread_mutex_unlock(&up.mutex);
  clj_client_release(c1);

  uint64_t id2 = fresh_id();
  clj_client_req_t *c2 =
      start_call(w, id2, url, (call_opts_t){.host_header = "[::1]:8443"});
  run_until(w, &events[id2].heads);
  read_body(w, c2, id2);
  CHECK(events[id2].status == 200);
  CHECK(events[id2].ends == 1 && events[id2].body_errors == 0);
  pthread_mutex_lock(&up.mutex);
  CHECK(strstr(up.last_request, "\r\nhost: [::1]:8443\r\n") != NULL);
  pthread_mutex_unlock(&up.mutex);
  CHECK(atomic_load(&up.connections) == 1);
  clj_client_release(c2);

  stop_upstream(&up);
}

int main(void) {
  static worker_t w;
  start_worker(&w);
  check_url_statuses(&w);
  check_round_trip(&w);
  check_origin_only_target(&w);
  check_connect_failure(&w);
  check_unexpected_101(&w);
  check_deadlines(&w);
  check_cancels(&w);
  check_early_response(&w);
  check_stream_uploads(&w);
  check_write_failure(&w);
  check_stream_early_response(&w);
  check_stream_cancels(&w);
  check_parent_uploads(&w);
  check_parent_upload_stops(&w);
  check_shortcut_stream(&w);
  check_shortcut_failures(&w);
  check_shortcut_ends(&w);
  check_shortcut_disposal(&w);
  check_global_proxy_revision_reload(&w);
  check_host_header(&w);
  stop_worker(&w);
  check_shared_pool();
  check_heap();
  puts("client tests passed");
  return 0;
}
