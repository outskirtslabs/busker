(ns ol.busker.client
  "Calls upstream HTTP servers from a Ring handler.

  [[request]] runs in libh2o, on the event loop of the handler's request,
  while the handler's virtual thread parks. A handler can return the
  upstream response unchanged, change its status and headers, read and change
  its body, try another upstream when a call fails, or make several calls at
  once from virtual threads that it starts.

  ```clojure
  (require '[ol.busker.client :as client])

  (defn handler [req]
    (let [resp (client/request req {:url (str \"http://127.0.0.1:9000\" (:uri req))
                                    :headers (dissoc (:headers req) \"cookie\")})]
      (-> resp
          (update :headers dissoc \"server\")
          (assoc-in [:headers \"x-served-by\"] \"busker\"))))
  ```

  Upstream connections use HTTP/1.1 and the pool of libh2o's proxy, which
  keeps idle connections to each origin. The timeouts, buffer size and TLS
  trust of the top-level `:proxy` map apply to every call."
  (:require
   [clojure.string :as str]
   [ol.busker.client-call :as client-call]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.response]
   [ol.busker.worker-context :as worker-context])
  (:import
   [java.io InputStream]
   [java.nio.charset StandardCharsets]
   [java.util Locale]
   [ol.busker.response H2OResponseEmitter]))

(set! *warn-on-reflection* true)

(def ^:private dropped-headers
  "Request headers that libh2o writes itself, or that belong to one
  connection."
  #{"host" "content-length" "connection" "keep-alive" "proxy-authenticate"
    "proxy-authorization" "proxy-connection" "te" "trailer"
    "transfer-encoding" "upgrade" "expect"})

(def ^:private methods-with-body #{"POST" "PUT" "PATCH"})

(defn- invalid
  [message data]
  (throw (ex-info message (assoc data :ol.busker.client/error :invalid-option))))

(defn- token?
  [s]
  (and (string? s) (some? (re-matches #"[!#$%&'*+\-.^_`|~0-9A-Za-z]+" s))))

(defn- header-value?
  [s]
  (and (string? s) (not (re-find #"[\r\n\u0000]" s))))

(defn- method-name
  [method]
  (let [method (cond
                 (nil? method) "GET"
                 (keyword? method) (.toUpperCase (name method) Locale/ROOT)
                 :else method)]
    (if (token? method)
      method
      (invalid ":method must be a keyword or a method name" {:method method}))))

(defn- connection-tokens
  "Returns the lowercased header names listed in comma-separated `Connection`
  header values."
  [validated-entries]
  (persistent!
   (reduce (fn [acc [header-name values]]
             (if (= "connection" header-name)
               (reduce (fn [acc ^String v]
                         (reduce (fn [acc token]
                                   (let [token (str/trim token)]
                                     (if (seq token)
                                       (conj! acc (.toLowerCase token Locale/ROOT))
                                       acc)))
                                 acc
                                 (str/split v #",")))
                       acc
                       values)
               acc))
           (transient #{})
           validated-entries)))

(defn- header-entries
  "Returns the `[lowercased-name values]` entries of `headers`."
  [headers]
  (when-not (or (nil? headers) (map? headers))
    (invalid ":headers must be a map of names to strings or sequences of strings"
             {:headers headers}))
  (mapv (fn [[header-name value]]
          (when-not (token? header-name)
            (invalid "A header name must be a string of token characters"
                     {:header header-name}))
          (let [header-name (.toLowerCase ^String header-name Locale/ROOT)
                values (if (sequential? value) value [value])]
            (when-not (every? header-value? values)
              (invalid "A header value must be a string without CR, LF or NUL"
                       {:header header-name :value value}))
            [header-name values]))
        headers))

(defn- header-pairs
  [entries]
  (let [extra-dropped (connection-tokens entries)]
    (into []
          (mapcat (fn [[header-name values]]
                    (when-not (or (contains? dropped-headers header-name)
                                  (contains? extra-dropped header-name))
                      (map #(vector header-name %) values))))
          entries)))

(defn- declared-length
  "Returns the length that the `content-length` header of `entries` declares,
  or nil when there is none."
  [entries]
  (let [values (into [] (comp (filter #(= "content-length" (first %))) (mapcat second)) entries)
        value (some-> (first values) str/trim)]
    (cond
      (empty? values) nil
      (next values) (invalid "A body stream takes one content-length value"
                             {:content-length values})
      :else (or (when (re-matches #"[0-9]+" value) (parse-long value))
                (invalid "content-length must be a decimal integer from 0 to Long/MAX_VALUE"
                         {:content-length (first values)})))))

(defn- body-bytes
  [body method]
  (cond
    (nil? body) (when (contains? methods-with-body method) (byte-array 0))
    (string? body) (.getBytes ^String body StandardCharsets/UTF_8)
    (bytes? body) body
    :else (invalid ":body must be nil, a string, a byte array or an input stream"
                   {:type (class body)})))

(defn- timeout-ms
  [timeout]
  (cond
    (nil? timeout) nil
    (nat-int? timeout) timeout
    :else (invalid ":timeout-ms must be a non-negative integer" {:timeout-ms timeout})))

(defn- host-header
  [host]
  (cond
    (nil? host) nil
    (and (string? host)
         (not (str/includes? host "\u0000"))
         (= :ok (native-proxy/host-header-status host))) host
    :else (invalid ":host-header must be a valid authority string"
                   {:host-header host})))

(defn- encode-request
  [{:keys [url method headers body] :as opts} {:keys [write-req]}]
  (when-not (and (string? url) (not (str/blank? url)))
    (invalid ":url must be an http or https URL" {:url url}))
  (let [method (method-name method)
        host (host-header (:host-header opts))
        entries (header-entries headers)
        encoded {:url url
                 :host-header host
                 :method method
                 :headers (header-pairs entries)
                 :timeout-ms (timeout-ms (:timeout-ms opts))}]
    (if (instance? InputStream body)
      (let [length (declared-length entries)]
        (if (and (identical? body (:input-stream write-req))
                 ((:claim-native! write-req)))
          (assoc encoded :parent-upload {:length length
                                         :release-native! (:release-native! write-req)})
          (assoc encoded :upload {:stream body :length length})))
      (assoc encoded :body (body-bytes body method)))))

(defn- parent-request
  [req]
  (let [emitter (get req :ol.busker.request/emitter)]
    (if (instance? H2OResponseEmitter emitter)
      (.req ^H2OResponseEmitter emitter)
      (throw (IllegalArgumentException.
              "ol.busker.client/request takes the Ring request of a Busker handler")))))

(defn request
  "Sends an HTTP request to an upstream server and returns its response.

  `req` is the Ring request of the calling Busker handler. The call runs in
  libh2o on the event loop of `req`, and the calling virtual thread parks
  until the response head arrives. Do not call it on an event loop thread.

  Options:

  - `:url` (required): an `http` or `https` URL, or `http://[unix:/path]/...`
    for a Unix socket. Its path and query go to the upstream, and its
    authority becomes the `host` header unless `:host-header` overrides it.
  - `:host-header`: optional authority string (for example
    `\"tenant.example.com\"` or `\"tenant.example.com:8443\"`) to send as the
    upstream `host` header while still dialing `:url`. Defaults to the
    authority of `:url`.
  - `:method`: a keyword or a method name. Defaults to `:get`.
  - `:headers`: a map of header names to a string or a sequence of strings.
    Busker drops `host`, `content-length`, `expect`, `proxy-authenticate`,
    `proxy-authorization`, the hop-by-hop headers `connection`, `keep-alive`,
    `proxy-connection`, `te`, `trailer`, `transfer-encoding` and `upgrade`,
    and every header name listed in `connection`, so the headers of the
    handler's request can pass through. With an input stream `:body`, a
    `content-length` declares the length of the body.
  - `:body`: nil, a string, which goes as UTF-8, a byte array, or a
    `java.io.InputStream`. A string or a byte array gets a `content-length`
    of its size. A `POST`, `PUT` or `PATCH` without a body sends
    `content-length: 0`.

    An input stream read by the JVM streams to the upstream as the upstream
    takes it, 64 KiB at most at a time, from a virtual thread of the call. With
    a `content-length` header of one non-negative integer, the body goes with
    that length, and the call fails with a `java.io.IOException` when the
    stream ends before that length or has more bytes, before the last byte
    goes. Without one, the body goes chunked. An invalid or repeated
    `content-length` throws `:invalid-option`. Busker closes the stream when
    the upload ends, fails or stops. A stream that throws fails the call
    with its exception. Every end of the call stops the upload: a failure,
    the deadline, closing or reading to EOF the response body, and the end
    of the handler's request.

    Pass the current request's unread `(:body req)` to stream it directly
    in libh2o without a JVM read or upload thread. Without an explicit
    `content-length`, Busker uses the incoming body's length if known and
    chunked framing otherwise. If the handler has already read some of the
    body, the call instead streams the rest from the input stream. A closed
    body or one already passed to libh2o cannot be read or sent again.
  - `:timeout-ms`: the longest wait for the connection and the response
    head together, and then for each pause of the response body, whether
    the upstream or the reader of the body pauses. While an input stream
    body goes up, each chunk that the upstream takes starts the wait again,
    so the limit covers each pause of the upload and then the wait for the
    head after the last chunk. 0 sets no limit. Defaults to the
    `:io-timeout-ms` of the top-level `:proxy` map. The timeouts of that map
    also apply, so a stream that pauses longer than its `:io-timeout-ms`
    fails the call too.

  Returns a Ring response map with `:status`, `:headers` and `:body`.
  Header names are in lower case. A repeated header, such as `set-cookie`,
  has a vector of its values. The headers leave out `content-length`,
  `transfer-encoding`, the other hop-by-hop headers and the headers that the
  upstream `connection` header names.

  `:body` is a `java.io.InputStream`, which reads the response body from the
  event loop. libh2o stops reading from the upstream while the reader does
  not keep up. The handler can return the response, body included, as the
  response to its request, with another status and other headers. When it
  returns the body unread, libh2o streams it to the client, and no body byte
  enters the JVM. A `content-length` header of the handler must then match
  the upstream body, or the response fails, and a `HEAD` request or a status
  of 204, 205 or 304 sends no body. Close the body of a response that the
  handler does not read to its end, so that the call cancels, closes its
  upstream connection, and frees its call slot at once. When the handler
  returns and its response emitter is closed, Busker closes the calls whose
  bodies the handler did not read. Reading the body to EOF lets an idle
  HTTP/1.1 connection return to the pool. Reads throw after the handler's
  request ends, because the request's end cancels its calls.

  Throws `java.io.IOException` when the connection, the request or the
  response fails or times out, when the upstream answers `101`, and when the
  handler's request ended. Throws `clojure.lang.ExceptionInfo` with
  `:ol.busker.client/error` for invalid options or URLs, and with
  `:ol.busker.client/error :too-many-calls` when the handler's request
  holds 32 calls or its event loop 512. A call counts until its body ends,
  fails or closes, or its request ends."
  [req opts]
  (let [{:keys [worker dispatch-module-id dispatch-request-seq] :as parent} (parent-request req)]
    (when (identical? (worker-context/get-current-worker) worker)
      (throw (IllegalStateException.
              "ol.busker.client/request cannot run on the event loop of its request")))
    (client-call/await-head!
     (client-call/new-call worker (:client-calls (:callback-dispatch worker))
                           dispatch-module-id dispatch-request-seq
                           (encode-request opts parent)))))
