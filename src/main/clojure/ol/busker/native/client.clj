(ns ^:no-doc ol.busker.native.client
  "FFM calls of `src/shim/client.c`, which runs the client calls of Ring
  handlers with `h2o_httpclient_connect` on the event loop of their request.

  Every call here runs on that worker thread. [[start!]], [[read!]],
  [[write!]], [[shortcut!]] and [[release!]] must not run inside one of the
  client upcalls, because the shim calls them from inside H2O callbacks of the
  call.

  ## Related Namespaces

  - [[ol.busker.client-call]] keeps the calls of a worker."
  (:require
   [babashka.ffi :as ffi :refer [defcfn]]
   [ol.busker.native.loader])
  (:import
   [java.lang.foreign Arena MemorySegment ValueLayout]
   [java.nio.charset StandardCharsets]))

(set! *warn-on-reflection* true)

(defcfn ^:private start* "clj_client_start" [:pointer :pointer :pointer :pointer] :pointer)
(defcfn ^:private read* "clj_client_read" [:pointer] :void)
(defcfn ^:private write* "clj_client_write" [:pointer :pointer :long :int] :int)
(defcfn ^:private release* "clj_client_release" [:pointer] :void)
(defcfn ^:private shortcut* "clj_client_shortcut"
  [:pointer :pointer :int :pointer :long :long :int :int] :int)
(defcfn params-size "clj_client_params_size" [] :long)
(defcfn callbacks-size "clj_client_callbacks_size" [] :long)

(def ffi-clj-client-params-t
  [:struct [[:id :long]
            [:timeout_ms :long]
            [:url :pointer]
            [:url_len :long]
            [:host_header :pointer]
            [:host_header_len :long]
            [:method :pointer]
            [:method_len :long]
            [:headers :pointer]
            [:headers_len :long]
            [:body :pointer]
            [:body_len :long]
            [:stream_length :long]
            [:body_kind :int]]])

(def ffi-clj-client-callbacks-t
  [:struct [[:on_head :pointer]
            [:on_body :pointer]
            [:on_error :pointer]
            [:on_proceed :pointer]]])

(def ^:private ffi-clj-header-t
  [:struct [[:name :pointer]
            [:name_len :long]
            [:value :pointer]
            [:value_len :long]]])

(def ^:const body-data 0)
(def ^:const body-eof 1)
(def ^:const body-error 2)

(def ^:const upload-ready 0)

(def ^:private req-body-none 0)
(def ^:private req-body-bytes 1)
(def ^:private req-body-stream 2)
(def ^:private req-body-parent 3)

(def ^:private status-keyword
  {0 :ok
   1 :url-invalid
   2 :scheme-unsupported
   3 :unix-path-invalid
   4 :request-ended
   5 :argument-invalid
   6 :upload-refused
   7 :write-failed
   8 :alloc-failed})

(defn create-callbacks
  "Returns the native callbacks struct, in `arena`, of the upcall functions:
  `(on-head id status version headers-ptr headers-len content-length)`,
  `(on-body id bytes-ptr len state error-ptr)`, `(on-error id error-ptr)` and
  `(on-proceed id state)`. The struct and its stubs live as long as `arena`."
  [arena on-head on-body on-error on-proceed]
  (let [ptr (ffi/alloc arena ffi-clj-client-callbacks-t)]
    (ffi/write ptr ffi-clj-client-callbacks-t
               {:on_head (ffi/callback arena on-head [:long :int :int :pointer :long :long] :void)
                :on_body (ffi/callback arena on-body [:long :pointer :long :int :pointer] :void)
                :on_error (ffi/callback arena on-error [:long :pointer] :void)
                :on_proceed (ffi/callback arena on-proceed [:long :int] :void)})
    ptr))

(defn- bytes->segment
  "Copies the first `n` of `bytes`, or all of them, into `arena`. Allocates
  one byte at least, so that the pointer is not null."
  (^MemorySegment [^Arena arena ^bytes bytes]
   (bytes->segment arena bytes (alength bytes)))
  (^MemorySegment [^Arena arena ^bytes bytes ^long n]
   (let [seg ^MemorySegment (ffi/alloc arena (max 1 n))]
     (MemorySegment/copy bytes 0 seg ValueLayout/JAVA_BYTE 0 n)
     seg)))

(defn- string-bytes ^bytes [^String s]
  (.getBytes s StandardCharsets/UTF_8))

(defn- write-headers
  [^Arena arena headers]
  (let [n (count headers)]
    (if (zero? n)
      ffi/null
      (let [ptr (ffi/alloc arena (* n (ffi/sizeof ffi-clj-header-t)))]
        (ffi/write ptr [:array ffi-clj-header-t n]
                   (mapv (fn [[name value]]
                           (let [name (string-bytes name)
                                 value (string-bytes value)]
                             {:name (bytes->segment arena name)
                              :name_len (alength name)
                              :value (bytes->segment arena value)
                              :value_len (alength value)}))
                         headers))
        ptr))))

(defn start!
  "Starts client call `id` of the request whose native context is
  `req-ctx-ptr`. `request` has the `:url` and `:method` strings, optional
  `:host-header` authority string, the `:headers` as `[name value]` pairs and
  the `:timeout-ms`. The body is `:body` bytes or nil, `:upload` for a JVM
  stream, or `:parent-upload` for the unread request body. Both upload modes
  take an optional `:length`. Returns `[pointer :ok]`, or `[nil status]` when
  the shim refused the call. The shim copies every value."
  [req-ctx-ptr callbacks-ptr id {:keys [url host-header method headers ^bytes body upload parent-upload timeout-ms]}]
  (with-open [arena (ffi/confined-arena)]
    (let [url (string-bytes url)
          host-header (when host-header (string-bytes host-header))
          method (string-bytes method)
          params (ffi/alloc arena ffi-clj-client-params-t)
          status (ffi/alloc arena (ffi/sizeof :int))]
      (ffi/write params ffi-clj-client-params-t
                 {:id id
                  :timeout_ms (if (nil? timeout-ms) -1 timeout-ms)
                  :url (bytes->segment arena url)
                  :url_len (alength url)
                  :host_header (if host-header (bytes->segment arena host-header) ffi/null)
                  :host_header_len (if host-header (alength host-header) 0)
                  :method (bytes->segment arena method)
                  :method_len (alength method)
                  :headers (write-headers arena headers)
                  :headers_len (count headers)
                  :body (if body (bytes->segment arena body) ffi/null)
                  :body_len (if body (alength body) 0)
                  :stream_length (or (:length (or parent-upload upload)) -1)
                  :body_kind (cond parent-upload req-body-parent
                                   upload req-body-stream
                                   body req-body-bytes
                                   :else req-body-none)})
      (let [ptr (start* req-ctx-ptr callbacks-ptr params status)]
        (if (ffi/null? ptr)
          [nil (status-keyword (ffi/read status :int) :argument-invalid)]
          [ptr :ok])))))

(defn read!
  "Asks the shim for the next body answer of the call at `ptr`."
  [ptr]
  (read* ptr))

(defn write!
  "Writes the first `len` of `bytes` to the streamed request body of the call
  at `ptr`, and ends the body when `end?` is true. Call it once per
  `upload-ready` upcall. Returns `:ok`, `:upload-refused`,
  `:argument-invalid` or `:write-failed`. The shim copies the bytes and gives
  them to libh2o in the next loop turn."
  [ptr ^bytes bytes ^long len end?]
  (with-open [arena (ffi/confined-arena)]
    (status-keyword (write* ptr (if (pos? len) (bytes->segment arena bytes len) ffi/null)
                            len (if end? 1 0))
                    :argument-invalid)))

(defn shortcut!
  "Sends the final response of the request whose native context is
  `req-ctx-ptr` with `status`, the `headers-len` `clj_header_t` entries at
  `headers-ptr`, and the response body of the call at `ptr`, which the shim
  streams to the client. `ptr` is nil when the call ended. `content-length`
  is -1 when unknown. Returns true when the response started."
  [req-ctx-ptr ptr status headers-ptr headers-len content-length compress-hint suppress-body?]
  (= 1 (shortcut* req-ctx-ptr (or ptr ffi/null) status headers-ptr headers-len
                  content-length compress-hint (if suppress-body? 1 0))))

(defn release!
  "Cancels the native call at `ptr` if it runs, and frees it."
  [ptr]
  (release* ptr))

(defn copy-bytes
  "Returns a copy of the `len` bytes at the upcall pointer `ptr`."
  ^bytes [^MemorySegment ptr ^long len]
  (let [bytes (byte-array len)]
    (MemorySegment/copy (.reinterpret ptr len) ValueLayout/JAVA_BYTE 0 bytes 0 (int len))
    bytes))

(defn- copy-string ^String [^MemorySegment ptr ^long len]
  (String. ^bytes (copy-bytes ptr len) StandardCharsets/UTF_8))

(defn c-string
  "Returns the NUL-terminated string at the upcall pointer `ptr`, or nil."
  [^MemorySegment ptr]
  (when-not (ffi/null? ptr)
    (.getString (.reinterpret ptr Long/MAX_VALUE) 0)))

(defn read-headers
  "Returns the `n` `clj_header_t` entries at the upcall pointer `ptr` as
  `[name value]` string pairs."
  [^MemorySegment ptr ^long n]
  (let [size (ffi/sizeof ffi-clj-header-t)
        seg (.reinterpret ptr (* n size))]
    (mapv (fn [i]
            (let [base (* i size)
                  field (fn [offset len-offset]
                          (copy-string (.get seg ValueLayout/ADDRESS (long (+ base offset)))
                                       (.get seg ValueLayout/JAVA_LONG (long (+ base len-offset)))))]
              [(field 0 8) (field 16 24)]))
          (range n))))
