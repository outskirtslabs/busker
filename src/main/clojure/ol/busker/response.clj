(ns ^:no-doc ol.busker.response
  "Adapts Ring responses and implements [[ol.busker.protocols/ResponseEmitter]].

  Handlers and producers run on virtual threads. This module validates options,
  normalizes headers and content length, encodes body data and dispatches ordered
  close callbacks. Strings use the response charset with a UTF-8 fallback;
  ByteBuffers are copied through duplicates without changing caller positions.
  Blocking streams, sequences and Ring body writers publish incrementally.

  Eligible complete responses use [[ol.busker.fixed-final]] slots. An ordinary
  Ring return on that path needs no streaming controller or public receipt.
  A response whose body is the untouched body of a client call of the same
  request goes to the shim, which streams that body to the client with no
  body bytes in the JVM.
  Informational output and other bodies use [[ol.busker.response-queue]], which
  accepts bounded operations atomically and sends them on the platform worker.
  Close callbacks run on virtual threads; receipt settlement and native storage
  release are separate events."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [ol.busker.client-call :as client-call]
   [ol.busker.config :as cfg]
   [ol.busker.fixed-final :as fixed-final]
   [ol.busker.internal.protocols :as pi]
   [ol.busker.native :as h2o]
   [ol.busker.protocols :as p]
   [ol.busker.protocols.content-length]
   [ol.busker.proxy-config]
   [ol.busker.response-head :as response-head]
   [ol.busker.response-queue :as response-queue]
   [ol.busker.response-serialization :as serialization]
   [ol.busker.util :refer [compile-if]]
   [ol.busker.util.headers :as hdr.util]
   [taoensso.trove :as trove])
  (:import
   [java.io IOException InputStream OutputStream]
   [java.nio ByteBuffer CharBuffer]
   [java.nio.charset Charset CharsetEncoder CodingErrorAction StandardCharsets]
   [java.util Arrays Iterator Map]
   [java.util.concurrent.atomic AtomicBoolean AtomicLongArray]
   [java.util.concurrent.locks LockSupport]
   [clojure.lang MapEntry RT]
   [ol.busker.client_call UpstreamBody]
   [ol.busker.internal.protocols Request]
   [ol.busker.proxy_config Forward]
   [ol.busker.response_queue BlockOutput]))

(set! *warn-on-reflection* true)

(def ^:private byte-array-class (Class/forName "[B"))

(defn- invalid-response
  "Returns an exception for a response that Busker cannot send as the handler
  gave it. [[send-ring-response!]] answers it with a 500 when no head is sent."
  [message data]
  (ex-info message (assoc data ::invalid-response true)))

(defn- coerce-content-length [value]
  (let [length (cond
                 (number? value) (long value)
                 (string? value) (try (Long/parseLong value) (catch NumberFormatException _ -1))
                 :else -1)]
    (when (neg? length)
      (throw (invalid-response "Invalid content-length header" {:content-length value})))
    length))

(defn get-compress-hint [response]
  (get h2o/->compress-hint (:h2o/compress-hint response) h2o/H2O_COMPRESS_HINT_ENABLE))

(defn- response-charset ^Charset [response]
  (try
    (Charset/forName (or (hdr.util/get-charset response) "utf-8"))
    (catch IllegalArgumentException _ StandardCharsets/UTF_8)))

(defn- encodable ^Charset [^Charset charset]
  (when-not (.canEncode charset)
    (throw (invalid-response "Response charset cannot encode" {:charset (.name charset)})))
  charset)

(defn- encoder ^CharsetEncoder [response]
  (doto (.newEncoder (encodable (response-charset response)))
    (.onMalformedInput CodingErrorAction/REPLACE)
    (.onUnmappableCharacter CodingErrorAction/REPLACE)))

(defn- encoded-length [^String value response]
  (if (= StandardCharsets/UTF_8 (response-charset response))
    (serialization/utf8-length value)
    (let [encoder (encoder response)
          chars (CharBuffer/wrap value)
          bytes (ByteBuffer/allocate 8192)]
      (loop [total 0 flushing? false]
        (let [result (if flushing? (.flush encoder bytes) (.encode encoder chars bytes true))
              total (Math/addExact (long total) (long (.position bytes)))]
          (.clear bytes)
          (cond
            (.isError result) (do (.throwException result) total)
            (.isOverflow result) (recur total flushing?)
            flushing? total
            :else (recur total true)))))))

(defn- known-length [body response]
  (cond
    (nil? body) 0
    (string? body) (encoded-length body response)
    (instance? byte-array-class body) (alength ^bytes body)
    (instance? ByteBuffer body) (.remaining ^ByteBuffer body)
    (fn? body) nil
    :else (p/body-size-in-bytes body response)))

(defn with-content-length [response]
  (if (hdr.util/get-header response "content-length")
    response
    (if-let [length (known-length (:body response) response)]
      (hdr.util/header response "content-length" (str length))
      response)))

(defn- spill-size
  "Returns a byte count that holds the encoding of any one character, a
  surrogate pair or a final flush of `encoder`."
  ^long [^CharsetEncoder encoder]
  (max 16 (* 2 (long (Math/ceil (.maxBytesPerChar encoder))))))

(defn- write-string! [^String body response ^BlockOutput out]
  ;; Encoder output goes straight into each block. When a block cannot hold one
  ;; encoded character, that character is encoded into `spill` and copied over.
  (when (pos? (.length body))
    (let [encoder (encoder response)
          chars (CharBuffer/wrap body)
          ^ByteBuffer spill (.flip (ByteBuffer/allocate (spill-size encoder)))
          phase_ (volatile! :encode)
          encode! (fn [^ByteBuffer target]
                    (loop []
                      (let [result (if (= :flush @phase_)
                                     (.flush encoder target)
                                     (.encode encoder chars target true))]
                        (when (.isError result) (.throwException result))
                        (cond
                          (.isOverflow result) nil
                          (= :flush @phase_) (vreset! phase_ :done)
                          :else (do (vreset! phase_ :flush) (recur))))))
          drain! (fn [^ByteBuffer buffer]
                   (let [n (int (min (.remaining buffer) (.remaining spill)))]
                     (.put buffer (.slice spill (.position spill) n))
                     (.position spill (unchecked-add-int (.position spill) n))))]
      (while (or (.hasRemaining spill) (not= :done @phase_))
        (.fillBlock out
                    (fn [^ByteBuffer buffer]
                      (drain! buffer)
                      (when-not (or (.hasRemaining spill) (= :done @phase_))
                        (encode! buffer)
                        (when (and (zero? (.position buffer)) (not= :done @phase_))
                          (.clear spill)
                          (encode! spill)
                          (.flip spill)
                          (drain! buffer)))))))))

(defn- write-byte-buffer! [^ByteBuffer body ^BlockOutput out]
  (let [source (.duplicate body)]
    (while (.hasRemaining source)
      (.fillBlock out
                  (fn [^ByteBuffer buffer]
                    (let [n (int (min (.remaining buffer) (.remaining source)))]
                      (.put buffer (.slice source (.position source) n))
                      (.position source (unchecked-add-int (.position source) n))))))))

#_{:clj-kondo/ignore [:unresolved-namespace]}
(compile-if
 (do (require '[ring.core.protocols :as ring-protocols]) true)
 (do
   (defn- streamable-response-body? [body]
     (satisfies? ring.core.protocols/StreamableResponseBody body))
   (defn- write-ring-body! [body response out]
     (ring.core.protocols/write-body-to-stream body response out)))
 (do
   (defn- streamable-response-body? [_] false)
   (defn- write-ring-body! [body _ _]
     (throw (ex-info "Unsupported response body" {:type (class body)})))))

(defn- write-body! [body response ^OutputStream out]
  (cond
    (nil? body) nil
    (string? body) (write-string! body response out)
    (instance? byte-array-class body) (.write out ^bytes body)
    (instance? ByteBuffer body) (write-byte-buffer! body out)
    (instance? InputStream body) (io/copy body out)
    (number? body) (.write out (int body))
    (sequential? body) (doseq [part body] (write-body! part response out))
    :else (write-ring-body! body response out)))

(defn- ring-seq-response
  "Returns `response` with its content type set to name the charset Busker uses.
  Ring's sequence writer throws on a charset Java does not know. The entry is
  the first content-type header in any case, which is the one Ring reads."
  [response]
  (let [headers (:headers response)
        header-name (or (some (fn [[k _]] (when (and (string? k) (.equalsIgnoreCase "content-type" ^String k)) k))
                              headers)
                        "content-type")
        media-type (some-> (get headers header-name) str (str/split #";" 2) first)]
    (assoc-in response [:headers header-name]
              (str (or media-type "text/plain") "; charset=" (.name (response-charset response))))))

(defn- write-adapted-body! [body response out complete?]
  (if (and complete? (streamable-response-body? body)
           (not (or (string? body) (instance? byte-array-class body)
                    (instance? ByteBuffer body) (nil? body))))
    (write-ring-body! body (if (seq? body) (ring-seq-response response) response) out)
    (write-body! body response out)))

(defn- bounded-body? [body]
  (or (nil? body) (string? body) (instance? byte-array-class body)
      (instance? ByteBuffer body) (fn? body)))

(defn- supported-body? [body]
  (or (bounded-body? body) (number? body) (instance? InputStream body)
      (sequential? body) (streamable-response-body? body)))

(defn- bounded-producer [body response]
  (cond
    (fn? body) body
    (nil? body) (fn [_])
    (string? body)
    (fn [^ByteBuffer buffer]
      (let [encoder (encoder response)
            result (.encode encoder (CharBuffer/wrap ^String body) buffer true)]
        (when (.isError result) (.throwException result))
        (when (.isOverflow result) (throw (java.nio.BufferOverflowException.)))
        (let [result (.flush encoder buffer)]
          (when (.isError result) (.throwException result))
          (when (.isOverflow result) (throw (java.nio.BufferOverflowException.))))))
    (instance? byte-array-class body) (fn [^ByteBuffer buffer] (.put buffer ^bytes body))
    :else (fn [^ByteBuffer buffer] (.put buffer (.duplicate ^ByteBuffer body)))))

(defn- options [opts body buffer-size]
  (when-not (map? opts)
    (throw (ex-info "Emitter options must be a map" {:options opts})))
  (doseq [key (keys opts)]
    (when-not (contains? #{:wait? :flush? :end? :capacity} key)
      (throw (ex-info "Unknown emitter option" {:option key}))))
  (doseq [key [:wait? :flush? :end?]]
    (when (and (contains? opts key) (not (boolean? (get opts key))))
      (throw (ex-info "Emitter option must be boolean" {:option key :value (get opts key)}))))
  (if (fn? body)
    (when-not (and (integer? (:capacity opts)) (pos? (:capacity opts))
                   (<= (:capacity opts) buffer-size))
      (throw (ex-info "Producer capacity must be a positive integer no larger than output-buffer-size"
                      {:capacity (:capacity opts) :output-buffer-size buffer-size})))
    (when (contains? opts :capacity)
      (throw (ex-info "Capacity is only valid for a producer function" {}))))
  (merge {:wait? true :flush? false :end? false} opts))

(defn- informational? [status]
  (and (<= 100 status 199) (not= 101 status)))

(defn- with-capacity
  "Returns `pairs`, or a larger copy when it has fewer than `needed` slots."
  ^objects [^objects pairs ^long needed]
  (if (<= needed (alength pairs))
    pairs
    (Arrays/copyOf pairs (int (max needed (* 2 (alength pairs)))))))

(defn- put-header-pairs!
  "Writes the pairs for `header-name` into `pairs` from index `n`, one per item
  when `value` is sequential."
  [^objects pairs ^long n header-name value]
  (if (sequential? value)
    (let [^Iterator values (RT/iter value)]
      (loop [i n]
        (when (.hasNext values)
          (aset pairs i (MapEntry/create header-name (str (.next values))))
          (recur (inc i)))))
    (aset pairs n (MapEntry/create header-name (str value)))))

;; Boxed constants, so comparing them with a boxed status allocates nothing.
(def ^:private no-content-status 204)
(def ^:private reset-content-status 205)
(def ^:private not-modified-status 304)

(defn- bodiless-length-unknown?
  "True when a HEAD or 304 response has a nil `body`. The length a GET or a
  200 would carry is then unknown."
  [body status request-method]
  (and (nil? body)
       (or (= not-modified-status status) (= :head request-method))))

(defn- build-head
  "Returns the head of `response` from one pass over its headers.

  Pairs keep header order. Names and values pass through `str`; each item of a
  sequential value becomes a separate pair.
  Content-length headers in any letter case stay out of the pairs. The first
  one with a value gives the content length, otherwise `length` does for a final
  head, otherwise it is `-1`. Status 205 always has content length 0 and status
  204 never has one (RFC 9110, section 8.6).
  `:header-bytes` is the UTF-8 byte count of the pair names and values.
  `compress-hint` is stored as given. The response without its body is stored
  under `:response`, for later body operations that need its headers."
  [response length informational? compress-hint]
  (let [status (or (:status response) 200)
        headers (:headers response)
        ^Iterator entries (RT/iter headers)]
    (loop [pairs (object-array (count headers))
           n 0
           header-length nil]
      (if (.hasNext entries)
        (let [entry (.next entries)
              header-name (key entry)
              value (val entry)]
          (if (.equalsIgnoreCase "content-length" ^String header-name)
            (recur pairs n (if (nil? header-length) value header-length))
            (let [needed (+ n (if (sequential? value) (long (count value)) 1))
                  pairs (with-capacity pairs needed)]
              (put-header-pairs! pairs n (str header-name) value)
              (recur pairs needed header-length))))
        (let [pairs (cond
                      (zero? n) []
                      (= n (alength pairs)) (vec pairs)
                      :else (vec (Arrays/copyOf pairs (int n))))
              content-length (cond
                               (some? header-length) (coerce-content-length header-length)
                               (and (some? length) (not informational?)) (long length)
                               :else -1)
              header-bytes (serialization/header-bytes pairs)]
          {:status status :headers pairs :header-bytes header-bytes
           :content-length (cond
                             (= reset-content-status status) 0
                             (= no-content-status status) -1
                             :else content-length)
           :compress-hint compress-hint
           :response (-> response (assoc :status status) (dissoc :body))})))))

(defn- check-known-length!
  "Throws when a final head with `status` declares `content-length` but the body
  has `length` bytes. Call it only when the two differ. Statuses 204, 205 and
  304 and a HEAD response with an empty body are not checked: no body goes out,
  and the header describes another response (RFC 9110, section 8.6)."
  [status content-length length request-method]
  (when-not (or (= no-content-status status)
                (= reset-content-status status)
                (= not-modified-status status)
                (and (zero? (long length)) (= :head request-method)))
    (throw (invalid-response "Response content-length does not match its body"
                             {:content-length content-length :body-length length}))))

(defn- normalized-head [response length informational?]
  (build-head response length informational? (get-compress-hint response)))

(def ^:private large-head-interval-nanos (* 60 1000 1000 1000))

(defn- largest-headers
  "Returns up to 3 header names of `headers` with the most bytes, as
  `[name count bytes]`."
  [headers]
  (->> headers
       (reduce (fn [m [^String n ^String v]]
                 (let [[c b] (get m n [0 0])]
                   (assoc m n [(inc (long c)) (+ (long b) (serialization/utf8-length n)
                                                 (serialization/utf8-length v))])))
               {})
       (sort-by (fn [[n [_ b]]] [(- (long b)) n]))
       (into [] (comp (take 3) (map (fn [[n [c b]]] [n c b]))))))

(defn- warn-large-head!
  "Counts the accepted `head` of the response to `req`, which does not fit a
  fixed slot. Logs it with the count since the last line when a minute has
  passed since that line. The URI leaves out the query string, which can hold
  secrets."
  [req head]
  (when-let [^AtomicLongArray state (:large-head-warnings (:worker req))]
    (try
      (.incrementAndGet state 1)
      (let [now (System/nanoTime)
            next-at (.get state 0)]
        (when (and (>= (- now next-at) 0)
                   (.compareAndSet state 0 next-at (+ now (long large-head-interval-nanos))))
          (let [req-ctx (:req-ctx req)
                method (:request-method req-ctx)
                uri (h2o/request-uri req-ctx)]
            (trove/log! {:level :warn :id ::large-head
                         :msg (str "Large response head: " (some-> method name str/upper-case) " " uri)
                         :data {:request-method method
                                :uri uri
                                :entrypoint (nth (cfg/entrypoint-ids (:config req)) (:entrypoint req-ctx) nil)
                                :status (:status head)
                                :header-count (count (:headers head))
                                :header-bytes (:header-bytes head)
                                :largest-headers (largest-headers (:headers head))
                                :count-since-last-line (.getAndSet state 1 0)}}))))
      (catch Throwable _ nil))))

(defn- apply-head! [req head informational?]
  (let [{:keys [status headers content-length compress-hint]} head
        module-id (:dispatch-module-id req)
        request-seq (:dispatch-request-seq req)]
    (if informational?
      (response-head/execute-informational!
       req (response-head/informational-command module-id request-seq status headers))
      (response-head/execute-start!
       req (response-head/start-command module-id request-seq status headers content-length compress-hint)))))

(defn- run-close-callbacks! [callbacks]
  (doseq [callback callbacks]
    (try (callback)
         (catch Throwable t
           (try (trove/log! {:level :error :id ::close-callback-failed :error t})
                (catch Throwable _ nil))))))

(defn- reserve-close-callbacks! [callback-tail_ callbacks]
  (when (seq callbacks)
    (let [complete (promise)
          previous (swap-vals! callback-tail_ (constantly complete))]
      (reify Runnable
        (run [_]
          (try
            @(first previous)
            (run-close-callbacks! callbacks)
            (finally (deliver complete true))))))))

(defn- dispatch-close-callback! [dispatch task]
  (when task
    (try (dispatch task)
         (catch Throwable _ (Thread/startVirtualThread task)))))

(defn- close-lifecycle!
  "Marks the lifecycle in `state_` closed under `lock`, settles the last receipt
  and wakes lock waiters. Returns the reserved close-callback task, or nil when
  there are no callbacks or the lifecycle was already closed.

  Every write to `state_` happens under `lock`, so a read followed by `reset!`
  cannot lose an update."
  [lock state_ tail_]
  (locking lock
    (let [state @state_]
      (when-not (= :closed (:phase state))
        (let [callbacks (:callbacks state)
              task (reserve-close-callbacks! tail_ callbacks)]
          (reset! state_ (cond-> (assoc state :phase :closed)
                           (seq callbacks) (assoc :callbacks [])))
          (when-let [receipt (:last-receipt state)]
            (deliver receipt {:status :closed}))
          (.notifyAll ^Object lock)
          (when-let [producer (:producer state)]
            (LockSupport/unpark producer))
          task)))))

(defn- terminal! [lock state_ tail_ dispatch]
  (dispatch-close-callback! dispatch (close-lifecycle! lock state_ tail_)))

(defn- acquire-producer! [lock state_ wait?]
  (locking lock
    (loop []
      (let [{:keys [phase producer]} @state_]
        (cond
          (= producer (Thread/currentThread))
          (throw (ex-info "Recursive emit! on the same response is not supported" {}))
          (= :closed phase) :closed
          (nil? producer) (do (swap! state_ assoc :producer (Thread/currentThread)) :accepted)
          (not wait?) :full
          :else (do (.wait ^Object lock) (recur)))))))

(defn- release-producer! [lock state_]
  (locking lock
    (swap! state_ assoc :producer nil)
    (.notifyAll ^Object lock)))

(deftype H2OResponseEmitter [^Request req writer_ lifecycle-lock lifecycle_ callback-dispatch callback-tail_])

(defn writer-if-created [value]
  (if (instance? H2OResponseEmitter value)
    @(.writer_ ^H2OResponseEmitter value)
    (if (delay? value) (when (realized? value) @value) value)))

(defn- ensure-writer! [^H2OResponseEmitter emitter]
  (let [lock (.lifecycle-lock emitter)]
    (locking lock
      (when (= :open (:phase @(.lifecycle_ emitter)))
        (or @(.writer_ emitter)
            (let [req (.req emitter)
                  writer (response-queue/create-response-writer
                          (assoc req
                                 :apply-head! #(apply-head! req %1 %2)
                                 :on-terminal! #(terminal! (.lifecycle-lock emitter) (.lifecycle_ emitter)
                                                           (.callback-tail_ emitter) (.callback-dispatch emitter))))]
              (reset! (.writer_ emitter) writer)))))))

(defn close-emitter! [^H2OResponseEmitter emitter]
  (let [lock (.lifecycle-lock emitter)]
    (locking lock
      (if (= :closed (:phase @(.lifecycle_ emitter)))
        false
        (if-let [writer (ensure-writer! emitter)]
          (response-queue/close! writer)
          false)))))

(def ^:private completed-callback-tail
  "The callback tail of an emitter that has queued no close callbacks. Tails are
  only dereferenced and replaced, never delivered again, so every emitter starts
  from this one delivered promise."
  (doto (promise) (deliver true)))

(def ^:private open-lifecycle
  {:phase :open :callbacks [] :producer nil})

(defn new-response-emitter
  ([req] (new-response-emitter req Thread/startVirtualThread))
  ([req dispatch]
   (H2OResponseEmitter. req (atom nil) (Object.) (atom open-lifecycle) dispatch
                        (atom completed-callback-tail))))

(defn- stop-open-emitter
  [^H2OResponseEmitter emitter]
  (let [lock (.lifecycle-lock emitter)]
    (locking lock
      (when-let [writer @(.writer_ emitter)]
        (response-queue/on-stop writer nil))
      (terminal! (.lifecycle-lock emitter) (.lifecycle_ emitter)
                 (.callback-tail_ emitter) (.callback-dispatch emitter)))))

(defn stop-emitter
  "Stops admission and settles receipts without releasing native in-flight storage."
  [^H2OResponseEmitter emitter]
  ;; A closed emitter without a writer is left unchanged by the locked path:
  ;; :closed is terminal, a writer is only created while the lifecycle is open,
  ;; and closing a closed lifecycle does nothing.
  ;; So an unlocked read that sees both is final, and nothing is left to do.
  (when-not (and (= :closed (:phase @(.lifecycle_ emitter)))
                 (nil? @(.writer_ emitter)))
    (stop-open-emitter emitter)))

(defn- fixed-plan [req head body length]
  (fixed-final/direct-response-plan
   (long (:dispatch-module-id req)) (long (:dispatch-request-seq req))
   (long (:status head)) (:headers head)
   (long (:header-bytes head)) body (long length)
   (long (:content-length head)) (long (:compress-hint head))))

(defn- fixed-producer! [^H2OResponseEmitter emitter head producer capacity opts]
  (let [req (.req emitter)
        lock (.lifecycle-lock emitter)
        receipt (promise)
        result (fixed-final/publish-direct-producer!
                (:worker req) (fixed-plan req head nil 0) capacity producer (:wait? opts)
                #(not (p/open? emitter))
                (fn [publish!]
                  (locking lock
                    (if (p/open? emitter)
                      (do
                        (reset! (.lifecycle_ emitter)
                                (-> @(.lifecycle_ emitter)
                                    (assoc :committed head)
                                    (assoc :last-receipt receipt)))
                        (publish!)
                        (terminal! (.lifecycle-lock emitter) (.lifecycle_ emitter)
                                   (.callback-tail_ emitter) (.callback-dispatch emitter))
                        :accepted)
                      :closed))))]
    (case result
      :accepted {:status :accepted :progress receipt}
      :overloaded {:status :full}
      :closed {:status :closed})))

(defn emit-value! [^H2OResponseEmitter emitter data raw-opts]
  (if-not (p/open? emitter)
    {:status :closed}
    (let [req (.req emitter)
          response? (map? data)
          body? (or (not response?) (contains? data :body))
          body (if response? (:body data) data)
          buffer-size (get-in req [:config :output-buffer-size])
          opts (options raw-opts body buffer-size)
          status (if response? (or (:status data) 200) 200)
          _ (when-not (and (integer? status) (<= 100 status 999) (not= 101 status))
              (throw (ex-info "Unsupported response status" {:status status})))
          info? (informational? status)
          _ (when (and info? (or body? (:end? opts)))
              (throw (ex-info "Informational responses reject a body and end?" {:status status})))
          _ (when (and body? (not (supported-body? body)))
              (throw (ex-info "Unsupported response body" {:type (class body)})))
          _ (when (and body? (not (:wait? opts)) (not (bounded-body? body)))
              (throw (ex-info "Nonblocking output requires a bounded body" {:type (class body)})))
          current-head (when-let [writer @(.writer_ emitter)] (response-queue/committed-head writer))
          validation-response (if response? data (or (:response current-head) {:status 200}))
          validation-length (when-not (fn? body) (known-length body validation-response))
          _ (when (and (not (:wait? opts)) validation-length (> validation-length buffer-size))
              (throw (ex-info "Nonblocking body exceeds output-buffer-size"
                              {:bytes validation-length :output-buffer-size buffer-size})))
          _ (when response?
              (let [head (normalized-head data (when (:end? opts) validation-length) info?)]
                (when (and (:end? opts) (some? validation-length)
                           (not (== (long (:content-length head)) (long validation-length))))
                  (check-known-length! (:status head) (:content-length head) validation-length
                                       (:request-method (:req-ctx req))))))
          ;; Strings check their charset when their length is computed.
          _ (when (sequential? body) (encodable (response-charset validation-response)))
          _ (when (and response? (not info?) (p/committed? emitter))
              (throw (ex-info "Final response headers have already been accepted" {})))
          grant (acquire-producer! (.lifecycle-lock emitter) (.lifecycle_ emitter) (:wait? opts))]
      (if (not= :accepted grant)
        {:status grant}
        (try
          (let [writer @(.writer_ emitter)
                committed (if writer (response-queue/committed-head writer) (:committed @(.lifecycle_ emitter)))
                _ (when (and response? (not info?) committed)
                    (throw (ex-info "Final response headers have already been accepted" {})))
                response (if response? data (or (:response committed) {:status 200 :headers {}}))
                length (when-not (fn? body) (known-length body response))
                capacity (if (fn? body) (:capacity opts) (or length 0))
                _ (when (and (not (:wait? opts)) (> capacity buffer-size))
                    (throw (ex-info "Nonblocking body exceeds output-buffer-size"
                                    {:bytes capacity :output-buffer-size buffer-size})))
                unknown-length? (bodiless-length-unknown? body status (:request-method (:req-ctx req)))
                head (when (or response? (nil? committed))
                       (normalized-head response (when (and (:end? opts) (not unknown-length?)) length) info?))
                large-head? (and head (not info?) (not (fixed-final/head-fits? (count (:headers head))
                                                                               (:header-bytes head))))
                effective-head (or head committed (normalized-head response nil false))
                opts (assoc opts :body? body? :informational? info?
                            :suppress-body? (or (= :head (:request-method (:req-ctx req)))
                                                (contains? #{204 205 304} (:status effective-head))))]
            (if (and (fn? body) (:end? opts) (nil? writer) (not info?) (not large-head?)
                     (<= capacity (long (:fixed-body-limit (:worker req))))
                     (not (:suppress-body? opts)))
              (fixed-producer! emitter effective-head body capacity opts)
              (if-let [writer (ensure-writer! emitter)]
                (if (and (bounded-body? body) (<= capacity buffer-size))
                  (let [result (response-queue/emit-bounded! writer head capacity
                                                             (bounded-producer body response) opts)]
                    (when (and large-head? (= :accepted (:status result)))
                      (warn-large-head! req head))
                    result)
                  (response-queue/emit-incremental!
                   writer head
                   (if large-head?
                     ;; emit-incremental! calls the body writer only after it accepts the head.
                     (fn [out]
                       (warn-large-head! req head)
                       (write-adapted-body! body response out (:end? opts)))
                     #(write-adapted-body! body response % (:end? opts)))
                   opts))
                {:status :closed})))
          (finally (release-producer! (.lifecycle-lock emitter) (.lifecycle_ emitter))))))))

(extend-type H2OResponseEmitter
  p/ResponseEmitter
  (open? [this]
    (and (= :open (:phase @(.lifecycle_ this)))
         (if-let [writer @(.writer_ this)] (response-queue/open? writer) true)))
  (committed? [this]
    (if-let [writer @(.writer_ this)]
      (response-queue/committed? writer)
      (some? (:committed @(.lifecycle_ this)))))
  (emit!
    ([this data] (p/emit! this data {}))
    ([this data opts] (emit-value! this data opts)))
  (flush! [this]
    (if-let [writer @(.writer_ this)]
      (response-queue/flush! writer)
      (:last-receipt @(.lifecycle_ this))))
  (close! [this] (close-emitter! this))
  (on-close! [this callback]
    (let [lock (.lifecycle-lock this)
          lifecycle_ (.lifecycle_ this)
          task (locking lock
                 (if (= :closed (:phase @lifecycle_))
                   (reserve-close-callbacks! (.callback-tail_ this) [callback])
                   (do (swap! lifecycle_ update :callbacks conj callback) nil)))]
      (dispatch-close-callback! (.callback-dispatch this) task))))

(defn- fixed-body
  "Returns `body` in a form a fixed slot takes, or `::ineligible`. A string in a
  response charset other than UTF-8 becomes its encoded bytes when it has at
  most `limit` chars."
  [body response ^long limit]
  (cond
    (or (nil? body) (instance? byte-array-class body) (instance? ByteBuffer body)) body
    (not (string? body)) ::ineligible
    :else (let [charset (response-charset response)]
            (cond
              (= StandardCharsets/UTF_8 charset) body
              (<= (.length ^String body) limit) (.getBytes ^String body (encodable charset))
              :else ::ineligible))))

(deftype FixedHead [^long pair-count ^long header-bytes header-length])

(defn- header-text
  "Returns the text `str` makes of the header value `value` when that text
  cannot change between calls, for a string or nil, otherwise nil."
  ^String [value]
  (cond
    (string? value) value
    (nil? value) ""
    :else nil))

(defn- fixed-head
  "Returns the [[FixedHead]] of the Ring header map `headers` from one pass: the
  number of pairs that [[ol.busker.response-serialization/stage-ring-headers!]]
  stages, the UTF-8 bytes of their names and values, and the first
  content-length value, as [[build-head]] finds them for a final head.
  Returns nil at the first value or item that is neither a string nor nil, so
  that [[build-head]] calls `str` on each such value once."
  [headers]
  (let [^Iterator entries (RT/iter headers)]
    (loop [pair-count 0
           header-bytes 0
           header-length nil
           name-bytes 0
           ^Iterator values nil]
      (cond
        (and values (.hasNext values))
        (when-let [text (header-text (.next values))]
          (recur (inc pair-count)
                 (+ header-bytes name-bytes (serialization/utf8-length text))
                 header-length name-bytes values))

        (.hasNext entries)
        (let [entry (.next entries)
              header-name (key entry)
              value (val entry)]
          (cond
            (.equalsIgnoreCase "content-length" ^String header-name)
            (recur pair-count header-bytes (if (nil? header-length) value header-length) 0 nil)

            (sequential? value)
            (recur pair-count header-bytes header-length
                   (serialization/utf8-length header-name) (RT/iter value))

            :else
            (when-let [text (header-text value)]
              (recur (inc pair-count)
                     (+ header-bytes (serialization/utf8-length header-name)
                        (serialization/utf8-length text))
                     header-length 0 nil))))

        :else (FixedHead. pair-count header-bytes header-length)))))

(defn- ordinary-fixed-plan [req response]
  (let [status (or (:status response) 200)
        config (:config req)
        limit (long (:fixed-body-limit (:worker req)))]
    (when (and (integer? status) (<= 200 status 999))
      (let [body (fixed-body (:body response) response limit)
            length (cond
                     (nil? body) 0
                     (string? body) (serialization/utf8-length body)
                     (instance? byte-array-class body) (alength ^bytes body)
                     (instance? ByteBuffer body) (.remaining ^ByteBuffer body)
                     :else -1)]
        (when (<= 0 length limit)
          (let [request-method (:request-method (:req-ctx req))
                hint (get-compress-hint response)
                hint (if (and (= h2o/H2O_COMPRESS_HINT_ENABLE hint)
                              (< length (long (or (:compress-min-size config) 0))))
                       h2o/H2O_COMPRESS_HINT_DISABLE
                       hint)
                unknown-length? (bodiless-length-unknown? body status request-method)]
            ;; The slot write stages a vector as normalized pairs, so header
            ;; shapes other than a map, such as entry vectors, take build-head.
            (if-let [^FixedHead head (let [headers (:headers response)]
                                       (when (or (nil? headers) (instance? Map headers))
                                         (fixed-head headers)))]
              (let [header-length (.-header-length head)
                    declared-length (cond
                                      (some? header-length) (coerce-content-length header-length)
                                      unknown-length? -1
                                      :else length)
                    content-length (cond
                                     (= reset-content-status status) 0
                                     (= no-content-status status) -1
                                     :else declared-length)]
                (when-not (== content-length length)
                  (check-known-length! status content-length length request-method))
                (when (fixed-final/head-fits? (.-pair-count head) (.-header-bytes head))
                  (fixed-final/ring-response-plan
                   (long (:dispatch-module-id req)) (long (:dispatch-request-seq req)) (long status)
                   (:headers response) (.-pair-count head) (.-header-bytes head) body length
                   content-length (long hint))))
              (let [head (build-head response (when-not unknown-length? length) false hint)]
                (when-not (== (long (:content-length head)) length)
                  (check-known-length! status (:content-length head) length request-method))
                (when (fixed-final/head-fits? (count (:headers head)) (:header-bytes head))
                  (fixed-plan req head body length))))))))))

(defn- untouched?
  "Returns true when nothing has used `emitter`: no output, writer, producer or
  close callback, and it is open."
  [^H2OResponseEmitter emitter]
  (and (identical? open-lifecycle @(.lifecycle_ emitter))
       (nil? @(.writer_ emitter))))

(defn- publish-untouched!
  "Publishes `plan` as the whole response of an untouched `emitter` and closes
  the emitter with one state change. Returns `::touched`, and sends nothing,
  when the emitter was used before the publication. Otherwise returns the
  result of [[fixed-final/publish-direct-response!]], which does not wait for a
  slot."
  [^H2OResponseEmitter emitter plan]
  (if-not (untouched? emitter)
    ::touched
    (fixed-final/publish-direct-response!
     (:worker (.req emitter)) plan false #(not (p/open? emitter))
     (fn [publish!]
       (let [lock (.lifecycle-lock emitter)]
         (locking lock
           (if (untouched? emitter)
             (do
               (publish!)
               ;; An untouched lifecycle has no producer, waiter, receipt or
               ;; close callback to settle.
               (reset! (.lifecycle_ emitter) {:phase :closed :callbacks [] :producer nil :committed plan})
               :accepted)
             ::touched)))))))

(def ^:private internal-error-response
  {:status 500
   :headers {"content-type" "text/plain; charset=utf-8"}
   :body "Internal Server Error"})

(defn- claim-whole-response!
  "Closes the open and unused `emitter` with one state change, with `marker`
  as its committed head, so that no other output can follow, and returns
  true. Returns false when it is already closed. Throws an invalid response
  with `message` when the emitter has output, a producer or a committed
  head."
  [^H2OResponseEmitter emitter marker message]
  (let [lock (.lifecycle-lock emitter)
        lifecycle_ (.lifecycle_ emitter)]
    (locking lock
      (let [{:keys [phase producer committed]} @lifecycle_]
        (cond
          (not= :open phase) false

          (or producer committed @(.writer_ emitter))
          (throw (invalid-response message {}))

          :else
          (do (swap! lifecycle_ assoc :committed marker)
              (terminal! lock lifecycle_ (.callback-tail_ emitter) (.callback-dispatch emitter))
              true))))))

(defn- post-whole-response!
  "Posts `msg`, which answers the request of `emitter` on its worker, and
  closes `emitter` with [[claim-whole-response!]]. Reserves worker mailbox
  capacity before it calls `(before-claim!)` and closes the emitter, so an
  interruption while waiting leaves the emitter open for error handling.
  Returns true when it posted `msg`."
  [^H2OResponseEmitter emitter msg marker message before-claim!]
  (let [worker (:worker (.req emitter))
        reserve! (:reserve-command! worker)
        publish! (:publish-command! worker)
        release! (:release-command! worker)]
    (if (and reserve! publish! release!)
      (let [permit (reserve! worker true #(not (p/open? emitter)))
            published? (volatile! false)]
        (when-not (= :closed permit)
          (try
            (before-claim!)
            (when (claim-whole-response! emitter marker message)
              (publish! worker permit msg)
              (vreset! published? true))
            (finally
              (when-not @published?
                (release! worker permit)))))
        @published?)
      (do
        (before-claim!)
        (and (claim-whole-response! emitter marker message)
             (not= :closed (pi/send-required-msg worker msg)))))))

(defn- check-forward-method!
  [req ^Forward forward]
  (when-let [override (.-method forward)]
    (let [req-ctx (:req-ctx req)
          downstream-head? (h2o/head-method? req-ctx)
          upstream-head? (= "HEAD" override)]
      (when (not= downstream-head? upstream-head?)
        (throw (invalid-response
                "proxy/forward cannot change between HEAD and a non-HEAD method"
                {:request-method (:request-method req-ctx)
                 :method override}))))))

(defn- forward-request!
  "Asks the worker to hand the request of `emitter` to H2O's proxy for
  `forward`, and returns without waiting. Throws an invalid response when the
  handler read the body, crossed HEAD framing, or used the emitter."
  [^H2OResponseEmitter emitter ^Forward forward]
  (let [req (.req emitter)
        ^AtomicBoolean body-started (:started (:write-req req))
        claim-body! #(when (and body-started (not (.compareAndSet body-started false true)))
                       (throw (invalid-response "proxy/forward needs the request body unread" {})))]
    (check-forward-method! req forward)
    (when (and body-started (.get body-started))
      (throw (invalid-response "proxy/forward needs the request body unread" {})))
    ;; Setting the flag before closing the emitter stops a later read from
    ;; starting body delivery after the forward is claimed.
    (post-whole-response! emitter
                          [:h2o/proxy-forward (:dispatch-module-id req) (:dispatch-request-seq req) forward]
                          ::forwarded
                          "proxy/forward must be the whole response, but the response emitter was used"
                          claim-body!)))

(defn- unused?
  "Returns true when `emitter` is open with no output, producer or committed
  head."
  [^H2OResponseEmitter emitter]
  (let [{:keys [phase producer committed]} @(.lifecycle_ emitter)]
    (and (= :open phase) (nil? producer) (nil? committed) (nil? @(.writer_ emitter)))))

(defn- shortcut-head
  "Returns the head of `response` for an upstream body of `length` bytes, or
  of unknown length when nil, with `:suppress-body?` for a HEAD request and
  statuses 204, 205 and 304, whose response has no body whatever the
  upstream sent. Throws an invalid response for a status outside 200 to 999,
  or a content-length that differs from a known length of a body that goes
  out."
  [req response length]
  (let [status (or (:status response) 200)]
    (when-not (and (integer? status) (<= 200 status 999))
      (throw (invalid-response "Unsupported response status" {:status status})))
    (let [suppress? (or (h2o/head-method? (:req-ctx req))
                        (= no-content-status status)
                        (= reset-content-status status)
                        (= not-modified-status status))
          head (build-head response length false (get-compress-hint response))]
      (when (and (some? length) (not suppress?)
                 (not (== (long length) (long (:content-length head)))))
        (throw (invalid-response "Response content-length does not match its body"
                                 {:content-length (:content-length head) :body-length length})))
      (assoc head :suppress-body? suppress?))))

(defn- shortcut-response!
  "Sends `response`, whose body is the untouched body of a client call of the
  same request, from the shim, which streams that body to the client with no
  body bytes in the JVM. Returns false, and sends nothing, when the body is
  not of this request, the handler read it, or the emitter was used: the
  response then takes the ordinary path. Closes the call when the response
  does not use it. Throws an invalid response for a closed body, an invalid
  head or framing."
  [^H2OResponseEmitter emitter response body]
  (let [req (.req emitter)
        call (when (unused? emitter)
               (client-call/shortcut-call body (:worker req) (:dispatch-module-id req)
                                          (:dispatch-request-seq req)))]
    (if-not (and call (try
                        (client-call/claim-shortcut! call)
                        (catch IOException e
                          (throw (invalid-response (.getMessage e) {})))))
      false
      (let [posted? (volatile! false)]
        (try
          (let [head (shortcut-head req response (client-call/content-length body))]
            (vreset! posted? (post-whole-response!
                              emitter
                              [:h2o/respond-shortcut (:dispatch-module-id req)
                               (:dispatch-request-seq req) call head]
                              ::shortcut
                              "The response emitter was used"
                              (constantly nil))))
          true
          (finally
            (when-not @posted?
              (client-call/abandon-shortcut! call))))))))

(defn send-ring-response! [^H2OResponseEmitter emitter response]
  (let [lock (.lifecycle-lock emitter)
        body (when-not (instance? Forward response) (:body response))]
    (try
      (cond
        (instance? Forward response)
        (forward-request! emitter response)

        (and (instance? UpstreamBody body) (shortcut-response! emitter response body))
        nil

        ;; satisfies? allocates several KiB when it misses, so complete bodies skip it.
        (and body (not (string? body)) (not (instance? byte-array-class body))
             (not (instance? ByteBuffer body))
             (satisfies? p/ResponseEmitter body))
        (when (:status response) (p/emit! emitter (dissoc response :body)))

        :else
        (if-let [plan (when (and (p/open? emitter) (nil? @(.writer_ emitter)))
                        (ordinary-fixed-plan (.req emitter) response))]
          (when (and (#{::touched :overloaded} (publish-untouched! emitter plan))
                     (= :accepted (acquire-producer! (.lifecycle-lock emitter) (.lifecycle_ emitter) true)))
            (try
              (if (and (p/open? emitter) (nil? @(.writer_ emitter)))
                (fixed-final/publish-direct-response!
                 (:worker (.req emitter)) plan true #(not (p/open? emitter))
                 (fn [publish!]
                   (locking lock
                     (if (p/open? emitter)
                       (do
                         (swap! (.lifecycle_ emitter) assoc :committed plan)
                         (publish!)
                         (terminal! (.lifecycle-lock emitter) (.lifecycle_ emitter)
                                    (.callback-tail_ emitter) (.callback-dispatch emitter))
                         :accepted)
                       :closed))))
                (when (p/open? emitter)
                  (response-queue/emit-incremental!
                   (ensure-writer! emitter) (normalized-head response nil false)
                   #(write-adapted-body! (:body response) response % true)
                   {:wait? true :end? true :body? true})))
              (finally (release-producer! (.lifecycle-lock emitter) (.lifecycle_ emitter)))))
          (p/emit! emitter response {:end? true})))
      (catch Throwable error
        (let [interrupted? (instance? InterruptedException error)]
          (try
            ;; The 500 cannot fail this way, so this recursion ends.
            (if (and (p/open? emitter) (not (p/committed? emitter))
                     (not (identical? response internal-error-response))
                     (or (::invalid-response (ex-data error)) interrupted?))
              (send-ring-response! emitter internal-error-response)
              (when-let [writer (ensure-writer! emitter)]
                (response-queue/fail! writer error {:if-open? true})))
            (finally
              (when interrupted?
                (.interrupt (Thread/currentThread))))))
        (trove/log! {:level :error :id ::response-failed :error error})))
    nil))
