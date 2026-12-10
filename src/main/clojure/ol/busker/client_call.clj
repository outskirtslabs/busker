(ns ^:no-doc ol.busker.client-call
  "The client calls of one worker, for [[ol.busker.client/request]].

  A handler thread builds a [[ClientCall]], posts it to the worker of its
  request and parks on the head future of the call. On the worker thread the
  shim starts the call with `h2o_httpclient_connect` and reports the head,
  the body answers and errors through upcalls. The upcalls run inside H2O
  callbacks of the call, so they only complete futures and mark the call
  finished. The worker frees the native call of a finished call later, at a
  safe point: after a mailbox command, or at the start of a loop turn.

  The cleanup of the parent request settles and frees every call of that
  request. A worker is drained only when it holds no call.

  The response body is an [[UpstreamBody]] input stream. The first read
  claims it for the JVM. Each read that needs bytes asks the worker for one
  answer of at most 64 KiB, so the JVM holds at most one chunk of a call. A
  handler that returns the body untouched as the body of its response claims
  it for the shortcut instead: the shim streams it to the client with no body
  bytes in the JVM, and the call stays until its request ends.

  A request body that is an input stream goes up through an [[Upload]]. A
  virtual thread of the call reads the stream, so a blocking read never
  blocks the worker. It reads one chunk of at most 64 KiB, waits for a write
  credit, which the shim gives each time the upstream took the last write,
  and posts the chunk to the worker. The JVM holds at most two chunks of an
  upload. Every end of the call stops the upload: the thread is interrupted,
  also while it reads or waits for a credit, and closes the stream.

  ## Related Namespaces

  - [[ol.busker.native.client]] calls the shim.
  - [[ol.busker.callback-dispatch]] holds the registry of each worker.
  - [[ol.busker.generation]] runs the mailbox commands."
  (:require
   [babashka.ffi :as ffi]
   [ol.busker.internal.protocols :as p]
   [ol.busker.native.client :as native-client]
   [ol.busker.response-head :as response-head]
   [ol.busker.worker-context :as worker-context]
   [taoensso.trove :as trove])
  (:import
   [java.io IOException InputStream InterruptedIOException]
   [java.util ArrayList HashMap Objects]
   [java.util.concurrent CompletableFuture ConcurrentHashMap ConcurrentLinkedQueue ExecutionException Semaphore]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong AtomicReference]
   [java.util.concurrent.locks ReentrantLock]))

(set! *warn-on-reflection* true)

(def max-calls-per-request
  "The most client calls that one request holds at once. A call counts from
  its start until its body ends, fails or closes, or its request ends."
  32)

(def max-calls-per-worker
  "The most client calls that the requests of one worker hold at once. H2O
  stops reading a response once the `:max-buffer-size` of the `:proxy` map
  is buffered, so this bounds the response bytes that a worker holds."
  512)

(definterface UpstreamBody
  (call [])
  (contentLength []))

;; `consumption_` is what took the response body: `:unclaimed`, then
;; `:jvm-stream`, `:shortcut` or `:closed`.
(defrecord ClientCall
           [worker registry ^long module-id ^long request-seq ^long id request
            ^CompletableFuture head ^AtomicReference native_ ^AtomicReference read_
            ^AtomicReference phase_ ^AtomicBoolean closed?_ ^AtomicReference terminal-error_
            upload ^AtomicReference consumption_])

;; `length` is the declared Content-Length, or nil for a chunked body.
;; `credits` counts the write credits of the shim.
;; `stopped?_` marks cancellation so the loop exits even when a stream ignores
;; or clears interrupts. `closed?_` ensures `stream` closes once off-loop.
;; `thread_` holds the active upload Thread so repeated stops can interrupt it.
(defrecord Upload [^InputStream stream length ^Semaphore credits
                   ^AtomicBoolean stopped?_ ^AtomicBoolean closed?_
                   ^AtomicReference thread_])

;; Only the worker thread changes `by-request`. Handler threads read it to
;; close the calls of their request.
(defrecord Registry [^HashMap calls ^ConcurrentHashMap by-request ^ArrayList finished
                     ^ConcurrentLinkedQueue pending-closes ^AtomicLong next-id
                     ^AtomicInteger active-uploads callbacks-ptr])

(defn- log-upcall-failure! [id ^Throwable t]
  (try
    (when (instance? InterruptedException t)
      (.interrupt (Thread/currentThread)))
    (trove/log! {:level :error :id id :error t})
    (catch Throwable _ nil)))

(defn- call-failure
  (^IOException [call message]
   (call-failure call message nil))
  (^IOException [call message cause]
   (IOException. (str "Client call to " (get-in call [:request :url]) " " message)
                 ^Throwable cause)))

(defn- finish!
  "Marks `call` finished, so that the next safe point frees its native call."
  [^Registry registry ^ClientCall call]
  (when (.compareAndSet ^AtomicReference (:phase_ call) :started :finished)
    (.add ^ArrayList (:finished registry) call)))

(defn- close-stream-once!
  [^Upload upload]
  (when (.compareAndSet ^AtomicBoolean (:closed?_ upload) false true)
    (try (.close ^InputStream (:stream upload))
         (catch Throwable _ nil))))

(defn- stop-upload!
  "Stops the upload of `call`, if it has one. Marks it stopped, interrupts its
  thread if running (repeatable), releases a wakeup permit on its credit
  semaphore, and closes its stream once off the worker thread."
  [^ClientCall call]
  (when-let [^Upload upload (:upload call)]
    (let [first-stop? (.compareAndSet ^AtomicBoolean (:stopped?_ upload) false true)]
      (when-let [^Thread t (.get ^AtomicReference (:thread_ upload))]
        (.interrupt t))
      (when first-stop?
        (.release ^Semaphore (:credits upload))
        (if (some? (worker-context/get-current-worker))
          (.start (.name (Thread/ofVirtual) "busker-client-upload-close")
                  ^Runnable #(close-stream-once! upload))
          (close-stream-once! upload))))))

(defn- uploading?
  [^ClientCall call]
  (when-let [^Upload upload (:upload call)]
    (not (.get ^AtomicBoolean (:stopped?_ upload)))))

(defn- settle!
  "Fails the head and the pending read of `call` with `cause`, and stops its
  upload. Completed futures stay as they are."
  [^ClientCall call ^Throwable cause]
  (stop-upload! call)
  (.completeExceptionally ^CompletableFuture (:head call) cause)
  (when-let [^CompletableFuture read (.getAndSet ^AtomicReference (:read_ call) nil)]
    (.completeExceptionally read cause)))

(defn- release!
  "Frees the native call of `call` and forgets it, once. Call it only at a
  safe point on the worker thread."
  [^Registry registry ^ClientCall call]
  (when-not (identical? :released (.getAndSet ^AtomicReference (:phase_ call) :released))
    (stop-upload! call)
    (.remove ^HashMap (:calls registry) (:id call))
    (let [^ConcurrentHashMap by-request (:by-request registry)
          ^ConcurrentLinkedQueue calls (.get by-request (:request-seq call))]
      (when calls
        (.remove calls call)
        (when (.isEmpty calls)
          (.remove by-request (:request-seq call)))))
    (when-let [ptr (.getAndSet ^AtomicReference (:native_ call) nil)]
      (native-client/release! ptr))))

(defn close!
  "Settles `call` and frees its native call. Runs on the worker thread at a
  safe point."
  [^Registry registry ^ClientCall call]
  (.set ^AtomicBoolean (:closed?_ call) true)
  (settle! call (or (.get ^AtomicReference (:terminal-error_ call))
                    (call-failure call "closed")))
  (release! registry call))

(defn release-finished!
  "Processes queued handler closes and frees the native calls of the finished
  calls of `registry`. Runs at a safe point on the worker thread, outside
  every H2O callback."
  [^Registry registry]
  (let [^ConcurrentLinkedQueue closes (:pending-closes registry)]
    (loop []
      (when-let [call (.poll closes)]
        (close! registry call)
        (recur))))
  (let [^ArrayList finished (:finished registry)]
    (when-not (.isEmpty finished)
      (let [calls (vec finished)]
        (.clear finished)
        (run! #(release! registry %) calls)))))

;;; Upcalls

(defn- call-of ^ClientCall [^Registry registry id]
  (.get ^HashMap (:calls registry) id))

(defn- send!
  [^ClientCall call msg]
  (when (= :closed (p/send-required-msg (:worker call) msg))
    (throw (call-failure call "failed: its worker stopped"))))

(defn- unwrap ^Throwable [^ExecutionException e]
  (or (.getCause e) e))

(defn- close-call!
  "Stops `call` from the handler side without blocking on mailbox capacity.
  Marks the call closed, stops any upload, queues it for the worker's next
  safe point, and wakes the worker."
  [^ClientCall call]
  (.set ^AtomicBoolean (:closed?_ call) true)
  (stop-upload! call)
  (if (identical? (worker-context/get-current-worker) (:worker call))
    (do (settle! call (or (.get ^AtomicReference (:terminal-error_ call))
                          (call-failure call "closed")))
        (finish! (:registry call) call))
    (when-not (identical? :released (.get ^AtomicReference (:phase_ call)))
      (.add ^ConcurrentLinkedQueue (:pending-closes (:registry call)) call)
      (try (p/wake (:worker call)) (catch Throwable _ nil)))))

(defn- next-answer
  "Asks the worker for the next body answer of `call` and parks for it:
  bytes or `::eof`."
  [^ClientCall call]
  (when-let [^IOException err (.get ^AtomicReference (:terminal-error_ call))]
    (throw err))
  (let [answer (CompletableFuture.)]
    (try
      (send! call [:h2o/client-read call answer])
      (.get answer)
      (catch ExecutionException e
        (let [cause (unwrap e)]
          (throw (if (instance? IOException cause)
                   cause
                   (IOException. "Client call body failed" cause)))))
      (catch InterruptedException _
        (close-call! call)
        (.interrupt (Thread/currentThread))
        (throw (InterruptedIOException. "Client call body read interrupted"))))))

(defn- claim-for-read!
  [^AtomicReference consumption]
  (loop []
    (let [state (.get consumption)]
      (case state
        :jvm-stream nil
        :unclaimed (when-not (.compareAndSet consumption :unclaimed :jvm-stream)
                     (recur))
        :closed (throw (IOException. "Stream closed"))
        (throw (IOException. (str "The response body is " (name state))))))))

(defn- upstream-body
  "Returns the lazy body of `call`. Serializes concurrent readers with a lock
  so at most one read is in flight on the worker at a time."
  ^InputStream [^ClientCall call content-length]
  (let [^AtomicReference consumption (:consumption_ call)
        read-lock (ReentrantLock.)
        chunk (volatile! nil)
        offset (volatile! 0)
        ;; nil, ::eof or the IOException that every later read throws
        end (volatile! nil)
        read-into
        (fn [^bytes dst ^long off ^long len]
          (Objects/requireNonNull dst "dst")
          (Objects/checkFromIndexSize (int off) (int len) (alength dst))
          (if (zero? len)
            0
            (do
              (try
                (.lockInterruptibly read-lock)
                (catch InterruptedException _
                  (.interrupt (Thread/currentThread))
                  (throw (InterruptedIOException. "Client call body read interrupted"))))
              (try
                (claim-for-read! consumption)
                (loop []
                  (let [^bytes current @chunk
                        at (long @offset)
                        end-state @end]
                    (cond
                      (and current (< at (alength current)))
                      (let [n (min len (- (alength current) at))]
                        (System/arraycopy current at dst off n)
                        (vreset! offset (+ at n))
                        n)

                      (identical? ::eof end-state) -1
                      (some? end-state) (throw ^IOException end-state)

                      :else
                      (let [answer (try
                                     (next-answer call)
                                     (catch IOException e
                                       (vreset! end e)
                                       (throw e)))]
                        (if (identical? ::eof answer)
                          (vreset! end ::eof)
                          (do (vreset! chunk answer)
                              (vreset! offset 0)))
                        (recur)))))
                (finally
                  (.unlock read-lock))))))]
    (proxy [InputStream UpstreamBody] []
      (read
        ([]
         (let [b (byte-array 1)]
           (if (neg? (long (read-into b 0 1)))
             -1
             (bit-and 0xff (aget b 0)))))
        ([b]
         (Objects/requireNonNull b "b")
         (read-into b 0 (alength ^bytes b)))
        ([b off len]
         (read-into b off len)))
      (available []
        (if (.tryLock read-lock)
          (try
            (let [^bytes current @chunk]
              (if (and current (#{:unclaimed :jvm-stream} (.get consumption)))
                (- (alength current) (long @offset))
                0))
            (finally
              (.unlock read-lock)))
          0))
      (close []
        (loop []
          (let [state (.get consumption)]
            (when (#{:unclaimed :jvm-stream} state)
              (if (.compareAndSet consumption state :closed)
                (do (close-call! call)
                    (when (.tryLock read-lock)
                      (try
                        (vreset! chunk nil)
                        (finally
                          (.unlock read-lock)))))
                (recur))))))
      (call [] call)
      (contentLength [] content-length))))

(defn- header-map
  "Returns the Ring headers of `pairs`. A repeated name gets a vector of its
  values."
  [pairs]
  (reduce (fn [headers [name value]]
            (let [old (get headers name)]
              (assoc headers name (cond (nil? old) value
                                        (vector? old) (conj old value)
                                        :else [old value]))))
          {}
          pairs))

(defn- on-head!
  [registry id status _version headers-ptr headers-len content-length]
  (try
    (when-let [call (call-of registry id)]
      (.complete ^CompletableFuture (:head call)
                 {:status status
                  :headers (header-map (native-client/read-headers headers-ptr headers-len))
                  :body (upstream-body call (when-not (neg? (long content-length))
                                              content-length))}))
    (catch Throwable t
      (log-upcall-failure! ::head-upcall-failed t))))

(defn- on-body!
  [registry id bytes-ptr len state error-ptr]
  (try
    (when-let [call (call-of registry id)]
      (let [^CompletableFuture read (.getAndSet ^AtomicReference (:read_ call) nil)]
        (condp = (long state)
          native-client/body-data
          (some-> read (.complete (native-client/copy-bytes bytes-ptr len)))

          native-client/body-eof
          (do (some-> read (.complete ::eof))
              ;; Reading the response to EOF releases the call and cancels
              ;; any still-in-flight request write on the native socket.
              (finish! registry call))

          (let [err (call-failure call (str "failed: " (native-client/c-string error-ptr)))]
            (.compareAndSet ^AtomicReference (:terminal-error_ call) nil err)
            (some-> read (.completeExceptionally err))
            (finish! registry call)))))
    (catch Throwable t
      (log-upcall-failure! ::body-upcall-failed t))))

(defn- on-error!
  [registry id error-ptr]
  (try
    (when-let [call (call-of registry id)]
      (.completeExceptionally ^CompletableFuture (:head call)
                              (call-failure call (str "failed: " (native-client/c-string error-ptr))))
      (finish! registry call))
    (catch Throwable t
      (log-upcall-failure! ::error-upcall-failed t))))

(defn- on-proceed!
  [registry id state]
  (try
    (when-let [call (call-of registry id)]
      (when-let [^Upload upload (:upload call)]
        (if (= (long state) native-client/upload-ready)
          (.release ^Semaphore (:credits upload))
          (stop-upload! call))))
    (catch Throwable t
      (log-upcall-failure! ::proceed-upcall-failed t))))

(defn create-registry
  "Creates the client call registry of one worker, with its upcall stubs in
  `arena`."
  [arena]
  (let [registry (->Registry (HashMap.) (ConcurrentHashMap.) (ArrayList.) (ConcurrentLinkedQueue.)
                             (AtomicLong. 0) (AtomicInteger. 0) nil)]
    (assoc registry :callbacks-ptr
           (native-client/create-callbacks arena
                                           (partial on-head! registry)
                                           (partial on-body! registry)
                                           (partial on-error! registry)
                                           (partial on-proceed! registry)))))

(defn idle?
  "Returns true when `registry` holds no live call, pending close, or active
  upload producer thread. Read it on the worker thread, or after the worker
  thread ended."
  [^Registry registry]
  (and (.isEmpty ^HashMap (:calls registry))
       (.isEmpty ^ConcurrentLinkedQueue (:pending-closes registry))
       (zero? (.get ^AtomicInteger (:active-uploads registry)))))

;;; Worker commands

(defn- refusal
  [call status]
  (case status
    :request-ended (call-failure call "failed: its request ended")
    :upload-refused (call-failure call "failed: request body is not available")
    (ex-info (str "Client call refused: " (name status))
             {:ol.busker.client/error status
              :url (get-in call [:request :url])})))

(defn- limit-error
  [scope max]
  (ex-info (str "Too many client calls " (if (= :request scope) "of one request" "of one worker")
                ". Close the bodies of responses that the handler does not read.")
           {:ol.busker.client/error :too-many-calls
            :scope scope
            :max max}))

(defn- register!
  [^Registry registry ^ClientCall call]
  (.put ^HashMap (:calls registry) (:id call) call)
  (let [^ConcurrentHashMap by-request (:by-request registry)
        ^ConcurrentLinkedQueue calls (or (.get by-request (:request-seq call))
                                         (let [calls (ConcurrentLinkedQueue.)]
                                           (.put by-request (:request-seq call) calls)
                                           calls))]
    (.add calls call)))

(defn- release-parent-upload!
  [call]
  (when-let [release! (get-in call [:request :parent-upload :release-native!])]
    (release!)))

(defn start!
  "Starts `call` for the request whose native context is `req-ctx-ptr`, or
  fails it when the call was closed, the request ended (nil), or a limit is
  reached."
  [^Registry registry ^ClientCall call req-ctx-ptr]
  (release-finished! registry)
  (let [^ConcurrentLinkedQueue siblings (.get ^ConcurrentHashMap (:by-request registry) (:request-seq call))]
    (cond
      (.get ^AtomicBoolean (:closed?_ call))
      (do (release-parent-upload! call)
          (settle! call (or (.get ^AtomicReference (:terminal-error_ call))
                            (call-failure call "closed")))
          (.set ^AtomicReference (:phase_ call) :released))

      (nil? req-ctx-ptr)
      (settle! call (refusal call :request-ended))

      (and siblings (>= (.size siblings) (long max-calls-per-request)))
      (do (release-parent-upload! call)
          (settle! call (limit-error :request max-calls-per-request)))

      (>= (.size ^HashMap (:calls registry)) (long max-calls-per-worker))
      (do (release-parent-upload! call)
          (settle! call (limit-error :worker max-calls-per-worker)))

      :else
      (do
        (.set ^AtomicReference (:phase_ call) :started)
        ;; Registered first: a connection that fails at once reports before
        ;; the start returns.
        (register! registry call)
        (let [[ptr status] (try
                             (native-client/start! req-ctx-ptr (:callbacks-ptr registry)
                                                   (:id call) (:request call))
                             (catch Throwable t
                               (release-parent-upload! call)
                               (release! registry call)
                               (settle! call t)
                               [nil nil]))]
          (cond
            ptr (.set ^AtomicReference (:native_ call) ptr)
            status (do (when-not (contains? #{:upload-refused :request-ended} status)
                         (release-parent-upload! call))
                       (release! registry call)
                       (settle! call (refusal call status)))))
        (release-finished! registry)))))

(defn read!
  "Asks the shim for the next body answer of `call`, which completes `read`."
  [^Registry registry ^ClientCall call ^CompletableFuture read]
  (let [terminal-error (.get ^AtomicReference (:terminal-error_ call))]
    (cond
      (some? terminal-error)
      (.completeExceptionally read terminal-error)

      (.get ^AtomicBoolean (:closed?_ call))
      (.completeExceptionally read (call-failure call "closed"))

      :else
      (if-let [ptr (when (identical? :started (.get ^AtomicReference (:phase_ call)))
                     (.get ^AtomicReference (:native_ call)))]
        (if (.compareAndSet ^AtomicReference (:read_ call) nil read)
          (do
            (native-client/read! ptr)
            (release-finished! registry))
          (.completeExceptionally read (IllegalStateException. "Another read is already in progress")))
        (.completeExceptionally read (or (.get ^AtomicReference (:terminal-error_ call))
                                         (call-failure call "ended")))))))

(defn write!
  "Writes the first `len` of `bytes` to the request body of `call`, and ends
  the body when `end?` is true. Skips the write when the call or its upload
  stopped. The shim refuses a write only after the native call ended, and
  that end settles the call, so a refusal only stops the upload. A write
  that the shim cannot take fails the call."
  [^Registry registry ^ClientCall call bytes len end?]
  (when-let [ptr (when (and (identical? :started (.get ^AtomicReference (:phase_ call)))
                            (uploading? call))
                   (.get ^AtomicReference (:native_ call)))]
    (case (native-client/write! ptr bytes len end?)
      :ok nil
      :upload-refused (stop-upload! call)
      (do (.compareAndSet ^AtomicReference (:terminal-error_ call) nil
                          (call-failure call "failed: a request body write failed"))
          (close! registry call))))
  (release-finished! registry))

(defn start-shortcut!
  "Sends the response of request `req` with the response body of `call`,
  which the shim streams from the upstream to the client. `head` has the
  `:status`, the `:headers` pairs, the `:content-length` (-1 when unknown),
  the `:compress-hint` and `:suppress-body?` of the response. A call that
  ended before makes the response fail after its head, unless it has no
  body. The call stays until its request ends, because the response uses
  it."
  [req ^ClientCall call {:keys [status headers content-length compress-hint suppress-body?]}]
  (let [registry (:registry call)
        ptr (when (identical? :started (.get ^AtomicReference (:phase_ call)))
              (.get ^AtomicReference (:native_ call)))]
    (when (or suppress-body? (nil? ptr))
      (stop-upload! call))
    (with-open [arena (ffi/confined-arena)]
      (native-client/shortcut! (:req-ctx-ptr req) ptr status
                               (response-head/headers-segment headers arena) (count headers)
                               content-length compress-hint suppress-body?))
    (release-finished! registry)))

(defn release-request!
  "Settles and frees the calls of request `request-seq`, whose native cleanup
  already cancelled them. Runs when the worker retires the request."
  [^Registry registry request-seq]
  (when-let [^ConcurrentLinkedQueue calls (.get ^ConcurrentHashMap (:by-request registry) request-seq)]
    (doseq [call (vec calls)]
      (.compareAndSet ^AtomicReference (:consumption_ call) :unclaimed :closed)
      (settle! call (call-failure call "failed: its request ended"))
      (release! registry call))))

(defn fail-all!
  "Settles every call of `registry` after the worker failed with `cause`. The
  native calls stay, as the worker's context does."
  [^Registry registry ^Throwable cause]
  (doseq [call (vec (.values ^HashMap (:calls registry)))]
    (settle! call (call-failure call "failed: its worker failed" cause))))

(defn finish-registry!
  "Settles the calls left after the worker stopped. A worker releases its
  context only when it holds no call, so no native call is left to free."
  [^Registry registry]
  (doseq [call (vec (.values ^HashMap (:calls registry)))]
    (settle! call (call-failure call "failed: its worker stopped")))
  (.clear ^HashMap (:calls registry))
  (.clear ^ConcurrentHashMap (:by-request registry))
  (.clear ^ArrayList (:finished registry))
  (.clear ^ConcurrentLinkedQueue (:pending-closes registry)))

(defn discard!
  "Settles the call of a client mailbox `command` that the worker dropped
  because it stopped."
  [[op call read]]
  (let [cause (call-failure call "failed: its worker stopped")]
    (case op
      (:h2o/client-start :h2o/client-write) (settle! call cause)
      :h2o/client-read (.completeExceptionally ^CompletableFuture read cause)
      nil)))

;;; Handler side

(defn new-call
  "Returns a client call of request `request-seq` of the dispatch module
  `module-id` on `worker`, with the encoded `request`."
  [worker ^Registry registry module-id request-seq request]
  (->ClientCall worker registry module-id request-seq
                (.incrementAndGet ^AtomicLong (:next-id registry))
                request (CompletableFuture.) (AtomicReference.) (AtomicReference.)
                (AtomicReference. :new) (AtomicBoolean. false) (AtomicReference.)
                (when-let [{:keys [stream length]} (:upload request)]
                  (->Upload stream length (Semaphore. 0)
                            (AtomicBoolean. false) (AtomicBoolean. false)
                            (AtomicReference.)))
                (AtomicReference. :unclaimed)))

(def ^:private upload-chunk-max 65536)

(defn- upload-failure
  ^IOException [call message]
  (call-failure call (str "failed: its request body " message)))

(defn- read-chunk
  "Reads at most `n` bytes of `in`. Returns `[bytes len]`, or nil at the end
  of `in`."
  [call ^InputStream in ^long n]
  (let [buf (byte-array n)
        len (.read in buf 0 n)]
    (cond
      (neg? len) nil
      (pos? len) [buf len]
      :else (throw (upload-failure call "stream read 0 bytes")))))

(defn- send-upload!
  "Sends the request body of `call` from its stream, one chunk per write
  credit. With a declared length, sends exactly that many bytes. Before the
  last byte goes, reads once more to check that the stream ends there, so
  that a longer stream never reaches the upstream whole."
  [^ClientCall call]
  (let [^Upload upload (:upload call)
        ^InputStream in (:stream upload)
        ^AtomicBoolean stopped?_ (:stopped?_ upload)
        length (:length upload)]
    (loop [sent 0]
      (when-not (.get stopped?_)
        (let [want (if length (min upload-chunk-max (- (long length) sent)) upload-chunk-max)
              [buf len] (when (pos? want) (read-chunk call in want))]
          (when-not (.get stopped?_)
            (let [sent (+ sent (long (or len 0)))
                  end? (if length
                         (= sent (long length))
                         (nil? buf))]
              (when (and length (nil? buf) (not end?))
                (throw (upload-failure call (str "ended after " sent " of its " length " bytes"))))
              (when (and length end? (not (neg? (.read in))))
                (throw (upload-failure call (str "is longer than its content-length of " length))))
              (when-not (.get stopped?_)
                (.acquire ^Semaphore (:credits upload))
                (when-not (.get stopped?_)
                  (send! call [:h2o/client-write call buf (or len 0) end?])
                  (when-not end?
                    (recur sent)))))))))))

(defn- run-upload!
  "Runs the upload of `call` on the current thread and closes its stream.
  A failure of the stream fails the call, and a stop ends the upload
  quietly."
  [^ClientCall call]
  (let [^Upload upload (:upload call)
        ^AtomicBoolean stopped?_ (:stopped?_ upload)
        ^AtomicReference thread_ (:thread_ upload)
        me (Thread/currentThread)]
    (try
      (.set thread_ me)
      (when-not (.get stopped?_)
        (try
          (send-upload! call)
          (catch Throwable t
            (when-not (.get stopped?_)
              (.compareAndSet ^AtomicReference (:terminal-error_ call) nil
                              (if (instance? IOException t)
                                t
                                (call-failure call "failed: its request body stream failed" t)))
              (close-call! call)))))
      (finally
        (.set thread_ nil)
        (Thread/interrupted)
        (close-stream-once! upload)
        (when (zero? (.decrementAndGet ^AtomicInteger (:active-uploads (:registry call))))
          (try (p/wake (:worker call)) (catch Throwable _ nil)))))))

(defn await-head!
  "Posts `call` to its worker, starts its upload, and parks until its
  response head. Returns the Ring response, or throws the failure of the
  call."
  [^ClientCall call]
  (when (:upload call)
    (let [^AtomicInteger active (:active-uploads (:registry call))]
      (.incrementAndGet active)
      (try
        (.start (.name (Thread/ofVirtual) "busker-client-upload")
                ^Runnable #(run-upload! call))
        (catch Throwable t
          (.decrementAndGet active)
          (throw t)))))
  (try
    (send! call [:h2o/client-start call])
    (.get ^CompletableFuture (:head call))
    (catch ExecutionException e
      (throw (unwrap e)))
    (catch InterruptedException e
      (close-call! call)
      (throw e))
    (catch IOException e
      (stop-upload! call)
      (throw e))))

(defn shortcut-call
  "Returns the call whose response body is `body` when it is a call of
  request `request-seq` of the dispatch module `module-id` on `worker`, else
  nil."
  [body worker module-id request-seq]
  (when (instance? UpstreamBody body)
    (let [^ClientCall call (.call ^UpstreamBody body)]
      (when (and (identical? worker (:worker call))
                 (= module-id (:module-id call))
                 (= request-seq (:request-seq call)))
        call))))

(defn claim-shortcut!
  "Claims the response body of `call` for the shortcut. Returns false when
  the handler read the body. Throws an IOException when it is closed."
  [^ClientCall call]
  (let [^AtomicReference consumption (:consumption_ call)]
    (loop []
      (case (.get consumption)
        :unclaimed (or (.compareAndSet consumption :unclaimed :shortcut) (recur))
        :closed (throw (IOException. "The response body is closed"))
        false))))

(defn abandon-shortcut!
  "Closes the body of `call` after its shortcut did not start."
  [^ClientCall call]
  (.set ^AtomicReference (:consumption_ call) :closed)
  (close-call! call))

(defn sweep!
  "Closes the calls of request `request-seq` whose response bodies nothing
  took, so that their upstream connections and call slots go at once rather
  than at the end of the request. Call it when the response no longer runs
  handler code, which could still read them. Never blocks."
  [^Registry registry request-seq]
  (when-let [^ConcurrentLinkedQueue calls (.get ^ConcurrentHashMap (:by-request registry) request-seq)]
    (doseq [call calls]
      (when (.compareAndSet ^AtomicReference (:consumption_ call) :unclaimed :closed)
        (close-call! call)))))

(defn content-length
  "Returns the decoded Content-Length of the response whose body is `body`,
  or nil when it is unknown or `body` is not an [[UpstreamBody]]."
  [body]
  (when (instance? UpstreamBody body)
    (.contentLength ^UpstreamBody body)))
