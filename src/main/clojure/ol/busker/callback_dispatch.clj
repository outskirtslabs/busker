(ns ^:no-doc ol.busker.callback-dispatch
  "Maps native callback identities to live requests and response emitters.

  Key functions register and retire request entries, allocate callback identities, and dispatch
  native body, proceed, and stop callbacks. Each dispatch also holds the
  client call registry of its worker, and retiring a request frees the
  client calls of that request.

  ## Related Namespaces

  - [[ol.busker.generation]] creates dispatch tables.
  - [[ol.busker.response]] handles response callbacks."
  (:require
   [babashka.ffi :as ffi]
   [ol.busker.client-call :as client-call]
   [ol.busker.response :as response]
   [ol.busker.response-queue :as response-queue]
   [taoensso.trove :as trove])
  (:import
   [java.io InputStream]
   [java.lang Thread]
   [java.util HashMap]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicLong AtomicReference]
   [ol.busker.response H2OResponseEmitter]))

(set! *warn-on-reflection* true)

(defonce ^:private next-module-id_ (AtomicLong. 0))

(defrecord CallbackDispatch
           [^long module-id
            ^AtomicLong next-request-seq_
            ^AtomicReference phase_
            ^AtomicReference thread_
            ^HashMap entries
            ^ConcurrentHashMap streaming-work
            counters
            body-callback
            proceed-callback
            stop-callback
            body-callback-ptr
            proceed-callback-ptr
            stop-callback-ptr
            callback-pointers
            client-calls])

(defn- increment!
  [dispatch counter]
  (.incrementAndGet ^AtomicLong (get (:counters dispatch) counter)))

(defn- next-positive!
  [^AtomicLong counter label]
  (loop []
    (let [current (.get counter)]
      (when (= Long/MAX_VALUE current)
        (throw (ex-info "Callback dispatch identity space exhausted"
                        {:identity label})))
      (let [next (inc current)]
        (if (.compareAndSet counter current next)
          next
          (recur))))))

(defn- callback-phase?
  [dispatch]
  (contains? #{:accepting :quiescing} (.get ^AtomicReference (:phase_ dispatch))))

(defn- worker-thread?
  [dispatch]
  (identical? (Thread/currentThread) (.get ^AtomicReference (:thread_ dispatch))))

(defn- live-entry
  [dispatch module-id request-seq]
  (cond
    (not (callback-phase? dispatch))
    (do
      (increment! dispatch :late)
      nil)

    (not (worker-thread? dispatch))
    (do
      (increment! dispatch :wrong-thread)
      nil)

    (or (not= (:module-id dispatch) module-id)
        (not (pos? request-seq)))
    (do
      (increment! dispatch :malformed)
      nil)

    :else
    (or (.get ^HashMap (:entries dispatch) request-seq)
        (do
          (increment! dispatch :late)
          nil))))

(defn entry
  "Returns the live request entry for `module-id` and `request-seq`, if any."
  [dispatch module-id request-seq]
  (live-entry dispatch module-id request-seq))

(defn- close-entry!
  [[req emitter] cleanup?]
  (try
    (when-some [^InputStream input-stream (-> req :write-req :input-stream)]
      (.close input-stream))
    (catch Throwable t
      (try (trove/log! {:level :error :id ::input-close-failed :error t})
           (catch Throwable _ nil)))
    (finally
      (when emitter
        (try
          (response/stop-emitter emitter)
          (finally
            (when cleanup?
              (when-let [writer (response/writer-if-created emitter)]
                (response-queue/on-cleanup writer)))))))))

(defn fail-responses!
  "Settles live responses and client calls after worker failure without
  releasing native sends or native client calls."
  [dispatch cause]
  (client-call/fail-all! (:client-calls dispatch) cause)
  (doseq [[_ emitter :as entry] (vec (.values ^HashMap (:entries dispatch)))]
    (try
      (try
        (when-let [writer (response/writer-if-created emitter)]
          (response-queue/fail! writer cause))
        (finally (close-entry! entry false)))
      (catch Throwable t
        (try (trove/log! {:level :error :id ::response-failure-cleanup :error t})
             (catch Throwable _ nil))))))

(defn callback-fault!
  "Counts a failure of a native callback in `dispatch`, when there is one, and
  logs it under `id`. Never throws, since the callback returns to native code."
  [dispatch id ^Throwable t]
  (try
    (when (instance? InterruptedException t)
      (.interrupt (Thread/currentThread)))
    (when dispatch (increment! dispatch :callback-fault))
    (trove/log! {:level :error :id id :error t})
    (catch Throwable _ nil)))

(defn- body-callback!
  "Delivers one request body chunk. Returns 0 when it was delivered; otherwise
  the request body has failed and the shim ends the request."
  [dispatch module-id request-seq chunk-seg chunk-len is-last]
  (let [write-req_ (volatile! nil)]
    (try
      (if-let [[req _] (live-entry dispatch module-id request-seq)]
        (if-let [write-chunk (:write-chunk (vreset! write-req_ (:write-req req)))]
          (do
            (write-chunk
             (when-not (ffi/null? chunk-seg)
               (if (zero? chunk-len)
                 (byte-array 0)
                 (ffi/read-array (ffi/reinterpret chunk-seg (long chunk-len))
                                 :byte (long chunk-len))))
             (= 1 is-last))
            0)
          (do (increment! dispatch :malformed) 1))
        1)
      (catch Throwable t
        (callback-fault! dispatch ::body-callback-failed t)
        (try
          (when-let [fail! (:fail! @write-req_)] (fail! t))
          (catch Throwable _ nil))
        1))))

(defn- proceed-callback!
  [dispatch module-id request-seq]
  (try
    (when-let [[_ ^H2OResponseEmitter emitter] (live-entry dispatch module-id request-seq)]
      (when-let [writer (response/writer-if-created emitter)]
        (response-queue/on-proceed writer)))
    (catch Throwable t
      (callback-fault! dispatch ::proceed-callback-failed t))))

(defn- stop-callback!
  [dispatch module-id request-seq reason]
  (try
    (when-let [[_ ^H2OResponseEmitter emitter] (live-entry dispatch module-id request-seq)]
      (try
        (when-let [writer (response/writer-if-created emitter)]
          (response-queue/on-stop writer reason))
        (finally (response/stop-emitter emitter))))
    (catch Throwable t
      (callback-fault! dispatch ::stop-callback-failed t))))

(defn create
  "Creates a worker-affine callback dispatcher in `arena`."
  [arena]
  (let [module-id (next-positive! next-module-id_ :module)
        phase_ (AtomicReference. :initializing)
        thread_ (AtomicReference.)
        entries (HashMap. 100)
        counters {:malformed     (AtomicLong.)
                  :late          (AtomicLong.)
                  :wrong-thread  (AtomicLong.)
                  :callback-fault (AtomicLong.)
                  :duplicate      (AtomicLong.)
                  :retired        (AtomicLong.)
                  :forced         (AtomicLong.)}
        dispatch (->CallbackDispatch module-id
                                     (AtomicLong. 0)
                                     phase_
                                     thread_
                                     entries
                                     (ConcurrentHashMap.)
                                     counters
                                     nil nil nil nil nil nil nil
                                     (client-call/create-registry arena))
        body-callback (partial body-callback! dispatch)
        proceed-callback (partial proceed-callback! dispatch)
        stop-callback (partial stop-callback! dispatch)
        body-callback-ptr
        (ffi/callback arena body-callback
                      [:long :long :pointer :long :int] :int)
        proceed-callback-ptr
        (ffi/callback arena proceed-callback [:long :long] :void)
        stop-callback-ptr
        (ffi/callback arena stop-callback [:long :long :int] :void)
        callback-pointers {:body body-callback-ptr
                           :proceed proceed-callback-ptr
                           :stop stop-callback-ptr}]
    (assoc dispatch
           :body-callback body-callback
           :proceed-callback proceed-callback
           :stop-callback stop-callback
           :body-callback-ptr body-callback-ptr
           :proceed-callback-ptr proceed-callback-ptr
           :stop-callback-ptr stop-callback-ptr
           :callback-pointers callback-pointers)))

(defn bind-thread!
  "Binds `dispatch` to its event-loop `thread`."
  [dispatch ^Thread thread]
  (when-not (.compareAndSet ^AtomicReference (:phase_ dispatch) :initializing :accepting)
    (throw (ex-info "Callback dispatch module cannot bind its worker thread"
                    {:phase (.get ^AtomicReference (:phase_ dispatch))})))
  (.set ^AtomicReference (:thread_ dispatch) thread)
  dispatch)

(defn begin-drain!
  "Stops new dispatch registration while admitted requests continue to run."
  [dispatch]
  (.compareAndSet ^AtomicReference (:phase_ dispatch) :accepting :quiescing)
  dispatch)

(defn callback-pointers
  "Returns the stable callback pointers for `dispatch`."
  [dispatch]
  (:callback-pointers dispatch))

(defn allocate-identity!
  "Allocates a nonrepeating request sequence for the current worker. The request's
  dispatch identity is the module id of `dispatch` and that sequence."
  [dispatch]
  (when-not (and (= :accepting (.get ^AtomicReference (:phase_ dispatch)))
                 (worker-thread? dispatch))
    (throw (ex-info "Callback dispatch module cannot allocate this request identity"
                    {:phase (.get ^AtomicReference (:phase_ dispatch))})))
  (next-positive! ^AtomicLong (:next-request-seq_ dispatch) :request))

(defn register!
  "Registers `req` and `emitter` under `module-id` and `request-seq` and returns nil."
  [dispatch module-id request-seq req emitter]
  (when-not (and (= :accepting (.get ^AtomicReference (:phase_ dispatch)))
                 (worker-thread? dispatch)
                 (= (:module-id dispatch) module-id)
                 (pos? request-seq))
    (throw (ex-info "Callback dispatch module cannot register this request"
                    {:module-id module-id
                     :request-seq request-seq
                     :phase (.get ^AtomicReference (:phase_ dispatch))})))
  (let [previous (.put ^HashMap (:entries dispatch) request-seq [req emitter])]
    (when previous
      (.put ^HashMap (:entries dispatch) request-seq previous)
      (throw (ex-info "Callback dispatch request identity collision"
                      {:module-id module-id
                       :request-seq request-seq})))
    nil))

(defn retire!
  "Removes and closes the entry identified by `module-id` and `request-seq`."
  [dispatch module-id request-seq]
  (when-not (worker-thread? dispatch)
    (increment! dispatch :wrong-thread)
    (throw (ex-info "Callback dispatch retirement ran on the wrong thread"
                    {:module-id module-id
                     :request-seq request-seq})))
  (if (or (not= (:module-id dispatch) module-id)
          (not (pos? request-seq)))
    (increment! dispatch :malformed)
    (if-let [entry (.remove ^HashMap (:entries dispatch) request-seq)]
      (try
        (close-entry! entry true)
        (finally
          (client-call/release-request! (:client-calls dispatch) request-seq)
          (increment! dispatch :retired)))
      (increment! dispatch :duplicate))))

(defn pending-response-work?
  "Returns true when a tracked response can run without native progress."
  [dispatch]
  (boolean (some response-queue/runnable?
                 (.values ^ConcurrentHashMap (:streaming-work dispatch)))))

(defn drain-responses!
  "Visits tracked responses once; native wait and unflushed data do not poll.
  Returns true when any response handed output to H2O."
  [dispatch]
  (reduce (fn [sent? writer] (or (true? (response-queue/send-vecs writer)) sent?))
          false
          (.values ^ConcurrentHashMap (:streaming-work dispatch))))

(defn finish!
  "Closes any unexpected entries after the worker has stopped."
  [dispatch]
  (let [entries ^HashMap (:entries dispatch)]
    (when-not (.isEmpty entries)
      (increment! dispatch :forced)
      (doseq [entry (vec (.values entries))]
        (close-entry! entry false))
      (.clear entries))
    (client-call/finish-registry! (:client-calls dispatch))
    (.set ^AtomicReference (:phase_ dispatch) :closed)
    dispatch))

(defn no-live-entries?
  "Returns true when `dispatch` has no live request entries."
  [dispatch]
  (.isEmpty ^HashMap (:entries dispatch)))

(defn release-finished-client-calls!
  "Frees the native calls of the finished client calls of `dispatch`. Call it
  on the worker thread outside every native callback."
  [dispatch]
  (client-call/release-finished! (:client-calls dispatch)))

(defn no-client-calls?
  "Returns true when the worker of `dispatch` holds no client call. Read it
  on the worker thread, or after the worker thread ended."
  [dispatch]
  (client-call/idle? (:client-calls dispatch)))

(defn diagnostics
  "Returns callback-dispatch diagnostic counters."
  [dispatch]
  (into {}
        (map (fn [[k ^AtomicLong counter]] [k (.get counter)]))
        (:counters dispatch)))
