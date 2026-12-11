(ns ^:no-doc ol.busker.generation
  "Starts, drains, reloads, and stops one native server generation.

  [[ol.busker.lifecycle.generation]] decides each lifecycle step, and
  [[ol.busker.generation.effects]] acquires and releases each native
  resource. This namespace runs the steps: [[start!]] and [[stop!]] are the
  same loop. It also runs the worker loop, which releases the resources of a
  worker when it drains. Lifecycle allocation and disposal run on platform
  threads. Handlers and close callbacks use virtual executors.

  Each worker receives `:fixed-response-slots` fixed-response slots and a separate shared streaming
  arena of 256 * `:output-buffer-size` bytes (8 MiB at the default size).
  Graceful draining leaves admitted responses usable. Receiver admission closes
  before retirement, but entered producers and native sends keep storage valid
  until publication, discard or cleanup. A worker thread still alive at the
  timeout, or a failed worker that left connections, blocks or responses,
  makes retirement report failure and keep the generation rather than free
  live data. A failed worker whose thread has ended and left none of these is
  released by the stopping thread.

  A start that fails releases what it acquired by the rules of a stop, and
  throws its first error.

  ## Related Namespaces

  - [[ol.busker.runtime]] selects active generations.
  - [[ol.busker.evloop]] runs worker threads."
  (:require
   [babashka.ffi :as mem]
   [clojure.string :as str]
   [ol.busker.buffer-pool :as bp]
   [ol.busker.callback-dispatch :as callback-dispatch]
   [ol.busker.clave-adapter :as clave-adapter]
   [ol.busker.client-call :as client-call]
   [ol.busker.config :as config]
   [ol.busker.evloop :as evloop]
   [ol.busker.fixed-final :as fixed-final]
   [ol.busker.generation.accept :as accept]
   [ol.busker.generation.effects :as effects]
   [ol.busker.internal.protocols :as p]
   [ol.busker.lifecycle.generation :as gen]
   [ol.busker.listen :as listen]
   [ol.busker.native :as h2o]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.native.route-path :as route-path]
   [ol.busker.request :as request]
   [ol.busker.request-dispatch :as request-dispatch]
   [ol.busker.response-queue :as rq]
   [ol.busker.route-metrics :as route-metrics]
   [ol.busker.tickets :as tickets]
   [ol.busker.worker-context :as worker-context]
   [ol.busker.worker-mailbox :as mailbox]
   [taoensso.trove :as trove])
  (:import
   [java.util.concurrent ExecutorService Executors TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean AtomicLong AtomicLongArray AtomicReference
    AtomicReferenceArray]))

(set! *warn-on-reflection* true)

(defn- new-request-executor ^ExecutorService []
  (Executors/newVirtualThreadPerTaskExecutor))

(defonce ^:private failed-retirements_ (atom []))

(defn- retain-failed-retirement!
  [generation error]
  (swap! failed-retirements_ (fn [retirements]
                               (cond-> retirements
                                 (not-any? #(identical? generation %) retirements)
                                 (conj generation))))
  (try
    (trove/log! {:level :error
                 :id ::callback-retirement-failed
                 :error error
                 :data {:generation-id (::generation-id generation)}})
    (catch Throwable _ nil)))

(defn- remove-failed-retirement!
  [generation]
  (swap! failed-retirements_
         (fn [retirements]
           (vec (remove #(identical? generation %) retirements)))))

(defn- with-live-request
  [module-id request-seq f]
  (when-let [worker (worker-context/get-current-worker)]
    (when-let [[req _] (callback-dispatch/entry (:callback-dispatch worker)
                                                module-id request-seq)]
      (f req))))

(defn- fail-current-worker!
  [cause]
  (when-let [worker (worker-context/get-current-worker)]
    (when-let [fail (:on-native-failure! worker)]
      (try
        (fail worker cause)
        (catch Throwable _ nil)))))

(defn- discard-native-slots!
  [ctx-ptr proxies headers global-proxy?]
  (let [first-err_ (volatile! nil)
        try-discard! (fn [f]
                       (try
                         (f)
                         (catch Throwable dt
                           (when (nil? @first-err_)
                             (vreset! first-err_ dt)))))]
    (when global-proxy?
      (try-discard! #(native-proxy/global-worker-discard! ctx-ptr)))
    (doseq [f headers]
      (try-discard! #(route-path/headers-worker-discard! ctx-ptr f)))
    (doseq [h proxies]
      (try-discard! #(native-proxy/worker-discard! ctx-ptr h)))
    (when-let [dt @first-err_]
      (fail-current-worker! dt))
    @first-err_))

(defn evloop-msg-processor
  [op args]
  (case op
    :h2o/proceed-request
    (let [[module-id request-seq] args]
      (with-live-request module-id request-seq
        (fn [req]
          (h2o/proceed-req (:req-ctx-ptr req)))))

    :h2o/start-body-read
    (let [[module-id request-seq] args]
      (with-live-request module-id request-seq request/start-body-read!))

    :h2o/proxy-forward
    (let [[module-id request-seq forward] args]
      (with-live-request module-id request-seq #(request/forward! % forward)))

    :h2o/output
    (let [[module-id request-seq st record] args
          worker (worker-context/get-current-worker)]
      (if (and worker (callback-dispatch/entry (:callback-dispatch worker)
                                               module-id request-seq))
        (rq/consume-record! st record)
        (rq/discard-record! st record)))

    :h2o/client-start
    (let [[call] args
          dispatch (:callback-dispatch (worker-context/get-current-worker))
          [req _] (callback-dispatch/entry dispatch (:module-id call) (:request-seq call))]
      (client-call/start! (:client-calls dispatch) call (:req-ctx-ptr req)))

    :h2o/client-read
    (let [[call answer] args]
      (client-call/read! (:registry call) call answer))

    :h2o/client-write
    (let [[call bytes len end?] args]
      (client-call/write! (:registry call) call bytes len end?))

    :h2o/respond-shortcut
    (let [[module-id request-seq call head] args]
      (with-live-request module-id request-seq #(client-call/start-shortcut! % call head)))

    :h2o/native-prepare
    (let [[ctx-ptr {:keys [proxies headers global-proxy]} result_] args
          prepared-proxies_ (volatile! [])
          prepared-headers_ (volatile! [])
          prepared-global?_ (volatile! false)
          discard-prepared! #(discard-native-slots! ctx-ptr
                                                    @prepared-proxies_
                                                    @prepared-headers_
                                                    @prepared-global?_)]
      (try
        (let [proxy-st (loop [[[handler-ptr desc-ptr] & more] proxies]
                         (if-not handler-ptr
                           :ok
                           (let [st (native-proxy/worker-prepare! ctx-ptr handler-ptr desc-ptr)]
                             (if (= :ok st)
                               (do (vswap! prepared-proxies_ conj handler-ptr)
                                   (recur more))
                               st))))
              headers-st (if (= :ok proxy-st)
                           (loop [[[filter-ptr desc-ptr] & more] headers]
                             (if-not filter-ptr
                               :ok
                               (let [st (route-path/headers-worker-prepare! ctx-ptr filter-ptr desc-ptr)]
                                 (if (= :ok st)
                                   (do (vswap! prepared-headers_ conj filter-ptr)
                                       (recur more))
                                   st))))
                           proxy-st)
              final-st (if (and (= :ok headers-st) global-proxy)
                         (let [st (native-proxy/global-worker-prepare! ctx-ptr global-proxy)]
                           (when (= :ok st)
                             (vreset! prepared-global?_ true))
                           st)
                         headers-st)]
          (if (= :ok final-st)
            (deliver result_ {:status :ok})
            (if-let [discard-err (discard-prepared!)]
              (deliver result_ {:status :error :error discard-err})
              (deliver result_ {:status final-st}))))
        (catch Throwable t
          (let [discard-err (discard-prepared!)]
            (when (and discard-err (not (identical? discard-err t)))
              (.addSuppressed t discard-err))
            (deliver result_ {:status :error :error t})))))

    :h2o/native-publish
    (let [[ctx-ptr {:keys [proxies headers global-proxy?]} result_] args]
      (try
        (doseq [h proxies]
          (native-proxy/worker-publish! ctx-ptr h))
        (doseq [f headers]
          (route-path/headers-worker-publish! ctx-ptr f))
        (when global-proxy?
          (native-proxy/global-worker-publish! ctx-ptr))
        (deliver result_ {:status :ok})
        (catch Throwable t
          (fail-current-worker! t)
          (deliver result_ {:status :error :error t}))))

    :h2o/native-discard
    (let [[ctx-ptr {:keys [proxies headers global-proxy?]} result_] args]
      (if-let [t (discard-native-slots! ctx-ptr proxies headers global-proxy?)]
        (deliver result_ {:status :error :error t})
        (deliver result_ {:status :ok})))
    nil))

;;; Worker

(defn- has-active-http3-connections?
  [http3-ctx]
  (and http3-ctx
       (not (mem/null? http3-ctx))
       (pos? (h2o/http3-num-connections http3-ctx))))

(defn- all-connections-drained?
  "Returns true when the worker at `worker-idx` holds no connection. It does not
  wait for the connections of other workers, which a failed worker never closes."
  [ctx-ptr http3-ctxs ^AtomicLongArray counts worker-idx]
  (and (zero? (h2o/context-get-active-conns ctx-ptr))
       (zero? (h2o/context-get-shutdown-conns ctx-ptr))
       (zero? (.get counts (int worker-idx)))
       (not-any? has-active-http3-connections? http3-ctxs)))

(defn- response-exchange-drained?
  [worker]
  (let [receiver_ (:response-receiver_ worker)
        receiver (when receiver_ (.get ^AtomicReference receiver_))]
    (or (nil? receiver)
        (mem/null? receiver)
        (zero? (h2o/mt-response-pending receiver)))))

(defn- worker-native-failure! [worker cause]
  (when (and (.compareAndSet ^AtomicReference (:native-failure_ worker) nil cause)
             (not (identical? cause (.get ^AtomicReference (:termination-cause_ worker)))))
    (accept/log-callback-failure! ::worker-failed cause))
  (.set ^AtomicBoolean (:accepting?_ worker) false)
  (.set ^AtomicBoolean (:running?_ worker) false)
  (mailbox/close! (:mailbox worker))
  (effects/close-response-receiver-admission! worker)
  (callback-dispatch/fail-responses! (:callback-dispatch worker) cause)
  (when-let [pool (:stream-pool worker)]
    (bp/wake-all! pool)))

(defn- worker-drained?
  "Returns true when the worker of `state` holds no connection, response,
  command, block, callback entry or client call. Call it on the worker
  thread."
  [worker {:keys [ctx-ptr http3-ctxs worker-connection-counts worker-idx]}]
  (and (all-connections-drained? ctx-ptr http3-ctxs worker-connection-counts worker-idx)
       (response-exchange-drained? worker)
       (not (mailbox/pending? (:mailbox worker)))
       (zero? (bp/checked-out (:stream-pool worker)))
       (callback-dispatch/no-live-entries? (:callback-dispatch worker))
       (callback-dispatch/no-client-calls? (:callback-dispatch worker))))

(def ^:private unstarted-status {:stage :unstarted})
(def ^:private serving-status {:stage :serving})

(defn- publish-status!
  "Sets the status of the worker of `state` and delivers the stopped-accepting
  promise of the generation once every worker failed or closed its
  listeners. Only the worker thread calls it."
  [{:keys [^AtomicReferenceArray statuses worker-idx stopped-accepting_]} status]
  (.set statuses (int worker-idx) status)
  (when (every? #(let [status (.get statuses (int %))]
                   (or (some? (:failure status))
                       (= :released (get-in status [:nodes :listeners]))))
                (range (.length statuses)))
    (deliver stopped-accepting_ true)))

(defn- withdraw-http3-worker!
  "Stops other workers from sending new HTTP/3 connections to this worker,
  unless its `status` shows its HTTP/3 contexts released. Call it on the
  worker thread."
  [status http3-ctxs]
  (when (contains? #{nil :acquired} (get-in status [:nodes :h3]))
    (run! h2o/http3-withdraw-worker http3-ctxs)))

(defn- release-node
  "Releases the node of `kind` with `x`, see [[effects/table]]. Returns
  `:not-yet` while the node is in use, else `:ok`."
  [effects x kind timeout-ns]
  (if (identical? :not-yet ((:release (effects kind)) x timeout-ns))
    :not-yet
    :ok))

(defn- published-statuses
  [^AtomicReferenceArray statuses]
  (mapv #(.get statuses (int %)) (range (.length statuses))))

(defn- release-worker-nodes!
  "Releases, on the worker thread, each node of `worker` that the core lets it
  release now. Publishes the node as `:unfinished` before each release and its
  new state after it. The release itself cannot skip the second publish,
  because its throws are caught. The first publish covers an `Error`, for
  example a `StackOverflowError`, between the end of the release and the
  second publish: the thread then ends with the node `:unfinished`, and the
  stopping thread does not release it again. A released context wakes the
  other workers, because the next worker in [[gen/context-turn?]] waits for
  it. Returns the last status. Stops at a release that returns not yet, and
  throws the error of a release that threw, which fails the worker."
  [worker {:keys [statuses worker-idx accepting-workers] :as state}]
  (let [handles (assoc state :worker worker)]
    (loop []
      (let [published (published-statuses statuses)
            status (nth published worker-idx)]
        (if-let [kind (gen/worker-release published worker-idx)]
          (let [_ (publish-status! state (assoc-in status [:nodes kind] :unfinished))
                outcome (try
                          (release-node (or (:node-effects state) effects/table)
                                        handles kind 0)
                          (catch Throwable t {:error t}))
                status (assoc-in status [:nodes kind] (gen/release-state outcome))]
            (publish-status! state status)
            (when (identical? :context kind)
              (accept/wake-other-workers! accepting-workers worker-idx))
            (cond
              (:error outcome) (throw (:error outcome))
              (= :not-yet outcome) status
              :else (recur)))
          status)))))

(defn- begin-drain!
  "Stops the worker reading its listeners, closes them and asks H2O to close
  its connections. Returns the stage `:draining`."
  [worker {:keys [listener-socks http3-ctxs loop-ptr ctx-ptr ^AtomicReferenceArray statuses
                  worker-idx]
           :as state}]
  (doseq [sock-ptr listener-socks]
    (when (and (not (mem/null? sock-ptr))
               (not (zero? (h2o/socket-reading? sock-ptr))))
      (h2o/socket-read-stop sock-ptr)))
  (run! h2o/http3-stop-accepting http3-ctxs)
  (h2o/evloop-run loop-ptr 0)
  (publish-status! state (assoc (.get statuses (int worker-idx)) :stage :draining))
  (release-worker-nodes! worker state)
  (h2o/context-request-shutdown ctx-ptr)
  :draining)

(defn- finish-drain!
  "Marks the worker drained and releases its nodes. Returns `:released` once
  the core sees the worker released, else `:drained`."
  [worker {:keys [^AtomicReferenceArray statuses worker-idx] :as state}]
  (let [status (.get statuses (int worker-idx))]
    (when-not (identical? :drained (:stage status))
      (publish-status! state (assoc status :stage :drained))))
  (let [status (release-worker-nodes! worker state)]
    (if-not (gen/worker-released? status)
      :drained
      (do
        (publish-status! state (assoc status :stage :released))
        (when (= :overloaded (p/send-msg worker evloop/stop-msg))
          (throw (IllegalStateException. "Stop request cannot overload")))
        :released))))

(defn- lifecycle-turn!
  "Performs the lifecycle action that [[gen/worker-turn]] picks for `worker` in
  `stage`. Returns the next stage."
  [worker stage {:keys [^AtomicBoolean shutting-down?] :as state}]
  (loop [stage stage]
    (case (gen/worker-turn stage
                           (.get shutting-down?)
                           (and (identical? :draining stage) (worker-drained? worker state)))
      :begin-drain (recur (begin-drain! worker state))
      :release (finish-drain! worker state)
      stage)))

(defn- worker-loop
  [worker stage mailbox-work? {:keys [loop-ptr ctx-ptr] :as state}]
  (when-let [failure (.get ^AtomicReference (:native-failure_ worker))]
    (throw failure))
  (callback-dispatch/release-finished-client-calls! (:callback-dispatch worker))
  (let [stage (lifecycle-turn! worker stage state)
        disposed? (identical? :released stage)
        receiver_ (:response-receiver_ worker)
        receiver (when receiver_ (.get ^AtomicReference receiver_))
        ring-work? (and (not disposed?)
                        receiver
                        (not (mem/null? receiver))
                        (pos? (h2o/mt-response-ring-drain receiver)))
        sent? (when-not disposed?
                (fixed-final/notify-freed! worker)
                (callback-dispatch/drain-responses! (:callback-dispatch worker)))
        shutting? (not (identical? :serving stage))
        tasks-queued? (when-let [reuse (:request-dispatch worker)]
                        (request-dispatch/sweep! reuse))]
    (if disposed?
      (h2o/evloop-run loop-ptr 0)
      (let [now (h2o/evloop-now loop-ptr)
            base-wait (h2o/cleanup-thread now ctx-ptr)
            wait-ms (cond
                      ring-work? 0
                      mailbox-work? 0
                      ;; A write that completes at once leaves its callback on
                      ;; H2O's pending list, and the poll's wait ignores that list.
                      sent? 0
                      (callback-dispatch/pending-response-work?
                       (:callback-dispatch worker)) 0
                      shutting? 10
                      :else base-wait)]
        (when-not shutting?
          (accept/update-listener-state! state))
        (h2o/evloop-run loop-ptr (cond
                                   (pos? (p/count-msgs worker)) 0
                                   tasks-queued? (min 1 wait-ms)
                                   :else wait-ms))))
    stage))

(defn- zero-wait-turn-fn
  "Returns the hot poll's native turn. With a request dispatch, the turn also
  sweeps it while tasks are queued, so a request behind a slow handler gets
  its thread during the poll."
  [loop-ptr request-dispatch]
  (if request-dispatch
    (fn []
      (h2o/evloop-run loop-ptr 0)
      (when (request-dispatch/queued? request-dispatch)
        (request-dispatch/sweep! request-dispatch)))
    (fn [] (h2o/evloop-run loop-ptr 0))))

(defn- start-worker-thread!
  "Publishes the status of worker `i` as serving and calls `start`, which
  starts its thread. Publishes it as unstarted again when `start` throws, so
  that no other worker waits for it in [[gen/context-turn?]]."
  [^AtomicReferenceArray statuses i start]
  (.set statuses (int i) serving-status)
  (try
    (start)
    (catch Throwable t
      (.set statuses (int i) unstarted-status)
      (throw t))))

(defn- acquire-thread
  "Starts the thread of worker `i` of generation map `g`. Every other node of
  the worker is acquired. Returns `g` with the worker."
  [{::keys [config executor loops max-connections shutting-down? wakeup-receivers
            response-receivers response-slots stream-pools callback-dispatches
            large-head-warnings
            worker-statuses stopped-accepting_ worker-connection-counts accepting-workers
            limit-waiting]
    :as g}
   i]
  (let [loop-ptr (nth loops i)
        request-dispatch (when (= :reuse-within-connection (:request-threads config))
                           (request-dispatch/create executor))
        {:keys [fixed-body-limit payload-capacity]} (effects/fixed-response-sizes config)
        state (merge (effects/worker-handles g i)
                     {:loop-ptr loop-ptr
                      :max-connections max-connections
                      :shutting-down? shutting-down?
                      :worker-connection-counts worker-connection-counts
                      :accepting-workers accepting-workers
                      :limit-waiting limit-waiting
                      :statuses worker-statuses
                      :stopped-accepting_ stopped-accepting_
                      :node-effects (::node-effects g)})
        worker (start-worker-thread!
                worker-statuses i
                #(evloop/start-worker!
                  (fn [worker stage mailbox-work?]
                    (worker-loop worker stage mailbox-work? state))
                  evloop-msg-processor
                  (nth wakeup-receivers i)
                  :loop-state :serving
                  :stream-pool (nth stream-pools i)
                  :on-native-failure!
                  (fn [worker cause]
                    (try
                      (worker-native-failure! worker cause)
                      (finally
                        (.set ^AtomicLongArray worker-connection-counts (int i) Long/MAX_VALUE)
                        (let [status (.get ^AtomicReferenceArray worker-statuses (int i))]
                          (publish-status! state (assoc status :failure cause))
                          (withdraw-http3-worker! status (:http3-ctxs state))
                          (accept/wake-other-workers! accepting-workers i)))))
                  :discard-command! (fn [[op _ _ st record :as command]]
                                      (case op
                                        :h2o/output (rq/discard-record! st record)
                                        (:h2o/client-start :h2o/client-read :h2o/client-write) (client-call/discard! command)
                                        (:h2o/native-prepare :h2o/native-publish :h2o/native-discard)
                                        (deliver (nth command 3) {:status :worker-stopped})
                                        nil))
                  :response-receiver (nth response-receivers i)
                  :response-slots (nth response-slots i)
                  :response-slot-payload-capacity payload-capacity
                  :fixed-body-limit fixed-body-limit
                  :large-head-warnings large-head-warnings
                  :callback-dispatch (nth callback-dispatches i)
                  :request-dispatch request-dispatch
                  :zero-wait-turn! (zero-wait-turn-fn loop-ptr request-dispatch)
                  :hot-poll-ns (* 1000 (long (:worker-hot-poll-micros config)))))]
    (.set ^AtomicReferenceArray accepting-workers (int i) worker)
    (assoc-in g [::workers i] worker)))

(def node-effects
  "The acquire and the release effect of each resource kind, see
  [[effects/table]]. The worker thread is here, because its loop is in this
  namespace. Its release does nothing: the join ends the thread."
  (assoc effects/table :thread {:acquire acquire-thread
                                :release (fn [_ _])}))

;;; Generation

(defn- build-route-handlers
  [compiled-config cert-runtime]
  (cond-> (config/route-handlers compiled-config)
    (:challenge-index (config/route-table compiled-config))
    (conj (clave-adapter/challenge-handler cert-runtime))))

(defn- build-on-logs
  [compiled-config]
  (let [route-ids (:route-ids (config/route-table compiled-config))]
    (into {}
          (keep-indexed (fn [i on-log]
                          (when on-log
                            [(nth route-ids i) on-log])))
          (config/route-on-logs compiled-config))))

(defn- prepare-generation-state
  [compiled-config cert-runtime listener-pool generation-id memory-ticket-service]
  (let [{:keys [n-workers max-connections]} compiled-config
        initial-dispatch {:handlers (build-route-handlers compiled-config cert-runtime)
                          :on-logs (build-on-logs compiled-config)}]
    {::route-dispatch_ (AtomicReference. initial-dispatch)
     ::generation-id generation-id
     ::config (config/without-dispatch-callables compiled-config)
     ::cert-runtime cert-runtime
     ::memory-ticket-service memory-ticket-service
     ::listener-pool listener-pool
     ::listener-claims {}
     ::executor (new-request-executor)
     ::callback-dispatches (vec (repeat n-workers nil))
     ::contexts (vec (repeat n-workers nil))
     ::wakeup-receivers (vec (repeat n-workers nil))
     ::response-receivers (vec (repeat n-workers nil))
     ::response-slots (vec (repeat n-workers nil))
     ::stream-pools (vec (repeat n-workers nil))
     ::listener-sockets (vec (repeat n-workers nil))
     ::http3-worker-contexts (vec (repeat n-workers nil))
     ::workers (vec (repeat n-workers nil))
     ::progress_ (atom {})
     ::stop-lock (Object.)
     ::shutting-down? (AtomicBoolean. false)
     ::active-connection-count_ (AtomicLong. 0)
     ::worker-connection-counts (AtomicLongArray. (int n-workers))
     ::accepting-workers (AtomicReferenceArray. (int n-workers))
     ::limit-waiting (AtomicBoolean. false)
     ::large-head-warnings (when (:large-response-head-warnings? compiled-config)
                             (doto (AtomicLongArray. 2) (.set 0 (System/nanoTime))))
     ::worker-statuses (AtomicReferenceArray. ^objects (object-array (repeat n-workers unstarted-status)))
     ::stopped-accepting_ (promise)
     ::n-workers n-workers
     ::max-connections max-connections}))

(defn- http3-transport-resources
  [claims]
  (->> claims
       (filter (fn [[claim-key _]]
                 (= :udp (:transport claim-key))))
       (map (fn [[_ claim]] (listen/resource claim)))
       distinct
       vec))

(defn activate-http3-transports!
  [{::keys [generation-id listener-claims] :as generation}]
  (doseq [transport (http3-transport-resources listener-claims)]
    (when (and transport (not (mem/null? transport)))
      (h2o/http3-activate-udp-transport-generation transport generation-id)))
  generation)

(defn register-shared-ticket-manager!
  [{::keys [memory-ticket-service key-manager] :as generation}]
  (when (and memory-ticket-service key-manager)
    (tickets/start-key-manager! key-manager))
  generation)

(defn failed-worker?
  "Returns true when a worker of `generation` has failed."
  [generation]
  (boolean (some #(some-> ^AtomicReference (:native-failure_ %) .get) (::workers generation))))

(defn- ended-worker-facts
  "Returns what the ended thread of the worker at `i` left, for
  [[gen/ended-drained?]]. It reads native counts only from nodes that
  [[gen/readable?]] allows."
  [{::keys [^AtomicLong active-connection-count_] :as g} nodes i worker status]
  (let [readable? #(gen/readable? nodes status % i)
        {:keys [ctx-ptr http3-ctxs]} (effects/worker-handles g i)]
    {:commands? (mailbox/pending? (:mailbox worker))
     :client-calls? (not (callback-dispatch/no-client-calls? (:callback-dispatch worker)))
     :responses? (and (readable? :response-receiver) (not (response-exchange-drained? worker)))
     :blocks? (pos? (bp/checked-out (:stream-pool worker)))
     :generation-connections? (pos? (.get active-connection-count_))
     :context-connections? (and (readable? :context)
                                (or (pos? (h2o/context-get-active-conns ctx-ptr))
                                    (pos? (h2o/context-get-shutdown-conns ctx-ptr))))
     :h3-connections? (boolean (and (readable? :h3)
                                    (some has-active-http3-connections? http3-ctxs)))}))

(defn- observe
  "Returns the observation of generation `g` for [[gen/step]], with the node
  states `nodes` of its progress."
  [{::keys [workers ^AtomicReferenceArray worker-statuses n-workers] :as g} nodes]
  {:workers (mapv (fn [i]
                    (let [worker (get workers i)
                          ^Thread thread (:thread worker)]
                      (cond
                        (nil? thread) {:thread :none}
                        (.isAlive thread) {:thread :alive}
                        :else (let [status (.get worker-statuses (int i))]
                                (assoc status
                                       :thread :ended
                                       :facts (ended-worker-facts g nodes i worker status))))))
                  (range n-workers))})

(defn- retirement-error
  "Returns the error of retirement `result` that is not stopped."
  [{::keys [workers]} {:keys [outcome error alive-workers unfinished-workers errors]}]
  (let [ids (fn [idxs] (mapv #(:id (get workers %) %) idxs))]
    (case outcome
      :failed error
      :not-joined (or error
                      (ex-info "Generation retirement timed out while worker threads still run. Native resources kept."
                               {:alive-workers (ids alive-workers)}))
      :kept (let [^Throwable e (ex-info
                                (str/join " " (cond-> []
                                                (seq unfinished-workers)
                                                (conj "Worker threads ended with connections, responses or blocks nothing can finish. TCP and Unix listeners and HTTP/3 UDP sockets closed. Loops, contexts and memory kept.")
                                                (or (seq errors) (empty? unfinished-workers))
                                                (conj "A native release threw or an acquire could not free its work. Its resources and the resources that they need are kept.")))
                                {:unfinished-workers (ids unfinished-workers)})]
              (run! #(.addSuppressed e ^Throwable %) errors)
              e))))

(def ^:private action-effects
  "Performs each action of [[gen/step]]: `(fn [g arg timeout-ns])` returns
  `[g outcome]`, with the new handles after an acquire."
  {:acquire (fn [g id _]
              [((:acquire (node-effects (gen/kind-of id)))
                (assoc g ::node-effects node-effects)
                (gen/worker-of id))
               :ok])
   :signal-stop (fn [g _ _] (effects/signal-stop! g) [g :ok])
   :await-handlers (fn [{::keys [^ExecutorService executor] :as g} _ ^long timeout-ns]
                     [g (if (.awaitTermination executor timeout-ns TimeUnit/NANOSECONDS)
                          :ok
                          :timed-out)])
   :interrupt-handlers (fn [g _ timeout-ns] (effects/interrupt-handlers! g timeout-ns) [g :ok])
   :join-workers (fn [g _ timeout-ns] (effects/join-workers! g timeout-ns) [g :ok])
   :force-fail-workers (fn [{::keys [workers] :as g} result _]
                         (let [error (retirement-error g result)]
                           (doseq [i (:alive-workers result) :let [worker (get workers i)]]
                             (.compareAndSet ^AtomicReference (:termination-cause_ worker) nil error)
                             (p/wake worker))
                           [g :ok]))
   :release (fn [g id timeout-ns]
              [g (release-node node-effects
                               (if-let [i (gen/worker-of id)] (effects/worker-handles g i) g)
                               (gen/kind-of id) timeout-ns)])
   :close-kept-udp (fn [g id _] (effects/close-kept-udp! g (gen/worker-of id)) [g :ok])})

(defn- run-lifecycle!
  "Performs the actions that [[gen/step]] picks for generation map `g` from
  `progress`, while `more?` holds for the next action. Returns `[g p]`, with
  `p` the last progress. [[gen/record]] takes each outcome before the next
  observation, so a throw outside an action ends the run with every outcome
  recorded, see [[gen/fail]]. Each action starts with the interrupt flag
  clear, so that an interrupt does not end the waits of the run. The flag is
  set again when the run ends."
  [g progress ^long timeout-ns more?]
  (loop [g g
         p progress
         interrupted? false]
    (let [p (try
              (gen/step p (observe g (:nodes p)))
              (catch Throwable t
                (gen/fail p t)))
          [op arg] (:action p)]
      (if (more? op)
        (let [cleared? (Thread/interrupted)
              [g outcome] (try
                            ((action-effects op) g arg timeout-ns)
                            (catch Throwable t
                              [g (if-let [first-error (effects/partial-acquire t)]
                                   {:error first-error :unfinished? true}
                                   {:error t})]))]
          (recur g
                 (try
                   (gen/record p outcome)
                   (catch Throwable t
                     (gen/fail p t)))
                 (or interrupted?
                     cleared?
                     (instance? InterruptedException (:error outcome)))))
        (do
          (when interrupted?
            (.interrupt (Thread/currentThread)))
          [g p])))))

(defn- report-retirement!
  "Records the retirement `result` of `generation` in the list of kept
  generations, and throws its error when it is not stopped."
  [generation result]
  (case (:outcome result)
    nil nil
    :stopped (remove-failed-retirement! generation)
    (let [error (retirement-error generation result)]
      (retain-failed-retirement! generation error)
      (throw error))))

(defn- retire!
  "Runs the retirement of `generation` while `more?` holds for the next
  action, writes its progress and reports its result."
  [{::keys [stop-lock progress_] :as generation} ^long timeout-ns more?]
  (locking stop-lock
    (let [[_ p] (run-lifecycle! generation (gen/retire @progress_) timeout-ns more?)]
      (reset! progress_ p)
      (report-retirement! generation (gen/result p)))))

(defn phase
  "Returns the lifecycle phase of `generation`: `:running`, `:stopping`,
  `:kept` or `:stopped`."
  [generation]
  (gen/phase @(::progress_ generation)))

(defn route-metrics
  "Returns the request counters of each route of `generation`, keyed by
  route id. Throws IllegalStateException after the generation has released
  its memory."
  [{::keys [config route-metrics]}]
  (route-metrics/snapshot (:route-ids (config/route-table config)) route-metrics))

(defn- reserve-worker-proxy-permits!
  "Pre-reserves prepare, publish, and discard mailbox permits on every worker
  before any prepare command is sent. Tracks every reserved permit in the
  `unconsumed_` map keyed by the opaque permit object so cleanup never hashes
  the worker record."
  [workers unconsumed_]
  (mapv (fn [worker]
          (let [stopped? #(not (.get ^AtomicBoolean (:running?_ worker)))
                reserve-one! (fn []
                               (let [p (evloop/reserve-command! worker true stopped?)]
                                 (when (or (= :closed p) (= :full p))
                                   (throw (ex-info "Worker mailbox unavailable for proxy revision update"
                                                   {:worker-id (:id worker) :status p})))
                                 (vswap! unconsumed_ assoc p worker)
                                 p))]
            {:worker worker
             :prepare (reserve-one!)
             :publish (reserve-one!)
             :discard (reserve-one!)}))
        workers))

(defn- consume-permit!
  [unconsumed_ permit]
  (vswap! unconsumed_ dissoc permit)
  permit)

(defn- publish-proxy-command!
  [unconsumed_ worker permit command]
  (evloop/publish-command! worker (consume-permit! unconsumed_ permit) command))

(defn- release-unused-permits!
  [unconsumed_]
  (let [unused @unconsumed_]
    (vreset! unconsumed_ {})
    (doseq [[permit worker] unused]
      (evloop/release-command! worker permit))))

(defn- deref-uninterruptibly
  [p interrupted?_]
  (loop []
    (let [result (try
                   {:value @p}
                   (catch InterruptedException _
                     (vreset! interrupted?_ true)
                     ::retry))]
      (if (identical? ::retry result)
        (recur)
        (:value result)))))

(defn- rollback-submitted-prepares!
  [targets submitted-prepares unconsumed_ discarded?_ interrupted?_]
  (let [discard-results
        (into []
              (keep (fn [{:keys [idx worker ctx discard res_]}]
                      (let [outcome (deref-uninterruptibly res_ interrupted?_)]
                        (when (and (= :ok (:status outcome))
                                   (not (contains? @discarded?_ idx)))
                          (vswap! discarded?_ conj idx)
                          (let [discard-res_ (promise)]
                            (publish-proxy-command!
                             unconsumed_ worker discard
                             [:h2o/native-discard ctx targets discard-res_])
                            [worker discard-res_])))))
              submitted-prepares)]
    (doseq [[worker res_] discard-results]
      (let [outcome (deref-uninterruptibly res_ interrupted?_)]
        (when-not (contains? #{:ok :worker-stopped} (:status outcome))
          (when (nil? (.get ^AtomicReference (:native-failure_ worker)))
            (worker-native-failure!
             worker
             (or (:error outcome)
                 (ex-info "Failed to discard prepared native revision"
                          {:worker-id (:id worker) :outcome outcome})))))))))

(defn- apply-native-batch!
  "Runs ONE two-phase atomic native revision update across all workers covering
  changed `:proxy` routes, changed route `:headers`, and changed top-level
  `:proxy` defaults. Calls `on-commit!` immediately after sending the reserved
  publish commands so JVM dispatch and `:on-log` updates occur after the native
  commit point. Returns `:ok` or `:escalate-full-generation` when a worker
  reports its retiring cap full."
  [{::keys [workers contexts]}
   {:keys [changed-proxies changed-headers global-proxy-defaults]}
   on-commit!]
  (let [tls-policies (cond-> (into #{} (map (comp :tls second)) changed-proxies)
                       global-proxy-defaults (conj (:tls global-proxy-defaults)))
        proxy-descs_ (volatile! [])
        header-descs_ (volatile! [])
        global-desc_ (volatile! nil)
        unconsumed_ (volatile! {})
        submitted-prepares_ (volatile! [])
        targets_ (volatile! nil)
        discarded?_ (volatile! #{})
        committed?_ (volatile! false)
        interrupted?_ (volatile! false)]
    (native-proxy/call-with-client-ssl-ctxs
     tls-policies
     (fn [ssl-ctxs]
       (try
         (let [proxy-batch (into []
                                 (mapcat (fn [[_ route-proxy handler-ptrs]]
                                           (let [desc-ptr (native-proxy/create-desc
                                                           route-proxy
                                                           (ssl-ctxs (:tls route-proxy)))]
                                             (vswap! proxy-descs_ conj desc-ptr)
                                             (mapv (fn [h] [h desc-ptr]) handler-ptrs))))
                                 changed-proxies)
               header-batch (into []
                                  (mapcat (fn [[_ header-cmds filter-ptrs]]
                                            (let [desc-ptr (route-path/create-headers-desc header-cmds)]
                                              (vswap! header-descs_ conj desc-ptr)
                                              (mapv (fn [f] [f desc-ptr]) filter-ptrs))))
                                  changed-headers)
               global-desc (when global-proxy-defaults
                             (let [desc-ptr (native-proxy/create-global-desc
                                             global-proxy-defaults
                                             (ssl-ctxs (:tls global-proxy-defaults)))]
                               (vreset! global-desc_ desc-ptr)
                               desc-ptr))
               batch {:proxies proxy-batch
                      :headers header-batch
                      :global-proxy global-desc}
               targets {:proxies (mapv first proxy-batch)
                        :headers (mapv first header-batch)
                        :global-proxy? (some? global-desc)}
               _ (vreset! targets_ targets)
               permits (reserve-worker-proxy-permits! workers unconsumed_)]
           (doseq [i (range (count workers))]
             (let [{:keys [worker prepare discard]} (nth permits i)
                   ctx-ptr (nth contexts i)
                   res_ (promise)]
               (publish-proxy-command!
                unconsumed_ worker prepare
                [:h2o/native-prepare ctx-ptr batch res_])
               (vswap! submitted-prepares_ conj {:idx i
                                                 :worker worker
                                                 :ctx ctx-ptr
                                                 :discard discard
                                                 :res_ res_})))
           (let [outcomes (mapv #(deref-uninterruptibly (:res_ %) interrupted?_)
                                @submitted-prepares_)
                 all-ok? (every? #(= :ok (:status %)) outcomes)]
             (when (Thread/interrupted)
               (vreset! interrupted?_ true))
             (if (and all-ok? (not @interrupted?_))
               (let [publish-results
                     (mapv (fn [i {:keys [worker publish]}]
                             (let [res_ (promise)]
                               (publish-proxy-command!
                                unconsumed_ worker publish
                                [:h2o/native-publish (nth contexts i) targets res_])
                               (when (zero? i)
                                 (vreset! committed?_ true))
                               [worker res_]))
                           (range (count workers))
                           permits)]
                 (doseq [{:keys [worker discard]} permits]
                   (evloop/release-command! worker (consume-permit! unconsumed_ discard)))
                 (on-commit!)
                 (doseq [[worker res_] publish-results]
                   (let [outcome (deref-uninterruptibly res_ interrupted?_)]
                     (when-not (contains? #{:ok :worker-stopped} (:status outcome))
                       (when (nil? (.get ^AtomicReference (:native-failure_ worker)))
                         (worker-native-failure!
                          worker
                          (or (:error outcome)
                              (ex-info "Failed to publish native revision"
                                       {:worker-id (:id worker) :outcome outcome})))))))
                 :ok)
               (do
                 (rollback-submitted-prepares!
                  targets @submitted-prepares_ unconsumed_ discarded?_ interrupted?_)
                 (cond
                   @interrupted?_
                   (throw (InterruptedException. "Interrupted while preparing native revision"))

                   (and (some #(= :cap-full (:status %)) outcomes)
                        (every? #(contains? #{:ok :cap-full} (:status %)) outcomes))
                   :escalate-full-generation

                   :else
                   (throw (ex-info "Failed to prepare native revision"
                                   {:outcomes outcomes})))))))
         (finally
           (try
             (when (and (not @committed?_) (seq @submitted-prepares_))
               (rollback-submitted-prepares!
                @targets_ @submitted-prepares_ unconsumed_ discarded?_ interrupted?_))
             (finally
               (try
                 (release-unused-permits! unconsumed_)
                 (finally
                   (doseq [desc-ptr @proxy-descs_]
                     (native-proxy/release-desc! desc-ptr))
                   (doseq [desc-ptr @header-descs_]
                     (route-path/release-headers-desc! desc-ptr))
                   (when-let [desc-ptr @global-desc_]
                     (native-proxy/release-global-desc! desc-ptr))
                   (when @interrupted?_
                     (.interrupt (Thread/currentThread)))))))))))))

(defn- resolve-route-loggers
  [route-loggers route-ids]
  (into []
        (mapcat (fn [route-id]
                  (let [ls (get route-loggers route-id)]
                    (when-not (seq ls)
                      (throw (ex-info "In-place reload route logger mismatch"
                                      {:route-id route-id})))
                    ls)))
        (sort-by str route-ids)))

(defn apply-in-place!
  "Applies the in-place `plan` from `compiled-config` to the running
  `generation` without replacing workers or listeners. Validates route-id
  order, challenge index, handler count, route loggers, header filters, and
  proxy route handlers before running one atomic native batch and publishing
  the new `{:handlers ... :on-logs ...}` map and `:on-log` toggles."
  [{::keys [config cert-runtime route-dispatch_ proxy-handlers headers-filters
            route-loggers ensure-log-callback!]
    :as generation}
   compiled-config
   {:keys [changes]}]
  (let [old-table (config/route-table config)
        new-table (config/route-table compiled-config)]
    (when (not= (:route-ids old-table) (:route-ids new-table))
      (throw (ex-info "In-place reload route order mismatch"
                      {:old-route-ids (:route-ids old-table)
                       :new-route-ids (:route-ids new-table)})))
    (when (not= (:challenge-index old-table) (:challenge-index new-table))
      (throw (ex-info "In-place reload challenge index mismatch"
                      {:old-challenge-index (:challenge-index old-table)
                       :new-challenge-index (:challenge-index new-table)})))
    (let [route-ids (:route-ids new-table)
          route-index-by-id (zipmap route-ids (range))
          {old-handlers :handlers old-on-logs :on-logs} (.get ^AtomicReference route-dispatch_)
          new-handlers (if (seq (:handlers changes))
                         (let [hs (build-route-handlers compiled-config cert-runtime)]
                           (when (not= (count old-handlers) (count hs))
                             (throw (ex-info "In-place reload handler count mismatch"
                                             {:old-count (count old-handlers)
                                              :new-count (count hs)})))
                           hs)
                         old-handlers)
          new-on-logs (if (seq (:on-logs changes))
                        (build-on-logs compiled-config)
                        old-on-logs)
          disabled-log-ids (into [] (remove #(contains? new-on-logs %)) (keys old-on-logs))
          enabled-log-ids (into [] (remove #(contains? old-on-logs %)) (keys new-on-logs))
          disabled-loggers (resolve-route-loggers route-loggers disabled-log-ids)
          enabled-loggers (resolve-route-loggers route-loggers enabled-log-ids)
          log-callback (when (seq enabled-loggers)
                         (ensure-log-callback!))
          changed-proxies (when-let [ids (seq (:proxies changes))]
                            (let [route-proxies (config/route-proxies compiled-config)]
                              (mapv (fn [route-id]
                                      (let [idx (get route-index-by-id route-id)
                                            route-proxy (when idx (nth route-proxies idx))
                                            handlers (get proxy-handlers route-id)]
                                        (when-not (and route-proxy (seq handlers))
                                          (throw (ex-info "In-place reload proxy handler mismatch"
                                                          {:route-id route-id})))
                                        [route-id route-proxy handlers]))
                                    (sort-by str ids))))
          changed-headers (when-let [ids (seq (:headers changes))]
                            (let [route-headers (:route-headers new-table)]
                              (mapv (fn [route-id]
                                      (let [idx (get route-index-by-id route-id)
                                            cmds (when idx (nth route-headers idx))
                                            filters (get headers-filters route-id)]
                                        (when-not (and idx (seq filters))
                                          (throw (ex-info "In-place reload header filter mismatch"
                                                          {:route-id route-id})))
                                        [route-id cmds filters]))
                                    (sort-by str ids))))
          global-proxy-defaults (when (:global-proxy? changes)
                                  (config/proxy-defaults compiled-config))
          commit-jvm! (fn []
                        (doseq [logger-ptr disabled-loggers]
                          (route-path/set-route-logger-on-log! logger-ptr mem/null))
                        (.set ^AtomicReference route-dispatch_ {:handlers new-handlers
                                                                :on-logs new-on-logs})
                        (doseq [logger-ptr enabled-loggers]
                          (route-path/set-route-logger-on-log! logger-ptr log-callback)))]
      (if (or (seq changed-proxies) (seq changed-headers) global-proxy-defaults)
        (apply-native-batch! generation
                             {:changed-proxies changed-proxies
                              :changed-headers changed-headers
                              :global-proxy-defaults global-proxy-defaults}
                             commit-jvm!)
        (do
          (commit-jvm!)
          :ok)))))

(defn begin-stop!
  "Stops `generation` accepting new work, once. Returns `generation`."
  [generation]
  (retire! generation 0 #{:signal-stop})
  generation)

(def ^:private stop-accepting-wait-ms 60000)

(defn await-stop-accepting!
  "Waits up to 60 s for every worker of `generation` to stop accepting after
  [[begin-stop!]] and throws when one has not. It leaves the generation in
  `:stopping`, so [[stop!]] still waits for its request handlers and workers."
  [{::keys [stopped-accepting_] :as generation}]
  (when (= ::timeout (deref stopped-accepting_ stop-accepting-wait-ms ::timeout))
    (throw (ex-info "Workers did not stop accepting"
                    {:generation-id (::generation-id generation)})))
  nil)

(defn stop!
  "Retires `generation`: stops it accepting, waits up to `timeout` for its
  request handlers and worker threads, and releases its native resources.
  Throws when it must keep the generation. A later call goes on from where
  the last one ended."
  ([generation]
   (stop! generation 60 TimeUnit/SECONDS))
  ([generation ^long timeout ^TimeUnit timeunit]
   (assert generation)
   (retire! generation (.toNanos timeunit timeout) #(not= :done %))
   nil))

(defn start!
  "Starts a generation for `compiled-config`. A start that fails releases what
  it acquired, and throws the first error with the errors of the release
  suppressed. When the release must keep resources, the generation is
  recorded as kept."
  ([compiled-config cert-runtime]
   (start! compiled-config cert-runtime {}))
  ([compiled-config cert-runtime {:keys [generation-id listener-pool memory-ticket-service]
                                  :or {generation-id 1
                                       listener-pool (listen/open-pool)}}]
   (let [g (prepare-generation-state (config/config->listeners compiled-config) cert-runtime
                                     listener-pool generation-id memory-ticket-service)
         [g p] (run-lifecycle! g (gen/start (::n-workers g))
                               (.toNanos TimeUnit/SECONDS 60) #(not= :done %))
         result (gen/result p)]
     (reset! (::progress_ g) p)
     (if (= :started (:outcome result))
       g
       (let [^Throwable start-error (or (:start-error p) (:error result))
             kept-error (when (gen/kept? result)
                          (retirement-error g result))]
         (some->> kept-error (retain-failed-retirement! g))
         (doseq [^Throwable e (if (= :not-joined (:outcome result))
                                [kept-error]
                                (cons (:error result) (:errors p)))
                 :when (and e (not (identical? e start-error)))]
           (.addSuppressed start-error e))
         (throw start-error))))))
