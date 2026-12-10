(ns ^:no-doc ol.busker.request
  "Adapts native request callbacks to Ring-compatible request processing.

  Key functions create streaming request-body channels, dispatch handlers on virtual threads,
  and coordinate callback completion with [[ol.busker.evloop]]."
  (:require
   [babashka.ffi :as mem]
   [ol.busker.callback-dispatch :as callback-dispatch]
   [ol.busker.client-call :as client-call]
   [ol.busker.config :as cfg]
   [ol.busker.fixed-final :as fixed-final]
   [ol.busker.worker-context :as worker-context]
   [ol.busker.internal.protocols :as pi]
   [ol.busker.native :as h2o]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.protocols :as p]
   [ol.busker.proxy-config :as proxy-config]
   [ol.busker.request-dispatch :as request-dispatch]
   [ol.busker.response :as response]
   [taoensso.trove :as trove])
  (:import
   [java.io IOException]
   [java.nio ByteBuffer]
   [java.nio.channels Channels ReadableByteChannel]
   [java.util.concurrent ExecutorService LinkedBlockingQueue RejectedExecutionException]
   [java.util.concurrent.atomic AtomicReference]
   [ol.busker.internal.protocols Request]))

(set! *warn-on-reflection* true)

(defn create-write-req-channel
  "Creates a ReadableByteChannel + RequestBody for streaming request body.
   The first read calls `start-callback` once, before it waits for a chunk.
   `proceed-callback` is called after each chunk is fully consumed.
   `:claim-native!` succeeds only before a read, close or previous claim.

   `:write-chunk` runs on the event-loop worker and never blocks. H2O delivers
   the next chunk only after proceed, so the queue holds at most one chunk and
   the EOF marker. `:write-chunk`, `:fail!` and `close` take `admission` only
   to check closure and enqueue, so close cannot slip in between and fill the
   queue. After `:fail!` every read throws an IOException with its cause."
  [start-callback proceed-callback]
  (let [queue (LinkedBlockingQueue. 2)
        eof-marker ::eof
        admission (Object.)
        state_ (AtomicReference. :unclaimed)
        failure (volatile! nil)
        failed! #(throw (IOException. "Request body delivery failed" ^Throwable @failure))
        current-buf (volatile! nil)
        body-channel
        (reify
          ReadableByteChannel
          (read [_ dst]
            (when @failure (failed!))
            (if (.compareAndSet state_ :unclaimed :jvm-stream)
              (start-callback)
              (case (.get state_)
                :native-shortcut (throw (IOException. "Request body already consumed"))
                :closed (throw (java.nio.channels.ClosedChannelException.))
                nil))

            (let [^ByteBuffer buf @current-buf]
              (when-not (and buf (.hasRemaining buf))
                (let [chunk (.take queue)]
                  (if (identical? chunk eof-marker)
                    (if @failure (failed!) (.set state_ :closed))
                    (vreset! current-buf (ByteBuffer/wrap chunk))))))

            (let [^ByteBuffer buf @current-buf]
              (if (identical? :closed (.get state_))
                (do (vreset! current-buf nil) -1)
                (let [initial-pos (.position dst)
                      to-copy (min (.remaining dst) (.remaining buf))]
                  (when (pos? to-copy)
                    (let [old-limit (.limit buf)]
                      (.limit buf (+ (.position buf) to-copy))
                      (.put dst buf)
                      (.limit buf old-limit))
                    (when-not (.hasRemaining buf)
                      (proceed-callback)))
                  (- (.position dst) initial-pos)))))

          (isOpen [_]
            (not (identical? :closed (.get state_))))

          (close [_]
            (locking admission
              (.set state_ :closed)
              (.clear queue)
              (.offer queue eof-marker))
            (vreset! current-buf nil)))]

    {:channel body-channel
     :claim-native! #(.compareAndSet state_ :unclaimed :native-shortcut)
     :release-native! #(.compareAndSet state_ :native-shortcut :unclaimed)
     :unclaimed? #(identical? :unclaimed (.get state_))
     :write-chunk (fn [chunk is-last]
                    (locking admission
                      (when-not (or (identical? :closed (.get state_)) @failure)
                        (when (and chunk
                                   (pos? (alength ^bytes chunk))
                                   (not (.offer queue chunk)))
                          (throw (IllegalStateException.
                                  "Request body chunk delivered before the previous one was read")))
                        (when (and is-last (not (.offer queue eof-marker)))
                          (throw (IllegalStateException.
                                  "Request body end delivered before the previous chunk was read"))))))
     :fail! (fn [^Throwable cause]
              (locking admission
                (when-not (or (identical? :closed (.get state_)) @failure)
                  (vreset! failure cause)
                  (.clear queue)
                  (.offer queue eof-marker))))
     :input-stream (Channels/newInputStream body-channel)}))

(defn- send-body-msg!
  [worker msg]
  (when (= :closed (pi/send-required-msg worker msg))
    (throw (IOException. "Request worker closed"))))

(defn set-req-body-channel
  "Creates the request body channel. Its first read asks the worker to start
  body delivery, so the handler can answer an upload without reading it."
  [worker module-id request-seq]
  (create-write-req-channel
   #(send-body-msg! worker [:h2o/start-body-read module-id request-seq])
   #(send-body-msg! worker [:h2o/proceed-request module-id request-seq])))

(defn start-body-read!
  "Starts native body delivery for `req` on its event-loop worker. Fails the
  body when the response already ended the upload."
  [req]
  (when-not (zero? (h2o/start-body-read (:req-ctx-ptr req)))
    ((:fail! (:write-req req)) (IOException. "Request body discarded"))))

(defn- request-entrypoint
  "Returns the entrypoint id for the shim's entrypoint `index`, or nil when the
  index names no entrypoint of `config`."
  [config index]
  (let [ids (cfg/entrypoint-ids config)]
    (when (and (int? index) (< -1 (long index) (count ids)))
      (nth ids index))))

(defn forward!
  "Hands `req` to H2O for the compiled `forward` on its event-loop worker:
  to its proxy for a `:url`, or to a route of the accepting entrypoint for a
  `:path`. Request cleanup runs first and retires `req`. Logs an error when
  the shim answers 500 or 502 instead."
  [req forward]
  (let [plan (if (map? forward) forward (proxy-config/forward->map forward))]
    (case (native-proxy/forward! (:req-ctx-ptr req) plan)
      :rejected
      (trove/log! {:level :error :id ::forward-rejected
                   :msg "proxy/forward found a response or a body read on the worker, and answered 500"})

      :not-local
      (trove/log! {:level :error :id ::forward-not-local
                   :msg "proxy/forward :path and :host select no route of the accepting entrypoint, so Busker answered 500"
                   :data {:entrypoint (request-entrypoint (:config req) (:entrypoint (:req-ctx req)))}})

      :loop
      (trove/log! {:level :error :id ::forward-loop
                   :msg "proxy/forward reached the limit of internal forwards of a request, so Busker answered 502"})

      nil)))

(defn run-handler
  "Run the handler given the ring request map. Must return a ring response map."
  [handler ring-req]
  (or (try
        (handler ring-req)
        (catch InterruptedException _
          (.interrupt (Thread/currentThread))
          {:status 503
           :headers {"content-type" "text/plain; charset=utf-8"}
           :body "Server shutting down"})
        (catch Throwable e
          (trove/log! {:level :error :id ::handler-failed :error e})
          {:status 500
           :headers {"content-type" "text/plain; charset=utf-8"}
           :body "Internal Server Error"}))
      {:status 404
       :headers {"content-type" "text/plain; charset=utf-8"}
       :body "Page Not Found"}))

(defn request-callback-failed!
  "Counts a failure of the request or cleanup callback in the current worker's
  dispatch and logs it under `id`. Never throws, since the callback returns to
  native code."
  [id ^Throwable t]
  (try
    (callback-dispatch/callback-fault!
     (:callback-dispatch (worker-context/get-current-worker)) id t)
    (catch Throwable _ nil)))

(defn on-request
  "Starts the Ring handler of the request whose native context is
  `req-ctx-ptr`. `route-dispatch_` is an AtomicReference holding
  `{:handlers [...] :on-logs {...}}`."
  [^ExecutorService executor close-callback-dispatch config ^AtomicReference route-dispatch_ req-ctx-ptr]
  (try
    (let [req-ctx (h2o/copy-request-context req-ctx-ptr)
          entrypoint (request-entrypoint config (:entrypoint req-ctx))
          ring-handler (get (:handlers (.get route-dispatch_)) (:route-index req-ctx))]
      (cond
        (not (pi/running? (worker-context/get-current-worker)))
        h2o/CLJ_HANDLER_SHUTTING_DOWN

        (nil? entrypoint)
        (do
          (trove/log! {:level :error :id ::unknown-entrypoint
                       :msg "Rejected a request whose listener has no known entrypoint"
                       :data {:index (:entrypoint req-ctx)}})
          h2o/CLJ_HANDLER_ERROR)

        (nil? ring-handler)
        (do
          (trove/log! {:level :error :id ::unknown-route
                       :msg "Rejected a request whose route index has no handler"
                       :data {:index (:route-index req-ctx)}})
          h2o/CLJ_HANDLER_ERROR)

        :else
        (let [worker (worker-context/get-current-worker)
              dispatch (:callback-dispatch worker)
              module-id (:module-id dispatch)
              request-seq (callback-dispatch/allocate-identity! dispatch)
              callback-pointers (callback-dispatch/callback-pointers dispatch)
              has-body? (= 1 (:has-body req-ctx))
              write-req (when has-body?
                          (set-req-body-channel worker module-id request-seq))
              req (Request. worker config
                            req-ctx-ptr req-ctx write-req
                            callback-pointers module-id request-seq)
              emitter (response/new-response-emitter req close-callback-dispatch)]
          (callback-dispatch/register! dispatch module-id request-seq req emitter)
          (try
            (let [receiver (.get ^AtomicReference (:response-receiver_ worker))]
              (when-not (= 1 (h2o/install-request-dispatch
                              req-ctx-ptr receiver module-id request-seq
                              (if has-body? (:body callback-pointers) mem/null)))
                (throw (ex-info "Could not install native request dispatch"
                                {:module-id module-id
                                 :request-seq request-seq}))))
            (letfn [(request-task []
                      (let [ring-req (h2o/overlay-lazy-ring-request
                                      #(h2o/assemble-ring-request
                                        req-ctx
                                        (:input-stream write-req))
                                      h2o/assembled-request-keys
                                      {::emitter emitter
                                       :ol.busker/entrypoint entrypoint})
                            ring-resp (run-handler ring-handler ring-req)]
                        (response/send-ring-response! emitter ring-resp)
                        ;; An open emitter can still run handler code that
                        ;; reads the bodies of client calls.
                        (when-not (p/open? emitter)
                          (client-call/sweep! (:client-calls dispatch) request-seq))))]
              (if-let [reuse (:request-dispatch worker)]
                (request-dispatch/dispatch! reuse (h2o/request-connection-id req-ctx-ptr) request-task)
                (.execute executor request-task)))
            h2o/CLJ_HANDLER_OK
            (catch RejectedExecutionException _
              (callback-dispatch/retire! dispatch module-id request-seq)
              h2o/CLJ_HANDLER_SHUTTING_DOWN)
            (catch Throwable t
              (callback-dispatch/retire! dispatch module-id request-seq)
              (throw t))))))
    (catch InterruptedException _
      (.interrupt (Thread/currentThread))
      h2o/CLJ_HANDLER_SHUTTING_DOWN)
    (catch Throwable t
      (request-callback-failed! ::request-callback-failed t)
      h2o/CLJ_HANDLER_OVERLOADED)))

(defn- retire-request!
  [dispatch module-id request-seq]
  (try
    (callback-dispatch/retire! dispatch module-id request-seq)
    (catch Throwable t
      (request-callback-failed! ::cleanup-callback-failed t))))

(defn on-request-cleanup
  "Retires the state of the `n` requests whose sequences native cleanup passes
  in `request-seqs`, then wakes a fixed-slot waiter for each slot that cleanup
  freed. A failed retirement does not stop the others."
  [module-id request-seqs n]
  (try
    (when-let [worker (worker-context/get-current-worker)]
      (let [dispatch (:callback-dispatch worker)]
        (try
          (dotimes [i n]
            (retire-request! dispatch module-id (h2o/request-seq-at request-seqs i)))
          (finally (fixed-final/notify-freed! worker)))))
    (catch Throwable t
      (request-callback-failed! ::cleanup-callback-failed t))))
