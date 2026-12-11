(ns ^:no-doc ol.busker.route-log
  "Runs the `:on-log` callbacks of the routes of a generation.

  The route logger of a path with `:on-log` calls the log upcall when H2O
  disposes a request on the worker loop. The upcall copies the event into a
  map and gives `(on-log event)` to the generation's close-callback executor,
  so a slow or failing callback never holds the worker loop. A route without
  `:on-log` gets no log upcall.

  ## Related Namespaces

  - [[ol.busker.native.route-path]] reads the native event.
  - [[ol.busker.generation.effects]] registers the routes."
  (:require
   [ol.busker.native.route-path :as route-path]
   [ol.busker.request :as request]
   [taoensso.trove :as trove])
  (:import
   [java.util.concurrent.atomic AtomicReference]))

(set! *warn-on-reflection* true)

(defn- run-on-log!
  [on-log event]
  (try
    (on-log event)
    (catch Throwable t
      (trove/log! {:level :error :id ::on-log-failed :error t
                   :data {:route-id (:route-id event)}}))))

(defn on-log-event!
  "The log upcall: copies the event at `event-ptr` and gives the call of the
  `:on-log` of its route, from `route-dispatch_` (an AtomicReference holding
  `{:handlers [...] :on-logs {...}}`), to `dispatch`. Never throws, since it
  returns to native code."
  [route-ids ^AtomicReference route-dispatch_ dispatch event-ptr]
  (try
    (let [event (route-path/read-log-event event-ptr route-ids)]
      (when-let [on-log (get (:on-logs (.get route-dispatch_)) (:route-id event))]
        (dispatch #(run-on-log! on-log event))))
    (catch Throwable t
      (request/request-callback-failed! ::log-callback-failed t))))

(defn create-callback-supplier
  "Returns a thread-safe zero-argument function that lazily creates the
  generation's single `clj_route_log_cb` upcall stub in `arena` at most once."
  [arena route-ids ^AtomicReference route-dispatch_ dispatch]
  (let [stub_ (AtomicReference. nil)
        lock (Object.)]
    (fn []
      (or (.get stub_)
          (locking lock
            (or (.get stub_)
                (let [stub (route-path/create-log-callback
                            arena
                            (fn route-log-callback [event-ptr]
                              (on-log-event! route-ids route-dispatch_ dispatch event-ptr)))]
                  (.set stub_ stub)
                  stub)))))))
