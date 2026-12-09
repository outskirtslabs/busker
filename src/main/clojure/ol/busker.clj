(ns ol.busker
  "Public lifecycle API for Busker.

  See xref:configuration.adoc[Configuration] for the map accepted by [[start!]]
  and [[reload!]]."
  (:require
   [ol.busker.runtime :as runtime]))

(defn start!
  "Start a Busker server from `config` and return an opaque server handle.

  See xref:configuration.adoc[Configuration] for the config shape."
  [config]
  (runtime/start! config))

(defn reload!
  "Compile and activate a new runtime snapshot for `server` from `config`.

  See xref:configuration.adoc[Configuration] for the config shape."
  ([server config]
   (runtime/reload! server config))
  ([server config opts]
   (runtime/reload! server config opts)))

(defn stop!
  "Synchronously stop `server`."
  [server]
  (runtime/stop! server))

(defn state
  "Return pure runtime state for `server`.

  The returned state includes the normalized config snapshot.
  See xref:configuration.adoc[Configuration] for that config shape."
  [server]
  (runtime/state server))

(defn route-metrics
  "Return the request counters of each route of `server`, keyed by route id,
  or nil when `server` is stopping or stopped.

  ```clojure
  {:app {:requests 12
         :status {:1xx 0 :2xx 10 :3xx 0 :4xx 1 :5xx 0 :other 1}
         :bytes-sent 5120
         :req-body-bytes-received 0
         :duration-ns 3456000}}
  ```

  Busker counts a request when libh2o disposes it, with no call into the JVM.
  `:status` counts final statuses by class. `:other` counts statuses outside
  100 to 599 and requests that ended before a response head, for example
  when the client closed the connection. `:bytes-sent` counts response body
  bytes and `:req-body-bytes-received` request body bytes. `:duration-ns` is
  the sum of the times from request start to response end (or request disposal
  when a request ends before response completion), in microsecond steps. A
  reload that activates a new generation starts all counters from zero."
  [server]
  (runtime/route-metrics server))
