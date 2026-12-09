(ns ^:no-doc ol.busker.route-metrics
  "Reads the native request counters of the routes of a generation.

  The route loggers of the shim add to the counters on the worker loops with
  relaxed atomic adds and no JVM call. A read gives each counter's value at
  some time during the read. The counters of one route are not read at one
  instant, so `:requests` can differ from the sum of `:status` by the
  requests that end during the read."
  (:import
   [java.lang.foreign MemorySegment ValueLayout]
   [java.lang.invoke MethodHandle VarHandle$AccessMode]))

(set! *warn-on-reflection* true)

(def ^:private ^MethodHandle long-get-opaque
  (.toMethodHandle (.varHandle ValueLayout/JAVA_LONG)
                   VarHandle$AccessMode/GET_OPAQUE))

(def ^:private counter-paths
  "The path in a route's snapshot of each counter, in the order of
  `clj_route_metric_t`."
  [[:requests]
   [:status :other]
   [:status :1xx]
   [:status :2xx]
   [:status :3xx]
   [:status :4xx]
   [:status :5xx]
   [:bytes-sent]
   [:req-body-bytes-received]
   [:duration-ns]])

(defn snapshot
  "Returns the counters of each route of `route-ids`, in route index order,
  from `counters`, keyed by route id. Throws IllegalStateException when the
  arena of `counters` is closed."
  [route-ids ^MemorySegment counters]
  (let [route-size (* Long/BYTES (count counter-paths))]
    (into {}
          (map-indexed
           (fn [route-index route-id]
             [route-id
              (reduce (fn [m [i path]]
                        (let [offset (long (+ (* route-index route-size) (* i Long/BYTES)))
                              value (long (.invokeWithArguments long-get-opaque
                                                                (object-array [counters offset])))]
                          (assoc-in m path value)))
                      {}
                      (map-indexed vector counter-paths))]))
          route-ids)))
