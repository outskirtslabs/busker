(ns ^:no-doc ol.busker.lifecycle.diff
  "Pure reload classifier for Busker configuration snapshots.

  Compares the active comparison snapshot against the next comparison
  snapshot using an explicit allowlist of in-place updatable fields so any
  unknown or structural difference escalates to `:full-generation`.

  ## Return Shapes

  - `{:mode :unchanged}` when nothing changed and neither `force?` nor
    `failed-worker?` is set.
  - `{:mode :in-place :changes {...}}` when every difference fits an in-place
    update on the active generation.
  - `{:mode :full-generation}` for structural changes, mixed structural and
    in-place changes, `force?`, or `failed-worker?`."
  (:require
   [clojure.set :as set]))

(set! *warn-on-reflection* true)

(def ^:private in-place-top-keys
  #{:dispatch})

(def ^:private handler-route-in-place-keys
  #{:handler :on-log})

(def ^:private proxy-route-in-place-keys
  #{:on-log :proxy})

(def ^:private proxy-option-in-place-keys
  #{:targets :balancer :preserve-host? :tunnel? :request-headers
    :connect-timeout-ms :first-byte-timeout-ms :io-timeout-ms
    :keepalive-timeout-ms :max-buffer-size :tls})

(defn- same-entry?
  [a b k]
  (and (= (contains? a k) (contains? b k))
       (= (get a k) (get b k))))

(defn- classify-proxy-options
  [old-proxy new-proxy]
  (cond
    (= old-proxy new-proxy) false
    (and (map? old-proxy)
         (map? new-proxy)
         (every? proxy-option-in-place-keys (keys old-proxy))
         (every? proxy-option-in-place-keys (keys new-proxy)))
    true
    :else :full-generation))

(defn- classify-route
  "Classifies one route present in both `old-dispatch` and `new-dispatch`.
  Returns `:full-generation` when the route changed structurally, or a map of
  in-place changes (`{:handler? bool :on-log? bool :proxy? bool}`)."
  [old-route new-route]
  (cond
    (not (and (map? old-route) (map? new-route)))
    (if (= old-route new-route)
      {:handler? false :on-log? false :proxy? false}
      :full-generation)

    :else
    (let [old-handler? (contains? old-route :handler)
          new-handler? (contains? new-route :handler)
          old-proxy? (contains? old-route :proxy)
          new-proxy? (contains? new-route :proxy)]
      (if-not (and (= old-handler? new-handler?)
                   (= old-proxy? new-proxy?)
                   (not= old-handler? old-proxy?))
        :full-generation
        (let [allowed-keys (if old-handler?
                             handler-route-in-place-keys
                             proxy-route-in-place-keys)
              other-keys (set/difference (into (set (keys old-route)) (keys new-route))
                                         allowed-keys)]
          (if-not (every? #(same-entry? old-route new-route %) other-keys)
            :full-generation
            (let [on-log-key-same? (= (contains? old-route :on-log)
                                      (contains? new-route :on-log))
                  old-on-log (:on-log old-route)
                  new-on-log (:on-log new-route)]
              (if-not (and on-log-key-same?
                           (= (some? old-on-log) (some? new-on-log)))
                :full-generation
                (let [proxy-change (if old-proxy?
                                     (classify-proxy-options (:proxy old-route)
                                                             (:proxy new-route))
                                     false)]
                  (if (= :full-generation proxy-change)
                    :full-generation
                    (let [on-log-changed? (and (some? old-on-log)
                                               (not= old-on-log new-on-log))
                          handler-changed? (and old-handler?
                                                (not= (:handler old-route)
                                                      (:handler new-route)))]
                      {:handler? handler-changed?
                       :on-log? on-log-changed?
                       :proxy? (boolean proxy-change)})))))))))))

(defn- classify-dispatch
  [old-dispatch new-dispatch]
  (cond
    (not (and (map? old-dispatch) (map? new-dispatch)))
    (if (= old-dispatch new-dispatch)
      {}
      :full-generation)

    (not= (set (keys old-dispatch)) (set (keys new-dispatch)))
    :full-generation

    :else
    (reduce (fn [changes [route-id old-route]]
              (let [result (classify-route old-route (get new-dispatch route-id))]
                (if (= :full-generation result)
                  (reduced :full-generation)
                  (cond-> changes
                    (:handler? result) (update :handlers (fnil conj #{}) route-id)
                    (:on-log? result) (update :on-logs (fnil conj #{}) route-id)
                    (:proxy? result) (update :proxies (fnil conj #{}) route-id)))))
            {}
            old-dispatch)))

(defn classify
  "Classifies a reload from the active comparison snapshot to the next
  comparison snapshot.

  Options map keys:
  - `:old-comparison` - active comparison snapshot
  - `:new-comparison` - next comparison snapshot
  - `:force?` - when true, always returns `{:mode :full-generation}`
  - `:failed-worker?` - when true, always returns `{:mode :full-generation}`"
  [{:keys [old-comparison new-comparison force? failed-worker?]}]
  (cond
    (or force? failed-worker?)
    {:mode :full-generation}

    (not (and (map? old-comparison) (map? new-comparison)))
    {:mode :full-generation}

    :else
    (let [all-keys (into (set (keys old-comparison)) (keys new-comparison))
          structural-keys (set/difference all-keys in-place-top-keys)]
      (if-not (and (every? #(same-entry? old-comparison new-comparison %) structural-keys)
                   (= (contains? old-comparison :dispatch)
                      (contains? new-comparison :dispatch)))
        {:mode :full-generation}
        (let [dispatch-result (if (contains? old-comparison :dispatch)
                                (classify-dispatch (:dispatch old-comparison)
                                                   (:dispatch new-comparison))
                                {})]
          (cond
            (= :full-generation dispatch-result) {:mode :full-generation}
            (empty? dispatch-result) {:mode :unchanged}
            :else {:mode :in-place :changes dispatch-result}))))))
