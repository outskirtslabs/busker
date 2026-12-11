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
   [clojure.set :as set]
   [ol.busker.proxy-config :as proxy-config]))

(set! *warn-on-reflection* true)

(def ^:private in-place-top-keys
  #{:dispatch :proxy})

(def ^:private handler-route-in-place-keys
  #{:handler :on-log :headers})

(def ^:private proxy-route-in-place-keys
  #{:on-log :proxy :headers})

(def ^:private proxy-default-in-place-keys
  #{:connect-timeout-ms :first-byte-timeout-ms :io-timeout-ms
    :keepalive-timeout-ms :max-buffer-size :tls})

(def ^:private proxy-option-in-place-keys
  (into proxy-default-in-place-keys
        #{:targets :balancer :preserve-host? :tunnel? :request-headers}))

(def ^:private proxy-tls-keys
  #{:verify? :ca-file})

(defn- same-entry?
  [a b k]
  (and (= (contains? a k) (contains? b k))
       (= (get a k) (get b k))))

(defn- valid-proxy-tls?
  [m]
  (or (not (contains? m :tls))
      (let [tls (:tls m)]
        (and (map? tls)
             (every? proxy-tls-keys (keys tls))))))

(defn- valid-proxy-defaults?
  [comparison]
  (or (not (contains? comparison :proxy))
      (let [proxy-defaults (:proxy comparison)]
        (and (map? proxy-defaults)
             (every? proxy-default-in-place-keys (keys proxy-defaults))
             (valid-proxy-tls? proxy-defaults)))))

(defn- classify-proxy-options
  [old-defaults new-defaults old-proxy new-proxy]
  (if (and (map? old-proxy)
           (map? new-proxy)
           (every? proxy-option-in-place-keys (keys old-proxy))
           (every? proxy-option-in-place-keys (keys new-proxy))
           (valid-proxy-tls? old-proxy)
           (valid-proxy-tls? new-proxy))
    (let [old-eff (proxy-config/effective-route-options old-defaults old-proxy)
          new-eff (proxy-config/effective-route-options new-defaults new-proxy)]
      (if (and (some? old-eff) (some? new-eff))
        (not= old-eff new-eff)
        :full-generation))
    :full-generation))

(defn- classify-optional-field
  "Classifies an optional route field (`:on-log` or `:headers`). Escalates to
  `:full-generation` only when both values are nil yet key presence differs, so
  explicit nil values still go through validation rather than classifying as
  `:unchanged`."
  [old-route new-route k]
  (let [old-v (get old-route k)
        new-v (get new-route k)]
    (cond
      (not= old-v new-v) true
      (not= (contains? old-route k) (contains? new-route k)) :full-generation
      :else false)))

(defn- classify-route
  "Classifies one route present in both `old-dispatch` and `new-dispatch`.
  Returns `:full-generation` when the route changed structurally, or a map of
  in-place changes (`{:handler? bool :on-log? bool :headers? bool :proxy? bool}`)."
  [old-defaults new-defaults old-route new-route]
  (cond
    (not (and (map? old-route) (map? new-route)))
    (if (= old-route new-route)
      {:handler? false :on-log? false :headers? false :proxy? false}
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
            (let [on-log-change (classify-optional-field old-route new-route :on-log)
                  headers-change (classify-optional-field old-route new-route :headers)
                  proxy-change (if old-proxy?
                                 (classify-proxy-options old-defaults new-defaults
                                                         (:proxy old-route)
                                                         (:proxy new-route))
                                 false)]
              (if (or (= :full-generation on-log-change)
                      (= :full-generation headers-change)
                      (= :full-generation proxy-change))
                :full-generation
                (let [handler-changed? (and old-handler?
                                            (not= (:handler old-route)
                                                  (:handler new-route)))]
                  {:handler? handler-changed?
                   :on-log? (boolean on-log-change)
                   :headers? (boolean headers-change)
                   :proxy? (boolean proxy-change)})))))))))

(defn- classify-dispatch
  [old-defaults new-defaults old-dispatch new-dispatch]
  (cond
    (not (and (map? old-dispatch) (map? new-dispatch)))
    (if (= old-dispatch new-dispatch)
      {}
      :full-generation)

    (not= (set (keys old-dispatch)) (set (keys new-dispatch)))
    :full-generation

    :else
    (reduce (fn [changes [route-id old-route]]
              (let [result (classify-route old-defaults new-defaults
                                           old-route (get new-dispatch route-id))]
                (if (= :full-generation result)
                  (reduced :full-generation)
                  (cond-> changes
                    (:handler? result) (update :handlers (fnil conj #{}) route-id)
                    (:on-log? result) (update :on-logs (fnil conj #{}) route-id)
                    (:headers? result) (update :headers (fnil conj #{}) route-id)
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
                      (contains? new-comparison :dispatch))
                   (valid-proxy-defaults? old-comparison)
                   (valid-proxy-defaults? new-comparison))
        {:mode :full-generation}
        (let [old-defaults (proxy-config/effective-defaults (:proxy old-comparison))
              new-defaults (proxy-config/effective-defaults (:proxy new-comparison))
              global-proxy-changed? (not= old-defaults new-defaults)
              dispatch-result (if (contains? old-comparison :dispatch)
                                (classify-dispatch old-defaults new-defaults
                                                   (:dispatch old-comparison)
                                                   (:dispatch new-comparison))
                                {})]
          (if (= :full-generation dispatch-result)
            {:mode :full-generation}
            (let [changes (cond-> dispatch-result
                            global-proxy-changed? (assoc :global-proxy? true))]
              (cond
                (seq changes) {:mode :in-place :changes changes}
                (= old-comparison new-comparison) {:mode :unchanged}
                :else {:mode :in-place :changes {}}))))))))
