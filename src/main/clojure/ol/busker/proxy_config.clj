(ns ^:no-doc ol.busker.proxy-config
  "Validates and compiles the top-level `:proxy` defaults and the `:proxy` of
  each route in `:dispatch`.

  A `:proxy` route forwards requests to its targets with stock
  `lib/handler/proxy.c`, so its requests make no JVM upcall. The options of
  a route override the top-level defaults. Upstream connections use
  HTTP/1.1.

  Busker does not offer a connection limit for a route, because H2O does not
  enforce the capacity of a socket pool when it connects."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.specs :as specs])
  (:import
   [java.util Locale]))

(set! *warn-on-reflection* true)

(def ^:private defaults
  (:default specs/proxy))

(def ^:private default-keys
  (set (keys defaults)))

(def ^:private route-keys
  (into default-keys #{:targets :balancer :preserve-host? :tunnel? :request-headers}))

(def ^:private header-command-keys
  "The `:request-headers` commands, in the order H2O runs them."
  [:unset :set :add :merge])

(def ^:private prohibited-header-names
  "Names that `h2o_headers_is_prohibited_name` rejects, and `host`, which
  `:preserve-host?` controls."
  #{"connection" "content-length" "transfer-encoding" "date" "server" "host"})

(def ^:private max-target-weight
  "H2O_SOCKETPOOL_TARGET_MAX_WEIGHT"
  256)

(defn- proxy-error
  [error msg data]
  {:msg msg
   :error error
   :data data})

(defn- header-name-valid?
  [s]
  (and (string? s) (some? (re-matches #"[!#$%&'*+\-.^_`|~0-9A-Za-z]+" s))))

(defn- header-value-valid?
  [s]
  (and (string? s) (not (re-find #"[\r\n\u0000]" s))))

(defn- lower-case
  ^String [^String s]
  (.toLowerCase s Locale/ROOT))

(defn- target-entries
  "Returns the targets of `targets` as maps, or nil when its shape is not a
  URL string or a non-empty vector."
  [targets]
  (cond
    (string? targets) [{:url targets}]
    (and (vector? targets) (seq targets)) (mapv #(if (string? %) {:url %} %) targets)))

(defn- target-errors
  [where targets]
  (if-let [entries (target-entries targets)]
    (for [target entries
          :let [{:keys [url weight]} target
                status (when (string? url)
                         (if (str/includes? url "\u0000")
                           :invalid
                           (native-proxy/target-url-status url)))]
          :when (or (not (map? target))
                    (seq (remove #{:url :weight} (keys target)))
                    (not= :ok status)
                    (and (contains? target :weight)
                         (not (and (int? weight) (<= 1 weight max-target-weight)))))]
      (proxy-error ::target-invalid
                   (str "A proxy target must be an http or https URL that H2O parses, or a map of :url and a :weight from 1 to "
                        max-target-weight ".")
                   (assoc where :target target :url-status status)))
    [(proxy-error ::targets-invalid
                  ":targets must be a URL string or a non-empty vector of URL strings or {:url :weight} maps."
                  (assoc where :targets targets))]))

(defn- request-header-errors
  [where request-headers]
  (let [shape-errors
        (if-not (and (map? request-headers)
                     (every? (set header-command-keys) (keys request-headers)))
          [(proxy-error ::request-headers-invalid
                        ":request-headers must be a map with the keys :set, :unset, :add and :merge."
                        (assoc where :request-headers request-headers))]
          (for [[command headers] request-headers
                :when (if (= :unset command)
                        (not (and (sequential? headers) (every? header-name-valid? headers)))
                        (not (and (map? headers)
                                  (every? header-name-valid? (keys headers))
                                  (every? header-value-valid? (vals headers)))))]
            (proxy-error ::request-headers-invalid
                         (if (= :unset command)
                           ":unset must be a vector of header names."
                           (str command " must map header names to values without CR, LF or NUL."))
                         (assoc where :command command :headers headers))))]
    (if (seq shape-errors)
      shape-errors
      (for [[command headers] request-headers
            header-name (if (= :unset command) headers (keys headers))
            :when (contains? prohibited-header-names (lower-case header-name))]
        (proxy-error ::request-header-prohibited
                     "Proxy :request-headers must not change connection, content-length, transfer-encoding, date, server or host."
                     (assoc where :command command :header header-name))))))

(defn- tls-errors
  [where default-verify? tls]
  (if-not (and (map? tls) (every? #{:verify? :ca-file} (keys tls)))
    [(proxy-error ::tls-invalid
                  "Proxy :tls must be a map with :verify? and :ca-file."
                  (assoc where :tls tls))]
    (let [{:keys [verify? ca-file]} tls
          effective-verify? (if (contains? tls :verify?) verify? default-verify?)]
      (cond
        (and (contains? tls :verify?) (not (boolean? verify?)))
        [(proxy-error ::tls-invalid
                      "Proxy :tls :verify? must be a boolean."
                      (assoc where :verify? verify?))]

        (and (some? ca-file) (not (and (string? ca-file) (.canRead (io/file ^String ca-file)))))
        [(proxy-error ::tls-ca-file-invalid
                      "Proxy :tls :ca-file must name a readable PEM file."
                      (assoc where :ca-file ca-file))]

        (and (some? ca-file) (false? effective-verify?))
        [(proxy-error ::tls-ca-file-invalid
                      "Proxy :tls :ca-file needs :verify? true."
                      (assoc where :ca-file ca-file))]))))

(defn- option-errors
  "Returns the errors of the options that the top-level defaults and a route
  share."
  [where default-verify? options]
  (concat
   (for [k [:connect-timeout-ms :first-byte-timeout-ms :io-timeout-ms :max-buffer-size]
         :let [v (get options k)]
         :when (and (contains? options k) (not (pos-int? v)))]
     (proxy-error ::option-invalid
                  (str "Proxy " k " must be a positive integer.")
                  (assoc where :key k :value v)))
   (let [v (:keepalive-timeout-ms options)]
     (when (and (contains? options :keepalive-timeout-ms) (not (nat-int? v)))
       [(proxy-error ::option-invalid
                     "Proxy :keepalive-timeout-ms must be zero or a positive integer."
                     (assoc where :key :keepalive-timeout-ms :value v))]))
   (when (contains? options :tls)
     (tls-errors where default-verify? (:tls options)))))

(defn- unsupported-key-errors
  [where allowed options]
  (for [k (sort-by str (remove allowed (keys options)))]
    (if (= :max-connections k)
      (proxy-error ::max-connections-unsupported
                   "Proxy routes do not support :max-connections, because H2O does not limit the connections of a socket pool."
                   where)
      (proxy-error ::option-unsupported
                   (str "Proxy option " k " is not supported.")
                   (assoc where :key k)))))

(defn- route-errors
  [route-id default-verify? options]
  (let [where {:route route-id}]
    (if-not (map? options)
      [(proxy-error ::route-proxy-invalid "Route :proxy must be a map." where)]
      (concat
       (unsupported-key-errors where route-keys options)
       (option-errors where default-verify? options)
       (if (contains? options :targets)
         (target-errors where (:targets options))
         [(proxy-error ::targets-missing "Route :proxy must have :targets." where)])
       (when (and (contains? options :balancer)
                  (not (#{:round-robin :least-conn} (:balancer options))))
         [(proxy-error ::balancer-invalid
                       "Proxy :balancer must be :round-robin or :least-conn."
                       (assoc where :balancer (:balancer options)))])
       (for [k [:preserve-host? :tunnel?]
             :when (and (contains? options k) (not (boolean? (get options k))))]
         (proxy-error ::option-invalid
                      (str "Proxy " k " must be a boolean.")
                      (assoc where :key k :value (get options k))))
       (when (contains? options :request-headers)
         (request-header-errors where (:request-headers options)))))))

(defn errors
  "Returns the validation errors of the top-level `:proxy` defaults of
  `config` and of the `:proxy` of each route in its map `:dispatch`."
  [config]
  (let [default-verify? (let [v (get-in config [:proxy :tls :verify?])]
                          (if (boolean? v) v true))]
    (vec
     (concat
      (when (contains? config :proxy)
        (let [proxy (:proxy config)]
          (if-not (map? proxy)
            [(proxy-error ::defaults-invalid "Top-level :proxy must be a map." {})]
            (concat (unsupported-key-errors {} default-keys proxy)
                    (option-errors {} true proxy)))))
      (when (map? (:dispatch config))
        (for [[route-id route] (sort-by (comp str key) (:dispatch config))
              :when (and (map? route) (contains? route :proxy))
              error (route-errors route-id default-verify? (:proxy route))]
          error))))))

(defn- compile-options
  [defaults options]
  (let [merged (merge defaults (dissoc options :tls))
        tls (merge {:verify? true} (:tls defaults) (:tls options))
        tls (if (:verify? tls) tls (dissoc tls :ca-file))]
    {:timeouts (select-keys merged [:connect-timeout-ms :first-byte-timeout-ms :io-timeout-ms
                                    :keepalive-timeout-ms :max-buffer-size])
     :tls tls}))

(defn compile-defaults
  "Compiles the valid top-level `:proxy` of `config` into `{:timeouts
  :tls}`. A route `:proxy` merges its options over these."
  [config]
  (compile-options defaults (:proxy config)))

(defn compile-route
  "Compiles the valid route `options` over the compiled top-level `defaults`.
  Returns `{:targets :balancer :preserve-host? :tunnel? :headers :timeouts
  :tls}`. `:targets` lists `{:url :weight}`. `:headers` lists `[command
  lowercase-name value]` in the order H2O runs them."
  [defaults options]
  (merge (compile-options (merge (:timeouts defaults) {:tls (:tls defaults)}) options)
         {:targets (mapv #(merge {:weight 1} %) (target-entries (:targets options)))
          :balancer (:balancer options :round-robin)
          :preserve-host? (:preserve-host? options false)
          :tunnel? (:tunnel? options false)
          :headers (vec (for [command header-command-keys
                              :let [headers (get-in options [:request-headers command])]
                              [header-name value] (if (= :unset command)
                                                    (map vector headers (repeat nil))
                                                    (sort-by key headers))]
                          [command (lower-case header-name) value]))}))

(defn tls-policies
  "Returns the set of distinct trust policies of compiled `defaults` and
  compiled `routes`. Busker builds one client `SSL_CTX` for each."
  [defaults routes]
  (into #{(:tls defaults)} (map :tls) (remove nil? routes)))
