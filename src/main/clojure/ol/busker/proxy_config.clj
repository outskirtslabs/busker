(ns ^:no-doc ol.busker.proxy-config
  "Validates and compiles the top-level `:proxy` defaults and the `:proxy` of
  each route in `:dispatch`.

  A `:proxy` route forwards requests to its targets with stock
  `lib/handler/proxy.c`, so its requests make no JVM upcall. The options of
  a route override the top-level defaults. Upstream connections use
  HTTP/1.1.

  Busker does not offer a connection limit for a route, because H2O does not
  enforce the capacity of a socket pool when it connects.

  It also validates and compiles the options of `ol.busker.proxy/forward`
  into a [[Forward]], which the response of a Ring handler hands to stock
  `lib/core/proxy.c`."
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

(def ^:private header-rules
  "The upstream request header edits of a `:proxy` route and of
  `proxy/forward`. `:commands` lists the commands in the order H2O runs
  them."
  {:request-headers {:label ":request-headers"
                     :commands [:unset :set :add :merge]
                     :invalid ::request-headers-invalid
                     :prohibited ::request-header-prohibited}
   :forward {:label ":headers"
             :commands [:unset :set :append]
             :invalid ::forward-headers-invalid
             :prohibited ::forward-header-prohibited}})

(def ^:private prohibited-header-names
  "Names that `h2o_headers_is_prohibited_name` rejects, and `host`, which is
  the authority of the target unless `:preserve-host?` keeps it."
  #{"connection" "content-length" "transfer-encoding" "date" "server" "host"})

(def ^:private max-target-weight
  "H2O_SOCKETPOOL_TARGET_MAX_WEIGHT"
  256)

(defn- proxy-error
  [error msg data]
  {:msg msg
   :error error
   :data data})

(defn- token?
  "RFC 9110 section 5.6.2: a header name or a method is a token."
  [s]
  (and (string? s) (some? (re-matches #"[!#$%&'*+\-.^_`|~0-9A-Za-z]+" s))))

(defn- header-value-valid?
  "RFC 9110 section 5.5 allows HTAB but no other control character."
  [s]
  (and (string? s) (not (re-find #"[\u0000-\u0008\u000a-\u001f\u007f]" s))))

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

(defn- header-errors
  "Returns the errors of the header edits `headers` under `rule` of
  [[header-rules]]. The errors name headers but not values, which can be
  secrets."
  [where {:keys [label commands invalid prohibited]} headers]
  (let [shape-errors
        (if-not (and (map? headers) (every? (set commands) (keys headers)))
          [(proxy-error invalid
                        (str label " must be a map with the keys " (str/join ", " commands) ".")
                        (assoc where :commands (when (map? headers) (vec (keys headers)))))]
          (for [[command edits] headers
                :when (if (= :unset command)
                        (not (and (sequential? edits) (every? token? edits)))
                        (not (and (map? edits)
                                  (every? token? (keys edits))
                                  (every? header-value-valid? (vals edits)))))]
            (proxy-error invalid
                         (if (= :unset command)
                           ":unset must be a vector of header names."
                           (str command " must map header names to string values without control characters."))
                         (assoc where :command command))))]
    (if (seq shape-errors)
      shape-errors
      (for [[command edits] headers
            header-name (if (= :unset command) edits (keys edits))
            :when (contains? prohibited-header-names (lower-case header-name))]
        (proxy-error prohibited
                     (str "Proxy " label " must not change connection, content-length, transfer-encoding, date, server or host.")
                     (assoc where :command command :header header-name))))))

(defn- compile-headers
  "Returns the header edits `headers` under `rule` of [[header-rules]] as
  `[command lowercase-name value]` in the order H2O runs them."
  [{:keys [commands]} headers]
  (vec (for [command commands
             :let [edits (get headers command)]
             [header-name value] (if (= :unset command)
                                   (map vector edits (repeat nil))
                                   (sort-by key edits))]
         [command (lower-case header-name) value])))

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
         (header-errors where (:request-headers header-rules) (:request-headers options)))))))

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
          :headers (compile-headers (:request-headers header-rules) (:request-headers options))}))

(defn tls-policies
  "Returns the set of distinct trust policies of compiled `defaults` and
  compiled `routes`. Busker builds one client `SSL_CTX` for each."
  [defaults routes]
  (into #{(:tls defaults)} (map :tls) (remove nil? routes)))

;;; proxy/forward

(deftype Forward [^String url ^String method headers])

(defn forward->map
  "Returns `{:url :method :headers}` for a compiled [[Forward]]."
  [^Forward forward]
  {:url (.-url forward)
   :method (.-method forward)
   :headers (.-headers forward)})

(def ^:private forward-keys
  #{:url :method :headers})

(defn- method-name
  "Returns the request method of the `:method` option `method`, a keyword in
  upper case or a string as it is, or nil when it is not a token."
  [method]
  (let [s (cond
            (keyword? method) (.toUpperCase ^String (name method) Locale/ROOT)
            (string? method) method)]
    (when (token? s) s)))

(defn- forward-url-status
  [url]
  (when (string? url)
    ;; A C string ends at NUL, so H2O would see only the part before it.
    (if (str/includes? url "\u0000")
      :invalid
      (native-proxy/forward-url-status url))))

(defn- forward-errors
  "Returns the errors of the `proxy/forward` options `opts`. The errors leave
  out the URL and header values, which can hold secrets."
  [opts]
  (if-not (map? opts)
    [(proxy-error ::forward-invalid "proxy/forward takes a map of :url, :method and :headers." {})]
    (concat
     (for [k (sort-by str (remove forward-keys (keys opts)))]
       (proxy-error ::forward-option-unsupported
                    (str "proxy/forward option " k " is not supported.")
                    {:key k}))
     (let [status (forward-url-status (:url opts))]
       (when-not (= :ok status)
         [(proxy-error ::forward-url-invalid
                       "proxy/forward :url must be an absolute http or https URL that H2O parses, of printable ASCII and without a fragment."
                       {:url-status status})]))
     (when (and (some? (:method opts)) (nil? (method-name (:method opts))))
       [(proxy-error ::forward-method-invalid
                     "proxy/forward :method must be a keyword or a method name."
                     {:method (:method opts)})])
     (when (some? (:headers opts))
       (header-errors {} (:forward header-rules) (:headers opts))))))

(defn compile-forward
  "Returns the [[Forward]] of the `ol.busker.proxy/forward` options `opts`:
  the `:url`, the `:method` as a string or nil to keep the method of the
  request, and the `:headers` edits as `[command lowercase-name value]` in
  the order H2O runs them. Throws `ex-info` with the `:errors` of invalid
  options."
  [opts]
  (let [errors (vec (forward-errors opts))]
    (when (seq errors)
      (throw (ex-info (str "Invalid proxy/forward options: " (str/join " " (map :msg errors)))
                      {:errors errors})))
    (->Forward (:url opts)
               (some-> (:method opts) method-name)
               (compile-headers (:forward header-rules) (:headers opts)))))
