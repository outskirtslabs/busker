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
  `lib/core/proxy.c` or to a route of the accepting entrypoint."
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
  (into default-keys #{:targets :balancer :host-header :tunnel? :request-headers}))

(def ^:private prohibited-header-names
  "Names that `h2o_headers_is_prohibited_name` rejects, and `host`, which
  `:host-header` controls."
  #{"connection" "content-length" "transfer-encoding" "date" "server" "host"})

(def ^:private local-forward-prohibited-header-names
  "Local route forwards also disallow `expect`, because the shim settles
  `100-continue` before applying header edits."
  (conj prohibited-header-names "expect"))

(def ^:private header-rules
  "The upstream request header edits of a `:proxy` route and of
  `proxy/forward`. `:commands` lists the commands in the order H2O runs
  them."
  {:request-headers {:label ":request-headers"
                     :commands [:unset :set :add :merge]
                     :invalid ::request-headers-invalid
                     :prohibited ::request-header-prohibited
                     :prohibited-names prohibited-header-names
                     :prohibited-text "connection, content-length, transfer-encoding, date, server or host"}
   :forward {:label ":headers"
             :commands [:unset :set :append]
             :invalid ::forward-headers-invalid
             :prohibited ::forward-header-prohibited
             :prohibited-names prohibited-header-names
             :prohibited-text "connection, content-length, transfer-encoding, date, server or host"}
   :forward-local {:label ":headers"
                   :commands [:unset :set :append]
                   :invalid ::forward-headers-invalid
                   :prohibited ::forward-header-prohibited
                   :prohibited-names local-forward-prohibited-header-names
                   :prohibited-text "connection, content-length, transfer-encoding, date, server, host or expect"}})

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
  URL string or a vector."
  [targets]
  (cond
    (string? targets) [{:url targets}]
    (vector? targets) (mapv #(if (string? %) {:url %} %) targets)))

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
                  ":targets must be a URL string or a vector of URL strings or {:url :weight} maps."
                  (assoc where :targets targets))]))

(defn- header-errors
  "Returns the errors of the header edits `headers` under `rule` of
  [[header-rules]]. The errors name headers but not values, which can be
  secrets."
  [where {:keys [label commands invalid prohibited prohibited-names prohibited-text]} headers]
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
            :when (contains? prohibited-names (lower-case header-name))]
        (proxy-error prohibited
                     (str "Proxy " label " must not change " prohibited-text ".")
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

(defn- valid-host-header?
  [v]
  (or (= :preserve v)
      (= :target v)
      (and (string? v)
           (not (str/includes? v "\u0000"))
           (= :ok (native-proxy/host-header-status v)))))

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
       (when (and (contains? options :host-header)
                  (not (valid-host-header? (:host-header options))))
         [(proxy-error ::option-invalid
                       "Proxy :host-header must be :preserve, :target, or a valid authority string."
                       (assoc where :key :host-header :value (:host-header options)))])
       (when (and (contains? options :tunnel?)
                  (not (boolean? (:tunnel? options))))
         [(proxy-error ::option-invalid
                       "Proxy :tunnel? must be a boolean."
                       (assoc where :key :tunnel? :value (:tunnel? options)))])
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
        tls (if (and (:verify? tls) (some? (:ca-file tls)))
              tls
              (dissoc tls :ca-file))]
    {:timeouts (select-keys merged [:connect-timeout-ms :first-byte-timeout-ms :io-timeout-ms
                                    :keepalive-timeout-ms :max-buffer-size])
     :tls tls}))

(defn effective-defaults
  "Returns the effective `{:timeouts :tls}` map of top-level `:proxy` defaults
  `proxy-defaults` merged over Busker's built-in defaults."
  [proxy-defaults]
  (compile-options defaults proxy-defaults))

(defn- compilable-request-headers?
  [options]
  (if-not (contains? options :request-headers)
    true
    (let [headers (:request-headers options)]
      (and (map? headers)
           (every? #{:unset :set :add :merge} (keys headers))
           (every? (fn [[cmd edits]]
                     (if (= :unset cmd)
                       (and (sequential? edits) (every? string? edits))
                       (and (map? edits)
                            (every? string? (keys edits)))))
                   headers)))))

(defn compile-defaults
  "Compiles the valid top-level `:proxy` of `config` into `{:timeouts
  :tls}`. A route `:proxy` merges its options over these."
  [config]
  (effective-defaults (:proxy config)))

(defn compile-route
  "Compiles the valid route `options` over the compiled top-level `defaults`.
  Returns `{:targets :balancer :host-header :tunnel? :headers :timeouts
  :tls}`. `:targets` lists `{:url :weight}`. `:headers` lists `[command
  lowercase-name value]` in the order H2O runs them."
  [defaults options]
  (merge (compile-options (merge (:timeouts defaults) {:tls (:tls defaults)}) options)
         {:targets (mapv #(merge {:weight 1} %) (target-entries (:targets options)))
          :balancer (:balancer options :round-robin)
          :host-header (:host-header options :preserve)
          :tunnel? (:tunnel? options false)
          :headers (compile-headers (:request-headers header-rules) (:request-headers options))}))

(defn effective-route-options
  "Returns the compiled route proxy policy of `route-options` over the
  compiled `eff-defaults` (from [[effective-defaults]] or [[compile-defaults]]),
  or nil when `:targets` or `:request-headers` does not have a compilable
  shape."
  [eff-defaults route-options]
  (let [entries (when (contains? route-options :targets)
                  (target-entries (:targets route-options)))]
    (when (and (some? entries)
               (every? map? entries)
               (compilable-request-headers? route-options))
      (compile-route eff-defaults route-options))))

(defn tls-policies
  "Returns the set of distinct trust policies of compiled `defaults` and
  compiled `routes`. Busker builds one client `SSL_CTX` for each."
  [defaults routes]
  (into #{(:tls defaults)} (map :tls) (remove nil? routes)))

;;; proxy/forward

(deftype Forward [^String url ^String path ^String host ^String method headers])

(defn forward->map
  "Returns `{:url :path :host :method :headers}` for a compiled [[Forward]]."
  [^Forward forward]
  {:url (.-url forward)
   :path (.-path forward)
   :host (.-host forward)
   :method (.-method forward)
   :headers (.-headers forward)})

(def ^:private forward-keys
  #{:url :path :host :method :headers})

(defn- method-name
  "Returns the request method of the `:method` option `method`, a keyword in
  upper case or a string as it is, or nil when it is not a token."
  [method]
  (let [s (cond
            (keyword? method) (.toUpperCase ^String (name method) Locale/ROOT)
            (string? method) method)]
    (when (token? s) s)))

(defn- native-status
  "Returns the status of the native check `check` for the string `s`, or
  `:invalid` for a string with NUL, because a C string ends at NUL and the
  check would see only the part before it."
  [check s]
  (when (string? s)
    (if (str/includes? s "\u0000")
      :invalid
      (check s))))

(defn- forward-target-errors
  "Returns the errors of `:url`, `:path` and `:host`. A forward goes to a
  `:url`, or to the route of the accepting entrypoint at `:path` and `:host`."
  [{:keys [url path host]}]
  (cond
    (= (some? url) (some? path))
    [(proxy-error ::forward-target-invalid
                  "proxy/forward needs either :url or :path."
                  {:keys (vec (filter some? [(when url :url) (when path :path)]))})]

    (some? url)
    (concat
     (let [status (native-status native-proxy/forward-url-status url)]
       (when-not (= :ok status)
         [(proxy-error ::forward-url-invalid
                       "proxy/forward :url must be an absolute http or https URL that H2O parses, of printable ASCII and without a fragment."
                       {:url-status status})]))
     (when (some? host)
       [(proxy-error ::forward-target-invalid
                     "proxy/forward :host goes with :path, not with :url, whose authority is the host."
                     {:keys [:url :host]})]))

    :else
    (concat
     (when-not (= :ok (native-status native-proxy/forward-path-status path))
       [(proxy-error ::forward-path-invalid
                     "proxy/forward :path must start with / and be printable ASCII without a fragment."
                     {})])
     (when (and (some? host) (not= :ok (native-status native-proxy/forward-host-status host)))
       [(proxy-error ::forward-host-invalid
                     "proxy/forward :host must be a host with an optional port, of printable ASCII."
                     {})]))))

(defn- forward-errors
  "Returns the errors of the `proxy/forward` options `opts`. The errors leave
  out the URL, path, host and header values, which can hold secrets."
  [opts]
  (if-not (map? opts)
    [(proxy-error ::forward-invalid "proxy/forward takes a map of :url or :path and :host, :method and :headers." {})]
    (concat
     (for [k (sort-by str (remove forward-keys (keys opts)))]
       (proxy-error ::forward-option-unsupported
                    (str "proxy/forward option " k " is not supported.")
                    {:key k}))
     (forward-target-errors opts)
     (when (and (some? (:method opts)) (nil? (method-name (:method opts))))
       [(proxy-error ::forward-method-invalid
                     "proxy/forward :method must be a keyword or a method name."
                     {:method (:method opts)})])
     (when (some? (:headers opts))
       (header-errors {}
                      ((if (some? (:path opts)) :forward-local :forward) header-rules)
                      (:headers opts))))))

(defn compile-forward
  "Returns the [[Forward]] of the `ol.busker.proxy/forward` options `opts`:
  the `:url`, or the `:path` and the `:host` or nil to keep the authority of
  the request, the `:method` as a string or nil to keep the method of the
  request, and the `:headers` edits as `[command lowercase-name value]` in
  the order H2O runs them. Throws `ex-info` with the `:errors` of invalid
  options."
  [opts]
  (let [errors (vec (forward-errors opts))]
    (when (seq errors)
      (throw (ex-info (str "Invalid proxy/forward options: " (str/join " " (map :msg errors)))
                      {:errors errors})))
    (->Forward (:url opts)
               (:path opts)
               (:host opts)
               (some-> (:method opts) method-name)
               (compile-headers (:forward header-rules) (:headers opts)))))
