(ns ^:no-doc ol.busker.config
  "Internal configuration parsing, validation, normalization, and compilation."
  (:require
   [clojure.walk :as walk]
   [clojure.string :as str]
   [ol.busker.proxy-config :as proxy-config]
   [ol.busker.routes :as routes]
   [ol.busker.specs :as specs]
   [ol.clave.crypto.impl.parse-ip :as parse-ip]
   [ol.clave.storage :as storage])
  (:import
   [java.io File]))

(defn port-string?
  [s]
  (when (string? s)
    (when (re-matches #"\d+" s)
      (let [port (Long/parseLong s)]
        (<= 1 port 65535)))))

(defn parse-port
  [s]
  (when (port-string? s)
    (Long/parseLong s)))

(defn parse-tcp-bind-address
  [s]
  (when (string? s)
    (cond
      (str/starts-with? s ":")
      (when-let [port (parse-port (subs s 1))]
        {:address nil :port port})

      (str/starts-with? s "[")
      (when-let [[_ host port] (re-matches #"\[([^\]]+)\]:(\d+)" s)]
        (when-let [port (parse-port port)]
          {:address host :port port}))

      :else
      (let [idx (.lastIndexOf ^String s ":")]
        (when (pos? idx)
          (let [host (subs s 0 idx)
                port (subs s (inc idx))]
            (when (and (not (str/blank? host))
                       (not (str/includes? host ":")))
              (when-let [port (parse-port port)]
                {:address host :port port}))))))))

(defn parse-unix-bind-address
  [s]
  (when (string? s)
    (when (or (re-matches #"unix:/.+" s)
              (re-matches #"unix:@.+" s))
      {:unix (subs s 5)})))

(defn unix-bind-address?
  [s]
  (boolean (parse-unix-bind-address s)))

(defn parse-bind-address
  [s]
  (or (parse-tcp-bind-address s)
      (parse-unix-bind-address s)))

(defn bind-address?
  [s]
  (some? (parse-bind-address s)))

(defn parse-bind
  [bind]
  (let [binds (cond
                (string? bind) [bind]
                (vector? bind) bind
                :else (throw (ex-info "Invalid :bind value."
                                      {:bind bind})))]
    (when (empty? binds)
      (throw (ex-info "Bind must include at least one address."
                      {:bind bind})))
    (mapv (fn [addr]
            (or (parse-bind-address addr)
                (throw (ex-info "Invalid bind address."
                                {:bind addr}))))
          binds)))

(defn- qualified-symbol-ref?
  [v]
  (and (symbol? v)
       (namespace v)
       (name v)))

(defn- callable-value?
  [v]
  (and (ifn? v)
       (not (vector? v))
       (not (map? v))
       (not (set? v))
       (not (symbol? v))
       (not (keyword? v))
       (not (string? v))))

(defn- deep-merge
  [& values]
  (if (every? map? values)
    (apply merge-with deep-merge values)
    (last values)))

(defn- bind-values
  [bind]
  (cond
    (string? bind) [bind]
    (vector? bind) bind
    :else nil))

(defn- config-error
  [error msg data]
  {:msg msg
   :error error
   :data data})

(def ^:private supported-session-ticket-keys
  #{:disabled?
    :persistence
    :max-keys
    :lifetime-seconds})

(defn- entrypoint-error
  [entrypoint-id error msg data]
  {:msg msg
   :error error
   :data (merge {:entrypoint entrypoint-id} data)})

(defn- maybe-add-error
  [errors pred error-fn]
  (if pred
    (conj errors (error-fn))
    errors))

(defn validate-bind-address
  [errors entrypoint-id idx addr]
  (cond
    (not (string? addr))
    (conj errors (entrypoint-error entrypoint-id
                                   ::entrypoint-bind-address-type
                                   "Bind address must be a string."
                                   {:bind addr
                                    :index idx
                                    :type (.getName (class addr))}))

    (str/blank? addr)
    (conj errors (entrypoint-error entrypoint-id
                                   ::entrypoint-bind-address-blank
                                   "Bind address must not be blank."
                                   {:bind addr
                                    :index idx}))

    (bind-address? addr)
    errors

    :else
    (conj errors (entrypoint-error entrypoint-id
                                   ::entrypoint-bind-address-invalid
                                   "Bind address must be a valid address string."
                                   {:bind addr
                                    :index idx}))))

(defn validate-bind
  [errors entrypoint-id entrypoint]
  (let [bind (:bind entrypoint)
        binds (bind-values bind)]
    (cond
      (nil? binds)
      (conj errors (entrypoint-error entrypoint-id
                                     ::entrypoint-bind-type
                                     "Bind must be a string or vector of strings."
                                     {:bind bind}))

      (empty? binds)
      (conj errors (entrypoint-error entrypoint-id
                                     ::entrypoint-bind-empty
                                     "Bind must include at least one address."
                                     {:bind bind}))

      :else
      (reduce-kv (fn [errs idx addr]
                   (validate-bind-address errs entrypoint-id idx addr))
                 errors
                 (vec binds)))))

(defn- wildcard-host?
  [host]
  (or (nil? host)
      (= host "0.0.0.0")
      (= host "::")))

(defn- ip-families
  [host]
  (if (nil? host)
    #{:ipv4 :ipv6}
    (when-let [[bytes] (parse-ip/ip-string->bytes host)]
      (case (alength ^bytes bytes)
        4 #{:ipv4}
        16 #{:ipv6}))))

(defn- bind-conflict?
  [a b]
  (cond
    (and (:unix a) (:unix b))
    (= (:unix a) (:unix b))

    (or (:unix a) (:unix b))
    false

    :else
    (and (= (:port a) (:port b))
         (or (= (:address a) (:address b))
             (and (or (wildcard-host? (:address a))
                      (wildcard-host? (:address b)))
                  (let [families-a (ip-families (:address a))
                        families-b (ip-families (:address b))]
                    (or (nil? families-a)
                        (nil? families-b)
                        (boolean (some families-a families-b)))))))))

(defn- validate-entrypoint-conflicts
  [entrypoints]
  (let [parsed (mapcat (fn [[entrypoint-id entrypoint]]
                         (map (fn [bind]
                                {:entrypoint entrypoint-id
                                 :bind bind
                                 :parsed (parse-bind-address bind)})
                              (or (bind-values (:bind entrypoint)) [])))
                       entrypoints)]
    (loop [errors []
           [current & remaining] parsed]
      (if-not current
        errors
        (let [conflicts (filter #(bind-conflict? (:parsed current)
                                                 (:parsed %))
                                remaining)
              errors (into errors
                           (map (fn [conflict]
                                  (entrypoint-error
                                   (:entrypoint current)
                                   ::entrypoint-bind-conflict
                                   "Entrypoints must not bind conflicting addresses."
                                   {:bind (:bind current)
                                    :conflict-entrypoint (:entrypoint conflict)
                                    :conflict-bind (:bind conflict)}))
                                conflicts))]
          (recur errors remaining))))))

(defn- validate-tls-load-entry
  [errors entry]
  (let [{:keys [type path cert-file key-file]} entry]
    (case type
      :folder
      (-> errors
          (maybe-add-error
           (not (string? path))
           #(config-error ::tls-folder-path-missing
                          "TLS folder entries require :path."
                          {:entry entry}))
          (maybe-add-error
           (and (string? path)
                (not (.isDirectory (File. ^String path))))
           #(config-error ::tls-folder-not-found
                          "TLS certificate folder was not found."
                          {:path path})))

      :pem
      (-> errors
          (maybe-add-error
           (not (string? cert-file))
           #(config-error ::tls-missing-cert-file
                          "TLS PEM entries require :cert-file."
                          {:entry entry}))
          (maybe-add-error
           (not (string? key-file))
           #(config-error ::tls-missing-key-file
                          "TLS PEM entries require :key-file."
                          {:entry entry}))
          (maybe-add-error
           (and (string? cert-file)
                (not (.exists (File. ^String cert-file))))
           #(config-error ::tls-cert-file-not-found
                          "TLS certificate file not found."
                          {:cert-file cert-file}))
          (maybe-add-error
           (and (string? key-file)
                (not (.exists (File. ^String key-file))))
           #(config-error ::tls-key-file-not-found
                          "TLS private key file not found."
                          {:key-file key-file})))

      (conj errors
            (config-error ::tls-load-type-invalid
                          "TLS certificate load entries must use :type :folder or :pem."
                          {:entry entry})))))

(defn- global-certificates-present?
  [config]
  (let [tls (:tls config)]
    (or (seq (get-in tls [:certificates :load]))
        (seq (get-in tls [:certificates :manage])))))

(defn- non-negative-decimal-str?
  [s]
  (and (string? s) (some? (re-matches #"(?:0|[1-9][0-9]*)" s))))

(defn- parse-ipv4-octets
  [s]
  (let [parts (str/split s #"\." -1)]
    (when (== 4 (count parts))
      (loop [i 0
             acc (transient [])]
        (if (== i 4)
          (persistent! acc)
          (let [part (nth parts i)]
            (when (and (non-negative-decimal-str? part)
                       (<= (count part) 3))
              (let [n (Long/parseLong part)]
                (when (<= 0 n 255)
                  (recur (inc i) (conj! acc n)))))))))))

(defn- parse-v6-groups
  [s allow-v4-tail?]
  (if (empty? s)
    []
    (let [parts (str/split s #":" -1)
          n (count parts)]
      (loop [i 0
             acc (transient [])]
        (if (== i n)
          (persistent! acc)
          (let [part (nth parts i)]
            (cond
              (empty? part)
              nil

              (and allow-v4-tail?
                   (== i (dec n))
                   (str/includes? part "."))
              (when-let [[b0 b1 b2 b3] (parse-ipv4-octets part)]
                (-> acc
                    (conj! (bit-or (bit-shift-left b0 8) b1))
                    (conj! (bit-or (bit-shift-left b2 8) b3))
                    persistent!))

              (re-matches #"[0-9a-fA-F]{1,4}" part)
              (recur (inc i) (conj! acc (Long/parseLong part 16)))

              :else
              nil)))))))

(defn- parse-ipv6-bytes
  [^String s]
  (when (and (not (str/includes? s "["))
             (not (str/includes? s "]"))
             (not (str/includes? s ":::")))
    (let [idx (.indexOf s "::")
          groups
          (if (neg? idx)
            (let [gs (parse-v6-groups s true)]
              (when (and gs (== 8 (count gs)))
                gs))
            (when (neg? (.indexOf s "::" (+ idx 2)))
              (let [left (parse-v6-groups (subs s 0 idx) false)
                    right (parse-v6-groups (subs s (+ idx 2)) true)]
                (when (and left right (< (+ (count left) (count right)) 8))
                  (let [zeros (- 8 (count left) (count right))]
                    (into (into left (repeat zeros 0)) right))))))]
      (when groups
        (let [bs (byte-array 16)]
          (dotimes [i 8]
            (let [g (long (nth groups i))]
              (aset-byte bs (* 2 i) (unchecked-byte (bit-shift-right g 8)))
              (aset-byte bs (inc (* 2 i)) (unchecked-byte (bit-and g 0xff)))))
          bs)))))

(defn- ipv4-mapped-ipv6?
  [^bytes bs]
  (and (every? #(zero? (aget bs (int %))) (range 10))
       (== 0xff (bit-and 0xff (aget bs 10)))
       (== 0xff (bit-and 0xff (aget bs 11)))))

(defn- mask-ipv6-bytes
  [^bytes bs ^long prefix-len]
  (let [out (byte-array 16)
        full-bytes (quot prefix-len 8)
        rem-bits (rem prefix-len 8)]
    (when (pos? full-bytes)
      (System/arraycopy bs 0 out 0 full-bytes))
    (when (pos? rem-bits)
      (let [mask (bit-and 0xff (bit-shift-left 0xff (- 8 rem-bits)))]
        (aset-byte out full-bytes
                   (unchecked-byte (bit-and (aget bs full-bytes) mask)))))
    out))

(defn parse-trusted-proxy-entry
  "Parses one `:trusted-proxies` entry into `{:ok parsed}` or
  `{:error error-key :msg message}`.

  Valid entries are `:unix`, IPv4 addresses or CIDRs (`0..32`), and IPv6
  addresses or CIDRs (`0..128`). IPv4-mapped IPv6 addresses and CIDRs are
  rejected."
  [entry]
  (cond
    (= :unix entry)
    {:ok {:type :unix}}

    (not (string? entry))
    {:error ::entrypoint-trusted-proxy-invalid
     :msg "Trusted proxy entries must be IPv4/IPv6 CIDR strings or :unix."}

    (or (empty? entry)
        (not (every? (fn [^Character ch]
                       (let [c (int ch)]
                         (and (>= c 0x21) (<= c 0x7e) (not= ch \%))))
                     entry)))
    {:error ::entrypoint-trusted-proxy-invalid
     :msg "Trusted proxy CIDR must be a non-empty ASCII IPv4 or IPv6 address or CIDR without whitespace or zone IDs."}

    :else
    (let [slash-idx (.indexOf ^String entry "/")]
      (if (and (>= slash-idx 0)
               (>= (.indexOf ^String entry "/" (inc slash-idx)) 0))
        {:error ::entrypoint-trusted-proxy-invalid
         :msg "Trusted proxy CIDR must contain at most one '/'."}
        (let [addr-str (if (neg? slash-idx) entry (subs entry 0 slash-idx))
              prefix-str (when (>= slash-idx 0) (subs entry (inc slash-idx)))
              prefix (when (some? prefix-str)
                       (when (and (non-negative-decimal-str? prefix-str)
                                  (<= (count prefix-str) 3))
                         (Long/parseLong prefix-str)))]
          (cond
            (and (some? prefix-str) (nil? prefix))
            {:error ::entrypoint-trusted-proxy-invalid
             :msg "Trusted proxy CIDR prefix length must be a decimal integer."}

            (str/includes? addr-str ":")
            (if-let [bs (parse-ipv6-bytes addr-str)]
              (let [p (long (if (some? prefix) prefix 128))]
                (cond
                  (> p 128)
                  {:error ::entrypoint-trusted-proxy-invalid
                   :msg "IPv6 CIDR prefix length must be between 0 and 128."}

                  (ipv4-mapped-ipv6? bs)
                  {:error ::entrypoint-trusted-proxy-ipv4-mapped-ipv6
                   :msg "IPv4-mapped IPv6 entries are not allowed in :trusted-proxies. Use ordinary IPv4 CIDRs instead."}

                  :else
                  {:ok {:type :ipv6
                        :addr (mask-ipv6-bytes bs p)
                        :prefix-len p}}))
              {:error ::entrypoint-trusted-proxy-invalid
               :msg "Trusted proxy entry is not a valid IPv6 address or CIDR."})

            :else
            (if-let [[b0 b1 b2 b3] (parse-ipv4-octets addr-str)]
              (let [p (long (if (some? prefix) prefix 32))]
                (if (> p 32)
                  {:error ::entrypoint-trusted-proxy-invalid
                   :msg "IPv4 CIDR prefix length must be between 0 and 32."}
                  (let [ip (bit-or (bit-shift-left (long b0) 24)
                                   (bit-shift-left (long b1) 16)
                                   (bit-shift-left (long b2) 8)
                                   (long b3))
                        mask (if (zero? p)
                               0
                               (bit-and 0xffffffff
                                        (bit-shift-left 0xffffffff (- 32 p))))]
                    {:ok {:type :ipv4
                          :addr (unchecked-int (bit-and ip mask))
                          :mask (unchecked-int mask)}})))
              {:error ::entrypoint-trusted-proxy-invalid
               :msg "Trusted proxy entry is not a valid IPv4 address or CIDR."})))))))

(defn- validate-trusted-proxies
  [errors entrypoint-id entrypoint]
  (let [entries (:trusted-proxies entrypoint)]
    (if-not (vector? entries)
      (conj errors (entrypoint-error entrypoint-id
                                     ::entrypoint-trusted-proxies-type
                                     ":trusted-proxies must be a vector of IPv4/IPv6 CIDR strings or :unix."
                                     {:trusted-proxies entries}))
      (reduce-kv (fn [errs idx entry]
                   (let [parsed (parse-trusted-proxy-entry entry)]
                     (if (:ok parsed)
                       errs
                       (conj errs (entrypoint-error entrypoint-id
                                                    (:error parsed)
                                                    (:msg parsed)
                                                    {:index idx
                                                     :entry entry})))))
                 errors
                 entries))))

(defn- compile-trusted-proxies
  [entries]
  (reduce (fn [acc entry]
            (let [{:keys [type] :as parsed} (:ok (parse-trusted-proxy-entry entry))]
              (case type
                :unix (assoc acc :unix? true)
                :ipv4 (update acc :ipv4 conj (dissoc parsed :type))
                :ipv6 (update acc :ipv6 conj (dissoc parsed :type)))))
          {:ipv4 [] :ipv6 [] :unix? false}
          (or entries [])))

(defn validate-entrypoint
  [errors entrypoint-id entrypoint config]
  (let [errors (or errors [])
        errors (validate-bind errors entrypoint-id entrypoint)
        errors (validate-trusted-proxies errors entrypoint-id entrypoint)
        binds (bind-values (:bind entrypoint))
        http1? (:http1? entrypoint)
        http2? (:http2? entrypoint)
        http3? (:http3? entrypoint)
        tls-enabled? (map? (:tls entrypoint))
        unix? (boolean (some unix-bind-address? binds))]
    (-> errors
        (maybe-add-error
         (and http3? unix?)
         #(entrypoint-error entrypoint-id
                            ::entrypoint-http3-unix
                            "HTTP/3 is not supported for unix domain sockets."
                            {:bind (vec binds)}))
        (maybe-add-error
         (and http3? (not tls-enabled?))
         #(entrypoint-error entrypoint-id
                            ::entrypoint-http3-requires-tls
                            "HTTP/3 requires TLS on the entrypoint."
                            {}))
        (maybe-add-error
         (not (or http1? http2? http3?))
         #(entrypoint-error entrypoint-id
                            ::entrypoint-no-protocols
                            "Entrypoint must enable at least one HTTP protocol."
                            {:http1? http1?
                             :http2? http2?
                             :http3? http3?}))
        (maybe-add-error
         (and tls-enabled?
              (contains? (:tls entrypoint) :trusted-proxies))
         #(entrypoint-error entrypoint-id
                            ::entrypoint-tls-trusted-proxies-unsupported
                            "Entrypoint :tls does not accept :trusted-proxies. Configure :trusted-proxies directly on the entrypoint map."
                            {}))
        (maybe-add-error
         (and tls-enabled?
              (not (global-certificates-present? config)))
         #(entrypoint-error entrypoint-id
                            ::tls-missing-certificates
                            "TLS entrypoints require top-level :tls :certificates configuration."
                            {})))))

(defn apply-entrypoint-defaults
  [entrypoint]
  (let [http3-overridden? (contains? entrypoint :http3?)
        entrypoint (merge (:default specs/entrypoint) entrypoint)]
    (if http3-overridden?
      entrypoint
      (assoc entrypoint :http3? (map? (:tls entrypoint))))))

(defn- apply-route-defaults
  [route]
  (if (and (map? route) (not (contains? route :internal?)))
    (assoc route :internal? false)
    route))

(defn- base-config-with-defaults
  [user-config]
  (let [config (merge specs/default-config (dissoc user-config :tls))
        config (assoc config :tls (deep-merge (:tls specs/default-config)
                                              (or (:tls user-config) {})))
        config (update config :entrypoints
                       (fn [entrypoints]
                         (when entrypoints
                           (into (empty entrypoints)
                                 (map (fn [[entrypoint-id entrypoint]]
                                        [entrypoint-id
                                         (apply-entrypoint-defaults entrypoint)]))
                                 entrypoints))))
        config (update config :dispatch
                       (fn [dispatch]
                         (if (map? dispatch)
                           (into (empty dispatch)
                                 (map (fn [[route-id route]]
                                        [route-id (apply-route-defaults route)]))
                                 dispatch)
                           dispatch)))]
    config))

(defn apply-config-defaults
  [user-config]
  (when (contains? user-config :buffer-pool)
    (throw (ex-info "Response storage is allocated per worker; :buffer-pool is not configurable" {})))
  (base-config-with-defaults user-config))

(def ^:private callable-placeholder
  ::callable)

(def ^:private storage-placeholder
  ::storage)

(defn- route-context
  "Returns the context of [[ol.busker.routes/compile-table]] for `config`."
  [{:keys [entrypoints tls] :as config}]
  (let [managed-names (get-in tls [:certificates :manage])]
    {:entrypoint-ids (vec (keys entrypoints))
     :tls-entrypoint? #(map? (get-in entrypoints [% :tls]))
     :bind-ports (fn [entrypoint-id]
                   (keep (comp :port parse-tcp-bind-address)
                         (bind-values (get-in entrypoints [entrypoint-id :bind]))))
     :managed-names (when (coll? managed-names) managed-names)
     :compress? (boolean (:compress? config))}))

(defn validate-config
  [{:keys [entrypoints dispatch tls] :as config}]
  (let [missing-entrypoints? (or (nil? entrypoints) (empty? entrypoints))
        missing-dispatch? (or (nil? dispatch) (empty? dispatch))
        session-ticket-config (:session-tickets tls)
        session-ticket-keys (if (map? session-ticket-config)
                              (-> session-ticket-config keys set)
                              #{})
        unsupported-session-ticket-keys
        (->> session-ticket-keys
             (remove supported-session-ticket-keys)
             sort
             vec)
        session-ticket-persistence (when (map? session-ticket-config)
                                     (:persistence session-ticket-config))
        spec-errors (when (and (not missing-entrypoints?)
                               (not missing-dispatch?)
                               (not (specs/valid-config? config)))
                      [(config-error
                        ::config-spec-invalid
                        "Config failed spec validation."
                        {:problems (-> config
                                       specs/explain-config
                                       :clojure.spec.alpha/problems)})])
        dispatch-errors (when (and (map? entrypoints) (seq entrypoints)
                                   (not missing-dispatch?))
                          (routes/errors (route-context config) dispatch))
        proxy-errors (proxy-config/errors config)
        tls-errors
        (-> []
            (maybe-add-error
             (seq unsupported-session-ticket-keys)
             #(config-error
               ::session-ticket-config-invalid
               "Session ticket config contains unsupported keys."
               {:keys unsupported-session-ticket-keys}))
            (maybe-add-error
             (and (= :storage session-ticket-persistence)
                  (nil? (:storage tls)))
             #(config-error
               ::session-ticket-storage-missing
               "Session ticket storage persistence requires top-level :tls :storage."
               {}))
            (into (mapcat (partial validate-tls-load-entry [])
                          (get-in tls [:certificates :load])))
            (maybe-add-error
             (and (seq (get-in tls [:certificates :manage]))
                  (not (seq (:issuers tls))))
             #(config-error
               ::tls-manage-requires-issuers
               "Managed certificates require top-level :tls :issuers."
               {:manage (vec (get-in tls [:certificates :manage]))})))]
    (cond-> (vec spec-errors)
      (contains? config :trusted-proxies)
      (conj (config-error
             ::trusted-proxies-top-level-unsupported
             "Top-level :trusted-proxies is not supported. Configure :trusted-proxies per entrypoint under :entrypoints."
             {}))

      (and (map? tls) (contains? tls :trusted-proxies))
      (conj (config-error
             ::tls-trusted-proxies-unsupported
             "Top-level :tls does not accept :trusted-proxies. Configure :trusted-proxies per entrypoint under :entrypoints."
             {}))

      missing-entrypoints?
      (conj (config-error
             ::config-no-entrypoints
             "Config must include at least one entrypoint."
             {}))

      missing-dispatch?
      (conj (config-error
             ::config-no-dispatch
             "Config must include at least one route in :dispatch."
             {}))

      (and (map? entrypoints) (seq entrypoints))
      (into (mapcat (fn [[entrypoint-id entrypoint]]
                      (validate-entrypoint [] entrypoint-id entrypoint config))
                    entrypoints))

      (and (map? entrypoints) (seq entrypoints))
      (into (validate-entrypoint-conflicts entrypoints))

      (seq dispatch-errors)
      (into dispatch-errors)

      (seq proxy-errors)
      (into proxy-errors)

      (seq tls-errors)
      (into tls-errors))))

(defn- resolve-function-ref
  [value kind]
  (cond
    (nil? value)
    nil

    (callable-value? value)
    value

    (qualified-symbol-ref? value)
    (let [resolved (requiring-resolve value)]
      (when-not (ifn? resolved)
        (throw (ex-info "Resolved value is not callable."
                        {:kind kind
                         :value value})))
      resolved)

    :else
    (throw (ex-info "Config value must be a function or qualified symbol."
                    {:kind kind
                     :value value}))))

(defn- resolve-storage
  [value]
  (cond
    (nil? value)
    nil

    (satisfies? storage/Storage value)
    value

    (map? value)
    (let [factory (resolve-function-ref (:factory value) :storage-factory)
          initial-instance (try
                             (factory value)
                             (catch Throwable _
                               ::retry))
          instance (if (and (= ::retry initial-instance)
                            (contains? value :root))
                     (factory (:root value))
                     (if (and (nil? initial-instance)
                              (contains? value :root))
                       (factory (:root value))
                       initial-instance))]
      (when-not (satisfies? storage/Storage instance)
        (throw (ex-info "Storage factory must return a Storage implementation."
                        {:value value
                         :instance instance})))
      instance)

    :else
    (throw (ex-info "Invalid :tls :storage value."
                    {:value value}))))

(defn entrypoint->listeners
  [[entrypoint-id entrypoint]]
  (let [{:keys [bind http3? tls]} entrypoint
        binds (bind-values bind)]
    (into []
          (mapcat
           (fn [addr]
             (let [parsed (parse-bind-address addr)
                   base (cond
                          (:unix parsed)
                          {:entrypoint entrypoint-id
                           :unix (:unix parsed)}

                          :else
                          {:entrypoint entrypoint-id
                           :port (:port parsed)})
                   hosts (cond
                           (:unix parsed) [nil]
                           (:address parsed) [(:address parsed)]
                           :else ["0.0.0.0" "::"])]
               (map (fn [host]
                      (cond-> base
                        host (assoc :host host)
                        (map? tls) (assoc :tls (assoc tls :http3? http3?))))
                    hosts)))
           binds))))

(defn config->listeners
  [config]
  (assoc config
         :listeners
         (into []
               (mapcat entrypoint->listeners)
               (:entrypoints config))))

(defn- normalized-base-config
  [user-config]
  (-> (base-config-with-defaults user-config)
      config->listeners
      (dissoc :buffer-pool)))

(defn normalized-snapshot
  "Return the normalized pure-data config snapshot for `user-config`.

  The snapshot applies Busker defaults, expands listeners, and strips
  runtime objects such as storage instances and direct callable values."
  [user-config]
  (walk/postwalk
   (fn [value]
     (cond
       (var? value)
       (symbol value)

       (callable-value? value)
       callable-placeholder

       (satisfies? storage/Storage value)
       storage-placeholder

       :else
       value))
   (normalized-base-config user-config)))

(deftype ^:private IdentityRef [value]
  Object
  (equals [_ other]
    (and (instance? IdentityRef other)
         (identical? value (.-value ^IdentityRef other))))
  (hashCode [_]
    (System/identityHashCode value)))

(defn- comparison-walk
  [value]
  (cond
    (var? value) (symbol value)
    (satisfies? storage/Storage value) (->IdentityRef value)
    (callable-value? value) (->IdentityRef value)
    :else (walk/walk comparison-walk identity value)))

(defn comparison-snapshot
  "Return the normalized comparison snapshot for `user-config`.

  Like [[normalized-snapshot]], applies defaults and converts vars to
  qualified symbols, while wrapping direct callable values and storage
  instances in identity comparators before traversing them so reload
  classification detects distinct callable and storage objects even when
  records share equal fields."
  [user-config]
  (comparison-walk (normalized-base-config user-config)))

(defn without-dispatch-callables
  "Returns compiled `config` without the initial dispatch handler and logger
  references, so replacing them on an in-place reload allows old closures to
  be collected."
  [config]
  (dissoc config :dispatch ::route-handlers ::route-on-logs))

(def ^:private entrypoint-ids-key
  ::entrypoint-ids)

(def ^:private entrypoint-trusted-proxies-key
  ::entrypoint-trusted-proxies)

(defn entrypoint-ids
  "Returns the vector of entrypoint ids of `config`. The shim reports the
  entrypoint of a request as an index into this vector."
  [config]
  (or (get config entrypoint-ids-key)
      (vec (keys (:entrypoints config)))))

(defn entrypoint-trusted-proxies
  "Returns a map of entrypoint id to compiled trusted proxy policy
  `{:ipv4 [{:addr :mask}] :ipv6 [{:addr :prefix-len}] :unix? boolean}`."
  [config]
  (or (get config entrypoint-trusted-proxies-key)
      (into {}
            (map (fn [[entrypoint-id entrypoint]]
                   [entrypoint-id (compile-trusted-proxies (:trusted-proxies entrypoint))]))
            (:entrypoints config))))

(def ^:private route-table-key
  ::route-table)

(def ^:private route-handlers-key
  ::route-handlers)

(def ^:private route-on-logs-key
  ::route-on-logs)

(def ^:private route-proxies-key
  ::route-proxies)

(def ^:private proxy-defaults-key
  ::proxy-defaults)

(defn route-table
  "Returns the compiled route table of `config`, see
  [[ol.busker.routes/compile-table]]."
  [config]
  (or (get config route-table-key)
      (throw (ex-info "Config has not been compiled."
                      {:config-keys (keys config)}))))

(defn route-handlers
  "Returns the Ring handler of each route of `config`, in route index order."
  [config]
  (or (get config route-handlers-key)
      (throw (ex-info "Config has not been compiled."
                      {:config-keys (keys config)}))))

(defn route-on-logs
  "Returns the `:on-log` function of each route of `config`, in route index
  order, or nil for a route without one. A symbol resolves to its var, so a
  redefinition takes effect without a reload."
  [config]
  (or (get config route-on-logs-key)
      (throw (ex-info "Config has not been compiled."
                      {:config-keys (keys config)}))))

(defn route-proxies
  "Returns the compiled `:proxy` of each route of `config`, in route index
  order, or nil for a `:handler` route. See
  [[ol.busker.proxy-config/compile-route]]."
  [config]
  (or (get config route-proxies-key)
      (throw (ex-info "Config has not been compiled."
                      {:config-keys (keys config)}))))

(defn proxy-defaults
  "Returns the compiled top-level `:proxy` of `config`. See
  [[ol.busker.proxy-config/compile-defaults]]."
  [config]
  (or (get config proxy-defaults-key)
      (throw (ex-info "Config has not been compiled."
                      {:config-keys (keys config)}))))

(defn- compile-config
  [config]
  (let [config (update config :tls
                       (fn [tls]
                         (if (map? tls)
                           (-> tls
                               (update :storage resolve-storage)
                               (update :config-fn
                                       #(when % (resolve-function-ref % :config-fn))))
                           tls)))
        context (route-context config)
        table (routes/compile-table context (:dispatch config))
        proxy-defaults (proxy-config/compile-defaults config)]
    (assoc config
           route-table-key table
           route-handlers-key (mapv #(some-> (get-in config [:dispatch % :handler])
                                             (resolve-function-ref :handler))
                                    (:route-ids table))
           route-on-logs-key (mapv #(some-> (get-in config [:dispatch % :on-log])
                                            (resolve-function-ref :on-log))
                                   (:route-ids table))
           proxy-defaults-key proxy-defaults
           route-proxies-key (mapv #(some->> (get-in config [:dispatch % :proxy])
                                             (proxy-config/compile-route proxy-defaults))
                                   (:route-ids table))
           entrypoint-ids-key (:entrypoint-ids context)
           entrypoint-trusted-proxies-key
           (into {}
                 (map (fn [[entrypoint-id entrypoint]]
                        [entrypoint-id (compile-trusted-proxies (:trusted-proxies entrypoint))]))
                 (:entrypoints config)))))

(defn load!
  [user-config]
  (let [config (apply-config-defaults user-config)
        errors (validate-config config)]
    (when (seq errors)
      (throw (ex-info "Invalid configuration"
                      {:errors errors
                       :config config})))
    (try
      (compile-config config)
      (catch clojure.lang.ExceptionInfo e
        (throw (ex-info "Invalid configuration"
                        {:errors [(config-error
                                   ::config-compile-invalid
                                   (.getMessage e)
                                   (ex-data e))]
                         :config config}
                        e))))))

(comment
  (load! {})
  (config->listeners (apply-config-defaults {})))
