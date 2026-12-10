(ns ^:no-doc ol.busker.routes
  "Validates map `:dispatch` and compiles it into the native host and path
  tables of each entrypoint.

  H2O selects a hostconf from the connection's hosts array by request
  authority, then the longest path segment prefix of that hostconf. The table
  that [[compile-table]] returns follows these rules:

  - Each entrypoint lists exact hosts (lexicographic), then wildcard suffixes
    (longest first, then lexicographic), then its `\"*\"` host or else
    `globalconf->fallback_host`. Only `\"*\"` is not strict, so H2O uses it,
    or else the fallback host, for an authority that no host matches.
  - `h2o_config_register_host` keeps one hostconf for each `(host, port)`.
    Entrypoints that bind one host and port must have the same path table.
  - A host without a port uses port 65535, which matches the default port of
    the request scheme. When plain and TLS entrypoints need different path
    tables for it, plain entrypoints use port 80 and TLS entrypoints use
    port 443. When an explicit port-80 TLS hostconf or an explicit port-443
    hostconf already uses that port with a different path table, the
    conflicting default-port side uses port 65535 instead when port 65535
    is free.
  - Each distinct path table of `\"*\"` gets a separate hostconf. H2O picks
    `\"*\"` as the default host whatever its port, so these hostconfs use the
    ports 65535, 65534 and so on.
  - Plain entrypoints bind the ACME HTTP-01 challenge path for each managed
    name, see [[with-challenge-paths]]."
  (:require
   [clojure.string :as str]
   [ol.busker.route-headers :as route-headers])
  (:import
   [java.util Locale]))

(set! *warn-on-reflection* true)

(def default-match
  {:host "*" :path "/"})

(def challenge-path
  "The path prefix of ACME HTTP-01 challenges, RFC 8555 section 8.3."
  "/.well-known/acme-challenge")

(def ^:private route-keys
  #{:entrypoints :match :handler :proxy :headers :on-log :internal?})

(def ^:private match-keys
  #{:host :path})

(defn- route-error
  [error msg data]
  {:msg msg
   :error error
   :data data})

(def ^:private hostname-pattern
  #"(\*\.)?[a-z0-9_-]+(\.[a-z0-9_-]+)*")

(defn- parse-port
  [s]
  (when (and s (re-matches #"\d{1,5}" s))
    (let [port (Long/parseLong s)]
      ;; H2O parses an authority port of 65535 or more as invalid.
      (when (<= 1 port 65534)
        port))))

(defn parse-host
  "Parses the `:host` of a route match. Returns `{:name :port :kind}`, where
  `:port` is nil for a host without a port and `:kind` is `:exact`,
  `:wildcard` or `:any`. Returns nil for an invalid host."
  [host]
  (when (string? host)
    (let [host (.toLowerCase ^String host Locale/ROOT)]
      (if (= "*" host)
        {:name "*" :port nil :kind :any}
        (when-let [[_ name port-str]
                   (or (re-matches #"\[([0-9a-f:.]+)\](?::(\d+))?" host)
                       (re-matches #"([^:\[\]]+)(?::(\d+))?" host))]
          (let [port (parse-port port-str)]
            (when (and (or (nil? port-str) port)
                       (or (str/starts-with? host "[")
                           (re-matches hostname-pattern name)))
              {:name name
               :port port
               :kind (if (str/starts-with? name "*.") :wildcard :exact)})))))))

(defn normalize-path
  "Returns `path` without a trailing slash, or nil when `path` is not an
  absolute path of plain segments. H2O matches a request path against it by
  whole segments."
  [path]
  (when (and (string? path)
             (str/starts-with? path "/")
             (not (re-find #"[\u0000-\u001f\u007f?#%\s]" path)))
    (let [path (if (and (< 1 (count path))
                        (str/ends-with? path "/")
                        (not (str/ends-with? path "//")))
                 (subs path 0 (dec (count path)))
                 path)]
      (when (or (= "/" path)
                (every? #(not (contains? #{"" "." ".."} %))
                        (str/split (subs path 1) #"/" -1)))
        path))))

(defn- route-shape-errors
  [entrypoint-ids compress? [route-id route]]
  (let [match (:match route)
        unsupported (when (map? route)
                      (sort (remove route-keys (keys route))))
        unsupported-match (when (map? match)
                            (sort (remove match-keys (keys match))))]
    (cond
      (not (keyword? route-id))
      [(route-error ::route-id-invalid
                    "Route ids must be keywords."
                    {:route route-id})]

      (not (map? route))
      [(route-error ::route-invalid
                    "A route must be a map."
                    {:route route-id})]

      :else
      (cond-> []
        (seq unsupported)
        (conj (route-error ::route-key-unsupported
                           "Route has unsupported keys."
                           {:route route-id
                            :keys (vec unsupported)}))

        (not (or (contains? route :handler) (contains? route :proxy)))
        (conj (route-error ::route-handler-missing
                           "Route must have a :handler or a :proxy."
                           {:route route-id}))

        (and (contains? route :handler) (contains? route :proxy))
        (conj (route-error ::route-handler-conflict
                           "Route must not have both a :handler and a :proxy."
                           {:route route-id}))

        (and (contains? route :match) (not (map? match)))
        (conj (route-error ::route-match-invalid
                           "Route :match must be a map with :host and :path."
                           {:route route-id
                            :match match}))

        (seq unsupported-match)
        (conj (route-error ::route-match-key-unsupported
                           "Route :match has unsupported keys."
                           {:route route-id
                            :keys (vec unsupported-match)}))

        (and (map? match)
             (contains? match :host)
             (not (parse-host (:host match))))
        (conj (route-error ::route-host-invalid
                           (if (and (string? (:host match))
                                    (str/starts-with? (:host match) "*:"))
                             "The catch-all host \"*\" must not have a port."
                             "Route :host must be a host name, a leading wildcard such as \"*.example.com\", or \"*\", with an optional port.")
                           {:route route-id
                            :host (:host match)}))

        (and (map? match)
             (contains? match :path)
             (not (normalize-path (:path match))))
        (conj (route-error ::route-path-invalid
                           "Route :path must start with \"/\" and must not have empty, \".\" or \"..\" segments, a query, a fragment or percent escapes."
                           {:route route-id
                            :path (:path match)}))

        (and (contains? route :entrypoints)
             (not (and (set? (:entrypoints route))
                       (seq (:entrypoints route)))))
        (conj (route-error ::route-entrypoints-invalid
                           "Route :entrypoints must be a non-empty set of entrypoint ids."
                           {:route route-id
                            :entrypoints (:entrypoints route)}))

        (contains? route :headers)
        (into (route-headers/errors route-id (:headers route) compress?))

        (and (contains? route :internal?)
             (not (boolean? (:internal? route))))
        (conj (route-error ::route-internal-invalid
                           "Route :internal? must be a boolean."
                           {:route route-id
                            :internal? (:internal? route)}))

        (set? (:entrypoints route))
        (into (keep (fn [entrypoint-id]
                      (when-not (some #{entrypoint-id} entrypoint-ids)
                        (route-error ::route-entrypoint-missing
                                     "Route references an unknown entrypoint."
                                     {:route route-id
                                      :entrypoint entrypoint-id}))))
              (sort-by str (:entrypoints route)))))))

(defn- bindings
  "Returns one binding for each entrypoint of each route, in route id and
  then entrypoint order."
  [entrypoint-ids route-ids dispatch]
  (for [route-id route-ids
        :let [route (get dispatch route-id)
              {:keys [host path]} (merge default-match (:match route))
              route-entrypoints (:entrypoints route)]
        entrypoint-id entrypoint-ids
        :when (or (nil? route-entrypoints)
                  (contains? route-entrypoints entrypoint-id))]
    {:route route-id
     :entrypoint entrypoint-id
     :host (parse-host host)
     :path (normalize-path path)}))

(defn- host-key
  [{:keys [name port]}]
  [name port])

(defn- duplicate-errors
  [bindings]
  (for [[[entrypoint-id host path] same]
        (group-by (juxt :entrypoint (comp host-key :host) :path) bindings)
        :when (< 1 (count same))]
    (route-error ::route-duplicate
                 "Routes must not bind the same entrypoint, host, port and path."
                 {:entrypoint entrypoint-id
                  :host host
                  :path path
                  :routes (mapv :route same)})))

(defn- default-port-collision-errors
  [bindings]
  (for [[[entrypoint-id name] same]
        (group-by (juxt :entrypoint (comp :name :host)) bindings)
        :let [ports (set (map (comp :port :host) same))]
        :when (and (contains? ports nil)
                   (some #{80 443} ports))]
    (route-error ::route-host-default-port-collision
                 "An entrypoint must not bind a host both without a port and with port 80 or 443."
                 {:entrypoint entrypoint-id
                  :host name
                  :ports (vec (sort-by str ports))})))

(defn- host-order
  "Sort key of a hostconf in an entrypoint's hosts array."
  [{:keys [name port kind]}]
  (case kind
    :exact [0 0 name port]
    :wildcard [1 (- (count name)) name port]
    :any [2 0 name port]))

(defn- host-placements
  "Returns one placement for each host that each entrypoint binds, as
  `{:entrypoint :host :table}`, in entrypoint order. `:table` is a sorted map
  of normalized path to route id."
  [entrypoint-ids bindings]
  (let [entrypoint-index (zipmap entrypoint-ids (range))]
    (->> bindings
         (group-by (juxt :entrypoint (comp host-key :host)))
         (map (fn [[[entrypoint-id] same]]
                {:entrypoint entrypoint-id
                 :host (:host (first same))
                 :table (into (sorted-map) (map (juxt :path :route)) same)}))
         (sort-by (comp entrypoint-index :entrypoint))
         vec)))

(defn- challenge-names
  "Returns the managed certificate names that can get HTTP-01 challenges, as
  host names in the form of [[parse-host]]. RFC 8555 section 8.3 does not
  allow HTTP-01 for a wildcard name."
  [managed-names]
  (->> managed-names
       (filter string?)
       (keep #(parse-host (if (str/includes? % ":") (str "[" % "]") %)))
       (filter #(and (= :exact (:kind %)) (nil? (:port %))))
       (map :name)
       distinct))

(defn- selects?
  "Returns true when H2O selects the hostconf of `host` for a plain HTTP
  request to `host-name` and `port`, before it tries the hosts after it."
  [{:keys [name port kind]} host-name request-port]
  (case kind
    :any true
    :exact (and (= (or port 80) request-port)
                (= name host-name))
    :wildcard (and (= (or port 80) request-port)
                   (< (dec (count name)) (count host-name))
                   (str/ends-with? host-name (subs name 1)))))

(defn- challenge-authorities
  "Returns `{:entrypoint :name :port :source}` for each authority of a plain
  entrypoint where a CA can send the HTTP-01 challenge of a managed name.
  `:port` is 80, or a bind port of the entrypoint for a CA such as Pebble
  that sends its challenges to another port, except a non-80 bind port that
  a TLS entrypoint explicitly binds for that name. `:source` is the
  placement that H2O selects for the authority without the challenge path,
  or nil."
  [{:keys [entrypoint-ids tls-entrypoint? bind-ports managed-names]} placements]
  (let [names (challenge-names managed-names)
        by-entrypoint (group-by :entrypoint placements)
        tls-explicit (into #{}
                           (for [{:keys [entrypoint host]} placements
                                 :when (and (tls-entrypoint? entrypoint)
                                            (= :exact (:kind host))
                                            (:port host))]
                             [(:name host) (:port host)]))]
    (for [entrypoint-id entrypoint-ids
          :when (not (tls-entrypoint? entrypoint-id))
          :let [hosts (sort-by (comp host-order :host) (by-entrypoint entrypoint-id))
                extra-ports (remove #{65535} (bind-ports entrypoint-id))]
          name names
          ;; H2O parses an authority port of 65535 or more as invalid.
          port (distinct (cons 80 (remove #(contains? tls-explicit [name %]) extra-ports)))]
      {:entrypoint entrypoint-id
       :name name
       :port port
       :source (first (filter #(selects? (:host %) name port) hosts))})))

(defn- challenge-path?
  [path]
  (or (= challenge-path path)
      (str/starts-with? path (str challenge-path "/"))))

(defn- placement-key
  [{:keys [entrypoint host]}]
  [entrypoint (host-key host)])

(def ^:private challenge-marker
  "Private non-keyword sentinel for the HTTP-01 challenge path in placement
  tables so it cannot collide with any user route id keyword."
  (Object.))

(defn- with-challenge-paths
  "Adds the challenge path for each authority of [[challenge-authorities]].
  An existing exact placement for that name and port gets the challenge path
  in place. When only a wildcard or `\"*\"` placement matches (or none
  matches), the authority gets a new exact placement for that name and port
  carrying any inherited paths from `source` plus the challenge path, leaving
  the wildcard or `\"*\"` hostconf untouched for unmanaged hosts."
  [placements authorities]
  (reduce (fn [placements {:keys [entrypoint name port source]}]
            (let [target-host {:name name :port (when (not= 80 port) port) :kind :exact}]
              (if (and source
                       (= :exact (get-in source [:host :kind]))
                       (= (or (get-in source [:host :port]) 80) port))
                (mapv #(cond-> %
                         (= (placement-key source) (placement-key %))
                         (update :table assoc challenge-path challenge-marker))
                      placements)
                (conj placements
                      {:entrypoint entrypoint
                       :host target-host
                       :table (assoc (or (:table source) (sorted-map))
                                     challenge-path challenge-marker)}))))
          placements
          authorities))

(defn- assign-ports
  "Sets the `:port` of the hostconf that each placement uses."
  [tls-entrypoint? placements]
  (let [by-name (group-by (comp :name :host) placements)
        port-of (fn [{:keys [entrypoint host table]}]
                  (let [same-name (by-name (:name host))
                        tls-80-tables (when (not= :any (:kind host))
                                        (into #{}
                                              (comp (filter #(and (tls-entrypoint? (:entrypoint %))
                                                                  (= 80 (get-in % [:host :port]))))
                                                    (map :table))
                                              same-name))
                        plain-80-uses-default?
                        (boolean
                         (and (seq tls-80-tables)
                              (some #(and (not (tls-entrypoint? (:entrypoint %)))
                                          (contains? #{nil 80} (get-in % [:host :port]))
                                          (not (contains? tls-80-tables (:table %))))
                                    same-name)))
                        explicit-443-tables (when (not= :any (:kind host))
                                              (into #{}
                                                    (comp (filter #(= 443 (get-in % [:host :port])))
                                                          (map :table))
                                                    same-name))
                        tls-portless-uses-default?
                        (boolean
                         (and (not plain-80-uses-default?)
                              (seq explicit-443-tables)
                              (some #(and (tls-entrypoint? (:entrypoint %))
                                          (nil? (get-in % [:host :port]))
                                          (not (contains? explicit-443-tables (:table %))))
                                    same-name)))]
                    (cond
                      (= :any (:kind host))
                      (- 65535 (.indexOf ^java.util.List (vec (distinct (map :table same-name))) table))

                      (and plain-80-uses-default?
                           (= 80 (:port host))
                           (not (tls-entrypoint? entrypoint)))
                      65535

                      (:port host)
                      (:port host)

                      :else
                      (let [portless (remove (comp :port :host) same-name)
                            split? (or plain-80-uses-default?
                                       (and (some (comp tls-entrypoint? :entrypoint) portless)
                                            (not-every? (comp tls-entrypoint? :entrypoint) portless)
                                            (< 1 (count (distinct (map :table portless))))))]
                        (cond
                          (not split?) 65535
                          (tls-entrypoint? entrypoint) (if tls-portless-uses-default? 65535 443)
                          plain-80-uses-default? 65535
                          :else 80)))))]
    (mapv #(assoc-in % [:host :port] (port-of %)) placements)))

(defn- placements
  "Returns the challenge authorities and the placements of `bindings`, with
  the challenge paths and the hostconf ports."
  [{:keys [entrypoint-ids tls-entrypoint?] :as context} bindings]
  (let [placements (host-placements entrypoint-ids bindings)
        authorities (challenge-authorities context placements)]
    {:authorities authorities
     :placements (assign-ports tls-entrypoint? (with-challenge-paths placements authorities))}))

(defn- challenge-path-errors
  [authorities]
  (distinct
   (for [{:keys [entrypoint source]} authorities
         [path route-id] (:table source)
         :when (challenge-path? path)]
     (route-error ::route-challenge-path-reserved
                  "Routes must not bind /.well-known/acme-challenge or a path under it on a plain entrypoint and host that serve a managed certificate name."
                  {:route route-id
                   :entrypoint entrypoint
                   :host (get-in source [:host :name])
                   :path path}))))

(defn- shared-host-errors
  [placements]
  (for [[{:keys [name port]} same] (group-by :host placements)
        :when (< 1 (count (distinct (map :table same))))]
    (route-error ::route-host-table-conflict
                 (if (some #(contains? (:table %) challenge-path) same)
                   "Plain entrypoints that serve the ACME challenges of a managed name share its hostconf, so they must bind the same paths to the same routes for it."
                   "Entrypoints that share a host and port must bind the same paths to the same routes.")
                 {:host name
                  :port port
                  :entrypoints (mapv :entrypoint same)})))

(defn errors
  "Returns the validation errors of `dispatch` in `context`, see
  [[compile-table]]."
  [{:keys [entrypoint-ids compress?] :as context} dispatch]
  (if-not (map? dispatch)
    [(route-error ::dispatch-not-map
                  ":dispatch must be a map of route id to route."
                  {:dispatch-type (some-> dispatch class .getName)})]
    (let [shape-errors (into [] (mapcat (partial route-shape-errors entrypoint-ids compress?)) dispatch)]
      (if (seq shape-errors)
        shape-errors
        (let [bindings (bindings entrypoint-ids (sort (keys dispatch)) dispatch)
              {:keys [authorities placements]} (placements context bindings)]
          (-> []
              (into (duplicate-errors bindings))
              (into (default-port-collision-errors bindings))
              (into (challenge-path-errors authorities))
              (into (shared-host-errors placements))))))))

(defn compile-table
  "Compiles a valid `dispatch` into the data for native registration.
  `context` is a map with:

  - `:entrypoint-ids` - the entrypoint ids in entrypoint index order.
  - `:tls-entrypoint?` - true for the id of a TLS entrypoint.
  - `:bind-ports` - the TCP bind ports of each entrypoint id.
  - `:managed-names` - the managed certificate names. Plain entrypoints
    serve the HTTP-01 challenges of these names at
    `/.well-known/acme-challenge`.
  - `:compress?` - true when responses can be compressed.

  Returns:

  - `:route-ids` - the route ids in route index order.
  - `:route-headers` - the static header commands of each route, in route
    index order, see [[ol.busker.route-headers/commands]].
  - `:route-internal?` - true for each route with `:internal? true`, in route
    index order.
  - `:challenge-index` - the route index of the HTTP-01 challenge handler,
    after the routes, or nil when no hostconf has a challenge path. This
    index has no route id, headers or counters.
  - `:hostconfs` - each hostconf to register, in order, as `{:host :port
    :strict? :paths}`. `:paths` lists `[normalized-path route-index]`.
  - `:entrypoints` - for each id of `entrypoint-ids`, in order, `{:id
    :hosts :fallback?}`. `:hosts` lists hostconf indexes in the order of the
    entrypoint's hosts array. `:fallback?` is true when the array ends with
    `globalconf->fallback_host`."
  [{:keys [entrypoint-ids] :as context} dispatch]
  (let [route-ids (vec (sort (keys dispatch)))
        {:keys [authorities placements]} (placements context (bindings entrypoint-ids route-ids dispatch))
        challenge-index (when (seq authorities) (count route-ids))
        route-index (assoc (zipmap route-ids (range)) challenge-marker challenge-index)
        hostconfs (->> placements
                       (map (juxt :host :table))
                       distinct
                       (sort-by (comp host-order first))
                       vec)
        hostconf-index (zipmap (map first hostconfs) (range))
        by-entrypoint (group-by :entrypoint placements)]
    {:route-ids route-ids
     :route-headers (mapv #(route-headers/commands (get-in dispatch [% :headers])) route-ids)
     :route-internal? (mapv #(boolean (get-in dispatch [% :internal?])) route-ids)
     :challenge-index challenge-index
     :hostconfs (mapv (fn [[{:keys [name port kind]} table]]
                        {:host name
                         :port port
                         :strict? (not= :any kind)
                         :paths (mapv (fn [[path route-id]] [path (route-index route-id)])
                                      table)})
                      hostconfs)
     :entrypoints (mapv (fn [entrypoint-id]
                          (let [hosts (sort-by host-order (map :host (by-entrypoint entrypoint-id)))]
                            {:id entrypoint-id
                             :hosts (mapv hostconf-index hosts)
                             :fallback? (not-any? #(= :any (:kind %)) hosts)}))
                        entrypoint-ids)}))
