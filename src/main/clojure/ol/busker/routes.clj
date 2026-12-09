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
    port 443.
  - Each distinct path table of `\"*\"` gets a separate hostconf. H2O picks
    `\"*\"` as the default host whatever its port, so these hostconfs use the
    ports 65535, 65534 and so on."
  (:require
   [clojure.string :as str]
   [ol.busker.route-headers :as route-headers])
  (:import
   [java.util Locale]))

(set! *warn-on-reflection* true)

(def default-match
  {:host "*" :path "/"})

(def ^:private route-keys
  #{:entrypoints :match :handler :proxy :headers})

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

(defn- placements
  "Returns one placement for each host that each entrypoint binds, as
  `{:entrypoint :host :table}`, in entrypoint order. `:table` is a sorted map
  of normalized path to route id. `:host` has the `:port` of the hostconf
  that the entrypoint uses."
  [entrypoint-ids tls-entrypoint? bindings]
  (let [entrypoint-index (zipmap entrypoint-ids (range))
        placements (->> bindings
                        (group-by (juxt :entrypoint (comp host-key :host)))
                        (map (fn [[[entrypoint-id] same]]
                               {:entrypoint entrypoint-id
                                :host (:host (first same))
                                :table (into (sorted-map) (map (juxt :path :route)) same)}))
                        (sort-by (comp entrypoint-index :entrypoint)))
        by-name (group-by (comp :name :host) placements)
        port-of (fn [{:keys [entrypoint host table]}]
                  (let [same-name (by-name (:name host))]
                    (cond
                      (:port host)
                      (:port host)

                      (= :any (:kind host))
                      (- 65535 (.indexOf ^java.util.List (vec (distinct (map :table same-name))) table))

                      :else
                      (let [portless (remove (comp :port :host) same-name)
                            split? (and (some (comp tls-entrypoint? :entrypoint) portless)
                                        (not-every? (comp tls-entrypoint? :entrypoint) portless)
                                        (< 1 (count (distinct (map :table portless)))))]
                        (cond
                          (not split?) 65535
                          (tls-entrypoint? entrypoint) 443
                          :else 80)))))]
    (mapv #(assoc-in % [:host :port] (port-of %)) placements)))

(defn- shared-host-errors
  [placements]
  (for [[{:keys [name port]} same] (group-by :host placements)
        :when (< 1 (count (distinct (map :table same))))]
    (route-error ::route-host-table-conflict
                 "Entrypoints that share a host and port must bind the same paths to the same routes."
                 {:host name
                  :port port
                  :entrypoints (mapv :entrypoint same)})))

(defn- host-order
  "Sort key of a hostconf in an entrypoint's hosts array."
  [{:keys [name port kind]}]
  (case kind
    :exact [0 0 name port]
    :wildcard [1 (- (count name)) name port]
    :any [2 0 name port]))

(defn errors
  "Returns the validation errors of `dispatch` for the entrypoint ids
  `entrypoint-ids`, the predicate `tls-entrypoint?` of an entrypoint id, and
  optional `compress?` flag."
  ([entrypoint-ids tls-entrypoint? dispatch]
   (errors entrypoint-ids tls-entrypoint? false dispatch))
  ([entrypoint-ids tls-entrypoint? compress? dispatch]
   (if-not (map? dispatch)
     [(route-error ::dispatch-not-map
                   ":dispatch must be a map of route id to route."
                   {:dispatch-type (some-> dispatch class .getName)})]
     (let [shape-errors (into [] (mapcat (partial route-shape-errors entrypoint-ids compress?)) dispatch)]
       (if (seq shape-errors)
         shape-errors
         (let [bindings (bindings entrypoint-ids (sort (keys dispatch)) dispatch)]
           (-> []
               (into (duplicate-errors bindings))
               (into (default-port-collision-errors bindings))
               (into (shared-host-errors (placements entrypoint-ids tls-entrypoint? bindings))))))))))

(defn compile-table
  "Compiles a valid `dispatch` into the data for native registration:

  - `:route-ids` - the route ids in route index order.
  - `:route-headers` - the static header commands of each route, in route
    index order, see [[ol.busker.route-headers/commands]].
  - `:hostconfs` - each hostconf to register, in order, as `{:host :port
    :strict? :paths}`. `:paths` lists `[normalized-path route-index]`.
  - `:entrypoints` - for each id of `entrypoint-ids`, in order, `{:id
    :hosts :fallback?}`. `:hosts` lists hostconf indexes in the order of the
    entrypoint's hosts array. `:fallback?` is true when the array ends with
    `globalconf->fallback_host`."
  [entrypoint-ids tls-entrypoint? dispatch]
  (let [route-ids (vec (sort (keys dispatch)))
        route-index (zipmap route-ids (range))
        placements (placements entrypoint-ids tls-entrypoint?
                               (bindings entrypoint-ids route-ids dispatch))
        hostconfs (->> placements
                       (map (juxt :host :table))
                       distinct
                       (sort-by (comp host-order first))
                       vec)
        hostconf-index (zipmap (map first hostconfs) (range))
        by-entrypoint (group-by :entrypoint placements)]
    {:route-ids route-ids
     :route-headers (mapv #(route-headers/commands (get-in dispatch [% :headers])) route-ids)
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
