(ns ^:no-doc ol.busker.route-headers
  "Validates the static response `:headers` of a route and compiles them into
  header commands for `h2o_headers_register`.

  A route's `:headers` map has the operations `:set`, `:add`, `:merge` and
  `:unset`. A header name can be in only one operation, so the order in which
  H2O runs the commands does not change the response."
  (:require
   [clojure.string :as str])
  (:import
   [java.util Locale]))

(set! *warn-on-reflection* true)

(def ^:private operations
  [:unset :set :merge :add])

(def ^:private prohibited-names
  "The names that `h2o_headers_is_prohibited_name` rejects. H2O writes these
  headers itself."
  #{"connection" "content-length" "transfer-encoding" "date" "server"})

(defn- route-error
  [error msg data]
  {:msg msg
   :error error
   :data data})

(defn- lower-case
  ^String [^String s]
  (.toLowerCase s Locale/ROOT))

(defn- valid-name?
  "RFC 9110 section 5.6.2 token."
  [name]
  (and (string? name)
       (boolean (re-matches #"[!#$%&'*+\-.^_`|~0-9A-Za-z]+" name))))

(defn- valid-value?
  "A non-empty RFC 9110 field value without control characters other than
  horizontal tab, and without leading or trailing whitespace."
  [value]
  (and (string? value)
       (not (str/blank? value))
       (= value (str/trim value))
       (not (re-find #"[\u0000-\u0008\u000a-\u001f\u007f]" value))))

(defn- entries
  "Returns `[name value]` for each header line of operation `op` in
  `headers`, or nil when the operation has the wrong shape."
  [op headers]
  (let [v (get headers op)]
    (case op
      :unset (when (and (or (vector? v) (set? v)) (seq v))
               (map vector v (repeat "")))
      :set (when (and (map? v) (seq v))
             (seq v))
      (:add :merge) (when (and (map? v) (seq v))
                      (mapcat (fn [[name value]]
                                (if (vector? value)
                                  (if (seq value)
                                    (map vector (repeat name) value)
                                    [[name nil]])
                                  [[name value]]))
                              v)))))

(def ^:private operation-shapes
  {:unset "a non-empty vector or set of header names"
   :set "a non-empty map of header name to value"
   :add "a non-empty map of header name to a value or a vector of values"
   :merge "a non-empty map of header name to a value or a vector of values"})

(defn- entry-errors
  [route-id compress? op [name value]]
  (let [lower (when (string? name) (lower-case name))]
    (cond
      (not (valid-name? name))
      [(route-error ::header-name-invalid
                    "A route header name must be a non-empty HTTP token."
                    {:route route-id :operation op :name name})]

      (contains? prohibited-names lower)
      [(route-error ::header-name-prohibited
                    "Route :headers must not change connection, content-length, transfer-encoding, date or server."
                    {:route route-id :operation op :name name})]

      (and compress? (= "content-encoding" lower))
      [(route-error ::header-name-prohibited
                    "Route :headers must not change content-encoding when compression is enabled."
                    {:route route-id :operation op :name name})]

      (and compress? (= "vary" lower) (contains? #{:set :unset} op))
      [(route-error ::header-name-prohibited
                    "Route :headers must not :set or :unset vary when compression is enabled. Use :merge instead."
                    {:route route-id :operation op :name name})]

      (and (not= :unset op) (not (valid-value? value)))
      [(route-error ::header-value-invalid
                    "A route header value must be a non-empty string without control characters or leading or trailing whitespace."
                    {:route route-id :operation op :name name :value value})])))

(defn errors
  "Returns the validation errors of the `:headers` of route `route-id`."
  ([route-id headers]
   (errors route-id headers false))
  ([route-id headers compress?]
   (if-not (map? headers)
     [(route-error ::headers-invalid
                   "Route :headers must be a map with :set, :add, :merge or :unset."
                   {:route route-id :headers headers})]
     (let [unsupported (sort-by pr-str (remove (set operations) (keys headers)))
           present (filter #(contains? headers %) operations)
           shape-errors (for [op present
                              :when (nil? (entries op headers))]
                          (route-error ::headers-operation-invalid
                                       (str "Route :headers " op " must be " (operation-shapes op) ".")
                                       {:route route-id :operation op :value (get headers op)}))
           entry-errors (for [op present
                              entry (entries op headers)
                              error (entry-errors route-id compress? op entry)]
                          error)
           names (for [op present
                       name (distinct (map first (entries op headers)))
                       :when (string? name)]
                   [(lower-case name) op])
           repeated (for [[name same] (group-by first names)
                          :when (< 1 (count same))]
                      (route-error ::header-name-repeated
                                   "A route header name must occur only once in route :headers, in any letter case."
                                   {:route route-id :name name :operations (mapv second same)}))]
       (cond-> (vec (concat shape-errors entry-errors (sort-by (comp :name :data) repeated)))
         (seq unsupported)
         (conj (route-error ::headers-key-unsupported
                            "Route :headers has unsupported keys."
                            {:route route-id :keys (vec unsupported)})))))))

(defn commands
  "Compiles the valid `:headers` of a route into header commands
  `[operation name value]`, with lower-case names. `:unset` commands have
  the value \"\". Returns nil for no headers."
  [headers]
  (not-empty
   (vec (for [op operations
              [name value] (sort-by (comp lower-case first) (entries op headers))]
          [op (lower-case name) value]))))
