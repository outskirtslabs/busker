(ns ol.busker.routes-test
  (:require
   [clojure.test :refer [are deftest is testing]]
   [ol.busker.config :as cfg]
   [ol.busker.routes :as routes]
   [ol.busker.test-utils :as util])
  (:import
   [java.util Locale]))

(defn ok-handler
  [_]
  {:status 200})

(defn alt-handler
  [_]
  {:status 204})

(def ^:private plain-and-tls
  {:tls {:certificates {:load [{:type :pem
                                :cert-file (util/fixture-cert-path)
                                :key-file (util/fixture-key-path)}]}}
   :entrypoints {:http {:bind ":8080" :tls false}
                 :https {:bind ":8443" :tls {:tls-compatibility-mode :modern}}}})

(defn- table
  [dispatch]
  (cfg/route-table (cfg/load! (assoc plain-and-tls :dispatch dispatch))))

(defn- errors
  [dispatch]
  (try
    (cfg/load! (assoc plain-and-tls :dispatch dispatch))
    nil
    (catch clojure.lang.ExceptionInfo e
      (:errors (ex-data e)))))

(defn- error-ids
  [dispatch]
  (set (map :error (errors dispatch))))

(defn- entrypoint-hosts
  "Returns the `[host port]` of each hostconf in the hosts array of each
  entrypoint, with `:fallback` for the fallback host."
  [{:keys [hostconfs entrypoints]}]
  (into {}
        (map (fn [{:keys [id hosts fallback?]}]
               [id (cond-> (mapv #((juxt :host :port) (hostconfs %)) hosts)
                     fallback? (conj :fallback))]))
        entrypoints))

(defn- paths-of
  [{:keys [hostconfs route-ids]} host port]
  (some (fn [hostconf]
          (when (= [host port] ((juxt :host :port) hostconf))
            (into {} (map (fn [[path index]] [path (get route-ids index :challenge)])) (:paths hostconf))))
        hostconfs))

(deftest default-route-test
  (testing "a route without :match or :entrypoints serves every host and path of every entrypoint"
    (let [t (table {:app {:handler ok-handler}})]
      (is (= [{:host "*" :port 65535 :strict? false :paths [["/" 0]]}]
             (:hostconfs t)))
      (is (= {:http [["*" 65535]] :https [["*" 65535]]}
             (entrypoint-hosts t))))))

(deftest host-order-test
  (testing "exact hosts come first, then wildcards with the longest suffix first, then *"
    (let [t (table {:a {:match {:host "b.example.com"} :handler ok-handler}
                    :b {:match {:host "A.example.com"} :handler ok-handler}
                    :c {:match {:host "*.example.com"} :handler ok-handler}
                    :d {:match {:host "*.api.example.com"} :handler ok-handler}
                    :e {:match {:host "*.b.example.com"} :handler ok-handler}
                    :f {:handler ok-handler}})]
      (is (= [["a.example.com" 65535] ["b.example.com" 65535]
              ["*.api.example.com" 65535] ["*.b.example.com" 65535]
              ["*.example.com" 65535] ["*" 65535]]
             (:http (entrypoint-hosts t))))
      (is (= [true true true true true false]
             (map :strict? (:hostconfs t))))))

  (testing "an entrypoint without a * host ends with the fallback host"
    (is (= {:http [["api.example.com" 65535] :fallback]
            :https [["api.example.com" 65535] :fallback]}
           (entrypoint-hosts (table {:api {:match {:host "api.example.com"}
                                           :handler ok-handler}})))))

  (testing "an entrypoint that no route binds has only the fallback host"
    (is (= {:http [:fallback]
            :https [["*" 65535]]}
           (entrypoint-hosts (table {:app {:entrypoints #{:https}
                                           :handler ok-handler}}))))))

(deftest path-table-test
  (testing "routes of one host share a hostconf, with normalized paths"
    (let [t (table {:app {:match {:host "example.com"} :handler ok-handler}
                    :api {:match {:host "example.com" :path "/api/"} :handler ok-handler}
                    :v2 {:match {:host "example.com" :path "/api/v2"} :handler ok-handler}})]
      (is (= {"/" :app "/api" :api "/api/v2" :v2}
             (paths-of t "example.com" 65535)))))

  (testing "route indexes follow the sorted route ids"
    (is (= [:a :b :c]
           (:route-ids (table {:c {:match {:path "/c"} :handler ok-handler}
                               :a {:match {:path "/a"} :handler ok-handler}
                               :b {:handler ok-handler}}))))))

(deftest portless-host-split-test
  (testing "a host with the same paths on plain and TLS entrypoints uses port 65535"
    (is (= {:http [["api.example.com" 65535] :fallback]
            :https [["api.example.com" 65535] :fallback]}
           (entrypoint-hosts
            (table {:api {:match {:host "api.example.com"} :handler ok-handler}})))))

  (testing "a host with different paths on plain and TLS entrypoints splits into ports 80 and 443"
    (let [t (table {:api {:match {:host "api.example.com"} :handler ok-handler}
                    :bff {:match {:host "api.example.com" :path "/bff"}
                          :entrypoints #{:https}
                          :handler ok-handler}})]
      (is (= {:http [["api.example.com" 80] :fallback]
              :https [["api.example.com" 443] :fallback]}
             (entrypoint-hosts t)))
      (is (= {"/" :api} (paths-of t "api.example.com" 80)))
      (is (= {"/" :api "/bff" :bff} (paths-of t "api.example.com" 443))))))

(deftest explicit-port-test
  (testing "a host with a port registers that port"
    (is (= {:http [["::1" 8081] ["api.example.com" 8080] :fallback]
            :https [["::1" 8081] ["api.example.com" 8080] :fallback]}
           (entrypoint-hosts
            (table {:api {:match {:host "api.example.com:8080"} :handler ok-handler}
                    :v6 {:match {:host "[::1]:8081"} :handler ok-handler}}))))))

(deftest catch-all-per-entrypoint-test
  (testing "entrypoints with different * routes get separate catch-all hostconfs"
    (let [t (table {:public {:entrypoints #{:http} :handler ok-handler}
                    :admin {:entrypoints #{:https} :handler ok-handler}})]
      (is (= {:http [["*" 65535]] :https [["*" 65534]]}
             (entrypoint-hosts t)))
      (is (= {"/" :public} (paths-of t "*" 65535)))
      (is (= {"/" :admin} (paths-of t "*" 65534))))))

(defn- managed
  "Returns `config` with the managed certificate names `names`."
  [config names]
  (-> config
      (assoc-in [:tls :certificates :manage] names)
      (assoc-in [:tls :issuers] [{:directory-url "https://acme.example/directory"}])))

(defn- managed-table
  [names dispatch]
  (cfg/route-table (cfg/load! (managed (assoc plain-and-tls :dispatch dispatch) names))))

(defn- managed-error-ids
  [names dispatch]
  (try
    (cfg/load! (managed (assoc plain-and-tls :dispatch dispatch) names))
    #{}
    (catch clojure.lang.ExceptionInfo e
      (set (map :error (:errors (ex-data e)))))))

(def ^:private challenge
  {routes/challenge-path :challenge})

(deftest challenge-path-test
  (testing "a managed host with a route on both entrypoints splits, with the challenge path only on plain HTTP"
    (let [t (managed-table ["App.Example.com"] {:app {:match {:host "app.example.com"} :handler ok-handler}})]
      (is (= {:http [["app.example.com" 80] ["app.example.com" 8080] :fallback]
              :https [["app.example.com" 443] :fallback]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :app} challenge) (paths-of t "app.example.com" 80)))
      (is (= {"/" :app} (paths-of t "app.example.com" 443)))
      (is (= 1 (:challenge-index t)))
      (is (= [:app] (:route-ids t)))))

  (testing "a request to the bind port of a plain entrypoint, as Pebble sends it, gets only the challenge path"
    (is (= challenge
           (paths-of (managed-table ["app.example.com"]
                                    {:app {:match {:host "app.example.com"} :handler ok-handler}})
                     "app.example.com" 8080))))

  (testing "a managed host under a wildcard route gets an exact hostconf copying wildcard paths, leaving the wildcard untouched for unmanaged hosts"
    (let [t (managed-table ["api.example.com"]
                           {:wild {:match {:host "*.example.com"} :handler ok-handler}
                            :deep {:match {:host "*.api.example.com"} :handler ok-handler}
                            :docs {:match {:host "*.example.com" :path "/docs"} :handler ok-handler}})]
      (is (= {:http [["api.example.com" 8080] ["api.example.com" 65535] ["*.api.example.com" 65535] ["*.example.com" 65535] :fallback]
              :https [["*.api.example.com" 65535] ["*.example.com" 65535] :fallback]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :wild "/docs" :docs} challenge) (paths-of t "api.example.com" 65535)))
      (is (= challenge (paths-of t "api.example.com" 8080)))
      (is (= {"/" :wild "/docs" :docs} (paths-of t "*.example.com" 65535)))))

  (testing "a managed host under a * route gets an exact hostconf copying * paths, leaving * untouched for unmanaged hosts"
    (let [t (managed-table ["app.example.com"]
                           {:app {:handler ok-handler}
                            :static {:match {:path "/static"} :handler ok-handler}})]
      (is (= {:http [["app.example.com" 8080] ["app.example.com" 65535] ["*" 65535]]
              :https [["*" 65535]]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :app "/static" :static} challenge) (paths-of t "app.example.com" 65535)))
      (is (= (merge {"/" :app "/static" :static} challenge) (paths-of t "app.example.com" 8080)))
      (is (= {"/" :app "/static" :static} (paths-of t "*" 65535)))))

  (testing "a user route id equal to :ol.busker.routes/challenge never collides with the internal challenge marker"
    (let [dispatch {::routes/challenge {:match {:host "app.example.com"} :handler ok-handler}}
          t-managed (managed-table ["app.example.com"] dispatch)
          t-plain (table dispatch)]
      (is (= [::routes/challenge] (:route-ids t-managed)))
      (is (= 1 (:challenge-index t-managed)))
      (is (= {"/" ::routes/challenge routes/challenge-path :challenge}
             (paths-of t-managed "app.example.com" 80)))
      (is (= {"/" ::routes/challenge}
             (paths-of t-managed "app.example.com" 443)))
      (is (= {"/" ::routes/challenge}
             (paths-of t-plain "app.example.com" 65535)))))

  (testing "a Unix-only plain entrypoint adds port-80 challenge authority and conflicts with a differing TCP plain entrypoint"
    (is (contains? (try
                     (cfg/load! (managed (assoc plain-and-tls
                                                :entrypoints {:public {:bind ":8080" :tls false}
                                                              :unix {:bind "unix:/tmp/busker-test.sock" :tls false}}
                                                :dispatch {:app {:entrypoints #{:public} :handler ok-handler}
                                                           :admin {:entrypoints #{:unix} :handler ok-handler}})
                                         ["app.example.com"]))
                     #{}
                     (catch clojure.lang.ExceptionInfo e
                       (set (map :error (:errors (ex-data e))))))
                   ::routes/route-host-table-conflict)))

  (testing "a managed host with only an HTTPS route gets only the challenge path on plain HTTP"
    (let [t (managed-table ["app.example.com"]
                           {:app {:entrypoints #{:https} :handler ok-handler}})]
      (is (= {:http [["app.example.com" 8080] ["app.example.com" 65535] :fallback]
              :https [["*" 65535]]}
             (entrypoint-hosts t)))
      (is (= challenge (paths-of t "app.example.com" 65535)))))

  (testing "a plain listener on the same port number as a separate TLS listener skips the conflicting non-80 challenge port"
    (let [t (cfg/route-table
             (cfg/load! (managed (assoc plain-and-tls
                                        :entrypoints {:http {:bind "127.0.0.1:8080" :tls false}
                                                      :https {:bind "127.0.0.2:8080"
                                                              :tls {:tls-compatibility-mode :modern}}}
                                        :dispatch {:app {:entrypoints #{:https}
                                                         :match {:host "app.example.com:8080"}
                                                         :handler ok-handler}})
                                 ["app.example.com"])))]
      (is (= {:http [["app.example.com" 65535] :fallback]
              :https [["app.example.com" 8080] :fallback]}
             (entrypoint-hosts t)))
      (is (= challenge (paths-of t "app.example.com" 65535)))
      (is (= {"/" :app} (paths-of t "app.example.com" 8080)))))

  (testing "a route binding explicit port 80 on both plain and TLS entrypoints separates the plain challenge hostconf onto port 65535"
    (let [t (managed-table ["app.example.com"]
                           {:app {:match {:host "app.example.com:80"} :handler ok-handler}})]
      (is (= {:http [["app.example.com" 8080] ["app.example.com" 65535] :fallback]
              :https [["app.example.com" 80] :fallback]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :app} challenge) (paths-of t "app.example.com" 65535)))
      (is (= {"/" :app} (paths-of t "app.example.com" 80)))))

  (testing "a plain portless managed host avoids colliding with an explicit port-80 TLS host while another TLS host uses port 443"
    (let [t (cfg/route-table
             (cfg/load! (managed (assoc plain-and-tls
                                        :entrypoints {:http {:bind "127.0.0.1:8080" :tls false}
                                                      :https-80 {:bind "127.0.0.2:80"
                                                                 :tls {:tls-compatibility-mode :modern}}
                                                      :https-443 {:bind "127.0.0.2:8443"
                                                                  :tls {:tls-compatibility-mode :modern}}}
                                        :dispatch {:plain-app {:entrypoints #{:http}
                                                               :match {:host "app.example.com"}
                                                               :handler ok-handler}
                                                   :tls-80 {:entrypoints #{:https-80}
                                                            :match {:host "app.example.com:80"}
                                                            :handler ok-handler}
                                                   :tls-443 {:entrypoints #{:https-443}
                                                             :match {:host "app.example.com"}
                                                             :handler ok-handler}})
                                 ["app.example.com"])))]
      (is (= {:http [["app.example.com" 8080] ["app.example.com" 65535] :fallback]
              :https-80 [["app.example.com" 80] :fallback]
              :https-443 [["app.example.com" 443] :fallback]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :plain-app} challenge) (paths-of t "app.example.com" 65535)))
      (is (= {"/" :tls-80} (paths-of t "app.example.com" 80)))
      (is (= {"/" :tls-443} (paths-of t "app.example.com" 443)))))

  (testing "a portless TLS host keeps port 65535 when another TLS entrypoint binds explicit port 443 and plain HTTP uses port 80"
    (let [t (cfg/route-table
             (cfg/load! (managed (assoc plain-and-tls
                                        :entrypoints {:http {:bind "127.0.0.1:8080" :tls false}
                                                      :https-portless {:bind "127.0.0.2:8443"
                                                                       :tls {:tls-compatibility-mode :modern}}
                                                      :https-443 {:bind "127.0.0.3:8443"
                                                                  :tls {:tls-compatibility-mode :modern}}}
                                        :dispatch {:plain-app {:entrypoints #{:http}
                                                               :match {:host "app.example.com"}
                                                               :handler ok-handler}
                                                   :tls-portless {:entrypoints #{:https-portless}
                                                                  :match {:host "app.example.com"}
                                                                  :handler ok-handler}
                                                   :tls-443 {:entrypoints #{:https-443}
                                                             :match {:host "app.example.com:443"}
                                                             :handler ok-handler}})
                                 ["app.example.com"])))]
      (is (= {:http [["app.example.com" 80] ["app.example.com" 8080] :fallback]
              :https-portless [["app.example.com" 65535] :fallback]
              :https-443 [["app.example.com" 443] :fallback]}
             (entrypoint-hosts t)))
      (is (= (merge {"/" :plain-app} challenge) (paths-of t "app.example.com" 80)))
      (is (= {"/" :tls-portless} (paths-of t "app.example.com" 65535)))
      (is (= {"/" :tls-443} (paths-of t "app.example.com" 443)))))

  (testing "rejects four distinct default-port tables for one managed host because H2O has only ports 80, 443 and 65535"
    (is (contains? (try
                     (cfg/load! (managed (assoc plain-and-tls
                                                :entrypoints {:http {:bind "127.0.0.1:8080" :tls false}
                                                              :https-80 {:bind "127.0.0.2:80"
                                                                         :tls {:tls-compatibility-mode :modern}}
                                                              :https-portless {:bind "127.0.0.2:8443"
                                                                               :tls {:tls-compatibility-mode :modern}}
                                                              :https-443 {:bind "127.0.0.3:8443"
                                                                          :tls {:tls-compatibility-mode :modern}}}
                                                :dispatch {:plain-app {:entrypoints #{:http}
                                                                       :match {:host "app.example.com"}
                                                                       :handler ok-handler}
                                                           :tls-80 {:entrypoints #{:https-80}
                                                                    :match {:host "app.example.com:80"}
                                                                    :handler ok-handler}
                                                           :tls-portless {:entrypoints #{:https-portless}
                                                                          :match {:host "app.example.com"}
                                                                          :handler ok-handler}
                                                           :tls-443 {:entrypoints #{:https-443}
                                                                     :match {:host "app.example.com:443"}
                                                                     :handler ok-handler}})
                                         ["app.example.com"]))
                     #{}
                     (catch clojure.lang.ExceptionInfo e
                       (set (map :error (:errors (ex-data e))))))
                   ::routes/route-host-table-conflict)))

  (testing "a wildcard name gets no challenge path, because HTTP-01 cannot validate it"
    (let [dispatch {:app {:handler ok-handler}}]
      (is (= (table dispatch) (managed-table ["*.example.com"] dispatch))))))

(deftest challenge-path-errors-test
  (testing "rejects a route at or under the challenge path on a managed plain HTTP host"
    (are [route] (contains? (managed-error-ids ["app.example.com"] {:app (assoc route :handler ok-handler)})
                            ::routes/route-challenge-path-reserved)
      {:match {:host "app.example.com" :path "/.well-known/acme-challenge"}}
      {:match {:host "app.example.com" :path "/.well-known/acme-challenge/"}}
      {:match {:host "app.example.com" :path "/.well-known/acme-challenge/token"}}
      {:match {:host "*.example.com" :path "/.well-known/acme-challenge"}}
      {:match {:path "/.well-known/acme-challenge"}}))

  (testing "rejects a plain entrypoint without a route for a managed host next to one with a route for it"
    (is (contains? (try
                     (cfg/load! (managed (assoc plain-and-tls
                                                :entrypoints {:public {:bind ":8080" :tls false}
                                                              :internal {:bind ":9100" :tls false}}
                                                :dispatch {:app {:match {:host "app.example.com"}
                                                                 :entrypoints #{:public}
                                                                 :handler ok-handler}
                                                           :other {:match {:host "other.example.com"}
                                                                   :entrypoints #{:internal}
                                                                   :handler ok-handler}})
                                         ["app.example.com"]))
                     #{}
                     (catch clojure.lang.ExceptionInfo e
                       (set (map :error (:errors (ex-data e))))))
                   ::routes/route-host-table-conflict)))

  (testing "accepts the challenge path on other hosts, on TLS entrypoints and next to it"
    (are [route] (= #{} (managed-error-ids ["app.example.com"] {:app (assoc route :handler ok-handler)}))
      {:match {:host "other.example.com" :path "/.well-known/acme-challenge"}}
      {:match {:host "app.example.com" :path "/.well-known/acme-challenge"} :entrypoints #{:https}}
      {:match {:host "app.example.com" :path "/.well-known/acme-challenges"}}
      {:match {:host "app.example.com" :path "/.well-known"}})))

(deftest route-handlers-test
  (testing "handlers resolve in route index order, with symbols resolved to their vars"
    (let [config (cfg/load! (assoc plain-and-tls
                                   :dispatch {:b {:match {:path "/b"}
                                                  :handler 'ol.busker.routes-test/ok-handler}
                                              :a {:handler #'ok-handler}}))]
      (is (= [#'ok-handler #'ok-handler]
             (cfg/route-handlers config))))))

(deftest route-on-logs-test
  (testing "on-log functions resolve in route index order, nil for a route without one"
    (let [config (cfg/load! (assoc plain-and-tls
                                   :dispatch {:b {:match {:path "/b"}
                                                  :handler ok-handler
                                                  :on-log 'ol.busker.routes-test/ok-handler}
                                              :a {:handler ok-handler}}))]
      (is (= {:a nil :b #'ok-handler}
             (zipmap (:route-ids (cfg/route-table config)) (cfg/route-on-logs config))))))
  (testing "rejects an :on-log that is not a function, var or qualified symbol"
    (is (some (fn [{:keys [data]}]
                (some #(= :on-log (last (:path %))) (:problems data)))
              (errors {:app {:handler ok-handler :on-log "not a function"}})))))

(deftest reload-snapshot-test
  (let [snapshot #(cfg/normalized-snapshot (assoc plain-and-tls :dispatch %))]
    (testing "new function values, vars and symbols for the same routes give the same snapshot"
      (is (= (snapshot {:app {:handler (fn [_] {:status 200})}
                        :api {:match {:host "api.example.com"} :handler #'ok-handler}
                        :sym {:match {:path "/s"} :handler 'ol.busker.routes-test/ok-handler}})
             (snapshot {:app {:handler (fn [_] {:status 201})}
                        :api {:match {:host "api.example.com"} :handler #'ok-handler}
                        :sym {:match {:path "/s"} :handler 'ol.busker.routes-test/ok-handler}}))))
    (testing "switching a route from one var to another gives a new snapshot"
      (is (not= (snapshot {:app {:handler #'ok-handler}})
                (snapshot {:app {:handler #'alt-handler}}))))
    (testing "a var and its qualified symbol give the same snapshot"
      (is (= (snapshot {:app {:handler #'ok-handler}})
             (snapshot {:app {:handler 'ol.busker.routes-test/ok-handler}}))))
    (testing "new :on-log function values give the same snapshot"
      (is (= (snapshot {:app {:handler ok-handler :on-log (fn [_] :a)}})
             (snapshot {:app {:handler ok-handler :on-log (fn [_] :b)}}))))
    (testing "switching :on-log from one var to another gives a new snapshot"
      (is (not= (snapshot {:app {:handler ok-handler :on-log #'ok-handler}})
                (snapshot {:app {:handler ok-handler :on-log #'alt-handler}}))))
    (testing "an :on-log var and its qualified symbol give the same snapshot"
      (is (= (snapshot {:app {:handler ok-handler :on-log #'ok-handler}})
             (snapshot {:app {:handler ok-handler :on-log 'ol.busker.routes-test/ok-handler}}))))
    (testing "adding :on-log gives a new snapshot"
      (is (not= (snapshot {:app {:handler ok-handler}})
                (snapshot {:app {:handler ok-handler :on-log ok-handler}}))))
    (testing "a changed route match gives a new snapshot"
      (is (not= (snapshot {:app {:handler ok-handler}})
                (snapshot {:app {:match {:path "/app"} :handler ok-handler}}))))
    (testing "omitted :internal? matches :internal? false, and toggling to true gives a new snapshot"
      (is (= (snapshot {:app {:handler ok-handler}})
             (snapshot {:app {:handler ok-handler :internal? false}})))
      (is (not= (snapshot {:app {:handler ok-handler :internal? false}})
                (snapshot {:app {:handler ok-handler :internal? true}})))
      (is (not= (snapshot {:app {:handler ok-handler}})
                (snapshot {:app {:handler ok-handler :internal? true}}))))))

(deftest dispatch-shape-errors-test
  (testing "rejects a vector :dispatch"
    (is (contains? (error-ids [{:handler ok-handler}]) ::routes/dispatch-not-map)))

  (testing "rejects the keys of the vector :dispatch"
    (are [route] (contains? (error-ids {:app (assoc route :handler ok-handler)})
                            ::routes/route-key-unsupported)
      {:group :site}
      {:terminal? true}
      {:middleware [identity]}))

  (testing "rejects a function :match"
    (is (contains? (error-ids {:app {:match (constantly true) :handler ok-handler}})
                   ::routes/route-match-invalid)))

  (testing "requires a :handler or a :proxy"
    (is (contains? (error-ids {:app {:match {:path "/"}}})
                   ::routes/route-handler-missing)))

  (testing "rejects a route with both a :handler and a :proxy"
    (is (= #{::routes/route-handler-conflict}
           (error-ids {:app {:handler ok-handler
                             :proxy {:targets "http://127.0.0.1:9000"}}}))))

  (testing "rejects unknown and empty :entrypoints"
    (is (contains? (error-ids {:app {:entrypoints #{:missing} :handler ok-handler}})
                   ::routes/route-entrypoint-missing))
    (is (contains? (error-ids {:app {:entrypoints #{} :handler ok-handler}})
                   ::routes/route-entrypoints-invalid)))

  (testing "accepts boolean :internal? and rejects non-boolean values"
    (is (= [false true]
           (:route-internal? (table {:a {:match {:path "/a"} :handler ok-handler :internal? false}
                                     :b {:match {:path "/b"} :handler ok-handler :internal? true}}))))
    (is (= [false]
           (:route-internal? (table {:a {:handler ok-handler}}))))
    (are [v] (contains? (error-ids {:app {:handler ok-handler :internal? v}})
                        ::routes/route-internal-invalid)
      "yes"
      1
      nil
      :true)))

(deftest host-and-path-errors-test
  (testing "rejects invalid hosts, including a catch-all with a port"
    (are [host] (contains? (error-ids {:app {:match {:host host} :handler ok-handler}})
                           ::routes/route-host-invalid)
      "*:8080"
      "api.example.com:0"
      "api.example.com:65535"
      "api.*.com"
      "a b.com"
      ""))

  (testing "normalizes host case with the root locale"
    (let [previous (Locale/getDefault)]
      (try
        (Locale/setDefault (Locale/forLanguageTag "tr-TR"))
        (is (= {:name "api.example.com" :port nil :kind :exact}
               (routes/parse-host "API.EXAMPLE.COM")))
        (finally
          (Locale/setDefault previous)))))

  (testing "rejects paths that H2O cannot match as given"
    (are [path] (contains? (error-ids {:app {:match {:path path} :handler ok-handler}})
                           ::routes/route-path-invalid)
      "api"
      "//"
      "/a//"
      "/a//b"
      "/a/../b"
      "/a/./b"
      "/a?b"
      "/a%20b"
      "/api\u0000/private")))

(deftest authority-table-errors-test
  (testing "rejects two routes on one entrypoint, host, port and normalized path"
    (is (contains? (error-ids {:a {:match {:path "/api"} :handler ok-handler}
                               :b {:match {:path "/api/"} :handler ok-handler}})
                   ::routes/route-duplicate)))

  (testing "rejects a host both without a port and with a default port on one entrypoint"
    (are [port] (contains? (error-ids {:a {:match {:host "api.example.com"} :handler ok-handler}
                                       :b {:match {:host (str "api.example.com:" port)
                                                   :path "/b"}
                                           :handler ok-handler}})
                           ::routes/route-host-default-port-collision)
      80
      443))

  (testing "rejects entrypoints that share a host and port with different paths"
    (let [config (assoc plain-and-tls
                        :entrypoints {:one {:bind ":8080" :tls false}
                                      :two {:bind ":8081" :tls false}}
                        :dispatch {:a {:match {:host "api.example.com"} :handler ok-handler}
                                   :b {:match {:host "api.example.com" :path "/b"}
                                       :entrypoints #{:two}
                                       :handler ok-handler}})]
      (is (contains? (set (map :error (try (cfg/load! config) nil
                                           (catch clojure.lang.ExceptionInfo e
                                             (:errors (ex-data e))))))
                     ::routes/route-host-table-conflict)))))
