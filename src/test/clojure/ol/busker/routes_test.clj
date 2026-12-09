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
            (into {} (map (fn [[path index]] [path (route-ids index)])) (:paths hostconf))))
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

(deftest route-handlers-test
  (testing "handlers resolve in route index order, with symbols resolved to their vars"
    (let [config (cfg/load! (assoc plain-and-tls
                                   :dispatch {:b {:match {:path "/b"}
                                                  :handler 'ol.busker.routes-test/ok-handler}
                                              :a {:handler #'ok-handler}}))]
      (is (= [#'ok-handler #'ok-handler]
             (cfg/route-handlers config))))))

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
    (testing "a changed route match gives a new snapshot"
      (is (not= (snapshot {:app {:handler ok-handler}})
                (snapshot {:app {:match {:path "/app"} :handler ok-handler}}))))))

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
                   ::routes/route-entrypoints-invalid))))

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
