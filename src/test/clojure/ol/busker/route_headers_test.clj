(ns ol.busker.route-headers-test
  (:require
   [clojure.test :refer [are deftest is testing]]
   [ol.busker.config :as cfg]
   [ol.busker.route-headers :as route-headers]))

(defn- ok-handler
  [_]
  {:status 200})

(defn- load-errors
  ([headers]
   (load-errors headers {}))
  ([headers opts]
   (try
     (cfg/load! (merge {:entrypoints {:http {:bind ":8080" :tls false}}
                        :dispatch {:app {:handler ok-handler :headers headers}}}
                       opts))
     nil
     (catch clojure.lang.ExceptionInfo e
       (:errors (ex-data e))))))

(defn- error-ids
  ([headers]
   (error-ids headers {}))
  ([headers opts]
   (set (map :error (load-errors headers opts)))))

(deftest commands-test
  (testing "each header line becomes one command with a lower-case name"
    (is (= [[:unset "x-powered-by" ""]
            [:set "cache-control" "no-store"]
            [:set "x-frame-options" "DENY"]
            [:merge "vary" "origin"]
            [:add "link" "</a.css>; rel=preload"]
            [:add "link" "</b.js>; rel=preload"]]
           (route-headers/commands
            {:set {"X-Frame-Options" "DENY" "cache-control" "no-store"}
             :unset #{"X-Powered-By"}
             :add {"link" ["</a.css>; rel=preload" "</b.js>; rel=preload"]}
             :merge {"vary" "origin"}}))))
  (testing "no headers compile to no commands"
    (is (nil? (route-headers/commands nil)))))

(deftest compile-table-test
  (testing "the route table has the header commands of each route in route index order"
    (is (= [nil [[:set "x-a" "1"]]]
           (:route-headers
            (cfg/route-table
             (cfg/load! {:entrypoints {:http {:bind ":8080" :tls false}}
                         :dispatch {:a {:handler ok-handler :match {:path "/a"}}
                                    :b {:handler ok-handler :headers {:set {"x-a" "1"}}}}})))))))

(deftest validation-test
  (testing "valid :headers load"
    (is (nil? (load-errors {:set {"x-frame-options" "DENY"}
                            :unset ["x-powered-by"]
                            :add {"link" ["</a>" "</b>"]}
                            :merge {"vary" "origin"}}))))
  (testing "H2O's prohibited names are rejected in every operation and letter case"
    (are [headers] (= #{::route-headers/header-name-prohibited} (error-ids headers))
      {:set {"connection" "close"}}
      {:set {"Content-Length" "1"}}
      {:add {"transfer-encoding" "chunked"}}
      {:merge {"date" "x"}}
      {:unset ["server"]}))
  (testing "names must be HTTP tokens"
    (are [name] (= #{::route-headers/header-name-invalid} (error-ids {:set {name "v"}}))
      ""
      "x a"
      ":status"
      "x\u0000a"
      :x-a))
  (testing "values must be non-empty and free of control characters"
    (are [value] (= #{::route-headers/header-value-invalid} (error-ids {:set {"x-a" value}}))
      ""
      " "
      " padded"
      "a\r\nb: c"
      "a\u0000"
      1)
    (is (= #{::route-headers/header-value-invalid} (error-ids {:add {"x-a" ["ok" ""]}}))))
  (testing "a name may occur only once"
    (is (= #{::route-headers/header-name-repeated}
           (error-ids {:set {"x-a" "1"} :unset ["X-A"]})))
    (is (= #{::route-headers/header-name-repeated}
           (error-ids {:set {"x-a" "1" "X-A" "2"}}))))
  (testing "compression rejects content-encoding changes and :set or :unset on vary"
    (are [headers] (= #{::route-headers/header-name-prohibited} (error-ids headers))
      {:set {"content-encoding" "identity"}}
      {:add {"Content-Encoding" "gzip"}}
      {:merge {"content-encoding" "gzip"}}
      {:unset ["content-encoding"]}
      {:set {"vary" "Origin"}}
      {:unset ["Vary"]})
    (is (nil? (load-errors {:merge {"vary" "Origin"}})))
    (is (nil? (load-errors {:unset ["content-encoding"] :set {"vary" "Origin"}}
                           {:compress? false}))))
  (testing "the map and each operation must have the right shape"
    (is (contains? (error-ids [:set]) ::route-headers/headers-invalid))
    (is (= #{::route-headers/headers-key-unsupported} (error-ids {:append {"x-a" "1"}})))
    (is (= #{::route-headers/headers-key-unsupported} (error-ids {:bad {} "typo" {}})))
    (are [headers] (= #{::route-headers/headers-operation-invalid} (error-ids headers))
      {:set {}}
      {:unset "x-a"}
      {:unset []}
      {:add ["x-a"]})
    (are [headers] (= #{::route-headers/header-value-invalid} (error-ids headers))
      {:set {"x-a" ["1" "2"]}}
      {:add {"x-a" []}})))
