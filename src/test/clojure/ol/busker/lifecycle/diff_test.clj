(ns ol.busker.lifecycle.diff-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [ol.busker.config :as config]
   [ol.busker.lifecycle.diff :as diff]
   [ol.busker.specs :as specs]
   [ol.clave.storage :as storage]))

(set! *warn-on-reflection* true)

(defrecord EqualFieldStorage [label])
(extend-type EqualFieldStorage storage/Storage)

(defrecord FactoryOptionRecord [host port])

(defn sample-handler-a [_] {:status 200 :body "a"})
(defn sample-handler-b [_] {:status 200 :body "b"})
(defn sample-log-a [_] nil)
(defn sample-log-b [_] nil)

(defn- base-user-config
  ([] (base-user-config {}))
  ([overrides]
   (merge {:entrypoints {:http {:bind "127.0.0.1:8080" :tls false}}
           :dispatch {:app {:match {:host "*" :path "/"}
                            :handler #'sample-handler-a
                            :on-log #'sample-log-a}
                      :api {:match {:host "*" :path "/api"}
                            :proxy {:targets ["http://127.0.0.1:9000"]}
                            :on-log #'sample-log-a}}}
          overrides)))

(defn- classify-configs
  ([old-cfg new-cfg]
   (classify-configs old-cfg new-cfg {}))
  ([old-cfg new-cfg opts]
   (diff/classify
    (merge {:old-comparison (config/comparison-snapshot old-cfg)
            :new-comparison (config/comparison-snapshot new-cfg)
            :force? false
            :failed-worker? false}
           opts))))

(deftest unchanged-configs-classify-as-unchanged-test
  (let [fn-handler (fn [_] {:status 200})
        fn-log (fn [_] nil)
        cfg-with-fns (base-user-config {:dispatch {:app {:handler fn-handler
                                                         :on-log fn-log}}})]
    (testing "identical snapshots with vars"
      (is (= {:mode :unchanged}
             (classify-configs (base-user-config) (base-user-config)))))
    (testing "identical snapshots with the same function instances"
      (is (= {:mode :unchanged}
             (classify-configs cfg-with-fns cfg-with-fns))))
    (testing "var and qualified symbol referring to the same var"
      (let [with-var (base-user-config)
            with-sym (assoc-in with-var [:dispatch :app :handler]
                               'ol.busker.lifecycle.diff-test/sample-handler-a)]
        (is (= {:mode :unchanged}
               (classify-configs with-var with-sym)))))))

(deftest force-and-failed-worker-always-escalate-to-full-generation-test
  (let [cfg-a (base-user-config)
        cfg-b (assoc-in cfg-a [:dispatch :app :handler] #'sample-handler-b)]
    (testing "force? escalates unchanged and in-place eligible configs"
      (is (= {:mode :full-generation}
             (classify-configs cfg-a cfg-a {:force? true})))
      (is (= {:mode :full-generation}
             (classify-configs cfg-a cfg-b {:force? true}))))
    (testing "failed-worker? escalates unchanged and in-place eligible configs"
      (is (= {:mode :full-generation}
             (classify-configs cfg-a cfg-a {:failed-worker? true})))
      (is (= {:mode :full-generation}
             (classify-configs cfg-a cfg-b {:failed-worker? true}))))))

(deftest every-top-level-key-classifies-as-full-generation-test
  (let [base (base-user-config)
        mutations {:entrypoints {:http {:bind "127.0.0.1:8081" :tls false}}
                   :tls {:session-tickets {:disabled? true}}
                   :max-connections 2048
                   :n-workers 1
                   :worker-hot-poll-micros 50
                   :request-threads :reuse-within-connection
                   :output-buffer-size 65536
                   :fixed-response-max-body-size 16384
                   :fixed-response-slots 128
                   :large-response-head-warnings? false
                   :server-name "other/1.0"
                   :proxy-status-identity "edge-1"
                   :max-request-entity-size 4096
                   :max-delegations 2
                   :max-reprocesses 3
                   :handshake-timeout 5000
                   :max-spare-pipes 4
                   :http1-req-timeout 5000
                   :http1-req-io-timeout 5000
                   :http1-upgrade? false
                   :http1-req-io-timeout-while-generating? true
                   :http2-idle-timeout 5000
                   :http2-graceful-shutdown-timeout 1000
                   :http2-max-streams 50
                   :http2-max-requests 50
                   :http2-max-streaming-requests 10
                   :http2-max-priority-streams 10
                   :http2-stream-window-size 65536
                   :http2-dos-delay 10
                   :http3-idle-timeout 5000
                   :http3-graceful-shutdown-timeout 1000
                   :http3-stream-window-size 65536
                   :http3-ack-frequency 2
                   :compress? false
                   :compress-min-size 200
                   :compress-gzip-level 5
                   :compress-brotli-level 5
                   :compress-zstd-level 5
                   :unknown-future-knob true}]
    (doseq [k (remove #{:proxy} (keys specs/default-config))]
      (is (contains? mutations k) (str "Missing mutation test case for default key " k)))
    (doseq [[k v] mutations]
      (testing (str "changing top-level " k)
        (is (= {:mode :full-generation}
               (classify-configs base (assoc base k v))))))))

(deftest route-handler-changes-classify-as-in-place-test
  (testing "replacing a var handler with another var"
    (let [cfg-a (base-user-config)
          cfg-b (assoc-in cfg-a [:dispatch :app :handler] #'sample-handler-b)]
      (is (= {:mode :in-place
              :changes {:handlers #{:app}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "replacing an anonymous closure with another closure"
    (let [cfg-a (base-user-config {:dispatch {:app {:handler (fn [_] {:status 200 :body "v1"})}}})
          cfg-b (base-user-config {:dispatch {:app {:handler (fn [_] {:status 200 :body "v2"})}}})]
      (is (= {:mode :in-place
              :changes {:handlers #{:app}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "replacing a closure with a var and vice versa"
    (let [cfg-fn (base-user-config {:dispatch {:app {:handler (fn [_] {:status 200})}}})
          cfg-var (base-user-config {:dispatch {:app {:handler #'sample-handler-a}}})]
      (is (= {:mode :in-place :changes {:handlers #{:app}}}
             (classify-configs cfg-fn cfg-var)))
      (is (= {:mode :in-place :changes {:handlers #{:app}}}
             (classify-configs cfg-var cfg-fn))))))

(deftest route-on-log-changes-test
  (testing "replacing existing non-nil :on-log on a :handler route"
    (let [cfg-a (base-user-config)
          cfg-b (assoc-in cfg-a [:dispatch :app :on-log] #'sample-log-b)]
      (is (= {:mode :in-place
              :changes {:on-logs #{:app}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "replacing existing non-nil :on-log on a :proxy route"
    (let [cfg-a (base-user-config)
          cfg-b (assoc-in cfg-a [:dispatch :api :on-log] (fn [_] :logged))]
      (is (= {:mode :in-place
              :changes {:on-logs #{:api}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "adding :on-log (absent -> fn) classifies as :in-place"
    (let [cfg-a (update-in (base-user-config) [:dispatch :app] dissoc :on-log)
          cfg-b (assoc-in cfg-a [:dispatch :app :on-log] #'sample-log-a)]
      (is (= {:mode :in-place
              :changes {:on-logs #{:app}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "removing :on-log (fn -> absent) classifies as :in-place"
    (let [cfg-a (base-user-config)
          cfg-b (update-in cfg-a [:dispatch :app] dissoc :on-log)]
      (is (= {:mode :in-place
              :changes {:on-logs #{:app}}}
             (classify-configs cfg-a cfg-b)))))
  (testing "setting :on-log from fn to nil classifies as :in-place; absent -> nil escalates for validation"
    (let [cfg-a (base-user-config)
          cfg-b (assoc-in cfg-a [:dispatch :app :on-log] nil)
          cfg-no-log (update-in cfg-a [:dispatch :app] dissoc :on-log)]
      (is (= {:mode :in-place
              :changes {:on-logs #{:app}}}
             (classify-configs cfg-a cfg-b)))
      (is (= {:mode :full-generation}
             (classify-configs cfg-no-log cfg-b))))))

(deftest route-headers-changes-classify-as-in-place-test
  (let [base (base-user-config)
        with-hdrs (assoc-in base [:dispatch :app :headers] {:set {"x-a" "1"}})
        edited-hdrs (assoc-in base [:dispatch :app :headers] {:set {"x-a" "2"}})]
    (testing "adding, editing, and removing route :headers on :handler and :proxy routes"
      (is (= {:mode :in-place :changes {:headers #{:app}}}
             (classify-configs base with-hdrs)))
      (is (= {:mode :in-place :changes {:headers #{:app}}}
             (classify-configs with-hdrs edited-hdrs)))
      (is (= {:mode :in-place :changes {:headers #{:app}}}
             (classify-configs with-hdrs base)))
      (is (= {:mode :in-place :changes {:headers #{:api}}}
             (classify-configs base (assoc-in base [:dispatch :api :headers] {:add {"x-b" "1"}})))))
    (testing "absent -> explicit nil escalates to :full-generation for validation"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :headers] nil)))))))

(deftest top-level-proxy-defaults-changes-test
  (let [base (assoc-in (base-user-config)
                       [:dispatch :api-override]
                       {:match {:host "*" :path "/override"}
                        :proxy {:targets ["http://127.0.0.1:9001"]
                                :io-timeout-ms 10000
                                :tls {:verify? false}}})]
    (testing "changing top-level :proxy :io-timeout-ms updates global proxy and inheriting routes only"
      (is (= {:mode :in-place
              :changes {:global-proxy? true
                        :proxies #{:api}}}
             (classify-configs base (assoc-in base [:proxy :io-timeout-ms] 5000)))))
    (testing "changing top-level :proxy :tls updates global proxy and inheriting routes only"
      (is (= {:mode :in-place
              :changes {:global-proxy? true
                        :proxies #{:api}}}
             (classify-configs base (assoc-in base [:proxy :tls] {:verify? false})))))
    (testing "changing top-level :proxy with no :proxy routes emits only :global-proxy? true"
      (let [handler-only (update base :dispatch select-keys [:app])]
        (is (= {:mode :in-place
                :changes {:global-proxy? true}}
               (classify-configs handler-only (assoc-in handler-only [:proxy :connect-timeout-ms] 2000))))))
    (testing "unknown key in top-level :proxy or :tls escalates to :full-generation"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:proxy :unknown] 1))))
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:proxy :tls :unknown] true)))))))

(deftest proxy-route-option-changes-classify-as-in-place-test
  (let [base (base-user-config)]
    (doseq [[label mutation]
            [["targets" #(assoc-in % [:dispatch :api :proxy :targets] ["http://127.0.0.1:9001"])]
             ["empty targets" #(assoc-in % [:dispatch :api :proxy :targets] [])]
             ["balancer" #(assoc-in % [:dispatch :api :proxy :balancer] :least-conn)]
             ["host-header :target" #(assoc-in % [:dispatch :api :proxy :host-header] :target)]
             ["host-header custom" #(assoc-in % [:dispatch :api :proxy :host-header] "tenant.example.com:8443")]
             ["tunnel?" #(assoc-in % [:dispatch :api :proxy :tunnel?] true)]
             ["request-headers" #(assoc-in % [:dispatch :api :proxy :request-headers] {:set {"x-a" "1"}})]
             ["connect-timeout-ms" #(assoc-in % [:dispatch :api :proxy :connect-timeout-ms] 1000)]
             ["first-byte-timeout-ms" #(assoc-in % [:dispatch :api :proxy :first-byte-timeout-ms] 2000)]
             ["io-timeout-ms" #(assoc-in % [:dispatch :api :proxy :io-timeout-ms] 3000)]
             ["keepalive-timeout-ms" #(assoc-in % [:dispatch :api :proxy :keepalive-timeout-ms] 0)]
             ["max-buffer-size" #(assoc-in % [:dispatch :api :proxy :max-buffer-size] 65536)]
             ["route :tls" #(assoc-in % [:dispatch :api :proxy :tls] {:verify? false})]]]
      (testing (str "changing route :proxy " label)
        (is (= {:mode :in-place
                :changes {:proxies #{:api}}}
               (classify-configs base (mutation base))))))
    (testing "combined handler, on-log, and proxy route changes classify together"
      (let [next-cfg (-> base
                         (assoc-in [:dispatch :app :handler] #'sample-handler-b)
                         (assoc-in [:dispatch :api :on-log] #'sample-log-b)
                         (assoc-in [:dispatch :api :proxy :targets] ["http://127.0.0.1:9002"]))]
        (is (= {:mode :in-place
                :changes {:handlers #{:app}
                          :on-logs #{:api}
                          :proxies #{:api}}}
               (classify-configs base next-cfg)))))
    (testing "unknown key inside route :proxy escalates to :full-generation"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :api :proxy :unknown-proxy-key] true)))))))

(deftest route-structural-and-mixed-changes-escalate-to-full-generation-test
  (let [base (base-user-config)]
    (testing "adding a route"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :extra]
                                              {:match {:path "/extra"}
                                               :handler #'sample-handler-a})))))
    (testing "removing a route"
      (is (= {:mode :full-generation}
             (classify-configs base (update base :dispatch dissoc :api)))))
    (testing "changing :match host or path"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :match :host] "app.example"))))
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :match :path] "/v2")))))
    (testing "changing :entrypoints"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :entrypoints] #{:http})))))
    (testing "changing :internal?"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :internal?] true)))))
    (testing "switching route kind between :handler and :proxy"
      (is (= {:mode :full-generation}
             (classify-configs base (-> base
                                        (update-in [:dispatch :app] dissoc :handler)
                                        (assoc-in [:dispatch :app :proxy]
                                                  {:targets ["http://127.0.0.1:9000"]}))))))
    (testing "adding an unknown route key"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc-in base [:dispatch :app :unknown-route-key] true)))))
    (testing "mixed structural and in-place changes"
      (is (= {:mode :full-generation}
             (classify-configs base (-> base
                                        (assoc-in [:dispatch :app :handler] #'sample-handler-b)
                                        (assoc :server-name "changed"))))))
    (testing "mixed structural and proxy-option changes escalate to :full-generation"
      (let [proxy-base (assoc-in base [:dispatch :api]
                                 {:match {:path "/api"}
                                  :proxy {:targets ["http://127.0.0.1:9000"]}})]
        (is (= {:mode :full-generation}
               (classify-configs proxy-base (-> proxy-base
                                                (assoc-in [:dispatch :api :proxy :targets]
                                                          ["http://127.0.0.1:9001"])
                                                (assoc :server-name "changed")))))))
    (testing "mixed structural direct callable (:tls :storage :factory) and handler change escalates to :full-generation"
      (let [cfg-a (assoc-in base [:tls :storage] {:factory (fn [_] :store-a)})
            cfg-b (-> base
                      (assoc-in [:tls :storage] {:factory (fn [_] :store-b)})
                      (assoc-in [:dispatch :app :handler] #'sample-handler-b))]
        (is (= {:mode :full-generation}
               (classify-configs cfg-a cfg-b)))))
    (testing "mixed structural direct callable (:tls :config-fn) and handler change escalates to :full-generation"
      (let [cfg-a (assoc-in base [:tls :config-fn] (fn [_] {:a 1}))
            cfg-b (-> base
                      (assoc-in [:tls :config-fn] (fn [_] {:a 2}))
                      (assoc-in [:dispatch :app :handler] #'sample-handler-b))]
        (is (= {:mode :full-generation}
               (classify-configs cfg-a cfg-b)))))
    (testing "distinct Storage records with identical fields compare by identity"
      (let [store-a (->EqualFieldStorage :same)
            store-b (->EqualFieldStorage :same)
            cfg-a (assoc-in base [:tls :storage] store-a)
            cfg-same (assoc-in base [:tls :storage] store-a)
            cfg-other-store (-> base
                                (assoc-in [:tls :storage] store-b)
                                (assoc-in [:dispatch :app :handler] #'sample-handler-b))]
        (is (= store-a store-b))
        (is (= {:mode :unchanged}
               (classify-configs cfg-a cfg-same)))
        (is (= {:mode :full-generation}
               (classify-configs cfg-a cfg-other-store)))))
    (testing "ordinary defrecord inside a factory option map compares without throwing"
      (let [cfg-a (assoc-in base [:tls :storage] {:factory 'my.ns/make-store
                                                  :endpoint (->FactoryOptionRecord "db1" 5432)})
            cfg-same (assoc-in base [:tls :storage] {:factory 'my.ns/make-store
                                                     :endpoint (->FactoryOptionRecord "db1" 5432)})
            cfg-diff (assoc-in base [:tls :storage] {:factory 'my.ns/make-store
                                                     :endpoint (->FactoryOptionRecord "db2" 5432)})]
        (is (= {:mode :unchanged}
               (classify-configs cfg-a cfg-same)))
        (is (= {:mode :full-generation}
               (classify-configs cfg-a cfg-diff)))))
    (testing "invalid :proxy nil never classifies as :unchanged"
      (is (= {:mode :full-generation}
             (classify-configs base (assoc base :proxy nil)))))
    (testing "adding an explicit route timeout equal to the inherited default updates snapshot in place without rebuilding pools"
      (let [proxy-base (assoc-in base [:dispatch :api]
                                 {:match {:path "/api"}
                                  :proxy {:targets ["http://127.0.0.1:9000"]}})
            explicit-same (assoc-in proxy-base [:dispatch :api :proxy :io-timeout-ms] 30000)]
        (is (= {:mode :in-place :changes {}}
               (classify-configs proxy-base explicit-same)))))
    (testing "adding explicit route defaults equal to compiled defaults updates snapshot in place without rebuilding pools"
      (let [proxy-base (assoc-in base [:dispatch :api]
                                 {:match {:path "/api"}
                                  :proxy {:targets ["http://127.0.0.1:9000"]}})]
        (is (= {:mode :in-place :changes {}}
               (classify-configs proxy-base
                                 (assoc-in proxy-base [:dispatch :api :proxy :balancer] :round-robin))))
        (is (= {:mode :in-place :changes {}}
               (classify-configs proxy-base
                                 (assoc-in proxy-base [:dispatch :api :proxy]
                                           {:targets [{:url "http://127.0.0.1:9000" :weight 1}]
                                            :balancer :round-robin
                                            :host-header :preserve
                                            :tunnel? false
                                            :request-headers {}}))))))
    (testing "adding explicit :tls {:ca-file nil} with default TLS updates snapshot without rebuilding pools"
      (let [proxy-base (assoc-in base [:dispatch :api]
                                 {:match {:path "/api"}
                                  :proxy {:targets ["http://127.0.0.1:9000"]}})]
        (is (= {:mode :in-place :changes {}}
               (classify-configs proxy-base
                                 (assoc-in proxy-base [:dispatch :api :proxy :tls] {:ca-file nil}))))
        (is (= {:mode :in-place :changes {}}
               (classify-configs proxy-base
                                 (assoc-in proxy-base [:proxy :tls] {:ca-file nil}))))))
    (testing "route :tls {:ca-file nil} clears an inherited top-level :ca-file"
      (let [with-ca (-> base
                        (assoc :proxy {:tls {:ca-file "/etc/ssl/ca.pem"}})
                        (assoc-in [:dispatch :api]
                                  {:match {:path "/api"}
                                   :proxy {:targets ["http://127.0.0.1:9000"]}}))
            cleared (assoc-in with-ca [:dispatch :api :proxy :tls] {:ca-file nil})]
        (is (= {:mode :in-place :changes {:proxies #{:api}}}
               (classify-configs with-ca cleared)))
        (is (= {:mode :in-place :changes {:global-proxy? true}}
               (classify-configs cleared (dissoc cleared :proxy))))))
    (testing "malformed route :request-headers nil escalates to :full-generation"
      (let [proxy-base (assoc-in base [:dispatch :api]
                                 {:match {:path "/api"}
                                  :proxy {:targets ["http://127.0.0.1:9000"]}})]
        (is (= {:mode :full-generation}
               (classify-configs proxy-base
                                 (assoc-in proxy-base [:dispatch :api :proxy :request-headers] nil))))))
    (testing "changing entrypoint :trusted-proxies escalates to :full-generation"
      (is (= {:mode :full-generation}
             (classify-configs base
                               (assoc-in base [:entrypoints :http :trusted-proxies]
                                         ["127.0.0.1/32"])))))))
