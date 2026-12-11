(ns ol.busker.proxy-config-test
  (:require
   [clojure.test :refer [are deftest is testing]]
   [ol.busker.config :as cfg]
   [ol.busker.proxy-config :as proxy-config]))

(def ^:private base
  {:entrypoints {:http {:bind ":8080" :tls false}}})

(defn- load-config
  [config]
  (cfg/load! (merge base config)))

(defn- error-ids
  [config]
  (try
    (load-config config)
    #{}
    (catch clojure.lang.ExceptionInfo e
      (set (map :error (:errors (ex-data e)))))))

(defn- route-error-ids
  [route-proxy]
  (error-ids {:dispatch {:api {:proxy route-proxy}}}))

(def ^:private target
  "http://127.0.0.1:9000")

(deftest compile-test
  (testing "a route merges its options over the top-level defaults"
    (let [config (load-config {:proxy {:io-timeout-ms 1000
                                       :tls {:ca-file "src/test/fixtures/certs/localhost/chain.pem"}}
                               :dispatch {:api {:proxy {:targets [target {:url "https://[::1]:9001/v1" :weight 3}]
                                                        :balancer :least-conn
                                                        :connect-timeout-ms 250
                                                        :tunnel? true
                                                        :request-headers {:set {"X-Proxy" "busker"}
                                                                          :unset ["User-Agent"]}}}
                                          :app {:match {:path "/app"} :handler identity}}})]
      (is (= {:timeouts {:connect-timeout-ms 250
                         :first-byte-timeout-ms 30000
                         :io-timeout-ms 1000
                         :keepalive-timeout-ms 2000
                         :max-buffer-size 1048576}
              :tls {:verify? true :ca-file "src/test/fixtures/certs/localhost/chain.pem"}
              :targets [{:url target :weight 1} {:url "https://[::1]:9001/v1" :weight 3}]
              :balancer :least-conn
              :host-header :preserve
              :tunnel? true
              :headers [[:unset "user-agent" nil] [:set "x-proxy" "busker"]]}
             (first (cfg/route-proxies config))))
      (is (nil? (second (cfg/route-proxies config))) ":app has a :handler")
      (is (nil? (first (cfg/route-handlers config))) ":api has no Ring handler")))

  (testing "a configuration without :proxy uses the defaults"
    (is (= {:timeouts {:connect-timeout-ms 5000
                       :first-byte-timeout-ms 30000
                       :io-timeout-ms 30000
                       :keepalive-timeout-ms 2000
                       :max-buffer-size 1048576}
            :tls {:verify? true}}
           (cfg/proxy-defaults (load-config {:dispatch {:app {:handler identity}}})))))

  (testing "each distinct trust policy gets one client SSL_CTX"
    (let [config (load-config {:dispatch {:a {:match {:path "/a"} :proxy {:targets target}}
                                          :b {:match {:path "/b"} :proxy {:targets target :tls {:verify? false}}}
                                          :c {:match {:path "/c"} :proxy {:targets target :tls {:verify? true}}}}})]
      (is (= #{{:verify? true} {:verify? false}}
             (proxy-config/tls-policies (cfg/proxy-defaults config) (cfg/route-proxies config)))))))

(deftest targets-test
  (testing "accepts http, https, Unix socket targets, and an empty target vector"
    (are [targets] (= #{} (route-error-ids {:targets targets}))
      []
      target
      [target "https://example.com"]
      ["http://[unix:/run/app.sock]/"]
      [{:url target :weight 256} {:url target}]))

  (testing "rejects targets that H2O cannot use"
    (are [targets error] (= #{error} (route-error-ids {:targets targets}))
      '(target) ::proxy-config/targets-invalid
      ["ftp://example.com"] ::proxy-config/target-invalid
      ["masque://example.com/"] ::proxy-config/target-invalid
      ["example.com:80"] ::proxy-config/target-invalid
      ["http://127.0.0.1:8080/api?a=1"] ::proxy-config/target-invalid
      ["http://127.0.0.1:8080/api#frag"] ::proxy-config/target-invalid
      ["http://127.0.0.1:8080/a b"] ::proxy-config/target-invalid
      ["http://127.0.0.1:8080/a\tb"] ::proxy-config/target-invalid
      ["http://127.0.0.1:8080/api\u0000/private"] ::proxy-config/target-invalid
      [(str "http://[unix:/" (apply str (repeat 200 "a")) "]/")] ::proxy-config/target-invalid
      [{:url target :weight 0}] ::proxy-config/target-invalid
      [{:url target :weight 257}] ::proxy-config/target-invalid
      [{:url target :port 1}] ::proxy-config/target-invalid))

  (testing "requires :targets"
    (is (= #{::proxy-config/targets-missing} (route-error-ids {})))))

(deftest options-test
  (testing "rejects invalid balancers, flags and timeouts"
    (are [options error] (= #{error} (route-error-ids (merge {:targets target} options)))
      {:balancer :random} ::proxy-config/balancer-invalid
      {:tunnel? "yes"} ::proxy-config/option-invalid
      {:preserve-host? true} ::proxy-config/option-unsupported
      {:preserve-host? false} ::proxy-config/option-unsupported
      {:host-header nil} ::proxy-config/option-invalid
      {:host-header true} ::proxy-config/option-invalid
      {:host-header :auto} ::proxy-config/option-invalid
      {:host-header ""} ::proxy-config/option-invalid
      {:host-header "api\u0000evil"} ::proxy-config/option-invalid
      {:host-header "api:"} ::proxy-config/option-invalid
      {:host-header "api:0"} ::proxy-config/option-invalid
      {:host-header "api:65535"} ::proxy-config/option-invalid
      {:host-header "[not-ipv6]"} ::proxy-config/option-invalid
      {:host-header "bad/path"} ::proxy-config/option-invalid
      {:host-header "bad host"} ::proxy-config/option-invalid
      {:connect-timeout-ms 0} ::proxy-config/option-invalid
      {:first-byte-timeout-ms -1} ::proxy-config/option-invalid
      {:io-timeout-ms 1.5} ::proxy-config/option-invalid
      {:max-buffer-size 0} ::proxy-config/option-invalid
      {:keepalive-timeout-ms -1} ::proxy-config/option-invalid
      {:retries 3} ::proxy-config/option-unsupported))

  (testing "accepts valid :host-header modes and custom authorities"
    (are [host-header] (= #{} (route-error-ids {:targets target :host-header host-header}))
      :preserve
      :target
      "tenant-42.upstream.net"
      "tenant-42.upstream.net:8443"
      "[::1]"
      "[::1]:8443"))

  (testing "accepts a zero keepalive timeout, which turns off upstream connection reuse"
    (is (= #{} (route-error-ids {:targets target :keepalive-timeout-ms 0}))))

  (testing "rejects :max-connections, because H2O does not limit socket pool connections"
    (is (= #{::proxy-config/max-connections-unsupported}
           (route-error-ids {:targets target :max-connections 10})))
    (is (= #{::proxy-config/max-connections-unsupported}
           (error-ids {:proxy {:max-connections 10} :dispatch {:app {:handler identity}}}))))

  (testing "validates the top-level defaults"
    (are [proxy error] (contains? (error-ids {:proxy proxy :dispatch {:app {:handler identity}}}) error)
      {:io-timeout-ms 0} ::proxy-config/option-invalid
      {:targets target} ::proxy-config/option-unsupported
      [:io-timeout-ms 1] ::proxy-config/defaults-invalid)))

(deftest tls-test
  (are [tls error] (= #{error} (route-error-ids {:targets target :tls tls}))
    "invalid" ::proxy-config/tls-invalid
    123 ::proxy-config/tls-invalid
    {:verify? "no"} ::proxy-config/tls-invalid
    {:ca-bundle "x"} ::proxy-config/tls-invalid
    {:ca-file "/nonexistent/ca.pem"} ::proxy-config/tls-ca-file-invalid
    {:ca-file "src/test/fixtures/certs/localhost/chain.pem" :verify? false} ::proxy-config/tls-ca-file-invalid)

  (testing "a route with :verify? false clears an inherited top-level :ca-file"
    (let [config (load-config {:proxy {:tls {:ca-file "src/test/fixtures/certs/localhost/chain.pem"}}
                               :dispatch {:api {:proxy {:targets target :tls {:verify? false}}}}})]
      (is (= {:verify? false} (:tls (first (cfg/route-proxies config)))))))

  (testing "rejects a route :ca-file when inherited top-level :verify? is false"
    (is (= #{::proxy-config/tls-ca-file-invalid}
           (error-ids {:proxy {:tls {:verify? false}}
                       :dispatch {:api {:proxy {:targets target
                                                :tls {:ca-file "src/test/fixtures/certs/localhost/chain.pem"}}}}})))
    (is (= #{}
           (error-ids {:proxy {:tls {:verify? false}}
                       :dispatch {:api {:proxy {:targets target
                                                :tls {:verify? true
                                                      :ca-file "src/test/fixtures/certs/localhost/chain.pem"}}}}})))))

(deftest request-headers-test
  (testing "accepts each command"
    (is (= #{} (route-error-ids {:targets target
                                 :request-headers {:set {"x-a" "1"} :add {"x-b" "2"}
                                                   :merge {"x-c" "3"} :unset ["x-d"]}}))))

  (testing "rejects malformed commands, names and values"
    (are [request-headers] (= #{::proxy-config/request-headers-invalid}
                              (route-error-ids {:targets target :request-headers request-headers}))
      {:append {"x-a" "1"}}
      {:set {"x a" "1"}}
      {:set {"x-a" "1\r\nx-b: 2"}}
      {:set {"x-a" 1}}
      {:unset "x-a"}
      ["x-a"]))

  (testing "rejects names that change framing, protocol headers or the upstream host"
    (are [request-headers] (= #{::proxy-config/request-header-prohibited}
                              (route-error-ids {:targets target :request-headers request-headers}))
      {:set {"Content-Length" "1"}}
      {:unset ["transfer-encoding"]}
      {:add {"connection" "close"}}
      {:merge {"host" "x"}}
      {:set {"date" "x"}}
      {:set {"server" "x"}})))
