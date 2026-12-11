(ns ol.busker.config-test
  (:require
   [clojure.test :refer [are deftest is testing]]
   [ol.busker.config :as cfg]
   [ol.busker.routes :as routes]
   [ol.busker.specs :as specs]
   [ol.busker.test-utils :as util]
   [ol.clave.storage :as storage]))

(def ^:private ok-handler
  (constantly {:status 200}))

(defn- load-errors
  [config]
  (try
    (cfg/load! config)
    nil
    (catch clojure.lang.ExceptionInfo e
      (:errors (ex-data e)))))

(deftest bind-address-valid-test
  (testing "accepts supported bind address forms"
    (are [addr] (cfg/bind-address? addr)
      ":8080"
      "0.0.0.0:443"
      "example.com:80"
      "[::]:443"
      "[2001:db8::1]:8443"
      "unix:/tmp/busker.sock"
      "unix:@busker")))

(deftest bind-address-invalid-test
  (testing "rejects unsupported bind address forms"
    (are [addr] (not (cfg/bind-address? addr))
      ""
      "localhost"
      "localhost:"
      ":0"
      ":65536"
      "[::]"
      "[::]:"
      "unix:"
      "unix:/"
      "unix:@")))

(deftest parse-bind-test
  (testing "parses tcp binds"
    (is (= [{:address nil :port 8080}]
           (cfg/parse-bind ":8080")))
    (is (= [{:address "0.0.0.0" :port 443}]
           (cfg/parse-bind "0.0.0.0:443")))
    (is (= [{:address "::" :port 443}]
           (cfg/parse-bind "[::]:443")))
    (is (= [{:address "0.0.0.0" :port 443}
            {:address "::" :port 443}]
           (cfg/parse-bind ["0.0.0.0:443" "[::]:443"]))))
  (testing "parses unix binds"
    (is (= [{:unix "/tmp/busker.sock"}]
           (cfg/parse-bind "unix:/tmp/busker.sock")))
    (is (= [{:unix "@busker"}]
           (cfg/parse-bind "unix:@busker"))))
  (testing "rejects invalid bind values"
    (is (thrown? clojure.lang.ExceptionInfo
                 (cfg/parse-bind 123)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (cfg/parse-bind [])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (cfg/parse-bind ["bad"])))))

(deftest load-new-config-shape-test
  (testing "loads top-level tls, map entrypoints, and map dispatch"
    (let [config (cfg/load!
                  {:tls {:storage {:factory 'ol.clave.storage.file/file-storage
                                   :root "target/config-test-storage"}
                         :certificates {:load [{:type :pem
                                                :cert-file (util/fixture-cert-path)
                                                :key-file (util/fixture-key-path)}]
                                        :manage ["example.com"
                                                 "www.example.com"]}}
                   :entrypoints {:http {:bind ":8080"
                                        :tls false}
                                 :https {:bind ":8443"
                                         :tls {:tls-compatibility-mode
                                               :modern}}}
                   :dispatch {:app {:entrypoints #{:https} :handler ok-handler}}})]
      (is (satisfies? storage/Storage (get-in config [:tls :storage])))
      (is (= ["example.com" "www.example.com"]
             (get-in config [:tls :certificates :manage])))
      (is (= [{:directory-url
               "https://acme-v02.api.letsencrypt.org/directory"}]
             (get-in config [:tls :issuers])))
      (is (= true (get-in config [:entrypoints :http :http1?])))
      (is (= true (get-in config [:entrypoints :https :http2?])))
      (is (= true (get-in config [:entrypoints :https :http3?])))
      (is (= false (get-in config [:entrypoints :http :http3?])))))

  (testing "exposes config defaults used by the loader"
    (is (= (specs/default-n-workers (.availableProcessors (Runtime/getRuntime)))
           (:n-workers specs/default-config)))
    (is (= 0 (:worker-hot-poll-micros specs/default-config)))
    (is (= :per-request (:request-threads specs/default-config)))
    (is (= 1024 (:max-connections specs/default-config)))
    (is (= 4
           (get-in specs/default-config
                   [:tls :session-tickets :max-keys])))
    (is (= 86400
           (get-in specs/default-config
                   [:tls :session-tickets :lifetime-seconds])))
    (is (= [{:directory-url
             "https://acme-v02.api.letsencrypt.org/directory"}]
           (get-in specs/default-config [:tls :issuers])))
    (is (= true
           (:http3? (:default specs/entrypoint))))))

(deftest entrypoint-http3-defaults-test
  (testing "defaults HTTP/3 from effective entrypoint TLS"
    (let [snapshot (cfg/normalized-snapshot
                    {:entrypoints {:clear {:bind ":8080"
                                           :tls false}
                                   :secure {:bind ":8443"}
                                   :secure-http3-disabled {:bind ":9443"
                                                           :http3? false}}
                     :dispatch {:app {:handler ok-handler}}})]
      (is (= {:clear {:tls false
                      :http3? false}
              :secure {:tls {:tls-compatibility-mode :modern}
                       :http3? true}
              :secure-http3-disabled {:tls {:tls-compatibility-mode :modern}
                                      :http3? false}}
             (into {}
                   (map (fn [[entrypoint-id entrypoint]]
                          [entrypoint-id
                           (select-keys entrypoint [:tls :http3?])]))
                   (:entrypoints snapshot)))))))

(deftest session-ticket-config-contract-test
  (testing "accepts the minimal active session ticket config"
    (let [config (cfg/load!
                  {:tls {:session-tickets {:disabled? true
                                           :persistence :memory
                                           :max-keys 7
                                           :lifetime-seconds 42}}
                   :entrypoints {:http {:bind ":8080"
                                        :tls false}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (= true (get-in config [:tls :session-tickets :disabled?])))
      (is (= :memory (get-in config [:tls :session-tickets :persistence])))
      (is (= 7 (get-in config [:tls :session-tickets :max-keys])))
      (is (= 42 (get-in config [:tls :session-tickets :lifetime-seconds])))))

  (testing "rejects storage persistence without top-level tls storage"
    (let [errors (load-errors
                  {:tls {:session-tickets {:persistence :storage}}
                   :entrypoints {:https {:bind ":8443"
                                         :tls {:tls-compatibility-mode :modern}}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/session-ticket-storage-missing (:error %)) errors))))

  (testing "rejects unknown session ticket knobs"
    (let [errors (load-errors
                  {:tls {:session-tickets {:bogus true}}
                   :entrypoints {:http {:bind ":8080"
                                        :tls false}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/session-ticket-config-invalid (:error %)) errors))))

  (testing "malformed session ticket values stay on the normal spec validation path"
    (let [errors (load-errors
                  {:tls {:session-tickets true}
                   :entrypoints {:http {:bind ":8080"
                                        :tls false}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/config-spec-invalid (:error %)) errors)))))

(deftest validate-entrypoint-selection-test
  (testing "rejects dispatch references to unknown entrypoints"
    (let [errors (load-errors
                  {:entrypoints {:http {:bind ":8080" :tls false}}
                   :dispatch {:app {:entrypoints #{:missing} :handler ok-handler}}})]
      (is (some #(= ::routes/route-entrypoint-missing (:error %)) errors))))

  (testing "rejects HTTP/3 on explicit cleartext entrypoints"
    (let [errors (load-errors
                  {:entrypoints {:http {:bind ":8080"
                                        :tls false
                                        :http3? true}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/entrypoint-http3-requires-tls (:error %)) errors))))

  (testing "rejects conflicting bind usage across entrypoints"
    (let [errors (load-errors
                  {:entrypoints {:http {:bind ":8080" :tls false}
                                 :https {:bind ":8080"
                                         :tls {:tls-compatibility-mode
                                               :modern}}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/entrypoint-bind-conflict (:error %)) errors)))))

(deftest validate-entrypoint-bind-conflicts-test
  (are [binds expected-conflict?]
       (= expected-conflict?
          (boolean
           (some #(= ::cfg/entrypoint-bind-conflict (:error %))
                 (load-errors
                  {:entrypoints {:http {:bind binds :tls false}}
                   :dispatch {:app {:handler ok-handler}}}))))
    ["0.0.0.0:8080" "[::]:8080"] false
    ["0.0.0.0:8080" "127.0.0.1:8080"] true
    ["[::]:8080" "[::1]:8080"] true
    ["127.0.0.1:8080" "127.0.0.1:8080"] true
    ["unix:/tmp/busker.sock" "unix:/tmp/busker.sock"] true
    ["unix:/tmp/busker.sock" ":8080"] false
    [":8080" "0.0.0.0:8080"] true
    [":8080" "[::]:8080"] true
    [":8080" "127.0.0.1:8080"] true
    [":8080" "[::1]:8080"] true
    [":8080" "example.invalid:8080"] true
    ["example.invalid:8080" "0.0.0.0:8080"] true
    ["example.invalid:8080" "[::]:8080"] true))

(deftest validate-top-level-tls-test
  (testing "rejects tls listeners when no global certificates are available"
    (let [errors (load-errors
                  {:entrypoints {:https {:bind ":8443"
                                         :tls {:tls-compatibility-mode
                                               :modern}}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/tls-missing-certificates (:error %)) errors))))

  (testing "rejects pem load entries with missing files"
    (let [errors (load-errors
                  {:tls {:certificates {:load [{:type :pem
                                                :cert-file "/nonexistent/cert.pem"
                                                :key-file "/nonexistent/key.pem"}]}}
                   :entrypoints {:https {:bind ":8443"
                                         :tls {:tls-compatibility-mode
                                               :modern}}}
                   :dispatch {:app {:handler ok-handler}}})]
      (is (some #(= ::cfg/tls-cert-file-not-found (:error %)) errors))
      (is (some #(= ::cfg/tls-key-file-not-found (:error %)) errors)))))

(deftest config->listeners-test
  (testing "expands unspecified TCP hosts into IPv4 and IPv6 wildcards"
    (let [listeners (-> {:entrypoints {:http {:bind [":8080" ":8081"]
                                              :tls false}
                                       :https {:bind ":8443"
                                               :tls {:tls-compatibility-mode
                                                     :modern}
                                               :http3? false}}}
                        cfg/apply-config-defaults
                        cfg/config->listeners
                        :listeners)]
      (is (= [{:entrypoint :http
               :host "0.0.0.0"
               :port 8080}
              {:entrypoint :http
               :host "::"
               :port 8080}
              {:entrypoint :http
               :host "0.0.0.0"
               :port 8081}
              {:entrypoint :http
               :host "::"
               :port 8081}
              {:entrypoint :https
               :host "0.0.0.0"
               :port 8443
               :tls {:tls-compatibility-mode :modern
                     :http3? false}}
              {:entrypoint :https
               :host "::"
               :port 8443
               :tls {:tls-compatibility-mode :modern
                     :http3? false}}]
             listeners)))))

(deftest default-n-workers-test
  (testing "uses half the processors, at least 2 and at most 8"
    (are [processors workers] (= workers (specs/default-n-workers processors))
      1 2
      2 2
      3 2
      4 2
      6 3
      8 4
      12 6
      16 8
      32 8
      64 8
      128 8)))

(deftest n-workers-config-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "defaults to the count for the processors available to this JVM"
      (is (= (specs/default-n-workers (.availableProcessors (Runtime/getRuntime)))
             (:n-workers (cfg/load! base))
             (:n-workers (cfg/normalized-snapshot base)))))
    (testing "uses an explicit value as given"
      (is (= 1 (:n-workers (cfg/load! (assoc base :n-workers 1)))))
      (is (= 13 (:n-workers (cfg/load! (assoc base :n-workers 13)))))
      (is (= 13 (:n-workers (cfg/normalized-snapshot (assoc base :n-workers 13))))))))

(deftest worker-hot-poll-micros-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "defaults to zero, which disables the poll"
      (is (= 0 (:worker-hot-poll-micros (cfg/load! base)))))
    (testing "accepts a positive budget"
      (is (= 50 (:worker-hot-poll-micros (cfg/load! (assoc base :worker-hot-poll-micros 50))))))
    (testing "rejects negative and non-integer values"
      (is (some #(= ::cfg/config-spec-invalid (:error %))
                (load-errors (assoc base :worker-hot-poll-micros -1))))
      (is (some #(= ::cfg/config-spec-invalid (:error %))
                (load-errors (assoc base :worker-hot-poll-micros 1.5)))))))

(deftest http1-req-io-timeout-while-generating-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "defaults to false"
      (is (false? (:http1-req-io-timeout-while-generating? (cfg/load! base)))))
    (testing "accepts true"
      (is (true? (:http1-req-io-timeout-while-generating?
                  (cfg/load! (assoc base :http1-req-io-timeout-while-generating? true))))))
    (testing "rejects non-boolean values"
      (is (some #(= ::cfg/config-spec-invalid (:error %))
                (load-errors (assoc base :http1-req-io-timeout-while-generating? 1)))))))

(deftest request-threads-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "defaults to a new virtual thread for every request"
      (is (= :per-request (:request-threads (cfg/load! base)))))
    (testing "accepts both values"
      (is (= :per-request (:request-threads (cfg/load! (assoc base :request-threads :per-request)))))
      (is (= :reuse-within-connection
             (:request-threads (cfg/load! (assoc base :request-threads :reuse-within-connection))))))
    (testing "rejects any other value"
      (doseq [value [:reuse "per-request" nil true]]
        (is (some #(= ::cfg/config-spec-invalid (:error %))
                  (load-errors (assoc base :request-threads value)))
            (pr-str value))))))

(deftest fixed-response-options-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "default to the slot count and body size of the slot layout"
      (is (= {:fixed-response-max-body-size 32768 :fixed-response-slots 256}
             (select-keys (cfg/load! base) [:fixed-response-max-body-size :fixed-response-slots])
             (select-keys (cfg/normalized-snapshot base)
                          [:fixed-response-max-body-size :fixed-response-slots]))))
    (testing "accept values from 1 to the largest each takes"
      (doseq [[k values] {:fixed-response-max-body-size [1 1000 32769 Integer/MAX_VALUE]
                          :fixed-response-slots [1 3 257 65535]}
              value values]
        (is (= value (k (cfg/load! (assoc base k value)))) (pr-str k value))))
    (testing "reject zero, negative, too large and non-integer values"
      (doseq [[k values] {:fixed-response-max-body-size
                          [0 -1 (inc Integer/MAX_VALUE) Long/MAX_VALUE 1.5 "32768" nil
                           (bigint 32768)]
                          :fixed-response-slots
                          [0 -1 65536 (inc Integer/MAX_VALUE) 1.5 "256" nil]}
              value values]
        (is (some #(= ::cfg/config-spec-invalid (:error %))
                  (load-errors (assoc base k value)))
            (pr-str k value))))))

(deftest trusted-proxies-test
  (let [base {:entrypoints {:http {:bind ":8080" :tls false}}
              :dispatch {:app {:handler ok-handler}}}]
    (testing "defaults to an empty vector on each entrypoint"
      (let [loaded (cfg/load! base)]
        (is (= [] (get-in loaded [:entrypoints :http :trusted-proxies])))
        (is (= {:http {:ipv4 [] :ipv6 [] :unix? false}}
               (cfg/entrypoint-trusted-proxies loaded)))))
    (testing "accepts IPv4, IPv6, CIDR strings, and :unix"
      (let [loaded (cfg/load! (assoc-in base [:entrypoints :http :trusted-proxies]
                                        ["127.0.0.1" "10.0.0.0/8" "0.0.0.0/0"
                                         "::1" "fd00::/8" "2001:db8:abcd:12::/53" "::/0"
                                         :unix]))
            compiled (get (cfg/entrypoint-trusted-proxies loaded) :http)]
        (is (= 3 (count (:ipv4 compiled))))
        (is (= 4 (count (:ipv6 compiled))))
        (is (true? (:unix? compiled)))))
    (testing "rejects IPv4-mapped IPv6 addresses and CIDRs with guidance"
      (doseq [entry ["::ffff:127.0.0.1"
                     "::ffff:10.0.0.0/104"
                     "::ffff:0:0/96"
                     "0:0:0:0:0:ffff:192.0.2.1/128"
                     "::FFFF:192.0.2.1"]]
        (let [errs (load-errors (assoc-in base [:entrypoints :http :trusted-proxies] [entry]))]
          (is (some #(= ::cfg/entrypoint-trusted-proxy-ipv4-mapped-ipv6 (:error %)) errs)
              (pr-str entry)))))
    (testing "rejects non-vector values, invalid CIDRs, zone IDs, whitespace, NUL, and unknown keywords"
      (doseq [bad ["127.0.0.1" #{"127.0.0.1"} nil 42]]
        (is (some #(= ::cfg/entrypoint-trusted-proxies-type (:error %))
                  (load-errors (assoc-in base [:entrypoints :http :trusted-proxies] bad)))
            (pr-str bad)))
      (doseq [entry ["" " " " 127.0.0.1" "127.0.0.1 " "127.0.0.1\u0000"
                     "10.0.0.0/33" "10.0.0.0/-1" "10.0.0.0/+8" "10.0.0.0/08"
                     "10.0.0.0/" "10.0.0.0/abc" "10.0.0.0/8/8" "256.0.0.1"
                     "010.0.0.1" "10.0.0" "example.com"
                     "fe80::1%eth0" "[::1]" "::1/129" "1:2:3:4:5:6:7::8" ":::1"
                     :tcp :all 123 nil]]
        (is (some #(= ::cfg/entrypoint-trusted-proxy-invalid (:error %))
                  (load-errors (assoc-in base [:entrypoints :http :trusted-proxies] [entry])))
            (pr-str entry))))
    (testing "rejects top-level :trusted-proxies and :trusted-proxies nested under :tls"
      (let [errs (load-errors (assoc base :trusted-proxies ["127.0.0.1/32"]))
            tls-errs (load-errors (-> base
                                      (assoc :tls {:certificates {:load [{:cert "a" :key "b"}]}
                                                   :trusted-proxies ["127.0.0.1/32"]})))
            ep-tls-errs (load-errors (-> base
                                         (assoc :tls {:certificates {:load [{:cert "a" :key "b"}]}})
                                         (assoc-in [:entrypoints :http :tls]
                                                   {:trusted-proxies ["127.0.0.1/32"]})))]
        (is (some #(= ::cfg/trusted-proxies-top-level-unsupported (:error %)) errs))
        (is (some #(= ::cfg/tls-trusted-proxies-unsupported (:error %)) tls-errs))
        (is (some #(= ::cfg/entrypoint-tls-trusted-proxies-unsupported (:error %)) ep-tls-errs))))))
