(ns ol.busker.proxy-differential-reload-test
  "End-to-end tests for differential `:proxy` reloads: per-worker
  revisions, in-flight draining, warm socket isolation, path replacement,
  `proxy/forward {:path}`, empty target 503, rollback, and cap-full escalation."
  {:clj-kondo/config '{:lint-as {ol.busker.proxy-fixtures/with-servers clojure.core/let}}}
  (:require
   [babashka.process :as p]
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.config :as config]
   [ol.busker.generation :as generation]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.proxy :as proxy]
   [ol.busker.proxy-fixtures :refer [fetch fetch-edn proxy-server-config raw-port
                                     start-raw-upstream! start-upstream!
                                     upstream-url with-servers write-ascii]]
   [ol.busker.test-utils :as util])
  (:import
   [java.net URI]
   [java.net.http HttpClient HttpClient$Version HttpRequest HttpResponse$BodyHandlers]
   [java.time Duration]
   [java.util.concurrent.atomic AtomicLong]))

(set! *warn-on-reflection* true)

(defn- h2c-client
  ^HttpClient []
  (-> (HttpClient/newBuilder)
      (.version HttpClient$Version/HTTP_2)
      (.connectTimeout (Duration/ofSeconds 5))
      (.build)))

(defn- h2c-get
  [^HttpClient client port path]
  (let [req (-> (HttpRequest/newBuilder
                 (URI/create (str "http://127.0.0.1:" port path)))
                (.GET)
                (.timeout (Duration/ofSeconds 10))
                (.build))
        resp (.send client req (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode resp)
     :version (.version resp)
     :body (.body resp)}))

(defn- start-counting-raw-upstream!
  "Starts a raw HTTP/1.1 keep-alive upstream that counts accepted TCP
  connections in `conn-count_` and requests in `req-count_`."
  [id conn-count_ req-count_]
  (let [seen-sockets_ (atom #{})
        server (start-raw-upstream!
                (fn [_head out socket]
                  (when-not (contains? @seen-sockets_ socket)
                    (swap! seen-sockets_ conj socket)
                    (.incrementAndGet ^AtomicLong conn-count_))
                  (let [n (.incrementAndGet ^AtomicLong req-count_)
                        body (pr-str {:id id :req n})]
                    (write-ascii out (str "HTTP/1.1 200 OK\r\n"
                                          "Content-Type: application/edn\r\n"
                                          "Content-Length: " (count body) "\r\n"
                                          "Connection: keep-alive\r\n\r\n"
                                          body)))))]
    {:server server :port (raw-port server)}))

(deftest proxy-target-swap-drains-inflight-isolates-idle-and-preserves-untouched-route-test
  (let [a-conns (AtomicLong. 0)
        a-reqs (AtomicLong. 0)
        c-conns (AtomicLong. 0)
        c-reqs (AtomicLong. 0)
        stream-started_ (promise)
        release-stream_ (promise)]
    (with-servers [up-a-idle (start-counting-raw-upstream! :a-idle a-conns a-reqs)
                   up-a-stream (let [srv (start-raw-upstream!
                                          (fn [_head out _socket]
                                            (write-ascii out (str "HTTP/1.1 200 OK\r\n"
                                                                  "Content-Type: text/plain\r\n"
                                                                  "Content-Length: 15\r\n"
                                                                  "Connection: keep-alive\r\n\r\n"
                                                                  "chunk-1:"))
                                            (deliver stream-started_ true)
                                            @release-stream_
                                            (write-ascii out "chunk-2")))]
                                 {:server srv :port (raw-port srv)})
                   up-b (start-upstream! :b)
                   up-c (start-counting-raw-upstream! :c c-conns c-reqs)]
      (let [ports {:http (util/free-port) :https (util/free-port)}
            cfg-v1 (proxy-server-config
                    ports
                    {:n-workers 1
                     :dispatch {:api {:match {:path "/api"}
                                      :proxy {:targets [(upstream-url up-a-idle)]
                                              :keepalive-timeout-ms 10000}}
                                :stream {:match {:path "/stream"}
                                         :proxy {:targets [(upstream-url up-a-stream :path "/api/stream")]
                                                 :keepalive-timeout-ms 10000}}
                                :other {:match {:path "/other"}
                                        :proxy {:targets [(upstream-url up-c)]
                                                :keepalive-timeout-ms 10000}}}})
            cfg-v2 (-> cfg-v1
                       (assoc-in [:dispatch :api :proxy :targets] [(upstream-url up-b)])
                       (assoc-in [:dispatch :stream :proxy :targets] [(upstream-url up-b)]))
            server (busker/start! cfg-v1)
            client (h2c-client)]
        (try
          (util/wait-for-port-open! "127.0.0.1" (:http ports))
          (let [initial-gen-id (get-in @(:busker/state server) [:active :generation-id])]
            (let [r1 (h2c-get client (:http ports) "/api/warm")]
              (is (= 200 (:status r1)))
              (is (= HttpClient$Version/HTTP_2 (:version r1)))
              (is (= :a-idle (:id (edn/read-string (:body r1)))))
              (is (= 1 (.get a-conns)))
              (is (= 1 (.get a-reqs))))
            (let [rc1 (h2c-get client (:http ports) "/other/1")]
              (is (= 200 (:status rc1)))
              (is (= :c (:id (edn/read-string (:body rc1)))))
              (is (= 1 (.get c-conns)))
              (is (= 1 (get-in (busker/route-metrics server) [:other :requests]))))

            (let [in-flight (future (h2c-get client (:http ports) "/stream"))]
              (is (true? (deref stream-started_ 5000 false))
                  "in-flight streaming request must reach upstream A before reload")

              (testing "swapping :api and :stream targets runs in place without a new generation"
                (is (= :activated (busker/reload! server cfg-v2)))
                (is (= initial-gen-id (get-in @(:busker/state server) [:active :generation-id])))
                (is (= 1 (get-in @(:busker/state server) [:active :revision])))
                (is (empty? (:draining @(:busker/state server)))))

              (testing "next stream on the same open HTTP/2 connection goes to B, never reusing A's idle socket"
                (let [r2 (h2c-get client (:http ports) "/api/after")]
                  (is (= 200 (:status r2)))
                  (is (= HttpClient$Version/HTTP_2 (:version r2)))
                  (is (= :b (:id (edn/read-string (:body r2)))))
                  (is (= 1 (.get a-reqs))
                      "removed target A must receive zero new requests from its idle pool")))

              (testing "in-flight streaming response finishes cleanly from A"
                (deliver release-stream_ true)
                (let [sr (deref in-flight 5000 nil)]
                  (is (= 200 (:status sr)))
                  (is (= "chunk-1:chunk-2" (:body sr)))))

              (testing "untouched :other proxy route keeps its warm upstream socket and route-metrics"
                (let [rc2 (h2c-get client (:http ports) "/other/2")]
                  (is (= 200 (:status rc2)))
                  (is (= :c (:id (edn/read-string (:body rc2)))))
                  (is (= 1 (.get c-conns))
                      "untouched proxy route must reuse its warm upstream TCP connection")
                  (is (= 2 (get-in (busker/route-metrics server) [:other :requests]))
                      "untouched proxy route metrics must continue without resetting")))))
          (finally
            (deliver release-stream_ true)
            (busker/stop! server)))))))

(deftest http2-and-http3-single-connection-switches-backend-on-next-stream-test
  (let [reload-fn_ (atom nil)]
    (with-servers [up-a (start-upstream!
                         :a
                         :handler (fn [_]
                                    (when-let [f @reload-fn_]
                                      (f))
                                    {:status 200 :body "from-A"}))
                   up-b (start-upstream!
                         :b
                         :handler (fn [_] {:status 200 :body "from-B"}))]
      (let [ports {:http (util/free-port) :https (util/free-port)}
            cfg-a (proxy-server-config
                   ports
                   {:n-workers 1
                    :dispatch {:api {:match {:path "/api"}
                                     :proxy {:targets [(upstream-url up-a)]}}}})
            cfg-b (assoc-in cfg-a [:dispatch :api :proxy :targets] [(upstream-url up-b)])
            server (busker/start! cfg-a)]
        (try
          (util/wait-for-port-open! "127.0.0.1" (:https ports))
          (let [initial-gen-id (get-in @(:busker/state server) [:active :generation-id])
                https-port (:https ports)
                resolve-arg (str util/tls-sni-host ":" https-port ":127.0.0.1")]
            (doseq [[label proto-flag expected-ver] [["HTTP/2" "--http2" "2"]
                                                     ["HTTP/3" "--http3-only" "3"]]]
              (testing (str label " single connection switches from A to B on next stream")
                (reset! reload-fn_ nil)
                (busker/reload! server cfg-a)
                (reset! reload-fn_ #(busker/reload! server cfg-b))
                (let [url1 (str "https://" util/tls-sni-host ":" https-port "/api/1")
                      url2 (str "https://" util/tls-sni-host ":" https-port "/api/2")
                      res (p/shell {:out :string :err :string :continue true}
                                   "curl" proto-flag "-k" "-sS" "--max-time" "10"
                                   "--resolve" resolve-arg
                                   "-w" "|ver=%{http_version}|conn=%{num_connects}"
                                   url1 url2)]
                  (is (= 0 (:exit res)) (:err res))
                  (is (= (str "from-A|ver=" expected-ver "|conn=1"
                              "from-B|ver=" expected-ver "|conn=0")
                         (:out res))
                      (str label " second request must reuse the same connection and reach target B"))
                  (is (= initial-gen-id
                         (get-in @(:busker/state server) [:active :generation-id])))))))
          (finally
            (busker/stop! server)))))))

(deftest target-path-replacement-across-revision-swap-test
  (with-servers [up (start-upstream! :up)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 2
                   :dispatch {:api {:match {:path "/api"}
                                    :proxy {:targets (upstream-url up :path "/v1")}}}})
          cfg-v2 (assoc-in cfg-v1 [:dispatch :api :proxy :targets]
                           (upstream-url up :path "/v2"))
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
          (is (= "/v1/items" (:uri (fetch-edn [:http :h1] ports "/api/items"))))
          (is (= :activated (busker/reload! server cfg-v2)))
          (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
          (is (= "/v2/items" (:uri (fetch-edn [:http :h1] ports "/api/items")))))
        (finally
          (busker/stop! server))))))

(deftest proxy-forward-path-with-max-reprocesses-2-across-revision-swap-test
  (with-servers [up-a (start-upstream! :a)
                 up-b (start-upstream! :b)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 2
                   :max-reprocesses 2
                   :dispatch {:entry {:match {:path "/entry"}
                                      :handler (fn [_]
                                                 (proxy/forward {:path "/backend/items"
                                                                 :host "app.example"}))}
                              :backend {:match {:path "/backend"}
                                        :internal? true
                                        :proxy {:targets (upstream-url up-a)}}}})
          cfg-v2 (assoc-in cfg-v1 [:dispatch :backend :proxy :targets] (upstream-url up-b))
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
          (let [r1 (fetch-edn [:http :h1] ports "/entry")]
            (is (= :a (:id r1)))
            (is (= "/items" (:uri r1))))
          (is (= :activated (busker/reload! server cfg-v2)))
          (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
          (let [r2 (fetch-edn [:http :h1] ports "/entry")]
            (is (= :b (:id r2)))
            (is (= "/items" (:uri r2)))))
        (finally
          (busker/stop! server))))))

(deftest empty-targets-503-uploads-internal-and-recovery-test
  (with-servers [up (start-upstream! :up)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-live (proxy-server-config
                    ports
                    {:n-workers 2
                     :proxy-status-identity "busker-test"
                     :dispatch {:pub {:match {:path "/pub"}
                                      :proxy {:targets [(upstream-url up)]}}
                                :entry {:match {:path "/entry"}
                                        :handler (fn [_]
                                                   (proxy/forward {:path "/priv/work"
                                                                   :host "app.example"}))}
                                :priv {:match {:path "/priv"}
                                       :internal? true
                                       :proxy {:targets [(upstream-url up)]}}}})
          cfg-empty (-> cfg-live
                        (assoc-in [:dispatch :pub :proxy :targets] [])
                        (assoc-in [:dispatch :priv :proxy :targets] []))
          server (busker/start! cfg-live)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
          (is (= :up (:id (fetch-edn [:http :h1] ports "/pub/ok"))))
          (is (= 404 (:status (fetch [:http :h1] ports "/priv/work"))))
          (is (= :up (:id (fetch-edn [:http :h1] ports "/entry"))))

          (testing "draining to :targets [] happens in place and answers 503 cleanly"
            (is (= :activated (busker/reload! server cfg-empty)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= 503 (:status (fetch [:http :h1] ports "/pub/down"))))
            (testing "HTTP/1.1 POST upload does not hang on 503"
              (let [upload (fetch [:http :h1] ports "/pub/upload"
                                  :args ["-X" "POST" "--data-binary" (apply str (repeat 8192 "x"))]
                                  :max-time 5)]
                (is (= 503 (:status upload)))))
            (testing "internal? true still returns 404 externally and 503 via internal forward"
              (is (= 404 (:status (fetch [:http :h1] ports "/priv/work"))))
              (is (= 503 (:status (fetch [:http :h1] ports "/entry"))))))

          (testing "restoring targets recovers cleanly in place"
            (is (= :activated (busker/reload! server cfg-live)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= :up (:id (fetch-edn [:http :h1] ports "/pub/back"))))
            (is (= :up (:id (fetch-edn [:http :h1] ports "/entry"))))))
        (finally
          (busker/stop! server))))))

(deftest failed-prepare-rollback-and-cap-full-escalation-test
  (with-servers [up-a (start-upstream! :a)
                 up-b (start-upstream! :b)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          handler-v1 (fn [_] {:status 200 :body "handler-v1"})
          handler-v2 (fn [_] {:status 200 :body "handler-v2"})
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 2
                   :dispatch {:app {:match {:path "/app"}
                                    :handler handler-v1}
                              :api {:match {:path "/api"}
                                    :proxy {:targets [(upstream-url up-a)]}}}})
          cfg-v2 (-> cfg-v1
                     (assoc-in [:dispatch :app :handler] handler-v2)
                     (assoc-in [:dispatch :api :proxy :targets] [(upstream-url up-b)]))
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])
              real-prepare native-proxy/worker-prepare!
              calls (AtomicLong. 0)]
          (testing "prepare failure on second worker rolls back first worker and leaves live :proxy and :handler untouched"
            (with-redefs [native-proxy/worker-prepare!
                          (fn [ctx-ptr handler-ptr desc-ptr]
                            (if (= 1 (.incrementAndGet calls))
                              (real-prepare ctx-ptr handler-ptr desc-ptr)
                              :error))]
              (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                    (busker/reload! server cfg-v2))))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= "handler-v1" (:body (fetch [:http :h1] ports "/app"))))
            (is (= :a (:id (fetch-edn [:http :h1] ports "/api")))))

          (testing "cap-full mixed with error on another worker fails without escalating"
            (let [mixed-calls (AtomicLong. 0)]
              (with-redefs [native-proxy/worker-prepare!
                            (fn [_ _ _]
                              (if (= 1 (.incrementAndGet mixed-calls))
                                :cap-full
                                :error))]
                (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                      (busker/reload! server cfg-v2))))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))))

          (testing "cap-full on prepare escalates cleanly to full generation replacement"
            (with-redefs [native-proxy/worker-prepare!
                          (fn [_ _ _] :cap-full)]
              (is (= :activated (busker/reload! server cfg-v2))))
            (is (= (inc gen-id) (get-in @(:busker/state server) [:active :generation-id])))
            (is (= "handler-v2" (:body (fetch [:http :h1] ports "/app"))))
            (is (= :b (:id (fetch-edn [:http :h1] ports "/api"))))))
        (finally
          (busker/stop! server))))))

(deftest proxy-reload-during-live-ring-request-and-long-keepalive-stop-test
  (let [a-conns (AtomicLong. 0)
        a-reqs (AtomicLong. 0)
        ring-entered_ (promise)
        release-ring_ (promise)]
    (with-servers [up-a (start-counting-raw-upstream! :a a-conns a-reqs)
                   up-b (start-upstream! :b)]
      (let [ports {:http (util/free-port) :https (util/free-port)}
            cfg-v1 (proxy-server-config
                    ports
                    {:n-workers 1
                     :dispatch {:slow {:match {:path "/slow"}
                                       :handler (fn [_]
                                                  (deliver ring-entered_ true)
                                                  @release-ring_
                                                  {:status 200 :body "ring-ok"})}
                                :api {:match {:path "/api"}
                                      :proxy {:targets [(upstream-url up-a)]
                                              :keepalive-timeout-ms 60000}}}})
            cfg-v2 (assoc-in cfg-v1 [:dispatch :api :proxy :targets] [(upstream-url up-b)])
            server (busker/start! cfg-v1)]
        (try
          (util/wait-for-port-open! "127.0.0.1" (:http ports))
          (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
            (is (= :a (:id (edn/read-string (:body (fetch [:http :h1] ports "/api/warm"))))))
            (is (= 1 (.get a-conns)))
            (is (= 1 (.get a-reqs)))
            (let [live-ring (future (fetch [:http :h1] ports "/slow"))]
              (is (true? (deref ring-entered_ 5000 false)))
              (is (= :activated (busker/reload! server cfg-v2)))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= :b (:id (fetch-edn [:http :h1] ports "/api/after"))))
              (is (= 1 (.get a-reqs)))
              (deliver release-ring_ true)
              (is (= "ring-ok" (:body (deref live-ring 5000 nil))))))
          (finally
            (deliver release-ring_ true)
            (busker/stop! server)))))))

(deftest multi-binding-prepare-exception-rolls-back-prefix-and-retries-test
  (with-servers [up-a (start-upstream! :a)
                 up-b (start-upstream! :b)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 1
                   :dispatch {:plain-only {:entrypoints #{:http}
                                           :match {:path "/plain-only"}
                                           :handler (fn [_] {:status 200 :body "plain"})}
                              :api {:match {:path "/api"}
                                    :proxy {:targets [(upstream-url up-a)]}}}})
          cfg-v2 (assoc-in cfg-v1 [:dispatch :api :proxy :targets] [(upstream-url up-b)])
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (util/wait-for-port-open! "127.0.0.1" (:https ports))
        (let [active (:active @(:busker/state server))
              gen-id (:generation-id active)
              real-prepare native-proxy/worker-prepare!
              calls (AtomicLong. 0)]
          (is (= 2 (count (get (::generation/proxy-handlers (:instance active)) :api)))
              "distinct :http and :https hostconfs must register two physical proxy handlers for :api")
          (is (= :a (:id (fetch-edn [:http :h1] ports "/api/1"))))
          (is (= :a (:id (fetch-edn [:https :h1] ports "/api/1"))))
          (testing "throwing on second binding discards first binding cleanly"
            (with-redefs [native-proxy/worker-prepare!
                          (fn [ctx-ptr handler-ptr desc-ptr]
                            (if (= 1 (.incrementAndGet calls))
                              (real-prepare ctx-ptr handler-ptr desc-ptr)
                              (throw (ex-info "boom on second binding" {}))))]
              (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                    (busker/reload! server cfg-v2))))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= :a (:id (fetch-edn [:http :h1] ports "/api/2"))))
            (is (= :a (:id (fetch-edn [:https :h1] ports "/api/2")))))
          (testing "subsequent retry succeeds in place across both host bindings"
            (is (= :activated (busker/reload! server cfg-v2)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= :b (:id (fetch-edn [:http :h1] ports "/api/3"))))
            (is (= :b (:id (fetch-edn [:https :h1] ports "/api/3"))))))
        (finally
          (busker/stop! server))))))

(deftest publish-exception-marks-worker-failed-and-next-reload-replaces-generation-test
  (with-servers [up-a (start-upstream! :a)
                 up-b (start-upstream! :b)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 2
                   :dispatch {:api {:match {:path "/api"}
                                    :proxy {:targets [(upstream-url up-a)]}}}})
          cfg-v2 (assoc-in cfg-v1 [:dispatch :api :proxy :targets] [(upstream-url up-b)])
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])
              real-publish native-proxy/worker-publish!
              calls (AtomicLong. 0)]
          (with-redefs [native-proxy/worker-publish!
                        (fn [ctx-ptr handler-ptr]
                          (if (= 1 (.incrementAndGet calls))
                            (throw (ex-info "boom during publish" {}))
                            (real-publish ctx-ptr handler-ptr)))]
            (is (= :activated (busker/reload! server cfg-v2))))
          (is (true? (generation/failed-worker? (get-in @(:busker/state server) [:active :instance]))))
          (is (= :activated (busker/reload! server cfg-v1)))
          (is (= (inc gen-id) (get-in @(:busker/state server) [:active :generation-id])))
          (is (= :a (:id (fetch-edn [:http :h1] ports "/api/recovered")))))
        (finally
          (busker/stop! server))))))

(deftest proxy-status-identity-structured-field-and-validation-test
  (let [ports {:http (util/free-port) :https (util/free-port)}
        base (proxy-server-config
              ports
              {:n-workers 1
               :proxy-status-identity "edge west"
               :dispatch {:pub {:match {:path "/pub"}
                                :proxy {:targets []}}}})]
    (testing "non-printable bytes in :proxy-status-identity are rejected at config validation"
      (is (thrown? clojure.lang.ExceptionInfo
                   (config/load! (assoc base :proxy-status-identity "edge\r\nwest"))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (config/load! (assoc base :proxy-status-identity "edge\u007f")))))
    (testing "printable string with spaces is quoted as an sf-string in Proxy-Status"
      (let [server (busker/start! base)
            client (h2c-client)]
        (try
          (util/wait-for-port-open! "127.0.0.1" (:http ports))
          (let [req (-> (HttpRequest/newBuilder
                         (URI/create (str "http://127.0.0.1:" (:http ports) "/pub/down")))
                        (.GET)
                        (.timeout (Duration/ofSeconds 10))
                        (.build))
                resp (.send client req (HttpResponse$BodyHandlers/ofString))]
            (is (= 503 (.statusCode resp)))
            (is (= "\"edge west\"; error=destination_unavailable"
                   (.orElse (.firstValue (.headers resp) "proxy-status") nil))))
          (finally
            (busker/stop! server)))))))

(deftest coordinator-interrupt-waits-before-freeing-descs-and-completes-commit-test
  (with-servers [up-a (start-upstream! :a)
                 up-b (start-upstream! :b)]
    (let [ports {:http (util/free-port) :https (util/free-port)}
          cfg-v1 (proxy-server-config
                  ports
                  {:n-workers 1
                   :dispatch {:api {:match {:path "/api"}
                                    :proxy {:targets [(upstream-url up-a)]}}}})
          cfg-v2 (assoc-in cfg-v1 [:dispatch :api :proxy :targets] [(upstream-url up-b)])
          server (busker/start! cfg-v1)]
      (try
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (let [gen-id (get-in @(:busker/state server) [:active :generation-id])
              initial-rev (get-in @(:busker/state server) [:active :revision])
              real-create native-proxy/create-desc
              real-release native-proxy/release-desc!
              real-prepare native-proxy/worker-prepare!
              real-publish native-proxy/worker-publish!]
          (testing "interrupt while waiting on prepare waits for worker and rolls back before freeing descriptors"
            (let [lifecycle-thread_ (promise)
                  events_ (atom [])]
              (with-redefs [native-proxy/create-desc
                            (fn [route ssl-ctx]
                              (deliver lifecycle-thread_ (Thread/currentThread))
                              (real-create route ssl-ctx))
                            native-proxy/worker-prepare!
                            (fn [ctx-ptr handler-ptr desc-ptr]
                              (.interrupt ^Thread @lifecycle-thread_)
                              (Thread/sleep 30)
                              (let [st (real-prepare ctx-ptr handler-ptr desc-ptr)]
                                (swap! events_ conj :prepare-done)
                                st))
                            native-proxy/release-desc!
                            (fn [desc-ptr]
                              (swap! events_ conj :desc-released)
                              (real-release desc-ptr))]
                (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                      (busker/reload! server cfg-v2))))
              (is (= [:prepare-done :desc-released] @events_))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= initial-rev (get-in @(:busker/state server) [:active :revision])))
              (is (= :a (:id (fetch-edn [:http :h1] ports "/api/still-a"))))))

          (testing "interrupt arriving after prepares complete and before first publish rolls back without committing"
            (let [deref-var (ns-resolve 'ol.busker.generation 'deref-uninterruptibly)
                  real-deref (var-get deref-var)
                  triggered?_ (atom false)]
              (with-redefs-fn
                {deref-var
                 (fn [p interrupted?_]
                   (let [outcome (real-deref p interrupted?_)]
                     (when (and (= :ok (:status outcome))
                                (compare-and-set! triggered?_ false true))
                       (.interrupt (Thread/currentThread)))
                     outcome))}
                #(is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                       (busker/reload! server cfg-v2))))
              (is (true? @triggered?_))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= initial-rev (get-in @(:busker/state server) [:active :revision])))
              (is (= :a (:id (fetch-edn [:http :h1] ports "/api/still-a-after-pre-commit-interrupt"))))))

          (testing "interrupt after commit still completes publish acks and snapshot publication"
            (let [lifecycle-thread_ (promise)]
              (with-redefs [native-proxy/create-desc
                            (fn [route ssl-ctx]
                              (deliver lifecycle-thread_ (Thread/currentThread))
                              (real-create route ssl-ctx))
                            native-proxy/worker-publish!
                            (fn [ctx-ptr handler-ptr]
                              (.interrupt ^Thread @lifecycle-thread_)
                              (Thread/sleep 30)
                              (real-publish ctx-ptr handler-ptr))]
                (is (= :activated (busker/reload! server cfg-v2))))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 1 (get-in @(:busker/state server) [:active :revision])))
              (is (= :b (:id (fetch-edn [:http :h1] ports "/api/now-b")))))))
        (finally
          (busker/stop! server))))))
