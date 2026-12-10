(ns ol.busker.differential-reload-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.config :as config]
   [ol.busker.generation :as generation]
   [ol.busker.native :as native]
   [ol.busker.request :as request]
   [ol.busker.test-utils :as util])
  (:import
   [java.net URI]
   [java.net.http HttpClient HttpClient$Version HttpRequest HttpResponse$BodyHandlers]
   [java.time Duration]))

(set! *warn-on-reflection* true)

(defn- await-count
  [events_ n]
  (let [deadline (+ (System/currentTimeMillis) 5000)]
    (loop []
      (let [events @events_]
        (if (or (>= (count events) n)
                (>= (System/currentTimeMillis) deadline))
          events
          (do
            (Thread/sleep 10)
            (recur)))))))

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
                (.timeout (Duration/ofSeconds 5))
                (.build))
        resp (.send client req (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode resp)
     :version (.version resp)
     :body (.body resp)}))

(defn- base-config
  [port handler on-log]
  {:n-workers 1
   :entrypoints {:http {:bind (str "127.0.0.1:" port)
                        :tls false}}
   :dispatch {:app {:handler handler
                    :on-log on-log}}})

(deftest in-place-reload-preserves-generation-metrics-and-open-http2-connection-test
  (let [port (util/free-port)
        logs-v1_ (atom [])
        logs-v2_ (atom [])
        conn-ids_ (atom [])
        handler-v1 (fn [_] {:status 200 :body "v1"})
        handler-v2 (fn [_] {:status 200 :body "v2"})
        log-v1 (fn [event] (swap! logs-v1_ conj (:route-id event)))
        log-v2 (fn [event] (swap! logs-v2_ conj (:route-id event)))
        cfg-v1 (base-config port handler-v1 log-v1)
        cfg-v2 (base-config port handler-v2 log-v2)
        on-request request/on-request]
    (with-redefs [request/on-request
                  (fn [executor close-dispatch config route-dispatch_ req-ctx-ptr]
                    (swap! conn-ids_ conj (native/request-connection-id req-ctx-ptr))
                    (on-request executor close-dispatch config route-dispatch_ req-ctx-ptr))]
      (let [server (busker/start! cfg-v1)
            client (h2c-client)]
        (try
          (let [initial-gen-id (get-in @(:busker/state server) [:active :generation-id])
                r1 (h2c-get client port "/one")]
            (is (= {:status 200 :version HttpClient$Version/HTTP_2 :body "v1"} r1))
            (is (= [:app] (await-count logs-v1_ 1)))
            (is (= 1 (get-in (busker/route-metrics server) [:app :requests])))

            (testing "swapping handler and on-log runs in place as one revision"
              (is (= :activated (busker/reload! server cfg-v2)))
              (is (= initial-gen-id
                     (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 1 (get-in @(:busker/state server) [:active :revision])))
              (is (empty? (:draining @(:busker/state server)))))

            (testing "next request reuses the already-open HTTP/2 connection with the new handler and on-log"
              (let [r2 (h2c-get client port "/two")]
                (is (= {:status 200 :version HttpClient$Version/HTTP_2 :body "v2"} r2))
                (is (= 2 (count @conn-ids_)))
                (is (= (first @conn-ids_) (second @conn-ids_))
                    "same H2O connection id confirms the open HTTP/2 connection was reused")
                (is (= [:app] (await-count logs-v2_ 1)))
                (is (= [:app] @logs-v1_)
                    "old on-log receives no events after in-place replacement")
                (is (= 2 (get-in (busker/route-metrics server) [:app :requests]))
                    "route-metrics counters continue without resetting")))

            (testing "reloading the same config again is unchanged"
              (is (= :unchanged (busker/reload! server cfg-v2)))
              (is (= 1 (get-in @(:busker/state server) [:active :revision]))))

            (testing "changing :max-connections triggers a full generation replacement"
              (is (= :activated (busker/reload! server (assoc cfg-v2 :max-connections 128))))
              (is (= (inc initial-gen-id)
                     (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 0 (get-in (busker/route-metrics server) [:app :requests]))))

            (testing "force? true still replaces the generation"
              (let [gen-before (get-in @(:busker/state server) [:active :generation-id])]
                (is (= :activated (busker/reload! server (assoc cfg-v2 :max-connections 128) {:force? true})))
                (is (= (inc gen-before)
                       (get-in @(:busker/state server) [:active :generation-id]))))))
          (finally
            (busker/stop! server)))))))

(deftest in-place-apply-mismatch-leaves-live-dispatch-untouched-test
  (let [port (util/free-port)
        logs_ (atom [])
        handler-v1 (fn [_] {:status 200 :body "v1"})
        handler-v2 (fn [_] {:status 200 :body "v2"})
        log-v1 (fn [event] (swap! logs_ conj (:route-id event)))
        cfg-v1 (base-config port handler-v1 log-v1)
        server (busker/start! cfg-v1)]
    (try
      (let [instance (get-in @(:busker/state server) [:active :instance])
            mismatched-compiled (config/load!
                                 (-> cfg-v1
                                     (assoc-in [:dispatch :app :handler] handler-v2)
                                     (update-in [:dispatch :app] dissoc :on-log)))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"on-log route set mismatch"
                              (generation/apply-in-place! instance mismatched-compiled
                                                          {:mode :in-place
                                                           :changes {:handlers #{:app}
                                                                     :on-logs #{:app}}})))
        (let [resp (util/curl :http :h1 port "/" :max-time 5)]
          (is (= 0 (:exit resp)))
          (is (= "v1" (:out resp))))
        (is (= [:app] (await-count logs_ 1))))
      (finally
        (busker/stop! server)))))

(deftest in-place-reload-validation-failure-preserves-active-handler-on-log-and-config-test
  (let [port (util/free-port)
        logs_ (atom [])
        handler (fn [_] {:status 200 :body "original"})
        log-fn (fn [event] (swap! logs_ conj (:route-id event)))
        good-cfg (base-config port handler log-fn)
        server (busker/start! good-cfg)]
    (try
      (let [gen-id (get-in @(:busker/state server) [:active :generation-id])
            snapshot-before (:config (busker/state server))]
        (doseq [bad-cfg [(assoc-in good-cfg [:dispatch :app :handler] 123)
                         (assoc-in good-cfg [:dispatch :app :on-log] 123)]]
          (let [err (try
                      (busker/reload! server bad-cfg)
                      nil
                      (catch clojure.lang.ExceptionInfo e
                        e))]
            (is (some? err) "invalid in-place config must throw")
            (is (= {:reason :reload-failed :stage :validation}
                   (select-keys (ex-data err) [:reason :stage])))))
        (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
        (is (= snapshot-before (:config (busker/state server))))
        (let [resp (util/curl :http :h1 port "/" :max-time 5)]
          (is (= 0 (:exit resp)))
          (is (= "original" (:out resp))))
        (is (= [:app] (await-count logs_ 1))))
      (finally
        (busker/stop! server)))))
