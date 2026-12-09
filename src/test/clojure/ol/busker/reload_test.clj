(ns ol.busker.reload-test
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is]]
   [babashka.ffi :as mem]
   [ol.busker.clave-adapter :as clave-adapter]
   [ol.busker.evloop :as evloop]
   [ol.busker.native :as native]
   [ol.busker.native.socket :as socket]
   [ol.busker.config :as config]
   [ol.busker.generation :as generation]
   [ol.busker.listen :as listen]
   [ol.busker.protocols :as proto]
   [ol.busker.response-queue :as response-queue]
   [ol.busker.runtime :as runtime]
   [ol.busker.test-utils :as util]
   [ol.busker.tickets :as tickets]
   [ol.clave.acme.solver.http :as http-solver]
   [ol.clave.automation :as automation]
   [ol.clave.storage.file :as file-storage]
   [taoensso.trove :as trove])
  (:import
   [java.net BindException ConnectException DatagramSocket InetSocketAddress Socket]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.util.concurrent CountDownLatch ExecutorService LinkedBlockingQueue TimeUnit]
   [java.util.concurrent.atomic AtomicReference]))

(defn- response-config
  [port handler]
  {:entrypoints {:http {:bind (str "127.0.0.1:" port)
                        :tls false}}
   :dispatch {:app {:handler handler}}})

(defn- tls-response-config
  [port handler]
  (util/with-static-tls
    {:entrypoints {:https {:bind (str "127.0.0.1:" port)
                           :http3? true
                           :tls {:tls-compatibility-mode :modern}}}
     :dispatch {:app {:handler handler}}}))

(defn- managed-http-config
  [port handler]
  {:tls {:certificates {:manage ["managed.example"]}
         :issuers [{:directory-url "https://acme.example/directory"}]}
   :entrypoints {:http {:bind (str "127.0.0.1:" port)
                        :tls false}}
   :dispatch {:app {:handler handler}}})

(defn- eventually-curl
  [scheme proto port path & {:keys [max-time]
                             :or {max-time 10}}]
  (loop [attempt 0]
    (let [result (try
                   (util/curl scheme proto port path :max-time max-time)
                   (catch Throwable t
                     t))
          connect-failed?
          (and (map? result)
               (not= 0 (:exit result))
               (re-find #"Failed to connect|Could not connect|Connection refused"
                        (str (:err result))))]
      (if (and (or connect-failed?
                   (instance? Throwable result))
               (< attempt 5))
        (do
          (Thread/sleep 100)
          (recur (inc attempt)))
        (if (instance? Throwable result)
          (throw result)
          result)))))

(defn- udp-transport-resource
  [generation-instance]
  (->> (::generation/listener-claims generation-instance)
       (keep (fn [[claim-key claim]]
               (when (= :udp (:transport claim-key))
                 (listen/resource claim))))
       first))

(defn- active-generation-instance
  [server]
  (:instance (:active @(:busker/state server))))

(defn- active-generation-keys-edn
  [server]
  (some-> server
          active-generation-instance
          ::generation/key-manager
          :service
          :snapshot-atom
          deref
          :keys
          (->> (mapv tickets/key->edn))))

(defn- generation-shared-ticket-service
  [generation-state]
  (some-> generation-state
          :instance
          ::generation/key-manager
          :service))

(defn- shared-ticket-manager-count
  [service]
  (count @(:native-mgrs-atom service)))

(deftest reload-activates-new-generation-and-drains-old-test
  (let [port (util/free-port)
        old-entered (promise)
        old-release (promise)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   (deliver old-entered true)
                                   @old-release
                                   {:status 200
                                    :body "old-generation"})))]
    (try
      (let [old-request (future
                          (eventually-curl :http nil port "/" :max-time 10))]
        (is (deref old-entered 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (response-config port
                                                 (fn [_]
                                                   {:status 200
                                                    :body "new-generation"}))
                                {:force? true})))
        (let [state @(:busker/state server)
              active-executor (::generation/executor (:instance (:active state)))
              draining-executor (::generation/executor
                                 (:instance (first (:draining state))))]
          (is (= {:distinct? true
                  :draining-shutdown? true
                  :active-shutdown? false}
                 {:distinct? (not (identical? active-executor draining-executor))
                  :draining-shutdown? (.isShutdown ^ExecutorService draining-executor)
                  :active-shutdown? (.isShutdown ^ExecutorService active-executor)}))
          (let [new-request (util/curl :http nil port "/" :max-time 5)]
            (is (= 0 (:exit new-request)))
            (is (= "new-generation" (:out new-request)))))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))
          (when result
            (is (= 0 (:exit result)))
            (is (= "old-generation" (:out result))))))
      (finally
        (deliver old-release true)
        (runtime/stop! server)))))

;; The old generation's requests use its fixed slots and limits after a reload
;; that changes them: 1000 bytes fit its slots and 1500 bytes stream, while the
;; new generation puts 1500 bytes in a slot.
(deftest reload-with-new-fixed-response-options-keeps-old-slots-test
  (let [port (util/free-port)
        old-entered (CountDownLatch. 2)
        old-release (promise)
        handler (fn [{:keys [uri]}]
                  (let [[_ phase size] (str/split uri #"/")]
                    (when (= "old" phase)
                      (.countDown old-entered)
                      @old-release)
                    {:status 200 :body (byte-array (parse-long size) (byte 66))}))
        config (fn [body-size slots]
                 (assoc (response-config port handler)
                        :n-workers 1
                        :fixed-response-max-body-size body-size
                        :fixed-response-slots slots))
        worker #(first (::generation/workers %))
        receiver #(.get ^AtomicReference (:response-receiver_ %))
        published_ (atom [])
        writers_ (atom 0)
        publish native/mt-response-publish
        create-writer response-queue/create-response-writer]
    (with-redefs-fn
      {#'native/mt-response-publish
       (fn [receiver claim-handle]
         (let [result (publish receiver claim-handle)]
           (when (= 1 result) (swap! published_ conj receiver))
           result))
       #'response-queue/create-response-writer
       (fn [req] (swap! writers_ inc) (create-writer req))}
      (fn []
        (let [server (runtime/start! (config 1000 3))]
          (try
            (let [old-instance (active-generation-instance server)
                  old-worker (worker old-instance)
                  old-receiver (receiver old-worker)
                  old-requests (mapv #(future (eventually-curl :http nil port (str "/old/" %)))
                                     [1000 1500])]
              (is (.await old-entered 5 TimeUnit/SECONDS))
              (is (= :activated (runtime/reload! server (config 2000 5))))
              (let [new-worker (worker (active-generation-instance server))
                    new-receiver (receiver new-worker)]
                (is (= {:old [1000 3 3] :new [2000 5 5]}
                       {:old [(:fixed-body-limit old-worker) (count (:response-slots old-worker))
                              (native/mt-response-ring-capacity old-receiver)]
                        :new [(:fixed-body-limit new-worker) (count (:response-slots new-worker))
                              (native/mt-response-ring-capacity new-receiver)]}))
                (reset! published_ [])
                (reset! writers_ 0)
                (let [result (util/curl :http nil port "/new/1500" :max-time 5)]
                  (is (= [0 1500] [(:exit result) (count (:out result))])))
                (is (= [[new-receiver] 0] [@published_ @writers_]))
                (reset! published_ [])
                (deliver old-release true)
                (is (= [[0 1000] [0 1500]]
                       (mapv #(let [result (deref % 10000 nil)]
                                [(:exit result) (count (:out result))])
                             old-requests)))
                (is (= [[old-receiver] 1] [@published_ @writers_]))))
            (finally
              (deliver old-release true)
              (runtime/stop! server))))))))

(deftest memory-session-tickets-survive-reload-test
  (let [port (util/free-port)
        config-a (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-a"}))
                          :tls {:session-tickets {:persistence :memory}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        config-b (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-b"}))
                          :tls {:session-tickets {:persistence :memory}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        server (runtime/start! config-a)]
    (try
      (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
        (is (= 0 (:exit ready))))
      (let [keys-a (active-generation-keys-edn server)]
        (is (seq keys-a))
        (is (= :activated
               (runtime/reload! server config-b {:force? true})))
        (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
          (is (= 0 (:exit ready))))
        (is (= keys-a
               (active-generation-keys-edn server))))
      (finally
        (runtime/stop! server)))))

(deftest memory-session-tickets-not-reused-after-disabled-reload-test
  (let [port (util/free-port)
        memory-config (util/with-static-tls
                        (assoc (response-config port
                                                (fn [_]
                                                  {:status 200
                                                   :body "memory"}))
                               :tls {:session-tickets {:persistence :memory}}
                               :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                     :http3? false
                                                     :tls {:tls-compatibility-mode
                                                           :modern}}}))
        disabled-config (util/with-static-tls
                          (assoc (response-config port
                                                  (fn [_]
                                                    {:status 200
                                                     :body "disabled"}))
                                 :tls {:session-tickets {:disabled? true}}
                                 :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                       :http3? false
                                                       :tls {:tls-compatibility-mode
                                                             :modern}}}))
        server (runtime/start! memory-config)]
    (try
      (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
        (is (= 0 (:exit ready))))
      (is (seq (active-generation-keys-edn server)))
      (is (= :activated
             (runtime/reload! server disabled-config {:force? true})))
      (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
        (is (= 0 (:exit ready))))
      (is (nil? (::generation/key-manager (active-generation-instance server))))
      (finally
        (runtime/stop! server)))))

(deftest memory-session-ticket-service-is-shared-during-reload-overlap-test
  (let [port (util/free-port)
        old-entered (promise)
        old-release (promise)
        config-a (util/with-static-tls
                   {:tls {:session-tickets {:persistence :memory}}
                    :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}}
                    :dispatch {:app {:handler (fn [_]
                                                (deliver old-entered true)
                                                (deref old-release 5000 true)
                                                {:status 200
                                                 :body "old"})}}})
        config-b (util/with-static-tls
                   {:tls {:session-tickets {:persistence :memory}}
                    :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}}
                    :dispatch {:app {:handler (fn [_]
                                                {:status 200
                                                 :body "new"})}}})
        server (runtime/start! config-a)]
    (try
      (let [old-request (future
                          (util/curl :https :h1 port "/" :max-time 10))]
        (is (deref old-entered 5000 false))
        (is (= :activated
               (runtime/reload! server config-b {:force? true})))
        (let [state @(:busker/state server)
              active-service (generation-shared-ticket-service (:active state))
              draining-service (generation-shared-ticket-service
                                (first (:draining state)))]
          (is (= 1 (count (:draining state))))
          (is (some? active-service))
          (is (identical? active-service draining-service)))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))))
      (finally
        (runtime/stop! server)))))

(deftest memory-session-ticket-policy-change-replaces-service-but-preserves-keys-test
  (let [port (util/free-port)
        config-a (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-a"}))
                          :tls {:session-tickets {:persistence :memory
                                                  :lifetime-seconds 86400
                                                  :max-keys 4}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        config-b (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-b"}))
                          :tls {:session-tickets {:persistence :memory
                                                  :lifetime-seconds 120
                                                  :max-keys 2}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        server (runtime/start! config-a)]
    (try
      (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
        (is (= 0 (:exit ready))))
      (let [service-a (generation-shared-ticket-service (:active @(:busker/state server)))
            keys-a (active-generation-keys-edn server)]
        (is (some? service-a))
        (is (= 86400000 (:lifetime-ms service-a)))
        (is (= 4 (:max-keys service-a)))
        (is (seq keys-a))
        (is (= :activated
               (runtime/reload! server config-b {:force? true})))
        (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)
              service-b (generation-shared-ticket-service (:active @(:busker/state server)))
              snapshot-b @(:snapshot-atom service-b)]
          (is (= 0 (:exit ready)))
          (is (some? service-b))
          (is (not (identical? service-a service-b)))
          (is (= keys-a
                 (active-generation-keys-edn server)))
          (is (= 120000 (:lifetime-ms service-b)))
          (is (= 2 (:max-keys service-b)))
          (is (= (+ (:last-rotation-ms snapshot-b)
                    (quot 120000 4))
                 (:next-rotation-ms snapshot-b)))))
      (finally
        (runtime/stop! server)))))

(deftest failed-reload-does-not-leak-shared-ticket-native-manager-test
  (let [port (util/free-port)
        config-a (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-a"}))
                          :tls {:session-tickets {:persistence :memory}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        config-b (util/with-static-tls
                   (assoc (response-config port
                                           (fn [_]
                                             {:status 200
                                              :body "generation-b"}))
                          :tls {:session-tickets {:persistence :memory}}
                          :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                                :http3? false
                                                :tls {:tls-compatibility-mode
                                                      :modern}}}))
        server (runtime/start! config-a)]
    (try
      (let [ready (util/wait-for-curl-ready! :https :h1 port "/" :max-time 2)]
        (is (= 0 (:exit ready))))
      (let [service (generation-shared-ticket-service (:active @(:busker/state server)))]
        (is (some? service))
        (is (= 1 (shared-ticket-manager-count service)))
        (with-redefs [evloop/start-worker!
                      (fn [& _]
                        (throw (ex-info "simulated worker init failure" {})))]
          (try
            (runtime/reload! server config-b {:force? true})
            (is false "Reload should fail")
            (catch clojure.lang.ExceptionInfo e
              (is (= :reload-failed (:reason (ex-data e))))
              (is (= "simulated worker init failure"
                     (ex-message (.getCause (.getCause e))))))))
        (is (identical? service
                        (generation-shared-ticket-service
                         (:active @(:busker/state server)))))
        (is (= 1 (shared-ticket-manager-count service)))
        (let [request (util/curl :https :h1 port "/" :max-time 5)]
          (is (= 0 (:exit request)))
          (is (= "generation-a" (:out request)))))
      (finally
        (runtime/stop! server)))))

(deftest memory-service-is-not-reused-after-mode-change-during-overlap-test
  (let [port (util/free-port)
        old-entered (promise)
        old-release (promise)
        config-a (util/with-static-tls
                   {:tls {:session-tickets {:persistence :memory}}
                    :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}}
                    :dispatch {:app {:handler (fn [_]
                                                (deliver old-entered true)
                                                (deref old-release 5000 true)
                                                {:status 200
                                                 :body "memory-a"})}}})
        config-b (util/with-static-tls
                   {:tls {:session-tickets {:disabled? true}}
                    :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}}
                    :dispatch {:app {:handler (fn [_]
                                                {:status 200
                                                 :body "disabled"})}}})
        config-c (util/with-static-tls
                   {:tls {:session-tickets {:persistence :memory}}
                    :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}}
                    :dispatch {:app {:handler (fn [_]
                                                {:status 200
                                                 :body "memory-c"})}}})
        server (runtime/start! config-a)]
    (try
      (let [old-request (future
                          (util/curl :https :h1 port "/" :max-time 10))]
        (is (deref old-entered 5000 false))
        (let [original-service (generation-shared-ticket-service
                                (:active @(:busker/state server)))]
          (is (some? original-service))
          (is (= :activated
                 (runtime/reload! server config-b {:force? true})))
          (is (= :activated
                 (runtime/reload! server config-c {:force? true})))
          (let [state @(:busker/state server)
                active-service (generation-shared-ticket-service (:active state))]
            (is (some? active-service))
            (is (not (identical? original-service active-service)))))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))
          (when result
            (is (= 0 (:exit result)))
            (is (= "memory-a" (:out result))))))
      (finally
        (runtime/stop! server)))))

(deftest http3-reload-activates-new-generation-and-drains-old-connections-test
  (let [port (util/free-port)
        old-first-chunk (promise)
        old-release (promise)
        old-body "old-generation-stream-complete"
        server (runtime/start!
                (assoc
                 (tls-response-config port
                                      (fn [{emitter :ol.busker.request/emitter}]
                                        (future
                                          (proto/emit! emitter
                                                       {:status 200
                                                        :headers {"content-type" "text/plain"}})
                                          (proto/emit! emitter "old-generation-" {:flush? true})
                                          (deliver old-first-chunk true)
                                          (deref old-release 5000 true)
                                          (proto/emit! emitter "stream-complete" {:end? true}))
                                        {:body emitter}))
                 :n-workers 2))]
    (try
      (let [old-request (future
                          (util/curl :https :h3 port "/" :max-time 10))]
        (is (deref old-first-chunk 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (assoc
                                 (tls-response-config port
                                                      (fn [_]
                                                        {:status 200
                                                         :body "new-generation"}))
                                 :n-workers 2)
                                {:force? true})))
        (let [new-requests (mapv (fn [_]
                                   (util/curl :https :h3 port "/" :max-time 5))
                                 (range 20))]
          (doseq [[idx new-request] (map-indexed vector new-requests)]
            (is (= 0 (:exit new-request))
                (str "HTTP/3 request after reload should succeed for request "
                     idx ". stderr: " (:err new-request)))
            (is (= "new-generation" (:out new-request)))))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))
          (when result
            (is (= 0 (:exit result))
                (str "Draining HTTP/3 request should succeed. stderr: " (:err result)))
            (is (= old-body (:out result))))))
      (finally
        (runtime/stop! server)))))

(deftest http3-reload-with-worker-topology-change-reuses-transport-and-routes-to-active-generation-test
  (let [port (util/free-port)
        old-first-chunk (promise)
        old-release (promise)
        old-body "old-generation-stream-complete"
        server (runtime/start!
                (assoc
                 (tls-response-config port
                                      (fn [{emitter :ol.busker.request/emitter}]
                                        (future
                                          (proto/emit! emitter
                                                       {:status 200
                                                        :headers {"content-type" "text/plain"}})
                                          (proto/emit! emitter "old-generation-" {:flush? true})
                                          (deliver old-first-chunk true)
                                          (deref old-release 5000 true)
                                          (proto/emit! emitter "stream-complete" {:end? true}))
                                        {:body emitter}))
                 :n-workers 2))]
    (try
      (let [old-request (future
                          (util/curl :https :h3 port "/" :max-time 10))]
        (is (deref old-first-chunk 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (assoc
                                 (tls-response-config port
                                                      (fn [_]
                                                        {:status 200
                                                         :body "new-generation"}))
                                 :n-workers 1)
                                {:force? true})))
        (let [state @(:busker/state server)
              active-transport (udp-transport-resource (:instance (:active state)))
              draining-transport
              (udp-transport-resource (:instance (first (:draining state))))]
          (is (some? active-transport))
          (is (some? draining-transport))
          (is (identical? active-transport draining-transport))
          (is (= 1 (count (:draining state)))))
        (let [new-requests (mapv (fn [_]
                                   (util/curl :https :h3 port "/" :max-time 5))
                                 (range 20))]
          (doseq [[idx new-request] (map-indexed vector new-requests)]
            (is (= 0 (:exit new-request))
                (str "HTTP/3 request after topology-changing reload should succeed for request "
                     idx ". stderr: " (:err new-request)))
            (is (= "new-generation" (:out new-request)))))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))
          (when result
            (is (= 0 (:exit result))
                (str "Draining HTTP/3 request should succeed. stderr: " (:err result)))
            (is (= old-body (:out result))))))
      (finally
        (runtime/stop! server)))))

(deftest http3-reload-with-worker-topology-increase-reuses-transport-and-routes-to-active-generation-test
  (let [port (util/free-port)
        old-first-chunk (promise)
        old-release (promise)
        old-body "old-generation-stream-complete"
        server (runtime/start!
                (assoc
                 (tls-response-config port
                                      (fn [{emitter :ol.busker.request/emitter}]
                                        (future
                                          (proto/emit! emitter
                                                       {:status 200
                                                        :headers {"content-type" "text/plain"}})
                                          (proto/emit! emitter "old-generation-" {:flush? true})
                                          (deliver old-first-chunk true)
                                          (deref old-release 5000 true)
                                          (proto/emit! emitter "stream-complete" {:end? true}))
                                        {:body emitter}))
                 :n-workers 1))]
    (try
      (let [old-request (future
                          (util/curl :https :h3 port "/" :max-time 10))]
        (is (deref old-first-chunk 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (assoc
                                 (tls-response-config port
                                                      (fn [_]
                                                        {:status 200
                                                         :body "new-generation"}))
                                 :n-workers 2)
                                {:force? true})))
        (let [state @(:busker/state server)
              active-transport (udp-transport-resource (:instance (:active state)))
              draining-transport
              (udp-transport-resource (:instance (first (:draining state))))]
          (is (some? active-transport))
          (is (some? draining-transport))
          (is (identical? active-transport draining-transport))
          (is (= 1 (count (:draining state)))))
        (let [new-requests (mapv (fn [_]
                                   (util/curl :https :h3 port "/" :max-time 5))
                                 (range 20))]
          (doseq [[idx new-request] (map-indexed vector new-requests)]
            (is (= 0 (:exit new-request))
                (str "HTTP/3 request after topology-increasing reload should succeed for request "
                     idx ". stderr: " (:err new-request)))
            (is (= "new-generation" (:out new-request)))))
        (deliver old-release true)
        (let [result (deref old-request 10000 nil)]
          (is (some? result))
          (when result
            (is (= 0 (:exit result))
                (str "Draining HTTP/3 request should succeed. stderr: " (:err result)))
            (is (= old-body (:out result))))))
      (finally
        (runtime/stop! server)))))

(deftest reload-failure-keeps-current-generation-active-test
  (let [port (util/free-port)
        good-config (response-config port
                                     (fn [_]
                                       {:status 200
                                        :body "still-active"}))
        bad-config (response-config port
                                    (fn [_]
                                      {:status 200
                                       :body "never-starts"}))
        real-load! config/load!
        server (runtime/start! good-config)]
    (try
      (with-redefs [config/load!
                    (fn [user-config]
                      (if (= bad-config user-config)
                        (throw (ex-info "candidate build failed"
                                        {:stage :validation}))
                        (real-load! user-config)))]
        (try
          (runtime/reload! server bad-config {:force? true})
          (is false)
          (catch clojure.lang.ExceptionInfo e
            (is (= {:reason :reload-failed
                    :stage :validation}
                   (select-keys (ex-data e) [:reason :stage]))))))
      (let [result (eventually-curl :http nil port "/" :max-time 5)]
        (is (= 0 (:exit result)))
        (is (= "still-active" (:out result))))
      (finally
        (runtime/stop! server)))))

(deftest reload-reports-a-snapshot-failure-as-a-validation-failure-test
  (let [port (util/free-port)
        server (runtime/start! (response-config port (constantly {:status 200 :body "active"})))
        cause (ex-info "simulated snapshot failure" {})]
    (try
      (with-redefs [config/normalized-snapshot (fn [_] (throw cause))]
        (let [e (try
                  (runtime/reload! server {} {:force? true})
                  nil
                  (catch clojure.lang.ExceptionInfo e
                    e))]
          (is (= {:reason :reload-failed :stage :validation} (ex-data e)))
          (is (identical? cause (ex-cause e)))))
      (is (= :running (:phase (runtime/state server))))
      (is (= "active" (:out (eventually-curl :http nil port "/" :max-time 5))))
      (finally
        (runtime/stop! server)))))

(deftest failed-startup-keeps-its-error-when-a-service-stop-throws-test
  (let [port (util/free-port)
        config (util/with-static-tls
                 (assoc (response-config port (constantly {:status 200}))
                        :tls {:session-tickets {:persistence :memory}}
                        :entrypoints {:https {:bind (str "127.0.0.1:" port)
                                              :http3? false
                                              :tls {:tls-compatibility-mode :modern}}}))
        failure (ex-info "simulated generation failure" {})
        cleanup (ex-info "simulated ticket stop failure" {})
        stop-key-service! tickets/stop-key-service!]
    (with-redefs [generation/start! (fn [& _] (throw failure))
                  tickets/stop-key-service! (fn [service]
                                              (stop-key-service! service)
                                              (throw cleanup))]
      (let [e (try
                (runtime/start! config)
                nil
                (catch clojure.lang.ExceptionInfo e
                  e))]
        (is (= "Failed to start generation" (ex-message e)))
        (is (identical? failure (ex-cause e)))
        (is (= [cleanup] (vec (.getSuppressed e))))))))

(deftest drained-generation-logs-a-service-stop-that-throws-test
  (let [port (util/free-port)
        managed (fn [domain body]
                  (assoc (managed-http-config port (constantly {:status 200 :body body}))
                         :tls {:certificates {:manage [domain]}
                               :issuers [{:directory-url "https://acme.example/directory"}]}))
        logged_ (atom [])]
    (with-redefs [clave-adapter/start! (fn [plan] {:runtime-id (gensym "runtime") :managed-plan plan})
                  clave-adapter/stop! (fn [_] (throw (ex-info "simulated stop failure" {})))
                  clave-adapter/wrap-handler (fn [handler _] handler)
                  trove/*log-fn* (fn [_ns _coords _level id _lazy] (swap! logged_ conj id))]
      (let [server (runtime/start! (managed "a.example" "a"))]
        (try
          (is (= :activated (runtime/reload! server (managed "b.example" "b"))))
          (is (loop [n 100]
                (cond
                  (some #{::runtime/service-stop-failed} @logged_) true
                  (pos? n) (do (Thread/sleep 50) (recur (dec n)))
                  :else false)))
          (is (empty? (:draining @(:busker/state server))))
          (finally
            (try
              (runtime/stop! server)
              (catch clojure.lang.ExceptionInfo _ nil))))))))

(deftest stop-during-a-drain-service-stop-waits-for-it-and-throws-its-error-test
  (let [port (util/free-port)
        managed (fn [domain]
                  (assoc (managed-http-config port (constantly {:status 200}))
                         :tls {:certificates {:manage [domain]}
                               :issuers [{:directory-url "https://acme.example/directory"}]}))
        failure (ex-info "simulated stop failure" {})
        old-runtime_ (promise)
        entered (CountDownLatch. 1)
        stopping (CountDownLatch. 1)
        logged_ (atom [])]
    (with-redefs [clave-adapter/start! (fn [plan] {:runtime-id (gensym "runtime") :managed-plan plan})
                  clave-adapter/stop! (fn [runtime]
                                        (when (identical? @old-runtime_ runtime)
                                          (.countDown entered)
                                          (.await stopping 10 TimeUnit/SECONDS)
                                          (throw failure)))
                  clave-adapter/wrap-handler (fn [handler _] handler)
                  trove/*log-fn* (fn [_ns _coords _level id _lazy] (swap! logged_ conj id))]
      (let [server (runtime/start! (managed "a.example"))
            state (:busker/state server)]
        (deliver old-runtime_ (:cert-automation (:active @state)))
        (add-watch state ::stopping (fn [_ _ _ new-state]
                                      (when (= :stopping (:phase new-state))
                                        (.countDown stopping))))
        (try
          (is (= :activated (runtime/reload! server (managed "b.example"))))
          (is (.await entered 10 TimeUnit/SECONDS) "the drain stops the old runtime")
          (is (identical? failure (try (runtime/stop! server) nil (catch Throwable t t))))
          (is (not-any? #{::runtime/service-stop-failed} @logged_))
          (finally
            (.countDown stopping)
            (try (runtime/stop! server) (catch Throwable _ nil))))))))

(deftest reload-returns-only-after-the-old-generation-stops-accepting-test
  (let [port (util/free-port)
        server (runtime/start! (response-config port (constantly {:status 200})))
        old (active-generation-instance server)
        old-sockets (set (map :socket (apply concat (::generation/listener-sockets old))))
        close-socket native/socket-close
        closing (promise)
        release (CountDownLatch. 1)]
    (try
      (with-redefs [native/socket-close (fn [sock-ptr]
                                          (when (old-sockets sock-ptr)
                                            (deliver closing true)
                                            (.await release))
                                          (close-socket sock-ptr))]
        (let [reload (future (runtime/reload! server
                                              (response-config port (constantly {:status 200}))
                                              {:force? true}))]
          (try
            (is (true? (deref closing 5000 false)) "the old generation closes its listener")
            (is (= ::waiting (deref reload 100 ::waiting))
                "the reload waits while the listener close is held")
            (.countDown release)
            (is (= :activated (deref reload 10000 ::timeout)))
            (finally
              (.countDown release)))))
      (finally
        (runtime/stop! server)))))

(deftest interrupted-stop-still-waits-for-the-next-drain-test
  (let [port (util/free-port)
        server (runtime/start! (response-config port (constantly {:status 200})))
        old (active-generation-instance server)
        new_ (atom nil)
        lifecycle-thread_ (promise)
        old-release (promise)
        new-entered (promise)
        new-release (promise)
        begin-stop! generation/begin-stop!
        stop! generation/stop!]
    (with-redefs [generation/begin-stop! (fn [instance]
                                           (when (identical? @new_ instance)
                                             (deliver lifecycle-thread_ (Thread/currentThread)))
                                           (begin-stop! instance))
                  generation/stop! (fn [instance]
                                     (cond
                                       (identical? old instance) (deref old-release 10000 nil)
                                       (identical? @new_ instance) (do (deliver new-entered true)
                                                                       (deref new-release 10000 nil)))
                                     (stop! instance 60 TimeUnit/SECONDS))]
      (try
        (is (= :activated (runtime/reload! server
                                           (response-config port (constantly {:status 200}))
                                           {:force? true})))
        (reset! new_ (active-generation-instance server))
        (let [stop-fut (future
                         (try
                           (runtime/stop! server)
                           (catch Throwable t
                             t)))
              ^Thread lifecycle-thread (deref lifecycle-thread_ 5000 nil)]
          (is (deref new-entered 5000 false))
          (is (loop [n 100]
                (cond
                  (= Thread$State/WAITING (.getState lifecycle-thread)) true
                  (pos? n) (do (Thread/sleep 20) (recur (dec n)))
                  :else false)))
          (.interrupt lifecycle-thread)
          (is (= ::waiting (deref stop-fut 300 ::waiting))
              "the stop waits for the drain of the active generation")
          (deliver new-release true)
          (is (instance? InterruptedException (deref stop-fut 10000 nil))))
        (finally
          (deliver new-release true)
          (deliver old-release true))))))

(deftest reload-reports-listener-acquisition-failure-stage-test
  (let [port (util/free-port)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   {:status 200
                                    :body "still-listening"})))]
    (try
      (with-redefs [listen/acquire-claim
                    (fn [_ listener]
                      (throw (ex-info "claim failed"
                                      {:listener-key (listen/listener-key listener)})))]
        (try
          (runtime/reload! server
                           (response-config port
                                            (fn [_]
                                              {:status 200
                                               :body "never-starts"}))
                           {:force? true})
          (is false)
          (catch clojure.lang.ExceptionInfo e
            (is (= {:reason :reload-failed
                    :stage :listener-acquisition
                    :listener-key {:transport :tcp
                                   :host "127.0.0.1"
                                   :port port}}
                   (select-keys (ex-data e)
                                [:reason :stage :listener-key]))))))
      (let [result (util/curl :http nil port "/" :max-time 5)]
        (is (= 0 (:exit result)))
        (is (= "still-listening" (:out result))))
      (finally
        (runtime/stop! server)))))

(deftest reload-reports-tls-startup-failure-stage-test
  (let [port (util/free-port)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   {:status 200
                                    :body "tls-old"})))]
    (try
      (with-redefs-fn {#'ol.busker.native/create-ssl-ctx
                       (fn [& _]
                         mem/null)}
        (fn []
          (try
            (runtime/reload! server
                             (tls-response-config port
                                                  (fn [_]
                                                    {:status 200
                                                     :body "tls-new"}))
                             {:force? true})
            (is false)
            (catch clojure.lang.ExceptionInfo e
              (is (= {:reason :reload-failed
                      :stage :tls-startup
                      :listener {:entrypoint :https
                                 :host "127.0.0.1"
                                 :port port}}
                     (select-keys (ex-data e)
                                  [:reason :stage :listener])))))))
      (let [result (util/curl :http nil port "/" :max-time 5)]
        (is (= 0 (:exit result)))
        (is (= "tls-old" (:out result))))
      (finally
        (runtime/stop! server)))))

(deftest config-validation-precedes-request-executor-creation-test
  (let [port (util/free-port)
        executor-created? (atom false)]
    (with-redefs-fn {#'ol.busker.generation/new-request-executor
                     (fn []
                       (reset! executor-created? true)
                       (throw (ex-info "request executor should not be created" {})))}
      (fn []
        (try
          (runtime/start!
           (assoc (response-config port (constantly {:status 200}))
                  :n-workers 0))
          (is false)
          (catch clojure.lang.ExceptionInfo e
            (is (= [::config/config-spec-invalid]
                   (mapv :error (:errors (ex-data e)))))))
        (is (false? @executor-created?))))))

(deftest failed-startup-shuts-down-request-executor-test
  (let [port (util/free-port)
        request-executor_ (atom nil)
        new-request-executor @#'ol.busker.generation/new-request-executor]
    (with-redefs-fn {#'ol.busker.native/create-ssl-ctx
                     (fn [& _]
                       mem/null)
                     #'ol.busker.generation/new-request-executor
                     (fn []
                       (let [executor (new-request-executor)]
                         (reset! request-executor_ executor)
                         executor))}
      (fn []
        (try
          (runtime/start!
           (tls-response-config port (constantly {:status 200})))
          (is false)
          (catch clojure.lang.ExceptionInfo e
            (is (= :tls-startup (:stage (ex-data e))))))
        (is (.isShutdown ^ExecutorService @request-executor_))))))

(defn- accepts-tcp?
  [port]
  (try
    (with-open [_ (Socket. "127.0.0.1" (int port))]
      true)
    (catch ConnectException _
      false)))

(defn- plain-udp-bind?
  "Binds without SO_REUSEADDR or SO_REUSEPORT, which Busker's UDP sockets set,
  so the bind fails while any of them is still open on `port`."
  [port]
  (try
    (with-open [s (DatagramSocket. nil)]
      (.bind s (InetSocketAddress. "127.0.0.1" (int port)))
      true)
    (catch BindException _
      false)))

(defn- second-attach-fails
  [attach attached_]
  (fn [& args]
    (if (seq @attached_)
      mem/null
      (let [ctx (apply attach args)]
        (swap! attached_ conj ctx)
        ctx))))

(defn- live-rotation-threads
  []
  (into #{}
        (filter #(and (= "busker-ticket-rotation" (.getName ^Thread %))
                      (.isAlive ^Thread %)))
        (.keySet (Thread/getAllStackTraces))))

(defn- invalid-key-file
  []
  (doto (java.io.File/createTempFile "busker-invalid-key" ".pem")
    (.deleteOnExit)
    (spit "not a private key\n")))

(defn- start-failure
  [config]
  (try
    (runtime/stop! (runtime/start! config))
    nil
    (catch clojure.lang.ExceptionInfo e
      e)))

(deftest failed-startup-closes-listeners-built-before-a-tls-failure-test
  (let [ports [(util/free-port) (util/free-port)]
        create-ssl-ctx native/create-ssl-ctx
        free-ssl-ctx native/free-ssl-ctx
        created_ (atom [])
        freed_ (atom [])
        config (util/with-static-tls
                 {:entrypoints (into {}
                                     (map-indexed
                                      (fn [index port]
                                        [(keyword (str "https-" index))
                                         {:bind (str "127.0.0.1:" port)
                                          :http3? false
                                          :tls {:tls-compatibility-mode :modern}}]))
                                     ports)
                  :dispatch {:app {:handler (constantly {:status 200})}}})]
    (with-redefs [native/create-ssl-ctx (fn [& args]
                                          (if (seq @created_)
                                            mem/null
                                            (let [ctx (apply create-ssl-ctx args)]
                                              (swap! created_ conj ctx)
                                              ctx)))
                  native/free-ssl-ctx (fn [ctx]
                                        (swap! freed_ conj ctx)
                                        (free-ssl-ctx ctx))]
      (is (= :tls-startup (:stage (ex-data (start-failure config))))))
    (is (= 1 (count @created_)))
    (is (= @created_ @freed_))
    (is (not-any? accepts-tcp? ports))))

(deftest failed-startup-closes-listener-duplicates-after-a-dup-failure-test
  (let [port (util/free-port)
        dup-fd socket/dup-fd
        free-ssl-ctx native/free-ssl-ctx
        dups_ (atom 0)
        freed_ (atom 0)
        config (assoc (tls-response-config port (constantly {:status 200}))
                      :n-workers 2)]
    (with-redefs [socket/dup-fd (fn [fd]
                                  (when (pos? @dups_)
                                    (throw (ex-info "simulated dup failure" {})))
                                  (swap! dups_ inc)
                                  (dup-fd fd))
                  native/free-ssl-ctx (fn [ctx]
                                        (swap! freed_ inc)
                                        (free-ssl-ctx ctx))]
      (is (some? (start-failure config))))
    (is (= 1 @dups_))
    (is (= 1 @freed_))
    (is (not (accepts-tcp? port)))))

(deftest failed-startup-releases-http3-state-built-before-an-attach-failure-test
  (let [port (util/free-port)
        attach native/http3-attach-udp-transport
        free-worker-ctx native/http3-free-worker-ctx
        free-quicly-ctx native/http3-free-quicly-ctx
        create-ticket-mgr native/ticket-manager-create
        destroy-ticket-mgr native/ticket-manager-destroy
        attached_ (atom [])
        detached_ (atom [])
        quicly-freed_ (atom 0)
        ticket-mgrs_ (atom [])
        destroyed-ticket-mgrs_ (atom [])
        config (assoc (tls-response-config port (constantly {:status 200}))
                      :n-workers 2)]
    (with-redefs [native/http3-attach-udp-transport (second-attach-fails attach attached_)
                  native/http3-free-worker-ctx (fn [ctx]
                                                 (swap! detached_ conj ctx)
                                                 (free-worker-ctx ctx))
                  native/http3-free-quicly-ctx (fn [ctx]
                                                 (swap! quicly-freed_ inc)
                                                 (free-quicly-ctx ctx))
                  native/ticket-manager-create (fn [lifetime]
                                                 (let [mgr (create-ticket-mgr lifetime)]
                                                   (swap! ticket-mgrs_ conj mgr)
                                                   mgr))
                  native/ticket-manager-destroy (fn [mgr]
                                                  (swap! destroyed-ticket-mgrs_ conj mgr)
                                                  (destroy-ticket-mgr mgr))]
      (is (some? (start-failure config))))
    (is (= 1 (count @attached_)))
    (is (= @attached_ @detached_))
    (is (= 1 @quicly-freed_))
    (is (= 1 (count @ticket-mgrs_)))
    (is (= @ticket-mgrs_ @destroyed-ticket-mgrs_))
    (is (plain-udp-bind? port))))

(deftest failed-reload-keeps-the-active-generation-serving-http3-test
  (let [port (util/free-port)
        config (fn [body]
                 (assoc (tls-response-config port (constantly {:status 200 :body body}))
                        :n-workers 2))
        server (runtime/start! (config "old"))
        attach native/http3-attach-udp-transport
        free-worker-ctx native/http3-free-worker-ctx
        attached_ (atom [])
        detached_ (atom [])]
    (try
      (is (= "old" (:out (util/curl :https :h3 port "/" :max-time 5))))
      (with-redefs [native/http3-attach-udp-transport (second-attach-fails attach attached_)
                    native/http3-free-worker-ctx (fn [ctx]
                                                   (swap! detached_ conj ctx)
                                                   (free-worker-ctx ctx))]
        (is (thrown? clojure.lang.ExceptionInfo
                     (runtime/reload! server (config "new") {:force? true}))))
      (is (= 1 (count @attached_)))
      (is (= @attached_ @detached_))
      (let [results (mapv (fn [_] (util/curl :https :h3 port "/" :max-time 5)) (range 30))]
        (is (= (repeat 30 "old") (map :out results))))
      (finally
        (runtime/stop! server)))))

(deftest failed-ticket-manager-registration-leaves-http3-accept-with-the-old-generation-test
  (let [port (util/free-port)
        server (runtime/start! (tls-response-config port (constantly {:status 200 :body "old"})))]
    (try
      (is (= "old" (:out (util/curl :https :h3 port "/" :max-time 5))))
      (with-redefs [generation/register-shared-ticket-manager!
                    (fn [_] (throw (ex-info "simulated registration failure" {})))]
        (is (thrown? clojure.lang.ExceptionInfo
                     (runtime/reload! server
                                      (tls-response-config port (constantly {:status 200 :body "new"}))
                                      {:force? true}))))
      (let [results (mapv (fn [_] (util/curl :https :h3 port "/" :max-time 5)) (range 30))]
        (is (= (repeat 30 "old") (map :out results))))
      (finally
        (runtime/stop! server)))))

(deftest failed-startup-stops-the-storage-ticket-rotation-thread-test
  (let [port (util/free-port)
        storage-root (str (Files/createTempDirectory "busker-session-storage"
                                                     (make-array FileAttribute 0)))
        config (-> (tls-response-config port (constantly {:status 200}))
                   (assoc-in [:tls :certificates :load 0 :key-file] (str (invalid-key-file)))
                   (assoc-in [:tls :storage] (file-storage/file-storage {:root storage-root}))
                   (assoc-in [:tls :session-tickets] {:persistence :storage}))
        before (live-rotation-threads)]
    (try
      (is (= :tls-startup (:stage (ex-data (start-failure config)))))
      (is (empty? (remove before (live-rotation-threads))))
      (finally
        (run! io/delete-file (reverse (file-seq (io/file storage-root))))))))

(defn- call-with-failing-loop-destroy
  "Calls `f`. The first destroy of an event loop that is created during the call throws `failure`."
  [failure f]
  (let [create native/evloop-create
        destroy native/evloop-destroy
        loops_ (atom #{})
        thrown_ (atom false)]
    (with-redefs [native/evloop-create (fn []
                                         (let [loop (create)]
                                           (swap! loops_ conj loop)
                                           loop))
                  native/evloop-destroy (fn [loop]
                                          (destroy loop)
                                          (when (and (contains? @loops_ loop)
                                                     (compare-and-set! thrown_ false true))
                                            (throw failure)))]
      (f))))

(deftest failed-startup-reports-a-failed-cleanup-test
  (let [port (util/free-port)
        failure (ex-info "simulated cleanup failure" {})]
    (with-redefs [native/create-ssl-ctx (fn [& _] mem/null)]
      (let [error (call-with-failing-loop-destroy
                   failure
                   #(start-failure (tls-response-config port (constantly {:status 200}))))]
        (is (some #(identical? failure %)
                  (mapcat #(.getSuppressed ^Throwable %)
                          (take-while some? (iterate ex-cause error)))))))))

(deftest failed-startup-keeps-its-error-when-cleanup-rethrows-it-test
  (let [port (util/free-port)
        failure (ex-info "simulated worker startup failure" {})]
    (with-redefs [evloop/start-worker! (fn [& _]
                                         (throw failure))]
      (let [causes (take-while some? (iterate ex-cause
                                              (call-with-failing-loop-destroy
                                               failure
                                               #(start-failure
                                                 (response-config port (constantly {:status 200}))))))]
        (is (some #(identical? failure %) causes))
        (is (not-any? #(instance? IllegalArgumentException %) causes))))))

(deftest failed-startup-destroys-ticket-manager-after-an-invalid-http3-key-test
  (let [port (util/free-port)
        key-file (invalid-key-file)
        create-ticket-mgr native/ticket-manager-create
        destroy-ticket-mgr native/ticket-manager-destroy
        ticket-mgrs_ (atom [])
        destroyed-ticket-mgrs_ (atom [])
        config (-> (tls-response-config port (constantly {:status 200}))
                   (assoc-in [:tls :certificates :load 0 :key-file] (str key-file)))]
    (with-redefs [native/ticket-manager-create (fn [lifetime]
                                                 (let [mgr (create-ticket-mgr lifetime)]
                                                   (swap! ticket-mgrs_ conj mgr)
                                                   mgr))
                  native/ticket-manager-destroy (fn [mgr]
                                                  (swap! destroyed-ticket-mgrs_ conj mgr)
                                                  (destroy-ticket-mgr mgr))]
      (is (= :tls-startup (:stage (ex-data (start-failure config))))))
    (is (= 1 (count @ticket-mgrs_)))
    (is (= @ticket-mgrs_ @destroyed-ticket-mgrs_))))

(deftest reload-activates-while-managed-certificates-converge-test
  (let [port (util/free-port)
        queue (LinkedBlockingQueue.)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   {:status 200
                                    :body "before-managed"})))]
    (try
      (with-redefs [clave-adapter/initial-cert-wait-timeout-ms 50
                    clave-adapter/event-poll-timeout-ms 10
                    http-solver/solver (fn [] {:registry (atom {})})
                    automation/create (fn [_] {:id ::system})
                    automation/start identity
                    automation/manage-domains (fn [_ _] nil)
                    automation/subscribe-events (fn [_] queue)
                    automation/unsubscribe-events (fn [_ _] nil)
                    automation/lookup-cert (fn [_ _] nil)
                    automation/stop (fn [_] nil)]
        (is (= :activated
               (runtime/reload! server
                                (managed-http-config port
                                                     (fn [_]
                                                       {:status 200
                                                        :body "managed-active"}))
                                {:force? true})))
        (let [result (eventually-curl :http nil port "/" :max-time 5)]
          (is (= 0 (:exit result)))
          (is (= "managed-active" (:out result)))))
      (finally
        (with-redefs [automation/unsubscribe-events (fn [_ _] nil)
                      automation/stop (fn [_] nil)]
          (runtime/stop! server))))))

(deftest reload-calls-run-one-at-a-time-test
  (let [port (util/free-port)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   {:status 200
                                    :body "base"})))
        reload-a-config (response-config port
                                         (fn [_]
                                           {:status 200
                                            :body "reload-a"}))
        reload-b-config (response-config port
                                         (fn [_]
                                           {:status 200
                                            :body "reload-b"}))
        real-load! config/load!
        first-entered (promise)
        release-first (promise)
        events (atom [])]
    (try
      (with-redefs [config/load!
                    (fn [user-config]
                      (cond
                        (= reload-a-config user-config)
                        (do
                          (swap! events conj :reload-a-enter)
                          (deliver first-entered true)
                          (deref release-first 5000 true)
                          (swap! events conj :reload-a-exit)
                          (real-load! user-config))

                        (= reload-b-config user-config)
                        (do
                          (swap! events conj :reload-b-enter)
                          (real-load! user-config))

                        :else
                        (real-load! user-config)))]
        (let [reload-a (future (runtime/reload! server reload-a-config {:force? true}))
              _ (is (deref first-entered 5000 false))
              reload-b (future (runtime/reload! server reload-b-config {:force? true}))]
          (Thread/sleep 200)
          (is (= [:reload-a-enter] @events))
          (deliver release-first true)
          (is (= :activated (deref reload-a 10000 nil)))
          (is (= :activated (deref reload-b 10000 nil)))
          (is (= [:reload-a-enter :reload-a-exit :reload-b-enter]
                 @events))))
      (finally
        (runtime/stop! server)))))

(deftest stop-waits-for-active-and-draining-generations-test
  (let [port (util/free-port)
        old-entered (promise)
        old-completed (promise)
        old-release (promise)
        new-entered (promise)
        new-completed (promise)
        new-release (promise)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   (deliver old-entered true)
                                   (deref old-release 5000 true)
                                   (deliver old-completed true)
                                   {:status 200
                                    :body "old"})))]
    (try
      (let [old-request (future
                          (try
                            (eventually-curl :http nil port "/" :max-time 10)
                            (catch Throwable t
                              t)))]
        (is (deref old-entered 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (response-config port
                                                 (fn [_]
                                                   (deliver new-entered true)
                                                   (deref new-release 5000 true)
                                                   (deliver new-completed true)
                                                   {:status 200
                                                    :body "new"}))
                                {:force? true})))
        (let [new-request (future
                            (try
                              (eventually-curl :http nil port "/" :max-time 10)
                              (catch Throwable t
                                t)))
              _ (is (deref new-entered 5000 false))
              stop-fut (future (runtime/stop! server))]
          (is (= ::timeout (deref stop-fut 200 ::timeout)))
          (deliver old-release true)
          (is (= ::timeout (deref stop-fut 200 ::timeout)))
          (deliver new-release true)
          (is (deref old-completed 10000 false))
          (is (deref new-completed 10000 false))
          (deref old-request 10000 nil)
          (deref new-request 10000 nil)
          (is (not= ::timeout (deref stop-fut 10000 ::timeout)))))
      (finally
        (when (not= :stopped (:phase (runtime/state server)))
          (runtime/stop! server))))
    (is (= :stopped (:phase (runtime/state server))))))

(deftest repeated-reloads-retain-multiple-draining-generations-test
  (let [port (util/free-port)
        old-entered (promise)
        old-release (promise)
        mid-entered (promise)
        mid-release (promise)
        server (runtime/start!
                (response-config port
                                 (fn [_]
                                   (deliver old-entered true)
                                   (deref old-release 5000 true)
                                   {:status 200
                                    :body "old"})))]
    (try
      (let [old-request (future
                          (eventually-curl :http nil port "/" :max-time 10))]
        (is (deref old-entered 5000 false))
        (is (= :activated
               (runtime/reload! server
                                (response-config port
                                                 (fn [_]
                                                   (deliver mid-entered true)
                                                   (deref mid-release 5000 true)
                                                   {:status 200
                                                    :body "mid"}))
                                {:force? true})))
        (let [mid-request (future
                            (eventually-curl :http nil port "/" :max-time 10))]
          (is (deref mid-entered 10000 false))
          (is (= :activated
                 (runtime/reload! server
                                  (response-config port
                                                   (fn [_]
                                                     {:status 200
                                                      :body "new"}))
                                  {:force? true})))
          (is (= 2 (count (:draining @(:busker/state server)))))
          (let [new-request (eventually-curl :http nil port "/" :max-time 5)]
            (is (= 0 (:exit new-request)))
            (is (= "new" (:out new-request))))
          (deliver old-release true)
          (deliver mid-release true)
          (let [old-result (deref old-request 10000 nil)
                mid-result (deref mid-request 10000 nil)]
            (is (= 0 (:exit old-result)))
            (is (= 0 (:exit mid-result)))
            (is (= "old" (:out old-result)))
            (is (= "mid" (:out mid-result))))))
      (finally
        (runtime/stop! server)))))
