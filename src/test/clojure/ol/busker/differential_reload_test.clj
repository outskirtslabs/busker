(ns ol.busker.differential-reload-test
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.client :as client]
   [ol.busker.config :as config]
   [ol.busker.generation :as generation]
   [ol.busker.native :as native]
   [ol.busker.native.proxy :as native-proxy]
   [ol.busker.native.route-path :as route-path]
   [ol.busker.proxy :as proxy]
   [ol.busker.request :as request]
   [ol.busker.test-utils :as util])
  (:import
   [java.net URI]
   [java.net.http HttpClient HttpClient$Redirect HttpClient$Version HttpRequest HttpResponse$BodyHandlers]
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
  ([client port path]
   (h2c-get client port path {}))
  ([^HttpClient client port path {:keys [headers]}]
   (let [builder (-> (HttpRequest/newBuilder
                      (URI/create (str "http://127.0.0.1:" port path)))
                     (.GET)
                     (.timeout (Duration/ofSeconds 5)))
         _ (doseq [[k v] headers]
             (.header builder ^String k ^String v))
         resp (.send client (.build builder) (HttpResponse$BodyHandlers/ofString))]
     {:status (.statusCode resp)
      :version (.version resp)
      :headers (into {} (map (fn [[k vs]] [(str/lower-case k) (vec vs)]))
                     (.map (.headers resp)))
      :body (.body resp)})))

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
            (is (= {:status 200 :version HttpClient$Version/HTTP_2 :body "v1"}
                   (select-keys r1 [:status :version :body])))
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
                (is (= {:status 200 :version HttpClient$Version/HTTP_2 :body "v2"}
                       (select-keys r2 [:status :version :body])))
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
                                 (assoc cfg-v1 :dispatch {:other {:handler handler-v2}}))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"route order mismatch"
                              (generation/apply-in-place! instance mismatched-compiled
                                                          {:mode :in-place
                                                           :changes {:handlers #{:app}}})))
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

(deftest on-log-add-remove-toggle-in-place-test
  (let [port-a (util/free-port)
        port-b (util/free-port)
        stub-creations_ (atom 0)
        events-a_ (atom [])
        events-b_ (atom [])
        real-create-log-cb route-path/create-log-callback
        ;; :multi binds on both :http-a and :http-b with distinct "*" path
        ;; tables (since :only-b binds only on :http-b), creating two physical
        ;; clj_route_logger_t instances for the single logical route :multi.
        cfg-no-log {:n-workers 1
                    :entrypoints {:http-a {:bind (str "127.0.0.1:" port-a) :tls false}
                                  :http-b {:bind (str "127.0.0.1:" port-b) :tls false}}
                    :dispatch {:multi {:match {:host "*" :path "/"}
                                       :handler (fn [req]
                                                  {:status 200 :body (str "ep:" (:ol.busker/entrypoint req))})}
                               :only-b {:entrypoints #{:http-b}
                                        :match {:host "*" :path "/only-b"}
                                        :handler (fn [_] {:status 200 :body "b"})}}}
        cfg-with-log-a (assoc-in cfg-no-log [:dispatch :multi :on-log]
                                 (fn [ev] (swap! events-a_ conj (:uri ev))))
        cfg-with-log-b (assoc-in cfg-no-log [:dispatch :multi :on-log]
                                 (fn [ev] (swap! events-b_ conj (:uri ev))))]
    (with-redefs [route-path/create-log-callback
                  (fn [arena f]
                    (swap! stub-creations_ inc)
                    (real-create-log-cb arena f))]
      (let [server (busker/start! cfg-no-log)]
        (try
          (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
            (testing "starts without :on-log and creates no log upcall stub"
              (is (= 0 @stub-creations_))
              (is (= 0 (:exit (util/curl :http :h1 port-a "/zero"))))
              (is (= 1 (get-in (busker/route-metrics server) [:multi :requests])))
              (is (= 0 @stub-creations_)))

            (testing "enabling :on-log (nil -> fn) runs in place and logs across all bindings"
              (is (= :activated (busker/reload! server cfg-with-log-a)))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 1 @stub-creations_))
              (is (= 0 (:exit (util/curl :http :h1 port-a "/one"))))
              (is (= 0 (:exit (util/curl :http :h1 port-b "/two"))))
              (is (= ["/one" "/two"] (await-count events-a_ 2)))
              (is (= 3 (get-in (busker/route-metrics server) [:multi :requests]))))

            (testing "disabling :on-log (fn -> nil) runs in place and stops upcalls"
              (is (= :activated (busker/reload! server cfg-no-log)))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 0 (:exit (util/curl :http :h1 port-a "/three"))))
              (is (= 0 (:exit (util/curl :http :h1 port-b "/four"))))
              (Thread/sleep 50)
              (is (= ["/one" "/two"] @events-a_))
              (is (= 5 (get-in (busker/route-metrics server) [:multi :requests]))))

            (testing "re-enabling :on-log reuses the single generation stub"
              (is (= :activated (busker/reload! server cfg-with-log-b)))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (is (= 1 @stub-creations_) "stub must be created at most once per generation")
              (is (= 0 (:exit (util/curl :http :h1 port-b "/five"))))
              (is (= ["/five"] (await-count events-b_ 1)))))
          (finally
            (busker/stop! server)))))))

(deftest route-headers-in-place-with-compression-and-internal-test
  (let [port (util/free-port)
        big-body (apply str (repeat 200 "compressible-payload-"))
        base-cfg {:n-workers 1
                  :compress? true
                  :compress-min-size 64
                  :entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                  :dispatch {:pub {:match {:path "/pub"}
                                   :handler (fn [_]
                                              {:status 200
                                               :headers {"content-type" "text/plain"}
                                               :body big-body})}
                             :fwd {:match {:path "/fwd"}
                                   :handler (fn [_]
                                              (proxy/forward {:path "/secret" :host "secret.local"}))}
                             :secret {:match {:host "secret.local" :path "/secret"}
                                      :internal? true
                                      :handler (fn [_]
                                                 {:status 200 :body "internal-ok"})}}}
        server (busker/start! base-cfg)
        client (h2c-client)]
    (try
      (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
        (testing "initial empty headers pass through"
          (let [r (h2c-get client port "/pub")]
            (is (= 200 (:status r)))
            (is (nil? (get-in r [:headers "x-mode"])))))

        (testing "adding :headers in place preserves internal -> compress -> headers order"
          (let [cfg-v1 (-> base-cfg
                           (assoc-in [:dispatch :pub :headers]
                                     {:set {"x-mode" "v1"}
                                      :merge {"vary" "x-custom"}})
                           (assoc-in [:dispatch :secret :headers]
                                     {:set {"x-secret-hdr" "s1"}}))]
            (is (= :activated (busker/reload! server cfg-v1)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (let [r (h2c-get client port "/pub" {:headers {"accept-encoding" "gzip"}})
                  vary (str/join ", " (get-in r [:headers "vary"]))]
              (is (= 200 (:status r)))
              (is (= ["v1"] (get-in r [:headers "x-mode"])))
              (is (= ["gzip"] (get-in r [:headers "content-encoding"])))
              (is (str/includes? (str/lower-case vary) "accept-encoding"))
              (is (str/includes? (str/lower-case vary) "x-custom")))
            (let [ext (util/curl :http :h1 port "/secret" :headers {"Host" "secret.local"} :args ["-i"])]
              (is (= 0 (:exit ext)))
              (is (str/includes? (:out ext) "404"))
              (is (not (str/includes? (str/lower-case (:out ext)) "x-secret-hdr"))))
            (let [int-resp (h2c-get client port "/fwd")]
              (is (= 200 (:status int-resp)))
              (is (= "internal-ok" (:body int-resp)))
              (is (= ["s1"] (get-in int-resp [:headers "x-secret-hdr"]))))))

        (testing "editing and removing :headers runs in place"
          (let [cfg-v2 (assoc-in base-cfg [:dispatch :pub :headers] {:set {"x-mode" "v2"}})]
            (is (= :activated (busker/reload! server cfg-v2)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= ["v2"] (get-in (h2c-get client port "/pub") [:headers "x-mode"]))))
          (is (= :activated (busker/reload! server base-cfg)))
          (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
          (is (nil? (get-in (h2c-get client port "/pub") [:headers "x-mode"])))
          (is (nil? (get-in (h2c-get client port "/fwd") [:headers "x-secret-hdr"])))))
      (finally
        (busker/stop! server)))))

(deftest top-level-proxy-defaults-and-mixed-reload-rollback-test
  (let [up-port (util/free-port)
        port (util/free-port)
        up-server (busker/start!
                   {:n-workers 1
                    :entrypoints {:http {:bind (str "127.0.0.1:" up-port) :tls false}}
                    :dispatch {:app {:handler (fn [req]
                                                (case (:uri req)
                                                  "/slow" (do
                                                            (Thread/sleep 250)
                                                            {:status 200 :body "slow-ok"})
                                                  "/redir" {:status 302
                                                            :headers {"location" (str "http://127.0.0.1:" up-port "/dest")}
                                                            :body ""}
                                                  {:status 200
                                                   :body (str "host=" (:server-name req) ":" (:server-port req)
                                                              " uri=" (:uri req))}))}}})
        no-redirect-client (-> (HttpClient/newBuilder)
                               (.version HttpClient$Version/HTTP_1_1)
                               (.followRedirects HttpClient$Redirect/NEVER)
                               (.connectTimeout (Duration/ofSeconds 5))
                               (.build))
        up-url (str "http://127.0.0.1:" up-port)
        logs_ (atom [])
        base-cfg {:n-workers 1
                  :proxy {:first-byte-timeout-ms 1000
                          :io-timeout-ms 1000}
                  :entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                  :dispatch {:inherit {:match {:path "/inherit"}
                                       :proxy {:targets [up-url]}}
                             :override {:match {:path "/override"}
                                        :proxy {:targets [up-url]
                                                :first-byte-timeout-ms 1000
                                                :io-timeout-ms 1000}}
                             :fwd {:match {:path "/fwd"}
                                   :handler (fn [req]
                                              (let [sub (subs (:uri req) 4)]
                                                (proxy/forward {:url (str up-url (if (empty? sub) "/" sub))})))}
                             :client {:match {:path "/client"}
                                      :handler (fn [req]
                                                 (let [sub (subs (:uri req) 7)]
                                                   (try
                                                     (let [resp (client/request req {:url (str up-url (if (empty? sub) "/" sub))})]
                                                       {:status (:status resp)
                                                        :body (slurp (:body resp))})
                                                     (catch Throwable _
                                                       {:status 504 :body "client-timeout"}))))}
                             :app {:match {:path "/app"}
                                   :handler (fn [_] {:status 200 :body "app-v1"})}}}
        server (busker/start! base-cfg)]
    (try
      (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
        (testing "baseline: slow upstream succeeds, proxy/forward preserves Host and Location rewrite"
          (is (= 200 (:status (h2c-get no-redirect-client port "/inherit/slow"))))
          (is (= 200 (:status (h2c-get no-redirect-client port "/override/slow"))))
          (is (= 200 (:status (h2c-get no-redirect-client port "/fwd/slow"))))
          (is (= 200 (:status (h2c-get no-redirect-client port "/client/slow"))))
          (let [echo (h2c-get no-redirect-client port "/fwd/echo")]
            (is (= 200 (:status echo)))
            (is (= (str "host=127.0.0.1:" up-port " uri=/echo") (:body echo))))
          (let [redir (h2c-get no-redirect-client port "/fwd/redir")]
            (is (= 302 (:status redir)))
            (is (= [(str "http://127.0.0.1:" port "/dest")]
                   (get-in redir [:headers "location"])))))

        (testing "updating top-level :proxy defaults affects inheriting route, proxy/forward, and client/request in place"
          (let [tight-cfg (-> base-cfg
                              (assoc-in [:proxy :first-byte-timeout-ms] 50)
                              (assoc-in [:proxy :io-timeout-ms] 50))]
            (is (= :activated (busker/reload! server tight-cfg)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= 502 (:status (h2c-get no-redirect-client port "/inherit/slow"))))
            (is (= 200 (:status (h2c-get no-redirect-client port "/override/slow")))
                "overriding :proxy route keeps its explicit timeout")
            (is (= 502 (:status (h2c-get no-redirect-client port "/fwd/slow")))
                "proxy/forward {:url} uses the updated worker-local global proxy revision")
            (is (= 504 (:status (h2c-get no-redirect-client port "/client/slow")))
                "client/request uses the updated worker-local global proxy revision")))

        (testing "rollback on native prepare failure during mixed multi-surface reload leaves all surfaces untouched"
          (let [mixed-cfg (-> base-cfg
                              (assoc-in [:proxy :first-byte-timeout-ms] 1000)
                              (assoc-in [:proxy :io-timeout-ms] 1000)
                              (assoc-in [:dispatch :app :handler] (fn [_] {:status 200 :body "app-v2"}))
                              (assoc-in [:dispatch :app :on-log] (fn [ev] (swap! logs_ conj (:route-id ev))))
                              (assoc-in [:dispatch :app :headers] {:set {"x-mixed" "yes"}}))]
            (with-redefs [native-proxy/global-worker-prepare! (fn [_ _] :error)]
              (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                    (busker/reload! server mixed-cfg))))
            (let [r (h2c-get no-redirect-client port "/app")]
              (is (= 200 (:status r)))
              (is (= "app-v1" (:body r)))
              (is (nil? (get-in r [:headers "x-mixed"]))))
            (Thread/sleep 50)
            (is (empty? @logs_) ":on-log must stay untouched after native prepare rollback")
            (is (= 502 (:status (h2c-get no-redirect-client port "/fwd/slow")))
                "global proxy must stay on the previous committed revision")

            (testing "same mixed multi-surface reload succeeds cleanly once prepare succeeds"
              (is (= :activated (busker/reload! server mixed-cfg)))
              (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
              (let [r (h2c-get no-redirect-client port "/app")]
                (is (= 200 (:status r)))
                (is (= "app-v2" (:body r)))
                (is (= ["yes"] (get-in r [:headers "x-mixed"]))))
              (is (= [:app] (await-count logs_ 1)))
              (is (= 200 (:status (h2c-get no-redirect-client port "/inherit/slow"))))
              (is (= 200 (:status (h2c-get no-redirect-client port "/fwd/slow"))))
              (is (= 200 (:status (h2c-get no-redirect-client port "/client/slow")))))))

        (testing "reloading with :proxy nil fails validation instead of returning :unchanged"
          (let [err (try
                      (busker/reload! server (assoc base-cfg :proxy nil))
                      nil
                      (catch clojure.lang.ExceptionInfo e
                        e))]
            (is (some? err))
            (is (= :validation (:stage (ex-data err))))))

        (testing "adding an explicit route timeout equal to the inherited default updates the active snapshot"
          (let [same-override-cfg (assoc-in base-cfg [:dispatch :inherit :proxy :io-timeout-ms] 1000)]
            (is (= :activated (busker/reload! server same-override-cfg)))
            (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
            (is (= 1000 (get-in (busker/state server) [:config :dispatch :inherit :proxy :io-timeout-ms]))))))
      (finally
        (busker/stop! server)
        (busker/stop! up-server)))))

(deftest rollback-discard-failure-still-discards-other-slots-and-recovers-test
  (let [up-port (util/free-port)
        up-server (busker/start!
                   {:n-workers 1
                    :entrypoints {:http {:bind (str "127.0.0.1:" up-port) :tls false}}
                    :dispatch {:ok {:match {:path "/ok"}
                                    :handler (fn [_] {:status 200 :body "up-ok"})}}})
        port (util/free-port)
        up-url (str "http://127.0.0.1:" up-port)
        base-cfg {:n-workers 1
                  :proxy {:io-timeout-ms 1000}
                  :entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                  :dispatch {:api {:match {:path "/api"}
                                   :proxy {:targets [up-url]}}
                             :app {:match {:path "/app"}
                                   :handler (fn [_] {:status 200 :body "app-ok"})}}}
        broken-cfg (-> base-cfg
                       (assoc-in [:proxy :io-timeout-ms] 75)
                       (assoc-in [:dispatch :api :proxy :io-timeout-ms] 75)
                       (assoc-in [:dispatch :app :headers] {:set {"x-rollback" "bad"}}))
        server (busker/start! base-cfg)]
    (try
      (let [gen-id (get-in @(:busker/state server) [:active :generation-id])
            discarded-proxies_ (atom 0)
            real-proxy-discard native-proxy/worker-discard!]
        (with-redefs [native-proxy/global-worker-prepare! (fn [_ _] :error)
                      route-path/headers-worker-discard! (fn [_ _] (throw (ex-info "discard boom" {})))
                      native-proxy/worker-discard! (fn [ctx h]
                                                     (swap! discarded-proxies_ inc)
                                                     (real-proxy-discard ctx h))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Reload failed"
                                (busker/reload! server broken-cfg))))
        (is (= 1 @discarded-proxies_)
            "proxy discard must still run even when header discard throws")
        (is (true? (generation/failed-worker?
                    (get-in @(:busker/state server) [:active :instance]))))
        (is (= :activated (busker/reload! server base-cfg)))
        (is (= (inc gen-id) (get-in @(:busker/state server) [:active :generation-id])))
        (let [resp (h2c-get (h2c-client) port "/api/ok")]
          (is (= 200 (:status resp)))
          (is (= "up-ok" (:body resp)))))
      (finally
        (busker/stop! server)
        (busker/stop! up-server)))))

(deftest client-request-default-timeout-loosens-after-in-place-proxy-reload-test
  (let [up-port (util/free-port)
        up-server (busker/start!
                   {:n-workers 1
                    :entrypoints {:http {:bind (str "127.0.0.1:" up-port) :tls false}}
                    :dispatch {:slow {:match {:path "/slow"}
                                      :handler (fn [_]
                                                 (Thread/sleep 200)
                                                 {:status 200 :body "slow-ok"})}}})
        port (util/free-port)
        client (h2c-client)
        up-url (str "http://127.0.0.1:" up-port "/slow")
        tight-cfg {:n-workers 1
                   :proxy {:first-byte-timeout-ms 50
                           :io-timeout-ms 50}
                   :entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                   :dispatch {:client {:match {:path "/client"}
                                       :handler (fn [req]
                                                  (try
                                                    (let [resp (client/request req {:url up-url})]
                                                      {:status (:status resp)
                                                       :body (slurp (:body resp))})
                                                    (catch Throwable _
                                                      {:status 504 :body "client-timeout"})))}}}
        loose-cfg (-> tight-cfg
                      (assoc-in [:proxy :first-byte-timeout-ms] 1000)
                      (assoc-in [:proxy :io-timeout-ms] 1000))
        server (busker/start! tight-cfg)]
    (try
      (let [gen-id (get-in @(:busker/state server) [:active :generation-id])]
        (is (= 504 (:status (h2c-get client port "/client")))
            "tight startup :proxy :io-timeout-ms must time out default client/request")
        (is (= :activated (busker/reload! server loose-cfg)))
        (is (= gen-id (get-in @(:busker/state server) [:active :generation-id])))
        (let [r (h2c-get client port "/client")]
          (is (= 200 (:status r)))
          (is (= "slow-ok" (:body r)))))
      (finally
        (busker/stop! server)
        (busker/stop! up-server)))))
