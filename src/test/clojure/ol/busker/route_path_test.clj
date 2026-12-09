(ns ol.busker.route-path-test
  "Static response headers and request counters of routes, on a live server."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.native.route-path :as route-path]
   [ol.busker.protocols :as proto]
   [ol.busker.test-utils :as util]))

(defn- config
  [port dispatch & {:as opts}]
  (merge {:entrypoints {:http {:bind (str "127.0.0.1:" port) :http3? false :tls false}}
          :compress-min-size 10
          :dispatch dispatch}
         opts))

(defn- start!
  [port dispatch & opts]
  (let [server (busker/start! (apply config port dispatch opts))]
    (util/wait-for-curl-ready! :http :h1 port "/__ready")
    server))

(defn- response-heads
  "Returns each response head that curl reads, in order, as `{:status
  :headers}`. `:headers` maps each lower-case name to its values."
  [out]
  (for [block (str/split (str/trim out) #"\r?\n\r?\n")
        :let [[status-line & lines] (str/split-lines block)]]
    {:status (parse-long (second (str/split status-line #" ")))
     :headers (reduce (fn [m line]
                        (let [i (str/index-of line ":")]
                          (update m (str/lower-case (subs line 0 i))
                                  (fnil conj []) (str/trim (subs line (inc i))))))
                      {}
                      (map str/trimr lines))}))

(defn- fetch-heads
  [port path & args]
  (let [result (util/curl :http nil port path
                          :args (into ["-o" "/dev/null" "-D" "-"] args))]
    (is (= 0 (:exit result)) (:err result))
    (response-heads (:out result))))

(defn- fetch-head
  [port path & args]
  (last (apply fetch-heads port path args)))

(def ^:private text
  (apply str (repeat 64 "a")))

(defn- text-response
  [headers]
  {:status 200
   :headers (merge {"content-type" "text/plain"} headers)
   :body text})

(deftest static-headers-test
  (let [port (util/free-port)
        server (start! port
                       {:secure {:match {:path "/secure"}
                                 :handler (fn [_]
                                            (text-response {"x-powered-by" "app"
                                                            "x-frame-options" "SAMEORIGIN"
                                                            "cache-control" "max-age=60"
                                                            "Vary" "origin"}))
                                 :headers {:set {"x-frame-options" "DENY"
                                                 "Cache-Control" "no-store"}
                                           :unset ["x-powered-by"]
                                           :add {"link" ["</a.css>; rel=preload" "</b.js>; rel=preload"]}
                                           :merge {"vary" "cookie"}}}
                        :plain {:handler (fn [_]
                                           (text-response {"x-powered-by" "app"}))}})]
    (try
      (doseq [proto-args [["--http1.1"] ["--http2-prior-knowledge"]]
              compressed? [false true]
              :let [args (cond-> proto-args
                           compressed? (conj "-H" "Accept-Encoding: gzip"))]]
        (testing (str proto-args (when compressed? " gzip"))
          (let [{:keys [status headers]} (apply fetch-head port "/secure" args)]
            (is (= 200 status))
            (is (= ["DENY"] (headers "x-frame-options")))
            (is (= ["no-store"] (headers "cache-control")))
            (is (nil? (headers "x-powered-by")))
            (is (= ["</a.css>; rel=preload" "</b.js>; rel=preload"] (headers "link")))
            (testing "the header commands see the headers that compression sets"
              (is (= (when compressed? ["gzip"]) (headers "content-encoding")))
              (is (= [(if compressed? "origin, accept-encoding, cookie" "origin, cookie")]
                     (headers "vary")))))
          (testing "compressed responses decode to the full body with merged vary"
            (when compressed?
              (let [res (util/curl :http nil port "/secure"
                                   :args (conj proto-args "--compressed"))]
                (is (= 0 (:exit res)) (:err res))
                (is (= text (:out res))))))
          (testing "a route without :headers keeps its response headers"
            (is (= ["app"] ((:headers (apply fetch-head port "/" args)) "x-powered-by"))))))
      (finally
        (busker/stop! server)))))

(deftest static-headers-with-early-hints-test
  (testing "header commands change only the final response, and the route handler sends the 103"
    (let [port (util/free-port)
          server (start! port
                         {:app {:handler (fn [{:ol.busker.request/keys [emitter]}]
                                           (Thread/startVirtualThread
                                            (fn []
                                              (proto/emit! emitter {:status 103
                                                                    :headers {"link" "</app.css>; rel=preload"}})
                                              (proto/flush! emitter)
                                              (proto/emit! emitter {:status 200
                                                                    :headers {"content-type" "text/plain"}})
                                              (proto/emit! emitter "ok" {:end? true})))
                                           {:body emitter})
                                :headers {:set {"x-frame-options" "DENY"}
                                          :add {"link" "</final.css>; rel=preload"}}}})]
      (try
        (let [[hints final] (fetch-heads port "/" "--http2-prior-knowledge")]
          (is (= 103 (:status hints)))
          (is (= ["</app.css>; rel=preload"] ((:headers hints) "link")))
          (is (nil? ((:headers hints) "x-frame-options")))
          (is (= 200 (:status final)))
          (is (= ["DENY"] ((:headers final) "x-frame-options")))
          (is (= ["</final.css>; rel=preload"] ((:headers final) "link"))))
        (finally
          (busker/stop! server))))))

(deftest counter-layout-test
  (testing "the native counters of a route are the ten 8-byte counters that route-metrics reads"
    (is (= 80 (route-path/route-metrics-size)))))

(defn- zero-metrics
  []
  {:requests 0
   :status {:1xx 0 :2xx 0 :3xx 0 :4xx 0 :5xx 0 :other 0}
   :bytes-sent 0
   :req-body-bytes-received 0
   :duration-ns 0})

(defn- await-metrics
  "Waits up to 5 s for `pred` of the route metrics of `server` and returns
  the last metrics. H2O counts a request when it disposes it, which can be
  after the client has read the response."
  [server pred]
  (loop [n 0]
    (let [m (busker/route-metrics server)]
      (if (or (pred m) (<= 100 n))
        m
        (do (Thread/sleep 50)
            (recur (inc n)))))))

(defn- curl!
  [port path & args]
  (let [result (util/curl :http nil port path :args (into ["-o" "/dev/null"] args))]
    (is (= 0 (:exit result)) (:err result))))

(deftest route-metrics-test
  (let [port (util/free-port)
        handler-calls_ (atom 0)
        abort-started (promise)
        abort-release (promise)
        dispatch {:echo {:match {:path "/echo"}
                         :handler (fn [_]
                                    (swap! handler-calls_ inc)
                                    (Thread/sleep 50)
                                    {:status 200 :body "hello"})}
                  :status {:match {:path "/status"}
                           :handler (fn [{:keys [query-string]}]
                                      (swap! handler-calls_ inc)
                                      {:status (parse-long query-string) :body "nope"})}
                  :abort {:match {:path "/abort"}
                          :handler (fn [_]
                                     (swap! handler-calls_ inc)
                                     (deliver abort-started true)
                                     @abort-release
                                     {:status 200 :body "late"})}}
        server (start! port dispatch)]
    (try
      (testing "a new server starts every route at zero"
        (is (= {:echo (zero-metrics) :status (zero-metrics) :abort (zero-metrics)}
               (busker/route-metrics server))))
      (curl! port "/echo" "--http1.1" "--data-binary" "12345678")
      (curl! port "/echo/x" "--http2-prior-knowledge")
      (doseq [status [204 301 404 503]]
        (curl! port (str "/status?" status) "--http1.1"))
      (testing "an exchange that ends before a response head counts as :other"
        (let [client (future (util/curl :http nil port "/abort"
                                        :max-time 1
                                        :args ["--http2-prior-knowledge" "-o" "/dev/null"]))]
          (is (deref abort-started 5000 false))
          @client
          (is (= 1 (get-in (await-metrics server #(and (= 1 (get-in % [:abort :requests]))
                                                       (= 1 (get-in % [:abort :status :other]))
                                                       (pos? (get-in % [:abort :duration-ns]))))
                           [:abort :status :other])))
          (deliver abort-release true)))
      (let [m (await-metrics server #(and (= 2 (get-in % [:echo :requests]))
                                          (= 10 (get-in % [:echo :bytes-sent]))
                                          (= 8 (get-in % [:echo :req-body-bytes-received]))
                                          (pos? (get-in % [:echo :duration-ns]))
                                          (= 4 (get-in % [:status :requests]))
                                          (= 12 (get-in % [:status :bytes-sent]))
                                          (= 1 (get-in % [:abort :status :other]))))]
        (testing "each route counts its requests, statuses and body bytes"
          (is (= {:requests 2
                  :status {:1xx 0 :2xx 2 :3xx 0 :4xx 0 :5xx 0 :other 0}
                  :bytes-sent 10
                  :req-body-bytes-received 8}
                 (dissoc (:echo m) :duration-ns)))
          (is (= {:requests 4
                  :status {:1xx 0 :2xx 1 :3xx 1 :4xx 1 :5xx 1 :other 0}
                  :bytes-sent 12
                  :req-body-bytes-received 0}
                 (dissoc (:status m) :duration-ns)))
          (is (= {:requests 1
                  :status {:1xx 0 :2xx 0 :3xx 0 :4xx 0 :5xx 0 :other 1}
                  :bytes-sent 0
                  :req-body-bytes-received 0}
                 (dissoc (:abort m) :duration-ns))))
        (testing "duration adds the time of each request"
          (is (<= (* 2 50 1000000) (get-in m [:echo :duration-ns])))
          (is (<= (* 900 1000000) (get-in m [:abort :duration-ns]))))
        (testing "only the requests themselves reach the JVM"
          (is (= 7 @handler-calls_))))
      (testing "a reload starts a new generation with new counters"
        (is (= :activated
               (busker/reload! server (config port (assoc dispatch :new {:match {:path "/new"}
                                                                         :handler (fn [_] {:status 200})})))))
        (curl! port "/new" "--http1.1")
        (is (= (-> (zero-metrics) (assoc :requests 1) (assoc-in [:status :2xx] 1))
               (assoc (:new (await-metrics server #(and (= 1 (get-in % [:new :requests]))
                                                        (= 1 (get-in % [:new :status :2xx])))))
                      :duration-ns 0)))
        (is (= (zero-metrics) (:echo (busker/route-metrics server)))))
      (finally
        (deliver abort-release true)
        (busker/stop! server)))
    (testing "a stopped server has no route metrics"
      (is (nil? (busker/route-metrics server))))))
