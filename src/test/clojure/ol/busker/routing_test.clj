(ns ol.busker.routing-test
  "H2O selects the route of a request by host and longest path prefix, on
  every protocol, before Busker calls a Ring handler."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.test-utils :as util]))

(def ^:private protocols
  "Each `[scheme proto]` with how curl reaches it."
  [[:http :h1] [:http :h2c] [:https :h1] [:https :h2] [:https :h3]])

(defn- route
  [calls_ id]
  {:handler (fn [req]
              (swap! calls_ inc)
              {:status 200
               :body (str (name id) " " (:uri req))})})

(defn- routes
  "Builds a `:dispatch` of `id->route` where each route counts its calls in
  `calls_`."
  [calls_ id->route]
  (into {}
        (map (fn [[id r]] [id (merge (route calls_ id) r)]))
        id->route))

(defn- fetch
  "Sends one request with `host` as the Host header (or `:authority`).
  Returns `[status body]`."
  [[scheme proto] ports host path & {:keys [args]}]
  (let [result (util/curl scheme (if (= :h2c proto) nil proto) (ports scheme) path
                          :max-time 5
                          :args (cond-> ["-H" (str "Host: " host) "-w" "\n%{http_code}"]
                                  (= :h2c proto) (conj "--http2-prior-knowledge")
                                  (seq args) (into args)))
        out (:out result)
        split (str/last-index-of out "\n")]
    (is (= 0 (:exit result)) (str "curl failed: " (:err result)))
    [(parse-long (subs out (inc split))) (subs out 0 split)]))

(defn- start!
  [dispatch]
  (let [ports {:http (util/free-port) :https (util/free-port)}
        server (busker/start!
                (util/with-static-tls
                  {:entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                                 :https {:bind (str "127.0.0.1:" (:https ports))
                                         :http3? true
                                         :tls {:tls-compatibility-mode :modern}}}
                   :dispatch dispatch}))]
    (util/wait-for-curl-ready! :http :h1 (:http ports) "/")
    (util/wait-for-curl-ready! :https :h1 (:https ports) "/")
    (util/wait-for-curl-ready! :https :h3 (:https ports) "/")
    [server ports]))

(deftest host-and-path-routing-test
  (let [calls_ (atom 0)
        [server ports] (start! (routes calls_
                                       {:app {:match {:host "app.example.com"}}
                                        :api {:match {:host "api.example.com"}}
                                        :api-v2 {:match {:host "api.example.com" :path "/v2"}}
                                        :bff {:match {:host "api.example.com" :path "/bff/"}
                                              :entrypoints #{:https}}
                                        :alt {:match {:host "alt.test:8080"}}
                                        :wild {:match {:host "*.example.com"}}
                                        :deep {:match {:host "*.api.example.com"}}}))]
    (try
      (doseq [protocol protocols
              :let [https? (= :https (first protocol))]]
        (testing (str protocol)
          (testing "an exact host wins over a wildcard host"
            (is (= [200 "app /"] (fetch protocol ports "app.example.com" "/")))
            (is (= [200 "app /"] (fetch protocol ports "APP.example.com" "/"))))
          (testing "the longest wildcard suffix wins"
            (is (= [200 "deep /x"] (fetch protocol ports "v1.api.example.com" "/x")))
            (is (= [200 "wild /x"] (fetch protocol ports "www.example.com" "/x"))))
          (testing "the longest path prefix of whole segments wins"
            (is (= [200 "api-v2 /v2"] (fetch protocol ports "api.example.com" "/v2")))
            (is (= [200 "api-v2 /v2/users"] (fetch protocol ports "api.example.com" "/v2/users")))
            (is (= [200 "api /v2x"] (fetch protocol ports "api.example.com" "/v2x"))))
          (testing "a path bound only to the TLS entrypoint splits the host by scheme"
            (is (= (if https? [200 "bff /bff/a"] [200 "api /bff/a"])
                   (fetch protocol ports "api.example.com" "/bff/a"))))
          (testing "a host with a port matches only that port"
            (is (= [200 "alt /"] (fetch protocol ports "alt.test:8080" "/")))
            (is (= 404 (first (fetch protocol ports "alt.test" "/")))))
          (testing "an unknown host gets 404 without a call to a Ring handler"
            (let [before @calls_]
              (is (= 404 (first (fetch protocol ports "unknown.test" "/"))))
              (is (= 404 (first (fetch protocol ports "example.com" "/"))))
              (is (= before @calls_))))))
      (finally
        (busker/stop! server)))))

(deftest catch-all-host-test
  (testing "a * route serves every host that no specific route matches"
    (let [calls_ (atom 0)
          [server ports] (start! (routes calls_
                                         {:app {:match {:host "app.example.com"}}
                                          :any {}
                                          :static {:match {:path "/static"}}}))]
      (try
        (doseq [protocol protocols]
          (testing (str protocol)
            (is (= [200 "app /static"] (fetch protocol ports "app.example.com" "/static")))
            (is (= [200 "any /"] (fetch protocol ports "unknown.test" "/")))
            (is (= [200 "any /"] (fetch protocol ports "unknown.test:1234" "/")))
            (is (= [200 "static /static/a.css"]
                   (fetch protocol ports "unknown.test" "/static/a.css")))))
        (finally
          (busker/stop! server))))))

(deftest reload-route-table-test
  (let [calls_ (atom 0)
        before (routes calls_ {:app {:match {:host "app.example.com"}}})
        [server ports] (start! before)
        config #(util/with-static-tls
                  {:entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                                 :https {:bind (str "127.0.0.1:" (:https ports))
                                         :http3? true
                                         :tls {:tls-compatibility-mode :modern}}}
                   :dispatch %})]
    (try
      (testing "an unchanged config does not start a new generation"
        (is (= :unchanged (busker/reload! server (config before)))))
      (testing "a new route table serves requests after the reload"
        (is (= :activated
               (busker/reload! server
                               (config (routes calls_
                                               {:app {:match {:host "app.example.com"}}
                                                :api {:match {:host "api.example.com"}}
                                                :docs {:match {:host "app.example.com"
                                                               :path "/docs"}}})))))
        (doseq [protocol protocols]
          (testing (str protocol)
            (is (= [200 "api /"] (fetch protocol ports "api.example.com" "/")))
            (is (= [200 "docs /docs"] (fetch protocol ports "app.example.com" "/docs")))
            (is (= [200 "app /"] (fetch protocol ports "app.example.com" "/"))))))
      (finally
        (busker/stop! server)))))

(deftest internal-route-external-rejection-and-reload-test
  (let [calls_ (atom 0)
        events_ (atom [])
        dispatch (fn [internal?]
                   (routes calls_
                           {:public {:match {:host "app.example.com"}}
                            :secret {:match {:host "pool.internal"}
                                     :internal? internal?
                                     :headers {:set {"x-internal" "secret"}}
                                     :on-log #(swap! events_ conj %)}
                            :secret-path {:match {:host "app.example.com" :path "/secret"}
                                          :internal? internal?}}))
        [server ports] (start! (dispatch true))
        config #(util/with-static-tls
                  {:entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                                 :https {:bind (str "127.0.0.1:" (:https ports))
                                         :http3? true
                                         :tls {:tls-compatibility-mode :modern}}}
                   :dispatch %})
        tmp (java.io.File/createTempFile "busker-internal-upload-" ".bin")
        big (java.io.File/createTempFile "busker-internal-big-" ".bin")]
    (try
      (spit tmp (apply str (repeat (* 256 1024) "u")))
      (with-open [out (java.io.FileOutputStream. big)]
        (let [chunk (byte-array (* 1024 1024) (byte 117))]
          (dotimes [_ 18]
            (.write out chunk))))
      (testing "direct external requests to :internal? true routes get 404 without calling the handler"
        (doseq [protocol protocols]
          (testing (str protocol)
            (let [before @calls_]
              (is (= 404 (first (fetch protocol ports "pool.internal" "/items"))))
              (is (= 404 (first (fetch protocol ports "app.example.com" "/secret/items"))))
              (is (= before @calls_))
              (is (= [200 "public /ok"] (fetch protocol ports "app.example.com" "/ok")))))))
      (testing "external POST uploads (including >16 MiB on HTTP/2 and HTTP/3) return 404 immediately without 100 Continue"
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                expect-header ["Expect:" "Expect: 100-continue"]]
          (testing (str protocol " " expect-header)
            (let [before @calls_
                  [scheme proto] protocol
                  res (util/curl scheme proto (ports scheme) "/upload"
                                 :max-time 5
                                 :args ["-H" "Host: pool.internal"
                                        "--data-binary" (str "@" (.getAbsolutePath tmp))
                                        "-H" expect-header
                                        "-i"])]
              (is (= 0 (:exit res)) (:err res))
              (is (str/includes? (:out res) "404"))
              (is (not (re-find #"(?m)^HTTP/\S+\s+100\b" (:out res))))
              (is (= before @calls_)))))
        (doseq [protocol [[:https :h2] [:https :h3]]]
          (testing (str protocol " 18 MiB upload")
            (let [before @calls_]
              (is (= 404 (first (fetch protocol ports "pool.internal" "/big"
                                       :args ["--data-binary" (str "@" (.getAbsolutePath big))
                                              "-H" "Expect:"]))))
              (is (= before @calls_))))))
      (testing "early HTTP/1.1 protocol errors on :internal? true routes do not leak headers, metrics or :on-log"
        (let [before (busker/route-metrics server)]
          (with-open [sock (java.net.Socket. "127.0.0.1" (int (:http ports)))]
            (.setSoTimeout sock 5000)
            (let [out (.getOutputStream sock)
                  req-str (str "POST /upload HTTP/1.1\r\n"
                               "Host: pool.internal\r\n"
                               "Transfer-Encoding: chunked\r\n\r\n"
                               "ZZZ\r\n")]
              (.write out (.getBytes req-str "UTF-8"))
              (.flush out)
              (let [resp (slurp (.getInputStream sock))]
                (is (or (str/starts-with? resp "HTTP/1.1 404")
                        (str/starts-with? resp "HTTP/1.1 400")))
                (is (not (str/includes? (str/lower-case resp) "x-internal"))))))
          (is (= (get-in before [:secret :requests])
                 (get-in (busker/route-metrics server) [:secret :requests])))
          (is (empty? @events_))))
      (testing "reload! toggling :internal? from true to false activates and exposes the routes"
        (is (= :activated (busker/reload! server (config (dispatch false)))))
        (doseq [protocol protocols]
          (testing (str protocol)
            (is (= [200 "secret /items"] (fetch protocol ports "pool.internal" "/items")))
            (is (= [200 "secret-path /secret/items"] (fetch protocol ports "app.example.com" "/secret/items"))))))
      (testing "reload! toggling :internal? from false back to true activates and hides the routes again"
        (is (= :activated (busker/reload! server (config (dispatch true)))))
        (let [before @calls_]
          (doseq [protocol protocols]
            (is (= 404 (first (fetch protocol ports "pool.internal" "/items"))) (str protocol))
            (is (= 404 (first (fetch protocol ports "app.example.com" "/secret/items"))) (str protocol)))
          (is (= before @calls_))))
      (finally
        (.delete tmp)
        (.delete big)
        (busker/stop! server)))))
