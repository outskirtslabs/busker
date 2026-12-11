(ns ol.busker.programmable-proxy-integration-test
  "Map `:dispatch`, static `:proxy` routes, ACME HTTP-01 challenges,
  `ol.busker.proxy/forward` and `ol.busker.client/request` work together on
  one server with several workers, also while it reloads."
  {:clj-kondo/config '{:lint-as {ol.busker.proxy-fixtures/with-servers clojure.core/let}}}
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.client :as client]
   [ol.busker.clave-adapter :as clave-adapter]
   [ol.busker.generation :as generation]
   [ol.busker.proxy :as proxy]
   [ol.busker.proxy-fixtures :refer [fetch-edn pattern-byte pattern-sha256 proxy-server-config
                                     sha256 start-proxy! start-upstream! upstream-url
                                     with-servers]]
   [ol.busker.test-utils :as util]
   [ol.clave.acme.solver.http :as http-solver]
   [ol.clave.automation :as automation])
  (:import
   [java.io File IOException InputStream]
   [java.net ServerSocket]
   [java.security MessageDigest]
   [java.util.concurrent CompletableFuture LinkedBlockingQueue]
   [java.util.concurrent.atomic AtomicReference]))

(set! *warn-on-reflection* true)

;;; Upstreams

(def ^:private big-size (* 1024 1024))

(def ^:private big-body
  (delay (byte-array (map #(unchecked-byte (pattern-byte %)) (range big-size)))))

(defn- edn-response
  [value]
  {:status 200 :headers {"content-type" "application/edn"} :body (pr-str value)})

(defn- digest
  "Returns the length and the hex SHA-256 of what `in` reads."
  [^InputStream in]
  (let [md (MessageDigest/getInstance "SHA-256")
        buf (byte-array 65536)]
    (loop [total 0]
      (let [n (.read in buf)]
        (if (neg? n)
          {:length total :sha256 (format "%064x" (BigInteger. 1 (.digest md)))}
          (do (.update md buf 0 n)
              (recur (+ total n))))))))

(defn- origin-handler
  "Returns the handler of the upstream `id`. It answers by path:

  - `/big`: the first megabyte of pattern bytes, with an `x-upstream-secret`
    header.
  - `/sink`: the EDN of the length and SHA-256 of the request body.
  - `/fail`: 503.
  - `/item`: the EDN of an item of `id`.
  - `/hold`: signals `hold-entered_` and waits for `hold-release_` before
    answering with `{:id id :held true}`.
  - any other path: the EDN of `id`, the URI, the query, the host and the
    request headers."
  [id & {:keys [hold-entered_ hold-release_]}]
  (fn [req]
    (case (:uri req)
      "/big" {:status 200
              :headers {"content-type" "application/octet-stream"
                        "x-upstream-secret" "s3cret"}
              :body @big-body}
      "/sink" (edn-response (digest (or (:body req) (InputStream/nullInputStream))))
      "/fail" {:status 503 :body "busy"}
      "/item" (edn-response {:id id :name "widget"})
      "/hold" (do (when hold-entered_ (deliver hold-entered_ true))
                  (when hold-release_ (deref hold-release_ 15000 :timeout))
                  (edn-response {:id id :held true}))
      (edn-response {:id id
                     :uri (:uri req)
                     :query (:query-string req)
                     :host (:server-name req)
                     :headers (:headers req)}))))

(defn- start-origin!
  [id & opts]
  (start-upstream! id :handler (apply origin-handler id opts)))

(defn- refused-url
  "Returns the URL of a loopback port that refuses connections."
  []
  (let [s (ServerSocket. 0)]
    (.close s)
    (str "http://127.0.0.1:" (.getLocalPort s) "/")))

(defn- pattern-file
  "Returns a temporary file of `n` pattern bytes."
  ^File [^long n]
  (let [file (File/createTempFile "busker-integration" ".bin")]
    (.deleteOnExit file)
    (with-open [out (io/output-stream file)]
      (.write out ^bytes (byte-array (map #(unchecked-byte (pattern-byte %)) (range n)))))
    file))

;;; Requests

(defn- parse-response
  "Parses the output of `curl -i` into the status, the headers in lower case
  and the body. It skips informational heads such as `100 Continue`."
  [^String out]
  (loop [out out]
    (let [split (str/index-of out "\r\n\r\n")
          [status-line & lines] (str/split-lines (subs out 0 split))
          status (parse-long (second (str/split status-line #" ")))
          body (subs out (+ 4 split))]
      (if (< status 200)
        (recur body)
        {:status status
         :headers (into {}
                        (keep #(when-let [[_ k v] (re-find #"^([^:\s]+):\s*(.*?)\s*$" %)]
                                 [(str/lower-case k) v]))
                        lines)
         :body body}))))

(defn- fetch
  "Sends one request over `[scheme proto]` to `path` with `host` as its
  authority. Returns the curl `:exit` and the parsed response."
  [[scheme proto] ports host path & {:keys [args max-time] :or {max-time 20}}]
  (let [{:keys [exit out err]} (util/curl scheme proto (ports scheme) path
                                          :max-time max-time
                                          :args (cond-> ["-i"]
                                                  host (conj "-H" (str "Host: " host))
                                                  true (into args)))]
    (if (zero? exit)
      (assoc (parse-response out) :exit 0)
      {:exit exit :err err})))

(defn- fetch-body-edn
  "Like [[fetch]], and returns the body read as EDN after it checks for 200.
  A map body gets the response headers under `::headers`."
  [protocol ports host path & opts]
  (let [{:keys [status body] :as response} (apply fetch protocol ports host path opts)
        value (edn/read-string body)]
    (is (= 200 status) (pr-str response))
    (cond-> value
      (map? value) (assoc ::headers (:headers response)))))

(defn- eventually
  "Returns the first value of `(f)` that `ok?` accepts within 5 s, or the
  last one."
  [ok? f]
  (loop [n 0]
    (let [v (f)]
      (if (or (ok? v) (>= n 100))
        v
        (do (Thread/sleep 50) (recur (inc n)))))))

(defn- consumption
  "Returns what took the body of the client call response `resp`:
  `:unclaimed`, `:jvm-stream`, `:shortcut` or `:closed`."
  [resp]
  (let [call (.call ^ol.busker.client_call.UpstreamBody (:body resp))]
    (.get ^AtomicReference (:consumption_ call))))

;;; Shared origin

(deftest client-and-forward-to-one-origin-keep-their-paths
  (testing "client/request and an external proxy/forward to the same origin each send the path and query of their URL, in any order"
    (with-servers [client-first (start-upstream! :client-first)
                   forward-first (start-upstream! :forward-first)
                   alternating (start-upstream! :alternating)
                   px (let [ups {"client-first" client-first
                                 "forward-first" forward-first
                                 "alternating" alternating}]
                        (start-proxy!
                         {:n-workers 4
                          :dispatch {:client {:match {:path "/client"}
                                              :handler (fn [req]
                                                         (let [up (ups (:query-string req))
                                                               resp (client/request req {:url (upstream-url up :path "/client/alpha?x=1")})]
                                                           {:status (:status resp)
                                                            :headers {"content-type" "application/edn"}
                                                            :body (slurp (:body resp))}))}
                                     :forward {:match {:path "/forward"}
                                               :handler (fn [req]
                                                          (proxy/forward
                                                           {:url (upstream-url (ups (:query-string req))
                                                                               :path "/forward/beta?y=2")}))}}}))]
      (let [call (fn [protocol kind up]
                   (select-keys (fetch-edn protocol (:ports px) (str "/" (name kind) "?" (name up)))
                                [:id :uri :query]))
            expected {:client {:uri "/client/alpha" :query "x=1"}
                      :forward {:uri "/forward/beta" :query "y=2"}}
            run (fn [up kinds]
                  (vec (for [[i kind] (map-indexed vector kinds)
                             :let [protocol (if (even? i) [:http :h1] [:https :h2])]]
                         [kind (call protocol kind up)])))]
        (doseq [[up kinds] [[:client-first [:client :forward :client :forward]]
                            [:forward-first [:forward :client :forward :client]]
                            [:alternating (take 20 (cycle [:client :forward]))]]]
          (testing (name up)
            (doseq [[kind seen] (run up kinds)]
              (is (= (assoc (expected kind) :id up) seen) (name kind)))))))))

;;; Every feature on one server

(def ^:private challenge-token "pending-token")

(def ^:private key-authorization "pending-token.thumbprint")

(def ^:private challenge-uri (str "/.well-known/acme-challenge/" challenge-token))

(defn- with-pending-challenge
  "Calls `f` while Clave has one pending HTTP-01 challenge and no ACME
  server. Only the calls of Clave to its certificate authority change."
  [f]
  (with-redefs [clave-adapter/initial-cert-wait-timeout-ms 200
                clave-adapter/event-poll-timeout-ms 10
                http-solver/solver (fn [] {:registry (atom {challenge-token key-authorization})})
                automation/create (fn [_] {:id ::system})
                automation/start identity
                automation/manage-domains (fn [_ _] nil)
                automation/subscribe-events (fn [_] (LinkedBlockingQueue.))
                automation/unsubscribe-events (fn [_ _] nil)
                automation/lookup-cert (fn [_ _] nil)
                automation/stop (fn [_] nil)]
    (f)))

(defn- client-handler
  "Answers `/client/<mode>` with calls to the upstreams `a`, `b` and `c`. It
  keeps the client call responses of each mode in `calls_`."
  [{:keys [a b c]} calls_]
  (fn [req]
    (let [call (fn [up path & {:as opts}]
                 (client/request req (merge {:url (upstream-url up :path path)} opts)))]
      (case (:uri req)
        "/client/rewrite"
        (let [resp (call c "/big")]
          (swap! calls_ assoc :rewrite resp)
          (-> resp
              (update :headers dissoc "x-upstream-secret")
              (assoc-in [:headers "x-served-by"] "busker")))

        "/client/upload"
        (let [resp (call c "/sink" :method :post :body (:body req))]
          (swap! calls_ assoc :upload resp)
          (assoc-in resp [:headers "x-served-by"] "busker"))

        "/client/transform"
        (let [resp (call c "/item")]
          (edn-response (assoc (edn/read-string (slurp (:body resp))) :enriched true)))

        "/client/retry"
        (let [attempt (fn [url]
                        (try
                          (let [resp (client/request req {:url url :timeout-ms 5000})]
                            (if (< (:status resp) 500)
                              resp
                              (do (swap! calls_ assoc :failed resp) nil)))
                          (catch IOException _ nil)))]
          (or (attempt (refused-url))
              (attempt (upstream-url a :path "/fail"))
              (attempt (upstream-url b :path "/big"))
              {:status 502 :body "no upstream"}))

        "/client/fan-out"
        (let [calls (mapv (fn [[up path]]
                            (let [result (CompletableFuture.)]
                              (Thread/startVirtualThread
                               #(try
                                  (.complete result (edn/read-string (slurp (:body (call up path)))))
                                  (catch Throwable t (.completeExceptionally result t))))
                              result))
                          [[a "/part/0"] [b "/part/1"] [c "/part/2"]])]
          (edn-response (mapv #(select-keys (.get ^CompletableFuture %) [:id :uri]) calls)))))))

(defn- combined-dispatch
  [{:keys [a b c] :as ups} site-calls_ client-calls_ log]
  {:site {:match {:host "app.example.com"}
          :handler (fn [req]
                     (swap! site-calls_ inc)
                     {:status 200 :body (str "site " (:uri req))})
          :headers {:set {"x-route" "site"}}
          :on-log log}
   :api {:match {:host "app.example.com" :path "/api"}
         :proxy {:targets [(upstream-url a :path "/v1") (upstream-url b :path "/v1")]
                 :keepalive-timeout-ms 0
                 :request-headers {:set {"x-edge" "busker"}}}
         :headers {:set {"x-route" "api"}}
         :on-log log}
   :edge {:match {:host "edge.example.com"}
          :proxy {:targets (upstream-url c)}
          :headers {:set {"x-route" "edge"}}
          :on-log log}
   :pool {:match {:host "pool.internal"}
          :internal? true
          :proxy {:targets [(upstream-url a) (upstream-url b)]
                  :keepalive-timeout-ms 0
                  :preserve-host? true}
          :headers {:set {"x-route" "pool"}}
          :on-log log}
   :ext {:match {:host "bff.example.com" :path "/ext"}
         :handler (fn [req]
                    (proxy/forward {:url (str (upstream-url a) "/v1" (subs (:uri req) 4)
                                              (some->> (:query-string req) (str "?")))
                                    :headers {:set {"x-user" "7"}
                                              :unset ["authorization"]}}))
         :headers {:set {"x-route" "ext"}}
         :on-log log}
   :int {:match {:host "bff.example.com" :path "/int"}
         :handler (fn [req]
                    (proxy/forward {:path (str "/v2" (subs (:uri req) 4))
                                    :host "pool.internal"
                                    :headers {:set {"x-user" "8"}}}))
         :headers {:set {"x-route" "int"}}
         :on-log log}
   :client {:match {:host "bff.example.com" :path "/client"}
            :handler (client-handler ups client-calls_)
            :headers {:set {"x-route" "client"}}
            :on-log log}})

(defn- start-combined!
  "Starts a server with two workers, plain and TLS entrypoints, the managed
  names `app.example.com` and `edge.example.com`, and `dispatch`."
  [dispatch]
  (start-proxy! {:n-workers 2
                 :tls {:certificates {:manage ["app.example.com" "edge.example.com"]}
                       :issuers [{:directory-url "https://acme.example/directory"}]}
                 :proxy {:max-buffer-size 65536}
                 :dispatch dispatch}))

(defn- await-metrics
  [server pred]
  (eventually pred #(busker/route-metrics server)))

(defn- await-events
  [events_ n]
  (eventually #(<= n (count %)) #(deref events_)))

(deftest every-feature-on-one-server
  (with-pending-challenge
    (fn []
      (let [site-calls_ (atom 0)
            client-calls_ (atom {})
            events_ (atom [])
            log #(swap! events_ conj %)
            upload-size (* 4 1024 1024)
            upload (pattern-file upload-size)
            big-sha (pattern-sha256 big-size)]
        (try
          (with-servers [a (start-origin! :a)
                         b (start-origin! :b)
                         c (start-origin! :c)
                         px (start-combined! (combined-dispatch {:a a :b b :c c} site-calls_ client-calls_ log))]
            (let [{:keys [server ports]} px
                  h1 [:http :h1]
                  protocols [[:http :h1] [:https :h2] [:https :h3]]]
              (testing "ACME HTTP-01"
                (let [before (busker/route-metrics server)]
                  (testing "plain HTTP serves the challenge of each managed name beside a catch-all handler and a catch-all proxy"
                    (doseq [host ["app.example.com" "edge.example.com"]]
                      (is (= {:status 200 :body key-authorization}
                             (select-keys (fetch h1 ports host challenge-uri) [:status :body])))
                      (is (= 404 (:status (fetch h1 ports host "/.well-known/acme-challenge/unknown")))))
                    (is (= 0 @site-calls_) "no challenge reached the handler"))
                  (testing "HTTPS sends the challenge path to the routes"
                    (is (= {:status 200 :body (str "site " challenge-uri)}
                           (select-keys (fetch [:https :h2] ports "app.example.com" challenge-uri) [:status :body])))
                    (is (= {:id :c :uri challenge-uri}
                           (select-keys (fetch-body-edn [:https :h2] ports "edge.example.com" challenge-uri)
                                        [:id :uri]))))
                  (testing "route metrics do not count challenges"
                    (let [after (await-metrics server #(= 1 (- (get-in % [:site :requests])
                                                               (get-in before [:site :requests]))))]
                      (is (= 1 (- (get-in after [:site :requests]) (get-in before [:site :requests]))))
                      (is (= 1 (- (get-in after [:edge :requests]) (get-in before [:edge :requests]))))))
                  (testing "and :on-log gets no challenge event"
                    (is (= #{"HTTP/2.0"} (set (map :protocol (await-events events_ 2))))))))

              (testing "static :proxy routes"
                (doseq [protocol protocols]
                  (testing (str protocol)
                    (let [seen (vec (repeatedly 4 #(fetch-body-edn protocol ports "app.example.com" "/api/items?q=1")))]
                      (is (= #{:a :b} (set (map :id seen))) "round robin uses both targets")
                      (doseq [{:keys [uri query] :as edn} seen]
                        (is (= "/v1/items" uri) "the target path replaces the route path")
                        (is (= "q=1" query))
                        (is (= "busker" (get-in edn [:headers "x-edge"])) "upstream request header")
                        (is (= "api" (get-in edn [::headers "x-route"])) "static response header")))
                    (is (= {:id :c :uri "/x"}
                           (select-keys (fetch-body-edn protocol ports "edge.example.com" "/x") [:id :uri]))))))

              (testing "external proxy/forward"
                (doseq [protocol protocols]
                  (let [{:keys [id uri query] :as edn} (fetch-body-edn protocol ports "bff.example.com" "/ext/items?q=2"
                                                                       :args ["-H" "authorization: Bearer t"])]
                    (is (= [:a "/v1/items" "q=2"] [id uri query]) (str protocol))
                    (is (= "7" (get-in edn [:headers "x-user"])))
                    (is (not (contains? (:headers edn) "authorization")))
                    (is (= "ext" (get-in edn [::headers "x-route"]))))))

              (testing "internal proxy/forward to a balanced :proxy route"
                (doseq [protocol protocols]
                  (let [seen (vec (repeatedly 4 #(fetch-body-edn protocol ports "bff.example.com" "/int/items")))]
                    (is (= #{:a :b} (set (map :id seen))) (str protocol))
                    (doseq [edn seen]
                      (is (= ["/v2/items" "pool.internal" "8"]
                             [(:uri edn) (:host edn) (get-in edn [:headers "x-user"])]))
                      (is (= "pool" (get-in edn [::headers "x-route"])) "the :headers of the target route apply")))))

              (testing "client/request"
                (testing "a rewritten head with the body streamed from the shim"
                  (doseq [protocol protocols]
                    (let [{:keys [status headers body]} (fetch protocol ports "bff.example.com" "/client/rewrite")]
                      (is (= [200 "busker" nil "client" big-sha]
                             [status (headers "x-served-by") (headers "x-upstream-secret") (headers "x-route")
                              (sha256 (.getBytes ^String body "ISO-8859-1"))])
                          (str protocol))
                      (is (= :shortcut (consumption (:rewrite @client-calls_)))
                          "no response body byte entered the JVM"))))
                (testing "a streamed upload whose response body goes from the shim"
                  (doseq [protocol [[:http :h1] [:https :h2]]]
                    (is (= {:length upload-size :sha256 (pattern-sha256 upload-size) :x-served-by "busker"}
                           (let [edn (fetch-body-edn protocol ports "bff.example.com" "/client/upload"
                                                     :max-time 60
                                                     :args ["--data-binary" (str "@" upload)])]
                             (-> (select-keys edn [:length :sha256])
                                 (assoc :x-served-by (get-in edn [::headers "x-served-by"])))))
                        (str protocol))
                    (is (= :shortcut (consumption (:upload @client-calls_))))))
                (testing "a transformed body"
                  (is (= {:id :c :name "widget" :enriched true}
                         (dissoc (fetch-body-edn h1 ports "bff.example.com" "/client/transform") ::headers))))
                (testing "a retry after a refused connection and a 503, which closes the unused call"
                  (let [{:keys [status body]} (fetch h1 ports "bff.example.com" "/client/retry")]
                    (is (= [200 big-sha] [status (sha256 (.getBytes ^String body "ISO-8859-1"))]))
                    (is (= :closed (eventually #{:closed} #(consumption (:failed @client-calls_)))))))
                (testing "a fan-out to three upstreams"
                  (is (= [{:id :a :uri "/part/0"} {:id :b :uri "/part/1"} {:id :c :uri "/part/2"}]
                         (fetch-body-edn h1 ports "bff.example.com" "/client/fan-out")))))

              (testing ":on-log and route metrics attribute each request to its final route"
                (let [prior-requests 40
                      _ (await-events events_ prior-requests)
                      before (await-metrics server #(= prior-requests (reduce + (map :requests (vals %)))))
                      requests [["app.example.com" "/hello"]
                                ["app.example.com" "/api/a"]
                                ["edge.example.com" "/e"]
                                ["bff.example.com" "/ext/b?z=1"]
                                ["bff.example.com" "/int/c"]
                                ["bff.example.com" "/client/transform?log=1"]]
                      expected-uris (set (map second requests))]
                  (doseq [[host path] requests]
                    (is (= 200 (:status (fetch h1 ports host path))) path))
                  (let [events (eventually
                                #(= expected-uris (set (keep (fn [e] (expected-uris (:original-uri e))) %)))
                                #(deref events_))
                        tagged (filterv #(expected-uris (:original-uri %)) events)
                        by-route (into {} (map (juxt :route-id identity)) tagged)
                        total-expected (+ prior-requests (count requests))
                        after (await-metrics server #(= total-expected (reduce + (map :requests (vals %)))))
                        delta (fn [id] (- (get-in after [id :requests]) (get-in before [id :requests])))]
                    (is (= (count requests) (count tagged)))
                    (is (= {:site ["/hello" "/hello"]
                            :api ["/api/a" "/v1/a"]
                            :edge ["/e" "/e"]
                            :ext ["/ext/b?z=1" "/v1/b?z=1"]
                            :pool ["/int/c" "/v2/c"]
                            :client ["/client/transform?log=1" "/client/transform?log=1"]}
                           (update-vals by-route (juxt :original-uri :uri))))
                    (is (every? #(= 200 (:status %)) tagged))
                    (testing "upstream byte counts belong to the routes that proxy"
                      (is (every? #(pos? (get-in by-route [% :upstream-bytes-sent])) [:api :edge :ext :pool]))
                      (is (every? #(zero? (get-in by-route [% :upstream-bytes-sent])) [:site :client])))
                    (is (= {:site 1 :api 1 :edge 1 :ext 1 :int 0 :pool 1 :client 1}
                           (into {} (map (juxt identity delta)) [:site :api :edge :ext :int :pool :client]))
                        "the internal forward counts under its target route")
                    (is (= #{:site :api :edge :pool :ext :int :client} (set (keys after)))))))

              (testing "direct external requests to the :internal? true :pool route receive 404"
                (doseq [protocol protocols]
                  (is (= 404 (:status (fetch protocol ports "pool.internal" "/v2/items")))
                      (str protocol))))))
          (finally
            (.delete ^File upload)))))))

;;; Reloads under traffic

(defn- reload-config
  "Returns the config of generation `n`. Odd generations send static and
  external forward traffic to `b`, even ones to `a`. Generation `last-n`
  adds the route `:late`."
  [ports {:keys [a b c]} n last-n]
  (let [target (if (even? n) a b)
        gen {:set {"x-gen" (str n)}}]
    (proxy-server-config
     ports
     {:n-workers 4
      :dispatch (cond-> {:api {:match {:path "/api"}
                               :proxy {:targets (upstream-url target)
                                       :request-headers gen}
                               :headers gen}
                         :pool {:match {:host "pool.internal"}
                                :internal? true
                                :proxy {:targets [(upstream-url a) (upstream-url b)]
                                        :preserve-host? true}
                                :headers gen}
                         :ext {:match {:path "/ext"}
                               :handler (fn [_]
                                          (proxy/forward {:url (str (upstream-url target) "/ext?gen=" n)}))
                               :headers gen}
                         :int {:match {:path "/int"}
                               :handler (fn [_]
                                          (proxy/forward {:path (str "/int?gen=" n) :host "pool.internal"}))
                               :headers gen}
                         :client {:match {:path "/client"}
                                  :handler (fn [req]
                                             (case (:uri req)
                                               "/client/shortcut"
                                               (client/request req {:url (upstream-url c :path "/big")})
                                               "/client/transform"
                                               (let [resp (client/request req {:url (upstream-url c :path "/item")})]
                                                 (edn-response (assoc (edn/read-string (slurp (:body resp))) :gen n)))
                                               "/client/upload"
                                               (client/request req {:url (upstream-url c :path "/sink")
                                                                    :method :post
                                                                    :body (:body req)})
                                               "/client/hold"
                                               (client/request req {:url (upstream-url c :path "/hold")})))
                                  :headers gen}}
                  (= n last-n) (assoc :late {:match {:path "/late"}
                                             :handler (fn [_] {:status 200 :body "late"})}))})))

(defn- traffic
  "Calls `f` on another thread until `stop?` holds. Returns a future of the
  result of each call."
  [stop? f]
  (future (loop [results []]
            (if @stop?
              results
              (recur (conj results (f)))))))

(deftest reloads-under-traffic
  (testing "reloads of a server with four workers keep every proxy, forward and client call working"
    (let [hold-entered_ (promise)
          hold-release_ (promise)]
      (with-servers [a (start-origin! :a)
                     b (start-origin! :b)
                     c (start-origin! :c :hold-entered_ hold-entered_ :hold-release_ hold-release_)]
        (let [ports {:http (util/free-port) :https (util/free-port)}
              last-n 6
              config #(reload-config ports {:a a :b b :c c} % last-n)
              upload-size (* 256 1024)
              upload (pattern-file upload-size)
              upload-digest {:length upload-size :sha256 (pattern-sha256 upload-size)}
              big-sha (pattern-sha256 big-size)
              kept-before (count @@#'generation/failed-retirements_)
              server (busker/start! (config 0))
              stop? (atom false)
              loads_ (atom nil)
              ok? (fn [protocol path pred & args]
                    (let [{:keys [exit status body] :as r} (apply fetch protocol ports nil path args)]
                      (cond
                        (and (zero? exit) (= 200 status) (try (pred body) (catch Exception _ false)))
                        :ok
                        ;; A worker mid-accept during reload answers new Ring requests with 503.
                        (and (zero? exit) (= 503 status))
                        :draining-503
                        :else
                        (select-keys r [:exit :status :err]))))
              edn-ok? (fn [want] #(= want (select-keys (edn/read-string %) (keys want))))]
          (try
            (util/wait-for-port-open! "127.0.0.1" (:http ports))
            (util/wait-for-port-open! "127.0.0.1" (:https ports))
            (testing "an in-flight upstream call completes across reload activation"
              (let [held (future (fetch [:http :h1] ports nil "/client/hold"))]
                (is (true? (deref hold-entered_ 5000 :timeout)) "the request entered the upstream on generation 0")
                (is (= :activated (busker/reload! server (config 1) {:force? true})))
                (is (= "1" (get-in (fetch [:http :h1] ports nil "/api") [:headers "x-gen"]))
                    "new requests land on generation 1 while generation 0 drains")
                (deliver hold-release_ :go)
                (let [{:keys [exit status headers body]} (deref held 10000 :timeout)]
                  (is (= [0 200 "0" {:id :c :held true}]
                         [exit status (headers "x-gen") (edn/read-string body)])))))
            (let [loads {:api (traffic stop? #(ok? [:http :h1] "/api" (fn [body] (#{:a :b} (:id (edn/read-string body))))))
                         :api-h2 (traffic stop? #(ok? [:https :h2] "/api" (fn [body] (#{:a :b} (:id (edn/read-string body))))))
                         :ext (traffic stop? #(ok? [:http :h1] "/ext" (edn-ok? {:uri "/ext"})))
                         :int (traffic stop? #(ok? [:https :h2] "/int" (edn-ok? {:uri "/int" :host "pool.internal"})))
                         :shortcut (traffic stop? #(ok? [:http :h1] "/client/shortcut"
                                                        (fn [body] (= big-sha (sha256 (.getBytes ^String body "ISO-8859-1"))))))
                         :transform (traffic stop? #(ok? [:https :h2] "/client/transform" (edn-ok? {:id :c :name "widget"})))
                         :upload (traffic stop? #(ok? [:http :h1] "/client/upload" (edn-ok? upload-digest)
                                                      :max-time 30 :args ["--data-binary" (str "@" upload)]))}
                  _ (reset! loads_ loads)
                  reloads (try
                            (vec (for [n (range 2 (inc last-n))]
                                   (do (Thread/sleep 150)
                                       (busker/reload! server (config n)))))
                            (finally
                              (reset! stop? true)))
                  results (update-vals loads deref)]
              (is (= (repeat (dec last-n) :activated) reloads))
              (doseq [[kind rs] results]
                (testing (name kind)
                  (is (some #{:ok} rs) (pr-str rs))
                  (if (#{:api :api-h2} kind)
                    (is (every? #{:ok} rs) (pr-str (remove #{:ok} rs)))
                    (is (every? #{:ok :draining-503} rs) (pr-str (remove #{:ok :draining-503} rs)))))))
            (testing "the last generation answers with its targets, headers and routes"
              (let [{:keys [status headers body]} (fetch [:http :h1] ports nil "/api")]
                (is (= [200 (str last-n) :a "/"]
                       (into [status (headers "x-gen")] ((juxt :id :uri) (edn/read-string body))))))
              (is (= {:query (str "gen=" last-n) :host "pool.internal"}
                     (select-keys (edn/read-string (:body (fetch [:http :h1] ports nil "/int"))) [:query :host])))
              (is (= last-n (:gen (edn/read-string (:body (fetch [:http :h1] ports nil "/client/transform"))))))
              (dotimes [_ 3]
                (is (= "late" (:body (fetch [:http :h1] ports nil "/late")))))
              (is (= 3 (get-in (await-metrics server #(= 3 (get-in % [:late :requests]))) [:late :requests]))
                  "the new generation counts its routes from zero"))
            (is (nil? (busker/stop! server)))
            (is (nil? (busker/route-metrics server)))
            (is (= kept-before (count @@#'generation/failed-retirements_)))
            (finally
              (deliver hold-release_ :go)
              (reset! stop? true)
              (doseq [f (vals @loads_)]
                (try (deref f 30000 :timeout) (catch Throwable _ nil)))
              (busker/stop! server)
              (.delete ^File upload))))))))
