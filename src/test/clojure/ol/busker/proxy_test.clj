(ns ol.busker.proxy-test
  "A `:proxy` route forwards requests to its targets in C with stock
  `lib/handler/proxy.c`, on every downstream protocol, with no JVM upcall."
  {:clj-kondo/config '{:lint-as {ol.busker.proxy-fixtures/with-servers clojure.core/let}}}
  (:require
   [clojure.edn :as edn]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.generation :as generation]
   [ol.busker.proxy-fixtures :refer [fetch fetch-edn localhost-ca-file proxy-server-config
                                     start-proxy! start-upstream! upstream-url with-servers]]
   [ol.busker.request :as request]
   [ol.busker.test-utils :as util])
  (:import
   [java.io ByteArrayOutputStream InputStream OutputStream]
   [java.net InetAddress ServerSocket Socket]
   [java.nio ByteBuffer]
   [java.nio.charset StandardCharsets]))

(set! *warn-on-reflection* true)

(deftest protocols-and-request-headers-test
  (testing "every downstream protocol reaches the upstream with the route's header commands and the target path"
    (with-servers [up (start-upstream! :a)
                   px (start-proxy!
                       {:dispatch {:api {:proxy {:targets (upstream-url up :path "/base")
                                                 :request-headers {:set {"x-proxy" "busker"}
                                                                   :add {"x-added" "one"}
                                                                   :merge {"x-merged" "b"}
                                                                   :unset ["user-agent"]}}}}})]
      (doseq [protocol [[:http :h1] [:http :h2c] [:https :h1] [:https :h2] [:https :h3]]]
        (testing (str protocol)
          (let [{:keys [id uri query headers]}
                (fetch-edn protocol (:ports px) "/items?q=1"
                           :args ["-H" "x-merged: a"])]
            (is (= :a id))
            (is (= "/base/items" uri))
            (is (= "q=1" query))
            (is (= {"x-proxy" "busker" "x-added" "one" "x-merged" "a, b"}
                   (select-keys headers ["x-proxy" "x-added" "x-merged"])))
            (is (not (contains? headers "user-agent")))
            (is (= "127.0.0.1" (get headers "x-forwarded-for")))))))))

(deftest host-header-test
  (let [host-echo (fn [req]
                    {:status 200
                     :headers {"content-type" "application/edn"}
                     :body (pr-str {:host (:server-name req)
                                    :port (:server-port req)})})]
    (with-servers [up (start-upstream! :a :handler host-echo)
                   px (start-proxy!
                       {:dispatch {:default {:match {:path "/default"}
                                             :proxy {:targets (upstream-url up)}}
                                   :keep {:match {:path "/keep"}
                                          :proxy {:targets (upstream-url up) :host-header :preserve}}
                                   :replace {:match {:path "/replace"}
                                             :proxy {:targets (upstream-url up) :host-header :target}}
                                   :custom {:match {:path "/custom"}
                                            :proxy {:targets (upstream-url up)
                                                    :host-header "tenant-42.upstream.net"}}
                                   :custom-port {:match {:path "/custom-port"}
                                                 :proxy {:targets (upstream-url up)
                                                         :host-header "tenant-42.upstream.net:8443"}}
                                   :custom-ipv6 {:match {:path "/custom-ipv6"}
                                                 :proxy {:targets (upstream-url up)
                                                         :host-header "[::1]:8443"}}}})]
      (testing "the upstream sees the client host by default"
        (is (= "app.example" (:host (fetch-edn [:http :h1] (:ports px) "/default"
                                               :args ["-H" "Host: app.example"])))))
      (testing "the upstream sees the client host with :host-header :preserve"
        (is (= "app.example" (:host (fetch-edn [:http :h1] (:ports px) "/keep"
                                               :args ["-H" "Host: app.example"])))))
      (testing "the upstream sees the target host with :host-header :target"
        (is (= {:host "127.0.0.1" :port (:port up)}
               (fetch-edn [:http :h1] (:ports px) "/replace"
                          :args ["-H" "Host: app.example"]))))
      (testing "the upstream sees the custom authority string"
        (is (= {:host "tenant-42.upstream.net" :port 80}
               (fetch-edn [:http :h1] (:ports px) "/custom"
                          :args ["-H" "Host: app.example"])))
        (is (= {:host "tenant-42.upstream.net" :port 8443}
               (fetch-edn [:http :h1] (:ports px) "/custom-port"
                          :args ["-H" "Host: app.example"])))
        (is (= {:host "::1" :port 8443}
               (fetch-edn [:http :h1] (:ports px) "/custom-ipv6"
                          :args ["-H" "Host: app.example"])))))))

(deftest host-header-in-place-reload-test
  (let [host-echo (fn [req]
                    {:status 200
                     :headers {"content-type" "application/edn"}
                     :body (pr-str {:host (:server-name req)
                                    :port (:server-port req)})})]
    (with-servers [up (start-upstream! :a :handler host-echo)
                   px (start-proxy!
                       {:dispatch {:api {:match {:path "/api"}
                                         :proxy {:targets (upstream-url up)}}}})]
      (let [base-cfg (proxy-server-config (:ports px)
                                          {:dispatch {:api {:match {:path "/api"}
                                                            :proxy {:targets (upstream-url up)}}}})
            server (:server px)
            gen-before (get-in @(:busker/state server) [:active :generation-id])]
        (is (= {:host "app.example" :port 80}
               (fetch-edn [:http :h1] (:ports px) "/api"
                          :args ["-H" "Host: app.example"])))
        (is (= :activated
               (busker/reload! server (assoc-in base-cfg [:dispatch :api :proxy :host-header] :target))))
        (is (= gen-before (get-in @(:busker/state server) [:active :generation-id])))
        (is (= {:host "127.0.0.1" :port (:port up)}
               (fetch-edn [:http :h1] (:ports px) "/api"
                          :args ["-H" "Host: app.example"])))
        (is (= :activated
               (busker/reload! server (assoc-in base-cfg [:dispatch :api :proxy :host-header]
                                                "reloaded.upstream.net:8443"))))
        (is (= gen-before (get-in @(:busker/state server) [:active :generation-id])))
        (is (= {:host "reloaded.upstream.net" :port 8443}
               (fetch-edn [:http :h1] (:ports px) "/api"
                          :args ["-H" "Host: app.example"])))))))

(deftest invalid-client-authority-upload-400-test
  (testing "malformed client Host with streaming upload returns 400 cleanly under :preserve"
    (with-servers [up (start-upstream! :a)
                   px (start-proxy!
                       {:dispatch {:api {:proxy {:targets (upstream-url up)}}}})]
      (with-open [sock (Socket. "127.0.0.1" (int (:http (:ports px))))]
        (.setSoTimeout sock 5000)
        (let [out (.getOutputStream sock)
              in (.getInputStream sock)
              payload (apply str (repeat 4096 "x"))]
          (.write out (.getBytes (str "POST /upload HTTP/1.1\r\n"
                                      "Host: bad:host:99999\r\n"
                                      "Content-Length: " (* 64 (count payload)) "\r\n"
                                      "\r\n"
                                      payload)
                                 StandardCharsets/ISO_8859_1))
          (.flush out)
          (let [resp (String. (.readAllBytes in) StandardCharsets/ISO_8859_1)]
            (is (str/starts-with? resp "HTTP/1.1 400 "))
            (is (str/includes? resp "Invalid Request"))))))))

(deftest first-byte-timeout-test
  (testing "a route answers 502 when the upstream does not answer within :first-byte-timeout-ms"
    (with-servers [up (start-upstream! :slow :handler (fn [_]
                                                        (Thread/sleep 3000)
                                                        {:status 200 :body "late"}))
                   px (start-proxy!
                       {:proxy {:first-byte-timeout-ms 200}
                        :dispatch {:api {:proxy {:targets (upstream-url up)}}}})]
      (let [started (System/nanoTime)
            {:keys [status]} (fetch [:http :h1] (:ports px) "/")
            elapsed-ms (/ (- (System/nanoTime) started) 1e6)]
        (is (= 502 status))
        (is (< elapsed-ms 2500) (str "took " elapsed-ms " ms"))))))

(defn- ids
  "Sends `n` requests one after another and returns the upstream id of each."
  [px n]
  (vec (repeatedly n #(:id (fetch-edn [:http :h1] (:ports px) "/")))))

(deftest balancer-test
  (with-servers [a (start-upstream! :a)
                 b (start-upstream! :b)]
    (testing "round robin alternates between targets"
      (with-servers [px (start-proxy!
                         {:n-workers 1
                          :dispatch {:api {:proxy {:targets [(upstream-url a) (upstream-url b)]
                                                   :keepalive-timeout-ms 0}}}})]
        (is (= [:a :b :a :b] (ids px 4)))))
    (testing "round robin uses the weight of each target"
      (with-servers [px (start-proxy!
                         {:n-workers 1
                          :dispatch {:api {:proxy {:targets [{:url (upstream-url a) :weight 3}
                                                             (upstream-url b)]
                                                   :keepalive-timeout-ms 0}}}})]
        (is (= [:a :a :a :b :a :a :a :b] (ids px 8)))))
    (testing "a target that refuses connections is skipped"
      (let [dead-port (util/free-port)]
        (with-servers [px (start-proxy!
                           {:dispatch {:api {:proxy {:targets [(str "http://127.0.0.1:" dead-port)
                                                               (upstream-url b)]
                                                     :keepalive-timeout-ms 0}}}})]
          (is (= [:b :b :b :b] (ids px 4))))))))

(deftest least-conn-test
  (testing "least-conn sends new requests to the target without an active connection"
    (let [release (promise)
          slow-handler (fn [id]
                         (fn [req]
                           (when (= "/slow" (:uri req)) @release)
                           {:status 200 :body (pr-str {:id id})}))]
      (with-servers [a (start-upstream! :a :handler (slow-handler :a))
                     b (start-upstream! :b :handler (slow-handler :b))
                     px (start-proxy!
                         {:n-workers 1
                          :dispatch {:api {:proxy {:targets [(upstream-url a) (upstream-url b)]
                                                   :balancer :least-conn
                                                   :keepalive-timeout-ms 0}}}})]
        (let [slow (future (fetch-edn [:http :h1] (:ports px) "/slow"))]
          (try
            (Thread/sleep 300)
            (let [fast (ids px 3)]
              (deliver release true)
              (let [busy (:id @slow)]
                (is (= 1 (count (distinct fast))))
                (is (not= busy (first fast)))))
            (finally
              (deliver release true))))))))

(deftest upstream-tls-test
  (with-servers [up (start-upstream! :tls :tls true)]
    (let [url (upstream-url up :scheme "https" :host "localhost")]
      (testing "the default trust store rejects a certificate from an unknown CA"
        (with-servers [px (start-proxy! {:dispatch {:api {:proxy {:targets url}}}})]
          (let [{:keys [status body]} (fetch [:http :h1] (:ports px) "/")]
            (is (= 502 status))
            (is (str/includes? body "certificate") body))))
      (testing "a route trusts the CA of :ca-file, also over several start and stop cycles"
        (dotimes [_ 3]
          (with-servers [px (start-proxy!
                             {:proxy {:tls {:ca-file localhost-ca-file}}
                              :dispatch {:api {:proxy {:targets url}}}})]
            (is (= :tls (:id (fetch-edn [:http :h1] (:ports px) "/"))))
            (is (= :tls (:id (fetch-edn [:https :h2] (:ports px) "/")))))))
      (testing "a trusted CA still rejects a certificate whose identity does not match the target host"
        (let [wrong-host-url (upstream-url up :scheme "https" :host "127.0.0.1")]
          (with-servers [px (start-proxy!
                             {:proxy {:tls {:ca-file localhost-ca-file}}
                              :dispatch {:api {:proxy {:targets wrong-host-url}}}})]
            (let [{:keys [status]} (fetch [:http :h1] (:ports px) "/")]
              (is (= 502 status))))))
      (testing "a route with :verify? false accepts any certificate"
        (with-servers [px (start-proxy!
                           {:dispatch {:api {:proxy {:targets url :tls {:verify? false}}}}})]
          (is (= :tls (:id (fetch-edn [:https :h3] (:ports px) "/")))))))))

;;; Tunnels

(defn- read-head
  "Reads an HTTP/1.1 message head from `in` and returns it as a string."
  ^String [^InputStream in]
  (let [out (ByteArrayOutputStream.)]
    (loop [tail 0]
      (let [b (.read in)]
        (when (neg? b)
          (throw (ex-info "Stream ended inside a message head" {:head (str out)})))
        (.write out b)
        (let [tail (bit-and 0xffffffff (bit-or (bit-shift-left tail 8) b))]
          (if (= tail 0x0d0a0d0a)
            (.toString out StandardCharsets/ISO_8859_1)
            (recur tail)))))))

(defn- write-ascii
  [^OutputStream out ^String s]
  (.write out (.getBytes s StandardCharsets/ISO_8859_1))
  (.flush out))

(defn- echo!
  [^InputStream in ^OutputStream out]
  (let [buf (byte-array 1024)]
    (loop []
      (let [n (.read in buf)]
        (when (pos? n)
          (.write out buf 0 n)
          (.flush out)
          (recur))))))

(defn- serve-tunnel-connection!
  "Answers a CONNECT with 200 and then one plain request through the tunnel,
  a WebSocket upgrade with 101 and an echo, and any other request with 200
  and the body `plain`. Adds each head it reads to `heads`."
  [^Socket socket heads]
  (with-open [socket socket]
    (let [in (.getInputStream socket)
          out (.getOutputStream socket)
          head (read-head in)
          lower (str/lower-case head)]
      (swap! heads conj head)
      (cond
        (str/starts-with? head "CONNECT ")
        (do (write-ascii out "HTTP/1.1 200 OK\r\n\r\n")
            (swap! heads conj (read-head in))
            (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 8\r\nconnection: close\r\n\r\ntunneled"))

        (str/includes? lower "upgrade: websocket")
        (do (write-ascii out (str "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n"
                                  "connection: upgrade\r\n\r\n"))
            (echo! in out))

        :else
        (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nplain")))))

(defn- start-tunnel-upstream!
  "Starts a raw HTTP/1.1 upstream for tunnel tests on virtual threads."
  []
  (let [server (ServerSocket. 0 50 (InetAddress/getByName "127.0.0.1"))
        heads (atom [])]
    (Thread/startVirtualThread
     (fn []
       (try
         (loop []
           (let [socket (.accept server)]
             (Thread/startVirtualThread #(try (serve-tunnel-connection! socket heads)
                                              (catch Exception _ nil)))
             (recur)))
         (catch Exception _ nil))))
    {:server server :port (.getLocalPort server) :heads heads}))

(defn- websocket-h1
  "Sends a WebSocket upgrade over HTTP/1.1 to `port`, then `payload` when the
  upgrade succeeds. Returns `{:head :echo}`."
  [port payload]
  (with-open [socket (Socket. "127.0.0.1" (int port))]
    (.setSoTimeout socket 5000)
    (let [in (.getInputStream socket)
          out (.getOutputStream socket)]
      (write-ascii out (str "GET /ws HTTP/1.1\r\nhost: app.example\r\nconnection: upgrade\r\n"
                            "upgrade: websocket\r\nsec-websocket-version: 13\r\n"
                            "sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"))
      (let [head (read-head in)]
        (if (str/starts-with? head "HTTP/1.1 101")
          (do (write-ascii out payload)
              {:head head
               :echo (String. (.readNBytes in (count payload)) StandardCharsets/ISO_8859_1)})
          {:head head})))))

;; A minimal HTTP/2 client for RFC 8441 extended CONNECT over h2c. It writes
;; header fields as literals without Huffman coding, and reads only the first
;; field of a response block, which H2O always encodes as :status.

(defn- h2-frame
  ^bytes [type flags stream-id ^bytes payload]
  (let [buf (ByteBuffer/allocate (+ 9 (alength payload)))]
    (.put buf (unchecked-byte (bit-shift-right (alength payload) 16)))
    (.putShort buf (unchecked-short (bit-and (alength payload) 0xffff)))
    (.put buf (unchecked-byte type))
    (.put buf (unchecked-byte flags))
    (.putInt buf (int stream-id))
    (.put buf payload)
    (.array buf)))

(defn- hpack-literals
  ^bytes [fields]
  (let [out (ByteArrayOutputStream.)]
    (doseq [[^String k ^String v] fields]
      (.write out 0)
      (doseq [^String s [k v]]
        (let [b (.getBytes s StandardCharsets/ISO_8859_1)]
          (.write out (alength b))
          (.write out b 0 (alength b)))))
    (.toByteArray out)))

(defn- read-h2-frame
  [^InputStream in]
  (let [header (.readNBytes in 9)]
    (when (= 9 (alength header))
      (let [len (bit-or (bit-shift-left (bit-and (aget header 0) 0xff) 16)
                        (bit-shift-left (bit-and (aget header 1) 0xff) 8)
                        (bit-and (aget header 2) 0xff))]
        {:type (bit-and (aget header 3) 0xff)
         :flags (bit-and (aget header 4) 0xff)
         :stream (bit-and (.getInt (ByteBuffer/wrap header 5 4)) 0x7fffffff)
         :payload (.readNBytes in len)}))))

(defn- h2-status
  "Returns the :status that H2O encodes first in a response header block."
  [^bytes block]
  (let [first-byte (bit-and (aget block 0) 0xff)]
    (if (>= first-byte 0x80)
      ({8 200 9 204 10 206 11 304 12 400 13 404 14 500} (bit-and first-byte 0x7f))
      (parse-long (String. block 2 3 StandardCharsets/ISO_8859_1)))))

(defn- websocket-h2
  "Opens a WebSocket over HTTP/2 extended CONNECT on h2c `port`, then sends
  `payload` in a DATA frame when the server answers 200. Returns `{:status
  :echo}`."
  [port payload]
  (with-open [socket (Socket. "127.0.0.1" (int port))]
    (.setSoTimeout socket 5000)
    (let [in (.getInputStream socket)
          out (.getOutputStream socket)
          send! (fn [^bytes b] (.write out b) (.flush out))
          frames (repeatedly #(read-h2-frame in))]
      (send! (.getBytes "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" StandardCharsets/ISO_8859_1))
      (send! (h2-frame 4 0 0 (byte-array 0)))
      (send! (h2-frame 4 1 0 (byte-array 0)))
      (send! (h2-frame 1 4 1 (hpack-literals [[":method" "CONNECT"] [":protocol" "websocket"]
                                              [":scheme" "http"] [":path" "/ws"]
                                              [":authority" "app.example"]
                                              ["sec-websocket-version" "13"]])))
      (let [headers (first (filter #(and (= 1 (:type %)) (= 1 (:stream %))) frames))
            status (h2-status (:payload headers))]
        (if (= 200 status)
          (do (send! (h2-frame 0 0 1 (.getBytes ^String payload StandardCharsets/ISO_8859_1)))
              {:status status
               :echo (->> frames
                          (filter #(and (= 0 (:type %)) (= 1 (:stream %))))
                          first
                          :payload
                          (#(String. ^bytes % StandardCharsets/ISO_8859_1)))})
          {:status status})))))

(defn- tunnel-route
  [up tunnel?]
  {:dispatch {:api {:proxy {:targets (upstream-url up) :tunnel? tunnel?}}}})

(deftest websocket-tunnel-test
  (with-servers [up (start-tunnel-upstream!)]
    (testing "with :tunnel? true"
      (with-servers [px (start-proxy! (tunnel-route up true))]
        (let [port (get-in px [:ports :http])]
          (testing "an HTTP/1.1 WebSocket upgrade reaches the upstream and echoes"
            (let [{:keys [head echo]} (websocket-h1 port "ping")]
              (is (str/starts-with? head "HTTP/1.1 101") head)
              (is (= "ping" echo))))
          (testing "an HTTP/2 extended CONNECT reaches the upstream as an upgrade and echoes"
            (is (= {:status 200 :echo "pong"} (websocket-h2 port "pong")))))))
    (testing "with :tunnel? false"
      (with-servers [px (start-proxy! (tunnel-route up false))]
        (let [port (get-in px [:ports :http])]
          (testing "an HTTP/1.1 upgrade reaches the upstream as a plain request"
            (reset! (:heads up) [])
            (let [{:keys [head echo]} (websocket-h1 port "ping")]
              (is (str/starts-with? head "HTTP/1.1 200") head)
              (is (nil? echo))
              (is (not (str/includes? (str/lower-case (first @(:heads up))) "upgrade: websocket")))))
          (testing "an HTTP/2 extended CONNECT is refused"
            (is (= {:status 403} (websocket-h2 port "pong")))))))))

(defn- connect-through
  "Asks curl to fetch a URL through the proxy at `proxy-url` with CONNECT."
  [proxy-url & args]
  (util/curl :http nil nil "/"
             :host "target.example"
             :max-time 5
             :args (into ["-S" "-p" "--proxy" proxy-url "--proxy-insecure" "-w" "\n%{http_code}"] args)))

(deftest connect-tunnel-test
  (with-servers [up (start-tunnel-upstream!)]
    (testing "with :tunnel? true, CONNECT over HTTP/1.1 and HTTP/2 opens a tunnel to the target"
      (with-servers [px (start-proxy! (tunnel-route up true))]
        (let [{:keys [http https]} (:ports px)]
          (doseq [result [(connect-through (str "http://127.0.0.1:" http))
                          (connect-through (str "https://localhost.examp1e.net:" https)
                                           "--proxy-http2"
                                           "--resolve" (str "localhost.examp1e.net:" https ":127.0.0.1"))]]
            (is (= 0 (:exit result)) (:err result))
            (is (= "tunneled\n200" (:out result)))))))
    (testing "with :tunnel? false, CONNECT is refused"
      (with-servers [px (start-proxy! (tunnel-route up false))]
        (let [result (connect-through (str "http://127.0.0.1:" (get-in px [:ports :http])))]
          (is (not= "tunneled\n200" (:out result)))
          (is (str/includes? (:err result) "405") (:err result)))))))

(deftest no-request-upcall-test
  (testing "requests on reused connections to a :proxy route make no request upcall"
    (let [upcalls (atom 0)
          on-request request/on-request]
      (with-redefs [request/on-request (fn [& args]
                                         (swap! upcalls inc)
                                         (apply on-request args))]
        (with-servers [up (start-tunnel-upstream!)]
          (with-servers [px (start-proxy!
                             {:dispatch {:api {:proxy {:targets (upstream-url up)}}
                                         :app {:match {:path "/app"}
                                               :handler (fn [_] {:status 200 :body "app"})}}})]
            (doseq [[scheme proto] [[:http :h1] [:https :h2] [:https :h3]]]
              (let [port (get (:ports px) scheme)
                    url (str (name scheme) "://localhost.examp1e.net:" port "/")
                    result (util/curl scheme proto port "/"
                                      :host "localhost.examp1e.net"
                                      :args ["--resolve" (str "localhost.examp1e.net:" port ":127.0.0.1")
                                             "-w" "%{num_connects}\n"
                                             url url])]
                (is (= 0 (:exit result)) (:err result))
                (is (= "plain1\nplain0\nplain0\n" (:out result))
                    "curl makes one connection for three requests")))
            (is (= 0 @upcalls))
            (testing "while a :handler route on the same server makes one"
              (fetch [:http :h1] (:ports px) "/app")
              (is (= 1 @upcalls)))))))))

(deftest proxy-headers-and-metrics-test
  (testing "a :proxy route applies static :headers and updates native route-metrics with zero JVM upcalls"
    (with-servers [up (start-upstream! :a)
                   px (start-proxy!
                       {:dispatch {:api {:proxy {:targets (upstream-url up)}
                                         :headers {:set {"x-edge" "busker"}}}}})]
      (let [port (get-in px [:ports :http])
            res (util/curl :http :h1 port "/" :args ["-i"])]
        (is (= 0 (:exit res)) (:err res))
        (is (str/includes? (str/lower-case (:out res)) "x-edge: busker"))
        (let [metrics (loop [n 0]
                        (let [m (busker/route-metrics (:server px))]
                          (if (or (= 1 (get-in m [:api :status :2xx])) (<= 100 n))
                            m
                            (do (Thread/sleep 50)
                                (recur (inc n))))))]
          (is (= 1 (get-in metrics [:api :requests])))
          (is (= 1 (get-in metrics [:api :status :2xx])))
          (is (pos? (get-in metrics [:api :bytes-sent]))))))))

;;; Reload

(defn- status-codes
  "Requests each of `paths` from the proxy at `ports` in one curl run over
  `[scheme proto]`, and returns the status code of each, 0 when the request
  ended with no response."
  [[scheme proto] ports paths max-time]
  (let [port (ports scheme)
        host (if (= :https scheme) "localhost.examp1e.net" "127.0.0.1")
        more (for [path (butlast paths)] (str (name scheme) "://" host ":" port path))
        result (util/curl scheme proto port (last paths)
                          :max-time max-time
                          :args (concat (mapcat (fn [_] ["-o" "/dev/null"]) paths)
                                        ["-w" "%{http_code}\n"]
                                        more))]
    (mapv parse-long (str/split-lines (:out result)))))

(defn- open-tunnel!
  "Opens a WebSocket tunnel through the proxy on `port` and returns its
  socket, or nil when the upgrade fails."
  ^Socket [port]
  (let [socket (Socket. "127.0.0.1" (int port))]
    (.setSoTimeout socket 5000)
    (write-ascii (.getOutputStream socket)
                 (str "GET /ws HTTP/1.1\r\nhost: app.example\r\nconnection: upgrade\r\n"
                      "upgrade: websocket\r\nsec-websocket-version: 13\r\n"
                      "sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"))
    (if (str/starts-with? (read-head (.getInputStream socket)) "HTTP/1.1 101")
      socket
      (do (.close socket) nil))))

(defn- echo-through
  "Sends `payload` through the tunnel `socket` and returns what comes back."
  [^Socket socket ^String payload]
  (write-ascii (.getOutputStream socket) payload)
  (String. (.readNBytes (.getInputStream socket) (count payload)) StandardCharsets/ISO_8859_1))

(defn- traffic
  "Calls `f` on another thread until `stop?` holds. Returns a future of the
  result of each call."
  [stop? f]
  (future (loop [results []]
            (if @stop?
              results
              (recur (conj results (f)))))))

(deftest multi-worker-reload-test
  (testing "rapid reloads and a stop of a proxy with four workers, during HTTP and HTTPS traffic, with keepalive upstream pools, open tunnels and cancelled DNS lookups"
    (with-servers [up (start-upstream! :plain)
                   tls-up (start-upstream! :tls :tls true)
                   tunnel-up (start-tunnel-upstream!)]
      (let [ports {:http (util/free-port) :https (util/free-port)}
            config (fn [n]
                     (proxy-server-config
                      ports
                      {:n-workers 4
                       :proxy {:tls {:ca-file localhost-ca-file}}
                       :dispatch {:plain {:match {:path "/plain"}
                                          :proxy {:targets (upstream-url up)
                                                  :request-headers {:set {"x-reload" (str n)}}}}
                                  :tls {:match {:path "/tls"}
                                        :proxy {:targets (upstream-url tls-up :scheme "https" :host "localhost")}}
                                  :named {:match {:path "/named"}
                                          :proxy {:targets (upstream-url up :host "localhost")
                                                  :keepalive-timeout-ms 0}}
                                  :unresolvable {:match {:path "/unresolvable"}
                                                 :proxy {:targets "http://busker-test.invalid:1"}}
                                  :ws {:match {:path "/ws"}
                                       :proxy {:targets (upstream-url tunnel-up) :tunnel? true}}}}))
            kept-before (count @@#'generation/failed-retirements_)
            server (busker/start! (config 0))
            stop? (atom false)]
        (util/wait-for-port-open! "127.0.0.1" (:http ports))
        (util/wait-for-port-open! "127.0.0.1" (:https ports))
        (let [held (open-tunnel! (:http ports))
              loads [(traffic stop? #(status-codes [:http :h1] ports ["/plain" "/plain" "/tls" "/tls"] 10))
                     (traffic stop? #(status-codes [:https :h2] ports ["/plain" "/tls" "/plain" "/tls"] 10))
                     (traffic stop? #(status-codes [:http :h1] ports ["/named" "/unresolvable"] 0.05))
                     (traffic stop? #(status-codes [:http :h1] ports ["/named" "/unresolvable"] 10))
                     (traffic stop? #(with-open [socket (open-tunnel! (:http ports))]
                                       (echo-through socket "ping")))]
              reloads (try
                        (vec (for [n (range 1 11)]
                               (do (Thread/sleep 100)
                                   (busker/reload! server (config n)))))
                        (finally
                          (reset! stop? true)))
              [plain-h1 plain-h2 aborted named tunnels] (mapv deref loads)]
          (is (= (repeat 10 :activated) reloads))
          (testing "the tunnel opened before the reloads still echoes"
            (is (some? held))
            (when held
              (is (= "held" (echo-through held "held")))
              (.close held)))
          (testing "every request to a static upstream succeeds"
            (doseq [codes [plain-h1 plain-h2]]
              (is (seq codes))
              (is (= #{200} (set (flatten codes))))))
          (testing "lookups of a named upstream succeed, or fail with 502 for a name that does not resolve"
            (is (every? (fn [[named unresolvable]] (and (= 200 named) (= 502 unresolvable))) named)))
          (testing "short-timeout lookup requests either complete or abort without breaking reloads"
            (is (seq aborted))
            (is (every? #{0 200 502} (flatten aborted))))
          (is (every? #{"ping"} tunnels))
          (is (seq tunnels))
          (is (nil? (busker/stop! server)))
          (is (= kept-before (count @@#'generation/failed-retirements_))))))))

(defn- raw-http1-edn
  "Sends raw HTTP/1.1 `request-text` to `127.0.0.1:port` and parses the EDN
  response body."
  [port ^String request-text]
  (with-open [socket (Socket. "127.0.0.1" (int port))]
    (.setSoTimeout socket 5000)
    (let [out (.getOutputStream socket)
          in (.getInputStream socket)]
      (.write out (.getBytes request-text StandardCharsets/US_ASCII))
      (.flush out)
      (let [resp (String. (.readAllBytes in) StandardCharsets/UTF_8)
            [_ body] (str/split resp #"\r\n\r\n" 2)]
        (edn/read-string body)))))

(defn- raw-h2c-edn
  "Sends one HTTP/2 prior-knowledge request with `headers` on `port` and parses
  the EDN response body."
  [port headers]
  (with-open [socket (Socket. "127.0.0.1" (int port))]
    (.setSoTimeout socket 5000)
    (let [in (.getInputStream socket)
          out (.getOutputStream socket)
          send! (fn [^bytes b] (.write out b) (.flush out))
          body (ByteArrayOutputStream.)]
      (send! (.getBytes "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" StandardCharsets/ISO_8859_1))
      (send! (h2-frame 4 0 0 (byte-array 0)))
      (send! (h2-frame 1 5 1 (hpack-literals headers)))
      (loop []
        (let [{:keys [type flags stream payload] :as frame} (read-h2-frame in)]
          (assert (some? frame) "HTTP/2 stream ended before END_STREAM")
          (when (and (= 4 type) (zero? (bit-and flags 1)))
            (send! (h2-frame 4 1 0 (byte-array 0))))
          (when (and (= 0 type) (= 1 stream))
            (.write body ^bytes payload))
          (if (and (= 1 stream)
                   (or (= 0 type) (= 1 type))
                   (pos? (bit-and flags 1)))
            (edn/read-string (.toString body StandardCharsets/UTF_8))
            (recur)))))))

(deftest forwarded-headers-untrusted-and-spoofing-test
  (testing "untrusted clients cannot spoof X-Forwarded-* headers or X-Forwarded-Proto via request scheme"
    (with-servers [up (start-upstream! :a)
                   px (start-proxy!
                       {:dispatch {:api {:proxy {:targets (upstream-url up)}}}})]
      (testing "HTTP/1.1, h2c, HTTPS/1.1, HTTP/2, and HTTP/3 strip spoofed headers and use entrypoint TLS"
        (doseq [[scheme :as protocol] [[:http :h1] [:http :h2c] [:https :h1] [:https :h2] [:https :h3]]]
          (let [port ((:ports px) scheme)
                expected-host (if (= :https scheme) "localhost.examp1e.net" "127.0.0.1")
                {:keys [headers]}
                (fetch-edn protocol (:ports px) "/echo"
                           :args ["-H" "X-Forwarded-For: 1.2.3.4"
                                  "-H" "X-Forwarded-For: 5.6.7.8"
                                  "-H" "X-Forwarded-Proto: ftp"
                                  "-H" "X-Forwarded-Host: evil.example"])]
            (is (= "127.0.0.1" (get headers "x-forwarded-for")) (str protocol))
            (is (= (name scheme) (get headers "x-forwarded-proto")) (str protocol))
            (is (= (str expected-host ":" port) (get headers "x-forwarded-host")) (str protocol)))))
      (testing "HTTP/1.1 absolute-form https:// request on a plain entrypoint emits x-forwarded-proto http"
        (let [{:keys [headers]}
              (raw-http1-edn
               (:http (:ports px))
               (str "GET https://spoof.example/echo HTTP/1.1\r\n"
                    "Host: spoof.example\r\n"
                    "X-Forwarded-For: 1.2.3.4\r\n"
                    "X-Forwarded-Proto: https\r\n"
                    "X-Forwarded-Host: evil.example\r\n"
                    "Connection: close\r\n\r\n"))]
          (is (= "127.0.0.1" (get headers "x-forwarded-for")))
          (is (= "http" (get headers "x-forwarded-proto")))
          (is (= "spoof.example" (get headers "x-forwarded-host")))))
      (testing "HTTP/2 :scheme https on a plain entrypoint emits x-forwarded-proto http"
        (let [{:keys [headers]}
              (raw-h2c-edn
               (:http (:ports px))
               [[":method" "GET"]
                [":scheme" "https"]
                [":path" "/echo"]
                [":authority" "spoof.example"]
                ["x-forwarded-for" "1.2.3.4"]
                ["x-forwarded-proto" "https"]
                ["x-forwarded-host" "evil.example"]])]
          (is (= "127.0.0.1" (get headers "x-forwarded-for")))
          (is (= "http" (get headers "x-forwarded-proto")))
          (is (= "spoof.example" (get headers "x-forwarded-host"))))))))

(deftest trusted-proxies-pivot-and-overrides-test
  (testing "two-entrypoint pivot server strips spoofed headers on :public and preserves them on :internal"
    (with-servers [up (start-upstream! :a)]
      (let [pub-port (util/free-port)
            int-port (util/free-port)
            server (busker/start!
                    {:n-workers 2
                     :entrypoints {:public {:bind (str "127.0.0.1:" pub-port)
                                            :tls false
                                            :trusted-proxies []}
                                   :internal {:bind (str "127.0.0.1:" int-port)
                                              :tls false
                                              :trusted-proxies ["127.0.0.1/32"]}}
                     :dispatch {:api {:match {:path "/api"}
                                      :proxy {:targets (upstream-url up)}}
                                :override {:match {:path "/override"}
                                           :proxy {:targets (upstream-url up)
                                                   :request-headers {:set {"x-forwarded-proto" "custom-proto"}
                                                                     :unset ["x-forwarded-host"]}}}}})]
        (try
          (util/wait-for-port-open! "127.0.0.1" pub-port)
          (util/wait-for-port-open! "127.0.0.1" int-port)
          (let [pub-res (fetch-edn [:http :h1] {:http pub-port} "/api"
                                   :args ["-H" "Host: pub.example"
                                          "-H" "X-Forwarded-For: 203.0.113.1"
                                          "-H" "X-Forwarded-Proto: https"
                                          "-H" "X-Forwarded-Host: cdn.example"])
                int-res (fetch-edn [:http :h1] {:http int-port} "/api"
                                   :args ["-H" "Host: internal.example"
                                          "-H" "X-Forwarded-For: 203.0.113.1"
                                          "-H" "X-Forwarded-For: 198.51.100.2"
                                          "-H" "X-Forwarded-Proto: https"
                                          "-H" "X-Forwarded-Host: cdn.example"])
                int-fallback (fetch-edn [:http :h1] {:http int-port} "/api"
                                        :args ["-H" "Host: internal.example"])
                override-res (fetch-edn [:http :h1] {:http pub-port} "/override"
                                        :args ["-H" "Host: pub.example"])]
            (is (= {"x-forwarded-for" "127.0.0.1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "pub.example"}
                   (select-keys (:headers pub-res)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= {"x-forwarded-for" "203.0.113.1, 198.51.100.2, 127.0.0.1"
                    "x-forwarded-proto" "https"
                    "x-forwarded-host" "cdn.example"}
                   (select-keys (:headers int-res)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= {"x-forwarded-for" "127.0.0.1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "internal.example"}
                   (select-keys (:headers int-fallback)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= "custom-proto" (get-in override-res [:headers "x-forwarded-proto"])))
            (is (not (contains? (:headers override-res) "x-forwarded-host"))))
          (finally
            (busker/stop! server)))))))

(deftest trusted-proxies-unix-entrypoint-test
  (testing "Unix domain socket entrypoints respect :trusted-proxies [:unix] and never append a Unix suffix"
    (let [trusted-sock (util/temp-unix-socket-path)
          untrusted-sock (util/temp-unix-socket-path)]
      (with-servers [up (start-upstream! :a)]
        (let [server (busker/start!
                      {:n-workers 2
                       :entrypoints {:trusted {:bind (str "unix:" trusted-sock)
                                               :tls false
                                               :trusted-proxies [:unix]}
                                     :untrusted {:bind (str "unix:" untrusted-sock)
                                                 :tls false
                                                 :trusted-proxies []}}
                       :dispatch {:api {:proxy {:targets (upstream-url up)}}}})]
          (try
            (util/wait-for-curl-ready! :http :h1 nil "/echo" :host "unix.example" :unix-socket trusted-sock)
            (util/wait-for-curl-ready! :http :h1 nil "/echo" :host "unix.example" :unix-socket untrusted-sock)
            (let [curl-unix (fn [sock extra-args]
                              (let [res (util/curl :http :h1 nil "/echo"
                                                   :host "unix.example"
                                                   :unix-socket sock
                                                   :args extra-args)]
                                (is (= 0 (:exit res)) (:err res))
                                (edn/read-string (:out res))))
                  trusted-with-hdrs (curl-unix trusted-sock
                                               ["-H" "X-Forwarded-For: 203.0.113.5"
                                                "-H" "X-Forwarded-Proto: https"
                                                "-H" "X-Forwarded-Host: edge.example"])
                  trusted-empty (curl-unix trusted-sock [])
                  untrusted-spoofed (curl-unix untrusted-sock
                                               ["-H" "X-Forwarded-For: 203.0.113.5"
                                                "-H" "X-Forwarded-Proto: https"
                                                "-H" "X-Forwarded-Host: evil.example"])]
              (is (= {"x-forwarded-for" "203.0.113.5"
                      "x-forwarded-proto" "https"
                      "x-forwarded-host" "edge.example"}
                     (select-keys (:headers trusted-with-hdrs)
                                  ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
              (is (not (contains? (:headers trusted-empty) "x-forwarded-for")))
              (is (= {"x-forwarded-proto" "http"
                      "x-forwarded-host" "unix.example"}
                     (select-keys (:headers trusted-empty)
                                  ["x-forwarded-proto" "x-forwarded-host"])))
              (is (not (contains? (:headers untrusted-spoofed) "x-forwarded-for")))
              (is (= {"x-forwarded-proto" "http"
                      "x-forwarded-host" "unix.example"}
                     (select-keys (:headers untrusted-spoofed)
                                  ["x-forwarded-proto" "x-forwarded-host"]))))
            (finally
              (busker/stop! server))))))))

(deftest trusted-proxies-ipv6-entrypoint-test
  (testing "IPv6 :trusted-proxies rules pack cleanly across FFM and match live ::1 peers"
    (with-servers [up (start-upstream! :a)]
      (let [trusted-port (util/free-port)
            untrusted-port (util/free-port)
            server (busker/start!
                    {:n-workers 2
                     :entrypoints {:trusted {:bind (str "[::1]:" trusted-port)
                                             :tls false
                                             :http3? false
                                             :trusted-proxies ["fd00::/64" "::/64"]}
                                   :untrusted {:bind (str "[::1]:" untrusted-port)
                                               :tls false
                                               :http3? false
                                               :trusted-proxies ["fd00::/64" "::2/128"]}}
                     :dispatch {:api {:proxy {:targets (upstream-url up)}}}})]
        (try
          (is (= 0 (:exit (util/wait-for-curl-ready! :http :h1 trusted-port "/echo" :host "::1"))))
          (is (= 0 (:exit (util/wait-for-curl-ready! :http :h1 untrusted-port "/echo" :host "::1"))))
          (let [curl-v6 (fn [port extra-args]
                          (let [res (util/curl :http :h1 port "/echo"
                                               :host "::1"
                                               :args (into ["-H" "Host: v6.example"] extra-args))]
                            (is (= 0 (:exit res)) (:err res))
                            (edn/read-string (:out res))))
                trusted-res (curl-v6 trusted-port
                                     ["-H" "X-Forwarded-For: 2001:db8::9"
                                      "-H" "X-Forwarded-Proto: https"
                                      "-H" "X-Forwarded-Host: edge.v6.example"])
                untrusted-res (curl-v6 untrusted-port
                                       ["-H" "X-Forwarded-For: 2001:db8::9"
                                        "-H" "X-Forwarded-Proto: https"
                                        "-H" "X-Forwarded-Host: evil.v6.example"])]
            (is (= {"x-forwarded-for" "2001:db8::9, ::1"
                    "x-forwarded-proto" "https"
                    "x-forwarded-host" "edge.v6.example"}
                   (select-keys (:headers trusted-res)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= {"x-forwarded-for" "::1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "v6.example"}
                   (select-keys (:headers untrusted-res)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"]))))
          (finally
            (busker/stop! server)))))))
