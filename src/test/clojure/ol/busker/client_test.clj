(ns ol.busker.client-test
  "`ol.busker.client/request` calls upstream servers from Ring handlers on
  the event loop of their request."
  {:clj-kondo/config '{:lint-as {ol.busker.client-test/with-servers clojure.core/let}}}
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.client :as client]
   [ol.busker.client-call :as client-call]
   [ol.busker.generation :as generation]
   [ol.busker.internal.protocols :as pi]
   [ol.busker.proxy :as proxy]
   [ol.busker.test-utils :as util])
  (:import
   [java.io ByteArrayOutputStream Closeable IOException InputStream InterruptedIOException OutputStream]
   [java.net InetAddress ServerSocket Socket SocketException]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.util.concurrent CompletableFuture ConcurrentLinkedQueue Executors TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong]))

(set! *warn-on-reflection* true)

(def ^:private localhost-cert-dir "src/test/fixtures/certs/localhost")

(def ^:private localhost-ca-file
  (.getAbsolutePath (io/file localhost-cert-dir "chain.pem")))

;;; Servers

(defn- echo-handler
  [req]
  {:status 200
   :headers {"content-type" "application/edn"}
   :body (pr-str {:method (:request-method req)
                  :uri (:uri req)
                  :query (:query-string req)
                  :headers (:headers req)
                  :body (some-> ^InputStream (:body req) slurp)})})

(defn- start-upstream!
  "Starts a Busker upstream with `handler`, on loopback or on the Unix socket
  `:unix`. With `:tls` it serves https as `localhost`."
  [handler & {:keys [tls unix]}]
  (let [port (util/free-port)
        server (busker/start!
                (cond-> {:entrypoints {:up {:bind (if unix
                                                    (str "unix:" unix)
                                                    [(str "127.0.0.1:" port) (str "[::1]:" port)])
                                            :tls (if tls {:tls-compatibility-mode :modern} false)
                                            :http3? false}}
                         :dispatch {:app {:handler handler}}}
                  tls (assoc :tls {:certificates
                                   {:load [{:type :pem
                                            :cert-file (str localhost-cert-dir "/cert.pem")
                                            :key-file (str localhost-cert-dir "/key.pem")}]}})))]
    (cond
      unix (util/wait-for-curl-ready! :http :h1 nil "/" :host "localhost" :unix-socket unix)
      tls (util/wait-for-curl-ready! :https :h1 port "/" :host "localhost")
      :else (util/wait-for-curl-ready! :http :h1 port "/"))
    {:server server :port port}))

(defn- read-head
  "Reads one request head from `in` and, when `drain-body?` is true, skips its
  body. Returns nil at the end of the stream."
  [^InputStream in drain-body?]
  (let [head (ByteArrayOutputStream.)]
    (loop [crlfs 0]
      (let [b (.read in)]
        (when-not (neg? b)
          (.write head b)
          (let [crlfs (long (cond (and (= b 10) (= crlfs 1)) 2
                                  (= b 10) 1
                                  (= b 13) crlfs
                                  :else 0))]
            (if (= 2 crlfs)
              (let [head (.toString head "ISO-8859-1")
                    length (when drain-body?
                             (some->> head (re-find #"(?im)^content-length:\s*(\d+)") second parse-long))]
                (when length (.skipNBytes in length))
                head)
              (recur crlfs))))))))

(defn- start-raw-upstream!
  "Starts a loopback server that calls `(respond head out socket)` with the
  head of each request it reads, until the connection closes. Pass
  `:drain-body? false` to respond as soon as the request head arrives without
  draining its body. Returns the server socket."
  [respond & {:keys [drain-body?] :or {drain-body? true}}]
  (let [server (ServerSocket. 0 128 (InetAddress/getByName "127.0.0.1"))]
    (Thread/startVirtualThread
     (fn []
       (try
         (loop []
           (let [socket (.accept server)]
             (Thread/startVirtualThread
              (fn []
                (try
                  (with-open [socket socket]
                    (let [in (.getInputStream socket)
                          out (.getOutputStream socket)]
                      (loop []
                        (when-let [head (read-head in drain-body?)]
                          (respond head out socket)
                          (when-not (.isClosed socket)
                            (recur))))))
                  (catch IOException _ nil))))
             (recur)))
         (catch SocketException _ nil))))
    server))

(defn- write-ascii [^OutputStream out ^String s]
  (.write out (.getBytes s StandardCharsets/ISO_8859_1))
  (.flush out))

(defn- start-server!
  "Starts the Busker server of the handlers under test. Returns it and its
  port."
  [handler & {:as config}]
  (let [port (util/free-port)
        server (busker/start! (merge {:entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                                      :proxy {:tls {:ca-file localhost-ca-file}}
                                      :dispatch {:app {:handler handler}}}
                                     config))]
    (util/wait-for-port-open! "127.0.0.1" port)
    {:server server :port port}))

(defn- stop-server!
  [{:keys [server] :as x}]
  (cond
    (instance? ServerSocket x) (.close ^ServerSocket x)
    (instance? ServerSocket server) (.close ^ServerSocket server)
    :else (busker/stop! server)))

(defmacro ^:private with-servers
  [bindings & body]
  (if (empty? bindings)
    `(do ~@body)
    (let [[sym form & more] bindings]
      `(let [~sym ~form]
         (try
           (with-servers [~@more] ~@body)
           (finally
             (stop-server! ~sym)))))))

(defn- url
  [port & [path]]
  (str "http://127.0.0.1:" port (or path "/")))

(defn- raw-port [^ServerSocket server]
  (.getLocalPort server))

(defn- fetch
  "GETs `path` from the server under test. Returns `{:status :body}`."
  [{:keys [port]} path & {:keys [max-time args] :or {max-time 20}}]
  (let [{:keys [exit out err]} (util/curl :http :h1 port path
                                          :max-time max-time
                                          :args (into ["-w" "\n%{http_code}"] args))
        split (str/last-index-of out "\n")]
    {:exit exit
     :err err
     :status (parse-long (subs out (inc split)))
     :body (subs out 0 split)}))

(defn- fetch-edn
  [server path]
  (let [{:keys [status body]} (fetch server path)]
    (is (= 200 status) body)
    (edn/read-string body)))

(defn- edn-response [value]
  {:status 200 :headers {"content-type" "application/edn"} :body (pr-str value)})

(defn- failure [^Throwable t]
  {:class (.getSimpleName (class t))
   :message (.getMessage t)
   :data (ex-data t)})

;;; Round trips

(deftest round-trip-test
  (let [unix (util/temp-unix-socket-path)]
    (with-servers [plain (start-upstream! echo-handler)
                   tls (start-upstream! echo-handler :tls true)
                   _socket (start-upstream! echo-handler :unix unix)
                   px (start-server!
                       (fn [req]
                         (let [target (case (:uri req)
                                        "/plain" (url (:port plain) "/items?q=1")
                                        "/tls" (str "https://localhost:" (:port tls) "/items?q=1")
                                        "/unix" (str "http://[unix:" unix "]/items?q=1"))
                               bodies [[:get nil] [:post "hello"]
                                       [:put (.getBytes "bytes" StandardCharsets/UTF_8)]
                                       [:patch nil] [:delete nil]]]
                           (edn-response
                            (vec (for [[method body] bodies]
                                   (let [resp (client/request req {:url target
                                                                   :method method
                                                                   :body body
                                                                   :headers {"x-test" "1"
                                                                             "connection" "close"
                                                                             "host" "ignored.example"}})]
                                     (assoc (edn/read-string (slurp (:body resp)))
                                            :status (:status resp)
                                            :content-type (get-in resp [:headers "content-type"])))))))))]
      (doseq [path ["/plain" "/tls" "/unix"]]
        (testing path
          (let [calls (fetch-edn px path)]
            (is (= [:get :post :put :patch :delete] (map :method calls)))
            (is (every? #(= 200 (:status %)) calls))
            (is (every? #(= "application/edn" (:content-type %)) calls))
            (is (every? #(= "/items" (:uri %)) calls))
            (is (every? #(= "q=1" (:query %)) calls))
            (is (every? #(= "1" (get-in % [:headers "x-test"])) calls))
            (is (not-any? #(= "ignored.example" (get-in % [:headers "host"])) calls))
            (is (= [nil "hello" "bytes" "" nil] (map :body calls)))))))))

(deftest request-framing-test
  (let [heads (atom [])]
    (with-servers [raw (start-raw-upstream! (fn [head out _]
                                              (swap! heads conj head)
                                              (write-ascii out "HTTP/1.1 204 No Content\r\n\r\n")))
                   px (start-server!
                       (fn [req]
                         (doseq [[method body] [[:get nil] [:post "hello"] [:patch nil] [:delete nil]]]
                           (client/request req {:url (url (raw-port raw) "/f?x=1")
                                                :method method
                                                :headers {"Host" "ignored.example"
                                                          "X-Multi" ["a" "b"]
                                                          "TE" "trailers"}
                                                :body body}))
                         {:status 204}))]
      (is (= 204 (:status (fetch px "/"))))
      (let [lines (mapv #(set (str/split-lines (str/lower-case %))) @heads)
            port (raw-port raw)]
        (is (= ["get /f?x=1 http/1.1" "post /f?x=1 http/1.1" "patch /f?x=1 http/1.1" "delete /f?x=1 http/1.1"]
               (mapv #(first (str/split-lines (str/lower-case %))) @heads)))
        (testing "the URL's authority is the host, and the other headers pass"
          (is (every? #(contains? % (str "host: 127.0.0.1:" port)) lines))
          (is (every? #(and (contains? % "x-multi: a") (contains? % "x-multi: b")) lines))
          (is (not-any? #(contains? % "te: trailers") lines)))
        (testing "a body, or a method that expects one, gets a content-length"
          (is (= [nil "content-length: 5" "content-length: 0" nil]
                 (mapv (fn [l] (some #(when (str/starts-with? % "content-length") %) l)) lines))))))))

(deftest response-head-test
  (with-servers [raw (start-raw-upstream!
                      (fn [head out _]
                        (if (str/starts-with? head "GET /upgrade")
                          (write-ascii out (str "HTTP/1.1 101 Switching Protocols\r\n"
                                                "upgrade: websocket\r\nconnection: upgrade\r\n\r\n"))
                          (write-ascii out (str "HTTP/1.1 201 Created\r\n"
                                                "set-cookie: a=1\r\n"
                                                "set-cookie: b=2\r\n"
                                                "connection: x-drop, keep-alive\r\n"
                                                "keep-alive: timeout=5\r\n"
                                                "x-drop: gone\r\n"
                                                "x-keep: yes\r\n"
                                                "content-length: 4\r\n\r\nbody")))))
                 px (start-server!
                     (fn [req]
                       (if (= "/upgrade" (:uri req))
                         (edn-response (try
                                         (client/request req {:url (url (raw-port raw) "/upgrade")})
                                         (catch Exception e (failure e))))
                         (let [resp (client/request req {:url (url (raw-port raw) "/")})]
                           (edn-response {:status (:status resp)
                                          :headers (:headers resp)
                                          :content-length (client-call/content-length (:body resp))
                                          :body (slurp (:body resp))})))))]
    (testing "repeated headers stay, hop-by-hop headers and the ones Connection names go"
      (is (= {:status 201
              :headers {"set-cookie" ["a=1" "b=2"] "x-keep" "yes"}
              :content-length 4
              :body "body"}
             (fetch-edn px "/"))))
    (testing "an unsolicited 101 fails the call"
      (let [{:keys [class message]} (fetch-edn px "/upgrade")]
        (is (= "IOException" class))
        (is (str/includes? message "101") message)))))

(deftest passthrough-and-invalid-options-test
  (with-servers [up (start-upstream! (fn [_] {:status 203
                                              :headers {"x-up" "1"}
                                              :body "from upstream"}))
                 px (start-server!
                     (fn [req]
                       (case (:uri req)
                         "/pass" (client/request req {:url (url (:port up))})
                         "/invalid" (edn-response
                                     (vec (for [opts [{:url nil}
                                                      {:url "ftp://example.com/"}
                                                      {:url "http://127.0.0.1:1/" :method "BAD METHOD"}
                                                      {:url "http://127.0.0.1:1/" :headers {"x" "a\r\nb"}}
                                                      {:url "http://127.0.0.1:1/" :body 42}
                                                      {:url "http://127.0.0.1:1/" :timeout-ms -1}]]
                                            (try (client/request req opts) :no-error
                                                 (catch Exception e (:ol.busker.client/error (ex-data e))))))))))]
    (testing "a handler returns the upstream response to its client"
      (let [{:keys [status body]} (fetch px "/pass")]
        (is (= 203 status))
        (is (= "from upstream" body))))
    (testing "invalid options throw ex-info"
      (is (= [:invalid-option :url-invalid :invalid-option :invalid-option :invalid-option :invalid-option]
             (fetch-edn px "/invalid"))))))

;;; Fan-out and retries

(deftest fan-out-and-retry-test
  (with-servers [up (start-upstream! (fn [req]
                                       (if (= "/fail" (:uri req))
                                         {:status 503 :body "busy"}
                                         (do (Thread/sleep 200)
                                             {:status 200 :body (:uri req)}))))
                 px (start-server!
                     (fn [req]
                       (case (:uri req)
                         "/fan-out"
                         (let [started (System/nanoTime)
                               calls (mapv (fn [i]
                                             (let [result (CompletableFuture.)]
                                               (Thread/startVirtualThread
                                                #(try
                                                   (.complete result
                                                              (slurp (:body (client/request req {:url (url (:port up) (str "/" i))}))))
                                                   (catch Throwable t (.completeExceptionally result t))))
                                               result))
                                           (range 4))
                               bodies (mapv #(.get ^CompletableFuture %) calls)]
                           (edn-response {:bodies bodies
                                          :elapsed-ms (quot (- (System/nanoTime) started) 1000000)}))

                         "/retry"
                         (let [refused (let [s (ServerSocket. 0)] (.close s) (.getLocalPort s))
                               attempt (fn [target]
                                         (try
                                           (let [resp (client/request req {:url target})]
                                             (if (< (:status resp) 500)
                                               resp
                                               (do (.close ^Closeable (:body resp)) nil)))
                                           (catch IOException _ nil)))]
                           (or (attempt (url refused))
                               (attempt (url (:port up) "/fail"))
                               (attempt (url (:port up) "/ok"))
                               {:status 502 :body "no upstream"})))))]
    (testing "four calls of one handler run at once"
      (let [{:keys [bodies elapsed-ms]} (fetch-edn px "/fan-out")]
        (is (= ["/0" "/1" "/2" "/3"] bodies))
        (is (< elapsed-ms 700) (str elapsed-ms " ms"))))
    (testing "a handler tries the next upstream after a refused connection and a 503"
      (let [{:keys [status body]} (fetch px "/retry")]
        (is (= 200 status))
        (is (= "/ok" body))))))

(deftest fan-out-cap-test
  (with-servers [up (start-upstream! (fn [_] {:status 200 :body "x"}))
                 px (start-server!
                     (fn [req]
                       (let [held (vec (repeatedly client-call/max-calls-per-request
                                                   #(client/request req {:url (url (:port up))})))
                             over (try (client/request req {:url (url (:port up))}) :no-error
                                       (catch Exception e (ex-data e)))
                             _ (run! #(.close ^Closeable (:body %)) held)
                             after (:status (client/request req {:url (url (:port up))}))]
                         (edn-response {:held (count held) :over over :after after}))))]
    (is (= {:held client-call/max-calls-per-request
            :over {:ol.busker.client/error :too-many-calls
                   :scope :request
                   :max client-call/max-calls-per-request}
            :after 200}
           (fetch-edn px "/")))))

;;; Bodies

(defn- pattern-byte ^long [^long i]
  (+ 97 (mod i 26)))

(defn- write-pattern!
  "Writes `n` pattern bytes to `out` and counts them in `written`."
  [^OutputStream out ^long n ^AtomicLong written]
  (let [chunk (byte-array 65536)]
    (loop [sent 0]
      (when (< sent n)
        (let [len (int (min 65536 (- n sent)))]
          (dotimes [i len]
            (aset chunk i (unchecked-byte (pattern-byte (+ sent i)))))
          (.write out chunk 0 len)
          (.addAndGet written len)
          (recur (+ sent len)))))
    (.flush out)))

(defn- sha256 ^String [^bytes bytes]
  (format "%064x" (BigInteger. 1 (.digest (MessageDigest/getInstance "SHA-256") bytes))))

(defn- pattern-sha256 [n]
  (sha256 (byte-array (map #(unchecked-byte (pattern-byte %)) (range n)))))

(deftest streaming-body-test
  (let [big (* 64 1024 1024)
        written (AtomicLong.)]
    (with-servers [raw (start-raw-upstream!
                        (fn [head out _]
                          (let [n (if (str/starts-with? head "GET /big") big 300000)]
                            (write-ascii out (str "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: " n "\r\n\r\n"))
                            (write-pattern! out n (if (= n big) written (AtomicLong.))))))
                   px (start-server!
                       (fn [req]
                         (case (:uri req)
                           "/pass" (client/request req {:url (url (raw-port raw) "/small")})
                           "/paused"
                           (let [resp (client/request req {:url (url (raw-port raw) "/big")})
                                 ^InputStream body (:body resp)
                                 first-byte (.read body)]
                             (Thread/sleep 500)
                             (let [while-paused (.get written)
                                   remaining (with-open [out (OutputStream/nullOutputStream)]
                                               (.transferTo body out))]
                               (edn-response {:first-byte first-byte
                                              :while-paused while-paused
                                              :total (inc remaining)
                                              :end (.read body)})))))
                       :proxy {:max-buffer-size 65536})]
      (testing "a returned upstream body streams to the client"
        (let [{:keys [status body]} (fetch px "/pass")]
          (is (= 200 status))
          (is (= (pattern-sha256 300000)
                 (sha256 (.getBytes ^String body StandardCharsets/ISO_8859_1))))))
      (testing "the upstream stops sending while the handler does not read"
        (let [{:keys [first-byte while-paused total end]} (fetch-edn px "/paused")]
          (is (= 97 first-byte))
          (is (< while-paused (quot big 2)) (str while-paused " bytes written while paused"))
          (is (= big total))
          (is (= -1 end)))))))

;;; Deadlines, failures and cancellation

(deftest timeout-test
  (with-servers [silent (start-raw-upstream! (fn [_ _ ^Socket socket]
                                               (Thread/sleep 5000)
                                               (.close socket)))
                 up (let [body (byte-array (* 8 1024 1024) (byte 120))]
                      (start-upstream! (fn [_] {:status 200 :body body})))
                 px (start-server!
                     (fn [req]
                       (case (:uri req)
                         "/head"
                         (let [started (System/nanoTime)
                               other (CompletableFuture.)]
                           (Thread/startVirtualThread
                            #(try (.complete other (:status (client/request req {:url (url (:port up))})))
                                  (catch Throwable t (.completeExceptionally other t))))
                           (edn-response
                            {:silent (try (client/request req {:url (url (raw-port silent)) :timeout-ms 200})
                                          :no-error
                                          (catch IOException e (.getMessage e)))
                             :elapsed-ms (quot (- (System/nanoTime) started) 1000000)
                             :other (.get other)}))

                         "/paused"
                         (let [resp (client/request req {:url (url (:port up)) :timeout-ms 200})]
                           (Thread/sleep 600)
                           (edn-response (try (count (slurp (:body resp)))
                                              (catch IOException e (.getMessage e)))))))
                     :n-workers 1
                     :proxy {:max-buffer-size 65536})]
    (testing "a call fails at its deadline, and another call of the worker answers"
      (let [{:keys [silent elapsed-ms other]} (fetch-edn px "/head")]
        (is (str/includes? silent "timed out") silent)
        (is (< elapsed-ms 2000))
        (is (= 200 other))))
    (testing "a reader that pauses longer than the deadline fails"
      (let [result (fetch-edn px "/paused")]
        (is (and (string? result) (str/includes? result "timed out")) (pr-str result))))))

(deftest close-and-cancel-test
  (let [handler-result (promise)
        closed-upstream (promise)
        closed-silent (promise)]
    (with-servers [silent (start-raw-upstream! (fn [_ _ ^Socket socket]
                                                 (try
                                                   (.read (.getInputStream socket))
                                                   (finally (deliver closed-silent true)))))
                   streaming (start-raw-upstream!
                              (fn [_ out ^Socket socket]
                                (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 100000000\r\n\r\n")
                                (try (write-pattern! out 100000000 (AtomicLong.))
                                     (catch IOException _ (deliver closed-upstream :streaming))
                                     (finally (.close socket)))))
                   px (start-server!
                       (fn [req]
                         (case (:uri req)
                           "/close"
                           (let [resp (client/request req {:url (url (raw-port streaming))})
                                 ^InputStream body (:body resp)
                                 first-byte (.read body)]
                             (.close body)
                             (edn-response {:first-byte first-byte
                                            :after-close (try (.read body) (catch IOException e (.getMessage e)))
                                            :upstream (deref closed-upstream 5000 :open)}))

                           "/disconnect"
                           (do (deliver handler-result
                                        (try (client/request req {:url (url (raw-port silent)) :timeout-ms 0})
                                             :no-error
                                             (catch IOException e (.getMessage e))))
                               {:status 200})

                           "/refused"
                           (let [port (let [s (ServerSocket. 0)] (.close s) (.getLocalPort s))]
                             (try (client/request req {:url (url port)})
                                  (catch IOException e {:status 502 :body (.getMessage e)}))))))]
      (testing "closing the body cancels the call and its upstream connection"
        (let [{:keys [first-byte after-close upstream]} (fetch-edn px "/close")]
          (is (= 97 first-byte))
          (is (= "Stream closed" after-close))
          (is (= :streaming upstream))))
      (testing "a refused connection throws"
        (let [{:keys [status body]} (fetch px "/refused")]
          (is (= 502 status))
          (is (str/includes? body "failed") body)))
      (testing "a client that disconnects cancels the call of its handler"
        (let [{:keys [exit]} (fetch px "/disconnect" :max-time 0.5
                                    :args ["--http2-prior-knowledge"])]
          (is (not= 0 exit)))
        (let [result (deref handler-result 5000 :hung)]
          (is (and (string? result) (str/includes? result "request ended")) (pr-str result)))
        (is (true? (deref closed-silent 5000 :open)))))))

(deftest worker-cap-test
  (testing "a worker refuses a call over its limit before it touches native code"
    (let [registry (client-call/->Registry (java.util.HashMap.) (java.util.HashMap.)
                                           (java.util.ArrayList.) (ConcurrentLinkedQueue.)
                                           (AtomicLong.) nil)]
      (dotimes [i client-call/max-calls-per-worker]
        (.put ^java.util.HashMap (:calls registry) i :held))
      (let [call (client-call/new-call nil registry 1 1 {:url "http://127.0.0.1:1/"})]
        (client-call/start! registry call (java.lang.foreign.MemorySegment/ofAddress 8))
        (is (= {:ol.busker.client/error :too-many-calls
                :scope :worker
                :max client-call/max-calls-per-worker}
               (try @(:head call) nil
                    (catch java.util.concurrent.ExecutionException e (ex-data (.getCause e))))))))))

(deftest request-connection-and-proxy-header-filtering-test
  (with-servers [up (start-upstream! echo-handler)
                 raw-up (start-raw-upstream!
                         (fn [_ out ^Socket socket]
                           (write-ascii out
                                        (str "HTTP/1.1 200 OK\r\n"
                                             "Proxy-Authenticate: Basic realm=\"up\"\r\n"
                                             "X-Visible: yes\r\n"
                                             "Content-Length: 2\r\n\r\nok"))
                           (.close socket)))
                 px (start-server!
                     (fn [req]
                       (case (:uri req)
                         "/req"
                         (let [resp (client/request
                                     req
                                     {:url (url (:port up) "/echo")
                                      :headers {"Connection" "keep-alive, X-Hop, X-Custom"
                                                "X-Hop" "drop-me"
                                                "X-Custom" "drop-me-too"
                                                "Proxy-Authorization" "Basic c2VjcmV0"
                                                "Proxy-Authenticate" "Basic"
                                                "X-Keep" "ok"}})]
                           {:status 200 :body (slurp (:body resp))})

                         "/resp"
                         (let [resp (client/request req {:url (url (raw-port raw-up) "/")})]
                           (edn-response {:headers (:headers resp)
                                          :body (slurp (:body resp))})))))]
    (testing "request headers listed in Connection and proxy auth headers are dropped"
      (let [{:keys [headers]} (fetch-edn px "/req")]
        (is (= "ok" (get headers "x-keep")))
        (doseq [h ["connection" "keep-alive" "x-hop" "x-custom"
                   "proxy-authorization" "proxy-authenticate"]]
          (is (not (contains? headers h)) (str "expected header dropped: " h)))))
    (testing "response proxy-authenticate header is dropped"
      (let [{:keys [headers body]} (fetch-edn px "/resp")]
        (is (= "ok" body))
        (is (= "yes" (get headers "x-visible")))
        (is (not (contains? headers "proxy-authenticate")))))))

(deftest post-head-timeout-releases-slot-without-reader-test
  (with-servers [streaming (start-raw-upstream!
                            (fn [_ out ^Socket socket]
                              (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 100000000\r\n\r\n")
                              (try (write-pattern! out 100000000 (AtomicLong.))
                                   (catch IOException _ nil)
                                   (finally (.close socket)))))
                 truncated (start-raw-upstream!
                            (fn [_ out ^Socket socket]
                              (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n")
                              (.close socket)))
                 ok (start-upstream! (fn [_] {:status 200 :body "ok"}))
                 px (start-server!
                     (fn [req]
                       (case (:uri req)
                         "/timeout"
                         (let [calls (mapv (fn [_]
                                             (client/request req {:url (url (raw-port streaming))
                                                                  :timeout-ms 150}))
                                           (range client-call/max-calls-per-request))]
                           (Thread/sleep 450)
                           (let [after-timeout (client/request req {:url (url (:port ok))})
                                 after-body (slurp (:body after-timeout))
                                 stale-err (try (.read ^InputStream (:body (first calls)))
                                                :no-error
                                                (catch IOException e (.getMessage e)))]
                             (edn-response {:after-status (:status after-timeout)
                                            :after-body after-body
                                            :stale-err stale-err})))

                         "/transport-error"
                         (let [calls (mapv (fn [_]
                                             (client/request req {:url (url (raw-port truncated))
                                                                  :timeout-ms 0}))
                                           (range client-call/max-calls-per-request))]
                           (Thread/sleep 250)
                           (let [after-error (client/request req {:url (url (:port ok))})
                                 after-body (slurp (:body after-error))
                                 stale-err (try (.read ^InputStream (:body (first calls)))
                                                :no-error
                                                (catch IOException e (.getMessage e)))]
                             (edn-response {:after-status (:status after-error)
                                            :after-body after-body
                                            :stale-err stale-err})))))
                     :n-workers 1
                     :proxy {:max-buffer-size 65536})]
    (testing "post-head timeouts release call slots with no reader parked and later reads still throw"
      (let [{:keys [after-status after-body stale-err]} (fetch-edn px "/timeout")]
        (is (= 200 after-status))
        (is (= "ok" after-body))
        (is (and (string? stale-err) (str/includes? stale-err "timed out"))
            (pr-str stale-err))))
    (testing "post-head transport body errors with no buffered bytes release slots with no reader parked"
      (let [{:keys [after-status after-body stale-err]} (fetch-edn px "/transport-error")]
        (is (= 200 after-status))
        (is (= "ok" after-body))
        (is (and (string? stale-err) (str/includes? stale-err "failed"))
            (pr-str stale-err))))))

(deftest input-stream-validation-and-concurrent-read-test
  (let [payload (apply str (repeat 20000 "abcdefgh"))]
    (with-servers [up (start-upstream! (fn [_] {:status 200 :body payload}))
                   px (start-server!
                       (fn [req]
                         (case (:uri req)
                           "/validate"
                           (let [resp (client/request req {:url (url (:port up))})
                                 ^InputStream body (:body resp)
                                 ^ol.busker.client_call.UpstreamBody ub body
                                 buf (byte-array 4)
                                 npe-before (try (.read body nil 0 1) false (catch NullPointerException _ true))
                                 oob-neg-off (try (.read body buf -1 1) false (catch IndexOutOfBoundsException _ true))
                                 oob-neg-len (try (.read body buf 0 -1) false (catch IndexOutOfBoundsException _ true))
                                 oob-over (try (.read body buf 3 2) false (catch IndexOutOfBoundsException _ true))
                                 zero-read (.read body buf 0 0)
                                 state-after-zero (.get (.consumption ub))
                                 content (slurp body)
                                 npe-after-eof (try (.read body nil 0 1) false (catch NullPointerException _ true))
                                 oob-after-eof (try (.read body buf 0 99) false (catch IndexOutOfBoundsException _ true))]
                             (edn-response {:npe-before npe-before
                                            :oob-neg-off oob-neg-off
                                            :oob-neg-len oob-neg-len
                                            :oob-over oob-over
                                            :zero-read zero-read
                                            :state-after-zero state-after-zero
                                            :len (count content)
                                            :npe-after-eof npe-after-eof
                                            :oob-after-eof oob-after-eof}))

                           "/concurrent"
                           (let [resp (client/request req {:url (url (:port up))})
                                 ^InputStream body (:body resp)
                                 total (AtomicInteger. 0)
                                 reader (fn []
                                          (let [buf (byte-array 1024)]
                                            (loop []
                                              (let [n (.read body buf 0 (alength buf))]
                                                (when (pos? n)
                                                  (.addAndGet total n)
                                                  (recur))))))
                                 f1 (CompletableFuture/runAsync reader)
                                 f2 (CompletableFuture/runAsync reader)]
                             (.get f1)
                             (.get f2)
                             (edn-response {:total (.get total)})))))]
      (testing "read validates arguments before claiming and after EOF, and zero-length reads do not claim"
        (is (= {:npe-before true
                :oob-neg-off true
                :oob-neg-len true
                :oob-over true
                :zero-read 0
                :state-after-zero :unclaimed
                :len (count payload)
                :npe-after-eof true
                :oob-after-eof true}
               (fetch-edn px "/validate"))))
      (testing "concurrent readers serialize cleanly without losing bytes"
        (is (= {:total (count payload)} (fetch-edn px "/concurrent")))))))

(deftest interrupted-submission-and-close-test
  (testing "interrupted read submission and interrupted close queue non-blocking cancellation and wake the worker"
    (let [wakes (AtomicInteger. 0)
          send-calls (AtomicInteger. 0)
          worker (reify pi/WorkerThread
                   (running? [_] true)
                   (wake [_] (.incrementAndGet wakes))
                   (send-msg [_ _] :accepted)
                   (send-required-msg [_ _]
                     (.incrementAndGet send-calls)
                     (throw (InterruptedException. "mailbox wait interrupted")))
                   (count-msgs [_] 0)
                   (add-req [_ _ _] nil)
                   (reap-req [_ _] nil))
          registry (client-call/->Registry (java.util.HashMap.) (java.util.HashMap.)
                                           (java.util.ArrayList.) (ConcurrentLinkedQueue.)
                                           (AtomicLong.) nil)
          call (client-call/new-call worker registry 1 1 {:url "http://127.0.0.1:1/"})
          ^InputStream body (#'client-call/upstream-body call nil)]
      (try
        (let [caught (try (.read body) nil (catch InterruptedIOException e e))
              interrupted? (Thread/interrupted)]
          (is (instance? InterruptedIOException caught))
          (is (true? interrupted?) "interrupt status is restored after interrupted read submission"))
        (is (true? (.get ^AtomicBoolean (:closed?_ call))))
        (is (= 1 (.get send-calls)) "close does not block on send-required-msg")
        (is (pos? (.get wakes)))
        (is (not (client-call/idle? registry)))
        (client-call/release-finished! registry)
        (is (client-call/idle? registry))
        (finally
          (Thread/interrupted))))
    (let [wakes (AtomicInteger. 0)
          worker (reify pi/WorkerThread
                   (running? [_] true)
                   (wake [_] (.incrementAndGet wakes))
                   (send-msg [_ _] (throw (AssertionError. "close must not use mailbox")))
                   (send-required-msg [_ _] (throw (AssertionError. "close must not use mailbox")))
                   (count-msgs [_] 0)
                   (add-req [_ _ _] nil)
                   (reap-req [_ _] nil))
          registry (client-call/->Registry (java.util.HashMap.) (java.util.HashMap.)
                                           (java.util.ArrayList.) (ConcurrentLinkedQueue.)
                                           (AtomicLong.) nil)
          call (client-call/new-call worker registry 1 1 {:url "http://127.0.0.1:1/"})
          ^InputStream body (#'client-call/upstream-body call nil)]
      (try
        (.interrupt (Thread/currentThread))
        (.close body)
        (is (true? (Thread/interrupted)) "close does not clear or throw on an existing interrupt")
        (is (true? (.get ^AtomicBoolean (:closed?_ call))))
        (is (= 1 (.get wakes)))
        (client-call/release-finished! registry)
        (is (client-call/idle? registry))
        (finally
          (Thread/interrupted))))))

(deftest early-response-eof-during-upload-test
  (testing "reading an early 413 response to EOF cancels the unfinished upload cleanly"
    (with-servers [raw-up (start-raw-upstream!
                           (fn [_ out ^Socket socket]
                             (write-ascii out
                                          (str "HTTP/1.1 413 Content Too Large\r\n"
                                               "Content-Length: 7\r\n\r\ntoo big"))
                             (Thread/sleep 200)
                             (.close socket))
                           :drain-body? false)
                   px (start-server!
                       (fn [req]
                         (let [upload (byte-array (* 16 1024 1024) (byte 117))
                               resp (client/request req {:url (url (raw-port raw-up) "/upload")
                                                         :method :post
                                                         :body upload})]
                           (edn-response {:status (:status resp)
                                          :body (slurp (:body resp))}))))]
      (is (= {:status 413 :body "too big"} (fetch-edn px "/"))))))

(deftest same-origin-client-then-proxy-forward-test
  (testing "a client/request followed by proxy/forward to the same origin keeps the forward path and cancels unclosed client calls"
    (with-servers [up (start-upstream! echo-handler)
                   px (start-server!
                       (fn [req]
                         ;; Intentionally leave the client response body unclosed to verify
                         ;; proxy/forward cancels native client calls before retiring the request.
                         (let [auth (client/request req {:url (url (:port up) "/auth/check?k=1")})]
                           (when (= 200 (:status auth))
                             (proxy/forward {:url (url (:port up) "/api/item?x=2")})))))]
      (let [{:keys [uri query]} (fetch-edn px "/start")]
        (is (= "/api/item" uri))
        (is (= "x=2" query))))))

;;; Reload and stop

(deftest reload-with-calls-in-flight-test
  (let [upstream-entered (promise)]
    (testing "reloads and a stop of four workers wait for the client calls of running handlers"
      (with-servers [up (start-upstream! (fn [req]
                                           (if (= "/slow" (:uri req))
                                             (do (deliver upstream-entered true)
                                                 (Thread/sleep 500))
                                             (Thread/sleep 50))
                                           {:status 200 :body (str "up" (:uri req))}))]
        (let [port (util/free-port)
              handler (fn [req]
                        (let [a (client/request req {:url (url (:port up) (if (= "/slow" (:uri req)) "/slow" "/a"))})
                              b (client/request req {:url (url (:port up) "/b")})]
                          {:status 200
                           :body (str (slurp (:body a)) (slurp (:body b)))}))
              config (fn [n]
                       {:n-workers 4
                        :entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                        :dispatch {:app {:handler handler
                                         :headers {:set {"x-generation" (str n)}}}}})
              kept-before (count @@#'generation/failed-retirements_)
              server (busker/start! (config 0))
              stop? (atom false)
              pool (Executors/newFixedThreadPool 4)]
          (util/wait-for-port-open! "127.0.0.1" port)
          (try
            (let [loads (mapv (fn [_]
                                (.submit pool ^Callable
                                         (fn []
                                           (loop [results []]
                                             (if @stop?
                                               results
                                               (recur (conj results (select-keys (fetch {:port port} "/" :max-time 10)
                                                                                 [:status :body]))))))))
                              (range 4))
                  reloads (try
                            (vec (for [n (range 1 6)]
                                   (do (Thread/sleep 150)
                                       (busker/reload! server (config n)))))
                            (finally (reset! stop? true)))
                  results (mapcat #(.get ^java.util.concurrent.Future %) loads)]
              (is (= (repeat 5 :activated) reloads))
              (is (seq results))
              (is (every? #(= {:status 200 :body "up/aup/b"} %) results)))
            (let [in-flight (future (fetch {:port port} "/slow" :max-time 10))]
              (is (true? (deref upstream-entered 5000 :timeout)))
              (is (nil? (busker/stop! server)))
              (is (= {:status 200 :body "up/slowup/b"} (select-keys @in-flight [:status :body]))))
            (is (= kept-before (count @@#'generation/failed-retirements_)))
            (finally
              (.shutdownNow pool)
              (.awaitTermination pool 5 TimeUnit/SECONDS))))))))
