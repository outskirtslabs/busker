(ns ol.busker.request-body-test
  "Live tests of lazy request-body delivery, `100 Continue` and answers to
  uploads that the handler does not read."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.protocols :as response]
   [ol.busker.test-utils :as util])
  (:import
   [java.io ByteArrayInputStream File FileOutputStream InputStream]
   [java.net Socket]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.util HexFormat]))

(set! *warn-on-reflection* true)

(def ^:private protocols [:h1 :h2 :h3])

(defn- upload-file
  "Writes `size` bytes that repeat a 251-byte pattern to a temporary file and
  returns the file."
  ^File [size]
  (let [file (doto (File/createTempFile "busker-upload" ".bin") (.deleteOnExit))
        block (byte-array 65536)]
    (dotimes [i (alength block)]
      (aset block i (unchecked-byte (mod i 251))))
    (with-open [out (FileOutputStream. file)]
      (loop [left (long size)]
        (when (pos? left)
          (let [n (int (min left (alength block)))]
            (.write out block 0 n)
            (recur (- left n))))))
    file))

(defn- digest-hex [^MessageDigest digest]
  (.formatHex (HexFormat/of) (.digest digest)))

(defn- file-digest [^File file]
  (let [digest (MessageDigest/getInstance "SHA-256")]
    (.update digest (java.nio.file.Files/readAllBytes (.toPath file)))
    (str (.length file) " " (digest-hex digest))))

(defn- body-digest
  "Reads `body` to its end and returns its length and SHA-256 digest."
  [^InputStream body]
  (let [digest (MessageDigest/getInstance "SHA-256")
        buffer (byte-array 16384)]
    (loop [total 0]
      (let [n (.read body buffer)]
        (if (neg? n)
          (str total " " (digest-hex digest))
          (do (.update digest buffer 0 n)
              (recur (+ total n))))))))

(defn- start-server
  "Starts a one-worker server with a plain HTTP/1.1 entrypoint and a TLS
  entrypoint with HTTP/3. Returns the server and the two ports."
  [handler config]
  (let [http (util/free-port)
        tls (util/free-port)
        server (busker/start!
                (util/with-static-tls
                  (util/with-handler
                    handler
                    (merge {:n-workers 1
                            :entrypoints {:http {:bind (str "127.0.0.1:" http)
                                                 :tls false
                                                 :http3? false}
                                          :tls {:bind (str "127.0.0.1:" tls)
                                                :http3? true
                                                :tls {:tls-compatibility-mode :modern}}}}
                           config))))]
    (util/wait-for-curl-ready! :http :h1 http "/" :max-time 2)
    (util/wait-for-curl-ready! :https :h3 tls "/" :max-time 2)
    {:server server :http http :tls tls}))

(defn- curl
  "Runs curl for `proto` against the matching entrypoint of `ports`."
  [{:keys [http tls]} proto path opts]
  (if (= :h1 proto)
    (util/curl :http :h1 http path opts)
    (util/curl :https proto tls path opts)))

(defn- url [{:keys [http tls]} proto path]
  (if (= :h1 proto)
    (str "http://127.0.0.1:" http path)
    (str "https://localhost.examp1e.net:" tls path)))

(defn- ok [body]
  {:status 200 :headers {"content-type" "text/plain"} :body body})

(defn- denial
  "Answers without reading the body. curl stops an upload itself on a 4xx
  status, so `/ignore` answers 200 to check that the server ends the upload."
  [uri]
  (case uri
    "/deny-streaming" {:status 403 :body (ByteArrayInputStream. (.getBytes "forbidden" StandardCharsets/UTF_8))}
    "/ignore" {:status 200 :body "ignored"}
    {:status 401 :body "unauthorized"}))

(deftest lazy-body-read-delivers-every-byte-on-every-protocol-test
  (let [file (upload-file (* 3 1024 1024))
        expected (file-digest file)
        ports (start-server
               (fn [{:keys [uri body]}]
                 (when (= "/delayed" uri)
                   ;; HTTP/2 receives the whole body while the handler waits.
                   (Thread/sleep 500))
                 (ok (if body (body-digest body) "no body")))
               {})]
    (try
      (doseq [proto protocols
              path ["/now" "/delayed"]]
        (testing (str proto " " path)
          (let [result (curl ports proto path
                             {:max-time 20
                              :args ["--data-binary" (str "@" file) "-H" "Expect:"]})]
            (is (= {:exit 0 :out expected} (select-keys result [:exit :out]))
                (:err result)))))
      (finally
        (busker/stop! (:server ports))))))

(deftest handler-can-read-the-body-after-a-streaming-head-test
  (let [file (upload-file (* 1024 1024))
        expected (file-digest file)
        ports (start-server
               (fn [{:keys [uri body] emitter :ol.busker.request/emitter}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (response/emit! emitter {:status 200
                                                     :headers {"content-type" "text/plain"}})
                            (response/flush! emitter)
                            (response/emit! emitter (body-digest body))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {})]
    (try
      (doseq [proto protocols]
        (testing proto
          (let [result (curl ports proto "/echo"
                             {:max-time 20
                              :args ["--data-binary" (str "@" file) "-H" "Expect:"]})]
            (is (= {:exit 0 :out expected} (select-keys result [:exit :out]))
                (:err result)))))
      (finally
        (busker/stop! (:server ports))))))

(defn- continue-count
  "Returns the number of `100` responses in curl's header dump `out`."
  [out]
  (count (re-seq #"(?m)^HTTP/\S+ 100\b" out)))

(defn- final-status [out]
  (last (re-seq #"(?m)^HTTP/\S+ (\d{3})" out)))

(deftest expect-100-continue-test
  (let [file (upload-file (* 256 1024))
        ports (start-server
               (fn [{:keys [uri body] emitter :ol.busker.request/emitter}]
                 (case uri
                   "/read" (ok (body-digest body))
                   "/emit-100"
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (response/emit! emitter {:status 100})
                            (let [digest (body-digest body)]
                              (response/emit! emitter {:status 200})
                              (response/emit! emitter digest))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})
                   (denial uri)))
               {})]
    (try
      (doseq [proto protocols
              [path status continues] [["/read" "200" 1]
                                       ["/emit-100" "200" 1]
                                       ["/deny" "401" 0]
                                       ["/deny-streaming" "403" 0]]]
        (testing (str proto " " path)
          (let [{:keys [exit out err]}
                (curl ports proto path
                      {:max-time 8
                       :args ["--data-binary" (str "@" file)
                              "-H" "Expect: 100-continue"
                              "--expect100-timeout" "6"
                              "-o" "/dev/null" "-D" "-"]})]
            (is (= 0 exit) err)
            (is (= status (second (final-status out))) out)
            (is (= continues (continue-count out)) out))))
      (finally
        (busker/stop! (:server ports))))))

(defn- raw-upload
  "Sends the head of an HTTP/1.1 upload of `content-length` bytes and the
  first 1 KiB of its body to `port` in one write, then reads until the server
  closes the connection. Returns the response text and the time it took in ms.
  H2O reads the whole write, so its close sends no reset for unread bytes."
  [port path content-length]
  (with-open [socket (doto (Socket. "127.0.0.1" (int port))
                       (.setSoTimeout 8000))]
    (let [out (.getOutputStream socket)
          start (System/nanoTime)]
      (.write out (byte-array
                   (concat (.getBytes (str "POST " path " HTTP/1.1\r\nHost: localhost\r\n"
                                           "Content-Length: " content-length "\r\n\r\n")
                                      StandardCharsets/ISO_8859_1)
                           (repeat 1024 (byte 120)))))
      (.flush out)
      (let [response (String. (.readAllBytes (.getInputStream socket))
                              StandardCharsets/ISO_8859_1)]
        {:response response
         :elapsed-ms (/ (- (System/nanoTime) start) 1e6)}))))

(defn- header-value [response name]
  (second (re-find (re-pattern (str "(?im)^" name ":\\s*(\\S+)")) response)))

(deftest early-denial-closes-an-http1-upload-test
  (let [reads (atom 0)
        ports (start-server
               (fn [{:keys [uri]}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (swap! reads inc)
                       (denial uri))))
               {})]
    (try
      (doseq [[path status] [["/deny" "401"] ["/deny-streaming" "403"] ["/ignore" "200"]]]
        (testing path
          (let [{:keys [response]} (raw-upload (:http ports) path (* 32 1024 1024))]
            (is (str/starts-with? response (str "HTTP/1.1 " status " ")) response)
            (is (= "close" (some-> (header-value response "connection") str/lower-case))
                response))))
      (is (= 3 @reads))
      (is (= {:exit 0 :out "ready"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out]))
          "The server answers the next connection.")
      (finally
        (busker/stop! (:server ports))))))

(deftest early-denial-keeps-http2-and-http3-connections-test
  (let [file (upload-file (* 32 1024 1024))
        ports (start-server
               (fn [{:keys [uri]}]
                 (if (= "/" uri) (ok "ready") (denial uri)))
               {})
        write-out "%{http_code} %{num_connects}\n"]
    (try
      (doseq [proto [:h2 :h3]
              [path status] [["/deny" "401"] ["/deny-streaming" "403"] ["/ignore" "200"]]]
        (testing (str proto " " path)
          (let [proto-flag (if (= :h2 proto) "--http2" "--http3-only")
                {:keys [exit out err]}
                (curl ports proto "/"
                      {:max-time 20
                       :args ["--data-binary" (str "@" file)
                              "-o" "/dev/null" "-w" write-out
                              (url ports proto path)
                              "--next" proto-flag "-k" "-s"
                              "--resolve" (str "localhost.examp1e.net:" (:tls ports) ":127.0.0.1")
                              "-o" "/dev/null" "-w" write-out]})]
            (is (= 0 exit) err)
            (is (= (str status " 1\n200 0\n") out)
                "The denial ends only its stream, and the next request reuses the connection."))))
      (finally
        (busker/stop! (:server ports))))))

(deftest stalled-handler-times-out-an-http1-upload-test
  (let [release (promise)
        ports (start-server
               (fn [{:keys [uri]}]
                 (when (= "/stall" uri)
                   (deref release 10000 nil))
                 (ok "late"))
               {:http1-req-timeout 500})]
    (try
      (let [{:keys [response elapsed-ms]} (raw-upload (:http ports) "/stall" (* 1024 1024))]
        (is (str/starts-with? response "HTTP/1.1 408 ") response)
        (is (= "close" (some-> (header-value response "connection") str/lower-case))
            response)
        (is (< elapsed-ms 5000) (str "answered after " elapsed-ms " ms")))
      (deliver release true)
      (is (= {:exit 0 :out "late"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out])))
      (finally
        (deliver release true)
        (busker/stop! (:server ports))))))

(defn- read-http-head
  "Reads bytes from `in` until a `\r\n\r\n` head terminator and returns the
  ISO-8859-1 text including that terminator."
  [^InputStream in]
  (let [out (java.io.ByteArrayOutputStream.)]
    (loop [state 0]
      (let [b (.read in)]
        (when (neg? b)
          (throw (java.io.EOFException. (str "EOF before header end: " (.toString out "ISO-8859-1")))))
        (.write out b)
        (let [next-state (case state
                           0 (if (= b 13) 1 0)
                           1 (if (= b 10) 2 (if (= b 13) 1 0))
                           2 (if (= b 13) 3 0)
                           3 (if (= b 10) 4 (if (= b 13) 1 0)))]
          (if (= next-state 4)
            (.toString out "ISO-8859-1")
            (recur next-state)))))))

(deftest no-early-hints-still-delivers-100-continue-test
  (let [ports (start-server
               (fn [{:keys [uri body] emitter :ol.busker.request/emitter}]
                 (case uri
                   "/" (ok "ready")
                   "/read" (ok (slurp body))
                   "/emit-103-and-read"
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (response/emit! emitter {:status 103
                                                     :headers {"link" "</app.css>; rel=preload"}})
                            (let [text (slurp body)]
                              (response/emit! emitter {:status 200
                                                       :headers {"content-type" "text/plain"}})
                              (response/emit! emitter text))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})
                   "/emit-100"
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (response/emit! emitter {:status 100})
                            (let [text (slurp body)]
                              (response/emit! emitter {:status 200
                                                       :headers {"content-type" "text/plain"}})
                              (response/emit! emitter text))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {})]
    (try
      (doseq [[path payload expected-tail]
              [["/read" "hello" "\r\n\r\nhello"]
               ["/emit-103-and-read" "world" "\r\n\r\n5\r\nworld\r\n0\r\n\r\n"]
               ["/emit-100" "again" "\r\n\r\n5\r\nagain\r\n0\r\n\r\n"]]]
        (testing path
          (with-open [socket (doto (Socket. "127.0.0.1" (int (:http ports)))
                               (.setSoTimeout 5000))]
            (let [out (.getOutputStream socket)
                  in (.getInputStream socket)
                  body-bytes (.getBytes ^String payload StandardCharsets/UTF_8)]
              (.write out (.getBytes (str "POST " path " HTTP/1.1\r\n"
                                          "Host: localhost\r\n"
                                          "Expect: 100-continue\r\n"
                                          "No-Early-Hints: 1\r\n"
                                          "Content-Length: " (alength body-bytes) "\r\n"
                                          "Connection: close\r\n\r\n")
                                     StandardCharsets/ISO_8859_1))
              (.flush out)
              (let [first-head (read-http-head in)]
                (is (= "HTTP/1.1 100 Continue\r\n\r\n" first-head)))
              (.write out body-bytes)
              (.flush out)
              (let [rest-text (String. (.readAllBytes in) StandardCharsets/ISO_8859_1)]
                (is (str/starts-with? rest-text "HTTP/1.1 200 OK\r\n") rest-text)
                (is (zero? (continue-count rest-text)) rest-text)
                (is (str/ends-with? rest-text expected-tail) rest-text))))))
      (finally
        (busker/stop! (:server ports))))))

(deftest expect-100-continue-preserves-http1-req-io-timeout-test
  (let [ports (start-server
               (fn [{:keys [uri body]}]
                 (if (= "/" uri)
                   (ok "ready")
                   (ok (body-digest body))))
               {:http1-req-io-timeout 250
                :http1-req-timeout 10000})]
    (try
      (with-open [socket (doto (Socket. "127.0.0.1" (int (:http ports)))
                           (.setSoTimeout 5000))]
        (let [out (.getOutputStream socket)
              in (.getInputStream socket)]
          (.write out (.getBytes (str "POST /read HTTP/1.1\r\n"
                                      "Host: localhost\r\n"
                                      "Expect: 100-continue\r\n"
                                      "Content-Length: 1024\r\n\r\n")
                                 StandardCharsets/ISO_8859_1))
          (.flush out)
          (is (= "HTTP/1.1 100 Continue\r\n\r\n" (read-http-head in)))
          (let [start (System/nanoTime)
                rest-text (String. (.readAllBytes in) StandardCharsets/ISO_8859_1)
                elapsed-ms (/ (- (System/nanoTime) start) 1e6)]
            (is (str/starts-with? rest-text "HTTP/1.1 408 Request Timeout\r\n") rest-text)
            (is (= "close" (some-> (header-value rest-text "connection") str/lower-case))
                rest-text)
            (is (< elapsed-ms 2500)
                (str "upload I/O timeout waited " elapsed-ms " ms instead of ~250 ms")))))
      (is (= {:exit 0 :out "ready"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out])))
      (finally
        (busker/stop! (:server ports))))))

(deftest decision-timeout-with-inflight-103-sends-408-not-502-test
  (let [release (promise)
        big-link (str "<" (apply str (repeat 8192 "a")) ">; rel=preload")
        ports (start-server
               (fn [{:keys [uri] emitter :ol.busker.request/emitter}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            ;; ~8 MiB of 103 headers exceeds loopback TCP buffers while the client does not read.
                            (dotimes [_ 1024]
                              (response/emit! emitter {:status 103
                                                       :headers {"link" big-link}}))
                            (deref release 10000 nil)
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {:http1-req-timeout 300
                :http1-req-io-timeout 5000})]
    (try
      (with-open [socket (doto (Socket.)
                           (.setReceiveBufferSize 4096)
                           (.setSoTimeout 8000))]
        (.connect socket (java.net.InetSocketAddress. "127.0.0.1" (int (:http ports))) 2000)
        (let [out (.getOutputStream socket)
              in (.getInputStream socket)]
          (.write out (byte-array
                       (concat (.getBytes (str "POST /hint-stall HTTP/1.1\r\n"
                                               "Host: localhost\r\n"
                                               "Content-Length: " (* 1024 1024) "\r\n\r\n")
                                          StandardCharsets/ISO_8859_1)
                               (repeat 1024 (byte 120)))))
          (.flush out)
          (Thread/sleep 600)
          (let [response (String. (.readAllBytes in) StandardCharsets/ISO_8859_1)
                statuses (mapv second (re-seq #"(?m)^HTTP/1\.1 (\d{3}) " response))]
            (is (= "103" (first statuses)) (pr-str (take 3 statuses)))
            (is (= "408" (last statuses)) (pr-str (take-last 3 statuses)))
            (is (not-any? #{"502"} statuses) (pr-str (distinct statuses))))))
      (deliver release true)
      (is (= {:exit 0 :out "ready"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out])))
      (finally
        (deliver release true)
        (busker/stop! (:server ports))))))

(deftest early-denial-with-inflight-103-closes-stalled-peer-test
  (let [big-link (str "<" (apply str (repeat 8192 "a")) ">; rel=preload")
        ports (start-server
               (fn [{:keys [uri] emitter :ol.busker.request/emitter}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (dotimes [_ 1024]
                              (response/emit! emitter {:status 103
                                                       :headers {"link" big-link}}))
                            (response/emit! emitter {:status 401
                                                     :headers {"content-type" "text/plain"}})
                            (response/emit! emitter "unauthorized")
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {:http1-req-io-timeout 250
                :http1-req-timeout 10000})]
    (try
      (with-open [socket (doto (Socket.)
                           (.setReceiveBufferSize 4096)
                           (.setSoTimeout 5000))]
        (.connect socket (java.net.InetSocketAddress. "127.0.0.1" (int (:http ports))) 2000)
        (let [out (.getOutputStream socket)]
          (.write out (byte-array
                       (concat (.getBytes (str "POST /deny-after-103 HTTP/1.1\r\n"
                                               "Host: localhost\r\n"
                                               "Content-Length: " (* 1024 1024) "\r\n\r\n")
                                          StandardCharsets/ISO_8859_1)
                               (repeat 1024 (byte 120)))))
          (.flush out)
          ;; Never read from `socket`: the server must close the stalled connection on http1-req-io-timeout.
          (Thread/sleep 100)
          (let [start (System/nanoTime)]
            (busker/stop! (:server ports))
            (let [elapsed-ms (/ (- (System/nanoTime) start) 1e6)]
              (is (< elapsed-ms 2500)
                  (str "server stop waited " elapsed-ms " ms for stalled 103+denial connection"))))))
      (finally
        (busker/stop! (:server ports))))))

(deftest early-hints-after-body-read-preserves-http1-req-io-timeout-test
  (let [ports (start-server
               (fn [{:keys [uri ^InputStream body] emitter :ol.busker.request/emitter}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            ;; Reading the first byte activates delivery and queues proceed-request
                            ;; for the rest of the upload before emitting 103 Early Hints.
                            (let [first-byte (.read body)]
                              (Thread/sleep 50)
                              (response/emit! emitter {:status 103
                                                       :headers {"link" "</a.css>; rel=preload"}})
                              (let [rest-result (try (body-digest body)
                                                     (catch Throwable _ :failed))]
                                (response/emit! emitter {:status 200})
                                (response/emit! emitter (str first-byte " " rest-result))))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {:http1-req-io-timeout 250
                :http1-req-timeout 10000})]
    (try
      (with-open [socket (doto (Socket. "127.0.0.1" (int (:http ports)))
                           (.setSoTimeout 5000))]
        (let [out (.getOutputStream socket)
              in (.getInputStream socket)]
          (.write out (.getBytes (str "POST /read-then-103 HTTP/1.1\r\n"
                                      "Host: localhost\r\n"
                                      "Content-Length: 1024\r\n\r\n"
                                      "x")
                                 StandardCharsets/ISO_8859_1))
          (.flush out)
          (let [first-head (read-http-head in)]
            (is (str/starts-with? first-head "HTTP/1.1 103 Early Hints\r\n") first-head))
          (let [start (System/nanoTime)
                rest-text (String. (.readAllBytes in) StandardCharsets/ISO_8859_1)
                elapsed-ms (/ (- (System/nanoTime) start) 1e6)]
            (is (str/starts-with? rest-text "HTTP/1.1 408 Request Timeout\r\n") rest-text)
            (is (< elapsed-ms 2500)
                (str "upload I/O timeout after 103 waited " elapsed-ms " ms instead of ~250 ms")))))
      (is (= {:exit 0 :out "ready"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out])))
      (finally
        (busker/stop! (:server ports))))))

(deftest streaming-head-after-103-keeps-http1-req-io-timeout-test
  (let [ports (start-server
               (fn [{:keys [uri ^InputStream body] emitter :ol.busker.request/emitter}]
                 (if (= "/" uri)
                   (ok "ready")
                   (do (Thread/startVirtualThread
                        (fn []
                          (try
                            (let [_ (.read body)]
                              (Thread/sleep 50)
                              (response/emit! emitter {:status 103
                                                       :headers {"link" "</a.css>; rel=preload"}})
                              (response/emit! emitter {:status 200
                                                       :headers {"content-type" "text/plain"}})
                              (response/flush! emitter)
                              (let [rest-result (try (body-digest body)
                                                     (catch Throwable _ :failed))]
                                (response/emit! emitter (str rest-result))))
                            (finally
                              (response/close! emitter)))))
                       {:body emitter})))
               {:http1-req-io-timeout 250
                :http1-req-timeout 10000})]
    (try
      (with-open [socket (doto (Socket. "127.0.0.1" (int (:http ports)))
                           (.setSoTimeout 5000))]
        (let [out (.getOutputStream socket)
              in (.getInputStream socket)]
          (.write out (.getBytes (str "POST /stream-after-103 HTTP/1.1\r\n"
                                      "Host: localhost\r\n"
                                      "Content-Length: 1024\r\n\r\n"
                                      "x")
                                 StandardCharsets/ISO_8859_1))
          (.flush out)
          (let [first-head (read-http-head in)
                second-head (read-http-head in)]
            (is (str/starts-with? first-head "HTTP/1.1 103 Early Hints\r\n") first-head)
            (is (str/starts-with? second-head "HTTP/1.1 200 OK\r\n") second-head))
          (let [start (System/nanoTime)
                _ (.readAllBytes in)
                elapsed-ms (/ (- (System/nanoTime) start) 1e6)]
            (is (< elapsed-ms 2500)
                (str "upload I/O timeout after 103 + streaming head waited "
                     elapsed-ms " ms instead of ~250 ms")))))
      (is (= {:exit 0 :out "ready"}
             (select-keys (curl ports :h1 "/" {:max-time 5}) [:exit :out])))
      (finally
        (busker/stop! (:server ports))))))
