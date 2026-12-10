(ns ol.busker.client-upload-test
  "`ol.busker.client/request` streams an input stream request body to the
  upstream as the upstream takes it."
  {:clj-kondo/config '{:lint-as {ol.busker.client-fixtures/with-servers clojure.core/let}}}
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.client :as client]
   [ol.busker.client-call :as client-call]
   [ol.busker.client-fixtures :refer [edn-response failure fetch fetch-edn pattern-byte
                                      raw-port read-head start-raw-upstream! start-server!
                                      start-upstream! url with-servers write-ascii]]
   [ol.busker.internal.protocols :as pi]
   [ol.busker.proxy-fixtures :refer [start-proxy!]]
   [ol.busker.test-utils :as util]
   [ol.busker.worker-context :as worker-context])
  (:import
   [java.io ByteArrayInputStream File IOException InputStream InterruptedIOException OutputStream]
   [java.net Socket]
   [java.security MessageDigest]
   [java.util.concurrent CompletableFuture ConcurrentLinkedQueue CountDownLatch TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong]))

(set! *warn-on-reflection* true)

(def ^:private mib (* 1024 1024))

;;; Bodies

(defn- fill-pattern!
  "Writes the pattern bytes from `start` into `len` bytes of `buf` from `off`."
  [^bytes buf ^long off ^long len ^long start]
  (dotimes [i len]
    (aset buf (+ off i) (unchecked-byte (pattern-byte (+ start i))))))

(defn- tracked-stream
  "Returns `[stream stats]`. The stream has `n` pattern bytes, or endless ones
  when `n` is nil. After `block-after` bytes a read blocks until its thread
  is interrupted. `stats` has the `:read` count, the `:largest` read, and the
  promises `:closed` and `:interrupted`."
  [n & {:keys [block-after]}]
  (let [position (AtomicLong.)
        largest (AtomicLong.)
        closed (promise)
        interrupted (promise)
        read-into (fn [^bytes buf ^long off ^long len]
                    (let [p (.get position)]
                      (when (and block-after (>= p (long block-after)))
                        (try
                          (Thread/sleep Long/MAX_VALUE)
                          (catch InterruptedException _
                            (deliver interrupted true)
                            (throw (InterruptedIOException. "read interrupted")))))
                      (let [len (if n (min len (- (long n) p)) len)]
                        (if (<= len 0)
                          -1
                          (do (fill-pattern! buf off len p)
                              (.addAndGet position len)
                              (.accumulateAndGet largest len max)
                              len)))))]
    [(proxy [InputStream] []
       (read
         ([] (let [b (byte-array 1)]
               (if (neg? (long (read-into b 0 1))) -1 (bit-and 0xff (aget b 0)))))
         ([b] (read-into b 0 (alength ^bytes b)))
         ([b off len] (read-into b off len)))
       (close [] (deliver closed true)))
     {:read position :largest largest :closed closed :interrupted interrupted}]))

(defn- digest-hex ^String [^MessageDigest md]
  (format "%064x" (BigInteger. 1 (.digest md))))

(defn- pattern-digest
  "Returns the hex SHA-256 of the first `n` pattern bytes."
  [^long n]
  (let [md (MessageDigest/getInstance "SHA-256")
        buf (byte-array 65536)]
    (loop [done 0]
      (if (< done n)
        (let [len (min 65536 (- n done))]
          (fill-pattern! buf 0 len done)
          (.update md buf 0 (int len))
          (recur (+ done len)))
        (digest-hex md)))))

(defn- digest-handler
  "Answers with the EDN of the length and SHA-256 of the request body."
  [req]
  (let [md (MessageDigest/getInstance "SHA-256")
        buf (byte-array 65536)
        ^InputStream in (or (:body req) (InputStream/nullInputStream))]
    (loop [total 0]
      (let [n (.read in buf)]
        (if (neg? n)
          (edn-response {:length total :sha256 (digest-hex md)})
          (do (.update md buf 0 n)
              (recur (+ total n))))))))

(defn- pattern-file
  "Returns a temporary file of `n` pattern bytes."
  ^File [^long n]
  (let [file (File/createTempFile "busker-upload" ".bin")
        buf (byte-array 65536)]
    (.deleteOnExit file)
    (with-open [out (io/output-stream file)]
      (loop [done 0]
        (when (< done n)
          (let [len (min 65536 (- n done))]
            (fill-pattern! buf 0 len done)
            (.write out buf 0 (int len))
            (recur (+ done len))))))
    file))

;;; Uploads

(defn- read-chunked-body
  "Reads a chunked body from `in` up to its last chunk. Returns it raw."
  ^String [^InputStream in]
  (let [out (java.io.ByteArrayOutputStream.)]
    (loop []
      (let [b (.read in)]
        (when-not (neg? b)
          (.write out b)
          (when-not (str/ends-with? (.toString out "ISO-8859-1") "0\r\n\r\n")
            (recur)))))
    (.toString out "ISO-8859-1")))

(deftest upload-framing-test
  (let [requests (atom [])]
    (with-servers [raw (start-raw-upstream!
                        (fn [head ^OutputStream out ^Socket socket]
                          (let [in (.getInputStream socket)
                                body (if-let [n (some->> head (re-find #"(?im)^content-length:\s*(\d+)") second parse-long)]
                                       (String. (.readNBytes in (int n)) "ISO-8859-1")
                                       (read-chunked-body in))]
                            (swap! requests conj {:head (set (map str/lower-case (str/split-lines head)))
                                                  :body body})
                            (write-ascii out "HTTP/1.1 204 No Content\r\n\r\n")))
                        :drain-body? false)
                   px (start-server!
                       (fn [req]
                         (doseq [headers [{} {"content-length" "5"} {"Content-Length" " 5 "}]]
                           (client/request req {:url (url (raw-port raw))
                                                :method :post
                                                :headers (assoc headers "transfer-encoding" "gzip")
                                                :body (ByteArrayInputStream. (.getBytes "hello" "UTF-8"))}))
                         {:status 204}))]
      (is (= 204 (:status (fetch px "/"))))
      (let [[chunked known known-trimmed] @requests]
        (testing "without a content-length the body goes chunked"
          (is (contains? (:head chunked) "transfer-encoding: chunked"))
          (is (not-any? #(str/starts-with? % "content-length") (:head chunked)))
          (is (= "5\r\nhello\r\n0\r\n\r\n" (:body chunked))))
        (testing "a content-length declares the length, and no transfer-encoding goes"
          (doseq [r [known known-trimmed]]
            (is (contains? (:head r) "content-length: 5"))
            (is (not-any? #(str/starts-with? % "transfer-encoding") (:head r)))
            (is (= "hello" (:body r)))))))))

(deftest stream-upload-test
  (let [n (* 16 mib)
        expected (pattern-digest n)]
    (with-servers [up (start-upstream! digest-handler)
                   px (start-server!
                       (fn [req]
                         (let [[stream stats] (tracked-stream n)
                               headers (if (= "/known" (:uri req)) {"content-length" (str n)} {})
                               resp (client/request req {:url (url (:port up))
                                                         :method :put
                                                         :headers headers
                                                         :body stream})]
                           (edn-response (assoc (edn/read-string (slurp (:body resp)))
                                                :largest-read (.get ^AtomicLong (:largest stats))
                                                :closed (deref (:closed stats) 5000 false))))))]
      (doseq [path ["/chunked" "/known"]]
        (testing (str path " sends the whole stream in reads of at most 64 KiB and closes it")
          (is (= {:length n
                  :sha256 expected
                  :largest-read 65536
                  :closed true}
                 (fetch-edn px path))))))))

(deftest forward-request-body-test
  (let [n (* 16 mib)
        ^File file (pattern-file n)
        expected (pattern-digest n)]
    (with-servers [up (start-upstream! digest-handler)
                   px (start-proxy!
                       {:dispatch {:app {:handler
                                         (fn [req]
                                           (client/request req {:url (url (:port up))
                                                                :method (:request-method req)
                                                                :headers (:headers req)
                                                                :body (:body req)}))}}})]
      (try
        (doseq [[scheme protocol] [[:http :h1] [:https :h2] [:https :h3]]
                known-length? [true false]]
          (testing (str protocol (if known-length? " with" " without") " a content-length")
            (let [args (cond-> ["--data-binary" (str "@" (.getAbsolutePath file))]
                         (not known-length?) (into ["-H" "Content-Length:"])
                         (and (not known-length?) (= :h1 protocol))
                         (into ["-H" "Transfer-Encoding: chunked"]))
                  {:keys [exit out err]} (util/curl scheme protocol (get-in px [:ports scheme])
                                                    "/" :max-time 60 :args args)]
              (is (= [0 (pr-str {:length n :sha256 expected})] [exit out]) err))))
        (finally
          (.delete file))))))

(deftest native-upload-claims-only-the-unread-current-body
  (with-servers [up (start-upstream! (fn [req] {:status 200 :body (some-> (:body req) slurp)}))
                 px (start-server!
                     (fn [{:keys [uri ^InputStream body] :as req}]
                       (let [opts {:url (url (:port up)) :method :post :body body}
                             send! #(with-open [^InputStream in (:body (client/request req %))]
                                      (slurp in))
                             attempt #(try (send! %) (catch IOException _ :io-error))]
                         (edn-response
                          (case uri
                            "/partial" (do (.read body) (send! opts))
                            "/closed" (do (.close body) (attempt opts))
                            "/mismatch" (attempt (assoc opts :headers {"content-length" "10"}))
                            "/reuse" {:first (send! opts)
                                      :second (attempt opts)}
                            "/forward" (send! opts))))))]
    (doseq [[path expected] [["/forward" "abcdef"]
                             ["/partial" "bcdef"]
                             ["/closed" :io-error]
                             ["/mismatch" :io-error]
                             ["/reuse" {:first "abcdef" :second :io-error}]]]
      (testing path
        (is (= expected (fetch-edn px path :args ["-d" "abcdef"])))))))

(deftest a-stream-from-another-request-uses-the-jvm
  (let [body (promise)
        sent (promise)]
    (with-servers [up (start-upstream! (fn [req] {:status 200 :body (some-> (:body req) slurp)}))
                   px (start-server!
                       (fn [req]
                         (if (= "/source" (:uri req))
                           (do
                             (deliver body (:body req))
                             (deref sent 5000 nil)
                             {:status 204})
                           (let [resp (client/request req {:url (url (:port up)) :method :post
                                                           :body (deref body 5000 nil)})]
                             (try
                               (assoc resp :body (slurp (:body resp)))
                               (finally (deliver sent true)))))))]
      (let [source (future (fetch px "/source" :args ["-d" "from another request"]))]
        (is (= {:exit 0 :status 200 :body "from another request"}
               (select-keys (fetch px "/sink") [:exit :status :body])))
        (is (= 204 (:status (deref source 5000 nil))))))))

(deftest native-upload-expect-continue-and-disconnect
  (let [started (promise)
        upstream-closed (promise)
        failure (promise)]
    (with-servers [up (start-raw-upstream!
                       (fn [_ _ ^Socket socket]
                         (let [in (.getInputStream socket)]
                           (deliver started (.read in))
                           (deliver upstream-closed (.read in))))
                       :drain-body? false)
                   px (start-server!
                       (fn [req]
                         (try
                           (client/request req {:url (url (raw-port up))
                                                :method :post :body (:body req)
                                                :timeout-ms 0})
                           (catch IOException e
                             (deliver failure (.getMessage e))
                             {:status 502}))))]
      (with-open [socket (Socket. "127.0.0.1" (int (:port px)))]
        (.setSoTimeout socket 5000)
        (let [in (.getInputStream socket)
              out (.getOutputStream socket)]
          (write-ascii out (str "POST / HTTP/1.1\r\nHost: localhost\r\n"
                                "Content-Length: 100000\r\nExpect: 100-continue\r\n\r\n"))
          (is (str/starts-with? (read-head in false) "HTTP/1.1 100"))
          (write-ascii out "a")
          (is (= (int \a) (deref started 5000 :not-forwarded)))))
      (is (= -1 (deref upstream-closed 5000 :not-closed)))
      (is (str/includes? (deref failure 5000 "no error") "request ended")))))

(deftest native-upload-http2-expect-continue-and-refusal-retry
  (testing "HTTP/2 Expect: 100-continue forwards unread body without assertion failure"
    (with-servers [up (start-upstream! (fn [req] {:status 200 :body (some-> (:body req) slurp)}))
                   px (start-server!
                       (fn [req]
                         (let [resp (client/request req {:url (url (:port up))
                                                         :method :post
                                                         :body (:body req)})]
                           (assoc resp :body (slurp (:body resp))))))]
      (doseq [payload ["hello-h2-expect" (apply str (repeat 4096 "x"))]]
        (is (= {:exit 0 :status 200 :body payload}
               (select-keys
                (fetch px "/" :args ["--http2-prior-knowledge"
                                     "-H" "Expect: 100-continue"
                                     "--data-binary" payload])
                [:exit :status :body]))))))

  (testing "a refused client/request releases the native claim so the handler can retry"
    (with-servers [up (start-upstream! (fn [req] {:status 200 :body (some-> (:body req) slurp)}))
                   px (start-server!
                       (fn [req]
                         (let [refused (try
                                         (client/request req {:url "ftp://127.0.0.1:1/bad"
                                                              :method :post
                                                              :body (:body req)})
                                         nil
                                         (catch clojure.lang.ExceptionInfo e
                                           (:ol.busker.client/error (ex-data e))))
                               resp (client/request req {:url (url (:port up))
                                                         :method :post
                                                         :body (:body req)})]
                           (edn-response {:refused refused
                                          :body (slurp (:body resp))}))))]
      (is (= {:refused :url-invalid :body "retried-body"}
             (fetch-edn px "/" :args ["-d" "retried-body"]))))))

(deftest upstream-413-can-end-an-unfinished-native-upload
  (with-servers [up (start-raw-upstream!
                     (fn [_ out ^Socket socket]
                       (.read (.getInputStream socket))
                       (write-ascii out
                                    (str "HTTP/1.1 413 Content Too Large\r\n"
                                         "Content-Length: 2\r\nConnection: close\r\n\r\nno"))
                       (.close socket))
                     :drain-body? false)
                 px (start-server!
                     (fn [req]
                       (let [resp (client/request req {:url (url (raw-port up))
                                                       :method :post :body (:body req)})]
                         (assoc resp :body (str "upstream said " (slurp (:body resp)))))))]
    (with-open [socket (Socket. "127.0.0.1" (int (:port px)))]
      (.setSoTimeout socket 5000)
      (let [in (.getInputStream socket)]
        (write-ascii (.getOutputStream socket)
                     "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100000\r\n\r\na")
        (is (= [true "upstream said no"]
               [(str/starts-with? (read-head in false) "HTTP/1.1 413")
                (slurp in)]))))
    (let [^File file (pattern-file mib)]
      (try
        (is (= {:exit 0 :status 413 :body "upstream said no"}
               (select-keys
                (fetch px "/" :args ["--http2-prior-knowledge" "--limit-rate" "64K"
                                     "--data-binary" (str "@" (.getAbsolutePath file))])
                [:exit :status :body])))
        (finally
          (.delete file))))))

(deftest upload-backpressure-test
  (testing "the upload reads the stream only as fast as the upstream takes it"
    (let [n (* 64 mib)
          stats_ (atom nil)]
      (with-servers [raw (start-raw-upstream!
                          (fn [_ ^OutputStream out ^Socket socket]
                            (let [in (.getInputStream socket)
                                  first-part (.readNBytes in (int mib))
                                  _ (Thread/sleep 500)
                                  while-paused (.get ^AtomicLong (:read @stats_))
                                  _ (.skipNBytes in (- n mib))
                                  body (pr-str {:while-paused while-paused
                                                :received (+ (alength first-part) (- n mib))})]
                              (write-ascii out (str "HTTP/1.1 200 OK\r\ncontent-length: " (count body)
                                                    "\r\nconnection: close\r\n\r\n" body))
                              (.close socket)))
                          :drain-body? false)
                     px (start-server!
                         (fn [req]
                           (let [[stream stats] (tracked-stream n)]
                             (reset! stats_ stats)
                             (edn-response
                              (edn/read-string
                               (slurp (:body (client/request req {:url (url (raw-port raw))
                                                                  :method :post
                                                                  :headers {"content-length" (str n)}
                                                                  :body stream}))))))))]
        (let [{:keys [while-paused received]} (fetch-edn px "/" :max-time 60)]
          (is (= n received))
          (is (< while-paused (quot n 2)) (str while-paused " bytes read while the upstream paused")))))))

;;; Failures

(defn- start-counting-upstream!
  "Starts a raw upstream that reads the declared body of each request, and
  answers 200 when the whole body came. Delivers the received byte count of
  each request to `received`."
  [received]
  (start-raw-upstream!
   (fn [head ^OutputStream out ^Socket socket]
     (let [length (some->> head (re-find #"(?im)^content-length:\s*(\d+)") second parse-long)
           body (.readNBytes (.getInputStream socket) (int length))]
       (deliver received (alength body))
       (if (= length (alength body))
         (write-ascii out "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
         (.close socket))))
   :drain-body? false))

(deftest declared-length-mismatch-test
  (doseq [[label stream-len message] [["shorter" 500 "ended after 500 of its 1000 bytes"]
                                      ["longer" 1500 "is longer than its content-length of 1000"]]]
    (testing (str "a stream " label " than its content-length fails the call and never reaches the upstream whole")
      (let [received (promise)]
        (with-servers [raw (start-counting-upstream! received)
                       px (start-server!
                           (fn [req]
                             (let [[stream stats] (tracked-stream stream-len)]
                               (edn-response
                                {:result (try (client/request req {:url (url (raw-port raw))
                                                                   :method :put
                                                                   :headers {"Content-Length" "1000"}
                                                                   :body stream})
                                              :no-error
                                              (catch Exception e (failure e)))
                                 :closed (deref (:closed stats) 5000 false)}))))]
          (let [{:keys [result closed]} (fetch-edn px "/")]
            (is (= "IOException" (:class result)) (pr-str result))
            (is (str/includes? (str (:message result)) message) (pr-str result))
            (is (true? closed))
            ;; A stream found too long before the start sends no request
            (is (> 1000 (long (deref received 2000 0))))))))))

(deftest invalid-content-length-test
  (with-servers [px (start-server!
                     (fn [req]
                       (edn-response
                        (vec (for [headers [{"content-length" "-1"}
                                            {"content-length" "1e3"}
                                            {"content-length" "10, 10"}
                                            {"content-length" ["10" "10"]}
                                            {"Content-Length" "10" "content-length" "10"}
                                            {"content-length" "99999999999999999999"}]]
                               (try (client/request req {:url "http://127.0.0.1:1/"
                                                         :headers headers
                                                         :body (ByteArrayInputStream. (byte-array 10))})
                                    :no-error
                                    (catch Exception e (:ol.busker.client/error (ex-data e)))))))))]
    (is (= (repeat 6 :invalid-option) (fetch-edn px "/")))))

(deftest stream-failure-test
  (testing "a stream that throws fails the call with its exception and is closed"
    (with-servers [up (start-upstream! digest-handler)
                   px (start-server!
                       (fn [req]
                         (let [closed (promise)
                               stream (proxy [InputStream] []
                                        (read
                                          ([] (throw (java.io.IOException. "disk on fire")))
                                          ([_] (throw (java.io.IOException. "disk on fire")))
                                          ([_ _ _] (throw (java.io.IOException. "disk on fire"))))
                                        (close [] (deliver closed true)))]
                           (edn-response
                            {:result (try (client/request req {:url (url (:port up)) :method :post :body stream})
                                          :no-error
                                          (catch Exception e (failure e)))
                             :closed (deref closed 5000 false)}))))]
      (let [{:keys [result closed]} (fetch-edn px "/")]
        (is (= {:class "IOException" :message "disk on fire" :data nil} result))
        (is (true? closed))))))

(deftest early-response-during-upload-test
  (testing "an early answer reaches the handler, and reading it to EOF stops the upload, closes the stream and frees the call"
    (let [release (promise)]
      (with-servers [raw (start-raw-upstream!
                          (fn [head out _]
                            (let [status (if (str/includes? head "/401") "401 Unauthorized" "413 Content Too Large")]
                              (write-ascii out (str "HTTP/1.1 " status "\r\ncontent-length: 2\r\n\r\nno"))
                              ;; Stops reading, so the upload parks on its write credit
                              (deref release 20000 nil)))
                          :drain-body? false)
                     px (start-server!
                         (fn [req]
                           (edn-response
                            (vec (for [i (range (inc client-call/max-calls-per-request))]
                                   (let [path (if (even? i) "/401" "/413")
                                         [stream stats] (tracked-stream nil)
                                         resp (client/request req {:url (url (raw-port raw) path)
                                                                   :method :post
                                                                   :body stream})
                                         _ (when (zero? i) (Thread/sleep 300))
                                         body (slurp (:body resp))]
                                     {:status (:status resp)
                                      :body body
                                      :closed (deref (:closed stats) 5000 false)}))))))]
        (try
          (let [results (fetch-edn px "/" :max-time 60)]
            (is (= (inc client-call/max-calls-per-request) (count results)))
            (is (every? #(= "no" (:body %)) results))
            (is (= #{401 413} (set (map :status results))))
            (is (every? :closed results)))
          (finally
            (deliver release true)))))))

(deftest timeout-and-disconnect-during-upload-test
  (let [handler-result (promise)
        disconnect-stats (promise)
        release (promise)]
    (with-servers [raw (start-raw-upstream!
                        (fn [_ ^OutputStream _ ^Socket socket]
                          (.transferTo (.getInputStream socket) (OutputStream/nullOutputStream))
                          (deref release 20000 nil))
                        :drain-body? false)
                   px (start-server!
                       (fn [req]
                         (case (:uri req)
                           "/timeout"
                           (let [[stream stats] (tracked-stream nil :block-after (* 3 65536))
                                 started (System/nanoTime)
                                 result (try (client/request req {:url (url (raw-port raw))
                                                                  :method :post
                                                                  :body stream
                                                                  :timeout-ms 200})
                                             :no-error
                                             (catch Exception e (failure e)))]
                             (edn-response {:result result
                                            :elapsed-ms (quot (- (System/nanoTime) started) 1000000)
                                            :interrupted (deref (:interrupted stats) 5000 false)
                                            :closed (deref (:closed stats) 5000 false)}))

                           "/disconnect"
                           (let [[stream stats] (tracked-stream nil :block-after 65536)]
                             (deliver disconnect-stats stats)
                             (deliver handler-result
                                      (try (client/request req {:url (url (raw-port raw))
                                                                :method :post
                                                                :body stream
                                                                :timeout-ms 0})
                                           :no-error
                                           (catch Exception e (failure e))))
                             {:status 200}))))]
      (try
        (testing "the deadline fails a call whose stream blocks, and interrupts and closes the stream"
          (let [{:keys [result elapsed-ms interrupted closed]} (fetch-edn px "/timeout")]
            (is (= "IOException" (:class result)) (pr-str result))
            (is (str/includes? (str (:message result)) "timed out") (pr-str result))
            (is (< elapsed-ms 2000) (str elapsed-ms " ms"))
            (is (true? interrupted))
            (is (true? closed))))
        (testing "a client that disconnects cancels the upload of its handler"
          (let [{:keys [exit]} (fetch px "/disconnect" :max-time 0.5
                                      :args ["--http2-prior-knowledge"])]
            (is (not= 0 exit)))
          (let [result (deref handler-result 5000 :hung)
                stats (deref disconnect-stats 5000 nil)]
            (is (str/includes? (str (:message result)) "request ended") (pr-str result))
            (is (true? (deref (:interrupted stats) 5000 false)))
            (is (true? (deref (:closed stats) 5000 false)))))
        (finally
          (deliver release true))))))

;;; Reload and stop

(deftest reload-and-stop-during-upload-test
  (testing "a reload and a stop wait for a handler whose upload runs"
    (let [n (* 4 mib)
          uploading (promise)]
      (with-servers [up (start-upstream! digest-handler)]
        (let [port (util/free-port)
              handler (fn [req]
                        (let [[stream] (tracked-stream n)
                              slow (proxy [java.io.FilterInputStream] [stream]
                                     (read
                                       ([] (.read ^InputStream stream))
                                       ([b] (.read ^InputStream this ^bytes b 0 (alength ^bytes b)))
                                       ([b off len]
                                        (deliver uploading true)
                                        (Thread/sleep 5)
                                        (.read ^InputStream stream b off (min (long len) 16384)))))
                              resp (client/request req {:url (url (:port up))
                                                        :method :put
                                                        :body slow})]
                          {:status 200 :body (slurp (:body resp))}))
              config (fn [gen]
                       {:entrypoints {:http {:bind (str "127.0.0.1:" port) :tls false}}
                        :dispatch {:app {:handler handler
                                         :headers {:set {"x-generation" (str gen)}}}}})
              server (busker/start! (config 0))]
          (util/wait-for-port-open! "127.0.0.1" port)
          (let [in-flight (CompletableFuture/supplyAsync
                           (reify java.util.function.Supplier
                             (get [_] (fetch {:port port} "/" :max-time 30))))]
            (is (true? (deref uploading 5000 :timeout)))
            (is (= :activated (busker/reload! server (config 1))))
            (is (nil? (busker/stop! server)))
            (let [{:keys [status body]} (.get in-flight)]
              (is (= 200 status))
              (is (= {:length n :sha256 (pattern-digest n)}
                     (edn/read-string body))))))))))

(deftest interrupt-ignoring-stream-and-drain-test
  (testing "stopping a call closes an interrupt-ignoring stream off-loop and unblocks its producer"
    (let [close-count (AtomicInteger. 0)
          closed-on-worker (AtomicBoolean. false)
          read-exited (CountDownLatch. 1)
          close-latch (CountDownLatch. 1)
          stream (proxy [InputStream] []
                   (read
                     ([] -1)
                     ([_b _off _len]
                      (try
                        (loop []
                          (when-not (try (.await close-latch) true
                                         (catch InterruptedException _ false))
                            (recur)))
                        (throw (IOException. "stream closed"))
                        (finally
                          (.countDown read-exited)))))
                   (close []
                     (when (some? (worker-context/get-current-worker))
                       (.set closed-on-worker true))
                     (.incrementAndGet close-count)
                     (.countDown close-latch)))]
      (with-servers [raw (start-raw-upstream! (fn [_ _ ^Socket s]
                                                (Thread/sleep 500)
                                                (.close s))
                                              :drain-body? false)
                     px (start-server!
                         (fn [req]
                           (edn-response
                            (try (client/request req {:url (url (raw-port raw))
                                                      :method :post
                                                      :body stream
                                                      :timeout-ms 150})
                                 :no-error
                                 (catch Exception e (failure e))))))]
        (let [result (fetch-edn px "/")]
          (is (= "IOException" (:class result)) (pr-str result))
          (is (str/includes? (str (:message result)) "timed out") (pr-str result))
          (is (true? (.await read-exited 5 TimeUnit/SECONDS)) "producer exited after close")
          (is (= 1 (.get close-count)) "stream closed once")
          (is (false? (.get closed-on-worker)) "user stream close never ran on worker loop")))))

  (testing "an interrupt-consuming stream stops cleanly and idle? waits for the producer thread to exit"
    (let [wakes (AtomicInteger. 0)
          worker (reify pi/WorkerThread
                   (running? [_] true)
                   (wake [_] (.incrementAndGet wakes))
                   (send-msg [_ _] :accepted)
                   (send-required-msg [_ _] :accepted)
                   (count-msgs [_] 0)
                   (add-req [_ _ _] nil)
                   (reap-req [_ _] nil))
          registry (client-call/->Registry (java.util.HashMap.) (java.util.concurrent.ConcurrentHashMap.)
                                           (java.util.ArrayList.) (ConcurrentLinkedQueue.)
                                           (AtomicLong.) (AtomicInteger. 0) nil)
          entered-read (CountDownLatch. 1)
          allow-return (CountDownLatch. 1)
          close-count (AtomicInteger. 0)
          stream (proxy [InputStream] []
                   (read
                     ([] 65)
                     ([^bytes b off _len]
                      (.countDown entered-read)
                      ;; Consume any interrupt and still return data when released.
                      (loop []
                        (when-not (try (.await allow-return) true
                                       (catch InterruptedException _ false))
                          (recur)))
                      (aset b (int off) (byte 65))
                      1))
                   (close []
                     (.incrementAndGet close-count)))
          call (client-call/new-call worker registry 1 1
                                     {:url "http://127.0.0.1:1/"
                                      :upload {:stream stream :length nil}})]
      (.incrementAndGet ^AtomicInteger (:active-uploads registry))
      (let [producer (.start (.name (Thread/ofVirtual) "test-upload-producer")
                             ^Runnable #(#'client-call/run-upload! call))]
        (is (true? (.await entered-read 5 TimeUnit/SECONDS)))
        (client-call/close! registry call)
        (is (= 1 (.get close-count)) "stop closed the stream once")
        (is (false? (client-call/idle? registry))
            "registry is not idle while producer thread is still running")
        (.countDown allow-return)
        (.join producer 5000)
        (is (not (.isAlive producer)) "producer exited without blocking on credit acquire")
        (is (true? (client-call/idle? registry)) "registry becomes idle once producer exits")
        (is (pos? (.get wakes)) "producer exit wakes the worker")
        (is (= 1 (.get close-count)) "stream close ran exactly once"))))

  (testing "discarding :h2o/client-write settles the call and stops its upload"
    (let [close-count (AtomicInteger. 0)
          stream (proxy [InputStream] []
                   (read ([] -1) ([_ _ _] -1))
                   (close [] (.incrementAndGet close-count)))
          registry (client-call/->Registry (java.util.HashMap.) (java.util.concurrent.ConcurrentHashMap.)
                                           (java.util.ArrayList.) (ConcurrentLinkedQueue.)
                                           (AtomicLong.) (AtomicInteger. 0) nil)
          call (client-call/new-call nil registry 1 1
                                     {:url "http://127.0.0.1:1/"
                                      :upload {:stream stream :length nil}})]
      (client-call/discard! [:h2o/client-write call nil 0 false])
      (is (.isCompletedExceptionally ^CompletableFuture (:head call)))
      (is (= 1 (.get close-count))))))