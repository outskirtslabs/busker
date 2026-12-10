(ns ol.busker.client-shortcut-test
  "A Ring handler that returns the untouched body of an
  `ol.busker.client/request` response, with another status and other
  headers, sends that body from the shim with no body bytes in the JVM."
  {:clj-kondo/config '{:lint-as {ol.busker.proxy-fixtures/with-servers clojure.core/let
                                 ol.busker.client-shortcut-test/with-jvm-body-bytes clojure.core/fn}}}
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker.client :as client]
   [ol.busker.client-call :as client-call]
   [ol.busker.native.client :as native-client]
   [ol.busker.protocols :as p]
   [ol.busker.proxy-fixtures :refer [pattern-byte pattern-sha256 raw-port sha256 start-proxy!
                                     start-raw-upstream! with-servers write-ascii write-pattern!]]
   [ol.busker.test-utils :as util])
  (:import
   [java.io BufferedInputStream File InputStream IOException OutputStream]
   [java.net Socket]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.util.concurrent.atomic AtomicInteger AtomicLong AtomicReference]))

(set! *warn-on-reflection* true)

(def ^:private protocols
  [[:http :h1] [:http :h2c] [:https :h1] [:https :h2] [:https :h3]])

(defmacro ^:private with-jvm-body-bytes
  "Runs `body` with `counter` bound to an AtomicLong of the response body
  bytes that client calls copy into the JVM. Start the servers in `body`,
  because a worker keeps the body upcall it starts with."
  [[counter] & body]
  `(let [~counter (AtomicLong.)
         on-body# @#'client-call/on-body!]
     (with-redefs-fn {#'client-call/on-body!
                      (fn [registry# id# ptr# len# state# error#]
                        (when (= native-client/body-data state#)
                          (.addAndGet ~counter len#))
                        (on-body# registry# id# ptr# len# state# error#))}
       (fn [] ~@body))))

;;; Upstream

(defn- pattern-bytes
  ^bytes [^long offset ^long n]
  (let [b (byte-array n)]
    (dotimes [i n]
      (aset b i (unchecked-byte (pattern-byte (+ offset i)))))
    b))

(defn- write-chunks!
  "Writes `n` pattern bytes to `out` in chunks of the chunked transfer
  coding, without the last chunk."
  [^OutputStream out ^long n]
  (loop [sent 0]
    (when (< sent n)
      (let [len (min 65536 (- n sent))]
        (write-ascii out (format "%x\r\n" len))
        (.write ^OutputStream out ^bytes (pattern-bytes sent len))
        (write-ascii out "\r\n")
        (recur (+ sent len))))))

(defn- token-promise
  [tokens token]
  (get (swap! tokens update token #(or % (promise))) token))

(defn- respond!
  "Answers the request `head` by its path, with pattern bytes:

  - `/cl/<n>` and `/chunked/<n>`: `n` bytes with a content-length, or
    chunked.
  - `/cut/<n>/<sent>`: a content-length of `n`, then `sent` bytes and a
    close.
  - `/chunked-cut/<sent>`: a chunk of twice `sent` bytes, `sent` of them
    and a close. A close between chunks would end the body.
  - `/endless/<token>`: bytes until a write fails, which delivers `token`.
  - `/hold/<token>`: 1000 bytes of a million, then waits for the close,
    which delivers `token`.
  - `/after/<token>`: 1000 of 2000 bytes, then waits up to 5 s for `token`
    before the rest. Delivers `after-<token>` with whether `token` came."
  [tokens head ^OutputStream out ^Socket socket]
  (let [path (second (re-find #"^\S+ (\S+)" head))
        [_ kind a b] (str/split path #"/")
        cl-head #(str "HTTP/1.1 200 OK\r\nx-up: 1\r\ncontent-length: " % "\r\n\r\n")
        chunked-head "HTTP/1.1 200 OK\r\nx-up: 1\r\ntransfer-encoding: chunked\r\n\r\n"]
    (case kind
      "cl" (do (write-ascii out (cl-head a))
               (write-pattern! out (parse-long a) (AtomicLong.)))
      "chunked" (do (write-ascii out chunked-head)
                    (write-chunks! out (parse-long a))
                    (write-ascii out "0\r\n\r\n"))
      "cut" (do (write-ascii out (cl-head a))
                (write-pattern! out (parse-long b) (AtomicLong.))
                (.close socket))
      "chunked-cut" (let [sent (parse-long a)]
                      (write-ascii out chunked-head)
                      (write-ascii out (format "%x\r\n" (* 2 sent)))
                      (.write ^OutputStream out ^bytes (pattern-bytes 0 sent))
                      (.flush out)
                      (.close socket))
      "endless" (try
                  (write-ascii out (cl-head (* 1024 1024 1024 1024)))
                  (write-pattern! out Long/MAX_VALUE (AtomicLong.))
                  (catch IOException _
                    (deliver (token-promise tokens a) true)
                    (.close socket)))
      "hold" (do (write-ascii out (cl-head 1000000))
                 (write-pattern! out 1000 (AtomicLong.))
                 (try
                   (let [in (.getInputStream socket)]
                     (while (>= (.read in) 0)))
                   (catch IOException _ nil))
                 (deliver (token-promise tokens a) true)
                 (.close socket))
      "after" (do (write-ascii out (cl-head 2000))
                  (.write ^OutputStream out ^bytes (pattern-bytes 0 1000))
                  (.flush out)
                  (deliver (token-promise tokens (str "after-" a))
                           (deref (token-promise tokens a) 5000 false))
                  (.write ^OutputStream out ^bytes (pattern-bytes 1000 1000))
                  (.flush out)))))

(defn- start-pattern-upstream!
  "Starts a raw upstream that answers with [[respond!]]. Returns it and its
  atom of token promises."
  []
  (let [tokens (atom {})]
    {:server (start-raw-upstream! #(respond! tokens %1 %2 %3))
     :tokens tokens}))

(defn- upstream-url [up path]
  (str "http://127.0.0.1:" (raw-port (:server up)) path))

(defn- token [up t]
  (token-promise (:tokens up) t))

;;; Client

(defn- read-headers
  "Returns the header names in lower case to the last value of each, from
  the heads that curl wrote to `file`."
  [^File file]
  (if (.exists file)
    (into {}
          (keep #(when-let [[_ k v] (re-find #"^([^:\s]+):\s*(.*?)\s*$" %)]
                   [(str/lower-case k) v]))
          (str/split-lines (slurp file)))
    {}))

(defn- fetch
  "Sends one request over `[scheme proto]`. Returns the curl `:exit`, the
  `:status`, the `:headers`, the `:head-length` of the heads, and the
  `:length` and `:sha256` of what curl wrote as the body. With `-I` curl
  writes the head there too."
  [[scheme proto] ports path & {:keys [args max-time] :or {max-time 20}}]
  (let [dir (.toFile (Files/createTempDirectory "shortcut" (make-array FileAttribute 0)))
        head-file (io/file dir "head")
        body-file (io/file dir "body")]
    (try
      (let [{:keys [exit out]} (util/curl scheme (if (= :h2c proto) nil proto) (ports scheme) path
                                          :max-time max-time
                                          :args (cond-> (into ["-D" (str head-file) "-o" (str body-file)
                                                               "-w" "%{http_code}"]
                                                              args)
                                                  (= :h2c proto) (conj "--http2-prior-knowledge")))
            body (if (.exists body-file) (Files/readAllBytes (.toPath body-file)) (byte-array 0))]
        {:exit exit
         :status (parse-long out)
         :headers (read-headers head-file)
         :head-length (.length head-file)
         :continues (when (.exists head-file)
                      (count (re-seq #"(?m)^HTTP/\S+ 100(?:\s|$)" (slurp head-file))))
         :length (alength body)
         :sha256 (sha256 body)})
      (finally
        (run! #(.delete ^File %) [head-file body-file dir])))))

(defn- start-server!
  [handler]
  (start-proxy! {:n-workers 1
                 :proxy {:max-buffer-size 65536}
                 :dispatch {:app {:handler handler}}}))

(defn- call-of
  "Returns the client call of `resp`, a client call response."
  [resp]
  (.call ^ol.busker.client_call.UpstreamBody (:body resp)))

(defn- consumption
  "Returns what took the response body of `resp`, a client call response."
  [resp]
  (.get ^AtomicReference (:consumption_ (call-of resp))))

(defn- eventually
  "Returns the first value of `(f)` that `ok?` accepts within 5 s, or the
  last one."
  [ok? f]
  (loop [n 0]
    (let [v (f)]
      (if (or (ok? v) (>= n 100))
        v
        (do (Thread/sleep 50) (recur (inc n)))))))

;;; Shortcut

(def ^:private body-size (* 1024 1024))

(deftest rewrites-the-head-and-streams-the-body-in-c
  (let [expected-sha (pattern-sha256 body-size)]
    (with-jvm-body-bytes [jvm-bytes]
      (with-servers [up (start-pattern-upstream!)
                     px (start-server!
                         (fn [req]
                           (let [[_ mode path] (re-find #"^/([^/]+)(/.*)$" (:uri req))
                                 resp (client/request req {:url (upstream-url up path)})]
                             (when (= "read-first" mode)
                               (.read ^InputStream (:body resp)))
                             (-> resp
                                 (assoc :status 203)
                                 (update :headers dissoc "x-up")
                                 (assoc-in [:headers "x-served-by"] "busker")))))]
        (doseq [protocol protocols
                [path content-length] [[(str "/cl/" body-size) (str body-size)]
                                       [(str "/chunked/" body-size) nil]]]
          (testing (str protocol " " path)
            (let [{:keys [headers] :as result} (fetch protocol (:ports px) (str "/pass" path))]
              (is (= {:exit 0
                      :status 203
                      :served-by "busker"
                      :x-up nil
                      :content-length content-length
                      :length body-size
                      :sha256 expected-sha}
                     (-> result
                         (select-keys [:exit :status :length :sha256])
                         (assoc :served-by (get headers "x-served-by")
                                :x-up (get headers "x-up")
                                :content-length (get headers "content-length"))))))))
        (is (zero? (.get jvm-bytes)) "no response body byte entered the JVM")
        (testing "a body that the handler read takes the ordinary path"
          (is (= {:exit 0 :status 203 :length (dec body-size)}
                 (select-keys (fetch [:http :h1] (:ports px) (str "/read-first/cl/" body-size))
                              [:exit :status :length])))
          (is (pos? (.get jvm-bytes))))))))

(deftest streams-both-bodies-in-c-while-rewriting-the-head
  (let [n (* 4 body-size)
        handoff (atom nil)]
    (with-jvm-body-bytes [jvm-bytes]
      (with-servers [up (start-raw-upstream!
                         (fn [_ ^OutputStream out ^Socket socket]
                           (let [in (.getInputStream socket)
                                 first-byte (.read in)]
                             (write-ascii out (str "HTTP/1.1 200 OK\r\nContent-Length: " n
                                                   "\r\nX-Up: discard\r\nConnection: close\r\n\r\n"))
                             (.write out first-byte)
                             (when (deref @handoff 5000 nil)
                               (let [buf (byte-array 65536)]
                                 (loop [left (dec n)]
                                   (when (pos? left)
                                     (let [len (.readNBytes in buf 0 (int (min left (alength buf))))]
                                       (when (pos? len)
                                         (.write out buf 0 len)
                                         (recur (- left len))))))))
                             (.close socket)))
                         :drain-body? false)
                     px (start-server!
                         (fn [req]
                           (let [resp (client/request req {:url (str "http://127.0.0.1:" (raw-port up))
                                                           :method :post
                                                           :body (:body req)})
                                 call (call-of resp)]
                             (deliver @handoff {:upload (:upload call)
                                                :active (.get ^AtomicInteger (:active-uploads (:registry call)))})
                             (-> resp
                                 (assoc :status 203)
                                 (update :headers dissoc "x-up")
                                 (assoc-in [:headers "x-served-by"] "busker")))))]
        (let [^File file (.toFile (Files/createTempFile "native-upload" ".bin" (make-array FileAttribute 0)))
              expected-sha (pattern-sha256 n)]
          (try
            (with-open [out (io/output-stream file)]
              (write-pattern! out n (AtomicLong.)))
            (doseq [protocol protocols]
              (testing (str protocol)
                (reset! handoff (promise))
                (let [{:keys [headers] :as resp}
                      (fetch protocol (:ports px) "/" :args ["-X" "POST" "--data-binary" (str "@" file)
                                                             "-H" "Expect: 100-continue"])]
                  (is (= {:exit 0 :status 203 :length n :sha256 expected-sha
                          :served-by "busker" :x-up nil :continues 1}
                         (assoc (select-keys resp [:exit :status :length :sha256 :continues])
                                :served-by (get headers "x-served-by") :x-up (get headers "x-up"))))
                  (is (= {:upload nil :active 0} (deref @handoff 1000 :no-head))))))
            (finally
              (.delete file))))
        (is (zero? (.get jvm-bytes)) "no response body byte entered the JVM")))))

(deftest checks-framing-before-the-head
  (with-servers [up (start-pattern-upstream!)
                 px (start-server!
                     (fn [req]
                       (let [[_ mode arg path] (re-find #"^/([^/]+)/([^/]+)(/.*)$" (:uri req))
                             resp (client/request req {:url (upstream-url up path)})]
                         (case mode
                           "pass" resp
                           "length" (assoc-in resp [:headers "Content-Length"] arg)
                           "status" (assoc resp :status (parse-long arg))
                           "closed" (do (.close ^InputStream (:body resp)) resp)))))]
    (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
      (testing (str protocol " a content-length that differs from the upstream length, or a 101, answers 500")
        (doseq [path ["/length/10/cl/1000" "/status/101/cl/1000" "/status/99/cl/1000" "/closed/x/cl/1000"]]
          (is (= {:exit 0 :status 500}
                 (select-keys (fetch protocol (:ports px) path) [:exit :status]))
              path)))
      (testing (str protocol " a content-length on a body of unknown length must match it")
        (is (= {:exit 0 :status 200 :length 1000 :content-length "1000"}
               (let [r (fetch protocol (:ports px) "/length/1000/chunked/1000")]
                 (assoc (select-keys r [:exit :status :length])
                        :content-length (get-in r [:headers "content-length"])))))
        (doseq [declared [999 1001]]
          (let [{:keys [exit length]} (fetch protocol (:ports px) (str "/length/" declared "/chunked/1000"))]
            (is (not (zero? exit)) (str declared " bytes declared"))
            (is (< length 1001)))))
      (testing (str protocol " HEAD, 204, 205 and 304 send no body whatever the upstream sends")
        (let [r (fetch protocol (:ports px) "/pass/x/cl/1000" :args ["-I"])]
          (is (= {:exit 0 :status 200 :content-length "1000" :body-length 0}
                 (assoc (select-keys r [:exit :status])
                        :content-length (get-in r [:headers "content-length"])
                        :body-length (- (long (:length r)) (long (:head-length r)))))))
        (doseq [status [204 205 304]]
          (is (= {:exit 0 :status status :length 0}
                 (select-keys (fetch protocol (:ports px) (str "/status/" status "/cl/1000"))
                              [:exit :status :length])))))
      (testing (str protocol " the upstream still answers")
        (is (= {:exit 0 :status 200 :length 1000}
               (select-keys (fetch protocol (:ports px) "/pass/x/cl/1000") [:exit :status :length])))))))

(deftest a-failed-upstream-body-fails-the-response
  (with-servers [up (start-pattern-upstream!)
                 px (start-server! (fn [req] (client/request req {:url (upstream-url up (:uri req))})))]
    (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
            path ["/cut/1000000/100000" "/chunked-cut/100000"]]
      (testing (str protocol " " path)
        (let [{:keys [exit length]} (fetch protocol (:ports px) path)]
          (is (not (zero? exit)))
          (is (<= length 100000)))))))

(deftest a-client-that-goes-away-cancels-the-upstream
  (with-servers [up (start-pattern-upstream!)
                 px (start-server! (fn [req] (client/request req {:url (upstream-url up (:uri req))})))]
    (doseq [[i protocol] (map-indexed vector [[:http :h1] [:https :h2] [:https :h3]])]
      (testing (str protocol)
        (let [{:keys [exit]} (fetch protocol (:ports px) (str "/endless/" i)
                                    :max-time 1 :args ["--limit-rate" "512K"])]
          (is (= 28 exit) "curl timed out")
          (is (true? (deref (token up (str i)) 5000 false)) "the upstream connection closed"))))))

;;; Sibling calls

(deftest closes-the-calls-that-a-response-does-not-use
  (let [calls (atom {})]
    (with-servers [up (start-pattern-upstream!)
                   px (start-server!
                       (fn [req]
                         (let [call #(client/request req {:url (upstream-url up %)})]
                           (case (:uri req)
                             "/retry"
                             (do (call "/hold/retry")
                                 (call "/after/retry"))

                             "/ordinary"
                             (let [unread (call "/cl/1000")]
                               (swap! calls assoc :ordinary unread)
                               {:status 200 :body "ok"})

                             "/stream"
                             (let [a (call "/cl/1000")
                                   b (call "/cl/1000")]
                               (swap! calls assoc :read a :unread b)
                               {:status 200 :body (BufferedInputStream. (:body a))})

                             "/emitter"
                             (let [a (call "/cl/1000")
                                   emitter (:ol.busker.request/emitter req)]
                               (swap! calls assoc :emitted a)
                               (Thread/startVirtualThread
                                (fn []
                                  (Thread/sleep 200)
                                  (p/emit! emitter (.readAllBytes ^InputStream (:body a)) {:end? true})))
                               {:status 200 :body emitter})))))]
      (testing "an unread call goes when a shortcut response starts, not when the request ends"
        (is (= {:exit 0 :status 200 :length 2000}
               (select-keys (fetch [:http :h1] (:ports px) "/retry") [:exit :status :length])))
        (is (true? (deref (token up "after-retry") 5000 :timeout))))
      (testing "an unread call goes when an ordinary response ends"
        (is (= 200 (:status (fetch [:http :h1] (:ports px) "/ordinary"))))
        (is (= :released (eventually #{:released} #(.get ^AtomicReference (:phase_ (call-of (:ordinary @calls))))))))
      (testing "a body that the response reads works, and the unread call goes"
        (is (= {:exit 0 :status 200 :length 1000}
               (select-keys (fetch [:http :h1] (:ports px) "/stream") [:exit :status :length])))
        (is (= :closed (eventually #{:closed} #(consumption (:unread @calls))))))
      (testing "a call stays while the response emitter is open"
        (is (= {:exit 0 :status 200 :length 1000}
               (select-keys (fetch [:http :h1] (:ports px) "/emitter") [:exit :status :length])))
        (is (= :jvm-stream (consumption (:emitted @calls))))))))
