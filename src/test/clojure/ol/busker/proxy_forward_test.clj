(ns ol.busker.proxy-forward-test
  "A Ring handler that returns `ol.busker.proxy/forward` hands the request to
  stock `lib/core/proxy.c`, which streams the upload and the response in C."
  {:clj-kondo/config '{:lint-as {ol.busker.proxy-fixtures/with-servers clojure.core/let
                                 ol.busker.proxy-forward-test/with-jvm-byte-counts clojure.core/fn
                                 ol.busker.proxy-forward-test/with-logged clojure.core/fn}}}
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [are deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.buffer-pool :as bp]
   [ol.busker.generation :as generation]
   [ol.busker.internal.protocols :as pi]
   [ol.busker.protocols :as p]
   [ol.busker.proxy :as proxy]
   [ol.busker.proxy-config :as proxy-config]
   [ol.busker.proxy-fixtures :refer [fetch fetch-edn localhost-ca-file proxy-server-config
                                     start-proxy! start-upstream! upstream-url with-servers]]
   [ol.busker.request :as request]
   [ol.busker.response :as response]
   [ol.busker.response-queue :as response-queue]
   [ol.busker.test-utils :as util]
   [ol.busker.worker-mailbox :as mailbox]
   [taoensso.trove :as trove])
  (:import
   [java.io BufferedInputStream ByteArrayOutputStream EOFException File InputStream OutputStream]
   [java.net InetAddress ServerSocket Socket]
   [java.nio.charset StandardCharsets]
   [java.nio.file Files]
   [java.security MessageDigest]
   [java.time Duration]
   [java.util HexFormat Random]
   [java.util.concurrent.atomic AtomicBoolean]))

(set! *warn-on-reflection* true)

(def ^:private protocols
  [[:http :h1] [:http :h2c] [:https :h1] [:https :h2] [:https :h3]])

(defn- forward-error-ids
  [opts]
  (try
    (proxy/forward opts)
    #{}
    (catch clojure.lang.ExceptionInfo e
      (set (map :error (:errors (ex-data e)))))))

(deftest forward-options-test
  (testing "compiles the URL, the method and the header edits in the order H2O runs them"
    (let [compiled (proxy/forward {:url "http://127.0.0.1:9000/v2/items?a=1"
                                   :method :put
                                   :headers {:append {"X-Trace" "b"}
                                             :set {"x-b" "2\t3" "X-A" "1"}
                                             :unset ["Authorization"]}})]
      (is (not (associative? compiled))
          "Forward values are non-associative so middleware cannot mutate validated fields")
      (is (thrown? ClassCastException (assoc compiled :method "BAD")))
      (is (= {:url "http://127.0.0.1:9000/v2/items?a=1"
              :method "PUT"
              :headers [[:unset "authorization" nil]
                        [:set "x-a" "1"]
                        [:set "x-b" "2\t3"]
                        [:append "x-trace" "b"]]}
             (proxy-config/forward->map compiled))))
    (is (= {:url "https://[unix:/run/app.sock]/" :method "PROPFIND" :headers []}
           (proxy-config/forward->map
            (proxy/forward {:url "https://[unix:/run/app.sock]/" :method "PROPFIND"}))))
    (is (= {:url "http://[unix:/tmp/café.sock]/v1" :method nil :headers []}
           (proxy-config/forward->map
            (proxy/forward {:url "http://[unix:/tmp/café.sock]/v1"})))
        "UTF-8 Unix socket filenames are valid")
    (is (nil? (:method (proxy-config/forward->map
                        (proxy/forward {:url "http://example.com" :method nil :headers nil}))))
        "nil options keep the method and the headers of the request"))

  (testing "rejects an invalid URL"
    (are [url] (= #{::proxy-config/forward-url-invalid} (forward-error-ids {:url url}))
      nil
      ""
      "/v2/items"
      "ftp://example.com/"
      "masque://example.com/"
      "http://"
      "http://127.0.0.1/a#frag"
      "http://127.0.0.1/a b"
      "http://127.0.0.1/a\r\nb"
      "http://127.0.0.1/api\u0000/private"
      "http://127.0.0.1/café"
      (str "http://[unix:/" (apply str (repeat 200 "a")) "]/")))

  (testing "rejects an invalid method"
    (are [method] (= #{::proxy-config/forward-method-invalid}
                     (forward-error-ids {:url "http://127.0.0.1/" :method method}))
      "GE T"
      ""
      1))

  (testing "rejects header edits of host and framing headers in any letter case"
    (are [headers] (= #{::proxy-config/forward-header-prohibited}
                      (forward-error-ids {:url "http://127.0.0.1/" :headers headers}))
      {:set {"Host" "evil.example"}}
      {:set {"content-length" "1"}}
      {:unset ["Transfer-Encoding"]}
      {:append {"CONNECTION" "close"}}))

  (testing "rejects malformed header edits"
    (are [headers] (= #{::proxy-config/forward-headers-invalid}
                      (forward-error-ids {:url "http://127.0.0.1/" :headers headers}))
      {:add {"x-a" "1"}}
      {:set {"x a" "1"}}
      {:set {"x-a" "1\r\nx-b: 2"}}
      {:set {"x-a" "1\u0000"}}
      {:set {"x-a" "\u0007"}}
      {:set {"x-a" 1}}
      {:unset "x-a"}
      ["x-a"]))

  (testing "rejects other shapes"
    (is (= #{::proxy-config/forward-invalid} (forward-error-ids "http://127.0.0.1/")))
    (is (= #{::proxy-config/forward-option-unsupported}
           (forward-error-ids {:url "http://127.0.0.1/" :path "/x"}))))

  (testing "errors leave out the URL and header values"
    (let [data (try (proxy/forward {:url "http://127.0.0.1/?token=secret#x"
                                    :headers {:set {"x-a" "secret\n"}}})
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= 2 (count (:errors data))))
      (is (not (str/includes? (pr-str data) "secret"))))))

;;; Upstreams

(defn- echo-handler
  "Answers with the EDN of `id` and what the upstream request looked like."
  [id]
  (fn [req]
    {:status 200
     :headers {"content-type" "application/edn"}
     :body (pr-str {:id id
                    :method (:request-method req)
                    :uri (:uri req)
                    :query (:query-string req)
                    :host (:server-name req)
                    :headers (:headers req)})}))

(defn- start-echo-upstream!
  [id & opts]
  (apply start-upstream! id :handler (echo-handler id) opts))

(defn- forward-route
  "A route whose handler forwards each request with the options that `f`
  returns for it."
  [f & {:as route}]
  (merge {:handler (fn [req] (proxy/forward (f req)))} route))

(deftest forward-test
  (with-servers [up (start-echo-upstream! :plain)
                 px (start-proxy!
                     {:dispatch {:bff (forward-route
                                       (fn [req]
                                         {:url (str (upstream-url up) "/v2" (:uri req) "?" (:query-string req))
                                          :method :put
                                          :headers {:set {"x-user" "7"}
                                                    :unset ["user-agent"]
                                                    :append {"x-trace" "b"}}}))}})]
    (doseq [protocol protocols]
      (testing (str "over " protocol ", the upstream gets the rewritten method, URL and headers, and the target host")
        (let [{:keys [id method uri query host headers]}
              (fetch-edn protocol (:ports px) "/items?q=1" :args ["-H" "x-trace: a"])]
          (is (= :plain id))
          (is (= :put method))
          (is (= "/v2/items" uri))
          (is (= "q=1" query))
          (is (= "127.0.0.1" host))
          (is (= {"x-user" "7" "x-trace" "a, b"} (select-keys headers ["x-user" "x-trace"])))
          (is (not (contains? headers "user-agent")))
          (is (= "127.0.0.1" (get headers "x-forwarded-for"))))))
    (testing "a lowercase wire method 'head' is not HEAD and can forward with a non-HEAD override"
      (let [{:keys [id method uri]}
            (fetch-edn [:http :h1] (:ports px) "/items?q=1" :args ["-X" "head"])]
        (is (= :plain id))
        (is (= :put method))
        (is (= "/v2/items" uri))))))

(deftest forward-to-https-and-unix-socket-test
  (let [socket-path (util/temp-unix-socket-path)]
    (with-servers [tls-up (start-echo-upstream! :tls :tls true)
                   unix-up (start-echo-upstream! :unix :unix-socket socket-path)
                   px (start-proxy!
                       {:proxy {:tls {:ca-file localhost-ca-file}}
                        :dispatch {:tls {:match {:path "/tls"}
                                         :handler (fn [_] (proxy/forward
                                                           {:url (upstream-url tls-up :scheme "https"
                                                                               :host "localhost" :path "/secure")}))}
                                   :unix {:match {:path "/unix"}
                                          :handler (fn [_] (proxy/forward
                                                            {:url (str "http://[unix:" (:unix-socket unix-up) "]/local?x=1")}))}}})]
      (testing "an https upstream that the top-level :proxy trust verifies"
        (doseq [protocol [[:http :h1] [:https :h3]]]
          (is (= {:id :tls :uri "/secure"}
                 (select-keys (fetch-edn protocol (:ports px) "/tls") [:id :uri])))))
      (testing "a Unix socket upstream"
        (doseq [protocol [[:http :h1] [:https :h2]]]
          (is (= {:id :unix :uri "/local" :query "x=1"}
                 (select-keys (fetch-edn protocol (:ports px) "/unix") [:id :uri :query]))))))))

(defn- response-head
  "Sends one request and returns its status and headers, with names in lower
  case."
  [[scheme proto] ports path]
  (let [result (util/curl scheme proto (ports scheme) path :args ["-o" "/dev/null" "-D" "-"])
        [status-line & lines] (str/split-lines (:out result))]
    (is (= 0 (:exit result)) (:err result))
    {:status (parse-long (second (str/split status-line #" ")))
     :headers (into {} (for [line lines
                             :let [[k v] (str/split line #":\s*" 2)]
                             :when v]
                         [(str/lower-case k) (str/trim v)]))}))

(deftest location-rewrite-test
  (testing "an absolute Location to the upstream keeps the slash before its path"
    (let [up-port (promise)]
      (with-servers [up (start-upstream! :redirect
                                         :handler (fn [_]
                                                    {:status 302
                                                     :headers {"location" (str "http://127.0.0.1:" @up-port "/next?x=1")}}))
                     px (start-proxy!
                         {:dispatch {:bff (forward-route (fn [_] {:url (str (upstream-url up) "/old")}))}})]
        (deliver up-port (:port up))
        (let [{:keys [http https]} (:ports px)
              location (fn [protocol]
                         (let [{:keys [status headers]} (response-head protocol (:ports px) "/")]
                           {:status status :location (get headers "location")}))]
          (is (= {:status 302 :location (str "http://127.0.0.1:" http "/next?x=1")}
                 (location [:http :h1])))
          (is (= {:status 302 :location (str "https://localhost.examp1e.net:" https "/next?x=1")}
                 (location [:https :h2]))))))))

;;; Uploads and large responses stream in C

(defn- read-line!
  "Reads one line of `in` as ISO-8859-1, without its CRLF."
  ^String [^InputStream in]
  (let [out (ByteArrayOutputStream.)]
    (loop []
      (let [b (.read in)]
        (cond
          (neg? b) (throw (EOFException. "upstream request ended"))
          (= 10 b) (str/replace (.toString out StandardCharsets/ISO_8859_1) #"\r$" "")
          :else (do (.write out b) (recur)))))))

(defn- read-request-head
  [^InputStream in]
  (let [[method target] (str/split (read-line! in) #" ")]
    (loop [headers {}]
      (let [line (read-line! in)]
        (if (str/blank? line)
          {:method method :target target :headers headers}
          (let [[k v] (str/split line #":\s*" 2)]
            (recur (assoc headers (str/lower-case k) v))))))))

(defn- digest-bytes!
  "Reads `n` bytes of `in` into `digest`."
  [^InputStream in ^MessageDigest digest n]
  (let [buf (byte-array 65536)]
    (loop [left (long n)]
      (when (pos? left)
        (let [r (.read in buf 0 (int (min left (alength buf))))]
          (when (neg? r) (throw (EOFException. "upstream request body ended")))
          (.update digest buf 0 r)
          (recur (- left r)))))))

(defn- digest-body!
  "Reads the request body of `head` from `in` into `digest`, with a
  content-length or chunked. Returns its byte count."
  [in head digest]
  (let [{:strs [content-length transfer-encoding]} (:headers head)]
    (cond
      content-length
      (let [n (parse-long content-length)] (digest-bytes! in digest n) n)

      (= "chunked" (some-> transfer-encoding str/lower-case))
      (loop [total 0]
        (let [size (Long/parseLong (first (str/split (read-line! in) #";")) 16)]
          (if (zero? size)
            (do (while (not (str/blank? (read-line! in))))
                total)
            (do (digest-bytes! in digest size)
                (read-line! in)
                (recur (+ total size))))))

      :else 0)))

(defn- hex
  [^bytes b]
  (.formatHex (HexFormat/of) b))

(defn- sha256
  [^bytes b]
  (hex (.digest (MessageDigest/getInstance "SHA-256") b)))

(defn- pattern-bytes
  "Returns the first `n` bytes of a repeating pattern."
  ^bytes [n]
  (let [b (byte-array n)]
    (dotimes [i n] (aset b i (unchecked-byte (mod i 251))))
    b))

(defn- write-ascii
  [^OutputStream out ^String s]
  (.write out (.getBytes s StandardCharsets/ISO_8859_1))
  (.flush out))

(defn- serve-raw!
  "Reads one request and answers `100 Continue` first when it expects it.
  Answers `/big?n=N` with N pattern bytes, and any other target with the EDN
  of the request: method, target, expect header, body bytes and SHA-256."
  [^Socket socket requests]
  (with-open [socket socket]
    (let [in (BufferedInputStream. (.getInputStream socket))
          out (.getOutputStream socket)
          head (read-request-head in)
          expect (get-in head [:headers "expect"])
          _ (when (= "100-continue" (some-> expect str/lower-case))
              (write-ascii out "HTTP/1.1 100 Continue\r\n\r\n"))
          digest (MessageDigest/getInstance "SHA-256")
          n (digest-body! in head digest)
          seen {:method (:method head) :target (:target head) :expect expect
                :bytes n :sha256 (hex (.digest digest))}]
      (swap! requests conj seen)
      (let [^bytes body (if-let [[_ size] (re-matches #"/big\?n=(\d+)" (:target head))]
                          (pattern-bytes (parse-long size))
                          (.getBytes (pr-str seen) StandardCharsets/UTF_8))]
        (write-ascii out (str "HTTP/1.1 200 OK\r\ncontent-length: " (alength body)
                              "\r\nconnection: close\r\n\r\n"))
        (.write out body)
        (.flush out)))))

(defn- start-raw-upstream!
  "Starts an HTTP/1.1 upstream on a plain socket, so the bytes it reads and
  writes never pass through Busker. Records each request in `:requests`."
  []
  (let [server (ServerSocket. 0 50 (InetAddress/getByName "127.0.0.1"))
        requests (atom [])]
    (Thread/startVirtualThread
     (fn []
       (try
         (loop []
           (let [socket (.accept server)]
             (Thread/startVirtualThread #(try (serve-raw! socket requests)
                                              (catch Exception _ nil)))
             (recur)))
         (catch Exception _ nil))))
    {:server server :port (.getLocalPort server) :requests requests}))

(defn- temp-file
  ^File []
  (doto (File/createTempFile "busker-forward-" ".bin") (.deleteOnExit)))

(defn- chunk-length
  [^bytes chunk]
  (if chunk (alength chunk) 0))

(defmacro ^:private with-jvm-byte-counts
  "Runs `body` with `counts` bound to an atom of the request body bytes that
  Busker gives a handler, and of the response writers it creates."
  [[counts] & body]
  `(let [~counts (atom {:body-bytes 0 :writers 0})
         set-channel# request/set-req-body-channel
         create-writer# response-queue/create-response-writer]
     (with-redefs [request/set-req-body-channel
                   (fn [& args#]
                     (update (apply set-channel# args#) :write-chunk
                             (fn [write#]
                               (fn [chunk# last?#]
                                 (swap! ~counts update :body-bytes + (chunk-length chunk#))
                                 (write# chunk# last?#)))))
                   response-queue/create-response-writer
                   (fn [& args#]
                     (swap! ~counts update :writers inc)
                     (apply create-writer# args#))]
       ~@body)))

(deftest upload-streams-in-c-test
  (let [upload (let [b (byte-array (* 8 1024 1024))] (.nextBytes (Random. 42) b) b)
        file (temp-file)]
    (io/copy upload file)
    (with-jvm-byte-counts [counts]
      (with-servers [up (start-raw-upstream!)
                     px (start-proxy!
                         {:dispatch {:bff (forward-route
                                           (fn [req] {:url (str (upstream-url up) (:uri req)
                                                                (some->> (:query-string req) (str "?")))}))
                                     :read {:match {:path "/read"}
                                            :handler (fn [req] {:status 200 :body (slurp (:body req))})}}})]
        (doseq [[[scheme proto :as protocol] curl-args]
                [[[:http :h1] ["--data-binary" (str "@" file) "-H" "Expect: 100-continue"]]
                 [[:https :h2] ["--data-binary" (str "@" file) "-H" "Expect: 100-continue"]]
                 [[:https :h3] ["--data-binary" (str "@" file)]]
                 [[:http :h1] ["-T" (str file)]]
                 [[:https :h2] ["-T" (str file)]]]]
          (testing (str protocol " " (first curl-args))
            (let [result (util/curl scheme proto (get (:ports px) scheme) "/upload"
                                    :max-time 30
                                    :args (into ["-v" "--expect100-timeout" "25"] curl-args))
                  seen (edn/read-string (:out result))]
              (is (= 0 (:exit result)) (:err result))
              (is (= {:method (if (= "-T" (first curl-args)) "PUT" "POST")
                      :target "/upload"
                      :bytes (alength upload)
                      :sha256 (sha256 upload)}
                     (dissoc seen :expect)))
              (when (some #{"Expect: 100-continue"} curl-args)
                (is (= "100-continue" (:expect seen)) "the upstream gets the expectation")
                (is (re-find #"< HTTP/[0-9.]+ 100" (:err result))
                    "the client gets the upstream's 100 Continue")))))
        (testing "a large upstream response reaches the client whole"
          (let [size (* 4 1024 1024)
                out (temp-file)]
            (try
              (doseq [[scheme proto :as protocol] [[:http :h1] [:https :h2] [:https :h3]]]
                (testing (str protocol)
                  (let [result (util/curl scheme proto (get (:ports px) scheme) (str "/big?n=" size)
                                          :max-time 30 :args ["-o" (str out)])]
                    (is (= 0 (:exit result)) (:err result))
                    (is (= (sha256 (pattern-bytes size))
                           (sha256 (Files/readAllBytes (.toPath out))))))))
              (finally (io/delete-file out true)))))
        (testing "no upload or response body byte entered the JVM"
          (is (= {:body-bytes 0 :writers 0} @counts)))
        (testing "while the count sees the body of a handler that reads it"
          (is (= {:status 200 :body "abc"}
                 (fetch [:http :h1] (:ports px) "/read" :args ["--data-binary" "abc"])))
          (is (= 3 (:body-bytes @counts))))))))

;;; Handler thread, access log and rejections

(deftest handler-thread-ends-before-the-upstream-answers-test
  (let [release (promise)
        handler-thread (promise)
        config (fn [up reloaded?]
                 {:dispatch (cond-> {:bff {:handler (fn [_]
                                                      (deliver handler-thread (Thread/currentThread))
                                                      (proxy/forward {:url (upstream-url up)}))}}
                              reloaded? (assoc :other {:match {:path "/other"}
                                                       :handler (fn [_] {:status 204})}))})
        kept-before (count @@#'generation/failed-retirements_)]
    (with-servers [up (start-upstream! :slow :handler (fn [_]
                                                        @release
                                                        {:status 200 :body "late"}))
                   px (start-proxy! (config up false))]
      (let [response (future (fetch [:http :h1] (:ports px) "/"))
            ^Thread thread (deref handler-thread 5000 nil)]
        (try
          (is (some? thread))
          (when thread
            (is (.join thread (Duration/ofSeconds 5))
                "the handler thread ends while the upstream holds the response"))
          (is (not (realized? response)))
          (testing "a reload keeps the previous generation for the forwarded request"
            (is (= :activated (busker/reload! (:server px) (proxy-server-config (:ports px) (config up true))))))
          (finally (deliver release true)))
        (is (= {:status 200 :body "late"} @response))))
    (is (= kept-before (count @@#'generation/failed-retirements_)))))

(defn- await-events
  [events_ n]
  (let [deadline (+ (System/currentTimeMillis) 5000)]
    (loop []
      (if (or (<= n (count @events_)) (< deadline (System/currentTimeMillis)))
        @events_
        (do (Thread/sleep 10) (recur))))))

(deftest on-log-test
  (testing "the route's :on-log gets the client URI, the forwarded URI and the upstream byte counts"
    (let [events_ (atom [])]
      (with-servers [up (start-upstream! :log :handler (fn [_] {:status 201 :body "from upstream"}))
                     px (start-proxy!
                         {:dispatch {:bff (forward-route
                                           (fn [req] {:url (str (upstream-url up) "/v2" (:uri req) "?" (:query-string req))})
                                           :on-log #(swap! events_ conj %))}})]
        (is (= {:status 201 :body "from upstream"} (fetch [:http :h1] (:ports px) "/items?id=7")))
        (let [[event :as events] (await-events events_ 1)]
          (is (= 1 (count events)))
          (is (= {:route-id :bff
                  :status 201
                  :request-method :get
                  :original-uri "/items?id=7"
                  :uri "/v2/items?id=7"
                  :bytes-sent 13}
                 (select-keys event [:route-id :status :request-method :original-uri :uri :bytes-sent])))
          (is (< (count "GET /v2/items?id=7 HTTP/1.1\r\n") (:upstream-bytes-sent event) 4096))
          (is (< (count "HTTP/1.1 201\r\n") (:upstream-bytes-received event) 4096)))))))

(defmacro ^:private with-logged
  "Runs `body` with `logged` bound to an atom of the `[level id]` of each
  trove event."
  [[logged] & body]
  `(let [~logged (atom [])]
     (with-redefs [trove/*log-fn* (fn [_ns# _coords# level# id# _lazy#]
                                    (swap! ~logged conj [level# id#]))]
       ~@body)))

(defn- await-logged
  [logged_ entry]
  (let [deadline (+ (System/currentTimeMillis) 5000)]
    (loop []
      (cond
        (some #{entry} @logged_) true
        (< deadline (System/currentTimeMillis)) false
        :else (do (Thread/sleep 10) (recur))))))

(deftest rejected-forward-test
  (let [upstream-requests (atom 0)]
    (with-logged [logged]
      (with-servers [up (start-upstream! :never :handler (fn [_]
                                                           (swap! upstream-requests inc)
                                                           {:status 200 :body "upstream"}))
                     px (start-proxy!
                         {:dispatch
                          {:read {:match {:path "/read"}
                                  :handler (fn [req]
                                             (slurp (:body req))
                                             (proxy/forward {:url (upstream-url up)}))}
                           :hint {:match {:path "/hint"}
                                  :handler (fn [req]
                                             (p/emit! (:ol.busker.request/emitter req)
                                                      {:status 103 :headers {"link" "</a.css>; rel=preload"}})
                                             (proxy/forward {:url (upstream-url up)}))}
                           :head {:match {:path "/head"}
                                  :handler (fn [req]
                                             (p/emit! (:ol.busker.request/emitter req) {:status 200} {:flush? true})
                                             (proxy/forward {:url (upstream-url up)}))}
                           :url {:match {:path "/url"}
                                 :handler (fn [_] (proxy/forward {:url "ftp://127.0.0.1/"}))}
                           :host {:match {:path "/host"}
                                  :handler (fn [_] (proxy/forward {:url (upstream-url up)
                                                                   :headers {:set {"Host" "evil.example"}}}))}
                           :to-head {:match {:path "/to-head"}
                                     :handler (fn [_] (proxy/forward {:url (upstream-url up) :method :head}))}
                           :to-get {:match {:path "/to-get"}
                                    :handler (fn [_] (proxy/forward {:url (upstream-url up) :method :get}))}
                           :worker-reject {:match {:path "/worker-reject"}
                                           :handler (fn [_] (proxy-config/->Forward "http://127.0.0.1/#bad" nil []))}}})]
        ;; start-upstream! waits for a first answer of the upstream
        (reset! upstream-requests 0)
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
          (testing (str protocol)
            (testing "after a read of :body"
              (reset! logged [])
              (is (= 500 (:status (fetch protocol (:ports px) "/read" :args ["--data-binary" "abc"]))))
              (is (await-logged logged [:error ::response/response-failed])))
            (testing "after an informational response"
              (reset! logged [])
              (is (= 500 (:status (fetch protocol (:ports px) "/hint"))))
              (is (await-logged logged [:error ::response/response-failed])))
            (testing "with an invalid URL or a host edit"
              (doseq [path ["/url" "/host"]]
                (reset! logged [])
                (is (= 500 (:status (fetch protocol (:ports px) path))))
                (is (await-logged logged [:error ::request/handler-failed]))))
            (testing "when crossing HEAD method framing"
              (reset! logged [])
              (is (= 500 (:status (fetch protocol (:ports px) "/to-head"))))
              (is (await-logged logged [:error ::response/response-failed]))
              (reset! logged [])
              (is (= 500 (:status (fetch protocol (:ports px) "/to-head" :args ["-X" "head"]))))
              (is (await-logged logged [:error ::response/response-failed]))
              (reset! logged [])
              (is (= 500 (:status (fetch protocol (:ports px) "/to-get" :args ["--head"]))))
              (is (await-logged logged [:error ::response/response-failed])))
            (testing "when rejected on the worker during an unread upload"
              (reset! logged [])
              (let [tmp (File/createTempFile "busker-worker-reject-" ".bin")]
                (try
                  (spit tmp (apply str (repeat (* 256 1024) "u")))
                  (let [result (fetch protocol (:ports px) "/worker-reject"
                                      :args ["--data-binary" (str "@" (.getAbsolutePath tmp))
                                             "-H" "Expect:"])]
                    (is (= 500 (:status result)))
                    (is (await-logged logged [:error ::request/forward-rejected])))
                  (finally
                    (.delete tmp)))))))
        (testing "after a final head, the response ends with an error"
          (reset! logged [])
          (let [result (util/curl :http :h1 (get-in px [:ports :http]) "/head")]
            (is (not= 0 (:exit result)) "curl sees the response end early"))
          (is (await-logged logged [:error ::response/response-failed])))
        (is (= 0 @upstream-requests))))))

(deftest forward-interrupted-mailbox-reservation-responds-500-test
  (testing "an interruption while waiting for mailbox capacity publishes a 500 before restoring the interrupt flag"
    (let [pool (bp/create-stream-pool 8)
          m (mailbox/create)
          interrupted-once_ (AtomicBoolean. false)
          published_ (atom [])
          released_ (atom 0)
          req-worker (reify
                       clojure.lang.ILookup
                       (valAt [_ k]
                         (case k
                           :stream-pool pool
                           :fixed-body-limit 0
                           :reserve-command! (fn [_ wait? cancelled?]
                                               (if (.compareAndSet interrupted-once_ false true)
                                                 (throw (InterruptedException. "mailbox wait interrupted"))
                                                 (mailbox/reserve! m wait? cancelled?)))
                           :publish-command! (fn [_ permit msg]
                                               (swap! published_ conj
                                                      {:interrupted? (.isInterrupted (Thread/currentThread))
                                                       :command msg})
                                               (mailbox/publish! m permit msg))
                           :release-command! (fn [_ permit]
                                               (swap! released_ inc)
                                               (mailbox/release! m permit))
                           :wake-command-waiters! (fn [_] (mailbox/wake-waiters! m))
                           nil))
                       (valAt [this k not-found] (or (.valAt this k) not-found))
                       pi/WorkerThread
                       (running? [_] true)
                       (wake [_] nil)
                       (send-msg [_ _] (throw (AssertionError. "unexpected send-msg")))
                       (send-required-msg [_ _] (throw (AssertionError. "unexpected send-required-msg")))
                       (count-msgs [_] 0)
                       (add-req [_ _ _] nil)
                       (reap-req [_ _] nil))
          req (pi/->Request req-worker {:output-buffer-size 65536} nil {:request-method :get} nil nil 1 1)
          emitter (response/new-response-emitter req (fn [f] (f)))
          forward (proxy/forward {:url "http://127.0.0.1/"})]
      (with-logged [logged]
        (try
          (response/send-ring-response! emitter forward)
          (is (true? (Thread/interrupted)) "interrupt status is restored after handling")
          (is (not (p/open? emitter)) "fallback 500 closes the emitter")
          (is (p/committed? emitter) "fallback 500 commits the response")
          (is (= 1 (count @published_)))
          (let [{:keys [interrupted? command]} (first @published_)
                record (peek command)]
            (is (false? interrupted?) "fallback 500 publishes before the interrupt flag is restored")
            (is (= :h2o/output (first command)))
            (is (= 500 (get-in record [:head :status])))
            (is (= (count "Internal Server Error") (:bytes record)))
            (is (= (:seq record) (:end-prefix @(:state_ (response/writer-if-created emitter))))))
          (is (zero? @released_))
          (is (some #{[:error ::response/response-failed]} @logged))
          (finally
            (when-let [writer (response/writer-if-created emitter)]
              (response-queue/on-cleanup writer))
            (bp/retire! pool)
            (Thread/interrupted)))))))
