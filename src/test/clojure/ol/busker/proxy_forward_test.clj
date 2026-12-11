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
              :path nil
              :host nil
              :method "PUT"
              :headers [[:unset "authorization" nil]
                        [:set "x-a" "1"]
                        [:set "x-b" "2\t3"]
                        [:append "x-trace" "b"]]}
             (proxy-config/forward->map compiled))))
    (is (= {:url "https://[unix:/run/app.sock]/" :path nil :host nil :method "PROPFIND" :headers []}
           (proxy-config/forward->map
            (proxy/forward {:url "https://[unix:/run/app.sock]/" :method "PROPFIND"}))))
    (is (= {:url "http://[unix:/tmp/café.sock]/v1" :path nil :host nil :method nil :headers []}
           (proxy-config/forward->map
            (proxy/forward {:url "http://[unix:/tmp/café.sock]/v1"})))
        "UTF-8 Unix socket filenames are valid")
    (is (nil? (:method (proxy-config/forward->map
                        (proxy/forward {:url "http://example.com" :method nil :headers nil}))))
        "nil options keep the method and the headers of the request"))

  (testing "compiles the path and host of a forward to a route"
    (is (= {:url nil
            :path "/internal/v2/items?a=1&b=%20"
            :host "API.example:8080"
            :method "POST"
            :headers [[:set "x-user" "7"]]}
           (proxy-config/forward->map
            (proxy/forward {:path "/internal/v2/items?a=1&b=%20"
                            :host "API.example:8080"
                            :method :post
                            :headers {:set {"X-User" "7"}}}))))
    (is (= {:url nil :path "/" :host nil :method nil :headers []}
           (proxy-config/forward->map (proxy/forward {:path "/" :host nil :url nil})))
        "a nil :host keeps the authority of the request")
    (are [host] (= #{} (forward-error-ids {:path "/" :host host}))
      "127.0.0.1:1"
      "[::1]:8443"
      "[::1]"))

  (testing "needs exactly one of :url and :path, and :host only with :path"
    (are [opts] (= #{::proxy-config/forward-target-invalid} (forward-error-ids opts))
      {}
      {:method :get}
      {:url "http://127.0.0.1/" :path "/x"}
      {:url "http://127.0.0.1/" :host "api.example"}
      {:host "api.example"}))

  (testing "rejects an invalid path"
    (are [path] (= #{::proxy-config/forward-path-invalid} (forward-error-ids {:path path}))
      ""
      "internal"
      "http://127.0.0.1/"
      "/a#frag"
      "/a b"
      "/a\r\nb"
      "/api\u0000/private"
      "/café"
      1))

  (testing "rejects an invalid host"
    (are [host] (= #{::proxy-config/forward-host-invalid} (forward-error-ids {:path "/" :host host}))
      ""
      ":80"
      "api.example:65535"
      "api.example:http"
      "api.example/x"
      "api.example?x"
      "user@api.example"
      "api example"
      "api\r\nx"
      "api\u0000.example"
      "café.example"
      :api))

  (testing "applies the method and header rules of a forward to a URL"
    (is (= #{::proxy-config/forward-header-prohibited}
           (forward-error-ids {:path "/" :headers {:set {"Host" "evil.example"}}})))
    (is (= #{::proxy-config/forward-header-prohibited}
           (forward-error-ids {:path "/" :headers {:unset ["Content-Length"]}})))
    (is (= #{::proxy-config/forward-method-invalid}
           (forward-error-ids {:path "/" :method "GE T"}))))

  (testing "rejects an invalid URL"
    (are [url] (= #{::proxy-config/forward-url-invalid} (forward-error-ids {:url url}))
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
           (forward-error-ids {:url "http://127.0.0.1/" :query "x"}))))

  (testing "errors leave out the URL and header values"
    (let [data (try (proxy/forward {:url "http://127.0.0.1/?token=secret#x"
                                    :headers {:set {"x-a" "secret\n"}}})
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= 2 (count (:errors data))))
      (is (not (str/includes? (pr-str data) "secret"))))
    (let [data (try (proxy/forward {:path "/?token=secret#x" :host "secret host"})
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
  [[scheme proto] ports path & {:keys [args]}]
  (let [result (util/curl scheme proto (ports scheme) path
                          :args (into ["-o" "/dev/null" "-D" "-"] args))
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
  writes never pass through Busker. Records each request in `:requests`, and
  counts the connections it accepts in `:accepts`."
  []
  (let [server (ServerSocket. 0 50 (InetAddress/getByName "127.0.0.1"))
        requests (atom [])
        accepts (atom 0)]
    (Thread/startVirtualThread
     (fn []
       (try
         (loop []
           (let [socket (.accept server)]
             (swap! accepts inc)
             (Thread/startVirtualThread #(try (serve-raw! socket requests)
                                              (catch Exception _ nil)))
             (recur)))
         (catch Exception _ nil))))
    {:server server :port (.getLocalPort server) :requests requests :accepts accepts}))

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
                                           :handler (fn [_] (proxy-config/->Forward "http://127.0.0.1/#bad" nil nil nil []))}}})]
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

;;; Forwards to a route of the accepting entrypoint

(defn- echo-route
  "A route whose handler answers with the EDN of `id`, the request as the
  route got it, and its entrypoint."
  [id & {:as route}]
  (merge {:handler (fn [req]
                     {:status 200
                      :headers {"content-type" "application/edn"}
                      :body (pr-str {:id id
                                     :entrypoint (:ol.busker/entrypoint req)
                                     :method (:request-method req)
                                     :uri (:uri req)
                                     :query (:query-string req)
                                     :host (:server-name req)
                                     :headers (:headers req)
                                     :body (when (:body req) (slurp (:body req)))})})}
         route))

(defn- await-metrics
  "Waits up to 5 s for `pred` of the route metrics of `server` and returns
  them. H2O counts a request when it disposes it."
  [server pred]
  (loop [n 0]
    (let [m (busker/route-metrics server)]
      (if (or (pred m) (<= 100 n))
        m
        (do (Thread/sleep 50) (recur (inc n)))))))

(deftest forward-to-handler-route-test
  (let [events_ (atom [])]
    (with-servers [px (start-proxy!
                       {:dispatch {:front (forward-route
                                           (fn [req]
                                             {:path (str "/internal" (:uri req)
                                                         (some->> (:query-string req) (str "?")))
                                              :host "app.internal"
                                              :method :put
                                              :headers {:set {"x-user" "7"}
                                                        :unset ["user-agent"]
                                                        :append {"x-trace" "b"}}})
                                           :headers {:set {"x-route" "front"}})
                                   :internal (echo-route :internal
                                                         :match {:path "/internal"}
                                                         :headers {:set {"x-route" "internal"}}
                                                         :on-log #(swap! events_ conj %))}})]
      (doseq [protocol protocols]
        (testing (str "over " protocol ", the route gets the new method, path and header edits")
          (let [{:keys [id entrypoint method uri query headers body]}
                (fetch-edn protocol (:ports px) "/items?q=1"
                           :args ["-H" "x-trace: a" "--data-binary" "abc"])]
            (is (= :internal id))
            (is (= (first protocol) entrypoint)
                ":ol.busker/entrypoint is the entrypoint that accepted the request")
            (is (= :put method))
            (is (= "/internal/items" uri))
            (is (= "q=1" query))
            (is (= {"x-user" "7" "x-trace" "a, b"} (select-keys headers ["x-user" "x-trace"])))
            (is (not (contains? headers "user-agent")))
            (is (= "abc" body) "the route reads the request body that the front route left unread"))))
      (testing "the static :headers of the final route apply"
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
          (is (= "internal" (get-in (response-head protocol (:ports px) "/x") [:headers "x-route"])))))
      (testing ":on-log and route metrics count the final route, with the client URI as :original-uri"
        (reset! events_ [])
        (let [before (busker/route-metrics (:server px))]
          (is (= 200 (:status (fetch [:http :h1] (:ports px) "/items?id=7"))))
          (let [[event :as events] (await-events events_ 1)
                after (await-metrics (:server px)
                                     #(< (get-in before [:internal :requests])
                                         (get-in % [:internal :requests])))]
            (is (= 1 (count events)))
            (is (= {:route-id :internal
                    :status 200
                    :request-method :get
                    :original-uri "/items?id=7"
                    :uri "/internal/items?id=7"}
                   (select-keys event [:route-id :status :request-method :original-uri :uri])))
            (is (= 1 (- (get-in after [:internal :requests]) (get-in before [:internal :requests]))))
            (is (= (get-in before [:front :requests]) (get-in after [:front :requests]))
                "the front route does not count a request that it forwarded")))))))

(deftest forward-to-proxy-route-test
  (with-servers [a (start-echo-upstream! :a)
                 b (start-echo-upstream! :b)
                 px (start-proxy!
                     {:n-workers 1
                      :dispatch {:front (forward-route
                                         (fn [req]
                                           {:path (str "/v2" (:uri req))
                                            :host "api.internal"
                                            :headers {:set {"x-user" "7"}
                                                      :unset ["user-agent"]}}))
                                 :api {:match {:host "api.internal"}
                                       :proxy {:targets [(upstream-url a) (upstream-url b)]
                                               :keepalive-timeout-ms 0}}}})]
    (doseq [protocol protocols]
      (testing (str "over " protocol ", the :proxy route forwards with its balancer and keeps the client's original host")
        (let [seen (vec (repeatedly 4 #(fetch-edn protocol (:ports px) "/items"
                                                  :args ["-H" "Host: client.example"])))]
          (is (= #{:a :b} (set (map :id seen))) "round robin sends requests to both targets")
          (doseq [{:keys [uri host headers]} seen]
            (is (= "/v2/items" uri))
            (is (= "client.example" host))
            (is (= "7" (get headers "x-user")))
            (is (not (contains? headers "user-agent")))))))))

(deftest forward-to-proxy-route-streams-uploads-in-c-test
  (let [upload (let [b (byte-array (* 8 1024 1024))] (.nextBytes (Random. 7) b) b)
        file (temp-file)]
    (io/copy upload file)
    (with-jvm-byte-counts [counts]
      (with-servers [up (start-raw-upstream!)
                     px (start-proxy!
                         {:dispatch {:front (forward-route (fn [req] {:path (str "/up" (:uri req)) :host "app.internal"}))
                                     :up {:match {:path "/up"}
                                          :proxy {:targets (upstream-url up)}}}})]
        (doseq [[[scheme proto :as protocol] curl-args]
                [[[:http :h1] ["--data-binary" (str "@" file) "-H" "Expect: 100-continue"]]
                 [[:https :h2] ["--data-binary" (str "@" file) "-H" "Expect: 100-continue"]]
                 [[:https :h3] ["--data-binary" (str "@" file)]]
                 [[:http :h1] ["-T" (str file)]]]]
          (testing (str protocol " " (first curl-args))
            (let [result (util/curl scheme proto (get (:ports px) scheme) "/upload"
                                    :max-time 30
                                    :args (into ["-v" "--expect100-timeout" "25"] curl-args))
                  seen (edn/read-string (:out result))]
              (is (= 0 (:exit result)) (:err result))
              (is (= {:method (if (= "-T" (first curl-args)) "PUT" "POST")
                      :expect nil
                      :bytes (alength upload)
                      :sha256 (sha256 upload)}
                     (dissoc seen :target))
                  "the upstream gets the body and no expectation, as for a request to the :proxy route")
              (is (str/ends-with? (:target seen) "/upload"))
              (when (some #{"Expect: 100-continue"} curl-args)
                (is (re-find #"< HTTP/[0-9.]+ 100" (:err result))
                    "the client gets 100 Continue without waiting for its timeout")))))
        (testing "no upload byte entered the JVM"
          (is (= {:body-bytes 0 :writers 0} @counts)))))))

(defn- start-three-entrypoints!
  "Starts a server like [[start-proxy!]] with a third plain entrypoint
  `:other`, and the config that `config-fn` returns for the ports."
  [config-fn]
  (let [ports {:http (util/free-port) :https (util/free-port) :other (util/free-port)}
        server (busker/start! (assoc-in (proxy-server-config ports (config-fn ports))
                                        [:entrypoints :other]
                                        {:bind (str "127.0.0.1:" (:other ports)) :tls false}))]
    (doseq [port (vals ports)]
      (util/wait-for-port-open! "127.0.0.1" port))
    {:server server :ports ports}))

(defn- fetch-with-upload
  "Sends a 256 KiB upload that the handler does not read over `protocol`."
  [protocol ports path & {:keys [expect?]}]
  (let [tmp (temp-file)]
    (try
      (spit tmp (apply str (repeat (* 256 1024) "u")))
      (fetch protocol ports path :args ["--data-binary" (str "@" (.getAbsolutePath tmp))
                                        "-H" (if expect? "Expect: 100-continue" "Expect:")])
      (finally (io/delete-file tmp true)))))

(deftest forward-to-route-stays-local-test
  (let [other-calls (atom 0)]
    (with-logged [logged]
      (with-servers [raw (start-raw-upstream!)
                     px (start-three-entrypoints!
                         (fn [ports]
                           (let [target (fn [{:keys [query-string]}]
                                          (case query-string
                                            "unknown" {:path "/x" :host (str "127.0.0.1:" (:port raw))}
                                            "other" {:path "/x" :host "other.internal"}
                                            "missing" {:path "/missing"}))]
                             {:dispatch
                              {:front-plain (forward-route target
                                                           :entrypoints #{:http}
                                                           :match {:host (str "127.0.0.1:" (:http ports))
                                                                   :path "/front"})
                               :front-tls (forward-route target
                                                         :entrypoints #{:https}
                                                         :match {:host (str "localhost.examp1e.net:" (:https ports))
                                                                 :path "/front"})
                               :other {:entrypoints #{:other}
                                       :match {:host "other.internal"}
                                       :handler (fn [_] (swap! other-calls inc) {:status 200 :body "other"})}}})))]
        (testing "the route of another entrypoint answers requests that reach that entrypoint"
          (is (= "other" (:out (util/curl :http :h1 (get-in px [:ports :other]) "/x"
                                          :args ["-H" "Host: other.internal"]))))
          (reset! other-calls 0))
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                [query why] [["unknown" "a host that no route binds, where H2O would connect to it"]
                             ["other" "a host that only another entrypoint binds"]
                             ["missing" "a path that no route of the host binds"]]
                upload? [false true]]
          (testing (str protocol ", " why (when upload? ", with an unread upload"))
            (reset! logged [])
            (is (= 500 (:status (if upload?
                                  (fetch-with-upload protocol (:ports px) (str "/front?" query))
                                  (fetch protocol (:ports px) (str "/front?" query))))))
            (is (await-logged logged [:error ::request/forward-not-local]))))
        (is (= 0 @other-calls) "no request reached the route of the other entrypoint")
        (is (= 0 @(:accepts raw)) "no forward made a network connection")))))

(deftest forward-to-route-stays-off-catch-all-of-other-entrypoint-test
  (with-logged [logged]
    (with-servers [px (start-three-entrypoints!
                       (fn [ports]
                         {:dispatch {:front (forward-route (fn [_] {:path "/x" :host "unknown.internal"})
                                                           :entrypoints #{:http :https}
                                                           :match {:host (str "127.0.0.1:" (:http ports))})
                                     :any {:entrypoints #{:other}
                                           :handler (fn [_] {:status 200 :body "other"})}}}))]
      (testing "H2O would select the \"*\" host of the other entrypoint, so the forward fails"
        (is (= 500 (:status (fetch [:http :h1] (:ports px) "/"))))
        (is (await-logged logged [:error ::request/forward-not-local]))))))

(deftest forward-to-route-keeps-authority-test
  (with-logged [logged]
    (with-servers [px (start-proxy!
                       {:dispatch {:front (forward-route (fn [_] {:path "/internal"}))
                                   :internal (echo-route :internal :match {:path "/internal"})}})]
      (testing "a kept authority with the port of the listener matches no \"*\" route, as in H2O"
        (is (= 500 (:status (fetch [:http :h1] (:ports px) "/"))))
        (is (await-logged logged [:error ::request/forward-not-local])))
      (testing "a kept authority without a port reaches the \"*\" route"
        (is (= {:id :internal :host "app.internal" :uri "/internal"}
               (select-keys (fetch-edn [:http :h1] (:ports px) "/" :args ["-H" "Host: app.internal"])
                            [:id :host :uri])))))))

(deftest forward-to-route-cycle-test
  (let [calls (atom 0)]
    (with-logged [logged]
      (with-servers [px (start-proxy!
                         {:max-reprocesses 3
                          :dispatch {:loop (forward-route (fn [req]
                                                            (swap! calls inc)
                                                            {:path (:uri req) :host "app.internal"}))}})]
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                upload? [false true]]
          (testing (str protocol (when upload? ", with an unread upload")
                        ", a cycle ends with 502 after :max-reprocesses forwards")
            (reset! calls 0)
            (reset! logged [])
            (is (= 502 (:status (if upload?
                                  (fetch-with-upload protocol (:ports px) "/loop")
                                  (fetch protocol (:ports px) "/loop")))))
            (is (= 4 @calls))
            (is (await-logged logged [:error ::request/forward-loop])))))
      (with-servers [up (start-echo-upstream! :up)
                     px (start-proxy!
                         {:max-reprocesses 1
                          :dispatch {:front (forward-route (fn [_] {:path "/up" :host "app.internal"}))
                                     :up {:match {:host "app.internal" :path "/up"}
                                          :proxy {:targets (upstream-url up)}}}})]
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                mode [:get :upload :expect]]
          (testing (str protocol " " (name mode)
                        ", a static :proxy destination needs two reprocess slots and answers 502 with one left")
            (reset! logged [])
            (is (= 502 (:status (case mode
                                  :get (fetch protocol (:ports px) "/start")
                                  :upload (fetch-with-upload protocol (:ports px) "/start")
                                  :expect (fetch-with-upload protocol (:ports px) "/start" :expect? true)))))
            (is (await-logged logged [:error ::request/forward-loop]))))))))

(deftest rejected-forward-to-route-test
  (with-logged [logged]
    (with-servers [px (start-proxy!
                       {:dispatch {:to-head {:match {:path "/to-head"}
                                             :handler (fn [_] (proxy/forward {:path "/x" :method :head}))}
                                   :host {:match {:path "/host"}
                                          :handler (fn [_] (proxy/forward {:path "/x"
                                                                           :headers {:set {"Host" "evil.example"}}}))}
                                   :expect-set {:match {:path "/expect-set"}
                                                :handler (fn [_] (proxy/forward {:path "/x"
                                                                                 :headers {:set {"Expect" "100-continue"}}}))}
                                   :expect-unset {:match {:path "/expect-unset"}
                                                  :handler (fn [_] (proxy/forward {:path "/x"
                                                                                   :headers {:unset ["expect"]}}))}
                                   :x (echo-route :x :match {:path "/x"})}})]
      (is (= #{::proxy-config/forward-header-prohibited}
             (forward-error-ids {:path "/x" :headers {:set {"Expect" "100-continue"}}})))
      (is (= #{::proxy-config/forward-header-prohibited}
             (forward-error-ids {:path "/x" :headers {:unset ["expect"]}})))
      (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
        (testing (str protocol " when crossing HEAD method framing")
          (reset! logged [])
          (is (= 500 (:status (fetch protocol (:ports px) "/to-head"))))
          (is (await-logged logged [:error ::response/response-failed])))
        (testing (str protocol " with a host or expect edit")
          (doseq [path ["/host" "/expect-set" "/expect-unset"]]
            (reset! logged [])
            (is (= 500 (:status (fetch protocol (:ports px) path))))
            (is (await-logged logged [:error ::request/handler-failed]))))))))

(deftest internal-only-routes-test
  (let [events_ (atom [])
        upstream-hits_ (atom 0)
        handler-hits_ (atom 0)]
    (with-servers [a (start-upstream! :a :handler (fn [req]
                                                    (swap! upstream-hits_ inc)
                                                    ((echo-handler :a) req)))
                   b (start-upstream! :b :handler (fn [req]
                                                    (swap! upstream-hits_ inc)
                                                    ((echo-handler :b) req)))
                   px (start-proxy!
                       {:n-workers 1
                        :dispatch {:front-proxy (forward-route
                                                 (fn [req]
                                                   {:path (str "/v2" (subs (:uri req) (count "/to-proxy")))
                                                    :host "pool.internal"
                                                    :method :put
                                                    :headers {:set {"x-user" "42"}
                                                              :unset ["user-agent"]}})
                                                 :match {:path "/to-proxy"}
                                                 :headers {:set {"x-route" "front-proxy"}})
                                   :front-handler (forward-route
                                                   (fn [req]
                                                     {:path (str "/priv" (subs (:uri req) (count "/to-handler")))
                                                      :host "app.internal"
                                                      :method :put
                                                      :headers {:set {"x-user" "99"}}})
                                                   :match {:path "/to-handler"}
                                                   :headers {:set {"x-route" "front-handler"}})
                                   :pool {:match {:host "pool.internal"}
                                          :internal? true
                                          :proxy {:targets [(upstream-url a) (upstream-url b)]
                                                  :keepalive-timeout-ms 0}
                                          :headers {:set {"x-route" "pool"}}
                                          :on-log #(swap! events_ conj %)}
                                   :priv {:match {:host "app.internal" :path "/priv"}
                                          :internal? true
                                          :handler (fn [req]
                                                     (swap! handler-hits_ inc)
                                                     {:status 200
                                                      :headers {"content-type" "application/edn"}
                                                      :body (pr-str {:id :priv
                                                                     :method (:request-method req)
                                                                     :uri (:uri req)
                                                                     :host (:server-name req)
                                                                     :headers (:headers req)
                                                                     :body (when (:body req) (slurp (:body req)))})})
                                          :headers {:set {"x-route" "priv"}}
                                          :on-log #(swap! events_ conj %)}}})]
      (let [upstream-before @upstream-hits_
            handler-before @handler-hits_]
        (testing "direct external requests to :internal? true :proxy and :handler routes receive 404 without route headers, logs or metrics"
          (let [before (busker/route-metrics (:server px))]
            (doseq [protocol protocols]
              (testing (str protocol)
                (let [pool-resp (response-head protocol (:ports px) "/items"
                                               :args ["-H" "Host: pool.internal"])
                      priv-resp (response-head protocol (:ports px) "/priv/items"
                                               :args ["-H" "Host: app.internal"])]
                  (is (= 404 (:status pool-resp)))
                  (is (nil? (get-in pool-resp [:headers "x-route"])))
                  (is (= 404 (:status priv-resp)))
                  (is (nil? (get-in priv-resp [:headers "x-route"]))))))
            (is (= upstream-before @upstream-hits_) "direct requests never reach upstream targets")
            (is (= handler-before @handler-hits_) "direct requests never invoke the internal Ring handler")
            (is (= (get-in before [:pool :requests])
                   (get-in (busker/route-metrics (:server px)) [:pool :requests])))
            (is (= (get-in before [:priv :requests])
                   (get-in (busker/route-metrics (:server px)) [:priv :requests])))
            (is (empty? @events_))))
        (testing "external POST uploads to :internal? true routes return 404 cleanly without hanging"
          (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                  [host path] [["pool.internal" "/upload"]
                               ["app.internal" "/priv/upload"]]]
            (testing (str protocol " " host path)
              (let [tmp (temp-file)]
                (try
                  (spit tmp (apply str (repeat (* 256 1024) "u")))
                  (is (= 404 (:status (fetch protocol (:ports px) path
                                             :args ["-H" (str "Host: " host)
                                                    "--data-binary" (str "@" (.getAbsolutePath tmp))
                                                    "-H" "Expect:"]))))
                  (finally (io/delete-file tmp true))))))
          (is (= upstream-before @upstream-hits_))
          (is (= handler-before @handler-hits_))))
      (testing "internal proxy/forward reaches the :internal? true :proxy route with balancer, headers, logs and metrics"
        (reset! events_ [])
        (let [before (busker/route-metrics (:server px))]
          (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
            (let [seen (vec (repeatedly 4 #(fetch-edn protocol (:ports px) "/to-proxy/items"
                                                      :args ["-H" "Host: client.example"])))]
              (is (= #{:a :b} (set (map :id seen))) (str protocol))
              (doseq [{:keys [method uri host headers]} seen]
                (is (= [:put "/v2/items" "client.example" "42"]
                       [method uri host (get headers "x-user")]))
                (is (not (contains? headers "user-agent")))))
            (is (= "pool" (get-in (response-head protocol (:ports px) "/to-proxy/check")
                                  [:headers "x-route"]))))
          (let [after (await-metrics (:server px)
                                     #(<= 15 (- (get-in % [:pool :requests])
                                                (get-in before [:pool :requests]))))
                events (await-events events_ 15)]
            (is (= 15 (- (get-in after [:pool :requests]) (get-in before [:pool :requests]))))
            (is (= 15 (count events)))
            (is (every? #(= :pool (:route-id %)) events))
            (is (some #(= ["/to-proxy/items" "/v2/items"] [(:original-uri %) (:uri %)]) events)))))
      (testing "internal proxy/forward reaches the :internal? true :handler route with body, headers, logs and metrics"
        (reset! events_ [])
        (let [before (busker/route-metrics (:server px))]
          (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
            (let [resp (fetch-edn protocol (:ports px) "/to-handler/data"
                                  :args ["--data-binary" "payload"])]
              (is (= {:id :priv :method :put :uri "/priv/data" :host "app.internal" :body "payload"}
                     (dissoc resp :headers))
                  (str protocol))
              (is (= "99" (get-in resp [:headers "x-user"]))))
            (is (= "priv" (get-in (response-head protocol (:ports px) "/to-handler/check")
                                  [:headers "x-route"]))))
          (let [after (await-metrics (:server px)
                                     #(<= 6 (- (get-in % [:priv :requests])
                                               (get-in before [:priv :requests]))))
                events (await-events events_ 6)]
            (is (= 6 (- (get-in after [:priv :requests]) (get-in before [:priv :requests]))))
            (is (= 6 (count events)))
            (is (every? #(= :priv (:route-id %)) events))))))))

(deftest internal-route-reprocess-budget-test
  (with-logged [logged]
    (testing "an :internal? true :handler route needs one reprocess slot and supports Expect: 100-continue"
      (with-servers [px (start-proxy!
                         {:max-reprocesses 1
                          :dispatch {:front (forward-route (fn [_] {:path "/leaf" :host "app.internal"}))
                                     :leaf (echo-route :leaf
                                                       :match {:host "app.internal" :path "/leaf"}
                                                       :internal? true)}})]
        (doseq [[scheme proto :as protocol] [[:http :h1] [:https :h2] [:https :h3]]]
          (let [result (util/curl scheme proto ((:ports px) scheme) "/"
                                  :args ["--data-binary" "hello"
                                         "-H" "Expect: 100-continue"
                                         "--expect100-timeout" "5"
                                         "-i"])]
            (is (= 0 (:exit result)) (:err result))
            (is (str/includes? (:out result) "100") (str protocol " expected 100 Continue"))
            (let [body-str (last (str/split (:out result) #"\r?\n\r?\n"))]
              (is (= {:id :leaf :uri "/leaf" :host "app.internal" :body "hello"}
                     (select-keys (edn/read-string body-str)
                                  [:id :uri :host :body]))
                  (str protocol)))))))
    (testing "a two-hop chain across :internal? true :handler routes needs two reprocess slots"
      (with-servers [px-ok (start-proxy!
                            {:max-reprocesses 2
                             :dispatch {:front (forward-route (fn [_] {:path "/mid" :host "app.internal"}))
                                        :mid (forward-route (fn [_] {:path "/leaf" :host "app.internal"})
                                                            :match {:host "app.internal" :path "/mid"}
                                                            :internal? true)
                                        :leaf (echo-route :leaf
                                                          :match {:host "app.internal" :path "/leaf"}
                                                          :internal? true)}})
                     px-low (start-proxy!
                             {:max-reprocesses 1
                              :dispatch {:front (forward-route (fn [_] {:path "/mid" :host "app.internal"}))
                                         :mid (forward-route (fn [_] {:path "/leaf" :host "app.internal"})
                                                             :match {:host "app.internal" :path "/mid"}
                                                             :internal? true)
                                         :leaf (echo-route :leaf
                                                           :match {:host "app.internal" :path "/leaf"}
                                                           :internal? true)}})]
        (is (= {:id :leaf :uri "/leaf"}
               (select-keys (fetch-edn [:http :h1] (:ports px-ok) "/") [:id :uri])))
        (reset! logged [])
        (is (= 502 (:status (fetch [:http :h1] (:ports px-low) "/"))))
        (is (await-logged logged [:error ::request/forward-loop]))))
    (testing "an :internal? true :proxy route needs two reprocess slots"
      (with-servers [up (start-echo-upstream! :up)
                     px-ok (start-proxy!
                            {:max-reprocesses 2
                             :dispatch {:front (forward-route (fn [_] {:path "/up" :host "pool.internal"}))
                                        :up {:match {:host "pool.internal" :path "/up"}
                                             :internal? true
                                             :proxy {:targets (upstream-url up)}}}})
                     px-low (start-proxy!
                             {:max-reprocesses 1
                              :dispatch {:front (forward-route (fn [_] {:path "/up" :host "pool.internal"}))
                                         :up {:match {:host "pool.internal" :path "/up"}
                                              :internal? true
                                              :proxy {:targets (upstream-url up)}}}})]
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]]
          (is (= :up (:id (fetch-edn protocol (:ports px-ok) "/start"))) (str protocol)))
        (doseq [protocol [[:http :h1] [:https :h2] [:https :h3]]
                mode [:get :upload :expect]]
          (reset! logged [])
          (is (= 502 (:status (case mode
                                :get (fetch protocol (:ports px-low) "/start")
                                :upload (fetch-with-upload protocol (:ports px-low) "/start")
                                :expect (fetch-with-upload protocol (:ports px-low) "/start" :expect? true))))
              (str protocol " " (name mode)))
          (is (await-logged logged [:error ::request/forward-loop])))))))

(deftest forward-forwarded-headers-and-trusted-proxies-test
  (testing "proxy/forward (:url and :path to :proxy) enforces per-entrypoint :trusted-proxies and allows :headers overrides"
    (with-servers [up (start-echo-upstream! :up)]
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
                     :dispatch {:url-fwd (forward-route
                                          (fn [_] {:url (str (upstream-url up) "/from-url")})
                                          :match {:path "/url-fwd"})
                                :url-override (forward-route
                                               (fn [_]
                                                 {:url (str (upstream-url up) "/from-override")
                                                  :headers {:set {"x-forwarded-host" "override.example"}
                                                            :unset ["x-forwarded-proto"]}})
                                               :match {:path "/url-override"})
                                :path-fwd (forward-route
                                           (fn [_]
                                             {:path "/internal-up"
                                              :host "pool.internal"
                                              :headers {:set {"x-forwarded-for" "9.9.9.9"}}})
                                           :match {:path "/path-fwd"})
                                :internal-up {:match {:host "pool.internal" :path "/internal-up"}
                                              :internal? true
                                              :proxy {:targets (upstream-url up)}}}})]
        (try
          (util/wait-for-port-open! "127.0.0.1" pub-port)
          (util/wait-for-port-open! "127.0.0.1" int-port)
          (let [pub-url (fetch-edn [:http :h1] {:http pub-port} "/url-fwd"
                                   :args ["-H" "Host: pub.example"
                                          "-H" "X-Forwarded-For: 1.2.3.4"
                                          "-H" "X-Forwarded-Proto: https"
                                          "-H" "X-Forwarded-Host: evil.example"])
                int-url (fetch-edn [:http :h1] {:http int-port} "/url-fwd"
                                   :args ["-H" "Host: int.example"
                                          "-H" "X-Forwarded-For: 203.0.113.1"
                                          "-H" "X-Forwarded-Proto: https"
                                          "-H" "X-Forwarded-Host: edge.example"])
                override-url (fetch-edn [:http :h1] {:http pub-port} "/url-override"
                                        :args ["-H" "Host: pub.example"])
                pub-path (fetch-edn [:http :h1] {:http pub-port} "/path-fwd"
                                    :args ["-H" "Host: pub.example"])
                int-path (fetch-edn [:http :h1] {:http int-port} "/path-fwd"
                                    :args ["-H" "Host: int.example"])]
            (is (= {"x-forwarded-for" "127.0.0.1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "pub.example"}
                   (select-keys (:headers pub-url)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= {"x-forwarded-for" "203.0.113.1, 127.0.0.1"
                    "x-forwarded-proto" "https"
                    "x-forwarded-host" "edge.example"}
                   (select-keys (:headers int-url)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= "override.example" (get-in override-url [:headers "x-forwarded-host"])))
            (is (not (contains? (:headers override-url) "x-forwarded-proto")))
            (is (= {"x-forwarded-for" "127.0.0.1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "pub.example"}
                   (select-keys (:headers pub-path)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"])))
            (is (= {"x-forwarded-for" "9.9.9.9, 127.0.0.1"
                    "x-forwarded-proto" "http"
                    "x-forwarded-host" "int.example"}
                   (select-keys (:headers int-path)
                                ["x-forwarded-for" "x-forwarded-proto" "x-forwarded-host"]))))
          (finally
            (busker/stop! server)))))))
