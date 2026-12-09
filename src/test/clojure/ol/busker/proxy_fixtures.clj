(ns ol.busker.proxy-fixtures
  "Upstream and proxy servers for the tests of `:proxy` routes,
  `ol.busker.proxy/forward` and `ol.busker.client/request`."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [is]]
   [ol.busker :as busker]
   [ol.busker.test-utils :as util])
  (:import
   [java.io ByteArrayOutputStream InputStream IOException OutputStream]
   [java.net InetAddress ServerSocket SocketException]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.util.concurrent.atomic AtomicLong]))

(set! *warn-on-reflection* true)

(def localhost-cert-dir
  "src/test/fixtures/certs/localhost")

(def localhost-ca-file
  "The leaf certificate of `localhost` and the minica root that signs it."
  (.getAbsolutePath (io/file localhost-cert-dir "chain.pem")))

(defn start-upstream!
  "Starts a Busker server that answers every request with the EDN of `id`,
  the URI, the query, the host and the request headers. With `:tls`, it
  serves https with the `localhost` certificate, on both loopback addresses
  because `localhost` can resolve to either. With `:unix-socket`, it listens
  on that path instead. `:handler` replaces the default handler."
  [id & {:keys [tls handler unix-socket]}]
  (let [port (util/free-port)
        handler (or handler
                    (fn [req]
                      {:status 200
                       :headers {"content-type" "application/edn"}
                       :body (pr-str {:id id
                                      :uri (:uri req)
                                      :query (:query-string req)
                                      :host (:server-name req)
                                      :headers (:headers req)})}))
        server (busker/start!
                (cond-> {:entrypoints {:up {:bind (if unix-socket
                                                    (str "unix:" unix-socket)
                                                    [(str "127.0.0.1:" port) (str "[::1]:" port)])
                                            :tls (if tls {:tls-compatibility-mode :modern} false)
                                            :http3? false}}
                         :dispatch {:app {:handler handler}}}
                  tls (assoc :tls {:certificates
                                   {:load [{:type :pem
                                            :cert-file (str localhost-cert-dir "/cert.pem")
                                            :key-file (str localhost-cert-dir "/key.pem")}]}})))]
    (cond
      unix-socket (util/wait-for-curl-ready! :http :h1 nil "/" :host "localhost" :unix-socket unix-socket)
      tls (util/wait-for-curl-ready! :https :h1 port "/" :host "localhost")
      :else (util/wait-for-curl-ready! :http :h1 port "/"))
    {:server server :port port :unix-socket unix-socket}))

(defn proxy-server-config
  "Returns the config of a Busker server with plain and TLS entrypoints on
  `ports`, and `config` merged over it."
  [ports config]
  (util/with-static-tls
    (merge {:entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                          :https {:bind (str "127.0.0.1:" (:https ports))
                                  :http3? true
                                  :tls {:tls-compatibility-mode :modern}}}}
           config)))

(defn start-proxy!
  "Starts a Busker server with plain and TLS entrypoints and `config` merged
  over it. Returns the server and the port of each scheme."
  [config]
  (let [ports {:http (util/free-port) :https (util/free-port)}
        server (busker/start! (proxy-server-config ports config))]
    (util/wait-for-port-open! "127.0.0.1" (:http ports))
    (util/wait-for-port-open! "127.0.0.1" (:https ports))
    {:server server :ports ports}))

(defn stop-server!
  "Stops a server of [[with-servers]]: a Busker server or a `ServerSocket`."
  [{:keys [server]}]
  (if (instance? ServerSocket server)
    (.close ^ServerSocket server)
    (busker/stop! server)))

(defmacro with-servers
  "Binds each name to the result of its start form, runs `body` and stops
  every server in reverse order."
  [bindings & body]
  (if (empty? bindings)
    `(do ~@body)
    (let [[sym form & more] bindings]
      `(let [~sym ~form]
         (try
           (with-servers [~@more] ~@body)
           (finally
             (stop-server! ~sym)))))))

(defn fetch
  "Sends one request over `[scheme proto]`. Returns `{:status :body}`."
  [[scheme proto] ports path & {:keys [args max-time] :or {max-time 10}}]
  (let [result (util/curl scheme (if (= :h2c proto) nil proto) (ports scheme) path
                          :max-time max-time
                          :args (cond-> (into ["-w" "\n%{http_code}"] args)
                                  (= :h2c proto) (conj "--http2-prior-knowledge")))
        out (:out result)
        split (str/last-index-of out "\n")]
    (is (= 0 (:exit result)) (str "curl failed: " (:err result)))
    {:status (parse-long (subs out (inc split)))
     :body (subs out 0 split)}))

(defn fetch-edn
  "Like [[fetch]], and returns the body read as EDN after it checks for 200."
  [protocol ports path & opts]
  (let [{:keys [status body]} (apply fetch protocol ports path opts)]
    (is (= 200 status) body)
    (edn/read-string body)))

(defn upstream-url
  "Returns the URL of the upstream server `up`."
  [{:keys [port]} & {:keys [scheme host path] :or {scheme "http" host "127.0.0.1" path ""}}]
  (str scheme "://" host ":" port path))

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

(defn start-raw-upstream!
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

(defn write-ascii
  "Writes `s` to `out` as ISO-8859-1 and flushes."
  [^OutputStream out ^String s]
  (.write out (.getBytes s StandardCharsets/ISO_8859_1))
  (.flush out))

(defn pattern-byte
  "Returns byte `i` of the test body pattern, which repeats a to z."
  ^long [^long i]
  (+ 97 (mod i 26)))

(defn write-pattern!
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

(defn sha256
  "Returns the SHA-256 of `bytes` in hex."
  ^String [^bytes bytes]
  (format "%064x" (BigInteger. 1 (.digest (MessageDigest/getInstance "SHA-256") bytes))))

(defn pattern-sha256
  "Returns the SHA-256 of the first `n` pattern bytes in hex."
  [n]
  (sha256 (byte-array (map #(unchecked-byte (pattern-byte %)) (range n)))))

(defn raw-port
  "Returns the port of the server of [[start-raw-upstream!]]."
  [^ServerSocket server]
  (.getLocalPort server))
