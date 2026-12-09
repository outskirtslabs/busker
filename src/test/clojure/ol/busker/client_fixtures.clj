(ns ol.busker.client-fixtures
  "Upstream servers, the server under test and request helpers for the tests
  of `ol.busker.client/request`."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [is]]
   [ol.busker :as busker]
   [ol.busker.test-utils :as util])
  (:import
   [java.io ByteArrayOutputStream IOException InputStream OutputStream]
   [java.net InetAddress ServerSocket SocketException]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.util.concurrent.atomic AtomicLong]))

(set! *warn-on-reflection* true)

(def ^:private localhost-cert-dir "src/test/fixtures/certs/localhost")

(def ^:private localhost-ca-file
  (.getAbsolutePath (io/file localhost-cert-dir "chain.pem")))

;;; Servers

(defn echo-handler
  "Answers with the EDN of the method, URI, query, headers and body of the
  request."
  [req]
  {:status 200
   :headers {"content-type" "application/edn"}
   :body (pr-str {:method (:request-method req)
                  :uri (:uri req)
                  :query (:query-string req)
                  :headers (:headers req)
                  :body (some-> ^InputStream (:body req) slurp)})})

(defn start-upstream!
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

(defn read-head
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

(defn start-server!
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

(defn stop-server!
  "Stops a server of [[with-servers]]: a Busker server or a `ServerSocket`."
  [{:keys [server] :as x}]
  (cond
    (instance? ServerSocket x) (.close ^ServerSocket x)
    (instance? ServerSocket server) (.close ^ServerSocket server)
    :else (busker/stop! server)))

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

;;; Requests and responses

(defn url
  "Returns the loopback URL of `port` and `path`."
  [port & [path]]
  (str "http://127.0.0.1:" port (or path "/")))

(defn raw-port
  "Returns the port of a server of [[start-raw-upstream!]]."
  [^ServerSocket server]
  (.getLocalPort server))

(defn fetch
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

(defn fetch-edn
  "Like [[fetch]], and returns the body read as EDN after it checks for 200."
  [server path & opts]
  (let [{:keys [status body]} (apply fetch server path opts)]
    (is (= 200 status) body)
    (edn/read-string body)))

(defn edn-response
  "Returns a 200 Ring response with the EDN of `value`."
  [value]
  {:status 200 :headers {"content-type" "application/edn"} :body (pr-str value)})

(defn failure
  "Returns the class name, message and data of `t`."
  [^Throwable t]
  {:class (.getSimpleName (class t))
   :message (.getMessage t)
   :data (ex-data t)})

;;; Pattern bodies

(defn pattern-byte
  "Returns byte `i` of the pattern body: the letters `a` to `z` in turn."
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
  "Returns the hex SHA-256 of `bytes`."
  ^String [^bytes bytes]
  (format "%064x" (BigInteger. 1 (.digest (MessageDigest/getInstance "SHA-256") bytes))))

(defn pattern-sha256
  "Returns the hex SHA-256 of the first `n` pattern bytes."
  [n]
  (sha256 (byte-array (map #(unchecked-byte (pattern-byte %)) (range n)))))
