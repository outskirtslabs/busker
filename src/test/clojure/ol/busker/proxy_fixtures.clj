(ns ol.busker.proxy-fixtures
  "Upstream and proxy servers for the tests of `:proxy` routes and
  `ol.busker.proxy/forward`."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [is]]
   [ol.busker :as busker]
   [ol.busker.test-utils :as util])
  (:import
   [java.net ServerSocket]))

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
