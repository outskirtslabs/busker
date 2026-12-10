(ns main
  (:require
   [clojure.edn :as edn]
   [clojure.string :as str]
   [ol.busker :as busker]
   [ol.busker.client :as client]
   [ol.busker.proxy :as proxy])
  (:import
   [java.io File IOException InputStream]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.util.concurrent CompletableFuture]))

(defn env
  [name default]
  (let [value (System/getenv name)]
    (if (str/blank? value) default value)))

;;; Backends

;; Two demo backends, `blue` and `green`, listen on Unix sockets so that the
;; example needs no other free ports. Replace their URLs with your servers.

(defn backend-handler
  [backend-name]
  (fn [req]
    (case (:uri req)
      "/report"
      {:status 200
       :headers {"content-type" "text/plain"
                 "x-backend-secret" "do-not-leak"}
       :body (str "report from " backend-name "\n")}

      "/upload"
      {:status 200
       :headers {"content-type" "text/plain"}
       :body (str backend-name " received "
                  (if-let [^InputStream body (:body req)]
                    (.transferTo body (java.io.OutputStream/nullOutputStream))
                    0)
                  " bytes\n")}

      "/flaky"
      {:status 503 :body "busy\n"}

      {:status 200
       :headers {"content-type" "application/edn"}
       :body (pr-str {:backend backend-name
                      :uri (:uri req)
                      :query (:query-string req)
                      :x-user (get-in req [:headers "x-user"])
                      :x-proxy (get-in req [:headers "x-proxy"])})})))

(defn start-backend!
  [^File dir backend-name]
  (let [socket (str (File. dir (str backend-name ".sock")))]
    {:socket socket
     :server (busker/start! {:n-workers 2
                             :entrypoints {:up {:bind (str "unix:" socket) :tls false}}
                             :dispatch {:app {:handler (backend-handler backend-name)}}})}))

(defn backend-url
  [backend path]
  (str "http://[unix:" (:socket backend) "]" path))

;;; Handlers

(defn authorized?
  [req]
  (= "Bearer demo" (get-in req [:headers "authorization"])))

(def unauthorized
  {:status 401
   :headers {"content-type" "text/plain"}
   :body "Send authorization: Bearer demo\n"})

(defn private-handler
  "Checks the token, then lets libh2o forward the request to `blue`."
  [blue]
  (fn [req]
    (if (authorized? req)
      (proxy/forward {:url (backend-url blue (str (:uri req)
                                                  (some->> (:query-string req) (str "?"))))
                      :headers {:set {"x-user" "demo"}
                                :unset ["authorization"]}})
      unauthorized)))

(defn internal-handler
  "Checks the token, then hands the request to the balanced `:pool` route."
  [req]
  (if (authorized? req)
    (proxy/forward {:path (str "/v2" (subs (:uri req) (count "/internal")))
                    :host "pool.internal"
                    :headers {:set {"x-user" "demo"}}})
    unauthorized))

(defn fan-out
  "Calls each URL of `urls` on a virtual thread and returns the bodies read
  as EDN."
  [req urls]
  (let [calls (mapv (fn [url]
                      (let [result (CompletableFuture.)]
                        (Thread/startVirtualThread
                         #(try
                            (.complete result (edn/read-string (slurp (:body (client/request req {:url url})))))
                            (catch Throwable t (.completeExceptionally result t))))
                        result))
                    urls)]
    (mapv #(.get ^CompletableFuture %) calls)))

(defn edge-handler
  "Calls the backends with `ol.busker.client/request`."
  [blue green]
  (fn [req]
    (case (:uri req)
      ;; Changes the head. The body goes from the backend to the client
      ;; without entering the JVM.
      "/edge/rewrite"
      (-> (client/request req {:url (backend-url blue "/report")})
          (update :headers dissoc "x-backend-secret" "server")
          (assoc-in [:headers "x-served-by"] "busker"))

      ;; Streams the upload to the backend and returns its response.
      "/edge/upload"
      (client/request req {:url (backend-url green "/upload")
                           :method :post
                           :headers (:headers req)
                           :body (:body req)})

      ;; Tries each backend in turn until one answers below 500.
      "/edge/failover"
      (let [attempt (fn [url]
                      (try
                        (let [resp (client/request req {:url url :timeout-ms 2000})]
                          (when (< (:status resp) 500) resp))
                        (catch IOException _ nil)))]
        (or (attempt "http://[unix:/nonexistent/busker.sock]/")
            (attempt (backend-url blue "/flaky"))
            (attempt (backend-url green "/report"))
            {:status 502 :body "No backend answered\n"}))

      ;; Calls both backends at once and combines their answers.
      "/edge/fan-out"
      {:status 200
       :headers {"content-type" "application/edn"}
       :body (pr-str (fan-out req [(backend-url blue "/status")
                                   (backend-url green "/status")]))}

      {:status 404 :body "Not found\n"})))

(defn log-access
  [{:keys [route-id status request-method original-uri uri duration-ns]}]
  (println (format "%-8s %s %s %s -> %s %.1f ms"
                   route-id status (name request-method) original-uri uri
                   (/ duration-ns 1e6))))

(defn index-handler
  [_req]
  {:status 200
   :headers {"content-type" "text/plain"}
   :body (str/join "\n" ["GET  /api/...           static :proxy route, balanced over blue and green"
                         "GET  /private/...       proxy/forward to blue after a token check"
                         "GET  /internal/...      proxy/forward to the :pool route after a token check"
                         "GET  /edge/rewrite      client/request with a changed head"
                         "POST /edge/upload       client/request with a streamed upload"
                         "GET  /edge/failover     client/request that tries the next backend"
                         "GET  /edge/fan-out      client/request to both backends at once"
                         "GET  /metrics           route metrics"
                         ""])})

;;; Server

(defn config
  [{:keys [blue green]} server_]
  (let [both [(backend-url blue "/") (backend-url green "/")]]
    {:entrypoints {:http {:bind (env "BUSKER_HTTP_BIND" "127.0.0.1:8082")
                          :tls false}}
     :proxy {:connect-timeout-ms 2000
             :first-byte-timeout-ms 10000}
     :dispatch {:index {:handler index-handler}
                :api {:match {:path "/api"}
                      :proxy {:targets both
                              :request-headers {:set {"x-proxy" "busker"}}}
                      :headers {:set {"x-route" "api"}}
                      :on-log log-access}
                :pool {:match {:host "pool.internal"}
                       :internal? true
                       :proxy {:targets both}
                       :headers {:set {"x-route" "pool"}}
                       :on-log log-access}
                :private {:match {:path "/private"}
                          :handler (private-handler blue)
                          :headers {:set {"x-route" "private"}}
                          :on-log log-access}
                :internal {:match {:path "/internal"}
                           :handler internal-handler
                           :on-log log-access}
                :edge {:match {:path "/edge"}
                       :handler (edge-handler blue green)
                       :on-log log-access}
                :metrics {:match {:path "/metrics"}
                          :handler (fn [_]
                                     {:status 200
                                      :headers {"content-type" "application/edn"}
                                      :body (pr-str (busker/route-metrics @server_))})}}}))

(defn -main
  [& _]
  (let [cleanups_ (atom '())
        register! (fn [f] (swap! cleanups_ conj f))
        cleanup! (fn []
                   (let [fs (first (swap-vals! cleanups_ (constantly '())))]
                     (doseq [f fs]
                       (try (f) (catch Throwable _ nil)))))
        dir (.toFile (Files/createTempDirectory "busker-proxy-demo" (make-array FileAttribute 0)))]
    (register! #(.delete dir))
    (.addShutdownHook (Runtime/getRuntime) (Thread. ^Runnable cleanup!))
    (try
      (let [blue (start-backend! dir "blue")
            _ (register! #(do (busker/stop! (:server blue))
                              (.delete (File. ^String (:socket blue)))))
            green (start-backend! dir "green")
            _ (register! #(do (busker/stop! (:server green))
                              (.delete (File. ^String (:socket green)))))
            backends {:blue blue :green green}
            server_ (promise)
            server (busker/start! (config backends server_))]
        (register! #(busker/stop! server))
        (deliver server_ server)
        (println (str "HTTP  http://" (env "BUSKER_HTTP_BIND" "127.0.0.1:8082")))
        @(promise))
      (catch Throwable t
        (cleanup!)
        (throw t)))))
