(ns ol.busker.examples-test
  (:require
   [babashka.process :as p]
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker.config :as config]
   [ol.busker.test-utils :as util]))

(def tls-host "localhost.examp1e.net")

(defn- example-path
  [& parts]
  (.getPath (apply io/file "examples" parts)))

(defn- read-deps-edn
  [example]
  (edn/read-string (slurp (example-path example "deps.edn"))))

(defn- clojure-source-blocks
  [path]
  (map second
       (re-seq #"(?s)\[source,clojure\]\n----\n(.*?)\n----"
               (slurp path))))

(defn- free-ports
  []
  (let [http (util/free-port)]
    {:http http
     :https (first (remove #{http} (repeatedly util/free-port)))}))

(def first-server-local-deps
  {:aliases
   {:local
    {:override-deps
     {'com.outskirtslabs/busker {:local/root "../../"}
      'com.outskirtslabs.busker/linux-x86-64 {:local/root "../../shim/linux-x86-64"}}
     :extra-deps
     {'com.outskirtslabs.busker/linux-aarch64 {:local/root "../../shim/linux-aarch64"}
      'com.outskirtslabs.busker/macos-x86-64 {:local/root "../../shim/macos-x86-64"}
      'com.outskirtslabs.busker/macos-aarch64 {:local/root "../../shim/macos-aarch64"}}}}})

(def first-server-main-form
  '(let [config-var (requiring-resolve 'main/config)
         start! (requiring-resolve 'main/start!)
         stop! (requiring-resolve 'main/stop!)]
     (alter-var-root config-var assoc-in
                     [:entrypoints :http :bind]
                     (System/getenv "BUSKER_HTTP_BIND"))
     (start!)
     (.addShutdownHook (Runtime/getRuntime) (Thread. #(stop!)))
     @(promise)))

(defn- example-command
  [example]
  (if (= "first-server" example)
    ["clojure" "-Sdeps" (pr-str first-server-local-deps)
     "-M:local:repl" "-e" (pr-str first-server-main-form)]
    ["clojure" "-M:run"]))

(defn- start-example!
  [example {:keys [http https]}]
  (p/process (example-command example)
             {:dir (example-path example)
              :extra-env {"BUSKER_HTTP_BIND" (format "127.0.0.1:%d" http)
                          "BUSKER_HTTPS_BIND" (format "127.0.0.1:%d" https)}
              :out :string
              :err :string
              :shutdown p/destroy-tree}))

(defn- stop-example!
  [proc]
  (p/destroy-tree proc)
  (deref proc 10000 {:exit :timeout}))

(defn- wait-for-server!
  ([proc port]
   (wait-for-server! proc port "/"))
  ([proc port path]
   (loop [attempt 0]
     (when-let [proc-result (deref proc 0 nil)]
       (throw (ex-info "Example server exited early" proc-result)))
     (let [result (util/curl :http :h1 port path :max-time 1)]
       (cond
         (zero? (:exit result))
         nil

         (< attempt 120)
         (do
           (Thread/sleep 250)
           (recur (inc attempt)))

         :else
         (throw (ex-info "Example server did not start"
                         {:port port
                          :path path
                          :proc (deref proc 0 nil)
                          :result result})))))))

(defn- curl*
  [scheme proto port path & {:as opts}]
  (apply util/curl scheme proto port path (mapcat identity opts)))

(defn- header-value
  [response header]
  (some->> (str/split-lines response)
           (some (fn [line]
                   (when (str/starts-with? (str/lower-case line)
                                           (str (str/lower-case header) ":"))
                     (str/trim (second (str/split line #":" 2))))))))

(deftest examples-layout-test
  (doseq [example ["quickstart" "early-hints" "sse" "first-server" "programmable-proxy"]]
    (testing example
      (is (.exists (io/file (example-path example "main.clj"))))
      (is (.exists (io/file (example-path example "deps.edn"))))
      (is (.exists (io/file (example-path example "README.md"))))
      (let [deps-edn (read-deps-edn example)
            readme (slurp (example-path example "README.md"))
            repl-example? (= "first-server" example)]
        (is (= (if repl-example?
                 {:git/url "https://github.com/outskirtslabs/busker"
                  :git/sha "5871d311fb6b2e6fa034bbcb833bc516d5c73253"}
                 {:local/root "../../"})
               (get-in deps-edn [:deps 'com.outskirtslabs/busker])))
        (if repl-example?
          (do
            (is (nil? (get-in deps-edn [:aliases :run])))
            (is (str/includes? readme "clojure -M:repl")))
          (do
            (is (= ["-m" "main"]
                   (get-in deps-edn [:aliases :run :main-opts])))
            (is (str/includes? readme "clojure -M:run"))))
        (is (str/includes? readme "curl"))))))

(deftest first-server-doc-source-test
  (let [[documented-deps _ documented-main]
        (clojure-source-blocks
         (io/file "doc" "modules" "ROOT" "pages" "guides" "first-server.adoc"))]
    (is (= {:deps (str/trim (slurp (example-path "first-server" "deps.edn")))
            :main (str/trim (slurp (example-path "first-server" "main.clj")))}
           {:deps (str/trim documented-deps)
            :main (str/trim documented-main)}))))

(deftest https-http3-guide-config-test
  (let [[documented-config]
        (clojure-source-blocks
         (io/file "doc" "modules" "ROOT" "pages" "guides" "https-http3.adoc"))
        user-config (-> (edn/read-string (str/replace documented-config "'" ""))
                        (assoc-in [:tls :storage :factory]
                                  'ol.clave.storage.file/file-storage)
                        (assoc-in [:tls :storage :root]
                                  (str "target/docs-https-http3-" (random-uuid)))
                        (assoc-in [:dispatch :app :handler]
                                  (fn [_] {:status 200 :body "ok"})))
        loaded (config/load! user-config)]
    (is (= {:manage ["app.example.com"]
            :entrypoints
            {:http {:bind ":80"
                    :tls false
                    :http1? true
                    :http2? true
                    :http3? false}
             :https {:bind ":443"
                     :tls {:tls-compatibility-mode :modern}
                     :http1? true
                     :http2? true
                     :http3? true}}}
           {:manage (get-in loaded [:tls :certificates :manage])
            :entrypoints
            (update-vals (:entrypoints loaded)
                         #(select-keys % [:bind :tls :http1? :http2? :http3?]))}))))

(deftest quickstart-example-test
  (let [{:keys [http https] :as ports} (free-ports)
        proc (start-example! "quickstart" ports)]
    (try
      (wait-for-server! proc http)
      (testing "HTTP/1.1 keep-alive promptly serves the next request"
        (dotimes [_ 10]
          (let [result (curl* :http :h1 http "/favicon.ico"
                              :max-time 0.5
                              :args ["-o" "/dev/null"
                                     "-w" "%{http_code} %{num_connects}\n"
                                     (format "http://127.0.0.1:%d/" http)
                                     "-o" "/dev/null"])]
            (is (= {:exit 0
                    :out  "200 1\n404 0\n"}
                   (select-keys result [:exit :out]))))))
      (testing "hello, echo, and large response"
        (let [hello (curl* :http :h1 http "/" :args ["-i"])
              large (curl* :http :h1 http "/large"
                           :args ["-D" "-" "-o" "/dev/null"])
              echo (curl* :http :h1 http "/echo"
                          :args ["-i" "-X" "POST" "-H" "content-type: text/plain"
                                 "--data" "ping"])]
          (is (zero? (:exit hello)))
          (is (str/includes? (:out hello) "Hello from Busker o/"))
          (is (zero? (:exit large)))
          (is (= "1048576" (header-value (:out large) "x-body-size")))
          (is (zero? (:exit echo)))
          (is (str/includes? (:out echo) "ping"))))
      (testing "protocol headers"
        (let [h1 (curl* :http :h1 http "/" :args ["-D" "-" "-o" "/dev/null"])
              h2 (curl* :https :h2 https "/" :args ["-D" "-" "-o" "/dev/null"])
              h3 (curl* :https :h3 https "/" :args ["-D" "-" "-o" "/dev/null"])]
          (is (= "HTTP/1.1" (header-value (:out h1) "x-protocol")))
          (is (= "HTTP/2.0" (header-value (:out h2) "x-protocol")))
          (is (= "HTTP/3.0" (header-value (:out h3) "x-protocol")))))
      (finally
        (stop-example! proc)))))

(deftest early-hints-example-test
  (let [{:keys [http https] :as ports} (free-ports)
        proc (start-example! "early-hints" ports)]
    (try
      (wait-for-server! proc http)
      (testing "html and css"
        (let [html (curl* :http :h1 http "/" :args ["-i"])
              css (curl* :http :h1 http "/app.css" :args ["-i"])]
          (is (zero? (:exit html)))
          (is (str/includes? (:out html) "<!doctype html>"))
          (is (zero? (:exit css)))
          (is (str/includes? (:out css) "font-family"))))
      (testing "early hints over http2"
        (let [h2 (curl* :https :h2 https "/" :args ["-v"])]
          (is (zero? (:exit h2)))
          (is (re-find #"HTTP/2 103" (:err h2)))
          (is (re-find #"link: </app.css>; rel=preload; as=style" (:err h2)))))
      (testing "protocol headers"
        (let [h1 (curl* :http :h1 http "/" :max-time 2 :args ["-D" "-" "-o" "/dev/null"])
              h2 (curl* :https :h2 https "/" :max-time 2 :args ["-D" "-" "-o" "/dev/null"])
              h3 (curl* :https :h3 https "/" :max-time 2 :args ["-D" "-" "-o" "/dev/null"])]
          (is (= "HTTP/1.1" (header-value (:out h1) "x-protocol")))
          (is (= "HTTP/2.0" (header-value (:out h2) "x-protocol")))
          (is (= "HTTP/3.0" (header-value (:out h3) "x-protocol")))))
      (finally
        (stop-example! proc)))))

(deftest sse-example-test
  (let [{:keys [http https] :as ports} (free-ports)
        proc (start-example! "sse" ports)]
    (try
      (wait-for-server! proc http "/missing")
      (testing "events stream"
        (let [stream (curl* :http :h1 http "/"
                            :max-time 3
                            :args ["-i" "--no-buffer"])]
          (is (= 28 (:exit stream)))
          (is (str/includes? (:out stream) "content-type: text/event-stream"))
          (is (re-find #"data: \(ns main" (:out stream)))))
      (testing "brotli stream"
        (let [stream (curl* :https :h2 https "/"
                            :max-time 3
                            :args ["-i" "--no-buffer" "--compressed"
                                   "-H" "accept-encoding: br"])]
          (is (= 28 (:exit stream)))
          (is (= "br" (header-value (:out stream) "content-encoding")))
          (is (re-find #"data: \(ns main" (:out stream)))))
      (testing "protocol headers"
        (let [h1 (curl* :http :h1 http "/missing" :args ["-D" "-" "-o" "/dev/null"])
              h2 (curl* :https :h2 https "/missing" :args ["-D" "-" "-o" "/dev/null"])
              h3 (curl* :https :h3 https "/missing" :args ["-D" "-" "-o" "/dev/null"])]
          (is (= "HTTP/1.1" (header-value (:out h1) "x-protocol")))
          (is (= "HTTP/2.0" (header-value (:out h2) "x-protocol")))
          (is (= "HTTP/3.0" (header-value (:out h3) "x-protocol")))))
      (finally
        (stop-example! proc)))))

(deftest programmable-proxy-example-test
  (let [{:keys [http] :as ports} (free-ports)
        proc (start-example! "programmable-proxy" ports)
        get-body (fn [path & args]
                   (let [{:keys [exit out]} (curl* :http :h1 http path :args (into ["-i"] args))]
                     (is (zero? exit) path)
                     out))]
    (try
      (wait-for-server! proc http)
      (testing "a static :proxy route"
        (let [out (get-body "/api/hello?x=1")]
          (is (= "api" (header-value out "x-route")))
          (is (str/includes? out ":uri \"/hello\", :query \"x=1\""))
          (is (str/includes? out ":x-proxy \"busker\""))))
      (testing "forwards after a token check"
        (is (str/includes? (get-body "/private/items") "401 Unauthorized"))
        (is (str/includes? (get-body "/private/items" "-H" "authorization: Bearer demo")
                           ":uri \"/private/items\", :query nil, :x-user \"demo\""))
        (let [out (get-body "/internal/items" "-H" "authorization: Bearer demo")]
          (is (= "pool" (header-value out "x-route")))
          (is (str/includes? out ":uri \"/v2/items\"")))
        (is (str/includes? (get-body "/v2/items" "-H" "Host: pool.internal") "404 Not Found")))
      (testing "client calls"
        (let [out (get-body "/edge/rewrite")]
          (is (= "busker" (header-value out "x-served-by")))
          (is (nil? (header-value out "x-backend-secret")))
          (is (str/includes? out "report from blue")))
        (is (str/includes? (get-body "/edge/upload" "--data-binary" (apply str (repeat 1000 "x")))
                           "green received 1000 bytes"))
        (is (str/includes? (get-body "/edge/failover") "report from green"))
        (is (str/includes? (get-body "/edge/fan-out") ":backend \"green\"")))
      (testing "route metrics"
        (let [edge-requests #(get-in (edn/read-string (:out (curl* :http :h1 http "/metrics")))
                                     [:edge :requests])]
          (is (= 4 (loop [n 0]
                     (let [v (edge-requests)]
                       (if (or (= 4 v) (< 50 n))
                         v
                         (do (Thread/sleep 100) (recur (inc n))))))))))
      (finally
        (stop-example! proc)))))

(deftest first-server-example-test
  (let [{:keys [http] :as ports} (free-ports)
        proc (start-example! "first-server" ports)]
    (try
      (wait-for-server! proc http)
      (testing "plain HTTP hello"
        (let [hello (curl* :http :h1 http "/" :args ["-i"])]
          (is (= {:exit 0
                  :status? true
                  :body? true}
                 {:exit (:exit hello)
                  :status? (str/includes? (:out hello) "HTTP/1.1 200")
                  :body? (str/includes? (:out hello) "Hello from Busker over HTTP/1.1")}))))
      (testing "built-in gzip compression"
        (let [compressed (curl* :http :h1 http "/"
                                :args ["--compressed"
                                       "-H" "accept-encoding: gzip"
                                       "-i"])]
          (is (= {:exit 0
                  :content-encoding "gzip"
                  :body? true}
                 {:exit (:exit compressed)
                  :content-encoding (header-value (:out compressed) "content-encoding")
                  :body? (str/includes? (:out compressed) "Hello from Busker over HTTP/1.1")}))))
      (finally
        (stop-example! proc)))))