(ns ol.busker.acme-routing-test
  "Plain HTTP entrypoints serve the HTTP-01 challenges of managed names at
  `/.well-known/acme-challenge` before Busker calls a route's Ring handler."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.clave-adapter :as clave-adapter]
   [ol.busker.proxy :as proxy]
   [ol.busker.routes :as busker-routes]
   [ol.busker.test-utils :as util]
   [ol.clave.acme.solver.http :as http-solver]
   [ol.clave.automation :as automation])
  (:import
   [java.util.concurrent LinkedBlockingQueue]))

(def ^:private token
  "pending-token")

(def ^:private key-authorization
  "pending-token.thumbprint")

(defn- fetch
  "Sends one request on `scheme` with `host` as the Host header. Returns
  `[status body]`."
  [scheme ports host path]
  (let [result (util/curl scheme :h1 (ports scheme) path
                          :max-time 5
                          :args ["-H" (str "Host: " host) "-w" "\n%{http_code}"])
        out (:out result)
        split (str/last-index-of out "\n")]
    (is (= 0 (:exit result)) (str "curl failed: " (:err result)))
    [(parse-long (subs out (inc split))) (subs out 0 split)]))

(defn- with-managed-server
  "Starts a server with plain and TLS entrypoints, `dispatch` and the managed
  names `names`, and calls `f` with the server and its ports. Clave runs
  without a CA and has one pending HTTP-01 challenge."
  [names dispatch f]
  (let [ports {:http (util/free-port) :https (util/free-port)}]
    (with-redefs [clave-adapter/initial-cert-wait-timeout-ms 200
                  clave-adapter/event-poll-timeout-ms 10
                  http-solver/solver (fn [] {:registry (atom {token key-authorization})})
                  automation/create (fn [_] {:id ::system})
                  automation/start identity
                  automation/manage-domains (fn [_ _] nil)
                  automation/subscribe-events (fn [_] (LinkedBlockingQueue.))
                  automation/unsubscribe-events (fn [_ _] nil)
                  automation/lookup-cert (fn [_ _] nil)
                  automation/stop (fn [_] nil)]
      (let [server (busker/start!
                    (util/with-static-tls
                      {:tls {:certificates {:manage names}
                             :issuers [{:directory-url "https://acme.example/directory"}]}
                       :entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                                     :https {:bind (str "127.0.0.1:" (:https ports))
                                             :tls {:tls-compatibility-mode :modern}}}
                       :dispatch dispatch}))]
        (try
          (util/wait-for-port-open! "127.0.0.1" (:http ports))
          (util/wait-for-port-open! "127.0.0.1" (:https ports))
          (f server ports)
          (finally
            (busker/stop! server)))))))

(defn- routes
  "Builds a `:dispatch` of `id->route` where each route counts its calls in
  `calls_`."
  [calls_ id->route]
  (into {}
        (map (fn [[id r]]
               [id (merge {:handler (fn [req]
                                      (swap! calls_ inc)
                                      {:status 200 :body (str (name id) " " (:uri req))})}
                          r)]))
        id->route))

(def ^:private challenge-uri
  (str "/.well-known/acme-challenge/" token))

(deftest challenge-test
  (let [calls_ (atom 0)]
    (with-managed-server
      ["app.example.com" "api.example.com"]
      (routes calls_ {:app {:match {:host "app.example.com"}}
                      :wild {:match {:host "*.example.com"}}})
      (fn [server ports]
        (testing "a plain HTTP challenge gets the key authorization without a Ring route call"
          (is (= [200 key-authorization] (fetch :http ports "app.example.com" challenge-uri)))
          (is (= [200 key-authorization] (fetch :http ports "api.example.com" challenge-uri)))
          (is (= 0 @calls_)))
        (testing "a challenge to the bind port, as Pebble sends it, gets the key authorization"
          (is (= [200 key-authorization]
                 (fetch :http ports (str "app.example.com:" (:http ports)) challenge-uri))))
        (testing "an unknown token gets 404"
          (is (= 404 (first (fetch :http ports "app.example.com" "/.well-known/acme-challenge/unknown"))))
          (is (= 0 @calls_)))
        (testing "other paths of a managed host still reach its route"
          (is (= [200 "app /"] (fetch :http ports "app.example.com" "/")))
          (is (= [200 "wild /x"] (fetch :http ports "api.example.com" "/x")))
          (is (= [200 "wild /x"] (fetch :http ports "www.example.com" "/x"))))
        (testing "an unmanaged host sharing the wildcard reaches the application even on the challenge path"
          (is (= [200 (str "wild " challenge-uri)]
                 (fetch :http ports "www.example.com" challenge-uri)))
          (is (= [200 "wild /.well-known/acme-challenge/unknown"]
                 (fetch :http ports "www.example.com" "/.well-known/acme-challenge/unknown"))))
        (testing "HTTPS has no challenge path"
          (is (= [200 (str "app " challenge-uri)] (fetch :https ports "app.example.com" challenge-uri)))
          (is (= [200 (str "wild " challenge-uri)] (fetch :https ports "api.example.com" challenge-uri))))
        (testing "route metrics list only the routes of :dispatch"
          (is (= #{:app :wild} (set (keys (busker/route-metrics server))))))))))

(deftest challenge-route-id-and-proxy-test
  (testing "a user route id of :ol.busker.routes/challenge reaches its handler and counters with ACME active"
    (let [calls_ (atom 0)]
      (with-managed-server
        ["app.example.com"]
        (routes calls_ {::busker-routes/challenge {:match {:host "app.example.com"}}})
        (fn [server ports]
          (is (= [200 key-authorization] (fetch :http ports "app.example.com" challenge-uri)))
          (is (= 0 @calls_))
          (is (= [200 "challenge /ok"] (fetch :http ports "app.example.com" "/ok")))
          (is (= [200 (str "challenge " challenge-uri)] (fetch :https ports "app.example.com" challenge-uri)))
          (is (= 2 @calls_))
          (is (contains? (busker/route-metrics server) ::busker-routes/challenge))))))

  (testing "a static :proxy route on a wildcard serves challenges on managed names and proxies unmanaged names unchanged"
    (let [up-port (util/free-port)
          upstream (busker/start!
                    {:entrypoints {:http {:bind (str "127.0.0.1:" up-port) :tls false}}
                     :dispatch {:up {:handler (fn [req]
                                                {:status 200
                                                 :body (str "upstream " (:uri req))})}}})]
      (try
        (util/wait-for-port-open! "127.0.0.1" up-port)
        (with-managed-server
          ["api.example.com"]
          {:wild {:match {:host "*.example.com"}
                  :proxy {:targets (str "http://127.0.0.1:" up-port)}
                  :headers {:set {"x-edge" "proxy"}}}}
          (fn [server ports]
            (is (= [200 key-authorization] (fetch :http ports "api.example.com" challenge-uri)))
            (is (= [200 "upstream /v1"] (fetch :http ports "api.example.com" "/v1")))
            (is (= [200 (str "upstream " challenge-uri)]
                   (fetch :http ports "other.example.com" challenge-uri)))
            (is (= [200 (str "upstream " challenge-uri)]
                   (fetch :https ports "api.example.com" challenge-uri)))
            (is (= #{:wild} (set (keys (busker/route-metrics server)))))))
        (finally
          (busker/stop! upstream))))))

(deftest challenge-without-plain-route-test
  (testing "a plain HTTP listener with only an HTTPS route serves challenges and 404 for other paths"
    (let [calls_ (atom 0)]
      (with-managed-server
        ["app.example.com"]
        (routes calls_ {:app {:entrypoints #{:https}}})
        (fn [_server ports]
          (is (= [200 key-authorization] (fetch :http ports "app.example.com" challenge-uri)))
          (is (= 404 (first (fetch :http ports "app.example.com" "/"))))
          (is (= 404 (first (fetch :http ports "other.example.com" "/"))))
          (is (= 0 @calls_))
          (is (= [200 "app /"] (fetch :https ports "app.example.com" "/")))
          (is (= 1 @calls_)))))))

(deftest forward-to-acme-challenge-rejected-test
  (testing "an internal proxy/forward cannot target the non-dispatch ACME HTTP-01 challenge path"
    (let [calls_ (atom 0)]
      (with-managed-server
        ["app.example.com"]
        {:app {:match {:host "app.example.com"}
               :handler (fn [_]
                          (swap! calls_ inc)
                          {:status 200 :body "app"})}
         :front {:match {:host "front.example.com"}
                 :handler (fn [_]
                            (proxy/forward {:path challenge-uri
                                            :host "app.example.com"}))}}
        (fn [_server ports]
          (is (= [200 key-authorization] (fetch :http ports "app.example.com" challenge-uri)))
          (is (= 500 (first (fetch :http ports "front.example.com" "/"))))
          (is (= 0 @calls_) "rejected forward does not fall back to :app"))))))
