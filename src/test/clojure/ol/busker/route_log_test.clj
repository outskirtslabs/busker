(ns ol.busker.route-log-test
  "A route with `:on-log` gets the access log event of each request on a
  virtual thread after the request ends. A route without it makes no log
  upcall."
  (:require
   [clojure.test :refer [deftest is testing]]
   [ol.busker :as busker]
   [ol.busker.native.route-path :as route-path]
   [ol.busker.route-log :as route-log]
   [ol.busker.test-utils :as util]
   [taoensso.trove :as trove]))

(set! *warn-on-reflection* true)

(defn- await-events
  "Returns the events of `events_` once there are `n`, or what there is after
  5 s."
  [events_ n]
  (let [deadline (+ (System/currentTimeMillis) 5000)]
    (loop []
      (if (or (<= n (count @events_)) (< deadline (System/currentTimeMillis)))
        @events_
        (do (Thread/sleep 10) (recur))))))

(defn- collector
  [events_]
  (fn [event] (swap! events_ conj event)))

(defn- server-config
  [ports dispatch]
  (util/with-static-tls
    {:entrypoints {:http {:bind (str "127.0.0.1:" (:http ports)) :tls false}
                   :https {:bind (str "127.0.0.1:" (:https ports))
                           :http3? true
                           :tls {:tls-compatibility-mode :modern}}}
     :dispatch dispatch}))

(defn- start!
  [dispatch]
  (let [ports {:http (util/free-port) :https (util/free-port)}
        server (busker/start! (server-config ports dispatch))]
    (util/wait-for-port-open! "127.0.0.1" (:http ports))
    (util/wait-for-port-open! "127.0.0.1" (:https ports))
    [server ports]))

(defn- curl-ok
  [scheme proto port path & opts]
  (let [result (apply util/curl scheme proto port path opts)]
    (is (= 0 (:exit result)) (:err result))
    (:out result)))

(defn- hello
  [_req]
  (Thread/sleep 20)
  {:status 200 :body "hello"})

(deftest native-event-layout-test
  (is (= route-path/log-event-size-bytes (route-path/log-event-size))))

(deftest handler-route-event-test
  (let [events_ (atom [])
        [server ports] (start! {:app {:match {:path "/app"}
                                      :handler hello
                                      :on-log (collector events_)}})]
    (try
      (doseq [[scheme proto protocol] [[:http :h1 "HTTP/1.1"]
                                       [:https :h2 "HTTP/2.0"]
                                       [:https :h3 "HTTP/3.0"]]]
        (testing protocol
          (reset! events_ [])
          (let [port (ports scheme)]
            (is (= "hello" (curl-ok scheme proto port "/app/x?a=1&b=2"
                                    :args ["--data-binary" "abc"])))
            (let [[event :as events] (await-events events_ 1)]
              (is (= [{:route-id :app
                       :status 200
                       :request-method :post
                       :host (str (if (= :http scheme) "127.0.0.1" util/tls-sni-host) ":" port)
                       :original-uri "/app/x?a=1&b=2"
                       :uri "/app/x?a=1&b=2"
                       :protocol protocol
                       :bytes-sent 5
                       :req-body-bytes-received 3
                       :upstream-bytes-sent 0
                       :upstream-bytes-received 0}]
                     (mapv #(dissoc % :duration-ns) events)))
              (is (<= 20000000 (:duration-ns event) 5000000000)
                  "the duration covers the handler's 20 ms")))))
      (finally
        (busker/stop! server)))))

(defn- start-upstream!
  []
  (let [port (util/free-port)
        server (busker/start! {:entrypoints {:up {:bind (str "127.0.0.1:" port) :tls false}}
                               :dispatch {:app {:handler (fn [_] {:status 201 :body "from upstream"})}}})]
    (util/wait-for-curl-ready! :http :h1 port "/")
    [server port]))

(deftest proxy-route-event-test
  (let [events_ (atom [])
        [upstream up-port] (start-upstream!)
        [server ports] (start! {:api {:proxy {:targets (str "http://127.0.0.1:" up-port)}
                                      :on-log (collector events_)}})]
    (try
      (is (= "from upstream" (curl-ok :http :h1 (:http ports) "/items?id=7")))
      (let [[event :as events] (await-events events_ 1)]
        (is (= [{:route-id :api
                 :status 201
                 :request-method :get
                 :host (str "127.0.0.1:" (:http ports))
                 :original-uri "/items?id=7"
                 :uri "/items?id=7"
                 :protocol "HTTP/1.1"
                 :bytes-sent 13
                 :req-body-bytes-received 0}]
               (mapv #(dissoc % :duration-ns :upstream-bytes-sent :upstream-bytes-received)
                     events)))
        (testing "the upstream byte counts include the upstream request and response heads"
          (is (< (count "GET /items?id=7 HTTP/1.1\r\n") (:upstream-bytes-sent event) 4096))
          (is (< 13 (:upstream-bytes-received event) 4096))))
      (finally
        (busker/stop! server)
        (busker/stop! upstream)))))

(deftest aborted-exchange-event-test
  ;; HTTP/1.1 stops reading while the handler runs, so it sees the disconnect
  ;; only when it writes. HTTP/2 reads all the time and ends the stream at once.
  (testing "an exchange that ends before a response head logs a nil status"
    (let [events_ (atom [])
          release (promise)
          [server ports] (start! {:app {:handler (fn [_]
                                                   (deref release 5000 nil)
                                                   {:status 200 :body "late"})
                                        :on-log (collector events_)}})]
      (try
        (is (not= 0 (:exit (util/curl :https :h2 (:https ports) "/slow" :max-time 1))))
        (is (= [{:route-id :app :status nil :bytes-sent 0}]
               (mapv #(select-keys % [:route-id :status :bytes-sent]) (await-events events_ 1))))
        (finally
          (deliver release true)
          (busker/stop! server))))))

(deftest failing-on-log-test
  (testing "an :on-log that throws is logged and does not change responses"
    (let [logged_ (atom [])
          log-fn trove/*log-fn*
          failure (RuntimeException. "log sink down")]
      (trove/set-log-fn! (fn [_ns _coords _level id lazy_]
                           (when (= ::route-log/on-log-failed id)
                             (swap! logged_ conj (select-keys (force lazy_) [:error :data])))))
      (try
        (let [[server ports] (start! {:app {:handler hello
                                            :on-log (fn [_] (throw failure))}})]
          (try
            (is (= ["hello" "hello"]
                   [(curl-ok :http :h1 (:http ports) "/")
                    (curl-ok :http :h1 (:http ports) "/")]))
            (is (= [{:error failure :data {:route-id :app}}
                    {:error failure :data {:route-id :app}}]
                   (await-events logged_ 2)))
            (finally
              (busker/stop! server))))
        (finally
          (trove/set-log-fn! log-fn))))))

(deftest routes-without-on-log-make-no-log-upcall-test
  (let [upcalls_ (atom [])
        events_ (atom [])
        on-log-event! route-log/on-log-event!
        [upstream up-port] (start-upstream!)]
    (with-redefs [route-log/on-log-event! (fn [& args]
                                            (swap! upcalls_ conj :upcall)
                                            (apply on-log-event! args))]
      (let [[server ports] (start! {:plain {:match {:path "/plain"} :handler hello}
                                    :api {:match {:path "/api"}
                                          :proxy {:targets (str "http://127.0.0.1:" up-port)}}
                                    :logged {:match {:path "/logged"}
                                             :handler hello
                                             :on-log (collector events_)}})]
        (try
          (curl-ok :http :h1 (:http ports) "/plain")
          (curl-ok :http :h1 (:http ports) "/api")
          (is (= [] @upcalls_))
          (testing "while a route with :on-log on the same server makes one"
            (curl-ok :http :h1 (:http ports) "/logged")
            (await-events events_ 1)
            (is (= [:upcall] @upcalls_)))
          (finally
            (busker/stop! server)
            (busker/stop! upstream)))))))

(def ^:private live-events_ (atom []))

(defn live-target
  [event]
  (swap! live-events_ conj [:first (:route-id event)]))

(deftest var-and-symbol-on-log-re-evaluate-test
  (doseq [on-log [#'live-target 'ol.busker.route-log-test/live-target]]
    (testing (str on-log)
      (reset! live-events_ [])
      (let [original live-target
            [server ports] (start! {:app {:handler hello :on-log on-log}})]
        (try
          (curl-ok :http :h1 (:http ports) "/")
          (await-events live-events_ 1)
          (alter-var-root #'live-target
                          (constantly (fn [event]
                                        (swap! live-events_ conj [:second (:route-id event)]))))
          (curl-ok :http :h1 (:http ports) "/")
          (is (= [[:first :app] [:second :app]] (await-events live-events_ 2)))
          (finally
            (alter-var-root #'live-target (constantly original))
            (busker/stop! server)))))))

(defn- slow-on-log
  "Returns an `:on-log` that delivers `started`, sleeps 500 ms and delivers
  `:finished` or `:interrupted` to `finished`."
  [started finished]
  (fn [_]
    (deliver started true)
    (try
      (Thread/sleep 500)
      (deliver finished :finished)
      (catch InterruptedException _
        (deliver finished :interrupted)))))

(deftest stop-waits-for-pending-on-log-test
  (let [started (promise)
        finished (promise)
        [server ports] (start! {:app {:handler hello :on-log (slow-on-log started finished)}})]
    (curl-ok :http :h1 (:http ports) "/")
    (is (true? (deref started 5000 false)))
    (busker/stop! server)
    (is (= :finished (deref finished 0 :pending))
        "stop returns after the callback ends")))

(deftest reload-lets-pending-on-log-end-test
  (let [started (promise)
        finished (promise)
        events_ (atom [])
        [server ports] (start! {:app {:handler hello :on-log (slow-on-log started finished)}})]
    (try
      (curl-ok :http :h1 (:http ports) "/")
      (is (true? (deref started 5000 false)))
      (is (= :activated
             (busker/reload! server (server-config ports {:app {:match {:path "/new"}
                                                                :handler hello
                                                                :on-log (collector events_)}}))))
      (curl-ok :http :h1 (:http ports) "/new")
      (is (= [:app] (mapv :route-id (await-events events_ 1)))
          "the new generation logs the requests that it serves")
      (is (= :finished (deref finished 5000 :pending))
          "the retiring generation lets the callback end")
      (finally
        (busker/stop! server)))))

(deftest reload-replaces-anonymous-on-log-in-place-and-keeps-same-fn-unchanged-test
  (let [events-a_ (atom [])
        events-b_ (atom [])
        log-a (collector events-a_)
        log-b (collector events-b_)
        dispatch #(hash-map :app {:handler hello :on-log %})
        [server ports] (start! (dispatch log-a))]
    (try
      (is (= :unchanged
             (busker/reload! server (server-config ports (dispatch log-a)))))
      (curl-ok :http :h1 (:http ports) "/")
      (is (= [:app] (mapv :route-id (await-events events-a_ 1))))
      (is (= :activated
             (busker/reload! server (server-config ports (dispatch log-b)))))
      (curl-ok :http :h1 (:http ports) "/")
      (is (= [:app] (mapv :route-id (await-events events-b_ 1))))
      (finally
        (busker/stop! server)))))
