(ns ^:no-doc ol.busker.clave-adapter
  "Adapts Clave certificate automation to Busker lifecycle operations.

  Key functions start certificate automation, poll its events, and provide HTTP ACME solver
  integration for configured listeners.

  ## Related Namespaces

  - [[ol.busker.runtime]] starts and stops certificate automation.
  - [[ol.busker.tickets]] manages TLS resumption state."
  (:require
   [clojure.spec.alpha :as s]
   [ol.busker.specs :as specs]
   [ol.clave.acme.solver.http :as http-solver]
   [ol.clave.automation :as automation]
   [taoensso.trove :as trove])
  (:import
   [java.util.concurrent TimeUnit]))

(set! *warn-on-reflection* true)

(def initial-cert-wait-timeout-ms
  120000)

(def event-poll-timeout-ms
  250)

(def ^:private clave-config-keys
  [:storage
   :issuers
   :issuer-selection
   :key-type
   :key-reuse
   :cache-capacity
   :solvers
   :ocsp
   :config-fn
   :http-client])

(defn- distinct-subject-names
  [subject-names]
  (->> subject-names
       (filter string?)
       distinct
       vec))

(defn- assert-managed-plan!
  [managed-plan]
  (if (s/valid? ::specs/managed-plan managed-plan)
    managed-plan
    (throw
     (ex-info "Invalid managed plan"
              {:managed-plan managed-plan
               :spec ::specs/managed-plan
               :explain (s/explain-data ::specs/managed-plan managed-plan)}))))

(defn build-managed-plan
  [config]
  (let [tls-config (:tls config)
        subject-names (distinct-subject-names
                       (get-in tls-config [:certificates :manage]))]
    (when (seq subject-names)
      (assert-managed-plan!
       {:subject-names subject-names
        :clave-config (select-keys tls-config clave-config-keys)}))))

(defn- certificate-failed-event?
  [event pending]
  (and (= :certificate-failed (:type event))
       (contains? pending (get-in event [:data :domain]))))

(defn- start-event-watcher!
  [system subject-names]
  (when (seq subject-names)
    (let [pending (set subject-names)]
      (try
        (let [queue (automation/subscribe-events system)]
          (try
            (let [running? (atom true)
                  worker
                  (future
                    (try
                      (loop []
                        (when @running?
                          (when-let [event (.poll queue event-poll-timeout-ms
                                                  TimeUnit/MILLISECONDS)]
                            (when (certificate-failed-event? event pending)
                              (trove/log! {:level :error
                                           :id ::certificate-obtain-failed
                                           :data {:event event
                                                  :subject-name
                                                  (get-in event [:data :domain])}})))
                          (recur)))
                      (catch InterruptedException _
                        nil)
                      (catch Throwable t
                        (trove/log! {:level :error
                                     :id ::certificate-event-watcher-failed
                                     :error t}))))]
              {:system system
               :queue queue
               :running? running?
               :worker worker})
            (catch Throwable t
              (automation/unsubscribe-events system queue)
              (throw t))))
        (catch Throwable t
          (trove/log! {:level :error
                       :id ::certificate-event-watcher-start-failed
                       :error t})
          nil)))))

(defn- stop-event-watcher!
  [watcher]
  (when watcher
    (reset! (:running? watcher) false)
    (future-cancel (:worker watcher))
    (automation/unsubscribe-events (:system watcher) (:queue watcher)))
  nil)

(defn lookup-certificate
  [runtime hostname]
  (if-let [system (:system runtime)]
    (let [bundle (automation/lookup-cert system hostname)]
      (trove/log! {:level :debug
                   :id (if bundle ::lookup-hit ::lookup-miss)
                   :data {:hostname hostname}})
      bundle)
    nil))

(defn start!
  [managed-plan]
  (when managed-plan
    (let [{:keys [subject-names clave-config]}
          (assert-managed-plan! managed-plan)
          http01-solver (http-solver/solver)
          clave-config (update clave-config :solvers
                               (fn [solvers]
                                 (assoc (or solvers {})
                                        :http-01 http01-solver)))
          system (automation/create clave-config)]
      (try
        (automation/start system)
        (let [event-watcher (start-event-watcher! system subject-names)]
          (try
            (automation/manage-domains system subject-names)
            (let [runtime {:system system
                           :managed-plan managed-plan
                           :subject-names subject-names
                           :http-solver http01-solver
                           :event-watcher event-watcher}]
              (assoc runtime :lookup-fn
                     (fn [hostname]
                       (lookup-certificate runtime hostname))))
            (catch Throwable t
              (stop-event-watcher! event-watcher)
              (throw t))))
        (catch Throwable t
          (automation/stop system)
          (throw t))))))

(defn challenge-handler
  "Returns the Ring handler of the HTTP-01 challenges of `runtime`. It
  answers a pending challenge token with 200 and any other path with 404."
  [runtime]
  (http-solver/handler (:http-solver runtime)))

(defn stop!
  [runtime]
  (try
    (stop-event-watcher! (:event-watcher runtime))
    (finally
      (when-let [system (:system runtime)]
        (automation/stop system))))
  nil)
