;; Copyright © 2017-2022 Rich Hickey, Alex Miller, and contributors
;;
;; All rights reserved. The use and distribution terms for this software are covered by the Eclipse Public License 1.0 which can be found in the file LICENSE at the root of this distribution. By using this software in any fashion, you are agreeing to be bound by the terms of this license. You must not remove this notice, or any other, from this software.
;; https://github.com/clojure/tools.deps/blob/ecc80420c1b734b384f7a42df91684cdbc37ddc6/src/test/clojure/clojure/tools/deps/util.clj
(ns ol.busker.test-utils
  (:require
   [babashka.process :as p]
   [clojure.string :as str]
   [clojure.java.io :as io])
  (:import
   [java.net DatagramSocket InetAddress InetSocketAddress ServerSocket Socket]))

(defn fixture-cert-path
  []
  (.getAbsolutePath (io/file "src/test/fixtures/server.crt")))

(defn fixture-key-path
  []
  (.getAbsolutePath (io/file "src/test/fixtures/server.key")))

(def static-tls
  {:certificates {:load [{:type :pem
                          :cert-file (fixture-cert-path)
                          :key-file (fixture-key-path)}]}})

(def tls-sni-host
  "localhost.examp1e.net")

(defn fixture-cert-pem
  []
  (slurp (fixture-cert-path)))

(defn fixture-key-pem
  []
  (slurp (fixture-key-path)))

(defn temp-unix-socket-path
  []
  (let [file (io/file (java.io.File/createTempFile "busker-test-" ".sock"))]
    (.delete ^java.io.File file)
    (.getAbsolutePath ^java.io.File file)))

(defn fixture-tls-bundle
  []
  {:certificate [(fixture-cert-pem)]
   :private-key (fixture-key-pem)})

(defn deep-merge
  [& values]
  (if (every? map? values)
    (apply merge-with deep-merge values)
    (last values)))

(defn with-static-tls
  [config]
  (update config :tls #(deep-merge static-tls (or % {}))))

(defn openssl-session-handshake
  [port tls-version session-file save?]
  (let [tls-arg (case tls-version
                  :tls1.2 "-tls1_2"
                  :tls1.3 "-tls1_3"
                  "")
        linger-seconds (if (= :tls1.3 tls-version) 2 1)
        sess-arg (if save? "-sess_out" "-sess_in")
        cmd (str "(printf 'GET / HTTP/1.1\\r\\nHost: " tls-sni-host
                 "\\r\\nConnection: close\\r\\n\\r\\n'; sleep "
                 linger-seconds
                 ") | timeout 8 openssl s_client"
                 " -connect 127.0.0.1:" port
                 " -servername " tls-sni-host
                 " " tls-arg
                 " " sess-arg
                 " " session-file
                 " 2>&1")
        result (p/shell {:out :string :err :string :continue true}
                        "bash" "-c" cmd)
        out (str (:out result) (:err result))]
    {:exit (:exit result)
     :out out
     :new? (str/includes? out "New,")
     :reused? (str/includes? out "Reused,")}))

(defn with-handler
  [handler config]
  (assoc config :dispatch {:app {:handler handler}}))

(defn- format-url-host
  [host]
  (if (and (string? host)
           (str/includes? host ":")
           (not (str/starts-with? host "["))
           (not (str/ends-with? host "]")))
    (str "[" host "]")
    host))

(defn- curl-url
  [scheme host port path]
  (str (name scheme)
       "://"
       host
       (when (some? port)
         (str ":" port))
       path))

(defn- loopback-port-available?
  [^InetAddress address port]
  (try
    (with-open [tcp (ServerSocket.)
                udp (DatagramSocket. nil)]
      (.setReuseAddress tcp true)
      (.setReuseAddress udp true)
      (.bind tcp (InetSocketAddress. address (int port)))
      (.bind udp (InetSocketAddress. address (int port)))
      true)
    (catch Throwable _
      false)))

(defn curl
  "Runs curl and returns its `:exit`, `:out` and `:err`. With `:write-stdin`,
  calls it with curl's standard input and closes that input when it returns.
  Java buffers that stream, so the function must flush what curl is to read."
  [scheme proto port path & {:keys [host max-time args unix-socket write-stdin]
                             :or {host "127.0.0.1" max-time 10}
                             :as opts}]
  (let [scheme (or (:scheme opts) scheme)
        https? (= :https scheme)
        explicit-host? (contains? opts :host)
        host (if (and https? (not explicit-host?) (= "127.0.0.1" host))
               "localhost.examp1e.net"
               host)
        url-host (format-url-host host)
        sni-resolve-args (if (and https? (not explicit-host?)
                                  (= "localhost.examp1e.net" host)
                                  (some? port)
                                  (nil? unix-socket))
                           ["--resolve" (str host ":" port ":127.0.0.1")]
                           [])
        proto-args (case proto
                     :h1 ["--http1.1"]
                     :h2 ["--http2"]
                     :h3 ["--http3-only"]
                     [])
        default-args (cond-> ["-k" "-s" "--max-time" (str max-time)]
                       (str/includes? url-host ":")
                       (conj "-g"))
        unix-socket-args (if unix-socket
                           ["--unix-socket" unix-socket]
                           [])
        url (curl-url scheme url-host port path)
        curl-args (concat proto-args
                          default-args
                          unix-socket-args
                          sni-resolve-args
                          (or args [])
                          [url])]
    (if write-stdin
      (let [proc (apply p/process {:out :string :err :string} "curl" curl-args)]
        (with-open [^java.io.OutputStream stdin (:in proc)]
          (write-stdin stdin))
        @proc)
      (apply p/shell {:out :string :err :string :continue true}
             "curl"
             curl-args))))

(defn wait-for-curl-ready!
  [scheme proto port path & {:keys [host max-time args unix-socket
                                    attempts delay-ms]
                             :or {attempts 30
                                  delay-ms 100
                                  max-time 2}
                             :as _opts}]
  (loop [attempt 0]
    (let [curl-opts (cond-> [:max-time max-time]
                      host (conj :host host)
                      unix-socket (conj :unix-socket unix-socket)
                      args (conj :args args))
          result (try
                   (apply curl scheme proto port path curl-opts)
                   (catch Throwable t
                     t))]
      (cond
        (and (map? result) (zero? (:exit result)))
        result

        (< attempt (dec attempts))
        (do
          (Thread/sleep delay-ms)
          (recur (inc attempt)))

        (instance? Throwable result)
        (throw result)

        :else
        result))))

(defn wait-for-port-open!
  [host port & {:keys [attempts delay-ms connect-timeout-ms]
                :or {attempts 30
                     delay-ms 100
                     connect-timeout-ms 200}}]
  (loop [attempt 0]
    (let [open?
          (try
            (with-open [socket (Socket.)]
              (.connect socket (InetSocketAddress. ^String host (int port))
                        (int connect-timeout-ms))
              true)
            (catch Throwable _
              false))]
      (cond
        open?
        true

        (< attempt (dec attempts))
        (do
          (Thread/sleep delay-ms)
          (recur (inc attempt)))

        :else
        false))))

(defn free-port
  "Returns a port that is free for TCP and UDP on the IPv4 and IPv6 loopback
  addresses, picked at random from `low` (inclusive) to `high` (exclusive),
  20000 to 32767 by default."
  ([]
   (free-port 20000 32767))
  ([low high]
   (let [ipv4-loopback (InetAddress/getByName "127.0.0.1")
         ipv6-loopback (InetAddress/getByName "::1")]
     (loop [attempt 0]
       (when (>= attempt 32)
         (throw (ex-info "Unable to allocate a free test port"
                         {:attempts attempt :low low :high high})))
       (let [candidate (+ low (rand-int (- high low)))
             available? (and (loopback-port-available? ipv4-loopback candidate)
                             (loopback-port-available? ipv6-loopback candidate))]
         (if available?
           candidate
           (recur (inc attempt))))))))

(defn submap?
  "Is m1 a subset of m2?"
  [m1 m2]
  (if (and (map? m1) (map? m2))
    (every? (fn [[k v]] (and (contains? m2 k)
                             (submap? v (get m2 k))))
            m1)
    (= m1 m2)))

(defn submap-debug?
  "Is m1 a subset of m2?
   Print missing keys or mismatched values."
  [m1 m2]
  (if (and (map? m1) (map? m2))
    (every? (fn [[k v]]
              (when (not (contains? m2 k)) (println "m1 has key, m2 does not: " k))
              (and (contains? m2 k) (submap? v (get m2 k))))
            m1)
    (if (= m1 m2)
      true
      (do
        (println "Nested values don't match, m1 val=" m1 "m2 val=" m2)
        false))))
