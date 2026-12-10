(ns ^:no-doc ol.busker.native.route-path
  "FFM calls that register a route path with its filters, request counters
  and access log callback.

  The header commands, the counters and the log upcall stub are in the
  generation arena. H2O reads the commands while it sets up a response, and
  the route loggers add to the counters and call the log stub when H2O
  disposes a request. These happen only while a context of the generation is
  live, so the arena must close after every context is disposed.

  ## Related Namespaces

  - [[ol.busker.route-headers]] compiles the header commands.
  - [[ol.busker.route-metrics]] reads the counters.
  - [[ol.busker.route-log]] runs the `:on-log` callbacks.
  - [[ol.busker.generation.effects]] registers the routes."
  (:require
   [babashka.ffi :as ffi :refer [defcfn]]
   [ol.busker.native.loader])
  (:import
   [java.lang.foreign MemorySegment ValueLayout]
   [java.nio.charset StandardCharsets]
   [java.util Locale]))

(set! *warn-on-reflection* true)

(def ^:private h2o-header-command
  "H2O_HEADERS_CMD_* of each operation of [[ol.busker.route-headers/commands]]."
  {:add 1
   :merge 3
   :set 4
   :unset 6})

(def ffi-clj-header-command-t
  [:struct [[:cmd :int]
            [:name :pointer]
            [:name_len :long]
            [:value :pointer]
            [:value_len :long]]])

(defcfn header-commands-size*
  "clj_h2o_header_commands_size"
  [:pointer :long] :long)

(defcfn header-commands-init*
  "clj_h2o_header_commands_init"
  [:pointer :pointer :long] :pointer)

(defcfn register-route-path*
  "clj_h2o_register_route_path"
  [:pointer :pointer :pointer :pointer :int] :pointer)

(defcfn register-route-logger*
  "clj_h2o_register_route_logger"
  [:pointer :pointer :int :pointer] :pointer)

(defcfn route-metrics-size
  "Returns the native size of the counters of one route."
  "clj_route_metrics_size"
  [] :long)

(defcfn log-event-size
  "Returns the native size of `clj_route_log_event_t`."
  "clj_route_log_event_size"
  [] :long)

;; Byte offsets of the fields of clj_route_log_event_t. A native test checks
;; the size against the shim. Text field i (authority, method, original path,
;; path) has its pointer at 16i and its length at 16i + 8.
(def ^:no-doc ^:const log-event-bytes-sent-offset 64)
(def ^:no-doc ^:const log-event-req-body-bytes-received-offset 72)
(def ^:no-doc ^:const log-event-upstream-bytes-sent-offset 80)
(def ^:no-doc ^:const log-event-upstream-bytes-received-offset 88)
(def ^:no-doc ^:const log-event-duration-ns-offset 96)
(def ^:no-doc ^:const log-event-route-index-offset 104)
(def ^:no-doc ^:const log-event-status-offset 108)
(def ^:no-doc ^:const log-event-http-version-offset 112)
(def ^:no-doc ^:const log-event-size-bytes 120)

(defn- event-text
  "Copies text field `i` of `event` as UTF-8, or returns nil when it is empty
  or its pointer is NULL."
  [^MemorySegment event ^long i]
  (let [length (.get event ValueLayout/JAVA_LONG (+ (* 16 i) 8))]
    (when (pos? length)
      (let [^MemorySegment ptr (.get event ValueLayout/ADDRESS (* 16 i))]
        (when-not (ffi/null? ptr)
          (String. ^bytes (.toArray (.reinterpret ptr length)
                                    ValueLayout/JAVA_BYTE)
                   StandardCharsets/UTF_8))))))

(defn- protocol
  "Returns the Ring `:protocol` of H2O's `req->version`, such as
  \"HTTP/1.1\" for 0x101, or nil for 0."
  [^long version]
  (when (pos? version)
    (str "HTTP/" (bit-shift-right version 8) "." (bit-and version 0xff))))

(defn read-log-event
  "Copies the access log event at `event-ptr` into a map. `route-ids` are
  the route ids in route index order. Valid only in the log callback on the
  worker thread, because H2O frees the request's strings when it returns."
  [^MemorySegment event-ptr route-ids]
  (let [event (.reinterpret event-ptr log-event-size-bytes)
        long-at #(.get event ValueLayout/JAVA_LONG (long %))
        int-at #(.get event ValueLayout/JAVA_INT (long %))
        status (int-at log-event-status-offset)
        ^String method (event-text event 1)]
    {:route-id (nth route-ids (Integer/toUnsignedLong (int-at log-event-route-index-offset)))
     :status (when-not (zero? status) status)
     :request-method (some-> method (.toLowerCase Locale/ROOT) keyword)
     :host (event-text event 0)
     :original-uri (event-text event 2)
     :uri (event-text event 3)
     :protocol (protocol (int-at log-event-http-version-offset))
     :bytes-sent (long-at log-event-bytes-sent-offset)
     :req-body-bytes-received (long-at log-event-req-body-bytes-received-offset)
     :upstream-bytes-sent (long-at log-event-upstream-bytes-sent-offset)
     :upstream-bytes-received (long-at log-event-upstream-bytes-received-offset)
     :duration-ns (long-at log-event-duration-ns-offset)}))

(defn create-log-callback
  "Returns a `clj_route_log_cb` stub in `arena` that calls `f` with the event
  pointer on the worker thread. `f` must not throw, since the stub returns to
  native code."
  [arena f]
  (ffi/callback arena f [:pointer] :void))

(defn- utf8-length
  ^long [^String s]
  (alength (.getBytes s StandardCharsets/UTF_8)))

(defn create-header-commands
  "Builds the H2O header commands of `commands`, from
  [[ol.busker.route-headers/commands]], in `arena`. Returns NULL for no
  commands."
  [arena commands]
  (if (empty? commands)
    ffi/null
    (with-open [scratch (ffi/confined-arena)]
      (let [n (count commands)
            cmds (ffi/alloc scratch [:array ffi-clj-header-command-t n])
            _ (ffi/write cmds [:array ffi-clj-header-command-t n]
                         (mapv (fn [[op name value]]
                                 {:cmd (h2o-header-command op)
                                  :name (ffi/string->ptr scratch name)
                                  :name_len (utf8-length name)
                                  :value (ffi/string->ptr scratch value)
                                  :value_len (utf8-length value)})
                               commands))
            storage (ffi/alloc arena (header-commands-size* cmds n) 16)
            result (header-commands-init* storage cmds n)]
        (when (ffi/null? result)
          (throw (ex-info "Could not create the native header commands of a route"
                          {:commands commands})))
        result))))

(defn create-route-metrics
  "Allocates zeroed counters for `route-count` routes in `arena`."
  ^MemorySegment [arena route-count]
  (ffi/alloc arena (* (long route-count) (long (route-metrics-size))) 64))

(defn register-path
  "Registers `path` on the hostconf at `hostconf-ptr` with the header
  commands `headers` from [[create-header-commands]], response compression
  when `flat-config-ptr` enables it, and an internal-only filter handler when
  `internal?` is true. Returns the path."
  [hostconf-ptr path headers flat-config-ptr internal?]
  (let [pathconf (with-open [scratch (ffi/confined-arena)]
                   (register-route-path* hostconf-ptr (ffi/string->ptr scratch path)
                                         headers flat-config-ptr
                                         (if internal? 1 0)))]
    (when (ffi/null? pathconf)
      (throw (ex-info "Could not register a native path" {:path path})))
    pathconf))

(defn register-route-path
  "Registers `path` as [[register-path]] does, with a logger that counts
  each request in the counters of `route-index` in `route-metrics`. When
  `log-callback` is not NULL, the logger also passes each request's event to
  it, from [[create-log-callback]]. Returns the path for the route's handler."
  [hostconf-ptr path headers flat-config-ptr internal? route-metrics route-index log-callback]
  (let [pathconf (register-path hostconf-ptr path headers flat-config-ptr internal?)
        size (long (route-metrics-size))]
    (when (ffi/null? (register-route-logger*
                      pathconf
                      (ffi/slice route-metrics (* size (long route-index)) size)
                      (int route-index)
                      log-callback))
      (throw (ex-info "Could not register the native path of a route"
                      {:path path :route-index route-index})))
    pathconf))
