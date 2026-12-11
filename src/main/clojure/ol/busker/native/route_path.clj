(ns ^:no-doc ol.busker.native.route-path
  "FFM calls that register a route path with its filters, request counters
  and access log callback.

  Dynamic response header descriptors and per-worker header revisions live on
  the C heap. Route counters and the lazily created log upcall stub live in
  the generation arena. The route loggers add to the counters and call the log
  stub when H2O disposes a request. These happen only while a context of the
  generation is live, so the arena must close after every context is disposed.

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

(defcfn headers-desc-create*
  "clj_headers_desc_create"
  [:pointer :long] :pointer)

(defcfn headers-desc-release
  "Releases a native response header descriptor created by [[create-headers-desc]]."
  "clj_headers_desc_release"
  [:pointer] :void)

(defcfn headers-worker-prepare*
  "clj_headers_worker_prepare"
  [:pointer :pointer :pointer] :int)

(defcfn headers-worker-publish*
  "clj_headers_worker_publish"
  [:pointer :pointer] :void)

(defcfn headers-worker-discard*
  "clj_headers_worker_discard"
  [:pointer :pointer] :void)

(defcfn register-route-path*
  "clj_h2o_register_route_path"
  [:pointer :pointer :pointer :pointer :int :pointer] :pointer)

(defcfn register-route-logger*
  "clj_h2o_register_route_logger"
  [:pointer :pointer :int :pointer] :pointer)

(defcfn route-logger-set-on-log*
  "clj_h2o_route_logger_set_on_log"
  [:pointer :pointer] :void)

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

(def ^:private prepare-status
  {0 :ok
   -1 :error
   -2 :cap-full})

(defn create-headers-desc
  "Allocates an immutable C-heap response header descriptor for `commands`
  (from [[ol.busker.route-headers/commands]]). Accepts nil or an empty
  collection to build an empty header revision. Release with
  [[release-headers-desc!]]."
  [commands]
  (let [n (count commands)
        desc (if (zero? n)
               (headers-desc-create* ffi/null 0)
               (with-open [scratch (ffi/confined-arena)]
                 (let [cmds (ffi/alloc scratch [:array ffi-clj-header-command-t n])]
                   (ffi/write cmds [:array ffi-clj-header-command-t n]
                              (mapv (fn [[op name value]]
                                      {:cmd (h2o-header-command op)
                                       :name (ffi/string->ptr scratch name)
                                       :name_len (utf8-length name)
                                       :value (ffi/string->ptr scratch value)
                                       :value_len (utf8-length value)})
                                    commands))
                   (headers-desc-create* cmds n))))]
    (when (or (nil? desc) (ffi/null? desc))
      (throw (ex-info "Could not create the native header descriptor of a route"
                      {:commands commands})))
    desc))

(defn release-headers-desc!
  "Releases a native response header descriptor created by [[create-headers-desc]]."
  [desc-ptr]
  (when (and desc-ptr (not (ffi/null? desc-ptr)))
    (headers-desc-release desc-ptr)))

(defn headers-worker-prepare!
  "Prepares a candidate response header revision from `desc-ptr` on `ctx-ptr`
  for `filter-ptr`. Must run on that worker's event loop thread. Returns `:ok`,
  `:cap-full`, or `:error`."
  [ctx-ptr filter-ptr desc-ptr]
  (prepare-status (headers-worker-prepare* ctx-ptr filter-ptr desc-ptr) :error))

(defn headers-worker-publish!
  "Publishes the prepared response header revision on `ctx-ptr` for `filter-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr filter-ptr]
  (headers-worker-publish* ctx-ptr filter-ptr))

(defn headers-worker-discard!
  "Discards the prepared response header revision on `ctx-ptr` for `filter-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr filter-ptr]
  (headers-worker-discard* ctx-ptr filter-ptr))

(defn set-route-logger-on-log!
  "Atomically updates the log callback pointer of `logger-ptr` with release
  semantics."
  [logger-ptr callback-ptr]
  (route-logger-set-on-log* logger-ptr (or callback-ptr ffi/null)))

(defn create-route-metrics
  "Allocates zeroed counters for `route-count` routes in `arena`."
  ^MemorySegment [arena route-count]
  (ffi/alloc arena (* (long route-count) (long (route-metrics-size))) 64))

(defn register-path
  "Registers a non-user `path` (such as an ACME challenge path) on the hostconf
  at `hostconf-ptr` with response compression when `flat-config-ptr` enables it,
  and an internal-only filter handler when `internal?` is true. Returns the path."
  [hostconf-ptr path flat-config-ptr internal?]
  (let [pathconf (with-open [scratch (ffi/confined-arena)]
                   (register-route-path* hostconf-ptr (ffi/string->ptr scratch path)
                                         ffi/null flat-config-ptr
                                         (if internal? 1 0) ffi/null))]
    (when (ffi/null? pathconf)
      (throw (ex-info "Could not register a native path" {:path path})))
    pathconf))

(defn register-route-path
  "Registers a user route `path` on `hostconf-ptr` with a dynamic response
  header filter initialized from `headers-desc`, response compression when
  `flat-config-ptr` enables it, an internal-only guard when `internal?` is true,
  and a route logger counting into `route-metrics` at `route-index` with initial
  `log-callback`. Returns `{:pathconf :headers-filter :logger}`."
  [hostconf-ptr path headers-desc flat-config-ptr internal? route-metrics route-index log-callback]
  (let [[pathconf headers-filter]
        (with-open [scratch (ffi/confined-arena)]
          (let [out-filter (ffi/alloc scratch :pointer)
                pathconf (register-route-path* hostconf-ptr (ffi/string->ptr scratch path)
                                               (or headers-desc ffi/null) flat-config-ptr
                                               (if internal? 1 0) out-filter)
                filter-ptr (when-not (ffi/null? pathconf)
                             (ffi/read out-filter :pointer))]
            [pathconf filter-ptr]))]
    (when (or (ffi/null? pathconf) (nil? headers-filter) (ffi/null? headers-filter))
      (throw (ex-info "Could not register a native route path" {:path path})))
    (let [size (long (route-metrics-size))
          logger (register-route-logger*
                  pathconf
                  (ffi/slice route-metrics (* size (long route-index)) size)
                  (int route-index)
                  (or log-callback ffi/null))]
      (when (ffi/null? logger)
        (throw (ex-info "Could not register the native logger of a route"
                        {:path path :route-index route-index})))
      {:pathconf pathconf
       :headers-filter headers-filter
       :logger logger})))
