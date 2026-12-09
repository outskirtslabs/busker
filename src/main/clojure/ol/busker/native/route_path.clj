(ns ^:no-doc ol.busker.native.route-path
  "FFM calls that register a route path with its filters and request
  counters.

  The header commands and the counters are in the generation arena. H2O
  reads the commands while it sets up a response, and the route loggers add
  to the counters when H2O disposes a request. Both happen only while a
  context of the generation is live, so the arena must close after every
  context is disposed.

  ## Related Namespaces

  - [[ol.busker.route-headers]] compiles the header commands.
  - [[ol.busker.route-metrics]] reads the counters.
  - [[ol.busker.generation.effects]] registers the routes."
  (:require
   [babashka.ffi :as ffi :refer [defcfn]]
   [ol.busker.native.loader])
  (:import
   [java.lang.foreign MemorySegment]
   [java.nio.charset StandardCharsets]))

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
  [:pointer :pointer :pointer :pointer] :pointer)

(defcfn register-route-logger*
  "clj_h2o_register_route_logger"
  [:pointer :pointer] :pointer)

(defcfn route-metrics-size
  "Returns the native size of the counters of one route."
  "clj_route_metrics_size"
  [] :long)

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
  commands `headers` from [[create-header-commands]] and response compression
  when `flat-config-ptr` enables it. Returns the path."
  [hostconf-ptr path headers flat-config-ptr]
  (let [pathconf (with-open [scratch (ffi/confined-arena)]
                   (register-route-path* hostconf-ptr (ffi/string->ptr scratch path)
                                         headers flat-config-ptr))]
    (when (ffi/null? pathconf)
      (throw (ex-info "Could not register a native path" {:path path})))
    pathconf))

(defn register-route-path
  "Registers `path` as [[register-path]] does, with a logger that counts
  each request in the counters of `route-index` in `route-metrics`. Returns
  the path for the route's handler."
  [hostconf-ptr path headers flat-config-ptr route-metrics route-index]
  (let [pathconf (register-path hostconf-ptr path headers flat-config-ptr)
        size (long (route-metrics-size))]
    (when (ffi/null? (register-route-logger*
                      pathconf
                      (ffi/slice route-metrics (* size (long route-index)) size)))
      (throw (ex-info "Could not register the native path of a route"
                      {:path path :route-index route-index})))
    pathconf))
