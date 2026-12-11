(ns ^:no-doc ol.busker.native.proxy
  "FFM calls that register and update dynamic per-worker reverse proxy routes,
  and that hand a request to stock `lib/core/proxy.c` or to a route of its
  entrypoint for `ol.busker.proxy/forward`.

  Busker builds one client `SSL_CTX` for each upstream trust policy of a
  generation or differential reload batch. Descriptors and worker-local socket
  pools take references on it and release them on disposal. Route descriptors
  and per-worker revisions live on the C heap rather than in the generation
  arena.

  ## Related Namespaces

  - [[ol.busker.proxy-config]] validates and compiles the configuration.
  - [[ol.busker.generation.effects]] registers the routes."
  (:require
   [babashka.ffi :as ffi :refer [defcfn]]
   [ol.busker.native.loader]))

(set! *warn-on-reflection* true)

(defcfn target-url-check* "clj_proxy_target_url_check" [:string] :int)
(defcfn client-ssl-ctx-create* "clj_proxy_client_ssl_ctx_create" [:int :pointer] :pointer)
(defcfn client-ssl-ctx-release "clj_proxy_client_ssl_ctx_release" [:pointer] :void)
(defcfn configure-global* "clj_proxy_configure_global" [:pointer :pointer :pointer] :void)
(defcfn desc-create* "clj_proxy_desc_create" [:pointer :pointer] :pointer)
(defcfn desc-release "clj_proxy_desc_release" [:pointer] :void)
(defcfn register* "clj_proxy_register" [:pointer :pointer :pointer] :pointer)
(defcfn worker-prepare* "clj_proxy_worker_prepare" [:pointer :pointer :pointer] :int)
(defcfn worker-publish* "clj_proxy_worker_publish" [:pointer :pointer] :void)
(defcfn worker-discard* "clj_proxy_worker_discard" [:pointer :pointer] :void)
(defcfn global-desc-create* "clj_proxy_global_desc_create" [:pointer :pointer] :pointer)
(defcfn global-desc-release "clj_proxy_global_desc_release" [:pointer] :void)
(defcfn global-worker-prepare* "clj_proxy_global_worker_prepare" [:pointer :pointer] :int)
(defcfn global-worker-publish* "clj_proxy_global_worker_publish" [:pointer] :void)
(defcfn global-worker-discard* "clj_proxy_global_worker_discard" [:pointer] :void)
(defcfn forward-url-check* "clj_proxy_forward_url_check" [:string] :int)
(defcfn forward-path-check* "clj_proxy_forward_path_check" [:string] :int)
(defcfn forward-host-check* "clj_proxy_forward_host_check" [:string] :int)
(defcfn host-header-check* "clj_proxy_host_header_check" [:string] :int)
(defcfn forward* "clj_h2o_proxy_forward" [:pointer :pointer] :int)

(def ^:private ffi-clj-proxy-timeouts-t
  [:struct [[:connect_timeout :long]
            [:first_byte_timeout :long]
            [:io_timeout :long]
            [:keepalive_timeout :long]
            [:max_buffer_size :long]]])

(def ^:private ffi-clj-proxy-route-t
  [:struct [[:timeouts ffi-clj-proxy-timeouts-t]
            [:target_urls :pointer]
            [:target_weights :pointer]
            [:header_cmds :pointer]
            [:header_names :pointer]
            [:header_values :pointer]
            [:host_header :pointer]
            [:host_header_len :long]
            [:target_count :uint32]
            [:header_count :uint32]
            [:balancer :uint32]
            [:tunnel :uint32]
            [:host_mode :uint8]]])

(def ^:private ffi-clj-proxy-forward-t
  [:struct [[:url :pointer]
            [:path :pointer]
            [:host :pointer]
            [:method :pointer]
            [:header_cmds :pointer]
            [:header_names :pointer]
            [:header_values :pointer]
            [:header_count :uint32]]])

(def ^:private url-status
  {0 :ok
   1 :invalid
   2 :scheme-unsupported
   3 :unix-path-invalid})

(def ^:private balancer-code
  {:round-robin 0
   :least-conn 1})

(def ^:private host-mode-code
  {:preserve 0
   :target 1
   :custom 2})

(def ^:private header-cmd-code
  "The H2O_HEADERS_CMD_* values."
  {:add 1
   :append 2
   :merge 3
   :set 4
   :unset 6})

(defn target-url-status
  "Returns `:ok` when H2O can use `url` as a reverse proxy target, else
  `:invalid`, `:scheme-unsupported` or `:unix-path-invalid`."
  [url]
  (url-status (target-url-check* url) :invalid))

(defn forward-url-status
  "Returns `:ok` when `ol.busker.proxy/forward` can send a request to `url`,
  a target URL that can also have a query, else `:invalid`,
  `:scheme-unsupported` or `:unix-path-invalid`."
  [url]
  (url-status (forward-url-check* url) :invalid))

(defn forward-path-status
  "Returns `:ok` when `ol.busker.proxy/forward` can send a request to the
  route at `path`, printable ASCII that starts with `/` and has no `#`, else
  `:invalid`."
  [path]
  (url-status (forward-path-check* path) :invalid))

(defn forward-host-status
  "Returns `:ok` when `ol.busker.proxy/forward` can send a request to a route
  at the authority `host`, a host with an optional port, else `:invalid`."
  [host]
  (url-status (forward-host-check* host) :invalid))

(defn host-header-status
  "Returns `:ok` when `:host-header` accepts `host` as a custom authority, else
  `:invalid`."
  [host]
  (url-status (host-header-check* host) :invalid))

(defn- create-client-ssl-ctx
  [{:keys [verify? ca-file] :as tls}]
  (let [ssl-ctx (with-open [arena (ffi/confined-arena)]
                  (client-ssl-ctx-create* (if verify? 1 0)
                                          (if ca-file (ffi/string->ptr arena ca-file) ffi/null)))]
    (when (ffi/null? ssl-ctx)
      (throw (ex-info "Could not create the upstream TLS context of the proxy"
                      {:tls tls})))
    ssl-ctx))

(defn call-with-client-ssl-ctxs
  "Calls `f` with a map of each trust policy of `tls-policies` to a new
  client `SSL_CTX`. Releases the references of Busker when `f` returns or
  throws, so only the socket pools that `f` gives them to keep them."
  [tls-policies f]
  (let [ssl-ctxs (volatile! {})]
    (try
      (doseq [tls tls-policies]
        (vswap! ssl-ctxs assoc tls (create-client-ssl-ctx tls)))
      (f @ssl-ctxs)
      (finally
        (run! client-ssl-ctx-release (vals @ssl-ctxs))))))

(defn- timeouts
  [{:keys [connect-timeout-ms first-byte-timeout-ms io-timeout-ms keepalive-timeout-ms max-buffer-size]}]
  {:connect_timeout connect-timeout-ms
   :first_byte_timeout first-byte-timeout-ms
   :io_timeout io-timeout-ms
   :keepalive_timeout keepalive-timeout-ms
   :max_buffer_size max-buffer-size})

(defn configure-global!
  "Applies the compiled proxy `defaults` to the global configuration at
  `config-ptr`, before any context exists. The global socket pool uses
  `ssl-ctx` for https origins."
  [config-ptr defaults ssl-ctx]
  (with-open [arena (ffi/confined-arena)]
    (let [ptr (ffi/alloc arena (ffi/sizeof ffi-clj-proxy-timeouts-t))]
      (ffi/write ptr ffi-clj-proxy-timeouts-t (timeouts (:timeouts defaults)))
      (configure-global* config-ptr ptr ssl-ctx))))

(defn- write-array
  [arena type values]
  (let [n (count values)]
    (if (zero? n)
      ffi/null
      (let [ptr (ffi/alloc arena (* n (ffi/sizeof type)))]
        (ffi/write ptr [:array type n] (vec values))
        ptr))))

(defn- write-strings
  "Writes `strings` as C strings and returns an array of their pointers, with
  NULL for nil."
  [arena strings]
  (write-array arena :pointer (map #(if % (ffi/string->ptr arena %) ffi/null) strings)))

(defn- write-route
  [arena {:keys [targets balancer host-header tunnel? headers] :as route}]
  (let [route-ptr (ffi/alloc arena (ffi/sizeof ffi-clj-proxy-route-t))
        custom-host? (string? host-header)
        host-mode (if custom-host?
                    (:custom host-mode-code)
                    (host-mode-code (or host-header :preserve)))
        host-ptr (if custom-host? (ffi/string->ptr arena host-header) ffi/null)
        host-len (if custom-host? (count ^String host-header) 0)]
    (ffi/write route-ptr ffi-clj-proxy-route-t
               {:timeouts (timeouts (:timeouts route))
                :target_urls (write-strings arena (map :url targets))
                :target_weights (write-array arena :uint32 (map :weight targets))
                :header_cmds (write-array arena :int (map (comp header-cmd-code first) headers))
                :header_names (write-strings arena (map second headers))
                :header_values (write-strings arena (map #(nth % 2) headers))
                :host_header host-ptr
                :host_header_len host-len
                :target_count (count targets)
                :header_count (count headers)
                :balancer (balancer-code balancer)
                :tunnel (if tunnel? 1 0)
                :host_mode host-mode})
    route-ptr))

(defn create-desc
  "Allocates an immutable C-heap proxy route descriptor for `route` and
  `ssl-ctx`. Release with [[release-desc!]]."
  [route ssl-ctx]
  (with-open [arena (ffi/confined-arena)]
    (let [route-ptr (write-route arena route)
          desc-ptr (desc-create* route-ptr (or ssl-ctx ffi/null))]
      (when (or (nil? desc-ptr) (ffi/null? desc-ptr))
        (throw (ex-info "Could not create a native proxy route descriptor"
                        {:route route})))
      desc-ptr)))

(defn release-desc!
  "Releases a native proxy route descriptor created by [[create-desc]]."
  [desc-ptr]
  (when (and desc-ptr (not (ffi/null? desc-ptr)))
    (desc-release desc-ptr)))

(defn register!
  "Attaches a dynamic reverse proxy handler for the compiled proxy `route` to
  the `h2o_pathconf_t` at `pathconf-ptr`. An https target uses `ssl-ctx`.
  Copies all descriptor data onto the C heap and returns the handler pointer."
  [pathconf-ptr route ssl-ctx]
  (with-open [arena (ffi/confined-arena)]
    (let [route-ptr (write-route arena route)
          handler-ptr (register* pathconf-ptr route-ptr (or ssl-ctx ffi/null))]
      (when (or (nil? handler-ptr) (ffi/null? handler-ptr))
        (throw (ex-info "Could not register a native proxy route"
                        {:route route})))
      handler-ptr)))

(def ^:private prepare-status
  {0 :ok
   -1 :error
   -2 :cap-full})

(defn worker-prepare!
  "Prepares a candidate proxy revision from `desc-ptr` on the worker context
  `ctx-ptr` for `handler-ptr`. Must run on that worker's event loop thread.
  Returns `:ok`, `:cap-full`, or `:error`."
  [ctx-ptr handler-ptr desc-ptr]
  (prepare-status (worker-prepare* ctx-ptr handler-ptr desc-ptr) :error))

(defn worker-publish!
  "Publishes the prepared proxy revision on `ctx-ptr` for `handler-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr handler-ptr]
  (worker-publish* ctx-ptr handler-ptr))

(defn worker-discard!
  "Discards the prepared proxy revision on `ctx-ptr` for `handler-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr handler-ptr]
  (worker-discard* ctx-ptr handler-ptr))

(defn create-global-desc
  "Allocates an immutable C-heap global proxy descriptor for compiled `defaults`
  and `ssl-ctx`. Release with [[release-global-desc!]]."
  [defaults ssl-ctx]
  (with-open [arena (ffi/confined-arena)]
    (let [timeouts-ptr (ffi/alloc arena (ffi/sizeof ffi-clj-proxy-timeouts-t))
          _ (ffi/write timeouts-ptr ffi-clj-proxy-timeouts-t (timeouts (:timeouts defaults)))
          desc-ptr (global-desc-create* timeouts-ptr (or ssl-ctx ffi/null))]
      (when (or (nil? desc-ptr) (ffi/null? desc-ptr))
        (throw (ex-info "Could not create a native global proxy descriptor"
                        {:defaults defaults})))
      desc-ptr)))

(defn release-global-desc!
  "Releases a native global proxy descriptor created by [[create-global-desc]]."
  [desc-ptr]
  (when (and desc-ptr (not (ffi/null? desc-ptr)))
    (global-desc-release desc-ptr)))

(defn global-worker-prepare!
  "Prepares a candidate worker-local global proxy revision from `desc-ptr` on
  `ctx-ptr`. Must run on that worker's event loop thread. Returns `:ok`,
  `:cap-full`, or `:error`."
  [ctx-ptr desc-ptr]
  (prepare-status (global-worker-prepare* ctx-ptr desc-ptr) :error))

(defn global-worker-publish!
  "Publishes the prepared worker-local global proxy revision on `ctx-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr]
  (global-worker-publish* ctx-ptr))

(defn global-worker-discard!
  "Discards the prepared worker-local global proxy revision on `ctx-ptr`.
  Must run on that worker's event loop thread."
  [ctx-ptr]
  (global-worker-discard* ctx-ptr))

(def ^:private forward-status
  {0 :ok
   1 :gone
   2 :rejected
   3 :not-local
   4 :loop})

(defn forward!
  "Hands the request at `req-ctx-ptr` to H2O for the compiled `forward` of
  [[ol.busker.proxy-config/compile-forward]]: to `lib/core/proxy.c` for a
  `:url`, or to a route of the accepting entrypoint for a `:path`. Call it on
  the worker thread of the request. Returns `:ok`, `:gone` when request
  cleanup already ran, `:rejected` or `:not-local` when the shim answered 500
  instead, or `:loop` when it answered 502 because H2O processed the request
  too many times."
  [req-ctx-ptr {:keys [url path host method headers]}]
  (with-open [arena (ffi/confined-arena)]
    (let [forward-ptr (ffi/alloc arena (ffi/sizeof ffi-clj-proxy-forward-t))
          c-string #(if % (ffi/string->ptr arena %) ffi/null)]
      (ffi/write forward-ptr ffi-clj-proxy-forward-t
                 {:url (c-string url)
                  :path (c-string path)
                  :host (c-string host)
                  :method (c-string method)
                  :header_cmds (write-array arena :int (map (comp header-cmd-code first) headers))
                  :header_names (write-strings arena (map second headers))
                  :header_values (write-strings arena (map #(nth % 2) headers))
                  :header_count (count headers)})
      (forward-status (forward* req-ctx-ptr forward-ptr) :rejected))))
