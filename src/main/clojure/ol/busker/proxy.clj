(ns ol.busker.proxy
  "Forwards a request from a Ring handler to another HTTP server.

  A handler that returns [[forward]] hands the request to libh2o's reverse
  proxy. The handler thread ends at once, and libh2o streams the request body
  and the response between the client and the upstream without copying them
  into the JVM.

  ```clojure
  (require '[ol.busker.proxy :as proxy])

  (defn bff-handler [req]
    (if-let [user (authenticate req)]
      (proxy/forward {:url (str \"http://127.0.0.1:9000/v2\" (:uri req))
                      :headers {:set {\"x-user-id\" (str (:id user))}
                                :unset [\"authorization\"]}})
      {:status 401 :body \"Unauthorized\"}))
  ```"
  (:require
   [ol.busker.proxy-config :as proxy-config]))

(set! *warn-on-reflection* true)

(defn forward
  "Returns a response value that forwards the request to the URL of `opts`.
  Return it from a Ring handler in place of a response map.

  Options:

  - `:url` (required) - absolute `http` or `https` URL of the upstream request,
    with path and query. Path, query and non-Unix authority must be printable
    ASCII without a fragment. `http://[unix:/path/to.sock]/items` connects to
    a Unix socket.
  - `:method` - method of the upstream request, a keyword such as `:post` or a
    string such as `\"PROPFIND\"`. Defaults to the method of the request. Cannot
    switch between `HEAD` and a non-`HEAD` method.
  - `:headers` - edits of the upstream request headers. `:unset` is a vector
    of header names to remove. `:set` maps header names to values that
    replace any value. `:append` maps header names to values that go after
    any value, separated by a comma.

  The upstream request carries the client's request headers with these edits,
  `x-forwarded-for`, `x-forwarded-proto` and `via`, and the authority of
  `:url` as its `host`. The edits cannot change `host`, `connection`,
  `content-length`, `transfer-encoding`, `date` or `server`. Header values
  must be strings without control characters other than tab.

  An `Expect: 100-continue` goes to the upstream, and its `100 Continue` goes
  to the client. libh2o rewrites a `location` response header with the
  `http` origin of the upstream to the scheme and authority of the client
  request. The route's `:headers` and `:on-log` apply to the forwarded
  response. The returned value is opaque and not a map, so Ring response
  middleware cannot alter it. Use route `:headers` for static response headers.

  When the handler read `:body`, crossed `HEAD` framing, or used its response
  emitter before it returned the forward, Busker logs an error and answers
  `500`, or ends a response whose head it already sent with an error. Upstream
  connections use the timeouts and TLS trust of the top-level `:proxy` map and
  HTTP/1.1. An upstream that cannot be reached or does not answer in time gets
  `502`.

  Throws `ex-info` with the validation `:errors` when `opts` is invalid."
  [opts]
  (proxy-config/compile-forward opts))
