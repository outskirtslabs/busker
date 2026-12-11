(ns ol.busker.proxy
  "Forwards a request from a Ring handler to another HTTP server or to
  another route.

  A handler that returns [[forward]] hands the request to libh2o. The handler
  thread ends at once. For a `:url`, libh2o's reverse proxy streams the
  request body and the response between the client and the upstream without
  copying them into the JVM. For a `:path`, libh2o processes the request
  again with a route of the same entrypoint, such as a `:proxy` route.

  ```clojure
  (require '[ol.busker.proxy :as proxy])

  (defn bff-handler [req]
    (if-let [user (authenticate req)]
      (proxy/forward {:url (str \"http://127.0.0.1:9000/v2\" (:uri req))
                      :headers {:set {\"x-user-id\" (str (:id user))}
                                :unset [\"authorization\"]}})
      {:status 401 :body \"Unauthorized\"}))

  (defn front-handler [req]
    (if-let [user (authenticate req)]
      (proxy/forward {:path (str \"/internal\" (:uri req))
                      :headers {:set {\"x-user-id\" (str (:id user))}}})
      {:status 401 :body \"Unauthorized\"}))
  ```"
  (:require
   [ol.busker.proxy-config :as proxy-config]))

(set! *warn-on-reflection* true)

(defn forward
  "Returns a response value that forwards the request to the URL of `opts`,
  or to the route at the path of `opts`. Return it from a Ring handler in
  place of a response map.

  Options:

  - `:url` - absolute `http` or `https` URL of the upstream request, with
    path and query. Path, query and non-Unix authority must be printable
    ASCII without a fragment. `http://[unix:/path/to.sock]/items` connects to
    a Unix socket.
  - `:path` - path and query of the request to a route of the entrypoint that
    accepted the request, such as `\"/internal/v2/items?a=1\"`. It must start
    with `/` and be printable ASCII without a fragment.
  - `:host` - with `:path` only, the authority that selects the route, a
    host with an optional port such as `\"api.example.com:8080\"`. Defaults
    to the authority of the request. A route whose `:match :host` has no
    port, `\"*\"` included, matches only an authority without a port or with
    the default port of the scheme. So a request that came in on another
    port, such as `localhost:8080`, needs a `:host` such as `\"localhost\"`
    to reach such a route.
  - `:method` - method of the forwarded request, a keyword such as `:post` or
    a string such as `\"PROPFIND\"`. Defaults to the method of the request.
    Cannot switch between `HEAD` and a non-`HEAD` method.
  - `:headers` - edits of the request headers. `:unset` is a vector of header
    names to remove. `:set` maps header names to values that replace any
    value. `:append` maps header names to values that go after any value,
    separated by a comma.

  Give exactly one of `:url` and `:path`. The edits cannot change `host`,
  `connection`, `content-length`, `transfer-encoding`, `date` or `server`,
  and a `:path` forward also cannot change `expect`.
  Header values must be strings without control characters other than tab.

  With `:url`, the upstream request carries the client's request headers,
  `x-forwarded-for`, `x-forwarded-proto`, `x-forwarded-host`, `via`, the
  `:headers` edits, and the authority of `:url` as its `host`. An `Expect: 100-continue` goes to
  the upstream, and its `100 Continue` goes to the client. libh2o rewrites a
  `location` response header with the `http` origin of the upstream to the
  scheme and authority of the client request. The route's `:headers` and
  `:on-log` apply to the forwarded response. Upstream connections use the
  timeouts and TLS trust of the top-level `:proxy` map and HTTP/1.1. An
  upstream that cannot be reached or does not answer in time gets `502`.

  With `:path`, libh2o selects the route of the path and the authority among
  the routes of the entrypoint that accepted the request, and that route
  answers. Set `:internal? true` on a route to accept only these internal
  forwards and answer direct external requests with `404`. Its request has the
  edited headers, the new method, path and authority, and the scheme of the
  client request. The `:headers` and `:on-log` of that route apply, and its
  `:on-log` event has the route id of that route and the client URI as
  `:original-uri`. `:ol.busker/entrypoint` of its Ring request is the
  entrypoint that accepted the request. The forward does not go to a route of
  another entrypoint, does not go to a host that no route binds, and never
  makes a network connection to find the route. A route of `\"*\"` that has a different path table on another
  entrypoint can be out of reach, because libh2o takes the first host of the
  server that matches. When no route of the entrypoint matches, Busker logs
  an error and answers `500`. A request that libh2o processed again more
  times than its limit, 5 by default, as in a cycle of forwards, gets `502`.

  The returned value is opaque and not a map, so Ring response middleware
  cannot alter it. Use route `:headers` for static response headers.

  When the handler read `:body`, crossed `HEAD` framing, or used its response
  emitter before it returned the forward, Busker logs an error and answers
  `500`, or ends a response whose head it already sent with an error.

  Throws `ex-info` with the validation `:errors` when `opts` is invalid."
  [opts]
  (proxy-config/compile-forward opts))
