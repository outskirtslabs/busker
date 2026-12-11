# Programmable proxy

This example puts Busker in front of two backends, `blue` and `green`, and
shows each way to send a request to an upstream:

- `/api/...` is a static `:proxy` route. libh2o balances it over both
  backends without a Ring handler, calling `:on-log` asynchronously after
  each request ends. It adds an `x-proxy` request header and an
  `x-route` response header. The route path goes away: `/api/hello` reaches
  the backend as `/hello`.
- `/private/...` is a handler that checks a token and returns
  `ol.busker.proxy/forward` with the URL of `blue`. libh2o streams the request
  and the response.
- `/internal/...` is a handler that checks a token and forwards the request
  to the `:pool` route of host `pool.internal`, an `:internal? true` `:proxy`
  route with both backends. Direct external requests with
  `Host: pool.internal` receive `404`.
- `/edge/...` is a handler that calls the backends with
  `ol.busker.client/request`: it changes a response head, streams an upload,
  tries the next backend after a failure, and calls both backends at once.
- `/metrics` shows `ol.busker/route-metrics`.

Each route with `:on-log` prints a line for each request.

The backends are Busker servers in the same process. They listen on Unix
sockets in a temporary directory, so the example needs only one free port.

Run it from this directory.

```bash
clojure -M:run
```

Send requests to each route.

```bash
curl -i http://127.0.0.1:8082/api/hello
curl -i http://127.0.0.1:8082/private/items
curl -i -H 'authorization: Bearer demo' http://127.0.0.1:8082/private/items
curl -i -H 'authorization: Bearer demo' http://127.0.0.1:8082/internal/items
curl -i http://127.0.0.1:8082/edge/rewrite
curl -i --data-binary @main.clj http://127.0.0.1:8082/edge/upload
curl -i http://127.0.0.1:8082/edge/failover
curl -i http://127.0.0.1:8082/edge/fan-out
curl http://127.0.0.1:8082/metrics
```

A `:proxy` route keeps idle backend connections open, and its balancer
picks a backend only for a new connection. Repeated requests over one idle
connection go to the same backend.

See the proxy guides in the Busker documentation ("Reverse proxy an upstream",
"Build a load balancer", "Authenticate and forward requests", and "Call
upstream servers") for each pattern.
