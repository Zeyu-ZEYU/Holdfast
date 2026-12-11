# The gateway

The AIBrix gateway is a Go binary that Envoy consults for every request: Envoy sends it the request
and each part of the response, and it answers with the replica to use, or with a rejection. These
scripts run it on one host, without Kubernetes.

```
deploy/aibrix/build.sh          # one static binary, deploy/aibrix/bin/gateway-plugins

deploy/aibrix/start.sh --model MODEL --replicas 127.0.0.1:8001,127.0.0.1:8002 \
    --slots 32 --rate-per-replica 3.0 --overload '{"policy": "holdfast"}'

deploy/aibrix/stop.sh
```

`start.sh` starts three processes and waits for each: Redis, which holds the counters of the two
limits; the gateway, in its standalone mode, with the pool written into an endpoints file; and
Envoy, from `envoy.yaml.template`. Requests then go to `http://127.0.0.1:10080/v1/completions`.
Everything it generates, the process ids and the logs are under `--run`, by default `run/aibrix`.

| Argument | What it is |
|---|---|
| `--model` | the model name, as the engines serve it |
| `--replicas` | the replicas as `host:port`, separated by commas |
| `--slots` | the concurrency limit: requests that run on one replica at a time |
| `--rate-per-replica` | the rate limit per replica, in requests per second; the gateway multiplies it by the number of replicas. Leave it out for a pool without a rate limit |
| `--overload` | the overload setting of the pool, as JSON, or `--overload-file FILE`. Without it, the gateway rejects a request as soon as either limit is reached |
| `--run` | where the generated files, the process ids and the logs go |

It needs `envoy`, `redis-server` and the built gateway on the host. `ENVOY`, `REDIS_SERVER` and
`GATEWAY_PLUGIN` say where they are, and `ENVOY_PORT`, `ADMIN_PORT`, `GRPC_PORT`, `HTTP_PORT` and
`REDIS_PORT` move the ports.

## Two settings of Envoy that matter when requests are held

`envoy.yaml.template` sets both, and the file says why:

* `message_timeout` of the external processor must exceed the high wait bound. While a request is
  held, the gateway withholds its answer to the request body, and this is how long Envoy waits for
  that answer.
* `max_requests` of the two clusters must cover the requests that are held or running at once.

## The policies

`--overload` takes the settings of one pool. `experiments/settings.py` prints them for each policy
of the comparison, and `aibrix/pkg/plugins/gateway/overload/settings.go` documents every field:

```
python3 experiments/settings.py holdfast --rate 48 --measurement run/measurement.json
python3 experiments/settings.py queue-length-cap --rate 48
```
