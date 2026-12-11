# Holdfast

An LLM gateway dispatches a request to a replica, or rejects it when the pool is at its limits. In
an overload, it can also **hold** the request: keep it in the gateway queue and dispatch it as soon
as both limits allow, while its client is still waiting. Holdfast decides which requests to hold and
for how long.

It adds two mechanisms to a gateway queue.

* **The arrival check** runs as soon as a request arrives. It predicts when every held request will
  be dispatched, from the free slots, from how long the running requests have already occupied
  their slots, and from the rate limit. It holds the arriving request only if its predicted wait
  fits the wait bound and leaves time for the replica to respond before the client's timeout. When
  clients state their timeouts, a request whose client gives up sooner waits ahead of others, as
  long as every request behind it is still predicted to be dispatched in time.
* **The wait-bound controller** sets the wait bound that the arrival check applies. The wait bound
  is high when an overload begins. The controller lowers it once the overload has caused a set
  amount of waiting, and raises it again once the overload has ended and little waiting is left in
  the gateway queue.

Holdfast is implemented in the gateway of [AIBrix](https://github.com/vllm-project/aibrix), which
this repository carries under `aibrix/`. It needs no change to the inference engines, and the
gateway enforces the two limits of a pool through the same two counters as before, when a request is
dispatched.

## What is here

```
aibrix/           AIBrix 0.8.0 with Holdfast in its gateway
    pkg/plugins/gateway/overload/    the arrival checks, the controller, the gateway queue
    pkg/plugins/gateway/gateway_overload.go    where the gateway hands a request to them
deploy/           the gateway as three processes without Kubernetes, and the settings that
                  configure llm-d and Dynamo for two of the compared policies
engines/          emulated engines, a shim that applies the output length of a request, and a
                  script that measures the timing profile of a real engine
loadgen/          the clients, the arrival lists, and request lengths from two public traces
prototype/        the same overload control as one Python process, with the server around it
experiments/      one script per experiment, and the settings of the pool they run against
analysis/         the measures of a run, the figures, the capacity of a pool, the overhead
```

## Running it

The gateway builds into one binary and runs beside Redis and Envoy. Nothing needs Kubernetes, and a
first run needs no GPU: `engines/emulator.py` answers the same API as an engine.

```bash
# 0. what the Python parts need: Python 3.9 or newer, and
pip install -r requirements.txt

# 1. the gateway
deploy/aibrix/build.sh

# 2. a pool of four emulated replicas, 32 requests each at a time
python3 engines/emulator.py --port 8001 --replicas 4 --slots 32 &

# 3. the pool that the experiments use: edit experiments/pool.env, whose first settings are
#    MODEL, REPLICAS and SLOTS. The four replicas above are the ones it already names.

# 4. the capacity of the pool and its measurement file; write the capacity it prints into pool.env
experiments/calibrate.sh --offer 80

# 5. a short overload through every policy
experiments/check.sh
```

`prototype/` is the same overload control in one Python process, which needs no Go, no Envoy and no
Redis: `GATEWAY=prototype` runs an experiment against it instead.

`experiments/README.md` describes the experiments, how to point them at engines on GPUs, and how to
read what they write. Each one runs every policy on the same arrival lists and prints the measures
of its runs:

```bash
experiments/figure7.sh      # overloads of set length and load
experiments/figure9.sh      # the overloads that a trace records
experiments/table2.sh       # every part of Holdfast, changed one at a time
```

## Configuring a pool

A model is configured in AIBrix through the annotation `model.aibrix.ai/config`. Holdfast adds one
field beside the two limits of the pool:

```json
{"defaultProfile": "default", "profiles": {"default": {
  "routingStrategy": "least-request",
  "requestsInflight": 32,
  "requestsPerSecondPerReplica": 3.0,
  "overload": {"policy": "holdfast", "measurementFile": "/etc/holdfast/measurement.json"}
}}}
```

`requestsInflight` is the concurrency limit, the requests that run on one replica at a time, and
`requestsPerSecondPerReplica` the rate limit. Without the `overload` field, the gateway behaves as
before: a request is rejected as soon as either limit is reached.

Every setting of `overload` has a default. The ones an operator is most likely to set:

| Setting | Default | What it is |
|---|---|---|
| `policy` | required | `holdfast`, or one of the policies that the experiments compare it with: `arrival-check`, `controlled-delay`, `hold-all`, `queue-length-cap`, `deadline-order`, `reject-with-hint` |
| `highWaitBoundSeconds` | 30 | the wait bound when an overload begins |
| `lowWaitBoundSeconds` | 2 | the wait bound that the controller lowers it to |
| `waitingAllowanceSeconds` | 60 | the waiting that an overload may cause before the controller starts to lower the wait bound |
| `streamTimeoutSeconds`, `nonStreamTimeoutSeconds` | 60, 120 | the client timeout that the gateway assumes when a client states none |
| `timeoutHeader` | none | the request header in which a client states the time left before its timeout |
| `attemptHeader` | `x-stainless-retry-count` | the header that carries the retry counter of an attempt |
| `capacity` | the rate limit | the requests per second that the pool completes when every slot is occupied |
| `slotTimeWindowSeconds` | 90 | the seconds over which the pool learns how long requests occupy their slots; 180 for a workload whose requests often run longer than a minute |
| `measurementFile` | none | what was measured in advance of the pool: the work and the slot times of each group of similar requests (`experiments/calibrate.sh` writes it) |
| `requestLog`, `stateLog` | none | files in which the gateway records every attempt and the state of the pool |

`aibrix/pkg/plugins/gateway/overload/settings.go` lists them all, including the switches with which
`experiments/table2.sh` and `experiments/table3.sh` change one part of Holdfast at a time.

## Building and testing the gateway alone

```bash
cd aibrix
export GOTOOLCHAIN=go1.22.6                    # the toolchain that go.mod names
go build ./cmd/plugins/                        # the gateway
go test ./pkg/plugins/gateway/overload/        # the overload control
go test ./pkg/plugins/gateway/                 # the gateway around it
```

The tests of the overload control compare it with reference cases in
`pkg/plugins/gateway/overload/testdata/`: the estimate of how long requests occupy their slots, the
predicted dispatch times, both arrival checks, the controller step by step, and thirteen whole
pools, each of one to three thousand arrivals, down to which replica took each request and when.
`prototype/test_reference.py` runs the same cases against the implementation in `prototype/`.

## License

Apache License 2.0; see `LICENSE` and `NOTICE`. `aibrix/` is AIBrix 0.8.0 with the changes
described above, under the same license. The request lengths in `loadgen/lengths/` are derived from
two public traces, named with their licenses in `loadgen/README.md`.
