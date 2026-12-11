# The prototype

A gateway in one Python process: the same design as the overload control in the gateway of AIBrix,
with nothing else to install. It is the shortest way to try a policy, and the first sections of the
paper run their experiments on a standalone gateway of this kind.

```
python3 prototype/gateway.py --listen 10080 --replicas 127.0.0.1:8001,127.0.0.1:8002 \
    --slots 32 --rate-per-replica 3.0 --overload '{"policy": "holdfast"}'
```

It takes the same arguments and the same overload settings as `deploy/aibrix/start.sh`, writes the
same two logs, and answers the same API, so `experiments/` and `analysis/` work with either:

```
GATEWAY=prototype experiments/figure7.sh
```

| File | What it is |
|---|---|
| `overload.py` | the engine: the groups of similar requests, how long they occupy their slots, the predicted dispatch times, both arrival checks, the wait-bound controller, the gateway queue, the rate limit, the retry hints |
| `gateway.py` | the server around it: it takes a request, holds it or rejects it, dispatches it to a replica, and streams the response back |
| `test_reference.py` | the engine against the reference cases |

`overload.py` is a state machine with no clock and no input or output: every method takes the
current time, and the server calls them in order. The names and the defaults of the settings are
those of `aibrix/pkg/plugins/gateway/overload`, and
`aibrix/pkg/plugins/gateway/overload/settings.go` documents every field.

## Running it against the Go implementation

```
python3 prototype/test_reference.py
```

The two implementations were written separately from the same design, and this runs the Python one
over the reference cases in `aibrix/pkg/plugins/gateway/overload/testdata`, which the Go tests also
run. They cover the estimate of how long requests occupy their slots, the predicted dispatch times,
both arrival checks, the controller step by step, and thirteen whole pools of one to three thousand
arrivals each, down to which replica took every request, when it was dispatched, and when the
controller changed the wait bound.

## What it needs

Python 3.9 or newer and `aiohttp` (`pip install -r requirements.txt`). `uvloop`, if it is
installed, is used and makes it faster.
