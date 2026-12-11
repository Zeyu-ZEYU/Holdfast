# Queue-length cap on NVIDIA Dynamo

`router-policy.yaml` configures the router of [Dynamo](https://github.com/ai-dynamo/dynamo) for the
policy **Queue-length cap**: it holds an arriving request while fewer requests are held than the cap
allows, rejects it at once otherwise, and dispatches held requests in deadline order, falling back
to arrival order for clients that state no timeout. The settings that do this are `queue_policy`,
`slo_ttft_ms` and `request_queue_limit_per_worker`; the comments in the file say what each one means
and how to set the cap for your pool.

The experiments of the paper ran Dynamo at commit `a59679f`, and the file was written against that
commit.

## Running it

Start Dynamo's frontend as its own documentation describes, with

```
python3 -m dynamo.frontend --router-mode kv --router-policy-config deploy/dynamo/router-policy.yaml
```

and point it at the same replicas that the other gateways of the comparison use, that is at the
shims of `engines/shim.py`, one per replica. Set `DYN_HTTP_OVERLOAD_STATUS_CODE=429` so that a
rejected request is answered the way the other gateways answer it.

The clients name the class of their timeout when they state one:

```
python3 loadgen/client.py --arrivals results/arrivals/stated-1min.csv \
    --target http://DYNAMO-FRONTEND/v1/completions --tokenize http://REPLICA/tokenize \
    --model MODEL --out results/figure10/stated-1min/queue-length-cap \
    --timeout-class-header x-dynamo-meta-policy-class
```

`experiments/` can drive the run instead: set `GATEWAY_URL` to the frontend's address and run a
script with `--policies queue-length-cap`.

The gateway of `deploy/aibrix` provides a policy of the same name, `queue-length-cap`, so every
policy of the comparison can run on one gateway as well. It holds requests in arrival order and
rejects a held request once it has waited as long as its wait bound, where this configuration orders
them by deadline and relies on the cap alone. For the same order on that gateway, run the policy
`deadline-order` with `maxHeldRequests` set to the cap.
