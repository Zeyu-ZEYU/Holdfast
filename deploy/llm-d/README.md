# Hold all (60 s) on llm-d

`epp-config.yaml` configures the endpoint picker of [llm-d](https://github.com/llm-d/llm-d-router)
for the policy **Hold all (60 s)**: it holds every request that the pool cannot take, dispatches
held requests in first-in-first-out order, and rejects a request once it has waited 60 s. The three
settings that do this are the feature gate `flowControl`, `flowControl.defaultRequestTTL`, and
`flowControl.maxRequests`; the comments in the file say what each one means.

The experiments of the paper ran llm-d at commit `8aee2f85`, and the file was written against that
commit.

## Running it

llm-d's endpoint picker runs beside an Envoy proxy and takes its pool from an `InferencePool`, so it
is deployed as llm-d's own documentation describes. Give the endpoint picker this file with
`--config-file`, and point its pool at the same replicas that the other gateways of the comparison
use, that is at the shims of `engines/shim.py`, one per replica.

The clients then send to llm-d's proxy:

```
python3 loadgen/client.py --arrivals results/arrivals/long-15min-1.5x.csv \
    --target http://LLM-D-PROXY/v1/completions --tokenize http://REPLICA/tokenize \
    --model MODEL --out results/figure7/long/15min-1.5x/hold-all
```

`experiments/` can drive the run instead: set `GATEWAY_URL` to llm-d's address and run a script with
`--policies hold-all`, for example

```
GATEWAY_URL=http://LLM-D-PROXY/v1/completions experiments/figure7.sh --policies hold-all
```

The gateway of `deploy/aibrix` also provides this policy, as `hold-all`, so every policy of the
comparison can run on one gateway as well.
