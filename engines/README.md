# Engines

A replica of the experiments is one engine that serves the completions API. The gateway dispatches
to it through a shim, which applies the output length of each request.

## The shim

The experiments replay requests whose prompt and output lengths come from a trace. A gateway must
not know how long a response will be, so a request shows a public `max_tokens` and carries the
output length that the trace records in the header `x-output-tokens`. `shim.py` sits between the
gateway and one engine: it sets `max_tokens`, `min_tokens` and `ignore_eos` from that header, so
that the engine generates exactly that many tokens, and removes the header. Everything else passes
through in both directions.

```
python3 -m vllm.entrypoints.openai.api_server --model MODEL --port 8101 --max-num-seqs 256 &
python3 engines/shim.py --listen 8001 --engine http://127.0.0.1:8101 &
```

The gateway then has the replica at `127.0.0.1:8001`. Every gateway of the comparison dispatches to
the shims, so all of them see the same requests and the same engines.

## Emulated engines

`emulator.py` answers the same API without a model or a GPU. Each replica runs up to `--slots`
requests at a time and keeps the others waiting in arrival order, as an engine does with its own
limit on running sequences. A request occupies its slot for the time that a profile gives: the time
to the first token, which grows with the prompt length, plus the time of every further output
token, both depending on how many requests the replica is running, so that a replica slows down
under load. It applies `x-output-tokens` itself, so it needs no shim.

```
python3 engines/emulator.py --port 8001 --replicas 16 --slots 32 --profile engines/profiles/example.json
```

One process serves several replicas on consecutive ports, which is how `experiments/table4.sh`
reaches 1,024 of them. `--chunk-tokens N` sends the tokens of a streaming response in parts of N
after the first token, which keeps the number of parts small when many replicas run on one machine;
the first token, the end of the response and the slot time are the same.

## A timing profile

`profile_engine.py` measures a profile from a real engine, so that emulated replicas take the slot
times that that engine takes:

```
python3 engines/profile_engine.py --engine http://127.0.0.1:8101 --model MODEL \
    --out engines/profiles/my-engine.json
```

It sends requests at several levels of concurrency and fits the time to the first token and the time
per output token at each level. `engines/profiles/example.json` is a profile in the same form.
