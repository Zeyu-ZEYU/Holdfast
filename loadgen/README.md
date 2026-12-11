# The clients

`client.py` sends the requests of an arrival list and behaves as a client of an LLM service does: it
waits a given time for the first token of a streaming request or for the response of a non-streaming
one, retries a rejected attempt a few times with the backoff of the OpenAI client library, and
closes its connection when it gives up. A request is served if its client received what it waited
for before its timeout; otherwise it fails, either when the timeout expires or earlier, when an
attempt is rejected and no retry is left. The file's header describes every option and the headers
that a request carries.

`make_arrivals.py` writes an arrival list: when each request arrives, its prompt and output lengths,
whether it streams, how long its client waits, and whether it states that time to the gateway.
Requests arrive as a Poisson process whose rate is a multiple of the capacity of the pool, and the
multiple changes from phase to phase, which is how the experiments set the length and the load of an
overload.

`recorded.py` writes arrival lists from a trace instead: it thins the recorded arrivals to the load
of the pool, finds the series of minutes in which more requests arrive than the rate limit allows,
and writes one list per such series, with ten minutes before and after.

## The lengths

Each request copies its prompt length, output length and type from one row of a length list, so
that the three stay together as they were recorded. The lists in `lengths/` are samples of two
public traces, with the columns `prompt_tokens`, `output_tokens` and `stream`:

| File | Rows | From |
|---|---|---|
| `bailian.csv.gz` | 172,655, all streaming | the Qwen Bailian usage traces, [alibaba-edu/qwen-bailian-usagetraces-anon](https://huggingface.co/datasets/alibaba-edu/qwen-bailian-usagetraces-anon), Apache License 2.0 |
| `chutes-qwen3-32b.csv.gz` | 300,000, a seventh of them streaming | the requests to Qwen3-32B in the Chutes trace of [A Year in LLM Serving](https://arxiv.org/abs/2608.13573), CC BY 4.0 |
| `chutes-gpt-oss-120b.csv.gz` | 300,000, three quarters of them streaming | the requests to gpt-oss-120b in the same trace |

The paper's streaming workload draws from the first and its mixed workload from the second, in which
long non-streaming requests account for most of the slot time. Any list with those three columns
works.

## An example

```
python3 loadgen/make_arrivals.py --out run.csv --lengths loadgen/lengths/bailian.csv.gz \
    --capacity 48 --shape overload --factor 1.5 --length 900

python3 loadgen/client.py --arrivals run.csv --target http://127.0.0.1:10080/v1/completions \
    --tokenize http://127.0.0.1:8001/tokenize --model MODEL --out results/my-run
```

The clients build each prompt from words that are one token for the model, which they find with the
engine's `/tokenize` endpoint, so that a prompt has exactly the number of tokens that the list says.

## What a run leaves behind

```
results/my-run/requests.jsonl   one line per request: whether it was served, its time to first
                                token or to the complete response, or how long its client waited
                                before it learned that the request had failed
results/my-run/attempts.jsonl   one line per attempt: when it was sent, the status, the reason that
                                a gateway gave for a rejection, and the retry hint if it carried one
results/my-run/summary.json     the arrival list, the target, and the totals
```

`analysis/` turns these into the measures of a run.
