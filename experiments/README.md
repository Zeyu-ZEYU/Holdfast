# The experiments

Each script here runs one experiment: it writes the arrival lists it needs, runs every policy on
them, and prints the measures of the runs. The runs themselves are directories under `results/`,
one per policy and scenario, which `analysis/` turns into tables and figures.

## Before the first run

**1. A pool.** The replicas can be engines on GPUs or the emulated engines of `engines/`:

```
# vLLM on one GPU per replica, with a shim in front of each that applies the output length
python3 -m vllm.entrypoints.openai.api_server --model MODEL --port 8101 --max-num-seqs 256 &
python3 engines/shim.py --listen 8001 --engine http://127.0.0.1:8101 &

# or emulated replicas, which need no GPU
python3 engines/emulator.py --port 8001 --replicas 4 --slots 32 &
```

A replica of the experiments is one engine, and the gateway reaches it through the shim, which sets
the output length of each request from the header that the clients send. Every gateway of the
comparison dispatches to the shims, so all of them see the same requests and the same engines.
`engines/README.md` describes both.

**2. The gateway.** Build it once:

```
deploy/aibrix/build.sh
```

It needs Go, Redis and Envoy on the host; `deploy/aibrix/start.sh` starts the three processes and
the experiment scripts call it for every run.

**3. `pool.env`.** Write the pool into `experiments/pool.env`: the model, the replicas, the
concurrency limit, and the file of request lengths. A workload whose requests often occupy a slot
for longer than a minute is given a longer window over which the pool learns slot times:
`SLOT_TIME_WINDOW=180`. A value that is already in the environment keeps its value, so one file can
serve several pools.

**4. The capacity.** The capacity of the pool is the number of requests that it completes per second
when every slot is occupied. It sets the rate limit of the experiments and the measurement file that
the arrival check and the controller start from:

```
experiments/calibrate.sh --offer 80
```

`--offer` is the number of requests per second to send, which should be above the capacity. The
script prints the capacity it measured; write it into `pool.env` as `CAPACITY`. It writes the
measurement file at the same time.

**5. A first run.** `experiments/check.sh` sends a short overload through every policy. It is not one
of the experiments below; it is there to show that the pool, the gateway and the clients work
together.

## The experiments

| Script | What it runs |
|---|---|
| `figure7.sh` | Overloads of set length and load: short ones (1 and 2 minutes, at 1.2 and 1.5 times the capacity), a second overload that begins 60 s after a longer one has ended, and long ones (15 minutes at 1.2 and 1.5 times, 30 minutes at 3 times). It prints the share of requests served in each, and the mean time to first token by minute of the 15-minute overload. |
| `figure8.sh` | A short overload and a long one for the pool as configured. Run it once per combination of model and workload, each with its own `pool.env`, and give each one a `--name`. |
| `figure9.sh` | The overloads that a trace records. `loadgen/recorded.py` writes the arrival lists from a trace first; see below. |
| `figure10.sh` | Clients with different timeouts: half of them wait 15 s for the first token and half the default 60 s, once with every client stating its timeout to the gateway and once with none stating it. It also prints what the urgent clients alone received. |
| `table2.sh` | The ablation: each row changes Holdfast in one way and runs it beside unchanged Holdfast on the same arrival list. |
| `table3.sh` | The sensitivity: three settings of the controller, each with one value below its default and one above, on two experiments. |
| `table4.sh` | Holdfast in pools of 4, 16, 64 and 256 emulated replicas, and the time that one arrival check takes in each. `--sizes "4 16 64 256 1024"` adds the largest pool, whose load several client processes send together (`PROCESSES`). |
| `slight-overload.sh` | A load that rises in steps to 1.05 times the capacity, stays there for a minute and falls again. |
| `motivation.sh` | The three answers a gateway can give to a request it cannot dispatch, overloads of one to fifteen minutes through a high wait bound and a low one, and a short overload through the arrival check and through deadline order. |

Every script takes `--results DIR` to write somewhere else and `--seed N` to draw other arrivals.
The experiments that compare policies also take `--policies "reject holdfast"` to run a subset;
`table2.sh`, `table3.sh` and `table4.sh` run Holdfast alone, and each part of `motivation.sh` runs
the policies that part is about. A run that is already in its directory is kept, so a script that
was interrupted carries on where it stopped.

## The overloads of a trace

`loadgen/recorded.py` turns a trace into arrival lists: it thins the recorded arrivals to the load
of our pool, finds the series of minutes in which more requests arrive than the rate limit allows,
and writes one list per such series of at least 15 minutes, with 10 minutes before and after.

```
python3 loadgen/recorded.py --trace trace.csv.gz --rate-limit 48 --out results/arrivals/recorded
experiments/figure9.sh --arrivals results/arrivals/recorded
```

The trace is a CSV with the columns `t`, `prompt_tokens`, `output_tokens` and `stream`, one row per
recorded request. The paper replays the trace of the Chutes platform; `loadgen/README.md` says which
public traces the length lists in `loadgen/lengths/` come from.

## Reading the results

```
python3 analysis/metrics.py results/figure7/long/15min-1.5x/*/ --table
python3 analysis/metrics.py results/figure7/long/15min-1.5x/holdfast --by-minute
python3 analysis/figures.py results/figure7/short --metric served_share --out figures/figure7a.pdf
python3 analysis/figures.py results/figure7/long/15min-1.5x --kind by-minute --out figures/figure7b.pdf
python3 analysis/overhead.py results/table4/*/holdfast --table
```

`analysis/metrics.py` measures the requests that arrive during the overload: the share of them that
were served, the mean time to first token of the served streaming requests, and the mean time from
the arrival of a request that was not served to the moment its client learned it. `--window`,
`--plus` and `--limit` choose another part of the run, and `analysis/README.md` describes the files
that a run leaves behind.

## The same runs against the prototype

`prototype/` is the same overload control in one Python process. `GATEWAY=prototype` runs an
experiment against it instead of against the gateway of `deploy/aibrix`, which needs no Go, no Envoy
and no Redis:

```
GATEWAY=prototype experiments/figure7.sh
```

It takes the same settings and writes the same logs, so the results are read in the same way.

## A policy on llm-d or Dynamo

`deploy/llm-d/` and `deploy/dynamo/` configure those systems for Hold all (60 s) and for
Queue-length cap. Start the system, point it at the same shims, and give its address to a script:

```
GATEWAY_URL=http://LLM-D-PROXY/v1/completions experiments/figure7.sh --policies hold-all
```

The gateway of `deploy/aibrix` provides every policy of the comparison as well, which is the
shortest path to a complete set of runs.

## On GPUs

A replica is one engine on one GPU, with a shim in front of it:

```
python3 -m vllm.entrypoints.openai.api_server --model Qwen/Qwen3-32B-FP8 --port 8101 \
    --max-model-len 20000 --max-num-seqs 256 --gpu-memory-utilization 0.90 &
python3 engines/shim.py --listen 8001 --engine http://127.0.0.1:8101 &
```

one pair per GPU, on consecutive ports, and the pair's shim port goes into `REPLICAS`. The paper
runs 16 replicas of this kind on H20 GPUs, one GPU each, with a concurrency limit of 32, and the
same pool serves a second model, `openai/gpt-oss-120b`. With that pool, `pool.env` reads

```
MODEL=Qwen/Qwen3-32B-FP8
REPLICAS=host1:8001,host1:8002,...,host2:8008
SLOTS=32
```

and `experiments/calibrate.sh` gives the capacity and the measurement file for it.

## On other GPUs

Nothing in the experiments depends on a particular GPU. The two limits of the pool and its capacity
do: `experiments/calibrate.sh` measures the capacity of the pool you have, and the rate limit and
the measurement file follow from it. The concurrency limit is the number of requests that one
replica runs at a time; the paper chooses it by measurement, as the value above which the engine's
throughput grows little while each request slows down. With a smaller GPU, a smaller model or fewer
replicas, calibrate again and keep the rest as it is: every arrival list is written in multiples of
the capacity, so the loads of the experiments follow the pool.
