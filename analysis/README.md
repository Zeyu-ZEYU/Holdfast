# Reading a run

| Script | What it reports |
|---|---|
| `metrics.py` | The measures of a run: the share of requests served, the mean time to first token, the mean time to a complete response, the mean time from the arrival of a request that was not served to the moment its client learned it, and the share of long requests served |
| `figures.py` | A figure from the runs of one experiment: one group of bars per scenario and one bar per policy, or the mean time to first token by minute |
| `calibration.py` | The capacity of a pool and its measurement file, from a run in which every slot was occupied |
| `overhead.py` | How long the arrival check takes, from the gateway's own request log |

```
python3 analysis/metrics.py results/figure7/long/15min-1.5x/*/ --table
python3 analysis/metrics.py results/figure7/long/15min-1.5x/holdfast --by-minute
python3 analysis/figures.py results/figure7/short --metric served_share --out figures/figure7a.pdf
python3 analysis/overhead.py results/table4/*/holdfast --table
```

By default, the measures cover the requests that arrive during the overload, which the arrival list
names as a phase of the load. `--window NAME` takes another phase, `--plus SECONDS` also takes the
requests that arrive after it, `--limit SECONDS` takes only its first seconds, and `--from` and
`--to` take any stretch of the run.

## The files that a run holds

Besides the clients' `requests.jsonl` and `attempts.jsonl` (see `loadgen/README.md`), a run against
a gateway that holds requests also has the gateway's own records:

```
gateway-requests.jsonl   one line per attempt that reached the overload control, written when the
                         attempt ended: its group, what the arrival check predicted and decided, how
                         long it was held, how long it ran, and how long the check itself took
gateway-state.jsonl      one line per second with the state of the pool, and one line whenever the
                         controller starts to lower the wait bound, sets it to the low wait bound,
                         or raises it again
```

The fields of both are described in `aibrix/pkg/plugins/gateway/overload/record.go`.
