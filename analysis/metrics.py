#!/usr/bin/env python3
# Copyright 2026 The Holdfast Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""The measures of one run, from the records that the clients wrote.

    python3 analysis/metrics.py results/RUN [--window overload] [--by-minute]
    python3 analysis/metrics.py results/*/  --table

A run is one directory written by loadgen/client.py. Its requests.jsonl has one line per request,
and the arrival list that the run replayed names the phases of the load (loadgen/make_arrivals.py
writes them beside the list). The measures below are taken over the requests that arrive in one
window, by default the phases whose name begins with "overload".

    requests          requests that arrive in the window
    served            share of them that were served: their clients received the first token of a
                      streaming response, or the complete response of a non-streaming one, before
                      their timeouts
    mean_ttft         mean time to first token of the served streaming requests, from their arrival
    mean_response     mean time to the complete response of the served non-streaming requests
    mean_failure      mean time from the arrival of a request that was not served to the moment its
                      client learned it: its timeout expired, or an attempt was rejected and no
                      retry was left
    long_requests     non-streaming requests with more than 8,192 prompt tokens that arrive in the
                      window, and the share of them that were served
    attempts          attempts per request, and the share of requests that were rejected at least once

--by-minute adds the mean time to first token by the minute in which a request arrives, counted from
the start of the window. --plus SECONDS also takes the requests that arrive that many seconds after
the window, and --limit SECONDS takes only its first seconds.

With --table, several runs are summarized as one table, one line per run.
"""
import argparse
import json
import os
import statistics
import sys

# A long request, as the experiments define it.
LONG_REQUEST_PROMPT_TOKENS = 8192


def read_jsonl(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def arrival_phases(run_dir):
    """The phases of the load that the run replayed, from the arrival list's description."""
    summary_path = os.path.join(run_dir, "summary.json")
    if not os.path.exists(summary_path):
        return []
    arrivals = json.load(open(summary_path)).get("arrivals", "")
    head, name = os.path.split(arrivals)
    description = os.path.join(head, name.rsplit(".", 1)[0] + ".json") if arrivals else ""
    if not description or not os.path.exists(description):
        return []
    return json.load(open(description)).get("phases", [])


def window_of(run_dir, name=None, start=None, end=None, plus=0.0, limit=0.0):
    """The window over which the measures are taken: (start, end, label). plus extends it past the
    end of the phases it covers, and limit cuts it to its first seconds."""
    if start is not None or end is not None:
        begin, stop, label = float(start or 0.0), float(end if end is not None else 1e18), "%s-%s s" % (start, end)
    else:
        phases = arrival_phases(run_dir)
        chosen = [p for p in phases if p["name"].startswith(name or "overload")]
        if not chosen:
            if phases:
                print("%s: no phase of this run is called %s; measuring the whole run"
                      % (run_dir, name or "overload"), file=sys.stderr)
            begin, stop, label = 0.0, 1e18, "the whole run"
        else:
            begin = min(p["start"] for p in chosen)
            stop = max(p["end"] for p in chosen)
            label = ", ".join(p["name"] for p in chosen)
    if plus:
        stop, label = stop + plus, label + " and %g s after" % plus
    if limit:
        stop, label = min(stop, begin + limit), label + ", its first %g s" % limit
    return begin, stop, label


def mean(values):
    return statistics.fmean(values) if values else None


def measures(run_dir, name=None, start=None, end=None, by_minute=False, plus=0.0, limit=0.0):
    """The measures of one run over one window."""
    requests = read_jsonl(os.path.join(run_dir, "requests.jsonl"))
    summary_path = os.path.join(run_dir, "summary.json")
    if os.path.exists(summary_path):
        arrived = json.load(open(summary_path)).get("requests")
        if arrived is not None and arrived != len(requests):
            print("%s: %d requests arrived and %d left a record" % (run_dir, arrived, len(requests)),
                  file=sys.stderr)
    begin, stop, label = window_of(run_dir, name, start, end, plus, limit)
    window = [r for r in requests if begin <= r["t"] < stop]
    served = [r for r in window if r["served"]]
    failed = [r for r in window if not r["served"]]
    long_requests = [r for r in window if not r["stream"] and r["prompt_tokens"] > LONG_REQUEST_PROMPT_TOKENS]
    out = {
        "run": os.path.basename(os.path.normpath(run_dir)),
        "path": os.path.normpath(run_dir),
        "window": {"from": round(begin, 3), "to": None if stop > 1e17 else round(stop, 3), "phases": label},
        "requests": len(window),
        "served": len(served),
        "served_share": share(len(served), len(window)),
        "mean_ttft": mean([r["ttft"] for r in served if "ttft" in r]),
        "mean_response": mean([r["response_time"] for r in served if "response_time" in r]),
        "mean_failure": mean([r["failed_after"] for r in failed]),
        "long_requests": len(long_requests),
        "long_served_share": share(sum(r["served"] for r in long_requests), len(long_requests)),
        "attempts_per_request": mean([r["attempts"] for r in window]),
        "rejected_once_share": share(sum(1 for r in window if r["attempts"] > 1), len(window)),
    }
    if by_minute:
        out["ttft_by_minute"] = ttft_by_minute(window, begin)
    return out


def share(part, whole):
    return 100.0 * part / whole if whole else None


def ttft_by_minute(window, begin):
    """The mean time to first token by the minute in which a request arrives."""
    minutes = {}
    for r in window:
        if r["served"] and "ttft" in r:
            minutes.setdefault(int((r["t"] - begin) // 60), []).append(r["ttft"])
    return [{"minute": m + 1, "requests": len(v), "mean_ttft": mean(v)} for m, v in sorted(minutes.items())]


def column(value, digits=1):
    return "-" if value is None else ("%.*f" % (digits, value))


def table(rows):
    """One line per run: served, times, long requests. A run whose name is not its own among them
    is named by its directory as well, so that two policies of different scenarios can be told
    apart."""
    head = ["run", "requests", "served %", "mean TTFT s", "mean response s", "mean failure s", "long %"]
    names = [r["run"] for r in rows]
    rows = [dict(r, run=os.path.join(os.path.basename(os.path.dirname(os.path.normpath(r["path"]))), r["run"]))
            if names.count(r["run"]) > 1 and r.get("path") else r for r in rows]
    lines = [[r["run"], str(r["requests"]), column(r["served_share"]), column(r["mean_ttft"], 2),
              column(r["mean_response"], 2), column(r["mean_failure"], 2), column(r["long_served_share"])]
             for r in rows]
    widths = [max(len(h), *(len(line[i]) for line in lines)) if lines else len(h) for i, h in enumerate(head)]
    out = ["  ".join(h.ljust(w) for h, w in zip(head, widths))]
    out += ["  ".join(c.ljust(w) for c, w in zip(line, widths)) for line in lines]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="+", help="run directories written by loadgen/client.py")
    ap.add_argument("--window", default="overload", help="phases of the load over which to measure; default: the overload")
    ap.add_argument("--from", dest="start", type=float, default=None, help="measure over the requests that arrive from this second on")
    ap.add_argument("--to", dest="end", type=float, default=None, help="... until this second")
    ap.add_argument("--plus", type=float, default=0.0, help="also the requests that arrive this many seconds after the window")
    ap.add_argument("--limit", type=float, default=0.0, help="only the first seconds of the window")
    ap.add_argument("--by-minute", action="store_true", help="also the mean time to first token by minute")
    ap.add_argument("--table", action="store_true", help="one line per run instead of JSON")
    ap.add_argument("--write", action="store_true", help="also write metrics.json into each run directory")
    a = ap.parse_args()

    rows = []
    for run in a.runs:
        if not os.path.exists(os.path.join(run, "requests.jsonl")):
            print("%s: no requests.jsonl" % run, file=sys.stderr)
            continue
        m = measures(run, a.window, a.start, a.end, a.by_minute, a.plus, a.limit)
        rows.append(m)
        if a.write:
            with open(os.path.join(run, "metrics.json"), "w") as f:
                json.dump(m, f, indent=1)
    if a.table:
        print(table(rows))
    elif len(rows) == 1:
        print(json.dumps(rows[0], indent=1))
    else:
        print(json.dumps(rows, indent=1))


if __name__ == "__main__":
    main()
