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
"""Arrival lists of the overloads that a trace records.

    python3 loadgen/recorded.py --trace trace.csv.gz --rate-limit 48 --out results/arrivals/recorded

The trace is a CSV with one row per recorded request and the columns

    t                second at which the request arrived, counted from the start of the trace
    prompt_tokens    length of its prompt
    output_tokens    length of its response
    stream           1 for a streaming request, 0 for a non-streaming one

A trace records the requests of a service whose pool is not ours, so the arrivals are first thinned
at random until their median load over a minute is --median-load times the rate limit of our pool,
the load at which the other experiments start.

A "recorded overload" is a series of consecutive minutes in which more requests arrive than the rate
limit allows. This script writes one arrival list per recorded overload of at least --min-minutes
minutes. Each list begins --before minutes before the overload, so that the pool is at its usual
load when the overload begins, and ends --after minutes after it, so that the requests held when
the overload ends are included. Overloads whose windows overlap go into one list, which then covers
all of them.

Beside each list it writes the phases of the load, as loadgen/make_arrivals.py does, so that
analysis/metrics.py measures the overload by default. Clients wait --timeout s for the first token
of a streaming request and --timeout-nonstream s for the response of a non-streaming one.
"""
import argparse
import csv
import gzip
import json
import os
import random
import statistics


def read_rows(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", newline="") as f:
        rows = [{"t": float(r["t"]), "prompt_tokens": int(r["prompt_tokens"]),
                 "output_tokens": int(r["output_tokens"]), "stream": int(r["stream"])}
                for r in csv.DictReader(f)]
    rows.sort(key=lambda r: r["t"])
    return rows


def per_minute(rows, first, last):
    """The number of requests that arrive in each minute of the trace."""
    counts = [0] * (int((last - first) // 60) + 1)
    for r in rows:
        counts[int((r["t"] - first) // 60)] += 1
    return counts


def overloads(counts, rate_limit, min_minutes):
    """The series of consecutive minutes in which more requests arrive than the rate limit allows,
    as (first minute, last minute), keeping those of at least min_minutes."""
    out, start = [], None
    for i, n in enumerate(counts + [0]):
        if n > rate_limit * 60:
            start = i if start is None else start
        elif start is not None:
            if i - start >= min_minutes:
                out.append((start, i - 1))
            start = None
    return out


def windows(spans, before, after, last_minute):
    """The replay windows of the overloads, in minutes, with overlapping ones merged."""
    out = []
    for first, last in spans:
        window = [max(0, first - before), min(last_minute, last + after), [(first, last)]]
        if out and window[0] <= out[-1][1]:
            out[-1][1] = max(out[-1][1], window[1])
            out[-1][2] += window[2]
        else:
            out.append(window)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--trace", required=True, help="CSV of recorded requests (t, prompt_tokens, output_tokens, stream)")
    ap.add_argument("--rate-limit", type=float, required=True, help="rate limit of our pool, requests per second")
    ap.add_argument("--out", required=True, help="directory for the arrival lists")
    ap.add_argument("--median-load", type=float, default=0.7, help="median load of the thinned arrivals, as a share of the rate limit")
    ap.add_argument("--min-minutes", type=int, default=15, help="shortest recorded overload to replay")
    ap.add_argument("--before", type=int, default=10, help="minutes before an overload that the list covers")
    ap.add_argument("--after", type=int, default=10, help="minutes after it")
    ap.add_argument("--max-context", type=int, default=16300, help="prompt plus output tokens are clipped to this")
    ap.add_argument("--timeout", type=float, default=60.0, help="client timeout of a streaming request, seconds")
    ap.add_argument("--timeout-nonstream", type=float, default=120.0)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()

    rows = read_rows(a.trace)
    if not rows:
        raise SystemExit("the trace has no rows")
    first, last = rows[0]["t"], rows[-1]["t"]
    counts = per_minute(rows, first, last)
    median = statistics.median(counts) / 60.0
    keep = min(1.0, a.median_load * a.rate_limit / median) if median > 0 else 1.0
    rng = random.Random(a.seed)
    thinned = [r for r in rows if keep >= 1.0 or rng.random() < keep]
    counts = per_minute(thinned, first, last)
    print("%d requests over %.1f hours; median load %.2f per second, thinned by %.3f to %.2f per second"
          % (len(rows), (last - first) / 3600.0, median, keep, statistics.median(counts) / 60.0))

    spans = overloads(counts, a.rate_limit, a.min_minutes)
    print("%d recorded overloads of at least %d minutes: %s"
          % (len(spans), a.min_minutes, ", ".join("%d min" % (b - s + 1) for s, b in spans) or "none"))
    os.makedirs(a.out, exist_ok=True)
    for window_start, window_end, spans_in in windows(spans, a.before, a.after, len(counts) - 1):
        name = "recorded-%s" % "-".join("%dmin" % (b - s + 1) for s, b in spans_in)
        begin, end = first + window_start * 60, first + (window_end + 1) * 60
        out = []
        for r in thinned:
            if begin <= r["t"] < end:
                prompt = min(r["prompt_tokens"], a.max_context - 1)
                output = max(1, min(r["output_tokens"], a.max_context - prompt))
                timeout = a.timeout if r["stream"] else a.timeout_nonstream
                out.append([round(r["t"] - begin, 6), prompt, output, r["stream"], timeout, 0])
        phases, overloads, gaps = [], 0, 0
        at = 0.0
        for s, b in spans_in:
            start, stop = (s - window_start) * 60.0, (b - window_start + 1) * 60.0
            if start > at:
                gaps += 1
                phases.append({"name": "before" if not phases else "between%s" % ("" if gaps < 2 else gaps),
                               "start": at, "end": start})
            overloads += 1
            phases.append({"name": "overload%s" % ("" if overloads < 2 else overloads),
                           "start": start, "end": stop})
            at = stop
        if at < (window_end + 1 - window_start) * 60.0:
            phases.append({"name": "after", "start": at, "end": (window_end + 1 - window_start) * 60.0})
        path = os.path.join(a.out, name + ".csv")
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["t", "prompt_tokens", "output_tokens", "stream", "timeout", "states_timeout"])
            w.writerows(out)
        with open(path.rsplit(".", 1)[0] + ".json", "w") as f:
            json.dump({"arguments": vars(a), "requests": len(out), "phases": phases,
                       "trace_window_seconds": [round(begin - first, 3), round(end - first, 3)]}, f, indent=1)
        print("%s: %d requests over %.0f minutes, overload %s"
              % (path, len(out), (end - begin) / 60.0, " and ".join("%.0f-%.0f min" % (p["start"] / 60, p["end"] / 60)
                                                                    for p in phases if p["name"].startswith("overload"))))


if __name__ == "__main__":
    main()
