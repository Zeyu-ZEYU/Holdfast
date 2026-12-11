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
"""How long the arrival check takes, from the gateway's request log of a run.

    python3 analysis/overhead.py results/RUN [results/RUN ...] [--table]

The gateway records, for every attempt it checked, how long the check took. The check reads the
gateway queue, so its time is reported twice: over the attempts that were held, which are those
that found requests waiting ahead of them, and over the attempts that could be dispatched at once.
"""
import argparse
import json
import math
import os
import statistics


def quantile(values, q):
    """The value at the nearest rank: the smallest one that at least q of the sample is at or
    below."""
    values = sorted(values)
    rank = int(math.ceil(q * len(values)))
    return values[min(len(values), max(1, rank)) - 1]


def overhead(run_dir):
    path = os.path.join(run_dir, "gateway-requests.jsonl")
    if not os.path.exists(path):
        return None
    held, at_once = [], []
    with open(path) as f:
        for line in f:
            rec = json.loads(line)
            if rec.get("check_us") is None:
                continue
            (held if (rec.get("predicted_wait") or 0) > 0 else at_once).append(rec["check_us"])
    if not held and not at_once:
        return None
    out = {"run": os.path.basename(os.path.normpath(run_dir)), "path": os.path.normpath(run_dir),
           "checks": len(held) + len(at_once)}
    for name, values in (("with_requests_held", held), ("with_an_empty_queue", at_once)):
        out[name] = None if not values else {
            "checks": len(values), "mean_us": round(statistics.fmean(values), 2),
            "median_us": round(quantile(values, 0.5), 2), "p99_us": round(quantile(values, 0.99), 2),
            "max_us": round(max(values), 2)}
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="+")
    ap.add_argument("--table", action="store_true")
    a = ap.parse_args()
    rows = [r for r in (overhead(run) for run in a.runs) if r]
    names = [r["run"] for r in rows]
    rows = [dict(r, run=os.path.join(os.path.basename(os.path.dirname(r["path"])), r["run"]))
            if names.count(r["run"]) > 1 and r.get("path") else r for r in rows]
    if not a.table:
        print(json.dumps(rows if len(rows) != 1 else rows[0], indent=1))
        return
    width = max([34] + [len(r["run"]) for r in rows])
    print("%-*s %8s  %13s %13s  %13s %13s" % (width, "run", "checks", "held median", "held p99", "empty median", "empty p99"))
    for r in rows:
        held, empty = r["with_requests_held"], r["with_an_empty_queue"]
        print("%-*s %8d  %11.1f us %11.1f us  %11.1f us %11.1f us" % (
            width, r["run"], r["checks"], (held or {}).get("median_us", 0), (held or {}).get("p99_us", 0),
            (empty or {}).get("median_us", 0), (empty or {}).get("p99_us", 0)))


if __name__ == "__main__":
    main()
