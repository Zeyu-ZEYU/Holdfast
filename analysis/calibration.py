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
"""The capacity of a pool and its measurement file, from a run in which every slot is occupied.

    python3 analysis/calibration.py --request-log LOG --state-log LOG --out measurement.json

experiments/calibrate.sh runs a pool at a load above its capacity and passes the two logs that the
gateway wrote. This script reads them and reports:

    capacity        the number of requests that the pool completes per second while every slot is
                    occupied. It is the capacity that the arrival check and the controller use, and
                    the rate limit of the experiments is this number rounded down.
    work            per group of similar requests: the average time for which its requests occupy a
                    slot, divided by that average over all requests
    slotTimes       per group: a sample of the times for which its requests occupied their slots

The measurement file holds work and slotTimes. A pool reads it through the setting measurementFile:
the controller weighs each arriving request by the work of its group, and the arrival check starts
from these slot times until it has seen enough requests of its own.

Only the window in which every slot is occupied counts, and only requests whose responses ended
normally, so that the times are the times that the engines take.
"""
import argparse
import json
import random
import statistics
import sys


def read_jsonl(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def full_window(state, margin):
    """The longest stretch of seconds in which the pool reported no free slot, less a margin at
    each end so that the pool is in a steady state throughout."""
    best, current = None, None
    for s in state:
        if s.get("event"):
            continue
        if s.get("free_slots") == 0:
            current = (s["t"], s["t"]) if current is None else (current[0], s["t"])
            if best is None or current[1] - current[0] > best[1] - best[0]:
                best = current
        else:
            current = None
    if best is None:
        raise SystemExit("the pool never reported a full set of slots: offer a higher load")
    start, end = best[0] + margin, best[1] - margin
    if end - start < 10:
        raise SystemExit("the pool was full for less than %d s: offer a higher load or a longer run" % (10 + 2 * margin))
    return start, end


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--request-log", required=True, help="the gateway's request log of the calibration run")
    ap.add_argument("--state-log", required=True, help="the gateway's state log of the same run")
    ap.add_argument("--out", default="", help="write the measurement file here")
    ap.add_argument("--samples", type=int, default=60, help="slot times kept per group")
    ap.add_argument("--margin", type=float, default=20.0, help="seconds dropped at each end of the full window")
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()

    state = read_jsonl(a.state_log)
    start, end = full_window(state, a.margin)
    requests = read_jsonl(a.request_log)
    # A request counts for the capacity when it ended inside the window, and its slot time counts
    # when it was dispatched inside the window; both only for a response that ended normally.
    completed = [r for r in requests if r["outcome"] == "ok" and r.get("run") is not None]
    ended_inside = [r for r in completed if start <= r["t"] + r["held"] + r["run"] <= end]
    inside = [r for r in completed if start <= r["t"] + r["held"] <= end]
    if not inside:
        raise SystemExit("no request was dispatched and completed inside the window")
    capacity = len(ended_inside) / (end - start)

    by_group = {}
    for r in inside:
        by_group.setdefault(r["group"], []).append(r["run"])
    overall = statistics.fmean([t for times in by_group.values() for t in times])
    rng = random.Random(a.seed)
    measurement = {
        "work": {g: round(statistics.fmean(times) / overall, 4) for g, times in sorted(by_group.items())},
        "slotTimes": {g: sorted(round(t, 3) for t in rng.sample(times, min(a.samples, len(times))))
                      for g, times in sorted(by_group.items())},
    }
    measurement["work"]["*"] = 1.0
    measurement["slotTimes"]["*"] = sorted(round(t, 3) for t in rng.sample([t for v in by_group.values() for t in v],
                                                                          min(a.samples, len(inside))))
    print("full from %.1f s to %.1f s; %d requests completed in it" % (start, end, len(ended_inside)), file=sys.stderr)
    print("capacity: %.2f requests per second; rate limit: %d" % (capacity, int(capacity)), file=sys.stderr)
    print("mean slot time: %.2f s over %d requests, in %d groups" % (overall, len(inside), len(by_group)), file=sys.stderr)
    for g, times in sorted(by_group.items()):
        print("  %-14s %5d requests, mean %6.2f s, work %.3f" % (g, len(times), statistics.fmean(times),
                                                                 measurement["work"][g]), file=sys.stderr)
    if a.out:
        with open(a.out, "w") as f:
            json.dump(measurement, f, indent=1)
        print("wrote %s" % a.out, file=sys.stderr)
    print(json.dumps({"capacity": round(capacity, 3), "rate_limit": int(capacity),
                      "mean_slot_seconds": round(overall, 3), "window": [round(start, 1), round(end, 1)],
                      "requests": len(inside)}))


if __name__ == "__main__":
    main()
