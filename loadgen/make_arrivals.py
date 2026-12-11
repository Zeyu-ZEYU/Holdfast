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
"""Write the arrival list of one run: when each request arrives, its lengths, and what its client does.

    python3 loadgen/make_arrivals.py --lengths loadgen/lengths/bailian.csv.gz --capacity 48 \\
        --shape overload --factor 1.5 --length 60 --seed 1 --out run.csv

Requests arrive as a Poisson process whose rate is a multiple of --capacity, the number of requests per
second that the pool completes when every slot is occupied. The multiple changes from phase to phase:

  overload   0.35 for 60 s and 0.7 for 120 s, then --factor (1.5) for --length s (60): the overload;
             then 0.7 for --after s (240)
  two        as overload with --length 150, then 0.7 for --gap s (60) and --factor again for --length2 s (60),
             a second overload, then 0.7 for --after s
  slow       a slight overload: from 0.35 in twenty equal steps of --step s (60) up to --factor (1.05),
             60 s more there, then down to 0.7 in steps of half that length, then 0.7 for 120 s
  flat       --factor (1.0) for --length s (120), for measuring the capacity
  phases     the phases given by --phases, for example "before:0.7:180,overload:1.5:300,after:0.7:120";
             a phase whose name begins with "overload" is the window over which analysis/metrics.py
             measures a run by default, and the name may be left out ("0.7:180,1.5:300,0.7:120")

Each request copies one row of --lengths, a list of (prompt_tokens, output_tokens, stream) taken from a
trace, so that the prompt length, the output length and the type of a request stay together as recorded.
With the same seed, lengths, capacity and factor, the shapes overload and two send identical requests
until the first overload of the shorter list ends.

With --recorded FILE, nothing is drawn: the rows of FILE (t, prompt_tokens, output_tokens, stream) arrive
at their recorded times. --thin P keeps each row with probability P, to scale a recorded load to a pool.

Clients. A client waits --timeout s (60) for the first token of a streaming request and
--timeout-nonstream s (120) for the response of a non-streaming one. --timeouts "15:0.5,60:0.5" gives the
clients of streaming requests a mix of timeouts instead, drawn independently of arrivals and lengths.
With --state-timeouts, every client tells the gateway how much of its timeout is left.

The output is a CSV with the columns t, prompt_tokens, output_tokens, stream, timeout, states_timeout,
which loadgen/client.py reads. A second file, OUT with the suffix .json, records the arguments and the
phases with their start and end times.
"""
import argparse
import csv
import gzip
import json
import os
import random


def given(value, default):
    """The value of an argument, where zero is a value like any other."""
    return default if value is None else value


def beside(path):
    """The file that holds the phases of an arrival list: the list's own name with .json."""
    head, name = os.path.split(path)
    return os.path.join(head, name.rsplit(".", 1)[0] + ".json")


def phases_of(a):
    f = a.factor
    if a.shape == "overload":
        return [("warmup", 0.35, 60), ("before", 0.7, 120),
                ("overload", given(f, 1.5), given(a.length, 60)), ("after", 0.7, a.after)]
    if a.shape == "two":
        return [("warmup", 0.35, 60), ("before", 0.7, 120),
                ("overload", given(f, 1.5), given(a.length, 150)), ("gap", 0.7, a.gap),
                ("overload2", given(f, 1.5), a.length2), ("after", 0.7, a.after)]
    if a.shape == "flat":
        return [("flat", given(f, 1.0), given(a.length, 120))]
    if a.shape == "slow":
        peak = given(f, 1.05)
        step = (peak - 0.35) / 20
        out, level = [], 0.35
        while level < peak - 1e-9:
            out.append(("overload" if level > 0.95 else "rise", level, a.step))
            level += step
        out.append(("overload", peak, a.step + 60))
        level = peak - step
        while level > 0.7 - 1e-9:
            out.append(("overload" if level > 0.95 else "after", level, a.step / 2))
            level -= step
        out.append(("after", 0.7, 120))
        return out
    if a.shape == "phases":
        out = []
        for i, part in enumerate(a.phases.split(",")):
            fields = part.split(":")
            name = fields[0] if len(fields) > 2 else "phase%d" % i
            out.append((name, float(fields[-2]), float(fields[-1])))
        return out
    raise SystemExit("unknown shape " + a.shape)


def read_rows(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", newline="") as f:
        return list(csv.DictReader(f))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="the arrival list to write (CSV)")
    ap.add_argument("--lengths", default="", help="CSV of prompt_tokens, output_tokens, stream to draw requests from")
    ap.add_argument("--capacity", type=float, default=0.0, help="requests per second that the pool completes when it is full")
    ap.add_argument("--shape", default="overload", choices=["overload", "two", "slow", "flat", "phases"])
    ap.add_argument("--factor", type=float, default=None, help="load of the overload as a multiple of the capacity")
    ap.add_argument("--length", type=float, default=None, help="seconds of the overload")
    ap.add_argument("--after", type=float, default=240.0, help="seconds at 0.7 times the capacity after the overload")
    ap.add_argument("--gap", type=float, default=60.0, help="two: seconds between the two overloads")
    ap.add_argument("--length2", type=float, default=60.0, help="two: seconds of the second overload")
    ap.add_argument("--step", type=float, default=60.0, help="slow: seconds per step")
    ap.add_argument("--phases", default="", help='phases: "[NAME:]MULTIPLE:SECONDS,..."')
    ap.add_argument("--recorded", default="", help="CSV of t, prompt_tokens, output_tokens, stream to replay as recorded")
    ap.add_argument("--thin", type=float, default=1.0, help="with --recorded: probability of keeping a row")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--stream", type=int, default=-1, help="0 or 1 makes every request non-streaming or streaming")
    ap.add_argument("--max-context", type=int, default=16300, help="prompt plus output tokens are clipped to this")
    ap.add_argument("--timeout", type=float, default=60.0, help="client timeout of a streaming request, seconds")
    ap.add_argument("--timeout-nonstream", type=float, default=120.0, help="client timeout of a non-streaming request")
    ap.add_argument("--timeouts", default="", help='mix of timeouts of streaming requests, "SECONDS:SHARE,..."')
    ap.add_argument("--state-timeouts", action="store_true", help="every client states its timeout")
    a = ap.parse_args()

    rng = random.Random(a.seed)                             # arrival times and which row each request copies
    rng_timeout = random.Random("timeout/%d" % a.seed)      # each client's timeout, when timeouts are mixed
    mix = [(float(x.split(":")[0]), float(x.split(":")[1])) for x in a.timeouts.split(",")] if a.timeouts else []

    def client(stream):
        if not stream:
            return a.timeout_nonstream
        if mix:
            return rng_timeout.choices([t for t, _ in mix], [s for _, s in mix])[0]
        return a.timeout

    def row(t, r):
        stream = int(r["stream"]) if a.stream < 0 else a.stream
        prompt = min(int(r["prompt_tokens"]), a.max_context - 1)
        output = max(1, min(int(r["output_tokens"]), a.max_context - prompt))
        return [round(t, 6), prompt, output, stream, client(stream), int(a.state_timeouts)]

    out, spans, t = [], [], 0.0
    if a.recorded:
        rng_thin = random.Random("thin/%d" % a.seed)
        for r in read_rows(a.recorded):
            if a.thin >= 1.0 or rng_thin.random() < a.thin:
                out.append(row(float(r["t"]), r))
        out.sort(key=lambda x: x[0])
    else:
        if not a.lengths or a.capacity <= 0:
            raise SystemExit("--lengths and --capacity are required unless --recorded is given")
        rows = read_rows(a.lengths)
        for name, factor, seconds in phases_of(a):
            rate, end = factor * a.capacity, t + seconds
            x = end if rate <= 0 else t + rng.expovariate(rate)   # a load of zero sends nothing
            while x < end:
                out.append(row(x, rng.choice(rows)))
                x += rng.expovariate(rate)
            if spans and spans[-1]["name"] == name:
                spans[-1]["end"] = end
            else:
                spans.append({"name": name, "start": t, "end": end, "load": factor})
            t = end

    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "prompt_tokens", "output_tokens", "stream", "timeout", "states_timeout"])
        w.writerows(out)
    with open(beside(a.out), "w") as f:
        json.dump({"arguments": vars(a), "requests": len(out), "phases": spans}, f, indent=1)
    print("%s: %d requests over %.0f s" % (a.out, len(out), t if not a.recorded else (out[-1][0] if out else 0.0)))


if __name__ == "__main__":
    main()
