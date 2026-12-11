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
"""Draw a figure from the runs of one experiment.

    python3 analysis/figures.py results/figure7/short --metric served_share --out figures/figure7a.pdf
    python3 analysis/figures.py results/figure7/long/15min-1.5x --kind by-minute --out figures/figure7b.pdf

The experiment scripts lay their runs out as RESULTS/SCENARIO/POLICY, one directory per run. The
first form draws one group of bars per scenario and one bar per policy. The second draws, for one
scenario, the mean time to first token by the minute in which a request arrives, one line per policy.

    --metric  served_share     share of the requests of the overload that were served
              mean_ttft        mean time to first token of the served streaming requests
              mean_failure     mean time from arrival to the moment a client learned that its
                               request had failed
              long_served_share  share of the long requests that were served

Policies keep one color and one order in every figure. A policy directory whose name is not in
that order is drawn after the known ones, in the order in which it is found.
"""
import argparse
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from metrics import measures  # noqa: E402

# The policies, in the order in which the paper introduces them, with the name to print, a color
# and a hatch, so that a figure can also be read in black and white.
POLICIES = [
    ("reject", "Reject", "#D55E00", "//"),
    ("reject-with-hint", "Reject with retry hint", "#F0A882", "\\\\"),
    ("hold-all", "Hold all (60 s)", "#009E73", "\\\\"),
    ("queue-length-cap", "Queue-length cap", "#E69F00", ".."),
    ("arrival-check-2s", "Arrival check (2 s)", "#8CCBF2", "xx"),
    ("arrival-check-30s", "Arrival check (30 s)", "#0072B2", "xx"),
    ("controlled-delay", "Controlled delay", "#CC79A7", "++"),
    ("deadline-order", "Deadline order", "#56B4E9", "--"),
    ("holdfast", "Holdfast", "#000000", ""),
]
LABELS = {key: (name, color, hatch) for key, name, color, hatch in POLICIES}
ORDER = [key for key, *_ in POLICIES]

AXIS = {
    "served_share": "Served (%)",
    "mean_ttft": "Mean TTFT (s)",
    "mean_failure": "Mean time to failure (s)",
    "long_served_share": "Long requests served (%)",
}


def policies_of(scenario_dir):
    """The runs of one scenario, as a list of (policy, directory), in the order of POLICIES."""
    found = [(name, os.path.join(scenario_dir, name)) for name in sorted(os.listdir(scenario_dir))
             if os.path.exists(os.path.join(scenario_dir, name, "requests.jsonl"))]
    return sorted(found, key=lambda p: (ORDER.index(p[0]) if p[0] in ORDER else len(ORDER), p[0]))


def scenarios_of(results_dir):
    """The scenarios of an experiment, or the one scenario that results_dir itself is."""
    if any(os.path.exists(os.path.join(results_dir, d, "requests.jsonl")) for d in os.listdir(results_dir)):
        return [(os.path.basename(os.path.normpath(results_dir)), results_dir)]
    return [(d, os.path.join(results_dir, d)) for d in sorted(os.listdir(results_dir))
            if os.path.isdir(os.path.join(results_dir, d))]


def none_as_nan(value):
    return float("nan") if value is None else value


def style(policy):
    name, color, hatch = LABELS.get(policy, (policy, "#777777", ""))
    return name, color, hatch


def draw_bars(results_dir, metric, window, out, title, plus=0.0, limit=0.0):
    scenarios = scenarios_of(results_dir)
    values, policies = {}, []
    for scenario, path in scenarios:
        for policy, run in policies_of(path):
            if policy not in policies:
                policies.append(policy)
            values[(scenario, policy)] = measures(run, window, plus=plus, limit=limit)[metric]
    policies.sort(key=lambda p: ORDER.index(p) if p in ORDER else len(ORDER))

    fig, ax = plt.subplots(figsize=(7.0, 2.1))
    width = 0.8 / max(1, len(policies))
    for i, policy in enumerate(policies):
        name, color, hatch = style(policy)
        xs = [k + (i + 0.5) * width - 0.4 for k in range(len(scenarios))]
        # A measure that a run does not have, such as the time to failure of a run in which nothing
        # failed, has no bar at all; a bar of zero would read as a measured zero.
        ys = [none_as_nan(values.get((scenario, policy))) for scenario, _ in scenarios]
        ax.bar(xs, ys, width=width * 0.92, label=name, color=color, hatch=hatch, edgecolor="black", linewidth=0.4)
    ax.set_xticks(range(len(scenarios)))
    ax.set_xticklabels([s for s, _ in scenarios], fontsize=8)
    ax.set_ylabel(AXIS.get(metric, metric), fontsize=8)
    if metric.endswith("_share"):
        ax.set_ylim(0, 100)
    ax.tick_params(labelsize=8)
    ax.grid(axis="y", linewidth=0.3, alpha=0.5)
    ax.set_axisbelow(True)
    if title:
        ax.set_title(title, fontsize=9)
    # Below the plot, so that it never covers the title or the bars.
    ax.legend(fontsize=7, ncol=min(4, len(policies)), loc="upper center", bbox_to_anchor=(0.5, -0.22), frameon=False)
    save(fig, out)


def draw_by_minute(results_dir, window, out, title):
    scenarios = scenarios_of(results_dir)
    if len(scenarios) != 1:
        raise SystemExit("--kind by-minute needs one scenario directory, found %d" % len(scenarios))
    fig, ax = plt.subplots(figsize=(3.4, 2.0))
    for policy, run in policies_of(scenarios[0][1]):
        name, color, _ = style(policy)
        points = measures(run, window, by_minute=True)["ttft_by_minute"]
        ax.plot([p["minute"] for p in points], [p["mean_ttft"] for p in points], label=name,
                color=color, linewidth=1.2, marker="o", markersize=2.5)
    ax.set_xlabel("Minute of the overload", fontsize=8)
    ax.set_ylabel(AXIS["mean_ttft"], fontsize=8)
    ax.tick_params(labelsize=8)
    ax.grid(linewidth=0.3, alpha=0.5)
    ax.set_axisbelow(True)
    if title:
        ax.set_title(title, fontsize=9)
    ax.legend(fontsize=7, frameon=False)
    save(fig, out)


def save(fig, out):
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")
    print("wrote %s" % out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results", help="directory of an experiment: RESULTS/SCENARIO/POLICY, or one scenario directory")
    ap.add_argument("--out", required=True, help="file to write (.pdf or .png)")
    ap.add_argument("--kind", default="bars", choices=["bars", "by-minute"])
    ap.add_argument("--metric", default="served_share", choices=sorted(AXIS))
    ap.add_argument("--window", default="overload", help="phases of the load over which to measure")
    ap.add_argument("--plus", type=float, default=0.0, help="also the requests that arrive this many seconds after the window")
    ap.add_argument("--limit", type=float, default=0.0, help="only the first seconds of the window")
    ap.add_argument("--title", default="")
    a = ap.parse_args()
    if a.kind == "bars":
        draw_bars(a.results, a.metric, a.window, a.out, a.title, a.plus, a.limit)
    else:
        draw_by_minute(a.results, a.window, a.out, a.title)


if __name__ == "__main__":
    main()
