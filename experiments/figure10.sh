#!/bin/bash
# Clients with different timeouts: half of them urgent, waiting 15 s for the first token, and half
# patient, waiting the default 60 s. Once with every client stating its timeout to the gateway and
# once with none stating it (Figure 10 and Section S3 of the paper).
#
#   experiments/figure10.sh [--policies ...] [--results DIR] [--seed N]
. "$(dirname "$0")/common.sh"
# Deadline order belongs to this experiment, which is the one about timeouts.
POLICIES="$ALL_POLICIES deadline-order"
parse_common "$@"
check_pool
OUT=$RESULTS/figure10
MIX="--timeouts 15:0.5,60:0.5"

run_scenario "$OUT/stated-1min"   "$(arrivals stated-1min   --shape overload --factor 1.5 --length 60  $MIX --state-timeouts)"
run_scenario "$OUT/stated-5min"   "$(arrivals stated-5min   --shape overload --factor 1.5 --length 300 $MIX --state-timeouts)"
run_scenario "$OUT/unstated-5min" "$(arrivals unstated-5min --shape overload --factor 1.5 --length 300 $MIX)"

for d in "$OUT"/*/; do report "${d%/}"; done
echo
echo "the urgent clients alone (those that wait 15 s):"
for d in "$OUT"/*/*/; do
  [ -s "$d/requests.jsonl" ] || continue
  python3 - "$d" <<'PY'
import json, os, sys
run = sys.argv[1]
rows = [json.loads(l) for l in open(os.path.join(run, "requests.jsonl"))]
phases = json.load(open(json.load(open(os.path.join(run, "summary.json")))["arrivals"].rsplit(".", 1)[0] + ".json"))["phases"]
window = [p for p in phases if p["name"].startswith("overload")][0]
urgent = [r for r in rows if window["start"] <= r["t"] < window["end"] and r["timeout"] < 30]
served = sum(r["served"] for r in urgent)
print("  %-60s %4d urgent requests, %5.1f%% served" % (run, len(urgent), 100.0 * served / max(1, len(urgent))))
PY
done
