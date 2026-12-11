#!/bin/bash
# The overloads that a trace records: every policy on each arrival list that loadgen/recorded.py
# wrote (Figure 9 of the paper).
#
#   python3 loadgen/recorded.py --trace trace.csv.gz --rate-limit 48 --out results/arrivals/recorded
#   experiments/figure9.sh --arrivals results/arrivals/recorded [--policies ...] [--results DIR]
. "$(dirname "$0")/common.sh"
LISTS=""
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --arrivals) LISTS=$2; shift 2;;
    *) ARGS+=("$1"); shift;;
  esac
done
parse_common ${ARGS[@]+"${ARGS[@]}"}
check_pool
LISTS=${LISTS:-$RESULTS/arrivals/recorded}
OUT=$RESULTS/figure9
ls "$LISTS"/*.csv > /dev/null 2>&1 || { echo "no arrival lists in $LISTS: run loadgen/recorded.py first"; exit 1; }

for list in "$LISTS"/*.csv; do
  run_scenario "$OUT/$(basename "$list" .csv)" "$list"
done
for d in "$OUT"/*/; do report "${d%/}"; done
