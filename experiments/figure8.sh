#!/bin/bash
# A short overload and a long one for the pool as it is configured (Figure 8 of the paper compares
# four combinations of model and workload; run this once per combination, each with its own
# experiments/pool.env or environment).
#
#   experiments/figure8.sh [--name NAME] [--policies ...] [--results DIR] [--seed N]
#
# NAME names the combination in the results, and defaults to the model and the length list.
. "$(dirname "$0")/common.sh"
NAME=""
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --name) NAME=$2; shift 2;;
    *) ARGS+=("$1"); shift;;
  esac
done
parse_common ${ARGS[@]+"${ARGS[@]}"}
check_pool
NAME=${NAME:-$MODEL-$(basename "$LENGTHS" | sed 's/\..*//')}
OUT=$RESULTS/figure8

run_scenario "$OUT/$NAME-short" "$(arrivals "$NAME-short-1min-1.2x" --shape overload --factor 1.2 --length 60)"
run_scenario "$OUT/$NAME-long"  "$(arrivals "$NAME-long-15min-1.5x" --shape overload --factor 1.5 --length 900 --after 180)"
report "$OUT/$NAME-short"
report "$OUT/$NAME-long"
