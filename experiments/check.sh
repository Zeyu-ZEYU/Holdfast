#!/bin/bash
# A short run of every policy, to check that the pool, the gateway and the clients work together.
# It is not one of the paper's experiments: the overload lasts well under a minute.
#
#   experiments/check.sh [--policies "reject holdfast"] [--results DIR]
. "$(dirname "$0")/common.sh"
parse_common "$@"
check_pool
OUT=$RESULTS/check
run_scenario "$OUT/short-overload" \
  "$(arrivals check-short --shape phases --phases "before:0.7:20,overload:1.5:40,after:0.7:30" --after 0)"
report "$OUT/short-overload"
