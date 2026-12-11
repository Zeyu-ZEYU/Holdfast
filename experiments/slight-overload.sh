#!/bin/bash
# A slight overload: the load rises in twenty steps to 1.05 times the capacity, stays there for a
# minute, and falls again (Section S5 of the paper). The measures cover the requests that arrive
# while the load is above 0.95 times the capacity.
#
#   experiments/slight-overload.sh [--policies ...] [--results DIR] [--seed N]
. "$(dirname "$0")/common.sh"
parse_common "$@"
check_pool
OUT=$RESULTS/slight-overload
run_scenario "$OUT/1.05x" "$(arrivals slight-1.05x --shape slow --factor 1.05 --step 60)"
report "$OUT/1.05x"
