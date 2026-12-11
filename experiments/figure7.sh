#!/bin/bash
# Overloads of set length and load: the share of requests served in short and in long overloads,
# and the mean time to first token by minute in a long one (Figure 7 of the paper).
#
#   experiments/figure7.sh [--policies "reject holdfast"] [--results DIR] [--seed N]
#
# It writes one run per scenario and policy under RESULTS/figure7 and prints the measures.
. "$(dirname "$0")/common.sh"
parse_common "$@"
check_pool
OUT=$RESULTS/figure7

# Short overloads. The last one is a second overload that begins 60 s after an overload of 150 s
# has ended, so its measures are taken over the phase overload2.
run_scenario "$OUT/short/1min-1.2x"  "$(arrivals short-1min-1.2x  --shape overload --factor 1.2 --length 60)"
run_scenario "$OUT/short/2min-1.2x"  "$(arrivals short-2min-1.2x  --shape overload --factor 1.2 --length 120)"
run_scenario "$OUT/short/1min-1.5x"  "$(arrivals short-1min-1.5x  --shape overload --factor 1.5 --length 60)"
run_scenario "$OUT/second"           "$(arrivals second-overload  --shape two --factor 1.5 --length 150 --gap 60 --length2 60)"

# Long overloads. The one at 3 times the capacity lasts 30 minutes instead of 15.
run_scenario "$OUT/long/15min-1.2x"  "$(arrivals long-15min-1.2x --shape overload --factor 1.2 --length 900 --after 180)"
run_scenario "$OUT/long/15min-1.5x"  "$(arrivals long-15min-1.5x --shape overload --factor 1.5 --length 900 --after 180)"
run_scenario "$OUT/long/30min-3x"    "$(arrivals long-30min-3x   --shape overload --factor 3.0 --length 1800 --after 180)"

for d in "$OUT"/short/*/ "$OUT"/long/*/; do report "${d%/}"; done
report "$OUT/second" --window overload2
echo
echo "the mean time to first token by minute of the 15-minute overload at 1.5 times the capacity:"
python3 "$HOLDFAST/analysis/metrics.py" "$OUT"/long/15min-1.5x/*/ --by-minute | grep -E '"run"|"minute"|"mean_ttft"'
