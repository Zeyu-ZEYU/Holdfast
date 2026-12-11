#!/bin/bash
# Sensitivity: three settings of the controller, each with one value below its default and one
# above, on two experiments that they act on in opposite directions (Table 3 of the paper).
#
#   experiments/table3.sh [--results DIR] [--seed N]
. "$(dirname "$0")/common.sh"
parse_common "$@"
check_pool
OUT=$RESULTS/table3
fixed_policies holdfast

# The two experiments: an overload of 100 s with the minute after it, and a 15-minute overload.
ENDS=$(arrivals ends-after-100s --shape overload --factor 1.5 --length 100 --after 180)
LONG=$(arrivals long-15min-1.5x --shape overload --factor 1.5 --length 900 --after 180)

# value NAME SETTING=VALUE    One value of one setting, on both experiments.
value() {
  local name=$1 setting=$2
  SETTINGS_EXTRA=()
  [ -n "$setting" ] && SETTINGS_EXTRA=(--set "$setting")
  run_case "$OUT/100s-and-the-minute-after/$name" holdfast "$ENDS"
  run_case "$OUT/15min-overload/$name" holdfast "$LONG"
  SETTINGS_EXTRA=()
}

value default ""
# The waiting that an overload may cause before the wait bound is lowered: half and twice 60 s.
value allowance-30  waitingAllowanceSeconds=30
value allowance-120 waitingAllowanceSeconds=120
# The arriving work for which the wait bound falls by one second: the wait bound then falls 1.5
# times as fast, or 0.6 times as fast, as with the default of 3 s.
value work-2 loweringWorkSeconds=2
value work-5 loweringWorkSeconds=5
# The capacity that Holdfast uses, a fifth below and above the measured one.
value capacity-0.8 capacityFactor=0.8
value capacity-1.2 capacityFactor=1.2

report "$OUT/100s-and-the-minute-after" --window overload --plus 60
report "$OUT/15min-overload"
