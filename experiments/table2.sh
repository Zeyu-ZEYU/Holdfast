#!/bin/bash
# Ablation: every row changes Holdfast in one way and reports the experiment in which that change
# matters (Table 2 of the paper). Each row runs Holdfast and the changed version on the same
# arrival list.
#
#   experiments/table2.sh [--rows "fixed-30s fixed-2s"] [--results DIR] [--seed N]
. "$(dirname "$0")/common.sh"
ROWS=""
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --rows) ROWS=$2; shift 2;;
    *) ARGS+=("$1"); shift;;
  esac
done
parse_common ${ARGS[@]+"${ARGS[@]}"}
check_pool
OUT=$RESULTS/table2
fixed_policies holdfast
ALL_ROWS="fixed-30s fixed-2s lower-after-fixed-time lower-at-once no-give-up-rule raise-early simple-estimate fifo-order rate-limit-on-arrival"
ROWS=${ROWS:-$ALL_ROWS}

# row NAME ARRIVALS SETTING...   Holdfast and the changed version on one arrival list.
row() {
  local name=$1 list=$2; shift 2
  case " $ROWS " in *" $name "*) ;; *) return 0;; esac
  SETTINGS_EXTRA=()
  run_case "$OUT/$name/holdfast" holdfast "$list"
  local s
  for s in "$@"; do SETTINGS_EXTRA+=(--set "$s"); done
  run_case "$OUT/$name/changed" holdfast "$list"
  SETTINGS_EXTRA=()
}

MIX="--timeouts 15:0.5,60:0.5"
LONG=$(arrivals long-15min-1.5x --shape overload --factor 1.5 --length 900 --after 180)
SHORT=$(arrivals short-1min-1.5x --shape overload --factor 1.5 --length 60)
MILD=$(arrivals mild-2min-1.2x --shape overload --factor 1.2 --length 120)
ENDS=$(arrivals ends-after-100s --shape overload --factor 1.5 --length 100 --after 180)
DIP=$(arrivals dip-10s --shape two --factor 1.5 --length 150 --gap 10 --length2 120)
UNSTATED=$(arrivals unstated-5min --shape overload --factor 1.5 --length 300 $MIX)
STATED=$(arrivals stated-1min --shape overload --factor 1.5 --length 60 $MIX --state-timeouts)

# A wait bound that does not change, high and low: the mean TTFT of a long overload, and the
# requests served in a short one.
row fixed-30s "$LONG"  fixedWaitBoundSeconds=30
row fixed-2s  "$SHORT" fixedWaitBoundSeconds=2
# The controller lowers the wait bound after a fixed time instead of after a set amount of waiting,
# and in one step instead of gradually.
row lower-after-fixed-time "$MILD" lowerAfterSeconds=87
row lower-at-once          "$ENDS" lowerAtOnce=true
# Without the rule for clients that give up, and raising the wait bound without waiting for the
# gateway queue to empty.
row no-give-up-rule   "$UNSTATED" disableGiveUpRule=true
row raise-early       "$DIP"      raiseWithoutEmptyQueue=true
# The arrival check: the simple estimate of the wait, first-in-first-out order, and the rate limit
# enforced when a request arrives instead of when it is dispatched.
row simple-estimate       "$SHORT"  estimate=simple
row rate-limit-on-arrival "$SHORT"  rateLimitOn=arrival
row fifo-order            "$STATED" order=fifo

# Each row is read over the window of its own experiment.
report "$OUT/fixed-30s"
report "$OUT/fixed-2s"
report "$OUT/lower-after-fixed-time"
report "$OUT/lower-at-once" --window after --limit 60
report "$OUT/no-give-up-rule"
report "$OUT/raise-early" --window overload2
report "$OUT/simple-estimate"
report "$OUT/fifo-order"
report "$OUT/rate-limit-on-arrival"
