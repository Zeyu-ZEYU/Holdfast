#!/bin/bash
# The three answers a gateway can give, and what a wait bound costs and buys (Figures 2 to 4 of the
# paper). It runs:
#
#   answers   one short overload through rejecting at once, rejecting with a retry hint, and
#             holding every request
#   lengths   overloads from one to fifteen minutes through a high wait bound and a low one, so
#             that the requests served and the waiting can be compared over the length
#   order     a short overload with half of the clients waiting 15 s and half 60 s, through the
#             arrival check and through deadline order
#
#   experiments/motivation.sh [--parts "answers lengths order"] [--results DIR] [--seed N]
. "$(dirname "$0")/common.sh"
PARTS="answers lengths order"
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --parts) PARTS=$2; shift 2;;
    *) ARGS+=("$1"); shift;;
  esac
done
parse_common ${ARGS[@]+"${ARGS[@]}"}
check_pool
OUT=$RESULTS/motivation
has() { case " $PARTS " in *" $1 "*) return 0;; *) return 1;; esac; }
[ -n "${POLICIES_GIVEN:-}" ] && echo "each part of this experiment runs its own policies"


if has answers; then
  POLICIES="reject reject-with-hint hold-all"   # the three answers
  run_scenario "$OUT/answers" "$(arrivals short-1min-1.5x --shape overload --factor 1.5 --length 60)"
  report "$OUT/answers"
fi

if has lengths; then
  POLICIES="arrival-check-30s arrival-check-2s"
  for minutes in 1 2 4 8 15; do
    run_scenario "$OUT/lengths/${minutes}min" \
      "$(arrivals "overload-${minutes}min-1.5x" --shape overload --factor 1.5 --length $((minutes * 60)) --after 180)"
  done
  for d in "$OUT"/lengths/*/; do report "${d%/}"; done
fi

if has order; then
  POLICIES="arrival-check-30s deadline-order"
  run_scenario "$OUT/order" \
    "$(arrivals stated-1min --shape overload --factor 1.5 --length 60 --timeouts 15:0.5,60:0.5 --state-timeouts)"
  report "$OUT/order"
fi
