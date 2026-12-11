#!/bin/bash
# Holdfast in pools of different sizes, with emulated engines (Table S2 of the paper). Each pool
# runs at 1.5 times its own capacity, which scales with the number of replicas.
#
#   experiments/table4.sh [--sizes "4 16 64 256 1024"] [--results DIR]
#
# The pool of this experiment is emulated: the script starts engines/emulator.py itself, with the
# timing profile in ENGINE_PROFILE, and the capacity of the configured pool scales with the size.
. "$(dirname "$0")/common.sh"
SIZES="4 16 64 256"
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --sizes) SIZES=$2; shift 2;;
    *) ARGS+=("$1"); shift;;
  esac
done
parse_common ${ARGS[@]+"${ARGS[@]}"}
check_pool
OUT=$RESULTS/table4
BASE_SIZE=$(replica_count)
BASE_CAPACITY=$CAPACITY
PORT=${EMULATOR_PORT:-18001}
PROFILE=${ENGINE_PROFILE:-$HOLDFAST/engines/profiles/example.json}
fixed_policies holdfast

EMULATOR=""
stop_emulator() {
  [ -n "$EMULATOR" ] || return 0
  kill "$EMULATOR" 2> /dev/null
  wait "$EMULATOR" 2> /dev/null
  EMULATOR=""
}
trap stop_emulator EXIT

for size in $SIZES; do
  echo "a pool of $size replicas"
  LAST_PORT=$((PORT + size - 1))
  if (exec 3<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null || (exec 3<> "/dev/tcp/127.0.0.1/$LAST_PORT") 2> /dev/null; then
    echo "  ports $PORT..$LAST_PORT are already in use: stop what is listening on them, or set EMULATOR_PORT"
    exit 1
  fi
  python3 "$HOLDFAST/engines/emulator.py" --port "$PORT" --replicas "$size" --slots "$SLOTS" \
    --model "$MODEL" --profile "$PROFILE" --chunk-tokens 16 > "$RUN_DIR/emulator-$size.log" 2>&1 &
  EMULATOR=$!
  for _ in $(seq 60); do
    kill -0 "$EMULATOR" 2> /dev/null || break
    if (exec 3<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null && (exec 3<> "/dev/tcp/127.0.0.1/$LAST_PORT") 2> /dev/null; then
      break
    fi
    sleep 0.5
  done
  if ! kill -0 "$EMULATOR" 2> /dev/null || ! (exec 3<> "/dev/tcp/127.0.0.1/$LAST_PORT") 2> /dev/null; then
    echo "  the emulated replicas did not start, see $RUN_DIR/emulator-$size.log"
    exit 1
  fi
  REPLICAS=$(python3 -c "print(','.join('127.0.0.1:%d' % ($PORT + k) for k in range($size)))")
  TOKENIZE_URL=http://127.0.0.1:$PORT/tokenize
  CAPACITY=$(python3 -c "print($BASE_CAPACITY * $size / $BASE_SIZE)")
  RATE_LIMIT=""
  run_scenario "$OUT/$size-replicas-1min"  "$(arrivals "scale-$size-1min"  --shape overload --factor 1.5 --length 60)"
  run_scenario "$OUT/$size-replicas-15min" "$(arrivals "scale-$size-15min" --shape overload --factor 1.5 --length 900 --after 120)"
  stop_emulator
done

for d in "$OUT"/*/; do report "${d%/}"; done
echo
echo "the time that one arrival check takes:"
python3 "$HOLDFAST/analysis/overhead.py" "$OUT"/*/holdfast --table
