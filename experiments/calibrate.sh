#!/bin/bash
# The capacity of the pool and its measurement file.
#
#   experiments/calibrate.sh --offer 80 [--seconds 240] [--out run/measurement.json]
#
# It offers more requests per second than the pool can complete, so that every slot stays occupied,
# and reads the result from the gateway's logs: the number of requests that the pool completes per
# second while it is full, and, per group of similar requests, the time for which its requests
# occupy a slot. Write the capacity it prints into experiments/pool.env as CAPACITY; the rate limit
# of the experiments is that number rounded down.
#
# While it runs, the gateway holds every request for up to ten minutes and the clients wait as long,
# so that nothing is rejected and no request ends before its response is complete.
. "$(dirname "$0")/common.sh"
OFFER=""; SECONDS_TOTAL=240; OUT=$MEASUREMENT
while [ $# -gt 0 ]; do
  case "$1" in
    --offer) OFFER=$2; shift 2;;
    --seconds) SECONDS_TOTAL=$2; shift 2;;
    --out) OUT=$2; shift 2;;
    --help|-h) usage; exit 0;;
    *) echo "unknown argument $1"; exit 1;;
  esac
done
[ -n "$OFFER" ] || { echo "--offer is required: the requests per second to send, above what the pool can complete"; exit 1; }

DIR=$RUN_DIR/calibration
rm -rf "$DIR"; mkdir -p "$DIR" "$(dirname "$OUT")"
LIST=$DIR/arrivals.csv
python3 "$HOLDFAST/loadgen/make_arrivals.py" --out "$LIST" --lengths "$LENGTHS" --capacity "$OFFER" \
  --shape flat --factor 1 --length "$SECONDS_TOTAL" --timeout 600 --timeout-nonstream 600 --seed "$SEED" || exit 1

OVERLOAD=$(python3 - "$DIR" <<'PY'
import json, sys
d = sys.argv[1]
print(json.dumps({"policy": "hold-all", "waitBoundSeconds": 600, "capacity": 1.0,
                  "requestLog": d + "/gateway-requests.jsonl", "stateLog": d + "/gateway-state.jsonl"}))
PY
)
if [ "$GATEWAY" = prototype ]; then
  RATE_LIMIT=0 start_prototype "$DIR" "$OVERLOAD" || exit 1
else
  "$HOLDFAST/deploy/aibrix/start.sh" --model "$MODEL" --replicas "$REPLICAS" --slots "$SLOTS" \
    --overload "$OVERLOAD" --run "$RUN_DIR/aibrix" || exit 1
fi
python3 "$HOLDFAST/loadgen/client.py" --arrivals "$LIST" --target "http://127.0.0.1:$ENVOY_PORT/v1/completions" \
  --tokenize "$TOKENIZE_URL" --model "$MODEL" --out "$DIR/clients" --processes "$PROCESSES" --run-id calibration \
  --retries 0 --tail 200
STATUS=$?
stop_gateway
[ $STATUS -eq 0 ] || { echo "the clients stopped with status $STATUS"; exit 1; }

echo
python3 "$HOLDFAST/analysis/calibration.py" --request-log "$DIR/gateway-requests.jsonl" \
  --state-log "$DIR/gateway-state.jsonl" --out "$OUT"
