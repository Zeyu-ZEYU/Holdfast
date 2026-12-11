# Copyright 2026 The Holdfast Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# What every experiment script shares: the pool, the arrival lists, and one run of one policy.
# The scripts source this file; experiments/README.md says how to use them.
set -u
HOLDFAST=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
[ -f "$HOLDFAST/experiments/pool.env" ] && . "$HOLDFAST/experiments/pool.env"

# The pool and where the runs go. Every value can be set in experiments/pool.env or the environment.
MODEL=${MODEL:-emulated}
REPLICAS=${REPLICAS:-127.0.0.1:8001}
SLOTS=${SLOTS:-32}
CAPACITY=${CAPACITY:-0}                 # requests per second that the pool completes when it is full
RATE_LIMIT=${RATE_LIMIT:-}              # requests per second for the whole pool; default: the capacity, rounded down
MEASUREMENT=${MEASUREMENT:-$HOLDFAST/run/measurement.json}
LENGTHS=${LENGTHS:-$HOLDFAST/loadgen/lengths/bailian.csv.gz}
SLOT_TIME_WINDOW=${SLOT_TIME_WINDOW:-}
TOKENIZE_URL=${TOKENIZE_URL:-http://${REPLICAS%%,*}/tokenize}
GATEWAY=${GATEWAY:-aibrix}              # aibrix: the gateway of deploy/aibrix; prototype: prototype/gateway.py
GATEWAY_URL=${GATEWAY_URL:-}            # a gateway that is already running; empty: start one per run
ENVOY_PORT=${ENVOY_PORT:-10080}
RESULTS=${RESULTS:-$HOLDFAST/results}
PROCESSES=${PROCESSES:-4}
SEED=${SEED:-1}
RUN_DIR=${RUN_DIR:-$HOLDFAST/run}
# The policies of one experiment, in the order in which the paper introduces them.
ALL_POLICIES="reject hold-all queue-length-cap arrival-check-2s arrival-check-30s controlled-delay holdfast"
POLICIES=${POLICIES:-$ALL_POLICIES}
# Settings added to the policy's own, as "--set NAME=VALUE" pairs. The ablation and the sensitivity
# experiments change one setting at a time with it.
SETTINGS_EXTRA=()

mkdir -p "$RUN_DIR"
ulimit -n "$(ulimit -Hn)" 2> /dev/null || true

replica_count() { echo "$REPLICAS" | tr ',' '\n' | grep -c .; }

# rate_limit is the rate limit of the pool in requests per second, and rate_per_replica what
# deploy/aibrix/start.sh takes.
rate_limit() { if [ -n "$RATE_LIMIT" ]; then echo "$RATE_LIMIT"; else python3 -c "print(int(float('$CAPACITY')))"; fi; }
rate_per_replica() { python3 -c "print(float($(rate_limit)) / $(replica_count))"; }

check_pool() {
  if [ "$(python3 -c "print(1 if float('$CAPACITY') > 0 else 0)")" != 1 ]; then
    echo "CAPACITY is not set: run experiments/calibrate.sh first, or set it in experiments/pool.env"
    exit 1
  fi
}

# arrivals NAME ARGS...   The arrival list of one scenario, written once and reused.
# It is $RESULTS/arrivals/NAME.csv; ARGS go to loadgen/make_arrivals.py.
arrivals() {
  local name=$1; shift
  local out=$RESULTS/arrivals/$name.csv
  mkdir -p "$RESULTS/arrivals"
  if [ -s "$out" ]; then
    python3 - "$out" "$LENGTHS" "$CAPACITY" "$SEED" <<'PY' || exit 1
import json, os, sys
csv_path, lengths, capacity, seed = sys.argv[1:5]
meta_path = csv_path.rsplit(".", 1)[0] + ".json"
if os.path.exists(meta_path):
    args = json.load(open(meta_path)).get("arguments") or {}
    same = (abs(float(args.get("capacity", 0)) - float(capacity)) <= 1e-6
            and os.path.abspath(args.get("lengths", "")) == os.path.abspath(lengths)
            and int(args.get("seed", 0)) == int(seed))
    if not same:
        print("%s was written for different pool settings (capacity %s, lengths %s, seed %s);"
              " use another --results directory or remove it" % (
                  csv_path, args.get("capacity"), args.get("lengths"), args.get("seed")),
              file=sys.stderr)
        raise SystemExit(1)
PY
  else
    python3 "$HOLDFAST/loadgen/make_arrivals.py" --out "$out" --lengths "$LENGTHS" --capacity "$CAPACITY" \
      --seed "$SEED" "$@" > /dev/null || exit 1
  fi
  echo "$out"
}

# run_case DIR POLICY ARRIVALS [client arguments...]
# One run: the gateway with the policy's settings, then the clients. The gateway's own logs end up
# in DIR beside the clients' records. A run that is already there is kept, so a script can be
# started again after it was interrupted.
run_case() {
  local dir=$1 policy=$2 arrivals=$3; shift 3
  if [ ! -s "$arrivals" ]; then
    echo "  $policy: no arrival list, see the error above"
    exit 1
  fi
  if [ -s "$dir/summary.json" ]; then
    echo "  $policy: already in $dir"
    return 0
  fi
  mkdir -p "$dir"
  local overload target=$GATEWAY_URL
  local extra=()
  if [ -n "$SLOT_TIME_WINDOW" ] && [ "$policy" != reject ]; then
    extra+=(--set "slotTimeWindowSeconds=$SLOT_TIME_WINDOW")
  fi
  [ ${#SETTINGS_EXTRA[@]} -gt 0 ] && extra+=("${SETTINGS_EXTRA[@]}")
  overload=$(python3 "$HOLDFAST/experiments/settings.py" "$policy" --rate "$(rate_limit)" \
    --measurement "$MEASUREMENT" --request-log "$dir/gateway-requests.jsonl" --state-log "$dir/gateway-state.jsonl" \
    ${extra[@]+"${extra[@]}"}) || exit 1
  if [ -z "$target" ]; then
    if [ "$GATEWAY" = prototype ]; then
      start_prototype "$dir" "$overload" || return 1
    else
      local start=("$HOLDFAST/deploy/aibrix/start.sh" --model "$MODEL" --replicas "$REPLICAS" --slots "$SLOTS"
                   --rate-per-replica "$(rate_per_replica)" --run "$RUN_DIR/aibrix")
      [ -n "$overload" ] && start+=(--overload "$overload")
      "${start[@]}" > "$dir/gateway.out" 2>&1 || { echo "  $policy: the gateway did not start, see $dir/gateway.out"; return 1; }
    fi
    target=http://127.0.0.1:$ENVOY_PORT/v1/completions
  fi
  echo "  $policy -> $dir"
  python3 "$HOLDFAST/loadgen/client.py" --arrivals "$arrivals" --target "$target" --tokenize "$TOKENIZE_URL" \
    --model "$MODEL" --out "$dir" --processes "$PROCESSES" --run-id "$(basename "$(dirname "$dir")")-$policy" \
    "$@" >> "$dir/gateway.out" 2>&1
  local status=$?
  [ -z "$GATEWAY_URL" ] && stop_gateway
  [ $status -eq 0 ] || { echo "  $policy: the clients stopped with status $status, see $dir/gateway.out"; return 1; }
  return 0
}

# start_prototype DIR OVERLOAD   The gateway of prototype/gateway.py, in the background.
start_prototype() {
  local dir=$1 overload=$2
  if (exec 3<> "/dev/tcp/127.0.0.1/$ENVOY_PORT") 2> /dev/null; then
    echo "  port $ENVOY_PORT is already in use: stop what is listening on it, or set ENVOY_PORT"
    return 1
  fi
  local args=(--listen "$ENVOY_PORT" --replicas "$REPLICAS" --slots "$SLOTS"
              --rate-per-replica "$(rate_per_replica)")
  [ -n "$overload" ] && args+=(--overload "$overload")
  setsid nohup python3 "$HOLDFAST/prototype/gateway.py" "${args[@]}" > "$dir/gateway.out" 2>&1 < /dev/null &
  local pid=$!
  echo $pid > "$RUN_DIR/prototype.pid"
  local i
  for i in $(seq 80); do
    kill -0 "$pid" 2> /dev/null || break
    (exec 3<> "/dev/tcp/127.0.0.1/$ENVOY_PORT") 2> /dev/null && return 0
    sleep 0.25
  done
  echo "  the prototype did not start, see $dir/gateway.out"
  return 1
}

stop_gateway() {
  if [ "$GATEWAY" = prototype ]; then
    [ -s "$RUN_DIR/prototype.pid" ] || return 0
    kill "$(cat "$RUN_DIR/prototype.pid")" 2> /dev/null
    local i
    for i in $(seq 40); do
      (exec 3<> "/dev/tcp/127.0.0.1/$ENVOY_PORT") 2> /dev/null || break
      sleep 0.25
    done
    rm -f "$RUN_DIR/prototype.pid"
  else
    "$HOLDFAST/deploy/aibrix/stop.sh" --run "$RUN_DIR/aibrix" > /dev/null 2>&1
  fi
}

# run_scenario DIR ARRIVALS [client arguments...]   Every policy of $POLICIES on one arrival list.
run_scenario() {
  local dir=$1 arrivals=$2; shift 2
  if [ ! -s "$arrivals" ]; then
    echo "no arrival list for $dir: see the error above"
    exit 1
  fi
  echo "$dir"
  local policy
  for policy in $POLICIES; do
    run_case "$dir/$policy" "$policy" "$arrivals" "$@" || true
  done
}

# report DIR [--window NAME]   The measures of every run under DIR, as one table.
report() {
  local dir=$1; shift
  local runs=()
  local run
  for run in "$dir"/*/; do
    [ -s "$run/requests.jsonl" ] && runs+=("$run")
  done
  [ ${#runs[@]} -gt 0 ] || return 0
  echo
  echo "$dir"
  python3 "$HOLDFAST/analysis/metrics.py" "${runs[@]}" --table "$@"
}

# parse_common takes the arguments that every experiment script accepts.
parse_common() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --policies) need_value "$@"; POLICIES=$2; POLICIES_GIVEN=1; shift 2;;
      --results) need_value "$@"; RESULTS=$2; shift 2;;
      --seed) need_value "$@"; SEED=$2; shift 2;;
      --help|-h) usage; exit 0;;
      *) echo "unknown argument $1"; exit 1;;
    esac
  done
}

need_value() {
  [ $# -ge 2 ] || { echo "$1 needs a value"; exit 1; }
}

# usage prints the comment block at the top of the script.
usage() {
  awk 'NR > 1 { if ($0 !~ /^#/) exit; sub(/^# ?/, ""); print }' "$0"
}

# fixed_policies announces the policies of an experiment that does not take
# --policies, so that the argument is not silently ignored.
fixed_policies() {
  POLICIES=$1
  [ -n "${POLICIES_GIVEN:-}" ] && echo "this experiment runs: $POLICIES"
  return 0
}
