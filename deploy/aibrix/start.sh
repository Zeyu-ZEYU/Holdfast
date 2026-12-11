#!/bin/bash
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
# Start the AIBrix gateway in front of a pool, as three processes on this host and without Kubernetes:
# Redis, the gateway plugin (aibrix/, built by deploy/aibrix/build.sh) in standalone mode, and Envoy.
#
#   deploy/aibrix/start.sh --model NAME --replicas HOST:PORT,HOST:PORT,... --slots N --rate-per-replica R
#                          [--overload JSON | --overload-file FILE] [--run DIR]
#
#   --slots             the concurrency limit: requests that run on one replica at a time (requestsInflight)
#   --rate-per-replica  the rate limit per replica in requests per second (requestsPerSecondPerReplica); the
#                       gateway multiplies it by the number of replicas. Omit it for a pool without a rate limit.
#   --overload          the "overload" setting of the pool, for example '{"policy": "holdfast"}'. Without it,
#                       the gateway rejects a request as soon as either limit is reached.
#   --run               directory for the generated files, the process ids and the logs (default: ./run/aibrix)
#
# Requests then go to http://127.0.0.1:$ENVOY_PORT/v1/completions. Stop everything with deploy/aibrix/stop.sh.
#
# Environment (defaults in parentheses): ENVOY (envoy), REDIS_SERVER (redis-server), GATEWAY_PLUGIN
# (deploy/aibrix/bin/gateway-plugins), ENVOY_PORT (10080), ENVOY_HOST (127.0.0.1), ADMIN_PORT (19000),
# GRPC_PORT (50052), HTTP_PORT (18082), REDIS_PORT (16379), GATEWAY_CORES (4), ENVOY_CORES (4), LOG_LEVEL (2).
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MODEL=""; REPLICAS=""; SLOTS=""; RATE=""; OVERLOAD=""; RUN=./run/aibrix
while [ $# -gt 0 ]; do
  case "$1" in
    --model) MODEL=$2; shift 2;;
    --replicas) REPLICAS=$2; shift 2;;
    --slots) SLOTS=$2; shift 2;;
    --rate-per-replica) RATE=$2; shift 2;;
    --overload) OVERLOAD=$2; shift 2;;
    --overload-file) OVERLOAD=$(cat "$2"); shift 2;;
    --run) RUN=$2; shift 2;;
    *) echo "unknown argument $1"; exit 1;;
  esac
done
[ -n "$MODEL" ] && [ -n "$REPLICAS" ] && [ -n "$SLOTS" ] || { sed -n '16,22p' "${BASH_SOURCE[0]}"; exit 1; }
ENVOY=${ENVOY:-envoy}; REDIS_SERVER=${REDIS_SERVER:-redis-server}; GATEWAY_PLUGIN=${GATEWAY_PLUGIN:-$HERE/bin/gateway-plugins}
ENVOY_PORT=${ENVOY_PORT:-10080}; ENVOY_HOST=${ENVOY_HOST:-127.0.0.1}; ADMIN_PORT=${ADMIN_PORT:-19000}
GRPC_PORT=${GRPC_PORT:-50052}; HTTP_PORT=${HTTP_PORT:-18082}; REDIS_PORT=${REDIS_PORT:-16379}
[ -x "$GATEWAY_PLUGIN" ] || { echo "no gateway plugin at $GATEWAY_PLUGIN: run deploy/aibrix/build.sh"; exit 1; }
mkdir -p "$RUN"; RUN=$(cd "$RUN" && pwd)
RUN="$RUN" "$HERE/stop.sh" > /dev/null 2>&1
# Envoy and the gateway keep one socket or more per request that is held or running.
ulimit -n "$(ulimit -Hn)" 2> /dev/null

# The pool: its replicas, and the model's config profile with the two limits and the overload setting.
python3 - "$MODEL" "$REPLICAS" "$SLOTS" "$RATE" "$OVERLOAD" > "$RUN/endpoints.yaml" <<'EOF'
import json, sys
model, replicas, slots, rate, overload = sys.argv[1:6]
profile = {"routingStrategy": "least-request", "requestsInflight": int(slots)}
if rate:
    profile["requestsPerSecondPerReplica"] = float(rate)
if overload:
    profile["overload"] = json.loads(overload)
config = json.dumps({"defaultProfile": "default", "profiles": {"default": profile}})
print("models:")
print("  - name: %s" % json.dumps(model))
print("    engine: vllm")
print("    workers:")
for r in replicas.split(","):
    print("      - %s" % json.dumps(r))
print("    annotations:")
print("      model.aibrix.ai/config: %s" % json.dumps(config))
EOF
[ -s "$RUN/endpoints.yaml" ] || { echo "cannot write $RUN/endpoints.yaml: is --overload valid JSON?"; exit 1; }
sed -e "s/@ADMIN_PORT@/$ADMIN_PORT/g; s/@LISTEN_HOST@/$ENVOY_HOST/; s/@LISTEN_PORT@/$ENVOY_PORT/; s/@GRPC_PORT@/$GRPC_PORT/g" \
  "$HERE/envoy.yaml.template" > "$RUN/envoy.yaml"

wait_port() { for _ in $(seq 80); do (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null && return 0; sleep 0.25; done; return 1; }
# A port that something else holds would make the checks below pass against that other process.
free_port() {
  if (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; then
    echo "port $1 is already in use: stop what is listening on it, or move this one with $2"
    exit 1
  fi
}
free_port "$ENVOY_PORT" ENVOY_PORT
free_port "$GRPC_PORT" GRPC_PORT
free_port "$HTTP_PORT" HTTP_PORT
free_port "$REDIS_PORT" REDIS_PORT
free_port "$ADMIN_PORT" ADMIN_PORT

setsid nohup "$REDIS_SERVER" --port "$REDIS_PORT" --bind 127.0.0.1 --save "" --appendonly no > "$RUN/redis.log" 2>&1 < /dev/null &
echo $! > "$RUN/redis.pid"
wait_port "$REDIS_PORT" || { echo "redis did not start: $(tail -n 2 "$RUN/redis.log")"; exit 1; }

GOMAXPROCS=${GATEWAY_CORES:-4} REDIS_HOST=127.0.0.1 REDIS_PORT=$REDIS_PORT POD_NAME=gateway POD_NAMESPACE=standalone \
  AIBRIX_STATESYNC_ENABLED=false AIBRIX_PREFIX_CACHE_KV_EVENT_SYNC_ENABLED=false AIBRIX_PREFIX_CACHE_USE_REMOTE_TOKENIZER=false \
  setsid nohup "$GATEWAY_PLUGIN" --standalone --endpoints-config "$RUN/endpoints.yaml" \
  --grpc-bind-address "127.0.0.1:$GRPC_PORT" --http-bind-address "127.0.0.1:$HTTP_PORT" -v "${LOG_LEVEL:-2}" > "$RUN/gateway.log" 2>&1 < /dev/null &
echo $! > "$RUN/gateway.pid"
wait_port "$GRPC_PORT" || { echo "the gateway plugin did not start: $(tail -n 3 "$RUN/gateway.log")"; exit 1; }

# Envoy ends when its parent exits, so a small shell stays behind as its parent and waits for it.
rm -f "$RUN/envoy.pid"
setsid nohup bash -c "\"$ENVOY\" -c \"$RUN/envoy.yaml\" --log-level warn --concurrency ${ENVOY_CORES:-4} --disable-hot-restart & echo \$! > \"$RUN/envoy.pid\"; wait" > "$RUN/envoy.log" 2>&1 < /dev/null &
wait_port "$ENVOY_PORT" || { echo "envoy did not start: $(tail -n 3 "$RUN/envoy.log")"; exit 1; }

echo "gateway for $MODEL: $(grep -c '^      - ' "$RUN/endpoints.yaml") replicas, $SLOTS slots each${RATE:+, $RATE requests per second per replica}"
echo "requests: http://$ENVOY_HOST:$ENVOY_PORT/v1/completions    files and logs: $RUN"
