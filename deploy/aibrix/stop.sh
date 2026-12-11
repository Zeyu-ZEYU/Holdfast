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
# Stop the processes that deploy/aibrix/start.sh started.   deploy/aibrix/stop.sh [--run DIR]
RUN=${RUN:-./run/aibrix}
[ "${1:-}" = "--run" ] && RUN=$2
for p in envoy gateway redis; do
  f="$RUN/$p.pid"
  [ -s "$f" ] || continue
  pid=$(cat "$f")
  kill "$pid" 2> /dev/null
  for _ in $(seq 40); do kill -0 "$pid" 2> /dev/null || break; sleep 0.25; done
  kill -9 "$pid" 2> /dev/null
  rm -f "$f"
  echo "$p stopped"
done
