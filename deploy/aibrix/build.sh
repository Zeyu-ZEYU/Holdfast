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
# Build the AIBrix gateway plugin with Holdfast from aibrix/ as one static binary,
# deploy/aibrix/bin/gateway-plugins. Needs Go; the toolchain that aibrix/go.mod names is fetched if missing.
set -e
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
mkdir -p "$HERE/bin"
cd "$HERE/../../aibrix"
CGO_ENABLED=0 GOTOOLCHAIN=${GOTOOLCHAIN:-go1.22.6} go build -o "$HERE/bin/gateway-plugins" ./cmd/plugins/
echo "built $HERE/bin/gateway-plugins"
