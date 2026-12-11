#!/usr/bin/env python3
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
"""The overload setting of a pool for one policy.

    python3 experiments/settings.py holdfast --rate 48 --measurement run/measurement.json \\
        --request-log run/gateway-requests.jsonl --state-log run/gateway-state.jsonl \\
        --set waitingAllowanceSeconds=30

It prints the JSON that deploy/aibrix/start.sh takes as --overload. The policies are those that the
experiments compare:

    reject              rejects a request as soon as either limit is reached. This is what the
                        gateway does without an overload setting, so the setting is empty.
    reject-with-hint    the same, with a retry hint on each rejection
    hold-all            holds every request and rejects it once it has waited 60 s
    queue-length-cap    holds an arriving request while fewer requests are held than the pool
                        dispatches in 29 s, and otherwise rejects it at once
    arrival-check-2s    the simple arrival check with a wait bound of 2 s
    arrival-check-30s   the same with a wait bound of 30 s
    controlled-delay    a new request may wait 30 s if the gateway queue was empty at some time
                        within the last 30 s, and 2 s otherwise; once a queue forms, the newest
                        request is dispatched first
    deadline-order      holds every request and dispatches the one with the earliest deadline
    holdfast            the arrival check of Holdfast with the wait-bound controller

--rate is the rate limit of the pool in requests per second; queue-length-cap derives its cap from
it. --set NAME=VALUE adds or replaces a setting, which is how the ablation and the sensitivity
experiments change one setting at a time.
"""
import argparse
import json
import sys

# The headers that the clients send (loadgen/client.py).
REQUEST_ID_HEADER = "x-client-request-id"
ATTEMPT_HEADER = "x-stainless-retry-count"
TIMEOUT_HEADER = "x-client-timeout-ms"

# The seconds of dispatch that the queue-length cap allows, as in the paper.
QUEUE_CAP_SECONDS = 29

POLICIES = {
    "reject": None,
    "reject-with-hint": {"policy": "reject-with-hint"},
    "hold-all": {"policy": "hold-all", "waitBoundSeconds": 60},
    "queue-length-cap": {"policy": "queue-length-cap"},
    "arrival-check-2s": {"policy": "arrival-check", "waitBoundSeconds": 2},
    "arrival-check-30s": {"policy": "arrival-check", "waitBoundSeconds": 30},
    "controlled-delay": {"policy": "controlled-delay"},
    "deadline-order": {"policy": "deadline-order", "waitBoundSeconds": 30},
    "holdfast": {"policy": "holdfast"},
}


def value_of(text):
    """A setting's value as JSON, or as a string when it is not JSON."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def settings(policy, rate=0.0, measurement="", request_log="", state_log="", overrides=()):
    if policy not in POLICIES:
        raise SystemExit("unknown policy %s; known: %s" % (policy, ", ".join(sorted(POLICIES))))
    base = POLICIES[policy]
    if base is None:
        return None
    out = dict(base)
    out["attemptHeader"] = ATTEMPT_HEADER
    out["requestIDHeader"] = REQUEST_ID_HEADER
    out["timeoutHeader"] = TIMEOUT_HEADER
    if policy == "queue-length-cap":
        if rate <= 0:
            raise SystemExit("queue-length-cap needs --rate, the rate limit of the pool")
        out["maxHeldRequests"] = max(1, int(round(QUEUE_CAP_SECONDS * rate)))
    if measurement:
        out["measurementFile"] = measurement
    if request_log:
        out["requestLog"] = request_log
    if state_log:
        out["stateLog"] = state_log
    for item in overrides:
        name, _, text = item.partition("=")
        out[name] = value_of(text)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("policy", help="one of: " + ", ".join(sorted(POLICIES)))
    ap.add_argument("--rate", type=float, default=0.0, help="rate limit of the pool, requests per second")
    ap.add_argument("--measurement", default="", help="measurement file of the pool")
    ap.add_argument("--request-log", default="")
    ap.add_argument("--state-log", default="")
    ap.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="add or replace one setting")
    a = ap.parse_args()
    out = settings(a.policy, a.rate, a.measurement, a.request_log, a.state_log, a.set)
    if out is None:
        if a.set:
            print("the policy reject takes no settings", file=sys.stderr)
            raise SystemExit(1)
        return
    print(json.dumps(out))


if __name__ == "__main__":
    main()
