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
"""prototype/overload.py against the reference cases.

    python3 prototype/test_reference.py

The cases are the files in aibrix/pkg/plugins/gateway/overload/testdata: for each one, the inputs of
a computation and the result that an implementation of this design must produce. The Go package
runs the same cases in its own tests, so this script checks that the two implementations and the
cases agree.

They cover the estimate of how long requests occupy their slots, the predicted dispatch times, both
arrival checks, the controller step by step, and whole pools: thirteen scenarios of one to three
thousand arrivals each, down to which replica took every request, when it was dispatched, and when
the controller changed the wait bound.
"""
import gzip
import heapq
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import overload  # noqa: E402

TESTDATA = os.path.join(HERE, "..", "aibrix", "pkg", "plugins", "gateway", "overload", "testdata")
TOLERANCE = 1e-9
FAILED = []


def check(name, condition, detail=""):
    print("%-4s %s%s" % ("ok" if condition else "FAIL", name, ("   [%s]" % detail) if detail and not condition else ""))
    if not condition:
        FAILED.append(name)


def load(name):
    path = os.path.join(TESTDATA, name)
    opener = gzip.open if name.endswith(".gz") else open
    with opener(path, "rt") as f:
        return json.load(f)


def close(a, b, tolerance=TOLERANCE):
    if a is None or b is None or math.isinf(a or 0) or math.isinf(b or 0):
        return (a is None or math.isinf(a)) == (b is None or math.isinf(b))
    return abs(a - b) <= tolerance * max(1.0, abs(a), abs(b))


def or_inf(value):
    """A number that the files write as null when it is infinite."""
    return math.inf if value is None else value


def group_of(stream, prompt_range):
    return prompt_range + (overload.NUM_RANGES if stream else 0)


def tokens_of(prompt_range):
    bounds = overload.PROMPT_BOUNDS
    return bounds[prompt_range] if prompt_range < len(bounds) else bounds[-1] + 1


def replica_keys(n):
    return ["replica-%d" % i for i in range(n)]


def engine_of(case, settings):
    """An engine in the state of a reference case."""
    settings = dict(settings)
    settings["capacity"] = case["capacity"]
    s = overload.complete(settings)
    engine = overload.Engine(s, {"slotTimes": case.get("measured") or {}}, None, 1)
    engine.first_of_equals = True
    engine.configure(overload.Limits(replica_keys(case["replicas"]), case["slots"], case["rate"]))
    for i, running in enumerate(case["running"]):
        engine.replicas[i].running = running
    for start, stream, prompt_range, slot in case["jobs"]:
        job = engine.forecast.dispatched(group_of(stream, prompt_range), start)
        if slot is not None:
            job.ended, job.slot = True, slot
            engine.forecast._release(job)
    for prompt_range, times in (case.get("first_token") or {}).items():
        for t in times:
            engine.forecast.first_token_after(int(prompt_range), t)
    for stream, prompt_range, seconds in (case.get("run_times") or []):
        engine.forecast.completed_after(group_of(stream, prompt_range), seconds)
    engine.forecast.refresh(case["now"])
    if case.get("rate_window"):
        end, count = case["rate_window"]
        engine.rate.open, engine.rate.end, engine.rate.count = True, end, int(count)
    return engine


def test_limit_window():
    bad = [c for c in load("limit_window.json") if list(overload.limit_window(c[0])) != [c[1], c[2]]]
    check("the rate limit as a count per window (%d cases)" % len(load("limit_window.json")), not bad, str(bad[:2]))


def test_survival():
    cases = load("survival.json.gz")
    grid = [0.5 * i for i in range(81)]
    bad = []
    for ci, case in enumerate(cases):
        weights = case["weights"] or [1.0] * len(case["seconds"])
        s = overload.Survival(list(zip(case["seconds"], case["freed"], weights)))
        if s.times != case["times"] or not all(close(a, b) for a, b in zip(s.share, case["share"])):
            bad.append((ci, "the estimate itself"))
            continue
        if not all(close(a, b) for a, b in zip(s.freed_by(grid), case["freed_by"])):
            bad.append((ci, "freed by"))
            continue
        beyond = 0
        for age, want in zip(case["ages"], case["freed_after"]):
            got, supported = s.freed_after(age, grid)
            beyond += 0 if supported else 1
            if not all(close(a, b) for a, b in zip(got, want)):
                bad.append((ci, "freed after an age of %g s" % age))
                break
        if beyond != case["beyond"]:
            bad.append((ci, "requests beyond every slot time on record"))
    check("how long requests occupy their slots (%d cases)" % len(cases), not bad, str(bad[:3]))


def test_dispatch_times():
    cases = load("dispatch_times.json.gz")
    bad = []
    for ci, case in enumerate(cases):
        engine = engine_of(case, {"policy": overload.POLICY_HOLDFAST})
        order = [group_of(stream, prompt_range) for stream, prompt_range in case["order"]]
        expected = engine.forecast.expected_freed(case["now"])
        if not all(close(a, b, 1e-8) for a, b in zip(expected, case["expected_freed"])):
            bad.append((ci, "the slots that the running requests are expected to free"))
            continue
        times = engine.forecast.dispatch_times(order, case["now"], engine.free_slots(), engine._rate_gate(case["now"]))
        if not all(close(a, or_inf(b)) for a, b in zip(times, case["dispatch_times"])):
            bad.append((ci, "the predicted dispatch times"))
    check("the predicted dispatch times (%d cases)" % len(cases), not bad, str(bad[:3]))


def request_of(case):
    """The arriving request of a case. Its group is what engine.arrive sets before the check."""
    r = case["request"]
    out = overload.Request(stream=r["stream"], prompt_tokens=tokens_of(r["range"]),
                           timeout=r["timeout"], stated=r["stated"])
    out.group = overload.group_of(out.stream, out.prompt_tokens)
    return out


def test_arrival_check():
    cases = load("arrival_check.json.gz")
    bad, admitted, stepped = [], 0, 0
    reasons = {"late": overload.REASON_LATE, "door": overload.REASON_WAIT, None: ""}
    for ci, case in enumerate(cases):
        engine = engine_of(case, {"policy": overload.POLICY_HOLDFAST, "timeoutHeader": "x-timeout-ms"})
        engine.wait_bound = case["wait_bound"]
        for stream, prompt_range, latest, urgency in case["held"]:
            held = overload.Request(stream=stream, prompt_tokens=tokens_of(prompt_range))
            held.group = group_of(stream, prompt_range)
            held.latest, held.urgency = latest, or_inf(urgency)
            engine.queue.append(held)
        r = request_of(case)
        position, why = engine.check_forecast(case["now"], r)
        want = reasons[case["reason"]]
        if why != want:
            bad.append((ci, "reason %r, want %r" % (why, want)))
            continue
        if case["position"] is not None and position != case["position"]:
            bad.append((ci, "position %d, want %d" % (position, case["position"])))
            continue
        if not (close(r.latest, case["latest"]) and close(r.slack, case["slack"])
                and close(r.urgency, or_inf(case["urgency"]))):
            bad.append((ci, "the latest dispatch time, the slack or the urgency"))
            continue
        if r.known != case["known"] or r.steps != case["steps"]:
            bad.append((ci, "known %s steps %d, want %s %d" % (r.known, r.steps, case["known"], case["steps"])))
            continue
        if want != overload.REASON_LATE and not close(r.predicted, or_inf(case["predicted_wait"])):
            bad.append((ci, "predicted wait %r, want %r" % (r.predicted, case["predicted_wait"])))
            continue
        admitted += 1 if not why else 0
        stepped += 1 if r.steps else 0
    check("the arrival check of Holdfast (%d cases, %d admitted, %d stepped back)" % (len(cases), admitted, stepped),
          not bad and admitted and stepped, str(bad[:3]))


def test_simple_check():
    cases = load("simple_check.json.gz")
    bad, admitted = [], 0
    reasons = {"late": overload.REASON_LATE, "door": overload.REASON_WAIT, None: ""}
    for ci, case in enumerate(cases):
        engine = engine_of(case, {"policy": overload.POLICY_ARRIVAL_CHECK, "waitBoundSeconds": case["wait_bound"],
                                  "timeoutHeader": "x-timeout-ms"})
        engine.freed_at = list(case["freed_at"])
        for _ in range(case["held"]):
            held = overload.Request(stream=True, prompt_tokens=tokens_of(0))
            held.group, held.latest = group_of(True, 0), case["now"] + 25
            engine.queue.append(held)
        r = request_of(case)
        _position, why = engine.check_simple(case["now"], r)
        want = reasons[case["reason"]]
        if why != want or (not why) != case["admitted"]:
            bad.append((ci, "reason %r, want %r" % (why, want)))
            continue
        if not (close(r.latest, case["latest"]) and close(r.slack, case["slack"])):
            bad.append((ci, "the latest dispatch time or the slack"))
            continue
        if want != overload.REASON_LATE and not close(r.predicted, or_inf(case["predicted_wait"])):
            bad.append((ci, "predicted wait %r, want %r" % (r.predicted, case["predicted_wait"])))
            continue
        admitted += 1 if not why else 0
    check("the simple arrival check (%d cases, %d admitted)" % (len(cases), admitted),
          not bad and 0 < admitted < len(cases), str(bad[:3]))


def test_controller():
    cases = load("controller.json.gz")
    names = {"": overload.NO_EVENT, "to_floor": overload.STARTED_LOWERING, "to_horizon": overload.RAISED}
    bad = []
    for ci, case in enumerate(cases):
        s = overload.complete({"policy": overload.POLICY_HOLDFAST, "waitingAllowanceSeconds": case["allowance"],
                               "loweringWorkSeconds": case["lowering_work"] or 3.0,
                               "lowerAtOnce": case["lower_at_once"],
                               "raiseWithoutEmptyQueue": case["raise_without_empty_queue"]})
        controller = overload.Controller(s, case["capacity"])
        arrivals, next_arrival, checks, events = case["arrivals"], 0, 0, 0
        for k, queue_wait in enumerate(case["queue_wait"]):
            now = k * 0.05
            while next_arrival < len(arrivals) and arrivals[next_arrival][0] <= now:
                controller.arrive(arrivals[next_arrival][0], arrivals[next_arrival][1])
                next_arrival += 1
            event = controller.step(now, queue_wait)
            if case["lower_at_once_at"] is not None and now == case["lower_at_once_at"]:
                if not controller.lowering or controller.at_once:
                    bad.append((ci, "the controller is not lowering gradually at %g s" % now))
                    break
                controller.at_once, controller.bound = True, controller.low
            if checks >= len(case["checks"]) or int(case["checks"][checks][0]) != k:
                if event:
                    bad.append((ci, "event %r at %g s, want none" % (event, now)))
                    break
                continue
            want = case["checks"][checks]
            checks += 1
            if event != names[want[1]]:
                bad.append((ci, "event %r at %g s, want %r" % (event, now, want[1])))
                break
            events += 1 if event else 0
            got = [controller.reference_wait, controller.area, controller.wait_bound(),
                   controller.unused, controller.load(now)]
            if not all(close(a, b, 1e-8) for a, b in zip(got, want[2:])):
                bad.append((ci, "the state at %g s: %s, want %s" % (now, got, want[2:])))
                break
        else:
            if not events or checks != len(case["checks"]):
                bad.append((ci, "%d events, %d of %d checks" % (events, checks, len(case["checks"]))))
    check("the wait-bound controller (%d sequences)" % len(cases), not bad, str(bad[:3]))


# -- whole pools ------------------------------------------------------------

ARRIVE, SWEEP, FIRST, END, GIVE_UP = range(5)

SCENARIO_SETTINGS = {
    "holdfast_two_overloads": {"policy": "holdfast", "timeoutHeader": "x-timeout-ms"},
    "holdfast_stated_timeouts": {"policy": "holdfast", "timeoutHeader": "x-timeout-ms"},
    "holdfast_unstated_urgent": {"policy": "holdfast", "timeoutHeader": "x-timeout-ms"},
    "holdfast_retries_no_rate_limit": {"policy": "holdfast", "timeoutHeader": "x-timeout-ms"},
    "holdfast_mixed": {"policy": "holdfast", "timeoutHeader": "x-timeout-ms"},
    "arrival_check_30": {"policy": "arrival-check", "waitBoundSeconds": 30},
    "arrival_check_2": {"policy": "arrival-check", "waitBoundSeconds": 2},
    "arrival_check_30_stated": {"policy": "arrival-check", "waitBoundSeconds": 30, "timeoutHeader": "x-timeout-ms"},
    "hold_all": {"policy": "hold-all", "waitBoundSeconds": 30},
    "queue_length_cap": {"policy": "queue-length-cap", "waitBoundSeconds": 30, "maxHeldRequests": 220},
    "controlled_delay": {"policy": "controlled-delay"},
    "deadline_order": {"policy": "deadline-order", "waitBoundSeconds": 30, "timeoutHeader": "x-timeout-ms"},
    "deadline_order_reject_late": {"policy": "deadline-order", "waitBoundSeconds": 30,
                                   "timeoutHeader": "x-timeout-ms", "rejectLate": True},
}
SCENARIO_REASONS = {"door": overload.REASON_WAIT, "late": overload.REASON_LATE, "full": overload.REASON_FULL,
                    "ttl": overload.REASON_WAIT_BOUND, "deadline": overload.REASON_TIMEOUT,
                    "infeasible": overload.REASON_LATE}


def run_scenario(case):
    """The arrivals of a scenario through an engine: what happened to each one, and what the
    controller did."""
    settings = dict(SCENARIO_SETTINGS[case["name"]])
    settings["capacity"] = case["capacity"]
    settings["slotTimeWindowSeconds"] = case["window"]
    if settings["policy"] == "holdfast":
        settings["loweringWorkSeconds"] = 1 / 0.3333
    s = overload.complete(settings)
    engine = overload.Engine(s, {"work": case["work"], "slotTimes": case["measured"]}, None, 1)
    engine.first_of_equals = True
    engine.configure(overload.Limits(replica_keys(case["replicas"]), case["slots"], case["rate"]))

    events, order = [], [0]

    def push(at, kind, i):
        order[0] += 1
        heapq.heappush(events, (at, order[0], kind, i))

    for i, a in enumerate(case["arrivals"]):
        push(a["t"], ARRIVE, i)
    k = 1
    while k * 0.05 <= case["horizon"]:
        push(k * 0.05, SWEEP, -1)
        k += 1

    requests = [None] * len(case["arrivals"])
    results = [{} for _ in case["arrivals"]]
    changes, counts = [], {}

    def settle(now):
        granted, expired = engine.drain()
        for r in granted:
            i = r.attempt
            engine.sent(now, r)
            results[i]["replica"] = int(r.replica.key.rsplit("-", 1)[1])
            results[i]["sent"] = now
            if r.stream:
                push(now + case["arrivals"][i]["first"], FIRST, i)
            push(now + case["arrivals"][i]["service"], END, i)
        for r in expired:
            i = r.attempt
            results[i].update(outcome=overload.OUTCOME_EXPIRED, reason=r.reason, left=now)
            requests[i] = None

    while events:
        now, _seq, kind, i = heapq.heappop(events)
        if kind == ARRIVE:
            a = case["arrivals"][i]
            # attempt carries the index of the arrival; first says whether it is a first attempt.
            r = overload.Request(id="q%d" % i, attempt=i, stream=a["stream"], prompt_tokens=a["prompt_tokens"])
            r.first = a["attempt"] == 0
            if a["stated"] and s["timeoutHeader"]:
                r.timeout, r.stated = a["timeout"], True
            else:
                r.timeout = s["streamTimeoutSeconds"] if a["stream"] else s["nonStreamTimeoutSeconds"]
            held = engine.arrive(now, r)
            if r.latest:
                results[i].update(latest=r.latest - now, predicted_wait=r.predicted, steps=r.steps)
            if not held:
                results[i].update(outcome=overload.OUTCOME_REJECTED, reason=r.reason, left=now)
            else:
                requests[i] = r
                push(now + a["gives_up"], GIVE_UP, i)
                engine.pump(now)
                settle(now)
        elif kind == SWEEP:
            engine.sweep(now)
            settle(now)
        elif kind == FIRST:
            r = requests[i]
            if r is not None and r.state == overload.STATE_RUNNING:
                engine.first_token_at(now, r)
        elif kind == END:
            r = requests[i]
            if r is not None and r.state == overload.STATE_RUNNING:
                engine.finish(now, r, overload.OUTCOME_OK)
                results[i].update(outcome=overload.OUTCOME_OK, left=now)
                requests[i] = None
                engine.pump(now)
                settle(now)
        elif kind == GIVE_UP:
            r = requests[i]
            if r is None:
                continue
            if r.state == overload.STATE_HELD:
                engine.cancel(now, r)
                results[i].update(outcome=overload.OUTCOME_GAVE_UP_HELD, left=now)
            elif r.state == overload.STATE_RUNNING and (not r.has_first or not r.stream):
                engine.finish(now, r, overload.OUTCOME_GAVE_UP_RUNNING)
                results[i].update(outcome=overload.OUTCOME_GAVE_UP_RUNNING, left=now)
            else:
                continue
            requests[i] = None
            engine.pump(now)
            settle(now)
        for name in (overload.STARTED_LOWERING, overload.RAISED, overload.LOWERED_AT_ONCE):
            if engine.counts.get(name, 0) != counts.get(name, 0):
                counts[name] = engine.counts.get(name, 0)
                changes.append([name, now])
    return results, changes


def test_scenarios():
    names = sorted(f[:-len(".json.gz")] for f in os.listdir(os.path.join(TESTDATA, "scenarios")))
    for name in names:
        case = load(os.path.join("scenarios", name + ".json.gz"))
        results, changes = run_scenario(case)
        bad = []
        for i, want in enumerate(case["results"]):
            got = results[i]
            if got.get("outcome") != want.get("outcome"):
                bad.append((i, "outcome %s, want %s" % (got.get("outcome"), want.get("outcome"))))
                break
            if want.get("reason") and got.get("reason") != SCENARIO_REASONS[want["reason"]]:
                bad.append((i, "reason %s, want %s" % (got.get("reason"), want["reason"])))
                break
            if (want.get("replica") is not None) != ("replica" in got) or (
                    want.get("replica") is not None and (want["replica"] != got["replica"]
                                                         or abs(want["sent"] - got["sent"]) > 2e-6)):
                bad.append((i, "replica %s at %s, want %s at %s" % (got.get("replica"), got.get("sent"),
                                                                    want.get("replica"), want.get("sent"))))
                break
            if abs(want["left"] - got["left"]) > 2e-6:
                bad.append((i, "left at %s, want %s" % (got["left"], want["left"])))
                break
            if want.get("latest") is not None:
                if abs(got["latest"] - want["latest"]) > 2e-6 or got.get("steps", 0) != want.get("steps", 0):
                    bad.append((i, "the latest dispatch time or the steps back"))
                    break
                if want.get("reason") != "late" and not close(or_inf(got["predicted_wait"]),
                                                              or_inf(want["predicted_wait"]), 2e-6):
                    bad.append((i, "predicted wait %s, want %s" % (got["predicted_wait"], want["predicted_wait"])))
                    break
        if not bad and len(changes) != len(case["events"]):
            bad.append((None, "the controller changed %s, want %s" % (changes, case["events"])))
        for got, want in zip(changes, case["events"]):
            if got[0] != want[0] or abs(got[1] - want[1]) > 2e-6:
                bad.append((None, "the controller changed %s, want %s" % (changes, case["events"])))
                break
        check("a pool of %d arrivals: %s" % (len(case["arrivals"]), name), not bad, str(bad[:2]))


def test_hints_and_caps():
    h = overload.HintTracker()
    ok = h.rejected("a", 0, 10, 1, 0.5) == 1000
    for i in range(39):
        h.rejected("other-%d" % i, 1, 10, 1, 0.5)
    ok = ok and h.rejected("a", 2, 10, 1, 0.0) == 3200
    # A retry of an earlier request refreshes only that request, not older entries behind it.
    h.rejected("a", 110, 10, 1, 0.5)
    ok = ok and h.rejected("z", 125, 10, 1, 0.5) == 1000 and len(h.at) == 2
    ok = ok and h.rejected("z", 235, 10, 1, 0.5) == 1000 and len(h.at) == 1

    # maxHeldRequests applies to any policy that holds requests, including deadline-order.
    s = overload.complete({"policy": overload.POLICY_DEADLINE_ORDER, "timeoutHeader": "x-timeout-ms",
                           "maxHeldRequests": 1, "capacity": 1.0})
    e = overload.Engine(s, None, None, 1)
    e.configure(overload.Limits(["replica-0"], 1, 1.0))
    first = overload.Request(stream=True, prompt_tokens=32, timeout=15.0, stated=True)
    ok = ok and e.arrive(0.0, first)
    e.pump(0.0)
    e.drain()
    second = overload.Request(stream=True, prompt_tokens=32, timeout=15.0, stated=True)
    third = overload.Request(stream=True, prompt_tokens=32, timeout=15.0, stated=True)
    ok = ok and e.arrive(0.1, second) and not e.arrive(0.2, third) and third.reason == overload.REASON_FULL
    check("retry hints and queue-length cap on any holding policy", ok)


def main():
    test_limit_window()
    test_survival()
    test_dispatch_times()
    test_arrival_check()
    test_simple_check()
    test_controller()
    test_hints_and_caps()
    test_scenarios()
    print()
    if FAILED:
        print("%d of the checks failed" % len(FAILED))
        raise SystemExit(1)
    print("every check passed")


if __name__ == "__main__":
    main()
