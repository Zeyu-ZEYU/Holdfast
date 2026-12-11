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
"""Overload control: which requests a gateway holds, and for how long.

This is the engine of the standalone gateway in prototype/gateway.py. It is the same design as the
package aibrix/pkg/plugins/gateway/overload, written separately and in the same order, so that the
two can be compared case by case: the settings have the same names and the same defaults, and a
pool configured alike decides alike.

It is a state machine with no clock, no threads and no input or output: every method takes the
current time in seconds, and the caller serializes the calls. doc.go of the Go package describes
the design; the short version is

    the arrival check         predicts when every held request will be dispatched and holds an
                              arriving request only if its predicted wait fits the wait bound and
                              leaves time to serve it before its client's timeout
    the wait-bound controller sets the wait bound that the arrival check applies: high when an
                              overload begins, lowered once the overload has caused a set amount of
                              waiting, high again once it has ended
"""
import bisect
import json
import math
import random

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

# The policies that a pool can run.
POLICY_HOLDFAST = "holdfast"
POLICY_ARRIVAL_CHECK = "arrival-check"
POLICY_CONTROLLED_DELAY = "controlled-delay"
POLICY_HOLD_ALL = "hold-all"
POLICY_QUEUE_LENGTH_CAP = "queue-length-cap"
POLICY_DEADLINE_ORDER = "deadline-order"
POLICY_REJECT_WITH_HINT = "reject-with-hint"
POLICIES = (POLICY_HOLDFAST, POLICY_ARRIVAL_CHECK, POLICY_CONTROLLED_DELAY, POLICY_HOLD_ALL,
            POLICY_QUEUE_LENGTH_CAP, POLICY_DEADLINE_ORDER, POLICY_REJECT_WITH_HINT)

ESTIMATE_FORECAST, ESTIMATE_SIMPLE = "forecast", "simple"
ORDER_URGENCY, ORDER_FIFO = "urgency", "fifo"
RATE_LIMIT_ON_DISPATCH, RATE_LIMIT_ON_ARRIVAL = "dispatch", "arrival"

# Reasons for which a request is rejected, and the outcomes of an attempt. The gateway answers with
# the reason, and the request log records the outcome.
REASON_LATE, REASON_WAIT, REASON_FULL = "late", "wait", "full"
REASON_RATE, REASON_SLOTS = "rate", "slots"
REASON_WAIT_BOUND, REASON_TIMEOUT = "wait_bound", "timeout"
OUTCOME_OK, OUTCOME_REJECTED, OUTCOME_EXPIRED = "ok", "rejected", "expired"
OUTCOME_GAVE_UP_HELD, OUTCOME_GAVE_UP_RUNNING, OUTCOME_ERROR = "gave_up_held", "gave_up_running", "error"

# The defaults of the settings.
DEFAULTS = {
    "highWaitBoundSeconds": 30.0,
    "lowWaitBoundSeconds": 2.0,
    "waitBoundSeconds": 0.0,            # 0: the high wait bound
    "waitingAllowanceSeconds": 60.0,
    "streamTimeoutSeconds": 60.0,
    "nonStreamTimeoutSeconds": 120.0,
    "attemptHeader": "x-stainless-retry-count",
    "timeoutHeader": "",
    "requestIDHeader": "",
    "capacity": 0.0,                    # 0: the rate limit of the pool
    "capacityFactor": 1.0,
    "measurementFile": "",
    "slotTimeWindowSeconds": 90.0,
    "loadWindowSeconds": 5.0,
    "loweringWorkSeconds": 3.0,
    "giveUpShare": 0.1,
    "raiseRequests": 45.0,
    "estimate": "",                     # "": forecast, except for the simple arrival check
    "order": ORDER_URGENCY,
    "rateLimitOn": RATE_LIMIT_ON_DISPATCH,
    "fixedWaitBoundSeconds": 0.0,
    "lowerAfterSeconds": 0.0,
    "lowerAtOnce": False,
    "disableGiveUpRule": False,
    "raiseWithoutEmptyQueue": False,
    "maxHeldRequests": 0,                # the queue-length cap, for any policy that holds
    "rejectLate": False,
    "newestFirstAfterSeconds": 1.0,
    "hintFactor": 1.0,
    "requestLog": "",
    "stateLog": "",
}

# Constants that the design fixes.
MARGIN_SECONDS = 1.0                    # allowed for the error of each prediction
QUANTILE = 0.75                         # of the replica response times of recent similar requests
GRID_STEP_SECONDS = 0.5                 # the step in which dispatch times are predicted
GRID_BEYOND_SECONDS = 10.0              # how far beyond the longest wait bound they are predicted
FREED_SLOTS_MAX_AGE = 0.05              # how long the expected freed slots are reused
MEASUREMENT_WEIGHT = 20.0               # requests that the slot times measured in advance count as
OWN_GROUP_DISPATCHED, OWN_GROUP_FREED = 30, 10
ALL_GROUPS_FREED = 20
INITIAL_MEAN_SLOT_SECONDS = 15.0
RESPONSE_SAMPLES, RESPONSE_SAMPLES_ALL = 200, 600
RESPONSE_MIN_SAMPLES, RESPONSE_MIN_SAMPLES_ALL = 10, 20
MAX_STEPS_BACK = 3                      # steps back before an arriving request goes to the end
NO_WAIT = 1e-9
FREED_WINDOW_SECONDS = 60.0         # over which the slots freed are counted
HINT_MEMORY_SECONDS = 120.0


class SettingsError(Exception):
    pass


def complete(settings):
    """The settings of a pool with their defaults filled in, checked."""
    s = dict(DEFAULTS)
    for name, value in (settings or {}).items():
        if name not in DEFAULTS and name != "policy":
            raise SettingsError("unknown setting %s" % name)
        s[name] = value
    s["policy"] = (settings or {}).get("policy", "")
    if s["policy"] not in POLICIES:
        raise SettingsError("policy must be one of %s" % ", ".join(POLICIES))
    if not s["waitBoundSeconds"]:
        s["waitBoundSeconds"] = s["highWaitBoundSeconds"]
    if not s["estimate"]:
        s["estimate"] = ESTIMATE_SIMPLE if s["policy"] == POLICY_ARRIVAL_CHECK else ESTIMATE_FORECAST
    if s["estimate"] not in (ESTIMATE_FORECAST, ESTIMATE_SIMPLE):
        raise SettingsError("unknown estimate %s" % s["estimate"])
    if s["order"] not in (ORDER_URGENCY, ORDER_FIFO):
        raise SettingsError("unknown order %s" % s["order"])
    if s["rateLimitOn"] not in (RATE_LIMIT_ON_DISPATCH, RATE_LIMIT_ON_ARRIVAL):
        raise SettingsError("unknown rateLimitOn %s" % s["rateLimitOn"])
    if not 0 <= s["lowWaitBoundSeconds"] < s["highWaitBoundSeconds"]:
        raise SettingsError("need 0 <= lowWaitBoundSeconds < highWaitBoundSeconds")
    for name in ("waitBoundSeconds", "waitingAllowanceSeconds", "streamTimeoutSeconds",
                 "nonStreamTimeoutSeconds", "capacityFactor", "slotTimeWindowSeconds",
                 "loadWindowSeconds", "loweringWorkSeconds", "raiseRequests",
                 "newestFirstAfterSeconds", "hintFactor"):
        if not s[name] > 0 or math.isinf(s[name]):
            raise SettingsError("%s must be positive" % name)
    if min(s["capacity"], s["fixedWaitBoundSeconds"], s["lowerAfterSeconds"], s["maxHeldRequests"]) < 0:
        raise SettingsError("capacity, fixedWaitBoundSeconds, lowerAfterSeconds and maxHeldRequests"
                            " must not be negative")
    if not 0 < s["giveUpShare"] < 1:
        raise SettingsError("giveUpShare must lie between 0 and 1")
    if s["policy"] == POLICY_QUEUE_LENGTH_CAP and not s["maxHeldRequests"]:
        raise SettingsError("queue-length-cap needs maxHeldRequests")
    if s["policy"] == POLICY_DEADLINE_ORDER and not s["timeoutHeader"]:
        raise SettingsError("deadline-order needs timeoutHeader")
    if s["policy"] == POLICY_REJECT_WITH_HINT and not s["requestIDHeader"]:
        raise SettingsError("reject-with-hint needs requestIDHeader")
    return s


def holds(s):
    """Whether the policy keeps a gateway queue."""
    return s["policy"] != POLICY_REJECT_WITH_HINT


def max_wait_bound(s):
    if s["policy"] == POLICY_HOLDFAST:
        return s["fixedWaitBoundSeconds"] or s["highWaitBoundSeconds"]
    if s["policy"] == POLICY_CONTROLLED_DELAY:
        return s["highWaitBoundSeconds"]
    return s["waitBoundSeconds"]


def expiry_seconds(s):
    """The wait after which a held request is rejected."""
    if s["policy"] in (POLICY_HOLDFAST, POLICY_CONTROLLED_DELAY, POLICY_ARRIVAL_CHECK):
        return s["highWaitBoundSeconds"]
    return s["waitBoundSeconds"]


# ---------------------------------------------------------------------------
# Groups of similar requests
# ---------------------------------------------------------------------------

# A prompt of at most PROMPT_BOUNDS[i] tokens falls into range i, a longer one into the last range.
PROMPT_BOUNDS = (128, 256, 512, 1024, 2048, 4096, 8192)
NUM_RANGES = len(PROMPT_BOUNDS) + 1
NUM_GROUPS = 2 * NUM_RANGES


def range_of(prompt_tokens):
    for i, bound in enumerate(PROMPT_BOUNDS):
        if prompt_tokens <= bound:
            return i
    return len(PROMPT_BOUNDS)


def group_of(stream, prompt_tokens):
    """The group of a request: its type, streaming or not, and the range of its prompt length."""
    return range_of(prompt_tokens) + (NUM_RANGES if stream else 0)


def group_name(group):
    return "%s:%d" % ("stream" if group >= NUM_RANGES else "nonstream", group % NUM_RANGES)


def parse_group_name(name):
    kind, _, rest = name.partition(":")
    if not rest.isdigit() or not 0 <= int(rest) < NUM_RANGES or kind not in ("stream", "nonstream"):
        return None
    return int(rest) + (NUM_RANGES if kind == "stream" else 0)


def load_measurement(path):
    """What was measured in advance in a full pool: the work and the slot times of each group."""
    measurement = {"work": {}, "slotTimes": {}}
    if not path:
        return measurement
    with open(path) as f:
        measurement.update(json.load(f))
    for field in ("work", "slotTimes"):
        for name in measurement.get(field, {}):
            if name != "*" and parse_group_name(name) is None:
                raise SettingsError("measurement file %s: unknown group %s" % (path, name))
    return measurement


def work_of(measurement, group):
    work = (measurement or {}).get("work") or {}
    return work.get(group_name(group), work.get("*", 1.0))


# ---------------------------------------------------------------------------
# How long requests occupy their slots
# ---------------------------------------------------------------------------

class Survival:
    """The Kaplan-Meier estimate of the share of requests that still occupy their slots t seconds
    after their dispatch. It is a step function: share[i] holds until times[i]. It stays flat after
    the last time, so nothing is predicted beyond what was observed.

    An observation is (seconds, freed, weight): a request that freed its slot contributes the time
    for which it occupied it, and one that is still running the time it has run so far, with freed
    false. The estimate counts the running requests: such a request is known to occupy its slot for
    at least that long."""

    def __init__(self, observations):
        # By time; at equal times a freed slot counts before a running request.
        obs = sorted(observations, key=lambda o: (o[0], not o[1]))
        self.times = [o[0] for o in obs]
        self.share = [1.0] * (len(obs) + 1)
        self.ev_times = []
        self.ev_share = [1.0]
        at_risk = [0.0] * len(obs)
        total = 0.0
        for i in range(len(obs) - 1, -1, -1):
            total += obs[i][2]
            at_risk[i] = total
        current = 1.0
        for i, (seconds, freed, weight) in enumerate(obs):
            if freed:
                current *= 1 - weight / at_risk[i]
                if self.ev_times and self.ev_times[-1] == seconds:
                    self.ev_share[-1] = current
                else:
                    self.ev_times.append(seconds)
                    self.ev_share.append(current)
            self.share[i + 1] = current

    def index(self, t):
        return bisect.bisect_right(self.times, t)

    def at(self, t):
        return self.ev_share[bisect.bisect_right(self.ev_times, t)]

    def freed_by(self, grid):
        """For each time of the grid, the share of requests that freed their slots within it."""
        out, i, ev, sh = [], 0, self.ev_times, self.ev_share
        for g in grid:
            i = bisect.bisect_right(ev, g, i)
            out.append(1 - sh[i])
        return out

    def freed_after(self, age, grid):
        """For a request that has run for age seconds, the chance that it has freed its slot within
        each time of the grid from now. Returns (shares, supported): supported is false, and the
        shares are zero, when the request has run longer than every slot time on record."""
        ev, sh = self.ev_times, self.ev_share
        i = bisect.bisect_right(ev, age)
        base = sh[i]
        if not base > NO_WAIT:
            return [0.0] * len(grid), False
        out, prev_i, val = [], -1, 0.0
        for g in grid:
            i = bisect.bisect_right(ev, age + g, i)
            if i != prev_i:
                prev_i = i
                val = 1 - sh[i] / base
            out.append(val)
        return out, True


class Ring:
    """The most recent samples of a quantity."""

    def __init__(self, size):
        self.size, self.values, self.next = size, [], 0

    def add(self, value):
        if len(self.values) < self.size:
            self.values.append(value)
        else:
            self.values[self.next] = value
            self.next = (self.next + 1) % self.size


def quantile(values, q):
    """The element at index floor(q * n) of the sorted samples, without interpolation."""
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


class Job:
    """A request that the pool dispatched within the slot-time window. running is its index among
    the running jobs, or -1 once its slot is free."""
    __slots__ = ("group", "start", "slot", "ended", "void", "running", "row")

    def __init__(self, group, start, index):
        self.group, self.start, self.running = group, start, index
        self.slot, self.ended, self.void, self.row = 0.0, False, False, None


class Forecast:
    """How long requests occupy their slots, when held requests can be dispatched, and how long a
    replica takes to respond."""

    def __init__(self, max_bound, window, measurement):
        n = int(math.ceil((max(max_bound, 0.0) + GRID_BEYOND_SECONDS + 1e-9) / GRID_STEP_SECONDS))
        self.grid = [i * GRID_STEP_SECONDS for i in range(n)]
        self.window = window
        self.measured = {}
        self.measured_all = None
        for name, times in ((measurement or {}).get("slotTimes") or {}).items():
            if not times:
                continue
            if name == "*":
                self.measured_all = list(times)
            else:
                group = parse_group_name(name)
                if group is not None:
                    self.measured[group] = list(times)
        self.jobs = []                      # dispatched within the window, in the order of dispatch
        self.running = []                   # those that still occupy their slots
        self.own = [None] * NUM_GROUPS      # the estimate of each group, when it has its own
        self.own_freed = [None] * NUM_GROUPS
        self.all = None
        self.all_freed = [1 - math.exp(-g / INITIAL_MEAN_SLOT_SECONDS) for g in self.grid]
        self.freed = [self.all_freed] * NUM_GROUPS
        self.generation = 0
        self.sum = [0.0] * n
        self.sum_at, self.sum_generation, self.sum_valid = 0.0, -1, False
        self.pooled = self.beyond = 0
        self.first_token = [Ring(RESPONSE_SAMPLES) for _ in range(NUM_RANGES)]
        self.run_time = [Ring(RESPONSE_SAMPLES) for _ in range(NUM_GROUPS)]
        self.run_time_all = Ring(RESPONSE_SAMPLES_ALL)
        self.q_first = [None] * NUM_RANGES
        self.q_first_all = None
        self.q_run = [None] * NUM_GROUPS
        self.q_run_all = None

    # -- the requests that hold a slot --

    def dispatched(self, group, now):
        job = Job(group, now, len(self.running))
        self.jobs.append(job)
        self.running.append(job)
        if self.sum_valid:
            job.row = self.freed[group]
            for k, v in enumerate(job.row):
                self.sum[k] += v
        return job

    def ended(self, job, now):
        """The request freed its slot. A response that completes and a client that gives up both
        free it."""
        if job is None or job.ended:
            return
        job.ended, job.slot = True, max(1e-3, now - job.start)
        self._release(job)

    def withdraw(self, job):
        """A job recorded for a dispatch that did not take place; its time is not a slot time."""
        if job is None or job.ended:
            return
        job.ended, job.void = True, True
        self._release(job)

    def _release(self, job):
        last = len(self.running) - 1
        if 0 <= job.running <= last:
            moved = self.running[last]
            self.running[job.running] = moved
            moved.running = job.running
            self.running.pop()
        job.running = -1
        if self.sum_valid and job.row is not None:
            for k, v in enumerate(job.row):
                self.sum[k] = max(self.sum[k] - v, 0.0)
        job.row = None

    # -- what the running requests are expected to free --

    def expected_freed(self, now):
        """For each time of the grid, the expected number of slots that the running requests have
        freed by then. A request that has run for a seconds has freed its slot t seconds from now
        with the chance (F(a+t) - F(a)) / (1 - F(a)). Computed for all of them at most every 50 ms
        and after every refresh; in between, a dispatch adds its share and an end removes it."""
        if (self.sum_valid and self.sum_generation == self.generation
                and 0 <= now - self.sum_at < FREED_SLOTS_MAX_AGE):
            return self.sum
        total = [0.0] * len(self.grid)
        self.pooled = self.beyond = 0
        for job in self.running:
            estimate = self.own[job.group]
            if estimate is None:
                estimate, self.pooled = self.all, self.pooled + 1
            if estimate is None:
                job.row = self.all_freed
            else:
                job.row, supported = estimate.freed_after(now - job.start, self.grid)
                if not supported:
                    self.beyond += 1
            for k, v in enumerate(job.row):
                total[k] += v
        self.sum, self.sum_at, self.sum_generation, self.sum_valid = total, now, self.generation, True
        return self.sum

    def dispatch_times(self, order, now, free_slots, gate):
        """When requests of these groups, held in this order, are predicted to be dispatched, in
        seconds from now; infinity for a request that cannot be dispatched within the grid.

        At each time of the grid, the dispatches that free slots allow are the slots that are free
        now, plus the slots that the running requests are expected to have freed, plus the slots
        that the held requests ahead free after their own dispatch. With gate, a dispatch also needs
        the rate limit: what a window has left is lost when it ends, and the next window begins with
        the first dispatch after that."""
        n, q = len(self.grid), len(order)
        expected = list(self.expected_freed(now))
        out = [math.inf] * q
        end, has_end, allowed = (gate.end, gate.has_end, gate.allowed) if gate else (0.0, False, 0)
        done, previous = 0, 0
        for i in range(n):
            available = min(q, int(free_slots + expected[i] + 1e-9))
            j = available
            if gate:
                # The window ends between the previous time of the grid and this one while requests
                # that already have a slot wait for it: they are dispatched when it ends, and their
                # dispatch opens the next window.
                if has_end and i > 0 and self.grid[i - 1] < end <= self.grid[i] + 1e-9 and done < previous:
                    k = min(previous - done, gate.limit)
                    for x in range(done, done + k):
                        out[x] = end
                    self._add_dispatched(expected, i, order[done:done + k])
                    done += k
                    end, allowed = end + gate.length, gate.limit - k
                    if done >= q:
                        break
                if has_end and self.grid[i] >= end - 1e-9:
                    has_end, allowed = False, gate.limit
                j = min(j, done + allowed)
            previous = available
            if j <= done:
                continue
            if gate:
                if not has_end:
                    end, has_end = self.grid[i] + gate.length, True
                allowed -= j - done
            for x in range(done, j):
                out[x] = self.grid[i]
            self._add_dispatched(expected, i, order[done:j])
            done = j
            if done >= q:
                break
        return out

    def dispatch_time_last(self, prefix, now, free_slots, gate):
        """The predicted dispatch time, in seconds from now, of a request placed behind held
        requests of groups prefix; infinity if it cannot be dispatched within the grid."""
        n, q = len(self.grid), len(prefix) + 1
        expected = list(self.expected_freed(now))
        end, has_end, allowed = (gate.end, gate.has_end, gate.allowed) if gate else (0.0, False, 0)
        done, previous = 0, 0
        for i in range(n):
            available = min(q, int(free_slots + expected[i] + 1e-9))
            j = available
            if gate:
                if has_end and i > 0 and self.grid[i - 1] < end <= self.grid[i] + 1e-9 and done < previous:
                    k = min(previous - done, gate.limit)
                    if done + k >= q:
                        return end
                    self._add_dispatched(expected, i, prefix[done:done + k])
                    done += k
                    end, allowed = end + gate.length, gate.limit - k
                if has_end and self.grid[i] >= end - 1e-9:
                    has_end, allowed = False, gate.limit
                j = min(j, done + allowed)
            previous = available
            if j <= done:
                continue
            if gate:
                if not has_end:
                    end, has_end = self.grid[i] + gate.length, True
                allowed -= j - done
            if j >= q:
                return self.grid[i]
            self._add_dispatched(expected, i, prefix[done:j])
            done = j
        return math.inf

    def _add_dispatched(self, expected, i, groups):
        """The slots that requests of these groups free after their dispatch at the time i."""
        n = len(self.grid)
        if i + 1 >= n or not groups:
            return
        count = {}
        for group in groups:
            count[group] = count.get(group, 0) + 1
        for group, c in count.items():
            share = self.freed[group]
            for m in range(i + 1, n):
                expected[m] += c * share[m - i]

    # -- the replica response time --

    def first_token_after(self, prompt_range, seconds):
        self.first_token[prompt_range].add(seconds)

    def completed_after(self, group, seconds):
        self.run_time[group].add(seconds)
        self.run_time_all.add(seconds)

    def response_time(self, group):
        """The predicted time from the dispatch of a request of this group to the first token of a
        streaming response, or to the complete response of a non-streaming one, as a quantile over
        recent similar requests, or over all recent requests while the group has too few. Returns
        (seconds, known)."""
        if group >= NUM_RANGES:
            r = group % NUM_RANGES
            if self.q_first[r] is not None:
                return self.q_first[r], True
            return (self.q_first_all, True) if self.q_first_all is not None else (0.0, False)
        if self.q_run_all is None:
            return 0.0, False
        if self.q_run[group] is not None:
            return self.q_run[group], True
        return self.q_run_all, True

    # -- the estimates, refreshed once per second --

    def refresh(self, now):
        self.generation += 1
        self._refresh_response_times()
        cut = 0
        while cut < len(self.jobs) and now - self.jobs[cut].start > self.window:
            cut += 1
        if cut:
            del self.jobs[:cut]
        self._refresh_slot_times(now)
        for group in range(NUM_GROUPS):
            self.freed[group] = self.own_freed[group] if self.own[group] is not None else self.all_freed

    def _refresh_response_times(self):
        if len(self.run_time_all.values) >= RESPONSE_MIN_SAMPLES_ALL:
            self.q_run_all = quantile(self.run_time_all.values, QUANTILE)
        for group in range(NUM_GROUPS):
            values = self.run_time[group].values
            self.q_run[group] = quantile(values, QUANTILE) if len(values) >= RESPONSE_MIN_SAMPLES else None
        every = []
        for r in range(NUM_RANGES):
            values = self.first_token[r].values
            self.q_first[r] = quantile(values, QUANTILE) if len(values) >= RESPONSE_MIN_SAMPLES else None
            every += values
        if len(every) >= RESPONSE_MIN_SAMPLES_ALL:
            self.q_first_all = quantile(every, QUANTILE)

    def _refresh_slot_times(self, now):
        if not self.jobs and not self.measured and self.measured_all is None:
            return
        per_group, dispatched, freed = {}, [0] * NUM_GROUPS, [0] * NUM_GROUPS
        every, freed_all = [], 0
        for job in self.jobs:
            if job.void:
                continue
            observation = (job.slot, True, 1.0) if job.ended else (now - job.start, False, 1.0)
            if job.ended:
                freed[job.group] += 1
                freed_all += 1
            dispatched[job.group] += 1
            per_group.setdefault(job.group, []).append(observation)
            every.append(observation)
        for group in range(NUM_GROUPS):
            measured = self.measured.get(group)
            if measured is None and not (dispatched[group] >= OWN_GROUP_DISPATCHED
                                         and freed[group] >= OWN_GROUP_FREED):
                self.own[group], self.own_freed[group] = None, None
                continue
            self.own[group] = Survival(_with_measured(per_group.get(group, []), measured))
            self.own_freed[group] = self.own[group].freed_by(self.grid)
        if freed_all >= ALL_GROUPS_FREED or self.measured_all is not None:
            self.all = Survival(_with_measured(every, self.measured_all))
            self.all_freed = self.all.freed_by(self.grid)


def _with_measured(observations, measured):
    """The slot times measured in advance, added to the observed ones. Together they count as
    MEASUREMENT_WEIGHT requests."""
    if not measured:
        return observations
    weight = MEASUREMENT_WEIGHT / len(measured)
    return list(observations) + [(t, True, weight) for t in measured]


# ---------------------------------------------------------------------------
# The rate limit
# ---------------------------------------------------------------------------

RATE_EPSILON = 1e-9
MAX_RATE_WINDOW_SECONDS = 3600


def limit_window(rate):
    """The rate limit as the pair that a gateway enforces: limit requests per window of seconds. A
    rate of one request per second or more gives floor(rate) per second, a lower one gives one
    request per ceil(1/rate) seconds, and a rate of zero or less means no limit."""
    if rate <= 0:
        return 0, 0
    if rate >= 1:
        return int(math.floor(rate + RATE_EPSILON)), 1
    return 1, min(MAX_RATE_WINDOW_SECONDS, max(1, int(math.ceil(1 / rate - RATE_EPSILON))))


class RateGate:
    """The rate limit for a prediction, relative to now."""
    __slots__ = ("limit", "length", "end", "has_end", "allowed")

    def __init__(self, limit, length, end, has_end, allowed):
        self.limit, self.length, self.end, self.has_end, self.allowed = limit, length, end, has_end, allowed


class RateWindow:
    """Dispatches counted against the rate limit in fixed windows, where a window begins with the
    first request counted after the previous one has ended. The pool keeps this count itself because
    the predicted dispatch times need to know when the open window ends and what it still allows."""

    def __init__(self):
        self.limit, self.length = 0, 0.0
        self.open, self.end, self.count, self.id = False, 0.0, 0, 0

    def set(self, limit, window_seconds):
        self.limit, self.length = int(limit), float(window_seconds)

    def limited(self):
        return self.limit > 0

    def current(self, now):
        return self.open and now < self.end

    def room(self, now):
        return not self.limited() or not self.current(now) or self.count < self.limit

    def take(self, now):
        """Count one request. Returns (counted, opened); nothing is counted when the open window is
        used up."""
        if not self.limited():
            return True, False
        opened = False
        if not self.current(now):
            self.open, self.end, self.count = True, now + self.length, 0
            self.id += 1
            opened = True
        if self.count >= self.limit:
            return False, opened
        self.count += 1
        return True, opened

    def refund(self, now):
        if self.limited() and self.current(now) and self.count > 0:
            self.count -= 1

    def left(self, now):
        """Relative to now: when the open window ends and how many requests it still allows."""
        if self.current(now):
            return self.end - now, True, self.limit - self.count
        return 0.0, False, self.limit


# ---------------------------------------------------------------------------
# The wait-bound controller
# ---------------------------------------------------------------------------

NO_EVENT, STARTED_LOWERING, RAISED, LOWERED_AT_ONCE = "", "lower", "raise", "lower_at_once"


class Controller:
    """It sets the wait bound B that the arrival check applies, between the high and the low wait
    bound, and observes only the first attempts that arrive, the number of held requests, and the
    clients that give up.

    It keeps a reference wait w, an estimate of how long an arriving request would wait if the
    gateway held every request: w rises by the arriving work over the capacity and falls with time,
    between zero and the high wait bound. It keeps a waiting counter S for the waiting that the
    current overload has caused. Four rules follow.

      1. It starts to lower the wait bound when S reaches the waiting allowance, while the load is
         at least the capacity and w is at least twice the low wait bound.
      2. From then on the wait bound falls by one second for every loweringWork seconds of work
         that arrive, down to the low wait bound.
      3. While it lowers the wait bound, it sets it to the low wait bound at once if many clients
         give up while their requests are held (give_up, which the pool calls).
      4. It raises the wait bound when the arriving requests have left the capacity unused for the
         threshold h, and the wait in the gateway queue is at most h.
    """

    def __init__(self, s, capacity):
        self.capacity = capacity
        self.high, self.low = s["highWaitBoundSeconds"], s["lowWaitBoundSeconds"]
        self.allowance = s["waitingAllowanceSeconds"]
        self.load_window = s["loadWindowSeconds"]
        self.lowering_work = s["loweringWorkSeconds"]
        self.threshold = max(self.low, s["raiseRequests"] / capacity)
        self.lower_after = s["lowerAfterSeconds"]
        self.lower_at_once_setting = s["lowerAtOnce"]
        self.raise_without_empty_queue = s["raiseWithoutEmptyQueue"]
        self.lowering = False
        self.reference_wait = self.area = self.pending = 0.0
        self.recent, self.recent_sum = [], 0.0
        self.last, self.stepped = 0.0, False
        self.since = self.above_since = 0.0
        self.above = False
        self.unused = 0.0
        self.bound = self.high
        self.at_once = False

    def arrive(self, now, work):
        """The first attempt of a request, with its work. Every request counts once, whether the
        gateway holds or rejects it."""
        self.recent.append((now, work))
        self.recent_sum += work
        self.pending += work

    def load(self, now):
        """The work of the first attempts of the last loadWindow seconds, as a multiple of what the
        pool serves in that time: 1 is a load at the capacity."""
        i = 0
        while i < len(self.recent) and self.recent[i][0] <= now - self.load_window:
            self.recent_sum -= self.recent[i][1]
            i += 1
        if i:
            del self.recent[:i]
        return max(0.0, self.recent_sum) / (self.capacity * self.load_window)

    def wait_bound(self):
        if not self.lowering:
            return self.high
        if self.lower_at_once_setting or self.at_once:
            return self.low
        return self.bound

    def waiting_counter(self):
        return self.area / (self.high - self.low)

    def step(self, now, queue_wait):
        """One step. queue_wait is the wait in the gateway queue, the held requests over the
        capacity. Returns what changed."""
        dt = max(0.0, now - self.last) if self.stepped else 0.0
        self.last, self.stepped = now, True
        x, self.pending = self.pending, 0.0
        before = self.reference_wait
        self.reference_wait = min(self.high, max(0.0, self.reference_wait + x / self.capacity - dt))
        load = self.load(now)

        if not self.lowering:
            if self.reference_wait <= self.low:
                self.area, self.above = 0.0, False
                return NO_EVENT
            if not self.above:
                self.above_since, self.above = now, True
            if load >= 1:
                self.area += (self.reference_wait - self.low) * dt
            elif self.reference_wait < before and before > self.low:
                self.area *= (self.reference_wait - self.low) / (before - self.low)
            due = self.area >= self.allowance * (self.high - self.low)
            if self.lower_after > 0:
                due = now - self.above_since >= self.lower_after
            if due and load >= 1 and self.reference_wait >= 2 * self.low:
                self.lowering, self.since = True, now
                self.unused, self.bound, self.at_once = 0.0, self.high, False
                return STARTED_LOWERING
            return NO_EVENT

        self.bound = max(self.low, self.bound - x / (self.lowering_work * self.capacity))
        if now - self.since < self.load_window or load >= 1:
            self.unused = 0.0
            return NO_EVENT
        self.unused = max(0.0, self.unused + dt - x / self.capacity)
        if self.unused >= self.threshold and (self.raise_without_empty_queue or queue_wait <= self.threshold):
            self.lowering = self.above = False
            self.area = self.unused = 0.0
            self.reference_wait = min(self.high, max(0.0, queue_wait))
            return RAISED
        return NO_EVENT

    def give_up(self, gave_up, dispatched, share):
        """Rule 3: the attempts whose clients gave up while they were held, and the attempts that
        the pool dispatched, both over the last high-wait-bound seconds. The rule applies when the
        first number is at least the given share of both together and at least the number of
        requests that the pool serves in one second."""
        if not self.lowering or self.lower_at_once_setting or self.at_once:
            return False
        if gave_up < max(1.0, self.capacity) or gave_up < share * (gave_up + dispatched):
            return False
        self.at_once, self.bound = True, self.low
        return True


# ---------------------------------------------------------------------------
# Retry hints
# ---------------------------------------------------------------------------

class HintTracker:
    """The retry hint of the policy reject-with-hint: the time that the pool needs to serve the
    requests that were rejected recently and have not been dispatched since.

    at holds, for each request that waits to retry, when it was last rejected, and order holds the
    rejections as (id, time) in that order, oldest first. An id that is no longer in at, or whose
    time differs, is a stale entry of order."""

    def __init__(self):
        self.at = {}
        self.order = []

    def forget(self, now):
        """Drop the requests that were rejected longer ago than the memory, and the entries of
        order that a later rejection or a dispatch has replaced."""
        i = 0
        while i < len(self.order):
            request_id, rejected_at = self.order[i]
            t = self.at.get(request_id)
            if t is None or t != rejected_at:
                i += 1
                continue    # dispatched or rejected again since
            if now - t < HINT_MEMORY_SECONDS:
                break
            del self.at[request_id]
            i += 1
        if i:
            del self.order[:i]

    def rejected(self, request_id, now, capacity, factor, random_value):
        self.forget(now)
        self.at[request_id] = now
        self.order.append((request_id, now))
        return int(1000 * max(1.0, factor * len(self.at) / capacity) * (0.8 + 0.4 * random_value))

    def dispatched(self, request_id):
        self.at.pop(request_id, None)


# ---------------------------------------------------------------------------
# One pool
# ---------------------------------------------------------------------------

STATE_NEW, STATE_HELD, STATE_GRANTED, STATE_RUNNING, STATE_ENDED = range(5)


class Replica:
    __slots__ = ("key", "running", "blocked")

    def __init__(self, key):
        self.key, self.running, self.blocked = key, 0, 0.0


class Request:
    """One attempt, from its arrival to its end."""
    __slots__ = ("id", "attempt", "first", "stream", "prompt_tokens", "group", "timeout", "stated",
                 "arrived", "work", "bound", "latest", "urgency", "slack", "response", "known",
                 "predicted", "steps", "expiry", "check_seconds", "checked", "state", "replica",
                 "granted", "sent", "first_token", "has_first", "job", "reason", "rejected",
                 "window_id", "rate_counted", "counted", "rate_denied", "waiter")

    def __init__(self, id="", attempt=0, stream=True, prompt_tokens=0, timeout=0.0, stated=False):
        self.id, self.attempt, self.first = id, attempt, attempt == 0
        self.stream, self.prompt_tokens = stream, prompt_tokens
        self.timeout, self.stated = timeout, stated
        self.group = self.arrived = self.work = 0
        self.bound = self.latest = self.slack = self.response = self.predicted = 0.0
        self.urgency = math.inf
        self.known = False
        self.steps = 0
        self.expiry = 0.0
        self.check_seconds = 0.0
        self.checked = False
        self.state = STATE_NEW
        self.replica = None
        self.granted = self.sent = self.first_token = 0.0
        self.has_first = False
        self.job = None
        self.reason = ""
        self.rejected = False
        self.window_id = 0
        self.rate_counted = self.counted = self.rate_denied = False
        self.waiter = None


class Limits:
    """The limits of a pool as the gateway resolves them for a request."""

    def __init__(self, replicas, slots, rate=0.0):
        self.replicas, self.slots, self.rate = list(replicas), int(slots), float(rate)
        self.rate_limit, self.rate_window_seconds = limit_window(self.rate)


class Engine:
    """One pool as a state machine."""

    def __init__(self, settings, measurement=None, recorder=None, seed=1):
        self.s = settings
        self.measurement = measurement or {}
        self.capacity = 0.0
        self.slots = 0
        self.replicas, self.by_key = [], {}
        self.rate = RateWindow()
        self.gate = False
        self.queue = []                     # the held requests, in the order of dispatch
        self.forecast = Forecast(max_wait_bound(settings), settings["slotTimeWindowSeconds"], self.measurement)
        self.controller = None
        self.wait_bound = settings["fixedWaitBoundSeconds"] or settings["highWaitBoundSeconds"]
        self.last_empty = 0.0
        self.freed_at, self.gave_up_at, self.sent_at = [], [], []
        self.hints = HintTracker() if settings["policy"] == POLICY_REJECT_WITH_HINT else None
        self.granted, self.expired = [], []
        self.rate_wake = 0.0
        self.last_refresh = 0.0
        self.sent_interval = 0
        self.counts = {}
        self.recorder = recorder
        self.random = random.Random(seed)
        self.first_of_equals = False
        self.clock = lambda: 0.0            # for the time that an arrival check takes

    # -- the pool --

    def configure(self, limits):
        """The limits, which are resolved for every arriving request because the number of replicas,
        and with it the rate limit, can change."""
        self.slots = limits.slots
        self.rate.set(limits.rate_limit, limits.rate_window_seconds)
        self.gate = self.rate.limited() and holds(self.s) and self.s["rateLimitOn"] == RATE_LIMIT_ON_DISPATCH
        capacity = (self.s["capacity"] or limits.rate) * self.s["capacityFactor"]
        if capacity != self.capacity:
            self.capacity = capacity
            if capacity > 0 and self.s["policy"] == POLICY_HOLDFAST and not self.s["fixedWaitBoundSeconds"]:
                if self.controller is None:
                    self.controller = Controller(self.s, capacity)
                else:
                    self.controller.capacity = capacity
                    self.controller.threshold = max(self.s["lowWaitBoundSeconds"],
                                                    self.s["raiseRequests"] / capacity)
        if [r.key for r in self.replicas] != limits.replicas:
            self.replicas = [self.by_key.get(k) or Replica(k) for k in limits.replicas]
            by_key = {r.key: r for r in self.replicas}
            # A replica that is no longer routable keeps its entry while requests that this pool
            # dispatched still run on it. Their ends decrement that entry, and a replica that comes
            # back under the same key finds the count it left with rather than a count of zero.
            for key, replica in self.by_key.items():
                if key not in by_key and replica.running > 0:
                    by_key[key] = replica
            self.by_key = by_key

    def ready(self):
        return self.slots > 0 and self.replicas and self.capacity > 0

    def free_slots(self):
        return sum(self.slots - r.running for r in self.replicas if r.running < self.slots)

    def free_replica(self, now):
        """A replica with the fewest running requests, chosen at random among equals, or None if
        that replica has no free slot."""
        best, ties = None, 0
        for r in self.replicas:
            if r.blocked > now:
                continue
            if best is None or r.running < best.running:
                best, ties = r, 1
            elif r.running == best.running and not self.first_of_equals:
                ties += 1
                if self.random.randrange(ties) == 0:
                    best = r
        if best is None or best.running >= self.slots:
            return None
        return best

    # -- an arriving attempt --

    def arrive(self, now, r):
        """Returns True if the attempt is now held, and False, with r.reason set, if it is rejected
        at once."""
        s = self.s
        r.arrived, r.group = now, group_of(r.stream, r.prompt_tokens)
        r.work = work_of(self.measurement, r.group)
        if not self.queue:
            self.last_empty = now
        if r.first and self.controller is not None:
            self.controller.arrive(now, r.work)
        r.expiry = expiry_seconds(s)
        if s["policy"] == POLICY_CONTROLLED_DELAY and now - self.last_empty > s["highWaitBoundSeconds"]:
            r.expiry = s["lowWaitBoundSeconds"]
        if self.rate.limited() and s["rateLimitOn"] == RATE_LIMIT_ON_ARRIVAL:
            if r.rate_denied or not self.rate.take(now)[0]:
                return self._reject_on_arrival(now, r, REASON_RATE)
            r.counted = True
        if s["maxHeldRequests"] > 0 and len(self.queue) >= s["maxHeldRequests"]:
            return self._reject_on_arrival(now, r, REASON_FULL)
        position = len(self.queue)
        if s["policy"] in (POLICY_HOLDFAST, POLICY_ARRIVAL_CHECK):
            start = self.clock()
            if s["estimate"] == ESTIMATE_SIMPLE:
                position, why = self.check_simple(now, r)
            else:
                position, why = self.check_forecast(now, r)
            r.check_seconds = self.clock() - start
            r.checked = True
            if why:
                return self._reject_on_arrival(now, r, why)
        elif s["policy"] == POLICY_DEADLINE_ORDER:
            self._predict_response(r)
            if r.timeout <= 0:
                return self._reject_on_arrival(now, r, REASON_TIMEOUT)
            if s["rejectLate"] and r.known and r.response > r.timeout - MARGIN_SECONDS:
                return self._reject_on_arrival(now, r, REASON_LATE)
        r.state = STATE_HELD
        self.queue.insert(position, r)
        return True

    def _reject_on_arrival(self, now, r, why):
        if r.counted:
            self.rate.refund(now)
            r.counted = False
        r.reason, r.rejected, r.state = why, True, STATE_ENDED
        self.record(now, r, OUTCOME_REJECTED)
        return False

    # -- the arrival checks --

    def _predict_response(self, r):
        """The predicted replica response time of r, and its slack: the time left before its
        client's timeout, less that prediction and the margin for its error."""
        r.response, r.known = self.forecast.response_time(r.group)
        r.slack = r.timeout - r.response - MARGIN_SECONDS

    def arrival_bound(self):
        return self.wait_bound if self.s["policy"] == POLICY_HOLDFAST else self.s["waitBoundSeconds"]

    def _rate_gate(self, now):
        if not self.gate:
            return None
        end, has_end, allowed = self.rate.left(now)
        return RateGate(self.rate.limit, self.rate.length, end, has_end, allowed)

    def _accept(self, now, r, wait):
        """The two conditions, at the position whose predicted wait is given. The latest dispatch
        time is the last moment at which both hold; the predicted wait must end one second before
        it. A request that can be dispatched at once has no predicted wait and needs no margin."""
        r.predicted = wait
        return not (wait > NO_WAIT and now + wait > r.latest - MARGIN_SECONDS + 1e-6)

    def check_forecast(self, now, r):
        """The arrival check of Holdfast. Returns (position, "") or (0, reason).

        It predicts when every held request will be dispatched, with the arriving request at the
        position it would take. A request whose client stated a timeout is more urgent than another
        if it must be dispatched sooner to be served before that timeout. The arriving request is
        placed behind every held request that is at least as urgent; if that place would delay a
        held request beyond its latest dispatch time, it steps back behind the last such request and
        the check is repeated, and the third step takes it to the end of the queue. A request whose
        client stated no timeout is the least urgent and goes to the end, so the queue is in
        first-in-first-out order when no client states a timeout."""
        r.bound = self.arrival_bound()
        self._predict_response(r)
        r.urgency = (now + r.slack) if (r.stated and self.s["order"] == ORDER_URGENCY) else math.inf
        if r.known and r.slack < 0:
            r.latest = now
            return 0, REASON_LATE
        r.latest = now + max(0.0, min(r.bound, r.slack))

        tail = len(self.queue)
        position = 0
        for i in range(tail - 1, -1, -1):
            if self.queue[i].urgency <= r.urgency:
                position = i + 1
                break
        groups = [x.group for x in self.queue]
        gate, free = self._rate_gate(now), self.free_slots()
        if position >= tail:
            wait = self.forecast.dispatch_time_last(groups, now, free, gate)
            if not self._accept(now, r, wait):
                return 0, REASON_WAIT
            return tail, ""
        while True:
            if position >= tail:
                wait = self.forecast.dispatch_time_last(groups, now, free, gate)
                if not self._accept(now, r, wait):
                    return 0, REASON_WAIT
                return tail, ""
            order = groups[:position] + [r.group] + groups[position:]
            times = self.forecast.dispatch_times(order, now, free, gate)
            # The last held request behind the arriving one that would be dispatched less than the
            # margin before its latest dispatch time.
            last = -1
            for k in range(position, tail):
                if times[k + 1] > self.queue[k].latest - now - MARGIN_SECONDS:
                    last = k
            if last < 0:
                break
            r.steps += 1
            position = tail if r.steps >= MAX_STEPS_BACK else last + 1
        if not self._accept(now, r, times[position]):
            return 0, REASON_WAIT
        return position, ""

    def check_simple(self, now, r):
        """The simple arrival check: the wait of the arriving request at the end of the queue is the
        held requests plus one, less the free slots, divided by the rate at which slots were freed in
        the last minute, or by the rate limit if that is lower."""
        r.bound = self.arrival_bound()
        self._predict_response(r)
        r.urgency = math.inf
        if r.known and r.slack < 0:
            r.latest = now
            return 0, REASON_LATE
        r.latest = now + max(0.0, min(r.bound, r.slack))
        position = len(self.queue)
        if not self._accept(now, r, self.simple_wait(now, position)):
            return 0, REASON_WAIT
        return position, ""

    def simple_wait(self, now, position):
        rate, free = self.freed_rate(now), self.free_slots()
        if self.gate:
            _end, _has_end, allowed = self.rate.left(now)
            rate = min(rate, self.rate.limit / self.rate.length)
            free = min(free, allowed)
        ahead = position + 1 - free
        return 0.0 if ahead <= 0 else ahead / rate

    def freed_rate(self, now):
        """Slots freed per second over the last minute, between 0.25 and 1.1 times the capacity."""
        self.freed_at = _drop_before(self.freed_at, now - FREED_WINDOW_SECONDS)
        return min(max(len(self.freed_at) / FREED_WINDOW_SECONDS, 0.25 * self.capacity),
                   1.1 * self.capacity)

    # -- dispatch, expiry, the end of a request --

    def next_request(self, now):
        """The position of the held request that gets the next free slot."""
        policy = self.s["policy"]
        if policy == POLICY_CONTROLLED_DELAY:
            if now - self.queue[0].arrived > self.s["newestFirstAfterSeconds"]:
                return len(self.queue) - 1
        elif policy == POLICY_DEADLINE_ORDER:
            best, best_end = 0, math.inf
            for i, r in enumerate(self.queue):
                end = r.arrived + min(r.expiry, r.timeout)
                if end < best_end:
                    best, best_end = i, end
            return best
        return 0

    def overdue(self, now, r):
        """Why a held request may not wait any longer, or ""."""
        waited = now - r.arrived
        if waited > r.expiry:
            return REASON_WAIT_BOUND
        if waited >= r.timeout:
            return REASON_TIMEOUT
        if self.s["policy"] == POLICY_DEADLINE_ORDER and self.s["rejectLate"]:
            m, known = self.forecast.response_time(r.group)
            if known and waited + m > r.timeout - MARGIN_SECONDS:
                return REASON_LATE
        return ""

    def pump(self, now):
        """Dispatch held requests while a replica has a free slot and the rate limit allows it."""
        self.rate_wake = 0.0
        while self.queue:
            replica = self.free_replica(now)
            if replica is None:
                return
            if self.gate and not self.rate.room(now):
                self.rate_wake = self.rate.end
                return
            r = self.queue.pop(self.next_request(now))
            if not self.queue:
                self.last_empty = now
            why = self.overdue(now, r)
            if why:
                self.expire(now, r, why)
                continue
            r.rate_counted = self.gate
            if self.gate:
                self.rate.take(now)
                r.window_id = self.rate.id
            replica.running += 1
            r.replica, r.granted, r.state = replica, now, STATE_GRANTED
            r.job = self.forecast.dispatched(r.group, now)
            self.sent_at.append(now)
            self.sent_interval += 1
            self.granted.append(r)

    def expire(self, now, r, why):
        r.reason, r.rejected, r.state = why, True, STATE_ENDED
        self.record(now, r, OUTCOME_EXPIRED)
        self.expired.append(r)

    def sweep(self, now):
        """Reject the held requests that are overdue, dispatch what can be dispatched, advance the
        controller. The gateway calls it every 50 ms."""
        if not self.queue:
            self.last_empty = now
        # What is older than these windows is of no further use to any policy.
        self.freed_at = _drop_before(self.freed_at, now - FREED_WINDOW_SECONDS)
        self.gave_up_at = _drop_before(self.gave_up_at, now - self.s["highWaitBoundSeconds"])
        self.sent_at = _drop_before(self.sent_at, now - self.s["highWaitBoundSeconds"])
        i = 0
        while i < len(self.queue):
            why = self.overdue(now, self.queue[i])
            if why:
                self.expire(now, self.queue.pop(i), why)
                continue
            i += 1
        self.pump(now)
        self.control(now)
        if now - self.last_refresh >= 1.0:
            self.forecast.refresh(now)
            self.record_state(now)
            self.last_refresh = now

    def control(self, now):
        if self.controller is None or self.capacity <= 0:
            return
        event = self.controller.step(now, len(self.queue) / self.capacity)
        if event:
            self.record_event(now, event, 0, 0)
        if not self.s["disableGiveUpRule"] and self.controller.lowering:
            window = self.s["highWaitBoundSeconds"]
            self.gave_up_at = _drop_before(self.gave_up_at, now - window)
            self.sent_at = _drop_before(self.sent_at, now - window)
            if self.controller.give_up(len(self.gave_up_at), len(self.sent_at), self.s["giveUpShare"]):
                self.record_event(now, LOWERED_AT_ONCE, len(self.gave_up_at), len(self.sent_at))
        self.wait_bound = self.controller.wait_bound()

    def sent(self, now, r):
        """A granted request is on its way to its replica."""
        r.sent, r.state = now, STATE_RUNNING

    def requeue(self, now, r, rate_used_up, retry_at):
        """A granted request goes back to the head of the queue because one of the gateway's
        counters did not allow its dispatch."""
        if r.state != STATE_GRANTED:
            return
        self.undo_grant(r)
        if rate_used_up:
            if self.rate.current(now) and self.rate.id == r.window_id:
                self.rate.count = self.rate.limit
                self.rate.end = min(self.rate.end, retry_at)
        else:
            if r.rate_counted and self.rate.id == r.window_id:
                self.rate.refund(now)
            r.replica.blocked = retry_at
        r.replica, r.job, r.state = None, None, STATE_HELD
        self.queue.insert(0, r)

    def undo_grant(self, r):
        """Take back what the dispatch of a granted request recorded: its slot, the slot time that
        it would have begun, and its place among the recent dispatches. The request keeps its
        replica and its job until the caller has decided what becomes of it."""
        r.replica.running -= 1
        self.forecast.withdraw(r.job)
        for i in range(len(self.sent_at) - 1, -1, -1):
            if self.sent_at[i] == r.granted:
                del self.sent_at[i]
                break
        if self.sent_interval > 0:
            self.sent_interval -= 1

    def first_token_at(self, now, r):
        if r.has_first or r.state != STATE_RUNNING:
            return
        r.first_token, r.has_first = now, True
        if r.stream:
            self.forecast.first_token_after(r.group % NUM_RANGES, now - r.sent)

    def finish(self, now, r, outcome):
        """The end of a dispatched request; its slot is free again."""
        if r.state not in (STATE_RUNNING, STATE_GRANTED):
            return
        if r.state == STATE_GRANTED:
            r.sent = now
        r.replica.running -= 1
        self.freed_at.append(now)
        self.forecast.ended(r.job, now)
        if outcome == OUTCOME_OK:
            self.forecast.completed_after(r.group, now - r.sent)
        r.state = STATE_ENDED
        self.record(now, r, outcome)

    def cancel(self, now, r):
        """A client that gave up before its request was sent to a replica."""
        if r.state == STATE_HELD:
            if r in self.queue:
                self.queue.remove(r)
            self.gave_up_at.append(now)
            r.state = STATE_ENDED
            self.record(now, r, OUTCOME_GAVE_UP_HELD)
        elif r.state == STATE_GRANTED:
            # The request never reached its replica, so the time for which it held the slot is not
            # a slot time and does not count as one.
            self.undo_grant(r)
            if r.rate_counted and self.rate.id == r.window_id:
                self.rate.refund(now)
            r.replica, r.job, r.state = None, None, STATE_ENDED
            self.gave_up_at.append(now)
            self.record(now, r, OUTCOME_GAVE_UP_HELD)

    def drain(self):
        """The requests that were granted a slot or rejected since the last call."""
        granted, expired = self.granted, self.expired
        self.granted, self.expired = [], []
        return granted, expired

    # -- the records --

    def record(self, now, r, outcome):
        self.counts[outcome] = self.counts.get(outcome, 0) + 1
        if self.recorder is not None:
            self.recorder.request(self, now, r, outcome)

    def record_state(self, now):
        sent, self.sent_interval = self.sent_interval, 0
        if self.recorder is not None:
            self.recorder.state(self, now, sent)

    def record_event(self, now, event, gave_up, sent):
        self.counts[event] = self.counts.get(event, 0) + 1
        if self.recorder is not None:
            self.recorder.event(self, now, event, gave_up, sent)


def _drop_before(times, oldest):
    i = 0
    while i < len(times) and times[i] < oldest:
        i += 1
    return times[i:]
