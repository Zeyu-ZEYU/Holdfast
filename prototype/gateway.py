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
"""A gateway in front of a pool of replicas, with the overload control of prototype/overload.py.

    python3 prototype/gateway.py --listen 10080 --replicas 127.0.0.1:8001,127.0.0.1:8002 \\
        --slots 32 --rate-per-replica 3.0 --overload '{"policy": "holdfast"}'

It is one process and needs nothing else: no proxy, no Redis, no Kubernetes. It takes the same
arguments and the same overload settings as deploy/aibrix/start.sh, and writes the same two logs,
so that a run against it and a run against the gateway of AIBrix can be read with the same scripts.

What it does with a request:

  * It enforces the two limits of the pool where the gateway of AIBrix enforces them. Without an
    overload setting, a request is rejected as soon as either limit is reached. With one, the
    request goes to the pool: it is dispatched at once, held in the gateway queue, or rejected, as
    the policy decides, and the limits are enforced when a held request is dispatched.
  * A held request keeps its connection open and its client waiting; nothing is sent to it until
    its request is dispatched or rejected.
  * It dispatches to the replica with the fewest running requests, chosen at random among equals.
  * A client that closes its connection takes its request out of the queue, or, if the request is
    already running, the gateway closes the connection to the replica, which ends it there.

The prompt length of a request is the number of words of its prompt, which is what the requests of
loadgen/client.py are built from: one word per token. --prompt-tokens-header names a request header
to take it from instead.

The policy's own settings are the JSON of --overload, and
aibrix/pkg/plugins/gateway/overload/settings.go documents every field. requestLog and stateLog in
it name the two files that the gateway writes.
"""
import argparse
import asyncio
import json
import os
import random
import sys
import time

import aiohttp
from aiohttp import web

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import overload  # noqa: E402

# The headers that a response carries when the gateway rejects a request.
HEADER_ERROR_OVERLOAD = "x-error-overload"
HEADER_RETRY_AFTER_MS = "retry-after-ms"
HEADER_RETRY_AFTER = "retry-after"
HEADER_RATE_EXCEEDED = "x-error-model-rps-exceeded"
HEADER_INFLIGHT_EXCEEDED = "x-error-model-replica-inflight-exceeded"

SWEEP_SECONDS = 0.05


def round_or_none(value, digits=3):
    return None if value is None else round(value, digits)


class Recorder:
    """The two logs of a pool, in the form that analysis/ reads."""

    def __init__(self, settings, wall0):
        self.wall0 = wall0
        self.requests = open(settings["requestLog"], "w", buffering=1) if settings["requestLog"] else None
        self.states = open(settings["stateLog"], "w", buffering=1) if settings["stateLog"] else None

    def close(self):
        for f in (self.requests, self.states):
            if f:
                f.close()

    def request(self, engine, now, r, outcome):
        if not self.requests:
            return
        record = {"t": round(self.wall0 + r.arrived, 3), "attempt": r.attempt, "stream": r.stream,
                  "prompt_tokens": r.prompt_tokens, "group": overload.group_name(r.group),
                  "timeout": round(r.timeout, 3), "outcome": outcome}
        if r.id:
            record["id"] = r.id
        if r.stated:
            record["stated"] = True
        if r.reason:
            record["reason"] = r.reason
        left = now
        if r.replica is not None:
            left = r.sent
            record["run"] = round(now - r.sent, 3)
            record["replica"] = r.replica.key
            if r.has_first:
                record["first"] = round(r.first_token - r.sent, 3)
        record["held"] = round(left - r.arrived, 3)
        if r.bound or r.latest:
            record["wait_bound"] = round(r.bound, 3)
            record["latest"] = round(r.latest - r.arrived, 3)
            record["predicted_wait"] = round(min(r.predicted, 999.0), 3)
            record["slack"] = round(min(r.slack, 999.0), 3)
        if r.known:
            record["response_time"] = round(r.response, 3)
        if r.steps:
            record["steps"] = r.steps
        if r.checked:
            record["check_us"] = round(r.check_seconds * 1e6, 2)
        self.requests.write(json.dumps(record) + "\n")

    def _state(self, engine, now):
        record = {"t": round(self.wall0 + now, 3), "held": len(engine.queue),
                  "running": sum(r.running for r in engine.replicas),
                  "free_slots": engine.free_slots(), "wait_bound": round(engine.arrival_bound(), 3)}
        c = engine.controller
        if c is not None:
            record["reference_wait"] = round(c.reference_wait, 3)
            record["waiting_counter"] = round(c.waiting_counter(), 3)
            record["load"] = round(c.load(now), 3)
            record["unused"] = round(c.unused, 3)
            record["lowering"] = c.lowering
        return record

    def state(self, engine, now, dispatched):
        if not self.states:
            return
        record = self._state(engine, now)
        record["dispatched"] = dispatched
        record["outcomes"] = dict(engine.counts)
        self.states.write(json.dumps(record) + "\n")

    def event(self, engine, now, event, gave_up, sent):
        if not self.states:
            return
        record = self._state(engine, now)
        record["event"] = event
        record["gave_up"], record["sent"] = gave_up, sent
        self.states.write(json.dumps(record) + "\n")
        self.states.flush()


class Gateway:
    def __init__(self, args, settings):
        self.args = args
        self.settings = settings
        self.start = time.monotonic()
        self.recorder = Recorder(settings, time.time()) if settings else None
        measurement = overload.load_measurement(settings["measurementFile"]) if settings else {}
        self.limits = overload.Limits(args.replicas.split(","), args.slots,
                                      args.rate_per_replica * len(args.replicas.split(",")))
        self.engine = None
        self.hints = overload.HintTracker() if settings and settings["policy"] == overload.POLICY_REJECT_WITH_HINT else None
        if settings and overload.holds(settings):
            self.engine = overload.Engine(settings, measurement, self.recorder, args.seed)
            self.engine.clock = lambda: time.monotonic() - self.start
            self.engine.configure(self.limits)
            if not self.engine.ready():
                raise SystemExit("the pool needs replicas, a concurrency limit, and a rate limit or a capacity")
        else:
            # Without a policy that holds requests, the gateway counts the two limits itself and
            # rejects a request as soon as either is reached.
            self.running = {key: 0 for key in self.limits.replicas}
            self.rate = overload.RateWindow()
            self.rate.set(self.limits.rate_limit, self.limits.rate_window_seconds)
            self.capacity = ((settings or {}).get("capacity") or self.limits.rate) * \
                ((settings or {}).get("capacityFactor") or 1.0)
        self.session = None
        self.rate_timer = None
        self.random = random.Random(args.seed)
        self.next_id = 0

    def now(self):
        return time.monotonic() - self.start

    # -- the request that a client sends --

    def prompt_tokens(self, body, headers):
        if self.args.prompt_tokens_header:
            value = headers.get(self.args.prompt_tokens_header)
            if value and value.isdigit():
                return int(value)
        return max(1, len(str(body.get("prompt", "")).split()))

    def arrival(self, body, headers):
        s = self.settings
        r = overload.Request(stream=bool(body.get("stream")), prompt_tokens=self.prompt_tokens(body, headers))
        if s:
            if s["requestIDHeader"]:
                r.id = headers.get(s["requestIDHeader"], "").strip()
            if not r.id:
                self.next_id += 1
                r.id = "req-%d" % self.next_id
            if s["attemptHeader"]:
                value = headers.get(s["attemptHeader"], "")
                r.attempt = int(value) if value.isdigit() else 0
            r.first = r.attempt == 0
            stated = headers.get(s["timeoutHeader"], "").strip() if s["timeoutHeader"] else ""
            if stated:
                try:
                    ms = float(stated)
                    if not (ms != ms or abs(ms) == float("inf")):
                        r.timeout, r.stated = max(0.0, ms / 1000.0), True
                except ValueError:
                    pass
            if not r.stated:
                r.timeout = s["streamTimeoutSeconds"] if r.stream else s["nonStreamTimeoutSeconds"]
        return r

    async def handle(self, request):
        raw = await request.read()
        try:
            body = json.loads(raw)
        except ValueError:
            return web.json_response({"error": {"message": "the request body is not JSON",
                                                "type": "invalid_request_error"}}, status=400)
        r = self.arrival(body, request.headers)
        if self.engine is None:
            return await self.without_overload_control(request, body, r)

        # The future exists before the engine runs, because a request can be granted a slot inside
        # arrive and pump, before this coroutine waits for it.
        r.waiter = asyncio.get_running_loop().create_future()
        now = self.now()
        held = self.engine.arrive(now, r)
        if held:
            self.engine.pump(now)
        self.settle()
        if not held:
            return self.rejected(r)
        try:
            await r.waiter
        except asyncio.CancelledError:
            # The client closed its connection while its request was held.
            now = self.now()
            self.engine.cancel(now, r)
            self.engine.pump(now)
            self.settle()
            raise
        if r.rejected:
            return self.rejected(r)
        self.engine.sent(self.now(), r)
        return await self.forward(request, body, r)

    def rejected(self, r):
        """The answer to a request that the policy rejected."""
        headers = {HEADER_ERROR_OVERLOAD: r.reason}
        if r.reason == overload.REASON_RATE:
            headers[HEADER_RATE_EXCEEDED] = "true"
        elif r.reason == overload.REASON_SLOTS:
            headers[HEADER_INFLIGHT_EXCEEDED] = "true"
        if self.hints is not None and self.capacity > 0:
            milliseconds = self.hints.rejected(r.id, self.now(), self.capacity,
                                               self.settings["hintFactor"], self.random.random())
            headers[HEADER_RETRY_AFTER_MS] = str(milliseconds)
            headers[HEADER_RETRY_AFTER] = str((milliseconds + 999) // 1000)
        return web.json_response({"error": {"message": "the pool cannot serve the request in time: " + r.reason,
                                            "type": "overloaded_error", "code": "overload_rejected"}},
                                 status=429, headers=headers)

    async def without_overload_control(self, request, body, r):
        """What the gateway does for a pool without an overload setting: it rejects a request as
        soon as either limit is reached."""
        now = self.now()
        counted = False
        if self.rate.limited():
            if not self.rate.take(now)[0]:
                r.reason = overload.REASON_RATE
                return self.rejected(r)
            counted = True
        key = min(self.running, key=lambda k: self.running[k])
        if self.running[key] >= self.limits.slots:
            if counted:
                self.rate.refund(now)
            r.reason = overload.REASON_SLOTS
            return self.rejected(r)
        self.running[key] += 1
        if self.hints is not None:
            self.hints.dispatched(r.id)
        try:
            return await self.send(request, body, r, key)
        finally:
            self.running[key] -= 1

    # -- the replica --

    async def forward(self, request, body, r):
        """Send a dispatched request to its replica and stream the response back."""
        outcome = overload.OUTCOME_ERROR
        try:
            response = await self.send(request, body, r, r.replica.key,
                                       on_first=lambda: self.engine.first_token_at(self.now(), r))
            outcome = overload.OUTCOME_OK if response.status == 200 else overload.OUTCOME_ERROR
            return response
        except asyncio.CancelledError:
            outcome = overload.OUTCOME_GAVE_UP_RUNNING
            raise
        finally:
            now = self.now()
            self.engine.finish(now, r, outcome)
            self.engine.pump(now)
            self.settle()

    async def send(self, request, body, r, key, on_first=None):
        """One request to one replica, with its response streamed back to the client."""
        url = "http://%s%s" % (key, request.raw_path)
        headers = {k: v for k, v in request.headers.items()
                   if k.lower() not in ("host", "content-length", "connection", "transfer-encoding")}
        async with self.session.post(url, data=json.dumps(body).encode(), headers=headers) as upstream:
            response = web.StreamResponse(status=upstream.status, headers={
                "content-type": upstream.headers.get("content-type", "application/json"),
                "target-pod": key})
            await response.prepare(request)
            async for part in upstream.content.iter_any():
                if on_first is not None:
                    on_first()
                    on_first = None
                await response.write(part)
            await response.write_eof()
            return response

    # -- the engine's clock and its answers --

    def settle(self):
        """Wake the requests that the engine has granted a slot or rejected, and arm the timer that
        looks at the queue again when the rate window ends."""
        granted, expired = self.engine.drain()
        for r in granted + expired:
            if r.waiter is not None and not r.waiter.done():
                r.waiter.set_result(None)
        wake = self.engine.rate_wake
        if wake > 0 and self.rate_timer is None:
            loop = asyncio.get_running_loop()
            delay = max(0.0, wake - self.now()) + 0.0005
            self.rate_timer = loop.call_later(delay, self.on_rate_window)

    def on_rate_window(self):
        self.rate_timer = None
        now = self.now()
        self.engine.pump(now)
        self.settle()

    async def sweep(self):
        while True:
            await asyncio.sleep(SWEEP_SECONDS)
            self.engine.sweep(self.now())
            self.settle()

    async def stats(self, request):
        if self.engine is None:
            return web.json_response({"running": self.running})
        return web.json_response({"held": len(self.engine.queue), "free_slots": self.engine.free_slots(),
                                  "wait_bound": self.engine.arrival_bound(), "outcomes": self.engine.counts})


async def make_app(args, settings):
    gateway = Gateway(args, settings)
    app = web.Application(client_max_size=256 << 20)

    async def start(app):
        gateway.session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                                timeout=aiohttp.ClientTimeout(total=None))
        if gateway.engine is not None:
            app["sweep"] = asyncio.ensure_future(gateway.sweep())

    async def stop(app):
        if "sweep" in app:
            app["sweep"].cancel()
        await gateway.session.close()
        if gateway.recorder:
            gateway.recorder.close()

    app.on_startup.append(start)
    app.on_cleanup.append(stop)
    app.router.add_get("/stats", gateway.stats)
    app.router.add_route("*", "/{path:.*}", gateway.handle)
    return app


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--listen", type=int, default=10080, help="port to serve on")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--replicas", required=True, help="the replicas as host:port, separated by commas")
    ap.add_argument("--slots", type=int, required=True, help="the concurrency limit: requests that run on one replica at a time")
    ap.add_argument("--rate-per-replica", type=float, default=0.0,
                    help="the rate limit per replica, requests per second; 0 for a pool without a rate limit")
    ap.add_argument("--overload", default="", help="the overload settings of the pool, as JSON")
    ap.add_argument("--overload-file", default="", help="read them from a file instead")
    ap.add_argument("--prompt-tokens-header", default="", help="request header with the prompt length, instead of counting words")
    ap.add_argument("--seed", type=int, default=1, help="for the choice among equally loaded replicas")
    args = ap.parse_args()

    raw = args.overload
    if args.overload_file:
        raw = open(args.overload_file).read()
    settings = overload.complete(json.loads(raw)) if raw.strip() else None
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    print("gateway on %s:%d: %d replicas, %d slots each, policy %s" % (
        args.host, args.listen, len(args.replicas.split(",")), args.slots,
        settings["policy"] if settings else "none (reject at the two limits)"), flush=True)
    web.run_app(make_app(args, settings), host=args.host, port=args.listen,
                handler_cancellation=True, access_log=None, print=None)


if __name__ == "__main__":
    main()
