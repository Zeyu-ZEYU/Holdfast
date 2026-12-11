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
"""Emulated engines: replicas that answer the completions API without a model or a GPU.

    python3 engines/emulator.py --port 8001 --replicas 16 --profile engines/profiles/example.json

One process serves --replicas replicas on consecutive ports, starting at --port. Each replica
behaves like one engine as a gateway and a client see it:

  POST /v1/completions   streaming or not; the response has the usage fields of the completions API
  POST /tokenize         the number of tokens of a prompt (one per word, as the load generator builds prompts)
  GET  /health, /v1/models, /metrics (the two request gauges that vLLM exports)

A replica runs up to --slots requests at a time and keeps further requests waiting in arrival order,
as an engine does with its own limit on running sequences. A request occupies its slot for the time
that the profile gives: the time to the first token, which grows with the prompt length, plus the time
of every further output token. Both depend on the number of requests that run on the replica when the
request starts, so that a replica slows down under load as an engine does. A client that closes its
connection ends its request and frees the slot.

The output length of a request is the value of the header x-output-tokens if present (the load generator
sends the length that the trace records there), and max_tokens otherwise. The prompt length is the value
of the header x-prompt-tokens if present, and the number of words of the prompt otherwise.

A profile is a JSON file (see engines/profiles/). engines/profile_engine.py measures one from a real
engine, so that emulated replicas reproduce the slot times of that engine:

  {"first_token_base_seconds": 0.03,
   "seconds_per_prompt_token": [[1, 0.00002], [32, 0.0002]],
   "seconds_per_output_token": [[1, 0.02], [32, 0.11], [128, 0.55]]}

Each list gives a value for some numbers of running requests. Values in between are interpolated
linearly, and the first and last values hold beyond the ends.

--chunk-tokens N sends the tokens of a streaming response in parts of N after the first token (default 1:
one part per token). A large value keeps the number of parts small when many replicas are emulated on one
machine; the first token, the end of the response and the slot time are the same.
"""
import argparse
import asyncio
import json
import os
import time

from aiohttp import web

OUTPUT_TOKENS_HEADER = "x-output-tokens"
PROMPT_TOKENS_HEADER = "x-prompt-tokens"

DEFAULT_PROFILE = {
    "first_token_base_seconds": 0.03,
    "seconds_per_prompt_token": [[1, 0.00002], [32, 0.0002]],
    "seconds_per_output_token": [[1, 0.02], [32, 0.11], [128, 0.55]],
}


def interpolate(points, n):
    """The value at n of a piecewise-linear function given by sorted [n, value] points."""
    if n <= points[0][0]:
        return points[0][1]
    for (n0, v0), (n1, v1) in zip(points, points[1:]):
        if n <= n1:
            return v0 + (v1 - v0) * (n - n0) / (n1 - n0)
    return points[-1][1]


class Replica:
    def __init__(self, args, profile, port):
        self.args, self.profile, self.port = args, profile, port
        self.slots = asyncio.Semaphore(args.slots)
        self.running = self.waiting = 0
        self.counts = {"received": 0, "completed": 0, "ended_waiting": 0, "ended_running": 0}

    def times(self, prompt_tokens):
        """(seconds to the first token, seconds per further output token) for a request that starts now."""
        p, n = self.profile, self.running
        first = p["first_token_base_seconds"] + prompt_tokens * interpolate(p["seconds_per_prompt_token"], n)
        return first, interpolate(p["seconds_per_output_token"], n)

    async def completions(self, request):
        body = await request.json()
        self.counts["received"] += 1
        stream = bool(body.get("stream"))
        prompt = body.get("prompt", "")
        prompt_tokens = int(request.headers.get(PROMPT_TOKENS_HEADER) or max(1, len(str(prompt).split())))
        output_tokens = max(1, int(request.headers.get(OUTPUT_TOKENS_HEADER) or body.get("max_tokens") or 16))
        head = {"id": "cmpl-emulated", "object": "text_completion", "created": int(time.time()),
                "model": body.get("model", self.args.model)}
        usage = {"prompt_tokens": prompt_tokens, "completion_tokens": output_tokens,
                 "total_tokens": prompt_tokens + output_tokens}
        options = body.get("stream_options") or {}
        response, state = None, "waiting"
        if stream:                              # an engine sends the response headers before the first token
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
        self.waiting += 1
        try:
            await self.slots.acquire()
            self.waiting -= 1
            self.running += 1
            state = "running"
            try:
                first, per_token = self.times(prompt_tokens)
                await asyncio.sleep(first)
                if not stream:
                    await asyncio.sleep((output_tokens - 1) * per_token)
                else:
                    sent, part = 0, max(1, self.args.chunk_tokens)
                    while sent < output_tokens:
                        n = 1 if sent == 0 else min(part, output_tokens - sent)
                        if sent > 0:
                            await asyncio.sleep(n * per_token)
                        sent += n
                        event = {**head, "choices": [{"index": 0, "text": " x" * n,
                                                      "finish_reason": "length" if sent == output_tokens else None}]}
                        if options.get("continuous_usage_stats"):
                            event["usage"] = {**usage, "completion_tokens": sent, "total_tokens": prompt_tokens + sent}
                        await response.write(b"data: " + json.dumps(event).encode() + b"\n\n")
                    if options.get("include_usage"):
                        await response.write(b"data: " + json.dumps({**head, "choices": [], "usage": usage}).encode() + b"\n\n")
                    await response.write(b"data: [DONE]\n\n")
            finally:
                self.slots.release()
                self.running -= 1
            state = "completed"
            self.counts["completed"] += 1
        except asyncio.CancelledError:          # the client closed its connection
            if state == "waiting":
                self.waiting -= 1
                self.counts["ended_waiting"] += 1
            elif state == "running":
                self.counts["ended_running"] += 1
            raise
        if stream:
            await response.write_eof()
            return response
        return web.json_response({**head, "choices": [{"index": 0, "text": " x" * output_tokens, "finish_reason": "length"}],
                                  "usage": usage})

    async def tokenize(self, request):
        body = await request.json()
        count = len(str(body.get("prompt", "")).split()) + (1 if body.get("add_special_tokens", True) else 0)
        return web.json_response({"count": count, "max_model_len": 1 << 20})

    async def metrics(self, request):
        m = self.args.model
        return web.Response(content_type="text/plain", text=(
            '# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running{model_name="%s"} %d\n'
            '# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting{model_name="%s"} %d\n'
            % (m, self.running, m, self.waiting)))

    async def models(self, request):
        return web.json_response({"object": "list", "data": [{"id": self.args.model, "object": "model", "owned_by": "emulator"}]})

    async def health(self, request):
        return web.Response(text="")

    async def stats(self, request):
        return web.json_response({"port": self.port, "running": self.running, "waiting": self.waiting, **self.counts})

    def app(self):
        app = web.Application(client_max_size=64 << 20)
        app.router.add_post("/v1/completions", self.completions)
        app.router.add_post("/tokenize", self.tokenize)
        app.router.add_get("/metrics", self.metrics)
        app.router.add_get("/v1/models", self.models)
        app.router.add_get("/health", self.health)
        app.router.add_get("/stats", self.stats)
        return app


async def serve(args, profile):
    for k in range(args.replicas):
        replica = Replica(args, profile, args.port + k)
        runner = web.AppRunner(replica.app(), access_log=None, handler_cancellation=True)
        await runner.setup()
        await web.TCPSite(runner, args.host, replica.port, backlog=8192).start()
    print("emulator pid %d: %d replicas on %s:%d-%d, %d slots each" % (
        os.getpid(), args.replicas, args.host, args.port, args.port + args.replicas - 1, args.slots), flush=True)
    await asyncio.Event().wait()


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8001, help="port of the first replica")
    ap.add_argument("--replicas", type=int, default=1, help="replicas in this process, on consecutive ports")
    ap.add_argument("--slots", type=int, default=256, help="requests that a replica runs at a time")
    ap.add_argument("--model", default="emulated", help="the model name that the replicas report")
    ap.add_argument("--profile", default="", help="JSON file with the timing profile; default: a built-in example")
    ap.add_argument("--chunk-tokens", type=int, default=1, help="tokens per part of a streaming response after the first token")
    args = ap.parse_args()
    profile = dict(DEFAULT_PROFILE)
    if args.profile:
        with open(args.profile) as f:
            profile.update(json.load(f))
    for key in ("seconds_per_prompt_token", "seconds_per_output_token"):
        profile[key] = sorted(profile[key])
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    asyncio.run(serve(args, profile))


if __name__ == "__main__":
    main()
