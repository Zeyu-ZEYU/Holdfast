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
"""A timing profile of one engine, for engines/emulator.py.

    python3 engines/profile_engine.py --engine http://127.0.0.1:8101 --model MODEL \\
        --out engines/profiles/my-engine.json

It sends requests at several levels of concurrency, each level with a short prompt and a long one,
and measures two times: from the request to its first token, and from the first token to the end of
the response. From them it fits, for each level,

    seconds_per_prompt_token   how much each prompt token adds to the time to the first token
    first_token_base_seconds   what is left of that time with an empty prompt
    seconds_per_output_token   the time of each further output token

The profile holds the base of the lowest level and the two series over the levels, which is what
the emulated engines interpolate between.

The engine must be the engine itself, not a gateway: the profile is of one replica, and the levels
go up to the concurrency limit that the experiments give a replica.
"""
import argparse
import asyncio
import json
import os
import random
import statistics
import sys
import time

import aiohttp

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "loadgen"))
from client import find_words  # noqa: E402


async def one(session, url, model, prompt, output_tokens, results, level, prompt_tokens):
    """One streaming request; records the time to its first token and the time of its other tokens."""
    body = {"model": model, "prompt": prompt, "max_tokens": output_tokens, "min_tokens": output_tokens,
            "ignore_eos": True, "temperature": 0.7, "stream": True,
            "stream_options": {"include_usage": True}}
    sent, first, tokens, usage_tokens = time.monotonic(), None, 0, None
    async with session.post(url, json=body, headers={"x-output-tokens": str(output_tokens)}) as resp:
        if resp.status != 200:
            raise SystemExit("the engine answered %d: %s" % (resp.status, (await resp.text())[:200]))
        async for line in resp.content:
            if not line.startswith(b"data: {"):
                continue
            event = json.loads(line[6:])
            if event.get("usage") and event["usage"].get("completion_tokens"):
                usage_tokens = int(event["usage"]["completion_tokens"])
            choices = event.get("choices") or []
            if choices and (choices[0].get("text") or (choices[0].get("delta") or {}).get("content")):
                tokens += 1
                if first is None:
                    first = time.monotonic()
    end = time.monotonic()
    generated = usage_tokens if usage_tokens is not None else tokens
    if first is not None and generated > 1:
        results.append({"level": level, "prompt_tokens": prompt_tokens, "ttft": first - sent,
                        "per_output_token": (end - first) / (generated - 1)})


async def measure(args, words):
    """The two times at each level of concurrency, for a short prompt and a long one."""
    def prompt(n):
        rng = random.Random(n)
        return " " + " ".join(rng.choice(words["words"]) for _ in range(max(1, n - words["special_tokens"])))

    prompts = {args.short_prompt: prompt(args.short_prompt), args.long_prompt: prompt(args.long_prompt)}
    url = args.engine.rstrip("/") + "/v1/completions"
    results = []
    connector = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=None)) as session:
        for level in args.levels:
            print("concurrency %d" % level, flush=True)
            for warmup in (True, False):
                collected = [] if warmup else results
                until = time.monotonic() + (args.warmup if warmup else args.seconds)

                async def worker(k):
                    # Every worker alternates between the two prompt lengths, so that both are
                    # measured at every level, including a level of one request.
                    sent = k
                    while time.monotonic() < until:
                        tokens = args.short_prompt if sent % 2 == 0 else args.long_prompt
                        sent += 1
                        await one(session, url, args.model, prompts[tokens], args.output_tokens, collected, level, tokens)

                await asyncio.gather(*[worker(k) for k in range(level)])
    return results


def fit(results, args):
    """The profile: the base, and the two series over the levels."""
    per_prompt, per_output = [], []
    base = None
    for level in args.levels:
        at_level = [r for r in results if r["level"] == level]
        short = [r["ttft"] for r in at_level if r["prompt_tokens"] == args.short_prompt]
        long = [r["ttft"] for r in at_level if r["prompt_tokens"] == args.long_prompt]
        tokens = [r["per_output_token"] for r in at_level]
        if not short or not long or not tokens:
            print("concurrency %d: too few requests finished, left out" % level, file=sys.stderr)
            continue
        slope = max(0.0, (statistics.fmean(long) - statistics.fmean(short)) / (args.long_prompt - args.short_prompt))
        per_prompt.append([level, round(slope, 9)])
        per_output.append([level, round(statistics.fmean(tokens), 6)])
        if base is None:
            base = max(0.0, statistics.fmean(short) - args.short_prompt * slope)
        print("  %5d requests, time to first token %.3f s (short) and %.3f s (long), %.4f s per output token"
              % (len(at_level), statistics.fmean(short), statistics.fmean(long), statistics.fmean(tokens)), file=sys.stderr)
    if base is None:
        raise SystemExit("no level produced a measurement")
    return {"first_token_base_seconds": round(base, 6), "seconds_per_prompt_token": per_prompt,
            "seconds_per_output_token": per_output}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--engine", required=True, help="base URL of one engine, for example http://127.0.0.1:8101")
    ap.add_argument("--model", required=True)
    ap.add_argument("--out", required=True, help="the profile to write")
    ap.add_argument("--levels", type=int, nargs="+", default=[1, 8, 32, 128], help="levels of concurrency to measure")
    ap.add_argument("--seconds", type=float, default=60.0, help="seconds measured per level")
    ap.add_argument("--warmup", type=float, default=15.0, help="seconds before each level counts")
    ap.add_argument("--short-prompt", type=int, default=128, help="prompt length of the short requests, in tokens")
    ap.add_argument("--long-prompt", type=int, default=4096)
    ap.add_argument("--output-tokens", type=int, default=64, help="output length of every request")
    ap.add_argument("--tokenize", default="", help="the engine's /tokenize endpoint; default: the engine's own")
    args = ap.parse_args()
    if args.long_prompt <= args.short_prompt:
        raise SystemExit("--long-prompt must exceed --short-prompt")
    args.levels = sorted(set(args.levels))
    words = find_words(args.tokenize or args.engine.rstrip("/") + "/tokenize", args.model)
    results = asyncio.run(measure(args, words))
    profile = fit(results, args)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(profile, f, indent=1)
    print(json.dumps(profile, indent=1))
    print("wrote %s" % args.out, file=sys.stderr)


if __name__ == "__main__":
    main()
