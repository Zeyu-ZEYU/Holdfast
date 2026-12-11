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
"""Clients for the experiments: they send the requests of an arrival list and behave as clients of an LLM service do.

    python3 loadgen/client.py --arrivals run.csv --target http://127.0.0.1:10080/v1/completions \\
        --tokenize http://127.0.0.1:8001/tokenize --model MODEL --out results/run

The arrival list (loadgen/make_arrivals.py writes it) has one row per request:

    t                seconds after the start of the run at which the request arrives
    prompt_tokens    length of the prompt
    output_tokens    length of the response
    stream           1 for a streaming request, 0 for a non-streaming one
    timeout          seconds for which the client waits, counted from t
    states_timeout   1 if the client tells the gateway how much of its timeout is left

Each request has its own client, which behaves as follows.

  * It waits `timeout` seconds for the first token of a streaming request, or for the complete response
    of a non-streaming one. The timeout covers all attempts. When it expires, the client closes its
    connection and gives up. Once the first token of a streaming response has arrived, the client reads
    the rest and gives up only if no further part arrives for --stream-gap seconds.
  * When an attempt is rejected (status 429), the client retries, up to --retries times. Before a retry
    it waits 0.5 s, then 1 s, and so on, each reduced by a random share of up to a quarter, as the OpenAI
    client library does. If the rejection carries a retry hint (the header retry-after-ms or retry-after),
    the client waits that long instead, and it does not retry if the hint exceeds --retry-after-cap. It
    does not start a retry at or after its timeout.

A request is served if its client receives the first token of a streaming response, or the complete
response of a non-streaming one, before its timeout. Otherwise it fails: when the timeout expires, or
earlier, when an attempt is rejected and no retry is left.

What a request carries besides the prompt:

    x-client-request-id      the same for all attempts of a request
    x-stainless-retry-count  0 for the first attempt, then 1, 2, ..., as the OpenAI client library sends it
    x-client-timeout-ms      what is left of the client's timeout, only if states_timeout is 1
    x-prompt-tokens          the prompt length
    x-output-tokens          the output length; engines/shim.py and engines/emulator.py apply it

The body shows only a public max_tokens (--public-max-tokens), so no gateway sees how long a response will
be. With --public-max-tokens 0, the body itself asks for exactly output_tokens tokens, which is for sending
requests to an engine directly.

Prompts are made of words that are one token each for the model, found with the engine's /tokenize endpoint,
so that a prompt has exactly prompt_tokens tokens. Two runs with the same arrival list send the same lengths
at the same times, but different text.

Output files in --out:

    attempts.jsonl   one line per attempt
    requests.jsonl   one line per request: whether it was served; ttft (streaming) or response_time
                     (non-streaming) in seconds from its arrival if it was; failed_after and the reason if not
    summary.json     totals

The run starts at --start (seconds since the epoch) or --start-delay seconds after launch. --processes
worker processes share the requests, and all of them use the same start time.
"""
import argparse
import asyncio
import csv
import gzip
import json
import multiprocessing
import os
import random
import signal
import sys
import time
import urllib.request

import aiohttp

REQUEST_ID_HEADER = "x-client-request-id"
ATTEMPT_HEADER = "x-stainless-retry-count"
TIMEOUT_HEADER = "x-client-timeout-ms"
PROMPT_TOKENS_HEADER = "x-prompt-tokens"
OUTPUT_TOKENS_HEADER = "x-output-tokens"
# Response headers with which the AIBrix gateway names the reason of a rejection.
REASON_HEADERS = ("x-error-overload", "x-error-model-rps-exceeded", "x-error-model-replica-inflight-exceeded")

WORDS = (
    "time person year way day thing man world life hand part child eye woman place work week case point "
    "government company number group problem fact be have do say get make go know take see come think look "
    "want give use find tell ask seem feel try leave call good new first last long great little own other old "
    "right big high different small large next early young important few public bad same able to of in for on "
    "with at by from up about into over after under above the and a that it not he as you this but his they "
    "her she or an will my one all would there their what so out if who which me when can like no just him "
    "people your some could them than then now only its also back two how our well even because any these "
    "most us river mountain garden window kitchen engine market silver forest bridge harbor letter music paper "
    "planet signal theory valley stone water light night city story road field table sound house money color "
    "family friend school power health song game party plant ocean cloud train winter summer spring autumn "
    "street island desert castle doctor teacher farmer student artist pilot sailor driver writer reader "
    "player singer animal horse bird fish tree flower apple bread cheese coffee sugar salt glass metal wood "
    "fire earth wind rain snow storm sun moon star sky blue red green black white yellow brown gray orange"
).split()


def find_words(tokenize_url, model):
    """The words that are one token for the model when a space precedes them, and the number of tokens that the
    engine adds to a prompt (such as a begin-of-sequence token)."""
    def count(text, special):
        body = json.dumps({"model": model, "prompt": text, "add_special_tokens": special}).encode()
        req = urllib.request.Request(tokenize_url, data=body, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read())["count"]

    single = sorted({w for w in WORDS if count(" " + w, False) == 1})
    rng = random.Random(12345)
    sample = [rng.choice(single) for _ in range(500)]
    text = " " + " ".join(sample)
    plain = count(text, False)
    if plain != len(sample):
        raise SystemExit("cannot build prompts of a given length: %d one-token words gave %d tokens" % (len(sample), plain))
    return {"words": single, "special_tokens": count(text, True) - plain}


def read_arrivals(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", newline="") as f:
        rows = list(csv.DictReader(f))
    out = []
    for i, r in enumerate(rows):
        out.append({"request": i, "t": float(r["t"]), "prompt_tokens": int(r["prompt_tokens"]),
                    "output_tokens": int(r["output_tokens"]), "stream": bool(int(r["stream"])),
                    "timeout": float(r["timeout"]), "states_timeout": bool(int(r.get("states_timeout") or 0))})
    out.sort(key=lambda r: r["t"])
    return out


def retry_hint(headers):
    """The retry hint of a response in seconds, or None."""
    for name, scale in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        value = headers.get(name)
        if value is not None:
            try:
                return float(value) * scale
            except ValueError:
                pass
    return None


class Worker:
    def __init__(self, k, args, words, start, items, out_dir, stats):
        self.k, self.args, self.words, self.items, self.stats = k, args, words, items, stats
        self.zero = time.monotonic() - (time.time() - start)        # the monotonic clock's reading at the start
        self.start = start
        self.attempts = open(os.path.join(out_dir, "attempts-%d.jsonl" % k), "w")
        self.requests = open(os.path.join(out_dir, "requests-%d.jsonl" % k), "w")
        self.counts = {"arrived": 0, "served": 0, "failed": 0, "attempts": 0, "active": 0, "unfinished": 0}
        self.extra = dict(h.split(":", 1) for h in args.header)

    def now(self):
        """Seconds since the start of the run."""
        return time.monotonic() - self.zero

    def body(self, item):
        a = self.args
        rng = random.Random("%s/%d" % (a.run_id, item["request"]))
        n = max(1, item["prompt_tokens"] - self.words["special_tokens"])
        body = {"model": a.model, "prompt": " " + " ".join(rng.choice(self.words["words"]) for _ in range(n)),
                "temperature": a.temperature, "stream": item["stream"]}
        if a.public_max_tokens > 0:
            body["max_tokens"] = a.public_max_tokens
        else:
            body["max_tokens"], body["min_tokens"], body["ignore_eos"] = (item["output_tokens"],) * 2 + (True,)
        if item["stream"]:
            body["stream_options"] = {"include_usage": True}
        return body

    async def attempt(self, session, item, attempt, body, deadline, rec):
        """Send one attempt and fill its record. Returns "served", "rejected", "timeout" or "error"."""
        a = self.args
        headers = dict(self.extra)
        headers[REQUEST_ID_HEADER] = "%s/%d" % (a.run_id, item["request"])
        headers[ATTEMPT_HEADER] = str(attempt)
        headers[PROMPT_TOKENS_HEADER] = str(item["prompt_tokens"])
        if a.public_max_tokens > 0:
            headers[OUTPUT_TOKENS_HEADER] = str(item["output_tokens"])
        if item["states_timeout"]:
            headers[TIMEOUT_HEADER] = str(max(0, int(1000 * (deadline - self.now()))))
            if a.timeout_class_header:
                # A gateway that takes the client's timeout from a named class of requests, rather
                # than from a header with the time itself, gets the class here: "t15" for 15 s.
                headers[a.timeout_class_header] = "t%d" % round(item["timeout"])
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(max(0.0, deadline - self.now())) as limit:
                async with session.post(a.target, json=body, headers=headers) as resp:
                    rec["headers"], rec["status"] = round(self.now(), 4), resp.status
                    if resp.status != 200:
                        rec["error"] = (await resp.text())[:200]
                        hint = retry_hint(resp.headers)
                        if hint is not None:
                            rec["retry_hint"] = round(hint, 3)
                        for name in REASON_HEADERS:
                            if name in resp.headers:
                                rec["reason"] = name + ": " + resp.headers[name]
                        return "rejected" if resp.status == 429 else "error"
                    if not item["stream"]:
                        data = await resp.json(content_type=None)
                        rec["completion_tokens"] = (data.get("usage") or {}).get("completion_tokens")
                        rec["first"] = round(self.now(), 4)
                        return "served"
                    ended = False
                    async for line in resp.content:
                        if line.startswith(b"data: [DONE]"):
                            ended = True
                            continue
                        if not line.startswith(b"data: {"):
                            continue
                        event = json.loads(line[6:])
                        if event.get("error"):
                            rec["error"] = json.dumps(event["error"])[:200]
                            return "served" if "first" in rec else "error"
                        if event.get("usage"):
                            rec["completion_tokens"] = event["usage"].get("completion_tokens")
                        choices = event.get("choices") or []
                        if not choices:
                            continue
                        if choices[0].get("finish_reason"):
                            ended = True
                        if choices[0].get("text") or (choices[0].get("delta") or {}).get("content"):
                            if "first" not in rec:
                                rec["first"] = round(self.now(), 4)
                            # From the first token on, the client gives up only when the stream stalls.
                            limit.reschedule(loop.time() + a.stream_gap)
                    rec["complete"] = ended
                    return "served" if "first" in rec else "error"
        except TimeoutError:
            return "served" if "first" in rec else "timeout"
        except aiohttp.ClientError as e:
            rec["error"] = ("%s: %s" % (type(e).__name__, e))[:200]
            return "served" if "first" in rec else "error"

    async def request(self, session, item):
        a = self.args
        body = self.body(item)
        deadline = item["t"] + item["timeout"]
        out = {k: item[k] for k in ("request", "t", "stream", "prompt_tokens", "output_tokens", "timeout", "states_timeout")}
        attempt = 0
        self.counts["active"] += 1
        try:
            while True:
                rec = {"request": item["request"], "attempt": attempt, "send": round(self.now(), 4)}
                self.counts["attempts"] += 1
                try:
                    outcome = await self.attempt(session, item, attempt, body, deadline, rec)
                except asyncio.CancelledError:
                    # The run ended while this attempt was active. A streaming response whose first token
                    # has arrived was served; the rest of it is not awaited. The record of the request
                    # itself is written in the finally below, as it is on every other path.
                    rec["end"], rec["outcome"] = round(self.now(), 4), "unfinished"
                    self.attempts.write(json.dumps(rec) + "\n")
                    if "first" in rec:
                        out.update(served=True, attempts=attempt + 1, ttft=round(rec["first"] - item["t"], 4), complete=False)
                        self.counts["served"] += 1
                    raise
                rec["end"], rec["outcome"] = round(self.now(), 4), outcome
                wait, why = None, outcome
                if outcome in ("rejected", "error") and (outcome == "rejected" or a.retry_errors) and attempt < a.retries:
                    hint = rec.get("retry_hint")
                    if hint is not None and hint > a.retry_after_cap:
                        why = "retry_hint_too_long"
                    else:
                        wait = hint if hint is not None and hint > 0 else \
                            min(a.backoff * 2.0 ** attempt, a.backoff_max) * (1.0 - a.jitter * random.random())
                        if self.now() + wait >= deadline:           # no retry at or after the timeout
                            wait, why = None, "no_time_to_retry"
                if wait is not None:
                    rec["wait"] = round(wait, 4)
                self.attempts.write(json.dumps(rec) + "\n")
                if outcome == "served":
                    # The time from the arrival to the first token of a streaming response, or to the
                    # complete response of a non-streaming one.
                    out.update(served=True, attempts=attempt + 1)
                    out["ttft" if item["stream"] else "response_time"] = round(rec["first"] - item["t"], 4)
                    if rec.get("complete") is not None:
                        out["complete"] = rec["complete"]
                    self.counts["served"] += 1
                    break
                if wait is None:
                    # A client that is rejected for the last time knows at once that its request has failed.
                    # A client whose timeout expires knows it then.
                    out.update(served=False, attempts=attempt + 1, failed_after=round(rec["end"] - item["t"], 4),
                               reason=why, status=rec.get("status"))
                    self.counts["failed"] += 1
                    break
                await asyncio.sleep(wait)
                attempt += 1
        finally:
            self.counts["active"] -= 1
            if "served" not in out:
                # The run ended while this request was active, between two attempts or during one
                # that had sent nothing back. Every request that arrives leaves one record.
                out.update(served=False, attempts=attempt + 1,
                           failed_after=round(self.now() - item["t"], 4), reason="unfinished")
                self.counts["unfinished"] += 1
            self.requests.write(json.dumps(out) + "\n")

    async def run(self, stop_at):
        connector = aiohttp.TCPConnector(limit=0, enable_cleanup_closed=True, ttl_dns_cache=300)
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=5)
        tasks = set()

        async def report():
            while True:
                await asyncio.sleep(1.0)
                self.attempts.flush()
                self.requests.flush()
                try:
                    self.stats.put_nowait({"k": self.k, **self.counts})
                except Exception:               # the queue is full: the next report replaces this one
                    pass

        reporter = asyncio.ensure_future(report())
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            for item in self.items:
                delay = item["t"] - self.now()
                if delay > 0:
                    await asyncio.sleep(delay)
                self.counts["arrived"] += 1
                task = asyncio.ensure_future(self.request(session, item))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
            while tasks and self.now() < stop_at:
                await asyncio.sleep(0.2)
            for task in list(tasks):            # the run is over: what is still active is recorded as unfinished
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        reporter.cancel()
        self.attempts.close()
        self.requests.close()
        self.stats.put({"k": self.k, **self.counts})


def worker_main(k, args, words, start, items, out_dir, stats, stop_at):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    asyncio.run(Worker(k, args, words, start, items, out_dir, stats).run(stop_at))


def merge(out_dir, name, n, key):
    """The records of the worker processes as one file, in the order of the requests."""
    rows = []
    for k in range(n):
        path = os.path.join(out_dir, "%s-%d.jsonl" % (name, k))
        if not os.path.exists(path):
            print("worker %d left no %s" % (k, name), file=sys.stderr)
            continue
        with open(path) as f:
            rows += [json.loads(line) for line in f]
        os.remove(path)
    rows.sort(key=key)
    with open(os.path.join(out_dir, name + ".jsonl"), "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in rows)
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--arrivals", required=True, help="CSV of requests (loadgen/make_arrivals.py)")
    ap.add_argument("--target", required=True, help="URL of the completions endpoint")
    ap.add_argument("--tokenize", required=True, help="URL of an engine's /tokenize endpoint, to build prompts of a given length")
    ap.add_argument("--model", required=True)
    ap.add_argument("--out", required=True, help="directory for the output files")
    ap.add_argument("--run-id", default="", help="name of the run, part of every request id; default: the name of --out")
    ap.add_argument("--processes", type=int, default=4)
    ap.add_argument("--start", type=float, default=0.0, help="start time in seconds since the epoch; default: --start-delay from now")
    ap.add_argument("--start-delay", type=float, default=5.0)
    ap.add_argument("--tail", type=float, default=130.0, help="seconds after the last arrival at which the run ends")
    ap.add_argument("--retries", type=int, default=2, help="retries of a rejected attempt")
    ap.add_argument("--retry-errors", action="store_true", help="also retry attempts that fail with another error")
    ap.add_argument("--backoff", type=float, default=0.5, help="wait before the first retry, seconds")
    ap.add_argument("--backoff-max", type=float, default=8.0)
    ap.add_argument("--jitter", type=float, default=0.25, help="largest random share by which a wait is reduced")
    ap.add_argument("--retry-after-cap", type=float, default=120.0, help="no retry after a hint longer than this")
    ap.add_argument("--stream-gap", type=float, default=30.0, help="longest gap between parts of a streaming response")
    ap.add_argument("--public-max-tokens", type=int, default=16384, help="max_tokens that the body shows; 0: the output length itself")
    ap.add_argument("--temperature", type=float, default=0.7)
    ap.add_argument("--header", action="append", default=[], metavar="NAME:VALUE", help="a header for every request; may be repeated")
    ap.add_argument("--timeout-class-header", default="", metavar="NAME",
                    help="header in which a client that states its timeout names the class of its timeout, such as t15")
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    args.run_id = args.run_id or os.path.basename(os.path.normpath(args.out))
    items = read_arrivals(args.arrivals)
    words = find_words(args.tokenize, args.model)
    start = args.start or time.time() + args.start_delay
    stop_at = (items[-1]["t"] if items else 0.0) + args.tail
    stats = multiprocessing.Queue(maxsize=64 * args.processes)
    workers = [multiprocessing.Process(target=worker_main, args=(k, args, words, start, items[k::args.processes], args.out, stats, stop_at))
               for k in range(args.processes)]
    for w in workers:
        w.start()
    print("%s: %d requests over %.0f s, start at %.3f" % (args.run_id, len(items), stop_at, start), flush=True)
    latest, last = {}, time.time()
    while any(w.is_alive() for w in workers):
        try:
            s = stats.get(timeout=0.5)
            latest[s["k"]] = s
        except Exception:
            pass
        if time.time() - last >= 10.0 and latest:
            last = time.time()
            total = {key: sum(s[key] for s in latest.values()) for key in ("arrived", "served", "failed", "active")}
            print("t=%6.0f s  arrived %d  served %d  failed %d  active %d" % (time.time() - start, *total.values()), flush=True)
    for w in workers:
        w.join()
    merge(args.out, "attempts", args.processes, lambda r: (r["request"], r["attempt"]))
    requests = merge(args.out, "requests", args.processes, lambda r: r["request"])
    served = [r for r in requests if r["served"]]
    unfinished = [r for r in requests if r.get("reason") == "unfinished"]
    summary = {"run_id": args.run_id, "start": start, "requests": len(items), "finished": len(requests),
               "served": len(served), "failed": len(requests) - len(served), "unfinished": len(unfinished),
               "arrivals": os.path.abspath(args.arrivals), "target": args.target, "model": args.model,
               "client": {k: getattr(args, k) for k in ("retries", "backoff", "backoff_max", "jitter", "retry_after_cap",
                                                        "stream_gap", "public_max_tokens")}}
    with open(os.path.join(args.out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print("%s: %d of %d requests served%s" % (args.run_id, len(served), len(requests),
          "" if not unfinished else "; %d were still active when the run ended (raise --tail)" % len(unfinished)),
          flush=True)


if __name__ == "__main__":
    main()
