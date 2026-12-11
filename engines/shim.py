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
"""A shim in front of one engine that sets the output length of each request.

    python3 engines/shim.py --listen 8001 --engine http://127.0.0.1:8101

The experiments replay requests whose prompt and output lengths come from a trace. A gateway must not
know how long a response will be, so a request does not show its output length in its body: it carries
a public max_tokens, and the output length that the trace records travels in the header x-output-tokens.
This shim stands between the gateway and the engine. For a request with that header, it sets max_tokens
and min_tokens to the value and ignore_eos to true, so that the engine generates exactly that many
tokens, and it removes the header. Everything else passes through unchanged, in both directions, and a
streaming response is forwarded part by part. When a client closes its connection, the shim closes the
connection to the engine, which ends the request there.

Every gateway of the comparison dispatches to the shims, one per replica, so that all of them see the
same requests and the same engines.
"""
import argparse
import asyncio
import json

import aiohttp
from aiohttp import web

OUTPUT_TOKENS_HEADER = "x-output-tokens"
HOP_HEADERS = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "proxy-authorization",
               "proxy-authenticate", "host", "content-length", OUTPUT_TOKENS_HEADER}


def with_output_length(raw, tokens):
    """The request body with the output length set to tokens."""
    body = json.loads(raw)
    body["max_tokens"], body["min_tokens"], body["ignore_eos"] = tokens, tokens, True
    return json.dumps(body).encode()


async def forward(request):
    app = request.app
    raw = await request.read()
    tokens = request.headers.get(OUTPUT_TOKENS_HEADER)
    if tokens and raw and request.method == "POST":
        try:
            raw = with_output_length(raw, max(1, int(tokens)))
        except (ValueError, TypeError):
            return web.json_response({"error": {"message": "the request body is not a JSON object", "type": "invalid_request_error"}}, status=400)
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_HEADERS}
    try:
        async with app["session"].request(request.method, app["engine"] + request.raw_path, data=raw or None, headers=headers) as upstream:
            response = web.StreamResponse(status=upstream.status, headers={
                k: v for k, v in upstream.headers.items() if k.lower() not in HOP_HEADERS})
            await response.prepare(request)
            async for part in upstream.content.iter_any():
                await response.write(part)
            await response.write_eof()
            return response
    except (ConnectionResetError, aiohttp.ClientConnectionError):
        # The client or the engine closed its connection. Leaving the block above has closed the other side.
        raise asyncio.CancelledError()


async def make_app(args):
    app = web.Application(client_max_size=256 << 20)
    app["engine"] = args.engine.rstrip("/")

    async def start(app):
        app["session"] = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                               timeout=aiohttp.ClientTimeout(total=None), auto_decompress=False)

    async def stop(app):
        await app["session"].close()

    app.on_startup.append(start)
    app.on_cleanup.append(stop)
    app.router.add_route("*", "/{path:.*}", forward)
    return app


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--host", default="0.0.0.0", help="address to listen on")
    ap.add_argument("--listen", type=int, required=True, help="port to listen on; gateways dispatch to it")
    ap.add_argument("--engine", required=True, help="base URL of the engine, for example http://127.0.0.1:8101")
    args = ap.parse_args()
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    web.run_app(make_app(args), host=args.host, port=args.listen, handler_cancellation=True, access_log=None, print=None)


if __name__ == "__main__":
    main()
