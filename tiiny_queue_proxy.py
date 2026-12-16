#!/usr/bin/env python3
"""Queue gateway that keeps a single-slot Tiiny inference runtime from being overrun.

Serves OpenAI (/v1/chat/completions, /v1/completions), Anthropic (/v1/messages) and
Ollama (/api/chat, /api/generate) callers through one shared queue.

- At most --max-slots requests reach the upstream at once; up to --max-queue more wait.
  Beyond that, or after --queue-timeout, callers get HTTP 429 + Retry-After (in their own
  API's error format) instead of an upstream failure such as HTTP 200 {"code": 150004}.
- Responses (SSE `stream: true`, Ollama NDJSON) are relayed chunk by chunk, never buffered.
- Waiting requests whose prompt prefix (leading system/developer messages or the top-level
  `system`, plus `tools`) hashes equal to the last dispatched request run first, so the
  backend can reuse its KV prefix; a request that has waited longer than --max-skew seconds
  is served first regardless.
- Request headers such as Authorization, x-api-key and anthropic-version pass through.
  --preserve-host forwards the caller's Host (or the host of an absolute-form target, when
  the gateway is used as HTTP_PROXY), so openai.api.tiiny, anthropic.api.tiiny and
  ollama.api.tiiny can all point at the gateway and reach the device IP;
  --upstream-host pins one Host value instead.
- GET /health and GET /metrics expose JSON telemetry.

Stdlib only, Python 3.10+.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import contextlib
import hashlib
import json
import math
import ssl
import time
from urllib.parse import urlsplit

MAX_HEADER = 64 * 1024
MAX_BODY = 32 * 1024 * 1024
PROMPT_PREFIX_CHARS = 1024
HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-connection", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "host", "content-length",
}
REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 411: "Length Required",
           413: "Payload Too Large", 429: "Too Many Requests", 502: "Bad Gateway"}


def api_of(path: str) -> str:
    if path.startswith("/api/"):
        return "ollama"
    if path == "/v1/messages" or path.startswith("/v1/messages/"):
        return "anthropic"
    return "openai"


def prefix_key(body: bytes, api: str = "openai") -> str:
    """Hash of the request part a backend can serve from a cached KV prefix ("" if none)."""
    try:
        req = json.loads(body)
    except ValueError:
        return ""
    if not isinstance(req, dict):
        return ""
    lead = []
    for msg in req.get("messages") or []:
        if not isinstance(msg, dict) or msg.get("role") not in ("system", "developer"):
            break
        lead.append(msg)
    system = req.get("system") if api != "openai" else None  # Anthropic /v1/messages, Ollama /api/generate
    prompt = req.get("prompt")
    prompt = prompt[:PROMPT_PREFIX_CHARS] if isinstance(prompt, str) else None
    if not lead and not system and not req.get("tools") and not prompt:
        return ""
    canon = {"api": api, "model": req.get("model"), "messages": lead, "system": system,
             "tools": req.get("tools"), "prompt": prompt}
    data = json.dumps(canon, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.blake2b(data, digest_size=8).hexdigest()


ANTHROPIC_ERROR_TYPES = {"rate_limit_exceeded": "rate_limit_error", "upstream_error": "api_error"}


def error_body(api: str, kind: str, message: str, code: str | None = None, **extra) -> dict:
    """Error payload in the shape the caller's SDK parses."""
    if api == "anthropic":
        return {"type": "error", "error": {"type": ANTHROPIC_ERROR_TYPES.get(kind, kind), "message": message}, **extra}
    if api == "ollama":
        return {"error": message, **extra}
    err = {"message": message, "type": kind}
    if code:
        err["code"] = code
    return {"error": err, **extra}


class Busy(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class Waiter:
    __slots__ = ("key", "t0", "fut")

    def __init__(self, key: str, fut: asyncio.Future) -> None:
        self.key, self.t0, self.fut = key, time.monotonic(), fut


class Scheduler:
    def __init__(self, slots: int, max_queue: int, max_skew: float) -> None:
        self.slots, self.max_queue, self.max_skew = slots, max_queue, max_skew
        self.active = 0
        self.queue: list[Waiter] = []
        self.last_key: str | None = None
        self.waits_ms: collections.deque[float] = collections.deque(maxlen=4096)
        self.service_s = 0.0  # EWMA of upstream service time
        self.stats = collections.Counter()

    def retry_after(self) -> int:
        estimate = (self.service_s or 1.0) * (len(self.queue) + 1) / self.slots
        return max(1, min(60, math.ceil(estimate)))

    def _start(self, key: str, waited_s: float) -> None:
        self.active += 1
        self.stats["dispatched"] += 1
        if key and key == self.last_key:
            self.stats["prefix_hits"] += 1
        self.last_key = key
        self.waits_ms.append(waited_s * 1000.0)

    def _pick(self) -> Waiter:
        oldest = self.queue[0]
        if time.monotonic() - oldest.t0 <= self.max_skew and self.last_key:
            for w in self.queue:
                if w.key == self.last_key:
                    return w
        return oldest

    async def acquire(self, key: str, timeout: float) -> None:
        self.stats["requests"] += 1
        if self.active < self.slots and not self.queue:
            self._start(key, 0.0)
            return
        if len(self.queue) >= self.max_queue:
            self.stats["rejected_queue_full"] += 1
            raise Busy("queue_full")
        w = Waiter(key, asyncio.get_running_loop().create_future())
        self.queue.append(w)
        try:
            await asyncio.wait_for(asyncio.shield(w.fut), timeout)
        except BaseException as exc:  # timeout or caller gone; a slot may have been granted meanwhile
            if w in self.queue:
                self.queue.remove(w)
            else:
                self.release(0.0)
            if isinstance(exc, asyncio.TimeoutError):
                self.stats["rejected_queue_timeout"] += 1
                raise Busy("queue_timeout") from None
            raise

    def release(self, service_s: float) -> None:
        self.active -= 1
        if service_s > 0:
            self.service_s = service_s if not self.service_s else 0.8 * self.service_s + 0.2 * service_s
        while self.active < self.slots and self.queue:
            w = self._pick()
            self.queue.remove(w)
            self._start(w.key, time.monotonic() - w.t0)
            w.fut.set_result(None)

    def snapshot(self) -> dict:
        waits = sorted(self.waits_ms)

        def pct(p: float) -> float:
            return round(waits[min(len(waits) - 1, int(p * len(waits)))], 1) if waits else 0.0

        s = self.stats
        return {
            "active_slots": self.active, "max_slots": self.slots,
            "queue_depth": len(self.queue), "max_queue": self.max_queue,
            "requests_total": s["requests"], "dispatched": s["dispatched"], "completed": s["completed"],
            "rejected_429": s["rejected_queue_full"] + s["rejected_queue_timeout"],
            "rejected_queue_full": s["rejected_queue_full"], "rejected_queue_timeout": s["rejected_queue_timeout"],
            "prefix_hits": s["prefix_hits"],
            "prefix_hit_rate": round(s["prefix_hits"] / s["dispatched"], 4) if s["dispatched"] else 0.0,
            "queue_wait_ms_p50": pct(0.50), "queue_wait_ms_p95": pct(0.95),
            "upstream_errors": s["upstream_errors"], "client_disconnects": s["client_disconnects"],
        }


class HTTPError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


async def read_request(reader: asyncio.StreamReader):
    head = await reader.readuntil(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    method, target, _ = lines[0].split(" ", 2)
    headers = [(k.strip(), v.strip()) for k, v in (ln.split(":", 1) for ln in lines[1:] if ":" in ln)]
    lower = {k.lower(): v for k, v in headers}
    if "chunked" in lower.get("transfer-encoding", "").lower():
        raise HTTPError(411, "chunked request bodies are not supported; send Content-Length")
    length = int(lower.get("content-length", "0") or 0)
    if length < 0 or length > MAX_BODY:
        raise HTTPError(413, "request body too large")
    return method, target, headers, await reader.readexactly(length)


async def send_json(writer: asyncio.StreamWriter, status: int, obj: dict, extra: dict | None = None) -> None:
    body = json.dumps(obj).encode()
    hdrs = {"Content-Type": "application/json", "Content-Length": str(len(body)), "Connection": "close", **(extra or {})}
    head = f"HTTP/1.1 {status} {REASONS.get(status, 'Error')}\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items())
    writer.write(head.encode("latin-1") + b"\r\n" + body)
    await writer.drain()


async def relay_body(r: asyncio.StreamReader, w: asyncio.StreamWriter, hdrs: dict) -> None:
    if "chunked" in hdrs.get("transfer-encoding", "").lower():
        while True:
            line = await r.readuntil(b"\r\n")
            w.write(line)
            size = int(line.split(b";", 1)[0].strip(), 16)
            if size == 0:
                while (trailer := await r.readuntil(b"\r\n")) != b"\r\n":
                    w.write(trailer)
                w.write(b"\r\n")
                await w.drain()
                return
            w.write(await r.readexactly(size + 2))
            await w.drain()
    remaining = int(hdrs["content-length"]) if "content-length" in hdrs else -1
    while remaining != 0:
        data = await r.read(65536 if remaining < 0 else min(65536, remaining))
        if not data:
            return
        w.write(data)
        await w.drain()
        remaining -= len(data) if remaining > 0 else 0


class Gateway:
    def __init__(self, upstream: str, max_slots: int = 1, max_queue: int = 16, queue_timeout: float = 120.0,
                 max_skew: float = 5.0, connect_timeout: float = 10.0, upstream_host: str | None = None,
                 preserve_host: bool = False) -> None:
        u = urlsplit(upstream)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise ValueError("upstream must be an http(s):// URL")
        self.host, self.netloc, self.base = u.hostname, u.netloc, u.path.rstrip("/")
        self.port = u.port or (443 if u.scheme == "https" else 80)
        self.ssl = ssl.create_default_context() if u.scheme == "https" else None
        self.queue_timeout, self.connect_timeout = queue_timeout, connect_timeout
        self.upstream_host, self.preserve_host = upstream_host, preserve_host
        self.sched = Scheduler(max_slots, max_queue, max_skew)

    async def start(self, host: str, port: int) -> asyncio.base_events.Server:
        return await asyncio.start_server(self.handle, host, port, limit=MAX_HEADER)

    def host_for(self, caller_host: str | None) -> str:
        if self.upstream_host:
            return self.upstream_host
        return caller_host if self.preserve_host and caller_host else self.netloc

    async def proxy(self, method: str, target: str, headers: list, body: bytes, client: asyncio.StreamWriter,
                    api: str = "openai", host: str | None = None) -> bool:
        """Relay one request; returns False if the upstream failed before a response head was sent."""
        sent = False
        try:
            r, w = await asyncio.wait_for(asyncio.open_connection(self.host, self.port, ssl=self.ssl),
                                          self.connect_timeout)
            try:
                lines = [f"{method} {self.base}{target} HTTP/1.1", f"Host: {host or self.netloc}",
                         f"Content-Length: {len(body)}", "Connection: close"]
                lines += [f"{k}: {v}" for k, v in headers if k.lower() not in HOP_BY_HOP]
                w.write(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body)
                await w.drain()
                status_line, *rest = (await r.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
                status = int(status_line.split()[1])
                pairs = [ln.split(":", 1) for ln in rest if ":" in ln]
                keep = [f"{k}:{v}" for k, v in pairs if k.strip().lower() not in ("connection", "keep-alive")]
                client.write(("\r\n".join([status_line, *keep, "Connection: close"]) + "\r\n\r\n").encode("latin-1"))
                sent = True
                await client.drain()
                if status >= 500:
                    self.sched.stats["upstream_errors"] += 1
                await relay_body(r, client, {k.strip().lower(): v.strip() for k, v in pairs})
            finally:
                w.close()
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError,
                ValueError, IndexError) as e:
            if sent:
                return True  # caller or upstream hung up mid-body; nothing more can be sent
            self.sched.stats["upstream_errors"] += 1
            with contextlib.suppress(Exception):
                await send_json(client, 502, error_body(api, "upstream_error", f"upstream error: {e!r}"))
            return False
        return True

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                method, target, headers, body = await read_request(reader)
            except HTTPError as e:
                await send_json(writer, e.status, error_body("openai", "invalid_request_error", str(e)))
                return
            caller_host = next((v for k, v in headers if k.lower() == "host"), None)
            if target.startswith("http://"):  # absolute-form: the gateway is the caller's HTTP proxy
                u = urlsplit(target)
                caller_host, target = u.netloc, (u.path or "/") + (f"?{u.query}" if u.query else "")
            path = target.split("?", 1)[0]
            api, host = api_of(path), self.host_for(caller_host)
            if method == "GET" and path in ("/health", "/metrics"):
                snap = self.sched.snapshot()
                if path == "/health":
                    snap = {"status": "ok", "active_slots": snap["active_slots"], "queue_depth": snap["queue_depth"]}
                await send_json(writer, 200, snap)
                return
            if method != "POST":  # /v1/models and other reads do not occupy a generation slot
                await self.proxy(method, target, headers, body, writer, api, host)
                return
            acquire = asyncio.ensure_future(self.sched.acquire(prefix_key(body, api), self.queue_timeout))
            gone = asyncio.ensure_future(reader.read(1))  # completes only if the caller hangs up
            await asyncio.wait({acquire, gone}, return_when=asyncio.FIRST_COMPLETED)
            gone.cancel()
            if not acquire.done():
                acquire.cancel()
                with contextlib.suppress(asyncio.CancelledError, Busy):
                    await acquire
                self.sched.stats["client_disconnects"] += 1
                return
            try:
                acquire.result()
            except Busy as b:
                retry = self.sched.retry_after()
                await send_json(writer, 429, error_body(api, "rate_limit_exceeded",
                                                        f"gateway busy ({b.code}); retry after {retry}s",
                                                        b.code, retry_after=retry), {"Retry-After": str(retry)})
                return
            t0 = time.monotonic()
            try:
                if await self.proxy(method, target, headers, body, writer, api, host):
                    self.sched.stats["completed"] += 1
            finally:
                self.sched.release(time.monotonic() - t0)
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, ValueError):
            pass
        finally:
            writer.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--upstream", required=True, help="device URL, e.g. http://192.168.1.50 (port 80)")
    ap.add_argument("--listen", default="127.0.0.1:8080", help="host:port (default loopback only; :80 needs privileges)")
    ap.add_argument("--upstream-host", default=None, help="Host header sent upstream (default: the --upstream host)")
    ap.add_argument("--preserve-host", action="store_true",
                    help="forward the caller's Host (e.g. anthropic.api.tiiny) instead; --upstream-host wins")
    ap.add_argument("--max-slots", type=int, default=1)
    ap.add_argument("--max-queue", type=int, default=16)
    ap.add_argument("--queue-timeout", type=float, default=120.0, help="seconds a request may wait for a slot")
    ap.add_argument("--max-skew", type=float, default=5.0, help="seconds after which FIFO order overrides prefix grouping")
    args = ap.parse_args()
    if args.max_slots < 1 or args.max_queue < 0:
        ap.error("--max-slots must be >= 1 and --max-queue >= 0")
    host, _, port = args.listen.rpartition(":")

    async def run() -> None:
        gw = Gateway(args.upstream, args.max_slots, args.max_queue, args.queue_timeout, args.max_skew,
                     upstream_host=args.upstream_host, preserve_host=args.preserve_host)
        server = await gw.start(host or "127.0.0.1", int(port))
        print(f"tiiny_queue_proxy listening on {args.listen} -> {args.upstream}", flush=True)
        async with server:
            await server.serve_forever()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
