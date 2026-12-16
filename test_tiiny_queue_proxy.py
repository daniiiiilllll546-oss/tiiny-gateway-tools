"""Proof tests for tiiny_queue_proxy against a mock single-slot upstream (stdlib unittest; pytest also works)."""

from __future__ import annotations

import asyncio
import json
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from tiiny_queue_proxy import Gateway, api_of, prefix_key  # noqa: E402

FAIL_150004 = {"code": 150004, "message": "The operation failed to complete."}


class MockSingleSlotUpstream:
    """Behaves like the device runtime: one request at a time, HTTP 200 + code 150004 on overlap."""

    def __init__(self, service: float = 0.15, chunks: int = 5, chunk_delay: float = 0.08) -> None:
        self.service, self.chunks, self.chunk_delay = service, chunks, chunk_delay
        self.inflight = self.max_inflight = self.errors_150004 = 0
        self.order: list[tuple[str, str]] = []
        self.seen: list[tuple[str, dict]] = []  # (path, lower-cased request headers) of every request
        self.last_chunk_sent_at = 0.0

    async def start(self) -> int:
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    @staticmethod
    async def reply(writer, status: int, obj: dict) -> None:
        body = json.dumps(obj).encode()
        writer.write(f"HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                     f"Connection: keep-alive\r\n\r\n".encode() + body)
        await writer.drain()

    async def handle(self, reader, writer) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            method, path, _ = head.split("\r\n", 1)[0].split(" ", 2)
            hdrs = {k.strip().lower(): v.strip() for k, v in (ln.split(":", 1) for ln in head.split("\r\n")[1:] if ":" in ln)}
            body = await reader.readexactly(int(hdrs.get("content-length", 0)))
            self.seen.append((path, hdrs))
            if method == "GET" and path == "/v1/models":
                await self.reply(writer, 200, {"object": "list", "data": [{"id": "mock", "object": "model"}]})
                return
            req = json.loads(body)
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            try:
                if self.inflight > 1:
                    self.errors_150004 += 1
                    await self.reply(writer, 200, FAIL_150004)
                    return
                msgs = req.get("messages", [])
                system = req.get("system") or (msgs[0]["content"] if msgs and msgs[0]["role"] == "system" else "")
                tag = (system, msgs[-1]["content"] if msgs else req.get("prompt", ""))
                self.order.append(tag)
                ollama = path.startswith("/api/")
                if req.get("stream", ollama):  # Ollama streams unless told otherwise
                    ctype = b"application/x-ndjson" if ollama else b"text/event-stream"
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: %s\r\nCache-Control: no-cache\r\n"
                                 b"Transfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n" % ctype)
                    for i in range(self.chunks):
                        await asyncio.sleep(self.chunk_delay)
                        event = self.event(path, f"t{i}")
                        writer.write(b"%x\r\n%s\r\n" % (len(event), event))
                        await writer.drain()
                    self.last_chunk_sent_at = time.monotonic()
                    done = self.event(path, None)
                    writer.write(b"%x\r\n%s\r\n0\r\n\r\n" % (len(done), done))
                    await writer.drain()
                else:
                    await asyncio.sleep(self.service)
                    text = f"ok:{tag[1]}"
                    if path == "/v1/messages":
                        out = {"type": "message", "role": "assistant", "content": [{"type": "text", "text": text}]}
                    elif ollama:
                        out = {"message": {"role": "assistant", "content": text}, "done": True}
                    else:
                        out = {"choices": [{"message": {"role": "assistant", "content": text}}]}
                    await self.reply(writer, 200, out)
            finally:
                self.inflight -= 1
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


    @staticmethod
    def event(path: str, text: str | None) -> bytes:
        """One streamed event in the wire format of the endpoint; text=None is the final event."""
        if path.startswith("/api/"):
            return json.dumps({"message": {"content": text or ""}, "done": text is None}).encode() + b"\n"
        if path == "/v1/messages":
            if text is None:
                return b'event: message_stop\ndata: {"type": "message_stop"}\n\n'
            data = {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}
            return b"event: content_block_delta\ndata: " + json.dumps(data).encode() + b"\n\n"
        if text is None:
            return b"data: [DONE]\n\n"
        return b"data: " + json.dumps({"choices": [{"delta": {"content": text}}]}).encode() + b"\n\n"


class Resp:
    def __init__(self, status: int, headers: dict, body: bytes, chunks: list[tuple[float, bytes]]) -> None:
        self.status, self.headers, self.body, self.chunks = status, headers, body, chunks

    def json(self) -> dict:
        return json.loads(self.body)


async def call(port: int, method: str, path: str, body: dict | None = None, headers: dict | None = None) -> Resp:
    r, w = await asyncio.open_connection("127.0.0.1", port)
    data = json.dumps(body).encode() if body is not None else b""
    extra = "".join(f"{k}: {v}\r\n" for k, v in {"Host": "test", **(headers or {})}.items())
    w.write(f"{method} {path} HTTP/1.1\r\n{extra}Content-Type: application/json\r\n"
            f"Content-Length: {len(data)}\r\n\r\n".encode() + data)
    await w.drain()
    head = (await r.readuntil(b"\r\n\r\n")).decode()
    lines = head.split("\r\n")
    status = int(lines[0].split()[1])
    headers = {k.strip().lower(): v.strip() for k, v in (ln.split(":", 1) for ln in lines[1:] if ":" in ln)}
    chunks: list[tuple[float, bytes]] = []
    if headers.get("transfer-encoding", "").lower() == "chunked":
        while (size := int((await r.readuntil(b"\r\n")).strip(), 16)) != 0:
            chunks.append((time.monotonic(), (await r.readexactly(size + 2))[:-2]))
        await r.readuntil(b"\r\n")
        payload = b"".join(c for _, c in chunks)
    elif "content-length" in headers:
        payload = await r.readexactly(int(headers["content-length"]))
    else:
        payload = await r.read()
    w.close()
    return Resp(status, headers, payload, chunks)


def chat(system: str, user: str, stream: bool = False) -> dict:
    return {"model": "mock", "stream": stream,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]}


ANTHROPIC_HEADERS = {"x-api-key": "sk-ant-test", "anthropic-version": "2023-06-01"}


def messages(system: str, user: str, stream: bool = False, tools: list | None = None) -> dict:
    req = {"model": "mock", "max_tokens": 64, "stream": stream, "system": system,
           "messages": [{"role": "user", "content": user}]}
    if tools:
        req["tools"] = tools
    return req


def mixed_callers(port: int) -> list:
    """8 concurrent callers: 4 OpenAI (chat + completions, streaming and not) and 4 Anthropic."""
    return [
        call(port, "POST", "/v1/chat/completions", chat("S0", "oa0", stream=True)),
        call(port, "POST", "/v1/chat/completions", chat("S1", "oa1")),
        call(port, "POST", "/v1/completions", {"model": "mock", "prompt": "oa2"}),
        call(port, "POST", "/v1/completions", {"model": "mock", "prompt": "oa3", "stream": True}),
        call(port, "POST", "/v1/messages", messages("S0", "an0", stream=True), ANTHROPIC_HEADERS),
        call(port, "POST", "/v1/messages", messages("S1", "an1"), ANTHROPIC_HEADERS),
        call(port, "POST", "/v1/messages", messages("S0", "an2", stream=True), ANTHROPIC_HEADERS),
        call(port, "POST", "/v1/messages", messages("S1", "an3"), ANTHROPIC_HEADERS),
    ]


class ProxyTest(unittest.IsolatedAsyncioTestCase):
    async def make(self, **kw) -> int:
        self.gw = Gateway(f"http://127.0.0.1:{self.up_port}", **kw)
        self.gw_server = await self.gw.start("127.0.0.1", 0)
        return self.gw_server.sockets[0].getsockname()[1]

    async def asyncSetUp(self) -> None:
        self.up = MockSingleSlotUpstream()
        self.up_port = await self.up.start()

    async def asyncTearDown(self) -> None:
        for srv in (getattr(self, "gw_server", None), self.up.server):
            if srv:
                srv.close()
                await srv.wait_closed()

    async def wait_started(self, n: int) -> None:
        while len(self.up.order) < n:
            await asyncio.sleep(0.005)

    async def test_control_direct_overlap_hits_150004(self):
        """Control: the mock really fails like the device when callers overlap without the proxy."""
        res = await asyncio.gather(*(call(self.up_port, "POST", "/v1/chat/completions", chat("S", f"u{i}"))
                                     for i in range(8)))
        self.assertTrue(all(r.status == 200 for r in res))
        self.assertGreaterEqual(sum(r.body and r.json().get("code") == 150004 for r in res), 1)

    async def test_eight_concurrent_callers_zero_150004(self):
        port = await self.make(max_slots=1, max_queue=16)
        reqs = [chat(f"S{i % 3}", f"u{i}", stream=i % 2 == 0) for i in range(8)]
        res = await asyncio.gather(*(call(port, "POST", "/v1/chat/completions", r) for r in reqs))
        for i, r in enumerate(res):
            self.assertEqual(r.status, 200)
            self.assertNotIn(b"150004", r.body)
            if i % 2 == 0:
                self.assertEqual(r.headers["content-type"], "text/event-stream")
                self.assertTrue(r.body.endswith(b"data: [DONE]\n\n"))
            else:
                self.assertEqual(r.json()["choices"][0]["message"]["content"], f"ok:u{i}")
        self.assertEqual((self.up.errors_150004, self.up.max_inflight, len(self.up.order)), (0, 1, 8))
        m = (await call(port, "GET", "/metrics")).json()
        self.assertEqual((m["completed"], m["rejected_429"], m["active_slots"], m["queue_depth"]), (8, 0, 0, 0))

    async def test_control_direct_mixed_overlap_hits_150004(self):
        """Control: the same mixed OpenAI + Anthropic burst collides when it bypasses the gateway."""
        res = await asyncio.gather(*mixed_callers(self.up_port))
        self.assertGreaterEqual(sum(b"150004" in r.body for r in res), 1)
        self.assertGreaterEqual(self.up.errors_150004, 1)

    async def test_eight_concurrent_mixed_openai_anthropic_zero_150004(self):
        port = await self.make(max_slots=1, max_queue=16)
        res = await asyncio.gather(*mixed_callers(port))
        for r in res:
            self.assertEqual(r.status, 200)
            self.assertNotIn(b"150004", r.body)
        self.assertTrue(res[0].body.endswith(b"data: [DONE]\n\n"))
        self.assertEqual(res[1].json()["choices"][0]["message"]["content"], "ok:oa1")
        for i in (4, 6):
            self.assertEqual(res[i].headers["content-type"], "text/event-stream")
            self.assertEqual(len(res[i].chunks), 6)
            self.assertTrue(res[i].body.endswith(b'event: message_stop\ndata: {"type": "message_stop"}\n\n'))
        for i in (5, 7):
            self.assertEqual(res[i].json()["content"][0]["text"], f"ok:an{i - 4}")
        self.assertEqual((self.up.errors_150004, self.up.max_inflight, len(self.up.order)), (0, 1, 8))
        anthropic = [h for path, h in self.up.seen if path == "/v1/messages"]
        self.assertEqual(len(anthropic), 4)
        for h in anthropic:
            self.assertEqual((h["x-api-key"], h["anthropic-version"]), ("sk-ant-test", "2023-06-01"))
        m = (await call(port, "GET", "/metrics")).json()
        self.assertEqual((m["completed"], m["rejected_429"], m["active_slots"], m["queue_depth"]), (8, 0, 0, 0))

    async def test_ollama_chat_and_generate_are_queued_and_streamed(self):
        self.up.chunk_delay = 0.1
        port = await self.make(max_slots=1, max_queue=16)
        t0 = time.monotonic()
        res = await asyncio.gather(
            call(port, "POST", "/api/chat", {"model": "mock", "messages": [{"role": "system", "content": "S"},
                                                                           {"role": "user", "content": "c0"}]}),
            call(port, "POST", "/api/generate", {"model": "mock", "system": "S", "prompt": "g0"}),
            call(port, "POST", "/api/chat", {"model": "mock", "stream": False,
                                             "messages": [{"role": "user", "content": "c1"}]}),
            call(port, "POST", "/v1/chat/completions", chat("S", "oa", stream=True)),
        )
        self.assertEqual((self.up.errors_150004, self.up.max_inflight), (0, 1))
        for r in res[:2]:
            self.assertEqual((r.status, r.headers["content-type"]), (200, "application/x-ndjson"))
            lines = [json.loads(c) for _, c in r.chunks]
            self.assertEqual(len(lines), 6)  # each NDJSON line relayed as its own chunk
            self.assertTrue(lines[-1]["done"])
            self.assertLess(r.chunks[0][0] - t0, r.chunks[-1][0] - t0 - 0.3)  # first line well before the last
        self.assertEqual(res[2].json()["message"]["content"], "ok:c1")
        self.assertEqual(res[3].status, 200)

    async def test_429_uses_each_apis_error_shape(self):
        port = await self.make(max_slots=1, max_queue=0)
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "b", stream=True)))
        await self.wait_started(1)
        oa, an, ol = await asyncio.gather(
            call(port, "POST", "/v1/chat/completions", chat("Y", "o")),
            call(port, "POST", "/v1/messages", messages("Y", "a"), ANTHROPIC_HEADERS),
            call(port, "POST", "/api/generate", {"model": "mock", "prompt": "g"}),
        )
        for r in (oa, an, ol):
            self.assertEqual(r.status, 429)
            self.assertEqual(r.json()["retry_after"], int(r.headers["retry-after"]))
        self.assertEqual((oa.json()["error"]["type"], oa.json()["error"]["code"]), ("rate_limit_exceeded", "queue_full"))
        self.assertEqual((an.json()["type"], an.json()["error"]["type"]), ("error", "rate_limit_error"))
        self.assertIn("queue_full", ol.json()["error"])
        await blocker

    async def test_host_header_default_pinned_and_preserved(self):
        expected = {}
        for name, kw in (("default", {}), ("pinned", {"upstream_host": "openai.api.tiiny"}),
                         ("preserved", {"preserve_host": True})):
            port = await self.make(**kw)
            await call(port, "POST", "/v1/messages", messages("S", name),
                       {**ANTHROPIC_HEADERS, "Host": "anthropic.api.tiiny"})
            expected[name] = self.up.seen[-1][1]["host"]
            self.gw_server.close()
            await self.gw_server.wait_closed()
        self.assertEqual(expected, {"default": f"127.0.0.1:{self.up_port}", "pinned": "openai.api.tiiny",
                                    "preserved": "anthropic.api.tiiny"})

    async def test_absolute_form_target_as_http_proxy(self):
        """HTTP_PROXY=http://gateway clients send absolute URLs; the path and host are split out."""
        port = await self.make(preserve_host=True)
        r = await call(port, "POST", "http://ollama.api.tiiny/api/chat?x=1",
                       {"model": "mock", "stream": False, "messages": [{"role": "user", "content": "p"}]},
                       {"Host": "ollama.api.tiiny"})
        self.assertEqual((r.status, r.json()["message"]["content"]), (200, "ok:p"))
        self.assertEqual(self.up.seen[-1][0], "/api/chat?x=1")
        self.assertEqual(self.up.seen[-1][1]["host"], "ollama.api.tiiny")

    async def _interleaved(self, max_skew: float) -> list[str]:
        port = await self.make(max_slots=1, max_queue=16, max_skew=max_skew)
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "blocker", stream=True)))
        await self.wait_started(1)
        tasks = []
        for i, system in enumerate("ABABAB"):
            tasks.append(asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat(system, f"{system}{i}"))))
            await asyncio.sleep(0.02)  # fix arrival order
        res = await asyncio.gather(blocker, *tasks)
        self.assertTrue(all(r.status == 200 for r in res))
        self.assertEqual(self.up.errors_150004, 0)
        return [system for system, _ in self.up.order]

    async def test_prefix_grouping_runs_matching_prefixes_back_to_back(self):
        order = await self._interleaved(max_skew=30.0)
        self.assertEqual(order, ["X", "A", "A", "A", "B", "B", "B"])
        m = self.gw.sched.snapshot()
        self.assertEqual((m["dispatched"], m["prefix_hits"]), (7, 4))
        self.assertGreater(m["queue_wait_ms_p95"], m["queue_wait_ms_p50"])

    async def test_anti_starvation_aging_falls_back_to_fifo(self):
        order = await self._interleaved(max_skew=0.0)
        self.assertEqual(order, ["X", "A", "B", "A", "B", "A", "B"])

    async def test_queue_overflow_returns_429_with_retry_after(self):
        port = await self.make(max_slots=1, max_queue=2)
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "b", stream=True)))
        await self.wait_started(1)
        queued = [asyncio.ensure_future(call(port, "POST", "/v1/completions", {"prompt": f"q{i}"})) for i in range(2)]
        while self.gw.sched.snapshot()["queue_depth"] < 2:
            await asyncio.sleep(0.005)
        overflow = await asyncio.gather(*(call(port, "POST", "/v1/chat/completions", chat("Y", f"o{i}")) for i in range(3)))
        for r in overflow:
            self.assertEqual(r.status, 429)
            self.assertGreaterEqual(int(r.headers["retry-after"]), 1)
            body = r.json()
            self.assertEqual(body["error"]["code"], "queue_full")
            self.assertEqual(body["retry_after"], int(r.headers["retry-after"]))
        self.assertTrue(all(r.status == 200 for r in await asyncio.gather(blocker, *queued)))
        m = (await call(port, "GET", "/metrics")).json()
        self.assertEqual((m["rejected_429"], m["rejected_queue_full"], m["completed"]), (3, 3, 3))
        self.assertEqual(self.up.errors_150004, 0)

    async def test_queue_timeout_returns_429(self):
        port = await self.make(max_slots=1, max_queue=4, queue_timeout=0.15)
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "b", stream=True)))
        await self.wait_started(1)
        t0 = time.monotonic()
        r = await call(port, "POST", "/v1/chat/completions", chat("Y", "late"))
        self.assertEqual((r.status, r.json()["error"]["code"]), (429, "queue_timeout"))
        self.assertLess(time.monotonic() - t0, 0.35)
        self.assertEqual((await blocker).status, 200)
        self.assertEqual(self.gw.sched.snapshot()["queue_depth"], 0)

    async def test_sse_chunks_arrive_incrementally(self):
        self.up.chunk_delay = 0.15
        port = await self.make()
        t0 = time.monotonic()
        r = await call(port, "POST", "/v1/chat/completions", chat("S", "hi", stream=True))
        t_end = time.monotonic()
        events = [c for _, c in r.chunks]
        self.assertEqual(len(events), 6)  # 5 deltas + [DONE], each relayed as its own chunk
        first_at = r.chunks[0][0]
        self.assertLess(first_at, self.up.last_chunk_sent_at)  # first token reached the caller before upstream finished
        self.assertLess(first_at - t0, 0.5 * (t_end - t0))
        gaps = [b[0] - a[0] for a, b in zip(r.chunks, r.chunks[1:5])]
        self.assertTrue(all(g > 0.08 for g in gaps), gaps)

    async def test_models_health_and_metrics_not_gated(self):
        port = await self.make()
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "b", stream=True)))
        await self.wait_started(1)
        models = await call(port, "GET", "/v1/models")
        self.assertEqual((models.status, models.json()["data"][0]["id"]), (200, "mock"))
        health = (await call(port, "GET", "/health")).json()
        self.assertEqual((health["status"], health["active_slots"]), ("ok", 1))
        metrics = (await call(port, "GET", "/metrics")).json()
        for key in ("active_slots", "queue_depth", "prefix_hit_rate", "rejected_429", "queue_wait_ms_p50", "queue_wait_ms_p95"):
            self.assertIn(key, metrics)
        await blocker

    async def test_caller_disconnect_while_queued_frees_its_place(self):
        port = await self.make(max_queue=1)
        blocker = asyncio.ensure_future(call(port, "POST", "/v1/chat/completions", chat("X", "b", stream=True)))
        await self.wait_started(1)
        _, w = await asyncio.open_connection("127.0.0.1", port)
        data = json.dumps(chat("Y", "gone")).encode()
        w.write(b"POST /v1/chat/completions HTTP/1.1\r\nContent-Length: %d\r\n\r\n%s" % (len(data), data))
        await w.drain()
        while self.gw.sched.snapshot()["queue_depth"] < 1:
            await asyncio.sleep(0.005)
        w.close()
        while self.gw.sched.snapshot()["queue_depth"]:
            await asyncio.sleep(0.005)
        await blocker
        m = self.gw.sched.snapshot()
        self.assertEqual((m["client_disconnects"], m["active_slots"], m["dispatched"]), (1, 0, 1))
        self.assertEqual(len(self.up.order), 1)

    async def test_upstream_down_returns_502(self):
        self.up.server.close()
        await self.up.server.wait_closed()
        port = await self.make()
        r = await call(port, "POST", "/v1/chat/completions", chat("S", "x"))
        self.assertEqual((r.status, r.json()["error"]["type"]), (502, "upstream_error"))
        self.assertEqual(self.gw.sched.snapshot()["active_slots"], 0)


class PrefixKeyTest(unittest.TestCase):
    def test_prefix_key(self):
        tools = [{"type": "function", "function": {"name": "f"}}]
        a = prefix_key(json.dumps({**chat("sys", "one"), "tools": tools}).encode())
        b = prefix_key(json.dumps({**chat("sys", "two"), "tools": tools}).encode())
        self.assertEqual(a, b)
        self.assertNotEqual(a, prefix_key(json.dumps(chat("sys", "one")).encode()))
        self.assertNotEqual(a, prefix_key(json.dumps({**chat("other", "one"), "tools": tools}).encode()))
        self.assertEqual(prefix_key(json.dumps({"messages": [{"role": "user", "content": "x"}]}).encode()), "")
        self.assertEqual(prefix_key(b"not json"), "")

    def test_prefix_key_anthropic_and_ollama(self):
        tools = [{"name": "f", "input_schema": {"type": "object"}}]
        key = lambda req, api: prefix_key(json.dumps(req).encode(), api)  # noqa: E731
        a = key(messages("sys", "one", tools=tools), "anthropic")
        self.assertEqual(a, key(messages("sys", "two", tools=tools), "anthropic"))
        self.assertNotEqual(a, key(messages("sys", "one"), "anthropic"))
        self.assertNotEqual(a, key(messages("other", "one", tools=tools), "anthropic"))
        blocks = [{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral"}}]
        self.assertNotEqual(key(messages(blocks, "x"), "anthropic"), "")
        self.assertEqual(key({"model": "m", "messages": [{"role": "user", "content": "x"}]}, "anthropic"), "")
        g = key({"model": "m", "system": "S", "prompt": "hello"}, "ollama")
        self.assertEqual(g, key({"model": "m", "system": "S", "prompt": "hello", "options": {"seed": 1}}, "ollama"))
        self.assertNotEqual(g, key({"model": "m", "system": "T", "prompt": "hello"}, "ollama"))
        self.assertNotEqual(key(chat("S", "x"), "openai"), key(chat("S", "x"), "ollama"))  # APIs never share a key

    def test_api_of(self):
        self.assertEqual([api_of(p) for p in ("/v1/chat/completions", "/v1/completions", "/v1/messages",
                                              "/v1/messages/count_tokens", "/api/chat", "/api/generate")],
                         ["openai", "openai", "anthropic", "anthropic", "ollama", "ollama"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
