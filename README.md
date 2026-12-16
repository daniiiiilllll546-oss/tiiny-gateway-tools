# tiiny-gateway-tools

Two small, stdlib-only tools for the Tiiny Pocket stack.

## `tiiny_queue_proxy.py`: queue gateway

Keeps a single-slot inference runtime from being overrun by concurrent callers.

- Serves OpenAI (`/v1/chat/completions`, `/v1/completions`), Anthropic (`/v1/messages`) and Ollama (`/api/chat`, `/api/generate`) through one shared queue.
- At most `--max-slots` requests reach the device at once. Up to `--max-queue` more wait. Beyond that, or after `--queue-timeout`, callers get `429` + `Retry-After` in their own API's error format instead of an upstream error such as `HTTP 200 {"code": 150004}`.
- Waiting requests that share a system prompt and tools with the last dispatched request run first, so the backend can reuse its KV prefix. A request waiting longer than `--max-skew` seconds is served first regardless.
- SSE and NDJSON responses are relayed unbuffered. `Authorization`, `x-api-key` and `anthropic-version` pass through.
- `GET /health` and `GET /metrics` return JSON telemetry.

```bash
python3 tiiny_queue_proxy.py --upstream http://<device-ip> --listen 127.0.0.1:8080
```

Python 3.10+, no dependencies. Tests (19, against a mock upstream that fails on overlap like the device does):

```bash
python3 -m unittest -v test_tiiny_queue_proxy
```

## `prototype/`: 4 KiB weight realigner

Supports the `--align-4k` RFC for `tiiny-export`. `realign_weight_package.py` rewrites a Craft `weights.bin` / `weights.bin.json` pair so every weight starts on a 4096-byte boundary. Payload bytes are copied verbatim, aliased ranges stay shared, and a second run gives identical output.

`reader_check.cpp` links the runtime's own `direct/weight_package.cpp` (build it with ASan/UBSan) to confirm the runtime's reader accepts the rewritten package and sees the same hashes, sizes and payload checksums. The reader test is skipped if the `reader_check` binary isn't built next to the tests.

```bash
python3 prototype/test_realign_weight_package.py
```

Test fixtures are synthetic packages in the reader's schema, not SDK output, and nothing here measures load time.
