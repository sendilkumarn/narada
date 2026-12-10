"""A stdlib-only mock of the OpenAI Chat Completions and Anthropic Messages APIs.

It serves ``POST /v1/chat/completions`` and ``POST /v1/messages`` in the
providers' documented wire formats, including server-sent event streams, and
records every request it receives so the smoke test can inspect them.

Run it alone with ``python mock_provider.py [port]``. It prints the bound
address. The smoke test imports it and runs it in a thread.
"""

from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

OPENAI_KEY = "placeholder-openai-provider-key"
ANTHROPIC_KEY = "placeholder-anthropic-provider-key"

TEXT = "Hello from the mock provider."
CREATED = 1767225600


def _compact(value: object) -> str:
    return json.dumps(value, separators=(",", ":"))


def _tool_arguments(index: int) -> dict:
    return {"city": ["Paris", "Rome"][index % 2]}


class Recorded:
    """One request the mock received."""

    def __init__(self, path: str, headers: dict[str, str], body: dict) -> None:
        self.path = path
        self.headers = headers
        self.body = body


class MockProvider:
    """Runs the mock server in a daemon thread."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self.requests: list[Recorded] = []
        self._lock = threading.Lock()
        mock = self

        class Handler(_Handler):
            provider = mock

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def address(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> "MockProvider":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def record(self, request: Recorded) -> None:
        with self._lock:
            self.requests.append(request)

    def take(self) -> list[Recorded]:
        with self._lock:
            taken, self.requests = self.requests, []
            return taken


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    provider: MockProvider

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw)
        except ValueError:
            self._json(400, {"error": {"message": "invalid JSON", "type": "invalid_request_error"}})
            return
        headers = {name.lower(): value for name, value in self.headers.items()}
        self.provider.record(Recorded(self.path, headers, body))
        if self.path == "/v1/chat/completions":
            if headers.get("authorization") != f"Bearer {OPENAI_KEY}":
                self._json(401, {"error": {"message": "bad key", "type": "invalid_request_error"}})
            else:
                self._openai(body)
        elif self.path == "/v1/messages":
            if headers.get("x-api-key") != ANTHROPIC_KEY or "authorization" in headers:
                self._json(
                    401,
                    {"type": "error", "error": {"type": "authentication_error", "message": "bad key"}},
                )
            else:
                self._anthropic(body)
        else:
            self._json(404, {"error": {"message": "not found", "type": "invalid_request_error"}})

    # Transport helpers

    def _json(self, status: int, value: object, extra: dict[str, str] | None = None) -> None:
        payload = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        for name, header in (extra or {}).items():
            self.send_header(name, header)
        self.end_headers()
        self.wfile.write(payload)

    def _sse(self, events: list[str], extra: dict[str, str]) -> None:
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.send_header("transfer-encoding", "chunked")
        for name, header in extra.items():
            self.send_header(name, header)
        self.end_headers()
        for event in events:
            data = event.encode()
            self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
            self.wfile.flush()
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    # OpenAI Chat Completions

    def _openai(self, body: dict) -> None:
        extra = {"x-request-id": "req_mock_openai", "openai-processing-ms": "1"}
        model = body.get("model", "mock-model")
        tools = bool(body.get("tools"))
        usage = {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18}
        if not body.get("stream"):
            if tools:
                message = {
                    "role": "assistant",
                    "content": None,
                    "refusal": None,
                    "tool_calls": [
                        {
                            "id": "call_mock_0",
                            "type": "function",
                            "function": {"name": "get_weather", "arguments": _compact(_tool_arguments(0))},
                        }
                    ],
                }
                finish = "tool_calls"
            else:
                message = {"role": "assistant", "content": TEXT, "refusal": None}
                finish = "stop"
            self._json(
                200,
                {
                    "id": "chatcmpl-mock",
                    "object": "chat.completion",
                    "created": CREATED,
                    "model": model,
                    "choices": [{"index": 0, "message": message, "logprobs": None, "finish_reason": finish}],
                    "usage": usage,
                },
                extra,
            )
            return

        include_usage = (body.get("stream_options") or {}).get("include_usage") is True
        base = {"id": "chatcmpl-mock", "object": "chat.completion.chunk", "created": CREATED, "model": model}

        def chunk(delta: dict, finish: str | None = None) -> str:
            value = dict(base, choices=[{"index": 0, "delta": delta, "logprobs": None, "finish_reason": finish}])
            if include_usage:
                value["usage"] = None
            return f"data: {_compact(value)}\n\n"

        events = [chunk({"role": "assistant", "content": ""})]
        if tools:
            for index in range(2):
                arguments = _compact(_tool_arguments(index))
                events.append(
                    chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": index,
                                    "id": f"call_mock_{index}",
                                    "type": "function",
                                    "function": {"name": "get_weather", "arguments": ""},
                                }
                            ]
                        }
                    )
                )
                half = len(arguments) // 2
                for part in (arguments[:half], arguments[half:]):
                    events.append(chunk({"tool_calls": [{"index": index, "function": {"arguments": part}}]}))
            events.append(chunk({}, "tool_calls"))
        else:
            for word in TEXT.split(" "):
                events.append(chunk({"content": word if word == TEXT.split(" ")[0] else " " + word}))
            events.append(chunk({}, "stop"))
        if include_usage:
            events.append(f"data: {_compact(dict(base, choices=[], usage=usage))}\n\n")
        events.append("data: [DONE]\n\n")
        self._sse(events, extra)

    # Anthropic Messages

    def _anthropic(self, body: dict) -> None:
        extra = {"request-id": "req_mock_anthropic", "anthropic-ratelimit-requests-limit": "1000"}
        model = body.get("model", "mock-model")
        tools = bool(body.get("tools"))
        message = {"id": "msg_mock", "type": "message", "role": "assistant", "model": model}
        if not body.get("stream"):
            content = [{"type": "text", "text": TEXT}]
            if tools:
                content.append(
                    {"type": "tool_use", "id": "toolu_mock_0", "name": "get_weather", "input": _tool_arguments(0)}
                )
            self._json(
                200,
                dict(
                    message,
                    content=content,
                    stop_reason="tool_use" if tools else "end_turn",
                    stop_sequence=None,
                    usage={"input_tokens": 12, "output_tokens": 9},
                ),
                extra,
            )
            return

        def event(name: str, data: dict) -> str:
            return f"event: {name}\ndata: {_compact(dict(data, type=name))}\n\n"

        events = [
            event(
                "message_start",
                {
                    "message": dict(
                        message,
                        content=[],
                        stop_reason=None,
                        stop_sequence=None,
                        usage={"input_tokens": 12, "output_tokens": 1},
                    )
                },
            ),
            event("content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}),
            event("ping", {}),
        ]
        for word in TEXT.split(" "):
            text = word if word == TEXT.split(" ")[0] else " " + word
            events.append(event("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": text}}))
        events.append(event("content_block_stop", {"index": 0}))
        if tools:
            for index in (1, 2):
                arguments = _compact(_tool_arguments(index - 1))
                events.append(
                    event(
                        "content_block_start",
                        {
                            "index": index,
                            "content_block": {
                                "type": "tool_use",
                                "id": f"toolu_mock_{index - 1}",
                                "name": "get_weather",
                                "input": {},
                            },
                        },
                    )
                )
                half = len(arguments) // 2
                for part in (arguments[:half], arguments[half:]):
                    events.append(
                        event(
                            "content_block_delta",
                            {"index": index, "delta": {"type": "input_json_delta", "partial_json": part}},
                        )
                    )
                events.append(event("content_block_stop", {"index": index}))
        events.append(
            event(
                "message_delta",
                {
                    "delta": {"stop_reason": "tool_use" if tools else "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": 9},
                },
            )
        )
        events.append(event("message_stop", {}))
        self._sse(events, extra)


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    mock = MockProvider(port=port).start()
    print(f"mock provider listening on {mock.address}", flush=True)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        mock.stop()


if __name__ == "__main__":
    main()
