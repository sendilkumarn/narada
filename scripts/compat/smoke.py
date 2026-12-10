"""Opt-in smoke test: the official Python SDKs against a local Narada.

The test starts the stdlib mock provider (``mock_provider.py``) and then
``narada serve``, configured through environment variables with placeholder
keys and a routing alias. It runs the pinned ``openai`` and ``anthropic``
clients against Narada and exits non-zero on any mismatch. Nothing leaves
the loopback interface.

Usage: python scripts/compat/smoke.py [--binary target/release/narada]
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.request
from pathlib import Path

import anthropic
import openai

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mock_provider import ANTHROPIC_KEY, OPENAI_KEY, TEXT, MockProvider  # noqa: E402

REPOSITORY = Path(__file__).resolve().parents[2]
GATEWAY_KEY = "placeholder-gateway-key-for-smoke"
ALIAS = "claude-alias"
ALIAS_MODEL = "claude-mock"
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_weather",
            "description": "Get the current weather for a city.",
            "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]},
        },
    }
]
MESSAGES = [{"role": "system", "content": "Be concise."}, {"role": "user", "content": "Say hello."}]
READY_TIMEOUT = 30.0
STOP_TIMEOUT = 40.0


class Mismatch(Exception):
    pass


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise Mismatch(message)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Narada:
    """A ``narada serve`` child process."""

    def __init__(self, binary: Path, mock: MockProvider, workdir: Path) -> None:
        self.port = free_port()
        config = workdir / "narada.toml"
        config.write_text(
            f"""
[[models]]
name = "{ALIAS}"

[[models.deployments]]
provider = "anthropic"
model = "{ALIAS_MODEL}"
priority = 0
"""
        )
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("NARADA_")
        }
        env.update(
            {
                "NARADA_SERVER_HOST": "127.0.0.1",
                "NARADA_SERVER_PORT": str(self.port),
                "NARADA_GATEWAY_API_KEYS": GATEWAY_KEY,
                "NARADA_OPENAI_API_KEY": OPENAI_KEY,
                "NARADA_OPENAI_BASE_URL": f"{mock.address}/v1",
                "NARADA_ANTHROPIC_API_KEY": ANTHROPIC_KEY,
                "NARADA_ANTHROPIC_BASE_URL": mock.address,
            }
        )
        self.log_path = workdir / "narada.log"
        self._log = self.log_path.open("wb")
        self.process = subprocess.Popen(
            [str(binary), "serve", "--config", str(config)],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        self.base_url = f"http://127.0.0.1:{self.port}"

    def wait_ready(self) -> None:
        deadline = time.monotonic() + READY_TIMEOUT
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise Mismatch(f"narada exited early with {self.process.returncode}")
            try:
                with urllib.request.urlopen(f"{self.base_url}/ready", timeout=1) as response:
                    if response.status == 200:
                        return
            except OSError:
                pass
            time.sleep(0.1)
        raise Mismatch("narada did not become ready")

    def stop(self) -> int:
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=STOP_TIMEOUT)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                raise Mismatch("narada did not stop after SIGTERM") from None
        self._log.close()
        return self.process.returncode

    def log(self) -> str:
        return self.log_path.read_text(errors="replace")


def only_request(mock: MockProvider, path: str) -> dict:
    requests = mock.take()
    expect(len(requests) == 1, f"expected one upstream request, got {len(requests)}")
    request = requests[0]
    expect(request.path == path, f"upstream path {request.path} != {path}")
    expect(GATEWAY_KEY not in json.dumps(request.headers), "gateway key reached the upstream")
    expect(
        not any(name.startswith("x-stainless") for name in request.headers),
        "SDK telemetry headers reached the upstream",
    )
    return {"headers": request.headers, "body": request.body}


def check_openai_chat(client: openai.OpenAI, mock: MockProvider) -> None:
    completion = client.chat.completions.create(model="gpt-mock", messages=MESSAGES, temperature=0.2)
    expect(completion.choices[0].message.content == TEXT, "chat content")
    expect(completion.choices[0].finish_reason == "stop", "chat finish_reason")
    expect(completion.usage is not None and completion.usage.total_tokens == 18, "chat usage")
    upstream = only_request(mock, "/v1/chat/completions")
    expect(upstream["body"]["model"] == "gpt-mock", "native model forwarded")
    expect(upstream["headers"]["authorization"] == f"Bearer {OPENAI_KEY}", "provider key")


def check_openai_stream(client: openai.OpenAI, mock: MockProvider) -> None:
    for include_usage in (False, True):
        options = {"stream_options": {"include_usage": True}} if include_usage else {}
        stream = client.chat.completions.create(model="gpt-mock", messages=MESSAGES, stream=True, **options)
        chunks = list(stream)
        content = "".join(chunk.choices[0].delta.content or "" for chunk in chunks if chunk.choices)
        expect(content == TEXT, f"stream content (include_usage={include_usage})")
        usage = [chunk for chunk in chunks if not chunk.choices and chunk.usage is not None]
        expect(len(usage) == int(include_usage), f"usage chunks (include_usage={include_usage})")
        upstream = only_request(mock, "/v1/chat/completions")
        # Narada always requests stream usage upstream.
        expect(upstream["body"]["stream_options"] == {"include_usage": True}, "include_usage injection")


def check_openai_tools(client: openai.OpenAI, mock: MockProvider) -> None:
    completion = client.chat.completions.create(
        model="gpt-mock",
        messages=[{"role": "user", "content": "Weather in Paris?"}],
        tools=TOOLS,
        tool_choice="auto",
    )
    calls = completion.choices[0].message.tool_calls or []
    expect(len(calls) == 1 and calls[0].function.name == "get_weather", "tool call")
    expect(json.loads(calls[0].function.arguments) == {"city": "Paris"}, "tool arguments")
    upstream = only_request(mock, "/v1/chat/completions")
    expect(upstream["body"]["tools"] == TOOLS, "tools forwarded unchanged")


def check_anthropic_messages(client: anthropic.Anthropic, mock: MockProvider) -> None:
    message = client.messages.create(
        model="claude-mock",
        max_tokens=256,
        system=[{"type": "text", "text": "Be concise.", "cache_control": {"type": "ephemeral"}}],
        messages=[{"role": "user", "content": "Say hello."}],
    )
    expect(message.content[0].type == "text" and message.content[0].text == TEXT, "message content")
    expect(message.stop_reason == "end_turn", "message stop_reason")
    upstream = only_request(mock, "/v1/messages")
    expect(upstream["headers"]["x-api-key"] == ANTHROPIC_KEY, "provider key")
    expect("authorization" not in upstream["headers"], "client credential forwarded")
    expect("anthropic-version" in upstream["headers"], "anthropic-version forwarded")
    expect(upstream["body"]["system"][0]["cache_control"] == {"type": "ephemeral"}, "cache_control forwarded")

    betas = ["context-1m-2025-08-07"]
    client.beta.messages.create(
        model="claude-mock", max_tokens=256, betas=betas, messages=[{"role": "user", "content": "Hi"}]
    )
    upstream = only_request(mock, "/v1/messages")
    expect(upstream["headers"].get("anthropic-beta") == ",".join(betas), "anthropic-beta forwarded")


def check_anthropic_stream(client: anthropic.Anthropic, mock: MockProvider) -> None:
    with client.messages.stream(
        model="claude-mock", max_tokens=256, messages=[{"role": "user", "content": "Say hello."}]
    ) as stream:
        text = "".join(stream.text_stream)
        final = stream.get_final_message()
    expect(text == TEXT, "streamed text")
    expect(final.stop_reason == "end_turn" and final.usage.output_tokens == 9, "final message")
    only_request(mock, "/v1/messages")

    events = list(
        client.messages.create(
            model="claude-mock",
            max_tokens=256,
            messages=[{"role": "user", "content": "Weather?"}],
            tools=[{"name": "get_weather", "input_schema": {"type": "object"}}],
            stream=True,
        )
    )
    types = [event.type for event in events]
    expect(types[0] == "message_start" and types[-1] == "message_stop", "raw stream framing")
    expect(types.count("content_block_start") == 3, "raw stream blocks")
    only_request(mock, "/v1/messages")


def check_translation(client: openai.OpenAI, mock: MockProvider) -> None:
    for model, upstream_model in ((ALIAS, ALIAS_MODEL), (f"anthropic/{ALIAS_MODEL}", ALIAS_MODEL)):
        completion = client.chat.completions.create(model=model, messages=MESSAGES, max_completion_tokens=64)
        expect(completion.choices[0].message.content == TEXT, f"translated content ({model})")
        expect(completion.choices[0].finish_reason == "stop", f"translated finish_reason ({model})")
        upstream = only_request(mock, "/v1/messages")
        expect(upstream["body"]["model"] == upstream_model, f"translated model ({model})")
        expect(upstream["body"]["max_tokens"] == 64, "translated max_tokens")
        expect(upstream["body"]["system"] == [{"type": "text", "text": "Be concise."}], "hoisted system")

    stream = client.chat.completions.create(
        model=ALIAS,
        messages=[{"role": "user", "content": "Weather in Paris and Rome?"}],
        tools=TOOLS,
        stream=True,
        stream_options={"include_usage": True},
    )
    chunks = list(stream)
    calls: dict[int, dict[str, str]] = {}
    finish = None
    for chunk in chunks:
        if not chunk.choices:
            continue
        choice = chunk.choices[0]
        finish = choice.finish_reason or finish
        for call in choice.delta.tool_calls or []:
            entry = calls.setdefault(call.index, {"name": "", "arguments": ""})
            if call.function and call.function.name:
                entry["name"] = call.function.name
            if call.function and call.function.arguments:
                entry["arguments"] += call.function.arguments
    expect(finish == "tool_calls", "translated stream finish_reason")
    expect(
        [json.loads(calls[index]["arguments"]) for index in sorted(calls)] == [{"city": "Paris"}, {"city": "Rome"}],
        "translated stream tool arguments",
    )
    expect(chunks[-1].usage is not None and not chunks[-1].choices, "translated usage chunk")
    only_request(mock, "/v1/messages")

    try:
        client.chat.completions.create(
            model=ALIAS,
            messages=MESSAGES,
            response_format={"type": "json_object"},
        )
    except openai.BadRequestError as error:
        body = error.body if isinstance(error.body, dict) else {}
        expect(body.get("code") == "unsupported_feature", "structured output rejection code")
        expect(body.get("param") == "response_format", "structured output rejection param")
    else:
        raise Mismatch("structured output was not rejected")
    expect(not mock.take(), "a rejected translation reached the upstream")


CHECKS = [
    ("openai chat", "openai", check_openai_chat),
    ("openai streaming", "openai", check_openai_stream),
    ("openai tools", "openai", check_openai_tools),
    ("anthropic messages", "anthropic", check_anthropic_messages),
    ("anthropic streaming", "anthropic", check_anthropic_stream),
    ("openai client to an anthropic alias (translation)", "openai", check_translation),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", type=Path, default=REPOSITORY / "target" / "release" / "narada")
    args = parser.parse_args()
    if not args.binary.is_file():
        print(f"narada binary not found at {args.binary}; run `cargo build --release` first", file=sys.stderr)
        return 2
    print(f"openai {openai.__version__}, anthropic {anthropic.__version__}")

    mock = MockProvider().start()
    failures = 0
    with tempfile.TemporaryDirectory(prefix="narada-compat-") as workdir:
        narada = Narada(args.binary, mock, Path(workdir))
        try:
            narada.wait_ready()
            clients = {
                "openai": openai.OpenAI(api_key=GATEWAY_KEY, base_url=f"{narada.base_url}/v1", max_retries=0),
                "anthropic": anthropic.Anthropic(api_key=GATEWAY_KEY, base_url=narada.base_url, max_retries=0),
            }
            for name, client_name, check in CHECKS:
                mock.take()
                try:
                    check(clients[client_name], mock)
                    print(f"ok    {name}")
                except Exception:  # noqa: BLE001 - report every failing check
                    failures += 1
                    print(f"FAIL  {name}")
                    traceback.print_exc()
        except Mismatch as error:
            failures += 1
            print(f"FAIL  startup: {error}")
        finally:
            try:
                status = narada.stop()
                if status != 0:
                    failures += 1
                    print(f"FAIL  narada exited with {status}")
            except Mismatch as error:
                failures += 1
                print(f"FAIL  shutdown: {error}")
            if failures:
                print("--- narada log ---")
                print(narada.log())
            mock.stop()
    print(f"{failures} failure(s)" if failures else f"all {len(CHECKS)} checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
