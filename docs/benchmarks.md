# Benchmarks

Narada's benchmark harness is the `narada-bench` workspace crate. It has a
mock OpenAI and Anthropic provider, a closed-loop load generator, and a suite
that runs both with a Narada binary and reports how much latency Narada adds.
This page records its method and one set of measured results. Narada makes no
performance claims beyond the numbers here.

## What is measured

- **Latency:** time from sending a request to reading the last byte of the
  response body, for successful (2xx, complete) responses only.
- **Time to first byte (TTFB):** for streams, the time from sending a request to
  the first non-empty body chunk.
- **Throughput:** successful requests per second of the measured window.
- **Errors:** non-2xx statuses, transport failures, timeouts, and bodies that
  end early (a JSON body that does not start with `{`, or a stream without
  `[DONE]` or `message_stop`), counted by kind.
- **Added latency:** a Narada scenario's p50, p90, and p99 minus those of its
  direct-to-mock baseline with the same upstream response. Translated scenarios
  compare against the Anthropic baseline, because Narada calls Anthropic for
  them.

Percentiles are exact nearest-rank values over every recorded sample (no
histogram buckets). Medians show typical overhead; p90 and p99 show tail
behavior, which is what clients notice under load and what averages hide. Small
negative "added" values are measurement noise.

### Method

- **Closed loop.** Each of the `--concurrency` workers holds one HTTP/1.1
  keep-alive connection and sends the next request as soon as the previous
  response body has been read. Offered load therefore drops when the server
  slows down, so the results understate queueing delay compared with an
  open-loop (fixed arrival rate) test, and throughput is bounded by
  concurrency divided by latency. Treat throughput as a consequence of the
  settings, not as a capacity figure.
- **Warmup.** Requests that start during `--warmup-secs` are discarded, so
  connection setup, Narada's upstream connection pool, and allocator warmup
  are not measured. Requests that start in the measured window are recorded
  even if they finish after it.
- **Mock latency isolates gateway overhead.** The mock waits a fixed
  first-byte latency and writes stream chunks at a fixed interval, so the
  upstream behaves identically in the baseline and through Narada. The
  difference is Narada's own work: authentication, body buffering and
  rewriting, routing, translation, metering, limits, logging, and the extra
  local hop.
- **Determinism.** Prompts come from a SplitMix64 generator seeded with
  `--seed` per worker, so request bodies are reproducible. Request order and
  timing still depend on scheduling.
- **One machine.** The load generator, the mock, and Narada run on the same
  host over loopback and compete for CPU. Results include that contention and
  exclude real network latency.

### Scenarios

| Scenario | Path | Request |
| --- | --- | --- |
| `baseline-openai`, `baseline-anthropic` | Direct to the mock | OpenAI Chat Completions or Anthropic Messages, JSON |
| `baseline-openai-stream`, `baseline-anthropic-stream` | Direct to the mock | The same, streamed (SSE) |
| `native-openai`, `native-anthropic` (and `-stream`) | Narada, static key | Native passthrough |
| `translated` (and `-stream`) | Narada, static key | OpenAI Chat Completions to the alias `bench-claude`, which has one Anthropic deployment |
| `metered-openai` | Narada, virtual key | Native OpenAI passthrough with organization, team, and key limits, pricing, and a usage file |
| `metered-translated-stream` | Narada, virtual key | Translated stream with the same limits, pricing, and usage file |

Both Narada instances define the `bench-claude` alias, which makes the
`/v1/messages` route buffer request bodies (see the README's routing section).
The metered instance's limits are set high enough never to reject benchmark
traffic; they are checked and reconciled on every request. Every request sets
`max_tokens = 64` and carries a 32-word user message. The mock reports usage in
each provider's format, so metering parses real usage and computes cost.

The suite starts Narada with a cleared environment, placeholder provider and
gateway keys, provider base URLs pointing at the mock, `logging.level = info`
(JSON logs go to a temporary file), and
`pool_max_idle_per_host = max(32, concurrency)`. It waits for `GET /ready`,
runs the scenarios, then sends SIGTERM and kills Narada if it has not exited
within 10 seconds. Each run records how Narada exited.

## Reproduce

```sh
cargo build --release --locked -p narada -p narada-bench

# Default suite: 20 ms first byte, 16 chunks 2 ms apart, 1 KiB responses,
# concurrency 16, 2 s warmup and 10 s per scenario (about 3 minutes).
target/release/narada-bench suite --narada target/release/narada \
  --out-dir target/narada-bench

# Zero mock latency, 5 s per scenario.
target/release/narada-bench suite --narada target/release/narada \
  --first-byte-latency-ms 0 --chunk-delay-ms 0 --duration-secs 5 \
  --out-dir target/narada-bench-zero
```

The suite writes `report.json` (environment, settings, and every scenario's
full results) and `report.md` (the tables below) and prints the Markdown. It
exits non-zero if any scenario had no successful request. Select scenarios
with `--scenarios native-openai,translated`, and keep Narada's generated
configuration and logs with `--keep-temp`. `narada-bench suite --help` lists
every option.

The parts can also be run separately:

```sh
# A mock provider; prints {"listening":"127.0.0.1:PORT"}.
target/release/narada-bench mock --listen 127.0.0.1:9100 \
  --first-byte-latency-ms 20 --chunks 16 --chunk-delay-ms 2 --response-bytes 1024

# Load against any URL; prints one JSON report.
NARADA_BENCH_KEY="$GATEWAY_KEY" target/release/narada-bench run \
  --target http://127.0.0.1:4000 --shape translated --stream \
  --concurrency 16 --warmup-secs 2 --duration-secs 10 --seed 42
```

`--shape` is `openai`, `anthropic`, or `translated`; `--alias`,
`--openai-model`, and `--anthropic-model` set the models.

### Record the environment

`report.json` records the CPU model (`/proc/cpuinfo`), logical CPUs, OS
(`/etc/os-release`), kernel, architecture, `rustc --version`, the Git commit
and whether the tree had uncommitted changes, and `narada --version`. When
publishing results, also note the CPU frequency governor, memory, other load on
the machine, and whether the binaries were built in release mode. Run the suite
on an otherwise idle machine and compare runs only on the same machine.

## Results

Measured on 2026-12-10 with release builds of `narada` and `narada-bench`.

| Environment | |
| --- | --- |
| CPU | 12th Gen Intel(R) Core(TM) i9-12900K (frequency governor `performance`) |
| Logical CPUs | 24 |
| Memory | 31 GiB |
| OS | Fedora Linux 45 (Workstation Edition), kernel 7.3.6-300.fc45.x86_64, x86_64 |
| Rust | rustc 1.100.1 (20ddd0171 2026-11-25) |
| Commit | 43758d48870a807be171944706d3079a73ddbe12 plus the uncommitted Milestone 10 benchmark harness |
| Narada | narada 0.1.0 |

The machine was a desktop that was not otherwise idle, so tails (p99, max)
are noisier than medians. Both runs had no errors, and both Narada instances
exited with status 0 after SIGTERM.

### Default settings

| Scenario | Req/s | Errors | p50 ms | p90 ms | p99 ms | max ms | TTFB p50 ms | TTFB p99 ms | Added p50 ms | Added p99 ms | Added TTFB p50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline-openai | 752.5 | 0 | 21.24 | 21.85 | 22.22 | 22.61 | – | – | – | – | – |
| baseline-anthropic | 751.4 | 0 | 21.36 | 21.70 | 22.03 | 22.42 | – | – | – | – | – |
| baseline-openai-stream | 238.4 | 0 | 67.20 | 68.39 | 69.57 | 70.55 | 21.14 | 22.02 | – | – | – |
| baseline-anthropic-stream | 238.4 | 0 | 67.04 | 68.50 | 69.69 | 70.11 | 21.08 | 22.05 | – | – | – |
| native-openai | 747.5 | 0 | 21.38 | 21.90 | 22.35 | 22.68 | – | – | +0.14 | +0.14 | – |
| native-anthropic | 737.4 | 0 | 21.52 | 22.37 | 25.05 | 29.09 | – | – | +0.16 | +3.02 | – |
| translated | 743.6 | 0 | 21.54 | 22.08 | 22.42 | 23.06 | – | – | +0.18 | +0.40 | – |
| native-openai-stream | 236.8 | 0 | 67.51 | 68.85 | 69.90 | 70.84 | 21.36 | 22.26 | +0.31 | +0.33 | +0.22 |
| native-anthropic-stream | 237.6 | 0 | 67.31 | 68.75 | 69.69 | 71.52 | 21.29 | 22.21 | +0.27 | +0.00 | +0.21 |
| translated-stream | 230.8 | 0 | 67.78 | 73.81 | 88.02 | 100.43 | 21.48 | 26.39 | +0.74 | +18.32 | +0.40 |
| metered-openai | 739.3 | 0 | 21.59 | 22.24 | 23.99 | 25.80 | – | – | +0.35 | +1.77 | – |
| metered-translated-stream | 236.8 | 0 | 67.59 | 68.90 | 70.10 | 71.19 | 21.42 | 22.30 | +0.55 | +0.41 | +0.34 |

With 20 ms of upstream latency, Narada added between 0.14 and 0.74 ms at the
median in these scenarios. The p99 differences ranged from 0.00 to 18.32 ms;
the largest (`translated-stream`, and `native-anthropic` at +3.02 ms) were
single-run tail measurements on a shared desktop and were not repeated.

Streams took about 67 ms rather than the nominal 50 ms (20 ms plus 15 gaps of 2
ms) in the baseline as well, apparently because Tokio's millisecond timers
round each delay up; the comparison is unaffected because both paths use the
same mock.

### Zero mock latency

| Scenario | Req/s | Errors | p50 ms | p90 ms | p99 ms | max ms | TTFB p50 ms | TTFB p99 ms | Added p50 ms | Added p99 ms | Added TTFB p50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline-openai | 346736.6 | 0 | 0.04 | 0.07 | 0.19 | 1.77 | – | – | – | – | – |
| baseline-anthropic | 208558.2 | 0 | 0.04 | 0.14 | 0.39 | 8.58 | – | – | – | – | – |
| baseline-openai-stream | 158558.0 | 0 | 0.07 | 0.15 | 0.45 | 7.91 | 0.06 | 0.40 | – | – | – |
| baseline-anthropic-stream | 209212.0 | 0 | 0.06 | 0.11 | 0.23 | 3.10 | 0.06 | 0.17 | – | – | – |
| native-openai | 98125.8 | 0 | 0.15 | 0.22 | 0.41 | 4.74 | – | – | +0.11 | +0.22 | – |
| native-anthropic | 94044.6 | 0 | 0.15 | 0.23 | 0.43 | 3.81 | – | – | +0.11 | +0.04 | – |
| translated | 75419.2 | 0 | 0.18 | 0.27 | 0.95 | 17.27 | – | – | +0.14 | +0.55 | – |
| native-openai-stream | 387.2 | 0 | 41.03 | 42.01 | 42.96 | 43.54 | 0.41 | 2.00 | +40.96 | +42.51 | +0.35 |
| native-anthropic-stream | 388.4 | 0 | 41.02 | 41.96 | 42.07 | 42.59 | 0.39 | 0.73 | +40.96 | +41.84 | +0.33 |
| translated-stream | 387.2 | 0 | 41.01 | 41.97 | 42.08 | 42.48 | 0.44 | 0.72 | +40.95 | +41.85 | +0.38 |
| metered-openai | 87230.6 | 0 | 0.17 | 0.24 | 0.37 | 2.62 | – | – | +0.13 | +0.18 | – |
| metered-translated-stream | 390.4 | 0 | 41.01 | 41.82 | 42.05 | 42.62 | 0.43 | 0.84 | +40.95 | +41.81 | +0.38 |

With no upstream delay, non-streaming requests through Narada took 0.15–0.18
ms at the median against 0.04 ms direct, and throughput at concurrency 16 was
75,000–98,000 requests per second through Narada (all three processes sharing
the CPU) against 209,000–347,000 direct.

Streams through Narada took about 41 ms even though the first byte arrived in
under 0.5 ms. When the mock writes all 16 chunks back to back, the end of the
stream is delayed by about 40 ms, which matches the Linux delayed-ACK timeout
interacting with Nagle's algorithm on a socket without `TCP_NODELAY`. Narada
sets `TCP_NODELAY` on upstream connections but, at this commit, not on accepted
client connections. This explanation has not been verified with a packet
capture. With 2 ms between chunks (the default run) the effect did not appear.
