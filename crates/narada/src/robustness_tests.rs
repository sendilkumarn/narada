//! Deterministic robustness tests: seeded random and mutated inputs, starting
//! from valid samples, for the parsers that read client, provider, and
//! operator data. Each target must not panic, must keep its output bounded by
//! its input, and must hold cheap invariants such as giving the same result
//! however its input is split into chunks.

use std::{
    collections::VecDeque,
    convert::Infallible,
    pin::Pin,
    task::{Context, Poll},
};

use axum::body::{Bytes, HttpBody};
use http_body_util::BodyExt;
use hyper::body::Frame;
use serde_json::{Value, json};

use crate::{
    access::policy::ModelPattern,
    catalog::{
        Catalog,
        spec::CatalogSpec,
        time::{format_rfc3339, parse_offset_date_time},
        validate::{
            PICODOLLARS_PER_MICRODOLLAR, format_millionths, parse_budget_picodollars,
            parse_price_picodollars,
        },
    },
    metering::{
        Extracted,
        strip::strip_usage_chunk,
        usage::{Format, extractor},
    },
    providers::capabilities::Provider,
    translate::{
        anthropic,
        openai::request::{alias_model, decode, decode_alias, translation_model},
        sse::{SseError, SseEvent, SseParser},
    },
};

/// Inputs per target. Together the targets run in well under a second in a
/// debug build; a run with 100000 per target found no failures.
const CASES: usize = 5_000;

/// splitmix64: tiny, seeded, and the same on every platform.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `0..bound`; `bound` must be nonzero.
    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

/// Fragments that matter to JSON, SSE, decimals, and patterns, including
/// invalid and truncated UTF-8.
const TOKENS: &[&[u8]] = &[
    b"\"",
    b"{",
    b"}",
    b"[",
    b"]",
    b":",
    b",",
    b"\n",
    b"\r",
    b"\r\n",
    b"\n\n",
    b"data:",
    b"data: ",
    b"event: ",
    b": ",
    b"null",
    b"true",
    b"-1",
    b"0",
    b"1e309",
    b"18446744073709551616",
    b"1.5",
    b".",
    b"*",
    b"\"usage\"",
    b"\"choices\":[]",
    b"\"model\":",
    b"anthropic/",
    b"\xef\xbb\xbf",
    b"\xff",
    b"\xe2\x82",
    b"\\u0000",
    b"\\ud800",
    b"[DONE]",
];

/// Applies one to four random edits.
fn mutate(rng: &mut Rng, input: &[u8]) -> Vec<u8> {
    let mut output = input.to_vec();
    for _ in 0..=rng.below(4) {
        let at = rng.below(output.len() + 1);
        let end = |rng: &mut Rng, output: &Vec<u8>, span: usize| {
            (at + 1 + rng.below(span)).min(output.len())
        };
        match rng.below(7) {
            0 if at < output.len() => output[at] ^= 1 << rng.below(8),
            1 => output.insert(at, rng.next().to_le_bytes()[0]),
            2 | 3 => {
                let token = rng.pick(TOKENS);
                output.splice(at..at, token.iter().copied());
            }
            4 if at < output.len() => {
                let end = end(rng, &output, 16);
                output.drain(at..end);
            }
            5 if at < output.len() => {
                let end = end(rng, &output, 64);
                let copy = output[at..end].to_vec();
                output.splice(at..at, copy);
            }
            6 => output.truncate(at),
            _ => {}
        }
    }
    output
}

/// Mostly mutated samples, some twice mutated, and some token soup.
fn cases(seed: u64, samples: &[Vec<u8>]) -> impl Iterator<Item = (Rng, Vec<u8>)> {
    let mut rng = Rng::new(seed);
    (0..CASES).map(move |_| {
        let input = match rng.below(10) {
            0 => {
                let length = rng.below(24);
                (0..length)
                    .flat_map(|_| rng.pick(TOKENS).to_vec())
                    .collect()
            }
            1 => {
                let sample = rng.pick(samples).clone();
                let once = mutate(&mut rng, &sample);
                mutate(&mut rng, &once)
            }
            2 => rng.pick(samples).clone(),
            _ => {
                let sample = rng.pick(samples).clone();
                mutate(&mut rng, &sample)
            }
        };
        let case = Rng::new(rng.next());
        (case, input)
    })
}

/// Splits `input` at random points, including empty chunks.
fn split<'a>(rng: &mut Rng, input: &'a [u8]) -> Vec<&'a [u8]> {
    let mut chunks = Vec::new();
    let mut rest = input;
    while !rest.is_empty() {
        let at = rng.below(rest.len().min(32) + 1);
        let (chunk, tail) = rest.split_at(at);
        chunks.push(chunk);
        rest = tail;
    }
    chunks
}

fn text(samples: &[&str]) -> Vec<Vec<u8>> {
    samples
        .iter()
        .map(|sample| sample.as_bytes().to_vec())
        .collect()
}

const OPENAI_STREAM: &str = concat!(
    ": keep-alive\n\n",
    "data: {\"id\":\"chatcmpl-example\",\"model\":\"example-model\",\"choices\":[{\"index\":0,",
    "\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}],\"usage\":null}\n\n",
    "data: {\"id\":\"chatcmpl-example\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},",
    "\"finish_reason\":\"stop\"}],\"usage\":null}\n\n",
    "data: {\"id\":\"chatcmpl-example\",\"model\":\"example-model\",\"choices\":[],\"usage\":",
    "{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7,",
    "\"prompt_tokens_details\":{\"cached_tokens\":1}}}\n\n",
    "data: [DONE]\n\n",
);

const ANTHROPIC_STREAM: &str = concat!(
    "event: message_start\r\n",
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_example\",\"model\":",
    "\"example-model\",\"usage\":{\"input_tokens\":10,\"output_tokens\":1,",
    "\"cache_read_input_tokens\":2,\"cache_creation_input_tokens\":3}}}\r\n\r\n",
    "event: ping\r\ndata: {\"type\":\"ping\"}\r\n\r\n",
    "event: content_block_delta\r\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",",
    "\"text\":\"Hi\"}}\r\n\r\n",
    "event: message_delta\r\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},",
    "\"usage\":{\"output_tokens\":12}}\r\n\r\n",
    "event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n\r\n",
);

const OPENAI_JSON: &str = concat!(
    "{\"id\":\"chatcmpl-example\",\"model\":\"example-model\",\"choices\":[{\"index\":0,",
    "\"message\":{\"role\":\"assistant\",\"content\":\"Hi\"},\"finish_reason\":\"stop\"}],",
    "\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}",
);

const ANTHROPIC_JSON: &str = concat!(
    "{\"id\":\"msg_example\",\"type\":\"message\",\"model\":\"example-model\",",
    "\"content\":[{\"type\":\"text\",\"text\":\"Hi\"}],\"stop_reason\":\"end_turn\",",
    "\"usage\":{\"input_tokens\":10,\"output_tokens\":12,\"cache_read_input_tokens\":0}}",
);

/// Parses `chunks` until the first error.
fn parse_sse(max_event_bytes: usize, chunks: &[&[u8]]) -> (Vec<SseEvent>, Option<SseError>) {
    let mut parser = SseParser::new(max_event_bytes);
    let mut events = Vec::new();
    for chunk in chunks {
        let mut bytes = *chunk;
        loop {
            match parser.next_event(&mut bytes) {
                Ok(Some(event)) => events.push(event),
                Ok(None) => break,
                Err(error) => return (events, Some(error)),
            }
        }
    }
    (events, None)
}

#[test]
fn the_sse_parser_is_bounded_and_independent_of_chunking() {
    let samples = text(&[
        OPENAI_STREAM,
        ANTHROPIC_STREAM,
        "data: a\ndata: b\r\rdata:c\r\n\n",
    ]);
    for (mut rng, input) in cases(0x5EE5, &samples) {
        for max_event_bytes in [64, 1 << 20] {
            let whole = parse_sse(max_event_bytes, &[&input]);
            let chunks = split(&mut rng, &input);
            assert_eq!(
                parse_sse(max_event_bytes, &chunks),
                whole,
                "{:?}",
                String::from_utf8_lossy(&input)
            );
            let (events, _) = whole;
            let mut total = 0;
            for event in &events {
                let size = event.data.len() + event.event.as_ref().map_or(0, String::len);
                assert!(size <= max_event_bytes);
                total += size;
            }
            assert!(total <= input.len());
        }
    }
}

fn extract(format: Format, streaming: bool, chunks: &[&[u8]]) -> Extracted {
    let mut extractor = extractor(format, streaming);
    for chunk in chunks {
        extractor.push(chunk);
    }
    extractor.finish()
}

#[test]
fn usage_extractors_are_bounded_and_independent_of_chunking() {
    let samples = text(&[OPENAI_STREAM, ANTHROPIC_STREAM, OPENAI_JSON, ANTHROPIC_JSON]);
    for (mut rng, input) in cases(0x05A6E, &samples) {
        for format in [Format::OpenAiChat, Format::AnthropicMessages] {
            for streaming in [true, false] {
                let whole = extract(format, streaming, &[&input]);
                let chunks = split(&mut rng, &input);
                assert_eq!(
                    extract(format, streaming, &chunks),
                    whole,
                    "{format:?} {streaming} {:?}",
                    String::from_utf8_lossy(&input)
                );
                if let Some(model) = &whole.model {
                    assert!((1..=256).contains(&model.len()), "{model:?}");
                    assert!(
                        model.bytes().all(|byte| byte.is_ascii_graphic()),
                        "{model:?}"
                    );
                    assert!(
                        input
                            .windows(model.len())
                            .any(|window| window == model.as_bytes())
                    );
                }
            }
        }
    }
}

/// An upstream body that yields the given chunks.
struct Chunks(VecDeque<Bytes>);

impl HttpBody for Chunks {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Poll::Ready(self.0.pop_front().map(|chunk| Ok(Frame::data(chunk))))
    }
}

async fn strip(chunks: &[&[u8]]) -> Vec<u8> {
    let body = Chunks(
        chunks
            .iter()
            .map(|chunk| Bytes::copy_from_slice(chunk))
            .collect(),
    );
    strip_usage_chunk(body)
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec()
}

#[tokio::test]
async fn the_usage_chunk_filter_only_removes_and_never_alters_other_events() {
    let samples = text(&[
        OPENAI_STREAM,
        ANTHROPIC_STREAM,
        "data: {\"choices\":[]}\r\n\r\n",
    ]);
    for (mut rng, input) in cases(0x0571, &samples) {
        let whole = strip(&[&input]).await;
        let chunks = split(&mut rng, &input);
        assert_eq!(
            strip(&chunks).await,
            whole,
            "{:?}",
            String::from_utf8_lossy(&input)
        );
        assert!(whole.len() <= input.len());
        // Only a usage chunk is removed, so without one nothing changes.
        if !input.windows(7).any(|window| window == b"\"usage\"") {
            assert_eq!(whole, input, "{:?}", String::from_utf8_lossy(&input));
        }
    }
}

#[test]
fn decimals_parse_within_their_bounds_and_round_trip() {
    let samples = text(&[
        "0",
        "0.25",
        "2",
        "5.000000",
        "500.25",
        "0.000001",
        "1000000",
        "1000000000",
        "999999999.999999",
    ]);
    for (_, input) in cases(0xDEC, &samples) {
        let Ok(value) = std::str::from_utf8(&input) else {
            continue;
        };
        if let Some(price) = parse_price_picodollars(value) {
            assert!(price <= 1_000_000_000_000, "{value:?}");
            assert!(
                value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || byte == b'.')
            );
            let formatted = format_millionths(u128::from(price));
            assert_eq!(
                parse_price_picodollars(&formatted),
                Some(price),
                "{value:?}"
            );
        }
        if let Some(budget) = parse_budget_picodollars(value) {
            assert!(budget > 0, "{value:?}");
            assert_eq!(budget % PICODOLLARS_PER_MICRODOLLAR, 0, "{value:?}");
            let formatted = format_millionths(budget / PICODOLLARS_PER_MICRODOLLAR);
            assert_eq!(
                parse_budget_picodollars(&formatted),
                Some(budget),
                "{value:?}"
            );
        }
    }
}

#[test]
fn model_patterns_match_what_they_name() {
    let samples = text(&[
        "fast",
        "gpt-5*",
        "*",
        "claude-*",
        "anthropic/claude-haiku-5-5",
    ]);
    for (_, input) in cases(0x9A7, &samples) {
        let Ok(pattern) = std::str::from_utf8(&input) else {
            continue;
        };
        let Some(parsed) = ModelPattern::parse(pattern) else {
            continue;
        };
        assert!((1..=256).contains(&pattern.len()), "{pattern:?}");
        assert!(pattern.bytes().all(|byte| byte.is_ascii_graphic()));
        match pattern.strip_suffix('*') {
            Some(prefix) => {
                assert!(!prefix.contains('*'), "{pattern:?}");
                assert!(parsed.matches(prefix));
                assert!(parsed.matches(&format!("{prefix}-anything")));
            }
            None => {
                assert!(parsed.matches(pattern));
                assert!(!parsed.matches(&format!("{pattern}x")));
            }
        }
    }
}

#[test]
fn date_times_parse_and_format_stably() {
    let samples = text(&[
        "2026-01-01T00:00:00Z",
        "2026-06-01T12:00:00.5-02:00",
        "2027-03-01T05:30:00+05:30",
        "1970-01-01T00:00:00.000000001Z",
        "9999-12-31T23:59:59.999999999+23:59",
    ]);
    for (_, input) in cases(0x7153, &samples) {
        let Ok(value) = std::str::from_utf8(&input) else {
            continue;
        };
        if let Some(time) = parse_offset_date_time(value) {
            let formatted = format_rfc3339(time);
            assert_eq!(parse_offset_date_time(&formatted), Some(time), "{value:?}");
        }
    }
}

fn chat_samples() -> Vec<Vec<u8>> {
    [
        json!({"model": "anthropic/claude-haiku-5-5", "messages": [
            {"role": "user", "content": "Hello"}]}),
        json!({"model": "anthropic/claude-haiku-5-5", "stream": true,
            "stream_options": {"include_usage": true}, "max_completion_tokens": 64,
            "temperature": 0.5, "top_p": 0.9, "stop": ["\n\n"],
            "messages": [
                {"role": "system", "content": "Be brief."},
                {"role": "user", "content": [
                    {"type": "text", "text": "What is this?"},
                    {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}]}]}),
        json!({"model": "anthropic/claude-haiku-5-5", "tool_choice": "auto",
            "tools": [{"type": "function", "function": {"name": "lookup",
                "description": "Look up a value",
                "parameters": {"type": "object", "properties": {"q": {"type": "string"}}}}}],
            "messages": [
                {"role": "user", "content": "Look it up"},
                {"role": "assistant", "content": null, "tool_calls": [{"id": "call_1",
                    "type": "function", "function": {"name": "lookup",
                    "arguments": "{\"q\":\"x\"}"}}]},
                {"role": "tool", "tool_call_id": "call_1", "content": "42"}]}),
        json!({"model": "fast", "messages": [{"role": "developer", "content": "Hi"}]}),
    ]
    .iter()
    .map(|sample| serde_json::to_vec(sample).unwrap())
    .collect()
}

#[test]
fn translation_request_parsing_is_bounded_and_consistent() {
    let capabilities = Provider::Anthropic.capabilities();
    for (_, input) in cases(0x7A75, &chat_samples()) {
        let model = alias_model(&input);
        if let Some(upstream) = translation_model(&input) {
            assert_eq!(model, Some(format!("anthropic/{upstream}")));
        }
        for decoded in [
            decode(&input, 4096, capabilities),
            decode_alias(&input, 4096, capabilities),
        ] {
            let Ok(chat) = decoded else { continue };
            let encoded = anthropic::request::encode(&chat);
            let value: Value = serde_json::from_slice(&encoded).unwrap();
            assert!(value.is_object());
            // Translation reshapes, but never amplifies, the request.
            assert!(
                encoded.len() <= 2 * input.len() + 1024,
                "{} -> {}",
                input.len(),
                encoded.len()
            );
        }
    }
}

const CATALOG_JSON: &str = r#"{
    "organizations": [{
        "id": "acme",
        "routes": ["chat_completions", "messages"],
        "models": ["fast", "gpt-5*"],
        "limits": {"requests_per_minute": 600, "max_concurrent_requests": 20,
            "budget_usd": "500.25", "budget_period": "daily",
            "token_quota": 50000000, "token_quota_period": "total"},
        "teams": [{
            "id": "search",
            "models": ["*"],
            "keys": [{
                "id": "search-prod.1",
                "sha256": "0000000000000000000000000000000000000000000000000000000000000001",
                "expires_at": "2027-03-01T05:30:00+05:30",
                "routes": ["messages"],
                "limits": {"max_concurrent_requests": 4}
            }]
        }]
    }],
    "models": [{"name": "fast", "deployments": [
        {"provider": "anthropic", "model": "claude-haiku-5-5", "weight": 3},
        {"provider": "openai", "model": "gpt-5-mini", "priority": 1}]}],
    "pricing": [{"provider": "openai", "model": "gpt-5-mini*",
        "effective_from": "2026-01-01T00:00:00Z",
        "input_per_million": "0.25", "output_per_million": "2"}]
}"#;

#[test]
fn catalog_specs_deserialize_validate_and_round_trip() {
    let samples = text(&[CATALOG_JSON]);
    let mut valid = 0;
    for (_, input) in cases(0xCA7A, &samples) {
        let Ok(spec) = serde_json::from_slice::<CatalogSpec>(&input) else {
            continue;
        };
        let Ok(catalog) = Catalog::from_spec(spec, "") else {
            continue;
        };
        valid += 1;
        // A validated catalog's spec validates to the same catalog.
        let spec = catalog.to_spec();
        let again = Catalog::from_spec(spec.clone(), "").unwrap();
        assert_eq!(again.to_spec(), spec);
        assert_eq!(again, catalog);
    }
    // Some mutations keep the document valid, so the round trip is exercised.
    assert!(valid > 0);
}

#[test]
fn usage_extractors_tolerate_arbitrary_chunked_bytes_without_panicking() {
    let samples = text(&[
        r#"{"model":"gpt-5","usage":{"prompt_tokens":10,"completion_tokens":5}}"#,
        "data: {\"model\":\"gpt-5\",\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5}}\n\ndata: [DONE]\n\n",
        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-3\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\n",
    ]);
    for format in [Format::OpenAiChat, Format::AnthropicMessages] {
        for streaming in [false, true] {
            for (mut rng, input) in cases(0x55E0 ^ u64::from(streaming), &samples) {
                let mut whole = extractor(format, streaming);
                whole.push(&input);
                let whole = whole.finish();

                let mut chunked = extractor(format, streaming);
                let mut offset = 0;
                while offset < input.len() {
                    let step = 1 + rng.below(input.len() - offset);
                    chunked.push(&input[offset..offset + step]);
                    offset += step;
                }
                assert_eq!(chunked.finish(), whole);
            }
        }
    }
}

/// The provider codecs share their entry point with the fuzz target.
#[cfg(feature = "fuzzing")]
#[test]
fn provider_codecs_never_panic() {
    let samples: Vec<Vec<u8>> = [
        json!({"model": "m", "max_tokens": 9, "tools": [{"name": "f", "input_schema": {}}],
            "messages": [{"role": "user", "content": [{"type": "text", "text": "hi"}]}]}),
        json!({"responseId": "r", "candidates": [{"content": {"parts": [{"text": "a"},
            {"functionCall": {"name": "f", "args": {}}}]}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 1, "thoughtsTokenCount": 2}}),
        json!({"output": {"message": {"content": [{"toolUse": {"toolUseId": "t", "name": "f",
            "input": {}}}]}}, "stopReason": "tool_use", "usage": {"inputTokens": 1}}),
        json!({"id": "c", "choices": [{"message": {"tool_calls": [{"id": "t", "function":
            {"name": "f", "arguments": "{}"}}]}, "finish_reason": "tool_calls"}]}),
    ]
    .iter()
    .map(|sample| sample.to_string().into_bytes())
    .collect();
    let mut rng = Rng::new(0x9e0d);
    for _ in 0..CASES {
        let mut input = rng.pick(&samples).clone();
        for _ in 0..=rng.below(4) {
            let at = rng.below(input.len() + 1);
            let end = (at + rng.below(8)).min(input.len());
            let token = *rng.pick(TOKENS);
            input.splice(at..end, token.iter().copied());
        }
        crate::fuzzing::provider_codecs(&input);
        crate::fuzzing::usage_extractor(&input);
    }
}
