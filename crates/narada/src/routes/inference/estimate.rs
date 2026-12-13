//! Pre-request token and cost estimates (Milestone 8, section 4).

use serde_json::Value;

use crate::{
    limits::Estimate,
    metering::pricing::{Picodollars, Price},
    providers::capabilities::Operation,
};

/// The estimated token counts of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Tokens {
    pub(super) input: u64,
    pub(super) output: u64,
}

/// What the estimate needs from a buffered request body.
pub(super) struct Request {
    pub(super) tokens: Tokens,
    /// The client's model string, when the body names one.
    pub(super) model: Option<String>,
}

/// Estimates the tokens of `body`: `ceil(len / 4)` input tokens, and the
/// request's positive output token limit or `default_output_tokens`.
pub(super) fn request(body: &[u8], operation: Operation, default_output_tokens: u32) -> Request {
    let input = u64::try_from(body.len()).unwrap_or(u64::MAX).div_ceil(4);
    let value: Option<Value> = serde_json::from_slice(body).ok();
    let object = value.as_ref().and_then(Value::as_object);
    let field = |name: &str| {
        object
            .and_then(|object| object.get(name))
            .and_then(Value::as_u64)
            .filter(|tokens| *tokens > 0)
    };
    let output = match operation {
        Operation::ChatCompletions => field("max_completion_tokens")
            .or_else(|| field("max_tokens"))
            .unwrap_or(u64::from(default_output_tokens)),
        Operation::Messages => field("max_tokens").unwrap_or(u64::from(default_output_tokens)),
        Operation::Responses => {
            field("max_output_tokens").unwrap_or(u64::from(default_output_tokens))
        }
        Operation::Embeddings => 0,
    };
    Request {
        tokens: Tokens { input, output },
        model: object
            .and_then(|object| object.get("model"))
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
}

/// The estimate of `tokens` priced at the highest input and the highest
/// output price among `prices`; zero cost when none applies.
pub(super) fn estimate<'a>(
    tokens: Tokens,
    prices: impl IntoIterator<Item = &'a Price>,
) -> Estimate {
    let (input, output) = prices.into_iter().fold((0, 0), |(input, output), price| {
        (input.max(price.input), output.max(price.output))
    });
    let cost = Picodollars::from(tokens.input)
        .saturating_mul(Picodollars::from(input))
        .saturating_add(Picodollars::from(tokens.output).saturating_mul(Picodollars::from(output)));
    Estimate {
        tokens: tokens.input.saturating_add(tokens.output),
        cost,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn tokens(body: &Value, operation: Operation) -> Tokens {
        request(body.to_string().as_bytes(), operation, 100).tokens
    }

    fn output(body: &Value, operation: Operation) -> u64 {
        tokens(body, operation).output
    }

    #[test]
    fn input_tokens_are_a_quarter_of_the_body_rounded_up() {
        for (len, expected) in [(0, 0), (1, 1), (4, 1), (5, 2), (8, 2), (9, 3)] {
            let body = vec![b' '; len];
            let estimated = request(&body, Operation::Messages, 7);
            assert_eq!(
                estimated.tokens,
                Tokens {
                    input: expected,
                    output: 7
                },
                "{len}"
            );
            assert_eq!(estimated.model, None);
        }
    }

    #[test]
    fn output_tokens_come_from_positive_request_limits() {
        let chat = Operation::ChatCompletions;
        let messages = Operation::Messages;
        assert_eq!(output(&json!({"max_completion_tokens": 9}), chat), 9);
        assert_eq!(
            output(&json!({"max_completion_tokens": 9, "max_tokens": 8}), chat),
            9
        );
        assert_eq!(output(&json!({"max_tokens": 8}), chat), 8);
        assert_eq!(
            output(&json!({"max_completion_tokens": 0, "max_tokens": 8}), chat),
            8
        );
        assert_eq!(output(&json!({"max_tokens": 8}), messages), 8);
        // Messages has no max_completion_tokens.
        assert_eq!(output(&json!({"max_completion_tokens": 9}), messages), 100);
        for invalid in [
            json!({}),
            json!({"max_tokens": 0}),
            json!({"max_tokens": -1}),
            json!({"max_tokens": 1.5}),
            json!({"max_tokens": "8"}),
            json!({"max_tokens": null}),
            json!([{"max_tokens": 8}]),
        ] {
            assert_eq!(output(&invalid, chat), 100, "{invalid}");
            assert_eq!(output(&invalid, messages), 100, "{invalid}");
        }
        assert_eq!(request(b"{broken", chat, 100).tokens.output, 100);
    }

    #[test]
    fn the_model_is_the_client_string() {
        let model =
            |body: &Value| request(body.to_string().as_bytes(), Operation::Messages, 1).model;
        assert_eq!(
            model(&json!({"model": "anthropic/claude"})).as_deref(),
            Some("anthropic/claude")
        );
        assert_eq!(model(&json!({"model": 1})), None);
        assert_eq!(model(&json!({})), None);
    }

    fn price(input: u64, output: u64) -> Price {
        Price {
            input,
            output,
            cache_read: 1_000,
            cache_write: 1_000,
        }
    }

    #[test]
    fn cost_uses_the_highest_input_and_output_prices() {
        let tokens = Tokens {
            input: 10,
            output: 3,
        };
        let prices = [price(5, 1), price(2, 7)];
        assert_eq!(
            estimate(tokens, &prices),
            Estimate {
                tokens: 13,
                cost: 10 * 5 + 3 * 7,
            }
        );
        assert_eq!(
            estimate(tokens, &[]),
            Estimate {
                tokens: 13,
                cost: 0
            }
        );
        let huge = Tokens {
            input: u64::MAX,
            output: u64::MAX,
        };
        let estimated = estimate(huge, &[price(u64::MAX, u64::MAX)]);
        assert_eq!(estimated.tokens, u64::MAX);
        assert_eq!(estimated.cost, Picodollars::MAX);
    }
}
