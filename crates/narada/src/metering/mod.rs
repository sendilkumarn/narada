//! Usage extraction, pricing, usage events, and the usage file.
//!
//! See `docs/prompts/007-metering.md` and ADR-009.

pub(crate) mod event;
pub(crate) mod observe;
pub(crate) mod pricing;
pub(crate) mod sink;
pub(crate) mod strip;
pub(crate) mod usage;

/// Normalized token counts for one upstream attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    /// Uncached input tokens.
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) cache_read_tokens: u64,
    pub(crate) cache_write_tokens: u64,
}

/// What an extractor learned from a response body.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Extracted {
    /// `None` when the provider did not report usage, or it could not be read.
    pub(crate) usage: Option<Usage>,
    /// The model the provider reported (1–256 visible ASCII), if any.
    pub(crate) model: Option<String>,
}

/// How an observed response body ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The body ended normally.
    Completed,
    /// The upstream body failed, or the client went away first.
    Incomplete,
}

impl Outcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Incomplete => "incomplete",
        }
    }
}

/// Incremental usage extraction from a provider's native response bytes.
pub(crate) trait Extract: Send {
    /// Feed the next bytes of the body, in order.
    fn push(&mut self, bytes: &[u8]);
    /// Finish after the last bytes (or early, on error or drop).
    fn finish(self: Box<Self>) -> Extracted;
}
