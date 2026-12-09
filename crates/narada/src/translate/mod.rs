//! Protocol translation between client and provider wire formats.
//!
//! See `docs/prompts/004-protocol-translation.md` and ADR-006.

pub(crate) mod anthropic;
pub(crate) mod error;
pub(crate) mod ir;
pub(crate) mod openai;
pub(crate) mod sse;
pub(crate) mod stream;
