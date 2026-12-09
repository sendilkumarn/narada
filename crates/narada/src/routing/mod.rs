//! Model aliases, deployment plans, retries, and circuit breakers.
//!
//! See `docs/prompts/005-routing-and-resilience.md` and ADR-007.

pub(crate) mod breaker;
pub(crate) mod outcome;
pub(crate) mod plan;
