//! Model aliases, deployment plans, retries, and circuit breakers.
//!
//! Strategies, deployment statistics, tags, and rules.
//!
//! See `docs/prompts/005-routing-and-resilience.md`, ADR-007,
//! `docs/prompts/012-extensibility.md`, and ADR-014.

pub(crate) mod breaker;
pub(crate) mod outcome;
pub(crate) mod plan;
pub(crate) mod rules;
pub(crate) mod stats;
pub(crate) mod strategy;
