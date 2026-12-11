//! Cluster coordination over PostgreSQL (Milestone 11): the node registry
//! with heartbeats ([`node`]) and catalog propagation by `LISTEN/NOTIFY` and
//! polling ([`catalog`]).
//!
//! See `docs/prompts/011-distributed-deployment.md` and ADR-013. Nodes share
//! nothing but the database: circuit breakers, connection pools, and
//! in-flight request state stay per node.

pub(crate) mod catalog;
pub(crate) mod limits;
pub(crate) mod node;

pub(crate) use self::node::{Node, NodeSettings};
