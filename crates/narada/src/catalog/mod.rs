//! The catalog: organizations (with teams and keys), model aliases, and
//! pricing. Spec types parse from TOML, database rows, and API JSON, and one
//! validation implementation serves all three.
//!
//! - [`spec`]: the unvalidated serde form, with the TOML field names.
//! - [`Catalog::from_spec`]: validates a whole document.
//! - [`entity`]: validates one entity of a management API body.
//! - [`build`]: builds the runtime snapshot pieces from a [`Catalog`].
//!
//! See `docs/prompts/009-control-plane.md` and ADR-011.

pub(crate) mod build;
pub(crate) mod entity;
pub(crate) mod spec;
pub(crate) mod time;
mod types;
pub(crate) mod validate;

#[allow(unused_imports, reason = "used by the Milestone 9 control plane")]
pub(crate) use entity::EntityError;
#[allow(unused_imports, reason = "used by the Milestone 9 control plane")]
pub(crate) use types::{
    Allowlists, Catalog, Deployment, DeploymentProvider, Key, Model, Organization, PricingEntry,
    RouteName, Team,
};

#[cfg(test)]
mod tests;
