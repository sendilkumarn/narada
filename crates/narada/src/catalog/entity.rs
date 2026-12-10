//! Validation of one entity from a management API body, with paths relative
//! to the body, against the uniqueness context of the current catalog.
//! Field errors are checked before conflicts.

use thiserror::Error;

use super::{
    spec::{KeyPatch, KeySpec, LevelPatch, ModelSpec, OrganizationSpec, PricingSpec, TeamSpec},
    types::{Catalog, Key, Model, Organization, PricingEntry, Team},
    validate::{
        self, Invalid, MAX_PRICING_ENTRIES, MAX_TENANCY_ENTRIES, allowlists, key_fields, key_id,
        limits, pricing_key, sha256, tenant_id,
    },
};
use crate::providers::registry::Registry;

/// Why an entity was refused. Messages never hold a value.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub(crate) enum EntityError {
    /// A field, named by its path relative to the body, is invalid.
    #[error("invalid {path}; expected {expected}")]
    Invalid {
        path: String,
        expected: &'static str,
    },
    /// The entity conflicts with the catalog: a duplicate id, hash, name, or
    /// price identity, or a full collection.
    #[error("{0}")]
    Conflict(&'static str),
}

impl From<Invalid> for EntityError {
    fn from(invalid: Invalid) -> Self {
        Self::Invalid {
            path: invalid.path,
            expected: invalid.expected,
        }
    }
}

fn conflict<T>(message: &'static str) -> Result<T, EntityError> {
    Err(EntityError::Conflict(message))
}

fn immutable_id(current: &str, given: Option<&str>) -> Result<(), EntityError> {
    match given {
        Some(given) if given != current => Err(EntityError::Invalid {
            path: "id".to_owned(),
            expected: "the current id; ids are immutable",
        }),
        _ => Ok(()),
    }
}

/// Validates a new organization's own fields; teams are created separately.
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field or a nonempty
/// `teams`, and [`EntityError::Conflict`] for a duplicate id or a full catalog.
pub(crate) fn organization(
    catalog: &Catalog,
    spec: OrganizationSpec,
) -> Result<Organization, EntityError> {
    tenant_id("", &spec.id)?;
    let allowlists = allowlists("", spec.routes, spec.models)?;
    let limits = limits("", spec.limits)?;
    if !spec.teams.is_empty() {
        return Err(EntityError::Invalid {
            path: "teams".to_owned(),
            expected: "no teams; create teams separately",
        });
    }
    if catalog.organization(&spec.id).is_some() {
        return conflict("an organization with this id already exists");
    }
    if catalog.organizations().len() >= MAX_TENANCY_ENTRIES {
        return conflict("the catalog already holds 1000 organizations");
    }
    Ok(Organization {
        id: spec.id,
        allowlists,
        limits,
        teams: Vec::new(),
    })
}

/// Validates a new team's own fields in `organization`; keys are created
/// separately.
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field or a nonempty
/// `keys`, and [`EntityError::Conflict`] for a team id already in the
/// organization or a full organization.
pub(crate) fn team(organization: &Organization, spec: TeamSpec) -> Result<Team, EntityError> {
    tenant_id("", &spec.id)?;
    let allowlists = allowlists("", spec.routes, spec.models)?;
    let limits = limits("", spec.limits)?;
    if !spec.keys.is_empty() {
        return Err(EntityError::Invalid {
            path: "keys".to_owned(),
            expected: "no keys; create keys separately",
        });
    }
    if organization.teams().iter().any(|team| team.id() == spec.id) {
        return conflict("a team with this id already exists in the organization");
    }
    if organization.teams().len() >= MAX_TENANCY_ENTRIES {
        return conflict("the organization already holds 1000 teams");
    }
    Ok(Team {
        id: spec.id,
        allowlists,
        limits,
        keys: Vec::new(),
    })
}

/// Validates a new key for `team`, whose hash is given or was generated with
/// [`super::spec::NewKeySpec::into_key_spec`].
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field, and
/// [`EntityError::Conflict`] for a key id or hash already in the catalog or
/// a full team.
pub(crate) fn key(catalog: &Catalog, team: &Team, spec: KeySpec) -> Result<Key, EntityError> {
    key_id("", &spec.id)?;
    let digest = sha256("", &spec.sha256)?;
    let key = key_fields("", spec, digest)?;
    if catalog.key(&key.id).is_some() {
        return conflict("a key with this id already exists");
    }
    if catalog
        .keys()
        .any(|(_, _, existing)| existing.digest == digest)
    {
        return conflict("a key with this sha256 already exists");
    }
    if team.keys().len() >= MAX_TENANCY_ENTRIES {
        return conflict("the team already holds 1000 keys");
    }
    Ok(key)
}

/// Validates an alias that creates or replaces the alias of the same name.
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field.
pub(crate) fn model(spec: ModelSpec, providers: &Registry) -> Result<Model, EntityError> {
    Ok(validate::model("", spec, providers)?)
}

/// Validates an alias that must not exist yet.
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field and
/// [`EntityError::Conflict`] for an alias name already in the catalog.
#[cfg(test)]
pub(crate) fn new_model(catalog: &Catalog, spec: ModelSpec) -> Result<Model, EntityError> {
    let model = model(spec, &Registry::default())?;
    if catalog.model(&model.name).is_some() {
        return conflict("a model alias with this name already exists");
    }
    Ok(model)
}

/// Validates a new price entry.
///
/// # Errors
/// Returns [`EntityError::Invalid`] for an invalid field and
/// [`EntityError::Conflict`] for an entry with the same provider, model, and
/// `effective_from`, or a full price list.
pub(crate) fn pricing(
    catalog: &Catalog,
    spec: PricingSpec,
    providers: &Registry,
) -> Result<PricingEntry, EntityError> {
    let entry = validate::pricing_entry("", spec, providers)?;
    if catalog
        .pricing()
        .iter()
        .any(|existing| pricing_key(existing) == pricing_key(&entry))
    {
        return conflict(
            "a pricing entry with this provider, model, and effective_from already exists",
        );
    }
    if catalog.pricing().len() >= MAX_PRICING_ENTRIES {
        return conflict("the catalog already holds 10000 pricing entries");
    }
    Ok(entry)
}

impl Organization {
    /// Applies a partial update to the organization's own fields; its teams
    /// are kept.
    ///
    /// # Errors
    /// Returns [`EntityError::Invalid`] for an invalid field or a changed id.
    pub(crate) fn patched(&self, patch: LevelPatch) -> Result<Self, EntityError> {
        immutable_id(&self.id, patch.id.as_deref())?;
        let spec = self.to_spec_without_teams();
        let routes = patch.routes.unwrap_or(spec.routes);
        let models = patch.models.unwrap_or(spec.models);
        let limits_spec = patch.limits.unwrap_or(spec.limits);
        Ok(Self {
            id: self.id.clone(),
            allowlists: allowlists("", routes, models)?,
            limits: limits("", limits_spec)?,
            teams: self.teams.clone(),
        })
    }
}

impl Team {
    /// Applies a partial update to the team's own fields; its keys are kept.
    ///
    /// # Errors
    /// Returns [`EntityError::Invalid`] for an invalid field or a changed id.
    pub(crate) fn patched(&self, patch: LevelPatch) -> Result<Self, EntityError> {
        immutable_id(&self.id, patch.id.as_deref())?;
        let spec = self.to_spec_without_keys();
        let routes = patch.routes.unwrap_or(spec.routes);
        let models = patch.models.unwrap_or(spec.models);
        let limits_spec = patch.limits.unwrap_or(spec.limits);
        Ok(Self {
            id: self.id.clone(),
            allowlists: allowlists("", routes, models)?,
            limits: limits("", limits_spec)?,
            keys: self.keys.clone(),
        })
    }
}

impl Key {
    /// Applies a partial update; the id and hash are kept.
    ///
    /// # Errors
    /// Returns [`EntityError::Invalid`] for an invalid field or a changed id.
    pub(crate) fn patched(&self, patch: KeyPatch) -> Result<Self, EntityError> {
        immutable_id(&self.id, patch.id.as_deref())?;
        let spec = self.to_spec();
        let spec = KeySpec {
            expires_at: patch.expires_at.unwrap_or(spec.expires_at),
            disabled: patch.disabled.unwrap_or(spec.disabled),
            routes: patch.routes.unwrap_or(spec.routes),
            models: patch.models.unwrap_or(spec.models),
            limits: patch.limits.unwrap_or(spec.limits),
            ..spec
        };
        Ok(key_fields("", spec, self.digest)?)
    }
}
