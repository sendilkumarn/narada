//! Builds the runtime pieces of a snapshot from a validated catalog: the
//! virtual key store, alias specs, limit scopes, and price entries.

use std::sync::Arc;

use thiserror::Error;

use super::types::{Catalog, Model, RouteName};
use crate::{
    access::{
        keys::{KeyStore, VirtualKey},
        policy::{ModelPattern, Policy, Rules},
    },
    config::ProviderEnablement,
    limits::{Limits, Scope},
    metering::pricing::{Price, PriceEntry},
    providers::capabilities::{Operation, Provider},
    routing::plan::{AliasSpec, DeploymentSpec},
};

/// A validated allowlist that the policy cannot represent. Validation makes
/// this unreachable; the message names the level, never a pattern.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("invalid allowlist of {level} {id:?}")]
pub(crate) struct AllowlistError {
    level: &'static str,
    id: String,
}

/// An alias deployment whose provider is not enabled.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("model alias {alias:?} requires {missing_settings}")]
pub(crate) struct DisabledProvider {
    pub(crate) alias: String,
    pub(crate) provider: Provider,
    pub(crate) missing_settings: &'static str,
}

/// Builds the virtual key store. Each key's policy holds its organization,
/// team, and key allowlists, in that order.
///
/// # Errors
/// Returns an error if a validated allowlist does not convert.
pub(crate) fn key_store(catalog: &Catalog) -> Result<KeyStore, AllowlistError> {
    let mut keys = Vec::new();
    for organization in catalog.organizations() {
        let organization_rules =
            rules(organization.routes(), organization.models()).ok_or_else(|| AllowlistError {
                level: "organization",
                id: organization.id().to_owned(),
            })?;
        for team in organization.teams() {
            let team_rules = rules(team.routes(), team.models()).ok_or_else(|| AllowlistError {
                level: "team",
                id: team.id().to_owned(),
            })?;
            for key in team.keys() {
                let key_rules =
                    rules(key.routes(), key.models()).ok_or_else(|| AllowlistError {
                        level: "virtual key",
                        id: key.id().to_owned(),
                    })?;
                keys.push(VirtualKey {
                    id: key.id().to_owned(),
                    organization: organization.id().to_owned(),
                    team: team.id().to_owned(),
                    digest: *key.digest(),
                    expires_at: key.expires_at(),
                    disabled: key.disabled(),
                    policy: Policy::new(vec![
                        organization_rules.clone(),
                        team_rules.clone(),
                        key_rules,
                    ]),
                });
            }
        }
    }
    Ok(KeyStore::new(keys))
}

/// Converts one level's validated allowlists.
fn rules(routes: Option<&[RouteName]>, models: Option<&[String]>) -> Option<Rules> {
    let routes = routes.map(|routes| {
        routes
            .iter()
            .map(|route| match route {
                RouteName::ChatCompletions => Operation::ChatCompletions,
                RouteName::Messages => Operation::Messages,
                RouteName::Embeddings => Operation::Embeddings,
                RouteName::Responses => Operation::Responses,
            })
            .collect()
    });
    let models = models
        .map(|models| {
            models
                .iter()
                .map(|model| ModelPattern::parse(model))
                .collect::<Option<Vec<_>>>()
        })
        .map_or(Some(None), |models| models.map(Some))?;
    Some(Rules { routes, models })
}

/// The alias table's specs, in catalog order.
pub(crate) fn alias_specs(catalog: &Catalog) -> Vec<(String, AliasSpec)> {
    catalog
        .models()
        .iter()
        .map(|model| {
            let deployments = model
                .deployments()
                .iter()
                .map(|deployment| DeploymentSpec {
                    provider: deployment.provider(),
                    model: deployment.model().to_owned(),
                    priority: deployment.priority(),
                    weight: deployment.weight(),
                    tags: deployment.tags().to_vec(),
                })
                .collect();
            (
                model.name().to_owned(),
                AliasSpec {
                    deployments,
                    strategy: model.strategy(),
                    rules: model.rules().to_vec(),
                },
            )
        })
        .collect()
}

/// Checks that every deployment of every alias names an enabled provider.
///
/// # Errors
/// Returns the first alias, in catalog order, with a disabled provider.
pub(crate) fn check_alias_providers(
    catalog: &Catalog,
    enablement: impl Fn(Provider) -> ProviderEnablement,
) -> Result<(), DisabledProvider> {
    catalog
        .models()
        .iter()
        .try_for_each(|model| check_model_providers(model, &enablement))
}

/// Checks that every deployment of `model` names an enabled provider.
///
/// # Errors
/// Returns the first deployment's provider that is disabled.
pub(crate) fn check_model_providers(
    model: &Model,
    enablement: impl Fn(Provider) -> ProviderEnablement,
) -> Result<(), DisabledProvider> {
    for deployment in model.deployments() {
        if let ProviderEnablement::Disabled { missing_settings } = enablement(deployment.provider())
        {
            return Err(DisabledProvider {
                alias: model.name().to_owned(),
                provider: deployment.provider(),
                missing_settings,
            });
        }
    }
    Ok(())
}

/// The limits of every organization, team, and key, including empty ones.
pub(crate) fn limit_scopes(catalog: &Catalog) -> Vec<(Scope, Limits)> {
    let mut scopes = Vec::new();
    for organization in catalog.organizations() {
        let organization_id: Arc<str> = Arc::from(organization.id());
        scopes.push((
            Scope::Organization(Arc::clone(&organization_id)),
            organization.limits(),
        ));
        for team in organization.teams() {
            scopes.push((
                Scope::Team {
                    organization: Arc::clone(&organization_id),
                    team: Arc::from(team.id()),
                },
                team.limits(),
            ));
            for key in team.keys() {
                scopes.push((Scope::Key(Arc::from(key.id())), key.limits()));
            }
        }
    }
    scopes
}

/// The price table's entries, in catalog order.
pub(crate) fn price_entries(catalog: &Catalog) -> Vec<PriceEntry> {
    catalog
        .pricing()
        .iter()
        .map(|entry| PriceEntry {
            provider: entry.provider(),
            pattern: entry.model().to_owned(),
            effective_from: entry.effective_from(),
            price: Price {
                input: entry.input(),
                output: entry.output(),
                cache_read: entry.cache_read(),
                cache_write: entry.cache_write(),
            },
        })
        .collect()
}
