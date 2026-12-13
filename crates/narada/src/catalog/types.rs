//! Validated catalog types. They are built only by `validate` and convert
//! back to spec types for storage and API responses.

use std::{fmt, time::SystemTime};

use super::{
    spec::{
        CatalogSpec, DeploymentSpec, HeaderConditionSpec, KeySpec, LimitsSpec, ModelSpec,
        OrganizationSpec, PricingSpec, RuleSpec, TeamSpec, Timestamp, WhenSpec,
    },
    validate::{PICODOLLARS_PER_MICRODOLLAR, format_millionths},
};
use crate::{
    access::keys::{self, Digest},
    config::ConfigError,
    limits::{Limits, Period},
    providers::{capabilities::Provider, registry::Registry},
    routing::{rules::Rule, strategy::Strategy},
};

/// The validated catalog: organizations with their teams and keys, model
/// aliases, and pricing, in source order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Catalog {
    pub(super) organizations: Vec<Organization>,
    pub(super) models: Vec<Model>,
    pub(super) pricing: Vec<PricingEntry>,
}

impl Catalog {
    /// Validates a whole document, including uniqueness across entities.
    /// Error paths start with `prefix`: empty for the TOML file, `"stored "`
    /// for database rows. Only the built-in providers are known.
    ///
    /// # Errors
    /// Returns [`ConfigError::InvalidEntry`] naming the first invalid entry.
    #[cfg(test)]
    pub(crate) fn from_spec(spec: CatalogSpec, prefix: &str) -> Result<Self, ConfigError> {
        Self::from_spec_with(spec, prefix, &Registry::default())
    }

    /// Validates a whole document whose deployments and price entries name
    /// providers of `providers`; [`Self::from_spec`] knows only the
    /// built-ins.
    ///
    /// # Errors
    /// Returns [`ConfigError::InvalidEntry`] naming the first invalid entry,
    /// including a provider that `providers` does not define.
    pub(crate) fn from_spec_with(
        spec: CatalogSpec,
        prefix: &str,
        providers: &Registry,
    ) -> Result<Self, ConfigError> {
        super::validate::catalog(spec, prefix, providers).map_err(ConfigError::from)
    }

    /// The stored form of the catalog.
    #[cfg(test)]
    pub(crate) fn to_spec(&self) -> CatalogSpec {
        CatalogSpec {
            organizations: self
                .organizations
                .iter()
                .map(Organization::to_spec)
                .collect(),
            models: self.models.iter().map(Model::to_spec).collect(),
            pricing: self.pricing.iter().map(PricingEntry::to_spec).collect(),
        }
    }

    pub(crate) fn organizations(&self) -> &[Organization] {
        &self.organizations
    }

    pub(crate) fn models(&self) -> &[Model] {
        &self.models
    }

    /// Price entries in source order.
    pub(crate) fn pricing(&self) -> &[PricingEntry] {
        &self.pricing
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.organizations.is_empty() && self.models.is_empty() && self.pricing.is_empty()
    }

    pub(crate) fn organization(&self, id: &str) -> Option<&Organization> {
        self.organizations
            .iter()
            .find(|organization| organization.id == id)
    }

    pub(crate) fn team(&self, organization: &str, team: &str) -> Option<&Team> {
        self.organization(organization)?
            .teams
            .iter()
            .find(|candidate| candidate.id == team)
    }

    /// A key with its organization and team.
    pub(crate) fn key(&self, id: &str) -> Option<(&Organization, &Team, &Key)> {
        self.keys().find(|(_, _, key)| key.id == id)
    }

    pub(crate) fn model(&self, name: &str) -> Option<&Model> {
        self.models.iter().find(|model| model.name == name)
    }

    /// Every key with its organization and team.
    pub(crate) fn keys(&self) -> impl Iterator<Item = (&Organization, &Team, &Key)> {
        self.organizations.iter().flat_map(|organization| {
            organization
                .teams
                .iter()
                .flat_map(move |team| team.keys.iter().map(move |key| (organization, team, key)))
        })
    }

    /// Whether any virtual key is configured, enabled or not.
    pub(crate) fn has_virtual_keys(&self) -> bool {
        self.keys().next().is_some()
    }

    pub(crate) fn team_count(&self) -> usize {
        self.organizations
            .iter()
            .map(|organization| organization.teams.len())
            .sum()
    }
}

/// An inference route that a tenancy allowlist may name.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum RouteName {
    ChatCompletions,
    Messages,
    Embeddings,
    Responses,
}

impl RouteName {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "chat_completions" => Some(Self::ChatCompletions),
            "messages" => Some(Self::Messages),
            "embeddings" => Some(Self::Embeddings),
            "responses" => Some(Self::Responses),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat_completions",
            Self::Messages => "messages",
            Self::Embeddings => "embeddings",
            Self::Responses => "responses",
        }
    }
}

/// Optional route and model allowlists; `None` means the level does not restrict.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Allowlists {
    pub(super) routes: Option<Vec<RouteName>>,
    pub(super) models: Option<Vec<String>>,
}

impl Allowlists {
    fn routes_spec(&self) -> Option<Vec<String>> {
        self.routes.as_ref().map(|routes| {
            routes
                .iter()
                .map(|route| route.as_str().to_owned())
                .collect()
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Organization {
    pub(super) id: String,
    pub(super) allowlists: Allowlists,
    pub(super) limits: Limits,
    pub(super) teams: Vec<Team>,
}

impl Organization {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn routes(&self) -> Option<&[RouteName]> {
        self.allowlists.routes.as_deref()
    }

    pub(crate) fn models(&self) -> Option<&[String]> {
        self.allowlists.models.as_deref()
    }

    pub(crate) fn teams(&self) -> &[Team] {
        &self.teams
    }

    /// The level's limits; empty when the table is absent.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    /// The stored form, with teams and keys.
    #[cfg(test)]
    pub(crate) fn to_spec(&self) -> OrganizationSpec {
        OrganizationSpec {
            teams: self.teams.iter().map(Team::to_spec).collect(),
            ..self.to_spec_without_teams()
        }
    }

    /// The stored form of the organization's own fields.
    pub(crate) fn to_spec_without_teams(&self) -> OrganizationSpec {
        OrganizationSpec {
            id: self.id.clone(),
            routes: self.allowlists.routes_spec(),
            models: self.allowlists.models.clone(),
            limits: limits_spec(self.limits),
            teams: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Team {
    pub(super) id: String,
    pub(super) allowlists: Allowlists,
    pub(super) limits: Limits,
    pub(super) keys: Vec<Key>,
}

impl Team {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn routes(&self) -> Option<&[RouteName]> {
        self.allowlists.routes.as_deref()
    }

    pub(crate) fn models(&self) -> Option<&[String]> {
        self.allowlists.models.as_deref()
    }

    pub(crate) fn keys(&self) -> &[Key] {
        &self.keys
    }

    /// The level's limits; empty when the table is absent.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    /// The stored form, with keys.
    #[cfg(test)]
    pub(crate) fn to_spec(&self) -> TeamSpec {
        TeamSpec {
            keys: self.keys.iter().map(Key::to_spec).collect(),
            ..self.to_spec_without_keys()
        }
    }

    /// The stored form of the team's own fields.
    pub(crate) fn to_spec_without_keys(&self) -> TeamSpec {
        TeamSpec {
            id: self.id.clone(),
            routes: self.allowlists.routes_spec(),
            models: self.allowlists.models.clone(),
            limits: limits_spec(self.limits),
            keys: Vec::new(),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Key {
    pub(super) id: String,
    pub(super) digest: Digest,
    pub(super) expires_at: Option<SystemTime>,
    pub(super) disabled: bool,
    pub(super) allowlists: Allowlists,
    pub(super) limits: Limits,
}

impl Key {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// The SHA-256 digest of the key; the key itself is never stored.
    pub(crate) fn digest(&self) -> &Digest {
        &self.digest
    }

    /// The digest as 64 lowercase hexadecimal characters.
    pub(crate) fn sha256(&self) -> String {
        keys::to_hex(&self.digest)
    }

    pub(crate) fn expires_at(&self) -> Option<SystemTime> {
        self.expires_at
    }

    pub(crate) fn disabled(&self) -> bool {
        self.disabled
    }

    pub(crate) fn routes(&self) -> Option<&[RouteName]> {
        self.allowlists.routes.as_deref()
    }

    pub(crate) fn models(&self) -> Option<&[String]> {
        self.allowlists.models.as_deref()
    }

    /// The level's limits; empty when the table is absent.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    /// The stored form, including the hash.
    pub(crate) fn to_spec(&self) -> KeySpec {
        KeySpec {
            id: self.id.clone(),
            sha256: self.sha256(),
            expires_at: self.expires_at.map(Timestamp::from_system_time),
            disabled: self.disabled,
            routes: self.allowlists.routes_spec(),
            models: self.allowlists.models.clone(),
            limits: limits_spec(self.limits),
        }
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The hash is derived from key material, so debug output omits it.
        formatter
            .debug_struct("Key")
            .field("id", &self.id)
            .field("sha256", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("disabled", &self.disabled)
            .field("allowlists", &self.allowlists)
            .field("limits", &self.limits)
            .finish()
    }
}

/// The spec of a level's limits; `None` when nothing is limited.
fn limits_spec(limits: Limits) -> Option<LimitsSpec> {
    if limits.is_empty() {
        return None;
    }
    let period = |period| {
        match period {
            Period::Daily => "daily",
            Period::Monthly => "monthly",
            Period::Total => "total",
        }
        .to_owned()
    };
    Some(LimitsSpec {
        requests_per_minute: limits.requests_per_minute.map(i64::from),
        tokens_per_minute: limits.tokens_per_minute.and_then(|v| i64::try_from(v).ok()),
        max_concurrent_requests: limits.max_concurrent_requests.map(i64::from),
        budget_usd: limits
            .budget
            .map(|(budget, _)| format_millionths(budget / PICODOLLARS_PER_MICRODOLLAR)),
        budget_period: limits
            .budget
            .map(|(_, budget_period)| period(budget_period)),
        token_quota: limits
            .token_quota
            .and_then(|(quota, _)| i64::try_from(quota).ok()),
        token_quota_period: limits
            .token_quota
            .map(|(_, quota_period)| period(quota_period)),
    })
}

/// A model alias: its deployments, strategy, and routing rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Model {
    pub(super) name: String,
    pub(super) deployments: Vec<Deployment>,
    pub(super) strategy: Strategy,
    pub(super) rules: Vec<Rule>,
}

impl Model {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn deployments(&self) -> &[Deployment] {
        &self.deployments
    }

    pub(crate) fn strategy(&self) -> Strategy {
        self.strategy
    }

    pub(crate) fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// The stored form; the default strategy and empty lists are omitted.
    pub(crate) fn to_spec(&self) -> ModelSpec {
        ModelSpec {
            name: self.name.clone(),
            deployments: self
                .deployments
                .iter()
                .map(|deployment| DeploymentSpec {
                    provider: deployment.provider.name().to_owned(),
                    model: deployment.model.clone(),
                    priority: i64::from(deployment.priority),
                    weight: i64::from(deployment.weight),
                    tags: deployment.tags.clone(),
                })
                .collect(),
            strategy: (self.strategy != Strategy::Priority)
                .then(|| self.strategy.as_str().to_owned()),
            rules: self.rules.iter().map(rule_spec).collect(),
        }
    }
}

fn rule_spec(rule: &Rule) -> RuleSpec {
    RuleSpec {
        when: WhenSpec {
            organization: rule.organizations.clone(),
            team: rule.teams.clone(),
            key_id: rule.key_ids.clone(),
            header: rule.header.as_ref().map(|header| HeaderConditionSpec {
                name: header.name.as_str().to_owned(),
                values: header.values.clone(),
            }),
        },
        require_tags: rule.require_tags.clone(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Deployment {
    pub(super) provider: Provider,
    pub(super) model: String,
    pub(super) priority: u8,
    pub(super) weight: u16,
    pub(super) tags: Vec<String>,
}

impl Deployment {
    pub(crate) fn provider(&self) -> Provider {
        self.provider
    }

    pub(crate) fn model(&self) -> &str {
        &self.model
    }

    pub(crate) fn priority(&self) -> u8 {
        self.priority
    }

    pub(crate) fn weight(&self) -> u16 {
        self.weight
    }

    pub(crate) fn tags(&self) -> &[String] {
        &self.tags
    }
}

/// One versioned price entry. Prices are integer picodollars per token
/// (USD per million tokens × 10⁶).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PricingEntry {
    pub(super) provider: Provider,
    pub(super) model: String,
    pub(super) effective_from: SystemTime,
    pub(super) input: u64,
    pub(super) output: u64,
    pub(super) cache_read: u64,
    pub(super) cache_write: u64,
}

impl PricingEntry {
    pub(crate) fn provider(&self) -> Provider {
        self.provider
    }

    /// An exact model, or a prefix ending in `*`.
    pub(crate) fn model(&self) -> &str {
        &self.model
    }

    pub(crate) fn effective_from(&self) -> SystemTime {
        self.effective_from
    }

    /// Picodollars per uncached input token.
    pub(crate) fn input(&self) -> u64 {
        self.input
    }

    /// Picodollars per output token.
    pub(crate) fn output(&self) -> u64 {
        self.output
    }

    /// Picodollars per cache-read token.
    pub(crate) fn cache_read(&self) -> u64 {
        self.cache_read
    }

    /// Picodollars per cache-write token.
    pub(crate) fn cache_write(&self) -> u64 {
        self.cache_write
    }

    /// The stored form, with both cache prices written out.
    pub(crate) fn to_spec(&self) -> PricingSpec {
        let price = |picodollars: u64| format_millionths(u128::from(picodollars));
        PricingSpec {
            provider: self.provider.name().to_owned(),
            model: self.model.clone(),
            effective_from: Timestamp::from_system_time(self.effective_from),
            input_per_million: price(self.input),
            output_per_million: price(self.output),
            cache_read_per_million: Some(price(self.cache_read)),
            cache_write_per_million: Some(price(self.cache_write)),
        }
    }
}
