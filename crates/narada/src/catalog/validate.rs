//! The one catalog validation implementation, for the TOML file, database
//! rows, and management API bodies. Every error names the invalid field by
//! its path and never holds a value.

use std::{collections::HashSet, time::SystemTime};

use super::{
    spec::{
        CatalogSpec, DeploymentSpec, HeaderConditionSpec, KeySpec, LimitsSpec, ModelSpec,
        OrganizationSpec, PricingSpec, RuleSpec, TeamSpec, Timestamp,
    },
    types::{
        Allowlists, Catalog, Deployment, Key, Model, Organization, PricingEntry, RouteName, Team,
    },
};
use crate::{
    access::keys::{self, Digest},
    config::ConfigError,
    limits::{Limits, Period},
    metering::pricing::Picodollars,
    providers::{capabilities::Provider, registry::Registry},
    routing::{
        rules::{HeaderCondition, ROUTE_HEADER_PREFIX, Rule},
        strategy::Strategy,
    },
};

/// The most organizations in a catalog, teams in an organization, and keys
/// in a team.
pub(crate) const MAX_TENANCY_ENTRIES: usize = 1000;
pub(crate) const MAX_PRICING_ENTRIES: usize = 10_000;
pub(crate) const TENANT_ID_EXPECTED: &str = "1 to 64 characters from a-z, 0-9, '-', or '_'";
pub(crate) const KEY_ID_EXPECTED: &str = "1 to 128 characters from a-z, 0-9, '-', '_', or '.'";
pub(crate) const SHA256_EXPECTED: &str = "64 lowercase hexadecimal characters";
pub(crate) const MODEL_NAME_EXPECTED: &str =
    "1 to 128 characters from A-Z, a-z, 0-9, '.', '_', ':', or '-'";
pub(crate) const MODEL_PATTERN_EXPECTED: &str =
    "1 to 256 visible ASCII characters with '*' only as the last character";
pub(crate) const OFFSET_DATE_TIME_EXPECTED: &str =
    "an offset date-time with date, time, and offset, at or after 1970-01-01T00:00:00Z";
pub(crate) const BUDGET_EXPECTED: &str =
    "a decimal string greater than 0 and at most 1000000000 with at most 6 fractional digits";
pub(crate) const PERIOD_EXPECTED: &str = "daily, monthly, or total";
pub(crate) const PRICE_EXPECTED: &str =
    "a decimal string from 0 to 1000000 with at most 6 fractional digits";
pub(crate) const TAG_EXPECTED: &str = "1 to 32 characters from a-z, 0-9, '-', or '_'";
pub(crate) const ROUTE_HEADER_EXPECTED: &str =
    "x-narada-route- followed by 1 to 48 characters from a-z, 0-9, or '-'";
pub(crate) const HEADER_VALUE_EXPECTED: &str = "1 to 256 visible ASCII characters";
/// The most tags on a deployment and required by a rule.
const MAX_TAGS: usize = 16;
/// The most rules of an alias.
const MAX_RULES: usize = 32;
/// The most ids in one rule condition.
const MAX_RULE_IDS: usize = 1000;
/// The most values of a rule's header condition.
const MAX_HEADER_VALUES: usize = 32;
/// The largest budget, 1000000000 USD, in millionths of a dollar.
const MAX_BUDGET_MICRODOLLARS: u64 = 1_000_000_000_000_000;
pub(crate) const PICODOLLARS_PER_MICRODOLLAR: Picodollars = 1_000_000;
/// The largest price, 1000000 USD per million tokens, in picodollars per token.
const MAX_PRICE_PICODOLLARS: u64 = 1_000_000_000_000;

/// An invalid field, named by its full path. Never holds a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Invalid {
    pub(crate) path: String,
    pub(crate) expected: &'static str,
}

impl From<Invalid> for ConfigError {
    fn from(invalid: Invalid) -> Self {
        Self::InvalidEntry {
            path: invalid.path,
            expected: invalid.expected,
        }
    }
}

fn invalid(path: String, expected: &'static str) -> Invalid {
    Invalid { path, expected }
}

/// Joins a field to the path of its level; an empty base is the request body.
pub(crate) fn join(base: &str, field: &str) -> String {
    if base.is_empty() {
        field.to_owned()
    } else {
        format!("{base}.{field}")
    }
}

/// Whether `value` is 1 to `max_len` characters from a-z, 0-9, '-', '_', and
/// '.' if `allow_dot`.
pub(crate) fn valid_tenancy_id(value: &str, max_len: usize, allow_dot: bool) -> bool {
    (1..=max_len).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'-' | b'_')
                || (allow_dot && byte == b'.')
        })
}

fn valid_model_pattern(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    (1..=256).contains(&bytes.len())
        && bytes.iter().all(u8::is_ascii_graphic)
        && bytes
            .split_last()
            .is_some_and(|(_, prefix)| !prefix.contains(&b'*'))
}

/// Validates the id of the organization or team at `path`.
pub(super) fn tenant_id(path: &str, id: &str) -> Result<(), Invalid> {
    if valid_tenancy_id(id, 64, false) {
        Ok(())
    } else {
        Err(invalid(join(path, "id"), TENANT_ID_EXPECTED))
    }
}

pub(super) fn key_id(path: &str, id: &str) -> Result<(), Invalid> {
    if valid_tenancy_id(id, 128, true) {
        Ok(())
    } else {
        Err(invalid(join(path, "id"), KEY_ID_EXPECTED))
    }
}

/// Parses the `sha256` of the key at `path`.
pub(super) fn sha256(path: &str, value: &str) -> Result<Digest, Invalid> {
    keys::parse_hex(value).ok_or_else(|| invalid(join(path, "sha256"), SHA256_EXPECTED))
}

/// Converts the instant in `field` of the entry at `path`.
pub(super) fn timestamp(path: &str, field: &str, value: &Timestamp) -> Result<SystemTime, Invalid> {
    value
        .to_system_time()
        .ok_or_else(|| invalid(join(path, field), OFFSET_DATE_TIME_EXPECTED))
}

/// Validates the allowlists of the level at `path`.
pub(super) fn allowlists(
    path: &str,
    routes: Option<Vec<String>>,
    models: Option<Vec<String>>,
) -> Result<Allowlists, Invalid> {
    Ok(Allowlists {
        routes: routes
            .map(|routes| validate_routes(&join(path, "routes"), &routes))
            .transpose()?,
        models: models
            .map(|models| validate_model_patterns(&join(path, "models"), models))
            .transpose()?,
    })
}

fn validate_routes(path: &str, routes: &[String]) -> Result<Vec<RouteName>, Invalid> {
    if !(1..=4).contains(&routes.len()) {
        return Err(invalid(path.to_owned(), "1 to 4 routes"));
    }
    let mut parsed = Vec::with_capacity(routes.len());
    for (index, route) in routes.iter().enumerate() {
        let route = RouteName::parse(route).ok_or_else(|| {
            invalid(
                format!("{path}[{index}]"),
                "chat_completions, messages, embeddings, or responses",
            )
        })?;
        if parsed.contains(&route) {
            return Err(invalid(format!("{path}[{index}]"), "a unique route"));
        }
        parsed.push(route);
    }
    Ok(parsed)
}

fn validate_model_patterns(path: &str, models: Vec<String>) -> Result<Vec<String>, Invalid> {
    if !(1..=64).contains(&models.len()) {
        return Err(invalid(path.to_owned(), "1 to 64 model patterns"));
    }
    let mut seen = HashSet::with_capacity(models.len());
    for (index, pattern) in models.iter().enumerate() {
        if !valid_model_pattern(pattern) {
            return Err(invalid(format!("{path}[{index}]"), MODEL_PATTERN_EXPECTED));
        }
        if !seen.insert(pattern.as_str()) {
            return Err(invalid(
                format!("{path}[{index}]"),
                "a unique model pattern",
            ));
        }
    }
    Ok(models)
}

/// Validates the `limits` table of the level at `path`; absent is empty.
pub(super) fn limits(path: &str, limits: Option<LimitsSpec>) -> Result<Limits, Invalid> {
    let Some(limits) = limits else {
        return Ok(Limits::default());
    };
    let limits_path = join(path, "limits");
    let invalid = |field, expected| invalid(format!("{limits_path}.{field}"), expected);
    let period = |field, value: Option<String>, amount_set: bool, alone_expected| match value {
        None => Ok(Period::Monthly),
        Some(_) if !amount_set => Err(invalid(field, alone_expected)),
        Some(value) => parse_period(&value).ok_or_else(|| invalid(field, PERIOD_EXPECTED)),
    };

    let requests_per_minute = bounded_integer(limits.requests_per_minute, 1_000_000)
        .map_err(|()| invalid("requests_per_minute", "an integer from 1 to 1000000"))?;
    let tokens_per_minute = bounded_integer(limits.tokens_per_minute, 1_000_000_000)
        .map_err(|()| invalid("tokens_per_minute", "an integer from 1 to 1000000000"))?;
    let max_concurrent_requests = bounded_integer(limits.max_concurrent_requests, 100_000)
        .map_err(|()| invalid("max_concurrent_requests", "an integer from 1 to 100000"))?;
    let budget = limits
        .budget_usd
        .map(|value| {
            parse_budget_picodollars(&value).ok_or_else(|| invalid("budget_usd", BUDGET_EXPECTED))
        })
        .transpose()?;
    let budget_period = period(
        "budget_period",
        limits.budget_period,
        budget.is_some(),
        "budget_period only alongside budget_usd",
    )?;
    let token_quota = bounded_integer(limits.token_quota, 1_000_000_000_000)
        .map_err(|()| invalid("token_quota", "an integer from 1 to 1000000000000"))?;
    let token_quota_period = period(
        "token_quota_period",
        limits.token_quota_period,
        token_quota.is_some(),
        "token_quota_period only alongside token_quota",
    )?;
    Ok(Limits {
        requests_per_minute,
        tokens_per_minute,
        max_concurrent_requests,
        budget: budget.map(|budget| (budget, budget_period)),
        token_quota: token_quota.map(|quota| (quota, token_quota_period)),
    })
}

/// Checks that an optional integer is from 1 to `max`, which fits in `T`.
fn bounded_integer<T: TryFrom<i64>>(value: Option<i64>, max: i64) -> Result<Option<T>, ()> {
    value
        .map(|value| {
            if (1..=max).contains(&value) {
                T::try_from(value).map_err(|_| ())
            } else {
                Err(())
            }
        })
        .transpose()
}

fn parse_period(value: &str) -> Option<Period> {
    match value {
        "daily" => Some(Period::Daily),
        "monthly" => Some(Period::Monthly),
        "total" => Some(Period::Total),
        _ => None,
    }
}

/// Parses a USD budget, `D+(.D{1,6})?` greater than 0 and up to 1000000000,
/// into picodollars.
pub(crate) fn parse_budget_picodollars(value: &str) -> Option<Picodollars> {
    parse_decimal_millionths(value, MAX_BUDGET_MICRODOLLARS)
        .filter(|&microdollars| microdollars > 0)
        .map(|microdollars| Picodollars::from(microdollars) * PICODOLLARS_PER_MICRODOLLAR)
}

/// Parses USD per million tokens, `D+(.D{1,6})?` up to 1000000, into
/// picodollars per token.
pub(crate) fn parse_price_picodollars(value: &str) -> Option<u64> {
    parse_decimal_millionths(value, MAX_PRICE_PICODOLLARS)
}

/// Parses a Milestone 7 decimal string, `D+(.D{1,6})?`, into millionths of
/// its unit, accepting results up to `max`.
fn parse_decimal_millionths(value: &str, max: u64) -> Option<u64> {
    let (integer, fraction) = match value.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (value, None),
    };
    let all_digits =
        |digits: &str| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
    if !all_digits(integer) || fraction.is_some_and(|fraction| !all_digits(fraction)) {
        return None;
    }
    let fraction = fraction.unwrap_or_default();
    if fraction.len() > 6 {
        return None;
    }
    let mut millionths: u64 = 0;
    let padding = std::iter::repeat_n(b'0', 6 - fraction.len());
    for digit in integer.bytes().chain(fraction.bytes()).chain(padding) {
        millionths = millionths
            .checked_mul(10)?
            .checked_add(u64::from(digit - b'0'))?;
    }
    (millionths <= max).then_some(millionths)
}

/// Formats millionths of a unit as the shortest decimal string that parses
/// back to them.
pub(crate) fn format_millionths(millionths: u128) -> String {
    let integer = millionths / 1_000_000;
    let fraction = millionths % 1_000_000;
    if fraction == 0 {
        integer.to_string()
    } else {
        let digits = format!("{fraction:06}");
        format!("{integer}.{}", digits.trim_end_matches('0'))
    }
}

/// Validates an alias name at `path`.
pub(super) fn model_name(path: &str, name: &str) -> Result<(), Invalid> {
    if (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
    {
        Ok(())
    } else {
        Err(invalid(join(path, "name"), MODEL_NAME_EXPECTED))
    }
}

/// The provider named `name` in `providers`.
fn provider(providers: &Registry, name: &str) -> Result<Provider, &'static str> {
    providers
        .get(name)
        .ok_or(if providers.custom().next().is_none() {
            "openai or anthropic"
        } else {
            "openai, anthropic, or a configured custom provider"
        })
}

/// Validates the deployments of the alias at `path`. Each names a provider
/// of `providers`.
pub(super) fn deployments(
    path: &str,
    deployments: Vec<DeploymentSpec>,
    providers: &Registry,
) -> Result<Vec<Deployment>, Invalid> {
    let deployments_path = join(path, "deployments");
    if !(1..=16).contains(&deployments.len()) {
        return Err(invalid(deployments_path, "1 to 16 deployments"));
    }
    deployments
        .into_iter()
        .enumerate()
        .map(|(index, deployment)| {
            let invalid =
                |field, expected| invalid(format!("{deployments_path}[{index}].{field}"), expected);
            let provider = provider(providers, &deployment.provider)
                .map_err(|expected| invalid("provider", expected))?;
            if !(1..=256).contains(&deployment.model.len())
                || !deployment.model.as_bytes().iter().all(u8::is_ascii_graphic)
            {
                return Err(invalid("model", "1 to 256 visible ASCII characters"));
            }
            let priority = u8::try_from(deployment.priority)
                .ok()
                .filter(|value| *value <= 100)
                .ok_or_else(|| invalid("priority", "an integer from 0 to 100"))?;
            let weight = u16::try_from(deployment.weight)
                .ok()
                .filter(|value| (1..=1000).contains(value))
                .ok_or_else(|| invalid("weight", "an integer from 1 to 1000"))?;
            let tags = tags(
                &format!("{deployments_path}[{index}].tags"),
                deployment.tags,
                0,
                "at most 16 tags",
            )?;
            Ok(Deployment {
                provider,
                model: deployment.model,
                priority,
                weight,
                tags,
            })
        })
        .collect()
}

/// Validates the tag list at `path`: at least `min` and at most 16 unique
/// tags.
fn tags(
    path: &str,
    tags: Vec<String>,
    min: usize,
    count_expected: &'static str,
) -> Result<Vec<String>, Invalid> {
    if !(min..=MAX_TAGS).contains(&tags.len()) {
        return Err(invalid(path.to_owned(), count_expected));
    }
    let mut seen = HashSet::with_capacity(tags.len());
    for (index, tag) in tags.iter().enumerate() {
        if !valid_tenancy_id(tag, 32, false) {
            return Err(invalid(format!("{path}[{index}]"), TAG_EXPECTED));
        }
        if !seen.insert(tag.as_str()) {
            return Err(invalid(format!("{path}[{index}]"), "a unique tag"));
        }
    }
    Ok(tags)
}

/// Validates an optional id list of a rule condition at `path`.
fn rule_ids(
    path: &str,
    ids: Option<Vec<String>>,
    max_len: usize,
    allow_dot: bool,
    expected: &'static str,
) -> Result<Option<Vec<String>>, Invalid> {
    let Some(ids) = ids else {
        return Ok(None);
    };
    if !(1..=MAX_RULE_IDS).contains(&ids.len()) {
        return Err(invalid(path.to_owned(), "1 to 1000 ids"));
    }
    for (index, id) in ids.iter().enumerate() {
        if !valid_tenancy_id(id, max_len, allow_dot) {
            return Err(invalid(format!("{path}[{index}]"), expected));
        }
    }
    Ok(Some(ids))
}

fn header_condition(path: &str, spec: HeaderConditionSpec) -> Result<HeaderCondition, Invalid> {
    let suffix = spec
        .name
        .strip_prefix(ROUTE_HEADER_PREFIX)
        .unwrap_or_default();
    let name = (1..=48)
        .contains(&suffix.len())
        .then_some(())
        .filter(|()| {
            suffix
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
        .and_then(|()| axum::http::HeaderName::from_bytes(spec.name.as_bytes()).ok())
        .ok_or_else(|| invalid(join(path, "name"), ROUTE_HEADER_EXPECTED))?;
    let values_path = join(path, "values");
    if !(1..=MAX_HEADER_VALUES).contains(&spec.values.len()) {
        return Err(invalid(values_path, "1 to 32 values"));
    }
    for (index, value) in spec.values.iter().enumerate() {
        if !(1..=256).contains(&value.len()) || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(invalid(
                format!("{values_path}[{index}]"),
                HEADER_VALUE_EXPECTED,
            ));
        }
    }
    Ok(HeaderCondition {
        name,
        values: spec.values,
    })
}

/// Validates the rules of the alias at `path`.
fn rules(path: &str, rules: Vec<RuleSpec>) -> Result<Vec<Rule>, Invalid> {
    let rules_path = join(path, "rules");
    if rules.len() > MAX_RULES {
        return Err(invalid(rules_path, "at most 32 rules"));
    }
    rules
        .into_iter()
        .enumerate()
        .map(|(index, rule)| {
            let path = format!("{rules_path}[{index}]");
            let when_path = join(&path, "when");
            let when = rule.when;
            if when.organization.is_none()
                && when.team.is_none()
                && when.key_id.is_none()
                && when.header.is_none()
            {
                return Err(invalid(
                    when_path,
                    "at least one of organization, team, key_id, or header",
                ));
            }
            Ok(Rule {
                organizations: rule_ids(
                    &join(&when_path, "organization"),
                    when.organization,
                    64,
                    false,
                    TENANT_ID_EXPECTED,
                )?,
                teams: rule_ids(
                    &join(&when_path, "team"),
                    when.team,
                    64,
                    false,
                    TENANT_ID_EXPECTED,
                )?,
                key_ids: rule_ids(
                    &join(&when_path, "key_id"),
                    when.key_id,
                    128,
                    true,
                    KEY_ID_EXPECTED,
                )?,
                header: when
                    .header
                    .map(|header| header_condition(&join(&when_path, "header"), header))
                    .transpose()?,
                require_tags: tags(
                    &join(&path, "require_tags"),
                    rule.require_tags,
                    1,
                    "1 to 16 tags",
                )?,
            })
        })
        .collect()
}

/// Validates one alias at `path`, without uniqueness.
pub(super) fn model(path: &str, spec: ModelSpec, providers: &Registry) -> Result<Model, Invalid> {
    model_name(path, &spec.name)?;
    let deployments = deployments(path, spec.deployments, providers)?;
    let strategy = spec
        .strategy
        .map(|value| {
            Strategy::parse(&value)
                .ok_or_else(|| invalid(join(path, "strategy"), Strategy::EXPECTED))
        })
        .transpose()?
        .unwrap_or_default();
    let rules = rules(path, spec.rules)?;
    Ok(Model {
        name: spec.name,
        deployments,
        strategy,
        rules,
    })
}

/// Validates one price entry at `path`, without uniqueness.
pub(super) fn pricing_entry(
    path: &str,
    spec: PricingSpec,
    providers: &Registry,
) -> Result<PricingEntry, Invalid> {
    let invalid = |field, expected| invalid(join(path, field), expected);
    let provider =
        provider(providers, &spec.provider).map_err(|expected| invalid("provider", expected))?;
    if !valid_model_pattern(&spec.model) {
        return Err(invalid("model", MODEL_PATTERN_EXPECTED));
    }
    let effective_from = timestamp(path, "effective_from", &spec.effective_from)?;
    let price = |field, value: &str| {
        parse_price_picodollars(value).ok_or_else(|| invalid(field, PRICE_EXPECTED))
    };
    let input = price("input_per_million", &spec.input_per_million)?;
    let output = price("output_per_million", &spec.output_per_million)?;
    let cache_read = spec
        .cache_read_per_million
        .map(|value| price("cache_read_per_million", &value))
        .transpose()?
        .unwrap_or(input);
    let cache_write = spec
        .cache_write_per_million
        .map(|value| price("cache_write_per_million", &value))
        .transpose()?
        .unwrap_or(input);
    Ok(PricingEntry {
        provider,
        model: spec.model,
        effective_from,
        input,
        output,
        cache_read,
        cache_write,
    })
}

/// The identity of a price entry, unique in a catalog.
pub(super) fn pricing_key(entry: &PricingEntry) -> (Provider, &str, SystemTime) {
    (entry.provider, &entry.model, entry.effective_from)
}

/// Validates the fields of the key at `path` after its id and hash, which the
/// caller has checked.
pub(super) fn key_fields(path: &str, spec: KeySpec, digest: Digest) -> Result<Key, Invalid> {
    let expires_at = spec
        .expires_at
        .as_ref()
        .map(|value| timestamp(path, "expires_at", value))
        .transpose()?;
    let allowlists = allowlists(path, spec.routes, spec.models)?;
    let limits = limits(path, spec.limits)?;
    Ok(Key {
        id: spec.id,
        digest,
        expires_at,
        disabled: spec.disabled,
        allowlists,
        limits,
    })
}

/// Key identifiers and hashes, which must be unique across the catalog.
#[derive(Default)]
struct SeenKeys {
    ids: HashSet<String>,
    hashes: HashSet<Digest>,
}

/// Validates a whole catalog document with paths that start with `prefix`.
/// Deployments and price entries name providers of `providers`.
pub(super) fn catalog(
    spec: CatalogSpec,
    prefix: &str,
    providers: &Registry,
) -> Result<Catalog, Invalid> {
    let mut names = HashSet::with_capacity(spec.models.len());
    let models = spec
        .models
        .into_iter()
        .enumerate()
        .map(|(index, spec)| {
            let path = format!("{prefix}models[{index}]");
            model_name(&path, &spec.name)?;
            if !names.insert(spec.name.clone()) {
                return Err(invalid(join(&path, "name"), "a unique model alias name"));
            }
            model(&path, spec, providers)
        })
        .collect::<Result<_, _>>()?;
    let organizations = organizations(spec.organizations, prefix)?;
    let pricing = pricing(spec.pricing, prefix, providers)?;
    Ok(Catalog {
        organizations,
        models,
        pricing,
    })
}

fn organizations(
    organizations: Vec<OrganizationSpec>,
    prefix: &str,
) -> Result<Vec<Organization>, Invalid> {
    if organizations.len() > MAX_TENANCY_ENTRIES {
        return Err(invalid(
            format!("{prefix}organizations"),
            "at most 1000 organizations",
        ));
    }
    let mut ids = HashSet::with_capacity(organizations.len());
    let mut seen_keys = SeenKeys::default();
    organizations
        .into_iter()
        .enumerate()
        .map(|(index, spec)| {
            let path = format!("{prefix}organizations[{index}]");
            tenant_id(&path, &spec.id)?;
            if !ids.insert(spec.id.clone()) {
                return Err(invalid(
                    join(&path, "id"),
                    "an organization id unique among organizations",
                ));
            }
            let allowlists = allowlists(&path, spec.routes, spec.models)?;
            let limits = limits(&path, spec.limits)?;
            if spec.teams.len() > MAX_TENANCY_ENTRIES {
                return Err(invalid(join(&path, "teams"), "at most 1000 teams"));
            }
            let mut team_ids = HashSet::with_capacity(spec.teams.len());
            let teams = spec
                .teams
                .into_iter()
                .enumerate()
                .map(|(index, team)| {
                    document_team(
                        &format!("{path}.teams[{index}]"),
                        team,
                        &mut team_ids,
                        &mut seen_keys,
                    )
                })
                .collect::<Result<_, _>>()?;
            Ok(Organization {
                id: spec.id,
                allowlists,
                limits,
                teams,
            })
        })
        .collect()
}

fn document_team(
    path: &str,
    spec: TeamSpec,
    ids: &mut HashSet<String>,
    seen_keys: &mut SeenKeys,
) -> Result<Team, Invalid> {
    tenant_id(path, &spec.id)?;
    if !ids.insert(spec.id.clone()) {
        return Err(invalid(
            join(path, "id"),
            "a team id unique within its organization",
        ));
    }
    let allowlists = allowlists(path, spec.routes, spec.models)?;
    let limits = limits(path, spec.limits)?;
    if spec.keys.len() > MAX_TENANCY_ENTRIES {
        return Err(invalid(join(path, "keys"), "at most 1000 keys"));
    }
    let keys = spec
        .keys
        .into_iter()
        .enumerate()
        .map(|(index, key)| document_key(&format!("{path}.keys[{index}]"), key, seen_keys))
        .collect::<Result<_, _>>()?;
    Ok(Team {
        id: spec.id,
        allowlists,
        limits,
        keys,
    })
}

fn document_key(path: &str, spec: KeySpec, seen_keys: &mut SeenKeys) -> Result<Key, Invalid> {
    key_id(path, &spec.id)?;
    if !seen_keys.ids.insert(spec.id.clone()) {
        return Err(invalid(
            join(path, "id"),
            "a key id unique across the configuration",
        ));
    }
    let digest = sha256(path, &spec.sha256)?;
    if !seen_keys.hashes.insert(digest) {
        return Err(invalid(
            join(path, "sha256"),
            "a sha256 unique across the configuration",
        ));
    }
    key_fields(path, spec, digest)
}

fn pricing(
    pricing: Vec<PricingSpec>,
    prefix: &str,
    providers: &Registry,
) -> Result<Vec<PricingEntry>, Invalid> {
    if pricing.len() > MAX_PRICING_ENTRIES {
        return Err(invalid(
            format!("{prefix}pricing"),
            "at most 10000 pricing entries",
        ));
    }
    let mut entries: Vec<PricingEntry> = Vec::with_capacity(pricing.len());
    let mut seen = HashSet::with_capacity(pricing.len());
    for (index, spec) in pricing.into_iter().enumerate() {
        let path = format!("{prefix}pricing[{index}]");
        let entry = pricing_entry(&path, spec, providers)?;
        if !seen.insert((entry.provider, entry.model.clone(), entry.effective_from)) {
            return Err(invalid(
                path,
                "a unique provider, model, and effective_from",
            ));
        }
        entries.push(entry);
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prices_parse_into_picodollars_per_token() {
        for (value, expected) in [
            ("0", 0),
            ("0.0", 0),
            ("0.000000", 0),
            ("000", 0),
            ("0.000001", 1),
            ("0.025", 25_000),
            ("0.25", 250_000),
            ("0.3125", 312_500),
            ("2", 2_000_000),
            ("2.00", 2_000_000),
            ("02.5", 2_500_000),
            ("15", 15_000_000),
            ("123.456789", 123_456_789),
            ("999999.999999", 999_999_999_999),
            ("1000000", 1_000_000_000_000),
            ("1000000.000000", 1_000_000_000_000),
            ("00000000000000000000001000000", 1_000_000_000_000),
        ] {
            assert_eq!(parse_price_picodollars(value), Some(expected), "{value}");
        }
        for value in [
            "",
            ".",
            ".5",
            "1.",
            "1..0",
            "1.0.0",
            "+1",
            "-1",
            "-0",
            "1e3",
            "1E3",
            "1.5e-3",
            " 1",
            "1 ",
            "1 .5",
            "1._5",
            "1_000",
            "1,5",
            "0x10",
            "0.0000001",
            "0.0000000",
            "1000000.000001",
            "1000001",
            "18446744073709551616",
            "99999999999999999999999999",
            "inf",
            "NaN",
            "١",
        ] {
            assert_eq!(parse_price_picodollars(value), None, "{value:?}");
        }
    }

    #[test]
    fn budgets_parse_into_picodollars() {
        for (value, expected) in [
            ("0.000001", 1_000_000),
            ("0.01", 10_000_000_000),
            ("1", 1_000_000_000_000),
            ("500.00", 500_000_000_000_000),
            ("123.456789", 123_456_789_000_000),
            ("999999999.999999", 999_999_999_999_999_000_000),
            ("1000000000", 1_000_000_000_000_000_000_000),
            ("1000000000.000000", 1_000_000_000_000_000_000_000),
            ("0001000000000", 1_000_000_000_000_000_000_000),
        ] {
            assert_eq!(parse_budget_picodollars(value), Some(expected), "{value}");
        }
        for value in [
            "0",
            "0.0",
            "0.000000",
            "000",
            "1000000000.000001",
            "1000000001",
            "18446744073709551616",
            "0.0000001",
            "",
            ".5",
            "1.",
            "-1",
            "+1",
            "1e3",
            " 1",
            "1_000",
            "NaN",
        ] {
            assert_eq!(parse_budget_picodollars(value), None, "{value:?}");
        }
        // Prices keep their own bounds.
        assert_eq!(parse_price_picodollars("0"), Some(0));
        assert_eq!(parse_price_picodollars("1000001"), None);
    }

    #[test]
    fn millionths_format_as_the_shortest_decimal_that_parses_back() {
        for (millionths, expected) in [
            (0, "0"),
            (1, "0.000001"),
            (250_000, "0.25"),
            (2_000_000, "2"),
            (123_456_789, "123.456789"),
            (1_000_000_000_000, "1000000"),
        ] {
            assert_eq!(format_millionths(millionths), expected);
            assert_eq!(
                parse_price_picodollars(expected).map(u128::from),
                Some(millionths)
            );
        }
    }

    #[test]
    fn paths_join_onto_an_empty_body_root() {
        assert_eq!(join("", "limits"), "limits");
        assert_eq!(
            join("organizations[0]", "limits"),
            "organizations[0].limits"
        );
        let error = limits(
            "",
            Some(LimitsSpec {
                budget_usd: Some("0".to_owned()),
                ..LimitsSpec::default()
            }),
        )
        .unwrap_err();
        assert_eq!(error.path, "limits.budget_usd");
    }
}
