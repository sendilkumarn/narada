use std::{
    collections::HashSet,
    env::{self, VarError},
    fmt, fs, io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use axum::http::Uri;
use serde::{
    Deserialize,
    de::{DeserializeOwned, value::StrDeserializer},
};
use thiserror::Error;

use crate::{
    limits::{Limits, Period},
    metering::pricing::Picodollars,
};

const MAX_SHUTDOWN_SECONDS: u64 = 86_400;

/// A secret string whose debug representation redacts its contents.
#[derive(Clone)]
pub(crate) struct Secret(String);

impl Secret {
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Secret(<redacted>)")
    }
}

#[derive(Debug, Default)]
pub(crate) struct Config {
    pub(crate) server: ServerConfig,
    pub(crate) logging: LoggingConfig,
    pub(crate) gateway: GatewayConfig,
    pub(crate) providers: ProvidersConfig,
    pub(crate) translation: TranslationConfig,
    pub(crate) routing: RoutingConfig,
    pub(crate) metering: MeteringConfig,
    pub(crate) limits: LimitsConfig,
    models: Vec<ModelConfig>,
    organizations: Vec<OrganizationConfig>,
    pricing: Vec<PricingConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileConfig {
    server: ServerConfig,
    logging: LoggingConfig,
    providers: ProvidersConfig,
    translation: TranslationConfig,
    routing: RoutingConfig,
    metering: MeteringConfig,
    limits: LimitsConfig,
    models: Vec<FileModelConfig>,
    organizations: Vec<FileOrganizationConfig>,
    pricing: Vec<FilePricingConfig>,
}

const DEFAULT_MAX_TOKENS_RANGE: std::ops::RangeInclusive<u32> = 1..=1_000_000;

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TranslationConfig {
    default_max_tokens: u32,
}

impl Default for TranslationConfig {
    fn default() -> Self {
        Self {
            default_max_tokens: 4096,
        }
    }
}

impl TranslationConfig {
    pub(crate) fn default_max_tokens(&self) -> u32 {
        self.default_max_tokens
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        apply_override(
            &mut self.default_max_tokens,
            &lookup,
            "NARADA_TRANSLATION_DEFAULT_MAX_TOKENS",
            "an integer from 1 to 1000000",
            str::parse,
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if !DEFAULT_MAX_TOKENS_RANGE.contains(&self.default_max_tokens) {
            return Err(ConfigError::InvalidSetting(
                "translation.default_max_tokens must be between 1 and 1000000",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RoutingConfig {
    max_attempts: u32,
    breaker_failure_threshold: u32,
    breaker_cooldown_seconds: u64,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            breaker_failure_threshold: 5,
            breaker_cooldown_seconds: 30,
        }
    }
}

impl RoutingConfig {
    pub(crate) fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    pub(crate) fn breaker_failure_threshold(&self) -> u32 {
        self.breaker_failure_threshold
    }

    pub(crate) fn breaker_cooldown(&self) -> Duration {
        Duration::from_secs(self.breaker_cooldown_seconds)
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        apply_override(
            &mut self.max_attempts,
            &lookup,
            "NARADA_ROUTING_MAX_ATTEMPTS",
            "an integer from 1 to 10",
            str::parse,
        )?;
        apply_override(
            &mut self.breaker_failure_threshold,
            &lookup,
            "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
            "an integer from 1 to 100",
            str::parse,
        )?;
        apply_override(
            &mut self.breaker_cooldown_seconds,
            &lookup,
            "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
            "an integer from 1 to 3600",
            str::parse,
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        for (valid, message) in [
            (
                (1..=10).contains(&self.max_attempts),
                "routing.max_attempts must be between 1 and 10",
            ),
            (
                (1..=100).contains(&self.breaker_failure_threshold),
                "routing.breaker_failure_threshold must be between 1 and 100",
            ),
            (
                (1..=3600).contains(&self.breaker_cooldown_seconds),
                "routing.breaker_cooldown_seconds must be between 1 and 3600",
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(message));
            }
        }
        Ok(())
    }
}

const USAGE_LOG_MAX_BYTES_RANGE: std::ops::RangeInclusive<u64> = 1_048_576..=10_737_418_240;
const USAGE_LOG_MAX_FILES_RANGE: std::ops::RangeInclusive<u32> = 1..=100;
const USAGE_QUEUE_CAPACITY_RANGE: std::ops::RangeInclusive<usize> = 1..=1_000_000;

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct MeteringConfig {
    usage_log_path: Option<PathBuf>,
    usage_log_max_bytes: u64,
    usage_log_max_files: u32,
    usage_queue_capacity: usize,
}

impl Default for MeteringConfig {
    fn default() -> Self {
        Self {
            usage_log_path: None,
            usage_log_max_bytes: 104_857_600,
            usage_log_max_files: 5,
            usage_queue_capacity: 10_000,
        }
    }
}

impl MeteringConfig {
    /// The usage file; `None` disables it.
    pub(crate) fn usage_log_path(&self) -> Option<&Path> {
        self.usage_log_path.as_deref()
    }

    pub(crate) fn usage_log_max_bytes(&self) -> u64 {
        self.usage_log_max_bytes
    }

    /// The number of rotated files kept besides the active file.
    pub(crate) fn usage_log_max_files(&self) -> u32 {
        self.usage_log_max_files
    }

    pub(crate) fn usage_queue_capacity(&self) -> usize {
        self.usage_queue_capacity
    }
}

impl MeteringConfig {
    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        // An empty value unsets a path from the file.
        apply_override(
            &mut self.usage_log_path,
            &lookup,
            "NARADA_METERING_USAGE_LOG_PATH",
            "a file path, or empty to disable the usage file",
            |value| Ok::<_, std::convert::Infallible>((!value.is_empty()).then(|| value.into())),
        )?;
        apply_override(
            &mut self.usage_log_max_bytes,
            &lookup,
            "NARADA_METERING_USAGE_LOG_MAX_BYTES",
            "an integer from 1048576 to 10737418240",
            str::parse,
        )?;
        apply_override(
            &mut self.usage_log_max_files,
            &lookup,
            "NARADA_METERING_USAGE_LOG_MAX_FILES",
            "an integer from 1 to 100",
            str::parse,
        )?;
        apply_override(
            &mut self.usage_queue_capacity,
            &lookup,
            "NARADA_METERING_USAGE_QUEUE_CAPACITY",
            "an integer from 1 to 1000000",
            str::parse,
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        for (valid, message) in [
            (
                self.usage_log_path
                    .as_ref()
                    .is_none_or(|path| !path.as_os_str().is_empty()),
                "metering.usage_log_path must be a nonempty file path",
            ),
            (
                USAGE_LOG_MAX_BYTES_RANGE.contains(&self.usage_log_max_bytes),
                "metering.usage_log_max_bytes must be between 1048576 and 10737418240",
            ),
            (
                USAGE_LOG_MAX_FILES_RANGE.contains(&self.usage_log_max_files),
                "metering.usage_log_max_files must be between 1 and 100",
            ),
            (
                USAGE_QUEUE_CAPACITY_RANGE.contains(&self.usage_queue_capacity),
                "metering.usage_queue_capacity must be between 1 and 1000000",
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(message));
            }
        }
        Ok(())
    }
}

const DEFAULT_OUTPUT_TOKENS_RANGE: std::ops::RangeInclusive<u32> = 1..=1_000_000;

/// Global limit settings (`[limits]`).
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct LimitsConfig {
    default_output_tokens: u32,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            default_output_tokens: 4096,
        }
    }
}

impl LimitsConfig {
    /// The output token estimate for a request without a positive limit.
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn default_output_tokens(&self) -> u32 {
        self.default_output_tokens
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        apply_override(
            &mut self.default_output_tokens,
            &lookup,
            "NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS",
            "an integer from 1 to 1000000",
            str::parse,
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if !DEFAULT_OUTPUT_TOKENS_RANGE.contains(&self.default_output_tokens) {
            return Err(ConfigError::InvalidSetting(
                "limits.default_output_tokens must be between 1 and 1000000",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct ModelConfig {
    name: String,
    deployments: Vec<DeploymentConfig>,
}

impl ModelConfig {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn deployments(&self) -> &[DeploymentConfig] {
        &self.deployments
    }
}

#[derive(Debug)]
pub(crate) struct DeploymentConfig {
    provider: DeploymentProvider,
    model: String,
    priority: u8,
    weight: u16,
}

impl DeploymentConfig {
    pub(crate) fn provider(&self) -> DeploymentProvider {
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
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum DeploymentProvider {
    OpenAi,
    Anthropic,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileModelConfig {
    name: String,
    #[serde(default)]
    deployments: Vec<FileDeploymentConfig>,
}

impl FileModelConfig {
    fn validate(
        self,
        index: usize,
        seen: &mut HashSet<String>,
    ) -> Result<ModelConfig, ConfigError> {
        if !(1..=128).contains(&self.name.len())
            || !self.name.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
            })
        {
            return Err(ConfigError::InvalidEntry {
                path: format!("models[{index}].name"),
                expected: "1 to 128 characters from A-Z, a-z, 0-9, '.', '_', ':', or '-'",
            });
        }
        if !seen.insert(self.name.clone()) {
            return Err(ConfigError::InvalidEntry {
                path: format!("models[{index}].name"),
                expected: "a unique model alias name",
            });
        }
        if !(1..=16).contains(&self.deployments.len()) {
            return Err(ConfigError::InvalidEntry {
                path: format!("models[{index}].deployments"),
                expected: "1 to 16 deployments",
            });
        }

        let deployments = self
            .deployments
            .into_iter()
            .enumerate()
            .map(|(deployment_index, deployment)| deployment.validate(index, deployment_index))
            .collect::<Result<_, _>>()?;
        Ok(ModelConfig {
            name: self.name,
            deployments,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileDeploymentConfig {
    provider: String,
    model: String,
    #[serde(default)]
    priority: i64,
    #[serde(default = "default_deployment_weight")]
    weight: i64,
}

fn default_deployment_weight() -> i64 {
    1
}

impl FileDeploymentConfig {
    fn validate(
        self,
        model_index: usize,
        deployment_index: usize,
    ) -> Result<DeploymentConfig, ConfigError> {
        let invalid = |field, expected| ConfigError::InvalidEntry {
            path: format!("models[{model_index}].deployments[{deployment_index}].{field}"),
            expected,
        };
        let provider =
            parse_enum(&self.provider).map_err(|_| invalid("provider", "openai or anthropic"))?;
        if !(1..=256).contains(&self.model.len())
            || !self.model.as_bytes().iter().all(u8::is_ascii_graphic)
        {
            return Err(invalid("model", "1 to 256 visible ASCII characters"));
        }
        let priority = u8::try_from(self.priority)
            .ok()
            .filter(|value| *value <= 100)
            .ok_or_else(|| invalid("priority", "an integer from 0 to 100"))?;
        let weight = u16::try_from(self.weight)
            .ok()
            .filter(|value| (1..=1000).contains(value))
            .ok_or_else(|| invalid("weight", "an integer from 1 to 1000"))?;

        Ok(DeploymentConfig {
            provider,
            model: self.model,
            priority,
            weight,
        })
    }
}

const MAX_TENANCY_ENTRIES: usize = 1000;
const TENANT_ID_EXPECTED: &str = "1 to 64 characters from a-z, 0-9, '-', or '_'";
const KEY_ID_EXPECTED: &str = "1 to 128 characters from a-z, 0-9, '-', '_', or '.'";
const MODEL_PATTERN_EXPECTED: &str =
    "1 to 256 visible ASCII characters with '*' only as the last character";
const OFFSET_DATE_TIME_EXPECTED: &str =
    "an offset date-time with date, time, and offset, at or after 1970-01-01T00:00:00Z";

/// An inference route that a tenancy allowlist may name.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RouteName {
    ChatCompletions,
    Messages,
}

/// Optional route and model allowlists; `None` means the level does not restrict.
#[derive(Debug)]
struct Allowlists {
    routes: Option<Vec<RouteName>>,
    models: Option<Vec<String>>,
}

impl Allowlists {
    fn validate(
        path: &str,
        routes: Option<Vec<String>>,
        models: Option<Vec<String>>,
    ) -> Result<Self, ConfigError> {
        Ok(Self {
            routes: routes
                .map(|routes| validate_routes(&format!("{path}.routes"), routes))
                .transpose()?,
            models: models
                .map(|models| validate_model_patterns(&format!("{path}.models"), models))
                .transpose()?,
        })
    }
}

fn validate_routes(path: &str, routes: Vec<String>) -> Result<Vec<RouteName>, ConfigError> {
    if !(1..=2).contains(&routes.len()) {
        return Err(invalid_entry(path.to_owned(), "1 to 2 routes"));
    }
    let mut parsed = Vec::with_capacity(routes.len());
    for (index, route) in routes.iter().enumerate() {
        let route: RouteName = parse_enum(route).map_err(|_| {
            invalid_entry(format!("{path}[{index}]"), "chat_completions or messages")
        })?;
        if parsed.contains(&route) {
            return Err(invalid_entry(format!("{path}[{index}]"), "a unique route"));
        }
        parsed.push(route);
    }
    Ok(parsed)
}

fn validate_model_patterns(path: &str, models: Vec<String>) -> Result<Vec<String>, ConfigError> {
    if !(1..=64).contains(&models.len()) {
        return Err(invalid_entry(path.to_owned(), "1 to 64 model patterns"));
    }
    let mut seen = HashSet::with_capacity(models.len());
    for (index, pattern) in models.iter().enumerate() {
        if !valid_model_pattern(pattern) {
            return Err(invalid_entry(
                format!("{path}[{index}]"),
                MODEL_PATTERN_EXPECTED,
            ));
        }
        if !seen.insert(pattern.as_str()) {
            return Err(invalid_entry(
                format!("{path}[{index}]"),
                "a unique model pattern",
            ));
        }
    }
    Ok(models)
}

fn valid_model_pattern(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    (1..=256).contains(&bytes.len())
        && bytes.iter().all(u8::is_ascii_graphic)
        && bytes
            .split_last()
            .is_some_and(|(_, prefix)| !prefix.contains(&b'*'))
}

fn valid_tenancy_id(value: &str, max_len: usize, allow_dot: bool) -> bool {
    (1..=max_len).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'-' | b'_')
                || (allow_dot && byte == b'.')
        })
}

fn invalid_entry(path: String, expected: &'static str) -> ConfigError {
    ConfigError::InvalidEntry { path, expected }
}

const BUDGET_EXPECTED: &str =
    "a decimal string greater than 0 and at most 1000000000 with at most 6 fractional digits";
const PERIOD_EXPECTED: &str = "daily, monthly, or total";
/// The largest budget, 1000000000 USD, in millionths of a dollar.
const MAX_BUDGET_MICRODOLLARS: u64 = 1_000_000_000_000_000;
const PICODOLLARS_PER_MICRODOLLAR: Picodollars = 1_000_000;

/// A `limits` table of an organization, team, or key. Every field is optional.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileLimitsConfig {
    requests_per_minute: Option<i64>,
    tokens_per_minute: Option<i64>,
    max_concurrent_requests: Option<i64>,
    budget_usd: Option<String>,
    budget_period: Option<String>,
    token_quota: Option<i64>,
    token_quota_period: Option<String>,
}

impl FileLimitsConfig {
    /// Validates the table of the level at `path`.
    fn validate(self, path: &str) -> Result<Limits, ConfigError> {
        let invalid = |field, expected| invalid_entry(format!("{path}.limits.{field}"), expected);
        let period = |field, value: Option<String>, amount_set: bool, alone_expected| match value {
            None => Ok(Period::Monthly),
            Some(_) if !amount_set => Err(invalid(field, alone_expected)),
            Some(value) => parse_period(&value).ok_or_else(|| invalid(field, PERIOD_EXPECTED)),
        };

        let requests_per_minute = bounded_integer(self.requests_per_minute, 1_000_000)
            .map_err(|()| invalid("requests_per_minute", "an integer from 1 to 1000000"))?;
        let tokens_per_minute = bounded_integer(self.tokens_per_minute, 1_000_000_000)
            .map_err(|()| invalid("tokens_per_minute", "an integer from 1 to 1000000000"))?;
        let max_concurrent_requests = bounded_integer(self.max_concurrent_requests, 100_000)
            .map_err(|()| invalid("max_concurrent_requests", "an integer from 1 to 100000"))?;
        let budget = self
            .budget_usd
            .map(|value| {
                parse_budget_picodollars(&value)
                    .ok_or_else(|| invalid("budget_usd", BUDGET_EXPECTED))
            })
            .transpose()?;
        let budget_period = period(
            "budget_period",
            self.budget_period,
            budget.is_some(),
            "budget_period only alongside budget_usd",
        )?;
        let token_quota = bounded_integer(self.token_quota, 1_000_000_000_000)
            .map_err(|()| invalid("token_quota", "an integer from 1 to 1000000000000"))?;
        let token_quota_period = period(
            "token_quota_period",
            self.token_quota_period,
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
}

/// Checks that an optional TOML integer is from 1 to `max`, which fits in `T`.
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

fn validate_limits(path: &str, limits: Option<FileLimitsConfig>) -> Result<Limits, ConfigError> {
    limits.map_or(Ok(Limits::default()), |limits| limits.validate(path))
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
fn parse_budget_picodollars(value: &str) -> Option<Picodollars> {
    parse_decimal_millionths(value, MAX_BUDGET_MICRODOLLARS)
        .filter(|&microdollars| microdollars > 0)
        .map(|microdollars| Picodollars::from(microdollars) * PICODOLLARS_PER_MICRODOLLAR)
}

/// Key identifiers and hashes, which must be unique across the configuration.
#[derive(Default)]
struct SeenKeys {
    ids: HashSet<String>,
    hashes: HashSet<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileOrganizationConfig {
    id: String,
    routes: Option<Vec<String>>,
    models: Option<Vec<String>>,
    limits: Option<FileLimitsConfig>,
    #[serde(default)]
    teams: Vec<FileTeamConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileTeamConfig {
    id: String,
    routes: Option<Vec<String>>,
    models: Option<Vec<String>>,
    limits: Option<FileLimitsConfig>,
    #[serde(default)]
    keys: Vec<FileKeyConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileKeyConfig {
    id: String,
    sha256: String,
    expires_at: Option<toml::value::Datetime>,
    #[serde(default)]
    disabled: bool,
    routes: Option<Vec<String>>,
    models: Option<Vec<String>>,
    limits: Option<FileLimitsConfig>,
}

fn validate_organizations(
    organizations: Vec<FileOrganizationConfig>,
) -> Result<Vec<OrganizationConfig>, ConfigError> {
    if organizations.len() > MAX_TENANCY_ENTRIES {
        return Err(invalid_entry(
            "organizations".to_owned(),
            "at most 1000 organizations",
        ));
    }
    let mut ids = HashSet::with_capacity(organizations.len());
    let mut seen_keys = SeenKeys::default();
    organizations
        .into_iter()
        .enumerate()
        .map(|(index, organization)| {
            organization.validate(&format!("organizations[{index}]"), &mut ids, &mut seen_keys)
        })
        .collect()
}

impl FileOrganizationConfig {
    fn validate(
        self,
        path: &str,
        ids: &mut HashSet<String>,
        seen_keys: &mut SeenKeys,
    ) -> Result<OrganizationConfig, ConfigError> {
        if !valid_tenancy_id(&self.id, 64, false) {
            return Err(invalid_entry(format!("{path}.id"), TENANT_ID_EXPECTED));
        }
        if !ids.insert(self.id.clone()) {
            return Err(invalid_entry(
                format!("{path}.id"),
                "an organization id unique among organizations",
            ));
        }
        let allowlists = Allowlists::validate(path, self.routes, self.models)?;
        let limits = validate_limits(path, self.limits)?;
        if self.teams.len() > MAX_TENANCY_ENTRIES {
            return Err(invalid_entry(format!("{path}.teams"), "at most 1000 teams"));
        }
        let mut team_ids = HashSet::with_capacity(self.teams.len());
        let teams = self
            .teams
            .into_iter()
            .enumerate()
            .map(|(index, team)| {
                team.validate(&format!("{path}.teams[{index}]"), &mut team_ids, seen_keys)
            })
            .collect::<Result<_, _>>()?;
        Ok(OrganizationConfig {
            id: self.id,
            allowlists,
            limits,
            teams,
        })
    }
}

impl FileTeamConfig {
    fn validate(
        self,
        path: &str,
        ids: &mut HashSet<String>,
        seen_keys: &mut SeenKeys,
    ) -> Result<TeamConfig, ConfigError> {
        if !valid_tenancy_id(&self.id, 64, false) {
            return Err(invalid_entry(format!("{path}.id"), TENANT_ID_EXPECTED));
        }
        if !ids.insert(self.id.clone()) {
            return Err(invalid_entry(
                format!("{path}.id"),
                "a team id unique within its organization",
            ));
        }
        let allowlists = Allowlists::validate(path, self.routes, self.models)?;
        let limits = validate_limits(path, self.limits)?;
        if self.keys.len() > MAX_TENANCY_ENTRIES {
            return Err(invalid_entry(format!("{path}.keys"), "at most 1000 keys"));
        }
        let keys = self
            .keys
            .into_iter()
            .enumerate()
            .map(|(index, key)| key.validate(&format!("{path}.keys[{index}]"), seen_keys))
            .collect::<Result<_, _>>()?;
        Ok(TeamConfig {
            id: self.id,
            allowlists,
            limits,
            keys,
        })
    }
}

impl FileKeyConfig {
    fn validate(self, path: &str, seen_keys: &mut SeenKeys) -> Result<KeyConfig, ConfigError> {
        if !valid_tenancy_id(&self.id, 128, true) {
            return Err(invalid_entry(format!("{path}.id"), KEY_ID_EXPECTED));
        }
        if !seen_keys.ids.insert(self.id.clone()) {
            return Err(invalid_entry(
                format!("{path}.id"),
                "a key id unique across the configuration",
            ));
        }
        if self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid_entry(
                format!("{path}.sha256"),
                "64 lowercase hexadecimal characters",
            ));
        }
        if !seen_keys.hashes.insert(self.sha256.clone()) {
            return Err(invalid_entry(
                format!("{path}.sha256"),
                "a sha256 unique across the configuration",
            ));
        }
        let expires_at = self
            .expires_at
            .map(|datetime| {
                offset_datetime_to_system_time(datetime).ok_or_else(|| {
                    invalid_entry(format!("{path}.expires_at"), OFFSET_DATE_TIME_EXPECTED)
                })
            })
            .transpose()?;
        let allowlists = Allowlists::validate(path, self.routes, self.models)?;
        let limits = validate_limits(path, self.limits)?;
        Ok(KeyConfig {
            id: self.id,
            sha256: self.sha256,
            expires_at,
            disabled: self.disabled,
            allowlists,
            limits,
        })
    }
}

/// Converts a TOML offset date-time to a system time. Returns `None` for a
/// local date, time, or date-time, and for instants before the Unix epoch.
fn offset_datetime_to_system_time(datetime: toml::value::Datetime) -> Option<SystemTime> {
    let (Some(date), Some(time), Some(offset)) = (datetime.date, datetime.time, datetime.offset)
    else {
        return None;
    };
    let offset_minutes = match offset {
        toml::value::Offset::Z => 0,
        toml::value::Offset::Custom { minutes } => i64::from(minutes),
    };
    let days = days_from_civil(
        i64::from(date.year),
        i64::from(date.month),
        i64::from(date.day),
    );
    let seconds = days * 86_400
        + i64::from(time.hour) * 3_600
        + i64::from(time.minute) * 60
        + i64::from(time.second.unwrap_or(0))
        - offset_minutes * 60;
    let seconds = u64::try_from(seconds).ok()?;
    let nanoseconds = time.nanosecond.unwrap_or(0);
    if nanoseconds >= 1_000_000_000 {
        return None;
    }
    SystemTime::UNIX_EPOCH.checked_add(Duration::new(seconds, nanoseconds))
}

/// Days from 1970-01-01 to the proleptic Gregorian `year`-`month`-`day`.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    // Count years from March so that the leap day ends the year.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

const MAX_PRICING_ENTRIES: usize = 10_000;
const PRICE_EXPECTED: &str = "a decimal string from 0 to 1000000 with at most 6 fractional digits";
/// The largest price, 1000000 USD per million tokens, in picodollars per token.
const MAX_PRICE_PICODOLLARS: u64 = 1_000_000_000_000;

/// One versioned price entry. Prices are integer picodollars per token
/// (USD per million tokens × 10⁶).
#[derive(Debug)]
pub(crate) struct PricingConfig {
    provider: DeploymentProvider,
    model: String,
    effective_from: SystemTime,
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
}

impl PricingConfig {
    pub(crate) fn provider(&self) -> DeploymentProvider {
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
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilePricingConfig {
    provider: String,
    model: String,
    effective_from: toml::value::Datetime,
    input_per_million: String,
    output_per_million: String,
    cache_read_per_million: Option<String>,
    cache_write_per_million: Option<String>,
}

fn validate_pricing(pricing: Vec<FilePricingConfig>) -> Result<Vec<PricingConfig>, ConfigError> {
    if pricing.len() > MAX_PRICING_ENTRIES {
        return Err(invalid_entry(
            "pricing".to_owned(),
            "at most 10000 pricing entries",
        ));
    }
    let mut seen = HashSet::with_capacity(pricing.len());
    pricing
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let path = format!("pricing[{index}]");
            let entry = entry.validate(&path)?;
            if !seen.insert((entry.provider, entry.model.clone(), entry.effective_from)) {
                return Err(invalid_entry(
                    path,
                    "a unique provider, model, and effective_from",
                ));
            }
            Ok(entry)
        })
        .collect()
}

impl FilePricingConfig {
    fn validate(self, path: &str) -> Result<PricingConfig, ConfigError> {
        let invalid = |field, expected| invalid_entry(format!("{path}.{field}"), expected);
        let provider =
            parse_enum(&self.provider).map_err(|_| invalid("provider", "openai or anthropic"))?;
        if !valid_model_pattern(&self.model) {
            return Err(invalid("model", MODEL_PATTERN_EXPECTED));
        }
        let effective_from = offset_datetime_to_system_time(self.effective_from)
            .ok_or_else(|| invalid("effective_from", OFFSET_DATE_TIME_EXPECTED))?;
        let price = |field, value: &str| {
            parse_price_picodollars(value).ok_or_else(|| invalid(field, PRICE_EXPECTED))
        };
        let input = price("input_per_million", &self.input_per_million)?;
        let output = price("output_per_million", &self.output_per_million)?;
        let cache_read = self
            .cache_read_per_million
            .map(|value| price("cache_read_per_million", &value))
            .transpose()?
            .unwrap_or(input);
        let cache_write = self
            .cache_write_per_million
            .map(|value| price("cache_write_per_million", &value))
            .transpose()?
            .unwrap_or(input);
        Ok(PricingConfig {
            provider,
            model: self.model,
            effective_from,
            input,
            output,
            cache_read,
            cache_write,
        })
    }
}

/// Parses USD per million tokens, `D+(.D{1,6})?` up to 1000000, into
/// picodollars per token.
fn parse_price_picodollars(value: &str) -> Option<u64> {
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

#[derive(Debug)]
pub(crate) struct OrganizationConfig {
    id: String,
    allowlists: Allowlists,
    limits: Limits,
    teams: Vec<TeamConfig>,
}

impl OrganizationConfig {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn routes(&self) -> Option<&[RouteName]> {
        self.allowlists.routes.as_deref()
    }

    pub(crate) fn models(&self) -> Option<&[String]> {
        self.allowlists.models.as_deref()
    }

    pub(crate) fn teams(&self) -> &[TeamConfig] {
        &self.teams
    }

    /// The level's limits; empty when the table is absent.
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }
}

#[derive(Debug)]
pub(crate) struct TeamConfig {
    id: String,
    allowlists: Allowlists,
    limits: Limits,
    keys: Vec<KeyConfig>,
}

impl TeamConfig {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn routes(&self) -> Option<&[RouteName]> {
        self.allowlists.routes.as_deref()
    }

    pub(crate) fn models(&self) -> Option<&[String]> {
        self.allowlists.models.as_deref()
    }

    pub(crate) fn keys(&self) -> &[KeyConfig] {
        &self.keys
    }

    /// The level's limits; empty when the table is absent.
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }
}

pub(crate) struct KeyConfig {
    id: String,
    sha256: String,
    expires_at: Option<SystemTime>,
    disabled: bool,
    allowlists: Allowlists,
    limits: Limits,
}

impl KeyConfig {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// The lowercase hex SHA-256 of the key; the key itself is never stored.
    pub(crate) fn sha256(&self) -> &str {
        &self.sha256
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
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }
}

impl fmt::Debug for KeyConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The hash is derived from key material, so debug output omits it.
        formatter
            .debug_struct("KeyConfig")
            .field("id", &self.id)
            .field("sha256", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("disabled", &self.disabled)
            .field("allowlists", &self.allowlists)
            .field("limits", &self.limits)
            .finish()
    }
}

#[derive(Debug, Default)]
pub(crate) struct GatewayConfig {
    pub(crate) api_keys: Vec<Secret>,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ProvidersConfig {
    pub(crate) openai: ProviderConfig,
    #[serde(deserialize_with = "ProviderConfig::deserialize_anthropic")]
    pub(crate) anthropic: ProviderConfig,
}

impl Default for ProvidersConfig {
    fn default() -> Self {
        Self {
            openai: ProviderConfig::default(),
            anthropic: ProviderConfig {
                provider: Provider::Anthropic,
                ..ProviderConfig::default()
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
enum Provider {
    #[default]
    OpenAi,
    Anthropic,
}

impl Provider {
    fn default_base_url(self) -> &'static str {
        match self {
            Self::OpenAi => "https://api.openai.com/v1",
            Self::Anthropic => "https://api.anthropic.com",
        }
    }

    fn settings(self) -> ProviderSettings {
        match self {
            Self::OpenAi => OPENAI_SETTINGS,
            Self::Anthropic => ANTHROPIC_SETTINGS,
        }
    }
}

const BASE_URL_EXPECTED: &str =
    "an absolute HTTP(S) URL with a host and without user info, query, or fragment";
const CONNECT_TIMEOUT_RANGE: std::ops::RangeInclusive<u64> = 1..=300;
const RESPONSE_HEADER_TIMEOUT_RANGE: std::ops::RangeInclusive<u64> = 1..=3600;
const POOL_IDLE_TIMEOUT_RANGE: std::ops::RangeInclusive<u64> = 1..=3600;
const POOL_MAX_IDLE_RANGE: std::ops::RangeInclusive<usize> = 0..=1024;

#[derive(Clone, Copy)]
struct SettingNames {
    env: &'static str,
    invalid_setting: &'static str,
}

struct ProviderSettings {
    base_url: SettingNames,
    api_key: &'static str,
    connect_timeout: SettingNames,
    response_header_timeout: SettingNames,
    pool_idle_timeout: SettingNames,
    pool_max_idle: SettingNames,
    missing_both: &'static str,
}

macro_rules! provider_settings {
    ($env_prefix:literal, $table:literal) => {
        ProviderSettings {
            base_url: SettingNames {
                env: concat!($env_prefix, "_BASE_URL"),
                invalid_setting: concat!(
                    $table,
                    ".base_url must be an absolute HTTP(S) URL with a host and without user info, query, or fragment"
                ),
            },
            api_key: concat!($env_prefix, "_API_KEY"),
            connect_timeout: SettingNames {
                env: concat!($env_prefix, "_CONNECT_TIMEOUT_SECONDS"),
                invalid_setting: concat!($table, ".connect_timeout_seconds must be between 1 and 300"),
            },
            response_header_timeout: SettingNames {
                env: concat!($env_prefix, "_RESPONSE_HEADER_TIMEOUT_SECONDS"),
                invalid_setting: concat!($table, ".response_header_timeout_seconds must be between 1 and 3600"),
            },
            pool_idle_timeout: SettingNames {
                env: concat!($env_prefix, "_POOL_IDLE_TIMEOUT_SECONDS"),
                invalid_setting: concat!($table, ".pool_idle_timeout_seconds must be between 1 and 3600"),
            },
            pool_max_idle: SettingNames {
                env: concat!($env_prefix, "_POOL_MAX_IDLE_PER_HOST"),
                invalid_setting: concat!($table, ".pool_max_idle_per_host must be between 0 and 1024"),
            },
            missing_both: concat!("NARADA_GATEWAY_API_KEYS, ", $env_prefix, "_API_KEY"),
        }
    };
}

const OPENAI_SETTINGS: ProviderSettings = provider_settings!("NARADA_OPENAI", "providers.openai");
const ANTHROPIC_SETTINGS: ProviderSettings =
    provider_settings!("NARADA_ANTHROPIC", "providers.anthropic");

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ProviderConfig {
    #[serde(skip)]
    provider: Provider,
    base_url: Option<String>,
    #[serde(skip)]
    api_key: Option<Secret>,
    connect_timeout_seconds: u64,
    response_header_timeout_seconds: u64,
    pool_idle_timeout_seconds: u64,
    pool_max_idle_per_host: usize,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            provider: Provider::OpenAi,
            base_url: None,
            api_key: None,
            connect_timeout_seconds: 10,
            response_header_timeout_seconds: 600,
            pool_idle_timeout_seconds: 90,
            pool_max_idle_per_host: 32,
        }
    }
}

impl ProviderConfig {
    fn deserialize_anthropic<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        Ok(Self {
            provider: Provider::Anthropic,
            ..Self::deserialize(deserializer)?
        })
    }

    pub(crate) fn base_url(&self) -> &str {
        self.base_url
            .as_deref()
            .unwrap_or_else(|| self.provider.default_base_url())
    }

    pub(crate) fn api_key(&self) -> Option<&Secret> {
        self.api_key.as_ref()
    }

    pub(crate) fn connect_timeout(&self) -> Duration {
        Duration::from_secs(self.connect_timeout_seconds)
    }

    pub(crate) fn response_header_timeout(&self) -> Duration {
        Duration::from_secs(self.response_header_timeout_seconds)
    }

    pub(crate) fn pool_idle_timeout(&self) -> Duration {
        Duration::from_secs(self.pool_idle_timeout_seconds)
    }

    pub(crate) fn pool_max_idle_per_host(&self) -> usize {
        self.pool_max_idle_per_host
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        let settings = self.provider.settings();
        apply_override(
            &mut self.base_url,
            &lookup,
            settings.base_url.env,
            BASE_URL_EXPECTED,
            |value| Ok::<_, std::convert::Infallible>(Some(value.to_owned())),
        )?;
        apply_override(
            &mut self.api_key,
            &lookup,
            settings.api_key,
            "1 to 1024 visible ASCII characters",
            |value| parse_secret(value, 1, 1024).map(Some),
        )?;
        apply_override(
            &mut self.connect_timeout_seconds,
            &lookup,
            settings.connect_timeout.env,
            "an integer from 1 to 300",
            str::parse,
        )?;
        apply_override(
            &mut self.response_header_timeout_seconds,
            &lookup,
            settings.response_header_timeout.env,
            "an integer from 1 to 3600",
            str::parse,
        )?;
        apply_override(
            &mut self.pool_idle_timeout_seconds,
            &lookup,
            settings.pool_idle_timeout.env,
            "an integer from 1 to 3600",
            str::parse,
        )?;
        apply_override(
            &mut self.pool_max_idle_per_host,
            &lookup,
            settings.pool_max_idle.env,
            "an integer from 0 to 1024",
            str::parse,
        )
    }

    fn validate(&mut self) -> Result<(), ConfigError> {
        let settings = self.provider.settings();
        if let Some(base_url) = &mut self.base_url {
            if !valid_provider_base_url(base_url) {
                return Err(ConfigError::InvalidSetting(
                    settings.base_url.invalid_setting,
                ));
            }
            if base_url.ends_with('/') {
                base_url.pop();
            }
        }

        for (valid, names) in [
            (
                CONNECT_TIMEOUT_RANGE.contains(&self.connect_timeout_seconds),
                settings.connect_timeout,
            ),
            (
                RESPONSE_HEADER_TIMEOUT_RANGE.contains(&self.response_header_timeout_seconds),
                settings.response_header_timeout,
            ),
            (
                POOL_IDLE_TIMEOUT_RANGE.contains(&self.pool_idle_timeout_seconds),
                settings.pool_idle_timeout,
            ),
            (
                POOL_MAX_IDLE_RANGE.contains(&self.pool_max_idle_per_host),
                settings.pool_max_idle,
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(names.invalid_setting));
            }
        }
        Ok(())
    }

    /// Gateway access is satisfied by static keys or by any configured
    /// virtual key, enabled or not.
    fn enablement(&self, gateway: &GatewayConfig, has_virtual_keys: bool) -> ProviderEnablement {
        let no_gateway_keys = gateway.api_keys.is_empty() && !has_virtual_keys;
        let missing_settings = match (no_gateway_keys, self.api_key().is_none()) {
            (false, false) => return ProviderEnablement::Enabled,
            (true, false) => "NARADA_GATEWAY_API_KEYS",
            (false, true) => self.provider.settings().api_key,
            (true, true) => self.provider.settings().missing_both,
        };
        ProviderEnablement::Disabled { missing_settings }
    }
}

fn valid_provider_base_url(value: &str) -> bool {
    value.parse::<Uri>().is_ok_and(|uri| {
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.authority().is_some_and(|authority| {
                !authority.as_str().contains('@') && !matches!(authority.host(), "" | "[]")
            })
            && uri.query().is_none()
            && !value.contains('#')
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProviderEnablement {
    Enabled,
    /// Comma-and-space separated environment variable names, gateway keys first.
    Disabled {
        missing_settings: &'static str,
    },
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ServerConfig {
    host: IpAddr,
    port: u16,
    shutdown_timeout_seconds: u64,
    pub(crate) max_request_body_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 4000,
            shutdown_timeout_seconds: 30,
            max_request_body_bytes: 1_048_576,
        }
    }
}

impl ServerConfig {
    pub(crate) fn address(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }

    pub(crate) fn shutdown_timeout(&self) -> Duration {
        Duration::from_secs(self.shutdown_timeout_seconds)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.port == 0 {
            return Err(ConfigError::InvalidSetting("server.port must be nonzero"));
        }
        if !(1..=MAX_SHUTDOWN_SECONDS).contains(&self.shutdown_timeout_seconds) {
            return Err(ConfigError::InvalidSetting(
                "server.shutdown_timeout_seconds must be between 1 and 86400",
            ));
        }
        if self.max_request_body_bytes == 0 {
            return Err(ConfigError::InvalidSetting(
                "server.max_request_body_bytes must be nonzero",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct LoggingConfig {
    pub(crate) level: LogLevel,
    pub(crate) format: LogFormat,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum LogFormat {
    #[default]
    Json,
    Text,
}

#[derive(Debug, Error)]
pub(crate) enum ConfigError {
    #[error("cannot read config file {path:?}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid TOML configuration in {path:?} near line {line}, column {column}")]
    Toml {
        path: PathBuf,
        line: usize,
        column: usize,
    },
    #[error("invalid value for {name}; expected {expected}")]
    InvalidEnv {
        name: &'static str,
        expected: &'static str,
    },
    #[error("{0} is not valid Unicode")]
    NonUnicodeEnv(&'static str),
    #[error("invalid configuration: {0}")]
    InvalidSetting(&'static str),
    /// A TOML entry, named by its full path, is invalid. Never holds a value.
    #[error("invalid {path}; expected {expected}")]
    InvalidEntry {
        path: String,
        expected: &'static str,
    },
}

impl Config {
    pub(crate) fn models(&self) -> &[ModelConfig] {
        &self.models
    }

    pub(crate) fn organizations(&self) -> &[OrganizationConfig] {
        &self.organizations
    }

    /// Price entries in file order.
    pub(crate) fn pricing(&self) -> &[PricingConfig] {
        &self.pricing
    }

    fn has_virtual_keys(&self) -> bool {
        self.organizations
            .iter()
            .flat_map(|organization| &organization.teams)
            .any(|team| !team.keys.is_empty())
    }

    pub(crate) fn openai_enablement(&self) -> ProviderEnablement {
        self.providers
            .openai
            .enablement(&self.gateway, self.has_virtual_keys())
    }

    pub(crate) fn anthropic_enablement(&self) -> ProviderEnablement {
        self.providers
            .anthropic
            .enablement(&self.gateway, self.has_virtual_keys())
    }

    pub(crate) fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        Self::load_with_env(path, |name| env::var(name))
    }

    fn load_with_env(
        path: Option<&Path>,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<Self, ConfigError> {
        let mut config = match path {
            Some(path) => {
                let input = fs::read_to_string(path).map_err(|source| ConfigError::Read {
                    path: path.to_owned(),
                    source,
                })?;
                Self::parse_file(path, &input)?
            }
            None => Self::default(),
        };

        apply_override(
            &mut config.server.host,
            &lookup,
            "NARADA_SERVER_HOST",
            "an IPv4 or IPv6 address",
            str::parse,
        )?;
        apply_override(
            &mut config.server.port,
            &lookup,
            "NARADA_SERVER_PORT",
            "an integer from 1 to 65535",
            str::parse,
        )?;
        apply_override(
            &mut config.server.shutdown_timeout_seconds,
            &lookup,
            "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
            "an integer from 1 to 86400",
            str::parse,
        )?;
        apply_override(
            &mut config.server.max_request_body_bytes,
            &lookup,
            "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
            "a positive byte count",
            str::parse,
        )?;
        apply_override(
            &mut config.logging.level,
            &lookup,
            "NARADA_LOGGING_LEVEL",
            "error, warn, info, debug, or trace",
            parse_enum,
        )?;
        apply_override(
            &mut config.logging.format,
            &lookup,
            "NARADA_LOGGING_FORMAT",
            "json or text",
            parse_enum,
        )?;
        apply_override(
            &mut config.gateway.api_keys,
            &lookup,
            "NARADA_GATEWAY_API_KEYS",
            "comma-separated, unique keys of 16 to 256 visible ASCII characters each",
            parse_gateway_keys,
        )?;
        config.providers.openai.apply_env_overrides(&lookup)?;
        config.providers.anthropic.apply_env_overrides(&lookup)?;
        config.translation.apply_env_overrides(&lookup)?;
        config.routing.apply_env_overrides(&lookup)?;
        config.metering.apply_env_overrides(&lookup)?;
        config.limits.apply_env_overrides(&lookup)?;

        config.server.validate()?;
        config.providers.openai.validate()?;
        config.providers.anthropic.validate()?;
        config.translation.validate()?;
        config.routing.validate()?;
        config.metering.validate()?;
        config.limits.validate()?;
        Ok(config)
    }

    fn parse_file(path: &Path, input: &str) -> Result<Self, ConfigError> {
        let file: FileConfig = toml::from_str(input).map_err(|error| {
            // TOML diagnostics can include source lines and invalid values.
            let prefix = error
                .span()
                .and_then(|span| input.get(..span.start))
                .unwrap_or_default();
            let line = 1 + prefix.bytes().filter(|&byte| byte == b'\n').count();
            let column = 1 + prefix
                .rsplit('\n')
                .next()
                .unwrap_or_default()
                .chars()
                .count();
            ConfigError::Toml {
                path: path.to_owned(),
                line,
                column,
            }
        })?;

        let mut seen = HashSet::new();
        let models = file
            .models
            .into_iter()
            .enumerate()
            .map(|(index, model)| model.validate(index, &mut seen))
            .collect::<Result<_, _>>()?;
        let organizations = validate_organizations(file.organizations)?;
        let pricing = validate_pricing(file.pricing)?;
        Ok(Self {
            server: file.server,
            logging: file.logging,
            providers: file.providers,
            translation: file.translation,
            routing: file.routing,
            metering: file.metering,
            limits: file.limits,
            models,
            organizations,
            pricing,
            ..Self::default()
        })
    }
}

fn parse_secret(value: &str, min: usize, max: usize) -> Result<Secret, ()> {
    if (min..=max).contains(&value.len()) && value.as_bytes().iter().all(u8::is_ascii_graphic) {
        Ok(Secret(value.to_owned()))
    } else {
        Err(())
    }
}

fn parse_gateway_keys(value: &str) -> Result<Vec<Secret>, ()> {
    let mut seen = HashSet::new();
    value
        .split(',')
        .map(str::trim)
        .map(|key| {
            if !seen.insert(key) {
                return Err(());
            }
            parse_secret(key, 16, 256)
        })
        .collect()
}

fn apply_override<T, E>(
    field: &mut T,
    lookup: impl Fn(&str) -> Result<String, VarError>,
    name: &'static str,
    expected: &'static str,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> Result<(), ConfigError> {
    match lookup(name) {
        Ok(value) => {
            *field = parse(&value).map_err(|_| ConfigError::InvalidEnv { name, expected })?;
            Ok(())
        }
        Err(VarError::NotPresent) => Ok(()),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NonUnicodeEnv(name)),
    }
}

fn parse_enum<T: DeserializeOwned>(value: &str) -> Result<T, serde::de::value::Error> {
    T::deserialize(StrDeserializer::new(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Result<String, VarError> {
        Err(VarError::NotPresent)
    }

    fn example_path() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/narada.example.toml")
    }

    #[test]
    fn defaults_bind_locally_and_bound_resources() {
        let config = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(
            config.server.address(),
            SocketAddr::from(([127, 0, 0, 1], 4000))
        );
        assert_eq!(config.server.shutdown_timeout(), Duration::from_secs(30));
        assert_eq!(config.server.max_request_body_bytes, 1_048_576);
        assert!(matches!(config.logging.level, LogLevel::Info));
        assert!(matches!(config.logging.format, LogFormat::Json));
    }

    #[test]
    fn selects_and_loads_toml_with_partial_tables() {
        let config = Config::load_with_env(Some(&example_path()), no_env).unwrap();
        assert_eq!(config.server.address().port(), 4000);

        let config = Config::parse_file(Path::new("test.toml"), "[server]\nport = 4789").unwrap();
        assert_eq!(
            config.server.address(),
            SocketAddr::from(([127, 0, 0, 1], 4789))
        );
        assert!(matches!(config.logging.format, LogFormat::Json));
    }

    #[test]
    fn environment_overrides_all_file_settings() {
        let config = Config::load_with_env(Some(&example_path()), |name| {
            let value = match name {
                "NARADA_SERVER_HOST" => "::1",
                "NARADA_SERVER_PORT" => "4123",
                "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS" => "45",
                "NARADA_SERVER_MAX_REQUEST_BODY_BYTES" => "4096",
                "NARADA_LOGGING_LEVEL" => "debug",
                "NARADA_LOGGING_FORMAT" => "text",
                _ => return Err(VarError::NotPresent),
            };
            Ok(value.to_owned())
        })
        .unwrap();
        assert_eq!(
            config.server.address(),
            SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, 4123))
        );
        assert_eq!(config.server.shutdown_timeout(), Duration::from_secs(45));
        assert_eq!(config.server.max_request_body_bytes, 4096);
        assert!(matches!(config.logging.level, LogLevel::Debug));
        assert!(matches!(config.logging.format, LogFormat::Text));
    }

    #[test]
    fn rejects_invalid_environment_values_without_echoing_them() {
        let error = Config::load_with_env(None, |name| match name {
            "NARADA_SERVER_HOST" => Ok("private-config-value".to_owned()),
            _ => Err(VarError::NotPresent),
        })
        .unwrap_err();
        assert!(error.to_string().contains("NARADA_SERVER_HOST"));
        assert!(!error.to_string().contains("private-config-value"));
    }

    #[test]
    fn rejects_invalid_bounds() {
        for (name, value) in [
            ("NARADA_SERVER_PORT", "0"),
            ("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "0"),
            ("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "86401"),
            ("NARADA_SERVER_MAX_REQUEST_BODY_BYTES", "0"),
        ] {
            let result = Config::load_with_env(None, |key| {
                if key == name {
                    Ok(value.to_owned())
                } else {
                    Err(VarError::NotPresent)
                }
            });
            assert!(
                matches!(result, Err(ConfigError::InvalidSetting(_))),
                "{name}"
            );
        }
    }

    #[test]
    fn rejects_unknown_toml_fields_without_echoing_input() {
        for input in [
            "credentials = 'private'",
            "[server]\ncredential = 'private'",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert!(!error.to_string().contains("private"));
        }
    }

    #[test]
    fn rejects_missing_explicit_file() {
        let missing = example_path().join("missing.toml");
        assert!(matches!(
            Config::load_with_env(Some(&missing), no_env),
            Err(ConfigError::Read { .. })
        ));
    }

    fn env_from<'a>(
        pairs: &'a [(&'a str, &'a str)],
    ) -> impl Fn(&str) -> Result<String, VarError> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
                .ok_or(VarError::NotPresent)
        }
    }

    fn toml_position(input: &str) -> (usize, usize) {
        match Config::parse_file(Path::new("test.toml"), input) {
            Err(ConfigError::Toml { line, column, .. }) => (line, column),
            other => panic!("expected a TOML error, got {other:?}"),
        }
    }

    #[test]
    fn example_file_matches_the_built_in_defaults() {
        let example = Config::load_with_env(Some(&example_path()), no_env).unwrap();
        let defaults = Config::default();
        assert_eq!(example.server.address(), defaults.server.address());
        assert_eq!(
            example.server.shutdown_timeout(),
            defaults.server.shutdown_timeout()
        );
        assert_eq!(
            example.server.max_request_body_bytes,
            defaults.server.max_request_body_bytes
        );
        assert_eq!(
            format!("{:?}", example.logging),
            format!("{:?}", defaults.logging)
        );
        assert_provider_defaults(&example.providers.openai, &defaults.providers.openai);
        assert_provider_defaults(&example.providers.anthropic, &defaults.providers.anthropic);
        assert_eq!(
            example.translation.default_max_tokens(),
            defaults.translation.default_max_tokens()
        );
        assert_eq!(routing_values(&example), routing_values(&defaults));
        assert_eq!(metering_values(&example), metering_values(&defaults));
        assert_eq!(
            example.limits.default_output_tokens(),
            defaults.limits.default_output_tokens()
        );
        assert!(example.models().is_empty());
        assert!(example.pricing().is_empty());
    }

    #[test]
    fn env_example_is_valid_and_matches_the_built_in_defaults() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env.example");
        let input = fs::read_to_string(path).unwrap();
        let pairs: Vec<_> = input
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| line.split_once('=').unwrap())
            .collect();
        let mut active_names: Vec<_> = pairs.iter().map(|(name, _)| *name).collect();
        active_names.sort_unstable();
        assert_eq!(
            active_names,
            [
                "NARADA_LOGGING_FORMAT",
                "NARADA_LOGGING_LEVEL",
                "NARADA_SERVER_HOST",
                "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
                "NARADA_SERVER_PORT",
                "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
            ]
        );

        let commented: Vec<_> = input
            .lines()
            .filter_map(|line| line.strip_prefix("# "))
            .filter(|line| line.starts_with("NARADA_"))
            .map(|line| line.split_once('=').unwrap())
            .collect();
        let secret_names = [
            "NARADA_GATEWAY_API_KEYS",
            "NARADA_OPENAI_API_KEY",
            "NARADA_ANTHROPIC_API_KEY",
        ];
        let default_names = [
            "NARADA_OPENAI_BASE_URL",
            "NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS",
            "NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS",
            "NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS",
            "NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST",
            "NARADA_ANTHROPIC_BASE_URL",
            "NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST",
            "NARADA_TRANSLATION_DEFAULT_MAX_TOKENS",
            "NARADA_ROUTING_MAX_ATTEMPTS",
            "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
            "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
            "NARADA_METERING_USAGE_LOG_MAX_BYTES",
            "NARADA_METERING_USAGE_LOG_MAX_FILES",
            "NARADA_METERING_USAGE_QUEUE_CAPACITY",
            "NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS",
        ];
        let example_names = ["NARADA_METERING_USAGE_LOG_PATH"];
        let mut commented_names: Vec<_> = commented.iter().map(|(name, _)| *name).collect();
        let mut expected = [
            secret_names.as_slice(),
            default_names.as_slice(),
            example_names.as_slice(),
        ]
        .concat();
        commented_names.sort_unstable();
        expected.sort_unstable();
        assert_eq!(commented_names, expected);

        let examples: Vec<_> = commented
            .iter()
            .copied()
            .filter(|(name, _)| example_names.contains(name))
            .collect();
        let with_examples = Config::load_with_env(None, env_from(&examples)).unwrap();
        assert_eq!(
            with_examples.metering.usage_log_path(),
            Some(Path::new("/var/lib/narada/usage.jsonl"))
        );
        let default_overrides: Vec<_> = commented
            .into_iter()
            .filter(|(name, _)| default_names.contains(name))
            .collect();
        let defaults_from_env = Config::load_with_env(None, env_from(&default_overrides)).unwrap();
        let config = Config::load_with_env(None, env_from(&pairs)).unwrap();
        let defaults = Config::default();
        assert_eq!(config.server.address(), defaults.server.address());
        assert_eq!(
            config.server.shutdown_timeout(),
            defaults.server.shutdown_timeout()
        );
        assert_eq!(
            config.server.max_request_body_bytes,
            defaults.server.max_request_body_bytes
        );
        assert_eq!(
            format!("{:?}", config.logging),
            format!("{:?}", defaults.logging)
        );
        for example in [config, defaults_from_env] {
            assert_provider_defaults(&example.providers.openai, &defaults.providers.openai);
            assert_provider_defaults(&example.providers.anthropic, &defaults.providers.anthropic);
            assert_eq!(
                example.translation.default_max_tokens(),
                defaults.translation.default_max_tokens()
            );
            assert!(example.gateway.api_keys.is_empty());
            assert_eq!(routing_values(&example), routing_values(&defaults));
            assert_eq!(metering_values(&example), metering_values(&defaults));
            assert_eq!(
                example.limits.default_output_tokens(),
                defaults.limits.default_output_tokens()
            );
            assert!(example.models().is_empty());
        }
    }

    fn assert_provider_defaults(example: &ProviderConfig, defaults: &ProviderConfig) {
        assert_eq!(example.base_url(), defaults.base_url());
        assert_eq!(example.connect_timeout(), defaults.connect_timeout());
        assert_eq!(
            example.response_header_timeout(),
            defaults.response_header_timeout()
        );
        assert_eq!(example.pool_idle_timeout(), defaults.pool_idle_timeout());
        assert_eq!(
            example.pool_max_idle_per_host(),
            defaults.pool_max_idle_per_host()
        );
        assert!(example.api_key().is_none());
    }

    /// Loads `contents` from a temporary file named after `test`.
    fn load_file(
        test: &str,
        contents: &str,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<Config, ConfigError> {
        let dir = std::env::temp_dir().join(format!("narada-{test}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("narada.toml");
        fs::write(&file, contents).unwrap();
        let result = Config::load_with_env(Some(&file), lookup);
        fs::remove_dir_all(&dir).unwrap();
        result
    }

    #[test]
    fn inference_settings_have_built_in_defaults() {
        let config = Config::load_with_env(None, no_env).unwrap();
        let openai = &config.providers.openai;
        assert_eq!(openai.base_url(), "https://api.openai.com/v1");
        assert_eq!(openai.connect_timeout(), Duration::from_secs(10));
        assert_eq!(openai.response_header_timeout(), Duration::from_secs(600));
        assert_eq!(openai.pool_idle_timeout(), Duration::from_secs(90));
        assert_eq!(openai.pool_max_idle_per_host(), 32);
        assert!(openai.api_key().is_none());
        let anthropic = &config.providers.anthropic;
        assert_eq!(anthropic.base_url(), "https://api.anthropic.com");
        assert_eq!(anthropic.connect_timeout(), Duration::from_secs(10));
        assert_eq!(
            anthropic.response_header_timeout(),
            Duration::from_secs(600)
        );
        assert_eq!(anthropic.pool_idle_timeout(), Duration::from_secs(90));
        assert_eq!(anthropic.pool_max_idle_per_host(), 32);
        assert!(anthropic.api_key().is_none());
        assert!(config.gateway.api_keys.is_empty());
        assert_eq!(config.translation.default_max_tokens(), 4096);
    }

    #[test]
    fn translation_default_max_tokens_loads_overrides_and_validates() {
        let from_file = load_file(
            "translation-settings",
            "[translation]\ndefault_max_tokens = 2048",
            no_env,
        )
        .unwrap();
        assert_eq!(from_file.translation.default_max_tokens(), 2048);

        for bound in ["1", "1000000"] {
            let overridden = load_file(
                "translation-override",
                "[translation]\ndefault_max_tokens = 2048",
                env_from(&[("NARADA_TRANSLATION_DEFAULT_MAX_TOKENS", bound)]),
            )
            .unwrap();
            assert_eq!(
                overridden.translation.default_max_tokens(),
                bound.parse::<u32>().unwrap()
            );
        }

        for out_of_range in ["0", "1000001"] {
            let env_error = Config::load_with_env(
                None,
                env_from(&[("NARADA_TRANSLATION_DEFAULT_MAX_TOKENS", out_of_range)]),
            )
            .unwrap_err();
            assert!(matches!(env_error, ConfigError::InvalidSetting(_)));
            assert!(
                env_error
                    .to_string()
                    .contains("translation.default_max_tokens")
            );
            if out_of_range != "0" {
                assert_omits_value(&env_error, out_of_range);
            }

            let input = format!("[translation]\ndefault_max_tokens = {out_of_range}");
            let file_error = load_file("translation-bounds", &input, no_env).unwrap_err();
            assert!(matches!(file_error, ConfigError::InvalidSetting(_)));
            assert!(
                file_error
                    .to_string()
                    .contains("translation.default_max_tokens")
            );
            if out_of_range != "0" {
                assert_omits_value(&file_error, out_of_range);
            }
        }

        for malformed in [
            "",
            "-1",
            "1.5",
            " 4096",
            "numeric-placeholder",
            "4294967296",
        ] {
            let error = Config::load_with_env(
                None,
                env_from(&[("NARADA_TRANSLATION_DEFAULT_MAX_TOKENS", malformed)]),
            )
            .unwrap_err();
            assert!(matches!(
                error,
                ConfigError::InvalidEnv {
                    name: "NARADA_TRANSLATION_DEFAULT_MAX_TOKENS",
                    ..
                }
            ));
            assert_eq!(
                error.to_string(),
                "invalid value for NARADA_TRANSLATION_DEFAULT_MAX_TOKENS; expected an integer from 1 to 1000000"
            );
            if !malformed.is_empty() {
                assert_omits_value(&error, malformed);
            }
        }

        let unknown_input = "[translation]\nunknown = 'toml-sentinel-placeholder'";
        let deserialize_error = toml::from_str::<FileConfig>(unknown_input).unwrap_err();
        assert!(deserialize_error.message().contains("unknown field"));
        let toml_error = Config::parse_file(Path::new("test.toml"), unknown_input).unwrap_err();
        assert!(matches!(toml_error, ConfigError::Toml { .. }));
        assert_omits_value(&toml_error, "toml-sentinel");
    }

    fn routing_values(config: &Config) -> (u32, u32, Duration) {
        (
            config.routing.max_attempts(),
            config.routing.breaker_failure_threshold(),
            config.routing.breaker_cooldown(),
        )
    }

    #[test]
    fn routing_defaults_and_file_settings() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(routing_values(&defaults), (3, 5, Duration::from_secs(30)));
        assert!(defaults.models().is_empty());

        let config = load_file(
            "routing-settings",
            "[routing]\nmax_attempts = 4\nbreaker_failure_threshold = 12\nbreaker_cooldown_seconds = 90",
            no_env,
        )
        .unwrap();
        assert_eq!(routing_values(&config), (4, 12, Duration::from_secs(90)));

        let partial = load_file("routing-partial", "[routing]\nmax_attempts = 7", no_env).unwrap();
        assert_eq!(routing_values(&partial), (7, 5, Duration::from_secs(30)));
    }

    #[test]
    fn routing_accepts_inclusive_bounds_from_toml_and_environment() {
        for (attempts, threshold, cooldown) in [(1, 1, 1), (10, 100, 3600)] {
            let input = format!(
                "[routing]\nmax_attempts = {attempts}\nbreaker_failure_threshold = {threshold}\n\
                 breaker_cooldown_seconds = {cooldown}"
            );
            let from_file = load_file("routing-bounds", &input, no_env).unwrap();
            let overridden = load_file(
                "routing-override",
                "[routing]\nmax_attempts = 0\nbreaker_failure_threshold = 0\nbreaker_cooldown_seconds = 0",
                env_from(&[
                    ("NARADA_ROUTING_MAX_ATTEMPTS", &attempts.to_string()),
                    (
                        "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
                        &threshold.to_string(),
                    ),
                    (
                        "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
                        &cooldown.to_string(),
                    ),
                ]),
            )
            .unwrap();
            for config in [from_file, overridden] {
                assert_eq!(
                    routing_values(&config),
                    (attempts, threshold, Duration::from_secs(cooldown))
                );
            }
        }
    }

    #[test]
    fn routing_rejects_out_of_range_and_malformed_settings_without_values() {
        for (field, env, max, above_max) in [
            ("max_attempts", "NARADA_ROUTING_MAX_ATTEMPTS", 10, "11"),
            (
                "breaker_failure_threshold",
                "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
                100,
                "101",
            ),
            (
                "breaker_cooldown_seconds",
                "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
                3600,
                "3601",
            ),
        ] {
            for invalid in ["0", above_max] {
                let input = format!("[routing]\n{field} = {invalid}");
                let errors = [
                    load_file("routing-invalid-bounds", &input, no_env).unwrap_err(),
                    Config::load_with_env(None, env_from(&[(env, invalid)])).unwrap_err(),
                ];
                for error in errors {
                    assert!(matches!(error, ConfigError::InvalidSetting(_)));
                    assert_eq!(
                        error.to_string(),
                        format!(
                            "invalid configuration: routing.{field} must be between 1 and {max}"
                        )
                    );
                    if invalid == above_max {
                        assert_omits_value(&error, invalid);
                    }
                }
            }
            for malformed in ["-1", "1.5", " 4", "routing-value-placeholder"] {
                let error = Config::load_with_env(None, env_from(&[(env, malformed)])).unwrap_err();
                assert!(matches!(error, ConfigError::InvalidEnv { name, .. } if name == env));
                assert_eq!(
                    error.to_string(),
                    format!("invalid value for {env}; expected an integer from 1 to {max}")
                );
                assert_omits_value(&error, malformed);
            }
        }
    }

    #[test]
    fn routing_example_alias_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# [[models]]");
        let config = load_file("routing-example", &input, no_env).unwrap();
        let [alias] = config.models() else {
            panic!("expected one alias");
        };
        assert_eq!(alias.name(), "fast");
        let [first, second] = alias.deployments() else {
            panic!("expected two deployments");
        };
        assert_eq!(first.provider(), DeploymentProvider::Anthropic);
        assert_eq!(first.model(), "claude-haiku-5-5");
        assert_eq!(first.priority(), 0);
        assert_eq!(first.weight(), 3);
        assert_eq!(second.provider(), DeploymentProvider::OpenAi);
        assert_eq!(second.model(), "gpt-5-mini");
        assert_eq!(second.priority(), 1);
        assert_eq!(second.weight(), 1);
    }

    /// Returns the example file with the commented block that starts at
    /// `marker` and ends before the next blank line uncommented.
    fn uncomment_example_block(marker: &str) -> String {
        uncomment_example_block_levels(marker, 1)
    }

    /// Like `uncomment_example_block`, but also uncomments optional lines in
    /// the block that are commented up to `levels` times in total.
    fn uncomment_example_block_levels(marker: &str, levels: usize) -> String {
        let input = fs::read_to_string(example_path()).unwrap();
        let start = input.find(marker).unwrap();
        let (settings, rest) = input.split_at(start);
        let end = rest.find("\n\n").unwrap_or(rest.len());
        let (block, remainder) = rest.split_at(end);
        let uncommented = block
            .lines()
            .filter_map(|line| {
                let mut line = line.strip_prefix("# ")?;
                for _ in 1..levels {
                    line = line.strip_prefix("# ").unwrap_or(line);
                }
                Some(line)
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!("{settings}{uncommented}\n{remainder}")
    }

    const MODEL_DEPLOYMENT: &str =
        "[[models.deployments]]\nprovider = 'openai'\nmodel = 'upstream-placeholder'\n";

    #[test]
    fn model_aliases_accept_inclusive_bounds_and_deployment_defaults() {
        let longest_name = format!("Az09._:-{}", "a".repeat(120));
        let longest_model = "!~/".repeat(85) + "!";
        let short_alias = format!("[[models]]\nname = 'a'\n{MODEL_DEPLOYMENT}");
        let long_alias = format!(
            "[[models]]\nname = '{longest_name}'\n\
             [[models.deployments]]\nprovider = 'anthropic'\nmodel = '{longest_model}'\n\
             priority = 100\nweight = 1000\n{}",
            MODEL_DEPLOYMENT.repeat(14)
        );
        let input = format!(
            "{short_alias}{long_alias}[[models.deployments]]\nprovider = 'openai'\nmodel = 'x'\n"
        );
        let config = load_file(
            "model-bounds",
            &input,
            env_from(&[("NARADA_MODELS", "ignored-placeholder")]),
        )
        .unwrap();
        let [first, second] = config.models() else {
            panic!("expected two aliases");
        };
        assert_eq!(first.name(), "a");
        assert_eq!(first.deployments().len(), 1);
        assert_eq!(first.deployments()[0].priority(), 0);
        assert_eq!(first.deployments()[0].weight(), 1);
        assert_eq!(second.name(), longest_name);
        assert_eq!(second.deployments().len(), 16);
        assert_eq!(second.deployments()[0].model(), longest_model);
        assert_eq!(second.deployments()[0].priority(), 100);
        assert_eq!(second.deployments()[0].weight(), 1000);
        assert_eq!(second.deployments()[15].model(), "x");
    }

    #[test]
    fn model_alias_name_errors_report_the_later_entry_without_values() {
        let valid_alias = format!("[[models]]\nname = 'alias-sentinel'\n{MODEL_DEPLOYMENT}");
        let too_long = format!("alias-sentinel{}", "a".repeat(115));
        for name in [
            "",
            &too_long,
            "alias-sentinel/slash",
            "alias-sentinel space",
            "alias-sentinel+plus",
            "alias-sentinelé",
            "alias-sentinel",
        ] {
            let input = format!("{valid_alias}[[models]]\nname = '{name}'\n{MODEL_DEPLOYMENT}");
            let expected = if name == "alias-sentinel" {
                "a unique model alias name"
            } else {
                "1 to 128 characters from A-Z, a-z, 0-9, '.', '_', ':', or '-'"
            };
            assert_invalid_entry(&input, "models[1].name", expected, "alias-sentinel");
        }
    }

    #[test]
    fn model_alias_deployment_counts_are_validated() {
        for deployments in [
            String::new(),
            "deployments = []\n".to_owned(),
            MODEL_DEPLOYMENT.repeat(17),
        ] {
            let input = format!("[[models]]\nname = 'alias-sentinel'\n{deployments}");
            assert_invalid_entry(
                &input,
                "models[0].deployments",
                "1 to 16 deployments",
                "alias-sentinel",
            );
        }
    }

    #[test]
    fn model_deployment_errors_report_the_indexed_field_without_values() {
        let oversized = format!("model-sentinel{}", "x".repeat(243));
        for (model, sentinel) in [
            ("''", "upstream-placeholder"),
            (&format!("'{oversized}'"), "model-sentinel"),
            ("'model-sentinel space'", "model-sentinel"),
            ("'model-sentinelé'", "model-sentinel"),
            (r#""model-sentinel\t""#, "model-sentinel"),
            (r#""model-sentinel\u007f""#, "model-sentinel"),
        ] {
            let input = format!(
                "[[models]]\nname = 'alias'\n{MODEL_DEPLOYMENT}\
                 [[models.deployments]]\nprovider = 'openai'\nmodel = {model}"
            );
            assert_invalid_entry(
                &input,
                "models[0].deployments[1].model",
                "1 to 256 visible ASCII characters",
                sentinel,
            );
        }
        let input = format!(
            "[[models]]\nname = 'alias'\n{MODEL_DEPLOYMENT}\
             [[models.deployments]]\nprovider = 'provider-sentinel'\nmodel = 'x'"
        );
        assert_invalid_entry(
            &input,
            "models[0].deployments[1].provider",
            "openai or anthropic",
            "provider-sentinel",
        );
        for (field, value, expected) in [
            ("priority", -1, "an integer from 0 to 100"),
            ("priority", 101, "an integer from 0 to 100"),
            ("priority", i64::MAX, "an integer from 0 to 100"),
            ("weight", -1, "an integer from 1 to 1000"),
            ("weight", 0, "an integer from 1 to 1000"),
            ("weight", 1001, "an integer from 1 to 1000"),
            ("weight", i64::MAX, "an integer from 1 to 1000"),
        ] {
            let input = format!(
                "[[models]]\nname = 'alias'\n{MODEL_DEPLOYMENT}{MODEL_DEPLOYMENT}\n{field} = {value}"
            );
            let sentinel = if value == 0 {
                "upstream-placeholder".to_owned()
            } else {
                value.to_string()
            };
            assert_invalid_entry(
                &input,
                &format!("models[0].deployments[1].{field}"),
                expected,
                &sentinel,
            );
        }
    }

    fn assert_invalid_entry(input: &str, path: &str, expected: &str, sentinel: &str) {
        let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
        assert!(
            matches!(&error, ConfigError::InvalidEntry { path: reported, .. } if reported == path)
        );
        assert_eq!(
            error.to_string(),
            format!("invalid {path}; expected {expected}")
        );
        assert_omits_value(&error, sentinel);
    }

    #[test]
    fn routing_toml_rejects_unknown_fields_and_model_type_errors_without_values() {
        for input in [
            "[routing]\nextra = 'toml-sentinel'".to_owned(),
            format!("[[models]]\nname = 'alias'\nextra = 'toml-sentinel'\n{MODEL_DEPLOYMENT}"),
            format!("[[models]]\nname = 'alias'\n{MODEL_DEPLOYMENT}extra = 'toml-sentinel'"),
        ] {
            let deserialize_error = toml::from_str::<FileConfig>(&input).unwrap_err();
            assert!(deserialize_error.message().contains("unknown field"));
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "toml-sentinel");
        }
        for input in [
            "[[models]]\nname = 123456789",
            "[[models]]\nname = 'alias'\n[[models.deployments]]\n\
             provider = 'openai'\nmodel = 'x'\nweight = 'toml-sentinel'",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "123456789");
        }
    }

    #[test]
    fn partial_provider_tables_use_their_own_defaults() {
        let config = load_file(
            "partial-provider-settings",
            "[providers.openai]\nconnect_timeout_seconds = 11\n             [providers.anthropic]\npool_max_idle_per_host = 7",
            no_env,
        )
        .unwrap();
        let mut defaults = Config::default();
        defaults.providers.openai.connect_timeout_seconds = 11;
        defaults.providers.anthropic.pool_max_idle_per_host = 7;
        assert_provider_defaults(&config.providers.openai, &defaults.providers.openai);
        assert_provider_defaults(&config.providers.anthropic, &defaults.providers.anthropic);
    }

    #[test]
    fn anthropic_environment_overrides_file_settings_at_both_bounds() {
        let input = r#"
            [providers.anthropic]
            base_url = "https://file.example/"
            connect_timeout_seconds = 2
            response_header_timeout_seconds = 3
            pool_idle_timeout_seconds = 4
            pool_max_idle_per_host = 5
        "#;
        let config = load_file("anthropic-from-file", input, no_env).unwrap();
        let anthropic = &config.providers.anthropic;
        assert_eq!(anthropic.base_url(), "https://file.example");
        assert_eq!(anthropic.connect_timeout(), Duration::from_secs(2));
        assert_eq!(anthropic.response_header_timeout(), Duration::from_secs(3));
        assert_eq!(anthropic.pool_idle_timeout(), Duration::from_secs(4));
        assert_eq!(anthropic.pool_max_idle_per_host(), 5);

        let max_key: String = ('!'..='~').cycle().take(1024).collect();
        for (url, normalized_url, key, connect, headers, idle, pool_max) in [
            (
                "http://[::1]:8080/",
                "http://[::1]:8080",
                ",",
                "1",
                "1",
                "1",
                "0",
            ),
            (
                "https://upstream.example//",
                "https://upstream.example/",
                max_key.as_str(),
                "300",
                "3600",
                "3600",
                "1024",
            ),
        ] {
            let config = load_file(
                "anthropic-overrides",
                input,
                env_from(&[
                    ("NARADA_ANTHROPIC_BASE_URL", url),
                    ("NARADA_ANTHROPIC_API_KEY", key),
                    ("NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS", connect),
                    ("NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS", headers),
                    ("NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS", idle),
                    ("NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST", pool_max),
                ]),
            )
            .unwrap();
            let anthropic = &config.providers.anthropic;
            assert_eq!(anthropic.base_url(), normalized_url);
            assert_eq!(anthropic.api_key().unwrap().expose(), key);
            assert_eq!(
                anthropic.connect_timeout().as_secs(),
                connect.parse::<u64>().unwrap()
            );
            assert_eq!(
                anthropic.response_header_timeout().as_secs(),
                headers.parse::<u64>().unwrap()
            );
            assert_eq!(
                anthropic.pool_idle_timeout().as_secs(),
                idle.parse::<u64>().unwrap()
            );
            assert_eq!(
                anthropic.pool_max_idle_per_host(),
                pool_max.parse::<usize>().unwrap()
            );
            assert_provider_defaults(
                &config.providers.openai,
                &Config::default().providers.openai,
            );
        }
    }

    #[test]
    fn anthropic_numeric_settings_reject_invalid_bounds_and_forms() {
        for (field, name, below, above, expected) in [
            (
                "connect_timeout_seconds",
                "NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS",
                "0",
                "301",
                "an integer from 1 to 300",
            ),
            (
                "response_header_timeout_seconds",
                "NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS",
                "0",
                "3601",
                "an integer from 1 to 3600",
            ),
            (
                "pool_idle_timeout_seconds",
                "NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS",
                "0",
                "3601",
                "an integer from 1 to 3600",
            ),
            (
                "pool_max_idle_per_host",
                "NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST",
                "-1",
                "1025",
                "an integer from 0 to 1024",
            ),
        ] {
            for value in [
                below,
                above,
                "",
                "-1",
                "1.5",
                " 12",
                "numeric-placeholder",
                "18446744073709551616",
            ] {
                let error = Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err();
                if value.parse::<u64>().is_ok() {
                    // Parsed but out of range: reported against the setting,
                    // exactly as for OpenAI.
                    assert!(matches!(error, ConfigError::InvalidSetting(_)));
                    assert!(
                        error
                            .to_string()
                            .contains(&format!("providers.anthropic.{field}"))
                    );
                } else {
                    assert_invalid_anthropic_env(&error, name, expected);
                }
                if !value.is_empty() && value != "0" {
                    assert_omits_value(&error, value);
                }
            }

            let input = format!("[providers.anthropic]\n{field} = {above}");
            let error = load_file("anthropic-invalid-bound", &input, no_env).unwrap_err();
            assert!(matches!(error, ConfigError::InvalidSetting(_)));
            assert!(
                error
                    .to_string()
                    .contains(&format!("providers.anthropic.{field}"))
            );
            assert_omits_value(&error, above);
        }
    }

    fn assert_invalid_anthropic_env(error: &ConfigError, name: &str, expected: &str) {
        assert!(
            matches!(error, ConfigError::InvalidEnv { name: reported, .. } if *reported == name)
        );
        assert_eq!(
            error.to_string(),
            format!("invalid value for {name}; expected {expected}")
        );
    }

    #[test]
    fn openai_table_loads_and_environment_overrides_each_setting() {
        let input = r#"
            [providers.openai]
            base_url = "http://127.0.0.1:8080/v1/"
            connect_timeout_seconds = 1
            response_header_timeout_seconds = 1
            pool_idle_timeout_seconds = 1
            pool_max_idle_per_host = 0
        "#;
        let from_file = load_file("openai-settings", input, no_env).unwrap();
        let openai = &from_file.providers.openai;
        assert_eq!(openai.base_url(), "http://127.0.0.1:8080/v1");
        assert_eq!(openai.connect_timeout(), Duration::from_secs(1));
        assert_eq!(openai.response_header_timeout(), Duration::from_secs(1));
        assert_eq!(openai.pool_idle_timeout(), Duration::from_secs(1));
        assert_eq!(openai.pool_max_idle_per_host(), 0);

        let overridden = load_file(
            "openai-overrides",
            input,
            env_from(&[
                ("NARADA_OPENAI_BASE_URL", "https://upstream.example/v2/"),
                ("NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS", "300"),
                ("NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS", "3600"),
                ("NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS", "3600"),
                ("NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST", "1024"),
            ]),
        )
        .unwrap();
        let openai = &overridden.providers.openai;
        assert_eq!(openai.base_url(), "https://upstream.example/v2");
        assert_eq!(openai.connect_timeout(), Duration::from_secs(300));
        assert_eq!(openai.response_header_timeout(), Duration::from_secs(3600));
        assert_eq!(openai.pool_idle_timeout(), Duration::from_secs(3600));
        assert_eq!(openai.pool_max_idle_per_host(), 1024);
    }

    #[test]
    fn openai_numeric_settings_reject_values_outside_their_bounds() {
        for (field, name, invalid_values, maximum) in [
            (
                "connect_timeout_seconds",
                "NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS",
                ["0", "301"],
                "300",
            ),
            (
                "response_header_timeout_seconds",
                "NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS",
                ["0", "3601"],
                "3600",
            ),
            (
                "pool_idle_timeout_seconds",
                "NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS",
                ["0", "3601"],
                "3600",
            ),
            (
                "pool_max_idle_per_host",
                "NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST",
                ["-1", "1025"],
                "1024",
            ),
        ] {
            for value in invalid_values {
                let input = format!("[providers.openai]\n{field} = {value}");
                let error = load_file("openai-bounds", &input, no_env).unwrap_err();
                if value == "-1" {
                    assert!(matches!(error, ConfigError::Toml { .. }));
                } else {
                    assert!(matches!(error, ConfigError::InvalidSetting(_)));
                    assert!(error.to_string().contains(field));
                }
                assert!(Config::load_with_env(None, env_from(&[(name, value)])).is_err());
            }

            let input = format!("[providers.openai]\n{field} = {}", invalid_values[1]);
            load_file(
                "openai-bounds-repaired",
                &input,
                env_from(&[(name, maximum)]),
            )
            .unwrap();

            let error =
                Config::load_with_env(None, env_from(&[(name, "numeric-sentinel")])).unwrap_err();
            assert!(
                matches!(error, ConfigError::InvalidEnv { name: reported, .. } if reported == name)
            );
            assert_omits_value(&error, "numeric-sentinel");
        }
    }

    #[test]
    fn openai_base_url_accepts_http_and_https_and_strips_one_trailing_slash() {
        for (input, expected) in [
            ("https://upstream.example", "https://upstream.example"),
            ("HTTPS://upstream.example/", "HTTPS://upstream.example"),
            ("http://[::1]:8080/v1/", "http://[::1]:8080/v1"),
            (
                "https://upstream.example/v1//",
                "https://upstream.example/v1/",
            ),
            (
                "https://upstream.example/@path/%23",
                "https://upstream.example/@path/%23",
            ),
        ] {
            let config =
                Config::load_with_env(None, env_from(&[("NARADA_OPENAI_BASE_URL", input)]))
                    .unwrap();
            assert_eq!(config.providers.openai.base_url(), expected);
        }
    }

    #[test]
    fn openai_base_url_rejects_malformed_and_disallowed_parts() {
        for value in [
            "",
            "url-sentinel",
            "/url-sentinel",
            "ftp://url-sentinel.example",
            "https:/url-sentinel",
            "https:///url-sentinel",
            "https://:8080/url-sentinel",
            "https://[]/url-sentinel",
            "https://url-sentinel@upstream.example",
            "https://url-sentinel:password@upstream.example/v1",
            "https://upstream.example/url-sentinel?",
            "https://upstream.example/v1?q=url-sentinel",
            "https://upstream.example/url-sentinel#",
            "https://upstream.example/v1#url-sentinel",
            "http://bad host/url-sentinel",
        ] {
            let input = format!("[providers.openai]\nbase_url = '{value}'");
            let errors = [
                Config::load_with_env(None, env_from(&[("NARADA_OPENAI_BASE_URL", value)]))
                    .unwrap_err(),
                load_file("invalid-base-url", &input, no_env).unwrap_err(),
            ];
            for error in errors {
                assert!(matches!(error, ConfigError::InvalidSetting(_)));
                assert!(error.to_string().contains("providers.openai.base_url"));
                assert_omits_value(&error, "url-sentinel");
            }

            let error =
                Config::load_with_env(None, env_from(&[("NARADA_ANTHROPIC_BASE_URL", value)]))
                    .unwrap_err();
            assert!(matches!(error, ConfigError::InvalidSetting(_)));
            assert!(error.to_string().contains("providers.anthropic.base_url"));
            assert_omits_value(&error, "url-sentinel");

            let input = format!("[providers.anthropic]\nbase_url = '{value}'");
            let error = load_file("anthropic-invalid-base-url", &input, no_env).unwrap_err();
            assert!(matches!(error, ConfigError::InvalidSetting(_)));
            assert!(error.to_string().contains("providers.anthropic.base_url"));
            assert_omits_value(&error, "url-sentinel");
        }
    }

    #[test]
    fn openai_base_url_is_validated_after_overrides() {
        let config = load_file(
            "base-url-repaired",
            "[providers.openai]\nbase_url = 'relative'",
            env_from(&[("NARADA_OPENAI_BASE_URL", "http://localhost/v1/")]),
        )
        .unwrap();
        assert_eq!(config.providers.openai.base_url(), "http://localhost/v1");
    }

    #[test]
    fn gateway_keys_trim_whitespace_and_accept_inclusive_lengths() {
        let shortest = "!TEST-KEY-ONLY!~";
        assert_eq!(shortest.len(), 16);
        let longest = "~".repeat(256);
        let value = format!(" \t{shortest}\r\n,\n{longest}  ");
        let config =
            Config::load_with_env(None, env_from(&[("NARADA_GATEWAY_API_KEYS", &value)])).unwrap();
        let keys: Vec<_> = config.gateway.api_keys.iter().map(Secret::expose).collect();
        assert_eq!(keys, [shortest, longest.as_str()]);
    }

    #[test]
    fn gateway_keys_reject_empty_duplicates_and_invalid_entries() {
        const KEY: &str = "gateway-sentinel-placeholder";
        let duplicate = format!("{KEY}, \t{KEY} ");
        let leading_empty = format!(",{KEY}");
        let trailing_empty = format!("{KEY},");
        let middle_empty = format!("{KEY}, \t,other-test-placeholder");
        let oversized = format!("{KEY}{}", "x".repeat(257 - KEY.len()));
        for value in [
            "",
            " \t",
            &leading_empty,
            &trailing_empty,
            &middle_empty,
            &duplicate,
            "123456789012345",
            &oversized,
            "gateway-sentinel space",
            "gateway-sentinel\ttab",
            "gateway-sentinel\u{7f}",
            "gateway-sentinelé",
        ] {
            let error =
                Config::load_with_env(None, env_from(&[("NARADA_GATEWAY_API_KEYS", value)]))
                    .unwrap_err();
            assert!(matches!(
                error,
                ConfigError::InvalidEnv {
                    name: "NARADA_GATEWAY_API_KEYS",
                    ..
                }
            ));
            assert!(error.to_string().contains("16 to 256 visible ASCII"));
            assert_omits_value(&error, "gateway-sentinel");
        }
    }

    #[test]
    fn provider_key_accepts_inclusive_lengths_and_visible_ascii() {
        let longest: String = ('!'..='~').cycle().take(1024).collect();
        for value in [",", longest.as_str()] {
            let config =
                Config::load_with_env(None, env_from(&[("NARADA_OPENAI_API_KEY", value)])).unwrap();
            assert_eq!(config.providers.openai.api_key().unwrap().expose(), value);
        }
    }

    #[test]
    fn provider_key_rejects_empty_oversized_and_non_visible_ascii() {
        let sentinel = "provider-sentinel";
        let oversized = format!("{sentinel}{}", "x".repeat(1025 - sentinel.len()));
        for value in [
            "",
            &oversized,
            " provider-sentinel",
            "provider-sentinel ",
            "provider-sentinel space",
            "provider-sentinel\n",
            "provider-sentinel\u{7f}",
            "provider-sentinelé",
        ] {
            let error = Config::load_with_env(None, env_from(&[("NARADA_OPENAI_API_KEY", value)]))
                .unwrap_err();
            assert!(matches!(
                error,
                ConfigError::InvalidEnv {
                    name: "NARADA_OPENAI_API_KEY",
                    ..
                }
            ));
            assert!(error.to_string().contains("1 to 1024 visible ASCII"));
            assert_omits_value(&error, sentinel);

            let name = "NARADA_ANTHROPIC_API_KEY";
            let error = Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err();
            assert_invalid_anthropic_env(&error, name, "1 to 1024 visible ASCII characters");
            assert_omits_value(&error, sentinel);
        }
    }

    #[test]
    fn inference_env_rejects_non_unicode_values_without_echoing_them() {
        for name in [
            "NARADA_GATEWAY_API_KEYS",
            "NARADA_OPENAI_API_KEY",
            "NARADA_OPENAI_BASE_URL",
            "NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS",
            "NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS",
            "NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS",
            "NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST",
            "NARADA_ANTHROPIC_API_KEY",
            "NARADA_ANTHROPIC_BASE_URL",
            "NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS",
            "NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST",
            "NARADA_TRANSLATION_DEFAULT_MAX_TOKENS",
            "NARADA_ROUTING_MAX_ATTEMPTS",
            "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
            "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
            "NARADA_METERING_USAGE_LOG_PATH",
            "NARADA_METERING_USAGE_LOG_MAX_BYTES",
            "NARADA_METERING_USAGE_LOG_MAX_FILES",
            "NARADA_METERING_USAGE_QUEUE_CAPACITY",
        ] {
            let error = Config::load_with_env(None, |key| {
                if key == name {
                    Err(VarError::NotUnicode("non-unicode-sentinel".into()))
                } else {
                    no_env(key)
                }
            })
            .unwrap_err();
            assert!(matches!(error, ConfigError::NonUnicodeEnv(reported) if reported == name));
            assert_omits_value(&error, "non-unicode-sentinel");
        }
    }

    #[test]
    fn toml_rejects_gateway_and_provider_secrets_as_unknown_fields() {
        for input in [
            "[gateway]",
            "[gateway]\napi_keys = ['toml-sentinel-placeholder']",
            "gateway.api_keys = ['toml-sentinel-placeholder']",
            "[providers.openai]\napi_key = 'toml-sentinel-placeholder'",
            "providers.openai.api_key = 'toml-sentinel-placeholder'",
            "[providers.anthropic]\napi_key = 'toml-sentinel-placeholder'",
            "providers.anthropic.api_key = 'toml-sentinel-placeholder'",
            "[providers]\nunknown = 'toml-sentinel-placeholder'",
            "[providers.openai]\nunknown = 'toml-sentinel-placeholder'",
        ] {
            let deserialize_error = toml::from_str::<FileConfig>(input).unwrap_err();
            assert!(deserialize_error.message().contains("unknown field"));
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "toml-sentinel");
        }
    }

    #[test]
    fn secret_and_config_debug_redact_all_keys() {
        let config = Config::load_with_env(
            None,
            env_from(&[
                (
                    "NARADA_GATEWAY_API_KEYS",
                    "first-gateway-placeholder,second-gateway-placeholder",
                ),
                ("NARADA_OPENAI_API_KEY", "openai-key-placeholder"),
                ("NARADA_ANTHROPIC_API_KEY", "anthropic-key-placeholder"),
            ]),
        )
        .unwrap();
        let key = config.providers.openai.api_key().unwrap().clone();
        assert_eq!(format!("{key:?}"), "Secret(<redacted>)");
        assert_eq!(key.expose(), "openai-key-placeholder");
        for debug in [format!("{config:?}"), format!("{config:#?}")] {
            assert_eq!(debug.matches("Secret(<redacted>)").count(), 4);
            assert!(!debug.contains("placeholder"));
        }
    }

    #[test]
    fn provider_enablement_is_independent_and_requires_gateway_keys() {
        use ProviderEnablement::{Disabled, Enabled};

        let gateway = ("NARADA_GATEWAY_API_KEYS", "gateway-key-placeholder");
        let openai = ("NARADA_OPENAI_API_KEY", "openai-key-placeholder");
        let anthropic = ("NARADA_ANTHROPIC_API_KEY", "anthropic-key-placeholder");
        let no_gateway = Disabled {
            missing_settings: "NARADA_GATEWAY_API_KEYS",
        };
        let no_openai = Disabled {
            missing_settings: "NARADA_OPENAI_API_KEY",
        };
        let no_anthropic = Disabled {
            missing_settings: "NARADA_ANTHROPIC_API_KEY",
        };
        let no_gateway_or_openai = Disabled {
            missing_settings: "NARADA_GATEWAY_API_KEYS, NARADA_OPENAI_API_KEY",
        };
        let no_gateway_or_anthropic = Disabled {
            missing_settings: "NARADA_GATEWAY_API_KEYS, NARADA_ANTHROPIC_API_KEY",
        };
        for (pairs, openai_status, anthropic_status) in [
            ([].as_slice(), no_gateway_or_openai, no_gateway_or_anthropic),
            ([gateway].as_slice(), no_openai, no_anthropic),
            ([openai].as_slice(), no_gateway, no_gateway_or_anthropic),
            ([anthropic].as_slice(), no_gateway_or_openai, no_gateway),
            ([gateway, openai].as_slice(), Enabled, no_anthropic),
            ([gateway, anthropic].as_slice(), no_openai, Enabled),
            ([openai, anthropic].as_slice(), no_gateway, no_gateway),
            ([gateway, openai, anthropic].as_slice(), Enabled, Enabled),
        ] {
            let config = Config::load_with_env(None, env_from(pairs)).unwrap();
            assert_eq!(config.openai_enablement(), openai_status);
            assert_eq!(config.anthropic_enablement(), anthropic_status);
        }
    }

    fn assert_omits_value(error: &ConfigError, sentinel: &str) {
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
    }

    #[test]
    fn environment_overrides_only_the_settings_it_names() {
        let input = "[server]\nport = 5000\nshutdown_timeout_seconds = 7\n\
                     [logging]\nformat = \"text\"\n";
        let config = load_file(
            "partial-override",
            input,
            env_from(&[("NARADA_SERVER_PORT", "6000")]),
        )
        .unwrap();
        assert_eq!(
            config.server.address(),
            SocketAddr::from(([127, 0, 0, 1], 6000))
        );
        assert_eq!(config.server.shutdown_timeout(), Duration::from_secs(7));
        assert_eq!(config.server.max_request_body_bytes, 1_048_576);
        assert!(matches!(config.logging.format, LogFormat::Text));
        assert!(matches!(config.logging.level, LogLevel::Info));
    }

    #[test]
    fn validation_applies_to_the_effective_settings_after_overrides() {
        let input = "[server]\nport = 0\n";
        assert!(matches!(
            load_file("zero-port", input, no_env),
            Err(ConfigError::InvalidSetting(_))
        ));
        let repaired = load_file(
            "zero-port-repaired",
            input,
            env_from(&[("NARADA_SERVER_PORT", "4001")]),
        )
        .unwrap();
        assert_eq!(repaired.server.address().port(), 4001);
    }

    #[test]
    fn file_values_are_validated_like_environment_values() {
        for input in [
            "[server]\nshutdown_timeout_seconds = 0",
            "[server]\nshutdown_timeout_seconds = 86401",
            "[server]\nmax_request_body_bytes = 0",
        ] {
            assert!(
                matches!(
                    load_file("file-bounds", input, no_env),
                    Err(ConfigError::InvalidSetting(_))
                ),
                "{input:?}"
            );
        }
    }

    #[test]
    fn accepts_the_inclusive_bounds() {
        let config = Config::load_with_env(
            None,
            env_from(&[
                ("NARADA_SERVER_PORT", "65535"),
                ("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "86400"),
                ("NARADA_SERVER_MAX_REQUEST_BODY_BYTES", "1"),
            ]),
        )
        .unwrap();
        assert_eq!(config.server.address().port(), 65535);
        assert_eq!(
            config.server.shutdown_timeout(),
            Duration::from_secs(86_400)
        );
        assert_eq!(config.server.max_request_body_bytes, 1);

        let config = Config::load_with_env(
            None,
            env_from(&[
                ("NARADA_SERVER_PORT", "1"),
                ("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "1"),
            ]),
        )
        .unwrap();
        assert_eq!(config.server.address().port(), 1);
        assert_eq!(config.server.shutdown_timeout(), Duration::from_secs(1));
    }

    #[test]
    fn rejects_malformed_environment_values_of_every_setting() {
        for (name, value) in [
            ("NARADA_SERVER_HOST", "localhost"),
            ("NARADA_SERVER_HOST", "127.0.0.1:4000"),
            ("NARADA_SERVER_HOST", ""),
            ("NARADA_SERVER_PORT", "65536"),
            ("NARADA_SERVER_PORT", "-1"),
            ("NARADA_SERVER_PORT", " 4000"),
            ("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "1.5"),
            ("NARADA_SERVER_MAX_REQUEST_BODY_BYTES", "1MB"),
            ("NARADA_LOGGING_LEVEL", "verbose"),
            ("NARADA_LOGGING_LEVEL", "INFO"),
            ("NARADA_LOGGING_FORMAT", "yaml"),
        ] {
            let error = Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err();
            assert!(
                matches!(error, ConfigError::InvalidEnv { name: reported, .. } if reported == name),
                "{name}={value:?}: {error:?}"
            );
            let message = error.to_string();
            assert!(message.contains(name), "{message}");
            if !value.trim().is_empty() {
                assert!(!message.contains(value.trim()), "{message}");
            }
        }
    }

    #[test]
    fn every_logging_choice_is_accepted_from_the_environment() {
        for level in ["error", "warn", "info", "debug", "trace"] {
            let config =
                Config::load_with_env(None, env_from(&[("NARADA_LOGGING_LEVEL", level)])).unwrap();
            assert_eq!(format!("{:?}", config.logging.level).to_lowercase(), level);
        }
        for format in ["json", "text"] {
            let config =
                Config::load_with_env(None, env_from(&[("NARADA_LOGGING_FORMAT", format)]))
                    .unwrap();
            assert_eq!(
                format!("{:?}", config.logging.format).to_lowercase(),
                format
            );
        }
    }

    #[test]
    fn rejects_non_unicode_environment_values() {
        let error = Config::load_with_env(None, |name| {
            if name == "NARADA_LOGGING_FORMAT" {
                Err(VarError::NotUnicode(std::ffi::OsString::from("json")))
            } else {
                Err(VarError::NotPresent)
            }
        })
        .unwrap_err();
        assert!(matches!(
            error,
            ConfigError::NonUnicodeEnv("NARADA_LOGGING_FORMAT")
        ));
    }

    #[test]
    fn toml_errors_report_the_position_without_echoing_values() {
        for (input, position) in [
            ("[server]\nport = \"secret-value\"\n", (2, 8)),
            ("[server]\nport = 70000\n", (2, 8)),
            ("[logging]\nlevel = \"secret-value\"\n", (2, 9)),
            ("\n\n[server]\nhost = \"secret-value\"\n", (4, 8)),
        ] {
            assert_eq!(toml_position(input), position, "{input:?}");
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            let message = error.to_string();
            assert!(message.contains("test.toml"), "{message}");
            assert!(!message.contains("secret-value"), "{message}");
            assert!(std::error::Error::source(&error).is_none());
        }
    }

    #[test]
    fn toml_errors_count_columns_in_characters() {
        // The error is at the second `=`: column 12 in characters, 13 in bytes.
        assert_eq!(toml_position("[server]\nport = \"é\" = 1\n"), (2, 12));
        // A multi-byte character on an earlier line does not shift the column.
        assert_eq!(toml_position("# é\n[server]\nhost = 5\n"), (3, 8));
    }

    #[test]
    fn rejects_syntax_errors_and_wrong_table_shapes() {
        for input in [
            "[server",
            "server = 1",
            "[[server]]\nport = 1",
            "port = 4000",
        ] {
            assert!(
                matches!(
                    Config::parse_file(Path::new("test.toml"), input),
                    Err(ConfigError::Toml { .. })
                ),
                "{input:?}"
            );
        }
    }

    #[test]
    fn empty_file_uses_defaults() {
        let config = Config::parse_file(Path::new("empty.toml"), "").unwrap();
        assert_eq!(config.server.address(), Config::default().server.address());
    }

    #[test]
    fn read_errors_keep_the_io_source() {
        let missing = example_path().join("missing.toml");
        let error = Config::load_with_env(Some(&missing), no_env).unwrap_err();
        assert!(error.to_string().contains("missing.toml"));
        assert!(std::error::Error::source(&error).is_some());
    }

    fn hash(index: usize) -> String {
        format!("{index:064x}")
    }

    fn key_toml(id: &str, index: usize) -> String {
        format!(
            "[[organizations.teams.keys]]\nid = '{id}'\nsha256 = '{}'\n",
            hash(index)
        )
    }

    /// One organization `org` with one team `team` and the given keys.
    fn tenancy(keys: &str) -> String {
        format!("[[organizations]]\nid = 'org'\n[[organizations.teams]]\nid = 'team'\n{keys}")
    }

    fn unix_seconds(time: Option<SystemTime>) -> (u64, u32) {
        let elapsed = time
            .unwrap()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        (elapsed.as_secs(), elapsed.subsec_nanos())
    }

    #[test]
    fn tenancy_example_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# [[organizations]]");
        let config = load_file(
            "tenancy-example",
            &input,
            env_from(&[("NARADA_OPENAI_API_KEY", "openai-key-placeholder")]),
        )
        .unwrap();
        let [organization] = config.organizations() else {
            panic!("expected one organization");
        };
        assert_eq!(organization.id(), "acme");
        assert_eq!(
            organization.routes(),
            Some([RouteName::ChatCompletions, RouteName::Messages].as_slice())
        );
        assert!(organization.models().is_none());
        let [team] = organization.teams() else {
            panic!("expected one team");
        };
        assert_eq!(team.id(), "search");
        assert!(team.routes().is_none());
        assert_eq!(
            team.models(),
            Some(
                ["fast", "anthropic/*", "gpt-5*"]
                    .map(str::to_owned)
                    .as_slice()
            )
        );
        let [new, old] = team.keys() else {
            panic!("expected two keys");
        };
        assert_eq!(new.id(), "search-prod-2027-03");
        assert_eq!(new.sha256(), hash(1));
        assert!(new.expires_at().is_none());
        assert!(!new.disabled());
        assert!(new.routes().is_none() && new.models().is_none());
        assert_eq!(old.id(), "search-prod-2026-12");
        assert_eq!(old.sha256(), hash(2));
        assert_eq!(unix_seconds(old.expires_at()), (1_803_859_200, 0));
        assert!(!old.disabled());
        assert_eq!(old.routes(), Some([RouteName::ChatCompletions].as_slice()));
        assert_eq!(
            organization.limits(),
            Limits {
                requests_per_minute: Some(600),
                tokens_per_minute: Some(200_000),
                max_concurrent_requests: Some(20),
                budget: Some((500_000_000_000_000, Period::Monthly)),
                token_quota: Some((50_000_000, Period::Monthly)),
            }
        );
        assert_eq!(
            team.limits(),
            Limits {
                budget: Some((100_000_000_000_000, Period::Daily)),
                ..Limits::default()
            }
        );
        assert_eq!(
            new.limits(),
            Limits {
                requests_per_minute: Some(60),
                max_concurrent_requests: Some(4),
                ..Limits::default()
            }
        );
        assert!(old.limits().is_empty());
        assert_eq!(config.openai_enablement(), ProviderEnablement::Enabled);
        // The alias block stays commented.
        assert!(config.models().is_empty());
    }

    #[test]
    fn example_file_has_no_active_tenancy() {
        let config = Config::load_with_env(Some(&example_path()), no_env).unwrap();
        assert!(config.organizations().is_empty());
        assert!(Config::default().organizations().is_empty());
    }

    #[test]
    fn tenancy_accepts_inclusive_bounds_and_defaults() {
        let tenant_id = format!("az09-_{}", "a".repeat(58));
        let key_id = format!("az09-_.{}", "b".repeat(121));
        let pattern = format!("{}*", "!~/".repeat(85));
        let models: Vec<_> = (0..63)
            .map(|index| format!("'m{index}'"))
            .chain(["'*'".to_owned()])
            .collect();
        let input = format!(
            "[[organizations]]\nid = '{tenant_id}'\nroutes = ['messages', 'chat_completions']\n\
             [[organizations.teams]]\nid = '{tenant_id}'\nmodels = [{}]\n\
             [[organizations.teams.keys]]\nid = '{key_id}'\nsha256 = '0123456789abcdef{}'\n\
             expires_at = 1970-01-01T00:00:00Z\ndisabled = true\n\
             routes = ['messages']\nmodels = ['{pattern}', 'a']\n{}",
            models.join(", "),
            "0".repeat(48),
            key_toml("k", 1),
        );
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        let organization = &config.organizations()[0];
        assert_eq!(organization.id(), tenant_id);
        assert_eq!(
            organization.routes(),
            Some([RouteName::Messages, RouteName::ChatCompletions].as_slice())
        );
        let team = &organization.teams()[0];
        assert_eq!(team.id(), tenant_id);
        assert_eq!(team.models().unwrap().len(), 64);
        let [first, second] = team.keys() else {
            panic!("expected two keys");
        };
        assert_eq!(first.id(), key_id);
        assert_eq!(first.expires_at(), Some(SystemTime::UNIX_EPOCH));
        assert!(first.disabled());
        assert_eq!(first.routes(), Some([RouteName::Messages].as_slice()));
        assert_eq!(first.models().unwrap()[0], pattern);
        assert_eq!(second.id(), "k");
        assert!(!second.disabled());
        assert!(second.expires_at().is_none());
        assert!(second.routes().is_none() && second.models().is_none());

        // Teams and keys are optional, and the same team id may recur in
        // another organization.
        let input = "[[organizations]]\nid = 'a'\n[[organizations]]\nid = 'b'\n\
                     [[organizations.teams]]\nid = 'a'\n[[organizations]]\nid = 'c'\n\
                     [[organizations.teams]]\nid = 'a'";
        let config = Config::parse_file(Path::new("test.toml"), input).unwrap();
        assert_eq!(config.organizations().len(), 3);
        assert!(config.organizations()[0].teams().is_empty());
        assert!(config.organizations()[1].teams()[0].keys().is_empty());
    }

    #[test]
    fn tenancy_accepts_1000_entries_per_level_and_rejects_1001() {
        let organizations = |count: usize| {
            (0..count)
                .map(|index| format!("[[organizations]]\nid = 'o{index}'\n"))
                .collect::<String>()
        };
        let teams = |count: usize| {
            let teams: String = (0..count)
                .map(|index| format!("[[organizations.teams]]\nid = 't{index}'\n"))
                .collect();
            format!("[[organizations]]\nid = 'org'\n{teams}")
        };
        let keys = |count: usize| {
            tenancy(
                &(0..count)
                    .map(|index| key_toml(&format!("k{index}"), index))
                    .collect::<String>(),
            )
        };
        let config = Config::parse_file(Path::new("test.toml"), &organizations(1000)).unwrap();
        assert_eq!(config.organizations().len(), 1000);
        let config = Config::parse_file(Path::new("test.toml"), &teams(1000)).unwrap();
        assert_eq!(config.organizations()[0].teams().len(), 1000);
        let config = Config::parse_file(Path::new("test.toml"), &keys(1000)).unwrap();
        assert_eq!(config.organizations()[0].teams()[0].keys().len(), 1000);

        assert_invalid_entry(
            &organizations(1001),
            "organizations",
            "at most 1000 organizations",
            "o1000",
        );
        assert_invalid_entry(
            &teams(1001),
            "organizations[0].teams",
            "at most 1000 teams",
            "t1000",
        );
        assert_invalid_entry(
            &keys(1001),
            "organizations[0].teams[0].keys",
            "at most 1000 keys",
            "k1000",
        );
    }

    #[test]
    fn tenancy_ids_reject_invalid_lengths_and_characters_without_values() {
        let too_long_tenant = format!("id-sentinel{}", "a".repeat(54));
        let too_long_key = format!("id-sentinel{}", "a".repeat(118));
        let tenant_ids = [
            "",
            too_long_tenant.as_str(),
            "id-sentinel-Upper",
            "id-sentinel.dot",
            "id-sentinel space",
            "id-sentinel/slash",
            "id-sentinelé",
        ];
        for id in tenant_ids {
            let input = format!("[[organizations]]\nid = '{id}'");
            assert_invalid_entry(
                &input,
                "organizations[0].id",
                TENANT_ID_EXPECTED,
                "id-sentinel",
            );
            let input = format!(
                "[[organizations]]\nid = 'org'\n[[organizations.teams]]\nid = 'team'\n\
                 [[organizations.teams]]\nid = '{id}'"
            );
            assert_invalid_entry(
                &input,
                "organizations[0].teams[1].id",
                TENANT_ID_EXPECTED,
                "id-sentinel",
            );
        }
        for id in [
            "",
            too_long_key.as_str(),
            "id-sentinel-Upper",
            "id-sentinel space",
            "id-sentinel:colon",
            "id-sentinelé",
        ] {
            let input = tenancy(&format!("{}{}", key_toml("first", 1), key_toml(id, 2)));
            assert_invalid_entry(
                &input,
                "organizations[0].teams[0].keys[1].id",
                KEY_ID_EXPECTED,
                "id-sentinel",
            );
        }
    }

    #[test]
    fn tenancy_duplicates_report_the_later_entry_without_values() {
        let input = "[[organizations]]\nid = 'dup-sentinel'\n[[organizations]]\nid = 'other'\n\
                     [[organizations]]\nid = 'dup-sentinel'";
        assert_invalid_entry(
            input,
            "organizations[2].id",
            "an organization id unique among organizations",
            "dup-sentinel",
        );
        let input = "[[organizations]]\nid = 'org'\n[[organizations.teams]]\nid = 'dup-sentinel'\n\
                     [[organizations.teams]]\nid = 'dup-sentinel'";
        assert_invalid_entry(
            input,
            "organizations[0].teams[1].id",
            "a team id unique within its organization",
            "dup-sentinel",
        );

        // Key ids and hashes are unique across organizations and teams.
        let input = format!(
            "{}[[organizations]]\nid = 'other'\n[[organizations.teams]]\nid = 'team'\n{}",
            tenancy(&key_toml("dup-sentinel", 1)),
            key_toml("dup-sentinel", 2),
        );
        assert_invalid_entry(
            &input,
            "organizations[1].teams[0].keys[0].id",
            "a key id unique across the configuration",
            "dup-sentinel",
        );
        let input = format!(
            "{}[[organizations.teams]]\nid = 'other'\n{}{}",
            tenancy(&key_toml("first", 7)),
            key_toml("second", 8),
            key_toml("third", 7),
        );
        assert_invalid_entry(
            &input,
            "organizations[0].teams[1].keys[1].sha256",
            "a sha256 unique across the configuration",
            &hash(7),
        );
    }

    #[test]
    fn key_hashes_must_be_64_lowercase_hex_characters() {
        let sentinel = "feedface";
        for value in [
            String::new(),
            format!("{sentinel}{}", "0".repeat(55)),
            format!("{sentinel}{}", "0".repeat(57)),
            format!("{sentinel}{}", "A".repeat(56)),
            format!("{sentinel}{}g", "0".repeat(55)),
            format!("{sentinel}{} ", "0".repeat(55)),
        ] {
            let input = tenancy(&format!(
                "[[organizations.teams.keys]]\nid = 'k'\nsha256 = '{value}'"
            ));
            assert_invalid_entry(
                &input,
                "organizations[0].teams[0].keys[0].sha256",
                "64 lowercase hexadecimal characters",
                sentinel,
            );
        }
    }

    #[test]
    fn key_expiry_requires_an_offset_date_time_at_or_after_the_epoch() {
        for value in [
            "2031-04-05T06:07:08",
            "2031-04-05",
            "06:07:08",
            "1969-12-31T23:59:59Z",
            "1969-12-31T23:59:59.999999999Z",
            "1970-01-01T00:30:00+01:00",
            "1900-03-01T00:00:00Z",
        ] {
            let input = tenancy(&format!("{}expires_at = {value}", key_toml("k", 1)));
            assert_invalid_entry(
                &input,
                "organizations[0].teams[0].keys[0].expires_at",
                OFFSET_DATE_TIME_EXPECTED,
                value,
            );
        }
        // Not TOML date-times, or a time with an offset (invalid TOML).
        for value in ["'2031-04-05T06:07:08Z'", "1", "true", "06:07:08Z"] {
            let input = tenancy(&format!("{}expires_at = {value}", key_toml("k", 1)));
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{value}");
            assert_omits_value(&error, "2031");
        }
    }

    #[test]
    fn offset_date_times_convert_to_unix_time() {
        for (value, expected) in [
            ("1970-01-01T00:00:00Z", (0, 0)),
            ("1970-01-01T01:00:00+01:00", (0, 0)),
            ("1969-12-31T23:00:00-01:00", (0, 0)),
            ("2000-02-29T12:00:00Z", (951_825_600, 0)),
            // A leap day with a negative offset crosses into March in UTC.
            ("2024-02-29T23:30:00-02:00", (1_709_256_600, 0)),
            ("2026-12-10T08:15:30+05:45", (1_796_869_830, 0)),
            ("2027-03-01T00:00:00Z", (1_803_859_200, 0)),
            ("2038-01-19T03:14:08.25Z", (2_147_483_648, 250_000_000)),
            ("2038-01-19 03:14:08Z", (2_147_483_648, 0)),
            ("9999-12-31T23:59:59Z", (253_402_300_799, 0)),
        ] {
            let datetime: toml::value::Datetime = value.parse().unwrap();
            assert_eq!(
                unix_seconds(offset_datetime_to_system_time(datetime)),
                expected,
                "{value}"
            );
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(1900, 3, 1), -25_508);
        assert_eq!(
            days_from_civil(2000, 3, 1) - days_from_civil(2000, 2, 28),
            2
        );
        assert_eq!(
            days_from_civil(2100, 3, 1) - days_from_civil(2100, 2, 28),
            1
        );
    }

    #[test]
    fn routes_allowlists_are_validated_at_every_level() {
        for (level_path, prefix, suffix) in tenancy_levels() {
            for (routes, path, expected) in [
                ("[]", "routes", "1 to 2 routes"),
                (
                    "['messages', 'chat_completions', 'messages']",
                    "routes",
                    "1 to 2 routes",
                ),
                (
                    "['messages', 'route-sentinel']",
                    "routes[1]",
                    "chat_completions or messages",
                ),
                (
                    "['messages', 'Messages']",
                    "routes[1]",
                    "chat_completions or messages",
                ),
                ("['messages', 'messages']", "routes[1]", "a unique route"),
            ] {
                let input = format!("{prefix}routes = {routes}\n{suffix}");
                assert_invalid_entry(
                    &input,
                    &format!("{level_path}.{path}"),
                    expected,
                    "route-sentinel",
                );
            }
            let input = format!("{prefix}routes = 'route-sentinel'\n{suffix}");
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "route-sentinel");
        }
    }

    #[test]
    fn model_allowlists_are_validated_at_every_level() {
        let too_many: Vec<_> = (0..65).map(|index| format!("'m{index}'")).collect();
        let too_many = format!("[{}]", too_many.join(", "));
        let oversized = format!("['pattern-sentinel{}']", "x".repeat(241));
        for (level_path, prefix, suffix) in tenancy_levels() {
            for (models, path, expected) in [
                ("[]", "models", "1 to 64 model patterns"),
                (too_many.as_str(), "models", "1 to 64 model patterns"),
                ("['ok', '']", "models[1]", PATTERN_EXPECTED),
                ("['ok', '*pattern-sentinel']", "models[1]", PATTERN_EXPECTED),
                (
                    "['ok', 'pattern-sentinel*a']",
                    "models[1]",
                    PATTERN_EXPECTED,
                ),
                (
                    "['ok', 'pattern-sentinel**']",
                    "models[1]",
                    PATTERN_EXPECTED,
                ),
                (
                    "['ok', 'pattern-sentinel x']",
                    "models[1]",
                    PATTERN_EXPECTED,
                ),
                ("['ok', 'pattern-sentinelé']", "models[1]", PATTERN_EXPECTED),
                (oversized.as_str(), "models[0]", PATTERN_EXPECTED),
                (
                    "['pattern-sentinel*', 'pattern-sentinel*']",
                    "models[1]",
                    "a unique model pattern",
                ),
            ] {
                let input = format!("{prefix}models = {models}\n{suffix}");
                assert_invalid_entry(
                    &input,
                    &format!("{level_path}.{path}"),
                    expected,
                    "pattern-sentinel",
                );
            }
        }
    }

    const PATTERN_EXPECTED: &str =
        "1 to 256 visible ASCII characters with '*' only as the last character";

    /// Each tenancy level's path, the TOML up to its fields, and the rest.
    fn tenancy_levels() -> [(&'static str, String, String); 3] {
        [
            (
                "organizations[0]",
                "[[organizations]]\nid = 'org'\n".to_owned(),
                String::new(),
            ),
            (
                "organizations[0].teams[0]",
                "[[organizations]]\nid = 'org'\n[[organizations.teams]]\nid = 'team'\n".to_owned(),
                String::new(),
            ),
            (
                "organizations[0].teams[0].keys[0]",
                tenancy(&key_toml("k", 1)),
                String::new(),
            ),
        ]
    }

    #[test]
    fn tenancy_rejects_unknown_fields_and_missing_fields_at_every_level() {
        for (_, prefix, _) in tenancy_levels() {
            let input = format!("{prefix}extra = 'toml-sentinel'");
            let deserialize_error = toml::from_str::<FileConfig>(&input).unwrap_err();
            assert!(deserialize_error.message().contains("unknown field"));
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "toml-sentinel");
        }
        for input in [
            "[[organizations]]\nname = 'toml-sentinel'".to_owned(),
            "[[organizations]]\nid = 'org'\n[[organizations.teams]]".to_owned(),
            tenancy("[[organizations.teams.keys]]\nid = 'toml-sentinel'"),
            tenancy(&format!(
                "[[organizations.teams.keys]]\nsha256 = '{}'",
                hash(1)
            )),
            tenancy(&format!("{}disabled = 'toml-sentinel'", key_toml("k", 1))),
            "[organizations]\nid = 'toml-sentinel'".to_owned(),
        ] {
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
        }
    }

    #[test]
    fn provider_enablement_accepts_virtual_keys_in_place_of_static_keys() {
        use ProviderEnablement::{Disabled, Enabled};

        let openai = ("NARADA_OPENAI_API_KEY", "openai-key-placeholder");
        let gateway = ("NARADA_GATEWAY_API_KEYS", "gateway-key-placeholder");
        let no_anthropic = Disabled {
            missing_settings: "NARADA_ANTHROPIC_API_KEY",
        };
        let disabled_key = tenancy(&format!("{}disabled = true", key_toml("k", 1)));
        let expired_key = tenancy(&format!(
            "{}expires_at = 1970-01-01T00:00:00Z",
            key_toml("k", 1)
        ));
        for keys in [tenancy(&key_toml("k", 1)), disabled_key, expired_key] {
            for pairs in [[openai].as_slice(), [openai, gateway].as_slice()] {
                let config = load_file("virtual-enablement", &keys, env_from(pairs)).unwrap();
                assert_eq!(config.openai_enablement(), Enabled);
                assert_eq!(config.anthropic_enablement(), no_anthropic);
            }
            let config = load_file("virtual-no-provider", &keys, no_env).unwrap();
            assert_eq!(
                config.openai_enablement(),
                Disabled {
                    missing_settings: "NARADA_OPENAI_API_KEY"
                }
            );
            assert_eq!(config.anthropic_enablement(), no_anthropic);
        }

        // Organizations and teams without keys do not enable providers.
        let no_keys = "[[organizations]]\nid = 'org'\n[[organizations.teams]]\nid = 'team'";
        let config = load_file("virtual-no-keys", no_keys, env_from(&[openai])).unwrap();
        assert_eq!(
            config.openai_enablement(),
            Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS"
            }
        );
        let config = load_file("virtual-no-keys-env", no_keys, no_env).unwrap();
        assert_eq!(
            config.anthropic_enablement(),
            Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS, NARADA_ANTHROPIC_API_KEY"
            }
        );
    }

    #[test]
    fn config_debug_omits_key_hashes() {
        let config = Config::parse_file(
            Path::new("test.toml"),
            &tenancy(&key_toml("key-id", 0xfeed)),
        )
        .unwrap();
        for debug in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(debug.contains("key-id"));
            assert!(!debug.contains("feed"));
        }
    }

    fn metering_values(config: &Config) -> (Option<&Path>, u64, u32, usize) {
        (
            config.metering.usage_log_path(),
            config.metering.usage_log_max_bytes(),
            config.metering.usage_log_max_files(),
            config.metering.usage_queue_capacity(),
        )
    }

    #[test]
    fn metering_defaults_file_settings_and_environment_overrides() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(metering_values(&defaults), (None, 104_857_600, 5, 10_000));
        assert!(defaults.pricing().is_empty());

        let input = "[metering]\nusage_log_path = 'usage-placeholder.jsonl'\n\
                     usage_log_max_bytes = 2097152\nusage_log_max_files = 7\n\
                     usage_queue_capacity = 64";
        let from_file = load_file("metering-settings", input, no_env).unwrap();
        assert_eq!(
            metering_values(&from_file),
            (Some(Path::new("usage-placeholder.jsonl")), 2_097_152, 7, 64)
        );

        let partial = load_file(
            "metering-partial",
            "[metering]\nusage_log_max_files = 9",
            no_env,
        )
        .unwrap();
        assert_eq!(metering_values(&partial), (None, 104_857_600, 9, 10_000));

        let overridden = load_file(
            "metering-override",
            input,
            env_from(&[
                ("NARADA_METERING_USAGE_LOG_PATH", "/override/usage.jsonl"),
                ("NARADA_METERING_USAGE_LOG_MAX_BYTES", "3145728"),
                ("NARADA_METERING_USAGE_LOG_MAX_FILES", "11"),
                ("NARADA_METERING_USAGE_QUEUE_CAPACITY", "128"),
            ]),
        )
        .unwrap();
        assert_eq!(
            metering_values(&overridden),
            (Some(Path::new("/override/usage.jsonl")), 3_145_728, 11, 128)
        );

        // An empty environment value disables a file path from TOML.
        let unset = load_file(
            "metering-unset-path",
            input,
            env_from(&[("NARADA_METERING_USAGE_LOG_PATH", "")]),
        )
        .unwrap();
        assert_eq!(metering_values(&unset), (None, 2_097_152, 7, 64));
    }

    #[test]
    fn metering_example_path_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# usage_log_path");
        let config = load_file("metering-example", &input, no_env).unwrap();
        assert_eq!(
            metering_values(&config),
            (
                Some(Path::new("/var/lib/narada/usage.jsonl")),
                104_857_600,
                5,
                10_000
            )
        );
        assert!(config.pricing().is_empty());
    }

    #[test]
    fn metering_accepts_inclusive_bounds_from_toml_and_environment() {
        for (bytes, files, capacity) in [
            (1_048_576_u64, 1_u32, 1_usize),
            (10_737_418_240, 100, 1_000_000),
        ] {
            let input = format!(
                "[metering]\nusage_log_max_bytes = {bytes}\nusage_log_max_files = {files}\n\
                 usage_queue_capacity = {capacity}"
            );
            let from_file = load_file("metering-bounds", &input, no_env).unwrap();
            let overridden = load_file(
                "metering-bounds-override",
                "[metering]\nusage_log_max_bytes = 0\nusage_log_max_files = 0\n\
                 usage_queue_capacity = 0",
                env_from(&[
                    ("NARADA_METERING_USAGE_LOG_MAX_BYTES", &bytes.to_string()),
                    ("NARADA_METERING_USAGE_LOG_MAX_FILES", &files.to_string()),
                    (
                        "NARADA_METERING_USAGE_QUEUE_CAPACITY",
                        &capacity.to_string(),
                    ),
                ]),
            )
            .unwrap();
            for config in [from_file, overridden] {
                assert_eq!(metering_values(&config), (None, bytes, files, capacity));
            }
        }
    }

    #[test]
    fn metering_rejects_out_of_range_and_malformed_settings_without_values() {
        for (field, env, range, below, above) in [
            (
                "usage_log_max_bytes",
                "NARADA_METERING_USAGE_LOG_MAX_BYTES",
                "1048576 and 10737418240",
                "1048575",
                "10737418241",
            ),
            (
                "usage_log_max_files",
                "NARADA_METERING_USAGE_LOG_MAX_FILES",
                "1 and 100",
                "0",
                "101",
            ),
            (
                "usage_queue_capacity",
                "NARADA_METERING_USAGE_QUEUE_CAPACITY",
                "1 and 1000000",
                "0",
                "1000001",
            ),
        ] {
            for invalid in [below, above] {
                let input = format!("[metering]\n{field} = {invalid}");
                let errors = [
                    load_file("metering-invalid-bounds", &input, no_env).unwrap_err(),
                    Config::load_with_env(None, env_from(&[(env, invalid)])).unwrap_err(),
                ];
                for error in errors {
                    assert!(matches!(error, ConfigError::InvalidSetting(_)));
                    assert_eq!(
                        error.to_string(),
                        format!("invalid configuration: metering.{field} must be between {range}")
                    );
                    if invalid != "0" {
                        assert_omits_value(&error, invalid);
                    }
                }
            }
            let expected = format!(
                "invalid value for {env}; expected an integer from {}",
                range.replace(" and ", " to ")
            );
            for malformed in ["", "-1", "1.5", " 4", "metering-value-placeholder"] {
                let error = Config::load_with_env(None, env_from(&[(env, malformed)])).unwrap_err();
                assert!(matches!(error, ConfigError::InvalidEnv { name, .. } if name == env));
                assert_eq!(error.to_string(), expected);
                if !malformed.is_empty() {
                    assert_omits_value(&error, malformed);
                }
            }
            let input = format!("[metering]\n{field} = 'toml-sentinel'");
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }));
            assert_omits_value(&error, "toml-sentinel");
        }

        let error = load_file(
            "metering-empty-path",
            "[metering]\nusage_log_path = ''",
            no_env,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: metering.usage_log_path must be a nonempty file path"
        );
        for input in [
            "[metering]\nusage_log_path = 12345678",
            "[metering]\nextra = 'toml-sentinel'",
            "[metering]\nusage_log_path = 'toml-sentinel'\nusage_log_path = 'toml-sentinel'",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "12345678");
        }
    }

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

    /// A valid pricing entry; append fields to override or extend it.
    fn price_toml(provider: &str, model: &str, effective_from: &str) -> String {
        format!(
            "[[pricing]]\nprovider = '{provider}'\nmodel = '{model}'\n\
             effective_from = {effective_from}\ninput_per_million = '1'\n\
             output_per_million = '2'\n"
        )
    }

    #[test]
    fn pricing_example_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# [[pricing]]");
        let config = load_file("pricing-example", &input, no_env).unwrap();
        let [entry] = config.pricing() else {
            panic!("expected one pricing entry");
        };
        assert_eq!(entry.provider(), DeploymentProvider::OpenAi);
        assert_eq!(entry.model(), "gpt-5-mini*");
        assert_eq!(
            unix_seconds(Some(entry.effective_from())),
            (1_767_225_600, 0)
        );
        assert_eq!(entry.input(), 250_000);
        assert_eq!(entry.output(), 2_000_000);
        // Cache prices default to the input price.
        assert_eq!(entry.cache_read(), 250_000);
        assert_eq!(entry.cache_write(), 250_000);
        assert!(config.models().is_empty());
        assert!(config.organizations().is_empty());

        let input = uncomment_example_block_levels("# [[pricing]]", 2);
        let config = load_file("pricing-example-cache", &input, no_env).unwrap();
        let [entry] = config.pricing() else {
            panic!("expected one pricing entry");
        };
        assert_eq!(entry.input(), 250_000);
        assert_eq!(entry.output(), 2_000_000);
        assert_eq!(entry.cache_read(), 25_000);
        assert_eq!(entry.cache_write(), 312_500);
    }

    #[test]
    fn pricing_accepts_inclusive_bounds_and_keeps_file_order() {
        let longest_model = format!("{}*", "!~/".repeat(85));
        let input = format!(
            "{}cache_read_per_million = '0'\ncache_write_per_million = '1000000'\n{}{}",
            price_toml("anthropic", &longest_model, "1970-01-01T00:00:00Z"),
            price_toml("openai", "*", "9999-12-31T23:59:59.5-01:00"),
            price_toml("openai", "x", "2026-01-01T00:00:00Z")
                .replace("'1'", "'0'")
                .replace("'2'", "'1000000'"),
        );
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        let [first, second, third] = config.pricing() else {
            panic!("expected three pricing entries");
        };
        assert_eq!(first.provider(), DeploymentProvider::Anthropic);
        assert_eq!(first.model(), longest_model);
        assert_eq!(first.effective_from(), SystemTime::UNIX_EPOCH);
        assert_eq!(
            (
                first.input(),
                first.output(),
                first.cache_read(),
                first.cache_write()
            ),
            (1_000_000, 2_000_000, 0, 1_000_000_000_000)
        );
        assert_eq!(second.provider(), DeploymentProvider::OpenAi);
        assert_eq!(second.model(), "*");
        assert_eq!(
            unix_seconds(Some(second.effective_from())),
            (253_402_304_399, 500_000_000)
        );
        assert_eq!(third.model(), "x");
        assert_eq!(
            (
                third.input(),
                third.output(),
                third.cache_read(),
                third.cache_write()
            ),
            (0, 1_000_000_000_000, 0, 0)
        );
    }

    #[test]
    fn pricing_accepts_10000_entries_and_rejects_10001() {
        let entries = |count: usize| {
            (0..count)
                .map(|index| price_toml("openai", &format!("m{index}"), "2026-01-01T00:00:00Z"))
                .collect::<String>()
        };
        let config = Config::parse_file(Path::new("test.toml"), &entries(10_000)).unwrap();
        assert_eq!(config.pricing().len(), 10_000);
        assert_invalid_entry(
            &entries(10_001),
            "pricing",
            "at most 10000 pricing entries",
            "m10000",
        );
    }

    #[test]
    fn pricing_errors_report_the_indexed_field_without_values() {
        let first = price_toml("openai", "first", "2026-01-01T00:00:00Z");
        let second = |provider: &str, model: &str, effective_from: &str| {
            format!("{first}{}", price_toml(provider, model, effective_from))
        };
        let input = second("provider-sentinel", "m", "2026-01-01T00:00:00Z");
        assert_invalid_entry(
            &input,
            "pricing[1].provider",
            "openai or anthropic",
            "provider-sentinel",
        );
        let input = second("OpenAI", "model-sentinel", "2026-01-01T00:00:00Z");
        assert_invalid_entry(
            &input,
            "pricing[1].provider",
            "openai or anthropic",
            "OpenAI",
        );

        let oversized = format!("model-sentinel{}", "x".repeat(243));
        for model in [
            "",
            oversized.as_str(),
            "model-sentinel space",
            "model-sentinel*middle*",
            "*model-sentinel",
            "model-sentinel**",
            "model-sentinelé",
        ] {
            let input = second("openai", model, "2026-01-01T00:00:00Z");
            assert_invalid_entry(
                &input,
                "pricing[1].model",
                PATTERN_EXPECTED,
                "model-sentinel",
            );
        }
        for value in [
            "2031-04-05T06:07:08",
            "2031-04-05",
            "06:07:08",
            "1969-12-31T23:59:59Z",
            "1970-01-01T00:30:00+01:00",
            "1900-03-01T00:00:00Z",
        ] {
            let input = second("openai", "m", value);
            assert_invalid_entry(
                &input,
                "pricing[1].effective_from",
                OFFSET_DATE_TIME_EXPECTED,
                value,
            );
        }

        for field in [
            "input_per_million",
            "output_per_million",
            "cache_read_per_million",
            "cache_write_per_million",
        ] {
            for value in [
                "7777.",
                ".7777",
                "-7777",
                "+7777",
                "7777e1",
                " 7777",
                "7777.1234567",
                "7777777",
            ] {
                let entry = price_toml("openai", "m", "2026-01-01T00:00:00Z");
                let entry = match field {
                    "input_per_million" => entry.replace("input_per_million = '1'", ""),
                    "output_per_million" => entry.replace("output_per_million = '2'", ""),
                    _ => entry,
                };
                let input = format!("{first}{entry}{field} = '{value}'\n");
                assert_invalid_entry(
                    &input,
                    &format!("pricing[1].{field}"),
                    PRICE_EXPECTED,
                    "7777",
                );
            }
        }
    }

    #[test]
    fn pricing_duplicates_report_the_later_entry_without_values() {
        let input = format!(
            "{}{}{}",
            price_toml("openai", "dup-sentinel", "2026-01-01T00:00:00Z"),
            price_toml("openai", "other", "2026-01-01T00:00:00Z"),
            // The same instant written with another offset.
            price_toml("openai", "dup-sentinel", "2026-01-01T05:30:00+05:30"),
        );
        assert_invalid_entry(
            &input,
            "pricing[2]",
            "a unique provider, model, and effective_from",
            "dup-sentinel",
        );

        // Entries that differ in any one key field are distinct.
        let input = format!(
            "{}{}{}{}",
            price_toml("openai", "m", "2026-01-01T00:00:00Z"),
            price_toml("anthropic", "m", "2026-01-01T00:00:00Z"),
            price_toml("openai", "m*", "2026-01-01T00:00:00Z"),
            price_toml("openai", "m", "2026-01-01T00:00:00.000000001Z"),
        );
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        assert_eq!(config.pricing().len(), 4);
    }

    #[test]
    fn pricing_rejects_unknown_missing_and_mistyped_fields_without_values() {
        let entry = price_toml("openai", "m", "2026-01-01T00:00:00Z");
        let mut inputs = vec![
            format!("{entry}extra = 'toml-sentinel'"),
            format!("{entry}currency = 'toml-sentinel'"),
            format!("{entry}cache_read_per_million = 12345678"),
            format!("{entry}cache_write_per_million = 1.5"),
            entry.replace("input_per_million = '1'", "input_per_million = 12345678"),
            entry.replace("2026-01-01T00:00:00Z", "'2026-01-01T00:00:00Z'"),
            entry.replace("2026-01-01T00:00:00Z", "12345678"),
            "[pricing]\nprovider = 'toml-sentinel'".to_owned(),
        ];
        for field in [
            "provider = 'openai'",
            "model = 'm'",
            "effective_from = 2026-01-01T00:00:00Z",
            "input_per_million = '1'",
            "output_per_million = '2'",
        ] {
            inputs.push(entry.replace(field, "") + "note = 'toml-sentinel'");
            inputs.push(entry.replace(field, ""));
        }
        for input in inputs {
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "12345678");
        }
        let deserialize_error =
            toml::from_str::<FileConfig>(&format!("{entry}extra = 'toml-sentinel'")).unwrap_err();
        assert!(deserialize_error.message().contains("unknown field"));
    }

    #[test]
    fn limits_default_output_tokens_loads_overrides_and_validates() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(defaults.limits.default_output_tokens(), 4096);
        assert_eq!(Config::default().limits.default_output_tokens(), 4096);

        let input = "[limits]\ndefault_output_tokens = 2048";
        let from_file = load_file("limits-settings", input, no_env).unwrap();
        assert_eq!(from_file.limits.default_output_tokens(), 2048);

        for bound in ["1", "1000000"] {
            let from_file = load_file(
                "limits-bounds",
                &format!("[limits]\ndefault_output_tokens = {bound}"),
                no_env,
            )
            .unwrap();
            let overridden = load_file(
                "limits-override",
                input,
                env_from(&[("NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS", bound)]),
            )
            .unwrap();
            for config in [from_file, overridden] {
                assert_eq!(
                    config.limits.default_output_tokens(),
                    bound.parse::<u32>().unwrap()
                );
            }
        }

        for out_of_range in ["0", "1000001"] {
            let input = format!("[limits]\ndefault_output_tokens = {out_of_range}");
            let errors = [
                load_file("limits-invalid-bounds", &input, no_env).unwrap_err(),
                Config::load_with_env(
                    None,
                    env_from(&[("NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS", out_of_range)]),
                )
                .unwrap_err(),
            ];
            for error in errors {
                assert!(matches!(error, ConfigError::InvalidSetting(_)));
                assert_eq!(
                    error.to_string(),
                    "invalid configuration: limits.default_output_tokens must be between 1 and 1000000"
                );
                if out_of_range != "0" {
                    assert_omits_value(&error, out_of_range);
                }
            }
        }

        for malformed in ["", "-1", "1.5", " 4096", "limits-placeholder", "4294967296"] {
            let error = Config::load_with_env(
                None,
                env_from(&[("NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS", malformed)]),
            )
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                "invalid value for NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS; expected an integer from 1 to 1000000"
            );
            if !malformed.is_empty() {
                assert_omits_value(&error, malformed);
            }
        }

        for input in [
            "[limits]\nextra = 'toml-sentinel'",
            "[limits]\ndefault_output_tokens = 'toml-sentinel'",
            "[limits]\ndefault_output_tokens = -12345678",
            "limits = 'toml-sentinel'",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "12345678");
        }
    }

    /// Each tenancy level's path, its limits table header, and the TOML
    /// before the header.
    fn limits_levels() -> [(&'static str, String, String); 3] {
        let tables = [
            "[organizations.limits]",
            "[organizations.teams.limits]",
            "[organizations.teams.keys.limits]",
        ];
        let [organization, team, key] = tenancy_levels();
        [organization, team, key]
            .into_iter()
            .zip(tables)
            .map(|((path, prefix, _), table)| (path, prefix, format!("{table}\n")))
            .collect::<Vec<_>>()
            .try_into()
            .unwrap()
    }

    /// The limits of the deepest level in `config` that `path` names.
    fn level_limits(config: &Config, path: &str) -> Limits {
        let organization = &config.organizations()[0];
        match path {
            "organizations[0]" => organization.limits(),
            "organizations[0].teams[0]" => organization.teams()[0].limits(),
            _ => organization.teams()[0].keys()[0].limits(),
        }
    }

    #[test]
    fn limits_tables_are_optional_at_every_level() {
        for (path, prefix, _) in limits_levels() {
            let config = Config::parse_file(Path::new("test.toml"), &prefix).unwrap();
            assert!(level_limits(&config, path).is_empty(), "{path}");
        }
        for (path, prefix, table) in limits_levels() {
            let config =
                Config::parse_file(Path::new("test.toml"), &format!("{prefix}{table}")).unwrap();
            assert_eq!(level_limits(&config, path), Limits::default(), "{path}");
        }
    }

    #[test]
    fn limits_accept_inclusive_bounds_and_default_periods_at_every_level() {
        for (path, prefix, table) in limits_levels() {
            let input = format!(
                "{prefix}{table}requests_per_minute = 1\ntokens_per_minute = 1\n\
                 max_concurrent_requests = 1\nbudget_usd = '0.000001'\ntoken_quota = 1\n"
            );
            let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
            assert_eq!(
                level_limits(&config, path),
                Limits {
                    requests_per_minute: Some(1),
                    tokens_per_minute: Some(1),
                    max_concurrent_requests: Some(1),
                    budget: Some((1_000_000, Period::Monthly)),
                    token_quota: Some((1, Period::Monthly)),
                },
                "{path}"
            );

            let input = format!(
                "{prefix}{table}requests_per_minute = 1000000\ntokens_per_minute = 1000000000\n\
                 max_concurrent_requests = 100000\nbudget_usd = '1000000000'\n\
                 budget_period = 'total'\ntoken_quota = 1000000000000\n\
                 token_quota_period = 'daily'\n"
            );
            let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
            assert_eq!(
                level_limits(&config, path),
                Limits {
                    requests_per_minute: Some(1_000_000),
                    tokens_per_minute: Some(1_000_000_000),
                    max_concurrent_requests: Some(100_000),
                    budget: Some((1_000_000_000_000_000_000_000, Period::Total)),
                    token_quota: Some((1_000_000_000_000, Period::Daily)),
                },
                "{path}"
            );
        }

        for (value, period) in [
            ("daily", Period::Daily),
            ("monthly", Period::Monthly),
            ("total", Period::Total),
        ] {
            let input = format!(
                "[[organizations]]\nid = 'org'\n[organizations.limits]\nbudget_usd = '1'\n\
                 budget_period = '{value}'\ntoken_quota = 5\ntoken_quota_period = '{value}'\n"
            );
            let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
            let limits = config.organizations()[0].limits();
            assert_eq!(limits.budget, Some((1_000_000_000_000, period)));
            assert_eq!(limits.token_quota, Some((5, period)));
        }
    }

    #[test]
    fn limits_reject_out_of_range_integers_with_the_path_and_without_values() {
        for (path, prefix, table) in limits_levels() {
            for (field, expected, above) in [
                (
                    "requests_per_minute",
                    "an integer from 1 to 1000000",
                    "1000001",
                ),
                (
                    "tokens_per_minute",
                    "an integer from 1 to 1000000000",
                    "1000000001",
                ),
                (
                    "max_concurrent_requests",
                    "an integer from 1 to 100000",
                    "100001",
                ),
                (
                    "token_quota",
                    "an integer from 1 to 1000000000000",
                    "1000000000001",
                ),
            ] {
                for value in ["0", "-7777", above, "9223372036854775807"] {
                    let input = format!("{prefix}{table}{field} = {value}\n");
                    assert_invalid_entry(
                        &input,
                        &format!("{path}.limits.{field}"),
                        expected,
                        if value == "0" { "=" } else { value },
                    );
                }
            }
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
    fn limits_reject_invalid_budgets_and_periods_with_the_path_and_without_values() {
        for (path, prefix, table) in limits_levels() {
            for value in [
                "0",
                "0.000000",
                "7777.",
                ".7777",
                "-7777",
                "+7777",
                "7777e1",
                " 7777",
                "7777.1234567",
                "1000000000.000001",
                "7777777777",
                "budget-sentinel",
            ] {
                let input = format!("{prefix}{table}budget_usd = '{value}'\n");
                let sentinel = match value {
                    "0" | "0.000000" => "'",
                    "budget-sentinel" => value,
                    "1000000000.000001" => "000001",
                    _ => "7777",
                };
                assert_invalid_entry(
                    &input,
                    &format!("{path}.limits.budget_usd"),
                    BUDGET_EXPECTED,
                    sentinel,
                );
            }

            for (period, amount) in [
                ("budget_period", "budget_usd = '1'\n"),
                ("token_quota_period", "token_quota = 1\n"),
            ] {
                for value in ["weekly", "Daily", "", "period-sentinel"] {
                    let input = format!("{prefix}{table}{amount}{period} = '{value}'\n");
                    assert_invalid_entry(
                        &input,
                        &format!("{path}.limits.{period}"),
                        PERIOD_EXPECTED,
                        if value.is_empty() { "''" } else { value },
                    );
                }
            }

            // A period requires its amount, even when the period is valid.
            for (period, expected, other) in [
                (
                    "budget_period",
                    "budget_period only alongside budget_usd",
                    "token_quota = 1\n",
                ),
                (
                    "token_quota_period",
                    "token_quota_period only alongside token_quota",
                    "budget_usd = '1'\n",
                ),
            ] {
                for value in ["total", "period-sentinel"] {
                    let input = format!("{prefix}{table}{other}{period} = '{value}'\n");
                    assert_invalid_entry(
                        &input,
                        &format!("{path}.limits.{period}"),
                        expected,
                        value,
                    );
                }
            }
        }
    }

    #[test]
    fn limits_reject_unknown_fields_and_wrong_types_without_values() {
        for (_, prefix, table) in limits_levels() {
            let unknown = format!("{prefix}{table}extra = 'toml-sentinel'\n");
            let deserialize_error = toml::from_str::<FileConfig>(&unknown).unwrap_err();
            assert!(deserialize_error.message().contains("unknown field"));
            let mut inputs = vec![
                unknown,
                format!("{prefix}{table}requests_per_hour = 12345678\n"),
                format!("{prefix}{table}budget_usd = 12345678\n"),
                format!("{prefix}{table}budget_usd = 1234.5678\n"),
                format!("{prefix}{table}budget_period = 12345678\n"),
                format!("{prefix}{table}token_quota_period = ['toml-sentinel']\n"),
                format!("{prefix}limits = 'toml-sentinel'\n"),
                format!("{prefix}[[{}]]\n", &table[1..table.len() - 2]),
            ];
            for field in [
                "requests_per_minute",
                "tokens_per_minute",
                "max_concurrent_requests",
                "token_quota",
            ] {
                inputs.push(format!("{prefix}{table}{field} = 'toml-sentinel'\n"));
                inputs.push(format!("{prefix}{table}{field} = 1234.5678\n"));
                inputs.push(format!("{prefix}{table}{field} = 99999999999999999999\n"));
            }
            for input in inputs {
                let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
                assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
                assert_omits_value(&error, "toml-sentinel");
                assert_omits_value(&error, "12345678");
                assert_omits_value(&error, "1234.5678");
                assert_omits_value(&error, "99999999999999999999");
            }
        }
    }

    #[test]
    fn limits_errors_name_the_indexed_level() {
        let input = "[[organizations]]\nid = 'a'\n[[organizations]]\nid = 'b'\n\
                     [[organizations.teams]]\nid = 't0'\n[[organizations.teams]]\nid = 't1'\n\
                     [organizations.teams.limits]\nbudget_usd = '0'\n";
        assert_invalid_entry(
            input,
            "organizations[1].teams[1].limits.budget_usd",
            BUDGET_EXPECTED,
            "'0'",
        );
        let input = format!(
            "{}{}[organizations.teams.keys.limits]\nmax_concurrent_requests = 100001\n",
            tenancy(&key_toml("k0", 1)),
            key_toml("k1", 2)
        );
        assert_invalid_entry(
            &input,
            "organizations[0].teams[0].keys[1].limits.max_concurrent_requests",
            "an integer from 1 to 100000",
            "100001",
        );
    }

    #[test]
    fn config_debug_includes_key_limits_without_hashes() {
        let input = format!(
            "{}[organizations.teams.keys.limits]\nrequests_per_minute = 42\n",
            tenancy(&key_toml("key-id", 0xfeed))
        );
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        let debug = format!("{config:?}");
        assert!(debug.contains("requests_per_minute: Some(42)"));
        assert!(!debug.contains("feed"));
    }
}
