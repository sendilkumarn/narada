use std::{
    collections::HashSet,
    env::{self, VarError},
    fmt, fs, io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use axum::http::Uri;
use serde::{
    Deserialize,
    de::{DeserializeOwned, value::StrDeserializer},
};
use thiserror::Error;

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
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    models: Vec<ModelConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileConfig {
    server: ServerConfig,
    logging: LoggingConfig,
    providers: ProvidersConfig,
    translation: TranslationConfig,
    routing: RoutingConfig,
    models: Vec<FileModelConfig>,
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
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn breaker_failure_threshold(&self) -> u32 {
        self.breaker_failure_threshold
    }

    #[allow(dead_code)] // Wired into the inference routes in a later commit.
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

#[allow(dead_code)] // Wired into the inference routes in a later commit.
#[derive(Debug)]
pub(crate) struct ModelConfig {
    name: String,
    deployments: Vec<DeploymentConfig>,
}

#[allow(dead_code)] // Wired into the inference routes in a later commit.
impl ModelConfig {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn deployments(&self) -> &[DeploymentConfig] {
        &self.deployments
    }
}

#[allow(dead_code)] // Wired into the inference routes in a later commit.
#[derive(Debug)]
pub(crate) struct DeploymentConfig {
    provider: DeploymentProvider,
    model: String,
    priority: u8,
    weight: u16,
}

#[allow(dead_code)] // Wired into the inference routes in a later commit.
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
            return Err(ConfigError::InvalidModel {
                path: format!("models[{index}].name"),
                expected: "1 to 128 characters from A-Z, a-z, 0-9, '.', '_', ':', or '-'",
            });
        }
        if !seen.insert(self.name.clone()) {
            return Err(ConfigError::InvalidModel {
                path: format!("models[{index}].name"),
                expected: "a unique model alias name",
            });
        }
        if !(1..=16).contains(&self.deployments.len()) {
            return Err(ConfigError::InvalidModel {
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
        let invalid = |field, expected| ConfigError::InvalidModel {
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

    fn enablement(&self, gateway: &GatewayConfig) -> ProviderEnablement {
        let missing_settings = match (gateway.api_keys.is_empty(), self.api_key().is_none()) {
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
    #[error("invalid {path}; expected {expected}")]
    InvalidModel {
        path: String,
        expected: &'static str,
    },
}

impl Config {
    #[allow(dead_code)] // Wired into the inference routes in a later commit.
    pub(crate) fn models(&self) -> &[ModelConfig] {
        &self.models
    }

    pub(crate) fn openai_enablement(&self) -> ProviderEnablement {
        self.providers.openai.enablement(&self.gateway)
    }

    pub(crate) fn anthropic_enablement(&self) -> ProviderEnablement {
        self.providers.anthropic.enablement(&self.gateway)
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

        config.server.validate()?;
        config.providers.openai.validate()?;
        config.providers.anthropic.validate()?;
        config.translation.validate()?;
        config.routing.validate()?;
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
        Ok(Self {
            server: file.server,
            logging: file.logging,
            providers: file.providers,
            translation: file.translation,
            routing: file.routing,
            models,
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
        assert!(example.models().is_empty());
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
        ];
        let mut commented_names: Vec<_> = commented.iter().map(|(name, _)| *name).collect();
        let mut expected = [secret_names.as_slice(), default_names.as_slice()].concat();
        commented_names.sort_unstable();
        expected.sort_unstable();
        assert_eq!(commented_names, expected);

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
        let input = fs::read_to_string(example_path()).unwrap();
        let alias_start = input.find("# [[models]]").unwrap();
        let (settings, alias) = input.split_at(alias_start);
        let uncommented = alias
            .lines()
            .filter_map(|line| line.strip_prefix("# "))
            .collect::<Vec<_>>()
            .join("\n");
        let input = format!("{settings}{uncommented}\n");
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
            assert_invalid_model(&input, "models[1].name", expected, "alias-sentinel");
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
            assert_invalid_model(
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
            assert_invalid_model(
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
        assert_invalid_model(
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
            assert_invalid_model(
                &input,
                &format!("models[0].deployments[1].{field}"),
                expected,
                &sentinel,
            );
        }
    }

    fn assert_invalid_model(input: &str, path: &str, expected: &str, sentinel: &str) {
        let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
        assert!(
            matches!(&error, ConfigError::InvalidModel { path: reported, .. } if reported == path)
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
}
