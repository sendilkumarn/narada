mod custom;

pub(crate) use custom::CustomProviderConfig;
mod plugins;

#[cfg(any(test, feature = "wasm"))]
pub(crate) use plugins::FailurePolicy;
pub(crate) use plugins::PluginConfig;

use std::{
    collections::{BTreeMap, HashSet},
    env::{self, VarError},
    fmt, fs, io, mem,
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

use crate::{
    access::keys::{self, Digest},
    catalog::{
        Catalog,
        spec::{CatalogSpec, ModelSpec, OrganizationSpec, PricingSpec},
        validate::{TENANT_ID_EXPECTED, valid_tenancy_id},
    },
    providers::{capabilities::Provider, registry::Registry},
    webhooks::{self, FileWebhook, WebhookConfig},
};

const MAX_SHUTDOWN_SECONDS: u64 = 86_400;
const MAX_HEADER_READ_TIMEOUT_SECONDS: u64 = 300;
const MAX_REQUEST_BODY_TIMEOUT_SECONDS: u64 = 3_600;
const MAX_CONNECTIONS: usize = 1_000_000;

/// A secret string whose debug representation redacts its contents.
#[derive(Clone)]
pub(crate) struct Secret(String);

impl Secret {
    pub(crate) fn new(value: String) -> Self {
        Self(value)
    }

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
    pub(crate) cache: CacheConfig,
    pub(crate) metering: MeteringConfig,
    pub(crate) limits: LimitsConfig,
    storage: StorageConfig,
    cluster: ClusterConfig,
    admin: AdminConfig,
    pub(crate) telemetry: TelemetryConfig,
    catalog: Catalog,
    /// `[[webhooks]]`, each with its secret from the environment.
    pub(crate) webhooks: Vec<WebhookConfig>,
    /// WebAssembly plugins, in the order they run.
    pub(crate) plugins: Vec<PluginConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileConfig {
    server: ServerConfig,
    logging: LoggingConfig,
    providers: ProvidersConfig,
    translation: TranslationConfig,
    routing: RoutingConfig,
    cache: CacheConfig,
    metering: MeteringConfig,
    limits: LimitsConfig,
    storage: StorageConfig,
    cluster: ClusterConfig,
    admin: FileAdminConfig,
    telemetry: TelemetryConfig,
    models: Vec<ModelSpec>,
    organizations: Vec<OrganizationSpec>,
    pricing: Vec<PricingSpec>,
    webhooks: Vec<FileWebhook>,
    plugins: Vec<plugins::PluginSpec>,
}

const CACHE_MAX_ENTRIES_RANGE: std::ops::RangeInclusive<usize> = 1..=100_000;
const CACHE_MAX_ENTRY_BYTES_RANGE: std::ops::RangeInclusive<usize> = 1_024..=4_194_304;
const CACHE_TTL_SECONDS_RANGE: std::ops::RangeInclusive<u64> = 1..=86_400;

/// Opt-in bounded in-memory deterministic response cache (`[cache]`).
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CacheConfig {
    enabled: bool,
    max_entries: usize,
    max_entry_bytes: usize,
    ttl_seconds: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_entries: 1024,
            max_entry_bytes: 65_536,
            ttl_seconds: 300,
        }
    }
}

impl CacheConfig {
    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn settings(&self) -> crate::cache::CacheSettings {
        crate::cache::CacheSettings {
            max_entries: self.max_entries,
            max_entry_bytes: self.max_entry_bytes,
            ttl: Duration::from_secs(self.ttl_seconds),
        }
    }

    fn apply_env_overrides(
        &mut self,
        lookup: &impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        apply_override(
            &mut self.enabled,
            lookup,
            "NARADA_CACHE_ENABLED",
            "true or false",
            str::parse,
        )?;
        apply_override(
            &mut self.max_entries,
            lookup,
            "NARADA_CACHE_MAX_ENTRIES",
            "an integer from 1 to 100000",
            str::parse,
        )?;
        apply_override(
            &mut self.max_entry_bytes,
            lookup,
            "NARADA_CACHE_MAX_ENTRY_BYTES",
            "an integer from 1024 to 4194304",
            str::parse,
        )?;
        apply_override(
            &mut self.ttl_seconds,
            lookup,
            "NARADA_CACHE_TTL_SECONDS",
            "an integer from 1 to 86400",
            str::parse,
        )?;
        Ok(())
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if !CACHE_MAX_ENTRIES_RANGE.contains(&self.max_entries) {
            return Err(ConfigError::InvalidSetting(
                "cache.max_entries must be between 1 and 100000",
            ));
        }
        if !CACHE_MAX_ENTRY_BYTES_RANGE.contains(&self.max_entry_bytes) {
            return Err(ConfigError::InvalidSetting(
                "cache.max_entry_bytes must be between 1024 and 4194304",
            ));
        }
        if !CACHE_TTL_SECONDS_RANGE.contains(&self.ttl_seconds) {
            return Err(ConfigError::InvalidSetting(
                "cache.ttl_seconds must be between 1 and 86400",
            ));
        }
        Ok(())
    }
}

const USAGE_RETENTION_DAYS_RANGE: std::ops::RangeInclusive<u32> = 1..=36_500;

const OTLP_ENDPOINT_MAX_BYTES: usize = 2048;
const OTLP_HEADERS_MAX: usize = 32;
const OTLP_HEADERS_MAX_BYTES: usize = 8192;
const SERVICE_NAME_MAX_BYTES: usize = 128;
const OTLP_ENDPOINT_EXPECTED: &str =
    "an http or https URL without credentials, query, or fragment, or empty to disable export";
const OTLP_HEADERS_EXPECTED: &str =
    "comma-separated name=value pairs with valid HTTP header names and visible ASCII values";

/// OpenTelemetry trace export (`[telemetry]`), off unless an endpoint is set.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TelemetryConfig {
    otlp_endpoint: Option<String>,
    #[serde(deserialize_with = "deserialize_secret")]
    otlp_headers: Option<Secret>,
    service_name: String,
    sample_ratio: f64,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            otlp_endpoint: None,
            otlp_headers: None,
            service_name: "narada".to_owned(),
            sample_ratio: 1.0,
        }
    }
}

impl TelemetryConfig {
    /// The OTLP/HTTP traces endpoint; `None` disables export.
    pub(crate) fn otlp_endpoint(&self) -> Option<&str> {
        self.otlp_endpoint.as_deref()
    }

    /// The headers sent with each export. Values are secret.
    pub(crate) fn otlp_headers(&self) -> Vec<(String, String)> {
        self.otlp_headers
            .as_ref()
            .and_then(|headers| parse_otlp_headers(headers.expose()).ok())
            .unwrap_or_default()
    }

    pub(crate) fn service_name(&self) -> &str {
        &self.service_name
    }

    /// The sampling probability of root spans.
    pub(crate) fn sample_ratio(&self) -> f64 {
        self.sample_ratio
    }

    /// Export to `endpoint` with `headers` (`name=value,…`).
    #[cfg(test)]
    pub(crate) fn exporting(endpoint: &str, headers: &str) -> Self {
        Self {
            otlp_endpoint: Some(endpoint.to_owned()),
            otlp_headers: Some(Secret::new(headers.to_owned())),
            ..Self::default()
        }
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        // An empty value unsets the endpoint or headers from the file.
        apply_override(
            &mut self.otlp_endpoint,
            &lookup,
            "NARADA_TELEMETRY_OTLP_ENDPOINT",
            OTLP_ENDPOINT_EXPECTED,
            |value| {
                if value.is_empty() {
                    Ok(None)
                } else if valid_otlp_endpoint(value) {
                    Ok(Some(value.to_owned()))
                } else {
                    Err(())
                }
            },
        )?;
        apply_override(
            &mut self.otlp_headers,
            &lookup,
            "NARADA_TELEMETRY_OTLP_HEADERS",
            OTLP_HEADERS_EXPECTED,
            |value| {
                if value.is_empty() {
                    Ok(None)
                } else {
                    parse_otlp_headers(value).map(|_| Some(Secret::new(value.to_owned())))
                }
            },
        )?;
        apply_override(
            &mut self.service_name,
            &lookup,
            "NARADA_TELEMETRY_SERVICE_NAME",
            "1 to 128 visible ASCII characters",
            |value| {
                valid_service_name(value)
                    .then(|| value.to_owned())
                    .ok_or(())
            },
        )?;
        apply_override(
            &mut self.sample_ratio,
            &lookup,
            "NARADA_TELEMETRY_SAMPLE_RATIO",
            "a decimal from 0.0 to 1.0",
            |value| {
                value
                    .parse::<f64>()
                    .ok()
                    .filter(|ratio| (0.0..=1.0).contains(ratio))
                    .ok_or(())
            },
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        for (valid, message) in [
            (
                self.otlp_endpoint
                    .as_deref()
                    .is_none_or(valid_otlp_endpoint),
                "telemetry.otlp_endpoint must be an http or https URL without credentials, \
                 query, or fragment",
            ),
            (
                self.otlp_headers
                    .as_ref()
                    .is_none_or(|headers| parse_otlp_headers(headers.expose()).is_ok()),
                "telemetry.otlp_headers must be comma-separated name=value pairs with valid \
                 HTTP header names and visible ASCII values",
            ),
            (
                valid_service_name(&self.service_name),
                "telemetry.service_name must be 1 to 128 visible ASCII characters",
            ),
            (
                (0.0..=1.0).contains(&self.sample_ratio),
                "telemetry.sample_ratio must be between 0.0 and 1.0",
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(message));
            }
        }
        Ok(())
    }
}

fn deserialize_secret<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Secret>, D::Error> {
    Option::<String>::deserialize(deserializer).map(|value| value.map(Secret::new))
}

fn valid_otlp_endpoint(value: &str) -> bool {
    value.len() <= OTLP_ENDPOINT_MAX_BYTES && valid_provider_base_url(value)
}

fn valid_service_name(value: &str) -> bool {
    (1..=SERVICE_NAME_MAX_BYTES).contains(&value.len())
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

/// Parses `name=value` pairs separated by commas. Names must be valid
/// header names; values nonempty visible ASCII (inner spaces allowed).
fn parse_otlp_headers(value: &str) -> Result<Vec<(String, String)>, ()> {
    if value.len() > OTLP_HEADERS_MAX_BYTES {
        return Err(());
    }
    let headers: Vec<_> = value
        .split(',')
        .map(|pair| {
            let (name, value) = pair.split_once('=').ok_or(())?;
            let (name, value) = (name.trim(), value.trim());
            let valid_name = axum::http::HeaderName::from_bytes(name.as_bytes()).is_ok();
            let valid_value = !value.is_empty()
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() || byte == b' ');
            if valid_name && valid_value {
                Ok((name.to_ascii_lowercase(), value.to_owned()))
            } else {
                Err(())
            }
        })
        .collect::<Result<_, _>>()?;
    if headers.len() > OTLP_HEADERS_MAX {
        return Err(());
    }
    Ok(headers)
}

/// The environment variable holding the PostgreSQL URL. It carries
/// credentials, so it is read only from the environment and never shown.
pub(crate) const POSTGRES_URL_ENV: &str = "NARADA_STORAGE_POSTGRES_URL";
const POSTGRES_POOL_SIZE_RANGE: std::ops::RangeInclusive<usize> = 1..=1024;
const POSTGRES_CONNECT_TIMEOUT_RANGE: std::ops::RangeInclusive<u64> = 1..=300;

/// How connections to PostgreSQL use TLS (`storage.postgres_tls`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum PostgresTls {
    /// Plain TCP.
    Disable,
    /// Encrypted; the server's certificate is not verified.
    Require,
    /// Encrypted; the certificate and host name are verified against the
    /// platform roots.
    #[default]
    VerifyFull,
}

/// Which database holds the catalog, usage, and audit log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StorageBackend {
    Sqlite,
    Postgres,
}

/// Optional storage (`[storage]`): a SQLite file or a PostgreSQL database.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct StorageConfig {
    sqlite_path: Option<PathBuf>,
    usage_retention_days: Option<u32>,
    usage_queue_capacity: usize,
    postgres_tls: PostgresTls,
    postgres_pool_size: usize,
    postgres_connect_timeout_seconds: u64,
    /// Read only from [`POSTGRES_URL_ENV`].
    #[serde(skip)]
    postgres_url: Option<Secret>,
    /// A `postgres_url` key in the file, which is refused; its value is
    /// never kept.
    #[serde(rename = "postgres_url")]
    postgres_url_in_file: Option<serde::de::IgnoredAny>,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            sqlite_path: None,
            usage_retention_days: None,
            usage_queue_capacity: 10_000,
            postgres_tls: PostgresTls::default(),
            postgres_pool_size: 16,
            postgres_connect_timeout_seconds: 5,
            postgres_url: None,
            postgres_url_in_file: None,
        }
    }
}

impl StorageConfig {
    /// The database file; `None` disables SQLite storage.
    pub(crate) fn sqlite_path(&self) -> Option<&Path> {
        self.sqlite_path.as_deref()
    }

    /// The PostgreSQL URL; `None` disables PostgreSQL. Secret.
    pub(crate) fn postgres_url(&self) -> Option<&Secret> {
        self.postgres_url.as_ref()
    }

    pub(crate) fn postgres_tls(&self) -> PostgresTls {
        self.postgres_tls
    }

    pub(crate) fn postgres_pool_size(&self) -> usize {
        self.postgres_pool_size
    }

    pub(crate) fn postgres_connect_timeout(&self) -> Duration {
        Duration::from_secs(self.postgres_connect_timeout_seconds)
    }

    /// The configured backend; `None` disables storage.
    pub(crate) fn backend(&self) -> Option<StorageBackend> {
        if self.postgres_url.is_some() {
            Some(StorageBackend::Postgres)
        } else if self.sqlite_path.is_some() {
            Some(StorageBackend::Sqlite)
        } else {
            None
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.backend().is_some()
    }

    /// Days of usage events kept; `None` keeps all usage.
    pub(crate) fn usage_retention_days(&self) -> Option<u32> {
        self.usage_retention_days
    }

    /// The capacity of the queue of usage events awaiting the database.
    pub(crate) fn usage_queue_capacity(&self) -> usize {
        self.usage_queue_capacity
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        // An empty value unsets a setting from the file.
        apply_override(
            &mut self.sqlite_path,
            &lookup,
            "NARADA_STORAGE_SQLITE_PATH",
            "a file path, or empty to disable storage",
            |value| Ok::<_, std::convert::Infallible>((!value.is_empty()).then(|| value.into())),
        )?;
        apply_override(
            &mut self.usage_retention_days,
            &lookup,
            "NARADA_STORAGE_USAGE_RETENTION_DAYS",
            "an integer from 1 to 36500, or empty to keep all usage",
            |value| {
                if value.is_empty() {
                    Ok(None)
                } else {
                    value.parse().map(Some)
                }
            },
        )?;
        apply_override(
            &mut self.usage_queue_capacity,
            &lookup,
            "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
            "an integer from 1 to 1000000",
            str::parse,
        )?;
        apply_override(
            &mut self.postgres_url,
            &lookup,
            POSTGRES_URL_ENV,
            "a postgres:// or postgresql:// URL with a host and a user, or empty to disable \
             PostgreSQL",
            parse_postgres_url,
        )?;
        apply_override(
            &mut self.postgres_tls,
            &lookup,
            "NARADA_STORAGE_POSTGRES_TLS",
            "disable, require, or verify-full",
            parse_enum,
        )?;
        apply_override(
            &mut self.postgres_pool_size,
            &lookup,
            "NARADA_STORAGE_POSTGRES_POOL_SIZE",
            "an integer from 1 to 1024",
            str::parse,
        )?;
        apply_override(
            &mut self.postgres_connect_timeout_seconds,
            &lookup,
            "NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS",
            "an integer from 1 to 300",
            str::parse,
        )
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.postgres_url_in_file.is_some() {
            return Err(ConfigError::InvalidSetting(
                "storage.postgres_url is not accepted in the configuration file because it \
                 holds credentials; set NARADA_STORAGE_POSTGRES_URL instead",
            ));
        }
        if self.postgres_url.is_some() && self.sqlite_path.is_some() {
            return Err(ConfigError::InvalidSetting(
                "NARADA_STORAGE_POSTGRES_URL and storage.sqlite_path are mutually exclusive; \
                 set only one",
            ));
        }
        for (valid, message) in [
            (
                self.sqlite_path
                    .as_ref()
                    .is_none_or(|path| !path.as_os_str().is_empty()),
                "storage.sqlite_path must be a nonempty file path",
            ),
            (
                self.usage_retention_days
                    .is_none_or(|days| USAGE_RETENTION_DAYS_RANGE.contains(&days)),
                "storage.usage_retention_days must be between 1 and 36500",
            ),
            (
                USAGE_QUEUE_CAPACITY_RANGE.contains(&self.usage_queue_capacity),
                "storage.usage_queue_capacity must be between 1 and 1000000",
            ),
            (
                POSTGRES_POOL_SIZE_RANGE.contains(&self.postgres_pool_size),
                "storage.postgres_pool_size must be between 1 and 1024",
            ),
            (
                POSTGRES_CONNECT_TIMEOUT_RANGE.contains(&self.postgres_connect_timeout_seconds),
                "storage.postgres_connect_timeout_seconds must be between 1 and 300",
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(message));
            }
        }
        Ok(())
    }
}

/// Parses the PostgreSQL URL. Errors carry nothing of the value.
fn parse_postgres_url(value: &str) -> Result<Option<Secret>, ()> {
    if value.is_empty() {
        return Ok(None);
    }
    if !(value.starts_with("postgres://") || value.starts_with("postgresql://")) {
        return Err(());
    }
    let parsed: tokio_postgres::Config = value.parse().map_err(|_| ())?;
    if parsed.get_hosts().is_empty() || parsed.get_user().is_none() {
        return Err(());
    }
    Ok(Some(Secret::new(value.to_owned())))
}

const HEARTBEAT_SECONDS_RANGE: std::ops::RangeInclusive<u64> = 1..=60;
const MAX_NODE_TTL_SECONDS: u64 = 600;
const CATALOG_POLL_SECONDS_RANGE: std::ops::RangeInclusive<u64> = 1..=3600;
const LEASE_FRACTION_RANGE: std::ops::RangeInclusive<f64> = 0.001..=1.0;
const FLUSH_MILLIS_RANGE: std::ops::RangeInclusive<u64> = 50..=60_000;
const NODE_ID_MAX_CHARS: usize = 64;

/// Cluster settings (`[cluster]`), accepted only with PostgreSQL. Every
/// field is optional so that setting any of them without PostgreSQL can be
/// refused; accessors return the defaults.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ClusterConfig {
    node_id: Option<String>,
    heartbeat_seconds: Option<u64>,
    node_ttl_seconds: Option<u64>,
    catalog_poll_seconds: Option<u64>,
    lease_fraction: Option<f64>,
    flush_millis: Option<u64>,
}

impl ClusterConfig {
    /// The configured node id; `None` means one is generated per process.
    pub(crate) fn node_id(&self) -> Option<&str> {
        self.node_id.as_deref()
    }

    pub(crate) fn heartbeat(&self) -> Duration {
        Duration::from_secs(self.heartbeat_seconds.unwrap_or(5))
    }

    /// How long a node stays live after its last heartbeat.
    pub(crate) fn node_ttl(&self) -> Duration {
        Duration::from_secs(self.node_ttl_seconds.unwrap_or(20))
    }

    pub(crate) fn catalog_poll(&self) -> Duration {
        Duration::from_secs(self.catalog_poll_seconds.unwrap_or(10))
    }

    /// The share of a limit a node claims at a time (0.001–1.0).
    pub(crate) fn lease_fraction(&self) -> f64 {
        self.lease_fraction.unwrap_or(0.05)
    }

    /// The interval between flushes of settled spend and holds.
    pub(crate) fn flush_interval(&self) -> Duration {
        Duration::from_millis(self.flush_millis.unwrap_or(1_000))
    }

    fn is_set(&self) -> bool {
        self.node_id.is_some()
            || self.heartbeat_seconds.is_some()
            || self.node_ttl_seconds.is_some()
            || self.catalog_poll_seconds.is_some()
            || self.lease_fraction.is_some()
            || self.flush_millis.is_some()
    }

    fn apply_env_overrides(
        &mut self,
        lookup: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<(), ConfigError> {
        fn optional<T: std::str::FromStr>(value: &str) -> Result<Option<T>, T::Err> {
            if value.is_empty() {
                Ok(None)
            } else {
                value.parse().map(Some)
            }
        }
        apply_override(
            &mut self.node_id,
            &lookup,
            "NARADA_CLUSTER_NODE_ID",
            "1 to 64 characters from a-z, 0-9, '-', or '_', or empty to generate one",
            |value| {
                Ok::<_, std::convert::Infallible>((!value.is_empty()).then(|| value.to_owned()))
            },
        )?;
        apply_override(
            &mut self.heartbeat_seconds,
            &lookup,
            "NARADA_CLUSTER_HEARTBEAT_SECONDS",
            "an integer from 1 to 60",
            optional,
        )?;
        apply_override(
            &mut self.node_ttl_seconds,
            &lookup,
            "NARADA_CLUSTER_NODE_TTL_SECONDS",
            "an integer from 3 times cluster.heartbeat_seconds to 600",
            optional,
        )?;
        apply_override(
            &mut self.catalog_poll_seconds,
            &lookup,
            "NARADA_CLUSTER_CATALOG_POLL_SECONDS",
            "an integer from 1 to 3600",
            optional,
        )?;
        apply_override(
            &mut self.lease_fraction,
            &lookup,
            "NARADA_CLUSTER_LEASE_FRACTION",
            "a decimal from 0.001 to 1.0",
            optional,
        )?;
        apply_override(
            &mut self.flush_millis,
            &lookup,
            "NARADA_CLUSTER_FLUSH_MILLIS",
            "an integer from 50 to 60000",
            optional,
        )
    }

    fn validate(&self, storage: &StorageConfig) -> Result<(), ConfigError> {
        if self.is_set() && storage.postgres_url.is_none() {
            return Err(ConfigError::InvalidSetting(
                "cluster settings require NARADA_STORAGE_POSTGRES_URL",
            ));
        }
        let heartbeat = self.heartbeat().as_secs();
        let ttl = self.node_ttl().as_secs();
        for (valid, message) in [
            (
                self.node_id
                    .as_deref()
                    .is_none_or(|id| valid_tenancy_id(id, NODE_ID_MAX_CHARS, false)),
                "cluster.node_id must be 1 to 64 characters from a-z, 0-9, '-', or '_'",
            ),
            (
                HEARTBEAT_SECONDS_RANGE.contains(&heartbeat),
                "cluster.heartbeat_seconds must be between 1 and 60",
            ),
            (
                ttl >= heartbeat.saturating_mul(3) && ttl <= MAX_NODE_TTL_SECONDS,
                "cluster.node_ttl_seconds must be at least 3 times cluster.heartbeat_seconds \
                 and at most 600",
            ),
            (
                CATALOG_POLL_SECONDS_RANGE.contains(&self.catalog_poll().as_secs()),
                "cluster.catalog_poll_seconds must be between 1 and 3600",
            ),
            (
                LEASE_FRACTION_RANGE.contains(&self.lease_fraction()),
                "cluster.lease_fraction must be between 0.001 and 1.0",
            ),
            (
                self.flush_millis
                    .is_none_or(|millis| FLUSH_MILLIS_RANGE.contains(&millis)),
                "cluster.flush_millis must be between 50 and 60000",
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidSetting(message));
            }
        }
        Ok(())
    }
}

const ADMIN_KEYS_ENV: &str = "NARADA_ADMIN_KEYS";
const ADMIN_KEYS_ENV_EXPECTED: &str = "comma-separated id:sha256 or id:sha256:role entries \
     with unique ids of 1 to 64 characters from a-z, 0-9, '-', or '_', unique sha256 values of \
     64 lowercase hexadecimal characters, and optional role 'admin' or 'read_only'";

/// Optional inbound TLS (and optional mTLS) settings for a listener.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TlsConfig {
    cert_path: Option<PathBuf>,
    key_path: Option<PathBuf>,
    client_ca_path: Option<PathBuf>,
}

impl TlsConfig {
    pub(crate) fn is_enabled(&self) -> bool {
        self.cert_path.is_some() && self.key_path.is_some()
    }

    pub(crate) fn cert_path(&self) -> Option<&Path> {
        self.cert_path.as_deref()
    }

    pub(crate) fn key_path(&self) -> Option<&Path> {
        self.key_path.as_deref()
    }

    pub(crate) fn client_ca_path(&self) -> Option<&Path> {
        self.client_ca_path.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn for_test(cert: PathBuf, key: PathBuf, client_ca: Option<PathBuf>) -> Self {
        Self {
            cert_path: Some(cert),
            key_path: Some(key),
            client_ca_path: client_ca,
        }
    }

    fn apply_env_overrides(
        &mut self,
        lookup: &impl Fn(&str) -> Result<String, VarError>,
        cert_env: &'static str,
        key_env: &'static str,
        ca_env: &'static str,
    ) -> Result<(), ConfigError> {
        let parse_path = |value: &str| {
            let trimmed = value.trim();
            if trimmed.is_empty() || trimmed.bytes().any(|b| b == 0) {
                Err(())
            } else {
                Ok(Some(PathBuf::from(trimmed)))
            }
        };
        apply_override(
            &mut self.cert_path,
            lookup,
            cert_env,
            "a non-empty file path",
            parse_path,
        )?;
        apply_override(
            &mut self.key_path,
            lookup,
            key_env,
            "a non-empty file path",
            parse_path,
        )?;
        apply_override(
            &mut self.client_ca_path,
            lookup,
            ca_env,
            "a non-empty file path",
            parse_path,
        )?;
        Ok(())
    }

    fn validate(&self, prefix: &str) -> Result<(), ConfigError> {
        let valid_path = |p: &Path| {
            let s = p.to_str();
            s.is_some_and(|s| !s.trim().is_empty() && !s.bytes().any(|b| b == 0))
        };
        for (field, path) in [
            ("cert_path", &self.cert_path),
            ("key_path", &self.key_path),
            ("client_ca_path", &self.client_ca_path),
        ] {
            if let Some(p) = path
                && !valid_path(p)
            {
                return Err(ConfigError::InvalidEntry {
                    path: format!("{prefix}.tls.{field}"),
                    expected: "a non-empty file path",
                });
            }
        }
        match (&self.cert_path, &self.key_path, &self.client_ca_path) {
            (Some(_), None, _) => Err(ConfigError::InvalidEntry {
                path: format!("{prefix}.tls.key_path"),
                expected: "set alongside cert_path",
            }),
            (None, Some(_), _) => Err(ConfigError::InvalidEntry {
                path: format!("{prefix}.tls.cert_path"),
                expected: "set alongside key_path",
            }),
            (None, None, Some(_)) => Err(ConfigError::InvalidEntry {
                path: format!("{prefix}.tls.client_ca_path"),
                expected: "only alongside cert_path and key_path",
            }),
            _ => Ok(()),
        }
    }
}

/// The admin listener and its keys (`[admin]`).
#[derive(Debug)]
pub(crate) struct AdminConfig {
    host: IpAddr,
    port: u16,
    keys: Vec<AdminKey>,
    /// Whether `NARADA_ADMIN_KEYS` set the keys, for naming it in errors.
    keys_from_env: bool,
    /// Whether `/metrics` is served without an admin key.
    metrics_public: bool,
    tls: TlsConfig,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 9090,
            keys: Vec::new(),
            keys_from_env: false,
            metrics_public: false,
            tls: TlsConfig::default(),
        }
    }
}

impl AdminConfig {
    pub(crate) fn address(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }

    /// The admin keys; the admin listener runs only when there is one.
    pub(crate) fn keys(&self) -> &[AdminKey] {
        &self.keys
    }

    /// Whether `/metrics` is served without an admin key.
    pub(crate) fn metrics_public(&self) -> bool {
        self.metrics_public
    }

    pub(crate) fn tls(&self) -> &TlsConfig {
        &self.tls
    }

    fn validate(&self, server: &ServerConfig) -> Result<(), ConfigError> {
        if self.port == 0 {
            return Err(ConfigError::InvalidSetting("admin.port must be nonzero"));
        }
        let overlapping_hosts =
            self.host == server.host || self.host.is_unspecified() || server.host.is_unspecified();
        if overlapping_hosts && self.port == server.port {
            return Err(ConfigError::InvalidSetting(
                "admin.port must differ from server.port when admin.host and server.host overlap",
            ));
        }
        self.tls.validate("admin")?;
        Ok(())
    }
}

/// Access level of an admin API key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AdminRole {
    /// Full read and write access to management endpoints, status, and metrics.
    #[default]
    Admin,
    /// Read-only (`GET`/`HEAD`) access to status, metrics, catalog, usage, and audit.
    ReadOnly,
}

impl AdminRole {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::ReadOnly => "read_only",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "admin" => Some(Self::Admin),
            "read_only" => Some(Self::ReadOnly),
            _ => None,
        }
    }
}

/// An admin key: its public id, role, and the SHA-256 digest of the key.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AdminKey {
    id: String,
    digest: Digest,
    role: AdminRole,
}

impl AdminKey {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn digest(&self) -> &Digest {
        &self.digest
    }

    pub(crate) fn role(&self) -> AdminRole {
        self.role
    }
}

impl fmt::Debug for AdminKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The hash is derived from key material, so debug output omits it.
        formatter
            .debug_struct("AdminKey")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("sha256", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileAdminConfig {
    host: IpAddr,
    port: u16,
    keys: Vec<FileAdminKey>,
    metrics_public: bool,
    tls: TlsConfig,
}

impl Default for FileAdminConfig {
    fn default() -> Self {
        let defaults = AdminConfig::default();
        Self {
            host: defaults.host,
            port: defaults.port,
            keys: Vec::new(),
            metrics_public: defaults.metrics_public,
            tls: TlsConfig::default(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileAdminKey {
    id: String,
    sha256: String,
    #[serde(default)]
    role: AdminRole,
}

impl fmt::Debug for FileAdminKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileAdminKey")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("sha256", &"<redacted>")
            .finish()
    }
}

impl FileAdminConfig {
    fn validate(self) -> Result<AdminConfig, ConfigError> {
        let mut seen = AdminKeySet::default();
        let keys = self
            .keys
            .into_iter()
            .enumerate()
            .map(|(index, key)| {
                let invalid = |field, expected| ConfigError::InvalidEntry {
                    path: format!("admin.keys[{index}].{field}"),
                    expected,
                };
                seen.insert(&key.id, &key.sha256, key.role)
                    .map_err(|error| match error {
                        AdminKeyError::InvalidId => invalid("id", TENANT_ID_EXPECTED),
                        AdminKeyError::DuplicateId => {
                            invalid("id", "an admin key id unique among admin keys")
                        }
                        AdminKeyError::InvalidSha256 => {
                            invalid("sha256", "64 lowercase hexadecimal characters")
                        }
                        AdminKeyError::DuplicateSha256 => {
                            invalid("sha256", "a sha256 unique among admin keys")
                        }
                        AdminKeyError::InvalidRole => invalid("role", "'admin' or 'read_only'"),
                    })
            })
            .collect::<Result<_, _>>()?;
        Ok(AdminConfig {
            host: self.host,
            port: self.port,
            keys,
            keys_from_env: false,
            metrics_public: self.metrics_public,
            tls: self.tls,
        })
    }
}

enum AdminKeyError {
    InvalidId,
    DuplicateId,
    InvalidSha256,
    DuplicateSha256,
    InvalidRole,
}

/// Validates admin keys in order, keeping their ids and hashes unique.
#[derive(Default)]
struct AdminKeySet {
    ids: HashSet<String>,
    digests: HashSet<Digest>,
}

impl AdminKeySet {
    fn insert(
        &mut self,
        id: &str,
        sha256: &str,
        role: AdminRole,
    ) -> Result<AdminKey, AdminKeyError> {
        if !valid_tenancy_id(id, 64, false) {
            return Err(AdminKeyError::InvalidId);
        }
        if !self.ids.insert(id.to_owned()) {
            return Err(AdminKeyError::DuplicateId);
        }
        let digest = keys::parse_hex(sha256).ok_or(AdminKeyError::InvalidSha256)?;
        if !self.digests.insert(digest) {
            return Err(AdminKeyError::DuplicateSha256);
        }
        Ok(AdminKey {
            id: id.to_owned(),
            digest,
            role,
        })
    }
}

/// Parses `NARADA_ADMIN_KEYS`: comma-separated `id:sha256` or `id:sha256:role` entries.
fn parse_admin_keys(value: &str) -> Result<Vec<AdminKey>, AdminKeyError> {
    let mut seen = AdminKeySet::default();
    value
        .split(',')
        .map(str::trim)
        .map(|entry| {
            let mut parts = entry.split(':');
            let id = parts.next().ok_or(AdminKeyError::InvalidId)?;
            let sha256 = parts.next().ok_or(AdminKeyError::InvalidId)?;
            let role = match (parts.next(), parts.next()) {
                (None, _) => AdminRole::Admin,
                (Some(role), None) => AdminRole::parse(role).ok_or(AdminKeyError::InvalidRole)?,
                (Some(_), Some(_)) => return Err(AdminKeyError::InvalidRole),
            };
            seen.insert(id, sha256, role)
        })
        .collect()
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
    /// Custom providers by name, in name order (Milestone 12).
    pub(crate) custom: BTreeMap<String, custom::CustomProviderConfig>,
}

impl Default for ProvidersConfig {
    fn default() -> Self {
        Self {
            openai: ProviderConfig::default(),
            anthropic: ProviderConfig {
                provider: BuiltIn::Anthropic,
                ..ProviderConfig::default()
            },
            custom: BTreeMap::new(),
        }
    }
}

/// A built-in provider's settings table.
#[derive(Clone, Copy, Debug, Default)]
enum BuiltIn {
    #[default]
    OpenAi,
    Anthropic,
}

impl BuiltIn {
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
    provider: BuiltIn,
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
            provider: BuiltIn::OpenAi,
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
            provider: BuiltIn::Anthropic,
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
            if !valid_https_or_loopback_base_url(base_url) {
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

    /// Gateway access is satisfied by static keys, by any configured virtual
    /// key, enabled or not, or by storage, where keys may be created later.
    fn enablement(
        &self,
        gateway: &GatewayConfig,
        has_virtual_keys_or_storage: bool,
    ) -> ProviderEnablement {
        let no_gateway_keys = gateway.api_keys.is_empty() && !has_virtual_keys_or_storage;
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
        uri.scheme_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"))
            && uri.authority().is_some_and(|authority| {
                !authority.as_str().contains('@') && !matches!(authority.host(), "" | "[]")
            })
            && uri.query().is_none()
            && !value.contains('#')
    })
}

/// Requires `https://`, or `http://` only for loopback hosts (`localhost`,
/// `127.0.0.0/8`, `::1`) so provider API keys are never sent over plaintext
/// HTTP to remote hosts.
fn valid_https_or_loopback_base_url(value: &str) -> bool {
    if !valid_provider_base_url(value) {
        return false;
    }
    let Ok(uri) = value.parse::<Uri>() else {
        return false;
    };
    match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("https") => true,
        Some(s) if s.eq_ignore_ascii_case("http") => uri.host().is_some_and(|host| {
            let host = host.trim_start_matches('[').trim_end_matches(']');
            host.eq_ignore_ascii_case("localhost")
                || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }),
        _ => false,
    }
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
    header_read_timeout_seconds: u64,
    request_body_timeout_seconds: u64,
    max_connections: usize,
    tls: TlsConfig,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 4000,
            shutdown_timeout_seconds: 30,
            max_request_body_bytes: 1_048_576,
            header_read_timeout_seconds: 30,
            request_body_timeout_seconds: 60,
            max_connections: 10_000,
            tls: TlsConfig::default(),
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

    /// The time a client has to send a request's headers, which also bounds
    /// an idle keep-alive connection.
    pub(crate) fn header_read_timeout(&self) -> Duration {
        Duration::from_secs(self.header_read_timeout_seconds)
    }

    /// The time a client has to send a request's body.
    pub(crate) fn request_body_timeout(&self) -> Duration {
        Duration::from_secs(self.request_body_timeout_seconds)
    }

    /// The connections each listener serves at once.
    pub(crate) fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub(crate) fn tls(&self) -> &TlsConfig {
        &self.tls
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
        if !(1..=MAX_HEADER_READ_TIMEOUT_SECONDS).contains(&self.header_read_timeout_seconds) {
            return Err(ConfigError::InvalidSetting(
                "server.header_read_timeout_seconds must be between 1 and 300",
            ));
        }
        if !(1..=MAX_REQUEST_BODY_TIMEOUT_SECONDS).contains(&self.request_body_timeout_seconds) {
            return Err(ConfigError::InvalidSetting(
                "server.request_body_timeout_seconds must be between 1 and 3600",
            ));
        }
        if !(1..=MAX_CONNECTIONS).contains(&self.max_connections) {
            return Err(ConfigError::InvalidSetting(
                "server.max_connections must be between 1 and 1000000",
            ));
        }
        self.tls.validate("server")?;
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
    /// An environment variable whose name depends on configuration, such
    /// as a webhook secret, is invalid. Never holds the value.
    #[error("invalid value for {name}; expected {expected}")]
    InvalidNamedEnv {
        name: String,
        expected: &'static str,
    },
    /// A required environment variable is not set.
    #[error("missing {name}; expected {expected}")]
    MissingEnv {
        name: String,
        expected: &'static str,
    },
    /// A secret was written in the file; it belongs in the environment.
    #[error("invalid {path}; secrets are not read from the file, set {name} in the environment")]
    EnvOnly { path: String, name: String },
}

impl Config {
    /// Storage settings (`[storage]`).
    pub(crate) fn storage(&self) -> &StorageConfig {
        &self.storage
    }

    /// Cluster settings (`[cluster]`); used only with PostgreSQL.
    pub(crate) fn cluster(&self) -> &ClusterConfig {
        &self.cluster
    }

    /// Admin listener settings and keys (`[admin]`).
    pub(crate) fn admin(&self) -> &AdminConfig {
        &self.admin
    }

    /// The catalog from the TOML `organizations`, `models`, and `pricing`.
    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Takes the TOML catalog, leaving an empty one.
    pub(crate) fn take_catalog(&mut self) -> Catalog {
        mem::take(&mut self.catalog)
    }

    fn gateway_access_without_static_keys(&self) -> bool {
        self.storage.is_enabled() || self.catalog.has_virtual_keys()
    }

    pub(crate) fn openai_enablement(&self) -> ProviderEnablement {
        self.providers
            .openai
            .enablement(&self.gateway, self.gateway_access_without_static_keys())
    }

    pub(crate) fn anthropic_enablement(&self) -> ProviderEnablement {
        self.providers
            .anthropic
            .enablement(&self.gateway, self.gateway_access_without_static_keys())
    }

    /// The enablement of a configured provider. A provider the
    /// configuration does not define is disabled.
    pub(crate) fn enablement(&self, provider: Provider) -> ProviderEnablement {
        match provider {
            Provider::OpenAi => self.openai_enablement(),
            Provider::Anthropic => self.anthropic_enablement(),
            _ => match self.providers.custom.get(provider.name()) {
                Some(custom) => custom.enablement(
                    provider.name(),
                    !self.gateway.api_keys.is_empty() || self.gateway_access_without_static_keys(),
                ),
                None => ProviderEnablement::Disabled {
                    missing_settings: "providers.custom",
                },
            },
        }
    }

    /// The built-in and custom providers this configuration defines.
    pub(crate) fn provider_registry(&self) -> Registry {
        custom::registry(&self.providers.custom)
    }

    /// The custom providers with their settings, in name order.
    pub(crate) fn custom_providers(
        &self,
    ) -> impl Iterator<Item = (Provider, &custom::CustomProviderConfig)> {
        let registry = self.provider_registry();
        self.providers
            .custom
            .iter()
            .filter_map(move |(name, settings)| Some((registry.get(name)?, settings)))
    }

    /// Checks the rules that apply only to `serve`, so that `narada db
    /// import` can load a file with both storage and a TOML catalog.
    ///
    /// # Errors
    /// Returns an error when an admin key hash equals a virtual key hash, or
    /// when storage is set and the TOML catalog is not empty. Messages never
    /// hold a value.
    pub(crate) fn check_serve(&self) -> Result<(), ConfigError> {
        let virtual_digests: HashSet<_> = self
            .catalog
            .keys()
            .map(|(_, _, key)| *key.digest())
            .collect();
        if let Some(index) = self
            .admin
            .keys
            .iter()
            .position(|key| virtual_digests.contains(&key.digest))
        {
            const EXPECTED: &str = "a sha256 different from every virtual key sha256";
            return Err(if self.admin.keys_from_env {
                ConfigError::InvalidEnv {
                    name: ADMIN_KEYS_ENV,
                    expected: EXPECTED,
                }
            } else {
                ConfigError::InvalidEntry {
                    path: format!("admin.keys[{index}].sha256"),
                    expected: EXPECTED,
                }
            });
        }
        if let Some(backend) = self.storage.backend() {
            let messages = match backend {
                StorageBackend::Sqlite => [
                    "organizations must be empty when storage.sqlite_path is set; \
                     copy them into the database with narada db import",
                    "models must be empty when storage.sqlite_path is set; \
                     copy them into the database with narada db import",
                    "pricing must be empty when storage.sqlite_path is set; \
                     copy it into the database with narada db import",
                ],
                StorageBackend::Postgres => [
                    "organizations must be empty when NARADA_STORAGE_POSTGRES_URL is set; \
                     copy them into the database with narada db import",
                    "models must be empty when NARADA_STORAGE_POSTGRES_URL is set; \
                     copy them into the database with narada db import",
                    "pricing must be empty when NARADA_STORAGE_POSTGRES_URL is set; \
                     copy it into the database with narada db import",
                ],
            };
            for (empty, message) in [
                self.catalog.organizations().is_empty(),
                self.catalog.models().is_empty(),
                self.catalog.pricing().is_empty(),
            ]
            .into_iter()
            .zip(messages)
            {
                if !empty {
                    return Err(ConfigError::InvalidSetting(message));
                }
            }
        }
        Ok(())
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
            &mut config.server.header_read_timeout_seconds,
            &lookup,
            "NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS",
            "an integer from 1 to 300",
            str::parse,
        )?;
        apply_override(
            &mut config.server.request_body_timeout_seconds,
            &lookup,
            "NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS",
            "an integer from 1 to 3600",
            str::parse,
        )?;
        apply_override(
            &mut config.server.max_connections,
            &lookup,
            "NARADA_SERVER_MAX_CONNECTIONS",
            "an integer from 1 to 1000000",
            str::parse,
        )?;
        config.server.tls.apply_env_overrides(
            &lookup,
            "NARADA_SERVER_TLS_CERT_PATH",
            "NARADA_SERVER_TLS_KEY_PATH",
            "NARADA_SERVER_TLS_CLIENT_CA_PATH",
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
        custom::load_credentials(&mut config.providers.custom, &lookup)?;
        config.translation.apply_env_overrides(&lookup)?;
        config.routing.apply_env_overrides(&lookup)?;
        config.cache.apply_env_overrides(&lookup)?;
        config.metering.apply_env_overrides(&lookup)?;
        config.limits.apply_env_overrides(&lookup)?;
        config.storage.apply_env_overrides(&lookup)?;
        webhooks::config::resolve(&mut config.webhooks, &lookup, config.storage.is_enabled())?;
        config.cluster.apply_env_overrides(&lookup)?;
        apply_override(
            &mut config.admin.host,
            &lookup,
            "NARADA_ADMIN_HOST",
            "an IPv4 or IPv6 address",
            str::parse,
        )?;
        apply_override(
            &mut config.admin.port,
            &lookup,
            "NARADA_ADMIN_PORT",
            "an integer from 1 to 65535",
            str::parse,
        )?;
        let keys_from_env = lookup(ADMIN_KEYS_ENV).is_ok();
        apply_override(
            &mut config.admin.keys,
            &lookup,
            ADMIN_KEYS_ENV,
            ADMIN_KEYS_ENV_EXPECTED,
            parse_admin_keys,
        )?;
        config.admin.keys_from_env |= keys_from_env;
        apply_override(
            &mut config.admin.metrics_public,
            &lookup,
            "NARADA_ADMIN_METRICS_PUBLIC",
            "true or false",
            str::parse,
        )?;
        config.admin.tls.apply_env_overrides(
            &lookup,
            "NARADA_ADMIN_TLS_CERT_PATH",
            "NARADA_ADMIN_TLS_KEY_PATH",
            "NARADA_ADMIN_TLS_CLIENT_CA_PATH",
        )?;
        config.telemetry.apply_env_overrides(&lookup)?;

        config.server.validate()?;
        config.providers.openai.validate()?;
        config.providers.anthropic.validate()?;
        config.translation.validate()?;
        config.routing.validate()?;
        config.cache.validate()?;
        config.metering.validate()?;
        config.limits.validate()?;
        config.storage.validate()?;
        config.cluster.validate(&config.storage)?;
        config.admin.validate(&config.server)?;
        config.telemetry.validate()?;
        Ok(config)
    }

    fn parse_file(path: &Path, input: &str) -> Result<Self, ConfigError> {
        let mut file: FileConfig = toml::from_str(input).map_err(|error| {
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

        let admin = file.admin.validate()?;
        // Deployments and prices may name the custom providers.
        custom::validate(&mut file.providers.custom)?;
        let webhooks = webhooks::config::from_file(file.webhooks)?;
        let plugins = plugins::validate(file.plugins)?;
        let catalog = Catalog::from_spec_with(
            CatalogSpec {
                organizations: file.organizations,
                models: file.models,
                pricing: file.pricing,
            },
            "",
            &custom::registry(&file.providers.custom),
        )?;
        Ok(Self {
            server: file.server,
            logging: file.logging,
            providers: file.providers,
            translation: file.translation,
            routing: file.routing,
            cache: file.cache,
            metering: file.metering,
            limits: file.limits,
            storage: file.storage,
            cluster: file.cluster,
            admin,
            telemetry: file.telemetry,
            catalog,
            webhooks,
            plugins,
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
    use std::time::SystemTime;

    use super::*;
    use crate::{
        catalog::{
            RouteName,
            validate::{
                BUDGET_EXPECTED, KEY_ID_EXPECTED, OFFSET_DATE_TIME_EXPECTED, PERIOD_EXPECTED,
                PRICE_EXPECTED,
            },
        },
        limits::{Limits, Period},
    };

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
        assert_eq!(
            server_connection_values(&config),
            (Duration::from_secs(30), Duration::from_secs(60), 10_000)
        );
        assert!(matches!(config.logging.level, LogLevel::Info));
        assert!(matches!(config.logging.format, LogFormat::Json));
    }

    fn server_connection_values(config: &Config) -> (Duration, Duration, usize) {
        (
            config.server.header_read_timeout(),
            config.server.request_body_timeout(),
            config.server.max_connections(),
        )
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
                "NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS" => "5",
                "NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS" => "7",
                "NARADA_SERVER_MAX_CONNECTIONS" => "9",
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
        assert_eq!(
            server_connection_values(&config),
            (Duration::from_secs(5), Duration::from_secs(7), 9)
        );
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
            ("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "0"),
            ("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "301"),
            ("NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS", "0"),
            ("NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS", "3601"),
            ("NARADA_SERVER_MAX_CONNECTIONS", "0"),
            ("NARADA_SERVER_MAX_CONNECTIONS", "1000001"),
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
            server_connection_values(&example),
            server_connection_values(&defaults)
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
        assert!(example.catalog().models().is_empty());
        assert!(example.catalog().pricing().is_empty());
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
            "NARADA_PROVIDER_GROQ_API_KEY",
            "NARADA_PROVIDER_GEMINI_API_KEY",
            "NARADA_PROVIDER_BEDROCK_ACCESS_KEY_ID",
            "NARADA_PROVIDER_BEDROCK_SECRET_ACCESS_KEY",
            "NARADA_PROVIDER_BEDROCK_SESSION_TOKEN",
            "NARADA_TELEMETRY_OTLP_HEADERS",
            "NARADA_WEBHOOK_BILLING_SECRET",
            "NARADA_STORAGE_POSTGRES_URL",
        ];
        // Custom-provider override examples (applied only when the matching
        // [providers.custom.<name>] table is configured in TOML).
        let custom_provider_override_names = [
            "NARADA_PROVIDER_OLLAMA_BASE_URL",
            "NARADA_PROVIDER_BEDROCK_REGION",
        ];
        let default_names = [
            "NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS",
            "NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS",
            "NARADA_SERVER_MAX_CONNECTIONS",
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
            "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
            "NARADA_STORAGE_POSTGRES_TLS",
            "NARADA_STORAGE_POSTGRES_POOL_SIZE",
            "NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS",
            "NARADA_ADMIN_HOST",
            "NARADA_ADMIN_PORT",
            "NARADA_ADMIN_METRICS_PUBLIC",
            "NARADA_TELEMETRY_SERVICE_NAME",
            "NARADA_TELEMETRY_SAMPLE_RATIO",
            "NARADA_CACHE_ENABLED",
            "NARADA_CACHE_MAX_ENTRIES",
            "NARADA_CACHE_MAX_ENTRY_BYTES",
            "NARADA_CACHE_TTL_SECONDS",
        ];
        let tls_names = [
            "NARADA_SERVER_TLS_CERT_PATH",
            "NARADA_SERVER_TLS_KEY_PATH",
            "NARADA_SERVER_TLS_CLIENT_CA_PATH",
            "NARADA_ADMIN_TLS_CERT_PATH",
            "NARADA_ADMIN_TLS_KEY_PATH",
            "NARADA_ADMIN_TLS_CLIENT_CA_PATH",
        ];
        let example_names = [
            "NARADA_METERING_USAGE_LOG_PATH",
            "NARADA_STORAGE_SQLITE_PATH",
            "NARADA_STORAGE_USAGE_RETENTION_DAYS",
            "NARADA_ADMIN_KEYS",
            "NARADA_TELEMETRY_OTLP_ENDPOINT",
        ];
        // Cluster settings need the PostgreSQL URL.
        let cluster_names = [
            "NARADA_CLUSTER_NODE_ID",
            "NARADA_CLUSTER_HEARTBEAT_SECONDS",
            "NARADA_CLUSTER_NODE_TTL_SECONDS",
            "NARADA_CLUSTER_CATALOG_POLL_SECONDS",
            "NARADA_CLUSTER_LEASE_FRACTION",
            "NARADA_CLUSTER_FLUSH_MILLIS",
        ];
        let mut commented_names: Vec<_> = commented.iter().map(|(name, _)| *name).collect();
        let mut expected = [
            secret_names.as_slice(),
            custom_provider_override_names.as_slice(),
            default_names.as_slice(),
            example_names.as_slice(),
            cluster_names.as_slice(),
            tls_names.as_slice(),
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
        assert!(with_examples.storage().is_enabled());
        assert_eq!(with_examples.storage().usage_retention_days(), Some(90));
        assert_eq!(with_examples.admin().keys().len(), 2);
        assert_eq!(with_examples.admin().keys()[0].role(), AdminRole::Admin);
        assert_eq!(with_examples.admin().keys()[1].role(), AdminRole::ReadOnly);
        assert!(with_examples.check_serve().is_ok());
        let with_tls: Vec<_> = commented
            .iter()
            .copied()
            .filter(|(name, _)| tls_names.contains(name))
            .collect();
        let with_tls = Config::load_with_env(None, env_from(&with_tls)).unwrap();
        for tls in [with_tls.server.tls(), with_tls.admin().tls()] {
            assert!(tls.is_enabled());
            assert!(tls.client_ca_path().is_some());
        }
        let clustered: Vec<_> = commented
            .iter()
            .copied()
            .filter(|(name, _)| {
                cluster_names.contains(name) || *name == "NARADA_STORAGE_POSTGRES_URL"
            })
            .collect();
        let clustered = Config::load_with_env(None, env_from(&clustered)).unwrap();
        let cluster_defaults = Config::default();
        assert_eq!(
            clustered.storage().backend(),
            Some(StorageBackend::Postgres)
        );
        assert_eq!(clustered.cluster().node_id(), Some("node-a"));
        for (example, default) in [
            (
                clustered.cluster().heartbeat(),
                cluster_defaults.cluster().heartbeat(),
            ),
            (
                clustered.cluster().node_ttl(),
                cluster_defaults.cluster().node_ttl(),
            ),
            (
                clustered.cluster().catalog_poll(),
                cluster_defaults.cluster().catalog_poll(),
            ),
            (
                clustered.cluster().flush_interval(),
                cluster_defaults.cluster().flush_interval(),
            ),
        ] {
            assert_eq!(example, default);
        }
        assert!(
            (clustered.cluster().lease_fraction() - cluster_defaults.cluster().lease_fraction())
                .abs()
                < f64::EPSILON
        );
        let default_overrides: Vec<_> = commented
            .into_iter()
            .filter(|(name, _)| default_names.contains(name))
            .collect();
        let defaults_from_env = Config::load_with_env(None, env_from(&default_overrides)).unwrap();
        let config = Config::load_with_env(None, env_from(&pairs)).unwrap();
        let defaults = Config::default();
        assert_eq!(
            format!("{:?}", defaults_from_env.cache),
            format!("{:?}", defaults.cache)
        );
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
            assert_eq!(
                server_connection_values(&example),
                server_connection_values(&defaults)
            );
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
            assert!(example.catalog().models().is_empty());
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
        assert!(defaults.catalog().models().is_empty());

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
        let [alias] = config.catalog().models() else {
            panic!("expected one alias");
        };
        assert_eq!(alias.name(), "fast");
        let [first, second] = alias.deployments() else {
            panic!("expected two deployments");
        };
        assert_eq!(first.provider(), Provider::Anthropic);
        assert_eq!(first.model(), "claude-haiku-5-5");
        assert_eq!(first.priority(), 0);
        assert_eq!(first.weight(), 3);
        assert_eq!(second.provider(), Provider::OpenAi);
        assert_eq!(second.model(), "gpt-5-mini");
        assert_eq!(second.priority(), 1);
        assert_eq!(second.weight(), 1);
        assert_eq!(
            alias.strategy(),
            crate::routing::strategy::Strategy::Priority
        );
        assert_eq!(first.tags(), ["eu"]);
        assert!(second.tags().is_empty());
        let [rule] = alias.rules() else {
            panic!("expected one rule");
        };
        assert_eq!(
            rule.organizations.as_deref(),
            Some(&["acme".to_owned()][..])
        );
        assert_eq!(
            rule.header.as_ref().map(|header| header.name.as_str()),
            Some("x-narada-route-region")
        );
        assert_eq!(rule.require_tags, ["eu"]);
    }

    #[test]
    fn custom_provider_example_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# [providers.custom.groq]");
        let config = load_file(
            "custom-provider-example",
            &input,
            env_from(&[
                ("NARADA_GATEWAY_API_KEYS", "replace-me-with-a-16-char-key"),
                ("NARADA_PROVIDER_GROQ_API_KEY", "replace-me"),
            ]),
        )
        .unwrap();
        let [(groq, settings)] = config.custom_providers().collect::<Vec<_>>()[..] else {
            panic!("expected one custom provider");
        };
        assert_eq!(groq.name(), "groq");
        assert_eq!(settings.base_url(), "https://api.groq.com/openai/v1");
        assert_eq!(settings.headers().len(), 1);
        assert_eq!(config.enablement(groq), ProviderEnablement::Enabled);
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

    #[test]
    fn storage_and_cluster_examples_can_be_uncommented_and_loaded() {
        let storage = uncomment_example_block("# [storage]");
        let config = load_file("storage-example", &storage, no_env).unwrap();
        assert_eq!(config.storage().backend(), Some(StorageBackend::Sqlite));
        assert_eq!(config.storage().postgres_tls(), PostgresTls::VerifyFull);

        let cluster = uncomment_example_block("# [cluster]");
        let url = [(POSTGRES_URL_ENV, "postgres://u@h/d")];
        let config = load_file("cluster-example", &cluster, env_from(&url)).unwrap();
        assert_eq!(config.cluster().node_id(), Some("node-a"));
        assert_eq!(config.cluster().node_ttl(), Duration::from_secs(20));
        // Without the URL the same file is refused.
        assert!(load_file("cluster-example-alone", &cluster, no_env).is_err());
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
        let [first, second] = config.catalog().models() else {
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
            "http://api.openai.com/v1",
            "http://10.0.0.1/v1",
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
            "[server]\nheader_read_timeout_seconds = 0",
            "[server]\nheader_read_timeout_seconds = 301",
            "[server]\nrequest_body_timeout_seconds = 0",
            "[server]\nrequest_body_timeout_seconds = 3601",
            "[server]\nmax_connections = 0",
            "[server]\nmax_connections = 1000001",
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
                ("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "300"),
                ("NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS", "3600"),
                ("NARADA_SERVER_MAX_CONNECTIONS", "1000000"),
            ]),
        )
        .unwrap();
        assert_eq!(
            server_connection_values(&config),
            (
                Duration::from_secs(300),
                Duration::from_secs(3_600),
                1_000_000
            )
        );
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
                ("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "1"),
                ("NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS", "1"),
                ("NARADA_SERVER_MAX_CONNECTIONS", "1"),
            ]),
        )
        .unwrap();
        assert_eq!(
            server_connection_values(&config),
            (Duration::from_secs(1), Duration::from_secs(1), 1)
        );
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
            ("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "1.5"),
            ("NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS", "-1"),
            ("NARADA_SERVER_MAX_CONNECTIONS", "10k"),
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
        let [organization] = config.catalog().organizations() else {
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
        assert!(config.catalog().models().is_empty());
    }

    #[test]
    fn example_file_has_no_active_tenancy() {
        let config = Config::load_with_env(Some(&example_path()), no_env).unwrap();
        assert!(config.catalog().organizations().is_empty());
        assert!(Config::default().catalog().organizations().is_empty());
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
        let organization = &config.catalog().organizations()[0];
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
        assert_eq!(config.catalog().organizations().len(), 3);
        assert!(config.catalog().organizations()[0].teams().is_empty());
        assert!(
            config.catalog().organizations()[1].teams()[0]
                .keys()
                .is_empty()
        );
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
        assert_eq!(config.catalog().organizations().len(), 1000);
        let config = Config::parse_file(Path::new("test.toml"), &teams(1000)).unwrap();
        assert_eq!(config.catalog().organizations()[0].teams().len(), 1000);
        let config = Config::parse_file(Path::new("test.toml"), &keys(1000)).unwrap();
        assert_eq!(
            config.catalog().organizations()[0].teams()[0].keys().len(),
            1000
        );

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
            // As a TOML date-time and as a string, which is also accepted.
            for written in [value.to_owned(), format!("'{value}'")] {
                let input = tenancy(&format!("{}expires_at = {written}", key_toml("k", 1)));
                assert_invalid_entry(
                    &input,
                    "organizations[0].teams[0].keys[0].expires_at",
                    OFFSET_DATE_TIME_EXPECTED,
                    value,
                );
            }
        }
        let input = tenancy(&format!("{}expires_at = 'date-sentinel'", key_toml("k", 1)));
        assert_invalid_entry(
            &input,
            "organizations[0].teams[0].keys[0].expires_at",
            OFFSET_DATE_TIME_EXPECTED,
            "date-sentinel",
        );
        // An RFC 3339 string is accepted like a TOML offset date-time.
        let input = tenancy(&format!(
            "{}expires_at = '2031-04-05T06:07:08+02:00'",
            key_toml("k", 1)
        ));
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        assert_eq!(
            unix_seconds(config.catalog().organizations()[0].teams()[0].keys()[0].expires_at()),
            (1_933_128_428, 0)
        );
        // Not date-times or strings, or a time with an offset (invalid TOML).
        for value in ["1", "true", "06:07:08Z"] {
            let input = tenancy(&format!("{}expires_at = {value}", key_toml("k", 1)));
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{value}");
            assert_omits_value(&error, "2031");
        }
    }

    #[test]
    fn routes_allowlists_are_validated_at_every_level() {
        for (level_path, prefix, suffix) in tenancy_levels() {
            for (routes, path, expected) in [
                ("[]", "routes", "1 to 4 routes"),
                (
                    "['messages', 'chat_completions', 'embeddings', 'responses', 'messages']",
                    "routes",
                    "1 to 4 routes",
                ),
                (
                    "['messages', 'route-sentinel']",
                    "routes[1]",
                    "chat_completions, messages, embeddings, or responses",
                ),
                (
                    "['messages', 'Messages']",
                    "routes[1]",
                    "chat_completions, messages, embeddings, or responses",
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
        assert!(defaults.catalog().pricing().is_empty());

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
        assert!(config.catalog().pricing().is_empty());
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
        let [entry] = config.catalog().pricing() else {
            panic!("expected one pricing entry");
        };
        assert_eq!(entry.provider(), Provider::OpenAi);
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
        assert!(config.catalog().models().is_empty());
        assert!(config.catalog().organizations().is_empty());

        let input = uncomment_example_block_levels("# [[pricing]]", 2);
        let config = load_file("pricing-example-cache", &input, no_env).unwrap();
        let [entry] = config.catalog().pricing() else {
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
        let [first, second, third] = config.catalog().pricing() else {
            panic!("expected three pricing entries");
        };
        assert_eq!(first.provider(), Provider::Anthropic);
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
        assert_eq!(second.provider(), Provider::OpenAi);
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
        assert_eq!(config.catalog().pricing().len(), 10_000);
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
        assert_eq!(config.catalog().pricing().len(), 4);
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

        // An RFC 3339 string is accepted like a TOML offset date-time.
        let input = entry.replace("2026-01-01T00:00:00Z", "'2026-01-01T00:00:00Z'");
        let config = Config::parse_file(Path::new("test.toml"), &input).unwrap();
        assert_eq!(
            unix_seconds(Some(config.catalog().pricing()[0].effective_from())),
            (1_767_225_600, 0)
        );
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
        let organization = &config.catalog().organizations()[0];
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
            let limits = config.catalog().organizations()[0].limits();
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

    fn storage_values(config: &Config) -> (Option<&Path>, Option<u32>, usize) {
        let storage = config.storage();
        (
            storage.sqlite_path(),
            storage.usage_retention_days(),
            storage.usage_queue_capacity(),
        )
    }

    #[test]
    fn storage_defaults_file_settings_and_environment_overrides() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(storage_values(&defaults), (None, None, 10_000));
        assert!(!defaults.storage().is_enabled());

        let input = "[storage]\nsqlite_path = 'narada-placeholder.db'\n\
                     usage_retention_days = 30\nusage_queue_capacity = 5\n";
        let from_file = load_file("storage-settings", input, no_env).unwrap();
        assert_eq!(
            storage_values(&from_file),
            (Some(Path::new("narada-placeholder.db")), Some(30), 5)
        );
        assert!(from_file.storage().is_enabled());

        let overridden = load_file(
            "storage-override",
            input,
            env_from(&[
                ("NARADA_STORAGE_SQLITE_PATH", "other-placeholder.db"),
                ("NARADA_STORAGE_USAGE_RETENTION_DAYS", "7"),
                ("NARADA_STORAGE_USAGE_QUEUE_CAPACITY", "9"),
            ]),
        )
        .unwrap();
        assert_eq!(
            storage_values(&overridden),
            (Some(Path::new("other-placeholder.db")), Some(7), 9)
        );

        // Empty values unset the path and the retention.
        let unset = load_file(
            "storage-unset",
            input,
            env_from(&[
                ("NARADA_STORAGE_SQLITE_PATH", ""),
                ("NARADA_STORAGE_USAGE_RETENTION_DAYS", ""),
            ]),
        )
        .unwrap();
        assert_eq!(storage_values(&unset), (None, None, 5));
    }

    #[test]
    fn storage_accepts_inclusive_bounds_from_toml_and_environment() {
        for (days, capacity) in [("1", "1"), ("36500", "1000000")] {
            let input = format!(
                "[storage]\nusage_retention_days = {days}\nusage_queue_capacity = {capacity}"
            );
            let from_file = load_file("storage-bounds", &input, no_env).unwrap();
            let from_env = Config::load_with_env(
                None,
                env_from(&[
                    ("NARADA_STORAGE_USAGE_RETENTION_DAYS", days),
                    ("NARADA_STORAGE_USAGE_QUEUE_CAPACITY", capacity),
                ]),
            )
            .unwrap();
            for config in [from_file, from_env] {
                assert_eq!(
                    storage_values(&config),
                    (None, Some(days.parse().unwrap()), capacity.parse().unwrap())
                );
            }
        }
    }

    #[test]
    fn storage_rejects_out_of_range_and_malformed_settings_without_values() {
        for (field, name, value, message) in [
            (
                "usage_retention_days",
                "NARADA_STORAGE_USAGE_RETENTION_DAYS",
                "0",
                "storage.usage_retention_days must be between 1 and 36500",
            ),
            (
                "usage_retention_days",
                "NARADA_STORAGE_USAGE_RETENTION_DAYS",
                "36501",
                "storage.usage_retention_days must be between 1 and 36500",
            ),
            (
                "usage_queue_capacity",
                "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
                "0",
                "storage.usage_queue_capacity must be between 1 and 1000000",
            ),
            (
                "usage_queue_capacity",
                "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
                "1000001",
                "storage.usage_queue_capacity must be between 1 and 1000000",
            ),
        ] {
            let errors = [
                load_file(
                    "storage-invalid",
                    &format!("[storage]\n{field} = {value}"),
                    no_env,
                )
                .unwrap_err(),
                Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err(),
            ];
            for error in errors {
                assert_eq!(
                    error.to_string(),
                    format!("invalid configuration: {message}")
                );
                if value != "0" {
                    assert_omits_value(&error, value);
                }
            }
        }
        let error =
            load_file("storage-empty-path", "[storage]\nsqlite_path = ''", no_env).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: storage.sqlite_path must be a nonempty file path"
        );

        for (name, expected) in [
            (
                "NARADA_STORAGE_USAGE_RETENTION_DAYS",
                "an integer from 1 to 36500, or empty to keep all usage",
            ),
            (
                "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
                "an integer from 1 to 1000000",
            ),
        ] {
            for malformed in [
                "-1",
                "1.5",
                " 7",
                "storage-placeholder",
                "18446744073709551616",
            ] {
                let error =
                    Config::load_with_env(None, env_from(&[(name, malformed)])).unwrap_err();
                assert_eq!(
                    error.to_string(),
                    format!("invalid value for {name}; expected {expected}")
                );
                assert_omits_value(&error, malformed);
            }
        }
        for input in [
            "[storage]\nextra = 'toml-sentinel'",
            "[storage]\nusage_retention_days = 'toml-sentinel'",
            "[storage]\nusage_retention_days = -12345678",
            "[storage]\nsqlite_path = 12345678",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "12345678");
        }
    }

    const POSTGRES_URL: &str =
        "postgres://url-user-sentinel:url-password-sentinel@url-host-sentinel:5432/narada";

    #[test]
    fn postgres_settings_default_and_come_from_file_and_environment() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        let storage = defaults.storage();
        assert_eq!(storage.backend(), None);
        assert!(storage.postgres_url().is_none());
        assert_eq!(storage.postgres_tls(), PostgresTls::VerifyFull);
        assert_eq!(storage.postgres_pool_size(), 16);
        assert_eq!(storage.postgres_connect_timeout(), Duration::from_secs(5));
        let cluster = defaults.cluster();
        assert_eq!(cluster.node_id(), None);
        assert_eq!(cluster.heartbeat(), Duration::from_secs(5));
        assert_eq!(cluster.node_ttl(), Duration::from_secs(20));
        assert_eq!(cluster.catalog_poll(), Duration::from_secs(10));
        assert!((cluster.lease_fraction() - 0.05).abs() < f64::EPSILON);
        assert_eq!(cluster.flush_interval(), Duration::from_secs(1));

        let input = "[storage]\npostgres_tls = 'require'\npostgres_pool_size = 1024\n\
                     postgres_connect_timeout_seconds = 300\n\
                     [cluster]\nnode_id = 'node-a_1'\nheartbeat_seconds = 2\n\
                     node_ttl_seconds = 6\ncatalog_poll_seconds = 3600\n\
                     lease_fraction = 1.0\nflush_millis = 50\n";
        let config = load_file(
            "postgres-settings",
            input,
            env_from(&[(POSTGRES_URL_ENV, POSTGRES_URL)]),
        )
        .unwrap();
        let storage = config.storage();
        assert_eq!(storage.backend(), Some(StorageBackend::Postgres));
        assert!(storage.is_enabled());
        assert_eq!(storage.postgres_url().unwrap().expose(), POSTGRES_URL);
        assert_eq!(storage.postgres_tls(), PostgresTls::Require);
        assert_eq!(storage.postgres_pool_size(), 1024);
        assert_eq!(storage.postgres_connect_timeout(), Duration::from_secs(300));
        let cluster = config.cluster();
        assert_eq!(cluster.node_id(), Some("node-a_1"));
        assert_eq!(cluster.heartbeat(), Duration::from_secs(2));
        assert_eq!(cluster.node_ttl(), Duration::from_secs(6));
        assert_eq!(cluster.catalog_poll(), Duration::from_secs(3600));
        assert!((cluster.lease_fraction() - 1.0).abs() < f64::EPSILON);
        assert_eq!(cluster.flush_interval(), Duration::from_millis(50));
        // Debug output never shows the URL.
        let debug = format!("{config:?}");
        for sentinel in [
            "url-user-sentinel",
            "url-password-sentinel",
            "url-host-sentinel",
        ] {
            assert!(!debug.contains(sentinel), "{debug}");
        }

        let overridden = load_file(
            "postgres-override",
            input,
            env_from(&[
                (POSTGRES_URL_ENV, "postgresql://u@h/d"),
                ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
                ("NARADA_STORAGE_POSTGRES_POOL_SIZE", "1"),
                ("NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS", "1"),
                ("NARADA_CLUSTER_NODE_ID", "b"),
                ("NARADA_CLUSTER_HEARTBEAT_SECONDS", "60"),
                ("NARADA_CLUSTER_NODE_TTL_SECONDS", "600"),
                ("NARADA_CLUSTER_CATALOG_POLL_SECONDS", "1"),
                ("NARADA_CLUSTER_LEASE_FRACTION", "0.001"),
                ("NARADA_CLUSTER_FLUSH_MILLIS", "60000"),
            ]),
        )
        .unwrap();
        assert_eq!(overridden.storage().postgres_tls(), PostgresTls::Disable);
        assert_eq!(overridden.storage().postgres_pool_size(), 1);
        assert_eq!(overridden.cluster().node_id(), Some("b"));
        assert_eq!(overridden.cluster().node_ttl(), Duration::from_secs(600));
        assert!((overridden.cluster().lease_fraction() - 0.001).abs() < f64::EPSILON);
        assert_eq!(
            overridden.cluster().flush_interval(),
            Duration::from_secs(60)
        );

        // An empty URL disables PostgreSQL; the TOML settings stay valid.
        let unset = Config::load_with_env(None, env_from(&[(POSTGRES_URL_ENV, "")])).unwrap();
        assert_eq!(unset.storage().backend(), None);
    }

    #[test]
    fn postgres_url_errors_never_contain_the_url() {
        let expected = format!(
            "invalid value for {POSTGRES_URL_ENV}; expected a postgres:// or postgresql:// URL \
             with a host and a user, or empty to disable PostgreSQL"
        );
        for url in [
            "mysql://url-user-sentinel:url-password-sentinel@url-host-sentinel/db",
            "url-host-sentinel",
            "postgres://url-user-sentinel:url-password-sentinel@url-host-sentinel/db?bogus=1",
            "postgres:///url-host-sentinel",
            "postgres://url-host-sentinel/db",
        ] {
            let error =
                Config::load_with_env(None, env_from(&[(POSTGRES_URL_ENV, url)])).unwrap_err();
            assert_eq!(error.to_string(), expected, "{url}");
            for sentinel in [
                "url-user-sentinel",
                "url-password-sentinel",
                "url-host-sentinel",
            ] {
                assert_omits_value(&error, sentinel);
            }
        }

        // The URL is environment-only; a file key is refused without its value.
        let error = load_file(
            "postgres-url-in-file",
            &format!("[storage]\npostgres_url = '{POSTGRES_URL}'"),
            no_env,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: storage.postgres_url is not accepted in the configuration \
             file because it holds credentials; set NARADA_STORAGE_POSTGRES_URL instead"
        );
        for sentinel in [
            "url-user-sentinel",
            "url-password-sentinel",
            "url-host-sentinel",
        ] {
            assert_omits_value(&error, sentinel);
        }

        // Both backends at once are refused, naming both settings.
        let error = Config::load_with_env(
            None,
            env_from(&[
                (POSTGRES_URL_ENV, POSTGRES_URL),
                ("NARADA_STORAGE_SQLITE_PATH", "narada-placeholder.db"),
            ]),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: NARADA_STORAGE_POSTGRES_URL and storage.sqlite_path are \
             mutually exclusive; set only one"
        );
        assert_omits_value(&error, "url-password-sentinel");
    }

    #[test]
    fn cluster_settings_require_postgres_and_stay_in_range() {
        for (field, name, value) in [
            ("node_id = 'a'", "NARADA_CLUSTER_NODE_ID", "a"),
            (
                "heartbeat_seconds = 5",
                "NARADA_CLUSTER_HEARTBEAT_SECONDS",
                "5",
            ),
            (
                "lease_fraction = 0.5",
                "NARADA_CLUSTER_LEASE_FRACTION",
                "0.5",
            ),
            ("flush_millis = 100", "NARADA_CLUSTER_FLUSH_MILLIS", "100"),
        ] {
            for error in [
                load_file("cluster-alone", &format!("[cluster]\n{field}"), no_env).unwrap_err(),
                Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err(),
            ] {
                assert_eq!(
                    error.to_string(),
                    "invalid configuration: cluster settings require NARADA_STORAGE_POSTGRES_URL"
                );
            }
        }
        for (name, value, message) in [
            (
                "NARADA_CLUSTER_NODE_ID",
                "Upper-Case",
                "cluster.node_id must be 1 to 64 characters from a-z, 0-9, '-', or '_'",
            ),
            (
                "NARADA_CLUSTER_NODE_ID",
                &"a".repeat(65),
                "cluster.node_id must be 1 to 64 characters from a-z, 0-9, '-', or '_'",
            ),
            (
                "NARADA_CLUSTER_HEARTBEAT_SECONDS",
                "0",
                "cluster.heartbeat_seconds must be between 1 and 60",
            ),
            (
                "NARADA_CLUSTER_HEARTBEAT_SECONDS",
                "61",
                "cluster.heartbeat_seconds must be between 1 and 60",
            ),
            // The default TTL (20) is less than 3 × 10.
            (
                "NARADA_CLUSTER_HEARTBEAT_SECONDS",
                "10",
                "cluster.node_ttl_seconds must be at least 3 times cluster.heartbeat_seconds \
                 and at most 600",
            ),
            (
                "NARADA_CLUSTER_NODE_TTL_SECONDS",
                "601",
                "cluster.node_ttl_seconds must be at least 3 times cluster.heartbeat_seconds \
                 and at most 600",
            ),
            (
                "NARADA_CLUSTER_CATALOG_POLL_SECONDS",
                "3601",
                "cluster.catalog_poll_seconds must be between 1 and 3600",
            ),
            (
                "NARADA_CLUSTER_LEASE_FRACTION",
                "0.0009",
                "cluster.lease_fraction must be between 0.001 and 1.0",
            ),
            (
                "NARADA_CLUSTER_LEASE_FRACTION",
                "NaN",
                "cluster.lease_fraction must be between 0.001 and 1.0",
            ),
            (
                "NARADA_CLUSTER_FLUSH_MILLIS",
                "49",
                "cluster.flush_millis must be between 50 and 60000",
            ),
            (
                "NARADA_STORAGE_POSTGRES_POOL_SIZE",
                "1025",
                "storage.postgres_pool_size must be between 1 and 1024",
            ),
            (
                "NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS",
                "0",
                "storage.postgres_connect_timeout_seconds must be between 1 and 300",
            ),
        ] {
            let error = Config::load_with_env(
                None,
                env_from(&[(POSTGRES_URL_ENV, POSTGRES_URL), (name, value)]),
            )
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("invalid configuration: {message}"),
                "{name}={value}"
            );
        }
        let error = Config::load_with_env(
            None,
            env_from(&[
                (POSTGRES_URL_ENV, POSTGRES_URL),
                ("NARADA_STORAGE_POSTGRES_TLS", "prefer"),
            ]),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid value for NARADA_STORAGE_POSTGRES_TLS; expected disable, require, or verify-full"
        );
    }

    #[test]
    fn postgres_storage_requires_an_empty_toml_catalog_at_serve() {
        let input = "[[organizations]]\nid = 'acme'\n";
        let config = load_file(
            "postgres-catalog",
            input,
            env_from(&[(POSTGRES_URL_ENV, POSTGRES_URL)]),
        )
        .unwrap();
        assert_eq!(
            config.check_serve().unwrap_err().to_string(),
            "invalid configuration: organizations must be empty when \
             NARADA_STORAGE_POSTGRES_URL is set; copy them into the database with narada db import"
        );
    }

    fn admin_key_toml(id: &str, sha256: &str) -> String {
        format!("[[admin.keys]]\nid = '{id}'\nsha256 = '{sha256}'\n")
    }

    #[test]
    fn admin_defaults_file_settings_and_environment_overrides() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(
            defaults.admin().address(),
            SocketAddr::from(([127, 0, 0, 1], 9090))
        );
        assert!(defaults.admin().keys().is_empty());

        let input = format!(
            "[admin]\nhost = '::1'\nport = 1\n{}{}",
            admin_key_toml("ops", &hash(1)),
            admin_key_toml(&format!("az09-_{}", "a".repeat(58)), &hash(2)),
        );
        let from_file = load_file("admin-settings", &input, no_env).unwrap();
        assert_eq!(
            from_file.admin().address(),
            SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, 1))
        );
        let [first, second] = from_file.admin().keys() else {
            panic!("expected two admin keys");
        };
        assert_eq!(first.id(), "ops");
        assert_eq!(keys::to_hex(first.digest()), hash(1));
        assert_eq!(second.id().len(), 64);

        let overridden = load_file(
            "admin-override",
            &input,
            env_from(&[
                ("NARADA_ADMIN_HOST", "10.0.0.1"),
                ("NARADA_ADMIN_PORT", "65535"),
                (
                    "NARADA_ADMIN_KEYS",
                    &format!(" env-a:{} , env_b:{}", hash(3), hash(4)),
                ),
            ]),
        )
        .unwrap();
        assert_eq!(
            overridden.admin().address(),
            SocketAddr::from(([10, 0, 0, 1], 65535))
        );
        let ids: Vec<_> = overridden.admin().keys().iter().map(AdminKey::id).collect();
        assert_eq!(ids, ["env-a", "env_b"]);
        assert_eq!(keys::to_hex(overridden.admin().keys()[1].digest()), hash(4));
    }

    #[test]
    fn admin_debug_output_omits_key_hashes() {
        let config = Config::load_with_env(
            None,
            env_from(&[("NARADA_ADMIN_KEYS", &format!("ops:{}", "feed".repeat(16)))]),
        )
        .unwrap();
        for debug in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(debug.contains("ops"));
            assert!(!debug.contains("feed"));
        }
    }

    #[test]
    fn admin_listener_must_not_overlap_the_server_listener() {
        let message = "invalid configuration: admin.port must differ from server.port \
                       when admin.host and server.host overlap";
        for (server_host, admin_host) in [
            ("127.0.0.1", "127.0.0.1"),
            ("0.0.0.0", "127.0.0.1"),
            ("127.0.0.1", "0.0.0.0"),
            ("::", "127.0.0.1"),
            ("::1", "::"),
            ("::1", "::1"),
        ] {
            let error = Config::load_with_env(
                None,
                env_from(&[
                    ("NARADA_SERVER_HOST", server_host),
                    ("NARADA_ADMIN_HOST", admin_host),
                    ("NARADA_ADMIN_PORT", "4000"),
                ]),
            )
            .unwrap_err();
            assert_eq!(error.to_string(), message, "{server_host} {admin_host}");
        }
        let input = "[server]\nport = 4100\n[admin]\nport = 4100";
        let error = load_file("admin-collision", input, no_env).unwrap_err();
        assert_eq!(error.to_string(), message);

        // Distinct hosts, or distinct ports, do not collide.
        for pairs in [
            [
                ("NARADA_SERVER_HOST", "127.0.0.1"),
                ("NARADA_ADMIN_HOST", "127.0.0.2"),
                ("NARADA_ADMIN_PORT", "4000"),
            ],
            [
                ("NARADA_SERVER_HOST", "0.0.0.0"),
                ("NARADA_ADMIN_HOST", "0.0.0.0"),
                ("NARADA_ADMIN_PORT", "4001"),
            ],
        ] {
            Config::load_with_env(None, env_from(&pairs)).unwrap();
        }
    }

    #[test]
    fn admin_settings_reject_invalid_values_without_echoing_them() {
        let error =
            Config::load_with_env(None, env_from(&[("NARADA_ADMIN_PORT", "0")])).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: admin.port must be nonzero"
        );
        let error = load_file("admin-port-zero", "[admin]\nport = 0", no_env).unwrap_err();
        assert!(matches!(error, ConfigError::InvalidSetting(_)));
        for (name, value, expected) in [
            (
                "NARADA_ADMIN_HOST",
                "admin-placeholder",
                "an IPv4 or IPv6 address",
            ),
            ("NARADA_ADMIN_PORT", "65536", "an integer from 1 to 65535"),
            (
                "NARADA_ADMIN_PORT",
                "admin-placeholder",
                "an integer from 1 to 65535",
            ),
        ] {
            let error = Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("invalid value for {name}; expected {expected}")
            );
            assert_omits_value(&error, value);
        }
        for input in [
            "[admin]\nextra = 'toml-sentinel'",
            "[admin]\nhost = 'toml-sentinel'",
            "[admin]\nport = 12345678",
            "[[admin.keys]]\nid = 'toml-sentinel'",
            "[[admin.keys]]\nsha256 = 'toml-sentinel'",
            "[[admin.keys]]\nid = 'a'\nsha256 = 'b'\nextra = 'toml-sentinel'",
            "[admin]\nkeys = 'toml-sentinel'",
        ] {
            let error = Config::parse_file(Path::new("test.toml"), input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "toml-sentinel");
            assert_omits_value(&error, "12345678");
        }
    }

    #[test]
    fn admin_keys_in_toml_report_the_indexed_field_without_values() {
        let first = admin_key_toml("first", &hash(1));
        let too_long = format!("id-sentinel{}", "a".repeat(54));
        for id in [
            "",
            too_long.as_str(),
            "id-sentinel-Upper",
            "id-sentinel.dot",
            "id-sentinel:colon",
        ] {
            assert_invalid_entry(
                &format!("{first}{}", admin_key_toml(id, &hash(2))),
                "admin.keys[1].id",
                TENANT_ID_EXPECTED,
                "id-sentinel",
            );
        }
        assert_invalid_entry(
            &format!("{first}{}", admin_key_toml("first", &hash(2))),
            "admin.keys[1].id",
            "an admin key id unique among admin keys",
            "first",
        );
        for sha256 in [
            String::new(),
            format!("feedface{}", "0".repeat(55)),
            format!("feedface{}", "A".repeat(56)),
        ] {
            assert_invalid_entry(
                &format!("{first}{}", admin_key_toml("second", &sha256)),
                "admin.keys[1].sha256",
                "64 lowercase hexadecimal characters",
                "feedface",
            );
        }
        let duplicate = format!("feedface{}", "0".repeat(56));
        assert_invalid_entry(
            &format!(
                "{}{}",
                admin_key_toml("first", &duplicate),
                admin_key_toml("second", &duplicate)
            ),
            "admin.keys[1].sha256",
            "a sha256 unique among admin keys",
            "feedface",
        );
    }

    #[test]
    fn admin_keys_from_the_environment_report_only_the_variable() {
        let valid = format!("feedface{}", "0".repeat(56));
        for value in [
            String::new(),
            ",".to_owned(),
            format!("ops:{valid},"),
            format!("ops{valid}"),
            format!("Ops:{valid}"),
            format!("ops:{valid},ops:{}", hash(2)),
            format!("ops:{valid},other:{valid}"),
            format!("ops:{}", valid.to_uppercase()),
            format!("ops:{valid}:extra"),
            format!("{}:{valid}", "o".repeat(65)),
        ] {
            let error = Config::load_with_env(None, env_from(&[("NARADA_ADMIN_KEYS", &value)]))
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("invalid value for NARADA_ADMIN_KEYS; expected {ADMIN_KEYS_ENV_EXPECTED}"),
                "{value}"
            );
            assert_omits_value(&error, "feedface");
            assert_omits_value(&error, "FEEDFACE");
        }
    }

    #[test]
    fn admin_keys_parse_optional_roles_from_toml_and_env() {
        let toml = format!(
            "[[admin.keys]]\nid = 'ops'\nsha256 = '{}'\n\
             [[admin.keys]]\nid = 'viewer'\nsha256 = '{}'\nrole = 'read_only'\n",
            hash(1),
            hash(2)
        );
        let config = load_file("admin-roles", &toml, no_env).unwrap();
        assert_eq!(config.admin().keys()[0].role(), AdminRole::Admin);
        assert_eq!(config.admin().keys()[1].role(), AdminRole::ReadOnly);

        let env_val = format!(
            "ops:{}:admin,viewer:{}:read_only,plain:{}",
            hash(1),
            hash(2),
            hash(3)
        );
        let config =
            Config::load_with_env(None, env_from(&[("NARADA_ADMIN_KEYS", &env_val)])).unwrap();
        assert_eq!(config.admin().keys()[0].role(), AdminRole::Admin);
        assert_eq!(config.admin().keys()[1].role(), AdminRole::ReadOnly);
        assert_eq!(config.admin().keys()[2].role(), AdminRole::Admin);

        let bad_toml = format!(
            "[[admin.keys]]\nid = 'viewer'\nsha256 = '{}'\nrole = 'superuser'\n",
            hash(1)
        );
        let err = load_file("admin-bad-role", &bad_toml, no_env).unwrap_err();
        assert_omits_value(&err, "superuser");
    }

    #[test]
    fn serve_accepts_admin_keys_without_storage() {
        let admin = admin_key_toml("ops", &hash(1));
        let config = load_file("serve-admin-no-storage", &admin, no_env).unwrap();
        config.check_serve().unwrap();
        let config = Config::load_with_env(
            None,
            env_from(&[("NARADA_ADMIN_KEYS", &format!("ops:{}", hash(1)))]),
        )
        .unwrap();
        config.check_serve().unwrap();

        let with_storage = format!("[storage]\nsqlite_path = 'placeholder.db'\n{admin}");
        let config = load_file("serve-admin-storage", &with_storage, no_env).unwrap();
        config.check_serve().unwrap();
        Config::load_with_env(None, no_env)
            .unwrap()
            .check_serve()
            .unwrap();
    }

    #[test]
    fn metrics_public_defaults_off_and_reads_toml_and_environment() {
        assert!(
            !Config::load_with_env(None, no_env)
                .unwrap()
                .admin()
                .metrics_public()
        );
        let config = load_file("metrics-public", "[admin]\nmetrics_public = true", no_env).unwrap();
        assert!(config.admin().metrics_public());
        let config =
            Config::load_with_env(None, env_from(&[("NARADA_ADMIN_METRICS_PUBLIC", "true")]))
                .unwrap();
        assert!(config.admin().metrics_public());
        let error = Config::load_with_env(
            None,
            env_from(&[("NARADA_ADMIN_METRICS_PUBLIC", "yes-sentinel")]),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid value for NARADA_ADMIN_METRICS_PUBLIC; expected true or false"
        );
    }

    #[test]
    fn telemetry_defaults_file_settings_and_environment_overrides() {
        let defaults = Config::load_with_env(None, no_env).unwrap();
        assert_eq!(defaults.telemetry.otlp_endpoint(), None);
        assert!(defaults.telemetry.otlp_headers().is_empty());
        assert_eq!(defaults.telemetry.service_name(), "narada");
        assert!((defaults.telemetry.sample_ratio() - 1.0).abs() < f64::EPSILON);

        let input = "[telemetry]\notlp_endpoint = 'http://127.0.0.1:4318/v1/traces'\n\
                     otlp_headers = 'x-team=ops, Authorization = Bearer token-sentinel'\n\
                     service_name = 'gateway-a'\nsample_ratio = 0.25";
        let config = load_file("telemetry", input, no_env).unwrap();
        assert_eq!(
            config.telemetry.otlp_endpoint(),
            Some("http://127.0.0.1:4318/v1/traces")
        );
        assert_eq!(
            config.telemetry.otlp_headers(),
            [
                ("x-team".to_owned(), "ops".to_owned()),
                (
                    "authorization".to_owned(),
                    "Bearer token-sentinel".to_owned()
                ),
            ]
        );
        assert_eq!(config.telemetry.service_name(), "gateway-a");
        assert!((config.telemetry.sample_ratio() - 0.25).abs() < f64::EPSILON);
        // The headers are secret.
        assert!(!format!("{config:?}").contains("token-sentinel"));

        let overridden = load_file(
            "telemetry-env",
            input,
            env_from(&[
                (
                    "NARADA_TELEMETRY_OTLP_ENDPOINT",
                    "https://collector.example/v1/traces",
                ),
                ("NARADA_TELEMETRY_OTLP_HEADERS", ""),
                ("NARADA_TELEMETRY_SERVICE_NAME", "gateway-b"),
                ("NARADA_TELEMETRY_SAMPLE_RATIO", "0"),
            ]),
        )
        .unwrap();
        assert_eq!(
            overridden.telemetry.otlp_endpoint(),
            Some("https://collector.example/v1/traces")
        );
        assert!(overridden.telemetry.otlp_headers().is_empty());
        assert_eq!(overridden.telemetry.service_name(), "gateway-b");
        assert!(overridden.telemetry.sample_ratio().abs() < f64::EPSILON);
        let disabled = load_file(
            "telemetry-env-disabled",
            input,
            env_from(&[("NARADA_TELEMETRY_OTLP_ENDPOINT", "")]),
        )
        .unwrap();
        assert_eq!(disabled.telemetry.otlp_endpoint(), None);
    }

    #[test]
    fn telemetry_rejects_invalid_values_without_echoing_them() {
        for (name, value) in [
            ("NARADA_TELEMETRY_OTLP_ENDPOINT", "ftp://value-sentinel"),
            (
                "NARADA_TELEMETRY_OTLP_ENDPOINT",
                "http://user:value-sentinel@host",
            ),
            (
                "NARADA_TELEMETRY_OTLP_ENDPOINT",
                "http://host/?value-sentinel",
            ),
            ("NARADA_TELEMETRY_OTLP_HEADERS", "value-sentinel"),
            ("NARADA_TELEMETRY_OTLP_HEADERS", "bad name=value-sentinel"),
            ("NARADA_TELEMETRY_OTLP_HEADERS", "x=value-sentinel\u{7f}"),
            ("NARADA_TELEMETRY_OTLP_HEADERS", "x="),
            ("NARADA_TELEMETRY_SERVICE_NAME", ""),
            ("NARADA_TELEMETRY_SERVICE_NAME", "value sentinel"),
            ("NARADA_TELEMETRY_SAMPLE_RATIO", "1.5"),
            ("NARADA_TELEMETRY_SAMPLE_RATIO", "NaN"),
            ("NARADA_TELEMETRY_SAMPLE_RATIO", "value-sentinel"),
        ] {
            let error = Config::load_with_env(None, env_from(&[(name, value)])).unwrap_err();
            let message = error.to_string();
            assert!(message.contains(name), "{message}");
            assert!(!message.contains("sentinel"), "{message}");
        }
        let long = "a".repeat(129);
        assert!(
            Config::load_with_env(None, env_from(&[("NARADA_TELEMETRY_SERVICE_NAME", &long)]))
                .is_err()
        );
        for (input, expected) in [
            (
                "[telemetry]\notlp_endpoint = 'ftp://value-sentinel'",
                "telemetry.otlp_endpoint",
            ),
            (
                "[telemetry]\notlp_headers = 'value-sentinel'",
                "telemetry.otlp_headers",
            ),
            ("[telemetry]\nservice_name = ''", "telemetry.service_name"),
            ("[telemetry]\nsample_ratio = -0.1", "telemetry.sample_ratio"),
        ] {
            let error = load_file("telemetry-invalid", input, no_env).unwrap_err();
            let message = error.to_string();
            assert!(message.contains(expected), "{message}");
            assert!(!message.contains("sentinel"), "{message}");
        }
    }

    #[test]
    fn serve_with_storage_requires_an_empty_toml_catalog() {
        let storage = "[storage]\nsqlite_path = 'placeholder.db'\n";
        let price = "[[pricing]]\nprovider = 'openai'\nmodel = 'm'\n\
                     effective_from = 2026-01-01T00:00:00Z\ninput_per_million = '1'\n\
                     output_per_million = '2'\n";
        for (catalog, section, pronoun) in [
            (tenancy(""), "organizations", "them"),
            (
                format!("[[models]]\nname = 'a'\n{MODEL_DEPLOYMENT}"),
                "models",
                "them",
            ),
            (price.to_owned(), "pricing", "it"),
        ] {
            // Loading succeeds, so that `narada db import` can read the file.
            let config = load_file(
                "serve-storage-catalog",
                &format!("{storage}{catalog}"),
                no_env,
            )
            .unwrap();
            assert!(!config.catalog().is_empty());
            let error = config.check_serve().unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    "invalid configuration: {section} must be empty when storage.sqlite_path \
                     is set; copy {pronoun} into the database with narada db import"
                )
            );
            // Without storage the TOML catalog serves.
            load_file("serve-no-storage-catalog", &catalog, no_env)
                .unwrap()
                .check_serve()
                .unwrap();
        }
        // Organizations are reported before models and pricing.
        let config = load_file(
            "serve-storage-all",
            &format!(
                "{storage}{}[[models]]\nname = 'a'\n{MODEL_DEPLOYMENT}{price}",
                tenancy("")
            ),
            no_env,
        )
        .unwrap();
        assert!(
            config
                .check_serve()
                .unwrap_err()
                .to_string()
                .contains(": organizations must be empty")
        );
    }

    #[test]
    fn serve_rejects_admin_keys_that_equal_virtual_keys() {
        let storage = "[storage]\nsqlite_path = 'placeholder.db'\n";
        let input = format!(
            "{storage}{}{}{}",
            admin_key_toml("ops", &hash(2)),
            admin_key_toml("shared", &hash(1)),
            tenancy(&key_toml("k", 1)),
        );
        let config = load_file("serve-shared-hash", &input, no_env).unwrap();
        let error = config.check_serve().unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid admin.keys[1].sha256; expected a sha256 different from every virtual key sha256"
        );
        assert_omits_value(&error, &hash(1));

        let input = format!("{storage}{}", tenancy(&key_toml("k", 1)));
        let config = load_file(
            "serve-shared-hash-env",
            &input,
            env_from(&[("NARADA_ADMIN_KEYS", &format!("ops:{}", hash(1)))]),
        )
        .unwrap();
        let error = config.check_serve().unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid value for NARADA_ADMIN_KEYS; expected a sha256 different from every \
             virtual key sha256"
        );
        assert_omits_value(&error, &hash(1));
    }

    #[test]
    fn storage_satisfies_gateway_access_for_provider_enablement() {
        use ProviderEnablement::{Disabled, Enabled};

        let storage = "[storage]\nsqlite_path = 'placeholder.db'\n";
        let openai = ("NARADA_OPENAI_API_KEY", "openai-key-placeholder");
        let config = load_file("storage-enablement", storage, env_from(&[openai])).unwrap();
        assert_eq!(config.openai_enablement(), Enabled);
        assert_eq!(config.enablement(Provider::OpenAi), Enabled);
        // Provider credentials are still required, and named alone.
        assert_eq!(
            config.anthropic_enablement(),
            Disabled {
                missing_settings: "NARADA_ANTHROPIC_API_KEY"
            }
        );
        assert_eq!(
            config.enablement(Provider::Anthropic),
            config.anthropic_enablement()
        );

        // Setting the path through the environment counts too; without
        // storage, Milestone 6 enablement is unchanged.
        let config = Config::load_with_env(
            None,
            env_from(&[openai, ("NARADA_STORAGE_SQLITE_PATH", "placeholder.db")]),
        )
        .unwrap();
        assert_eq!(config.openai_enablement(), Enabled);
        let config = Config::load_with_env(None, env_from(&[openai])).unwrap();
        assert_eq!(
            config.openai_enablement(),
            Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS"
            }
        );
    }

    #[test]
    fn the_catalog_can_be_taken_from_the_configuration() {
        let mut config =
            Config::parse_file(Path::new("test.toml"), &tenancy(&key_toml("k", 1))).unwrap();
        let catalog = config.take_catalog();
        assert_eq!(catalog.organizations().len(), 1);
        assert!(config.catalog().is_empty());
    }

    const WEBHOOK_SECRET: &str = "webhook-secret-sentinel-0123456789abcdef";

    fn webhook_toml(name: &str, extra: &str) -> String {
        format!(
            "[[webhooks]]\nname = '{name}'\nurl = 'https://hooks.example.com/{name}'\n\
             events = ['usage']\n{extra}\n"
        )
    }

    fn webhook_env(name: &str) -> Result<String, VarError> {
        if name.starts_with("NARADA_WEBHOOK_") {
            Ok(WEBHOOK_SECRET.to_owned())
        } else {
            Err(VarError::NotPresent)
        }
    }

    #[test]
    fn webhook_example_can_be_uncommented_and_loaded() {
        let input = uncomment_example_block("# [[webhooks]]");
        assert!(input.contains("\n[[webhooks]]\n"));
        let error = load_file("webhook-example-missing", &input, no_env).unwrap_err();
        assert_eq!(
            error.to_string(),
            "missing NARADA_WEBHOOK_BILLING_SECRET; expected a webhook signing secret of 32 \
             to 1024 visible ASCII characters"
        );
        let config = load_file("webhook-example", &input, webhook_env).unwrap();
        let [webhook] = config.webhooks.as_slice() else {
            panic!("expected one webhook");
        };
        assert_eq!(&*webhook.name, "billing");
        assert_eq!(webhook.url, "https://billing.example.com/narada");
        assert_eq!(webhook.events, [webhooks::EventKind::Usage]);
        assert_eq!(webhook.secret.as_ref().unwrap().expose(), WEBHOOK_SECRET);
        // The example states the defaults.
        let defaults = &load_file(
            "webhook-defaults",
            &webhook_toml("billing", ""),
            webhook_env,
        )
        .unwrap()
        .webhooks[0];
        assert_eq!(
            (
                webhook.batch_max_events,
                webhook.flush,
                webhook.queue_capacity,
                webhook.max_retries,
                webhook.timeout
            ),
            (
                defaults.batch_max_events,
                defaults.flush,
                defaults.queue_capacity,
                defaults.max_retries,
                defaults.timeout
            )
        );
        assert_eq!(
            (
                defaults.batch_max_events,
                defaults.flush,
                defaults.queue_capacity,
                defaults.max_retries,
                defaults.timeout
            ),
            (
                100,
                Duration::from_secs(1),
                10_000,
                5,
                Duration::from_secs(10)
            )
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains(WEBHOOK_SECRET));
        assert!(!debug.contains("billing.example.com"));
    }

    #[test]
    fn webhooks_accept_inclusive_bounds() {
        let mut input = webhook_toml(
            "a",
            "batch_max_events = 1\nflush_millis = 50\nqueue_capacity = 1\n\
             max_retries = 0\ntimeout_seconds = 1",
        );
        input.push_str(&webhook_toml(
            &format!("b{}", "_9".repeat(15) + "z"),
            "batch_max_events = 1000\nflush_millis = 60000\nqueue_capacity = 1000000\n\
             max_retries = 20\ntimeout_seconds = 300",
        ));
        for index in 0..6 {
            input.push_str(&webhook_toml(&format!("w{index}"), ""));
        }
        let config = load_file("webhook-bounds", &input, webhook_env).unwrap();
        assert_eq!(config.webhooks.len(), 8);
        assert_eq!(config.webhooks[1].name.len(), 32);
        assert_eq!(config.webhooks[1].timeout, Duration::from_secs(300));

        input.push_str(&webhook_toml("w9", ""));
        let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid configuration: at most 8 webhooks may be configured"
        );
    }

    #[test]
    fn webhook_entries_report_the_indexed_field_without_values() {
        let url = "a URL";
        for (input, path, expected, sentinel) in [
            (
                webhook_toml("Billing_Sentinel", ""),
                "webhooks[0].name",
                webhooks::config::NAME_EXPECTED,
                "Billing_Sentinel",
            ),
            (
                webhook_toml("x", "") + &webhook_toml("x", ""),
                "webhooks[1].name",
                "a name unique among webhooks",
                "unique-sentinel",
            ),
            (
                "[[webhooks]]\nname = 'a'\nurl = 'http://hooks-sentinel.example.com/'\n\
                 events = ['usage']\n"
                    .to_owned(),
                "webhooks[0].url",
                url,
                "hooks-sentinel",
            ),
            (
                "[[webhooks]]\nname = 'a'\nurl = 'https://h.example.com/?token=sentinel'\n\
                 events = ['usage']\n"
                    .to_owned(),
                "webhooks[0].url",
                url,
                "sentinel",
            ),
            (
                "[[webhooks]]\nname = 'a'\nurl = 'https://h.example.com/'\nevents = []\n"
                    .to_owned(),
                "webhooks[0].events",
                "a nonempty list of unique events: \"usage\" or \"audit\"",
                "sentinel",
            ),
            (
                "[[webhooks]]\nname = 'a'\nurl = 'https://h.example.com/'\n\
                 events = ['usage', 'usage']\n"
                    .to_owned(),
                "webhooks[0].events",
                "a nonempty list of unique events: \"usage\" or \"audit\"",
                "sentinel",
            ),
            (
                webhook_toml("a", "batch_max_events = 1001"),
                "webhooks[0].batch_max_events",
                "an integer from 1 to 1000",
                "1001",
            ),
            (
                webhook_toml("a", "batch_max_events = 0"),
                "webhooks[0].batch_max_events",
                "an integer from 1 to 1000",
                "sentinel",
            ),
            (
                webhook_toml("a", "flush_millis = 49"),
                "webhooks[0].flush_millis",
                "an integer from 50 to 60000",
                "49",
            ),
            (
                webhook_toml("a", "flush_millis = 60001"),
                "webhooks[0].flush_millis",
                "an integer from 50 to 60000",
                "60001",
            ),
            (
                webhook_toml("a", "queue_capacity = 0"),
                "webhooks[0].queue_capacity",
                "an integer from 1 to 1000000",
                "sentinel",
            ),
            (
                webhook_toml("a", "queue_capacity = 1000001"),
                "webhooks[0].queue_capacity",
                "an integer from 1 to 1000000",
                "1000001",
            ),
            (
                webhook_toml("a", "max_retries = 21"),
                "webhooks[0].max_retries",
                "an integer from 0 to 20",
                "21",
            ),
            (
                webhook_toml("a", "timeout_seconds = 0"),
                "webhooks[0].timeout_seconds",
                "an integer from 1 to 300",
                "sentinel",
            ),
            (
                webhook_toml("a", "timeout_seconds = 301"),
                "webhooks[0].timeout_seconds",
                "an integer from 1 to 300",
                "301",
            ),
        ] {
            let expected = if expected == url {
                "an absolute https URL, or an http URL with a loopback host, with a host and \
                 without user info, query, or fragment"
            } else {
                expected
            };
            assert_invalid_entry(&input, path, expected, sentinel);
        }
        // Unknown fields and event names are TOML errors without values.
        for input in [
            webhook_toml("a", "headers_sentinel = 1"),
            "[[webhooks]]\nname = 'a'\nurl = 'https://h.example.com/'\n\
             events = ['sentinel']\n"
                .to_owned(),
            "[[webhooks]]\nname = 'a'\nevents = ['usage']\n".to_owned(),
        ] {
            let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
            assert!(matches!(error, ConfigError::Toml { .. }), "{input}");
            assert_omits_value(&error, "sentinel");
        }
    }

    #[test]
    fn webhook_secrets_come_only_from_the_environment() {
        let input = webhook_toml("billing", "secret = 'toml-secret-sentinel'");
        let error = Config::parse_file(Path::new("test.toml"), &input).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid webhooks[0].secret; secrets are not read from the file, set \
             NARADA_WEBHOOK_BILLING_SECRET in the environment"
        );
        assert_omits_value(&error, "toml-secret-sentinel");

        let input = webhook_toml("bill_2", "");
        for value in [
            "short-secret-sentinel".to_owned(),
            format!("{}\u{1}", "s".repeat(40)),
            "secret sentinel with spaces in it, long enough".to_owned(),
            "x".repeat(1025),
        ] {
            let pairs = [("NARADA_WEBHOOK_BILL_2_SECRET", value.as_str())];
            let error = load_file("webhook-secret", &input, env_from(&pairs)).unwrap_err();
            assert!(matches!(
                &error,
                ConfigError::InvalidNamedEnv { name, .. } if name == "NARADA_WEBHOOK_BILL_2_SECRET"
            ));
            assert_omits_value(&error, &value);
        }
        for value in ["s".repeat(32), "~".repeat(1024)] {
            let pairs = [("NARADA_WEBHOOK_BILL_2_SECRET", value.as_str())];
            let config = load_file("webhook-secret-ok", &input, env_from(&pairs)).unwrap();
            assert_eq!(config.webhooks[0].secret.as_ref().unwrap().expose(), value);
        }
    }

    #[test]
    fn audit_webhooks_require_storage() {
        let input = "[[webhooks]]\nname = 'audit'\nurl = 'http://127.0.0.1:8080/hook'\n\
                     events = ['usage', 'audit']\n";
        let error = load_file("webhook-audit", input, webhook_env).unwrap_err();
        assert!(matches!(
            &error,
            ConfigError::InvalidEntry { path, .. } if path == "webhooks[0].events"
        ));
        let with_storage = |name: &str| match name {
            "NARADA_STORAGE_SQLITE_PATH" => Ok("/var/lib/narada/narada.db".to_owned()),
            name => webhook_env(name),
        };
        let config = load_file("webhook-audit-storage", input, with_storage).unwrap();
        assert!(config.webhooks[0].wants(webhooks::EventKind::Audit));
    }

    #[test]
    fn inbound_tls_config_validates_toml_and_env_overrides() {
        // Default: TLS disabled.
        let cfg = Config::default();
        assert!(!cfg.server.tls().is_enabled());
        assert!(!cfg.admin.tls().is_enabled());

        // Partial TLS config rejected.
        for (input, path) in [
            (
                "[server.tls]\ncert_path = '/tmp/c.pem'\n",
                "server.tls.key_path",
            ),
            (
                "[server.tls]\nkey_path = '/tmp/k.pem'\n",
                "server.tls.cert_path",
            ),
            (
                "[server.tls]\nclient_ca_path = '/tmp/ca.pem'\n",
                "server.tls.client_ca_path",
            ),
            (
                "[admin.tls]\ncert_path = '/tmp/c.pem'\n",
                "admin.tls.key_path",
            ),
        ] {
            let err = load_file("tls", input, no_env).unwrap_err();
            assert!(
                matches!(&err, ConfigError::InvalidEntry { path: p, .. } if p == path),
                "{input}: {err:?}"
            );
        }

        // Valid TOML + env overrides.
        let cfg = Config::load_with_env(
            None,
            env_from(&[
                ("NARADA_SERVER_TLS_CERT_PATH", "/etc/narada/server.crt"),
                ("NARADA_SERVER_TLS_KEY_PATH", "/etc/narada/server.key"),
                ("NARADA_SERVER_TLS_CLIENT_CA_PATH", "/etc/narada/ca.crt"),
                ("NARADA_ADMIN_TLS_CERT_PATH", "/etc/narada/admin.crt"),
                ("NARADA_ADMIN_TLS_KEY_PATH", "/etc/narada/admin.key"),
            ]),
        )
        .unwrap();
        assert!(cfg.server.tls().is_enabled());
        assert_eq!(
            cfg.server.tls().client_ca_path(),
            Some(Path::new("/etc/narada/ca.crt"))
        );
        assert!(cfg.admin.tls().is_enabled());
        assert!(cfg.admin.tls().client_ca_path().is_none());
    }
}
