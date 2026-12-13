//! Custom providers (`[providers.custom.<name>]`, Milestone 12): a name, a
//! dialect, an endpoint, an auth style, static headers, and transport
//! settings. The credential comes only from
//! `NARADA_PROVIDER_<NAME>_API_KEY`. Errors name the setting, never a value.

use std::{collections::BTreeMap, env::VarError, fmt, net::IpAddr, time::Duration};

use axum::http::{HeaderName, HeaderValue, Uri};
use serde::Deserialize;

use super::{
    CONNECT_TIMEOUT_RANGE, ConfigError, POOL_IDLE_TIMEOUT_RANGE, POOL_MAX_IDLE_RANGE,
    ProviderEnablement, RESPONSE_HEADER_TIMEOUT_RANGE, Secret, apply_override, parse_secret,
    valid_provider_base_url,
};
use crate::providers::{
    Auth,
    capabilities::Dialect,
    registry::{self, MAX_CUSTOM_PROVIDERS, Registry},
    sigv4::AwsCredentials,
};

/// The most static headers of one custom provider.
const MAX_HEADERS: usize = 16;
const MAX_HEADER_VALUE_BYTES: usize = 256;

pub(crate) const NAME_EXPECTED: &str = "provider names of 1 to 32 characters from a-z, 0-9, or '_', \
     starting with a letter, other than openai and anthropic";
pub(crate) const BASE_URL_EXPECTED: &str = "an absolute https URL, or http for a loopback host, \
     with a host and without user info, query, or fragment";
pub(crate) const HEADER_NAMES_EXPECTED: &str = "unique valid HTTP header names other than \
     hop-by-hop headers, authorization, x-api-key, host, content-length, and x-narada-*";
pub(crate) const HEADER_VALUES_EXPECTED: &str =
    "values of 1 to 256 visible ASCII characters, with spaces only between them";
pub(crate) const CREDENTIAL_EXPECTED: &str = "1 to 1024 visible ASCII characters";
pub(crate) const CREDENTIAL_WITH_NO_AUTH: &str = "unset because the provider's auth is none";
pub(crate) const REGION_EXPECTED: &str =
    "1 to 64 characters from a-z, 0-9, or '-', starting with a letter";

/// Header names that static headers must not set: hop-by-hop headers and
/// the ones Narada generates.
const RESERVED_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "authorization",
    "x-api-key",
    "host",
    "content-length",
];

#[derive(Clone, Copy, Debug, Deserialize)]
enum DialectSetting {
    #[serde(rename = "openai")]
    OpenAi,
    #[serde(rename = "anthropic")]
    Anthropic,
    #[serde(rename = "gemini")]
    Gemini,
    #[serde(rename = "bedrock")]
    Bedrock,
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum AuthSetting {
    #[serde(rename = "bearer")]
    Bearer,
    #[serde(rename = "x-api-key")]
    ApiKey,
    #[serde(rename = "x-goog-api-key")]
    GoogApiKey,
    #[serde(rename = "aws-sigv4")]
    AwsSigV4,
    #[serde(rename = "none")]
    None,
}

const fn default_connect_timeout() -> u64 {
    10
}

const fn default_response_header_timeout() -> u64 {
    600
}

const fn default_pool_idle_timeout() -> u64 {
    90
}

const fn default_pool_max_idle() -> usize {
    32
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProviderPreset {
    /// Google Gemini OpenAI-compatible endpoint.
    Gemini,
    /// Google Gemini native `generateContent` endpoint (`x-goog-api-key`).
    GeminiNative,
    /// Amazon Bedrock Runtime native `Converse` endpoint (`aws-sigv4`).
    Bedrock,
    /// Alibaba Qwen (DashScope International OpenAI-compatible endpoint).
    Qwen,
    /// Alibaba Qwen (DashScope China OpenAI-compatible endpoint).
    QwenCn,
    /// Local Ollama server (`http://127.0.0.1:11434/v1`, no auth).
    Ollama,
    /// Local vLLM server (`http://127.0.0.1:8000/v1`, no auth).
    Vllm,
    /// Local LM Studio server (`http://127.0.0.1:1234/v1`, no auth).
    Lmstudio,
    /// Local llama.cpp server (`http://127.0.0.1:8080/v1`, no auth).
    Llamacpp,
    /// Groq OpenAI-compatible endpoint.
    Groq,
    /// OpenRouter OpenAI-compatible endpoint.
    Openrouter,
    /// DeepSeek OpenAI-compatible endpoint.
    Deepseek,
    /// Together AI OpenAI-compatible endpoint.
    Together,
    /// Fireworks AI OpenAI-compatible endpoint.
    Fireworks,
}

impl ProviderPreset {
    const fn defaults(self) -> (DialectSetting, &'static str, AuthSetting) {
        match self {
            Self::Gemini => (
                DialectSetting::OpenAi,
                "https://generativelanguage.googleapis.com/v1beta/openai",
                AuthSetting::Bearer,
            ),
            Self::GeminiNative => (
                DialectSetting::Gemini,
                "https://generativelanguage.googleapis.com/v1beta",
                AuthSetting::GoogApiKey,
            ),
            Self::Bedrock => (
                DialectSetting::Bedrock,
                "https://bedrock-runtime.us-east-1.amazonaws.com",
                AuthSetting::AwsSigV4,
            ),
            Self::Qwen => (
                DialectSetting::OpenAi,
                "https://dashscope-intl.aliyuncs.com/compatible-mode/v1",
                AuthSetting::Bearer,
            ),
            Self::QwenCn => (
                DialectSetting::OpenAi,
                "https://dashscope.aliyuncs.com/compatible-mode/v1",
                AuthSetting::Bearer,
            ),
            Self::Ollama => (
                DialectSetting::OpenAi,
                "http://127.0.0.1:11434/v1",
                AuthSetting::None,
            ),
            Self::Vllm => (
                DialectSetting::OpenAi,
                "http://127.0.0.1:8000/v1",
                AuthSetting::None,
            ),
            Self::Lmstudio => (
                DialectSetting::OpenAi,
                "http://127.0.0.1:1234/v1",
                AuthSetting::None,
            ),
            Self::Llamacpp => (
                DialectSetting::OpenAi,
                "http://127.0.0.1:8080/v1",
                AuthSetting::None,
            ),
            Self::Groq => (
                DialectSetting::OpenAi,
                "https://api.groq.com/openai/v1",
                AuthSetting::Bearer,
            ),
            Self::Openrouter => (
                DialectSetting::OpenAi,
                "https://openrouter.ai/api/v1",
                AuthSetting::Bearer,
            ),
            Self::Deepseek => (
                DialectSetting::OpenAi,
                "https://api.deepseek.com/v1",
                AuthSetting::Bearer,
            ),
            Self::Together => (
                DialectSetting::OpenAi,
                "https://api.together.xyz/v1",
                AuthSetting::Bearer,
            ),
            Self::Fireworks => (
                DialectSetting::OpenAi,
                "https://api.fireworks.ai/inference/v1",
                AuthSetting::Bearer,
            ),
        }
    }
}

/// One `[providers.custom.<name>]` table.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CustomProviderConfig {
    #[serde(default)]
    preset: Option<ProviderPreset>,
    #[serde(default)]
    dialect: Option<DialectSetting>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    auth: Option<AuthSetting>,
    /// AWS region (required for `auth = "aws-sigv4"`, defaults to `us-east-1`
    /// for `preset = "bedrock"`).
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default = "default_connect_timeout")]
    connect_timeout_seconds: u64,
    #[serde(default = "default_response_header_timeout")]
    response_header_timeout_seconds: u64,
    #[serde(default = "default_pool_idle_timeout")]
    pool_idle_timeout_seconds: u64,
    #[serde(default = "default_pool_max_idle")]
    pool_max_idle_per_host: usize,
    /// Resolved dialect (explicit or from `preset`), set during validation.
    #[serde(skip)]
    resolved_dialect: Option<DialectSetting>,
    /// Resolved base URL without trailing `/`, set during validation/env load.
    #[serde(skip)]
    resolved_base_url: String,
    /// Resolved auth mode (explicit or from `preset`), set during validation.
    #[serde(skip)]
    resolved_auth: Option<AuthSetting>,
    /// Resolved AWS region (when configured or defaulted by `preset = "bedrock"`).
    #[serde(skip)]
    resolved_region: Option<String>,
    /// From the environment only.
    #[serde(skip)]
    api_key: Option<Secret>,
    /// AWS SigV4 credentials from the environment only.
    #[serde(skip)]
    aws_access_key_id: Option<Secret>,
    #[serde(skip)]
    aws_secret_access_key: Option<Secret>,
    #[serde(skip)]
    aws_session_token: Option<Secret>,
    /// `headers`, validated.
    #[serde(skip)]
    static_headers: Vec<(HeaderName, HeaderValue)>,
}

impl fmt::Debug for CustomProviderConfig {
    /// Header values and credentials are never logged.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CustomProviderConfig")
            .field("preset", &self.preset)
            .field("dialect", &self.resolved_dialect.or(self.dialect))
            .field("auth", &self.resolved_auth.or(self.auth))
            .field("region", &self.resolved_region)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("api_key", &self.api_key)
            .field("aws_access_key_id", &self.aws_access_key_id)
            .field("aws_secret_access_key", &self.aws_secret_access_key)
            .field("aws_session_token", &self.aws_session_token)
            .finish_non_exhaustive()
    }
}

impl CustomProviderConfig {
    pub(crate) fn dialect(&self) -> Dialect {
        match self
            .resolved_dialect
            .or(self.dialect)
            .unwrap_or(DialectSetting::OpenAi)
        {
            DialectSetting::OpenAi => Dialect::OpenAi,
            DialectSetting::Anthropic => Dialect::Anthropic,
            DialectSetting::Gemini => Dialect::Gemini,
            DialectSetting::Bedrock => Dialect::Bedrock,
        }
    }

    pub(crate) fn auth(&self) -> Auth {
        match self
            .resolved_auth
            .or(self.auth)
            .unwrap_or(AuthSetting::None)
        {
            AuthSetting::Bearer => Auth::Bearer,
            AuthSetting::ApiKey => Auth::ApiKey,
            AuthSetting::GoogApiKey => Auth::GoogApiKey,
            AuthSetting::AwsSigV4 => Auth::AwsSigV4,
            AuthSetting::None => Auth::None,
        }
    }

    /// Validated, without a trailing `/`.
    pub(crate) fn base_url(&self) -> &str {
        &self.resolved_base_url
    }

    pub(crate) fn api_key(&self) -> Option<&Secret> {
        self.api_key.as_ref()
    }

    pub(crate) fn aws_credentials(&self) -> Option<AwsCredentials<'_>> {
        Some(AwsCredentials {
            access_key_id: self.aws_access_key_id.as_ref()?.expose(),
            secret_access_key: self.aws_secret_access_key.as_ref()?.expose(),
            session_token: self.aws_session_token.as_ref().map(Secret::expose),
            region: self.resolved_region.as_deref()?,
        })
    }

    /// The validated static headers, with lowercase names.
    pub(crate) fn headers(&self) -> &[(HeaderName, HeaderValue)] {
        &self.static_headers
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

    /// Enabled with a credential, or with `auth = "none"`, and gateway
    /// access as for the built-in providers.
    pub(crate) fn enablement(&self, name: &str, gateway_access: bool) -> ProviderEnablement {
        let mut missing: Vec<&str> = Vec::new();
        if !gateway_access {
            missing.push("NARADA_GATEWAY_API_KEYS");
        }
        match self.auth() {
            Auth::None => {}
            Auth::Bearer | Auth::ApiKey | Auth::GoogApiKey => {
                if self.api_key.is_none() {
                    missing.push(registry::credential_env(name));
                }
            }
            Auth::AwsSigV4 => {
                if self.aws_access_key_id.is_none() {
                    missing.push(registry::aws_access_key_env(name));
                }
                if self.aws_secret_access_key.is_none() {
                    missing.push(registry::aws_secret_key_env(name));
                }
            }
        }
        if missing.is_empty() {
            ProviderEnablement::Enabled
        } else {
            ProviderEnablement::Disabled {
                missing_settings: registry::intern(&missing.join(", ")),
            }
        }
    }

    /// Validates the table of provider `name`, whose name is valid.
    fn validate(&mut self, name: &str) -> Result<(), ConfigError> {
        let invalid = |field: &str, expected| ConfigError::InvalidEntry {
            path: format!("providers.custom.{name}.{field}"),
            expected,
        };
        let defaults = self.preset.map(ProviderPreset::defaults);
        let dialect = self
            .dialect
            .or_else(|| defaults.map(|(d, _, _)| d))
            .ok_or_else(|| {
                invalid(
                    "dialect",
                    "'openai', 'anthropic', 'gemini', or 'bedrock' (or set preset)",
                )
            })?;
        let auth = self
            .auth
            .or_else(|| defaults.map(|(_, _, a)| a))
            .ok_or_else(|| {
                invalid(
                    "auth",
                    "'bearer', 'x-api-key', 'x-goog-api-key', 'aws-sigv4', or 'none' (or set preset)",
                )
            })?;
        let region = match &self.region {
            Some(region) => {
                if !valid_region(region) {
                    return Err(invalid("region", REGION_EXPECTED));
                }
                Some(region.clone())
            }
            None if self.preset == Some(ProviderPreset::Bedrock) => Some("us-east-1".to_owned()),
            None => None,
        };
        if matches!(auth, AuthSetting::AwsSigV4) && region.is_none() {
            return Err(invalid("region", REGION_EXPECTED));
        }
        let mut base_url = self
            .base_url
            .clone()
            .or_else(|| {
                if self.preset == Some(ProviderPreset::Bedrock)
                    && let Some(ref region) = region
                {
                    return Some(format!("https://bedrock-runtime.{region}.amazonaws.com"));
                }
                defaults.map(|(_, url, _)| url.to_owned())
            })
            .ok_or_else(|| invalid("base_url", BASE_URL_EXPECTED))?;
        if !valid_custom_base_url(&base_url) {
            return Err(invalid("base_url", BASE_URL_EXPECTED));
        }
        if base_url.ends_with('/') {
            base_url.pop();
        }
        self.resolved_dialect = Some(dialect);
        self.resolved_auth = Some(auth);
        self.resolved_region = region;
        self.resolved_base_url = base_url;
        for (valid, field, expected) in [
            (
                CONNECT_TIMEOUT_RANGE.contains(&self.connect_timeout_seconds),
                "connect_timeout_seconds",
                "an integer from 1 to 300",
            ),
            (
                RESPONSE_HEADER_TIMEOUT_RANGE.contains(&self.response_header_timeout_seconds),
                "response_header_timeout_seconds",
                "an integer from 1 to 3600",
            ),
            (
                POOL_IDLE_TIMEOUT_RANGE.contains(&self.pool_idle_timeout_seconds),
                "pool_idle_timeout_seconds",
                "an integer from 1 to 3600",
            ),
            (
                POOL_MAX_IDLE_RANGE.contains(&self.pool_max_idle_per_host),
                "pool_max_idle_per_host",
                "an integer from 0 to 1024",
            ),
        ] {
            if !valid {
                return Err(invalid(field, expected));
            }
        }
        if self.headers.len() > MAX_HEADERS {
            return Err(invalid("headers", "at most 16 headers"));
        }
        let mut headers: Vec<(HeaderName, HeaderValue)> = Vec::with_capacity(self.headers.len());
        for (header, value) in &self.headers {
            let name = HeaderName::from_bytes(header.as_bytes())
                .ok()
                .filter(|name| {
                    !RESERVED_HEADERS.contains(&name.as_str())
                        && !name.as_str().starts_with("x-narada-")
                        && headers.iter().all(|(seen, _)| seen != name)
                })
                .ok_or_else(|| invalid("headers", HEADER_NAMES_EXPECTED))?;
            let value = Some(value)
                .filter(|value| valid_header_value(value))
                .and_then(|value| HeaderValue::from_str(value).ok())
                .ok_or_else(|| invalid("headers", HEADER_VALUES_EXPECTED))?;
            headers.push((name, value));
        }
        self.static_headers = headers;
        Ok(())
    }
}

fn valid_region(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_header_value(value: &str) -> bool {
    (1..=MAX_HEADER_VALUE_BYTES).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_graphic() || byte == b' ')
        && !value.starts_with(' ')
        && !value.ends_with(' ')
}

/// The Milestone 2 base URL rules, with `http` only for loopback hosts.
fn valid_custom_base_url(value: &str) -> bool {
    if !valid_provider_base_url(value) {
        return false;
    }
    let Ok(uri) = value.parse::<Uri>() else {
        return false;
    };
    match uri.scheme_str() {
        Some("https") => true,
        Some("http") => uri.host().is_some_and(|host| {
            let host = host.trim_start_matches('[').trim_end_matches(']');
            host.eq_ignore_ascii_case("localhost")
                || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }),
        _ => false,
    }
}

/// Validates every custom provider table: names, count, and settings. The
/// credentials are read later by [`load_credentials`].
///
/// # Errors
/// Returns the first invalid entry, by path.
pub(super) fn validate(
    custom: &mut BTreeMap<String, CustomProviderConfig>,
) -> Result<(), ConfigError> {
    if custom.len() > MAX_CUSTOM_PROVIDERS {
        return Err(ConfigError::InvalidEntry {
            path: "providers.custom".to_owned(),
            expected: "at most 64 custom providers",
        });
    }
    if !custom.keys().all(|name| registry::valid_custom_name(name)) {
        return Err(ConfigError::InvalidEntry {
            path: "providers.custom".to_owned(),
            expected: NAME_EXPECTED,
        });
    }
    custom
        .iter_mut()
        .try_for_each(|(name, provider)| provider.validate(name))
}

/// The registry of the built-ins and the validated `custom` providers.
pub(super) fn registry(custom: &BTreeMap<String, CustomProviderConfig>) -> Registry {
    Registry::with_custom(
        custom
            .iter()
            .map(|(name, provider)| (name.as_str(), provider.dialect())),
    )
}

/// Reads each validated provider's credential from the environment.
///
/// # Errors
/// Returns an error naming the variable when it is invalid, not Unicode, or
/// set for a provider whose auth is `none`.
pub(super) fn load_credentials(
    custom: &mut BTreeMap<String, CustomProviderConfig>,
    lookup: impl Fn(&str) -> Result<String, VarError>,
) -> Result<(), ConfigError> {
    for (name, provider) in custom {
        let region_env = registry::region_env(name);
        let mut region_overridden = false;
        apply_override(
            &mut provider.resolved_region,
            &lookup,
            region_env,
            REGION_EXPECTED,
            |value| {
                let region = value.trim().to_owned();
                if !valid_region(&region) {
                    return Err(());
                }
                region_overridden = true;
                Ok(Some(region))
            },
        )?;
        if region_overridden
            && provider.preset == Some(ProviderPreset::Bedrock)
            && provider.base_url.is_none()
            && let Some(ref region) = provider.resolved_region
        {
            provider.resolved_base_url = format!("https://bedrock-runtime.{region}.amazonaws.com");
        }
        let base_url_env = registry::base_url_env(name);
        apply_override(
            &mut provider.resolved_base_url,
            &lookup,
            base_url_env,
            BASE_URL_EXPECTED,
            |value| {
                let mut url = value.trim().to_owned();
                if !valid_custom_base_url(&url) {
                    return Err(());
                }
                if url.ends_with('/') {
                    url.pop();
                }
                Ok(url)
            },
        )?;
        let env = registry::credential_env(name);
        apply_override(
            &mut provider.api_key,
            &lookup,
            env,
            CREDENTIAL_EXPECTED,
            |value| parse_secret(value, 1, 1024).map(Some),
        )?;
        if provider.auth() == Auth::None && provider.api_key.is_some() {
            return Err(ConfigError::InvalidEnv {
                name: env,
                expected: CREDENTIAL_WITH_NO_AUTH,
            });
        }
        if provider.auth() == Auth::AwsSigV4 {
            let access_env = registry::aws_access_key_env(name);
            apply_override(
                &mut provider.aws_access_key_id,
                &lookup,
                access_env,
                CREDENTIAL_EXPECTED,
                |value| parse_secret(value, 1, 1024).map(Some),
            )?;
            let secret_env = registry::aws_secret_key_env(name);
            apply_override(
                &mut provider.aws_secret_access_key,
                &lookup,
                secret_env,
                CREDENTIAL_EXPECTED,
                |value| parse_secret(value, 1, 1024).map(Some),
            )?;
            let session_env = registry::aws_session_token_env(name);
            apply_override(
                &mut provider.aws_session_token,
                &lookup,
                session_env,
                CREDENTIAL_EXPECTED,
                |value| parse_secret(value, 1, 4096).map(Some),
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use super::*;
    use crate::{config::Config, providers::capabilities::Provider};

    const GATEWAY_KEY: &str = "placeholder-gateway-key";
    const SENTINEL: &str = "custom-sentinel-value";

    fn parse(input: &str) -> Result<Config, ConfigError> {
        Config::parse_file(Path::new("test.toml"), input)
    }

    /// Loads `input` with the environment `pairs`, as `narada serve` does.
    fn load(test: &str, input: &str, pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let dir = std::env::temp_dir().join(format!("narada-custom-{test}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("narada.toml");
        fs::write(&file, input).unwrap();
        let result = Config::load_with_env(Some(&file), |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
                .ok_or(VarError::NotPresent)
        });
        fs::remove_dir_all(&dir).unwrap();
        result
    }

    fn table(name: &str, body: &str) -> String {
        format!(
            "[providers.custom.{name}]\ndialect = 'openai'\nbase_url = 'https://compatible.test/v1'\nauth = 'bearer'\n{body}\n"
        )
    }

    fn assert_entry(error: &ConfigError, path: &str, expected: &str) {
        assert!(
            matches!(error, ConfigError::InvalidEntry { path: reported, expected: wanted }
                if reported == path && *wanted == expected),
            "{error:?}"
        );
        assert!(!error.to_string().contains(SENTINEL));
    }

    #[test]
    fn loads_a_full_table_with_defaults_and_its_credential() {
        let input = "[providers.custom.groq]\n\
            dialect = 'openai'\n\
            base_url = 'https://api.groq.test/openai/v1/'\n\
            auth = 'bearer'\n\
            headers = { 'X-Team' = 'gateway one', 'x-route' = 'b' }\n\
            connect_timeout_seconds = 1\n\
            response_header_timeout_seconds = 3600\n\
            pool_idle_timeout_seconds = 3600\n\
            pool_max_idle_per_host = 0\n\
            [providers.custom.relay]\n\
            dialect = 'anthropic'\n\
            base_url = 'http://127.0.0.1:9000'\n\
            auth = 'none'\n";
        let config = load(
            "full",
            input,
            &[
                ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
                ("NARADA_PROVIDER_GROQ_API_KEY", "placeholder-groq-key"),
            ],
        )
        .unwrap();
        let custom: Vec<_> = config.custom_providers().collect();
        let [(groq, groq_settings), (relay, relay_settings)] = custom.as_slice() else {
            panic!("expected two custom providers");
        };
        assert_eq!((groq.name(), groq.dialect()), ("groq", Dialect::OpenAi));
        assert_eq!(relay.dialect(), Dialect::Anthropic);
        assert_eq!(groq_settings.base_url(), "https://api.groq.test/openai/v1");
        assert_eq!(groq_settings.auth(), Auth::Bearer);
        assert_eq!(
            groq_settings.api_key().unwrap().expose(),
            "placeholder-groq-key"
        );
        let headers: Vec<_> = groq_settings
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str(), value.to_str().unwrap()))
            .collect();
        assert_eq!(headers, [("x-team", "gateway one"), ("x-route", "b")]);
        assert_eq!(groq_settings.connect_timeout(), Duration::from_secs(1));
        assert_eq!(
            groq_settings.response_header_timeout(),
            Duration::from_secs(3600)
        );
        assert_eq!(groq_settings.pool_idle_timeout(), Duration::from_secs(3600));
        assert_eq!(groq_settings.pool_max_idle_per_host(), 0);
        assert_eq!(relay_settings.auth(), Auth::None);
        assert!(relay_settings.api_key().is_none());
        assert_eq!(relay_settings.connect_timeout(), Duration::from_secs(10));
        assert_eq!(
            relay_settings.response_header_timeout(),
            Duration::from_secs(600)
        );
        assert_eq!(relay_settings.pool_idle_timeout(), Duration::from_secs(90));
        assert_eq!(relay_settings.pool_max_idle_per_host(), 32);
        assert_eq!(config.enablement(*groq), ProviderEnablement::Enabled);
        assert_eq!(config.enablement(*relay), ProviderEnablement::Enabled);
        let names: Vec<_> = config
            .provider_registry()
            .iter()
            .map(Provider::name)
            .collect();
        assert_eq!(names, ["openai", "anthropic", "groq", "relay"]);
    }

    #[test]
    fn enablement_requires_the_credential_and_gateway_access() {
        let input = table("groq", "");
        let config = load("enablement", &input, &[]).unwrap();
        let groq = config.provider_registry().get("groq").unwrap();
        assert_eq!(
            config.enablement(groq),
            ProviderEnablement::Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS, NARADA_PROVIDER_GROQ_API_KEY"
            }
        );
        let config = load(
            "enablement",
            &input,
            &[("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY)],
        )
        .unwrap();
        assert_eq!(
            config.enablement(groq),
            ProviderEnablement::Disabled {
                missing_settings: "NARADA_PROVIDER_GROQ_API_KEY"
            }
        );
        let config = load(
            "enablement",
            &input,
            &[("NARADA_PROVIDER_GROQ_API_KEY", "k")],
        )
        .unwrap();
        assert_eq!(
            config.enablement(groq),
            ProviderEnablement::Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS"
            }
        );
        // Built-ins are unaffected by custom credentials.
        assert_eq!(
            config.openai_enablement(),
            ProviderEnablement::Disabled {
                missing_settings: "NARADA_GATEWAY_API_KEYS, NARADA_OPENAI_API_KEY"
            }
        );
    }

    #[test]
    fn credentials_come_only_from_the_environment_and_are_validated() {
        // A TOML credential is an unknown field.
        let input = table("groq", &format!("api_key = '{SENTINEL}'"));
        let error = parse(&input).unwrap_err();
        assert!(matches!(error, ConfigError::Toml { .. }), "{error:?}");
        assert!(!error.to_string().contains(SENTINEL));

        let input = table("groq", "");
        for value in ["", "has space", &"k".repeat(1025)] {
            let error = load(
                "credential",
                &input,
                &[("NARADA_PROVIDER_GROQ_API_KEY", value)],
            )
            .unwrap_err();
            assert!(matches!(
                error,
                ConfigError::InvalidEnv {
                    name: "NARADA_PROVIDER_GROQ_API_KEY",
                    expected: CREDENTIAL_EXPECTED
                }
            ));
        }
        let config = load(
            "credential",
            &input,
            &[("NARADA_PROVIDER_GROQ_API_KEY", &"k".repeat(1024))],
        )
        .unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains(&"k".repeat(1024)));
    }

    #[test]
    fn a_credential_with_auth_none_is_an_error() {
        let input = "[providers.custom.local]\ndialect = 'anthropic'\n\
            base_url = 'http://localhost:8080'\nauth = 'none'\n";
        let error = load(
            "none",
            input,
            &[("NARADA_PROVIDER_LOCAL_API_KEY", SENTINEL)],
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ConfigError::InvalidEnv {
                name: "NARADA_PROVIDER_LOCAL_API_KEY",
                expected: CREDENTIAL_WITH_NO_AUTH
            }
        ));
        assert!(!error.to_string().contains(SENTINEL));
    }

    #[test]
    fn names_are_validated_and_reserved() {
        for name in [
            "openai",
            "anthropic",
            "Groq",
            "1groq",
            "_groq",
            "gr-oq",
            &"a".repeat(33),
        ] {
            let input = table(&format!("'{name}'"), "");
            assert_entry(
                &parse(&input).unwrap_err(),
                "providers.custom",
                NAME_EXPECTED,
            );
        }
        for name in ["g", "groq_2", &"a".repeat(32)] {
            parse(&table(name, "")).unwrap();
        }
        let many: String = (0..=MAX_CUSTOM_PROVIDERS)
            .map(|index| table(&format!("p{index}"), ""))
            .collect();
        assert_entry(
            &parse(&many).unwrap_err(),
            "providers.custom",
            "at most 64 custom providers",
        );
        let most: String = (0..MAX_CUSTOM_PROVIDERS)
            .map(|index| table(&format!("p{index}"), ""))
            .collect();
        assert_eq!(
            parse(&most).unwrap().provider_registry().custom().count(),
            64
        );
    }

    #[test]
    fn base_urls_need_https_or_a_loopback_http_host() {
        for url in [
            "https://compatible.test/v1",
            "https://compatible.test:8443",
            "http://localhost:8080/v1",
            "http://127.0.0.1:9000",
            "http://127.8.0.1",
            "http://[::1]:9000",
        ] {
            let input = format!(
                "[providers.custom.p]\ndialect = 'openai'\nbase_url = '{url}'\nauth = 'none'\n"
            );
            parse(&input).unwrap_or_else(|error| panic!("{url}: {error}"));
        }
        for url in [
            "http://compatible.test/v1",
            "http://10.0.0.1",
            "ftp://localhost",
            "relative/path",
            "https://user@compatible.test",
            "https://compatible.test/?query=1",
            "https://compatible.test/#fragment",
            "",
        ] {
            let input = format!(
                "[providers.custom.p]\ndialect = 'openai'\nbase_url = '{url}'\nauth = 'none'\n"
            );
            assert_entry(
                &parse(&input).unwrap_err(),
                "providers.custom.p.base_url",
                BASE_URL_EXPECTED,
            );
        }
    }

    #[test]
    fn transport_settings_have_bounds() {
        for (field, below, above, expected) in [
            (
                "connect_timeout_seconds",
                "0",
                "301",
                "an integer from 1 to 300",
            ),
            (
                "response_header_timeout_seconds",
                "0",
                "3601",
                "an integer from 1 to 3600",
            ),
            (
                "pool_idle_timeout_seconds",
                "0",
                "3601",
                "an integer from 1 to 3600",
            ),
            (
                "pool_max_idle_per_host",
                "-1",
                "1025",
                "an integer from 0 to 1024",
            ),
        ] {
            let error = parse(&table("p", &format!("{field} = {above}"))).unwrap_err();
            assert_entry(&error, &format!("providers.custom.p.{field}"), expected);
            // Negative counts do not deserialize.
            assert!(parse(&table("p", &format!("{field} = {below}"))).is_err());
        }
    }

    #[test]
    fn tables_reject_unknown_fields_and_missing_required_fields() {
        for input in [
            table("p", "unknown = 1"),
            "[providers.custom.p]\ndialect = 'unknown_dialect'\nbase_url = 'https://a.test'\nauth = 'none'\n"
                .to_owned(),
            "[providers.custom.p]\ndialect = 'openai'\nbase_url = 'https://a.test'\nauth = 'basic'\n"
                .to_owned(),
            format!("[providers.custom.p]\npreset = '{SENTINEL}'\n"),
        ] {
            let err = parse(&input).unwrap_err();
            assert!(matches!(err, ConfigError::Toml { .. }), "{input}: {err:?}");
            assert!(!err.to_string().contains(SENTINEL));
        }
        assert_entry(
            &parse("[providers.custom.p]\nbase_url = 'https://a.test'\nauth = 'none'\n")
                .unwrap_err(),
            "providers.custom.p.dialect",
            "'openai', 'anthropic', 'gemini', or 'bedrock' (or set preset)",
        );
        assert_entry(
            &parse("[providers.custom.p]\ndialect = 'openai'\nauth = 'none'\n").unwrap_err(),
            "providers.custom.p.base_url",
            BASE_URL_EXPECTED,
        );
        assert_entry(
            &parse("[providers.custom.p]\ndialect = 'openai'\nbase_url = 'https://a.test'\n")
                .unwrap_err(),
            "providers.custom.p.auth",
            "'bearer', 'x-api-key', 'x-goog-api-key', 'aws-sigv4', or 'none' (or set preset)",
        );
    }

    #[test]
    fn gemini_native_and_bedrock_presets_validate_region_and_aws_credentials() {
        let gemini = load(
            "gemini-native",
            "[providers.custom.gemini]\npreset = 'gemini_native'\n",
            &[
                ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
                ("NARADA_PROVIDER_GEMINI_API_KEY", "placeholder-goog-key"),
            ],
        )
        .unwrap();
        let (provider, settings) = gemini.custom_providers().next().unwrap();
        assert_eq!(provider.dialect(), Dialect::Gemini);
        assert_eq!(settings.auth(), Auth::GoogApiKey);
        assert_eq!(
            settings.base_url(),
            "https://generativelanguage.googleapis.com/v1beta"
        );
        assert_eq!(gemini.enablement(provider), ProviderEnablement::Enabled);

        // Bedrock defaults to us-east-1 and derives base_url from region.
        let bedrock = load(
            "bedrock-region",
            "[providers.custom.bedrock]\npreset = 'bedrock'\nregion = 'eu-west-1'\n",
            &[
                ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
                ("NARADA_PROVIDER_BEDROCK_ACCESS_KEY_ID", "AKIAEXAMPLE"),
                (
                    "NARADA_PROVIDER_BEDROCK_SECRET_ACCESS_KEY",
                    "placeholder-secret-key",
                ),
                (
                    "NARADA_PROVIDER_BEDROCK_SESSION_TOKEN",
                    "placeholder-session",
                ),
            ],
        )
        .unwrap();
        let (provider, settings) = bedrock.custom_providers().next().unwrap();
        assert_eq!(provider.dialect(), Dialect::Bedrock);
        assert_eq!(settings.auth(), Auth::AwsSigV4);
        assert_eq!(
            settings.base_url(),
            "https://bedrock-runtime.eu-west-1.amazonaws.com"
        );
        assert_eq!(bedrock.enablement(provider), ProviderEnablement::Enabled);
        let aws = settings.aws_credentials().unwrap();
        assert_eq!(aws.region, "eu-west-1");
        assert_eq!(aws.access_key_id, "AKIAEXAMPLE");
        assert_eq!(aws.session_token, Some("placeholder-session"));
        let debug = format!("{bedrock:?}");
        assert!(!debug.contains("placeholder-secret-key"));
        assert!(!debug.contains("placeholder-session"));

        // Missing AWS credentials report the exact env vars in enablement.
        let bedrock_disabled = load(
            "bedrock-missing",
            "[providers.custom.bedrock]\npreset = 'bedrock'\n",
            &[("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY)],
        )
        .unwrap();
        let (provider, _) = bedrock_disabled.custom_providers().next().unwrap();
        assert_eq!(
            bedrock_disabled.enablement(provider),
            ProviderEnablement::Disabled {
                missing_settings: "NARADA_PROVIDER_BEDROCK_ACCESS_KEY_ID, NARADA_PROVIDER_BEDROCK_SECRET_ACCESS_KEY"
            }
        );

        // Explicit aws-sigv4 without region is rejected.
        let err = parse(
            "[providers.custom.b]\ndialect = 'bedrock'\nbase_url = 'https://a.test'\nauth = 'aws-sigv4'\n",
        )
        .unwrap_err();
        assert_entry(&err, "providers.custom.b.region", REGION_EXPECTED);
    }

    #[test]
    fn presets_supply_cloud_and_local_defaults_and_allow_overrides() {
        let expected = [
            (
                "gemini",
                Dialect::OpenAi,
                "https://generativelanguage.googleapis.com/v1beta/openai",
                Auth::Bearer,
            ),
            (
                "qwen",
                Dialect::OpenAi,
                "https://dashscope-intl.aliyuncs.com/compatible-mode/v1",
                Auth::Bearer,
            ),
            (
                "qwen_cn",
                Dialect::OpenAi,
                "https://dashscope.aliyuncs.com/compatible-mode/v1",
                Auth::Bearer,
            ),
            (
                "ollama",
                Dialect::OpenAi,
                "http://127.0.0.1:11434/v1",
                Auth::None,
            ),
            (
                "vllm",
                Dialect::OpenAi,
                "http://127.0.0.1:8000/v1",
                Auth::None,
            ),
            (
                "lmstudio",
                Dialect::OpenAi,
                "http://127.0.0.1:1234/v1",
                Auth::None,
            ),
            (
                "llamacpp",
                Dialect::OpenAi,
                "http://127.0.0.1:8080/v1",
                Auth::None,
            ),
            (
                "groq",
                Dialect::OpenAi,
                "https://api.groq.com/openai/v1",
                Auth::Bearer,
            ),
            (
                "openrouter",
                Dialect::OpenAi,
                "https://openrouter.ai/api/v1",
                Auth::Bearer,
            ),
            (
                "deepseek",
                Dialect::OpenAi,
                "https://api.deepseek.com/v1",
                Auth::Bearer,
            ),
            (
                "together",
                Dialect::OpenAi,
                "https://api.together.xyz/v1",
                Auth::Bearer,
            ),
            (
                "fireworks",
                Dialect::OpenAi,
                "https://api.fireworks.ai/inference/v1",
                Auth::Bearer,
            ),
        ];

        for (preset, dialect, base_url, auth) in expected {
            let input = format!("[providers.custom.{preset}]\npreset = '{preset}'\n");
            let config = parse(&input).unwrap_or_else(|e| panic!("{preset}: {e}"));
            let (_, settings) = config
                .custom_providers()
                .find(|(provider, _)| provider.name() == preset)
                .unwrap();
            assert_eq!(settings.dialect(), dialect, "{preset}");
            assert_eq!(settings.base_url(), base_url, "{preset}");
            assert_eq!(settings.auth(), auth, "{preset}");
        }

        // Explicit TOML fields override preset defaults.
        let overridden = parse(
            "[providers.custom.local_vllm]\n\
             preset = 'vllm'\n\
             base_url = 'http://127.0.0.1:8088/v1/'\n\
             auth = 'bearer'\n",
        )
        .unwrap();
        let (_, settings) = overridden.custom_providers().next().unwrap();
        assert_eq!(settings.dialect(), Dialect::OpenAi);
        assert_eq!(settings.base_url(), "http://127.0.0.1:8088/v1");
        assert_eq!(settings.auth(), Auth::Bearer);
    }

    #[test]
    fn env_base_url_overrides_preset_and_is_validated() {
        let input = "[providers.custom.ollama]\npreset = 'ollama'\n";
        let config = load(
            "base-url-override",
            input,
            &[
                ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
                (
                    "NARADA_PROVIDER_OLLAMA_BASE_URL",
                    "http://127.0.0.1:19999/v1/",
                ),
            ],
        )
        .unwrap();
        let (provider, settings) = config.custom_providers().next().unwrap();
        assert_eq!(settings.base_url(), "http://127.0.0.1:19999/v1");
        assert_eq!(config.enablement(provider), ProviderEnablement::Enabled);

        let err = load(
            "base-url-invalid",
            input,
            &[("NARADA_PROVIDER_OLLAMA_BASE_URL", "http://10.0.0.1/v1")],
        )
        .unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidEnv {
                name: "NARADA_PROVIDER_OLLAMA_BASE_URL",
                expected: BASE_URL_EXPECTED,
            }
        ));
    }

    #[test]
    fn static_headers_follow_the_rules_without_echoing_values() {
        for name in [
            "authorization",
            "X-Api-Key",
            "host",
            "content-length",
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "proxy-connection",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "x-narada-route-tier",
            "X-NARADA-anything",
            "bad name",
            "",
        ] {
            let error = parse(&table(
                "p",
                &format!("headers = {{ '{name}' = '{SENTINEL}' }}"),
            ))
            .unwrap_err();
            assert_entry(&error, "providers.custom.p.headers", HEADER_NAMES_EXPECTED);
        }
        let error = parse(&table("p", "headers = { 'X-Team' = 'a', 'x-team' = 'b' }")).unwrap_err();
        assert_entry(&error, "providers.custom.p.headers", HEADER_NAMES_EXPECTED);

        let long = "v".repeat(MAX_HEADER_VALUE_BYTES + 1);
        for value in [
            "",
            " leading",
            "trailing ",
            "tab\there",
            "caf\u{e9}",
            long.as_str(),
        ] {
            let error = parse(&table(
                "p",
                &format!("headers = {{ 'x-team' = \"{value}\" }}"),
            ))
            .unwrap_err();
            assert_entry(&error, "providers.custom.p.headers", HEADER_VALUES_EXPECTED);
            if !value.is_empty() {
                assert!(!error.to_string().contains(value.trim()));
            }
        }
        let longest = "v".repeat(MAX_HEADER_VALUE_BYTES);
        parse(&table(
            "p",
            &format!("headers = {{ 'x-team' = '{longest}' }}"),
        ))
        .unwrap();

        let sixteen: Vec<_> = (0..16).map(|index| format!("'x-h{index}' = 'v'")).collect();
        parse(&table(
            "p",
            &format!("headers = {{ {} }}", sixteen.join(", ")),
        ))
        .unwrap();
        let seventeen: Vec<_> = (0..17).map(|index| format!("'x-h{index}' = 'v'")).collect();
        let error = parse(&table(
            "p",
            &format!("headers = {{ {} }}", seventeen.join(", ")),
        ))
        .unwrap_err();
        assert_entry(&error, "providers.custom.p.headers", "at most 16 headers");

        // Header values are not in the debug output either.
        let config = parse(&table(
            "p",
            &format!("headers = {{ 'x-team' = '{SENTINEL}' }}"),
        ))
        .unwrap();
        let debug = format!("{config:?}");
        assert!(debug.contains("x-team"));
        assert!(!debug.contains(SENTINEL));
    }

    #[test]
    fn catalog_entries_may_name_custom_providers_but_not_unknown_ones() {
        let catalog = "[[models]]\nname = 'fast'\n\
            [[models.deployments]]\nprovider = 'groq'\nmodel = 'llama'\n\
            [[pricing]]\nprovider = 'groq'\nmodel = 'llama*'\n\
            effective_from = '2026-01-01T00:00:00Z'\n\
            input_per_million = '1'\noutput_per_million = '2'\n";
        let config = parse(&format!("{}{catalog}", table("groq", ""))).unwrap();
        let groq = config.provider_registry().get("groq").unwrap();
        assert_eq!(
            config.catalog().models()[0].deployments()[0].provider(),
            groq
        );
        assert_eq!(config.catalog().pricing()[0].provider(), groq);

        let error = parse(catalog).unwrap_err();
        assert_entry(
            &error,
            "models[0].deployments[0].provider",
            "openai or anthropic",
        );
        let error = parse(&format!("{}{catalog}", table("other", ""))).unwrap_err();
        assert_entry(
            &error,
            "models[0].deployments[0].provider",
            "openai, anthropic, or a configured custom provider",
        );
        let pricing_only = &catalog[catalog.find("[[pricing]]").unwrap()..];
        let error = parse(&format!("{}{pricing_only}", table("other", ""))).unwrap_err();
        assert_entry(
            &error,
            "pricing[0].provider",
            "openai, anthropic, or a configured custom provider",
        );
    }
}
