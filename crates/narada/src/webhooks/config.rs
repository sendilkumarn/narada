//! `[[webhooks]]` settings: parsed and range-checked with the file, then
//! completed with each secret from the environment.

use std::{
    collections::HashSet,
    env::VarError,
    fmt,
    net::{IpAddr, Ipv6Addr},
    sync::Arc,
    time::Duration,
};

use axum::http::Uri;
use serde::{Deserialize, de::IgnoredAny};

use super::EventKind;
use crate::config::{ConfigError, Secret};

/// The most webhooks one configuration may declare.
pub(crate) const MAX_WEBHOOKS: usize = 8;
/// Secret lengths in bytes (visible ASCII).
const SECRET_LEN: std::ops::RangeInclusive<usize> = 32..=1024;
const BATCH_MAX_EVENTS: std::ops::RangeInclusive<usize> = 1..=1000;
const FLUSH_MILLIS: std::ops::RangeInclusive<u64> = 50..=60_000;
const QUEUE_CAPACITY: std::ops::RangeInclusive<usize> = 1..=1_000_000;
const MAX_RETRIES: std::ops::RangeInclusive<u32> = 0..=20;
const TIMEOUT_SECONDS: std::ops::RangeInclusive<u64> = 1..=300;

pub(crate) const NAME_EXPECTED: &str =
    "1 to 32 characters from a-z, 0-9, or '_', starting with a letter";
const DUPLICATE_EXPECTED: &str = "a name unique among webhooks";
const URL_EXPECTED: &str = "an absolute https URL, or an http URL with a loopback host, \
     with a host and without user info, query, or fragment";
const EVENTS_EXPECTED: &str = "a nonempty list of unique events: \"usage\" or \"audit\"";
const AUDIT_EXPECTED: &str = "\"usage\" only, unless storage.sqlite_path is set; \
     audit events require storage";
pub(crate) const SECRET_EXPECTED: &str = "a webhook signing secret of 32 to 1024 visible ASCII \
     characters";

/// A `[[webhooks]]` entry as written in the file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileWebhook {
    name: String,
    url: String,
    /// Refused with a pointer to the environment variable.
    #[serde(default)]
    secret: Option<IgnoredAny>,
    events: Vec<EventKind>,
    #[serde(default = "default_batch_max_events")]
    batch_max_events: usize,
    #[serde(default = "default_flush_millis")]
    flush_millis: u64,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(default = "default_max_retries")]
    max_retries: u32,
    #[serde(default = "default_timeout_seconds")]
    timeout_seconds: u64,
}

impl fmt::Debug for FileWebhook {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileWebhook")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

fn default_batch_max_events() -> usize {
    100
}
fn default_flush_millis() -> u64 {
    1000
}
fn default_queue_capacity() -> usize {
    10_000
}
fn default_max_retries() -> u32 {
    5
}
fn default_timeout_seconds() -> u64 {
    10
}

/// A validated webhook. `Debug` shows neither the URL nor the secret.
#[derive(Clone)]
pub(crate) struct WebhookConfig {
    pub(crate) name: Arc<str>,
    pub(crate) url: Uri,
    /// Always set once configuration has loaded.
    pub(crate) secret: Option<Secret>,
    pub(crate) events: Vec<EventKind>,
    pub(crate) batch_max_events: usize,
    pub(crate) flush: Duration,
    pub(crate) queue_capacity: usize,
    pub(crate) max_retries: u32,
    pub(crate) timeout: Duration,
}

impl fmt::Debug for WebhookConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebhookConfig")
            .field("name", &self.name)
            .field("events", &self.events)
            .field("batch_max_events", &self.batch_max_events)
            .field("flush", &self.flush)
            .field("queue_capacity", &self.queue_capacity)
            .field("max_retries", &self.max_retries)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl WebhookConfig {
    pub(crate) fn wants(&self, kind: EventKind) -> bool {
        self.events.contains(&kind)
    }
}

/// The environment variable holding the secret of webhook `name`.
pub(crate) fn secret_variable(name: &str) -> String {
    format!("NARADA_WEBHOOK_{}_SECRET", name.to_ascii_uppercase())
}

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name.starts_with(|character: char| character.is_ascii_lowercase())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// `https`, or `http` with a loopback host; a host; no user info, query, or
/// fragment.
pub(crate) fn valid_url(value: &str) -> Option<Uri> {
    let uri = value.parse::<Uri>().ok()?;
    let authority = uri.authority()?;
    let host = authority.host();
    if authority.as_str().contains('@')
        || matches!(host, "" | "[]")
        || uri.query().is_some()
        || value.contains('#')
    {
        return None;
    }
    match uri.scheme_str()? {
        "https" => Some(uri),
        "http" if is_loopback(host) => Some(uri),
        _ => None,
    }
}

fn is_loopback(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let bracketed = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'));
    match bracketed {
        Some(v6) => v6.parse::<Ipv6Addr>().is_ok_and(|ip| ip.is_loopback()),
        None => host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()),
    }
}

fn entry(index: usize, field: &str, expected: &'static str) -> ConfigError {
    ConfigError::InvalidEntry {
        path: format!("webhooks[{index}].{field}"),
        expected,
    }
}

/// Validates the file's entries; secrets are added by [`resolve`].
///
/// # Errors
/// The first invalid entry, by path and without its value.
pub(crate) fn from_file(entries: Vec<FileWebhook>) -> Result<Vec<WebhookConfig>, ConfigError> {
    if entries.len() > MAX_WEBHOOKS {
        return Err(ConfigError::InvalidSetting(
            "at most 8 webhooks may be configured",
        ));
    }
    let mut names = HashSet::new();
    entries
        .into_iter()
        .enumerate()
        .map(|(index, file)| {
            if !valid_name(&file.name) {
                return Err(entry(index, "name", NAME_EXPECTED));
            }
            if !names.insert(file.name.clone()) {
                return Err(entry(index, "name", DUPLICATE_EXPECTED));
            }
            if file.secret.is_some() {
                return Err(ConfigError::EnvOnly {
                    path: format!("webhooks[{index}].secret"),
                    name: secret_variable(&file.name),
                });
            }
            let url = valid_url(&file.url).ok_or_else(|| entry(index, "url", URL_EXPECTED))?;
            let unique: HashSet<_> = file.events.iter().collect();
            if file.events.is_empty() || unique.len() != file.events.len() {
                return Err(entry(index, "events", EVENTS_EXPECTED));
            }
            for (valid, field, expected) in [
                (
                    BATCH_MAX_EVENTS.contains(&file.batch_max_events),
                    "batch_max_events",
                    "an integer from 1 to 1000",
                ),
                (
                    FLUSH_MILLIS.contains(&file.flush_millis),
                    "flush_millis",
                    "an integer from 50 to 60000",
                ),
                (
                    QUEUE_CAPACITY.contains(&file.queue_capacity),
                    "queue_capacity",
                    "an integer from 1 to 1000000",
                ),
                (
                    MAX_RETRIES.contains(&file.max_retries),
                    "max_retries",
                    "an integer from 0 to 20",
                ),
                (
                    TIMEOUT_SECONDS.contains(&file.timeout_seconds),
                    "timeout_seconds",
                    "an integer from 1 to 300",
                ),
            ] {
                if !valid {
                    return Err(entry(index, field, expected));
                }
            }
            Ok(WebhookConfig {
                name: Arc::from(file.name),
                url,
                secret: None,
                events: file.events,
                batch_max_events: file.batch_max_events,
                flush: Duration::from_millis(file.flush_millis),
                queue_capacity: file.queue_capacity,
                max_retries: file.max_retries,
                timeout: Duration::from_secs(file.timeout_seconds),
            })
        })
        .collect()
}

/// Reads each webhook's secret from the environment and checks that audit
/// events have storage.
///
/// # Errors
/// A missing or invalid secret, named by its variable, or audit events
/// without storage.
pub(crate) fn resolve(
    webhooks: &mut [WebhookConfig],
    lookup: impl Fn(&str) -> Result<String, VarError>,
    storage: bool,
) -> Result<(), ConfigError> {
    for (index, webhook) in webhooks.iter_mut().enumerate() {
        if webhook.wants(EventKind::Audit) && !storage {
            return Err(entry(index, "events", AUDIT_EXPECTED));
        }
        let name = secret_variable(&webhook.name);
        let secret = match lookup(&name) {
            Ok(value)
                if SECRET_LEN.contains(&value.len())
                    && value.bytes().all(|byte| byte.is_ascii_graphic()) =>
            {
                Secret::new(value)
            }
            Ok(_) | Err(VarError::NotUnicode(_)) => {
                return Err(ConfigError::InvalidNamedEnv {
                    name,
                    expected: SECRET_EXPECTED,
                });
            }
            Err(VarError::NotPresent) => {
                return Err(ConfigError::MissingEnv {
                    name,
                    expected: SECRET_EXPECTED,
                });
            }
        };
        webhook.secret = Some(secret);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_provider_rules() {
        for name in ["a", "billing", "b_2", &"a".repeat(32)] {
            assert!(valid_name(name), "{name}");
        }
        for name in [
            "",
            "2a",
            "_a",
            "Billing",
            "bil-ling",
            "a b",
            &"a".repeat(33),
        ] {
            assert!(!valid_name(name), "{name}");
        }
        assert_eq!(secret_variable("bill_2"), "NARADA_WEBHOOK_BILL_2_SECRET");
    }

    #[test]
    fn urls_need_https_or_a_loopback_http_host() {
        for url in [
            "https://billing.example.com/narada",
            "https://billing.example.com:8443",
            "http://127.0.0.1:8080/hook",
            "http://127.9.9.9/hook",
            "http://localhost/hook",
            "http://LOCALHOST:1/hook",
            "http://[::1]:9000/hook",
        ] {
            assert!(valid_url(url).is_some(), "{url}");
        }
        for url in [
            "http://billing.example.com/narada",
            "http://10.0.0.1/hook",
            "http://[::2]/hook",
            "http://localhost.example.com/hook",
            "ftp://127.0.0.1/hook",
            "https://user:pass@billing.example.com/",
            "https://billing.example.com/?token=x",
            "https://billing.example.com/#frag",
            "/relative",
            "https://",
            "",
        ] {
            assert!(valid_url(url).is_none(), "{url}");
        }
    }
}
