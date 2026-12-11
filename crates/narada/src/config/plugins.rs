//! WebAssembly plugin settings (`[[plugins]]`, Milestone 12 section 6).
//!
//! Parsed and validated in every build, so that a binary built without the
//! `wasm` feature can refuse configured plugins at startup.

use std::{collections::HashSet, ops::RangeInclusive, path::PathBuf, time::Duration};

use serde::Deserialize;

use super::ConfigError;
use crate::access::keys::{self, Digest};

/// At most this many plugins.
pub(crate) const MAX_PLUGINS: usize = 16;
const NAME_MAX_BYTES: usize = 64;
const FUEL_RANGE: RangeInclusive<u64> = 1_000..=10_000_000_000;
const MEMORY_RANGE: RangeInclusive<u64> = 65_536..=1_073_741_824;
const TIMEOUT_MILLIS_RANGE: RangeInclusive<u64> = 1..=10_000;

const NAME_EXPECTED: &str =
    "a unique name of 1 to 64 characters from a-z, 0-9, '-', or '_', starting with a letter";

/// A hook point a plugin implements.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Hook {
    Request,
    Response,
}

/// What a failed plugin call does to the request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum FailurePolicy {
    /// The request fails with `502 plugin_failed`.
    #[default]
    Deny,
    /// The hook is skipped.
    Allow,
}

/// One validated `[[plugins]]` entry.
#[cfg_attr(not(feature = "wasm"), allow(dead_code))]
#[derive(Clone, Debug)]
pub(crate) struct PluginConfig {
    pub(crate) name: String,
    pub(crate) path: PathBuf,
    /// The expected SHA-256 of the module file.
    pub(crate) sha256: Option<Digest>,
    pub(crate) request: bool,
    pub(crate) response: bool,
    pub(crate) failure: FailurePolicy,
    pub(crate) fuel: u64,
    pub(crate) max_memory_bytes: usize,
    pub(crate) timeout: Duration,
}

/// A `[[plugins]]` entry as written in TOML.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PluginSpec {
    name: String,
    path: PathBuf,
    sha256: Option<String>,
    hooks: Vec<Hook>,
    #[serde(default)]
    failure: FailurePolicy,
    #[serde(default = "default_fuel")]
    fuel: u64,
    #[serde(default = "default_max_memory_bytes")]
    max_memory_bytes: u64,
    #[serde(default = "default_timeout_millis")]
    timeout_millis: u64,
}

fn default_fuel() -> u64 {
    10_000_000
}

fn default_max_memory_bytes() -> u64 {
    16 * 1024 * 1024
}

fn default_timeout_millis() -> u64 {
    50
}

fn valid_name(name: &str) -> bool {
    (1..=NAME_MAX_BYTES).contains(&name.len())
        && name.starts_with(|first: char| first.is_ascii_lowercase())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_".contains(&byte))
}

/// Validates the `[[plugins]]` entries. Errors name the entry and field,
/// never a value.
pub(super) fn validate(specs: Vec<PluginSpec>) -> Result<Vec<PluginConfig>, ConfigError> {
    if specs.len() > MAX_PLUGINS {
        return Err(ConfigError::InvalidSetting(
            "plugins must have at most 16 entries",
        ));
    }
    let mut names = HashSet::new();
    specs
        .into_iter()
        .enumerate()
        .map(|(index, spec)| {
            let invalid = |field: &str, expected| ConfigError::InvalidEntry {
                path: format!("plugins[{index}].{field}"),
                expected,
            };
            if !valid_name(&spec.name) || !names.insert(spec.name.clone()) {
                return Err(invalid("name", NAME_EXPECTED));
            }
            if spec.path.as_os_str().is_empty() {
                return Err(invalid("path", "a nonempty file path"));
            }
            let sha256 = match spec.sha256.as_deref() {
                None => None,
                Some(value) => Some(
                    keys::parse_hex(value)
                        .ok_or_else(|| invalid("sha256", "64 lowercase hexadecimal characters"))?,
                ),
            };
            let request = spec.hooks.contains(&Hook::Request);
            let response = spec.hooks.contains(&Hook::Response);
            if spec.hooks.is_empty()
                || spec.hooks.len() != usize::from(request) + usize::from(response)
            {
                return Err(invalid(
                    "hooks",
                    "a nonempty list of distinct hooks, \"request\" or \"response\"",
                ));
            }
            if !FUEL_RANGE.contains(&spec.fuel) {
                return Err(invalid("fuel", "an integer from 1000 to 10000000000"));
            }
            if !MEMORY_RANGE.contains(&spec.max_memory_bytes) {
                return Err(invalid(
                    "max_memory_bytes",
                    "an integer from 65536 to 1073741824",
                ));
            }
            if !TIMEOUT_MILLIS_RANGE.contains(&spec.timeout_millis) {
                return Err(invalid("timeout_millis", "an integer from 1 to 10000"));
            }
            Ok(PluginConfig {
                name: spec.name,
                path: spec.path,
                sha256,
                request,
                response,
                failure: spec.failure,
                fuel: spec.fuel,
                max_memory_bytes: usize::try_from(spec.max_memory_bytes)
                    .map_err(|_| invalid("max_memory_bytes", "a size this platform can address"))?,
                timeout: Duration::from_millis(spec.timeout_millis),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::super::Config;
    use super::*;

    fn parse(input: &str) -> Result<Config, ConfigError> {
        Config::parse_file(Path::new("test.toml"), input)
    }

    const VALID: &str = r#"
[[plugins]]
name = "pii-guard"
path = "/etc/narada/plugins/pii_guard.wasm"
sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
hooks = ["request", "response"]
failure = "allow"
fuel = 1000
max_memory_bytes = 65536
timeout_millis = 10000

[[plugins]]
name = "audit_2"
path = "audit.wasm"
hooks = ["response"]
"#;

    #[test]
    fn parses_plugins_in_order_with_defaults() {
        let config = parse(VALID).unwrap();
        let [first, second] = config.plugins.as_slice() else {
            panic!("expected two plugins");
        };
        assert_eq!(first.name, "pii-guard");
        assert_eq!(first.path, Path::new("/etc/narada/plugins/pii_guard.wasm"));
        assert_eq!(first.sha256.unwrap()[..2], [0x01, 0x23]);
        assert!(first.request && first.response);
        assert_eq!(first.failure, FailurePolicy::Allow);
        assert_eq!(
            (first.fuel, first.max_memory_bytes, first.timeout),
            (1000, 65536, Duration::from_secs(10))
        );
        assert_eq!(second.name, "audit_2");
        assert!(!second.request && second.response);
        assert_eq!(second.sha256, None);
        assert_eq!(second.failure, FailurePolicy::Deny);
        assert_eq!(
            (second.fuel, second.max_memory_bytes, second.timeout),
            (10_000_000, 16 * 1024 * 1024, Duration::from_millis(50))
        );
        assert!(parse("").unwrap().plugins.is_empty());
    }

    fn plugin(field: &str) -> String {
        let mut entry = vec![
            ("name", "\"p\""),
            ("path", "\"p.wasm\""),
            ("hooks", "[\"request\"]"),
        ];
        if let Some((name, value)) = field.split_once(" = ") {
            entry.retain(|(key, _)| *key != name);
            entry.push((name, value));
        }
        let mut out = String::from("[[plugins]]\n");
        for (key, value) in entry {
            out.push_str(&format!("{key} = {value}\n"));
        }
        out
    }

    #[test]
    fn rejects_invalid_entries_naming_the_field_without_the_value() {
        for (field, path) in [
            ("name = \"\"", "plugins[0].name"),
            ("name = \"Upper\"", "plugins[0].name"),
            ("name = \"9lives\"", "plugins[0].name"),
            ("name = \"has space\"", "plugins[0].name"),
            (
                "name = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"",
                "plugins[0].name",
            ),
            ("path = \"\"", "plugins[0].path"),
            ("sha256 = \"ABCDEF\"", "plugins[0].sha256"),
            (
                "sha256 = \"0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef\"",
                "plugins[0].sha256",
            ),
            ("hooks = []", "plugins[0].hooks"),
            ("hooks = [\"request\", \"request\"]", "plugins[0].hooks"),
            ("fuel = 999", "plugins[0].fuel"),
            ("fuel = 10000000001", "plugins[0].fuel"),
            ("max_memory_bytes = 65535", "plugins[0].max_memory_bytes"),
            (
                "max_memory_bytes = 1073741825",
                "plugins[0].max_memory_bytes",
            ),
            ("timeout_millis = 0", "plugins[0].timeout_millis"),
            ("timeout_millis = 10001", "plugins[0].timeout_millis"),
        ] {
            let error = parse(&plugin(field)).unwrap_err();
            let ConfigError::InvalidEntry { path: actual, .. } = &error else {
                panic!("{field}: {error:?}");
            };
            assert_eq!(actual, path, "{field}");
            if let Some((_, value)) = field.split_once(" = ")
                && value.len() > 4
            {
                assert!(
                    !error.to_string().contains(value.trim_matches('"')),
                    "{error}"
                );
            }
        }
        for valid in [
            "name = \"a\"",
            "fuel = 1000",
            "fuel = 10000000000",
            "max_memory_bytes = 1073741824",
            "timeout_millis = 1",
            "hooks = [\"response\", \"request\"]",
        ] {
            parse(&plugin(valid)).unwrap();
        }
        // Unknown hooks, policies, and fields are TOML errors.
        for field in [
            "hooks = [\"stream\"]",
            "failure = \"ignore\"",
            "wasi = true",
        ] {
            assert!(
                matches!(parse(&plugin(field)), Err(ConfigError::Toml { .. })),
                "{field}"
            );
        }
        assert!(matches!(
            parse("[[plugins]]\nname = \"p\"\nhooks = [\"request\"]"),
            Err(ConfigError::Toml { .. })
        ));
    }

    #[test]
    fn the_example_plugin_can_be_uncommented_and_parsed() {
        let example = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/narada.example.toml"),
        )
        .unwrap();
        let start = example.find("# [[plugins]]").unwrap();
        let block = &example[start..];
        let block = &block[..block.find("\n\n").unwrap_or(block.len())];
        let input: String = block
            .lines()
            .map(|line| format!("{}\n", line.strip_prefix("# ").unwrap()))
            .collect();
        let config = parse(&input).unwrap();
        let [plugin] = config.plugins.as_slice() else {
            panic!("expected one plugin");
        };
        assert_eq!(plugin.name, "private-key-guard");
        assert!(plugin.request && plugin.response && plugin.sha256.is_some());
        assert_eq!(plugin.failure, FailurePolicy::Deny);
        assert_eq!(
            (plugin.fuel, plugin.max_memory_bytes, plugin.timeout),
            (10_000_000, 16_777_216, Duration::from_millis(50))
        );
    }

    #[test]
    fn rejects_duplicate_names_and_more_than_sixteen_plugins() {
        let twice = format!("{}{}", plugin(""), plugin(""));
        let error = parse(&twice).unwrap_err();
        assert!(
            matches!(&error, ConfigError::InvalidEntry { path, .. } if path == "plugins[1].name"),
            "{error:?}"
        );

        let many: String = (0..=MAX_PLUGINS)
            .map(|index| plugin(&format!("name = \"p{index}\"")))
            .collect();
        assert!(matches!(
            parse(&many),
            Err(ConfigError::InvalidSetting(
                "plugins must have at most 16 entries"
            ))
        ));
        let sixteen: String = (0..MAX_PLUGINS)
            .map(|index| plugin(&format!("name = \"p{index}\"")))
            .collect();
        assert_eq!(parse(&sixteen).unwrap().plugins.len(), MAX_PLUGINS);
    }
}
