use std::{
    env::{self, VarError},
    fs, io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{
    Deserialize,
    de::{DeserializeOwned, value::StrDeserializer},
};
use thiserror::Error;

const MAX_SHUTDOWN_SECONDS: u64 = 86_400;

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) server: ServerConfig,
    pub(crate) logging: LoggingConfig,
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
}

impl Config {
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

        config.server.validate()?;
        Ok(config)
    }

    fn parse_file(path: &Path, input: &str) -> Result<Self, ConfigError> {
        toml::from_str(input).map_err(|error| {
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
        })
    }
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
    }

    #[test]
    fn env_example_is_valid_and_matches_the_built_in_defaults() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env.example");
        let input = fs::read_to_string(path).unwrap();
        let pairs: Vec<(&str, &str)> = input
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| line.split_once('=').unwrap())
            .collect();
        // Every documented variable must be one Narada reads.
        let known = [
            "NARADA_SERVER_HOST",
            "NARADA_SERVER_PORT",
            "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
            "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
            "NARADA_LOGGING_LEVEL",
            "NARADA_LOGGING_FORMAT",
        ];
        let mut names: Vec<_> = pairs.iter().map(|(name, _)| *name).collect();
        names.sort_unstable();
        let mut expected = known.to_vec();
        expected.sort_unstable();
        assert_eq!(names, expected);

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
