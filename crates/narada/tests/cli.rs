use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
};

const SETTINGS: [&str; 6] = [
    "NARADA_SERVER_HOST",
    "NARADA_SERVER_PORT",
    "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
    "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
    "NARADA_LOGGING_LEVEL",
    "NARADA_LOGGING_FORMAT",
];

/// Runs narada with only the given settings in its environment.
fn cli_with_env(args: &[&str], settings: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_narada"));
    for name in SETTINGS {
        command.env_remove(name);
    }
    command
        .args(args)
        .envs(settings.iter().copied())
        .output()
        .expect("run narada")
}

fn cli(args: &[&str]) -> Output {
    cli_with_env(args, &[])
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Writes a config file under Cargo's per-target temporary directory.
fn config_file(name: &str, contents: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    fs::write(&path, contents).unwrap();
    path
}

#[test]
fn help_describes_commands_and_the_config_option() {
    let output = cli(&["--help"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("serve"));

    let output = cli(&["serve", "--help"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("--config <FILE>"));
}

#[test]
fn version_matches_cargo_metadata() {
    let output = cli(&["--version"]);
    assert!(output.status.success());
    let expected = format!("narada {}", env!("CARGO_PKG_VERSION"));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), expected);
}

#[test]
fn invalid_arguments_exit_with_a_usage_error() {
    let output = cli(&["serve", "--invalid"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("--invalid"));
}

#[test]
fn a_missing_or_unknown_subcommand_is_a_usage_error() {
    for args in [&[][..], &["start"][..]] {
        let output = cli(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(stderr(&output).contains("Usage"), "{args:?}");
    }
}

#[test]
fn missing_explicit_config_fails_at_startup() {
    let output = cli(&["serve", "--config", "Cargo.toml/missing.toml"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("cannot read config file"));
}

#[test]
fn invalid_toml_fails_with_a_position_and_without_its_contents() {
    let path = config_file(
        "invalid-value.toml",
        "[server]\nport = \"private-config-value\"\n",
    );
    let output = cli(&["serve", "--config", path.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(message.contains("invalid TOML configuration"), "{message}");
    assert!(message.contains("invalid-value.toml"), "{message}");
    assert!(message.contains("line 2, column 8"), "{message}");
    assert!(!message.contains("private-config-value"), "{message}");
}

#[test]
fn unknown_toml_fields_fail_at_startup() {
    let path = config_file("unknown-field.toml", "[server]\napi_key = \"private\"\n");
    let output = cli(&["serve", "--config", path.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(message.contains("invalid TOML configuration"), "{message}");
    assert!(!message.contains("private"), "{message}");
}

#[test]
fn invalid_environment_values_fail_without_echoing_them() {
    let output = cli_with_env(
        &["serve"],
        &[("NARADA_LOGGING_LEVEL", "private-config-value")],
    );
    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(message.contains("NARADA_LOGGING_LEVEL"), "{message}");
    assert!(
        message.contains("error, warn, info, debug, or trace"),
        "{message}"
    );
    assert!(!message.contains("private-config-value"), "{message}");
}

#[test]
fn out_of_range_settings_fail_validation() {
    for (name, value, expected) in [
        ("NARADA_SERVER_PORT", "0", "server.port must be nonzero"),
        (
            "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
            "86401",
            "server.shutdown_timeout_seconds must be between 1 and 86400",
        ),
        (
            "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
            "0",
            "server.max_request_body_bytes must be nonzero",
        ),
    ] {
        let output = cli_with_env(&["serve"], &[(name, value)]);
        assert_eq!(output.status.code(), Some(1), "{name}");
        let message = stderr(&output);
        assert!(
            message.contains(&format!("invalid configuration: {expected}")),
            "{message}"
        );
    }
}

#[test]
fn the_reference_config_file_is_accepted() {
    // Port 0 fails validation after the file loads, which proves the file
    // itself parsed without binding a listener.
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/narada.example.toml");
    let output = cli_with_env(
        &["serve", "--config", path.to_str().unwrap()],
        &[("NARADA_SERVER_PORT", "0")],
    );
    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(message.contains("server.port must be nonzero"), "{message}");
}
