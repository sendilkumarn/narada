use std::{
    fs,
    io::Write,
    path::PathBuf,
    process::{Command, Output, Stdio},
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

/// Runs narada with `input` on standard input.
fn cli_with_stdin(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_narada"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run narada");
    let mut stdin = child.stdin.take().unwrap();
    // The command may exit before reading all oversized input.
    let _ = stdin.write_all(input);
    drop(stdin);
    child.wait_with_output().expect("wait for narada")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn is_lowercase_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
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
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("serve"), "{help}");
    assert!(help.contains("keys"), "{help}");

    let output = cli(&["keys", "--help"]);
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("generate"), "{help}");
    assert!(help.contains("hash"), "{help}");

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

#[test]
fn keys_generate_prints_a_key_and_its_hash() {
    let output = cli(&["keys", "generate"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(output.stderr.is_empty());
    let text = stdout(&output);
    let lines: Vec<&str> = text.split_terminator('\n').collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(text.ends_with('\n'));
    let key = lines[0].strip_prefix("nk_").expect("nk_ prefix");
    assert!(is_lowercase_hex(key, 64), "{text}");
    assert!(is_lowercase_hex(lines[1], 64), "{text}");

    let hashed = cli_with_stdin(&["keys", "hash"], format!("{}\n", lines[0]).as_bytes());
    assert!(hashed.status.success(), "{}", stderr(&hashed));
    assert_eq!(stdout(&hashed), format!("{}\n", lines[1]));

    let again = cli(&["keys", "generate"]);
    assert_ne!(stdout(&again), text);
}

#[test]
fn keys_hash_prints_the_sha256_of_a_known_value() {
    // The SHA-256 of "abcdefghijklmnopqrstuvwxyz"; one trailing newline is ignored.
    for input in [
        &b"abcdefghijklmnopqrstuvwxyz"[..],
        &b"abcdefghijklmnopqrstuvwxyz\n"[..],
        &b"abcdefghijklmnopqrstuvwxyz\r\n"[..],
    ] {
        let output = cli_with_stdin(&["keys", "hash"], input);
        assert!(output.status.success(), "{}", stderr(&output));
        assert_eq!(
            stdout(&output),
            "71c480df93d6ae2f1efad1447c66c9525e316218cf51fc8d9ed832f2daf18b73\n"
        );
    }
}

#[test]
fn keys_hash_rejects_invalid_input_without_echoing_it() {
    let too_long = format!("placeholder{}", "k".repeat(2048));
    for input in [
        "placeholder".as_bytes(),
        "placeholder-k\u{e9}y-value".as_bytes(),
        too_long.as_bytes(),
    ] {
        let output = cli_with_stdin(&["keys", "hash"], input);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let message = stderr(&output);
        assert!(
            message.contains("expected 16 to 256 visible ASCII characters"),
            "{message}"
        );
        assert!(!message.contains("placeholder"), "{message}");
        assert!(!message.contains("kkkk"), "{message}");
    }
}
