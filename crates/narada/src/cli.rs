use std::{
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::SystemTime,
};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

use crate::{
    access::keys,
    config::Config,
    control::{AdminKeys, rows},
    storage::{self, Storage, StorageError, audit::AuditRecord, millis},
};

/// Longest accepted `keys hash` input: 1 KiB plus a trailing `\r\n`.
const MAX_HASH_INPUT_BYTES: u64 = 1024 + 2;
const KEY_PREFIX: &str = "nk_";

#[derive(Parser)]
#[command(name = env!("CARGO_PKG_NAME"), version, about = "Narada AI gateway")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Start Narada's HTTP server.
    Serve {
        /// Load configuration from this TOML file before applying environment overrides.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
    },
    /// Generate and hash virtual API keys.
    #[command(subcommand)]
    Keys(KeysCommand),
    /// Manage the SQLite database set by storage.sqlite_path.
    #[command(subcommand)]
    Db(DbCommand),
}

#[derive(Subcommand)]
pub(crate) enum DbCommand {
    /// Copy the configuration's organizations, models, and pricing into an
    /// empty database.
    Import {
        /// Load configuration from this TOML file before applying environment overrides.
        #[arg(long, value_name = "FILE")]
        config: PathBuf,
    },
    /// Write a consistent copy of the database to a new file.
    Backup {
        /// Load configuration from this TOML file before applying environment overrides.
        #[arg(long, value_name = "FILE")]
        config: PathBuf,
        /// The file to create; an existing file is never overwritten.
        #[arg(value_name = "DESTINATION")]
        destination: PathBuf,
    },
}

impl DbCommand {
    /// Runs the command synchronously; storage work is blocking.
    ///
    /// # Errors
    /// Returns an error if the configuration, the database, or the
    /// destination is unusable. Messages name settings, never paths or
    /// values.
    pub(crate) fn run(self) -> Result<()> {
        let stdout = io::stdout();
        let mut stdout = stdout.lock();
        match self {
            Self::Import { config } => {
                let config = Config::load(Some(&config))?;
                import(config, &mut stdout)
            }
            Self::Backup {
                config,
                destination,
            } => {
                let config = Config::load(Some(&config))?;
                backup(&config, &destination, &mut stdout)
            }
        }
    }
}

/// Copies the TOML catalog into an empty database with one
/// `catalog.import` audit row, and prints the counts.
fn import(mut config: Config, output: &mut impl Write) -> Result<()> {
    let Some(path) = config.storage().sqlite_path().map(Path::to_owned) else {
        bail!("db import requires storage.sqlite_path");
    };
    let catalog = config.take_catalog();
    if catalog.is_empty() {
        bail!("the configuration has no organizations, models, or pricing to import");
    }
    let admin_keys = AdminKeys::new(config.admin().keys());
    if catalog
        .keys()
        .any(|(_, _, key)| admin_keys.contains(key.digest()))
    {
        bail!("invalid admin.keys; an admin key sha256 equals a virtual key sha256");
    }
    let storage = open(&path, &config)?;
    if !storage
        .catalog_is_empty()
        .context("cannot read the database at storage.sqlite_path")?
    {
        bail!("the database already has catalog rows; db import requires an empty catalog");
    }
    let now = millis(SystemTime::now());
    let rows = rows::import_rows(&catalog, now).context("cannot serialize the catalog")?;
    let fields = [
        ("organizations", !catalog.organizations().is_empty()),
        ("models", !catalog.models().is_empty()),
        ("pricing", !catalog.pricing().is_empty()),
    ]
    .into_iter()
    .filter(|(_, present)| *present)
    .map(|(name, _)| name.to_owned())
    .collect();
    let audit = AuditRecord {
        timestamp_ms: now,
        actor: "cli".to_owned(),
        action: "catalog.import".to_owned(),
        target_type: "catalog".to_owned(),
        target_id: Some("catalog".to_owned()),
        fields,
    };
    match storage.import(rows, audit) {
        Ok(_) => {}
        Err(StorageError::Conflict) => {
            bail!("the database already has catalog rows; db import requires an empty catalog")
        }
        Err(error) => {
            return Err(error).context("cannot import into the database at storage.sqlite_path");
        }
    }
    writeln!(
        output,
        "Imported {} organizations, {} teams, {} keys, {} model aliases, and {} pricing entries",
        catalog.organizations().len(),
        catalog.team_count(),
        catalog.keys().count(),
        catalog.models().len(),
        catalog.pricing().len(),
    )
    .context("cannot write to standard output")?;
    output.flush().context("cannot write to standard output")
}

/// Writes a consistent copy of the database to `destination`.
fn backup(config: &Config, destination: &Path, output: &mut impl Write) -> Result<()> {
    let Some(path) = config.storage().sqlite_path() else {
        bail!("db backup requires storage.sqlite_path");
    };
    if !path.exists() {
        bail!("cannot open the database at storage.sqlite_path; the file does not exist");
    }
    let storage = open(path, config)?;
    match storage.backup_to(destination) {
        Ok(()) => {}
        Err(StorageError::DestinationExists) => {
            bail!("the backup destination already exists; choose a new file")
        }
        Err(error) => return Err(error).context("cannot write the backup"),
    }
    writeln!(output, "Backup written").context("cannot write to standard output")?;
    output.flush().context("cannot write to standard output")
}

/// Opens storage; errors name the setting, not the path.
fn open(path: &Path, config: &Config) -> Result<Storage> {
    let settings = storage::Settings {
        usage_queue_capacity: config.storage().usage_queue_capacity(),
        ..storage::Settings::default()
    };
    Storage::open(path, settings).context("cannot open the database at storage.sqlite_path")
}

#[derive(Subcommand)]
pub(crate) enum KeysCommand {
    /// Print a new random key and its SHA-256 on separate lines.
    Generate,
    /// Read one key from standard input and print its SHA-256.
    Hash,
}

impl KeysCommand {
    /// Runs the command against the process's standard streams. Never loads
    /// configuration.
    ///
    /// # Errors
    /// Returns an error if randomness is unavailable, the input is invalid,
    /// or the output cannot be written. Messages never contain the input.
    pub(crate) fn run(self) -> Result<()> {
        let stdout = io::stdout();
        let mut stdout = stdout.lock();
        match self {
            Self::Generate => generate(&mut stdout, |bytes| {
                getrandom::fill(bytes).context("cannot read from the OS random source")
            }),
            Self::Hash => hash(&mut io::stdin().lock(), &mut stdout),
        }
    }
}

fn generate(output: &mut impl Write, fill: impl FnOnce(&mut [u8; 32]) -> Result<()>) -> Result<()> {
    let mut random = [0; 32];
    fill(&mut random)?;
    let key = format!("{KEY_PREFIX}{}", keys::to_hex(&random));
    let digest = keys::to_hex(&keys::digest(key.as_bytes()));
    writeln!(output, "{key}\n{digest}").context("cannot write to standard output")?;
    output.flush().context("cannot write to standard output")
}

fn hash(input: &mut impl Read, output: &mut impl Write) -> Result<()> {
    let mut buffer = Vec::new();
    input
        .take(MAX_HASH_INPUT_BYTES + 1)
        .read_to_end(&mut buffer)
        .context("cannot read the key from standard input")?;
    let within_bound = u64::try_from(buffer.len()).is_ok_and(|len| len <= MAX_HASH_INPUT_BYTES);
    let key = strip_newline(&buffer);
    if !within_bound || !(16..=256).contains(&key.len()) || !key.iter().all(u8::is_ascii_graphic) {
        bail!("invalid key; expected 16 to 256 visible ASCII characters");
    }
    let digest = keys::to_hex(&keys::digest(key));
    writeln!(output, "{digest}").context("cannot write to standard output")?;
    output.flush().context("cannot write to standard output")
}

/// Strips one trailing `\n`, and a `\r` directly before it.
fn strip_newline(bytes: &[u8]) -> &[u8] {
    match bytes.strip_suffix(b"\n") {
        Some(line) => line.strip_suffix(b"\r").unwrap_or(line),
        None => bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLACEHOLDER_KEY: &str = "placeholder-gateway-key";

    fn run_hash(input: &[u8]) -> Result<String> {
        let mut output = Vec::new();
        hash(&mut &input[..], &mut output)?;
        Ok(String::from_utf8(output).unwrap())
    }

    #[test]
    fn generate_prints_a_prefixed_key_and_its_digest() {
        let mut output = Vec::new();
        generate(&mut output, |bytes| {
            bytes.fill(0xab);
            Ok(())
        })
        .unwrap();
        let output = String::from_utf8(output).unwrap();
        let key = format!("nk_{}", "ab".repeat(32));
        let expected = format!("{key}\n{}\n", keys::to_hex(&keys::digest(key.as_bytes())));
        assert_eq!(output, expected);
    }

    #[test]
    fn generate_fails_when_randomness_is_unavailable() {
        let mut output = Vec::new();
        let error = generate(&mut output, |_| bail!("no randomness")).unwrap_err();
        assert!(error.to_string().contains("no randomness"));
        assert!(output.is_empty());
    }

    #[test]
    fn hash_ignores_one_trailing_newline() {
        let expected = format!(
            "{}\n",
            keys::to_hex(&keys::digest(PLACEHOLDER_KEY.as_bytes()))
        );
        for input in [
            PLACEHOLDER_KEY.to_owned(),
            format!("{PLACEHOLDER_KEY}\n"),
            format!("{PLACEHOLDER_KEY}\r\n"),
        ] {
            assert_eq!(run_hash(input.as_bytes()).unwrap(), expected, "{input:?}");
        }
        // Only one newline is stripped; the remainder is invalid.
        assert!(run_hash(format!("{PLACEHOLDER_KEY}\n\n").as_bytes()).is_err());
    }

    #[test]
    fn hash_rejects_invalid_keys_without_echoing_them() {
        let too_long = "k".repeat(257);
        let oversized = "k".repeat(4096);
        for input in [
            "short-key".as_bytes(),
            "placeholder key with spaces".as_bytes(),
            "placeholder-k\u{e9}y-value".as_bytes(),
            b"placeholder-\xff-invalid-utf8",
            too_long.as_bytes(),
            oversized.as_bytes(),
            b"",
        ] {
            let error = format!("{:#}", run_hash(input).unwrap_err());
            assert!(error.contains("16 to 256 visible ASCII"), "{error}");
            assert!(!error.contains("placeholder"), "{error}");
            assert!(!error.contains("kkkkkkkk"), "{error}");
        }
        let longest = "~".repeat(256);
        assert!(run_hash(longest.as_bytes()).is_ok());
    }

    #[test]
    fn hash_reads_at_most_the_bounded_input() {
        let mut input = std::io::repeat(b'k');
        let mut output = Vec::new();
        assert!(hash(&mut input, &mut output).is_err());
        assert!(output.is_empty());
    }
}
