//! End-to-end tests of PostgreSQL storage and clustering with the `narada`
//! binary (Milestone 11).
//!
//! Tests that need a server run only when `NARADA_TEST_POSTGRES_URL` names a
//! throwaway database; each uses a schema of its own (through the URL's
//! `options`) and drops it afterwards. Without the variable they print a
//! notice and pass. Tests that never connect run always.
#![cfg(unix)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(15);
const URL_VARIABLE: &str = "NARADA_TEST_POSTGRES_URL";
const ADMIN_KEY: &str = "placeholder-admin-key-sentinel";
/// Every setting the binary reads that the tests may set.
const SETTINGS: &[&str] = &[
    "NARADA_SERVER_HOST",
    "NARADA_SERVER_PORT",
    "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
    "NARADA_LOGGING_LEVEL",
    "NARADA_LOGGING_FORMAT",
    "NARADA_GATEWAY_API_KEYS",
    "NARADA_OPENAI_API_KEY",
    "NARADA_ANTHROPIC_API_KEY",
    "NARADA_STORAGE_SQLITE_PATH",
    "NARADA_STORAGE_POSTGRES_URL",
    "NARADA_STORAGE_POSTGRES_TLS",
    "NARADA_STORAGE_POSTGRES_POOL_SIZE",
    "NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS",
    "NARADA_CLUSTER_NODE_ID",
    "NARADA_CLUSTER_HEARTBEAT_SECONDS",
    "NARADA_CLUSTER_NODE_TTL_SECONDS",
    "NARADA_CLUSTER_CATALOG_POLL_SECONDS",
    "NARADA_CLUSTER_LEASE_FRACTION",
    "NARADA_CLUSTER_FLUSH_MILLIS",
    "NARADA_ADMIN_HOST",
    "NARADA_ADMIN_PORT",
    "NARADA_ADMIN_KEYS",
    "NARADA_ADMIN_METRICS_PUBLIC",
];

fn base_url() -> Option<String> {
    match std::env::var(URL_VARIABLE) {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            eprintln!("skipping PostgreSQL binary tests: {URL_VARIABLE} is not set");
            None
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Runs SQL against the test database (outside any test schema).
fn execute(url: &str, sql: &str) -> Vec<tokio_postgres::Row> {
    runtime().block_on(async {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        let rows = client.query(sql, &[]).await.unwrap();
        drop(client);
        task.await.ok();
        rows
    })
}

/// A schema of its own, dropped on drop, and a URL that selects it.
struct Schema {
    base: String,
    name: String,
}

impl Schema {
    fn create() -> Option<Self> {
        let base = base_url()?;
        let name = format!("narada_bin_{}", uuid::Uuid::new_v4().simple());
        execute(&base, &format!("CREATE SCHEMA {name}"));
        Some(Self { base, name })
    }

    /// The URL with `search_path` set to this schema.
    fn url(&self) -> String {
        let separator = if self.base.contains('?') { '&' } else { '?' };
        format!(
            "{}{separator}options=-c%20search_path%3D{}",
            self.base, self.name
        )
    }

    fn query(&self, sql: &str) -> Vec<tokio_postgres::Row> {
        execute(&self.url(), sql)
    }
}

impl Drop for Schema {
    fn drop(&mut self) {
        execute(
            &self.base,
            &format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name),
        );
    }
}

/// The password of `url`, which must never appear in output.
fn password(url: &str) -> Option<String> {
    let config: tokio_postgres::Config = url.parse().ok()?;
    config
        .get_password()
        .map(|password| String::from_utf8_lossy(password).into_owned())
}

fn cli(args: &[&str], settings: &[(&str, &str)]) -> Output {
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

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

struct TempDirectory(PathBuf);

impl TempDirectory {
    fn new(prefix: &str) -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn file(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for TempDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const CATALOG: &str = r#"
[[organizations]]
id = "acme"

[[organizations.teams]]
id = "search"

[[organizations.teams.keys]]
id = "search-prod"
sha256 = "00000000000000000000000000000000000000000000000000000000000000aa"

[[pricing]]
provider = "openai"
model = "gpt-*"
effective_from = 2026-01-01T00:00:00Z
input_per_million = "1"
output_per_million = "2"
"#;

#[test]
fn errors_name_the_variable_never_the_url() {
    let directory = TempDirectory::new("pg-errors");
    let config = directory.file("narada.toml", CATALOG);
    let config = config.to_str().unwrap();
    // A closed port: the connection fails without revealing the URL.
    let url = "postgres://url-user-sentinel:url-password-sentinel@127.0.0.1:9/url-db-sentinel";
    let settings = [
        ("NARADA_STORAGE_POSTGRES_URL", url),
        ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
        ("NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS", "2"),
    ];
    for args in [vec!["db", "import", "--config", config], vec!["serve"]] {
        let output = cli(&args, &settings);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        let message = stderr(&output);
        assert!(message.contains("NARADA_STORAGE_POSTGRES_URL"), "{message}");
        for secret in [
            "url-user-sentinel",
            "url-password-sentinel",
            "url-db-sentinel",
            "127.0.0.1:9",
        ] {
            assert!(!message.contains(secret), "{secret} in {message}");
        }
    }

    // Backups are SQLite-only; the message recommends pg_dump.
    let backup = cli(
        &["db", "backup", "--config", config, "/nonexistent/copy.db"],
        &settings,
    );
    assert_eq!(backup.status.code(), Some(1));
    assert!(stderr(&backup).contains("pg_dump"), "{}", stderr(&backup));
    assert!(!stderr(&backup).contains("url-password-sentinel"));

    // Copying needs PostgreSQL as the target.
    let copy = cli(
        &[
            "db",
            "copy",
            "--config",
            config,
            "--from-sqlite",
            "/nonexistent.db",
        ],
        &[],
    );
    assert_eq!(copy.status.code(), Some(1));
    assert!(
        stderr(&copy).contains("db copy requires NARADA_STORAGE_POSTGRES_URL"),
        "{}",
        stderr(&copy)
    );

    // Cluster settings without PostgreSQL are refused.
    let clustered = cli(&["serve"], &[("NARADA_CLUSTER_NODE_ID", "a")]);
    assert_eq!(clustered.status.code(), Some(1));
    assert!(
        stderr(&clustered).contains("cluster settings require NARADA_STORAGE_POSTGRES_URL"),
        "{}",
        stderr(&clustered)
    );
}

#[test]
fn db_import_and_copy_fill_an_empty_postgres_database_once() {
    let Some(schema) = Schema::create() else {
        return;
    };
    let url = schema.url();
    let settings = [
        ("NARADA_STORAGE_POSTGRES_URL", url.as_str()),
        ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
    ];
    let directory = TempDirectory::new("pg-import");
    let config = directory.file("narada.toml", CATALOG);
    let args = ["db", "import", "--config", config.to_str().unwrap()];
    let output = cli(&args, &settings);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "Imported 1 organizations, 1 teams, 1 keys, 0 model aliases, and 1 pricing entries\n"
    );
    let again = cli(&args, &settings);
    assert_eq!(again.status.code(), Some(1));
    assert!(stderr(&again).contains("already has catalog rows"));
    let version: i64 = schema.query("SELECT version FROM catalog_state")[0].get(0);
    assert_eq!(version, 1);

    // A SQLite database with the same catalog copies into a fresh schema
    // only; a non-empty target is refused.
    let database = directory.0.join("source.db");
    let sqlite_config = directory.file(
        "sqlite.toml",
        &format!(
            "[storage]\nsqlite_path = {:?}\n{CATALOG}",
            database.to_str().unwrap()
        ),
    );
    let imported = cli(
        &["db", "import", "--config", sqlite_config.to_str().unwrap()],
        &[],
    );
    assert!(imported.status.success(), "{}", stderr(&imported));
    let empty = directory.file("empty.toml", "");
    let copy_args = [
        "db",
        "copy",
        "--config",
        empty.to_str().unwrap(),
        "--from-sqlite",
        database.to_str().unwrap(),
    ];
    let refused = cli(&copy_args, &settings);
    assert_eq!(refused.status.code(), Some(1));
    assert!(
        stderr(&refused).contains("requires an empty database"),
        "{}",
        stderr(&refused)
    );

    let Some(target) = Schema::create() else {
        return;
    };
    let target_url = target.url();
    let copied = cli(
        &copy_args,
        &[
            ("NARADA_STORAGE_POSTGRES_URL", target_url.as_str()),
            ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
        ],
    );
    assert!(copied.status.success(), "{}", stderr(&copied));
    assert_eq!(
        stdout(&copied),
        "Copied 1 organizations, 1 teams, 1 keys, 0 model aliases, 1 pricing entries, \
         0 usage events, and 1 audit events\n"
    );
    let actions: Vec<String> = target
        .query("SELECT action FROM audit_events")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(actions, ["catalog.import"]);
    if let Some(password) = password(&url) {
        for output in [&output, &again, &refused, &copied] {
            assert!(!stderr(output).contains(&password));
            assert!(!stdout(output).contains(&password));
        }
    }
}

/// A running `narada serve` node.
struct Node {
    child: Child,
    address: SocketAddr,
    admin: SocketAddr,
    lines: Receiver<String>,
    log: Vec<String>,
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Node {
    fn spawn(settings: &[(&str, &str)]) -> Self {
        let port = free_port();
        let admin_port = free_port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_narada"));
        command.arg("serve");
        for name in SETTINGS {
            command.env_remove(name);
        }
        let admin_keys = format!("ops:{}", sha256(ADMIN_KEY));
        command
            .env("NARADA_SERVER_PORT", port.to_string())
            .env("NARADA_ADMIN_PORT", admin_port.to_string())
            .env("NARADA_ADMIN_KEYS", admin_keys)
            .env("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "5")
            .envs(settings.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            address: SocketAddr::from(([127, 0, 0, 1], port)),
            admin: SocketAddr::from(([127, 0, 0, 1], admin_port)),
            lines,
            log: Vec::new(),
        }
    }

    fn wait_for_line(&mut self, matches: impl Fn(&str) -> bool) -> Option<String> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(remaining) {
                Ok(line) => {
                    self.log.push(line.clone());
                    if matches(&line) {
                        return Some(line);
                    }
                }
                Err(RecvTimeoutError::Disconnected) => return None,
                Err(RecvTimeoutError::Timeout) => {
                    panic!("timed out waiting for narada:\n{}", self.log.join("\n"))
                }
            }
        }
    }

    fn request(
        &self,
        address: SocketAddr,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {ADMIN_KEY}\r\n\
             Connection: close\r\n"
        );
        match body {
            Some(body) => request.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )),
            None => request.push_str("\r\n"),
        }
        let mut stream = TcpStream::connect_timeout(&address, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = head[9..12].parse().unwrap();
        (status, body.to_owned())
    }

    fn admin(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        self.request(self.admin, method, path, body)
    }

    fn status(&self) -> Value {
        let (status, body) = self.admin("GET", "/admin/v1/status", None);
        assert_eq!(status, 200, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    /// Sends SIGTERM and returns whether it exited successfully, with its log.
    fn stop(mut self) -> (bool, Vec<String>) {
        Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        while self.wait_for_line(|_| false).is_some() {}
        let status = self.child.wait().unwrap();
        (status.success(), std::mem::take(&mut self.log))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn sha256(token: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    digest
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn eventually(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !condition() {
        assert!(Instant::now() < deadline, "condition not met in time");
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn two_nodes_share_the_catalog_and_see_each_other() {
    let Some(schema) = Schema::create() else {
        return;
    };
    let url = schema.url();
    let node = |id: &'static str| {
        let mut node = Node::spawn(&[
            ("NARADA_STORAGE_POSTGRES_URL", url.as_str()),
            ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
            ("NARADA_CLUSTER_NODE_ID", id),
            ("NARADA_CLUSTER_HEARTBEAT_SECONDS", "1"),
            ("NARADA_CLUSTER_NODE_TTL_SECONDS", "3"),
            ("NARADA_CLUSTER_CATALOG_POLL_SECONDS", "1"),
        ]);
        node.wait_for_line(|line| line.contains("Admin listener bound"))
            .unwrap_or_else(|| panic!("node {id} did not start:\n{}", node.log.join("\n")));
        node
    };
    let a = node("node-a");
    let b = node("node-b");
    for node in [&a, &b] {
        assert_eq!(node.request(node.address, "GET", "/ready", None).0, 200);
    }

    // A change on one node reaches the other.
    let (status, body) = a.admin("POST", "/admin/v1/organizations", Some(r#"{"id":"acme"}"#));
    assert_eq!(status, 201, "{body}");
    eventually(|| b.admin("GET", "/admin/v1/organizations/acme", None).0 == 200);

    // Status reports the backend, the node, the version, and both nodes.
    eventually(|| {
        b.status()["nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.len() == 2)
    });
    let status = b.status();
    assert_eq!(status["backend"], "postgres");
    assert_eq!(status["node_id"], "node-b");
    assert_eq!(status["catalog_version"], 1);
    let ids: Vec<_> = status["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| node["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, ["node-a", "node-b"]);
    let (_, metrics) = b.admin("GET", "/metrics", None);
    assert!(metrics.contains("narada_cluster_nodes 2"), "{metrics}");

    // A third process with a live node's id is refused.
    let duplicate = cli(
        &["serve"],
        &[
            ("NARADA_STORAGE_POSTGRES_URL", url.as_str()),
            ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
            ("NARADA_CLUSTER_NODE_ID", "node-a"),
            ("NARADA_ADMIN_KEYS", &format!("ops:{}", sha256(ADMIN_KEY))),
            ("NARADA_SERVER_PORT", &free_port().to_string()),
            ("NARADA_ADMIN_PORT", &free_port().to_string()),
        ],
    );
    assert_eq!(duplicate.status.code(), Some(1));
    assert!(
        stderr(&duplicate).contains("cluster.node_id is in use"),
        "{}",
        stderr(&duplicate)
    );

    // Graceful shutdowns remove both rows.
    let (a_ok, a_log) = a.stop();
    let (b_ok, b_log) = b.stop();
    assert!(a_ok && b_ok, "{}\n{}", a_log.join("\n"), b_log.join("\n"));
    assert!(schema.query("SELECT 1 FROM cluster_nodes").is_empty());
    let log = [a_log, b_log].concat().join("\n");
    assert!(log.contains("Cluster node registered"), "{log}");
    assert!(log.contains("Cluster node deregistered"), "{log}");
    if let Some(password) = password(&url) {
        assert!(!log.contains(&password), "{log}");
    }
    assert!(!log.contains(&schema.base), "{log}");
}

#[test]
fn node_crash_recovers_cluster_registration_and_rejoin_after_ttl() {
    let Some(schema) = Schema::create() else {
        return;
    };
    let url = schema.url();
    let spawn_node = |id: &'static str| {
        let mut node = Node::spawn(&[
            ("NARADA_STORAGE_POSTGRES_URL", url.as_str()),
            ("NARADA_STORAGE_POSTGRES_TLS", "disable"),
            ("NARADA_CLUSTER_NODE_ID", id),
            ("NARADA_CLUSTER_HEARTBEAT_SECONDS", "1"),
            ("NARADA_CLUSTER_NODE_TTL_SECONDS", "3"),
            ("NARADA_CLUSTER_CATALOG_POLL_SECONDS", "1"),
        ]);
        node.wait_for_line(|line| line.contains("Admin listener bound"))
            .unwrap_or_else(|| panic!("node {id} did not start:\n{}", node.log.join("\n")));
        node
    };

    let mut a = spawn_node("node-a");
    let b = spawn_node("node-b");
    eventually(|| {
        b.status()["nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.len() == 2)
    });

    // Simulate an abrupt crash (SIGKILL) of node-a with no graceful deregistration.
    a.child.kill().expect("kill node-a");
    let _ = a.child.wait();
    drop(a);

    // Peer node-b stays ready and continues serving admin writes.
    assert_eq!(b.request(b.address, "GET", "/ready", None).0, 200);
    let (status, body) = b.admin(
        "POST",
        "/admin/v1/organizations",
        Some(r#"{"id":"after-crash"}"#),
    );
    assert_eq!(status, 201, "{body}");

    // Once node-a's TTL lapses, node-b drops it from live nodes.
    eventually(|| {
        let nodes: Vec<String> = b.status()["nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|n| n["id"].as_str().map(str::to_owned))
            .collect();
        nodes == ["node-b"]
    });

    // A replacement process with the same node_id can now reclaim registration,
    // become ready, and immediately see the catalog written during the outage.
    let replacement = spawn_node("node-a");
    assert_eq!(
        replacement
            .request(replacement.address, "GET", "/ready", None)
            .0,
        200
    );
    assert_eq!(
        replacement
            .admin("GET", "/admin/v1/organizations/after-crash", None)
            .0,
        200
    );
    eventually(|| {
        b.status()["nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.len() == 2)
    });

    let (rep_ok, rep_log) = replacement.stop();
    let (b_ok, b_log) = b.stop();
    assert!(
        rep_ok && b_ok,
        "{}\n{}",
        rep_log.join("\n"),
        b_log.join("\n")
    );
    assert!(schema.query("SELECT 1 FROM cluster_nodes").is_empty());
}
