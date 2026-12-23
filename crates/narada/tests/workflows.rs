//! End-to-end production workflow tests against the `narada` binary over real
//! TCP listeners, SQLite storage, Admin API, webhooks, routing rules, custom
//! providers, and WebAssembly plugins.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use ring::{digest, hmac};
use serde_json::{Value, json};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(15);
const OPENAI_KEY: &str = "placeholder-openai-key-workflow";
const ADMIN_KEY: &str = "placeholder-admin-key-workflow";
const CUSTOM_KEY: &str = "placeholder-custom-key-workflow";
const WEBHOOK_SECRET: &str = "placeholder-webhook-signing-secret-0123456789";

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("narada-wf-{prefix}-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, contents: impl AsRef<[u8]>) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_port_pair() -> (u16, u16) {
    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let second = TcpListener::bind("127.0.0.1:0").unwrap();
    (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    )
}

fn sha256_hex(bytes: &[u8]) -> String {
    digest::digest(&digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn hmac_sha256_v1(secret: &str, timestamp: &str, body: &[u8]) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let mut ctx = hmac::Context::with_key(&key);
    ctx.update(timestamp.as_bytes());
    ctx.update(b".");
    ctx.update(body);
    let hex: String = ctx
        .sign()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("v1={hex}")
}

struct Server {
    child: Child,
    address: SocketAddr,
    lines: mpsc::Receiver<String>,
    reader: Option<thread::JoinHandle<()>>,
    seen: Vec<String>,
}

impl Server {
    fn spawn(
        port: u16,
        admin_port: Option<u16>,
        settings: &[(&str, &str)],
        config: Option<&Path>,
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_narada"));
        command.arg("serve");
        if let Some(path) = config {
            command.arg("--config").arg(path);
        }
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("NARADA_SERVER_HOST", "127.0.0.1")
            .env("NARADA_SERVER_PORT", port.to_string())
            .env("NARADA_LOGGING_FORMAT", "json")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(admin_port) = admin_port {
            command.env("NARADA_ADMIN_PORT", admin_port.to_string());
        }
        for (name, value) in settings {
            command.env(name, value);
        }
        let mut child = command.spawn().expect("spawn narada serve");
        let stderr = child.stderr.take().expect("captured stderr");
        let (tx, rx) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            address: SocketAddr::from(([127, 0, 0, 1], port)),
            lines: rx,
            reader: Some(reader),
            seen: Vec::new(),
        }
    }

    fn drain_on_exit(&mut self) -> (ExitStatus, String) {
        let status = self.child.wait().unwrap();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        while let Ok(line) = self.lines.try_recv() {
            self.seen.push(line);
        }
        (status, self.seen.join("\n"))
    }

    fn start(settings: &[(&str, &str)], config: Option<&Path>) -> Self {
        // Another concurrent test or process can take a probed port before Narada binds it.
        for _ in 0..5 {
            let port = free_port();
            let mut server = Self::spawn(port, None, settings, config);
            if server
                .wait_for_line(|line| line.contains("HTTP listener bound"))
                .is_some()
            {
                return server;
            }
            let (status, log) = server.drain_on_exit();
            assert!(
                log.contains("cannot bind HTTP listener"),
                "narada exited with {status} before binding:\n{log}"
            );
        }
        panic!("no free port was found for narada");
    }

    fn start_with_admin(settings: &[(&str, &str)], config: Option<&Path>) -> (Self, SocketAddr) {
        // Hold both probes simultaneously so server and admin ports never collide,
        // and retry if a concurrent test or process claims either port before bind.
        for _ in 0..5 {
            let (port, admin_port) = free_port_pair();
            let mut server = Self::spawn(port, Some(admin_port), settings, config);
            let http_bound = server
                .wait_for_line(|line| line.contains("HTTP listener bound"))
                .is_some();
            let admin_bound = http_bound
                && server
                    .wait_for_line(|line| line.contains("Admin listener bound"))
                    .is_some();
            if admin_bound {
                return (server, SocketAddr::from(([127, 0, 0, 1], admin_port)));
            }
            let (status, log) = server.drain_on_exit();
            assert!(
                log.contains("cannot bind HTTP listener")
                    || log.contains("cannot bind admin listener"),
                "narada exited with {status} before binding listeners:\n{log}"
            );
        }
        panic!("no free port pair was found for narada");
    }

    fn wait_for_line(&mut self, matches: impl Fn(&str) -> bool) -> Option<String> {
        if let Some(found) = self.seen.iter().find(|line| matches(line)) {
            return Some(found.clone());
        }
        let deadline = Instant::now() + TIMEOUT;
        while Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(remaining) {
                Ok(line) => {
                    let matched = matches(&line);
                    self.seen.push(line.clone());
                    if matched {
                        return Some(line);
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return None,
                Err(mpsc::RecvTimeoutError::Timeout) => break,
            }
        }
        None
    }

    fn send(&self, request: &[u8]) -> HttpResponse {
        send_http(self.address, request)
    }

    fn stop(mut self) -> (ExitStatus, Vec<String>) {
        let signal = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("send SIGTERM");
        assert!(signal.success());
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "narada did not exit on SIGTERM");
            thread::sleep(Duration::from_millis(20));
        };
        if let Some(reader) = self.reader.take() {
            reader.join().unwrap();
        }
        while let Ok(line) = self.lines.try_recv() {
            self.seen.push(line);
        }
        let log = std::mem::take(&mut self.seen);
        (status, log)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpResponse {
    fn parse(raw: &str) -> Self {
        let (head, body) = raw
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("malformed HTTP response: {raw:?}"));
        let mut lines = head.split("\r\n");
        let status_line = lines.next().expect("status line");
        let status = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status");
        let headers = lines
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                Some((name.trim().to_ascii_lowercase(), value.trim().to_owned()))
            })
            .collect();
        Self {
            status,
            headers,
            body: body.to_owned(),
        }
    }

    fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body)
            .unwrap_or_else(|err| panic!("invalid JSON ({err}): {}", self.body))
    }
}

fn send_http(address: SocketAddr, request: &[u8]) -> HttpResponse {
    let mut stream = TcpStream::connect_timeout(&address, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream.write_all(request).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    HttpResponse::parse(&raw)
}

fn admin_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> HttpResponse {
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {ADMIN_KEY}\r\n\
         Connection: close\r\n"
    );
    if let Some(body) = body {
        request.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ));
    } else {
        request.push_str("\r\n");
    }
    send_http(address, request.as_bytes())
}

fn post_json(path: &str, headers: &[(&str, &str)], body: &str) -> Vec<u8> {
    let mut request = format!("POST {path} HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!(
        "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    ));
    request.into_bytes()
}

fn chat_request(key: &str, model: &str, extra_headers: &[(&str, &str)]) -> Vec<u8> {
    let body = json!({
        "model": model,
        "max_tokens": 1,
        "messages": [{"role": "user", "content": "hello"}],
    })
    .to_string();
    let auth = format!("Bearer {key}");
    let mut headers = vec![("Authorization", auth.as_str())];
    headers.extend_from_slice(extra_headers);
    post_json("/v1/chat/completions", &headers, &body)
}

struct ReceivedRequest {
    request_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl ReceivedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }
}

fn read_http_request(stream: &mut BufReader<TcpStream>) -> ReceivedRequest {
    let mut head = String::new();
    loop {
        let n = stream.read_line(&mut head).unwrap();
        assert_ne!(n, 0, "EOF reading HTTP request headers");
        if head.ends_with("\r\n\r\n") {
            break;
        }
    }
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap().to_owned();
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        })
        .collect();
    let content_length: usize = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .map(|(_, value)| value.parse().unwrap())
        .unwrap_or(0);
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        stream.read_exact(&mut body).unwrap();
    }
    ReceivedRequest {
        request_line,
        headers,
        body,
    }
}

fn answer_once(
    listener: TcpListener,
    status: u16,
    body: &'static str,
) -> thread::JoinHandle<ReceivedRequest> {
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut reader = BufReader::new(stream);
        let received = read_http_request(&mut reader);
        write!(
            reader.get_mut(),
            "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nConnection: close\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
        received
    })
}

fn assert_no_connection(listener: &TcpListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

fn metric_value(exposition: &str, series: &str) -> Option<String> {
    exposition.lines().find_map(|line| {
        let rest = line.strip_prefix(series)?;
        let value = rest.strip_prefix(' ')?;
        Some(value.trim().to_owned())
    })
}

#[test]
fn sqlite_restart_preserves_catalog_usage_and_budget_limits() {
    let dir = TempDir::new("restart");
    let db = dir.0.join("narada.db");
    let upstream1 = TcpListener::bind("127.0.0.1:0").unwrap();

    let (server1, admin1) = Server::start_with_admin(
        &[
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream1.local_addr().unwrap()),
            ),
            ("NARADA_STORAGE_SQLITE_PATH", db.to_str().unwrap()),
            (
                "NARADA_ADMIN_KEYS",
                &format!("ops:{}", sha256_hex(ADMIN_KEY.as_bytes())),
            ),
        ],
        None,
    );

    // Seed org, team, key with a tight total budget ($0.001), pricing, and alias.
    assert_eq!(
        admin_request(
            admin1,
            "POST",
            "/admin/v1/organizations",
            Some(r#"{"id":"acme"}"#)
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin1,
            "POST",
            "/admin/v1/organizations/acme/teams",
            Some(r#"{"id":"search"}"#)
        )
        .status,
        201
    );
    let key_resp = admin_request(
        admin1,
        "POST",
        "/admin/v1/organizations/acme/teams/search/keys",
        Some(r#"{"id":"budgeted","limits":{"budget_usd":"0.003","budget_period":"total"}}"#),
    );
    assert_eq!(key_resp.status, 201, "{}", key_resp.body);
    let key = key_resp.json()["key"].as_str().unwrap().to_owned();

    // $100 per million input/output tokens: 45 tokens = $0.0045 (> $0.003 budget).
    let pricing_resp = admin_request(
        admin1,
        "POST",
        "/admin/v1/pricing",
        Some(
            r#"{"provider":"openai","model":"gpt-*","effective_from":"2026-01-01T00:00:00Z","input_per_million":"100","output_per_million":"100"}"#,
        ),
    );
    assert_eq!(pricing_resp.status, 201, "{}", pricing_resp.body);
    let model_resp = admin_request(
        admin1,
        "PUT",
        "/admin/v1/models/fast",
        Some(r#"{"deployments":[{"provider":"openai","model":"gpt-test"}]}"#),
    );
    assert_eq!(model_resp.status, 201, "{}", model_resp.body);

    // Request #1 succeeds and spends $0.0045, exhausting the $0.003 budget.
    let mock1 = answer_once(
        upstream1,
        200,
        concat!(
            r#"{"id":"chatcmpl-1","object":"chat.completion","model":"gpt-test","#,
            r#""choices":[],"usage":{"prompt_tokens":25,"completion_tokens":20,"total_tokens":45}}"#,
        ),
    );
    let resp1 = server1.send(&chat_request(&key, "fast", &[]));
    assert_eq!(resp1.status, 200, "{}", resp1.body);
    let uploaded = mock1.join().unwrap();
    let uploaded_json: Value = serde_json::from_slice(&uploaded.body).unwrap();
    assert_eq!(uploaded_json["model"], "gpt-test");

    // Wait for priced usage to land in SQLite before stopping server #1.
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let usage = admin_request(admin1, "GET", "/admin/v1/usage?group_by=key", None).json();
        if usage["rows"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty())
        {
            assert_eq!(usage["rows"][0]["cost_usd"], "0.0045");
            break;
        }
        assert!(Instant::now() < deadline, "usage did not persist");
        thread::sleep(Duration::from_millis(20));
    }
    let (status1, log1) = server1.stop();
    assert_eq!(status1.code(), Some(0), "{}", log1.join("\n"));

    // Restart a brand new process against the exact same SQLite database.
    let upstream2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let (server2, admin2) = Server::start_with_admin(
        &[
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream2.local_addr().unwrap()),
            ),
            ("NARADA_STORAGE_SQLITE_PATH", db.to_str().unwrap()),
            (
                "NARADA_ADMIN_KEYS",
                &format!("ops:{}", sha256_hex(ADMIN_KEY.as_bytes())),
            ),
        ],
        None,
    );

    // Persisted usage is still queryable after restart.
    let usage2 = admin_request(admin2, "GET", "/admin/v1/usage?group_by=key", None);
    assert_eq!(usage2.status, 200, "{}", usage2.body);
    assert_eq!(usage2.json()["rows"][0]["cost_usd"], "0.0045");

    // Persisted budget spend blocks request #2 without contacting upstream.
    let resp2 = server2.send(&chat_request(&key, "fast", &[]));
    assert_eq!(resp2.status, 429, "{}", resp2.body);
    assert_eq!(resp2.json()["error"]["code"], "budget_exceeded");
    assert_no_connection(&upstream2);

    let (status2, log2) = server2.stop();
    assert_eq!(status2.code(), Some(0), "{}", log2.join("\n"));
}

#[test]
fn dashboard_key_rotation_and_revocation_workflow() {
    let dir = TempDir::new("rotation");
    let db = dir.0.join("narada.db");
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();

    let (server, admin) = Server::start_with_admin(
        &[
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream.local_addr().unwrap()),
            ),
            ("NARADA_STORAGE_SQLITE_PATH", db.to_str().unwrap()),
            (
                "NARADA_ADMIN_KEYS",
                &format!("ops:{}", sha256_hex(ADMIN_KEY.as_bytes())),
            ),
        ],
        None,
    );

    // Dashboard assets are served unauthenticated with strict security headers.
    let redirect = send_http(
        admin,
        b"GET / HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(redirect.status, 307);
    assert_eq!(redirect.header("location"), Some("/dashboard/"));

    let index = send_http(
        admin,
        b"GET /dashboard/ HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(index.status, 200);
    assert!(
        index
            .header("content-type")
            .is_some_and(|v| v.starts_with("text/html"))
    );
    assert!(
        index
            .header("content-security-policy")
            .is_some_and(|v| v.contains("default-src 'none'"))
    );
    assert_eq!(index.header("referrer-policy"), Some("no-referrer"));
    assert_eq!(index.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(index.header("cache-control"), Some("no-store"));

    let script = send_http(
        admin,
        b"GET /dashboard/app.js HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(script.status, 200);

    // Status endpoint reports healthy SQLite storage and enabled OpenAI provider.
    let status_resp = admin_request(admin, "GET", "/admin/v1/status", None);
    assert_eq!(status_resp.status, 200, "{}", status_resp.body);
    let status_json = status_resp.json();
    assert_eq!(status_json["storage"], true);
    assert_eq!(status_json["backend"], "sqlite");
    assert_eq!(status_json["providers"], json!(["openai"]));

    // Create org, team, and key-v1.
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations",
            Some(r#"{"id":"acme"}"#)
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations/acme/teams",
            Some(r#"{"id":"ops"}"#)
        )
        .status,
        201
    );
    let key1_resp = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/ops/keys",
        Some(r#"{"id":"key-v1"}"#),
    );
    assert_eq!(key1_resp.status, 201);
    let key1 = key1_resp.json()["key"].as_str().unwrap().to_owned();

    // Rotate by adding key-v2; both work during overlap.
    let key2_resp = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/ops/keys",
        Some(r#"{"id":"key-v2"}"#),
    );
    assert_eq!(key2_resp.status, 201);
    let key2 = key2_resp.json()["key"].as_str().unwrap().to_owned();

    let upstream_ok = r#"{"id":"c","object":"chat.completion","model":"gpt-test","choices":[]}"#;
    let mock = thread::spawn(move || {
        for _ in 0..3 {
            let (stream, _) = upstream.accept().unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut reader = BufReader::new(stream);
            let _ = read_http_request(&mut reader);
            write!(
                reader.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\
                 Content-Length: {}\r\n\r\n{upstream_ok}",
                upstream_ok.len()
            )
            .unwrap();
        }
    });
    assert_eq!(
        server.send(&chat_request(&key1, "gpt-test", &[])).status,
        200
    );
    assert_eq!(
        server.send(&chat_request(&key2, "gpt-test", &[])).status,
        200
    );

    // Disable key-v1: immediately rejected while key-v2 continues serving.
    assert_eq!(
        admin_request(
            admin,
            "PATCH",
            "/admin/v1/keys/key-v1",
            Some(r#"{"disabled":true}"#)
        )
        .status,
        200
    );
    assert_eq!(
        server.send(&chat_request(&key1, "gpt-test", &[])).status,
        401
    );
    assert_eq!(
        server.send(&chat_request(&key2, "gpt-test", &[])).status,
        200
    );
    mock.join().unwrap();

    // Delete key-v2: immediately rejected.
    assert_eq!(
        admin_request(admin, "DELETE", "/admin/v1/keys/key-v2", None).status,
        204
    );
    assert_eq!(
        server.send(&chat_request(&key2, "gpt-test", &[])).status,
        401
    );

    // Audit trail captures the full lifecycle in reverse chronological order.
    let audit = admin_request(admin, "GET", "/admin/v1/audit", None).json();
    let actions: Vec<&str> = audit["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap())
        .collect();
    assert_eq!(
        actions,
        [
            "key.delete",
            "key.update",
            "key.create",
            "key.create",
            "team.create",
            "organization.create",
        ]
    );

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    let text = log.join("\n");
    for secret in [&key1, &key2, &ADMIN_KEY.to_owned()] {
        assert!(!text.contains(secret.as_str()), "secret leaked in logs");
    }
}

#[test]
fn signed_webhooks_deliver_usage_and_audit_batches_and_flush_on_sigterm() {
    let dir = TempDir::new("webhooks");
    let db = dir.0.join("narada.db");
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let webhook_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let webhook_addr = webhook_listener.local_addr().unwrap();
    webhook_listener.set_nonblocking(true).unwrap();

    let stop_receiver = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_receiver);
    let receiver = thread::spawn(move || {
        let mut deliveries = Vec::new();
        while !stop_flag.load(Ordering::Acquire) {
            match webhook_listener.accept() {
                Ok((stream, _)) => {
                    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
                    let mut reader = BufReader::new(stream);
                    let req = read_http_request(&mut reader);
                    write!(
                        reader.get_mut(),
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    deliveries.push(req);
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(err) => panic!("webhook accept failed: {err}"),
            }
        }
        deliveries
    });

    let config = dir.write(
        "narada.toml",
        format!(
            r#"
[storage]
sqlite_path = "{db}"

[admin]
host = "127.0.0.1"

[[admin.keys]]
id = "ops"
sha256 = "{admin_hash}"

[[webhooks]]
name = "billing"
url = "http://{webhook_addr}/hook"
events = ["usage", "audit"]
batch_max_events = 10
flush_millis = 100
max_retries = 2
timeout_seconds = 5
"#,
            db = db.display(),
            admin_hash = sha256_hex(ADMIN_KEY.as_bytes()),
        ),
    );

    let (server, admin) = Server::start_with_admin(
        &[
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream.local_addr().unwrap()),
            ),
            ("NARADA_WEBHOOK_BILLING_SECRET", WEBHOOK_SECRET),
        ],
        Some(&config),
    );

    // Emit audit events via Admin API and a usage event via inference.
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations",
            Some(r#"{"id":"acme"}"#)
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations/acme/teams",
            Some(r#"{"id":"billing"}"#)
        )
        .status,
        201
    );
    let key = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/billing/keys",
        Some(r#"{"id":"k1"}"#),
    )
    .json()["key"]
        .as_str()
        .unwrap()
        .to_owned();

    let mock = answer_once(
        upstream,
        200,
        concat!(
            r#"{"id":"chatcmpl-wh","object":"chat.completion","model":"gpt-test","#,
            r#""choices":[],"usage":{"prompt_tokens":4,"completion_tokens":6,"total_tokens":10}}"#,
        ),
    );
    let resp = server.send(&chat_request(&key, "gpt-test", &[]));
    assert_eq!(resp.status, 200, "{}", resp.body);
    mock.join().unwrap();

    // SIGTERM flushes any queued webhook batches before exit.
    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    stop_receiver.store(true, Ordering::Release);
    let deliveries = receiver.join().unwrap();

    assert!(
        !deliveries.is_empty(),
        "expected signed webhook deliveries before shutdown"
    );
    let mut saw_audit = false;
    let mut saw_usage = false;
    for delivery in &deliveries {
        assert_eq!(delivery.request_line, "POST /hook HTTP/1.1");
        let id = delivery.header("narada-webhook-id").expect("webhook id");
        assert!(Uuid::parse_str(id).is_ok(), "invalid delivery uuid: {id}");
        let ts = delivery
            .header("narada-webhook-timestamp")
            .expect("webhook timestamp");
        let sig = delivery
            .header("narada-webhook-signature")
            .expect("webhook signature");
        assert_eq!(
            sig,
            hmac_sha256_v1(WEBHOOK_SECRET, ts, &delivery.body),
            "HMAC signature mismatch"
        );
        let payload: Value = serde_json::from_slice(&delivery.body).unwrap();
        let events = payload["events"].as_array().unwrap();
        assert!(!events.is_empty());
        match payload["type"].as_str() {
            Some("audit") => saw_audit = true,
            Some("usage") => {
                saw_usage = true;
                assert_eq!(events[0]["key_id"], "k1");
                assert_eq!(events[0]["usage"]["input_tokens"], 4);
                assert_eq!(events[0]["usage"]["output_tokens"], 6);
            }
            other => panic!("unexpected webhook batch type: {other:?}"),
        }
    }
    assert!(saw_audit, "expected at least one audit webhook batch");
    assert!(saw_usage, "expected at least one usage webhook batch");
    assert!(
        !log.join("\n").contains(WEBHOOK_SECRET),
        "webhook signing secret leaked in logs"
    );
}

#[test]
fn routing_rules_and_strategies_steer_traffic_by_tenant_and_header() {
    let dir = TempDir::new("routing");
    let usage_file = dir.0.join("usage.jsonl");
    let eu_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let us_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let tenant_key = "placeholder-tenant-key-routing";

    let config = dir.write(
        "narada.toml",
        format!(
            r#"
[metering]
usage_log_path = "{usage}"

[providers.custom.eu_cluster]
dialect = "openai"
base_url = "http://{eu}/v1"
auth = "bearer"

[providers.custom.us_cluster]
dialect = "openai"
base_url = "http://{us}/v1"
auth = "bearer"

[[models]]
name = "regional"
strategy = "least_in_flight"

[[models.deployments]]
provider = "eu_cluster"
model = "eu-model"
tags = ["eu"]

[[models.deployments]]
provider = "us_cluster"
model = "us-model"
tags = ["us"]

[[models.rules]]
when = {{ organization = ["acme"], header = {{ name = "x-narada-route-region", values = ["eu"] }} }}
require_tags = ["eu"]

[[models.rules]]
when = {{ organization = ["acme"], header = {{ name = "x-narada-route-region", values = ["us"] }} }}
require_tags = ["us"]

[[organizations]]
id = "acme"

[[organizations.teams]]
id = "platform"

[[organizations.teams.keys]]
id = "acme-key"
sha256 = "{key_hash}"
"#,
            usage = usage_file.display(),
            eu = eu_upstream.local_addr().unwrap(),
            us = us_upstream.local_addr().unwrap(),
            key_hash = sha256_hex(tenant_key.as_bytes()),
        ),
    );

    let server = Server::start(
        &[
            ("NARADA_PROVIDER_EU_CLUSTER_API_KEY", CUSTOM_KEY),
            ("NARADA_PROVIDER_US_CLUSTER_API_KEY", CUSTOM_KEY),
        ],
        Some(&config),
    );

    let eu_mock = answer_once(
        eu_upstream,
        200,
        r#"{"id":"eu-1","object":"chat.completion","model":"eu-model","choices":[]}"#,
    );
    let us_mock = answer_once(
        us_upstream,
        200,
        r#"{"id":"us-1","object":"chat.completion","model":"us-model","choices":[]}"#,
    );

    let eu_resp = server.send(&chat_request(
        tenant_key,
        "regional",
        &[("x-narada-route-region", "eu")],
    ));
    assert_eq!(eu_resp.status, 200, "{}", eu_resp.body);
    assert_eq!(eu_resp.json()["id"], "eu-1");
    let eu_req = eu_mock.join().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&eu_req.body).unwrap()["model"],
        "eu-model"
    );

    let us_resp = server.send(&chat_request(
        tenant_key,
        "regional",
        &[("x-narada-route-region", "us")],
    ));
    assert_eq!(us_resp.status, 200, "{}", us_resp.body);
    assert_eq!(us_resp.json()["id"], "us-1");
    let us_req = us_mock.join().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&us_req.body).unwrap()["model"],
        "us-model"
    );

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));

    let lines: Vec<Value> = fs::read_to_string(&usage_file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert_eq!(lines[0]["provider"], "eu_cluster");
    assert_eq!(lines[0]["rule"], 0);
    assert_eq!(lines[1]["provider"], "us_cluster");
    assert_eq!(lines[1]["rule"], 1);
}

#[test]
fn custom_anthropic_provider_serves_messages_and_chat_after_admin_alias_swap() {
    let dir = TempDir::new("custom-anthropic");
    let db = dir.0.join("narada.db");
    let relay = TcpListener::bind("127.0.0.1:0").unwrap();

    let config = dir.write(
        "narada.toml",
        format!(
            r#"
[storage]
sqlite_path = "{db}"

[admin]
host = "127.0.0.1"

[[admin.keys]]
id = "ops"
sha256 = "{admin_hash}"

[providers.custom.relay]
dialect = "anthropic"
base_url = "http://{relay_addr}"
auth = "bearer"
headers = {{ "x-team" = "gateway" }}
"#,
            db = db.display(),
            admin_hash = sha256_hex(ADMIN_KEY.as_bytes()),
            relay_addr = relay.local_addr().unwrap(),
        ),
    );

    let (server, admin) = Server::start_with_admin(
        &[("NARADA_PROVIDER_RELAY_API_KEY", CUSTOM_KEY)],
        Some(&config),
    );

    // Create org, team, key (still NO aliases in the catalog).
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations",
            Some(r#"{"id":"acme"}"#)
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations/acme/teams",
            Some(r#"{"id":"ai"}"#)
        )
        .status,
        201
    );
    let key = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/ai/keys",
        Some(r#"{"id":"k-relay"}"#),
    )
    .json()["key"]
        .as_str()
        .unwrap()
        .to_owned();

    let messages_body = json!({
        "model": "fast",
        "max_tokens": 16,
        "messages": [{"role": "user", "content": "hi"}],
    })
    .to_string();

    // Before adding any alias, /v1/messages is mounted (400 invalid_request_error, not 404).
    let before = server.send(&post_json(
        "/v1/messages",
        &[("x-api-key", &key), ("anthropic-version", "2023-06-01")],
        &messages_body,
    ));
    assert_eq!(before.status, 400, "{}", before.body);
    assert_eq!(before.json()["error"]["type"], "invalid_request_error");

    // Swap in an alias targeting the custom Anthropic provider.
    assert_eq!(
        admin_request(
            admin,
            "PUT",
            "/admin/v1/models/fast",
            Some(r#"{"deployments":[{"provider":"relay","model":"claude-custom"}]}"#),
        )
        .status,
        201
    );

    let anthropic_ok = concat!(
        r#"{"type":"message","id":"msg_custom","role":"assistant","model":"claude-custom","#,
        r#""content":[{"type":"text","text":"hello from relay"}],"stop_reason":"end_turn","#,
        r#""usage":{"input_tokens":5,"output_tokens":4}}"#,
    );
    let mock = thread::spawn(move || {
        let mut received = Vec::new();
        for _ in 0..2 {
            let (stream, _) = relay.accept().unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut reader = BufReader::new(stream);
            let req = read_http_request(&mut reader);
            write!(
                reader.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\
                 Content-Length: {}\r\n\r\n{anthropic_ok}",
                anthropic_ok.len()
            )
            .unwrap();
            received.push(req);
        }
        received
    });

    // Native /v1/messages passthrough.
    let msg_resp = server.send(&post_json(
        "/v1/messages",
        &[("x-api-key", &key), ("anthropic-version", "2023-06-01")],
        &messages_body,
    ));
    assert_eq!(msg_resp.status, 200, "{}", msg_resp.body);
    assert_eq!(msg_resp.json()["id"], "msg_custom");

    // Translated /v1/chat/completions -> Anthropic /v1/messages.
    let chat_resp = server.send(&chat_request(&key, "fast", &[]));
    assert_eq!(chat_resp.status, 200, "{}", chat_resp.body);
    let chat_json = chat_resp.json();
    assert_eq!(chat_json["object"], "chat.completion");
    assert_eq!(
        chat_json["choices"][0]["message"]["content"],
        "hello from relay"
    );

    let upstream_reqs = mock.join().unwrap();
    for req in &upstream_reqs {
        assert_eq!(req.request_line, "POST /v1/messages HTTP/1.1");
        assert_eq!(
            req.header("authorization"),
            Some(format!("Bearer {CUSTOM_KEY}").as_str())
        );
        assert_eq!(req.header("x-team"), Some("gateway"));
        assert_eq!(
            serde_json::from_slice::<Value>(&req.body).unwrap()["model"],
            "claude-custom"
        );
    }

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
}

#[cfg(feature = "wasm")]
#[test]
fn wasm_plugin_workflow_denies_rewrites_and_records_metrics() {
    let dir = TempDir::new("wasm-plugin");
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway_key = "placeholder-gateway-key-plugin";

    let deny =
        r#"{"action":"deny","status":403,"code":"secret_blocked","message":"Blocked by policy"}"#;
    let replace_req = r#"{"action":"replace","body":{"model":"rewritten-model","messages":[{"role":"user","content":"sanitized"}]}}"#;
    let replace_resp =
        r#"{"action":"replace","body":{"id":"plugin-replaced","object":"chat.completion"}}"#;
    let packed = |offset: u32, len: usize| -> i64 {
        (i64::from(offset) << 32) | i64::try_from(len).unwrap()
    };
    let wat_literal = |s: &str| -> String {
        let mut out = String::from("\"");
        for byte in s.bytes() {
            if (byte.is_ascii_graphic() && byte != b'"' && byte != b'\\') || byte == b' ' {
                out.push(char::from(byte));
            } else {
                out.push_str(&format!("\\{byte:02x}"));
            }
        }
        out.push('"');
        out
    };
    // Request hook scans the input JSON for the byte '!' (0x21): if present,
    // denies with 403; otherwise replaces the request body. Response hook
    // always replaces JSON responses.
    let wat = format!(
        r#"(module
  (memory (export "memory") 1)
  (global $next (mut i32) (i32.const 8192))
  (data (i32.const 0) {deny_lit})
  (data (i32.const 1024) {req_lit})
  (data (i32.const 2048) {resp_lit})
  (func (export "narada_alloc") (param $len i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $next))
    (global.set $next (i32.add (global.get $next) (local.get $len)))
    (local.get $ptr))
  (func (export "narada_on_request") (param $ptr i32) (param $len i32) (result i64)
    (local $i i32)
    (block $done
      (loop $scan
        (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
        (if (i32.eq (i32.load8_u (i32.add (local.get $ptr) (local.get $i))) (i32.const 33))
          (then (return (i64.const {deny_packed}))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $scan)))
    (i64.const {req_packed}))
  (func (export "narada_on_response") (param $ptr i32) (param $len i32) (result i64)
    (i64.const {resp_packed}))
)"#,
        deny_lit = wat_literal(deny),
        req_lit = wat_literal(replace_req),
        resp_lit = wat_literal(replace_resp),
        deny_packed = packed(0, deny.len()),
        req_packed = packed(1024, replace_req.len()),
        resp_packed = packed(2048, replace_resp.len()),
    );
    let wasm = wat::parse_str(&wat).unwrap();
    let wasm_path = dir.write("guard.wasm", &wasm);
    let wasm_sha = sha256_hex(&wasm);

    let config = dir.write(
        "narada.toml",
        format!(
            r#"
[admin]
host = "127.0.0.1"

[[admin.keys]]
id = "ops"
sha256 = "{admin_hash}"

[[plugins]]
name = "guard"
path = "{wasm_path}"
sha256 = "{wasm_sha}"
hooks = ["request", "response"]
failure = "deny"
timeout_millis = 500
"#,
            admin_hash = sha256_hex(ADMIN_KEY.as_bytes()),
            wasm_path = wasm_path.display(),
        ),
    );

    let (server, admin) = Server::start_with_admin(
        &[
            ("NARADA_GATEWAY_API_KEYS", gateway_key),
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream.local_addr().unwrap()),
            ),
        ],
        Some(&config),
    );

    // 1. Denied request (contains '!' marker) never reaches upstream.
    let blocked_body = json!({
        "model": "gpt-test",
        "messages": [{"role": "user", "content": "FORBIDDEN_SECRET!"}],
    })
    .to_string();
    let denied = server.send(&post_json(
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {gateway_key}"))],
        &blocked_body,
    ));
    assert_eq!(denied.status, 403, "{}", denied.body);
    assert_eq!(
        denied.json(),
        json!({"error": {"code": "secret_blocked", "message": "Blocked by policy"}})
    );
    assert_no_connection(&upstream);

    // 2. Clean request is rewritten on the way to upstream and replaced on response.
    upstream.set_nonblocking(false).unwrap();
    let mock = answer_once(
        upstream,
        200,
        r#"{"id":"upstream-raw","object":"chat.completion","model":"rewritten-model","choices":[]}"#,
    );
    let clean_body = json!({
        "model": "gpt-test",
        "messages": [{"role": "user", "content": "normal prompt"}],
    })
    .to_string();
    let ok = server.send(&post_json(
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {gateway_key}"))],
        &clean_body,
    ));
    assert_eq!(ok.status, 200, "{}", ok.body);
    assert_eq!(
        ok.json(),
        json!({"id": "plugin-replaced", "object": "chat.completion"})
    );
    let uploaded = mock.join().unwrap();
    let uploaded_json: Value = serde_json::from_slice(&uploaded.body).unwrap();
    assert_eq!(uploaded_json["model"], "rewritten-model");
    assert_eq!(uploaded_json["messages"][0]["content"], "sanitized");

    // 3. Metrics record all three plugin outcomes.
    let metrics = admin_request(admin, "GET", "/metrics", None);
    assert_eq!(metrics.status, 200);
    for (hook, result) in [
        ("request", "deny"),
        ("request", "replace"),
        ("response", "replace"),
    ] {
        let series = format!(
            r#"narada_plugin_calls_total{{plugin="guard",hook="{hook}",result="{result}"}}"#
        );
        assert_eq!(
            metric_value(&metrics.body, &series).as_deref(),
            Some("1"),
            "missing {series} in:\n{}",
            metrics.body
        );
    }

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    assert!(
        !log.join("\n").contains("FORBIDDEN_SECRET"),
        "denied prompt leaked in logs"
    );
}

#[cfg(not(feature = "wasm"))]
#[test]
fn configured_plugin_without_wasm_feature_refuses_startup() {
    let dir = TempDir::new("no-wasm");
    let dummy_wasm = dir.write("dummy.wasm", b"\0asm\x01\x00\x00\x00");
    let config = dir.write(
        "narada.toml",
        format!(
            r#"
[[plugins]]
name = "guard"
path = "{}"
hooks = ["request"]
"#,
            dummy_wasm.display()
        ),
    );
    let output = Command::new(env!("CARGO_BIN_EXE_narada"))
        .args(["serve", "--config"])
        .arg(&config)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NARADA_SERVER_HOST", "127.0.0.1")
        .env("NARADA_SERVER_PORT", free_port().to_string())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("plugins require the wasm feature"),
        "{stderr}"
    );
}

#[test]
fn models_discovery_reflects_live_aliases_and_tenant_allowlists() {
    let dir = TempDir::new("models-discovery");
    let db = dir.0.join("narada.db");
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();

    let (server, admin) = Server::start_with_admin(
        &[
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream.local_addr().unwrap()),
            ),
            ("NARADA_STORAGE_SQLITE_PATH", db.to_str().unwrap()),
            (
                "NARADA_ADMIN_KEYS",
                &format!("ops:{}", sha256_hex(ADMIN_KEY.as_bytes())),
            ),
        ],
        None,
    );

    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations",
            Some(r#"{"id":"acme"}"#)
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin,
            "POST",
            "/admin/v1/organizations/acme/teams",
            Some(r#"{"id":"search"}"#)
        )
        .status,
        201
    );
    let full_key = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/search/keys",
        Some(r#"{"id":"full"}"#),
    )
    .json()["key"]
        .as_str()
        .unwrap()
        .to_owned();
    let limited_key = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/search/keys",
        Some(r#"{"id":"limited","models":["fast*"]}"#),
    )
    .json()["key"]
        .as_str()
        .unwrap()
        .to_owned();

    let get_models = |token: &str| {
        let req = format!(
            "GET /v1/models HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        );
        let resp = server.send(req.as_bytes());
        assert_eq!(resp.status, 200, "{}", resp.body);
        resp.json()["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    // Initially empty before aliases are added.
    assert!(get_models(&full_key).is_empty());

    // Live catalog swaps immediately appear in GET /v1/models.
    assert_eq!(
        admin_request(
            admin,
            "PUT",
            "/admin/v1/models/smart",
            Some(r#"{"deployments":[{"provider":"openai","model":"gpt-5"}]}"#),
        )
        .status,
        201
    );
    assert_eq!(
        admin_request(
            admin,
            "PUT",
            "/admin/v1/models/fast-mini",
            Some(r#"{"deployments":[{"provider":"openai","model":"gpt-5-mini"}]}"#),
        )
        .status,
        201
    );

    assert_eq!(get_models(&full_key), ["fast-mini", "smart"]);
    assert_eq!(get_models(&limited_key), ["fast-mini"]);

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
}

#[test]
fn provider_presets_route_to_local_ollama_and_cloud_qwen_and_gemini() {
    let dir = TempDir::new("provider-presets");
    let ollama_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let qwen_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gemini_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway_key = "placeholder-preset-gateway-key";

    let config_path = dir.write(
        "narada.toml",
        r#"
[providers.custom.ollama]
preset = "ollama"

[providers.custom.qwen]
preset = "qwen"

[providers.custom.gemini]
preset = "gemini"

[[models]]
name = "local-first"
strategy = "priority"

[[models.deployments]]
provider = "ollama"
model = "qwen2.5:14b"
priority = 0

[[models.deployments]]
provider = "qwen"
model = "qwen-plus"
priority = 1

[[models.deployments]]
provider = "gemini"
model = "gemini-2.5-flash"
priority = 2
"#,
    );

    let server = Server::start(
        &[
            ("NARADA_GATEWAY_API_KEYS", gateway_key),
            (
                "NARADA_PROVIDER_OLLAMA_BASE_URL",
                &format!("http://{}/v1", ollama_upstream.local_addr().unwrap()),
            ),
            (
                "NARADA_PROVIDER_QWEN_BASE_URL",
                &format!("http://{}/v1", qwen_upstream.local_addr().unwrap()),
            ),
            ("NARADA_PROVIDER_QWEN_API_KEY", "placeholder-qwen-key"),
            (
                "NARADA_PROVIDER_GEMINI_BASE_URL",
                &format!("http://{}/v1", gemini_upstream.local_addr().unwrap()),
            ),
            ("NARADA_PROVIDER_GEMINI_API_KEY", "placeholder-gemini-key"),
        ],
        Some(&config_path),
    );

    // 1) Local Ollama answers with no Authorization header.
    let ollama_mock = answer_once(
        ollama_upstream,
        200,
        r#"{"id":"chatcmpl-ollama","object":"chat.completion","model":"qwen2.5:14b","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":7,"total_tokens":12}}"#,
    );
    let resp1 = server.send(&chat_request(gateway_key, "local-first", &[]));
    assert_eq!(resp1.status, 200, "{}", resp1.body);
    let seen_ollama = ollama_mock.join().unwrap();
    assert!(seen_ollama.header("authorization").is_none());
    let ollama_body: Value = serde_json::from_slice(&seen_ollama.body).unwrap();
    assert_eq!(ollama_body["model"], "qwen2.5:14b");

    // 2) Failover when Ollama is gone -> Qwen fails 503 -> Gemini succeeds with Bearer key.
    let qwen_mock = answer_once(qwen_upstream, 503, r#"{"error":{"message":"busy"}}"#);
    let gemini_mock = answer_once(
        gemini_upstream,
        200,
        r#"{"id":"chatcmpl-gemini","object":"chat.completion","model":"gemini-2.5-flash","choices":[],"usage":{"prompt_tokens":8,"completion_tokens":9,"total_tokens":17}}"#,
    );
    let resp2 = server.send(&chat_request(gateway_key, "local-first", &[]));
    assert_eq!(resp2.status, 200, "{}", resp2.body);
    let seen_qwen = qwen_mock.join().unwrap();
    assert_eq!(
        seen_qwen.header("authorization"),
        Some("Bearer placeholder-qwen-key")
    );
    let seen_gemini = gemini_mock.join().unwrap();
    assert_eq!(
        seen_gemini.header("authorization"),
        Some("Bearer placeholder-gemini-key")
    );
    let gemini_body: Value = serde_json::from_slice(&seen_gemini.body).unwrap();
    assert_eq!(gemini_body["model"], "gemini-2.5-flash");

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
}

fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn encode_aws_event_frame(headers: &[(&str, &str)], payload: &[u8]) -> Vec<u8> {
    let mut header_bytes = Vec::new();
    for (name, value) in headers {
        header_bytes.push(u8::try_from(name.len()).unwrap());
        header_bytes.extend_from_slice(name.as_bytes());
        header_bytes.push(7);
        header_bytes.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
        header_bytes.extend_from_slice(value.as_bytes());
    }
    let total_len = u32::try_from(16 + header_bytes.len() + payload.len()).unwrap();
    let headers_len = u32::try_from(header_bytes.len()).unwrap();
    let mut frame = Vec::with_capacity(total_len as usize);
    frame.extend_from_slice(&total_len.to_be_bytes());
    frame.extend_from_slice(&headers_len.to_be_bytes());
    frame.extend_from_slice(&crc32_ieee(&frame[..8]).to_be_bytes());
    frame.extend_from_slice(&header_bytes);
    frame.extend_from_slice(payload);
    frame.extend_from_slice(&crc32_ieee(&frame).to_be_bytes());
    frame
}

fn answer_raw_once(
    listener: &TcpListener,
    status: u16,
    content_type: &str,
    extra_headers: &str,
    body: Vec<u8>,
) -> ReceivedRequest {
    let (stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    let mut reader = BufReader::new(stream);
    let received = read_http_request(&mut reader);
    let head = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\n{extra_headers}Connection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    reader.get_mut().write_all(head.as_bytes()).unwrap();
    reader.get_mut().write_all(&body).unwrap();
    received
}

#[test]
fn native_gemini_and_bedrock_providers_serve_json_and_streaming_chat() {
    let dir = TempDir::new("gemini-bedrock-native");
    let usage_log = dir.0.join("usage.jsonl");
    let gemini_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let bedrock_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway_key = "placeholder-native-gateway-key";

    let config_path = dir.write(
        "narada.toml",
        format!(
            r#"
[metering]
usage_log_path = "{}"

[providers.custom.gemini_native]
preset = "gemini_native"

[providers.custom.bedrock]
preset = "bedrock"
region = "us-east-1"

[[models]]
name = "gemini-fast"

[[models.deployments]]
provider = "gemini_native"
model = "gemini-2.5-flash"

[[pricing]]
provider = "bedrock"
model = "anthropic.claude-*"
effective_from = 2026-01-01T00:00:00Z
input_per_million = "3"
output_per_million = "15"

[[models]]
name = "bedrock-claude"

[[models.deployments]]
provider = "bedrock"
model = "anthropic.claude-3-5-sonnet-20241022-v2:0"
"#,
            usage_log.display()
        ),
    );

    let server = Server::start(
        &[
            ("NARADA_GATEWAY_API_KEYS", gateway_key),
            (
                "NARADA_PROVIDER_GEMINI_NATIVE_BASE_URL",
                &format!("http://{}/v1beta", gemini_upstream.local_addr().unwrap()),
            ),
            (
                "NARADA_PROVIDER_GEMINI_NATIVE_API_KEY",
                "placeholder-goog-key",
            ),
            (
                "NARADA_PROVIDER_BEDROCK_BASE_URL",
                &format!("http://{}", bedrock_upstream.local_addr().unwrap()),
            ),
            (
                "NARADA_PROVIDER_BEDROCK_ACCESS_KEY_ID",
                "AKIAIOSFODNN7EXAMPLE",
            ),
            (
                "NARADA_PROVIDER_BEDROCK_SECRET_ACCESS_KEY",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            ),
        ],
        Some(&config_path),
    );

    // 1) Native Gemini JSON + SSE streaming
    let gemini_handle = thread::spawn(move || {
        let req1 = answer_raw_once(
            &gemini_upstream,
            200,
            "application/json",
            "x-goog-request-id: goog-req-1\r\n",
            br#"{"responseId":"g1","candidates":[{"content":{"role":"model","parts":[{"text":"Hello from Gemini"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":2,"thoughtsTokenCount":3}}"#.to_vec(),
        );
        let sse = concat!(
            "data: {\"responseId\":\"g2\",\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Streamed \"}]}}],\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":2}}\n\n",
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Gemini\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":4}}\n\n",
        );
        let req2 = answer_raw_once(
            &gemini_upstream,
            200,
            "text/event-stream",
            "",
            sse.as_bytes().to_vec(),
        );
        (req1, req2)
    });

    let g_resp = server.send(&chat_request(gateway_key, "gemini-fast", &[]));
    assert_eq!(g_resp.status, 200, "{}", g_resp.body);
    assert_eq!(g_resp.header("x-upstream-request-id"), Some("goog-req-1"));
    let g_json = g_resp.json();
    assert_eq!(
        g_json["choices"][0]["message"]["content"],
        "Hello from Gemini"
    );
    assert_eq!(g_json["usage"]["prompt_tokens"], 12);
    assert_eq!(g_json["usage"]["completion_tokens"], 5);

    let g_stream_body = json!({
        "model": "gemini-fast",
        "stream": true,
        "stream_options": {"include_usage": true},
        "messages": [{"role": "user", "content": "hi"}]
    })
    .to_string();
    let g_stream_resp = server.send(&post_json(
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {gateway_key}"))],
        &g_stream_body,
    ));
    assert_eq!(g_stream_resp.status, 200, "{}", g_stream_resp.body);
    assert!(g_stream_resp.body.contains("Streamed "));
    assert!(g_stream_resp.body.contains("Gemini"));
    assert!(g_stream_resp.body.contains("data: [DONE]"));

    let (g_req1, g_req2) = gemini_handle.join().unwrap();
    assert!(
        g_req1
            .request_line
            .starts_with("POST /v1beta/models/gemini-2.5-flash:generateContent "),
        "{}",
        g_req1.request_line
    );
    assert_eq!(
        g_req1.header("x-goog-api-key"),
        Some("placeholder-goog-key")
    );
    assert!(
        g_req2
            .request_line
            .starts_with("POST /v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse "),
        "{}",
        g_req2.request_line
    );

    // 2) Native Bedrock Converse JSON + EventStream binary streaming with SigV4
    let bedrock_handle = thread::spawn(move || {
        let req1 = answer_raw_once(
            &bedrock_upstream,
            200,
            "application/json",
            "x-amzn-requestid: amzn-req-1\r\n",
            br#"{"output":{"message":{"role":"assistant","content":[{"text":"Hello from Bedrock"}]}},"stopReason":"end_turn","usage":{"inputTokens":15,"outputTokens":6}}"#.to_vec(),
        );
        let mut wire = encode_aws_event_frame(
            &[(":message-type", "event"), (":event-type", "messageStart")],
            br#"{"role":"assistant"}"#,
        );
        wire.extend(encode_aws_event_frame(
            &[
                (":message-type", "event"),
                (":event-type", "contentBlockDelta"),
            ],
            br#"{"contentBlockIndex":0,"delta":{"text":"Streamed Bedrock"}}"#,
        ));
        wire.extend(encode_aws_event_frame(
            &[(":message-type", "event"), (":event-type", "messageStop")],
            br#"{"stopReason":"end_turn"}"#,
        ));
        wire.extend(encode_aws_event_frame(
            &[(":message-type", "event"), (":event-type", "metadata")],
            br#"{"usage":{"inputTokens":9,"outputTokens":3}}"#,
        ));
        let req2 = answer_raw_once(
            &bedrock_upstream,
            200,
            "application/vnd.amazon.eventstream",
            "x-amzn-requestid: amzn-req-2\r\n",
            wire,
        );
        (req1, req2)
    });

    let b_resp = server.send(&chat_request(gateway_key, "bedrock-claude", &[]));
    assert_eq!(b_resp.status, 200, "{}", b_resp.body);
    assert_eq!(b_resp.header("x-upstream-request-id"), Some("amzn-req-1"));
    let b_json = b_resp.json();
    assert_eq!(
        b_json["choices"][0]["message"]["content"],
        "Hello from Bedrock"
    );
    assert_eq!(b_json["usage"]["prompt_tokens"], 15);
    assert_eq!(b_json["usage"]["completion_tokens"], 6);

    let b_stream_body = json!({
        "model": "bedrock-claude",
        "stream": true,
        "stream_options": {"include_usage": true},
        "messages": [{"role": "user", "content": "hi"}]
    })
    .to_string();
    let b_stream_resp = server.send(&post_json(
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {gateway_key}"))],
        &b_stream_body,
    ));
    assert_eq!(b_stream_resp.status, 200, "{}", b_stream_resp.body);
    assert!(b_stream_resp.body.contains("Streamed Bedrock"));
    assert!(b_stream_resp.body.contains("data: [DONE]"));

    // Converse takes no image URLs: rejected without contacting Bedrock.
    let image = json!({
        "model": "bedrock-claude",
        "messages": [{"role": "user", "content": [
            {"type": "image_url", "image_url": {"url": "https://example.test/a.png"}}
        ]}]
    })
    .to_string();
    let rejected = server.send(&post_json(
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {gateway_key}"))],
        &image,
    ));
    assert_eq!(rejected.status, 400, "{}", rejected.body);
    assert_eq!(rejected.json()["error"]["code"], "unsupported_feature");

    let (b_req1, b_req2) = bedrock_handle.join().unwrap();
    assert!(
        b_req1
            .request_line
            .starts_with("POST /model/anthropic.claude-3-5-sonnet-20241022-v2%3A0/converse "),
        "{}",
        b_req1.request_line
    );
    assert!(
        b_req1
            .header("authorization")
            .is_some_and(|v| v.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/"))
    );
    assert!(b_req1.header("x-amz-date").is_some());
    assert!(b_req1.header("x-amz-content-sha256").is_some());
    assert!(
        b_req2.request_line.starts_with(
            "POST /model/anthropic.claude-3-5-sonnet-20241022-v2%3A0/converse-stream "
        ),
        "{}",
        b_req2.request_line
    );

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));

    // All four metered requests (JSON + streaming for both providers) landed in usage.jsonl.
    let lines: Vec<Value> = fs::read_to_string(&usage_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|e| e["provider"] == "gemini_native" && e["usage"]["input_tokens"] == 12),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|e| e["provider"] == "gemini_native" && e["usage"]["input_tokens"] == 7),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|e| e["provider"] == "bedrock" && e["usage"]["input_tokens"] == 15),
        "{lines:#?}"
    );
    // Bedrock names no model in responses; the deployment's model is priced.
    assert!(
        lines
            .iter()
            .any(|e| e["provider"] == "bedrock" && e["cost_usd"] == "0.000135"),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|e| e["provider"] == "bedrock" && e["usage"]["input_tokens"] == 9),
        "{lines:#?}"
    );
}

#[test]
fn deterministic_cache_and_usage_tag_attribution_workflow() {
    let dir = TempDir::new("cache-and-tags");
    let usage_log = dir.0.join("usage.jsonl");
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway_key = "placeholder-cache-gateway-key";

    let config_path = dir.write(
        "narada.toml",
        format!(
            r#"
[metering]
usage_log_path = "{}"

[cache]
enabled = true
max_entries = 16
max_entry_bytes = 65536
ttl_seconds = 60
"#,
            usage_log.display()
        ),
    );

    let (server, admin) = Server::start_with_admin(
        &[
            ("NARADA_GATEWAY_API_KEYS", gateway_key),
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", upstream.local_addr().unwrap()),
            ),
            (
                "NARADA_ADMIN_KEYS",
                &format!("ops:{}", sha256_hex(ADMIN_KEY.as_bytes())),
            ),
        ],
        Some(&config_path),
    );

    // Only ONE upstream call should happen across two identical temperature=0 requests.
    let mock = answer_once(
        upstream,
        200,
        r#"{"id":"chatcmpl-cached","object":"chat.completion","model":"gpt-5","choices":[{"index":0,"message":{"role":"assistant","content":"deterministic"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}"#,
    );

    let body = json!({
        "model": "gpt-5",
        "temperature": 0,
        "messages": [{"role": "user", "content": "2+2?"}]
    })
    .to_string();
    let auth = format!("Bearer {gateway_key}");

    let req1 = post_json(
        "/v1/chat/completions",
        &[
            ("Authorization", auth.as_str()),
            ("x-narada-tag", "checkout/svc:user-42"),
        ],
        &body,
    );
    let resp1 = server.send(&req1);
    assert_eq!(resp1.status, 200, "{}", resp1.body);
    assert_eq!(resp1.header("x-narada-cache"), Some("MISS"));
    assert_eq!(
        resp1.json()["choices"][0]["message"]["content"],
        "deterministic"
    );
    let _ = mock.join().unwrap();

    // Second identical request is answered from cache without contacting upstream.
    let resp2 = server.send(&req1);
    assert_eq!(resp2.status, 200, "{}", resp2.body);
    assert_eq!(resp2.header("x-narada-cache"), Some("HIT"));
    assert_eq!(
        resp2.json()["choices"][0]["message"]["content"],
        "deterministic"
    );

    // Prometheus metrics record 1 miss and 1 hit.
    let metrics = admin_request(admin, "GET", "/metrics", None);
    assert_eq!(metrics.status, 200);
    assert_eq!(
        metric_value(
            &metrics.body,
            r#"narada_cache_lookups_total{result="miss"}"#
        )
        .as_deref(),
        Some("1"),
        "{}",
        metrics.body
    );
    assert_eq!(
        metric_value(&metrics.body, r#"narada_cache_lookups_total{result="hit"}"#).as_deref(),
        Some("1"),
        "{}",
        metrics.body
    );

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));

    // Usage log contains the single upstream attempt with the sanitized custom tag.
    let lines: Vec<Value> = fs::read_to_string(&usage_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_eq!(lines[0]["tag"], "checkout/svc:user-42");
    assert_eq!(lines[0]["usage"]["input_tokens"], 10);
}

#[test]
fn embeddings_responses_and_reverse_translated_messages_workflow() {
    let dir = TempDir::new("api-expansion");
    let usage_log = dir.0.join("usage.jsonl");
    let openai_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway_key = "placeholder-api-expansion-key";

    let config_path = dir.write(
        "narada.toml",
        format!(
            r#"
[metering]
usage_log_path = "{}"

[[models]]
name = "embed-fast"

[[models.deployments]]
provider = "openai"
model = "text-embedding-3-small"

[[models]]
name = "resp-fast"

[[models.deployments]]
provider = "openai"
model = "gpt-5-mini"

[[models]]
name = "claude-on-openai"

[[models.deployments]]
provider = "openai"
model = "gpt-5"
"#,
            usage_log.display()
        ),
    );

    let server = Server::start(
        &[
            ("NARADA_GATEWAY_API_KEYS", gateway_key),
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_OPENAI_BASE_URL",
                &format!("http://{}/v1", openai_upstream.local_addr().unwrap()),
            ),
        ],
        Some(&config_path),
    );

    let mock = thread::spawn(move || {
        let accept_and_reply = |content_type: &str, body: &[u8]| {
            let (stream, _) = openai_upstream.accept().unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut reader = BufReader::new(stream);
            let received = read_http_request(&mut reader);
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            reader.get_mut().write_all(head.as_bytes()).unwrap();
            reader.get_mut().write_all(body).unwrap();
            received
        };

        let emb = accept_and_reply(
            "application/json",
            br#"{"object":"list","model":"text-embedding-3-small","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":11,"total_tokens":11}}"#,
        );
        let resp = accept_and_reply(
            "application/json",
            br#"{"id":"resp_1","object":"response","model":"gpt-5-mini","output":[],"usage":{"input_tokens":14,"output_tokens":6,"total_tokens":20}}"#,
        );
        let rev_json = accept_and_reply(
            "application/json",
            br#"{"id":"chatcmpl-rev1","object":"chat.completion","model":"gpt-5","choices":[{"index":0,"message":{"role":"assistant","content":"Translated reply"},"finish_reason":"stop"}],"usage":{"prompt_tokens":18,"completion_tokens":7,"total_tokens":25}}"#,
        );
        let sse = concat!(
            "data: {\"id\":\"chatcmpl-rev2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Streamed \"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-rev2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Anthropic\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"id\":\"chatcmpl-rev2\",\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":3}}\n\n",
            "data: [DONE]\n\n",
        );
        let rev_sse = accept_and_reply("text/event-stream", sse.as_bytes());
        (emb, resp, rev_json, rev_sse)
    });

    let auth = format!("Bearer {gateway_key}");

    // 1) POST /v1/embeddings routed via alias
    let emb_resp = server.send(&post_json(
        "/v1/embeddings",
        &[("Authorization", auth.as_str())],
        &json!({"model": "embed-fast", "input": "hello world"}).to_string(),
    ));
    assert_eq!(emb_resp.status, 200, "{}", emb_resp.body);
    assert_eq!(emb_resp.json()["data"][0]["embedding"], json!([0.1, 0.2]));

    // 2) POST /v1/responses routed via alias
    let responses_resp = server.send(&post_json(
        "/v1/responses",
        &[("Authorization", auth.as_str())],
        &json!({"model": "resp-fast", "input": "hello"}).to_string(),
    ));
    assert_eq!(responses_resp.status, 200, "{}", responses_resp.body);
    assert_eq!(responses_resp.json()["id"], "resp_1");

    // 3) POST /v1/messages reverse-translated to OpenAI (JSON)
    let rev_json_resp = server.send(&post_json(
        "/v1/messages",
        &[
            ("x-api-key", gateway_key),
            ("anthropic-version", "2023-06-01"),
        ],
        &json!({
            "model": "claude-on-openai",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "hi"}]
        })
        .to_string(),
    ));
    assert_eq!(rev_json_resp.status, 200, "{}", rev_json_resp.body);
    let rev_parsed = rev_json_resp.json();
    assert_eq!(rev_parsed["type"], "message");
    assert_eq!(rev_parsed["model"], "claude-on-openai");
    assert_eq!(rev_parsed["content"][0]["text"], "Translated reply");
    assert_eq!(rev_parsed["stop_reason"], "end_turn");

    // 4) POST /v1/messages reverse-translated to OpenAI (SSE streaming)
    let rev_sse_resp = server.send(&post_json(
        "/v1/messages",
        &[
            ("x-api-key", gateway_key),
            ("anthropic-version", "2023-06-01"),
        ],
        &json!({
            "model": "claude-on-openai",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}]
        })
        .to_string(),
    ));
    assert_eq!(rev_sse_resp.status, 200, "{}", rev_sse_resp.body);
    assert!(rev_sse_resp.body.contains("event: message_start"));
    assert!(rev_sse_resp.body.contains("Streamed "));
    assert!(rev_sse_resp.body.contains("Anthropic"));
    assert!(rev_sse_resp.body.contains("event: message_stop"));

    let (seen_emb, seen_resp, seen_rev_json, seen_rev_sse) = mock.join().unwrap();
    assert!(seen_emb.request_line.starts_with("POST /v1/embeddings "));
    assert_eq!(
        serde_json::from_slice::<Value>(&seen_emb.body).unwrap()["model"],
        "text-embedding-3-small"
    );
    assert!(seen_resp.request_line.starts_with("POST /v1/responses "));
    assert_eq!(
        serde_json::from_slice::<Value>(&seen_resp.body).unwrap()["model"],
        "gpt-5-mini"
    );
    assert!(
        seen_rev_json
            .request_line
            .starts_with("POST /v1/chat/completions ")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&seen_rev_json.body).unwrap()["model"],
        "gpt-5"
    );
    assert!(
        seen_rev_sse
            .request_line
            .starts_with("POST /v1/chat/completions ")
    );

    let (status, log) = server.stop();
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));

    let lines: Vec<Value> = fs::read_to_string(&usage_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|e| e["route"] == "embeddings" && e["usage"]["input_tokens"] == 11),
        "{lines:#?}"
    );
    assert!(
        lines.iter().any(|e| e["route"] == "responses"
            && e["usage"]["input_tokens"] == 14
            && e["usage"]["output_tokens"] == 6),
        "{lines:#?}"
    );
    assert!(
        lines.iter().any(|e| e["route"] == "messages"
            && e["mode"] == "translated"
            && e["usage"]["input_tokens"] == 18),
        "{lines:#?}"
    );
    assert!(
        lines.iter().any(|e| e["route"] == "messages"
            && e["mode"] == "translated"
            && e["usage"]["input_tokens"] == 9),
        "{lines:#?}"
    );
}
