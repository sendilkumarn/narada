//! End-to-end tests that run the `narada` binary on a loopback port.
//!
//! The tests coordinate through the process's log output and exit status
//! rather than sleeping, and they send real signals, so they are Unix-only.
#![cfg(unix)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(10);
const SETTINGS: [&str; 6] = [
    "NARADA_SERVER_HOST",
    "NARADA_SERVER_PORT",
    "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
    "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
    "NARADA_LOGGING_LEVEL",
    "NARADA_LOGGING_FORMAT",
];

/// A running `narada serve` process whose stderr is read line by line.
struct Server {
    child: Child,
    address: SocketAddr,
    lines: Receiver<String>,
    log: Vec<String>,
}

impl Server {
    /// Starts Narada on a free loopback port and waits until it is listening.
    fn start(settings: &[(&str, &str)]) -> Self {
        // Another process can take the probed port before Narada binds it.
        for _ in 0..5 {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let mut server = Self::spawn(port, settings);
            if server
                .wait_for_line(|line| line.contains("HTTP listener bound"))
                .is_some()
            {
                return server;
            }
            let status = server.child.wait().unwrap();
            let log = server.log.join("\n");
            assert!(
                log.contains("cannot bind HTTP listener"),
                "narada exited with {status} before listening:\n{log}"
            );
        }
        panic!("no free port was found for narada");
    }

    fn spawn(port: u16, settings: &[(&str, &str)]) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_narada"));
        command.arg("serve");
        for name in SETTINGS {
            command.env_remove(name);
        }
        command
            .env("NARADA_SERVER_PORT", port.to_string())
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
            lines,
            log: Vec::new(),
        }
    }

    /// Records stderr lines until one matches, the stream ends, or the
    /// timeout passes.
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

    /// Sends a raw HTTP/1.1 request on a new connection and reads the response.
    fn send(&self, request: &[u8]) -> Response {
        let mut stream = TcpStream::connect_timeout(&self.address, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        stream.write_all(request).unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        Response::parse(&raw)
    }

    fn get(&self, path: &str) -> Response {
        self.send(
            format!("GET {path} HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
    }

    /// Sends `signal`, waits for the process to exit, and returns its status
    /// and complete stderr output.
    fn stop(mut self, signal: &str) -> (ExitStatus, Vec<String>) {
        let status = Command::new("kill")
            .args([format!("-{signal}"), self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success(), "kill -{signal} failed");
        while self.wait_for_line(|_| false).is_some() {}
        let status = self.child.wait().unwrap();
        (status, std::mem::take(&mut self.log))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Leave no process behind when a test fails.
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Response {
    fn parse(raw: &str) -> Self {
        let (head, body) = raw.split_once("\r\n\r\n").expect("complete response head");
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.strip_prefix("HTTP/1.1 "))
            .and_then(|rest| rest.get(..3))
            .and_then(|code| code.parse().ok())
            .unwrap_or_else(|| panic!("invalid status line in {raw:?}"));
        let headers = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.trim().to_ascii_lowercase(), value.trim().to_owned())
            })
            .collect();
        Self {
            status,
            headers,
            body: body.to_owned(),
        }
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header == name)
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        assert_eq!(self.header("content-type"), Some("application/json"));
        serde_json::from_str(&self.body).unwrap()
    }

    fn request_id(&self) -> &str {
        let id = self.header("x-request-id").expect("x-request-id header");
        assert_eq!(id.len(), 36, "{id}");
        assert_eq!(id.as_bytes()[14], b'4', "{id} is not a UUID v4");
        id
    }
}

fn json_lines(log: &[String]) -> Vec<Value> {
    log.iter()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("not JSON: {line}")))
        .collect()
}

fn completed_requests(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| event["fields"]["message"] == "HTTP request completed")
        .map(|event| &event["fields"])
        .collect()
}

#[test]
fn serves_management_endpoints_and_exits_cleanly_on_sigterm() {
    let server = Server::start(&[]);

    let health = server.get("/health");
    assert_eq!(health.status, 200);
    assert_eq!(health.json(), serde_json::json!({"status": "ok"}));
    let ready = server.get("/ready");
    assert_eq!(ready.status, 200);
    assert_eq!(ready.json(), serde_json::json!({"status": "ready"}));
    let version = server.get("/version");
    assert_eq!(version.status, 200);
    assert_eq!(
        version.json(),
        serde_json::json!({"name": "narada", "version": env!("CARGO_PKG_VERSION")})
    );
    let missing = server.get("/absent");
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"]["code"], "not_found");

    let ids: Vec<_> = [&health, &ready, &version, &missing]
        .iter()
        .map(|response| response.request_id().to_owned())
        .collect();
    let address = server.address.to_string();
    let (status, log) = server.stop("TERM");
    assert!(status.success(), "{status}\n{}", log.join("\n"));

    let events = json_lines(&log);
    for event in &events {
        let target = event["target"].as_str().unwrap();
        assert!(
            target == "narada" || target.starts_with("narada::"),
            "dependency event in the log: {event}"
        );
    }
    let messages: Vec<_> = events
        .iter()
        .filter_map(|event| event["fields"]["message"].as_str())
        .collect();
    for expected in [
        "HTTP listener bound",
        "HTTP shutdown initiated",
        "HTTP server drained",
    ] {
        assert!(
            messages.contains(&expected),
            "missing {expected:?}: {messages:?}"
        );
    }
    let bound = events
        .iter()
        .find(|event| event["fields"]["message"] == "HTTP listener bound")
        .unwrap();
    // The default host is the loopback interface.
    assert_eq!(bound["fields"]["address"], address);

    let requests = completed_requests(&events);
    assert_eq!(requests.len(), 4);
    for (fields, (id, (route, status))) in requests.iter().zip(ids.iter().zip([
        ("/health", 200),
        ("/ready", 200),
        ("/version", 200),
        ("", 404),
    ])) {
        assert_eq!(fields["request_id"], id.as_str());
        assert_eq!(fields["method"], "GET");
        assert_eq!(fields["route"], route);
        assert_eq!(fields["status"], status);
        assert!(fields["duration_ms"].as_f64().unwrap() >= 0.0);
    }
}

#[test]
fn sigint_also_shuts_down_gracefully() {
    let server = Server::start(&[]);
    assert_eq!(server.get("/health").status, 200);
    let (status, log) = server.stop("INT");
    assert!(status.success(), "{status}\n{}", log.join("\n"));
    assert!(log.iter().any(|line| line.contains("HTTP server drained")));
}

#[test]
fn sensitive_request_data_stays_out_of_the_log() {
    let server = Server::start(&[]);
    let body = "request-body-sentinel";
    let response = server.send(
        format!(
            "POST /absent/path-sentinel?query-sentinel=1 HTTP/1.1\r\n\
             Host: host-sentinel.test\r\n\
             Authorization: Bearer authorization-sentinel\r\n\
             X-Request-ID: request-id-sentinel\r\n\
             X-Custom: custom-header-sentinel\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
    assert_eq!(response.status, 404);
    assert_ne!(response.request_id(), "request-id-sentinel");

    let response = server
        .send(b"SENTINELMETHOD /health HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n");
    assert_eq!(response.status, 405);

    let (status, log) = server.stop("TERM");
    assert!(status.success());
    let text = log.join("\n");
    assert!(!text.contains("sentinel"), "{text}");
    let events = json_lines(&log);
    let requests = completed_requests(&events);
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["method"], "POST");
    assert_eq!(requests[1]["method"], "OTHER");
}

#[test]
fn configured_body_limit_is_enforced_over_tcp() {
    let server = Server::start(&[("NARADA_SERVER_MAX_REQUEST_BODY_BYTES", "8")]);
    let request = |body: &str| {
        server.send(
            format!(
                "GET /health HTTP/1.1\r\nHost: narada.test\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
    };
    assert_eq!(request("12345678").status, 200);
    let rejected = request("123456789");
    assert_eq!(rejected.status, 413);
    rejected.request_id();
    assert_eq!(rejected.json()["error"]["code"], "request_body_too_large");
}

#[test]
fn text_log_format_writes_human_readable_lines() {
    let server = Server::start(&[("NARADA_LOGGING_FORMAT", "text")]);
    assert_eq!(server.get("/health").status, 200);
    let (status, log) = server.stop("TERM");
    assert!(status.success());
    assert!(!log.is_empty());
    for line in &log {
        assert!(serde_json::from_str::<Value>(line).is_err(), "{line}");
    }
    assert!(
        log.iter()
            .any(|line| line.contains("HTTP request completed") && line.contains("/health"))
    );
}

#[test]
fn a_port_in_use_fails_startup_with_context() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = occupied.local_addr().unwrap().port();
    let mut server = Server::spawn(port, &[]);
    while server.wait_for_line(|_| false).is_some() {}
    let status = server.child.wait().unwrap();
    assert_eq!(status.code(), Some(1));
    let log = server.log.join("\n");
    assert!(
        log.contains(&format!("cannot bind HTTP listener to 127.0.0.1:{port}")),
        "{log}"
    );
}
