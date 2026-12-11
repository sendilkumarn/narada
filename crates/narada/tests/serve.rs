//! End-to-end tests that run the `narada` binary on a loopback port.
//!
//! The tests coordinate through the process's log output and exit status
//! rather than sleeping, and they send real signals, so they are Unix-only.
#![cfg(unix)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(10);
const SETTINGS: &[&str] = &[
    "NARADA_SERVER_HOST",
    "NARADA_TRANSLATION_DEFAULT_MAX_TOKENS",
    "NARADA_ROUTING_MAX_ATTEMPTS",
    "NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD",
    "NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS",
    "NARADA_SERVER_PORT",
    "NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS",
    "NARADA_SERVER_MAX_REQUEST_BODY_BYTES",
    "NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS",
    "NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS",
    "NARADA_SERVER_MAX_CONNECTIONS",
    "NARADA_LOGGING_LEVEL",
    "NARADA_LOGGING_FORMAT",
    "NARADA_GATEWAY_API_KEYS",
    "NARADA_OPENAI_API_KEY",
    "NARADA_OPENAI_BASE_URL",
    "NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS",
    "NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS",
    "NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS",
    "NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST",
    "NARADA_ANTHROPIC_API_KEY",
    "NARADA_ANTHROPIC_BASE_URL",
    "NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS",
    "NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS",
    "NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS",
    "NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST",
    "NARADA_METERING_USAGE_LOG_PATH",
    "NARADA_METERING_USAGE_LOG_MAX_BYTES",
    "NARADA_METERING_USAGE_LOG_MAX_FILES",
    "NARADA_METERING_USAGE_QUEUE_CAPACITY",
    "NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS",
    "NARADA_STORAGE_SQLITE_PATH",
    "NARADA_STORAGE_USAGE_RETENTION_DAYS",
    "NARADA_STORAGE_USAGE_QUEUE_CAPACITY",
    "NARADA_ADMIN_HOST",
    "NARADA_ADMIN_PORT",
    "NARADA_ADMIN_KEYS",
    "NARADA_ADMIN_METRICS_PUBLIC",
    "NARADA_TELEMETRY_OTLP_ENDPOINT",
    "NARADA_TELEMETRY_OTLP_HEADERS",
    "NARADA_TELEMETRY_SERVICE_NAME",
    "NARADA_TELEMETRY_SAMPLE_RATIO",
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
        Self::start_with_config(settings, None)
    }

    fn start_with_config(settings: &[(&str, &str)], config: Option<&Path>) -> Self {
        // Another process can take the probed port before Narada binds it.
        for _ in 0..5 {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let mut server = Self::spawn_with_config(port, settings, config);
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
        Self::spawn_with_config(port, settings, None)
    }

    fn spawn_with_config(port: u16, settings: &[(&str, &str)], config: Option<&Path>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_narada"));
        command.arg("serve");
        if let Some(config) = config {
            command.arg("--config").arg(config);
        }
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

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect_timeout(&self.address, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        stream
    }

    /// Sends a raw HTTP/1.1 request on a new connection and reads the response.
    fn send(&self, request: &[u8]) -> Response {
        let mut stream = self.connect();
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
fn a_client_slow_to_send_headers_is_disconnected() {
    let server = Server::start(&[("NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS", "1")]);
    let mut stream = server.connect();
    let started = Instant::now();
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: narada.test\r\nX-Slow: ")
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(!String::from_utf8_lossy(&raw).contains("HTTP/1.1 200"));
    // The server still serves complete requests and shuts down cleanly.
    assert_eq!(server.get("/health").status, 200);
    let (status, log) = server.stop("TERM");
    assert!(status.success(), "{status}\n{}", log.join("\n"));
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

fn read_head(stream: &mut impl BufRead) -> String {
    let mut head = String::new();
    loop {
        assert_ne!(stream.read_line(&mut head).unwrap(), 0);
        if head.ends_with("\r\n\r\n") {
            return head;
        }
    }
}

fn read_chunk(stream: &mut impl BufRead) -> Vec<u8> {
    let mut length = String::new();
    assert_ne!(stream.read_line(&mut length).unwrap(), 0);
    let mut chunk = vec![0; usize::from_str_radix(length.trim(), 16).unwrap()];
    stream.read_exact(&mut chunk).unwrap();
    let mut crlf = [0; 2];
    stream.read_exact(&mut crlf).unwrap();
    assert_eq!(&crlf, b"\r\n");
    chunk
}

const GATEWAY_KEY: &str = "placeholder-gateway-key-sentinel";
const OPENAI_KEY: &str = "placeholder-openai-key-sentinel";
const ANTHROPIC_KEY: &str = "placeholder-anthropic-key-sentinel";

fn assert_stream(
    server: &Server,
    listener: TcpListener,
    path: &'static str,
    credential_header: &'static str,
    provider_credential: String,
    upstream_id_header: &'static str,
    // The upload the upstream receives, then the two events it sends.
    (upstream_upload, first_event, last_event): (&'static str, &'static str, &'static str),
) -> String {
    const UPLOAD: &str = r#"{"model":"request-body-sentinel","stream":true}"#;

    let gateway_credential = if credential_header == "authorization" {
        format!("Bearer {GATEWAY_KEY}")
    } else {
        GATEWAY_KEY.to_owned()
    };
    let (release, proceed) = mpsc::channel();
    let mock = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        assert!(head.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
        assert!(head.contains(&format!("{credential_header}: {provider_credential}\r\n")));
        assert!(!head.contains(GATEWAY_KEY));
        let mut upload = vec![0; upstream_upload.len()];
        stream.read_exact(&mut upload).unwrap();
        assert_eq!(upload, upstream_upload.as_bytes());
        let stream = stream.get_mut();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\
             {upstream_id_header}: upstream-id-sentinel\r\n\r\n{:x}\r\n{first_event}\r\n",
            first_event.len()
        )
        .unwrap();
        proceed.recv_timeout(TIMEOUT).unwrap();
        write!(
            stream,
            "{:x}\r\n{last_event}\r\n0\r\n\r\n",
            last_event.len()
        )
        .unwrap();
    });

    let mut stream = BufReader::new(server.connect());
    write!(
        stream.get_mut(),
        "POST {path}?query-sentinel=1 HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\
         {credential_header}: {gateway_credential}\r\nContent-Type: application/json\r\n\
         Accept: text/event-stream\r\nContent-Length: {}\r\n\r\n{UPLOAD}",
        UPLOAD.len()
    )
    .unwrap();
    let head = Response::parse(&read_head(&mut stream));
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-type"), Some("text/event-stream"));
    assert_eq!(
        head.header("x-upstream-request-id"),
        Some("upstream-id-sentinel")
    );

    let mut first = Vec::new();
    while first.len() < first_event.len() {
        let chunk = read_chunk(&mut stream);
        assert!(!chunk.is_empty());
        first.extend(chunk);
    }
    assert_eq!(first, first_event.as_bytes());
    release.send(()).unwrap();
    let mut rest = Vec::new();
    loop {
        let chunk = read_chunk(&mut stream);
        if chunk.is_empty() {
            break;
        }
        rest.extend(chunk);
    }
    assert_eq!(rest, last_event.as_bytes());
    mock.join().unwrap();

    head.request_id().to_owned()
}

fn provider_configured(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| event["fields"]["message"] == "Inference provider configured")
        .collect()
}

#[test]
fn streams_chat_completions_and_messages_over_tcp_and_exits_cleanly_on_sigterm() {
    let openai = TcpListener::bind("127.0.0.1:0").unwrap();
    let anthropic = TcpListener::bind("127.0.0.1:0").unwrap();
    let openai_url = format!("http://{}/v1", openai.local_addr().unwrap());
    let anthropic_url = format!("http://{}", anthropic.local_addr().unwrap());
    let server = Server::start(&[
        ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
        ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        ("NARADA_OPENAI_BASE_URL", &openai_url),
        ("NARADA_ANTHROPIC_API_KEY", ANTHROPIC_KEY),
        ("NARADA_ANTHROPIC_BASE_URL", &anthropic_url),
    ]);

    let unauthorized = server.send(
        b"POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    );
    assert_eq!(unauthorized.status, 401);
    assert_eq!(unauthorized.header("www-authenticate"), Some("Bearer"));
    assert_eq!(unauthorized.json()["error"]["code"], "unauthorized");

    let openai_id = assert_stream(
        &server,
        openai,
        "/v1/chat/completions",
        "authorization",
        format!("Bearer {OPENAI_KEY}"),
        "x-request-id",
        (
            // Narada requests stream usage from OpenAI.
            r#"{"model":"request-body-sentinel","stream":true,"stream_options":{"include_usage":true}}"#,
            "data: response-body-sentinel\n\n",
            "data: [DONE]\n\n",
        ),
    );
    let anthropic_id = assert_stream(
        &server,
        anthropic,
        "/v1/messages",
        "x-api-key",
        ANTHROPIC_KEY.to_owned(),
        "request-id",
        (
            r#"{"model":"request-body-sentinel","stream":true}"#,
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"response-body-sentinel\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ),
    );

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0));
    assert!(!log.join("\n").contains("sentinel"));
    let events = json_lines(&log);
    let configured = provider_configured(&events);
    assert_eq!(configured.len(), 2);

    for (provider, id) in [("openai", openai_id), ("anthropic", anthropic_id)] {
        let config: Vec<_> = configured
            .iter()
            .filter(|event| event["fields"]["provider"] == provider)
            .collect();
        assert_eq!(config.len(), 1);
        assert_eq!(config[0]["level"], "INFO");
        assert_eq!(config[0]["fields"]["enabled"], true);
        assert!(config[0]["fields"].get("missing_settings").is_none());

        let exchanges: Vec<_> = events
            .iter()
            .filter(|event| {
                event["fields"]["provider"] == provider
                    && event["fields"]["message"] == "Upstream exchange completed"
            })
            .collect();
        assert_eq!(exchanges.len(), 1);
        assert_eq!(exchanges[0]["fields"]["request_id"], id);
        assert_eq!(exchanges[0]["fields"]["upstream_status"], 200);
    }
}

#[test]
fn missing_credentials_disable_providers_and_name_only_the_missing_settings() {
    const GATEWAY: &str = "NARADA_GATEWAY_API_KEYS";
    const OPENAI: &str = "NARADA_OPENAI_API_KEY";
    const ANTHROPIC: &str = "NARADA_ANTHROPIC_API_KEY";
    for (settings, openai_missing, anthropic_missing) in [
        (&[][..], vec![GATEWAY, OPENAI], vec![GATEWAY, ANTHROPIC]),
        (&[(GATEWAY, GATEWAY_KEY)][..], vec![OPENAI], vec![ANTHROPIC]),
        (
            &[(OPENAI, OPENAI_KEY), (ANTHROPIC, ANTHROPIC_KEY)][..],
            vec![GATEWAY],
            vec![GATEWAY],
        ),
    ] {
        let server = Server::start(settings);
        for path in ["/v1/chat/completions", "/v1/messages"] {
            let response = server.send(
                format!("POST {path} HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").as_bytes(),
            );
            assert_eq!(response.status, 404);
            assert_eq!(response.json()["error"]["code"], "not_found");
        }

        let (status, log) = server.stop("TERM");
        assert_eq!(status.code(), Some(0));
        assert!(!log.join("\n").contains("sentinel"));
        let events = json_lines(&log);
        let configured = provider_configured(&events);
        assert_eq!(configured.len(), 2);
        for (provider, missing) in [("openai", openai_missing), ("anthropic", anthropic_missing)] {
            let config: Vec<_> = configured
                .iter()
                .filter(|event| event["fields"]["provider"] == provider)
                .collect();
            assert_eq!(config.len(), 1);
            assert_eq!(config[0]["level"], "INFO");
            assert_eq!(config[0]["fields"]["enabled"], false);
            assert_eq!(config[0]["fields"]["missing_settings"], missing.join(", "));
        }
    }
}

#[test]
fn translates_a_streamed_tool_call_and_exits_cleanly_on_sigterm() {
    let openai = TcpListener::bind("127.0.0.1:0").unwrap();
    let anthropic = TcpListener::bind("127.0.0.1:0").unwrap();
    let openai_url = format!("http://{}/v1", openai.local_addr().unwrap());
    let anthropic_url = format!("http://{}", anthropic.local_addr().unwrap());
    let server = Server::start(&[
        ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
        ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        ("NARADA_OPENAI_BASE_URL", &openai_url),
        ("NARADA_ANTHROPIC_API_KEY", ANTHROPIC_KEY),
        ("NARADA_ANTHROPIC_BASE_URL", &anthropic_url),
        ("NARADA_TRANSLATION_DEFAULT_MAX_TOKENS", "256"),
    ]);

    let (release, proceed) = mpsc::channel();
    let mock = thread::spawn(move || {
        let (stream, _) = anthropic.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(head.contains(&format!("x-api-key: {ANTHROPIC_KEY}\r\n")));
        assert!(head.contains("anthropic-version: 2023-06-01\r\n"));
        assert!(!head.contains(GATEWAY_KEY));
        let size = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut body = vec![0; size];
        stream.read_exact(&mut body).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "model": "example", "max_tokens": 256, "stream": true,
                "messages": [{"role": "user", "content": [{"type": "text", "text": "Find Utrecht"}]}],
                "tools": [{"name": "lookup", "input_schema": {"type": "object"}}],
            })
        );
        let stream = stream.get_mut();
        let start = concat!(
            "data: ",
            r#"{"type":"message_start","message":{"id":"msg_test","usage":{"input_tokens":2}}}"#,
            "\n\n",
        );
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\
             Request-Id: translated-upstream\r\n\r\n{:x}\r\n{start}\r\n",
            start.len(),
        )
        .unwrap();
        proceed.recv_timeout(TIMEOUT).unwrap();

        let end = concat!(
            "data: ",
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool_1","name":"lookup"}}"#,
            "\n\n",
            "data: ",
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":\"Utrecht\"}"}}"#,
            "\n\n",
            "data: ",
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}"#,
            "\n\n",
            "data: ",
            r#"{"type":"message_stop"}"#,
            "\n\n",
        );
        write!(stream, "{:x}\r\n{end}\r\n0\r\n\r\n", end.len()).unwrap();
    });

    let mut client = BufReader::new(server.connect());
    let body = serde_json::json!({
        "model": "anthropic/example", "stream": true,
        "messages": [{"role": "user", "content": "Find Utrecht"}],
        "tools": [{"type": "function", "function": {"name": "lookup"}}],
    })
    .to_string();
    write!(
        client.get_mut(),
        "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\
         Authorization: Bearer {GATEWAY_KEY}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len(),
    )
    .unwrap();
    let head = Response::parse(&read_head(&mut client));
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-type"), Some("text/event-stream"));
    assert_eq!(head.header("cache-control"), Some("no-cache"));
    assert_eq!(
        head.header("x-upstream-request-id"),
        Some("translated-upstream")
    );
    let first = read_chunk(&mut client);
    let first = std::str::from_utf8(&first).unwrap();
    let chunk =
        |event: &str| serde_json::from_str::<Value>(event.strip_prefix("data: ").unwrap()).unwrap();
    assert_eq!(
        chunk(first.trim_end())["choices"][0]["delta"]["role"],
        "assistant"
    );
    release.send(()).unwrap();
    let mut rest = Vec::new();
    loop {
        let chunk = read_chunk(&mut client);
        if chunk.is_empty() {
            break;
        }
        rest.extend(chunk);
    }
    let rest = std::str::from_utf8(&rest).unwrap();
    let events: Vec<_> = rest
        .strip_suffix("data: [DONE]\n\n")
        .unwrap()
        .trim_end()
        .split("\n\n")
        .map(chunk)
        .collect();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["model"], "anthropic/example");
    assert_eq!(
        events[0]["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
        "lookup"
    );
    assert_eq!(
        events[1]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        r#"{"city":"Utrecht"}"#
    );
    assert_eq!(events[2]["choices"][0]["finish_reason"], "tool_calls");
    mock.join().unwrap();

    openai.set_nonblocking(true).unwrap();
    assert_eq!(
        openai.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    let events = json_lines(&log);
    let fields = events
        .iter()
        .map(|event| &event["fields"])
        .find(|fields| fields["message"] == "Upstream exchange completed")
        .unwrap();
    assert_eq!(fields["provider"], "anthropic");
    assert_eq!(fields["mode"], "translated");
    assert_eq!(fields["request_id"], head.request_id());
}

struct RoutingConfigFile(PathBuf);

impl RoutingConfigFile {
    fn new(contents: &str) -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("routing-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for RoutingConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn routes_a_configured_alias_and_exits_cleanly_on_sigterm() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = RoutingConfigFile::new(&format!(
        r#"
[providers.openai]
base_url = "http://{}/v1"

[routing]
max_attempts = 2

[[models]]
name = "fast"

[[models.deployments]]
provider = "openai"
model = "primary-model"
priority = 0

[[models.deployments]]
provider = "openai"
model = "fallback-model"
priority = 1
"#,
        upstream.local_addr().unwrap(),
    ));
    let server = Server::start_with_config(
        &[
            ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        ],
        Some(&config.0),
    );

    let mock = thread::spawn(move || {
        for expected in ["primary-model", "fallback-model"] {
            let (stream, _) = upstream.accept().unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut stream = BufReader::new(stream);
            let head = read_head(&mut stream);
            assert!(head.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut bytes = vec![0; length];
            stream.read_exact(&mut bytes).unwrap();
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            let (status, body) = match request["model"].as_str() {
                Some("primary-model") => ("503 Service Unavailable", r#"{"error":"unavailable"}"#),
                Some("fallback-model") => ("200 OK", r#"{"model":"fallback-model","served":true}"#),
                model => panic!("unexpected upstream model {model:?}"),
            };
            assert_eq!(request["model"], expected);
            assert_eq!(request["messages"][0]["content"], "hello");
            write!(
                stream.get_mut(),
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len(),
            )
            .unwrap();
        }
    });
    let body = r#"{"model":"fast","messages":[{"role":"user","content":"hello"}]}"#;
    let response = server.send(
        format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {GATEWAY_KEY}\r\n\
             Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .as_bytes(),
    );
    assert_eq!(response.status, 200);
    assert_eq!(
        response.json(),
        serde_json::json!({"model":"fallback-model","served":true})
    );
    mock.join().unwrap();

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log:?}");
}

#[test]
fn an_alias_requiring_a_disabled_provider_fails_startup() {
    let config = RoutingConfigFile::new(
        r#"
[[models]]
name = "fast"

[[models.deployments]]
provider = "anthropic"
model = "private-deployment-sentinel"
"#,
    );
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut server = Server::spawn_with_config(
        occupied.local_addr().unwrap().port(),
        &[("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY)],
        Some(&config.0),
    );
    while server.wait_for_line(|_| false).is_some() {}
    assert_eq!(server.child.wait().unwrap().code(), Some(1));
    let stderr = server.log.join("\n");
    assert!(
        stderr.contains(r#"model alias "fast" requires NARADA_ANTHROPIC_API_KEY"#),
        "{stderr}"
    );
    assert!(!stderr.contains("private-deployment-sentinel"), "{stderr}");
    assert!(!stderr.contains(GATEWAY_KEY), "{stderr}");
    assert!(!stderr.contains("HTTP listener bound"), "{stderr}");
}

const VIRTUAL_KEY: &str = "placeholder-virtual-key-sentinel";

/// The SHA-256 of `key`, as printed by `narada keys hash`.
fn key_hash(key: &str) -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_narada"))
        .args(["keys", "hash"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!("{key}\n").as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let hash = String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned();
    assert_eq!(hash.len(), 64, "{hash}");
    hash
}

fn chat_request(key: &str, model: &str) -> Vec<u8> {
    let body = format!(r#"{{"model":"{model}","messages":[{{"role":"user","content":"hello"}}]}}"#);
    format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {key}\r\n\
         Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )
    .into_bytes()
}

#[test]
fn serves_a_virtual_key_and_denies_other_models_and_keys() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let hash = key_hash(VIRTUAL_KEY);
    let config = RoutingConfigFile::new(&format!(
        r#"
[providers.openai]
base_url = "http://{}/v1"

[[organizations]]
id = "acme"
models = ["allowed-*"]

[[organizations.teams]]
id = "search"
routes = ["chat_completions"]

[[organizations.teams.keys]]
id = "search-prod-2026-12"
sha256 = "{hash}"
expires_at = 2999-01-01T00:00:00Z
"#,
        upstream.local_addr().unwrap(),
    ));
    // No static gateway keys: the virtual key alone enables the provider.
    let server =
        Server::start_with_config(&[("NARADA_OPENAI_API_KEY", OPENAI_KEY)], Some(&config.0));

    let mock = thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        assert!(head.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(head.contains(&format!("authorization: Bearer {OPENAI_KEY}\r\n")));
        assert!(!head.contains(VIRTUAL_KEY));
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).unwrap();
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request["model"], "allowed-model");
        let body = r#"{"served":true}"#;
        write!(
            stream.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
        upstream
    });

    let allowed = server.send(&chat_request(VIRTUAL_KEY, "allowed-model"));
    assert_eq!(allowed.status, 200);
    assert_eq!(allowed.json(), serde_json::json!({"served": true}));
    let upstream = mock.join().unwrap();

    let denied = server.send(&chat_request(VIRTUAL_KEY, "denied-model-sentinel"));
    assert_eq!(denied.status, 403);
    assert_eq!(
        denied.json(),
        serde_json::json!({"error": {
            "code": "permission_denied",
            "message": "API key is not permitted to use this model",
        }})
    );
    let denied_id = denied.request_id().to_owned();

    let unknown = server.send(&chat_request(
        "placeholder-unknown-key-sentinel",
        "allowed-model",
    ));
    assert_eq!(unknown.status, 401);
    assert_eq!(unknown.json()["error"]["code"], "unauthorized");

    // Only the allowed request reached the provider.
    upstream.set_nonblocking(true).unwrap();
    assert_eq!(
        upstream.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log:?}");
    let events = json_lines(&log);
    let configured = provider_configured(&events);
    let openai: Vec<_> = configured
        .iter()
        .filter(|event| event["fields"]["provider"] == "openai")
        .collect();
    assert_eq!(openai.len(), 1);
    assert_eq!(openai[0]["fields"]["enabled"], true);
    let virtual_keys = events
        .iter()
        .find(|event| event["fields"]["message"] == "Virtual keys configured")
        .unwrap();
    assert_eq!(virtual_keys["level"], "INFO");
    assert_eq!(virtual_keys["fields"]["organizations"], 1);
    assert_eq!(virtual_keys["fields"]["teams"], 1);
    assert_eq!(virtual_keys["fields"]["keys"], 1);
    assert_eq!(virtual_keys["fields"]["inactive_keys"], 0);

    let completed = completed_requests(&events);
    assert_eq!(completed.len(), 3, "{log:?}");
    for (fields, status) in completed[..2].iter().zip([200, 403]) {
        assert_eq!(fields["status"], status);
        assert_eq!(fields["key_id"], "search-prod-2026-12");
        assert_eq!(fields["organization"], "acme");
        assert_eq!(fields["team"], "search");
    }
    assert_eq!(completed[2]["status"], 401);
    assert!(completed[2].get("key_id").is_none());
    let denial = events
        .iter()
        .find(|event| event["fields"]["message"] == "Request denied")
        .unwrap();
    assert_eq!(denial["fields"]["request_id"], denied_id);
    assert_eq!(denial["fields"]["reason"], "model");

    let log = log.join("\n");
    for secret in [
        VIRTUAL_KEY,
        hash.as_str(),
        OPENAI_KEY,
        "denied-model-sentinel",
    ] {
        assert!(!log.contains(secret), "{log}");
    }
}

#[test]
fn limits_a_virtual_key_to_one_request_per_minute() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let hash = key_hash(VIRTUAL_KEY);
    let config = RoutingConfigFile::new(&format!(
        r#"
[providers.openai]
base_url = "http://{}/v1"

[[organizations]]
id = "acme"

[[organizations.teams]]
id = "search"

[[organizations.teams.keys]]
id = "search-prod-2026-12"
sha256 = "{hash}"

[organizations.teams.keys.limits]
requests_per_minute = 1
"#,
        upstream.local_addr().unwrap(),
    ));
    let server =
        Server::start_with_config(&[("NARADA_OPENAI_API_KEY", OPENAI_KEY)], Some(&config.0));

    let mock = thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).unwrap();
        let body = r#"{"served":true}"#;
        write!(
            stream.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
        upstream
    });

    let first = server.send(&chat_request(VIRTUAL_KEY, "gpt-test"));
    assert_eq!(first.status, 200);
    assert_eq!(first.json(), serde_json::json!({"served": true}));
    let upstream = mock.join().unwrap();

    let second = server.send(&chat_request(VIRTUAL_KEY, "gpt-test"));
    assert_eq!(second.status, 429);
    assert_eq!(
        second.json(),
        serde_json::json!({"error": {
            "code": "rate_limited",
            "message": "Rate limit exceeded",
        }})
    );
    let retry_after: u64 = second.header("retry-after").unwrap().parse().unwrap();
    assert!((1..=60).contains(&retry_after), "{retry_after}");
    let limited_id = second.request_id().to_owned();

    // The rejected request never reached the provider.
    upstream.set_nonblocking(true).unwrap();
    assert_eq!(
        upstream.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log:?}");
    let events = json_lines(&log);
    let configured = events
        .iter()
        .find(|event| event["fields"]["message"] == "Limits configured")
        .unwrap();
    assert_eq!(configured["level"], "INFO");
    assert_eq!(configured["fields"]["levels"], 1);
    let limited = events
        .iter()
        .find(|event| event["fields"]["message"] == "Request limited")
        .unwrap();
    assert_eq!(limited["level"], "INFO");
    assert_eq!(
        limited["fields"],
        serde_json::json!({
            "message": "Request limited",
            "request_id": limited_id,
            "key_id": "search-prod-2026-12",
            "level": "key",
            "limit": "rate_limited",
        })
    );
    let completed = completed_requests(&events);
    assert_eq!(completed.len(), 2, "{log:?}");
    assert_eq!(completed[0]["status"], 200);
    assert_eq!(completed[1]["status"], 429);

    let log = log.join("\n");
    for secret in [VIRTUAL_KEY, hash.as_str(), OPENAI_KEY, "hello"] {
        assert!(!log.contains(secret), "{log}");
    }
}

#[test]
fn writes_a_priced_usage_line_and_flushes_it_on_sigterm() {
    use std::os::unix::fs::PermissionsExt;

    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let directory = TempDirectory::new("usage");
    let usage_path = directory.0.join("usage.jsonl");
    let config = RoutingConfigFile::new(&format!(
        r#"
[providers.openai]
base_url = "http://{}/v1"

[[pricing]]
provider = "openai"
model = "gpt-test*"
effective_from = 2020-01-01T00:00:00Z
input_per_million = "1.25"
output_per_million = "10"
cache_read_per_million = "0.125"
"#,
        upstream.local_addr().unwrap(),
    ));
    let server = Server::start_with_config(
        &[
            ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
            ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
            (
                "NARADA_METERING_USAGE_LOG_PATH",
                usage_path.to_str().unwrap(),
            ),
        ],
        Some(&config.0),
    );
    assert_eq!(
        std::fs::metadata(&usage_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let mock = thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).unwrap();
        let body = concat!(
            r#"{"id":"chatcmpl-test","object":"chat.completion","model":"gpt-test-2026","#,
            r#""choices":[{"index":0,"message":{"role":"assistant","content":"completion-sentinel"},"finish_reason":"stop"}],"#,
            r#""usage":{"prompt_tokens":1000,"completion_tokens":200,"total_tokens":1200,"#,
            r#""prompt_tokens_details":{"cached_tokens":400}}}"#,
        );
        write!(
            stream.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
    });
    let body = r#"{"model":"client-model-sentinel","messages":[{"role":"user","content":"prompt-sentinel"}]}"#;
    let response = server.send(
        format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {GATEWAY_KEY}\r\n\
             Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .as_bytes(),
    );
    assert_eq!(response.status, 200);
    let request_id = response.request_id().to_owned();
    mock.join().unwrap();

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log:?}");
    let log_text = log.join("\n");
    assert!(!log_text.contains("sentinel"), "{log_text}");
    let events = json_lines(&log);
    assert!(
        events
            .iter()
            .any(|event| event["fields"]["message"] == "Usage file drained"),
        "{log_text}"
    );
    let recorded: Vec<_> = events
        .iter()
        .filter(|event| event["fields"]["message"] == "Usage recorded")
        .collect();
    assert_eq!(recorded.len(), 1, "{log_text}");

    let usage = std::fs::read_to_string(&usage_path).unwrap();
    assert!(!usage.contains("sentinel"), "{usage}");
    let lines: Vec<_> = usage.lines().collect();
    assert_eq!(lines.len(), 1, "{usage}");
    let mut event: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(event["request_id"], request_id);
    assert_eq!(event["attempt_id"], recorded[0]["fields"]["attempt_id"]);
    let fields = event.as_object_mut().unwrap();
    for name in ["timestamp", "request_id", "attempt_id"] {
        assert!(fields.remove(name).unwrap().is_string());
    }
    assert_eq!(
        event,
        serde_json::json!({
            "type": "usage", "version": 1, "attempt": 1,
            "key_id": "static", "organization": null, "team": null,
            "route": "chat_completions", "provider": "openai", "mode": "native",
            "model": "gpt-test-2026", "status": 200, "stream": false, "outcome": "completed",
            "usage": {"input_tokens": 600, "output_tokens": 200,
                "cache_read_tokens": 400, "cache_write_tokens": 0},
            // 600 × 1.25 + 200 × 10 + 400 × 0.125 microdollars
            "cost_usd": "0.0028",
            "pricing_version": "2020-01-01T00:00:00Z",
        })
    );
}

/// A unique directory under Cargo's integration test directory, removed on drop.
struct TempDirectory(PathBuf);

impl TempDirectory {
    fn new(prefix: &str) -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn an_unopenable_usage_file_fails_startup_without_its_path() {
    let directory = TempDirectory::new("usage");
    let usage_path = directory.0.join("missing-sentinel").join("usage.jsonl");
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut server = Server::spawn(
        occupied.local_addr().unwrap().port(),
        &[(
            "NARADA_METERING_USAGE_LOG_PATH",
            usage_path.to_str().unwrap(),
        )],
    );
    while server.wait_for_line(|_| false).is_some() {}
    assert_eq!(server.child.wait().unwrap().code(), Some(1));
    let stderr = server.log.join("\n");
    assert!(
        stderr.contains("cannot open the usage file at metering.usage_log_path"),
        "{stderr}"
    );
    assert!(!stderr.contains("sentinel"), "{stderr}");
    assert!(!stderr.contains("HTTP listener bound"), "{stderr}");
}

#[test]
fn a_plugin_with_imports_fails_startup_naming_the_plugin() {
    let directory = TempDirectory::new("plugin");
    let module = directory.0.join("sentinel.wasm");
    let wasm = wat::parse_str(
        r#"(module (import "wasi_snapshot_preview1" "fd_write" (func)) (memory (export "memory") 1))"#,
    )
    .unwrap();
    std::fs::write(&module, wasm).unwrap();
    let config = RoutingConfigFile::new(&format!(
        "[[plugins]]\nname = \"guard\"\npath = {:?}\nhooks = [\"request\"]\n",
        module.to_str().unwrap()
    ));
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut server =
        Server::spawn_with_config(occupied.local_addr().unwrap().port(), &[], Some(&config.0));
    while server.wait_for_line(|_| false).is_some() {}
    assert_eq!(server.child.wait().unwrap().code(), Some(1));
    let stderr = server.log.join("\n");
    let expected = if cfg!(feature = "wasm") {
        "plugin guard must not import anything"
    } else {
        "plugins require the wasm feature"
    };
    assert!(stderr.contains(expected), "{stderr}");
    assert!(!stderr.contains("sentinel"), "{stderr}");
    assert!(!stderr.contains("HTTP listener bound"), "{stderr}");
}

const ADMIN_KEY: &str = "placeholder-admin-key-sentinel";

/// Sends an admin request with `ADMIN_KEY` to `address`.
fn admin_request(address: SocketAddr, method: &str, path: &str, body: Option<&str>) -> Response {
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
    let mut stream = TcpStream::connect_timeout(&address, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    Response::parse(&raw)
}

#[test]
fn manages_a_key_through_the_admin_listener_and_stores_its_usage() {
    use std::os::unix::fs::PermissionsExt;

    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let directory = TempDirectory::new("control");
    let database = directory.0.join("narada.db");
    let admin_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let admin = SocketAddr::from(([127, 0, 0, 1], admin_port));
    let mut server = Server::start(&[
        ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        (
            "NARADA_OPENAI_BASE_URL",
            &format!("http://{}/v1", upstream.local_addr().unwrap()),
        ),
        ("NARADA_STORAGE_SQLITE_PATH", database.to_str().unwrap()),
        ("NARADA_ADMIN_KEYS", &format!("ops:{}", key_hash(ADMIN_KEY))),
        ("NARADA_ADMIN_PORT", &admin_port.to_string()),
    ]);
    server
        .wait_for_line(|line| line.contains("Admin listener bound"))
        .expect("admin listener bound");
    assert_eq!(
        std::fs::metadata(&database).unwrap().permissions().mode() & 0o777,
        0o600
    );

    // Create a tenant and a key through the API.
    let created = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations",
        Some(r#"{"id":"acme"}"#),
    );
    assert_eq!(created.status, 201, "{}", created.body);
    let created = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams",
        Some(r#"{"id":"search"}"#),
    );
    assert_eq!(created.status, 201, "{}", created.body);
    let created = admin_request(
        admin,
        "POST",
        "/admin/v1/organizations/acme/teams/search/keys",
        Some(r#"{"id":"search-prod"}"#),
    );
    assert_eq!(created.status, 201, "{}", created.body);
    assert_eq!(created.header("cache-control"), Some("no-store"));
    let key = created.json()["key"].as_str().unwrap().to_owned();
    // The admin key never authenticates inference.
    assert_eq!(
        server.send(&chat_request(ADMIN_KEY, "gpt-test")).status,
        401
    );

    let mock = thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).unwrap();
        let body = concat!(
            r#"{"id":"chatcmpl-test","object":"chat.completion","model":"gpt-test","#,
            r#""choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}}"#,
        );
        write!(
            stream.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
    });
    let response = server.send(&chat_request(&key, "gpt-test"));
    assert_eq!(response.status, 200, "{}", response.body);
    mock.join().unwrap();

    // Usage reaches the database shortly after the response.
    let deadline = Instant::now() + TIMEOUT;
    let usage = loop {
        let usage = admin_request(admin, "GET", "/admin/v1/usage?group_by=key", None);
        assert_eq!(usage.status, 200, "{}", usage.body);
        let usage = usage.json();
        if !usage["rows"].as_array().unwrap().is_empty() {
            break usage;
        }
        assert!(Instant::now() < deadline, "usage was not stored");
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        usage["rows"],
        serde_json::json!([{
            "key_id": "search-prod", "requests": 1, "attempts": 1,
            "input_tokens": 12, "output_tokens": 3, "cache_read_tokens": 0,
            "cache_write_tokens": 0, "cost_usd": "0.0", "unpriced_attempts": 1,
        }])
    );

    let audit = admin_request(admin, "GET", "/admin/v1/audit", None).json();
    let actions: Vec<_> = audit["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| {
            assert_eq!(event["actor"], "ops");
            event["action"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        actions,
        ["key.create", "team.create", "organization.create"]
    );

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    let log_text = log.join("\n");
    for secret in [
        key.as_str(),
        &key_hash(&key),
        ADMIN_KEY,
        &key_hash(ADMIN_KEY),
    ] {
        assert!(!log_text.contains(secret), "{log_text}");
    }
    let events = json_lines(&log);
    let messages: Vec<_> = events
        .iter()
        .map(|event| event["fields"]["message"].as_str().unwrap_or_default())
        .collect();
    for expected in [
        "Storage opened",
        "Catalog loaded",
        "Admin listener bound",
        "Admin change",
        "Usage database drained",
    ] {
        assert!(messages.contains(&expected), "{expected}: {log_text}");
    }
    let admin_requests: Vec<_> = completed_requests(&events)
        .into_iter()
        .filter(|fields| fields["listener"] == "admin")
        .collect();
    assert!(admin_requests.len() >= 5, "{log_text}");
    assert!(
        admin_requests
            .iter()
            .any(|fields| fields["route"] == "/admin/v1/organizations/{organization}/teams"),
        "{log_text}"
    );
}

/// The value of the sample `series` (name and labels) in an exposition.
fn sample(text: &str, series: &str) -> Option<String> {
    text.lines().find_map(|line| {
        line.strip_prefix(series)
            .and_then(|rest| rest.strip_prefix(' '))
            .map(str::to_owned)
    })
}

#[test]
fn scrapes_metrics_without_storage_after_an_inference_request() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let admin_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let admin = SocketAddr::from(([127, 0, 0, 1], admin_port));
    let mut server = Server::start(&[
        ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
        ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        (
            "NARADA_OPENAI_BASE_URL",
            &format!("http://{}/v1", upstream.local_addr().unwrap()),
        ),
        ("NARADA_ADMIN_KEYS", &format!("ops:{}", key_hash(ADMIN_KEY))),
        ("NARADA_ADMIN_PORT", &admin_port.to_string()),
    ]);
    server
        .wait_for_line(|line| line.contains("Admin listener bound"))
        .expect("admin listener bound");

    let mock = answer_chat_once(upstream);
    let response = server.send(&chat_request(GATEWAY_KEY, "client-model-sentinel"));
    assert_eq!(response.status, 200, "{}", response.body);
    mock.join().unwrap();
    assert_eq!(
        server
            .send(&chat_request("wrong-key-sentinel-0000", "m"))
            .status,
        401
    );

    let metrics = admin_request(admin, "GET", "/metrics", None);
    assert_eq!(metrics.status, 200, "{}", metrics.body);
    assert_eq!(
        metrics.header("content-type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let text = &metrics.body;
    for (series, expected) in [
        (
            r#"narada_http_requests_total{listener="inference",route="/v1/chat/completions",method="POST",status_class="2xx"}"#,
            "1",
        ),
        (
            r#"narada_http_requests_total{listener="inference",route="/v1/chat/completions",method="POST",status_class="4xx"}"#,
            "1",
        ),
        (
            r#"narada_upstream_attempts_total{provider="openai",mode="native",result="2xx"}"#,
            "1",
        ),
        (
            r#"narada_tokens_total{provider="openai",kind="input"}"#,
            "12",
        ),
        (
            r#"narada_tokens_total{provider="openai",kind="output"}"#,
            "3",
        ),
        (r#"narada_auth_failures_total{listener="inference"}"#, "1"),
        (
            r#"narada_http_requests_in_flight{listener="inference"}"#,
            "0",
        ),
        ("narada_catalog_swaps_total", "0"),
    ] {
        assert_eq!(
            sample(text, series).as_deref(),
            Some(expected),
            "{series}\n{text}"
        );
    }
    assert!(!text.contains("sentinel"), "{text}");
    assert!(!text.contains("gpt-test"), "{text}");

    // Without a key, and without storage for the management API.
    let mut stream = TcpStream::connect_timeout(&admin, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert_eq!(Response::parse(&raw).status, 401);
    let disabled = admin_request(admin, "GET", "/admin/v1/organizations", None);
    assert_eq!(disabled.status, 409);
    assert_eq!(disabled.json()["error"]["code"], "storage_disabled");
    let status = admin_request(admin, "GET", "/admin/v1/status", None).json();
    assert_eq!(status["storage"], false);
    assert_eq!(status["providers"], serde_json::json!(["openai"]));
    assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    let log_text = log.join("\n");
    assert!(!log_text.contains("narada.request"), "{log_text}");
}

/// Answers one OpenAI chat request from `upstream` with fixed usage.
fn answer_chat_once(upstream: TcpListener) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).unwrap();
        let body = concat!(
            r#"{"id":"chatcmpl-test","object":"chat.completion","model":"gpt-test","#,
            r#""choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}}"#,
        );
        write!(
            stream.get_mut(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
        head
    })
}

#[test]
fn exports_request_spans_over_otlp_and_flushes_them_on_sigterm() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/traces", collector.local_addr().unwrap());
    let server = Server::start(&[
        ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
        ("NARADA_OPENAI_API_KEY", OPENAI_KEY),
        (
            "NARADA_OPENAI_BASE_URL",
            &format!("http://{}/v1", upstream.local_addr().unwrap()),
        ),
        ("NARADA_TELEMETRY_OTLP_ENDPOINT", &endpoint),
        (
            "NARADA_TELEMETRY_OTLP_HEADERS",
            "x-collector-token=collector-header-sentinel",
        ),
        ("NARADA_TELEMETRY_SERVICE_NAME", "narada-e2e"),
    ]);
    let collected = thread::spawn(move || {
        let (stream, _) = collector.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream);
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        stream.read_exact(&mut body).unwrap();
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        (head, body)
    });
    let mock = answer_chat_once(upstream);
    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let body = r#"{"model":"gpt-test","messages":[{"role":"user","content":"prompt-sentinel"}]}"#;
    let response = server.send(
        format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {GATEWAY_KEY}\r\n\
             traceparent: {traceparent}\r\nConnection: close\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len(),
        )
        .as_bytes(),
    );
    assert_eq!(response.status, 200, "{}", response.body);
    let upstream_head = mock.join().unwrap();
    assert!(!upstream_head.contains("traceparent"), "{upstream_head}");

    // The batch is exported within the shutdown grace period.
    let (status, log) = server.stop("TERM");
    let log_text = log.join("\n");
    assert_eq!(status.code(), Some(0), "{log_text}");
    let (head, body) = collected.join().unwrap();
    assert!(head.starts_with("POST /v1/traces HTTP/1.1\r\n"), "{head}");
    assert!(
        head.contains("x-collector-token: collector-header-sentinel\r\n"),
        "{head}"
    );
    let body = String::from_utf8_lossy(&body);
    for expected in ["narada.request", "narada.upstream_attempt", "narada-e2e"] {
        assert!(body.contains(expected), "{expected}");
    }
    assert!(!body.contains("sentinel"));
    // Trace context arrives in binary form, so its id is not text here.
    let messages: Vec<_> = json_lines(&log)
        .into_iter()
        .filter_map(|event| event["fields"]["message"].as_str().map(str::to_owned))
        .collect();
    assert!(
        messages
            .iter()
            .any(|message| message == "Trace export configured"),
        "{log_text}"
    );
    assert!(
        messages.iter().any(|message| message == "Traces flushed"),
        "{log_text}"
    );
    assert!(
        !log_text.contains("collector-header-sentinel"),
        "{log_text}"
    );
    assert!(!log_text.contains(&endpoint), "{log_text}");
}

#[test]
fn routes_an_alias_to_a_custom_provider_and_lists_it_in_status() {
    const CUSTOM_KEY: &str = "placeholder-custom-key-sentinel";
    const HEADER_VALUE: &str = "static-header-sentinel";
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let admin_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let admin = SocketAddr::from(([127, 0, 0, 1], admin_port));
    let config = RoutingConfigFile::new(&format!(
        r#"
[providers.custom.groq]
dialect = "openai"
base_url = "http://{}/v1"
auth = "x-api-key"
headers = {{ "x-team" = "{HEADER_VALUE}" }}

[providers.custom.relay]
dialect = "anthropic"
base_url = "https://relay.test"
auth = "bearer"

[[models]]
name = "fast"

[[models.deployments]]
provider = "groq"
model = "compatible-model"

[[pricing]]
provider = "groq"
model = "*"
effective_from = "2026-01-01T00:00:00Z"
input_per_million = "1"
output_per_million = "2"
"#,
        upstream.local_addr().unwrap(),
    ));
    let mut server = Server::start_with_config(
        &[
            ("NARADA_GATEWAY_API_KEYS", GATEWAY_KEY),
            ("NARADA_PROVIDER_GROQ_API_KEY", CUSTOM_KEY),
            ("NARADA_ADMIN_KEYS", &format!("ops:{}", key_hash(ADMIN_KEY))),
            ("NARADA_ADMIN_PORT", &admin_port.to_string()),
        ],
        Some(&config.0),
    );
    server
        .wait_for_line(|line| line.contains("Admin listener bound"))
        .expect("admin listener bound");

    let mock = answer_chat_once(upstream);
    let response = server.send(&chat_request(GATEWAY_KEY, "fast"));
    assert_eq!(response.status, 200, "{}", response.body);
    let head = mock.join().unwrap();
    assert!(
        head.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"),
        "{head}"
    );
    assert!(
        head.contains(&format!("x-api-key: {CUSTOM_KEY}\r\n")),
        "{head}"
    );
    assert!(
        head.contains(&format!("x-team: {HEADER_VALUE}\r\n")),
        "{head}"
    );
    assert!(!head.contains("authorization"), "{head}");

    let status = admin_request(admin, "GET", "/admin/v1/status", None).json();
    assert_eq!(status["providers"], serde_json::json!(["groq"]));
    assert_eq!(
        status["custom_providers"],
        serde_json::json!([
            {"name": "groq", "dialect": "openai", "enabled": true},
            {"name": "relay", "dialect": "anthropic", "enabled": false},
        ])
    );
    let metrics = admin_request(admin, "GET", "/metrics", None).body;
    assert_eq!(
        sample(
            &metrics,
            r#"narada_upstream_attempts_total{provider="groq",mode="native",result="2xx"}"#
        )
        .as_deref(),
        Some("1"),
        "{metrics}"
    );
    assert_eq!(
        sample(&metrics, r#"narada_cost_usd_total{provider="groq"}"#).as_deref(),
        Some("0.000018"),
        "{metrics}"
    );

    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{}", log.join("\n"));
    let events = json_lines(&log);
    let configured: Vec<_> = provider_configured(&events)
        .iter()
        .map(|event| {
            let fields = &event["fields"];
            (
                fields["provider"].clone(),
                fields["dialect"].clone(),
                fields["enabled"].clone(),
            )
        })
        .filter(|(_, dialect, _)| !dialect.is_null())
        .collect();
    assert_eq!(
        configured,
        [
            ("groq".into(), "openai".into(), true.into()),
            ("relay".into(), "anthropic".into(), false.into()),
        ]
    );
    let log_text = log.join("\n");
    assert!(log_text.contains(r#""provider":"groq""#), "{log_text}");
    for secret in [CUSTOM_KEY, HEADER_VALUE, "relay.test"] {
        assert!(!log_text.contains(secret), "{secret} in {log_text}");
    }
}
