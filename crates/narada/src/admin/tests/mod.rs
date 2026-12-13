//! Management API tests against in-process routers and a temporary SQLite
//! file or, when `NARADA_TEST_POSTGRES_URL` is set, a PostgreSQL schema,
//! with a mock upstream that closes every connection.

mod api;
mod dashboard;
mod live;
mod observability;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};
use tower::ServiceExt;

use super::{Admin, router};
use crate::{
    access::keys::{digest, to_hex},
    auth::GatewayKeys,
    config::{AdminRole, ProviderEnablement},
    control::{
        AdminKeys, Control,
        rows::{self, Stored},
        snapshot::{Live, Snapshot, seed},
    },
    metering::sink::UsageSink,
    observability::metrics::Metrics,
    providers::{
        Adapter, anthropic::Anthropic, capabilities::Provider, openai::OpenAi, registry::Registry,
    },
    routes::{self, Inference, InferenceSettings, Readiness},
    routing::breaker::BreakerSettings,
    storage::{
        Settings, Storage,
        testing::{TempDir, TestDatabase},
        usage::DatabaseWriter,
    },
    transport::{Transport, TransportSettings},
};

const DEADLINE: Duration = Duration::from_secs(5);
const ADMIN_ID: &str = "ops";
const ADMIN_KEY: &str = "placeholder-admin-key-sentinel";
const READ_ONLY_ID: &str = "viewer";
const READ_ONLY_KEY: &str = "placeholder-readonly-key-sentinel";
const GATEWAY_KEY: &str = "placeholder-gateway-key-sentinel";
const PROVIDER_KEY: &str = "placeholder-provider-key-sentinel";

fn sha256(token: &str) -> String {
    to_hex(&digest(token.as_bytes()))
}

/// A mock provider for both OpenAI and Anthropic paths. It reports each
/// requested model, answers `503` for models starting with `down-` and
/// `200` otherwise with usage of 10 input and 5 output tokens, and closes
/// every connection.
struct Upstream {
    address: SocketAddr,
    models: mpsc::Receiver<String>,
    task: JoinHandle<()>,
}

impl Upstream {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, models) = mpsc::channel(64);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let sender = sender.clone();
                tokio::spawn(async move {
                    let mut stream = BufReader::new(stream);
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        if stream.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).await.unwrap();
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    let model = request["model"].as_str().unwrap_or_default().to_owned();
                    sender.try_send(model.clone()).unwrap();
                    let (status, body) = if model.starts_with("down-") {
                        ("503 Service Unavailable", json!({"error": "unavailable"}))
                    } else {
                        (
                            "200 OK",
                            json!({
                                "id": "mock", "object": "chat.completion", "model": model,
                                "choices": [], "type": "message", "role": "assistant",
                                "content": [],
                                "usage": {
                                    "prompt_tokens": 10, "completion_tokens": 5,
                                    "input_tokens": 10, "output_tokens": 5,
                                },
                            }),
                        )
                    };
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                         Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    stream
                        .get_mut()
                        .write_all(response.as_bytes())
                        .await
                        .unwrap();
                    stream.get_mut().shutdown().await.ok();
                });
            }
        });
        Self {
            address,
            models,
            task,
        }
    }

    /// The models requested since the last call.
    fn seen(&mut self) -> Vec<String> {
        let mut seen = Vec::new();
        while let Ok(model) = self.models.try_recv() {
            seen.push(model);
        }
        seen
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The admin and inference routers of one database, as the server wires
/// them, with both providers served by `upstream`.
struct Harness {
    database: TestDatabase,
    storage: Storage,
    control: Arc<Control>,
    admin: Router,
    gateway: Router,
    metrics: Arc<Metrics>,
    writer: Option<DatabaseWriter>,
    upstream: Upstream,
}

fn breaker() -> BreakerSettings {
    BreakerSettings {
        failure_threshold: 1,
        cooldown: Duration::from_secs(600),
    }
}

impl Harness {
    async fn new() -> Self {
        Self::sqlite(true).await
    }

    async fn sqlite(anthropic: bool) -> Self {
        Self::open(
            TestDatabase::Sqlite(TempDir::new()),
            Upstream::start().await,
            anthropic,
        )
        .await
    }

    /// A harness on each test database (SQLite, and PostgreSQL when set).
    async fn all(anthropic: bool) -> Vec<Self> {
        let mut harnesses = Vec::new();
        for database in TestDatabase::all().await {
            harnesses.push(Self::open(database, Upstream::start().await, anthropic).await);
        }
        harnesses
    }

    /// Opens `database` as a restarting server does: loads the catalog,
    /// seeds spend from stored usage, and attaches the usage writer.
    async fn open(database: TestDatabase, upstream: Upstream, anthropic: bool) -> Self {
        let storage: Storage = database.open(Settings::default()).await;
        let loaded = storage.load_catalog().await.unwrap();
        let mut stored: Stored = rows::load(loaded.rows, &Registry::default()).unwrap();
        stored.version = loaded.version;
        let snapshot = Snapshot::build(stored.catalog.clone(), breaker()).unwrap();
        seed(
            &storage,
            snapshot.limiter(),
            None,
            std::time::SystemTime::now(),
        )
        .await
        .unwrap();
        let live = Live::swappable(snapshot);
        let enablement = move |provider| match provider {
            Provider::Anthropic if !anthropic => ProviderEnablement::Disabled {
                missing_settings: "NARADA_ANTHROPIC_API_KEY",
            },
            _ => ProviderEnablement::Enabled,
        };
        let metrics = Arc::new(Metrics::default());
        let control = Arc::new(Control::new(
            storage.clone(),
            live.clone(),
            stored,
            AdminKeys::from_tokens_with_roles(&[
                (ADMIN_ID, ADMIN_KEY, AdminRole::Admin),
                (READ_ONLY_ID, READ_ONLY_KEY, AdminRole::ReadOnly),
            ]),
            Registry::default(),
            enablement,
            Arc::clone(&metrics),
        ));
        let (recorder, writer) = storage.spawn_usage_writer().unwrap();
        let sink = UsageSink::log_only().with_recorder(Arc::new(recorder));
        let transport = || {
            Transport::new(&TransportSettings {
                connect_timeout: DEADLINE,
                response_header_timeout: DEADLINE,
                pool_idle_timeout: DEADLINE,
                pool_max_idle_per_host: 0,
            })
            .unwrap()
        };
        let mut providers = vec![(
            Adapter::OpenAi(
                OpenAi::new(&format!("http://{}/v1", upstream.address), PROVIDER_KEY).unwrap(),
            ),
            transport(),
        )];
        if anthropic {
            providers.push((
                Adapter::Anthropic(
                    Anthropic::new(&format!("http://{}", upstream.address), PROVIDER_KEY).unwrap(),
                ),
                transport(),
            ));
        }
        let admin = router(Admin {
            keys: AdminKeys::from_tokens_with_roles(&[
                (ADMIN_ID, ADMIN_KEY, AdminRole::Admin),
                (READ_ONLY_ID, READ_ONLY_KEY, AdminRole::ReadOnly),
            ]),
            control: Some(Arc::clone(&control)),
            cluster: None,
            live: live.clone(),
            metrics: Arc::clone(&metrics),
            metrics_public: false,
            providers: if anthropic {
                vec![Provider::OpenAi, Provider::Anthropic]
            } else {
                vec![Provider::OpenAi]
            },
            custom_providers: Vec::new(),
        });
        let inference = Inference::from_live(
            GatewayKeys::new([GATEWAY_KEY]),
            providers,
            live,
            sink,
            InferenceSettings {
                default_max_tokens: 64,
                max_attempts: 2,
                default_output_tokens: 1,
            },
            Arc::clone(&metrics),
        );
        Self {
            database,
            storage,
            admin,
            control,
            gateway: routes::router(Readiness::default(), 1 << 16, Some(inference), &metrics),
            metrics,
            writer: Some(writer),
            upstream,
        }
    }

    /// Drains usage into the database and reopens it, as a restart does.
    async fn restart(mut self) -> Self {
        self.flush().await;
        let Self {
            database, upstream, ..
        } = self;
        Self::open(database, upstream, true).await
    }

    /// Waits until every queued usage event is stored.
    async fn flush(&mut self) {
        if let Some(writer) = self.writer.take() {
            writer
                .shutdown(tokio::time::Instant::now() + DEADLINE)
                .await;
        }
    }

    /// Sends an admin request with the admin key.
    async fn admin(&self, method: Method, path: &str, body: Option<Value>) -> Reply {
        send(&self.admin, method, path, Some(ADMIN_KEY), body).await
    }

    async fn get(&self, path: &str) -> Reply {
        self.admin(Method::GET, path, None).await
    }

    async fn post(&self, path: &str, body: Value) -> Reply {
        self.admin(Method::POST, path, Some(body)).await
    }

    async fn patch(&self, path: &str, body: Value) -> Reply {
        self.admin(Method::PATCH, path, Some(body)).await
    }

    async fn put(&self, path: &str, body: Value) -> Reply {
        self.admin(Method::PUT, path, Some(body)).await
    }

    async fn delete(&self, path: &str) -> Reply {
        self.admin(Method::DELETE, path, None).await
    }

    /// Creates `acme/search` and returns a generated key for it.
    async fn tenant(&self, key_body: Value) -> String {
        assert_eq!(
            self.post("/admin/v1/organizations", json!({"id": "acme"}))
                .await
                .status,
            StatusCode::CREATED
        );
        assert_eq!(
            self.post(
                "/admin/v1/organizations/acme/teams",
                json!({"id": "search"})
            )
            .await
            .status,
            StatusCode::CREATED
        );
        let created = self
            .post("/admin/v1/organizations/acme/teams/search/keys", key_body)
            .await;
        assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
        created.body["key"].as_str().unwrap().to_owned()
    }

    /// Sends a chat completion with `key` for `model`.
    async fn chat(&self, key: &str, model: &str) -> Reply {
        let body = json!({
            "model": model,
            "max_tokens": 1,
            "messages": [{"role": "user", "content": "prompt-sentinel"}],
        });
        send(
            &self.gateway,
            Method::POST,
            "/v1/chat/completions",
            Some(key),
            Some(body),
        )
        .await
    }
}

/// A response with its JSON body (`null` when empty).
#[derive(Debug)]
struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
    text: String,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["error"]["code"].as_str().unwrap_or_default()
    }
}

async fn send(
    router: &Router,
    method: Method,
    path: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(body) => request
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    send_request(router, request).await
}

async fn send_request(router: &Router, request: Request<Body>) -> Reply {
    timeout(DEADLINE, async {
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).unwrap_or(Value::Null)
        };
        Reply {
            status,
            headers,
            body,
            text,
        }
    })
    .await
    .unwrap()
}
