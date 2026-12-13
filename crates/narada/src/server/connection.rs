//! The HTTP/1 connection loop shared by both listeners: a header read
//! timeout, a request body timeout, a connection limit, and graceful
//! shutdown.

use std::{
    error::Error as StdError,
    fmt,
    future::Future,
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::ConnectInfo,
    http::Request,
    serve::Listener,
};
use hyper::{
    body::{Body as HttpBody, Frame, Incoming, SizeHint},
    server::conn::http1,
    service::{Service, service_fn},
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, Sleep, sleep, sleep_until, timeout},
};
use tokio_rustls::TlsAcceptor;

use crate::config::ServerConfig;

/// How long the accept loop waits after an accept error that is not about
/// one connection, such as running out of file descriptors.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

/// The connection layer's limits, the same for both listeners.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ConnectionSettings {
    /// The time a client has to send a request's headers. It also closes a
    /// keep-alive connection that stays idle for as long.
    pub(crate) header_read_timeout: Duration,
    /// The time a client has to send a request's body, from the end of its
    /// headers.
    pub(crate) request_body_timeout: Duration,
    /// The connections served at once; more wait in the listen backlog.
    pub(crate) max_connections: usize,
}

impl ConnectionSettings {
    pub(crate) fn new(server: &ServerConfig) -> Self {
        Self {
            header_read_timeout: server.header_read_timeout(),
            request_body_timeout: server.request_body_timeout(),
            max_connections: server.max_connections(),
        }
    }
}

/// A TCP listener that backs off after accept errors instead of spinning and
/// disables Nagle's algorithm on accepted connections, so streamed events
/// are not held back waiting for the client's delayed acknowledgement.
pub(crate) struct TcpAcceptor(TcpListener);

impl TcpAcceptor {
    pub(crate) fn new(listener: TcpListener) -> Self {
        Self(listener)
    }
}

impl Listener for TcpAcceptor {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((stream, address)) => {
                    // Without TCP_NODELAY, small writes after the first can
                    // wait for a delayed ACK (about 40 ms on Linux).
                    if let Err(error) = stream.set_nodelay(true) {
                        tracing::debug!(error = %error, "Cannot set TCP_NODELAY");
                    }
                    return (stream, address);
                }
                // The client went away before it was accepted.
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::ConnectionRefused
                            | io::ErrorKind::ConnectionReset
                    ) => {}
                Err(error) => {
                    tracing::warn!(error = %error, "HTTP accept failed");
                    sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// Serves `app` on connections from `listener` until `stop` completes, then
/// stops accepting, lets every connection finish its in-flight requests,
/// and returns once all are closed.
///
/// Each request carries a [`ConnectInfo`] with the peer address and a
/// [`BodyTimeout`].
#[cfg(test)]
pub(crate) async fn serve<L>(
    listener: L,
    app: Router,
    settings: ConnectionSettings,
    stop: impl Future<Output = ()>,
) -> io::Result<()>
where
    L: Listener,
    L::Addr: Clone + Send + Sync + 'static,
{
    serve_with_tls(listener, app, settings, None, stop).await
}

/// Serves `app` on connections from `listener`, wrapping each accepted stream
/// with TLS when `tls` is `Some`. TLS handshakes execute per connection under
/// `settings.header_read_timeout` so slow clients cannot block other accepts.
pub(crate) async fn serve_with_tls<L>(
    mut listener: L,
    app: Router,
    settings: ConnectionSettings,
    tls: Option<watch::Receiver<TlsAcceptor>>,
    stop: impl Future<Output = ()>,
) -> io::Result<()>
where
    L: Listener,
    L::Addr: Clone + Send + Sync + 'static,
{
    let max_connections = u32::try_from(settings.max_connections)
        .map_err(|_| io::Error::other("server.max_connections is too large"))?;
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(settings.header_read_timeout);
    let builder = Arc::new(builder);
    let app = TowerToHyperService::new(app);
    let connections = Arc::new(Semaphore::new(settings.max_connections));
    let (shutdown, shutdown_requested) = watch::channel(());
    let mut stop = pin!(stop);

    loop {
        // Without a free slot the next connection stays in the backlog.
        let permit = tokio::select! {
            biased;
            () = &mut stop => break,
            permit = Arc::clone(&connections).acquire_owned() => permit,
        };
        // The semaphore is never closed.
        let Ok(permit) = permit else { break };
        let (io, address) = tokio::select! {
            biased;
            () = &mut stop => break,
            accepted = listener.accept() => accepted,
        };
        let tls_acceptor = tls.as_ref().map(|rx| rx.borrow().clone());
        tokio::spawn(serve_accepted(
            Arc::clone(&builder),
            io,
            address,
            app.clone(),
            settings.header_read_timeout,
            settings.request_body_timeout,
            tls_acceptor,
            shutdown_requested.clone(),
            permit,
        ));
    }

    drop(listener);
    shutdown.send_replace(());
    // Every connection holds a slot until it closes.
    let _ = connections.acquire_many(max_connections).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn serve_accepted<I, A>(
    builder: Arc<http1::Builder>,
    io: I,
    address: A,
    app: TowerToHyperService<Router>,
    handshake_timeout: Duration,
    request_body_timeout: Duration,
    tls: Option<TlsAcceptor>,
    shutdown: watch::Receiver<()>,
    permit: OwnedSemaphorePermit,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    A: Clone + Send + Sync + 'static,
{
    match tls {
        Some(acceptor) => match timeout(handshake_timeout, acceptor.accept(io)).await {
            Ok(Ok(stream)) => {
                serve_connection(
                    builder,
                    stream,
                    address,
                    app,
                    request_body_timeout,
                    shutdown,
                    permit,
                )
                .await;
            }
            Ok(Err(error)) => {
                tracing::debug!(error = %error, "Inbound TLS handshake failed");
                drop(permit);
            }
            Err(_) => {
                tracing::debug!("Inbound TLS handshake timed out");
                drop(permit);
            }
        },
        None => {
            serve_connection(
                builder,
                io,
                address,
                app,
                request_body_timeout,
                shutdown,
                permit,
            )
            .await;
        }
    }
}

async fn serve_connection<I, A>(
    builder: Arc<http1::Builder>,
    io: I,
    address: A,
    app: TowerToHyperService<Router>,
    request_body_timeout: Duration,
    mut shutdown: watch::Receiver<()>,
    permit: OwnedSemaphorePermit,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    A: Clone + Send + Sync + 'static,
{
    let service = service_fn(move |request: Request<Incoming>| {
        let mut request = with_body_timeout(request, request_body_timeout);
        request
            .extensions_mut()
            .insert(ConnectInfo(address.clone()));
        app.call(request)
    });
    let mut connection = pin!(builder.serve_connection(TokioIo::new(io), service));
    tokio::select! {
        // Errors include clients that disconnect or miss the header timeout.
        _ = connection.as_mut() => {}
        // A closed channel also means the server has stopped.
        _ = shutdown.changed() => {
            // Idle connections close at once; busy ones after their response.
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
    drop(permit);
}

/// Wraps the request body so that reading it fails once `timeout` has
/// passed, and adds the [`BodyTimeout`] that records it. Only reading the
/// request body is timed, never the response.
pub(crate) fn with_body_timeout<B>(request: Request<B>, timeout: Duration) -> Request<Body>
where
    B: HttpBody<Data = Bytes> + Unpin + Send + 'static,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    let expired = BodyTimeout::default();
    let deadline = Instant::now() + timeout;
    let mut request = request.map(|body| {
        Body::new(TimedBody {
            body,
            deadline,
            sleep: None,
            expired: expired.clone(),
        })
    });
    request.extensions_mut().insert(expired);
    request
}

/// Whether reading the request body timed out. Error normalization uses it
/// to answer `408` instead of the error the handler made of the failed read.
#[derive(Clone, Debug, Default)]
pub(crate) struct BodyTimeout(Arc<AtomicBool>);

impl BodyTimeout {
    pub(crate) fn expired(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// The error a timed body returns once its deadline has passed.
#[derive(Debug)]
struct RequestBodyTimedOut;

impl fmt::Display for RequestBodyTimedOut {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("request body timed out")
    }
}

impl StdError for RequestBodyTimedOut {}

struct TimedBody<B> {
    body: B,
    deadline: Instant,
    /// Created when the body first waits, so a body that is already
    /// buffered never registers a timer.
    sleep: Option<Pin<Box<Sleep>>>,
    expired: BodyTimeout,
}

impl<B> HttpBody for TimedBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.expired.expired() {
            return Poll::Ready(Some(Err(Box::new(RequestBodyTimedOut))));
        }
        match Pin::new(&mut this.body).poll_frame(cx) {
            Poll::Ready(frame) => Poll::Ready(frame.map(|frame| frame.map_err(Into::into))),
            Poll::Pending => {
                let deadline = this.deadline;
                let sleep = this
                    .sleep
                    .get_or_insert_with(|| Box::pin(sleep_until(deadline)));
                if sleep.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                this.expired.0.store(true, Ordering::Release);
                Poll::Ready(Some(Err(Box::new(RequestBodyTimedOut))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::Arc};

    use axum::{
        Extension,
        body::to_bytes,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::{get, post},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::{Notify, oneshot},
        task::JoinHandle,
        time::timeout,
    };

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);

    fn settings() -> ConnectionSettings {
        ConnectionSettings {
            header_read_timeout: WAIT,
            request_body_timeout: WAIT,
            max_connections: 16,
        }
    }

    struct Running {
        address: SocketAddr,
        stop: oneshot::Sender<()>,
        server: JoinHandle<io::Result<()>>,
    }

    async fn start(app: Router, settings: ConnectionSettings) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(serve(TcpAcceptor::new(listener), app, settings, async {
            let _ = stopped.await;
        }));
        Running {
            address,
            stop,
            server,
        }
    }

    async fn read_all(stream: &mut TcpStream) -> String {
        let mut response = Vec::new();
        timeout(WAIT, stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8(response).unwrap()
    }

    async fn send(address: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        read_all(&mut stream).await
    }

    const GET_CLOSE: &str = "GET / HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n";

    #[tokio::test]
    async fn a_client_that_never_finishes_its_headers_is_disconnected() {
        let running = start(
            Router::new().route("/", get(|| async { "served" })),
            ConnectionSettings {
                header_read_timeout: Duration::from_millis(100),
                ..settings()
            },
        )
        .await;
        let mut stream = TcpStream::connect(running.address).await.unwrap();
        let started = Instant::now();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: narada.test\r\nX-Slow: ")
            .await
            .unwrap();
        let response = read_all(&mut stream).await;
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(!response.contains("served"), "{response}");

        // Complete requests are still served.
        let response = send(running.address, GET_CLOSE).await;
        assert!(response.ends_with("served"), "{response}");
        running.stop.send(()).unwrap();
        running.server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_idle_keep_alive_connection_is_closed_after_the_header_timeout() {
        let running = start(
            Router::new().route("/", get(|| async { "served" })),
            ConnectionSettings {
                header_read_timeout: Duration::from_millis(100),
                ..settings()
            },
        )
        .await;
        let mut stream = TcpStream::connect(running.address).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: narada.test\r\n\r\n")
            .await
            .unwrap();
        let response = read_all(&mut stream).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("served"), "{response}");
    }

    /// Reads the whole body and answers with its length, or `408` when the
    /// body timed out.
    async fn consume(
        Extension(timeout): Extension<BodyTimeout>,
        request: Request<Body>,
    ) -> Response {
        match to_bytes(request.into_body(), 1024).await {
            Ok(body) => body.len().to_string().into_response(),
            Err(_) if timeout.expired() => StatusCode::REQUEST_TIMEOUT.into_response(),
            Err(_) => StatusCode::BAD_REQUEST.into_response(),
        }
    }

    #[tokio::test]
    async fn a_body_not_sent_in_time_fails_to_read_and_is_marked_expired() {
        let running = start(
            Router::new().route("/consume", post(consume)),
            ConnectionSettings {
                request_body_timeout: Duration::from_millis(100),
                ..settings()
            },
        )
        .await;
        let head = "POST /consume HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\
                    Content-Length: 10\r\n\r\n";

        let mut stream = TcpStream::connect(running.address).await.unwrap();
        let started = Instant::now();
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(b"12345").await.unwrap();
        let response = read_all(&mut stream).await;
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(response.starts_with("HTTP/1.1 408 "), "{response}");

        // A body sent in time is read in full.
        let response = send(running.address, &format!("{head}1234567890")).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("\r\n\r\n10"), "{response}");
    }

    /// A response body that sends its chunks with a delay before each.
    struct Delayed {
        chunks: Vec<&'static str>,
        delay: Duration,
        sleep: Option<Pin<Box<Sleep>>>,
    }

    impl HttpBody for Delayed {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            let this = self.get_mut();
            if this.chunks.is_empty() {
                return Poll::Ready(None);
            }
            let delay = this.delay;
            let sleep = this.sleep.get_or_insert_with(|| Box::pin(sleep(delay)));
            std::task::ready!(sleep.as_mut().poll(cx));
            this.sleep = None;
            let chunk = this.chunks.remove(0);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(chunk.as_bytes())))))
        }
    }

    #[tokio::test]
    async fn a_streamed_response_outlasts_the_body_timeout() {
        let running = start(
            Router::new().route(
                "/",
                get(|| async {
                    Body::new(Delayed {
                        chunks: vec!["first,", "second"],
                        delay: Duration::from_millis(100),
                        sleep: None,
                    })
                }),
            ),
            ConnectionSettings {
                request_body_timeout: Duration::from_millis(50),
                ..settings()
            },
        )
        .await;
        let response = send(running.address, GET_CLOSE).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.contains("first,"), "{response}");
        assert!(response.contains("second"), "{response}");
    }

    #[tokio::test]
    async fn requests_carry_the_peer_address() {
        let running = start(
            Router::new().route(
                "/",
                get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
            ),
            settings(),
        )
        .await;
        let mut stream = TcpStream::connect(running.address).await.unwrap();
        let local = stream.local_addr().unwrap();
        stream.write_all(GET_CLOSE.as_bytes()).await.unwrap();
        let response = read_all(&mut stream).await;
        assert!(response.ends_with(&local.to_string()), "{response}");
    }

    #[tokio::test]
    async fn connections_beyond_the_limit_wait_until_one_closes() {
        let running = start(
            Router::new().route("/", get(|| async { "served" })),
            ConnectionSettings {
                max_connections: 1,
                ..settings()
            },
        )
        .await;
        // The first connection stays open between requests.
        let mut first = TcpStream::connect(running.address).await.unwrap();
        first
            .write_all(b"GET / HTTP/1.1\r\nHost: narada.test\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0; 12];
        timeout(WAIT, first.read_exact(&mut head))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&head, b"HTTP/1.1 200");

        // The kernel completes the handshake, but Narada does not accept.
        let mut second = TcpStream::connect(running.address).await.unwrap();
        second.write_all(GET_CLOSE.as_bytes()).await.unwrap();
        let mut byte = [0; 1];
        assert!(
            timeout(Duration::from_millis(200), second.read(&mut byte))
                .await
                .is_err(),
            "the second connection was served while the first was open"
        );

        drop(first);
        let response = read_all(&mut second).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("served"), "{response}");
        running.stop.send(()).unwrap();
        timeout(WAIT, running.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn stopping_drains_in_flight_requests_and_closes_idle_connections() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let app = Router::new().route("/", get(|| async { "served" })).route(
            "/slow",
            get({
                let (started, release) = (Arc::clone(&started), Arc::clone(&release));
                move || async move {
                    started.notify_one();
                    release.notified().await;
                    "finished"
                }
            }),
        );
        let running = start(app, settings()).await;

        let mut idle = TcpStream::connect(running.address).await.unwrap();
        idle.write_all(b"GET / HTTP/1.1\r\nHost: narada.test\r\n\r\n")
            .await
            .unwrap();
        let mut head = [0; 12];
        timeout(WAIT, idle.read_exact(&mut head))
            .await
            .unwrap()
            .unwrap();
        let mut busy = TcpStream::connect(running.address).await.unwrap();
        busy.write_all(b"GET /slow HTTP/1.1\r\nHost: narada.test\r\n\r\n")
            .await
            .unwrap();
        timeout(WAIT, started.notified()).await.unwrap();

        running.stop.send(()).unwrap();
        // The idle keep-alive connection closes without waiting for the
        // header timeout.
        let rest = read_all(&mut idle).await;
        assert!(rest.ends_with("served"), "{rest}");
        assert!(!running.server.is_finished());
        // The listener is closed, so new connections are refused.
        timeout(WAIT, async {
            while TcpStream::connect(running.address).await.is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        release.notify_one();
        let response = read_all(&mut busy).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("finished"), "{response}");
        timeout(WAIT, running.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn an_oversized_limit_is_an_error() {
        let (_client, listener, _) = crate::server::test_transport::connection();
        let result = serve(
            listener,
            Router::new(),
            ConnectionSettings {
                max_connections: usize::MAX,
                ..settings()
            },
            std::future::pending(),
        )
        .await;
        assert!(result.is_err());
    }
}
