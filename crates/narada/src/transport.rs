use std::{io, time::Duration};

use axum::{
    body::Body,
    http::{Request, Response},
};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{Client, Error as ClientError, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};

#[derive(Debug, Clone)]
pub(crate) struct TransportSettings {
    pub(crate) connect_timeout: Duration,
    pub(crate) response_header_timeout: Duration,
    pub(crate) pool_idle_timeout: Duration,
    pub(crate) pool_max_idle_per_host: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum TransportError {
    #[error("upstream connection failed")]
    Connect,
    #[error("upstream response timed out")]
    Timeout,
    #[error("upstream protocol error")]
    Protocol,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TransportInitError {
    #[error("failed to load platform TLS root certificates")]
    NativeRoots(#[source] io::Error),
}

#[derive(Clone)]
pub(crate) struct Transport {
    client: Client<HttpsConnector<HttpConnector>, Body>,
    response_header_timeout: Duration,
}

impl Transport {
    /// Loads platform roots with the ring provider; errors if none load.
    pub(crate) fn new(settings: &TransportSettings) -> Result<Self, TransportInitError> {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_connect_timeout(Some(settings.connect_timeout));
        http.set_nodelay(true);

        // ADR-004 selects `ring`. rustls deprecated it in 0.23.48 because it
        // lacks post-quantum key exchange; the alternative, `aws-lc-rs`, needs
        // a dependency-license policy change first.
        #[allow(deprecated)]
        let crypto_provider = rustls::crypto::ring::default_provider();

        let https = HttpsConnectorBuilder::new()
            .with_provider_and_native_roots(crypto_provider)
            .map_err(TransportInitError::NativeRoots)?
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);

        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(settings.pool_idle_timeout)
            .pool_max_idle_per_host(settings.pool_max_idle_per_host)
            .build(https);

        Ok(Self {
            client,
            response_header_timeout: settings.response_header_timeout,
        })
    }

    /// The configured response-header timeout, also used to bound buffering
    /// when response hooks inspect a JSON body.
    pub(crate) fn response_header_timeout(&self) -> Duration {
        self.response_header_timeout
    }

    /// Sends the request and waits for response headers at most
    /// `response_header_timeout`. The response body is returned unbuffered.
    pub(crate) async fn send(
        &self,
        request: Request<Body>,
    ) -> Result<Response<Incoming>, TransportError> {
        match tokio::time::timeout(self.response_header_timeout, self.client.request(request)).await
        {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(err)) => Err(classify_client_error(&err)),
            Err(_) => Err(TransportError::Timeout),
        }
    }
}

fn classify_client_error(err: &ClientError) -> TransportError {
    if err.is_connect() {
        TransportError::Connect
    } else {
        TransportError::Protocol
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use axum::http::{Method, StatusCode};
    use http_body_util::BodyExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::Notify,
        time::timeout,
    };

    use super::*;

    fn test_settings() -> TransportSettings {
        TransportSettings {
            connect_timeout: Duration::from_secs(2),
            response_header_timeout: Duration::from_secs(2),
            pool_idle_timeout: Duration::from_secs(30),
            pool_max_idle_per_host: 8,
        }
    }

    async fn read_request_head(stream: &mut TcpStream) -> io::Result<Option<Vec<u8>>> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return if buf.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(buf))
                };
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|window| window == b"\r\n\r\n") {
                return Ok(Some(buf));
            }
        }
    }

    fn build_request(addr: SocketAddr, path: &str, body: Body) -> Request<Body> {
        Request::builder()
            .method(Method::POST)
            .uri(format!("http://{addr}{path}"))
            .header("x-test-header", "narada-check")
            .body(body)
            .unwrap()
    }

    #[test]
    fn transport_new_succeeds_with_platform_roots() {
        let transport = Transport::new(&test_settings());
        assert!(
            transport.is_ok(),
            "Transport::new failed: {:?}",
            transport.err()
        );
    }

    #[test]
    fn transport_error_display_is_fixed_and_contains_no_address() {
        let cases = [
            (TransportError::Connect, "upstream connection failed"),
            (TransportError::Timeout, "upstream response timed out"),
            (TransportError::Protocol, "upstream protocol error"),
        ];
        for (err, expected) in cases {
            let rendered = err.to_string();
            assert_eq!(rendered, expected);
            assert!(!rendered.contains("127.0.0.1"));
            assert!(!rendered.contains("http"));
            assert!(!rendered.contains(':'));
        }
    }

    #[tokio::test]
    async fn request_and_response_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&mut stream).await.unwrap().unwrap();
            let head_str = String::from_utf8_lossy(&head);
            assert!(
                head_str.starts_with("POST /echo HTTP/1.1\r\n"),
                "{head_str}"
            );
            assert!(
                head_str
                    .to_ascii_lowercase()
                    .contains("x-test-header: narada-check\r\n"),
                "{head_str}"
            );

            // Read the request body bytes that may have arrived in the same read or next read.
            let header_end = head.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            let mut body = head[header_end..].to_vec();
            while body.len() < 11 {
                let mut tmp = [0u8; 64];
                let n = stream.read(&mut tmp).await.unwrap();
                assert!(n > 0);
                body.extend_from_slice(&tmp[..n]);
            }
            assert_eq!(body, b"hello world");

            let response = concat!(
                "HTTP/1.1 201 Created\r\n",
                "Content-Type: text/plain\r\n",
                "X-Upstream-Tag: ok\r\n",
                "Content-Length: 13\r\n",
                "\r\n",
                "response body",
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
        });

        let transport = Transport::new(&test_settings()).unwrap();
        let response = timeout(
            Duration::from_secs(5),
            transport.send(build_request(addr, "/echo", Body::from("hello world"))),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(response.headers()["content-type"], "text/plain");
        assert_eq!(response.headers()["x-upstream-tag"], "ok");

        let body = timeout(Duration::from_secs(5), response.into_body().collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        assert_eq!(&body[..], b"response body");

        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn connection_refused_maps_to_connect_error() {
        // Bind and close an ephemeral port so connect() immediately receives
        // ECONNREFUSED on both Linux and macOS (on macOS, a bound non-listening
        // TCP socket drops SYNs until connect_timeout expires).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let transport = Transport::new(&test_settings()).unwrap();
        let err = timeout(
            Duration::from_secs(5),
            transport.send(build_request(addr, "/refused", Body::empty())),
        )
        .await
        .unwrap()
        .unwrap_err();

        assert_eq!(err, TransportError::Connect);
    }

    #[tokio::test]
    async fn unresponsive_upstream_maps_to_timeout_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let release = Arc::new(Notify::new());
        let server_release = Arc::clone(&release);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_request_head(&mut stream).await;
            server_release.notified().await;
        });

        let mut settings = test_settings();
        settings.response_header_timeout = Duration::from_millis(200);
        let transport = Transport::new(&settings).unwrap();

        let err = timeout(
            Duration::from_secs(5),
            transport.send(build_request(addr, "/hang", Body::empty())),
        )
        .await
        .unwrap()
        .unwrap_err();

        assert_eq!(err, TransportError::Timeout);

        release.notify_one();
        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn malformed_upstream_response_maps_to_protocol_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_request_head(&mut stream).await;
            stream.write_all(b"NOT_HTTP_GARBAGE\r\n\r\n").await.unwrap();
            stream.flush().await.unwrap();
        });

        let transport = Transport::new(&test_settings()).unwrap();
        let err = timeout(
            Duration::from_secs(5),
            transport.send(build_request(addr, "/garbage", Body::empty())),
        )
        .await
        .unwrap()
        .unwrap_err();

        assert_eq!(err, TransportError::Protocol);

        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn sequential_requests_reuse_pooled_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let server_accepts = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            for _ in 0..2 {
                let head = read_request_head(&mut stream).await.unwrap();
                assert!(head.is_some());
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
                stream.flush().await.unwrap();
            }
        });

        let transport = Transport::new(&test_settings()).unwrap();
        for _ in 0..2 {
            let response = timeout(
                Duration::from_secs(5),
                transport.send(build_request(addr, "/pooled", Body::empty())),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = timeout(Duration::from_secs(5), response.into_body().collect())
                .await
                .unwrap()
                .unwrap()
                .to_bytes();
            assert_eq!(&body[..], b"ok");
            // Yield so the connection task returns the idle socket to the pool.
            tokio::task::yield_now().await;
        }

        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn zero_pool_max_idle_uses_separate_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let server_accepts = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                server_accepts.fetch_add(1, Ordering::SeqCst);
                let head = read_request_head(&mut stream).await.unwrap();
                assert!(head.is_some());
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
                stream.flush().await.unwrap();
            }
        });

        let mut settings = test_settings();
        settings.pool_max_idle_per_host = 0;
        let transport = Transport::new(&settings).unwrap();

        for _ in 0..2 {
            let response = timeout(
                Duration::from_secs(5),
                transport.send(build_request(addr, "/unpooled", Body::empty())),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = timeout(Duration::from_secs(5), response.into_body().collect())
                .await
                .unwrap()
                .unwrap()
                .to_bytes();
            assert_eq!(&body[..], b"ok");
            tokio::task::yield_now().await;
        }

        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn dropping_response_body_mid_stream_closes_upstream_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body_dropped = Arc::new(Notify::new());
        let server_body_dropped = Arc::clone(&body_dropped);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&mut stream).await.unwrap();
            assert!(head.is_some());

            let initial = concat!(
                "HTTP/1.1 200 OK\r\n",
                "Transfer-Encoding: chunked\r\n",
                "\r\n",
                "5\r\nhello\r\n",
            );
            stream.write_all(initial.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();

            server_body_dropped.notified().await;

            // Once the client drops the unconsumed body, hyper closes the
            // connection and the upstream observes EOF or a socket error.
            let mut buf = [0u8; 64];
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => {}
                Ok(n) => panic!("expected upstream connection close, read {n} bytes"),
            }
        });

        let transport = Transport::new(&test_settings()).unwrap();
        let response = timeout(
            Duration::from_secs(5),
            transport.send(build_request(addr, "/stream", Body::empty())),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let mut body = response.into_body();
        let first_frame = timeout(Duration::from_secs(5), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first_frame.into_data().unwrap().as_ref(), b"hello");

        drop(body);
        body_dropped.notify_one();

        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}
