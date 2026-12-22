//! Native inbound TLS (and optional mTLS) for the HTTP and admin listeners,
//! with zero-downtime `SIGHUP` certificate reload on Unix.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use crate::config::TlsConfig;

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Loads PEM certificate chain, private key, and optional client CA bundle
/// from `config` and constructs a `tokio_rustls::TlsAcceptor`.
///
/// Error messages name only the configuration context, never key material.
pub(crate) fn load_acceptor(config: &TlsConfig, label: &str) -> Result<TlsAcceptor> {
    let cert_path = config
        .cert_path()
        .with_context(|| format!("{label} TLS cert_path is missing"))?;
    let key_path = config
        .key_path()
        .with_context(|| format!("{label} TLS key_path is missing"))?;

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .with_context(|| format!("cannot read {label} TLS certificate file"))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("cannot parse {label} TLS certificate PEM"))?;
    if certs.is_empty() {
        bail!("{label} TLS certificate file contains no certificates");
    }

    let key = PrivateKeyDer::from_pem_file(key_path)
        .with_context(|| format!("cannot read or parse {label} TLS private key PEM"))?;

    let provider = ring_provider();
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .with_context(|| format!("cannot configure {label} TLS protocol versions"))?;

    let mut server_config = if let Some(ca_path) = config.client_ca_path() {
        let mut roots = RootCertStore::empty();
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
            .with_context(|| format!("cannot read {label} TLS client CA file"))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| format!("cannot parse {label} TLS client CA PEM"))?;
        if ca_certs.is_empty() {
            bail!("{label} TLS client CA file contains no certificates");
        }
        let (added, _) = roots.add_parsable_certificates(ca_certs);
        if added == 0 {
            bail!("{label} TLS client CA file contains no valid CA certificates");
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .with_context(|| format!("cannot build {label} TLS client certificate verifier"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .with_context(|| format!("cannot configure {label} mTLS server credentials"))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .with_context(|| format!("cannot configure {label} TLS server credentials"))?
    };

    server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

/// A reloadable TLS acceptor backed by a `watch` channel.
pub(crate) struct ReloadableTls {
    label: &'static str,
    config: TlsConfig,
    sender: watch::Sender<TlsAcceptor>,
}

impl ReloadableTls {
    pub(crate) fn new(
        config: TlsConfig,
        label: &'static str,
    ) -> Result<(Self, watch::Receiver<TlsAcceptor>)> {
        let acceptor = load_acceptor(&config, label)?;
        let (sender, receiver) = watch::channel(acceptor);
        Ok((
            Self {
                label,
                config,
                sender,
            },
            receiver,
        ))
    }

    pub(crate) fn reload(&self) {
        match load_acceptor(&self.config, self.label) {
            Ok(acceptor) => {
                self.sender.send_replace(acceptor);
                tracing::info!(listener = self.label, "TLS certificate reloaded");
            }
            Err(error) => {
                tracing::warn!(
                    listener = self.label,
                    error = %error,
                    "TLS certificate reload failed; keeping previous certificate"
                );
            }
        }
    }
}

/// Spawns a Unix `SIGHUP` handler that reloads all configured TLS acceptors
/// until `stop` becomes `true`.
#[cfg(unix)]
pub(crate) fn spawn_sighup_reloader(
    targets: Vec<ReloadableTls>,
    mut stop: watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    if targets.is_empty() {
        return None;
    }
    let Ok(mut sighup) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
    else {
        tracing::warn!("Cannot register SIGHUP handler for TLS reload");
        return None;
    };
    Some(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = sighup.recv() => {
                    for target in &targets {
                        target.reload();
                    }
                }
                _ = stop.wait_for(|stopped| *stopped) => break,
            }
        }
    }))
}

#[cfg(not(unix))]
pub(crate) fn spawn_sighup_reloader(
    _targets: Vec<ReloadableTls>,
    _stop: watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    None
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
        process::Command,
        time::Duration,
    };

    use axum::{Router, routing::get};
    use rustls::ClientConfig;
    use rustls_pki_types::ServerName;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };
    use tokio_rustls::TlsConnector;
    use uuid::Uuid;

    use super::*;
    use crate::server::connection::{ConnectionSettings, TcpAcceptor, serve_with_tls};

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(prefix: &str) -> Self {
            let path = std::env::temp_dir().join(format!("narada-tls-{prefix}-{}", Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// Generates an ephemeral CA and signs an end-entity leaf certificate with
    /// `CA:FALSE` and `subjectAltName=DNS:localhost,IP:127.0.0.1` so rustls-webpki
    /// validates the chain strictly.
    fn generate_ca_and_leaf(dir: &TempDir, name: &str) -> (PathBuf, PathBuf, PathBuf) {
        let ca_cert = dir.0.join(format!("{name}-ca.crt"));
        let ca_key = dir.0.join(format!("{name}-ca.key"));
        let leaf_csr = dir.0.join(format!("{name}.csr"));
        let leaf_cert = dir.0.join(format!("{name}.crt"));
        let leaf_key = dir.0.join(format!("{name}.key"));
        let ext_file = dir.0.join(format!("{name}.ext"));
        fs::write(
            &ext_file,
            "basicConstraints=critical,CA:FALSE\n\
             keyUsage=critical,digitalSignature,keyEncipherment\n\
             extendedKeyUsage=serverAuth,clientAuth\n\
             subjectAltName=DNS:localhost,IP:127.0.0.1\n",
        )
        .unwrap();

        let run_openssl = |args: &[&str]| {
            let out = Command::new("openssl")
                .args(args)
                .output()
                .expect("run openssl");
            assert!(
                out.status.success(),
                "openssl {args:?} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };

        run_openssl(&[
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_cert.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=Narada Test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ]);
        run_openssl(&[
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            leaf_key.to_str().unwrap(),
            "-out",
            leaf_csr.to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ]);
        run_openssl(&[
            "x509",
            "-req",
            "-in",
            leaf_csr.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            leaf_cert.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext_file.to_str().unwrap(),
        ]);
        (ca_cert, leaf_cert, leaf_key)
    }

    fn tls_config_from_env(cert: &Path, key: &Path, ca: Option<&Path>) -> TlsConfig {
        TlsConfig::for_test(
            cert.to_path_buf(),
            key.to_path_buf(),
            ca.map(Path::to_path_buf),
        )
    }

    #[tokio::test]
    async fn inbound_tls_serves_https_and_reloads_cleanly() {
        let dir = TempDir::new("https");
        let (ca_cert, cert, key) = generate_ca_and_leaf(&dir, "server");
        let tls_cfg = tls_config_from_env(&cert, &key, None);

        let (reloadable, rx) = ReloadableTls::new(tls_cfg, "server").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route("/healthz", get(|| async { "ok" }));
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(serve_with_tls(
            TcpAcceptor::new(listener),
            app,
            ConnectionSettings {
                header_read_timeout: Duration::from_secs(5),
                request_body_timeout: Duration::from_secs(5),
                max_connections: 16,
            },
            Some(rx),
            async move {
                let _ = stop_rx.await;
            },
        ));

        // Build rustls client trusting only our ephemeral CA.
        let mut roots = RootCertStore::empty();
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&ca_cert)
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        roots.add_parsable_certificates(ca_certs);
        let client_cfg = ClientConfig::builder_with_provider(ring_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_cfg));

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls_stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls_stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        tls_stream.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        assert!(resp.ends_with("\r\n\r\nok"), "{resp}");

        // Reloading with a broken file logs a warning and keeps serving cleanly.
        let orig_cert = fs::read(&cert).unwrap();
        fs::write(&cert, b"not-a-valid-pem").unwrap();
        reloadable.reload();
        // Still serves using the previous valid certificate!
        let tcp2 = TcpStream::connect(addr).await.unwrap();
        let mut tls_stream2 = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp2)
            .await
            .unwrap();
        tls_stream2
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut resp2 = String::new();
        tls_stream2.read_to_string(&mut resp2).await.unwrap();
        assert!(resp2.starts_with("HTTP/1.1 200 OK"), "{resp2}");

        // Restoring cert and reloading succeeds.
        fs::write(&cert, orig_cert).unwrap();
        reloadable.reload();

        let _ = stop_tx.send(());
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn inbound_mtls_enforces_client_certificate() {
        let dir = TempDir::new("mtls");
        let (server_ca, cert, key) = generate_ca_and_leaf(&dir, "server");
        let (client_ca, client_cert, client_key) = generate_ca_and_leaf(&dir, "client");
        let tls_cfg = tls_config_from_env(&cert, &key, Some(&client_ca));

        let (_, rx) = ReloadableTls::new(tls_cfg, "server").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route("/healthz", get(|| async { "ok" }));
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(serve_with_tls(
            TcpAcceptor::new(listener),
            app,
            ConnectionSettings {
                header_read_timeout: Duration::from_secs(5),
                request_body_timeout: Duration::from_secs(5),
                max_connections: 16,
            },
            Some(rx),
            async move {
                let _ = stop_rx.await;
            },
        ));

        let mut roots = RootCertStore::empty();
        let server_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&server_ca)
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        roots.add_parsable_certificates(server_certs);

        // Client WITHOUT a client cert is rejected during handshake/read.
        let unauth_client = ClientConfig::builder_with_provider(ring_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_no_client_auth();
        let unauth_conn = TlsConnector::from(Arc::new(unauth_client));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let failed = match unauth_conn
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
        {
            Err(_) => true,
            Ok(mut s) => {
                let _ = s
                    .write_all(
                        b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let mut buf = Vec::new();
                s.read_to_end(&mut buf).await.is_err() || buf.is_empty()
            }
        };
        assert!(
            failed,
            "mTLS listener must reject client without certificate"
        );

        // Client WITH the trusted client cert succeeds.
        let c_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&client_cert)
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let c_key = PrivateKeyDer::from_pem_file(&client_key).unwrap();
        let auth_client = ClientConfig::builder_with_provider(ring_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(c_certs, c_key)
            .unwrap();
        let auth_conn = TlsConnector::from(Arc::new(auth_client));
        let tcp2 = TcpStream::connect(addr).await.unwrap();
        let mut s2 = auth_conn
            .connect(ServerName::try_from("localhost").unwrap(), tcp2)
            .await
            .unwrap();
        s2.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        s2.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");

        let _ = stop_tx.send(());
        server.await.unwrap().unwrap();
    }
}
