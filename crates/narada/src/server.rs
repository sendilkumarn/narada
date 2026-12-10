use std::{
    fmt::Debug,
    future::{Future, IntoFuture},
    io,
    pin::pin,
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use axum::{Router, serve::Listener};
use tokio::{net::TcpListener, sync::oneshot, time::Instant};

use crate::{
    access::{
        keys::{self, KeyStore, VirtualKey},
        policy::{ModelPattern, Policy, Rules},
    },
    auth::GatewayKeys,
    config::{Config, DeploymentProvider, ProviderEnablement, RouteName, Secret},
    limits::{Scope, admission::Limiter},
    metering::{
        pricing::{Price, PriceEntry, PriceTable},
        sink::{FileSettings, UsageSink, UsageWriter},
    },
    providers::{
        Adapter,
        anthropic::Anthropic,
        capabilities::{Operation, Provider},
        openai::OpenAi,
    },
    routes::{self, Inference, Meter, Readiness},
    routing::{
        breaker::BreakerSettings,
        plan::{AliasTable, DeploymentSpec},
    },
    shutdown,
    transport::{Transport, TransportSettings},
};

pub(crate) async fn run(config: &Config) -> Result<()> {
    let (meter, usage_writer) = configure_metering(config)?;
    let inference = configure_inference(config, meter)?;
    let config = &config.server;
    let shutdown = shutdown::signal().context("cannot register shutdown signal handlers")?;
    let address = config.address();
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("cannot bind HTTP listener to {address}"))?;

    let readiness = Readiness::default();
    let app = routes::router(readiness.clone(), config.max_request_body_bytes, inference);
    tracing::info!(%address, "HTTP listener bound");
    let result = serve(
        listener,
        app,
        readiness,
        shutdown,
        config.shutdown_timeout(),
    )
    .await;
    if let Some(writer) = usage_writer {
        // The usage file drains within the grace period that began with the
        // shutdown signal, after the HTTP server has finished or given up.
        let deadline = match &result {
            Ok(Some(deadline)) => *deadline,
            _ => Instant::now() + config.shutdown_timeout(),
        };
        writer.shutdown(deadline).await;
    }
    result.map(drop).context("HTTP server failed")
}

/// Builds the price table and the usage sink. Opens the usage file, if
/// configured, and starts its writer.
fn configure_metering(config: &Config) -> Result<(Arc<Meter>, Option<UsageWriter>)> {
    let prices = PriceTable::new(
        config
            .pricing()
            .iter()
            .map(|entry| PriceEntry {
                provider: match entry.provider() {
                    DeploymentProvider::OpenAi => Provider::OpenAi,
                    DeploymentProvider::Anthropic => Provider::Anthropic,
                },
                pattern: entry.model().to_owned(),
                effective_from: entry.effective_from(),
                price: Price {
                    input: entry.input(),
                    output: entry.output(),
                    cache_read: entry.cache_read(),
                    cache_write: entry.cache_write(),
                },
            })
            .collect(),
    );
    let metering = &config.metering;
    let (sink, writer) = match metering.usage_log_path() {
        Some(path) => {
            // The error names the setting rather than the path.
            let (sink, writer) = UsageSink::with_file(FileSettings {
                path: path.to_owned(),
                max_bytes: metering.usage_log_max_bytes(),
                max_files: metering.usage_log_max_files(),
                queue_capacity: metering.usage_queue_capacity(),
            })
            .context("cannot open the usage file at metering.usage_log_path")?;
            (sink, Some(writer))
        }
        None => (UsageSink::log_only(), None),
    };
    tracing::info!(
        pricing_entries = config.pricing().len(),
        usage_file = writer.is_some(),
        "Metering configured"
    );
    Ok((Arc::new(Meter { prices, sink }), writer))
}

fn configure_inference(config: &Config, meter: Arc<Meter>) -> Result<Option<Inference>> {
    let aliases = configure_aliases(config)?;
    let mut providers = Vec::new();
    for (provider, settings, enablement) in [
        (
            Provider::OpenAi,
            &config.providers.openai,
            config.openai_enablement(),
        ),
        (
            Provider::Anthropic,
            &config.providers.anthropic,
            config.anthropic_enablement(),
        ),
    ] {
        if let ProviderEnablement::Disabled { missing_settings } = enablement {
            tracing::info!(
                provider = provider.name(),
                enabled = false,
                missing_settings,
                "Inference provider configured"
            );
            continue;
        }

        let key = settings
            .api_key()
            .with_context(|| format!("enabled {} provider requires an API key", provider.name()))?
            .expose();
        let base_url = settings.base_url();
        let adapter = match provider {
            Provider::OpenAi => Adapter::OpenAi(
                OpenAi::new(base_url, key).context("cannot configure OpenAI adapter")?,
            ),
            Provider::Anthropic => Adapter::Anthropic(
                Anthropic::new(base_url, key).context("cannot configure Anthropic adapter")?,
            ),
        };
        let transport = Transport::new(&TransportSettings {
            connect_timeout: settings.connect_timeout(),
            response_header_timeout: settings.response_header_timeout(),
            pool_idle_timeout: settings.pool_idle_timeout(),
            pool_max_idle_per_host: settings.pool_max_idle_per_host(),
        })
        .with_context(|| format!("cannot initialize {} upstream transport", provider.name()))?;

        tracing::info!(
            provider = provider.name(),
            enabled = true,
            "Inference provider configured"
        );
        providers.push((adapter, transport));
    }
    let static_keys = GatewayKeys::new(config.gateway.api_keys.iter().map(Secret::expose));
    let virtual_keys = configure_virtual_keys(config)?;
    let limiter = configure_limits(config);
    Ok((!providers.is_empty()).then(|| {
        Inference::new(
            static_keys,
            virtual_keys,
            providers,
            config.translation.default_max_tokens(),
            aliases,
            config.routing.max_attempts(),
            meter,
        )
        .with_limits(limiter, config.limits.default_output_tokens())
    }))
}

/// Builds the per-process limit state of every organization, team, and key.
fn configure_limits(config: &Config) -> Arc<Limiter> {
    let mut scopes = Vec::new();
    for organization in config.organizations() {
        let organization_id: Arc<str> = Arc::from(organization.id());
        scopes.push((
            Scope::Organization(Arc::clone(&organization_id)),
            organization.limits(),
        ));
        for team in organization.teams() {
            scopes.push((
                Scope::Team {
                    organization: Arc::clone(&organization_id),
                    team: Arc::from(team.id()),
                },
                team.limits(),
            ));
            for key in team.keys() {
                scopes.push((Scope::Key(Arc::from(key.id())), key.limits()));
            }
        }
    }
    let levels = scopes
        .iter()
        .filter(|(_, limits)| !limits.is_empty())
        .count();
    if levels > 0 {
        tracing::info!(levels, "Limits configured");
    }
    Arc::new(Limiter::new(scopes))
}

/// Builds the virtual key store. Each key's policy holds its organization,
/// team, and key allowlists, in that order.
fn configure_virtual_keys(config: &Config) -> Result<KeyStore> {
    let organizations = config.organizations();
    let mut teams = 0;
    let mut keys = Vec::new();
    for organization in organizations {
        let organization_rules =
            rules(organization.routes(), organization.models()).with_context(|| {
                format!("invalid allowlist of organization {:?}", organization.id())
            })?;
        teams += organization.teams().len();
        for team in organization.teams() {
            let team_rules = rules(team.routes(), team.models()).with_context(|| {
                format!(
                    "invalid allowlist of team {:?} in organization {:?}",
                    team.id(),
                    organization.id()
                )
            })?;
            for key in team.keys() {
                let key_rules = rules(key.routes(), key.models())
                    .with_context(|| format!("invalid allowlist of virtual key {:?}", key.id()))?;
                // Never include the hash in an error; it is derived from key material.
                let digest = keys::parse_hex(key.sha256())
                    .with_context(|| format!("invalid sha256 of virtual key {:?}", key.id()))?;
                keys.push(VirtualKey {
                    id: key.id().to_owned(),
                    organization: organization.id().to_owned(),
                    team: team.id().to_owned(),
                    digest,
                    expires_at: key.expires_at(),
                    disabled: key.disabled(),
                    policy: Policy::new(vec![
                        organization_rules.clone(),
                        team_rules.clone(),
                        key_rules,
                    ]),
                });
            }
        }
    }

    let store = KeyStore::new(keys);
    if !store.is_empty() {
        tracing::info!(
            organizations = organizations.len(),
            teams,
            keys = store.len(),
            inactive_keys = store.inactive_at(SystemTime::now()),
            "Virtual keys configured"
        );
    }
    Ok(store)
}

/// Converts one level's validated allowlists. Errors never hold a value.
fn rules(routes: Option<&[RouteName]>, models: Option<&[String]>) -> Result<Rules> {
    let routes = routes.map(|routes| {
        routes
            .iter()
            .map(|route| match route {
                RouteName::ChatCompletions => Operation::ChatCompletions,
                RouteName::Messages => Operation::Messages,
            })
            .collect()
    });
    let models = models
        .map(|models| {
            models
                .iter()
                .map(|model| ModelPattern::parse(model))
                .collect::<Option<Vec<_>>>()
                .context("invalid model pattern")
        })
        .transpose()?;
    Ok(Rules { routes, models })
}

fn configure_aliases(config: &Config) -> Result<AliasTable> {
    let mut aliases = Vec::new();
    for model in config.models() {
        let mut deployments = Vec::new();
        for deployment in model.deployments() {
            let (provider, enablement) = match deployment.provider() {
                DeploymentProvider::OpenAi => (Provider::OpenAi, config.openai_enablement()),
                DeploymentProvider::Anthropic => {
                    (Provider::Anthropic, config.anthropic_enablement())
                }
            };
            if let ProviderEnablement::Disabled { missing_settings } = enablement {
                bail!("model alias {:?} requires {missing_settings}", model.name());
            }
            deployments.push(DeploymentSpec {
                provider,
                model: deployment.model().to_owned(),
                priority: deployment.priority(),
                weight: deployment.weight(),
            });
        }
        aliases.push((model.name().to_owned(), deployments));
    }
    Ok(AliasTable::new(
        aliases,
        BreakerSettings {
            failure_threshold: config.routing.breaker_failure_threshold(),
            cooldown: config.routing.breaker_cooldown(),
        },
    ))
}

/// Serves until the shutdown signal, then drains within `shutdown_timeout`.
/// Returns the end of that grace period when a signal started the shutdown.
async fn serve<L: Listener>(
    listener: L,
    app: Router,
    readiness: Readiness,
    shutdown_signal: impl Future<Output = io::Result<()>>,
    shutdown_timeout: Duration,
) -> io::Result<Option<Instant>>
where
    L::Addr: Debug,
{
    let (stop, stop_requested) = oneshot::channel();
    let graceful = async move {
        let _ = stop_requested.await;
    };
    let mut server = pin!(
        axum::serve(listener, app)
            .with_graceful_shutdown(graceful)
            .into_future()
    );

    readiness.set_ready(true);
    tokio::select! {
        signal = shutdown_signal => {
            readiness.set_ready(false);
            signal?;
            let deadline = Instant::now() + shutdown_timeout;
            let _ = stop.send(());
            tracing::info!("HTTP shutdown initiated");
            shutdown::drain(server, shutdown_timeout).await?;
            Ok(Some(deadline))
        }
        result = &mut server => {
            readiness.set_ready(false);
            result.map(|()| None)
        }
    }
}

#[cfg(test)]
pub(crate) mod test_transport {
    use std::{future::pending, sync::Arc};

    use tokio::{
        io::{DuplexStream, duplex},
        sync::Notify,
    };

    use super::*;

    pub(crate) struct TestListener {
        stream: Option<DuplexStream>,
        closed: Arc<Notify>,
    }

    impl Listener for TestListener {
        type Io = DuplexStream;
        type Addr = ();

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            match self.stream.take() {
                Some(stream) => (stream, ()),
                None => pending().await,
            }
        }

        fn local_addr(&self) -> io::Result<Self::Addr> {
            Ok(())
        }
    }

    impl Drop for TestListener {
        fn drop(&mut self) {
            self.closed.notify_one();
        }
    }

    pub(crate) fn connection() -> (DuplexStream, TestListener, Arc<Notify>) {
        let (client, server) = duplex(4096);
        let closed = Arc::new(Notify::new());
        (
            client,
            TestListener {
                stream: Some(server),
                closed: Arc::clone(&closed),
            },
            closed,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{extract::State, routing::get};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::Notify,
        time::timeout,
    };

    use super::*;

    #[tokio::test]
    async fn shutdown_marks_unready_and_drains_an_active_request() {
        async fn slow(
            State((started, release)): State<(Arc<Notify>, Arc<Notify>)>,
        ) -> &'static str {
            started.notify_one();
            release.notified().await;
            "request finished"
        }

        let (mut client, listener, listener_closed) = test_transport::connection();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let app = Router::new()
            .route("/slow", get(slow))
            .with_state((Arc::clone(&started), Arc::clone(&release)));
        let readiness = Readiness::default();
        let (stop, signal) = oneshot::channel();
        let server = tokio::spawn(serve(
            listener,
            app,
            readiness.clone(),
            async move { signal.await.map_err(io::Error::other) },
            Duration::from_secs(5),
        ));

        timeout(Duration::from_secs(5), async {
            client
                .write_all(b"GET /slow HTTP/1.1\r\nHost: narada.test\r\n\r\n")
                .await
                .unwrap();
            started.notified().await;
            assert!(readiness.is_ready());

            stop.send(()).unwrap();
            listener_closed.notified().await;
            assert!(!readiness.is_ready());
            assert!(!server.is_finished());

            release.notify_one();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200 "));
            assert!(response.ends_with("request finished"));
            server.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_stuck_past_the_deadline_does_not_block_shutdown() {
        async fn stuck(State(started): State<Arc<Notify>>) -> &'static str {
            started.notify_one();
            std::future::pending::<()>().await;
            "unreachable"
        }

        let (mut client, listener, _) = test_transport::connection();
        let started = Arc::new(Notify::new());
        let app = Router::new()
            .route("/stuck", get(stuck))
            .with_state(Arc::clone(&started));
        let readiness = Readiness::default();
        let (stop, signal) = oneshot::channel();
        let deadline = Duration::from_secs(5);
        let server = tokio::spawn(serve(
            listener,
            app,
            readiness.clone(),
            async move { signal.await.map_err(io::Error::other) },
            deadline,
        ));

        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: narada.test\r\n\r\n")
            .await
            .unwrap();
        started.notified().await;
        let shutdown_started = tokio::time::Instant::now();
        stop.send(()).unwrap();
        // The grace period returned for the usage file drain ends with the drain's.
        let grace_end = server.await.unwrap().unwrap();
        assert_eq!(grace_end, Some(shutdown_started + deadline));
        assert_eq!(shutdown_started.elapsed(), deadline);
        assert!(!readiness.is_ready());
    }

    #[tokio::test]
    async fn a_failed_shutdown_signal_is_returned_and_marks_unready() {
        let (_client, listener, listener_closed) = test_transport::connection();
        let readiness = Readiness::default();
        let result = timeout(
            Duration::from_secs(5),
            serve(
                listener,
                Router::new(),
                readiness.clone(),
                async { Err(io::Error::other("signal failure")) },
                Duration::from_secs(5),
            ),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().to_string(), "signal failure");
        assert!(!readiness.is_ready());
        // The listener is released, so no new connections are accepted.
        timeout(Duration::from_secs(5), listener_closed.notified())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_management_router_reports_ready_while_serving() {
        let (mut client, listener, _) = test_transport::connection();
        let readiness = Readiness::default();
        let app = routes::router(readiness.clone(), 1024, None);
        let (stop, signal) = oneshot::channel();
        let server = tokio::spawn(serve(
            listener,
            app,
            readiness.clone(),
            async move { signal.await.map_err(io::Error::other) },
            Duration::from_secs(5),
        ));

        let response = timeout(Duration::from_secs(5), async {
            client
                .write_all(b"GET /ready HTTP/1.1\r\nHost: narada.test\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            response
        })
        .await
        .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with(r#"{"status":"ready"}"#), "{response}");

        stop.send(()).unwrap();
        timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!readiness.is_ready());
    }
}
