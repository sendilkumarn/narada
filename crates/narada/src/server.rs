mod connection;
mod tls;

use std::{
    future::Future,
    io,
    pin::pin,
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use axum::{Router, serve::Listener};
pub(crate) use connection::BodyTimeout;
#[cfg(test)]
pub(crate) use connection::with_body_timeout;
use connection::{ConnectionSettings, TcpAcceptor};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    time::{Instant, timeout_at},
};

use crate::{
    access::keys,
    admin,
    auth::GatewayKeys,
    catalog::{Catalog, build},
    cluster::{
        Node, NodeSettings,
        catalog::CatalogWatcher,
        limits::{
            BoxFuture, ClusterLimitSettings, SpendSource, StoreError, node::ClusterLimits,
            node::LimitFlusher, postgres::PostgresLimitStore,
        },
    },
    config::{Config, CustomProviderConfig, ProviderEnablement, Secret, StorageBackend},
    control::{
        AdminKeys, Control,
        rows::{self, Stored},
        snapshot::{Live, Snapshot, seed},
    },
    limits::admission::{LedgerKind, SpendQuery},
    metering::sink::{FileSettings, UsageSink, UsageWriter},
    observability::{metrics::Metrics, tracing::Tracing},
    plugins,
    providers::{
        Adapter, Endpoint, anthropic::Anthropic, capabilities::Provider, openai::OpenAi,
        registry::Registry,
    },
    routes::{self, Inference, InferenceSettings, Readiness},
    routing::breaker::BreakerSettings,
    shutdown,
    storage::{self, Storage, postgres, retention::RetentionTask, usage::DatabaseWriter},
    transport::{Transport, TransportSettings},
    webhooks::Webhooks,
};

const SECONDS_PER_DAY: u64 = 86_400;

pub(crate) async fn run(config: Config, traces: Option<Tracing>) -> Result<()> {
    config.check_serve()?;
    let registry = config.provider_registry();
    let metrics = Arc::new(Metrics::new(registry.iter()));
    let storage = open_storage(&config, &metrics).await?;
    let node = match &storage {
        Some(storage) if storage.kind() == StorageBackend::Postgres => {
            Some(register_node(&config, storage).await?)
        }
        _ => None,
    };
    let (cluster_limits, flusher) = match (&node, &storage) {
        (Some(node), Some(storage)) => {
            let (limits, flusher) = start_cluster_limits(&config, node, storage, &metrics).await?;
            (Some(limits), Some(flusher))
        }
        _ => (None, None),
    };
    let breaker = BreakerSettings {
        failure_threshold: config.routing.breaker_failure_threshold(),
        cooldown: config.routing.breaker_cooldown(),
    };
    let (snapshot, stored) = match &storage {
        Some(storage) => {
            let stored = load_catalog(storage, &registry).await?;
            check_admin_keys(&config, &stored.catalog)?;
            let snapshot =
                build_snapshot(&config, stored.catalog.clone(), breaker, cluster_limits)?;
            // Budgets and quotas continue from the usage stored for their
            // current periods.
            seed(storage, snapshot.limiter(), None, SystemTime::now())
                .await
                .with_context(|| {
                    format!(
                        "cannot read stored usage from the database at {}",
                        setting(storage)
                    )
                })?;
            (snapshot, Some(stored))
        }
        // Provider enablement still reads the TOML catalog, so it is copied.
        None => {
            check_admin_keys(&config, config.catalog())?;
            (
                build_snapshot(&config, config.catalog().clone(), breaker, None)?,
                None,
            )
        }
    };
    log_catalog(&snapshot);
    let (sink, writers) =
        configure_metering(&config, storage.as_ref(), snapshot.catalog(), &metrics)?;
    let webhooks = Webhooks::start(&config.webhooks, &metrics)?;
    let sink = match webhooks.usage_recorder() {
        Some(recorder) => sink.with_recorder(recorder),
        None => sink,
    };
    let retention = match (&storage, config.storage().usage_retention_days()) {
        (Some(storage), Some(days)) => {
            Some(storage.spawn_retention(Duration::from_secs(u64::from(days) * SECONDS_PER_DAY)))
        }
        _ => None,
    };

    // The snapshot changes while serving through the admin listener and,
    // with PostgreSQL, when other nodes change the catalog.
    let (live, control) = match (storage, stored) {
        (Some(storage), Some(stored))
            if !config.admin().keys().is_empty() || storage.kind() == StorageBackend::Postgres =>
        {
            let live = Live::swappable(snapshot);
            let control = Control::new(
                storage,
                live.clone(),
                stored,
                AdminKeys::new(config.admin().keys()),
                registry.clone(),
                |provider| config.enablement(provider),
                Arc::clone(&metrics),
            );
            let control = match webhooks.audit_publisher() {
                Some(publisher) => control.with_audit_publisher(publisher),
                None => control,
            };
            (live, Some(Arc::new(control)))
        }
        _ => (Live::fixed(snapshot), None),
    };
    let watcher = match (&control, &node) {
        (Some(control), Some(_)) => control.storage().postgres().map(|postgres| {
            CatalogWatcher::spawn(
                Arc::clone(control),
                control.storage().clone(),
                postgres.clone(),
                config.cluster().catalog_poll(),
            )
        }),
        _ => None,
    };
    let heartbeat = node
        .as_ref()
        .map(|node| node.spawn_heartbeat(Arc::clone(&metrics)));
    let plugins = plugins::load(
        &config.plugins,
        config.server.max_request_body_bytes,
        &metrics,
    )?;
    let cache = config
        .cache
        .enabled()
        .then(|| Arc::new(crate::cache::ResponseCache::new(config.cache.settings())));
    let inference = configure_inference(&config, live.clone(), sink, &metrics)?
        .map(|inference| inference.with_plugins(plugins).with_cache(cache));

    let server = &config.server;
    let mut reload_targets = Vec::new();
    let server_tls = if server.tls().is_enabled() {
        let (reloadable, rx) = tls::ReloadableTls::new(server.tls().clone(), "server")?;
        reload_targets.push(reloadable);
        Some(rx)
    } else {
        None
    };
    let admin_tls = if !config.admin().keys().is_empty() && config.admin().tls().is_enabled() {
        let (reloadable, rx) = tls::ReloadableTls::new(config.admin().tls().clone(), "admin")?;
        reload_targets.push(reloadable);
        Some(rx)
    } else {
        None
    };
    let shutdown = shutdown::signal().context("cannot register shutdown signal handlers")?;
    let address = server.address();
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("cannot bind HTTP listener to {address}"))?;
    let connections = ConnectionSettings::new(server);
    // With a cluster, a node whose heartbeats fail is drained.
    let readiness = match &node {
        Some(node) => {
            let node = node.clone();
            Readiness::default().with_check(move || node.is_live())
        }
        None => Readiness::default(),
    };
    let app = routes::router(
        readiness.clone(),
        server.max_request_body_bytes,
        inference,
        &metrics,
    );
    tracing::info!(
        %address,
        tls = server_tls.is_some(),
        mtls = server.tls().client_ca_path().is_some(),
        "HTTP listener bound"
    );

    let (stop_admin, admin_stopped) = watch::channel(false);
    let _tls_reloader = tls::spawn_sighup_reloader(reload_targets, admin_stopped.clone());
    // Admin keys start the admin listener, with or without storage.
    let admin = if config.admin().keys().is_empty() {
        None
    } else {
        let address = config.admin().address();
        let listener = TcpListener::bind(address)
            .await
            .with_context(|| format!("cannot bind admin listener to {address}"))?;
        tracing::info!(
            %address,
            storage = control.is_some(),
            tls = admin_tls.is_some(),
            mtls = config.admin().tls().client_ca_path().is_some(),
            "Admin listener bound"
        );
        let router = admin::router(admin::Admin {
            keys: AdminKeys::new(config.admin().keys()),
            control,
            cluster: node.clone(),
            live,
            metrics: Arc::clone(&metrics),
            metrics_public: config.admin().metrics_public(),
            providers: enabled_providers(&config),
            custom_providers: config
                .custom_providers()
                .map(|(provider, _)| {
                    let enabled = config.enablement(provider) == ProviderEnablement::Enabled;
                    (provider, enabled)
                })
                .collect(),
        });
        Some(tokio::spawn(serve_admin(
            TcpAcceptor::new(listener),
            router,
            connections,
            admin_tls,
            admin_stopped,
            server.shutdown_timeout(),
        )))
    };
    if traces.is_some() {
        tracing::info!(
            sample_ratio = config.telemetry.sample_ratio(),
            "Trace export configured"
        );
    }

    // One signal stops both listeners; readiness covers inference only.
    let signal = async {
        let result = shutdown.await;
        stop_admin.send_replace(true);
        result
    };
    let result = serve_with_tls(
        TcpAcceptor::new(listener),
        app,
        connections,
        server_tls,
        readiness,
        signal,
        server.shutdown_timeout(),
    )
    .await;
    stop_admin.send_replace(true);
    // Writers drain within the grace period that began with the shutdown
    // signal, after the HTTP servers have finished or given up.
    let deadline = match &result {
        Ok(Some(deadline)) => *deadline,
        _ => Instant::now() + server.shutdown_timeout(),
    };
    if let Some(admin) = admin {
        match timeout_at(deadline, admin).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => tracing::warn!(error = %error, "Admin server failed"),
            Ok(Err(_)) => tracing::warn!("Admin server failed"),
            Err(_) => tracing::warn!("Admin shutdown deadline reached"),
        }
    }
    if let Some(watcher) = watcher {
        watcher.stop(deadline).await;
    }
    // No more usage or audit events arrive once both servers and the catalog
    // watcher have stopped.
    tokio::join!(
        writers.shutdown(retention, deadline),
        webhooks.shutdown(deadline)
    );
    // Settled spend and holds are written, and this node's leases and holds
    // released, before the node leaves the registry.
    if let Some(flusher) = flusher {
        match timeout_at(deadline, flusher.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => tracing::warn!("Cluster limits final flush failed"),
            Err(_) => tracing::warn!("Cluster limits flush deadline reached"),
        }
    }
    if let Some(heartbeat) = heartbeat {
        heartbeat.shutdown(deadline).await;
    }
    if let Some(traces) = traces {
        traces.shutdown(deadline).await;
    }
    result.map(drop).context("HTTP server failed")
}

/// The setting that names the database, for errors: never the path or URL.
fn setting(storage: &Storage) -> &'static str {
    match storage.kind() {
        StorageBackend::Sqlite => "storage.sqlite_path",
        StorageBackend::Postgres => crate::config::POSTGRES_URL_ENV,
    }
}

/// Opens and migrates the database when storage is configured.
pub(crate) async fn open_storage(
    config: &Config,
    metrics: &Arc<Metrics>,
) -> Result<Option<Storage>> {
    let settings = storage::Settings {
        usage_queue_capacity: config.storage().usage_queue_capacity(),
        ..storage::Settings::default()
    };
    let storage = match config.storage().backend() {
        None => return Ok(None),
        Some(StorageBackend::Sqlite) => {
            let Some(path) = config.storage().sqlite_path() else {
                return Ok(None);
            };
            let path = path.to_owned();
            // The error names the setting rather than the path.
            tokio::task::spawn_blocking(move || Storage::open(&path, settings))
                .await
                .context("cannot open the database at storage.sqlite_path")?
                .context("cannot open the database at storage.sqlite_path")?
        }
        Some(StorageBackend::Postgres) => {
            let Some(url) = config.storage().postgres_url() else {
                return Ok(None);
            };
            // The error names the variable rather than the URL or host.
            Storage::connect(postgres::Settings {
                url: url.clone(),
                tls: config.storage().postgres_tls(),
                pool_size: config.storage().postgres_pool_size(),
                connect_timeout: config.storage().postgres_connect_timeout(),
                storage: settings,
                search_path: None,
            })
            .await
            .context("cannot connect to the database at NARADA_STORAGE_POSTGRES_URL")?
        }
    };
    let storage = storage.with_metrics(Arc::clone(metrics));
    tracing::info!(
        backend = match storage.kind() {
            StorageBackend::Sqlite => "sqlite",
            StorageBackend::Postgres => "postgres",
        },
        schema_version = storage.schema_version(),
        "Storage opened"
    );
    Ok(Some(storage))
}

/// Registers this node in the cluster and sends its first heartbeat.
async fn register_node(config: &Config, storage: &Storage) -> Result<Node> {
    let cluster = config.cluster();
    let node = Node::register(
        storage,
        NodeSettings {
            node_id: cluster.node_id().map(str::to_owned),
            heartbeat: cluster.heartbeat(),
            node_ttl: cluster.node_ttl(),
        },
    )
    .await
    .context("cannot join the cluster")?;
    tracing::info!(node_id = node.node_id(), "Cluster node registered");
    Ok(node)
}

/// Reads and validates the stored catalog, whose deployments and prices
/// name providers of `registry`.
async fn load_catalog(storage: &Storage, registry: &Registry) -> Result<Stored> {
    let loaded = storage.load_catalog().await.with_context(|| {
        format!(
            "cannot read the catalog from the database at {}",
            setting(storage)
        )
    })?;
    let mut stored = rows::load(loaded.rows, registry)?;
    stored.version = loaded.version;
    let catalog = &stored.catalog;
    tracing::info!(
        organizations = catalog.organizations().len(),
        teams = catalog.team_count(),
        keys = catalog.keys().count(),
        models = catalog.models().len(),
        pricing_entries = catalog.pricing().len(),
        catalog_version = stored.version,
        "Catalog loaded"
    );
    Ok(stored)
}

/// Admin keys must never authenticate as gateway keys, nor the reverse.
fn check_admin_keys(config: &Config, catalog: &Catalog) -> Result<()> {
    let admin_keys = AdminKeys::new(config.admin().keys());
    if catalog
        .keys()
        .any(|(_, _, key)| admin_keys.contains(key.digest()))
    {
        bail!("invalid admin.keys; an admin key sha256 equals a stored virtual key sha256");
    }
    if config
        .gateway
        .api_keys
        .iter()
        .any(|key| admin_keys.contains(&keys::digest(key.expose().as_bytes())))
    {
        bail!("invalid admin.keys; an admin key must differ from every gateway API key");
    }
    Ok(())
}

/// Builds the first snapshot, after checking that every alias names an
/// enabled provider.
fn build_snapshot(
    config: &Config,
    catalog: Catalog,
    breaker: BreakerSettings,
    cluster: Option<ClusterLimits>,
) -> Result<Snapshot> {
    build::check_alias_providers(&catalog, |provider| config.enablement(provider))?;
    Ok(Snapshot::build_with(catalog, breaker, cluster)?)
}

/// Starts this node's share of the cluster-wide limits (Milestone 11,
/// sections 6 and 7), after the node registered.
async fn start_cluster_limits(
    config: &Config,
    node: &Node,
    storage: &Storage,
    metrics: &Arc<Metrics>,
) -> Result<(ClusterLimits, LimitFlusher)> {
    let cluster = config.cluster();
    let settings = ClusterLimitSettings {
        lease_fraction: cluster.lease_fraction(),
        flush_interval: cluster.flush_interval(),
        node_ttl: node.node_ttl(),
        heartbeat: cluster.heartbeat(),
    };
    let store = Arc::new(PostgresLimitStore::new(
        node.pool().clone(),
        node.node_id(),
        node.started_at(),
    ));
    let spend = Arc::new(StoredSpend(storage.clone()));
    let (limits, flusher) = ClusterLimits::start_with_liveness(
        store,
        spend,
        settings,
        Arc::clone(metrics),
        node.liveness(),
    )
    .await
    .with_context(|| {
        format!(
            "cannot start cluster limits with the database at {}",
            setting(storage)
        )
    })?;
    let reconcile = limits.clone();
    node.set_on_recover(Arc::new(move || {
        let reconcile = reconcile.clone();
        Box::pin(async move { reconcile.reconcile_leases().await.is_ok() })
    }));
    Ok((limits, flusher))
}

/// Seeds cluster ledgers from the usage stored for their periods.
struct StoredSpend(Storage);

impl SpendSource for StoredSpend {
    fn spend<'a>(
        &'a self,
        queries: &'a [SpendQuery],
    ) -> BoxFuture<'a, Result<Vec<u128>, StoreError>> {
        Box::pin(async move {
            let request = queries
                .iter()
                .map(|query| (query.scope.clone(), query.since.map(storage::millis)))
                .collect();
            let spends = self.0.spend(request).await.map_err(|_| StoreError::Spend)?;
            Ok(queries
                .iter()
                .zip(spends)
                .map(|(query, spend)| match query.kind {
                    LedgerKind::Budget => spend.cost,
                    LedgerKind::Quota => spend.tokens,
                })
                .collect())
        })
    }
}

fn log_catalog(snapshot: &Snapshot) {
    let catalog = snapshot.catalog();
    let store = snapshot.virtual_keys();
    if !store.is_empty() {
        tracing::info!(
            organizations = catalog.organizations().len(),
            teams = catalog.team_count(),
            keys = store.len(),
            inactive_keys = store.inactive_at(SystemTime::now()),
            "Virtual keys configured"
        );
    }
    let levels = build::limit_scopes(catalog)
        .iter()
        .filter(|(_, limits)| !limits.is_empty())
        .count();
    if levels > 0 {
        tracing::info!(levels, "Limits configured");
    }
}

/// The writers that drain at shutdown.
struct Writers {
    file: Option<UsageWriter>,
    database: Option<DatabaseWriter>,
}

impl Writers {
    /// Drains the database writer, stops retention, and drains the usage
    /// file, all by `deadline`.
    async fn shutdown(self, retention: Option<RetentionTask>, deadline: Instant) {
        if let Some(writer) = self.database {
            writer.shutdown(deadline).await;
        }
        if let Some(retention) = retention
            && timeout_at(deadline, retention.stop()).await.is_err()
        {
            tracing::warn!("Usage retention stop deadline reached");
        }
        if let Some(writer) = self.file {
            writer.shutdown(deadline).await;
        }
    }
}

/// Builds the usage sink: the log, the usage file if configured, and the
/// database with storage. Starts their writers.
fn configure_metering(
    config: &Config,
    storage: Option<&Storage>,
    catalog: &Catalog,
    metrics: &Arc<Metrics>,
) -> Result<(UsageSink, Writers)> {
    let metering = &config.metering;
    let (sink, file) = match metering.usage_log_path() {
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
    let sink = sink.with_metrics(Arc::clone(metrics));
    let (sink, database) = match storage {
        Some(storage) => {
            let (recorder, writer) = storage
                .spawn_usage_writer()
                .with_context(|| format!("cannot open the database at {}", setting(storage)))?;
            let recorder = recorder.with_metrics(Arc::clone(metrics));
            (sink.with_recorder(Arc::new(recorder)), Some(writer))
        }
        None => (sink, None),
    };
    tracing::info!(
        pricing_entries = catalog.pricing().len(),
        usage_file = file.is_some(),
        usage_database = database.is_some().then_some(true),
        "Metering configured"
    );
    Ok((sink, Writers { file, database }))
}

/// The providers whose settings enable them, built-ins first.
fn enabled_providers(config: &Config) -> Vec<Provider> {
    config
        .provider_registry()
        .iter()
        .filter(|provider| config.enablement(*provider) == ProviderEnablement::Enabled)
        .collect()
}

/// The adapter and transport of an enabled custom provider. Logs only the
/// name, dialect, and enablement: never the URL, credential, or headers.
fn configure_custom(
    config: &Config,
    provider: Provider,
    settings: &CustomProviderConfig,
) -> Result<Option<(Adapter, Transport)>> {
    let dialect = provider.dialect().name();
    if let ProviderEnablement::Disabled { missing_settings } = config.enablement(provider) {
        tracing::info!(
            provider = provider.name(),
            dialect,
            enabled = false,
            missing_settings,
            "Inference provider configured"
        );
        return Ok(None);
    }
    let adapter = Adapter::new(&Endpoint {
        provider,
        base_url: settings.base_url(),
        auth: settings.auth(),
        api_key: settings.api_key().map(Secret::expose),
        aws_credentials: settings.aws_credentials(),
        headers: settings.headers(),
    })
    .with_context(|| format!("cannot configure the {} provider", provider.name()))?;
    let transport = Transport::new(&TransportSettings {
        connect_timeout: settings.connect_timeout(),
        response_header_timeout: settings.response_header_timeout(),
        pool_idle_timeout: settings.pool_idle_timeout(),
        pool_max_idle_per_host: settings.pool_max_idle_per_host(),
    })
    .with_context(|| format!("cannot initialize {} upstream transport", provider.name()))?;
    tracing::info!(
        provider = provider.name(),
        dialect,
        enabled = true,
        "Inference provider configured"
    );
    Ok(Some((adapter, transport)))
}

fn configure_inference(
    config: &Config,
    live: Live,
    sink: UsageSink,
    metrics: &Arc<Metrics>,
) -> Result<Option<Inference>> {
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
            Provider::Anthropic => Adapter::Anthropic(
                Anthropic::new(base_url, key).context("cannot configure Anthropic adapter")?,
            ),
            _ => Adapter::OpenAi(
                OpenAi::new(base_url, key).context("cannot configure OpenAI adapter")?,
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
    for (provider, settings) in config.custom_providers() {
        if let Some(upstream) = configure_custom(config, provider, settings)? {
            providers.push(upstream);
        }
    }
    let static_keys = GatewayKeys::new(config.gateway.api_keys.iter().map(Secret::expose));
    Ok((!providers.is_empty()).then(|| {
        Inference::from_live(
            static_keys,
            providers,
            live,
            sink,
            InferenceSettings {
                default_max_tokens: config.translation.default_max_tokens(),
                max_attempts: config.routing.max_attempts(),
                default_output_tokens: config.limits.default_output_tokens(),
            },
            Arc::clone(metrics),
        )
    }))
}

/// Serves the admin router until `stop`, then drains within
/// `shutdown_timeout`.
async fn serve_admin(
    listener: TcpAcceptor,
    app: Router,
    connections: ConnectionSettings,
    tls: Option<watch::Receiver<tokio_rustls::TlsAcceptor>>,
    mut stop: watch::Receiver<bool>,
    shutdown_timeout: Duration,
) -> io::Result<()> {
    let mut graceful = stop.clone();
    let server = connection::serve_with_tls(listener, app, connections, tls, async move {
        let _ = graceful.wait_for(|stopped| *stopped).await;
    });
    let mut server = pin!(server);
    let stopped = async move {
        // The guard is not `Send`, so it is dropped here.
        stop.wait_for(|stopped| *stopped).await.map(drop)
    };
    tokio::select! {
        _ = stopped => shutdown::drain(server, shutdown_timeout).await,
        result = &mut server => result,
    }
}

/// Serves until the shutdown signal, then drains within `shutdown_timeout`.
/// Returns the end of that grace period when a signal started the shutdown.
#[cfg(test)]
async fn serve<L: Listener>(
    listener: L,
    app: Router,
    connections: ConnectionSettings,
    readiness: Readiness,
    shutdown_signal: impl Future<Output = io::Result<()>>,
    shutdown_timeout: Duration,
) -> io::Result<Option<Instant>>
where
    L::Addr: Clone + Send + Sync + 'static,
{
    serve_with_tls(
        listener,
        app,
        connections,
        None,
        readiness,
        shutdown_signal,
        shutdown_timeout,
    )
    .await
}

async fn serve_with_tls<L: Listener>(
    listener: L,
    app: Router,
    connections: ConnectionSettings,
    tls: Option<watch::Receiver<tokio_rustls::TlsAcceptor>>,
    readiness: Readiness,
    shutdown_signal: impl Future<Output = io::Result<()>>,
    shutdown_timeout: Duration,
) -> io::Result<Option<Instant>>
where
    L::Addr: Clone + Send + Sync + 'static,
{
    let (stop, stop_requested) = oneshot::channel();
    let graceful = async move {
        let _ = stop_requested.await;
    };
    let mut server = pin!(connection::serve_with_tls(
        listener,
        app,
        connections,
        tls,
        graceful
    ));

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

    const CONNECTIONS: ConnectionSettings = ConnectionSettings {
        header_read_timeout: Duration::from_secs(30),
        request_body_timeout: Duration::from_secs(60),
        max_connections: 16,
    };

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
            CONNECTIONS,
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
            CONNECTIONS,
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
                CONNECTIONS,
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
        let app = routes::router(readiness.clone(), 1024, None, &Arc::default());
        let (stop, signal) = oneshot::channel();
        let server = tokio::spawn(serve(
            listener,
            app,
            CONNECTIONS,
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
