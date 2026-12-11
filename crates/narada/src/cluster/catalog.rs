//! Catalog propagation between nodes.
//!
//! Every catalog change increments `catalog_state.version` and sends
//! `NOTIFY narada_catalog` with the new version in its transaction. Each
//! node listens on a dedicated connection and also polls the version every
//! `cluster.catalog_poll_seconds`; when the stored version differs from its
//! snapshot's, [`Control::reload`] reloads the catalog and swaps the
//! snapshot. A lost listener connection is re-established with bounded
//! exponential backoff (1 s to 30 s); polling covers the gap, and each
//! (re)connection also checks the version once.

use std::{future::poll_fn, sync::Arc, time::Duration};

use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, timeout_at},
};
use tokio_postgres::AsyncMessage;

use crate::{
    control::{Control, ControlError},
    observability::metrics::ReloadTrigger,
    storage::{
        Storage, StorageError,
        observe::Operation,
        postgres::{CATALOG_CHANNEL, Postgres},
    },
};

const MIN_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// The listener and poller tasks. Dropping it stops them.
pub(crate) struct CatalogWatcher {
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl CatalogWatcher {
    /// Starts listening for and polling catalog changes, applied through
    /// `control`.
    pub(crate) fn spawn(
        control: Arc<Control>,
        storage: Storage,
        postgres: Postgres,
        poll: Duration,
    ) -> Self {
        let (stop, stopped) = watch::channel(false);
        let poller = tokio::spawn(run_poller(Arc::clone(&control), poll, stopped.clone()));
        let listener = tokio::spawn(run_listener(control, storage, postgres, stopped));
        Self {
            stop,
            tasks: vec![poller, listener],
        }
    }

    /// Stops both tasks, waiting until `deadline` for a reload in progress.
    pub(crate) async fn stop(mut self, deadline: Instant) {
        self.stop.send_replace(true);
        for task in &mut self.tasks {
            if timeout_at(deadline, &mut *task).await.is_err() {
                task.abort();
            }
        }
    }
}

impl Drop for CatalogWatcher {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Logs reload failures that storage does not report itself.
fn reloaded(result: Result<bool, ControlError>) {
    match result {
        Ok(_) | Err(ControlError::Storage(_)) => {}
        Err(_) => tracing::warn!("Catalog reload failed"),
    }
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    // A dropped sender also stops the task.
    let _ = stop.wait_for(|stopped| *stopped).await;
}

async fn run_poller(control: Arc<Control>, poll: Duration, mut stop: watch::Receiver<bool>) {
    let mut interval = tokio::time::interval_at(Instant::now() + poll, poll);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = stopped(&mut stop) => return,
            _ = interval.tick() => {}
        }
        reloaded(control.reload(ReloadTrigger::Poll, None).await);
    }
}

async fn run_listener(
    control: Arc<Control>,
    storage: Storage,
    postgres: Postgres,
    mut stop: watch::Receiver<bool>,
) {
    let mut backoff = MIN_BACKOFF;
    loop {
        match listen(&control, &postgres, &mut stop).await {
            Ok(Session::Stopped) => return,
            // The connection served notifications before it was lost.
            Ok(Session::Lost) => backoff = MIN_BACKOFF,
            Err(error) => storage.report(Operation::CatalogListen, &error),
        }
        tokio::select! {
            biased;
            () = stopped(&mut stop) => return,
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// How a listening session ended.
enum Session {
    Stopped,
    Lost,
}

/// Connects, listens, and applies notifications until the connection is
/// lost or the watcher stops.
async fn listen(
    control: &Control,
    postgres: &Postgres,
    stop: &mut watch::Receiver<bool>,
) -> Result<Session, StorageError> {
    let (client, mut connection) = postgres.connect_dedicated().await?;
    // At most one pending notification: a reload reads the latest version,
    // so later ones can be coalesced.
    let (notify, mut notifications) = mpsc::channel(1);
    let driver = tokio::spawn(async move {
        while let Some(Ok(message)) = poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notification(notification) = message
                && notification.channel() == CATALOG_CHANNEL
            {
                notify
                    .try_send(notification.payload().parse::<i64>().ok())
                    .ok();
            }
        }
    });
    let session = async {
        client
            .batch_execute(&format!("LISTEN {CATALOG_CHANNEL}"))
            .await?;
        // Changes made while no listener was connected.
        reloaded(control.reload(ReloadTrigger::Poll, None).await);
        loop {
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(Session::Stopped),
                notification = notifications.recv() => match notification {
                    Some(version) => {
                        reloaded(control.reload(ReloadTrigger::Notify, version).await);
                    }
                    None => return Ok(Session::Lost),
                },
            }
        }
    };
    let result = session.await;
    driver.abort();
    drop(client);
    result
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{
        catalog::{EntityError, spec::OrganizationSpec},
        config::ProviderEnablement,
        control::{
            AdminKeys, AuditPublisher,
            rows::{self, Stored},
            snapshot::{Live, Snapshot},
        },
        observability::metrics::{Metrics, value},
        providers::registry::Registry,
        routing::breaker::BreakerSettings,
        storage::{Settings, audit::AuditEvent, testing::Schema},
    };

    /// A node's management service on `schema`, as the server builds it.
    async fn node(schema: &Schema) -> (Arc<Control>, Live, Arc<Metrics>) {
        let storage = schema.open(Settings::default()).await;
        let loaded = storage.load_catalog().await.unwrap();
        let mut stored: Stored = rows::load(loaded.rows, &Registry::default()).unwrap();
        stored.version = loaded.version;
        let breaker = BreakerSettings {
            failure_threshold: 1,
            cooldown: Duration::from_secs(60),
        };
        let live = Live::swappable(Snapshot::build(stored.catalog.clone(), breaker).unwrap());
        let metrics = Arc::new(Metrics::default());
        let control = Arc::new(Control::new(
            storage,
            live.clone(),
            stored,
            AdminKeys::from_tokens(&[]),
            Registry::default(),
            |_| ProviderEnablement::Enabled,
            Arc::clone(&metrics),
        ));
        (control, live, metrics)
    }

    /// Collects the actions of published audit events.
    #[derive(Default)]
    struct Published(std::sync::Mutex<Vec<String>>);

    impl AuditPublisher for Published {
        fn publish(&self, event: &AuditEvent) {
            self.0
                .lock()
                .unwrap()
                .push(format!("{}:{}", event.action, event.target_id));
        }
    }

    /// A node like [`node`] whose committed changes are published to the
    /// returned collector.
    async fn publishing_node(schema: &Schema) -> (Arc<Control>, Live, Arc<Published>) {
        let (control, live, _) = node(schema).await;
        let published = Arc::new(Published::default());
        let control = Arc::into_inner(control)
            .unwrap()
            .with_audit_publisher(Arc::clone(&published) as Arc<dyn AuditPublisher>);
        (Arc::new(control), live, published)
    }

    fn organization(id: &str) -> OrganizationSpec {
        serde_json::from_value(serde_json::json!({"id": id})).unwrap()
    }

    fn ids(live: &Live) -> Vec<String> {
        live.load()
            .catalog()
            .organizations()
            .iter()
            .map(|organization| organization.id().to_owned())
            .collect()
    }

    fn reloads(metrics: &Metrics, trigger: &str) -> String {
        value(
            &metrics.render(|_| 0),
            &format!("narada_catalog_reloads_total{{trigger=\"{trigger}\"}}"),
        )
        .unwrap()
    }

    async fn eventually(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn changes_propagate_by_notification() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let (a, _, _) = node(&schema).await;
        let (b, b_live, b_metrics) = node(&schema).await;
        // Polling is too slow to matter here.
        let watcher = CatalogWatcher::spawn(
            Arc::clone(&b),
            b.storage().clone(),
            b.storage().postgres().unwrap().clone(),
            Duration::from_secs(3_600),
        );
        // The listener is up once its first check has run; a change before
        // then is caught by that check instead, which is also correct.
        tokio::time::sleep(Duration::from_millis(300)).await;
        a.create_organization(Arc::from("ops"), organization("acme"))
            .await
            .unwrap();
        eventually(|| ids(&b_live) == ["acme"]).await;
        assert_eq!(b.view().version(), Some(1));
        assert_eq!(reloads(&b_metrics, "notify"), "1");
        // A node's own change does not reload it.
        b.create_organization(Arc::from("ops"), organization("beta"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(reloads(&b_metrics, "notify"), "1");
        watcher.stop(Instant::now() + Duration::from_secs(5)).await;
    }

    #[tokio::test]
    async fn changes_propagate_by_polling() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let (a, _, _) = node(&schema).await;
        let (b, b_live, b_metrics) = node(&schema).await;
        let (stop, stopped) = watch::channel(false);
        let poller = tokio::spawn(run_poller(
            Arc::clone(&b),
            Duration::from_millis(100),
            stopped,
        ));
        a.create_organization(Arc::from("ops"), organization("acme"))
            .await
            .unwrap();
        eventually(|| ids(&b_live) == ["acme"]).await;
        assert_eq!(reloads(&b_metrics, "poll"), "1");
        // Unchanged versions reload nothing.
        assert!(!b.reload(ReloadTrigger::Poll, None).await.unwrap());
        assert!(!b.reload(ReloadTrigger::Notify, Some(1)).await.unwrap());
        stop.send_replace(true);
        poller.await.unwrap();
    }

    #[tokio::test]
    async fn stale_changes_reload_revalidate_and_retry() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let (a, a_live, _) = node(&schema).await;
        let (b, b_live, _) = node(&schema).await;
        a.create_organization(Arc::from("ops"), organization("acme"))
            .await
            .unwrap();
        // b still has version 0: its change reloads, then commits.
        b.create_organization(Arc::from("ops"), organization("beta"))
            .await
            .unwrap();
        assert_eq!(ids(&b_live), ["acme", "beta"]);
        assert_eq!(b.view().version(), Some(2));
        // A change that conflicts with the reloaded catalog is refused as
        // an ordinary conflict, and a's catalog catches up.
        let error = a
            .create_organization(Arc::from("ops"), organization("beta"))
            .await
            .err()
            .unwrap();
        assert!(matches!(
            error,
            ControlError::Entity(EntityError::Conflict(_))
        ));
        assert_eq!(ids(&a_live), ["acme", "beta"]);
        // Both stored the rows once, with one audit row each.
        let audit = a.storage().audit_page(500, None).await.unwrap();
        assert_eq!(audit.len(), 2);
    }

    #[tokio::test]
    async fn only_the_changing_node_publishes_audit_events() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let (a, a_live, a_published) = publishing_node(&schema).await;
        let (b, b_live, b_published) = publishing_node(&schema).await;
        a.create_organization(Arc::from("ops"), organization("acme"))
            .await
            .unwrap();
        // b is stale: it reloads a's change, retries, and publishes only its
        // own committed change, once.
        b.create_organization(Arc::from("ops"), organization("beta"))
            .await
            .unwrap();
        assert_eq!(ids(&b_live), ["acme", "beta"]);
        // a reloads b's change without publishing it.
        assert!(a.reload(ReloadTrigger::Poll, None).await.unwrap());
        assert_eq!(ids(&a_live), ["acme", "beta"]);
        assert_eq!(*a_published.0.lock().unwrap(), ["organization.create:acme"]);
        assert_eq!(*b_published.0.lock().unwrap(), ["organization.create:beta"]);
    }

    #[tokio::test]
    async fn concurrent_changes_on_several_nodes_all_commit_or_conflict() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let mut nodes = Vec::new();
        for _ in 0..3 {
            nodes.push(node(&schema).await);
        }
        let mut tasks = Vec::new();
        for (index, (control, _, _)) in nodes.iter().enumerate() {
            for change in 0..5 {
                let control = Arc::clone(control);
                tasks.push(tokio::spawn(async move {
                    control
                        .create_organization(
                            Arc::from("ops"),
                            organization(&format!("n{index}-{change}")),
                        )
                        .await
                        .map(drop)
                }));
            }
        }
        let mut committed = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(()) => committed += 1,
                Err(ControlError::CatalogConflict) => {}
                Err(error) => panic!("unexpected {error:?}"),
            }
        }
        let storage = nodes[0].0.storage();
        let stored = storage.load_catalog().await.unwrap();
        assert_eq!(stored.rows.organizations.len(), committed);
        assert_eq!(stored.version, Some(i64::try_from(committed).unwrap()));
        for (control, live, _) in &nodes {
            control.reload(ReloadTrigger::Poll, None).await.unwrap();
            assert_eq!(live.load().catalog().organizations().len(), committed);
        }
    }
}
