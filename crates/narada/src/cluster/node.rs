//! The node registry: each node registers in `cluster_nodes` at startup,
//! heartbeats every `cluster.heartbeat_seconds`, and deletes its row on
//! graceful shutdown.
//!
//! Heartbeats set `heartbeat_at = now()` on the database clock. A node is
//! live while `heartbeat_at > now() - make_interval(secs => ttl)`; other
//! nodes may then ignore and delete its leases and holds. A node whose own
//! last successful heartbeat is older than the TTL reports itself not ready
//! ([`Node::is_live`]), so load balancers drain it while the database is
//! unreachable.
//!
//! [`Node`] is the handle the cluster limit store builds on: it carries the
//! shared pool, this node's id, and the TTL.

use std::{
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use deadpool_postgres::Pool;
use thiserror::Error;
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, timeout, timeout_at},
};

use crate::{
    cluster::limits::{BoxFuture, LivenessCheck, LivenessState},
    observability::metrics::Metrics,
    storage::{Storage, StorageError, observe::Operation, postgres::Postgres},
};

/// Called on heartbeat recovery before restoring readiness; returns `true`
/// when recovery reconciliation succeeded.
pub(crate) type RecoveryHook = Arc<dyn Fn() -> BoxFuture<'static, bool> + Send + Sync>;

/// The most live nodes listed in the status endpoint.
const MAX_LISTED_NODES: i64 = 1_024;

/// Node settings, already validated by configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeSettings {
    /// The configured id; `None` generates `node-` and 12 random hex digits.
    pub(crate) node_id: Option<String>,
    pub(crate) heartbeat: Duration,
    pub(crate) node_ttl: Duration,
}

/// Why a node could not join the cluster.
#[derive(Debug, Error)]
pub(crate) enum ClusterError {
    #[error("cluster.node_id is in use by another live node")]
    InUse,
    #[error("cannot generate a node id: the OS random source failed")]
    Random,
    #[error("cannot register the node")]
    Storage(#[from] StorageError),
}

/// A live node as the last heartbeat saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeStatus {
    pub(crate) node_id: String,
    pub(crate) version: String,
    /// Seconds since its last heartbeat, on the database clock.
    pub(crate) heartbeat_age_seconds: u64,
}

/// This node's registration. Cheap to clone; clones share state.
#[derive(Clone)]
pub(crate) struct Node {
    inner: Arc<Inner>,
}

struct Inner {
    storage: Storage,
    postgres: Postgres,
    node_id: String,
    heartbeat: Duration,
    node_ttl: Duration,
    /// The registration's `started_at`, which identifies this process's
    /// row (a later process may reuse the id once this one is dead).
    started_at: SystemTime,
    last_success: Mutex<Instant>,
    /// Incremented whenever the node recovers after a TTL lapse or row reclaim.
    liveness_epoch: AtomicU64,
    on_recover: Mutex<Option<RecoveryHook>>,
    seen: Mutex<Seen>,
}

/// The live nodes read by the last successful heartbeat.
struct Seen {
    at: Instant,
    nodes: Vec<NodeStatus>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A random node id: `node-` and 12 lowercase hex digits.
pub(crate) fn generate_node_id() -> Result<String, ClusterError> {
    let mut bytes = [0; 6];
    getrandom::fill(&mut bytes).map_err(|_| ClusterError::Random)?;
    Ok(format!(
        "node-{}",
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

impl Node {
    /// Registers this node. A row with the same id is taken over only if
    /// its node is dead, in one statement, so two live nodes never share an
    /// id.
    ///
    /// # Errors
    /// [`ClusterError::InUse`] when a live node has the id, or a storage
    /// error.
    pub(crate) async fn register(
        storage: &Storage,
        settings: NodeSettings,
    ) -> Result<Self, ClusterError> {
        let postgres = storage
            .postgres()
            .ok_or(ClusterError::Storage(StorageError::Invalid))?
            .clone();
        let node_id = match settings.node_id {
            Some(id) => id,
            None => generate_node_id()?,
        };
        let started_at = match claim(&postgres, &node_id, settings.node_ttl).await {
            Ok(Some(started_at)) => started_at,
            Ok(None) => return Err(ClusterError::InUse),
            Err(error) => {
                storage.report(Operation::Heartbeat, &error);
                return Err(error.into());
            }
        };
        let node = Self {
            inner: Arc::new(Inner {
                storage: storage.clone(),
                postgres,
                node_id,
                heartbeat: settings.heartbeat,
                node_ttl: settings.node_ttl,
                started_at,
                last_success: Mutex::new(Instant::now()),
                liveness_epoch: AtomicU64::new(1),
                on_recover: Mutex::new(None),
                seen: Mutex::new(Seen {
                    at: Instant::now(),
                    nodes: Vec::new(),
                }),
            }),
        };
        Ok(node)
    }

    /// The shared pool; every wait for a connection is bounded.
    pub(crate) fn pool(&self) -> &Pool {
        self.inner.postgres.pool()
    }

    pub(crate) fn node_id(&self) -> &str {
        &self.inner.node_id
    }

    /// The registration timestamp that fences this process's mutations in
    /// PostgreSQL against later processes reusing `node_id`.
    pub(crate) fn started_at(&self) -> SystemTime {
        self.inner.started_at
    }

    /// How long a node stays live after its last heartbeat.
    pub(crate) fn node_ttl(&self) -> Duration {
        self.inner.node_ttl
    }

    /// Whether this node's last successful heartbeat is within the TTL.
    pub(crate) fn is_live(&self) -> bool {
        lock(&self.inner.last_success).elapsed() < self.inner.node_ttl
    }

    /// A shared view of this node's liveness and recovery epoch.
    pub(crate) fn liveness(&self) -> LivenessCheck {
        let node = self.clone();
        Arc::new(move || LivenessState {
            live: node.is_live(),
            epoch: node.inner.liveness_epoch.load(Ordering::Acquire),
        })
    }

    /// Registers a hook that must succeed after a TTL lapse or row reclaim
    /// before [`Node::is_live`] becomes `true` again.
    pub(crate) fn set_on_recover(&self, hook: RecoveryHook) {
        *lock(&self.inner.on_recover) = Some(hook);
    }

    /// The live nodes seen by the last successful heartbeat, with ages
    /// advanced to now.
    pub(crate) fn live_nodes(&self) -> Vec<NodeStatus> {
        let seen = lock(&self.inner.seen);
        let elapsed = seen.at.elapsed().as_secs();
        seen.nodes
            .iter()
            .map(|node| NodeStatus {
                heartbeat_age_seconds: node.heartbeat_age_seconds.saturating_add(elapsed),
                ..node.clone()
            })
            .collect()
    }

    /// Sends one heartbeat and reads the live nodes. If this node's row is
    /// gone (another node deleted it as dead), it registers again unless a
    /// live node took the id.
    ///
    /// # Errors
    /// [`StorageError::Conflict`] when another live node holds the id, or a
    /// storage error.
    pub(crate) async fn beat(&self, metrics: Option<&Metrics>) -> Result<(), StorageError> {
        let inner = &self.inner;
        let beat_started = Instant::now();
        let lapsed = lock(&inner.last_success).elapsed() >= inner.node_ttl;
        let client = inner.postgres.client().await?;
        let updated = client
            .execute(
                "UPDATE cluster_nodes SET heartbeat_at = now() \
                 WHERE node_id = $1 AND started_at = $2",
                &[&inner.node_id, &inner.started_at],
            )
            .await?;
        let reclaimed = updated == 0;
        if reclaimed {
            let reclaimed = client
                .execute(
                    "INSERT INTO cluster_nodes (node_id, version, started_at, heartbeat_at) \
                     VALUES ($1, $2, $3, now()) \
                     ON CONFLICT (node_id) DO UPDATE SET version = excluded.version, \
                     started_at = excluded.started_at, heartbeat_at = excluded.heartbeat_at \
                     WHERE cluster_nodes.heartbeat_at <= now() - make_interval(secs => $4)",
                    &[
                        &inner.node_id,
                        &env!("CARGO_PKG_VERSION"),
                        &inner.started_at,
                        &inner.node_ttl.as_secs_f64(),
                    ],
                )
                .await?;
            if reclaimed == 0 {
                return Err(StorageError::Conflict);
            }
        }
        let rows = client
            .query(
                "SELECT node_id, version, \
                 greatest(floor(extract(epoch FROM now() - heartbeat_at)), 0)::int8 \
                 FROM cluster_nodes \
                 WHERE heartbeat_at > now() - make_interval(secs => $1) \
                 ORDER BY node_id COLLATE \"C\" LIMIT $2",
                &[&inner.node_ttl.as_secs_f64(), &MAX_LISTED_NODES],
            )
            .await?;
        let nodes = rows
            .iter()
            .map(|row| {
                let age: i64 = row.try_get(2)?;
                Ok(NodeStatus {
                    node_id: row.try_get(0)?,
                    version: row.try_get(1)?,
                    heartbeat_age_seconds: u64::try_from(age).unwrap_or(0),
                })
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        if lapsed || reclaimed {
            inner.liveness_epoch.fetch_add(1, Ordering::AcqRel);
            let hook = lock(&inner.on_recover).clone();
            if let Some(hook) = hook
                && !hook().await
            {
                return Err(StorageError::Unavailable(None));
            }
        }
        *lock(&inner.last_success) = beat_started;
        if let Some(metrics) = metrics {
            metrics.set_cluster_nodes(u64::try_from(nodes.len()).unwrap_or(u64::MAX));
        }
        *lock(&inner.seen) = Seen {
            at: Instant::now(),
            nodes,
        };
        Ok(())
    }

    /// Spawns the heartbeat task: one beat every `heartbeat`, each bounded
    /// by the interval.
    pub(crate) fn spawn_heartbeat(&self, metrics: Arc<Metrics>) -> Heartbeat {
        let (stop, mut stopped) = oneshot::channel();
        let node = self.clone();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(node.inner.heartbeat);
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return,
                    _ = interval.tick() => {}
                }
                let result = timeout(node.inner.heartbeat, node.beat(Some(&metrics)))
                    .await
                    .unwrap_or(Err(StorageError::Unavailable(None)));
                match result {
                    Ok(()) => {}
                    Err(StorageError::Conflict) => {
                        tracing::warn!("cluster.node_id is in use by another live node");
                    }
                    Err(error) => node.inner.storage.report(Operation::Heartbeat, &error),
                }
            }
        });
        Heartbeat {
            stop: Some(stop),
            task,
            node: self.clone(),
        }
    }
}

/// Inserts the row for `node_id`, or takes over a dead node's row, and
/// returns its `started_at`; `None` when a live node has the id.
async fn claim(
    postgres: &Postgres,
    node_id: &str,
    node_ttl: Duration,
) -> Result<Option<SystemTime>, StorageError> {
    let row = postgres
        .client()
        .await?
        .query_opt(
            "INSERT INTO cluster_nodes (node_id, version, started_at, heartbeat_at) \
             VALUES ($1, $2, now(), now()) \
             ON CONFLICT (node_id) DO UPDATE SET version = excluded.version, \
             started_at = excluded.started_at, heartbeat_at = excluded.heartbeat_at \
             WHERE cluster_nodes.heartbeat_at <= now() - make_interval(secs => $3) \
             RETURNING started_at",
            &[
                &node_id,
                &env!("CARGO_PKG_VERSION"),
                &node_ttl.as_secs_f64(),
            ],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Owns the heartbeat task. Dropping it stops the task without deleting
/// the row (it then expires with the TTL).
pub(crate) struct Heartbeat {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    node: Node,
}

impl Heartbeat {
    /// Stops heartbeating and deletes this node's row, by `deadline`.
    pub(crate) async fn shutdown(mut self, deadline: Instant) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        if timeout_at(deadline, &mut self.task).await.is_err() {
            self.task.abort();
        }
        let inner = &self.node.inner;
        let delete = async {
            inner
                .postgres
                .client()
                .await?
                .execute(
                    "DELETE FROM cluster_nodes WHERE node_id = $1 AND started_at = $2",
                    &[&inner.node_id, &inner.started_at],
                )
                .await?;
            Ok::<_, StorageError>(())
        };
        match timeout_at(deadline, delete).await {
            Ok(Ok(())) => tracing::info!("Cluster node deregistered"),
            Ok(Err(error)) => {
                inner.storage.report(Operation::Heartbeat, &error);
                tracing::warn!("Cluster node deregistration failed");
            }
            Err(_) => tracing::warn!("Cluster node deregistration deadline reached"),
        }
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Settings, testing::Schema};

    fn settings(id: &str, ttl: u64) -> NodeSettings {
        NodeSettings {
            node_id: Some(id.to_owned()),
            heartbeat: Duration::from_secs(1),
            node_ttl: Duration::from_secs(ttl),
        }
    }

    #[test]
    fn generated_ids_are_valid_node_ids() {
        let id = generate_node_id().unwrap();
        assert_eq!(id.len(), 17);
        assert!(id.starts_with("node-"));
        assert!(
            id[5..]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        assert_ne!(id, generate_node_id().unwrap());
    }

    #[tokio::test]
    async fn live_ids_are_refused_and_dead_ones_taken_over() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let storage = schema.open(Settings::default()).await;
        let first = Node::register(&storage, settings("alpha", 60))
            .await
            .unwrap();
        assert_eq!(first.node_id(), "alpha");
        assert!(first.is_live());
        assert!(matches!(
            Node::register(&storage, settings("alpha", 60)).await,
            Err(ClusterError::InUse)
        ));
        let second = Node::register(&storage, settings("beta", 60))
            .await
            .unwrap();
        second.beat(None).await.unwrap();
        let ids: Vec<_> = second
            .live_nodes()
            .into_iter()
            .map(|node| node.node_id)
            .collect();
        assert_eq!(ids, ["alpha", "beta"]);

        // An expired heartbeat makes the id free again; the old process then
        // learns that it lost the id.
        let client = storage.postgres().unwrap().client().await.unwrap();
        client
            .execute(
                "UPDATE cluster_nodes SET heartbeat_at = now() - interval '2 minutes' \
                 WHERE node_id = 'alpha'",
                &[],
            )
            .await
            .unwrap();
        second.beat(None).await.unwrap();
        assert_eq!(second.live_nodes().len(), 1);
        let replacement = Node::register(&storage, settings("alpha", 60))
            .await
            .unwrap();
        assert!(matches!(
            first.beat(None).await,
            Err(StorageError::Conflict)
        ));
        replacement.beat(None).await.unwrap();

        // A graceful shutdown deletes only this process's row.
        let metrics = Arc::new(Metrics::default());
        let heartbeat = first.spawn_heartbeat(Arc::clone(&metrics));
        heartbeat
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await;
        let rows: i64 = client
            .query_one("SELECT count(*) FROM cluster_nodes", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(rows, 2);
        replacement
            .spawn_heartbeat(metrics)
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await;
        let ids: Vec<String> = client
            .query("SELECT node_id FROM cluster_nodes", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(ids, ["beta"]);
    }

    #[tokio::test]
    async fn a_deleted_row_is_registered_again() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let storage = schema.open(Settings::default()).await;
        let node = Node::register(&storage, settings("gamma", 60))
            .await
            .unwrap();
        let client = storage.postgres().unwrap().client().await.unwrap();
        client
            .execute("DELETE FROM cluster_nodes", &[])
            .await
            .unwrap();
        node.beat(None).await.unwrap();
        assert_eq!(node.live_nodes().len(), 1);
    }

    #[tokio::test]
    async fn readiness_lapses_while_heartbeats_fail_and_returns_after() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let storage = schema.open(Settings::default()).await;
        let metrics = Arc::new(Metrics::default());
        let storage = storage.with_metrics(Arc::clone(&metrics));
        let node = Node::register(
            &storage,
            NodeSettings {
                node_id: Some("delta".to_owned()),
                heartbeat: Duration::from_millis(250),
                node_ttl: Duration::from_millis(750),
            },
        )
        .await
        .unwrap();
        let heartbeat = node.spawn_heartbeat(Arc::clone(&metrics));
        let cluster_nodes =
            || crate::observability::metrics::value(&metrics.render(|_| 0), "narada_cluster_nodes");
        tokio::time::timeout(Duration::from_secs(5), async {
            while cluster_nodes().as_deref() != Some("1") {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert!(node.is_live());

        // Heartbeats fail while the table is gone (as while the database is
        // unreachable); the node stops being ready after its TTL.
        let client = storage.postgres().unwrap().client().await.unwrap();
        client
            .batch_execute("ALTER TABLE cluster_nodes RENAME TO cluster_nodes_away")
            .await
            .unwrap();
        let heartbeat_errors = || {
            crate::observability::metrics::value(
                &metrics.render(|_| 0),
                r#"narada_storage_errors_total{backend="postgres",operation="heartbeat"}"#,
            )
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while node.is_live() || matches!(heartbeat_errors().as_deref(), None | Some("0")) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert!(!node.is_live());
        assert_ne!(heartbeat_errors().unwrap(), "0");

        client
            .batch_execute("ALTER TABLE cluster_nodes_away RENAME TO cluster_nodes")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !node.is_live() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        heartbeat
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await;
    }
}
