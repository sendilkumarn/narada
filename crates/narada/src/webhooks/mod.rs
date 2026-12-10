//! Signed, batched usage and audit webhooks (Milestone 12, section 7).
//!
//! Each configured webhook owns a bounded queue and one worker task.
//! Producers only offer events to the queues and never wait: usage events
//! arrive through [`UsageRecorder`] (the usage sink's fan-out) and audit
//! events through [`AuditPublisher`] after the control service commits a
//! change. A full queue drops the event, counts it, and logs a rate-limited
//! warning. The worker batches events of one type, by size or after
//! `flush_millis`, and delivers one batch at a time, so order is preserved.
//! Deliveries are signed with HMAC-SHA256 and retried with backoff; see
//! [`delivery`].

pub(crate) mod config;
mod delivery;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::{Context, Result};
use serde::Deserialize;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

pub(crate) use self::config::{FileWebhook, WebhookConfig};
use self::delivery::{HttpClient, Worker};
use crate::{
    control::AuditPublisher,
    metering::{
        event::UsageEvent,
        sink::{Drops, UsageRecorder},
    },
    observability::metrics::{Metrics, WebhookCounters},
    storage::audit::AuditEvent,
    transport::{Transport, TransportSettings},
};

/// The kinds of events a webhook receives; each batch holds one kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EventKind {
    Usage,
    Audit,
}

impl EventKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Usage => "usage",
            Self::Audit => "audit",
        }
    }
}

/// One queued event: its kind and its JSON object.
#[derive(Clone, Debug)]
struct Event {
    kind: EventKind,
    json: Arc<str>,
}

/// The producer side of one webhook's queue.
struct Queue {
    name: Arc<str>,
    sender: mpsc::Sender<Event>,
    drops: Arc<Mutex<Drops>>,
    counters: Arc<WebhookCounters>,
}

impl Queue {
    /// Offers the event without waiting; a full (or closed) queue drops it.
    fn offer(&self, event: Event) {
        if self.sender.try_send(event).is_err() {
            self.counters.dropped(1);
            record_drops(&self.drops, &self.name, 1, "queue_full");
        }
    }
}

/// Counts dropped events and logs the Milestone 7 rate-limited warning.
fn record_drops(drops: &Mutex<Drops>, name: &str, count: usize, reason: &'static str) {
    let count = u64::try_from(count).unwrap_or(u64::MAX);
    let dropped = lock(drops).record_many(count, Instant::now());
    if let Some(dropped) = dropped {
        tracing::warn!(
            dropped,
            sink = "webhook",
            webhook = name,
            reason,
            "Webhook events dropped"
        );
    }
}

fn lock(drops: &Mutex<Drops>) -> MutexGuard<'_, Drops> {
    drops.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Offers events of one kind to every webhook that subscribes to it.
struct Fanout {
    kind: EventKind,
    queues: Vec<Arc<Queue>>,
}

impl Fanout {
    fn offer(&self, json: String) {
        let json: Arc<str> = Arc::from(json);
        for queue in &self.queues {
            queue.offer(Event {
                kind: self.kind,
                json: Arc::clone(&json),
            });
        }
    }
}

impl UsageRecorder for Fanout {
    /// Queues the event as written to the usage log, without its newline.
    fn record(&self, event: &UsageEvent) {
        let mut line = event.to_json_line();
        if line.ends_with('\n') {
            line.pop();
        }
        if !line.is_empty() {
            self.offer(line);
        }
    }
}

impl AuditPublisher for Fanout {
    /// Queues the event as `GET /admin/v1/audit` shows it.
    fn publish(&self, event: &AuditEvent) {
        self.offer(crate::admin::audit_json(event).to_string());
    }
}

/// One webhook's worker task.
struct Running {
    name: Arc<str>,
    stop: oneshot::Sender<Instant>,
    task: JoinHandle<()>,
    drops: Arc<Mutex<Drops>>,
}

/// The configured webhooks and their workers.
pub(crate) struct Webhooks {
    usage: Option<Arc<Fanout>>,
    audit: Option<Arc<Fanout>>,
    running: Vec<Running>,
}

impl Webhooks {
    /// Starts one worker per webhook. Must be called within a Tokio
    /// runtime.
    ///
    /// # Errors
    /// A webhook without its secret, or a transport that cannot load the
    /// platform's TLS roots.
    pub(crate) fn start(configs: &[WebhookConfig], metrics: &Metrics) -> Result<Self> {
        let mut queues = Vec::new();
        let mut running = Vec::new();
        for config in configs {
            let secret = config
                .secret
                .as_ref()
                .with_context(|| format!("webhook {} requires a signing secret", config.name))?;
            let transport = Transport::new(&TransportSettings {
                connect_timeout: config.timeout,
                response_header_timeout: config.timeout,
                pool_idle_timeout: delivery::POOL_IDLE_TIMEOUT,
                pool_max_idle_per_host: 1,
            })
            .with_context(|| format!("cannot initialize webhook {} transport", config.name))?;
            let client = HttpClient::new(transport, config.timeout);
            let counters = metrics.webhook(&config.name);
            let (sender, receiver) = mpsc::channel(config.queue_capacity.max(1));
            let (stop, stopped) = oneshot::channel();
            let drops = Arc::default();
            let worker = Worker::new(
                config,
                secret,
                client,
                Arc::clone(&counters),
                Arc::clone(&drops),
            );
            let task = tokio::spawn(worker.run(receiver, stopped));
            queues.push((
                config.events.clone(),
                Arc::new(Queue {
                    name: Arc::clone(&config.name),
                    sender,
                    drops: Arc::clone(&drops),
                    counters,
                }),
            ));
            running.push(Running {
                name: Arc::clone(&config.name),
                stop,
                task,
                drops,
            });
            tracing::info!(
                webhook = %config.name,
                events = ?config.events.iter().map(|kind| kind.as_str()).collect::<Vec<_>>(),
                "Webhook configured"
            );
        }
        let fanout = |kind| {
            let queues: Vec<_> = queues
                .iter()
                .filter(|(events, _)| events.contains(&kind))
                .map(|(_, queue)| Arc::clone(queue))
                .collect();
            (!queues.is_empty()).then(|| Arc::new(Fanout { kind, queues }))
        };
        Ok(Self {
            usage: fanout(EventKind::Usage),
            audit: fanout(EventKind::Audit),
            running,
        })
    }

    /// The recorder to add to the usage sink, if any webhook wants usage.
    pub(crate) fn usage_recorder(&self) -> Option<Arc<dyn UsageRecorder>> {
        self.usage
            .as_ref()
            .map(|fanout| Arc::clone(fanout) as Arc<dyn UsageRecorder>)
    }

    /// The publisher to give the control service, if any webhook wants
    /// audit events.
    pub(crate) fn audit_publisher(&self) -> Option<Arc<dyn AuditPublisher>> {
        self.audit
            .as_ref()
            .map(|fanout| Arc::clone(fanout) as Arc<dyn AuditPublisher>)
    }

    /// Stops accepting events and delivers what is queued, giving up at
    /// `deadline`. Events not delivered by then are dropped and counted.
    pub(crate) async fn shutdown(self, deadline: Instant) {
        let Self { running, .. } = self;
        let stops = running.into_iter().map(|running| async move {
            // The worker gives up slightly before the deadline so that it
            // can count what it drops; the timeout bounds a stuck worker.
            let now = Instant::now();
            let give_up = deadline
                .checked_sub(delivery::SHUTDOWN_MARGIN)
                .filter(|give_up| *give_up > now)
                .unwrap_or(now);
            // The worker has ended already if the receiver is gone.
            running.stop.send(give_up).ok();
            let mut task = running.task;
            match timeout_at(deadline, &mut task).await {
                Ok(Ok(())) => tracing::info!(webhook = %running.name, "Webhook drained"),
                Ok(Err(_)) => tracing::warn!(webhook = %running.name, "Webhook worker failed"),
                Err(_) => {
                    task.abort();
                    tracing::warn!(webhook = %running.name, "Webhook drain deadline reached");
                }
            }
            let dropped = lock(&running.drops).take_pending();
            if let Some(dropped) = dropped {
                tracing::warn!(
                    dropped,
                    sink = "webhook",
                    webhook = %running.name,
                    "Webhook events dropped"
                );
            }
        });
        join_all(stops).await;
    }
}

/// Awaits every future concurrently, without another dependency.
async fn join_all<F: std::future::Future<Output = ()> + Send + 'static>(
    futures: impl IntoIterator<Item = F>,
) {
    let mut set = tokio::task::JoinSet::new();
    for future in futures {
        set.spawn(future);
    }
    while set.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests;
