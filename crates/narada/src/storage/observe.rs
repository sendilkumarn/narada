//! Counting and logging database failures.
//!
//! Every failed database operation is counted in
//! `narada_storage_errors_total{backend,operation}`. PostgreSQL failures are
//! also logged at `warn` with the operation and the SQLSTATE only, at most
//! once per minute per operation (Milestone 11, section 8). SQLite failures
//! keep their Milestone 9 log lines.
//!
//! To report a new operation (for example from the cluster limit store), add
//! a variant to [`Operation`] and its name to [`Operation::as_str`].

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

use super::StorageError;
use crate::{config::StorageBackend, observability::metrics::Metrics};

/// Minimum time between warnings about one operation.
const WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// A database operation, the `operation` label of storage errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Operation {
    Migrate,
    LoadCatalog,
    CatalogVersion,
    ApplyChange,
    Import,
    AuditPage,
    UsageSummary,
    Spend,
    UsageInsert,
    Retention,
    Copy,
    Heartbeat,
    CatalogListen,
    LimitClaim,
    LimitLedger,
    LimitFlush,
}

impl Operation {
    pub(crate) const ALL: [Self; 16] = [
        Self::Migrate,
        Self::LoadCatalog,
        Self::CatalogVersion,
        Self::ApplyChange,
        Self::Import,
        Self::AuditPage,
        Self::UsageSummary,
        Self::Spend,
        Self::UsageInsert,
        Self::Retention,
        Self::Copy,
        Self::Heartbeat,
        Self::CatalogListen,
        Self::LimitClaim,
        Self::LimitLedger,
        Self::LimitFlush,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Migrate => "migrate",
            Self::LoadCatalog => "load_catalog",
            Self::CatalogVersion => "catalog_version",
            Self::ApplyChange => "apply_change",
            Self::Import => "import",
            Self::AuditPage => "audit_page",
            Self::UsageSummary => "usage_summary",
            Self::Spend => "spend",
            Self::UsageInsert => "usage_insert",
            Self::Retention => "retention",
            Self::Copy => "copy",
            Self::Heartbeat => "heartbeat",
            Self::CatalogListen => "catalog_listen",
            Self::LimitClaim => "limit_claim",
            Self::LimitLedger => "limit_ledger",
            Self::LimitFlush => "limit_flush",
        }
    }

    pub(crate) fn index(self) -> usize {
        self as usize
    }
}

/// Whether `error` is a database failure rather than an expected outcome
/// (a conflict, a missing row, an invalid request, or a stale catalog).
pub(crate) fn is_failure(error: &StorageError) -> bool {
    !matches!(
        error,
        StorageError::Conflict
            | StorageError::NotFound
            | StorageError::Invalid
            | StorageError::Stale
            | StorageError::DestinationExists
    )
}

/// Counts and rate-limits reports of failed operations of one backend.
pub(crate) struct Observer {
    backend: StorageBackend,
    metrics: Option<Arc<Metrics>>,
    last_warning: Mutex<[Option<Instant>; Operation::ALL.len()]>,
}

impl Observer {
    pub(crate) fn new(backend: StorageBackend, metrics: Option<Arc<Metrics>>) -> Self {
        Self {
            backend,
            metrics,
            last_warning: Mutex::new([None; Operation::ALL.len()]),
        }
    }

    /// Counts `error` if it is a failure and, for PostgreSQL, logs it unless
    /// the operation was logged within the last minute.
    pub(crate) fn report(&self, operation: Operation, error: &StorageError) {
        if !is_failure(error) {
            return;
        }
        if let Some(metrics) = &self.metrics {
            metrics.storage_error(self.backend, operation);
        }
        if self.backend != StorageBackend::Postgres {
            return;
        }
        let now = Instant::now();
        let due = {
            let mut last = self
                .last_warning
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let slot = &mut last[operation.index()];
            let due =
                slot.is_none_or(|last| now.saturating_duration_since(last) >= WARNING_INTERVAL);
            if due {
                *slot = Some(now);
            }
            due
        };
        if due {
            tracing::warn!(
                operation = operation.as_str(),
                code = error.sqlstate(),
                unavailable = error.is_unavailable(),
                "Storage operation failed"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operations_are_indexed_in_order() {
        for (index, operation) in Operation::ALL.into_iter().enumerate() {
            assert_eq!(operation.index(), index);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failures_are_counted_and_expected_outcomes_are_not() {
        let metrics = Arc::new(Metrics::default());
        let observer = Observer::new(StorageBackend::Postgres, Some(Arc::clone(&metrics)));
        observer.report(Operation::Heartbeat, &StorageError::Unavailable(None));
        observer.report(Operation::Heartbeat, &StorageError::Unavailable(None));
        observer.report(Operation::ApplyChange, &StorageError::Conflict);
        observer.report(Operation::ApplyChange, &StorageError::Stale);
        let text = metrics.render(|_| 0);
        assert_eq!(
            crate::observability::metrics::value(
                &text,
                r#"narada_storage_errors_total{backend="postgres",operation="heartbeat"}"#
            )
            .as_deref(),
            Some("2")
        );
        assert_eq!(
            crate::observability::metrics::value(
                &text,
                r#"narada_storage_errors_total{backend="postgres",operation="apply_change"}"#
            )
            .as_deref(),
            Some("0")
        );
    }
}
