//! SQLite usage inserts. The writer task lives in
//! [`crate::storage::usage`]; it runs each batch on Tokio's blocking pool on
//! a connection of its own, so usage writes never wait for the shared
//! connection's mutex. WAL lets them proceed alongside readers, and the busy
//! timeout covers the brief overlap with management writes.

use rusqlite::{Connection, TransactionBehavior, params};

use super::Sqlite;
use crate::{
    metering::event::UsageEvent,
    storage::{StorageError, millis, usage::UsageRecord},
};

impl Sqlite {
    /// Inserts `events` in one transaction on the shared connection, ignoring
    /// any whose attempt id is already stored, and returns how many were
    /// inserted. Blocking.
    ///
    /// # Errors
    /// A database error; nothing is inserted then.
    #[cfg(test)]
    pub(crate) fn insert_usage(&self, events: &[UsageEvent]) -> Result<usize, StorageError> {
        insert_events(&mut self.connection(), events)
    }

    /// Up to `limit` stored usage events with ids above `after`, in id order,
    /// for `narada db copy`. Blocking.
    ///
    /// # Errors
    /// [`StorageError::InvalidData`] for an unreadable row, or a database
    /// error.
    pub(crate) fn usage_page(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, UsageRecord)>, StorageError> {
        let limit = i64::try_from(limit).map_err(|_| StorageError::Invalid)?;
        let connection = self.connection();
        let mut statement = connection.prepare_cached(
            "SELECT id, attempt_id, request_id, attempt, timestamp, key_id, organization_id, \
             team_id, route, provider, mode, alias, deployment_model, model, status, stream, \
             outcome, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, \
             cost_picodollars, pricing_version, rule FROM usage_events WHERE id > ?1 \
             ORDER BY id LIMIT ?2",
        )?;
        let rows = statement.query_map(params![after, limit], |row| {
            Ok((
                row.get(0)?,
                UsageRecord {
                    attempt_id: row.get(1)?,
                    request_id: row.get(2)?,
                    attempt: row.get(3)?,
                    timestamp: row.get(4)?,
                    key_id: row.get(5)?,
                    organization_id: row.get(6)?,
                    team_id: row.get(7)?,
                    route: row.get(8)?,
                    provider: row.get(9)?,
                    mode: row.get(10)?,
                    alias: row.get(11)?,
                    deployment_model: row.get(12)?,
                    model: row.get(13)?,
                    status: row.get(14)?,
                    stream: row.get(15)?,
                    outcome: row.get(16)?,
                    input_tokens: row.get(17)?,
                    output_tokens: row.get(18)?,
                    cache_read_tokens: row.get(19)?,
                    cache_write_tokens: row.get(20)?,
                    cost_picodollars: row.get(21)?,
                    pricing_version: row.get(22)?,
                    rule: row.get(23)?,
                },
            ))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}

pub(crate) fn insert_events(
    connection: &mut Connection,
    events: &[UsageEvent],
) -> Result<usize, StorageError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut inserted = 0;
    {
        let mut statement = transaction.prepare_cached(
            "INSERT INTO usage_events (attempt_id, request_id, attempt, timestamp, key_id, \
             organization_id, team_id, route, provider, mode, alias, deployment_model, model, \
             status, stream, outcome, input_tokens, output_tokens, cache_read_tokens, \
             cache_write_tokens, cost_picodollars, pricing_version, rule) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, \
             ?17, ?18, ?19, ?20, ?21, ?22, ?23) \
             ON CONFLICT (attempt_id) DO NOTHING",
        )?;
        for event in events {
            let usage = event.usage;
            inserted += statement.execute(params![
                event.attempt_id.to_string(),
                event.request_id.to_string(),
                event.attempt,
                millis(event.timestamp),
                &*event.key_id,
                event.organization.as_deref(),
                event.team.as_deref(),
                event.route,
                event.provider,
                event.mode,
                event.alias.as_deref(),
                event.deployment_model.as_deref(),
                event.model.as_deref(),
                event.status,
                event.stream,
                event.outcome.as_str(),
                usage.map(|usage| saturate(usage.input_tokens)),
                usage.map(|usage| saturate(usage.output_tokens)),
                usage.map(|usage| saturate(usage.cache_read_tokens)),
                usage.map(|usage| saturate(usage.cache_write_tokens)),
                // Costs beyond `i64::MAX` picodollars (~9.2M USD) are stored as unknown.
                event.cost.and_then(|cost| i64::try_from(cost).ok()),
                event.pricing_version.map(millis),
                event.rule,
            ])?;
        }
    }
    transaction.commit()?;
    Ok(inserted)
}

/// Token counts beyond `i64::MAX` (never seen in practice) are stored as
/// `i64::MAX`.
fn saturate(tokens: u64) -> i64 {
    i64::try_from(tokens).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use std::{sync::Arc, time::Duration};

    use uuid::Uuid;

    use super::*;
    use crate::{
        metering::{Outcome, Usage, event::UsageEvent, pricing::Picodollars},
        storage::testing::TempDir,
    };

    pub(crate) const MODEL_SENTINEL: &str = "model-sentinel";

    /// An event for attempt `attempt` of request `request` at `timestamp_ms`.
    pub(crate) fn event(request: u128, attempt: u32, timestamp_ms: u64) -> UsageEvent {
        UsageEvent {
            timestamp: UNIX_EPOCH + Duration::from_millis(timestamp_ms),
            request_id: Uuid::from_u128(request),
            attempt_id: Uuid::from_u128(request << 32 | u128::from(attempt)),
            attempt,
            key_id: Arc::from("k1"),
            organization: Some(Arc::from("acme")),
            team: Some(Arc::from("search")),
            tag: None,
            route: "chat_completions",
            provider: "openai",
            mode: "native",
            alias: None,
            deployment_model: None,
            rule: None,
            model: Some(MODEL_SENTINEL.to_owned()),
            status: 200,
            stream: false,
            outcome: Outcome::Completed,
            usage: Some(Usage {
                input_tokens: 1,
                output_tokens: 2,
                cache_read_tokens: 3,
                cache_write_tokens: 4,
            }),
            cost_usd: None,
            cost: Some(10),
            pricing_version: Some(UNIX_EPOCH),
        }
    }

    fn count(storage: &Sqlite) -> i64 {
        storage
            .connection()
            .query_row("SELECT count(*) FROM usage_events", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn events_are_stored_once_per_attempt() {
        let dir = TempDir::new();
        let storage = dir.sqlite();
        let mut full = event(1, 1, 1_234);
        full.alias = Some(Arc::from("fast"));
        full.deployment_model = Some(Arc::from("gpt"));
        full.rule = Some(4);
        full.stream = true;
        full.outcome = Outcome::Incomplete;
        full.status = 502;
        full.pricing_version = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(7));
        let mut unknown = event(1, 2, 1_235);
        unknown.usage = None;
        unknown.cost = Some(Picodollars::from(u64::MAX));
        unknown.organization = None;
        unknown.team = None;
        unknown.model = None;
        unknown.pricing_version = None;

        assert_eq!(storage.insert_usage(&[full.clone(), unknown]).unwrap(), 2);
        // A duplicate attempt id is ignored, alone or within a batch.
        assert_eq!(
            storage
                .insert_usage(&[full.clone(), event(2, 1, 0)])
                .unwrap(),
            1
        );
        assert_eq!(count(&storage), 3);

        let connection = storage.connection();
        let rules: Vec<Option<i64>> = connection
            .prepare("SELECT rule FROM usage_events ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rules, [Some(4), None, None]);
        let row: (
            String,
            String,
            i64,
            i64,
            String,
            bool,
            String,
            Option<String>,
            i64,
        ) = connection
            .query_row(
                "SELECT attempt_id, request_id, attempt, timestamp, alias, stream, outcome, \
                 deployment_model, pricing_version FROM usage_events WHERE attempt = 1 \
                 AND request_id = ?1",
                [full.request_id.to_string()],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            row,
            (
                full.attempt_id.to_string(),
                full.request_id.to_string(),
                1,
                1_234,
                "fast".to_owned(),
                true,
                "incomplete".to_owned(),
                Some("gpt".to_owned()),
                7_000,
            )
        );
        let unknown: (Option<i64>, Option<i64>, Option<String>) = connection
            .query_row(
                "SELECT input_tokens, cost_picodollars, organization_id FROM usage_events \
                 WHERE attempt = 2",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(unknown, (None, None, None));
    }

    #[test]
    fn oversized_token_counts_saturate() {
        let dir = TempDir::new();
        let storage = dir.sqlite();
        let mut huge = event(1, 1, 0);
        huge.usage = Some(Usage {
            input_tokens: u64::MAX,
            ..Usage::default()
        });
        huge.cost = Some(Picodollars::try_from(i64::MAX).unwrap());
        storage.insert_usage(&[huge]).unwrap();
        let row: (i64, i64) = storage
            .connection()
            .query_row(
                "SELECT input_tokens, cost_picodollars FROM usage_events",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (i64::MAX, i64::MAX));
    }
}
