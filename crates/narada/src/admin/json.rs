//! Response shapes. Entities use the TOML field names, with absent optional
//! fields as `null`, RFC 3339 times in UTC, and `sha256_prefix` instead of a
//! key's hash.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::{
    catalog::{Key, Model, Organization, PricingEntry, Team, time::format_rfc3339},
    control::{
        View,
        rows::{EntityId, PricingRef, Stamp},
    },
    metering::pricing::format_usd,
    storage::{
        audit::AuditEvent,
        query::{UsageGroup, UsageRow},
    },
};

/// Hex characters of a key's hash that responses show.
const SHA256_PREFIX_LEN: usize = 8;

/// An RFC 3339 time from milliseconds since the epoch.
pub(super) fn time_ms(ms: i64) -> String {
    let since_epoch = Duration::from_millis(u64::try_from(ms).unwrap_or(0));
    format_rfc3339(UNIX_EPOCH.checked_add(since_epoch).unwrap_or(UNIX_EPOCH))
}

pub(super) fn time(time: SystemTime) -> String {
    format_rfc3339(time)
}

fn with_stamp(mut value: Value, stamp: Stamp) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.insert("created_at".to_owned(), time_ms(stamp.created_at).into());
        object.insert("updated_at".to_owned(), time_ms(stamp.updated_at).into());
    }
    value
}

pub(super) fn organization(view: &View, organization: &Organization) -> Value {
    let spec = organization.to_spec_without_teams();
    let stamp = view.stamp(&EntityId::Organization(spec.id.clone()));
    with_stamp(
        json!({
            "id": spec.id,
            "routes": spec.routes,
            "models": spec.models,
            "limits": spec.limits,
        }),
        stamp,
    )
}

pub(super) fn team(view: &View, organization: &str, team: &Team) -> Value {
    let spec = team.to_spec_without_keys();
    let stamp = view.stamp(&EntityId::Team {
        organization: organization.to_owned(),
        team: spec.id.clone(),
    });
    with_stamp(
        json!({
            "id": spec.id,
            "organization": organization,
            "routes": spec.routes,
            "models": spec.models,
            "limits": spec.limits,
        }),
        stamp,
    )
}

/// A key without its hash: only the first 8 hex characters.
pub(super) fn key(view: &View, organization: &str, team: &str, key: &Key) -> Value {
    let spec = key.to_spec();
    let stamp = view.stamp(&EntityId::Key(spec.id.clone()));
    let prefix = spec.sha256.get(..SHA256_PREFIX_LEN).unwrap_or_default();
    with_stamp(
        json!({
            "id": spec.id,
            "organization": organization,
            "team": team,
            "sha256_prefix": prefix,
            "expires_at": spec.expires_at,
            "disabled": spec.disabled,
            "routes": spec.routes,
            "models": spec.models,
            "limits": spec.limits,
        }),
        stamp,
    )
}

pub(super) fn model(view: &View, model: &Model) -> Value {
    let spec = model.to_spec();
    let stamp = view.stamp(&EntityId::Model(spec.name.clone()));
    with_stamp(
        json!({
            "name": spec.name,
            "deployments": spec.deployments,
            "strategy": model.strategy().as_str(),
            "rules": spec.rules,
        }),
        stamp,
    )
}

/// A price entry; entries are immutable, so `updated_at` is `created_at`.
pub(super) fn pricing(entry: &PricingEntry, stored: PricingRef) -> Value {
    let spec = entry.to_spec();
    with_stamp(
        json!({
            "id": stored.id,
            "provider": spec.provider,
            "model": spec.model,
            "effective_from": spec.effective_from,
            "input_per_million": spec.input_per_million,
            "output_per_million": spec.output_per_million,
            "cache_read_per_million": spec.cache_read_per_million,
            "cache_write_per_million": spec.cache_write_per_million,
        }),
        Stamp {
            created_at: stored.created_at,
            updated_at: stored.created_at,
        },
    )
}

pub(super) fn usage_row(row: &UsageRow) -> Value {
    let mut value = match &row.group {
        UsageGroup::Organization(organization) => json!({"organization": organization}),
        UsageGroup::Team { organization, team } => {
            json!({"organization": organization, "team": team})
        }
        UsageGroup::Key(key) => json!({"key_id": key}),
        UsageGroup::Provider(provider) => json!({"provider": provider}),
        UsageGroup::Model(model) => json!({"model": model}),
        UsageGroup::Day(day) => json!({"day": day}),
    };
    if let Some(object) = value.as_object_mut() {
        for (name, counter) in [
            ("requests", json!(row.requests)),
            ("attempts", json!(row.attempts)),
            ("input_tokens", count(row.input_tokens)),
            ("output_tokens", count(row.output_tokens)),
            ("cache_read_tokens", count(row.cache_read_tokens)),
            ("cache_write_tokens", count(row.cache_write_tokens)),
            ("cost_usd", json!(format_usd(row.cost))),
            ("unpriced_attempts", json!(row.unpriced_attempts)),
        ] {
            object.insert(name.to_owned(), counter);
        }
    }
    value
}

/// A token sum: a number, or a decimal string beyond `u64` (which JSON
/// numbers cannot carry exactly).
fn count(value: u128) -> Value {
    match u64::try_from(value) {
        Ok(value) => Value::from(value),
        Err(_) => Value::String(value.to_string()),
    }
}

pub(super) fn audit_event(event: &AuditEvent) -> Value {
    json!({
        "id": event.id,
        "timestamp": time_ms(event.timestamp_ms),
        "actor": event.actor,
        "action": event.action,
        "target": {"type": event.target_type, "id": event.target_id},
        "fields": event.fields,
    })
}
