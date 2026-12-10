//! Query strings of the usage and audit endpoints. Unknown and repeated
//! parameters are rejected; errors name known parameters only and never
//! echo values.
//!
//! Values are percent-decoded; `+` is kept as is, so RFC 3339 offsets such
//! as `+02:00` may be sent unencoded.

use std::{
    collections::HashMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::AdminError;
use crate::{
    catalog::time::{civil_from_days, days_from_civil, parse_offset_date_time},
    limits::{Period, period},
    storage::{
        audit::MAX_PAGE,
        millis,
        query::{GroupBy, UsageQuery},
    },
};

/// The longest usage range.
const MAX_RANGE: Duration = Duration::from_secs(366 * 86_400);
/// Audit events per page by default.
const DEFAULT_PAGE: u32 = 100;
/// The longest accepted filter value (key ids allow 128 characters).
const MAX_FILTER_LEN: usize = 128;

fn bad(message: impl Into<String>) -> AdminError {
    AdminError::BadRequest(message.into())
}

/// Parses `query` into the values of `known` parameters.
fn parse<'a>(
    query: Option<&str>,
    known: &[&'a str],
) -> Result<HashMap<&'a str, String>, AdminError> {
    let mut values = HashMap::new();
    for pair in query.unwrap_or_default().split('&') {
        if pair.is_empty() {
            continue;
        }
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let name = decode(name).ok_or_else(|| bad("Invalid query string"))?;
        let Some(&known) = known.iter().find(|known| **known == name) else {
            return Err(bad("Unknown query parameter"));
        };
        let value = decode(value).ok_or_else(|| bad(format!("invalid {known}")))?;
        if values.insert(known, value).is_some() {
            return Err(bad(format!("invalid {known}; expected at most one value")));
        }
    }
    Ok(values)
}

/// Percent-decodes `text`; `None` for an invalid escape or invalid UTF-8.
fn decode(text: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut input = text.bytes();
    while let Some(byte) = input.next() {
        if byte == b'%' {
            let high = char::from(input.next()?).to_digit(16)?;
            let low = char::from(input.next()?).to_digit(16)?;
            bytes.push(u8::try_from(high * 16 + low).ok()?);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).ok()
}

/// The start of the UTC month containing `now`, and of the next month.
fn current_month(now: SystemTime) -> (SystemTime, SystemTime) {
    let start = period::start(Period::Monthly, now).unwrap_or(UNIX_EPOCH);
    let start_days = start
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() / 86_400);
    let (year, month, _) = civil_from_days(i64::try_from(start_days).unwrap_or(0));
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let next_days = u64::try_from(days_from_civil(next_year, next_month, 1)).unwrap_or(0);
    let end = UNIX_EPOCH
        .checked_add(Duration::from_secs(next_days.saturating_mul(86_400)))
        .unwrap_or(start);
    (start, end)
}

/// A usage request: its range for the response, and the storage query.
#[derive(Debug)]
pub(super) struct Usage {
    pub(super) from: SystemTime,
    pub(super) to: SystemTime,
    pub(super) group_by: &'static str,
    pub(super) query: UsageQuery,
}

/// Parses `from`, `to`, `group_by`, and the `organization`, `team`, and
/// `key_id` filters. `from` and `to` default to the current UTC month.
pub(super) fn usage(query: Option<&str>, now: SystemTime) -> Result<Usage, AdminError> {
    let mut values = parse(
        query,
        &["from", "to", "group_by", "organization", "team", "key_id"],
    )?;
    let (month_start, month_end) = current_month(now);
    let time = |name: &'static str, default: SystemTime, values: &HashMap<&str, String>| {
        values.get(name).map_or(Ok(default), |value| {
            parse_offset_date_time(value).ok_or_else(|| {
                bad(format!(
                    "invalid {name}; expected an RFC 3339 date-time with an offset, \
                     at or after 1970-01-01T00:00:00Z"
                ))
            })
        })
    };
    let from = time("from", month_start, &values)?;
    let to = time("to", month_end, &values)?;
    let range = to
        .duration_since(from)
        .ok()
        .filter(|range| !range.is_zero())
        .ok_or_else(|| bad("invalid to; expected a time after from"))?;
    if range > MAX_RANGE {
        return Err(bad("invalid to; expected at most 366 days after from"));
    }
    let (group_by, name) = match values.get("group_by").map(String::as_str) {
        None | Some("organization") => (GroupBy::Organization, "organization"),
        Some("team") => (GroupBy::Team, "team"),
        Some("key") => (GroupBy::Key, "key"),
        Some("provider") => (GroupBy::Provider, "provider"),
        Some("model") => (GroupBy::Model, "model"),
        Some("day") => (GroupBy::Day, "day"),
        Some(_) => {
            return Err(bad(
                "invalid group_by; expected organization, team, key, provider, model, or day",
            ));
        }
    };
    let mut filter = |name: &'static str| {
        values
            .remove(name)
            .map(|value| {
                if (1..=MAX_FILTER_LEN).contains(&value.len()) {
                    Ok(value)
                } else {
                    Err(bad(format!("invalid {name}; expected 1 to 128 characters")))
                }
            })
            .transpose()
    };
    let organization = filter("organization")?;
    let team = filter("team")?;
    let key_id = filter("key_id")?;
    Ok(Usage {
        from,
        to,
        group_by: name,
        query: UsageQuery {
            from_ms: millis(from),
            to_ms: millis(to),
            group_by,
            organization,
            team,
            key_id,
        },
    })
}

/// Parses `limit` (1–500, default 100) and `before` (an audit event id).
pub(super) fn audit(query: Option<&str>) -> Result<(u32, Option<i64>), AdminError> {
    let values = parse(query, &["limit", "before"])?;
    let limit = match values.get("limit") {
        None => DEFAULT_PAGE,
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|limit| (1..=MAX_PAGE).contains(limit))
            .ok_or_else(|| bad("invalid limit; expected an integer from 1 to 500"))?,
    };
    let before = values
        .get("before")
        .map(|value| {
            value
                .parse::<i64>()
                .ok()
                .filter(|before| *before > 0)
                .ok_or_else(|| bad("invalid before; expected a positive audit event id"))
        })
        .transpose()?;
    Ok((limit, before))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    fn message(error: AdminError) -> String {
        match error {
            AdminError::BadRequest(message) => message,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn usage_defaults_to_the_current_utc_month() {
        // 2026-12-10T12:00:00Z
        let now = at(1_796_904_000);
        let usage = usage(None, now).unwrap();
        assert_eq!(time(usage.from), "2026-12-01T00:00:00Z");
        assert_eq!(time(usage.to), "2027-01-01T00:00:00Z");
        assert_eq!(usage.group_by, "organization");
        assert_eq!(usage.query.group_by, GroupBy::Organization);
        assert_eq!(usage.query.organization, None);

        let usage =
            super::usage(Some("from=2026-02-01T00:00:00%2B01:00&group_by=day"), now).unwrap();
        assert_eq!(time(usage.from), "2026-01-31T23:00:00Z");
        assert_eq!(usage.query.group_by, GroupBy::Day);
        let usage = super::usage(
            Some("from=2026-02-01T00:00:00+01:00&to=2026-03-01T00:00:00Z&team=search&key_id=k.1&organization=acme"),
            now,
        )
        .unwrap();
        assert_eq!(time(usage.to), "2026-03-01T00:00:00Z");
        assert_eq!(usage.query.team.as_deref(), Some("search"));
        assert_eq!(usage.query.key_id.as_deref(), Some("k.1"));
        assert_eq!(usage.query.organization.as_deref(), Some("acme"));
    }

    fn time(value: SystemTime) -> String {
        super::super::json::time(value)
    }

    #[test]
    fn usage_bounds_and_unknown_parameters_are_rejected_without_values() {
        let now = at(1_796_904_000);
        for (query, expected) in [
            ("from=yesterday-sentinel", "invalid from"),
            ("to=2026-12-01T00:00:00", "invalid to"),
            (
                "from=2026-12-05T00:00:00Z&to=2026-12-05T00:00:00Z",
                "invalid to; expected a time after from",
            ),
            (
                "from=2025-01-01T00:00:00Z&to=2026-01-03T00:00:00Z",
                "invalid to; expected at most 366 days",
            ),
            ("group_by=sentinel", "invalid group_by"),
            ("sentinel=1", "Unknown query parameter"),
            ("team=a&team=b", "invalid team; expected at most one value"),
            ("team=", "invalid team"),
            ("team=%ZZsentinel", "invalid team"),
        ] {
            let error = message(usage(Some(query), now).unwrap_err());
            assert!(error.starts_with(expected), "{query}: {error}");
            assert!(!error.contains("sentinel"), "{error}");
        }
        // Exactly 366 days is accepted.
        assert!(
            usage(
                Some("from=2025-01-01T00:00:00Z&to=2026-01-02T00:00:00Z"),
                now
            )
            .is_ok()
        );
    }

    #[test]
    fn audit_pages_are_bounded() {
        assert_eq!(audit(None).unwrap(), (100, None));
        assert_eq!(audit(Some("limit=500&before=7")).unwrap(), (500, Some(7)));
        for query in [
            "limit=0",
            "limit=501",
            "limit=x",
            "before=0",
            "before=-1",
            "extra=1",
        ] {
            assert!(audit(Some(query)).is_err(), "{query}");
        }
    }
}
