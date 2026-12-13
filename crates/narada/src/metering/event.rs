//! Usage events: one per upstream attempt, serialized as versioned JSON.

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use uuid::Uuid;

use crate::metering::{Outcome, Usage, pricing::Picodollars};

const EVENT_TYPE: &str = "usage";
const EVENT_VERSION: u32 = 1;

/// The usage record for one upstream attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsageEvent {
    pub(crate) timestamp: SystemTime,
    pub(crate) request_id: Uuid,
    pub(crate) attempt_id: Uuid,
    pub(crate) attempt: u32,
    pub(crate) key_id: Arc<str>,
    pub(crate) organization: Option<Arc<str>>,
    pub(crate) team: Option<Arc<str>>,
    /// Optional sanitized custom attribution tag (`x-narada-tag` / `x-narada-user`).
    pub(crate) tag: Option<Arc<str>>,
    pub(crate) route: &'static str,
    pub(crate) provider: &'static str,
    pub(crate) mode: &'static str,
    /// Present only on routed attempts.
    pub(crate) alias: Option<Arc<str>>,
    /// Present only on routed attempts.
    pub(crate) deployment_model: Option<Arc<str>>,
    /// The zero-based index of the applied routing rule; serialized on
    /// routed attempts only, as `null` when no rule applied.
    pub(crate) rule: Option<u32>,
    /// The model the provider reported, never the client's model string.
    pub(crate) model: Option<String>,
    pub(crate) status: u16,
    pub(crate) stream: bool,
    pub(crate) outcome: Outcome,
    pub(crate) usage: Option<Usage>,
    pub(crate) cost_usd: Option<String>,
    /// The exact cost behind `cost_usd`.
    pub(crate) cost: Option<Picodollars>,
    pub(crate) pricing_version: Option<SystemTime>,
}

/// The JSON line layout; serde writes struct fields in declaration order.
#[derive(Serialize)]
struct Line<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    version: u32,
    timestamp: String,
    request_id: String,
    attempt_id: String,
    attempt: u32,
    key_id: &'a str,
    organization: Option<&'a str>,
    team: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tag: Option<&'a str>,
    route: &'static str,
    provider: &'static str,
    mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    alias: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deployment_model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rule: Option<Option<u32>>,
    model: Option<&'a str>,
    status: u16,
    stream: bool,
    outcome: &'static str,
    usage: Option<UsageLine>,
    cost_usd: Option<&'a str>,
    pricing_version: Option<String>,
}

#[derive(Serialize)]
struct UsageLine {
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
}

impl From<Usage> for UsageLine {
    fn from(usage: Usage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cache_read_tokens: usage.cache_read_tokens,
            cache_write_tokens: usage.cache_write_tokens,
        }
    }
}

impl UsageEvent {
    /// Serializes the event as one JSON line ending in `'\n'`.
    pub(crate) fn to_json_line(&self) -> String {
        let line = Line {
            kind: EVENT_TYPE,
            version: EVENT_VERSION,
            timestamp: rfc3339_millis(self.timestamp),
            request_id: self.request_id.to_string(),
            attempt_id: self.attempt_id.to_string(),
            attempt: self.attempt,
            key_id: &self.key_id,
            organization: self.organization.as_deref(),
            team: self.team.as_deref(),
            tag: self.tag.as_deref(),
            route: self.route,
            provider: self.provider,
            mode: self.mode,
            alias: self.alias.as_deref(),
            deployment_model: self.deployment_model.as_deref(),
            rule: self.alias.as_ref().map(|_| self.rule),
            model: self.model.as_deref(),
            status: self.status,
            stream: self.stream,
            outcome: self.outcome.as_str(),
            usage: self.usage.map(UsageLine::from),
            cost_usd: self.cost_usd.as_deref(),
            pricing_version: self.pricing_version.map(rfc3339_seconds),
        };
        // Serializing strings, integers, and booleans into memory cannot
        // fail; an empty line is skipped by the sink if it ever did.
        match serde_json::to_string(&line) {
            Ok(mut text) => {
                text.push('\n');
                text
            }
            Err(_) => String::new(),
        }
    }

    /// Logs the event at `info` with its fields flattened.
    pub(crate) fn log(&self) {
        let usage = self.usage;
        tracing::info!(
            timestamp = rfc3339_millis(self.timestamp),
            request_id = %self.request_id,
            attempt_id = %self.attempt_id,
            attempt = self.attempt,
            key_id = &*self.key_id,
            organization = self.organization.as_deref(),
            team = self.team.as_deref(),
            tag = self.tag.as_deref(),
            route = self.route,
            provider = self.provider,
            mode = self.mode,
            alias = self.alias.as_deref(),
            deployment_model = self.deployment_model.as_deref(),
            rule = self.rule,
            model = self.model.as_deref(),
            status = self.status,
            stream = self.stream,
            outcome = self.outcome.as_str(),
            input_tokens = usage.map(|usage| usage.input_tokens),
            output_tokens = usage.map(|usage| usage.output_tokens),
            cache_read_tokens = usage.map(|usage| usage.cache_read_tokens),
            cache_write_tokens = usage.map(|usage| usage.cache_write_tokens),
            cost_usd = self.cost_usd.as_deref(),
            pricing_version = self.pricing_version.map(rfc3339_seconds),
            "Usage recorded",
        );
    }
}

/// Formats a time as RFC 3339 UTC with milliseconds (truncated), such as
/// `2026-12-10T12:00:00.123Z`. Times before the Unix epoch format as the epoch.
pub(crate) fn rfc3339_millis(time: SystemTime) -> String {
    let (date, millis) = civil(time);
    format!("{date}.{millis:03}Z")
}

/// Formats a pricing version as RFC 3339, preserving fractional seconds.
/// Times before the Unix epoch format as the epoch.
pub(crate) fn rfc3339_seconds(time: SystemTime) -> String {
    crate::catalog::time::format_rfc3339(time.max(UNIX_EPOCH))
}

/// Returns `YYYY-MM-DDTHH:MM:SS` and the millisecond part.
fn civil(time: SystemTime) -> (String, u32) {
    let elapsed = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = elapsed.as_secs();
    let (days, day_seconds) = (seconds / 86_400, seconds % 86_400);
    let (year, month, day) = civil_from_days(days);
    let date = format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        day_seconds / 3_600,
        day_seconds % 3_600 / 60,
        day_seconds % 60,
    );
    (date, elapsed.subsec_millis())
}

/// Converts days since 1970-01-01 to a proleptic Gregorian date.
///
/// This is Howard Hinnant's `civil_from_days`, restricted to non-negative
/// day counts so that it needs only unsigned arithmetic.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let shifted = days + 719_468;
    let era = shifted / 146_097;
    let day_of_era = shifted % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::test_logs::{LogBuffer, is_isolated_child};

    fn at(seconds: u64, millis: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds) + Duration::from_millis(millis)
    }

    // 2026-12-10T12:00:00Z
    const DECEMBER_10: u64 = 1_796_904_000;
    // 2026-01-01T00:00:00Z
    const NEW_YEAR: u64 = 1_767_225_600;

    fn full_event() -> UsageEvent {
        UsageEvent {
            timestamp: at(DECEMBER_10, 123),
            request_id: Uuid::from_u128(0x0123_4567_89ab_4cde_8f01_2345_6789_abcd),
            attempt_id: Uuid::from_u128(0xfedc_ba98_7654_4321_8fed_cba9_8765_4321),
            attempt: 2,
            key_id: Arc::from("search-prod"),
            organization: Some(Arc::from("acme")),
            team: Some(Arc::from("search")),
            tag: None,
            route: "chat_completions",
            provider: "anthropic",
            mode: "translated",
            alias: Some(Arc::from("fast")),
            deployment_model: Some(Arc::from("claude-haiku-5-5")),
            rule: Some(1),
            model: Some("claude-haiku-5-5".to_owned()),
            status: 200,
            stream: true,
            outcome: Outcome::Completed,
            usage: Some(Usage {
                input_tokens: 12,
                output_tokens: 40,
                cache_read_tokens: 3,
                cache_write_tokens: 4,
            }),
            cost_usd: Some("0.000215".to_owned()),
            cost: Some(215_000_000),
            pricing_version: Some(at(NEW_YEAR, 0)),
        }
    }

    fn minimal_event() -> UsageEvent {
        UsageEvent {
            timestamp: UNIX_EPOCH,
            request_id: Uuid::nil(),
            attempt_id: Uuid::nil(),
            attempt: 1,
            key_id: Arc::from("static"),
            organization: None,
            team: None,
            tag: None,
            route: "messages",
            provider: "openai",
            mode: "native",
            alias: None,
            deployment_model: None,
            rule: None,
            model: None,
            status: 502,
            stream: false,
            outcome: Outcome::Incomplete,
            usage: None,
            cost_usd: None,
            cost: None,
            pricing_version: None,
        }
    }

    #[test]
    fn full_event_serializes_in_schema_order() {
        assert_eq!(
            full_event().to_json_line(),
            concat!(
                r#"{"type":"usage","version":1,"timestamp":"2026-12-10T12:00:00.123Z","#,
                r#""request_id":"01234567-89ab-4cde-8f01-23456789abcd","#,
                r#""attempt_id":"fedcba98-7654-4321-8fed-cba987654321","attempt":2,"#,
                r#""key_id":"search-prod","organization":"acme","team":"search","#,
                r#""route":"chat_completions","provider":"anthropic","mode":"translated","#,
                r#""alias":"fast","deployment_model":"claude-haiku-5-5","rule":1,"#,
                r#""model":"claude-haiku-5-5","#,
                r#""status":200,"stream":true,"outcome":"completed","#,
                r#""usage":{"input_tokens":12,"output_tokens":40,"cache_read_tokens":3,"cache_write_tokens":4},"#,
                r#""cost_usd":"0.000215","pricing_version":"2026-01-01T00:00:00Z"}"#,
                "\n",
            )
        );
    }

    #[test]
    fn minimal_event_omits_routing_fields_and_nulls_the_rest() {
        assert_eq!(
            minimal_event().to_json_line(),
            concat!(
                r#"{"type":"usage","version":1,"timestamp":"1970-01-01T00:00:00.000Z","#,
                r#""request_id":"00000000-0000-0000-0000-000000000000","#,
                r#""attempt_id":"00000000-0000-0000-0000-000000000000","attempt":1,"#,
                r#""key_id":"static","organization":null,"team":null,"#,
                r#""route":"messages","provider":"openai","mode":"native","#,
                r#""model":null,"status":502,"stream":false,"outcome":"incomplete","#,
                r#""usage":null,"cost_usd":null,"pricing_version":null}"#,
                "\n",
            )
        );
    }

    #[test]
    fn strings_are_escaped_and_lines_stay_single() {
        let mut event = minimal_event();
        event.key_id = Arc::from("quote\"back\\slash\nnew\u{1}line");
        event.model = Some("tab\there".to_owned());
        let line = event.to_json_line();

        assert_eq!(line.matches('\n').count(), 1);
        assert!(line.ends_with('\n'));
        assert!(line.contains(r#""key_id":"quote\"back\\slash\nnew\u0001line""#));
        assert!(line.contains(r#""model":"tab\there""#));
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["key_id"], "quote\"back\\slash\nnew\u{1}line");
    }

    #[test]
    fn timestamps_format_as_rfc3339_utc() {
        for (time, millis, version) in [
            (
                UNIX_EPOCH,
                "1970-01-01T00:00:00.000Z",
                "1970-01-01T00:00:00Z",
            ),
            (
                UNIX_EPOCH - Duration::from_secs(1),
                "1970-01-01T00:00:00.000Z",
                "1970-01-01T00:00:00Z",
            ),
            (
                at(NEW_YEAR, 0),
                "2026-01-01T00:00:00.000Z",
                "2026-01-01T00:00:00Z",
            ),
            (
                at(DECEMBER_10, 123),
                "2026-12-10T12:00:00.123Z",
                "2026-12-10T12:00:00.123Z",
            ),
            (
                at(DECEMBER_10, 500),
                "2026-12-10T12:00:00.500Z",
                "2026-12-10T12:00:00.5Z",
            ),
            // 2024-02-29T23:59:59.999Z, a leap day.
            (
                at(1_709_251_199, 999),
                "2024-02-29T23:59:59.999Z",
                "2024-02-29T23:59:59.999Z",
            ),
            // 2000-02-29 (a 400-year leap day) and the following day.
            (
                at(951_782_400, 0),
                "2000-02-29T00:00:00.000Z",
                "2000-02-29T00:00:00Z",
            ),
            (
                at(951_868_800, 0),
                "2000-03-01T00:00:00.000Z",
                "2000-03-01T00:00:00Z",
            ),
            // 2100 is not a leap year: 2100-02-28 is followed by 2100-03-01.
            (
                at(4_107_456_000, 0),
                "2100-02-28T00:00:00.000Z",
                "2100-02-28T00:00:00Z",
            ),
            (
                at(4_107_542_400, 0),
                "2100-03-01T00:00:00.000Z",
                "2100-03-01T00:00:00Z",
            ),
            (
                at(1_735_689_599, 0),
                "2024-12-31T23:59:59.000Z",
                "2024-12-31T23:59:59Z",
            ),
        ] {
            assert_eq!(rfc3339_millis(time), millis);
            assert_eq!(rfc3339_seconds(time), version);
        }
    }

    #[test]
    fn sub_millisecond_precision_is_truncated() {
        let time = at(DECEMBER_10, 0) + Duration::from_nanos(123_999_999);
        assert_eq!(rfc3339_millis(time), "2026-12-10T12:00:00.123Z");
        assert_eq!(rfc3339_seconds(time), "2026-12-10T12:00:00.123999999Z");
        let time = at(DECEMBER_10, 0) + Duration::from_nanos(999_999_999);
        assert_eq!(rfc3339_millis(time), "2026-12-10T12:00:00.999Z");
        assert_eq!(rfc3339_seconds(time), "2026-12-10T12:00:00.999999999Z");
    }

    fn logged_events(log: &LogBuffer) -> Vec<Value> {
        log.text()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["fields"]["message"] == "Usage recorded")
            .collect()
    }

    #[test]
    fn log_flattens_all_fields() {
        if !is_isolated_child("metering::event::tests::log_flattens_all_fields") {
            return;
        }
        let log = LogBuffer::default();
        tracing::dispatcher::with_default(&log.subscriber(), || {
            full_event().log();
            minimal_event().log();
        });
        let events = logged_events(&log);
        assert_eq!(events.len(), 2);

        assert_eq!(events[0]["level"], "INFO");
        assert_eq!(
            events[0]["fields"],
            json!({
                "message": "Usage recorded",
                "timestamp": "2026-12-10T12:00:00.123Z",
                "request_id": "01234567-89ab-4cde-8f01-23456789abcd",
                "attempt_id": "fedcba98-7654-4321-8fed-cba987654321",
                "attempt": 2,
                "key_id": "search-prod",
                "organization": "acme",
                "team": "search",
                "route": "chat_completions",
                "provider": "anthropic",
                "mode": "translated",
                "alias": "fast",
                "deployment_model": "claude-haiku-5-5",
                "rule": 1,
                "model": "claude-haiku-5-5",
                "status": 200,
                "stream": true,
                "outcome": "completed",
                "input_tokens": 12,
                "output_tokens": 40,
                "cache_read_tokens": 3,
                "cache_write_tokens": 4,
                "cost_usd": "0.000215",
                "pricing_version": "2026-01-01T00:00:00Z",
            })
        );
        assert_eq!(
            events[1]["fields"],
            json!({
                "message": "Usage recorded",
                "timestamp": "1970-01-01T00:00:00.000Z",
                "request_id": "00000000-0000-0000-0000-000000000000",
                "attempt_id": "00000000-0000-0000-0000-000000000000",
                "attempt": 1,
                "key_id": "static",
                "route": "messages",
                "provider": "openai",
                "mode": "native",
                "status": 502,
                "stream": false,
                "outcome": "incomplete",
            })
        );
    }
}
