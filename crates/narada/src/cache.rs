//! Opt-in bounded in-memory response cache for deterministic non-streaming
//! Chat Completions requests (`temperature == 0`).
//!
//! Entries are tenant-scoped (keyed by SHA-256 of tenant identity + request
//! JSON), TTL-bounded, entry-size-bounded, and capped in entry count.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    http::{HeaderMap, header},
};
use ring::digest;
use serde_json::Value;

use crate::access::principal::Principal;

pub(crate) const CACHE_STATUS_HEADER: &str = "x-narada-cache";

#[derive(Clone, Copy, Debug)]
pub(crate) struct CacheSettings {
    pub(crate) max_entries: usize,
    pub(crate) max_entry_bytes: usize,
    pub(crate) ttl: Duration,
}

#[derive(Clone)]
struct Entry {
    body: Bytes,
    expires_at: Instant,
}

struct State {
    entries: HashMap<[u8; 32], Entry>,
    order: VecDeque<[u8; 32]>,
}

/// Thread-safe bounded response cache.
pub(crate) struct ResponseCache {
    settings: CacheSettings,
    state: Mutex<State>,
}

impl ResponseCache {
    pub(crate) fn new(settings: CacheSettings) -> Self {
        Self {
            settings,
            state: Mutex::new(State {
                entries: HashMap::with_capacity(settings.max_entries.min(1024)),
                order: VecDeque::with_capacity(settings.max_entries.min(1024)),
            }),
        }
    }

    /// Computes a tenant-scoped cache key if `body` and `headers` qualify for
    /// deterministic caching (`temperature == 0`, non-streaming, no `no-store`
    /// or `no-cache` opt-out header).
    pub(crate) fn cache_key(
        &self,
        principal: &Principal,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Option<[u8; 32]> {
        if client_disables_cache(headers) {
            return None;
        }
        let value: Value = serde_json::from_slice(body).ok()?;
        let obj = value.as_object()?;
        // Never cache streaming responses.
        if obj.get("stream").and_then(Value::as_bool) == Some(true) {
            return None;
        }
        // Only cache explicitly deterministic requests (`temperature == 0`).
        let temp = obj.get("temperature")?.as_f64()?;
        if temp != 0.0 {
            return None;
        }

        let mut ctx = digest::Context::new(&digest::SHA256);
        ctx.update(b"narada-cache-v1\0");
        if let Some(org) = principal.organization() {
            ctx.update(b"org:");
            ctx.update(org.as_bytes());
        } else {
            ctx.update(b"key:");
            ctx.update(principal.key_id().as_bytes());
        }
        ctx.update(b"\0");
        if let Some(team) = principal.team() {
            ctx.update(b"team:");
            ctx.update(team.as_bytes());
        }
        ctx.update(b"\0");
        // Canonical JSON encoding via `serde_json` (sorted keys by default with BTreeMap,
        // `to_string()` is deterministic for serde_json::Map).
        ctx.update(value.to_string().as_bytes());
        let hash = ctx.finish();
        let mut key = [0u8; 32];
        key.copy_from_slice(hash.as_ref());
        Some(key)
    }

    pub(crate) fn get(&self, key: &[u8; 32]) -> Option<Bytes> {
        self.get_at(key, Instant::now())
    }

    fn get_at(&self, key: &[u8; 32], now: Instant) -> Option<Bytes> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = state.entries.get(key)?;
        if entry.expires_at <= now {
            state.entries.remove(key);
            return None;
        }
        Some(entry.body.clone())
    }

    pub(crate) fn insert(&self, key: [u8; 32], body: Bytes) {
        self.insert_at(key, body, Instant::now());
    }

    fn insert_at(&self, key: [u8; 32], body: Bytes, now: Instant) {
        if body.len() > self.settings.max_entry_bytes || self.settings.max_entries == 0 {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        // Evict oldest entries if at capacity.
        while state.entries.len() >= self.settings.max_entries && !state.entries.contains_key(&key)
        {
            if let Some(oldest) = state.order.pop_front() {
                state.entries.remove(&oldest);
            } else {
                break;
            }
        }
        let existed = state
            .entries
            .insert(
                key,
                Entry {
                    body,
                    expires_at: now + self.settings.ttl,
                },
            )
            .is_some();
        if !existed {
            state.order.push_back(key);
        }
    }
}

fn client_disables_cache(headers: &HeaderMap) -> bool {
    let has_opt_out = |name: &str| {
        headers
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|v| {
                let lower = v.to_ascii_lowercase();
                lower.contains("no-store") || lower.contains("no-cache")
            })
    };
    has_opt_out(header::CACHE_CONTROL.as_str()) || has_opt_out("x-narada-cache-control")
}

/// Extracts and validates an optional custom usage attribution tag from
/// `x-narada-tag` or `x-narada-user`.
///
/// Allowed: 1 to 64 ASCII characters from `[A-Za-z0-9._:@/-]`. Invalid or
/// oversized values are silently ignored so untrusted client headers never
/// pollute logs or fail requests.
pub(crate) fn extract_usage_tag(headers: &HeaderMap) -> Option<String> {
    let raw = headers
        .get("x-narada-tag")
        .or_else(|| headers.get("x-narada-user"))
        .and_then(|v| v.to_str().ok())?
        .trim();
    if !(1..=64).contains(&raw.len()) {
        return None;
    }
    let valid = raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':' | b'@' | b'/'));
    valid.then(|| raw.to_owned())
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn principal_for(org: &str, team: &str) -> Principal {
        Principal::virtual_key(
            "k1".into(),
            org.into(),
            team.into(),
            std::sync::Arc::new(crate::access::policy::Policy::unrestricted()),
        )
    }

    #[test]
    fn cache_key_requires_temperature_zero_non_streaming_and_isolates_tenants() {
        let cache = ResponseCache::new(CacheSettings {
            max_entries: 4,
            max_entry_bytes: 1024,
            ttl: Duration::from_secs(60),
        });
        let p_a = principal_for("acme", "search");
        let p_b = principal_for("globex", "search");
        let headers = HeaderMap::new();

        let det =
            br#"{"model":"gpt-5","temperature":0,"messages":[{"role":"user","content":"hi"}]}"#;
        let k_a = cache.cache_key(&p_a, &headers, det).unwrap();
        let k_b = cache.cache_key(&p_b, &headers, det).unwrap();
        assert_ne!(k_a, k_b, "tenants must never share cached responses");

        // Non-zero temperature or missing temperature is not cached.
        assert!(
            cache
                .cache_key(
                    &p_a,
                    &headers,
                    br#"{"model":"gpt-5","temperature":0.7,"messages":[]}"#
                )
                .is_none()
        );
        assert!(
            cache
                .cache_key(&p_a, &headers, br#"{"model":"gpt-5","messages":[]}"#)
                .is_none()
        );
        // Streaming is not cached.
        assert!(
            cache
                .cache_key(
                    &p_a,
                    &headers,
                    br#"{"model":"gpt-5","temperature":0,"stream":true,"messages":[]}"#
                )
                .is_none()
        );
        // Cache-Control: no-store bypasses cache.
        let mut no_store = HeaderMap::new();
        no_store.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        assert!(cache.cache_key(&p_a, &no_store, det).is_none());
    }

    #[test]
    fn cache_evicts_oldest_respects_ttl_and_max_bytes() {
        let cache = ResponseCache::new(CacheSettings {
            max_entries: 2,
            max_entry_bytes: 16,
            ttl: Duration::from_secs(10),
        });
        let now = Instant::now();
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];
        let k3 = [3u8; 32];

        cache.insert_at(k1, Bytes::from_static(b"one"), now);
        cache.insert_at(k2, Bytes::from_static(b"two"), now);
        // Oversized entry is ignored.
        cache.insert_at(k3, Bytes::from_static(b"01234567890123456789"), now);
        assert!(cache.get_at(&k3, now).is_none());

        // Inserting k3 within byte limit evicts k1.
        cache.insert_at(k3, Bytes::from_static(b"three"), now);
        assert!(cache.get_at(&k1, now).is_none());
        assert_eq!(cache.get_at(&k2, now).as_deref(), Some(b"two".as_slice()));
        assert_eq!(cache.get_at(&k3, now).as_deref(), Some(b"three".as_slice()));

        // TTL expiry hides entries.
        assert!(cache.get_at(&k2, now + Duration::from_secs(11)).is_none());
    }

    #[test]
    fn extract_usage_tag_sanitizes_values() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-narada-tag",
            HeaderValue::from_static("team/app:user_1@co"),
        );
        assert_eq!(extract_usage_tag(&h).as_deref(), Some("team/app:user_1@co"));

        // Falls back to x-narada-user.
        let mut h2 = HeaderMap::new();
        h2.insert("x-narada-user", HeaderValue::from_static("alice-42"));
        assert_eq!(extract_usage_tag(&h2).as_deref(), Some("alice-42"));

        // Rejects spaces, invalid chars, and >64 bytes.
        for bad in ["has space", "bad;value", &"a".repeat(65)] {
            let mut h3 = HeaderMap::new();
            h3.insert("x-narada-tag", HeaderValue::from_str(bad).unwrap());
            assert_eq!(extract_usage_tag(&h3), None, "{bad}");
        }
    }
}
