//! Opt-in bounded in-memory response cache for deterministic non-streaming
//! Chat Completions requests (`temperature == 0`).
//!
//! Entries are tenant-scoped (keyed by SHA-256 of tenant identity + request
//! JSON), TTL-bounded, entry-size-bounded, and capped in entry count.

use std::{
    collections::{HashMap, VecDeque},
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes, HttpBody},
    http::{HeaderMap, header},
    response::Response,
};
use hyper::body::{Frame, SizeHint};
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
    /// Exactly the keys of `order`.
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
    ///
    /// `rule` is the applied routing rule, which can depend on request headers
    /// that are not in the body. `per_key` scopes entries to one gateway key
    /// instead of its team, for plugins whose decisions can depend on the key.
    pub(crate) fn cache_key(
        &self,
        principal: &Principal,
        headers: &HeaderMap,
        body: &[u8],
        rule: Option<usize>,
        per_key: bool,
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
        ctx.update(b"narada-cache-v2\0");
        if let Some(org) = principal.organization() {
            ctx.update(b"org:");
            ctx.update(org.as_bytes());
            if per_key {
                ctx.update(b"\0key:");
                ctx.update(principal.key_id().as_bytes());
            }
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
        if let Some(rule) = rule {
            ctx.update(b"rule:");
            ctx.update(rule.to_string().as_bytes());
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
        state.remove_expired(now);
        state.entries.get(key).map(|entry| entry.body.clone())
    }

    pub(crate) fn insert(&self, key: [u8; 32], body: Bytes) {
        self.insert_at(key, body, Instant::now());
    }

    fn insert_at(&self, key: [u8; 32], body: Bytes, now: Instant) {
        if body.len() > self.settings.max_entry_bytes || self.settings.max_entries == 0 {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.remove_expired(now);
        // A concurrent identical request already filled the entry.
        if state.entries.contains_key(&key) {
            return;
        }
        while state.entries.len() >= self.settings.max_entries {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        state.entries.insert(
            key,
            Entry {
                body,
                expires_at: now + self.settings.ttl,
            },
        );
        state.order.push_back(key);
    }

    /// Returns `response` with its body copied into the cache under `key` as
    /// it streams to the client. Only a body that ends normally within
    /// `max_entry_bytes` is stored; larger bodies pass through unchanged.
    pub(crate) fn fill(self: &Arc<Self>, key: [u8; 32], response: Response) -> Response {
        response.map(|body| {
            Body::new(FillBody {
                body,
                fill: Some(Fill {
                    cache: Arc::clone(self),
                    key,
                    bytes: Vec::new(),
                }),
            })
        })
    }
}

impl State {
    /// Drops expired entries. The TTL is constant and entries are never
    /// refreshed, so insertion order is also expiry order.
    fn remove_expired(&mut self, now: Instant) {
        while let Some(key) = self.order.front() {
            if self
                .entries
                .get(key)
                .is_some_and(|entry| entry.expires_at > now)
            {
                break;
            }
            self.entries.remove(key);
            self.order.pop_front();
        }
    }
}

struct Fill {
    cache: Arc<ResponseCache>,
    key: [u8; 32],
    bytes: Vec<u8>,
}

struct FillBody {
    body: Body,
    /// `None` once the entry is stored or the body cannot be cached.
    fill: Option<Fill>,
}

impl FillBody {
    fn store(&mut self) {
        if let Some(fill) = self.fill.take() {
            fill.cache.insert(fill.key, Bytes::from(fill.bytes));
        }
    }
}

impl HttpBody for FillBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => {
                if let (Some(data), Some(fill)) = (frame.data_ref(), &mut self.fill) {
                    if data.len() > fill.cache.settings.max_entry_bytes - fill.bytes.len() {
                        self.fill = None;
                    } else {
                        fill.bytes.extend_from_slice(data);
                    }
                }
                // Hyper may not poll again after the last frame.
                if self.body.is_end_stream() {
                    self.store();
                }
            }
            Some(Err(_)) => self.fill = None,
            None => self.store(),
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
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
        let k_a = cache.cache_key(&p_a, &headers, det, None, false).unwrap();
        let k_b = cache.cache_key(&p_b, &headers, det, None, false).unwrap();
        assert_ne!(k_a, k_b, "tenants must never share cached responses");

        // A routing rule and, when asked, the gateway key separate entries.
        assert_ne!(
            Some(k_a),
            cache.cache_key(&p_a, &headers, det, Some(0), false)
        );
        assert_ne!(Some(k_a), cache.cache_key(&p_a, &headers, det, None, true));

        // Non-zero temperature or missing temperature is not cached.
        assert!(
            cache
                .cache_key(
                    &p_a,
                    &headers,
                    br#"{"model":"gpt-5","temperature":0.7,"messages":[]}"#,
                    None,
                    false,
                )
                .is_none()
        );
        assert!(
            cache
                .cache_key(
                    &p_a,
                    &headers,
                    br#"{"model":"gpt-5","messages":[]}"#,
                    None,
                    false
                )
                .is_none()
        );
        // Streaming is not cached.
        assert!(
            cache
                .cache_key(
                    &p_a,
                    &headers,
                    br#"{"model":"gpt-5","temperature":0,"stream":true,"messages":[]}"#,
                    None,
                    false,
                )
                .is_none()
        );
        // Cache-Control: no-store bypasses cache.
        let mut no_store = HeaderMap::new();
        no_store.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        assert!(cache.cache_key(&p_a, &no_store, det, None, false).is_none());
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
    fn expired_keys_do_not_accumulate_or_evict_fresh_entries() {
        let cache = ResponseCache::new(CacheSettings {
            max_entries: 2,
            max_entry_bytes: 16,
            ttl: Duration::from_secs(10),
        });
        let mut now = Instant::now();
        let (k1, k2) = ([1u8; 32], [2u8; 32]);
        for _ in 0..100 {
            cache.insert_at(k1, Bytes::from_static(b"one"), now);
            now += Duration::from_secs(11);
            assert!(cache.get_at(&k1, now).is_none());
        }
        cache.insert_at(k1, Bytes::from_static(b"one"), now);
        cache.insert_at(k2, Bytes::from_static(b"two"), now);
        assert!(cache.get_at(&k1, now).is_some());
        assert!(cache.get_at(&k2, now).is_some());
        assert_eq!(cache.state.lock().unwrap().order.len(), 2);
    }

    #[tokio::test]
    async fn fill_stores_complete_small_bodies_and_passes_large_ones_through() {
        let cache = Arc::new(ResponseCache::new(CacheSettings {
            max_entries: 4,
            max_entry_bytes: 8,
            ttl: Duration::from_secs(60),
        }));
        for (key, body, stored) in [
            ([1u8; 32], "small", true),
            ([2u8; 32], "far too large", false),
        ] {
            let response = cache.fill(key, Response::new(Body::from(body)));
            assert!(cache.get(&key).is_none(), "stored before the body ended");
            let bytes = axum::body::to_bytes(response.into_body(), 64)
                .await
                .unwrap();
            assert_eq!(bytes, body);
            assert_eq!(cache.get(&key).is_some(), stored);
        }
        // An abandoned body is never stored.
        drop(cache.fill([3u8; 32], Response::new(Body::from("partial"))));
        assert!(cache.get(&[3u8; 32]).is_none());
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
