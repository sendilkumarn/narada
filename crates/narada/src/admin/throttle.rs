//! Throttling of failed admin authentication per peer address.
//!
//! Each address that presents an invalid credential gets a fixed window
//! starting at its first failure. After [`MAX_FAILURES`] failures within the
//! window, every admin request from that address is refused until the window
//! ends. Requests without a credential are not counted: they guess nothing,
//! and browsers make some (a favicon) on their own.
//!
//! State is bounded: at most [`MAX_TRACKED`] addresses, evicting the one
//! whose window started first. Expired windows are dropped as new failures
//! arrive.

use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use tokio::time::Instant;
use uuid::Uuid;

use super::AdminError;

/// Failed authentications from one address that a window allows.
pub(super) const MAX_FAILURES: u32 = 10;
/// The length of a window.
pub(super) const WINDOW: Duration = Duration::from_secs(60);
/// The most addresses tracked at once.
pub(super) const MAX_TRACKED: usize = 10_000;

/// Failed authentication windows by peer address.
pub(super) struct Throttle {
    state: Mutex<Windows>,
    max_failures: u32,
    window: Duration,
    max_tracked: usize,
}

#[derive(Default)]
struct Windows {
    entries: HashMap<IpAddr, Entry>,
    /// Addresses by window start; `seq` orders equal instants.
    order: BTreeMap<(Instant, u64), IpAddr>,
    seq: u64,
}

struct Entry {
    started: Instant,
    failures: u32,
}

impl Default for Throttle {
    fn default() -> Self {
        Self::new(MAX_FAILURES, WINDOW, MAX_TRACKED)
    }
}

impl Throttle {
    pub(super) fn new(max_failures: u32, window: Duration, max_tracked: usize) -> Self {
        Self {
            state: Mutex::default(),
            max_failures,
            window,
            max_tracked,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Windows> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The time until `address` may authenticate again, if it is throttled.
    pub(super) fn retry_after(&self, address: IpAddr, now: Instant) -> Option<Duration> {
        let state = self.lock();
        let entry = state.entries.get(&address)?;
        let ends = entry.started + self.window;
        (entry.failures >= self.max_failures && now < ends).then(|| ends - now)
    }

    /// Counts a failed authentication from `address`.
    pub(super) fn record_failure(&self, address: IpAddr, now: Instant) {
        let window = self.window;
        let mut state = self.lock();
        let state = &mut *state;
        // Windows end in the order they started.
        while let Some(entry) = state.order.first_entry() {
            if entry.key().0 + window > now {
                break;
            }
            let address = entry.remove();
            state.entries.remove(&address);
        }
        if let Some(entry) = state.entries.get_mut(&address) {
            entry.failures = entry.failures.saturating_add(1);
            return;
        }
        if state.entries.len() >= self.max_tracked
            && let Some((_, oldest)) = state.order.pop_first()
        {
            state.entries.remove(&oldest);
        }
        let seq = state.seq;
        state.seq = state.seq.wrapping_add(1);
        state.order.insert((now, seq), address);
        state.entries.insert(
            address,
            Entry {
                started: now,
                failures: 1,
            },
        );
    }

    /// The number of tracked addresses.
    #[cfg(test)]
    pub(super) fn tracked(&self) -> usize {
        let state = self.lock();
        debug_assert_eq!(state.entries.len(), state.order.len());
        debug_assert!(state.order.iter().all(|((started, _), address)| {
            state
                .entries
                .get(address)
                .is_some_and(|entry| entry.started == *started)
        }));
        state.entries.len()
    }
}

/// Refuses throttled peers before authentication and counts the failures
/// of requests that presented a credential. Without the peer address (only
/// in-process tests), requests are not throttled.
pub(super) async fn throttle(
    State(throttle): State<Arc<Throttle>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(address) = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(address)| address.ip().to_canonical())
    else {
        return next.run(request).await;
    };
    if let Some(wait) = throttle.retry_after(address, Instant::now()) {
        tracing::info!(
            request_id = request
                .extensions()
                .get::<Uuid>()
                .map(tracing::field::display),
            "Admin request throttled"
        );
        return AdminError::Throttled {
            retry_after_seconds: whole_seconds(wait),
        }
        .into_response();
    }
    let presented = request.headers().contains_key(header::AUTHORIZATION);
    let response = next.run(request).await;
    if presented && response.status() == StatusCode::UNAUTHORIZED {
        throttle.record_failure(address, Instant::now());
    }
    response
}

/// `wait` rounded up to whole seconds, at least 1.
fn whole_seconds(wait: Duration) -> u64 {
    let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
    seconds.max(1)
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    fn ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, last))
    }

    #[test]
    fn the_eleventh_attempt_in_a_window_is_refused_until_it_ends() {
        let throttle = Throttle::default();
        let start = Instant::now();
        for _ in 0..MAX_FAILURES - 1 {
            throttle.record_failure(ip(1), start);
        }
        assert_eq!(throttle.retry_after(ip(1), start), None);
        let later = start + Duration::from_secs(15);
        throttle.record_failure(ip(1), later);
        assert_eq!(
            throttle.retry_after(ip(1), later),
            Some(Duration::from_secs(45))
        );
        // The window is fixed: it began with the first failure.
        let almost = start + WINDOW - Duration::from_millis(1);
        assert_eq!(
            throttle.retry_after(ip(1), almost),
            Some(Duration::from_millis(1))
        );
        assert_eq!(throttle.retry_after(ip(1), start + WINDOW), None);
        // Other addresses are unaffected.
        assert_eq!(throttle.retry_after(ip(2), later), None);
    }

    #[test]
    fn a_new_window_starts_after_the_old_one_ends() {
        let throttle = Throttle::default();
        let start = Instant::now();
        for _ in 0..MAX_FAILURES {
            throttle.record_failure(ip(1), start);
        }
        let next = start + WINDOW;
        throttle.record_failure(ip(1), next);
        assert_eq!(throttle.retry_after(ip(1), next), None);
        assert_eq!(throttle.tracked(), 1);
        for _ in 1..MAX_FAILURES {
            throttle.record_failure(ip(1), next);
        }
        assert_eq!(throttle.retry_after(ip(1), next), Some(WINDOW));
    }

    #[test]
    fn the_oldest_window_is_evicted_at_capacity() {
        let throttle = Throttle::new(2, WINDOW, 3);
        let start = Instant::now();
        for (offset, last) in [(0, 1), (1, 2), (2, 3)] {
            let at = start + Duration::from_secs(offset);
            throttle.record_failure(ip(last), at);
            throttle.record_failure(ip(last), at);
        }
        assert_eq!(throttle.tracked(), 3);
        let now = start + Duration::from_secs(3);
        throttle.record_failure(ip(4), now);
        assert_eq!(throttle.tracked(), 3);
        // The first address lost its window; the others keep theirs.
        assert_eq!(throttle.retry_after(ip(1), now), None);
        assert!(throttle.retry_after(ip(2), now).is_some());
        assert!(throttle.retry_after(ip(3), now).is_some());
        // Counting an existing address evicts nothing.
        throttle.record_failure(ip(4), now);
        assert_eq!(throttle.tracked(), 3);
        assert!(throttle.retry_after(ip(4), now).is_some());
    }

    #[test]
    fn expired_windows_are_dropped_and_state_stays_bounded() {
        let throttle = Throttle::default();
        let start = Instant::now();
        for index in 0..u32::try_from(MAX_TRACKED).unwrap() + 500 {
            let address = IpAddr::V6(std::net::Ipv6Addr::from(u128::from(index)));
            throttle.record_failure(address, start);
        }
        assert_eq!(throttle.tracked(), MAX_TRACKED);
        throttle.record_failure(ip(1), start + WINDOW);
        assert_eq!(throttle.tracked(), 1);
    }

    #[test]
    fn retry_after_rounds_up_to_whole_seconds() {
        assert_eq!(whole_seconds(Duration::ZERO), 1);
        assert_eq!(whole_seconds(Duration::from_millis(1)), 1);
        assert_eq!(whole_seconds(Duration::from_secs(45)), 45);
        assert_eq!(whole_seconds(Duration::from_millis(44_001)), 45);
    }
}
