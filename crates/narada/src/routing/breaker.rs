//! Per-deployment circuit breakers (section 7).

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

use super::outcome::Outcome;

#[derive(Clone, Copy)]
pub(crate) struct BreakerSettings {
    pub(crate) failure_threshold: u32,
    pub(crate) cooldown: Duration,
}

#[derive(Clone)]
pub(crate) struct Breaker {
    settings: BreakerSettings,
    state: Arc<Mutex<State>>,
}

struct State {
    phase: Phase,
    generation: u64,
}

enum Phase {
    Closed { failures: u32 },
    Open { since: Instant },
    HalfOpen { probing: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

impl Breaker {
    pub(crate) fn new(settings: BreakerSettings) -> Self {
        Self {
            settings,
            state: Arc::new(Mutex::new(State {
                phase: Phase::Closed { failures: 0 },
                generation: 0,
            })),
        }
    }

    pub(crate) fn state(&self) -> BreakerState {
        match self.current_state().phase {
            Phase::Closed { .. } => BreakerState::Closed,
            Phase::Open { .. } => BreakerState::Open,
            Phase::HalfOpen { .. } => BreakerState::HalfOpen,
        }
    }

    /// Acquires a permit if the breaker is closed or a probe slot is free.
    pub(crate) fn try_acquire(&self) -> Option<Permit> {
        let mut state = self.current_state();
        let kind = match &mut state.phase {
            Phase::Closed { .. } => PermitKind::Closed(state.generation),
            Phase::HalfOpen { probing } if !*probing => {
                *probing = true;
                PermitKind::Probe
            }
            Phase::Open { .. } | Phase::HalfOpen { .. } => return None,
        };
        Some(Permit {
            breaker: self.clone(),
            kind: Some(kind),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => PoisonError::into_inner(poisoned),
        }
    }

    fn current_state(&self) -> MutexGuard<'_, State> {
        let mut state = self.lock();
        if let Phase::Open { since } = state.phase
            && since.elapsed() >= self.settings.cooldown
        {
            state.phase = Phase::HalfOpen { probing: false };
        }
        state
    }
}

enum PermitKind {
    Closed(u64),
    Probe,
}

/// Held for the duration of one attempt.
pub(crate) struct Permit {
    breaker: Breaker,
    kind: Option<PermitKind>,
}

impl Permit {
    /// Records the outcome and returns any transition to report.
    pub(crate) fn record(mut self, outcome: Outcome) -> Option<Transition> {
        let kind = self.kind.take()?;
        let mut state = self.breaker.lock();
        match kind {
            PermitKind::Closed(generation) => {
                // Attempts from an earlier closed period may finish even after a
                // successful probe. Only count outcomes from the current period.
                if generation != state.generation {
                    return None;
                }
                let Phase::Closed { failures } = &mut state.phase else {
                    return None;
                };
                if outcome == Outcome::Final {
                    *failures = 0;
                    return None;
                }

                *failures = failures.saturating_add(1);
                if *failures < self.breaker.settings.failure_threshold {
                    return None;
                }

                state.generation = state.generation.wrapping_add(1);
                state.phase = Phase::Open {
                    since: Instant::now(),
                };
                Some(Transition::Opened)
            }
            PermitKind::Probe => match outcome {
                Outcome::Final => {
                    state.phase = Phase::Closed { failures: 0 };
                    Some(Transition::Closed)
                }
                Outcome::Retryable => {
                    state.phase = Phase::Open {
                        since: Instant::now(),
                    };
                    Some(Transition::Opened)
                }
            },
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(PermitKind::Probe) = self.kind
            && let Phase::HalfOpen { probing } = &mut self.breaker.lock().phase
        {
            *probing = false;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transition {
    Opened,
    Closed,
}

#[cfg(test)]
mod tests {
    use tokio::{sync::Barrier, time::advance};

    use super::*;

    const COOLDOWN: Duration = Duration::from_secs(30);

    fn breaker(failure_threshold: u32) -> Breaker {
        Breaker::new(BreakerSettings {
            failure_threshold,
            cooldown: COOLDOWN,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn final_resets_the_count_and_cooldown_allows_a_probe() {
        let breaker = breaker(2);
        let retry = || breaker.try_acquire().unwrap().record(Outcome::Retryable);

        assert_eq!(breaker.state(), BreakerState::Closed);
        assert_eq!(retry(), None);
        assert_eq!(breaker.try_acquire().unwrap().record(Outcome::Final), None);
        assert_eq!(retry(), None);
        assert_eq!(retry(), Some(Transition::Opened));
        assert_eq!(breaker.state(), BreakerState::Open);
        assert!(breaker.try_acquire().is_none());

        advance(COOLDOWN - Duration::from_millis(1)).await;
        assert_eq!(breaker.state(), BreakerState::Open);
        assert!(breaker.try_acquire().is_none());
        advance(Duration::from_millis(1)).await;
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert_eq!(
            breaker.try_acquire().unwrap().record(Outcome::Final),
            Some(Transition::Closed)
        );
        assert_eq!(breaker.state(), BreakerState::Closed);
        assert_eq!(retry(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_probe_restarts_the_cooldown() {
        let breaker = breaker(1);
        let retry = || breaker.try_acquire().unwrap().record(Outcome::Retryable);

        assert_eq!(retry(), Some(Transition::Opened));
        advance(COOLDOWN).await;
        assert_eq!(retry(), Some(Transition::Opened));
        advance(COOLDOWN - Duration::from_secs(1)).await;
        assert!(breaker.try_acquire().is_none());
        advance(Duration::from_secs(1)).await;
        assert!(breaker.try_acquire().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_acquirers_only_get_one_probe_and_drop_releases_it() {
        let breaker = breaker(1);
        assert_eq!(
            breaker.try_acquire().unwrap().record(Outcome::Retryable),
            Some(Transition::Opened)
        );
        advance(COOLDOWN).await;

        let start = Barrier::new(2);
        let acquire = || async {
            start.wait().await;
            breaker.try_acquire()
        };
        let (first, second) = tokio::join!(acquire(), acquire());
        assert_ne!(first.is_some(), second.is_some());
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert!(breaker.try_acquire().is_none());

        drop((first, second));
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert!(breaker.try_acquire().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn late_closed_outcomes_cannot_affect_open_or_later_closed_periods() {
        let breaker = breaker(1);
        let late_final = breaker.try_acquire().unwrap();
        let late_while_probing = breaker.try_acquire().unwrap();
        let late_after_probe = breaker.try_acquire().unwrap();
        assert_eq!(
            breaker.try_acquire().unwrap().record(Outcome::Retryable),
            Some(Transition::Opened)
        );

        assert_eq!(late_final.record(Outcome::Final), None);
        assert_eq!(breaker.state(), BreakerState::Open);
        advance(COOLDOWN).await;
        let probe = breaker.try_acquire().unwrap();
        assert_eq!(late_while_probing.record(Outcome::Retryable), None);
        assert!(breaker.try_acquire().is_none());
        assert_eq!(probe.record(Outcome::Final), Some(Transition::Closed));
        assert_eq!(late_after_probe.record(Outcome::Retryable), None);
        assert_eq!(breaker.state(), BreakerState::Closed);
    }
}
