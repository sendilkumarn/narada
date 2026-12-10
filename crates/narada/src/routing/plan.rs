//! Alias table, eligibility, weighted ordering, and attempt sequencing (sections 4 and 5).

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::providers::capabilities::{Dialect, Operation, Provider};

use super::breaker::{Breaker, BreakerSettings, BreakerState, Permit};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeploymentSpec {
    pub(crate) provider: Provider,
    pub(crate) model: String,
    pub(crate) priority: u8,
    pub(crate) weight: u16,
}

/// Built at startup and on each configuration swap, with breakers shared per
/// (provider, model).
pub(crate) struct AliasTable {
    aliases: HashMap<String, Vec<Deployment>>,
    breaker: BreakerSettings,
}

#[derive(Clone)]
pub(crate) struct Deployment {
    pub(crate) provider: Provider,
    pub(crate) model: Arc<str>,
    priority: u8,
    weight: u16,
    pub(crate) breaker: Breaker,
}

impl Deployment {
    fn serves(&self, operation: Operation) -> bool {
        match operation {
            Operation::ChatCompletions => true,
            Operation::Messages => self.provider.dialect() == Dialect::Anthropic,
        }
    }
}

impl AliasTable {
    pub(crate) fn new(
        aliases: Vec<(String, Vec<DeploymentSpec>)>,
        breaker: BreakerSettings,
    ) -> Self {
        Self::build(aliases, breaker, HashMap::new())
    }

    /// Builds the table for a new configuration with the same breaker
    /// settings. A (provider, model) keeps its breaker state when some alias
    /// keeps a deployment of it; otherwise its breaker starts closed. Plans
    /// and permits from this table keep working, and outcomes recorded on a
    /// kept breaker count in the new table.
    pub(crate) fn reconfigure(&self, aliases: Vec<(String, Vec<DeploymentSpec>)>) -> Self {
        let mut kept = HashMap::new();
        for (alias, specs) in &aliases {
            let Some(previous) = self.aliases.get(alias) else {
                continue;
            };
            for spec in specs {
                if let Some(deployment) = previous.iter().find(|deployment| {
                    deployment.provider == spec.provider && *deployment.model == *spec.model
                }) {
                    kept.entry((deployment.provider, deployment.model.clone()))
                        .or_insert_with(|| deployment.breaker.clone());
                }
            }
        }
        Self::build(aliases, self.breaker, kept)
    }

    /// Builds the table, starting from `breakers` and adding a closed breaker
    /// for every other (provider, model).
    fn build(
        aliases: Vec<(String, Vec<DeploymentSpec>)>,
        breaker: BreakerSettings,
        mut breakers: HashMap<(Provider, Arc<str>), Breaker>,
    ) -> Self {
        let aliases = aliases
            .into_iter()
            .map(|(alias, specs)| {
                let deployments = specs
                    .into_iter()
                    .map(|spec| {
                        let model: Arc<str> = spec.model.into();
                        let breaker = breakers
                            .entry((spec.provider, model.clone()))
                            .or_insert_with(|| Breaker::new(breaker))
                            .clone();
                        Deployment {
                            provider: spec.provider,
                            model,
                            priority: spec.priority,
                            weight: spec.weight,
                            breaker,
                        }
                    })
                    .collect();
                (alias, deployments)
            })
            .collect();
        Self { aliases, breaker }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.aliases.is_empty()
    }

    /// The open breakers of `provider`'s deployments, counting each
    /// (provider, model) once since aliases share its breaker.
    pub(crate) fn open_breakers(&self, provider: Provider) -> usize {
        let mut models: Vec<&str> = self
            .aliases
            .values()
            .flatten()
            .filter(|deployment| {
                deployment.provider == provider && deployment.breaker.state() == BreakerState::Open
            })
            .map(|deployment| &*deployment.model)
            .collect();
        models.sort_unstable();
        models.dedup();
        models.len()
    }

    pub(crate) fn contains(&self, alias: &str) -> bool {
        self.aliases.contains_key(alias)
    }

    /// Returns whether any alias has a deployment eligible for the operation.
    pub(crate) fn serves(&self, operation: Operation) -> bool {
        self.aliases
            .values()
            .flatten()
            .any(|deployment| deployment.serves(operation))
    }

    /// The provider and model of each deployment of `alias` eligible for the
    /// operation, whatever its breaker state.
    pub(crate) fn eligible_models(
        &self,
        alias: &str,
        operation: Operation,
    ) -> impl Iterator<Item = (Provider, &str)> {
        self.aliases
            .get(alias)
            .into_iter()
            .flatten()
            .filter(move |deployment| deployment.serves(operation))
            .map(|deployment| (deployment.provider, &*deployment.model))
    }

    pub(crate) fn plan(
        &self,
        alias: &str,
        operation: Operation,
        rng: &mut impl Rng,
        max_attempts: u32,
    ) -> Result<Plan, PlanError> {
        let mut eligible = self
            .aliases
            .get(alias)
            .ok_or(PlanError::UnknownAlias)?
            .iter()
            .filter(|deployment| deployment.serves(operation))
            .peekable();
        if eligible.peek().is_none() {
            return Err(PlanError::NotEligible);
        }

        let mut deployments: Vec<_> = eligible
            .filter(|deployment| deployment.breaker.state() != BreakerState::Open)
            .cloned()
            .collect();
        if deployments.is_empty() {
            return Err(PlanError::NoneAvailable);
        }

        deployments.sort_by_key(|deployment| deployment.priority);
        for group in deployments.chunk_by_mut(|a, b| a.priority == b.priority) {
            order_by_weight(group, rng);
        }

        Ok(Plan {
            deployments,
            next_index: 0,
            attempts: 0,
            max_attempts,
            attempts_by_deployment: HashMap::new(),
        })
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PlanError {
    #[error("unknown model alias")]
    UnknownAlias,
    #[error("model is not supported on this route")]
    NotEligible,
    #[error("no deployment is currently available")]
    NoneAvailable,
}

pub(crate) trait Rng {
    fn next_u64(&mut self) -> u64;
}

/// OS randomness with a time-derived fallback.
pub(crate) struct OsRng;

impl Rng for OsRng {
    fn next_u64(&mut self) -> u64 {
        match getrandom::u64() {
            Ok(value) => value,
            Err(_) => {
                static SEQUENCE: AtomicU64 = AtomicU64::new(0);
                let mut hasher = DefaultHasher::new();
                SystemTime::now().hash(&mut hasher);
                SEQUENCE.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);
                hasher.finish()
            }
        }
    }
}

fn order_by_weight(mut remaining: &mut [Deployment], rng: &mut impl Rng) {
    let mut total: u64 = remaining.iter().map(|entry| u64::from(entry.weight)).sum();
    while remaining.len() > 1 && total > 0 {
        // Reject the tail that would make some residues occur more often.
        let cutoff = u64::MAX - total.wrapping_neg() % total;
        let mut draw = rng.next_u64();
        while draw > cutoff {
            draw = rng.next_u64();
        }
        let mut ticket = draw % total;
        let Some(index) = remaining.iter().position(|entry| {
            let weight = u64::from(entry.weight);
            if ticket < weight {
                total -= weight;
                true
            } else {
                ticket -= weight;
                false
            }
        }) else {
            break;
        };

        // Move the selection to the front, keeping the remaining order for
        // the next draw.
        remaining[..=index].rotate_right(1);
        remaining = &mut remaining[1..];
    }
}

/// Sequences attempts in plan order up to the request's attempt limit.
pub(crate) struct Plan {
    deployments: Vec<Deployment>,
    next_index: usize,
    attempts: u32,
    max_attempts: u32,
    attempts_by_deployment: HashMap<(Provider, Arc<str>), u32>,
}

pub(crate) struct Attempt {
    pub(crate) deployment: Deployment,
    pub(crate) number: u32,
    pub(crate) backoff: Duration,
    pub(crate) permit: Permit,
}

impl Plan {
    /// Returns the next attempt with an acquired permit. Skipped deployments
    /// consume neither an attempt nor a repeat.
    pub(crate) fn next_attempt(&mut self) -> Option<Attempt> {
        if self.attempts >= self.max_attempts {
            return None;
        }

        for _ in 0..self.deployments.len() {
            let deployment = self.deployments.get(self.next_index)?;
            self.next_index = (self.next_index + 1) % self.deployments.len();
            let Some(permit) = deployment.breaker.try_acquire() else {
                continue;
            };

            let previous = self
                .attempts_by_deployment
                .entry((deployment.provider, deployment.model.clone()))
                .or_default();
            let backoff = match *previous {
                0 => Duration::ZERO,
                repeats => Duration::from_millis(250 << (repeats - 1).min(3)),
            };
            *previous += 1;
            self.attempts += 1;
            return Some(Attempt {
                deployment: deployment.clone(),
                number: self.attempts,
                backoff,
                permit,
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::advance;

    use super::*;
    use crate::routing::{breaker::Transition, outcome::Outcome};

    const COOLDOWN: Duration = Duration::from_secs(30);
    const CHAT: Operation = Operation::ChatCompletions;
    const ALIAS: &str = "alias";

    struct Scripted<const N: usize>(std::array::IntoIter<u64, N>);

    impl<const N: usize> Scripted<N> {
        fn new(draws: [u64; N]) -> Self {
            Self(draws.into_iter())
        }
    }

    impl<const N: usize> Rng for Scripted<N> {
        fn next_u64(&mut self) -> u64 {
            self.0.next().expect("unexpected random draw")
        }
    }

    struct Seeded(u64);

    impl Rng for Seeded {
        fn next_u64(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    fn spec(provider: Provider, model: &str, priority: u8, weight: u16) -> DeploymentSpec {
        DeploymentSpec {
            provider,
            model: model.to_owned(),
            priority,
            weight,
        }
    }

    fn settings() -> BreakerSettings {
        BreakerSettings {
            failure_threshold: 1,
            cooldown: COOLDOWN,
        }
    }

    fn table(specs: Vec<DeploymentSpec>) -> AliasTable {
        AliasTable::new(vec![(ALIAS.to_owned(), specs)], settings())
    }

    #[test]
    fn priorities_precede_weighted_draws_without_replacement() {
        let table = table(vec![
            spec(Provider::OpenAi, "fallback", 1, 1000),
            spec(Provider::OpenAi, "first", 0, 1),
            spec(Provider::Anthropic, "second", 0, 3),
            spec(Provider::OpenAi, "third", 0, 1),
        ]);
        // The first group has weight five, so MAX falls in the rejected tail.
        let mut rng = Scripted::new([u64::MAX, 1, 1]);
        let mut plan = table.plan(ALIAS, CHAT, &mut rng, 4).unwrap();
        for model in ["second", "third", "first", "fallback"] {
            let attempt = plan.next_attempt().unwrap();
            assert_eq!(attempt.deployment.model.as_ref(), model);
            assert_eq!(attempt.backoff, Duration::ZERO);
        }
        assert!(plan.next_attempt().is_none());
    }

    #[test]
    fn weighted_first_choices_follow_the_configured_ratio() {
        let table = table(vec![
            spec(Provider::OpenAi, "heavy", 0, 3),
            spec(Provider::OpenAi, "light", 0, 1),
        ]);
        let mut rng = Seeded(0x1234_5678);
        let mut heavy_count = 0;
        for _ in 0..10_000 {
            let mut plan = table.plan(ALIAS, CHAT, &mut rng, 1).unwrap();
            let attempt = plan.next_attempt().unwrap();
            heavy_count += u32::from(attempt.deployment.model.as_ref() == "heavy");
        }
        assert!((7_000..=8_000).contains(&heavy_count), "{heavy_count}");
    }

    #[test]
    fn alias_lookup_and_operation_eligibility() {
        assert!(AliasTable::new(Vec::new(), settings()).is_empty());
        let openai = table(vec![spec(Provider::OpenAi, "openai-model", 0, 1)]);
        assert!(!openai.is_empty());
        assert!(openai.contains(ALIAS));
        assert!(!openai.contains("missing"));
        assert!(openai.serves(CHAT));
        assert!(!openai.serves(Operation::Messages));
        let mut rng = Scripted::new([]);
        assert_eq!(
            openai.plan("missing", CHAT, &mut rng, 1).err(),
            Some(PlanError::UnknownAlias)
        );
        assert_eq!(
            openai.plan(ALIAS, Operation::Messages, &mut rng, 1).err(),
            Some(PlanError::NotEligible)
        );

        let mixed = table(vec![
            spec(Provider::OpenAi, "openai-model", 0, 1),
            spec(Provider::Anthropic, "anthropic-model", 1, 1),
        ]);
        assert!(mixed.serves(Operation::Messages));
        let mut plan = mixed.plan(ALIAS, Operation::Messages, &mut rng, 1).unwrap();
        assert_eq!(
            plan.next_attempt().unwrap().deployment.provider,
            Provider::Anthropic
        );
    }

    #[tokio::test(start_paused = true)]
    async fn skips_open_breakers_during_build_and_when_attempting() {
        let table = table(vec![
            spec(Provider::OpenAi, "first", 0, 1),
            spec(Provider::Anthropic, "second", 1, 1),
        ]);
        let mut rng = Scripted::new([]);
        let mut existing = table.plan(ALIAS, CHAT, &mut rng, 2).unwrap();
        let first = table
            .plan(ALIAS, CHAT, &mut rng, 1)
            .unwrap()
            .next_attempt()
            .unwrap();
        assert_eq!(
            first.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );

        let mut fresh = table.plan(ALIAS, CHAT, &mut rng, 2).unwrap();
        assert_eq!(fresh.deployments.len(), 1);
        let second = existing.next_attempt().unwrap();
        assert_eq!(second.deployment.model.as_ref(), "second");
        assert_eq!(second.number, 1);
        assert_eq!(second.backoff, Duration::ZERO);
        assert_eq!(
            second.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );

        assert!(fresh.next_attempt().is_none());
        assert!(existing.next_attempt().is_none());
        assert_eq!(
            table.plan(ALIAS, CHAT, &mut rng, 1).err(),
            Some(PlanError::NoneAvailable)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn half_open_candidate_competes_for_probe_at_attempt_time() {
        let table = table(vec![spec(Provider::Anthropic, "model", 0, 1)]);
        let mut rng = Scripted::new([]);
        let mut plan = table.plan(ALIAS, CHAT, &mut rng, 1).unwrap();
        let attempt = plan.next_attempt().unwrap();
        assert_eq!(
            attempt.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );
        advance(COOLDOWN).await;

        let mut first = table.plan(ALIAS, CHAT, &mut rng, 1).unwrap();
        let mut second = table.plan(ALIAS, CHAT, &mut rng, 1).unwrap();
        let probe = first.next_attempt().unwrap();
        assert!(second.next_attempt().is_none());
        drop(probe);
        assert_eq!(second.next_attempt().unwrap().number, 1);
    }

    #[test]
    fn cycles_to_the_attempt_limit_with_backoff_capped_at_two_seconds() {
        let table = table(vec![spec(Provider::OpenAi, "model", 0, 1)]);
        let mut rng = Scripted::new([]);
        let backoffs = [0, 250, 500, 1000, 2000, 2000];
        for max_attempts in [4, 6] {
            let mut plan = table.plan(ALIAS, CHAT, &mut rng, max_attempts).unwrap();
            for number in 1..=max_attempts {
                let attempt = plan.next_attempt().unwrap();
                assert_eq!(attempt.number, number);
                assert_eq!(
                    attempt.backoff,
                    Duration::from_millis(backoffs[(number - 1) as usize])
                );
            }
            assert!(plan.next_attempt().is_none());
        }
    }

    #[test]
    fn backoff_counts_repeats_per_provider_and_model() {
        let table = table(vec![
            spec(Provider::Anthropic, "model", 0, 1),
            spec(Provider::OpenAi, "model", 1, 1),
            spec(Provider::Anthropic, "model", 2, 1),
        ]);
        let mut plan = table.plan(ALIAS, CHAT, &mut Scripted::new([]), 5).unwrap();
        for (provider, millis) in [
            (Provider::Anthropic, 0),
            (Provider::OpenAi, 0),
            (Provider::Anthropic, 250),
            (Provider::Anthropic, 500),
            (Provider::OpenAi, 250),
        ] {
            let attempt = plan.next_attempt().unwrap();
            assert_eq!(attempt.deployment.provider, provider);
            assert_eq!(attempt.backoff, Duration::from_millis(millis));
        }
        assert!(plan.next_attempt().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn aliases_share_breakers_by_provider_and_model() {
        let shared = spec(Provider::Anthropic, "model", 0, 1);
        let table = AliasTable::new(
            vec![
                (ALIAS.to_owned(), vec![shared.clone()]),
                ("other".to_owned(), vec![shared]),
                (
                    "different-provider".to_owned(),
                    vec![spec(Provider::OpenAi, "model", 0, 1)],
                ),
            ],
            settings(),
        );
        let mut rng = Scripted::new([]);
        let attempt = table
            .plan(ALIAS, CHAT, &mut rng, 1)
            .unwrap()
            .next_attempt()
            .unwrap();
        assert_eq!(
            attempt.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );
        assert_eq!(
            table.plan("other", CHAT, &mut rng, 1).err(),
            Some(PlanError::NoneAvailable)
        );
        assert!(table.plan("different-provider", CHAT, &mut rng, 1).is_ok());
        // The shared breaker counts once.
        assert_eq!(table.open_breakers(Provider::Anthropic), 1);
        assert_eq!(table.open_breakers(Provider::OpenAi), 0);
    }

    /// Opens the breaker of the first deployment `alias` would attempt.
    fn open_first(table: &AliasTable, alias: &str) {
        let attempt = table
            .plan(alias, CHAT, &mut Scripted::new([]), 1)
            .unwrap()
            .next_attempt()
            .unwrap();
        assert_eq!(
            attempt.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );
    }

    fn states(table: &AliasTable, alias: &str) -> Vec<(String, BreakerState)> {
        table.aliases[alias]
            .iter()
            .map(|deployment| (deployment.model.to_string(), deployment.breaker.state()))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn reconfiguring_keeps_breakers_of_unchanged_alias_provider_and_model() {
        let old = AliasTable::new(
            vec![
                (
                    ALIAS.to_owned(),
                    vec![
                        spec(Provider::OpenAi, "kept", 0, 1),
                        spec(Provider::Anthropic, "moved", 1, 1),
                        spec(Provider::Anthropic, "removed", 2, 1),
                    ],
                ),
                (
                    "other".to_owned(),
                    vec![spec(Provider::OpenAi, "provider-changed", 0, 1)],
                ),
            ],
            settings(),
        );
        for _ in 0..3 {
            open_first(&old, ALIAS);
        }
        open_first(&old, "other");
        assert_eq!(
            old.plan(ALIAS, CHAT, &mut Scripted::new([]), 1).err(),
            Some(PlanError::NoneAvailable)
        );

        let new = old.reconfigure(vec![
            (
                ALIAS.to_owned(),
                vec![
                    // Priority and weight changes keep the breaker.
                    spec(Provider::OpenAi, "kept", 5, 9),
                    spec(Provider::OpenAi, "added", 6, 1),
                ],
            ),
            (
                "other".to_owned(),
                vec![
                    spec(Provider::Anthropic, "provider-changed", 0, 1),
                    // Moved to another alias: a different deployment.
                    spec(Provider::Anthropic, "moved", 1, 1),
                ],
            ),
        ]);
        assert_eq!(
            states(&new, ALIAS),
            [
                ("kept".to_owned(), BreakerState::Open),
                ("added".to_owned(), BreakerState::Closed),
            ]
        );
        assert_eq!(
            states(&new, "other"),
            [
                ("provider-changed".to_owned(), BreakerState::Closed),
                ("moved".to_owned(), BreakerState::Closed),
            ]
        );
        // The old table keeps working with its own state.
        assert_eq!(
            old.plan("other", CHAT, &mut Scripted::new([]), 1).err(),
            Some(PlanError::NoneAvailable)
        );
        assert_eq!(new.breaker.failure_threshold, 1);
        assert_eq!(new.breaker.cooldown, COOLDOWN);

        // The kept breaker is shared: a probe through the old table closes it
        // in the new one too.
        advance(COOLDOWN).await;
        let probe = old
            .plan(ALIAS, CHAT, &mut Scripted::new([]), 1)
            .unwrap()
            .next_attempt()
            .unwrap();
        assert_eq!(probe.deployment.model.as_ref(), "kept");
        assert_eq!(states(&new, ALIAS)[0].1, BreakerState::HalfOpen);
        assert!(new.aliases[ALIAS][0].breaker.try_acquire().is_none());
        assert_eq!(
            probe.permit.record(Outcome::Final),
            Some(Transition::Closed)
        );
        assert_eq!(states(&new, ALIAS)[0].1, BreakerState::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn kept_breakers_are_shared_by_provider_and_model_across_aliases() {
        let old = table(vec![spec(Provider::OpenAi, "model", 0, 1)]);
        open_first(&old, ALIAS);
        let new = old.reconfigure(vec![
            (
                "added".to_owned(),
                vec![spec(Provider::OpenAi, "model", 0, 1)],
            ),
            (
                ALIAS.to_owned(),
                vec![spec(Provider::OpenAi, "model", 0, 1)],
            ),
        ]);
        assert_eq!(states(&new, ALIAS)[0].1, BreakerState::Open);
        assert_eq!(states(&new, "added")[0].1, BreakerState::Open);

        // Without the original alias, the deployment starts closed.
        let new = old.reconfigure(vec![(
            "added".to_owned(),
            vec![spec(Provider::OpenAi, "model", 0, 1)],
        )]);
        assert_eq!(states(&new, "added")[0].1, BreakerState::Closed);
        assert_eq!(states(&old, ALIAS)[0].1, BreakerState::Open);
    }
}
