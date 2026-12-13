//! Alias table, eligibility, strategy ordering, and attempt sequencing
//! (Milestone 5, sections 4 and 5; Milestone 12, sections 4 and 5).

use std::{
    cmp::Ordering as CmpOrdering,
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::{
    metering::pricing::Picodollars,
    providers::capabilities::{Dialect, Operation, Provider},
};

use super::{
    breaker::{Breaker, BreakerSettings, BreakerState, Permit},
    rules::{Requester, Rule, first_match},
    stats::DeploymentStats,
    strategy::Strategy,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeploymentSpec {
    pub(crate) provider: Provider,
    pub(crate) model: String,
    pub(crate) priority: u8,
    pub(crate) weight: u16,
    pub(crate) tags: Vec<String>,
}

/// An alias's deployments, strategy, and rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AliasSpec {
    pub(crate) deployments: Vec<DeploymentSpec>,
    pub(crate) strategy: Strategy,
    pub(crate) rules: Vec<Rule>,
}

impl From<Vec<DeploymentSpec>> for AliasSpec {
    /// A `priority` alias without rules.
    fn from(deployments: Vec<DeploymentSpec>) -> Self {
        Self {
            deployments,
            strategy: Strategy::Priority,
            rules: Vec::new(),
        }
    }
}

/// Built at startup and on each configuration swap, with breakers and
/// statistics shared per (provider, model).
pub(crate) struct AliasTable {
    aliases: HashMap<String, Alias>,
    breaker: BreakerSettings,
}

struct Alias {
    deployments: Vec<Deployment>,
    strategy: Strategy,
    rules: Vec<Rule>,
}

/// The state shared by every deployment of one (provider, model).
#[derive(Clone)]
struct Shared {
    breaker: Breaker,
    stats: Arc<DeploymentStats>,
}

#[derive(Clone)]
pub(crate) struct Deployment {
    pub(crate) provider: Provider,
    pub(crate) model: Arc<str>,
    priority: u8,
    weight: u16,
    tags: Arc<[String]>,
    pub(crate) breaker: Breaker,
    pub(crate) stats: Arc<DeploymentStats>,
}

impl Deployment {
    fn serves(&self, operation: Operation) -> bool {
        match operation {
            Operation::ChatCompletions => true,
            Operation::Messages => matches!(
                self.provider.dialect(),
                Dialect::Anthropic | Dialect::OpenAi
            ),
            Operation::Embeddings | Operation::Responses => {
                self.provider.dialect() == Dialect::OpenAi
            }
        }
    }
}

/// A routing rule matched, but no deployment of the alias carries its tags.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("no deployment matches the routing rules")]
pub(crate) struct NoDeployment;

impl Alias {
    /// The deployments the applied rule admits, all when none applies.
    fn admitted(&self, rule: Option<usize>) -> impl Iterator<Item = &Deployment> {
        let rule = rule.and_then(|index| self.rules.get(index));
        self.deployments
            .iter()
            .filter(move |deployment| rule.is_none_or(|rule| rule.admits(&deployment.tags)))
    }
}

impl AliasTable {
    pub(crate) fn new<S: Into<AliasSpec>>(
        aliases: Vec<(String, S)>,
        breaker: BreakerSettings,
    ) -> Self {
        Self::build(aliases, breaker, HashMap::new())
    }

    /// Builds the table for a new configuration with the same breaker
    /// settings. A (provider, model) keeps its breaker state and statistics
    /// when some alias keeps a deployment of it; otherwise its breaker
    /// starts closed and its statistics empty. Plans and permits from this
    /// table keep working, and outcomes and samples recorded on kept state
    /// count in the new table.
    pub(crate) fn reconfigure<S: Into<AliasSpec>>(&self, aliases: Vec<(String, S)>) -> Self {
        let aliases: Vec<(String, AliasSpec)> = aliases
            .into_iter()
            .map(|(name, spec)| (name, spec.into()))
            .collect();
        let mut kept = HashMap::new();
        for (alias, spec) in &aliases {
            let Some(previous) = self.aliases.get(alias) else {
                continue;
            };
            for spec in &spec.deployments {
                if let Some(deployment) = previous.deployments.iter().find(|deployment| {
                    deployment.provider == spec.provider && *deployment.model == *spec.model
                }) {
                    kept.entry((deployment.provider, deployment.model.clone()))
                        .or_insert_with(|| Shared {
                            breaker: deployment.breaker.clone(),
                            stats: Arc::clone(&deployment.stats),
                        });
                }
            }
        }
        Self::build(aliases, self.breaker, kept)
    }

    /// Builds the table, starting from `shared` and adding a closed breaker
    /// and empty statistics for every other (provider, model).
    fn build<S: Into<AliasSpec>>(
        aliases: Vec<(String, S)>,
        breaker: BreakerSettings,
        mut shared: HashMap<(Provider, Arc<str>), Shared>,
    ) -> Self {
        let aliases = aliases
            .into_iter()
            .map(|(alias, spec)| {
                let AliasSpec {
                    deployments,
                    strategy,
                    rules,
                } = spec.into();
                let deployments = deployments
                    .into_iter()
                    .map(|spec| {
                        let model: Arc<str> = spec.model.into();
                        let state = shared
                            .entry((spec.provider, model.clone()))
                            .or_insert_with(|| Shared {
                                breaker: Breaker::new(breaker),
                                stats: Arc::default(),
                            })
                            .clone();
                        Deployment {
                            provider: spec.provider,
                            model,
                            priority: spec.priority,
                            weight: spec.weight,
                            tags: spec.tags.into(),
                            breaker: state.breaker,
                            stats: state.stats,
                        }
                    })
                    .collect();
                (
                    alias,
                    Alias {
                        deployments,
                        strategy,
                        rules,
                    },
                )
            })
            .collect();
        Self { aliases, breaker }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.aliases.is_empty()
    }

    fn deployments(&self) -> impl Iterator<Item = &Deployment> {
        self.aliases
            .values()
            .flat_map(|alias| alias.deployments.iter())
    }

    /// The open breakers of `provider`'s deployments, counting each
    /// (provider, model) once since aliases share its breaker.
    pub(crate) fn open_breakers(&self, provider: Provider) -> usize {
        let mut models: Vec<&str> = self
            .deployments()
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

    /// Configured alias names, sorted lexicographically for stable discovery responses.
    pub(crate) fn names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self.aliases.keys().map(String::as_str).collect();
        names.sort_unstable();
        names
    }

    /// The strategy of `alias`.
    pub(crate) fn strategy(&self, alias: &str) -> Option<Strategy> {
        self.aliases.get(alias).map(|alias| alias.strategy)
    }

    /// Returns whether any alias has a deployment eligible for the operation.
    pub(crate) fn serves(&self, operation: Operation) -> bool {
        self.deployments()
            .any(|deployment| deployment.serves(operation))
    }

    /// The zero-based index of the first rule of `alias` that matches
    /// `requester`, if any.
    ///
    /// # Errors
    /// [`NoDeployment`] when a rule matches but no deployment of the alias
    /// carries all of its tags.
    pub(crate) fn select(
        &self,
        alias: &str,
        requester: &Requester<'_>,
    ) -> Result<Option<usize>, NoDeployment> {
        let Some(entry) = self.aliases.get(alias) else {
            return Ok(None);
        };
        let rule = first_match(&entry.rules, requester);
        if rule.is_some() && entry.admitted(rule).next().is_none() {
            return Err(NoDeployment);
        }
        Ok(rule)
    }

    /// The provider and model of each deployment of `alias` that the rule
    /// admits and that is eligible for the operation, whatever its breaker
    /// state.
    pub(crate) fn eligible_models(
        &self,
        alias: &str,
        rule: Option<usize>,
        operation: Operation,
    ) -> impl Iterator<Item = (Provider, &str)> {
        self.aliases
            .get(alias)
            .into_iter()
            .flat_map(move |alias| alias.admitted(rule))
            .filter(move |deployment| deployment.serves(operation))
            .map(|deployment| (deployment.provider, &*deployment.model))
    }

    /// Plans a `priority` order without a rule.
    #[cfg(test)]
    pub(crate) fn plan(
        &self,
        alias: &str,
        operation: Operation,
        rng: &mut impl Rng,
        max_attempts: u32,
    ) -> Result<Plan, PlanError> {
        self.plan_for(alias, None, operation, rng, max_attempts, |_, _| None)
    }

    /// Plans the attempts of one request to `alias` under the applied
    /// `rule`, in the order of the alias strategy. `cost` estimates the
    /// request's cost on a (provider, model), `None` when unpriced; only the
    /// `cost` strategy calls it.
    pub(crate) fn plan_for(
        &self,
        alias: &str,
        rule: Option<usize>,
        operation: Operation,
        rng: &mut impl Rng,
        max_attempts: u32,
        cost: impl Fn(Provider, &str) -> Option<Picodollars>,
    ) -> Result<Plan, PlanError> {
        let entry = self.aliases.get(alias).ok_or(PlanError::UnknownAlias)?;
        let mut eligible = entry
            .admitted(rule)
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
        order(entry.strategy, &mut deployments, rng, cost);

        Ok(Plan {
            deployments,
            next_index: 0,
            attempts: 0,
            max_attempts,
            attempts_by_deployment: HashMap::new(),
        })
    }
}

/// Orders `deployments`, given in configuration order, by `strategy`.
/// Statistics are read once, so concurrent updates cannot break the sort.
fn order(
    strategy: Strategy,
    deployments: &mut Vec<Deployment>,
    rng: &mut impl Rng,
    cost: impl Fn(Provider, &str) -> Option<Picodollars>,
) {
    match strategy {
        Strategy::Priority => {
            deployments.sort_by_key(|deployment| deployment.priority);
            for group in deployments.chunk_by_mut(|a, b| a.priority == b.priority) {
                order_by_weight(group, rng);
            }
        }
        Strategy::LeastLatency => {
            sort_by_snapshot(
                deployments,
                |deployment| (deployment.stats.latency_ms(), deployment.priority),
                |(a, a_priority), (b, b_priority)| match (a, b) {
                    // Unsampled deployments keep their configuration order.
                    (None, None) => CmpOrdering::Equal,
                    (None, Some(_)) => CmpOrdering::Less,
                    (Some(_), None) => CmpOrdering::Greater,
                    (Some(a), Some(b)) => a.total_cmp(b).then(a_priority.cmp(b_priority)),
                },
            );
        }
        Strategy::LeastInFlight => {
            let mut keyed: Vec<_> = deployments
                .drain(..)
                .map(|deployment| {
                    (
                        (deployment.stats.in_flight(), deployment.priority),
                        deployment,
                    )
                })
                .collect();
            keyed.sort_by_key(|(key, _)| *key);
            for group in keyed.chunk_by(|(a, _), (b, _)| a == b) {
                let start = deployments.len();
                deployments.extend(group.iter().map(|(_, deployment)| deployment.clone()));
                order_by_weight(&mut deployments[start..], rng);
            }
        }
        Strategy::Cost => {
            sort_by_snapshot(
                deployments,
                |deployment| {
                    (
                        cost(deployment.provider, &deployment.model),
                        deployment.priority,
                    )
                },
                |(a, a_priority), (b, b_priority)| {
                    let by_cost = match (a, b) {
                        (Some(a), Some(b)) => a.cmp(b),
                        (Some(_), None) => CmpOrdering::Less,
                        (None, Some(_)) => CmpOrdering::Greater,
                        (None, None) => CmpOrdering::Equal,
                    };
                    by_cost.then(a_priority.cmp(b_priority))
                },
            );
        }
    }
}

/// Stable-sorts `deployments` by a key computed once per deployment.
fn sort_by_snapshot<K>(
    deployments: &mut Vec<Deployment>,
    key: impl Fn(&Deployment) -> K,
    compare: impl Fn(&K, &K) -> CmpOrdering,
) {
    let mut keyed: Vec<_> = deployments
        .drain(..)
        .map(|deployment| (key(&deployment), deployment))
        .collect();
    keyed.sort_by(|(a, _), (b, _)| compare(a, b));
    deployments.extend(keyed.into_iter().map(|(_, deployment)| deployment));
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
            tags: Vec::new(),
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
        assert!(AliasTable::new(Vec::<(String, AliasSpec)>::new(), settings()).is_empty());
        let openai = table(vec![spec(Provider::OpenAi, "openai-model", 0, 1)]);
        assert!(!openai.is_empty());
        assert!(openai.contains(ALIAS));
        assert!(!openai.contains("missing"));
        assert!(openai.serves(CHAT));
        assert!(openai.serves(Operation::Messages));
        assert!(openai.serves(Operation::Embeddings));
        assert!(openai.serves(Operation::Responses));
        let mut rng = Scripted::new([]);
        assert_eq!(
            openai.plan("missing", CHAT, &mut rng, 1).err(),
            Some(PlanError::UnknownAlias)
        );
        let anthropic_only = table(vec![spec(Provider::Anthropic, "anthropic-model", 0, 1)]);
        assert!(!anthropic_only.serves(Operation::Embeddings));
        assert!(!anthropic_only.serves(Operation::Responses));
        assert_eq!(
            anthropic_only
                .plan(ALIAS, Operation::Embeddings, &mut rng, 1)
                .err(),
            Some(PlanError::NotEligible)
        );

        let mixed = table(vec![
            spec(Provider::Anthropic, "anthropic-model", 0, 1),
            spec(Provider::OpenAi, "openai-model", 1, 1),
        ]);
        assert!(mixed.serves(Operation::Embeddings));
        let mut plan = mixed
            .plan(ALIAS, Operation::Embeddings, &mut rng, 1)
            .unwrap();
        assert_eq!(
            plan.next_attempt().unwrap().deployment.provider,
            Provider::OpenAi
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
            .deployments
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
        assert!(
            new.aliases[ALIAS].deployments[0]
                .breaker
                .try_acquire()
                .is_none()
        );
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

    fn tagged(provider: Provider, model: &str, priority: u8, tags: &[&str]) -> DeploymentSpec {
        DeploymentSpec {
            tags: tags.iter().map(|&tag| tag.to_owned()).collect(),
            ..spec(provider, model, priority, 1)
        }
    }

    fn with_strategy(strategy: Strategy, deployments: Vec<DeploymentSpec>) -> AliasTable {
        AliasTable::new(
            vec![(
                ALIAS.to_owned(),
                AliasSpec {
                    deployments,
                    strategy,
                    rules: Vec::new(),
                },
            )],
            settings(),
        )
    }

    fn deployment<'a>(table: &'a AliasTable, model: &str) -> &'a Deployment {
        table.aliases[ALIAS]
            .deployments
            .iter()
            .find(|deployment| &*deployment.model == model)
            .unwrap()
    }

    fn sample(table: &AliasTable, model: &str, millis: u64) {
        deployment(table, model)
            .stats
            .record_latency(Duration::from_millis(millis));
    }

    /// The order of every attempt of a plan with enough attempts for each
    /// deployment once.
    fn order_of(
        table: &AliasTable,
        rule: Option<usize>,
        rng: &mut impl Rng,
        cost: impl Fn(Provider, &str) -> Option<Picodollars>,
    ) -> Vec<String> {
        let mut plan = table.plan_for(ALIAS, rule, CHAT, rng, 16, cost).unwrap();
        let count = plan.deployments.len();
        (0..count)
            .map(|_| plan.next_attempt().unwrap().deployment.model.to_string())
            .collect()
    }

    #[test]
    fn least_latency_puts_unsampled_first_then_ascending_average_then_priority() {
        let table = with_strategy(
            Strategy::LeastLatency,
            vec![
                spec(Provider::OpenAi, "slow", 0, 1),
                spec(Provider::OpenAi, "unsampled-low-priority", 9, 1),
                spec(Provider::OpenAi, "fast-second-tier", 1, 1),
                spec(Provider::OpenAi, "unsampled", 0, 1),
                spec(Provider::OpenAi, "fast-first-tier", 0, 1),
            ],
        );
        sample(&table, "slow", 900);
        sample(&table, "fast-second-tier", 100);
        sample(&table, "fast-first-tier", 100);
        // No random draws: the order is deterministic.
        assert_eq!(
            order_of(&table, None, &mut Scripted::new([]), |_, _| None),
            [
                "unsampled-low-priority",
                "unsampled",
                "fast-first-tier",
                "fast-second-tier",
                "slow",
            ]
        );
        // The moving average follows new samples.
        for _ in 0..20 {
            sample(&table, "slow", 10);
        }
        let mut plan = table
            .plan_for(ALIAS, None, CHAT, &mut Scripted::new([]), 16, |_, _| None)
            .unwrap();
        plan.next_attempt();
        plan.next_attempt();
        assert_eq!(
            plan.next_attempt().unwrap().deployment.model.as_ref(),
            "slow"
        );
    }

    #[test]
    fn least_in_flight_orders_by_attempts_then_priority_then_weight() {
        let table = with_strategy(
            Strategy::LeastInFlight,
            vec![
                spec(Provider::OpenAi, "busy", 0, 1),
                spec(Provider::OpenAi, "idle-second-tier", 1, 1),
                spec(Provider::OpenAi, "idle-a", 0, 1),
                spec(Provider::OpenAi, "idle-b", 0, 3),
            ],
        );
        let _busy = deployment(&table, "busy").stats.start();
        // idle-a and idle-b tie: one draw from total weight 4 picks idle-b
        // (ticket 1 falls in its weight).
        assert_eq!(
            order_of(&table, None, &mut Scripted::new([1]), |_, _| None),
            ["idle-b", "idle-a", "idle-second-tier", "busy"]
        );
        assert_eq!(
            order_of(&table, None, &mut Scripted::new([0]), |_, _| None),
            ["idle-a", "idle-b", "idle-second-tier", "busy"]
        );
        // Weighted draws follow the configured ratio.
        let mut rng = Seeded(0x9e37_79b9);
        let mut first_b = 0;
        for _ in 0..4_000 {
            first_b += u32::from(order_of(&table, None, &mut rng, |_, _| None)[0] == "idle-b");
        }
        assert!((2_700..=3_300).contains(&first_b), "{first_b}");

        // In-flight attempts end when their guard drops.
        let guards: Vec<_> = ["idle-a", "idle-b", "idle-second-tier"]
            .into_iter()
            .flat_map(|model| {
                let stats = &deployment(&table, model).stats;
                [stats.start(), stats.start()]
            })
            .collect();
        assert_eq!(
            order_of(&table, None, &mut Seeded(7), |_, _| None)[0],
            "busy"
        );
        drop(guards);
        assert_eq!(deployment(&table, "idle-a").stats.in_flight(), 0);
    }

    #[test]
    fn cost_orders_ascending_with_unpriced_last_and_ties_by_priority() {
        let table = with_strategy(
            Strategy::Cost,
            vec![
                spec(Provider::OpenAi, "unpriced-first-tier", 0, 1),
                spec(Provider::OpenAi, "expensive", 0, 1),
                spec(Provider::Anthropic, "cheap-second-tier", 1, 1),
                spec(Provider::OpenAi, "cheap-first-tier", 0, 1),
                spec(Provider::OpenAi, "unpriced", 0, 1),
            ],
        );
        let cost = |provider: Provider, model: &str| match (provider, model) {
            (Provider::OpenAi, "expensive") => Some(900),
            (Provider::Anthropic, "cheap-second-tier") | (Provider::OpenAi, "cheap-first-tier") => {
                Some(10)
            }
            _ => None,
        };
        assert_eq!(
            order_of(&table, None, &mut Scripted::new([]), cost),
            [
                "cheap-first-tier",
                "cheap-second-tier",
                "expensive",
                "unpriced-first-tier",
                "unpriced",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn strategies_skip_open_breakers_and_retries_follow_the_order() {
        let table = with_strategy(
            Strategy::LeastLatency,
            vec![
                spec(Provider::OpenAi, "fastest", 0, 1),
                spec(Provider::OpenAi, "middle", 0, 1),
                spec(Provider::OpenAi, "slowest", 0, 1),
            ],
        );
        sample(&table, "fastest", 1);
        sample(&table, "middle", 50);
        sample(&table, "slowest", 500);
        // The fastest deployment fails and opens its breaker.
        let mut plan = table
            .plan_for(ALIAS, None, CHAT, &mut Scripted::new([]), 3, |_, _| None)
            .unwrap();
        let first = plan.next_attempt().unwrap();
        assert_eq!(first.deployment.model.as_ref(), "fastest");
        assert_eq!(
            first.permit.record(Outcome::Retryable),
            Some(Transition::Opened)
        );
        // The retry takes the next deployment in strategy order.
        let retry = plan.next_attempt().unwrap();
        assert_eq!(retry.deployment.model.as_ref(), "middle");
        assert_eq!(retry.number, 2);
        drop(retry);

        assert_eq!(
            order_of(&table, None, &mut Scripted::new([]), |_, _| None),
            ["middle", "slowest"]
        );
    }

    #[test]
    fn statistics_carry_over_swaps_like_breakers() {
        let old = with_strategy(
            Strategy::LeastInFlight,
            vec![
                spec(Provider::OpenAi, "kept", 0, 1),
                spec(Provider::OpenAi, "removed", 0, 1),
            ],
        );
        sample(&old, "kept", 40);
        let in_flight = deployment(&old, "kept").stats.start();
        sample(&old, "removed", 7);

        let new = old.reconfigure(vec![(
            ALIAS.to_owned(),
            AliasSpec {
                deployments: vec![
                    spec(Provider::OpenAi, "kept", 3, 2),
                    spec(Provider::Anthropic, "removed", 0, 1),
                ],
                strategy: Strategy::LeastLatency,
                rules: Vec::new(),
            },
        )]);
        assert_eq!(new.strategy(ALIAS), Some(Strategy::LeastLatency));
        let kept = &deployment(&new, "kept").stats;
        assert_eq!(kept.latency_ms(), Some(40.0));
        assert_eq!(kept.in_flight(), 1);
        // Another provider is another deployment.
        assert_eq!(deployment(&new, "removed").stats.latency_ms(), None);
        // An attempt started before the swap ends in the new table.
        drop(in_flight);
        assert_eq!(kept.in_flight(), 0);
    }

    fn ruled() -> AliasTable {
        let rule = |organization: &str, tags: &[&str]| Rule {
            organizations: Some(vec![organization.to_owned()]),
            teams: None,
            key_ids: None,
            header: None,
            require_tags: tags.iter().map(|&tag| tag.to_owned()).collect(),
        };
        AliasTable::new(
            vec![(
                ALIAS.to_owned(),
                AliasSpec {
                    deployments: vec![
                        tagged(Provider::OpenAi, "us", 0, &["us"]),
                        tagged(Provider::Anthropic, "eu-anthropic", 1, &["eu", "gpu"]),
                        tagged(Provider::OpenAi, "eu-openai", 2, &["eu"]),
                    ],
                    strategy: Strategy::Priority,
                    rules: vec![
                        rule("globex", &["eu", "gpu"]),
                        rule("acme", &["eu"]),
                        rule("initech", &["apac"]),
                    ],
                },
            )],
            settings(),
        )
    }

    fn requester<'a>(headers: &'a axum::http::HeaderMap, organization: &'a str) -> Requester<'a> {
        Requester {
            organization: Some(organization),
            team: Some("team"),
            key_id: Some("key"),
            headers,
        }
    }

    #[test]
    fn rules_restrict_plans_estimates_and_fail_without_tagged_deployments() {
        let table = ruled();
        let headers = axum::http::HeaderMap::new();
        assert_eq!(
            table.select(ALIAS, &requester(&headers, "acme")),
            Ok(Some(1))
        );
        assert_eq!(
            table.select(ALIAS, &requester(&headers, "globex")),
            Ok(Some(0))
        );
        assert_eq!(table.select(ALIAS, &requester(&headers, "other")), Ok(None));
        assert_eq!(
            table.select(ALIAS, &requester(&headers, "initech")),
            Err(NoDeployment)
        );
        assert_eq!(
            table.select("missing", &requester(&headers, "initech")),
            Ok(None)
        );

        let mut rng = Scripted::new([]);
        assert_eq!(
            order_of(&table, Some(1), &mut rng, |_, _| None),
            ["eu-anthropic", "eu-openai"]
        );
        assert_eq!(
            order_of(&table, None, &mut rng, |_, _| None),
            ["us", "eu-anthropic", "eu-openai"]
        );
        let models = |rule, operation| -> Vec<String> {
            table
                .eligible_models(ALIAS, rule, operation)
                .map(|(_, model)| model.to_owned())
                .collect()
        };
        assert_eq!(models(Some(0), CHAT), ["eu-anthropic"]);
        assert_eq!(
            models(Some(1), Operation::Messages),
            ["eu-anthropic", "eu-openai"]
        );
        assert_eq!(models(Some(1), Operation::Embeddings), ["eu-openai"]);
        assert_eq!(models(None, CHAT).len(), 3);

        // The rule's deployments may not serve the route.
        let plan = |rule, op| {
            table
                .plan_for(ALIAS, rule, op, &mut Scripted::new([]), 1, |_, _| None)
                .err()
        };
        assert_eq!(plan(Some(0), Operation::Messages), None);
        assert_eq!(
            plan(Some(0), Operation::Embeddings),
            Some(PlanError::NotEligible)
        );
        let eu_anthropic_only = AliasTable::new(
            vec![(
                ALIAS.to_owned(),
                AliasSpec {
                    deployments: vec![tagged(Provider::Anthropic, "eu", 0, &["eu"])],
                    strategy: Strategy::Cost,
                    rules: vec![Rule {
                        organizations: Some(vec!["acme".to_owned()]),
                        teams: None,
                        key_ids: None,
                        header: None,
                        require_tags: vec!["eu".to_owned()],
                    }],
                },
            )],
            settings(),
        );
        assert_eq!(
            eu_anthropic_only
                .plan_for(
                    ALIAS,
                    Some(0),
                    Operation::Responses,
                    &mut Scripted::new([]),
                    1,
                    |_, _| None
                )
                .err(),
            Some(PlanError::NotEligible)
        );
    }
}
