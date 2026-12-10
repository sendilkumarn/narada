//! Route and model allowlists and the effective policy across tenancy levels.

use crate::providers::capabilities::Operation;

const MAX_PATTERN_LEN: usize = 256;

/// A model allowlist entry: an exact model name, or a prefix when the
/// pattern ends with `*` (`*` alone matches every model).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ModelPattern(PatternKind);

#[derive(Clone, Debug, PartialEq, Eq)]
enum PatternKind {
    Exact(String),
    Prefix(String),
}

impl ModelPattern {
    /// Parses a pattern of 1 to 256 visible ASCII characters in which `*`
    /// may appear only as the last character.
    pub(crate) fn parse(pattern: &str) -> Option<Self> {
        if !(1..=MAX_PATTERN_LEN).contains(&pattern.len())
            || !pattern.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return None;
        }
        match pattern.strip_suffix('*') {
            Some(prefix) if prefix.contains('*') => None,
            Some(prefix) => Some(Self(PatternKind::Prefix(prefix.to_owned()))),
            None if pattern.contains('*') => None,
            None => Some(Self(PatternKind::Exact(pattern.to_owned()))),
        }
    }

    pub(crate) fn matches(&self, model: &str) -> bool {
        match &self.0 {
            PatternKind::Exact(exact) => model == exact,
            PatternKind::Prefix(prefix) => model.starts_with(prefix.as_str()),
        }
    }
}

/// The allowlists set at one level (organization, team, or key). `None`
/// means the level does not restrict.
#[derive(Clone, Debug, Default)]
pub(crate) struct Rules {
    pub(crate) routes: Option<Vec<Operation>>,
    pub(crate) models: Option<Vec<ModelPattern>>,
}

/// The effective policy: a request must satisfy every level that sets a list.
#[derive(Clone, Debug, Default)]
pub(crate) struct Policy {
    levels: Vec<Rules>,
}

impl Policy {
    pub(crate) fn unrestricted() -> Self {
        Self::default()
    }

    pub(crate) fn new(levels: Vec<Rules>) -> Self {
        Self { levels }
    }

    pub(crate) fn allows_route(&self, route: Operation) -> bool {
        self.levels.iter().all(|level| {
            level
                .routes
                .as_ref()
                .is_none_or(|routes| routes.contains(&route))
        })
    }

    pub(crate) fn restricts_models(&self) -> bool {
        self.levels.iter().any(|level| level.models.is_some())
    }

    /// `None` means the body has no top-level string `model`; it is denied
    /// when any level restricts models.
    pub(crate) fn allows_model(&self, model: Option<&str>) -> bool {
        self.levels.iter().all(|level| match &level.models {
            None => true,
            Some(patterns) => {
                model.is_some_and(|model| patterns.iter().any(|pattern| pattern.matches(model)))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patterns(values: &[&str]) -> Option<Vec<ModelPattern>> {
        Some(
            values
                .iter()
                .map(|value| ModelPattern::parse(value).unwrap())
                .collect(),
        )
    }

    #[test]
    fn patterns_match_exactly_or_by_trailing_wildcard() {
        let any = ModelPattern::parse("*").unwrap();
        assert!(any.matches("gpt-5"));
        assert!(any.matches(""));

        let prefix = ModelPattern::parse("gpt-5*").unwrap();
        assert!(prefix.matches("gpt-5"));
        assert!(prefix.matches("gpt-5-mini"));
        assert!(!prefix.matches("gpt-4o"));
        assert!(!prefix.matches("openai/gpt-5"));

        let exact = ModelPattern::parse("fast").unwrap();
        assert!(exact.matches("fast"));
        assert!(!exact.matches("faster"));
        assert!(!exact.matches("Fast"));

        let namespaced = ModelPattern::parse("anthropic/*").unwrap();
        assert!(namespaced.matches("anthropic/claude"));
        assert!(!namespaced.matches("claude"));
    }

    #[test]
    fn parse_rejects_infix_and_leading_wildcards_and_invalid_text() {
        for pattern in [
            "a*b",
            "*a",
            "**",
            "a**",
            "",
            "has space",
            "caf\u{e9}",
            "tab\t",
        ] {
            assert_eq!(ModelPattern::parse(pattern), None, "{pattern:?}");
        }
        assert!(ModelPattern::parse(&"m".repeat(256)).is_some());
        assert!(ModelPattern::parse(&"m".repeat(257)).is_none());
    }

    #[test]
    fn unrestricted_policy_allows_everything() {
        let policy = Policy::unrestricted();
        assert!(policy.allows_route(Operation::ChatCompletions));
        assert!(policy.allows_route(Operation::Messages));
        assert!(!policy.restricts_models());
        assert!(policy.allows_model(Some("anything")));
        assert!(policy.allows_model(None));
    }

    #[test]
    fn routes_intersect_across_levels() {
        let policy = Policy::new(vec![
            Rules {
                routes: Some(vec![Operation::ChatCompletions, Operation::Messages]),
                models: None,
            },
            Rules::default(),
            Rules {
                routes: Some(vec![Operation::Messages]),
                models: None,
            },
        ]);
        assert!(policy.allows_route(Operation::Messages));
        assert!(!policy.allows_route(Operation::ChatCompletions));
        assert!(!policy.restricts_models());
    }

    #[test]
    fn models_intersect_across_levels() {
        let policy = Policy::new(vec![
            Rules {
                routes: None,
                models: patterns(&["gpt-5*", "fast"]),
            },
            Rules {
                routes: None,
                models: patterns(&["gpt-5-mini", "fast", "anthropic/*"]),
            },
            Rules::default(),
        ]);
        assert!(policy.restricts_models());
        assert!(policy.allows_model(Some("gpt-5-mini")));
        assert!(policy.allows_model(Some("fast")));
        assert!(!policy.allows_model(Some("gpt-5")));
        assert!(!policy.allows_model(Some("anthropic/claude")));
        assert!(policy.allows_route(Operation::ChatCompletions));
    }

    #[test]
    fn a_missing_model_is_denied_only_when_a_level_restricts_models() {
        let restricted = Policy::new(vec![
            Rules::default(),
            Rules {
                routes: None,
                models: patterns(&["*"]),
            },
        ]);
        assert!(!restricted.allows_model(None));
        assert!(restricted.allows_model(Some("any-model")));

        let routes_only = Policy::new(vec![Rules {
            routes: Some(vec![Operation::ChatCompletions]),
            models: None,
        }]);
        assert!(routes_only.allows_model(None));
    }
}
