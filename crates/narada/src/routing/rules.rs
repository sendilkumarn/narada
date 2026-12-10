//! Deployment tags and alias routing rules (Milestone 12, section 5).

use axum::http::{HeaderMap, HeaderName};

/// The prefix of every Narada control header. Such headers are never
/// forwarded upstream, and their values are never logged.
pub(crate) const CONTROL_HEADER_PREFIX: &str = "x-narada-";
/// The prefix of the request headers that routing rules may match.
pub(crate) const ROUTE_HEADER_PREFIX: &str = "x-narada-route-";

/// A validated routing rule. Every present condition must match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rule {
    pub(crate) organizations: Option<Vec<String>>,
    pub(crate) teams: Option<Vec<String>>,
    pub(crate) key_ids: Option<Vec<String>>,
    pub(crate) header: Option<HeaderCondition>,
    /// Applies the rule: only deployments carrying all of these tags serve.
    pub(crate) require_tags: Vec<String>,
}

/// Matches a request header named `x-narada-route-*` with one of `values`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HeaderCondition {
    pub(crate) name: HeaderName,
    pub(crate) values: Vec<String>,
}

/// What rules can match about one request.
#[derive(Clone, Copy)]
pub(crate) struct Requester<'a> {
    /// `None` for static gateway keys.
    pub(crate) organization: Option<&'a str>,
    pub(crate) team: Option<&'a str>,
    /// The virtual key id; `None` for static gateway keys.
    pub(crate) key_id: Option<&'a str>,
    pub(crate) headers: &'a HeaderMap,
}

impl Rule {
    pub(crate) fn matches(&self, requester: &Requester<'_>) -> bool {
        let listed = |ids: &Option<Vec<String>>, id: Option<&str>| match ids {
            None => true,
            Some(ids) => id.is_some_and(|id| ids.iter().any(|candidate| candidate == id)),
        };
        listed(&self.organizations, requester.organization)
            && listed(&self.teams, requester.team)
            && listed(&self.key_ids, requester.key_id)
            && self.header.as_ref().is_none_or(|condition| {
                requester
                    .headers
                    .get_all(&condition.name)
                    .iter()
                    .any(|value| {
                        condition
                            .values
                            .iter()
                            .any(|expected| expected.as_bytes() == value.as_bytes())
                    })
            })
    }

    /// Whether a deployment with `tags` carries every required tag.
    pub(crate) fn admits(&self, tags: &[String]) -> bool {
        self.require_tags
            .iter()
            .all(|required| tags.iter().any(|tag| tag == required))
    }
}

/// The zero-based index of the first rule that matches.
pub(crate) fn first_match(rules: &[Rule], requester: &Requester<'_>) -> Option<usize> {
    rules.iter().position(|rule| rule.matches(requester))
}

/// Whether `name` is a Narada control header (`x-narada-*`), compared
/// ASCII case-insensitively.
pub(crate) fn is_control_header(name: &str) -> bool {
    name.as_bytes()
        .get(..CONTROL_HEADER_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(CONTROL_HEADER_PREFIX.as_bytes()))
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn ids(values: &[&str]) -> Option<Vec<String>> {
        Some(values.iter().map(|&value| value.to_owned()).collect())
    }

    fn rule() -> Rule {
        Rule {
            organizations: None,
            teams: None,
            key_ids: None,
            header: None,
            require_tags: vec!["eu".to_owned()],
        }
    }

    fn requester<'a>(
        headers: &'a HeaderMap,
        key: Option<(&'a str, &'a str, &'a str)>,
    ) -> Requester<'a> {
        Requester {
            organization: key.map(|(organization, _, _)| organization),
            team: key.map(|(_, team, _)| team),
            key_id: key.map(|(_, _, key_id)| key_id),
            headers,
        }
    }

    #[test]
    fn every_present_condition_must_match() {
        let empty = HeaderMap::new();
        let mut tier = HeaderMap::new();
        tier.append("x-narada-route-tier", HeaderValue::from_static("other"));
        tier.append("x-narada-route-tier", HeaderValue::from_static("gold"));
        let acme = Some(("acme", "search", "k1"));

        let by_tenant = Rule {
            organizations: ids(&["globex", "acme"]),
            teams: ids(&["search"]),
            ..rule()
        };
        assert!(by_tenant.matches(&requester(&empty, acme)));
        assert!(!by_tenant.matches(&requester(&empty, Some(("acme", "ads", "k1")))));
        assert!(!by_tenant.matches(&requester(&empty, None)));

        let by_key = Rule {
            key_ids: ids(&["k1"]),
            ..rule()
        };
        assert!(by_key.matches(&requester(&empty, acme)));
        assert!(!by_key.matches(&requester(&empty, Some(("acme", "search", "k2")))));

        let by_header = Rule {
            header: Some(HeaderCondition {
                name: HeaderName::from_static("x-narada-route-tier"),
                values: vec!["gold".to_owned(), "platinum".to_owned()],
            }),
            ..rule()
        };
        // Any value of a repeated header may match; values are exact.
        assert!(by_header.matches(&requester(&tier, None)));
        assert!(!by_header.matches(&requester(&empty, acme)));
        let mut cased = HeaderMap::new();
        cased.insert("x-narada-route-tier", HeaderValue::from_static("Gold"));
        assert!(!by_header.matches(&requester(&cased, None)));

        let both = Rule {
            organizations: ids(&["acme"]),
            ..by_header.clone()
        };
        assert!(both.matches(&requester(&tier, acme)));
        assert!(!both.matches(&requester(&tier, None)));
        assert!(!both.matches(&requester(&empty, acme)));
    }

    #[test]
    fn the_first_matching_rule_applies() {
        let empty = HeaderMap::new();
        let rules = [
            Rule {
                organizations: ids(&["globex"]),
                ..rule()
            },
            Rule {
                teams: ids(&["search"]),
                ..rule()
            },
            Rule {
                organizations: ids(&["acme"]),
                ..rule()
            },
        ];
        assert_eq!(
            first_match(&rules, &requester(&empty, Some(("acme", "search", "k")))),
            Some(1)
        );
        assert_eq!(
            first_match(&rules, &requester(&empty, Some(("acme", "ads", "k")))),
            Some(2)
        );
        assert_eq!(first_match(&rules, &requester(&empty, None)), None);
        assert_eq!(first_match(&[], &requester(&empty, None)), None);
    }

    #[test]
    fn deployments_must_carry_every_required_tag() {
        let rule = Rule {
            require_tags: vec!["eu".to_owned(), "fast".to_owned()],
            ..rule()
        };
        let tags = |values: &[&str]| values.iter().map(|&v| v.to_owned()).collect::<Vec<_>>();
        assert!(rule.admits(&tags(&["fast", "gpu", "eu"])));
        assert!(!rule.admits(&tags(&["eu"])));
        assert!(!rule.admits(&[]));
    }

    #[test]
    fn control_headers_are_recognized_case_insensitively() {
        for name in ["x-narada-route-tier", "X-Narada-Anything", "x-narada-"] {
            assert!(is_control_header(name), "{name}");
        }
        for name in ["x-narada", "x-request-id", "narada-webhook-id", ""] {
            assert!(!is_control_header(name), "{name}");
        }
    }
}
