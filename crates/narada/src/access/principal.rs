//! The authenticated identity carried through a request.

use std::sync::Arc;

use super::policy::Policy;
use crate::limits::Scope;

const STATIC_KEY_ID: &str = "static";

/// Who made a request and what it may do. Holds public identifiers and the
/// effective policy only, never key material.
#[derive(Clone, Debug)]
pub(crate) struct Principal {
    key_id: Arc<str>,
    organization: Option<Arc<str>>,
    team: Option<Arc<str>>,
    policy: Arc<Policy>,
}

impl Principal {
    /// The unrestricted, unattributed principal for static gateway keys.
    pub(crate) fn static_key() -> Self {
        Self {
            key_id: Arc::from(STATIC_KEY_ID),
            organization: None,
            team: None,
            policy: Arc::new(Policy::unrestricted()),
        }
    }

    pub(crate) fn virtual_key(
        key_id: Arc<str>,
        organization: Arc<str>,
        team: Arc<str>,
        policy: Arc<Policy>,
    ) -> Self {
        Self {
            key_id,
            organization: Some(organization),
            team: Some(team),
            policy,
        }
    }

    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    pub(crate) fn organization(&self) -> Option<&str> {
        self.organization.as_deref()
    }

    pub(crate) fn team(&self) -> Option<&str> {
        self.team.as_deref()
    }

    pub(crate) fn policy(&self) -> &Policy {
        &self.policy
    }

    /// The scopes whose limits apply, in check order (key, team,
    /// organization); none for static keys, which are never limited.
    pub(crate) fn limit_scopes(&self) -> Option<[Scope; 3]> {
        let (organization, team) = self.organization.as_ref().zip(self.team.as_ref())?;
        Some([
            Scope::Key(Arc::clone(&self.key_id)),
            Scope::Team {
                organization: Arc::clone(organization),
                team: Arc::clone(team),
            },
            Scope::Organization(Arc::clone(organization)),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::capabilities::Operation;

    #[test]
    fn static_principal_is_unattributed_and_unrestricted() {
        let principal = Principal::static_key();
        assert_eq!(principal.key_id(), "static");
        assert_eq!(principal.organization(), None);
        assert_eq!(principal.team(), None);
        assert!(principal.policy().allows_route(Operation::ChatCompletions));
        assert!(principal.policy().allows_route(Operation::Messages));
        assert!(!principal.policy().restricts_models());
        assert_eq!(principal.limit_scopes(), None);
    }

    #[test]
    fn virtual_key_scopes_are_key_team_and_organization() {
        let principal = Principal::virtual_key(
            Arc::from("key-id"),
            Arc::from("org-id"),
            Arc::from("team-id"),
            Arc::new(Policy::unrestricted()),
        );
        assert_eq!(
            principal.limit_scopes(),
            Some([
                Scope::Key(Arc::from("key-id")),
                Scope::Team {
                    organization: Arc::from("org-id"),
                    team: Arc::from("team-id"),
                },
                Scope::Organization(Arc::from("org-id")),
            ])
        );
    }
}
