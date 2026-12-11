//! In-place edits of a validated catalog for the management API. Each edit
//! takes an entity already validated by [`super::entity`] against this
//! catalog, so the catalog stays valid. Edits return whether the target was
//! found; nothing changes when it was not.

use super::types::{Catalog, Key, Model, Organization, PricingEntry, Team};

impl Catalog {
    /// Appends a new organization.
    pub(crate) fn insert_organization(&mut self, organization: Organization) {
        self.organizations.push(organization);
    }

    /// Replaces the organization with the same id, keeping its position.
    pub(crate) fn replace_organization(&mut self, organization: Organization) -> bool {
        match self
            .organizations
            .iter_mut()
            .find(|existing| existing.id == organization.id)
        {
            Some(existing) => {
                *existing = organization;
                true
            }
            None => false,
        }
    }

    /// Removes an organization and everything under it.
    pub(crate) fn remove_organization(&mut self, id: &str) -> bool {
        let before = self.organizations.len();
        self.organizations
            .retain(|organization| organization.id != id);
        self.organizations.len() != before
    }

    /// Appends a new team to `organization`.
    pub(crate) fn insert_team(&mut self, organization: &str, team: Team) -> bool {
        match self.organization_mut(organization) {
            Some(organization) => {
                organization.teams.push(team);
                true
            }
            None => false,
        }
    }

    /// Replaces the team with the same id in `organization`.
    pub(crate) fn replace_team(&mut self, organization: &str, team: Team) -> bool {
        match self
            .organization_mut(organization)
            .and_then(|organization| {
                organization
                    .teams
                    .iter_mut()
                    .find(|existing| existing.id == team.id)
            }) {
            Some(existing) => {
                *existing = team;
                true
            }
            None => false,
        }
    }

    /// Removes a team and its keys.
    pub(crate) fn remove_team(&mut self, organization: &str, team: &str) -> bool {
        let Some(organization) = self.organization_mut(organization) else {
            return false;
        };
        let before = organization.teams.len();
        organization.teams.retain(|existing| existing.id != team);
        organization.teams.len() != before
    }

    /// Appends a new key to a team.
    pub(crate) fn insert_key(&mut self, organization: &str, team: &str, key: Key) -> bool {
        match self.team_mut(organization, team) {
            Some(team) => {
                team.keys.push(key);
                true
            }
            None => false,
        }
    }

    /// Replaces the key with the same id, wherever it is.
    pub(crate) fn replace_key(&mut self, key: Key) -> bool {
        match self
            .organizations
            .iter_mut()
            .flat_map(|organization| organization.teams.iter_mut())
            .flat_map(|team| team.keys.iter_mut())
            .find(|existing| existing.id == key.id)
        {
            Some(existing) => {
                *existing = key;
                true
            }
            None => false,
        }
    }

    /// Removes the key with this id.
    pub(crate) fn remove_key(&mut self, id: &str) -> bool {
        for team in self
            .organizations
            .iter_mut()
            .flat_map(|organization| organization.teams.iter_mut())
        {
            let before = team.keys.len();
            team.keys.retain(|key| key.id != id);
            if team.keys.len() != before {
                return true;
            }
        }
        false
    }

    /// Replaces the alias of the same name in place, or appends it. Returns
    /// whether it replaced one.
    pub(crate) fn put_model(&mut self, model: Model) -> bool {
        match self
            .models
            .iter_mut()
            .find(|existing| existing.name == model.name)
        {
            Some(existing) => {
                *existing = model;
                true
            }
            None => {
                self.models.push(model);
                false
            }
        }
    }

    /// Removes the alias with this name.
    pub(crate) fn remove_model(&mut self, name: &str) -> bool {
        let before = self.models.len();
        self.models.retain(|model| model.name != name);
        self.models.len() != before
    }

    /// Appends a price entry.
    pub(crate) fn push_pricing(&mut self, entry: PricingEntry) {
        self.pricing.push(entry);
    }

    /// Removes the price entry at `index` (in [`Catalog::pricing`] order).
    pub(crate) fn remove_pricing(&mut self, index: usize) -> bool {
        if index < self.pricing.len() {
            self.pricing.remove(index);
            true
        } else {
            false
        }
    }

    fn organization_mut(&mut self, id: &str) -> Option<&mut Organization> {
        self.organizations
            .iter_mut()
            .find(|organization| organization.id == id)
    }

    fn team_mut(&mut self, organization: &str, team: &str) -> Option<&mut Team> {
        self.organization_mut(organization)?
            .teams
            .iter_mut()
            .find(|existing| existing.id == team)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::{
        entity,
        spec::{KeySpec, ModelSpec, OrganizationSpec, PricingSpec, TeamSpec},
    };
    use super::*;
    use crate::providers::registry::Registry;

    fn organization(catalog: &Catalog, id: &str) -> Organization {
        let spec: OrganizationSpec = serde_json::from_value(json!({"id": id})).unwrap();
        entity::organization(catalog, spec).unwrap()
    }

    #[test]
    fn edits_keep_order_and_report_missing_targets() {
        let mut catalog = Catalog::default();
        let acme = organization(&catalog, "acme");
        catalog.insert_organization(acme);
        let globex = organization(&catalog, "globex");
        catalog.insert_organization(globex);

        let spec: TeamSpec = serde_json::from_value(json!({"id": "search"})).unwrap();
        let team = entity::team(catalog.organization("acme").unwrap(), spec).unwrap();
        assert!(catalog.insert_team("acme", team.clone()));
        assert!(!catalog.insert_team("missing", team.clone()));

        let spec: KeySpec =
            serde_json::from_value(json!({"id": "k1", "sha256": format!("{:064x}", 1)})).unwrap();
        let key = entity::key(&catalog, &team, spec).unwrap();
        assert!(catalog.insert_key("acme", "search", key.clone()));
        assert!(!catalog.insert_key("acme", "missing", key.clone()));
        assert!(catalog.key("k1").is_some());

        let disabled = key
            .patched(serde_json::from_value(json!({"disabled": true})).unwrap())
            .unwrap();
        assert!(catalog.replace_key(disabled));
        assert!(catalog.key("k1").unwrap().2.disabled());

        let renamed = catalog
            .organization("globex")
            .unwrap()
            .patched(serde_json::from_value(json!({"models": ["m"]})).unwrap())
            .unwrap();
        assert!(catalog.replace_organization(renamed));
        let ids: Vec<_> = catalog
            .organizations()
            .iter()
            .map(Organization::id)
            .collect();
        assert_eq!(ids, ["acme", "globex"]);
        assert_eq!(
            catalog.organization("globex").unwrap().models(),
            Some(&["m".to_owned()][..])
        );

        let patched_team = catalog
            .team("acme", "search")
            .unwrap()
            .patched(serde_json::from_value(json!({"routes": ["messages"]})).unwrap())
            .unwrap();
        assert!(catalog.replace_team("acme", patched_team));
        // The team kept its key.
        assert_eq!(catalog.team("acme", "search").unwrap().keys().len(), 1);

        assert!(catalog.remove_key("k1"));
        assert!(!catalog.remove_key("k1"));
        assert!(catalog.remove_team("acme", "search"));
        assert!(!catalog.remove_team("acme", "search"));
        assert!(catalog.remove_organization("acme"));
        assert!(!catalog.remove_organization("acme"));

        let spec: ModelSpec = serde_json::from_value(json!({
            "name": "fast", "deployments": [{"provider": "openai", "model": "a"}],
        }))
        .unwrap();
        assert!(!catalog.put_model(entity::model(spec.clone(), &Registry::default()).unwrap()));
        assert!(catalog.put_model(entity::model(spec, &Registry::default()).unwrap()));
        assert_eq!(catalog.models().len(), 1);
        assert!(catalog.remove_model("fast"));
        assert!(!catalog.remove_model("fast"));

        let spec: PricingSpec = serde_json::from_value(json!({
            "provider": "openai", "model": "gpt-*", "effective_from": "2026-01-01T00:00:00Z",
            "input_per_million": "1", "output_per_million": "2",
        }))
        .unwrap();
        catalog.push_pricing(entity::pricing(&catalog, spec, &Registry::default()).unwrap());
        assert!(!catalog.remove_pricing(1));
        assert!(catalog.remove_pricing(0));
        assert!(catalog.pricing().is_empty());
    }
}
