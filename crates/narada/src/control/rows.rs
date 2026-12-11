//! Conversion between the catalog and its stored rows. Each row's `spec`
//! is the entity's JSON spec without children: teams are rows of their
//! own, as are keys.

use std::collections::HashMap;

use serde::de::DeserializeOwned;

use crate::{
    catalog::{
        Catalog, Key, Model, Organization, PricingEntry, Team,
        spec::{CatalogSpec, KeySpec, ModelSpec, OrganizationSpec, PricingSpec, TeamSpec},
    },
    config::ConfigError,
    providers::registry::Registry,
    storage::{
        catalog::{CatalogRows, KeyRow, ModelAliasRow, OrganizationRow, PricingRow, TeamRow},
        millis,
    },
};

/// A catalog entity with creation and update times.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum EntityId {
    Organization(String),
    Team { organization: String, team: String },
    Key(String),
    Model(String),
}

/// When an entity was created and last updated, in milliseconds since the
/// epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stamp {
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

/// The stored id and creation time of one price entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PricingRef {
    pub(crate) id: i64,
    pub(crate) created_at: i64,
}

/// The catalog read from storage, with what the API shows beyond it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Stored {
    pub(crate) catalog: Catalog,
    pub(crate) stamps: HashMap<EntityId, Stamp>,
    /// One per price entry, in [`Catalog::pricing`] order.
    pub(crate) pricing: Vec<PricingRef>,
    /// The stored catalog version (PostgreSQL only); set by the caller.
    pub(crate) version: Option<i64>,
}

const ORGANIZATION_EXPECTED: &str = "a JSON organization without teams";
const TEAM_EXPECTED: &str = "a JSON team without keys";
const KEY_EXPECTED: &str = "a JSON virtual key";
const MODEL_EXPECTED: &str = "a JSON model alias";
const PRICING_EXPECTED: &str = "a JSON price entry";
const ROW_ID_EXPECTED: &str = "the id of its row";

fn invalid(path: String, expected: &'static str) -> ConfigError {
    ConfigError::InvalidEntry { path, expected }
}

fn parse<T: DeserializeOwned>(
    spec: &str,
    path: impl FnOnce() -> String,
    expected: &'static str,
) -> Result<T, ConfigError> {
    // serde messages can quote stored values, so only the path is kept.
    serde_json::from_str(spec).map_err(|_| invalid(path(), expected))
}

/// Assembles stored rows into a catalog, keeping teams under their
/// organization and keys under their team, and validates it with the rules
/// of the TOML file. Paths start with `stored`.
///
/// # Errors
/// Returns [`ConfigError::InvalidEntry`] naming the first invalid row or
/// field, including a deployment or price entry whose provider `providers`
/// does not define. Messages never hold a value.
pub(crate) fn load(rows: CatalogRows, providers: &Registry) -> Result<Stored, ConfigError> {
    let CatalogRows {
        organizations: organization_rows,
        teams: team_rows,
        keys: key_rows,
        model_aliases: model_rows,
        pricing: pricing_rows,
    } = rows;
    let mut stamps = HashMap::new();
    let mut spec = CatalogSpec::default();

    let mut organization_index = HashMap::new();
    for (index, row) in organization_rows.into_iter().enumerate() {
        let path = || format!("stored organizations[{index}]");
        let organization: OrganizationSpec = parse(&row.spec, path, ORGANIZATION_EXPECTED)?;
        if organization.id != row.id {
            return Err(invalid(format!("{}.id", path()), ROW_ID_EXPECTED));
        }
        if !organization.teams.is_empty() {
            return Err(invalid(path(), ORGANIZATION_EXPECTED));
        }
        stamps.insert(
            EntityId::Organization(row.id.clone()),
            Stamp {
                created_at: row.created_at,
                updated_at: row.updated_at,
            },
        );
        organization_index.insert(row.id, index);
        spec.organizations.push(organization);
    }

    let mut team_index = HashMap::new();
    for (row_index, row) in team_rows.into_iter().enumerate() {
        let Some(&organization) = organization_index.get(&row.organization_id) else {
            return Err(invalid(
                format!("stored teams[{row_index}]"),
                "a team of a stored organization",
            ));
        };
        let teams = &mut spec.organizations[organization].teams;
        let index = teams.len();
        let path = || format!("stored organizations[{organization}].teams[{index}]");
        let team: TeamSpec = parse(&row.spec, path, TEAM_EXPECTED)?;
        if team.id != row.id {
            return Err(invalid(format!("{}.id", path()), ROW_ID_EXPECTED));
        }
        if !team.keys.is_empty() {
            return Err(invalid(path(), TEAM_EXPECTED));
        }
        teams.push(team);
        stamps.insert(
            EntityId::Team {
                organization: row.organization_id.clone(),
                team: row.id.clone(),
            },
            Stamp {
                created_at: row.created_at,
                updated_at: row.updated_at,
            },
        );
        team_index.insert((row.organization_id, row.id), (organization, index));
    }

    for (row_index, row) in key_rows.into_iter().enumerate() {
        let Some(&(organization, team)) =
            team_index.get(&(row.organization_id.clone(), row.team_id.clone()))
        else {
            return Err(invalid(
                format!("stored keys[{row_index}]"),
                "a key of a stored team",
            ));
        };
        let keys = &mut spec.organizations[organization].teams[team].keys;
        let index = keys.len();
        let path = || format!("stored organizations[{organization}].teams[{team}].keys[{index}]");
        let key: KeySpec = parse(&row.spec, path, KEY_EXPECTED)?;
        if key.id != row.id {
            return Err(invalid(format!("{}.id", path()), ROW_ID_EXPECTED));
        }
        if key.sha256 != row.sha256 {
            return Err(invalid(
                format!("{}.sha256", path()),
                "the sha256 of its row",
            ));
        }
        keys.push(key);
        stamps.insert(
            EntityId::Key(row.id),
            Stamp {
                created_at: row.created_at,
                updated_at: row.updated_at,
            },
        );
    }

    for (index, row) in model_rows.into_iter().enumerate() {
        let path = || format!("stored models[{index}]");
        let model: ModelSpec = parse(&row.spec, path, MODEL_EXPECTED)?;
        if model.name != row.name {
            return Err(invalid(format!("{}.name", path()), "the name of its row"));
        }
        stamps.insert(
            EntityId::Model(row.name),
            Stamp {
                created_at: row.created_at,
                updated_at: row.updated_at,
            },
        );
        spec.models.push(model);
    }

    let mut pricing = Vec::with_capacity(pricing_rows.len());
    for (index, row) in pricing_rows.into_iter().enumerate() {
        let entry: PricingSpec = parse(
            &row.spec,
            || format!("stored pricing[{index}]"),
            PRICING_EXPECTED,
        )?;
        pricing.push(PricingRef {
            id: row.id,
            created_at: row.created_at,
        });
        spec.pricing.push(entry);
    }

    Ok(Stored {
        catalog: Catalog::from_spec_with(spec, "stored ", providers)?,
        stamps,
        pricing,
        version: None,
    })
}

/// The stored spec of an organization's own fields.
pub(crate) fn organization_spec(organization: &Organization) -> Result<String, serde_json::Error> {
    serde_json::to_string(&organization.to_spec_without_teams())
}

/// The stored spec of a team's own fields.
pub(crate) fn team_spec(team: &Team) -> Result<String, serde_json::Error> {
    serde_json::to_string(&team.to_spec_without_keys())
}

/// The stored spec of a key, with its hash.
pub(crate) fn key_spec(key: &Key) -> Result<String, serde_json::Error> {
    serde_json::to_string(&key.to_spec())
}

pub(crate) fn model_spec(model: &Model) -> Result<String, serde_json::Error> {
    serde_json::to_string(&model.to_spec())
}

pub(crate) fn pricing_spec(entry: &PricingEntry) -> Result<String, serde_json::Error> {
    serde_json::to_string(&entry.to_spec())
}

/// Every row of `catalog`, created at `now_ms`, for `narada db import`.
/// Pricing rows are numbered from 1 in catalog order.
///
/// # Errors
/// A spec cannot be serialized.
pub(crate) fn import_rows(
    catalog: &Catalog,
    now_ms: i64,
) -> Result<CatalogRows, serde_json::Error> {
    let mut rows = CatalogRows::default();
    for organization in catalog.organizations() {
        rows.organizations.push(OrganizationRow {
            id: organization.id().to_owned(),
            spec: organization_spec(organization)?,
            created_at: now_ms,
            updated_at: now_ms,
        });
        for team in organization.teams() {
            rows.teams.push(TeamRow {
                organization_id: organization.id().to_owned(),
                id: team.id().to_owned(),
                spec: team_spec(team)?,
                created_at: now_ms,
                updated_at: now_ms,
            });
            for key in team.keys() {
                rows.keys.push(KeyRow {
                    id: key.id().to_owned(),
                    organization_id: organization.id().to_owned(),
                    team_id: team.id().to_owned(),
                    sha256: key.sha256(),
                    spec: key_spec(key)?,
                    created_at: now_ms,
                    updated_at: now_ms,
                });
            }
        }
    }
    for model in catalog.models() {
        rows.model_aliases.push(ModelAliasRow {
            name: model.name().to_owned(),
            spec: model_spec(model)?,
            created_at: now_ms,
            updated_at: now_ms,
        });
    }
    for (id, entry) in (1..).zip(catalog.pricing()) {
        rows.pricing.push(PricingRow {
            id,
            provider: entry.provider().name().to_owned(),
            model: entry.model().to_owned(),
            effective_from: millis(entry.effective_from()),
            spec: pricing_spec(entry)?,
            created_at: now_ms,
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        providers::capabilities::Dialect,
        storage::{audit::AuditRecord, testing::TempDir},
    };

    const CATALOG: &str = r#"
[[organizations]]
id = "globex"

[[organizations]]
id = "acme"
models = ["fast"]
[organizations.limits]
budget_usd = "12.5"
budget_period = "monthly"

[[organizations.teams]]
id = "search"

[[organizations.teams.keys]]
id = "search-b"
sha256 = "0000000000000000000000000000000000000000000000000000000000000002"
expires_at = 2031-01-01T00:00:00+02:00

[[organizations.teams.keys]]
id = "search-a"
sha256 = "0000000000000000000000000000000000000000000000000000000000000001"
disabled = true

[[models]]
name = "fast"
strategy = "least_in_flight"
[[models.deployments]]
provider = "openai"
model = "gpt-test"
weight = 3
tags = ["eu"]
[[models.rules]]
when = { team = ["search"], header = { name = "x-narada-route-region", values = ["eu"] } }
require_tags = ["eu"]

[[pricing]]
provider = "openai"
model = "gpt-*"
effective_from = 2026-01-01T00:00:00Z
input_per_million = "1.25"
output_per_million = "10"
"#;

    fn toml_catalog() -> Catalog {
        let spec: CatalogSpec = toml::from_str(CATALOG).unwrap();
        Catalog::from_spec(spec, "").unwrap()
    }

    fn audit() -> AuditRecord {
        AuditRecord {
            timestamp_ms: 5,
            actor: "cli".to_owned(),
            action: "catalog.import".to_owned(),
            target_type: "catalog".to_owned(),
            target_id: Some("catalog".to_owned()),
            fields: Vec::new(),
        }
    }

    #[tokio::test]
    async fn catalogs_round_trip_through_the_database() {
        let dir = TempDir::new();
        let storage = dir.open();
        let catalog = toml_catalog();
        storage
            .import(import_rows(&catalog, 7).unwrap(), audit())
            .await
            .unwrap();
        let stored = load(
            storage.load_catalog().await.unwrap().rows,
            &Registry::default(),
        )
        .unwrap();

        // Rows come back ordered by id; the entities are the same.
        let ids: Vec<_> = stored
            .catalog
            .organizations()
            .iter()
            .map(Organization::id)
            .collect();
        assert_eq!(ids, ["acme", "globex"]);
        let original = catalog.organization("acme").unwrap();
        let loaded = stored.catalog.organization("acme").unwrap();
        assert_eq!(loaded.limits(), original.limits());
        assert_eq!(loaded.models(), original.models());
        for key in ["search-a", "search-b"] {
            assert_eq!(
                stored.catalog.key(key).unwrap().2,
                catalog.key(key).unwrap().2
            );
        }
        assert_eq!(stored.catalog.models(), catalog.models());
        assert_eq!(stored.catalog.pricing(), catalog.pricing());
        assert_eq!(
            stored.pricing,
            [PricingRef {
                id: 1,
                created_at: 7
            }]
        );
        assert_eq!(
            stored.stamps[&EntityId::Key("search-a".to_owned())],
            Stamp {
                created_at: 7,
                updated_at: 7
            }
        );
        assert_eq!(stored.stamps.len(), 2 + 1 + 2 + 1);
    }

    #[test]
    fn invalid_stored_rows_fail_with_a_path_and_without_values() {
        let catalog = toml_catalog();
        let rows = import_rows(&catalog, 7).unwrap();

        let mut broken = rows.clone();
        broken.organizations[0].spec =
            r#"{"id":"globex","limits":{"budget_usd":"-1-sentinel"}}"#.to_owned();
        let error = load(broken, &Registry::default()).unwrap_err().to_string();
        assert!(
            error.starts_with("invalid stored organizations[0].limits.budget_usd"),
            "{error}"
        );
        assert!(!error.contains("sentinel"), "{error}");

        let mut broken = rows.clone();
        broken.keys[0].spec = "not-json-sentinel".to_owned();
        let error = load(broken, &Registry::default()).unwrap_err().to_string();
        assert!(
            error.starts_with("invalid stored organizations[1].teams[0].keys[0]"),
            "{error}"
        );
        assert!(!error.contains("sentinel"), "{error}");

        let mut broken = rows.clone();
        broken.keys[1].sha256 = format!("{:064x}", 9);
        let error = load(broken, &Registry::default()).unwrap_err().to_string();
        assert!(error.contains("keys[1].sha256"), "{error}");

        let mut broken = rows;
        broken.model_aliases[0].name = "other".to_owned();
        let error = load(broken, &Registry::default()).unwrap_err().to_string();
        assert!(error.contains("stored models[0].name"), "{error}");
    }

    #[test]
    fn stored_rows_may_name_only_configured_custom_providers() {
        let mut rows = import_rows(&toml_catalog(), 7).unwrap();
        rows.model_aliases[0].spec =
            r#"{"name":"fast","deployments":[{"provider":"groq","model":"m"}]}"#.to_owned();
        rows.model_aliases[0].name = "fast".to_owned();
        rows.pricing[0].spec = r#"{"provider":"groq","model":"m*","effective_from":"2026-01-01T00:00:00Z","input_per_million":"1","output_per_million":"2"}"#.to_owned();

        // Without the custom provider, as in a TOML file without it.
        let error = load(rows.clone(), &Registry::default())
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "invalid stored models[0].deployments[0].provider; expected openai or anthropic"
        );
        let other = Registry::with_custom([("other", Dialect::OpenAi)]);
        let error = load(rows.clone(), &other).unwrap_err().to_string();
        assert_eq!(
            error,
            "invalid stored models[0].deployments[0].provider; \
             expected openai, anthropic, or a configured custom provider"
        );

        let registry = Registry::with_custom([("groq", Dialect::Anthropic)]);
        let stored = load(rows, &registry).unwrap();
        let groq = registry.get("groq").unwrap();
        let model = stored.catalog.model("fast").unwrap();
        assert_eq!(model.deployments()[0].provider(), groq);
        assert!(model_spec(model).unwrap().contains(r#""provider":"groq""#));
        assert_eq!(stored.catalog.pricing()[0].provider(), groq);
        let rows = import_rows(&stored.catalog, 8).unwrap();
        assert_eq!(rows.pricing[0].provider, "groq");
    }
}
