//! Backend-independent storage tests: each runs against SQLite and, when
//! `NARADA_TEST_POSTGRES_URL` is set, against a PostgreSQL schema of its
//! own, with the same body.

use std::sync::Arc;

use super::{
    Settings, Storage, StorageError,
    audit::{AuditEvent, AuditRecord},
    catalog::{CatalogRows, Change, KeyRow, ModelAliasRow, OrganizationRow, PricingRow, TeamRow},
    query::{GroupBy, MAX_SUMMARY_ROWS, Spend, UsageGroup, UsageQuery, UsageRow},
    testing::{TestDatabase, error_chain},
    usage::tests::event,
};
use crate::{
    limits::Scope,
    metering::{Usage, event::UsageEvent, pricing::Picodollars},
};

const VALUE_SENTINEL: &str = "value-sentinel";

fn audit(action: &str, target_type: &str, target_id: Option<&str>) -> AuditRecord {
    AuditRecord {
        timestamp_ms: 1_000,
        actor: "admin".to_owned(),
        action: action.to_owned(),
        target_type: target_type.to_owned(),
        target_id: target_id.map(str::to_owned),
        fields: vec!["limits".to_owned()],
    }
}

fn at(timestamp_ms: i64, mut record: AuditRecord) -> AuditRecord {
    record.timestamp_ms = timestamp_ms;
    record
}

fn org(id: &str) -> Change {
    Change::InsertOrganization {
        id: id.to_owned(),
        spec: format!(r#"{{"id":"{id}"}}"#),
    }
}

fn team(organization_id: &str, id: &str) -> Change {
    Change::InsertTeam {
        organization_id: organization_id.to_owned(),
        id: id.to_owned(),
        spec: "{}".to_owned(),
    }
}

fn key(id: &str, sha256: &str) -> Change {
    Change::InsertKey {
        id: id.to_owned(),
        organization_id: "acme".to_owned(),
        team_id: "search".to_owned(),
        sha256: sha256.to_owned(),
        spec: "{}".to_owned(),
    }
}

async fn audit_rows(storage: &Storage) -> Vec<AuditEvent> {
    storage.audit_page(500, None).await.unwrap()
}

/// An organization `acme` with team `search` and key `k1`.
async fn seeded(database: &TestDatabase) -> Storage {
    let storage = database.open(Settings::default()).await;
    storage
        .apply(
            vec![org("acme"), team("acme", "search"), key("k1", "aa")],
            audit("catalog.seed", "organization", Some("acme")),
            None,
        )
        .await
        .unwrap();
    storage
}

#[tokio::test]
async fn catalog_round_trips_with_timestamps() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        assert!(storage.catalog_is_empty().await.unwrap());

        let applied = storage
            .apply(
                vec![
                    org("zeta"),
                    org("acme"),
                    team("acme", "search"),
                    key("k1", "aa"),
                    Change::PutModelAlias {
                        name: "fast".to_owned(),
                        spec: "{}".to_owned(),
                    },
                    Change::InsertPricing {
                        provider: "openai".to_owned(),
                        model: "gpt-*".to_owned(),
                        effective_from: 5,
                        spec: "{}".to_owned(),
                    },
                ],
                audit("catalog.import", "catalog", Some("catalog")),
                None,
            )
            .await
            .unwrap();
        assert_eq!(applied.pricing_ids, [1]);
        assert!(!storage.catalog_is_empty().await.unwrap());

        storage
            .apply(
                vec![Change::UpdateOrganization {
                    id: "acme".to_owned(),
                    spec: r#"{"id":"acme","limits":{}}"#.to_owned(),
                }],
                at(
                    2_000,
                    audit("organization.update", "organization", Some("acme")),
                ),
                None,
            )
            .await
            .unwrap();
        storage
            .apply(
                vec![Change::PutModelAlias {
                    name: "fast".to_owned(),
                    spec: r#"{"deployments":[]}"#.to_owned(),
                }],
                at(3_000, audit("model.put", "model", Some("fast"))),
                None,
            )
            .await
            .unwrap();

        let rows = storage
            .load_catalog()
            .await
            .map(|catalog| catalog.rows)
            .unwrap();
        let ids: Vec<_> = rows.organizations.iter().map(|row| &*row.id).collect();
        assert_eq!(ids, ["acme", "zeta"]);
        assert_eq!(
            rows.organizations[0],
            OrganizationRow {
                id: "acme".to_owned(),
                spec: r#"{"id":"acme","limits":{}}"#.to_owned(),
                created_at: 1_000,
                updated_at: 2_000,
            }
        );
        assert_eq!(rows.teams.len(), 1);
        assert_eq!(rows.keys[0].sha256, "aa");
        assert_eq!(
            rows.model_aliases[0],
            ModelAliasRow {
                name: "fast".to_owned(),
                spec: r#"{"deployments":[]}"#.to_owned(),
                created_at: 1_000,
                updated_at: 3_000,
            }
        );
        assert_eq!(
            rows.pricing[0],
            PricingRow {
                id: 1,
                provider: "openai".to_owned(),
                model: "gpt-*".to_owned(),
                effective_from: 5,
                spec: "{}".to_owned(),
                created_at: 1_000,
            }
        );
    }
}

#[tokio::test]
async fn duplicates_conflict() {
    for database in TestDatabase::all().await {
        let storage = seeded(&database).await;
        let record = || audit("x.create", "x", Some("x"));
        for change in [
            org("acme"),
            team("acme", "search"),
            key("k1", "bb"),
            key("k2", "aa"),
        ] {
            assert!(matches!(
                storage.apply(vec![change], record(), None).await,
                Err(StorageError::Conflict)
            ));
        }
        let pricing = || Change::InsertPricing {
            provider: "openai".to_owned(),
            model: "gpt".to_owned(),
            effective_from: 1,
            spec: "{}".to_owned(),
        };
        storage
            .apply(vec![pricing()], record(), None)
            .await
            .unwrap();
        assert!(matches!(
            storage.apply(vec![pricing()], record(), None).await,
            Err(StorageError::Conflict)
        ));
        // The same team id under another organization is fine.
        storage
            .apply(vec![org("beta"), team("beta", "search")], record(), None)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn missing_rows_and_parents_are_not_found() {
    for database in TestDatabase::all().await {
        let storage = seeded(&database).await;
        let missing = [
            Change::UpdateOrganization {
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteOrganization {
                id: "none".to_owned(),
            },
            Change::UpdateTeam {
                organization_id: "acme".to_owned(),
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteTeam {
                organization_id: "none".to_owned(),
                id: "search".to_owned(),
            },
            Change::UpdateKey {
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteKey {
                id: "none".to_owned(),
            },
            Change::DeleteModelAlias {
                name: "none".to_owned(),
            },
            Change::DeletePricing { id: 7 },
            team("none", "search"),
            Change::InsertKey {
                id: "k9".to_owned(),
                organization_id: "acme".to_owned(),
                team_id: "none".to_owned(),
                sha256: "cc".to_owned(),
                spec: "{}".to_owned(),
            },
        ];
        for change in missing {
            assert!(
                matches!(
                    storage
                        .apply(vec![change.clone()], audit("x", "x", Some("x")), None)
                        .await,
                    Err(StorageError::NotFound)
                ),
                "{change:?}"
            );
        }
    }
}

#[tokio::test]
async fn deleting_referenced_organizations_and_teams_conflicts() {
    for database in TestDatabase::all().await {
        let storage = seeded(&database).await;
        let record = || audit("x.delete", "x", Some("x"));
        let delete_org = || Change::DeleteOrganization {
            id: "acme".to_owned(),
        };
        let delete_team = || Change::DeleteTeam {
            organization_id: "acme".to_owned(),
            id: "search".to_owned(),
        };
        assert!(matches!(
            storage.apply(vec![delete_org()], record(), None).await,
            Err(StorageError::Conflict)
        ));
        assert!(matches!(
            storage.apply(vec![delete_team()], record(), None).await,
            Err(StorageError::Conflict)
        ));

        // Children first, in one transaction, succeeds.
        storage
            .apply(
                vec![
                    Change::DeleteKey {
                        id: "k1".to_owned(),
                    },
                    delete_team(),
                    delete_org(),
                ],
                record(),
                None,
            )
            .await
            .unwrap();
        assert!(storage.catalog_is_empty().await.unwrap());
    }
}

#[tokio::test]
async fn a_failed_change_writes_nothing_and_no_audit_row() {
    for database in TestDatabase::all().await {
        let storage = seeded(&database).await;
        assert_eq!(audit_rows(&storage).await.len(), 1);

        let error = storage
            .apply(
                vec![org("beta"), org("acme")],
                audit("organization.create", "organization", Some("beta")),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
        assert_eq!(audit_rows(&storage).await.len(), 1);
        assert_eq!(
            storage
                .load_catalog()
                .await
                .map(|catalog| catalog.rows)
                .unwrap()
                .organizations
                .len(),
            1
        );

        // Invalid JSON specs are rejected as invalid, also atomically.
        let error = storage
            .apply(
                vec![Change::InsertOrganization {
                    id: "gamma".to_owned(),
                    spec: "not json".to_owned(),
                }],
                audit("organization.create", "organization", Some("gamma")),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Invalid));
        assert_eq!(audit_rows(&storage).await.len(), 1);
    }
}

#[tokio::test]
async fn pricing_audit_rows_default_to_the_inserted_id() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        let applied = storage
            .apply(
                vec![Change::InsertPricing {
                    provider: "openai".to_owned(),
                    model: "gpt".to_owned(),
                    effective_from: 1,
                    spec: "{}".to_owned(),
                }],
                audit("pricing.create", "pricing", None),
                None,
            )
            .await
            .unwrap();
        let rows = audit_rows(&storage).await;
        assert_eq!(rows[0].id, applied.audit_id);
        assert_eq!(rows[0].target_id, applied.pricing_ids[0].to_string());

        // Without a pricing insert, a target id is required.
        let error = storage
            .apply(
                vec![org("acme")],
                audit("organization.create", "organization", None),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Invalid));
        assert!(
            storage
                .load_catalog()
                .await
                .map(|catalog| catalog.rows)
                .unwrap()
                .organizations
                .is_empty()
        );
    }
}

#[tokio::test]
async fn import_fills_an_empty_catalog_once() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        let rows = CatalogRows {
            organizations: vec![OrganizationRow {
                id: "acme".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 11,
            }],
            teams: vec![TeamRow {
                organization_id: "acme".to_owned(),
                id: "search".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            keys: vec![KeyRow {
                id: "k1".to_owned(),
                organization_id: "acme".to_owned(),
                team_id: "search".to_owned(),
                sha256: "aa".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            model_aliases: vec![ModelAliasRow {
                name: "fast".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            pricing: vec![PricingRow {
                id: 4,
                provider: "openai".to_owned(),
                model: "gpt".to_owned(),
                effective_from: 3,
                spec: "{}".to_owned(),
                created_at: 10,
            }],
        };
        let record = || AuditRecord {
            fields: Vec::new(),
            ..audit("catalog.import", "catalog", Some("catalog"))
        };
        storage.import(rows.clone(), record()).await.unwrap();
        assert_eq!(
            storage
                .load_catalog()
                .await
                .map(|catalog| catalog.rows)
                .unwrap(),
            rows
        );

        let error = storage.import(rows, record()).await.unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
        assert_eq!(audit_rows(&storage).await.len(), 1);

        // A later pricing insert continues after the imported id.
        let applied = storage
            .apply(
                vec![Change::InsertPricing {
                    provider: "openai".to_owned(),
                    model: "gpt".to_owned(),
                    effective_from: 4,
                    spec: "{}".to_owned(),
                }],
                audit("pricing.create", "pricing", None),
                None,
            )
            .await
            .unwrap();
        assert_eq!(applied.pricing_ids, [5]);
    }
}

#[tokio::test]
async fn import_refuses_any_existing_row() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        storage
            .apply(
                vec![Change::PutModelAlias {
                    name: "fast".to_owned(),
                    spec: "{}".to_owned(),
                }],
                audit("model.put", "model", Some("fast")),
                None,
            )
            .await
            .unwrap();
        let error = storage
            .import(
                CatalogRows::default(),
                audit("catalog.import", "catalog", Some("catalog")),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
    }
}

#[tokio::test]
async fn errors_never_contain_values() {
    for database in TestDatabase::all().await {
        let storage = seeded(&database).await;
        let errors = [
            storage
                .apply(
                    vec![org("acme")],
                    audit("x", "x", Some(VALUE_SENTINEL)),
                    None,
                )
                .await,
            storage
                .apply(
                    vec![Change::InsertOrganization {
                        id: VALUE_SENTINEL.to_owned(),
                        spec: VALUE_SENTINEL.to_owned(),
                    }],
                    audit("x", "x", Some("x")),
                    None,
                )
                .await,
            storage
                .apply(
                    vec![Change::DeleteKey {
                        id: VALUE_SENTINEL.to_owned(),
                    }],
                    audit("x", "x", Some("x")),
                    None,
                )
                .await,
            storage
                .apply(
                    vec![key(VALUE_SENTINEL, "aa")],
                    audit("x", "x", Some("x")),
                    None,
                )
                .await,
        ];
        for result in errors {
            let error = result.unwrap_err();
            let text = error_chain(&error);
            assert!(!text.contains(VALUE_SENTINEL), "{text}");
            assert!(!text.contains("aa"), "{text}");
        }
    }
}

fn record(index: i64) -> AuditRecord {
    AuditRecord {
        timestamp_ms: index * 10,
        actor: "ops".to_owned(),
        action: "model.put".to_owned(),
        target_type: "model".to_owned(),
        target_id: Some(format!("m{index}")),
        fields: vec!["deployments".to_owned(), "fallbacks".to_owned()],
    }
}

#[tokio::test]
async fn pages_are_newest_first_and_bounded() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        for index in 1..=5 {
            storage
                .apply(
                    vec![Change::PutModelAlias {
                        name: format!("m{index}"),
                        spec: "{}".to_owned(),
                    }],
                    record(index),
                    None,
                )
                .await
                .unwrap();
        }

        let page = storage.audit_page(2, None).await.unwrap();
        let ids: Vec<_> = page.iter().map(|event| event.id).collect();
        assert_eq!(ids, [5, 4]);
        assert_eq!(
            page[0],
            AuditEvent {
                id: 5,
                timestamp_ms: 50,
                actor: "ops".to_owned(),
                action: "model.put".to_owned(),
                target_type: "model".to_owned(),
                target_id: "m5".to_owned(),
                fields: vec!["deployments".to_owned(), "fallbacks".to_owned()],
            }
        );
        let ids: Vec<_> = storage
            .audit_page(2, Some(4))
            .await
            .unwrap()
            .iter()
            .map(|event| event.id)
            .collect();
        assert_eq!(ids, [3, 2]);
        assert_eq!(storage.audit_page(500, Some(1)).await.unwrap(), []);

        for limit in [0, 501] {
            assert!(matches!(
                storage.audit_page(limit, None).await,
                Err(StorageError::Invalid)
            ));
        }
    }
}

const DAY_MS: u64 = 86_400_000;

fn query(group_by: GroupBy) -> UsageQuery {
    UsageQuery {
        from_ms: 0,
        to_ms: i64::MAX,
        group_by,
        organization: None,
        team: None,
        key_id: None,
    }
}

fn with(
    mut event: UsageEvent,
    organization: Option<&str>,
    team: Option<&str>,
    key: &str,
) -> UsageEvent {
    event.organization = organization.map(Arc::from);
    event.team = team.map(Arc::from);
    event.key_id = Arc::from(key);
    event
}

/// Events across organizations, teams, keys, providers, models, and days.
async fn fixture(storage: &Storage) {
    let mut static_key = with(event(1, 1, 0), None, None, "static");
    static_key.provider = "anthropic";
    static_key.model = None;
    static_key.cost = None;
    let mut retried = with(event(2, 2, DAY_MS + 5), Some("acme"), Some("search"), "k1");
    retried.usage = None;
    let events = [
        static_key,
        with(event(2, 1, DAY_MS), Some("acme"), Some("search"), "k1"),
        retried,
        with(event(3, 1, DAY_MS + 9), Some("acme"), Some("ads"), "k2"),
        with(event(4, 1, 2 * DAY_MS), Some("beta"), Some("search"), "k3"),
    ];
    storage.insert_usage(&events).await.unwrap();
}

fn row(group: UsageGroup, requests: u64, attempts: u64, priced: u128) -> UsageRow {
    // Each priced event in the fixture costs 10 with tokens 1/2/3/4,
    // except the retried attempt, whose usage is unknown.
    UsageRow {
        group,
        requests,
        attempts,
        input_tokens: 0,
        output_tokens: 0,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        cost: priced * 10,
        unpriced_attempts: attempts - u64::try_from(priced).unwrap(),
    }
}

fn tokens(mut row: UsageRow, events: u128) -> UsageRow {
    row.input_tokens = events;
    row.output_tokens = 2 * events;
    row.cache_read_tokens = 3 * events;
    row.cache_write_tokens = 4 * events;
    row
}

async fn groups(storage: &Storage, query: &UsageQuery) -> Vec<UsageGroup> {
    let summary = storage.usage_summary(query.clone()).await.unwrap();
    assert!(!summary.truncated);
    summary.rows.into_iter().map(|row| row.group).collect()
}

#[tokio::test]
async fn summaries_group_by_organization_with_a_none_group() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        fixture(&storage).await;
        let summary = storage
            .usage_summary(query(GroupBy::Organization))
            .await
            .unwrap();
        assert_eq!(
            summary.rows,
            [
                tokens(row(UsageGroup::Organization(None), 1, 1, 0), 1),
                tokens(
                    row(UsageGroup::Organization(Some("acme".to_owned())), 2, 3, 3),
                    2
                ),
                tokens(
                    row(UsageGroup::Organization(Some("beta".to_owned())), 1, 1, 1),
                    1
                ),
            ]
        );
    }
}

#[tokio::test]
async fn summaries_group_by_every_option() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        fixture(&storage).await;
        let some = |value: &str| Some(value.to_owned());
        let team = |organization: Option<&str>, team: Option<&str>| UsageGroup::Team {
            organization: organization.map(str::to_owned),
            team: team.map(str::to_owned),
        };
        assert_eq!(
            groups(&storage, &query(GroupBy::Team)).await,
            [
                team(None, None),
                team(Some("acme"), Some("ads")),
                team(Some("acme"), Some("search")),
                team(Some("beta"), Some("search")),
            ]
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Key)).await,
            ["k1", "k2", "k3", "static"].map(|key| UsageGroup::Key(key.to_owned()))
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Provider)).await,
            [
                UsageGroup::Provider("anthropic".to_owned()),
                UsageGroup::Provider("openai".to_owned()),
            ]
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Model)).await,
            [
                UsageGroup::Model(None),
                UsageGroup::Model(some("model-sentinel")),
            ]
        );
        let summary = storage.usage_summary(query(GroupBy::Day)).await.unwrap();
        assert_eq!(
            summary.rows,
            [
                tokens(row(UsageGroup::Day("1970-01-01".to_owned()), 1, 1, 0), 1),
                tokens(row(UsageGroup::Day("1970-01-02".to_owned()), 2, 3, 3), 2),
                tokens(row(UsageGroup::Day("1970-01-03".to_owned()), 1, 1, 1), 1),
            ]
        );
    }
}

#[tokio::test]
async fn summaries_filter_and_bound_time() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        fixture(&storage).await;
        let filtered =
            |organization: Option<&str>, team: Option<&str>, key: Option<&str>| UsageQuery {
                organization: organization.map(str::to_owned),
                team: team.map(str::to_owned),
                key_id: key.map(str::to_owned),
                ..query(GroupBy::Key)
            };
        let key = |id: &str| UsageGroup::Key(id.to_owned());
        assert_eq!(
            groups(&storage, &filtered(Some("acme"), None, None)).await,
            [key("k1"), key("k2")]
        );
        assert_eq!(
            groups(&storage, &filtered(Some("acme"), Some("search"), None)).await,
            [key("k1")]
        );
        assert_eq!(
            groups(&storage, &filtered(None, Some("search"), None)).await,
            [key("k1"), key("k3")]
        );
        assert_eq!(
            groups(&storage, &filtered(None, None, Some("k3"))).await,
            [key("k3")]
        );
        assert_eq!(
            groups(&storage, &filtered(Some("beta"), None, Some("k1"))).await,
            []
        );

        // `from` is inclusive and `to` exclusive.
        let window = UsageQuery {
            from_ms: i64::try_from(DAY_MS).unwrap(),
            to_ms: i64::try_from(DAY_MS + 9).unwrap(),
            ..query(GroupBy::Key)
        };
        let summary = storage.usage_summary((window).clone()).await.unwrap();
        assert_eq!(summary.rows.len(), 1);
        assert_eq!(summary.rows[0].attempts, 2);
        assert_eq!(summary.rows[0].requests, 1);

        for (from_ms, to_ms) in [(5, 5), (6, 5)] {
            let invalid = UsageQuery {
                from_ms,
                to_ms,
                ..query(GroupBy::Key)
            };
            assert!(matches!(
                storage.usage_summary((invalid).clone()).await,
                Err(StorageError::Invalid)
            ));
        }
    }
}

#[tokio::test]
async fn summaries_truncate_beyond_the_row_limit() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        let events: Vec<_> = (0..=u128::try_from(MAX_SUMMARY_ROWS).unwrap())
            .map(|request| with(event(request, 1, 0), None, None, &format!("k{request:05}")))
            .collect();
        storage.insert_usage(&events).await.unwrap();
        let summary = storage.usage_summary(query(GroupBy::Key)).await.unwrap();
        assert!(summary.truncated);
        assert_eq!(summary.rows.len(), MAX_SUMMARY_ROWS);
        assert_eq!(summary.rows[0].group, UsageGroup::Key("k00000".to_owned()));

        database
            .execute(&storage, "DELETE FROM usage_events WHERE key_id = 'k00000'")
            .await;
        let summary = storage.usage_summary(query(GroupBy::Key)).await.unwrap();
        assert!(!summary.truncated);
        assert_eq!(summary.rows.len(), MAX_SUMMARY_ROWS);
    }
}

#[tokio::test]
async fn sums_beyond_i64_are_exact() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        let max = u64::try_from(i64::MAX).unwrap();
        let events: Vec<_> = (1..=5)
            .map(|request| {
                let mut event = event(request, 1, 0);
                event.cost = Some(Picodollars::from(max));
                event.usage = Some(Usage {
                    input_tokens: max,
                    output_tokens: max - 1,
                    cache_read_tokens: 0,
                    cache_write_tokens: 1,
                });
                event
            })
            .collect();
        storage.insert_usage(&events).await.unwrap();

        let summary = storage
            .usage_summary(query(GroupBy::Organization))
            .await
            .unwrap();
        let expected = 5 * u128::from(max);
        assert_eq!(summary.rows[0].cost, expected);
        assert_eq!(summary.rows[0].input_tokens, expected);
        assert_eq!(summary.rows[0].output_tokens, expected - 5);
        assert_eq!(summary.rows[0].cache_write_tokens, 5);
        assert_eq!(summary.rows[0].unpriced_attempts, 0);

        let spend = storage
            .spend(vec![(Scope::Key(Arc::from("k1")), None)])
            .await
            .unwrap();
        assert_eq!(
            spend,
            [Spend {
                cost: expected,
                tokens: 2 * expected,
            }]
        );
    }
}

#[tokio::test]
async fn spend_is_per_scope_and_since() {
    for database in TestDatabase::all().await {
        let storage = database.open(Settings::default()).await;
        fixture(&storage).await;
        let day = i64::try_from(DAY_MS).unwrap();
        let organization = |id: &str| Scope::Organization(Arc::from(id));
        let team = |organization: &str, team: &str| Scope::Team {
            organization: Arc::from(organization),
            team: Arc::from(team),
        };
        let key = |id: &str| Scope::Key(Arc::from(id));
        let spend = |cost: u128, events: u128| Spend {
            cost,
            tokens: events * 10,
        };
        let scopes = [
            (organization("acme"), None),
            (team("acme", "search"), None),
            (team("beta", "search"), None),
            (key("k1"), None),
            (key("static"), None),
            (organization("acme"), Some(day + 6)),
            (key("k1"), Some(day + 1)),
            (organization("missing"), None),
            (organization("beta"), Some(3 * day)),
        ];
        assert_eq!(
            storage.spend(scopes.to_vec()).await.unwrap(),
            [
                spend(30, 2),
                spend(20, 1),
                spend(10, 1),
                spend(20, 1),
                spend(0, 1),
                spend(10, 1),
                spend(10, 0),
                spend(0, 0),
                spend(0, 0),
            ]
        );
        assert_eq!(storage.spend(vec![]).await.unwrap(), []);
    }
}
