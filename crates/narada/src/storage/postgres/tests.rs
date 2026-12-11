//! PostgreSQL-specific tests. They run only when `NARADA_TEST_POSTGRES_URL`
//! is set, each in a schema of its own; otherwise they print a notice and
//! pass. Backend-independent behavior is tested in `storage::tests` against
//! both backends.

use std::{future::poll_fn, time::Duration};

use tokio_postgres::AsyncMessage;

use super::{schema::SCHEMA_VERSION, *};
use crate::storage::{
    Storage,
    audit::AuditRecord,
    catalog::Change,
    copy::copy_from_sqlite,
    testing::{Schema, TempDir, error_chain},
    usage::tests::event,
};

fn record(target: &str) -> AuditRecord {
    AuditRecord {
        timestamp_ms: 1_000,
        actor: "ops".to_owned(),
        action: "organization.create".to_owned(),
        target_type: "organization".to_owned(),
        target_id: Some(target.to_owned()),
        fields: Vec::new(),
    }
}

fn org(id: &str) -> Change {
    Change::InsertOrganization {
        id: id.to_owned(),
        spec: format!(r#"{{"id":"{id}"}}"#),
    }
}

async fn tables(storage: &Storage) -> Vec<String> {
    storage
        .postgres()
        .unwrap()
        .client()
        .await
        .unwrap()
        .query(
            "SELECT table_name::text FROM information_schema.tables \
             WHERE table_schema = current_schema() ORDER BY table_name",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn migrations_create_every_table_once() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    assert_eq!(storage.schema_version(), SCHEMA_VERSION);
    let expected = [
        "audit_events",
        "catalog_state",
        "cluster_nodes",
        "model_aliases",
        "narada_schema",
        "narada_sequences",
        "organizations",
        "pricing",
        "teams",
        "usage_events",
        "virtual_keys",
    ];
    let found = tables(&storage).await;
    for table in expected {
        assert!(
            found.iter().any(|name| name == table),
            "{table} in {found:?}"
        );
    }
    // Reconnecting applies nothing new and keeps data.
    storage
        .apply(vec![org("acme")], record("acme"), None)
        .await
        .unwrap();
    drop(storage);
    let storage = schema.open(StorageSettings::default()).await;
    assert_eq!(
        storage
            .load_catalog()
            .await
            .unwrap()
            .rows
            .organizations
            .len(),
        1
    );
    let versions: Vec<i32> = storage
        .postgres()
        .unwrap()
        .client()
        .await
        .unwrap()
        .query("SELECT version FROM narada_schema ORDER BY version", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let numbers: Vec<_> = schema::MIGRATIONS
        .iter()
        .map(|(version, _)| i32::try_from(*version).unwrap())
        .collect();
    assert_eq!(versions, numbers);
}

#[tokio::test]
async fn concurrent_nodes_migrate_once() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let starts: Vec<_> = (0..6)
        .map(|_| {
            let settings = schema.settings(StorageSettings::default());
            tokio::spawn(async move { Storage::connect(settings).await })
        })
        .collect();
    for start in starts {
        assert_eq!(
            start.await.unwrap().unwrap().schema_version(),
            SCHEMA_VERSION
        );
    }
}

#[tokio::test]
async fn newer_and_foreign_schemas_are_refused() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    storage
        .postgres()
        .unwrap()
        .client()
        .await
        .unwrap()
        .execute("INSERT INTO narada_schema (version) VALUES (99)", &[])
        .await
        .unwrap();
    let error = Storage::connect(schema.settings(StorageSettings::default()))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("database schema version 99 is newer than the supported version {SCHEMA_VERSION}")
    );

    let Some(foreign) = Schema::create().await else {
        return;
    };
    let (client, connection) = tokio_postgres::connect(
        &crate::storage::testing::postgres_url().unwrap(),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    let task = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "CREATE TABLE {}.organizations (x int)",
            foreign.name()
        ))
        .await
        .unwrap();
    drop(client);
    task.await.ok();
    assert!(matches!(
        Storage::connect(foreign.settings(StorageSettings::default())).await,
        Err(StorageError::Unsupported)
    ));
}

#[tokio::test]
async fn changes_bump_the_version_notify_and_refuse_stale_versions() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    let postgres = storage.postgres().unwrap().clone();
    let (listener, mut connection) = postgres.connect_dedicated().await.unwrap();
    let (sender, mut payloads) = tokio::sync::mpsc::unbounded_channel();
    let driver = tokio::spawn(async move {
        while let Some(Ok(message)) = poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notification(notification) = message {
                sender.send(notification.payload().to_owned()).ok();
            }
        }
    });
    listener
        .batch_execute(&format!("LISTEN {CATALOG_CHANNEL}"))
        .await
        .unwrap();

    assert_eq!(storage.catalog_version().await.unwrap(), Some(0));
    let applied = storage
        .apply(vec![org("acme")], record("acme"), Some(0))
        .await
        .unwrap();
    assert_eq!(applied.version, Some(1));
    // Channels are database-wide, so tests in other schemas may notify too;
    // this change's version must arrive.
    tokio::time::timeout(Duration::from_secs(5), async {
        while payloads.recv().await.unwrap() != "1" {}
    })
    .await
    .unwrap();

    // A change validated against version 0 no longer commits.
    assert!(matches!(
        storage
            .apply(vec![org("beta")], record("beta"), Some(0))
            .await,
        Err(StorageError::Stale)
    ));
    // A failed change neither bumps the version nor notifies.
    assert!(matches!(
        storage
            .apply(vec![org("acme")], record("acme"), Some(1))
            .await,
        Err(StorageError::Conflict)
    ));
    let loaded = storage.load_catalog().await.unwrap();
    assert_eq!(loaded.version, Some(1));
    assert_eq!(loaded.rows.organizations.len(), 1);
    assert_eq!(storage.audit_page(500, None).await.unwrap().len(), 1);
    driver.abort();
}

#[tokio::test]
async fn failed_inserts_consume_no_ids() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    let pricing = |from: i64| Change::InsertPricing {
        provider: "openai".to_owned(),
        model: "gpt".to_owned(),
        effective_from: from,
        spec: "{}".to_owned(),
    };
    let audit = || AuditRecord {
        target_id: None,
        ..record("x")
    };
    assert_eq!(
        storage
            .apply(vec![pricing(1)], audit(), None)
            .await
            .unwrap()
            .pricing_ids,
        [1]
    );
    assert!(
        storage
            .apply(vec![pricing(1)], audit(), None)
            .await
            .is_err()
    );
    let applied = storage
        .apply(vec![pricing(2)], audit(), None)
        .await
        .unwrap();
    assert_eq!(applied.pricing_ids, [2]);
    assert_eq!(applied.audit_id, 2);
    // Deleted ids are never reused, as with AUTOINCREMENT.
    storage
        .apply(vec![Change::DeletePricing { id: 2 }], record("2"), None)
        .await
        .unwrap();
    assert_eq!(
        storage
            .apply(vec![pricing(3)], audit(), None)
            .await
            .unwrap()
            .pricing_ids,
        [3]
    );
}

#[tokio::test]
async fn retention_runs_on_one_node_at_a_time() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    storage
        .insert_usage(&[event(1, 1, 10), event(2, 1, 20), event(3, 1, 30)])
        .await
        .unwrap();
    // Another node holds the retention lock: this one deletes nothing.
    let holder = storage.postgres().unwrap().client().await.unwrap();
    holder
        .execute(
            &format!(
                "SELECT pg_advisory_lock({}, {})",
                0x4e41_0002,
                advisory_key()
            ),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(storage.prune_usage(25, 1).await.unwrap(), 0);
    holder
        .execute(
            &format!(
                "SELECT pg_advisory_unlock({}, {})",
                0x4e41_0002,
                advisory_key()
            ),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(storage.prune_usage(25, 1).await.unwrap(), 2);
    assert_eq!(storage.usage_count().await, 1);
    assert_eq!(storage.prune_usage(25, 1).await.unwrap(), 0);
}

#[tokio::test]
async fn duplicate_attempts_are_ignored_within_and_across_batches() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    assert_eq!(
        storage
            .insert_usage(&[event(1, 1, 0), event(1, 1, 0), event(2, 1, 0)])
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        storage
            .insert_usage(&[event(2, 1, 0), event(3, 1, 0)])
            .await
            .unwrap(),
        1
    );
    assert_eq!(storage.usage_count().await, 3);
}

#[tokio::test]
async fn usage_events_keep_their_routing_rule() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let storage = schema.open(StorageSettings::default()).await;
    let mut routed = event(1, 1, 0);
    routed.alias = Some(std::sync::Arc::from("fast"));
    routed.rule = Some(2);
    storage
        .insert_usage(&[routed, event(2, 1, 0)])
        .await
        .unwrap();
    let client = storage.postgres().unwrap().client().await.unwrap();
    let rules: Vec<Option<i32>> = client
        .query("SELECT rule FROM usage_events ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(rules, [Some(2), None]);
    // Negative rules are refused like in SQLite.
    assert!(
        client
            .execute("UPDATE usage_events SET rule = -1", &[])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn copies_a_sqlite_database_into_an_empty_one_only() {
    let Some(schema) = Schema::create().await else {
        return;
    };
    let dir = TempDir::new();
    let sqlite = dir.open();
    sqlite
        .apply(
            vec![
                org("acme"),
                Change::InsertPricing {
                    provider: "openai".to_owned(),
                    model: "gpt".to_owned(),
                    effective_from: 1,
                    spec: "{}".to_owned(),
                },
            ],
            record("acme"),
            None,
        )
        .await
        .unwrap();
    sqlite
        .apply(vec![Change::DeletePricing { id: 1 }], record("1"), None)
        .await
        .unwrap();
    let mut events: Vec<_> = (1..=2_500).map(|request| event(request, 1, 5)).collect();
    events[0].alias = Some(std::sync::Arc::from("fast"));
    events[0].rule = Some(3);
    sqlite.insert_usage(&events).await.unwrap();
    let source = dir.sqlite();

    let target = schema.open(StorageSettings::default()).await;
    let copied = copy_from_sqlite(&source, &target).await.unwrap();
    assert_eq!(copied.organizations, 1);
    assert_eq!(copied.pricing, 0);
    assert_eq!(copied.usage_events, 2_500);
    assert_eq!(copied.audit_events, 2);
    let rules: Vec<Option<i32>> = target
        .postgres()
        .unwrap()
        .client()
        .await
        .unwrap()
        .query("SELECT rule FROM usage_events ORDER BY id LIMIT 2", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(rules, [Some(3), None]);
    assert_eq!(
        target.load_catalog().await.unwrap().rows,
        sqlite.load_catalog().await.unwrap().rows
    );
    assert_eq!(
        target.audit_page(500, None).await.unwrap(),
        sqlite.audit_page(500, None).await.unwrap()
    );
    let everything = crate::storage::query::UsageQuery {
        from_ms: 0,
        to_ms: i64::MAX,
        group_by: crate::storage::query::GroupBy::Key,
        organization: None,
        team: None,
        key_id: None,
    };
    assert_eq!(
        target.usage_summary(everything.clone()).await.unwrap(),
        sqlite.usage_summary(everything).await.unwrap()
    );
    assert_eq!(target.catalog_version().await.unwrap(), Some(1));
    // Ids continue after the copied ones, including deleted pricing ids.
    let applied = target
        .apply(
            vec![Change::InsertPricing {
                provider: "openai".to_owned(),
                model: "gpt".to_owned(),
                effective_from: 2,
                spec: "{}".to_owned(),
            }],
            AuditRecord {
                target_id: None,
                ..record("x")
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!((applied.pricing_ids[0], applied.audit_id), (2, 3));

    // A non-empty target is refused and left unchanged.
    assert!(matches!(
        copy_from_sqlite(&source, &target).await,
        Err(StorageError::Conflict)
    ));
    assert_eq!(target.usage_count().await, 2_500);
}

#[tokio::test]
async fn connection_errors_never_reveal_the_url() {
    // A closed local port: the error is "unavailable" and names nothing.
    let settings = Settings {
        url: crate::config::Secret::new(
            "postgres://url-user:url-password-sentinel@127.0.0.1:9/url-database".to_owned(),
        ),
        tls: crate::config::PostgresTls::Disable,
        pool_size: 1,
        connect_timeout: Duration::from_secs(2),
        storage: StorageSettings::default(),
        search_path: None,
    };
    let error = Postgres::connect(settings).await.unwrap_err();
    assert!(error.is_unavailable(), "{error:?}");
    let text = format!("{} {error:?}", error_chain(&error));
    for secret in [
        "url-user",
        "url-password-sentinel",
        "127.0.0.1",
        "url-database",
    ] {
        assert!(!text.contains(secret), "{text}");
    }

    // Wrong credentials against the test server: only the SQLSTATE remains.
    let Some(url) = crate::storage::testing::postgres_url() else {
        return;
    };
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    config.password("url-password-sentinel");
    let Some(tokio_postgres::config::Host::Tcp(host)) = config.get_hosts().first().cloned() else {
        return;
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config.get_user().unwrap_or_default().to_owned();
    let database = config.get_dbname().unwrap_or_default().to_owned();
    let settings = Settings {
        url: crate::config::Secret::new(format!(
            "postgres://{user}:url-password-sentinel@{host}:{port}/{database}"
        )),
        tls: crate::config::PostgresTls::Disable,
        pool_size: 1,
        connect_timeout: Duration::from_secs(2),
        storage: StorageSettings::default(),
        search_path: None,
    };
    let error = Postgres::connect(settings).await.unwrap_err();
    let text = format!("{} {error:?}", error_chain(&error));
    for secret in ["url-password-sentinel", host.as_str(), user.as_str()] {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}
