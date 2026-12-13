use std::time::{Duration, SystemTime};

use serde_json::json;

use super::{
    build,
    entity::{self, EntityError},
    spec::{
        CatalogSpec, DeploymentSpec, KeyPatch, KeySpec, LevelPatch, LimitsSpec, ModelSpec,
        OrganizationSpec, PricingSpec, TeamSpec, Timestamp,
    },
    validate::{
        BUDGET_EXPECTED, KEY_ID_EXPECTED, OFFSET_DATE_TIME_EXPECTED, PRICE_EXPECTED,
        SHA256_EXPECTED, TENANT_ID_EXPECTED,
    },
    *,
};
use crate::{
    config::{ConfigError, ProviderEnablement},
    limits::{Limits, Period, Scope},
    providers::{capabilities::Provider, registry::Registry},
};

fn hash(index: usize) -> String {
    format!("{index:064x}")
}

/// A catalog document that sets every field of every entity.
const FULL_TOML: &str = r#"
[[organizations]]
id = "acme"
routes = ["chat_completions", "messages"]
models = ["fast", "gpt-5*"]
[organizations.limits]
requests_per_minute = 600
tokens_per_minute = 200000
max_concurrent_requests = 20
budget_usd = "500.25"
budget_period = "daily"
token_quota = 50000000
token_quota_period = "total"

[[organizations.teams]]
id = "search"
models = ["*"]
[organizations.teams.limits]
budget_usd = "0.000001"

[[organizations.teams.keys]]
id = "search-prod.1"
sha256 = "0000000000000000000000000000000000000000000000000000000000000001"
expires_at = 2027-03-01T05:30:00+05:30
disabled = true
routes = ["messages"]
models = ["claude-*"]
[organizations.teams.keys.limits]
max_concurrent_requests = 4

[[organizations.teams.keys]]
id = "search-prod.2"
sha256 = "0000000000000000000000000000000000000000000000000000000000000002"

[[organizations.teams]]
id = "empty"

[[organizations]]
id = "other"

[[models]]
name = "fast"
strategy = "least_latency"
[[models.deployments]]
provider = "anthropic"
model = "claude-haiku-5-5"
weight = 3
tags = ["eu", "gpu"]
[[models.deployments]]
provider = "openai"
model = "gpt-5-mini"
priority = 1
[[models.rules]]
when = { organization = ["acme"], team = ["search"], key_id = ["search-prod.1"], header = { name = "x-narada-route-tier", values = ["gold", "platinum"] } }
require_tags = ["eu", "gpu"]
[[models.rules]]
when = { team = ["search"] }
require_tags = ["eu"]

[[pricing]]
provider = "openai"
model = "gpt-5-mini*"
effective_from = 2026-01-01T00:00:00Z
input_per_million = "0.25"
output_per_million = "2"

[[pricing]]
provider = "anthropic"
model = "claude-haiku-5-5"
effective_from = "2026-06-01T12:00:00.5-02:00"
input_per_million = "1"
output_per_million = "5.000000"
cache_read_per_million = "0.1"
cache_write_per_million = "1.25"
"#;

fn full_json() -> serde_json::Value {
    json!({
        "organizations": [
            {
                "id": "acme",
                "routes": ["chat_completions", "messages"],
                "models": ["fast", "gpt-5*"],
                "limits": {
                    "requests_per_minute": 600,
                    "tokens_per_minute": 200000,
                    "max_concurrent_requests": 20,
                    "budget_usd": "500.25",
                    "budget_period": "daily",
                    "token_quota": 50000000,
                    "token_quota_period": "total",
                },
                "teams": [
                    {
                        "id": "search",
                        "models": ["*"],
                        "limits": {"budget_usd": "0.000001"},
                        "keys": [
                            {
                                "id": "search-prod.1",
                                "sha256": hash(1),
                                "expires_at": "2027-03-01T05:30:00+05:30",
                                "disabled": true,
                                "routes": ["messages"],
                                "models": ["claude-*"],
                                "limits": {"max_concurrent_requests": 4},
                            },
                            {"id": "search-prod.2", "sha256": hash(2)},
                        ],
                    },
                    {"id": "empty"},
                ],
            },
            {"id": "other"},
        ],
        "models": [
            {
                "name": "fast",
                "strategy": "least_latency",
                "deployments": [
                    {
                        "provider": "anthropic", "model": "claude-haiku-5-5", "weight": 3,
                        "tags": ["eu", "gpu"],
                    },
                    {"provider": "openai", "model": "gpt-5-mini", "priority": 1},
                ],
                "rules": [
                    {
                        "when": {
                            "organization": ["acme"],
                            "team": ["search"],
                            "key_id": ["search-prod.1"],
                            "header": {
                                "name": "x-narada-route-tier",
                                "values": ["gold", "platinum"],
                            },
                        },
                        "require_tags": ["eu", "gpu"],
                    },
                    {"when": {"team": ["search"]}, "require_tags": ["eu"]},
                ],
            },
        ],
        "pricing": [
            {
                "provider": "openai",
                "model": "gpt-5-mini*",
                "effective_from": "2026-01-01T00:00:00Z",
                "input_per_million": "0.25",
                "output_per_million": "2",
            },
            {
                "provider": "anthropic",
                "model": "claude-haiku-5-5",
                "effective_from": "2026-06-01T12:00:00.5-02:00",
                "input_per_million": "1",
                "output_per_million": "5.000000",
                "cache_read_per_million": "0.1",
                "cache_write_per_million": "1.25",
            },
        ],
    })
}

fn full_catalog() -> Catalog {
    Catalog::from_spec(toml::from_str(FULL_TOML).unwrap(), "").unwrap()
}

fn unix(seconds: u64, nanoseconds: u32) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::new(seconds, nanoseconds)
}

#[test]
fn every_spec_type_parses_alike_from_toml_and_json() {
    let from_toml: CatalogSpec = toml::from_str(FULL_TOML).unwrap();
    let from_json: CatalogSpec = serde_json::from_value(full_json()).unwrap();
    assert_eq!(from_toml.organizations.len(), 2);
    assert_eq!(from_toml.models.len(), 1);
    assert_eq!(from_toml.pricing.len(), 2);
    // TOML date-times keep their written form until validation.
    let key = &from_toml.organizations[0].teams[0].keys[0];
    assert_eq!(
        key.expires_at.as_ref().and_then(Timestamp::to_system_time),
        Some(unix(1_803_859_200, 0))
    );
    assert_eq!(
        Catalog::from_spec(from_toml, "").unwrap(),
        Catalog::from_spec(from_json, "").unwrap()
    );

    // Each entity type also parses on its own.
    let organization = &full_json()["organizations"][0];
    let team = &organization["teams"][0];
    let key = &team["keys"][0];
    serde_json::from_value::<OrganizationSpec>(organization.clone()).unwrap();
    serde_json::from_value::<TeamSpec>(team.clone()).unwrap();
    serde_json::from_value::<KeySpec>(key.clone()).unwrap();
    serde_json::from_value::<LimitsSpec>(organization["limits"].clone()).unwrap();
    serde_json::from_value::<ModelSpec>(full_json()["models"][0].clone()).unwrap();
    serde_json::from_value::<DeploymentSpec>(full_json()["models"][0]["deployments"][0].clone())
        .unwrap();
    serde_json::from_value::<PricingSpec>(full_json()["pricing"][1].clone()).unwrap();
    let deployment: DeploymentSpec = toml::from_str("provider = 'openai'\nmodel = 'm'").unwrap();
    assert_eq!((deployment.priority, deployment.weight), (0, 1));
    let limits: LimitsSpec = toml::from_str("token_quota = 5").unwrap();
    assert_eq!(limits.token_quota, Some(5));
    let pricing: PricingSpec = toml::from_str(
        "provider = 'openai'\nmodel = 'm'\neffective_from = 2026-01-01T00:00:00Z\n\
         input_per_million = '1'\noutput_per_million = '2'",
    )
    .unwrap();
    assert_eq!(pricing.cache_read_per_million, None);
}

#[test]
fn json_spec_types_reject_unknown_and_mistyped_fields() {
    for body in [
        json!({"organizations": [], "extra": 1}),
        json!({"organizations": [{"id": "o", "extra": 1}]}),
        json!({"organizations": [{"id": "o", "teams": [{"id": "t", "extra": 1}]}]}),
        json!({"organizations": [{"id": "o", "teams": [{"id": "t", "keys": [{"id": "k"}]}]}]}),
        json!({"organizations": [{"id": "o", "limits": {"requests_per_hour": 1}}]}),
        json!({"organizations": [{"id": "o", "limits": {"budget_usd": 1}}]}),
        json!({"models": [{"name": "m", "deployments": [{"provider": "openai"}]}]}),
        json!({"pricing": [{"provider": "openai"}]}),
        json!({"organizations": [{"id": 1}]}),
    ] {
        assert!(
            serde_json::from_value::<CatalogSpec>(body.clone()).is_err(),
            "{body}"
        );
    }
}

#[test]
fn validated_catalogs_round_trip_through_json() {
    let catalog = full_catalog();
    let spec = catalog.to_spec();
    let json = serde_json::to_value(&spec).unwrap();
    let parsed: CatalogSpec = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(parsed, spec);
    assert_eq!(Catalog::from_spec(parsed, "stored ").unwrap(), catalog);

    // Instants are written in UTC with `Z`, decimals in their shortest form,
    // and defaults explicitly.
    let key = &json["organizations"][0]["teams"][0]["keys"][0];
    assert_eq!(key["expires_at"], "2027-03-01T00:00:00Z");
    assert_eq!(key["sha256"], hash(1));
    let limits = &json["organizations"][0]["limits"];
    assert_eq!(limits["budget_usd"], "500.25");
    assert_eq!(limits["budget_period"], "daily");
    let team_limits = &json["organizations"][0]["teams"][0]["limits"];
    assert_eq!(team_limits["budget_usd"], "0.000001");
    assert_eq!(team_limits["budget_period"], "monthly");
    assert!(json["organizations"][1].get("limits").is_none());
    assert!(json["organizations"][1].get("routes").is_none());
    assert_eq!(json["pricing"][0]["cache_read_per_million"], "0.25");
    assert_eq!(
        json["pricing"][1]["effective_from"],
        "2026-06-01T14:00:00.5Z"
    );
    assert_eq!(json["pricing"][1]["output_per_million"], "5");
    assert_eq!(json["models"][0]["deployments"][0]["priority"], 0);
    assert_eq!(json["models"][0]["deployments"][1]["weight"], 1);
    assert_eq!(json["models"][0]["strategy"], "least_latency");
    assert_eq!(
        json["models"][0]["deployments"][0]["tags"],
        json!(["eu", "gpu"])
    );
    assert!(json["models"][0]["deployments"][1].get("tags").is_none());
    assert_eq!(
        json["models"][0]["rules"],
        full_json()["models"][0]["rules"]
    );
    // The default strategy and empty lists are omitted from stored specs.
    let plain = entity::model(
        serde_json::from_value(json!({
            "name": "plain", "deployments": [{"provider": "openai", "model": "m"}],
        }))
        .unwrap(),
        &Registry::default(),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(plain.to_spec()).unwrap(),
        json!({
            "name": "plain",
            "deployments": [{"provider": "openai", "model": "m", "priority": 0, "weight": 1}],
        })
    );

    // Inclusive bounds survive the round trip too.
    let input = r#"
        [[organizations]]
        id = "o"
        [organizations.limits]
        requests_per_minute = 1000000
        tokens_per_minute = 1000000000
        max_concurrent_requests = 100000
        budget_usd = "1000000000"
        budget_period = "total"
        token_quota = 1000000000000
        [[pricing]]
        provider = "openai"
        model = "*"
        effective_from = 9999-12-31T23:59:59.999999999-01:00
        input_per_million = "1000000"
        output_per_million = "0"
        [[pricing]]
        provider = "openai"
        model = "*"
        effective_from = 1970-01-01T00:00:00Z
        input_per_million = "0.000001"
        output_per_million = "999999.999999"
    "#;
    let catalog = Catalog::from_spec(toml::from_str(input).unwrap(), "").unwrap();
    let json = serde_json::to_string(&catalog.to_spec()).unwrap();
    let parsed: CatalogSpec = serde_json::from_str(&json).unwrap();
    assert_eq!(Catalog::from_spec(parsed, "").unwrap(), catalog);
}

#[test]
fn stored_documents_report_prefixed_paths() {
    let mut spec = full_catalog().to_spec();
    spec.organizations.push(OrganizationSpec {
        id: "third".to_owned(),
        routes: None,
        models: None,
        limits: Some(LimitsSpec {
            budget_usd: Some("7777.1234567".to_owned()),
            ..LimitsSpec::default()
        }),
        teams: Vec::new(),
    });
    let error = Catalog::from_spec(spec.clone(), "stored ").unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("invalid stored organizations[2].limits.budget_usd; expected {BUDGET_EXPECTED}")
    );
    assert!(!error.to_string().contains("7777"));
    let error = Catalog::from_spec(spec, "").unwrap_err();
    assert!(matches!(
        &error,
        ConfigError::InvalidEntry { path, .. } if path == "organizations[2].limits.budget_usd"
    ));

    let mut spec = full_catalog().to_spec();
    spec.models[0].deployments[1].weight = 0;
    let error = Catalog::from_spec(spec, "stored ").unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid stored models[0].deployments[1].weight; expected an integer from 1 to 1000"
    );

    let mut spec = full_catalog().to_spec();
    spec.pricing.push(spec.pricing[0].clone());
    let error = Catalog::from_spec(spec, "stored ").unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid stored pricing[2]; expected a unique provider, model, and effective_from"
    );

    let mut spec = full_catalog().to_spec();
    spec.organizations = (0..1001)
        .map(|index| OrganizationSpec {
            id: format!("o{index}"),
            routes: None,
            models: None,
            limits: None,
            teams: Vec::new(),
        })
        .collect();
    let error = Catalog::from_spec(spec, "stored ").unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid stored organizations; expected at most 1000 organizations"
    );
}

#[test]
fn catalog_accessors_find_entities() {
    let catalog = full_catalog();
    assert!(!catalog.is_empty());
    assert!(Catalog::default().is_empty());
    assert!(catalog.has_virtual_keys());
    assert_eq!(catalog.team_count(), 2);
    assert_eq!(catalog.organization("other").unwrap().id(), "other");
    assert!(catalog.organization("missing").is_none());
    assert_eq!(catalog.team("acme", "empty").unwrap().id(), "empty");
    assert!(catalog.team("other", "empty").is_none());
    let (organization, team, key) = catalog.key("search-prod.2").unwrap();
    assert_eq!((organization.id(), team.id()), ("acme", "search"));
    assert_eq!(key.sha256(), hash(2));
    assert_eq!(
        key.digest(),
        &crate::access::keys::parse_hex(&hash(2)).unwrap()
    );
    assert!(catalog.key("missing").is_none());
    assert_eq!(catalog.model("fast").unwrap().deployments().len(), 2);
    assert!(catalog.model("slow").is_none());
    assert_eq!(catalog.keys().count(), 2);
}

#[test]
fn key_debug_output_omits_hashes() {
    let catalog = full_catalog();
    let (_, _, key) = catalog.key("search-prod.1").unwrap();
    let spec = key.to_spec();
    for debug in [
        format!("{key:?}"),
        format!("{spec:?}"),
        format!("{catalog:?}"),
        format!("{:?}", catalog.to_spec()),
    ] {
        assert!(debug.contains("search-prod.1"));
        assert!(!debug.contains(&hash(1)));
    }
}

fn assert_invalid(error: &EntityError, path: &str, expected: &str, sentinel: &str) {
    assert!(
        matches!(error, EntityError::Invalid { path: reported, .. } if reported == path),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        format!("invalid {path}; expected {expected}")
    );
    assert_no_value(error, sentinel);
}

fn assert_conflict(error: &EntityError, message: &str, sentinel: &str) {
    assert!(
        matches!(error, EntityError::Conflict(reported) if *reported == message),
        "{error:?}"
    );
    assert_eq!(error.to_string(), message);
    assert_no_value(error, sentinel);
}

fn assert_no_value(error: &EntityError, sentinel: &str) {
    assert!(!error.to_string().contains(sentinel), "{error}");
    assert!(!format!("{error:?}").contains(sentinel), "{error:?}");
}

fn organization_body(value: serde_json::Value) -> OrganizationSpec {
    serde_json::from_value(value).unwrap()
}

#[test]
fn new_organizations_are_validated_relative_to_the_body() {
    let catalog = full_catalog();
    let organization = entity::organization(
        &catalog,
        organization_body(json!({
            "id": "new",
            "routes": ["messages"],
            "limits": {"token_quota": 5, "token_quota_period": "daily"},
        })),
    )
    .unwrap();
    assert_eq!(organization.id(), "new");
    assert_eq!(
        organization.routes(),
        Some([RouteName::Messages].as_slice())
    );
    assert_eq!(organization.limits().token_quota, Some((5, Period::Daily)));
    assert!(organization.teams().is_empty());

    for (body, path, expected) in [
        (json!({"id": "Value-Sentinel"}), "id", TENANT_ID_EXPECTED),
        (
            json!({"id": "o", "routes": ["messages", "value-sentinel"]}),
            "routes[1]",
            "chat_completions, messages, embeddings, or responses",
        ),
        (
            json!({"id": "o", "models": []}),
            "models",
            "1 to 64 model patterns",
        ),
        (
            json!({"id": "o", "limits": {"budget_usd": "value-sentinel"}}),
            "limits.budget_usd",
            BUDGET_EXPECTED,
        ),
        (
            json!({"id": "o", "limits": {"budget_period": "value-sentinel"}}),
            "limits.budget_period",
            "budget_period only alongside budget_usd",
        ),
        (
            json!({"id": "o", "teams": [{"id": "value-sentinel"}]}),
            "teams",
            "no teams; create teams separately",
        ),
    ] {
        let error = entity::organization(&catalog, organization_body(body)).unwrap_err();
        assert_invalid(&error, path, expected, "value-sentinel");
    }

    let error =
        entity::organization(&catalog, organization_body(json!({"id": "acme"}))).unwrap_err();
    assert_conflict(
        &error,
        "an organization with this id already exists",
        "acme",
    );
    // Field errors take precedence over conflicts.
    let error = entity::organization(
        &catalog,
        organization_body(json!({"id": "acme", "routes": []})),
    )
    .unwrap_err();
    assert_invalid(&error, "routes", "1 to 4 routes", "acme");

    let full = Catalog::from_spec(
        CatalogSpec {
            organizations: (0..1000)
                .map(|index| organization_body(json!({"id": format!("o{index}")})))
                .collect(),
            ..CatalogSpec::default()
        },
        "",
    )
    .unwrap();
    let error = entity::organization(&full, organization_body(json!({"id": "new"}))).unwrap_err();
    assert_conflict(
        &error,
        "the catalog already holds 1000 organizations",
        "new",
    );
}

#[test]
fn new_teams_are_unique_within_their_organization() {
    let catalog = full_catalog();
    let acme = catalog.organization("acme").unwrap();
    let other = catalog.organization("other").unwrap();
    let body = |value| serde_json::from_value::<TeamSpec>(value).unwrap();

    let team = entity::team(acme, body(json!({"id": "new", "models": ["m*"]}))).unwrap();
    assert_eq!(team.models(), Some(["m*".to_owned()].as_slice()));
    // The same id may recur in another organization.
    entity::team(other, body(json!({"id": "search"}))).unwrap();

    let error = entity::team(acme, body(json!({"id": "search"}))).unwrap_err();
    assert_conflict(
        &error,
        "a team with this id already exists in the organization",
        "search",
    );
    let error = entity::team(
        acme,
        body(json!({"id": "t", "limits": {"tokens_per_minute": 1000000001}})),
    )
    .unwrap_err();
    assert_invalid(
        &error,
        "limits.tokens_per_minute",
        "an integer from 1 to 1000000000",
        "1000000001",
    );
    let error = entity::team(
        acme,
        body(json!({"id": "t", "keys": [{"id": "value-sentinel", "sha256": hash(9)}]})),
    )
    .unwrap_err();
    assert_invalid(
        &error,
        "keys",
        "no keys; create keys separately",
        "value-sentinel",
    );
    let error = entity::team(acme, body(json!({"id": ""}))).unwrap_err();
    assert_invalid(&error, "id", TENANT_ID_EXPECTED, "value-sentinel");
}

fn key_body(value: serde_json::Value) -> KeySpec {
    serde_json::from_value(value).unwrap()
}

#[test]
fn new_keys_are_unique_across_the_catalog() {
    let catalog = full_catalog();
    let empty = catalog.team("acme", "empty").unwrap();
    let key = entity::key(
        &catalog,
        empty,
        key_body(json!({
            "id": "new.key",
            "sha256": hash(3),
            "expires_at": "2030-01-01T00:00:00+01:00",
        })),
    )
    .unwrap();
    assert_eq!(key.expires_at(), Some(unix(1_893_452_400, 0)));
    assert!(!key.disabled());

    for (body, path, expected, sentinel) in [
        (
            json!({"id": "Value-Sentinel", "sha256": hash(3)}),
            "id",
            KEY_ID_EXPECTED,
            "Value-Sentinel",
        ),
        (
            json!({"id": "k", "sha256": "FEEDFACE"}),
            "sha256",
            SHA256_EXPECTED,
            "FEEDFACE",
        ),
        (
            json!({"id": "k", "sha256": hash(3), "expires_at": "2030-01-01T00:00:00"}),
            "expires_at",
            OFFSET_DATE_TIME_EXPECTED,
            "2030",
        ),
        (
            json!({"id": "k", "sha256": hash(3), "expires_at": "value-sentinel"}),
            "expires_at",
            OFFSET_DATE_TIME_EXPECTED,
            "value-sentinel",
        ),
        (
            json!({"id": "k", "sha256": hash(3), "models": ["ok", "*value-sentinel"]}),
            "models[1]",
            "1 to 256 visible ASCII characters with '*' only as the last character",
            "value-sentinel",
        ),
        (
            json!({"id": "k", "sha256": hash(3), "limits": {"max_concurrent_requests": 0}}),
            "limits.max_concurrent_requests",
            "an integer from 1 to 100000",
            "value-sentinel",
        ),
    ] {
        let error = entity::key(&catalog, empty, key_body(body)).unwrap_err();
        assert_invalid(&error, path, expected, sentinel);
    }

    let error = entity::key(
        &catalog,
        empty,
        key_body(json!({"id": "search-prod.2", "sha256": hash(3)})),
    )
    .unwrap_err();
    assert_conflict(&error, "a key with this id already exists", "search-prod");
    let error = entity::key(
        &catalog,
        empty,
        key_body(json!({"id": "k", "sha256": hash(1)})),
    )
    .unwrap_err();
    assert_conflict(&error, "a key with this sha256 already exists", &hash(1));

    let full_team = Catalog::from_spec(
        CatalogSpec {
            organizations: vec![organization_body(json!({
                "id": "o",
                "teams": [{
                    "id": "t",
                    "keys": (0..1000)
                        .map(|index| json!({"id": format!("k{index}"), "sha256": hash(index)}))
                        .collect::<Vec<_>>(),
                }],
            }))],
            ..CatalogSpec::default()
        },
        "",
    )
    .unwrap();
    let team = full_team.team("o", "t").unwrap();
    let error = entity::key(
        &full_team,
        team,
        key_body(json!({"id": "new", "sha256": hash(5000)})),
    )
    .unwrap_err();
    assert_conflict(&error, "the team already holds 1000 keys", "new");
}

#[test]
fn generated_keys_validate_like_given_hashes() {
    let catalog = full_catalog();
    let team = catalog.team("acme", "empty").unwrap();
    let body: spec::NewKeySpec = serde_json::from_value(json!({"id": "generated"})).unwrap();
    let (spec, key) = body.into_key_spec(&[7; 32]);
    let validated = entity::key(&catalog, team, spec).unwrap();
    let key = key.unwrap();
    assert_eq!(
        validated.digest(),
        &crate::access::keys::digest(key.expose().as_bytes())
    );
}

#[test]
fn model_aliases_are_validated_relative_to_the_body() {
    let catalog = full_catalog();
    let body = |value| serde_json::from_value::<ModelSpec>(value).unwrap();
    let deployment = json!({"provider": "openai", "model": "m"});

    let model = entity::new_model(
        &catalog,
        body(json!({"name": "slow", "deployments": [deployment]})),
    )
    .unwrap();
    assert_eq!(model.deployments()[0].weight(), 1);
    // Replacing an alias of the same name is not a conflict.
    entity::model(
        body(json!({"name": "fast", "deployments": [deployment]})),
        &Registry::default(),
    )
    .unwrap();
    let error = entity::new_model(
        &catalog,
        body(json!({"name": "fast", "deployments": [deployment]})),
    )
    .unwrap_err();
    assert_conflict(
        &error,
        "a model alias with this name already exists",
        "fast",
    );

    for (value, path, expected, sentinel) in [
        (
            json!({"name": "value sentinel", "deployments": [deployment]}),
            "name",
            "1 to 128 characters from A-Z, a-z, 0-9, '.', '_', ':', or '-'",
            "value sentinel",
        ),
        (
            json!({"name": "a"}),
            "deployments",
            "1 to 16 deployments",
            "value-sentinel",
        ),
        (
            json!({"name": "a", "deployments": [deployment, {
                "provider": "openai", "model": "m", "weight": 7777,
            }]}),
            "deployments[1].weight",
            "an integer from 1 to 1000",
            "7777",
        ),
        (
            json!({"name": "a", "deployments": [{"provider": "value-sentinel", "model": "m"}]}),
            "deployments[0].provider",
            "openai or anthropic",
            "value-sentinel",
        ),
        (
            json!({"name": "a", "deployments": [{
                "provider": "openai", "model": "m", "priority": 7777,
            }]}),
            "deployments[0].priority",
            "an integer from 0 to 100",
            "7777",
        ),
    ] {
        let error = entity::new_model(&catalog, body(value)).unwrap_err();
        assert_invalid(&error, path, expected, sentinel);
    }
}

#[test]
fn strategies_tags_and_rules_are_validated_with_paths() {
    let body = |value| serde_json::from_value::<ModelSpec>(value).unwrap();
    let deployment = json!({"provider": "openai", "model": "m"});
    let rule = |when: serde_json::Value| json!({"when": when, "require_tags": ["eu"]});
    let model = |extra: serde_json::Value| {
        let mut value = json!({"name": "a", "deployments": [deployment]});
        value
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        value
    };

    for strategy in ["priority", "least_latency", "least_in_flight", "cost"] {
        let parsed = entity::model(
            body(model(json!({"strategy": strategy}))),
            &Registry::default(),
        )
        .unwrap();
        assert_eq!(parsed.strategy().as_str(), strategy);
    }
    let thirty_two: Vec<_> = (0..32)
        .map(|i| rule(json!({"team": [format!("t{i}")]})))
        .collect();
    let sixteen: Vec<_> = (0..16).map(|i| format!("tag-{i}")).collect();
    let parsed = entity::model(
        body(json!({
            "name": "a",
            "deployments": [{"provider": "openai", "model": "m", "tags": sixteen}],
            "rules": thirty_two,
        })),
        &Registry::default(),
    )
    .unwrap();
    assert_eq!(parsed.rules().len(), 32);
    assert_eq!(parsed.deployments()[0].tags().len(), 16);

    let tag_expected = "1 to 32 characters from a-z, 0-9, '-', or '_'";
    let header_expected = "x-narada-route- followed by 1 to 48 characters from a-z, 0-9, or '-'";
    let seventeen: Vec<_> = (0..17).map(|i| format!("tag-{i}")).collect();
    let thirty_three: Vec<_> = (0..33)
        .map(|i| rule(json!({"team": [format!("t{i}")]})))
        .collect();
    for (value, path, expected, sentinel) in [
        (
            model(json!({"strategy": "value-sentinel"})),
            "strategy",
            "priority, least_latency, least_in_flight, or cost",
            "value-sentinel",
        ),
        (
            json!({"name": "a", "deployments": [
                deployment, {"provider": "openai", "model": "m", "tags": ["Value-Sentinel"]},
            ]}),
            "deployments[1].tags[0]",
            tag_expected,
            "Value-Sentinel",
        ),
        (
            json!({"name": "a", "deployments": [{"provider": "openai", "model": "m",
                "tags": ["value-sentinel", "value-sentinel"]}]}),
            "deployments[0].tags[1]",
            "a unique tag",
            "value-sentinel",
        ),
        (
            json!({"name": "a", "deployments": [{"provider": "openai", "model": "m",
                "tags": seventeen}]}),
            "deployments[0].tags",
            "at most 16 tags",
            "tag-16",
        ),
        (
            model(json!({"rules": thirty_three})),
            "rules",
            "at most 32 rules",
            "t32",
        ),
        (
            model(json!({"rules": [rule(json!({"team": ["t"]})), {"require_tags": ["eu"]}]})),
            "rules[1].when",
            "at least one of organization, team, key_id, or header",
            "value-sentinel",
        ),
        (
            model(json!({"rules": [{"when": {"team": ["t"]}}]})),
            "rules[0].require_tags",
            "1 to 16 tags",
            "value-sentinel",
        ),
        (
            model(
                json!({"rules": [{"when": {"team": ["t"]}, "require_tags": ["value sentinel"]}]}),
            ),
            "rules[0].require_tags[0]",
            tag_expected,
            "value sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"organization": ["Value-Sentinel"]}))]})),
            "rules[0].when.organization[0]",
            TENANT_ID_EXPECTED,
            "Value-Sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"team": []}))]})),
            "rules[0].when.team",
            "1 to 1000 ids",
            "value-sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"key_id": ["value sentinel"]}))]})),
            "rules[0].when.key_id[0]",
            KEY_ID_EXPECTED,
            "value sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"header": {
                "name": "x-value-sentinel", "values": ["v"]}}))]})),
            "rules[0].when.header.name",
            header_expected,
            "value-sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"header": {
                "name": "x-narada-route-", "values": ["v"]}}))]})),
            "rules[0].when.header.name",
            header_expected,
            "value-sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"header": {
                "name": "x-narada-route-Value-Sentinel", "values": ["v"]}}))]})),
            "rules[0].when.header.name",
            header_expected,
            "Value-Sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"header": {
                "name": "x-narada-route-tier", "values": []}}))]})),
            "rules[0].when.header.values",
            "1 to 32 values",
            "value-sentinel",
        ),
        (
            model(json!({"rules": [rule(json!({"header": {
                "name": "x-narada-route-tier", "values": ["ok", "value sentinel"]}}))]})),
            "rules[0].when.header.values[1]",
            "1 to 256 visible ASCII characters",
            "value sentinel",
        ),
    ] {
        let error = entity::model(body(value), &Registry::default()).unwrap_err();
        assert_invalid(&error, path, expected, sentinel);
    }

    // Unknown fields are refused in every new table.
    for value in [
        model(json!({"rules": [{"when": {"team": ["t"], "extra": 1}, "require_tags": ["eu"]}]})),
        model(json!({"rules": [{"when": {"team": ["t"]}, "require_tags": ["eu"], "extra": 1}]})),
        model(
            json!({"rules": [rule(json!({"header": {"name": "x-narada-route-a",
            "values": ["v"], "extra": 1}}))]}),
        ),
    ] {
        assert!(serde_json::from_value::<ModelSpec>(value).is_err());
    }

    // Documents name the alias by index.
    let error = Catalog::from_spec(
        toml::from_str(
            "[[models]]\nname = 'a'\nstrategy = 'fastest'\n\
             [[models.deployments]]\nprovider = 'openai'\nmodel = 'm'",
        )
        .unwrap(),
        "stored ",
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("stored models[0].strategy"),
        "{error}"
    );
}

#[test]
fn price_entries_are_unique_by_provider_model_and_instant() {
    let catalog = full_catalog();
    let body = |value| serde_json::from_value::<PricingSpec>(value).unwrap();
    let entry = json!({
        "provider": "openai",
        "model": "gpt-5-mini*",
        "effective_from": "2026-02-01T00:00:00Z",
        "input_per_million": "0.5",
        "output_per_million": "4",
    });
    let created = entity::pricing(&catalog, body(entry.clone()), &Registry::default()).unwrap();
    assert_eq!(created.cache_write(), 500_000);

    // The same instant written with another offset is a duplicate.
    let mut duplicate = entry.clone();
    duplicate["effective_from"] = json!("2026-01-01T01:00:00+01:00");
    let error = entity::pricing(&catalog, body(duplicate), &Registry::default()).unwrap_err();
    assert_conflict(
        &error,
        "a pricing entry with this provider, model, and effective_from already exists",
        "gpt-5",
    );

    for (field, value, path, expected) in [
        (
            "effective_from",
            json!("1969-12-31T23:59:59Z"),
            "effective_from",
            OFFSET_DATE_TIME_EXPECTED,
        ),
        (
            "input_per_million",
            json!("7777777"),
            "input_per_million",
            PRICE_EXPECTED,
        ),
        (
            "cache_read_per_million",
            json!("-7777"),
            "cache_read_per_million",
            PRICE_EXPECTED,
        ),
        (
            "model",
            json!("*7777"),
            "model",
            "1 to 256 visible ASCII characters with '*' only as the last character",
        ),
    ] {
        let mut invalid = entry.clone();
        invalid[field] = value;
        let error = entity::pricing(&catalog, body(invalid), &Registry::default()).unwrap_err();
        assert_invalid(&error, path, expected, "7777");
    }

    let full = Catalog::from_spec(
        CatalogSpec {
            pricing: (0..10_000)
                .map(|index| {
                    let mut entry = entry.clone();
                    entry["model"] = json!(format!("m{index}"));
                    body(entry)
                })
                .collect(),
            ..CatalogSpec::default()
        },
        "",
    )
    .unwrap();
    let error = entity::pricing(&full, body(entry), &Registry::default()).unwrap_err();
    assert_conflict(
        &error,
        "the catalog already holds 10000 pricing entries",
        "m1",
    );
}

#[test]
fn patches_replace_present_fields_clear_nulls_and_keep_the_rest() {
    let catalog = full_catalog();
    let acme = catalog.organization("acme").unwrap();
    let level_patch = |value| serde_json::from_value::<LevelPatch>(value).unwrap();

    assert_eq!(&acme.patched(level_patch(json!({}))).unwrap(), acme);
    let patched = acme
        .patched(level_patch(
            json!({"id": "acme", "routes": null, "models": ["x"]}),
        ))
        .unwrap();
    assert_eq!(patched.routes(), None);
    assert_eq!(patched.models(), Some(["x".to_owned()].as_slice()));
    assert_eq!(patched.limits(), acme.limits());
    assert_eq!(patched.teams(), acme.teams());
    let patched = acme.patched(level_patch(json!({"limits": null}))).unwrap();
    assert!(patched.limits().is_empty());
    let patched = acme
        .patched(level_patch(json!({"limits": {"requests_per_minute": 1}})))
        .unwrap();
    assert_eq!(
        patched.limits(),
        Limits {
            requests_per_minute: Some(1),
            ..Limits::default()
        }
    );

    let error = acme
        .patched(level_patch(json!({"id": "value-sentinel"})))
        .unwrap_err();
    assert_invalid(
        &error,
        "id",
        "the current id; ids are immutable",
        "value-sentinel",
    );
    let error = acme
        .patched(level_patch(json!({"limits": {"budget_usd": "0"}})))
        .unwrap_err();
    assert_invalid(
        &error,
        "limits.budget_usd",
        BUDGET_EXPECTED,
        "value-sentinel",
    );

    let team = catalog.team("acme", "search").unwrap();
    let patched = team
        .patched(level_patch(json!({"models": null, "routes": ["messages"]})))
        .unwrap();
    assert_eq!(patched.models(), None);
    assert_eq!(patched.routes(), Some([RouteName::Messages].as_slice()));
    assert_eq!(patched.keys(), team.keys());
    let error = team
        .patched(level_patch(json!({"routes": ["value-sentinel"]})))
        .unwrap_err();
    assert_invalid(
        &error,
        "routes[0]",
        "chat_completions, messages, embeddings, or responses",
        "value-sentinel",
    );

    let (_, _, key) = catalog.key("search-prod.1").unwrap();
    let key_patch = |value| serde_json::from_value::<KeyPatch>(value).unwrap();
    assert_eq!(&key.patched(key_patch(json!({}))).unwrap(), key);
    let patched = key
        .patched(key_patch(json!({
            "expires_at": null,
            "disabled": false,
            "limits": null,
        })))
        .unwrap();
    assert_eq!(patched.expires_at(), None);
    assert!(!patched.disabled());
    assert!(patched.limits().is_empty());
    assert_eq!(patched.routes(), key.routes());
    assert_eq!(patched.digest(), key.digest());
    let patched = key
        .patched(key_patch(json!({"expires_at": "2040-01-01T00:00:00Z"})))
        .unwrap();
    assert_eq!(patched.expires_at(), Some(unix(2_208_988_800, 0)));
    let error = key
        .patched(key_patch(json!({"expires_at": "2040-01-01"})))
        .unwrap_err();
    assert_invalid(&error, "expires_at", OFFSET_DATE_TIME_EXPECTED, "2040");
    let error = key
        .patched(key_patch(json!({"id": "search-prod.2"})))
        .unwrap_err();
    assert_invalid(
        &error,
        "id",
        "the current id; ids are immutable",
        "search-prod",
    );
}

#[test]
fn snapshot_builders_cover_every_entity() {
    let catalog = full_catalog();

    let store = build::key_store(&catalog).unwrap();
    assert_eq!(store.len(), 2);
    assert_eq!(store.inactive_at(SystemTime::UNIX_EPOCH), 1);
    assert!(store.restricts_models());
    // Keys authenticate by the digest of the presented token, which the
    // fixture hashes do not have; an unknown token never does.
    assert!(
        store
            .authenticate(b"unknown", SystemTime::UNIX_EPOCH)
            .is_none()
    );
    assert!(build::key_store(&Catalog::default()).unwrap().is_empty());

    let aliases = build::alias_specs(&catalog);
    let [(name, alias)] = aliases.as_slice() else {
        panic!("expected one alias");
    };
    assert_eq!(name, "fast");
    let deployments = &alias.deployments;
    assert_eq!(deployments[0].provider, Provider::Anthropic);
    assert_eq!(deployments[0].model, "claude-haiku-5-5");
    assert_eq!((deployments[0].priority, deployments[0].weight), (0, 3));
    assert_eq!(deployments[1].provider, Provider::OpenAi);
    assert_eq!((deployments[1].priority, deployments[1].weight), (1, 1));

    let enabled = |_| ProviderEnablement::Enabled;
    build::check_alias_providers(&catalog, enabled).unwrap();
    let error = build::check_alias_providers(&catalog, |provider| match provider {
        Provider::OpenAi => ProviderEnablement::Disabled {
            missing_settings: "NARADA_OPENAI_API_KEY",
        },
        _ => ProviderEnablement::Enabled,
    })
    .unwrap_err();
    assert_eq!(error.provider, Provider::OpenAi);
    assert_eq!(
        error.to_string(),
        "model alias \"fast\" requires NARADA_OPENAI_API_KEY"
    );
    build::check_model_providers(catalog.model("fast").unwrap(), enabled).unwrap();

    let scopes = build::limit_scopes(&catalog);
    let names: Vec<_> = scopes
        .iter()
        .map(|(scope, limits)| (scope.clone(), !limits.is_empty()))
        .collect();
    assert_eq!(
        names,
        [
            (Scope::Organization("acme".into()), true),
            (
                Scope::Team {
                    organization: "acme".into(),
                    team: "search".into()
                },
                true
            ),
            (Scope::Key("search-prod.1".into()), true),
            (Scope::Key("search-prod.2".into()), false),
            (
                Scope::Team {
                    organization: "acme".into(),
                    team: "empty".into()
                },
                false
            ),
            (Scope::Organization("other".into()), false),
        ]
    );
    assert_eq!(
        scopes[0].1.budget,
        Some((500_250_000_000_000, Period::Daily))
    );

    let prices = build::price_entries(&catalog);
    assert_eq!(prices.len(), 2);
    assert_eq!(prices[0].provider, Provider::OpenAi);
    assert_eq!(prices[0].pattern, "gpt-5-mini*");
    assert_eq!(prices[0].effective_from, unix(1_767_225_600, 0));
    assert_eq!(prices[0].price.input, 250_000);
    assert_eq!(prices[0].price.cache_read, 250_000);
    assert_eq!(prices[1].effective_from, unix(1_780_322_400, 500_000_000));
    assert_eq!(prices[1].price.output, 5_000_000);
    assert_eq!(prices[1].price.cache_read, 100_000);
    assert_eq!(prices[1].price.cache_write, 1_250_000);
}
