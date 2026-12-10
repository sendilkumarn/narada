//! Management API handlers. Lists are ordered by id (aliases by name) and
//! bounded by the catalog bounds.

use std::{sync::Arc, time::SystemTime};

use axum::{
    Extension, Json,
    extract::{RawQuery, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Map, Value, json};

use super::{Actor, AdminError, AdminPath, JsonBody, json as shape, query};
use crate::{
    catalog::{
        Key, Model, Organization, Team,
        spec::{
            KeyPatch, LevelPatch, ModelSpec, NewKeySpec, OrganizationSpec, PricingSpec, TeamSpec,
        },
    },
    control::{Committed, Control, View},
};

type AdminState = State<Arc<Control>>;
type Reply = Result<Response, AdminError>;

fn ok(value: Value) -> Reply {
    Ok(Json(value).into_response())
}

fn created(value: Value) -> Reply {
    Ok((StatusCode::CREATED, Json(value)).into_response())
}

fn no_content() -> Reply {
    Ok(StatusCode::NO_CONTENT.into_response())
}

fn sorted_by<T>(items: &[T], key: impl Fn(&T) -> &str) -> Vec<&T> {
    let mut items: Vec<_> = items.iter().collect();
    items.sort_by(|a, b| key(a).cmp(key(b)));
    items
}

fn organization_of<'a>(view: &'a View, id: &str) -> Result<&'a Organization, AdminError> {
    view.catalog().organization(id).ok_or(AdminError::NotFound)
}

fn team_of<'a>(view: &'a View, organization: &str, team: &str) -> Result<&'a Team, AdminError> {
    view.catalog()
        .team(organization, team)
        .ok_or(AdminError::NotFound)
}

fn key_of(view: &View, id: &str) -> Result<Value, AdminError> {
    let (organization, team, key) = view.catalog().key(id).ok_or(AdminError::NotFound)?;
    Ok(shape::key(view, organization.id(), team.id(), key))
}

pub(super) async fn list_organizations(State(control): AdminState) -> Reply {
    let view = control.view();
    let organizations: Vec<_> = sorted_by(view.catalog().organizations(), Organization::id)
        .into_iter()
        .map(|organization| shape::organization(&view, organization))
        .collect();
    ok(json!({"organizations": organizations}))
}

pub(super) async fn create_organization(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    JsonBody(spec): JsonBody<OrganizationSpec>,
) -> Reply {
    let id = spec.id.clone();
    let Committed { view, .. } = control.create_organization(actor, spec).await?;
    created(shape::organization(&view, organization_of(&view, &id)?))
}

pub(super) async fn get_organization(
    State(control): AdminState,
    AdminPath(id): AdminPath<String>,
) -> Reply {
    let view = control.view();
    ok(shape::organization(&view, organization_of(&view, &id)?))
}

pub(super) async fn update_organization(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(id): AdminPath<String>,
    JsonBody(patch): JsonBody<LevelPatch>,
) -> Reply {
    let Committed { view, .. } = control
        .update_organization(actor, id.clone(), patch)
        .await?;
    ok(shape::organization(&view, organization_of(&view, &id)?))
}

pub(super) async fn delete_organization(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(id): AdminPath<String>,
) -> Reply {
    control.delete_organization(actor, id).await?;
    no_content()
}

pub(super) async fn list_teams(
    State(control): AdminState,
    AdminPath(organization): AdminPath<String>,
) -> Reply {
    let view = control.view();
    let teams: Vec<_> = sorted_by(organization_of(&view, &organization)?.teams(), Team::id)
        .into_iter()
        .map(|team| shape::team(&view, &organization, team))
        .collect();
    ok(json!({"teams": teams}))
}

pub(super) async fn create_team(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(organization): AdminPath<String>,
    JsonBody(spec): JsonBody<TeamSpec>,
) -> Reply {
    let id = spec.id.clone();
    let Committed { view, .. } = control
        .create_team(actor, organization.clone(), spec)
        .await?;
    created(shape::team(
        &view,
        &organization,
        team_of(&view, &organization, &id)?,
    ))
}

pub(super) async fn get_team(
    State(control): AdminState,
    AdminPath((organization, id)): AdminPath<(String, String)>,
) -> Reply {
    let view = control.view();
    ok(shape::team(
        &view,
        &organization,
        team_of(&view, &organization, &id)?,
    ))
}

pub(super) async fn update_team(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath((organization, id)): AdminPath<(String, String)>,
    JsonBody(patch): JsonBody<LevelPatch>,
) -> Reply {
    let Committed { view, .. } = control
        .update_team(actor, organization.clone(), id.clone(), patch)
        .await?;
    ok(shape::team(
        &view,
        &organization,
        team_of(&view, &organization, &id)?,
    ))
}

pub(super) async fn delete_team(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath((organization, id)): AdminPath<(String, String)>,
) -> Reply {
    control.delete_team(actor, organization, id).await?;
    no_content()
}

pub(super) async fn list_keys(
    State(control): AdminState,
    AdminPath((organization, team)): AdminPath<(String, String)>,
) -> Reply {
    let view = control.view();
    let keys: Vec<_> = sorted_by(team_of(&view, &organization, &team)?.keys(), Key::id)
        .into_iter()
        .map(|key| shape::key(&view, &organization, &team, key))
        .collect();
    ok(json!({"keys": keys}))
}

/// Creates a key. Without a `sha256` in the body, generates one and returns
/// it once as `key`. The response is never cached.
pub(super) async fn create_key(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath((organization, team)): AdminPath<(String, String)>,
    JsonBody(spec): JsonBody<NewKeySpec>,
) -> Reply {
    let mut random = [0; 32];
    if spec.sha256.is_none() && getrandom::fill(&mut random).is_err() {
        tracing::warn!("Admin request failed: the OS random source is unavailable");
        return Err(AdminError::Internal);
    }
    let (spec, generated) = spec.into_key_spec(&random);
    random.fill(0);
    let id = spec.id.clone();
    let Committed { view, .. } = control.create_key(actor, organization, team, spec).await?;
    let mut value = key_of(&view, &id)?;
    if let (Some(generated), Some(object)) = (generated, value.as_object_mut()) {
        object.insert(
            "key".to_owned(),
            Value::String(generated.expose().to_owned()),
        );
    }
    let mut response = (StatusCode::CREATED, Json(value)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

pub(super) async fn get_key(State(control): AdminState, AdminPath(id): AdminPath<String>) -> Reply {
    ok(key_of(&control.view(), &id)?)
}

pub(super) async fn update_key(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(id): AdminPath<String>,
    JsonBody(patch): JsonBody<KeyPatch>,
) -> Reply {
    let Committed { view, .. } = control.update_key(actor, id.clone(), patch).await?;
    ok(key_of(&view, &id)?)
}

pub(super) async fn delete_key(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(id): AdminPath<String>,
) -> Reply {
    control.delete_key(actor, id).await?;
    no_content()
}

pub(super) async fn list_models(State(control): AdminState) -> Reply {
    let view = control.view();
    let models: Vec<_> = sorted_by(view.catalog().models(), Model::name)
        .into_iter()
        .map(|model| shape::model(&view, model))
        .collect();
    ok(json!({"models": models}))
}

pub(super) async fn get_model(
    State(control): AdminState,
    AdminPath(name): AdminPath<String>,
) -> Reply {
    let view = control.view();
    let model = view.catalog().model(&name).ok_or(AdminError::NotFound)?;
    ok(shape::model(&view, model))
}

/// Creates (201) or replaces (200) the alias named in the path. The body's
/// `name` may be omitted; when given it must match the path.
pub(super) async fn put_model(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(name): AdminPath<String>,
    JsonBody(body): JsonBody<Map<String, Value>>,
) -> Reply {
    let mut body = body;
    match body.get("name") {
        None => {
            body.insert("name".to_owned(), Value::String(name.clone()));
        }
        Some(Value::String(given)) if *given == name => {}
        Some(_) => {
            return Err(AdminError::Unprocessable(
                "invalid name; expected the alias name of the path".to_owned(),
            ));
        }
    }
    let spec: ModelSpec = serde_json::from_value(Value::Object(body)).map_err(|_| {
        AdminError::BadRequest(
            "Invalid request body; expected a JSON object with the documented fields".to_owned(),
        )
    })?;
    let Committed { view, created, .. } = control.put_model(actor, spec).await?;
    let model = view.catalog().model(&name).ok_or(AdminError::NotFound)?;
    let value = shape::model(&view, model);
    if created {
        self::created(value)
    } else {
        ok(value)
    }
}

pub(super) async fn delete_model(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(name): AdminPath<String>,
) -> Reply {
    control.delete_model(actor, name).await?;
    no_content()
}

pub(super) async fn list_pricing(State(control): AdminState) -> Reply {
    let view = control.view();
    let mut entries: Vec<_> = view
        .catalog()
        .pricing()
        .iter()
        .zip(view.pricing())
        .collect();
    entries.sort_by_key(|(_, stored)| stored.id);
    let pricing: Vec<_> = entries
        .into_iter()
        .map(|(entry, stored)| shape::pricing(entry, *stored))
        .collect();
    ok(json!({"pricing": pricing}))
}

pub(super) async fn create_pricing(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    JsonBody(spec): JsonBody<PricingSpec>,
) -> Reply {
    let Committed {
        view, pricing_id, ..
    } = control.create_pricing(actor, spec).await?;
    let id = pricing_id.ok_or(AdminError::Internal)?;
    let (entry, stored) = view
        .catalog()
        .pricing()
        .iter()
        .zip(view.pricing())
        .find(|(_, stored)| stored.id == id)
        .ok_or(AdminError::Internal)?;
    created(shape::pricing(entry, *stored))
}

pub(super) async fn delete_pricing(
    State(control): AdminState,
    Extension(Actor(actor)): Extension<Actor>,
    AdminPath(id): AdminPath<String>,
) -> Reply {
    let id = id.parse::<i64>().map_err(|_| AdminError::NotFound)?;
    control.delete_pricing(actor, id).await?;
    no_content()
}

pub(super) async fn usage(State(control): AdminState, RawQuery(raw): RawQuery) -> Reply {
    let usage = query::usage(raw.as_deref(), SystemTime::now())?;
    let request = usage.query.clone();
    let summary = control
        .storage()
        .run(move |storage| storage.usage_summary(&request))
        .await?;
    let rows: Vec<_> = summary.rows.iter().map(shape::usage_row).collect();
    ok(json!({
        "from": shape::time(usage.from),
        "to": shape::time(usage.to),
        "group_by": usage.group_by,
        "rows": rows,
        "truncated": summary.truncated,
    }))
}

/// Audit events, newest first. `next_before` pages to older events; it is
/// `null` when this page is the last.
pub(super) async fn audit(State(control): AdminState, RawQuery(raw): RawQuery) -> Reply {
    let (limit, before) = query::audit(raw.as_deref())?;
    let events = control
        .storage()
        .run(move |storage| storage.audit_page(limit, before))
        .await?;
    let full = u32::try_from(events.len()).is_ok_and(|len| len == limit);
    let next_before = events.last().filter(|_| full).map(|event| event.id);
    let events: Vec<_> = events.iter().map(shape::audit_event).collect();
    ok(json!({"events": events, "next_before": next_before}))
}
