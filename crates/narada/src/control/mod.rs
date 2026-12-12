//! The management service: applies validated catalog changes to storage and
//! swaps the live snapshot that inference reads. Owns the admin key store.
//!
//! See `docs/prompts/009-control-plane.md` and ADR-011.
//!
//! Changes are serialized. Each one validates against the current catalog,
//! builds the next snapshot (seeding the budget and quota ledgers that start
//! empty), commits its rows with one audit row, and only then swaps the
//! snapshot in. When storage fails nothing is swapped. Each change runs in
//! its own task, so a client that disconnects cannot leave a committed
//! change unswapped.
//!
//! With PostgreSQL several nodes share the catalog (Milestone 11, section
//! 5). A change commits only if the stored catalog version is still the one
//! this node's catalog was loaded at; otherwise the node reloads, validates
//! again, and retries, up to [`MAX_ATTEMPTS`] times in all, then reports a
//! conflict. Changes made on other nodes arrive through [`Control::reload`],
//! which the catalog watcher (`cluster::catalog`) calls on a notification or
//! a poll.

pub(crate) mod rows;
pub(crate) mod snapshot;

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
    time::SystemTime,
};

use thiserror::Error;
use tokio::sync::Mutex;
use tracing::instrument::WithSubscriber;

use self::{
    rows::{EntityId, PricingRef, Stamp, Stored},
    snapshot::{Live, Snapshot, seed},
};
use crate::{
    access::keys::{Digest, digest},
    catalog::{
        Catalog, EntityError,
        build::check_model_providers,
        entity,
        spec::{KeyPatch, KeySpec, LevelPatch, ModelSpec, OrganizationSpec, PricingSpec, TeamSpec},
    },
    config::{AdminKey, AdminRole, ProviderEnablement},
    observability::metrics::{Metrics, ReloadTrigger},
    providers::{capabilities::Provider, registry::Registry},
    storage::{
        Storage, StorageError,
        audit::{AuditEvent, AuditRecord},
        catalog::Change,
        millis,
    },
};

/// Attempts of one change against a catalog that other nodes keep changing.
const MAX_ATTEMPTS: usize = 3;

/// Receives each audit event once its change has committed, such as the
/// webhooks. `publish` runs while changes are serialized: it must never
/// block or wait. Only the node that made a change publishes it; changes
/// that arrive through [`Control::reload`] are not published again.
pub(crate) trait AuditPublisher: Send + Sync {
    fn publish(&self, event: &AuditEvent);
}

/// The message of a key whose hash is taken. It is the same whether the
/// hash belongs to a virtual key or to an admin key, so that the response
/// reveals nothing about admin keys.
const DUPLICATE_KEY_HASH: &str = "a key with this sha256 already exists";

/// Why a management change or read failed.
#[derive(Debug, Error)]
pub(crate) enum ControlError {
    /// An invalid field or a conflict with the catalog.
    #[error(transparent)]
    Entity(#[from] EntityError),
    #[error("the entity does not exist")]
    NotFound,
    /// A storage failure; nothing was swapped.
    #[error("storage failed")]
    Storage(#[from] StorageError),
    /// Other nodes changed the catalog during every attempt.
    #[error("the catalog changed concurrently")]
    CatalogConflict,
    /// An unexpected failure; nothing was swapped.
    #[error("internal error")]
    Internal,
}

fn conflict(message: &'static str) -> ControlError {
    ControlError::Entity(EntityError::Conflict(message))
}

/// The admin keys, indexed by digest. `Debug` is not implemented.
pub(crate) struct AdminKeys {
    keys: HashMap<Digest, (Arc<str>, AdminRole)>,
}

impl AdminKeys {
    pub(crate) fn new(keys: &[AdminKey]) -> Self {
        Self {
            keys: keys
                .iter()
                .map(|key| (*key.digest(), (Arc::from(key.id()), key.role())))
                .collect(),
        }
    }

    /// The id and role of the admin key whose SHA-256 equals that of `token`.
    /// Looked up by digest, as virtual keys are, so the comparison never depends
    /// on the token's contents byte by byte.
    pub(crate) fn authenticate(&self, token: &[u8]) -> Option<(Arc<str>, AdminRole)> {
        self.keys.get(&digest(token)).cloned()
    }

    pub(crate) fn contains(&self, digest: &Digest) -> bool {
        self.keys.contains_key(digest)
    }

    /// Admin keys from `(id, token)` pairs, all with full [`AdminRole::Admin`].
    #[cfg(test)]
    pub(crate) fn from_tokens(keys: &[(&str, &str)]) -> Self {
        Self {
            keys: keys
                .iter()
                .map(|(id, token)| (digest(token.as_bytes()), (Arc::from(*id), AdminRole::Admin)))
                .collect(),
        }
    }

    /// Admin keys from `(id, token, role)` triples.
    #[cfg(test)]
    pub(crate) fn from_tokens_with_roles(keys: &[(&str, &str, AdminRole)]) -> Self {
        Self {
            keys: keys
                .iter()
                .map(|(id, token, role)| (digest(token.as_bytes()), (Arc::from(*id), *role)))
                .collect(),
        }
    }
}

/// What the management API reads: one snapshot with the stored ids and
/// times that the catalog does not hold.
pub(crate) struct View {
    snapshot: Arc<Snapshot>,
    stamps: HashMap<EntityId, Stamp>,
    pricing: Vec<PricingRef>,
    /// The stored catalog version this view was loaded at (PostgreSQL).
    version: Option<i64>,
}

impl View {
    pub(crate) fn catalog(&self) -> &Catalog {
        self.snapshot.catalog()
    }

    /// When `entity` was created and last updated.
    pub(crate) fn stamp(&self, entity: &EntityId) -> Stamp {
        self.stamps.get(entity).copied().unwrap_or_default()
    }

    /// The stored id and creation time of each price entry, in
    /// [`Catalog::pricing`] order.
    pub(crate) fn pricing(&self) -> &[PricingRef] {
        &self.pricing
    }

    /// The stored catalog version (PostgreSQL only).
    pub(crate) fn version(&self) -> Option<i64> {
        self.version
    }
}

/// How a change affects the stored ids and times.
enum Touch {
    Created(EntityId),
    Updated(EntityId),
    Put(EntityId),
    Deleted(EntityId),
    PricingCreated,
    PricingDeleted(usize),
}

/// A validated change: the next catalog, its rows, and its audit details.
struct Edit {
    catalog: Catalog,
    changes: Vec<Change>,
    action: &'static str,
    target_type: &'static str,
    /// `None` for a new price entry, whose id storage assigns.
    target_id: Option<String>,
    fields: Vec<&'static str>,
    touch: Touch,
}

/// The result of a committed change.
pub(crate) struct Committed {
    pub(crate) view: Arc<View>,
    /// The id of a new price entry.
    pub(crate) pricing_id: Option<i64>,
    /// Whether the change created its target (rather than updating or
    /// deleting it).
    pub(crate) created: bool,
}

/// The management service.
pub(crate) struct Control {
    storage: Storage,
    live: Live,
    admin_keys: AdminKeys,
    /// The configured providers, which deployments and prices may name.
    providers: Registry,
    /// The enablement of each configured provider.
    enablement: Arc<[(Provider, ProviderEnablement)]>,
    /// Serializes changes.
    changes: Mutex<()>,
    view: RwLock<Arc<View>>,
    metrics: Arc<Metrics>,
    audit: Option<Arc<dyn AuditPublisher>>,
}

impl Control {
    /// Manages the catalog of `live`, which was built from `stored`.
    pub(crate) fn new(
        storage: Storage,
        live: Live,
        stored: Stored,
        admin_keys: AdminKeys,
        providers: Registry,
        enablement: impl Fn(Provider) -> ProviderEnablement,
        metrics: Arc<Metrics>,
    ) -> Self {
        let enablement = providers
            .iter()
            .map(|provider| (provider, enablement(provider)))
            .collect();
        let view = View {
            snapshot: live.load(),
            stamps: stored.stamps,
            pricing: stored.pricing,
            version: stored.version,
        };
        Self {
            storage,
            live,
            admin_keys,
            providers,
            enablement,
            changes: Mutex::new(()),
            view: RwLock::new(Arc::new(view)),
            metrics,
            audit: None,
        }
    }

    /// Also hands every committed change's audit event to `publisher`.
    pub(crate) fn with_audit_publisher(mut self, publisher: Arc<dyn AuditPublisher>) -> Self {
        self.audit = Some(publisher);
        self
    }

    pub(crate) fn storage(&self) -> &Storage {
        &self.storage
    }

    /// The current catalog with its stored ids and times.
    pub(crate) fn view(&self) -> Arc<View> {
        Arc::clone(&self.view.read().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) async fn create_organization(
        self: &Arc<Self>,
        actor: Arc<str>,
        spec: OrganizationSpec,
    ) -> Result<Committed, ControlError> {
        let fields = level_fields(
            spec.routes.is_some(),
            spec.models.is_some(),
            spec.limits.is_some(),
        );
        self.commit(actor, move |view| {
            let organization = entity::organization(view.catalog(), spec.clone())?;
            let id = organization.id().to_owned();
            let changes = vec![Change::InsertOrganization {
                id: id.clone(),
                spec: json(rows::organization_spec(&organization))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.insert_organization(organization);
            Ok(Edit {
                catalog,
                changes,
                action: "organization.create",
                target_type: "organization",
                target_id: Some(id.clone()),
                fields: fields.clone(),
                touch: Touch::Created(EntityId::Organization(id)),
            })
        })
        .await
    }

    pub(crate) async fn update_organization(
        self: &Arc<Self>,
        actor: Arc<str>,
        id: String,
        patch: LevelPatch,
    ) -> Result<Committed, ControlError> {
        let fields = patch.field_names();
        self.commit(actor, move |view| {
            let current = view
                .catalog()
                .organization(&id)
                .ok_or(ControlError::NotFound)?;
            let organization = current.patched(patch.clone())?;
            let changes = vec![Change::UpdateOrganization {
                id: id.clone(),
                spec: json(rows::organization_spec(&organization))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.replace_organization(organization);
            Ok(Edit {
                catalog,
                changes,
                action: "organization.update",
                target_type: "organization",
                target_id: Some(id.clone()),
                fields: fields.clone(),
                touch: Touch::Updated(EntityId::Organization(id.clone())),
            })
        })
        .await
    }

    pub(crate) async fn delete_organization(
        self: &Arc<Self>,
        actor: Arc<str>,
        id: String,
    ) -> Result<Committed, ControlError> {
        self.commit(actor, move |view| {
            let current = view
                .catalog()
                .organization(&id)
                .ok_or(ControlError::NotFound)?;
            if !current.teams().is_empty() {
                return Err(conflict("the organization has teams; delete them first"));
            }
            let mut catalog = view.catalog().clone();
            catalog.remove_organization(&id);
            Ok(Edit {
                catalog,
                changes: vec![Change::DeleteOrganization { id: id.clone() }],
                action: "organization.delete",
                target_type: "organization",
                target_id: Some(id.clone()),
                fields: Vec::new(),
                touch: Touch::Deleted(EntityId::Organization(id.clone())),
            })
        })
        .await
    }

    pub(crate) async fn create_team(
        self: &Arc<Self>,
        actor: Arc<str>,
        organization: String,
        spec: TeamSpec,
    ) -> Result<Committed, ControlError> {
        let fields = level_fields(
            spec.routes.is_some(),
            spec.models.is_some(),
            spec.limits.is_some(),
        );
        self.commit(actor, move |view| {
            let parent = view
                .catalog()
                .organization(&organization)
                .ok_or(ControlError::NotFound)?;
            let team = entity::team(parent, spec.clone())?;
            let id = team.id().to_owned();
            let changes = vec![Change::InsertTeam {
                organization_id: organization.clone(),
                id: id.clone(),
                spec: json(rows::team_spec(&team))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.insert_team(&organization, team);
            Ok(Edit {
                catalog,
                changes,
                action: "team.create",
                target_type: "team",
                target_id: Some(format!("{organization}/{id}")),
                fields: fields.clone(),
                touch: Touch::Created(EntityId::Team {
                    organization: organization.clone(),
                    team: id,
                }),
            })
        })
        .await
    }

    pub(crate) async fn update_team(
        self: &Arc<Self>,
        actor: Arc<str>,
        organization: String,
        id: String,
        patch: LevelPatch,
    ) -> Result<Committed, ControlError> {
        let fields = patch.field_names();
        self.commit(actor, move |view| {
            let current = view
                .catalog()
                .team(&organization, &id)
                .ok_or(ControlError::NotFound)?;
            let team = current.patched(patch.clone())?;
            let changes = vec![Change::UpdateTeam {
                organization_id: organization.clone(),
                id: id.clone(),
                spec: json(rows::team_spec(&team))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.replace_team(&organization, team);
            Ok(Edit {
                catalog,
                changes,
                action: "team.update",
                target_type: "team",
                target_id: Some(format!("{organization}/{id}")),
                fields: fields.clone(),
                touch: Touch::Updated(EntityId::Team {
                    organization: organization.clone(),
                    team: id.clone(),
                }),
            })
        })
        .await
    }

    pub(crate) async fn delete_team(
        self: &Arc<Self>,
        actor: Arc<str>,
        organization: String,
        id: String,
    ) -> Result<Committed, ControlError> {
        self.commit(actor, move |view| {
            let current = view
                .catalog()
                .team(&organization, &id)
                .ok_or(ControlError::NotFound)?;
            if !current.keys().is_empty() {
                return Err(conflict("the team has keys; delete them first"));
            }
            let mut catalog = view.catalog().clone();
            catalog.remove_team(&organization, &id);
            Ok(Edit {
                catalog,
                changes: vec![Change::DeleteTeam {
                    organization_id: organization.clone(),
                    id: id.clone(),
                }],
                action: "team.delete",
                target_type: "team",
                target_id: Some(format!("{organization}/{id}")),
                fields: Vec::new(),
                touch: Touch::Deleted(EntityId::Team {
                    organization: organization.clone(),
                    team: id.clone(),
                }),
            })
        })
        .await
    }

    /// Creates a key. Refuses a hash that equals an admin key's hash with the
    /// same conflict as a duplicate virtual key hash.
    pub(crate) async fn create_key(
        self: &Arc<Self>,
        actor: Arc<str>,
        organization: String,
        team: String,
        spec: KeySpec,
    ) -> Result<Committed, ControlError> {
        let fields: Vec<&str> = [
            ("expires_at", spec.expires_at.is_some()),
            ("disabled", spec.disabled),
            ("routes", spec.routes.is_some()),
            ("models", spec.models.is_some()),
            ("limits", spec.limits.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect();
        let control = Arc::clone(self);
        self.commit(actor, move |view| {
            let parent = view
                .catalog()
                .team(&organization, &team)
                .ok_or(ControlError::NotFound)?;
            let key = entity::key(view.catalog(), parent, spec.clone())?;
            if control.admin_keys.contains(key.digest()) {
                return Err(conflict(DUPLICATE_KEY_HASH));
            }
            let id = key.id().to_owned();
            let changes = vec![Change::InsertKey {
                id: id.clone(),
                organization_id: organization.clone(),
                team_id: team.clone(),
                sha256: key.sha256(),
                spec: json(rows::key_spec(&key))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.insert_key(&organization, &team, key);
            Ok(Edit {
                catalog,
                changes,
                action: "key.create",
                target_type: "key",
                target_id: Some(id.clone()),
                fields: fields.clone(),
                touch: Touch::Created(EntityId::Key(id)),
            })
        })
        .await
    }

    pub(crate) async fn update_key(
        self: &Arc<Self>,
        actor: Arc<str>,
        id: String,
        patch: KeyPatch,
    ) -> Result<Committed, ControlError> {
        let fields = patch.field_names();
        self.commit(actor, move |view| {
            let (_, _, current) = view.catalog().key(&id).ok_or(ControlError::NotFound)?;
            let key = current.patched(patch.clone())?;
            let changes = vec![Change::UpdateKey {
                id: id.clone(),
                spec: json(rows::key_spec(&key))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.replace_key(key);
            Ok(Edit {
                catalog,
                changes,
                action: "key.update",
                target_type: "key",
                target_id: Some(id.clone()),
                fields: fields.clone(),
                touch: Touch::Updated(EntityId::Key(id.clone())),
            })
        })
        .await
    }

    pub(crate) async fn delete_key(
        self: &Arc<Self>,
        actor: Arc<str>,
        id: String,
    ) -> Result<Committed, ControlError> {
        self.commit(actor, move |view| {
            view.catalog().key(&id).ok_or(ControlError::NotFound)?;
            let mut catalog = view.catalog().clone();
            catalog.remove_key(&id);
            Ok(Edit {
                catalog,
                changes: vec![Change::DeleteKey { id: id.clone() }],
                action: "key.delete",
                target_type: "key",
                target_id: Some(id.clone()),
                fields: Vec::new(),
                touch: Touch::Deleted(EntityId::Key(id.clone())),
            })
        })
        .await
    }

    /// Creates or replaces an alias. Every deployment must name an enabled
    /// provider.
    pub(crate) async fn put_model(
        self: &Arc<Self>,
        actor: Arc<str>,
        spec: ModelSpec,
    ) -> Result<Committed, ControlError> {
        let (providers, enablement) = (self.providers.clone(), Arc::clone(&self.enablement));
        self.commit(actor, move |view| {
            let model = entity::model(spec.clone(), &providers)?;
            check_model_providers(&model, |provider| enabled(&enablement, provider))
                .map_err(|_| conflict("a deployment's provider is not enabled"))?;
            let name = model.name().to_owned();
            let changes = vec![Change::PutModelAlias {
                name: name.clone(),
                spec: json(rows::model_spec(&model))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.put_model(model);
            Ok(Edit {
                catalog,
                changes,
                action: "model.put",
                target_type: "model",
                target_id: Some(name.clone()),
                fields: vec!["deployments"],
                touch: Touch::Put(EntityId::Model(name)),
            })
        })
        .await
    }

    pub(crate) async fn delete_model(
        self: &Arc<Self>,
        actor: Arc<str>,
        name: String,
    ) -> Result<Committed, ControlError> {
        self.commit(actor, move |view| {
            view.catalog().model(&name).ok_or(ControlError::NotFound)?;
            let mut catalog = view.catalog().clone();
            catalog.remove_model(&name);
            Ok(Edit {
                catalog,
                changes: vec![Change::DeleteModelAlias { name: name.clone() }],
                action: "model.delete",
                target_type: "model",
                target_id: Some(name.clone()),
                fields: Vec::new(),
                touch: Touch::Deleted(EntityId::Model(name.clone())),
            })
        })
        .await
    }

    pub(crate) async fn create_pricing(
        self: &Arc<Self>,
        actor: Arc<str>,
        spec: PricingSpec,
    ) -> Result<Committed, ControlError> {
        let mut fields = vec![
            "provider",
            "model",
            "effective_from",
            "input_per_million",
            "output_per_million",
        ];
        if spec.cache_read_per_million.is_some() {
            fields.push("cache_read_per_million");
        }
        if spec.cache_write_per_million.is_some() {
            fields.push("cache_write_per_million");
        }
        let providers = self.providers.clone();
        self.commit(actor, move |view| {
            let entry = entity::pricing(view.catalog(), spec.clone(), &providers)?;
            let changes = vec![Change::InsertPricing {
                provider: entry.provider().name().to_owned(),
                model: entry.model().to_owned(),
                effective_from: millis(entry.effective_from()),
                spec: json(rows::pricing_spec(&entry))?,
            }];
            let mut catalog = view.catalog().clone();
            catalog.push_pricing(entry);
            Ok(Edit {
                catalog,
                changes,
                action: "pricing.create",
                target_type: "pricing",
                target_id: None,
                fields: fields.clone(),
                touch: Touch::PricingCreated,
            })
        })
        .await
    }

    pub(crate) async fn delete_pricing(
        self: &Arc<Self>,
        actor: Arc<str>,
        id: i64,
    ) -> Result<Committed, ControlError> {
        self.commit(actor, move |view| {
            let index = view
                .pricing()
                .iter()
                .position(|entry| entry.id == id)
                .ok_or(ControlError::NotFound)?;
            let mut catalog = view.catalog().clone();
            catalog.remove_pricing(index);
            Ok(Edit {
                catalog,
                changes: vec![Change::DeletePricing { id }],
                action: "pricing.delete",
                target_type: "pricing",
                target_id: Some(id.to_string()),
                fields: Vec::new(),
                touch: Touch::PricingDeleted(index),
            })
        })
        .await
    }

    /// Runs one change in its own task, so that it completes (or fails)
    /// whole even if the caller stops waiting.
    async fn commit(
        self: &Arc<Self>,
        actor: Arc<str>,
        edit: impl Fn(&View) -> Result<Edit, ControlError> + Send + Sync + 'static,
    ) -> Result<Committed, ControlError> {
        let control = Arc::clone(self);
        let change = async move { control.apply(&actor, edit).await };
        tokio::spawn(change.with_current_subscriber())
            .await
            .map_err(|_| ControlError::Internal)?
    }

    async fn apply(
        &self,
        actor: &str,
        edit: impl Fn(&View) -> Result<Edit, ControlError> + Sync,
    ) -> Result<Committed, ControlError> {
        let _serialized = self.changes.lock().await;
        let mut view = self.view();
        for _ in 0..MAX_ATTEMPTS {
            match self.try_apply(actor, &view, &edit).await {
                Err(ControlError::Storage(StorageError::Stale)) => {
                    // Another node changed the catalog: catch up and
                    // validate again.
                    view = self.refresh().await?.unwrap_or_else(|| self.view());
                }
                result => return result,
            }
        }
        tracing::info!(actor, "Admin change conflicted with concurrent changes");
        Err(ControlError::CatalogConflict)
    }

    async fn try_apply(
        &self,
        actor: &str,
        view: &View,
        edit: &(impl Fn(&View) -> Result<Edit, ControlError> + Sync),
    ) -> Result<Committed, ControlError> {
        let Edit {
            catalog,
            changes,
            action,
            target_type,
            target_id,
            fields,
            touch,
        } = edit(view)?;

        // Build and seed the next snapshot before committing, so that a
        // failure leaves both storage and the live snapshot unchanged.
        let (snapshot, fresh) = view
            .snapshot
            .rebuild(catalog)
            .map_err(|_| ControlError::Internal)?;
        let now = SystemTime::now();
        if !fresh.is_empty() {
            seed(&self.storage, snapshot.limiter(), Some(&fresh), now).await?;
        }

        let timestamp_ms = millis(now);
        let record = AuditRecord {
            timestamp_ms,
            actor: actor.to_owned(),
            action: action.to_owned(),
            target_type: target_type.to_owned(),
            target_id: target_id.clone(),
            fields: fields.iter().map(|&field| field.to_owned()).collect(),
        };
        let audit_fields = self.audit.is_some().then(|| record.fields.clone());
        let applied = self.storage.apply(changes, record, view.version).await?;
        let pricing_id = applied.pricing_ids.last().copied();

        let mut stamps = view.stamps.clone();
        let mut pricing = view.pricing.clone();
        let new = Stamp {
            created_at: timestamp_ms,
            updated_at: timestamp_ms,
        };
        let created = match touch {
            Touch::Created(entity) => {
                stamps.insert(entity, new);
                true
            }
            Touch::Updated(entity) | Touch::Put(entity) => match stamps.get_mut(&entity) {
                Some(stamp) => {
                    stamp.updated_at = timestamp_ms;
                    false
                }
                None => {
                    stamps.insert(entity, new);
                    true
                }
            },
            Touch::Deleted(entity) => {
                stamps.remove(&entity);
                false
            }
            Touch::PricingCreated => {
                let id = pricing_id.ok_or(ControlError::Internal)?;
                pricing.push(PricingRef {
                    id,
                    created_at: timestamp_ms,
                });
                true
            }
            Touch::PricingDeleted(index) => {
                pricing.remove(index);
                false
            }
        };
        let snapshot = Arc::new(snapshot);
        let next = Arc::new(View {
            snapshot: Arc::clone(&snapshot),
            stamps,
            pricing,
            version: applied.version,
        });
        self.live.swap(snapshot);
        self.metrics.catalog_swapped();
        *self.view.write().unwrap_or_else(PoisonError::into_inner) = Arc::clone(&next);

        let target_id = target_id
            .or_else(|| pricing_id.map(|id| id.to_string()))
            .unwrap_or_default();
        tracing::info!(
            actor,
            action,
            target = format!("{target_type}/{target_id}"),
            "Admin change"
        );
        // Only a committed change reaches the publisher, with its stored id.
        if let (Some(publisher), Some(fields)) = (&self.audit, audit_fields) {
            publisher.publish(&AuditEvent {
                id: applied.audit_id,
                timestamp_ms,
                actor: actor.to_owned(),
                action: action.to_owned(),
                target_type: target_type.to_owned(),
                target_id,
                fields,
            });
        }
        Ok(Committed {
            view: next,
            pricing_id,
            created,
        })
    }

    /// Reloads the catalog if the stored version differs from this node's,
    /// for changes made on other nodes. `known` is a version the caller has
    /// seen (a notification's payload); when this node is already at or past
    /// it, nothing is read. Returns whether the snapshot was swapped.
    ///
    /// # Errors
    /// A storage error, or [`ControlError::Internal`] if the stored catalog
    /// is invalid; the current snapshot stays in place.
    pub(crate) async fn reload(
        &self,
        trigger: ReloadTrigger,
        known: Option<i64>,
    ) -> Result<bool, ControlError> {
        if let (Some(known), Some(current)) = (known, self.view().version)
            && known <= current
        {
            return Ok(false);
        }
        let _serialized = self.changes.lock().await;
        let reloaded = self.refresh().await?.is_some();
        if reloaded {
            self.metrics.catalog_reloaded(trigger);
        }
        Ok(reloaded)
    }

    /// Swaps in the stored catalog if its version differs from the view's.
    /// The caller holds the change lock. Returns the new view, if any.
    async fn refresh(&self) -> Result<Option<Arc<View>>, ControlError> {
        let view = self.view();
        let version = self.storage.catalog_version().await?;
        if version.is_none() || version == view.version {
            return Ok(None);
        }
        let loaded = self.storage.load_catalog().await?;
        let mut stored = rows::load(loaded.rows, &self.providers).map_err(|error| {
            // The message names the invalid row and field, never a value.
            tracing::warn!(error = %error, "Stored catalog is invalid; keeping the current one");
            ControlError::Internal
        })?;
        stored.version = loaded.version;
        if !check_model_providers_of(&stored.catalog, &self.enablement) {
            tracing::warn!("The stored catalog names a provider that is not enabled on this node");
        }
        let (snapshot, fresh) = view
            .snapshot
            .rebuild(stored.catalog)
            .map_err(|_| ControlError::Internal)?;
        let now = SystemTime::now();
        if !fresh.is_empty() {
            seed(&self.storage, snapshot.limiter(), Some(&fresh), now).await?;
        }
        let snapshot = Arc::new(snapshot);
        let next = Arc::new(View {
            snapshot: Arc::clone(&snapshot),
            stamps: stored.stamps,
            pricing: stored.pricing,
            version: stored.version,
        });
        self.live.swap(snapshot);
        self.metrics.catalog_swapped();
        *self.view.write().unwrap_or_else(PoisonError::into_inner) = Arc::clone(&next);
        tracing::info!(catalog_version = stored.version, "Catalog reloaded");
        Ok(Some(next))
    }
}

/// The enablement of `provider`; a provider that is not configured is
/// disabled.
fn enabled(
    enablement: &[(Provider, ProviderEnablement)],
    provider: Provider,
) -> ProviderEnablement {
    enablement
        .iter()
        .find(|(known, _)| *known == provider)
        .map_or(
            ProviderEnablement::Disabled {
                missing_settings: "",
            },
            |(_, enabled)| *enabled,
        )
}

/// Whether every alias of `catalog` names an enabled provider.
fn check_model_providers_of(
    catalog: &Catalog,
    enablement: &[(Provider, ProviderEnablement)],
) -> bool {
    catalog
        .models()
        .iter()
        .all(|model| check_model_providers(model, |provider| enabled(enablement, provider)).is_ok())
}

/// The level fields set on creation, for the audit log.
fn level_fields(routes: bool, models: bool, limits: bool) -> Vec<&'static str> {
    [("routes", routes), ("models", models), ("limits", limits)]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect()
}

/// A serialized spec. Serializing spec types cannot fail in practice.
fn json(spec: Result<String, serde_json::Error>) -> Result<String, ControlError> {
    spec.map_err(|_| ControlError::Internal)
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex as StdMutex, time::Duration};

    use super::*;
    use crate::{
        routing::breaker::BreakerSettings,
        storage::{Settings, testing::TestDatabase},
    };

    /// Records published events with the newest stored audit row at the
    /// moment of publishing, which shows the change had committed. Reading
    /// storage blocks, so tests using it run on a multi-threaded runtime.
    struct Recorder {
        storage: Storage,
        published: StdMutex<Vec<(AuditEvent, Vec<AuditEvent>)>>,
    }

    impl Recorder {
        fn new(storage: Storage) -> Arc<Self> {
            Arc::new(Self {
                storage,
                published: StdMutex::default(),
            })
        }
    }

    impl AuditPublisher for Recorder {
        fn publish(&self, event: &AuditEvent) {
            let stored = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(self.storage.audit_page(1, None))
            })
            .unwrap();
            self.published.lock().unwrap().push((event.clone(), stored));
        }
    }

    fn organization(id: &str) -> OrganizationSpec {
        serde_json::from_value(serde_json::json!({"id": id, "routes": ["messages"]})).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn audit_events_are_published_only_after_a_commit() {
        for database in TestDatabase::all().await {
            let storage = database.open(Settings::default()).await;
            let loaded = storage.load_catalog().await.unwrap();
            let mut stored = rows::load(loaded.rows, &Registry::default()).unwrap();
            stored.version = loaded.version;
            let snapshot = Snapshot::build(
                stored.catalog.clone(),
                BreakerSettings {
                    failure_threshold: 1,
                    cooldown: Duration::from_secs(1),
                },
            )
            .unwrap();
            let recorder = Recorder::new(storage.clone());
            let control = Arc::new(
                Control::new(
                    storage.clone(),
                    Live::swappable(snapshot),
                    stored,
                    AdminKeys::from_tokens(&[]),
                    Registry::default(),
                    |_| ProviderEnablement::Enabled,
                    Arc::new(Metrics::default()),
                )
                .with_audit_publisher(Arc::clone(&recorder) as Arc<dyn AuditPublisher>),
            );

            control
                .create_organization(Arc::from("ops"), organization("acme"))
                .await
                .unwrap();
            // Failed changes commit nothing and publish nothing.
            assert!(matches!(
                control
                    .create_organization(Arc::from("ops"), organization("acme"))
                    .await,
                Err(ControlError::Entity(_))
            ));
            assert!(matches!(
                control
                    .delete_organization(Arc::from("ops"), "missing".to_owned())
                    .await,
                Err(ControlError::NotFound)
            ));
            control
                .delete_organization(Arc::from("ci"), "acme".to_owned())
                .await
                .unwrap();

            let published = std::mem::take(&mut *recorder.published.lock().unwrap());
            assert_eq!(published.len(), 2, "{database:?}");
            for (event, stored) in published.iter() {
                // The event is the stored row, which existed when it was
                // published.
                assert_eq!(stored.as_slice(), std::slice::from_ref(event));
            }
            let all = storage.audit_page(10, None).await.unwrap();
            assert_eq!(all.len(), 2);
            assert_eq!(published[0].0, all[1]);
            assert_eq!(published[1].0, all[0]);
            assert_eq!(published[0].0.action, "organization.create");
            assert_eq!(published[0].0.target_id, "acme");
            assert_eq!(published[0].0.fields, ["routes"]);
            assert_eq!(published[1].0.actor, "ci");
        }
    }
}
