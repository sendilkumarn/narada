//! Catalog rows: organizations, teams, virtual keys, model aliases, and
//! pricing, each with an opaque JSON `spec` that the control plane writes
//! and validates. Both backends store and return the same rows.
//!
//! Timestamps: storage sets `created_at` and `updated_at` from the
//! [`AuditRecord`](super::audit::AuditRecord)'s timestamp, so every row a
//! change touches and its audit row share one time. Imports instead keep the
//! timestamps of the rows they are given.

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OrganizationRow {
    pub(crate) id: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TeamRow {
    pub(crate) organization_id: String,
    pub(crate) id: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRow {
    pub(crate) id: String,
    pub(crate) organization_id: String,
    pub(crate) team_id: String,
    /// Lowercase hex SHA-256 of the key; unique and immutable.
    pub(crate) sha256: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ModelAliasRow {
    pub(crate) name: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

/// A price entry. Immutable: replaced by adding a newer `effective_from`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PricingRow {
    pub(crate) id: i64,
    pub(crate) provider: String,
    /// The model or prefix pattern.
    pub(crate) model: String,
    pub(crate) effective_from: i64,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
}

/// Every catalog row, each list ordered by id (teams by organization, then
/// id; aliases by name).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatalogRows {
    pub(crate) organizations: Vec<OrganizationRow>,
    pub(crate) teams: Vec<TeamRow>,
    pub(crate) keys: Vec<KeyRow>,
    pub(crate) model_aliases: Vec<ModelAliasRow>,
    pub(crate) pricing: Vec<PricingRow>,
}

/// One catalog change. Ids, parents, and key hashes are immutable, so
/// updates replace only the spec (and set `updated_at`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    InsertOrganization {
        id: String,
        spec: String,
    },
    UpdateOrganization {
        id: String,
        spec: String,
    },
    DeleteOrganization {
        id: String,
    },
    InsertTeam {
        organization_id: String,
        id: String,
        spec: String,
    },
    UpdateTeam {
        organization_id: String,
        id: String,
        spec: String,
    },
    DeleteTeam {
        organization_id: String,
        id: String,
    },
    InsertKey {
        id: String,
        organization_id: String,
        team_id: String,
        sha256: String,
        spec: String,
    },
    UpdateKey {
        id: String,
        spec: String,
    },
    DeleteKey {
        id: String,
    },
    /// Creates the alias, or replaces its spec keeping `created_at`.
    PutModelAlias {
        name: String,
        spec: String,
    },
    DeleteModelAlias {
        name: String,
    },
    /// Its new id is returned in [`Applied::pricing_ids`].
    InsertPricing {
        provider: String,
        model: String,
        effective_from: i64,
        spec: String,
    },
    DeletePricing {
        id: i64,
    },
}

/// What [`Storage::apply`](super::Storage::apply) assigned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Applied {
    /// Ids of the pricing rows inserted, in change order.
    pub(crate) pricing_ids: Vec<i64>,
    /// The audit row's id.
    pub(crate) audit_id: i64,
    /// The catalog version the change committed (PostgreSQL only).
    pub(crate) version: Option<i64>,
}

/// The stored catalog and, with PostgreSQL, the catalog version it was read
/// at, in one consistent read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StoredCatalog {
    pub(crate) rows: CatalogRows,
    pub(crate) version: Option<i64>,
}
