//! The append-only audit log. Rows record who changed what and which
//! fields, never values, key material, or hashes.

/// The most audit events one page returns.
pub(crate) const MAX_PAGE: u32 = 500;

/// An audit row to append with a change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuditRecord {
    /// Milliseconds since the epoch; also the changed rows' timestamps.
    pub(crate) timestamp_ms: i64,
    /// The admin key id, or `cli` for imports.
    pub(crate) actor: String,
    /// Such as `organization.create`.
    pub(crate) action: String,
    /// Such as `organization`.
    pub(crate) target_type: String,
    /// The target's id. `None` means the id of the last pricing row the same
    /// change inserted (known only once it is inserted).
    pub(crate) target_id: Option<String>,
    /// Names of the changed fields.
    pub(crate) fields: Vec<String>,
}

/// A stored audit row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuditEvent {
    pub(crate) id: i64,
    pub(crate) timestamp_ms: i64,
    pub(crate) actor: String,
    pub(crate) action: String,
    pub(crate) target_type: String,
    pub(crate) target_id: String,
    pub(crate) fields: Vec<String>,
}
