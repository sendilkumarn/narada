//! Optional SQLite storage: migrations, catalog rows, persisted usage,
//! spend queries, the audit log, backup, and retention.
//!
//! See `docs/prompts/009-control-plane.md` and ADR-011.

use rusqlite as _;
