//! Storage errors that never reveal paths, stored values, or SQLite messages.

use std::io;

use rusqlite::ffi;

/// A storage failure.
///
/// `Display` never contains file paths, SQL values, or SQLite's message text
/// (which can quote values). Sources are kept only when they are known to be
/// free of data: OS errors (which carry no path) and SQLite result codes
/// (whose descriptions are static text).
#[derive(Debug, thiserror::Error)]
pub(crate) enum StorageError {
    /// The database file could not be created, opened, or inspected.
    #[error("cannot open the database file")]
    File(#[source] io::Error),
    /// The database file is readable or writable by others.
    #[error("the database file must be accessible only by its owner")]
    Permissions,
    /// The database was written by a newer Narada.
    #[error("database schema version {found} is newer than the supported version {supported}")]
    NewerSchema { found: i64, supported: u32 },
    /// The database cannot be used as a Narada database.
    #[error("the database is not a supported Narada database")]
    Unsupported,
    /// A duplicate id or hash, a row still referenced by others, or a
    /// non-empty catalog on import.
    #[error("the change conflicts with stored data")]
    Conflict,
    /// An update or delete matched no row, or an insert named a missing
    /// parent.
    #[error("the stored entity does not exist")]
    NotFound,
    /// The caller passed an argument storage cannot accept.
    #[error("invalid storage request")]
    Invalid,
    /// A stored value is outside the range this binary accepts.
    #[error("stored data is invalid")]
    InvalidData,
    /// A backup destination already exists.
    #[error("the backup destination already exists")]
    DestinationExists,
    /// A blocking storage task failed to complete.
    #[error("storage task failed")]
    Task,
    /// Any other SQLite failure, with its result code when known.
    #[error("database operation failed")]
    Database(#[source] Option<ffi::Error>),
}

impl StorageError {
    /// The SQLite extended result code behind this error, if any; safe to log.
    pub(crate) fn sqlite_code(&self) -> Option<i32> {
        match self {
            Self::Database(Some(error)) => Some(error.extended_code.get()),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for StorageError {
    /// Keeps only the result code: SQLite messages and most other rusqlite
    /// errors can contain paths, column values, or SQL text.
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::IntegralValueOutOfRange(..)
            | rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::Utf8Error(..) => Self::InvalidData,
            _ if error.sqlite_error_code() == Some(ffi::ErrorCode::NotADatabase) => {
                Self::Unsupported
            }
            _ => Self::Database(error.sqlite_error().copied()),
        }
    }
}

/// How a constraint violation relates to the change that caused it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Constraint {
    /// A UNIQUE or PRIMARY KEY violation.
    Unique,
    /// A FOREIGN KEY violation.
    ForeignKey,
}

/// The constraint `error` violated, if it is one this module maps.
pub(super) fn constraint(error: &rusqlite::Error) -> Option<Constraint> {
    match error.sqlite_extended_error_code()? {
        ffi::SQLITE_CONSTRAINT_UNIQUE | ffi::SQLITE_CONSTRAINT_PRIMARYKEY => {
            Some(Constraint::Unique)
        }
        // SQLite reports `ON DELETE RESTRICT` as a trigger constraint; the
        // schema defines no triggers of its own.
        ffi::SQLITE_CONSTRAINT_FOREIGNKEY | ffi::SQLITE_CONSTRAINT_TRIGGER => {
            Some(Constraint::ForeignKey)
        }
        _ => None,
    }
}
