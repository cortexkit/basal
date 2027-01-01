//! Startup failures keep the writer closed until it is safe to try again.

use std::fs;
use std::io::{self, Write as _};
use std::path::Path;

use basal_core::CoreError;
use basal_core::error::StoreFault;
use basal_core::schema::{CHAIN, NAMESPACE};
use cortexkit_store::StoreError;
use rusqlite::Connection;

use crate::health_summary::{Unhealthy, health_summary};
use crate::restore_lock::UNDO_PENDING_SENTENCE;

#[path = "store_failure/readonly.rs"]
mod readonly;
pub(crate) use readonly::{StoreStamp, cleanup_leftovers};

#[derive(Debug)]
pub(crate) struct StartupFailure {
    kind: Option<StoreFault>,
    untouched: bool,
    slow_retry: bool,
    undo_pending: bool,
    pub(crate) detail: String,
}

impl StartupFailure {
    pub(crate) fn other(detail: String) -> Self {
        Self {
            kind: None,
            untouched: false,
            slow_retry: false,
            undo_pending: false,
            detail,
        }
    }

    pub(crate) fn locking_store(error: io::Error) -> Self {
        let kind = (error.kind() == io::ErrorKind::WouldBlock).then_some(StoreFault::LeaseHeld);
        Self {
            kind,
            ..Self::other(format!("locking the store for startup: {error}"))
        }
    }

    pub(crate) fn undo_pending() -> Self {
        Self {
            undo_pending: true,
            ..Self::other(UNDO_PENDING_SENTENCE.into()).without_quick_retry()
        }
    }

    pub(crate) fn invalid_restore(reason: &str) -> Self {
        Self::other(format!("invalid restore evidence: {reason}")).without_quick_retry()
    }

    pub(crate) fn core(error: CoreError, context: &str) -> Self {
        Self::from_core(error, context, false)
    }

    pub(crate) fn from_core(error: CoreError, context: &str, untouched: bool) -> Self {
        let detail = format!("{context}: {error}");
        let kind = match error {
            CoreError::StoreFault { kind, .. } => Some(kind),
            CoreError::Corrupt(_) => Some(StoreFault::Damaged),
            _ => None,
        };
        Self {
            kind,
            untouched,
            slow_retry: false,
            undo_pending: false,
            detail,
        }
    }

    pub(super) fn wait_for_file_change(&self) -> bool {
        matches!(self.kind, Some(StoreFault::Damaged | StoreFault::Newer(_)))
    }

    pub(super) fn untouched(&self) -> bool {
        self.untouched
    }

    pub(super) fn after_open_attempt(mut self, path: &Path, before: &StoreStamp) -> Self {
        if self.is_damaged()
            && before.has_wal_without_database()
            && before.require_unchanged(path).is_ok()
        {
            self.untouched = true;
        }
        self
    }

    pub(super) fn quick_retry(&self) -> bool {
        !self.slow_retry && !self.wait_for_file_change()
    }

    pub(crate) fn without_quick_retry(mut self) -> Self {
        self.slow_retry = true;
        self
    }

    pub(super) fn is_damaged(&self) -> bool {
        self.kind == Some(StoreFault::Damaged)
    }

    pub(super) fn reason(&self) -> Unhealthy {
        if self.undo_pending {
            return Unhealthy::RestoreUndoPending;
        }
        match self.kind {
            Some(kind) => Unhealthy::StoreStart {
                kind,
                untouched: self.untouched,
            },
            None => Unhealthy::StartFailed,
        }
    }

    pub(super) fn sentence(&self) -> String {
        health_summary(Some(self.reason())).expect("a startup failure has a health summary")
    }

    pub(super) fn refusal_code(&self) -> &'static str {
        if self.undo_pending {
            "restore_undo_pending"
        } else if self.is_damaged() {
            "store_damaged"
        } else {
            "store_unavailable"
        }
    }
}

pub(crate) fn mark_damage(path: &Path) -> io::Result<()> {
    let path = readonly::damage_marker(path);
    let mut marker = match cortexkit_lease::create_private_file(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(error),
    };
    let result = writeln!(marker, "1\n{}", basal_proto::util::unix_millis())
        .and_then(|()| marker.sync_all());
    if result.is_err() {
        drop(marker);
        let _ = fs::remove_file(path);
    }
    result
}

pub(crate) fn check_marker(path: &Path) -> Result<(), StartupFailure> {
    let context = || format!("checking the store at {}", path.display());
    let marker_check = || -> Result<(), CoreError> {
        let stamp = StoreStamp::read(path).map_err(StoreError::Io)?;
        // SQLite inspection cannot tell whether this WAL is safe to discard.
        // Leave any marker in place and let the store decide whether to open.
        if stamp.has_wal_without_database() {
            return Ok(());
        }
        let marker = readonly::damage_marker(path);
        if marker.try_exists().map_err(StoreError::Io)? {
            if stamp.has_database() {
                let problems = readonly::check_integrity(path, &stamp)?;
                if problems != 0 {
                    return Err(StoreError::Damaged(format!(
                        "SQLite quick_check found {problems} problem(s) after damage was reported"
                    ))
                    .into());
                }
            }
            stamp.require_unchanged(path)?;
            match fs::remove_file(marker) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                result => result.map_err(StoreError::Io)?,
            }
        }
        Ok(())
    };
    marker_check()
        .map_err(|error| StartupFailure::from_core(error, &context(), true).without_quick_retry())
}

pub(crate) fn check_schema(path: &Path, confirming: &mut bool) -> Result<(), CoreError> {
    let before = StoreStamp::read(path).map_err(StoreError::Io)?;
    if !before.has_database() || before.has_wal_without_database() {
        return Ok(());
    }
    let read = |conn: &Connection| {
        let outcome = CHAIN.check(conn, NAMESPACE)?;
        if !outcome.can_serve() {
            return Err(CoreError::newer_store(outcome));
        }
        Ok(())
    };
    if before.has_wal() {
        // An interrupted checkpoint can mix old and new pages in the main
        // file, and a schema change may be committed only in the WAL.
        *confirming = true;
        return inspect_locked_wal(path, &before, read);
    }
    let result = readonly::open_immutable(path)
        .map_err(CoreError::from)
        .and_then(|conn| read(&conn));
    if let Err(error) = &result
        && (error.is_database_damage()
            || matches!(
                error,
                CoreError::StoreFault {
                    kind: StoreFault::Newer(_),
                    ..
                }
            ))
    {
        before.require_unchanged(path)?;
    }
    result
}

/// Only serving startup holds both the folder lock and the store lease.
fn inspect_locked_wal(
    path: &Path,
    before: &StoreStamp,
    read: impl FnOnce(&Connection) -> Result<(), CoreError>,
) -> Result<(), CoreError> {
    before.require_unchanged(path)?;
    let open = || -> Result<Connection, CoreError> {
        let conn = readonly::open_readonly(path, false)?;
        // SQLite opens the WAL lazily. Force that read here so a failure to
        // access the shared-memory index can fall back to a private copy.
        conn.pragma_query_value(None, "schema_version", |row| row.get::<_, i64>(0))?;
        Ok(conn)
    };
    let result = match open() {
        // This read-only connection can rebuild -shm, but cannot checkpoint
        // or write to the database or WAL.
        Ok(conn) => read(&conn),
        Err(error) if error.is_database_damage() => Err(error),
        Err(_) => {
            before.require_unchanged(path)?;
            return readonly::inspect(path, before, read);
        }
    };
    before.require_unchanged(path)?;
    result
}
