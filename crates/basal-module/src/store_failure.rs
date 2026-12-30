//! Startup failures keep the writer closed until it is safe to try again.

use std::fs;
use std::io::{self, Write as _};
use std::path::Path;

use basal_core::CoreError;
use basal_core::error::StoreFault;
use basal_core::schema::{CHAIN, NAMESPACE};
use cortexkit_store::StoreError;

use crate::health_summary::{Unhealthy, health_summary};

#[path = "store_failure/readonly.rs"]
mod readonly;
pub(super) use readonly::{StoreStamp, cleanup_leftovers};

pub(crate) struct StartupFailure {
    kind: Option<StoreFault>,
    untouched: bool,
    marker_check: bool,
    pub(crate) detail: String,
}

impl StartupFailure {
    pub(crate) fn other(detail: String) -> Self {
        Self {
            kind: None,
            untouched: false,
            marker_check: false,
            detail,
        }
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
            marker_check: false,
            detail,
        }
    }

    pub(super) fn wait_for_file_change(&self) -> bool {
        matches!(self.kind, Some(StoreFault::Damaged | StoreFault::Newer(_)))
    }

    pub(super) fn untouched(&self) -> bool {
        self.untouched
    }

    pub(super) fn quick_retry(&self) -> bool {
        !self.marker_check && !self.wait_for_file_change()
    }

    pub(super) fn reason(&self) -> Unhealthy {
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
        if self.kind == Some(StoreFault::Damaged) {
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

pub(super) fn check_marker(path: &Path, stamp: &StoreStamp) -> Result<(), StartupFailure> {
    let context = || format!("checking the store at {}", path.display());
    let marker_check = || -> Result<(), CoreError> {
        let marker = readonly::damage_marker(path);
        if marker.try_exists().map_err(StoreError::Io)? {
            if stamp.has_database() {
                let problems = readonly::check_integrity(path)?;
                if problems != 0 {
                    return Err(StoreError::Damaged(format!(
                        "SQLite quick_check found {problems} problem(s) after a serving failure"
                    ))
                    .into());
                }
            }
            if stamp != &StoreStamp::read(path).map_err(StoreError::Io)? {
                return Err(CoreError::Store(
                    "the database changed during inspection".into(),
                ));
            }
            match fs::remove_file(marker) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                result => result.map_err(StoreError::Io)?,
            }
        }
        Ok(())
    };
    marker_check().map_err(|error| {
        let mut failure = StartupFailure::from_core(error, &context(), true);
        failure.marker_check = true;
        failure
    })
}

pub(crate) fn check_schema(path: &Path) -> Result<(), CoreError> {
    if path.try_exists().map_err(StoreError::Io)? {
        // Detect unreadable schemas before a writable open could checkpoint
        // the WAL. The live open still checks the schema-version record in both files.
        let conn = readonly::open_immutable(path)?;
        let outcome = CHAIN.check(&conn, NAMESPACE)?;
        if !outcome.can_serve() {
            return Err(CoreError::newer_store(outcome));
        }
    }
    Ok(())
}
