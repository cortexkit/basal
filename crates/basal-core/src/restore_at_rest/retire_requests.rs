use rusqlite::Transaction;

use super::binding::{self, Evidence, LocalInitialization};
use crate::{CoreError, clock};

mod catalog;
mod closed_runs;
mod decisions;
mod installs;

/// Retire copied requests in the caller's store write without ending the hold.
pub(super) fn retire(tx: &Transaction<'_>, binding: &binding::Binding) -> crate::Result<()> {
    let now = clock::write_time().ok_or_else(|| {
        CoreError::Invalid("restore request retirement requires a store write".into())
    })?;
    let Evidence::Held(current) = binding::load_binding(tx)? else {
        return Err(CoreError::Invalid(
            "restore request retirement requires a held store".into(),
        ));
    };
    // Loading the binding checks the initialized id against the stored id.
    if !matches!(
        current.initialization,
        LocalInitialization::Initialized { .. }
    ) {
        return Err(CoreError::Invalid(
            "restore request retirement requires an initialized hold".into(),
        ));
    }
    if !current.initialization.same_marker(&binding.initialization) {
        return Err(CoreError::Invalid(
            "restore request retirement binding does not match".into(),
        ));
    }
    let live: bool = tx.query_row("SELECT EXISTS (SELECT 1 FROM live_runs)", [], |row| {
        row.get(0)
    })?;
    if live {
        return Err(CoreError::Corrupt(
            "live flow runs remain in the restored store".into(),
        ));
    }
    closed_runs::retire(tx, now)?;
    decisions::retire(tx, now)?;
    installs::retire(tx, now, binding.summary.replacement_checks_pending)?;
    catalog::mark_retired_attempts(tx)
}

#[cfg(test)]
mod closed_runs_tests;
#[cfg(test)]
mod decisions_tests;
#[cfg(test)]
mod installs_tests;
