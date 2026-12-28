use rusqlite::Transaction;

use super::binding::{self, Evidence, InitializationState};
use crate::{CoreError, clock};

mod closed_runs;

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
        current.initialization.state,
        InitializationState::Initialized { .. }
    ) {
        return Err(CoreError::Invalid(
            "restore request retirement requires an initialized hold".into(),
        ));
    }
    let expected = serde_json::to_value(&binding.initialization);
    let actual = serde_json::to_value(&current.initialization);
    let (Ok(expected), Ok(actual)) = (expected, actual) else {
        return Err(CoreError::Store(
            "cannot encode restore binding identity".into(),
        ));
    };
    if expected["run_id"] != actual["run_id"]
        || expected["marker_digest"] != actual["marker_digest"]
    {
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
    Ok(())
}

#[cfg(test)]
mod closed_runs_tests;
