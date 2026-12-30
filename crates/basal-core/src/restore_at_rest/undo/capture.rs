use rusqlite::{Connection, Transaction, TransactionBehavior};

use super::{
    CapturedUndoEffects, ReplacementUse, Requests, UndoEffects, timing, tracking, use_mark,
};
use crate::exchanged_requests;
use crate::restore_at_rest::{binding::Evidence, load_binding};
use crate::{CoreError, Result};

/// Reads Undo evidence from the stopped outgoing store. Uses the caller's
/// snapshot if a transaction is open, otherwise opens a deferred read snapshot.
/// A failed capture is not proof that the replacement never started.
pub fn capture(
    conn: &Connection,
    run_id: &str,
    restored_at_ms: i64,
    undone_at_ms: i64,
) -> Result<CapturedUndoEffects> {
    if run_id.is_empty() {
        return Err(CoreError::Invalid("Undo run id is empty".into()));
    }
    timing::validate_times(restored_at_ms, undone_at_ms)
        .map_err(|reason| CoreError::Invalid(reason.into()))?;
    let tx = if conn.is_autocommit() {
        Some(Transaction::new_unchecked(
            conn,
            TransactionBehavior::Deferred,
        )?)
    } else {
        None
    };
    let snapshot = tx.as_deref().unwrap_or(conn);
    crate::schema::check_restored_customs_layout(snapshot)?;
    match load_binding(snapshot)? {
        Evidence::Pristine => {
            return Err(CoreError::Invalid(
                "Undo outgoing store has no restore binding".into(),
            ));
        }
        Evidence::Held(held)
            if held.summary.run_id != run_id || held.summary.restored_at_ms != restored_at_ms =>
        {
            return Err(CoreError::Invalid(
                "Undo does not match the held restore".into(),
            ));
        }
        Evidence::Released(released) if released.run_id != run_id => {
            return Err(CoreError::Invalid(
                "Undo does not match the released restore".into(),
            ));
        }
        Evidence::Held(_) | Evidence::Released(_) => {}
    }
    let removals = tracking::capture_records(snapshot, run_id, restored_at_ms)?;
    let replacement_use = match use_mark::read_unused(snapshot)? {
        Some((run, time)) if run == run_id && time == restored_at_ms => ReplacementUse::Unused,
        _ => ReplacementUse::Used,
    };
    let requests = exchanged_requests::capture(
        snapshot,
        i64::from(crate::schema::program_version()),
        undone_at_ms,
        (replacement_use == ReplacementUse::Used).then_some(restored_at_ms),
    )?;
    let effects = UndoEffects::from_parts(
        run_id.into(),
        restored_at_ms,
        undone_at_ms,
        replacement_use,
        removals,
        Requests::from_set(requests, undone_at_ms)?,
    )
    .map_err(tracking::permission_evidence)?;
    if let Some(tx) = tx {
        tx.commit()?;
    }
    Ok(CapturedUndoEffects {
        digest: effects.digest(),
        effects,
    })
}
