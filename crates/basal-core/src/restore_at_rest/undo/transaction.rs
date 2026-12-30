use rusqlite::{Connection, OptionalExtension, params};

use super::{UndoEffects, UndoEffectsDigest, denial, timing, tracking::transfer};
use crate::{CoreError, Result, Store};

/// Binding and integrity inputs supplied independently of the decoded value.
/// The stopped caller obtains them from its validated handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplyInputs<'a> {
    pub exchange_id: &'a str,
    pub run_id: &'a str,
    pub restored_at_ms: i64,
    pub undone_at_ms: i64,
    pub effects_digest: UndoEffectsDigest,
}

/// Outcome of committing an exchange or replaying one already committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    AlreadyApplied,
}

/// Applies the effects to the migrated original store in one writer transaction.
/// Only the stopped restore caller may call this, before serving, automation
/// recovery or publication. Supply the exchange id, restore run and both times
/// in `inputs` from the validated file-layer handoff, not from `effects`. Before
/// applying, persist the serialized effects and separately persist the SHA-256
/// digest returned by [`super::capture()`] or [`UndoEffects::never_started`].
/// Do not derive the expected digest from the value being applied. A retry must
/// reuse the saved inputs and effects; an exact committed retry returns
/// [`ApplyOutcome::AlreadyApplied`] without changing the store.
pub fn apply(
    store: &Store,
    inputs: ApplyInputs<'_>,
    effects: &UndoEffects,
) -> Result<ApplyOutcome> {
    validate_handoff(inputs, effects)?;
    store.write(|tx| {
        if already_applied(tx, inputs)? {
            return Ok(ApplyOutcome::AlreadyApplied);
        }
        tx.execute(
            "INSERT INTO undo_exchanges(exchange_id,run_id,restored_at_ms,undone_at_ms,effects_digest)
             VALUES (?1,?2,?3,?4,?5)",
            params![
                inputs.exchange_id,
                inputs.run_id,
                inputs.restored_at_ms,
                inputs.undone_at_ms,
                inputs.effects_digest.as_slice(),
            ],
        )?;
        for (position, removal) in effects.removals().iter().enumerate() {
            let position = crate::store::sqlite_integer(position)?;
            denial::insert(tx, inputs.exchange_id, position, removal)?;
        }
        transfer::apply_in_tx(tx, inputs.exchange_id, effects)?;
        timing::apply_in_tx(tx, inputs.exchange_id, effects)?;
        effects.requests.apply_in_tx(tx)?;
        Ok(ApplyOutcome::Applied)
    })
}

/// Inspect a checked snapshot without applying effects to a candidate store.
/// A conflicting receipt is an error, just as it is for [`apply`].
pub fn exchange_applied(
    conn: &Connection,
    inputs: ApplyInputs<'_>,
    effects: &UndoEffects,
) -> Result<bool> {
    validate_handoff(inputs, effects)?;
    already_applied(conn, inputs)
}

fn already_applied(conn: &Connection, inputs: ApplyInputs<'_>) -> Result<bool> {
    let exact = conn
        .query_row(
            "SELECT run_id=?2 AND restored_at_ms=?3 AND undone_at_ms=?4 AND effects_digest=?5
             FROM undo_exchanges WHERE exchange_id=?1",
            params![
                inputs.exchange_id,
                inputs.run_id,
                inputs.restored_at_ms,
                inputs.undone_at_ms,
                inputs.effects_digest.as_slice(),
            ],
            |row| row.get::<_, bool>(0),
        )
        .optional()?;
    if let Some(exact) = exact {
        return if exact {
            Ok(true)
        } else {
            Err(CoreError::Invalid(
                "Undo exchange id was already applied with different inputs".into(),
            ))
        };
    }
    let restore_applied = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM undo_exchanges WHERE run_id=?1 AND restored_at_ms=?2)",
        params![inputs.run_id, inputs.restored_at_ms],
        |row| row.get::<_, bool>(0),
    )?;
    if restore_applied {
        return Err(CoreError::Invalid(
            "Undo was already applied for this restore under a different exchange id".into(),
        ));
    }
    Ok(false)
}

pub(super) fn validate_handoff(inputs: ApplyInputs<'_>, effects: &UndoEffects) -> Result<()> {
    if inputs.exchange_id.is_empty() {
        return Err(CoreError::Invalid("Undo exchange id is empty".into()));
    }
    if inputs.run_id != effects.run_id()
        || inputs.restored_at_ms != effects.restored_at_ms()
        || inputs.undone_at_ms != effects.undone_at_ms()
    {
        return Err(CoreError::Invalid(
            "Undo effects binding does not match the handoff".into(),
        ));
    }
    effects
        .validate()
        .map_err(|reason| CoreError::Invalid(reason.into()))?;
    if effects.digest() != inputs.effects_digest {
        return Err(CoreError::Invalid(
            "Undo effects digest does not match the handoff".into(),
        ));
    }
    Ok(())
}
