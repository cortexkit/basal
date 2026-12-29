/// Undo accepts only nonnegative times representable by the scheduler.
/// The clock may have gone back between placement and Undo.
pub(super) fn validate_times(restored_at_ms: i64, undone_at_ms: i64) -> Result<(), &'static str> {
    for millis in [restored_at_ms, undone_at_ms] {
        if millis < 0 || jiff::Timestamp::from_millisecond(millis).is_err() {
            return Err("Undo time is negative or outside the scheduler's range");
        }
    }
    Ok(())
}

/// Applies the timer part of a validated exchange after its receipt is inserted.
/// If the restored store never did work, the original keeps all its timer fires.
#[cfg(test)]
pub(super) fn apply_in_tx(
    tx: &rusqlite::Transaction<'_>,
    exchange_id: &str,
    effects: &super::UndoEffects,
) -> crate::Result<()> {
    if effects.replacement_use() == super::ReplacementUse::Unused {
        return Ok(());
    }
    let restored = effects.restored_at_ms();
    let cutoff = effects.undone_at_ms();
    crate::schedule::skips::apply_undo(
        tx,
        exchange_id,
        (restored <= cutoff).then_some(restored),
        cutoff,
    )
}

#[cfg(test)]
mod tests;
