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
