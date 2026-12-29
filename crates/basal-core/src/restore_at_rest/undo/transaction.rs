use super::{UndoEffects, UndoEffectsDigest};
use crate::{CoreError, Result};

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

// The exchange id comes from the handoff, not from the effects. The writer
// checks existing receipts by both exchange id and (run id, restored time).
#[cfg_attr(not(test), expect(dead_code, reason = "No Undo writer yet"))]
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
