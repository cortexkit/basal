use super::UndoEffectsDigest;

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
