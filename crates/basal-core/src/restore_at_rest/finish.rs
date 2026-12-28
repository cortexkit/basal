use serde_json::Value;

use super::{ReleaseChoice, review::Finding};

/// A decision for a stored restore run.
pub enum FinishDecision<'a> {
    /// The backup had no enabled flows to review.
    NoReview,
    /// An authenticated operator's choice, with findings gathered before the write.
    Reviewed {
        review_id: &'a str,
        choice: ReleaseChoice,
        findings: &'a [Finding],
    },
}

/// The durable result of submitting a restore decision.
#[derive(Debug, PartialEq, Eq)]
pub enum FinishOutcome {
    /// The submitted decision no longer matches the restore evidence.
    Changed,
    /// The decision was recorded. No-review releases have no receipt.
    Recorded { receipt: Option<Value> },
    /// The same decision was already recorded. No-review releases have no receipt.
    Repeat { receipt: Option<Value> },
}

#[cfg(test)]
mod tests;
