use std::fmt;

use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde::{Deserialize, de::IntoDeserializer};
use serde_json::{Value, json};

use crate::{
    Result,
    restore_at_rest::{
        FinishDecision, FinishOutcome, Summary,
        binding::{self, Evidence},
    },
};

use super::{
    Disposition, PendingCause, ProgramExclusions, ReleaseChoice, ReleaseResult, record_error,
};

impl ProgramExclusions {
    pub(in crate::restore_at_rest) fn release_receipt(&self) -> Option<Value> {
        let Disposition::Released {
            result: ReleaseResult::Reviewed {
                review_id, choice, ..
            },
            ..
        } = &self.disposition
        else {
            return None;
        };
        Some(json!({
            "restore": null,
            "released": true,
            "run": self.run_id,
            "review_id": review_id,
            "choice": choice,
        }))
    }

    pub(in crate::restore_at_rest) fn repeat_finish(
        &self,
        run: &str,
        decision: FinishDecision<'_>,
    ) -> FinishOutcome {
        let Disposition::Released { result, .. } = &self.disposition else {
            return FinishOutcome::Changed;
        };
        if self.run_id != run {
            return FinishOutcome::Changed;
        }

        // Findings and remaining placement tasks are not part of a recorded decision.
        match (result, decision) {
            (
                ReleaseResult::Reviewed {
                    review_id, choice, ..
                },
                FinishDecision::Reviewed {
                    review_id: submitted_id,
                    choice: submitted_choice,
                    ..
                },
            ) if review_id == submitted_id && *choice == submitted_choice => {
                FinishOutcome::Repeat {
                    receipt: self.release_receipt(),
                }
            }
            (ReleaseResult::NoReviewNeeded { .. }, FinishDecision::NoReview) => {
                FinishOutcome::Repeat { receipt: None }
            }
            _ => FinishOutcome::Changed,
        }
    }

    pub(in crate::restore_at_rest) fn save_release(
        mut self,
        tx: &Transaction<'_>,
        store_id: &str,
        result: ReleaseResult,
    ) -> Result<()> {
        if self.disposition != Self::held(Some(store_id)) {
            return Err(record_error("does not match the initialized restore hold"));
        }
        result.validate()?;
        self.disposition = Disposition::Released {
            store_id: store_id.into(),
            result,
        };
        self.save(tx)
    }
}

impl ReleaseResult {
    pub(in crate::restore_at_rest) fn no_review(summary: &Summary) -> Result<Self> {
        Ok(Self::NoReviewNeeded {
            pending: placement_tasks(summary)?,
        })
    }

    pub(in crate::restore_at_rest) fn reviewed(
        summary: &Summary,
        review_id: &str,
        choice: ReleaseChoice,
    ) -> Result<Self> {
        if summary.held_flow_ids.is_empty() {
            return Err(record_error("reviewed release requires held flows"));
        }
        let result = Self::Reviewed {
            review_id: review_id.into(),
            choice,
            pending: placement_tasks(summary)?,
        };
        result.validate()?;
        Ok(result)
    }
}

fn placement_tasks(summary: &Summary) -> Result<Vec<PendingCause>> {
    // Only placement reported these tasks; reminders that become overdue
    // during review do not add tasks to the service's original list.
    let mut pending = summary
        .todo()
        .into_iter()
        .map(|cause| {
            PendingCause::deserialize(cause.code.into_deserializer())
                .map_err(|_: serde::de::value::Error| record_error("unknown placement task"))
        })
        .collect::<Result<Vec<_>>>()?;
    pending.sort_unstable();
    pending.dedup();
    Ok(pending)
}

/// A pending placement task read from a validated release receipt.
pub struct PendingTask {
    run: String,
    cause: PendingCause,
}

impl PendingTask {
    pub fn run(&self) -> &str {
        &self.run
    }

    pub fn code(&self) -> &'static str {
        match self.cause {
            PendingCause::AutomationsPaused => "restore_automations_paused",
            PendingCause::RemindersDue => "restore_reminders_due",
            PendingCause::RemindersUnfinished => "restore_reminders_unfinished",
        }
    }
}

impl fmt::Debug for PendingTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingTask").finish_non_exhaustive()
    }
}

/// Reads outstanding placement tasks from one validated SQLite snapshot.
pub fn pending_tasks(conn: &Connection) -> Result<Vec<PendingTask>> {
    let tx = if conn.is_autocommit() {
        Some(Transaction::new_unchecked(
            conn,
            TransactionBehavior::Deferred,
        )?)
    } else {
        None
    };
    let Evidence::Released(record) = binding::load_binding(tx.as_deref().unwrap_or(conn))? else {
        return Ok(Vec::new());
    };
    let Disposition::Released { result, .. } = record.disposition else {
        return Ok(Vec::new());
    };
    Ok(result
        .pending()
        .iter()
        .map(|&cause| PendingTask {
            run: record.run_id.clone(),
            cause,
        })
        .collect())
}

/// Call only after the service confirms this run and cause code.
/// Returns whether the task was still outstanding and was removed.
pub fn confirm_pending_task(tx: &Transaction<'_>, task: &PendingTask) -> Result<bool> {
    let Evidence::Released(mut record) = binding::load_binding(tx)? else {
        return Ok(false);
    };
    if record.run_id != task.run {
        return Ok(false);
    }
    let Disposition::Released { result, .. } = &mut record.disposition else {
        return Ok(false);
    };
    let pending = result.pending_mut();
    let Ok(index) = pending.binary_search(&task.cause) else {
        return Ok(false);
    };
    pending.remove(index);
    record.save(tx)?;
    Ok(true)
}
