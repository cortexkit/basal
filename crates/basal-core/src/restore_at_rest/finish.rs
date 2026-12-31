use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use rusqlite::Transaction;
use serde_json::Value;

use crate::{
    CoreError, Result, Store,
    agent_move::restored_use::mark_flow_used_in_tx,
    catalog_consumer::held::release::ReleaseEvidence,
    clock,
    replacement::{consume_replacement_veto, veto_for_run},
    residence_epoch,
    store::sqlite_integer,
};

use super::{
    ReleaseChoice,
    binding::{self, Evidence, LocalInitialization},
    catalog::Marker,
    customs, detach, event_floor, home_wait, moved,
    programs::{ProgramExclusions, ReleaseResult},
    queues, rearm, retire_requests,
    review::{self, CatalogEpoch, Finding, Recompute},
    stopped, validate_serving,
};

mod local_catalog;
mod retire_catalog;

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
#[derive(PartialEq, Eq)]
pub enum FinishOutcome {
    /// The submitted decision no longer matches the restore evidence.
    Changed,
    /// The decision was recorded. No-review releases have no receipt.
    Recorded { receipt: Option<Value> },
    /// The same decision was already recorded. No-review releases have no receipt.
    Repeat { receipt: Option<Value> },
}

impl fmt::Debug for FinishOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Changed => f.write_str("Changed"),
            Self::Recorded { .. } => f.debug_struct("Recorded").finish_non_exhaustive(),
            Self::Repeat { .. } => f.debug_struct("Repeat").finish_non_exhaustive(),
        }
    }
}

/// Records a restore decision without lifting the current handle's hold.
///
/// For a held run, the caller must first confirm that the service completed
/// that restore and no restore is active. For a reviewed decision, the caller
/// must authenticate the operator and supply the review's findings from outside
/// the writer.
pub fn finish(store: &Store, run: &str, decision: FinishDecision<'_>) -> Result<FinishOutcome> {
    store.write(|tx| {
        let epoch = CatalogEpoch::capture(store);
        let binding = match binding::load_binding(tx)? {
            Evidence::Released(record) => return Ok(record.repeat_finish(run, decision)),
            Evidence::Held(binding) if binding.summary.run_id == run => binding,
            _ => return Ok(FinishOutcome::Changed),
        };
        let LocalInitialization::Initialized { store_id, .. } = &binding.initialization else {
            return Err(CoreError::Invalid(
                "finishing a restore requires an initialized hold".into(),
            ));
        };
        validate_serving(tx, &binding)?;
        let marker = Marker::load_held(tx, &binding)?;
        marker.validate_negative_sets()?;
        let evidence = ReleaseEvidence::read(tx, &marker)?;

        let summary = &binding.summary;
        let empty = summary.held_flow_ids.is_empty();
        let (result, review) = match decision {
            FinishDecision::NoReview if empty => {
                veto_for_run(tx, &summary.run_id)?;
                (ReleaseResult::no_review(summary)?, None)
            }
            FinishDecision::Reviewed {
                review_id,
                choice,
                findings,
            } if !empty => {
                let Recompute::Current(review) =
                    review::recompute_with_evidence(tx, epoch, review_id, findings, evidence)?
                else {
                    return Ok(FinishOutcome::Changed);
                };
                (
                    ReleaseResult::reviewed(summary, review_id, choice)?,
                    Some(review),
                )
            }
            _ => return Ok(FinishOutcome::Changed),
        };

        let confirmed = if epoch.allows_confirmation() {
            evidence.confirmed_installs(tx)?
        } else {
            Vec::new()
        };
        if !epoch.unchanged() {
            return Ok(FinishOutcome::Changed);
        }

        // A stale review may record that a reminder became due, but cannot create
        // waits. A current review confirms each eligible Fonso's location even
        // when the person chooses to keep all automations off.
        let proven = review
            .as_ref()
            .map(review::Review::would_resume)
            .cloned()
            .unwrap_or_default();
        home_wait::record_in_tx(tx, run, &proven)?;

        let now = clock::write_time()
            .ok_or_else(|| CoreError::Store("finishing a restore requires a store write".into()))?;
        stopped::hold_automatic_pauses(tx, now)?;
        retire_requests::retire(tx, &binding)?;
        moved::retire(tx)?;
        customs::finish(tx, summary.replacement_checks_pending, review.as_ref())?;

        let selected = match result {
            ReleaseResult::Reviewed {
                choice: ReleaseChoice::SwitchBackOn,
                ..
            } => proven,
            _ => BTreeSet::new(),
        };
        let empty_pins = BTreeMap::new();
        let catalog_pins = review
            .as_ref()
            .map_or(&empty_pins, |review| &review.catalog_pins);

        detach::finish(tx, &selected, now)?;
        retire_catalog::apply(tx, &marker, &selected, now)?;
        local_catalog::assign(tx, &marker, &confirmed)?;
        marker.save_released(tx)?;
        queues::retire(tx, &binding)?;
        event_floor::record(tx, now)?;
        local_catalog::check_selected(tx, &selected, catalog_pins)?;
        rearm::apply(tx, &binding, &selected, review.as_ref())?;
        if consume_replacement_veto(tx, &summary.run_id, now)? && !selected.is_empty() {
            return Err(CoreError::Corrupt(
                "replacement veto conflicts with selected restored flows".into(),
            ));
        }
        for flow in &selected {
            mark_flow_used_in_tx(tx, flow)?;
        }
        check_copied_revokes(tx, summary.old_rows_through.outbox)?;

        let record = ProgramExclusions::load(tx)?
            .ok_or_else(|| CoreError::Corrupt("missing restore program exclusions".into()))?;
        record.check_held(summary, Some(store_id))?;
        record.save_release(tx, store_id, result)?;
        // The backup's residence confirmations do not describe this computer.
        residence_epoch::delete_all(tx)?;
        binding::remove_held_markers(tx)?;
        // Check the persisted decision and read its receipt before the write can commit.
        if let Evidence::Released(record) = binding::load_binding(tx)?
            && let FinishOutcome::Repeat { receipt } = record.repeat_finish(run, decision)
        {
            Ok(FinishOutcome::Recorded { receipt })
        } else {
            Err(CoreError::Corrupt(
                "restore release was not recorded".into(),
            ))
        }
    })
}

pub(super) fn refuse_selected(selected: &BTreeSet<String>, flow: &str) -> Result<()> {
    if selected.contains(flow) {
        return Err(CoreError::Corrupt(format!(
            "selected Catalog flow {flow} cannot be rearmed"
        )));
    }
    Ok(())
}

fn check_copied_revokes(tx: &Transaction<'_>, outbox_floor: u64) -> Result<()> {
    // Match the revoke sender's pending predicate without its retry window.
    // Backoff cannot make a request from the source safe on this store.
    let pending: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM outbox
         WHERE seq <= ?1 AND kind='secret.revoke_flow_grants'
           AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL)",
        [sqlite_integer(outbox_floor)?],
        |row| row.get(0),
    )?;
    if pending {
        return Err(CoreError::Corrupt(
            "pending copied grant revocations prevent restore release".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
