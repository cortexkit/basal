use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use basal_core::restore_at_rest::{Counts, Summary};
use cortexkit_restore::answer::{Answer, AnswerResult, CountRow, HereNow, codes};
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_store_types::module_store_path;

use super::handoff::verify_handoff;
use super::inventory::InventoryScratch;
use super::run::{CheckedStep, LockedStep};
use super::stage::{preflight, stage_restore};
use super::{RestoreError, RestoreErrorKind, here_before_plan, swap};

/// Reads or places a restore while Automations is stopped. Placement requires
/// a confirmed service run; this command does not do manual replacement or undo.
pub async fn check_or_place(call: &Call) -> Answer {
    execute(call).await.unwrap_or_else(refusal)
}

async fn execute(call: &Call) -> Result<Answer, RestoreError> {
    match (call.run.as_deref(), &call.kind) {
        (None, CallKind::Here) => {
            let store = PathBuf::from(module_store_path("basal"));
            let data = store.parent().ok_or_else(here_unreadable)?;
            let scratch = InventoryScratch::create(data, [])?;
            Ok(here_answer(here_before_plan(
                call,
                now_ms()?,
                scratch.path(),
            )?))
        }
        (Some(_), CallKind::Here) => {
            let locked = LockedStep::acquire(call).await?;
            read_here(&locked, now_ms()?)
        }
        (Some(_), CallKind::Check { .. }) => {
            let locked = LockedStep::acquire(call).await?;
            check(&locked, now_ms()?, locked.recheck(call)).await
        }
        (Some(_), CallKind::TakeOver { replace: false, .. }) => {
            let locked = LockedStep::acquire(call).await?;
            place(&locked, call, now_ms()?).await
        }
        _ => Err(run_unknown()),
    }
}

fn read_here(locked: &LockedStep, now: i64) -> Result<Answer, RestoreError> {
    let scratch = inventory_scratch(locked.checked_step(), None)?;
    Ok(here_answer(locked.local_inventory(now, scratch.path())?))
}

fn here_answer(here_now: Vec<HereNow>) -> Answer {
    let mut answer = Answer::new(AnswerResult::Nothing, "Read the local automation records.");
    answer.here_now = here_now;
    answer
}

async fn check(
    locked: &LockedStep,
    now: i64,
    recheck: impl Future<Output = Result<(), RestoreError>>,
) -> Result<Answer, RestoreError> {
    let handoff = verify_handoff(locked.checked_step().clone())?;
    let store = handoff.store();
    preflight(&store.folder().join(store.file_name()))?;
    let here_now = {
        let scratch = inventory_scratch(locked.checked_step(), None)?;
        locked.local_inventory(now, scratch.path())?
    };

    recheck.await?;
    let mut answer = Answer::new(AnswerResult::WouldPlace, "Checked the automation copy.");
    answer.here_now = here_now;
    // The verified file lengths are a space lower bound, not a forecast of the restored rows.
    answer.needs_bytes = Some(handoff.required_scratch_bytes());
    Ok(answer)
}

async fn place(locked: &LockedStep, call: &Call, now: i64) -> Result<Answer, RestoreError> {
    let step = locked.checked_step();
    let undo = step.undo_folder().ok_or_else(run_unknown)?;
    let handoff = verify_handoff(step.clone())?;
    let stage = swap::reserve_stage(locked, call)?;
    let scratch = inventory_scratch(step, Some(&stage))?;
    let staged = stage_restore(handoff, now, &stage)?;
    let counts = swap::place(locked, call, &staged, scratch.path()).await?;
    Ok(placed_answer(undo, &counts, staged.summary()))
}

fn placed_answer(undo: &Path, counts: &Counts, summary: &Summary) -> Answer {
    let mut answer = Answer::new(AnswerResult::Placed, "Placed the automation copy.");
    answer.undo = Some(undo.to_owned());
    let restored = counts.flows_held + counts.flows_still_held + counts.flows_already_paused;
    answer.comes_back = vec![CountRow::new("automations", restored as u64)];
    if !summary.held_flow_ids.is_empty() {
        answer.todo = summary.todo();
    }
    answer
}

fn inventory_scratch(
    step: &CheckedStep,
    stage: Option<&Path>,
) -> Result<InventoryScratch, RestoreError> {
    InventoryScratch::create(
        step.data_folder(),
        [step.handoff_folder(), step.undo_folder(), stage]
            .into_iter()
            .flatten(),
    )
}

fn refusal(error: RestoreError) -> Answer {
    if error.kind() == RestoreErrorKind::RunUnknown {
        return Answer::refused(
            codes::RUN_UNKNOWN,
            "The restore service did not confirm this step.",
        );
    }
    error.refusal()
}

fn now_ms() -> Result<i64, RestoreError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(here_unreadable)
}

fn run_unknown() -> RestoreError {
    RestoreError::new(RestoreErrorKind::RunUnknown)
}

fn here_unreadable() -> RestoreError {
    RestoreError::new(RestoreErrorKind::HereUnreadable)
}

#[cfg(test)]
#[path = "command_tests.rs"]
mod tests;
