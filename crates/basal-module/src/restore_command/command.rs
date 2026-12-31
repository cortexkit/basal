use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use basal_core::restore_at_rest::{Counts, Summary};
use cortexkit_restore::answer::{Answer, AnswerResult, CountRow, HereNow, codes};
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_store_types::module_store_path;

use super::handoff::verify_handoff;
use super::inventory::{InventoryScratch, lock_here, read_local_inventory};
use super::run::{CheckedStep, LockedStep, current_step};
use super::stage::{preflight, stage_restore_with_progress};
use super::swap::disk::{Observe, ReportProgress};
use super::swap::scratch::{PlaceStage, clean_abandoned};
use super::{RestoreError, RestoreErrorKind, swap};

/// Reads or places a restore while Automations is stopped. Placement requires
/// a confirmed service run; this command does not do manual replacement or undo.
pub async fn check_or_place(call: &Call) -> Answer {
    check_or_place_with(
        call,
        || PathBuf::from(module_store_path("basal")),
        current_step,
    )
    .await
}

/// Puts the earlier data back and carries over effects from the replacement before returning.
pub async fn undo(call: &Call) -> Answer {
    undo_with(call, &current_step, now_ms, &mut swap::disk::unobserved).await
}

/// Runs the restore command, calling `worked` after each completed step.
/// The caller controls how often progress is written to the command output.
pub async fn with_progress(call: &Call, worked: impl FnMut()) -> Answer {
    let mut observer = ReportProgress(worked);
    if call.is_undo() {
        undo_with(call, &current_step, now_ms, &mut observer).await
    } else {
        execute(
            call,
            || PathBuf::from(module_store_path("basal")),
            &current_step,
            &mut observer,
        )
        .await
        .unwrap_or_else(refusal)
    }
}

pub(super) async fn undo_with(
    call: &Call,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    now: impl FnOnce() -> Result<i64, RestoreError>,
    observer: &mut impl swap::disk::Observe,
) -> Answer {
    let locked = match LockedStep::acquire_with(call, read).await {
        Ok(locked) => locked,
        Err(error) => return error.undo_refusal(),
    };
    clean_locked_scratch(&locked);
    match swap::undo_observed(&locked, call, read, now, observer).await {
        Ok(swap::UndoOutcome::Nothing) => {
            Answer::new(AnswerResult::Nothing, "There was nothing to undo.")
        }
        Ok(swap::UndoOutcome::Undone) => Answer::new(
            AnswerResult::Undone,
            "Automations has its earlier data again. Undo did not reverse any actions taken since the restore. Check what ran before repeating a request.",
        ),
        Err(error) => error.undo_refusal(),
    }
}

pub(super) async fn check_or_place_with(
    call: &Call,
    store_path: impl FnOnce() -> PathBuf,
    read: impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
) -> Answer {
    execute(call, store_path, &read, &mut swap::disk::unobserved)
        .await
        .unwrap_or_else(refusal)
}

async fn execute(
    call: &Call,
    store_path: impl FnOnce() -> PathBuf,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl Observe,
) -> Result<Answer, RestoreError> {
    match (call.run.as_deref(), &call.kind) {
        (None, CallKind::Here) => {
            let store = store_path();
            let lock = lock_here(&store)?;
            let data = lock.canonical_folder();
            clean_abandoned(&lock, &[]);
            let scratch = InventoryScratch::create(data, [])?;
            let here =
                read_local_inventory(data, None, None, now_ms()?, scratch.path(), |_| Ok(()))?;
            observer.worked();
            Ok(here_answer(here))
        }
        (Some(_), CallKind::Here) => {
            let locked = LockedStep::acquire_with(call, read).await?;
            clean_locked_scratch(&locked);
            let answer = read_here(&locked, now_ms()?)?;
            observer.worked();
            Ok(answer)
        }
        (Some(_), CallKind::Check { .. }) => {
            let locked = LockedStep::acquire_with(call, read).await?;
            clean_locked_scratch(&locked);
            check(
                &locked,
                now_ms()?,
                locked.recheck_with(call, read),
                observer,
            )
            .await
        }
        (Some(_), CallKind::TakeOver { replace: false, .. }) => {
            let locked = LockedStep::acquire_with(call, read).await?;
            clean_locked_scratch(&locked);
            place(&locked, call, now_ms()?, read, observer).await
        }
        _ => Err(run_unknown()),
    }
}

fn read_here(locked: &LockedStep, now: i64) -> Result<Answer, RestoreError> {
    let scratch = inventory_scratch(locked, None)?;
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
    observer: &mut impl Observe,
) -> Result<Answer, RestoreError> {
    let handoff = verify_handoff(locked.checked_step().clone())?;
    observer.worked();
    let store = handoff.store();
    preflight(&store.folder().join(store.file_name()))?;
    observer.worked();
    let here_now = {
        let scratch = inventory_scratch(locked, None)?;
        locked.local_inventory(now, scratch.path())?
    };
    observer.worked();

    recheck.await?;
    let mut answer = Answer::new(AnswerResult::WouldPlace, "Checked the automation copy.");
    answer.here_now = here_now;
    // The verified file lengths are a space lower bound, not a forecast of the restored rows.
    answer.needs_bytes = Some(handoff.required_scratch_bytes());
    Ok(answer)
}

async fn place(
    locked: &LockedStep,
    call: &Call,
    now: i64,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
    observer: &mut impl Observe,
) -> Result<Answer, RestoreError> {
    let step = locked.checked_step();
    let undo = step.undo_folder().ok_or_else(run_unknown)?;
    let handoff = verify_handoff(step.clone())?;
    observer.worked();
    let stage = PlaceStage {
        path: swap::reserve_stage(locked, call)?,
        undo,
    };
    let scratch = inventory_scratch(locked, Some(&stage.path))?;
    let staged =
        stage_restore_with_progress(locked, handoff, now, &stage.path, || observer.worked())?;
    let counts =
        swap::place_observed(locked, call, &staged, scratch.path(), read, observer).await?;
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
    locked: &LockedStep,
    stage: Option<&Path>,
) -> Result<InventoryScratch, RestoreError> {
    let step = locked.checked_step();
    InventoryScratch::create(
        locked.restore_lock().canonical_folder(),
        [step.handoff_folder(), step.undo_folder(), stage]
            .into_iter()
            .flatten(),
    )
}

fn clean_locked_scratch(locked: &LockedStep) {
    let step = locked.checked_step();
    let protected: Vec<_> = [step.handoff_folder(), step.undo_folder()]
        .into_iter()
        .flatten()
        .collect();
    clean_abandoned(locked.restore_lock(), &protected);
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
