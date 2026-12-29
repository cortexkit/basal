use std::{sync::Weak, time::Duration};

use basal_core::{
    CoreError,
    restore_at_rest::{FinishDecision, FinishOutcome, review},
};
use subc_client_rs::ModuleHandle;
use tokio::{sync::oneshot, task::spawn_blocking};

use super::{LocalFailure, check_finished, request_restart};
use crate::module::Module;

pub(super) async fn run(
    handle: ModuleHandle,
    module: Weak<Module>,
    stopped: oneshot::Receiver<()>,
) {
    if finish_empty(&handle, module, stopped).await.is_err() {
        tracing::warn!(target: "restore_service", "stopped automatic restore release after a local storage failure");
    }
}

async fn finish_empty(
    handle: &ModuleHandle,
    module: Weak<Module>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<(), LocalFailure> {
    if stopping(&mut stopped) {
        return Ok(());
    }
    // The held run can only change across process starts. Finish still
    // revalidates the evidence in its transaction before recording a decision.
    let weak = module.clone();
    let Some(run) = spawn_blocking(move || {
        let Some(module) = weak.upgrade() else {
            return Ok(None);
        };
        review::read_store(module.rt.store()).map(|snapshot| {
            snapshot
                .filter(|snapshot| snapshot.held_count() == 0)
                .map(|snapshot| snapshot.run_id().to_owned())
        })
    })
    .await
    .map_err(|_| LocalFailure)?
    .map_err(|_| LocalFailure)?
    else {
        return Ok(());
    };

    let mut delay = Duration::from_secs(1);
    while module.strong_count() != 0 {
        let finished = tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            result = check_finished(handle, &run) => result.is_ok(),
        };
        if finished {
            if stopping(&mut stopped) {
                return Ok(());
            }
            let weak = module.clone();
            let run = run.clone();
            let outcome = spawn_blocking(move || {
                weak.upgrade()
                    .map(|module| module.finish_restore(&run, FinishDecision::NoReview))
                    .transpose()
            })
            .await
            .map_err(|_| LocalFailure)?;
            match outcome {
                Ok(Some(FinishOutcome::Recorded { .. })) => {
                    // This process keeps its startup hold. If the restart does
                    // not happen, the next ordinary startup sees the decision.
                    tokio::select! {
                        biased;
                        _ = &mut stopped => {},
                        _ = request_restart(handle) => {},
                    }
                    return Ok(());
                }
                Ok(None | Some(FinishOutcome::Changed | FinishOutcome::Repeat { .. })) => {
                    return Ok(());
                }
                // The Catalog handoff was busy. Recheck the service before
                // another attempt; the previous idle answer may be stale.
                Err(CoreError::Unavailable(_)) => {}
                Err(_) => return Err(LocalFailure),
            }
        }

        tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            _ = tokio::time::sleep(delay) => {},
        }
        delay = (delay * 2).min(Duration::from_secs(60));
    }
    Ok(())
}

fn stopping(stopped: &mut oneshot::Receiver<()>) -> bool {
    !matches!(stopped.try_recv(), Err(oneshot::error::TryRecvError::Empty))
}
