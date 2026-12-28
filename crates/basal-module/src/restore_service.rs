use std::{sync::Weak, time::Duration};

use basal_core::{
    Store,
    restore_at_rest::{PendingTask, confirm_pending_task, pending_tasks},
};
use cortexkit_restore::run::{RestoreRunReply, RunState};
use subc_client_rs::ModuleHandle;
use tokio::task::spawn_blocking;

const CAPABILITY: &str = "restore-run/v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unavailable;

/// Checks the run before the caller lifts the local pause on restored Automations.
/// The caller must take `stored_run` from the validated pause record, not from a request.
pub(crate) async fn check_finished(
    handle: &ModuleHandle,
    stored_run: &str,
) -> Result<(), Unavailable> {
    if stored_run.is_empty() || !handle.daemon_supports(CAPABILITY) {
        return Err(Unavailable);
    }

    match handle.restore_run(stored_run).await {
        Ok(value) => {
            let reply = RestoreRunReply::from_value(value).map_err(|_| Unavailable)?;
            if reply.state != RunState::Finished || reply.run != stored_run {
                return Err(Unavailable);
            }
        }
        Err(error) if error.code() == Some("run_unknown") => {}
        Err(_) => return Err(Unavailable),
    }

    // Even when the stored run is finished or gone, a different restore may
    // still be active. Check for that only after looking up the stored run.
    match handle.restore_active().await {
        Ok(None) => Ok(()),
        _ => Err(Unavailable),
    }
}

/// Acknowledges one still-pending cause from the stored restore receipt.
/// The caller must commit lifting the local pause before calling this.
pub(crate) async fn mark_done(
    handle: &ModuleHandle,
    stored_run: &str,
    code: &str,
) -> Result<(), Unavailable> {
    if stored_run.is_empty()
        || !handle.daemon_supports(CAPABILITY)
        || !matches!(
            code,
            "restore_automations_paused" | "restore_reminders_due" | "restore_reminders_unfinished"
        )
    {
        return Err(Unavailable);
    }

    // The service reports false when the exact task is already gone.
    handle
        .restore_own_todo(stored_run, code, true)
        .await
        .map(|_| ())
        .map_err(|_| Unavailable)
}

/// Acknowledges outstanding placement tasks once per registration of a released store.
/// The registration owner cancels this on shutdown.
pub(crate) async fn acknowledge(handle: ModuleHandle, store: Weak<Store>) {
    if handle.daemon_supports(CAPABILITY) && acknowledge_pending(&handle, &store).await.is_err() {
        tracing::warn!(target: "restore_service", "stopped restore acknowledgement after a local storage failure");
    }
}

struct LocalFailure;

async fn acknowledge_pending(
    handle: &ModuleHandle,
    store: &Weak<Store>,
) -> Result<(), LocalFailure> {
    let mut delay = Duration::from_secs(1);
    while store.strong_count() != 0 {
        let weak = store.clone();
        let tasks = spawn_blocking(move || match weak.upgrade() {
            Some(store) => store.read(pending_tasks),
            None => Ok(Vec::new()),
        })
        .await
        .map_err(|_| LocalFailure)?
        .map_err(|_| LocalFailure)?;

        let mut retry = false;
        for task in tasks {
            if store.strong_count() == 0 {
                return Ok(());
            }
            if mark_done(handle, task.run(), task.code()).await.is_err() {
                retry = true;
                continue;
            }
            let weak = store.clone();
            match spawn_blocking(move || confirm(&weak, &task))
                .await
                .map_err(|_| LocalFailure)?
            {
                Confirmation::Settled => {}
                Confirmation::Uncertain => retry = true,
                Confirmation::StoreGone => return Ok(()),
                Confirmation::Failed => return Err(LocalFailure),
            }
        }

        if !retry || store.strong_count() == 0 {
            break;
        }
        // Reread the receipt after backoff instead of resending the old snapshot.
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(60));
    }
    Ok(())
}

enum Confirmation {
    Settled,
    Uncertain,
    StoreGone,
    Failed,
}

fn confirm(store: &Weak<Store>, task: &PendingTask) -> Confirmation {
    let Some(store) = store.upgrade() else {
        return Confirmation::StoreGone;
    };
    let mut completed = false;
    let result = store.write(|tx| {
        confirm_pending_task(tx, task)?;
        completed = true;
        Ok(())
    });
    match result {
        Ok(()) => Confirmation::Settled,
        // A failure after the closure succeeded does not tell us whether the write committed.
        Err(_) if completed => Confirmation::Uncertain,
        Err(_) => Confirmation::Failed,
    }
}

pub(crate) async fn request_restart(handle: &ModuleHandle) -> Result<(), Unavailable> {
    if !handle.daemon_supports(CAPABILITY) {
        return Err(Unavailable);
    }

    match handle.restart_self("restore_released").await {
        Ok(true) => Ok(()),
        _ => Err(Unavailable),
    }
}

#[cfg(test)]
mod tests;
