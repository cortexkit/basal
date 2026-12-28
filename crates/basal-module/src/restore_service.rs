use cortexkit_restore::run::{RestoreRunReply, RunState};
use subc_client_rs::ModuleHandle;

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
