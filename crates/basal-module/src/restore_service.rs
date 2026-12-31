use std::{
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use basal_core::{
    Store,
    restore_at_rest::{PendingTask, confirm_pending_task, pending_tasks},
};
use cortexkit_restore::run::{RestoreRunReply, RunState};
use subc_client_rs::ModuleHandle;
use tokio::{sync::oneshot, task::spawn_blocking};

use crate::module::Module;

mod no_review;

const CAPABILITY: &str = "restore-run/v1";

type Job = (oneshot::Sender<()>, tokio::task::JoinHandle<()>);

#[derive(Default)]
struct Jobs {
    closed: bool,
    startup: Option<Job>,
    restart: Option<Job>,
}

#[derive(Clone)]
pub(crate) struct Connection {
    handle: ModuleHandle,
    runtime: tokio::runtime::Handle,
    jobs: Arc<Mutex<Jobs>>,
}

impl Connection {
    pub(crate) fn new(handle: &ModuleHandle) -> Self {
        Self {
            handle: handle.clone(),
            runtime: tokio::runtime::Handle::current(),
            jobs: Default::default(),
        }
    }

    pub(crate) fn handle(&self) -> &ModuleHandle {
        &self.handle
    }

    // The handler starts at most one job while it owns the transition to Ready.
    pub(crate) fn start(&self, store: Weak<Store>) {
        self.start_job(|stopped| acknowledge(self.handle.clone(), store, stopped));
    }

    pub(crate) fn start_no_review(&self, module: Weak<Module>) {
        if self.handle.daemon_supports(CAPABILITY) {
            self.start_job(|stopped| no_review::run(self.handle.clone(), module, stopped));
        }
    }

    fn start_job<F>(&self, job: impl FnOnce(oneshot::Receiver<()>) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut jobs = basal_proto::util::lock(&self.jobs);
        if jobs.closed || jobs.startup.is_some() {
            return;
        }
        let (stop, stopped) = oneshot::channel();
        let task = self.runtime.spawn(job(stopped));
        jobs.startup = Some((stop, task));
    }

    /// Once the choice commits, the connection owns the restart, not the
    /// receipt request. The caller can still wait for the first attempt.
    pub(crate) fn start_restart(&self) -> oneshot::Receiver<()> {
        let (first, attempted) = oneshot::channel();
        let mut jobs = basal_proto::util::lock(&self.jobs);
        if !jobs.closed && jobs.restart.is_none() {
            let (stop, mut stopped) = oneshot::channel();
            let handle = self.handle.clone();
            let task = self.runtime.spawn(async move {
                restart_until_scheduled(&handle, &mut stopped, Some(first)).await;
            });
            jobs.restart = Some((stop, task));
        }
        attempted
    }

    /// Cancel service waits, but join any local store operation before shutdown.
    pub(crate) async fn stop(&self) {
        let running = {
            let mut jobs = basal_proto::util::lock(&self.jobs);
            jobs.closed = true;
            [jobs.startup.take(), jobs.restart.take()]
        };
        let tasks = running.map(|job| {
            job.map(|(stop, task)| {
                let _ = stop.send(());
                task
            })
        });
        for task in tasks.into_iter().flatten() {
            task.await.expect("restore service task panicked");
        }
    }
}

async fn restart_until_scheduled(
    handle: &ModuleHandle,
    stopped: &mut oneshot::Receiver<()>,
    mut first: Option<oneshot::Sender<()>>,
) {
    let mut delay = Duration::from_secs(1);
    loop {
        let scheduled = tokio::select! {
            biased;
            _ = &mut *stopped => return,
            result = request_restart(handle) => result.is_ok(),
        };
        if let Some(first) = first.take() {
            let _ = first.send(());
        }
        if scheduled {
            return;
        }
        tokio::select! {
            biased;
            _ = &mut *stopped => return,
            _ = tokio::time::sleep(delay) => {},
        }
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}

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
async fn acknowledge(handle: ModuleHandle, store: Weak<Store>, stopped: oneshot::Receiver<()>) {
    if handle.daemon_supports(CAPABILITY)
        && acknowledge_pending(&handle, &store, stopped).await.is_err()
    {
        tracing::warn!(target: "restore_service", "stopped restore acknowledgement after a local storage failure");
    }
}

struct LocalFailure;

async fn acknowledge_pending(
    handle: &ModuleHandle,
    store: &Weak<Store>,
    mut stopped: oneshot::Receiver<()>,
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
            let answer = tokio::select! {
                biased;
                _ = &mut stopped => return Ok(()),
                answer = mark_done(handle, task.run(), task.code()) => answer,
            };
            if answer.is_err() {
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
        tokio::select! {
            _ = &mut stopped => return Ok(()),
            _ = tokio::time::sleep(delay) => {}
        }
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
pub(crate) mod tests;
