use std::sync::{Arc, mpsc::SyncSender};
use std::time::{Duration, Instant};

use basal_core::{Runtime, restore_at_rest::HomeWaitRefresh};
use basal_host::{residence::Next, transport::Transport};
use tokio::{runtime::Handle, sync::watch};

use super::{Engine, RetryBackoff};

const PAGE_BUDGET: Duration = Duration::from_secs(2);
const MIN_PASS_INTERVAL: Duration = Duration::from_secs(1);
const BACKSTOP: Duration = Duration::from_secs(60);
pub(super) const WATCH_BACKOFF: RetryBackoff = RetryBackoff {
    next: Duration::from_secs(1),
    max: Duration::from_secs(60),
};

impl Engine {
    pub(crate) fn start_restored_homes(
        &self,
        transport: Arc<dyn Transport>,
        filer: Option<SyncSender<()>>,
        runtime: Handle,
    ) {
        if !self.inner.rt.store().opened_after_restore_release() {
            return;
        }
        let mut threads = basal_proto::util::lock(&self.inner.threads);
        if let Some(threads) = threads.as_mut() {
            threads.push(
                self.spawn_task(move |engine| {
                    let result = retry(
                        &engine.inner.rt,
                        transport.as_ref(),
                        filer.as_ref(),
                        engine.inner.identity_stop.subscribe(),
                        Instant::now,
                        |stop, delay| runtime.block_on(wait_for_stop(stop, delay)),
                    );
                    if let Err(error) = result
                        && !engine.stopping()
                    {
                        engine.fail(error);
                    }
                })
                .0,
            );
        }
    }
}

async fn wait_for_stop(stop: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        biased;
        _ = stop.wait_for(|&stopped| stopped) => true,
        () = tokio::time::sleep(delay) => false,
    }
}

/// Returns whether a fresh pass will be needed later.
fn scan(
    rt: &Runtime,
    transport: &dyn Transport,
    filer: Option<&SyncSender<()>>,
    stop: &watch::Receiver<bool>,
) -> basal_core::Result<bool> {
    let mut position = None;
    while !*stop.borrow() {
        let HomeWaitRefresh::Page {
            cleared,
            next_position,
            remaining,
        } =
            rt.refresh_restored_homes(transport, Instant::now() + PAGE_BUDGET, position.as_ref())?
        else {
            break;
        };
        if cleared > 0
            && let Some(filer) = filer
        {
            let _ = filer.try_send(());
        }
        if !remaining {
            break;
        }
        position = next_position;
        if position.is_none() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn retry(
    rt: &Runtime,
    transport: &dyn Transport,
    filer: Option<&SyncSender<()>>,
    mut stop: watch::Receiver<bool>,
    now: impl Fn() -> Instant,
    sleep: impl Fn(&mut watch::Receiver<bool>, Duration) -> bool,
) -> basal_core::Result<()> {
    let mut stream = None;
    let mut opened_at = now();
    let mut backoff = WATCH_BACKOFF;
    'passes: while scan(rt, transport, filer, &stop)? && !*stop.borrow() {
        let scanned_at = now();
        if stream.is_none()
            && let Ok(opened) = transport.open_residence_watch()
        {
            opened_at = now();
            stream = Some(opened);
        }
        if let Some(subscription) = stream.as_mut() {
            let mut due = scanned_at + BACKSTOP;
            loop {
                if *stop.borrow() {
                    return Ok(());
                }
                if now() >= due {
                    continue 'passes;
                }
                // A resync (including the initial one) only schedules a read.
                // Until that read is due, more resyncs use the same deadline.
                match subscription.next(&mut stop, Some(due)) {
                    Ok(Next::Stop) => return Ok(()),
                    Ok(Next::Wake) => {}
                    Ok(Next::Deadline) => continue 'passes,
                    Ok(Next::Resync) => due = scanned_at + MIN_PASS_INTERVAL,
                    Err(_) => break,
                }
            }
            // A stream that immediately sends its initial resync and dies
            // must still increase the retry delay.
            if now().duration_since(opened_at) >= MIN_PASS_INTERVAL {
                backoff = WATCH_BACKOFF;
            }
            stream = None;
        }
        if sleep(&mut stop, backoff.on_failure()) {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests;
