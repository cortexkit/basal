//! Runs the install filer after catalog intent commits, never under its writer,
//! and at the start, for cards that must be sent again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use basal_host::consent::InstallKind;
use basal_host::guarded;

use crate::ops::InstallFiler;

const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(30);
/// Each try that ends in a new attempt leaves a row and a clean-up at the
/// vault, so a vault that never answers clearly is asked less and less often.
const REPLACED_MAX: Duration = Duration::from_secs(5 * 60);

/// When the card of a version may be tried again. It is kept per version and not
/// per card, so that a new attempt in place of a failed one waits as well.
struct Retry {
    card: String,
    at: Instant,
    delay: Duration,
}

pub(crate) struct Worker {
    wake: Option<mpsc::SyncSender<()>>,
    thread: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    #[cfg(test)]
    passes: Arc<std::sync::atomic::AtomicUsize>,
}

impl Worker {
    pub(crate) fn start(filer: Arc<InstallFiler>) -> Self {
        let (wake, receiver) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        #[cfg(test)]
        let passes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(test)]
        let pass_count = passes.clone();
        let panicked = filer.fatal.on_panic();
        let thread = guarded::spawn("catalog-cards", panicked, move || {
            let mut scheduled = BTreeMap::<(InstallKind, String, u32), Retry>::new();
            while !stopped.load(Ordering::Acquire) {
                let answers_read = |provider: &str| filer.answers_read(provider);
                if let Err(error) = filer.rt.replace_expired_catalog_attempts(answers_read) {
                    tracing::warn!(%error, "replacing catalog cards whose vault statements expired");
                }
                let retry = match filer.cards_to_send() {
                    Ok(cards) => {
                        for (kind, id, version, card) in cards {
                            if stopped.load(Ordering::Acquire) {
                                return;
                            }
                            let key = (kind, id.clone(), version);
                            let delay = match scheduled.get(&key) {
                                Some(last) if last.at > Instant::now() => continue,
                                Some(last) => (last.delay * 2).min(if last.card == card {
                                    RETRY_MAX
                                } else {
                                    REPLACED_MAX
                                }),
                                None => RETRY_MIN,
                            };
                            match filer.send_card(kind, &id, version, &card) {
                                Ok(()) => {
                                    scheduled.remove(&key);
                                }
                                Err(error) => {
                                    tracing::debug!(flow_id=%id, version, code=%error.code, "catalog card filing did not complete");
                                    let at = Instant::now() + delay;
                                    scheduled.insert(key, Retry { card, at, delay });
                                }
                            }
                        }
                        if !scheduled.is_empty() {
                            // Refused or settled attempts do not need a timer.
                            match filer.cards_to_send() {
                                Ok(cards) => {
                                    let pending: BTreeSet<_> = cards
                                        .into_iter()
                                        .map(|(kind, id, version, _)| (kind, id, version))
                                        .collect();
                                    scheduled.retain(|key, _| pending.contains(key));
                                }
                                Err(error) => {
                                    tracing::warn!(%error, "checking catalog card retry inventory")
                                }
                            }
                        }
                        scheduled.values().map(|retry| retry.at).min()
                    }
                    Err(error) => {
                        tracing::warn!(%error, "reading catalog card filing inventory");
                        Some(Instant::now() + RETRY_MAX)
                    }
                };
                #[cfg(test)]
                pass_count.fetch_add(1, Ordering::Release);
                match retry {
                    Some(at) => {
                        match receiver.recv_timeout(at.saturating_duration_since(Instant::now())) {
                            Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) => {}
                            Err(mpsc::RecvTimeoutError::Disconnected) => return,
                        }
                    }
                    None if receiver.recv().is_err() => return,
                    None => {}
                }
            }
        })
        .expect("failed to spawn thread");
        Self {
            wake: Some(wake),
            thread: Some(thread),
            stop,
            #[cfg(test)]
            passes,
        }
    }

    pub(crate) fn wake(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.try_send(());
        }
    }

    pub(crate) fn sender(&self) -> Option<mpsc::SyncSender<()>> {
        self.wake.clone()
    }

    #[cfg(test)]
    pub(crate) fn passes(&self) -> usize {
        self.passes.load(Ordering::Acquire)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(wake) = self.wake.take() {
            let _ = wake.try_send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
