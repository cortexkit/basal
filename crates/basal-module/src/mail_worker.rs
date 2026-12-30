//! Runs the assigned Mail driver off the service and event reader threads.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use basal_core::Runtime;
use basal_core::mail_notices::{AssignmentReport, Driver, Report};
use basal_host::catalog_snapshot::Registration;
use basal_host::core_identity::CORE_MODULE;
use basal_host::guarded;
use basal_host::transport::Transport;
use basal_proto::util::lock;

use crate::events::{MailBatch, MailSignals, MailWait};
use crate::fatal::Fatal;
use crate::mail_inbox::{INBOX_CAPABILITY, MailInbox};
use crate::mail_port::{MailPort, REGISTRY_CAPABILITY};

pub(crate) struct Worker {
    signals: Arc<MailSignals>,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    pub(crate) fn start(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        machine_id: String,
        fatal: &Fatal,
    ) -> Self {
        Self::spawn(rt, transport, machine_id, fatal, MailSignals::wait_for)
    }

    fn spawn(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        machine_id: String,
        fatal: &Fatal,
        wait: impl Fn(&MailSignals, Option<Duration>) -> MailWait + Send + 'static,
    ) -> Self {
        let signals = Arc::new(MailSignals::default());
        let catalog = Arc::new(Mutex::new(CatalogWatch::default()));
        let notify_signals = Arc::downgrade(&signals);
        let notify_transport = Arc::downgrade(&transport);
        let notify_catalog = Arc::downgrade(&catalog);
        transport.on_catalog_change(Arc::new(move || {
            if let (Some(signals), Some(transport), Some(catalog)) = (
                notify_signals.upgrade(),
                notify_transport.upgrade(),
                notify_catalog.upgrade(),
            ) {
                lock(&catalog).observe(transport.as_ref());
                signals.catalog_changed();
            }
        }));

        let thread_signals = signals.clone();
        let thread = guarded::spawn("mail-notices", fatal.on_panic(), move || {
            let mut driver = Driver::new(rt.store(), machine_id.clone());
            let mut port = MailPort::new(
                transport.clone(),
                machine_id,
                MailInbox::new(transport.clone()),
            );
            let clock = &rt.config().clock;
            let mut warnings = Warnings::default();
            while !thread_signals.is_stopped() {
                let batch = thread_signals.drain();
                let (ready, providers_changed) = {
                    let mut catalog = lock(&catalog);
                    let ready = catalog.observe(transport.as_ref());
                    (ready, std::mem::take(&mut catalog.changed))
                };
                if providers_changed {
                    driver.reconnect();
                } else if let Some(batch) = batch {
                    apply_batch(&mut driver, &port, batch);
                }

                if thread_signals.is_stopped() {
                    break;
                }
                let timeout = if ready {
                    let step = driver.step(&mut port, clock.now_ms());
                    for report in step.reports {
                        warnings.log(report);
                    }
                    match step.next_due_ms {
                        Some(due) => {
                            let remaining = due.saturating_sub(clock.now_ms());
                            if remaining <= 0 {
                                continue;
                            }
                            Some(Duration::from_millis(remaining as u64))
                        }
                        None => None,
                    }
                } else {
                    None
                };
                if wait(&thread_signals, timeout) == MailWait::Stopped {
                    break;
                }
            }
        })
        .expect("failed to spawn Mail notice worker");
        Self {
            signals,
            thread: Some(thread),
        }
    }

    pub(crate) fn signals(&self) -> Arc<MailSignals> {
        self.signals.clone()
    }

    pub(crate) fn stop(&self) {
        self.signals.stop();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Default)]
struct CatalogWatch {
    registry: Option<Registration>,
    inbox: Option<Registration>,
    // Keep the change recorded until the worker sees it, even if a provider
    // came back while the worker was blocked in a call.
    changed: bool,
}

impl CatalogWatch {
    fn observe(&mut self, transport: &dyn Transport) -> bool {
        // While a newer catalog is being fetched, the cache serves no snapshot.
        // Wait for the new copy; its absence doesn't mean the providers left.
        let Some(snapshot) = transport.cached_catalog_snapshot() else {
            return false;
        };
        let registration = |module, capability| {
            let module = snapshot.module(module)?;
            if !module.provides(capability) {
                return None;
            }
            module.registration().cloned()
        };
        let registry = registration("entorhinal", REGISTRY_CAPABILITY);
        let inbox = registration(CORE_MODULE, INBOX_CAPABILITY);
        self.changed |= self.registry != registry || self.inbox != inbox;
        self.registry = registry;
        self.inbox = inbox;
        self.registry.is_some() && self.inbox.is_some()
    }
}

fn apply_batch(driver: &mut Driver<'_>, port: &MailPort<MailInbox>, batch: MailBatch) {
    match batch {
        MailBatch::Refresh => driver.reconnect(),
        MailBatch::Hints(hints) => {
            for hint in hints {
                match port.hint_matches(&hint.assignment_id, hint.module_id) {
                    Some(true) => driver.hint(&hint.assignment_id, hint.revision.into()),
                    Some(false) => (),
                    // The registry must establish the routes before any hint can
                    // be trusted. Re-read all sources once it is available again.
                    None => {
                        driver.reconnect();
                        break;
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct Warnings(HashMap<String, Report>);

impl Warnings {
    fn log(
        &mut self,
        AssignmentReport {
            assignment_id,
            report,
        }: AssignmentReport,
    ) {
        match report {
            Report::Suspended(_) | Report::ReceiptExpired | Report::PositionReset => {
                if self.0.get(&assignment_id) != Some(&report) {
                    tracing::warn!(target: "mail", %assignment_id, reason = ?report, "assigned Mail notice warning");
                    self.0.insert(assignment_id, report);
                }
            }
            Report::RefusedAnswer(_) => {
                self.0.remove(&assignment_id);
                tracing::debug!(target: "mail", %assignment_id, reason = ?report, "assigned Mail notice report");
            }
        }
    }
}

#[cfg(test)]
mod tests;
