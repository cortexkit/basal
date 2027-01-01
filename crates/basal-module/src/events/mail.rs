use std::collections::BTreeSet;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_bus_trait::{Register, RegisterUpdate, RegisterWatch, WatchEvent};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::Notify;
use tokio::time::Instant;

const MAX_HINTS: usize = 256;
const MAX_ID_BYTES: usize = 256;
const MAX_PAYLOAD_BYTES: usize = 4096;
const MARKER_KEY: &str = "mail";
const HINT_FAMILY: &str = "mail_matches_changed";
const MIN_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// A publisher's hint to re-read authoritative Mail state, not an assignment.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MailHint {
    pub module_id: &'static str,
    pub assignment_id: String,
    pub revision: u64,
}

/// The current pending invalidations. A full refresh replaces all hints.
#[derive(Debug, PartialEq, Eq)]
pub enum MailBatch {
    Refresh,
    Hints(Vec<MailHint>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum MailWait {
    Ready,
    TimedOut,
    Stopped,
}

#[derive(Default)]
struct Pending {
    hints: BTreeSet<MailHint>,
    refresh: bool,
    catalog_changed: bool,
    stopped: bool,
}

impl Pending {
    fn ready(&self) -> bool {
        self.refresh || self.catalog_changed || !self.hints.is_empty()
    }
}

/// A bounded inbox shared by the reader and a Mail driver. Producers never wait
/// for the driver to consume signals.
#[derive(Default)]
pub struct MailSignals {
    pending: Mutex<Pending>,
    changed: Condvar,
    stopped: Notify,
}

impl MailSignals {
    /// Take all pending work at once, if any, even after stopping the inbox.
    pub fn drain(&self) -> Option<MailBatch> {
        let hints = {
            let mut pending = self.lock();
            pending.catalog_changed = false;
            if std::mem::take(&mut pending.refresh) {
                return Some(MailBatch::Refresh);
            }
            std::mem::take(&mut pending.hints)
        };
        (!hints.is_empty()).then(|| MailBatch::Hints(hints.into_iter().collect()))
    }

    /// Block until work is pending, the timeout elapses, or the inbox stops.
    /// Waiting does not consume any work. Stop takes precedence over readiness.
    pub fn wait(&self, timeout: Duration) -> MailWait {
        self.wait_for(Some(timeout))
    }

    pub(crate) fn wait_for(&self, timeout: Option<Duration>) -> MailWait {
        let idle = |pending: &mut Pending| !pending.stopped && !pending.ready();
        let pending = match timeout {
            Some(timeout) => {
                self.changed
                    .wait_timeout_while(self.lock(), timeout, idle)
                    .unwrap_or_else(|p| p.into_inner())
                    .0
            }
            None => self
                .changed
                .wait_while(self.lock(), idle)
                .unwrap_or_else(|p| p.into_inner()),
        };
        if pending.stopped {
            MailWait::Stopped
        } else if pending.ready() {
            MailWait::Ready
        } else {
            MailWait::TimedOut
        }
    }

    /// Stop accepting work, cancel Mail listeners, and wake all waiting drivers.
    pub fn stop(&self) {
        self.lock().stopped = true;
        self.changed.notify_all();
        self.stopped.notify_waiters();
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.lock().stopped
    }

    pub(crate) fn catalog_changed(&self) {
        self.lock().catalog_changed = true;
        self.changed.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(|p| p.into_inner())
    }

    async fn until_stopped(&self) {
        // notify_waiters also reaches a Notified made before it is first polled.
        let stopped = self.stopped.notified();
        if !self.lock().stopped {
            stopped.await;
        }
    }

    fn refresh(&self) {
        let mut pending = self.lock();
        if pending.stopped || pending.refresh {
            return;
        }
        pending.refresh = true;
        let hints = std::mem::take(&mut pending.hints);
        drop(pending);
        self.changed.notify_all();
        drop(hints);
    }

    pub(crate) fn hint(&self, hint: MailHint) {
        let mut pending = self.lock();
        if pending.stopped || pending.refresh {
            return;
        }
        if pending.hints.len() == MAX_HINTS && !pending.hints.contains(&hint) {
            pending.refresh = true;
            let hints = std::mem::take(&mut pending.hints);
            drop(pending);
            self.changed.notify_all();
            drop(hints);
        } else if pending.hints.insert(hint) {
            drop(pending);
            self.changed.notify_all();
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireHint {
    assignment_id: String,
    revision: String,
    change_id: String,
}

struct HintSubject {
    subject: String,
    module_id: &'static str,
}

impl HintSubject {
    fn new(names: &AccountNames, module_id: &'static str) -> Option<Self> {
        Some(Self {
            subject: names.live_subject(module_id, HINT_FAMILY, 1).ok()?,
            module_id,
        })
    }

    fn decode(&self, subject: &str, payload: &[u8]) -> Option<MailHint> {
        if subject != self.subject || payload.len() > MAX_PAYLOAD_BYTES {
            return None;
        }
        // Serde also accepts positional arrays for structs; Mail requires an object.
        if payload.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
            return None;
        }
        let wire: WireHint = serde_json::from_slice(payload).ok()?;
        if !valid_id(&wire.assignment_id) || !valid_id(&wire.change_id) {
            return None;
        }
        if (wire.revision.starts_with('0') && wire.revision.len() != 1)
            || !wire.revision.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some(MailHint {
            module_id: self.module_id,
            assignment_id: wire.assignment_id,
            revision: wire.revision.parse().ok()?,
        })
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES && id.bytes().all(|b| b.is_ascii_graphic())
}

pub(super) async fn follow(
    signals: &MailSignals,
    connection: &NatsConnection,
    names: &AccountNames,
) {
    // Keep each retry local to its source. These futures are owned by the bus
    // session, so losing the connection drops all three without detached tasks.
    tokio::join!(
        follow_registry(signals, connection, names),
        follow_hints(signals, connection, names, "plexus"),
        follow_hints(signals, connection, names, "cerebellum"),
    );
}

async fn follow_registry(signals: &MailSignals, connection: &NatsConnection, names: &AccountNames) {
    let Ok(bucket) = names.module_bucket_name("entorhinal", "changes") else {
        return;
    };
    retry(
        signals,
        async || {
            let register = connection.register(&bucket).await.ok()?;
            register.watch(MARKER_KEY).await.ok()
        },
        async |watch| read_registry(signals, watch).await,
    )
    .await;
}

async fn read_registry(signals: &MailSignals, mut watch: impl RegisterWatch) {
    while let Ok(event) = watch.next().await {
        let changed = match event {
            // Attaching already invalidated the prior snapshot.
            WatchEvent::Snapshot { .. } => false,
            WatchEvent::Update(RegisterUpdate::Put(entry)) => entry.key == MARKER_KEY,
            WatchEvent::Update(RegisterUpdate::Delete(entry)) => entry.key == MARKER_KEY,
        };
        if changed {
            signals.refresh();
        }
        tokio::task::consume_budget().await;
    }
}

async fn follow_hints(
    signals: &MailSignals,
    connection: &NatsConnection,
    names: &AccountNames,
    module_id: &'static str,
) {
    let Some(subject) = HintSubject::new(names, module_id) else {
        return;
    };
    let client = connection.client();
    retry(
        signals,
        async || {
            let subscriber = client.subscribe(subject.subject.clone()).await.ok()?;
            // Refresh only after the server has processed the subscription,
            // so a change cannot fall between that read and the live feed.
            tokio::time::timeout(FLUSH_TIMEOUT, client.flush())
                .await
                .ok()?
                .ok()?;
            Some(subscriber)
        },
        async |mut subscriber: async_nats::Subscriber| {
            while let Some(message) = subscriber.next().await {
                if let Some(hint) = subject.decode(message.subject.as_str(), &message.payload) {
                    signals.hint(hint);
                }
                tokio::task::consume_budget().await;
            }
        },
    )
    .await;
}

async fn retry<T>(
    signals: &MailSignals,
    mut open: impl AsyncFnMut() -> Option<T>,
    mut read: impl AsyncFnMut(T),
) {
    tokio::select! {
        biased;
        () = signals.until_stopped() => {},
        () = async {
            let mut delay = MIN_RETRY;
            loop {
                if let Some(source) = open().await {
                    // This source may have missed changes while it was absent.
                    signals.refresh();
                    let attached = Instant::now();
                    read(source).await;
                    if attached.elapsed() >= MAX_RETRY {
                        delay = MIN_RETRY;
                    }
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_RETRY);
            }
        } => {},
    }
}

#[cfg(test)]
mod tests;
