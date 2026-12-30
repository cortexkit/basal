use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, TryLockError, mpsc::SyncSender},
    time::{Duration, Instant},
};

use basal_core::{Result, Runtime, agent_move::residence as state, store::RestoreHold};
use basal_host::{
    residence::{self, BatchOutcome, LocationFacts, Next},
    transport::Transport,
};
use tokio::{runtime::Handle, sync::watch};

use super::{Engine, RetryBackoff, restored_homes::WATCH_BACKOFF};
use crate::agent_data::{AgentData, wake_hold_ended};

const BATCH_SIZE: usize = 64;
const CALL_BUDGET: Duration = Duration::from_secs(5);

impl Engine {
    pub(crate) fn start_residence_reader(
        &self,
        transport: Arc<dyn Transport>,
        agent_data: &AgentData,
        runtime: Handle,
    ) {
        let mut threads = basal_proto::util::lock(&self.inner.threads);
        if let Some(threads) = threads.as_mut() {
            let inbox = Arc::new(Mutex::new(BTreeSet::new()));
            let signal = self.inner.residence_signal.clone();
            let control = signal.subscribe();
            let listener: Arc<dyn Fn(BTreeSet<String>) + Send + Sync> = {
                let inbox = inbox.clone();
                Arc::new(move |ids| {
                    basal_proto::util::lock(&inbox).extend(ids);
                    signal.send_if_modified(|stopped| !*stopped);
                })
            };
            if !self.inner.rt.store().residence_wake().register(&listener) {
                return;
            }
            let serial = agent_data.residence_serial();
            let filer = agent_data.residence_filer();
            threads.push(
                self.spawn_task(move |engine| {
                    let _registration = listener;
                    let reader = Reader {
                        rt: &engine.inner.rt,
                        transport: transport.as_ref(),
                        filer: filer.as_ref(),
                        serial: &serial,
                        runtime: &runtime,
                    };
                    if let Err(error) = reader.run(&inbox, control)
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

struct Reader<'a> {
    rt: &'a Runtime,
    transport: &'a dyn Transport,
    filer: Option<&'a SyncSender<()>>,
    serial: &'a Mutex<()>,
    runtime: &'a Handle,
}

struct Owed {
    due: Instant,
    backoff: RetryBackoff,
}

impl Default for Owed {
    fn default() -> Self {
        Self {
            due: Instant::now(),
            backoff: WATCH_BACKOFF,
        }
    }
}

impl Owed {
    fn defer(&mut self, now: Instant) {
        self.due = now + self.backoff.on_failure();
    }
}

type Pending = BTreeMap<String, Owed>;

#[cfg(test)]
mod tests;

impl Reader<'_> {
    fn now(&self) -> i64 {
        self.rt.config().clock.now_ms()
    }

    fn serving(&self) -> bool {
        matches!(self.rt.store().restore_hold(), RestoreHold::Absent)
    }

    fn enqueue_members(&self, pending: &mut Pending) -> Result<()> {
        if self.serving() {
            let members = self.rt.store().read(|c| state::members(c, self.now()))?;
            for id in members {
                pending.entry(id).or_default();
            }
        }
        Ok(())
    }

    fn run(
        &self,
        inbox: &Mutex<BTreeSet<String>>,
        mut control: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut pending = Pending::new();
        let mut backoff = WATCH_BACKOFF;
        let mut unsupported = false;
        while !*control.borrow() {
            if let Ok(mut stream) = self.transport.open_residence_watch() {
                let opened = Instant::now();
                // A resync already queued on open and the initial scan ask for
                // the same evidence. Start even when the new watch is silent.
                let first = stream.next(&mut control, Some(opened));
                if matches!(first, Ok(Next::Stop)) {
                    return Ok(());
                }
                if first.is_ok() && !unsupported {
                    self.enqueue_members(&mut pending)?;
                }
                while first.is_ok() && !*control.borrow() {
                    control.borrow_and_update();
                    let local = std::mem::take(&mut *basal_proto::util::lock(inbox));
                    if !unsupported {
                        for id in local {
                            pending.entry(id).or_default();
                        }
                        if self.scan(&mut pending, &control)? {
                            // An older peer can accept the watch but not the
                            // read. Do not retry the unsupported operation.
                            unsupported = true;
                            pending.clear();
                            break;
                        }
                    }
                    let due = pending.values().map(|owed| owed.due).min();
                    match stream.next(&mut control, due) {
                        Ok(Next::Stop) => return Ok(()),
                        Ok(Next::Deadline | Next::Wake) => {}
                        Ok(Next::Resync) if !unsupported => self.enqueue_members(&mut pending)?,
                        Ok(Next::Resync) => {}
                        Err(_) => break,
                    }
                }
                if opened.elapsed() >= WATCH_BACKOFF.next {
                    backoff = WATCH_BACKOFF;
                }
            }
            self.runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = control.wait_for(|&stop| stop) => {},
                    () = tokio::time::sleep(backoff.on_failure()) => {},
                }
            });
        }
        Ok(())
    }

    /// Return true if the peer does not support the batch operation.
    fn scan(&self, pending: &mut Pending, control: &watch::Receiver<bool>) -> Result<bool> {
        if !self.serving() {
            pending.clear();
            return Ok(false);
        }
        let now = Instant::now();
        let due: Vec<_> = pending
            .iter()
            .filter(|(_, owed)| owed.due <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for batch in due.chunks(BATCH_SIZE) {
            if *control.borrow() || !self.serving() {
                break;
            }
            let snapshots = self.rt.store().read(|c| {
                let now = self.now();
                let mut snapshots = BTreeMap::new();
                for id in batch {
                    if state::is_member(c, id, now)? {
                        snapshots.insert(id.as_str(), state::snapshot(c, id)?);
                    } else {
                        pending.remove(id);
                    }
                }
                Ok(snapshots)
            })?;
            if snapshots.is_empty() {
                continue;
            }
            let reply = residence::locations(
                self.transport,
                snapshots.keys().copied(),
                Instant::now() + CALL_BUDGET,
            );
            if *control.borrow() {
                break;
            }
            match reply.batches.first().map(|batch| batch.outcome) {
                Some(BatchOutcome::Unsupported) => return Ok(true),
                Some(BatchOutcome::Decoded) => {
                    let retry = self.apply(&snapshots, &reply.facts)?;
                    for id in snapshots.keys().copied() {
                        match retry.get(id) {
                            Some(true) => pending.get_mut(id).unwrap().defer(Instant::now()),
                            Some(false) => {
                                pending.insert(id.to_owned(), Owed::default());
                            }
                            None => {
                                pending.remove(id);
                            }
                        }
                    }
                }
                _ => {
                    let now = Instant::now();
                    for id in snapshots.keys() {
                        pending.get_mut(*id).unwrap().defer(now);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Return the rows that need a new read, with a delay if an agent-data
    /// operation still owns the serial lock.
    fn apply<'a>(
        &self,
        snapshots: &BTreeMap<&'a str, state::Snapshot>,
        facts: &BTreeMap<String, LocationFacts>,
    ) -> Result<BTreeMap<&'a str, bool>> {
        if facts.is_empty() || !self.serving() {
            return Ok(BTreeMap::new());
        }
        let mut serial = None;
        let (retry, hold_changed, hold_ended) = self.rt.store().write(|tx| {
            let mut retry = BTreeMap::new();
            if !self.serving() {
                return Ok((retry, false, false));
            }
            // Agent-data takes its serial lock before writing the store. Never
            // wait for it in the reverse order. A retry can check the persisted
            // move checkpoint after the operation has released its lock.
            serial = match self.serial.try_lock() {
                Ok(guard) => Some(guard),
                Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
                Err(TryLockError::WouldBlock) => None,
            };
            let mut hold_changed = false;
            let mut hold_ended = false;
            for (&id, before) in snapshots {
                if let Some(facts) = facts.get(id) {
                    match state::apply(
                        tx,
                        id,
                        before,
                        facts,
                        serial.is_none(),
                        self.now(),
                        &self.rt.config().schedule,
                    )? {
                        state::Applied::Settled => {}
                        state::Applied::Outdated => {
                            retry.insert(id, serial.is_none());
                        }
                        state::Applied::HoldChanged => hold_changed = true,
                        state::Applied::HoldEnded => hold_ended = true,
                    }
                }
            }
            Ok((retry, hold_changed, hold_ended))
        })?;
        drop(serial);
        if hold_ended {
            wake_hold_ended(self.rt, self.filer);
        } else if hold_changed {
            state::publish_hold_change(self.rt.store());
        }
        Ok(retry)
    }
}
