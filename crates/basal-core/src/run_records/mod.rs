//! A run's records in the run log: what each live run has issued, received and
//! delivered.
//! A RunStore actor owns each `Records`; only the log writer is shared across runs.

mod codec;
mod state;
mod summary;
#[cfg(test)]
pub(crate) mod tests;
mod types;

use std::{collections::BTreeMap, sync::Arc};

pub use state::{CallState, Claim, State};
pub(crate) use state::{parse_unknown_reason, stored_unknown_reason};
#[cfg(test)]
pub(crate) use summary::CALLS_VISITED;
pub use summary::Summary;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use summary::control_refusal;
pub(crate) use summary::visited;
pub use types::*;
mod call_state_codec;

use crate::{
    CoreError, Result,
    run_log::{self, LogRecord, Lsn, RecoveredRecord, RunLog},
    run_store::RunRecords,
};

impl LogRecord for Record {
    fn run_id(&self) -> Option<&str> {
        Some(&self.run_id)
    }
    fn record_type(&self) -> u8 {
        match self.body {
            Body::Claimed { .. } => 3,
            Body::Activated => 4,
            Body::Requeued { .. } => 5,
            Body::Fingerprint { .. } => 6,
            Body::ScriptStarted => 7,
            Body::Intent(_) => 8,
            Body::Issued(_) => 9,
            Body::Accepted { .. } => 10,
            Body::Arrived(_) => 11,
            Body::Released { .. } => 12,
            Body::Sync(_) => 13,
            Body::Deferred(_) => 14,
            Body::Unknown { .. } => 15,
            Body::ScopeCut { .. } => 16,
            Body::EventBody { .. } => 17,
            Body::Parked { .. } => 18,
            Body::Woken => 19,
            Body::Resolution(_) => 20,
            Body::Snapshot { .. } => 21,
            Body::Closed { .. } => 22,
            Body::CallScopeCut { .. } => 23,
            Body::MeasuredUsage { .. } => 24,
        }
    }
    fn decode(record_type: u8, payload: &[u8]) -> run_log::Result<Self> {
        let (record, remaining): (Self, _) = postcard::take_from_bytes(payload)
            .map_err(|_| run_log::Error::Corrupt("invalid run record"))?;
        if record.record_type() != record_type || !remaining.is_empty() {
            return Err(run_log::Error::Corrupt(
                "run record type mismatch or trailing bytes",
            ));
        }
        Ok(record)
    }
}

/// The writer interface also permits deterministic durability tests without SQLite.
/// Implementations must not publish success until append/sync has completed.
pub trait RecordLog: Send + std::marker::Sync + 'static {
    fn append(&self, record: Record) -> Result<Lsn>;
    fn sync_through(&self, lsn: Lsn) -> Result<()>;
    /// Reclaim sealed segments below every live replay anchor. The caller must
    /// release run actors and SQLite before waiting for the writer.
    fn reclaim(&self, live_starts: BTreeMap<String, Lsn>) -> Result<usize>;
    #[cfg(test)]
    fn file_log(&self) -> Option<&RunLog<Record>> {
        None
    }
    /// Includes group syncs requested by other runs sharing this log.
    fn synced_lsn(&self) -> Lsn {
        Lsn::default()
    }
}

fn log_error(error: run_log::Error) -> CoreError {
    match error {
        run_log::Error::Cut => CoreError::Cut,
        other => CoreError::Store(format!("run log: {other}")),
    }
}

impl RecordLog for RunLog<Record> {
    fn reclaim(&self, live_starts: BTreeMap<String, Lsn>) -> Result<usize> {
        RunLog::reclaim(self, live_starts).map_err(log_error)
    }
    #[cfg(test)]
    fn file_log(&self) -> Option<&RunLog<Record>> {
        Some(self)
    }
    fn synced_lsn(&self) -> Lsn {
        RunLog::synced_lsn(self)
    }
    fn append(&self, record: Record) -> Result<Lsn> {
        let run_id = record.run_id.clone();
        RunLog::append(self, vec![record]).map_err(|error| match error {
            run_log::Error::RecordTooLarge { bytes } => {
                CoreError::RunRecordTooLarge { run_id, bytes }
            }
            other => log_error(other),
        })
    }
    fn sync_through(&self, lsn: Lsn) -> Result<()> {
        RunLog::sync_through(self, lsn)
            .map(|_| ())
            .map_err(log_error)
    }
}

pub struct Records {
    overview_changes: Option<Arc<crate::overview_changes::OverviewChanges>>,
    #[cfg(any(test, feature = "test-support"))]
    detail_store: Option<Arc<crate::Store>>,
    run_id: String,
    log: Arc<dyn RecordLog>,
    state: State,
    summary: Summary,
    last_lsn: Lsn,
    required_start: Option<Lsn>,
    /// The last synced snapshot. The run has not changed since then while this
    /// is also its last record.
    synced_snapshot: Option<Lsn>,
    warned_oversized_snapshot: bool,
    poisoned: bool,
    identity: Option<crate::run_store_sql::RunIdentity>,
    // Parsed from the immutable run snapshot when the actor is registered.
    budgets: Option<crate::run_driver::Budgets>,
    intent_cuts: std::collections::BTreeMap<u64, Lsn>,
    confirmed_sync: Lsn,
}

impl Records {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }
    pub fn revision(&self) -> Lsn {
        self.last_lsn
    }
    pub fn new(run_id: String, admitted_ms: i64, log: Arc<dyn RecordLog>) -> Self {
        Self {
            overview_changes: None,
            #[cfg(any(test, feature = "test-support"))]
            detail_store: None,
            run_id,
            log,
            state: State::new(admitted_ms),
            summary: Summary::default(),
            last_lsn: Lsn::default(),
            required_start: None,
            synced_snapshot: None,
            warned_oversized_snapshot: false,
            poisoned: false,
            identity: None,
            budgets: None,
            intent_cuts: Default::default(),
            confirmed_sync: Lsn::default(),
        }
    }
    pub fn state(&self) -> &State {
        &self.state
    }
    pub fn summary(&self) -> &Summary {
        &self.summary
    }
    /// The error of the first call whose refusal ends the whole run.
    pub(crate) fn control_failure(&self) -> Option<(&'static str, String)> {
        self.summary.control_failure(&self.state)
    }
    #[cfg(test)]
    fn check_summary(&self) {
        assert_eq!(
            self.summary,
            summary::recomputed(&self.state),
            "the summary of the calls differs from the calls"
        );
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn retain_detail(&mut self, store: Arc<crate::Store>) -> Result<()> {
        crate::rig_projection::write(&store, &self.run_id, &self.state)?;
        self.detail_store = Some(store);
        Ok(())
    }
    pub(crate) fn bind_identity(&mut self, identity: crate::run_store_sql::RunIdentity) {
        self.identity = Some(identity);
    }
    pub(crate) fn bind_budgets(&mut self, budgets: crate::run_driver::Budgets) {
        self.budgets = Some(budgets);
    }
    pub(crate) fn budgets(&self) -> Option<&crate::run_driver::Budgets> {
        self.budgets.as_ref()
    }
    pub(crate) fn identity(&self) -> Option<&crate::run_store_sql::RunIdentity> {
        self.identity.as_ref()
    }
    pub(crate) fn check_healthy(&self) -> Result<()> {
        if self.poisoned {
            Err(CoreError::Cut)
        } else {
            Ok(())
        }
    }
    pub(crate) fn durable_intent(&self, position: u64) -> bool {
        self.intent_cuts
            .get(&position)
            .is_some_and(|cut| *cut <= self.confirmed_sync.max(self.log.synced_lsn()))
    }
    /// Reclamation must retain this start point until a newer snapshot is synced.
    pub fn required_start(&self) -> Option<Lsn> {
        self.required_start
    }
    pub fn last_lsn(&self) -> Lsn {
        self.last_lsn
    }

    /// Runs `read` on the state as it would be after appending `body`, then
    /// puts the state back. Nothing is logged. The record is applied in place
    /// and reverted, rather than applied to a copy of the whole history.
    pub(crate) fn with_preview<T>(
        &mut self,
        generation: u64,
        body: &Body,
        read: impl FnOnce(&State) -> T,
    ) -> Result<T> {
        let undo = self.state.undo_for(body);
        #[cfg(test)]
        let before = self.state.clone();
        let result = self
            .state
            .apply(generation, body)
            .map(|()| read(&self.state));
        self.state.restore(undo);
        #[cfg(test)]
        {
            assert_eq!(self.state, before, "a preview changed the run state");
            self.check_summary();
        }
        result
    }

    /// The activation releases only awaited arrivals, in mailbox arrival order.
    /// The returned delivery is safe to send after the actor has been released.
    pub fn release_next(
        &mut self,
        generation: u64,
        awaited: &[u64],
    ) -> Result<Option<basal_proto::Outcome>> {
        // Look up the positions the worker waits for, which are usually few,
        // rather than testing every recorded call against them.
        let next = awaited
            .iter()
            .filter_map(|position| self.state.calls.get(position))
            .map(visited)
            .filter(|call| call.delivery_order.is_none())
            .filter_map(|call| call.arrival.as_ref())
            .min_by_key(|arrival| arrival.arrival_seq)
            .cloned();
        let Some(arrival) = next else {
            return Ok(None);
        };
        let delivery_order = self.state.next_delivery_order;
        self.append(
            generation,
            Body::Released {
                position: arrival.position,
                delivery_order,
            },
        )?;
        Ok(Some(basal_proto::Outcome {
            position: arrival.position,
            settlement: arrival.settlement,
            value: arrival.value,
            delivery_order,
        }))
    }

    /// Clock and random replies draw from exactly the same counter as releases.
    pub fn reply_sync(
        &mut self,
        generation: u64,
        call: basal_proto::HostCall,
        value: basal_proto::JsonText,
        clock_ms: Option<i64>,
    ) -> Result<basal_proto::Outcome> {
        let delivery_order = self.state.next_delivery_order;
        let position = call.position;
        self.append(
            generation,
            Body::Sync(Sync {
                call: CallIdentity::new(call, crate::model::StoredClass::Sync),
                delivery_order,
                value: value.clone(),
                clock_ms,
            }),
        )?;
        Ok(basal_proto::Outcome {
            position,
            settlement: basal_proto::Settlement::Fulfilled,
            value,
            delivery_order,
        })
    }

    pub fn append(&mut self, generation: u64, body: Body) -> Result<Lsn> {
        let (lsn, sync) = self.append_pending(generation, body)?;
        if sync {
            self.sync_through(lsn)?;
        }
        Ok(lsn)
    }

    /// The driver registers its dispatch entrant before releasing the actor,
    /// then syncs this cut before handing anything to the host. Separating the
    /// append from the wait also permits a lock-free crash hook between them.
    pub(crate) fn append_pending(
        &mut self,
        generation: u64,
        mut body: Body,
    ) -> Result<(Lsn, bool)> {
        if self.poisoned {
            return Err(CoreError::Cut);
        }
        if let Body::Deferred(deferred) = &mut body {
            let attempt = self
                .state
                .calls
                .get(&deferred.position)
                .and_then(|c| c.intent.as_ref())
                .map(|i| i.attempts);
            if deferred.attempt.is_some() && deferred.attempt != attempt {
                return Err(CoreError::Invalid(
                    "deferral names a different intent attempt".into(),
                ));
            }
            deferred.attempt = attempt;
        }
        let sync = self.state.requires_sync(&body)?;
        // Validate before writing; failed appends must not change the overlay.
        // The record is applied in place and reverted on failure, so an append
        // costs the record's size rather than a copy of the whole history.
        #[cfg(any(test, feature = "test-support"))]
        let reconciles = matches!(
            body,
            Body::Unknown { .. }
                | Body::CallScopeCut { .. }
                | Body::Arrived(_)
                | Body::Resolution(_)
        );
        let undo = self.state.undo_for(&body);
        #[cfg(test)]
        let before = self.state.clone();
        let revert = |state: &mut State, undo| {
            state.restore(undo);
            #[cfg(test)]
            assert_eq!(*state, before, "a rejected append changed the run state");
        };
        if let Err(error) = self.state.apply(generation, &body) {
            revert(&mut self.state, undo);
            #[cfg(test)]
            self.check_summary();
            return Err(error);
        }
        let intent_position = match &body {
            Body::Intent(intent) => Some(intent.call.position),
            _ => None,
        };
        let lsn = match self.log.append(Record {
            run_id: self.run_id.clone(),
            generation,
            body,
        }) {
            Ok(lsn) => lsn,
            Err(error) => {
                revert(&mut self.state, undo);
                #[cfg(test)]
                self.check_summary();
                return Err(error);
            }
        };
        let had_unresolved = !self.summary.unresolved().is_empty();
        self.summary.update(&undo.calls, &self.state);
        #[cfg(test)]
        self.check_summary();
        #[cfg(any(test, feature = "test-support"))]
        debug_assert!(
            !reconciles
                || self.summary.unresolved().len()
                    == self
                        .state
                        .calls
                        .values()
                        .filter(|call| call.unknown.is_some() && call.arrival.is_none())
                        .count()
        );
        // The overview shows whether a run waits for a decision, not how many.
        if had_unresolved == self.summary.unresolved().is_empty()
            && let Some(changes) = &self.overview_changes
        {
            changes.publish();
        }
        if let Some(position) = intent_position {
            self.intent_cuts.entry(position).or_insert(lsn);
        }
        self.last_lsn = lsn;
        self.required_start.get_or_insert(lsn);
        #[cfg(any(test, feature = "test-support"))]
        if let Some(store) = &self.detail_store {
            crate::rig_projection::write(store, &self.run_id, &self.state)?;
        }
        Ok((lsn, sync))
    }

    /// A terminal transaction exports the entire state, including lazy values.
    /// The closer holds the actor and accounting lock, but not SQLite.
    pub(crate) fn sync_terminal(&self) -> Result<()> {
        if self.poisoned {
            return Err(CoreError::Cut);
        }
        self.log.sync_through(self.last_lsn)
    }

    /// `active_segments` is the retained sequence list, oldest first, without the spare.
    /// The last one is still being written. A run that has not changed since its
    /// last snapshot is due only when its start keeps an earlier segment, which
    /// a new snapshot releases; otherwise writing it again would gain nothing.
    pub fn snapshot_due(&self, now_ms: i64, active_segments: &[u64]) -> bool {
        self.required_start.is_some_and(|start| {
            let old = active_segments
                .get(2)
                .is_some_and(|third| start.sequence <= *third)
                || now_ms.saturating_sub(self.state.admitted_ms) > 10 * 60 * 1000;
            let changed = self.synced_snapshot != Some(self.last_lsn);
            let holds_a_segment = active_segments
                .last()
                .is_some_and(|current| start.sequence < *current);
            old && (changed || holds_a_segment)
        })
    }

    // The caller holds the run actor across both copying and appending. Sync is
    // deliberately separate so the crash hook can run without an actor lock.
    pub(crate) fn append_snapshot(&mut self, generation: u64) -> Result<(Arc<dyn RecordLog>, Lsn)> {
        crate::run_store::lock_order::assert_actor_held();
        if self.poisoned {
            return Err(CoreError::Cut);
        }
        let body = Body::Snapshot {
            cutoff_lsn: self.last_lsn,
            next_delivery_order: self.state.next_delivery_order,
            next_arrival_seq: self.state.next_arrival_seq,
            state: Box::new(self.state.clone()),
        };
        let lsn = self.log.append(Record {
            run_id: self.run_id.clone(),
            generation,
            body,
        })?;
        crate::run_store::lock_order::assert_actor_held();
        self.last_lsn = lsn;
        Ok((self.log.clone(), lsn))
    }
    pub(crate) fn snapshot_synced(&mut self, lsn: Lsn) {
        self.required_start = Some(self.required_start.map_or(lsn, |old| old.max(lsn)));
        self.synced_snapshot = self.synced_snapshot.max(Some(lsn));
    }
    pub(crate) fn warn_oversized_snapshot(&mut self, bytes: usize) {
        if !self.warned_oversized_snapshot {
            tracing::warn!(run_id = %self.run_id, bytes, max_bytes = run_log::MAX_RECORD,
                "run snapshot exceeds the log record limit; keeping its previous replay start");
            self.warned_oversized_snapshot = true;
        }
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fixture_update_state(&mut self, edit: impl FnOnce(&mut State)) -> Result<()> {
        edit(&mut self.state);
        self.summary = Summary::of(&self.state);
        let (log, lsn) = self.append_snapshot(self.state.generation)?;
        log.sync_through(lsn)?;
        self.snapshot_synced(lsn);
        Ok(())
    }
    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    /// Start at the latest checkpoint, including when all pre-checkpoint segments
    /// have been reclaimed. Never reapply the records already folded into it.
    pub fn recover(
        run_id: String,
        admitted_ms: i64,
        log: Arc<dyn RecordLog>,
        records: &[RecoveredRecord<Record>],
    ) -> Result<Self> {
        let relevant: Vec<_> = records
            .iter()
            .filter(|r| r.record.run_id == run_id)
            .collect();
        Self::recover_selected(run_id, admitted_ms, log, &relevant)
    }

    pub(crate) fn recover_selected(
        run_id: String,
        admitted_ms: i64,
        log: Arc<dyn RecordLog>,
        relevant: &[&RecoveredRecord<Record>],
    ) -> Result<Self> {
        if relevant.windows(2).any(|pair| pair[0].lsn >= pair[1].lsn) {
            return Err(CoreError::Corrupt(
                "run records are not in LSN order".into(),
            ));
        }
        let mut result = Self::new(run_id, admitted_ms, log);
        let snapshot = relevant
            .iter()
            .rev()
            .find(|r| matches!(r.record.body, Body::Snapshot { .. }));
        let cutoff = if let Some(snapshot) = snapshot {
            let Body::Snapshot {
                cutoff_lsn,
                next_delivery_order,
                next_arrival_seq,
                state,
            } = &snapshot.record.body
            else {
                unreachable!()
            };
            if *cutoff_lsn >= snapshot.lsn
                || *next_delivery_order != state.next_delivery_order
                || *next_arrival_seq != state.next_arrival_seq
                || state.admitted_ms != admitted_ms
            {
                return Err(CoreError::Corrupt(
                    "invalid snapshot cutoff or counters".into(),
                ));
            }
            result.state = *state.clone();
            result.required_start = Some(snapshot.lsn);
            result.synced_snapshot = Some(snapshot.lsn);
            result.last_lsn = snapshot.lsn;
            Some(*cutoff_lsn)
        } else {
            None
        };
        for record in relevant {
            if cutoff.is_some_and(|cutoff| record.lsn <= cutoff) {
                continue;
            }
            if matches!(record.record.body, Body::Snapshot { .. }) {
                continue;
            }
            result
                .state
                .apply(record.record.generation, &record.record.body)?;
            result.last_lsn = result.last_lsn.max(record.lsn);
            result.required_start.get_or_insert(record.lsn);
        }
        // Log recovery validates frames and syncs the retained prefix before
        // returning it. Snapshot identities remain durable even when their
        // original segments have been reclaimed.
        result.intent_cuts = result
            .state
            .calls
            .iter()
            .filter(|(_, call)| call.intent.is_some())
            .map(|(position, _)| (*position, Lsn::default()))
            .collect();
        result.confirmed_sync = result.last_lsn;
        result.summary = Summary::of(&result.state);
        #[cfg(test)]
        result.check_summary();
        Ok(result)
    }
}

impl RunRecords for Records {
    type Identity = Record;
    type Refusal = Record;
    fn observe_overview(&mut self, changes: Arc<crate::overview_changes::OverviewChanges>) {
        self.overview_changes = Some(changes);
    }
    fn append_identity(&mut self, identity: &Record) -> Result<Lsn> {
        if identity.run_id != self.run_id
            || !matches!(
                identity.body,
                Body::Intent(_) | Body::Issued(_) | Body::Sync(_)
            )
        {
            return Err(CoreError::Invalid(
                "expected this run's call identity".into(),
            ));
        }
        self.append(identity.generation, identity.body.clone())
    }
    fn sync_through(&mut self, cut: Lsn) -> Result<()> {
        if self.poisoned {
            return Err(CoreError::Cut);
        }
        if let Err(error) = self.log.sync_through(cut) {
            self.poisoned = true;
            return Err(error);
        }
        self.confirmed_sync = self.confirmed_sync.max(cut);
        Ok(())
    }
    fn append_refusal(&mut self, mut refusal: Record) -> Result<()> {
        if refusal.run_id != self.run_id || !matches!(refusal.body, Body::Arrived(_)) {
            return Err(CoreError::Invalid(
                "expected this run's refusal arrival".into(),
            ));
        }
        if let Body::Arrived(arrival) = &mut refusal.body {
            arrival.durability.refusal_committed = true;
        }
        self.append(refusal.generation, refusal.body).map(|_| ())
    }
    fn all_calls_released(&self) -> bool {
        self.state
            .calls
            .values()
            .all(|call| call.sync.is_some() || call.delivery_order.is_some())
    }
}
