//! Bounded dispatch over committed state and a complete local route snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};

use crate::store::Store;

use super::fences::{self, Progress, SnapshotChange};
use super::policy::{
    Age, Backoff, Deadline, NOTICE_INTERVAL_MS, age, eligible_at_ms, submit_fingerprint,
};
use super::record::{CachedRow, Phase, Record, Records, RowState};
use super::transitions::{self, AgeGate, GuardedAction, Next, Transition, age_gate};
pub use super::transitions::{Report, Suspension};
use super::types::{
    Assignment, Batch, Port, Revision, SnapshotAnswer, SnapshotVersion, SubmitRequest,
};

const BACKSTOP_MS: i64 = 5 * 60 * 1_000;

#[derive(Debug, PartialEq, Eq)]
pub struct AssignmentReport {
    pub assignment_id: String,
    pub report: Report,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Step {
    /// `None` means wait for an external wake, not a periodic poll.
    pub next_due_ms: Option<i64>,
    pub reports: Vec<AssignmentReport>,
}

impl Step {
    fn report(&mut self, id: &str, report: Report) {
        self.reports.push(AssignmentReport {
            assignment_id: id.to_owned(),
            report,
        });
    }
}

/// Single-owner scheduler. If the Store is cut, it rejects all further reads
/// and writes. Reopen it and construct a new driver before continuing.
pub struct Driver<'store> {
    store: &'store Store,
    local_computer_id: String,
    records: Records,
    routes: BTreeMap<String, Assignment>,
    version: Option<SnapshotVersion>,
    snapshot_needed: bool,
    dirty_on_snapshot: bool,
    snapshot_retry: Backoff,
    backstop: Option<Deadline>,
    rows: BTreeMap<String, Row>,
    last_served: String,
}

#[derive(Default)]
struct Row {
    dirty: bool,
    suspended: bool,
    sync_needed: bool,
    retry: Backoff,
    progress: Progress,
    work: Pending,
    held: Option<Batch>,
    hint_revalidated: bool,
    revalidating_hint: bool,
    withdrew_obsolete: bool,
    immediate_receipt: bool,
    interval: Option<Deadline>,
}

#[derive(Default)]
enum Pending {
    #[default]
    FromRecord,
    Read,
    IntentReady,
    Blocker(String),
    Discard {
        proof_read: bool,
    },
    Withdraw {
        revision: Revision,
        proof_read: bool,
    },
}

enum Action {
    SyncRow,
    Draw,
    Revalidate,
    Submit,
    Read,
    ReadBlocker,
    Close,
    Discard,
    Withdraw(Revision),
    Previous,
    Apply(Box<Transition>),
    ClockBehind,
}

enum Plan {
    Ready(Action),
    Wait(i64),
    Idle,
}

enum Due {
    Snapshot,
    Row(String, Action),
}

impl<'store> Driver<'store> {
    pub fn new(store: &'store Store, local_computer_id: String) -> Self {
        Self {
            store,
            local_computer_id,
            records: Records::default(),
            routes: BTreeMap::new(),
            version: None,
            snapshot_needed: true,
            dirty_on_snapshot: true,
            snapshot_retry: Backoff::default(),
            backstop: None,
            rows: BTreeMap::new(),
            last_served: String::new(),
        }
    }

    pub fn reconnect(&mut self) {
        self.invalidate();
        self.dirty_on_snapshot = true;
    }

    /// Either cursor changing invalidates all route authority and held contents.
    pub fn snapshot_changed(&mut self, version: SnapshotVersion) {
        if self.version != Some(version) {
            self.invalidate();
        }
    }

    pub fn hint(&mut self, assignment_id: &str, revision: Revision) {
        if !self.routes.contains_key(assignment_id) {
            return;
        }
        if let CachedRow::Ready(record) = self.records.row(assignment_id) {
            if revision > record.revision {
                self.invalidate();
            } else if revision == record.revision {
                self.rows.entry(assignment_id.to_owned()).or_default().dirty = true;
            }
        }
    }

    fn invalidate(&mut self) {
        self.snapshot_needed = true;
        for row in self.rows.values_mut() {
            row.drop_held();
        }
    }

    pub fn step(&mut self, port: &mut impl Port, now_ms: i64) -> Step {
        let mut step = Step::default();
        match self.schedule(now_ms).0 {
            Some(Due::Row(id, action)) => {
                self.run_row(&id, action, port, now_ms, &mut step);
                self.last_served = id;
            }
            Some(Due::Snapshot) => self.read_snapshot(port, now_ms, &mut step),
            None => (),
        }
        step.next_due_ms = self.schedule(now_ms).1;
        step
    }

    fn schedule(&mut self, now_ms: i64) -> (Option<Due>, Option<i64>) {
        if self.store.is_cut() {
            return (None, None);
        }
        let mut due = self.backstop.as_mut().map(|limit| limit.due_at_ms(now_ms));
        if due.is_some_and(|due| due <= now_ms) {
            self.backstop = None;
            self.reconnect();
            due = None;
        }
        if self.snapshot_needed {
            return match self.snapshot_retry.retry_at_ms(now_ms) {
                Some(retry) => (None, Some(retry)),
                None => (Some(Due::Snapshot), Some(now_ms)),
            };
        }

        let boundary = self.last_served.as_str();
        for bounds in [
            (Excluded(boundary), Unbounded),
            (Unbounded, Included(boundary)),
        ] {
            for (id, row) in self.rows.range_mut::<str, _>(bounds) {
                match row.plan(self.records.row(id), self.routes.get(id), now_ms) {
                    Plan::Ready(action) => {
                        return (Some(Due::Row(id.clone(), action)), Some(now_ms));
                    }
                    Plan::Wait(at_ms) => due = Some(due.map_or(at_ms, |due| due.min(at_ms))),
                    Plan::Idle => (),
                }
            }
        }
        (None, due)
    }

    fn read_snapshot(&mut self, port: &mut impl Port, now_ms: i64, step: &mut Step) {
        let loaded = self.records.load(self.store).is_ok();
        if self.store.is_cut() {
            return;
        }
        let Ok(SnapshotAnswer::Current(snapshot)) = port.active_snapshot() else {
            self.snapshot_retry.back_off(now_ms);
            return;
        };
        if self.store.is_cut() || !loaded || snapshot.validate(&self.local_computer_id).is_err() {
            self.snapshot_retry.back_off(now_ms);
            return;
        }
        self.snapshot_retry.reset_delay();
        self.snapshot_needed = false;
        self.version = Some(snapshot.version);
        self.routes = snapshot
            .assignments
            .into_iter()
            .map(|route| (route.identity.assignment_id.clone(), route))
            .collect();
        if self.routes.is_empty() {
            self.backstop = None;
        } else {
            self.backstop
                .get_or_insert_with(|| Deadline::after(now_ms, BACKSTOP_MS));
        }

        let ids: BTreeSet<String> = self
            .records
            .assignment_ids()
            .map(str::to_owned)
            .chain(self.routes.keys().cloned())
            .collect();
        self.rows.retain(|id, _| ids.contains(id));
        for id in ids {
            let row = self.rows.entry(id.clone()).or_default();
            row.suspended = false;
            row.dirty |= self.dirty_on_snapshot && self.routes.contains_key(&id);
            if self.records.row(&id) == CachedRow::NeedsReload {
                row.sync_needed = true;
            } else {
                self.sync_row(&id, now_ms, step);
            }
            if self.store.is_cut() {
                break;
            }
        }
        self.dirty_on_snapshot = false;
    }

    fn sync_row(&mut self, id: &str, now_ms: i64, step: &mut Step) {
        let before = match self.records.reload(self.store, id) {
            Ok(CachedRow::Ready(record)) => Some(record),
            Ok(CachedRow::Missing) => None,
            Ok(CachedRow::Malformed) => {
                self.rows.get_mut(id).unwrap().suspended = true;
                step.report(id, Report::Suspended(Suspension::MalformedRecord));
                return;
            }
            _ => return self.record_unavailable(id, now_ms, step),
        };
        let effect =
            fences::on_snapshot(before, self.routes.get(id), &self.local_computer_id, now_ms);
        if let Some(report) = effect.report {
            self.rows.get_mut(id).unwrap().suspended = true;
            step.report(id, report);
            return;
        }
        match effect.change {
            SnapshotChange::Keep => (),
            SnapshotChange::Replace(record) => {
                let reset = before.is_none_or(|before| changes_retry_key(before, &record));
                if self.records.commit(self.store, *record, now_ms).is_err() {
                    return self.record_unavailable(id, now_ms, step);
                }
                let row = self.rows.get_mut(id).unwrap();
                row.clear_work();
                if let CachedRow::Ready(record) = self.records.row(id) {
                    row.progress.retain_for(record);
                }
                if reset {
                    row.retry.reset_delay();
                }
            }
            SnapshotChange::Delete => {
                if self.records.delete_absent(self.store, id, now_ms).is_err() {
                    return self.record_unavailable(id, now_ms, step);
                }
                self.rows.remove(id);
                return;
            }
        }
        let row = self.rows.get_mut(id).unwrap();
        row.dirty |= effect.mark_dirty;
        row.sync_needed = false;
    }

    fn record_unavailable(&mut self, id: &str, now_ms: i64, step: &mut Step) {
        let row = self.rows.get_mut(id).unwrap();
        row.clear_work();
        row.progress = Progress::default();
        row.sync_needed = true;
        row.dirty = true;
        row.retry.back_off(now_ms);
        step.report(id, Report::Suspended(Suspension::RecordUnavailable));
    }

    fn run_row(
        &mut self,
        id: &str,
        action: Action,
        port: &mut impl Port,
        now_ms: i64,
        step: &mut Step,
    ) {
        if self.store.is_cut() {
            return;
        }
        if matches!(action, Action::SyncRow) {
            return self.sync_row(id, now_ms, step);
        }
        let row = self.rows.get_mut(id).unwrap();
        if matches!(action, Action::ClockBehind) {
            row.retry.back_off(now_ms);
            return;
        }
        let CachedRow::Ready(record) = self.records.row(id) else {
            unreachable!("only a loaded row can be dispatched");
        };
        let fences::Outcome {
            transition,
            progress,
        } = match action {
            Action::Apply(transition) => fences::Outcome {
                transition: *transition,
                progress: row.progress.clone(),
            },
            _ => row.call(record, self.routes.get(id), action, port, now_ms),
        };
        let reset = transition.reset_draw_backoff
            || transition
                .replacement
                .as_ref()
                .is_some_and(|after| changes_retry_key(record, after));
        if let Some(after) = transition.replacement {
            if self.records.commit(self.store, after, now_ms).is_err() {
                return self.record_unavailable(id, now_ms, step);
            }
            if reset {
                row.clear_work();
            }
        }
        let CachedRow::Ready(record) = self.records.row(id) else {
            unreachable!("transition commits replace, not remove, a loaded row");
        };
        row.progress = progress;
        row.progress.retain_for(record);
        if reset {
            row.retry.reset_delay();
        }
        if transition.backoff {
            row.retry.back_off(now_ms);
        }
        if let Some(report) = transition.report {
            step.report(id, report);
        }
        if transition.next == Next::RefreshSnapshot {
            self.invalidate();
        } else {
            row.continue_with(transition.next, record, now_ms);
        }
    }
}

fn changes_retry_key(before: &Record, after: &Record) -> bool {
    use std::mem::discriminant;
    if discriminant(&before.state) != discriminant(&after.state) {
        return true;
    }
    let (Some(a), Some(b)) = (before.state.work(), after.state.work()) else {
        return false;
    };
    a.safe_position != b.safe_position
        || discriminant(&a.phase) != discriminant(&b.phase)
        || a.phase.batch().map(|batch| batch.tuple()) != b.phase.batch().map(|batch| batch.tuple())
        || a.phase.batch().and_then(|batch| batch.disposition)
            != b.phase.batch().and_then(|batch| batch.disposition)
}

fn reconciles(record: &Record) -> bool {
    !matches!(&record.state, RowState::Live { work }
        if !work.reset_pending && !matches!(work.phase, Phase::Previous { .. }))
}

impl Row {
    fn drop_held(&mut self) {
        self.held = None;
        self.hint_revalidated = false;
        self.revalidating_hint = false;
    }

    fn clear_work(&mut self) {
        self.drop_held();
        self.work = Pending::FromRecord;
        self.interval = None;
        self.immediate_receipt = false;
        self.withdrew_obsolete = false;
    }

    fn plan(&mut self, cached: CachedRow<'_>, route: Option<&Assignment>, now_ms: i64) -> Plan {
        if self.suspended {
            return Plan::Idle;
        }
        let retry = self.retry.retry_at_ms(now_ms);
        if self.sync_needed {
            return retry.map_or(Plan::Ready(Action::SyncRow), Plan::Wait);
        }
        let CachedRow::Ready(record) = cached else {
            return Plan::Idle;
        };
        let Some(work) = record.state.work() else {
            return Plan::Idle;
        };
        let batch = work.phase.batch();
        let batch_age = batch.map(|batch| age(batch.time, now_ms));
        if batch_age == Some(Age::ClockBehind) {
            return retry.map_or(Plan::Ready(Action::ClockBehind), Plan::Wait);
        }
        if reconciles(record) {
            if let Some(retry) = retry {
                return Plan::Wait(retry);
            }
            let plan = fences::next_action(record, route, &self.progress, now_ms);
            return Plan::Ready(match plan.next {
                Next::ReadReceipt => Action::Read,
                Next::Close => Action::Close,
                Next::Withdraw { revision, .. } => Action::Withdraw(revision),
                Next::SettlePrevious | Next::ProbePrevious => Action::Previous,
                _ => Action::Apply(Box::new(plan)),
            });
        }
        if let Some(obsolete) = transitions::mark_obsolete(record, now_ms) {
            return Plan::Ready(Action::Apply(Box::new(obsolete)));
        }
        if let Some(retry) = retry.filter(|_| !self.immediate_receipt) {
            // Obsolescence itself is a commit, not a call, and cannot wait
            // for an unrelated receipt retry.
            let obsolete = transitions::obsolete_at_ms(record).filter(|end| *end > now_ms);
            return Plan::Wait(obsolete.map_or(retry, |end| end.min(retry)));
        }
        let eligible = eligible_at_ms(&record.debits, now_ms);
        let at_bound = batch_age == Some(Age::AtOrBeyondProofBound);
        let interval = self
            .interval
            .as_mut()
            .map_or(now_ms, |due| due.due_at_ms(now_ms));
        let (action, due) = match &work.phase {
            Phase::Idle {} if !self.dirty => return Plan::Idle,
            Phase::Idle {} => (Action::Draw, eligible),
            Phase::Intent { batch } => match (
                &self.work,
                age_gate(batch, now_ms, GuardedAction::SubmitOrRevalidate),
            ) {
                (_, AgeGate::ReadReceipt) => (Action::Read, now_ms),
                (Pending::Blocker(_), _) => (Action::ReadBlocker, interval),
                (Pending::IntentReady, _) => {
                    let can_submit = route
                        .is_some_and(|route| self.submit_request(record, route, now_ms).is_some());
                    (
                        if can_submit {
                            Action::Submit
                        } else {
                            Action::Revalidate
                        },
                        eligible,
                    )
                }
                _ => (Action::Read, now_ms),
            },
            Phase::Accepted { obsolete, .. } => match (&self.work, at_bound) {
                (
                    Pending::Withdraw {
                        revision,
                        proof_read,
                    },
                    _,
                ) if !at_bound || *proof_read => (Action::Withdraw(*revision), now_ms),
                (_, true) => (Action::Read, now_ms),
                (Pending::Read, false) => (Action::Read, interval),
                (_, false) => (Action::Read, if *obsolete { now_ms } else { eligible }),
            },
            Phase::Closing { batch } => {
                if matches!(self.work, Pending::Read)
                    || age_gate(batch, now_ms, GuardedAction::Close) != AgeGate::Ready
                {
                    (Action::Read, now_ms)
                } else {
                    (Action::Close, now_ms)
                }
            }
            Phase::Discarding { batch } => {
                let proof_read = matches!(self.work, Pending::Discard { proof_read: true });
                if age_gate(batch, now_ms, GuardedAction::Settle { proof_read }) == AgeGate::Ready {
                    (Action::Discard, now_ms)
                } else {
                    (Action::Read, now_ms)
                }
            }
            Phase::Previous { .. } => unreachable!("previous batches use fence reconciliation"),
        };
        if due <= now_ms {
            Plan::Ready(action)
        } else {
            let proof = batch.map(|batch| batch.time.proof_expires_at_ms());
            let source = if matches!(work.phase, Phase::Intent { .. }) {
                batch.and_then(|batch| batch.time.source_expires_at_ms())
            } else {
                transitions::obsolete_at_ms(record)
            };
            Plan::Wait(
                proof
                    .into_iter()
                    .chain(source)
                    .filter(|at_ms| *at_ms > now_ms)
                    .fold(due, i64::min),
            )
        }
    }

    fn submit_request<'a>(
        &'a self,
        record: &'a Record,
        route: &'a Assignment,
        now_ms: i64,
    ) -> Option<SubmitRequest<'a>> {
        let RowState::Live { work } = &record.state else {
            return None;
        };
        let Phase::Intent { batch } = &work.phase else {
            return None;
        };
        if work.reset_pending
            || route.identity != record.identity
            || route.revision != record.revision
            || !matches!(self.work, Pending::IntentReady)
            || (self.dirty && !self.hint_revalidated)
        {
            return None;
        }
        let held = self.held.as_ref()?;
        if held.position != batch.position || held.batch_ref != batch.batch_ref {
            return None;
        }
        let request = SubmitRequest::new(&batch.batch_id, route, held, now_ms).ok()?;
        (batch.fingerprint.as_deref() == Some(&submit_fingerprint(&request))).then_some(request)
    }

    fn call(
        &mut self,
        record: &Record,
        route: Option<&Assignment>,
        action: Action,
        port: &mut impl Port,
        now_ms: i64,
    ) -> fences::Outcome {
        let batch_id = || {
            record
                .state
                .work()
                .unwrap()
                .phase
                .batch()
                .unwrap()
                .batch_id
                .as_str()
        };
        self.immediate_receipt = false;
        let transition = match action {
            Action::Draw | Action::Revalidate | Action::Discard => {
                let route = route.expect("a source call requires a current route");
                let request = transitions::current_source_request(record, route)
                    .expect("a current source call requires a live matching row");
                let proof_read = matches!(self.work, Pending::Discard { proof_read: true });
                match action {
                    Action::Draw => self.dirty = false,
                    Action::Revalidate => {
                        self.revalidating_hint |= self.dirty;
                        self.dirty = false;
                        self.held = None;
                    }
                    _ => self.work = Pending::FromRecord,
                }
                let next =
                    transitions::on_current_source(record, route, port.next_batch(request), now_ms);
                if next.next == Next::PositionReset {
                    if matches!(action, Action::Discard) && proof_read {
                        self.progress.note_terminal_at_bound(record);
                    }
                    return fences::begin_reset(record, &self.progress, now_ms);
                }
                if next.next == Next::RefreshSnapshot && matches!(action, Action::Draw) {
                    self.dirty = true;
                }
                next
            }
            Action::Previous => {
                let route = route.expect("settlement requires a current route");
                let (call, request) =
                    fences::previous_source_request(record, route, &self.progress, now_ms)
                        .expect("settlement requires current proof and withdrawal");
                return fences::on_previous_source(
                    record,
                    route,
                    &self.progress,
                    call,
                    port.next_batch(request),
                    now_ms,
                );
            }
            Action::Submit => {
                let request = self
                    .submit_request(
                        record,
                        route.expect("submit requires a current route"),
                        now_ms,
                    )
                    .expect("submit requires current matching frozen contents");
                transitions::on_submit(record, port.submit(request), now_ms)
            }
            Action::Read => {
                let answer = port.read(batch_id());
                if reconciles(record) {
                    return fences::on_read(record, &self.progress, answer, now_ms);
                }
                transitions::on_current_read(record, answer, self.withdrew_obsolete, now_ms)
            }
            Action::ReadBlocker => {
                let Pending::Blocker(id) = &self.work else {
                    unreachable!("blocker ID required")
                };
                transitions::on_blocker_read(id.clone(), port.read(id), now_ms)
            }
            Action::Close => {
                let answer = port.close(batch_id());
                if reconciles(record) {
                    return fences::on_close(record, &self.progress, answer, now_ms);
                }
                transitions::on_close(record, answer, now_ms)
            }
            Action::Withdraw(revision) => {
                let answer = port.withdraw(fences::withdraw_request(record, revision));
                if reconciles(record) {
                    return fences::on_withdraw(
                        record,
                        route,
                        &self.progress,
                        revision,
                        answer,
                        now_ms,
                    );
                }
                self.withdrew_obsolete = answer.is_ok();
                let proof_read = matches!(
                    self.work,
                    Pending::Withdraw {
                        proof_read: true,
                        ..
                    }
                );
                transitions::on_obsolete_withdraw(revision, proof_read, answer)
            }
            Action::Apply(_) | Action::SyncRow | Action::ClockBehind => {
                unreachable!("not a port call")
            }
        };
        fences::Outcome {
            transition,
            progress: self.progress.clone(),
        }
    }

    fn continue_with(&mut self, next: Next, record: &Record, now_ms: i64) {
        self.interval = None;
        self.work = match next {
            Next::Draw => {
                self.dirty = true;
                Pending::FromRecord
            }
            Next::ReadIntent(batch) => {
                if eligible_at_ms(&record.debits, now_ms) <= now_ms {
                    self.held = Some(batch);
                }
                Pending::Read
            }
            Next::ReadReceipt => Pending::Read,
            Next::ReadAfterInterval => {
                self.interval = Some(Deadline::after(now_ms, NOTICE_INTERVAL_MS));
                Pending::Read
            }
            Next::ReconcileSubmit { immediate } => {
                self.drop_held();
                self.immediate_receipt = immediate;
                Pending::Read
            }
            Next::ReadBlocker(id) => {
                self.drop_held();
                self.interval = Some(Deadline::after(now_ms, NOTICE_INTERVAL_MS));
                Pending::Blocker(id)
            }
            Next::RetryBlocker => return,
            Next::Revalidated(batch) => {
                self.held = Some(batch);
                self.hint_revalidated = self.revalidating_hint;
                self.revalidating_hint = false;
                Pending::IntentReady
            }
            Next::SubmitGate | Next::Revalidate => Pending::IntentReady,
            Next::Discard { proof_read } => Pending::Discard { proof_read },
            Next::Withdraw {
                revision,
                proof_read,
            } => Pending::Withdraw {
                revision,
                proof_read,
            },
            Next::AwaitSnapshot => {
                self.suspended = true;
                Pending::FromRecord
            }
            Next::ReconcileSnapshotRow => {
                self.sync_needed = true;
                Pending::FromRecord
            }
            Next::Idle
            | Next::ReadAtEligibility
            | Next::Close
            | Next::ReconcileFence
            | Next::SettlePrevious
            | Next::ProbePrevious => Pending::FromRecord,
            Next::PositionReset | Next::RefreshSnapshot => {
                unreachable!("handled before continuing the row")
            }
        };
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;
