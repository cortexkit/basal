//! Reconcile an old or reset route without advancing its source position.

use super::policy::{Age, BatchTime, age, prune_debits};
use super::record::{PendingBatch, Phase, Record, RowState, Work};
use super::transitions::{
    Next, ReceiptStatus, Report, SourceCall, SourceReply, Suspension, Transition,
    reconcile_receipt, save_batch, save_changed, save_nothing, validate_source,
};
use super::types::{
    Assignment, AssignmentIdentity, CloseAnswer, Disposition, ReadAnswer, Revision, SourceAnswer,
    SourceRequest, Unavailable, WithdrawDone, WithdrawRequest,
};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SnapshotChange {
    Keep,
    Replace(Box<Record>),
    Delete,
}

pub(super) struct SnapshotEffect {
    pub change: SnapshotChange,
    pub report: Option<Report>,
    pub mark_dirty: bool,
}

/// Apply only a complete, validated current snapshot. `None` for the route
/// means a confirmed omission, not unknown authority.
pub(super) fn on_snapshot(
    record: Option<&Record>,
    route: Option<&Assignment>,
    local_computer_id: &str,
    now_ms: i64,
) -> SnapshotEffect {
    let keep = SnapshotEffect {
        change: SnapshotChange::Keep,
        report: None,
        mark_dirty: false,
    };
    let Some(record) = record else {
        return route.map_or(keep, |route| SnapshotEffect {
            change: SnapshotChange::Replace(Box::new(Record::live(
                route.identity.clone(),
                route.revision,
            ))),
            report: None,
            mark_dirty: true,
        });
    };
    if record.identity.computer_id != local_computer_id {
        return SnapshotEffect {
            report: Some(Report::Suspended(Suspension::ForeignComputer)),
            ..keep
        };
    }
    // A fence saved to the Store must still reconcile and withdraw notices of
    // the stored revision. Check the incoming route after that inbox work.
    if matches!(record.state, RowState::Live { .. } | RowState::Absent {})
        && let Some(reason) = route.and_then(|route| incompatible(record, route))
    {
        return SnapshotEffect {
            report: Some(Report::Suspended(reason)),
            ..keep
        };
    }
    if matches!(record.state, RowState::Live { .. })
        && route.is_some_and(|route| route.revision == record.revision)
    {
        return keep;
    }
    let mut after = record.clone();
    let mut mark_dirty = false;
    match (&record.state, route) {
        (RowState::Live { work } | RowState::EditFence { work }, None) => {
            after.state = RowState::AbsenceFence {
                work: fence_work(work),
            };
        }
        (RowState::Absent {}, None) => {
            prune_debits(&mut after.debits, now_ms);
            if after.debits.is_empty() {
                return SnapshotEffect {
                    change: SnapshotChange::Delete,
                    ..keep
                };
            }
        }
        (RowState::Live { work }, Some(_)) => {
            after.state = RowState::EditFence {
                work: fence_work(work),
            };
        }
        (RowState::Absent {}, Some(route)) => {
            after.revision = route.revision;
            after.state = RowState::Live {
                work: Work::default(),
            };
            mark_dirty = true;
        }
        _ => return keep,
    }
    SnapshotEffect {
        change: if after == *record {
            SnapshotChange::Keep
        } else {
            SnapshotChange::Replace(Box::new(after))
        },
        mark_dirty,
        ..keep
    }
}

fn fence_work(work: &Work) -> Work {
    let mut work = work.clone();
    if let Phase::Discarding { batch } = &mut work.phase {
        // A live discard already has terminal evidence; no new close is needed.
        batch.disposition = Some(Disposition::Discard);
    }
    work
}

fn incompatible(record: &Record, route: &Assignment) -> Option<Suspension> {
    if record.identity != route.identity {
        Some(Suspension::IdentityChanged)
    } else if route.revision < record.revision {
        Some(Suspension::RevisionRegressed)
    } else {
        None
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct Progress {
    identity: Option<AssignmentIdentity>,
    withdrawn: Vec<Revision>,
    receipt: Option<(BatchKey, SeenReceipt)>,
    probe: Option<SettlementKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BatchKey {
    batch_id: String,
    time: BatchTime,
}

impl BatchKey {
    fn new(batch: &PendingBatch) -> Self {
        Self {
            batch_id: batch.batch_id.clone(),
            time: batch.time,
        }
    }

    fn matches(&self, batch: &PendingBatch) -> bool {
        self.batch_id == batch.batch_id && self.time == batch.time
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SeenReceipt {
    ReadAgain,
    CloseUnknown,
    Waiting { at_bound: bool },
    Terminal { at_bound: bool },
}

#[derive(Clone, Debug)]
struct SettlementKey {
    outer: Revision,
    batch: BatchKey,
    disposition: Disposition,
}

impl Progress {
    pub fn note_terminal_at_bound(&mut self, record: &Record) {
        self.retain_for(record);
        self.receipt = record
            .state
            .work()
            .and_then(|work| work.phase.batch())
            .map(|batch| {
                (
                    BatchKey::new(batch),
                    SeenReceipt::Terminal { at_bound: true },
                )
            });
    }

    /// Keep only facts still usable by the replacement row. Use `default`
    /// instead after restart, failed writes or reloads.
    pub fn retain_for(&mut self, record: &Record) {
        if self.identity.as_ref() != Some(&record.identity) {
            *self = Self {
                identity: Some(record.identity.clone()),
                ..Self::default()
            };
        }
        let batch = record.state.work().and_then(|work| work.phase.batch());
        let outer_withdrawal_still_applies = match &record.state {
            RowState::Live { work } => work.reset_pending,
            RowState::EditFence { .. } | RowState::AbsenceFence { .. } => true,
            RowState::Absent {} => false,
        };
        self.withdrawn.retain(|revision| {
            if *revision == record.revision {
                outer_withdrawal_still_applies
            } else {
                batch.is_some_and(|batch| batch.revision == *revision)
            }
        });
        if self.seen(record, batch).is_none() {
            self.receipt = None;
        }
        if !batch.is_some_and(|batch| self.probing(record, batch)) {
            self.probe = None;
        }
    }

    fn withdrew(&self, record: &Record, revision: Revision) -> bool {
        self.identity.as_ref() == Some(&record.identity) && self.withdrawn.contains(&revision)
    }

    fn seen(&self, record: &Record, batch: Option<&PendingBatch>) -> Option<SeenReceipt> {
        let (key, seen) = self.receipt.as_ref()?;
        (self.identity.as_ref() == Some(&record.identity) && key.matches(batch?)).then_some(*seen)
    }

    fn probing(&self, record: &Record, batch: &PendingBatch) -> bool {
        matches!(&record.state, RowState::Live { work } if !work.reset_pending
            && matches!(work.phase, Phase::Previous { .. }))
            && self.identity.as_ref() == Some(&record.identity)
            && self.probe.as_ref().is_some_and(|key| {
                key.outer == record.revision
                    && key.batch.matches(batch)
                    && Some(key.disposition) == batch.disposition
            })
    }
}

pub(super) struct Outcome {
    pub transition: Transition,
    /// Install only after a required replacement is durably committed.
    pub progress: Progress,
}

fn outcome(record: &Record, mut progress: Progress, transition: Transition) -> Outcome {
    progress.retain_for(transition.replacement.as_ref().unwrap_or(record));
    Outcome {
        transition,
        progress,
    }
}

/// Plan only once authority for fence work is current. Fenced withdrawals use
/// the committed identity, not the route in the snapshot.
pub(super) fn next_action(
    record: &Record,
    route: Option<&Assignment>,
    progress: &Progress,
    now_ms: i64,
) -> Transition {
    let work = record
        .state
        .work()
        .expect("fence work requires a live or fenced row");
    let edit = matches!(record.state, RowState::EditFence { .. });
    let absence = matches!(record.state, RowState::AbsenceFence { .. });
    let previous = matches!(work.phase, Phase::Previous { .. });
    let batch = work.phase.batch();
    let (terminal, proof_read) = if let Some(batch) = batch {
        let at_bound = match age(batch.time, now_ms) {
            Age::ClockBehind => return Transition::retry(Next::ReconcileFence),
            Age::AtOrBeyondProofBound => true,
            _ => false,
        };
        match progress.seen(record, Some(batch)) {
            Some(SeenReceipt::ReadAgain) => return Transition::next(Next::ReadReceipt),
            Some(SeenReceipt::Terminal { at_bound: read }) if !at_bound || read => (true, read),
            Some(SeenReceipt::Waiting { at_bound: read }) if !at_bound || read => (false, read),
            _ if at_bound => return Transition::next(Next::ReadReceipt),
            _ if batch.disposition.is_some() || matches!(work.phase, Phase::Discarding { .. }) => {
                (true, false)
            }
            Some(SeenReceipt::CloseUnknown) => return Transition::next(Next::Close),
            _ => return Transition::next(Next::ReadReceipt),
        }
    } else {
        (true, false)
    };

    let withdraw = |revision| {
        Transition::next(Next::Withdraw {
            revision,
            proof_read,
        })
    };
    if (edit || absence) && !progress.withdrew(record, record.revision) {
        return withdraw(record.revision);
    }
    if let Some(batch) = batch {
        let needs_tuple_withdraw =
            (previous && (!edit || work.reset_pending)) || (work.reset_pending && !terminal);
        if needs_tuple_withdraw && !progress.withdrew(record, batch.revision) {
            return withdraw(batch.revision);
        }
    }
    // An edit can carry a waiting tuple into Previous. Absence and reset have
    // no such continuation and must wait for the definitive receipt.
    if !terminal && (!edit || work.reset_pending) {
        return Transition::next(Next::ReadReceipt);
    }
    if edit {
        return finish_edit(record, route, work);
    }
    if absence {
        let mut after = record.clone();
        after.state = RowState::Absent {};
        prune_debits(&mut after.debits, now_ms);
        let next = if route.is_some() {
            Next::ReconcileSnapshotRow
        } else {
            Next::AwaitSnapshot
        };
        let mut step = Transition::next(next).with_record(record, after);
        if work.reset_pending {
            step = step.report(Report::PositionReset);
        }
        return step;
    }
    if work.reset_pending {
        return finish_reset(record);
    }
    let batch = batch.expect("live reconciliation without a reset requires Previous");
    Transition::next(if progress.probing(record, batch) {
        Next::ProbePrevious
    } else {
        Next::SettlePrevious
    })
}

fn finish_edit(record: &Record, route: Option<&Assignment>, work: &Work) -> Transition {
    let mut next_work = Work::default();
    if !work.reset_pending
        && let Some(batch) = work.phase.batch()
    {
        next_work.phase = Phase::Previous {
            batch: batch.clone(),
        };
    }
    let route = match route {
        Some(route) if route.identity == record.identity && route.revision > record.revision => {
            route
        }
        _ => {
            let reason = route
                .and_then(|route| incompatible(record, route))
                .unwrap_or(Suspension::EditRevisionNotCurrent);
            return Transition::next(Next::AwaitSnapshot).report(Report::Suspended(reason));
        }
    };
    let next = if matches!(next_work.phase, Phase::Previous { .. }) {
        Next::ReconcileFence
    } else {
        Next::Draw
    };
    let mut after = record.clone();
    after.revision = route.revision;
    after.state = RowState::Live { work: next_work };
    let step = Transition::next(next).with_record(record, after);
    if work.reset_pending {
        step.report(Report::PositionReset)
    } else {
        step
    }
}

fn finish_reset(record: &Record) -> Transition {
    let mut after = record.clone();
    *after.state.work_mut().expect("reset requires work") = Work::default();
    Transition::next(Next::Draw)
        .with_record(record, after)
        .report(Report::PositionReset)
}

/// Handle a typed reset on a current source call. If anything is unresolved,
/// commit the pending reset before starting receipt reconciliation.
pub(super) fn begin_reset(record: &Record, progress: &Progress, now_ms: i64) -> Outcome {
    let RowState::Live { work } = &record.state else {
        unreachable!("only a live route can receive a source reset");
    };
    let Some(_) = work.phase.batch() else {
        let step = if work.safe_position.is_none() {
            Transition::retry(Next::Draw)
        } else {
            finish_reset(record)
        };
        return outcome(record, progress.clone(), step);
    };
    let mut pending = record.clone();
    pending.state.work_mut().unwrap().reset_pending = true;
    let planned = next_action(&pending, None, progress, now_ms);
    // If a committed terminal decision already suffices, there is no reset
    // work to resume after a crash. Clear the row in a single commit.
    let step = if planned.report == Some(Report::PositionReset) {
        finish_reset(record)
    } else {
        planned.with_record(record, pending)
    };
    outcome(record, progress.clone(), step)
}

pub(super) fn on_read(
    record: &Record,
    progress: &Progress,
    answer: Result<ReadAnswer, Unavailable>,
    now_ms: i64,
) -> Outcome {
    match answer {
        Ok(answer) => on_receipt(record, progress, answer, false, now_ms),
        Err(_) => outcome(
            record,
            reread(record, progress),
            Transition::retry(Next::ReadReceipt),
        ),
    }
}

fn reread(record: &Record, progress: &Progress) -> Progress {
    let mut progress = progress.clone();
    progress.retain_for(record);
    progress.receipt = record
        .state
        .work()
        .and_then(|work| work.phase.batch())
        .map(|batch| (BatchKey::new(batch), SeenReceipt::ReadAgain));
    progress
}

pub(super) fn on_close(
    record: &Record,
    progress: &Progress,
    answer: Result<CloseAnswer, Unavailable>,
    now_ms: i64,
) -> Outcome {
    let answer = match answer {
        Ok(CloseAnswer::Receipt(receipt)) => ReadAnswer::Receipt(receipt),
        Ok(CloseAnswer::Closed) => ReadAnswer::Closed,
        Ok(CloseAnswer::BatchConflict) => {
            return outcome(
                record,
                reread(record, progress),
                Transition::retry(Next::ReadReceipt)
                    .report(Report::Suspended(Suspension::CloseConflict)),
            );
        }
        Ok(CloseAnswer::Unknown) | Err(_) => {
            return outcome(
                record,
                progress.clone(),
                Transition::retry(Next::ReconcileFence),
            );
        }
    };
    on_receipt(record, progress, answer, true, now_ms)
}

fn on_receipt(
    record: &Record,
    progress: &Progress,
    answer: ReadAnswer,
    from_close: bool,
    now_ms: i64,
) -> Outcome {
    let work = record.state.work().unwrap();
    let batch = work.phase.batch().expect("receipt requires a tuple");
    let mut progress = progress.clone();
    progress.retain_for(record);
    let effect = match reconcile_receipt(record, answer, from_close, now_ms) {
        Ok(effect) => effect,
        Err(error) => {
            return outcome(
                record,
                reread(record, &progress),
                Transition::refuse(Next::ReadReceipt, error),
            );
        }
    };
    let proof_read = effect.proof_read;
    let mut step = match effect.status {
        ReceiptStatus::Expired => {
            progress.receipt = None;
            let next = if matches!(record.state, RowState::Live { .. }) {
                Next::Draw
            } else {
                Next::ReconcileFence
            };
            Transition::next(next).report(Report::ReceiptExpired)
        }
        ReceiptStatus::ContradictoryClosed => {
            progress.receipt = Some((BatchKey::new(batch), SeenReceipt::ReadAgain));
            Transition::retry(Next::ReadReceipt)
                .report(Report::Suspended(Suspension::ClosedAfterAcceptance))
        }
        ReceiptStatus::Unknown => {
            if !batch.acceptance_recorded
                && batch.disposition.is_none()
                && !matches!(work.phase, Phase::Discarding { .. })
            {
                progress.receipt = Some((BatchKey::new(batch), SeenReceipt::CloseUnknown));
                Transition::next(Next::ReconcileFence)
            } else {
                progress.receipt = Some((BatchKey::new(batch), SeenReceipt::ReadAgain));
                Transition::retry(Next::ReadReceipt)
            }
        }
        ReceiptStatus::Waiting { .. } | ReceiptStatus::Terminal => {
            let seen = if effect.status == ReceiptStatus::Terminal {
                SeenReceipt::Terminal {
                    at_bound: proof_read,
                }
            } else {
                SeenReceipt::Waiting {
                    at_bound: proof_read,
                }
            };
            progress.receipt = Some((BatchKey::new(batch), seen));
            if matches!(seen, SeenReceipt::Waiting { .. })
                && progress.withdrew(record, batch.revision)
            {
                Transition::retry(Next::ReconcileFence)
            } else {
                Transition::next(Next::ReconcileFence)
            }
        }
    };
    step.replacement = effect.replacement;
    outcome(record, progress, step)
}

pub(super) fn withdraw_request(record: &Record, revision: Revision) -> WithdrawRequest<'_> {
    WithdrawRequest {
        assignment_id: &record.identity.assignment_id,
        revision,
    }
}

pub(super) fn on_withdraw(
    record: &Record,
    route: Option<&Assignment>,
    progress: &Progress,
    revision: Revision,
    answer: Result<WithdrawDone, Unavailable>,
    now_ms: i64,
) -> Outcome {
    let mut progress = progress.clone();
    progress.retain_for(record);
    let step = if answer.is_ok() {
        if !progress.withdrew(record, revision) {
            progress.withdrawn.push(revision);
        }
        let mut step = next_action(record, route, &progress, now_ms);
        if step.next == Next::ReadReceipt {
            step.backoff = true;
        }
        step
    } else {
        Transition::retry(Next::ReconcileFence)
    };
    outcome(record, progress, step)
}

/// Dispatch only after the driver checks current snapshot authority and retry
/// time. The request itself rechecks phase, tuple, withdrawal and receipt age.
pub(super) fn previous_source_request<'a>(
    record: &'a Record,
    route: &'a Assignment,
    progress: &Progress,
    now_ms: i64,
) -> Option<(SourceCall, SourceRequest<'a>)> {
    let RowState::Live { work } = &record.state else {
        return None;
    };
    let Phase::Previous { batch } = &work.phase else {
        return None;
    };
    if work.reset_pending || route.identity != record.identity || route.revision != record.revision
    {
        return None;
    }
    match next_action(record, Some(route), progress, now_ms).next {
        Next::ProbePrevious => Some((
            SourceCall::ProbePrevious,
            SourceRequest::read(route, None, None).ok()?,
        )),
        Next::SettlePrevious => Some((
            SourceCall::SettlePrevious,
            SourceRequest::settle_previous(route, batch.tuple(), batch.disposition?).ok()?,
        )),
        _ => None,
    }
}

pub(super) fn on_previous_source(
    record: &Record,
    route: &Assignment,
    progress: &Progress,
    call: SourceCall,
    answer: Result<SourceAnswer, Unavailable>,
    now_ms: i64,
) -> Outcome {
    let batch = record
        .state
        .work()
        .and_then(|work| work.phase.batch())
        .expect("a Previous source request requires a tuple");
    let mut progress = progress.clone();
    progress.retain_for(record);
    // A terminal receipt at the proof bound authorizes one source attempt.
    // A reset returned by that attempt can still use the same evidence.
    if matches!(answer, Ok(SourceAnswer::PositionReset)) {
        return begin_reset(record, &progress, now_ms);
    }
    progress.receipt = None;
    let reply = match answer {
        Ok(answer) => match validate_source(record, call, answer, now_ms) {
            Ok(reply) => reply,
            Err(error) => {
                return outcome(
                    record,
                    progress,
                    Transition::refuse(Next::ReconcileFence, error),
                );
            }
        },
        Err(_) => return outcome(record, progress, Transition::retry(Next::ReconcileFence)),
    };
    let step = match reply {
        SourceReply::Batch(batch) => save_batch(record, route, batch, now_ms),
        SourceReply::Nothing { position, more } => save_nothing(record, position, more),
        SourceReply::Changed(changed) if changed.tuple() == batch.tuple() => {
            progress.probe = None;
            Transition::retry(Next::ReconcileFence)
        }
        SourceReply::Changed(changed) => save_changed(record, changed),
        SourceReply::SettlementRefused => {
            progress.probe = Some(SettlementKey {
                outer: record.revision,
                batch: BatchKey::new(batch),
                disposition: batch
                    .disposition
                    .expect("settlement requires a disposition"),
            });
            Transition::next(Next::ReconcileFence)
        }
        SourceReply::StaleRevision => Transition::retry(Next::RefreshSnapshot),
        SourceReply::NotNow => Transition::retry(Next::ReconcileFence),
        SourceReply::PositionReset => unreachable!("handled before consuming receipt evidence"),
    };
    outcome(record, progress, step)
}

#[cfg(test)]
#[path = "fences_tests.rs"]
mod tests;
