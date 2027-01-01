//! Pure outcomes: the driver commits the replacement before applying the next action.

use super::policy::{Age, BatchTime, age, batch_id, record_acceptance, submit_fingerprint};
use super::record::{PendingBatch, Phase, Record, RowState, Work, valid_hash};
use super::types::{
    Assignment, Batch, BatchTuple, CloseAnswer, Delivery, Disposition, ReadAnswer, Receipt,
    Revision, SourceAnswer, SourceRequest, SubmitAnswer, SubmitRequest, Unavailable,
    ValidationError, WithdrawDone, valid_opaque, valid_time, valid_utc_ms,
};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Next {
    Idle,
    Draw,
    Revalidate,
    /// Keep these frozen contents in memory and read the intent's receipt.
    ReadIntent(Batch),
    SubmitGate,
    /// Replace the held contents only after successful revalidation.
    Revalidated(Batch),
    ReadReceipt,
    /// Drop the held contents and read again. An immediate read may bypass retry once.
    ReconcileSubmit {
        immediate: bool,
    },
    ReadAtEligibility,
    ReadAfterInterval,
    ReadBlocker(String),
    RetryBlocker,
    RefreshSnapshot,
    Close,
    Discard {
        proof_read: bool,
    },
    Withdraw {
        revision: Revision,
        proof_read: bool,
    },
    PositionReset,
    ReconcileFence,
    SettlePrevious,
    ProbePrevious,
    AwaitSnapshot,
    ReconcileSnapshotRow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Report {
    RefusedAnswer(ValidationError),
    ReceiptExpired,
    PositionReset,
    Suspended(Suspension),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suspension {
    ClosedAfterAcceptance,
    CloseConflict,
    ForeignComputer,
    IdentityChanged,
    RevisionRegressed,
    EditRevisionNotCurrent,
    MalformedRecord,
    RecordUnavailable,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Transition {
    pub replacement: Option<Record>,
    pub next: Next,
    pub backoff: bool,
    /// A valid draw resets escalation even if its record does not change.
    pub reset_draw_backoff: bool,
    pub report: Option<Report>,
}

impl Transition {
    pub(super) fn next(next: Next) -> Self {
        Self {
            replacement: None,
            next,
            backoff: false,
            reset_draw_backoff: false,
            report: None,
        }
    }

    pub(super) fn with_record(mut self, before: &Record, after: Record) -> Self {
        if *before != after {
            self.replacement = Some(after);
        }
        self
    }

    pub(super) fn retry(next: Next) -> Self {
        Self {
            backoff: true,
            ..Self::next(next)
        }
    }

    pub(super) fn report(mut self, report: Report) -> Self {
        self.report = Some(report);
        self
    }

    pub(super) fn refuse(next: Next, error: ValidationError) -> Self {
        Self::retry(next).report(Report::RefusedAnswer(error))
    }
}

fn work(record: &Record) -> &Work {
    record
        .state
        .work()
        .expect("transition requires an active record")
}

fn change_work(record: &Record, change: impl FnOnce(&mut Work)) -> Record {
    let mut next = record.clone();
    change(
        next.state
            .work_mut()
            .expect("transition requires an active record"),
    );
    next
}

fn with_phase(record: &Record, phase: Phase) -> Record {
    change_work(record, |work| work.phase = phase)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourceCall {
    Draw,
    Revalidate,
    Discard,
    SettlePrevious,
    ProbePrevious,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SourceReply {
    Batch(Batch),
    Nothing {
        position: Option<String>,
        more: bool,
    },
    /// The tuple was validated and its retained time was preserved, if known.
    Changed(PendingBatch),
    PositionReset,
    StaleRevision,
    SettlementRefused,
    NotNow,
}

pub(super) fn validate_source(
    record: &Record,
    call: SourceCall,
    answer: SourceAnswer,
    now_ms: i64,
) -> Result<SourceReply, ValidationError> {
    let work = work(record);
    let safe_position = work.safe_position.as_deref();
    let retained = work.phase.batch();
    match answer {
        SourceAnswer::Batch(batch) => {
            batch.validate(now_ms)?;
            if safe_position == Some(batch.position.as_str()) {
                return Err(ValidationError::NoPositionProgress);
            }
            if matches!(
                call,
                SourceCall::Discard | SourceCall::SettlePrevious | SourceCall::ProbePrevious
            ) && retained.is_some_and(|old| old.batch_ref == batch.batch_ref)
            {
                return Err(ValidationError::ReusedBatchRef);
            }
            Ok(SourceReply::Batch(batch))
        }
        SourceAnswer::Nothing { position, more } => {
            let requested = match call {
                SourceCall::SettlePrevious | SourceCall::ProbePrevious => None,
                _ => safe_position,
            };
            if position.as_deref().is_none_or(valid_opaque)
                && (requested.is_none() || position.is_some())
            {
                if more && position.as_deref() == requested {
                    return Err(ValidationError::NoPositionProgress);
                }
                Ok(SourceReply::Nothing { position, more })
            } else {
                Err(ValidationError::InvalidPosition)
            }
        }
        SourceAnswer::BatchChanged(changed) => {
            let tuple = changed.tuple(record.revision)?;
            if let Some(safe_position) = safe_position {
                if tuple.revision != record.revision {
                    return Err(ValidationError::InvalidRevision);
                }
                if tuple.position == safe_position {
                    return Err(ValidationError::NoPositionProgress);
                }
            }
            if let Some(old) = retained.filter(|old| old.batch_ref == tuple.batch_ref) {
                if old.tuple() != tuple {
                    return Err(ValidationError::ReusedBatchRef);
                }
                return Ok(SourceReply::Changed(old.clone()));
            }
            if !valid_utc_ms(now_ms) {
                return Err(ValidationError::InvalidTime);
            }
            Ok(SourceReply::Changed(pending(
                record,
                tuple,
                BatchTime::FirstObservedAt(now_ms),
            )))
        }
        SourceAnswer::PositionReset => Ok(SourceReply::PositionReset),
        SourceAnswer::StaleRevision => Ok(SourceReply::StaleRevision),
        SourceAnswer::SettlementRefused if call == SourceCall::SettlePrevious => {
            Ok(SourceReply::SettlementRefused)
        }
        SourceAnswer::SettlementRefused => Err(ValidationError::UnexpectedSettlementRefusal),
        SourceAnswer::NotNow => Ok(SourceReply::NotNow),
    }
}

fn pending(record: &Record, tuple: BatchTuple<'_>, time: BatchTime) -> PendingBatch {
    let batch_id = batch_id(&record.identity, tuple);
    PendingBatch {
        revision: tuple.revision,
        position: tuple.position.to_owned(),
        batch_ref: tuple.batch_ref.to_owned(),
        acceptance_recorded: record.debits.iter().any(|debit| debit.batch_id == batch_id),
        batch_id,
        fingerprint: None,
        time,
        disposition: None,
    }
}

fn checked_batch(record: &Record, route: &Assignment, batch: &Batch, now_ms: i64) -> PendingBatch {
    let tuple = BatchTuple {
        revision: record.revision,
        position: &batch.position,
        batch_ref: &batch.batch_ref,
    };
    let mut saved = pending(record, tuple, BatchTime::CheckedAt(batch.checked_at_ms));
    let request = SubmitRequest::new(&saved.batch_id, route, batch, now_ms)
        .expect("batch and route were validated before saving");
    saved.fingerprint = Some(submit_fingerprint(&request));
    saved
}

/// Apply a valid batch returned by a draw or a resolved discard/settlement.
pub(super) fn save_batch(
    record: &Record,
    route: &Assignment,
    batch: Batch,
    now_ms: i64,
) -> Transition {
    let saved = checked_batch(record, route, &batch, now_ms);
    let (phase, next) = if saved.acceptance_recorded {
        (
            Phase::Accepted {
                batch: saved,
                obsolete: false,
            },
            Next::ReadReceipt,
        )
    } else {
        (Phase::Intent { batch: saved }, Next::ReadIntent(batch))
    };
    Transition::next(next).with_record(record, with_phase(record, phase))
}

/// Apply a validated replacement tuple. A repeated discard/settlement tuple
/// does not call this helper; it must retain its phase and disposition.
pub(super) fn save_changed(record: &Record, batch: PendingBatch) -> Transition {
    let (phase, next) = if batch.revision < record.revision {
        (Phase::Previous { batch }, Next::ReadReceipt)
    } else if batch.acceptance_recorded {
        (
            Phase::Accepted {
                batch,
                obsolete: true,
            },
            Next::ReadReceipt,
        )
    } else {
        (Phase::Closing { batch }, Next::Close)
    };
    Transition::next(next).with_record(record, with_phase(record, phase))
}

pub(super) fn save_nothing(record: &Record, position: Option<String>, more: bool) -> Transition {
    let after = change_work(record, |work| {
        work.phase = Phase::Idle {};
        work.safe_position = position;
    });
    Transition::next(if more { Next::Draw } else { Next::Idle }).with_record(record, after)
}

fn to_closing(record: &Record, batch: &PendingBatch) -> Transition {
    let after = with_phase(
        record,
        Phase::Closing {
            batch: batch.clone(),
        },
    );
    Transition::next(Next::Close).with_record(record, after)
}

/// Build the normal read from committed facts, never from the pending position.
/// The driver separately gates dispatch on authority, time and retry state.
pub(super) fn current_source_request<'a>(
    record: &'a Record,
    route: &'a Assignment,
) -> Option<SourceRequest<'a>> {
    let RowState::Live { work } = &record.state else {
        return None;
    };
    if work.reset_pending || route.identity != record.identity || route.revision != record.revision
    {
        return None;
    }
    let discard = match &work.phase {
        Phase::Idle {} | Phase::Intent { .. } => None,
        Phase::Discarding { batch } => Some(batch.batch_ref.as_str()),
        _ => return None,
    };
    SourceRequest::read(route, work.safe_position.as_deref(), discard).ok()
}

/// Consume the response to a current-revision draw, revalidation or discard.
/// Fences and reset own dispatch while the row cannot use the source normally.
pub(super) fn on_current_source(
    record: &Record,
    route: &Assignment,
    answer: Result<SourceAnswer, Unavailable>,
    now_ms: i64,
) -> Transition {
    let phase = &work(record).phase;
    let (call, retry) = match phase {
        Phase::Idle {} => (SourceCall::Draw, Next::Draw),
        Phase::Intent { .. } => (SourceCall::Revalidate, Next::Revalidate),
        Phase::Discarding { .. } => (SourceCall::Discard, Next::Discard { proof_read: false }),
        _ => unreachable!("only a current source call has a current source outcome"),
    };
    let Ok(answer) = answer else {
        return Transition::retry(retry);
    };
    let reply = match validate_source(record, call, answer, now_ms) {
        Ok(reply) => reply,
        Err(error) => return Transition::refuse(retry, error),
    };
    match reply {
        SourceReply::PositionReset => return Transition::next(Next::PositionReset),
        SourceReply::StaleRevision => return Transition::retry(Next::RefreshSnapshot),
        SourceReply::NotNow => return Transition::retry(retry),
        _ => {}
    }
    if let Phase::Intent { batch: held } = phase {
        if let SourceReply::Batch(batch) = reply {
            let checked = checked_batch(record, route, &batch, now_ms);
            if checked.batch_id == held.batch_id && checked.fingerprint == held.fingerprint {
                return Transition::next(Next::Revalidated(batch));
            }
        }
        return to_closing(record, held);
    }
    let reset_draw_backoff = call == SourceCall::Draw
        && matches!(reply, SourceReply::Batch(_) | SourceReply::Nothing { .. });
    let mut transition = match reply {
        SourceReply::Batch(batch) => save_batch(record, route, batch, now_ms),
        SourceReply::Nothing { position, more } => save_nothing(record, position, more),
        SourceReply::Changed(changed) => {
            if phase
                .batch()
                .is_some_and(|old| old.tuple() == changed.tuple())
            {
                return Transition::retry(retry);
            }
            save_changed(record, changed)
        }
        _ => unreachable!("control outcomes never replace a source tuple"),
    };
    transition.reset_draw_backoff = reset_draw_backoff;
    transition
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AgeGate {
    Ready,
    ReadReceipt,
    ClockBehind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GuardedAction {
    SubmitOrRevalidate,
    Close,
    Settle { proof_read: bool },
}

/// Use before submit/revalidation, close, discard or settlement. `proof_read`
/// is fresh terminal evidence for this tuple, obtained at or beyond the bound;
/// a durable disposition alone is not evidence that the receipt still exists.
pub(super) fn age_gate(batch: &PendingBatch, now_ms: i64, action: GuardedAction) -> AgeGate {
    match (age(batch.time, now_ms), action) {
        (Age::ClockBehind, _) => AgeGate::ClockBehind,
        (Age::AtOrBeyondProofBound, GuardedAction::Settle { proof_read: true }) => AgeGate::Ready,
        (Age::AtOrBeyondProofBound, _)
        | (Age::BeforeProofBound, GuardedAction::SubmitOrRevalidate) => AgeGate::ReadReceipt,
        _ => AgeGate::Ready,
    }
}

pub(super) fn obsolete_at_ms(record: &Record) -> Option<i64> {
    match work(record).phase {
        Phase::Accepted {
            ref batch,
            obsolete: false,
        } => batch.time.source_expires_at_ms(),
        _ => None,
    }
}

/// Commit obsolescence at the source age limit independently of the read cadence.
/// The proof-bound read takes precedence if both deadlines have passed.
pub(super) fn mark_obsolete(record: &Record, now_ms: i64) -> Option<Transition> {
    let Phase::Accepted {
        batch,
        obsolete: false,
    } = &work(record).phase
    else {
        return None;
    };
    if age(batch.time, now_ms) != Age::BeforeProofBound || obsolete_at_ms(record)? > now_ms {
        return None;
    }
    let phase = Phase::Accepted {
        batch: batch.clone(),
        obsolete: true,
    };
    Some(Transition::next(Next::ReadReceipt).with_record(record, with_phase(record, phase)))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReceiptStatus {
    Unknown,
    ContradictoryClosed,
    Expired,
    Waiting { revision: Revision, obsolete: bool },
    Terminal,
}

pub(super) struct ReceiptEffect {
    pub replacement: Option<Record>,
    pub status: ReceiptStatus,
    pub proof_read: bool,
}

/// Interpret an authoritative receipt before choosing the next operation.
/// Fences, Previous and reset consume the same evidence without applying the
/// ordinary delivery/withdrawal transitions to the current source position.
pub(super) fn reconcile_receipt(
    record: &Record,
    answer: ReadAnswer,
    from_close: bool,
    now_ms: i64,
) -> Result<ReceiptEffect, ValidationError> {
    let phase = &work(record).phase;
    let Some(batch) = phase.batch() else {
        unreachable!("receipt requires a tuple")
    };
    let batch_age = age(batch.time, now_ms);
    let proof_read = batch_age == Age::AtOrBeyondProofBound;
    let fenced = !matches!(record.state, RowState::Live { .. });
    let previous = matches!(phase, Phase::Previous { .. });
    let reset = work(record).reset_pending;
    let mut next_record = record.clone();
    let mut batch = batch.clone();
    let status = match answer {
        ReadAnswer::Unknown | ReadAnswer::Closed
            if proof_read
                && (matches!(answer, ReadAnswer::Unknown) || batch.acceptance_recorded) =>
        {
            next_record = change_work(record, |work| *work = Work::default());
            ReceiptStatus::Expired
        }
        ReadAnswer::Unknown => ReceiptStatus::Unknown,
        ReadAnswer::Closed if batch.acceptance_recorded => ReceiptStatus::ContradictoryClosed,
        ReadAnswer::Closed => {
            if fenced || previous {
                batch.disposition = Some(Disposition::Discard);
            }
            next_record = with_phase(
                record,
                if previous {
                    Phase::Previous { batch }
                } else {
                    Phase::Discarding { batch }
                },
            );
            ReceiptStatus::Terminal
        }
        ReadAnswer::Receipt(receipt) => {
            if !valid_time(receipt.accepted_at_ms, now_ms) {
                return Err(ValidationError::InvalidTime);
            }
            if !batch.acceptance_recorded {
                record_acceptance(
                    &mut next_record.debits,
                    &batch.batch_id,
                    receipt.accepted_at_ms,
                    now_ms,
                )?;
                batch.acceptance_recorded = true;
            }
            let obsolete = from_close
                || proof_read
                || matches!(
                    phase,
                    Phase::Closing { .. } | Phase::Accepted { obsolete: true, .. }
                )
                || batch
                    .time
                    .source_expires_at_ms()
                    .is_some_and(|end| now_ms >= end);
            let next_work = next_record
                .state
                .work_mut()
                .expect("receipt requires an active record");
            let revision = batch.revision;
            next_work.phase = match receipt.delivery {
                Delivery::Waiting if previous => Phase::Previous { batch },
                Delivery::Waiting => Phase::Accepted { batch, obsolete },
                Delivery::Delivered if !fenced && !previous && !reset => {
                    next_work.safe_position = Some(batch.position);
                    Phase::Idle {}
                }
                Delivery::Withdrawn if !fenced && !previous && !reset => {
                    Phase::Discarding { batch }
                }
                terminal => {
                    if fenced || previous {
                        batch.disposition = Some(if terminal == Delivery::Delivered {
                            Disposition::Accepted
                        } else {
                            Disposition::Discard
                        });
                    }
                    if previous {
                        Phase::Previous { batch }
                    } else {
                        Phase::Accepted { batch, obsolete }
                    }
                }
            };
            match receipt.delivery {
                Delivery::Waiting => ReceiptStatus::Waiting { revision, obsolete },
                Delivery::Delivered | Delivery::Withdrawn => ReceiptStatus::Terminal,
            }
        }
    };
    Ok(ReceiptEffect {
        replacement: (next_record != *record).then_some(next_record),
        status,
        proof_read,
    })
}

fn current_receipt(
    record: &Record,
    answer: ReadAnswer,
    from_close: bool,
    withdrew_obsolete: bool,
    now_ms: i64,
) -> Transition {
    let effect = match reconcile_receipt(record, answer, from_close, now_ms) {
        Ok(effect) => effect,
        Err(error) => return Transition::refuse(Next::ReadReceipt, error),
    };
    let proof_read = effect.proof_read;
    let transition = match effect.status {
        ReceiptStatus::Expired => Transition::next(Next::Draw).report(Report::ReceiptExpired),
        ReceiptStatus::ContradictoryClosed => Transition::retry(Next::ReadReceipt)
            .report(Report::Suspended(Suspension::ClosedAfterAcceptance)),
        ReceiptStatus::Waiting {
            revision,
            obsolete: true,
        } if !withdrew_obsolete => Transition::next(Next::Withdraw {
            revision,
            proof_read,
        }),
        ReceiptStatus::Waiting { obsolete: true, .. } => Transition::retry(Next::ReadReceipt),
        ReceiptStatus::Waiting {
            obsolete: false, ..
        } => Transition::next(Next::ReadAfterInterval),
        ReceiptStatus::Terminal => {
            let after = effect.replacement.as_ref().unwrap_or(record);
            Transition::next(match work(after).phase {
                Phase::Idle {} => Next::Draw,
                Phase::Discarding { .. } => Next::Discard { proof_read },
                _ => unreachable!("ordinary terminal receipt must draw or discard"),
            })
        }
        ReceiptStatus::Unknown => {
            return match work(record).phase {
                Phase::Intent { ref batch } => match age(batch.time, now_ms) {
                    Age::UnderThirtyDays => Transition::next(Next::SubmitGate),
                    Age::BeforeProofBound => to_closing(record, batch),
                    _ => Transition::retry(Next::ReadReceipt),
                },
                _ => Transition::retry(if from_close {
                    Next::Close
                } else {
                    Next::ReadReceipt
                }),
            };
        }
    };
    Transition {
        replacement: effect.replacement,
        ..transition
    }
}

/// `withdrew_obsolete` is true only after a successful withdrawal of this
/// tuple's revision by this process; it is false after a restart.
pub(super) fn on_current_read(
    record: &Record,
    answer: Result<ReadAnswer, Unavailable>,
    withdrew_obsolete: bool,
    now_ms: i64,
) -> Transition {
    match answer {
        Ok(answer) => current_receipt(record, answer, false, withdrew_obsolete, now_ms),
        Err(_) => Transition::retry(Next::ReadReceipt),
    }
}

pub(super) fn on_close(
    record: &Record,
    answer: Result<CloseAnswer, Unavailable>,
    now_ms: i64,
) -> Transition {
    let read = match answer {
        Ok(CloseAnswer::Receipt(receipt)) => ReadAnswer::Receipt(receipt),
        Ok(CloseAnswer::Closed) => ReadAnswer::Closed,
        Ok(CloseAnswer::BatchConflict) => {
            return Transition::retry(Next::ReadReceipt)
                .report(Report::Suspended(Suspension::CloseConflict));
        }
        Ok(CloseAnswer::Unknown) | Err(_) => return Transition::retry(Next::Close),
    };
    current_receipt(record, read, true, false, now_ms)
}

pub(super) fn on_submit(
    record: &Record,
    answer: Result<SubmitAnswer, Unavailable>,
    now_ms: i64,
) -> Transition {
    let Phase::Intent { batch } = &work(record).phase else {
        unreachable!("submit requires intent")
    };
    match answer {
        Ok(SubmitAnswer::Accepted { accepted_at_ms, .. }) => {
            let receipt = Receipt {
                accepted_at_ms,
                delivery: Delivery::Waiting,
            };
            let mut effect =
                current_receipt(record, ReadAnswer::Receipt(receipt), false, false, now_ms);
            effect.next = if effect.report.is_some() {
                Next::ReconcileSubmit { immediate: false }
            } else if matches!(effect.next, Next::Withdraw { .. }) {
                // The batch expired during submit. Acceptance alone does not
                // tell us whether the notice is still waiting or was delivered.
                Next::ReadReceipt
            } else {
                Next::ReadAtEligibility
            };
            effect
        }
        Ok(SubmitAnswer::Closed) => {
            current_receipt(record, ReadAnswer::Closed, false, false, now_ms)
        }
        Ok(SubmitAnswer::EarlierWaiting { batch_id }) if !valid_hash(&batch_id) => {
            Transition::refuse(
                Next::ReconcileSubmit { immediate: false },
                ValidationError::InvalidBatchId,
            )
        }
        Ok(SubmitAnswer::EarlierWaiting { batch_id }) if batch_id != batch.batch_id => {
            Transition::next(Next::ReadBlocker(batch_id))
        }
        Ok(SubmitAnswer::EarlierWaiting { .. }) | Err(_) => {
            Transition::retry(Next::ReconcileSubmit { immediate: true })
        }
        Ok(SubmitAnswer::AssignmentNotCurrent | SubmitAnswer::AssignmentsUnknown) => {
            Transition::retry(Next::RefreshSnapshot)
        }
        Ok(SubmitAnswer::BatchConflict) => to_closing(record, batch),
    }
}

pub(super) fn on_blocker_read(
    blocker: String,
    answer: Result<ReadAnswer, Unavailable>,
    now_ms: i64,
) -> Transition {
    match answer {
        Ok(ReadAnswer::Receipt(receipt)) if !valid_time(receipt.accepted_at_ms, now_ms) => {
            Transition::refuse(Next::RetryBlocker, ValidationError::InvalidTime)
        }
        Ok(ReadAnswer::Receipt(Receipt {
            delivery: Delivery::Waiting,
            ..
        })) => Transition::next(Next::ReadBlocker(blocker)),
        Ok(_) => Transition::next(Next::Revalidate),
        Err(_) => Transition::retry(Next::RetryBlocker),
    }
}

pub(super) fn on_obsolete_withdraw(
    revision: Revision,
    proof_read: bool,
    answer: Result<WithdrawDone, Unavailable>,
) -> Transition {
    match answer {
        Ok(_) => Transition::retry(Next::ReadReceipt),
        Err(_) => Transition::retry(Next::Withdraw {
            revision,
            proof_read,
        }),
    }
}

#[cfg(test)]
#[path = "transitions_tests.rs"]
mod tests;
