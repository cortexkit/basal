use std::collections::VecDeque;
use std::path::PathBuf;

use super::*;
use crate::mail_notices::{
    AssignmentIdentity, Backoff, BatchChanged, CachedRow, Debit, NOTICE_INTERVAL_MS, Port, Records,
    SnapshotAnswer, Source, SourceOperation, WithdrawRequest, eligible_at_ms,
};
use crate::store::{Durability, Store};

const START: i64 = 123_456;
const DAY: i64 = 86_400_000;
const REVISION: u64 = 9;

fn route() -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: "assignment".into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "computer".into(),
            module_id: "module".into(),
        },
        revision: REVISION.into(),
        address: "notice@example.test".into(),
    }
}

fn live(position: Option<&str>) -> Record {
    let route = route();
    let record = Record::live(route.identity, route.revision);
    change_work(&record, |work| {
        work.safe_position = position.map(str::to_owned)
    })
}

fn batch(position: &str, reference: &str) -> Batch {
    Batch {
        position: position.into(),
        batch_ref: reference.into(),
        count: 2,
        checked_at_ms: START,
    }
}

fn changed(revision: Option<u64>, position: &str, batch_ref: &str) -> SourceAnswer {
    SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: revision.map(Revision::from),
        position: position.into(),
        batch_ref: batch_ref.into(),
    })
}

fn nothing(position: Option<&str>, more: bool) -> SourceAnswer {
    SourceAnswer::Nothing {
        position: position.map(str::to_owned),
        more,
    }
}

fn receipt(delivery: Delivery, accepted_at_ms: i64) -> Receipt {
    Receipt {
        accepted_at_ms,
        delivery,
    }
}

fn intent() -> Record {
    let row = live(Some("safe"));
    save_batch(&row, &route(), batch("pending", "A"), START)
        .replacement
        .unwrap()
}

fn pending_batch(record: &Record) -> &PendingBatch {
    work(record).phase.batch().unwrap()
}

struct Scenario {
    store: Store,
    // Drop the database before removing its directory on Windows.
    _scratch: Scratch,
    records: Records,
    now: i64,
}

impl Scenario {
    fn new(tag: &str, row: Record) -> Self {
        let path = crate::test_support::timestamp_scratch("mail-notice-transitions", tag);
        let store = Store::open(path.join("core.db"), Durability::throwaway()).unwrap();
        let mut records = Records::default();
        records.load(&store).unwrap();
        records.commit(&store, row, START).unwrap();
        Self {
            store,
            _scratch: Scratch(path),
            records,
            now: START,
        }
    }

    fn record(&self) -> &Record {
        let CachedRow::Ready(row) = self.records.row("assignment") else {
            panic!("missing record")
        };
        row
    }

    fn apply(&mut self, step: Transition, next: Next) {
        assert_eq!(step.next, next);
        if let Some(record) = step.replacement {
            self.records.commit(&self.store, record, self.now).unwrap();
        }
        let mut reloaded = Records::default();
        reloaded.load(&self.store).unwrap();
        assert_eq!(reloaded.row("assignment"), CachedRow::Ready(self.record()));
    }

    fn source(&self, port: &mut Script) -> Transition {
        let route = route();
        let request = current_source_request(self.record(), &route).unwrap();
        let response = port.next_batch(request);
        on_current_source(self.record(), &route, response, self.now)
    }

    fn read(&self, port: &mut Script, withdrew: bool) -> Transition {
        let answer = port.read(&pending_batch(self.record()).batch_id);
        on_current_read(self.record(), answer, withdrew, self.now)
    }

    fn submit(&self, port: &mut Script, batch: &Batch) -> Transition {
        let route = route();
        let id = &pending_batch(self.record()).batch_id;
        let answer = port.submit(SubmitRequest::new(id, &route, batch, self.now).unwrap());
        on_submit(self.record(), answer, self.now)
    }

    fn close(&self, port: &mut Script) -> Transition {
        let answer = port.close(&pending_batch(self.record()).batch_id);
        on_close(self.record(), answer, self.now)
    }
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

enum Call {
    Source(
        Option<&'static str>,
        Option<&'static str>,
        Result<SourceAnswer, Unavailable>,
    ),
    Read(String, Result<ReadAnswer, Unavailable>),
    Close(String, Result<CloseAnswer, Unavailable>),
    Submit(String, Result<SubmitAnswer, Unavailable>),
    Withdraw(Revision, Result<WithdrawDone, Unavailable>),
}

struct Script(VecDeque<Call>);

impl Script {
    fn new(calls: impl IntoIterator<Item = Call>) -> Self {
        Self(calls.into_iter().collect())
    }
}

impl Drop for Script {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            assert!(self.0.is_empty(), "scripted port calls left unused");
        }
    }
}

impl Port for Script {
    fn active_snapshot(&mut self) -> Result<SnapshotAnswer, Unavailable> {
        panic!("a pure current-transition test does not dispatch snapshots")
    }

    fn next_batch(&mut self, req: SourceRequest<'_>) -> Result<SourceAnswer, Unavailable> {
        let Some(Call::Source(accepted_position, discard_batch_ref, reply)) = self.0.pop_front()
        else {
            panic!("unexpected source call")
        };
        assert!(req.assignment() == &route());
        assert_eq!(
            req.operation(),
            SourceOperation::Read {
                accepted_position,
                discard_batch_ref
            }
        );
        reply
    }

    fn read(&mut self, id: &str) -> Result<ReadAnswer, Unavailable> {
        let Some(Call::Read(expected, reply)) = self.0.pop_front() else {
            panic!("unexpected receipt read")
        };
        assert_eq!(id, expected);
        reply
    }

    fn close(&mut self, id: &str) -> Result<CloseAnswer, Unavailable> {
        let Some(Call::Close(expected, reply)) = self.0.pop_front() else {
            panic!("unexpected close")
        };
        assert_eq!(id, expected);
        reply
    }

    fn submit(&mut self, req: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        let Some(Call::Submit(id, reply)) = self.0.pop_front() else {
            panic!("unexpected submit")
        };
        assert_eq!(req.batch_id(), id);
        assert!(req.assignment() == &route());
        assert_eq!(
            (req.count(), req.checked_at_ms(), req.reference()),
            (2, START, "A")
        );
        reply
    }

    fn withdraw(&mut self, req: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        let Some(Call::Withdraw(revision, reply)) = self.0.pop_front() else {
            panic!("unexpected withdraw")
        };
        assert_eq!(req.assignment_id, "assignment");
        assert_eq!(req.revision, revision);
        reply
    }
}

#[test]
fn idle_progress_lost_ack_and_null_end() {
    let mut scenario = Scenario::new("idle-progress", live(None));
    let mut port = Script::new([
        Call::Source(None, None, Ok(nothing(None, false))),
        Call::Source(None, None, Ok(nothing(Some("one"), true))),
        Call::Source(Some("one"), None, Err(Unavailable)),
        Call::Source(Some("one"), None, Ok(nothing(Some("one"), false))),
        Call::Source(Some("one"), None, Ok(nothing(Some("two"), false))),
    ]);
    let step = scenario.source(&mut port);
    assert!(step.replacement.is_none() && step.reset_draw_backoff);
    scenario.apply(step, Next::Idle);
    let step = scenario.source(&mut port);
    assert!(step.reset_draw_backoff);
    scenario.apply(step, Next::Draw);
    assert_eq!(
        work(scenario.record()).safe_position.as_deref(),
        Some("one")
    );
    let step = scenario.source(&mut port);
    assert!(step.replacement.is_none() && step.backoff && !step.reset_draw_backoff);
    scenario.apply(step, Next::Draw);
    let step = scenario.source(&mut port);
    assert!(step.replacement.is_none() && step.reset_draw_backoff);
    scenario.apply(step, Next::Idle);
    let step = scenario.source(&mut port);
    scenario.apply(step, Next::Idle);
    assert_eq!(
        work(scenario.record()).safe_position.as_deref(),
        Some("two")
    );
    assert!(scenario.record().debits.is_empty());
}

#[test]
fn current_draw_saves_intent_closing_and_previous_in_one_replacement() {
    let frozen = batch("pending", "A");
    for (answer, expected) in [
        (
            SourceAnswer::Batch(frozen.clone()),
            Next::ReadIntent(frozen.clone()),
        ),
        (changed(None, "pending", "A"), Next::Close),
        (changed(Some(7), "pending", "A"), Next::ReadReceipt),
    ] {
        let mut scenario = Scenario::new("saved-tuple", live(None));
        let mut port = Script::new([Call::Source(None, None, Ok(answer))]);
        let step = scenario.source(&mut port);
        assert_eq!(
            step.reset_draw_backoff,
            matches!(expected, Next::ReadIntent(_))
        );
        assert!(step.replacement.is_some());
        scenario.apply(step, expected);
        let work = work(scenario.record());
        let batch = work.phase.batch().unwrap();
        assert!(!batch.acceptance_recorded);
        assert_eq!(batch.disposition, None);
        assert_eq!((&*batch.position, &*batch.batch_ref), ("pending", "A"));
        match work.phase {
            Phase::Intent { .. } => {
                assert_eq!(batch.revision, REVISION.into());
                assert_eq!(batch.time, BatchTime::CheckedAt(START));
                assert!(batch.fingerprint.is_some());
            }
            Phase::Closing { .. } => {
                assert_eq!(batch.revision, REVISION.into());
                assert_eq!(batch.time, BatchTime::FirstObservedAt(START));
            }
            Phase::Previous { .. } => assert_eq!(batch.revision, 7.into()),
            _ => panic!("draw saved an unexpected phase"),
        }
    }
}

#[test]
fn debited_batch_or_changed_tuple_reads_before_any_submit_or_close() {
    for (answer, original_revision, obsolete) in [
        (SourceAnswer::Batch(batch("pending", "A")), REVISION, false),
        (changed(None, "pending", "A"), REVISION, true),
        (changed(Some(7), "pending", "A"), 7, false),
    ] {
        let mut row = live(None);
        let id = batch_id(
            &row.identity,
            BatchTuple {
                revision: original_revision.into(),
                position: "pending",
                batch_ref: "A",
            },
        );
        row.debits.push(Debit {
            batch_id: id.clone(),
            accepted_at_ms: START - 10,
        });
        let mut scenario = Scenario::new("known-acceptance", row);
        let mut port = Script::new([Call::Source(None, None, Ok(answer))]);
        let step = scenario.source(&mut port);
        scenario.apply(step, Next::ReadReceipt);
        let batch = pending_batch(scenario.record());
        assert_eq!(batch.batch_id, id);
        assert!(batch.acceptance_recorded);
        if original_revision == REVISION {
            assert!(
                matches!(work(scenario.record()).phase, Phase::Accepted { obsolete: actual, .. } if actual == obsolete)
            );
        } else {
            assert!(matches!(
                work(scenario.record()).phase,
                Phase::Previous { .. }
            ));
        }
    }
}

#[test]
fn source_refusals_never_consume_current_work() {
    let start_intent = intent();
    let discarding = on_current_read(&start_intent, Ok(ReadAnswer::Closed), false, START)
        .replacement
        .unwrap();
    for (row, next, discard) in [
        (live(Some("safe")), Next::Draw, None),
        (start_intent, Next::Revalidate, None),
        (discarding, Next::Discard { proof_read: false }, Some("A")),
    ] {
        let mut scenario = Scenario::new("rejected-source", row.clone());
        let mut inputs = vec![
            (
                nothing(Some("safe"), true),
                ValidationError::NoPositionProgress,
            ),
            (nothing(None, false), ValidationError::InvalidPosition),
            (
                changed(Some(REVISION), "pending", "B"),
                ValidationError::InvalidRevision,
            ),
            (
                changed(Some(REVISION + 1), "pending", "B"),
                ValidationError::InvalidRevision,
            ),
            (
                changed(Some(7), "pending", "B"),
                ValidationError::InvalidRevision,
            ),
            (
                SourceAnswer::Batch(batch("safe", "B")),
                ValidationError::NoPositionProgress,
            ),
            (
                changed(None, "safe", "B"),
                ValidationError::NoPositionProgress,
            ),
        ];
        if discard.is_some() {
            inputs.push((
                SourceAnswer::Batch(batch("pending", "A")),
                ValidationError::ReusedBatchRef,
            ));
            inputs.push((changed(None, "other", "A"), ValidationError::ReusedBatchRef));
        }
        let reasons = inputs.iter().map(|(_, reason)| *reason).collect::<Vec<_>>();
        let mut port = Script::new(
            inputs
                .into_iter()
                .map(|(answer, _)| Call::Source(Some("safe"), discard, Ok(answer))),
        );
        for reason in reasons {
            let step = scenario.source(&mut port);
            assert!(step.replacement.is_none() && step.backoff);
            assert_eq!(step.report, Some(Report::RefusedAnswer(reason)));
            assert_eq!(step.next, next);
            assert_eq!(scenario.record(), &row);
            scenario.apply(
                step,
                match next {
                    Next::Draw => Next::Draw,
                    Next::Revalidate => Next::Revalidate,
                    _ => Next::Discard { proof_read: false },
                },
            );
        }
    }
}

#[test]
fn stale_replies_refresh_authority_without_changing_the_request() {
    let start_intent = intent();
    let discarding = on_current_read(&start_intent, Ok(ReadAnswer::Closed), false, START)
        .replacement
        .unwrap();
    for (row, discard, retry) in [
        (live(Some("safe")), None, Next::Draw),
        (start_intent, None, Next::Revalidate),
        (discarding, Some("A"), Next::Discard { proof_read: false }),
    ] {
        let mut scenario = Scenario::new("stale", row.clone());
        let mut port = Script::new([
            Call::Source(Some("safe"), discard, Ok(SourceAnswer::StaleRevision)),
            Call::Source(Some("safe"), discard, Ok(SourceAnswer::NotNow)),
        ]);
        let step = scenario.source(&mut port);
        assert!(step.replacement.is_none() && step.backoff);
        scenario.apply(step, Next::RefreshSnapshot);
        let mut backoff = Backoff::default();
        assert_eq!(backoff.back_off(START), START + 5_000);
        assert_eq!(backoff.retry_at_ms(START + 4_999), Some(START + 5_000));
        scenario.now = START + 5_000;
        assert_eq!(backoff.retry_at_ms(scenario.now), None);
        let step = scenario.source(&mut port);
        assert!(step.replacement.is_none() && step.backoff);
        scenario.apply(step, retry);
        assert_eq!(scenario.record(), &row);
    }
}

#[test]
fn lost_submit_reads_immediately_and_revalidates_exact_contents_after_backoff() {
    let mut scenario = Scenario::new("lost-submit", live(Some("safe")));
    let frozen = batch("pending", "A");
    let id = batch_id(
        &route().identity,
        BatchTuple {
            revision: REVISION.into(),
            position: "pending",
            batch_ref: "A",
        },
    );
    let mut port = Script::new([
        Call::Source(Some("safe"), None, Ok(SourceAnswer::Batch(frozen.clone()))),
        Call::Read(id.clone(), Ok(ReadAnswer::Unknown)),
        Call::Submit(id.clone(), Err(Unavailable)),
        Call::Read(id.clone(), Ok(ReadAnswer::Unknown)),
        Call::Source(Some("safe"), None, Ok(SourceAnswer::NotNow)),
        Call::Source(Some("safe"), None, Err(Unavailable)),
        Call::Source(Some("safe"), None, Ok(SourceAnswer::Batch(frozen.clone()))),
        Call::Submit(
            id,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: START,
                replayed: true,
            }),
        ),
    ]);
    let step = scenario.source(&mut port);
    scenario.apply(step, Next::ReadIntent(frozen.clone()));
    let step = scenario.read(&mut port, false);
    scenario.apply(step, Next::SubmitGate);
    let step = scenario.submit(&mut port, &frozen);
    assert!(step.backoff && step.replacement.is_none());
    let mut retry = Backoff::default();
    let mut due = retry.back_off(scenario.now);
    scenario.apply(step, Next::ReconcileSubmit { immediate: true });
    let step = scenario.read(&mut port, false);
    assert!(step.replacement.is_none() && !step.backoff);
    scenario.apply(step, Next::SubmitGate);
    assert_eq!(retry.retry_at_ms(START + 4_999), Some(due));
    for delay in [10_000, 20_000] {
        scenario.now = due;
        let step = scenario.source(&mut port);
        assert!(step.backoff);
        due = retry.back_off(scenario.now);
        assert_eq!(due, scenario.now + delay);
        scenario.apply(step, Next::Revalidate);
    }
    scenario.now = due;
    let step = scenario.source(&mut port);
    scenario.apply(step, Next::Revalidated(frozen.clone()));
    let step = scenario.submit(&mut port, &frozen);
    scenario.apply(step, Next::ReadAtEligibility);
    assert_eq!(scenario.record().debits[0].accepted_at_ms, START);
    assert_eq!(
        eligible_at_ms(&scenario.record().debits, scenario.now),
        START + NOTICE_INTERVAL_MS
    );
}

#[test]
fn intent_revalidation_of_a_different_answer_closes_only_the_saved_id() {
    let mut changed_count = batch("pending", "A");
    changed_count.count = 3;
    for answer in [
        SourceAnswer::Batch(changed_count),
        SourceAnswer::Batch(batch("pending", "B")),
        nothing(Some("another"), true),
        changed(None, "pending", "A"),
        changed(None, "other", "B"),
    ] {
        let row = intent();
        let original = pending_batch(&row).clone();
        let mut scenario = Scenario::new("revalidation-mismatch", row);
        let mut port = Script::new([Call::Source(Some("safe"), None, Ok(answer))]);
        scenario.now += 3_000;
        let step = scenario.source(&mut port);
        scenario.apply(step, Next::Close);
        assert!(matches!(
            work(scenario.record()).phase,
            Phase::Closing { .. }
        ));
        assert_eq!(pending_batch(scenario.record()), &original);
        assert_eq!(
            work(scenario.record()).safe_position.as_deref(),
            Some("safe")
        );
        assert!(scenario.record().debits.is_empty());
    }
}

#[test]
fn remaining_intent_replies_follow_the_table() {
    let frozen = batch("pending", "A");
    let original = intent();
    let id = pending_batch(&original).batch_id.clone();
    let blocker = "a".repeat(64);
    for (answer, expected, backoff, writes) in [
        (
            SubmitAnswer::Closed,
            Next::Discard { proof_read: false },
            false,
            true,
        ),
        (
            SubmitAnswer::EarlierWaiting {
                batch_id: id.clone(),
            },
            Next::ReconcileSubmit { immediate: true },
            true,
            false,
        ),
        (
            SubmitAnswer::EarlierWaiting {
                batch_id: blocker.clone(),
            },
            Next::ReadBlocker(blocker.clone()),
            false,
            false,
        ),
        (
            SubmitAnswer::AssignmentNotCurrent,
            Next::RefreshSnapshot,
            true,
            false,
        ),
        (
            SubmitAnswer::AssignmentsUnknown,
            Next::RefreshSnapshot,
            true,
            false,
        ),
        (SubmitAnswer::BatchConflict, Next::Close, false, true),
    ] {
        let mut scenario = Scenario::new("submit-answers", original.clone());
        let mut port = Script::new([Call::Submit(id.clone(), Ok(answer))]);
        let step = scenario.submit(&mut port, &frozen);
        assert_eq!(step.replacement.is_some(), writes);
        assert_eq!(step.backoff, backoff);
        scenario.apply(step, expected);
        assert!(scenario.record().debits.is_empty());
        assert_eq!(pending_batch(scenario.record()), pending_batch(&original));
    }

    let mut scenario = Scenario::new("receipt-retries", original);
    let mut port = Script::new([
        Call::Read(id.clone(), Err(Unavailable)),
        Call::Read(id.clone(), Err(Unavailable)),
        Call::Read(id, Ok(ReadAnswer::Closed)),
    ]);
    for _ in 0..2 {
        let step = scenario.read(&mut port, false);
        assert!(step.replacement.is_none() && step.backoff);
        scenario.apply(step, Next::ReadReceipt);
    }
    let step = scenario.read(&mut port, false);
    scenario.apply(step, Next::Discard { proof_read: false });

    let waiting = ReadAnswer::Receipt(receipt(Delivery::Waiting, START));
    let step = on_blocker_read(blocker.clone(), Ok(waiting), START);
    assert_eq!(step, Transition::next(Next::ReadBlocker(blocker.clone())));
    let step = on_blocker_read(blocker.clone(), Err(Unavailable), START);
    assert_eq!(step, Transition::retry(Next::RetryBlocker));
    let terminal = ReadAnswer::Receipt(receipt(Delivery::Delivered, START));
    assert_eq!(
        on_blocker_read(blocker, Ok(terminal), START),
        Transition::next(Next::Revalidate)
    );
}

#[test]
fn accept_wait_and_deliver_or_withdraw_with_one_original_debit() {
    for delivery in [Delivery::Delivered, Delivery::Withdrawn] {
        let mut scenario = Scenario::new("acceptance", intent());
        let id = pending_batch(scenario.record()).batch_id.clone();
        let mut port = Script::new([
            Call::Submit(
                id.clone(),
                Ok(SubmitAnswer::Accepted {
                    accepted_at_ms: START - 10,
                    replayed: false,
                }),
            ),
            Call::Read(
                id.clone(),
                Ok(ReadAnswer::Receipt(receipt(Delivery::Waiting, START - 10))),
            ),
            Call::Read(
                id.clone(),
                Ok(ReadAnswer::Receipt(receipt(delivery, START - 10))),
            ),
            if delivery == Delivery::Delivered {
                Call::Source(Some("pending"), None, Err(Unavailable))
            } else {
                Call::Source(Some("safe"), Some("A"), Err(Unavailable))
            },
        ]);
        let step = scenario.submit(&mut port, &batch("pending", "A"));
        scenario.apply(step, Next::ReadAtEligibility);
        assert!(current_source_request(scenario.record(), &route()).is_none());
        let debit = Debit {
            batch_id: id,
            accepted_at_ms: START - 10,
        };
        assert_eq!(
            scenario.record().debits.as_slice(),
            std::slice::from_ref(&debit)
        );
        assert_eq!(
            work(scenario.record()).safe_position.as_deref(),
            Some("safe")
        );
        scenario.now = eligible_at_ms(&scenario.record().debits, START);
        assert_eq!(scenario.now, START - 10 + NOTICE_INTERVAL_MS);
        let step = scenario.read(&mut port, false);
        assert!(step.replacement.is_none());
        scenario.apply(step, Next::ReadAfterInterval);
        scenario.now += NOTICE_INTERVAL_MS;
        let step = scenario.read(&mut port, false);
        if delivery == Delivery::Delivered {
            scenario.apply(step, Next::Draw);
            assert!(matches!(work(scenario.record()).phase, Phase::Idle {}));
        } else {
            scenario.apply(step, Next::Discard { proof_read: false });
            assert!(matches!(
                work(scenario.record()).phase,
                Phase::Discarding { .. }
            ));
        }
        assert_eq!(scenario.record().debits, [debit]);
        let step = scenario.source(&mut port);
        assert!(step.backoff && step.replacement.is_none());
    }
}

#[test]
fn submit_reply_crossing_expiry_rechecks_delivery_without_waiting_for_eligibility() {
    let expires = START + 30 * DAY;
    let row = intent();
    assert_eq!(
        age_gate(
            pending_batch(&row),
            expires - 1,
            GuardedAction::SubmitOrRevalidate
        ),
        AgeGate::Ready
    );
    let step = on_submit(
        &row,
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: expires - 1,
            replayed: false,
        }),
        expires,
    );
    let saved = step.replacement.unwrap();
    assert_eq!(saved.debits[0].accepted_at_ms, expires - 1);
    assert!(matches!(
        work(&saved).phase,
        Phase::Accepted { obsolete: true, .. }
    ));
    assert_eq!(step.next, Next::ReadReceipt);
    let waiting = ReadAnswer::Receipt(receipt(Delivery::Waiting, expires - 1));
    assert_eq!(
        on_current_read(&saved, Ok(waiting), false, expires).next,
        Next::Withdraw {
            revision: REVISION.into(),
            proof_read: false,
        }
    );
}

#[test]
fn accepted_becomes_obsolete_then_reads_withdraws_and_only_advances_on_terminal() {
    let row = on_submit(
        &intent(),
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: START,
            replayed: false,
        }),
        START,
    )
    .replacement
    .unwrap();
    for delivery in [Delivery::Delivered, Delivery::Withdrawn] {
        let mut scenario = Scenario::new("obsolete", row.clone());
        let id = pending_batch(&row).batch_id.clone();
        let waiting = || Ok(ReadAnswer::Receipt(receipt(Delivery::Waiting, START)));
        let mut port = Script::new([
            Call::Read(id.clone(), waiting()),
            Call::Read(id.clone(), waiting()),
            Call::Withdraw(REVISION.into(), Err(Unavailable)),
            Call::Read(id.clone(), waiting()),
            Call::Withdraw(REVISION.into(), Ok(WithdrawDone)),
            Call::Read(id.clone(), waiting()),
            Call::Read(id, Ok(ReadAnswer::Receipt(receipt(delivery, START)))),
        ]);
        let expires = START + 30 * DAY;
        scenario.now = expires - 1;
        assert_eq!(obsolete_at_ms(scenario.record()), Some(expires));
        assert!(mark_obsolete(scenario.record(), scenario.now).is_none());
        let step = scenario.read(&mut port, false);
        scenario.apply(step, Next::ReadAfterInterval);
        scenario.now = expires;
        let step = mark_obsolete(scenario.record(), scenario.now).unwrap();
        scenario.apply(step, Next::ReadReceipt);
        assert!(matches!(
            work(scenario.record()).phase,
            Phase::Accepted { obsolete: true, .. }
        ));
        let withdraw = || Next::Withdraw {
            revision: REVISION.into(),
            proof_read: false,
        };
        let step = scenario.read(&mut port, false);
        scenario.apply(step, withdraw());
        let request = || WithdrawRequest {
            assignment_id: "assignment",
            revision: REVISION.into(),
        };
        let step = on_obsolete_withdraw(REVISION.into(), false, port.withdraw(request()));
        assert!(step.backoff);
        scenario.apply(step, withdraw());
        // After a restart there is no in-memory withdrawal result to reuse.
        let step = scenario.read(&mut port, false);
        scenario.apply(step, withdraw());
        let step = on_obsolete_withdraw(REVISION.into(), false, port.withdraw(request()));
        assert!(step.backoff);
        scenario.apply(step, Next::ReadReceipt);
        let step = scenario.read(&mut port, true);
        assert!(step.backoff && step.replacement.is_none());
        scenario.apply(step, Next::ReadReceipt);
        assert_eq!(
            work(scenario.record()).safe_position.as_deref(),
            Some("safe")
        );
        let step = scenario.read(&mut port, true);
        scenario.apply(
            step,
            if delivery == Delivery::Delivered {
                Next::Draw
            } else {
                Next::Discard { proof_read: false }
            },
        );
        assert_eq!(scenario.record().debits, row.debits);
    }
}

#[test]
fn age_gate_precedes_submit_and_preserves_closing_and_discards() {
    let mut scenario = Scenario::new("submit-age", intent());
    let id = pending_batch(scenario.record()).batch_id.clone();
    let mut port = Script::new([
        Call::Read(id.clone(), Ok(ReadAnswer::Unknown)),
        Call::Source(
            Some("safe"),
            None,
            Ok(SourceAnswer::Batch(batch("pending", "A"))),
        ),
        Call::Read(id.clone(), Ok(ReadAnswer::Unknown)),
        Call::Close(id, Ok(CloseAnswer::Closed)),
    ]);
    scenario.now = START + 30 * DAY - 1;
    let step = scenario.read(&mut port, false);
    scenario.apply(step, Next::SubmitGate);
    let step = scenario.source(&mut port);
    scenario.apply(step, Next::Revalidated(batch("pending", "A")));
    scenario.now += 1;
    let pending = pending_batch(scenario.record());
    assert_eq!(
        age_gate(pending, scenario.now, GuardedAction::SubmitOrRevalidate),
        AgeGate::ReadReceipt
    );
    let step = scenario.read(&mut port, false);
    scenario.apply(step, Next::Close);
    assert_eq!(
        age_gate(
            pending_batch(scenario.record()),
            scenario.now,
            GuardedAction::Close
        ),
        AgeGate::Ready
    );
    let step = scenario.close(&mut port);
    scenario.apply(step, Next::Discard { proof_read: false });
    let gate = |now| {
        age_gate(
            pending_batch(scenario.record()),
            now,
            GuardedAction::Settle { proof_read: false },
        )
    };
    assert_eq!(gate(START + 90 * DAY - 1), AgeGate::Ready);
    assert_eq!(gate(START + 90 * DAY), AgeGate::ReadReceipt);
    assert_eq!(gate(START - 300_001), AgeGate::ClockBehind);
}

#[test]
fn missing_proof_expires_once_but_unavailable_or_terminal_receipts_do_not_expire() {
    let closing = on_submit(&intent(), Ok(SubmitAnswer::BatchConflict), START)
        .replacement
        .unwrap();
    let accepted = on_submit(
        &intent(),
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: START,
            replayed: false,
        }),
        START,
    )
    .replacement
    .unwrap();
    let discarding = on_close(&closing, Ok(CloseAnswer::Closed), START)
        .replacement
        .unwrap();
    let changed = on_current_source(
        &live(Some("safe")),
        &route(),
        Ok(changed(None, "pending", "A")),
        START,
    )
    .replacement
    .unwrap();
    let reconstructed_discard = on_close(&changed, Ok(CloseAnswer::Closed), START)
        .replacement
        .unwrap();
    for (row, bound) in [
        (&accepted, START + 90 * DAY),
        (&discarding, START + 90 * DAY),
        (&reconstructed_discard, START + 60 * DAY),
    ] {
        let mut scenario = Scenario::new("expired", row.clone());
        let mut blocked = Script::new([Call::Read(
            pending_batch(row).batch_id.clone(),
            Err(Unavailable),
        )]);
        scenario.now = bound;
        let step = scenario.read(&mut blocked, false);
        assert_eq!(step, Transition::retry(Next::ReadReceipt));
        let waiting = ReadAnswer::Receipt(receipt(Delivery::Waiting, START));
        let step = on_current_read(scenario.record(), Ok(waiting), false, bound);
        assert_eq!(
            step.next,
            Next::Withdraw {
                revision: REVISION.into(),
                proof_read: true
            }
        );
        for answer in [ReadAnswer::Unknown, ReadAnswer::Closed] {
            let step = on_current_read(scenario.record(), Ok(answer), false, bound);
            if step.report.is_some() {
                assert_eq!(step.next, Next::Draw);
                assert_eq!(step.report, Some(Report::ReceiptExpired));
                let gap = step.replacement.unwrap();
                assert_eq!(work(&gap), &Work::default());
                assert_eq!(gap.debits, row.debits);
            } else {
                assert!(!pending_batch(row).acceptance_recorded);
                assert_eq!(step.next, Next::Discard { proof_read: true });
                assert!(step.replacement.is_none());
            }
        }
        let mut port = Script::new([
            Call::Read(pending_batch(row).batch_id.clone(), Ok(ReadAnswer::Unknown)),
            Call::Source(None, None, Ok(nothing(None, false))),
        ]);
        let step = scenario.read(&mut port, false);
        assert_eq!(step.report, Some(Report::ReceiptExpired));
        scenario.apply(step, Next::Draw);
        assert_eq!(work(scenario.record()), &Work::default());
        let step = scenario.source(&mut port);
        scenario.apply(step, Next::Idle);
    }
    for (delivery, expected) in [
        (Delivery::Delivered, Next::Draw),
        (Delivery::Withdrawn, Next::Discard { proof_read: true }),
    ] {
        let step = on_current_read(
            &accepted,
            Ok(ReadAnswer::Receipt(receipt(delivery, START))),
            false,
            START + 90 * DAY,
        );
        assert_eq!(step.next, expected);
        assert!(step.report.is_none());
        assert_eq!(step.replacement.unwrap().debits, accepted.debits);
    }
    let step = on_current_read(
        &accepted,
        Ok(ReadAnswer::Closed),
        false,
        START + 90 * DAY - 1,
    );
    assert_eq!(
        step,
        Transition::retry(Next::ReadReceipt)
            .report(Report::Suspended(Suspension::ClosedAfterAcceptance))
    );
    assert_eq!(
        on_current_read(
            &accepted,
            Ok(ReadAnswer::Unknown),
            false,
            START + 90 * DAY - 1
        ),
        Transition::retry(Next::ReadReceipt)
    );
}

#[test]
fn closing_retries_unknown_and_withdraws_if_inbox_reports_waiting() {
    let row = on_current_source(
        &live(Some("safe")),
        &route(),
        Ok(changed(None, "pending", "A")),
        START,
    )
    .replacement
    .unwrap();
    let id = pending_batch(&row).batch_id.clone();
    let mut scenario = Scenario::new("closing", row);
    let mut port = Script::new([
        Call::Close(id.clone(), Err(Unavailable)),
        Call::Close(id.clone(), Ok(CloseAnswer::Unknown)),
        Call::Close(id.clone(), Ok(CloseAnswer::BatchConflict)),
        Call::Read(id, Ok(ReadAnswer::Unknown)),
    ]);
    for _ in 0..2 {
        let step = scenario.close(&mut port);
        assert_eq!(step, Transition::retry(Next::Close));
    }
    let step = scenario.close(&mut port);
    assert_eq!(
        step,
        Transition::retry(Next::ReadReceipt).report(Report::Suspended(Suspension::CloseConflict))
    );
    let step = scenario.read(&mut port, false);
    assert_eq!(step, Transition::retry(Next::ReadReceipt));
    // A close can also independently find a waiting receipt instead of conflict.
    let mut port = Script::new([Call::Close(
        pending_batch(scenario.record()).batch_id.clone(),
        Ok(CloseAnswer::Receipt(receipt(Delivery::Waiting, START))),
    )]);
    let step = scenario.close(&mut port);
    scenario.apply(
        step,
        Next::Withdraw {
            revision: REVISION.into(),
            proof_read: false,
        },
    );
    assert!(matches!(
        work(scenario.record()).phase,
        Phase::Accepted { obsolete: true, .. }
    ));
    assert_eq!(scenario.record().debits[0].accepted_at_ms, START);
}

#[test]
fn discard_repeats_until_new_batch_nothing_or_changed_reference() {
    let row = on_current_read(&intent(), Ok(ReadAnswer::Closed), false, START)
        .replacement
        .unwrap();
    for (resolution, next) in [
        (
            SourceAnswer::Batch(batch("pending", "B")),
            Next::ReadIntent(batch("pending", "B")),
        ),
        (nothing(Some("next"), true), Next::Draw),
        (nothing(Some("safe"), false), Next::Idle),
        (changed(None, "pending", "B"), Next::Close),
    ] {
        let mut scenario = Scenario::new("discard-response", row.clone());
        let mut port = Script::new([
            Call::Source(Some("safe"), Some("A"), Err(Unavailable)),
            Call::Source(Some("safe"), Some("A"), Ok(changed(None, "pending", "A"))),
            Call::Source(Some("safe"), Some("A"), Ok(resolution)),
        ]);
        for _ in 0..2 {
            let step = scenario.source(&mut port);
            assert_eq!(step, Transition::retry(Next::Discard { proof_read: false }));
            assert_eq!(scenario.record(), &row);
        }
        let step = scenario.source(&mut port);
        assert!(step.replacement.is_some() && !step.backoff);
        scenario.apply(step, next);
        if let Some(new) = work(scenario.record()).phase.batch() {
            assert_eq!(new.batch_ref, "B");
        }
    }
}

#[test]
fn invalid_batch_and_acceptance_time_keep_the_intent() {
    let row = intent();
    for count in [0, 10_000, u32::MAX] {
        let offered = Batch {
            count,
            ..batch("pending", "A")
        };
        let step = on_current_source(&row, &route(), Ok(SourceAnswer::Batch(offered)), START);
        assert_eq!(
            step,
            Transition::refuse(Next::Revalidate, ValidationError::InvalidCount)
        );
    }
    for time in [-1, START + 300_001, 253_402_300_800_000] {
        let incoming = ReadAnswer::Receipt(receipt(Delivery::Delivered, time));
        let step = on_current_read(&row, Ok(incoming), false, START);
        assert_eq!(
            step,
            Transition::refuse(Next::ReadReceipt, ValidationError::InvalidTime)
        );
        let reply = SubmitAnswer::Accepted {
            accepted_at_ms: time,
            replayed: false,
        };
        let step = on_submit(&row, Ok(reply), START);
        assert_eq!(
            step,
            Transition::refuse(
                Next::ReconcileSubmit { immediate: false },
                ValidationError::InvalidTime
            )
        );
    }
}

#[test]
fn shared_previous_validation_preserves_the_retained_tuple_and_original_time() {
    let row = live(None);
    let step = on_current_source(&row, &route(), Ok(changed(Some(7), "pending", "A")), START);
    let previous = step.replacement.unwrap();
    let pending = pending_batch(&previous);
    for call in [SourceCall::SettlePrevious, SourceCall::ProbePrevious] {
        let validate = |answer| validate_source(&previous, call, answer, START + 1_000);
        assert_eq!(
            validate(nothing(None, true)),
            Err(ValidationError::NoPositionProgress)
        );
        assert_eq!(
            validate(nothing(None, false)),
            Ok(SourceReply::Nothing {
                position: None,
                more: false
            })
        );
        assert_eq!(
            validate(SourceAnswer::Batch(batch("pending", "A"))),
            Err(ValidationError::ReusedBatchRef)
        );
        assert_eq!(
            validate(changed(None, "pending", "A")),
            Err(ValidationError::ReusedBatchRef)
        );
        assert_eq!(
            validate(changed(Some(7), "other", "A")),
            Err(ValidationError::ReusedBatchRef)
        );
        assert_eq!(
            validate(changed(Some(7), "pending", "A")),
            Ok(SourceReply::Changed(pending.clone()))
        );
        assert!(matches!(
            validate(changed(None, "pending", "B")),
            Ok(SourceReply::Changed(_))
        ));
    }
}

#[test]
fn shared_receipts_do_not_advance_a_fence_previous_or_pending_reset() {
    let intent = intent();
    let mut fenced = intent.clone();
    fenced.state = RowState::EditFence {
        work: work(&intent).clone(),
    };
    let reset = change_work(&intent, |work| work.reset_pending = true);
    let previous = on_current_source(
        &live(None),
        &route(),
        Ok(changed(Some(7), "pending", "A")),
        START,
    )
    .replacement
    .unwrap();
    for row in [fenced, reset, previous] {
        let effect = reconcile_receipt(
            &row,
            ReadAnswer::Receipt(receipt(Delivery::Delivered, START)),
            false,
            START,
        )
        .unwrap();
        assert_eq!(effect.status, ReceiptStatus::Terminal);
        let after = effect.replacement.unwrap();
        assert_eq!(work(&after).safe_position, work(&row).safe_position);
        assert_eq!(after.debits.len(), 1);
        assert_eq!(
            pending_batch(&after).disposition,
            if work(&row).reset_pending {
                None
            } else {
                Some(Disposition::Accepted)
            }
        );
    }
}
