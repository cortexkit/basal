use std::{path::PathBuf, sync::Arc};

use super::{test_port::*, *};
use crate::store::{Durability, Store};

const SECOND: i64 = 1_000;
const MINUTE: i64 = 60 * SECOND;
const BACKSTOP: i64 = 5 * MINUTE;
const HALF_HOUR: i64 = 30 * MINUTE;
const DAY: i64 = 24 * 60 * MINUTE;
const NOW: i64 = 100 * DAY;
const RETRY: i64 = 5 * SECOND;
const A: &str = "assignment";

struct Db(PathBuf);

impl Db {
    fn new() -> Self {
        Self(crate::test_support::timestamp_scratch(
            "mail-notice",
            "delivery",
        ))
    }

    fn open(&self) -> Store {
        Store::open(self.0.join("core.db"), Durability::throwaway()).unwrap()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

fn driver(store: &Store) -> Driver<'_> {
    Driver::new(store, "here".into())
}

fn route(revision: u64) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: A.into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "here".into(),
            module_id: "mail".into(),
        },
        revision: revision.into(),
        address: "delivery@example.invalid".into(),
    }
}

fn frozen(reference: &str, checked_at_ms: i64) -> Batch {
    Batch {
        position: "pending".into(),
        batch_ref: reference.into(),
        count: 7,
        checked_at_ms,
    }
}

fn nothing(position: Option<&str>, more: bool) -> Result<SourceAnswer, Unavailable> {
    Ok(SourceAnswer::Nothing {
        position: position.map(str::to_owned),
        more,
    })
}

fn changed(batch: &Batch, previous_revision: Option<Revision>) -> SourceAnswer {
    SourceAnswer::BatchChanged(BatchChanged {
        previous_revision,
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
    })
}

fn receipt(accepted_at_ms: i64, delivery: Delivery) -> Result<ReadAnswer, Unavailable> {
    Ok(ReadAnswer::Receipt(Receipt {
        accepted_at_ms,
        delivery,
    }))
}

fn live(route: &Assignment, safe: Option<&str>) -> Record {
    let mut record = Record::live(route.identity.clone(), route.revision);
    record.state.work_mut().unwrap().safe_position = safe.map(str::to_owned);
    record
}

fn seed(store: &Store, record: &Record, now: i64) {
    let mut records = Records::default();
    records.load(store).unwrap();
    records.commit(store, record.clone(), now).unwrap();
}

fn saved(store: &Store) -> Record {
    let mut records = Records::default();
    records.load(store).unwrap();
    let CachedRow::Ready(row) = records.row(A) else {
        panic!("missing durable row");
    };
    row.clone()
}

fn pending(route: &Assignment, batch: &Batch, time: BatchTime) -> PendingBatch {
    let tuple = BatchTuple {
        revision: route.revision,
        position: &batch.position,
        batch_ref: &batch.batch_ref,
    };
    let id = batch_id(&route.identity, tuple);
    let fingerprint = matches!(time, BatchTime::CheckedAt(_)).then(|| {
        submit_fingerprint(&SubmitRequest::new(&id, route, batch, batch.checked_at_ms).unwrap())
    });
    PendingBatch {
        batch_id: id,
        revision: route.revision,
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
        time,
        fingerprint,
        acceptance_recorded: false,
        disposition: None,
    }
}

fn intent(route: &Assignment, batch: &Batch) -> PendingBatch {
    pending(route, batch, BatchTime::CheckedAt(batch.checked_at_ms))
}

fn with_phase(mut record: Record, phase: Phase) -> Record {
    record.state.work_mut().unwrap().phase = phase;
    record
}

fn begin(store: &Store, d: &mut Driver<'_>, route: &Assignment, batch: &Batch) -> Record {
    step(d, NOW, Call::snapshot(route), NOW);
    assert_eq!(saved(store), live(route, None));
    step(
        d,
        NOW,
        Call::source(route, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    let pending = intent(route, batch);
    let id = pending.batch_id.clone();
    let expected = with_phase(live(route, None), Phase::Intent { batch: pending });
    assert_eq!(saved(store), expected);
    step(d, NOW, Call::Read(&id, Ok(ReadAnswer::Unknown)), NOW);
    assert_eq!(saved(store), expected);
    expected
}

fn id(record: &Record) -> &str {
    &record.state.work().unwrap().phase.batch().unwrap().batch_id
}

fn assert_report(reports: Vec<AssignmentReport>, report: Report) {
    assert_eq!(
        reports,
        [AssignmentReport {
            assignment_id: A.into(),
            report
        }]
    );
}

#[test]
fn idle_nothing_with_progress_commits_the_position_before_drawing_more() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, nothing(Some("p1"), true)),
        NOW,
    );
    assert_eq!(saved(&store), live(&row, Some("p1")));
    step(
        &mut d,
        NOW,
        Call::source(&row, Some("p1"), None, nothing(Some("p2"), false)),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), live(&row, Some("p2")));
    step(&mut d, NOW + BACKSTOP - 1, None, NOW + BACKSTOP);
}

#[test]
fn idle_nothing_without_progress_quiets_null_and_nonnull_positions() {
    for safe in [None, Some("safe")] {
        let db = Db::new();
        let store = db.open();
        let row = route(1);
        let before = live(&row, safe);
        seed(&store, &before, NOW);
        let mut d = driver(&store);
        step(&mut d, NOW, Call::snapshot(&row), NOW);
        step(
            &mut d,
            NOW,
            Call::source(&row, safe, None, nothing(safe, false)),
            NOW + BACKSTOP,
        );
        assert_eq!(saved(&store), before);
        step(&mut d, NOW + BACKSTOP - 1, None, NOW + BACKSTOP);
    }
}

#[test]
fn idle_batch_changed_saves_current_tuple_and_closes_it() {
    let db = Db::new();
    let store = db.open();
    let row = route(8);
    let batch = frozen("changed", NOW - MINUTE);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(changed(&batch, None))),
        NOW,
    );
    let pending = pending(&row, &batch, BatchTime::FirstObservedAt(NOW));
    let closing = with_phase(
        live(&row, None),
        Phase::Closing {
            batch: pending.clone(),
        },
    );
    assert_eq!(saved(&store), closing);
    step(
        &mut d,
        NOW,
        Call::Close(id(&closing), Ok(CloseAnswer::Unknown)),
        NOW + RETRY,
    );
    assert_eq!(saved(&store), closing);
    step(&mut d, NOW + RETRY - 1, None, NOW + RETRY);
    step(
        &mut d,
        NOW + RETRY,
        Call::Close(id(&closing), Ok(CloseAnswer::Closed)),
        NOW + RETRY,
    );
    assert_eq!(
        saved(&store),
        with_phase(live(&row, None), Phase::Discarding { batch: pending })
    );
    step(
        &mut d,
        NOW + RETRY,
        Call::source(&row, None, Some("changed"), nothing(None, false)),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), live(&row, None));
}

#[test]
fn idle_batch_changed_saves_previous_tuple_and_reads_its_receipt() {
    let db = Db::new();
    let store = db.open();
    let row = route(8);
    let old = route(7);
    let batch = frozen("old", NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(changed(&batch, Some(old.revision)))),
        NOW,
    );
    let mut pending = pending(&old, &batch, BatchTime::FirstObservedAt(NOW));
    let previous = with_phase(
        live(&row, None),
        Phase::Previous {
            batch: pending.clone(),
        },
    );
    assert_eq!(saved(&store), previous);
    step(
        &mut d,
        NOW,
        Call::Read(id(&previous), Ok(ReadAnswer::Closed)),
        NOW,
    );
    pending.disposition = Some(Disposition::Discard);
    assert_eq!(
        saved(&store),
        with_phase(live(&row, None), Phase::Previous { batch: pending })
    );
    step(
        &mut d,
        NOW,
        Call::Withdraw(A, old.revision, Ok(WithdrawDone)),
        NOW,
    );
}

#[test]
fn idle_not_now_and_unavailable_retry_without_changing_position() {
    for answer in [Ok(SourceAnswer::NotNow), Err(Unavailable)] {
        let db = Db::new();
        let store = db.open();
        let row = route(1);
        let before = live(&row, Some("safe"));
        seed(&store, &before, NOW);
        let mut d = driver(&store);
        step(&mut d, NOW, Call::snapshot(&row), NOW);
        step(
            &mut d,
            NOW,
            Call::source(&row, Some("safe"), None, answer),
            NOW + RETRY,
        );
        assert_eq!(saved(&store), before);
        step(&mut d, NOW + RETRY - 1, None, NOW + RETRY);
        step(
            &mut d,
            NOW + RETRY,
            Call::source(&row, Some("safe"), None, nothing(Some("safe"), false)),
            NOW + BACKSTOP,
        );
        assert_eq!(saved(&store), before);
    }
}

#[test]
fn idle_position_reset_commits_null_before_the_next_draw() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    seed(&store, &live(&row, Some("safe")), NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    let reports = step(
        &mut d,
        NOW,
        Call::source(&row, Some("safe"), None, Ok(SourceAnswer::PositionReset)),
        NOW,
    );
    assert_report(reports, Report::PositionReset);
    assert_eq!(saved(&store), live(&row, None));
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, nothing(None, false)),
        NOW + BACKSTOP,
    );
}

#[test]
fn stale_draw_refreshes_the_same_route_but_does_not_consume_the_retry() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    let mut now = NOW;
    for delay in [RETRY, 2 * RETRY, 4 * RETRY] {
        step(
            &mut d,
            now,
            Call::source(&row, None, None, Ok(SourceAnswer::StaleRevision)),
            now,
        );
        step(&mut d, now, Call::snapshot(&row), now + delay);
        assert_eq!(saved(&store), live(&row, None));
        step(&mut d, now + delay - 1, None, now + delay);
        now += delay;
    }
    step(
        &mut d,
        now,
        Call::source(&row, None, None, nothing(None, false)),
        NOW + BACKSTOP,
    );
}

#[test]
fn refused_revalidation_answers_keep_intent_and_back_off_without_closing() {
    let db = Db::new();
    let store = db.open();
    let row = route(8);
    let batch = frozen("intent", NOW);
    let mut d = driver(&store);
    let before = with_phase(
        live(&row, Some("safe")),
        Phase::Intent {
            batch: intent(&row, &batch),
        },
    );
    seed(&store, &before, NOW);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW,
    );
    let no_progress = Batch {
        position: "safe".into(),
        ..batch.clone()
    };
    let invalid = [
        (
            nothing(Some("safe"), true),
            ValidationError::NoPositionProgress,
        ),
        (nothing(None, false), ValidationError::InvalidPosition),
        (
            Ok(changed(&batch, Some(8.into()))),
            ValidationError::InvalidRevision,
        ),
        (
            Ok(changed(&batch, Some(9.into()))),
            ValidationError::InvalidRevision,
        ),
        (
            Ok(changed(&batch, Some(7.into()))),
            ValidationError::InvalidRevision,
        ),
        (
            Ok(changed(&no_progress, None)),
            ValidationError::NoPositionProgress,
        ),
        (
            Ok(SourceAnswer::Batch(no_progress)),
            ValidationError::NoPositionProgress,
        ),
    ];
    let mut now = NOW;
    let mut backstop = NOW + BACKSTOP;
    for ((answer, error), delay) in invalid.into_iter().zip([5, 10, 20, 40, 80, 160, 300]) {
        let due = now + delay * SECOND;
        let reports = step(
            &mut d,
            now,
            Call::source(&row, Some("safe"), None, answer),
            due.min(backstop),
        );
        assert_report(reports, Report::RefusedAnswer(error));
        assert_eq!(saved(&store), before);
        if due >= backstop {
            step(&mut d, backstop, Call::snapshot(&row), due);
            backstop += BACKSTOP;
        }
        step(&mut d, due - 1, None, due);
        now = due;
    }
    step(
        &mut d,
        now,
        Call::source(
            &row,
            Some("safe"),
            None,
            Ok(SourceAnswer::Batch(batch.clone())),
        ),
        now,
    );
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        now,
        Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::Closed)),
        now,
    );
}

fn assert_closed_intent(submit: bool) {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("closed", NOW);
    let pending = intent(&row, &batch);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    let before = with_phase(
        live(&row, None),
        Phase::Intent {
            batch: pending.clone(),
        },
    );
    assert_eq!(saved(&store), before);
    if submit {
        step(
            &mut d,
            NOW,
            Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
            NOW,
        );
        step(
            &mut d,
            NOW,
            Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::Closed)),
            NOW,
        );
    } else {
        step(
            &mut d,
            NOW,
            Call::Read(id(&before), Ok(ReadAnswer::Closed)),
            NOW,
        );
    }
    assert_eq!(
        saved(&store),
        with_phase(live(&row, None), Phase::Discarding { batch: pending })
    );
    step(
        &mut d,
        NOW,
        Call::source(&row, None, Some("closed"), nothing(Some("after"), false)),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), live(&row, Some("after")));
}

#[test]
fn intent_receipt_closed_discards_without_submitting() {
    assert_closed_intent(false);
}

#[test]
fn intent_submit_closed_discards_without_closing_again() {
    assert_closed_intent(true);
}

#[test]
fn intent_submit_conflict_commits_close_instead_of_resubmitting() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("conflicted", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::BatchConflict)),
        NOW,
    );
    let closing = with_phase(
        live(&row, None),
        Phase::Closing {
            batch: intent(&row, &batch),
        },
    );
    assert_eq!(saved(&store), closing);
    step(
        &mut d,
        NOW,
        Call::Close(id(&before), Ok(CloseAnswer::Closed)),
        NOW,
    );
    assert_eq!(
        saved(&store),
        with_phase(
            live(&row, None),
            Phase::Discarding {
                batch: intent(&row, &batch)
            }
        )
    );
}

fn assert_refused_route(answer: fn() -> SubmitAnswer) {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("intent", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    let mut now = NOW;
    for delay in [RETRY, 2 * RETRY, 4 * RETRY] {
        step(
            &mut d,
            now,
            Call::Submit(&row, id(&before), &batch, Ok(answer())),
            now,
        );
        assert_eq!(saved(&store), before);
        step(&mut d, now, Call::snapshot(&row), now + delay);
        step(&mut d, now + delay - 1, None, now + delay);
        now += delay;
        step(
            &mut d,
            now,
            Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
            now,
        );
        assert_eq!(saved(&store), before);
    }
    step(
        &mut d,
        now,
        Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::Closed)),
        now,
    );
}

#[test]
fn assignment_not_current_retries_same_route_only_after_revalidation() {
    assert_refused_route(|| SubmitAnswer::AssignmentNotCurrent);
}

#[test]
fn assignments_unknown_retries_same_route_only_after_revalidation() {
    assert_refused_route(|| SubmitAnswer::AssignmentsUnknown);
}

#[test]
fn intent_self_blocker_reads_immediately_and_revalidates_only_after_backoff() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("self-blocked", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    let answer = SubmitAnswer::EarlierWaiting {
        batch_id: id(&before).into(),
    };
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Ok(answer)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW + RETRY,
    );
    d.hint(A, row.revision);
    step(&mut d, NOW + RETRY - 1, None, NOW + RETRY);
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        NOW + RETRY,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW + RETRY,
    );
    step(
        &mut d,
        NOW + RETRY,
        Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::Closed)),
        NOW + RETRY,
    );
}

#[test]
fn different_blocker_stays_memory_only_and_is_rediscovered_after_restart() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("pending-B", NOW);
    let blocker = intent(&row, &frozen("blocker-A", NOW)).batch_id;
    let blocked = || SubmitAnswer::EarlierWaiting {
        batch_id: blocker.clone(),
    };
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Ok(blocked())),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), before);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Ok(blocked())),
        NOW + BACKSTOP,
    );
    let first = NOW + HALF_HOUR;
    step(&mut d, first - 1, Call::snapshot(&row), first);
    step(
        &mut d,
        first,
        Call::Read(&blocker, receipt(NOW, Delivery::Waiting)),
        first - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), before);
    let second = first + HALF_HOUR;
    step(&mut d, second - 1, Call::snapshot(&row), second);
    step(
        &mut d,
        second,
        Call::Read(&blocker, Err(Unavailable)),
        second + RETRY,
    );
    step(&mut d, second + RETRY - 1, None, second + RETRY);
    let now = second + RETRY;
    step(
        &mut d,
        now,
        Call::Read(&blocker, receipt(NOW, Delivery::Delivered)),
        now,
    );
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        now,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        now,
    );
    step(
        &mut d,
        now,
        Call::Submit(
            &row,
            id(&before),
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: now,
                replayed: false,
            }),
        ),
        second - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted(&row, &batch, now));
}

#[test]
fn intent_unavailable_receipts_after_lost_submit_only_retry_the_receipt() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("lost-submit", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Err(Unavailable)),
        NOW,
    );
    let mut now = NOW;
    for delay in [2 * RETRY, 4 * RETRY, 8 * RETRY] {
        step(
            &mut d,
            now,
            Call::Read(id(&before), Err(Unavailable)),
            now + delay,
        );
        step(&mut d, now + delay - 1, None, now + delay);
        assert_eq!(saved(&store), before);
        now += delay;
    }
    step(
        &mut d,
        now,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        now,
    );
    step(
        &mut d,
        now,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        now,
    );
    step(
        &mut d,
        now,
        Call::Submit(
            &row,
            id(&before),
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: true,
            }),
        ),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted(&row, &batch, NOW));
}

#[test]
fn intent_revalidation_not_now_and_unavailable_retry_source_not_submit() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("freshen", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    d.hint(A, row.revision);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::NotNow)),
        NOW + RETRY,
    );
    assert_eq!(saved(&store), before);
    step(&mut d, NOW + RETRY - 1, None, NOW + RETRY);
    step(
        &mut d,
        NOW + RETRY,
        Call::source(&row, None, None, Err(Unavailable)),
        NOW + 3 * RETRY,
    );
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        NOW + 3 * RETRY,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW + 3 * RETRY,
    );
    d.hint(A, row.revision);
    step(
        &mut d,
        NOW + 3 * RETRY,
        Call::Submit(&row, id(&before), &batch, Ok(SubmitAnswer::Closed)),
        NOW + 3 * RETRY,
    );
}

#[test]
fn different_valid_revalidation_answers_close_only_the_original_intent() {
    let original = frozen("original", NOW);
    let replacement = frozen("replacement", NOW);
    let changed_count = Batch {
        count: 8,
        ..original.clone()
    };
    for answer in [
        Ok(SourceAnswer::Batch(replacement.clone())),
        nothing(Some("different-position"), true),
        Ok(changed(&replacement, None)),
        Ok(SourceAnswer::Batch(changed_count)),
    ] {
        let db = Db::new();
        let store = db.open();
        let row = route(1);
        let mut d = driver(&store);
        let before = begin(&store, &mut d, &row, &original);
        d.hint(A, row.revision);
        step(&mut d, NOW, Call::source(&row, None, None, answer), NOW);
        let batch = intent(&row, &original);
        assert_eq!(
            saved(&store),
            with_phase(
                live(&row, None),
                Phase::Closing {
                    batch: batch.clone()
                }
            )
        );
        step(
            &mut d,
            NOW,
            Call::Close(id(&before), Ok(CloseAnswer::Closed)),
            NOW,
        );
        assert_eq!(
            saved(&store),
            with_phase(live(&row, None), Phase::Discarding { batch })
        );
    }
}

fn accepted(row: &Assignment, body: &Batch, accepted_at_ms: i64) -> Record {
    let mut batch = intent(row, body);
    batch.acceptance_recorded = true;
    let mut record = live(row, None);
    record.debits = vec![Debit {
        batch_id: batch.batch_id.clone(),
        accepted_at_ms,
    }];
    with_phase(
        record,
        Phase::Accepted {
            batch,
            obsolete: false,
        },
    )
}

#[test]
fn first_submit_is_immediate_and_waiting_cadence_restarts_from_eligibility() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("first", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    let id = id(&before);
    step(
        &mut d,
        NOW,
        Call::Submit(
            &row,
            id,
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    let accepted = accepted(&row, &batch, NOW);
    assert_eq!(saved(&store), accepted);

    let first = NOW + HALF_HOUR;
    step(&mut d, first - 1, Call::snapshot(&row), first);
    step(&mut d, first - 1, None, first);
    let mut d = driver(&store);
    step(&mut d, first - 1, Call::snapshot(&row), first);
    assert_eq!(saved(&store), accepted);
    step(
        &mut d,
        first,
        Call::Read(id, receipt(NOW, Delivery::Waiting)),
        first - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted);

    let mut d = driver(&store);
    let restart = first + 1;
    step(&mut d, restart, Call::snapshot(&row), restart);
    step(
        &mut d,
        restart,
        Call::Read(id, receipt(NOW, Delivery::Waiting)),
        restart + BACKSTOP,
    );
    let second = restart + HALF_HOUR;
    step(&mut d, second - 1, Call::snapshot(&row), second);
    step(&mut d, second - 1, None, second);
    step(
        &mut d,
        second,
        Call::Read(id, receipt(NOW, Delivery::Waiting)),
        second - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted);

    let third = second + HALF_HOUR;
    step(&mut d, third - 1, Call::snapshot(&row), third);
    step(
        &mut d,
        third,
        Call::Read(id, receipt(NOW, Delivery::Delivered)),
        third,
    );
    let mut delivered = live(&row, Some("pending"));
    delivered.debits = accepted.debits;
    assert_eq!(saved(&store), delivered);
    step(
        &mut d,
        third,
        Call::source(&row, Some("pending"), None, Err(Unavailable)),
        third + RETRY,
    );
    assert_eq!(saved(&store), delivered);
    step(&mut d, third + RETRY - 1, None, third + RETRY);
    step(
        &mut d,
        third + RETRY,
        Call::source(&row, Some("pending"), None, nothing(Some("pending"), false)),
        third - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), delivered);
}

#[test]
fn replayed_old_acceptance_reads_immediately_and_keeps_original_time() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let old = NOW - 2 * HALF_HOUR;
    let batch = frozen("old-acceptance", old);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(
            &row,
            id(&before),
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: old,
                replayed: true,
            }),
        ),
        NOW,
    );
    let expected = accepted(&row, &batch, old);
    assert_eq!(saved(&store), expected);
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), receipt(old, Delivery::Waiting)),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), expected);
}

#[test]
fn twentieth_notice_blocks_a_new_draw_until_exactly_twenty_four_hours() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let mut before = live(&row, None);
    let oldest = NOW - 19 * HALF_HOUR;
    for n in 0..19 {
        before.debits.push(Debit {
            batch_id: format!("{n:064x}"),
            accepted_at_ms: oldest + n * HALF_HOUR,
        });
    }
    seed(&store, &before, NOW);
    let mut d = driver(&store);
    let batch = frozen("twentieth", NOW);
    let id = intent(&row, &batch).batch_id;
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    assert_eq!(
        saved(&store),
        with_phase(
            before.clone(),
            Phase::Intent {
                batch: intent(&row, &batch)
            }
        )
    );
    step(&mut d, NOW, Call::Read(&id, Ok(ReadAnswer::Unknown)), NOW);
    step(
        &mut d,
        NOW,
        Call::Submit(
            &row,
            &id,
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    let mut twentieth = accepted(&row, &batch, NOW);
    twentieth.debits.splice(0..0, before.debits);
    assert_eq!(saved(&store), twentieth);
    let due = oldest + DAY;
    let mut d = driver(&store);
    step(&mut d, due - 1, Call::snapshot(&row), due);
    d.hint(A, row.revision);
    step(&mut d, due - 1, None, due);
    step(
        &mut d,
        due,
        Call::Read(&id, receipt(NOW, Delivery::Delivered)),
        due,
    );
    let mut delivered = live(&row, Some("pending"));
    delivered.debits = twentieth.debits;
    assert_eq!(saved(&store), delivered);
    let next = Batch {
        position: "next-position".into(),
        ..frozen("twenty-first", due)
    };
    let mut pending = intent(&row, &next);
    let next_id = pending.batch_id.clone();
    step(
        &mut d,
        due,
        Call::source(
            &row,
            Some("pending"),
            None,
            Ok(SourceAnswer::Batch(next.clone())),
        ),
        due,
    );
    step(
        &mut d,
        due,
        Call::Read(&next_id, Ok(ReadAnswer::Unknown)),
        due,
    );
    step(
        &mut d,
        due,
        Call::Submit(
            &row,
            &next_id,
            &next,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: due,
                replayed: false,
            }),
        ),
        due - 1 + BACKSTOP,
    );
    pending.acceptance_recorded = true;
    let mut expected = with_phase(
        delivered,
        Phase::Accepted {
            batch: pending,
            obsolete: false,
        },
    );
    expected.debits.remove(0);
    expected.debits.push(Debit {
        batch_id: next_id,
        accepted_at_ms: due,
    });
    assert_eq!(saved(&store), expected);
}

#[test]
fn idle_cooldown_wakes_at_eligibility_without_another_hint() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("already-delivered", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Err(Unavailable)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), receipt(NOW, Delivery::Delivered)),
        NOW + RETRY,
    );
    let mut delivered = live(&row, Some("pending"));
    delivered.debits = accepted(&row, &batch, NOW).debits;
    assert_eq!(saved(&store), delivered);
    d.hint(A, row.revision);
    step(&mut d, NOW + RETRY, None, NOW + BACKSTOP);
    let eligible = NOW + HALF_HOUR;
    step(&mut d, eligible - 1, Call::snapshot(&row), eligible);
    step(&mut d, eligible - 1, None, eligible);
    step(
        &mut d,
        eligible,
        Call::source(&row, Some("pending"), None, nothing(Some("pending"), false)),
        eligible - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), delivered);
}

#[test]
fn long_downtime_after_lost_submit_reconciles_delivery_without_resending() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("long-outage", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Err(Unavailable)),
        NOW,
    );
    assert_eq!(saved(&store), before);
    let later = NOW + 31 * DAY;
    let mut d = driver(&store);
    step(&mut d, later, Call::snapshot(&row), later);
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        later,
        Call::Read(id(&before), receipt(NOW, Delivery::Delivered)),
        later,
    );
    assert_eq!(saved(&store), live(&row, Some("pending")));
    step(
        &mut d,
        later,
        Call::source(&row, Some("pending"), None, nothing(Some("pending"), false)),
        later + BACKSTOP,
    );
}

#[test]
fn lost_submit_at_thirty_days_reads_unknown_then_closes_without_resending() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("age-boundary", NOW - 30 * DAY + RETRY);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Err(Unavailable)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW + RETRY,
    );
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        NOW + RETRY,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW + RETRY,
    );
    assert_eq!(
        saved(&store),
        with_phase(
            live(&row, None),
            Phase::Closing {
                batch: intent(&row, &batch)
            }
        )
    );
    step(
        &mut d,
        NOW + RETRY,
        Call::Close(id(&before), Ok(CloseAnswer::Closed)),
        NOW + RETRY,
    );
}

#[test]
fn rollback_keeps_idle_cooldown_and_caps_the_backstop_wait() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let mut before = live(&row, Some("safe"));
    before.debits = accepted(&row, &frozen("delivered", NOW), NOW).debits;
    seed(&store, &before, NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW + BACKSTOP);
    let rollback = NOW - 6 * HALF_HOUR;
    step(&mut d, rollback, None, rollback + BACKSTOP);
    for boundary in 1..=6 {
        let next = rollback + boundary * BACKSTOP;
        step(&mut d, next - 1, None, next);
        step(&mut d, next, Call::snapshot(&row), next + BACKSTOP);
        assert_eq!(saved(&store), before);
    }
    let eligible = NOW + HALF_HOUR;
    step(&mut d, eligible - 1, Call::snapshot(&row), eligible);
    step(
        &mut d,
        eligible,
        Call::source(&row, Some("safe"), None, nothing(Some("safe"), false)),
        eligible - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), before);
}

#[test]
fn rollback_caps_pending_snapshot_retry_at_its_current_interval() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let before = live(&row, Some("safe"));
    seed(&store, &before, NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::Snapshot(Err(Unavailable)), NOW + RETRY);
    step(
        &mut d,
        NOW + RETRY,
        Call::Snapshot(Err(Unavailable)),
        NOW + 3 * RETRY,
    );
    let rollback = NOW - 6 * HALF_HOUR;
    let retry = rollback + 2 * RETRY;
    step(&mut d, rollback, None, retry);
    step(&mut d, retry - 1, None, retry);
    assert_eq!(saved(&store), before);
    step(&mut d, retry, Call::snapshot(&row), retry);
    step(
        &mut d,
        retry,
        Call::source(&row, Some("safe"), None, nothing(Some("safe"), false)),
        retry + BACKSTOP,
    );
}

#[test]
fn rollback_caps_pending_withdrawal_retry_at_its_current_interval() {
    let db = Db::new();
    let store = db.open();
    let old = route(1);
    let new = route(2);
    let before = live(&old, Some("safe"));
    seed(&store, &before, NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&new), NOW);
    let mut fenced = before.clone();
    fenced.state = RowState::EditFence {
        work: before.state.work().unwrap().clone(),
    };
    assert_eq!(saved(&store), fenced);
    step(
        &mut d,
        NOW,
        Call::Withdraw(A, old.revision, Err(Unavailable)),
        NOW + RETRY,
    );
    step(
        &mut d,
        NOW + RETRY,
        Call::Withdraw(A, old.revision, Err(Unavailable)),
        NOW + 3 * RETRY,
    );
    let rollback = NOW - 6 * HALF_HOUR;
    let retry = rollback + 2 * RETRY;
    step(&mut d, rollback, None, retry);
    step(&mut d, retry - 1, None, retry);
    assert_eq!(saved(&store), fenced);
    step(
        &mut d,
        retry,
        Call::Withdraw(A, old.revision, Ok(WithdrawDone)),
        retry,
    );
    assert_eq!(saved(&store), live(&new, None));
    step(
        &mut d,
        retry,
        Call::source(&new, None, None, nothing(None, false)),
        rollback + BACKSTOP,
    );
}

#[test]
fn withdrawn_notice_keeps_its_debit_and_discards_exactly_its_reference() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("withdrawn", NOW);
    let mut before = accepted(&row, &batch, NOW);
    before.state.work_mut().unwrap().safe_position = Some("safe".into());
    seed(&store, &before, NOW);
    let due = NOW + HALF_HOUR;
    let mut d = driver(&store);
    step(&mut d, due - 1, Call::snapshot(&row), due);
    step(
        &mut d,
        due,
        Call::Read(id(&before), receipt(NOW, Delivery::Withdrawn)),
        due,
    );
    let discarded = with_phase(
        before.clone(),
        Phase::Discarding {
            batch: before.state.work().unwrap().phase.batch().unwrap().clone(),
        },
    );
    assert_eq!(saved(&store), discarded);
    step(
        &mut d,
        due,
        Call::source(&row, Some("safe"), Some("withdrawn"), Err(Unavailable)),
        due + RETRY,
    );
    assert_eq!(saved(&store), discarded);
    step(
        &mut d,
        due + RETRY,
        Call::source(
            &row,
            Some("safe"),
            Some("withdrawn"),
            nothing(Some("safe"), false),
        ),
        due + RETRY,
    );
    assert_eq!(saved(&store), with_phase(before, Phase::Idle {}));
    step(
        &mut d,
        due + RETRY,
        Call::source(&row, Some("safe"), None, nothing(Some("safe"), false)),
        due - 1 + BACKSTOP,
    );
}

#[test]
fn reboot_after_close_repeats_discard_a_and_switches_to_closing_replacement_b() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let a = frozen("discard-A", NOW);
    let b = frozen("replacement-B", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &a);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &a, Ok(SubmitAnswer::BatchConflict)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Close(id(&before), Ok(CloseAnswer::Closed)),
        NOW,
    );
    let discarded = with_phase(
        live(&row, None),
        Phase::Discarding {
            batch: intent(&row, &a),
        },
    );
    assert_eq!(saved(&store), discarded);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, Some("discard-A"), Err(Unavailable)),
        NOW + RETRY,
    );
    assert_eq!(saved(&store), discarded);
    step(&mut d, NOW + RETRY - 1, None, NOW + RETRY);
    let now = NOW + RETRY;
    step(
        &mut d,
        now,
        Call::source(&row, None, Some("discard-A"), Ok(changed(&b, None))),
        now,
    );
    let pending = pending(&row, &b, BatchTime::FirstObservedAt(now));
    let closing = with_phase(
        live(&row, None),
        Phase::Closing {
            batch: pending.clone(),
        },
    );
    assert_eq!(saved(&store), closing);
    step(
        &mut d,
        now,
        Call::Close(id(&closing), Ok(CloseAnswer::Closed)),
        now,
    );
    assert_eq!(
        saved(&store),
        with_phase(live(&row, None), Phase::Discarding { batch: pending })
    );
    step(
        &mut d,
        now,
        Call::source(&row, None, Some("replacement-B"), nothing(None, false)),
        now,
    );
    assert_eq!(saved(&store), live(&row, None));
    step(
        &mut d,
        now,
        Call::source(&row, None, None, nothing(None, false)),
        NOW + BACKSTOP,
    );
}

#[test]
fn settlements_save_an_intent_during_cooldown_but_only_unchanged_content_submits() {
    for settle_previous in [false, true] {
        for content_changed in [false, true] {
            let db = Db::new();
            let store = db.open();
            let old = route(1);
            let row = route(if settle_previous { 2 } else { 1 });
            let old_body = frozen("old", NOW);
            let mut batch = intent(&old, &old_body);
            batch.acceptance_recorded = true;
            let mut base = live(&row, None);
            base.debits = accepted(&old, &old_body, NOW).debits;
            let phase = if settle_previous {
                batch.disposition = Some(Disposition::Discard);
                Phase::Previous {
                    batch: batch.clone(),
                }
            } else {
                Phase::Discarding {
                    batch: batch.clone(),
                }
            };
            let before = with_phase(base.clone(), phase);
            seed(&store, &before, NOW);
            let mut d = driver(&store);
            step(&mut d, NOW, Call::snapshot(&row), NOW);
            let replacement = frozen("replacement", NOW);
            let answer = Ok(SourceAnswer::Batch(replacement.clone()));
            let call = if settle_previous {
                step(
                    &mut d,
                    NOW,
                    Call::Withdraw(A, old.revision, Ok(WithdrawDone)),
                    NOW,
                );
                assert_eq!(saved(&store), before);
                Call::Source(
                    &row,
                    SourceOperation::SettlePrevious {
                        tuple: batch.tuple(),
                        disposition: Disposition::Discard,
                    },
                    answer,
                )
            } else {
                Call::source(&row, None, Some("old"), answer)
            };
            step(&mut d, NOW, call, NOW);
            let pending = intent(&row, &replacement);
            let expected = with_phase(
                base.clone(),
                Phase::Intent {
                    batch: pending.clone(),
                },
            );
            assert_eq!(saved(&store), expected);
            step(
                &mut d,
                NOW,
                Call::Read(id(&expected), Ok(ReadAnswer::Unknown)),
                NOW + BACKSTOP,
            );
            let due = NOW + HALF_HOUR;
            step(&mut d, due - 1, Call::snapshot(&row), due);
            step(&mut d, due - 1, None, due);
            assert_eq!(saved(&store), expected);
            let returned = Batch {
                count: if content_changed { 8 } else { 7 },
                ..replacement.clone()
            };
            step(
                &mut d,
                due,
                Call::source(&row, None, None, Ok(SourceAnswer::Batch(returned))),
                due,
            );
            if content_changed {
                assert_eq!(
                    saved(&store),
                    with_phase(
                        base.clone(),
                        Phase::Closing {
                            batch: pending.clone()
                        }
                    )
                );
                step(
                    &mut d,
                    due,
                    Call::Close(id(&expected), Ok(CloseAnswer::Closed)),
                    due,
                );
                assert_eq!(
                    saved(&store),
                    with_phase(base, Phase::Discarding { batch: pending })
                );
            } else {
                assert_eq!(saved(&store), expected);
                step(
                    &mut d,
                    due,
                    Call::Submit(
                        &row,
                        id(&expected),
                        &replacement,
                        Ok(SubmitAnswer::Accepted {
                            accepted_at_ms: due,
                            replayed: false,
                        }),
                    ),
                    due - 1 + BACKSTOP,
                );
                let mut after = accepted(&row, &replacement, due);
                after.debits.splice(0..0, base.debits);
                assert_eq!(saved(&store), after);
            }
        }
    }
}

fn reject_row_update(store: &Store) {
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_notice AFTER UPDATE ON meta
             WHEN NEW.key = 'mail_notice:assignment'
             BEGIN SELECT RAISE(ABORT, 'test rollback'); END;",
            )?;
            Ok(())
        })
        .unwrap();
}

fn allow_row_update(store: &Store) {
    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_notice")?;
            Ok(())
        })
        .unwrap();
}

fn cut_in_commit(store: &Arc<Store>) {
    let owner = Arc::downgrade(store);
    store
        .with_writer_for_test(|conn| {
            conn.commit_hook(Some(move || {
                owner.upgrade().unwrap().cut();
                false // SQLite commits; Store::write reports the cut afterward.
            }))
        })
        .unwrap();
}

#[test]
fn rolled_back_intent_reloads_before_the_next_draw() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("rolled-back", NOW);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    reject_row_update(&store);
    let reports = step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW + RETRY,
    );
    assert_report(reports, Report::Suspended(Suspension::RecordUnavailable));
    assert_eq!(saved(&store), live(&row, None));
    allow_row_update(&store);
    let due = NOW + RETRY;
    step(&mut d, due - 1, None, due);
    step(&mut d, due, None, due);
    assert_eq!(saved(&store), live(&row, None));
    step(
        &mut d,
        due,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        due,
    );
    let expected = with_phase(
        live(&row, None),
        Phase::Intent {
            batch: intent(&row, &batch),
        },
    );
    assert_eq!(saved(&store), expected);
    step(
        &mut d,
        due,
        Call::Read(id(&expected), Ok(ReadAnswer::Unknown)),
        due,
    );
    step(
        &mut d,
        due,
        Call::Submit(&row, id(&expected), &batch, Ok(SubmitAnswer::Closed)),
        due,
    );
}

#[test]
fn committed_intent_reported_as_failed_reopens_and_reads_receipt_first() {
    let db = Db::new();
    let row = route(1);
    let batch = frozen("committed-intent", NOW);
    {
        let store = Arc::new(db.open());
        let mut d = driver(&store);
        step(&mut d, NOW, Call::snapshot(&row), NOW);
        cut_in_commit(&store);
        let reports = step(
            &mut d,
            NOW,
            Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
            None,
        );
        assert_report(reports, Report::Suspended(Suspension::RecordUnavailable));
        assert!(store.is_cut());
        step(&mut d, NOW + RETRY, None, None);
    }
    let store = db.open();
    let before = with_phase(
        live(&row, None),
        Phase::Intent {
            batch: intent(&row, &batch),
        },
    );
    assert_eq!(saved(&store), before);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), receipt(NOW, Delivery::Waiting)),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted(&row, &batch, NOW));
    let due = NOW + HALF_HOUR;
    step(&mut d, due - 1, Call::snapshot(&row), due);
    step(
        &mut d,
        due,
        Call::Read(id(&before), receipt(NOW, Delivery::Waiting)),
        due - 1 + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted(&row, &batch, NOW));
}

#[test]
fn committed_acceptance_reported_as_failed_does_not_debit_or_submit_again() {
    let db = Db::new();
    let row = route(1);
    let batch = frozen("committed-acceptance", NOW);
    {
        let store = Arc::new(db.open());
        let mut d = driver(&store);
        let before = begin(&store, &mut d, &row, &batch);
        cut_in_commit(&store);
        let reports = step(
            &mut d,
            NOW,
            Call::Submit(
                &row,
                id(&before),
                &batch,
                Ok(SubmitAnswer::Accepted {
                    accepted_at_ms: NOW,
                    replayed: false,
                }),
            ),
            None,
        );
        assert_report(reports, Report::Suspended(Suspension::RecordUnavailable));
        assert!(store.is_cut());
        step(&mut d, NOW + RETRY, None, None);
    }
    let store = db.open();
    let expected = accepted(&row, &batch, NOW);
    assert_eq!(saved(&store), expected);
    let mut d = driver(&store);
    let due = NOW + HALF_HOUR;
    step(&mut d, due - 1, Call::snapshot(&row), due);
    step(
        &mut d,
        due,
        Call::Read(id(&expected), receipt(NOW, Delivery::Delivered)),
        due,
    );
    let mut delivered = live(&row, Some("pending"));
    delivered.debits = expected.debits;
    assert_eq!(saved(&store), delivered);
    step(
        &mut d,
        due,
        Call::source(&row, Some("pending"), None, nothing(Some("pending"), false)),
        due - 1 + BACKSTOP,
    );
}

#[test]
fn cut_after_intent_commit_prevents_submit_and_reopen_requires_fresh_evidence() {
    let db = Db::new();
    let row = route(1);
    let batch = frozen("cut-before-submit", NOW);
    let before = {
        let store = db.open();
        let mut d = driver(&store);
        let before = begin(&store, &mut d, &row, &batch);
        store.cut();
        step(&mut d, NOW, None, None);
        before
    };
    let store = db.open();
    assert_eq!(saved(&store), before);
    let mut d = driver(&store);
    step(&mut d, NOW, Call::snapshot(&row), NOW);
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), Ok(ReadAnswer::Unknown)),
        NOW,
    );
    assert_eq!(saved(&store), before);
    step(
        &mut d,
        NOW,
        Call::source(&row, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Submit(
            &row,
            id(&before),
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    assert_eq!(saved(&store), accepted(&row, &batch, NOW));
}

#[test]
fn restart_before_the_delivered_position_commit_rereads_before_acknowledging() {
    let db = Db::new();
    let store = db.open();
    let row = route(1);
    let batch = frozen("lost-acceptance", NOW);
    let mut d = driver(&store);
    let before = begin(&store, &mut d, &row, &batch);
    step(
        &mut d,
        NOW,
        Call::Submit(&row, id(&before), &batch, Err(Unavailable)),
        NOW,
    );
    step(
        &mut d,
        NOW,
        Call::Read(id(&before), receipt(NOW, Delivery::Waiting)),
        NOW + RETRY,
    );
    let waiting = accepted(&row, &batch, NOW);
    assert_eq!(saved(&store), waiting);

    let due = NOW + HALF_HOUR;
    step(&mut d, due - 1, Call::snapshot(&row), due);
    reject_row_update(&store);
    let reports = step(
        &mut d,
        due,
        Call::Read(id(&before), receipt(NOW, Delivery::Delivered)),
        due + RETRY,
    );
    assert_report(reports, Report::Suspended(Suspension::RecordUnavailable));
    assert_eq!(saved(&store), waiting);
    allow_row_update(&store);
    let mut d = driver(&store);
    step(&mut d, due, Call::snapshot(&row), due);
    assert_eq!(saved(&store), waiting);
    step(
        &mut d,
        due,
        Call::Read(id(&before), receipt(NOW, Delivery::Delivered)),
        due,
    );
    let mut delivered = live(&row, Some("pending"));
    delivered.debits = waiting.debits;
    assert_eq!(saved(&store), delivered);
    step(
        &mut d,
        due,
        Call::source(&row, Some("pending"), None, nothing(Some("pending"), false)),
        due + BACKSTOP,
    );
}
