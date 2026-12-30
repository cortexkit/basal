use std::path::PathBuf;

use super::{test_port::*, *};
use crate::store::{Durability, Store};

const MINUTE: i64 = 60_000;
const BACKSTOP: i64 = 5 * MINUTE;
const HALF_HOUR: i64 = 30 * MINUTE;
const DAY: i64 = 24 * 60 * MINUTE;
const START: i64 = 100 * DAY;
const RETRY: i64 = 5_000;
const ASSIGNMENT: &str = "expiry-assignment";
const SAFE: &str = "last-delivered";
const PENDING: &str = "pending-position";
const REFERENCE: &str = "frozen-reference";

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

struct Fixture {
    store: Store,
    _scratch: Scratch,
    route: Assignment,
}

impl Fixture {
    fn new() -> Self {
        let scratch = Scratch(crate::test_support::timestamp_scratch(
            "mail-notice",
            "expiry",
        ));
        let store = Store::open(scratch.0.join("core.db"), Durability::throwaway()).unwrap();
        Self {
            store,
            _scratch: scratch,
            route: Assignment {
                identity: AssignmentIdentity {
                    assignment_id: ASSIGNMENT.into(),
                    agent_id: "agent".into(),
                    source: Source::Gmail,
                    computer_id: "here".into(),
                    module_id: "mail".into(),
                },
                revision: 9.into(),
                address: "expiry@example.invalid".into(),
            },
        }
    }

    fn live(&self, position: Option<&str>) -> Record {
        let mut row = Record::live(self.route.identity.clone(), self.route.revision);
        row.state.work_mut().unwrap().safe_position = position.map(str::to_owned);
        row
    }

    fn seed(&self, row: &Record, now: i64) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        records.commit(&self.store, row.clone(), now).unwrap();
    }

    #[track_caller]
    fn assert_saved(&self, row: &Record) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        assert_eq!(records.row(ASSIGNMENT), CachedRow::Ready(row));
    }

    #[track_caller]
    fn restart(&self, now: i64, due: i64, row: &Record) -> Driver<'_> {
        let mut driver = Driver::new(&self.store, "here".into());
        step(&mut driver, now, Call::snapshot(&self.route), due);
        self.assert_saved(row);
        driver
    }

    #[track_caller]
    fn assert_null_draw(&self, driver: &mut Driver<'_>, now: i64, due: i64, row: &Record) {
        step(
            driver,
            now,
            Call::source(&self.route, None, None, Ok(nothing(None))),
            due,
        );
        self.assert_saved(row);
    }
}

fn frozen(checked_at_ms: i64) -> Batch {
    Batch {
        position: PENDING.into(),
        batch_ref: REFERENCE.into(),
        count: 7,
        checked_at_ms,
    }
}

fn pending(route: &Assignment, revision: Revision, time: BatchTime) -> PendingBatch {
    let batch_id = batch_id(
        &route.identity,
        BatchTuple {
            revision,
            position: PENDING,
            batch_ref: REFERENCE,
        },
    );
    let fingerprint = if let BatchTime::CheckedAt(checked) = time {
        let batch = frozen(checked);
        let mut original_route = route.clone();
        original_route.revision = revision;
        Some(submit_fingerprint(
            &SubmitRequest::new(&batch_id, &original_route, &batch, checked).unwrap(),
        ))
    } else {
        None
    };
    PendingBatch {
        revision,
        position: PENDING.into(),
        batch_ref: REFERENCE.into(),
        batch_id,
        time,
        fingerprint,
        acceptance_recorded: false,
        disposition: None,
    }
}

fn phase(mut row: Record, phase: Phase) -> Record {
    row.state.work_mut().unwrap().phase = phase;
    row
}

fn idle(mut row: Record, position: Option<&str>) -> Record {
    *row.state.work_mut().unwrap() = Work {
        safe_position: position.map(str::to_owned),
        ..Work::default()
    };
    row
}

fn debit(row: &mut Record, id: &str, time: i64) {
    row.debits.push(Debit {
        batch_id: id.into(),
        accepted_at_ms: time,
    });
}

fn other_debit(row: &mut Record, time: i64) {
    debit(row, &"0".repeat(64), time);
}

fn receipt(accepted_at_ms: i64, delivery: Delivery) -> Receipt {
    Receipt {
        accepted_at_ms,
        delivery,
    }
}

fn read_receipt(id: &str, accepted_at_ms: i64, delivery: Delivery) -> Call<'_> {
    Call::Read(
        id,
        Ok(ReadAnswer::Receipt(receipt(accepted_at_ms, delivery))),
    )
}

fn changed(revision: Option<Revision>) -> SourceAnswer {
    SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: revision,
        position: PENDING.into(),
        batch_ref: REFERENCE.into(),
    })
}

fn nothing(position: Option<&str>) -> SourceAnswer {
    SourceAnswer::Nothing {
        position: position.map(str::to_owned),
        more: false,
    }
}

#[track_caller]
fn assert_report(reports: Vec<AssignmentReport>, report: Report) {
    assert_eq!(
        reports,
        [AssignmentReport {
            assignment_id: ASSIGNMENT.into(),
            report,
        }]
    );
}

fn start_uncertain<'a>(f: &'a Fixture, now: i64, batch: &Batch) -> (Driver<'a>, Record) {
    let live = f.live(Some(SAFE));
    f.seed(&live, now);
    let mut driver = f.restart(now, now, &live);
    let batch_record = pending(
        &f.route,
        f.route.revision,
        BatchTime::CheckedAt(batch.checked_at_ms),
    );
    let id = batch_record.batch_id.clone();
    let intent = phase(
        live,
        Phase::Intent {
            batch: batch_record,
        },
    );
    step(
        &mut driver,
        now,
        Call::source(
            &f.route,
            Some(SAFE),
            None,
            Ok(SourceAnswer::Batch(batch.clone())),
        ),
        now,
    );
    f.assert_saved(&intent);
    step(
        &mut driver,
        now,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        now,
    );
    step(
        &mut driver,
        now,
        Call::Submit(&f.route, &id, batch, Err(Unavailable)),
        now,
    );
    f.assert_saved(&intent);
    step(
        &mut driver,
        now,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        now + RETRY,
    );
    f.assert_saved(&intent);
    (driver, intent)
}

#[test]
fn waiting_notice_becomes_obsolete_at_day_30_and_retries_a_lost_withdrawal() {
    obsolete_waiting(false, Delivery::Delivered);
}

#[test]
fn restart_reads_an_obsolete_notice_before_repeating_the_withdrawal() {
    obsolete_waiting(true, Delivery::Withdrawn);
}

fn obsolete_waiting(restart: bool, delivery: Delivery) {
    let f = Fixture::new();
    let bound = START + 30 * DAY;
    let mut batch = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    batch.acceptance_recorded = true;
    let id = batch.batch_id.clone();
    let mut row = phase(
        f.live(Some(SAFE)),
        Phase::Accepted {
            batch: batch.clone(),
            obsolete: false,
        },
    );
    debit(&mut row, &id, START);
    f.seed(&row, bound - 1);
    let mut driver = f.restart(bound - 1, bound - 1, &row);
    step(
        &mut driver,
        bound - 1,
        read_receipt(&id, START, Delivery::Waiting),
        bound,
    );
    f.assert_saved(&row);

    step(&mut driver, bound, None, bound);
    let obsolete = phase(
        row,
        Phase::Accepted {
            batch: batch.clone(),
            obsolete: true,
        },
    );
    f.assert_saved(&obsolete);
    step(
        &mut driver,
        bound,
        read_receipt(&id, START, Delivery::Waiting),
        bound,
    );
    step(
        &mut driver,
        bound,
        Call::Withdraw(ASSIGNMENT, f.route.revision, Err(Unavailable)),
        bound + RETRY,
    );
    f.assert_saved(&obsolete);
    step(&mut driver, bound + RETRY - 1, None, bound + RETRY);

    let now = bound + RETRY;
    let backstop = if restart {
        drop(driver);
        driver = f.restart(now, now, &obsolete);
        step(
            &mut driver,
            now,
            read_receipt(&id, START, Delivery::Waiting),
            now,
        );
        now + BACKSTOP
    } else {
        bound - 1 + BACKSTOP
    };
    step(
        &mut driver,
        now,
        Call::Withdraw(ASSIGNMENT, f.route.revision, Ok(WithdrawDone)),
        now + if restart { RETRY } else { 2 * RETRY },
    );
    f.assert_saved(&obsolete);
    let now = now + if restart { RETRY } else { 2 * RETRY };
    step(
        &mut driver,
        now,
        read_receipt(&id, START, Delivery::Waiting),
        now + if restart { 2 * RETRY } else { 4 * RETRY },
    );
    f.assert_saved(&obsolete);

    let now = now + if restart { 2 * RETRY } else { 4 * RETRY };
    step(&mut driver, now, read_receipt(&id, START, delivery), now);
    if delivery == Delivery::Delivered {
        let delivered = idle(obsolete, Some(PENDING));
        f.assert_saved(&delivered);
        step(
            &mut driver,
            now,
            Call::source(&f.route, Some(PENDING), None, Ok(nothing(Some(PENDING)))),
            backstop,
        );
        f.assert_saved(&delivered);
    } else {
        let discarded = phase(obsolete, Phase::Discarding { batch });
        f.assert_saved(&discarded);
        step(
            &mut driver,
            now,
            Call::source(
                &f.route,
                Some(SAFE),
                Some(REFERENCE),
                Ok(nothing(Some(SAFE))),
            ),
            now,
        );
        let settled = idle(discarded, Some(SAFE));
        f.assert_saved(&settled);
        step(
            &mut driver,
            now,
            Call::source(&f.route, Some(SAFE), None, Ok(nothing(Some(SAFE)))),
            backstop,
        );
        f.assert_saved(&settled);
    }
}

#[test]
fn changed_batch_after_a_lost_submit_only_advances_on_delivery() {
    obsolete_changed(Delivery::Delivered);
}

#[test]
fn changed_batch_after_a_lost_submit_only_discards_after_withdrawn() {
    obsolete_changed(Delivery::Withdrawn);
}

fn obsolete_changed(delivery: Delivery) {
    let f = Fixture::new();
    let batch = frozen(START);
    let (mut driver, intent) = start_uncertain(&f, START, &batch);
    let local = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    let id = &local.batch_id;

    let now = START + RETRY;
    step(
        &mut driver,
        now,
        Call::source(&f.route, Some(SAFE), None, Ok(changed(None))),
        now,
    );
    let closing = phase(
        intent,
        Phase::Closing {
            batch: local.clone(),
        },
    );
    f.assert_saved(&closing);
    step(
        &mut driver,
        now,
        Call::Close(id, Ok(CloseAnswer::Unknown)),
        now + RETRY,
    );
    f.assert_saved(&closing);
    step(&mut driver, now + RETRY - 1, None, now + RETRY);

    let now = now + RETRY;
    step(
        &mut driver,
        now,
        Call::Close(
            id,
            Ok(CloseAnswer::Receipt(receipt(START, Delivery::Waiting))),
        ),
        now,
    );
    let mut accepted = local.clone();
    accepted.acceptance_recorded = true;
    let mut obsolete = phase(
        closing,
        Phase::Accepted {
            batch: accepted.clone(),
            obsolete: true,
        },
    );
    debit(&mut obsolete, id, START);
    f.assert_saved(&obsolete);
    step(
        &mut driver,
        now,
        Call::Withdraw(ASSIGNMENT, f.route.revision, Ok(WithdrawDone)),
        now + RETRY,
    );
    f.assert_saved(&obsolete);

    let now = now + RETRY;
    if delivery == Delivery::Delivered {
        step(
            &mut driver,
            now,
            read_receipt(id, START, delivery),
            START + BACKSTOP,
        );
        let delivered = idle(obsolete, Some(PENDING));
        f.assert_saved(&delivered);
        let eligible = START + HALF_HOUR;
        step(&mut driver, eligible, Call::snapshot(&f.route), eligible);
        step(
            &mut driver,
            eligible,
            Call::source(&f.route, Some(PENDING), None, Ok(nothing(Some(PENDING)))),
            eligible + BACKSTOP,
        );
        f.assert_saved(&delivered);
    } else {
        step(&mut driver, now, read_receipt(id, START, delivery), now);
        let discarding = phase(obsolete, Phase::Discarding { batch: accepted });
        f.assert_saved(&discarding);
        step(
            &mut driver,
            now,
            Call::source(
                &f.route,
                Some(SAFE),
                Some(REFERENCE),
                Ok(nothing(Some(SAFE))),
            ),
            START + BACKSTOP,
        );
        f.assert_saved(&idle(discarding, Some(SAFE)));
    }
}

#[test]
fn revalidation_one_millisecond_before_expiry_does_not_authorize_submit_at_day_30() {
    let f = Fixture::new();
    let bound = START + 30 * DAY;
    let batch = frozen(START);
    let (mut driver, intent) = start_uncertain(&f, bound - RETRY - 1, &batch);
    let saved_batch = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    let id = &saved_batch.batch_id;
    step(
        &mut driver,
        bound - 1,
        Call::source(&f.route, Some(SAFE), None, Ok(SourceAnswer::Batch(batch))),
        bound - 1,
    );
    f.assert_saved(&intent);
    step(
        &mut driver,
        bound,
        Call::Read(id, Ok(ReadAnswer::Unknown)),
        bound,
    );
    let closing = phase(
        intent,
        Phase::Closing {
            batch: saved_batch.clone(),
        },
    );
    f.assert_saved(&closing);
    step(
        &mut driver,
        bound,
        Call::Close(id, Ok(CloseAnswer::Closed)),
        bound,
    );
    f.assert_saved(&phase(closing, Phase::Discarding { batch: saved_batch }));
}

#[test]
fn reconstructed_closing_keeps_its_first_observation_and_never_closes_at_day_60() {
    let f = Fixture::new();
    let live = f.live(Some(SAFE));
    f.seed(&live, START);
    let mut driver = f.restart(START, START, &live);
    step(
        &mut driver,
        START,
        Call::source(&f.route, Some(SAFE), None, Ok(changed(None))),
        START,
    );
    let tuple = pending(
        &f.route,
        f.route.revision,
        BatchTime::FirstObservedAt(START),
    );
    let id = &tuple.batch_id;
    let closing = phase(
        live,
        Phase::Closing {
            batch: tuple.clone(),
        },
    );
    f.assert_saved(&closing);
    step(
        &mut driver,
        START,
        Call::Close(id, Ok(CloseAnswer::Closed)),
        START,
    );
    let discarding = phase(
        closing.clone(),
        Phase::Discarding {
            batch: tuple.clone(),
        },
    );
    f.assert_saved(&discarding);
    let repeat = START + DAY;
    drop(driver);
    let mut driver = f.restart(repeat, repeat, &discarding);
    step(
        &mut driver,
        repeat,
        Call::source(&f.route, Some(SAFE), Some(REFERENCE), Ok(changed(None))),
        repeat + RETRY,
    );
    f.assert_saved(&discarding);

    // This also exercises an ID that was not closed before the first restart.
    let g = Fixture::new();
    g.seed(&closing, START);
    let bound = START + 60 * DAY;
    let mut before = g.restart(bound - 1, bound - 1, &closing);
    step(
        &mut before,
        bound - 1,
        Call::Close(id, Ok(CloseAnswer::Unknown)),
        bound - 1 + RETRY,
    );
    g.assert_saved(&closing);
    drop(before);
    let mut after = g.restart(bound, bound, &closing);
    assert_report(
        step(
            &mut after,
            bound,
            Call::Read(id, Ok(ReadAnswer::Unknown)),
            bound,
        ),
        Report::ReceiptExpired,
    );
    let gap = idle(closing, None);
    g.assert_saved(&gap);
    g.assert_null_draw(&mut after, bound, bound + BACKSTOP, &gap);
}

#[test]
fn reloaded_discard_requires_fresh_proof_at_day_90() {
    proof_on_reload(BatchTime::CheckedAt(START), START + 90 * DAY, false);
}

#[test]
fn reloaded_discard_of_a_reconstructed_tuple_requires_fresh_proof_at_day_60() {
    proof_on_reload(BatchTime::FirstObservedAt(START), START + 60 * DAY, false);
}

#[test]
fn reloaded_settlement_requires_fresh_proof_at_day_90() {
    proof_on_reload(BatchTime::CheckedAt(START), START + 90 * DAY, true);
}

#[test]
fn reloaded_settlement_of_a_reconstructed_tuple_requires_fresh_proof_at_day_60() {
    proof_on_reload(BatchTime::FirstObservedAt(START), START + 60 * DAY, true);
}

fn proof_on_reload(time: BatchTime, bound: i64, previous: bool) {
    let f = Fixture::new();
    let revision = if previous { 7.into() } else { f.route.revision };
    let mut tuple = pending(&f.route, revision, time);
    let id = tuple.batch_id.clone();
    let row = if previous {
        tuple.disposition = Some(Disposition::Discard);
        phase(
            f.live(None),
            Phase::Previous {
                batch: tuple.clone(),
            },
        )
    } else {
        phase(
            f.live(Some(SAFE)),
            Phase::Discarding {
                batch: tuple.clone(),
            },
        )
    };
    f.seed(&row, bound - 1);
    let mut driver = f.restart(bound - 1, bound - 1, &row);
    if previous {
        step(
            &mut driver,
            bound - 1,
            Call::Withdraw(ASSIGNMENT, revision, Ok(WithdrawDone)),
            bound - 1,
        );
        step(
            &mut driver,
            bound - 1,
            Call::settle(
                &f.route,
                tuple.tuple(),
                Disposition::Discard,
                Ok(changed(Some(revision))),
            ),
            bound - 1 + RETRY,
        );
    } else {
        step(
            &mut driver,
            bound - 1,
            Call::source(&f.route, Some(SAFE), Some(REFERENCE), Ok(changed(None))),
            bound - 1 + RETRY,
        );
    }
    f.assert_saved(&row);
    drop(driver);

    let mut driver = f.restart(bound, bound, &row);
    assert_report(
        step(
            &mut driver,
            bound,
            Call::Read(&id, Ok(ReadAnswer::Unknown)),
            bound,
        ),
        Report::ReceiptExpired,
    );
    let gap = idle(row, None);
    f.assert_saved(&gap);
    f.assert_null_draw(&mut driver, bound, bound + BACKSTOP, &gap);
}

#[test]
fn day_30_does_not_reset_closing_discarding_or_a_previous_disposition() {
    let bound = START + 30 * DAY;
    for previous in [false, true] {
        let f = Fixture::new();
        let revision = if previous { 7.into() } else { f.route.revision };
        let mut tuple = pending(&f.route, revision, BatchTime::CheckedAt(START));
        let id = tuple.batch_id.clone();
        let initial = if previous {
            tuple.disposition = Some(Disposition::Discard);
            phase(
                f.live(None),
                Phase::Previous {
                    batch: tuple.clone(),
                },
            )
        } else {
            phase(
                f.live(Some(SAFE)),
                Phase::Closing {
                    batch: tuple.clone(),
                },
            )
        };
        f.seed(&initial, bound - 1);
        let mut driver = f.restart(bound - 1, bound - 1, &initial);
        let expected = if previous {
            step(
                &mut driver,
                bound - 1,
                Call::Withdraw(ASSIGNMENT, revision, Ok(WithdrawDone)),
                bound - 1,
            );
            initial
        } else {
            step(
                &mut driver,
                bound - 1,
                Call::Close(&id, Ok(CloseAnswer::Unknown)),
                bound - 1 + RETRY,
            );
            step(&mut driver, bound, None, bound - 1 + RETRY);
            f.assert_saved(&initial);
            driver.reconnect();
            step(
                &mut driver,
                bound,
                Call::snapshot(&f.route),
                bound - 1 + RETRY,
            );
            drop(driver);
            driver = f.restart(bound, bound, &initial);
            step(
                &mut driver,
                bound,
                Call::Close(&id, Ok(CloseAnswer::Closed)),
                bound,
            );
            phase(
                initial,
                Phase::Discarding {
                    batch: tuple.clone(),
                },
            )
        };
        f.assert_saved(&expected);
        let call = if previous {
            Call::settle(
                &f.route,
                tuple.tuple(),
                Disposition::Discard,
                Ok(nothing(None)),
            )
        } else {
            Call::source(
                &f.route,
                Some(SAFE),
                Some(REFERENCE),
                Ok(nothing(Some(SAFE))),
            )
        };
        step(&mut driver, bound, call, bound);
        let position = (!previous).then_some(SAFE);
        let settled = idle(expected, position);
        f.assert_saved(&settled);
        step(
            &mut driver,
            bound,
            Call::source(&f.route, position, None, Ok(nothing(position))),
            bound + BACKSTOP - i64::from(previous),
        );
        f.assert_saved(&settled);
    }
}

#[test]
fn pruned_acceptance_unknown_backs_off_before_day_90_then_reports_a_gap() {
    expired_acceptance(false);
}

#[test]
fn pruned_acceptance_closed_suspends_before_day_90_then_reports_a_gap() {
    expired_acceptance(true);
}

fn expired_acceptance(closed: bool) {
    let f = Fixture::new();
    let bound = START + 90 * DAY;
    let mut tuple = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    tuple.acceptance_recorded = true;
    let id = tuple.batch_id.clone();
    let mut accepted = phase(
        f.live(Some(SAFE)),
        Phase::Accepted {
            batch: tuple,
            obsolete: true,
        },
    );
    // The old batch's debit is gone; a different, live debit still gates the next draw.
    other_debit(&mut accepted, bound - RETRY);
    f.seed(&accepted, bound - RETRY);
    let mut driver = f.restart(bound - RETRY, bound - RETRY, &accepted);
    let answer = || {
        if closed {
            ReadAnswer::Closed
        } else {
            ReadAnswer::Unknown
        }
    };
    let reports = step(
        &mut driver,
        bound - RETRY,
        Call::Read(&id, Ok(answer())),
        bound,
    );
    if closed {
        assert_report(
            reports,
            Report::Suspended(Suspension::ClosedAfterAcceptance),
        );
    } else {
        assert!(reports.is_empty());
    }
    f.assert_saved(&accepted);
    step(&mut driver, bound - 1, None, bound);
    let snapshot_due = bound - RETRY + BACKSTOP;
    assert_report(
        step(
            &mut driver,
            bound,
            Call::Read(&id, Ok(answer())),
            snapshot_due,
        ),
        Report::ReceiptExpired,
    );
    let gap = idle(accepted, None);
    f.assert_saved(&gap);
    step(&mut driver, snapshot_due - 1, None, snapshot_due);
    let eligible = bound - RETRY + HALF_HOUR;
    step(&mut driver, eligible, Call::snapshot(&f.route), eligible);
    f.assert_null_draw(&mut driver, eligible, eligible + BACKSTOP, &gap);
}

#[test]
fn unavailable_receipt_at_day_90_does_not_expire_proof_and_delivery_still_advances() {
    terminal_proof(Delivery::Delivered);
}

#[test]
fn unavailable_receipt_at_day_90_does_not_expire_proof_and_withdrawn_still_discards() {
    terminal_proof(Delivery::Withdrawn);
}

fn terminal_proof(delivery: Delivery) {
    let f = Fixture::new();
    let bound = START + 90 * DAY;
    let mut tuple = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    let id = tuple.batch_id.clone();
    let closing = phase(
        f.live(Some(SAFE)),
        Phase::Closing {
            batch: tuple.clone(),
        },
    );
    f.seed(&closing, bound);
    let mut driver = f.restart(bound, bound, &closing);
    assert!(
        step(
            &mut driver,
            bound,
            Call::Read(&id, Err(Unavailable)),
            bound + RETRY
        )
        .is_empty()
    );
    f.assert_saved(&closing);
    step(&mut driver, bound + RETRY - 1, None, bound + RETRY);

    let now = bound + RETRY;
    let mut accepted = closing;
    debit(&mut accepted, &id, bound);
    if delivery == Delivery::Delivered {
        step(
            &mut driver,
            now,
            read_receipt(&id, bound, delivery),
            bound + BACKSTOP,
        );
        let delivered = idle(accepted, Some(PENDING));
        f.assert_saved(&delivered);
        let eligible = bound + HALF_HOUR;
        step(&mut driver, eligible, Call::snapshot(&f.route), eligible);
        step(
            &mut driver,
            eligible,
            Call::source(&f.route, Some(PENDING), None, Ok(nothing(Some(PENDING)))),
            eligible + BACKSTOP,
        );
        f.assert_saved(&delivered);
    } else {
        step(&mut driver, now, read_receipt(&id, bound, delivery), now);
        tuple.acceptance_recorded = true;
        let discarding = phase(accepted, Phase::Discarding { batch: tuple });
        f.assert_saved(&discarding);
        step(
            &mut driver,
            now,
            Call::source(
                &f.route,
                Some(SAFE),
                Some(REFERENCE),
                Ok(nothing(Some(SAFE))),
            ),
            bound + BACKSTOP,
        );
        f.assert_saved(&idle(discarding, Some(SAFE)));
    }
}

#[test]
fn reset_of_a_clean_position_waits_for_eligibility_and_draws_from_null() {
    let f = Fixture::new();
    let mut live = f.live(Some(SAFE));
    other_debit(&mut live, START - HALF_HOUR + 1);
    f.seed(&live, START);
    let mut driver = f.restart(START, START + 1, &live);
    step(&mut driver, START, None, START + 1);
    assert_report(
        step(
            &mut driver,
            START + 1,
            Call::source(&f.route, Some(SAFE), None, Ok(SourceAnswer::PositionReset)),
            START + 1,
        ),
        Report::PositionReset,
    );
    let reset = idle(live, None);
    f.assert_saved(&reset);
    f.assert_null_draw(&mut driver, START + 1, START + BACKSTOP, &reset);
}

#[test]
fn position_reset_overrides_a_pending_discard_during_cooldown() {
    reset_confirmed_disposition(false);
}

#[test]
fn position_reset_overrides_a_pending_settlement_during_cooldown() {
    reset_confirmed_disposition(true);
}

fn reset_confirmed_disposition(previous: bool) {
    let f = Fixture::new();
    let revision = if previous { 7.into() } else { f.route.revision };
    let mut tuple = pending(&f.route, revision, BatchTime::CheckedAt(START));
    let (mut row, call) = if previous {
        tuple.acceptance_recorded = true;
        tuple.disposition = Some(Disposition::Accepted);
        (
            phase(
                f.live(None),
                Phase::Previous {
                    batch: tuple.clone(),
                },
            ),
            Call::settle(
                &f.route,
                tuple.tuple(),
                Disposition::Accepted,
                Ok(SourceAnswer::PositionReset),
            ),
        )
    } else {
        (
            phase(
                f.live(Some(SAFE)),
                Phase::Discarding {
                    batch: tuple.clone(),
                },
            ),
            Call::source(
                &f.route,
                Some(SAFE),
                Some(REFERENCE),
                Ok(SourceAnswer::PositionReset),
            ),
        )
    };
    let accepted = START - HALF_HOUR + 1;
    if previous {
        debit(&mut row, &tuple.batch_id, accepted);
    } else {
        other_debit(&mut row, accepted);
    }
    f.seed(&row, START);
    let mut driver = f.restart(START, START, &row);
    if previous {
        step(
            &mut driver,
            START,
            Call::Withdraw(ASSIGNMENT, revision, Ok(WithdrawDone)),
            START,
        );
        f.assert_saved(&row);
    }
    assert_report(
        step(&mut driver, START, call, START + 1),
        Report::PositionReset,
    );
    let reset = idle(row, None);
    f.assert_saved(&reset);
    step(&mut driver, START, None, START + 1);
    f.assert_null_draw(&mut driver, START + 1, START + BACKSTOP, &reset);
}

fn start_reset(f: &Fixture) -> (Driver<'_>, Record, PendingBatch) {
    let tuple = pending(&f.route, f.route.revision, BatchTime::CheckedAt(START));
    let id = &tuple.batch_id;
    let mut row = phase(
        f.live(Some(SAFE)),
        Phase::Intent {
            batch: tuple.clone(),
        },
    );
    f.seed(&row, START);
    let mut driver = f.restart(START, START, &row);
    step(
        &mut driver,
        START,
        Call::Read(id, Ok(ReadAnswer::Unknown)),
        START,
    );
    f.assert_saved(&row);
    assert!(
        step(
            &mut driver,
            START,
            Call::source(&f.route, Some(SAFE), None, Ok(SourceAnswer::PositionReset)),
            START
        )
        .is_empty()
    );
    row.state.work_mut().unwrap().reset_pending = true;
    f.assert_saved(&row);
    (driver, row, tuple)
}

#[test]
fn intent_reset_closes_unknown_and_drops_the_closed_tuple_without_discard() {
    let f = Fixture::new();
    let (mut driver, row, tuple) = start_reset(&f);
    let id = &tuple.batch_id;
    step(
        &mut driver,
        START,
        Call::Read(id, Ok(ReadAnswer::Unknown)),
        START,
    );
    f.assert_saved(&row);
    step(
        &mut driver,
        START,
        Call::Close(id, Ok(CloseAnswer::Closed)),
        START,
    );
    let terminal = phase(row, Phase::Discarding { batch: tuple });
    f.assert_saved(&terminal);
    assert_report(step(&mut driver, START, None, START), Report::PositionReset);
    let reset = idle(terminal, None);
    f.assert_saved(&reset);
    f.assert_null_draw(&mut driver, START, START + BACKSTOP, &reset);
}

#[test]
fn reset_with_a_waiting_notice_withdraws_and_resumes_after_crashing_before_the_null_commit() {
    let f = Fixture::new();
    let (mut driver, row, mut tuple) = start_reset(&f);
    let id = tuple.batch_id.clone();
    step(
        &mut driver,
        START,
        read_receipt(&id, START, Delivery::Waiting),
        START,
    );
    tuple.acceptance_recorded = true;
    let mut accepted = phase(
        row,
        Phase::Accepted {
            batch: tuple,
            obsolete: false,
        },
    );
    debit(&mut accepted, &id, START);
    f.assert_saved(&accepted);
    step(
        &mut driver,
        START,
        Call::Withdraw(ASSIGNMENT, f.route.revision, Ok(WithdrawDone)),
        START + RETRY,
    );
    f.assert_saved(&accepted);
    step(
        &mut driver,
        START + RETRY,
        read_receipt(&id, START, Delivery::Waiting),
        START + 3 * RETRY,
    );
    f.assert_saved(&accepted);
    let now = START + 3 * RETRY;
    step(
        &mut driver,
        now,
        read_receipt(&id, START, Delivery::Withdrawn),
        now,
    );
    f.assert_saved(&accepted);
    drop(driver);

    let mut driver = f.restart(now, now, &accepted);
    step(
        &mut driver,
        now,
        read_receipt(&id, START, Delivery::Withdrawn),
        now,
    );
    f.assert_saved(&accepted);
    assert_report(
        step(&mut driver, now, None, now + BACKSTOP),
        Report::PositionReset,
    );
    let reset = idle(accepted, None);
    f.assert_saved(&reset);
    step(&mut driver, now + BACKSTOP - 1, None, now + BACKSTOP);
    let eligible = START + HALF_HOUR;
    step(&mut driver, eligible, Call::snapshot(&f.route), eligible);
    f.assert_null_draw(&mut driver, eligible, eligible + BACKSTOP, &reset);
}

#[test]
fn a_delivered_intent_after_reset_restart_debits_without_advancing() {
    reset_terminal_after_restart(true);
}

#[test]
fn a_closed_intent_after_reset_restart_does_not_discard() {
    reset_terminal_after_restart(false);
}

fn reset_terminal_after_restart(delivered: bool) {
    let f = Fixture::new();
    let (driver, row, mut tuple) = start_reset(&f);
    drop(driver);
    let now = START + 1;
    let mut driver = f.restart(now, now, &row);
    let id = tuple.batch_id.clone();
    let (read, terminal) = if delivered {
        tuple.acceptance_recorded = true;
        let mut accepted = phase(
            row,
            Phase::Accepted {
                batch: tuple,
                obsolete: false,
            },
        );
        debit(&mut accepted, &id, START);
        (read_receipt(&id, START, Delivery::Delivered), accepted)
    } else {
        (
            Call::Read(&id, Ok(ReadAnswer::Closed)),
            phase(row, Phase::Discarding { batch: tuple }),
        )
    };
    step(&mut driver, now, read, now);
    f.assert_saved(&terminal);
    let due = if delivered { now + BACKSTOP } else { now };
    assert_report(step(&mut driver, now, None, due), Report::PositionReset);
    let reset = idle(terminal, None);
    f.assert_saved(&reset);
    if delivered {
        let eligible = START + HALF_HOUR;
        step(
            &mut driver,
            eligible - 1,
            Call::snapshot(&f.route),
            eligible,
        );
        step(&mut driver, eligible - 1, None, eligible);
        f.assert_null_draw(&mut driver, eligible, eligible - 1 + BACKSTOP, &reset);
    } else {
        f.assert_null_draw(&mut driver, now, now + BACKSTOP, &reset);
    }
}
