use std::path::PathBuf;

use super::{test_port::*, *};
use crate::store::{Durability, Store};

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;
const BACKSTOP: i64 = 300_000;
const RETRY: i64 = 5_000;
const ID: &str = "edited-assignment";
const SAFE: &str = "prior-safe-position";
const OLD: u64 = 7;
const EDIT: u64 = 8;
const LATEST: u64 = 9;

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
}

impl Fixture {
    fn new() -> Self {
        let scratch = Scratch(crate::test_support::timestamp_scratch(
            "mail-notice",
            "edit",
        ));
        let store = Store::open(scratch.0.join("core.db"), Durability::throwaway()).unwrap();
        Self {
            store,
            _scratch: scratch,
        }
    }

    fn seed(&self, row: &Record) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        records.commit(&self.store, row.clone(), NOW).unwrap();
    }

    #[track_caller]
    fn saved(&self, row: &Record) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        assert_eq!(records.row(ID), CachedRow::Ready(row));
    }

    #[track_caller]
    fn restart(&self, route: &Assignment, now: i64, due: i64, row: &Record) -> Driver<'_> {
        let mut driver = Driver::new(&self.store, route.identity.computer_id.clone());
        assert!(step(&mut driver, now, Call::snapshot(route), due).is_empty());
        self.saved(row);
        driver
    }

    fn start_intent(
        &self,
        route: &Assignment,
        batch: &Batch,
    ) -> (Driver<'_>, Record, PendingBatch) {
        let mut row = Record::live(route.identity.clone(), route.revision);
        let mut driver = self.restart(route, NOW, NOW, &row);
        step(
            &mut driver,
            NOW,
            Call::source(route, None, None, Ok(nothing(Some(SAFE), true))),
            NOW,
        );
        row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
        self.saved(&row);
        let pending = checked(route, batch);
        step(
            &mut driver,
            NOW,
            Call::source(
                route,
                Some(SAFE),
                None,
                Ok(SourceAnswer::Batch(batch.clone())),
            ),
            NOW,
        );
        set_phase(
            &mut row,
            Phase::Intent {
                batch: pending.clone(),
            },
        );
        self.saved(&row);
        (driver, row, pending)
    }

    fn start_uncertain(
        &self,
        route: &Assignment,
        batch: &Batch,
    ) -> (Driver<'_>, Record, PendingBatch) {
        let (mut driver, row, pending) = self.start_intent(route, batch);
        step(
            &mut driver,
            NOW,
            Call::Read(&pending.batch_id, Ok(ReadAnswer::Unknown)),
            NOW,
        );
        step(
            &mut driver,
            NOW,
            Call::Submit(route, &pending.batch_id, batch, Err(Unavailable)),
            NOW,
        );
        self.saved(&row);
        (driver, row, pending)
    }
}

fn route(revision: u64) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: ID.into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "here".into(),
            module_id: "mail".into(),
        },
        revision: revision.into(),
        address: "edits@example.invalid".into(),
    }
}

#[track_caller]
fn refresh(
    driver: &mut Driver<'_>,
    now: i64,
    log_position: u64,
    route: Option<&Assignment>,
    due: impl Into<Option<i64>>,
) {
    let version = SnapshotVersion {
        log_position,
        residence_revision: 1,
    };
    driver.snapshot_changed(version);
    let answer = SnapshotAnswer::Current(ActiveSnapshot {
        version,
        assignments: route.cloned().into_iter().collect(),
    });
    assert!(step(driver, now, Call::Snapshot(Ok(answer)), due).is_empty());
}

fn frozen(position: &str, reference: &str) -> Batch {
    Batch {
        position: position.into(),
        batch_ref: reference.into(),
        count: 2,
        checked_at_ms: NOW - 1,
    }
}

fn checked(route: &Assignment, batch: &Batch) -> PendingBatch {
    let mut pending = reconstructed(route, route.revision, batch);
    pending.time = BatchTime::CheckedAt(batch.checked_at_ms);
    pending.fingerprint = Some(submit_fingerprint(
        &SubmitRequest::new(&pending.batch_id, route, batch, NOW).unwrap(),
    ));
    pending
}

fn reconstructed(route: &Assignment, original: Revision, batch: &Batch) -> PendingBatch {
    let tuple = BatchTuple {
        revision: original,
        position: &batch.position,
        batch_ref: &batch.batch_ref,
    };
    PendingBatch {
        revision: original,
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
        batch_id: batch_id(&route.identity, tuple),
        time: BatchTime::FirstObservedAt(NOW),
        fingerprint: None,
        acceptance_recorded: false,
        disposition: None,
    }
}

fn changed(original: Revision, batch: &Batch) -> SourceAnswer {
    SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: Some(original),
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
    })
}

fn nothing(position: Option<&str>, more: bool) -> SourceAnswer {
    SourceAnswer::Nothing {
        position: position.map(str::to_owned),
        more,
    }
}

fn set_phase(row: &mut Record, phase: Phase) {
    row.state.work_mut().unwrap().phase = phase;
}

fn edit_fence(row: &mut Record) {
    row.state = RowState::EditFence {
        work: row.state.work().unwrap().clone(),
    };
}

fn install(row: &mut Record, route: &Assignment, phase: Phase) {
    row.revision = route.revision;
    row.state = RowState::Live {
        work: Work {
            phase,
            ..Work::default()
        },
    };
}

fn previous(batch: &PendingBatch) -> Phase {
    Phase::Previous {
        batch: batch.clone(),
    }
}

fn withdraw(revision: Revision) -> Call<'static> {
    Call::Withdraw(ID, revision, Ok(WithdrawDone))
}

fn receipt(batch_id: &str, delivery: Delivery) -> Call<'_> {
    Call::Read(
        batch_id,
        Ok(ReadAnswer::Receipt(Receipt {
            accepted_at_ms: NOW,
            delivery,
        })),
    )
}

fn debit(batch: &PendingBatch) -> Debit {
    Debit {
        batch_id: batch.batch_id.clone(),
        accepted_at_ms: NOW,
    }
}

fn budgeted_idle(route: &Assignment) -> Record {
    let mut row = Record::live(route.identity.clone(), route.revision);
    row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
    // At 30 minutes the cooldown is over but all 20 debits still count.
    for (index, hours_ago) in (0..20).rev().enumerate() {
        row.debits.push(Debit {
            batch_id: format!("{index:064x}"),
            accepted_at_ms: NOW - hours_ago * 3_600_000,
        });
    }
    row
}

fn assert_budgeted_null_draw(
    fixture: &Fixture,
    driver: &mut Driver<'_>,
    route: &Assignment,
    row: &Record,
) {
    let cooldown_end = NOW + NOTICE_INTERVAL_MS;
    refresh(
        driver,
        cooldown_end,
        3,
        Some(route),
        cooldown_end + BACKSTOP,
    );
    step(driver, cooldown_end, None, cooldown_end + BACKSTOP);
    fixture.saved(row);

    let oldest_expires = NOW + 5 * 3_600_000;
    refresh(driver, oldest_expires, 4, Some(route), oldest_expires);
    step(
        driver,
        oldest_expires,
        Call::source(route, None, None, Ok(nothing(None, false))),
        oldest_expires + BACKSTOP,
    );
    fixture.saved(row);
}

#[test]
fn idle_edit_fences_the_prior_position_and_keeps_all_twenty_debits() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let mut row = budgeted_idle(&old);
    fixture.seed(&row);
    let mut driver = fixture.restart(&old, NOW, NOW + BACKSTOP, &row);

    refresh(&mut driver, NOW, 2, Some(&new), NOW);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(old.revision), NOW + BACKSTOP);
    install(&mut row, &new, Phase::Idle {});
    fixture.saved(&row);
    assert_budgeted_null_draw(&fixture, &mut driver, &new, &row);
}

#[test]
fn newer_revision_returning_during_absence_finishes_absence_first() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let mut row = budgeted_idle(&old);
    fixture.seed(&row);
    let mut driver = fixture.restart(&old, NOW, NOW + BACKSTOP, &row);

    refresh(&mut driver, NOW, 2, None, NOW);
    row.state = RowState::AbsenceFence {
        work: row.state.work().unwrap().clone(),
    };
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&new, NOW, NOW, &row);
    step(&mut driver, NOW, withdraw(old.revision), NOW);
    row.state = RowState::Absent {};
    fixture.saved(&row);
    step(&mut driver, NOW, None, NOW + BACKSTOP);
    install(&mut row, &new, Phase::Idle {});
    fixture.saved(&row);
    assert_budgeted_null_draw(&fixture, &mut driver, &new, &row);
}

#[test]
fn old_revision_reappearing_after_restart_cannot_finish_the_edit_fence() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let mut row = Record::live(old.identity.clone(), old.revision);
    row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
    fixture.seed(&row);
    let mut driver = fixture.restart(&old, NOW, NOW, &row);
    refresh(&mut driver, NOW, 2, Some(&new), NOW);
    edit_fence(&mut row);
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&old, NOW, NOW, &row);
    let report = || AssignmentReport {
        assignment_id: ID.into(),
        report: Report::Suspended(Suspension::EditRevisionNotCurrent),
    };
    assert_eq!(
        step(&mut driver, NOW, withdraw(old.revision), NOW + BACKSTOP),
        [report()]
    );
    fixture.saved(&row);
    step(&mut driver, NOW + BACKSTOP - 1, None, NOW + BACKSTOP);
    step(
        &mut driver,
        NOW + BACKSTOP,
        Call::snapshot(&old),
        NOW + BACKSTOP,
    );
    assert_eq!(
        step(&mut driver, NOW + BACKSTOP, None, NOW + 2 * BACKSTOP),
        [report()]
    );
    fixture.saved(&row);
}

#[test]
fn uncertain_intent_is_read_closed_and_carried_unchanged_across_a_fence_restart() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let batch = frozen("old-position", "old-reference");
    let (mut driver, mut row, mut pending) = fixture.start_uncertain(&old, &batch);

    let retry_at = NOW + RETRY;
    refresh(&mut driver, NOW, 2, Some(&new), retry_at);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(&mut driver, retry_at - 1, None, retry_at);
    step(
        &mut driver,
        retry_at,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Unknown)),
        retry_at,
    );
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::Close(&pending.batch_id, Ok(CloseAnswer::Closed)),
        retry_at,
    );
    pending.disposition = Some(Disposition::Discard);
    set_phase(
        &mut row,
        Phase::Discarding {
            batch: pending.clone(),
        },
    );
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&new, retry_at, retry_at, &row);
    step(&mut driver, retry_at, withdraw(old.revision), retry_at);
    install(&mut row, &new, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::settle(
            &new,
            pending.tuple(),
            Disposition::Discard,
            Ok(nothing(None, false)),
        ),
        retry_at,
    );
    install(&mut row, &new, Phase::Idle {});
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::source(&new, None, None, Ok(nothing(None, false))),
        retry_at + BACKSTOP,
    );
}

fn edit_waiting_notice(delivery: Delivery, disposition: Disposition) {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let batch = frozen("old-position", "old-reference");
    let (mut driver, mut row, mut pending) = fixture.start_intent(&old, &batch);
    step(
        &mut driver,
        NOW,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Unknown)),
        NOW,
    );
    step(
        &mut driver,
        NOW,
        Call::Submit(
            &old,
            &pending.batch_id,
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    pending.acceptance_recorded = true;
    row.debits.push(debit(&pending));
    set_phase(
        &mut row,
        Phase::Accepted {
            batch: pending.clone(),
            obsolete: false,
        },
    );
    fixture.saved(&row);

    refresh(&mut driver, NOW, 2, Some(&new), NOW);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(
        &mut driver,
        NOW,
        receipt(&pending.batch_id, Delivery::Waiting),
        NOW,
    );
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(old.revision), NOW);
    install(&mut row, &new, previous(&pending));
    fixture.saved(&row);
    step(&mut driver, NOW, receipt(&pending.batch_id, delivery), NOW);
    pending.disposition = Some(disposition);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::settle(
            &new,
            pending.tuple(),
            disposition,
            Ok(nothing(Some("new-progress"), true)),
        ),
        NOW + BACKSTOP,
    );
    install(&mut row, &new, Phase::Idle {});
    row.state.work_mut().unwrap().safe_position = Some("new-progress".into());
    fixture.saved(&row);
    step(&mut driver, NOW, None, NOW + BACKSTOP);
}

#[test]
fn delivery_during_an_edit_withdrawal_settles_as_accepted() {
    edit_waiting_notice(Delivery::Delivered, Disposition::Accepted);
}

#[test]
fn accepted_notice_withdrawn_during_an_edit_settles_as_discard_with_one_debit() {
    edit_waiting_notice(Delivery::Withdrawn, Disposition::Discard);
}

#[test]
fn first_batch_reply_lost_before_an_edit_is_rebuilt_from_the_old_revision() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(LATEST);
    let mut row = Record::live(old.identity.clone(), old.revision);
    let mut driver = fixture.restart(&old, NOW, NOW, &row);
    let batch = frozen("old-position", "first-frozen-reference");
    step(
        &mut driver,
        NOW,
        Call::source(&old, None, None, Err(Unavailable)),
        NOW + RETRY,
    );
    fixture.saved(&row);

    let retry_at = NOW + RETRY;
    refresh(&mut driver, NOW, 2, Some(&new), retry_at);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(&mut driver, retry_at, withdraw(old.revision), retry_at);
    install(&mut row, &new, Phase::Idle {});
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::source(&new, None, None, Ok(changed(old.revision, &batch))),
        retry_at,
    );
    let mut pending = reconstructed(&new, old.revision, &batch);
    pending.time = BatchTime::FirstObservedAt(retry_at);
    assert_ne!(pending.batch_id, checked(&new, &batch).batch_id);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Unknown)),
        retry_at,
    );
    step(
        &mut driver,
        retry_at,
        Call::Close(&pending.batch_id, Ok(CloseAnswer::Closed)),
        retry_at,
    );
    pending.disposition = Some(Disposition::Discard);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(&mut driver, retry_at, withdraw(old.revision), retry_at);
    step(
        &mut driver,
        retry_at,
        Call::settle(
            &new,
            pending.tuple(),
            Disposition::Discard,
            Ok(nothing(None, false)),
        ),
        NOW + BACKSTOP,
    );
    install(&mut row, &new, Phase::Idle {});
    fixture.saved(&row);
}

fn find_previous<'a>(
    fixture: &'a Fixture,
    current: &Assignment,
) -> (Driver<'a>, Record, PendingBatch) {
    let batch = frozen("revision-seven-position", "revision-seven-reference");
    let mut row = Record::live(current.identity.clone(), current.revision);
    let mut driver = fixture.restart(current, NOW, NOW, &row);
    step(
        &mut driver,
        NOW,
        Call::source(current, None, None, Ok(changed(OLD.into(), &batch))),
        NOW,
    );
    let pending = reconstructed(current, OLD.into(), &batch);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    (driver, row, pending)
}

fn previous_waiting_restart(delivery: Delivery, disposition: Disposition) {
    let fixture = Fixture::new();
    let current = route(LATEST);
    let (mut driver, mut row, mut pending) = find_previous(&fixture, &current);
    step(
        &mut driver,
        NOW,
        receipt(&pending.batch_id, Delivery::Waiting),
        NOW,
    );
    pending.acceptance_recorded = true;
    row.debits.push(debit(&pending));
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&current, NOW, NOW, &row);
    step(
        &mut driver,
        NOW,
        receipt(&pending.batch_id, Delivery::Waiting),
        NOW,
    );
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(OLD.into()), NOW + RETRY);
    fixture.saved(&row);
    step(&mut driver, NOW + RETRY - 1, None, NOW + RETRY);
    step(
        &mut driver,
        NOW + RETRY,
        receipt(&pending.batch_id, delivery),
        NOW + RETRY,
    );
    pending.disposition = Some(disposition);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        NOW + RETRY,
        Call::settle(
            &current,
            pending.tuple(),
            disposition,
            Ok(nothing(None, false)),
        ),
        NOW + BACKSTOP,
    );
    install(&mut row, &current, Phase::Idle {});
    fixture.saved(&row);
}

#[test]
fn previous_waiting_restarts_then_settles_a_delivered_notice_by_its_old_tuple() {
    previous_waiting_restart(Delivery::Delivered, Disposition::Accepted);
}

#[test]
fn previous_waiting_restarts_then_settles_a_withdrawn_notice_by_its_old_tuple() {
    previous_waiting_restart(Delivery::Withdrawn, Disposition::Discard);
}

#[test]
fn reconstructed_terminal_disposition_does_not_skip_withdrawal_after_restart() {
    let fixture = Fixture::new();
    let current = route(LATEST);
    let (mut driver, mut row, mut pending) = find_previous(&fixture, &current);
    step(
        &mut driver,
        NOW,
        receipt(&pending.batch_id, Delivery::Delivered),
        NOW,
    );
    pending.acceptance_recorded = true;
    pending.disposition = Some(Disposition::Accepted);
    row.debits.push(debit(&pending));
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&current, NOW, NOW, &row);
    step(&mut driver, NOW, withdraw(OLD.into()), NOW);
    fixture.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::settle(
            &current,
            pending.tuple(),
            Disposition::Accepted,
            Ok(nothing(None, false)),
        ),
        NOW + BACKSTOP,
    );
    install(&mut row, &current, Phase::Idle {});
    fixture.saved(&row);
}

#[test]
fn fenced_delivery_survives_restart_and_a_second_edit_without_a_new_receipt() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let latest = route(LATEST);
    let batch = frozen("old-position", "old-reference");
    let (mut driver, mut row, mut pending) = fixture.start_uncertain(&old, &batch);
    let retry_at = NOW + RETRY;
    refresh(&mut driver, NOW, 2, Some(&new), retry_at);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        receipt(&pending.batch_id, Delivery::Delivered),
        retry_at,
    );
    pending.acceptance_recorded = true;
    pending.disposition = Some(Disposition::Accepted);
    row.debits.push(debit(&pending));
    set_phase(
        &mut row,
        Phase::Accepted {
            batch: pending.clone(),
            obsolete: false,
        },
    );
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&latest, retry_at, retry_at, &row);
    // The durable terminal receipt is enough even if inbox reads are offline.
    step(&mut driver, retry_at, withdraw(old.revision), retry_at);
    install(&mut row, &latest, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::settle(
            &latest,
            pending.tuple(),
            Disposition::Accepted,
            Ok(nothing(None, false)),
        ),
        retry_at + BACKSTOP,
    );
    install(&mut row, &latest, Phase::Idle {});
    fixture.saved(&row);
}

#[test]
fn consecutive_edits_keep_the_old_decision_and_lost_settlement_retries_use_the_latest_route() {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let latest = route(LATEST);
    let batch = frozen("old-position", "old-reference");
    let (mut driver, mut row, mut pending) = fixture.start_intent(&old, &batch);
    step(
        &mut driver,
        NOW,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Closed)),
        NOW,
    );
    set_phase(
        &mut row,
        Phase::Discarding {
            batch: pending.clone(),
        },
    );
    fixture.saved(&row);

    refresh(&mut driver, NOW, 2, Some(&new), NOW);
    edit_fence(&mut row);
    pending.disposition = Some(Disposition::Discard);
    set_phase(
        &mut row,
        Phase::Discarding {
            batch: pending.clone(),
        },
    );
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(old.revision), NOW);
    install(&mut row, &new, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::settle(
            &new,
            pending.tuple(),
            Disposition::Discard,
            Err(Unavailable),
        ),
        NOW + RETRY,
    );
    fixture.saved(&row);

    let retry_at = NOW + RETRY;
    refresh(&mut driver, NOW, 3, Some(&latest), retry_at);
    edit_fence(&mut row);
    fixture.saved(&row);
    step(&mut driver, retry_at, withdraw(new.revision), retry_at);
    install(&mut row, &latest, previous(&pending));
    fixture.saved(&row);
    let lost = || {
        Call::settle(
            &latest,
            pending.tuple(),
            Disposition::Discard,
            Err(Unavailable),
        )
    };
    let repeat_at = retry_at + RETRY;
    step(&mut driver, retry_at, lost(), repeat_at);
    driver.hint(ID, new.revision);
    step(&mut driver, repeat_at - 1, None, repeat_at);
    step(&mut driver, repeat_at, lost(), repeat_at + 2 * RETRY);
    fixture.saved(&row);
    drop(driver);

    let mut driver = fixture.restart(&latest, repeat_at, repeat_at, &row);
    step(&mut driver, repeat_at, withdraw(old.revision), repeat_at);
    fixture.saved(&row);
    step(
        &mut driver,
        repeat_at,
        Call::settle(
            &latest,
            pending.tuple(),
            Disposition::Discard,
            Ok(nothing(None, false)),
        ),
        repeat_at,
    );
    install(&mut row, &latest, Phase::Idle {});
    fixture.saved(&row);
    step(
        &mut driver,
        repeat_at,
        Call::source(&latest, None, None, Ok(nothing(None, false))),
        repeat_at + BACKSTOP,
    );
}

fn lost_discard_before_edit(replacement: Option<Batch>) {
    let fixture = Fixture::new();
    let old = route(OLD);
    let new = route(EDIT);
    let batch = frozen("discarded-position", "discarded-reference");
    let (mut driver, mut row, mut pending) = fixture.start_intent(&old, &batch);
    step(
        &mut driver,
        NOW,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Closed)),
        NOW,
    );
    set_phase(
        &mut row,
        Phase::Discarding {
            batch: pending.clone(),
        },
    );
    fixture.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::source(&old, Some(SAFE), Some(&batch.batch_ref), Err(Unavailable)),
        NOW + RETRY,
    );
    fixture.saved(&row);

    let retry_at = NOW + RETRY;
    refresh(&mut driver, NOW, 2, Some(&new), retry_at);
    edit_fence(&mut row);
    pending.disposition = Some(Disposition::Discard);
    set_phase(
        &mut row,
        Phase::Discarding {
            batch: pending.clone(),
        },
    );
    fixture.saved(&row);
    step(&mut driver, retry_at, withdraw(old.revision), retry_at);
    install(&mut row, &new, previous(&pending));
    fixture.saved(&row);
    step(
        &mut driver,
        retry_at,
        Call::settle(
            &new,
            pending.tuple(),
            Disposition::Discard,
            Ok(SourceAnswer::SettlementRefused),
        ),
        retry_at,
    );
    fixture.saved(&row);

    if let Some(replacement) = replacement {
        step(
            &mut driver,
            retry_at,
            Call::source(
                &new,
                None,
                None,
                Ok(SourceAnswer::Batch(replacement.clone())),
            ),
            retry_at,
        );
        let next = checked(&new, &replacement);
        install(
            &mut row,
            &new,
            Phase::Intent {
                batch: next.clone(),
            },
        );
        fixture.saved(&row);
        step(
            &mut driver,
            retry_at,
            Call::Read(&next.batch_id, Ok(ReadAnswer::Unknown)),
            retry_at,
        );
        step(
            &mut driver,
            retry_at,
            Call::Submit(
                &new,
                &next.batch_id,
                &replacement,
                Ok(SubmitAnswer::Accepted {
                    accepted_at_ms: retry_at,
                    replayed: false,
                }),
            ),
            NOW + BACKSTOP,
        );
        row.debits.push(Debit {
            batch_id: next.batch_id.clone(),
            accepted_at_ms: retry_at,
        });
        set_phase(
            &mut row,
            Phase::Accepted {
                batch: PendingBatch {
                    acceptance_recorded: true,
                    ..next
                },
                obsolete: false,
            },
        );
        fixture.saved(&row);
    } else {
        step(
            &mut driver,
            retry_at,
            Call::source(&new, None, None, Ok(nothing(None, false))),
            NOW + BACKSTOP,
        );
        install(&mut row, &new, Phase::Idle {});
        fixture.saved(&row);
        driver.hint(ID, new.revision);
        step(
            &mut driver,
            retry_at,
            Call::source(&new, None, None, Ok(nothing(None, false))),
            NOW + BACKSTOP,
        );
    }
}

#[test]
fn consumed_discard_with_lost_reply_and_edit_probes_for_the_frozen_replacement() {
    lost_discard_before_edit(Some(frozen("new-position", "replacement-reference")));
}

#[test]
fn consumed_discard_with_lost_reply_and_edit_probes_when_nothing_is_outstanding() {
    lost_discard_before_edit(None);
}

#[test]
fn null_probe_repeating_the_tuple_keeps_the_decision_until_the_source_retires_it() {
    let fixture = Fixture::new();
    let current = route(LATEST);
    let (mut driver, mut row, mut pending) = find_previous(&fixture, &current);
    step(
        &mut driver,
        NOW,
        receipt(&pending.batch_id, Delivery::Delivered),
        NOW,
    );
    pending.acceptance_recorded = true;
    pending.disposition = Some(Disposition::Accepted);
    row.debits.push(debit(&pending));
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(OLD.into()), NOW);

    let refusal = || {
        Call::settle(
            &current,
            pending.tuple(),
            Disposition::Accepted,
            Ok(SourceAnswer::SettlementRefused),
        )
    };
    step(&mut driver, NOW, refusal(), NOW);
    let same = SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: Some(pending.revision),
        position: pending.position.clone(),
        batch_ref: pending.batch_ref.clone(),
    });
    step(
        &mut driver,
        NOW,
        Call::source(&current, None, None, Ok(same)),
        NOW + RETRY,
    );
    fixture.saved(&row);
    step(&mut driver, NOW + RETRY - 1, None, NOW + RETRY);

    step(&mut driver, NOW + RETRY, refusal(), NOW + RETRY);
    fixture.saved(&row);
    step(
        &mut driver,
        NOW + RETRY,
        Call::source(&current, None, None, Ok(nothing(None, false))),
        NOW + BACKSTOP,
    );
    install(&mut row, &current, Phase::Idle {});
    fixture.saved(&row);
}

#[test]
fn unavailable_or_not_now_settlement_retries_never_trigger_a_null_probe() {
    let fixture = Fixture::new();
    let current = route(LATEST);
    let (mut driver, mut row, mut pending) = find_previous(&fixture, &current);
    step(
        &mut driver,
        NOW,
        Call::Read(&pending.batch_id, Ok(ReadAnswer::Closed)),
        NOW,
    );
    pending.disposition = Some(Disposition::Discard);
    set_phase(&mut row, previous(&pending));
    fixture.saved(&row);
    step(&mut driver, NOW, withdraw(OLD.into()), NOW);

    // Transport failures and unavailable authorization have the same typed
    // outcome here. An ordinary not_now is not a definite refusal either.
    let mut now = NOW;
    for (answer, delay) in [
        (Err(Unavailable), RETRY),
        (Ok(SourceAnswer::NotNow), 2 * RETRY),
        (Err(Unavailable), 4 * RETRY),
    ] {
        let due = now + delay;
        step(
            &mut driver,
            now,
            Call::settle(&current, pending.tuple(), Disposition::Discard, answer),
            due,
        );
        fixture.saved(&row);
        step(&mut driver, due - 1, None, due);
        now = due;
    }
    step(
        &mut driver,
        now,
        Call::settle(
            &current,
            pending.tuple(),
            Disposition::Discard,
            Ok(nothing(None, false)),
        ),
        NOW + BACKSTOP,
    );
    install(&mut row, &current, Phase::Idle {});
    fixture.saved(&row);
}
