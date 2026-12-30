use std::{path::PathBuf, sync::Arc};

use super::*;
use crate::mail_notices::{
    ActiveSnapshot, AssignmentIdentity, BatchChanged, BatchTuple, CloseAnswer, Delivery,
    Disposition, ReadAnswer, Receipt, Source, SourceAnswer, SourceOperation, SourceRequest,
    SubmitAnswer, Unavailable, ValidationError, WithdrawDone, WithdrawRequest, Work, batch_id,
};
use crate::store::Durability;

const NOW: i64 = 10_000;
const DAY: i64 = 24 * 60 * 60 * 1_000;
const DELAYS: [i64; 8] = [
    5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
];

struct Db(PathBuf);

impl Db {
    fn new(tag: &str) -> Self {
        Self(crate::test_support::timestamp_scratch(
            "mail-notice-driver",
            tag,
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

fn route(id: &str, revision: u64) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: id.into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "here".into(),
            module_id: "mail".into(),
        },
        revision: revision.into(),
        address: format!("{id}@example.invalid"),
    }
}

fn version(log_position: u64, residence_revision: u64) -> SnapshotVersion {
    SnapshotVersion {
        log_position,
        residence_revision,
    }
}

fn snapshot(rows: Vec<Assignment>) -> Call<'static> {
    current(rows, version(1, 1))
}

fn current(assignments: Vec<Assignment>, version: SnapshotVersion) -> Call<'static> {
    Call::Snapshot(Ok(SnapshotAnswer::Current(ActiveSnapshot {
        version,
        assignments,
    })))
}

fn nothing() -> Result<SourceAnswer, Unavailable> {
    Ok(SourceAnswer::Nothing {
        position: None,
        more: false,
    })
}

fn frozen() -> Batch {
    Batch {
        position: "position".into(),
        batch_ref: "ref".into(),
        count: 2,
        checked_at_ms: NOW,
    }
}

fn frozen_id(route: &Assignment) -> String {
    batch_id(
        &route.identity,
        BatchTuple {
            revision: route.revision,
            position: "position",
            batch_ref: "ref",
        },
    )
}

fn old_tuple(revision: u64) -> BatchTuple<'static> {
    BatchTuple {
        revision: revision.into(),
        position: "position",
        batch_ref: "ref",
    }
}

fn changed(revision: u64) -> BatchChanged {
    BatchChanged {
        position: "position".into(),
        batch_ref: "ref".into(),
        previous_revision: Some(revision.into()),
    }
}

fn saved(store: &Store, id: &str) -> Record {
    let mut records = Records::default();
    records.load(store).unwrap();
    let CachedRow::Ready(record) = records.row(id) else {
        panic!("missing record for {id}")
    };
    record.clone()
}

fn seed(store: &Store, record: Record) {
    let mut records = Records::default();
    records.load(store).unwrap();
    records.commit(store, record, NOW).unwrap();
}

enum Call<'a> {
    Snapshot(Result<SnapshotAnswer, Unavailable>),
    Source(
        &'a str,
        u64,
        SourceOperation<'a>,
        Result<SourceAnswer, Unavailable>,
    ),
    Submit(&'a str, Result<SubmitAnswer, Unavailable>),
    Read(&'a str, Result<ReadAnswer, Unavailable>),
    Close(&'a str, Result<CloseAnswer, Unavailable>),
    Withdraw(&'a str, u64, Result<WithdrawDone, Unavailable>),
}

fn draw<'a>(id: &'a str, revision: u64, answer: Result<SourceAnswer, Unavailable>) -> Call<'a> {
    Call::Source(
        id,
        revision,
        SourceOperation::Read {
            accepted_position: None,
            discard_batch_ref: None,
        },
        answer,
    )
}

struct Script<'a> {
    store: &'a Store,
    call: Option<Call<'a>>,
    reenter_writer: bool,
}

impl<'a> Script<'a> {
    fn take(&mut self, actual: &str) -> Call<'a> {
        self.store
            .read(|conn| {
                conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                    .map_err(Into::into)
            })
            .unwrap();
        if self.reenter_writer {
            self.store
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO meta(key, value) VALUES ('port-reentry', 'ok')",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        self.call
            .take()
            .unwrap_or_else(|| panic!("unexpected {actual}"))
    }
}

impl Port for Script<'_> {
    fn active_snapshot(&mut self) -> Result<SnapshotAnswer, Unavailable> {
        let Call::Snapshot(answer) = self.take("snapshot") else {
            panic!("expected a different call, got snapshot")
        };
        answer
    }

    fn next_batch(&mut self, request: SourceRequest<'_>) -> Result<SourceAnswer, Unavailable> {
        let Call::Source(id, revision, operation, answer) = self.take("source") else {
            panic!("expected a different call, got source")
        };
        assert_eq!(request.assignment().identity.assignment_id, id);
        assert_eq!(request.assignment().revision, revision.into());
        assert_eq!(request.operation(), operation);
        let record = saved(self.store, id);
        assert_eq!(record.identity, request.assignment().identity);
        assert_eq!(record.revision, revision.into());
        assert!(matches!(record.state, RowState::Live { .. }));
        answer
    }

    fn submit(&mut self, request: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        let Call::Submit(id, answer) = self.take("submit") else {
            panic!("expected a different call, got submit")
        };
        assert_eq!(request.batch_id(), id);
        assert_eq!(request.count(), 2);
        assert_eq!(request.reference(), "ref");
        assert_eq!(request.checked_at_ms(), NOW);
        let record = saved(self.store, &request.assignment().identity.assignment_id);
        let Phase::Intent { batch } = &record.state.work().unwrap().phase else {
            panic!("submit without durable intent")
        };
        assert_eq!(batch.batch_id, id);
        assert_eq!(
            batch.fingerprint.as_deref(),
            Some(submit_fingerprint(&request).as_str())
        );
        answer
    }

    fn read(&mut self, batch_id: &str) -> Result<ReadAnswer, Unavailable> {
        let Call::Read(id, answer) = self.take("receipt") else {
            panic!("expected a different call, got receipt")
        };
        assert_eq!(batch_id, id);
        answer
    }

    fn close(&mut self, batch_id: &str) -> Result<CloseAnswer, Unavailable> {
        let Call::Close(id, answer) = self.take("close") else {
            panic!("expected a different call, got close")
        };
        assert_eq!(batch_id, id);
        answer
    }

    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        let Call::Withdraw(id, revision, answer) = self.take("withdraw") else {
            panic!("expected a different call, got withdraw")
        };
        assert_eq!(request.assignment_id, id);
        assert_eq!(request.revision, revision.into());
        answer
    }
}

fn run<'a>(driver: &mut Driver<'_>, now: i64, call: impl Into<Option<Call<'a>>>) -> Step {
    let mut port = Script {
        store: driver.store,
        call: call.into(),
        reenter_writer: false,
    };
    let step = driver.step(&mut port, now);
    assert!(port.call.is_none(), "expected a port call at {now}");
    step
}

fn begin_intent(driver: &mut Driver<'_>, row: &Assignment) -> String {
    let id = frozen_id(row);
    run(driver, NOW, snapshot(vec![row.clone()]));
    let step = run(
        driver,
        NOW,
        draw(
            &row.identity.assignment_id,
            1,
            Ok(SourceAnswer::Batch(frozen())),
        ),
    );
    assert_eq!(step.next_due_ms, Some(NOW));
    run(driver, NOW, Call::Read(&id, Ok(ReadAnswer::Unknown)));
    id
}

#[test]
fn startup_unknown_answers_leave_rows_untouched_but_current_empty_fences_the_last_local_row() {
    let db = Db::new("startup-authority");
    let store = db.open();
    let local = Record::live(route("local", 1).identity, 1.into());
    seed(&store, local.clone());
    let mut foreign = Record::live(route("foreign", 1).identity, 1.into());
    foreign.identity.computer_id = "elsewhere".into();
    seed(&store, foreign.clone());
    let mut d = driver(&store);
    let writes = store.write_transactions_for_test();
    let mut alias = route("alias", 1);
    alias.address = "LOCAL@example.invalid".into();
    let mut wrong = route("wrong", 1);
    wrong.identity.computer_id = "elsewhere".into();
    let mut oversized = route("long", 1);
    oversized.address = "a".repeat(101);
    let mut now = NOW;
    for (call, delay) in [
        (Call::Snapshot(Err(Unavailable)), 5_000),
        (Call::Snapshot(Ok(SnapshotAnswer::Stale)), 10_000),
        (
            Call::Snapshot(Ok(SnapshotAnswer::Invalid(ValidationError::InvalidAddress))),
            20_000,
        ),
        (snapshot(vec![route("local", 1), route("local", 2)]), 40_000),
        (snapshot(vec![route("local", 1), alias]), 80_000),
        (snapshot(vec![wrong]), 160_000),
        (snapshot(vec![oversized]), 300_000),
    ] {
        let step = run(&mut d, now, call);
        now += delay;
        assert_eq!(step.next_due_ms, Some(now));
        assert_eq!(run(&mut d, now - 1, None).next_due_ms, Some(now));
        assert_eq!(saved(&store, "local"), local);
        assert_eq!(saved(&store, "foreign"), foreign);
    }
    assert_eq!(store.write_transactions_for_test(), writes);
    let step = run(&mut d, now, snapshot(vec![]));
    assert_eq!(
        step.reports,
        vec![AssignmentReport {
            assignment_id: "foreign".into(),
            report: Report::Suspended(Suspension::ForeignComputer)
        }]
    );
    assert!(matches!(
        saved(&store, "local").state,
        RowState::AbsenceFence { .. }
    ));
    let step = run(&mut d, now, Call::Withdraw("local", 1, Ok(WithdrawDone)));
    assert_eq!(step.next_due_ms, None);
    assert_eq!(saved(&store, "local").state, RowState::Absent {});
    assert_eq!(saved(&store, "foreign"), foreign);
    assert_eq!(run(&mut d, now + BACKSTOP_MS, None).next_due_ms, None);
}

#[test]
fn a_failed_startup_scan_is_retried_without_using_the_snapshot() {
    let db = Db::new("failed-scan");
    let store = db.open();
    store
        .write(|tx| {
            tx.execute_batch("ALTER TABLE meta RENAME TO meta_hidden")?;
            Ok(())
        })
        .unwrap();
    let mut d = driver(&store);
    let row = route("a", 1);
    let writes = store.write_transactions_for_test();
    assert_eq!(
        run(&mut d, NOW, snapshot(vec![row.clone()])).next_due_ms,
        Some(NOW + 5_000)
    );
    assert_eq!(
        run(&mut d, NOW + 4_999, None).next_due_ms,
        Some(NOW + 5_000)
    );
    assert_eq!(store.write_transactions_for_test(), writes);
    store
        .write(|tx| {
            tx.execute_batch("ALTER TABLE meta_hidden RENAME TO meta")?;
            Ok(())
        })
        .unwrap();
    run(&mut d, NOW + 5_000, snapshot(vec![row.clone()]));
    assert_eq!(saved(&store, "a"), Record::live(row.identity, 1.into()));
    run(&mut d, NOW + 5_000, draw("a", 1, nothing()));
}

#[test]
fn startup_reconnect_and_backstop_draw_but_an_unchanged_snapshot_does_not_write() {
    let db = Db::new("backstop");
    let store = db.open();
    let row = route("a", 1);
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    assert_eq!(
        saved(&store, "a"),
        Record::live(row.identity.clone(), 1.into())
    );
    let mut port = Script {
        store: &store,
        call: Some(draw("a", 1, nothing())),
        reenter_writer: true,
    };
    assert_eq!(d.step(&mut port, NOW).next_due_ms, Some(NOW + BACKSTOP_MS));
    assert!(port.call.is_none());
    let writes = store.write_transactions_for_test();

    d.snapshot_changed(version(1, 2));
    assert_eq!(
        run(&mut d, NOW + 1, current(vec![row.clone()], version(1, 2))).next_due_ms,
        Some(NOW + BACKSTOP_MS)
    );
    assert_eq!(
        run(&mut d, NOW + 2, None).next_due_ms,
        Some(NOW + BACKSTOP_MS)
    );
    d.reconnect();
    run(&mut d, NOW + 2, current(vec![row.clone()], version(1, 2)));
    run(&mut d, NOW + 2, draw("a", 1, nothing()));
    let due = NOW + BACKSTOP_MS;
    run(&mut d, due, current(vec![row], version(1, 2)));
    assert_eq!(
        run(&mut d, due, draw("a", 1, nothing())).next_due_ms,
        Some(due + BACKSTOP_MS)
    );
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[test]
fn finished_edit_and_compatible_absence_return_draw_without_a_hint() {
    let db = Db::new("fence-ready");
    let store = db.open();
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![route("a", 1)]));
    run(&mut d, NOW, draw("a", 1, nothing()));
    d.snapshot_changed(version(2, 1));
    run(&mut d, NOW, current(vec![route("a", 2)], version(2, 1)));
    assert_eq!(
        run(&mut d, NOW, Call::Withdraw("a", 1, Ok(WithdrawDone))).next_due_ms,
        Some(NOW)
    );
    run(&mut d, NOW, draw("a", 2, nothing()));
    d.snapshot_changed(version(2, 2));
    run(&mut d, NOW, current(vec![], version(2, 2)));
    assert_eq!(
        run(&mut d, NOW, Call::Withdraw("a", 2, Ok(WithdrawDone))).next_due_ms,
        None
    );
    d.snapshot_changed(version(2, 3));
    run(&mut d, NOW, current(vec![route("a", 2)], version(2, 3)));
    assert_eq!(
        saved(&store, "a"),
        Record::live(route("a", 2).identity, 2.into())
    );
    run(&mut d, NOW, draw("a", 2, nothing()));
}

#[test]
fn either_snapshot_counter_invalidates_held_contents_but_not_the_receipt_read() {
    for next in [version(2, 1), version(1, 2)] {
        let db = Db::new("snapshot-counter");
        let store = db.open();
        let row = route("a", 1);
        let mut d = driver(&store);
        let id = begin_intent(&mut d, &row);
        d.snapshot_changed(next);
        run(&mut d, NOW, current(vec![row], next));
        run(&mut d, NOW, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
        run(&mut d, NOW, Call::Submit(&id, Ok(SubmitAnswer::Closed)));
        assert!(matches!(
            saved(&store, "a").state.work().unwrap().phase,
            Phase::Discarding { .. }
        ));
    }
}

#[test]
fn only_the_relevant_hint_requires_revalidation_and_later_hints_do_not_starve_submit() {
    for revision in [0, 1, 2] {
        let db = Db::new("hints");
        let store = db.open();
        let row = route("a", 1);
        let mut d = driver(&store);
        let id = begin_intent(&mut d, &row);
        d.hint("unlisted", 100.into());
        d.hint("a", revision.into());
        if revision == 2 {
            run(&mut d, NOW, snapshot(vec![row]));
        }
        if revision == 1 {
            run(&mut d, NOW, draw("a", 1, Ok(SourceAnswer::NotNow)));
            assert_eq!(
                run(&mut d, NOW + 4_999, None).next_due_ms,
                Some(NOW + 5_000)
            );
        }
        let now = if revision == 1 { NOW + 5_000 } else { NOW };
        if revision != 0 {
            run(&mut d, now, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
        }
        if revision == 1 {
            d.hint("a", 1.into());
        }
        run(&mut d, now, Call::Submit(&id, Ok(SubmitAnswer::Closed)));
        if revision == 1 {
            let call = Call::Source(
                "a",
                1,
                SourceOperation::Read {
                    accepted_position: None,
                    discard_batch_ref: Some("ref"),
                },
                nothing(),
            );
            run(&mut d, now, call);
            run(&mut d, now, draw("a", 1, nothing()));
        }
    }
}

fn wait_through_retry(
    d: &mut Driver<'_>,
    row: &Assignment,
    step: Step,
    retry: i64,
    backstop: &mut i64,
) {
    assert_eq!(step.next_due_ms, Some(retry.min(*backstop)));
    while *backstop <= retry {
        let step = run(d, *backstop, snapshot(vec![row.clone()]));
        *backstop += BACKSTOP_MS;
        assert_eq!(step.next_due_ms, Some(retry.min(*backstop)));
    }
    if retry > *backstop - BACKSTOP_MS {
        assert_eq!(run(d, retry - 1, None).next_due_ms, Some(retry));
    }
}

#[test]
fn uncertain_submit_and_self_blocker_read_immediately_then_back_off_to_the_cap() {
    for self_blocker in [false, true] {
        let db = Db::new("uncertain");
        let store = db.open();
        let row = route("a", 1);
        let mut d = driver(&store);
        let id = begin_intent(&mut d, &row);
        let intent = saved(&store, "a");
        let mut now = NOW;
        let mut backstop = NOW + BACKSTOP_MS;
        for delay in DELAYS {
            let answer = if self_blocker {
                Ok(SubmitAnswer::EarlierWaiting {
                    batch_id: id.clone(),
                })
            } else {
                Err(Unavailable)
            };
            assert_eq!(
                run(&mut d, now, Call::Submit(&id, answer)).next_due_ms,
                Some(now)
            );
            d.hint("a", 1.into());
            let step = run(&mut d, now, Call::Read(&id, Ok(ReadAnswer::Unknown)));
            assert_eq!(saved(&store, "a"), intent);
            d.hint("a", 1.into());
            now += delay;
            wait_through_retry(&mut d, &row, step, now, &mut backstop);
            run(&mut d, now, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
        }
        run(
            &mut d,
            now,
            Call::Submit(&id, Ok(SubmitAnswer::BatchConflict)),
        );
        let step = run(&mut d, now, Call::Close(&id, Ok(CloseAnswer::Unknown)));
        wait_through_retry(&mut d, &row, step, now + 5_000, &mut backstop);
        assert!(matches!(
            saved(&store, "a").state.work().unwrap().phase,
            Phase::Closing { .. }
        ));
    }
}

#[test]
fn stale_replies_refresh_authority_but_the_same_route_keeps_its_retry() {
    let db = Db::new("stale-retry");
    let store = db.open();
    let row = route("a", 1);
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    let mut now = NOW;
    let mut backstop = NOW + BACKSTOP_MS;
    for delay in DELAYS {
        let step = run(&mut d, now, draw("a", 1, Ok(SourceAnswer::StaleRevision)));
        assert_eq!(step.next_due_ms, Some(now));
        let step = run(&mut d, now, snapshot(vec![row.clone()]));
        assert_eq!(
            saved(&store, "a"),
            Record::live(row.identity.clone(), 1.into())
        );
        now += delay;
        wait_through_retry(&mut d, &row, step, now, &mut backstop);
    }
    run(&mut d, now, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
    let id = frozen_id(&row);
    let step = run(&mut d, now, Call::Read(&id, Err(Unavailable)));
    wait_through_retry(&mut d, &row, step, now + 5_000, &mut backstop);
}

#[test]
fn refused_settlement_probes_null_and_the_same_tuple_keeps_the_retry() {
    let db = Db::new("settlement-retry");
    let store = db.open();
    let row = route("a", 2);
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    run(
        &mut d,
        NOW,
        draw("a", 2, Ok(SourceAnswer::BatchChanged(changed(1)))),
    );
    let id = frozen_id(&route("a", 1));
    run(&mut d, NOW, Call::Read(&id, Ok(ReadAnswer::Closed)));
    run(&mut d, NOW, Call::Withdraw("a", 1, Ok(WithdrawDone)));
    let previous = saved(&store, "a");
    let mut now = NOW;
    let mut backstop = NOW + BACKSTOP_MS;
    for delay in DELAYS {
        let operation = SourceOperation::SettlePrevious {
            tuple: old_tuple(1),
            disposition: Disposition::Discard,
        };
        let step = run(
            &mut d,
            now,
            Call::Source("a", 2, operation, Ok(SourceAnswer::SettlementRefused)),
        );
        assert_eq!(step.next_due_ms, Some(now));
        let step = run(
            &mut d,
            now,
            draw("a", 2, Ok(SourceAnswer::BatchChanged(changed(1)))),
        );
        assert_eq!(saved(&store, "a"), previous);
        now += delay;
        wait_through_retry(&mut d, &row, step, now, &mut backstop);
    }
}

#[test]
fn a_refused_settlement_needs_fresh_evidence_before_a_probe_at_expiry() {
    let db = Db::new("probe-expiry");
    let store = db.open();
    let row = route("a", 2);
    let id = frozen_id(&route("a", 1));
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    run(
        &mut d,
        NOW,
        draw("a", 2, Ok(SourceAnswer::BatchChanged(changed(1)))),
    );
    run(&mut d, NOW, Call::Read(&id, Ok(ReadAnswer::Closed)));
    run(&mut d, NOW, Call::Withdraw("a", 1, Ok(WithdrawDone)));
    let previous = saved(&store, "a");
    let bound = NOW + 60 * DAY;
    run(&mut d, bound - 1, snapshot(vec![row]));
    let settle = SourceOperation::SettlePrevious {
        tuple: old_tuple(1),
        disposition: Disposition::Discard,
    };
    run(
        &mut d,
        bound - 1,
        Call::Source("a", 2, settle, Ok(SourceAnswer::SettlementRefused)),
    );
    // The next source read must use a null position. At expiry it also
    // needs a fresh receipt, even though the last read proved closure.
    let wait = run(&mut d, bound, Call::Read(&id, Err(Unavailable)));
    assert_eq!(wait.next_due_ms, Some(bound + 5_000));
    assert_eq!(saved(&store, "a"), previous);
    let retry = bound + 5_000;
    run(&mut d, retry, Call::Read(&id, Ok(ReadAnswer::Closed)));
    run(&mut d, retry, draw("a", 2, Err(Unavailable)));
    assert_eq!(saved(&store, "a"), previous);
    // Each receipt authorizes only one source attempt. The failed read
    // requires another receipt check before the driver can try again.
    let step = run(
        &mut d,
        retry + 10_000,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
    );
    assert_eq!(
        step.reports,
        [AssignmentReport {
            assignment_id: "a".into(),
            report: Report::ReceiptExpired,
        }]
    );
    assert_eq!(saved(&store, "a").state.work(), Some(&Work::default()));
}

fn accepted(row: &Assignment, obsolete: bool) -> Record {
    let record = Record::live(row.identity.clone(), row.revision);
    let intent = transitions::save_batch(&record, row, frozen(), NOW)
        .replacement
        .unwrap();
    let mut accepted = transitions::on_submit(
        &intent,
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: NOW,
            replayed: false,
        }),
        NOW,
    )
    .replacement
    .unwrap();
    let Phase::Accepted { obsolete: flag, .. } = &mut accepted.state.work_mut().unwrap().phase
    else {
        unreachable!("accepted submit must save a receipt")
    };
    *flag = obsolete;
    accepted
}

#[test]
fn an_obsolete_acceptance_is_read_at_restart_and_unknown_replies_reach_the_cap() {
    let db = Db::new("unknown-acceptance");
    let store = db.open();
    let row = route("a", 1);
    let original = accepted(&row, true);
    seed(&store, original.clone());
    let mut d = driver(&store);
    let id = frozen_id(&row);
    assert_eq!(
        run(&mut d, NOW, snapshot(vec![row.clone()])).next_due_ms,
        Some(NOW)
    );
    let mut now = NOW;
    let mut backstop = NOW + BACKSTOP_MS;
    for delay in DELAYS {
        let step = run(&mut d, now, Call::Read(&id, Ok(ReadAnswer::Unknown)));
        assert_eq!(saved(&store, "a"), original);
        now += delay;
        wait_through_retry(&mut d, &row, step, now, &mut backstop);
    }
}

#[test]
fn incompatible_rows_cannot_draw_and_do_not_block_a_healthy_assignment() {
    for (state, reason) in [
        (
            RowState::Live {
                work: Work::default(),
            },
            Suspension::IdentityChanged,
        ),
        (
            RowState::Live {
                work: Work::default(),
            },
            Suspension::RevisionRegressed,
        ),
        (
            RowState::EditFence {
                work: Work::default(),
            },
            Suspension::IdentityChanged,
        ),
        (
            RowState::AbsenceFence {
                work: Work::default(),
            },
            Suspension::RevisionRegressed,
        ),
    ] {
        let db = Db::new("incompatible");
        let store = db.open();
        let mut original = Record::live(route("a", 2).identity, 2.into());
        original.state = state;
        seed(&store, original.clone());
        let mut foreign = Record::live(route("foreign", 1).identity, 1.into());
        foreign.identity.computer_id = "elsewhere".into();
        seed(&store, foreign.clone());
        let b = route("b", 1);
        let mut conflict = route("a", 1);
        if reason == Suspension::IdentityChanged {
            conflict.identity.agent_id = "different-owner".into();
            conflict.revision = 3.into();
        }
        let mut d = driver(&store);
        let step = run(
            &mut d,
            NOW,
            snapshot(vec![conflict, b.clone(), route("foreign", 1)]),
        );
        let conflict_report = || AssignmentReport {
            assignment_id: "a".into(),
            report: Report::Suspended(reason),
        };
        let mut snapshot_reports = vec![];
        let edit = matches!(original.state, RowState::EditFence { .. });
        let absence = matches!(original.state, RowState::AbsenceFence { .. });
        if !edit && !absence {
            snapshot_reports.push(conflict_report());
        }
        snapshot_reports.push(AssignmentReport {
            assignment_id: "foreign".into(),
            report: Report::Suspended(Suspension::ForeignComputer),
        });
        assert_eq!(step.reports, snapshot_reports);
        if edit || absence {
            let withdrawal = run(&mut d, NOW, Call::Withdraw("a", 2, Ok(WithdrawDone)));
            if edit {
                assert_eq!(withdrawal.reports, [conflict_report()]);
            } else {
                assert!(withdrawal.reports.is_empty());
                assert_eq!(saved(&store, "a").state, RowState::Absent {});
            }
        }
        assert_eq!(
            run(&mut d, NOW, draw("b", 1, nothing())).next_due_ms,
            Some(if absence { NOW } else { NOW + BACKSTOP_MS })
        );
        if absence {
            assert_eq!(run(&mut d, NOW, None).reports, [conflict_report()]);
        }
        d.hint("a", 2.into());
        run(&mut d, NOW, None);
        let mut suspended = original.clone();
        if absence {
            suspended.state = RowState::Absent {};
        }
        assert_eq!(saved(&store, "a"), suspended);
        assert_eq!(saved(&store, "foreign"), foreign);
        d.snapshot_changed(version(2, 1));
        let revision = if edit { 3 } else { 2 };
        run(
            &mut d,
            NOW,
            current(vec![route("a", revision), b], version(2, 1)),
        );
        if edit {
            run(&mut d, NOW, None);
        }
        run(&mut d, NOW, draw("a", revision, nothing()));
        assert_eq!(saved(&store, "foreign"), foreign);
    }
}

#[test]
fn rotation_serves_an_independent_assignment_while_the_previous_notice_waits() {
    let db = Db::new("rotation");
    let store = db.open();
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![route("a", 2), route("b", 1)]));
    run(
        &mut d,
        NOW,
        draw("a", 2, Ok(SourceAnswer::BatchChanged(changed(1)))),
    );
    run(&mut d, NOW, draw("b", 1, nothing()));
    let id = frozen_id(&route("a", 1));
    run(
        &mut d,
        NOW,
        Call::Read(
            &id,
            Ok(ReadAnswer::Receipt(Receipt {
                accepted_at_ms: NOW,
                delivery: Delivery::Waiting,
            })),
        ),
    );
    d.hint("b", 1.into());
    run(&mut d, NOW, draw("b", 1, Err(Unavailable)));
    let step = run(&mut d, NOW, Call::Withdraw("a", 1, Ok(WithdrawDone)));
    assert_eq!(step.next_due_ms, Some(NOW + 5_000));
    assert_eq!(saved(&store, "a").debits.len(), 1);
    run(&mut d, NOW + 4_999, None);
    run(&mut d, NOW + 5_000, draw("b", 1, nothing()));
    run(
        &mut d,
        NOW + 5_000,
        Call::Read(
            &id,
            Ok(ReadAnswer::Receipt(Receipt {
                accepted_at_ms: NOW,
                delivery: Delivery::Delivered,
            })),
        ),
    );
    let operation = SourceOperation::SettlePrevious {
        tuple: old_tuple(1),
        disposition: Disposition::Accepted,
    };
    run(
        &mut d,
        NOW + 5_000,
        Call::Source("a", 2, operation, nothing()),
    );
    let record = saved(&store, "a");
    assert_eq!(record.debits.len(), 1);
    assert_eq!(record.state.work(), Some(&Work::default()));
}

#[test]
fn cut_before_submit_makes_no_call_and_reopening_reads_the_receipt_first() {
    let db = Db::new("cut");
    let store = db.open();
    let row = route("a", 1);
    let mut d = driver(&store);
    let id = begin_intent(&mut d, &row);
    store.cut();
    assert_eq!(run(&mut d, NOW, None), Step::default());
    drop(d);
    drop(store);
    let reopened = db.open();
    let mut d = driver(&reopened);
    run(&mut d, NOW, snapshot(vec![row]));
    run(&mut d, NOW, Call::Read(&id, Ok(ReadAnswer::Unknown)));
    run(&mut d, NOW, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
    run(
        &mut d,
        NOW,
        Call::Submit(
            &id,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
    );
    assert_eq!(saved(&reopened, "a").debits.len(), 1);
}

#[test]
fn a_rolled_back_intent_drops_the_held_batch_and_reloads_before_drawing_again() {
    let db = Db::new("rollback-intent");
    let store = db.open();
    let row = route("a", 1);
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER fail_intent AFTER UPDATE ON meta WHEN NEW.key = 'mail_notice:a'
         BEGIN SELECT RAISE(ABORT, 'no commit'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let step = run(&mut d, NOW, draw("a", 1, Ok(SourceAnswer::Batch(frozen()))));
    assert_eq!(
        step.reports,
        vec![AssignmentReport {
            assignment_id: "a".into(),
            report: Report::Suspended(Suspension::RecordUnavailable)
        }]
    );
    assert_eq!(saved(&store, "a").state.work(), Some(&Work::default()));
    assert_eq!(step.next_due_ms, Some(NOW + 5_000));
    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER fail_intent")?;
            Ok(())
        })
        .unwrap();
    run(&mut d, NOW + 4_999, None);
    assert_eq!(
        run(&mut d, NOW + 5_000, None).next_due_ms,
        Some(NOW + 5_000)
    );
    run(
        &mut d,
        NOW + 5_000,
        draw("a", 1, Ok(SourceAnswer::Batch(frozen()))),
    );
    run(
        &mut d,
        NOW + 5_000,
        Call::Read(&frozen_id(&row), Ok(ReadAnswer::Unknown)),
    );
}

#[test]
fn a_commit_reported_as_failed_is_reconciled_without_a_second_submit() {
    let db = Db::new("committed-acceptance");
    let store = Arc::new(db.open());
    let row = route("a", 1);
    let mut d = driver(&store);
    let id = begin_intent(&mut d, &row);
    let owner = Arc::downgrade(&store);
    store
        .with_writer_for_test(|conn| {
            conn.commit_hook(Some(move || {
                owner.upgrade().unwrap().cut();
                false
            }))
        })
        .unwrap();
    let step = run(
        &mut d,
        NOW,
        Call::Submit(
            &id,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: true,
            }),
        ),
    );
    assert_eq!(
        step.reports,
        vec![AssignmentReport {
            assignment_id: "a".into(),
            report: Report::Suspended(Suspension::RecordUnavailable)
        }]
    );
    assert_eq!(run(&mut d, NOW, None), Step::default());
    drop(d);
    drop(store);

    let reopened = db.open();
    let mut d = driver(&reopened);
    let due = NOW + NOTICE_INTERVAL_MS;
    run(&mut d, due, snapshot(vec![row]));
    run(
        &mut d,
        due,
        Call::Read(
            &id,
            Ok(ReadAnswer::Receipt(Receipt {
                accepted_at_ms: NOW,
                delivery: Delivery::Delivered,
            })),
        ),
    );
    let record = saved(&reopened, "a");
    assert_eq!(record.debits.len(), 1);
    assert_eq!(record.debits[0].accepted_at_ms, NOW);
    assert_eq!(
        record.state.work().unwrap().safe_position.as_deref(),
        Some("position")
    );
    run(
        &mut d,
        due,
        Call::Source(
            "a",
            1,
            SourceOperation::Read {
                accepted_position: Some("position"),
                discard_batch_ref: None,
            },
            Ok(SourceAnswer::Nothing {
                position: Some("position".into()),
                more: false,
            }),
        ),
    );
}

#[test]
fn dispatch_checks_age_again_after_revalidation_and_after_closing() {
    let db = Db::new("age-at-dispatch");
    let store = db.open();
    let row = route("a", 1);
    let mut d = driver(&store);
    let id = begin_intent(&mut d, &row);
    let source_end = NOW + 30 * DAY;
    let proof_end = NOW + 90 * DAY;
    run(&mut d, source_end - 1, snapshot(vec![row.clone()]));
    run(
        &mut d,
        source_end - 1,
        draw("a", 1, Ok(SourceAnswer::Batch(frozen()))),
    );
    run(&mut d, source_end, Call::Read(&id, Ok(ReadAnswer::Unknown)));
    assert!(matches!(
        saved(&store, "a").state.work().unwrap().phase,
        Phase::Closing { .. }
    ));
    run(&mut d, proof_end - 1, snapshot(vec![row.clone()]));
    run(
        &mut d,
        proof_end - 1,
        Call::Close(&id, Ok(CloseAnswer::Closed)),
    );
    let discard = saved(&store, "a");
    assert!(matches!(
        discard.state.work().unwrap().phase,
        Phase::Discarding { .. }
    ));
    drop(d);

    let mut d = driver(&store);
    run(&mut d, proof_end, snapshot(vec![row]));
    let step = run(&mut d, proof_end, Call::Read(&id, Err(Unavailable)));
    assert_eq!(step.next_due_ms, Some(proof_end + 5_000));
    assert_eq!(saved(&store, "a"), discard);
    let step = run(
        &mut d,
        proof_end + 5_000,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
    );
    assert_eq!(
        step.reports,
        vec![AssignmentReport {
            assignment_id: "a".into(),
            report: Report::ReceiptExpired
        }]
    );
    assert_eq!(saved(&store, "a").state.work(), Some(&Work::default()));
    assert!(saved(&store, "a").debits.is_empty());
    run(&mut d, proof_end + 5_000, draw("a", 1, nothing()));
}

#[test]
fn a_batch_returned_by_discard_during_cooldown_is_saved_and_revalidated_at_eligibility() {
    let db = Db::new("cooldown-discard");
    let store = db.open();
    let row = route("a", 1);
    let original = accepted(&row, true);
    seed(&store, original);
    let id = frozen_id(&row);
    let mut d = driver(&store);
    run(&mut d, NOW, snapshot(vec![row.clone()]));
    run(
        &mut d,
        NOW,
        Call::Read(
            &id,
            Ok(ReadAnswer::Receipt(Receipt {
                accepted_at_ms: NOW,
                delivery: Delivery::Withdrawn,
            })),
        ),
    );
    let replacement = Batch {
        batch_ref: "replacement".into(),
        ..frozen()
    };
    let new_id = batch_id(
        &row.identity,
        BatchTuple {
            revision: 1.into(),
            position: "position",
            batch_ref: "replacement",
        },
    );
    run(
        &mut d,
        NOW,
        Call::Source(
            "a",
            1,
            SourceOperation::Read {
                accepted_position: None,
                discard_batch_ref: Some("ref"),
            },
            Ok(SourceAnswer::Batch(replacement.clone())),
        ),
    );
    let intent = saved(&store, "a");
    let Phase::Intent { batch } = &intent.state.work().unwrap().phase else {
        panic!("replacement was not saved")
    };
    assert_eq!(batch.batch_id, new_id);
    let step = run(&mut d, NOW, Call::Read(&new_id, Ok(ReadAnswer::Unknown)));
    assert_eq!(step.next_due_ms, Some(NOW + BACKSTOP_MS));
    d.hint("a", 1.into());
    run(&mut d, NOW + BACKSTOP_MS - 1, None);
    let due = NOW + NOTICE_INTERVAL_MS;
    run(&mut d, due - 1, snapshot(vec![row]));
    assert_eq!(run(&mut d, due - 1, None).next_due_ms, Some(due));
    let changed = Batch {
        count: 3,
        ..replacement
    };
    run(&mut d, due, draw("a", 1, Ok(SourceAnswer::Batch(changed))));
    run(&mut d, due, Call::Close(&new_id, Ok(CloseAnswer::Closed)));
    assert_eq!(saved(&store, "a").debits.len(), 1);
}
