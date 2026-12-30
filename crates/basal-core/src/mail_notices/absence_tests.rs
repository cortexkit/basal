use std::path::PathBuf;

use super::{test_port::*, *};
use crate::store::{Durability, Store};

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;
const BACKSTOP: i64 = 300_000;
const RETRY: i64 = 5_000;
const COMPUTER: &str = "local-computer";
const ID: &str = "moving-assignment";
const SAFE: &str = "prior-safe-position";
const OLD: u64 = 7;
const CURRENT: u64 = 9;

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
    fn new(tag: &str) -> Self {
        let scratch = Scratch(crate::test_support::timestamp_scratch(
            "mail-notice-absence",
            tag,
        ));
        let store = Store::open(scratch.0.join("core.db"), Durability::throwaway()).unwrap();
        Self {
            store,
            _scratch: scratch,
        }
    }

    fn driver(&self) -> Driver<'_> {
        Driver::new(&self.store, COMPUTER.into())
    }

    #[track_caller]
    fn saved(&self, expected: &Record) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        assert_eq!(
            records.row(&expected.identity.assignment_id),
            CachedRow::Ready(expected)
        );
    }

    fn missing(&self, assignment_id: &str) {
        let mut records = Records::default();
        records.load(&self.store).unwrap();
        assert_eq!(records.row(assignment_id), CachedRow::Missing);
    }
}

fn route(revision: u64) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: ID.into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: COMPUTER.into(),
            module_id: "mail".into(),
        },
        revision: revision.into(),
        address: "absence@example.invalid".into(),
    }
}

fn live(route: &Assignment) -> Record {
    Record::live(route.identity.clone(), route.revision)
}

#[track_caller]
fn refresh(
    driver: &mut Driver<'_>,
    now: i64,
    residence_revision: u64,
    rows: &[Assignment],
    due: impl Into<Option<i64>>,
) -> Vec<AssignmentReport> {
    let version = SnapshotVersion {
        log_position: 1,
        residence_revision,
    };
    driver.snapshot_changed(version);
    let snapshot = ActiveSnapshot {
        version,
        assignments: rows.to_vec(),
    };
    step(
        driver,
        now,
        Call::Snapshot(Ok(SnapshotAnswer::Current(snapshot))),
        due,
    )
}

fn report(reason: Suspension) -> [AssignmentReport; 1] {
    [AssignmentReport {
        assignment_id: ID.into(),
        report: Report::Suspended(reason),
    }]
}

fn nothing(position: Option<&str>, more: bool) -> Result<SourceAnswer, Unavailable> {
    Ok(SourceAnswer::Nothing {
        position: position.map(str::to_owned),
        more,
    })
}

fn frozen() -> Batch {
    Batch {
        position: "pending".into(),
        batch_ref: "frozen".into(),
        count: 2,
        checked_at_ms: NOW,
    }
}

fn changed(batch: &Batch, previous_revision: Option<u64>) -> Result<SourceAnswer, Unavailable> {
    Ok(SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: previous_revision.map(Into::into),
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
    }))
}

fn pending(route: &Assignment, revision: Revision, batch: &Batch, time: BatchTime) -> PendingBatch {
    let tuple = BatchTuple {
        revision,
        position: &batch.position,
        batch_ref: &batch.batch_ref,
    };
    let batch_id = batch_id(&route.identity, tuple);
    let fingerprint = matches!(time, BatchTime::CheckedAt(_))
        .then(|| submit_fingerprint(&SubmitRequest::new(&batch_id, route, batch, NOW).unwrap()));
    PendingBatch {
        revision,
        position: batch.position.clone(),
        batch_ref: batch.batch_ref.clone(),
        batch_id,
        time,
        fingerprint,
        acceptance_recorded: false,
        disposition: None,
    }
}

fn phase(row: &mut Record, phase: Phase) {
    row.state.work_mut().unwrap().phase = phase;
}

fn fence(row: &mut Record) {
    row.state = RowState::AbsenceFence {
        work: row.state.work().unwrap().clone(),
    };
}

fn debit(batch: &PendingBatch, accepted_at_ms: i64) -> Debit {
    Debit {
        batch_id: batch.batch_id.clone(),
        accepted_at_ms,
    }
}

fn receipt(delivery: Delivery) -> Receipt {
    Receipt {
        accepted_at_ms: NOW,
        delivery,
    }
}

fn read(delivery: Delivery) -> Result<ReadAnswer, Unavailable> {
    Ok(ReadAnswer::Receipt(receipt(delivery)))
}

fn withdraw(revision: u64) -> Call<'static> {
    Call::Withdraw(ID, revision.into(), Ok(WithdrawDone))
}

#[test]
fn removal_closes_a_delayed_submit_and_waits_for_terminal_receipt() {
    let case = Fixture::new("delayed");
    let mut driver = case.driver();
    let route = route(OLD);
    let mut row = live(&route);
    let batch = frozen();
    let mut saved = pending(&route, route.revision, &batch, BatchTime::CheckedAt(NOW));
    let id = saved.batch_id.clone();

    step(&mut driver, NOW, Call::snapshot(&route), NOW);
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::source(&route, None, None, nothing(Some(SAFE), true)),
        NOW,
    );
    row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
    step(
        &mut driver,
        NOW,
        Call::source(
            &route,
            Some(SAFE),
            None,
            Ok(SourceAnswer::Batch(batch.clone())),
        ),
        NOW,
    );
    phase(
        &mut row,
        Phase::Intent {
            batch: saved.clone(),
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        NOW,
    );
    step(
        &mut driver,
        NOW,
        Call::Submit(&route, &id, &batch, Err(Unavailable)),
        NOW,
    );
    case.saved(&row);

    refresh(&mut driver, NOW, 2, &[], NOW + RETRY);
    fence(&mut row);
    case.saved(&row);
    step(&mut driver, NOW + RETRY - 1, None, NOW + RETRY);
    let now = NOW + RETRY;
    step(
        &mut driver,
        now,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        now,
    );
    case.saved(&row);
    step(
        &mut driver,
        now,
        Call::Close(&id, Ok(CloseAnswer::Receipt(receipt(Delivery::Waiting)))),
        now,
    );
    saved.acceptance_recorded = true;
    phase(
        &mut row,
        Phase::Accepted {
            batch: saved.clone(),
            obsolete: true,
        },
    );
    row.debits.push(debit(&saved, NOW));
    case.saved(&row);

    step(&mut driver, now, withdraw(OLD), now + RETRY);
    case.saved(&row);
    let now = now + RETRY;
    step(
        &mut driver,
        now,
        Call::Read(&id, read(Delivery::Delivered)),
        now,
    );
    saved.disposition = Some(Disposition::Accepted);
    phase(
        &mut row,
        Phase::Accepted {
            batch: saved,
            obsolete: true,
        },
    );
    case.saved(&row);
    step(&mut driver, now, None, None);
    row.state = RowState::Absent {};
    case.saved(&row);
}

#[test]
fn restart_finishes_absence_before_a_higher_revision_can_draw() {
    let case = Fixture::new("higher-return");
    let old = route(OLD);
    let higher = route(CURRENT);
    let mut row = live(&old);
    let mut driver = case.driver();
    step(&mut driver, NOW, Call::snapshot(&old), NOW);
    step(
        &mut driver,
        NOW,
        Call::source(&old, None, None, nothing(Some(SAFE), false)),
        NOW + BACKSTOP,
    );
    row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
    case.saved(&row);
    refresh(&mut driver, NOW, 2, &[], NOW);
    fence(&mut row);
    case.saved(&row);
    drop(driver);

    let mut driver = case.driver();
    step(&mut driver, NOW, Call::snapshot(&higher), NOW);
    case.saved(&row);
    step(&mut driver, NOW, withdraw(OLD), NOW);
    row.state = RowState::Absent {};
    case.saved(&row);
    step(&mut driver, NOW, None, NOW);
    let row = live(&higher);
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::source(&higher, None, None, nothing(None, false)),
        NOW + BACKSTOP,
    );
    case.saved(&row);
}

#[test]
fn incompatible_return_retries_old_withdrawal_then_stays_absent() {
    let mut wrong_owner = route(CURRENT);
    wrong_owner.identity.agent_id = "other-owner".into();
    for (incoming, reason) in [
        (route(OLD - 1), Suspension::RevisionRegressed),
        (wrong_owner, Suspension::IdentityChanged),
    ] {
        let case = Fixture::new("incompatible-return");
        let old = route(OLD);
        let mut row = live(&old);
        let mut driver = case.driver();
        step(&mut driver, NOW, Call::snapshot(&old), NOW);
        step(
            &mut driver,
            NOW,
            Call::source(&old, None, None, nothing(Some(SAFE), false)),
            NOW + BACKSTOP,
        );
        row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
        refresh(&mut driver, NOW, 2, &[], NOW);
        fence(&mut row);
        case.saved(&row);
        drop(driver);

        let mut driver = case.driver();
        step(&mut driver, NOW, Call::snapshot(&incoming), NOW);
        case.saved(&row);
        step(
            &mut driver,
            NOW,
            Call::Withdraw(ID, OLD.into(), Err(Unavailable)),
            NOW + RETRY,
        );
        case.saved(&row);
        step(&mut driver, NOW + RETRY - 1, None, NOW + RETRY);
        step(&mut driver, NOW + RETRY, withdraw(OLD), NOW + RETRY);
        row.state = RowState::Absent {};
        case.saved(&row);
        assert_eq!(
            step(&mut driver, NOW + RETRY, None, NOW + BACKSTOP),
            report(reason)
        );
        let writes = case.store.write_transactions_for_test();
        assert_eq!(
            refresh(&mut driver, NOW + RETRY, 3, &[incoming], NOW + BACKSTOP),
            report(reason)
        );
        step(&mut driver, NOW + RETRY, None, NOW + BACKSTOP);
        case.saved(&row);
        assert_eq!(case.store.write_transactions_for_test(), writes);
    }
}

#[test]
fn first_draw_without_progress_does_not_erase_the_listed_identity() {
    for (reply, due) in [
        (nothing(None, false), NOW + BACKSTOP),
        (Err(Unavailable), NOW + RETRY),
    ] {
        let case = Fixture::new("first-draw");
        let original = route(OLD);
        let mut row = live(&original);
        let mut driver = case.driver();
        let writes = case.store.write_transactions_for_test();
        step(&mut driver, NOW, Call::snapshot(&original), NOW);
        case.saved(&row);
        assert_eq!(case.store.write_transactions_for_test(), writes + 1);
        step(
            &mut driver,
            NOW,
            Call::source(&original, None, None, reply),
            due,
        );
        case.saved(&row);
        assert_eq!(case.store.write_transactions_for_test(), writes + 1);
        drop(driver);

        let mut other = route(CURRENT);
        other.identity.agent_id = "other-owner".into();
        let mut driver = case.driver();
        assert_eq!(
            step(&mut driver, NOW, Call::snapshot(&other), NOW + BACKSTOP),
            report(Suspension::IdentityChanged)
        );
        step(&mut driver, NOW, None, NOW + BACKSTOP);
        case.saved(&row);
        assert_eq!(case.store.write_transactions_for_test(), writes + 1);

        refresh(&mut driver, NOW, 2, &[], NOW);
        fence(&mut row);
        case.saved(&row);
        step(&mut driver, NOW, withdraw(OLD), None);
        row.state = RowState::Absent {};
        case.saved(&row);
    }
}

#[test]
fn omission_with_previous_withdraws_both_revisions_before_becoming_absent() {
    for terminal_before_omission in [false, true] {
        let case = Fixture::new("omitted-previous");
        let route = route(CURRENT);
        let mut row = live(&route);
        let batch = frozen();
        let mut saved = pending(&route, OLD.into(), &batch, BatchTime::FirstObservedAt(NOW));
        let id = saved.batch_id.clone();
        let mut driver = case.driver();
        step(&mut driver, NOW, Call::snapshot(&route), NOW);
        step(
            &mut driver,
            NOW,
            Call::source(&route, None, None, changed(&batch, Some(OLD))),
            NOW,
        );
        phase(
            &mut row,
            Phase::Previous {
                batch: saved.clone(),
            },
        );
        case.saved(&row);
        if terminal_before_omission {
            step(
                &mut driver,
                NOW,
                Call::Read(&id, read(Delivery::Delivered)),
                NOW,
            );
            saved.acceptance_recorded = true;
            saved.disposition = Some(Disposition::Accepted);
            row.debits.push(debit(&saved, NOW));
            phase(
                &mut row,
                Phase::Previous {
                    batch: saved.clone(),
                },
            );
            case.saved(&row);
        }

        refresh(&mut driver, NOW, 2, &[], NOW);
        fence(&mut row);
        case.saved(&row);
        drop(driver);
        let mut driver = case.driver();
        refresh(&mut driver, NOW, 2, &[], NOW);
        if !terminal_before_omission {
            step(
                &mut driver,
                NOW,
                Call::Read(&id, read(Delivery::Waiting)),
                NOW,
            );
            saved.acceptance_recorded = true;
            row.debits.push(debit(&saved, NOW));
            phase(
                &mut row,
                Phase::Previous {
                    batch: saved.clone(),
                },
            );
            case.saved(&row);
        }
        step(&mut driver, NOW, withdraw(CURRENT), NOW);
        case.saved(&row);
        if terminal_before_omission {
            step(&mut driver, NOW, withdraw(OLD), None);
        } else {
            step(&mut driver, NOW, withdraw(OLD), NOW + RETRY);
            case.saved(&row);
            step(
                &mut driver,
                NOW + RETRY,
                Call::Read(&id, read(Delivery::Withdrawn)),
                NOW + RETRY,
            );
            saved.disposition = Some(Disposition::Discard);
            phase(&mut row, Phase::Previous { batch: saved });
            case.saved(&row);
            step(&mut driver, NOW + RETRY, None, None);
        }
        row.state = RowState::Absent {};
        case.saved(&row);
    }
}

fn move_away<'a>(
    case: &'a Fixture,
    route: &Assignment,
    batch: &Batch,
    terminal: Delivery,
) -> (Driver<'a>, Record, PendingBatch) {
    let mut driver = case.driver();
    let mut row = live(route);
    let mut saved = pending(route, route.revision, batch, BatchTime::CheckedAt(NOW));
    let id = saved.batch_id.clone();
    step(&mut driver, NOW, Call::snapshot(route), NOW);
    step(
        &mut driver,
        NOW,
        Call::source(route, None, None, nothing(Some(SAFE), true)),
        NOW,
    );
    row.state.work_mut().unwrap().safe_position = Some(SAFE.into());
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
    phase(
        &mut row,
        Phase::Intent {
            batch: saved.clone(),
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        NOW,
    );
    step(
        &mut driver,
        NOW,
        Call::Submit(
            route,
            &id,
            batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    saved.acceptance_recorded = true;
    phase(
        &mut row,
        Phase::Accepted {
            batch: saved.clone(),
            obsolete: false,
        },
    );
    row.debits.push(debit(&saved, NOW));
    case.saved(&row);

    refresh(&mut driver, NOW, 2, &[], NOW);
    fence(&mut row);
    case.saved(&row);
    step(&mut driver, NOW, Call::Read(&id, read(terminal)), NOW);
    let mut decided = saved.clone();
    decided.disposition = Some(match terminal {
        Delivery::Delivered => Disposition::Accepted,
        Delivery::Withdrawn => Disposition::Discard,
        Delivery::Waiting => panic!("expected a terminal receipt"),
    });
    phase(
        &mut row,
        Phase::Accepted {
            batch: decided,
            obsolete: false,
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::Withdraw(ID, route.revision, Ok(WithdrawDone)),
        None,
    );
    row.state = RowState::Absent {};
    case.saved(&row);
    (driver, row, saved)
}

fn return_with_debit(
    case: &Fixture,
    driver: &mut Driver<'_>,
    route: &Assignment,
    marker: &Record,
    now: i64,
    due: i64,
) -> Record {
    let mut row = live(route);
    row.debits.clone_from(&marker.debits);
    assert!(refresh(driver, now, 3, std::slice::from_ref(route), due).is_empty());
    case.saved(&row);
    row
}

fn check_terminal_resume(
    case: &Fixture,
    driver: &mut Driver<'_>,
    route: &Assignment,
    mut row: Record,
    now: i64,
    next_due: i64,
    terminal: Delivery,
) -> Record {
    let mut saved = row.state.work().unwrap().phase.batch().unwrap().clone();
    step(
        driver,
        now,
        Call::Read(&saved.batch_id, read(terminal)),
        now,
    );
    saved.acceptance_recorded = true;
    let batch_ref = saved.batch_ref.clone();
    let (position, discard) = match terminal {
        Delivery::Delivered => {
            let work = row.state.work_mut().unwrap();
            work.safe_position = Some(saved.position.clone());
            work.phase = Phase::Idle {};
            (Some(saved.position.as_str()), None)
        }
        Delivery::Withdrawn => {
            phase(&mut row, Phase::Discarding { batch: saved });
            (None, Some(batch_ref.as_str()))
        }
        Delivery::Waiting => panic!("expected a terminal receipt"),
    };
    case.saved(&row);
    step(
        driver,
        now,
        Call::source(route, position, discard, nothing(position, false)),
        next_due,
    );
    phase(&mut row, Phase::Idle {});
    case.saved(&row);
    row
}

#[test]
fn return_with_a_debit_reconciles_the_same_frozen_id_without_submitting() {
    for terminal in [Delivery::Delivered, Delivery::Withdrawn] {
        let case = Fixture::new("return-debit");
        let route = route(OLD);
        let batch = frozen();
        let (mut driver, marker, saved) = move_away(&case, &route, &batch, terminal);
        let eligible = NOW + NOTICE_INTERVAL_MS;
        let earlier = eligible - RETRY;
        let mut row = return_with_debit(&case, &mut driver, &route, &marker, earlier, eligible);
        step(&mut driver, eligible - 1, None, eligible);
        case.saved(&row);

        step(
            &mut driver,
            eligible,
            Call::source(&route, None, None, Ok(SourceAnswer::Batch(batch))),
            eligible,
        );
        phase(
            &mut row,
            Phase::Accepted {
                batch: saved,
                obsolete: false,
            },
        );
        case.saved(&row);
        // Reload the known acceptance to verify that recovery still reads it first.
        drop(driver);
        let mut driver = case.driver();
        step(&mut driver, eligible, Call::snapshot(&route), eligible);
        let next_due = if terminal == Delivery::Withdrawn {
            eligible
        } else {
            eligible + BACKSTOP
        };
        let row = check_terminal_resume(
            &case,
            &mut driver,
            &route,
            row,
            eligible,
            next_due,
            terminal,
        );
        if terminal == Delivery::Withdrawn {
            // Startup marked the row dirty, so the discard leaves a normal source read due.
            step(
                &mut driver,
                eligible,
                Call::source(&route, None, None, nothing(None, false)),
                eligible + BACKSTOP,
            );
            case.saved(&row);
        }
    }
}

#[test]
fn unknown_known_acceptance_outlives_the_rate_debit_and_expires_as_a_gap() {
    let case = Fixture::new("unknown-return");
    let route = route(OLD);
    let batch = frozen();
    let (mut driver, marker, saved) = move_away(&case, &route, &batch, Delivery::Delivered);
    let now = NOW + DAY - RETRY;
    let mut row = return_with_debit(&case, &mut driver, &route, &marker, now, now);
    let id = saved.batch_id.clone();
    step(
        &mut driver,
        now,
        Call::source(&route, None, None, Ok(SourceAnswer::Batch(batch))),
        now,
    );
    phase(
        &mut row,
        Phase::Accepted {
            batch: saved,
            obsolete: false,
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        now,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        now + RETRY,
    );
    case.saved(&row);
    drop(driver);

    let now = NOW + DAY;
    let mut driver = case.driver();
    step(&mut driver, now, Call::snapshot(&route), now);
    step(
        &mut driver,
        now,
        Call::Read(&id, Ok(ReadAnswer::Unknown)),
        now + RETRY,
    );
    case.saved(&row);
    assert_eq!(
        step(
            &mut driver,
            now + RETRY,
            Call::Read(&id, Ok(ReadAnswer::Closed)),
            now + 3 * RETRY
        ),
        report(Suspension::ClosedAfterAcceptance)
    );
    case.saved(&row);
    drop(driver);

    let now = NOW + 90 * DAY;
    let mut driver = case.driver();
    step(&mut driver, now, Call::snapshot(&route), now);
    case.saved(&row);
    assert_eq!(
        step(
            &mut driver,
            now,
            Call::Read(&id, Ok(ReadAnswer::Unknown)),
            now
        ),
        [AssignmentReport {
            assignment_id: ID.into(),
            report: Report::ReceiptExpired
        }]
    );
    phase(&mut row, Phase::Idle {});
    case.saved(&row);
    step(
        &mut driver,
        now,
        Call::source(&route, None, None, nothing(None, false)),
        now + BACKSTOP,
    );
    case.saved(&row);
}

#[test]
fn current_changed_tuple_with_a_debit_withdraws_only_if_the_receipt_waits() {
    for waiting in [false, true] {
        let case = Fixture::new("current-changed");
        let route = route(OLD);
        let batch = frozen();
        let (mut driver, marker, original) = move_away(&case, &route, &batch, Delivery::Delivered);
        let now = NOW + NOTICE_INTERVAL_MS;
        let mut row = return_with_debit(&case, &mut driver, &route, &marker, now, now);
        step(
            &mut driver,
            now,
            Call::source(&route, None, None, changed(&batch, None)),
            now,
        );
        let mut saved = pending(
            &route,
            route.revision,
            &batch,
            BatchTime::FirstObservedAt(now),
        );
        assert_eq!(saved.batch_id, original.batch_id);
        saved.acceptance_recorded = true;
        phase(
            &mut row,
            Phase::Accepted {
                batch: saved.clone(),
                obsolete: true,
            },
        );
        case.saved(&row);
        let deadline = now + BACKSTOP;
        let now = if waiting {
            step(
                &mut driver,
                now,
                Call::Read(&saved.batch_id, read(Delivery::Waiting)),
                now,
            );
            case.saved(&row);
            step(&mut driver, now, withdraw(OLD), now + RETRY);
            case.saved(&row);
            now + RETRY
        } else {
            now
        };
        step(
            &mut driver,
            now,
            Call::Read(&saved.batch_id, read(Delivery::Delivered)),
            now,
        );
        phase(&mut row, Phase::Idle {});
        row.state.work_mut().unwrap().safe_position = Some(batch.position.clone());
        case.saved(&row);
        let position = Some(batch.position.as_str());
        step(
            &mut driver,
            now,
            Call::source(&route, position, None, nothing(position, false)),
            deadline,
        );
        case.saved(&row);
    }
}

#[test]
fn older_changed_tuple_with_a_debit_is_read_then_withdrawn_before_settlement() {
    let case = Fixture::new("older-changed");
    let old = route(OLD);
    let route = route(CURRENT);
    let batch = frozen();
    let (mut driver, marker, original) = move_away(&case, &old, &batch, Delivery::Delivered);
    let now = NOW + NOTICE_INTERVAL_MS;
    let mut row = return_with_debit(&case, &mut driver, &route, &marker, now, now);
    step(
        &mut driver,
        now,
        Call::source(&route, None, None, changed(&batch, Some(OLD))),
        now,
    );
    let mut saved = pending(&route, OLD.into(), &batch, BatchTime::FirstObservedAt(now));
    assert_eq!(saved.batch_id, original.batch_id);
    saved.acceptance_recorded = true;
    phase(
        &mut row,
        Phase::Previous {
            batch: saved.clone(),
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        now,
        Call::Read(&saved.batch_id, read(Delivery::Delivered)),
        now,
    );
    saved.disposition = Some(Disposition::Accepted);
    phase(
        &mut row,
        Phase::Previous {
            batch: saved.clone(),
        },
    );
    case.saved(&row);
    step(&mut driver, now, withdraw(OLD), now);
    case.saved(&row);
    step(
        &mut driver,
        now,
        Call::settle(
            &route,
            saved.tuple(),
            Disposition::Accepted,
            nothing(None, false),
        ),
        now + BACKSTOP,
    );
    phase(&mut row, Phase::Idle {});
    case.saved(&row);
}

#[test]
fn return_after_deletion_still_checks_the_receipt_before_any_submit() {
    for terminal in [Delivery::Delivered, Delivery::Withdrawn] {
        let case = Fixture::new("return-deleted");
        let route = route(OLD);
        let batch = frozen();
        let (mut driver, _, original) = move_away(&case, &route, &batch, terminal);
        let now = NOW + DAY;
        refresh(&mut driver, now, 3, &[], None);
        case.missing(ID);
        drop(driver);

        let mut driver = case.driver();
        step(&mut driver, now, Call::snapshot(&route), now);
        let mut row = live(&route);
        case.saved(&row);
        step(
            &mut driver,
            now,
            Call::source(&route, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
            now,
        );
        let saved = pending(&route, route.revision, &batch, BatchTime::CheckedAt(NOW));
        assert_eq!(saved.batch_id, original.batch_id);
        phase(&mut row, Phase::Intent { batch: saved });
        case.saved(&row);
        check_terminal_resume(
            &case,
            &mut driver,
            &route,
            row,
            now,
            now + BACKSTOP,
            terminal,
        );
    }
}

#[test]
fn complete_omissions_prune_absent_debits_without_rewriting_unchanged_rows() {
    let case = Fixture::new("prune-absent");
    let route = route(OLD);
    let mut row = live(&route);
    row.state = RowState::Absent {};
    row.debits = vec![
        Debit {
            batch_id: "a".repeat(64),
            accepted_at_ms: NOW - 1,
        },
        Debit {
            batch_id: "b".repeat(64),
            accepted_at_ms: NOW,
        },
    ];
    let mut records = Records::default();
    records.load(&case.store).unwrap();
    records.commit(&case.store, row.clone(), NOW).unwrap();
    let writes = case.store.write_transactions_for_test();
    let mut driver = case.driver();
    refresh(&mut driver, NOW, 1, &[], None);
    refresh(&mut driver, NOW + 1, 2, &[], None);
    drop(driver);
    let mut driver = case.driver();
    refresh(&mut driver, NOW + 2, 2, &[], None);
    case.saved(&row);
    assert_eq!(case.store.write_transactions_for_test(), writes);

    let now = NOW + DAY - 1;
    step(&mut driver, now, None, None);
    case.saved(&row);
    refresh(&mut driver, now, 3, &[], None);
    row.debits.remove(0);
    case.saved(&row);
    assert_eq!(case.store.write_transactions_for_test(), writes + 1);
    step(&mut driver, now + 1, None, None);
    case.saved(&row);
    refresh(&mut driver, now + 1, 4, &[], None);
    case.missing(ID);
    assert_eq!(case.store.write_transactions_for_test(), writes + 2);
    refresh(&mut driver, now + 1, 5, &[], None);
    assert_eq!(case.store.write_transactions_for_test(), writes + 2);
}

#[test]
fn omitted_uncertain_intent_is_kept_across_snapshots_and_restart() {
    let case = Fixture::new("keep-uncertain");
    let route = route(OLD);
    let batch = frozen();
    let mut row = live(&route);
    let saved = pending(&route, route.revision, &batch, BatchTime::CheckedAt(NOW));
    let id = saved.batch_id.clone();
    let mut driver = case.driver();
    step(&mut driver, NOW, Call::snapshot(&route), NOW);
    step(
        &mut driver,
        NOW,
        Call::source(&route, None, None, Ok(SourceAnswer::Batch(batch))),
        NOW,
    );
    phase(&mut row, Phase::Intent { batch: saved });
    case.saved(&row);
    refresh(&mut driver, NOW, 2, &[], NOW);
    fence(&mut row);
    case.saved(&row);
    let writes = case.store.write_transactions_for_test();
    step(
        &mut driver,
        NOW,
        Call::Read(&id, Err(Unavailable)),
        NOW + RETRY,
    );
    refresh(&mut driver, NOW, 3, &[], NOW + RETRY);
    case.saved(&row);
    drop(driver);
    let mut driver = case.driver();
    refresh(&mut driver, NOW + DAY, 3, &[], NOW + DAY);
    step(
        &mut driver,
        NOW + DAY,
        Call::Read(&id, Err(Unavailable)),
        NOW + DAY + RETRY,
    );
    case.saved(&row);
    assert_eq!(case.store.write_transactions_for_test(), writes);
}

#[test]
fn a_fresh_assignment_id_has_its_own_budget_and_batch_id() {
    let case = Fixture::new("fresh-id");
    let old = route(OLD);
    let batch = frozen();
    let (mut driver, marker, original) = move_away(&case, &old, &batch, Delivery::Withdrawn);
    let mut fresh = old;
    fresh.identity.assignment_id = "fresh-assignment".into();
    let mut row = live(&fresh);
    refresh(&mut driver, NOW, 3, std::slice::from_ref(&fresh), NOW);
    case.saved(&row);
    case.saved(&marker);
    let saved = pending(&fresh, fresh.revision, &batch, BatchTime::CheckedAt(NOW));
    assert_ne!(saved.batch_id, original.batch_id);
    step(
        &mut driver,
        NOW,
        Call::source(&fresh, None, None, Ok(SourceAnswer::Batch(batch.clone()))),
        NOW,
    );
    phase(
        &mut row,
        Phase::Intent {
            batch: saved.clone(),
        },
    );
    case.saved(&row);
    step(
        &mut driver,
        NOW,
        Call::Read(&saved.batch_id, Ok(ReadAnswer::Unknown)),
        NOW,
    );
    step(
        &mut driver,
        NOW,
        Call::Submit(
            &fresh,
            &saved.batch_id,
            &batch,
            Ok(SubmitAnswer::Accepted {
                accepted_at_ms: NOW,
                replayed: false,
            }),
        ),
        NOW + BACKSTOP,
    );
    row.debits.push(debit(&saved, NOW));
    phase(
        &mut row,
        Phase::Accepted {
            batch: PendingBatch {
                acceptance_recorded: true,
                ..saved
            },
            obsolete: false,
        },
    );
    case.saved(&row);
    case.saved(&marker);
}
