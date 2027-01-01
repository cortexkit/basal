use std::path::PathBuf;

use super::*;
use crate::mail_notices::{
    Backoff, Batch, BatchChanged, BatchTuple, CachedRow, Debit, Delivery, Port, Receipt, Records,
    SnapshotAnswer, Source, SourceOperation, SubmitAnswer, SubmitRequest, batch_id, eligible_at_ms,
};
use crate::store::{Durability, Store};

const START: i64 = 123_456;
const DAY: i64 = 86_400_000;
const EARLIER: u64 = 7;
const CURRENT: u64 = 9;

fn route(revision: u64) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: "assignment".into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "computer".into(),
            module_id: "module".into(),
        },
        address: "notice@example.test".into(),
        revision: revision.into(),
    }
}

fn live() -> Record {
    let route = route(CURRENT);
    Record::live(route.identity, route.revision)
}

fn batch(position: &str, reference: &str) -> Batch {
    Batch {
        position: position.into(),
        batch_ref: reference.into(),
        count: 2,
        checked_at_ms: START,
    }
}

fn changed(revision: Option<u64>, position: &str, reference: &str) -> SourceAnswer {
    SourceAnswer::BatchChanged(BatchChanged {
        previous_revision: revision.map(Revision::from),
        position: position.into(),
        batch_ref: reference.into(),
    })
}

fn previous(disposition: Option<Disposition>) -> Record {
    let mut row = live();
    let tuple = BatchTuple {
        revision: EARLIER.into(),
        position: "pending",
        batch_ref: "A",
    };
    let saved = PendingBatch {
        revision: tuple.revision,
        position: tuple.position.into(),
        batch_ref: tuple.batch_ref.into(),
        batch_id: batch_id(&row.identity, tuple),
        time: BatchTime::FirstObservedAt(START),
        fingerprint: None,
        acceptance_recorded: false,
        disposition,
    };
    row.state.work_mut().unwrap().phase = Phase::Previous { batch: saved };
    row
}

fn intent() -> Record {
    let mut row = live();
    row.state.work_mut().unwrap().safe_position = Some("safe".into());
    save_batch(&row, &route(CURRENT), batch("pending", "A"), START)
        .replacement
        .unwrap()
}

fn closed_discard() -> Record {
    let row = intent();
    super::super::transitions::on_current_read(&row, Ok(ReadAnswer::Closed), false, START)
        .replacement
        .unwrap()
}

fn read(delivery: Delivery, accepted_at_ms: i64) -> ReadAnswer {
    ReadAnswer::Receipt(Receipt {
        accepted_at_ms,
        delivery,
    })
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

struct Scenario {
    store: Store,
    // Drop the database before removing its directory on Windows.
    _scratch: Scratch,
    records: Records,
    progress: Progress,
    now: i64,
}

impl Scenario {
    fn new(tag: &str, row: Record) -> Self {
        let path = crate::test_support::timestamp_scratch("mail-notice-fences", tag);
        let store = Store::open(path.join("core.db"), Durability::throwaway()).unwrap();
        let mut records = Records::default();
        records.load(&store).unwrap();
        records.commit(&store, row, START).unwrap();
        Self {
            store,
            _scratch: Scratch(path),
            records,
            progress: Progress::default(),
            now: START,
        }
    }

    fn row(&self) -> &Record {
        let CachedRow::Ready(row) = self.records.row("assignment") else {
            panic!("expected a committed row");
        };
        row
    }

    fn work(&self) -> &Work {
        self.row().state.work().unwrap()
    }

    fn batch(&self) -> &PendingBatch {
        self.work().phase.batch().unwrap()
    }

    fn restart(&mut self) {
        self.reload();
        self.progress = Progress::default();
    }

    fn reload(&mut self) {
        let mut reloaded = Records::default();
        reloaded.load(&self.store).unwrap();
        assert_eq!(reloaded.row("assignment"), self.records.row("assignment"));
        self.records = reloaded;
    }

    fn plan(&self, route: Option<&Assignment>) -> Transition {
        next_action(self.row(), route, &self.progress, self.now)
    }

    fn apply(&mut self, step: Transition) -> Next {
        if let Some(record) = step.replacement {
            self.records.commit(&self.store, record, self.now).unwrap();
        }
        self.reload();
        step.next
    }

    fn apply_outcome(&mut self, effect: Outcome) -> Next {
        let next = self.apply(effect.transition);
        self.progress = effect.progress;
        next
    }

    fn snapshot(&mut self, route: Option<&Assignment>) -> (Option<Report>, bool) {
        let SnapshotEffect {
            change,
            report,
            mark_dirty,
        } = on_snapshot(Some(self.row()), route, "computer", self.now);
        match change {
            SnapshotChange::Keep => {}
            SnapshotChange::Replace(row) => {
                self.records.commit(&self.store, *row, self.now).unwrap()
            }
            SnapshotChange::Delete => self
                .records
                .delete_absent(&self.store, "assignment", self.now)
                .unwrap(),
        }
        self.reload();
        if let CachedRow::Ready(row) = self.records.row("assignment") {
            self.progress.retain_for(row);
        }
        (report, mark_dirty)
    }

    fn call(&self, route: Option<&Assignment>, call: Call) -> Outcome {
        let mut script = Script(Some(call));
        match self.plan(route).next {
            Next::ReadReceipt => {
                let answer = script.read(&self.batch().batch_id);
                on_read(self.row(), &self.progress, answer, self.now)
            }
            Next::Close => {
                let answer = script.close(&self.batch().batch_id);
                on_close(self.row(), &self.progress, answer, self.now)
            }
            Next::Withdraw { revision, .. } => {
                let answer = script.withdraw(withdraw_request(self.row(), revision));
                on_withdraw(
                    self.row(),
                    route,
                    &self.progress,
                    revision,
                    answer,
                    self.now,
                )
            }
            Next::SettlePrevious | Next::ProbePrevious => {
                let route = route.unwrap();
                let (call, request) =
                    previous_source_request(self.row(), route, &self.progress, self.now).unwrap();
                let answer = script.next_batch(request);
                on_previous_source(self.row(), route, &self.progress, call, answer, self.now)
            }
            next => panic!("expected a port call, got {next:?}"),
        }
    }

    fn run(&mut self, route: Option<&Assignment>, call: Call) -> Next {
        let effect = self.call(route, call);
        self.apply_outcome(effect)
    }

    fn read(
        &mut self,
        route: Option<&Assignment>,
        answer: Result<ReadAnswer, Unavailable>,
    ) -> Next {
        self.run(route, Call::Read(self.batch().batch_id.clone(), answer))
    }

    fn close(
        &mut self,
        route: Option<&Assignment>,
        answer: Result<CloseAnswer, Unavailable>,
    ) -> Next {
        self.run(route, Call::Close(self.batch().batch_id.clone(), answer))
    }
}

enum Call {
    Read(String, Result<ReadAnswer, Unavailable>),
    Close(String, Result<CloseAnswer, Unavailable>),
    Withdraw(u64, Result<WithdrawDone, Unavailable>),
    Source(
        u64,
        SourceOperation<'static>,
        Result<SourceAnswer, Unavailable>,
    ),
}

struct Script(Option<Call>);

impl Drop for Script {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            assert!(self.0.is_none(), "scripted call was not made");
        }
    }
}

impl Port for Script {
    fn active_snapshot(&mut self) -> Result<SnapshotAnswer, Unavailable> {
        panic!("pure fence transitions do not dispatch a snapshot");
    }

    fn next_batch(&mut self, request: SourceRequest<'_>) -> Result<SourceAnswer, Unavailable> {
        let Some(Call::Source(revision, operation, answer)) = self.0.take() else {
            panic!("unexpected source call");
        };
        assert!(request.assignment() == &route(revision));
        assert_eq!(request.operation(), operation);
        answer
    }

    fn submit(&mut self, _: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        panic!("a reset, fence or previous tuple never submits");
    }

    fn read(&mut self, id: &str) -> Result<ReadAnswer, Unavailable> {
        let Some(Call::Read(expected, answer)) = self.0.take() else {
            panic!("unexpected receipt read");
        };
        assert_eq!(id, expected);
        answer
    }

    fn close(&mut self, id: &str) -> Result<CloseAnswer, Unavailable> {
        let Some(Call::Close(expected, answer)) = self.0.take() else {
            panic!("unexpected close");
        };
        assert_eq!(id, expected);
        answer
    }

    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        let Some(Call::Withdraw(revision, answer)) = self.0.take() else {
            panic!("unexpected withdraw");
        };
        assert_eq!(request.assignment_id, "assignment");
        assert_eq!(request.revision, revision.into());
        answer
    }
}

fn settle(
    outer: u64,
    old: u64,
    disposition: Disposition,
    answer: Result<SourceAnswer, Unavailable>,
) -> Call {
    Call::Source(
        outer,
        SourceOperation::SettlePrevious {
            tuple: BatchTuple {
                revision: old.into(),
                position: "pending",
                batch_ref: "A",
            },
            disposition,
        },
        answer,
    )
}

fn probe(answer: Result<SourceAnswer, Unavailable>) -> Call {
    Call::Source(
        CURRENT,
        SourceOperation::Read {
            accepted_position: None,
            discard_batch_ref: None,
        },
        answer,
    )
}

fn nothing() -> SourceAnswer {
    SourceAnswer::Nothing {
        position: None,
        more: false,
    }
}

#[test]
fn previous_waiting_survives_restart_and_settles_only_terminal_evidence() {
    let active = route(CURRENT);
    for (delivery, disposition) in [
        (Delivery::Delivered, Disposition::Accepted),
        (Delivery::Withdrawn, Disposition::Discard),
    ] {
        let mut case = Scenario::new("waiting", previous(None));
        let id = case.batch().batch_id.clone();
        assert_eq!(
            case.read(Some(&active), Ok(read(Delivery::Waiting, START))),
            Next::ReconcileFence
        );
        assert!(matches!(case.work().phase, Phase::Previous { .. }));
        assert_eq!(case.batch().disposition, None);
        assert!(case.batch().acceptance_recorded);
        assert_eq!(
            case.row().debits,
            [Debit {
                batch_id: id,
                accepted_at_ms: START
            }]
        );
        case.restart();
        assert!(previous_source_request(case.row(), &active, &case.progress, START).is_none());
        case.read(Some(&active), Ok(read(Delivery::Waiting, START)));
        let failed = case.call(Some(&active), Call::Withdraw(EARLIER, Err(Unavailable)));
        assert!(failed.transition.backoff);
        assert_eq!(failed.transition.replacement, None);
        case.apply_outcome(failed);
        let withdrew = case.call(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone)));
        assert_eq!(withdrew.transition.next, Next::ReadReceipt);
        assert!(withdrew.transition.backoff);
        case.apply_outcome(withdrew);
        case.now += 5_000;
        case.read(Some(&active), Ok(read(delivery, START)));
        assert_eq!(case.batch().disposition, Some(disposition));
        assert_eq!(case.work().safe_position, None);
        assert_eq!(case.row().debits.len(), 1);
        assert!(eligible_at_ms(&case.row().debits, case.now) > case.now);
        assert_eq!(
            case.run(
                Some(&active),
                settle(CURRENT, EARLIER, disposition, Ok(nothing()))
            ),
            Next::Idle
        );
        assert_eq!(case.work(), &Work::default());
        assert_eq!(case.row().debits.len(), 1);
    }
}

#[test]
fn previous_closed_decision_does_not_replace_withdrawal_after_restart() {
    let active = route(CURRENT);
    let mut case = Scenario::new("closed", previous(None));
    assert_eq!(
        case.read(Some(&active), Ok(ReadAnswer::Unknown)),
        Next::ReconcileFence
    );
    assert_eq!(
        case.close(Some(&active), Ok(CloseAnswer::Unknown)),
        Next::ReconcileFence
    );
    assert_eq!(case.batch().disposition, None);
    case.close(Some(&active), Ok(CloseAnswer::Closed));
    assert_eq!(case.batch().disposition, Some(Disposition::Discard));
    assert!(case.row().debits.is_empty());
    case.run(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone)));
    case.restart();
    assert!(previous_source_request(case.row(), &active, &case.progress, START).is_none());
    assert_eq!(
        case.run(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone))),
        Next::SettlePrevious
    );
    let again = case.call(
        Some(&active),
        settle(CURRENT, EARLIER, Disposition::Discard, Err(Unavailable)),
    );
    assert!(again.transition.backoff);
    case.apply_outcome(again);
    assert_eq!(
        case.run(
            Some(&active),
            settle(CURRENT, EARLIER, Disposition::Discard, Ok(nothing()))
        ),
        Next::Idle
    );
}

#[test]
fn previous_refusal_probes_null_and_exact_repeat_retries_settlement() {
    let active = route(CURRENT);
    let disposition = Disposition::Discard;
    let mut case = Scenario::new("refusal", previous(Some(disposition)));
    let committed = case.row().clone();
    case.run(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone)));
    let mut backoff = Backoff::default();
    for delay in [5_000, 10_000, 20_000] {
        let refused = case.call(
            Some(&active),
            settle(
                CURRENT,
                EARLIER,
                disposition,
                Ok(SourceAnswer::SettlementRefused),
            ),
        );
        assert!(!refused.transition.backoff);
        assert_eq!(refused.transition.replacement, None);
        case.apply_outcome(refused);
        let repeat = case.call(
            Some(&active),
            probe(Ok(changed(Some(EARLIER), "pending", "A"))),
        );
        assert!(repeat.transition.backoff);
        assert_eq!(repeat.transition.report, None);
        assert_eq!(backoff.back_off(case.now), case.now + delay);
        case.apply_outcome(repeat);
        assert_eq!(case.row(), &committed);
        assert_eq!(case.plan(Some(&active)).next, Next::SettlePrevious);
        case.now += delay;
    }
    case.run(
        Some(&active),
        settle(
            CURRENT,
            EARLIER,
            disposition,
            Ok(SourceAnswer::SettlementRefused),
        ),
    );
    assert_eq!(case.run(Some(&active), probe(Ok(nothing()))), Next::Idle);
    assert_eq!(case.work(), &Work::default());
}

#[test]
fn both_previous_requests_refuse_reused_reference_and_accept_replacement() {
    let active = route(CURRENT);
    for use_probe in [false, true] {
        let mut case = Scenario::new("references", previous(Some(Disposition::Discard)));
        let committed = case.row().clone();
        case.run(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone)));
        if use_probe {
            case.run(
                Some(&active),
                settle(
                    CURRENT,
                    EARLIER,
                    Disposition::Discard,
                    Ok(SourceAnswer::SettlementRefused),
                ),
            );
        }
        let request = |answer| {
            if use_probe {
                probe(answer)
            } else {
                settle(CURRENT, EARLIER, Disposition::Discard, answer)
            }
        };
        for answer in [
            SourceAnswer::Batch(batch("pending", "A")),
            changed(Some(EARLIER), "different", "A"),
            changed(Some(8), "pending", "A"),
            changed(None, "pending", "A"),
            SourceAnswer::Nothing {
                position: None,
                more: true,
            },
        ] {
            let refused = case.call(Some(&active), request(Ok(answer)));
            assert!(refused.transition.backoff);
            assert!(matches!(
                refused.transition.report,
                Some(Report::RefusedAnswer(_))
            ));
            case.apply_outcome(refused);
            assert_eq!(case.row(), &committed);
        }
        assert_eq!(
            case.run(Some(&active), request(Ok(SourceAnswer::StaleRevision))),
            Next::RefreshSnapshot
        );
        assert_eq!(case.row(), &committed);
        if use_probe {
            assert_eq!(
                case.run(Some(&active), request(Ok(changed(None, "pending", "B")))),
                Next::Close
            );
            assert!(matches!(case.work().phase, Phase::Closing { .. }));
        } else {
            assert!(matches!(
                case.run(
                    Some(&active),
                    request(Ok(SourceAnswer::Batch(batch("pending", "B"))))
                ),
                Next::ReadIntent(_)
            ));
        }
        assert_eq!(case.batch().batch_ref, "B");
        assert_eq!(case.batch().revision, CURRENT.into());
    }
}

#[test]
fn edit_preserves_old_tuple_and_withdrawal_across_a_second_edit() {
    let mut case = Scenario::new("edits", intent());
    let newer = route(10);
    let newest = route(11);
    let frozen = case.batch().clone();
    case.snapshot(Some(&newer));
    assert!(matches!(case.row().state, RowState::EditFence { .. }));
    assert!(super::super::transitions::current_source_request(case.row(), &newer).is_none());
    case.read(Some(&newer), Ok(read(Delivery::Delivered, START)));
    assert_eq!(case.batch().disposition, Some(Disposition::Accepted));
    assert_eq!(case.row().debits.len(), 1);
    assert_eq!(case.work().safe_position.as_deref(), Some("safe"));
    case.restart();
    assert_eq!(
        case.run(Some(&newer), Call::Withdraw(CURRENT, Ok(WithdrawDone))),
        Next::ReconcileFence
    );
    assert_eq!(case.row().revision, 10.into());
    let committed = case.batch().clone();
    assert_eq!(committed.tuple(), frozen.tuple());
    assert_eq!(committed.time, frozen.time);
    assert_eq!(case.work().safe_position, None);
    case.snapshot(Some(&newest));
    case.run(Some(&newest), Call::Withdraw(10, Ok(WithdrawDone)));
    assert_eq!(case.row().revision, 11.into());
    assert_eq!(case.batch(), &committed);
    assert_eq!(case.row().debits.len(), 1);
    // The first fence already withdrew revision 9 in this process.
    let lost = case.call(
        Some(&newest),
        settle(11, CURRENT, Disposition::Accepted, Err(Unavailable)),
    );
    assert!(lost.transition.backoff);
    case.apply_outcome(lost);
    case.restart();
    assert_eq!(
        case.run(Some(&newest), Call::Withdraw(CURRENT, Ok(WithdrawDone))),
        Next::SettlePrevious
    );
    case.run(
        Some(&newest),
        settle(11, CURRENT, Disposition::Accepted, Ok(nothing())),
    );
    assert_eq!(case.work(), &Work::default());
}

#[test]
fn old_route_cannot_finish_edit_even_after_withdrawal() {
    let mut case = Scenario::new("edit-reappeared", live());
    let old = route(CURRENT);
    let newer = route(10);
    case.snapshot(Some(&newer));
    case.restart();
    case.snapshot(Some(&old));
    let step = case.call(Some(&old), Call::Withdraw(CURRENT, Ok(WithdrawDone)));
    assert_eq!(
        step.transition.report,
        Some(Report::Suspended(Suspension::EditRevisionNotCurrent))
    );
    assert_eq!(case.apply_outcome(step), Next::AwaitSnapshot);
    assert!(matches!(case.row().state, RowState::EditFence { .. }));
    let mut foreign_owner = newer.clone();
    foreign_owner.identity.agent_id = "other".into();
    assert_eq!(
        case.plan(Some(&foreign_owner)).report,
        Some(Report::Suspended(Suspension::IdentityChanged))
    );
    assert_eq!(case.apply(case.plan(Some(&newer))), Next::Draw);
    assert_eq!(case.row().revision, 10.into());
    assert_eq!(case.work(), &Work::default());
}

#[test]
fn absence_finishes_older_withdrawal_before_higher_revision_can_return() {
    let active = route(10);
    let mut case = Scenario::new("absence-return", previous(None));
    case.snapshot(None);
    case.restart();
    assert_eq!(case.snapshot(Some(&active)), (None, false));
    assert!(matches!(case.row().state, RowState::AbsenceFence { .. }));
    case.read(Some(&active), Ok(read(Delivery::Waiting, START)));
    assert_eq!(case.batch().disposition, None);
    case.run(Some(&active), Call::Withdraw(CURRENT, Ok(WithdrawDone)));
    assert!(matches!(case.row().state, RowState::AbsenceFence { .. }));
    assert_eq!(
        case.run(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone))),
        Next::ReadReceipt
    );
    case.read(Some(&active), Ok(read(Delivery::Withdrawn, START)));
    assert_eq!(case.batch().disposition, Some(Disposition::Discard));
    assert_eq!(
        case.apply(case.plan(Some(&active))),
        Next::ReconcileSnapshotRow
    );
    assert!(matches!(case.row().state, RowState::Absent {}));
    assert_eq!(case.row().revision, CURRENT.into());
    assert_eq!(case.row().debits.len(), 1);
    let mut wrong_owner = active.clone();
    wrong_owner.identity.agent_id = "other".into();
    assert_eq!(
        case.snapshot(Some(&wrong_owner)),
        (Some(Report::Suspended(Suspension::IdentityChanged)), false)
    );
    assert!(matches!(case.row().state, RowState::Absent {}));
    assert_eq!(case.snapshot(Some(&active)), (None, true));
    assert_eq!(case.row().revision, 10.into());
    assert_eq!(case.work(), &Work::default());
    assert_eq!(case.row().debits.len(), 1);
}

#[test]
fn a_conflicting_snapshot_leaves_committed_fence_work_ready() {
    let mut other = route(CURRENT + 1);
    other.identity.agent_id = "other".into();
    let older = route(CURRENT - 1);
    for state in [
        RowState::EditFence {
            work: Work::default(),
        },
        RowState::AbsenceFence {
            work: Work::default(),
        },
    ] {
        let mut row = live();
        row.state = state;
        for incoming in [&other, &older] {
            let effect = on_snapshot(Some(&row), Some(incoming), "computer", START);
            assert_eq!(effect.report, None);
            assert_eq!(effect.change, SnapshotChange::Keep);
            assert!(!effect.mark_dirty);
            assert!(matches!(
                next_action(&row, Some(incoming), &Progress::default(), START).next,
                Next::Withdraw { revision, .. } if revision == CURRENT.into()
            ));
        }
        let resumed = on_snapshot(Some(&row), Some(&route(CURRENT + 1)), "computer", START);
        assert_eq!(resumed.report, None);
        assert_eq!(resumed.change, SnapshotChange::Keep);
        assert!(matches!(
            next_action(&row, Some(&route(CURRENT + 1)), &Progress::default(), START).next,
            Next::Withdraw { revision, .. } if revision == CURRENT.into()
        ));
    }
}

#[test]
fn clean_absence_is_pruned_at_snapshot_and_a_foreign_row_is_never_touched() {
    let mut row = live();
    let old_debit = Debit {
        batch_id: "a".repeat(64),
        accepted_at_ms: START - 1,
    };
    let debit = Debit {
        batch_id: "b".repeat(64),
        accepted_at_ms: START,
    };
    row.debits = vec![old_debit, debit.clone()];
    let mut case = Scenario::new("prune", row);
    case.snapshot(None);
    assert_eq!(
        case.run(None, Call::Withdraw(CURRENT, Ok(WithdrawDone))),
        Next::AwaitSnapshot
    );
    case.restart();
    assert_eq!(
        on_snapshot(Some(case.row()), None, "computer", START).change,
        SnapshotChange::Keep
    );
    case.now += DAY - 1;
    case.snapshot(None);
    assert_eq!(case.row().debits, [debit]);
    case.now += 1;
    case.snapshot(None);
    assert_eq!(case.records.row("assignment"), CachedRow::Missing);

    let mut foreign = live();
    foreign.identity.computer_id = "other".into();
    for state in [
        RowState::Live {
            work: Work::default(),
        },
        RowState::EditFence {
            work: Work::default(),
        },
        RowState::AbsenceFence {
            work: Work::default(),
        },
        RowState::Absent {},
    ] {
        foreign.state = state;
        for route in [None, Some(&route(CURRENT))] {
            let step = on_snapshot(Some(&foreign), route, "computer", START + DAY);
            assert_eq!(step.change, SnapshotChange::Keep);
            assert_eq!(
                step.report,
                Some(Report::Suspended(Suspension::ForeignComputer))
            );
        }
    }
}

#[test]
fn reset_of_null_is_noop_but_overrides_ack_and_confirmed_discard() {
    let progress = Progress::default();
    let no_progress = begin_reset(&live(), &progress, START).transition;
    assert!(no_progress.backoff);
    assert_eq!(no_progress.replacement, None);
    assert_eq!(no_progress.report, None);
    for row in [
        {
            let mut row = live();
            row.state.work_mut().unwrap().safe_position = Some("last-delivered".into());
            row
        },
        closed_discard(),
    ] {
        let reset = begin_reset(&row, &progress, START).transition;
        assert_eq!(reset.report, Some(Report::PositionReset));
        assert_eq!(reset.next, Next::Draw);
        assert_eq!(
            reset.replacement.unwrap().state.work(),
            Some(&Work::default())
        );
    }
}

#[test]
fn pending_reset_reloads_and_neither_advances_nor_discards_the_tuple() {
    let active = route(CURRENT);
    for delivery in [ReadAnswer::Closed, read(Delivery::Delivered, START)] {
        let mut case = Scenario::new("reset-restart", intent());
        let reset = begin_reset(case.row(), &case.progress, START);
        assert_eq!(case.apply_outcome(reset), Next::ReadReceipt);
        assert!(case.work().reset_pending);
        assert_eq!(case.work().safe_position.as_deref(), Some("safe"));
        assert!(super::super::transitions::current_source_request(case.row(), &active).is_none());
        case.restart();
        let accepted = matches!(delivery, ReadAnswer::Receipt(_));
        case.read(Some(&active), Ok(delivery));
        assert_eq!(case.work().safe_position.as_deref(), Some("safe"));
        let finish = case.plan(Some(&active));
        assert_eq!(finish.report, Some(Report::PositionReset));
        assert_eq!(case.apply(finish), Next::Draw);
        assert_eq!(case.work(), &Work::default());
        assert_eq!(case.row().debits.len(), usize::from(accepted));
    }
}

#[test]
fn an_edit_with_pending_reset_finishes_without_carrying_a_disposition() {
    let active = route(10);
    let mut case = Scenario::new("edit-reset", intent());
    case.apply_outcome(begin_reset(case.row(), &case.progress, START));
    case.snapshot(Some(&active));
    case.read(Some(&active), Ok(read(Delivery::Delivered, START)));
    assert_eq!(case.batch().disposition, Some(Disposition::Accepted));
    let finish = case.call(Some(&active), Call::Withdraw(CURRENT, Ok(WithdrawDone)));
    assert_eq!(finish.transition.report, Some(Report::PositionReset));
    assert_eq!(case.apply_outcome(finish), Next::Draw);
    assert_eq!(case.row().revision, 10.into());
    assert_eq!(case.work(), &Work::default());
    assert_eq!(case.row().debits.len(), 1);
}

#[test]
fn previous_reset_requires_exact_withdrawal_even_after_a_terminal_receipt() {
    let active = route(CURRENT);
    let mut case = Scenario::new("previous-reset", previous(Some(Disposition::Discard)));
    case.apply_outcome(begin_reset(case.row(), &case.progress, START));
    assert!(case.work().reset_pending);
    case.restart();
    assert!(previous_source_request(case.row(), &active, &case.progress, START).is_none());
    let completed = case.call(Some(&active), Call::Withdraw(EARLIER, Ok(WithdrawDone)));
    assert_eq!(completed.transition.report, Some(Report::PositionReset));
    assert_eq!(case.apply_outcome(completed), Next::Draw);
    assert_eq!(case.work(), &Work::default());
}

#[test]
fn previous_proof_expiry_overrides_reset_and_absence_but_unavailable_does_not() {
    for absence in [false, true] {
        let mut row = previous(Some(Disposition::Discard));
        row.state.work_mut().unwrap().reset_pending = true;
        let mut case = Scenario::new("proof-expiry", row);
        if absence {
            case.snapshot(None);
        }
        case.now = START + 60 * DAY;
        case.restart();
        let committed = case.row().clone();
        let id = case.batch().batch_id.clone();
        let unavailable = case.call(None, Call::Read(id.clone(), Err(Unavailable)));
        assert!(unavailable.transition.backoff);
        assert_eq!(unavailable.transition.report, None);
        case.apply_outcome(unavailable);
        assert_eq!(case.row(), &committed);
        let expired = case.call(None, Call::Read(id, Ok(ReadAnswer::Unknown)));
        assert_eq!(expired.transition.report, Some(Report::ReceiptExpired));
        assert_eq!(
            case.apply_outcome(expired),
            if absence {
                Next::ReconcileFence
            } else {
                Next::Draw
            }
        );
        case.restart();
        assert_eq!(case.work(), &Work::default());
        assert!(case.row().debits.is_empty());
        if absence {
            assert_eq!(
                case.run(None, Call::Withdraw(CURRENT, Ok(WithdrawDone))),
                Next::AwaitSnapshot
            );
            assert!(matches!(case.row().state, RowState::Absent {}));
        } else {
            let active = route(CURRENT);
            let request =
                super::super::transitions::current_source_request(case.row(), &active).unwrap();
            assert_eq!(
                request.operation(),
                SourceOperation::Read {
                    accepted_position: None,
                    discard_batch_ref: None
                }
            );
        }
    }
}

#[test]
fn previous_waiting_at_proof_bound_still_needs_withdrawal_and_terminal_receipt() {
    for absence in [false, true] {
        let mut row = previous(None);
        row.state.work_mut().unwrap().reset_pending = !absence;
        let mut case = Scenario::new("proof-waiting", row);
        if absence {
            case.snapshot(None);
        }
        case.now = START + 60 * DAY;
        case.read(None, Ok(read(Delivery::Waiting, case.now)));
        if absence {
            case.run(None, Call::Withdraw(CURRENT, Ok(WithdrawDone)));
        }
        assert_eq!(
            case.run(None, Call::Withdraw(EARLIER, Ok(WithdrawDone))),
            Next::ReadReceipt
        );
        assert!(matches!(case.work().phase, Phase::Previous { .. }));
        case.read(None, Ok(read(Delivery::Withdrawn, case.now)));
        let finish = case.plan(None);
        assert_eq!(
            finish.report,
            if absence {
                None
            } else {
                Some(Report::PositionReset)
            }
        );
        case.apply(finish);
        assert_eq!(case.row().debits.len(), 1);
        assert_eq!(case.row().debits[0].accepted_at_ms, case.now);
    }
}
