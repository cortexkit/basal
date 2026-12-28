use super::{FinishDecision, FinishOutcome, ReleaseChoice};
use crate::{
    Store,
    restore_at_rest::{
        Inputs,
        binding::{self, Evidence},
        confirm_pending_task,
        interrupted::tests::Fixture,
        pending_tasks, prepare,
        programs::ReleaseResult,
        programs_tests::{
            open, prepare_with_reminders, simulate_release, simulate_release_with,
            snapshot_without_lease,
        },
        released_receipt,
    },
};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "finish-repeat",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const REVIEW_ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OTHER_REVIEW_ID: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const WATERMARK_KEY: &str = "restore.review_watermark";

fn check_repeat(store: &Store, run: &str, decision: FinishDecision<'_>) -> FinishOutcome {
    let before = snapshot_without_lease(store);
    let outcome = store
        .read(|conn| {
            let Evidence::Released(record) = binding::load_binding(conn)? else {
                panic!("expected a persisted release");
            };
            Ok(record.repeat_finish(run, decision))
        })
        .unwrap();
    assert_eq!(snapshot_without_lease(store), before);
    outcome
}

#[test]
fn reviewed_repeat_after_reopen_ignores_findings_and_leaves_cleared_task_unchanged() {
    let mut f = Fixture::new("finish-reviewed-repeat");
    let summary = prepare_with_reminders(f.store(), INPUTS, 8_000, false);
    let watermark = f
        .store()
        .read(|conn| binding::meta(conn, WATERMARK_KEY))
        .unwrap()
        .unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    let choice = ReleaseChoice::SwitchBackOn;
    simulate_release_with(
        &serving,
        ReleaseResult::reviewed(&summary, REVIEW_ID, choice).unwrap(),
    );
    let tasks = serving.read(pending_tasks).unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[1].code(), "restore_reminders_due");
    assert!(
        serving
            .write(|tx| confirm_pending_task(tx, &tasks[1]))
            .unwrap()
    );
    drop(serving);

    let reopened = open(f.root()).unwrap();
    assert_eq!(
        reopened
            .read(|conn| binding::meta(conn, WATERMARK_KEY))
            .unwrap(),
        Some(watermark),
    );
    let receipt = reopened
        .read(|conn| released_receipt(conn, INPUTS.run_id))
        .unwrap();
    assert!(receipt.is_some());

    let reviewed = |review_id, choice| FinishDecision::Reviewed {
        review_id,
        choice,
        findings: &[],
    };
    assert_eq!(
        check_repeat(&reopened, INPUTS.run_id, reviewed(REVIEW_ID, choice)),
        FinishOutcome::Repeat { receipt },
    );
    for (run, decision) in [
        ("different-run", reviewed(REVIEW_ID, choice)),
        (INPUTS.run_id, reviewed(OTHER_REVIEW_ID, choice)),
        (
            INPUTS.run_id,
            reviewed(REVIEW_ID, ReleaseChoice::KeepAllOff),
        ),
        (INPUTS.run_id, FinishDecision::NoReview),
    ] {
        assert_eq!(
            check_repeat(&reopened, run, decision),
            FinishOutcome::Changed,
        );
    }
    let remaining = reopened.read(pending_tasks).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].code(), "restore_automations_paused");
}

#[test]
fn no_review_repeat_after_reopen_has_no_receipt() {
    let mut f = Fixture::new("finish-no-review-repeat");
    assert!(prepare(f.store(), INPUTS).unwrap().held_flow_ids.is_empty());
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    simulate_release(&serving);
    drop(serving);

    let reopened = open(f.root()).unwrap();
    assert_eq!(
        check_repeat(&reopened, INPUTS.run_id, FinishDecision::NoReview),
        FinishOutcome::Repeat { receipt: None },
    );
    assert_eq!(
        check_repeat(&reopened, "different-run", FinishDecision::NoReview),
        FinishOutcome::Changed,
    );
    assert_eq!(
        check_repeat(
            &reopened,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id: REVIEW_ID,
                choice: ReleaseChoice::KeepAllOff,
                findings: &[],
            },
        ),
        FinishOutcome::Changed,
    );
    assert!(reopened.read(pending_tasks).unwrap().is_empty());
}
