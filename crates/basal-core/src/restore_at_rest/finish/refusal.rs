use std::{sync::Barrier, thread};

use super::{
    FinishDecision, FinishOutcome, INPUTS, Inputs, REVIEW_ID, ReleaseChoice, Store, binding,
    current_review, finish, finish_unchanged, held_fixture, open, pending_tasks, prepare,
    released_receipt, restart, review, seeded, serving,
};
use crate::{
    CoreError, clock::Clock, replacement::veto_for_run, replacement_decision::ReplacementDecision,
    replacement_stop, restore_at_rest::stopped::RESTORE_HOLD,
};

#[test]
fn pristine_and_wrong_decision_kind_leave_work_unchanged() {
    let mut pristine = seeded("finish-pristine", true);
    let store = serving(&mut pristine);
    assert!(matches!(
        store.read(binding::load_binding).unwrap(),
        binding::Evidence::Pristine
    ));
    assert!(store.read(restart::enabled).unwrap().contains("timer"));
    assert_eq!(
        finish_unchanged(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Changed
    );

    let mut empty = held_fixture("finish-wrong-empty", false);
    let store = serving(&mut empty);
    let (review, findings) = current_review(&store);
    assert!(findings.is_empty());
    assert_eq!(
        finish_unchanged(
            &store,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::KeepAllOff,
                findings: &findings,
            },
        )
        .unwrap(),
        FinishOutcome::Changed
    );

    let mut held = held_fixture("finish-wrong-held", true);
    let store = serving(&mut held);
    assert_eq!(
        finish_unchanged(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Changed
    );
}

#[test]
fn another_run_and_a_superseded_review_leave_the_current_hold_unchanged() {
    let mut f = held_fixture("finish-superseded", true);
    let store = serving(&mut f);
    let (review, findings) = current_review(&store);
    assert!(review.would_resume().contains("timer"));
    let decision = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };
    let next = Inputs {
        run_id: "finish-next",
        ..INPUTS
    };
    assert_eq!(
        finish_unchanged(&store, next.run_id, decision()).unwrap(),
        FinishOutcome::Changed
    );

    let replacement = prepare(&store, next).unwrap();
    assert_eq!(replacement.restored_programs_count, 1);
    drop(store);
    let store = open(f.root()).unwrap();
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    let binding::Evidence::Held(held) = store.read(binding::load_binding).unwrap() else {
        panic!("expected a replacement hold");
    };
    assert_eq!(held.summary, replacement);
    assert_eq!(
        finish_unchanged(&store, INPUTS.run_id, decision()).unwrap(),
        FinishOutcome::Changed
    );
}

#[test]
fn stale_review_id_lost_permission_and_missing_findings_leave_work_unchanged() {
    let mut f = held_fixture("finish-unconfirmed", true);
    let store = serving(&mut f);
    let snapshot = review::read_store(&store).unwrap().unwrap();
    let (review, cleared) = current_review(&store);
    assert!(review.would_resume().contains("timer"));
    assert_ne!(review.review_id(), REVIEW_ID);
    let refused = review::findings_with_permission(&snapshot, |_| review::Permission::Refused);
    let review::Join::Review(refused_review) = snapshot.join(&refused).unwrap() else {
        panic!("expected current review with permission refused");
    };
    assert!(refused_review.would_resume().is_empty());
    assert_ne!(refused_review.review_id(), review.review_id());

    for (review_id, findings, reason) in [
        (REVIEW_ID, cleared.as_slice(), "stale review ID"),
        (review.review_id(), refused.as_slice(), "lost permission"),
        (review.review_id(), &[], "missing findings"),
    ] {
        for choice in [ReleaseChoice::SwitchBackOn, ReleaseChoice::KeepAllOff] {
            let decision = FinishDecision::Reviewed {
                review_id,
                choice,
                findings,
            };
            assert_eq!(
                finish_unchanged(&store, INPUTS.run_id, decision).unwrap(),
                FinishOutcome::Changed,
                "{reason} must block the submitted choice"
            );
        }
    }
}

#[test]
fn uninitialized_hold_fails_without_changes() {
    let f = held_fixture("finish-uninitialized", true);
    let binding::Evidence::Held(held) = f.store().read(binding::load_binding).unwrap() else {
        panic!("expected a prepared hold");
    };
    assert!(matches!(
        held.initialization,
        binding::LocalInitialization::NotInitialized { .. }
    ));
    assert!(matches!(
        finish_unchanged(f.store(), INPUTS.run_id, FinishDecision::NoReview),
        Err(CoreError::Invalid(_))
    ));
}

#[test]
fn mismatched_store_identity_and_lost_restore_pause_fail_without_changes() {
    for sql in [
        "UPDATE meta SET value='different-store' WHERE key='store_id'",
        "UPDATE flows SET disabled_by='operator:person' WHERE flow_id='timer'",
    ] {
        let mut f = held_fixture("finish-corrupt", true);
        let store = serving(&mut f);
        let (review, findings) = current_review(&store);
        assert!(review.would_resume().contains("timer"));
        store
            .write(|tx| {
                assert_eq!(tx.execute(sql, [])?, 1);
                Ok(())
            })
            .unwrap();
        assert!(
            matches!(
                finish_unchanged(
                    &store,
                    INPUTS.run_id,
                    FinishDecision::Reviewed {
                        review_id: review.review_id(),
                        choice: ReleaseChoice::SwitchBackOn,
                        findings: &findings,
                    },
                ),
                Err(CoreError::Corrupt(_))
            ),
            "{sql}"
        );
    }
}

fn add_veto(store: &Store) {
    let decision = ReplacementDecision::from_registration(Some("local"), Some(10))
        .unwrap()
        .unwrap();
    store
        .apply_replacement(Some(&decision), INPUTS.read_at_ms)
        .unwrap();
    assert!(
        store
            .read(|conn| veto_for_run(conn, INPUTS.run_id))
            .unwrap()
    );
}

fn assert_consumed_veto(store: &Store, disabled_by: &str) {
    store.read(|conn| {
        assert!(!veto_for_run(conn, INPUTS.run_id)?);
        assert!(restart::enabled(conn)?.is_empty());
        assert!(replacement_stop::read(conn, "timer")?.unwrap().replacement);
        assert_eq!(conn.query_row(
            "SELECT disabled_by FROM flows WHERE flow_id='timer' AND state='disabled' AND removed=0",
            [], |row| row.get::<_, String>(0),
        )?, disabled_by);
        Ok(())
    }).unwrap();
}

#[test]
fn new_veto_rejects_the_old_review_then_either_fresh_choice_consumes_it() {
    for permission in [review::Permission::Cleared, review::Permission::Refused] {
        for choice in [ReleaseChoice::SwitchBackOn, ReleaseChoice::KeepAllOff] {
            let mut f = held_fixture("finish-reviewed-veto", true);
            let store = serving(&mut f);
            let read = || {
                let snapshot = review::read_store(&store).unwrap().unwrap();
                let findings = review::findings_with_permission(&snapshot, |_| permission);
                let review::Join::Review(review) = snapshot.join(&findings).unwrap() else {
                    panic!("expected a current review");
                };
                (review, findings)
            };
            let (before, findings) = read();
            assert_eq!(
                before.would_resume().contains("timer"),
                permission == review::Permission::Cleared
            );
            add_veto(&store);
            assert_eq!(
                finish_unchanged(
                    &store,
                    INPUTS.run_id,
                    FinishDecision::Reviewed {
                        review_id: before.review_id(),
                        choice,
                        findings: &findings
                    },
                )
                .unwrap(),
                FinishOutcome::Changed
            );

            let (after, findings) = read();
            assert!(after.would_resume().is_empty());
            assert_ne!(before.review_id(), after.review_id());
            assert!(matches!(
                finish(
                    &store,
                    INPUTS.run_id,
                    FinishDecision::Reviewed {
                        review_id: after.review_id(),
                        choice,
                        findings: &findings,
                    }
                )
                .unwrap(),
                FinishOutcome::Recorded { receipt: Some(_) }
            ));
            assert_consumed_veto(&store, RESTORE_HOLD);
        }
    }
}

#[test]
fn empty_hold_records_no_review_and_consumes_veto() {
    let mut f = held_fixture("finish-empty-veto", false);
    let store = serving(&mut f);
    add_veto(&store);
    assert_eq!(
        finish(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    assert_consumed_veto(&store, "operator:person");
}

#[test]
fn concurrent_choices_record_once_and_only_the_matching_decision_repeats() {
    let mut f = held_fixture("finish-concurrent", true);
    let store = &serving(&mut f);
    let (review, findings) = current_review(store);
    assert!(review.would_resume().contains("timer"));
    let review_id = review.review_id();
    let findings = findings.as_slice();
    // Two submissions per choice guarantee an exact repeat regardless of which choice wins.
    let start = &Barrier::new(4);
    let outcomes = thread::scope(|scope| {
        [
            ReleaseChoice::SwitchBackOn,
            ReleaseChoice::KeepAllOff,
            ReleaseChoice::SwitchBackOn,
            ReleaseChoice::KeepAllOff,
        ]
        .map(|choice| {
            scope.spawn(move || {
                let decision = FinishDecision::Reviewed {
                    review_id,
                    choice,
                    findings,
                };
                start.wait();
                (choice, finish(store, INPUTS.run_id, decision).unwrap())
            })
        })
        .map(|thread| thread.join().unwrap())
    });
    let recorded = outcomes
        .iter()
        .filter_map(|(choice, outcome)| match outcome {
            FinishOutcome::Recorded { receipt } => Some((*choice, receipt)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [(winner, receipt)] = recorded.as_slice() else {
        panic!("expected one Recorded, got {}", recorded.len());
    };
    assert!(receipt.is_some());
    assert_eq!(
        &store
            .read(|conn| released_receipt(conn, INPUTS.run_id))
            .unwrap(),
        *receipt
    );
    for (choice, outcome) in &outcomes {
        if matches!(outcome, FinishOutcome::Recorded { .. }) {
            continue;
        }
        if choice == winner {
            assert_eq!(
                outcome,
                &FinishOutcome::Repeat {
                    receipt: (*receipt).clone()
                }
            );
        } else {
            assert_eq!(outcome, &FinishOutcome::Changed);
        }
    }
    assert_eq!(
        store.read(restart::enabled).unwrap().contains("timer"),
        *winner == ReleaseChoice::SwitchBackOn
    );
    let tasks = store.read(pending_tasks).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].code(), "restore_automations_paused");
}
