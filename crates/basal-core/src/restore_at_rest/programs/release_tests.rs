use super::{
    CoreError, Fixture, INPUTS, Inputs, ProgramExclusions, REVIEW_ID, ReleaseChoice, ReleaseResult,
    Store, add_flow, binding, confirm_pending_task, exec, insert_run, json, manifest, new_program,
    one_shot, open, pending_tasks, prepare, prepare_with_reminders, programs, record,
    release_in_tx, released_receipt, run, simulate_release_with, snapshot_without_lease,
};
use crate::restore_at_rest::{
    programs::{PendingCause, release::PendingTask},
    review::{Evidence, Review},
};

const PAUSED: &str = "restore_automations_paused";
const DUE: &str = "restore_reminders_due";

fn assert_tasks(tasks: &[PendingTask], run: &str, codes: &[&str]) {
    assert!(tasks.iter().all(|task| task.run() == run));
    assert_eq!(
        tasks.iter().map(PendingTask::code).collect::<Vec<_>>(),
        codes
    );
}

#[test]
fn released_tasks_exclude_reminders_that_became_overdue_after_placement() {
    let mut f = Fixture::new("release-upcoming-reminder");
    let due = 22_000;
    let summary = prepare_with_reminders(f.store(), INPUTS, due, false);
    assert_eq!(summary.counts.reminders_upcoming, 1);
    let evidence = summary
        .held_flow_ids
        .iter()
        .cloned()
        .map(|flow| {
            (
                flow,
                Evidence {
                    identity_digest: [0; 32],
                    eligible: true,
                },
            )
        })
        .collect();
    let review = Review::new(&summary, due, &evidence).unwrap();
    let page = review.page(INPUTS.run_id, review.review_id(), 0).unwrap();
    assert_eq!(page["reminders"].as_array().unwrap().len(), 1);
    assert_eq!(page["reminders"][0]["outcome"], "not_started");

    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    let result =
        ReleaseResult::reviewed(&summary, review.review_id(), ReleaseChoice::KeepAllOff).unwrap();
    simulate_release_with(&serving, result);
    let tasks = serving.read(pending_tasks).unwrap();
    assert_tasks(&tasks, INPUTS.run_id, &[PAUSED]);
    assert_eq!(format!("{:?}", tasks[0]), "PendingTask { .. }");
}

#[test]
fn release_save_validates_held_identity_and_result_and_rolls_back_on_failure() {
    let mut f = Fixture::new("release-save-validation");
    f.store()
        .write(|tx| {
            let flow = "operator-paused";
            add_flow(tx, flow, "own", Some("operator:person"), false);
            run(tx, flow, 8_000, &manifest(&one_shot(8_000)), "{}", true);
            Ok(())
        })
        .unwrap();
    let empty = prepare(f.store(), INPUTS).unwrap();
    assert!(empty.held_flow_ids.is_empty());
    assert!(!empty.todo().is_empty(), "the paused flow has a reminder");
    let error = ReleaseResult::reviewed(&empty, REVIEW_ID, ReleaseChoice::KeepAllOff).unwrap_err();
    assert!(error.to_string().contains("requires held flows"), "{error}");
    let before = f.store().read(record).unwrap();
    let error = f
        .store()
        .write(|tx| {
            ProgramExclusions::load(tx)?.unwrap().save_release(
                tx,
                f.store().store_id(),
                ReleaseResult::NoReviewNeeded { pending: vec![] },
            )
        })
        .unwrap_err();
    assert!(
        error.to_string().contains("initialized restore hold"),
        "{error}"
    );
    assert_eq!(f.store().read(record).unwrap(), before);

    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    let before = snapshot_without_lease(&serving);
    let wrong_id = if serving.store_id() == "0123456789abcdef" {
        "fedcba9876543210"
    } else {
        "0123456789abcdef"
    };
    for (store_id, result, message) in [
        (
            wrong_id,
            ReleaseResult::NoReviewNeeded { pending: vec![] },
            "does not match the initialized restore hold",
        ),
        (
            serving.store_id(),
            ReleaseResult::Reviewed {
                review_id: "malformed".into(),
                choice: ReleaseChoice::SwitchBackOn,
                pending: vec![PendingCause::AutomationsPaused],
            },
            "invalid released review id",
        ),
        (
            serving.store_id(),
            ReleaseResult::Reviewed {
                review_id: REVIEW_ID.into(),
                choice: ReleaseChoice::SwitchBackOn,
                pending: vec![PendingCause::RemindersDue, PendingCause::RemindersDue],
            },
            "invalid released pending causes",
        ),
    ] {
        assert_eq!(
            serving
                .write(|tx| ProgramExclusions::load(tx)?
                    .unwrap()
                    .save_release(tx, store_id, result))
                .unwrap_err(),
            CoreError::Corrupt(format!("restore.program_exclusions: {message}"))
        );
        assert_eq!(snapshot_without_lease(&serving), before);
    }

    let failure = CoreError::Store("later work retirement failed".into());
    assert_eq!(
        serving.write(|tx| -> crate::Result<()> {
            release_in_tx(
                tx,
                serving.store_id(),
                ReleaseResult::NoReviewNeeded { pending: vec![] },
            )?;
            Err(failure.clone())
        }),
        Err(failure)
    );
    assert_eq!(snapshot_without_lease(&serving), before);
    serving
        .read(|conn| {
            assert!(matches!(
                binding::load_binding(conn)?,
                binding::Evidence::Held(_)
            ));
            Ok(())
        })
        .unwrap();
    simulate_release_with(&serving, ReleaseResult::NoReviewNeeded { pending: vec![] });
    assert_eq!(
        serving
            .write(|tx| ProgramExclusions::load(tx)?.unwrap().save_release(
                tx,
                serving.store_id(),
                ReleaseResult::NoReviewNeeded { pending: vec![] },
            ))
            .unwrap_err(),
        CoreError::Corrupt(
            "restore.program_exclusions: does not match the initialized restore hold".into()
        )
    );
}

fn assert_confirmation_is_ignored(store: &Store, task: &PendingTask) {
    store
        .write(|tx| {
            let before = binding::meta(tx, programs::KEY)?;
            tx.execute_batch(
                "CREATE TEMP TRIGGER reject_receipt_update BEFORE UPDATE ON meta
                 WHEN NEW.key='restore.program_exclusions'
                 BEGIN SELECT RAISE(ABORT,'unexpected receipt write'); END;",
            )?;
            assert!(!confirm_pending_task(tx, task)?);
            assert_eq!(binding::meta(tx, programs::KEY)?, before);
            tx.execute_batch("DROP TRIGGER reject_receipt_update;")?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn release_task_confirmation_preserves_receipt_and_exclusions_and_ignores_stale_runs() {
    let mut f = Fixture::new("release-task-confirmation");
    f.store()
        .write(|tx| {
            assert!(insert_run(tx, &new_program("copied", 1), None)?);
            tx.execute(
                "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('old',91)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let summary = prepare_with_reminders(f.store(), INPUTS, 8_000, false);
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    exec(
        &serving,
        "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('copied',20000);
         DELETE FROM codemode_runs WHERE run_id='copied';
         DELETE FROM codemode_late_acks;",
    );
    simulate_release_with(
        &serving,
        ReleaseResult::reviewed(&summary, REVIEW_ID, ReleaseChoice::SwitchBackOn).unwrap(),
    );
    let receipt = serving
        .read(|conn| released_receipt(conn, INPUTS.run_id))
        .unwrap();
    assert!(receipt.is_some());
    let before = serving.read(record).unwrap();
    let tasks = serving.read(pending_tasks).unwrap();
    assert_tasks(&tasks, INPUTS.run_id, &[PAUSED, DUE]);
    let due = &tasks[1];

    let failure = CoreError::Store("task confirmation transaction failed".into());
    assert_eq!(
        serving.write(|tx| -> crate::Result<()> {
            assert!(confirm_pending_task(tx, due)?);
            assert_tasks(&pending_tasks(tx)?, INPUTS.run_id, &[PAUSED]);
            Err(failure.clone())
        }),
        Err(failure)
    );
    assert_eq!(serving.read(record).unwrap(), before);
    assert!(serving.write(|tx| confirm_pending_task(tx, due)).unwrap());
    assert_confirmation_is_ignored(&serving, due);
    let after = serving.read(record).unwrap();
    let mut expected = before;
    assert_ne!(after["checksum"], expected["checksum"]);
    expected["checksum"] = after["checksum"].clone();
    expected["disposition"]["result"]["pending"] = json!([PAUSED]);
    assert_eq!(after, expected);

    drop(serving);
    let reopened = open(f.root()).unwrap();
    assert_eq!(reopened.read(record).unwrap(), after);
    assert_eq!(reopened.restored_program_floor().unwrap(), Some(91));
    reopened
        .read(|conn| {
            assert_eq!(released_receipt(conn, INPUTS.run_id)?, receipt);
            assert_tasks(&pending_tasks(conn)?, INPUTS.run_id, &[PAUSED]);
            let copied: String =
                conn.query_row("SELECT run_id FROM restored_programs", [], |row| row.get(0))?;
            assert_eq!(copied, "copied");
            Ok(())
        })
        .unwrap();
    assert!(
        reopened
            .write(|tx| confirm_pending_task(tx, &tasks[0]))
            .unwrap()
    );
    assert!(reopened.read(pending_tasks).unwrap().is_empty());
    assert_eq!(
        reopened
            .read(|conn| released_receipt(conn, INPUTS.run_id))
            .unwrap(),
        receipt
    );

    let second = Inputs {
        run_id: "release-task-second-run",
        ..INPUTS
    };
    let summary = prepare_with_reminders(&reopened, second, 8_000, false);
    assert_confirmation_is_ignored(&reopened, due);
    drop(reopened);
    let serving = open(f.root()).unwrap();
    simulate_release_with(
        &serving,
        ReleaseResult::reviewed(&summary, REVIEW_ID, ReleaseChoice::KeepAllOff).unwrap(),
    );
    assert_confirmation_is_ignored(&serving, due);
    assert_tasks(
        &serving.read(pending_tasks).unwrap(),
        second.run_id,
        &[PAUSED, DUE],
    );
}
