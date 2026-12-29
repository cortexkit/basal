use super::{
    FinishDecision, FinishOutcome, INPUTS, ReleaseChoice, add_flow, current_review, finish,
    finish_unchanged, home_wait::waits, outbox, prepare, restart, seeded, serving,
};
use crate::CoreError;

#[test]
fn failure_deleting_the_hold_marker_rolls_back_the_whole_decision() {
    check_rollback(
        "CREATE TRIGGER finish_fault BEFORE DELETE ON meta
         WHEN OLD.key='restore.at_rest'
          AND EXISTS (SELECT 1 FROM flows WHERE flow_id='timer' AND state='enabled')
          AND EXISTS (SELECT 1 FROM meta WHERE key='restore.event_floor:timer')
          AND EXISTS (SELECT 1 FROM meta WHERE key='restore.home.wait:paused-owner')
          AND NOT EXISTS (SELECT 1 FROM outbox)
         BEGIN SELECT RAISE(ABORT, 'hold marker deletion rejected'); END;",
        "hold marker deletion rejected",
    );
}

#[test]
fn deferred_commit_failure_rolls_back_the_whole_decision() {
    // Both markers must be gone before the trigger leaves a violation that
    // SQLite accepts until COMMIT. The release read does not use this table.
    check_rollback(
        "CREATE TABLE finish_commit_fault (
            missing_key TEXT REFERENCES meta(key) DEFERRABLE INITIALLY DEFERRED
         );
         CREATE TRIGGER finish_fault AFTER DELETE ON meta
         WHEN OLD.key IN ('restore.at_rest','restore.local_initialization')
          AND NOT EXISTS (SELECT 1 FROM meta WHERE key IN ('restore.at_rest','restore.local_initialization'))
           AND EXISTS (SELECT 1 FROM meta WHERE key='restore.home.wait:paused-owner')
         BEGIN INSERT INTO finish_commit_fault VALUES ('absent-test-key'); END;",
        "FOREIGN KEY constraint failed",
    );
}

fn check_rollback(sql: &str, expected_error: &str) {
    let mut f = seeded("finish-write-rollback", true);
    f.store()
        .write(|tx| {
            add_flow(tx, "paused", "own", Some("operator:person"), false);
            tx.execute(
                "UPDATE flows SET owner='paused-owner' WHERE flow_id='paused'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    let store = serving(&mut f);
    let (review, findings) = current_review(&store);
    assert!(review.would_resume().contains("timer"));
    assert!(store.read(restart::enabled).unwrap().is_empty());
    assert_eq!(outbox(&store).len(), 1);
    let decision = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };
    store
        .write(|tx| {
            assert!(tx.pragma_query_value(None, "foreign_keys", |row| row.get::<_, bool>(0))?);
            tx.execute_batch(sql)?;
            Ok(())
        })
        .unwrap();
    let error = finish_unchanged(&store, INPUTS.run_id, decision()).unwrap_err();
    assert!(
        matches!(&error, CoreError::Store(message) if message.contains(expected_error)),
        "{error}"
    );

    // Use the same handle and decision to show that only the injected failure prevented release.
    store
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER finish_fault")?))
        .unwrap();
    assert!(matches!(
        finish(&store, INPUTS.run_id, decision()).unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
    assert!(outbox(&store).is_empty());
    assert!(store.read(restart::enabled).unwrap().contains("timer"));
    assert_eq!(
        store.read(waits).unwrap(),
        [("paused-owner".to_owned(), INPUTS.run_id.to_owned())]
    );
}
