use std::{path::Path, sync::Arc};

use super::{
    Inputs, Summary, binding,
    binding_tests::placement_identity,
    interrupted::tests::{Fixture, new_program, rich_fixture},
    prepare,
    stopped::{
        RESTORE_HOLD,
        tests::{add_flow, manifest, one_shot, run},
    },
    watermark::capture_end_facts,
};
use crate::{
    CoreError, Durability, NoHooks, RestoreHold, Runtime, Store,
    codemode::store::{self, insert_run},
};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "serving-restore",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

fn open(root: &Path) -> crate::Result<Store> {
    Store::open_serving(root.join("core.db"), Durability::throwaway())
}

fn offline(root: &Path) -> Store {
    Store::open(root.join("core.db"), Durability::throwaway()).unwrap()
}

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn refuse(root: &Path, message: &str) {
    let error = open(root).map(|_| ()).unwrap_err();
    assert!(error.to_string().contains(message), "{error}");
}

fn initialization(store: &Store) -> String {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT value FROM meta WHERE key='restore.local_initialization'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap()
}

fn held(store: &Store, expected: &Summary) {
    assert!(matches!(store.restore_hold(), RestoreHold::Held(summary) if &*summary == expected));
}

#[test]
fn restored_customs_wait_cannot_serve_without_restore_evidence() {
    let mut f = Fixture::new("serving-orphaned-custom-wait");
    exec(
        f.store(),
        "INSERT INTO flows(flow_id,owner,state,disabled_by,created_at)
             VALUES ('automation','agent','disabled','operator:restore',1);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
             VALUES ('automation',1,zeroblob(32),'{}','return 1;','agent','approved',1,'copied');
         INSERT INTO restored_customs(flow_id,version,code_hash,origin)
             VALUES ('automation',1,zeroblob(32),'another_computer');",
    );
    drop(f.take_reopened());
    let error = open(f.root()).map(|_| ()).unwrap_err();
    assert!(
        matches!(error, CoreError::Corrupt(reason) if reason == "missing restore.program_exclusions")
    );
}

#[test]
fn restored_customs_layout_refuses_earlier_private_79_in_every_restore_state() {
    for (prepared, released) in [(false, false), (true, false), (true, true)] {
        let mut f = Fixture::new("serving-old-private-layout");
        if prepared {
            prepare(f.store(), INPUTS).unwrap();
        }
        drop(f.take_reopened());
        let store = open(f.root()).unwrap();
        if released {
            assert!(matches!(
                super::finish(&store, INPUTS.run_id, super::FinishDecision::NoReview).unwrap(),
                super::FinishOutcome::Recorded { receipt: None }
            ));
        }
        // The earlier private migration recorded the same version but did not
        // create the table or either of its triggers.
        exec(&store, "DROP TABLE restored_customs");
        drop(store);

        let expected = "incompatible schema 79: missing restored_customs table, columns or guards";
        refuse(f.root(), expected);
        let error = Store::open(f.root().join("core.db"), Durability::throwaway())
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(error, CoreError::Corrupt(reason) if reason == expected));
    }
}

#[test]
fn an_existing_run_log_refuses_both_attempts_then_a_post_commit_failure_keeps_the_new_id() {
    for this_computer in [true, false] {
        let mut f = Fixture::new("serving-run-log");
        let summary = prepare(
            f.store(),
            Inputs {
                this_computer,
                ..INPUTS
            },
        )
        .unwrap();
        let original_id = f.store().store_id().to_owned();
        let original_record = initialization(f.store());
        let staged_identity = placement_identity(f.store(), INPUTS).unwrap();
        assert!(staged_identity.is_some());
        drop(f.take_reopened());

        let log = f.root().join("run-log");
        std::fs::create_dir(&log).unwrap();
        let segment = log.join("unreadable-segment");
        std::fs::write(&segment, b"old log, not to be read as a segment").unwrap();
        for _ in 0..2 {
            refuse(f.root(), "requires no run log");
            let inspection = offline(f.root());
            assert_eq!(inspection.store_id(), original_id);
            assert_eq!(initialization(&inspection), original_record);
            assert_eq!(
                placement_identity(&inspection, INPUTS).unwrap(),
                staged_identity
            );
            assert_eq!(
                std::fs::read(&segment).unwrap(),
                b"old log, not to be read as a segment"
            );
            assert_eq!(std::fs::read_dir(&log).unwrap().count(), 1);
        }
        std::fs::remove_dir_all(&log).unwrap();

        let blocked_private_dir = f.root().join("private");
        std::fs::write(&blocked_private_dir, b"not a directory").unwrap();
        let first = open(f.root()).unwrap();
        let initialized_id = first.store_id().to_owned();
        assert_ne!(initialized_id, original_id);
        let initialized_record = initialization(&first);
        let record: serde_json::Value = serde_json::from_str(&initialized_record).unwrap();
        assert_eq!(record["state"], "initialized");
        assert_eq!(record["store_id"], initialized_id);
        assert!(record.get("placement_id").is_none());
        assert_eq!(placement_identity(&first, INPUTS).unwrap(), None);
        held(&first, &summary);
        // A later startup step fails after the serving open committed.
        assert!(std::fs::create_dir_all(&blocked_private_dir).is_err());
        drop(first);
        std::fs::remove_file(blocked_private_dir).unwrap();
        let retry = open(f.root()).unwrap();
        assert_eq!(retry.store_id(), initialized_id);
        assert_eq!(initialization(&retry), initialized_record);
        assert_eq!(placement_identity(&retry, INPUTS).unwrap(), None);
        assert!(!log.exists());
        drop(retry);

        // The metadata rule applies again after initialization, even for an
        // entry that is not a run-log directory.
        std::fs::write(&log, b"old log entry").unwrap();
        refuse(f.root(), "requires no run log");
        assert_eq!(initialization(&offline(f.root())), initialized_record);
    }
}

#[test]
fn a_failed_initialization_write_rolls_back_the_new_id() {
    let mut f = Fixture::new("serving-init-rollback");
    prepare(f.store(), INPUTS).unwrap();
    let original_id = f.store().store_id().to_owned();
    let record = initialization(f.store());
    let staged_identity = placement_identity(f.store(), INPUTS).unwrap().unwrap();
    exec(f.store(), "CREATE TRIGGER refuse_initialization BEFORE UPDATE ON meta
        WHEN NEW.key='restore.local_initialization' AND json_extract(NEW.value,'$.state')='initialized'
        BEGIN SELECT RAISE(ABORT,'failed initialization write'); END;");
    drop(f.take_reopened());
    refuse(f.root(), "failed initialization write");
    let inspection = offline(f.root());
    assert_eq!(inspection.store_id(), original_id);
    assert_eq!(initialization(&inspection), record);
    assert_eq!(
        placement_identity(&inspection, INPUTS).unwrap(),
        Some(staged_identity)
    );
    assert!(!f.root().join("run-log").exists());
}

#[test]
fn one_hold_per_handle_across_preparation_reopen_and_supersession() {
    let mut f = Fixture::new("serving-cache");
    let mut ordinary = Fixture::new("serving-cache-control");
    let staged = f.take_reopened();
    assert!(matches!(staged.restore_hold(), RestoreHold::Absent));
    let summary = prepare(&staged, INPUTS).unwrap();
    held(&staged, &summary);
    assert!(matches!(
        Runtime::recover_hosts(staged.clone(), Arc::new(NoHooks), &Default::default()),
        Err(CoreError::Unavailable(_))
    ));
    let original_id = staged.store_id().to_owned();
    drop(staged);
    let reopened = offline(f.root());
    held(&reopened, &summary);
    assert_eq!(reopened.store_id(), original_id);
    drop(reopened);
    let first = open(f.root()).unwrap();
    let first_id = first.store_id().to_owned();
    assert_ne!(first_id, original_id);
    let second = prepare(
        &first,
        Inputs {
            run_id: "second-restore",
            this_computer: true,
            ..INPUTS
        },
    )
    .unwrap();
    held(&first, &second);
    assert_eq!(first.store_id(), first_id);
    drop(first);
    let restart = open(f.root()).unwrap();
    held(&restart, &second);
    assert_ne!(restart.store_id(), first_id);

    let control = ordinary.take_reopened();
    assert!(matches!(control.restore_hold(), RestoreHold::Absent));
    Runtime::recover_hosts(control, Arc::new(NoHooks), &Default::default()).unwrap();
}

#[test]
fn incomplete_and_malformed_evidence_is_never_an_ordinary_open() {
    for (initialize, sql, message) in [
        (
            false,
            "DELETE FROM meta WHERE key='restore.at_rest'",
            "missing restore.at_rest",
        ),
        (
            true,
            "DELETE FROM meta WHERE key='restore.at_rest'",
            "missing restore.at_rest",
        ),
        (
            false,
            "DELETE FROM meta WHERE key='restore.local_initialization'",
            "missing restore.local_initialization",
        ),
        (
            false,
            "UPDATE meta SET value='{' WHERE key='restore.at_rest'",
            "restore.at_rest",
        ),
        (
            false,
            "UPDATE meta SET value=json_set(value,'$.version',2) WHERE key='restore.at_rest'",
            "unknown version",
        ),
        (
            true,
            "UPDATE meta SET value='different' WHERE key='store_id'",
            "does not match the stored store_id",
        ),
    ] {
        let mut f = Fixture::new("serving-binding-evidence");
        prepare(f.store(), INPUTS).unwrap();
        let store = if initialize {
            drop(f.take_reopened());
            Arc::new(open(f.root()).unwrap())
        } else {
            f.take_reopened()
        };
        exec(&store, sql);
        drop(store);
        refuse(f.root(), message);
        let inspection = Arc::new(offline(f.root()));
        assert!(matches!(inspection.restore_hold(), RestoreHold::Invalid(_)));
        assert!(matches!(
            Runtime::recover_hosts(inspection, Arc::new(NoHooks), &Default::default()),
            Err(CoreError::Corrupt(_))
        ));
        assert!(!f.root().join("run-log").exists());
    }
}

#[test]
fn restart_preserves_new_keyed_work_but_refuses_a_lost_exclusion_or_changed_floor() {
    use super::undo::use_mark::read_unused;

    let mut f = rich_fixture("serving-mixed-programs");
    let summary = prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let first = open(f.root()).unwrap();
    let id = first.store_id().to_owned();
    assert_eq!(
        first.read(read_unused).unwrap(),
        Some((INPUTS.run_id.into(), INPUTS.restored_at_ms))
    );
    first
        .write(|tx| {
            assert!(insert_run(tx, &new_program("local-run", 30_000), None)?);
            tx.execute_batch(
                "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published)
               VALUES ('local-carrier','local-key','local-run','{}','agent',0);
             INSERT INTO outbox(at,kind,flow_id,body) VALUES (0,'local-wake','flow','{}');
             INSERT INTO outbox(at,kind,flow_id,body) VALUES (0,'another-local-wake','flow','{}');",
            )?;
            Ok(())
        })
        .unwrap();
    drop(first);

    let restart = open(f.root()).unwrap();
    held(&restart, &summary);
    assert_eq!(restart.read(read_unused).unwrap(), None);
    assert_eq!(restart.store_id(), id);
    assert_eq!(restart.read(store::running_runs).unwrap(), ["local-run"]);
    restart.read(|conn| {
        assert_eq!(conn.query_row("SELECT run_id FROM codemode_tool_calls WHERE carrier='local-carrier' AND call_key='local-key'", [], |row| row.get::<_, String>(0))?, "local-run");
        Ok(())
    }).unwrap();
    exec(
        &restart,
        "DELETE FROM restored_programs WHERE run_id='prog-done'",
    );
    drop(restart);
    refuse(f.root(), "restored_programs does not match");

    let inspection = offline(f.root());
    exec(&inspection, "INSERT INTO restored_programs VALUES('prog-done');
        UPDATE meta SET value=json_set(value,'$.old_rows_through.outbox',json_extract(value,'$.old_rows_through.outbox') + 1)
          WHERE key='restore.at_rest';");
    drop(inspection);
    refuse(f.root(), "does not match restore.at_rest");
}

#[test]
fn first_open_checks_each_source_of_copied_programs() {
    for sql in [
        "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published)
           VALUES ('copied-carrier','copied-key','tool-only','{}','agent',0)",
        "INSERT INTO codemode_scopes(run_id,request) VALUES ('scope-only','{}')",
        "",
    ] {
        let mut f = rich_fixture("serving-copied-program");
        prepare(f.store(), INPUTS).unwrap();
        if sql.is_empty() {
            f.store()
                .write(|tx| {
                    assert!(insert_run(tx, &new_program("run-only", 1), None)?);
                    Ok(())
                })
                .unwrap();
        } else {
            exec(f.store(), sql);
        }
        drop(f.take_reopened());
        refuse(f.root(), "copied program missing from restored_programs");
    }
}

#[test]
fn first_open_checks_copied_positions_even_when_the_binding_matches() {
    for late in [false, true] {
        let mut f = rich_fixture("serving-copied-position");
        let mut summary = prepare(f.store(), INPUTS).unwrap();
        let queue = if late {
            summary.old_rows_through.codemode_late_results -= 1;
            "codemode_late_results"
        } else {
            summary.old_rows_through.outbox -= 1;
            "outbox"
        };
        f.store()
            .write(|tx| {
                let end_facts = capture_end_facts(tx, &summary.held_flow_ids)?;
                binding::save_prepared(tx, &summary, end_facts, None)
            })
            .unwrap();
        drop(f.take_reopened());
        refuse(
            f.root(),
            &format!("{queue}: copied position above restore floor"),
        );
    }
}

#[test]
fn serving_stops_for_live_flows_and_running_restored_programs() {
    for (sql, message) in [
        (
            "UPDATE flows SET state='enabled',disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL WHERE flow_id='ordinary-pause'",
            "an unremoved flow is not disabled",
        ),
        (
            // Manufacture a damaged snapshot that normal program writes cannot produce.
            "DROP TRIGGER codemode_runs_terminal_is_final;
             UPDATE codemode_runs SET status='running',ended_at=NULL,duration_ms=NULL,error_code=NULL,error_message=NULL WHERE run_id='prog-main'",
            "a restored program is still running",
        ),
    ] {
        let mut f = rich_fixture("serving-active-row");
        f.store()
            .write(|tx| {
                add_flow(tx, "ordinary-pause", "own", Some("operator:person"), false);
                Ok(())
            })
            .unwrap();
        prepare(f.store(), INPUTS).unwrap();
        drop(f.take_reopened());
        let store = open(f.root()).unwrap();
        exec(&store, sql);
        drop(store);
        refuse(f.root(), message);
    }

    let mut f = Fixture::new("serving-live-run");
    f.store()
        .write(|tx| {
            add_flow(tx, "held", "own", None, false);
            Ok(())
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    f.store()
        .write(|tx| {
            run(tx, "held", 30_000, &manifest(&one_shot(30_000)), "{}", true);
            Ok(())
        })
        .unwrap();
    drop(f.take_reopened());
    refuse(f.root(), "live flow runs remain");
}

#[test]
fn serving_validates_listed_holds_without_adopting_other_pauses() {
    for (sql, marker_damage, message) in [
        (
            "DELETE FROM flows WHERE flow_id='listed'",
            None,
            "listed flow listed is not paused by restore",
        ),
        (
            "UPDATE flows SET removed=1 WHERE flow_id='listed'",
            None,
            "listed flow listed is not paused by restore",
        ),
        (
            "UPDATE flows SET disabled_by='operator:person' WHERE flow_id='listed'",
            None,
            "listed flow listed is not paused by restore",
        ),
        ("", Some(true), "duplicate restore held flow listed"),
        ("", Some(false), "held flow count does not match"),
    ] {
        let mut f = Fixture::new("serving-hold-list");
        f.store()
            .write(|tx| {
                add_flow(tx, "listed", "own", None, false);
                add_flow(tx, "ordinary", "own", Some("operator:person"), false);
                add_flow(tx, "unlisted", "own", Some(RESTORE_HOLD), false);
                Ok(())
            })
            .unwrap();
        let mut summary = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(summary.held_flow_ids, ["listed"]);
        drop(f.take_reopened());
        let store = open(f.root()).unwrap();
        held(&store, &summary);
        if let Some(duplicate) = marker_damage {
            summary.counts.flows_held += 1;
            if duplicate {
                summary.held_flow_ids.push("listed".into());
            }
            store
                .write(|tx| binding::save_prepared(tx, &summary, Vec::new(), None))
                .unwrap();
        } else {
            exec(&store, sql);
        }
        drop(store);
        refuse(f.root(), message);
    }
}
