use std::cell::Cell;
use std::fs;
use std::io::ErrorKind;

use basal_core::{Durability, Store};
use cortexkit_restore::run::Phase;
use rusqlite::Connection;
use serde_json::json;

use super::*;
use crate::restore_command::handoff::STORE_FILE;
use crate::restore_command::run::check_step;
use crate::restore_command::test_support::{
    HandoffFixture, RUN_ID, RunFixture, converted_store_pair, seed_pending_revocation, sign_plan,
    snapshot,
};
use crate::restore_lock::RestoreLock;

const NOW: i64 = 123;
const PRIVATE_FLOW: &str = "Private flow identity / not for display";

async fn lock(run: &RunFixture) -> LockedStep {
    LockedStep::acquire_with(&run.call, async |call| check_step(call, run.reply.clone()))
        .await
        .unwrap()
}

fn assert_locked(data: &Path) {
    assert_eq!(
        RestoreLock::acquire(data).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
}

fn assert_inventory(answer: &Answer, count: u64) {
    assert_eq!(answer.here_now.len(), 1);
    let row = &answer.here_now[0];
    assert_eq!(row.what.as_str(), "automations");
    assert_eq!(row.count, Some(count));
    assert_eq!(row.ids.as_ref().unwrap().len(), count as usize);
    assert!(row.names.is_none());
}

fn assert_private(answer: &Answer, root: &Path) {
    let mut output = Vec::new();
    assert_eq!(answer.write_to(&mut output).unwrap(), answer.exit_code());
    let output = String::from_utf8(output).unwrap();
    for private in [
        root.to_str().unwrap(),
        PRIVATE_FLOW,
        RUN_ID,
        "private-backup",
    ] {
        assert!(!output.contains(private));
    }
}

fn seed_wal(data: &Path) {
    let producer = data.with_file_name("producer");
    fs::create_dir(&producer).unwrap();
    let path = producer.join(STORE_FILE);
    drop(Store::open(&path, Durability::default()).unwrap());
    let writer = Connection::open(path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            assert_eq!(row.get::<_, i64>(0)?, 0);
            Ok(())
        })
        .unwrap();
    writer
        .execute(
            "INSERT INTO flows(flow_id, owner, state, created_at) VALUES (?1, 'local:owner', 'enabled', 1)",
            [PRIVATE_FLOW],
        )
        .unwrap();

    // Closing the writer would checkpoint the row, so copy the still-live pair.
    fs::create_dir(data).unwrap();
    for name in [STORE_FILE, "store.db-wal"] {
        assert!(fs::copy(producer.join(name), data.join(name)).unwrap() > 0);
    }
}

#[tokio::test]
async fn here_returns_opaque_inventory_and_cleans_the_wal_scratch() {
    let run = RunFixture::new(Phase::Here);
    seed_wal(&run.data);
    let locked = lock(&run).await;
    let before = snapshot(run.root.path());

    let answer = read_here(&locked, NOW).unwrap();
    assert_eq!(answer.result, AnswerResult::Nothing);
    assert_eq!(answer.code, "nothing");
    assert_inventory(&answer, 1);
    assert_private(&answer, run.root.path());
    assert_locked(&run.data);
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn here_during_plan_refuses_pending_revocation_without_inventory() {
    let run = RunFixture::new(Phase::Here);
    fs::create_dir(&run.data).unwrap();
    let path = run.data.join(STORE_FILE);
    drop(Store::open(&path, Durability::default()).unwrap());
    seed_pending_revocation(&Connection::open(path).unwrap());
    let locked = lock(&run).await;
    let before = snapshot(run.root.path());

    let answer = refusal(read_here(&locked, NOW).unwrap_err());
    assert_eq!(answer.result, AnswerResult::Refused);
    assert_eq!(answer.code, codes::UNDELIVERED);
    assert_eq!(answer.extra["values"], json!({"module":{"id":"claustrum"}}));
    assert!(answer.here_now.is_empty());
    assert_private(&answer, run.root.path());
    assert_eq!(snapshot(run.root.path()), before);
}

fn check_fixture() -> (HandoffFixture, u64) {
    let (store, lease) = converted_store_pair(|_| {});
    let bytes = (store.len() + lease.len()) as u64;
    (
        HandoffFixture::with_files(Phase::Check, false, None, &store, &lease),
        bytes,
    )
}

#[tokio::test]
async fn check_reports_verified_bytes_and_local_inventory_without_staging() {
    let (fixture, expected_bytes) = check_fixture();
    let run = &fixture.run;
    seed_wal(&run.data);
    let locked = lock(run).await;
    let before = snapshot(run.root.path());
    let checked_again = Cell::new(false);
    let read = async |call: &Call| {
        assert_locked(&run.data);
        assert_eq!(snapshot(run.root.path()), before);
        checked_again.set(true);
        check_step(call, run.reply.clone())
    };

    let answer = check(&locked, NOW, locked.recheck_with(&run.call, &read))
        .await
        .unwrap();
    assert!(checked_again.get());
    assert_eq!(answer.result, AnswerResult::WouldPlace);
    assert_eq!(answer.code, "would_place");
    assert_eq!(answer.needs_bytes, Some(expected_bytes));
    assert_inventory(&answer, 1);
    assert!(answer.comes_back.is_empty() && answer.undo.is_none() && answer.todo.is_empty());
    assert_private(&answer, run.root.path());
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn check_refuses_pending_revocation_or_unreadable_local_queue() {
    let (fixture, _) = check_fixture();
    let run = &fixture.run;
    fs::create_dir(&run.data).unwrap();
    let path = run.data.join(STORE_FILE);
    drop(Store::open(&path, Durability::default()).unwrap());
    seed_pending_revocation(&Connection::open(&path).unwrap());

    for code in [codes::UNDELIVERED, codes::HERE_UNREADABLE] {
        if code == codes::HERE_UNREADABLE {
            Connection::open(&path)
                .unwrap()
                .execute_batch("DROP TABLE outbox")
                .unwrap();
        }
        let locked = lock(run).await;
        let before = snapshot(run.root.path());
        let error = check(&locked, NOW, async {
            panic!("a local refusal must stop before service recheck")
        })
        .await
        .unwrap_err();
        let answer = refusal(error);
        assert_eq!(answer.result, AnswerResult::Refused);
        assert_eq!(answer.code, code);
        assert!(answer.here_now.is_empty() && answer.needs_bytes.is_none());
        if code == codes::UNDELIVERED {
            assert_eq!(answer.extra["values"], json!({"module":{"id":"claustrum"}}));
        }
        assert_private(&answer, run.root.path());
        assert_eq!(snapshot(run.root.path()), before);
    }
}

#[tokio::test]
async fn check_refuses_when_the_final_recheck_finds_a_different_plan() {
    let (fixture, _) = check_fixture();
    let run = &fixture.run;
    let locked = lock(run).await;
    let before = snapshot(run.root.path());
    let mut reply = run.reply.clone();
    reply["plan"]["extra_private_step_data"] = json!("different");
    sign_plan(&mut reply);
    let read = async |call: &Call| {
        assert_locked(&run.data);
        check_step(call, reply.clone())
    };

    let error = check(&locked, NOW, locked.recheck_with(&run.call, &read))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::RunUnknown);
    let answer = refusal(error);
    assert_eq!(answer.code, codes::RUN_UNKNOWN);
    assert_eq!(answer.result, AnswerResult::Refused);
    assert!(answer.here_now.is_empty() && answer.needs_bytes.is_none());
    assert_private(&answer, run.root.path());
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn check_refuses_a_verified_handoff_with_an_unreadable_store() {
    let fixture = HandoffFixture::new(Phase::Check);
    let run = &fixture.run;
    let locked = lock(run).await;
    verify_handoff(locked.checked_step().clone()).unwrap();
    let before = snapshot(run.root.path());

    let error = check(&locked, NOW, async {
        panic!("a failed preflight must not reach recheck")
    })
    .await
    .unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::FolderUnreadable);
    assert_private(&refusal(error), run.root.path());
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn unsupported_calls_refuse_without_inspecting_caller_paths() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("private-backup");
    let before = snapshot(root.path());
    let replace = CallKind::TakeOver {
        folder: folder.clone(),
        replace: true,
    };
    let undo = CallKind::Undo {
        folder: folder.clone(),
    };
    let calls = [
        (
            None,
            CallKind::Check {
                folder: folder.clone(),
            },
        ),
        (
            None,
            CallKind::TakeOver {
                folder,
                replace: false,
            },
        ),
        (None, replace.clone()),
        (Some(RUN_ID), replace),
        (None, undo.clone()),
        (Some(RUN_ID), undo),
    ];
    for (run, kind) in calls {
        let call = Call {
            kind,
            run: run.map(str::to_owned),
            json: true,
        };
        let answer = check_or_place(&call).await;
        assert_eq!(answer.result, AnswerResult::Refused);
        assert_eq!(answer.code, codes::RUN_UNKNOWN);
        assert!(!answer.sentence.contains("unchanged"));
        assert!(answer.undo.is_none() && answer.here_now.is_empty());
        assert_private(&answer, root.path());
    }
    assert_eq!(snapshot(root.path()), before);
}

#[test]
fn inventory_scratch_is_unique_private_and_does_not_remove_unknown_entries() {
    let run = RunFixture::new(Phase::Here);
    let root = run.root.path();
    let before = snapshot(root);
    let denied = InventoryScratch::create(&run.data, [root]);
    assert!(matches!(denied, Err(error) if error.kind() == RestoreErrorKind::HereUnreadable));
    assert_eq!(snapshot(root), before);

    let first = InventoryScratch::create(&run.data, []).unwrap();
    let second = InventoryScratch::create(&run.data, []).unwrap();
    let first_path = first.path().to_owned();
    let second_path = second.path().to_owned();
    assert_eq!(first_path.parent(), run.data.parent());
    assert_eq!(second_path.parent(), run.data.parent());
    assert_ne!(first_path, second_path);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&first_path).unwrap().permissions().mode() & 0o077,
            0
        );
    }

    fs::write(first_path.join(STORE_FILE), b"inventory copy").unwrap();
    let unknown = first_path.join("unrecognized");
    fs::create_dir(&unknown).unwrap();
    let in_subdir = unknown.join(STORE_FILE);
    fs::write(&in_subdir, b"do not descend").unwrap();
    drop(first);
    assert!(!first_path.join(STORE_FILE).exists());
    assert_eq!(fs::read(in_subdir).unwrap(), b"do not descend");
    assert!(second_path.is_dir());
    drop(second);
    assert!(!second_path.exists());
}

#[test]
fn placed_answer_counts_surviving_automations_and_uses_summary_todo() {
    let run = RunFixture::new(Phase::Place);
    let mut summary = Summary {
        version: 1,
        run_id: RUN_ID.into(),
        this_computer: false,
        restored_at_ms: NOW,
        read_at_ms: 1,
        replacement_checks_pending: true,
        counts: Counts {
            flows_held: 1,
            flows_still_held: 2,
            flows_already_paused: 3,
            flows_removed: 100,
            ..Counts::default()
        },
        held_flow_ids: vec![PRIVATE_FLOW.into(), "other1".into(), "other2".into()],
        reminders: Vec::new(),
        old_rows_through: Default::default(),
        restored_programs_count: 0,
        restored_programs_digest: String::new(),
    };
    let answer = placed_answer(&run.undo, &summary.counts, &summary);
    answer.validate().unwrap();
    assert_eq!(answer.result, AnswerResult::Placed);
    assert_eq!(answer.undo.as_deref(), Some(run.undo.as_path()));
    assert_eq!(answer.comes_back, [CountRow::new("automations", 6)]);
    assert_eq!(
        serde_json::to_value(&answer.todo).unwrap(),
        json!([
            {"code": "restore_automations_paused", "group": "settings", "values": {"count": 3}}
        ])
    );
    assert!(answer.here_now.is_empty());
    assert!(
        !serde_json::to_string(&answer)
            .unwrap()
            .contains(PRIVATE_FLOW)
    );

    summary.held_flow_ids.clear();
    assert!(
        placed_answer(&run.undo, &Counts::default(), &summary)
            .todo
            .is_empty()
    );
}
