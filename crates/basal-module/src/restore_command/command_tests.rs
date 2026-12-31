use std::cell::Cell;
use std::fs;
use std::io::ErrorKind;

use cortexkit_restore::run::Phase;
use rusqlite::Connection;
use serde_json::{Value, json};

use super::*;
use crate::restore_command::handoff::STORE_FILE;
use crate::restore_command::run::check_step;
use crate::restore_command::test_support::{
    HandoffFixture, RUN_ID, RunFixture, converted_store_pair, seed_pending_revocation, seed_store,
    sign_plan, snapshot,
};
use crate::restore_lock::RestoreLock;

const NOW: i64 = 123;
const PRIVATE_FLOW: &str = "Private flow identity / not for display";
const PRIVATE_UNDO_RECORD: &[u8] = b"private unfinished exchange contents";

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

fn assert_undo_pending(answer: &Answer, root: &Path) {
    assert_eq!(answer.result, AnswerResult::Refused);
    let mut output = Vec::new();
    assert_eq!(answer.write_to(&mut output).unwrap(), 1);
    let wire: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(wire["code"], "restore_undo_pending");
    assert_eq!(
        wire["sentence"],
        "An earlier Undo must finish before another restore can start. Run Undo again."
    );
    assert_eq!(
        wire["causes"],
        json!([{"code":"restore_undo_pending","group":"wait"}])
    );
    for field in ["values", "undo", "path", "started"] {
        assert!(wire.get(field).is_none(), "unexpected {field}");
    }
    assert!(
        !String::from_utf8(output)
            .unwrap()
            .contains(std::str::from_utf8(PRIVATE_UNDO_RECORD).unwrap())
    );
    assert_private(answer, root);
}

async fn run_command(call: &Call, run: &RunFixture) -> Answer {
    check_or_place_with(
        call,
        || run.data.join(STORE_FILE),
        async |call| check_step(call, run.reply.clone()),
    )
    .await
}

async fn assert_blocked_by_undo_names(call: &Call, run: &RunFixture) {
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let pending = lock.pending_path().unwrap();
    let ready = lock.ready_path().unwrap();
    drop(lock);
    for path in [&pending, &ready] {
        fs::write(path, PRIVATE_UNDO_RECORD).unwrap();
        let before = snapshot(run.root.path());
        assert_undo_pending(&run_command(call, run).await, run.root.path());
        assert_eq!(snapshot(run.root.path()), before);
        fs::remove_file(path).unwrap();
    }

    fs::write(&ready, PRIVATE_UNDO_RECORD).unwrap();
    let before = snapshot(run.root.path());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(&ready, fs::Permissions::from_mode(0o000)).unwrap();
        assert_undo_pending(&run_command(call, run).await, run.root.path());
        assert_eq!(
            fs::metadata(&ready).unwrap().permissions().mode() & 0o777,
            0
        );
        fs::set_permissions(&ready, fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;

        let unreadable = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&ready)
            .unwrap();
        assert!(fs::read(&ready).is_err());
        assert_undo_pending(&run_command(call, run).await, run.root.path());
        drop(unreadable);
    }
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn pre_plan_here_refuses_pending_ready_and_unreadable_undo() {
    let run = RunFixture::new(Phase::Here);
    let call = Call::parse(["--here", "--json"]).unwrap();
    assert_eq!(run_command(&call, &run).await.result, AnswerResult::Nothing);
    assert_blocked_by_undo_names(&call, &run).await;
}

#[tokio::test]
async fn service_here_refuses_pending_ready_and_unreadable_undo() {
    let run = RunFixture::new(Phase::Here);
    assert_eq!(
        run_command(&run.call, &run).await.result,
        AnswerResult::Nothing
    );
    assert_blocked_by_undo_names(&run.call, &run).await;
}

#[tokio::test]
async fn check_refuses_pending_ready_and_unreadable_undo_before_reading_the_copy() {
    let fixture = HandoffFixture::new(Phase::Check);
    fs::remove_dir_all(&fixture.store_folder).unwrap();
    let run = &fixture.run;
    assert_blocked_by_undo_names(&run.call, run).await;
}

#[tokio::test]
async fn place_refuses_pending_ready_and_unreadable_undo_without_creating_a_stage() {
    let (store, lease) = converted_store_pair(|_| {});
    let fixture = HandoffFixture::with_files(Phase::Place, false, None, &store, &lease);
    let run = &fixture.run;
    seed_wal(&run.data);
    subc_os::create_private_directory_exclusive(&run.undo).unwrap();
    assert_blocked_by_undo_names(&run.call, run).await;
    assert!(fs::read_dir(&run.undo).unwrap().next().is_none());
}

#[tokio::test]
async fn here_check_and_place_refuse_a_shared_memory_index_without_its_log() {
    let (main, lease) = converted_store_pair(|_| {});
    for phase in [Phase::Here, Phase::Check, Phase::Place] {
        let fixture = HandoffFixture::with_files(phase, false, None, &main, &lease);
        let run = &fixture.run;
        seed_store(&run.data);
        fs::write(run.data.join("store.db-shm"), b"orphaned index").unwrap();
        if phase == Phase::Place {
            subc_os::create_private_directory_exclusive(&run.undo).unwrap();
        }
        let before = snapshot(&run.data);
        let answer = run_command(&run.call, run).await;
        assert_eq!(answer.code, codes::HERE_UNREADABLE, "{phase:?}");
        if phase == Phase::Here {
            let pre_plan = Call::parse(["--here", "--json"]).unwrap();
            assert_eq!(
                run_command(&pre_plan, run).await.code,
                codes::HERE_UNREADABLE
            );
        }
        assert_eq!(snapshot(&run.data), before);
        if phase == Phase::Place {
            assert!(fs::read_dir(&run.undo).unwrap().next().is_none());
        }
    }
}

#[test]
fn here_regression_keeps_full_disk_and_required_wal_copy_bytes() {
    let run = RunFixture::new(Phase::Here);
    seed_wal(&run.data);
    let call = Call::parse(["--here", "--json"]).unwrap();
    let scratch = InventoryScratch::create(&run.data, []).unwrap();
    let bytes = fs::metadata(run.data.join(STORE_FILE)).unwrap().len()
        + fs::metadata(run.data.join("store.db-wal")).unwrap().len();
    let error = super::super::inventory::here_before_plan_with(
        &call,
        NOW,
        scratch.path(),
        || run.data.join(STORE_FILE),
        |_| Err(ErrorKind::StorageFull.into()),
    )
    .unwrap_err();
    let answer = refusal(error);
    assert_eq!(answer.code, "no_room");
    assert_eq!(answer.extra["values"]["needs_bytes"], bytes);
}

#[tokio::test]
async fn place_regression_cleans_only_its_scratch_and_discards_a_refused_stage() {
    use super::super::swap::scratch::prefix;

    let (main, lease) = converted_store_pair(|_| {});
    let fixture = HandoffFixture::with_files(Phase::Place, false, None, &main, &lease);
    let run = &fixture.run;
    subc_os::create_private_directory_exclusive(&run.undo).unwrap();
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let data = lock.canonical_folder();
    let stage_prefix = prefix("restore-stage", data);
    let inventory_prefix = prefix("restore-inventory", data);
    let parent = data.parent().unwrap().to_owned();
    let stage = parent.join(format!("{stage_prefix}{}", "a".repeat(64)));
    let inventory = parent.join(format!("{inventory_prefix}{}", "b".repeat(32)));
    let unsafe_stage = parent.join(format!("{stage_prefix}{}", "c".repeat(64)));
    let other_prefix = prefix("restore-inventory", &parent.join("other"));
    let other = parent.join(format!("{other_prefix}{}", "d".repeat(32)));
    for folder in [&stage, &inventory, &unsafe_stage, &other] {
        subc_os::create_private_directory_exclusive(folder).unwrap();
        fs::write(folder.join(STORE_FILE), b"leftover database").unwrap();
    }
    fs::create_dir(unsafe_stage.join("foreign directory")).unwrap();
    let pending = lock.pending_path().unwrap();
    drop(lock);
    fs::write(&pending, PRIVATE_UNDO_RECORD).unwrap();
    assert_eq!(
        run_command(&run.call, run).await.code,
        "restore_undo_pending"
    );
    assert!(stage.exists() && inventory.exists());
    fs::remove_file(pending).unwrap();

    let reads = Cell::new(0);
    let answer = check_or_place_with(
        &run.call,
        || run.data.join(STORE_FILE),
        async |call| {
            reads.set(reads.get() + 1);
            if reads.get() > 2 {
                return Err(run_unknown());
            }
            check_step(call, run.reply.clone())
        },
    )
    .await;
    assert_eq!(answer.code, "run_unknown");
    assert!(
        reads.get() >= 3,
        "the refusal must follow stage preparation"
    );
    assert!(!stage.exists() && !inventory.exists());
    assert!(unsafe_stage.join(STORE_FILE).exists() && other.join(STORE_FILE).exists());
    let left: Vec<_> = fs::read_dir(parent)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(&stage_prefix)
                .then(|| entry.path())
        })
        .collect();
    assert_eq!(left, [unsafe_stage]);
    assert!(fs::read_dir(&run.undo).unwrap().next().is_none());
    assert!(!run.data.exists());
}

#[tokio::test]
async fn undo_pending_precedes_a_changed_service_step_but_not_lock_contention() {
    let run = RunFixture::new(Phase::Here);
    let lock = RestoreLock::acquire(&run.data).unwrap();
    fs::write(lock.pending_path().unwrap(), PRIVATE_UNDO_RECORD).unwrap();
    let pre_plan = Call::parse(["--here", "--json"]).unwrap();
    for call in [&pre_plan, &run.call] {
        assert_eq!(run_command(call, &run).await.code, codes::IN_USE);
    }
    drop(lock);

    let mut changed = run.reply.clone();
    changed["plan"]["extra_private_step_data"] = json!("different");
    sign_plan(&mut changed);
    let reads = Cell::new(0);
    let answer = check_or_place_with(
        &run.call,
        || run.data.join(STORE_FILE),
        async |call| {
            reads.set(reads.get() + 1);
            let reply = if reads.get() == 1 {
                &run.reply
            } else {
                &changed
            };
            check_step(call, reply.clone())
        },
    )
    .await;
    assert_undo_pending(&answer, run.root.path());
    assert_eq!(reads.get(), 1, "the interlock must precede the second read");
}

#[cfg(unix)]
#[test]
fn an_error_probing_undo_names_refuses_under_the_lock() {
    let root = crate::restore_command::test_support::private_tempdir();
    let parent = root.path().join("parent");
    fs::create_dir(&parent).unwrap();
    let lock = RestoreLock::acquire(&parent.join("data")).unwrap();
    fs::rename(&parent, root.path().join("moved")).unwrap();
    fs::write(&parent, b"not a directory").unwrap();
    let error = crate::restore_command::require_no_undo_handoff(&lock).unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::UndoPending);
    assert_undo_pending(&refusal(error), root.path());
}

fn seed_wal(data: &Path) {
    let producer = data.with_file_name("producer");
    let path = seed_store(&producer);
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
    let path = seed_store(&run.data);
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

    let answer = check(
        &locked,
        NOW,
        locked.recheck_with(&run.call, &read),
        &mut swap::disk::unobserved,
    )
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
    let path = seed_store(&run.data);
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
        let error = check(
            &locked,
            NOW,
            async { panic!("a local refusal must stop before service recheck") },
            &mut swap::disk::unobserved,
        )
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

    let error = check(
        &locked,
        NOW,
        locked.recheck_with(&run.call, &read),
        &mut swap::disk::unobserved,
    )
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

    let error = check(
        &locked,
        NOW,
        async { panic!("a failed preflight must not reach recheck") },
        &mut swap::disk::unobserved,
    )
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
