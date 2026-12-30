use std::cell::Cell;

use basal_core::{Durability, Store};
use cortexkit_restore::answer::AnswerResult;
use cortexkit_restore::plan::LostHere;
use serde_json::{Value, json};

use super::super::error::ConsumeError;
use super::super::handoff::verify_handoff;
use super::super::run::check_step;
use super::super::stage::{stage_restore, stage_test_copy};
use super::super::test_support::{
    HandoffFixture, PRIVATE_NOTE, RUN_ID, RunFixture, Tree, converted_store_pair, run_call,
    seed_pending_revocation, sign_plan, snapshot, storage_at, write_store_pair,
};
use super::*;
use crate::restore_lock::RestoreLock;

fn consume_ready(
    lock: RestoreLock,
    expected: Option<&undo_impl::HandoffBinding>,
    durability: Durability,
    apply: impl FnOnce(
        &Store,
        &basal_core::restore_at_rest::undo::UndoEffects,
        basal_core::restore_at_rest::undo::ApplyInputs<'_>,
    ) -> io::Result<basal_core::restore_at_rest::undo::ApplyOutcome>,
    observer: &mut impl disk::Observe,
) -> io::Result<RestoreLock> {
    undo_consume::consume_ready(
        &lock,
        expected,
        durability,
        |store, effects, inputs| apply(store, effects, inputs).map_err(ConsumeError::from),
        observer,
    )
    .map_err(|error| match error {
        ConsumeError::Io(kind) => kind,
        ConsumeError::Store(_) => ErrorKind::InvalidData,
    })?;
    Ok(lock)
}

#[path = "swap_cut_shards.rs"]
mod cut_shards;
use cut_shards::{CutShard, cut_shards, matrix_store_pair};

#[path = "swap_interruption_tests.rs"]
mod interruption_tests;
#[path = "swap_requests_tests.rs"]
mod request_tests;
#[path = "swap_settings_tests.rs"]
mod settings_tests;
#[path = "swap_undo_tests.rs"]
mod undo_tests;

const PRIVATE_FLOW: &str = "Private local automation name";

fn private_dir(path: PathBuf) -> PathBuf {
    subc_os::create_private_directory_exclusive(&path).unwrap();
    path
}

fn inventory(run: &RunFixture) -> PathBuf {
    private_dir(run.root.path().join("private inventory $ # café"))
}

fn fixture() -> HandoffFixture {
    let (main, lease) = converted_store_pair(|_| {});
    fixture_with_pair(&main, &lease)
}

fn fixture_with_pair(main: &[u8], lease: &[u8]) -> HandoffFixture {
    let mut fixture = HandoffFixture::with_files(Phase::Place, false, None, main, lease);
    let run = &mut fixture.run;
    run.data = private_dir(run.root.path().join("custom data parent $ # café"))
        .join("private data $ # café");
    run.reply["step"]["storage"] = storage_at(run.data.join(STORE_FILE));
    private_dir(run.undo.clone());
    fixture
}

fn seed_local(run: &RunFixture) {
    let path = crate::restore_command::test_support::seed_store(&run.data);
    populate_local(run, &path);
}

fn populate_local(run: &RunFixture, path: &Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO flows(flow_id, owner, state, created_at) VALUES (?1, 'local:owner', 'enabled', 1)",
        [PRIVATE_FLOW],
    )
    .unwrap();
    conn.close().unwrap();
    fs::create_dir(run.data.join("private logs")).unwrap();
    fs::write(run.data.join("private logs/run-log"), PRIVATE_NOTE).unwrap();
    fs::write(run.data.join("store.db-shm"), b"").unwrap();
}

fn assert_returned_local(run: &RunFixture) {
    let conn = rusqlite::Connection::open(run.data.join(STORE_FILE)).unwrap();
    assert_eq!(
        conn.query_row("SELECT flow_id FROM flows", [], |r| r.get::<_, String>(0))
            .unwrap(),
        PRIVATE_FLOW
    );
    assert_eq!(
        fs::read(run.data.join("private logs/run-log")).unwrap(),
        PRIVATE_NOTE.as_bytes()
    );
}

fn allow_local_loss(run: &mut RunFixture) {
    let id = format!(
        "{:x}",
        Sha256::digest(format!("basal/restore/automation/v1\0{PRIVATE_FLOW}"))
    );
    run.reply["plan"]["modules"][0]["lost_here"] =
        json!([LostHere::from_all("automations", vec![id], None).unwrap()]);
    sign_plan(&mut run.reply);
}

fn change_installed_store(run: &RunFixture, sql: &str) {
    // Keep the writer open on a separate copy while taking the snapshot.
    // Undo must read the commit in the WAL without changing either file.
    let path = run.root.path().join("replacement-producer.db");
    fs::copy(run.data.join(STORE_FILE), &path).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.execute_batch(sql).unwrap();
    fs::copy(&path, run.data.join(STORE_FILE)).unwrap();
    assert!(fs::copy(path.with_extension("db-wal"), run.data.join("store.db-wal")).unwrap() > 0);
    writer.close().unwrap();
}

async fn lock(run: &RunFixture) -> LockedStep {
    LockedStep::acquire_with(&run.call, async |call| check_step(call, run.reply.clone()))
        .await
        .unwrap()
}

fn assert_locked(run: &RunFixture) {
    assert_eq!(
        RestoreLock::acquire(&run.data).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
}

fn stage_at(run: &RunFixture, folder: &Path) -> StagedRestore {
    let step = check_step(&run.call, run.reply.clone()).unwrap();
    stage_test_copy(verify_handoff(step).unwrap(), 123, folder).unwrap()
}

fn stage(run: &RunFixture, locked: &LockedStep) -> StagedRestore {
    try_stage(run, locked, 123).unwrap()
}

fn try_stage(
    run: &RunFixture,
    locked: &LockedStep,
    now: i64,
) -> Result<StagedRestore, RestoreError> {
    let folder = reserve_stage(locked, &run.call).unwrap();
    let handoff = verify_handoff(locked.checked_step().clone()).unwrap();
    stage_restore(locked, handoff, now, &folder)
}

async fn run_place(
    run: &RunFixture,
    locked: &LockedStep,
    staged: &StagedRestore,
    scratch: &Path,
) -> Result<Counts, RestoreError> {
    place_with(locked, &run.call, staged, scratch, &async |call| {
        check_step(call, run.reply.clone())
    })
    .await
}

fn trees(run: &RunFixture, staged: &StagedRestore) -> [Tree; 4] {
    [
        run.data.as_path(),
        &run.undo,
        &run.handoff,
        staged.scratch_folder(),
    ]
    .map(|path| {
        if path.exists() {
            snapshot(path)
        } else {
            Tree::new()
        }
    })
}

fn assert_refusal(error: RestoreError, expected: RestoreErrorKind) -> Value {
    use RestoreErrorKind::*;

    let (code, cause, sentence) = match expected {
        RunUnknown => (
            "run_unknown",
            false,
            "The restore service did not confirm this step. The original data is unchanged.",
        ),
        SwapRunUnknown => (
            "run_unknown",
            false,
            "The restore step could not be confirmed. Nothing further was moved.",
        ),
        StageFailed => (
            "restore_stage_failed",
            true,
            "Could not prepare the copy. The original data is unchanged.",
        ),
        SwapFailed => (
            "restore_swap_failed",
            true,
            "Could not finish moving the restore data. Run undo; you can repeat undo if needed.",
        ),
        NoRoom => (
            "no_room",
            false,
            "There is not enough space to prepare the copy. The original data is unchanged.",
        ),
        PlanChanged => (
            "plan_changed",
            false,
            "What would be deleted on this computer changed since the plan was confirmed.",
        ),
        HereUnreadable => (
            "here_unreadable",
            false,
            "Automations can't read its data on this computer, so nobody can tell what already ran. Nothing was changed. Stop it with `ck module stop basal`, move its data folder away, then restore again.",
        ),
        Undelivered => (
            "undelivered",
            false,
            "The vault has not confirmed that it removed access to a saved key. No data was replaced.",
        ),
        InUse => (
            "in_use",
            false,
            "The Automations data is in use. The original data is unchanged.",
        ),
        _ => panic!("unexpected refusal category in swap tests"),
    };
    assert_eq!(error.kind(), expected);
    assert_eq!(error.code(), code);
    assert_eq!(error.to_string(), sentence);
    assert_eq!(
        format!("{error:?}"),
        format!("RestoreError({expected:?}, None)")
    );

    let refusal = error.refusal();
    assert_eq!(refusal.result, AnswerResult::Refused);
    let mut printed = Vec::new();
    assert_eq!(refusal.write_to(&mut printed).unwrap(), 1);
    let printed = String::from_utf8(printed).unwrap();
    assert_private_text(&printed);
    let value: Value = serde_json::from_str(&printed).unwrap();
    assert_eq!(value["code"], code);
    assert_eq!(value["sentence"], sentence);
    if cause {
        assert_eq!(value["causes"], json!([{"code": code, "group": "disk"}]));
    } else {
        assert!(value.get("causes").is_none());
    }
    assert!(value.get("undo").is_none());
    value
}

fn assert_private_text(text: &str) {
    for private in [
        RUN_ID,
        PRIVATE_NOTE,
        PRIVATE_FLOW,
        "private-restore-",
        "private-data",
        "private data",
        "private-backup",
        "private-undo",
        "private-device",
        "private-account",
        "secret database error",
    ] {
        assert!(!text.contains(private));
    }
}

#[tokio::test]
async fn fresh_place_switches_only_when_the_plan_names_current_local_losses() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    seed_local(run);
    let scratch = inventory(run);

    let held = lock(run).await;
    let staged = stage(run, &held);
    let before = trees(run, &staged);
    let error = run_place(run, &held, &staged, &scratch).await.unwrap_err();
    let refusal = assert_refusal(error, RestoreErrorKind::PlanChanged);
    assert_eq!(refusal["here_now"][0]["count"], 1);
    assert_eq!(trees(run, &staged), before);
    drop(held);

    allow_local_loss(run);
    let held = lock(run).await;
    let staged = stage(run, &held);
    let before = trees(run, &staged);
    let reads = Cell::new(0);
    let counts = place_with(&held, &run.call, &staged, &scratch, &async |call| {
        assert_locked(run);
        match reads.get() {
            0 => {
                assert_eq!(snapshot(&run.undo), before[1]);
                assert_eq!(snapshot(staged.scratch_folder()), before[3]);
                assert_eq!(snapshot(&run.data), before[0]);
            }
            1 => {
                assert!(run.undo.join(INTENT).is_file());
                assert_eq!(snapshot(&run.undo.join(READY)), before[3]);
                assert_eq!(snapshot(&run.data), before[0]);
                assert!(!run.undo.join(ORIGINAL).exists());
            }
            2 => {
                assert_eq!(snapshot(&run.data), before[3]);
                assert_eq!(snapshot(&run.undo.join(ORIGINAL)), before[0]);
                assert!(!run.undo.join(INSTALLED).exists());
            }
            _ => panic!("unexpected service read"),
        }
        reads.set(reads.get() + 1);
        check_step(call, run.reply.clone())
    })
    .await
    .unwrap();
    assert_eq!(reads.get(), 3);
    assert_eq!(&counts, staged.counts());
    assert_eq!(snapshot(&run.data), before[3]);
    assert_eq!(snapshot(&run.undo.join(ORIGINAL)), before[0]);
    assert_eq!(snapshot(&run.handoff), before[2]);
    assert!(!staged.scratch_folder().exists());
    assert_records(run, &staged, true);
    assert_locked(run);
    drop(held);
    drop(RestoreLock::acquire(&run.data).unwrap());
}

#[tokio::test]
async fn fresh_place_refuses_revocation_queued_after_check() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    seed_local(run);
    allow_local_loss(run);
    let scratch = inventory(run);

    let check_call = run_call(Phase::Check, &run.handoff, &run.undo);
    let mut check_reply = run.reply.clone();
    check_reply["step"]["phase"] = json!(Phase::Check);
    let checked = LockedStep::acquire_with(&check_call, async |call| {
        check_step(call, check_reply.clone())
    })
    .await
    .unwrap();
    let checked_inventory = checked.local_inventory(123, &scratch).unwrap();
    assert_eq!(checked_inventory[0].count, Some(1));
    drop(checked);

    let held = lock(run).await;
    let staged = stage(run, &held);
    seed_pending_revocation(&rusqlite::Connection::open(run.data.join(STORE_FILE)).unwrap());
    let before = trees(run, &staged);
    let error = run_place(run, &held, &staged, &scratch).await.unwrap_err();
    let refusal = assert_refusal(error, RestoreErrorKind::Undelivered);
    assert_eq!(refusal["values"], json!({"module":{"id":"claustrum"}}));
    assert!(refusal.get("here_now").is_none());
    assert_locked(run);
    assert_eq!(trees(run, &staged), before);
}

#[tokio::test]
async fn fresh_place_refuses_confirmed_unreadable_store_before_exchange() {
    for confirmed in [false, true] {
        let mut fixture = fixture();
        let run = &mut fixture.run;
        fs::create_dir(&run.data).unwrap();
        fs::write(run.data.join(STORE_FILE), b"not an SQLite store").unwrap();
        if confirmed {
            run.reply["plan"]["modules"][0]["lost_here"] = json!([LostHere::unreadable_store()]);
            sign_plan(&mut run.reply);
        }
        let held = lock(run).await;
        let before = [&run.data, &run.undo, &run.handoff].map(|path| snapshot(path));
        let error = try_stage(run, &held, 123).unwrap_err();
        let refusal = assert_refusal(error, RestoreErrorKind::HereUnreadable);
        assert!(refusal.get("here_now").is_none());
        assert_locked(run);
        assert_eq!(
            [&run.data, &run.undo, &run.handoff].map(|path| snapshot(path)),
            before
        );
    }
}

#[tokio::test]
async fn fresh_place_records_original_absence_and_refuses_a_second_place() {
    let fixture = fixture();
    let run = &fixture.run;
    let held = lock(run).await;
    let staged = stage(run, &held);
    let before = trees(run, &staged);
    let scratch = inventory(run);
    assert!(!run.data.exists());
    assert_eq!(
        run_place(run, &held, &staged, &scratch).await.unwrap(),
        *staged.counts()
    );
    assert_eq!(snapshot(&run.data), before[3]);
    assert_eq!(snapshot(&run.handoff), before[2]);
    assert!(!staged.scratch_folder().exists());
    assert_records(run, &staged, false);

    let after = trees(run, &staged);
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );
    assert_eq!(trees(run, &staged), after);
}

fn assert_records(run: &RunFixture, staged: &StagedRestore, original_present: bool) {
    let entries = fs::read_dir(&run.undo)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    let expected = [
        Some("intent.json"),
        Some("installed"),
        original_present.then_some("original"),
    ];
    assert_eq!(
        entries,
        expected.into_iter().flatten().map(str::to_owned).collect()
    );
    let bytes = fs::read(run.undo.join(INTENT)).unwrap();
    assert!(bytes.len() <= 16 * 1024);
    assert_private_text(std::str::from_utf8(&bytes).unwrap());
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value,
        json!({
            "version": 1,
            "run": run_identity(staged.verified_handoff().checked_step()),
            "plan_sha256": run.reply["plan_sha256"],
            "confirmed_at_ms": 42,
            "this_computer": false,
            "destination": path_identity(&run.data),
            "undo": path_identity(&run.undo),
            "handoff": path_identity(&run.handoff),
            "document_sha256": run.reply["step"]["document_sha256"],
            "original": if original_present { "database" } else { "absent" },
            "restored_at_ms": staged.summary().restored_at_ms,
            "store_sha256": staged.store_sha256(),
            "writer_lease_sha256": staged.writer_lease_sha256(),
            "counts": staged.counts(),
        })
    );
    let receipt = fs::read_to_string(run.undo.join(INSTALLED)).unwrap();
    assert_private_text(&receipt);
    assert_eq!(
        serde_json::from_str::<Value>(&receipt).unwrap(),
        json!({
            "version": 1,
            "intent_sha256": format!("{:x}", Sha256::digest(bytes)),
        })
    );
    for name in [INTENT, INSTALLED] {
        let file = super::super::stage::open_regular(&run.undo.join(name), false).unwrap();
        assert_eq!(file_location(&file).unwrap().1, 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o600);
        }
        #[cfg(windows)]
        subc_os::windows_acl::verify_owner_only(&file).unwrap();
    }
}

#[tokio::test]
async fn fresh_place_rechecks_before_intent_after_ready_and_before_installed_receipt() {
    for deny_at in 0..3 {
        let mut fixture = fixture();
        let run = &mut fixture.run;
        seed_local(run);
        allow_local_loss(run);
        let held = lock(run).await;
        let staged = stage(run, &held);
        let before = trees(run, &staged);
        let reads = Cell::new(0);
        let refusal = place_with(&held, &run.call, &staged, &inventory(run), &async |call| {
            assert_locked(run);
            let mut reply = run.reply.clone();
            let at = reads.get();
            reads.set(at + 1);
            if at == deny_at {
                // A new, valid plan, not merely a malformed service response.
                reply["plan"]["this_computer"] = json!(true);
                sign_plan(&mut reply);
            }
            check_step(call, reply)
        })
        .await
        .unwrap_err();
        assert_eq!(reads.get(), deny_at + 1);
        assert_refusal(
            refusal,
            if deny_at == 0 {
                RestoreErrorKind::RunUnknown
            } else {
                RestoreErrorKind::SwapRunUnknown
            },
        );
        match deny_at {
            0 => assert_eq!(trees(run, &staged), before),
            1 => {
                assert_eq!(snapshot(&run.data), before[0]);
                assert_eq!(snapshot(&run.undo.join(READY)), before[3]);
                assert_eq!(snapshot(&run.undo).len(), 5);
                assert!(run.undo.join(INTENT).is_file());
                assert!(!staged.scratch_folder().exists());
            }
            2 => {
                assert_eq!(snapshot(&run.data), before[3]);
                assert_eq!(snapshot(&run.undo.join(ORIGINAL)), before[0]);
                assert!(run.undo.join(INTENT).is_file());
                assert!(!run.undo.join(INSTALLED).exists());
            }
            _ => unreachable!(),
        }
        assert_eq!(snapshot(&run.handoff), before[2]);
    }
}

#[tokio::test]
async fn fresh_place_refuses_every_nonempty_undo_and_preserves_safe_stage_leftovers() {
    let fixture = fixture();
    let run = &fixture.run;
    let held = lock(run).await;
    let staged = stage(run, &held);
    let scratch = inventory(run);

    for (name, bytes) in [
        (".intent.json.tmp", b"unfinished proof".as_slice()),
        ("intent.json", b"{\"version\":1,\"run\":\"foreign\"}"),
        ("installed", b"inconsistent receipt"),
        ("unexpected", b"private sentinel"),
    ] {
        let entry = run.undo.join(name);
        fs::write(&entry, bytes).unwrap();
        let before = trees(run, &staged);
        assert_refusal(
            reserve_stage(&held, &run.call).unwrap_err(),
            RestoreErrorKind::SwapRunUnknown,
        );
        assert_refusal(
            run_place(run, &held, &staged, &scratch).await.unwrap_err(),
            RestoreErrorKind::SwapRunUnknown,
        );
        assert_eq!(trees(run, &staged), before);
        fs::remove_file(entry).unwrap();
    }
    fs::remove_dir(&run.undo).unwrap();
    let before = trees(run, &staged);
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::SwapFailed,
    );
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::SwapFailed,
    );
    assert_eq!(trees(run, &staged), before);

    private_dir(run.undo.clone());
    let folder = staged.scratch_folder();
    for name in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        fs::write(folder.join(name), PRIVATE_NOTE).unwrap();
    }
    let extra = folder.join("private unexpected directory");
    fs::create_dir(&extra).unwrap();
    let before = snapshot(folder);
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(snapshot(folder), before);
    fs::remove_dir(extra).unwrap();
    assert_eq!(reserve_stage(&held, &run.call).unwrap(), folder);
    disk::check_private_directory(folder).unwrap();
    assert_eq!(snapshot(folder).len(), 1);
    assert_eq!(snapshot(&run.undo).len(), 1);
}

#[tokio::test]
async fn fresh_place_refuses_invalid_staging_call_and_inventory_without_a_move() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    let held = lock(run).await;
    let contention =
        LockedStep::acquire_with(&run.call, async |call| check_step(call, run.reply.clone()))
            .await
            .err()
            .unwrap();
    assert_refusal(contention, RestoreErrorKind::InUse);

    let scratch = inventory(run);
    let stage_folder = reserve_stage(&held, &run.call).unwrap();
    let outside = stage_at(
        run,
        &private_dir(run.root.path().join("private alternate stage")),
    );
    let before = trees(run, &outside);
    assert_refusal(
        run_place(run, &held, &outside, &scratch).await.unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(trees(run, &outside), before);
    assert_eq!(snapshot(&stage_folder).len(), 1);

    // The alternate handoff contains precisely the same document bytes,
    // including the same run and undo binding, but is a different checked step.
    let original_handoff = run.handoff.clone();
    run.handoff = run.root.path().join("private alternate handoff");
    fs::rename(&original_handoff, &run.handoff).unwrap();
    run.call = run_call(Phase::Place, &run.handoff, &run.undo);
    run.reply["step"]["folder"] = json!(run.handoff);
    let wrong = stage_at(run, &stage_folder);
    fs::rename(&run.handoff, &original_handoff).unwrap();
    run.handoff = original_handoff;
    run.call = run_call(Phase::Place, &run.handoff, &run.undo);
    run.reply["step"]["folder"] = json!(run.handoff);
    let before = trees(run, &wrong);
    assert_refusal(
        run_place(run, &held, &wrong, &scratch).await.unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(trees(run, &wrong), before);

    let staged = stage(run, &held);
    let before = trees(run, &staged);
    for wrong_call in [
        run_call(Phase::Check, &run.handoff, &run.undo),
        Call {
            run: Some("unrelated private run".into()),
            ..run.call.clone()
        },
        run_call(Phase::Place, &run.undo, &run.undo),
    ] {
        assert_refusal(
            reserve_stage(&held, &wrong_call).unwrap_err(),
            RestoreErrorKind::RunUnknown,
        );
        let refusal = place_with(&held, &wrong_call, &staged, &scratch, &async |_| {
            panic!("a mismatched call should not read the service")
        })
        .await
        .unwrap_err();
        assert_refusal(refusal, RestoreErrorKind::RunUnknown);
        assert_eq!(trees(run, &staged), before);
    }
    assert_refusal(
        run_place(run, &held, &staged, &run.undo).await.unwrap_err(),
        RestoreErrorKind::HereUnreadable,
    );
    assert_eq!(trees(run, &staged), before);

    fs::create_dir(&run.data).unwrap();
    fs::write(
        run.data.join("unrecognized private file"),
        b"secret database error",
    )
    .unwrap();
    let before = trees(run, &staged);
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::HereUnreadable,
    );
    assert_eq!(trees(run, &staged), before);
    fs::remove_file(run.data.join("unrecognized private file")).unwrap();
    fs::remove_dir(&run.data).unwrap();

    let alias = run.root.path().join("private hard link");
    fs::hard_link(staged.writer_lease_path(), &alias).unwrap();
    let before = trees(run, &staged);
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(trees(run, &staged), before);
    fs::remove_file(alias).unwrap();

    fs::write(staged.writer_lease_path(), b"modified private lease").unwrap();
    let before = trees(run, &staged);
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(trees(run, &staged), before);
    fs::remove_file(staged.writer_lease_path()).unwrap();
    let before = trees(run, &staged);
    assert_refusal(
        run_place(run, &held, &staged, &scratch).await.unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(trees(run, &staged), before);
}

#[tokio::test]
async fn fresh_place_rejects_a_trailing_separator_change_in_checked_undo_spelling() {
    let fixture = fixture();
    let run = &fixture.run;
    let held = lock(run).await;
    let staged = stage(run, &held);
    let before = trees(run, &staged);
    let mut reply = run.reply.clone();
    let mut spelling = run.undo.as_os_str().to_owned();
    spelling.push(std::path::MAIN_SEPARATOR_STR);
    let spelling = PathBuf::from(spelling);
    assert_eq!(spelling, run.undo);
    assert_ne!(path_identity(&spelling), path_identity(&run.undo));
    reply["step"]["undo"] = json!(spelling);
    let result = place_with(&held, &run.call, &staged, &inventory(run), &async |call| {
        Ok(check_step(call, reply.clone()).unwrap())
    })
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::RunUnknown);
    assert_eq!(trees(run, &staged), before);
}

#[tokio::test]
async fn fresh_place_never_clobbers_an_empty_original_target_after_intent() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    seed_local(run);
    allow_local_loss(run);
    let held = lock(run).await;
    let staged = stage(run, &held);
    let before = trees(run, &staged);
    let reads = Cell::new(0);
    let refusal = place_with(&held, &run.call, &staged, &inventory(run), &async |call| {
        assert_locked(run);
        if reads.get() == 1 {
            // Violate the no-other-writers precondition to exercise a real
            // no-replace failure after intent publication, not a mock rename.
            fs::create_dir(run.undo.join(ORIGINAL)).unwrap();
        }
        reads.set(reads.get() + 1);
        check_step(call, run.reply.clone())
    })
    .await
    .unwrap_err();
    assert_eq!(reads.get(), 2);
    assert_refusal(refusal, RestoreErrorKind::SwapFailed);
    assert_eq!(snapshot(&run.data), before[0]);
    assert_eq!(snapshot(&run.undo.join(READY)), before[3]);
    assert!(run.undo.join(INTENT).is_file());
    assert_eq!(snapshot(&run.undo.join(ORIGINAL)).len(), 1);
    assert!(!run.undo.join(INSTALLED).exists());
}

#[test]
fn rename_primitive_exclusively_moves_whole_directories_and_records() {
    let root = tempfile::tempdir().unwrap();
    let from = private_dir(root.path().join("from $ # café"));
    let other_parent = private_dir(root.path().join("other parent"));
    let to = private_dir(other_parent.join("to $ # café"));
    fs::write(from.join("private file"), PRIVATE_NOTE).unwrap();
    let before = snapshot(&from);
    assert!(disk::move_directory(&from, &to, &mut disk::unobserved).is_err());
    assert_eq!(snapshot(&from), before);
    assert_eq!(snapshot(&to).len(), 1);
    fs::remove_dir(&to).unwrap();
    disk::move_directory(&from, &to, &mut disk::unobserved).unwrap();
    assert!(!from.exists());
    assert_eq!(snapshot(&to), before);

    let temporary =
        write_record_temporary(root.path(), INTENT, b"new proof", &mut disk::unobserved).unwrap();
    let intent = root.path().join(INTENT);
    fs::write(&intent, b"old proof").unwrap();
    assert!(disk::publish(&temporary, &intent, &mut disk::unobserved).is_err());
    assert_eq!(fs::read(&intent).unwrap(), b"old proof");
    assert_eq!(fs::read(&temporary).unwrap(), b"new proof");
    let duplicate =
        write_record_temporary(root.path(), INTENT, b"other bytes", &mut disk::unobserved);
    assert!(duplicate.is_err());
    assert_eq!(fs::read(&temporary).unwrap(), b"new proof");
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn fresh_place_never_follows_a_directory_link_even_with_a_trailing_separator() {
    let fixture = fixture();
    let run = &fixture.run;
    let mut run_reply = run.reply.clone();
    let mut trailing = run.undo.as_os_str().to_owned();
    trailing.push(std::path::MAIN_SEPARATOR_STR);
    run_reply["step"]["undo"] = json!(PathBuf::from(trailing));
    let held =
        LockedStep::acquire_with(&run.call, async |call| check_step(call, run_reply.clone()))
            .await
            .unwrap();

    let untouched = private_dir(run.root.path().join("private real folder"));
    let empty = reserve_stage(&held, &run.call).unwrap();
    fs::remove_dir(&run.undo).unwrap();
    make_directory_link(&untouched, &run.undo);
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::SwapFailed,
    );
    assert_eq!(snapshot(&untouched).len(), 1);
    assert_eq!(snapshot(&empty).len(), 1);
    remove_directory_link(&run.undo);
    private_dir(run.undo.clone());

    let above = untouched.join("private nested");
    fs::create_dir(&above).unwrap();
    fs::write(above.join("private subtree bytes"), PRIVATE_NOTE).unwrap();
    let before = snapshot(&untouched);
    let link = empty.join(STORE_FILE);
    make_directory_link(&untouched, &link);
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    let destination = run.root.path().join("private should stay absent");
    let trailing_link = PathBuf::from(format!(
        "{}{}",
        link.display(),
        std::path::MAIN_SEPARATOR_STR
    ));
    assert!(disk::move_directory(&trailing_link, &destination, &mut disk::unobserved).is_err());
    assert!(!destination.exists());
    assert_eq!(snapshot(&untouched), before);
    remove_directory_link(&link);
}

#[cfg(unix)]
fn make_directory_link(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(unix)]
fn remove_directory_link(link: &Path) {
    fs::remove_file(link).unwrap();
}

#[cfg(windows)]
fn make_directory_link(target: &Path, link: &Path) {
    let output = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(output.status.success());
}

#[cfg(windows)]
fn remove_directory_link(link: &Path) {
    fs::remove_dir(link).unwrap();
}

#[test]
fn fresh_place_disk_refusals_use_only_typed_storage_full_and_fixed_sentences() {
    assert_refusal(
        before_disk(ErrorKind::StorageFull.into()),
        RestoreErrorKind::NoRoom,
    );
    assert_refusal(
        before_disk(io::Error::other("secret database error")),
        RestoreErrorKind::StageFailed,
    );
    assert_refusal(swap_failed(), RestoreErrorKind::SwapFailed);
    assert!(record_bytes(&"x".repeat(16 * 1024)).is_err());
}
