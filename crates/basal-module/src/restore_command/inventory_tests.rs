use std::io::{Read, SeekFrom, Write};

use basal_core::Store;
use cortexkit_restore::answer::{MAX_LINE_BYTES, codes, read_lines};
use cortexkit_restore::plan::LostHere;
use rusqlite::ErrorCode;
use serde_json::json;

use super::*;
use crate::restore_command::run::check_step;
use crate::restore_command::swap::disk;
use crate::restore_command::test_support::{
    RUN_ID, RunFixture, run_call, seed_pending_revocation, seed_store, set_layout, sign_plan,
    snapshot,
};

#[path = "inventory/install_settings_tests.rs"]
mod install_settings_tests;

const NOW: i64 = 123;
const PRIVATE_FLOW: &str = "PRIVATE / Raw automation name and path";

async fn lock(run: &RunFixture) -> LockedStep {
    LockedStep::acquire_with(&run.call, async |call| check_step(call, run.reply.clone()))
        .await
        .unwrap()
}

fn scratch(run: &RunFixture) -> tempfile::TempDir {
    tempfile::tempdir_in(run.root.path()).unwrap()
}

fn flow(conn: &Connection, id: &str, owner: Option<&str>) {
    conn.execute(
        "INSERT INTO flows(flow_id, owner, state, created_at) VALUES (?1, ?2, 'enabled', 1)",
        (id, owner),
    )
    .unwrap();
}

fn instance(conn: &Connection, id: &str, expires: i64) {
    flow(conn, id, Some("local:owner"));
    conn.execute(
        "INSERT INTO template_instances(flow_id, params, grant_guards, expires_at)
         VALUES (?1, '{}', '[]', ?2)",
        (id, expires),
    )
    .unwrap();
}

fn opaque_id(flow: &str) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("basal/restore/automation/v1\0{flow}"))
    )
}

fn seed_wal(data: &Path) {
    seed_wal_with(data, |writer| {
        flow(writer, PRIVATE_FLOW, Some("local:owner"))
    });
}

pub(in crate::restore_command) fn seed_wal_with(data: &Path, write: impl FnOnce(&Connection)) {
    let producer = data.with_file_name("producer");
    let path = seed_store(&producer);
    let writer = Connection::open(path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    let (busy, _, _): (i64, i64, i64) = writer
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(busy, 0);
    write(&writer);

    // Take the crash-shaped snapshot before closing its only writer, which
    // would otherwise checkpoint the committed row and remove the WAL.
    fs::create_dir(data).unwrap();
    for file in [STORE_FILE, WAL_FILE] {
        assert!(fs::copy(producer.join(file), data.join(file)).unwrap() > 0);
    }
    fs::write(data.join(SHM_FILE), b"Stale private SHM content").unwrap();
    drop(writer);

    let main = open_immutable(&data.join(STORE_FILE)).unwrap();
    assert_eq!(
        main.query_row("SELECT count(*) FROM flows", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

fn assert_unreadable<T>(result: Result<T, RestoreError>) {
    let Err(error) = result else {
        panic!("expected a here_unreadable refusal");
    };
    assert_eq!(error.kind(), RestoreErrorKind::HereUnreadable);
    assert_eq!(error.code(), codes::HERE_UNREADABLE);
    assert!(error.refusal().here_now.is_empty());
}

#[test]
fn here_before_plan_rejects_runs_and_other_kinds_before_resolving_store() {
    let root = tempfile::tempdir().unwrap();
    let handoff = root.path().join("handoff");
    let undo = root.path().join("undo");
    let refuse = |call: &Call| {
        let error = here_before_plan_with(
            call,
            NOW,
            root.path(),
            || panic!("a rejected call must not resolve the default store"),
            |_| unreachable!(),
        )
        .unwrap_err();
        assert_eq!(error.kind(), RestoreErrorKind::RunUnknown);
    };

    let mut here = run_call(Phase::Here, &handoff, &undo);
    refuse(&here);
    here.run = Some(String::new());
    refuse(&here);
    for phase in [Phase::Check, Phase::Place, Phase::Undo] {
        let mut call = run_call(phase, &handoff, &undo);
        refuse(&call);
        call.run = None;
        refuse(&call);
        if let CallKind::TakeOver { replace, .. } = &mut call.kind {
            *replace = true;
            refuse(&call);
        }
    }
}

#[test]
fn snapshot_checks_the_empty_lock_and_detects_changed_contents() {
    use crate::restore_command::test_support::TreeEntry;

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("basal");
    let lock = Path::new(".basal.restore.lock");
    let guard = RestoreLock::acquire(&data).unwrap();
    let locked = snapshot(root.path());
    assert_eq!(locked[lock], TreeEntry::File(Sha256::digest([]).into()));
    drop(guard);
    assert_eq!(snapshot(root.path()), locked);
    fs::write(root.path().join(lock), b"changed").unwrap();
    let changed = snapshot(root.path());
    assert_ne!(changed, locked);
    assert_eq!(
        changed[lock],
        TreeEntry::File(Sha256::digest(b"changed").into())
    );
}

#[test]
fn here_before_plan_uses_only_the_sibling_data_lock_even_without_data() {
    let root = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let data = root.path().join("basal");
    let call = Call::parse(["--here"]).unwrap();
    let read = || {
        here_before_plan_with(
            &call,
            NOW,
            scratch.path(),
            || data.join(STORE_FILE),
            |_| unreachable!(),
        )
    };

    let before = snapshot(root.path());
    assert!(read().unwrap().is_empty());
    let mut after = snapshot(root.path());
    assert!(after.remove(Path::new(".basal.restore.lock")).is_some());
    assert_eq!(after, before);

    let guard = RestoreLock::acquire(&data).unwrap();
    let before = snapshot(root.path());
    let error = read().unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::InUse);
    assert_eq!(error.code(), codes::IN_USE);
    assert_eq!(snapshot(root.path()), before);
    drop(guard);
}

#[test]
fn here_before_plan_refuses_invalid_paths_and_a_missing_lock_parent() {
    let root = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let call = Call::parse(["--here"]).unwrap();
    let before = snapshot(root.path());
    for path in [
        root.path().join("basal"),
        root.path().join("missing/basal/store.db"),
        root.path().join("basal/../basal/store.db"),
        PathBuf::from("basal/store.db"),
    ] {
        assert_unreadable(here_before_plan_with(
            &call,
            NOW,
            scratch.path(),
            || path,
            |_| unreachable!(),
        ));
        assert_eq!(snapshot(root.path()), before);
    }
}

#[test]
fn here_before_plan_reads_a_wal_only_commit_under_lock_without_mutating_the_store() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("basal");
    seed_wal(&data);
    let inside_data = tempfile::tempdir_in(&data).unwrap();
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let call = Call::parse(["--here", "--json"]).unwrap();
    let before = snapshot(&data);
    assert_unreadable(here_before_plan_with(
        &call,
        NOW,
        inside_data.path(),
        || data.join(STORE_FILE),
        |_| panic!("scratch must not overlap the data folder"),
    ));
    assert_eq!(
        here_before_plan_with(
            &call,
            NOW,
            scratch.path(),
            || data.join(STORE_FILE),
            |_| {
                assert_eq!(
                    RestoreLock::acquire(&data).err().unwrap().kind(),
                    ErrorKind::WouldBlock
                );
                Ok(())
            },
        )
        .unwrap(),
        vec![HereNow::from_all("automations", vec![opaque_id(PRIVATE_FLOW)], None).unwrap()],
    );
    assert_eq!(snapshot(&data), before);
    drop(RestoreLock::acquire(&data).unwrap());
}

#[test]
fn here_before_plan_refuses_a_pending_revocation_committed_only_in_wal() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("basal");
    seed_wal_with(&data, seed_pending_revocation);
    check_pending_revocations(&open_immutable(&data.join(STORE_FILE)).unwrap()).unwrap();
    let before = snapshot(&data);
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let call = Call::parse(["--here", "--json"]).unwrap();
    let error = here_before_plan_with(
        &call,
        NOW,
        scratch.path(),
        || data.join(STORE_FILE),
        |_| {
            assert_eq!(
                RestoreLock::acquire(&data).err().unwrap().kind(),
                ErrorKind::WouldBlock
            );
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.code(), codes::UNDELIVERED);
    assert_eq!(
        error.refusal().extra["values"],
        json!({"module":{"id":"claustrum"}})
    );
    assert_eq!(snapshot(&data), before);
    drop(RestoreLock::acquire(&data).unwrap());
}

#[test]
fn here_before_plan_refuses_an_unreadable_outgoing_queue() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("basal");
    let path = seed_store(&data);
    Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE outbox")
        .unwrap();
    let before = snapshot(&data);
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let call = Call::parse(["--here", "--json"]).unwrap();
    assert_unreadable(here_before_plan_with(
        &call,
        NOW,
        scratch.path(),
        || path,
        |_| Ok(()),
    ));
    assert_eq!(snapshot(&data), before);
}

#[tokio::test]
async fn phases_and_absent_empty_or_incomplete_data() {
    for phase in [Phase::Here, Phase::Check, Phase::Place, Phase::Undo] {
        let run = RunFixture::new(phase);
        let locked = lock(&run).await;
        let path = run.root.path().join("unused-scratch");
        assert!(!path.exists());
        if phase == Phase::Undo {
            let error = locked.local_inventory(NOW, &path).unwrap_err();
            assert_eq!(error.code(), codes::RUN_UNKNOWN);
        } else {
            assert!(locked.local_inventory(NOW, &path).unwrap().is_empty());
        }
        if phase == Phase::Place {
            locked.check_local_loss(NOW, &path).unwrap();
        } else {
            assert_eq!(
                locked.check_local_loss(NOW, &path).unwrap_err().code(),
                codes::RUN_UNKNOWN
            );
        }
        assert!(!run.data.exists());
        assert!(!path.exists());
    }

    let run = RunFixture::new(Phase::Here);
    let locked = lock(&run).await;
    let scratch = scratch(&run);
    fs::create_dir(&run.data).unwrap();
    assert!(
        locked
            .local_inventory(NOW, scratch.path())
            .unwrap()
            .is_empty()
    );
    fs::write(run.data.join("private-remnant"), b"not an empty directory").unwrap();
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
}

#[tokio::test]
async fn placement_refuses_a_store_that_cannot_record_undo() {
    let run = RunFixture::new(Phase::Place);
    fs::create_dir(&run.data).unwrap();
    let path = run.data.join(STORE_FILE);
    // Opening the database creates the tables for settings and inventory,
    // but a crash before runtime startup leaves the run conversion unfinished.
    drop(Store::open(&path, disk::sqlite_durability()).unwrap());
    let locked = lock(&run).await;
    let before = snapshot(&run.data);
    assert_unreadable(locked.check_local_loss(NOW, scratch(&run).path()));
    assert_eq!(snapshot(&run.data), before);
}

#[tokio::test]
async fn placement_checks_the_run_tables_and_phase_in_the_committed_wal() {
    for sql in [
        "UPDATE meta SET value='finish' WHERE key='migration_phase'",
        "DROP TABLE run_history",
        "DROP TABLE live_runs",
    ] {
        let run = RunFixture::new(Phase::Place);
        seed_wal_with(&run.data, |writer| writer.execute_batch(sql).unwrap());
        let locked = lock(&run).await;
        let before = snapshot(&run.data);
        assert_unreadable(locked.check_local_loss(NOW, scratch(&run).path()));
        assert_eq!(snapshot(&run.data), before);
    }
}

#[tokio::test]
async fn immutable_inventory_supports_the_three_local_layouts_and_counts_ongoing_instances() {
    for version in [77, 78, 79] {
        let run = RunFixture::new(Phase::Check);
        let path = seed_store(&run.data);
        let writer = Connection::open(&path).unwrap();
        set_layout(&writer, version);
        instance(
            &writer,
            PRIVATE_FLOW,
            if version == 77 { NOW + 1 } else { i64::MAX },
        );
        instance(&writer, "expired-private-instance", NOW);
        seed_pending_revocation(&writer);
        drop(writer);

        let before = snapshot(&run.data);
        let scratch = scratch(&run);
        let locked = lock(&run).await;
        assert_eq!(
            locked
                .local_inventory(NOW, scratch.path())
                .unwrap_err()
                .code(),
            codes::UNDELIVERED,
            "ledger version {version}"
        );
        assert_eq!(snapshot(&run.data), before);
        drop(locked);

        Connection::open(path)
            .unwrap()
            .execute_batch(
                "UPDATE outbox SET failed_at = 2 WHERE kind = 'secret.revoke_flow_grants'",
            )
            .unwrap();
        let before = snapshot(&run.data);
        let locked = lock(&run).await;
        assert_eq!(
            locked.local_inventory(NOW, scratch.path()).unwrap(),
            vec![HereNow::from_all("automations", vec![opaque_id(PRIVATE_FLOW)], None).unwrap()],
            "ledger version {version}",
        );
        assert_eq!(snapshot(&run.data), before);
        assert!(fs::read_dir(scratch.path()).unwrap().next().is_none());
    }
}

#[tokio::test]
async fn malformed_foreign_unsupported_or_indeterminate_store_never_counts_as_empty() {
    for sql in [
        "UPDATE cortexkit_owner SET module_id = 'foreign'",
        "UPDATE cortexkit_owner SET storage_namespace = 'dry-run'",
        "DELETE FROM cortexkit_owner",
        "DROP TABLE cortexkit_owner",
        "DELETE FROM cortexkit_schema_version WHERE namespace = 'basal_core'",
        "DELETE FROM cortexkit_schema_version WHERE namespace = 'basal_core' AND version > 76",
        "UPDATE cortexkit_schema_version SET version = 80 WHERE namespace = 'basal_core' AND version = 79",
        "UPDATE cortexkit_schema_version SET version = 'unknown' WHERE namespace = 'basal_core' AND version = 79",
        "DROP TABLE cortexkit_schema_needed",
        "DELETE FROM cortexkit_schema_needed",
        "UPDATE cortexkit_schema_needed SET version = 78 WHERE namespace = 'basal_core'",
        "DROP VIEW agent_move_flow_agents",
        "DROP TABLE outbox",
        "ALTER TABLE outbox RENAME COLUMN bus_published_at TO unknown",
        "ALTER TABLE template_instances RENAME COLUMN expires_at TO unknown",
        "INSERT INTO flows(flow_id, state, created_at) VALUES ('missing-owner', 'enabled', 1)",
    ] {
        let run = RunFixture::new(Phase::Place);
        let path = seed_store(&run.data);
        let writer = Connection::open(path).unwrap();
        writer.execute_batch(sql).unwrap();
        drop(writer);
        let before = snapshot(&run.data);
        let scratch = scratch(&run);
        let locked = lock(&run).await;
        assert_unreadable(locked.local_inventory(NOW, scratch.path()));
        assert_eq!(
            locked
                .check_local_loss(NOW, scratch.path())
                .unwrap_err()
                .code(),
            codes::HERE_UNREADABLE,
            "{sql}"
        );
        assert_eq!(snapshot(&run.data), before);
    }
}

#[tokio::test]
async fn typed_database_damage_refuses_even_if_the_plan_confirms_unreadable() {
    let mut run = RunFixture::new(Phase::Place);
    let path = seed_store(&run.data);
    let pristine = fs::read(&path).unwrap();
    let mut broken = pristine;
    // The first page carries sqlite_schema's b-tree header at offset 100.
    broken[100] = 0;
    let locked = lock(&run).await;
    let unused_scratch = scratch(&run);
    for (bytes, expected) in [
        (vec![b'x'; 4096], ErrorCode::NotADatabase),
        (broken, ErrorCode::DatabaseCorrupt),
    ] {
        fs::write(&path, bytes).unwrap();
        let conn = open_immutable(&path).unwrap();
        let error = conn
            .query_row("SELECT count(*) FROM sqlite_schema", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_err();
        assert_eq!(error.sqlite_error_code(), Some(expected));
        drop(conn);

        let before = snapshot(&run.data);
        assert_unreadable(locked.local_install_settings(unused_scratch.path()));
        assert_unreadable(locked.check_local_loss_and_settings(
            NOW,
            unused_scratch.path(),
            &LocalInstallSettings::Absent,
        ));
        assert_unreadable(locked.local_inventory(NOW, unused_scratch.path()));
        assert_unreadable(locked.check_local_loss(NOW, unused_scratch.path()));
        assert_eq!(snapshot(&run.data), before);
    }

    drop(locked);
    run.reply["plan"]["modules"][0]["lost_here"] = json!([LostHere::unreadable_store()]);
    sign_plan(&mut run.reply);
    let locked = lock(&run).await;
    assert_unreadable(locked.check_local_loss(NOW, unused_scratch.path()));

    fs::write(&path, vec![b'x'; 4096]).unwrap();
    fs::write(run.data.join(WAL_FILE), b"Not a WAL but not empty").unwrap();
    let before = snapshot(&run.data);
    assert_unreadable(locked.local_inventory(NOW, scratch(&run).path()));
    assert_eq!(
        locked
            .check_local_loss(NOW, scratch(&run).path())
            .unwrap_err()
            .code(),
        codes::HERE_UNREADABLE
    );
    assert_eq!(snapshot(&run.data), before);
}

#[tokio::test]
async fn wal_only_commit_counts_and_copy_tampering_is_not_permission() {
    let run = RunFixture::new(Phase::Place);
    seed_wal(&run.data);
    let locked = lock(&run).await;
    let before = snapshot(&run.data);

    assert_eq!(
        locked.local_inventory(NOW, scratch(&run).path()).unwrap(),
        vec![HereNow::from_all("automations", vec![opaque_id(PRIVATE_FLOW)], None).unwrap()],
    );
    assert_eq!(
        locked
            .check_local_loss(NOW, scratch(&run).path())
            .unwrap_err()
            .code(),
        codes::PLAN_CHANGED
    );

    for truncate in [true, false] {
        assert_unreadable(local_inventory(
            locked.checked_step(),
            NOW,
            scratch(&run).path(),
            |folder| {
                assert!(!folder.join(SHM_FILE).exists());
                let mut wal = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(folder.join(WAL_FILE))?;
                if truncate {
                    // SQLite can open the pair and see zero automations if the WAL
                    // is silently truncated before SQLite starts its read.
                    wal.set_len(0)?;
                } else {
                    let mut byte = [0];
                    wal.read_exact(&mut byte)?;
                    wal.seek(SeekFrom::Start(0))?;
                    wal.write_all(&[byte[0] ^ 1])?;
                }
                Ok(())
            },
        ));
    }
    assert_eq!(snapshot(&run.data), before);
}

#[tokio::test]
async fn nonempty_wal_with_rollback_main_is_indeterminate() {
    let run = RunFixture::new(Phase::Place);
    seed_wal(&run.data);
    let other = seed_store(&run.root.path().join("rollback-producer"));
    let writer = Connection::open(&other).unwrap();
    writer
        .pragma_update(None, "journal_mode", "DELETE")
        .unwrap();
    check_schema(&writer).unwrap();
    assert!(read_rows(&writer, NOW).unwrap().is_empty());
    assert_eq!(&fs::read(&other).unwrap()[18..20], &[1, 1]);
    fs::copy(other, run.data.join(STORE_FILE)).unwrap();

    let before = snapshot(&run.data);
    let locked = lock(&run).await;
    assert_eq!(
        locked
            .check_local_loss(NOW, scratch(&run).path())
            .unwrap_err()
            .code(),
        codes::HERE_UNREADABLE
    );
    assert_eq!(snapshot(&run.data), before);
}

#[tokio::test]
async fn wal_requires_existing_empty_disjoint_scratch_and_no_rollback_journal() {
    let run = RunFixture::new(Phase::Place);
    seed_wal(&run.data);
    fs::create_dir(&run.handoff).unwrap();
    fs::create_dir(&run.undo).unwrap();
    let locked = lock(&run).await;
    let before = snapshot(&run.data);
    for folder in [&run.data, &run.handoff, &run.undo] {
        let inside = tempfile::tempdir_in(folder).unwrap();
        assert_unreadable(locked.local_inventory(NOW, inside.path()));
        assert_unreadable(locked.local_install_settings(inside.path()));
        assert!(fs::read_dir(inside.path()).unwrap().next().is_none());
    }
    let missing = run.root.path().join("missing-scratch");
    assert_unreadable(locked.local_inventory(NOW, &missing));
    assert!(!missing.exists());
    let scratch = scratch(&run);
    let remnant = scratch.path().join("private-remnant");
    fs::write(&remnant, b"other work").unwrap();
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
    assert_eq!(fs::read(&remnant).unwrap(), b"other work");
    fs::remove_file(remnant).unwrap();
    assert_eq!(snapshot(&run.data), before);

    fs::write(run.data.join(JOURNAL_FILE), b"Nonempty rollback journal").unwrap();
    let before = snapshot(&run.data);
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
    assert_unreadable(locked.local_install_settings(scratch.path()));
    assert_eq!(snapshot(&run.data), before);
    assert!(fs::read_dir(scratch.path()).unwrap().next().is_none());
}

#[tokio::test]
async fn sidecar_links_are_refused_even_when_empty() {
    let run = RunFixture::new(Phase::Here);
    seed_store(&run.data);
    let locked = lock(&run).await;
    let scratch = scratch(&run);
    let target = run.root.path().join("private-target");
    fs::write(&target, b"").unwrap();
    for file in [WAL_FILE, SHM_FILE, JOURNAL_FILE] {
        let sidecar = run.data.join(file);
        fs::hard_link(&target, &sidecar).unwrap();
        assert_unreadable(locked.local_inventory(NOW, scratch.path()));
        fs::remove_file(sidecar).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unix_refuses_symlinked_main_and_dangling_sidecar() {
    use std::os::unix::fs::symlink;

    let run = RunFixture::new(Phase::Here);
    let path = seed_store(&run.data);
    let target = run.root.path().join("private-main");
    fs::rename(&path, &target).unwrap();
    symlink(&target, &path).unwrap();
    let locked = lock(&run).await;
    let scratch = scratch(&run);
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
    fs::remove_file(&path).unwrap();
    fs::rename(target, path).unwrap();

    symlink(run.root.path().join("missing"), run.data.join(WAL_FILE)).unwrap();
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_refuses_a_junction_as_scratch_or_sidecar() {
    use std::process::Command;

    let run = RunFixture::new(Phase::Place);
    seed_wal(&run.data);
    let locked = lock(&run).await;
    let scratch = scratch(&run);
    let junction = run.root.path().join("junction");
    let make_junction = |path: &Path| {
        assert!(
            Command::new("cmd")
                .args(["/C", "mklink", "/J"])
                .arg(path)
                .arg(scratch.path())
                .status()
                .unwrap()
                .success()
        );
    };
    make_junction(&junction);
    assert_unreadable(locked.local_inventory(NOW, &junction));
    fs::remove_dir(&junction).unwrap();

    let wal = run.data.join(WAL_FILE);
    fs::remove_file(&wal).unwrap();
    make_junction(&wal);
    assert_unreadable(locked.local_inventory(NOW, scratch.path()));
    fs::remove_dir(&wal).unwrap();
    assert!(fs::read_dir(scratch.path()).unwrap().next().is_none());
}

#[tokio::test]
async fn large_confirmed_plan_is_rechecked_against_the_fresh_full_id_set() {
    const OLD_NAME: &str = "PRIVATE-OLD-PLAN-NAME";
    let mut run = RunFixture::new(Phase::Place);
    let path = seed_store(&run.data);
    let mut writer = Connection::open(&path).unwrap();
    let tx = writer.transaction().unwrap();
    let mut by_opaque_id = (0..1007)
        .map(|i| {
            let id = format!("private-flow-{i}");
            flow(&tx, &id, Some("local:owner"));
            (opaque_id(&id), id)
        })
        .collect::<Vec<_>>();
    tx.commit().unwrap();
    drop(writer);

    by_opaque_id.sort_unstable();
    let ids = by_opaque_id
        .iter()
        .map(|(opaque, _)| opaque.clone())
        .collect::<Vec<_>>();
    let approved = LostHere::from_all(
        "automations",
        ids.clone(),
        Some(vec![OLD_NAME.into(); ids.len()]),
    )
    .unwrap();
    run.reply["plan"]["modules"][0]["lost_here"] = json!([approved]);
    sign_plan(&mut run.reply);

    let locked = lock(&run).await;
    let scratch = scratch(&run);
    let before = snapshot(&run.data);
    let listed = locked.local_inventory(NOW, scratch.path()).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].count, Some(1007));
    assert_eq!(listed[0].ids.as_deref(), Some(&ids[..200]));
    assert_eq!(
        listed[0].ids_sha256,
        Some(format!(
            "{:x}",
            Sha256::digest(format!("{}\n", ids.join("\n")))
        ))
    );
    assert!(listed[0].names.is_none());
    locked.check_local_loss(NOW, scratch.path()).unwrap();
    assert_eq!(snapshot(&run.data), before);

    // Replace a row outside the visible cut. The count and visible IDs remain
    // identical, so only a new read of the complete set catches the change.
    let removed = &by_opaque_id.last().unwrap().1;
    let added = (0..)
        .map(|i| format!("private-new-flow-{i}"))
        .find(|id| opaque_id(id) > ids[199])
        .unwrap();
    let mut writer = Connection::open(&path).unwrap();
    let tx = writer.transaction().unwrap();
    tx.execute("DELETE FROM flows WHERE flow_id = ?1", [removed])
        .unwrap();
    flow(&tx, &added, Some("local:owner"));
    tx.commit().unwrap();
    drop(writer);

    let before = snapshot(&run.data);
    let error = locked.check_local_loss(NOW, scratch.path()).unwrap_err();
    assert_eq!(error.code(), codes::PLAN_CHANGED);
    let mut line = Vec::new();
    let exit = error.refusal().write_to(&mut line).unwrap();
    assert!(line.len() <= MAX_LINE_BYTES);
    let parsed = read_lines(line.as_slice(), &run.call, exit).unwrap();
    let changed = locked.local_inventory(NOW, scratch.path()).unwrap();
    assert_eq!(parsed.answer.here_now, changed);
    assert_eq!(changed[0].count, listed[0].count);
    assert_eq!(changed[0].ids, listed[0].ids);
    assert_ne!(changed[0].ids_sha256, listed[0].ids_sha256);
    assert!(changed[0].names.is_none());
    assert_eq!(snapshot(&run.data), before);

    let debug = format!("{:?}; {error:?}; {error}", locked.checked_step());
    let wire = String::from_utf8(line).unwrap();
    for private in [
        OLD_NAME,
        RUN_ID,
        removed,
        &added,
        path.to_str().unwrap(),
        listed[0].ids_sha256.as_deref().unwrap(),
    ] {
        assert!(!debug.contains(private));
        assert!(!wire.contains(private));
    }
    assert!(!debug.contains(&ids[0]));
}
