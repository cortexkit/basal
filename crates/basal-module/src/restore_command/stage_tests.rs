use std::ffi::OsString;
use std::sync::Arc;

use basal_core::{NoHooks, RestoreHold};
use cortexkit_restore::answer::{Answer, AnswerResult, codes, read_lines};
use cortexkit_restore::run::restore_document_sha256;
use serde_json::json;

use super::super::handoff::verify_handoff;
use super::super::run::check_step;
use super::super::test_support::{
    HandoffFixture, LEASE_CONTENTS, LEASE_SOURCE, RUN_ID, STORE_CONTENTS, STORE_READ_AT_MS,
    STORE_SOURCE, set_layout, storage_at,
};
use super::stage_test_copy as stage_restore;
use super::*;

const RESTORED_AT_MS: i64 = 123;

fn stage_inner(
    handoff: VerifiedHandoff,
    restored_at_ms: i64,
    scratch: &Path,
    observe: impl FnMut(StageStep) -> Result<(), RestoreError>,
) -> Result<StagedRestore, RestoreError> {
    prepare_stage(
        handoff,
        restored_at_ms,
        scratch,
        PlaceSnapshot::default(),
        observe,
    )
}

fn verify(fixture: &HandoffFixture) -> VerifiedHandoff {
    verify_handoff(check_step(&fixture.run.call, fixture.run.reply.clone()).unwrap()).unwrap()
}

fn scratch_dir(fixture: &HandoffFixture, name: &str) -> PathBuf {
    let path = fixture.run.root.path().join(name);
    fs::create_dir(&path).unwrap();
    path
}

fn fixture_with_db(
    converted: bool,
    this_computer: bool,
    format: Option<u64>,
    edit: impl FnOnce(&mut Connection),
) -> HandoffFixture {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join(STORE_FILE);
    let store = Arc::new(Store::open(&path, disk::sqlite_durability()).unwrap());
    if converted {
        run_cutover::Migration::new(
            store.clone(),
            temporary.path().join("private-fixture-log"),
            Arc::new(NoHooks),
        )
        .run()
        .unwrap();
        assert_eq!(
            run_cutover::phase(&store).unwrap(),
            run_cutover::Phase::Done
        );
    } else {
        assert_ne!(
            run_cutover::phase(&store).unwrap(),
            run_cutover::Phase::Done
        );
    }
    drop(store);

    let mut conn = Connection::open(&path).unwrap();
    edit(&mut conn);
    close_fixture(conn);
    HandoffFixture::with_files(
        Phase::Place,
        this_computer,
        format,
        &fs::read(path).unwrap(),
        &fs::read(temporary.path().join(LEASE_FILE)).unwrap(),
    )
}

fn close_fixture(conn: Connection) {
    let busy: i32 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    conn.close().unwrap();
}

fn ledger(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace=?1",
        [schema::NAMESPACE],
        |r| r.get(0),
    )
    .unwrap()
}

fn roll_back_fixture(conn: &Connection, version: i64) {
    assert_eq!(ledger(conn), 79);
    assert!(matches!(version, 77 | 78));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM restored_programs", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    set_layout(conn, version);
    assert_eq!(ledger(conn), version);
}

fn read_saved(path: &Path) -> Summary {
    // Reopen normally rather than sharing the staging URI code or its reader.
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let row: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='restore.at_rest'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&row).unwrap()
}

fn names(folder: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = fs::read_dir(folder)
        .unwrap()
        .map(|item| item.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn stages_renamed_pair_migrates_v77_and_v78_and_preserves_bound_inputs() {
    for (version, this_computer) in [(77, false), (77, true), (78, false), (78, true)] {
        let fixture = fixture_with_db(true, this_computer, None, |conn| {
            roll_back_fixture(conn, version)
        });
        let source_db = fixture.store_folder.join(STORE_SOURCE);
        let source_lease = fixture.lease_folder.join(LEASE_SOURCE);
        let input_db = fs::read(&source_db).unwrap();
        let input_lease = fs::read(&source_lease).unwrap();
        let work = scratch_dir(&fixture, "private-scratch");
        let verified = verify(&fixture);
        let staged = stage_restore(verified, RESTORED_AT_MS, &work).unwrap();
        assert!(!fixture.run.data.exists());
        assert!(!fixture.run.undo.exists());
        assert_eq!(fs::read(source_db).unwrap(), input_db);
        assert_eq!(fs::read(source_lease).unwrap(), input_lease);
        assert_eq!(staged.scratch_folder(), work);
        assert_eq!(staged.store_path(), work.join(STORE_FILE));
        assert_eq!(staged.writer_lease_path(), work.join(LEASE_FILE));
        assert_eq!(names(&work), [LEASE_FILE, STORE_FILE].map(OsString::from));
        assert_eq!(staged.verified_handoff().checked_step().run_id(), RUN_ID);
        assert_eq!(staged.verified_handoff().store().file_name(), STORE_SOURCE);
        assert_eq!(
            staged.verified_handoff().writer_lease().file_name(),
            LEASE_SOURCE
        );
        let debug = format!("{staged:?}");
        for secret in [
            work.to_str().unwrap(),
            RUN_ID,
            STORE_SOURCE,
            staged.store_sha256(),
        ] {
            assert!(!debug.contains(secret));
        }

        let store_bytes = fs::read(staged.store_path()).unwrap();
        let lease_bytes = fs::read(staged.writer_lease_path()).unwrap();
        assert_ne!(
            lease_bytes, input_lease,
            "the writer open must advance the lease"
        );
        assert_eq!(staged.store_sha256(), restore_document_sha256(&store_bytes));
        assert_eq!(
            staged.writer_lease_sha256(),
            restore_document_sha256(&lease_bytes)
        );

        let fresh = scratch_dir(&fixture, "private-independent-pair");
        let fresh_store = fresh.join(STORE_FILE);
        fs::write(&fresh_store, store_bytes).unwrap();
        fs::write(fresh.join(LEASE_FILE), lease_bytes).unwrap();
        let saved = read_saved(&fresh_store);
        assert_eq!(saved.run_id, RUN_ID);
        assert_eq!(saved.this_computer, this_computer);
        assert_eq!(saved.restored_at_ms, RESTORED_AT_MS);
        assert_eq!(saved.read_at_ms, i64::try_from(STORE_READ_AT_MS).unwrap());
        assert_eq!(saved.counts, *staged.counts());
        let reopened = Store::open(fresh_store, disk::sqlite_durability()).unwrap();
        let RestoreHold::Held(held) = reopened.restore_hold() else {
            panic!("the pair alone must load the restore hold");
        };
        assert_eq!(*held, saved);
        assert_eq!(
            reopened.read(|conn| Ok(ledger(conn))).unwrap(),
            i64::from(schema::program_version())
        );
    }
}

#[test]
fn stages_unowned_copy_using_literal_special_character_paths() {
    let fixture = fixture_with_db(true, false, None, |conn| {
        conn.execute("DELETE FROM cortexkit_owner", []).unwrap();
    });
    let suffix = if cfg!(unix) { " % # ?" } else { " % #" };
    let work = scratch_dir(&fixture, &format!("private-scratch{suffix}"));
    let before = names(fixture.run.root.path());
    let staged = stage_restore(verify(&fixture), RESTORED_AT_MS, &work).unwrap();
    assert_eq!(names(fixture.run.root.path()), before);
    assert_eq!(names(&work), [LEASE_FILE, STORE_FILE].map(OsString::from));
    assert_eq!(read_saved(staged.store_path()).run_id, RUN_ID);
}

#[test]
fn independent_staging_of_identical_input_has_distinct_placement_identity() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    let first = scratch_dir(&fixture, "first-copy");
    let second = scratch_dir(&fixture, "second-copy");
    let first = stage_restore(verify(&fixture), RESTORED_AT_MS, &first).unwrap();
    let second = stage_restore(verify(&fixture), RESTORED_AT_MS, &second).unwrap();
    assert_eq!(first.summary(), second.summary());
    assert_ne!(first.placement_identity(), second.placement_identity());
    for staged in [&first, &second] {
        let conn =
            Connection::open_with_flags(staged.store_path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let saved =
            restore_at_rest::staged_placement_identity(&tx, RUN_ID, RESTORED_AT_MS).unwrap();
        assert_eq!(saved.as_ref(), Some(staged.placement_identity()));
    }
}

#[cfg(windows)]
#[test]
fn stages_with_a_verbatim_windows_drive_path() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    let work = scratch_dir(&fixture, "verbatim % #")
        .canonicalize()
        .unwrap();
    assert!(matches!(
        work.components().next(),
        Some(Component::Prefix(prefix))
            if matches!(prefix.kind(), std::path::Prefix::VerbatimDisk(_))
    ));
    let staged = stage_restore(verify(&fixture), RESTORED_AT_MS, &work).unwrap();
    assert_eq!(read_saved(staged.store_path()).run_id, RUN_ID);
}

fn assert_refusal(error: RestoreError, expected: RestoreErrorKind) {
    assert_eq!(error.kind(), expected);
    assert_eq!(error.needs_bytes(), None);
}

#[test]
fn refuses_check_and_invalid_scratch_before_creating_targets() {
    let check = HandoffFixture::new(Phase::Check);
    let work = scratch_dir(&check, "check-scratch");
    assert_refusal(
        stage_restore(verify(&check), RESTORED_AT_MS, &work).unwrap_err(),
        RestoreErrorKind::RunUnknown,
    );
    assert!(names(&work).is_empty());

    let fixture = HandoffFixture::new(Phase::Place);
    let work = scratch_dir(&fixture, "empty-scratch");
    let file = fixture.run.root.path().join("only-a-file");
    let missing = fixture.run.root.path().join("missing-scratch");
    fs::write(&file, b"keep me").unwrap();
    let root = fixture.run.root.path().display();
    let dot = PathBuf::from(format!("{root}/./empty-scratch"));
    let dotdot = PathBuf::from(format!("{root}/empty-scratch/../empty-scratch"));
    for (time, path) in [
        (-1, work.as_path()),
        (0, file.as_path()),
        (0, missing.as_path()),
        (0, Path::new("relative-scratch")),
        (0, dot.as_path()),
        (0, dotdot.as_path()),
        (0, fixture.run.handoff.as_path()),
        (0, fixture.run.root.path()),
    ] {
        assert_refusal(
            stage_restore(verify(&fixture), time, path).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
    }
    assert!(!missing.exists());
    assert_eq!(fs::read(file).unwrap(), b"keep me");
    assert!(names(&work).is_empty());
    for name in ["unrelated", STORE_FILE, LEASE_FILE] {
        fs::write(work.join(name), b"keep me too").unwrap();
        assert_refusal(
            stage_restore(verify(&fixture), 0, &work).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
        assert_eq!(names(&work), [OsString::from(name)]);
        assert_eq!(fs::read(work.join(name)).unwrap(), b"keep me too");
        fs::remove_file(work.join(name)).unwrap();
    }
}

#[test]
fn refuses_scratch_overlaps_with_each_protected_tree() {
    let fixture = HandoffFixture::new(Phase::Place);
    for folder in [&fixture.run.handoff, &fixture.run.data, &fixture.run.undo] {
        let nested = folder.join("empty-scratch");
        fs::create_dir_all(&nested).unwrap();
        assert_refusal(
            stage_restore(verify(&fixture), 0, &nested).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
        assert!(names(&nested).is_empty());
    }

    let mut fixture = HandoffFixture::new(Phase::Place);
    let scratch = scratch_dir(&fixture, "scratch-ancestor");
    let missing_data = fixture.run.root.path().join("SCRATCH-ANCESTOR/new-data");
    fixture.run.reply["step"]["storage"] = storage_at(missing_data.join(STORE_FILE));
    assert_refusal(
        stage_restore(verify(&fixture), 0, &scratch).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert!(names(&scratch).is_empty());
    assert!(!missing_data.exists());

    let mut fixture = HandoffFixture::new(Phase::Place);
    let scratch = scratch_dir(&fixture, "scratch-ancestor");
    let missing_undo = scratch.join("not-created-undo");
    fixture.run.reply["step"]["undo"] = json!(missing_undo);
    fixture.document["undo"] = json!(missing_undo);
    fixture.write_document();
    assert_refusal(
        stage_restore(verify(&fixture), 0, &scratch).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert!(names(&scratch).is_empty());
    assert!(!missing_undo.exists());
}

#[cfg(unix)]
#[test]
fn refuses_non_utf8_scratch_before_creating_targets() {
    use std::os::unix::ffi::OsStrExt;

    let fixture = HandoffFixture::new(Phase::Place);
    let work = fixture
        .run
        .root
        .path()
        .join(OsStr::from_bytes(b"nonutf-\xff"));
    let created = match fs::create_dir(&work) {
        Ok(()) => true,
        // The macOS file system can reject the name itself. Still test staging.
        #[cfg(target_os = "macos")]
        Err(error) if error.raw_os_error() == Some(libc::EILSEQ) => false,
        Err(error) => panic!("cannot prepare scratch directory: {error}"),
    };
    let before = names(fixture.run.root.path());
    assert_refusal(
        stage_restore(verify(&fixture), 0, &work).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert_eq!(names(fixture.run.root.path()), before);
    if created {
        assert!(names(&work).is_empty());
    }
}

#[test]
fn refuses_renamed_source_and_source_sidecar_before_creating_targets() {
    for rename in [true, false] {
        let fixture = HandoffFixture::new(Phase::Place);
        let verified = verify(&fixture);
        let work = scratch_dir(&fixture, "private-scratch");
        let other = fixture.lease_folder.join("other-name");
        if rename {
            fs::rename(fixture.lease_folder.join(LEASE_SOURCE), other).unwrap();
        } else {
            fs::write(other, b"sidecar").unwrap();
        }
        assert_refusal(
            stage_restore(verified, 0, &work).unwrap_err(),
            RestoreErrorKind::FolderUnreadable,
        );
        assert!(names(&work).is_empty());
    }
}

#[cfg(unix)]
fn make_dir_link(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(windows)]
fn make_dir_link(target: &Path, link: &Path) {
    // Junctions need no symlink privilege, and mklink needs Windows separators.
    let link: PathBuf = link.components().collect();
    let target: PathBuf = target.components().collect();
    let output = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(output.status.success(), "mklink /J failed: {output:?}");
}

#[cfg(any(unix, windows))]
#[test]
fn refuses_scratch_and_swapped_source_directory_links() {
    let fixture = HandoffFixture::new(Phase::Place);
    let real_scratch = scratch_dir(&fixture, "real-scratch");
    let linked_scratch = fixture.run.root.path().join("linked-scratch");
    make_dir_link(&real_scratch, &linked_scratch);
    let trailing_separator = PathBuf::from(format!("{}/", linked_scratch.display()));
    assert_refusal(
        stage_restore(verify(&fixture), 0, &trailing_separator).unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
    assert!(names(&real_scratch).is_empty());

    for location in ["root", "entry ancestor", "entry"] {
        let fixture = HandoffFixture::new(Phase::Place);
        let work = scratch_dir(&fixture, "private-scratch");
        let verified = verify(&fixture);
        let original = match location {
            "root" => &fixture.run.handoff,
            "entry ancestor" => fixture.lease_folder.parent().unwrap(),
            _ => &fixture.lease_folder,
        };
        let moved = fixture.run.root.path().join("private-link-target");
        fs::rename(original, &moved).unwrap();
        make_dir_link(&moved, original);
        assert_refusal(
            stage_restore(verified, 0, &work).unwrap_err(),
            RestoreErrorKind::FolderUnreadable,
        );
        assert!(names(&work).is_empty(), "{location}");
    }
}

#[cfg(unix)]
#[test]
fn refuses_swapped_source_file_link_even_to_identical_bytes() {
    let fixture = HandoffFixture::new(Phase::Place);
    let verified = verify(&fixture);
    let work = scratch_dir(&fixture, "private-scratch");
    let original = fixture.lease_folder.join(LEASE_SOURCE);
    let moved = fixture.run.root.path().join("unchanged-lease");
    fs::rename(&original, &moved).unwrap();
    std::os::unix::fs::symlink(moved, original).unwrap();
    assert_refusal(
        stage_restore(verified, 0, &work).unwrap_err(),
        RestoreErrorKind::FolderUnreadable,
    );
    assert!(names(&work).is_empty());
}

fn change_user_version(path: &Path) {
    // Change one byte of SQLite's application user_version, which basal does
    // not use for migrations, so preflight cannot mask a missing digest check.
    let mut bytes = fs::read(path).unwrap();
    bytes[63] ^= 1;
    fs::write(path, bytes).unwrap();
}

#[test]
fn refuses_a_single_changed_byte_in_source_or_staged_bytes_before_open() {
    for change_source in [true, false] {
        let fixture = fixture_with_db(true, false, None, |_| {});
        let verified = verify(&fixture);
        let work = scratch_dir(&fixture, "private-scratch");
        if change_source {
            change_user_version(&fixture.store_folder.join(STORE_SOURCE));
        }
        assert_refusal(
            stage_inner(verified, 0, &work, |step| {
                if step == StageStep::Copied && !change_source {
                    change_user_version(&work.join(STORE_FILE));
                }
                Ok(())
            })
            .unwrap_err(),
            RestoreErrorKind::FolderUnreadable,
        );
        assert_eq!(
            fs::read(work.join(LEASE_FILE)).unwrap(),
            fs::read(fixture.lease_folder.join(LEASE_SOURCE)).unwrap()
        );
        if change_source {
            change_user_version(&fixture.store_folder.join(STORE_SOURCE));
        }
        assert_refusal(
            stage_restore(verify(&fixture), 0, &work).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
    }
}

fn assert_preflight_refusal(fixture: &HandoffFixture, expected: RestoreErrorKind) {
    let work = scratch_dir(fixture, "private-scratch");
    assert_refusal(
        stage_restore(verify(fixture), 0, &work).unwrap_err(),
        expected,
    );
    for (staged, source) in [
        (STORE_FILE, fixture.store_folder.join(STORE_SOURCE)),
        (LEASE_FILE, fixture.lease_folder.join(LEASE_SOURCE)),
    ] {
        assert_eq!(
            fs::read(work.join(staged)).unwrap(),
            fs::read(source).unwrap()
        );
    }
    assert_eq!(names(&work), [LEASE_FILE, STORE_FILE].map(OsString::from));
}

#[test]
fn preflight_refuses_non_sqlite_empty_and_invalid_ledgers() {
    let garbage = HandoffFixture::new(Phase::Place);
    assert_preflight_refusal(&garbage, RestoreErrorKind::FolderUnreadable);
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("empty.sqlite");
    let conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "user_version", 1).unwrap();
    close_fixture(conn);
    let empty = HandoffFixture::with_files(
        Phase::Place,
        false,
        None,
        &fs::read(path).unwrap(),
        LEASE_CONTENTS,
    );
    assert_ne!(
        fs::read(empty.store_folder.join(STORE_SOURCE)).unwrap(),
        STORE_CONTENTS
    );
    assert_preflight_refusal(&empty, RestoreErrorKind::FolderUnreadable);

    for statement in [
        "UPDATE cortexkit_schema_version SET namespace='only_other_namespace'",
        "DELETE FROM cortexkit_schema_version WHERE version<>78;
         UPDATE cortexkit_schema_version SET version=0;",
        "DELETE FROM cortexkit_schema_version WHERE version<>78;
         UPDATE cortexkit_schema_version SET version=-1;",
        "DELETE FROM cortexkit_schema_version WHERE version<>78;
         UPDATE cortexkit_schema_version SET version='not an integer';",
    ] {
        let fixture = fixture_with_db(true, false, None, |conn| {
            conn.execute_batch(statement).unwrap();
        });
        assert_preflight_refusal(&fixture, RestoreErrorKind::FolderUnreadable);
    }
}

#[test]
fn preflight_checks_owner_before_comparing_the_full_ledger_version() {
    let current = i64::from(schema::program_version());
    for (version, format, owner, expected) in [
        (
            current,
            None,
            Some(("other-module", "core")),
            RestoreErrorKind::FolderUnreadable,
        ),
        (
            i64::MAX,
            None,
            Some(("basal", "other-namespace")),
            RestoreErrorKind::FolderUnreadable,
        ),
        (i64::MAX, None, None, RestoreErrorKind::UpdateRequired),
        (i64::MAX, Some(77), None, RestoreErrorKind::UpdateRequired),
    ] {
        let fixture = fixture_with_db(true, false, format, |conn| {
            if let Some((module, namespace)) = owner {
                conn.execute(
                    "UPDATE cortexkit_owner SET module_id=?1, storage_namespace=?2",
                    [module, namespace],
                )
                .unwrap();
            }
            conn.execute(
                "UPDATE cortexkit_schema_version SET version=?1 WHERE namespace=?2 AND version=?3",
                rusqlite::params![version, schema::NAMESPACE, current],
            )
            .unwrap();
        });
        assert_preflight_refusal(&fixture, expected);
    }
}

#[test]
fn refuses_unconverted_store_without_creating_a_run_log() {
    let fixture = fixture_with_db(false, false, None, |_| {});
    let work = scratch_dir(&fixture, "private-scratch");
    assert_refusal(
        stage_restore(verify(&fixture), 0, &work).unwrap_err(),
        RestoreErrorKind::FolderUnreadable,
    );
    assert_ne!(
        fs::read(work.join(LEASE_FILE)).unwrap(),
        fs::read(fixture.lease_folder.join(LEASE_SOURCE)).unwrap()
    );
    assert_eq!(names(&work), [LEASE_FILE, STORE_FILE].map(OsString::from));
}

#[test]
fn open_and_prepare_failures_are_generic_even_with_storage_full_text() {
    for fail_prepare in [false, true] {
        let fixture = fixture_with_db(true, false, None, |conn| {
            if fail_prepare {
                conn.execute_batch(
                    "CREATE TRIGGER refuse_saved_restore BEFORE INSERT ON meta
                     WHEN NEW.key='restore.at_rest'
                     BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
                )
                .unwrap();
            } else {
                // Leave the v79 table in place so its migration really fails.
                conn.execute_batch("UPDATE cortexkit_schema_needed SET version=78")
                    .unwrap();
                conn.execute(
                    "DELETE FROM cortexkit_schema_version WHERE namespace=?1 AND version=79",
                    [schema::NAMESPACE],
                )
                .unwrap();
            }
        });
        let work = scratch_dir(&fixture, "private-scratch");
        assert_refusal(
            stage_restore(verify(&fixture), 0, &work).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
    }
}

fn shared_refusal(error: &RestoreError) -> (Answer, serde_json::Value) {
    let mut line = Vec::new();
    let exit = error.refusal().write_to(&mut line).unwrap();
    let wire = serde_json::from_slice(&line).unwrap();
    let call = HandoffFixture::new(Phase::Place).run.call;
    let answer = read_lines(line.as_slice(), &call, exit).unwrap().answer;
    assert_eq!(answer.result, AnswerResult::Refused);
    (answer, wire)
}

struct FailsWith(io::ErrorKind);

impl Write for FailsWith {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(self.0.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn copy_storage_full_reports_required_bytes_using_the_shared_refusal() {
    let fixture = HandoffFixture::new(Phase::Place);
    let needs_bytes = verify(&fixture).required_scratch_bytes();
    assert_eq!(
        needs_bytes,
        (STORE_CONTENTS.len() + LEASE_CONTENTS.len()) as u64
    );
    let error = copy_contents(
        STORE_CONTENTS,
        FailsWith(io::ErrorKind::StorageFull),
        needs_bytes,
    )
    .unwrap_err();
    assert_eq!(error.needs_bytes(), Some(needs_bytes));
    let (answer, wire) = shared_refusal(&error);
    assert_eq!(answer.code, codes::NO_ROOM);
    assert_eq!(
        answer.sentence,
        "There is not enough space to prepare the copy. The original data is unchanged."
    );
    assert_eq!(wire["values"], json!({"needs_bytes": needs_bytes}));
    assert_refusal(
        copy_contents(
            STORE_CONTENTS,
            FailsWith(io::ErrorKind::PermissionDenied),
            needs_bytes,
        )
        .unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
}

#[test]
fn finalization_storage_full_has_no_sizes_and_matches_only_typed_errors() {
    let full =
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL), None);
    for error in [
        checkpoint_error(full),
        write_error(io::ErrorKind::StorageFull.into(), None),
    ] {
        assert_eq!(error.kind(), RestoreErrorKind::NoRoom);
        assert_eq!(error.needs_bytes(), None);
        let (answer, wire) = shared_refusal(&error);
        assert_eq!(answer.code, codes::NO_ROOM);
        assert!(wire.get("values").is_none());
        assert!(wire.get("needs_bytes").is_none());
    }
    assert_refusal(
        checkpoint_error(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
            Some("database or disk is full".into()),
        )),
        RestoreErrorKind::StageFailed,
    );
}

#[test]
fn stage_failure_refusal_has_only_the_owned_disk_cause() {
    use std::error::Error as _;

    let error = stage_failed();
    assert!(error.source().is_none());
    let (answer, wire) = shared_refusal(&error);
    assert_eq!(answer.code, "restore_stage_failed");
    assert_eq!(
        answer.sentence,
        "Could not prepare the copy. The original data is unchanged."
    );
    assert_eq!(
        wire["causes"],
        json!([{"code":"restore_stage_failed", "group":"disk"}])
    );
    assert_eq!(wire.as_object().unwrap().len(), 4);
}

#[test]
fn interruptions_stop_at_the_selected_step_and_make_scratch_non_reusable() {
    let order = [
        StageStep::Copied,
        StageStep::Prepared,
        StageStep::StoreDropped,
        StageStep::Checkpointed,
        StageStep::BeforeFinalRead,
    ];
    let fixture = fixture_with_db(true, false, None, |_| {});
    for (index, stop) in order.iter().copied().enumerate() {
        let work = scratch_dir(&fixture, &format!("private-interrupted-{index}"));
        let mut observed = Vec::new();
        assert_refusal(
            stage_inner(verify(&fixture), RESTORED_AT_MS, &work, |step| {
                observed.push(step);
                if step == stop {
                    Err(stage_failed())
                } else {
                    Ok(())
                }
            })
            .unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
        assert!(observed == order[..=index]);
        if stop == StageStep::Prepared {
            assert_eq!(read_saved(&work.join(STORE_FILE)).run_id, RUN_ID);
        }
        let before = names(&work);
        assert!(before.contains(&STORE_FILE.into()));
        assert!(before.contains(&LEASE_FILE.into()));
        assert_refusal(
            stage_restore(verify(&fixture), RESTORED_AT_MS, &work).unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
        assert_eq!(names(&work), before);
    }
}

#[test]
fn finalization_refuses_an_unopenable_copy_or_an_extra_file() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    for break_reopen in [false, true] {
        let work = scratch_dir(&fixture, &format!("private-scratch-{break_reopen}"));
        assert_refusal(
            stage_inner(verify(&fixture), 0, &work, |step| {
                if step == StageStep::StoreDropped && break_reopen {
                    fs::remove_file(work.join(STORE_FILE)).unwrap();
                }
                if step == StageStep::Checkpointed && !break_reopen {
                    fs::write(work.join("unexpected-temporary"), b"not allowed").unwrap();
                }
                Ok(())
            })
            .unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
    }
}

#[test]
fn final_immutable_read_refuses_missing_exchanged_requests() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    let work = scratch_dir(&fixture, "private-scratch");
    assert_refusal(
        stage_inner(verify(&fixture), RESTORED_AT_MS, &work, |step| {
            if step == StageStep::BeforeFinalRead {
                let conn = Connection::open(work.join(STORE_FILE)).unwrap();
                conn.execute_batch("DROP TABLE exchanged_requests").unwrap();
                close_fixture(conn);
            }
            Ok(())
        })
        .unwrap_err(),
        RestoreErrorKind::StageFailed,
    );
}

#[test]
fn final_immutable_read_refuses_missing_undecodable_and_different_summaries() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    for edit in ["delete", "corrupt", "change"] {
        let work = scratch_dir(&fixture, &format!("private-scratch-{edit}"));
        assert_refusal(
            stage_inner(verify(&fixture), 0, &work, |step| {
                if step == StageStep::BeforeFinalRead {
                    let path = work.join(STORE_FILE);
                    let conn = Connection::open(&path).unwrap();
                    match edit {
                        "delete" => {
                            conn.execute("DELETE FROM meta WHERE key='restore.at_rest'", [])
                                .unwrap();
                        }
                        _ => {
                            let mut saved = read_saved(&path);
                            saved.held_flow_ids.push("private-flow-id".into());
                            let text = if edit == "change" {
                                serde_json::to_string(&saved).unwrap()
                            } else {
                                "not a summary".into()
                            };
                            conn.execute(
                                "UPDATE meta SET value=?1 WHERE key='restore.at_rest'",
                                [text],
                            )
                            .unwrap();
                        }
                    }
                    close_fixture(conn);
                }
                Ok(())
            })
            .unwrap_err(),
            RestoreErrorKind::StageFailed,
        );
    }
}

#[test]
fn final_immutable_read_refuses_missing_or_damaged_placement_identity() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    for (name, expression) in [
        ("missing", "json_remove(value,'$.placement_id')"),
        (
            "damaged",
            "json_set(value,'$.placement_id','private-damaged-identity')",
        ),
    ] {
        let work = scratch_dir(&fixture, name);
        let error = stage_inner(verify(&fixture), RESTORED_AT_MS, &work, |step| {
            if step == StageStep::BeforeFinalRead {
                let conn = Connection::open(work.join(STORE_FILE)).unwrap();
                assert_eq!(conn.execute(
                    &format!("UPDATE meta SET value={expression} WHERE key='restore.local_initialization'"),
                    [],
                ).unwrap(), 1);
                close_fixture(conn);
            }
            Ok(())
        }).unwrap_err();
        assert!(!format!("{error:?}").contains("private-damaged-identity"));
        assert!(!error.to_string().contains("private-damaged-identity"));
        assert_refusal(error, RestoreErrorKind::StageFailed);
    }
}

#[test]
fn final_immutable_read_refuses_substituted_placement_identity_with_same_summary() {
    let fixture = fixture_with_db(true, false, None, |_| {});
    let work = scratch_dir(&fixture, "private-substitution");
    let path = work.join(STORE_FILE);
    let error = stage_inner(verify(&fixture), RESTORED_AT_MS, &work, |step| {
        if step == StageStep::BeforeFinalRead {
            let summary = read_saved(&path);
            let conn = Connection::open(&path).unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            let before = restore_at_rest::staged_placement_identity(&tx, RUN_ID, RESTORED_AT_MS)
                .unwrap()
                .unwrap();
            assert_eq!(
                tx.execute(
                    "UPDATE meta SET value=json_set(value,'$.placement_id',
                     CASE WHEN json_extract(value,'$.placement_id')=?1 THEN ?2 ELSE ?1 END)
                 WHERE key='restore.local_initialization'",
                    ["0".repeat(32), "1".repeat(32)],
                )
                .unwrap(),
                1
            );
            let after = restore_at_rest::staged_placement_identity(&tx, RUN_ID, RESTORED_AT_MS)
                .unwrap()
                .unwrap();
            assert_ne!(before, after);
            tx.commit().unwrap();
            close_fixture(conn);
            assert_eq!(read_saved(&path), summary);
        }
        Ok(())
    })
    .unwrap_err();
    assert_refusal(error, RestoreErrorKind::StageFailed);
}
