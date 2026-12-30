use std::io::Write;

use basal_core::restore_at_rest::undo::UndoEffects;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::super::tests::seed_wal_with;
use super::super::{SHM_FILE, WAL_FILE};
use super::*;
use crate::restore_command::test_support::{
    PRIVATE_NOTE, RUN_ID, private_tempdir, seed_store, snapshot,
};
use crate::restore_command::undo_handoff::{IntentDigest, tests::empty_requests};

const ID: &str = "0123456789abcdef";
const NEW_ID: &str = "fedcba9876543210";

fn set_store_id(conn: &Connection, value: &str) {
    assert_eq!(
        conn.execute("UPDATE meta SET value = ?1 WHERE key = 'store_id'", [value])
            .unwrap(),
        1
    );
}

fn captured() -> CapturedUndoEffects {
    let effects: UndoEffects = serde_json::from_value(json!({
        "version": 1,
        "run_id": RUN_ID,
        "restored_at_ms": 10,
        "undone_at_ms": 20,
        "replacement_use": "used",
        "removals": [],
        "requests": empty_requests(20),
    }))
    .unwrap();
    CapturedUndoEffects {
        digest: effects.digest(),
        effects,
    }
}

fn into_record(outgoing: CapturedOutgoing<'_>, lock: &RestoreLock) -> io::Result<HandoffRecord> {
    outgoing.into_handoff_record(
        StepBinding {
            run_id: RUN_ID,
            intent: IntentDigest::of_bytes(b"intent fixture"),
            destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
        },
        CaptureWindow {
            restored_at_ms: 10,
            undone_at_ms: 20,
        },
        Original::Absent {},
    )
}

fn refusal<T>(result: io::Result<T>) -> io::Error {
    match result {
        Ok(_) => panic!("expected a binding refusal"),
        Err(error) => error,
    }
}

#[test]
fn saved_original_reads_committed_wal_and_keeps_its_identity_after_rename() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    fs::create_dir(&undo).unwrap();
    let saved = undo.join(ORIGINAL);
    seed_wal_with(&saved, |writer| set_store_id(writer, ID));
    let lock = RestoreLock::acquire(&data).unwrap();
    let main = open_immutable(&saved.join(STORE_FILE)).unwrap();
    let expected_id = StoreId::try_from(ID.to_owned()).unwrap();
    assert!(
        read_store_id(&main).unwrap() != expected_id,
        "fixture must require the WAL"
    );
    drop(main);

    let before = snapshot(root.path());
    let bound = bind_original(
        &lock,
        OriginalLocation::Saved(&undo),
        true,
        AtPlace::Unspecified,
    )
    .unwrap();
    let Original::Database { store_id, .. } = &bound else {
        panic!("original database was not bound");
    };
    assert!(store_id == &expected_id);
    assert_eq!(snapshot(root.path()), before);

    fs::rename(&saved, &data).unwrap();
    fs::rename(&undo, root.path().join("different-undo-path")).unwrap();
    check_original(&lock, OriginalLocation::Destination, &bound).unwrap();

    let path = data.join(STORE_FILE);
    let prior = data.join("prior");
    fs::rename(&path, &prior).unwrap();
    fs::copy(&prior, &path).unwrap();
    assert_eq!(fs::read(path).unwrap(), fs::read(prior).unwrap());
    assert!(check_original(&lock, OriginalLocation::Destination, &bound).is_err());
}

#[test]
fn original_refuses_malformed_missing_nontext_or_duplicate_store_id() {
    let root = private_tempdir();
    let data = root.path().join("private-data");
    let main = seed_store(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let writer = Connection::open(main).unwrap();
    writer
        .execute_batch("DROP TABLE meta; CREATE TABLE meta (key TEXT COLLATE NOCASE, value);")
        .unwrap();

    for sql in [
        "INSERT INTO meta VALUES ('store_id', '0123456789ABCDEF')",
        "INSERT INTO meta VALUES ('store_id', '0123456789abcde')",
        "INSERT INTO meta VALUES ('store_id', '0123456789abcdef ')",
        "INSERT INTO meta VALUES ('store_id', 1234567890123456)",
        "INSERT INTO meta VALUES ('store_id', X'30313233343536373839616263646566')",
        "INSERT INTO meta VALUES ('STORE_ID', '0123456789abcdef')",
        "INSERT INTO meta VALUES ('store_id', '0123456789abcdef'), ('store_id', '0123456789abcdef')",
        "SELECT 1",
    ] {
        writer.execute_batch("DELETE FROM meta").unwrap();
        writer.execute_batch(sql).unwrap();
        writer
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let reader = open_immutable(&data.join(STORE_FILE)).unwrap();
        assert!(
            read_store_id(&reader).is_err(),
            "accepted a malformed fixture: {sql}"
        );
    }
    writer
        .execute("INSERT INTO meta VALUES ('store_id', ?1)", [PRIVATE_NOTE])
        .unwrap();
    drop(writer);
    let error = refusal(bind_original(
        &lock,
        OriginalLocation::Destination,
        true,
        AtPlace::Unspecified,
    ));
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(!error.to_string().contains(PRIVATE_NOTE));
    assert!(!error.to_string().contains("private-data"));
}

#[test]
fn absent_and_empty_need_exact_place_evidence_and_empty_identity() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    let saved = undo.join(ORIGINAL);
    fs::create_dir(&undo).unwrap();
    let lock = RestoreLock::acquire(&data).unwrap();
    let absent = bind_original(
        &lock,
        OriginalLocation::Saved(&undo),
        false,
        AtPlace::Unspecified,
    )
    .unwrap();
    assert!(matches!(absent, Original::Absent {}));
    check_original(&lock, OriginalLocation::Destination, &absent).unwrap();
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Saved(&undo),
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Saved(&undo),
            true,
            AtPlace::ProvenEmpty
        )
        .is_err()
    );

    fs::create_dir(&saved).unwrap();
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Saved(&undo),
            false,
            AtPlace::Unspecified
        )
        .is_err()
    );
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Saved(&undo),
            false,
            AtPlace::ProvenEmpty
        )
        .is_err()
    );
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Saved(&undo),
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
    let empty = bind_original(
        &lock,
        OriginalLocation::Saved(&undo),
        true,
        AtPlace::ProvenEmpty,
    )
    .unwrap();
    assert!(matches!(empty, Original::Empty { .. }));
    fs::rename(&saved, &data).unwrap();
    check_original(&lock, OriginalLocation::Destination, &empty).unwrap();
    assert!(check_original(&lock, OriginalLocation::Destination, &absent).is_err());
    fs::write(data.join("stray"), []).unwrap();
    assert!(check_original(&lock, OriginalLocation::Destination, &empty).is_err());
    fs::remove_file(data.join("stray")).unwrap();
    fs::rename(&data, &saved).unwrap();
    fs::create_dir(&data).unwrap();
    assert!(check_original(&lock, OriginalLocation::Destination, &empty).is_err());
}

#[test]
fn database_binding_refuses_a_missing_main_or_changed_id_on_same_file() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let path = seed_store(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let bound = bind_original(
        &lock,
        OriginalLocation::Destination,
        true,
        AtPlace::Unspecified,
    )
    .unwrap();
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Destination,
            true,
            AtPlace::ProvenEmpty
        )
        .is_err()
    );

    let conn = Connection::open(&path).unwrap();
    set_store_id(&conn, NEW_ID);
    drop(conn);
    assert!(check_original(&lock, OriginalLocation::Destination, &bound).is_err());

    fs::remove_file(path).unwrap();
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Destination,
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
    assert!(check_original(&lock, OriginalLocation::Destination, &bound).is_err());
}

#[test]
fn original_and_outgoing_refuse_hard_linked_main() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    let path = seed_store(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    fs::hard_link(path, root.path().join("alias")).unwrap();
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Destination,
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
    assert!(
        capture_outgoing(&lock, &undo, |_| panic!(
            "a linked store must not be captured"
        ))
        .is_err()
    );
}

#[test]
fn capture_reads_checked_wal_and_rejects_wal_only_changes_at_both_checks() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    fs::create_dir(&undo).unwrap();
    seed_wal_with(&data, |writer| set_store_id(writer, NEW_ID));
    let lock = RestoreLock::acquire(&data).unwrap();
    let main = data.join(STORE_FILE);
    let wal = data.join(WAL_FILE);
    let main_bytes = fs::read(&main).unwrap();
    let wal_bytes = fs::read(&wal).unwrap();
    let check_snapshot = |conn: &Connection| {
        assert!(read_store_id(conn).unwrap() == StoreId::try_from(NEW_ID.to_owned()).unwrap());
        assert_eq!(
            conn.pragma_query_value(None, "query_only", |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert!(
            matches!(RestoreLock::acquire(&data), Err(error) if error.kind() == ErrorKind::WouldBlock)
        );
        Ok(captured())
    };

    let edit_wal = || {
        fs::OpenOptions::new()
            .append(true)
            .open(&wal)
            .unwrap()
            .write_all(b"w")
            .unwrap();
        assert_eq!(fs::read(&main).unwrap(), main_bytes);
    };
    let capture = capture_outgoing(&lock, &undo, check_snapshot).unwrap();
    let WalFingerprint::Nonempty { file } = &capture.fingerprint.wal else {
        panic!("the checked WAL is missing from the fingerprint");
    };
    assert_eq!(file.sha256, <[u8; 32]>::from(Sha256::digest(&wal_bytes)));
    assert_eq!(
        capture.fingerprint.main.sha256,
        <[u8; 32]>::from(Sha256::digest(&main_bytes))
    );
    edit_wal();
    assert!(into_record(capture, &lock).is_err());
    fs::write(&wal, wal_bytes).unwrap();

    let capture = capture_outgoing(&lock, &undo, check_snapshot).unwrap();
    let record = into_record(capture, &lock).unwrap();
    record
        .check_outgoing(&live_outgoing(&lock).unwrap())
        .unwrap();
    edit_wal();
    assert!(
        record
            .check_outgoing(&live_outgoing(&lock).unwrap())
            .is_err()
    );
}

#[test]
fn capture_without_wal_reads_exact_private_bytes_despite_transient_live_edit() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    fs::create_dir(&undo).unwrap();
    let path = seed_store(&data);
    let conn = Connection::open(&path).unwrap();
    set_store_id(&conn, ID);
    drop(conn);
    let original = fs::read(&path).unwrap();
    let alternate = root.path().join("alternate.db");
    fs::copy(&path, &alternate).unwrap();
    let conn = Connection::open(&alternate).unwrap();
    set_store_id(&conn, NEW_ID);
    drop(conn);
    let edited = fs::read(&alternate).unwrap();

    let lock = RestoreLock::acquire(&data).unwrap();
    let before = snapshot(root.path());
    let capture = capture_outgoing(&lock, &undo, |conn| {
        fs::write(&path, &edited).unwrap();
        let changed = open_immutable(&path).unwrap();
        assert!(read_store_id(&changed).unwrap() == StoreId::try_from(NEW_ID.to_owned()).unwrap());
        drop(changed);
        assert!(read_store_id(conn).unwrap() == StoreId::try_from(ID.to_owned()).unwrap());
        fs::write(&path, &original).unwrap();
        Ok(captured())
    })
    .unwrap();
    let record = into_record(capture, &lock).unwrap();
    record
        .check_outgoing(&live_outgoing(&lock).unwrap())
        .unwrap();
    assert_eq!(snapshot(root.path()), before);
}

#[test]
fn outgoing_groups_absent_and_empty_wal_but_never_ignores_nonempty_wal_or_shm() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    fs::create_dir(&undo).unwrap();
    seed_store(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let wal = data.join(WAL_FILE);
    let shm = data.join(SHM_FILE);
    assert!(!wal.exists());
    let absent = live_outgoing(&lock).unwrap();
    assert!(matches!(absent.wal, WalFingerprint::AbsentOrEmpty {}));
    fs::write(&wal, []).unwrap();
    assert!(live_outgoing(&lock).unwrap() == absent);
    fs::write(&wal, b"nonempty").unwrap();
    let nonempty = live_outgoing(&lock).unwrap();
    assert!(nonempty.main == absent.main);
    assert!(matches!(nonempty.wal, WalFingerprint::Nonempty { .. }));

    fs::write(&wal, []).unwrap();
    fs::write(&shm, b"nonempty").unwrap();
    assert!(live_outgoing(&lock).is_err());
    assert!(
        capture_outgoing(&lock, &undo, |_| panic!(
            "the ambiguous sidecars must not be captured"
        ))
        .is_err()
    );
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Destination,
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
}

#[test]
fn capture_failure_is_redacted_and_discards_the_private_copy() {
    let root = private_tempdir();
    let data = root.path().join("data");
    let undo = root.path().join("undo");
    fs::create_dir(&undo).unwrap();
    seed_store(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let before = snapshot(root.path());
    let error = refusal(capture_outgoing(&lock, &undo, |_| {
        Err(io::Error::other(PRIVATE_NOTE))
    }));
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(!error.to_string().contains(PRIVATE_NOTE));
    assert_eq!(snapshot(root.path()), before);
}
