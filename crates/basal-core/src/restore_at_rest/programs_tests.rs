use std::path::Path;

use rusqlite::{Transaction, types::Value as SqlValue};
use serde_json::{Value, json};

use super::{
    Inputs, MARKER_KEY, binding,
    interrupted::tests::{Fixture, dump_entire_store, new_program},
    prepare, programs,
};
use crate::{CoreError, Durability, RestoreHold, Store, codemode::store::insert_run};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "program-exclusions",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const INITIALIZATION_KEY: &str = "restore.local_initialization";

fn record(conn: &rusqlite::Connection) -> crate::Result<Value> {
    Ok(serde_json::from_str(&binding::meta(conn, programs::KEY)?.unwrap()).unwrap())
}

fn recheck(record: &mut Value) {
    let typed: programs::ProgramExclusions = serde_json::from_value(record.clone()).unwrap();
    record["checksum"] = json!(typed.checksum().unwrap());
}

fn store_record(tx: &Transaction<'_>, record: &Value) -> crate::Result<()> {
    binding::save_meta(tx, programs::KEY, &record.to_string())
}

pub(crate) fn simulate_release(store: &Store) {
    store
        .write(|tx| {
            let mut record = record(tx)?;
            assert_eq!(
                record["disposition"]["identity"]["store_id"],
                store.store_id()
            );
            record["disposition"] = json!({"state":"released", "store_id":store.store_id()});
            recheck(&mut record);
            store_record(tx, &record)?;
            assert_eq!(
                tx.execute(
                    "DELETE FROM meta WHERE key IN (?1,?2)",
                    [MARKER_KEY, INITIALIZATION_KEY]
                )?,
                2
            );
            Ok(())
        })
        .unwrap();
}

fn open(root: &Path) -> crate::Result<Store> {
    Store::open_serving(root.join("core.db"), Durability::throwaway())
}

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn snapshot_without_lease(store: &Store) -> Vec<(String, Vec<Vec<SqlValue>>)> {
    let mut snapshot = dump_entire_store(store);
    // Taking the writer lease advances the `cortexkit_fence` counter even on an inspection open.
    snapshot.retain(|(table, _)| table != "cortexkit_fence");
    snapshot
}

fn refuse(root: &Path, message: &str) -> CoreError {
    let error = open(root).map(|_| ()).unwrap_err();
    assert!(matches!(error, CoreError::Corrupt(_)), "{error}");
    assert!(error.to_string().contains(message), "{error}");
    let inspection = Store::open(root.join("core.db"), Durability::throwaway()).unwrap();
    assert!(matches!(inspection.restore_hold(), RestoreHold::Invalid(_)));
    assert!(inspection.restored_program_floor().is_err());
    error
}

#[test]
fn released_program_record_carries_pruned_exclusions_and_floor_into_another_restore() {
    let mut f = Fixture::new("program-release-repeat");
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
    let first = prepare(f.store(), INPUTS).unwrap();
    assert_eq!(first.restored_programs_count, 1);
    assert_eq!(first.old_rows_through.codemode_late_results, 91);
    assert_eq!(f.store().restored_program_floor().unwrap(), Some(91));
    drop(f.take_reopened());

    let held = open(f.root()).unwrap();
    let id = held.store_id().to_owned();
    assert!(held.held_catalog_progress().unwrap().is_some());
    exec(
        &held,
        "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('copied',20000);
         DELETE FROM codemode_runs WHERE run_id='copied';
         DELETE FROM codemode_late_acks;",
    );
    simulate_release(&held);
    assert!(matches!(held.restore_hold(), RestoreHold::Held(_)));
    assert!(held.held_catalog_progress().unwrap().is_none());
    drop(held);

    let released = open(f.root()).unwrap();
    assert_eq!(released.store_id(), id);
    assert!(matches!(released.restore_hold(), RestoreHold::Absent));
    let (floor, steps) = released.steps_for_test(|| released.restored_program_floor().unwrap());
    assert_eq!((floor, steps), (Some(91), 0));
    let before = dump_entire_store(&released);
    let error = prepare(&released, INPUTS).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("restore run id was already released")
    );
    assert_eq!(dump_entire_store(&released), before);

    released
        .write(|tx| {
            assert!(insert_run(tx, &new_program("later-local", 30_000), None)?);
            Ok(())
        })
        .unwrap();
    let next = Inputs {
        run_id: "second-restore",
        this_computer: true,
        ..INPUTS
    };
    let second = prepare(&released, next).unwrap();
    let progress = released.held_catalog_progress().unwrap().unwrap();
    assert_eq!(progress.run_id(), next.run_id);
    assert_eq!(second.restored_programs_count, 2);
    assert_eq!(second.old_rows_through.codemode_late_results, 91);
    assert!(!second.replacement_checks_pending);
    let before = dump_entire_store(&released);
    let writes = released.write_transactions_for_test();
    assert_eq!(prepare(&released, next).unwrap(), second);
    assert_eq!(released.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(&released), before);
    drop(released);

    let second_open = open(f.root()).unwrap();
    assert_ne!(second_open.store_id(), id);
    assert!(matches!(second_open.restore_hold(), RestoreHold::Held(_)));
    assert_eq!(second_open.restored_program_floor().unwrap(), Some(91));
}

#[test]
fn pristine_store_does_not_create_program_evidence_or_query_for_the_floor() {
    let mut f = Fixture::new("program-record-pristine");
    let staged = f.take_reopened();
    let before = snapshot_without_lease(&staged);
    let id = staged.store_id().to_owned();
    drop(staged);
    let store = open(f.root()).unwrap();
    assert_eq!(store.store_id(), id);
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    assert_eq!(
        store.steps_for_test(|| store.restored_program_floor().unwrap()),
        (None, 0)
    );
    assert_eq!(snapshot_without_lease(&store), before);
}

#[test]
fn held_program_record_requires_all_evidence_even_with_no_copied_ids() {
    let mut f = Fixture::new("program-record-held");
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    let original = serving.read(record).unwrap();
    assert_eq!(original["restored_programs_count"], 0);
    let mut wrong_identity = original.clone();
    wrong_identity["disposition"]["identity"]["store_id"] = json!("fedcba9876543210");
    assert_ne!(serving.store_id(), "fedcba9876543210");
    recheck(&mut wrong_identity);
    serving
        .write(|tx| store_record(tx, &wrong_identity))
        .unwrap();
    drop(serving);
    refuse(f.root(), "does not match the restore hold binding");

    f.reopen(20_000);
    let inspection = f.take_reopened();
    exec(
        &inspection,
        "DELETE FROM meta WHERE key='restore.program_exclusions';",
    );
    drop(inspection);
    refuse(f.root(), "missing restore.program_exclusions");

    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection
        .write(|tx| {
            store_record(tx, &original)?;
            tx.execute(
                "DELETE FROM meta WHERE key IN (?1,?2)",
                [MARKER_KEY, INITIALIZATION_KEY],
            )?;
            Ok(())
        })
        .unwrap();
    drop(inspection);
    refuse(f.root(), "restore.program_exclusions is held");

    let mut forged = original;
    forged["disposition"] = json!({
        "state": "released",
        "store_id": forged["disposition"]["identity"]["store_id"],
    });
    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection.write(|tx| store_record(tx, &forged)).unwrap();
    drop(inspection);
    refuse(f.root(), "checksum does not match");
}

#[test]
fn program_record_failure_rolls_back_first_serving_identity_and_hold_binding() {
    let mut f = Fixture::new("program-record-init-rollback");
    prepare(f.store(), INPUTS).unwrap();
    let before = snapshot_without_lease(f.store());
    exec(
        f.store(),
        "CREATE TRIGGER reject_program_record BEFORE UPDATE ON meta
        WHEN NEW.key='restore.program_exclusions'
        BEGIN SELECT RAISE(ABORT,'program record write failed'); END;",
    );
    drop(f.take_reopened());
    let error = open(f.root()).map(|_| ()).unwrap_err();
    assert!(
        error.to_string().contains("program record write failed"),
        "{error}"
    );
    f.reopen(20_000);
    assert_eq!(snapshot_without_lease(f.store()), before);
}

#[test]
fn released_program_record_rejects_malformed_or_damaged_evidence() {
    let mut f = Fixture::new("program-record-corrupt");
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
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    simulate_release(&serving);
    let good = serving.read(record).unwrap();
    drop(serving);
    drop(open(f.root()).unwrap());

    let malformed = "restore.program_exclusions: invalid record";
    for (field, value, recompute, message) in [
        (
            "version",
            json!(2),
            false,
            "restore.program_exclusions: unknown version",
        ),
        ("unknown_field", json!(false), false, malformed),
        ("version", json!("private-program-value"), false, malformed),
        ("disposition", json!({"state":"released"}), false, malformed),
        (
            "disposition",
            json!({"state":"released","store_id":good["disposition"]["store_id"],"identity":{"state":"pending"}}),
            false,
            malformed,
        ),
        (
            "codemode_late_results",
            json!(1),
            false,
            "restore.program_exclusions: checksum does not match",
        ),
        (
            "codemode_late_results",
            json!(91_u64 + 1),
            true,
            "codemode_late_results: allocator below restore floor",
        ),
        (
            "codemode_late_results",
            json!(i64::MAX as u64),
            true,
            "codemode_late_results: no higher position left",
        ),
        (
            "restored_programs_digest",
            json!("0".repeat(64)),
            true,
            "restored_programs does not match restore.program_exclusions",
        ),
    ] {
        f.reopen(20_000);
        let inspection = f.take_reopened();
        let mut edited = good.clone();
        edited[field] = value;
        if recompute {
            recheck(&mut edited);
        }
        inspection.write(|tx| store_record(tx, &edited)).unwrap();
        drop(inspection);
        assert_eq!(
            refuse(f.root(), message),
            CoreError::Corrupt(message.into())
        );
    }

    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection
        .write(|tx| {
            store_record(tx, &good)?;
            tx.execute("UPDATE restored_programs SET run_id='substituted'", [])?;
            Ok(())
        })
        .unwrap();
    drop(inspection);
    refuse(f.root(), "restored_programs does not match");
}

#[test]
fn released_program_record_cannot_be_reopened_with_another_stores_identity() {
    let mut f = Fixture::new("program-record-source");
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let source = open(f.root()).unwrap();
    simulate_release(&source);
    let released = source.read(record).unwrap();

    let mut other = Fixture::new("program-record-recipient");
    assert_ne!(source.store_id(), other.store().store_id());
    assert_eq!(other.store().restored_program_floor().unwrap(), None);
    other
        .store()
        .write(|tx| store_record(tx, &released))
        .unwrap();
    drop(other.take_reopened());
    refuse(other.root(), "does not match the stored store_id");
}
