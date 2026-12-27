use rusqlite::params;

use super::*;
use crate::restore_at_rest::{
    Inputs, MARKER_KEY,
    interrupted::tests::Fixture,
    prepare,
    programs_tests::simulate_release,
    stopped::{
        RESTORE_HOLD,
        tests::{add_flow, one_shot, schedule},
    },
};
use crate::{Durability, RestoreHold, Store};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "candidate-read",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

fn read_snapshot(store: &Store) -> Result<Option<Candidates>> {
    store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        let before = tx.total_changes();
        let result = read(&tx);
        assert_eq!(tx.total_changes(), before, "candidate read changed rows");
        tx.commit()?;
        result
    })
}

#[test]
fn reads_only_bound_flows_and_classifies_from_registrations_not_approvals() {
    let fixture = Fixture::new("candidate-kind");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, fixture_kind) in [
                ("both", "template"),
                ("catalog-no-instance", "packaged"),
                ("copy", "catalog"),
                ("ordinary", "own"),
                ("package", "packaged"),
                ("template", "template"),
                ("unregistered", "packaged"),
            ] {
                add_flow(tx, flow, fixture_kind, None, false);
            }
            add_flow(tx, "prior-human-pause", "own", Some("operator:person"), false);
            add_flow(tx, "unlisted", "own", Some(RESTORE_HOLD), false);
            add_flow(tx, "unlisted-removed", "own", Some(RESTORE_HOLD), true);
            tx.execute_batch(
                "UPDATE flows SET approved_version=NULL WHERE flow_id='ordinary';
                 UPDATE flows SET approved_version=-1 WHERE flow_id LIKE 'unlisted%';
                 INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES ('both',2,'return 1;','{}',zeroblob(32),1),
                        ('copy',2,'return 1;','{}',zeroblob(32),1),
                        ('package',2,'return 1;','{}',zeroblob(32),1),
                        ('template',1,'return 1;','{}',zeroblob(32),1);
                 INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                      state_epoch,op_kinds,generation,installed)
                 VALUES ('both',2,'item-both','inc',zeroblob(32),'return 1;','{}',1,'[]',0,0),
                        ('catalog-no-instance',2,'item-no-instance','inc',zeroblob(32),'return 1;','{}',1,'[]',0,0),
                        ('template',1,'item-template','inc',zeroblob(32),'return 1;','{}',1,'[]',0,0);",
            )?;
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();

    let writes = store.write_transactions_for_test();
    let snapshot = read_snapshot(store).unwrap().unwrap();
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(snapshot.binding.summary, summary);
    let rows = snapshot
        .rows
        .iter()
        .map(|row| {
            (
                row.flow_id.as_str(),
                row.kind,
                row.package.as_deref(),
                row.approved_version,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            ("both", Kind::Packaged, Some("both"), Some(2)),
            (
                "catalog-no-instance",
                Kind::Packaged,
                Some("catalog-no-instance"),
                Some(2)
            ),
            ("copy", Kind::CatalogCopy, Some("copy"), Some(2)),
            ("ordinary", Kind::Ordinary, None, None),
            ("package", Kind::Packaged, Some("package"), Some(2)),
            ("template", Kind::CatalogTemplate, Some("template"), Some(2)),
            (
                "unregistered",
                Kind::Packaged,
                Some("unregistered"),
                Some(2)
            ),
        ],
    );
    assert!(snapshot.rows.iter().all(|row| !row.locally_eligible));
}

#[test]
fn distinguishes_empty_hold_from_pristine_or_released() {
    let mut fixture = Fixture::new("candidate-empty");
    let store = fixture.store();
    store
        .write(|tx| binding::save_meta(tx, "restore.review_watermark", "leftover"))
        .unwrap();
    assert!(read_snapshot(store).unwrap().is_none());

    prepare(store, INPUTS).unwrap();
    let held = read_snapshot(store).unwrap().unwrap();
    assert!(held.rows.is_empty());

    drop(fixture.take_reopened());
    let store =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    simulate_release(&store);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    assert!(read_snapshot(&store).unwrap().is_none());
}

#[test]
fn rejects_damage_to_any_listed_flow() {
    for sql in [
        "DELETE FROM flows WHERE flow_id='listed'",
        "UPDATE flows SET removed=1 WHERE flow_id='listed'",
        "UPDATE flows SET state='enabled',disabled_by=NULL WHERE flow_id='listed'",
        "UPDATE flows SET disabled_by='operator:person' WHERE flow_id='listed'",
    ] {
        let fixture = Fixture::new("candidate-invalid-listed-row");
        let store = fixture.store();
        store
            .write(|tx| {
                add_flow(tx, "listed", "own", None, false);
                add_flow(tx, "still-held", "own", None, false);
                Ok(())
            })
            .unwrap();
        prepare(store, INPUTS).unwrap();

        store
            .write(|tx| {
                tx.execute_batch(sql)?;
                assert!(matches!(read(tx), Err(CoreError::Corrupt(_))), "{sql}");
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn fails_entire_read_on_bad_version_or_sqlite_error() {
    let fixture = Fixture::new("candidate-read-error");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "a-ordinary", "own", None, false);
            add_flow(tx, "z-packaged", "packaged", None, false);
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();

    for value in ["0", "-1", "4294967296", "private-version-sentinel"] {
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE flows SET approved_version=?1 WHERE flow_id='z-packaged'",
                    [value],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            read_snapshot(store).unwrap_err(),
            CoreError::Corrupt("invalid restore candidate approved version".into()),
        );
    }

    store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET approved_version=2 WHERE flow_id='z-packaged';
                 ALTER TABLE catalog_copies RENAME TO inaccessible_copies;",
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(read_snapshot(store), Err(CoreError::Store(_))));
}

#[test]
fn redacts_candidate_debug_and_bound_summary_decode_error() {
    const NOTE: &str = "private-note-sentinel";
    const SCRIPT: &str = "private-script-sentinel";
    const SETTINGS: &str = "private-setting-sentinel";
    let fixture = Fixture::new("candidate-redaction");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "reminder", "template", None, false);
            tx.execute(
                "UPDATE flows SET package='remind-at',params=json_object('setting',?1)
                 WHERE flow_id='reminder'",
                [SETTINGS],
            )?;
            tx.execute(
                "UPDATE template_instances SET params=json_object('at','1970-01-01T00:00:25Z','note',?1)
                 WHERE flow_id='reminder'",
                [NOTE],
            )?;
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES('reminder',2,zeroblob(32),'{}',?1,'agent-a','validated',1)",
                [SCRIPT],
            )?;
            schedule(tx, "reminder", &one_shot(25_000), Some(25_000), false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    assert_eq!(summary.reminders[0].note.as_deref(), Some(NOTE));

    let snapshot = read_snapshot(store).unwrap().unwrap();
    let debug = format!(
        "{snapshot:?} {:?} {:?}",
        snapshot.rows, snapshot.binding.summary
    );
    for secret in [NOTE, SCRIPT, SETTINGS] {
        assert!(!debug.contains(secret));
    }

    store
        .write(|tx| {
            tx.execute(
                "UPDATE meta SET value=json_set(value,'$.version',?1) WHERE key=?2",
                params![NOTE, MARKER_KEY],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        read_snapshot(store).unwrap_err(),
        CoreError::Corrupt(format!("{MARKER_KEY}: invalid record")),
    );
}
