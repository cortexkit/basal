use super::*;
use crate::restore_at_rest::{
    Inputs, MARKER_KEY,
    interrupted::tests::{Fixture, dump, dump_entire_store, new_program},
    prepare,
};
use crate::{Durability, RestoreHold, Store, codemode::store as programs};

const R1: Inputs<'static> = Inputs {
    run_id: "r1",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const R2: Inputs<'static> = Inputs { run_id: "r2", ..R1 };

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn seed(store: &Store) {
    exec(store,
        "UPDATE catalog_generation SET committed=7, committed_id='copied-g', acked=4,
             use_rev=5, synced_rev=3, use_dirty=1;
         INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                    state_epoch,op_kinds,generation,installed,revoked_at,catalog_semver,archive_sha256)
         VALUES ('a',2,'catalog-a','inc-a',zeroblob(32),'copied script','{}',1,'[]',7,1,NULL,'2.0.0','archive-a2'),
                ('a',1,'catalog-a','inc-prev',zeroblob(32),'older script','{}',1,'[]',2,0,9,'1.0.0','archive-a1'),
                ('legacy',1,'catalog-legacy','inc-l',zeroblob(32),'legacy script','{}',1,'[]',0,1,9,NULL,'archive-l');
         INSERT INTO catalog_tool_policies VALUES ('a',2,'demo','list','ordinary');
         INSERT INTO outbox(at,kind,flow_id,body) VALUES (9,'run.removed','flow-a','{}');",
    );
}

fn marker(store: &Store) -> Marker {
    store
        .read(|conn| Marker::load_held(conn, &binding::load_binding(conn)?.unwrap()))
        .unwrap()
}

fn copied_pin() -> DeniedPin {
    DeniedPin {
        item_id: "catalog-a".into(),
        catalog_semver: "1.0.0".into(),
        archive_sha256: "archive-a1".into(),
    }
}

fn a2() -> PackageIdentity {
    PackageIdentity {
        package: "a".into(),
        item_id: "catalog-a".into(),
        version: 2,
        catalog_semver: Some("2.0.0".into()),
        incarnation: "inc-a".into(),
        code_hash: [0; 32],
        archive_sha256: Some("archive-a2".into()),
    }
}

fn advance(store: &Store) -> Marker {
    let mut marker = marker(store);
    let packages = BTreeMap::from([(
        "a".into(),
        PackageIdentity {
            version: 3,
            catalog_semver: Some("3.0.0".into()),
            archive_sha256: Some("archive-a3".into()),
            ..a2()
        },
    )]);
    marker.selection = Some(Selection {
        id: "local-g".into(),
        sequence: 8,
        packages: packages.clone(),
        pending_withdrawals: BTreeSet::from(["legacy".into()]),
    });
    marker.confirmation = Some(Confirmation {
        id: "local-g".into(),
        sequence: 8,
        packages,
    });
    marker.denials.insert(DeniedPin {
        item_id: "not-on-this-store".into(),
        catalog_semver: "1.0.0".into(),
        archive_sha256: "archive-outside".into(),
    });
    store.write(|tx| {
        tx.execute_batch(
            "UPDATE catalog_generation SET committed=8, committed_id='local-g', acked=7;
             UPDATE catalog_installs SET installed=0 WHERE package='a';
             INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                        state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
             VALUES ('a',3,'catalog-a','inc-a',zeroblob(32),'updated script','{}',1,'[]',8,1,'3.0.0','archive-a3');",
        )?;
        marker.save(tx)
    }).unwrap();
    marker
}

fn marker_text(store: &Store) -> Option<String> {
    store
        .read(|conn| {
            Ok(conn
                .query_row("SELECT value FROM meta WHERE key=?1", [KEY], |r| r.get(0))
                .optional()?)
        })
        .unwrap()
}

fn assert_no_write_corrupt(store: &Store, inputs: Inputs<'_>, reason: &str) {
    let before = dump_entire_store(store);
    let writes = store.write_transactions_for_test();
    let error = prepare(store, inputs).unwrap_err();
    assert!(matches!(error, CoreError::Corrupt(_)), "{error}");
    assert!(error.to_string().contains(reason), "{error}");
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(store), before);
}

#[test]
fn preparation_records_baseline_and_resets_only_copied_catalog_progress() {
    let f = Fixture::new("catalog-prepare");
    let store = f.store();
    seed(store);
    let retained = || {
        store
            .read(|conn| {
                Ok([
                    dump(conn, "catalog_installs"),
                    dump(conn, "catalog_tool_policies"),
                    dump(conn, "outbox"),
                ])
            })
            .unwrap()
    };
    let before = retained();
    let summary = prepare(store, R1).unwrap();
    assert_eq!(retained(), before);
    assert_eq!(store.read(committed).unwrap(), (7, None));
    store
        .read(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT acked, use_rev, synced_rev, use_dirty FROM catalog_generation",
                    [],
                    |r| Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?
                    )),
                )?,
                (7, 5, 3, 1)
            );
            Ok(())
        })
        .unwrap();
    let marker = marker(store);
    assert_eq!(marker.run_id, R1.run_id);
    assert_eq!(marker.preparation_sequence, 7);
    assert_eq!(
        marker
            .baseline
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["a", "legacy"]
    );
    assert_eq!(marker.baseline["a"], a2());
    assert_eq!(marker.baseline["legacy"].catalog_semver, None);
    assert_eq!(marker.denials, BTreeSet::from([copied_pin()]));
    assert_eq!(marker.selection, None);
    assert_eq!(marker.confirmation, None);
    assert!(!marker_text(store).unwrap().contains("script"));
    assert!(matches!(store.restore_hold(), RestoreHold::Held(saved) if *saved == summary));
}

#[test]
fn future_row_generation_refuses_installed_and_historical_rows() {
    let f = Fixture::new("catalog-ahead");
    seed(f.store());
    exec(
        f.store(),
        "UPDATE catalog_installs SET generation=8 WHERE package='a' AND version=2;",
    );
    assert_no_write_corrupt(f.store(), R1, "row generation exceeds committed sequence");
    exec(
        f.store(),
        "UPDATE catalog_installs SET generation=7 WHERE package='a' AND version=2;",
    );
    exec(
        f.store(),
        "UPDATE catalog_installs SET generation=8 WHERE package='a' AND version=1;",
    );
    assert_no_write_corrupt(f.store(), R1, "row generation exceeds committed sequence");
}

#[test]
fn interruption_before_preparation_commit_rolls_back_binding_marker_and_progress() {
    let f = Fixture::new("catalog-preparation-rollback");
    let store = f.store();
    seed(store);
    // Fail after the marker INSERT, when the binding and ack reset have
    // already run but none of these writes should survive yet.
    exec(
        store,
        "CREATE TRIGGER stop_preparation AFTER INSERT ON meta
        WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT,'stop preparation'); END;",
    );
    let before = dump_entire_store(store);
    let error = prepare(store, R1).unwrap_err();
    assert!(error.to_string().contains("stop preparation"), "{error}");
    assert_eq!(dump_entire_store(store), before);
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    exec(store, "DROP TRIGGER stop_preparation");
    prepare(store, R1).unwrap();
    assert_eq!(marker(store).run_id, R1.run_id);
    assert_eq!(store.read(committed).unwrap(), (7, None));
}

#[test]
fn exact_repeat_keeps_progress_and_new_restore_keeps_the_original_baseline() {
    let f = Fixture::new("catalog-supersession");
    let store = f.store();
    seed(store);
    let summary = prepare(store, R1).unwrap();
    let advanced = advance(store);
    let before = dump_entire_store(store);
    let writes = store.write_transactions_for_test();
    assert_eq!(prepare(store, R1).unwrap(), summary);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(store), before);

    prepare(store, R2).unwrap();
    let reset = marker(store);
    assert_eq!(reset.run_id, R2.run_id);
    assert_eq!(reset.preparation_sequence, 8);
    assert_eq!(reset.baseline, advanced.baseline);
    assert_eq!(reset.baseline["a"], a2());
    assert_eq!(reset.denials, advanced.denials);
    assert_eq!(reset.selection, None);
    assert_eq!(reset.confirmation, None);
    assert_eq!(store.read(committed).unwrap(), (8, None));

    let mut previous_run = reset;
    previous_run.run_id = R1.run_id.into();
    store.write(|tx| previous_run.save(tx)).unwrap();
    assert_no_write_corrupt(store, R2, "different restore run");
}

#[test]
fn invalid_marker_is_not_a_valid_repeat_or_a_baseline_for_new_preparation() {
    let f = Fixture::new("catalog-invalid-marker");
    let store = f.store();
    seed(store);
    prepare(store, R1).unwrap();
    let older = marker(store);
    let latest = advance(store);
    for (sql, reason) in [
        (
            "DELETE FROM meta WHERE key='restore.catalog'",
            "missing marker",
        ),
        (
            "UPDATE meta SET value='{' WHERE key='restore.catalog'",
            "restore.catalog:",
        ),
        (
            "UPDATE meta SET value=x'7B7D' WHERE key='restore.catalog'",
            "expected JSON text",
        ),
        (
            "UPDATE meta SET value=json_set(value,'$.version',2) WHERE key='restore.catalog'",
            "unknown version",
        ),
        (
            "UPDATE meta SET value=json_set(value,'$.run_id','other') WHERE key='restore.catalog'",
            "different restore run",
        ),
        (
            "UPDATE meta SET value=json_set(value,'$.selection.sequence',7) WHERE key='restore.catalog'",
            "selection does not match",
        ),
        (
            "UPDATE meta SET value=json_set(value,'$.confirmation.id','other') WHERE key='restore.catalog'",
            "confirmation does not match",
        ),
        (
            "UPDATE meta SET value=json_set(value,'$.confirmation.packages.a.incarnation','other') WHERE key='restore.catalog'",
            "outside the selection",
        ),
        (
            "UPDATE meta SET value=json_insert(value,'$.denials[#]',json_object('item_id','catalog-a','catalog_semver','3.0.0','archive_sha256','archive-a3')) WHERE key='restore.catalog'",
            "includes a denied identity",
        ),
    ] {
        store.write(|tx| latest.save(tx)).unwrap();
        exec(store, sql);
        assert_no_write_corrupt(store, R1, reason);
        assert_no_write_corrupt(store, R2, reason);
    }
    store.write(|tx| older.save(tx)).unwrap();
    assert_no_write_corrupt(store, R1, "missing selection for catalog progress");
    assert_no_write_corrupt(store, R2, "missing selection for catalog progress");
    store.write(|tx| latest.save(tx)).unwrap();
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=15 WHERE package='a' AND version=3;",
    );
    assert_no_write_corrupt(store, R1, "includes a denied identity");
}

#[test]
fn committed_empty_selection_is_distinct_from_no_selection() {
    let f = Fixture::new("catalog-empty-selection");
    let store = f.store();
    let summary = prepare(store, R1).unwrap();
    let mut empty = marker(store);
    assert_eq!(empty.selection, None);
    empty.selection = Some(Selection {
        id: "empty".into(),
        sequence: 1,
        packages: BTreeMap::new(),
        pending_withdrawals: BTreeSet::new(),
    });
    store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE catalog_generation SET committed=1, acked=1, committed_id='empty';",
            )?;
            empty.save(tx)
        })
        .unwrap();
    assert_eq!(marker(store), empty);
    assert_eq!(prepare(store, R1).unwrap(), summary);
}

fn open(f: &Fixture) -> Result<Store> {
    Store::open_serving(f.root().join("core.db"), Durability::throwaway())
}

const REFUSE_CLEAR: &str = "CREATE TRIGGER stop_confirmation_clear BEFORE UPDATE ON meta
    WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT,'stop confirmation clear'); END;";

#[test]
fn serving_open_clears_only_confirmation_and_does_not_need_a_worker() {
    let mut f = Fixture::new("catalog-open-clear");
    seed(f.store());
    let summary = prepare(f.store(), R1).unwrap();
    let mut expected = advance(f.store());
    expected.confirmation = None;
    drop(f.take_reopened());
    let serving = open(&f).unwrap();
    assert!(matches!(serving.restore_hold(), RestoreHold::Held(saved) if *saved == summary));
    assert_eq!(marker(&serving), expected);

    exec(&serving, REFUSE_CLEAR);
    drop(serving);
    assert_eq!(marker(&open(&f).unwrap()), expected);
}

#[test]
fn failed_confirmation_clear_fails_serving_open_and_rolls_back_identity() {
    let mut f = Fixture::new("catalog-open-rollback");
    seed(f.store());
    prepare(f.store(), R1).unwrap();
    let confirmed = advance(f.store());
    exec(f.store(), REFUSE_CLEAR);
    let staged = f.take_reopened();
    let identity = |store: &Store| store.read(|conn| Ok(dump(conn, "meta"))).unwrap();
    let before = identity(&staged);
    drop(staged);
    let error = open(&f).map(|_| ()).unwrap_err();
    assert!(
        error.to_string().contains("stop confirmation clear"),
        "{error}"
    );
    let inspection = Store::open(f.root().join("core.db"), Durability::throwaway()).unwrap();
    assert_eq!(identity(&inspection), before);
    assert_eq!(marker(&inspection), confirmed);
}

#[test]
fn missing_malformed_or_stale_marker_does_not_stop_held_program_handling() {
    for sql in [
        "DELETE FROM meta WHERE key='restore.catalog'",
        "UPDATE meta SET value='{' WHERE key='restore.catalog'",
        "UPDATE catalog_generation SET committed=9, committed_id='later-than-marker'",
        "UPDATE catalog_generation SET committed='unreadable-progress'",
    ] {
        let mut f = Fixture::new("catalog-held-programs");
        seed(f.store());
        let summary = prepare(f.store(), R1).unwrap();
        advance(f.store());
        exec(f.store(), sql);
        let staged = f.take_reopened();
        let before = marker_text(&staged);
        drop(staged);
        let serving = open(&f).unwrap();
        assert!(matches!(serving.restore_hold(), RestoreHold::Held(saved) if *saved == summary));
        serving
            .write(|tx| {
                assert!(programs::insert_run(
                    tx,
                    &new_program("local-run", 30_000),
                    None
                )?);
                Ok(())
            })
            .unwrap();
        assert_eq!(serving.read(programs::running_runs).unwrap(), ["local-run"]);
        assert_eq!(marker_text(&serving), before);
    }
}

#[test]
fn ordinary_open_ignores_marker_and_new_preparation_rebases_but_keeps_denials() {
    for malformed in [false, true] {
        let mut f = Fixture::new("catalog-released");
        seed(f.store());
        prepare(f.store(), R1).unwrap();
        let old = advance(f.store());
        // A release removes the binding but does not remove Catalog denials.
        f.store()
            .write(|tx| {
                tx.execute(
                    "DELETE FROM meta WHERE key IN (?1, 'restore.local_initialization')",
                    [MARKER_KEY],
                )?;
                Ok(())
            })
            .unwrap();
        if malformed {
            exec(
                f.store(),
                "UPDATE meta SET value='{' WHERE key='restore.catalog'",
            );
        }
        let text = marker_text(f.store());
        drop(f.take_reopened());
        let ordinary = open(&f).unwrap();
        assert!(matches!(ordinary.restore_hold(), RestoreHold::Absent));
        assert_eq!(marker_text(&ordinary), text);
        assert_eq!(
            ordinary.read(committed).unwrap(),
            (8, Some("local-g".into()))
        );
        if malformed {
            assert_no_write_corrupt(&ordinary, R2, "restore.catalog:");
        } else {
            prepare(&ordinary, R2).unwrap();
            let prepared = marker(&ordinary);
            assert_eq!(prepared.baseline["a"].version, 3);
            assert_eq!(
                prepared.baseline["a"].archive_sha256.as_deref(),
                Some("archive-a3")
            );
            assert_eq!(prepared.denials, old.denials);
            assert_eq!(prepared.selection, None);
            assert_eq!(prepared.confirmation, None);
        }
    }
}
