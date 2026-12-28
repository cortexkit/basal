use super::*;
use crate::catalog_consumer::held::release::set::{CatalogPackageEvidence, CatalogSet};
use crate::restore_at_rest::catalog::HELD_MARKER_LOADS;

const PINS: [(&str, Option<u32>); 2] = [("example--a", Some(1)), ("example--b", Some(1))];

fn set_fixture() -> TempStore {
    let f = temp_store();
    f.store
        .write(|tx| {
            for name in ["a", "b", "omitted"] {
                install(tx, name, 0)?;
            }
            Ok(())
        })
        .unwrap();
    prepare_restore(&f.store, f.dir.path());
    f
}

fn read_set<'a>(
    store: &Store,
    pins: impl IntoIterator<Item = (&'a str, Option<u32>)>,
) -> Result<CatalogSet> {
    store.read(|conn| {
        let epoch = store.capture_held_catalog_epoch();
        let tx = conn.unchecked_transaction()?;
        let Evidence::Held(binding) = load_binding(&tx)? else {
            panic!("expected a held binding");
        };
        store.held_catalog_set(&tx, &binding, epoch, None, pins)
    })
}

fn facts(set: CatalogSet) -> BTreeMap<(String, Option<u32>), CatalogPackageEvidence> {
    match set {
        CatalogSet::Available(facts) => facts,
        CatalogSet::Unavailable(_) => panic!("expected available marker evidence"),
    }
}

fn assert_no_positives(store: &Store) {
    let entries = facts(read_set(store, PINS).unwrap());
    assert_eq!(entries.len(), 2);
    assert!(entries.values().all(|entry| !entry.qualified));
}

#[test]
fn one_marker_load_and_one_selection_pass_for_all_pins() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    refresh(store, &active_read(), false);

    let loads = HELD_MARKER_LOADS.get();
    let passes = SELECTED_ROWS_PASSES.get();
    let entries = facts(
        read_set(
            store,
            PINS.into_iter()
                .chain([("example--a", None), ("example--a", Some(2)), PINS[0]]),
        )
        .unwrap(),
    );
    assert_eq!(HELD_MARKER_LOADS.get() - loads, 1);
    assert_eq!(SELECTED_ROWS_PASSES.get() - passes, 1);
    assert_eq!(entries.len(), 4);
    for (name, version) in PINS {
        let expected = identity(name.strip_prefix("example--").unwrap());
        assert_eq!(
            entries[&(name.into(), version)],
            CatalogPackageEvidence {
                baseline: Some(expected.clone()),
                pinned: Some(expected.clone()),
                selected: Some(expected),
                denied: false,
                withdrawn: false,
                qualified: true,
            }
        );
    }
    for version in [None, Some(2)] {
        let entry = &entries[&("example--a".into(), version)];
        assert_eq!(entry.baseline, Some(identity("a")));
        assert_eq!(entry.selected, Some(identity("a")));
        assert_eq!(entry.pinned, None);
        assert!(!entry.qualified);
    }
}

#[test]
fn an_active_replacement_cannot_qualify_as_the_unchanged_baseline() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    store
        .write(|tx| {
            let mut marker = load_state(tx)?.unwrap().marker;
            let replacement = marker
                .selection
                .as_mut()
                .unwrap()
                .packages
                .get_mut("example--a")
                .unwrap();
            replacement.version = 2;
            tx.execute(
                "UPDATE catalog_installs SET version=2 WHERE package='example--a'",
                [],
            )?;
            marker.save(tx)
        })
        .unwrap();
    refresh(store, &active_read(), false);
    let entries = facts(read_set(store, [("example--a", Some(2)), PINS[1]]).unwrap());
    let replacement = PackageIdentity {
        version: 2,
        ..identity("a")
    };
    assert_eq!(
        store
            .read(|conn| store.held_catalog_qualification(conn, INPUTS.run_id, &replacement))
            .unwrap(),
        Qualification::Qualified(ReleaseGeneration {
            id: "G".into(),
            sequence: 1
        }),
    );
    let a = &entries[&("example--a".into(), Some(2))];
    assert_eq!(a.baseline, Some(identity("a")));
    assert_eq!(a.selected.as_ref(), Some(&replacement));
    assert_eq!(a.pinned, a.selected);
    assert!(!a.qualified);
    assert!(entries[&("example--b".into(), Some(1))].qualified);
}

#[test]
fn only_current_confirmed_evidence_can_qualify_the_set() {
    let f = set_fixture();
    let store = &f.store;
    let entries = facts(read_set(store, PINS).unwrap());
    assert!(
        entries
            .values()
            .all(|e| e.baseline == e.pinned && e.selected.is_none() && !e.qualified)
    );
    commit_selection(store, 1, "G", &["a", "b"]);
    assert_no_positives(store);

    let active = active_read();
    for (field, state) in [
        ("state", "ready"),
        ("state", "locked"),
        ("generation_id", "old"),
    ] {
        refresh(store, &active, false);
        assert!(
            facts(read_set(store, PINS).unwrap())
                .values()
                .all(|e| e.qualified)
        );
        let mut read = active.clone();
        read["active"][field] = json!(state);
        refresh(store, &read, false);
        assert_no_positives(store);
    }
    refresh(store, &active, false);
    let mut pending = active.clone();
    let mut ready = active["active"].clone();
    ready["generation_id"] = json!("next");
    pending["ready"] = json!([ready]);
    refresh(store, &pending, false);
    assert_no_positives(store);

    refresh(store, &active, false);
    store.mark_held_catalog_evidence_unsaved();
    assert!(marker(store).confirmation.is_some());
    assert_no_positives(store);
}

#[test]
fn withdrawn_catalog_status_is_distinct_from_a_pending_withdrawal() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    let mut read = active_read();
    read["active"]["pinned_status"] = json!([
        {"name":"@example/a", "version":"1.0.0", "state":"withdrawn"},
        {"name":"@example/b", "version":"1.0.0", "state":"unknown"}
    ]);
    refresh(store, &read, false);
    store
        .write(|tx| {
            let mut marker = load_state(tx)?.unwrap().marker;
            marker.denials.insert(denied_pin("b"));
            marker.save(tx)
        })
        .unwrap();
    let entries = facts(
        read_set(
            store,
            PINS.into_iter().chain([("example--omitted", Some(1))]),
        )
        .unwrap(),
    );
    let a = &entries[&("example--a".into(), Some(1))];
    assert!(a.qualified && !a.withdrawn && !a.denied);
    let b = &entries[&("example--b".into(), Some(1))];
    assert!(!b.qualified && !b.withdrawn && b.denied);
    let omitted = &entries[&("example--omitted".into(), Some(1))];
    assert!(!omitted.qualified && omitted.withdrawn && !omitted.denied);
    assert_eq!(omitted.baseline, Some(identity("omitted")));
    assert_eq!(omitted.pinned, omitted.baseline);
    assert_eq!(omitted.selected, None);
}

#[test]
fn older_snapshot_cannot_qualify_after_confirmation_is_lost_and_replaced() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    refresh(store, &active_read(), false);

    let conn = Connection::open(f.dir.path().join("core.db")).unwrap();
    let epoch = store.capture_held_catalog_epoch();
    let tx = conn.unchecked_transaction().unwrap();
    let Evidence::Held(binding) = load_binding(&tx).unwrap() else {
        panic!("expected a held binding");
    };
    assert!(
        facts(
            store
                .held_catalog_set(&tx, &binding, epoch, None, PINS)
                .unwrap()
        )
        .values()
        .all(|e| e.qualified)
    );

    refresh(store, &Value::Null, false);
    assert_no_positives(store);
    commit_selection(store, 2, "H", &["a", "b"]);
    let mut active = active_read();
    active["active"]["generation_id"] = json!("H");
    refresh(store, &active, false);
    assert!(
        facts(read_set(store, PINS).unwrap())
            .values()
            .all(|e| e.qualified)
    );
    assert!(
        facts(
            store
                .held_catalog_set(&tx, &binding, epoch, None, PINS)
                .unwrap()
        )
        .values()
        .all(|e| !e.qualified)
    );
}

#[test]
fn shared_selection_proof_fails_without_repair_when_a_row_disappears() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    refresh(store, &active_read(), false);
    let before = marker(store);
    assert!(before.confirmation.is_some());
    exec(
        store,
        "DELETE FROM catalog_installs WHERE package='example--b'",
    );
    let entries = facts(read_set(store, PINS).unwrap());
    assert!(entries.values().all(|e| !e.qualified));
    assert_eq!(
        entries[&("example--a".into(), Some(1))].pinned,
        Some(identity("a"))
    );
    let b = &entries[&("example--b".into(), Some(1))];
    assert_eq!(b.pinned, None);
    assert_eq!(b.selected, Some(identity("b")));
    assert_eq!(marker(store), before);
}

fn assert_unavailable(store: &Store, revoked_a: bool) {
    let CatalogSet::Unavailable(entries) = read_set(store, PINS).unwrap() else {
        panic!("expected unavailable marker evidence");
    };
    assert_eq!(entries.len(), 2);
    for (name, pin) in [("a", PINS[0]), ("b", PINS[1])] {
        assert_eq!(
            entries[&(pin.0.into(), pin.1)],
            CatalogPackageEvidence {
                baseline: None,
                pinned: Some(identity(name)),
                selected: None,
                denied: name == "a" && revoked_a,
                withdrawn: false,
                qualified: false,
            }
        );
    }
}

#[test]
fn direct_revocation_contradicts_the_confirmation() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    refresh(store, &active_read(), false);
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=100 WHERE package='example--a'",
    );
    assert_unavailable(store, true);
    assert_eq!(
        store
            .read(|conn| store.held_catalog_qualification(conn, INPUTS.run_id, &identity("b")))
            .unwrap(),
        Qualification::EvidenceUnavailable(ReleaseEvidenceError::MissingOrInvalid),
    );
}

#[test]
fn damaged_marker_or_progress_is_unavailable_not_an_empty_set() {
    let f = set_fixture();
    let store = &f.store;
    commit_selection(store, 1, "G", &["a", "b"]);
    refresh(store, &active_read(), false);
    let valid = marker(store);
    for sql in [
        "DELETE FROM meta WHERE key='restore.catalog'",
        "UPDATE meta SET value='not JSON' WHERE key='restore.catalog'",
        "UPDATE meta SET value=json_set(value, '$.version', 200) WHERE key='restore.catalog'",
        "UPDATE meta SET value=json_set(value, '$.run_id', 'another') WHERE key='restore.catalog'",
    ] {
        exec(store, sql);
        assert_unavailable(store, false);
        store.write(|tx| valid.save(tx)).unwrap();
    }
    exec(
        store,
        "UPDATE catalog_generation SET committed='invalid-sequence'",
    );
    assert_unavailable(store, false);
    exec(store, "DELETE FROM catalog_generation");
    assert_unavailable(store, false);
}

#[test]
fn binding_errors_are_not_catalog_unavailability() {
    let f = set_fixture();
    exec(
        &f.store,
        "UPDATE meta SET value='{}' WHERE key='restore.at_rest'",
    );
    assert!(matches!(
        read_set(&f.store, PINS),
        Err(CoreError::Corrupt(_))
    ));
}

#[test]
fn sqlite_failures_from_marker_or_pin_reads_fail_the_whole_set() {
    for table in ["catalog_generation", "catalog_installs"] {
        let f = set_fixture();
        let result = f.store.write(|tx| {
            let epoch = f.store.capture_held_catalog_epoch();
            let Evidence::Held(binding) = load_binding(tx)? else {
                panic!("expected a held binding");
            };
            tx.execute_batch(&format!("ALTER TABLE {table} RENAME TO inaccessible"))?;
            f.store.held_catalog_set(tx, &binding, epoch, None, PINS)
        });
        assert!(
            matches!(result, Err(CoreError::Store(message)) if message.contains("no such table"))
        );
    }
}

#[test]
fn malformed_pinned_identity_fails_the_set_without_stored_text() {
    let f = set_fixture();
    exec(
        &f.store,
        "UPDATE catalog_installs SET incarnation=X'626164' WHERE package='example--b'",
    );
    assert_eq!(
        read_set(&f.store, PINS),
        Err(CoreError::Corrupt("invalid stored Catalog pin".into())),
    );
}
