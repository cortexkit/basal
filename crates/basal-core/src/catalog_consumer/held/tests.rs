use std::sync::mpsc;

use serde_json::json;

use super::release::{Qualification, ReleaseEvidenceError, ReleaseGeneration};
use super::*;
use crate::codemode::store::tests::{TempStore, prepare_restore, temp_store};
use crate::restore_at_rest::{Inputs, prepare};
use crate::{Durability, RestoreHold};

mod release;
mod set_read;

const INPUTS: Inputs<'static> = Inputs {
    run_id: "copy",
    this_computer: false,
    restored_at_ms: 100,
    read_at_ms: 101,
};

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn identity(name: &str) -> PackageIdentity {
    PackageIdentity {
        package: format!("example--{name}"),
        item_id: format!("@example/{name}"),
        version: 1,
        catalog_semver: Some("1.0.0".into()),
        incarnation: format!("inc-{name}"),
        code_hash: [1; 32],
        archive_sha256: Some(format!("archive-{name}")),
    }
}

fn install(tx: &Transaction<'_>, name: &str, sequence: i64) -> Result<()> {
    let identity = identity(name);
    tx.execute(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
         VALUES (?1,1,?2,?3,?4,'test script','{}',1,'[]',?5,1,'1.0.0',?6)
         ON CONFLICT(package, version) DO UPDATE SET generation=excluded.generation",
        params![identity.package, identity.item_id, identity.incarnation, identity.code_hash,
            sequence, identity.archive_sha256],
    )?;
    Ok(())
}

fn fixture() -> TempStore {
    let fixture = temp_store();
    fixture
        .store
        .write(|tx| {
            install(tx, "omitted", 0)?;
            Ok(())
        })
        .unwrap();
    prepare_restore(&fixture.store, fixture.dir.path());
    commit_selection(&fixture.store, 1, "G", &["a", "b"]);
    fixture
}

fn commit_selection(store: &Store, sequence: i64, id: &str, names: &[&str]) {
    store
        .write(|tx| {
            let mut marker = load_state(tx)?.unwrap().marker;
            let packages = names
                .iter()
                .map(|name| {
                    let identity = identity(name);
                    (identity.package.clone(), identity)
                })
                .collect::<BTreeMap<_, _>>();
            let mut pending_withdrawals = marker
                .selection
                .take()
                .map_or_else(BTreeSet::new, |s| s.pending_withdrawals);
            pending_withdrawals.retain(|name| !packages.contains_key(name));
            marker.selection = Some(Selection {
                id: id.into(),
                sequence,
                packages,
                pending_withdrawals,
            });
            marker.confirmation = None;
            for name in names {
                install(tx, name, sequence)?;
            }
            tx.execute(
                "UPDATE catalog_generation SET committed=?1, committed_id=?2",
                params![sequence, id],
            )?;
            marker.save(tx)
        })
        .unwrap();
}

fn flow(name: &str, root: bool) -> Value {
    let identity = identity(name);
    json!({
        "kind": "flow", "name": identity.item_id, "version": identity.catalog_semver,
        "root": root, "incarnation": identity.incarnation, "archive_sha256": identity.archive_sha256,
        "manifest_sha256": "manifest-digest"
    })
}

fn active_read() -> Value {
    json!({
        "generation": 42,
        "active": {"generation_id": "G", "state": "active", "consumers": ["basal"],
            "closure": [flow("a", true), flow("b", false)]},
        "ready": [], "locked": [{"name": "@example/a", "incarnation": "inc-a"}]
    })
}

fn refresh(store: &Store, read: &Value, omissions_held: bool) -> EvidenceWrite {
    let expected = store.held_catalog_progress().unwrap().unwrap();
    store.mark_held_catalog_evidence_unsaved();
    store
        .record_held_catalog_evidence(&expected, &GenerationEvidence::decode(read), omissions_held)
        .unwrap()
}

fn marker(store: &Store) -> Marker {
    store
        .read(|conn| Ok(load_state(conn)?.unwrap().marker))
        .unwrap()
}

fn confirmed(store: &Store) -> Vec<String> {
    store
        .read(|conn| {
            Ok(store
                .read_held_catalog_state(conn)?
                .unwrap()
                .marker
                .confirmation
                .map_or_else(Vec::new, |active| active.packages.into_keys().collect()))
        })
        .unwrap()
}

fn denied_pin(name: &str) -> DeniedPin {
    identity(name).pin().unwrap()
}

#[test]
fn whole_read_requires_current_complete_active_evidence() {
    let f = fixture();
    let store = &f.store;
    for (field, bad) in [
        ("generation_id", json!("H")),
        ("consumers", json!(null)),
        ("consumers", json!(["other"])),
        ("consumers", json!(["basal", 0])),
        ("state", json!("ready")),
        ("state", json!("locked")),
        ("state", json!("degraded")),
        ("closure", json!({})),
        ("closure", json!([flow("a", true)])),
        (
            "closure",
            json!([flow("a", true), flow("b", false), flow("extra", false)]),
        ),
        ("closure", json!([flow("a", true), flow("a", true)])),
        ("pinned_status", json!(false)),
    ] {
        refresh(store, &active_read(), true);
        assert_eq!(confirmed(store), ["example--a", "example--b"]);
        let mut bad_read = active_read();
        bad_read["active"][field] = bad;
        refresh(store, &bad_read, false);
        assert!(confirmed(store).is_empty(), "{bad_read}");
    }
    for (pointer, value) in [
        ("/active/closure/0/archive_sha256", json!("not-the-pin")),
        ("/active/closure/0/version", json!("2.0.0")),
        ("/active/closure/0/kind", json!(null)),
        ("/active/closure/0/root", json!(null)),
        ("/active/closure/0/name", json!("not-mappable")),
        ("/locked", json!(null)),
        ("/locked/0/name", json!(false)),
        ("/ready", json!(null)),
        ("/ready", json!([false])),
        ("/ready", json!([{"closure": []}])),
        (
            "/ready",
            json!([{"generation_id":"H", "closure":[flow("a", true), flow("b", false)]}]),
        ),
        ("/ready", json!([{"generation_id":"H", "closure":false}])),
        ("/ready", json!([{"generation_id":"G", "closure":[]} ])),
    ] {
        refresh(store, &active_read(), true);
        assert_eq!(confirmed(store), ["example--a", "example--b"]);
        let mut bad_read = active_read();
        *bad_read.pointer_mut(pointer).unwrap() = value;
        refresh(store, &bad_read, false);
        assert!(confirmed(store).is_empty(), "{bad_read}");
    }
    let mut both = active_read();
    both["ready"] = json!([both["active"]]);
    refresh(store, &both, false);
    assert_eq!(confirmed(store), ["example--a", "example--b"]);
    both["ready"] = json!([both["active"], both["active"]]);
    refresh(store, &both, false);
    assert!(confirmed(store).is_empty());

    for sql in [
        "UPDATE catalog_installs SET code_hash=zeroblob(32) WHERE package='example--b'",
        "UPDATE catalog_installs SET generation=0 WHERE package='example--b'",
        "DELETE FROM catalog_installs WHERE package='example--b'",
        "UPDATE catalog_installs SET generation=1 WHERE package='example--omitted'",
    ] {
        let f = fixture();
        refresh(&f.store, &active_read(), true);
        exec(&f.store, sql);
        refresh(&f.store, &active_read(), false);
        assert!(confirmed(&f.store).is_empty(), "{sql}");
        assert!(
            marker(&f.store)
                .selection
                .unwrap()
                .pending_withdrawals
                .is_empty()
        );
    }
}

#[test]
fn incarnation_conflicts_withhold_only_their_own_package() {
    let f = fixture();
    let store = &f.store;
    let cases = [
        (
            "inc-a",
            "inc-a",
            "inc-b",
            None,
            vec!["example--a", "example--b"],
        ),
        (
            "inc-a",
            "inc-a",
            "",
            Some("inc-b"),
            vec!["example--a", "example--b"],
        ),
        ("other", "inc-a", "inc-b", None, vec!["example--b"]),
        ("", "inc-a", "inc-b", None, vec!["example--b"]),
        ("inc-a", "", "inc-b", None, vec!["example--b"]),
        ("inc-a", "inc-a", "inc-b", Some("other"), vec!["example--a"]),
        ("inc-a", "inc-a", "", None, vec!["example--a"]),
    ];
    for (a_flow, a_lock, b_flow, b_lock, expected) in cases {
        let mut read = active_read();
        read["active"]["closure"][0]["incarnation"] = json!(a_flow);
        read["active"]["closure"][1]["incarnation"] = json!(b_flow);
        read["locked"][0]["incarnation"] = json!(a_lock);
        if let Some(lock) = b_lock {
            read["locked"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name": "@example/b", "incarnation": lock}));
        }
        refresh(store, &read, false);
        assert_eq!(confirmed(store), expected, "{read}");
    }
    let mut read = active_read();
    read["locked"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "@example/a", "incarnation": "other"}));
    refresh(store, &read, false);
    assert_eq!(confirmed(store), ["example--b"]);
}

#[test]
fn pin_table_keeps_uncertainty_separate_from_durable_denial() {
    let f = fixture();
    let store = &f.store;
    for (state, expected) in [
        (json!("withdrawn"), vec!["example--a", "example--b"]),
        (json!("revoked"), vec!["example--b"]),
        (json!("tombstoned"), vec!["example--b"]),
        (json!("unknown-state"), vec!["example--b"]),
        (json!({"bad": 4}), vec!["example--b"]),
    ] {
        let mut read = active_read();
        read["active"]["pinned_status"] =
            json!([{"name":"@example/a", "version":"1.0.0", "state":state}]);
        refresh(store, &read, false);
        assert_eq!(confirmed(store), expected);
        assert!(marker(store).denials.is_empty());
    }
    let mut read = active_read();
    read["active"]["pinned_status"] = json!([{"version":"1.0.0", "state":"withdrawn"}]);
    refresh(store, &read, false);
    assert!(confirmed(store).is_empty());

    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["pinned_status"] = json!([]);
    refresh(store, &read, false);
    assert!(confirmed(store).is_empty());

    read["active"]["pinned_status"] =
        json!([{"name":"@example/a", "version":"1.0.0", "state":"revoked"}]);
    read["active"]["error"]["code"] = json!("other");
    refresh(store, &read, false);
    assert!(confirmed(store).is_empty());
    assert!(marker(store).denials.is_empty());
    read["active"]["error"]["code"] = json!("pinned_revoked");
    read["active"]["pinned_status"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"@example/missing", "version":"1.0.0", "state":"revoked"}));
    refresh(store, &read, false);
    assert!(confirmed(store).is_empty());
    assert_eq!(marker(store).denials, BTreeSet::from([denied_pin("a")]));
    read["active"]["pinned_status"]
        .as_array_mut()
        .unwrap()
        .pop();
    refresh(store, &read, false);
    assert_eq!(confirmed(store), ["example--b"]);
    assert_eq!(marker(store).denials, BTreeSet::from([denied_pin("a")]));
    refresh(store, &active_read(), false);
    assert_eq!(confirmed(store), ["example--b"]);
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=4 WHERE package='example--b'",
    );
    // Record a new selection first; a marker purporting to confirm an already
    // revoked row is invalid and must not be repaired at serving time.
    let invalid = store.held_catalog_progress().unwrap();
    assert!(invalid.is_none());
}

#[test]
fn denials_survive_bad_neighbors_failure_restart_and_a_new_incarnation() {
    let TempStore { store, dir } = fixture();
    let mut read = active_read();
    read["active"]["generation_id"] = json!("other");
    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["closure"] = json!([flow("outside", false), {"kind":"flow"}]);
    read["active"]["pinned_status"] = json!([
        false,
        {"name":"@example/outside", "version":"1.0.0", "state":"tombstoned"},
        {"name":"@example/unrelated", "version":"1.0.0", "state":"revoked"}
    ]);
    read["ready"] = json!([{"closure": false}]);
    refresh(&store, &read, false);
    assert_eq!(
        marker(&store).denials,
        BTreeSet::from([denied_pin("outside")])
    );
    refresh(&store, &Value::Null, false);
    drop(store);

    let store = Store::open_serving(dir.path().join("core.db"), Durability::throwaway()).unwrap();
    assert_eq!(
        marker(&store).denials,
        BTreeSet::from([denied_pin("outside")])
    );
    commit_selection(&store, 2, "H", &["outside", "b"]);
    store.write(|tx| {
        let mut marker = load_state(tx)?.unwrap().marker;
        marker.selection.as_mut().unwrap().packages.get_mut("example--outside").unwrap().incarnation = "new-inc".into();
        tx.execute("UPDATE catalog_installs SET incarnation='new-inc' WHERE package='example--outside'", [])?;
        marker.save(tx)
    }).unwrap();
    let mut outside = flow("outside", false);
    outside["incarnation"] = json!("new-inc");
    let read = json!({
        "generation": 43,
        "active":{"generation_id":"H", "state":"active", "consumers":["basal"], "closure":[outside, flow("b", false)]},
        "ready":[], "locked":[]
    });
    refresh(&store, &read, false);
    assert_eq!(confirmed(&store), ["example--b"]);
    let revoked: i64 = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT count(*) FROM catalog_installs WHERE revoked_at IS NOT NULL",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(revoked, 0);
}

#[test]
fn a_revoked_row_is_denied_even_if_the_pin_changes_or_the_store_reopens() {
    let TempStore { store, dir } = fixture();
    exec(
        &store,
        "UPDATE catalog_installs SET revoked_at=4 WHERE package='example--a'",
    );
    refresh(&store, &active_read(), false);
    assert_eq!(confirmed(&store), ["example--b"]);
    drop(store);
    let store = Store::open_serving(dir.path().join("core.db"), Durability::throwaway()).unwrap();
    assert!(confirmed(&store).is_empty());
    let mut read = active_read();
    store
        .write(|tx| {
            let mut marker = load_state(tx)?.unwrap().marker;
            marker.denials.insert(denied_pin("a"));
            marker
                .selection
                .as_mut()
                .unwrap()
                .packages
                .get_mut("example--a")
                .unwrap()
                .archive_sha256 = Some("new-pin".into());
            tx.execute(
                "UPDATE catalog_installs SET archive_sha256='new-pin' WHERE package='example--a'",
                [],
            )?;
            marker.save(tx)
        })
        .unwrap();
    read["active"]["closure"][0]["archive_sha256"] = json!("new-pin");
    refresh(&store, &read, false);
    assert_eq!(confirmed(&store), ["example--b"]);
    assert_eq!(marker(&store).denials, BTreeSet::from([denied_pin("a")]));
}

fn withdrawn(store: &Store) -> BTreeSet<String> {
    marker(store).selection.unwrap().pending_withdrawals
}

#[test]
fn unreadable_journal_generation_cannot_confirm_withdraw_or_match_ready() {
    let f = fixture();
    let store = &f.store;
    let valid = active_read();
    let selection = marker(store).selection.unwrap();
    for generation in [
        None,
        Some(json!(null)),
        Some(json!("42")),
        Some(json!(42.5)),
        Some(json!(i64::MAX as u64 + 1)),
    ] {
        refresh(store, &valid, true);
        assert_eq!(confirmed(store), ["example--a", "example--b"]);
        let mut read = valid.clone();
        if let Some(generation) = generation {
            read["generation"] = generation;
        } else {
            read.as_object_mut().unwrap().remove("generation");
        }
        refresh(store, &read, false);
        assert_eq!(
            confirmed(store),
            Vec::<String>::new(),
            "unreadable journal generation retained confirmation"
        );
        assert!(withdrawn(store).is_empty());

        read["ready"] = json!([valid["active"]]);
        assert!(!GenerationEvidence::decode(&read).ready_matches_selection(&selection));
    }
    refresh(store, &valid, false);
    assert_eq!(
        withdrawn(store),
        BTreeSet::from(["example--omitted".into()])
    );
    let mut valid = valid;
    valid["ready"] = json!([valid["active"]]);
    assert!(GenerationEvidence::decode(&valid).ready_matches_selection(&selection));
}

#[test]
fn withdrawals_need_definitive_omission_and_do_not_detach_packages() {
    let TempStore { store, dir } = fixture();
    let mut read = active_read();
    let mut ready = read["active"].clone();
    ready["generation_id"] = json!("H");
    let mut protects = ready.clone();
    protects["closure"]
        .as_array_mut()
        .unwrap()
        .push(flow("omitted", false));
    let mut active_with_different_pin = read["active"].clone();
    active_with_different_pin["closure"][0]["archive_sha256"] = json!("different-pin");
    for (field, bad) in [
        ("ready", json!([ready.clone(), protects])),
        ("ready", json!([false])),
        ("locked", json!(null)),
        (
            "locked",
            json!([{"name":"@example/omitted", "incarnation":"old-inc"}]),
        ),
        ("active", json!(null)),
        ("active", active_with_different_pin),
    ] {
        let mut guarded_read = read.clone();
        guarded_read[field] = bad;
        refresh(&store, &guarded_read, false);
        assert!(withdrawn(&store).is_empty(), "{guarded_read}");
    }
    // Both closures omit the old flow, and degraded remains in force even
    // when it is not one of the states that can confirm packages.
    read["ready"] = json!([ready]);
    read["active"]["state"] = json!("degraded");
    assert_eq!(
        refresh(&store, &read, true),
        EvidenceWrite::Saved { omissions_held: 1 }
    );
    assert!(withdrawn(&store).is_empty());
    refresh(&store, &read, false);
    let expected = BTreeSet::from(["example--omitted".to_owned()]);
    assert_eq!(withdrawn(&store), expected);
    assert!(confirmed(&store).is_empty());
    refresh(&store, &Value::Null, false);
    assert_eq!(withdrawn(&store), expected);
    commit_selection(&store, 2, "H", &["a", "b"]);
    drop(store);
    let store = Store::open_serving(dir.path().join("core.db"), Durability::throwaway()).unwrap();
    assert_eq!(withdrawn(&store), expected);
    let installed: bool = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT installed FROM catalog_installs WHERE package='example--omitted'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert!(installed);
    commit_selection(&store, 3, "I", &["omitted"]);
    assert!(withdrawn(&store).is_empty());
}

#[test]
fn failed_or_stale_evidence_write_keeps_confirmation_suppressed_until_saved() {
    let f = fixture();
    let store = &f.store;
    let expected = store.held_catalog_progress().unwrap().unwrap();
    refresh(store, &active_read(), false);
    assert_eq!(confirmed(store), ["example--a", "example--b"]);
    store.mark_held_catalog_evidence_unsaved();
    store
        .write(|tx| {
            assert!(load_state(tx)?.unwrap().marker.confirmation.is_some());
            assert!(
                store
                    .read_held_catalog_state(tx)?
                    .unwrap()
                    .marker
                    .confirmation
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
    exec(
        store,
        "CREATE TRIGGER refuse_evidence BEFORE UPDATE OF value ON meta
                WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT, 'evidence blocked'); END",
    );
    let unreadable_target = json!({
        "active":{"state":"degraded", "error":{"code":"pinned_revoked"},
            "closure":[flow("outside", false)],
            "pinned_status":[{"name":"@example/outside", "version":"1.0.0", "state":"revoked"}]},
        "ready":[null]
    });
    let denial = GenerationEvidence::decode(&unreadable_target);
    let error = store
        .record_held_catalog_evidence(&expected, &denial, false)
        .unwrap_err();
    assert!(error.to_string().contains("evidence blocked"), "{error}");
    assert!(marker(store).confirmation.is_some());
    assert!(marker(store).denials.is_empty());
    assert!(confirmed(store).is_empty());
    exec(store, "DROP TRIGGER refuse_evidence");
    assert_eq!(
        store
            .record_held_catalog_evidence(&expected, &denial, false)
            .unwrap(),
        EvidenceWrite::Saved { omissions_held: 0 }
    );
    assert!(marker(store).confirmation.is_none());
    assert_eq!(
        marker(store).denials,
        BTreeSet::from([denied_pin("outside")])
    );

    commit_selection(store, 2, "H", &["a", "b"]);
    let mut new_read = active_read();
    new_read["active"]["generation_id"] = json!("H");
    refresh(store, &new_read, false);
    let original = marker(store);
    store.mark_held_catalog_evidence_unsaved();
    assert_eq!(
        store
            .record_held_catalog_evidence(&expected, &GenerationEvidence::default(), false)
            .unwrap(),
        EvidenceWrite::Refused(HeldWriteRefusal::Superseded)
    );
    assert_eq!(marker(store), original);
    assert!(confirmed(store).is_empty());

    exec(store, "CREATE TRIGGER forbid_noop BEFORE UPDATE OF value ON meta
                WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT, 'unexpected rewrite'); END");
    assert_eq!(
        refresh(store, &new_read, false),
        EvidenceWrite::Saved { omissions_held: 0 }
    );
    assert_eq!(confirmed(store), ["example--a", "example--b"]);
}

#[test]
fn different_durable_run_refuses_an_old_read_even_with_the_same_sequence() {
    let f = fixture();
    let store = &f.store;
    let expected = store.held_catalog_progress().unwrap().unwrap();
    let summary = prepare(
        store,
        Inputs {
            run_id: "new-copy",
            ..INPUTS
        },
    )
    .unwrap();
    // Even if memory still points to a different restore, the captured run
    // must be checked against the durable one inside the evidence write.
    let original = marker(store);
    assert_eq!(original.run_id, summary.run_id);
    assert_eq!(expected.progress().committed, original.preparation_sequence);
    store.mark_held_catalog_evidence_unsaved();
    assert_eq!(
        store
            .record_held_catalog_evidence(&expected, &GenerationEvidence::default(), false)
            .unwrap(),
        EvidenceWrite::Refused(HeldWriteRefusal::Superseded)
    );
    assert_eq!(marker(store), original);
}

#[test]
fn release_transaction_fences_the_evidence_writer_even_with_cached_hold() {
    let f = fixture();
    let store = &f.store;
    let expected = store.held_catalog_progress().unwrap().unwrap();
    refresh(store, &active_read(), false);
    let original = marker(store);
    let (release_ready, release_started) = mpsc::channel();
    let (read_ready, read_finished) = mpsc::channel();
    let path = f.dir.path().join("core.db");
    let a = identity("a");
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            release_started.recv().unwrap();
            store.mark_held_catalog_evidence_unsaved();
            let other = Connection::open(path).unwrap();
            other.busy_timeout(std::time::Duration::ZERO).unwrap();
            assert_eq!(
                other
                    .execute_batch("BEGIN IMMEDIATE")
                    .unwrap_err()
                    .sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            read_ready.send(()).unwrap();
            store.record_held_catalog_evidence(&expected, &GenerationEvidence::default(), false)
        });
        let expected_marker = &original;
        store.write(move |tx| {
            assert_eq!(&store.read_held_catalog_state(tx)?.unwrap().marker, expected_marker);
            assert_eq!(store.held_catalog_qualification(tx, INPUTS.run_id, &a)?, Qualification::Qualified(ReleaseGeneration { id: "G".into(), sequence: 1 }));
            let confirmed = store.held_catalog_differences(tx, INPUTS.run_id)?.unwrap();
            assert!(confirmed.entries.iter().any(|e| e.package == a.package && e.confirmed.is_some()));
            release_ready.send(()).unwrap();
            read_finished.recv().unwrap();
            assert_eq!(&load_state(tx)?.unwrap().marker, expected_marker);
            assert!(store.read_held_catalog_state(tx)?.unwrap().marker.confirmation.is_none());
            assert_eq!(store.held_catalog_qualification(tx, INPUTS.run_id, &a)?, Qualification::NoConfirmedGeneration);
            let suppressed = store.held_catalog_differences(tx, INPUTS.run_id)?.unwrap();
            assert!(suppressed.entries.iter().all(|e| e.confirmed.is_none()));
            tx.execute("DELETE FROM meta WHERE key IN ('restore.at_rest', 'restore.local_initialization')", [])?;
            Ok(())
        }).unwrap();
        assert_eq!(
            writer.join().unwrap().unwrap(),
            EvidenceWrite::Refused(HeldWriteRefusal::Unavailable)
        );
    });
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    assert!(store.held_catalog_progress().unwrap().is_none());
    let persisted = store
        .read(|conn| {
            assert_eq!(
                store.held_catalog_differences(conn, INPUTS.run_id)?,
                Err(ReleaseEvidenceError::MissingOrInvalid)
            );
            Ok(conn.query_row(
                "SELECT value FROM meta WHERE key='restore.catalog'",
                [],
                |row| row.get::<_, String>(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Marker>(&persisted).unwrap(),
        original
    );
}
