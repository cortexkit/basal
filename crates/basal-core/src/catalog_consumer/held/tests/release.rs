use super::*;
use crate::catalog_consumer::held::release::{
    Absence, Qualification, ReleaseDifference, ReleaseDifferences, ReleaseEvidenceError,
    ReleaseGeneration, SelectionState,
};

fn qualification(store: &Store, identity: &PackageIdentity) -> Qualification {
    store
        .read(|conn| store.held_catalog_qualification(conn, INPUTS.run_id, identity))
        .unwrap()
}

fn differences(store: &Store, run: &str) -> ReleaseDifferences {
    store
        .read(|conn| store.held_catalog_differences(conn, run))
        .unwrap()
        .unwrap()
}

fn by_name<'a>(differences: &'a ReleaseDifferences, name: &str) -> &'a ReleaseDifference {
    let package = identity(name).package;
    differences
        .entries
        .iter()
        .find(|e| e.package == package)
        .unwrap()
}

#[test]
fn qualification_distinguishes_identities_and_refusals() {
    let f = fixture();
    let store = &f.store;
    let a = identity("a");
    let b = identity("b");
    let omitted = identity("omitted");
    let unknown = identity("unknown");
    assert_eq!(
        qualification(store, &a),
        Qualification::NoConfirmedGeneration
    );

    let mut read = active_read();
    read["active"]["pinned_status"] =
        json!([{"name": b.item_id, "version": b.catalog_semver, "state": "unknown"}]);
    refresh(store, &read, false);

    let generation = ReleaseGeneration {
        id: "G".into(),
        sequence: 1,
    };
    assert_eq!(
        qualification(store, &a),
        Qualification::Qualified(generation.clone())
    );
    assert_eq!(qualification(store, &b), Qualification::PackageNotConfirmed);
    assert_eq!(
        qualification(store, &unknown),
        Qualification::UnknownPackage
    );
    assert_eq!(qualification(store, &omitted), Qualification::Withdrawn);
    for different in [
        PackageIdentity {
            item_id: "@other/a".into(),
            ..a.clone()
        },
        PackageIdentity {
            version: 2,
            ..a.clone()
        },
        PackageIdentity {
            catalog_semver: Some("1.0.1".into()),
            ..a.clone()
        },
        PackageIdentity {
            incarnation: "other".into(),
            ..a.clone()
        },
        PackageIdentity {
            code_hash: [2; 32],
            ..a.clone()
        },
        PackageIdentity {
            archive_sha256: Some("other".into()),
            ..a.clone()
        },
    ] {
        assert_eq!(
            qualification(store, &different),
            Qualification::IdentityMismatch
        );
    }

    store
        .write(|tx| {
            let mut marker = load_state(tx)?.unwrap().marker;
            marker
                .denials
                .extend([omitted.pin().unwrap(), unknown.pin().unwrap()]);
            marker.save(tx)
        })
        .unwrap();
    let alias = PackageIdentity {
        incarnation: "other".into(),
        ..unknown
    };
    assert_eq!(qualification(store, &alias), Qualification::Revoked);
    assert_eq!(qualification(store, &omitted), Qualification::Revoked);

    let result = differences(store, INPUTS.run_id);
    assert_eq!(by_name(&result, "a").confirmed, Some(generation));
    assert_eq!(by_name(&result, "b").confirmed, None);
    let omitted_change = by_name(&result, "omitted");
    assert_eq!(omitted_change.absence, Some(Absence::Withdrawn));
    assert!(omitted_change.original.as_ref().unwrap().denied);

    store.mark_held_catalog_evidence_unsaved();
    for identity in [&a, &alias, &omitted] {
        assert_eq!(
            qualification(store, identity),
            Qualification::NoConfirmedGeneration
        );
    }
    let suppressed = differences(store, INPUTS.run_id);
    assert_eq!(by_name(&suppressed, "a").confirmed, None);
    assert_eq!(by_name(&suppressed, "omitted"), omitted_change);

    refresh(store, &Value::Null, false);
    assert_eq!(
        qualification(store, &a),
        Qualification::NoConfirmedGeneration
    );
    assert_eq!(qualification(store, &omitted), Qualification::Revoked);
    assert_eq!(differences(store, INPUTS.run_id), suppressed);
}

#[test]
fn no_selection_and_empty_selection_are_distinct() {
    let f = temp_store();
    let store = &f.store;
    store
        .write(|tx| {
            install(tx, "omitted", 0)?;
            install(tx, "denied", 0)?;
            tx.execute(
                "UPDATE catalog_installs SET revoked_at=100 WHERE package='example--denied'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    prepare_restore(store, f.dir.path());

    let before = differences(store, INPUTS.run_id);
    assert_eq!(before.selection, SelectionState::NoSelectionYet);
    assert_eq!(before.entries.len(), 2);
    for (name, denied) in [("omitted", false), ("denied", true)] {
        let entry = by_name(&before, name);
        let original = entry.original.as_ref().unwrap();
        assert_eq!(original.identity, identity(name));
        assert_eq!(original.denied, denied);
        assert_eq!(entry.latest, None);
        assert_eq!(entry.absence, Some(Absence::Unconfirmed));
        assert_eq!(entry.confirmed, None);
    }

    commit_selection(store, 1, "empty", &[]);
    let selected = differences(store, INPUTS.run_id);
    assert_eq!(selected.selection, SelectionState::Selected);
    assert_eq!(selected.entries, before.entries);
    let read = json!({
        "generation": 43,
        "active": {"generation_id": "empty", "state": "active", "consumers": ["basal"], "closure": []},
        "ready": [], "locked": []
    });
    refresh(store, &read, false);
    refresh(store, &Value::Null, false);
    assert_eq!(
        qualification(store, &identity("omitted")),
        Qualification::Withdrawn
    );
    let withdrawn = differences(store, INPUTS.run_id);
    assert_eq!(withdrawn.selection, SelectionState::Selected);
    for entry in &withdrawn.entries {
        assert_eq!(entry.absence, Some(Absence::Withdrawn));
        assert_eq!(entry.confirmed, None);
    }

    prepare(
        store,
        Inputs {
            run_id: "next-copy",
            ..INPUTS
        },
    )
    .unwrap();
    assert_eq!(differences(store, "next-copy"), before);
}

#[test]
fn differences_keep_each_sides_denial_and_compare_exact_identities() {
    let f = temp_store();
    let store = &f.store;
    let names = [
        "same",
        "old-denied",
        "new-denied",
        "reincarnated",
        "sequence-only",
        "incomplete",
    ];
    store.write(|tx| {
        for name in names {
            install(tx, name, 0)?;
        }
        tx.execute("UPDATE catalog_installs SET archive_sha256=NULL WHERE package='example--incomplete'", [])?;
        Ok(())
    }).unwrap();
    prepare_restore(store, f.dir.path());
    commit_selection(store, 1, "G", &names);

    store.write(|tx| {
        let mut marker = load_state(tx)?.unwrap().marker;
        let selection = marker.selection.as_mut().unwrap();
        for name in ["old-denied", "new-denied"] {
            let latest = selection.packages.get_mut(&identity(name).package).unwrap();
            latest.version = 2;
            latest.catalog_semver = Some("2.0.0".into());
            latest.archive_sha256 = Some(format!("next-{name}"));
            tx.execute("UPDATE catalog_installs SET installed=0 WHERE package=?1", [&latest.package])?;
            tx.execute(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                    state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
                 SELECT package,2,item_id,incarnation,code_hash,script,manifest,
                    state_epoch,op_kinds,generation,1,'2.0.0',?2
                 FROM catalog_installs WHERE package=?1 AND version=1",
                params![latest.package, latest.archive_sha256],
            )?;
        }
        selection.packages.get_mut("example--reincarnated").unwrap().incarnation = "new-inc".into();
        tx.execute_batch(
            "UPDATE catalog_installs SET incarnation='new-inc' WHERE package='example--reincarnated';
             UPDATE catalog_installs SET archive_sha256='archive-incomplete' WHERE package='example--incomplete';",
        )?;
        marker.denials.extend([
            denied_pin("same"),
            denied_pin("old-denied"),
            selection.packages["example--new-denied"].pin().unwrap(),
        ]);
        marker.save(tx)
    }).unwrap();
    let marker = marker(store);
    let closure: Vec<_> = marker.selection.unwrap().packages.values().map(|identity| json!({
        "kind": "flow", "name": identity.item_id, "version": identity.catalog_semver,
        "root": false, "incarnation": identity.incarnation, "archive_sha256": identity.archive_sha256,
        "manifest_sha256": "manifest-digest"
    })).collect();
    refresh(
        store,
        &json!({
            "generation": 42,
            "active": {"generation_id": "G", "state": "active", "consumers": ["basal"], "closure": closure},
            "ready": [], "locked": []
        }),
        false,
    );

    let result = differences(store, INPUTS.run_id);
    assert_eq!(result.entries.len(), 5);
    for (name, original_denied, latest_denied) in [
        ("same", true, true),
        ("old-denied", true, false),
        ("new-denied", false, true),
    ] {
        let entry = by_name(&result, name);
        let original = entry.original.as_ref().unwrap();
        let latest = entry.latest.as_ref().unwrap();
        assert_eq!(original.identity, identity(name));
        assert_eq!(original.identity == latest.identity, name == "same");
        assert_eq!(original.denied, original_denied);
        assert_eq!(latest.denied, latest_denied);
        assert_eq!(
            entry.confirmed,
            (!latest_denied).then(|| ReleaseGeneration {
                id: "G".into(),
                sequence: 1
            })
        );
        assert_eq!(entry.absence, None);
    }
    let reincarnated = by_name(&result, "reincarnated");
    assert_eq!(
        reincarnated.original.as_ref().unwrap().identity,
        identity("reincarnated")
    );
    assert_eq!(
        reincarnated.latest.as_ref().unwrap().identity,
        PackageIdentity {
            incarnation: "new-inc".into(),
            ..identity("reincarnated")
        }
    );
    let incomplete = by_name(&result, "incomplete");
    assert_eq!(
        incomplete.original.as_ref().unwrap().identity,
        PackageIdentity {
            archive_sha256: None,
            ..identity("incomplete")
        }
    );
    assert_eq!(
        incomplete.latest.as_ref().unwrap().identity,
        identity("incomplete")
    );
    assert!(
        result
            .entries
            .iter()
            .all(|e| e.package != "example--sequence-only")
    );
}

fn assert_unavailable(store: &Store, run: &str, error: ReleaseEvidenceError) {
    store
        .read(|conn| {
            assert_eq!(
                store.held_catalog_qualification(conn, run, &identity("a"))?,
                Qualification::EvidenceUnavailable(error)
            );
            assert_eq!(store.held_catalog_differences(conn, run)?, Err(error));
            Ok(())
        })
        .unwrap();
}

#[test]
fn unavailable_evidence_is_never_an_empty_difference_list() {
    let f = fixture();
    let store = &f.store;
    refresh(store, &active_read(), false);
    assert_unavailable(store, "some-other-run", ReleaseEvidenceError::WrongRun);

    let older = marker(store);
    commit_selection(store, 2, "H", &["a", "b"]);
    let current = marker(store);
    store.write(|tx| older.save(tx)).unwrap();
    assert_unavailable(store, INPUTS.run_id, ReleaseEvidenceError::MissingOrInvalid);

    let mut wrong_run = current;
    wrong_run.run_id = "some-other-run".into();
    store.write(|tx| wrong_run.save(tx)).unwrap();
    assert_unavailable(store, INPUTS.run_id, ReleaseEvidenceError::MissingOrInvalid);

    exec(
        store,
        "UPDATE meta SET value='not JSON' WHERE key='restore.catalog'",
    );
    assert_unavailable(store, INPUTS.run_id, ReleaseEvidenceError::MissingOrInvalid);

    exec(store, "DELETE FROM meta WHERE key='restore.catalog'");
    assert_unavailable(store, INPUTS.run_id, ReleaseEvidenceError::MissingOrInvalid);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
}

#[test]
fn release_read_rechecks_the_whole_selection_without_repairing_it() {
    let f = fixture();
    let store = &f.store;
    refresh(store, &active_read(), false);
    let before = marker(store);
    assert!(before.confirmation.is_some());
    exec(
        store,
        "DELETE FROM catalog_installs WHERE package='example--b'",
    );
    assert_eq!(
        qualification(store, &identity("a")),
        Qualification::NoConfirmedGeneration
    );
    assert_eq!(
        by_name(&differences(store, INPUTS.run_id), "a").confirmed,
        None
    );
    assert_eq!(marker(store), before);
}
