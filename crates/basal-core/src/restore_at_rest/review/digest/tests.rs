use std::collections::{BTreeMap, BTreeSet};

use rusqlite::params;

use super::Framed;
use crate::restore_at_rest::{
    Inputs,
    binding::{self, Evidence},
    catalog::{Confirmation, Marker, PackageIdentity, Selection},
    interrupted::tests::Fixture,
    prepare,
    review::candidates::{
        Candidates,
        tests::{INPUTS, advance_cutoff, approve_own, approve_package, read_snapshot, read_writer},
    },
    stopped::tests::add_flow,
};
use crate::{CoreError, Store, clock::Clock, ids};

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn snapshot(store: &Store) -> Candidates {
    read_snapshot(store).unwrap().unwrap()
}

fn digests(snapshot: &Candidates) -> BTreeMap<&str, [u8; 32]> {
    snapshot
        .rows
        .iter()
        .map(|row| (row.flow_id.as_str(), row.digest))
        .collect()
}

fn changed(before: &Candidates, after: &Candidates) -> Vec<String> {
    let before = digests(before);
    let after = digests(after);
    assert!(before.keys().eq(after.keys()), "the held set changed");
    before
        .into_iter()
        .filter(|(id, digest)| *digest != after[id])
        .map(|(id, _)| id.to_owned())
        .collect()
}

#[test]
fn framing_distinguishes_domains_absence_and_field_boundaries() {
    let digest = |domain, fields: &[Option<&[u8]>]| {
        let mut hash = Framed::new(domain);
        for field in fields {
            hash.field(*field);
        }
        hash.finish()
    };
    assert_ne!(
        digest(b"candidate", &[None]),
        digest(b"candidate", &[Some(b"")])
    );
    assert_ne!(digest(b"candidate", &[None]), digest(b"finding", &[None]));
    assert_ne!(
        digest(b"candidate", &[Some(b"ab"), Some(b"c")]),
        digest(b"candidate", &[Some(b"a"), Some(b"bc")]),
    );
}

fn ordinary() -> Fixture {
    let fixture = Fixture::new("digest-ordinary");
    fixture
        .store()
        .write(|tx| {
            for id in ["first", "second"] {
                add_flow(tx, id, "own", None, false);
                approve_own(tx, id)?;
            }
            Ok(())
        })
        .unwrap();
    fixture
}

#[test]
fn ordinary_digest_tracks_pins_payload_and_flow_settings() {
    let fixture = ordinary();
    let store = fixture.store();
    prepare(store, INPUTS).unwrap();
    let base = snapshot(store);
    assert!(base.rows.iter().all(|row| row.locally_eligible));

    for (sql, eligible) in [
        ("UPDATE flows SET params='{}' WHERE flow_id='first'", true),
        (
            "UPDATE installs SET author='different-author' WHERE flow_id='first'",
            true,
        ),
        (
            "UPDATE installs SET loop_override=1 WHERE flow_id='first'",
            true,
        ),
        (
            "UPDATE installs SET install_id='new-id' WHERE flow_id='first'",
            true,
        ),
        (
            "UPDATE installs SET version=3 WHERE flow_id='first';
          UPDATE flows SET approved_version=3 WHERE flow_id='first'",
            true,
        ),
        (
            "UPDATE installs SET script='return 2;' WHERE flow_id='first'",
            false,
        ),
        (
            "UPDATE installs SET manifest='{} ' WHERE flow_id='first'",
            false,
        ),
    ] {
        store
            .write(|tx| {
                tx.execute_batch("SAVEPOINT candidate_digest")?;
                tx.execute_batch(sql)?;
                let result = read_writer(store, tx)?.unwrap();
                assert_eq!(changed(&base, &result), ["first"], "{sql}");
                assert_eq!(result.rows[0].locally_eligible, eligible, "{sql}");
                tx.execute_batch("ROLLBACK TO candidate_digest; RELEASE candidate_digest")?;
                Ok(())
            })
            .unwrap();
    }

    store
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET script='return 3;',code_hash=?1 WHERE flow_id='first'",
                [ids::code_hash("return 3;", "{}").as_slice()],
            )?;
            Ok(())
        })
        .unwrap();
    let rehashed = snapshot(store);
    assert_eq!(changed(&base, &rehashed), ["first"]);
    assert!(rehashed.rows.iter().all(|row| row.locally_eligible));

    exec(
        store,
        "UPDATE installs SET install_id='moving-pin' WHERE flow_id='first';
         UPDATE installs SET install_id='first' WHERE flow_id='second';
         UPDATE installs SET install_id='second' WHERE flow_id='first';",
    );
    let swapped = snapshot(store);
    assert_eq!(changed(&rehashed, &swapped), ["first", "second"]);
    assert!(swapped.rows.iter().all(|row| row.locally_eligible));

    exec(store, "UPDATE flows SET params=NULL WHERE flow_id='first'");
    let absent = snapshot(store);
    exec(store, "UPDATE flows SET params='' WHERE flow_id='first'");
    let empty = snapshot(store);
    assert_eq!(changed(&absent, &empty), ["first"]);
    assert!(empty.rows.iter().all(|row| row.locally_eligible));
}

#[test]
fn digest_binds_run_and_stored_summary() {
    let fixture = ordinary();
    let store = fixture.store();
    prepare(store, INPUTS).unwrap();
    let initial = snapshot(store);

    let other = ordinary();
    let other_inputs = Inputs {
        read_at_ms: INPUTS.read_at_ms + 1,
        ..INPUTS
    };
    prepare(other.store(), other_inputs).unwrap();
    let same_run = snapshot(other.store());
    assert_eq!(
        same_run.binding.summary.run_id,
        initial.binding.summary.run_id
    );
    assert_eq!(changed(&initial, &same_run), ["first", "second"]);

    prepare(
        store,
        Inputs {
            run_id: "different-run",
            ..INPUTS
        },
    )
    .unwrap();
    assert_eq!(changed(&initial, &snapshot(store)), ["first", "second"]);
}

#[test]
fn crossed_end_changes_only_the_affected_digest_even_when_already_refused() {
    let fixture = Fixture::new("digest-crossing");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "flow", "template", None, false);
            approve_package(tx)?;
            add_flow(tx, "other", "template", None, false);
            tx.execute(
                "UPDATE template_instances SET expires_at=150000 WHERE flow_id='other'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    exec(
        store,
        "UPDATE template_instances SET expiry_notified=1 WHERE flow_id='flow'",
    );

    let clock = Clock::manual(70_000);
    store.set_clock(clock.clone());
    let before = snapshot(store);
    assert!(!before.rows[0].locally_eligible);
    assert!(before.binding.summary.reminders.is_empty());
    assert_eq!(advance_cutoff(store, &clock, 74_999), (false, Some(75_000)));
    assert!(changed(&before, &snapshot(store)).is_empty());
    assert_eq!(advance_cutoff(store, &clock, 75_000), (true, Some(150_000)));
    let crossed = snapshot(store);
    assert!(!crossed.rows[0].locally_eligible);
    assert_eq!(changed(&before, &crossed), ["flow"]);
    assert_eq!(
        advance_cutoff(store, &clock, 74_999),
        (false, Some(150_000))
    );
    assert!(changed(&crossed, &snapshot(store)).is_empty());
}

#[test]
fn instance_settings_and_changed_end_facts_change_only_that_candidate() {
    let fixture = ordinary();
    let store = fixture.store();
    exec(store,
        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version,seq)
         VALUES ('first','{}','[]',75000,3,2,1)");
    prepare(store, INPUTS).unwrap();
    let base = snapshot(store);
    assert!(base.rows.iter().all(|row| row.locally_eligible));

    for (sql, affected, eligible) in [
        ("UPDATE template_instances SET params='null'", "first", true),
        ("UPDATE template_instances SET grant_guards='[\"changed\"]'", "first", true),
        ("UPDATE template_instances SET current_version=3", "first", false),
        ("UPDATE template_instances SET expires_at=150000", "first", false),
        ("UPDATE template_instances SET incarnation=4", "first", false),
        ("DELETE FROM template_instances", "first", false),
        ("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version,seq)
          VALUES ('second','{}','[]',75000,3,2,1)", "second", false),
    ] {
        store
            .write(|tx| {
                tx.execute_batch("SAVEPOINT instance_digest")?;
                tx.execute_batch(sql)?;
                let result = read_writer(store, tx)?.unwrap();
                assert_eq!(changed(&base, &result), [affected]);
                let row = result.rows.iter().find(|row| row.flow_id == affected).unwrap();
                assert_eq!(row.locally_eligible, eligible, "{sql}");
                tx.execute_batch("ROLLBACK TO instance_digest; RELEASE instance_digest")?;
                Ok(())
            })
            .unwrap();
    }
}

fn identity(package: &str, version: u32) -> PackageIdentity {
    PackageIdentity {
        package: package.into(),
        item_id: format!("@example/{package}"),
        version,
        catalog_semver: Some(format!("{version}.0.0")),
        incarnation: format!("{package}-incarnation"),
        code_hash: ids::code_hash("return 1;", "{}"),
        archive_sha256: Some(format!("{package}-archive-{version}")),
    }
}

fn catalog() -> Fixture {
    let fixture = Fixture::new("digest-catalog");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "copy", "catalog", None, false);
            tx.execute_batch("UPDATE catalog_copies SET serving_install_id='copy-pin', approved_via='catalog_install'")?;
            for package in ["copy", "unrelated"] {
                for version in [2, 3] {
                    let pin = identity(package, version);
                    tx.execute(
                        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                             state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
                         VALUES (?1,?2,?3,?4,?5,'return 1;','{}',1,'[]',0,?6,?7,?8)",
                        params![package, version, pin.item_id, pin.incarnation, pin.code_hash.as_slice(),
                                version == 2, pin.catalog_semver, pin.archive_sha256],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    fixture
}

// Store a consistent synthetic Catalog generation; candidate qualification
// still reads and validates the real marker and selected rows.
fn confirm(store: &Store, sequence: i64, copy_version: u32, other_version: u32) {
    store
        .write(|tx| {
            let Evidence::Held(binding) = binding::load_binding(tx)? else { panic!("expected a held binding") };
            let mut marker = Marker::load_held(tx, &binding)?;
            let id = format!("generation-{sequence}");
            let packages: BTreeMap<_, _> = [("copy", copy_version), ("unrelated", other_version)]
                .into_iter()
                .map(|(name, version)| (name.to_owned(), identity(name, version)))
                .collect();
            tx.execute("UPDATE catalog_installs SET installed=0", [])?;
            for pin in packages.values() {
                tx.execute(
                    "UPDATE catalog_installs SET installed=1,generation=?1 WHERE package=?2 AND version=?3",
                    params![sequence, pin.package, pin.version],
                )?;
            }
            tx.execute("UPDATE catalog_generation SET committed=?1, committed_id=?2", params![sequence, id])?;
            marker.selection = Some(Selection {
                id: id.clone(), sequence, packages: packages.clone(), pending_withdrawals: BTreeSet::new(),
            });
            marker.confirmation = Some(Confirmation { id, sequence, packages });
            marker.save(tx)
        })
        .unwrap();
}

#[test]
fn catalog_digest_ignores_generation_and_unrelated_pin_but_tracks_copy_settings() {
    let fixture = catalog();
    let store = fixture.store();
    confirm(store, 1, 2, 2);
    let qualified = snapshot(store);
    assert!(qualified.rows[0].locally_eligible);
    assert!(qualified.rows[0].catalog.as_ref().unwrap().qualified);
    confirm(store, 2, 2, 2);
    assert!(changed(&qualified, &snapshot(store)).is_empty());
    confirm(store, 3, 2, 3);
    assert!(changed(&qualified, &snapshot(store)).is_empty());

    exec(store, "UPDATE catalog_copies SET params='{}'");
    let settings = snapshot(store);
    assert_eq!(changed(&qualified, &settings), ["copy"]);
    assert!(settings.rows[0].locally_eligible);
}

#[test]
fn selected_identity_changes_digest_even_when_copy_has_no_approval() {
    let fixture = catalog();
    let store = fixture.store();
    confirm(store, 1, 2, 2);
    // Keep the pinned version, but turn the copy off so approval checks reject it.
    exec(store, "UPDATE catalog_copies SET intent='off'");
    let refused = snapshot(store);
    assert!(!refused.rows[0].locally_eligible);
    assert!(refused.rows[0].standing.approval.is_none());
    confirm(store, 2, 3, 2);
    let changed_pin = snapshot(store);
    assert!(!changed_pin.rows[0].locally_eligible);
    assert_eq!(changed(&refused, &changed_pin), ["copy"]);

    exec(store, "UPDATE flows SET approved_version=NULL");
    let no_pin = snapshot(store);
    assert!(no_pin.rows[0].catalog.as_ref().unwrap().pinned.is_none());
    assert!(no_pin.rows[0].standing.approval.is_none());
    confirm(store, 3, 2, 2);
    let changed_selection = snapshot(store);
    assert!(!changed_selection.rows[0].locally_eligible);
    assert_eq!(changed(&no_pin, &changed_selection), ["copy"]);
}

#[test]
fn settings_type_errors_do_not_echo_the_value() {
    const SECRET: &str = "private-digest-settings-sentinel";
    let fixture = catalog();
    let store = fixture.store();
    for (table, description) in [
        ("flows", "flow params"),
        ("catalog_copies", "copy settings"),
    ] {
        store
            .write(|tx| {
                tx.execute_batch("SAVEPOINT decode_settings")?;
                tx.execute(
                    &format!("UPDATE {table} SET params=CAST(?1 AS BLOB)"),
                    [SECRET],
                )?;
                let result = read_writer(store, tx);
                let error = result.unwrap_err();
                assert_eq!(
                    error,
                    CoreError::Corrupt(format!("invalid restore candidate {description}"))
                );
                assert!(!format!("{error:?} {error}").contains(SECRET));
                tx.execute_batch("ROLLBACK TO decode_settings; RELEASE decode_settings")?;
                Ok(())
            })
            .unwrap();
    }
}
