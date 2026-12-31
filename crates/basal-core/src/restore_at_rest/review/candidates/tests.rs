use rusqlite::params;

use super::*;
use crate::restore_at_rest::{
    Inputs, MARKER_KEY, ReminderOutcome,
    interrupted::tests::Fixture,
    prepare,
    programs_tests::simulate_release,
    stopped::{
        RESTORE_HOLD,
        tests::{add_flow, manifest, one_shot, schedule},
    },
    watermark::advance::{Outcome, advance},
};
use crate::{Durability, RestoreHold, Store, clock::Clock, schedule::tick::fire_trigger_id};

pub(in crate::restore_at_rest::review) const INPUTS: Inputs<'static> = Inputs {
    run_id: "candidate-read",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

pub(in crate::restore_at_rest::review) fn read_snapshot(
    store: &Store,
) -> Result<Option<Candidates>> {
    store.read(|conn| {
        let epoch = store.capture_held_catalog_epoch();
        let tx = conn.unchecked_transaction()?;
        let before = tx.total_changes();
        let result = read(store, &tx, epoch);
        assert_eq!(tx.total_changes(), before, "candidate read changed rows");
        tx.commit()?;
        result
    })
}

pub(in crate::restore_at_rest::review) fn read_writer(
    store: &Store,
    tx: &Transaction<'_>,
) -> Result<Option<Candidates>> {
    read(store, tx, store.capture_held_catalog_epoch())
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
                assert!(
                    matches!(read_writer(store, tx), Err(CoreError::Corrupt(_))),
                    "{sql}"
                );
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

const SCRIPT: &str = "return 1;";
const MANIFEST: &str = "{}";

pub(in crate::restore_at_rest::review) fn approve_own(
    tx: &Transaction<'_>,
    flow: &str,
) -> Result<()> {
    approve_own_manifest(tx, flow, MANIFEST)
}

fn approve_own_manifest(tx: &Transaction<'_>, flow: &str, manifest: &str) -> Result<()> {
    let hash = crate::ids::code_hash(SCRIPT, manifest);
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
                              approval_ref,install_id)
         VALUES (?1,2,?2,?3,?4,'author-a','approved',1,'approved',?1)",
        params![flow, hash.as_slice(), manifest, SCRIPT],
    )?;
    Ok(())
}

pub(in crate::restore_at_rest::review) fn approve_package(tx: &Transaction<'_>) -> Result<()> {
    approve_package_manifest(tx, MANIFEST)
}

fn approve_package_manifest(tx: &Transaction<'_>, manifest: &str) -> Result<()> {
    let hash = crate::ids::code_hash(SCRIPT, manifest);
    tx.execute(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
         VALUES ('flow',2,?1,?2,?3,1)",
        params![SCRIPT, manifest, hash.as_slice()],
    )?;
    tx.execute_batch(
        "INSERT INTO package_approvals(package,version,code_hash,state,install_id)
         SELECT package,version,code_hash,'approved','package-pin' FROM package_versions
         WHERE package='flow' AND version=2;
         INSERT INTO instance_install_ids VALUES ('flow',2,'instance-pin');",
    )?;
    Ok(())
}

fn standing_fixture(kind: &str, approve: impl FnOnce(&Transaction<'_>) -> Result<()>) -> Fixture {
    let fixture = Fixture::new("candidate-standing");
    fixture
        .store()
        .write(|tx| {
            add_flow(tx, "flow", kind, None, false);
            approve(tx)
        })
        .unwrap();
    prepare(fixture.store(), INPUTS).unwrap();
    fixture
}

fn eligibility_cases(store: &Store, cases: &[(&str, bool)]) {
    for (sql, eligible) in cases {
        store
            .write(|tx| {
                tx.execute_batch("SAVEPOINT eligibility_case")?;
                tx.execute_batch(sql)?;
                let snapshot = read_writer(store, tx)?.unwrap();
                assert_eq!(snapshot.rows.len(), 1);
                assert_eq!(snapshot.rows[0].locally_eligible, *eligible, "{sql}");
                tx.execute_batch("ROLLBACK TO eligibility_case; RELEASE eligibility_case")?;
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn own_approval_requires_pinned_identity_and_unchanged_payload() {
    let fixture = standing_fixture("own", |tx| approve_own(tx, "flow"));
    let store = fixture.store();
    eligibility_cases(
        store,
        &[
            ("", true),
            ("UPDATE flows SET approved_version=NULL", false),
            ("DELETE FROM installs", false),
            ("UPDATE installs SET install_id=NULL", false),
            ("UPDATE installs SET revoked_at=1", false),
            (
                "INSERT INTO revoked_install_ids(install_id) VALUES ('flow')",
                false,
            ),
            ("UPDATE installs SET script='return 2;'", false),
            ("UPDATE installs SET manifest='{} '", false),
            ("UPDATE installs SET install_id='replacement'", true),
            ("UPDATE installs SET version=3", false),
            (
                "UPDATE installs SET version=3; UPDATE flows SET approved_version=3",
                true,
            ),
        ],
    );

    // Both serving reads select the flow's approved version. Exercise the
    // mismatch guards separately with facts from a valid stored approval.
    let mut snapshot = read_snapshot(store).unwrap().unwrap();
    let facts = &mut snapshot.rows[0].standing;
    facts.approval.as_mut().unwrap().version = 3;
    assert!(!facts.allows(Some(2), false));
    facts.approval.as_mut().unwrap().version = 2;
    facts.approval.as_mut().unwrap().hash = [0; 32];
    facts.approval.as_mut().unwrap().payload_hash = [0; 32];
    assert!(!facts.allows(Some(2), false));
}

#[test]
fn registered_package_requires_both_install_ids_and_the_pinned_registration() {
    let fixture = standing_fixture("packaged", approve_package);
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            ("DELETE FROM package_approvals", false),
            ("UPDATE package_approvals SET state='pending'", false),
            ("UPDATE package_approvals SET state='revoked'", false),
            ("UPDATE package_approvals SET catalog_held=1", false),
            ("UPDATE package_approvals SET install_id=NULL", false),
            ("INSERT INTO revoked_install_ids(install_id) VALUES ('package-pin')", false),
            ("INSERT INTO revoked_install_ids(install_id) VALUES ('instance-pin')", false),
            ("UPDATE instance_install_ids SET version=3", false),
            ("UPDATE package_approvals SET code_hash=zeroblob(32)", false),
            // Bypass the immutable registry only inside the rolled-back test case.
            (
                "DROP TRIGGER package_versions_no_update;
                 UPDATE package_versions SET code_hash=zeroblob(32)",
                false,
            ),
            (
                "DROP TRIGGER package_versions_no_update;
                 UPDATE package_versions SET script='return 3;'",
                false,
            ),
            (
                "DROP TRIGGER package_versions_no_update;
                 UPDATE package_versions SET manifest='{} '",
                false,
            ),
            ("UPDATE flows SET owner=NULL", true),
            (
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES ('flow',3,'return 3;','{}',zeroblob(32),2)",
                true,
            ),
        ],
    );
    let store = fixture.store();
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
                 VALUES ('flow',2,'test',1)",
            )?;
            let snapshot = read_writer(store, tx)?.unwrap();
            let row = &snapshot.rows[0];
            assert!(row.standing.current.is_some());
            assert!(row.standing.approval.is_none());
            assert!(!row.locally_eligible);
            Ok(())
        })
        .unwrap();
}

fn install_catalog(tx: &Transaction<'_>, manifest: &str) -> Result<()> {
    let hash = crate::ids::code_hash(SCRIPT, manifest);
    tx.execute(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                                      state_epoch,op_kinds,generation,installed)
         VALUES ('flow',2,'item-flow','inc',?1,?2,?3,1,'[]',0,1)",
        params![hash.as_slice(), SCRIPT, manifest],
    )?;
    Ok(())
}

#[test]
fn refuses_agreeing_hashes_when_current_and_payload_have_different_sources() {
    let fixture = standing_fixture("catalog", |tx| {
        approve_package(tx)?;
        install_catalog(tx, MANIFEST)?;
        tx.execute_batch(
            "UPDATE catalog_copies SET serving_install_id='copy-pin',approved_via='catalog_install'",
        )?;
        Ok(())
    });
    let snapshot = read_snapshot(fixture.store()).unwrap().unwrap();
    let row = &snapshot.rows[0];
    let current = row.standing.current.as_ref().unwrap();
    let approval = row.standing.approval.as_ref().unwrap();
    assert_eq!(current.source, crate::standing::Source::CatalogCopy);
    assert_eq!(approval.source, crate::standing::Source::Package);
    assert_eq!(current.hash, approval.hash);
    assert!(!row.locally_eligible);
}

#[test]
fn template_version_must_match_and_can_be_replaced_consistently() {
    let fixture = standing_fixture("template", approve_package);
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            ("UPDATE template_instances SET current_version=NULL", false),
            ("UPDATE template_instances SET current_version=1", false),
            (
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 SELECT package,3,script,manifest,code_hash,registered_at FROM package_versions;
                 INSERT INTO package_approvals(package,version,code_hash,state,install_id)
                 SELECT package,version,code_hash,'approved','new-package-pin'
                 FROM package_versions WHERE version=3;
                 INSERT INTO instance_install_ids VALUES ('flow',3,'new-instance-pin');
                 UPDATE flows SET approved_version=3;
                 UPDATE template_instances SET current_version=3;",
                true,
            ),
        ],
    );
}

#[test]
fn resolves_owner_only_from_the_flow_or_a_single_version_author() {
    let fixture = standing_fixture("own", |tx| approve_own(tx, "flow"));
    let store = fixture.store();
    let owner = |sql| {
        store
            .write(|tx| {
                tx.execute_batch("SAVEPOINT owner_case")?;
                tx.execute_batch(sql)?;
                let mut snapshot = read_writer(store, tx)?.unwrap();
                let row = snapshot.rows.pop().unwrap();
                tx.execute_batch("ROLLBACK TO owner_case; RELEASE owner_case")?;
                Ok(row)
            })
            .unwrap()
    };
    let explicit = owner("");
    assert!(matches!(explicit.standing.owner, standing::Owner::Agent(id) if id == "agent-a"));
    let inferred = owner("UPDATE flows SET owner=NULL");
    assert!(inferred.locally_eligible);
    assert!(matches!(inferred.standing.owner, standing::Owner::Agent(id) if id == "author-a"));
    let conflicting = owner(
        "UPDATE flows SET owner=NULL;
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
         VALUES ('flow',1,zeroblob(32),'{}','return 2;','author-b','validated',0)",
    );
    assert!(!conflicting.locally_eligible);
    assert!(matches!(
        conflicting.standing.owner,
        standing::Owner::Indeterminate
    ));
    let empty = owner("UPDATE flows SET owner=''");
    assert!(!empty.locally_eligible);
    assert!(matches!(
        empty.standing.owner,
        standing::Owner::Indeterminate
    ));

    let ownerless = standing_fixture("packaged", |tx| {
        approve_package(tx)?;
        tx.execute_batch("UPDATE flows SET owner=NULL")?;
        Ok(())
    });
    let snapshot = read_snapshot(ownerless.store()).unwrap().unwrap();
    assert!(matches!(
        snapshot.rows[0].standing.owner,
        standing::Owner::Ownerless
    ));
    assert!(snapshot.rows[0].locally_eligible);
}

#[test]
fn move_retirement_and_unresolved_grant_loss_each_refuse() {
    let fixture = standing_fixture("own", |tx| approve_own(tx, "flow"));
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            (
                "INSERT INTO agent_move_holds VALUES ('agent-a','frozen','cut',NULL,1)",
                false,
            ),
            (
                "INSERT INTO agent_move_holds VALUES ('agent-a','moved','cut','machine',1)",
                false,
            ),
            (
                "UPDATE flows SET owner=NULL;
                 INSERT INTO agent_move_holds VALUES ('author-a','archived','cut','archive',1)",
                false,
            ),
            (
                "INSERT INTO agent_move_holds VALUES ('author-a','moved','cut','machine',1)",
                true,
            ),
            (
                "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                 VALUES ('flow','agent-a','cut',2,zeroblob(32),'{}',1)",
                false,
            ),
            ("UPDATE flows SET agent_retirement='{}'", false),
            (
                "INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms)
                 VALUES ('agent-a','retired',1)",
                false,
            ),
            (
                "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,
                                               run_id,version,state,next_poll_at,lost_at)
                 VALUES ('flow','p','a','a',0,'run',2,'restored',1,1),
                        ('flow','p','b','b',0,'run',2,'cleared',1,1)",
                true,
            ),
            (
                "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,
                                               run_id,version,state,next_poll_at,lost_at)
                 VALUES ('flow','p','a','a',0,'run',2,'restored',1,1),
                        ('flow','p','b','b',0,'run',2,'stopped',1,1)",
                false,
            ),
        ],
    );
}

#[test]
fn only_the_applicable_persona_switch_refuses() {
    let fixture = standing_fixture("persona", approve_package);
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            (
                "INSERT INTO persona_off VALUES ('flow','persona-b','operator',1)",
                true,
            ),
            (
                "INSERT INTO persona_off VALUES ('flow','persona-a','operator',1)",
                false,
            ),
        ],
    );
    let ordinary = standing_fixture("own", |tx| approve_own(tx, "flow"));
    eligibility_cases(
        ordinary.store(),
        &[(
            "UPDATE flows SET persona_id='persona-a';
             INSERT INTO persona_off VALUES ('flow','persona-a','operator',1)",
            true,
        )],
    );
}

#[test]
fn undecodable_approval_aborts_the_whole_read_even_for_a_refused_flow() {
    let fixture = Fixture::new("candidate-standing-error");
    let store = fixture.store();
    store
        .write(|tx| {
            for flow in ["a-readable", "z-invalid"] {
                add_flow(tx, flow, "own", None, false);
                approve_own(tx, flow)?;
            }
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE installs SET install_id=NULL WHERE flow_id='z-invalid';
                 PRAGMA ignore_check_constraints=ON;
                 UPDATE installs SET code_hash=CAST('private-hash-sentinel' AS BLOB)
                 WHERE flow_id='z-invalid';
                 PRAGMA ignore_check_constraints=OFF;",
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        read_snapshot(store).unwrap_err(),
        CoreError::Corrupt("invalid restore candidate current approval".into()),
    );
    store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE installs SET code_hash=zeroblob(32),
                                     script=CAST('private-script-sentinel' AS BLOB)
                 WHERE flow_id='z-invalid'",
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        read_snapshot(store).unwrap_err(),
        CoreError::Store("invalid restore candidate approved payload".into()),
    );
}

pub(in crate::restore_at_rest::review) fn advance_cutoff(
    store: &Store,
    clock: &Clock,
    now: i64,
) -> (bool, Option<i64>) {
    clock.set(now);
    match store.write(|tx| advance(tx, None)).unwrap() {
        Outcome::Ready {
            recorded,
            next_due_ms,
            ..
        } => (recorded, next_due_ms),
        Outcome::NotHeld => panic!("expected a held binding"),
    }
}

#[test]
fn finite_end_expires_without_reminders_at_equality_and_stays_expired_after_rollback() {
    let fixture = standing_fixture("template", approve_package);
    let store = fixture.store();
    let clock = Clock::manual(74_999);
    store.set_clock(clock.clone());

    for (now, recorded, next, expired) in [
        (74_999, false, Some(75_000), false),
        (75_000, true, None, true),
        (75_001, false, None, true),
        (74_999, false, None, true),
    ] {
        assert_eq!(advance_cutoff(store, &clock, now), (recorded, next));
        let snapshot = read_snapshot(store).unwrap().unwrap();
        assert!(snapshot.binding.summary.reminders.is_empty());
        let row = &snapshot.rows[0];
        assert_eq!(row.time.expired, expired, "at {now}");
        assert_eq!(row.locally_eligible, !expired, "at {now}");
    }
}

#[test]
fn instance_end_facts_are_bound_even_when_the_current_row_changes() {
    let fixture = standing_fixture("template", approve_package);
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            ("UPDATE template_instances SET expiry_notified=1", false),
            ("UPDATE template_instances SET incarnation=4", false),
            ("UPDATE template_instances SET expires_at=150000", false),
            ("DELETE FROM template_instances", false),
        ],
    );
    let store = fixture.store();
    let clock = Clock::manual(60_000);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            tx.execute("UPDATE template_instances SET expires_at=60000", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(advance_cutoff(store, &clock, 60_000), (false, Some(75_000)));
    let snapshot = read_snapshot(store).unwrap().unwrap();
    assert!(!snapshot.rows[0].locally_eligible);
    assert!(!snapshot.rows[0].time.expired);

    let fixture = standing_fixture("own", |tx| approve_own(tx, "flow"));
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            (
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version,seq)
                 VALUES('flow','{}','[]',75000,3,2,9)",
                false,
            ),
        ],
    );

    for (end, eligible) in [(INPUTS.restored_at_ms, false), (i64::MAX, true)] {
        let fixture = standing_fixture("template", |tx| {
            approve_package(tx)?;
            tx.execute("UPDATE template_instances SET expires_at=?1", [end])?;
            Ok(())
        });
        let store = fixture.store();
        let clock = Clock::manual(INPUTS.restored_at_ms);
        store.set_clock(clock.clone());
        assert_eq!(
            advance_cutoff(store, &clock, INPUTS.restored_at_ms),
            (false, None)
        );
        let snapshot = read_snapshot(store).unwrap().unwrap();
        assert_eq!(snapshot.rows[0].locally_eligible, eligible);
    }
}

#[test]
fn one_shots_need_the_exact_bound_upcoming_reminder_until_cutoff() {
    const DUE: i64 = 25_001;
    const RECURRING: &str = r#"{"interval":"1h"}"#;
    let fixture = Fixture::new("candidate-one-shot");
    let store = fixture.store();
    let clock = Clock::manual(DUE - 1);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            let at = one_shot(DUE);
            let late = one_shot(DUE + 1);
            let shot = manifest(&at);
            let late_shot = manifest(&late);
            let recurring = manifest(RECURRING);
            let at = Some(at.as_str());
            let due = Some(DUE);
            let event = r#"{"trigger":{"events":[{"module":"example"}]}}"#;
            let trigger = fire_trigger_id(jiff::Timestamp::from_millisecond(DUE).unwrap());
            for (flow, approved, stored, next_due, disabled) in [
                ("waiting", shot.as_str(), at, due, false),
                ("consumed-next", &shot, at, due, false),
                ("consumed-no-fire", &shot, at, None, false),
                ("consumed-no-row", &shot, None, None, false),
                ("disabled", &shot, at, due, true),
                ("wrong-due", &late_shot, Some(late.as_str()), due, false),
                ("wrong-kind", event, at, due, false),
                ("event", event, None, None, false),
                ("recurring", &recurring, Some(RECURRING), None, true),
                ("recurring-no-row", &recurring, None, None, false),
            ] {
                add_flow(tx, flow, "own", None, false);
                approve_own_manifest(tx, flow, approved)?;
                if let Some(spec) = stored {
                    schedule(tx, flow, spec, next_due, disabled);
                }
                if flow.starts_with("consumed-") {
                    tx.execute(
                        "INSERT INTO trigger_inbox VALUES(?1,?2,0,?1,?3)",
                        params![flow, trigger, DUE],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    let reminders: Vec<_> = summary
        .reminders
        .iter()
        .map(|r| (r.flow_id.as_str(), r.due_ms, r.outcome))
        .collect();
    assert_eq!(
        reminders,
        ["waiting", "wrong-due", "wrong-kind"].map(|id| (id, DUE, ReminderOutcome::Upcoming)),
    );

    for (now, recorded, next, waiting_eligible) in [
        (DUE - 1, false, Some(DUE), true),
        (DUE, true, None, false),
        (DUE + 1, false, None, false),
        (DUE - 1, false, None, false),
    ] {
        assert_eq!(advance_cutoff(store, &clock, now), (recorded, next));
        let snapshot = read_snapshot(store).unwrap().unwrap();
        let eligible: Vec<_> = snapshot
            .rows
            .iter()
            .filter(|r| r.locally_eligible)
            .map(|r| r.flow_id.as_str())
            .collect();
        let mut expected = vec!["event", "recurring", "recurring-no-row"];
        if waiting_eligible {
            expected.push("waiting");
        }
        assert_eq!(eligible, expected, "at {now}");
    }
}

#[test]
fn one_shot_resolves_the_stored_instance_binding_and_compares_exact_milliseconds() {
    let fixture = standing_fixture("template", |tx| {
        approve_package_manifest(tx, &manifest(r#"{"at":"$params.at"}"#))?;
        tx.execute_batch(
            r#"UPDATE template_instances SET params='{"at":"1970-01-01T00:00:25.123+00:00"}';
               UPDATE flows SET params='{"at":"1970-01-01T00:00:25.123Z"}';"#,
        )?;
        schedule(tx, "flow", &one_shot(25_123), Some(25_123), false);
        Ok(())
    });
    eligibility_cases(
        fixture.store(),
        &[
            ("", true),
            ("DELETE FROM schedules", true),
            ("UPDATE template_instances SET params='{}'", false),
            (
                "DELETE FROM schedules; UPDATE template_instances SET params='{}'",
                false,
            ),
            (
                r#"UPDATE schedules SET spec='{"at":"1970-01-01T00:00:25.124Z"}'"#,
                false,
            ),
            (r#"UPDATE schedules SET spec='{"interval":"1h"}'"#, false),
        ],
    );
}

#[test]
fn unreadable_timing_keeps_a_refused_candidate_in_the_snapshot() {
    let fixture = standing_fixture("template", |tx| {
        approve_package_manifest(tx, &manifest(r#"{"at":"$params.at"}"#))?;
        schedule(tx, "flow", &one_shot(25_000), None, true);
        Ok(())
    });
    let store = fixture.store();
    store
        .write(|tx| {
            tx.execute_batch("UPDATE template_instances SET expiry_notified=1")?;
            for sql in [
                r#"UPDATE schedules SET spec='{"at":["private-schedule-sentinel"]}'"#,
                r#"UPDATE schedules SET spec='{"interval":"private-interval-sentinel"}'"#,
                "UPDATE schedules SET next_due_ms=9223372036854775807",
                "UPDATE template_instances SET expires_at=-9223372036854775808",
                r#"UPDATE template_instances SET params='{"at":"private-binding-sentinel"}'"#,
                r#"DROP TRIGGER package_versions_no_update;
                   UPDATE package_versions SET manifest='{"trigger":"private-manifest-sentinel"}'"#,
                "DROP TRIGGER package_versions_no_update; UPDATE package_versions SET manifest='{'",
            ] {
                tx.execute_batch("SAVEPOINT invalid_timing")?;
                tx.execute_batch(sql)?;
                let snapshot = read_writer(store, tx)?.unwrap();
                let [row] = snapshot.rows.as_slice() else {
                    panic!("expected one held row")
                };
                assert!(row.time.unreadable, "{sql}");
                assert!(!row.locally_eligible, "{sql}");
                tx.execute_batch("ROLLBACK TO invalid_timing; RELEASE invalid_timing")?;
            }
            Ok(())
        })
        .unwrap();
}
