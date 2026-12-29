use super::{finish_local_check::check_flags, ordinary_denials::commit, *};
use crate::CoreError;
use crate::clock::Clock;
use crate::restore_at_rest::catalog::HELD_MARKER_LOADS;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, finish, review};

const RELEASE_AT: i64 = 20_000;

fn seed_copied_rows(store: &Store) {
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=7, catalog_semver=NULL, archive_sha256=NULL
           WHERE package='example--legacy';
         INSERT INTO agent_move_holds VALUES ('agent-legacy','archived','saved','archive-id',1);
         INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                                     state_epoch,op_kinds,generation,installed,revoked_at,
                                     catalog_semver,archive_sha256)
           SELECT package,versions.version,item_id,incarnation,code_hash,script,manifest,
                  state_epoch,op_kinds,generation,0,NULL,
                  catalog_semver,CASE WHEN versions.version=2 THEN 'another-digest' ELSE archive_sha256 END
           FROM catalog_installs, (
                SELECT 2 AS version UNION ALL SELECT 3 UNION ALL SELECT 4
           ) versions WHERE package='example--deny';",
    );
    store
        .write(|tx| {
            for (flow, owner, package, version, copy) in [
                ("denied-copy", "agent-denied", "example--deny", 1, true),
                ("control-copy", "agent-control", "example--deny", 2, true),
                ("legacy-copy", "agent-legacy", "example--legacy", 1, true),
                ("denied-instance", "agent-denied", "example--deny", 1, false),
                ("control-instance", "agent-control", "example--deny", 2, false),
                ("legacy-instance", "agent-legacy", "example--legacy", 1, false),
            ] {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,package,state,disabled_by,removed_by,approved_version,created_at)
                     VALUES(?1,?2,?3,'disabled','operator:pause','prior-attribution',?4,1)",
                    params![flow, owner, package, version],
                )?;
                if copy {
                    tx.execute(
                        "INSERT INTO catalog_copies(flow_id,agent_id,package,intent,intent_seq,version,serving_install_id)
                         VALUES(?1,?2,?3,'on',3,?4,?1||'-install')",
                        params![flow, owner, package, version],
                    )?;
                } else {
                    tx.execute(
                        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                         VALUES(?1,'{}','[]',100000,?2)",
                        params![flow, version],
                    )?;
                }
                tx.execute(
                    "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                     VALUES(?1,?2,'{\"interval\":\"1m\"}','disabled',1,60001,1)",
                    params![flow, version],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

pub(super) fn record_denial(store: &Store, denied: &Root) {
    assert!(
        store
            .read(|conn| Ok(load_state(conn)?.unwrap().marker.denials.is_empty()))
            .unwrap()
    );
    let mut read = reply("degraded", true, std::slice::from_ref(denied));
    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["pinned_status"] = json!([
        {"name":denied.item_id, "version":denied.catalog_semver, "state":"revoked"}
    ]);
    save(store, &position(store), &GenerationEvidence::decode(&read));
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            assert!(marker.pin_denied(&marker.baseline[&denied.package]));
            assert!(marker.selection.is_none());
            Ok(())
        })
        .unwrap();
}

fn pins(conn: &Connection) -> crate::Result<Vec<(i64, Option<i64>)>> {
    Ok(conn
        .prepare("SELECT installed,revoked_at FROM catalog_installs ORDER BY package,version")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

#[test]
fn finish_revocations_reopen_exact_denials_and_legacy_rows_quietly() {
    let f = catalog_runtime();
    commit(
        &f.rt,
        "copied",
        vec![template_root("deny", 1), template_root("legacy", 1)],
    );
    seed_copied_rows(f.rt.store());
    assert!(
        prepare(f.rt.store(), INPUTS)
            .unwrap()
            .held_flow_ids
            .is_empty()
    );
    let f = f.reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    record_denial(store, &template_root("deny", 1));

    // Model leftover scheduled work on already-paused rows. Preparation
    // normally stops it; the release must clean up even previously revoked rows.
    exec(
        store,
        "UPDATE catalog_installs SET revoked_at=9 WHERE package='example--deny' AND version=4;
         UPDATE schedules SET state='active' WHERE flow_id LIKE 'denied-%' OR flow_id LIKE 'legacy-%';
         INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
           SELECT flow_id,flow_id,version,60001,'{}',1 FROM schedules WHERE state='active';",
    );
    let before = snapshot(store, true);
    assert_eq!(before["schedules"].len(), 6);
    assert_eq!(before["schedule_fires"].len(), 4);
    assert_eq!(
        store.read(pins).unwrap(),
        [(1, None), (0, None), (0, None), (0, Some(9)), (1, Some(7))]
    );

    HELD_MARKER_LOADS.set(0);
    assert_eq!(
        finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    assert_eq!(HELD_MARKER_LOADS.get(), 1);
    let f = f.reopen_serving();
    let store = f.rt.store();
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    check_flags(
        store,
        &[
            ("deny", 1, true, true),
            ("deny", 2, false, true),
            ("deny", 3, false, true),
            ("deny", 4, false, true),
            ("legacy", 1, true, true),
        ],
    );
    assert_eq!(
        store.read(pins).unwrap(),
        [
            (1, Some(RELEASE_AT)),
            (0, None),
            (0, Some(RELEASE_AT)),
            (0, Some(9)),
            (1, Some(7))
        ]
    );
    store
        .read(|conn| {
            assert_eq!(
                rows(conn, "SELECT flow_id,state FROM schedules ORDER BY flow_id")?,
                ["control-copy", "control-instance", "denied-instance", "legacy-instance"]
                    .map(|flow| vec![SqlValue::Text(flow.into()), SqlValue::Text("disabled".into())])
            );
            assert!(rows(conn, "SELECT * FROM schedule_fires")?.is_empty());
            assert_eq!(
                rows(conn, "SELECT flow_id,removed_at FROM flows WHERE removed=1 ORDER BY flow_id")?,
                ["denied-instance", "legacy-instance"]
                    .map(|flow| vec![SqlValue::Text(flow.into()), SqlValue::Integer(RELEASE_AT)])
            );
            assert!(rows(conn, "SELECT flow_id FROM flows WHERE state<>'disabled'
                               OR disabled_by IS NOT 'operator:pause' OR removed_by IS NOT 'prior-attribution'")?.is_empty());
            assert!(rows(conn, "SELECT flow_id FROM flows JOIN catalog_copies c USING(flow_id)
                               WHERE approved_version IS NOT c.version OR removed=1")?.is_empty());
            Ok(())
        })
        .unwrap();

    let after = snapshot(store, true);
    for table in [
        "catalog_copies",
        "catalog_copy_cards",
        "catalog_generation",
        "classify_costs",
        "outbox",
        "schedule_dropped",
        "template_event_outbox",
        "template_instances",
    ] {
        assert_eq!(after[table], before[table], "{table}");
    }
    exec(store, "DELETE FROM meta WHERE key='restore.catalog'");
    let before_repeat = snapshot(store, true);
    HELD_MARKER_LOADS.set(0);
    assert_eq!(
        finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Repeat { receipt: None }
    );
    assert_eq!(HELD_MARKER_LOADS.get(), 0);
    assert_eq!(snapshot(store, true), before_repeat);
}

#[test]
fn finish_revocations_reject_invalid_marker_even_for_stale_review() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    apply(&f.rt, "held", false, vec![root("copy", 1)], false);
    let valid = store
        .read(|conn| Ok(load_state(conn)?.unwrap().marker))
        .unwrap();
    let stale = |choice| FinishDecision::Reviewed {
        review_id: "stale",
        choice,
        findings: &[],
    };

    let before = snapshot(store, true);
    assert_eq!(
        finish(store, INPUTS.run_id, stale(ReleaseChoice::KeepAllOff)).unwrap(),
        FinishOutcome::Changed
    );
    assert_eq!(snapshot(store, true), before);

    for (sql, reason) in [
        ("DELETE FROM meta WHERE key='restore.catalog'", "missing marker"),
        ("UPDATE meta SET value='{' WHERE key='restore.catalog'", "restore.catalog:"),
        ("UPDATE meta SET value=json_set(value,'$.selection.sequence',99) WHERE key='restore.catalog'",
         "selection does not match"),
        ("UPDATE meta SET value=json_set(value,'$.baseline.\"example--copy\".version',0) WHERE key='restore.catalog'",
         "invalid baseline identity"),
        ("UPDATE meta SET value=json_set(value,'$.denials',json('[{\"item_id\":\"\",\"catalog_semver\":\"1.0.0\",\"archive_sha256\":\"digest\"}]'))
          WHERE key='restore.catalog'", "incomplete denied pin"),
        ("UPDATE meta SET value=json_set(value,'$.selection.pending_withdrawals',json('[\"\"]'))
          WHERE key='restore.catalog'", "invalid pending withdrawal"),
        ("UPDATE meta SET value=json_set(value,'$.selection.pending_withdrawals',json('[\"example--copy\"]'))
          WHERE key='restore.catalog'", "invalid pending withdrawal"),
    ] {
        store.write(|tx| valid.save(tx)).unwrap();
        exec(store, sql);
        let before = snapshot(store, true);
        for choice in [ReleaseChoice::KeepAllOff, ReleaseChoice::SwitchBackOn] {
            assert!(matches!(finish(store, INPUTS.run_id, stale(choice)),
                Err(CoreError::Corrupt(message)) if message.contains(reason)), "{reason}");
            assert_eq!(snapshot(store, true), before);
        }
    }
}

#[test]
fn finish_revocations_roll_back_if_a_selected_flow_is_retired() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    apply(
        &f.rt,
        "confirmed",
        true,
        vec![root("copy", 1), template_root("template", 1)],
        false,
    );
    exec(
        store,
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation)
         VALUES ('settling-copy','unrelated','agent-settling','on',1,'moving',1);",
    );
    let snapshot_for_review = review::read_store(store).unwrap().unwrap();
    let findings = review::cleared(&snapshot_for_review);
    let review::Join::Review(review) = snapshot_for_review.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    let switch_back_on = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };

    // Review normally rules revocations out. Inject one during detach to
    // exercise the final guard with the selection already computed.
    for flow in ["copy", "template"] {
        assert!(review.would_resume().contains(flow));
        exec(
            store,
            &format!(
                "CREATE TRIGGER revoke_after_review AFTER UPDATE ON catalog_copies
             WHEN OLD.flow_id='settling-copy' BEGIN
                 UPDATE catalog_installs SET revoked_at=7 WHERE package='example--{flow}';
             END;"
            ),
        );
        let before = snapshot(store, true);
        HELD_MARKER_LOADS.set(0);
        assert!(matches!(finish(store, INPUTS.run_id, switch_back_on()),
            Err(CoreError::Corrupt(message)) if message == format!("selected Catalog flow {flow} cannot be rearmed")));
        assert_eq!(HELD_MARKER_LOADS.get(), 1);
        assert_eq!(snapshot(store, true), before);
        exec(store, "DROP TRIGGER revoke_after_review");
    }
    assert!(matches!(
        finish(store, INPUTS.run_id, switch_back_on()).unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
}
