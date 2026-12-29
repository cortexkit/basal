use super::{
    finish_local_check::check_flags, finish_revocations::record_denial, ordinary_denials::commit, *,
};
use crate::clock::Clock;
use crate::packages::PackageError;
use crate::restore_at_rest::catalog::Marker;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, finish, review};
use crate::{CoreError, agent_move};

const RELEASE_AT: i64 = 20_000;

fn query(store: &Store, sql: &str) -> Vec<Vec<SqlValue>> {
    store.read(|conn| rows(conn, sql)).unwrap()
}

fn paused_source() -> TestRuntime {
    let f = catalog_runtime();
    commit(
        &f.rt,
        "backup",
        vec![
            root("gone", 1),
            template_root("watch", 1),
            template_root("keep", 1),
        ],
    );
    let store = f.rt.store();
    exec(
        store,
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,serving_install_id,serving_had_statements)
         SELECT flow_id,'example--gone',flow_id,'on',10,1,flow_id||'-install',1 FROM (
           SELECT 'direct' AS flow_id UNION ALL SELECT 'settled' UNION ALL SELECT 'archived'
           UNION ALL SELECT 'older-defer' UNION ALL SELECT 'older-detach' UNION ALL SELECT 'frozen');
         INSERT INTO flows(flow_id,owner,package,state,disabled_by,approved_version,created_at)
         SELECT flow_id,agent_id,package,'disabled','operator:pause',version,1 FROM catalog_copies;
         UPDATE catalog_copies SET event_seq=1,event_state='{\"state\":\"ensured\",\"version\":1}'
             WHERE flow_id='archived';
         UPDATE catalog_copies SET detach_deferred='moving',detach_generation=1 WHERE flow_id='settled';
         UPDATE catalog_copies SET detach_deferred='archived',detach_generation=1 WHERE flow_id='older-defer';
         UPDATE catalog_copies SET intent='off',removed_by='catalog',version=NULL,
             serving_install_id=NULL,serving_had_statements=0 WHERE flow_id='older-detach';
         UPDATE flows SET removed=1,removed_by='catalog',removed_at=1,approved_version=NULL WHERE flow_id='older-detach';
         INSERT INTO flows(flow_id,owner,package,state,disabled_by,removed_by,approved_version,created_at)
         VALUES ('paused','direct','example--watch','disabled','operator:pause','prior-attribution',1,1),
                ('ongoing','direct','example--watch','disabled','operator:pause',NULL,1,1),
                ('archived-watch','archived','example--watch','disabled','operator:pause',NULL,1,1),
                ('expired','direct','example--watch','disabled','operator:pause',NULL,1,1),
                ('unrelated','direct','example--keep','disabled','operator:pause',NULL,1,1);
         INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at)
         SELECT flow_id,'{}','[]',1,CASE flow_id WHEN 'expired' THEN 500
               WHEN 'ongoing' THEN 9223372036854775807 ELSE 100000 END
         FROM flows WHERE package IN ('example--watch','example--keep');",
    );
    store
        .write(|tx| {
            for agent in ["archived", "older-defer"] {
                agent_move::archive(tx, agent, "saved", "archive-id", 1)?;
            }
            Ok(())
        })
        .unwrap();
    assert!(prepare(store, INPUTS).unwrap().held_flow_ids.is_empty());
    f.reopen_serving()
}

#[test]
fn finish_withdrawals_detaches_and_retires_quietly_after_reopen() {
    let f = paused_source();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    record_denial(store, &root("gone", 1));
    apply(&f.rt, "ready", false, vec![root("new", 1)], false);
    assert_selection(store, "ready", &[], &[]);
    let (active, _) = apply(&f.rt, "active", true, vec![template_root("keep", 1)], false);
    assert_selection(
        store,
        "active",
        &["example--keep"],
        &["example--gone", "example--new", "example--watch"],
    );
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            assert!(!marker.baseline.contains_key("example--new"));
            assert!(
                !marker
                    .selection
                    .unwrap()
                    .packages
                    .contains_key("example--new")
            );
            Ok(())
        })
        .unwrap();
    store
        .write(|tx| {
            agent_move::freeze(tx, "frozen", "move", 1)?.unwrap();
            Ok(())
        })
        .unwrap();
    // Work left on already paused rows must be retired according to the
    // package withdrawal, not according to the review's set of held flows.
    exec(
        store,
        "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
         SELECT flow_id,1,'{\"interval\":\"1m\"}',
                CASE WHEN flow_id IN ('direct','settled','paused','ongoing','archived-watch')
                     THEN 'active' ELSE 'disabled' END,1,60001,1 FROM flows WHERE removed=0;
         INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
         SELECT flow_id,flow_id,version,60001,'{}',1 FROM schedules WHERE state='active';
         INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('direct','counter','42',2,1);",
    );
    let installs = "SELECT package,installed,revoked_at FROM catalog_installs ORDER BY package";
    let copies = "SELECT flow_id,intent_seq,detach_deferred,detach_generation FROM catalog_copies ORDER BY flow_id";
    let unchanged_copies = "SELECT * FROM catalog_copies WHERE flow_id IN ('older-defer','older-detach') ORDER BY flow_id";
    let unchanged_flows = "SELECT * FROM flows WHERE flow_id IN ('archived','frozen','older-defer','older-detach','unrelated','expired') ORDER BY flow_id";
    let unchanged_schedules = "SELECT * FROM schedules WHERE flow_id IN ('archived','frozen','older-defer','unrelated','expired') ORDER BY flow_id";
    let preserved_copies = query(store, unchanged_copies);
    let preserved_flows = query(store, unchanged_flows);
    let preserved_schedules = query(store, unchanged_schedules);
    let before = snapshot(store, true);
    let install = |name: &str, installed, revoked| {
        vec![
            SqlValue::Text(format!("example--{name}")),
            SqlValue::Integer(installed),
            revoked,
        ]
    };
    assert_eq!(
        query(store, installs),
        ["gone", "keep", "new", "watch"].map(|name| install(name, 1, SqlValue::Null))
    );
    assert_eq!(before["schedule_fires"].len(), 5);

    assert_eq!(
        finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let store = f.rt.store();
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    assert_eq!(
        query(store, installs),
        [
            install("gone", 0, SqlValue::Integer(RELEASE_AT)),
            install("keep", 1, SqlValue::Null),
            install("new", 0, SqlValue::Null),
            install("watch", 0, SqlValue::Null),
        ]
    );
    let sequence = active.progress().committed;
    let deferred = |flow: &str, reason: &str, generation| {
        vec![
            SqlValue::Text(flow.into()),
            SqlValue::Integer(10),
            SqlValue::Text(reason.into()),
            SqlValue::Integer(generation),
        ]
    };
    let detached = |flow: &str, seq| {
        vec![
            SqlValue::Text(flow.into()),
            SqlValue::Integer(seq),
            SqlValue::Null,
            SqlValue::Null,
        ]
    };
    assert_eq!(
        query(store, copies),
        [
            deferred("archived", "archived", sequence),
            detached("direct", 11),
            deferred("frozen", "moving", sequence),
            deferred("older-defer", "archived", 1),
            detached("older-detach", 10),
            detached("settled", 11),
        ]
    );
    assert_eq!(query(store, unchanged_copies), preserved_copies);
    assert_eq!(query(store, unchanged_flows), preserved_flows);
    assert_eq!(query(store, unchanged_schedules), preserved_schedules);
    assert_eq!(
        query(
            store,
            "SELECT flow_id FROM flows WHERE removed=1 AND removed_at=20000
                         AND state='disabled' AND disabled_by='operator:pause' ORDER BY flow_id"
        ),
        ["archived-watch", "direct", "ongoing", "paused", "settled"]
            .map(|id| vec![SqlValue::Text(id.into())])
    );
    assert_eq!(
        query(store, "SELECT removed_by FROM flows WHERE flow_id='paused'"),
        [vec![SqlValue::Text("prior-attribution".into())]]
    );
    assert_eq!(query(store, "SELECT flow_id FROM flows WHERE flow_id IN ('direct','settled')
                             AND approved_version IS NULL AND removed_by='catalog' ORDER BY flow_id"),
        ["direct", "settled"].map(|id| vec![SqlValue::Text(id.into())]));
    assert!(query(store, "SELECT * FROM kv").is_empty());
    assert!(
        query(
            store,
            "SELECT flow_id FROM schedules WHERE state='active' OR flow_id IN ('direct','settled')"
        )
        .is_empty()
    );
    check_flags(
        store,
        &[
            ("gone", 1, false, true),
            ("keep", 1, true, false),
            ("new", 1, false, true),
            ("watch", 1, false, true),
        ],
    );
    let after = snapshot(store, true);
    assert!(after["schedule_fires"].is_empty());
    for table in [
        "agent_move_holds",
        "catalog_copy_cards",
        "catalog_copy_history",
        "catalog_generation",
        "catalog_use_calls",
        "outbox",
        "revoked_install_ids",
        "template_event_outbox",
        "template_instances",
    ] {
        assert_eq!(after[table], before[table], "{table}");
    }

    assert!(
        store
            .write(|tx| agent_move::reopen(tx, "archived", "saved", RELEASE_AT))
            .unwrap()
    );
    assert_eq!(
        query(store, "SELECT removed FROM flows WHERE flow_id='archived'"),
        [vec![SqlValue::Integer(1)]]
    );
    // Reopening the archive announces the removal here. The copied installation
    // ID does not authorize revoking a permission on this computer.
    assert_eq!(
        query(
            store,
            "SELECT flow_id FROM outbox WHERE kind='flow_copy_changed.v1'"
        ),
        [vec![SqlValue::Text("archived".into())]]
    );
    let revokes = "SELECT * FROM outbox WHERE kind='secret.revoke_flow_grants'";
    assert!(query(store, revokes).is_empty());
    let generation = commit(&f.rt, "reinstall", vec![root("gone", 1)]);
    assert!(matches!(
        f.rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "example--gone",
            AGENT,
            generation,
            Default::default()
        ),
        Err(PackageError::Refused {
            code: "version_revoked",
            ..
        })
    ));
}

#[test]
fn finish_withdrawals_leaves_unconfirmed_omissions_and_version_changes_installed() {
    for mode in ["no-selection", "ready-only", "protected-active"] {
        let f = catalog_runtime();
        let generation = commit(&f.rt, "backup", vec![root("kept", 1), root("versioned", 1)]);
        for package in ["example--kept", "example--versioned"] {
            assert_eq!(
                f.rt.ensure_catalog_instance(
                    PackageReconciler::Core,
                    package,
                    AGENT,
                    generation,
                    Default::default()
                )
                .unwrap()["state"],
                "ensured"
            );
        }
        exec(
            f.rt.store(),
            "UPDATE flows SET state='disabled',disabled_by='operator:pause'",
        );
        assert!(
            prepare(f.rt.store(), INPUTS)
                .unwrap()
                .held_flow_ids
                .is_empty()
        );
        let f = f.reopen_serving();
        let store = f.rt.store();
        store.set_clock(Clock::manual(RELEASE_AT));
        if mode == "no-selection" {
            store
                .read(|conn| {
                    assert!(load_state(conn)?.unwrap().marker.selection.is_none());
                    Ok(())
                })
                .unwrap();
        } else {
            let active = mode == "protected-active";
            let (_, omissions_held) = apply(&f.rt, mode, active, vec![root("versioned", 2)], true);
            assert_eq!(omissions_held, usize::from(active));
            let confirmed = if active {
                &["example--versioned"][..]
            } else {
                &[]
            };
            assert_selection(store, mode, confirmed, &[]);
        }
        let before = snapshot(store, true);
        assert_eq!(before["catalog_copies"].len(), 2);
        assert_eq!(
            query(
                store,
                "SELECT version FROM catalog_installs WHERE package='example--versioned' AND installed=1"
            ),
            [vec![SqlValue::Integer(if mode == "no-selection" {
                1
            } else {
                2
            })]]
        );
        assert_eq!(
            finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
        let after = snapshot(store, true);
        for table in ["catalog_copies", "flows"] {
            assert_eq!(after[table], before[table], "{mode}: {table}");
        }
        // The flag is the only column that may change on these retained rows.
        let payloads = |snapshot: &BTreeMap<String, Vec<Vec<SqlValue>>>| {
            snapshot["catalog_installs"]
                .iter()
                .map(|row| row[..row.len() - 1].to_vec())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            payloads(&after),
            payloads(&before),
            "{mode}: install payloads"
        );
        let mut flags = vec![("kept", 1, true, true)];
        if mode == "no-selection" {
            flags.push(("versioned", 1, true, true));
        } else {
            flags.extend([
                ("versioned", 1, false, true),
                ("versioned", 2, true, mode == "ready-only"),
            ]);
        }
        check_flags(store, &flags);
        store
            .read(|conn| {
                let tx = conn.unchecked_transaction()?;
                let marker = Marker::load_released(&tx)?.unwrap();
                assert_eq!(
                    marker
                        .baseline
                        .keys()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    ["example--kept", "example--versioned"]
                );
                assert_eq!(
                    marker.baseline["example--versioned"].version,
                    flags.last().unwrap().1
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn finish_withdrawals_refuses_selected_copies_and_instances_before_rearming() {
    let f = candidates::mixed_fixture().reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    apply(
        &f.rt,
        "ready",
        false,
        vec![template_root("withdraw", 1)],
        false,
    );
    apply(
        &f.rt,
        "active",
        true,
        vec![root("copy", 1), template_root("template", 1)],
        false,
    );
    assert_selection(
        store,
        "active",
        &["example--copy", "example--template"],
        &["example--withdraw"],
    );
    let review_snapshot = review::read_store(store).unwrap().unwrap();
    let findings = review::cleared(&review_snapshot);
    let review::Join::Review(review) = review_snapshot.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    let switch_back_on = || FinishDecision::Reviewed {
        review_id: review.review_id(),
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };

    // Review excludes known withdrawals. Move a selected flow into the
    // withdrawn package during uninstallation to test the writer's guard.
    for (flow, change) in [
        ("copy", "UPDATE catalog_copies SET package='example--withdraw' WHERE flow_id='copy';"),
        ("copy", "UPDATE catalog_copies SET package='example--withdraw' WHERE flow_id='copy';
                   INSERT INTO agent_move_holds SELECT owner,'archived','saved','archive-id',1 FROM flows WHERE flow_id='copy';"),
        ("template", ""),
    ] {
        assert!(review.would_resume().contains(flow));
        exec(store, &format!(
            "CREATE TRIGGER withdrawing AFTER UPDATE OF installed ON catalog_installs
             WHEN OLD.package='example--withdraw' AND NEW.installed=0 BEGIN
                 UPDATE flows SET package='example--withdraw' WHERE flow_id='{flow}';
                 {change}
             END;"
        ));
        let before = snapshot(store, true);
        assert!(matches!(finish(store, INPUTS.run_id, switch_back_on()),
            Err(CoreError::Corrupt(message)) if message == format!("selected Catalog flow {flow} cannot be rearmed")));
        assert_eq!(snapshot(store, true), before);
        exec(store, "DROP TRIGGER withdrawing");
    }
    assert!(matches!(
        finish(store, INPUTS.run_id, switch_back_on()).unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
}
