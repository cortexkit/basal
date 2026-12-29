use super::{ordinary_denials::commit, *};
use crate::clock::Clock;
use crate::packages::PackageError;
use crate::restore_at_rest::catalog::DeniedPin;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, finish, review};
use crate::{
    CoreError, agent_move, run_log::SegmentState, run_store_sql, templates::NO_INSTANCE_END,
};

const RELEASE_AT: i64 = 20_000;

fn query(store: &Store, sql: &str) -> Vec<Vec<SqlValue>> {
    store.read(|conn| rows(conn, sql)).unwrap()
}

fn run_log_state(store: &Store) -> (run_store_sql::EpochLsn, Vec<run_store_sql::Segment>) {
    store
        .read(|conn| {
            let meta = run_store_sql::meta(conn)?;
            Ok((meta.log_hwm, run_store_sql::segments(conn, meta.log_epoch)?))
        })
        .unwrap()
}

fn seed_backup_flows(store: &Store, reviewed: bool) {
    store
        .write(|tx| {
            for (flow, owner, package, version) in [
                ("denied-current", "current", "example--denied", 2),
                ("denied-historical", "history", "example--denied", 1),
                ("withdrawn-direct", "direct", "example--withdrawn", 1),
                ("withdrawn-archived", "archived", "example--withdrawn", 1),
                ("retained-paused", "paused", "example--unrelated", 1),
                ("selected", AGENT, "example--unrelated", 1),
            ] {
                let pause = (!(reviewed && flow == "selected")).then_some("operator:pause");
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,package,state,disabled_by,approved_version,created_at)
                     VALUES(?1,?2,?3,IIF(?5 IS NULL,'enabled','disabled'),?5,?4,1)",
                    params![flow, owner, package, version, pause],
                )?;
                tx.execute(
                    "INSERT INTO catalog_copies(flow_id,agent_id,package,intent,intent_seq,version,
                                                event_seq,event_state,serving_install_id,approved_via,
                                                serving_had_statements)
                     VALUES(?1,?2,?3,'on',1,?4,1,json_object('state','ensured','version',?4),
                            ?1||'-install','catalog_install',?3='example--withdrawn')",
                    params![flow, owner, package, version],
                )?;
            }
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,package,state,disabled_by,approved_version,created_at)
                 VALUES('ongoing','archived','example--withdrawn','disabled','operator:pause',1,1);
                 INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 SELECT flow_id,approved_version,'{\"interval\":\"1m\"}',
                        IIF(state='enabled','active','disabled'),1,IIF(state='enabled',60001,NULL),1
                 FROM flows;",
            )?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at)
                 VALUES('ongoing','{}','[]',1,?1)",
                [NO_INSTANCE_END],
            )?;
            agent_move::archive(tx, "archived", "saved", "archive-id", 1)?;
            Ok(())
        })
        .unwrap();
}

fn report_revoked(store: &Store, id: &str, denied: &[Root]) {
    let mut read = reply(id, true, denied);
    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["pinned_status"] = json!(
        denied
            .iter()
            .map(|r| json!({"name":r.item_id, "version":r.catalog_semver, "state":"revoked"}))
            .collect::<Vec<_>>()
    );
    save(store, &position(store), &GenerationEvidence::decode(&read));
}

fn held_fixture(reviewed: bool) -> (TestRuntime, i64) {
    let f = catalog_runtime();
    commit(&f.rt, "historical", vec![root("denied", 1)]);
    let mut withdrawn = template_root("withdrawn", 1);
    let mut manifest: Value = serde_json::from_str(&withdrawn.manifest).unwrap();
    manifest["template"]["max_lifetime"] = json!("until_stopped");
    withdrawn.manifest = manifest.to_string();
    commit(
        &f.rt,
        "backup",
        vec![root("denied", 2), withdrawn, root("unrelated", 1)],
    );
    seed_backup_flows(f.rt.store(), reviewed);
    let summary = prepare(f.rt.store(), INPUTS).unwrap();
    if reviewed {
        assert_eq!(summary.held_flow_ids, ["selected"]);
    } else {
        assert!(summary.held_flow_ids.is_empty());
    }

    let f = f.reopen_serving();
    let store = f.rt.store();
    store.set_clock(Clock::manual(RELEASE_AT));
    let historical_denials = [root("denied", 1), root("missing", 1)];
    let current_denial = [root("denied", 2)];
    report_revoked(store, "old-active", &historical_denials);
    report_revoked(store, "other-active", &current_denial);
    apply(&f.rt, "ready", false, vec![root("hold-only", 1)], false);
    let (active, _) = apply(
        &f.rt,
        "active",
        true,
        vec![root("denied", 2), root("unrelated", 1)],
        false,
    );
    assert_selection(
        store,
        "active",
        &["example--unrelated"],
        &["example--hold-only", "example--withdrawn"],
    );
    store
        .read(|conn| {
            let marker = load_state(conn)?.unwrap().marker;
            assert_eq!(
                marker.denials,
                historical_denials
                    .into_iter()
                    .chain(current_denial)
                    .map(|r| DeniedPin {
                        item_id: r.item_id,
                        catalog_semver: r.catalog_semver,
                        archive_sha256: r.archive_sha256,
                    })
                    .collect()
            );
            assert!(!marker.baseline.contains_key("example--hold-only"));
            assert!(
                !marker
                    .selection
                    .unwrap()
                    .packages
                    .contains_key("example--hold-only")
            );
            Ok(())
        })
        .unwrap();
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    (f, active.progress().committed)
}

fn assert_installs(store: &Store, released: bool) {
    assert_eq!(
        query(
            store,
            "SELECT package,version,installed,revoked_at IS NOT NULL,item_id,catalog_semver,archive_sha256,
                    awaiting_local_check
             FROM catalog_installs ORDER BY package,version",
        ),
        [
            ("denied", 1, false, released),
            ("denied", 2, true, released),
            ("hold-only", 1, !released, false),
            ("unrelated", 1, true, false),
            ("withdrawn", 1, !released, false),
        ]
        .map(|(name, version, installed, revoked)| {
            vec![
                SqlValue::Text(format!("example--{name}")),
                SqlValue::Integer(version),
                SqlValue::Integer(i64::from(installed)),
                SqlValue::Integer(i64::from(revoked)),
                SqlValue::Text(format!("@example/{name}")),
                SqlValue::Text(format!("{version}.0.0")),
                SqlValue::Text(format!("digest-{name}-{version}")),
                SqlValue::Integer(i64::from(released && name != "unrelated")),
            ]
        })
    );
}

fn current_review(store: &Store) -> (review::Review, Vec<review::Finding>) {
    let snapshot = review::read_store(store).unwrap().unwrap();
    let findings = review::cleared(&snapshot);
    let review::Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a current review");
    };
    assert_eq!(
        review
            .would_resume()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["selected"]
    );
    (review, findings)
}

const DENIED_APPROVALS: &str = "SELECT flow_id,c.version,approved_version,intent,removed
    FROM catalog_copies c JOIN flows USING (flow_id)
    WHERE c.package='example--denied' ORDER BY flow_id";
const DENIED_SCHEDULES: &str =
    "SELECT flow_id FROM schedules WHERE flow_id LIKE 'denied-%' ORDER BY flow_id";

#[test]
fn release_coverage_retires_the_same_catalog_rows_for_every_choice_after_reopen() {
    for (mode, choice) in [
        ("no review", None),
        ("keep all off", Some(ReleaseChoice::KeepAllOff)),
        ("switch back on", Some(ReleaseChoice::SwitchBackOn)),
    ] {
        let (f, sequence) = held_fixture(choice.is_some());
        let store = f.rt.store();
        assert_installs(store, false);
        let approvals = query(store, DENIED_APPROVALS);
        assert_eq!(
            approvals,
            [("denied-current", 2), ("denied-historical", 1)].map(|(id, version)| vec![
                SqlValue::Text(id.into()),
                SqlValue::Integer(version),
                SqlValue::Integer(version),
                SqlValue::Text("on".into()),
                SqlValue::Integer(0),
            ])
        );
        assert_eq!(query(store, DENIED_SCHEDULES).len(), 2);
        assert_eq!(
            query(
                store,
                "SELECT expires_at FROM template_instances JOIN flows USING (flow_id)
                          WHERE flow_id='ongoing' AND removed=0 AND disabled_by='operator:pause'"
            ),
            [vec![SqlValue::Integer(NO_INSTANCE_END)]]
        );
        assert_eq!(
            query(
                store,
                "SELECT agent_id FROM agent_move_holds WHERE kind='archived'"
            ),
            [vec![SqlValue::Text("archived".into())]]
        );
        assert_eq!(
            query(
                store,
                "SELECT flow_id FROM catalog_copies WHERE package='example--withdrawn'
                                 AND intent='on' AND detach_deferred IS NULL ORDER BY flow_id"
            ),
            ["withdrawn-archived", "withdrawn-direct"].map(|id| vec![SqlValue::Text(id.into())])
        );
        assert_eq!(
            query(
                store,
                "SELECT disabled_by FROM flows WHERE flow_id='retained-paused'
                          AND removed=0 AND state='disabled'"
            ),
            [vec![SqlValue::Text("operator:pause".into())]]
        );
        let preserved = [
            "SELECT * FROM flows WHERE flow_id IN ('retained-paused','withdrawn-archived') ORDER BY flow_id",
            "SELECT * FROM schedules WHERE flow_id IN ('retained-paused','withdrawn-archived') ORDER BY flow_id",
            "SELECT * FROM catalog_copies WHERE flow_id='retained-paused'",
        ]
        .map(|sql| {
            let before = query(store, sql);
            assert!(!before.is_empty(), "{sql}");
            (sql, before)
        });
        let before = snapshot(store, true);
        let reviewed = choice.map(|choice| (choice, current_review(store)));
        let decision = || match &reviewed {
            Some((choice, (review, findings))) => FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: *choice,
                findings,
            },
            None => FinishDecision::NoReview,
        };
        let FinishOutcome::Recorded { receipt } = finish(store, INPUTS.run_id, decision()).unwrap()
        else {
            panic!("expected release for {mode}");
        };
        assert_eq!(receipt.is_some(), choice.is_some());
        let f = f.reopen_serving();
        let store = f.rt.store();
        assert!(matches!(store.restore_hold(), RestoreHold::Absent));
        assert_installs(store, true);
        assert_eq!(query(store, DENIED_APPROVALS), approvals);
        assert!(query(store, DENIED_SCHEDULES).is_empty());
        assert_eq!(
            query(store, "SELECT flow_id FROM flows JOIN catalog_copies USING (flow_id)
                          WHERE flow_id='withdrawn-direct' AND flows.removed=1 AND flows.removed_by='catalog'
                            AND approved_version IS NULL AND intent='off' AND version IS NULL"),
            [vec![SqlValue::Text("withdrawn-direct".into())]]
        );
        assert_eq!(
            query(
                store,
                "SELECT detach_generation FROM catalog_copies WHERE flow_id='withdrawn-archived'
                          AND detach_deferred='archived' AND intent='on' AND version=1"
            ),
            [vec![SqlValue::Integer(sequence)]]
        );
        assert_eq!(
            query(store, "SELECT flow_id FROM flows WHERE flow_id='ongoing' AND removed=1
                          AND removed_at IS NOT NULL AND state='disabled' AND disabled_by='operator:pause'
                          AND removed_by IS NULL"),
            [vec![SqlValue::Text("ongoing".into())]]
        );
        for (sql, original) in preserved {
            assert_eq!(query(store, sql), original, "{mode}: {sql}");
        }
        let resumed = choice == Some(ReleaseChoice::SwitchBackOn);
        let state = if resumed { "enabled" } else { "disabled" };
        let schedule = if resumed { "active" } else { "disabled" };
        assert_eq!(
            query(
                store,
                "SELECT flows.state,schedules.state FROM flows JOIN schedules USING (flow_id)
                          WHERE flow_id='selected' AND removed=0"
            ),
            [vec![
                SqlValue::Text(state.into()),
                SqlValue::Text(schedule.into())
            ]]
        );
        assert!(
            query(
                store,
                "SELECT flow_id FROM schedules WHERE flow_id='withdrawn-direct'
                             OR (flow_id='ongoing' AND state='active')"
            )
            .is_empty()
        );
        let mut after = snapshot(store, true);
        assert!(after["schedule_fires"].is_empty());
        for table in [
            "agent_move_holds",
            "catalog_copy_cards",
            "catalog_use_calls",
            "decision_cards",
            "flow_owner_notice_latches",
            "flow_version_event_outbox",
            "install_cards",
            "outbox",
            "package_cards",
            "template_event_outbox",
        ] {
            assert_eq!(after[table], before[table], "{mode}: {table}");
        }

        assert_eq!(
            finish(store, INPUTS.run_id, decision()).unwrap(),
            FinishOutcome::Repeat { receipt }
        );
        assert_eq!(snapshot(store, true), after);
        let lease = store.persisted_lease_epoch_on_writer().unwrap();
        let (log_hwm, segments) = run_log_state(store);
        let f = f.reopen_serving();
        let store = f.rt.store();
        assert!(store.persisted_lease_epoch_on_writer().unwrap() > lease);
        let (reopened_hwm, reopened_segments) = run_log_state(store);
        assert_eq!(reopened_hwm.log_epoch, log_hwm.log_epoch);
        assert!(reopened_hwm.lsn >= log_hwm.lsn);
        for segment in segments.iter().filter(|s| s.state == SegmentState::Active) {
            assert!(reopened_segments.contains(segment), "lost {segment:?}");
        }
        assert!(reopened_segments.iter().any(|segment| {
            segment.seq == reopened_hwm.lsn.sequence && segment.state == SegmentState::Active
        }));

        // A serving reopen acquires the lease and opens a run-log segment.
        // Compare everything else, including the other metadata keys, exactly.
        let mut reopened = snapshot(store, true);
        let log_hwm_key = SqlValue::Text("log_hwm".into());
        for snapshot in [&mut after, &mut reopened] {
            snapshot.remove("cortexkit_fence");
            snapshot.remove("run_log_segments");
            snapshot
                .get_mut("meta")
                .unwrap()
                .retain(|row| row[0] != log_hwm_key);
        }
        for (table, original) in after {
            assert_eq!(reopened.remove(&table), Some(original), "{mode}: {table}");
        }
        assert!(reopened.is_empty());

        let generation = commit(&f.rt, "later", vec![root("missing", 1)]);
        assert_eq!(
            query(
                store,
                "SELECT version FROM catalog_installs WHERE package='example--missing'
                          AND installed=1 AND revoked_at IS NOT NULL"
            ),
            [vec![SqlValue::Integer(1)]]
        );
        assert!(matches!(
            f.rt.ensure_catalog_instance(
                PackageReconciler::Core,
                "example--missing",
                AGENT,
                generation,
                Default::default(),
            ),
            Err(PackageError::Refused {
                code: "version_revoked",
                ..
            })
        ));
    }
}

#[test]
fn release_coverage_rolls_back_all_retirement_when_release_cannot_commit() {
    let (f, _) = held_fixture(true);
    let store = f.rt.store();
    let (review, findings) = current_review(store);
    let decision = |review_id| FinishDecision::Reviewed {
        review_id,
        choice: ReleaseChoice::SwitchBackOn,
        findings: &findings,
    };

    let before = snapshot(store, true);
    assert_eq!(
        finish(store, INPUTS.run_id, decision("stale")).unwrap(),
        FinishOutcome::Changed
    );
    assert_eq!(snapshot(store, true), before);

    // Fail at COMMIT, after both hold markers are deleted. Leave a deferred
    // violation only if both versions were revoked, the withdrawn copy and
    // instance were removed, and the unrelated flow was reenabled.
    exec(
        store,
        "CREATE TABLE release_fault (missing_key TEXT REFERENCES meta(key) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_release AFTER DELETE ON meta
         WHEN OLD.key IN ('restore.at_rest','restore.local_initialization')
          AND NOT EXISTS (SELECT 1 FROM meta WHERE key IN ('restore.at_rest','restore.local_initialization'))
          AND (SELECT count(*) FROM catalog_installs WHERE package='example--denied' AND revoked_at IS NOT NULL)=2
          AND EXISTS (SELECT 1 FROM catalog_installs WHERE package='example--withdrawn' AND installed=0)
          AND EXISTS (SELECT 1 FROM catalog_copies WHERE flow_id='withdrawn-direct' AND intent='off' AND removed_by='catalog')
          AND EXISTS (SELECT 1 FROM flows WHERE flow_id='ongoing' AND removed=1)
          AND EXISTS (SELECT 1 FROM flows WHERE flow_id='selected' AND state='enabled')
         BEGIN INSERT INTO release_fault VALUES ('missing-test-key'); END;",
    );
    let before = snapshot(store, true);
    let error = finish(store, INPUTS.run_id, decision(review.review_id())).unwrap_err();
    assert!(
        matches!(&error, CoreError::Store(message) if message.contains("FOREIGN KEY constraint failed")),
        "{error}"
    );
    assert_eq!(snapshot(store, true), before);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    assert_installs(store, false);

    exec(
        store,
        "DROP TRIGGER reject_release; DROP TABLE release_fault;",
    );
    assert!(matches!(
        finish(store, INPUTS.run_id, decision(review.review_id())).unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
    let f = f.reopen_serving();
    assert!(matches!(f.rt.store().restore_hold(), RestoreHold::Absent));
    assert_installs(f.rt.store(), true);
}
