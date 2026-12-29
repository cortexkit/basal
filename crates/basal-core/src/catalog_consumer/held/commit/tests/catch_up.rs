use super::{
    explicit_refusals::{answer, confirm_owner, filed, release, unbounded},
    finish_local_check::check_flags,
    ordinary_denials::{commit, rows_in_store},
    *,
};
use crate::catalog_consumer::{ActiveReconcile, confirmation::ConfirmationWrite};
use crate::restore_at_rest::catalog::Marker;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, finish};
use basal_host::consent::InstallChoice;
use std::collections::BTreeSet;

fn clocked(now: i64) -> TestRuntime {
    let mut f = catalog_runtime();
    let clock = crate::Clock::manual(now);
    std::sync::Arc::make_mut(&mut f.rt.config).clock = clock.clone();
    f.rt.store().set_clock(clock);
    f
}

fn confirm(rt: &Runtime, target: Root) -> crate::Result<ConfirmationWrite> {
    let position = rt.released_catalog_position()?.unwrap();
    let id = position
        .progress()
        .committed_id
        .as_deref()
        .unwrap_or("active");
    let value = reply(id, true, std::slice::from_ref(&target));
    let evidence = GenerationEvidence::decode(&value);
    let [candidate] = rt
        .catalog_confirmation_candidates(&position, &evidence)?
        .unwrap()
        .try_into()
        .ok()
        .unwrap();
    let prepared = rt.prepare_catalog_confirmation(candidate, target).unwrap();
    rt.commit_catalog_confirmation(prepared)
}

fn marker(store: &Store) -> Marker {
    store
        .write(|tx| Ok(Marker::load_released(tx)?.unwrap()))
        .unwrap()
}

fn ensure(rt: &Runtime, name: &str, agent: &str) -> Value {
    rt.ensure_catalog_instance(
        PackageReconciler::Core,
        &format!("example--{name}"),
        agent,
        1,
        Default::default(),
    )
    .unwrap()
}

fn pending(store: &Store) -> Vec<(String, String, u32)> {
    store
        .read(|conn| {
            Ok(conn
                .prepare(
                    "SELECT c.card_id,c.origin,c.version FROM catalog_copy_cards c
             WHERE state='pending' ORDER BY c.origin,c.card_id",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

#[test]
fn catch_up_uses_held_installed_versions_and_omission_removes_settled_version() {
    let f = catalog_runtime();
    assert!(
        rows_in_store(
            f.rt.store(),
            "SELECT value FROM meta WHERE key='restore.catalog'"
        )
        .is_empty()
    );
    commit(&f.rt, "backup", vec![unbounded("a", 1)]);
    assert_eq!(ensure(&f.rt, "a", AGENT)["state"], "pending");
    prepare(f.rt.store(), INPUTS).unwrap();
    let f = f.reopen_serving();
    apply(&f.rt, "held-a", false, vec![unbounded("a", 2)], false);
    apply(&f.rt, "held-b", false, vec![root("b", 1)], false);
    assert_eq!(
        finish(f.rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();
    let released = marker(store);
    assert_eq!(released.settled_versions["example--a"], 2);
    assert!(
        !released
            .selection
            .as_ref()
            .unwrap()
            .packages
            .contains_key("example--a")
    );
    let attempts = rows_in_store(store, "SELECT * FROM catalog_copy_cards");
    exec(
        store,
        "CREATE TRIGGER forbid_marker_rewrite BEFORE UPDATE ON meta
                 WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT,'unchanged marker'); END;",
    );
    commit(rt, "reissue", vec![unbounded("a", 2)]);
    assert_eq!(
        confirm(rt, unbounded("a", 2)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(marker(store), released);
    assert_eq!(
        rows_in_store(store, "SELECT * FROM catalog_copy_cards"),
        attempts
    );
    exec(store, "DROP TRIGGER forbid_marker_rewrite");

    let sequence = commit(rt, "updated", vec![unbounded("a", 3)]);
    assert_eq!(marker(store).settled_versions["example--a"], 3);
    assert_eq!(marker(store).baseline, released.baseline);
    assert!(matches!(
        rt.reconcile_active_catalog(sequence, &BTreeSet::from(["example--b".into()]), None)
            .unwrap(),
        ActiveReconcile::Complete
    ));
    assert!(!marker(store).settled_versions.contains_key("example--a"));
    assert_eq!(marker(store).baseline, released.baseline);
    commit(rt, "relist old", vec![unbounded("a", 1)]);
    assert_eq!(
        confirm(rt, unbounded("a", 1)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(marker(store).settled_versions["example--a"], 1);
    assert_eq!(
        rows_in_store(store, "SELECT * FROM catalog_copy_cards"),
        attempts
    );
}

#[test]
fn catch_up_after_cutover_reasks_only_current_local_attempts() {
    const FIRST_USE: &str = "agent_fedcba9876543210";
    const NO_PROOF: &str = "agent_1234567890abcdef";
    for version in [1, 2] {
        let f = catalog_runtime();
        for agent in [FIRST_USE, NO_PROOF] {
            f.catalog.add_agent(agent);
        }
        commit(&f.rt, "historical", vec![unbounded("a", 1)]);
        commit(&f.rt, "backup", vec![root("a", 3)]);
        let flow = ensure(&f.rt, "a", AGENT)["flow_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let f = release(f, None);
        let rt = &f.rt;
        let store = rt.store();
        confirm_owner(store);
        commit(rt, "waiting-a2", vec![unbounded("a", 2)]);
        assert_eq!(
            confirm(rt, unbounded("a", 2)).unwrap(),
            ConfirmationWrite::Confirmed {
                reserved_cards: true
            }
        );
        let [(update, origin, 2)]: [_; 1] = pending(store).try_into().unwrap() else {
            panic!("expected one update")
        };
        assert_eq!(origin, "update");
        let late = filed(rt, &update, InstallChoice::Approved);
        assert_eq!(late.subject, flow);
        let first = ensure(rt, "a", FIRST_USE);
        let no_proof = ensure(rt, "a", NO_PROOF);
        assert_eq!(first["state"], "pending");
        assert_eq!(no_proof["state"], "pending");
        store
            .write(|tx| {
                tx.execute(
                    // A sent grant request always has a key. Without it the
                    // ended attempt cannot prove which late reply it owns.
                    "UPDATE catalog_copy_cards SET had_statements=1,dedup_key=card_id WHERE card_id=?1",
                    [&update],
                )?;
                tx.execute(
                    "DELETE FROM local_install_ids WHERE install_id=(SELECT install_id
                        FROM catalog_copy_cards WHERE card_id=?1)",
                    [no_proof["card_id"].as_str().unwrap()],
                )?;
                Ok(())
            })
            .unwrap();

        commit(rt, "cutover-a1", vec![unbounded("a", 1)]);
        assert!(pending(store).is_empty());
        answer(rt, &late);
        assert_eq!(
            rows_in_store(
                store,
                "SELECT count(*) FROM outbox o JOIN catalog_copy_cards a
                    ON a.install_id=json_extract(o.body,'$.request.flow_install_id')
                    WHERE a.origin='update' AND o.kind='secret.revoke_flow_grants'"
            ),
            [vec![SqlValue::Integer(2)]]
        );
        assert_eq!(
            rows_in_store(
                store,
                "SELECT state,disposition,rejected_reason FROM catalog_copy_cards WHERE origin='update'"
            ),
            [vec![
                SqlValue::Text("stale".into()),
                SqlValue::Text("late_approval".into()),
                SqlValue::Text(crate::catalog_copy_cards::SUPERSEDED_FOR_CHECK.into())
            ]]
        );
        if version == 2 {
            commit(rt, "returned-a2", vec![unbounded("a", 2)]);
        }
        let f = f.reopen_serving();
        let rt = &f.rt;
        let store = rt.store();
        assert_eq!(
            confirm(rt, unbounded("a", version)).unwrap(),
            ConfirmationWrite::Confirmed {
                reserved_cards: true
            }
        );
        let [
            (first_id, first_origin, first_version),
            (update_id, update_origin, update_version),
        ]: [_; 2] = pending(store).try_into().unwrap();
        assert_eq!(
            (first_origin.as_str(), first_version),
            ("replacement", version)
        );
        assert_eq!(
            (update_origin.as_str(), update_version),
            ("update", version)
        );
        assert_ne!(first["card_id"], first_id);
        assert_ne!(update, update_id);
        let state = rt.flow(&flow).unwrap().unwrap();
        assert_eq!(state.approved_version, Some(3));
        assert!(!state.enabled);
        answer(rt, &late);
        assert_eq!(pending(store).len(), 2);
        assert_eq!(rt.flow(&flow).unwrap().unwrap().approved_version, Some(3));
        let marker = marker(store);
        assert_eq!(marker.settled_versions["example--a"], version);
        assert_eq!(marker.baseline["example--a"].version, 3);
    }
}

#[test]
fn catch_up_does_not_repeat_a_cutoff_attempt_after_a_second_restore() {
    let f = catalog_runtime();
    commit(&f.rt, "history", vec![unbounded("a", 1)]);
    commit(&f.rt, "backup", vec![unbounded("a", 2)]);
    let f = release(f, None);
    let rt = &f.rt;
    assert_eq!(
        confirm(rt, unbounded("a", 2)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    let first = ensure(rt, "a", AGENT);
    let late = filed(
        rt,
        first["card_id"].as_str().unwrap(),
        InstallChoice::Approved,
    );
    commit(rt, "cutover", vec![unbounded("a", 1)]);
    answer(rt, &late);
    let second = Inputs {
        run_id: "second",
        ..INPUTS
    };
    assert!(
        prepare(rt.store(), second)
            .unwrap()
            .held_flow_ids
            .is_empty()
    );
    let f = f.reopen_serving();
    assert_eq!(
        finish(f.rt.store(), second.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let rt = &f.rt;
    assert_eq!(
        confirm(rt, unbounded("a", 1)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert!(pending(rt.store()).is_empty());
    assert_eq!(
        rows_in_store(
            rt.store(),
            "SELECT state,rejected_reason,disposition FROM catalog_copy_cards"
        ),
        [vec![
            SqlValue::Text("stale".into()),
            SqlValue::Null,
            SqlValue::Text("backup_restored:1".into())
        ]]
    );
}

#[test]
fn catch_up_and_later_card_approval_plan_the_old_schedules_missed_time() {
    let start = 1_700_000_000_000_i64;
    let now = start + 181_000;
    for (covered, once) in [(true, false), (false, true)] {
        let target = || {
            if covered {
                root("a", 1)
            } else {
                unbounded("a", 1)
            }
        };
        let f = clocked(start);
        commit(&f.rt, "historical", vec![target()]);
        exec(f.rt.store(), "UPDATE catalog_installs SET installed=0");
        let f = release(f, None);
        let rt = &f.rt;
        let store = rt.store();
        let mut v2 = root("a", 2);
        let mut manifest: Value = serde_json::from_str(&v2.manifest).unwrap();
        manifest["trigger"]["schedule"] = json!({"interval":"1m", "missed":"once"});
        v2.manifest = manifest.to_string();
        commit(rt, "checked", vec![v2]);
        let copy = ensure(rt, "a", AGENT);
        assert_eq!(copy["state"], "ensured");
        let flow = copy["flow_id"].as_str().unwrap();
        if once {
            // A resolved one-shot schedule stores the absolute time, not the
            // Catalog manifest placeholder from which it was bound.
            let due = jiff::Timestamp::from_millisecond(start + 60_000).unwrap();
            let spec = json!({"at":due.to_string(), "missed":"once"}).to_string();
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE schedules SET spec=?2 WHERE flow_id=?1",
                        params![flow, spec],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        let due = || rows_in_store(store, "SELECT next_due_ms FROM schedules");
        let before = due();
        assert_eq!(before, [vec![SqlValue::Integer(start + 60_000)]]);

        commit(rt, "cutover", vec![target()]);
        rt.config().clock.set(now);
        let tick = || rt.scheduler().unwrap().tick().unwrap().new_runs().len();
        assert_eq!(tick(), 0);
        assert_eq!(due(), before);
        assert_eq!(
            confirm(rt, target()).unwrap(),
            ConfirmationWrite::Confirmed {
                reserved_cards: !covered
            }
        );
        if !covered {
            assert_eq!(due(), before);
            let [(card, origin, 1)]: [_; 1] = pending(store).try_into().unwrap() else {
                panic!("expected one update")
            };
            assert_eq!(origin, "update");
            answer(rt, &filed(rt, &card, InstallChoice::Approved));
        }
        assert_eq!(rt.flow(flow).unwrap().unwrap().approved_version, Some(1));
        let fires = rows_in_store(
            store,
            "SELECT json_type(payload,'$.catch_up') FROM schedule_fires",
        );
        assert!(
            fires
                .iter()
                .any(|row| row == &[SqlValue::Text("object".into())]),
            "{fires:?}"
        );
        assert!(tick() > 0);
        assert_eq!(tick(), 0);
    }
}

#[test]
fn catch_up_uses_the_last_settled_version_not_the_release_version() {
    let f = catalog_runtime();
    commit(&f.rt, "backup", vec![root("a", 1)]);
    let f = release(f, None);
    let rt = &f.rt;
    commit(rt, "a2", vec![root("a", 2)]);
    assert_eq!(
        confirm(rt, root("a", 2)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    let copy = ensure(rt, "a", AGENT);
    assert_eq!(copy["version"], 2);
    commit(rt, "back-to-a1", vec![root("a", 1)]);
    assert_eq!(
        confirm(rt, root("a", 1)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    let flow = rt.flow(copy["flow_id"].as_str().unwrap()).unwrap().unwrap();
    assert_eq!(flow.approved_version, Some(1));
    assert!(flow.enabled);
    assert!(pending(rt.store()).is_empty());
}

#[test]
fn catch_up_invalid_marker_clears_nothing_but_keeps_exact_denials() {
    for (field, value) in [
        ("$.preparation_sequence", "-1"),
        ("$.preparation_sequence", "99"),
        (
            "$.selection",
            r#"{"id":"bad","sequence":1,"packages":{},"pending_withdrawals":[]}"#,
        ),
        (
            "$.selection",
            r#"{"id":"bad","sequence":99,"packages":{},"pending_withdrawals":[]}"#,
        ),
        ("$.baseline.\"example--a\".package", r#""another""#),
        ("$.baseline.\"example--a\".version", "0"),
    ] {
        let f = catalog_runtime();
        commit(&f.rt, "backup", vec![root("a", 1)]);
        let f = release(f, None);
        let rt = &f.rt;
        let store = rt.store();
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=json_set(value,?1,json(?2)) WHERE key='restore.catalog'",
                    params![field, value],
                )?;
                Ok(())
            })
            .unwrap();
        let pos = rt.released_catalog_position().unwrap().unwrap();
        let mut reply = reply("active", true, &[root("a", 1), root("other", 1)]);
        reply["active"]["state"] = json!("degraded");
        reply["active"]["error"] = json!({"code":"pinned_revoked"});
        reply["active"]["pinned_status"] =
            json!([{"name":"@example/other", "version":"1.0.0", "state":"revoked"}]);
        let evidence = GenerationEvidence::decode(&reply);
        assert!(rt.record_released_catalog_denials(&pos, &evidence).unwrap());
        // A bad cutoff blocks confirmation but does not erase the recorded denial.
        let denied = || {
            store
                .write(|tx| Ok(Marker::released_for_denials(tx)?.unwrap()))
                .unwrap()
        };
        let before = denied();
        assert!(before.pin_denied(&PackageIdentity {
            package: "example--other".into(),
            item_id: "@example/other".into(),
            version: 1,
            catalog_semver: Some("1.0.0".into()),
            incarnation: "inc-other".into(),
            code_hash: [0; 32],
            archive_sha256: Some("digest-other-1".into()),
        }));
        let error = confirm(rt, root("a", 1)).unwrap_err();
        assert!(
            matches!(error, crate::CoreError::Corrupt(ref text) if text.contains("restore.catalog")),
            "{field}: {error}"
        );
        check_flags(store, &[("a", 1, true, true)]);
        assert_eq!(denied(), before);
        assert!(pending(store).is_empty());
    }
}

#[test]
fn catch_up_preserves_a_grant_pause_across_restart_until_a_real_approval_or_enable() {
    for manual in [false, true] {
        let f = catalog_runtime();
        commit(&f.rt, "backup", vec![root("a", 1)]);
        let f = release(f, None);
        let rt = &f.rt;
        commit(rt, "a2", vec![root("a", 2)]);
        assert_eq!(
            confirm(rt, root("a", 2)).unwrap(),
            ConfirmationWrite::Confirmed {
                reserved_cards: false
            }
        );
        let copy = ensure(rt, "a", AGENT);
        let flow = copy["flow_id"].as_str().unwrap();
        assert!(rt.flow(flow).unwrap().unwrap().enabled);
        rt.store().write(|tx| {
            tx.execute("UPDATE flows SET state='disabled',disabled_by=?2,disabled_reason='grant_lost',disabled_at=201
                        WHERE flow_id=?1", params![flow, crate::install::BASAL_ACTOR])?;
            tx.execute("INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                        VALUES(?1,'provider','old','permission',1,'run',2,'polling',202,201)", [flow])?;
            Ok(())
        }).unwrap();
        commit(rt, "return", vec![root("a", 1)]);
        assert_eq!(
            confirm(rt, root("a", 1)).unwrap(),
            ConfirmationWrite::Confirmed {
                reserved_cards: false
            }
        );
        let get_flow = |rt: &Runtime| rt.flow(flow).unwrap().unwrap();
        let state = get_flow(rt);
        assert_eq!(state.approved_version, Some(1));
        assert!(!state.enabled);
        assert_eq!(state.disabled_reason.as_deref(), Some("grant_lost"));
        let f = f.reopen_serving();
        let rt = &f.rt;
        rt.store()
            .write(|tx| {
                assert!(!crate::grant_loss::resume_replaced_versions(
                    tx, None, None, 300
                )?);
                assert!(!crate::grant_loss::resume_replaced_versions(
                    tx,
                    None,
                    Some(AGENT),
                    301
                )?);
                Ok(())
            })
            .unwrap();
        assert!(!get_flow(rt).enabled);
        if manual {
            rt.store()
                .write(|tx| {
                    assert!(crate::install::enable(tx, flow, 302).unwrap());
                    Ok(())
                })
                .unwrap();
        } else {
            commit(rt, "independent approval", vec![root("a", 3)]);
            assert_eq!(get_flow(rt).approved_version, Some(3));
        }
        assert!(get_flow(rt).enabled);
        assert!(
            rows_in_store(
                rt.store(),
                "SELECT value FROM meta WHERE key GLOB 'catalog.check.pause:*'"
            )
            .is_empty()
        );
    }
}

#[test]
fn catch_up_after_relist_rechecks_only_new_arrivals_for_the_cleared_package() {
    let f = clocked(500);
    commit(
        &f.rt,
        "historical",
        vec![template_root("a", 1), template_root("b", 1)],
    );
    exec(f.rt.store(), "UPDATE catalog_installs SET installed=0");
    let f = release(f, None);
    let rt = &f.rt;
    let store = rt.store();
    commit(
        rt,
        "relist old",
        vec![template_root("a", 1), template_root("b", 1)],
    );
    assert!(marker(store).settled_versions.is_empty());
    exec(store,
        "INSERT INTO flows(flow_id,owner,created_at,package) VALUES
            ('copied','owner',0,'example--a'), ('local','owner',0,'example--a'),
            ('other','owner',0,'example--b');
         INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
         SELECT flow_id,owner,'cut',1,zeroblob(32),
            CASE flow_id WHEN 'copied' THEN '{\"copied_pending\":true}' ELSE '{}' END,0 FROM flows;");
    assert_eq!(
        confirm(rt, template_root("a", 1)).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(
        rows_in_store(
            store,
            "SELECT flow_id,retry_at FROM agent_move_pending ORDER BY flow_id"
        ),
        [
            vec![SqlValue::Text("copied".into()), SqlValue::Null],
            vec![SqlValue::Text("local".into()), SqlValue::Integer(500)],
            vec![SqlValue::Text("other".into()), SqlValue::Null]
        ]
    );
    assert!(pending(store).is_empty());
    check_flags(store, &[("a", 1, true, false), ("b", 1, true, true)]);
}

#[test]
fn catch_up_admits_only_the_event_queued_after_release() {
    let f = clocked(500);
    f.catalog.set_event(
        "source",
        "changed",
        1,
        basal_host::EventDecl {
            headers: Vec::new(),
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Inline,
        },
    );
    let target = || {
        let mut target = root("a", 1);
        let mut manifest: Value = serde_json::from_str(&target.manifest).unwrap();
        manifest["trigger"] = json!({"events":[{"module":"source","name":"changed","version":1}]});
        target.manifest = manifest.to_string();
        target
    };
    let notice = |number: u64, published_at_ms| crate::events::Notice {
        published_at_ms,
        subject: "ck.account.event.source.changed.v1".into(),
        event_key: format!("{number:064x}"),
        digest: "a".repeat(64),
        headers: Default::default(),
    };
    commit(&f.rt, "backup", vec![target()]);
    assert_eq!(ensure(&f.rt, "a", AGENT)["state"], "ensured");
    f.rt.store()
        .write(|tx| crate::admission::set_draining(tx, true))
        .unwrap();
    let old = notice(1, 501);
    assert_eq!(
        f.rt.admit_events(std::slice::from_ref(&old))
            .unwrap()
            .queued,
        1
    );
    let f = release(f, None);
    let rt = &f.rt;
    rt.config().clock.set(1_000);
    confirm_owner(rt.store());
    // Model an enabled arrival after release. The Catalog wait, not a local
    // pause, is the sole barrier to admitting the new event.
    exec(
        rt.store(),
        "UPDATE flows SET state='enabled',disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL",
    );
    rt.store()
        .write(|tx| crate::admission::set_draining(tx, false))
        .unwrap();
    assert_eq!(rt.admit_events(&[notice(2, 1_000)]).unwrap().queued, 1);
    assert_eq!(rt.drain_event_backlog().unwrap(), 0);
    assert_eq!(
        confirm(rt, target()).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(rt.drain_event_backlog().unwrap(), 1);
    assert_eq!(rt.drain_event_backlog().unwrap(), 0);
    assert_eq!(
        rows_in_store(
            rt.store(),
            "SELECT event_key FROM event_receipts WHERE state='admitted'"
        ),
        [vec![SqlValue::Text(notice(2, 1_000).event_key)]]
    );
}
