use super::*;
use crate::{
    Actor, install, packages, restore_at_rest::rearm,
    runtime_authorization_regressions::TestRuntime,
};

#[test]
fn release_leaves_persona_and_legacy_move_pauses_for_explicit_resume() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    let text = keyless_manifest("watcher", r#"{"interval":"1h"}"#);
    rt.register_approved_package_fixture("return 1;", &text)
        .unwrap();
    let reply = rt.ensure_instance("watcher", 2, "ALF", 1).unwrap();
    let persona_copy = reply["flow_id"].as_str().unwrap();
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO package_personas(package,version,persona_id,digest,source)
               VALUES('watcher',2,'persona-a','digest','{\"kind\":\"person\"}');
             INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason)
               VALUES('old-move',1,'disabled','move','replaced_by_move');",
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rt.switch_persona("watcher", "persona-a", false, "operator")
            .unwrap(),
        Some((true, 1))
    );
    assert!(
        prepare(rt.store(), INPUTS)
            .unwrap()
            .held_flow_ids
            .is_empty()
    );
    let f = f.reopen_serving();
    assert_eq!(
        finish(f.rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let rt = &f.rt;
    // Model confirming ALF's location before trying to resume ALF's copy.
    rt.store()
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "ALF"))
        .unwrap();
    let person = Actor::Operator("test".into());
    assert!(matches!(
        rt.enable_flow_as(persona_copy, &person),
        Err(install::InstallError::PersonaOff(_))
    ));
    assert_eq!(
        rt.switch_persona("watcher", "persona-a", true, "operator")
            .unwrap(),
        Some((true, 0))
    );
    for id in ["old-move", persona_copy] {
        let row = rt.flow(id).unwrap().unwrap();
        assert!(!row.enabled, "{id} was turned on");
        assert_eq!(row.disabled_by.as_deref(), Some("operator:restore"));
        assert_eq!(row.disabled_reason.as_deref(), Some("restored"));
    }
    assert!(rt.enable_flow_as(persona_copy, &person).unwrap());
}

#[test]
fn release_owes_only_the_original_setup_that_never_ran() {
    let mut f = seeded("finish-missing-creation", false);
    let manifest = json!({
        "id":"watch", "version":1, "purpose":"Test restored setup", "explanation":"Checks present state once.",
        "trigger":{"on_create":true,"schedule":{"interval":"1h"}}, "params":{},
        "template":{"max_per_agent":4,"max_lifetime":"1h"}, "sinks":[{"kind":"wait"}]
    }).to_string();
    crate::Manifest::parse_stored(&manifest).unwrap();
    f.store().write(|tx| {
        let hash = crate::ids::code_hash("return 1;", &manifest);
        tx.execute(
            "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
             VALUES('watch',1,'return 1;',?1,?2,1)", rusqlite::params![manifest, hash.as_slice()],
        )?;
        tx.execute_batch(
            "INSERT INTO package_approvals(package,version,code_hash,state,install_id,approval_kind)
                    SELECT package,version,code_hash,'approved','old-watch-install','card' FROM package_versions;
             INSERT INTO flows(flow_id,package,created_at,approved_version,owner) VALUES
                    ('new-watch','watch',1,1,'agent-a'), ('old-watch','watch',1,1,'agent-a');
             INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at,incarnation) VALUES
                    ('new-watch','{}','[]',1,80000,1), ('old-watch','{}','[]',1,80000,1);
             INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
                    VALUES('old-watch','created:1',0,'initial-setup',1);",
        )?;
        Ok(())
    }).unwrap();
    prepare(f.store(), INPUTS).unwrap();
    let store = serving(&mut f);
    store
        .write(|tx| {
            let binding::Evidence::Held(held) = binding::load_binding(tx)? else {
                panic!("expected a held store")
            };
            rearm::apply(
                tx,
                &held,
                &std::collections::BTreeSet::from(["new-watch".into(), "old-watch".into()]),
                None,
            )?;
            assert!(crate::templates::creation_missing(tx, "new-watch")?);
            assert!(!crate::templates::creation_missing(tx, "old-watch")?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn release_without_review_preserves_the_unfinished_reminder_task() {
    let mut f = seeded("finish-no-review-task", false);
    f.store()
        .write(|tx| {
            crate::restore_at_rest::stopped::tests::run(
                tx,
                "timer",
                TIMER_DUE,
                &manifest(&one_shot(TIMER_DUE)),
                "{}",
                true,
            );
            Ok(())
        })
        .unwrap();
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert!(summary.held_flow_ids.is_empty());
    assert_eq!(summary.counts.reminders_started_unknown, 1);
    let store = serving(&mut f);
    assert_eq!(
        finish(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    drop(store);

    let store = open(f.root()).unwrap();
    let tasks = store.read(pending_tasks).unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].code(), "restore_reminders_unfinished");
    assert!(
        store
            .write(|tx| confirm_pending_task(tx, &tasks[0]))
            .unwrap()
    );
    assert!(store.read(pending_tasks).unwrap().is_empty());
}

#[test]
fn lost_permissions_stay_paused_on_reviewed_and_empty_release() {
    for review_needed in [true, false] {
        let mut f = seeded("finish-lost-permission", review_needed);
        f.store()
            .write(|tx| {
                add_flow(tx, "lost", "own", Some("basal"), false);
                tx.execute(
                    "UPDATE flows SET disabled_reason='grant_lost' WHERE flow_id='lost'",
                    [],
                )?;
                review::own_payload(
                    tx,
                    "lost",
                    "return 1;",
                    &keyless_manifest("lost", r#"{"interval":"1h"}"#),
                )?;
                schedule(tx, "lost", r#"{"interval":"1h"}"#, Some(12), true);
                Ok(())
            })
            .unwrap();
        prepare(f.store(), INPUTS).unwrap();
        let store = serving(&mut f);
        let outcome = if review_needed {
            let (review, findings) = current_review(&store);
            finish(
                &store,
                INPUTS.run_id,
                FinishDecision::Reviewed {
                    review_id: review.review_id(),
                    choice: ReleaseChoice::KeepAllOff,
                    findings: &findings,
                },
            )
        } else {
            finish(&store, INPUTS.run_id, FinishDecision::NoReview)
        };
        assert!(matches!(outcome.unwrap(), FinishOutcome::Recorded { .. }));
        drop(store);

        open(f.root())
            .unwrap()
            .write(|tx| {
                assert!(!crate::grant_loss::resume_under_new_approval(
                    tx,
                    "lost",
                    INPUTS.read_at_ms
                )?);
                let row = install::flow(tx, "lost")?.unwrap();
                assert!(!row.enabled);
                assert_eq!(row.disabled_by.as_deref(), Some("operator:restore"));
                assert!(
                    install::enable_as(
                        tx,
                        "lost",
                        &Actor::Operator("test".into()),
                        INPUTS.read_at_ms
                    )
                    .unwrap()
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn review_reads_ensured_copy_schedule_values() {
    let f = TestRuntime::new();
    let mut m: serde_json::Value = serde_json::from_str(&keyless_manifest(
        "cadence",
        r#"{"interval":"$params.period"}"#,
    ))
    .unwrap();
    m["params"] = json!({"period":{"type":"duration","min":"1m","max":"1d","default":"1h"}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
    f.rt.register_approved_package_fixture("return 1;", &m.to_string())
        .unwrap();
    let ensured = f.rt.ensure_instance("cadence", 2, "ALF", 1).unwrap();
    let id = ensured["flow_id"].as_str().unwrap();
    assert_eq!(ensured["params"]["period"], "1h");
    let store = f.rt.store();
    assert!(
        !store
            .read(|conn| Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM template_instances WHERE flow_id=?1)",
                [id],
                |row| row.get::<_, bool>(0)
            )?))
            .unwrap()
    );
    assert!(
        prepare(store, INPUTS)
            .unwrap()
            .held_flow_ids
            .contains(&id.to_owned())
    );
    let f = f.reopen_serving();
    f.rt.store().set_clock(Clock::manual(INPUTS.read_at_ms));
    let (review, _) = current_review(f.rt.store());
    assert!(
        review.would_resume().contains(id),
        "valid bound cadence excluded: {:?}",
        review.row(id)
    );
}

#[test]
fn replacement_retires_registered_approval_without_opening_a_card() {
    for this_computer in [true, false] {
        let mut f = seeded("finish-registered-package", false);
        f.store().write(|tx| {
            tx.execute_batch(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                    VALUES('pack',1,'return 1;','{}',zeroblob(32),1);
                 INSERT INTO package_approvals(package,version,code_hash,state,install_id,approval_kind,approval_ref)
                    VALUES('pack',1,zeroblob(32),'approved','old-install','card','source-yes');
                 INSERT INTO flows(flow_id,package,created_at,approved_version,owner,state,disabled_by)
                    VALUES('copy','pack',1,1,'agent-a','disabled','agent:agent-a');",
            )?;
            Ok(())
        }).unwrap();
        prepare(
            f.store(),
            Inputs {
                this_computer,
                ..INPUTS
            },
        )
        .unwrap();
        let store = serving(&mut f);
        assert_eq!(
            finish(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
        drop(store);
        open(f.root())
            .unwrap()
            .write(|tx| {
                let (id, reference): (String, Option<String>) = tx.query_row(
                    "SELECT install_id,approval_ref FROM package_approvals WHERE package='pack'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(id == "old-install", this_computer);
                assert_eq!(reference.as_deref(), this_computer.then_some("source-yes"));
                assert_eq!(
                    packages::version_refusal(tx, "pack", 1, true)?,
                    (!this_computer).then_some("version_pending")
                );
                assert_eq!(
                    tx.query_row("SELECT count(*) FROM package_cards", [], |r| r
                        .get::<_, i64>(0))?,
                    0
                );
                for actor in [
                    Actor::Agent("agent-a".into()),
                    Actor::Operator("test".into()),
                ] {
                    if this_computer {
                        break;
                    }
                    assert!(matches!(
                        install::enable_as(tx, "copy", &actor, INPUTS.read_at_ms),
                        Err(install::InstallError::PackageApprovalRequired)
                    ));
                }
                Ok(())
            })
            .unwrap();
    }
}
