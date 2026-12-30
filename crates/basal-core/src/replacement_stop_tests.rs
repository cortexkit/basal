use std::sync::Arc;

use basal_host::{DecisionAnswer, DecisionContext, DecisionKind, DecisionPath, DisabledReason};
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use super::{ACTOR, REASON, Stop, key, read, write};
use crate::catalog_copy_cards::{CopyApproval, PreparedCopy, ServingCopy};
use crate::decisions::{Answered, CardState, REENABLE};
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Actor, Clock, InstallError, InstallGate, Manifest, Runtime, agent_move, install};

const NOW: i64 = 10_000;
const FLOW: &str = "flow";
const OWNER: &str = "BASAL";
const PERSON: &str = "operator:local-direct";
const OPERATOR: &str = "operator:operator";

fn runtime() -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(NOW);
    config.install_gate = InstallGate::Off;
    f
}

fn operator() -> Actor {
    Actor::Operator("operator".into())
}

fn seed_flow(tx: &Transaction<'_>, by: &str, reason: &str) -> crate::Result<()> {
    tx.execute(
        "INSERT INTO flows(flow_id,owner,approved_version,created_at,state,disabled_by,disabled_reason,disabled_at)
         VALUES (?1,?2,1,1,'disabled',?3,?4,2)",
        params![FLOW, OWNER, by, reason],
    )?;
    tx.execute(
        r#"INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
         VALUES (?1,1,'{"interval":"1h"}','disabled',0,3600000,0)"#,
        [FLOW],
    )?;
    Ok(())
}

fn snapshot(rt: &Runtime, flow: &str) -> (String, Option<String>, String, i64) {
    rt.store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT f.state, f.disabled_by, s.state, (SELECT count(*) FROM trigger_inbox WHERE flow_id=?1)
                 FROM flows f JOIN schedules s USING(flow_id) WHERE f.flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .unwrap()
}

fn stop(rt: &Runtime, flow: &str) -> Option<Stop> {
    rt.store().read(|conn| read(conn, flow)).unwrap()
}

fn put_stop(
    tx: &Transaction<'_>,
    flow: &str,
    replacement: bool,
    donor_pause: bool,
) -> crate::Result<()> {
    write(
        tx,
        flow,
        Stop {
            replacement,
            donor_pause,
            at_ms: NOW - 1,
            ..Stop::default()
        },
    )
}

fn assert_paused(rt: &Runtime, flow: &str, by: &str, runs: i64) {
    assert_eq!(
        snapshot(rt, flow),
        ("disabled".into(), Some(by.into()), "disabled".into(), runs)
    );
}

fn assert_resumed(rt: &Runtime, flow: &str, runs: i64) {
    assert!(rt.enable_flow_as(flow, &operator()).unwrap());
    assert_eq!(
        snapshot(rt, flow),
        ("enabled".into(), None, "active".into(), runs)
    );
    assert_eq!(stop(rt, flow), None);
}

fn put_wait(tx: &Transaction<'_>, restore: Value) -> crate::Result<()> {
    tx.execute(
        "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
         VALUES (?1,?2,'cut',1,zeroblob(32),?3,0)",
        params![FLOW, OWNER, restore.to_string()],
    )?;
    Ok(())
}

fn saturation_card(tx: &Transaction<'_>) -> crate::Result<()> {
    crate::decisions::record_auto_disable(
        tx,
        FLOW,
        &DecisionContext::Reenable {
            disabled_at_ms: 2,
            disabled_reason: DisabledReason::RunLimitSaturated,
            limit: 1,
            window_ms: 60_000,
            saturated_windows: 1,
        },
        2,
    )?;
    tx.execute(
        "UPDATE decision_cards SET consent_path='consent:cingulate',elicitation_id='card'",
        [],
    )?;
    tx.execute(
        "INSERT INTO rate_windows(flow_id,window_ms,window_start,saturated) VALUES (?1,60000,0,1)",
        [FLOW],
    )?;
    Ok(())
}

fn answer_saturation(rt: &Runtime) -> Answered {
    rt.answer_decision_on(
        &DecisionPath::Consent("cingulate".into()),
        &DecisionAnswer {
            elicitation_id: "card".into(),
            choice: Some(REENABLE.into()),
            presence_verified: true,
            dedup_key: None,
            flow_id: FLOW.into(),
            version: 1,
            decision: DecisionKind::Reenable,
            run_id: None,
            call_key: None,
            grant_context: None,
        },
    )
    .unwrap()
}

#[test]
fn automatic_paths_leave_a_stopped_copy_off() {
    let rows = [
        ("already paused", ACTOR, REASON),
        ("person", PERSON, "manual"),
        ("Fonso", "agent:BASAL", "owner stop"),
        ("saturation card", install::RUNTIME_ACTOR, "rate limit"),
        ("stale saturation card", ACTOR, REASON),
        ("grant restored", install::CORE_ACTOR, "grant_lost"),
        ("first schedule", ACTOR, REASON),
        ("reapproval", install::CORE_ACTOR, "grant_lost"),
        ("move, saved enabled", agent_move::MOVE_ACTOR, "moved"),
        ("move, saved person stop", agent_move::MOVE_ACTOR, "moved"),
        ("move, saved Fonso stop", agent_move::MOVE_ACTOR, "moved"),
        (
            "startup move lift",
            agent_move::MOVE_ACTOR,
            "replaced_by_move",
        ),
    ];
    for (path, by, reason) in rows {
        for (replacement, donor_pause) in [(true, false), (true, true), (false, true)] {
            let f = runtime();
            let rt = &f.rt;
            rt.store().write(|tx| {
                seed_flow(tx, by, reason)?;
                put_stop(tx, FLOW, replacement, donor_pause)?;
                match path {
                    "first schedule" => {
                        tx.execute("DELETE FROM schedules WHERE flow_id=?1", [FLOW])?;
                    }
                    "saturation card" | "stale saturation card" => saturation_card(tx)?,
                    "grant restored" => {
                        tx.execute(
                            "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                             VALUES (?1,'plexus','g1','Read access',1,'run',1,'polling',0,0)",
                            [FLOW],
                        )?;
                    }
                    "move, saved enabled" => put_wait(tx, json!({"state":"enabled"}))?,
                    "move, saved person stop" => put_wait(tx, json!({"state":"disabled","disabled_by":PERSON,"disabled_reason":"manual","disabled_at":3}))?,
                    "move, saved Fonso stop" => put_wait(tx, json!({"state":"disabled","disabled_by":"agent:BASAL","disabled_reason":"owner stop","disabled_at":3}))?,
                    _ => {}
                }
                Ok(())
            }).unwrap();
            let initial = stop(rt, FLOW);
            let result_by = if replacement { ACTOR } else { OPERATOR };
            let (expected, remaining) = match path {
                "Fonso" | "person" => {
                    let error = rt
                        .enable_flow_as(FLOW, &Actor::Agent(OWNER.into()))
                        .unwrap_err();
                    let InstallError::NotYourDisable { disabled_by, .. } = error else {
                        panic!("{path}: {error}");
                    };
                    assert_eq!(
                        disabled_by,
                        if path == "Fonso" { result_by } else { PERSON }
                    );
                    (by, initial)
                }
                "saturation card" => {
                    assert_eq!(answer_saturation(rt), Answered::Now(CardState::Applied));
                    assert_eq!(
                        rt.store()
                            .read(|c| Ok(c.query_row(
                                "SELECT saturated FROM rate_windows",
                                [],
                                |r| r.get::<_, i64>(0)
                            )?))
                            .unwrap(),
                        0
                    );
                    (result_by, initial.filter(|stop| stop.replacement))
                }
                "stale saturation card" => {
                    assert_eq!(answer_saturation(rt), Answered::Now(CardState::Stale));
                    (by, initial)
                }
                "grant restored" => {
                    rt.store()
                        .write(|tx| crate::grant_loss::resume_under_new_approval(tx, FLOW, NOW))
                        .unwrap();
                    assert_eq!(rt.grant_losses().unwrap()[0].state, "cleared");
                    (result_by, initial.filter(|stop| stop.replacement))
                }
                "first schedule" | "reapproval" => {
                    let manifest = json!({"id":FLOW,"version":2,"purpose":"Test approval",
                        "explanation":"An automation with a scheduled trigger.",
                        "trigger":{"schedule":{"interval":"1h"}}});
                    crate::test_support::seed_stored_version(
                        rt,
                        "return true;",
                        &manifest.to_string(),
                        false,
                    )
                    .unwrap();
                    if path == "first schedule" {
                        (by, initial)
                    } else {
                        (result_by, initial.filter(|stop| stop.replacement))
                    }
                }
                "move, saved enabled" | "move, saved person stop" | "move, saved Fonso stop" => {
                    assert!(matches!(
                        rt.enable_flow_as(FLOW, &Actor::Agent(OWNER.into())),
                        Err(InstallError::WaitsAfterMove { .. })
                    ));
                    assert!(
                        rt.store()
                            .write(|tx| agent_move::lift_move(tx, FLOW, NOW))
                            .unwrap()
                    );
                    match path {
                        "move, saved person stop" => (PERSON, initial),
                        "move, saved Fonso stop" => ("agent:BASAL", initial),
                        _ => (result_by, initial.filter(|stop| stop.replacement)),
                    }
                }
                "startup move lift" => {
                    rt.lift_replaced_after_update().unwrap();
                    (result_by, initial.filter(|stop| stop.replacement))
                }
                _ => (by, initial),
            };
            assert_paused(rt, FLOW, expected, 0);
            assert_eq!(stop(rt, FLOW), remaining, "{path}");
            assert_resumed(rt, FLOW, 0);
        }
    }
}

#[test]
fn a_catalog_stop_survives_first_materialization_and_refresh() {
    for placeholder in [false, true] {
        let f = runtime();
        let rt = &f.rt;
        rt.store().write(|tx| {
            tx.execute("INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq) VALUES (?1,'catalog',?2,'on',1)", [FLOW, OWNER])?;
            if placeholder {
                tx.execute("INSERT INTO flows(flow_id,package,owner,created_at,removed,state,disabled_by,disabled_reason,disabled_at)
                            VALUES (?1,'catalog',?2,1,1,'disabled',?3,'manual',2)", params![FLOW,OWNER,PERSON])?;
            }
            put_stop(tx, FLOW, true, false)
        }).unwrap();
        assert_eq!(rt.flow(FLOW).unwrap().is_some(), placeholder);

        // Approval can arrive later. Both first use and a later Catalog update
        // go through the serving transaction, before the schedule can run.
        let f = f.restart();
        for version in [1, 2] {
            let rt = &f.rt;
            let manifest = Manifest::parse_stored(
                &json!({"id":"catalog","version":version,
                "purpose":"Test Catalog serving", "trigger":{"schedule":{"interval":"1h"}}})
                .to_string(),
            )
            .unwrap();
            rt.store()
                .write(|tx| {
                    crate::catalog_copy_cards::serve(
                        tx,
                        ServingCopy {
                            flow: FLOW,
                            agent: OWNER,
                            package: "catalog",
                            install_id: "copy-install",
                            approval: CopyApproval::Card("copy-card", false),
                        },
                        PreparedCopy {
                            manifest,
                            params: None,
                        },
                        NOW,
                        &rt.config().schedule,
                        crate::grant_loss::CopyReconciliation::Ordinary,
                    )
                })
                .unwrap();
            assert_paused(rt, FLOW, if placeholder { PERSON } else { ACTOR }, 0);
            assert_eq!(stop(rt, FLOW).unwrap().at_ms, NOW - 1);
        }
        assert_resumed(&f.rt, FLOW, 0);
    }
}

#[test]
fn persona_refusal_is_not_a_request_to_resume_later() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = runtime();
    let rt = &f.rt;
    let text = json!({"id":"persona-package","version":1,"purpose":"Test persona switch",
        "trigger":{"schedule":{"interval":"1h"}}})
    .to_string();
    crate::test_support::seed_stored_version(rt, "return true;", &text, true).unwrap();
    rt.store().write(|tx| {
        seed_flow(tx, crate::persona_off::DISABLED_BY, "persona_off")?;
        tx.execute("UPDATE flows SET package='persona-package',persona_id='persona' WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO package_personas(package,version,persona_id,digest,source) VALUES('persona-package',1,'persona','digest','{}')", [])?;
        put_stop(tx, FLOW, true, false)
    }).unwrap();
    assert!(
        rt.switch_persona("persona-package", "persona", false, "operator")
            .unwrap()
            .unwrap()
            .0
    );
    reset_marks(rt, &[OWNER]);
    assert!(matches!(
        rt.enable_flow_as(FLOW, &operator()),
        Err(InstallError::PersonaOff(_))
    ));
    assert_mark(rt, OWNER, State::Unused);
    assert_paused(rt, FLOW, crate::persona_off::DISABLED_BY, 0);
    assert!(stop(rt, FLOW).is_some());
    assert_eq!(
        rt.switch_persona("persona-package", "persona", true, "operator")
            .unwrap(),
        Some((true, 0))
    );
    assert_mark(rt, OWNER, State::Used);
    assert_paused(rt, FLOW, ACTOR, 0);
    reset_marks(rt, &[OWNER]);
    assert_resumed(rt, FLOW, 0);
    assert_mark(rt, OWNER, State::Used);
}

#[test]
fn unreadable_stops_refuse_automatic_enable_and_survive_failed_resume() {
    let f = runtime();
    let rt = &f.rt;
    rt.store()
        .write(|tx| {
            seed_flow(tx, "agent:BASAL", "owner stop")?;
            tx.execute("INSERT INTO meta(key,value) VALUES (?1,x'FF')", [key(FLOW)])?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        rt.enable_flow_as(FLOW, &Actor::Agent("OTHER".into())),
        Err(InstallError::NotOwner { .. })
    ));
    assert!(
        matches!(rt.enable_flow_as(FLOW, &Actor::Agent(OWNER.into())), Err(InstallError::NotYourDisable { disabled_by, .. }) if disabled_by == ACTOR)
    );
    let f = f.restart();
    let rt = &f.rt;
    assert_eq!(
        stop(rt, FLOW),
        Some(Stop {
            replacement: true,
            donor_pause: false,
            returned_without_data: false,
            at_ms: 0
        })
    );
    rt.store().write(|tx| {
        assert!(install::restore_enable_flag(tx, FLOW, NOW)? == install::EnableChange::StillPaused);
        tx.execute_batch("CREATE TRIGGER refuse_resume BEFORE UPDATE OF state ON flows WHEN NEW.state='enabled' BEGIN SELECT RAISE(ABORT,'resume rolled back'); END")?;
        Ok(())
    }).unwrap();
    assert!(rt.enable_flow_as(FLOW, &operator()).is_err());
    assert_paused(rt, FLOW, ACTOR, 0);
    rt.store()
        .write(|tx| {
            let bytes: Vec<u8> =
                tx.query_row("SELECT value FROM meta WHERE key=?1", [key(FLOW)], |r| {
                    r.get(0)
                })?;
            assert_eq!(bytes, [0xff]);
            tx.execute_batch("DROP TRIGGER refuse_resume")?;
            Ok(())
        })
        .unwrap();
    assert_resumed(rt, FLOW, 0);
}

#[test]
fn a_refusal_or_noop_does_not_consume_a_stop() {
    let f = runtime();
    let rt = &f.rt;
    rt.store()
        .write(|tx| {
            seed_flow(tx, "agent:BASAL", "owner stop")?;
            put_stop(tx, FLOW, true, false)?;
            tx.execute(
                "UPDATE flows SET removed=1,removed_by='operator' WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    let before = stop(rt, FLOW);
    for actor in [Actor::Agent("OTHER".into()), operator()] {
        assert!(matches!(
            rt.enable_flow_as(FLOW, &actor),
            Err(InstallError::FlowRemoved(_))
        ));
        assert_eq!(stop(rt, FLOW), before);
    }
    rt.store()
        .write(|tx| {
            // A no-op Resume cannot remove a key from an already enabled row.
            tx.execute(
                "UPDATE flows SET state='enabled',removed=0,removed_by=NULL,
                        disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!rt.enable_flow_as(FLOW, &operator()).unwrap());
    assert_eq!(stop(rt, FLOW), before);
}

fn creation_owed(rt: &Runtime, flow: &str) -> bool {
    rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM meta WHERE key=?1)",
                [format!("creation_missing:{flow}")],
                |row| row.get(0),
            )?)
        })
        .unwrap()
}

fn answer_resume_card(rt: &Runtime, flow: &str) -> Answered {
    let path = DecisionPath::Consent("cingulate".into());
    let card = rt.decisions_due().unwrap().remove(0);
    assert_eq!(card.flow_id, flow);
    rt.select_decision_path(card.seq, &path, true).unwrap();
    rt.decision_raised(card.seq, card.revision, "resume-card")
        .unwrap();
    rt.answer_decision_on(
        &path,
        &DecisionAnswer {
            grant_context: Some(card.context().unwrap()),
            elicitation_id: "resume-card".into(),
            choice: Some(REENABLE.into()),
            presence_verified: true,
            dedup_key: Some(card.dedup_key),
            flow_id: flow.into(),
            version: card.version,
            decision: card.kind,
            run_id: None,
            call_key: None,
        },
    )
    .unwrap()
}

#[test]
fn renewal_and_resume_cards_keep_the_stop_and_the_setup_debt() {
    for path in ["live", "expired", "removed by Fonso", "removed by person"] {
        let f = runtime();
        let rt = &f.rt;
        let manifest = json!({"id":"on-create","version":1,"purpose":"Test owed setup",
            "trigger":{"on_create":true,"schedule":{"interval":"1h"}},
            "params":{},"template":{"max_per_agent":10,"max_lifetime":"1d"}});
        crate::test_support::seed_stored_version(rt, "return true;", &manifest.to_string(), true)
            .unwrap();
        let create = || {
            rt.instantiate("on-create", 1, OWNER, &json!({}), "1h")
                .unwrap()
        };
        let first = create();
        let flow = first["flow_id"].as_str().unwrap();
        let agent = Actor::Agent(OWNER.into());
        let by = match path {
            "removed by person" => {
                assert!(rt.uninstall_flow(flow).unwrap());
                OPERATOR
            }
            "removed by Fonso" => {
                assert!(rt.uninstall_flow_as(flow, &agent).unwrap());
                "agent:BASAL"
            }
            _ => {
                assert!(rt.disable_flow(flow, &agent, "owner pause").unwrap());
                if path == "expired" {
                    rt.config().clock.set(first["expires_at"].as_i64().unwrap());
                }
                "agent:BASAL"
            }
        };
        rt.store()
            .write(|tx| put_stop(tx, flow, true, false))
            .unwrap();
        let key_before = stop(rt, flow);
        for _ in 0..2 {
            let reply = create();
            assert_eq!(reply["flow_id"], flow, "{path}");
            assert_eq!(reply["paused"], true, "{path}");
            assert_paused(rt, flow, by, 1);
            assert_eq!(creation_owed(rt, flow), path != "live");
            assert_eq!(stop(rt, flow), key_before);
        }
        if path == "removed by person" {
            assert_eq!(
                answer_resume_card(rt, flow),
                Answered::Now(CardState::Applied)
            );
            assert_paused(rt, flow, ACTOR, 1);
            assert!(creation_owed(rt, flow));
            assert_eq!(stop(rt, flow), key_before);
        }
        if path == "expired" {
            rt.store()
                .write(|tx| crate::admission::set_draining(tx, true))
                .unwrap();
            assert_resumed(rt, flow, 1);
            assert!(creation_owed(rt, flow));
            rt.store()
                .write(|tx| crate::admission::set_draining(tx, false))
                .unwrap();
            assert!(create().get("paused").is_none());
            assert_eq!(snapshot(rt, flow).3, 2);
        } else {
            assert_resumed(rt, flow, if path == "live" { 1 } else { 2 });
        }
        assert!(!creation_owed(rt, flow));
    }
}

#[test]
fn a_move_lift_ends_an_overdue_one_shot_even_behind_the_stop() {
    let at = 86_400_000;
    let when = jiff::Timestamp::from_millisecond(at).unwrap().to_string();
    let now = at + 2 * agent_move::LONG_WAIT_MS;
    for replacement in [false, true] {
        let f = runtime();
        let rt = &f.rt;
        rt.config().clock.set(now);
        rt.store().write(|tx| {
            seed_flow(tx, agent_move::MOVE_ACTOR, "moved")?;
            tx.execute("UPDATE flows SET package='remind-at' WHERE flow_id=?1", [FLOW])?;
            tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version) VALUES(?1,'{}','[]',?2,1)", params![FLOW, now + 60_000])?;
            tx.execute("UPDATE schedules SET spec=?2,next_due_ms=?3 WHERE flow_id=?1", params![FLOW, json!({"at":when}).to_string(), at])?;
            put_wait(tx, json!({"state":"enabled"}))?;
            if replacement {
                put_stop(tx, FLOW, true, false)?;
            }
            agent_move::lift_move(tx, FLOW, now)?;
            let expires: i64 = tx.query_row("SELECT expires_at FROM template_instances WHERE flow_id=?1", [FLOW], |r| r.get(0))?;
            assert_eq!(expires, now);
            Ok(())
        }).unwrap();
        if replacement {
            assert_paused(rt, FLOW, ACTOR, 0);
            assert_resumed(rt, FLOW, 0);
        }
        rt.scheduler().unwrap().tick().unwrap();
        assert_eq!(snapshot(rt, FLOW).3, 0);
    }
}
