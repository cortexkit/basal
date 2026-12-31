use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::retire;
use crate::{
    CoreError, InstallRequest, Result, Runtime,
    agent_move::{
        self,
        waiting::{self, Due},
    },
    restore_at_rest::interrupted::tests::dump_entire_store,
    runtime_authorization_regressions::TestRuntime,
};

const AGENT: &str = "ALF";
const SCRIPT: &str = "return true;";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEXT_CUT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub(in crate::restore_at_rest) const ENABLED: &str =
    r#"{"state":"enabled","disabled_by":null,"disabled_reason":null,"disabled_at":null}"#;
const PAUSED: &str = r#"{"state":"disabled","disabled_by":"operator:person","disabled_reason":"paused","disabled_at":7}"#;

fn manifest(id: &str, version: u32) -> Value {
    json!({
        "id": id, "version": version, "purpose": "Test",
        "explanation": "Exercise the approval of an automation after a move.",
        "trigger": {"schedule":{"interval":"1h"}}
    })
}

pub(in crate::restore_at_rest) fn seed_wait(
    conn: &Connection,
    flow: &str,
    cut: &str,
    version: u32,
    restore: &str,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE flows SET state='disabled',disabled_by='move',disabled_reason='moved_pending_approval',disabled_at=?2
         WHERE flow_id=?1",
        params![flow, now],
    )?;
    assert_eq!(conn.execute(
        "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
         SELECT f.flow_id,f.owner,?2,?5,COALESCE(i.code_hash,p.code_hash),?3,?4 FROM flows f
         LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version=?5
         LEFT JOIN package_versions p ON p.package=f.package AND p.version=?5 WHERE f.flow_id=?1",
        params![flow, cut, restore, now, version],
    )?, 1);
    conn.execute(
        "UPDATE schedules SET state='disabled' WHERE flow_id=?1",
        [flow],
    )?;
    Ok(())
}

fn script(rt: &Runtime, flow: &str, version: u32) -> InstallRequest {
    let mut manifest = manifest(flow, version);
    if version > 1 {
        manifest["changes"] = json!("Review the new version on this computer.");
    }
    let request = InstallRequest {
        script: SCRIPT.into(),
        manifest: manifest.to_string(),
        author: AGENT.into(),
        loop_override: false,
    };
    rt.install(&request).unwrap();
    request
}

fn staged_script(rt: &Runtime, flow: &str, cut: &str, now: i64) {
    script(rt, flow, 1);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner=?2 WHERE flow_id=?1",
                params![flow, AGENT],
            )?;
            seed_wait(tx, flow, cut, 1, ENABLED, now)
        })
        .unwrap();
}

fn declined(conn: &Connection, flow: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at)
         SELECT 'card-'||flow_id,flow_id,version,code_hash,author,'{}','declined','core:card',1
         FROM installs WHERE flow_id=?1 AND version=1",
        [flow],
    )?;
    Ok(())
}

fn waiting_row(rt: &Runtime, flow: &str) -> waiting::Waiting {
    rt.waiting_after_move()
        .unwrap()
        .into_iter()
        .find(|row| row.flow_id == flow)
        .unwrap()
}

fn scalar<T: rusqlite::types::FromSql>(rt: &Runtime, sql: &str, flow: &str) -> T {
    rt.store()
        .read(|c| Ok(c.query_row(sql, [flow], |r| r.get(0))?))
        .unwrap()
}

#[test]
fn copied_waits_retire_atomically_and_stay_quiet_after_restart() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let now = rt.config().clock.now_ms();
    staged_script(rt, "no-card", CUT, now);
    staged_script(rt, "refused", NEXT_CUT, now);
    rt.store().write(|tx| {
        tx.execute_batch(
            "UPDATE agent_move_pending SET last_check='not approved here' WHERE flow_id='no-card';
             UPDATE agent_move_pending SET checked_at=17,
              last_check='{\"code\":\"not_ready\",\"detail\":\"saved detail\",\"module\":\"runner\",\"module_id\":\"runner-1\"}'
              WHERE flow_id='refused';
             INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at)
              SELECT 'old-refusal',flow_id,version,code_hash,author,'{}','refused','basal',1
              FROM installs WHERE flow_id='refused' AND version=1;
             INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('no-card','count','4',1,4);",
        )?;
        Ok(())
    }).unwrap();
    let stale_look = waiting_row(rt, "no-card");
    assert_eq!(stale_look.due, Due::Now);
    assert_eq!(waiting_row(rt, "refused").due, Due::Later);
    let stale_notice = rt.untold_arrivals().unwrap().pop().unwrap();
    assert_eq!(stale_notice.id, NEXT_CUT);
    rt.store()
        .write(|tx| {
            assert_eq!(agent_move::recheck(tx, None, None, now)?, 2);
            tx.execute("UPDATE agent_move_pending SET retries=3", [])?;
            Ok(())
        })
        .unwrap();

    let before = dump_entire_store(rt.store());
    let aborted: Result<()> = rt.store().write(|tx| {
        retire(tx)?;
        Err(CoreError::Invalid("release aborted".into()))
    });
    assert!(matches!(aborted, Err(CoreError::Invalid(message)) if message == "release aborted"));
    assert_eq!(dump_entire_store(rt.store()), before);
    rt.store()
        .write(|tx| {
            retire(tx)?;
            let changes = tx.total_changes();
            retire(tx)?;
            assert_eq!(tx.total_changes(), changes, "repeat rewrote a copied row");
            Ok(())
        })
        .unwrap();
    let after = dump_entire_store(rt.store());
    assert_eq!(
        before
            .iter()
            .filter(|(table, _)| table != "agent_move_pending")
            .collect::<Vec<_>>(),
        after
            .iter()
            .filter(|(table, _)| table != "agent_move_pending")
            .collect::<Vec<_>>()
    );

    let fixture = fixture.restart();
    let rt = &fixture.rt;
    assert_eq!(waiting_row(rt, "no-card").reason.code, waiting::NOT_CHECKED);
    assert_eq!(waiting_row(rt, "refused").reason.code, waiting::NOT_READY);
    for (flow, cut, checked, last) in [
        ("no-card", CUT, Value::Null, json!({"told":true})),
        (
            "refused",
            NEXT_CUT,
            json!(17),
            json!({"code":"not_ready","detail":"saved detail","module":"runner","module_id":"runner-1","told":true}),
        ),
    ] {
        assert_eq!(waiting_row(rt, flow).due, Due::Never);
        let text: String = scalar(rt,
            "SELECT json_array(agent_id,cut_id,version,hex(code_hash),since,checked_at,retry_at,retries,json(restore),json(last_check))
             FROM agent_move_pending WHERE flow_id=?1", flow);
        let row: Value = serde_json::from_str(&text).unwrap();
        let hash: String = scalar(
            rt,
            "SELECT hex(code_hash) FROM installs WHERE flow_id=?1",
            flow,
        );
        assert_eq!(
            row,
            json!([AGENT,cut,1,hash,now,checked,null,0,
            {"state":"enabled","disabled_by":null,"disabled_reason":null,"disabled_at":null,"copied_pending":true},last])
        );
    }
    let before_checks = dump_entire_store(rt.store());
    rt.recheck_moved_flows(None, None).unwrap();
    assert_eq!(
        rt.check_moved_flows(None).unwrap(),
        agent_move::CheckReport::default()
    );
    assert_eq!(
        rt.check_due_moved_flows().unwrap(),
        agent_move::CheckReport::default()
    );
    assert!(!rt.still_to_ask(&stale_look).unwrap());
    assert!(!rt.begin_look(&stale_look).unwrap());
    assert!(rt.untold_arrivals().unwrap().is_empty());
    rt.tell_of_arrival(&stale_notice, true).unwrap();
    assert_eq!(dump_entire_store(rt.store()), before_checks);

    let fresh_cut = "cccccccccccccccccccccccccccccccc";
    staged_script(rt, "fresh", fresh_cut, now);
    assert_eq!(waiting_row(rt, "fresh").due, Due::Now);
    rt.store().write(|tx| declined(tx, "fresh")).unwrap();
    let fresh = rt.untold_arrivals().unwrap().pop().unwrap();
    assert_eq!(fresh.id, fresh_cut);
    rt.tell_of_arrival(&fresh, true).unwrap();
    rt.tell_of_arrival(&fresh, true).unwrap();
    assert!(rt.untold_arrivals().unwrap().is_empty());
    let events = rt.pending_bus_events(64).unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.name == "flow_owner_cards")
            .count(),
        1
    );
}

#[test]
fn copied_template_waits_do_not_recheck_or_extend() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let now = rt.config().clock.now_ms();
    let at = now + 3_600_000;
    let timestamp = jiff::Timestamp::from_millisecond(at).unwrap().to_string();
    let old_end = at + 30_000;
    let mut template = manifest("reminder", 1);
    template["trigger"]["schedule"] = json!({"at":"$params.at","missed":"once"});
    template["params"] = json!({"at":{"type":"timestamp","max_ahead":"30d"}});
    template["template"] = json!({"max_per_agent":10,"max_lifetime":"30d"});
    rt.register_approved_package_fixture(SCRIPT, &template.to_string())
        .unwrap();

    let seed = |tx: &rusqlite::Transaction<'_>, flow: &str, cut: &str| -> Result<()> {
        tx.execute(
            "INSERT INTO flows(flow_id,owner,created_at,package,approved_version)
             VALUES (?1,?2,?3,'reminder',1)",
            params![flow, AGENT, now],
        )?;
        tx.execute(
            "INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at)
             VALUES(?1,?2,'[]',1,?3)",
            params![flow, json!({"at":timestamp}).to_string(), old_end],
        )?;
        tx.execute(
            "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
             VALUES(?1,1,?2,'active',?3,?4,?3)",
            params![
                flow,
                json!({"at":timestamp,"missed":"once"}).to_string(),
                now,
                at
            ],
        )?;
        seed_wait(tx, flow, cut, 1, ENABLED, now)
    };
    rt.store()
        .write(|tx| {
            seed(tx, "copied-reminder", CUT)?;
            retire(tx)?;
            seed(tx, "new-reminder", NEXT_CUT)?;
            assert_eq!(
                agent_move::recheck(tx, Some("copied-reminder"), None, now)?,
                0
            );
            assert_eq!(agent_move::recheck(tx, None, Some("reminder"), now)?, 1);
            // Even a stale retry time left by an earlier writer cannot approve the copied row.
            tx.execute(
                "UPDATE agent_move_pending SET retry_at=?1 WHERE flow_id='copied-reminder'",
                [now],
            )?;
            Ok(())
        })
        .unwrap();

    let fixture = fixture.restart();
    let rt = &fixture.rt;
    let expiry = |flow| {
        scalar::<i64>(
            rt,
            "SELECT expires_at FROM template_instances WHERE flow_id=?1",
            flow,
        )
    };
    assert_eq!(expiry("copied-reminder"), old_end);
    assert_eq!(expiry("new-reminder"), at + crate::templates::LATE_RUN_MS);
    let extensions = |flow| {
        scalar::<i64>(
            rt,
            "SELECT count(*) FROM template_event_outbox WHERE event_name='flow_instance_extended' AND flow_id=?1",
            flow,
        )
    };
    assert_eq!(extensions("copied-reminder"), 0);
    assert_eq!(extensions("new-reminder"), 1);

    let due = rt.check_due_moved_flows().unwrap();
    assert_eq!(due.approved, ["new-reminder"]);
    assert!(due.waiting.is_empty());
    assert_eq!(
        rt.check_moved_flows(Some("copied-reminder")).unwrap(),
        agent_move::CheckReport::default(),
    );
    assert_eq!(waiting_row(rt, "copied-reminder").due, Due::Never);
    assert_eq!(expiry("copied-reminder"), old_end);
    assert_eq!(extensions("copied-reminder"), 0);
    assert_eq!(
        scalar::<String>(
            rt,
            "SELECT state FROM schedules WHERE flow_id=?1",
            "copied-reminder"
        ),
        "disabled"
    );
    assert_eq!(rt.store().read(agent_move::next_check_at).unwrap(), None);
}

#[test]
fn a_new_approval_of_a_copied_move_starts_after_now_without_catch_up() {
    use crate::restore_at_rest::{FinishDecision, FinishOutcome, Inputs, finish, prepare};

    let old = 1_000;
    let fixture = TestRuntime::with_config(
        crate::Config {
            clock: crate::Clock::manual(old),
            ..crate::Config::default()
        },
        |_| std::sync::Arc::new(basal_host::mock::MockHost::new()),
    );
    let rt = &fixture.rt;
    let due = old + 3_600_000;
    let now = due + 60_000;
    let flow = "copied-timer";
    staged_script(rt, flow, CUT, old);
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
             VALUES(?1,1,'{\"interval\":\"1h\"}','disabled',?2,?3,?2)",
                params![flow, old, due],
            )?;
            Ok(())
        })
        .unwrap();
    let inputs = Inputs {
        run_id: "moved-timer",
        this_computer: true,
        restored_at_ms: now,
        read_at_ms: now,
    };
    rt.config().clock.set(now);
    assert!(
        prepare(rt.store(), inputs)
            .unwrap()
            .held_flow_ids
            .is_empty()
    );
    let fixture = fixture.reopen_serving();
    assert_eq!(
        finish(fixture.rt.store(), inputs.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let fixture = fixture.reopen_serving();
    let rt = &fixture.rt;
    let hash = crate::ids::code_hash(SCRIPT, &manifest(flow, 1).to_string());
    rt.store()
        .write(|tx| {
            crate::restore_at_rest::home_wait::clear_in_tx(tx, AGENT)?;
            Ok(())
        })
        .unwrap();
    rt.approve(flow, 1, &hash, "local-card").unwrap();
    let scheduler = rt.scheduler().unwrap();
    assert_eq!(
        scheduler
            .schedule(flow)
            .unwrap()
            .unwrap()
            .next_due
            .unwrap()
            .as_millisecond(),
        due + 3_600_000
    );
    assert!(scheduler.tick().unwrap().admitted.is_empty());
}

#[test]
fn automatic_ensure_keeps_copied_flows_paused_until_resume() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let now = rt.config().clock.now_ms();
    let mut copies = Vec::new();
    for (package, restore) in [
        ("enabled-copy", ENABLED),
        ("human-paused", PAUSED),
        ("local-pause", ENABLED),
    ] {
        rt.register_approved_package_fixture(SCRIPT, &manifest(package, 1).to_string())
            .unwrap();
        let reply = rt.ensure_instance(package, 1, AGENT, 1).unwrap();
        let flow = reply["flow_id"].as_str().unwrap().to_owned();
        rt.store()
            .write(|tx| seed_wait(tx, &flow, CUT, 1, restore, now))
            .unwrap();
        copies.push((package, flow));
    }
    let operator = crate::Actor::Operator("person".into());
    rt.store().write(|tx| {
        tx.execute(
            "UPDATE flows SET disabled_by='operator:person',disabled_reason='paused here',disabled_at=9 WHERE flow_id=?1",
            [&copies[2].1],
        )?;
        retire(tx)
    }).unwrap();

    for ((package, flow), (actor, reason, stopped_at)) in copies.iter().zip([
        ("operator:restore", "restored", None),
        ("operator:person", "paused", Some(7)),
        ("operator:person", "paused here", Some(9)),
    ]) {
        rt.ensure_instance(package, 1, AGENT, 2).unwrap();
        assert_eq!(
            scalar::<i64>(
                rt,
                "SELECT count(*) FROM agent_move_pending WHERE flow_id=?1",
                flow
            ),
            0
        );
        assert_eq!(
            scalar::<String>(
                rt,
                "SELECT state||':'||disabled_by||':'||disabled_reason FROM flows WHERE flow_id=?1",
                flow
            ),
            format!("disabled:{actor}:{reason}")
        );
        if let Some(at) = stopped_at {
            assert_eq!(
                scalar::<i64>(rt, "SELECT disabled_at FROM flows WHERE flow_id=?1", flow),
                at
            );
        }
        assert_eq!(
            scalar::<String>(rt, "SELECT state FROM schedules WHERE flow_id=?1", flow),
            "disabled"
        );
    }
    assert!(rt.enable_flow_as(&copies[0].1, &operator).unwrap());
    assert_eq!(
        scalar::<String>(
            rt,
            "SELECT state FROM schedules WHERE flow_id=?1",
            &copies[0].1
        ),
        "active"
    );
}

#[test]
fn copied_wait_allows_new_local_install_and_is_not_exported() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let now = rt.config().clock.now_ms();
    staged_script(rt, "new-install", CUT, now);
    let before = rt
        .store()
        .read(|c| agent_move::encode(c, AGENT, NEXT_CUT))
        .unwrap()
        .unwrap();
    rt.store().write(retire).unwrap();
    let after = rt
        .store()
        .read(|c| agent_move::encode(c, AGENT, NEXT_CUT))
        .unwrap()
        .unwrap();
    assert_eq!(
        after, before,
        "the copied wait marker must never be exported"
    );

    let staged = agent_move::stream::decode(&after).unwrap();
    rt.store()
        .write(|tx| {
            agent_move::activate(tx, AGENT, NEXT_CUT, &staged, now)?.unwrap();
            Ok(())
        })
        .unwrap();
    let arrived = rt.check_moved_flows(Some("new-install")).unwrap();
    assert_eq!(arrived.waiting, ["new-install"]);
    let fresh = waiting_row(rt, "new-install");
    assert_eq!(fresh.arrival, NEXT_CUT);
    assert_eq!(fresh.due, Due::Now);
    rt.store().write(retire).unwrap();

    let newer = script(rt, "new-install", 2);
    let hash = crate::ids::code_hash(&newer.script, &newer.manifest);
    assert!(matches!(
        rt.approve("new-install", 2, &[0; 32], "fresh-card"),
        Err(crate::InstallError::HashMismatch { .. }),
    ));
    assert_eq!(waiting_row(rt, "new-install").due, Due::Never);
    rt.approve("new-install", 2, &hash, "fresh-card").unwrap();
    assert_eq!(
        scalar::<String>(
            rt,
            "SELECT state||':'||approved_version FROM flows WHERE flow_id=?1",
            "new-install"
        ),
        "enabled:2"
    );
    assert!(rt.waiting_after_move().unwrap().is_empty());
}
