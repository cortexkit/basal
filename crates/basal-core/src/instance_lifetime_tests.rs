//! How template instances end, and what a new lifetime takes over from the old
//! one.

use std::sync::Arc;

use rusqlite::params;

use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Clock, InstallGate};

const NOW: i64 = 1_000_000;

fn runtime() -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(NOW);
    config.install_gate = InstallGate::Off;
    *f.rt.shared.retention_next.lock().unwrap() = Some(NOW + 3_600_000);
    f
}

fn sql(f: &TestRuntime, statements: &str) {
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(statements)?;
            Ok(())
        })
        .unwrap();
}

/// One text column of `query`, in its order.
fn texts(f: &TestRuntime, query: &str) -> Vec<String> {
    f.rt.store()
        .read(|c| {
            Ok(c.prepare(query)?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

/// An instance of a template that this computer doesn't have, with a schedule
/// that runs and isn't due.
fn instance(f: &TestRuntime, flow: &str, owner: &str, expires_at: i64) {
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,approved_version,created_at) VALUES(?1,?2,'watch',1,0)",
                [flow, owner],
            )?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                 VALUES(?1,'{}','[]',?2,1)",
                params![flow, expires_at],
            )?;
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES(?1,1,'{\"interval\":\"1h\"}','active',0,?2,0)",
                params![flow, NOW + 3_600_000],
            )?;
            Ok(())
        })
        .unwrap();
}

fn tick(f: &TestRuntime) {
    f.rt.scheduler().unwrap().tick().unwrap();
}

/// The instances whose end is announced, with the end that the event names.
fn announced(f: &TestRuntime) -> Vec<String> {
    texts(
        f,
        "SELECT flow_id||' '||json_extract(body,'$.expires_at') FROM template_event_outbox
         WHERE event_name='flow_instance_expired' ORDER BY flow_id,seq",
    )
}

#[test]
fn an_unreadable_instance_ends_by_itself_and_stops_nothing_else() {
    let f = runtime();
    for flow in ["garbled", "healthy", "lost", "ownerless", "taken"] {
        instance(&f, flow, "agent_a", NOW);
    }
    instance(&f, "open", "agent_a", NOW + 50_000);
    sql(
        &f,
        &format!(
            "UPDATE flows SET approved_version=NULL WHERE flow_id IN ('lost','open');
             UPDATE template_instances SET current_version=NULL WHERE flow_id IN ('lost','open');
             UPDATE flows SET owner=NULL WHERE flow_id='ownerless';
             UPDATE flows SET package='garbled' WHERE flow_id='garbled';
             INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES('garbled',1,'return 1','not a manifest',zeroblob(32),0);
             INSERT INTO template_event_outbox(flow_id,seq,event_name,body,published_at,retry_at)
                 VALUES('taken',1,'flow_instance_created','{{}}',{NOW},0);
             INSERT INTO flows(flow_id,created_at) VALUES('plain',0);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES('plain',1,'{{\"interval\":\"1h\"}}','active',0,{NOW},0);"
        ),
    );
    let audits = "SELECT json_extract(detail,'$.flow_id') FROM audit WHERE action='instance.corrupt' ORDER BY 1";
    let unreadable = ["garbled", "lost", "ownerless", "taken"];

    tick(&f);
    assert_eq!(announced(&f), [format!("healthy {NOW}")]);
    assert_eq!(texts(&f, audits), unreadable);
    assert_eq!(
        texts(
            &f,
            "SELECT flow_id FROM template_instances WHERE expiry_notified=0"
        ),
        ["open"]
    );
    assert_eq!(
        texts(&f, "SELECT flow_id FROM schedules WHERE state='active' ORDER BY flow_id"),
        ["open", "plain"]
    );
    assert_eq!(
        texts(
            &f,
            &format!("SELECT flow_id FROM schedules WHERE flow_id='plain' AND next_due_ms>{NOW}")
        ),
        ["plain"],
        "a due schedule goes on"
    );

    // Handled once: the next pass finds nothing to do.
    let writes = f.rt.store().write_transactions_for_test();
    tick(&f);
    assert_eq!(f.rt.store().write_transactions_for_test(), writes);
    assert_eq!(texts(&f, audits), unreadable);

    // The others stay listed, and an unreadable one can be ended by hand.
    let live = f.rt.live_instances().unwrap();
    let listed: Vec<_> = live["instances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["flow_id"].as_str().unwrap())
        .collect();
    assert_eq!(listed, ["healthy", "taken"]);
    assert_eq!(f.rt.end_instance("open").unwrap()["ended"], true);
}

/// Stores a template with a creation run, which [`create`] starts.
fn store_template(f: &TestRuntime) {
    let manifest = serde_json::json!({
        "id":"on-create","version":1,"purpose":"Exercise a renewal.",
        "trigger":{"on_create":true,"schedule":{"interval":"1h"}},
        "params":{},"template":{"max_per_agent":10,"max_lifetime":"1d"}
    })
    .to_string();
    crate::test_support::seed_stored_version(&f.rt, "return true;", &manifest, true).unwrap();
}

fn create(f: &TestRuntime) -> serde_json::Value {
    f.rt.instantiate("on-create", 1, "BASAL", &serde_json::json!({}), "1h")
        .unwrap()
}

#[test]
fn a_renewed_instance_starts_although_a_run_of_the_old_lifetime_is_left() {
    for under_way in [false, true] {
        let f = runtime();
        store_template(&f);
        let startable = || -> Vec<String> {
            f.rt.startable()
                .unwrap()
                .into_iter()
                .map(|(run, _)| run)
                .collect()
        };
        let first = create(&f);
        let old = startable();
        assert_eq!(old.len(), 1);
        if under_way {
            assert!(f.rt.staged_claim(&old[0]).unwrap().is_ok());
        }

        f.rt.config()
            .clock
            .set(first["expires_at"].as_i64().unwrap());
        assert_eq!(create(&f)["flow_id"], first["flow_id"]);
        let new = startable();
        assert_eq!(new.len(), 1, "under_way={under_way}");
        assert_ne!(new, old);
        let ended = f.rt.run(&old[0]).unwrap();
        assert_eq!(ended.state, crate::RunState::Cancelled);
        assert_eq!(ended.error_kind.as_deref(), Some("removed"));
    }
}

/// The rows of an agent that is being moved or is archived were cut as they
/// were. The clock goes on for them, but nothing may write to them here.
#[test]
fn an_end_that_passes_during_a_hold_is_handled_once_the_agent_is_back() {
    use crate::agent_move;
    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const LATER: i64 = NOW + 3_600_000;
    for archived in [false, true] {
        let f = runtime();
        store_template(&f);
        instance(&f, "held", "agent_a", NOW + 10_000);
        instance(&f, "other", "agent_b", NOW + 20_000);
        instance(&f, "third", "agent_b", NOW + 90_000);
        let wake = || f.rt.next_flow_wake_at(None).unwrap();
        tick(&f);
        assert_eq!(wake(), Some(NOW + 10_000));

        f.rt.store()
            .write(|tx| {
                agent_move::freeze(tx, "agent_a", CUT, NOW)?.unwrap();
                if archived {
                    agent_move::archive(tx, "agent_a", CUT, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", NOW)?;
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(wake(), Some(NOW + 20_000), "the hold ends the wait");
        let held = || {
            texts(
                &f,
                "SELECT json_array(t.seq,t.expiry_notified,t.expires_at,s.state,s.updated_at)
                 FROM template_instances t JOIN schedules s USING(flow_id) WHERE t.flow_id='held'",
            )
        };
        let before = held();
        f.rt.config().clock.set(NOW + 10_000);
        let writes = f.rt.store().write_transactions_for_test();
        tick(&f);
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);
        assert_eq!(wake(), Some(NOW + 20_000), "no timer that is always due");

        // Neither another end nor another agent's own changes touch it.
        f.rt.config().clock.set(NOW + 20_000);
        tick(&f);
        f.rt.end_instance("third").unwrap();
        create(&f);
        assert_eq!(announced(&f), [format!("other {}", NOW + 20_000)]);
        assert_eq!(held(), before);
        assert_eq!(wake(), Some(LATER));

        f.rt.store()
            .write(|tx| {
                if archived {
                    assert!(agent_move::reopen(tx, "agent_a", CUT, NOW + 20_000)?);
                    Ok(())
                } else {
                    agent_move::lift(tx, "agent_a", CUT, NOW + 20_000)
                }
            })
            .unwrap();
        assert_eq!(wake(), Some(NOW + 10_000), "the wait goes on after the hold");
        for _ in 0..2 {
            tick(&f);
            assert_eq!(
                announced(&f),
                [
                    format!("held {}", NOW + 10_000),
                    format!("other {}", NOW + 20_000)
                ]
            );
        }
        assert_eq!(wake(), Some(LATER));
        assert_eq!(
            texts(&f, "SELECT state FROM schedules WHERE flow_id='held'"),
            ["disabled"]
        );
    }
}
