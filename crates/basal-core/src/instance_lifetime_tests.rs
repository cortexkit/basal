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
