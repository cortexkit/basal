//! What a pass of the engine costs while nothing is due.

use std::sync::Arc;

use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Clock, InstallGate, Runtime};

const NOW: i64 = 1_000_000;

/// A store with `ended` instances that are over, everything that such an
/// instance leaves behind, and one instance that still waits.
fn fixture(ended: usize) -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(NOW);
    config.install_gate = InstallGate::Off;
    *f.rt.shared.retention_next.lock().unwrap() = Some(NOW + 3_600_000);
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(&format!(
                "CREATE TEMP TABLE n AS WITH RECURSIVE n(x) AS
                     (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<{ended}) SELECT x FROM n;
                 INSERT INTO flows(flow_id,owner,package,approved_version,created_at,removed)
                     SELECT 'ended-'||x,'agent_'||(x%5),'watch',1,0,1 FROM n;
                 INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                     SELECT 'ended-'||x,'{{}}','[]',{NOW}-x,1 FROM n;
                 INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                     SELECT 'ended-'||x,1,'{{\"interval\":\"1h\"}}','disabled',0,{NOW}-x,0 FROM n;
                 INSERT INTO template_event_outbox(flow_id,seq,event_name,body,published_at,retry_at)
                     SELECT 'ended-'||x,1,'flow_instance_ended','{{}}',{NOW}-x,0 FROM n;
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                     SELECT 'ended-'||x,'plexus','grant','grant',1,'run',1,'restored',0,0 FROM n;
                 DROP TABLE n;
                 INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
                     VALUES('agent_1','moved','cut','elsewhere',0);
                 INSERT INTO flows(flow_id,owner,package,approved_version,created_at)
                     VALUES('waits','agent_2','watch',1,0);
                 INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                     VALUES('waits','{{}}','[]',{NOW}+50000,1);
                 INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                     VALUES('waits',1,'{{\"interval\":\"1h\"}}','active',0,{NOW}+60000,0);"
            ))?;
            Ok(())
        })
        .unwrap();
    f
}

/// All that the engine's two loops ask the store, in their order.
fn pass(rt: &Runtime) -> Option<i64> {
    rt.check_due_moved_flows().unwrap();
    rt.drain_event_backlog().unwrap();
    rt.scheduler().unwrap().tick().unwrap();
    rt.enforce_deadlines().unwrap();
    assert!(rt.startable().unwrap().is_empty());
    assert!(rt.decisions_due().unwrap().is_empty());
    rt.poll_lost_grants().unwrap();
    rt.poll_flow_install_keys().unwrap();
    rt.drain_secret_revocations().unwrap();
    rt.next_wake_at(None).unwrap()
}

#[test]
fn an_idle_pass_costs_the_same_however_many_instances_are_over() {
    let steps = |ended: usize| {
        let f = fixture(ended);
        // The first pass finds out when the next instance ends.
        pass(&f.rt);
        // Other tests start schedules in their own stores at the same time. That
        // must not make this store look for its next end again.
        let elsewhere = fixture(1);
        let now = jiff::Timestamp::from_millisecond(NOW).unwrap();
        elsewhere
            .rt
            .store()
            .write(|tx| crate::schedule::table::enable(tx, "ended-1", now))
            .unwrap();
        let writes = f.rt.store().write_transactions_for_test();
        let (wake, steps) = f.rt.store().steps_for_test(|| pass(&f.rt));
        assert_eq!(wake, Some(NOW + 50_000), "the end of the waiting instance");
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);
        steps
    };
    let (few, many) = (steps(100), steps(5_000));
    assert!(many <= few + few / 10, "{few} steps became {many}");
}

#[test]
fn the_kept_end_of_an_instance_follows_every_write() {
    let f = fixture(3);
    let rt = &f.rt;
    let write = |sql: &str| {
        rt.store()
            .write(|tx| {
                tx.execute(sql, [])?;
                Ok(())
            })
            .unwrap();
    };
    let expiry = || {
        rt.store()
            .read(|c| crate::templates::InstanceEnds::next_expiry(rt.store(), c))
            .unwrap()
    };
    assert_eq!(expiry(), Some(NOW + 50_000));
    write("UPDATE template_instances SET expires_at=expires_at+5 WHERE flow_id='waits'");
    assert_eq!(expiry(), Some(NOW + 50_005));
    let refused: crate::Result<()> = rt.store().write(|tx| {
        tx.execute("UPDATE flows SET removed=1", [])?;
        let seen = crate::templates::InstanceEnds::next_expiry(rt.store(), tx)?;
        assert_eq!(seen, None, "a transaction sees its own writes");
        Err(crate::CoreError::Invalid("rolled back".into()))
    });
    assert!(refused.is_err());
    assert_eq!(expiry(), Some(NOW + 50_005));

    // Its own end is announced and its schedule stops, once.
    let state = |flow: &str| -> String {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT state FROM schedules WHERE flow_id=?1",
                    [flow],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    };
    rt.config().clock.set(NOW + 50_005);
    rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(state("waits"), "disabled");
    assert_eq!(expiry(), None);
    let writes = rt.store().write_transactions_for_test();
    rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(rt.store().write_transactions_for_test(), writes);

    // Started without a write to its flow or its instance, the schedule of an
    // instance that is over is found and stopped again.
    let now = jiff::Timestamp::from_millisecond(NOW + 50_005).unwrap();
    rt.store()
        .write(|tx| crate::schedule::table::enable(tx, "waits", now))
        .unwrap();
    assert_eq!(state("waits"), "active");
    rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(state("waits"), "disabled");
}
