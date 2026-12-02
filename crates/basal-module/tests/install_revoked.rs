mod common;

use std::sync::{Arc, Mutex};

use basal_core::{Boundary, Hooks, RunState, Step};
use basal_module::caller::Caller;
use basal_proto::Settlement;
use serde_json::{Value, json};

type Action = Box<dyn FnOnce() + Send>;

struct RevokeAt {
    boundary: Boundary,
    action: Mutex<Option<Action>>,
}

impl Hooks for RevokeAt {
    fn at(&self, _: &str, boundary: &Boundary) -> Step {
        if *boundary == self.boundary
            && let Some(action) = self.action.lock().unwrap().take()
        {
            action();
        }
        Step::Continue
    }
}

fn fixture(tag: &str, boundary: Boundary) -> (common::Fixture, Arc<RevokeAt>) {
    let hook = Arc::new(RevokeAt {
        boundary,
        action: Mutex::new(None),
    });
    let f = common::fixture(
        tag,
        common::Options {
            hooks: hook.clone(),
            ..common::Options::with_worker()
        },
    );
    (f, hook)
}

fn arm(f: &common::Fixture, hook: &RevokeAt, flow: &str) {
    let rt = f.module.rt.clone();
    let flow = flow.to_owned();
    *hook.action.lock().unwrap() = Some(Box::new(move || {
        assert!(
            rt.store()
                .write(|tx| basal_core::install::revoke(
                    tx,
                    &flow,
                    2,
                    "local revoke at dispatch boundary",
                    rt.config().clock.now_ms()
                ))
                .unwrap()
        );
    }));
}

fn manifest(id: &str) -> Value {
    json!({"id":id,"version":2,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Verify live revocation","trigger":{"schedule":{"interval":"1h"}},
        "ops":[{"module":"mock","op":"echo"},{"module":"mock","op":"send"}]})
}

fn health(f: &common::Fixture, flow: &str) -> Value {
    let h = f
        .module
        .handle(&Caller::Operator, "flow.health", json!({}))
        .unwrap();
    h["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["flow_id"] == flow)
        .unwrap()
        .clone()
}

fn assert_revoked(f: &common::Fixture, run: &str) {
    let stored = f.module.rt.run(run).unwrap();
    assert_eq!(stored.state, RunState::Failed, "{stored:?}");
    assert_eq!(stored.error_kind.as_deref(), Some("version_revoked"));
    let calls = f.module.rt.calls(run).unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(
        calls[1].outcome.is_none(),
        "revocation seals the worker before releasing its refusal"
    );
    let call = f.module.rt.fixture_call_state(run, 1).unwrap();
    let refused = call.arrival.as_ref().expect("durable typed refusal");
    assert_eq!(refused.settlement, Settlement::Rejected);
    assert_eq!(
        serde_json::from_str::<Value>(refused.value.as_str()).unwrap()["code"],
        "version_revoked"
    );
}

#[test]
fn an_unrevoked_run_dispatches_local_and_remote_calls() {
    let f = common::fixture("push-unrevoked", common::Options::with_worker());
    let script = "await kv.set('live',true); return await ops.call('mock','echo',{live:true});";
    let m = manifest("live-flow");
    common::install_approved(&f, &Caller::Operator, script, &m);
    let sends = f.mock.total_sends();
    let run = common::admit(&f, "live-flow", "one");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(f.mock.total_sends() - sends, 1);
    assert_eq!(f.module.rt.calls(&run).unwrap().len(), 2);
}

#[test]
fn push_mid_script_stops_the_next_call_and_health_does_not_count_a_failure() {
    let (f, hook) = fixture("push-mid-script", Boundary::DriverReleased { position: 0 });
    let script = "await ops.call('mock','echo',{}); try { await ops.call('mock','echo',{}); } catch (_) {} return await ops.call('mock','echo',{});";
    let m = manifest("push-flow");
    common::install_approved(&f, &Caller::Operator, script, &m);
    let run = common::admit(&f, "push-flow", "one");
    let sends = f.mock.total_sends();
    arm(&f, &hook, "push-flow");
    f.module.engine.run_until_idle(20).unwrap();
    assert_revoked(&f, &run);
    assert_eq!(f.mock.total_sends() - sends, 1);
    assert!(f.mock.install_queries().is_empty());
    let h = health(&f, "push-flow");
    assert_eq!(h["last_run"]["error_kind"], "version_revoked");
    assert_eq!(h["consecutive_failures"], 0);
    assert_eq!(h["auto_disabled"], false);
    assert!(f.module.rt.decision_cards().unwrap().is_empty());
}

#[test]
fn sent_call_settles_before_the_next_call_is_refused() {
    let (f, hook) = fixture("push-sent-call", Boundary::DriverDispatched { position: 0 });
    let script =
        "await ops.call('mock','send',{value:7}); return await ops.call('mock','echo',{});";
    let m = manifest("sent-flow");
    common::install_approved(&f, &Caller::Operator, script, &m);
    let run = common::admit(&f, "sent-flow", "one");
    let effects = f.mock.effects().len();
    arm(&f, &hook, "sent-flow");
    f.module.engine.run_until_idle(20).unwrap();
    assert_revoked(&f, &run);
    let first = &f.module.rt.calls(&run).unwrap()[0];
    assert_eq!(
        first.outcome.as_ref().unwrap().settlement,
        Settlement::Fulfilled
    );
    assert_eq!(first.outcome.as_ref().unwrap().delivery_order, 0);
    assert_eq!(f.mock.effects().len() - effects, 1);
}

#[test]
fn push_between_journal_and_send_refuses_the_dispatch_attempt() {
    let (f, hook) = fixture("push-before-send", Boundary::DriverSynced { position: 0 });
    let script = "return await ops.call('mock','echo',{});";
    let m = manifest("unsent-flow");
    common::install_approved(&f, &Caller::Operator, script, &m);
    let run = common::admit(&f, "unsent-flow", "one");
    let sends = f.mock.total_sends();
    arm(&f, &hook, "unsent-flow");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().error_kind.as_deref(),
        Some("version_revoked")
    );
    assert_eq!(f.mock.total_sends(), sends);
    let calls = f.module.rt.calls(&run).unwrap();
    assert!(calls[0].outcome.is_none());
    assert_eq!(
        serde_json::from_str::<Value>(
            f.module
                .rt
                .fixture_call_state(&run, 0)
                .unwrap()
                .arrival
                .as_ref()
                .unwrap()
                .value
                .as_str()
        )
        .unwrap()["code"],
        "version_revoked"
    );
}

#[test]
fn flow_list_reports_revoked_template_instances_without_an_approved_version() {
    const OWNER: &str = "agent_47120287c700722b";
    let f = common::fixture("list-revoked-template", common::Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    let mut m = manifest("list-package");
    m["params"] = json!({"note":{"type":"string","max_bytes":64}});
    m["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
    common::register_approved_package(&f, "return 1;", &m);
    let agent = common::agent(OWNER);
    let instance = f.module.handle(&agent, "flow.instantiate", json!({"template":"list-package","version":2,"params":{"note":"test"},"expires_in":"1h"})).unwrap();
    let id = instance["flow_id"].as_str().unwrap();
    let rt = &f.module.rt;
    assert!(
        rt.store()
            .write(|tx| basal_core::install::revoke(
                tx,
                id,
                2,
                "revoked for test",
                rt.config().clock.now_ms()
            ))
            .unwrap()
    );

    let list = f
        .module
        .handle(&agent, "flow.list", json!({"flow_ids":[id]}))
        .unwrap();
    let row = &list["flows"][0];
    assert_eq!(row["flow_id"], id);
    assert_eq!(row["state"], "unapproved");
    assert_eq!(row["template"], "list-package");
    assert_eq!(row.get("version"), Some(&Value::Null));
    assert_eq!(row.get("approved_version"), Some(&Value::Null));
    assert_eq!(row["params"], json!({"note":"test"}));
}

#[test]
fn template_and_package_instances_stop_every_call_family_without_changing_enablement() {
    const OWNER: &str = "agent_47120287c700722b";
    for (n, next) in [
        "ops.call('mock','echo',{})",
        "kv.set('after',true)",
        "random()",
        "now()",
        "fs.read('/tmp/revoked-file')",
        "facts('ALF',{})",
        "sink.digest('ALF',{title:'after'})",
    ]
    .iter()
    .enumerate()
    {
        for template in [false, true] {
            let (f, hook) = fixture(
                &format!("push-instance-{n}-{template}"),
                Boundary::DriverReleased { position: 0 },
            );
            f.catalog.add_named_agent(OWNER, "Owner");
            let script = format!(
                "await ops.call('mock','echo',{{}}); await {next}; return await ops.call('mock','echo',{{}});"
            );
            let mut m = manifest("push-package");
            if template {
                m["params"] = json!({"note":{"type":"string","max_bytes":64}});
                m["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
            }
            common::register_approved_package(&f, &script, &m);
            let reply = if template {
                f.module.handle(&common::agent(OWNER), "flow.instantiate", json!({"template":"push-package","version":2,"params":{"note":"test"},"expires_in":"1h"})).unwrap()
            } else {
                f.module.handle(&Caller::Core, "flow.instance.ensure", json!({"package":"push-package","version":2,"agent_id":OWNER,"generation":1})).unwrap()
            };
            let flow = reply["flow_id"].as_str().unwrap();
            let before = f.module.rt.flow(flow).unwrap().unwrap();
            let run = common::admit(&f, flow, "one");
            arm(&f, &hook, flow);
            f.module.engine.run_until_idle(20).unwrap();
            assert_revoked(&f, &run);
            assert_eq!(f.mock.total_sends(), 1, "{next}");
            assert!(f.mock.builtin_sends().is_empty());
            let after = f.module.rt.flow(flow).unwrap().unwrap();
            assert!(
                after.approved_version.is_none(),
                "revocation stops new admission"
            );
            assert_eq!(after.enabled, before.enabled);
            assert_eq!(after.disabled_by, before.disabled_by);
            assert_eq!(after.disabled_reason, before.disabled_reason);
            assert_eq!(health(&f, flow)["consecutive_failures"], 0);
            let writes: i64 = f
                .module
                .rt
                .store()
                .read(|c| {
                    Ok(
                        c.query_row("SELECT count(*) FROM kv WHERE flow_id=?1", [flow], |r| {
                            r.get(0)
                        })?,
                    )
                })
                .unwrap();
            assert_eq!(writes, 0);
        }
    }
}
