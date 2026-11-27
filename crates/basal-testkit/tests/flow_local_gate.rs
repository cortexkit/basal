mod common;

use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

use basal_core::events::Notice;
use basal_core::ids::hex;
use basal_core::{
    ActivationEnd, Admission, Clock, Config, InstallGate, NoHooks, RevokeCause, RunState, Runtime,
    Store,
};
use basal_host::catalog::{OpDecl, OpKind};
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, HostOutcome, TransportError,
};
use basal_proto::{CallKind, JsonText};
use basal_testkit::harness::{World, test_manifest};
use common::{admit, admit_trigger, query_i64, result, sql};
use serde_json::json;

// 2026-05-01T00:00:00Z, on an interval boundary.
const T0: i64 = 1_777_593_600_000;
const FLOW: &str = "flow-test";
const PACKAGE: &str = "gate-package";
const OWNER: &str = "agent_47120287c700722b";
const LONG: &str = "await ops.call('mock', 'long', {prompt:'p'}); return 7;";
// SHA-256 of the event body, the two bytes `{}`.
const EVENT_DIGEST: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

enum LocalHost {
    NoProviders,
    Plexus,
}

impl Host for LocalHost {
    fn classify(&self, kind: &CallKind) -> CallClass {
        panic!("unexpected provider call: {kind:?}");
    }
    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        assert!(matches!(self, Self::Plexus));
        assert!(
            matches!(&request.kind, CallKind::Op { module, op } if module == "plexus" && op == "events_get")
        );
        let args: serde_json::Value = serde_json::from_str(request.args.as_str()).unwrap();
        assert_eq!(args["event_name"], "pull_request_review");
        assert_eq!(args["event_key"], "a".repeat(64));
        let reply = json!({"event_name":"pull_request_review", "event_key":"a".repeat(64), "body":"{}", "digest":EVENT_DIGEST});
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new(reply.to_string()).unwrap(),
        )))
    }
    fn now_ms(&self) -> f64 {
        T0 as f64
    }
    fn random(&self) -> f64 {
        0.5
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
}

fn config(clock: &Clock, gate: InstallGate) -> Config {
    Config {
        clock: clock.clone(),
        install_gate: gate,
        auto_resume: false,
        ..common::config()
    }
}

fn local_runtime(world: &World, clock: &Clock, gate: InstallGate) -> Runtime {
    local_runtime_with_host(world, clock, gate, LocalHost::NoProviders)
}

fn local_runtime_with_host(
    world: &World,
    clock: &Clock,
    gate: InstallGate,
    host: LocalHost,
) -> Runtime {
    let store = Arc::new(Store::open(world.store_path(), world.durability).unwrap());
    let rt = Runtime::new(
        store,
        Arc::new(host),
        Arc::new(world.catalog.clone()),
        Arc::new(NoHooks),
        Some(world.source.clone()),
        config(clock, gate),
    )
    .unwrap();
    rt.recover().unwrap();
    rt
}

fn activations_sent(world: &World) -> usize {
    world.source.counts.activate.load(Ordering::SeqCst)
}

fn succeed(rt: &Runtime, id: &str, value: i32) {
    let end = rt.resume(id).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert_eq!(result(&rt.run(id).unwrap()), json!(value));
}

fn deferred(rt: &Runtime, id: &str) -> Duration {
    let end = rt.resume(id).unwrap();
    let ActivationEnd::Deferred { retry_in, .. } = end else {
        panic!("expected a deferral: {end:?}");
    };
    retry_in
}

fn cancelled(rt: &Runtime, id: &str, expected: RevokeCause) {
    let end = rt.resume(id).unwrap();
    assert!(
        matches!(&end, ActivationEnd::Revoked { cause, .. } if *cause == expected),
        "{end:?}"
    );
    assert_eq!(rt.run(id).unwrap().state, RunState::Cancelled);
}

fn revoke(rt: &Runtime, flow: &str, version: u32) {
    let changed = rt
        .store()
        .write(|tx| basal_core::install::revoke(tx, flow, version, "operator revoked", T0))
        .unwrap();
    assert!(changed);
}

#[test]
fn approved_and_revoked_runs_need_no_prefrontal() {
    let world = World::new("local-gate-prefrontal-down");
    let clock = Clock::manual(T0);
    let rt = local_runtime(&world, &clock, InstallGate::Core);
    let first = admit(&rt, &world, "return 7;");
    let second = admit_trigger(&rt, &world, "return 7;", "second");
    rt.set_test_flow_head_ready(FLOW, 1, true);
    succeed(&rt, &first, 7);

    revoke(&rt, FLOW, 1);
    cancelled(&rt, &second, RevokeCause::AlreadyRevoked);
    assert_eq!(rt.activation_count(&second).unwrap(), 0);
    assert_eq!(activations_sent(&world), 1);
    let flow = rt.flow(FLOW).unwrap().unwrap();
    assert_eq!(flow.approved_version, None);
    assert!(!flow.enabled);
    assert_eq!(flow.disabled_by.as_deref(), Some("basal"));
    assert!(rt.decision_cards().unwrap().is_empty());
    assert!(matches!(
        rt.admit_trigger(FLOW, "after", JsonText::null()).unwrap(),
        Admission::Disabled | Admission::NotApproved
    ));
    let pinned = rt.run(&second).unwrap();
    assert!(matches!(
        rt.approve(FLOW, 1, &pinned.code_hash, "again"),
        Err(basal_core::InstallError::Revoked { .. })
    ));
}

#[test]
fn missing_head_slot_defers_with_backoff_even_after_restart() {
    let world = World::new("local-gate-head-slot");
    let clock = Clock::manual(T0);
    let rt = local_runtime(&world, &clock, InstallGate::Core);
    let id = admit(&rt, &world, "return 7;");
    rt.set_test_flow_head_ready(FLOW, 2, true);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(1));
    let run = rt.run(&id).unwrap();
    assert_eq!(run.state, RunState::Pending);
    assert_eq!(run.deadline_at, None, "waiting for a slot is not run time");
    assert_eq!(run.error_kind, None);
    assert_eq!(rt.activation_count(&id).unwrap(), 0);
    assert_eq!(activations_sent(&world), 0);
    assert!(rt.startable().unwrap().is_empty());
    assert_eq!(deferred(&rt, &id), Duration::from_secs(1));
    clock.advance(1_000);
    assert_eq!(rt.startable().unwrap().len(), 1);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(2));
    rt.set_test_flow_head_ready(FLOW, 1, true);
    drop(rt);

    let rt = local_runtime(&world, &clock, InstallGate::Core);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(1));
    assert_eq!(activations_sent(&world), 0);
    rt.set_test_flow_head_ready(FLOW, 1, true);
    clock.advance(1_000);
    succeed(&rt, &id, 7);
    assert_eq!(rt.activation_count(&id).unwrap(), 1);
}

#[test]
fn stored_hash_mismatch_revokes_without_sending_an_activation() {
    let world = World::new("local-gate-hash-mismatch");
    let rt = local_runtime(&world, &Clock::manual(T0), InstallGate::Off);
    let id = admit(&rt, &world, "return 7;");
    let other = "ab".repeat(32);
    let pinned = rt.run(&id).unwrap();
    sql(
        &rt,
        &format!("UPDATE installs SET code_hash=x'{other}' WHERE flow_id='{FLOW}' AND version=1"),
    );
    cancelled(
        &rt,
        &id,
        RevokeCause::HashMismatch {
            core: other.clone(),
            run: hex(&pinned.code_hash),
        },
    );
    let reason = rt
        .store()
        .read(|c| basal_core::install::revocation(c, FLOW, 1))
        .unwrap()
        .unwrap();
    assert!(
        reason.contains(&other) && reason.contains(&hex(&pinned.code_hash)),
        "{reason}"
    );
    assert_eq!(
        rt.run(&id).unwrap().error_detail.as_deref(),
        Some(reason.as_str())
    );
    assert_eq!(rt.activation_count(&id).unwrap(), 0);
    assert_eq!(activations_sent(&world), 0);
}

#[test]
fn off_waits_for_approval_even_for_a_superseded_pending_install() {
    let world = World::new("local-gate-unapproved");
    let clock = Clock::manual(T0);
    let rt = local_runtime(&world, &clock, InstallGate::Off);
    let id = admit(&rt, &world, "return 7;");
    // Leave the admitted snapshot in place to exercise the activation guard.
    sql(
        &rt,
        "UPDATE installs SET state='validated', approval_ref=NULL, approved_at=NULL WHERE flow_id='flow-test'",
    );
    assert_eq!(deferred(&rt, &id), Duration::from_secs(1));
    assert_eq!(rt.run(&id).unwrap().state, RunState::Pending);
    sql(
        &rt,
        "UPDATE installs SET state='superseded', approval_ref='basal:superseded' WHERE flow_id='flow-test'",
    );
    clock.advance(1_000);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(2));
    assert_eq!(activations_sent(&world), 0);
    sql(
        &rt,
        "UPDATE installs SET state='approved', approval_ref='test', approved_at=1 WHERE flow_id='flow-test'",
    );
    clock.advance(2_000);
    succeed(&rt, &id, 7);
}

#[test]
fn schedule_and_event_wait_for_import_across_restart_and_run_once() {
    let world = World::new("local-gate-import");
    world.catalog.set_op(
        "plexus",
        "events_get",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    let clock = Clock::manual(T0);
    let open = || local_runtime_with_host(&world, &clock, InstallGate::Off, LocalHost::Plexus);
    let rt = open();
    let mut schedule = test_manifest();
    schedule["id"] = json!("scheduled");
    schedule["trigger"] = json!({"schedule":{"interval":"1m"}});
    world.spec_with(&rt, "return 1;", &schedule).unwrap();
    let mut event_manifest = test_manifest();
    event_manifest["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":"plexus","op":"events_get"}));
    world.spec_with(&rt, "return 2;", &event_manifest).unwrap();
    sql(&rt, "DELETE FROM meta WHERE key='approvals_import_done'");

    clock.advance(60_000);
    let schedule_tick = rt.scheduler().unwrap().tick().unwrap();
    let [scheduled] = schedule_tick.new_runs()[..] else {
        panic!("expected one new schedule run: {schedule_tick:?}");
    };
    let scheduled = scheduled.to_owned();
    let notice = Notice {
        subject: "ck.account.event.plexus.pull_request_review.v1".into(),
        event_key: "a".repeat(64),
        digest: EVENT_DIGEST.into(),
        headers: Default::default(),
        published_at_ms: clock.now_ms(),
    };
    let report = rt.admit_events(std::slice::from_ref(&notice)).unwrap();
    assert_eq!((report.matched, report.admitted), (1, 1), "{report:?}");
    let event = rt
        .startable()
        .unwrap()
        .into_iter()
        .find(|(_, f)| f == FLOW)
        .unwrap()
        .0;
    for id in [&scheduled, &event] {
        deferred(&rt, id);
        assert_eq!(rt.run(id).unwrap().state, RunState::Pending);
        assert_eq!(rt.activation_count(id).unwrap(), 0);
    }
    assert_eq!(activations_sent(&world), 0);
    drop(rt);

    let rt = open();
    let report = rt.admit_events(std::slice::from_ref(&notice)).unwrap();
    assert_eq!((report.admitted, report.duplicate), (0, 1), "{report:?}");
    assert!(
        rt.scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .new_runs()
            .is_empty()
    );
    assert_eq!(query_i64(&rt, "SELECT COUNT(*) FROM live_runs"), 2);
    for id in [&scheduled, &event] {
        deferred(&rt, id);
    }
    assert_eq!(activations_sent(&world), 0);
    sql(
        &rt,
        "INSERT INTO meta(key,value) VALUES('approvals_import_done','1')",
    );
    clock.advance(1_000);
    succeed(&rt, &scheduled, 1);
    succeed(&rt, &event, 2);
    assert_eq!(rt.activation_count(&scheduled).unwrap(), 1);
    assert_eq!(rt.activation_count(&event).unwrap(), 1);
    assert_eq!(activations_sent(&world), 2);
    assert!(rt.startable().unwrap().is_empty());
    assert_eq!(rt.admit_events(&[notice]).unwrap().admitted, 0);
    assert!(
        rt.scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .new_runs()
            .is_empty()
    );
}

fn mock_runtime(world: &World, clock: &Clock) -> Runtime {
    world.catalog.add_named_agent(OWNER, "Gate fixture owner");
    world
        .runtime(Arc::new(NoHooks), config(clock, InstallGate::Core))
        .unwrap()
}

fn suspend(rt: &Runtime, id: &str) {
    let first = rt.resume(id).unwrap();
    assert!(
        matches!(first, ActivationEnd::Suspended { .. }),
        "{first:?}"
    );
}

fn finish_call(rt: &Runtime, world: &World, id: &str) {
    world.mock.complete_all();
    rt.wait_for(id, Duration::from_secs(5), |state| {
        state == RunState::Pending
    })
    .unwrap();
}

fn instance(rt: &Runtime, version: u32, script: &str) -> String {
    let mut manifest = test_manifest();
    manifest["id"] = json!(PACKAGE);
    manifest["version"] = json!(version);
    manifest["sinks"][0]["agent"] = json!("$self");
    manifest["status"] = json!(["$self"]);
    manifest["facts"]["targets"] = json!(["$self"]);
    basal_core::test_support::describe_test_upgrade(rt, &mut manifest, true);
    rt.register_approved_package_fixture(script, &manifest.to_string())
        .unwrap();
    rt.ensure_instance(PACKAGE, version, OWNER, i64::from(version))
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn admit_instance(rt: &Runtime, flow: &str, trigger: &str) -> String {
    rt.admit_trigger(flow, trigger, JsonText::null())
        .unwrap()
        .run_id()
        .expect("admitted")
        .to_owned()
}

#[test]
fn superseded_flow_v1_resumes_after_approval_of_v2() {
    let world = World::new("local-gate-superseded-flow");
    let clock = Clock::manual(T0);
    let rt = mock_runtime(&world, &clock);
    let id = admit(&rt, &world, LONG);
    rt.set_test_flow_head_ready(FLOW, 1, true);
    suspend(&rt, &id);
    world.spec(&rt, "return 8;").unwrap();
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(2));
    finish_call(&rt, &world, &id);
    succeed(&rt, &id, 7);
    assert_eq!(rt.run(&id).unwrap().flow_version, Some(1));
    assert_eq!(rt.activation_count(&id).unwrap(), 2);
    assert!(world.mock.install_queries().is_empty());
}

#[test]
fn instance_v1_resumes_after_approval_and_materialization_of_v2() {
    let world = World::new("local-gate-superseded-instance");
    let clock = Clock::manual(T0);
    let rt = mock_runtime(&world, &clock);
    let flow = instance(&rt, 1, LONG);
    let id = admit_instance(&rt, &flow, "v1");
    rt.set_test_flow_head_ready(&flow, 1, true);
    suspend(&rt, &id);
    assert_eq!(instance(&rt, 2, "return 8;"), flow);
    assert_eq!(rt.flow(&flow).unwrap().unwrap().approved_version, Some(2));
    finish_call(&rt, &world, &id);
    succeed(&rt, &id, 7);
    assert_eq!(rt.run(&id).unwrap().flow_version, Some(1));
    assert_eq!(rt.activation_count(&id).unwrap(), 2);
    assert!(world.mock.install_queries().is_empty());
}

#[test]
fn instance_waits_on_its_own_parents_approval_and_hold_then_runs() {
    let world = World::new("local-gate-parent-hold");
    let clock = Clock::manual(T0);
    let rt = mock_runtime(&world, &clock);
    let flow = instance(&rt, 1, LONG);
    let id = admit_instance(&rt, &flow, "v1");
    rt.set_test_flow_head_ready(&flow, 1, true);
    suspend(&rt, &id);
    let deadline = rt.run(&id).unwrap().deadline_at.unwrap();
    assert_eq!(instance(&rt, 2, "return 8;"), flow);
    // A newer approved parent must not release a run of an older held parent.
    sql(
        &rt,
        "UPDATE package_approvals SET state='pending' WHERE package='gate-package' AND version=1",
    );
    finish_call(&rt, &world, &id);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(1));
    sql(
        &rt,
        "UPDATE package_approvals SET state='approved', catalog_held=1 WHERE package='gate-package' AND version=1",
    );
    clock.advance(1_000);
    assert_eq!(deferred(&rt, &id), Duration::from_secs(2));
    assert_eq!(rt.run(&id).unwrap().deadline_at, Some(deadline));
    assert_eq!(activations_sent(&world), 1);
    assert_eq!(rt.flow(&flow).unwrap().unwrap().approved_version, Some(2));
    assert!(
        rt.store()
            .read(|c| basal_core::install::revocation(c, &flow, 1))
            .unwrap()
            .is_none()
    );
    sql(
        &rt,
        "UPDATE package_approvals SET catalog_held=0 WHERE package='gate-package' AND version=1",
    );
    clock.advance(2_000);
    succeed(&rt, &id, 7);
    assert_eq!(activations_sent(&world), 2);
}

#[test]
fn instance_revocation_between_activations_cancels_only_its_run() {
    let world = World::new("local-gate-instance-revoked");
    let clock = Clock::manual(T0);
    let rt = mock_runtime(&world, &clock);
    let flow = instance(&rt, 1, LONG);
    let id = admit_instance(&rt, &flow, "v1");
    rt.set_test_flow_head_ready(&flow, 1, true);
    suspend(&rt, &id);
    revoke(&rt, &flow, 1);
    finish_call(&rt, &world, &id);
    cancelled(&rt, &id, RevokeCause::AlreadyRevoked);
    assert_eq!(activations_sent(&world), 1);
    rt.quiesce();
    assert_eq!(rt.calls(&id).unwrap().len(), 1);
    assert_eq!(
        query_i64(
            &rt,
            "SELECT COUNT(*) FROM package_approvals WHERE package='gate-package' AND version=1 AND state='approved'"
        ),
        1
    );
}

#[test]
fn instance_revocation_cancels_queued_work_but_keeps_sibling_delivery() {
    let world = World::new("local-gate-instance-sibling");
    let clock = Clock::manual(T0);
    let rt = mock_runtime(&world, &clock);
    let other = "agent_1234567890abcdef";
    world.catalog.add_agent(other);
    let first = instance(&rt, 1, "return 8;");
    let sibling = rt.ensure_instance(PACKAGE, 1, other, 1).unwrap();
    let sibling = sibling["flow_id"].as_str().unwrap();
    let cancelled_run = admit_instance(&rt, &first, "before-revoke");
    let sibling_run = admit_instance(&rt, sibling, "not-revoked");
    rt.set_test_flow_head_ready(&first, 1, true);
    rt.set_test_flow_head_ready(sibling, 1, true);

    revoke(&rt, &first, 1);
    assert!(
        rt.admit_trigger(&first, "after-revoke", JsonText::null())
            .unwrap()
            .run_id()
            .is_none()
    );
    cancelled(&rt, &cancelled_run, RevokeCause::AlreadyRevoked);
    succeed(&rt, &sibling_run, 8);
    assert_eq!(activations_sent(&world), 1);
}
