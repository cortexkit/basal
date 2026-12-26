//! Moved package and template instances on a receiver that runs another
//! version of the code than the source did.

use super::*;

const PACKAGE: &str = "move-parent";
const HOUR: i64 = 3_600_000;

fn manifest(version: u32) -> String {
    json!({"id":PACKAGE,"version":version,"purpose":"Move a package instance",
        "explanation":"Runs locally only once the receiving computer approves the parent.",
        "changes":"Same schedule, published to exercise a version difference between computers.",
        "trigger":{"schedule":{"interval":"1h"}}})
    .to_string()
}

fn approve_version(on: &Computer, version: u32, script: &str) {
    on.module
        .rt
        .register_approved_package_fixture(script, &manifest(version))
        .unwrap();
}

fn ensure(on: &Computer, version: u32, generation: i64) -> Result<Value, crate::ops::OpError> {
    on.module.handle(
        &Caller::Core,
        "flow.instance.ensure",
        json!({"package":PACKAGE,"version":version,"agent_id":AGENT,"generation":generation}),
    )
}

/// Ensures the package at version 1 on a source, lets `change` alter it
/// there, and moves the agent. The receiver's clock is then ten and a half
/// hours later, so ten hourly due times passed during the move.
fn moved(tag: &str, change: impl FnOnce(&Computer, &str)) -> (Computer, String) {
    let door = FakeDoor::new();
    let a = Computer::new(&format!("{tag}-a"), &door);
    let b = Computer::new(&format!("{tag}-b"), &door);
    approve_version(&a, 1, "return 1;");
    let id = ensure(&a, 1, 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    change(&a, &id);
    move_agent(&door, &a, &b, CUT);
    b.module.rt.config().clock.advance(10 * HOUR + HOUR / 2);
    assert_eq!(b.module.rt.check_due_moved_flows().unwrap().waiting, [&*id]);
    (b, id)
}

/// The flow's enable state, its schedule's state and whether a move still
/// holds it, after the engine's own check of due moved flows.
fn state(on: &Computer) -> String {
    on.module.rt.check_due_moved_flows().unwrap();
    on.sql(
        "SELECT f.state||':'||COALESCE(f.disabled_by||':'||f.disabled_reason,'-')||':'||s.state
            ||':'||(SELECT COUNT(*) FROM agent_move_pending) FROM flows f JOIN schedules s USING(flow_id)",
    )
    .remove(0)
}

const HELD: &str = "disabled:move:moved_pending_approval:disabled:1";
const RUNNING: &str = "enabled:-:active:0";

/// Ticks the scheduler once and returns the version of each run it started.
fn tick(on: &Computer) -> Vec<String> {
    let started = on
        .module
        .rt
        .scheduler()
        .unwrap()
        .tick()
        .unwrap()
        .new_runs()
        .len();
    let versions = on.sql("SELECT CAST(flow_version AS TEXT) FROM live_runs ORDER BY admit_seq");
    assert_eq!(versions.len(), started);
    versions
}

#[test]
fn moved_instance_resumes_when_ensured_at_the_receivers_newer_version() {
    let (b, id) = moved("newer", |_, _| {});
    approve_version(&b, 2, "return 2;");
    assert_eq!(state(&b), HELD, "an approval alone moves no instance");
    let reply = ensure(&b, 2, 2).unwrap();
    assert_eq!(reply["flow_id"], id.as_str());
    assert_eq!(reply["previous_version"], 1);
    assert_eq!(state(&b), RUNNING);
    assert_eq!(
        b.module.rt.install_status(&id, None).unwrap()["state"],
        "active"
    );
    // Ten due times passed; the default `missed` policy owes one run.
    assert_eq!(tick(&b), ["2"]);
}

#[test]
fn moved_instance_stays_held_while_the_newer_versions_card_is_open() {
    let (b, _) = moved("open-card", |_, _| {});
    let card = b
        .module
        .handle(
            &Caller::Operator,
            "package.register",
            json!({"script":"return 2;","manifest":manifest(2)}),
        )
        .unwrap();
    let refused = ensure(&b, 2, 2).unwrap_err();
    assert_eq!(refused.code, "version_pending");
    assert_eq!(state(&b), HELD);
    assert!(tick(&b).is_empty());

    assert!(b.consent.decide(
        card["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    // The refused call recorded no generation, so its retry is the same one.
    ensure(&b, 2, 2).unwrap();
    assert_eq!(state(&b), RUNNING);
    assert_eq!(tick(&b), ["2"]);
}

#[test]
fn moved_instance_disabled_on_the_source_stays_disabled_at_a_newer_version() {
    let (b, _) = moved("paused", |a, id| {
        a.module
            .handle(&Caller::Operator, "flow.disable", json!({"flow_id":id}))
            .unwrap();
        a.exec("UPDATE flows SET disabled_reason='paused'");
    });
    approve_version(&b, 2, "return 2;");
    ensure(&b, 2, 2).unwrap();
    assert_eq!(state(&b), "disabled:operator:operator:paused:disabled:0");
    assert!(tick(&b).is_empty());
}

#[test]
fn moved_instance_ensured_at_the_carried_version_resumes_and_keeps_generation_rules() {
    let (b, _) = moved("carried", |_, _| {});
    approve_version(&b, 1, "return 1;");
    let reply = ensure(&b, 1, 2).unwrap();
    assert_eq!(state(&b), RUNNING);
    assert_eq!(ensure(&b, 1, 2).unwrap(), reply);
    assert_eq!(ensure(&b, 1, 1).unwrap_err().code, "generation_stale");
    assert_eq!(tick(&b), ["1"]);
}

#[test]
fn moved_instance_resumes_when_the_same_version_has_other_code_here() {
    let (b, _) = moved("other-code", |_, _| {});
    approve_version(&b, 1, "return 'built here';");
    assert_eq!(state(&b), HELD, "the source's code isn't approved here");
    ensure(&b, 1, 2).unwrap();
    assert_eq!(state(&b), RUNNING);
}

#[test]
fn moved_instance_removed_on_the_source_owes_no_run_when_ensured_again() {
    for version in [1, 2] {
        let (b, _) = moved("removed", |a, _| {
            a.module.rt.remove_instance(PACKAGE, AGENT, 2).unwrap();
        });
        approve_version(&b, version, "return 1;");
        ensure(&b, version, 3).unwrap();
        assert_eq!(state(&b), RUNNING);
        assert!(tick(&b).is_empty(), "version {version}");
        b.module.rt.config().clock.advance(HOUR);
        assert_eq!(tick(&b), [version.to_string()]);
    }
}

#[test]
fn a_restart_resumes_an_instance_an_earlier_build_left_waiting_at_another_version() {
    let (b, id) = moved("stuck", |_, _| {});
    approve_version(&b, 2, "return 2;");
    // What an ensure at version 2 left behind before it also ended the wait.
    b.exec("UPDATE flows SET approved_version=2");
    // The recheck every start makes.
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    assert_eq!(
        b.module.rt.check_due_moved_flows().unwrap().approved,
        [&*id]
    );
    assert_eq!(state(&b), RUNNING);
    assert_eq!(
        b.module.rt.install_status(&id, None).unwrap()["state"],
        "active"
    );
}

#[test]
fn moved_template_instance_goes_on_with_the_version_that_is_approved_here() {
    let door = FakeDoor::new();
    let a = Computer::new("template-a", &door);
    let b = Computer::new("template-b", &door);
    let id = leftover_instance(&a);
    let mut newer: Value =
        serde_json::from_str(&a.sql("SELECT manifest FROM package_versions").remove(0)).unwrap();
    move_agent(&door, &a, &b, CUT);
    newer["version"] = json!(2);
    b.module
        .rt
        .register_approved_package_fixture("return 2;", &newer.to_string())
        .unwrap();
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    assert_eq!(
        state(&b),
        HELD,
        "the engine only checks for the version that the instance ran"
    );
    b.module.wake_moved_flows();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !b.module.rt.waiting_after_move().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the instance still waits"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(state(&b), RUNNING);
    assert_eq!(b.sql("SELECT flow_id FROM flows"), [&*id]);
    // The agent's own call finds the same instance.
    let made = b
        .module
        .handle(
            &b.agent(),
            "flow.instantiate",
            json!({"template":LEFTOVER_TEMPLATE,"params":{"project_id":"pj-1"},"expires_in":"30d"}),
        )
        .unwrap();
    assert_eq!(
        (&made["flow_id"], &made["version"], &made["new"]),
        (&json!(id), &json!(2), &json!(false))
    );
    assert_eq!(state(&b), RUNNING);
    b.module.rt.config().clock.advance(60_000);
    assert_eq!(tick(&b), ["2"]);
}
