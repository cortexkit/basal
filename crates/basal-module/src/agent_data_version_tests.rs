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

const DAY: i64 = 24 * HOUR;
const NO_END: i64 = i64::MAX;
const MOVED_TEMPLATE: &str = "move-lifetime";

fn approve_lifetime(on: &Computer, version: u32, limit: &str) {
    approve_lifetime_with_item_bound(on, version, limit, 100);
}

fn approve_lifetime_with_item_bound(on: &Computer, version: u32, limit: &str, max_bytes: u32) {
    let manifest = json!({
        "id":MOVED_TEMPLATE,"version":version,"purpose":"Test a moved instance's lifetime",
        "explanation":"It runs on a schedule without other effects.","changes":"Lifetime limit.",
        "trigger":{"schedule":{"interval":"1h"}},
        "params":{"item":{"type":"string","max_bytes":max_bytes}},
        "template":{"max_per_agent":1,"max_lifetime":limit}
    });
    on.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
}

fn moved_with_lifetime(
    tag: &str,
    source_limit: &str,
    remaining: Option<i64>,
    paused: bool,
) -> (Computer, String, i64) {
    let door = FakeDoor::new();
    let a = Computer::new(&format!("{tag}-a"), &door);
    let b = Computer::new(&format!("{tag}-b"), &door);
    approve_lifetime(&a, 1, source_limit);
    let id = a
        .module
        .rt
        .instantiate(MOVED_TEMPLATE, 1, AGENT, &json!({"item":"carried"}), "30d")
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    if paused {
        a.module
            .handle(
                &Caller::Operator,
                "flow.disable",
                json!({"flow_id":id,"reason":"paused"}),
            )
            .unwrap();
    }
    move_agent(&door, &a, &b, CUT);
    assert_eq!(state(&b), HELD);
    // Seed the carried deadline at the storage boundary so these checks don't
    // depend on the stream format or on which lifetimes a source can create.
    let end = remaining.map_or(NO_END, |ms| b.module.rt.config().clock.now_ms() + ms);
    b.exec(&format!("UPDATE template_instances SET expires_at={end}"));
    assert_eq!(
        b.sql("SELECT CAST(code_hash=zeroblob(32) AS TEXT) FROM agent_move_pending"),
        ["0"]
    );
    (b, id, end)
}

fn assert_lifetime_wait(reason: &agent_move::waiting::Reason, words: &str) {
    assert_eq!(reason.code, agent_move::waiting::SETTINGS_DONT_FIT);
    assert!(
        reason.detail.as_deref().unwrap().contains(words),
        "{reason:?}"
    );
}

fn finish_waiting_look(b: &Computer) -> agent_move::waiting::Reason {
    use agent_move::waiting::Due;

    let rt = &b.module.rt;
    let waiting = rt.waiting_after_move().unwrap().remove(0);
    assert_eq!(waiting.due, Due::Now);
    assert!(rt.begin_look(&waiting).unwrap());
    let reason = rt.resume_moved_instance(&waiting).unwrap().unwrap();
    rt.end_look(&waiting, &reason).unwrap();
    let after = rt.waiting_after_move().unwrap().remove(0);
    assert_eq!(after.reason, reason);
    assert_eq!(after.due, Due::Later);
    assert_eq!(rt.check_due_moved_flows().unwrap(), Default::default());
    reason
}

fn check_moved_lifetime_table(direct: bool) {
    let cases = [
        (None, 1, "until_stopped", None),
        (None, 1, "30d", Some("finite lifetime")),
        (Some(90 * DAY), 1, "30d", None),
        (Some(90 * DAY), 2, "90d", None),
        (Some(90 * DAY), 2, "30d", Some("remaining lifetime")),
        (Some(90 * DAY), 2, "until_stopped", None),
    ];
    for (row, (remaining, version, limit, refusal)) in cases.into_iter().enumerate() {
        for unknown_hash in [false, true] {
            let tag = format!("lifetime-{direct}-{row}-{unknown_hash}");
            let source_limit = if version == 1 { limit } else { "365d" };
            let (b, id, end) = moved_with_lifetime(&tag, source_limit, remaining, false);
            if unknown_hash {
                b.exec("UPDATE agent_move_pending SET code_hash=zeroblob(32)");
            }
            approve_lifetime(&b, version, limit);
            let rt = &b.module.rt;
            if direct {
                if version != 1 {
                    // Earlier builds could reissue a version but leave the wait in place.
                    b.exec(
                        "UPDATE flows SET approved_version=2;
                            UPDATE template_instances SET current_version=2;
                            UPDATE schedules SET version=2;",
                    );
                }
                let report = rt.check_moved_flows(Some(&id)).unwrap();
                if let Some(words) = refusal {
                    assert_eq!(report.waiting, [&*id], "{tag}");
                    assert!(report.approved.is_empty(), "{tag}");
                    assert_lifetime_wait(&rt.waiting_after_move().unwrap()[0].reason, words);
                    assert_lifetime_wait(&finish_waiting_look(&b), words);
                } else if version == 1 && unknown_hash {
                    assert_eq!(report.waiting, [&*id], "{tag}");
                    assert!(report.approved.is_empty(), "{tag}");
                    assert_eq!(state(&b), HELD, "{tag}");
                    let waiting = rt.waiting_after_move().unwrap().remove(0);
                    assert_eq!(waiting.due, agent_move::waiting::Due::Now);
                    assert!(rt.begin_look(&waiting).unwrap());
                    assert_eq!(rt.resume_moved_instance(&waiting).unwrap(), None, "{tag}");
                } else {
                    assert_eq!(report.approved, [&*id], "{tag}");
                    assert!(report.waiting.is_empty(), "{tag}");
                }
            } else {
                let waiting = rt.waiting_after_move().unwrap().remove(0);
                let reason = rt.resume_moved_instance(&waiting).unwrap();
                if let Some(words) = refusal {
                    assert_lifetime_wait(
                        &reason.unwrap_or_else(|| panic!("started: {tag}")),
                        words,
                    );
                } else {
                    assert_eq!(reason, None, "{tag}");
                }
            }
            assert_eq!(
                state(&b),
                if refusal.is_some() { HELD } else { RUNNING },
                "{tag}"
            );
            assert_eq!(
                b.sql("SELECT CAST(expires_at AS TEXT) FROM template_instances"),
                [end.to_string()],
                "{tag}"
            );
            rt.config().clock.advance(HOUR);
            if refusal.is_some() {
                assert!(tick(&b).is_empty(), "{tag}");
                approve_lifetime(
                    &b,
                    3,
                    if remaining.is_none() {
                        "until_stopped"
                    } else {
                        "90d"
                    },
                );
                rt.recheck_moved_flows(None, Some(MOVED_TEMPLATE)).unwrap();
                assert_eq!(rt.check_due_moved_flows().unwrap().waiting, [&*id]);
                let waiting = rt.waiting_after_move().unwrap().remove(0);
                assert_eq!(waiting.due, agent_move::waiting::Due::Now);
                assert_eq!(rt.resume_moved_instance(&waiting).unwrap(), None, "{tag}");
                assert_eq!(state(&b), RUNNING, "{tag}");
                assert_eq!(
                    b.sql("SELECT CAST(expires_at AS TEXT) FROM template_instances"),
                    [end.to_string()],
                    "{tag}"
                );
                assert_eq!(tick(&b), ["3"], "{tag}");
            } else {
                assert_eq!(tick(&b), [version.to_string()], "{tag}");
            }
        }
    }
}

fn ongoing_source(door: &Arc<FakeDoor>, tag: &str) -> (Computer, String) {
    use basal_core::packages::InstanceMaker;
    use basal_core::templates::InstanceLifetimeRequest;

    let source = Computer::new(tag, door);
    approve_lifetime(&source, 1, "until_stopped");
    let (reply, _) = source
        .module
        .rt
        .instantiate_selected_with_lifetime(
            MOVED_TEMPLATE,
            Some(1),
            AGENT,
            &json!({"item":"carried"}),
            InstanceLifetimeRequest::Omitted {
                without_end_capability: Some(true),
            },
            InstanceMaker::Agent { agent_id: AGENT },
        )
        .unwrap();
    (source, reply["flow_id"].as_str().unwrap().to_owned())
}

#[test]
fn ongoing_import_requires_a_reader_before_staging_anything() {
    use crate::unconfigured::ongoing::Coordination;
    let door = FakeDoor::new();
    let (source, _) = ongoing_source(&door, "ongoing-import-source");
    let peer = Arc::new(Coordination(std::sync::Mutex::new(Some(false))));
    let receiver = Computer::with_transport("ongoing-import-receiver", &door, peer.clone());
    let prepared = source.sample("source", "agent_data.prepare", CUT).unwrap();
    source.sample("source", "agent_data.export", CUT).unwrap();
    seal(&door, CUT, &prepared);
    for support in [Some(false), None] {
        *peer.0.lock().unwrap() = support;
        let error = allowed_refusal(
            receiver.sample("receiver", "agent_data.import", CUT),
            Op::Import,
            RefusalCode::IncompatibleVersion,
        );
        assert!(error.message.contains("Agent Coordination"));
        assert_eq!(
            json!(error)["detail"],
            json!({
                "found":"basal-flows/2", "required":"flow-instances-without-end/v1"
            })
        );
        assert!(
            receiver
                .sql("SELECT cut_id FROM agent_move_cuts")
                .is_empty()
        );
        assert!(
            !receiver
                .module
                .agent_data
                .staging(CUT)
                .join("incoming")
                .exists()
        );
    }
    *peer.0.lock().unwrap() = Some(true);
    receiver
        .sample("receiver", "agent_data.import", CUT)
        .unwrap();
    assert_eq!(receiver.sql("SELECT cut_id FROM agent_move_cuts"), [CUT]);
}

#[test]
fn ongoing_template_moves_on_the_wire_and_runs_after_local_approval() {
    use crate::unconfigured::ongoing::Coordination;
    let door = FakeDoor::new();
    let (source, id) = ongoing_source(&door, "ongoing-wire-source");
    let id = id.as_str();
    let receiver = Computer::with_transport(
        "ongoing-wire-receiver",
        &door,
        Arc::new(Coordination(std::sync::Mutex::new(Some(true)))),
    );

    let prepared = move_agent(&door, &source, &receiver, CUT);
    assert_eq!(prepared["items"][0]["format"], "basal-flows/2");
    let bytes = door.stream(&session_ref(AGENT, CUT));
    assert_eq!(stream::header(&bytes).unwrap()["format"], "basal-flows/2");
    let contains = |text: &str| {
        bytes
            .windows(text.len())
            .any(|part| part == text.as_bytes())
    };
    assert!(contains(r#""expires_at":null"#));
    assert!(!contains(&NO_END.to_string()));

    assert_eq!(state(&receiver), HELD);
    let rt = &receiver.module.rt;
    rt.config().clock.advance(HOUR);
    assert!(tick(&receiver).is_empty());
    approve_lifetime(&receiver, 1, "until_stopped");
    assert_eq!(rt.check_moved_flows(Some(id)).unwrap().approved, [id]);
    assert_eq!(state(&receiver), RUNNING);
    assert_eq!(
        receiver.sql("SELECT CAST(expires_at AS TEXT) FROM template_instances"),
        [NO_END.to_string()]
    );
    rt.config().clock.advance(366 * DAY);
    let now = rt.config().clock.now_ms();
    let due = |ms| jiff::Timestamp::from_millisecond(ms).unwrap();
    assert_eq!(tick(&receiver), ["1", "1"]);
    assert_eq!(
        receiver.sql(
            "SELECT trigger_kind||'|'||json_extract(trigger,'$.due')||'|'
                ||COALESCE(json_extract(trigger,'$.catch_up.policy'),'on-time')
             FROM live_runs ORDER BY admit_seq",
        ),
        [
            format!("schedule|{}|once", due(now - HOUR)),
            format!("schedule|{}|on-time", due(now)),
        ]
    );
}

#[test]
fn moved_template_lifetime_is_checked_before_direct_lift() {
    check_moved_lifetime_table(true);
}

#[test]
fn moved_template_lifetime_is_checked_before_reinstantiation() {
    check_moved_lifetime_table(false);
}

#[test]
fn moved_template_with_unknown_hash_needs_its_settings_checked_even_when_the_lifetime_fits() {
    let (b, id, end) = moved_with_lifetime("unknown-local-settings", "30d", Some(DAY), false);
    b.exec("UPDATE agent_move_pending SET code_hash=zeroblob(32)");
    approve_lifetime_with_item_bound(&b, 1, "30d", 3);
    let rt = &b.module.rt;

    let report = rt.check_moved_flows(Some(&id)).unwrap();
    assert_eq!(report.waiting, [&*id]);
    assert!(report.approved.is_empty());
    let reason = finish_waiting_look(&b);
    assert_eq!(reason.code, agent_move::waiting::SETTINGS_DONT_FIT);
    assert!(reason.detail.as_deref().unwrap().contains("item"));
    assert_eq!(state(&b), HELD);
    assert_eq!(
        b.sql("SELECT CAST(expires_at AS TEXT) FROM template_instances"),
        [end.to_string()]
    );
    rt.config().clock.advance(HOUR);
    assert!(tick(&b).is_empty());
}

#[test]
fn moved_template_without_an_end_stays_listed_and_holds_its_slot_while_waiting() {
    let (b, id, _) = moved_with_lifetime("no-template", "until_stopped", None, false);
    let rt = &b.module.rt;
    b.exec("UPDATE agent_move_pending SET code_hash=zeroblob(32)");
    let report = rt.check_moved_flows(Some(&id)).unwrap();
    assert_eq!(report.waiting, [&*id]);
    assert!(report.approved.is_empty());
    let waiting = rt.waiting_after_move().unwrap().remove(0);
    assert_eq!(
        rt.resume_moved_instance(&waiting).unwrap().unwrap().code,
        agent_move::waiting::PACKAGE_MISSING
    );
    let listed = b
        .module
        .handle(&b.agent(), "flow.list", json!({"flow_ids":[id]}))
        .unwrap();
    assert_eq!(listed["flows"][0]["flow_id"], id);
    rt.config().clock.advance(HOUR);
    assert!(tick(&b).is_empty());

    approve_lifetime(&b, 2, "30d");
    let reason = rt.resume_moved_instance(&waiting).unwrap().unwrap();
    assert_lifetime_wait(&reason, "finite lifetime");
    let other = || rt.instantiate(MOVED_TEMPLATE, 2, AGENT, &json!({"item":"other"}), "1d");
    let Err(basal_core::templates::TemplateError::Refused(refusal)) = other() else {
        panic!("the waiting instance must hold its slot");
    };
    assert_eq!(refusal.code, "instance_limit_reached");
    assert_eq!(state(&b), HELD);
    assert_eq!(rt.end_instance(&id).unwrap()["ended"], true);
    assert!(rt.waiting_after_move().unwrap().is_empty());
    assert!(
        other().is_ok(),
        "ending the waiting instance releases its slot"
    );
}

#[test]
fn moved_template_without_an_end_can_be_ended_before_its_template_is_installed() {
    let (b, id, _) = moved_with_lifetime("end-no-template", "until_stopped", None, false);
    let rt = &b.module.rt;
    assert_eq!(rt.end_instance(&id).unwrap()["ended"], true);
    assert!(rt.waiting_after_move().unwrap().is_empty());
}

#[test]
fn moved_template_without_an_end_stays_paused_after_a_lifetime_recheck() {
    for direct in [true, false] {
        let tag = format!("lifetime-paused-{direct}");
        let (b, id, end) = moved_with_lifetime(&tag, "until_stopped", None, true);
        let version = if direct { 1 } else { 2 };
        approve_lifetime(&b, version, "until_stopped");
        let rt = &b.module.rt;
        rt.recheck_moved_flows(None, Some(MOVED_TEMPLATE)).unwrap();
        let report = rt.check_due_moved_flows().unwrap();
        if direct {
            assert_eq!(report.approved, [&*id]);
        } else {
            assert_eq!(report.waiting, [&*id]);
            let waiting = rt.waiting_after_move().unwrap().remove(0);
            assert_eq!(rt.resume_moved_instance(&waiting).unwrap(), None);
        }
        assert_eq!(state(&b), "disabled:operator:operator:paused:disabled:0");
        assert_eq!(
            b.sql("SELECT CAST(expires_at AS TEXT) FROM template_instances"),
            [end.to_string()]
        );
        rt.config().clock.advance(HOUR);
        assert!(tick(&b).is_empty());
    }
}
