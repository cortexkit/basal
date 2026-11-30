use basal_core::{ActivationEnd, Admission, test_support::ScriptedWorker};
use basal_proto::{ActivationResult, CallKind, HostCall, JsonText, ParentMessage, WorkerMessage};

use super::*;

const PERSONA: &str = "test.persona-1";
const SECOND: &str = "agent_47120287c700722c";
const THIRD: &str = "agent_47120287c700722d";

fn switch(f: &Fixture, caller: &Caller, package: &str, persona_id: &str, on: bool) -> Value {
    f.module
        .handle(
            caller,
            "flow.persona.switch",
            json!({"package":package,"persona_id":persona_id,"on":on}),
        )
        .unwrap()
}

fn register_bound(f: &Fixture, manifest: &Value, persona_id: &str) -> Value {
    let mut p = persona(json!({"kind":"person"}));
    p["id"] = json!(persona_id);
    f.module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(SCRIPT, manifest, p),
        )
        .unwrap()
}

fn ensure_version(
    f: &Fixture,
    package: &str,
    version: u32,
    agent: &str,
    generation: i64,
) -> String {
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({
                "package":package,"version":version,"agent_id":agent,"generation":generation,
            }),
        )
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn remove_owner(f: &Fixture, package: &str, generation: i64) {
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            json!({
                "package":package,"agent_id":OWNER,"generation":generation,
            }),
        )
        .unwrap();
    assert_eq!(reply["removed"], true);
}

fn disable(f: &Fixture, caller: &Caller, flow_id: &str, reason: &str) -> Value {
    f.module
        .handle(
            caller,
            "flow.disable",
            json!({"flow_id":flow_id,"reason":reason}),
        )
        .unwrap()
}

fn schedule(f: &Fixture, flow_id: &str) -> (String, Option<i64>) {
    f.module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,next_due_ms FROM schedules WHERE flow_id=?1",
                [flow_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap()
}

fn disabled(f: &Fixture, flow_id: &str, by: &str, reason: &str) {
    let flow = f.module.rt.flow(flow_id).unwrap().unwrap();
    assert!(!flow.enabled, "{flow_id}");
    assert_eq!(flow.disabled_by.as_deref(), Some(by), "{flow_id}");
    assert_eq!(flow.disabled_reason.as_deref(), Some(reason), "{flow_id}");
    assert_eq!(schedule(f, flow_id).0, "disabled");
}

fn version(m: &Value, n: u32) -> Value {
    let mut m = next_version(m);
    m["version"] = json!(n);
    m
}

#[test]
fn switch_admits_only_operators_and_requires_a_bound_pair() {
    let f = setup("persona-switch-callers");
    let id = "switch-callers";
    register_bound(&f, &package(id), PERSONA);
    let args = json!({"package":id,"persona_id":PERSONA,"on":false});
    for (caller, code) in [
        (Caller::Local, "operator_carrier_required"),
        (Caller::Core, "not_permitted"),
        (agent(OWNER), "not_permitted"),
        (
            Caller::Module {
                module_id: "magic-context".into(),
            },
            "not_permitted",
        ),
    ] {
        let error = f
            .module
            .handle(&caller, "flow.persona.switch", args.clone())
            .unwrap_err();
        assert_eq!(error.code, code);
    }
    let mut unknown = args.clone();
    unknown["persona_id"] = json!("another-persona");
    let error = f
        .module
        .handle(&Caller::Operator, "flow.persona.switch", unknown)
        .unwrap_err();
    assert_eq!(error.code, "persona_unknown");
    let mut invalid = args;
    invalid["extra"] = json!(true);
    let error = f
        .module
        .handle(&Caller::Operator, "flow.persona.switch", invalid)
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(count(&f, "persona_off"), 0);
    assert_eq!(
        switch(&f, &Caller::OperatorApp, id, PERSONA, false),
        json!({"package":id,"persona_id":PERSONA,"on":false,"changed":true,"instances":0,"cards":[]})
    );
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, false),
        json!({"package":id,"persona_id":PERSONA,"on":false,"changed":false,"instances":0,"cards":[]})
    );
    f.module
        .rt
        .store()
        .read(|c| {
            let audit: (String, i64) =
                c.query_row("SELECT off_by,off_at FROM persona_off", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
            assert_eq!(audit, ("operator:local-direct".into(), f.clock.now_ms()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, true),
        json!({"package":id,"persona_id":PERSONA,"on":true,"changed":true,"instances":0,"cards":[]})
    );
    assert_eq!(count(&f, "persona_off"), 0);
}

#[test]
fn switching_one_of_two_personas_only_pauses_its_named_instances() {
    let f = setup("persona-switch-shared-version");
    let id = "switch-shared-version";
    let m = package(id);
    let other = "test.persona-2";
    f.catalog.add_named_agent(SECOND, "Second");
    register_bound(&f, &m, PERSONA);
    let ensure_named = |agent, persona_id| {
        let mut p = person();
        p["id"] = json!(persona_id);
        f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":id,"version":1,"agent_id":agent,"generation":1,"persona":p,
                }),
            )
            .unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let owned = ensure_named(OWNER, PERSONA);
    assert_eq!(ensure_version(&f, id, 1, OWNER, 2), owned);
    let second = ensure_named(SECOND, other);
    assert_eq!(count(&f, "package_cards"), 0);

    assert_eq!(
        switch(&f, &Caller::Operator, id, other, false)["instances"],
        1
    );
    assert!(f.module.rt.flow(&owned).unwrap().unwrap().enabled);
    assert_eq!(schedule(&f, &owned).0, "active");
    disabled(&f, &second, "persona-off", "persona_off");

    let overview = f
        .module
        .handle(&Caller::Operator, "flow.overview", json!({}))
        .unwrap();
    let rows = overview["flows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (flow, persona_id, off) in [(&owned, PERSONA, false), (&second, other, true)] {
        let row = rows
            .iter()
            .find(|row| row["flow_id"] == flow.as_str())
            .unwrap();
        let detail = f
            .module
            .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
            .unwrap();
        let expected =
            json!({"package":id,"id":persona_id,"source_kind":"person","off":off,"reason":null});
        assert_eq!(row["persona"], expected);
        assert_eq!(detail["persona"], expected);
    }

    // After an unnamed upgrade, the old explicit id cannot override the new version's bindings.
    register_bound(&f, &version(&m, 2), other);
    ensure_version(&f, id, 2, OWNER, 3);
    disabled(&f, &owned, "persona-off", "persona_off");
    assert_eq!(
        switch(&f, &Caller::Operator, id, other, true)["instances"],
        2
    );
    assert_eq!(schedule(&f, &owned).0, "active");
    assert_eq!(schedule(&f, &second).0, "active");
}

#[test]
fn off_and_on_only_change_the_switchs_own_stops() {
    let f = setup("persona-switch-stops");
    let id = "switch-stops";
    f.catalog.add_named_agent(SECOND, "Second");
    f.catalog.add_named_agent(THIRD, "Third");
    register_bound(&f, &package(id), PERSONA);
    let owned = ensure_version(&f, id, 1, OWNER, 1);
    let operator_stop = ensure_version(&f, id, 1, SECOND, 1);
    let resumed = ensure_version(&f, id, 1, THIRD, 1);
    disable(&f, &Caller::Operator, &operator_stop, "operator stop");
    let old_schedule = schedule(&f, &operator_stop);

    let off = switch(&f, &Caller::Operator, id, PERSONA, false);
    assert_eq!(off["instances"], 2);
    disabled(&f, &owned, "persona-off", "persona_off");
    disabled(&f, &resumed, "persona-off", "persona_off");
    disabled(&f, &operator_stop, "operator:operator", "operator stop");
    assert_eq!(old_schedule, schedule(&f, &operator_stop));

    assert_eq!(
        disable(&f, &agent(OWNER), &owned, "owner stop")["changed"],
        true
    );
    disabled(&f, &owned, &format!("agent:{OWNER}"), "owner stop");
    assert_eq!(
        disable(&f, &agent(SECOND), &operator_stop, "ignored")["changed"],
        false
    );
    disabled(&f, &operator_stop, "operator:operator", "operator stop");
    for (caller, flow_id) in [(agent(OWNER), &owned), (Caller::Operator, &operator_stop)] {
        let error = f
            .module
            .handle(&caller, "flow.enable", json!({"flow_id":flow_id}))
            .unwrap_err();
        assert_eq!(error.code, "persona_off");
    }

    let on = switch(&f, &Caller::Operator, id, PERSONA, true);
    assert_eq!(on["instances"], 1);
    disabled(&f, &owned, &format!("agent:{OWNER}"), "owner stop");
    disabled(&f, &operator_stop, "operator:operator", "operator stop");
    assert!(f.module.rt.flow(&resumed).unwrap().unwrap().enabled);
    assert_eq!(schedule(&f, &resumed).0, "active");
}

#[test]
fn off_ensure_and_remove_preserve_schedule_and_owner_stops() {
    let f = setup("persona-switch-removal");
    let id = "switch-removal";
    register_bound(&f, &package(id), PERSONA);
    f.catalog.add_named_agent(SECOND, "Second");
    f.catalog.add_named_agent(THIRD, "Third");
    let flow = ensure_version(&f, id, 1, OWNER, 1);
    remove_owner(&f, id, 2);
    let stopped = ensure_version(&f, id, 1, SECOND, 1);
    disable(&f, &agent(SECOND), &stopped, "owner stop before off");

    switch(&f, &Caller::Operator, id, PERSONA, false);
    let new = ensure_version(&f, id, 1, THIRD, 1);
    assert_eq!(ensure_version(&f, id, 1, OWNER, 3), flow);
    disabled(&f, &flow, "persona-off", "persona_off");
    disabled(&f, &new, "persona-off", "persona_off");

    remove_owner(&f, id, 4);
    let paused = schedule(&f, &flow);
    f.clock.advance(45 * 60 * 1000);
    let on = switch(&f, &Caller::Operator, id, PERSONA, true);
    assert_eq!(on["instances"], 1);
    let row = f.module.rt.flow(&flow).unwrap().unwrap();
    assert!(row.enabled);
    assert_eq!(row.disabled_by, None);
    assert_eq!(row.disabled_reason, None);
    assert_eq!(schedule(&f, &flow), paused);
    f.module
        .rt
        .store()
        .read(|c| {
            assert!(
                c.query_row("SELECT removed FROM flows WHERE flow_id=?1", [&flow], |r| r
                    .get::<_, bool>(0))?
            );
            assert!(!c.query_row(
                "SELECT EXISTS(SELECT 1 FROM schedule_fires WHERE flow_id=?1)",
                [&flow],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
    disabled(
        &f,
        &stopped,
        &format!("agent:{SECOND}"),
        "owner stop before off",
    );
    let scheduler = f.module.rt.scheduler().unwrap();
    assert!(scheduler.tick().unwrap().new_runs().is_empty());

    assert_eq!(ensure_version(&f, id, 1, OWNER, 5), flow);
    assert_eq!(
        schedule(&f, &flow),
        ("active".into(), Some(f.clock.now_ms() + 15 * 60 * 1000))
    );
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
}

#[test]
fn moving_follows_the_destination_pair_or_clears_the_switch_stop() {
    let f = setup("persona-switch-move");
    let id = "switch-move";
    let m = package(id);
    let other = "test.persona-2";
    common::register_approved_package(&f, SCRIPT, &m);
    register_bound(&f, &version(&m, 2), PERSONA);
    register_bound(&f, &version(&m, 3), other);
    common::register_approved_package(&f, SCRIPT, &version(&m, 4));
    let flow = ensure_version(&f, id, 1, OWNER, 1);

    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, false)["instances"],
        0
    );
    ensure_version(&f, id, 2, OWNER, 2);
    disabled(&f, &flow, "persona-off", "persona_off");
    ensure_version(&f, id, 3, OWNER, 3);
    assert!(f.module.rt.flow(&flow).unwrap().unwrap().enabled);
    assert_eq!(schedule(&f, &flow).0, "active");

    assert_eq!(
        switch(&f, &Caller::Operator, id, other, false)["instances"],
        1
    );
    ensure_version(&f, id, 2, OWNER, 4);
    disabled(&f, &flow, "persona-off", "persona_off");
    ensure_version(&f, id, 4, OWNER, 5);
    let row = f.module.rt.flow(&flow).unwrap().unwrap();
    assert!(row.enabled);
    assert_eq!(row.disabled_by, None);
    assert_eq!(schedule(&f, &flow).0, "active");

    disable(&f, &agent(OWNER), &flow, "manual stop");
    ensure_version(&f, id, 3, OWNER, 6);
    disabled(&f, &flow, &format!("agent:{OWNER}"), "manual stop");
}

#[test]
fn attaching_first_record_stops_running_version_on_register_and_ensure() {
    let f = setup("persona-switch-attach");
    let id = "switch-attach";
    let m = package(id);
    register_bound(&f, &m, PERSONA);
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, false)["instances"],
        0
    );

    let second = version(&m, 2);
    common::register_approved_package(&f, SCRIPT, &second);
    let flow = ensure_version(&f, id, 2, OWNER, 1);
    assert!(f.module.rt.flow(&flow).unwrap().unwrap().enabled);
    register_bound(&f, &second, PERSONA);
    disabled(&f, &flow, "persona-off", "persona_off");

    common::register_approved_package(&f, SCRIPT, &version(&m, 3));
    ensure_version(&f, id, 3, OWNER, 2);
    assert!(f.module.rt.flow(&flow).unwrap().unwrap().enabled);
    f.catalog.add_named_agent(SECOND, "Second");
    let p = persona(json!({"kind":"person"}));
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({
                "package":id,"version":3,"agent_id":SECOND,"generation":1,"persona":p,
            }),
        )
        .unwrap();
    disabled(&f, &flow, "persona-off", "persona_off");
    disabled(&f, &instance_id(id, SECOND), "persona-off", "persona_off");
}

#[test]
fn an_unnamed_template_instance_pauses_only_when_all_bindings_are_off() {
    let f = setup("persona-template-shared-version");
    let id = "template-shared-version";
    let other = "test.persona-2";
    let mut m = package(id);
    m["params"] = json!({"note":{"type":"string","max_bytes":20}});
    m["template"] = json!({"max_per_agent":2,"max_lifetime":"1h"});
    let registered = register_bound(&f, &m, PERSONA);
    assert!(f.consent.decide(
        registered["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
    let created = f.module.handle(&Caller::Core, "flow.instantiate", json!({
        "template":id,"version":1,"agent_id":OWNER,"params":{"note":"existing"},"expires_in":"30m",
    })).unwrap();
    let flow = created["flow_id"].as_str().unwrap();
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, false)["instances"],
        1
    );
    disabled(&f, flow, "persona-off", "persona_off");

    register_bound(&f, &m, other);
    assert_eq!(schedule(&f, flow).0, "active");
    let detail = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
        .unwrap();
    assert!(detail.get("persona").is_none());
    assert_eq!(
        switch(&f, &Caller::Operator, id, other, false)["instances"],
        1
    );
    disabled(&f, flow, "persona-off", "persona_off");
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, true)["instances"],
        1
    );
    assert_eq!(schedule(&f, flow).0, "active");
}

#[test]
fn a_pending_card_is_held_only_while_all_bindings_are_off() {
    for initially_off in [false, true] {
        let f = setup("persona-card-shared-version");
        let id = "card-shared-version";
        let other = "test.persona-2";
        let m = package(id);
        register_bound(&f, &m, PERSONA);
        register_bound(&f, &m, other);
        switch(&f, &Caller::Operator, id, PERSONA, false);
        if initially_off {
            switch(&f, &Caller::Operator, id, other, false);
        }

        let mut grew = version(&m, 2);
        grew["ops"] = json!([{"module":"mock","op":"echo"}]);
        assert_eq!(
            register_bound(&f, &grew, PERSONA)["outcome"],
            "deferred_persona_off"
        );
        let attached = register_bound(&f, &grew, other);
        if initially_off {
            assert_eq!(attached["outcome"], "deferred_persona_off");
            assert!(f.consent.cards().is_empty());
            assert_eq!(
                switch(&f, &Caller::Operator, id, other, true)["cards"],
                json!([{"version":2,"outcome":"filed"}])
            );
        } else {
            assert_eq!(attached["outcome"], "card_raised");
        }
        assert_eq!(f.consent.cards().len(), 1);
        assert_eq!(count(&f, "package_cards"), 1);
    }
}

#[test]
fn expired_template_keeps_its_schedule_paused_until_renewed() {
    let f = setup("persona-switch-template");
    let id = "switch-template";
    let mut m = package(id);
    m["params"] = json!({"note":{"type":"string","max_bytes":20}});
    m["template"] = json!({"max_per_agent":2,"max_lifetime":"1h"});
    let registered = register_bound(&f, &m, PERSONA);
    assert_eq!(registered["persona"]["reason"], "bound_template");
    assert!(f.consent.decide(
        registered["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
    let instantiate = |note, lifetime| {
        f.module.handle(&Caller::Core, "flow.instantiate", json!({
            "template":id,"version":1,"agent_id":OWNER,"params":{"note":note},"expires_in":lifetime,
        })).unwrap()
    };
    let existing = instantiate("existing", "30m");
    let flow = existing["flow_id"].as_str().unwrap();
    assert_eq!(schedule(&f, flow).0, "active");
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, false)["instances"],
        1
    );
    disabled(&f, flow, "persona-off", "persona_off");
    let created_off = instantiate("created off", "30m");
    disabled(
        &f,
        created_off["flow_id"].as_str().unwrap(),
        "persona-off",
        "persona_off",
    );

    let scheduler = f.module.rt.scheduler().unwrap();
    f.clock.advance(45 * 60 * 1000);
    let paused = schedule(&f, flow);
    assert_eq!(
        switch(&f, &Caller::Operator, id, PERSONA, true)["instances"],
        0
    );
    assert_eq!(schedule(&f, flow), paused);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert_eq!(
        f.module
            .rt
            .admit_trigger(flow, "expired", basal_proto::JsonText::null())
            .unwrap(),
        basal_core::Admission::NotApproved
    );
    let expired = f.module.rt.flow(flow).unwrap().unwrap();
    assert!(expired.enabled);
    assert_eq!(expired.disabled_by, None);

    let renewed = instantiate("existing", "1h");
    assert_eq!(renewed["flow_id"], flow);
    assert_eq!(renewed["new"], false);
    assert_eq!(
        schedule(&f, flow),
        ("active".into(), Some(f.clock.now_ms() + 15 * 60 * 1000))
    );
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
}

#[test]
fn off_lets_an_in_flight_call_settle_but_fences_new_calls_and_runs() {
    let f = fixture(
        "persona-switch-run",
        Options {
            activation_deadline: std::time::Duration::from_secs(5),
            ..Options::default()
        },
    );
    f.catalog.add_named_agent(OWNER, "Owner");
    let id = "switch-run";
    let mut m = package(id);
    m["ops"] = json!([{"module":"mock","op":"long"},{"module":"mock","op":"echo"}]);
    let script =
        "await ops.call('mock','long',{}); try { await ops.call('mock','echo',{}); } catch {}";
    let registered = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            register_args(script, &m, persona(json!({"kind":"person"}))),
        )
        .unwrap();
    assert_eq!(registered["approval"], json!({"kind":"persona"}));
    let flow = ensure_version(&f, id, 1, OWNER, 1);
    let run = common::admit(&f, &flow, "before-off");
    let call = |position, op: &str| {
        WorkerMessage::HostCall(HostCall {
            position,
            kind: CallKind::Op {
                module: "mock".into(),
                op: op.into(),
            },
            args: JsonText::new("{}").unwrap(),
        })
    };
    let mut worker = ScriptedWorker::new(vec![
        call(0, "long"),
        WorkerMessage::Blocked { awaiting: vec![0] },
        WorkerMessage::Finished {
            activation_id: 0,
            result: ActivationResult::Suspended { awaited: vec![0] },
        },
    ]);
    let rt = &f.module.rt;
    let end = rt.activate(&run, &mut worker).unwrap();
    assert!(matches!(end, ActivationEnd::Suspended { .. }), "{end:?}");
    assert_eq!(f.mock.total_sends(), 1);

    switch(&f, &Caller::Operator, id, PERSONA, false);
    assert_eq!(
        rt.admit_trigger(&flow, "after-off", JsonText::null())
            .unwrap(),
        Admission::Disabled
    );
    rt.quiesce();
    f.mock.complete_all();
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        call(1, "echo"),
        WorkerMessage::Finished {
            activation_id: 0,
            result: ActivationResult::Completed {
                value: JsonText::null(),
            },
        },
    ]);
    let end = rt.activate(&run, &mut worker).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert!(rt.calls(&run).unwrap()[0].outcome.is_some());
    assert!(worker.sent.iter().any(|msg| matches!(msg, ParentMessage::Deliver(outcome)
        if outcome.position == 1 && serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"] == "flow_disabled"
    )), "{:?}", worker.sent);
    assert_eq!(f.mock.total_sends(), 1);
}
