use super::{Fixture, OWNER, T0, agent, cause_samples, common, json, op, setup};
use basal_core::restore_at_rest::undo::{self, ApplyInputs, ApplyOutcome, UndoEffects};
use cortexkit_causes::{CauseList, Causes};
use cortexkit_role_tool_provider::{CallMode, call::ToolCallRequest};
use serde_json::Value;
use std::time::Duration;
use subc_protocol::{BindIdentity, Principal};

const DUE: i64 = T0 + common::HOUR / 2;
const REMINDER: &str = "This reminder came due while a restored copy of the data was in use. It may already have been sent, so it was not sent again.";
const AUTOMATION: &str = "This automation came due while a restored copy of the data was in use. It may already have run, so it was not run again.";

#[test]
fn resume_does_not_send_a_reminder_due_at_the_restore_floor() {
    let f = setup("restore-missed-over-reason");
    register_once(&f, true);
    let flow = instantiate_once(&f, DUE);
    op(&f, "flow.disable", json!({"flow_id":flow}));
    f.clock.set(DUE + 1);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES ('restore.event_floor:' || ?1,?2)",
                rusqlite::params![flow, DUE.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    let response = f.module.handle(
        &basal_module::caller::Caller::OperatorApp,
        "flow.enable",
        json!({"flow_id":flow}),
    );
    assert_eq!(response.unwrap_err().code, "flow_removed");
    assert!(
        f.module
            .rt
            .scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .admitted
            .is_empty()
    );
    let sentence = "This reminder came due before the restored automations could start. It may already have been sent, so it was not sent again.";
    let list = owner_list(&f, &[&flow]);
    assert_eq!(flow_row(&list, &flow)["over"], "ended");
    assert_eq!(flow_row(&list, &flow)["over_reason"], sentence);
    let overview = op(&f, "flow.overview", json!({"only_removed":true}));
    assert_eq!(flow_row(&overview, &flow)["over_reason"], sentence);
    let details = op(&f, "flow.details", json!({"flow_id":flow}));
    assert_eq!(details["over_reason"], sentence);
}

fn register_once(f: &Fixture, fire_is_due: bool) {
    let mut manifest = json!({
        "id":"undo-once","version":1,"purpose":"Run once at a selected time.",
        "explanation":"Exercises the history of a one-time template instance.",
        "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
        "params":{"at":{"type":"timestamp","max_ahead":"7d"}},
        "template":{"max_per_agent":4,"max_lifetime":"7d"},
        "sinks":[{"kind":"wait"}]
    });
    if fire_is_due {
        manifest["template"]["fire_is_due"] = json!(true);
    }
    common::register_approved_package(f, "return true;", &manifest);
}

fn instantiate(f: &Fixture, template: &str, params: Value) -> String {
    let reply = f
        .module
        .handle(
            &agent(OWNER),
            "flow.instantiate",
            json!({"template":template,"version":1,"params":params,"expires_in":"1h"}),
        )
        .unwrap();
    reply["flow_id"].as_str().unwrap().into()
}

fn instantiate_once(f: &Fixture, due: i64) -> String {
    let at = jiff::Timestamp::from_millisecond(due).unwrap();
    instantiate(f, "undo-once", json!({"at":at.to_string()}))
}

fn apply_used_undo(f: &Fixture, restored_at_ms: i64, undone_at_ms: i64) {
    let effects: UndoEffects = serde_json::from_value(json!({
        "version":1,"run_id":"restore","restored_at_ms":restored_at_ms,
        "undone_at_ms":undone_at_ms,"replacement_use":"used","removals":[],
        "requests":{
            "expires_at":basal_core::exchanged_requests::carried_expiry(undone_at_ms).unwrap(),
            "flow_call":"","program_call":"","program_run":"","event":"",
        },
    }))
    .unwrap();
    f.clock.set(undone_at_ms);
    assert_eq!(
        undo::apply(
            f.module.rt.store(),
            ApplyInputs {
                exchange_id: "undo-exchange",
                run_id: "restore",
                restored_at_ms,
                undone_at_ms,
                effects_digest: effects.digest(),
            },
            &effects,
        )
        .unwrap(),
        ApplyOutcome::Applied
    );
}

fn flow_row<'a>(reply: &'a Value, flow: &str) -> &'a Value {
    reply["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == flow)
        .unwrap_or_else(|| panic!("no row for {flow}: {reply}"))
}

fn owner_list(f: &Fixture, flows: &[&str]) -> Value {
    f.module
        .handle(&agent(OWNER), "flow.list", json!({"flow_ids":flows}))
        .unwrap()
}

fn tool_list(f: &Fixture, flow: &str) -> Value {
    let context = basal_module::tool::Context {
        call_mode: CallMode::Classic,
        consumer_capabilities: None,
        bind_identity: BindIdentity::new("agent-harness", "agent-session"),
        principal: Principal::Reserved {
            module_id: "broca".into(),
        },
        scope: Some(
            serde_json::from_value(json!({
                "owner":{"kind":"reserved","module_id":"prefrontal"},
                "ref":"agent-scope","scope_epoch":7,"kind":"head",
                "attributes":{"agent_id":OWNER},"owner_authorized":true,
            }))
            .unwrap(),
        ),
    };
    f.module
        .handle_tool(
            &context,
            ToolCallRequest::new("flow", json!({"action":"list","flow_ids":[flow]})),
            Duration::ZERO,
        )
        .unwrap()
}

fn assert_skip_history(f: &Fixture, flow: &str, sentence: &str, code: &str, sample: &str) {
    let list = owner_list(f, &[flow]);
    let listed = flow_row(&list, flow);
    assert_eq!(listed["over"], "ended");
    assert_eq!(
        listed["over_reason"], sentence,
        "owner's list row: {listed}"
    );
    assert!(listed.get("causes").is_none());

    let overview = op(f, "flow.overview", json!({"only_removed":true}));
    let details = op(f, "flow.details", json!({"flow_id":flow}));
    let published = CauseList::parse(include_bytes!("../../causes-basal.json")).unwrap();
    for row in [flow_row(&overview, flow), &details] {
        assert_eq!(row["state"], "removed");
        assert_eq!(row["over_reason"], sentence);
        assert_eq!(row["causes"], json!([{"code":code,"group":"other"}]));
        let causes = Causes::from_object(row).unwrap();
        causes.check().unwrap();
        published.allows(&causes.as_slice()[0]).unwrap();
    }
    cause_samples::pin(sample, &json!({"overview":overview,"details":details}));

    let tool = tool_list(f, flow);
    assert_eq!(flow_row(&tool["structuredContent"], flow), listed);
    let text = tool["content"][0]["text"].as_str().unwrap();
    assert!(
        text.lines().any(|line| {
            line.starts_with(&format!("{flow} v1: ended; ")) && line.ends_with(sentence)
        }),
        "{text}"
    );
}

#[test]
fn undo_skip_reminder_explains_its_end_in_all_reads() {
    let f = setup("undo-skip-reminder");
    register_once(&f, true);
    let flow = instantiate_once(&f, DUE);
    apply_used_undo(&f, DUE, DUE + 1);

    assert_skip_history(
        &f,
        &flow,
        REMINDER,
        "reminder_skipped_by_undo",
        "phone-undo-reminder.json",
    );
}

#[test]
fn undo_skip_automation_uses_automation_wording() {
    let f = setup("undo-skip-automation");
    register_once(&f, false);
    let flow = instantiate_once(&f, DUE);
    apply_used_undo(&f, DUE, DUE + 1);

    assert_skip_history(
        &f,
        &flow,
        AUTOMATION,
        "automation_skipped_by_undo",
        "phone-undo-automation.json",
    );
}

fn end_as_owner(f: &Fixture, flow: &str) {
    let reply = f
        .module
        .handle(&agent(OWNER), "flow.instance.end", json!({"flow_id":flow}))
        .unwrap();
    assert_eq!(reply["ended"], true);
}

#[test]
fn undo_skip_does_not_explain_other_removals() {
    let f = setup("undo-skip-other-removals");
    register_once(&f, true);
    let owner_ended = instantiate_once(&f, DUE + 2);
    let operator_removed = instantiate_once(&f, DUE + 1);
    let ended_later = instantiate_once(&f, DUE);
    for flow in [&operator_removed, &ended_later] {
        op(&f, "flow.disable", json!({"flow_id":flow,"reason":"pause"}));
    }

    let mut manifest = super::manifest("undo-expiring", None);
    manifest["sinks"][0]["agent"] = json!("$self");
    manifest["params"] = json!({"note":{"type":"string","max_bytes":100}});
    manifest["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    common::register_approved_package(&f, "return true;", &manifest);
    let expired = instantiate(&f, "undo-expiring", json!({"note":"expires"}));

    let cutoff = DUE + 1;
    apply_used_undo(&f, DUE, cutoff);
    end_as_owner(&f, &owner_ended);
    assert_eq!(
        op(&f, "flow.uninstall", json!({"flow_id":operator_removed}))["changed"],
        true
    );
    f.clock.set(cutoff + 1);
    end_as_owner(&f, &ended_later);
    f.clock.set(T0 + common::HOUR);

    // Both paused instances got a skip but weren't ended by Undo. The operator
    // removed one at the cutoff; the owner ended the other after the cutoff.
    f.module
        .rt
        .store()
        .read(|c| {
            for (flow, removed_at, actor) in [
                (&operator_removed, cutoff, Some("operator")),
                (&ended_later, cutoff + 1, None),
            ] {
                let evidence = c.query_row(
                    "SELECT f.removed_at,f.removed_by,s.through_ms FROM flows f
                 JOIN undo_schedule_skips s USING (flow_id) WHERE f.flow_id=?1",
                    [flow],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, Option<String>>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )?;
                assert_eq!(evidence, (removed_at, actor.map(str::to_owned), cutoff));
            }
            Ok(())
        })
        .unwrap();

    let list = owner_list(
        &f,
        &[&owner_ended, &expired, &operator_removed, &ended_later],
    );
    let overview = op(&f, "flow.overview", json!({"only_removed":true}));
    for (flow, over) in [
        (owner_ended, "ended"),
        (expired, "expired"),
        (operator_removed, "removed"),
        (ended_later, "ended"),
    ] {
        let listed = flow_row(&list, &flow);
        assert_eq!(listed["over"], over);
        assert!(listed.get("over_reason").is_none(), "{listed}");
        let details = op(&f, "flow.details", json!({"flow_id":flow}));
        for row in [flow_row(&overview, &flow), &details] {
            assert_eq!(row["state"], "removed");
            assert!(row.get("over_reason").is_none(), "{row}");
            assert!(row.get("causes").is_none(), "{row}");
        }
    }
}
