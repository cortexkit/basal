use super::*;
use cortexkit_role_tool_provider::call::{SchemaPin, ToolCallRequestExt};

const NOW: i64 = 1_777_593_600_000;
const HOUR: i64 = 3_600_000;

use crate::unconfigured::ongoing::Coordination;

fn register(module: &Module, template: &str, limit: &str, copies: u32) {
    module
        .rt
        .register_approved_package_fixture(
            "return params.note;",
            &json!({
                "id":template,"version":1,"purpose":"Test template lifetimes",
                "explanation":"Confirm the requested lifetime of a template copy.",
                "trigger":{"schedule":{"interval":"1h"}},
                "template":{"max_lifetime":limit,"max_per_agent":copies},
                "params":{"note":{"type":"string","max_bytes":100,"default":"default note"}}
            })
            .to_string(),
        )
        .unwrap();
}

fn request(template: &str, note: &str) -> Value {
    json!({"template":template,"params":{"note":note}})
}

fn tool_request(mut arguments: Value, call_key: &str) -> ToolCallRequest {
    arguments["action"] = json!("instantiate");
    serde_json::from_value(json!({"name":"flow","arguments":arguments,"call_key":call_key}))
        .unwrap()
}

fn instance_count(module: &Module) -> i64 {
    module
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT count(*) FROM template_instances", [], |r| r.get(0))?))
        .unwrap()
}

#[test]
fn paused_restore_and_replacement_words_agree_across_flow_actions() {
    let dir = basal_testkit::harness::scratch("flow-pause-words");
    let module = start(
        &dir,
        Arc::new(Coordination(Mutex::new(Some(true)))),
        Clock::manual(NOW),
    );
    register(&module, "watch", "1d", 2);
    let context = head_context();
    let call = |arguments| module.flow_tool(&context, &ToolCallRequest::new("flow", arguments));
    let instantiate = |note| json!({"action":"instantiate","template":"watch","params":{"note":note},"expires_in":"1h"});
    let restored = call(instantiate("Restored")).unwrap()["structuredContent"]["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let replaced = call(instantiate("Replaced")).unwrap()["structuredContent"]["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    module.rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:restore',disabled_reason='restored' WHERE flow_id=?1", [&restored])?;
        Ok(())
    }).unwrap();
    let decision = basal_core::replacement_decision::ReplacementDecision::from_registration(
        Some("synthetic-computer"),
        Some(u64::try_from(NOW).unwrap()),
    )
    .unwrap();
    module
        .rt
        .store()
        .apply_replacement(decision.as_ref(), NOW)
        .unwrap();

    for (flow, note, why) in [
        (restored, "Restored", "brought back from a backup"),
        (replaced, "Replaced", "this computer was replaced"),
    ] {
        let enable = call(json!({"action":"enable","flow_id":flow})).unwrap_err();
        assert_eq!(enable.code, "not_permitted");
        let listed = call(json!({"action":"list","flow_ids":[flow]})).unwrap();
        let instance = call(instantiate(note)).unwrap();
        assert_eq!(instance["structuredContent"]["paused"], true);
        for text in [
            &enable.message,
            listed["content"][0]["text"].as_str().unwrap(),
            instance["content"][0]["text"].as_str().unwrap(),
        ] {
            assert!(text.contains(why), "{text}");
            assert!(
                text.contains("Ask the person to press Resume under Automations"),
                "{text}"
            );
            assert!(
                !text.contains("the person switched it off") && !text.contains("operator:"),
                "{text}"
            );
        }
    }
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ongoing_handler_decodes_only_omission_as_no_end() {
    let dir = basal_testkit::harness::scratch("ongoing-handler");
    let module = start(
        &dir,
        Arc::new(Coordination(Mutex::new(Some(true)))),
        Clock::manual(NOW),
    );
    register(&module, "watch", "until_stopped", 2);
    let instantiate = |duration| {
        let mut args = request("watch", "new copy");
        args["agent_id"] = json!("fixture-agent");
        if let Some(duration) = duration {
            args["expires_in"] = duration;
        }
        module.handle(&Caller::Operator, "flow.instantiate", args)
    };
    for bad in [
        Value::Null,
        json!(1),
        json!({}),
        json!(false),
        json!("soon"),
        json!("999999999d"),
    ] {
        let error = instantiate(Some(bad.clone())).unwrap_err();
        assert_eq!(error.code, "invalid_params", "{bad}: {error}");
        assert!(
            error.message.contains("expires_in")
                || error.detail == Some(json!({"field":"expires_in"}))
        );
        assert_eq!(instance_count(&module), 0);
        assert!(module.rt.pending_template_events(20).unwrap().is_empty());
    }
    let explicit = instantiate(Some(json!("1h"))).unwrap();
    assert_eq!(explicit["expires_at"], NOW + HOUR);
    let mut args = request("watch", "another copy");
    args["agent_id"] = json!("fixture-agent");
    let ongoing = module
        .handle(&Caller::Operator, "flow.instantiate", args)
        .unwrap();
    assert_eq!(ongoing.get("expires_at"), Some(&Value::Null));
    assert_eq!(ongoing["new"], true);
    assert_eq!(instance_count(&module), 2);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ongoing_handler_requires_advertisement_only_to_start_without_end() {
    for (name, capability) in [("missing", Some(false)), ("unknown", None)] {
        let dir = basal_testkit::harness::scratch(&format!("ongoing-guard-{name}"));
        let module = start(
            &dir,
            Arc::new(Coordination(Mutex::new(capability))),
            Clock::manual(NOW),
        );
        register(&module, "ongoing", "until_stopped", 2);
        register(&module, "dated", "1d", 2);
        register(&module, "check-in", "1d", 1);
        let context = head_context();
        let call = |arguments, key| module.flow_tool(&context, &tool_request(arguments, key));

        let denied = call(request("ongoing", "no end"), "ongoing").unwrap_err();
        assert_eq!(denied.code, "version_not_approved");
        assert!(denied.message.contains("Update Agent Coordination"));
        assert_eq!(instance_count(&module), 0);
        assert!(module.rt.pending_template_events(20).unwrap().is_empty());

        let missing_duration = call(request("dated", "dated"), "dated-missing").unwrap_err();
        assert_eq!(missing_duration.code, "invalid_params");
        assert_eq!(missing_duration.detail, Some(json!({"field":"expires_in"})));
        assert_eq!(
            missing_duration.message,
            "Missing expires_in. Specify how long this automation should run."
        );
        let mut dated = request("dated", "dated");
        dated["expires_in"] = json!("1h");
        let created = call(dated.clone(), "dated-create").unwrap();
        assert_eq!(created["structuredContent"]["expires_at"], NOW + HOUR);
        let id = &created["structuredContent"]["flow_id"];
        let repeat = call(dated, "dated-repeat").unwrap();
        assert_eq!(&repeat["structuredContent"]["flow_id"], id);
        assert_eq!(repeat["structuredContent"]["new"], false);
        let tool = |arguments| module.flow_tool(&context, &ToolCallRequest::new("flow", arguments));
        assert_eq!(
            tool(json!({"action":"disable","flow_id":id})).unwrap()["structuredContent"]["state"],
            "disabled"
        );
        assert_eq!(
            tool(json!({"action":"end","flow_id":id})).unwrap()["structuredContent"]["ended"],
            true
        );

        let ensured = module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":"check-in","version":1,"agent_id":"fixture-agent","generation":1
                }),
            )
            .unwrap();
        let edited = call(request("check-in", "changed"), "persona-edit").unwrap();
        let result = &edited["structuredContent"];
        assert_eq!(result["flow_id"], ensured["flow_id"]);
        assert_eq!(result["params"]["note"], "changed");
        assert_eq!(result.get("expires_at"), Some(&Value::Null));
        assert_eq!(result.get("persona_managed"), None);
        assert!(
            edited["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("your persona or an ability")
        );
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn registry_outage_explains_what_to_retry_without_creating_a_copy() {
    let dir = basal_testkit::harness::scratch("template-registry-retry");
    let catalog = Arc::new(MockCatalog::standard());
    let module = start_with_catalog(
        &dir,
        Arc::new(Coordination(Mutex::new(Some(true)))),
        Clock::manual(NOW),
        catalog.clone(),
    );
    register(&module, "watch", "1d", 2);
    let context = head_context();
    let attempt = |key| {
        let mut args = request("watch", "retry");
        args["expires_in"] = json!("1h");
        module.flow_tool(&context, &tool_request(args, key))
    };
    catalog.fail_agent_registry(Some(WireError::TimedOut("agent.list".into())));
    let error = attempt("first").unwrap_err();
    assert_eq!(error.code, "agent_registry_unavailable");
    assert_eq!(error.detail, Some(json!({"retryable":true})));
    assert!(
        error.message.contains("didn't create or change"),
        "{error:?}"
    );
    assert!(error.message.contains("Try again in a few seconds"));
    catalog.fail_agent_registry(None);
    assert_eq!(attempt("first").unwrap_err().message, error.message);
    assert_eq!(instance_count(&module), 0);
    assert_eq!(attempt("new").unwrap()["structuredContent"]["new"], true);
    assert_eq!(instance_count(&module), 1);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ongoing_tool_records_success_and_refusal_without_reexecuting_either() {
    let dir = basal_testkit::harness::scratch("ongoing-tool-ledger");
    let clock = Clock::manual(NOW);
    let transport = Arc::new(Coordination(Mutex::new(Some(false))));
    let module = start(&dir, transport.clone(), clock.clone());
    register(&module, "watch", "until_stopped", 2);
    let context = head_context();
    let call = |request: &ToolCallRequest| module.flow_tool(&context, request);
    let original = tool_request(request("watch", "repeat"), "refused");
    let denied = call(&original).unwrap_err();
    assert_eq!(denied.code, "version_not_approved");

    *transport.0.lock().unwrap() = Some(true);
    let repeated = call(&original).unwrap_err();
    assert_eq!(
        (repeated.code, repeated.message, repeated.detail),
        (denied.code, denied.message, denied.detail)
    );
    assert!(module.rt.pending_template_events(20).unwrap().is_empty());
    assert_eq!(instance_count(&module), 0);

    let accepted = tool_request(request("watch", "repeat"), "accepted");
    let created = call(&accepted).unwrap();
    let result = &created["structuredContent"];
    assert_eq!(result["new"], true);
    assert_eq!(result.get("expires_at"), Some(&Value::Null));
    assert_eq!(result.get("persona_managed"), None);
    let text = created["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("Runs until stopped."), "{text}");
    assert!(!text.contains("persona"), "{text}");
    assert!(!created.to_string().contains(&i64::MAX.to_string()));
    assert_eq!(call(&accepted).unwrap(), created);

    let described = call(&ToolCallRequest::new(
        "flow",
        json!({"action":"list","flow_ids":["watch"]}),
    ))
    .unwrap();
    assert!(
        described["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("expires_in: omit it for no end, or give a duration.")
    );
    let before = module.rt.pending_template_events(20).unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].event_name, "flow_instance_created");
    clock.advance(25 * HOUR);
    module.rt.enforce_deadlines().unwrap();
    for saved in [&original, &accepted] {
        assert_eq!(call(saved).unwrap_err().code, "outcome_unknown");
    }
    assert_eq!(instance_count(&module), 1);
    let after = module.rt.pending_template_events(20).unwrap();
    assert_eq!(
        after.iter().map(|event| &event.body).collect::<Vec<_>>(),
        vec![&before[0].body]
    );
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ongoing_tool_keeps_the_flow_1_0_pin_and_refuses_incompatible_pins() {
    let shipped_schema = json!({"type":"object","properties":{
        "action":{"type":"string","enum":["install","dry_run","disable","enable","list","instantiate","end","events"]},
        "script_path":{"type":"string"},"manifest_path":{"type":"string"},
        "flow_id":{"type":"string"},"version":{"type":"integer","minimum":1,"maximum":4294967295u64},
        "window":{"type":"string"},"trigger":{"type":"object"},"reason":{"type":"string"},
        "flow_ids":{"type":"array","items":{"type":"string"}},
        "template":{"type":"string"},"params":{"type":"object"},"expires_in":{"type":"string"},
        "module":{"type":"string"}
    },"required":["action"],"additionalProperties":false});
    let shipped_digest = schema_digest(&shipped_schema).unwrap();
    let tool = catalog_tool();
    assert_eq!(tool.schema_digest, shipped_digest);
    assert_eq!(tool.semantics, 1);

    let dir = basal_testkit::harness::scratch("ongoing-tool-pin");
    let module = start(
        &dir,
        Arc::new(Coordination(Mutex::new(None))),
        Clock::manual(NOW),
    );
    register(&module, "watch", "1d", 2);
    let context = head_context();
    let mut args = request("watch", "dated");
    args["expires_in"] = json!("1h");
    let call = |digest: &str, semantics| {
        module.flow_tool(
            &context,
            &tool_request(args.clone(), "pinned")
                .with_schema_pin(&SchemaPin::new("flow", digest, semantics)),
        )
    };
    assert_eq!(
        call(&"0".repeat(64), 1).unwrap_err().code,
        "tool_schema_changed"
    );
    assert_eq!(
        call(&shipped_digest, 2).unwrap_err().code,
        "tool_semantics_changed"
    );
    assert_eq!(instance_count(&module), 0);
    assert!(module.rt.pending_template_events(20).unwrap().is_empty());
    let dated = call(&shipped_digest, 1).unwrap();
    assert_eq!(dated["structuredContent"]["expires_at"], NOW + HOUR);
    assert_eq!(dated["structuredContent"]["new"], true);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
