use super::*;

#[path = "plugin_flow_read_vectors.rs"]
mod vectors;

const PLUGIN_READ: &str = "zeta_list_issues";

fn install_plexus_flow(tag: &str, op: &str, script: &str) -> (Arc<Fake>, common::Fixture) {
    let catalog_reply = json!({"generation":"g","catalog_digest":"flow","tools":[{
        "name":op,"schema_digest":"0".repeat(64),"semantics":1,
        "read_only":true,"modes":["flow"],"capabilities":["plugin:zeta/v1"],
        "description":"Zeta: List issues.","input_schema":{"type":"object"},
        "result_format":"tool-result/v1"
    }]});
    let (fake, f) = plexus_flow(tag, op, script, catalog_reply);
    approve(&fake, &f.module);
    (fake, f)
}

fn plexus_flow(
    tag: &str,
    op: &str,
    script: &str,
    catalog_reply: Value,
) -> (Arc<Fake>, common::Fixture) {
    let fake = Fake::new();
    {
        let provider = &mut fake.catalog.lock().unwrap()["modules"][0];
        provider["module_id"] = json!("plexus");
        provider["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .push(json!(
                basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY
            ));
    }
    fake.enqueue("tool.catalog", vec![Ok(catalog_reply); 16]);
    let m = json!({"id":"host-flow","version":1,
        "explanation":"Reads Zeta issues for a test and changes nothing.",
        "purpose":"Read Zeta issues","trigger":{"schedule":{"interval":"1h"}},
        "ops":[{"module":"plexus","op":op}]});
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent, tag);
    common::install(&f, &agent_on_scope("ag_synapse", "scope-live"), script, &m);
    (fake, f)
}

#[test]
fn plugin_reads_unwrap_structured_content_and_joined_text() {
    let (fake, f) = install_plexus_flow(
        "plugin-read-success",
        PLUGIN_READ,
        "return await ops.call('plexus','zeta_list_issues',{team:'web'});",
    );
    for (trigger, reply, expected) in [
        (
            "structured",
            json!({"content":[{"type":"text","text":"Found an issue."}],
                "isError":false,"structuredContent":{"issues":[{"id":"ISS-1"}]}}),
            json!({"issues":[{"id":"ISS-1"}]}),
        ),
        (
            "text",
            json!({"content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}),
            json!("one\ntwo"),
        ),
    ] {
        fake.enqueue(PLUGIN_READ, vec![Ok(reply)]);
        let run = common::admit(&f, "host-flow", trigger);
        f.module.engine.run_until_idle(50).unwrap();
        let run = f.module.rt.run(&run).unwrap();
        assert_eq!(run.state, RunState::Succeeded, "{run:?}");
        let value: Value = serde_json::from_str(run.result.as_deref().unwrap()).unwrap();
        assert_eq!(value, expected, "{trigger}");
    }
}

#[test]
fn plugin_reads_reject_deadline_cancel_and_malformed_replies_without_resends() {
    let (fake, f) = install_plexus_flow(
        "plugin-read-error",
        PLUGIN_READ,
        "try { await ops.call('plexus','zeta_list_issues',{}); } catch (e) { return e.data; } return 'not rejected';",
    );
    let codes = ["request_deadline_exceeded", "cancelled"];
    let errors = codes
        .into_iter()
        .zip(["failed", "not_sent"])
        .map(|(code, transmission)| {
            (
                code,
                json!({
                    "content":[{"type":"text","text":"The read was stopped."}],
                    "isError":true,"errorCode":code,
                    "structuredContent":{"retryable":true,"transmission":transmission}
                }),
            )
        });
    for (index, (code, reply)) in errors
        .chain([("reply_unreadable", json!({"issues":[]}))])
        .enumerate()
    {
        fake.enqueue(PLUGIN_READ, vec![Ok(reply.clone())]);
        let run = common::admit(&f, "host-flow", code);
        f.module.engine.run_until_idle(50).unwrap();
        let ended = f.module.rt.run(&run).unwrap();
        assert_eq!(ended.state, RunState::Succeeded, "{ended:?}");
        let caught: Value = serde_json::from_str(ended.result.as_deref().unwrap()).unwrap();
        assert_eq!(caught["code"], code, "{caught}");
        if code == "reply_unreadable" {
            let detail = caught["detail"].as_str().unwrap();
            assert!(
                !detail.is_empty() && detail.chars().count() <= 200,
                "{detail}"
            );
        } else {
            assert_eq!(caught["detail"], reply["structuredContent"]);
        }
        let calls = f.module.rt.calls(&run).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].class, basal_core::StoredClass::Query);
        assert_eq!(
            calls[0].outcome.as_ref().unwrap().settlement,
            Settlement::Rejected
        );
        assert_eq!(fake.calls(PLUGIN_READ).len(), index + 1);
    }
}

#[test]
fn plugin_reads_do_not_unwrap_a_daemon_declared_plexus_tool() {
    let (fake, f) = install_plexus_flow(
        "declared-plexus-read",
        "read",
        "return await ops.call('plexus','read',{});",
    );
    let reply = json!({
        "content":[{"type":"text","text":"still opaque"}],
        "isError":true,"errorCode":"plugin_like_error","structuredContent":{"keep":true}
    });
    fake.enqueue("read", vec![Ok(reply.clone())]);
    let run = common::admit(&f, "host-flow", "declared");
    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, RunState::Succeeded, "{ended:?}");
    assert_eq!(ended.result.as_deref(), Some(reply.to_string().as_str()));
    let calls = f.module.rt.calls(&run).unwrap();
    let outcome = calls[0].outcome.as_ref().unwrap();
    assert_eq!(outcome.settlement, Settlement::Fulfilled);
    assert_eq!(
        outcome.value.as_str().as_bytes(),
        reply.to_string().as_bytes()
    );
}

#[test]
fn a_declared_plexus_tools_refusal_is_data_and_is_not_resent_even_if_retryable() {
    let (fake, f) = install_plexus_flow(
        "declared-plexus-refusal",
        "read",
        "return await ops.call('plexus','read',{});",
    );
    for (index, sample) in [
        include_str!(
            "../../../../test-vectors/github-repository-coverage-v1/refused-projects-unavailable.json"
        ),
        include_str!(
            "../../../../test-vectors/github-repository-coverage-v1/refused-needs-fonso.json"
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let sample: Value = serde_json::from_str(sample).unwrap();
        assert_eq!(sample["reply"]["error"]["retryable"], index == 0);
        fake.enqueue("read", vec![Ok(sample["reply"].clone())]);
        let run = common::admit(&f, "host-flow", &format!("refusal-{index}"));
        f.module.engine.run_until_idle(50).unwrap();
        let ended = f.module.rt.run(&run).unwrap();
        assert_eq!(ended.state, RunState::Succeeded, "{ended:?}");
        let seen: Value = serde_json::from_str(ended.result.as_deref().unwrap()).unwrap();
        assert_eq!(seen, sample["reply"]);
        let calls = f.module.rt.calls(&run).unwrap();
        let outcome = calls[0].outcome.as_ref().unwrap();
        assert_eq!(outcome.settlement, Settlement::Fulfilled);
        assert_eq!(fake.calls("read").len(), index + 1);
    }
}
