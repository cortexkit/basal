use super::*;
use basal_host::CardDecision;
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

fn read_reply(bytes: &[u8]) -> Value {
    json!({"bytes_base64":STANDARD.encode(bytes),"size":bytes.len(),"sha256":format!("{:x}",Sha256::digest(bytes))})
}

fn stamp() -> RouteStamp {
    let mut stamp = principals().stamp("reserved:prefrontal");
    let scope = stamp.scope.as_mut().unwrap();
    scope.scope_ref = "flow-read/test".into();
    scope.scope_epoch = 1;
    stamp
}

async fn call(route: &Route, arguments: Value) -> Value {
    let reply = response(route, json!({"name":"flow","arguments":arguments})).await;
    let parsed: cortexkit_role_tool_provider::result::ToolResult =
        serde_json::from_value(reply.clone()).unwrap();
    cortexkit_role_tool_provider::result::validate(&parsed).unwrap();
    assert_eq!(reply["content"][0]["type"], "text");
    assert!(reply["structuredContent"].is_object());
    reply
}

async fn refusal(route: &Route, arguments: Value) -> subc_protocol::ErrorBody {
    let exchange = route
        .request(json!({"name":"flow","arguments":arguments}))
        .await
        .unwrap();
    match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
        ObservedFrame::Error(error) => error.clone(),
        other => panic!("expected flow refusal, got {other:?}"),
    }
}

async fn content_route(subject: &Subject, live: &Live, stamp: &RouteStamp) -> Route {
    content_route_on_scope(subject, live, stamp, stamped_scope(stamp, None)).await
}

async fn content_route_on_scope(
    subject: &Subject,
    live: &Live,
    stamp: &RouteStamp,
    scope: Option<ScopeStamp>,
) -> Route {
    subject
        .bind_surface(
            live,
            (stamp, BindIdentity::new("test", "session")),
            None,
            scope,
            Some(vec!["tool-result/v1".into()]),
            RouteTarget::ToolProvider {
                module_id: "basal".into(),
            },
        )
        .await
        .unwrap()
}

async fn program_route(subject: &Subject, live: &Live, worker: bool) -> Route {
    let (run_id, parent, attributes) = if worker {
        (
            "run-worker",
            "worker-scope",
            json!({"run_id":"run-worker","on_behalf_of_agent":"agent"}),
        )
    } else {
        (
            "run-head",
            "agent-scope",
            json!({"run_id":"run-head","agent_id":"agent"}),
        )
    };
    let scope: ScopeStamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},
        "ref":run_id,"scope_epoch":19,"kind":"ephemeral","owner_authorized":true,
        "parent":{"owner":{"kind":"reserved","module_id":"prefrontal"},
                  "ref":parent,"scope_epoch":7},"parent_state":"linked",
        "attributes":attributes
    }))
    .unwrap();
    let mode = subc_protocol::call_mode::derive_call_mode(Some(&scope));
    assert_eq!(mode, CallMode::Codemode);
    subject
        .bind_surface(
            live,
            (
                &principals().stamp("reserved:basal"),
                BindIdentity::new("runner", format!("basal:codemode:{run_id}")),
            ),
            Some(mode),
            Some(scope),
            Some(vec!["tool-result/v1".into()]),
            RouteTarget::ToolProvider {
                module_id: "basal".into(),
            },
        )
        .await
        .unwrap()
}

fn files(live: &Live) -> (String, String) {
    let script = "return {exact: 'from head'};\n".to_owned();
    let mut manifest = common::events_manifest("head-flow");
    manifest["sinks"][0]["agent"] = json!("agent");
    let manifest = format!(" {}\n", manifest);
    let mut files = live.core.files.lock().unwrap();
    files.insert("head.js".into(), Ok(read_reply(script.as_bytes())));
    files.insert("head.json".into(), Ok(read_reply(manifest.as_bytes())));
    (script, manifest)
}

fn install() -> Value {
    json!({"action":"install","script_path":"head.js","manifest_path":"head.json"})
}

async fn management(subject: &Subject, live: &Live, stamp: &RouteStamp) -> Route {
    subject
        .bind_surface(
            live,
            (stamp, BindIdentity::new("test", "session")),
            None,
            stamped_scope(stamp, None),
            None,
            RouteTarget::ManagementSurface {
                module_id: "basal".into(),
            },
        )
        .await
        .unwrap()
}

#[test]
fn flow_catalog_has_exact_capability_tag() {
    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let flow = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "flow")
        .unwrap();
    assert_eq!(flow["capabilities"], json!(["basal:flow.manage/v1"]));
    assert_eq!(flow["result_format"], "tool-result/v1");
    assert!(
        flow["description"]
            .as_str()
            .unwrap()
            .contains("newest approved")
    );
    assert!(
        flow["description"]
            .as_str()
            .unwrap()
            .ends_with("\nevents: discover declared events, optionally filtered by module.")
    );
    let manifest = serde_json::to_value(basal_module::manifest::manifest()).unwrap();
    assert!(
        manifest["provides"][0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "flow")
    );
    assert!(
        !manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!("basal:flow.manage/v1"))
    );
}

#[test]
fn flow_trigger_schema_declares_an_object() {
    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let flow = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "flow")
        .unwrap();
    let schema = &flow["input_schema"];
    // One concrete type: a union of every JSON type says nothing, and some
    // model providers refuse a `type` array outright.
    assert_eq!(schema["properties"]["trigger"]["type"], json!("object"));
    let validator = basal_core::codemode::catalog::compile_input_schema(schema).unwrap();
    for trigger in [
        json!({"sample": true}),
        json!({"event": {"repo": "a/b"}}),
        json!({}),
    ] {
        let arguments = json!({"action":"dry_run","flow_id":"head-flow","trigger":trigger});
        assert!(validator.is_valid(&arguments), "{arguments}");
    }
    for trigger in [
        json!([1]),
        json!("sample"),
        json!(42),
        json!(false),
        Value::Null,
    ] {
        let arguments = json!({"action":"dry_run","flow_id":"head-flow","trigger":trigger});
        assert!(!validator.is_valid(&arguments), "{arguments}");
    }
    assert!(validator.is_valid(&json!({"action":"dry_run","flow_id":"head-flow"})));
}

#[test]
fn flow_events_schema_accepts_optional_module() {
    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let flow = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "flow")
        .unwrap();
    let validator =
        basal_core::codemode::catalog::compile_input_schema(&flow["input_schema"]).unwrap();
    assert!(validator.is_valid(&json!({"action":"events"})));
    assert!(validator.is_valid(&json!({"action":"events","module":"alpha"})));
    assert!(!validator.is_valid(&json!({"action":"events","module":false})));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shipped_schema_pins_flow() {
    use cortexkit_role_tool_provider::{
        call::{SchemaPin, ToolCallRequest, ToolCallRequestExt},
        catalog::schema_digest,
    };

    let root = common::scratch("flow-schema-pins");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    files(&live);
    live.core.files.lock().unwrap().insert(
        "head.js".into(),
        Ok(read_reply(b"return {sample: trigger};")),
    );
    let route = content_route(&subject, &live, &stamp()).await;
    let installed = call(&route, install()).await;
    assert!(live.core.consent.decide(
        installed["structuredContent"]["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));

    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let current = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "flow")
        .unwrap()["schema_digest"]
        .as_str()
        .unwrap();
    let pinned = |digest: &str, arguments| {
        serde_json::to_value(
            ToolCallRequest::new("flow", arguments)
                .with_schema_pin(&SchemaPin::new("flow", digest, 1)),
        )
        .unwrap()
    };
    for (schema, trigger) in [
        (
            include_str!("../../src/schema_history/flow-f562e8b9.json"),
            json!([1, "sample"]),
        ),
        (
            include_str!("../../src/schema_history/flow-52afe0a4.json"),
            json!(false),
        ),
        (
            include_str!("../../src/schema_history/flow-8a9a9830.json"),
            json!({"sample":true}),
        ),
    ] {
        let digest = schema_digest(&serde_json::from_str(schema).unwrap()).unwrap();
        assert_ne!(digest, current);
        let reply = response(
            &route,
            pinned(
                &digest,
                json!({"action":"dry_run","flow_id":"head-flow","trigger":trigger}),
            ),
        )
        .await;
        assert_eq!(
            reply["structuredContent"]["summary"]["runs"][0]["result"]["sample"],
            trigger
        );
    }

    let unknown = "0".repeat(64);
    let exchange = route
        .request(pinned(&unknown, json!({"action":"list"})))
        .await
        .unwrap();
    match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
        ObservedFrame::Error(error) => {
            assert_eq!(error.code, "tool_schema_changed");
            assert_eq!(
                error.detail,
                Some(json!({"tool":"flow","expected":unknown,"current":current}))
            );
        }
        other => panic!("expected flow pin refusal, got {other:?}"),
    }

    let major = |digest: &str, major: u64, arguments: Value| json!({"name":"flow","schema_pin":format!("tp2:flow:{digest}:{major}"),"arguments":arguments});
    for digest in [current, &unknown] {
        let reply = response(&route, major(digest, 1, json!({"action":"list"}))).await;
        assert_eq!(
            reply["structuredContent"]["flows"][0]["flow_id"],
            "head-flow"
        );
    }
    for (request, code, detail) in [
        (
            major(&unknown, 1, json!({"action":"list","locale":"en"})),
            "invalid_request",
            json!({"field":"locale"}),
        ),
        (
            major(current, 2, json!({"action":"list"})),
            "tool_major_changed",
            json!({"tool":"flow","expected":format!("tp2:flow:{current}:2"),
                "current":format!("tp2:flow:{current}:1")}),
        ),
    ] {
        let exchange = route.request(request).await.unwrap();
        match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
            ObservedFrame::Error(error) => {
                assert_eq!(error.code, code);
                assert_eq!(error.detail, Some(detail));
            }
            other => panic!("expected {code}, got {other:?}"),
        }
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn program_flow_calls_use_the_heads_authority_not_the_operators() {
    let root = common::scratch("flow-program");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let head = content_route(&subject, &live, &principals().stamp("reserved:prefrontal")).await;
    let program = program_route(&subject, &live, false).await;
    let worker_program = program_route(&subject, &live, true).await;
    let nested = program
        .request(json!({"name":"codemode","arguments":{"code":"return 1;"}}))
        .await
        .unwrap();
    assert_mode_refusal(&nested, "codemode");

    let mut operator_stamp = principals().stamp("reserved:callosum");
    operator_stamp.scope = None;
    let operator = management(&subject, &live, &operator_stamp).await;
    let mut template = common::events_manifest("watch");
    template["sinks"][0]["agent"] = json!("$self");
    template["params"] = json!({"note":{"type":"string","max_bytes":100}});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    let registered = response(&operator, json!({"method":"package.register","params":{"script":"return 1;","manifest":template.to_string()}})).await;
    assert!(live.core.consent.decide(
        registered["result"]["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));

    let instantiate =
        json!({"action":"instantiate","template":"watch","params":{"note":"a"},"expires_in":"1h"});
    let list = json!({"action":"list"});
    let mut created = call(&program, instantiate.clone()).await["structuredContent"].clone();
    assert_eq!(created["new"], true);
    assert_eq!(created["agent_id"], "agent");
    let flow_id = created["flow_id"].as_str().unwrap().to_owned();
    created["new"] = json!(false);
    assert_eq!(
        call(&head, instantiate.clone()).await["structuredContent"],
        created
    );
    let listed = call(&program, list.clone()).await;
    assert_eq!(listed["structuredContent"]["flows"][0]["flow_id"], flow_id);
    assert_eq!(listed, call(&head, list.clone()).await);

    let capture = json!({"action":"dry_run","flow_id":flow_id,"trigger":{}});
    let mut preview = call(&program, capture.clone()).await;
    assert_eq!(
        preview["structuredContent"]["summary"]["runs"][0]["result"],
        1
    );
    let mut head_preview = call(&head, capture).await;
    // Each dry run uses a separate scratch store with its own run ID.
    for reply in [&mut preview, &mut head_preview] {
        let run_id = reply
            .pointer_mut("/structuredContent/summary/runs/0/run_id")
            .unwrap();
        assert!(run_id.is_string());
        *run_id = Value::Null;
    }
    assert_eq!(preview, head_preview);

    let disabled = response(
        &operator,
        json!({"method":"flow.disable","params":{"flow_id":flow_id,"reason":"operator stop"}}),
    )
    .await;
    assert_eq!(disabled["result"]["changed"], true);
    for (arguments, code) in [
        (
            json!({"action":"enable","flow_id":flow_id}),
            "not_permitted",
        ),
        (
            json!({"action":"uninstall","flow_id":flow_id}),
            "invalid_request",
        ),
        (
            json!({"action":"dry_run","flow_id":flow_id,"mode":"live"}),
            "invalid_request",
        ),
    ] {
        let head_error = refusal(&head, arguments.clone()).await;
        let program_error = refusal(&program, arguments).await;
        assert_eq!(head_error.code, code);
        assert_eq!(program_error, head_error);
    }

    for arguments in [instantiate, list] {
        assert_eq!(
            refusal(&worker_program, arguments).await.code,
            "scope_mismatch"
        );
    }
    assert!(live.core.reads.lock().unwrap().is_empty());
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn program_flow_install_refuses_before_reading_any_audience() {
    let root = common::scratch("flow-program-install");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    files(&live);
    let route = program_route(&subject, &live, false).await;
    for audience in [
        Value::Null,
        json!({"kind":"agent","id":"agent"}),
        json!({"kind":"workspace","id":"ws_example"}),
        json!({"kind":"global"}),
    ] {
        let mut manifest = common::events_manifest("head-flow");
        if audience.is_null() {
            manifest["sinks"][0]["agent"] = json!("agent");
        } else {
            manifest["sinks"][0]["agent"] = json!("$audience");
            manifest["audience"] = audience;
        }
        live.core.files.lock().unwrap().insert(
            "head.json".into(),
            Ok(read_reply(manifest.to_string().as_bytes())),
        );
        let error = refusal(&route, install()).await;
        assert_eq!(error.code, "flow_install_from_program_unsupported");
        assert_eq!(
            error.message,
            "Install a flow with a direct flow call, not from inside a code program: \
             Basal reads your files under your own session, which a program doesn't carry."
        );
        assert!(live.core.reads.lock().unwrap().is_empty());
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_reads_exact_head_bytes_on_stamped_scope_and_deduplicates() {
    let root = common::scratch("flow-exact");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let (script, manifest) = files(&live);
    let route = content_route(&subject, &live, &stamp()).await;
    let request = json!({"name":"flow","arguments":install(),"call_key":"install-once"});
    let reply = response(&route, request.clone()).await;
    let result = &reply["structuredContent"];
    assert_eq!(result["flow_id"], "head-flow");
    let expected = basal_core::ids::hex(&basal_core::ids::code_hash(&script, &manifest));
    assert_eq!(result["code_hash"], expected);
    let text = reply["content"][0]["text"].as_str().unwrap();
    for field in ["card_id", "code_hash"] {
        assert!(text.contains(result[field].as_str().unwrap()));
    }
    assert_eq!(
        text,
        format!(
            "Install requested for head-flow v1. The approval card is waiting in Alfonso ({}).\n\
         Code hash (full): {expected}.\n\
         Dry run, nothing was called or sent: it starts on events, so there was no run to try. The action dry_run with a sample trigger tries one.",
            result["card_id"].as_str().unwrap()
        )
    );
    assert_eq!(result["warnings"], json!([]));
    assert_eq!(result["dry_run"]["runs"], json!([]));
    assert_eq!(result["dry_run"]["window"]["kind"], "events");
    assert_eq!(response(&route, request.clone()).await, reply);
    let reads = live.core.reads.lock().unwrap().clone();
    assert_eq!(reads.len(), 2);
    assert_eq!(
        reads.iter().map(|(_, p)| p.as_str()).collect::<Vec<_>>(),
        ["head.js", "head.json"]
    );
    for (scope, _) in reads {
        assert_eq!(scope.owner, principal("reserved:prefrontal"));
        assert_eq!(scope.scope_ref, "flow-read/test");
        assert_eq!(scope.scope_epoch, Some(1));
    }
    drop(route);
    drop(live);
    subject.join_stopped().await;
    let live = subject.restart(&root).await.unwrap();
    let route = content_route(&subject, &live, &stamp()).await;
    assert_eq!(response(&route, request).await, reply);
    assert!(live.core.reads.lock().unwrap().is_empty());
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_summarizes_captured_replays_but_keeps_the_full_structured_report() {
    let root = common::scratch("flow-capture-text");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let script = "return await ops.call('mock', 'echo', {due: trigger.due});";
    let mut manifest = common::schedule_manifest("head-flow", json!({"interval":"5m"}));
    manifest["sinks"][0]["agent"] = json!("agent");
    {
        let mut files = live.core.files.lock().unwrap();
        files.insert("head.js".into(), Ok(read_reply(script.as_bytes())));
        files.insert(
            "head.json".into(),
            Ok(read_reply(manifest.to_string().as_bytes())),
        );
    }
    let route = content_route(&subject, &live, &stamp()).await;
    let reply = call(&route, install()).await;
    let result = &reply["structuredContent"];
    assert_eq!(
        reply["content"][0]["text"],
        format!(
            "Install requested for head-flow v1. The approval card is waiting in Alfonso ({}).\n\
         Code hash (full): {}.\n\
         Dry run, nothing was called or sent: 10 of the 288 runs due in the last 24 h were tried, because one dry run tries only a few.\n\
         10 runs: stopped at mock echo, because a dry run doesn't make that call. What comes after it is untested.",
            result["card_id"].as_str().unwrap(),
            result["code_hash"].as_str().unwrap()
        )
    );
    let runs = result["dry_run"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 10);
    for run in runs {
        assert_eq!(run["calls"][0]["args"]["due"], run["trigger"]["due"]);
        assert_eq!(run["calls"][0]["outcome"]["rejected"], "captured");
        assert_eq!(run["calls"][0]["action"], "captured");
    }
    assert_ne!(runs[0]["trigger"]["due"], runs[9]["trigger"]["due"]);
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_scope_guard_refuses_wrong_scopes_and_never_falls_back() {
    let root = common::scratch("flow-scope");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let mut missing = stamp();
    missing.scope = None;
    let mut wrong_owner = stamp();
    wrong_owner.scope.as_mut().unwrap().owner = "reserved:aft".into();
    let mut wrong_ref = stamp();
    wrong_ref.scope.as_mut().unwrap().scope_ref = "agent-scope".into();
    // Keep the scope ephemeral so the wrong reference is what causes refusal.
    let mut unrelated_ephemeral = stamped_scope(&wrong_ref, None).unwrap();
    unrelated_ephemeral.kind = ScopeKind::Ephemeral;
    for (stamp, scope) in [
        (&missing, stamped_scope(&missing, None)),
        (&wrong_owner, stamped_scope(&wrong_owner, None)),
        (&wrong_ref, Some(unrelated_ephemeral)),
    ] {
        let route = content_route_on_scope(&subject, &live, stamp, scope).await;
        assert_eq!(
            refusal(&route, install()).await.code,
            "flow_read_scope_missing"
        );
    }
    assert!(live.core.reads.lock().unwrap().is_empty());

    // Make the files readable under another scope so a fallback could succeed.
    files(&live);
    let other_agent = principals().stamp("direct");
    let scope = ScopeStamp::new(
        principal("reserved:prefrontal"),
        "head/other-agent",
        29,
        ScopeKind::Head,
    )
    .with_attributes(
        subc_protocol::scope::ScopeAttributes::new().with_agent_id(Some("other-agent".into())),
    )
    .with_owner_authorized(true);
    let selector = ScopeSelector::new(
        principal("reserved:prefrontal"),
        "head/other-agent",
        Some(29),
    );
    let expected_attempt = (selector, "head.js".to_owned());
    *live.core.denied_file.lock().unwrap() = Some(expected_attempt.clone());
    let route = content_route_on_scope(&subject, &live, &other_agent, Some(scope)).await;
    assert_eq!(
        refusal(&route, install()).await.code,
        "file_read_exact_access_denied"
    );
    assert_eq!(*live.core.reads.lock().unwrap(), [expected_attempt]);

    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_digest_guard_rechecks_returned_bytes() {
    let root = common::scratch("flow-digest");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    files(&live);
    let mut corrupt = read_reply(b"return 'tampered';");
    corrupt["sha256"] = json!("0".repeat(64));
    live.core
        .files
        .lock()
        .unwrap()
        .insert("head.js".into(), Ok(corrupt));
    let route = content_route(&subject, &live, &stamp()).await;
    assert_eq!(
        refusal(&route, install()).await.code,
        "flow_read_digest_mismatch"
    );
    assert_eq!(live.core.reads.lock().unwrap().len(), 1);
    let list = call(&route, json!({"action":"list"})).await;
    assert_eq!(list["structuredContent"]["flows"], json!([]));
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_malformed_reply_includes_a_bounded_excerpt() {
    let root = common::scratch("flow-malformed-read");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    live.core
        .files
        .lock()
        .unwrap()
        .insert("head.js".into(), Ok(json!({"unexpected":true})));
    let route = content_route(&subject, &live, &stamp()).await;
    let malformed = refusal(&route, install()).await;
    assert_eq!(malformed.code, "flow_read_bad_response");
    assert_eq!(
        malformed.message,
        r#"invalid file.read_exact response: {\"unexpected\":true}"#
    );

    live.core
        .files
        .lock()
        .unwrap()
        .insert("head.js".into(), Ok(json!({"x":"a".repeat(300)})));
    let oversized = refusal(&route, install()).await;
    assert_eq!(oversized.code, "flow_read_bad_response");
    let expected_excerpt = format!(r#"{{\"x\":\"{}…"#, "a".repeat(188));
    assert_eq!(
        oversized.message,
        format!("invalid file.read_exact response: {expected_excerpt}")
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_passes_all_aft_refusals_through_and_names_the_project_rule() {
    let root = common::scratch("flow-aft-errors");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, &stamp()).await;
    for code in [
        "file_read_exact_access_denied",
        "file_read_exact_not_found",
        "file_read_exact_not_regular",
        "file_read_exact_too_large",
        "file_read_exact_io_error",
        "file_read_exact_bad_request",
        "file_read_exact_route_not_admitted",
    ] {
        for check in [
            "principal",
            "owner",
            "kind",
            "scope_ref",
            "parent",
            "expiry",
            "operation",
        ] {
            let message = if code == "file_read_exact_route_not_admitted" {
                format!("Route not admitted: {check}")
            } else {
                format!("{code} from AFT")
            };
            let detail = json!({"check":check});
            live.core.files.lock().unwrap().insert(
                "head.js".into(),
                Err(WireError::RefusedDetails {
                    code: code.into(),
                    message: message.clone(),
                    detail: detail.clone(),
                }),
            );
            let error = refusal(&route, install()).await;
            assert_eq!(error.code, code);
            let message = if code == "file_read_exact_access_denied" {
                format!("{message} Both files must be inside your project's folder.")
            } else {
                message
            };
            assert_eq!(error.message, message);
            assert_eq!(error.detail, Some(detail));
        }
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_enforces_script_and_manifest_limits_and_size_consistency() {
    let root = common::scratch("flow-limits");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, &stamp()).await;
    for (path, limit) in [("head.js", 1_048_576), ("head.json", 65_536)] {
        files(&live);
        live.core
            .files
            .lock()
            .unwrap()
            .insert(path.into(), Ok(read_reply(&vec![b' '; limit + 1])));
        assert_eq!(
            refusal(&route, install()).await.code,
            "file_read_exact_too_large"
        );
        let mut lying = read_reply(&vec![b' '; limit + 1]);
        lying["size"] = json!(1);
        live.core
            .files
            .lock()
            .unwrap()
            .insert(path.into(), Ok(lying));
        assert_eq!(
            refusal(&route, install()).await.code,
            "file_read_exact_too_large"
        );
    }
    files(&live);
    let mut inconsistent = read_reply(b"return 42;");
    inconsistent["size"] = json!(1);
    live.core
        .files
        .lock()
        .unwrap()
        .insert("head.js".into(), Ok(inconsistent));
    assert_eq!(
        refusal(&route, install()).await.code,
        "flow_read_bad_response"
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flow_caller_guard_uses_stamp_not_arguments() {
    let root = common::scratch("flow-caller");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let owner = management(&subject, &live, &stamp()).await;
    let mut manifest = common::events_manifest("owned");
    manifest["sinks"][0]["agent"] = json!("agent");
    response(&owner, json!({"method":"flow.install","params":{"script":"return 1;","manifest":manifest.to_string()}})).await;
    let route = content_route(&subject, &live, &stamp()).await;
    let reply = call(&route, json!({"action":"list"})).await;
    assert_eq!(reply["structuredContent"]["flows"][0]["flow_id"], "owned");
    assert_eq!(
        refusal(&route, json!({"action":"list","agent_id":"victim"}))
            .await
            .code,
        "invalid_request"
    );
    let other = subject
        .bind_route(
            &live,
            &stamp(),
            None,
            Some(json!({"agent_id":"victim"})),
            Some(vec!["tool-result/v1".into()]),
        )
        .await
        .unwrap();
    assert_eq!(
        call(&other, json!({"action":"list"})).await["structuredContent"]["flows"],
        json!([])
    );
    assert_eq!(
        refusal(&other, json!({"action":"disable","flow_id":"owned"}))
            .await
            .code,
        "not_permitted"
    );
    assert_eq!(
        refusal(&other, json!({"action":"enable","flow_id":"owned"}))
            .await
            .code,
        "not_permitted"
    );
    assert_eq!(
        refusal(&other, json!({"action":"end","flow_id":"owned"}))
            .await
            .code,
        "not_permitted"
    );
    assert_eq!(
        refusal(
            &other,
            json!({"action":"dry_run","flow_id":"owned","trigger":{}})
        )
        .await
        .code,
        "not_permitted"
    );
    let key = json!({"name":"flow","arguments":{"action":"list"},"call_key":"same-carrier"});
    response(&route, key.clone()).await;
    let exchange = other.request(key).await.unwrap();
    assert!(
        matches!(cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap(), ObservedFrame::Error(e) if e.code == "invalid_request")
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flow_events_lists_cached_declarations_and_filters_by_exact_module() {
    let root = common::scratch("flow-events");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let body_schema = json!({
        "type":"object",
        "required":["id","action","meta"],
        "properties":{
            "id":{"type":"integer"},
            "action":{"type":"string","enum":["opened","closed"]},
            "meta":{"type":["object","null"]},
            "note":{"type":"string"}
        }
    });
    *live.core.cached_catalog.lock().unwrap() = Some(
        CatalogSnapshot::from_value(json!({"modules":[
            {"module_id":"zeta","events":[{"name":"completed","version":1}]},
            {"module_id":"quiet","events":[]},
            {"module_id":"alpha","events":[
                {"name":"changed","version":2,"summary":"A review changed.","headers":["repo","action"],"body_schema":body_schema},
                {"name":"changed","version":1,"headers":["repo"]}
            ]}
        ]}))
        .unwrap(),
    );
    let route = content_route(&subject, &live, &stamp()).await;
    let reply = call(&route, json!({"action":"events"})).await;
    let modules = json!([
        {"module":"alpha","events":[
            {"name":"changed","version":2,"summary":"A review changed.","headers":["repo","action"],"body_schema":body_schema},
            {"name":"changed","version":1,"headers":["repo"]}
        ]},
        {"module":"zeta","events":[{"name":"completed","version":1,"headers":[]}]}
    ]);
    assert_eq!(reply["structuredContent"], json!({"modules":modules}));
    assert_eq!(
        reply["content"][0]["text"],
        concat!(
            "alpha:\n",
            "  changed v2 — A review changed. (filter headers: repo, action)\n",
            "    Body schema (required): \"id\": integer; \"action\": string [\"opened\",\"closed\"]; \"meta\": object | null\n",
            "  changed v1 (filter headers: repo)\n",
            "zeta:\n",
            "  completed v1 (filter headers: none)\n\n",
            "In your manifest, add an entry to trigger.events[] with module, name, and version; ",
            "use optional match to filter on the listed headers."
        )
    );
    // A discovery request with a call key must not replay a saved reply.
    for (module, index) in [("zeta", 1), ("alpha", 0)] {
        let filtered = response(
            &route,
            json!({"name":"flow","arguments":{"action":"events","module":module},"call_key":"discover"}),
        )
        .await;
        assert_eq!(
            filtered["structuredContent"],
            json!({"modules":[modules[index]]})
        );
    }
    let unknown = call(&route, json!({"action":"events","module":"Alpha"})).await;
    assert_eq!(unknown["structuredContent"], json!({"modules":[]}));
    assert_eq!(
        unknown["content"][0]["text"],
        "Unknown module \"Alpha\". Modules declaring events: alpha, zeta."
    );
    let quiet = call(&route, json!({"action":"events","module":"quiet"})).await;
    assert_eq!(quiet["structuredContent"], json!({"modules":[]}));
    assert_eq!(
        quiet["content"][0]["text"],
        "Module \"quiet\" declares no events."
    );
    for (args, field) in [
        (json!({"action":"events","module":false}), "module"),
        (json!({"action":"events","flow_id":"mine"}), "flow_id"),
        (json!({"action":"list","module":"alpha"}), "module"),
    ] {
        let error = refusal(&route, args).await;
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.detail.unwrap()["field"], field);
    }
    *live.core.cached_catalog.lock().unwrap() = None;
    let unavailable = call(&route, json!({"action":"events"})).await;
    assert_eq!(unavailable["structuredContent"], json!({"modules":[]}));
    assert_eq!(
        unavailable["content"][0]["text"],
        "No current daemon catalog snapshot is available."
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_flow_actions_reuse_ops_and_return_tool_result_v1() {
    let root = common::scratch("flow-actions");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    files(&live);
    let route = content_route(&subject, &live, &stamp()).await;
    let installed = call(&route, install()).await;
    assert!(live.core.consent.decide(
        installed["structuredContent"]["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let dry = call(
        &route,
        json!({"action":"dry_run","flow_id":"head-flow","version":1,"trigger":{"sample":true}}),
    )
    .await;
    assert_eq!(dry["structuredContent"]["flow_id"], "head-flow");
    assert_eq!(
        dry["content"][0]["text"],
        "Preview for head-flow v1.\n\
         Dry run, nothing was called or sent: 1 run with the sample trigger was tried.\n\
         1 run: succeeded; 0 calls."
    );
    assert_eq!(
        dry["structuredContent"]["summary"]["runs"][0]["result"],
        json!({"exact":"from head"})
    );
    let disabled = call(
        &route,
        json!({"action":"disable","flow_id":"head-flow","reason":"paused"}),
    )
    .await;
    assert_eq!(
        disabled["structuredContent"],
        json!({"flow_id":"head-flow","state":"disabled","changed":true})
    );
    assert_eq!(disabled["content"][0]["text"], "head-flow: disabled.");
    let enabled = call(&route, json!({"action":"enable","flow_id":"head-flow"})).await;
    assert_eq!(
        enabled["structuredContent"],
        json!({"flow_id":"head-flow","state":"enabled","changed":true})
    );
    assert_eq!(enabled["content"][0]["text"], "head-flow: enabled.");
    let list = call(&route, json!({"action":"list","flow_ids":["head-flow"]})).await;
    let agent_ops = management(&subject, &live, &stamp()).await;
    assert_eq!(
        list["structuredContent"],
        response(
            &agent_ops,
            json!({"method":"flow.list","params":{"flow_ids":["head-flow"]}})
        )
        .await["result"]
    );
    let text = list["content"][0]["text"].as_str().unwrap();
    assert_eq!(
        text,
        "head-flow: enabled; approved version 1; last run none"
    );
    let mut template = common::events_manifest("watch");
    template["sinks"][0]["agent"] = json!("$self");
    template["params"] = json!({"note":{"type":"string","max_bytes":100}});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    let mut operator = stamp();
    operator.scope = None;
    operator.principal = "reserved:callosum".into();
    let operator = management(&subject, &live, &operator).await;
    let mut cards = Vec::new();
    for version in [1, 2] {
        template["version"] = json!(version);
        if version > 1 {
            template["changes"] =
                json!("Exercises explicit selection of the newer template version.");
        }
        let registered = response(&operator, json!({"method":"package.register","params":{"script":"return 1;","manifest":template.to_string()}})).await;
        let card = registered["result"]["card_id"].as_str().unwrap();
        cards.push(card.to_owned());
    }
    assert!(
        live.core
            .consent
            .decide(&cards[0], CardDecision::Approve, "operator")
    );
    let instantiated = call(
        &route,
        json!({"action":"instantiate","template":"watch","params":{"note":"a"},"expires_in":"1h"}),
    )
    .await;
    assert_eq!(
        instantiated["structuredContent"]["version"], 1,
        "registered v2 has not been approved"
    );
    let id = instantiated["structuredContent"]["flow_id"]
        .as_str()
        .unwrap();
    let ended = call(&route, json!({"action":"end","flow_id":id})).await;
    assert_eq!(ended["structuredContent"]["flow_id"], id);
    assert_eq!(
        ended["content"][0]["text"],
        format!("Instance {id}: ended.")
    );
    assert!(
        live.core
            .consent
            .decide(&cards[1], CardDecision::Approve, "operator")
    );
    let explicit = call(&route, json!({"action":"instantiate","template":"watch","version":2,"params":{"note":"b"},"expires_in":"1h"})).await;
    assert_eq!(explicit["structuredContent"]["version"], 2);
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flow_list_hides_ended_remind_at_instances() {
    let root = common::scratch("flow-list-ended");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, &stamp()).await;
    files(&live);
    let installed = call(&route, install()).await;
    assert!(live.core.consent.decide(
        installed["structuredContent"]["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));

    let mut operator = stamp();
    operator.scope = None;
    operator.principal = "reserved:callosum".into();
    let operator = management(&subject, &live, &operator).await;
    let mut template = common::events_manifest("remind-at");
    template["sinks"][0]["agent"] = json!("$self");
    template["trigger"] = json!({"schedule":{"at":"$params.at","missed":"once"}});
    template["params"] = json!({"note":{"type":"string","max_bytes":4096},"at":{"type":"timestamp","max_ahead":"365d"}});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"1d","fire_is_due":true});
    template["display"] = json!({"name":["Remind at {at}"]});
    let registered = response(&operator, json!({"method":"package.register","params":{"script":"return 1;","manifest":template.to_string()}})).await;
    assert!(live.core.consent.decide(
        registered["result"]["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
    let at = jiff::Timestamp::from_millisecond(common::T0 + 3_600_000)
        .unwrap()
        .to_string();
    let args = |note| json!({"action":"instantiate","template":"remind-at","params":{"note":note,"at":at},"expires_in":"1d"});
    let ended = call(&route, args("older reminder")).await;
    let mut short = args("pending reminder");
    short["expires_in"] = json!("1h");
    let pending = call(&route, short).await;
    for (reply, adjusted) in [(&ended, false), (&pending, true)] {
        assert_eq!(
            reply["structuredContent"]["expires_at"],
            common::T0 + 86_400_000
        );
        let text = reply["content"][0]["text"].as_str().unwrap();
        assert_eq!(text.contains("longer than requested"), adjusted, "{text}");
    }
    let ended_id = ended["structuredContent"]["flow_id"].as_str().unwrap();
    let pending_id = pending["structuredContent"]["flow_id"].as_str().unwrap();
    let before = call(&route, json!({"action":"list"})).await;
    // Every unfiltered list ends with the templates and what they take.
    let templates = "\nTemplates you can instantiate, with their params:\n\
                     - remind-at: at (";
    let flows = |list: &Value| {
        let text = list["content"][0]["text"].as_str().unwrap();
        let (flows, template) = text.split_once(templates).expect(text);
        assert!(
            template.contains("), note (text, up to 4096 bytes"),
            "{text}"
        );
        assert_eq!(template.lines().count(), 1, "{text}");
        flows.to_owned()
    };
    let before_text = flows(&before);
    assert_eq!(before_text.lines().count(), 3);
    let filtered = call(&route, json!({"action":"list","flow_ids":[pending_id]})).await;
    let filtered = filtered["content"][0]["text"].as_str().unwrap();
    assert_eq!(filtered.lines().count(), 1, "{filtered}");
    assert!(!before_text.contains("not shown"));

    let end_reply = call(&route, json!({"action":"end","flow_id":ended_id})).await;
    assert_eq!(end_reply["structuredContent"]["ended"], true);
    let list = call(&route, json!({"action":"list"})).await;
    assert_eq!(
        flows(&list),
        format!(
            "head-flow: enabled; approved version 1; last run none\n\
             {pending_id}: enabled; approved version 1; Remind at 2026-05-01 01:00Z with params {{\"at\":\"{at}\",\"note\":\"pending reminder\"}}; last run none\n\
             1 ended template instances not shown."
        )
    );
    let agent_ops = management(&subject, &live, &stamp()).await;
    let management = response(&agent_ops, json!({"method":"flow.list","params":{}})).await;
    let over = |reply: &Value| -> Vec<(String, Value)> {
        reply["flows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["flow_id"].as_str().unwrap().to_owned(),
                    row["over"].clone(),
                )
            })
            .collect()
    };
    let running = [
        ("head-flow".to_owned(), Value::Null),
        (pending_id.to_owned(), Value::Null),
    ];
    assert_eq!(over(&list["structuredContent"]), running);
    let all = over(&management["result"]);
    assert_eq!(all.len(), 3);
    assert!(all.contains(&(ended_id.to_owned(), json!("ended"))));
    let by_id = call(&route, json!({"action":"list","flow_ids":[ended_id]})).await;
    assert_eq!(
        over(&by_id["structuredContent"]),
        [(ended_id.to_owned(), json!("ended"))]
    );
    let by_id = by_id["content"][0]["text"].as_str().unwrap();
    assert!(
        by_id.starts_with(&format!("{ended_id}: over (ended);")),
        "{by_id}"
    );

    call(&route, json!({"action":"disable","flow_id":pending_id})).await;
    let uninstalled = response(
        &operator,
        json!({"method":"flow.uninstall","params":{"flow_id":"head-flow"}}),
    )
    .await;
    assert_eq!(uninstalled["result"]["removed"], true);
    let list = call(&route, json!({"action":"list"})).await;
    assert_eq!(
        flows(&list),
        format!(
            "{pending_id}: disabled; approved version 1; Remind at 2026-05-01 01:00Z with params {{\"at\":\"{at}\",\"note\":\"pending reminder\"}}; last run none\n\
             1 ended template instances not shown."
        )
    );

    let revoked = call(&route, args("revoked reminder")).await;
    let revoked_id = revoked["structuredContent"]["flow_id"].as_str().unwrap();
    {
        let mut store = basal_core::sqlite::open(root.join("basal.db")).unwrap();
        let tx = store.transaction().unwrap();
        assert!(
            basal_core::install::revoke(&tx, revoked_id, 1, "revoked for test", common::T0)
                .unwrap()
        );
        tx.commit().unwrap();
    }
    let list = call(&route, json!({"action":"list"})).await;
    let text = flows(&list);
    assert!(text.starts_with(pending_id));
    assert!(!text.contains(revoked_id));
    assert!(text.ends_with("2 ended template instances not shown."));

    live.core
        .clock
        .set(pending["structuredContent"]["expires_at"].as_i64().unwrap());
    let list = call(&route, json!({"action":"list"})).await;
    assert_eq!(flows(&list), "3 ended template instances not shown.");
    assert_eq!(list["structuredContent"]["flows"], json!([]));
    let management = response(&agent_ops, json!({"method":"flow.list","params":{}})).await;
    let mut all = over(&management["result"]);
    all.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = vec![
        ("head-flow".to_owned(), json!("removed")),
        (ended_id.to_owned(), json!("ended")),
        (pending_id.to_owned(), json!("expired")),
        (revoked_id.to_owned(), json!("revoked")),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(all, expected);

    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn instantiate_without_version_refuses_when_no_local_approval_exists() {
    let root = common::scratch("flow-version");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, &stamp()).await;
    let args = json!({"action":"instantiate","template":"unknown","params":{},"expires_in":"1h"});
    let unknown = refusal(&route, args.clone()).await;
    assert_eq!(unknown.code, "version_not_approved");
    assert!(
        unknown
            .message
            .contains("\"unknown\" isn't installed on this computer."),
        "{}",
        unknown.message
    );
    let mut catalog = args.clone();
    catalog["template"] = json!("cortexkit--flow-watch-file");
    let missing = refusal(&route, catalog).await;
    assert_eq!(missing.code, "version_not_approved");
    assert!(
        missing
            .message
            .contains("it's the package @cortexkit/flow-watch-file,"),
        "{}",
        missing.message
    );
    let mut operator = stamp();
    operator.scope = None;
    operator.principal = "reserved:callosum".into();
    let operator = management(&subject, &live, &operator).await;
    let mut template = common::events_manifest("known-unapproved");
    template["sinks"][0]["agent"] = json!("$self");
    template["params"] = json!({});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
    let registered = response(&operator, json!({"method":"package.register","params":{"script":"return 1;","manifest":template.to_string()}})).await;
    assert_eq!(registered["result"]["outcome"], "card_raised");
    let mut known = args;
    known["template"] = json!("known-unapproved");
    let unapproved = refusal(&route, known).await;
    assert_eq!(unapproved.code, "version_not_approved");
    assert!(
        unapproved.message.contains("is approved on this computer"),
        "{}",
        unapproved.message
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}
