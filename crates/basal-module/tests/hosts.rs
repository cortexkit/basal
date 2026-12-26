//! Wire fixtures verify request and reply formats without connecting to a daemon.
#[path = "hosts/board_sink.rs"]
mod board_sink;
mod common;
#[path = "hosts/digest_withdraw.rs"]
mod digest_withdraw;
#[path = "hosts/dry_run_capabilities.rs"]
mod dry_run_capabilities;
#[path = "hosts/flow_scope_refusal.rs"]
mod flow_scope_refusal;
#[path = "hosts/flow_sink_identity.rs"]
mod flow_sink_identity;
#[path = "hosts/notice.rs"]
mod notice;
#[path = "hosts/plugin_flow_reads.rs"]
mod plugin_flow_reads;
#[path = "hosts/room_post.rs"]
mod room_post;
#[path = "hosts/wait_resolve.rs"]
mod wait_resolve;
mod wire;
use std::sync::{Arc, Mutex};

use basal_core::{NoHooks, RunState};
use basal_host::core_consent::CoreConsent;
use basal_host::core_host::{
    CoreHost, FlowIdentity, IntentContext, facts_intent, intent, validate_reply,
};
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{WireError, map_error, tool_body};
use basal_host::{CallRequest, Consent, DecisionEvent, DecisionSink, Dispatched, Host, SinkError};
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use basal_proto::{CallKind, JsonText, Primitive, Settlement};
use serde_json::{Value, json};
use wire::Fake;

fn call(p: Primitive, args: Value) -> CallRequest {
    CallRequest {
        flow_version: None,
        flow_id: "flow".into(),
        run_id: "run".into(),
        position: 7,
        kind: CallKind::Primitive(p),
        args: JsonText::new(args.to_string()).unwrap(),
        idempotency_key: "key-7".into(),
        attempt: 1,
    }
}

fn set_core_digest_replace_key_capability(fake: &Fake, supported: bool) {
    set_core_capability(
        fake,
        basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1,
        supported,
    );
}

fn set_core_capability(fake: &Fake, capability: &str, supported: bool) {
    let mut catalog = fake.catalog.lock().unwrap();
    let modules = catalog["modules"].as_array_mut().unwrap();
    let core = modules
        .iter_mut()
        .find(|module| module["module_id"] == "prefrontal");
    if let Some(core) = core {
        let capabilities = core["capabilities"]["provides"]
            .as_array_mut()
            .expect("core provides is an array");
        capabilities.retain(|provided| provided != capability);
        if supported {
            capabilities.push(json!(capability));
        }
    } else {
        modules.push(json!({
            "module_id": "prefrontal",
            "roles": [],
            "capabilities": {"provides": if supported {
                vec![capability]
            } else {
                Vec::new()
            }}
        }));
    }
}

#[test]
fn core_requests_match_c3_c4_field_for_field() {
    let f = Fake::new();
    let host = CoreHost::new(f.clone());
    let digest = intent(
        Primitive::SinkDigest,
        &json!({"agent":"SYNAPSE","action":"piggyback","item":{"title":"New inference post","body":"Plain text body.","data":{"posts":2},"links":[{"kind":"url","url":"https://x.com/someone/status/1"},{"kind":"work","id":"wi_0123"}]}}),
        IntentContext {
            identity: fixture_identity("synapse-xcom-inference-news", 3),
            run_id: "run_01JB4M5N6P7Q8R9S",
            position: 7,
            due_at: 1790000000000,
            created_at: 1790000000000,
        },
    );
    let expected = json!({"flow_id":"synapse-xcom-inference-news","flow_version":3,"flow_install_id":"install-fixture","code_hash":"ab".repeat(32),"agent_id":"ag_synapse","run_id":"run_01JB4M5N6P7Q8R9S","call_position":7,"agent":"SYNAPSE","action":"piggyback","due_at":1790000000000i64,"created_at":1790000000000i64,"item":{"title":"New inference post","body":"Plain text body.","data":{"posts":2},"links":[{"kind":"url","url":"https://x.com/someone/status/1"},{"kind":"work","id":"wi_0123"}]},"claim":null});
    host.dispatch(&call(Primitive::SinkDigest, digest)).unwrap();
    assert_eq!(
        f.calls("sink.digest")[0],
        json!({"method":"sink.digest","params":expected})
    );
    let status = intent(
        Primitive::SinkStatus,
        &json!({"agent":"SYNAPSE","value":"x.com: 2 new"}),
        IntentContext {
            identity: fixture_identity("synapse-xcom-inference-news", 3),
            run_id: "run",
            position: 7,
            due_at: 0,
            created_at: 1790000000000,
        },
    );
    host.dispatch(&call(Primitive::SinkStatus, status)).unwrap();
    assert_eq!(
        f.calls("sink.status")[0]["params"],
        json!({"flow_id":"synapse-xcom-inference-news","flow_version":3,"flow_install_id":"install-fixture","code_hash":"ab".repeat(32),"agent_id":"ag_synapse","agent":"SYNAPSE","text":"x.com: 2 new","ttl_ms":1800000,"revision":1790000000000i64})
    );
    let facts = facts_intent(
        &json!({"agent":"BASAL","options":{"fields":["identity","residence","activity","attention"],"include":[],"max_age_ms":null}}),
        "dark-wake-basal",
        1,
    );
    host.dispatch(&call(Primitive::Facts, facts)).unwrap();
    assert_eq!(
        f.calls("agent.facts")[0]["params"],
        json!({"flow_id":"dark-wake-basal","flow_version":1,"agent":"BASAL","fields":["identity","residence","activity","attention"],"include":[],"max_age_ms":null})
    );
}

fn fixture_identity(flow: &str, version: u32) -> FlowIdentity {
    FlowIdentity {
        flow_id: flow.into(),
        flow_version: version,
        flow_install_id: "install-fixture".into(),
        code_hash: "ab".repeat(32),
        agent_id: Some("ag_synapse".into()),
    }
}

fn approved_install_id(rt: &basal_core::Runtime) -> Value {
    json!(
        rt.store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT install_id FROM installs WHERE flow_id='host-flow' AND version=1",
                    [],
                    |row| row.get::<_, String>(0),
                )?)
            })
            .unwrap()
    )
}
#[test]
fn closed_sink_dispositions_and_unknown_facts_survive() {
    for d in ["stored", "claim_in_fallback", "episode_ended"] {
        let v = json!({"disposition":d,"fire_id":if d=="stored" {json!("wf_1")} else {Value::Null},"replayed":true,"future":42});
        assert_eq!(
            validate_reply(Primitive::SinkDigest, v.clone(), false).unwrap(),
            v
        );
    }
    for v in [
        json!({"disposition":"published","accepted_revision":1,"segment":"flow:f","scope":"session:s","replayed":false}),
        json!({"disposition":"no_live_session","accepted_revision":null,"segment":null,"scope":null,"replayed":true}),
    ] {
        assert_eq!(
            validate_reply(Primitive::SinkStatus, v.clone(), false).unwrap(),
            v
        );
    }
    for p in [Primitive::SinkDigest, Primitive::SinkStatus] {
        assert!(matches!(
            validate_reply(
                p,
                json!({"disposition":"new_value","fire_id":"wf_1","replayed":false,"accepted_revision":1,"segment":"flow:f","scope":"session:s"}),
                false,
            ),
            Err(WireError::Unreadable(_))
        ));
        assert!(validate_reply(p, json!({}), false).is_err());
    }
    assert!(validate_reply(Primitive::SinkStatus,json!({"disposition":"published","accepted_revision":null,"segment":"flow:f","scope":null}), false).is_err());
    let f = Fake::new();
    let host = CoreHost::new(f);
    let Dispatched::Completed(outcome) = host.dispatch(&call(Primitive::Facts, json!({}))).unwrap()
    else {
        panic!("completed")
    };
    let value: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
    assert_eq!(value["activity"]["state"]["status"], "unknown");
    assert!(value["activity"]["state"]["value"].is_null());
}
#[test]
fn every_core_refusal_retains_its_code() {
    let f = Fake::new();
    let host = CoreHost::new(f.clone());
    for (p, codes) in [
        (
            Primitive::SinkDigest,
            vec![
                "sink_principal_refused",
                "sink_flow_not_installed",
                "sink_instance_expired",
                "sink_target_not_granted",
                "sink_action_over_cap",
                "sink_item_invalid",
                "sink_input_conflict",
                "sink_claim_unsupported",
            ],
        ),
        (
            Primitive::SinkStatus,
            vec![
                "sink_principal_refused",
                "sink_flow_not_installed",
                "sink_status_target_not_granted",
                "sink_item_invalid",
                "sink_input_conflict",
            ],
        ),
        (Primitive::Facts, vec!["facts_target_not_granted"]),
    ] {
        let op = match p {
            Primitive::SinkDigest => "sink.digest",
            Primitive::SinkStatus => "sink.status",
            _ => "agent.facts",
        };
        for code in codes {
            f.enqueue(
                op,
                vec![Err(WireError::Refused {
                    code: code.into(),
                    message: "refused".into(),
                })],
            );
            let Dispatched::Completed(r) = host.dispatch(&call(p, json!({}))).unwrap() else {
                panic!("completed")
            };
            assert_eq!(r.settlement, Settlement::Rejected);
            let v: Value = serde_json::from_str(r.value.as_str()).unwrap();
            assert_eq!(v["code"], code);
        }
    }
}
#[test]
fn transport_certainty_and_tool_key_are_explicit() {
    use subc_client_rs::consumer::CallError;
    assert!(matches!(
        map_error(CallError::NotSent(Box::new(std::io::Error::other(
            "never wrote"
        )))),
        WireError::NeverSent(_)
    ));
    assert!(matches!(
        map_error(CallError::OutcomeUnknown(Box::new(std::io::Error::other(
            "lost reply"
        )))),
        WireError::Unknown(_)
    ));
    let e = serde_json::from_value(json!({"code":"provider_denied","message":"no"})).unwrap();
    assert_eq!(
        map_error(CallError::Module(e)),
        WireError::Refused {
            code: "provider_denied".into(),
            message: "no".into()
        }
    );
    assert_eq!(
        tool_body("send", json!({"n":1}), "key-7").unwrap(),
        json!({"name":"send","arguments":{"n":1},"call_key":"key-7"})
    );
}
fn manifest() -> Value {
    json!({"id":"host-flow","version":1,"explanation":"Reads facts and reports to Synapse for a test.","purpose":"Report facts to Synapse","trigger":{"schedule":{"interval":"1h"}},"sinks":[{"agent":"SYNAPSE","digest_max":"piggyback"}],"status":["SYNAPSE"],"facts":{"targets":["SYNAPSE"],"text":false},"ops":[{"module":"mock","op":"echo"},{"module":"mock","op":"post"},{"module":"mock","op":"send"}]})
}
fn hosts(f: Arc<Fake>, consent: Arc<CoreConsent>) -> Hosts {
    f.list_consent_provider();
    let cat = Arc::new(SubcCatalog::new(f.clone()));
    Hosts {
        transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(f.clone(), cat.clone())),
            Arc::new(CoreHost::new(f)),
        )),
        catalog: cat,
        consent,
        hooks: Arc::new(NoHooks),
    }
}
fn fixture(f: Arc<Fake>, consent: Arc<CoreConsent>, tag: &str) -> common::Fixture {
    fixture_with_options(f, consent, tag, common::Options::default())
}

#[test]
fn overview_shares_registry_pages_for_copy_names_and_legacy_audiences() {
    let fake = Fake::new();
    let f = fixture(
        fake.clone(),
        Arc::new(CoreConsent::new(fake.clone())),
        "overview-directory",
    );
    let expires_at = f.clock.now_ms() + 60_000;
    f.module.rt.store().write(|tx| {
        let package = "overview-copy";
        let mut copy = manifest();
        copy["id"] = json!(package);
        copy["display"] = json!({"name":["Copy for {agent}"]});
        copy["sinks"] = json!([{"agent":"watch-target","digest_max":"piggyback"}]);
        tx.execute("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at) VALUES (?1,1,zeroblob(32),?2,'return 1;',1)", rusqlite::params![package, copy.to_string()])?;
        tx.execute("INSERT INTO package_approvals(package,version,code_hash,state,install_id) VALUES (?1,1,zeroblob(32),'approved','overview-approval')", [package])?;
        for (flow, owner) in [("copy-a", "agent_a"), ("copy-b", "agent_b")] {
            tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at,package) VALUES (?1,?2,'enabled',1,1,?3)", rusqlite::params![flow, owner, package])?;
            tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES (?1,'{}','[]',?2)", rusqlite::params![flow, expires_at])?;
        }
        Ok(())
    }).unwrap();
    let previous_calls = fake.calls("agent.list").len();
    fake.enqueue("agent.list", vec![
        Ok(json!({"agents":[{"agent_id":"agent_a","name":"Alpha"}],"next_cursor":"next-agents"})),
        Ok(json!({"agents":[{"agent_id":"agent_b","name":"Beta"},{"agent_id":"agent_watch","name":"watch-target"}]})),
    ]);
    let answer = f
        .module
        .handle(
            &Caller::Operator,
            "flow.overview",
            json!({"agent_id":"agent_watch"}),
        )
        .unwrap();
    let names = answer["flows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|flow| flow["name"]["text"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["Copy for Alpha", "Copy for Beta"]);
    assert_eq!(
        &fake.calls("agent.list")[previous_calls..],
        &[
            json!({"method":"agent.list","params":{}}),
            json!({"method":"agent.list","params":{"cursor":"next-agents"}}),
        ]
    );
}

fn worker_fixture(f: Arc<Fake>, consent: Arc<CoreConsent>, tag: &str) -> common::Fixture {
    fixture_with_options(f, consent, tag, common::Options::with_worker())
}
fn fixture_with_options(
    f: Arc<Fake>,
    consent: Arc<CoreConsent>,
    tag: &str,
    options: common::Options,
) -> common::Fixture {
    common::fixture(
        tag,
        common::Options {
            hosts: Some(hosts(f, consent)),
            ..options
        },
    )
}
fn approve(f: &Fake, module: &basal_module::module::Module) {
    use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};

    let request = f.install_requests().remove(0);
    let flow = request["flow_install"]["flow_id"].as_str().unwrap();
    let version = request["flow_install"]["version"]
        .as_u64()
        .unwrap()
        .try_into()
        .unwrap();
    let record = f.settle_install(flow, version, Some("approve"));
    assert!(
        module
            .rt
            .answer_install_on(
                &cingulate(),
                &InstallAnswer {
                    kind: InstallKind::Flow,
                    elicitation_id: record["elicitation_id"].as_str().unwrap().into(),
                    dedup_key: Some(record["dedup_key"].as_str().unwrap().into()),
                    subject: flow.into(),
                    version,
                    code_hash: record["flow_install"]["code_hash"].as_str().unwrap().into(),
                    binding: record["binding"].clone(),
                    attempt: record["binding"]["attempt"]
                        .as_u64()
                        .unwrap()
                        .try_into()
                        .unwrap(),
                    choice: InstallChoice::Approved,
                    presence_verified: false,
                }
            )
            .unwrap()
    );
    module.engine.pass().unwrap();
}
#[test]
fn catalog_install_refuses_missing_ops_and_events_and_marks_mutations() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    // Acknowledgement must not substitute for the event's published declaration.
    let capabilities = Arc::new(basal_host::subc_catalog::DaemonCapabilities::default());
    capabilities.observe_hello_ack(
        &serde_json::from_value(json!({
            "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
            "subc_ops": [],
            "subc_capabilities": [subc_protocol::manifest::CAP_CATALOG_EVENTS_V1],
            "storage": null,
            "machine_id": null,
        }))
        .unwrap(),
    );
    let mut configured_hosts = hosts(fake.clone(), consent);
    configured_hosts.catalog =
        Arc::new(SubcCatalog::new(fake.clone()).with_daemon_capabilities(capabilities));
    let f = common::fixture(
        "catalog-real",
        common::Options {
            hosts: Some(configured_hosts),
            ..common::Options::default()
        },
    );
    let mut m = manifest();
    m["ops"] = json!([{"module":"mock","op":"absent"}]);
    let err = f
        .module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":"return 1;","manifest":m.to_string()}),
        )
        .unwrap_err();
    assert!(err.message.contains("absent"), "{err:?}");
    m = manifest();
    m["trigger"] = json!({"events":[{"module":"mock","name":"changed","version":1}]});
    let err = f
        .module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":"return 1;","manifest":m.to_string()}),
        )
        .unwrap_err();
    assert_eq!(err.code, "event_not_declared");
    assert!(err.message.contains("published declaration"), "{err:?}");
    let cat = SubcCatalog::new(fake.clone());
    use basal_host::{Catalog, OpKind};
    assert_eq!(cat.op("mock", "post").unwrap().kind, Some(OpKind::Mutate));
    assert_eq!(cat.op("mock", "read").unwrap().kind, Some(OpKind::Query));
    assert!(!cat.op("mock", "shell").unwrap().shell_capable);
    assert!(cat.agent_known("ag_synapse").unwrap());
    assert!(cat.agent_known("SYNAPSE").unwrap());
    assert!(!cat.agent_known("unknown").unwrap());
    common::install(
        &f,
        &agent_on_scope("ag_synapse", "scope-live"),
        "return 1;",
        &manifest(),
    );
    let cards = f.module.rt.cards("host-flow").unwrap();
    let fields: Value = serde_json::from_str(&cards[0].card).unwrap();
    assert_eq!(fields["ops"][1]["kind"], "mutate");
}

#[test]
fn shared_wire_fake_serves_current_tool_provider_metadata() {
    let fake = Fake::new();
    let answer = basal_host::subc_catalog::read_tool_catalog(fake.as_ref(), "mock").unwrap();
    let tools = answer
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(tools, ["send", "read", "shell"]);
    assert_eq!(fake.calls("role.describe").len(), 1);
    assert_eq!(fake.calls("tool.catalog").len(), 1);
}

#[test]
fn unreadable_tool_provider_metadata_refuses_install_and_names_provider() {
    for (op, response) in [
        (
            "role.describe",
            Err(WireError::TimedOut("provider offline".into())),
        ),
        ("role.describe", Ok(json!({}))),
        (
            "tool.catalog",
            Err(WireError::Unreadable("bad provider reply".into())),
        ),
        ("tool.catalog", Ok(json!({}))),
    ] {
        let fake = Fake::new();
        fake.enqueue(op, vec![response]);
        let f = fixture(
            fake.clone(),
            Arc::new(CoreConsent::new(fake.clone())),
            "unreadable-tool-metadata",
        );
        let error = f
            .module
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":"return 1;","manifest":manifest().to_string()}),
            )
            .unwrap_err();
        assert_eq!(error.code, "tool_contract_unreadable");
        assert!(error.message.contains("mock.send"), "{error}");
        assert!(f.module.rt.flow("host-flow").unwrap().is_none());
        assert!(fake.install_requests().is_empty());
    }
}
/// The caller basal decides for a route under core's owner-authorized
/// session scope `scope_ref`, naming `agent`, as the daemon stamps it.
fn agent_on_scope(agent: &str, scope_ref: &str) -> Caller {
    use subc_protocol::Principal;
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: basal_module::caller::CORE_MODULE.into(),
        },
        scope_ref,
        1,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
    .with_owner_authorized(true);
    basal_module::caller::from_route(Some(&Principal::Direct), Some(&stamp))
}

#[test]
fn install_card_is_byte_exact_and_scope_comes_from_the_route_stamp() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = fixture(fake.clone(), consent, "card-real");
    let script = "return 1;\n";
    let m = format!("  {}\n", manifest());
    let stamped = "5e1f0c3a9b7d4e2f8a6c1b3d5f7e9a0c";
    let caller = agent_on_scope("ag_synapse", stamped);
    f.module
        .handle(
            &caller,
            "flow.install",
            json!({"script":script,"manifest":m}),
        )
        .unwrap();
    let sent = fake.install_requests().remove(0);
    let hash = basal_module::card::code_hash_hex(&basal_core::ids::code_hash(script, &m));
    assert_eq!(sent["args_digest"], hash);
    assert_eq!(sent["flow_install"]["code_hash"], hash);
    assert_eq!(sent["flow_install"]["manifest_json"], m);
    assert_eq!(sent["flow_install"]["script"], script);
    // The author is the scope ref and agent id the daemon stamped, not a session supplied by the installer.
    assert_eq!(
        sent["flow_install"]["author"],
        json!({ "scope": stamped, "agent_id": "ag_synapse" })
    );
    assert!(sent.get("session_ref").is_none(), "{sent:#}");
    assert!(
        sent["facts"]
            .as_array()
            .unwrap()
            .contains(&json!({"label":"Code hash","value":hash}))
    );
    assert_eq!(
        sent["dedup_key"],
        format!("flow_install:host-flow:1:1:{hash}")
    );
    assert_eq!(
        sent["binding"],
        json!({"flow_id":"host-flow","version":1,"code_hash":hash,"attempt":1})
    );
    assert_eq!(
        sent["options"],
        json!([{"id":"approve","label":"Approve","effect":"grant"},{"id":"decline","label":"Decline","effect":"decline"}])
    );
    for key in [
        "purpose",
        "trigger",
        "ops",
        "caps",
        "sinks",
        "status_targets",
        "facts",
    ] {
        assert!(sent["flow_install"].get(key).is_none(), "{key}");
    }
    let mut m = manifest();
    m["id"] = json!("operator-flow");
    common::install(&f, &Caller::Operator, script, &m);
    let operator = fake.install_requests().remove(1);
    assert!(operator.get("session_ref").is_none());
    assert_eq!(operator["flow_install"]["author"], json!({"operator":true}));
    assert!(operator["flow_install"].get("token_usage").is_none());
}

#[test]
fn board_read_install_request_preserves_manifest_bytes_and_hash() {
    let fake = Fake::new();
    fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "module_id":"prefrontal", "roles":[{"role":"management_surface",
                "operations":[{"name":"board.read","kind":"query"},{"name":"work.unsettled","kind":"query"}],
                "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}],
            "control_ops":[]
        }));
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = fixture(fake.clone(), consent, "board-read-bytes");
    let script = "return 1;\n";
    let manifest = include_str!("../../../flows/board-hygiene/manifest.json")
        .replace("prefrontal-core", "prefrontal");
    let manifest = manifest.as_str();
    // The shipped manifest's change summary requires an earlier stored version.
    let mut previous: Value = serde_json::from_str(manifest).unwrap();
    previous["version"] = json!(19);
    previous.as_object_mut().unwrap().remove("changes");
    basal_core::test_support::seed_stored_version(
        &f.module.rt,
        script,
        &previous.to_string(),
        false,
    )
    .unwrap();
    let reply = f
        .module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({
                "script":script,"manifest":manifest
            }),
        )
        .unwrap();
    assert_eq!(reply["state"], "pending");
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 1);
    let install = &calls[0]["flow_install"];
    assert_eq!(install["manifest_json"], manifest);
    let parsed: Value = serde_json::from_str(install["manifest_json"].as_str().unwrap()).unwrap();
    assert_eq!(parsed["board_read"], json!(["$audience"]));
    let expected = basal_core::ids::hex(&basal_core::ids::code_hash(script, manifest));
    assert_eq!(install["code_hash"], expected);
    assert_eq!(reply["code_hash"], expected);
    let without = manifest.replace("  \"board_read\": [\"$audience\"],\n", "");
    assert_ne!(without, manifest);
    assert_ne!(
        expected,
        basal_core::ids::hex(&basal_core::ids::code_hash(script, &without))
    );
}

#[test]
fn install_request_carries_dry_run_text_only_when_cingulate_lists_the_capability() {
    use basal_core::card_render::CARD_TEXT;

    let script = "return 1;\n";
    let capture = |card_text| {
        let fake = Fake::new().with_consent_provider();
        // Prefrontal's capability cannot opt a Cingulate request in.
        set_core_capability(&fake, CARD_TEXT, true);
        if card_text {
            let mut catalog = fake.catalog.lock().unwrap();
            let provider = catalog["modules"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|module| module["module_id"] == wire::CONSENT)
                .unwrap();
            provider["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!(CARD_TEXT));
        }
        let consent = Arc::new(CoreConsent::new(fake.clone()));
        let f = worker_fixture(fake.clone(), consent, "dry-run-text");
        common::install(&f, &Caller::Operator, script, &manifest());
        let fields: Value =
            serde_json::from_str(&f.module.rt.cards("host-flow").unwrap()[0].card).unwrap();
        assert!(fields["dry_run_text"]["summary"].is_string(), "{fields:#}");
        let mut sent = fake.install_requests().remove(0);
        assert_eq!(
            sent["flow_install"]["dry_run_summary"],
            fields["dry_run_summary"]
        );
        // Each capture runs in a new store and gets fresh run IDs. Compare
        // every other field across the captures.
        let runs = sent["flow_install"]["dry_run_summary"]["runs"]
            .as_array_mut()
            .unwrap();
        assert_eq!(runs.len(), 10);
        for run in runs {
            assert!(
                run.as_object_mut()
                    .unwrap()
                    .remove("run_id")
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .starts_with("run-")
            );
        }
        (sent, fields["dry_run_text"].clone())
    };
    let (without, _) = capture(false);
    let (mut with, expected_text) = capture(true);
    assert!(without.get("dry_run_text").is_none());
    assert!(without.get("source").is_none());
    let text = with
        .as_object_mut()
        .unwrap()
        .remove("dry_run_text")
        .expect("card text is advertised");
    assert_eq!(
        with.as_object_mut().unwrap().remove("source"),
        Some(json!({"language":"javascript","text":script}))
    );
    assert_eq!(text, expected_text);
    assert_eq!(
        text["summary"],
        "In the last 24 hours it would have run 24 times, every hour; the dry run tried the newest 10."
    );
    assert_eq!(text["would"], json!([]));
    assert_eq!(text["problems"], json!([]));
    assert_eq!(with, without);
    assert!(with["flow_install"]["dry_run_summary"]["runs"].is_array());
}

#[test]
fn card_author_is_scope_operator_or_local_and_nothing_else() {
    use basal_host::core_consent::request;
    use basal_host::{ConsentError, InstallCard};
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = fixture(fake.clone(), consent, "card-local");
    let script = "return 1;\n";

    // A local caller's card reaches Cingulate with no session and with
    // the local author form. Its flow must declare a digest sink.
    common::install(&f, &Caller::Local, script, &manifest());
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 1);
    let local = &calls[0];
    assert_eq!(local["flow_install"]["author"], json!({ "local": true }));
    assert!(local.get("session_ref").is_none(), "{local:#}");

    // Without a digest sink basal refuses it itself, before core sees it.
    let mut bare = manifest();
    bare["id"] = json!("bare-flow");
    bare["sinks"] = json!([]);
    let r = f.module.handle(
        &Caller::Local,
        "flow.install",
        json!({ "script": script, "manifest": bare.to_string() }),
    );
    assert_eq!(
        r.map_err(|e| e.code),
        Err("local_install_needs_digest_sink".to_owned())
    );
    assert_eq!(fake.install_requests().len(), 1, "nothing sent");

    // The consent host sends only the three author forms core accepts
    // (operator, scope, local), and never a session_ref, even when the
    // card's fields hold one. It refuses any other author form before
    // sending anything.
    let card = |author: Value| InstallCard {
        card_id: "card:f:v1:0123456789abcdef".into(),
        flow_id: "f".into(),
        version: 1,
        fields: json!({"purpose":"Purpose","wire_author":author,"session_ref":"ses-from-a-bind","code_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","code":{"script":"return 1;","manifest":"{\"id\":\"f\",\"version\":1}"},"placement":"machine:local","warnings":[],"dry_run_summary":{}}),
    };
    for author in [
        json!({ "local": true }),
        json!({ "operator": true }),
        json!({ "scope": "5e1f0c3a" }),
    ] {
        let sent = request(&card(author.clone())).unwrap();
        assert_eq!(sent["flow_install"]["author"], author);
        assert!(sent.get("session_ref").is_none(), "{sent:#}");
    }
    for author in [
        // Core no longer accepts an agent named directly by its id, which it
        // could only take on basal's word.
        json!({ "agent": "SYNAPSE" }),
        json!({ "scope": "" }),
        json!({ "scope": 7 }),
        json!({ "scope": "5e1f0c3a", "agent": "SYNAPSE" }),
        json!({ "local": false }),
        json!({ "local": "yes" }),
        json!({ "operator": false }),
        json!({ "operator": true, "local": true }),
        json!({ "unverified": true }),
        json!({}),
        json!("local"),
    ] {
        let r = request(&card(author.clone()));
        assert!(
            matches!(r, Err(ConsentError::Refused(_))),
            "{author}: {r:?}"
        );
    }
}

#[test]
fn cingulate_refusal_is_a_clear_install_error_and_retry_uses_the_new_author_scope() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = fixture(fake.clone(), consent, "card-scope-refused");
    let script = "return 1;\n";
    let install_as = |scope| {
        f.module.handle(
            &agent_on_scope("ag_synapse", scope),
            "flow.install",
            json!({ "script": script, "manifest": manifest().to_string() }),
        )
    };

    fake.enqueue(
        "consent.request",
        vec![Err(WireError::Refused {
            code: "elicitation_requester_refused".into(),
            message: "provider details".into(),
        })],
    );
    let error = install_as("scope-first").expect_err("refused");
    assert_eq!(error.code, "consent_refused");
    assert!(error.message.contains("elicitation_requester_refused"));
    assert!(!error.message.contains("provider details"));
    let cards = f.module.rt.cards("host-flow").unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].state, basal_core::cards::CardState::Refused);
    assert_eq!(
        f.module
            .rt
            .flow("host-flow")
            .unwrap()
            .unwrap()
            .approved_version,
        None
    );

    // A definitive refusal ends the attempt, but not the stored version.
    let reply = install_as("scope-live").expect("raised");
    assert_eq!(reply["state"], "pending");
    assert_eq!(reply["attempt"], 2);
    assert_eq!(reply["card_id"], cards[0].card_id);
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0]["flow_install"]["author"],
        json!({"scope":"scope-first","agent_id":"ag_synapse"})
    );
    assert_eq!(
        calls[1]["flow_install"]["author"],
        json!({"scope":"scope-live","agent_id":"ag_synapse"})
    );
    assert_ne!(calls[0]["dedup_key"], calls[1]["dedup_key"]);
    assert!(fake.calls("flow.install_request").is_empty());
}

#[derive(Default)]
struct Decisions {
    events: Mutex<Vec<DecisionEvent>>,
    answers: Mutex<Vec<basal_host::DecisionAnswer>>,
    fail: Mutex<bool>,
}
fn cingulate() -> basal_host::DecisionPath {
    basal_host::DecisionPath::Consent("cingulate".into())
}
impl DecisionSink for Decisions {
    fn decision_paths(&self) -> Result<Vec<basal_host::DecisionPath>, SinkError> {
        Ok(vec![cingulate()])
    }
    fn has_open_cards_on(&self, _: &basal_host::DecisionPath) -> Result<bool, SinkError> {
        Ok(true)
    }
    fn decide(&self, d: &DecisionEvent) -> Result<(), SinkError> {
        if *self.fail.lock().unwrap() {
            return Err(SinkError("disk cut".into()));
        }
        self.events.lock().unwrap().push(d.clone());
        Ok(())
    }
    fn answer_on(
        &self,
        path: &basal_host::DecisionPath,
        answer: &basal_host::DecisionAnswer,
    ) -> Result<(), SinkError> {
        assert_eq!(*path, cingulate());
        if *self.fail.lock().unwrap() {
            return Err(SinkError("disk cut".into()));
        }
        self.answers.lock().unwrap().push(answer.clone());
        Ok(())
    }
}
#[test]
fn decisions_ack_only_after_sink_commit_and_survive_restart() {
    let fake = Fake::new();
    let sink = Arc::new(Decisions::default());
    *sink.fail.lock().unwrap() = true;
    let record = json!({"elicitation_id":"el-decision","state":"answered","answered_choice_id":"reenable","flow_decision":{"decision":"reenable","flow_id":"f","version":1}});
    let page = json!({"records":[record],"cursor":9});
    fake.enqueue("consent.answers", vec![Ok(page.clone()), Ok(page)]);
    let consent = CoreConsent::new(fake.clone());
    consent.attach(sink.clone());
    assert!(consent.poll_once().is_err());
    assert!(fake.calls("consent.ack").is_empty());
    drop(consent);
    *sink.fail.lock().unwrap() = false;
    let restarted = CoreConsent::new(fake.clone());
    restarted.attach(sink.clone());
    restarted.poll_once().unwrap();
    assert_eq!(
        sink.answers.lock().unwrap()[0].choice.as_deref(),
        Some("reenable")
    );
    assert!(sink.events.lock().unwrap().is_empty());
    assert_eq!(
        fake.calls_to("cingulate", "consent.ack")[0]["params"],
        json!({"cursor":9})
    );
}
#[test]
fn routing_host_runs_install_decision_facts_ops_and_sinks_end_to_end() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "routing-e2e");
    common::install(
        &f,
        &agent_on_scope("ag_synapse", "scope-live"),
        "const a=await facts('SYNAPSE'); const b=await ops.call('mock','echo',{n:2}); await sink.digest('SYNAPSE',{title:'facts',body:'unknown'},'piggyback'); const s=await sink.status('SYNAPSE','ready'); return {state:a.activity.state.status,n:b.n,status:s.disposition};",
        &manifest(),
    );
    fake.settle_install("host-flow", 1, Some("approve"));
    consent.poll_once().unwrap();
    let run = common::admit(&f, "host-flow", "one");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    let v: Value = serde_json::from_str(done.result.as_ref().unwrap()).unwrap();
    assert_eq!(v, json!({"state":"unknown","n":2,"status":"published"}));
    assert_eq!(fake.calls("sink.digest").len(), 1);
    assert_eq!(fake.calls("sink.status").len(), 1);
}

/// The manifest and the script name the owner by its display name. After the
/// approval the owner is renamed, and another Fonso gets the old name.
#[test]
fn a_flow_reaches_its_renamed_owner_and_not_the_fonso_that_has_the_old_name_now() {
    let fake = Fake::new();
    fake.catalog.lock().unwrap()["modules"].as_array_mut().unwrap().push(json!({"module_id":"prefrontal","roles":[
        {"role":"management_surface","operations":[{"name":"board.read","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}
    ],"control_ops":[]}));
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "renamed-owner");
    let mut m = manifest();
    m["board"] = json!([{"agent":"SYNAPSE","title":"Work"}]);
    m["board_read"] = json!(["SYNAPSE"]);
    m["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
    common::install(
        &f,
        &agent_on_scope("ag_synapse", "scope-live"),
        "await facts('SYNAPSE');
         await sink.digest('SYNAPSE',{title:'x',body:'y'},'silent');
         await sink.status('SYNAPSE','ready');
         await sink.board.append('SYNAPSE','work');
         await ops.call('prefrontal','board.read',{});
         return await sink.digest('SOMEONE',{title:'x',body:'y'},'silent').catch(e => e.data.code);",
        &m,
    );
    fake.settle_install("host-flow", 1, Some("approve"));
    consent.poll_once().unwrap();
    let renamed = || {
        Ok(json!({"agents":[
            {"agent_id":"ag_other","name":"SYNAPSE"},
            {"agent_id":"ag_synapse","name":"RENAMED"},
        ]}))
    };
    fake.enqueue("agent.list", (0..50).map(|_| renamed()).collect());
    let run = common::admit(&f, "host-flow", "renamed");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    assert_eq!(done.result.as_deref(), Some("\"denied\""));
    for op in ["agent.facts", "sink.digest", "sink.status", "sink.board"] {
        let sent = fake.calls(op);
        assert_eq!(sent.len(), 1, "{op}");
        assert_eq!(sent[0]["params"]["agent"], "ag_synapse", "{op}");
    }
    let reads = fake.calls_to("prefrontal", "board.read");
    assert_eq!(reads.len(), 1);
    assert_eq!(
        reads[0]["params"]["audience"],
        json!({"agents":["ag_synapse"]})
    );
}

#[test]
fn stored_prefrontal_approval_dispatches_without_changing_manifest_bytes() {
    let fake = Fake::new();
    fake.catalog.lock().unwrap()["modules"].as_array_mut().unwrap().push(json!({"module_id":"prefrontal","roles":[
        {"role":"management_surface","operations":[{"name":"board.read","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}
    ],"control_ops":[]}));
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent, "core-rename");
    let manifest = json!({"id":"rename","version":1,"purpose":"Read boards",
        "trigger":{"schedule":{"interval":"1h"}},"board_read":["SYNAPSE"],
        "ops":[{"module":"prefrontal-core","op":"board.read"}]})
    .to_string();
    let script = "return await ops.call('prefrontal-core','board.read',{});";
    let hash =
        basal_core::test_support::seed_stored_version(&f.module.rt, script, &manifest, false)
            .unwrap();
    f.module.rt.store().write(|tx| {
        assert_eq!(tx.execute("UPDATE install_tool_policies SET module='prefrontal-core' WHERE flow_id='rename' AND op='board.read'", [])?, 1);
        Ok(())
    }).unwrap();
    fake.enqueue("board.read", vec![Ok(json!({"read":true}))]);
    let run = common::admit(&f, "rename", "after-cut");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    assert_eq!(done.manifest, manifest);
    assert_eq!(done.code_hash, hash);
    let reads = fake.calls_to("prefrontal", "board.read");
    assert_eq!(reads.len(), 1);
    assert_eq!(
        reads[0]["params"]["audience"],
        json!({"agents":["ag_synapse"]})
    );
    assert!(fake.calls_to("prefrontal-core", "board.read").is_empty());
    assert!(fake.calls("flow.install_request").is_empty());
    assert!(fake.calls("flow.install_status").is_empty());
    assert!(fake.install_requests().is_empty());
}

/// Core refuses flow reads for a few seconds after it starts. The run must wait
/// and read again instead of failing: a flow that runs once a day would
/// otherwise lose that day.
#[test]
fn a_core_read_refused_right_after_cores_start_is_read_again() {
    read_again_after_cores_start("board.read", "sink_store_failed");
    read_again_after_cores_start("board.reports_check_in", "unavailable");
}

fn read_again_after_cores_start(op: &str, code: &str) {
    let fake = Fake::new();
    let mut core = json!({"module_id":"prefrontal","roles":[
        {"role":"management_surface","operations":[{"name":op,"kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}
    ],"control_ops":[]});
    // Unlike board.read, the report op must be served from a flow scope.
    if op == "board.reports_check_in" {
        core["capabilities"] = json!({"provides":["flow-scopes/v1"]});
    }
    fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(core);
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent, &format!("core-read-retry-{code}"));
    let manifest = json!({"id":"reader","version":1,"purpose":"Read boards",
        "trigger":{"schedule":{"interval":"1h"}},"board_read":["SYNAPSE"],
        "ops":[{"module":"prefrontal","op":op}]})
    .to_string();
    basal_core::test_support::seed_stored_version(
        &f.module.rt,
        &format!("return await ops.call('prefrontal','{op}',{{}});"),
        &manifest,
        false,
    )
    .unwrap();
    fake.enqueue(
        op,
        vec![
            Err(WireError::RefusedDetails {
                code: code.into(),
                message: "revocations not loaded; nothing was written, retry".into(),
                detail: json!({"reason":"sink_revocations_unavailable"}),
            }),
            Ok(json!({"read":true})),
        ],
    );
    let run = common::admit(&f, "reader", "after-core-start");
    let rt = &f.module.rt;
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(fake.calls_to("prefrontal", op).len(), 1);
    assert_eq!(
        rt.calls(&run).unwrap()[0].dispatch,
        basal_core::DispatchState::Deferred
    );
    let deferred = rt.fixture_call_state(&run, 0).unwrap().deferred.unwrap();
    f.clock.set(deferred.retry_not_before);
    f.module.engine.run_until_idle(50).unwrap();
    let done = rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    assert_eq!(done.result.as_deref(), Some(r#"{"read":true}"#));
    let reads = fake.calls_to("prefrontal", op);
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[0]["params"], reads[1]["params"]);
}

/// While the daemon or a module restarts, the daemon refuses a call before it
/// reaches the module. The run waits and sends the same digest once more
/// instead of failing and losing it.
#[test]
fn a_digest_refused_during_a_restart_is_sent_again() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    let fake = Fake::new();
    let f = worker_fixture(
        fake.clone(),
        Arc::new(CoreConsent::new(fake.clone())),
        "digest-reload",
    );
    common::install(
        &f,
        &Caller::Operator,
        "const result = await sink.digest('SYNAPSE',{title:'x',body:'y'},'silent'); return result.fire_id;",
        &manifest(),
    );
    approve(&fake, &f.module);
    let reloading = || {
        Err(WireError::Typed(FlowRefusal::new(
            RefusalReason::ModuleReloading,
            "prefrontal",
            "sink.digest",
        )))
    };
    // More refusals than a lost connection is retried: a restart may take
    // longer than that.
    let mut replies: Vec<_> = (0..6).map(|_| reloading()).collect();
    replies.push(Ok(
        json!({"disposition":"stored","fire_id":"wf_1","replayed":false}),
    ));
    fake.enqueue("sink.digest", replies);
    let run = common::admit(&f, "host-flow", "digest-reload");
    let rt = &f.module.rt;
    for sends in 1..=6 {
        f.module.engine.run_until_idle(50).unwrap();
        assert_eq!(fake.calls("sink.digest").len(), sends);
        let deferred = rt.fixture_call_state(&run, 0).unwrap().deferred.unwrap();
        assert!(deferred.proven_unsent);
        f.clock.set(deferred.retry_not_before);
    }
    f.module.engine.run_until_idle(50).unwrap();
    let done = rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    assert_eq!(done.result.as_deref(), Some("\"wf_1\""));
    let sent = fake.calls("sink.digest");
    assert_eq!(sent.len(), 7);
    assert!(sent.iter().all(|call| call["params"] == sent[0]["params"]));
}

#[test]
fn digest_store_refusal_defers_twice_under_one_frozen_receipt() {
    let fake = Fake::new();
    let f = worker_fixture(
        fake.clone(),
        Arc::new(CoreConsent::new(fake.clone())),
        "digest-retry",
    );
    common::install(
        &f,
        &Caller::Operator,
        "const result = await sink.digest('SYNAPSE',{title:'x',body:'y'},'silent'); return result.fire_id;",
        &manifest(),
    );
    approve(&fake, &f.module);
    fake.enqueue(
        "sink.digest",
        vec![
            Err(WireError::RefusedDetails {
                code: "sink_store_failed".into(),
                message: "revocations not loaded; nothing was written".into(),
                detail: json!({"reason":"sink_revocations_unavailable"}),
            }),
            Err(WireError::Refused {
                code: "sink_store_failed".into(),
                message: "temporary".into(),
            }),
            Ok(json!({"disposition":"stored","fire_id":"wf_1","replayed":false})),
        ],
    );
    let run = common::admit(&f, "host-flow", "digest-retry");
    let rt = &f.module.rt;
    for sends in 1..=2 {
        f.module.engine.run_until_idle(50).unwrap();
        assert_eq!(fake.calls("sink.digest").len(), sends);
        let calls = rt.calls(&run).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].dispatch, basal_core::DispatchState::Deferred);
        let deferred = rt.fixture_call_state(&run, 0).unwrap().deferred.unwrap();
        assert!(deferred.proven_unsent);
        f.clock.set(deferred.retry_not_before);
    }
    f.module.engine.run_until_idle(50).unwrap();
    let done = rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.result.as_deref(), Some("\"wf_1\""));

    let call = rt.fixture_call_state(&run, 0).unwrap();
    let intent = call.intent.unwrap();
    assert!(intent.idempotency_key.is_some());
    assert_eq!(call.prior_intents.len(), 2);
    for prior in call.prior_intents {
        assert_eq!(prior.idempotency_key, intent.idempotency_key);
        assert_eq!(prior.frozen_request, intent.frozen_request);
    }
    let sent = fake.calls("sink.digest");
    assert_eq!(sent.len(), 3);
    let params: Value = serde_json::from_str(intent.frozen_request.as_str()).unwrap();
    assert_eq!(params["flow_id"], "host-flow");
    assert_eq!(params["run_id"], run);
    assert_eq!(params["call_position"], 0);
    for request in sent {
        assert_eq!(request["params"], params);
    }
}

#[test]
fn digest_replace_key_validation_refuses_invalid_values_unsent() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "replace-key-invalid");
    let malformed = json!([
        "",
        "x".repeat(201),
        "é".repeat(101),
        "line\nbreak",
        "delete\u{7f}",
        "control\u{0085}",
        null,
        4,
        false,
        {},
        []
    ]);
    let script = format!(
        "const keys={malformed}; const results=[]; for (const replace_key of keys) {{ try {{ await sink.digest('SYNAPSE',{{title:'x',body:'y'}},'silent',{{replace_key}}); results.push('sent'); }} catch (e) {{ results.push(e.data.code); }} }} return results;"
    );
    common::install(&f, &Caller::Operator, &script, &manifest());
    approve(&fake, &f.module);
    let run = common::admit(&f, "host-flow", "invalid-keys");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(
        serde_json::from_str::<Value>(done.result.as_ref().unwrap()).unwrap(),
        json!(vec![
            "invalid_arguments";
            malformed.as_array().unwrap().len()
        ])
    );
    assert!(fake.calls("sink.digest").is_empty());
    let calls = f.module.rt.calls(&run).unwrap();
    assert_eq!(calls.len(), malformed.as_array().unwrap().len());
    assert!(calls.iter().all(|call| call.request.is_none()));
}

#[test]
fn digest_replace_key_requires_core_catalog_capability() {
    let fake = Fake::new();
    set_core_digest_replace_key_capability(&fake, false);
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "replace-key-unsupported");
    common::install(
        &f,
        &Caller::Operator,
        "try { await sink.digest('SYNAPSE',{title:'x',body:'y'},'silent',{replace_key:'article:42'}); } catch (e) { return e.data.code; } return 'sent';",
        &manifest(),
    );
    approve(&fake, &f.module);
    let run = common::admit(&f, "host-flow", "unsupported-key");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(
        done.result.as_deref(),
        Some("\"digest_replace_key_unsupported\"")
    );
    assert!(fake.calls("sink.digest").is_empty());
    let calls = f.module.rt.calls(&run).unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].request.is_none());
}

#[test]
fn digest_replace_key_is_top_level_when_core_catalog_capability_is_present() {
    let fake = Fake::new();
    set_core_digest_replace_key_capability(&fake, true);
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "replace-key-supported");
    let replace_key = "é".repeat(100);
    let script = format!(
        "await sink.digest('SYNAPSE',{{title:'x',body:'y'}},'silent',{{replace_key:{}}}); return 1;",
        json!(replace_key)
    );
    common::install(&f, &Caller::Operator, &script, &manifest());
    approve(&fake, &f.module);
    let run = common::admit(&f, "host-flow", "supported-key");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    let sent = fake.calls("sink.digest");
    assert_eq!(sent.len(), 1);
    let expected = json!({
        "flow_id": "host-flow",
        "flow_version": 1,
        "flow_install_id": approved_install_id(&f.module.rt),
        "code_hash": fake.install_requests()[0]["flow_install"]["code_hash"],
        "run_id": run,
        "call_position": 0,
        "agent": "SYNAPSE",
        "action": "silent",
        "due_at": common::T0,
        "created_at": common::T0,
        "item": {"title":"x","body":"y"},
        "claim": null,
        "replace_key": replace_key
    });
    assert_eq!(sent[0]["params"], expected);
    assert_eq!(sent[0]["params"]["replace_key"], replace_key);
    assert!(sent[0]["params"]["item"].get("replace_key").is_none());
}

#[test]
fn digest_status_tag_and_claim_options_are_refused_before_send() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "removed-digest-options");
    let script = "const options=[{status_tag:'NI'},{claim:'episode'}]; const results=[]; for (const option of options) { try { await sink.digest('SYNAPSE',{title:'x',body:'y'},'silent',option); results.push('sent'); } catch (e) { results.push(e.data.code); } } return results;";
    common::install(&f, &Caller::Operator, script, &manifest());
    approve(&fake, &f.module);
    let run = common::admit(&f, "host-flow", "removed-options");
    f.module.engine.run_until_idle(50).unwrap();
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(
        serde_json::from_str::<Value>(done.result.as_ref().unwrap()).unwrap(),
        json!(["invalid_arguments", "invalid_arguments"])
    );
    assert!(fake.calls("sink.digest").is_empty());
    let calls = f.module.rt.calls(&run).unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call.request.is_none()));
}

#[test]
fn transport_failures_reach_journal_with_safe_retries_only() {
    for (op, failure, state, sends) in [
        (
            "post",
            WireError::Unknown("lost".into()),
            RunState::NeedsReconcile,
            1,
        ),
        (
            "post",
            WireError::NeverSent("not written".into()),
            RunState::Succeeded,
            2,
        ),
        (
            "send",
            WireError::Unknown("lost".into()),
            RunState::NeedsReconcile,
            1,
        ),
    ] {
        let fake = Fake::new();
        let consent = Arc::new(CoreConsent::new(fake.clone()));
        let f = worker_fixture(fake.clone(), consent.clone(), op);
        common::install(
            &f,
            &Caller::Operator,
            &format!("await ops.call('mock','{op}',{{n:1}});return 1;"),
            &manifest(),
        );
        approve(&fake, &f.module);
        fake.enqueue(op, vec![Err(failure)]);
        let run = common::admit(&f, "host-flow", "one");
        drive_transport_retries(&f, &run);
        assert_eq!(f.module.rt.run(&run).unwrap().state, state);
        assert_eq!(fake.calls(op).len(), sends);
        if op == "send" {
            assert_eq!(
                fake.calls(op)[0]["call_key"],
                f.module.rt.calls(&run).unwrap()[0].idempotency_key
            );
        }
    }
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent.clone(), "sink-retry");
    common::install(
        &f,
        &Caller::Operator,
        "try { await sink.digest('SYNAPSE',{title:'x',body:'y'},'piggyback'); await ops.call('mock','post',{}); } catch(e) { return e.data.code; } return 'wrong';",
        &manifest(),
    );
    approve(&fake, &f.module);
    fake.enqueue(
        "sink.digest",
        vec![Err(WireError::Unknown("reply cut".into()))],
    );
    fake.enqueue(
        "post",
        vec![Err(WireError::Refused {
            code: "provider_denied".into(),
            message: "no".into(),
        })],
    );
    let run = common::admit(&f, "host-flow", "one");
    drive_transport_retries(&f, &run);
    let done = f.module.rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.result.as_deref(), Some("\"provider_denied\""));
    let calls = fake.calls("sink.digest");
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].to_string().as_bytes(),
        calls[1].to_string().as_bytes()
    );
    assert_eq!(
        calls[0]["params"],
        serde_json::from_str::<Value>(
            f.module.rt.calls(&run).unwrap()[0]
                .request
                .as_ref()
                .unwrap()
                .as_str()
        )
        .unwrap()
    );
}

#[test]
fn journaled_sink_intent_is_byte_identical_after_a_cut() {
    use basal_core::{Clock, Config, Durability};
    use basal_module::{
        dryrun::DryRunConfig,
        engine::EngineConfig,
        module::{Module, ModuleConfig},
        pool::{PoolConfig, ProcessSpawner},
    };
    use basal_testkit::harness::{Point, Probe};
    for (op, script, pending_registry) in [
        (
            "sink.digest",
            "await sink.digest('SYNAPSE',{title:'x',body:'y'},'piggyback',{replace_key:'article:42'}); return 1;",
            false,
        ),
        (
            "sink.status",
            "await sink.status('SYNAPSE','ready'); return 1;",
            false,
        ),
        ("agent.facts", "await facts('SYNAPSE'); return 1;", false),
        (
            "sink.board",
            "await sink.board.append('SYNAPSE','work'); return 1;",
            false,
        ),
        (
            "sink.board",
            "await sink.board.append('SYNAPSE','work'); return 1;",
            true,
        ),
    ] {
        let dir = common::scratch("core-cut");
        let clock = Clock::manual(common::T0);
        let pool = PoolConfig::new(
            basal_testkit::channel::worker_binary(),
            basal_module::process::WorkerLaunch::Plain,
        );
        let config = ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: clock.clone(),
                install_gate: basal_core::InstallGate::Off,
                ..Default::default()
            },
            pool: pool.clone(),
            engine: EngineConfig::default(),
            dry_run: DryRunConfig::new(dir.join("dry")),
        };
        let fake = Fake::new();
        if op == "sink.digest" {
            set_core_digest_replace_key_capability(&fake, true);
        }
        let consent = Arc::new(CoreConsent::new(fake.clone()));
        let probe = Arc::new(if pending_registry {
            Probe::recording()
        } else {
            Probe::crash_at(Point::parse("DriverDispatched { position: 0 }#1").unwrap())
        });
        let mut dependencies = hosts(fake.clone(), consent.clone());
        dependencies.hooks = probe.clone();
        let module = {
            let module = Module::start(
                config.clone(),
                dependencies,
                Arc::new(ProcessSpawner::new(&pool)),
            )
            .unwrap();
            module
                .rt
                .retain_detail_for_test()
                .expect("replay inspection");
            module
        };
        let mut test_manifest = manifest();
        test_manifest["board"] = json!([{"agent":"SYNAPSE","title":"Work"}]);
        module
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":script,"manifest":test_manifest.to_string()}),
            )
            .unwrap();
        approve(&fake, &module);
        let run = module
            .rt
            .admit_trigger(
                "host-flow",
                "cut",
                JsonText::new(json!({"kind":"schedule","due":"2026-05-01T00:00:00Z"}).to_string())
                    .unwrap(),
            )
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        if pending_registry {
            fake.enqueue(
                "agent.list",
                vec![Err(WireError::NeverSent("offline".into()))],
            );
        }
        let initial = module.engine.run_until_idle(50);
        if pending_registry {
            initial.unwrap();
            assert_eq!(module.rt.run(&run).unwrap().state, RunState::Suspended);
            assert!(module.rt.calls(&run).unwrap()[0].request.is_none());
            // This pre-authorization deferral is durable but has no Intent yet.
            // Cut the store after parking; there is no Intent sync to interrupt.
            module.rt.store().cut();
        } else {
            assert!(initial.is_err());
            assert!(probe.fired());
        }
        module.rt.quiesce();
        module.pool.stop();
        if pending_registry {
            assert!(fake.calls("sink.board").is_empty());
            fake.enqueue(
                "sink.board",
                vec![Err(WireError::Refused {
                    code: "sink_store_failed".into(),
                    message: "temporary".into(),
                })],
            );
        }
        consent.attach(Arc::new(Decisions::default()));
        drop(module);
        clock.set(common::T0 + 10000);
        let module = {
            let module = Module::start(
                config,
                hosts(fake.clone(), consent.clone()),
                Arc::new(ProcessSpawner::new(&pool)),
            )
            .unwrap();
            module
                .rt
                .retain_detail_for_test()
                .expect("replay inspection");
            module
        };
        if pending_registry {
            assert!(module.rt.calls(&run).unwrap()[0].request.is_none());
        }
        module.engine.run_until_idle(50).unwrap();
        if pending_registry {
            assert_eq!(
                module.rt.calls(&run).unwrap()[0].dispatch,
                basal_core::DispatchState::Deferred
            );
            let reads = fake.calls("agent.list").len();
            let retry: i64 = module
                .rt
                .fixture_deferral(&run, 0)
                .unwrap()
                .retry_not_before;
            clock.set(retry);
            module.engine.run_until_idle(50).unwrap();
            assert_eq!(fake.calls("agent.list").len(), reads);
        }
        assert_eq!(module.rt.run(&run).unwrap().state, RunState::Succeeded);
        let sent = fake.calls(op);
        assert_eq!(sent.len(), 2);
        assert_eq!(
            sent[0].to_string().as_bytes(),
            sent[1].to_string().as_bytes()
        );
        if op != "agent.facts" {
            let body = &sent[1]["params"];
            let identity = body.get("stamp").unwrap_or(body);
            assert_eq!(identity["flow_install_id"], approved_install_id(&module.rt));
            assert_eq!(identity["code_hash"].as_str().unwrap().len(), 64);
        }
        if op == "sink.digest" {
            assert_eq!(sent[0]["params"]["claim"], Value::Null);
            assert_eq!(sent[1]["params"]["claim"], Value::Null);
            assert_eq!(sent[0]["params"]["replace_key"], "article:42");
            assert_eq!(sent[1]["params"]["replace_key"], "article:42");
            assert_eq!(sent[1]["params"]["created_at"], common::T0);
            assert_eq!(sent[1]["params"]["due_at"], common::T0);
            assert_eq!(sent[1]["params"]["run_id"], run);
            assert_eq!(sent[1]["params"]["call_position"], 0);
        }
        if op == "sink.status" {
            assert_eq!(sent[1]["params"]["revision"], common::T0);
        }
        if op == "sink.board" {
            assert_eq!(sent[1]["params"]["stamp"]["flow_version"], 1);
            assert_eq!(
                sent[1]["params"]["receipt_key"],
                module.rt.calls(&run).unwrap()[0].idempotency_key
            );
        } else {
            assert_eq!(sent[1]["params"]["flow_version"], 1);
        }
        module.pool.stop();
        consent.attach(Arc::new(Decisions::default()));
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn consent_hash_matches_shared_vectors_and_full_c2_envelope() {
    use basal_host::InstallCard;
    use basal_host::core_consent::request;
    for (script, manifest, hash) in [
        (
            "",
            "",
            "b5377f42c91b9631929ca590092769366de868dd1fc3c217d2abfc6f48382a78",
        ),
        (
            "a",
            "b",
            "cbca786f5bfade88b7953752a4144f71d49f585751311684635ed1169a956473",
        ),
        (
            "return 1;",
            "{\"id\":\"flow-x\",\"version\":1}",
            "7f9dcaf2bf757a09c91732726dc294f1178187e822c195c83ef66902ecb24841",
        ),
    ] {
        let actual =
            basal_module::card::code_hash_hex(&basal_core::ids::code_hash(script, manifest));
        let summary = json!({"window_from_ms":1789990000000i64,"window_to_ms":1790000000000i64,"partial":false,"reads":[],"writes":[]});
        let card = InstallCard {
            card_id: "local-card".into(),
            flow_id: "flow-x".into(),
            version: 3,
            fields: json!({"purpose":"Purpose","wire_author":{"scope":"5e1f0c3a9b7d4e2f8a6c1b3d5f7e9a0c"},"placement":"machine:studio","warnings":[{"kind":"private_text_with_outbound_op","text":"Private text can leave"}],"dry_run_summary":summary,"code_hash":actual,"code":{"script":script,"manifest":manifest}}),
        };
        let sent = request(&card).unwrap();
        assert_eq!(
            sent,
            json!({"kind":"flow_install","title":"Install flow flow-x v3","prompt":"Purpose","options":[{"id":"approve","label":"Approve","effect":"grant"},{"id":"decline","label":"Decline","effect":"decline"}],"default":"decline","urgency":"normal","on_expiry":"deny","material_damage":false,"late_execution":"notify_only","args_digest":hash,"dedup_key":"flow_install:flow-x:3","target":{"kind":"flow","label":"flow-x v3"},"facts":[],"preview":{"label":"Code","text":script},"expires_in_ms":86400000,"flow_install":{"flow_id":"flow-x","version":3,"code_hash":hash,"script":script,"manifest_json":manifest,"author":{"scope":"5e1f0c3a9b7d4e2f8a6c1b3d5f7e9a0c"},"placement":"machine:studio","warnings":[{"code":"private_text_with_outbound_op","detail":"Private text can leave"}],"dry_run_summary":summary}})
        );
    }
}

#[test]
fn denylist_and_paged_agent_registry_fail_closed() {
    use basal_host::Catalog;
    let fake = Fake::new();
    let mut catalog = fake.catalog.lock().unwrap().clone();
    catalog["modules"][0]["module_id"] = json!("aft");
    catalog["modules"][0]["roles"][1]["tools"][0]["name"] = json!("bash");
    *fake.catalog.lock().unwrap() = catalog;
    let cat = Arc::new(SubcCatalog::new(fake.clone()));
    assert!(cat.op("aft", "bash").unwrap().shell_capable);
    let host = ModuleOpsHost::new(fake.clone(), cat.clone());
    let req = CallRequest {
        kind: CallKind::Op {
            module: "aft".into(),
            op: "bash".into(),
        },
        ..call(Primitive::Facts, json!({}))
    };
    let Dispatched::Completed(r) = host.dispatch(&req).unwrap() else {
        panic!("completed")
    };
    assert_eq!(r.settlement, Settlement::Rejected);
    assert!(fake.calls("bash").is_empty());
    fake.enqueue(
        "agent.list",
        vec![
            Ok(json!({"agents":[],"next_cursor":"page2"})),
            Ok(json!({"agents":[{"agent_id":"ag_2","name":"ALF"}]})),
        ],
    );
    assert!(cat.agent_known("ALF").unwrap());
    assert_eq!(
        fake.calls("agent.list")[1]["params"],
        json!({"cursor":"page2"})
    );
    fake.enqueue(
        "agent.list",
        vec![
            Ok(json!({"agents":[],"next_cursor":"page2"})),
            Ok(json!({"agents":[{"agent_id":"ag_2","name":"ALF"}]})),
        ],
    );
    assert_eq!(cat.agent_id("ALF").unwrap().as_deref(), Some("ag_2"));
    fake.enqueue(
        "agent.list",
        vec![Ok(json!({
            "agents":[{"agent_id":"ag_2","name":"ALF"}]
        }))],
    );
    assert_eq!(cat.agent_id("ag_2").unwrap().as_deref(), Some("ag_2"));
    fake.enqueue("agent.list", vec![Ok(json!({"agents":[]}))]);
    assert_eq!(cat.agent_id("missing"), Ok(None));
    // A failed read must stay an error, never an answer that the agent is
    // absent: callers refuse it as retryable rather than unknown.
    fake.enqueue(
        "agent.list",
        vec![Err(WireError::Unknown("registry unavailable".into()))],
    );
    assert!(cat.agent_id("ALF").is_err());
    fake.enqueue("agent.list", vec![Ok(json!({"agents":[{"name":"ALF"}]}))]);
    assert!(
        cat.agent_id("ALF").is_err(),
        "a name without a stable id cannot confer ownership"
    );
    fake.enqueue(
        "agent.list",
        vec![
            Ok(json!({"agents":[],"next_cursor":"repeat"})),
            Ok(json!({"agents":[],"next_cursor":"repeat"})),
        ],
    );
    assert!(cat.known_agent("missing").is_err());
    fake.enqueue(
        "agent.list",
        vec![Err(WireError::Unknown("registry unavailable".into()))],
    );
    assert!(cat.agent_known("ALF").is_err());
}
#[test]
fn sink_reply_missing_fields_and_wrong_types_are_unknown_outcomes() {
    for (p, v) in [
        (
            Primitive::SinkDigest,
            json!({"disposition":"stored","fire_id":"wf_1","replayed":false}),
        ),
        (
            Primitive::SinkDigest,
            json!({"disposition":"claim_in_fallback","fire_id":null,"replayed":true}),
        ),
        (
            Primitive::SinkDigest,
            json!({"disposition":"episode_ended","fire_id":null,"replayed":true}),
        ),
        (
            Primitive::SinkStatus,
            json!({"disposition":"published","accepted_revision":17,"segment":"flow:f","scope":"session:s","replayed":false}),
        ),
        (
            Primitive::SinkStatus,
            json!({"disposition":"no_live_session","accepted_revision":null,"segment":null,"scope":null,"replayed":true}),
        ),
    ] {
        let mut extra = v.clone();
        extra["future"] = json!({"ignored":true});
        assert_eq!(validate_reply(p, extra.clone(), false).unwrap(), extra);
        for key in v.as_object().unwrap().keys() {
            let mut missing = v.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(
                matches!(
                    validate_reply(p, missing, false),
                    Err(WireError::Unreadable(_))
                ),
                "missing {key}: {v}"
            );
            let mut wrong = v.clone();
            wrong[key] = json!({});
            assert!(
                matches!(
                    validate_reply(p, wrong, false),
                    Err(WireError::Unreadable(_))
                ),
                "wrong {key}: {v}"
            );
        }
    }
    for v in [
        json!({"disposition":"stored","fire_id":null,"replayed":false}),
        json!({"disposition":"episode_ended","fire_id":"wf_1","replayed":false}),
    ] {
        assert!(validate_reply(Primitive::SinkDigest, v, false).is_err());
    }
}

#[test]
fn operator_keyed_tools_retry_but_unfenceable_tools_do_not() {
    use basal_host::CallClass;
    let fake = Fake::new().with_consent_provider();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    let ops = Arc::new(
        ModuleOpsHost::new(fake.clone(), catalog.clone()).with_idempotent_ops(
            [
                ("mock".into(), "send".into()),
                ("mock".into(), "shell".into()),
                ("mock".into(), "post".into()),
            ]
            .into(),
        ),
    );
    let kind = |op: &str| CallKind::Op {
        module: "mock".into(),
        op: op.into(),
    };
    assert_eq!(
        ops.classify(&kind("send")),
        CallClass::Mutation {
            honours_idempotency_keys: true
        }
    );
    assert_eq!(
        ops.classify(&kind("shell")),
        CallClass::Mutation {
            honours_idempotency_keys: false
        }
    );
    assert_eq!(
        ops.classify(&kind("post")),
        CallClass::Mutation {
            honours_idempotency_keys: false
        }
    );
    let f = common::fixture(
        "keyed-tool",
        common::Options {
            hosts: Some(Hosts {
                transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                host: Arc::new(RoutingHost::new(ops, Arc::new(CoreHost::new(fake.clone())))),
                catalog,
                consent: consent.clone(),
                hooks: Arc::new(NoHooks),
            }),
            ..common::Options::with_worker()
        },
    );
    common::install(
        &f,
        &Caller::Operator,
        "await ops.call('mock','send',{n:1});return 1;",
        &manifest(),
    );
    approve(&fake, &f.module);
    fake.enqueue("send", vec![Err(WireError::Unknown("reply lost".into()))]);
    let run = common::admit(&f, "host-flow", "one");
    drive_transport_retries(&f, &run);
    assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
    let sent = fake.calls("send");
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    assert_eq!(
        sent[0]["call_key"],
        f.module.rt.calls(&run).unwrap()[0].idempotency_key
    );
}

#[test]
fn cingulate_install_refusals_and_transport_certainty_are_typed() {
    use basal_host::InstallCard;
    let fake = Fake::new().with_consent_provider();
    let consent = CoreConsent::new(fake.clone());
    let card = InstallCard {
        card_id: "card:f:v1:0123456789abcdef".into(),
        flow_id: "f".into(),
        version: 1,
        fields: json!({}),
    };
    let request = json!({"kind":"flow_install","dedup_key":"test-card","binding":{"flow_id":"f","version":1,"attempt":1}});
    for (code, message) in [
        ("elicitation_requester_refused", "requester not admitted"),
        ("elicitation_invalid_request", "invalid envelope"),
        ("elicitation_unknown_kind", "kind not available"),
    ] {
        let refusal = WireError::Refused {
            code: code.into(),
            message: message.into(),
        };
        fake.enqueue("consent.request", vec![Err(refusal.clone())]);
        assert_eq!(
            consent.file_install(wire::CONSENT, &request, &card),
            Err(refusal)
        );
    }
    for e in [
        WireError::Unknown("lost".into()),
        WireError::NeverSent("not written".into()),
    ] {
        fake.enqueue("consent.request", vec![Err(e.clone())]);
        assert_eq!(consent.file_install(wire::CONSENT, &request, &card), Err(e));
    }
    assert!(fake.calls("flow.install_request").is_empty());
}

struct ChangeCatalogAfterIntent(Arc<Fake>);
impl basal_core::Hooks for ChangeCatalogAfterIntent {
    fn at(&self, _: &str, boundary: &basal_core::Boundary) -> basal_core::Step {
        if *boundary == (basal_core::Boundary::DriverSynced { position: 0 }) {
            self.0.catalog.lock().unwrap()["modules"][0]["roles"][0]["operations"][0]["kind"] =
                json!("mutate");
        }
        basal_core::Step::Continue
    }
}
#[test]
fn catalog_changes_cannot_execute_mutations_under_a_query_retry_policy() {
    let fake = Fake::new();
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let mut dependencies = hosts(fake.clone(), consent.clone());
    dependencies.hooks = Arc::new(ChangeCatalogAfterIntent(fake.clone()));
    let f = common::fixture(
        "catalog-change",
        common::Options {
            hosts: Some(dependencies),
            ..common::Options::with_worker()
        },
    );
    common::install(
        &f,
        &Caller::Operator,
        "try { await ops.call('mock','echo',{}); } catch(e) { return e.data.code; } return 'sent';",
        &manifest(),
    );
    approve(&fake, &f.module);
    let run = common::admit(&f, "host-flow", "one");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().result.as_deref(),
        Some("\"op_kind_changed\"")
    );
    assert!(fake.calls("echo").is_empty());
    assert_eq!(
        f.module.rt.calls(&run).unwrap()[0].class,
        basal_core::StoredClass::Query
    );
}

#[test]
fn fact_identity_and_clock_fields_are_required_without_normalising_leaves() {
    let reply = json!({"agent_id":"ag_synapse","as_of":17,"home":"local","core_boot_at":0,"activity":{"state":{"value":null,"status":"unknown","observed_at":null,"privacy":"public","source":{"kind":"memory","ref":"session_activity_states","survives_restart":false}}},"attention":{"last_assistant_text":{"value":null,"status":"denied","observed_at":null,"privacy":"private-text","source":{"kind":"store","ref":"sessions","survives_restart":true}}},"future_group":{"opaque":[1,2]}});
    let fake = Fake::new();
    fake.enqueue("agent.facts", vec![Ok(reply.clone())]);
    let host = CoreHost::new(fake);
    let Dispatched::Completed(outcome) = host.dispatch(&call(Primitive::Facts, json!({}))).unwrap()
    else {
        panic!("completed")
    };
    assert_eq!(
        serde_json::from_str::<Value>(outcome.value.as_str()).unwrap(),
        reply
    );
    for key in ["agent_id", "as_of", "home", "core_boot_at"] {
        let mut missing = reply.clone();
        missing.as_object_mut().unwrap().remove(key);
        assert!(matches!(
            validate_reply(Primitive::Facts, missing, false),
            Err(WireError::Unreadable(_))
        ));
        let mut wrong = reply.clone();
        wrong[key] = json!({});
        assert!(matches!(
            validate_reply(Primitive::Facts, wrong, false),
            Err(WireError::Unreadable(_))
        ));
    }
}

#[test]
fn omitted_digest_action_uses_each_recipient_approved_cap() {
    for cap in ["silent", "piggyback", "wake"] {
        let wire = Fake::new();
        let consent = Arc::new(CoreConsent::new(wire.clone()));
        let f = worker_fixture(wire.clone(), consent.clone(), "digest-default");
        let mut m = manifest();
        m["sinks"][0]["digest_max"] = json!(cap);
        common::install(
            &f,
            &Caller::Operator,
            "await sink.digest('SYNAPSE',{title:'x'});return 1;",
            &m,
        );
        approve(&wire, &f.module);
        let run = common::admit(&f, "host-flow", "one");
        f.module.engine.run_until_idle(50).unwrap();
        assert_eq!(f.module.rt.run(&run).unwrap().state, RunState::Succeeded);
        assert_eq!(wire.calls("sink.digest")[0]["params"]["action"], cap);
    }
}

#[test]
fn owner_notice_bus_ack_completes_delivery_without_a_core_call() {
    let fake = Fake::new();
    set_core_capability(&fake, "flow-owner-notice/v1", true);
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = fixture(fake.clone(), consent, "owner-notice-bus-only");
    let rt = &f.module.rt;
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/owner-notice/vectors.json"
    ))
    .unwrap();
    let body = vectors["cases"][0]["request"].as_str().unwrap();
    let notice: Value = serde_json::from_str(body).unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES(?1,'flow.owner_notice',?2,?3,?1)",
                rusqlite::params![common::T0, notice["flow_id"].as_str().unwrap(), body],
            )?;
            Ok(())
        })
        .unwrap();
    let events = rt.pending_bus_events(10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].message_id, notice["notice_id"]);
    rt.bus_event_published(&events[0]).unwrap();
    fake.enqueue("flow.owner_notice", vec![Ok(json!({"accepted":true}))]);
    f.module.engine.run_until_idle(50).unwrap();
    let calls = fake.calls("flow.owner_notice");
    assert!(
        calls.is_empty(),
        "bus acknowledgement must not trigger a direct core call: {calls:?}"
    );
    assert!(rt.outbox().unwrap().is_empty());
    assert!(rt.pending_bus_events(10).unwrap().is_empty());
    assert!(
        !basal_host::core_host::is_core_carrier_op("prefrontal", "flow.owner_notice"),
        "runtime notices must not become manifest-declared script carrier calls"
    );
}

// Transport retries now return to the actor between sends. Advance only their
// manual-clock wake times; provider-policy deferrals remain under each test.
fn drive_transport_retries(f: &common::Fixture, run: &str) {
    for _ in 0..=f.module.rt.config().unavailable_retries {
        f.module.engine.run_until_idle(50).unwrap();
        if f.module.rt.run(run).unwrap().state != RunState::Suspended {
            return;
        }
        let deferred = f.module.rt.fixture_deferral(run, 0).unwrap();
        if deferred.refund_dispatch {
            return;
        }
        f.clock.set(deferred.retry_not_before);
    }
}

/// A plugin read tool a provider serves without declaring it in its daemon
/// manifest: install reads its row from the provider's `flow`-preset catalog,
/// refuses a flow that belongs to no Fonso before any card, shows the row's
/// access line under "Can read", and records the op as a query. When the
/// provider later refuses the call because the tool is no longer read-only,
/// the run fails with that code and the call is never repeated.
#[test]
fn plugin_reads_install_from_the_flow_preset_and_fail_the_run_once_not_read_only() {
    let fake = Fake::new();
    fake.catalog.lock().unwrap()["modules"][0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!(
            basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY
        ));
    let flow_preset = json!({"generation":"g","catalog_digest":"flow","tools":[{
        "name":"linear_list_issues","schema_digest":"0".repeat(64),"semantics":1,
        "read_only":true,"modes":["flow"],"capabilities":["plugin:linear"],
        "description":"Linear: List issues. Lists a team's open issues.",
        "result_format":"tool-result/v1",
        "input_schema":{"type":"object"}}]});
    fake.enqueue("tool.catalog", vec![Ok(flow_preset); 16]);
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let f = worker_fixture(fake.clone(), consent, "plugin-reads");
    let m = json!({"id":"host-flow","version":1,
        "explanation":"Reads Linear issues for a test and changes nothing.",
        "purpose":"Read Linear issues","trigger":{"schedule":{"interval":"1h"}},
        "ops":[{"module":"mock","op":"linear_list_issues"}]});
    let script = "await ops.call('mock','linear_list_issues',{}); return 'read';";

    let refused = f
        .module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":script,"manifest":m.to_string()}),
        )
        .unwrap_err();
    assert_eq!(refused.code, "plugin_needs_fonso", "{refused:?}");
    assert!(fake.install_requests().is_empty(), "refused before a card");

    common::install(&f, &agent_on_scope("ag_synapse", "scope-live"), script, &m);
    let catalog_reads = fake.calls("tool.catalog");
    assert!(
        catalog_reads
            .iter()
            .any(|read| read["arguments"] == json!({"params":{},"preset":"flow"})),
        "{catalog_reads:?}"
    );
    let sent = fake.install_requests().remove(0);
    let reads = sent["capabilities"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["label"] == "Can read")
        .unwrap_or_else(|| panic!("no Can read row in {sent:#}"));
    assert_eq!(reads["value"], "Linear: List issues.");
    let cards = f.module.rt.cards("host-flow").unwrap();
    let fields: Value = serde_json::from_str(&cards[0].card).unwrap();
    assert_eq!(fields["ops"][0]["kind"], "query");
    approve(&fake, &f.module);
    let catalog_reads_before_dispatch = fake.calls("tool.catalog").len();

    fake.enqueue(
        "linear_list_issues",
        vec![Ok(json!({
            "content":[{"type":"text","text":"this tool is no longer marked read-only"}],
            "isError":true,
            "errorCode":"tool_not_read_only",
            "structuredContent":{"transmission":"not_sent"}
        }))],
    );
    let run = common::admit(&f, "host-flow", "one");
    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, RunState::Failed, "{ended:?}");
    // The run record carries the provider's reason, and the call's journaled
    // outcome its refusal code.
    assert_eq!(
        ended.error_detail.as_deref(),
        Some("HostError: this tool is no longer marked read-only"),
        "{ended:?}"
    );
    let calls = f.module.rt.calls(&run).unwrap();
    let outcome = calls[0].outcome.as_ref().unwrap();
    assert_eq!(outcome.settlement, Settlement::Rejected);
    let error: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
    assert_eq!(error["code"], "tool_not_read_only");
    assert_eq!(error["detail"], json!({"transmission":"not_sent"}));
    assert_eq!(
        fake.calls("tool.catalog").len(),
        catalog_reads_before_dispatch,
        "a relabelled tool may no longer be in the flow preset"
    );
    assert_eq!(fake.calls("linear_list_issues").len(), 1);
    assert_eq!(calls[0].class, basal_core::StoredClass::Query);
}
