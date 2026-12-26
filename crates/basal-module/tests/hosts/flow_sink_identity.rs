use super::*;
use basal_core::flow_scope::ScopePublisher;
use basal_core::run_driver::Issued;
use basal_core::run_records::{Body, CallIdentity, Intent, State};
use basal_core::{Clock, Config, Durability, InstallGate, Runtime, Store};
use basal_host::flow_scope::{ScopeSession, flow_route_key};
use basal_host::transport::Transport;
use basal_proto::HostCall;
use rusqlite::params;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

const SCRIPT: &str = "return 1;";
const AGENT: &str = "ag_synapse";

struct Wire {
    fake: Arc<Fake>,
    scopes: Mutex<Vec<ScopeRecord>>,
    scoped: Mutex<Vec<(String, String)>>,
    flow_authority: AtomicBool,
    fleet_timeouts: Mutex<Vec<Duration>>,
    synced: AtomicBool,
}

impl Wire {
    fn new() -> Arc<Self> {
        let fake = Fake::new();
        fake.catalog.lock().unwrap()["modules"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "module_id":"prefrontal","capabilities":{"provides":["flow-scopes/v1"]},
                "roles":[{"role":"management_surface","operations":[
                    {"name":"board.read","kind":"query"},{"name":"work.unsettled","kind":"query"},
                    {"name":"board.waits_on_me","kind":"query"}
                ],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]
            }));
        for capability in [
            basal_host::core_host::FLOW_DIGEST_WITHDRAW_V1,
            basal_host::core_host::FLOW_NOTICE_V1,
            basal_host::core_host::FLOW_ROOM_POST_V1,
            basal_host::core_host::FLOW_WAIT_RESOLVE_V1,
        ] {
            set_core_capability(&fake, capability, true);
        }
        Self {
            fake,
            scopes: Mutex::default(),
            scoped: Mutex::default(),
            flow_authority: AtomicBool::new(true),
            fleet_timeouts: Mutex::default(),
            synced: AtomicBool::default(),
        }
        .into()
    }
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        self.fake.catalog()
    }

    fn management(&self, module: &str, op: &str, body: Value) -> Result<Value, WireError> {
        self.fake.management(module, op, body)
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        body: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!((module, op), ("entorhinal", "agent.fleet_identity"));
        self.fleet_timeouts.lock().unwrap().push(timeout);
        self.management(module, op, body)
    }

    fn management_for_flow(
        &self,
        route: &str,
        module: &str,
        op: &str,
        body: Value,
    ) -> Result<Value, WireError> {
        self.scoped.lock().unwrap().push((route.into(), op.into()));
        self.management(module, op, body)
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call")
    }

    fn supports_flow_authority(&self) -> bool {
        self.flow_authority.load(Ordering::SeqCst)
    }

    fn flow_scope_session(&self) -> Option<ScopeSession> {
        Some(ScopeSession {
            connection: 1,
            synced: self.synced.load(Ordering::SeqCst),
        })
    }

    fn publish_flow_scopes(
        &self,
        _: ScopeSession,
        records: Vec<ScopeRecord>,
        _: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        let replies = records
            .iter()
            .map(|record| {
                serde_json::from_value(json!({
            "ref":record.scope_ref,"scope_epoch":record.scope_epoch,"outcome":"created","version":1,
        })).unwrap()
            })
            .collect();
        self.scopes.lock().unwrap().extend(records);
        self.synced.store(true, Ordering::SeqCst);
        Ok(replies)
    }
}

fn runtime(dir: &std::path::Path, wire: &Arc<Wire>) -> Runtime {
    let catalog = Arc::new(SubcCatalog::new(wire.clone()));
    let host = RoutingHost::new(
        Arc::new(ModuleOpsHost::new(wire.clone(), catalog.clone())),
        Arc::new(CoreHost::new(wire.clone())),
    );
    let rt = Runtime::new(
        Arc::new(Store::open(dir.join("basal.db"), Durability::throwaway()).unwrap()),
        Arc::new(host),
        catalog,
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(common::T0),
            install_gate: InstallGate::Off,
            ..Config::default()
        },
    )
    .unwrap();
    rt.retain_detail_for_test().unwrap();
    rt
}

// Seed the approval rows with fixed IDs so capture can pin the full wire body,
// including receipts derived from the run ID. No part of a captured body is replaced.
fn seed(rt: &Runtime, flow: &str, author: &str, grants: Value, instance: bool) -> String {
    let mut manifest = json!({"id":flow,"version":1,"purpose":"Capture sink identity",
        "explanation":"Capture the declared sink requests with synthetic values.",
        "trigger":{"schedule":{"interval":"1h"}}});
    manifest
        .as_object_mut()
        .unwrap()
        .extend(grants.as_object().unwrap().clone());
    let manifest_text = manifest.to_string();
    let hash = basal_core::ids::code_hash(SCRIPT, &manifest_text);
    let install = format!("install-{flow}");
    rt.store().write(|tx| {
        if instance {
            let package = grants["id"].as_str().unwrap_or("parent");
            tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                VALUES(?1,1,?2,?3,?4,0)", params![package, SCRIPT, manifest_text, hash.as_slice()])?;
            tx.execute("INSERT INTO package_approvals(package,version,state,code_hash,install_id)
                VALUES(?1,1,'approved',?2,'install-parent')", params![package, hash.as_slice()])?;
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package)
                VALUES(?1,?2,1,0,?3)", params![flow, author, package])?;
            tx.execute("INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES(?1,1,?2)", params![flow, install])?;
            tx.execute("INSERT INTO template_instances(flow_id,params,expires_at,grant_guards) VALUES(?1,'{}',?2,'[]')", params![flow, i64::MAX])?;
        } else {
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at) VALUES(?1,?2,1,0)", params![flow, author])?;
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
                VALUES(?1,1,?2,?3,?4,?5,'approved','approved',0,0,?6)", params![flow, hash.as_slice(), manifest_text, SCRIPT, author, install])?;
            for op in manifest["ops"].as_array().into_iter().flatten() {
                tx.execute("INSERT INTO install_tool_policies(flow_id,version,module,op,policy)
                    VALUES(?1,1,'prefrontal',?2,'ordinary')", params![flow, op["op"].as_str().unwrap()])?;
            }
        }
        Ok(())
    }).unwrap();
    manifest_text
}

fn capture(
    rt: &Runtime,
    wire: &Wire,
    flow: &str,
    manifest: &str,
    file: &str,
    kind: CallKind,
    args: Value,
) -> Value {
    let op = match &kind {
        CallKind::Primitive(Primitive::SinkWaitResolve) => "sink.wait_resolve",
        CallKind::Primitive(p) => p.name(),
        CallKind::Op { op, .. } => op,
        _ => unreachable!(),
    }
    .to_owned();
    let call_count = wire.fake.calls(&op).len();
    let scoped_count = wire.scoped.lock().unwrap().len();
    rt.fixture_run(file, flow, 1, SCRIPT, manifest, State::new(common::T0))
        .unwrap();
    let activation = rt.fixture_activation(file).unwrap();
    let issued = activation
        .issue(HostCall {
            position: 0,
            kind,
            args: JsonText::new(args.to_string()).unwrap(),
        })
        .unwrap();
    let dispatch = match issued {
        Issued::Dispatch(dispatch) => dispatch,
        Issued::Reply(reply) => panic!("{file} was refused: {reply:?}"),
        Issued::Pending => panic!("{file} unexpectedly deferred"),
    };
    let intent = rt.fixture_call_state(file, 0).unwrap().intent.unwrap();
    dispatch.send().unwrap();
    let sent = wire.fake.calls(&op);
    assert_eq!(sent.len(), call_count + 1, "{file}");
    let body = sent[call_count]["params"].clone();
    let scoped = wire.scoped.lock().unwrap();
    assert_eq!(
        &scoped[scoped_count..],
        &[(flow_route_key(flow, 1), op)],
        "{file} is flow-scoped"
    );
    let frozen: Value = serde_json::from_str(intent.frozen_request.as_str()).unwrap();
    let mut sent_without_key = body.clone();
    for key in ["receipt_key", "clientId"] {
        if let Some(value) = sent_without_key.as_object_mut().unwrap().remove(key) {
            assert_eq!(value.as_str(), intent.idempotency_key.as_deref());
        }
    }
    assert_eq!(
        sent_without_key, frozen,
        "{file} must dispatch the frozen body"
    );
    let outcome = activation
        .release(&[0])
        .unwrap()
        .expect("synchronous reply");
    assert_eq!(
        outcome.settlement,
        Settlement::Fulfilled,
        "{file}: {outcome:?}"
    );
    drop(activation);
    rt.fixture_finish(file, RunState::Succeeded, None, None)
        .unwrap();
    body
}

fn board_audience(audience: Value) -> Value {
    json!({"audience":audience,"board_read":["$audience"],
        "ops":[{"module":"prefrontal","op":"board.read"}]})
}

fn workspace_fleet() -> Value {
    json!({"agents":[
        {"agentId":"agent_zeta","workspace":{"id":"synapse"}},
        {"agentId":"agent_elsewhere","workspace":{"id":"elsewhere"}},
        {"agentId":"agent_alpha","workspace":{"id":"synapse"}},
        {"agentId":"agent_zeta","workspace":{"id":"synapse"}},
        {"agentId":"agent_unplaced"}
    ]})
}

fn board_call(args: Value) -> HostCall {
    HostCall {
        position: 0,
        kind: CallKind::Op {
            module: "prefrontal".into(),
            op: "board.read".into(),
        },
        args: JsonText::new(args.to_string()).unwrap(),
    }
}

#[test]
fn read_carriers_fall_back_without_version_or_flow_authority() {
    let wire = Wire::new();
    let catalog = Arc::new(SubcCatalog::new(wire.clone()));
    let host = ModuleOpsHost::new(wire.clone(), catalog);
    for op in ["board.read", "work.unsettled"] {
        wire.fake.enqueue(op, vec![Ok(json!({})); 2]);
        for (flow_version, authority) in [(None, true), (Some(1), false)] {
            wire.flow_authority.store(authority, Ordering::SeqCst);
            let mut request = call(Primitive::SinkStatus, json!({"stamp":{"flow_version":1}}));
            request.flow_version = flow_version;
            request.kind = CallKind::Op {
                module: "prefrontal".into(),
                op: op.into(),
            };
            host.dispatch(&request).unwrap();
        }
        assert_eq!(wire.fake.calls(op).len(), 2, "{op}");
    }
    assert!(wire.scoped.lock().unwrap().is_empty());
}

#[test]
fn board_read_uses_the_template_instances_approved_self() {
    let dir = common::scratch("board-read-template-audience");
    let wire = Wire::new();
    wire.fake.enqueue("board.read", vec![Ok(json!({}))]);
    let rt = runtime(&dir, &wire);
    let flow = "instance-board-flow";
    seed(
        &rt,
        flow,
        AGENT,
        json!({"board_read":["$self"],"params":{"note":{"type":"string","max_bytes":16}},
            "template":{"max_per_agent":2,"max_live":3,"max_lifetime":"1d"},
            "ops":[{"module":"prefrontal","op":"board.read"}]}),
        true,
    );
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO package_tool_policies(package,version,module,op,policy)
            VALUES ('parent',1,'prefrontal','board.read','ordinary')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let basal_core::Admission::Admitted { run_id } = rt
        .admit_trigger(flow, "instance-read", JsonText::null())
        .unwrap()
    else {
        panic!("template instance was not admitted");
    };
    let activation = rt.fixture_activation(&run_id).unwrap();
    let Issued::Dispatch(dispatch) = activation.issue(board_call(json!({}))).unwrap() else {
        panic!("template board read was not prepared");
    };
    dispatch.send().unwrap();
    let calls = wire.fake.calls("board.read");
    assert_eq!(calls.len(), 1);
    let body = &calls[0]["params"];
    assert_eq!(body["audience"], json!({"agents":[AGENT]}));
    assert_eq!(body["stamp"]["flow_install_id"], format!("install-{flow}"));
    assert_eq!(body["stamp"]["agent_id"], AGENT);
    drop(activation);
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn board_read_refuses_forged_or_unavailable_audience_without_sending() {
    let dir = common::scratch("board-read-audience-refusal");
    let wire = Wire::new();
    wire.fake.enqueue(
        "agent.fleet_identity",
        vec![
            Ok(json!({"agents":[{"agentId":"agent_other","workspace":{"id":"other"}}]})),
            Err(WireError::TimedOut("fleet read timed out".into())),
        ],
    );
    let rt = runtime(&dir, &wire);
    let flow = "workspace-board-flow";
    let manifest = seed(
        &rt,
        flow,
        AGENT,
        board_audience(json!({"kind":"workspace","id":"synapse"})),
        false,
    );
    for (run, args, code, reason, retryable, fleet_reads) in [
        (
            "forged",
            json!({"audience":{"all":true}}),
            "invalid_arguments",
            "scripts cannot supply",
            None,
            0,
        ),
        (
            "empty",
            json!({}),
            "sink_audience_unavailable",
            "workspace has no live agents",
            Some(&Value::Bool(true)),
            1,
        ),
        (
            "failed",
            json!({}),
            "sink_audience_unavailable",
            "fleet identity read failed",
            Some(&Value::Bool(true)),
            2,
        ),
    ] {
        rt.fixture_run(run, flow, 1, SCRIPT, &manifest, State::new(common::T0))
            .unwrap();
        let activation = rt.fixture_activation(run).unwrap();
        assert!(matches!(
            activation.issue(board_call(args)).unwrap(),
            Issued::Pending
        ));
        let reply = activation
            .release(&[0])
            .unwrap()
            .expect("refusal ready without dispatch");
        assert_eq!(reply.settlement, Settlement::Rejected);
        let value: Value = serde_json::from_str(reply.value.as_str()).unwrap();
        assert_eq!(value["code"], code);
        assert!(
            value["message"].as_str().unwrap().contains(reason),
            "{value}"
        );
        assert_eq!(value.get("retryable"), retryable);
        assert!(rt.fixture_call_state(run, 0).unwrap().intent.is_none());
        assert_eq!(wire.fleet_timeouts.lock().unwrap().len(), fleet_reads);
        drop(activation);
        rt.fixture_finish(run, RunState::Succeeded, None, None)
            .unwrap();
    }
    assert!(wire.fake.calls("board.read").is_empty());
    assert!(wire.scoped.lock().unwrap().is_empty());
    assert_eq!(
        *wire.fleet_timeouts.lock().unwrap(),
        vec![rt.config().limits.default_deadline; 2]
    );
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn board_read_recovery_keeps_frozen_workspace_and_legacy_bodies() {
    let dir = common::scratch("board-read-audience-recovery");
    let wire = Wire::new();
    wire.fake
        .enqueue("agent.fleet_identity", vec![Ok(workspace_fleet())]);
    wire.fake.enqueue("board.read", vec![Ok(json!({})); 2]);
    let flow = "workspace-board-flow";
    let rt = runtime(&dir, &wire);
    let manifest = seed(
        &rt,
        flow,
        AGENT,
        board_audience(json!({"kind":"workspace","id":"synapse"})),
        false,
    );
    for run in ["new-board-read", "legacy-board-read"] {
        rt.fixture_run(run, flow, 1, SCRIPT, &manifest, State::new(common::T0))
            .unwrap();
    }
    let activation = rt.fixture_activation("new-board-read").unwrap();
    let Issued::Dispatch(dispatch) = activation.issue(board_call(json!({}))).unwrap() else {
        panic!("workspace read was not prepared");
    };
    drop(dispatch);
    drop(activation);
    let new = rt
        .fixture_call_state("new-board-read", 0)
        .unwrap()
        .intent
        .unwrap()
        .frozen_request;
    let mut old: Value = serde_json::from_str(new.as_str()).unwrap();
    assert_eq!(
        old.as_object_mut().unwrap().remove("audience"),
        Some(json!({"agents":["agent_alpha","agent_zeta"]}))
    );
    let old = JsonText::new(old.to_string()).unwrap();
    rt.fixture_append(
        "legacy-board-read",
        Body::Intent(Intent {
            call: CallIdentity::new(board_call(json!({})), basal_core::StoredClass::Query),
            idempotency_key: None,
            frozen_request: old.clone(),
            audit_at: common::T0,
            attempts: 1,
            dispatch_count_window: None,
            reservation: None,
        }),
    )
    .unwrap();
    rt.store().cut();
    drop(rt);

    wire.fake
        .enqueue("agent.fleet_identity", vec![Ok(json!({"agents":[]}))]);
    let rt = runtime(&dir, &wire);
    for (index, (run, frozen)) in [("new-board-read", new), ("legacy-board-read", old)]
        .into_iter()
        .enumerate()
    {
        let activation = rt.fixture_activation(run).unwrap();
        let pending = activation.recover_dispatches().unwrap();
        assert_eq!(pending.len(), 1, "{run}");
        pending.into_iter().next().unwrap().send().unwrap();
        let saved = rt.fixture_call_state(run, 0).unwrap().intent.unwrap();
        assert_eq!(saved.frozen_request, frozen, "{run}");
        assert_eq!(
            wire.fake.calls("board.read")[index]["params"].to_string(),
            frozen.as_str(),
            "{run}"
        );
        assert_eq!(
            activation.release(&[0]).unwrap().unwrap().settlement,
            Settlement::Fulfilled
        );
        drop(activation);
        rt.fixture_finish(run, RunState::Succeeded, None, None)
            .unwrap();
    }
    assert_eq!(wire.fleet_timeouts.lock().unwrap().len(), 1);
    assert_eq!(
        *wire.scoped.lock().unwrap(),
        vec![(flow_route_key(flow, 1), "board.read".into()); 2]
    );
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn board_waits_on_me_rejects_unscoped_runs_and_script_identity_fields() {
    let dir = common::scratch("waits-on-me-identity-refusals");
    let wire = Wire::new();
    let rt = runtime(&dir, &wire);
    let cases = [
        ("global-waits", json!({"kind":"global"}), None),
        (
            "workspace-waits",
            json!({"kind":"workspace","id":"synapse"}),
            None,
        ),
        (
            "agent-waits",
            json!({"kind":"agent","id":AGENT}),
            Some("invalid_arguments"),
        ),
    ];
    for (flow, audience, code) in cases {
        let manifest = seed(
            &rt,
            flow,
            AGENT,
            json!({"audience":audience,
            "ops":[{"module":"prefrontal","op":"board.waits_on_me"}]}),
            false,
        );
        let fields: &[&str] = if code.is_some() {
            &[
                "stamp",
                "flow_id",
                "flow_version",
                "flow_install_id",
                "code_hash",
                "agent_id",
            ]
        } else {
            &[""]
        };
        for field in fields {
            let run = format!("{flow}-{field}");
            let args = if field.is_empty() {
                json!({})
            } else {
                json!({(*field):null})
            };
            rt.fixture_run(&run, flow, 1, SCRIPT, &manifest, State::new(common::T0))
                .unwrap();
            let activation = rt.fixture_activation(&run).unwrap();
            assert!(matches!(
                activation
                    .issue(HostCall {
                        position: 0,
                        kind: CallKind::Op {
                            module: "prefrontal".into(),
                            op: "board.waits_on_me".into()
                        },
                        args: JsonText::new(args.to_string()).unwrap(),
                    })
                    .unwrap(),
                Issued::Pending
            ));
            let reply = activation
                .release(&[0])
                .unwrap()
                .expect("refusal without dispatch");
            assert_eq!(reply.settlement, Settlement::Rejected);
            let value: Value = serde_json::from_str(reply.value.as_str()).unwrap();
            assert_eq!(value["code"], code.unwrap_or("denied"), "{value}");
            let expected = if code.is_some() {
                "scripts cannot supply"
            } else {
                "requires an agent-scoped flow identity"
            };
            assert!(
                value["message"].as_str().unwrap().contains(expected),
                "{value}"
            );
            assert!(rt.fixture_call_state(&run, 0).unwrap().intent.is_none());
            drop(activation);
            rt.fixture_finish(&run, RunState::Succeeded, None, None)
                .unwrap();
        }
    }
    assert!(wire.fake.calls("board.waits_on_me").is_empty());
    assert!(wire.scoped.lock().unwrap().is_empty());
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sink_identity_vectors_match_registered_scopes_and_dispatch_bytes() {
    use Primitive::*;
    use sha2::{Digest, Sha256};

    let dir = common::scratch("sink-identity-vectors");
    let wire = Wire::new();
    wire.fake.enqueue(
        "sink.digest",
        vec![
            Ok(json!({"disposition":"stored","fire_id":"wf_1","replayed":false})),
            Ok(json!({"disposition":"withdrawn","fire_id":null,"replayed":false})),
        ],
    );
    for (op, reply) in [
        ("sink.wait_resolve", json!({"resolved":1,"replayed":false})),
        ("sink.notice.send", json!({})),
        ("sink.notice.resolve", json!({})),
        (
            "board.waits_on_me",
            json!({"items":[],"next_cursor":null,"page_cap":16}),
        ),
        ("work.unsettled", json!({"items":[]})),
    ] {
        wire.fake.enqueue(op, vec![Ok(reply)]);
    }
    wire.fake.enqueue("board.read", vec![Ok(json!({})); 3]);
    wire.fake
        .enqueue("agent.fleet_identity", vec![Ok(workspace_fleet())]);
    let rt = runtime(&dir, &wire);
    let agent = seed(
        &rt,
        "agent-flow",
        AGENT,
        json!({
            "audience":{"kind":"agent","id":AGENT},
            "sinks":[{"agent":"$audience","digest_max":"piggyback"},
                {"kind":"room","room_id":"rm_fleet","mentions":[]},
                {"kind":"notice","severity_max":"attention"}],
            "ops":[{"module":"prefrontal","op":"board.read"}],"board_read":["$audience"],
        }),
        false,
    );
    let operator = seed(
        &rt,
        "operator-flow",
        "operator",
        json!({
            "audience":{"kind":"global"},"sinks":[{"kind":"wait"}],
            "ops":[{"module":"prefrontal","op":"work.unsettled"}],
        }),
        false,
    );
    let instance = seed(
        &rt,
        "instance-flow",
        AGENT,
        json!({"board":[{"agent":AGENT,"title":"Work"}]}),
        true,
    );
    let workspace = seed(
        &rt,
        "workspace-flow",
        AGENT,
        json!({
            "audience":{"kind":"workspace","id":"synapse"},"status":["$audience"],
        }),
        false,
    );
    let board_workspace = seed(
        &rt,
        "workspace-board-flow",
        AGENT,
        board_audience(json!({"kind":"workspace","id":"synapse"})),
        false,
    );
    let board_global = seed(
        &rt,
        "global-board-flow",
        "operator",
        board_audience(json!({"kind":"global"})),
        false,
    );
    let board_waits = seed(
        &rt,
        "agent-waits-flow",
        AGENT,
        json!({"audience":{"kind":"agent","id":AGENT},
            "ops":[{"module":"prefrontal","op":"board.waits_on_me"}]}),
        false,
    );
    let authority: Arc<dyn Transport> = wire.clone();
    rt.start_flow_scope_authority(&authority);
    assert!(
        !ScopePublisher::default().reconcile(&rt, &*wire),
        "{:?}",
        rt.flow_scope_issues()
    );

    let primitive = CallKind::Primitive;
    let carrier = |op: &str| CallKind::Op {
        module: "prefrontal".into(),
        op: op.into(),
    };
    let mut vectors = BTreeMap::new();
    for (file, flow, manifest, kind, args, expected_agent) in [
        (
            "digest",
            "agent-flow",
            &agent,
            primitive(SinkDigest),
            json!({"agent":"SYNAPSE","action":"piggyback","item":{"title":"Example","body":"Synthetic digest."}}),
            Some(AGENT),
        ),
        (
            "digest-withdraw",
            "agent-flow",
            &agent,
            primitive(SinkDigest),
            json!({"agent":AGENT,"withdraw":true,"options":{"replace_key":"daily-example"}}),
            Some(AGENT),
        ),
        (
            "board-write",
            "instance-flow",
            &instance,
            primitive(SinkBoard),
            json!({"agent":AGENT,"operation":{"op":"append","text":"Example task"}}),
            Some(AGENT),
        ),
        (
            "wait-resolve",
            "operator-flow",
            &operator,
            primitive(SinkWaitResolve),
            json!({"outcome":"met","note":"Checks passed"}),
            None,
        ),
        (
            "room-post",
            "agent-flow",
            &agent,
            primitive(SinkRoomPost),
            json!({"room_id":"rm_fleet","text":"Example post","mentions":[]}),
            Some(AGENT),
        ),
        (
            "notice-send",
            "agent-flow",
            &agent,
            primitive(SinkNoticeSend),
            json!({"key":"example","title":"Example notice","severity":"attention"}),
            Some(AGENT),
        ),
        (
            "notice-resolve",
            "agent-flow",
            &agent,
            primitive(SinkNoticeResolve),
            json!({"key":"example","resolution":"Done"}),
            Some(AGENT),
        ),
        (
            "status",
            "workspace-flow",
            &workspace,
            primitive(SinkStatus),
            json!({"agent":AGENT,"value":"Ready"}),
            None,
        ),
        (
            "board-read",
            "agent-flow",
            &agent,
            carrier("board.read"),
            json!({"agent":AGENT}),
            Some(AGENT),
        ),
        (
            "board-read-workspace",
            "workspace-board-flow",
            &board_workspace,
            carrier("board.read"),
            json!({}),
            None,
        ),
        (
            "board-read-global",
            "global-board-flow",
            &board_global,
            carrier("board.read"),
            json!({}),
            None,
        ),
        (
            "board-waits-on-me",
            "agent-waits-flow",
            &board_waits,
            carrier("board.waits_on_me"),
            json!({"limit":16}),
            Some(AGENT),
        ),
        (
            "work-unsettled",
            "operator-flow",
            &operator,
            carrier("work.unsettled"),
            json!({}),
            None,
        ),
    ] {
        let body = capture(&rt, &wire, flow, manifest, file, kind, args);
        let audience = match file {
            "board-read" => Some(json!({"agents":[AGENT]})),
            "board-read-workspace" => Some(json!({"agents":["agent_alpha","agent_zeta"]})),
            "board-read-global" => Some(json!({"all":true})),
            _ => None,
        };
        assert_eq!(body.get("audience"), audience.as_ref(), "{file}");
        let identity = body.get("stamp").unwrap_or(&body);
        let scopes = wire.scopes.lock().unwrap();
        let attr = &scopes
            .iter()
            .find(|record| record.attributes.flow_id.as_deref() == Some(flow))
            .expect("registered scope for run")
            .attributes;
        assert_eq!(
            identity["flow_id"].as_str(),
            attr.flow_id.as_deref(),
            "{file}"
        );
        assert_eq!(
            identity["flow_version"].as_u64(),
            attr.flow_version,
            "{file}"
        );
        assert_eq!(
            identity["flow_install_id"].as_str(),
            attr.flow_install_id.as_deref(),
            "{file}"
        );
        assert_eq!(
            identity["code_hash"].as_str(),
            attr.flow_code_hash.as_deref(),
            "{file}"
        );
        assert_eq!(
            identity.get("agent_id"),
            expected_agent.map(Value::from).as_ref(),
            "{file}"
        );
        assert_eq!(
            identity.get("agent_id").and_then(Value::as_str),
            attr.agent_id.as_deref(),
            "{file}"
        );
        assert_eq!(
            identity["flow_install_id"],
            format!("install-{flow}"),
            "{file}"
        );
        vectors.insert(format!("{file}.json"), format!("{body}\n"));
    }
    assert_eq!(
        wire.fake
            .calls_to("entorhinal", "agent.fleet_identity")
            .len(),
        1
    );
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-sink-identity-v1");
    let readme = std::fs::read_to_string(root.join("README.md")).unwrap();
    let sums = std::iter::once(("README.md", &readme))
        .chain(vectors.iter().map(|(name, bytes)| (name.as_str(), bytes)))
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>();
    vectors.insert("SHA256SUMS".into(), sums);
    if std::env::var_os("BASAL_WRITE_VECTORS").as_deref() == Some(std::ffi::OsStr::new("1")) {
        let output =
            std::env::var_os("BASAL_VECTOR_OUTPUT_DIR").map_or_else(|| root.clone(), Into::into);
        std::fs::create_dir_all(&output).unwrap();
        for (name, bytes) in &vectors {
            std::fs::write(output.join(name), bytes).unwrap();
        }
    } else {
        for (name, bytes) in &vectors {
            assert_eq!(
                std::fs::read_to_string(root.join(name)).unwrap(),
                *bytes,
                "{name}"
            );
        }
    }
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn legacy_sink_intent_replays_without_adding_identity() {
    let dir = common::scratch("legacy-sink-identity");
    let wire = Wire::new();
    let rt = runtime(&dir, &wire);
    let flow = "legacy-flow";
    let run = "legacy-run";
    let manifest = seed(&rt, flow, AGENT, json!({"status":[AGENT]}), false);
    rt.fixture_run(run, flow, 1, SCRIPT, &manifest, State::new(common::T0))
        .unwrap();
    let body = json!({"flow_id":flow,"flow_version":1,"agent":AGENT,"text":"Ready",
        "ttl_ms":1800000,"revision":common::T0});
    let frozen = JsonText::new(body.to_string()).unwrap();
    rt.fixture_append(
        run,
        Body::Intent(Intent {
            call: CallIdentity::new(
                HostCall {
                    position: 0,
                    kind: CallKind::Primitive(Primitive::SinkStatus),
                    args: JsonText::new(json!({"agent":AGENT,"value":"Ready"}).to_string())
                        .unwrap(),
                },
                basal_core::StoredClass::KeyedMutation,
            ),
            idempotency_key: Some(basal_core::ids::idempotency_key(flow, run, 0)),
            frozen_request: frozen.clone(),
            audit_at: common::T0,
            attempts: 1,
            dispatch_count_window: None,
            reservation: None,
        }),
    )
    .unwrap();
    rt.store().cut();
    drop(rt);

    let rt = runtime(&dir, &wire);
    let activation = rt.fixture_activation(run).unwrap();
    let pending = activation.recover_dispatches().unwrap();
    assert_eq!(pending.len(), 1);
    pending.into_iter().next().unwrap().send().unwrap();
    assert_eq!(
        rt.fixture_call_state(run, 0)
            .unwrap()
            .intent
            .unwrap()
            .frozen_request,
        frozen
    );
    let sent = wire.fake.calls("sink.status");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["params"].to_string(), frozen.as_str());
    drop(activation);
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn digest_names_the_flow_only_for_a_core_that_accepts_the_field() {
    use basal_host::core_host::FLOW_DIGEST_TITLE_V1;

    let dir = common::scratch("digest-title");
    let wire = Wire::new();
    let stored = json!({"disposition":"stored","fire_id":"wf_1","replayed":false});
    wire.fake.enqueue(
        "sink.digest",
        vec![
            Ok(stored.clone()),
            Ok(stored.clone()),
            Ok(json!({"disposition":"withdrawn","fire_id":null,"replayed":false})),
            Ok(stored.clone()),
            Ok(stored),
        ],
    );
    let rt = runtime(&dir, &wire);
    let sinks = json!([{"agent":"$audience","digest_max":"piggyback"}]);
    let audience = json!({"kind":"agent","id":AGENT});
    let titled = seed(
        &rt,
        "titled-flow",
        AGENT,
        json!({"title":"Board reminders","audience":audience,"sinks":sinks}),
        false,
    );
    let untitled = seed(
        &rt,
        "untitled-flow",
        AGENT,
        json!({"audience":audience,"sinks":sinks}),
        false,
    );
    let digest = CallKind::Primitive(Primitive::SinkDigest);
    let write = json!({"agent":AGENT,"action":"piggyback",
        "item":{"title":"Example","body":"Synthetic digest."}});
    let send = |flow, manifest: &str, run, args: &Value| {
        capture(
            &rt,
            &wire,
            flow,
            manifest,
            run,
            digest.clone(),
            args.clone(),
        )
    };

    let old_core = send("titled-flow", &titled, "old-core", &write);
    assert!(old_core.get("flow_title").is_none());

    set_core_capability(&wire.fake, FLOW_DIGEST_TITLE_V1, true);
    let named = send("titled-flow", &titled, "digest-title", &write);
    assert_eq!(named["flow_title"], "Board reminders");
    let sample = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-digest-title-v1/request.json");
    assert_eq!(
        format!("{named}\n"),
        std::fs::read_to_string(sample).unwrap()
    );
    let withdraw = json!({"agent":AGENT,"withdraw":true,"options":{"replace_key":"daily"}});
    let withdrawn = send("titled-flow", &titled, "withdrawal", &withdraw);
    assert!(withdrawn.get("flow_title").is_none());
    let unnamed = send("untitled-flow", &untitled, "no-title", &write);
    assert!(unnamed.get("flow_title").is_none());

    // Core was replaced by an older build after the request was frozen.
    set_core_capability(&wire.fake, FLOW_DIGEST_TITLE_V1, false);
    let host = CoreHost::new(wire.clone());
    host.dispatch(&call(Primitive::SinkDigest, named.clone()))
        .unwrap();
    let mut expected = named;
    expected.as_object_mut().unwrap().remove("flow_title");
    assert_eq!(
        wire.fake.calls("sink.digest").last().unwrap()["params"],
        expected
    );
    rt.quiesce();
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn digest_uses_the_bound_instance_title_only_for_a_private_owner_delivery() {
    use basal_host::core_host::FLOW_DIGEST_TITLE_V1;

    // A broadcast calls the sink with a concrete recipient on each delivery,
    // even when the recipient happens to be the owner.
    for (broadcast, grant, target, title) in [
        (false, "$self", "$self", "Order replacement filters"),
        (true, "$audience", AGENT, "Reminder"),
    ] {
        let dir = common::scratch("digest-instance-title");
        let wire = Wire::new();
        set_core_capability(&wire.fake, FLOW_DIGEST_TITLE_V1, true);
        wire.fake.enqueue(
            "sink.digest",
            vec![Ok(
                json!({"disposition":"stored","fire_id":"wf_1","replayed":false}),
            )],
        );
        let rt = runtime(&dir, &wire);
        let flow = "fixture-reminder-instance";
        let mut grants = json!({
            "id":"cortexkit--flow-remind-at","title":"Reminder",
            "params":{"note":{"type":"string","max_bytes":100}},
            "template":{"max_per_agent":1,"max_lifetime":"1d"},
            "sinks":[{"agent":grant,"digest_max":"wake"}],
        });
        if broadcast {
            grants["audience"] = json!({"kind":"global"});
        }
        seed(&rt, flow, AGENT, grants, true);
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE template_instances SET params=?2 WHERE flow_id=?1",
                    params![
                        flow,
                        json!({"note":" Order replacement  filters "}).to_string()
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        let input =
            JsonText::new(json!({"params":{"note":"Not the instance title"}}).to_string()).unwrap();
        let basal_core::Admission::Admitted { run_id } =
            rt.admit_trigger(flow, "title", input).unwrap()
        else {
            panic!("reminder fixture was not admitted");
        };
        let activation = rt.fixture_activation(&run_id).unwrap();
        let call = HostCall {
            position: 0,
            kind: CallKind::Primitive(Primitive::SinkDigest),
            args: JsonText::new(
                json!({"agent":target,"action":"wake",
                "item":{"title":"A digest item","body":"A synthetic message"}})
                .to_string(),
            )
            .unwrap(),
        };
        let dispatch = match activation.issue(call).unwrap() {
            Issued::Dispatch(dispatch) => dispatch,
            Issued::Reply(reply) => panic!("digest was refused (broadcast={broadcast}): {reply:?}"),
            Issued::Pending => panic!("digest unexpectedly pending (broadcast={broadcast})"),
        };
        dispatch.send().unwrap();
        let sent = wire.fake.calls("sink.digest");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["params"]["flow_title"], title);
        assert_eq!(sent[0]["params"]["item"]["title"], "A digest item");
        drop(activation);
        rt.quiesce();
        drop(rt);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
