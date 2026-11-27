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
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

const SCRIPT: &str = "return 1;";
const AGENT: &str = "ag_synapse";

struct Wire {
    fake: Arc<Fake>,
    scopes: Mutex<Vec<ScopeRecord>>,
    scoped: Mutex<Vec<(String, String)>>,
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
                    {"name":"board.read","kind":"query"},{"name":"work.unsettled","kind":"query"}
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
        true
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
        tx.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('approvals_import_done','1')", [])?;
        if instance {
            tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                VALUES('parent',1,?1,?2,?3,0)", params![SCRIPT, manifest_text, hash.as_slice()])?;
            tx.execute("INSERT INTO package_approvals(package,version,state,code_hash,install_id)
                VALUES('parent',1,'approved',?1,'install-parent')", [hash.as_slice()])?;
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package)
                VALUES(?1,?2,1,0,'parent')", params![flow, author])?;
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
    let carrier = matches!(kind, CallKind::Op { .. });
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
    if carrier {
        assert_eq!(scoped.len(), scoped_count, "{file} is unscoped");
    } else {
        assert_eq!(
            &scoped[scoped_count..],
            &[(flow_route_key(flow, 1), op)],
            "{file} is flow-scoped"
        );
    }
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
        ("board.read", json!({})),
        ("work.unsettled", json!({"items":[]})),
    ] {
        wire.fake.enqueue(op, vec![Ok(reply)]);
    }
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
            "work-unsettled",
            "operator-flow",
            &operator,
            carrier("work.unsettled"),
            json!({}),
            None,
        ),
    ] {
        let body = capture(&rt, &wire, flow, manifest, file, kind, args);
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
