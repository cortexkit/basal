//! `restore.here` inventory, admission, limits and non-disclosure contracts.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use basal_core::test_support::logs::CapturedLogs;
use basal_module::caller::Caller;
use basal_module::manifest::{OPERATIONS, manifest};
use basal_module::serve::BasalHandler;
use rusqlite::Transaction;
use serde_json::{Value, json};
use subc_protocol::manifest::ManagementOperationKind;
use subc_protocol::peer::{OperatorApp, RouteBindPeer};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, PROTOCOL_VERSION, Principal, Priority, RouteTarget,
};
use subc_transport::auth::authenticate_server;
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

const FONSO_A: &str = "agent_00000000000000a1";
const FONSO_B: &str = "agent_00000000000000b2";

fn opaque_ids(names: &[&str]) -> Vec<String> {
    use sha2::{Digest, Sha256};
    let mut ids: Vec<_> = names
        .iter()
        .map(|name| {
            let bytes = format!("basal/restore/automation/v1\0{name}");
            format!("{:x}", Sha256::digest(bytes))
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn seed_approved(tx: &Transaction<'_>, id: &str, owner: &str) {
    tx.execute(
        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
         VALUES (?1,?2,'enabled',1,1)",
        rusqlite::params![id, owner],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
         VALUES (?1,1,zeroblob(32),'{}','return 1',?2,'approved',1,'fixture-ref')",
        rusqlite::params![id, owner],
    )
    .unwrap();
}

fn seed_pending(tx: &Transaction<'_>, id: &str, author: &str) {
    tx.execute(
        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
         VALUES (?1,NULL,'enabled',NULL,1)",
        [id],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
         VALUES (?1,1,zeroblob(32),'{}','return 1',?2,'validated',1)",
        rusqlite::params![id, author],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at)
         VALUES (?1,?2,1,zeroblob(32),?3,'{}','pending',1)",
        rusqlite::params![format!("card-{id}-1"), id, author],
    )
    .unwrap();
}

#[test]
fn manifest_and_docs_declare_a_local_query_only() {
    let matches: Vec<_> = OPERATIONS
        .iter()
        .filter(|(name, _, _)| *name == "restore.here")
        .collect();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].1, ManagementOperationKind::Query);

    let m = manifest();
    let flow_ops = m.flow_operations.as_ref().expect("flow_operations set");
    assert!(!flow_ops.iter().any(|op| op == "restore.here"));
    let value = serde_json::to_value(&m).unwrap();
    assert!(
        value["operation_titles"].get("restore.here").is_none(),
        "restore.here must not get a user-facing operation title"
    );
    let phone = value["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap();
    assert!(phone.iter().all(|entry| entry["name"] != "restore.here"));

    let docs = include_str!("../../../docs/ops.md");
    assert!(docs.contains("## restore.here\n"));
    for key in [
        "here_unreadable",
        "here_too_large",
        "ids_sha256",
        "basal/restore/automation/v1",
    ] {
        assert!(docs.contains(key), "docs/ops.md omits {key}");
    }
}

#[test]
fn module_dispatch_handles_empty_pending_fonso_and_refuses_other_callers() {
    let f = common::fixture("restore-here-dispatch", common::Options::default());
    let call_local = |params: Value| f.module.handle(&Caller::Local, "restore.here", params);
    assert_eq!(call_local(json!({})).unwrap(), json!({"here_now":[]}));

    common::install(
        &f,
        &Caller::Local,
        "return 1;",
        &common::events_manifest("flow-local-pending"),
    );
    common::install_approved(
        &f,
        &Caller::Operator,
        "return 1;",
        &common::events_manifest("flow-op-approved"),
    );
    common::install_approved(
        &f,
        &common::agent("SYNAPSE"),
        "return 1;",
        &common::events_manifest("flow-fonso-approved"),
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            seed_pending(tx, "flow-fonso-pending", FONSO_A);
            Ok(())
        })
        .unwrap();

    let reply = call_local(json!({})).unwrap();
    let ids = opaque_ids(&[
        "flow-local-pending",
        "flow-op-approved",
        "flow-fonso-approved",
        "flow-fonso-pending",
    ]);
    assert_eq!(
        reply,
        json!({"here_now":[{"what":"automations","count":4,"ids":ids}]})
    );

    let now = f.module.rt.config().clock.now_ms();
    let full = f
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(basal_core::restore_inventory::read_restore_loss_inventory(
                conn, now,
            ))
        })
        .unwrap()
        .unwrap();
    assert_eq!(full.ids, ids);

    for params in [
        Value::Null,
        json!([]),
        json!(1),
        json!(""),
        json!(true),
        json!({"flow_id":"flow-local-pending"}),
        json!({"extra":1}),
    ] {
        let err = call_local(params).unwrap_err();
        assert_eq!(err.code, "invalid_params", "{err}");
        assert!(!err.message.contains("flow-local-pending"));
    }

    let callers = [
        Caller::Operator,
        Caller::OperatorApp,
        Caller::Core,
        Caller::Module {
            module_id: "entorhinal".into(),
        },
        common::agent("SYNAPSE"),
        Caller::Other("unverified".into()),
    ];
    for caller in callers {
        let err = f
            .module
            .handle(&caller, "restore.here", json!({}))
            .unwrap_err();
        assert_eq!(err.code, "not_permitted", "{}: {err}", caller.label());
        assert!(!err.message.contains(FONSO_A));
    }
}

#[test]
fn five_thousand_ids_fit_and_large_rows_commit_to_all_ids() {
    let f = common::fixture("restore-here-too-many", common::Options::default());
    f.module
        .rt
        .store()
        .write(|tx| {
            for i in 0..1000 {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,approved_version,created_at)
                     VALUES (?1,'local:unverified',1,1)",
                    [format!("flow_{i:04}")],
                )?;
            }
            Ok(())
        })
        .unwrap();

    let ok = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    assert_eq!(ok["here_now"][0]["count"], 1000);
    let row = &ok["here_now"][0];
    assert_eq!(row["ids"].as_array().unwrap().len(), 200);
    // Computed with Python's hashlib, independently of the Rust writer.
    assert_eq!(
        row["ids"][199],
        "2f2a6e40019d7f0e863daab53a8c3631d49bda9fb2fce1dea626d6ddda625f53"
    );
    assert_eq!(
        row["ids_sha256"],
        "70f3ba4b18922d674e5c48c71cefaf121aa0ec6a05522e955a721a852fd9de47"
    );
    cortexkit_restore::run::HereReply::from_value(ok.clone()).unwrap();
    let line_bytes = serde_json::to_vec(&ok).unwrap().len() + 1;
    assert!(line_bytes <= 65_536, "1000 short ids fit: {line_bytes}");

    f.module
        .rt
        .store()
        .write(|tx| {
            for i in 1000..5000 {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,approved_version,created_at)
                     VALUES (?1,'local:unverified',1,1)",
                    [format!("flow_{i:04}")],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let large = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    let large_row = &large["here_now"][0];
    assert_eq!(large_row["count"], 5000);
    assert_eq!(large_row["ids"].as_array().unwrap().len(), 200);
    assert_ne!(large_row["ids_sha256"], row["ids_sha256"]);
    let line_bytes = serde_json::to_vec(&large).unwrap().len() + 1;
    assert!(line_bytes <= 65_536, "5000 ids fit: {line_bytes}");
    cortexkit_restore::run::HereReply::from_value(large).unwrap();
}

#[test]
fn ownership_indeterminate_and_store_errors_stay_separate_and_recover() {
    let f = common::fixture("restore-here-unreadable", common::Options::default());
    f.module
        .rt
        .store()
        .write(|tx| {
            seed_approved(tx, "flow-good", "local:unverified");
            Ok(())
        })
        .unwrap();
    let baseline = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    assert_eq!(
        baseline,
        json!({"here_now":[{"what":"automations","count":1,"ids":[
            "cf175f20a5159ae335e05945b67c3dcfd529f72fedb106a89deadaeab76ca793"
        ]}]})
    );

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at) VALUES ('flow-ambiguous',1)",
                [],
            )?;
            for (v, author) in [(1, "operator"), (2, FONSO_A)] {
                tx.execute(
                    "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
                     VALUES ('flow-ambiguous',?1,zeroblob(32),'{}','return 1',?2,'superseded',1,'ref')",
                    rusqlite::params![v, author],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let indeterminate = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    assert_eq!(
        indeterminate,
        json!({"here_now":[],"refused":{"code":"here_unreadable"}})
    );

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("DELETE FROM installs WHERE flow_id='flow-ambiguous'", [])?;
            tx.execute("DELETE FROM flows WHERE flow_id='flow-ambiguous'", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.module
            .handle(&Caller::Local, "restore.here", json!({}))
            .unwrap(),
        baseline,
        "recovers once ownership is unambiguous again"
    );

    let view: String = f
        .module
        .rt
        .store()
        .write(|tx| {
            let sql = tx.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='agent_move_flow_agents'",
                [],
                |row| row.get(0),
            )?;
            tx.execute_batch("DROP VIEW agent_move_flow_agents")?;
            Ok(sql)
        })
        .unwrap();
    for _ in 0..2 {
        let err = f
            .module
            .handle(&Caller::Local, "restore.here", json!({}))
            .unwrap_err();
        assert_eq!(err.code, "store_failure");
        assert_eq!(
            err.message,
            "restore.here could not read local automation records"
        );
        assert!(!err.message.contains("agent_move_flow_agents"));
    }
    f.module
        .rt
        .store()
        .write(|tx| Ok(tx.execute_batch(&view)?))
        .unwrap();
    assert!(
        f.module
            .handle(&Caller::Local, "flow.list", json!({}))
            .is_ok(),
        "store_failure on restore.here latched a fatal store error"
    );
}

#[test]
fn live_here_refuses_a_missing_outgoing_queue() {
    let f = common::fixture("restore-here-missing-queue", common::Options::default());
    let store = f.module.rt.store();
    for sql in [
        "ALTER TABLE outbox RENAME COLUMN delivered_at TO unknown",
        "DROP TABLE outbox",
    ] {
        store
            .write(|tx| {
                tx.execute_batch(sql)?;
                Ok(())
            })
            .unwrap();
        let reply = f
            .module
            .handle(&Caller::Local, "restore.here", json!({}))
            .unwrap();
        assert_eq!(
            reply,
            json!({"here_now":[],"refused":{"code":"here_unreadable"}})
        );
    }
}

#[test]
fn replies_and_logs_never_disclose_fonso_or_flow_details() {
    let f = common::fixture("restore-here-privacy", common::Options::default());
    f.module
        .rt
        .store()
        .write(|tx| {
            seed_approved(tx, "flow_ownerless_visible", "local:unverified");
            tx.execute(
                "UPDATE installs SET manifest=?2,script=?3 WHERE flow_id=?1",
                rusqlite::params![
                    "flow_ownerless_visible",
                    json!({"title":"OwnerlessTitleMarker77","notes":"OwnerlessNotesMarker77","params":{"path":"/private/marker/path"}}).to_string(),
                    "const secret = 'OwnerlessScriptMarker77';",
                ],
            )?;
            seed_approved(tx, "flow_fonso_hidden_marker77", FONSO_A);
            tx.execute(
                "UPDATE installs SET manifest=?1 WHERE flow_id='flow_fonso_hidden_marker77'",
                [json!({"title":"FonsoTitleMarker77"}).to_string()],
            )?;
            seed_pending(tx, "flow_fonso_pending_hidden", FONSO_B);
            Ok(())
        })
        .unwrap();

    let logs = CapturedLogs::all_threads();
    let ok = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    let wrong_caller = f
        .module
        .handle(&Caller::Operator, "restore.here", json!({}))
        .unwrap_err();
    let bad_params = f
        .module
        .handle(
            &Caller::Local,
            "restore.here",
            json!({"ParamNameMarker77":"ParamValueMarker77"}),
        )
        .unwrap_err();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at) VALUES ('flow-ambiguous-privacy',1)",
                [],
            )?;
            for (v, author) in [(1, "operator"), (2, FONSO_A)] {
                tx.execute(
                    "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
                     VALUES ('flow-ambiguous-privacy',?1,zeroblob(32),'{}','return 1',?2,'superseded',1,'ref')",
                    rusqlite::params![v, author],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let indeterminate = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "DELETE FROM installs WHERE flow_id='flow-ambiguous-privacy'",
                [],
            )?;
            tx.execute(
                "DELETE FROM flows WHERE flow_id='flow-ambiguous-privacy'",
                [],
            )?;
            tx.execute_batch("DROP VIEW agent_move_flow_agents")?;
            Ok(())
        })
        .unwrap();
    let store_err = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap_err();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch(
                "CREATE VIEW agent_move_flow_agents AS
                 SELECT flow_id, owner AS agent_id FROM flows WHERE owner IS NOT NULL
                 UNION ALL
                 SELECT f.flow_id, MIN(i.author) FROM flows f JOIN installs i USING (flow_id)
                 WHERE f.owner IS NULL GROUP BY f.flow_id HAVING COUNT(DISTINCT i.author) = 1;",
            )?;
            Ok(())
        })
        .unwrap();
    let recovered = f
        .module
        .handle(&Caller::Local, "restore.here", json!({}))
        .unwrap();

    let captured_logs = {
        let events = logs.0.lock().unwrap();
        events
            .iter()
            .map(|(_, fields)| fields.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    drop(logs);

    assert_eq!(ok, recovered);
    assert_eq!(
        ok,
        json!({"here_now":[{"what":"automations","count":3,"ids":opaque_ids(&[
            "flow_ownerless_visible", "flow_fonso_hidden_marker77", "flow_fonso_pending_hidden"
        ])}]})
    );
    assert_eq!(
        indeterminate,
        json!({"here_now":[],"refused":{"code":"here_unreadable"}})
    );
    assert_eq!(store_err.code, "store_failure");
    assert_eq!(
        ok.as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        ["here_now".to_owned()].into_iter().collect()
    );
    assert_eq!(
        ok["here_now"][0]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        ["count", "ids", "what"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    );

    let replies = [
        serde_json::to_string(&ok).unwrap(),
        serde_json::to_string(&indeterminate).unwrap(),
        format!("{store_err:?}"),
        format!("{wrong_caller:?}"),
        format!("{bad_params:?}"),
    ]
    .join("\n");

    assert_eq!(wrong_caller.code, "not_permitted");
    assert_eq!(bad_params.code, "invalid_params");

    for secret in [
        FONSO_A,
        FONSO_B,
        "SYNAPSE",
        "flow_fonso_hidden_marker77",
        "flow_fonso_pending_hidden",
        "OwnerlessTitleMarker77",
        "FonsoTitleMarker77",
        "OwnerlessNotesMarker77",
        "OwnerlessScriptMarker77",
        "/private/marker/path",
        "ParamNameMarker77",
        "ParamValueMarker77",
        "flow_ownerless_visible",
    ] {
        assert!(!replies.contains(secret), "reply leaked {secret}");
        assert!(!captured_logs.contains(secret), "logs leaked {secret}");
    }
}

// ---- full management transport routing -------------------------------------

struct RecordingTransport {
    calls: Arc<Mutex<Vec<String>>>,
}

impl basal_host::transport::Transport for RecordingTransport {
    fn catalog(&self) -> Result<Value, basal_host::transport::WireError> {
        self.calls.lock().unwrap().push("catalog".into());
        Ok(json!({"generation":1,"modules":[]}))
    }

    fn management(
        &self,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, basal_host::transport::WireError> {
        self.calls.lock().unwrap().push(format!("{module}.{op}"));
        Ok(
            basal_module::unconfigured::no_waiting_reply(module, op, &params)
                .unwrap_or_else(|| json!({"ok":true})),
        )
    }

    fn tool(
        &self,
        module: &str,
        name: &str,
        _: Value,
        _: &str,
    ) -> Result<Value, basal_host::transport::WireError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("tool:{module}.{name}"));
        Err(basal_host::transport::WireError::NeverSent(
            "unexpected tool call".into(),
        ))
    }
}

fn frame_flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

async fn send_request(stream: &mut TcpStream, channel: u16, epoch: u32, corr: u64, body: &Value) {
    let bytes = serde_json::to_vec(body).unwrap();
    let frame = Frame::build(
        FrameType::Request,
        frame_flags(),
        channel,
        epoch,
        corr,
        bytes,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

/// Returns the reply's type, body bytes, and raw byte count, ignoring unrelated
/// control frames (such as health traffic) on other correlations.
async fn read_reply(stream: &mut TcpStream, corr: u64) -> (FrameType, Vec<u8>, usize) {
    loop {
        let frame = read_frame(stream)
            .await
            .expect("read frame")
            .expect("module connection still open");
        if frame.header.corr == corr {
            let len = frame.body.len();
            return (frame.header.ty, frame.body.to_vec(), len);
        }
    }
}

struct RouteSpec {
    target: RouteTarget,
    principal: Option<Principal>,
    scope: Option<ScopeStamp>,
    harness: &'static str,
    operator_app: bool,
}

impl RouteSpec {
    fn direct(target: RouteTarget) -> Self {
        Self {
            target,
            principal: Some(Principal::Direct),
            scope: None,
            harness: "ck",
            operator_app: false,
        }
    }

    fn principal(mut self, principal: Option<Principal>) -> Self {
        self.principal = principal;
        self
    }

    fn scope(mut self, scope: ScopeStamp) -> Self {
        self.scope = Some(scope);
        self
    }

    fn harness(mut self, harness: &'static str) -> Self {
        self.harness = harness;
        self
    }

    fn operator_app(mut self) -> Self {
        self.operator_app = true;
        self
    }
}

async fn bind_route(stream: &mut TcpStream, channel: u16, spec: &RouteSpec, corr: u64) {
    let mut value = serde_json::to_value(ModuleControlRequest::RouteBind {
        route_channel: channel,
        epoch: 1,
        target: spec.target.clone(),
        identity: BindIdentity::new(spec.harness, "session-restore"),
        principal: spec.principal.clone(),
        consumer_capabilities: None,
        role_versions: None,
        admission_facts: None,
        scope: spec.scope.clone(),
        call_mode: None,
    })
    .unwrap();
    if spec.operator_app {
        let peer = serde_json::to_value(
            RouteBindPeer::new().with_operator_app(Some(OperatorApp::new("alfonso-desktop", 4242))),
        )
        .unwrap();
        value
            .as_object_mut()
            .unwrap()
            .extend(peer.as_object().unwrap().clone());
    }
    send_request(stream, 0, 0, corr, &value).await;
    let (ty, _, _) = read_reply(stream, corr).await;
    assert_eq!(ty, FrameType::Response, "route {channel} bind accepted");
}

async fn call_wire(
    stream: &mut TcpStream,
    channel: u16,
    body: &Value,
    corr: u64,
) -> (FrameType, Value, usize) {
    send_request(stream, channel, 1, corr, body).await;
    let (ty, bytes, raw_len) = read_reply(stream, corr).await;
    let value = serde_json::from_slice(&bytes).expect("response body is JSON");
    (ty, value, raw_len)
}

fn head_scope(agent: &str) -> ScopeStamp {
    ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        "scope-restore-test",
        1,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
    .with_owner_authorized(true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire_replies_are_bare_objects_and_route_stamps_gate_access() {
    let dir = common::scratch("restore-here-wire");
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let connection_file = dir.join("subc-connection.json");
    let key = vec![0x3c; 32];
    let daemon_id = [0x7a; 16];
    write_atomic(
        &connection_file,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: address.ip().to_string(),
                port: address.port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "0.44.5".into(),
        },
    )
    .unwrap();

    let store_slot = Arc::new(Mutex::new(None::<Arc<basal_core::Store>>));
    let transport_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let slot_for_init = store_slot.clone();
    let transport_for_hosts = transport_calls.clone();

    let handler = BasalHandler::new(
        Box::new(|store_path: std::path::PathBuf| {
            let mut pool = common::pool_config(&common::Options::default());
            pool.warm_spares = 0;
            basal_module::module::ModuleConfig {
                dry_run: basal_module::dryrun::DryRunConfig::new(
                    store_path.parent().unwrap().join("dry-run"),
                ),
                store_path,
                pool,
                durability: basal_core::Durability::throwaway(),
                runtime: basal_core::Config {
                    clock: basal_core::Clock::manual(common::T0),
                    install_gate: basal_core::InstallGate::Off,
                    ..Default::default()
                },
                engine: Default::default(),
            }
        }),
        Box::new(move || basal_module::module::Hosts {
            transport: Arc::new(RecordingTransport {
                calls: transport_for_hosts.clone(),
            }),
            host: Arc::new(basal_host::mock::MockHost::new()),
            catalog: Arc::new(basal_host::MockCatalog::standard()),
            consent: Arc::new(basal_host::MockConsent::new()),
            hooks: Arc::new(basal_core::NoHooks),
        }),
    )
    .with_store_initializer(Box::new(move |store, _recovered| {
        store
            .write(|tx| {
                seed_approved(tx, "flow-route-ownerless", "local:unverified");
                seed_approved(tx, "flow-route-fonso", "agent_00000000feedface");
                Ok(())
            })
            .map_err(|e| e.to_string())?;
        *slot_for_init.lock().unwrap() = Some(store);
        Ok(())
    }));

    let slot_for_daemon = store_slot.clone();
    let calls_for_daemon = transport_calls.clone();
    let store_db_for_daemon = dir.join("data/store.db");
    let daemon = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(45), async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(&mut stream, &key, &daemon_id, "0.44.5", Duration::from_secs(5))
                .await
                .unwrap();
            let hello = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(hello.header.ty, FrameType::Hello);
            let storage = cortexkit_store_types::StorageDescriptor {
                module_id: "basal".into(),
                storage_namespace: "core".into(),
                isolation: cortexkit_store_types::Isolation::Module,
                backend: cortexkit_store_types::StorageBackend::Sqlite {
                    path: store_db_for_daemon.to_string_lossy().into_owned(),
                },
            };
            let ack = Frame::build(
                FrameType::HelloAck,
                frame_flags(),
                0,
                0,
                hello.header.corr,
                serde_json::to_vec(&json!({
                    "negotiated_ver":PROTOCOL_VERSION,
                    "subc_ops":[],
                    "subc_capabilities":[],
                    "storage":storage,
                    "machine_id":Value::Null,
                }))
                .unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &ack).await.unwrap();

            let mut corr = 1000u64;
            let next_corr = |c: &mut u64| {
                *c += 10;
                *c
            };
            loop {
                corr += 1;
                let health = ModuleControlRequest::HealthCheck {};
                send_request(
                    &mut stream,
                    0,
                    0,
                    corr,
                    &serde_json::to_value(health).unwrap(),
                )
                .await;
                let (ty, bytes, _) = read_reply(&mut stream, corr).await;
                assert_eq!(ty, FrameType::Response);
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                if body["status"] == "ok" {
                    break;
                }
            }
            calls_for_daemon.lock().unwrap().clear();

            let management = RouteTarget::ManagementSurface {
                module_id: "basal".into(),
            };
            let plain = json!({"method":"restore.here","params":{}});

            // A plain unscoped Direct management route gets the bare object.
            bind_route(
                &mut stream,
                10,
                &RouteSpec::direct(management.clone()),
                next_corr(&mut corr),
            )
            .await;
            let (ty, value, raw_len) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response, "{value}");
            assert_eq!(
                value,
                json!({"here_now":[{"what":"automations","count":2,"ids":opaque_ids(&[
                    "flow-route-fonso", "flow-route-ownerless"
                ])}]})
            );
            assert!(value.get("result").is_none());
            assert!(raw_len < 65_536);

            let store = slot_for_daemon.lock().unwrap().as_ref().unwrap().clone();
            store
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES
                         (1,'secret.revoke_flow_grants','private flow','private grant',9223372036854775807)",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
            let (ty, refused, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(refused, json!({
                "here_now": [],
                "refused": {"code": "undelivered", "values": {"module": {"id": "claustrum"}}}
            }));
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE outbox SET delivered_at=2 WHERE kind='secret.revoke_flow_grants'",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
            let (ty, settled, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(settled, value);

            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE flows SET removed=1,removed_by='operator' WHERE flow_id IN ('flow-route-ownerless','flow-route-fonso')",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
            let (ty, empty, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(empty, json!({"here_now":[]}));
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE flows SET removed=0,removed_by=NULL WHERE flow_id IN ('flow-route-ownerless','flow-route-fonso')",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();

            // Large inventories and unreadable replies are bare objects too.
            store
                .write(|tx| {
                    for i in 0..1000 {
                        tx.execute(
                            "INSERT INTO flows(flow_id,owner,approved_version,created_at)
                             VALUES (?1,'local:unverified',1,1)",
                            [format!("flow_extra_{i:04}")],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
            let (ty, large, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(large["here_now"][0]["count"], 1002);
            assert_eq!(large["here_now"][0]["ids"].as_array().unwrap().len(), 200);
            assert!(large.get("result").is_none());

            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE flows SET removed=1,removed_by='operator' WHERE flow_id LIKE 'flow_extra_%'",
                        [],
                    )?;
                    tx.execute(
                        "INSERT INTO flows(flow_id,created_at) VALUES ('flow_wire_ambiguous',1)",
                        [],
                    )?;
                    for (v, author) in [(1, "operator"), (2, "agent_00000000feedface")] {
                        tx.execute(
                            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
                             VALUES ('flow_wire_ambiguous',?1,zeroblob(32),'{}','return 1',?2,'superseded',1,'ref')",
                            rusqlite::params![v, author],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
            let (ty, indeterminate, _) =
                call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(
                indeterminate,
                json!({"here_now":[],"refused":{"code":"here_unreadable"}})
            );
            assert!(indeterminate.get("result").is_none());

            store
                .write(|tx| {
                    tx.execute(
                        "DELETE FROM installs WHERE flow_id='flow_wire_ambiguous'",
                        [],
                    )?;
                    tx.execute("DELETE FROM flows WHERE flow_id='flow_wire_ambiguous'", [])?;
                    Ok(())
                })
                .unwrap();
            let (ty, after_indeterminate, _) =
                call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(after_indeterminate, value);

            store
                .write(|tx| {
                    tx.execute_batch("DROP VIEW agent_move_flow_agents")?;
                    Ok(())
                })
                .unwrap();
            let (ty, store_err, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Error, "{store_err}");
            assert_eq!(store_err["code"], "store_failure");
            assert!(store_err.get("here_now").is_none());
            assert!(store_err.get("result").is_none());

            store
                .write(|tx| {
                    tx.execute_batch(
                        "CREATE VIEW agent_move_flow_agents AS
                         SELECT flow_id, owner AS agent_id FROM flows WHERE owner IS NOT NULL
                         UNION ALL
                         SELECT f.flow_id, MIN(i.author) FROM flows f JOIN installs i USING (flow_id)
                         WHERE f.owner IS NULL GROUP BY f.flow_id HAVING COUNT(DISTINCT i.author) = 1;",
                    )?;
                    Ok(())
                })
                .unwrap();
            let (ty, recovered, _) = call_wire(&mut stream, 10, &plain, next_corr(&mut corr)).await;
            assert_eq!(ty, FrameType::Response);
            assert_eq!(recovered, value);

            // Strict params on the wire, including omitted or null params.
            for bad in [
                json!({"method":"restore.here"}),
                json!({"method":"restore.here","params":Value::Null}),
                json!({"method":"restore.here","params":{"flow_id":"flow-route-ownerless"}}),
            ] {
                let (ty, err, _) = call_wire(&mut stream, 10, &bad, next_corr(&mut corr)).await;
                assert_eq!(ty, FrameType::Error, "{err}");
                assert_eq!(err["code"], "invalid_params");
                assert!(err.get("here_now").is_none());
            }

            // Other management queries keep their `result` envelope on this route.
            let (ty, listed, _) = call_wire(
                &mut stream,
                10,
                &json!({"method":"flow.list","params":{}}),
                next_corr(&mut corr),
            )
            .await;
            assert_eq!(ty, FrameType::Response);
            assert!(listed.get("result").is_some(), "{listed}");

            let reserved = |id: &str| {
                Some(Principal::Reserved {
                    module_id: id.into(),
                })
            };
            let worker_scope = ScopeStamp::new(
                Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "scope-worker-restore",
                1,
                ScopeKind::Worker,
            )
            .with_attributes(
                ScopeAttributes::new()
                    .with_agent_id(Some(FONSO_A.into()))
                    .with_run_id(Some("run-restore".into())),
            )
            .with_owner_authorized(true);
            let mut flow_scope = head_scope(FONSO_A);
            flow_scope.attributes = ScopeAttributes::new()
                .with_agent_id(Some(FONSO_A.into()))
                .with_flow_id(Some("flow-route-fonso".into()));

            let spec_cases: Vec<(&str, RouteSpec, &str)> = vec![
                (
                    "operator/phone-callosum",
                    RouteSpec::direct(management.clone())
                        .principal(reserved("callosum"))
                        .harness("callosum"),
                    "not_permitted",
                ),
                (
                    "core",
                    RouteSpec::direct(management.clone()).principal(reserved("prefrontal")),
                    "not_permitted",
                ),
                (
                    "module",
                    RouteSpec::direct(management.clone()).principal(reserved("entorhinal")),
                    "not_permitted",
                ),
                (
                    "unverified",
                    RouteSpec::direct(management.clone()).principal(Some(Principal::Unverified)),
                    "not_permitted",
                ),
                (
                    "no-principal",
                    RouteSpec::direct(management.clone()).principal(None),
                    "not_permitted",
                ),
                (
                    "fonso-head",
                    RouteSpec::direct(management.clone()).scope(head_scope(FONSO_A)),
                    "not_permitted",
                ),
                (
                    "worker-scope",
                    RouteSpec::direct(management.clone()).scope(worker_scope),
                    "not_permitted",
                ),
                (
                    "flow-scope",
                    RouteSpec::direct(management.clone()).scope(flow_scope),
                    "flow_scope_not_supported",
                ),
                (
                    "federated-scope",
                    RouteSpec::direct(management.clone()).scope(ScopeStamp::new(
                        Principal::Reserved {
                            module_id: "prefrontal".into(),
                        },
                        "fed-scope",
                        1,
                        ScopeKind::Federated,
                    )),
                    "not_permitted",
                ),
                (
                    "fed-phone-harness",
                    RouteSpec::direct(management.clone()).harness("fed-phone"),
                    "not_permitted",
                ),
                (
                    "fed-colon-harness",
                    RouteSpec::direct(management.clone()).harness("fed:0123456789abcdef"),
                    "not_permitted",
                ),
                (
                    "operator-app",
                    RouteSpec::direct(management.clone())
                        .harness("ckdesk")
                        .operator_app(),
                    "not_permitted",
                ),
                (
                    "phone-tool-surface",
                    RouteSpec::direct(RouteTarget::ToolProvider {
                        module_id: "basal".into(),
                    })
                    .harness("fed-phone"),
                    "tool_or_not_permitted",
                ),
                (
                    "tool-surface",
                    RouteSpec::direct(RouteTarget::ToolProvider {
                        module_id: "basal".into(),
                    }),
                    "tool_or_not_permitted",
                ),
                (
                    "catalog-service",
                    RouteSpec::direct(RouteTarget::InternalService {
                        module_id: "basal".into(),
                        service_id: basal_host::catalog_consumer::SERVICE_ID.into(),
                    }),
                    "unknown_method",
                ),
                (
                    "agent-data-service",
                    RouteSpec::direct(RouteTarget::InternalService {
                        module_id: "basal".into(),
                        service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
                    }),
                    "caller_forbidden",
                ),
            ];

            for (channel, (name, spec, expected)) in (20u16..).zip(spec_cases) {
                bind_route(&mut stream, channel, &spec, next_corr(&mut corr)).await;
                let (ty, refusal, _) =
                    call_wire(&mut stream, channel, &plain, next_corr(&mut corr)).await;
                assert_eq!(ty, FrameType::Error, "{name} reached restore.here: {refusal}");
                if expected != "tool_or_not_permitted" {
                    assert_eq!(refusal["code"], expected, "{name}: {refusal}");
                }
                assert!(refusal.get("here_now").is_none(), "{name}: {refusal}");
                assert!(refusal.get("result").is_none(), "{name}: {refusal}");
            }

            assert!(
                calls_for_daemon.lock().unwrap().is_empty(),
                "restore.here made service lookups: {:?}",
                calls_for_daemon.lock().unwrap()
            );

            let goodbye =
                Frame::build(FrameType::Goodbye, frame_flags(), 0, 0, 0, Vec::new()).unwrap();
            write_frame(&mut stream, &goodbye).await.unwrap();
        })
        .await
        .expect("fake daemon exchange timed out");
    });

    let (handle, serving) = tokio::time::timeout(
        Duration::from_secs(20),
        subc_client_rs::serve_with_handle(&connection_file, manifest(), handler.clone()),
    )
    .await
    .expect("serve_with_handle timed out")
    .unwrap();
    handler.start_registered(&handle);
    tokio::time::timeout(Duration::from_secs(50), serving)
        .await
        .expect("serving timed out")
        .expect("serve returned an error");
    daemon.await.expect("daemon task panicked");

    store_slot.lock().unwrap().take();
    let _ = std::fs::remove_dir_all(&dir);
}
