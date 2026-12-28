mod common;
#[path = "codemode_scope/replacement.rs"]
mod replacement;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use basal_host::routing::RoutingHost;
use basal_host::subc_catalog::SubcCatalog;
use basal_module::scope_connection::ScopeConnection;
use basal_module::serve::BasalHandler;
use serde_json::{Value, json};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

use basal_host::run_scope::{Open, Opened, Scope};
use basal_host::transport::{Transport, WireError};

struct CoreScopes(Arc<Mutex<Vec<Open>>>);
impl Transport for CoreScopes {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[]}))
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!(module, "prefrontal");
        match op {
            "codemode.run_scope.open" => {
                let request: Open = serde_json::from_value(params).unwrap();
                let session: u64 = request
                    .agent_id
                    .as_deref()
                    .unwrap()
                    .rsplit('-')
                    .next()
                    .unwrap()
                    .parse()
                    .unwrap();
                self.0.lock().unwrap().push(request.clone());
                Ok(serde_json::to_value(Opened {
                    tool_routes: Default::default(),
                    scope: Scope {
                        reference: "scope:wire".into(),
                        epoch: 19 + session,
                    },
                    expires_at_ms: request.expires_at_ms,
                    catalog: vec![],
                    omitted_providers: vec![],
                    preset: None,
                })
                .unwrap())
            }
            "codemode.run_scope.close" => Ok(json!({"closed":true,"already_closed":false})),
            _ => panic!("unexpected op {op}"),
        }
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unscoped tool")
    }
}

fn frame(kind: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) -> Frame {
    Frame::build(
        kind,
        Flags::new(false, Priority::Passive, false),
        channel,
        epoch,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

const MACHINE: &str = "0123456789abcdef0123456789abcdef";

struct Daemon {
    listener: TcpListener,
    info: ConnectionInfo,
    file: PathBuf,
}

impl Daemon {
    async fn listen(dir: &Path, session: u8) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let info = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![7; 32],
            daemon_id: [session; 16],
            pid: std::process::id(),
            daemon_ver: "0.44.5".into(),
        };
        let file = dir.join("connection.json");
        write_atomic(&file, &info).unwrap();
        Self {
            listener,
            info,
            file,
        }
    }

    async fn register(self, path: &Path, mut ack: Value) -> TcpStream {
        let (mut stream, _) = self.listener.accept().await.unwrap();
        authenticate_server(
            &mut stream,
            &self.info.key,
            &self.info.daemon_id,
            &self.info.daemon_ver,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        ack["negotiated_ver"] = json!(subc_protocol::PROTOCOL_VERSION);
        ack["storage"] = json!(cortexkit_store_types::StorageDescriptor {
            module_id: "basal".into(),
            storage_namespace: "core".into(),
            isolation: cortexkit_store_types::Isolation::Module,
            backend: cortexkit_store_types::StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        });
        write_frame(
            &mut stream,
            &frame(FrameType::HelloAck, 0, 0, hello.header.corr, ack),
        )
        .await
        .unwrap();
        stream
    }
}

async fn wait_until_ready(stream: &mut TcpStream) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let request = json!(ModuleControlRequest::HealthCheck {});
        write_frame(stream, &frame(FrameType::Request, 0, 0, 40, request))
            .await
            .unwrap();
        let health = read_frame(stream).await.unwrap().unwrap();
        assert_eq!(
            (health.header.ty, health.header.corr),
            (FrameType::Response, 40)
        );
        let body: Value = serde_json::from_slice(&health.body).unwrap();
        if body["status"] == "ok" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "module did not become ready: {body}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[test]
fn codemode_handler_attests_via_real_sdk_and_replaces_the_describe_connection() {
    // A single-thread executor makes an accidental block_on from handle()
    // fail, rather than letting a spare Tokio worker conceal the mistake.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = common::scratch("codemode-sdk-scope");
    let store_path = dir.join("data/basal.db");
    let connection = ScopeConnection::default();
    let host_connection = connection.clone();
    let descriptions = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (built, builds) = std::sync::mpsc::channel();
    let opens = Arc::new(Mutex::new(Vec::<Open>::new()));
    let host_opens = opens.clone();
    let handler = BasalHandler::new(
        Box::new(|store_path| {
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
                    ..Default::default()
                },
                engine: Default::default(),
            }
        }),
        Box::new(move || {
            built.send(()).unwrap();
            let transport = Arc::new(CoreScopes(host_opens.clone()));
            let catalog = Arc::new(SubcCatalog::new(transport.clone()));
            let ops = host_connection.module_ops(transport.clone(), catalog);
            let mock = Arc::new(basal_host::mock::MockHost::new());
            basal_module::module::Hosts {
                host: Arc::new(RoutingHost::new(ops, mock)),
                transport,
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            }
        }),
    )
    // Both sessions serve this one handler. The first ends with a GOODBYE,
    // which would now stop the module; keep it running so the second session
    // finds the same module and store.
    .keep_running_after_connection_end();
    // Choosing between copies of a computer changes only counts_since_ms. The third
    // connection says this computer regained its place after being replaced,
    // so the service must restart Automations before reusing its store.
    for session in 1..=3 {
        runtime.block_on(async {
            let daemon = Daemon::listen(&dir, session).await;
            let file = daemon.file.clone();
            let records = descriptions.clone();
            let path = store_path.clone();
            let run_opens = opens.clone();
            let daemon = tokio::spawn(async move {
                // A panicked handler may leave the socket open without replying.
                // Bound the daemon protocol too, not only the serving future.
                tokio::time::timeout(Duration::from_secs(60), async move {
                let mut stream = daemon.register(&path, json!({
                    "subc_ops": ["scope.describe"], "subc_capabilities": [],
                    "machine_id": MACHINE,
                    "counts_since_ms": 40 + session,
                    "counts_again_ms": if session == 3 { 42 } else { 37 }
                })).await;
                if session == 3 { return; }
                wait_until_ready(&mut stream).await;
                let bind = ModuleControlRequest::RouteBind {
                    route_channel: 7, epoch: 1,
                    target: subc_protocol::RouteTarget::ToolProvider { module_id: "basal".into() },
                    identity: subc_protocol::BindIdentity::new("test", "session"),
                    principal: Some(subc_protocol::Principal::Reserved { module_id: "prefrontal".into() }),
                    call_mode: None,
                    consumer_capabilities: None, role_versions: None, admission_facts: None, scope: Some(serde_json::from_value(json!({
                        "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"agent-scope","scope_epoch":7,"kind":"head",
                        "attributes":{"agent_id":format!("sdk-agent-{session}")},"owner_authorized":true
                    })).unwrap()),
                };
                write_frame(&mut stream, &frame(FrameType::Request, 0, 0, 41, serde_json::to_value(bind).unwrap())).await.unwrap();
                assert_eq!(read_frame(&mut stream).await.unwrap().unwrap().header.ty, FrameType::Response);
                let agent = format!("sdk-agent-{session}");
                write_frame(&mut stream, &frame(FrameType::Request, 7, 1, 99, json!({
                    "name":"codemode", "arguments": {"code":"return 1;"}, "call_key":format!("sdk-call-{session}")
                }))).await.unwrap();
                let describe = read_frame(&mut stream).await.unwrap().unwrap();
                assert_eq!(describe.header.channel, 0);
                let id = run_opens.lock().unwrap().last().unwrap().run_id.clone();
                let body: Value = serde_json::from_slice(&describe.body).unwrap();
                assert_eq!(body, json!({"op":"scope.describe", "owner":{"kind":"reserved", "module_id":"prefrontal"}, "ref":"scope:wire"}));
                records.lock().unwrap().push(body);
                write_frame(&mut stream, &frame(FrameType::Response, 0, 0, describe.header.corr, json!({
                    "op":"scope.describe", "status":"live", "scope_epoch":19 + session as u64,
                    "daemon_incarnation":format!("daemon:{session}"), "owner_synced":true, "owner_configured":true,
                    "scope":{"owner":{"kind":"reserved", "module_id":"prefrontal"}, "ref":"scope:wire", "scope_epoch":19 + session as u64,
                        "kind":"head", "attributes":{"agent_id":agent, "run_id":id}, "owner_authorized":true}
                }))).await.unwrap();
                let response = read_frame(&mut stream).await.unwrap().unwrap();
                assert_eq!(response.header.ty, FrameType::Response, "{}", String::from_utf8_lossy(&response.body));
                let result: Value = serde_json::from_slice(&response.body).unwrap();
                assert_eq!(result["status"], "completed");
                assert_eq!(result["value"], 1);
                assert!(result["text"].is_string());
                assert!(result.get("content").is_none());
                write_frame(&mut stream, &Frame::build(FrameType::Goodbye, Flags::new(false, Priority::Passive, false), 0, 0, 0, Vec::new()).unwrap()).await.unwrap();
                }).await.expect("daemon protocol stalled waiting for the SDK handler");
            });
            let (handle, serving) = tokio::time::timeout(
                Duration::from_secs(60),
                subc_client_rs::serve_with_handle(&file, basal_module::manifest::manifest(), handler.clone()),
            ).await.expect("SDK connection setup stalled").unwrap();
            if session == 3 {
                assert!(subc_client_rs::ModuleHandler::check_resume(&handler, &handle).await.is_err());
                daemon.await.unwrap();
                return;
            }
            connection.attach(handle.clone(), runtime.handle().clone());
            if session == 1 {
                handler.start_registered(&handle);
            } else {
                subc_client_rs::ModuleHandler::check_resume(&handler, &handle).await.unwrap();
            }
            tokio::time::timeout(Duration::from_secs(15), serving).await.unwrap().unwrap();
            daemon.await.unwrap();
        });
    }
    assert_eq!(descriptions.lock().unwrap().len(), 2);
    builds.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        matches!(
            builds.recv_timeout(Duration::from_secs(2)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "replacing the connection must not restart the module or reopen its store"
    );
    drop(handler);
    drop(connection);
    let store = basal_core::Store::open(&store_path, basal_core::Durability::throwaway()).unwrap();
    for session in 1..=2 {
        let id = opens.lock().unwrap()[session - 1].run_id.clone();
        store
            .read(|conn| {
                let basal_core::codemode::store::Lookup::Found(run) =
                    basal_core::codemode::store::lookup(conn, &id)?
                else {
                    panic!("missing admitted run")
                };
                assert_eq!(run.run_id, id);
                assert_eq!(run.agent_id, format!("sdk-agent-{session}"));
                Ok(())
            })
            .unwrap();
    }
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
