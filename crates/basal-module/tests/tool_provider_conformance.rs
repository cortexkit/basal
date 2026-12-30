mod common;
#[path = "tool_provider_conformance/display.rs"]
mod display;
#[path = "tool_provider_conformance/flow.rs"]
mod flow;
#[path = "tool_provider_conformance/restore.rs"]
mod restore;
#[path = "tool_provider_conformance/stop_session.rs"]
mod stop_session;

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU16, AtomicU64, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use basal_host::{
    MockCatalog, MockConsent,
    catalog_snapshot::CatalogSnapshot,
    mock::MockHost,
    run_scope::Open,
    transport::{Transport, WireError},
};
use basal_module::serve::BasalHandler;
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, Trigger,
};
use cortexkit_role_tool_provider::{CallMode, scope::ScopeIdentity};
use cortexkit_role_tool_provider_conformance::{
    CallModeProbe, CallSpec, Capability, Exchange, MinorVersionProbe, ObservedFrame, RouteFailure,
    ScopedPrincipals, ToolProviderSubject, ToolRoute, ToolVersionFixture,
};
use serde_json::{Value, json};
use subc_protocol::scope::{ScopeKind, ScopeSelector, ScopeStamp};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Principal, Priority, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::sync::mpsc;

#[derive(Default)]
struct MockCore {
    host: MockHost,
    cached_catalog: Mutex<Option<Arc<CatalogSnapshot>>>,
    scopes: basal_testkit::run_scopes::RunScopes,
    clock: basal_core::Clock,
    marker_root: std::path::PathBuf,
    files: Mutex<HashMap<String, Result<Value, WireError>>>,
    denied_file: Mutex<Option<(ScopeSelector, String)>>,
    reads: Mutex<Vec<(ScopeSelector, String)>>,
    consent: MockConsent,
    action_gate: Mutex<Option<bool>>,
    action_entered: tokio::sync::Notify,
    action_changed: std::sync::Condvar,
    transport_calls: Mutex<Vec<(String, String, Value)>>,
    ready_hosts: std::sync::atomic::AtomicBool,
    display_peer: Mutex<Option<Arc<display::Peer>>>,
    person_wait: Mutex<Option<Arc<display::PersonWait>>>,
    /// A plugin of the session hides what the tool answered.
    results_checked: std::sync::atomic::AtomicBool,
}
impl Transport for MockCore {
    fn hook_for_run(
        &self,
        _: &str,
        module: &str,
        call: Value,
        _: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        Ok(display::hide(module, &call))
    }
    fn flow_read_exact(
        &self,
        scope: &ScopeSelector,
        _: &BindIdentity,
        path: &str,
    ) -> Result<Value, WireError> {
        self.reads
            .lock()
            .unwrap()
            .push((scope.clone(), path.into()));
        if self
            .denied_file
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(denied_scope, denied_path)| scope == denied_scope && path == denied_path)
        {
            return Err(WireError::Refused {
                code: "file_read_exact_access_denied".into(),
                message: "file is outside this head's root".into(),
            });
        }
        self.files
            .lock()
            .unwrap()
            .get(path)
            .cloned()
            .expect("unexpected AFT read")
    }
    fn catalog(&self) -> Result<Value, WireError> {
        self.record("daemon", "catalog", Value::Null);
        Ok(
            json!({"modules":[{"module_id":"mock","capabilities":{"provides":["agent-run-scopes/v1"]},"roles":[{
            "role":"tool_provider","identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false,
            "tools":[{"name":"write_marker","execution_mode":"mutating","schema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}]}]}]}),
        )
    }
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.cached_catalog.lock().unwrap().clone()
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.record(module, op, params.clone());
        if (module, op) == ("ckbus", "ckbus.credential") {
            return Err(WireError::NeverSent("no connected test bus".into()));
        }
        if (module, op) == ("entorhinal", "catalog.install_generation") {
            assert_eq!(params, json!({}));
            return Err(WireError::NeverSent("no connected test catalog".into()));
        }
        if let Some(reply) = basal_module::unconfigured::no_waiting_reply(module, op, &params) {
            return Ok(reply);
        }
        assert_eq!(module, "prefrontal");
        match op {
            "codemode.run_scope.open" => {
                let request: Open = serde_json::from_value(params).unwrap();
                let mut described = json!({
                    "status":"live","scope_epoch":19,"daemon_incarnation":"mock","owner_synced":true,"owner_configured":true,
                    "scope":{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":request.run_id,"scope_epoch":19,"kind":"ephemeral",
                        "attributes":{"agent_id":request.agent_id,"run_id":request.run_id},"owner_authorized":true}});
                if request.agent_id.is_none() {
                    described["scope"]["attributes"]["on_behalf_of_agent"] = json!("agent");
                    described["scope"]["parent"] = json!({"owner":{"kind":"reserved","module_id":"prefrontal"},
                        "ref":request.invoking_scope.reference,"scope_epoch":request.invoking_scope.epoch});
                }
                self.host.set_scope_description(
                    Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    &request.run_id,
                    Ok(serde_json::from_value(described).unwrap()),
                );
                self.scopes
                    .open(
                        request,
                        vec![basal_host::run_scope::CatalogEntry {
                            tool: "write_marker".into(),
                            module: "mock".into(),
                            op: "write_marker".into(),
                        }],
                    )
                    .map(|reply| {
                        let mut reply = serde_json::to_value(reply).unwrap();
                        if self
                            .results_checked
                            .load(std::sync::atomic::Ordering::SeqCst)
                        {
                            reply["step_hooks"] = display::hiding_plugin();
                        }
                        reply
                    })
            }
            "codemode.run_scope.close" => Ok(serde_json::to_value(
                self.scopes.close(serde_json::from_value(params).unwrap()),
            )
            .unwrap()),
            _ => panic!("unexpected core op {op}"),
        }
    }
    fn tool(&self, module: &str, name: &str, params: Value, _: &str) -> Result<Value, WireError> {
        self.record(module, name, params);
        assert_eq!(module, "mock");
        match name {
            "role.describe" => Ok(
                json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"fixture"}),
            ),
            "tool.catalog" => {
                let mut reply = json!({"generation":"fixture","catalog_digest":"fixture","tools":[{"name":"write_marker","schema_digest":"0".repeat(64),"semantics":1,"capabilities":[],"input_schema":{}}]});
                if self.person_wait.lock().unwrap().is_some() {
                    reply["tools"][0]["result_format"] = json!("tool-result/v1");
                }
                Ok(reply)
            }
            _ => panic!("unscoped action"),
        }
    }
    fn display_write(&self, module: &str, arguments: Value) -> Result<Value, WireError> {
        assert_eq!(module, display::PEER_ID);
        let peer = self
            .display_peer
            .lock()
            .unwrap()
            .clone()
            .expect("no display peer");
        peer.write(arguments)
    }
    fn role_on_run_scope(
        &self,
        _: &subc_protocol::scope::ScopeSelector,
        _: &subc_protocol::BindIdentity,
        module: &str,
        name: &str,
        arguments: Value,
    ) -> Result<Value, WireError> {
        self.tool(module, name, arguments, "")
    }
    fn tool_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        input: Value,
        _key: &str,
        _: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        self.record(module, name, input.clone());
        assert!(run.starts_with("codemode:"));
        assert_eq!((module, name), ("mock", "write_marker"));
        if let Some(person) = self.person_wait.lock().unwrap().as_ref() {
            return Ok(person.begin());
        }
        let path = std::path::PathBuf::from(input["path"].as_str().unwrap());
        assert!(path.starts_with(&self.marker_root));
        std::fs::write(path, b"executed").unwrap();
        let gate = self.action_gate.lock().unwrap();
        if gate.is_some() {
            self.action_entered.notify_one();
            let (_gate, timeout) = self
                .action_changed
                .wait_timeout_while(gate, HARNESS_WAIT, |gate| *gate == Some(false))
                .unwrap();
            assert!(!timeout.timed_out(), "tool action was never released");
        }
        if self
            .results_checked
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(json!(display::HIDDEN_TEXT));
        }
        Ok(json!(42))
    }
    fn role_for_run(
        &self,
        _run: &str,
        module: &str,
        name: &str,
        _arguments: Value,
        _options: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        assert_eq!(module, "mock");
        let person = self
            .person_wait
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| WireError::NeverSent("no held provider".into()))?;
        Ok(person.custody(name))
    }
}

impl MockCore {
    fn record(&self, module: &str, op: &str, body: Value) {
        self.transport_calls
            .lock()
            .unwrap()
            .push((module.into(), op.into(), body));
    }
}

fn frame(kind: FrameType, channel: u16, corr: u64, body: Value) -> Frame {
    Frame::build(
        kind,
        Flags::new(false, Priority::Passive, false),
        channel,
        if channel == 0 { 0 } else { 1 },
        corr,
        if matches!(kind, FrameType::Cancel | FrameType::Goodbye) {
            vec![]
        } else {
            serde_json::to_vec(&body).unwrap()
        },
    )
    .unwrap()
}

type Pending = Arc<Mutex<HashMap<(u16, u64), mpsc::UnboundedSender<Frame>>>>;

/// How long any single harness wait may take before the test fails.
const HARNESS_WAIT: Duration = Duration::from_secs(180);

/// Awaits `future`, or fails the test naming `what` once `HARNESS_WAIT`
/// passes. Every wait on the provider or its socket goes through this, so a
/// stuck provider fails the test that hit it, with that wait's name, instead
/// of holding the whole serial run until an outer timeout kills it.
async fn bounded<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(HARNESS_WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("{what}: no answer within {HARNESS_WAIT:?}"))
}
struct Wire {
    writer: tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>,
    pending: Pending,
    corr: AtomicU64,
    channel: AtomicU16,
}
impl Wire {
    async fn send(&self, channel: u16, body: Value) -> (u64, mpsc::UnboundedReceiver<Frame>) {
        let corr = self.corr.fetch_add(1, Ordering::SeqCst);
        let (send, receive) = mpsc::unbounded_channel();
        self.pending.lock().unwrap().insert((channel, corr), send);
        bounded(
            "writing a request to the provider",
            write_frame(
                &mut *self.writer.lock().await,
                &frame(FrameType::Request, channel, corr, body),
            ),
        )
        .await
        .unwrap();
        (corr, receive)
    }
}
struct Live {
    wire: Arc<Wire>,
    core: Arc<MockCore>,
    db_file: std::path::PathBuf,
    previous_stop_fixture: Mutex<Vec<Route>>,
    stop_fixture_sequence: AtomicU64,
    provider: Option<tokio::task::JoinHandle<()>>,
    reader: Option<tokio::task::JoinHandle<()>>,
    stopped: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}
impl Drop for Live {
    fn drop(&mut self) {
        self.core.scopes.release();
        for task in [self.provider.take(), self.reader.take()]
            .into_iter()
            .flatten()
        {
            task.abort();
            self.stopped.lock().unwrap().push(task);
        }
    }
}
#[derive(Clone)]
struct Route {
    wire: Arc<Wire>,
    channel: u16,
}
impl Route {
    async fn exchange(&self, body: Value, cancel: bool) -> Result<Exchange, RouteFailure> {
        let (corr, mut receive) = self.wire.send(self.channel, body).await;
        if cancel {
            tokio::time::sleep(Duration::from_millis(20)).await;
            bounded(
                "writing a cancel to the provider",
                write_frame(
                    &mut *self.wire.writer.lock().await,
                    &frame(FrameType::Cancel, self.channel, corr, json!({})),
                ),
            )
            .await
            .unwrap();
        }
        let mut frames = Vec::new();
        loop {
            let observed = tokio::time::timeout(HARNESS_WAIT, receive.recv())
                .await
                .map_err(|_| RouteFailure::new("reply timeout"))?
                .ok_or_else(|| RouteFailure::new("provider closed"))?;
            let terminal = matches!(
                observed.header.ty,
                FrameType::Response | FrameType::Error | FrameType::StreamEnd
            );
            frames.push(observed);
            if terminal {
                break;
            }
        }
        // Keep listening after the terminal frame so a double terminal is a
        // test failure, rather than something hidden by the route adapter.
        while let Ok(Some(observed)) =
            tokio::time::timeout(Duration::from_millis(20), receive.recv()).await
        {
            frames.push(observed);
        }
        self.wire
            .pending
            .lock()
            .unwrap()
            .remove(&(self.channel, corr));
        Ok(Exchange {
            frames: frames
                .into_iter()
                .map(|frame| match frame.header.ty {
                    FrameType::Response => {
                        ObservedFrame::Response(serde_json::from_slice(&frame.body).unwrap())
                    }
                    FrameType::Error => {
                        ObservedFrame::Error(serde_json::from_slice(&frame.body).unwrap())
                    }
                    FrameType::StreamEnd => ObservedFrame::StreamEnd,
                    _ => ObservedFrame::Data(serde_json::from_slice(&frame.body).unwrap()),
                })
                .collect(),
        })
    }
}
#[async_trait]
impl ToolRoute for Route {
    async fn request(&self, body: Value) -> Result<Exchange, RouteFailure> {
        self.exchange(body, false).await
    }
    async fn request_then_cancel(&self, body: Value) -> Result<Exchange, RouteFailure> {
        self.exchange(body, true).await
    }
}

#[derive(Default)]
struct Subject {
    foreground: Option<Duration>,
    clock: Option<basal_core::Clock>,
    event_reader: bool,
    core: Mutex<Option<Arc<MockCore>>>,
    stopped: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    // The provider runs inside this test binary, so the serving process's
    // exit on a latched store failure would end every test at once, with no
    // report naming the one that hit it. Record the failure instead, and fail
    // the test that hit it at teardown.
    store_failure: Arc<Mutex<Option<String>>>,
}
impl Subject {
    // An abort only requests cancellation. Join every dropped provider,
    // including the conformance suite's copies, before reusing or deleting its
    // store: Windows refuses deletion while any database handle is still open.
    async fn join_stopped(&self) {
        let tasks = std::mem::take(&mut *self.stopped.lock().unwrap());
        for task in tasks {
            if let Err(error) = tokio::time::timeout(HARNESS_WAIT, task)
                .await
                .expect("provider teardown timed out")
            {
                assert!(error.is_cancelled(), "provider teardown panicked: {error}");
            }
        }
        if let Some(why) = self.store_failure.lock().unwrap().take() {
            panic!("the provider latched a store failure: {why}");
        }
    }
}

fn module_config(
    store_path: std::path::PathBuf,
    clock: basal_core::Clock,
) -> basal_module::module::ModuleConfig {
    let mut pool = common::pool_config(&common::Options::default());
    pool.warm_spares = 0;
    basal_module::module::ModuleConfig {
        dry_run: basal_module::dryrun::DryRunConfig::new(store_path.with_file_name("dry-run")),
        store_path,
        durability: basal_core::Durability::throwaway(),
        runtime: basal_core::Config {
            clock,
            ..Default::default()
        },
        pool,
        engine: Default::default(),
    }
}
fn principals() -> ScopedPrincipals {
    ScopedPrincipals {
        scope: ScopeIdentity {
            owner: "reserved:prefrontal".into(),
            scope_ref: "agent-scope".into(),
            scope_epoch: 7,
        },
        carrier: "reserved:broca".into(),
        other_carrier: "reserved:aft".into(),
        other_scope: ScopeIdentity {
            owner: "reserved:prefrontal".into(),
            scope_ref: "another-scope".into(),
            scope_epoch: 8,
        },
    }
}
fn principal(name: &str) -> Principal {
    if let Some(module) = name.strip_prefix("reserved:") {
        Principal::Reserved {
            module_id: module.into(),
        }
    } else {
        assert_eq!(name, "direct");
        Principal::Direct
    }
}

fn stamped_scope(stamp: &RouteStamp, attributes: Option<Value>) -> Option<ScopeStamp> {
    stamp.scope.as_ref().map(|scope| {
        let kind = if scope.scope_ref.starts_with("flow-read/") {
            ScopeKind::Ephemeral
        } else {
            ScopeKind::Head
        };
        ScopeStamp::new(
            principal(&scope.owner),
            scope.scope_ref.clone(),
            scope.scope_epoch,
            kind,
        )
        .with_attributes(
            serde_json::from_value(attributes.unwrap_or_else(|| json!({"agent_id":"agent"})))
                .unwrap(),
        )
        .with_owner_authorized(true)
    })
}

#[async_trait]
impl Harness for Subject {
    type Handle = Live;
    type Route = Route;
    fn declared_points(&self) -> Vec<PointDeclaration> {
        vec![]
    }
    async fn spawn(&self, state_root: &Path) -> Result<Live, HarnessError> {
        self.join_stopped().await;
        std::fs::create_dir_all(state_root).unwrap();
        let root = state_root.to_path_buf();
        // Keep the data directory's sibling restore lock inside the fixture.
        let db_file = root.join("data/basal.db");
        let core = Arc::new(MockCore {
            clock: self
                .clock
                .clone()
                .unwrap_or_else(|| basal_core::Clock::manual(common::T0)),
            marker_root: root.parent().unwrap_or(&root).to_path_buf(),
            ..Default::default()
        });
        *self.core.lock().unwrap() = Some(core.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let info = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![7; 32],
            daemon_id: [1; 16],
            pid: std::process::id(),
            daemon_ver: "0.44.5".into(),
        };
        let file = root.join("connection.json");
        write_atomic(&file, &info).unwrap();
        let host = core.clone();
        let clock = core.clock.clone();
        let catalog = MockCatalog::standard();
        catalog.add_named_agent("agent", "Agent");
        catalog.add_named_agent("other-agent", "Other agent");
        catalog.set_op(
            "mock",
            "write_marker",
            basal_host::OpDecl {
                kind: Some(basal_host::OpKind::Mutate),
                cause_echo: false,
                shell_capable: false,
            },
        );
        let mut handler = BasalHandler::new(
            Box::new(move |path| module_config(path, clock.clone())),
            Box::new(move || basal_module::module::Hosts {
                host: Arc::new(host.host.clone()),
                transport: host.clone(),
                catalog: Arc::new(catalog.clone()),
                consent: Arc::new(host.consent.clone()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
        )
        .with_tool_foreground(self.foreground.unwrap_or(Duration::from_millis(50)))
        .with_store_failure_action({
            let store_failure = self.store_failure.clone();
            Box::new(move |why| {
                store_failure.lock().unwrap().get_or_insert(why);
            })
        })
        .with_ready_hosts(Box::new({
            let core = core.clone();
            move || core.ready_hosts.store(true, Ordering::SeqCst)
        }));
        if self.event_reader {
            handler = handler.with_event_reader(core.clone());
        }
        let provider = tokio::spawn(async move {
            let (handle, serving) = subc_client_rs::serve_with_handle(
                &file,
                basal_module::manifest::manifest(),
                handler.clone(),
            )
            .await
            .unwrap();
            handler.start_registered(&handle);
            serving.await.unwrap();
        });
        let (mut stream, _) = bounded("the provider connecting", listener.accept())
            .await
            .unwrap();
        authenticate_server(
            &mut stream,
            &info.key,
            &info.daemon_id,
            "0.44.5",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let hello = bounded("the provider's HELLO", read_frame(&mut stream))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let storage = cortexkit_store_types::StorageDescriptor {
            module_id: "basal".into(),
            storage_namespace: "core".into(),
            isolation: cortexkit_store_types::Isolation::Module,
            backend: cortexkit_store_types::StorageBackend::Sqlite {
                path: db_file.to_string_lossy().into_owned(),
            },
        };
        write_frame(&mut stream,&frame(FrameType::HelloAck,0,hello.header.corr,json!({"negotiated_ver":subc_protocol::PROTOCOL_VERSION,"subc_ops":[],"subc_capabilities":[],"storage":storage}))).await.unwrap();
        let (mut read, write) = stream.into_split();
        let pending: Pending = Arc::default();
        let replies = pending.clone();
        let reader = tokio::spawn(async move {
            while let Ok(Some(frame)) = read_frame(&mut read).await {
                if let Some(send) = replies
                    .lock()
                    .unwrap()
                    .get(&(frame.header.channel, frame.header.corr))
                {
                    let _ = send.send(frame);
                }
            }
            replies.lock().unwrap().clear();
        });
        let live = Live {
            wire: Arc::new(Wire {
                writer: tokio::sync::Mutex::new(write),
                pending,
                corr: AtomicU64::new(100),
                channel: AtomicU16::new(1),
            }),
            core,
            db_file,
            previous_stop_fixture: Mutex::default(),
            stop_fixture_sequence: AtomicU64::default(),
            provider: Some(provider),
            reader: Some(reader),
            stopped: self.stopped.clone(),
        };
        bounded("the provider becoming ready", async {
            // Both ordinary and held starts become ready. Only ordinary starts
            // call the host-ready callback.
            loop {
                let (corr, mut reply) = live
                    .wire
                    .send(
                        0,
                        serde_json::to_value(ModuleControlRequest::HealthCheck {}).unwrap(),
                    )
                    .await;
                let health = reply.recv().await.unwrap();
                live.wire.pending.lock().unwrap().remove(&(0, corr));
                assert_eq!(health.header.ty, FrameType::Response, "{health:?}");
                let body: Value = serde_json::from_slice(&health.body).unwrap();
                if body["status"] == "ok" {
                    break;
                }
            }
        })
        .await;
        Ok(live)
    }
    async fn route(&self, handle: &Live, stamp: &RouteStamp) -> Result<Route, HarnessError> {
        self.bind_route(handle, stamp, None, None, None).await
    }
    async fn kill_at(
        &self,
        _: Live,
        _: &KillPoint,
        _: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        Err(HarnessError::new(
            "basal does not own approval execution or its kill points",
        ))
    }
    async fn restart(&self, state_root: &Path) -> Result<Live, HarnessError> {
        self.spawn(state_root).await
    }
}

impl Subject {
    async fn bind_route(
        &self,
        handle: &Live,
        stamp: &RouteStamp,
        mode: Option<CallMode>,
        attributes: Option<Value>,
        consumer_capabilities: Option<Vec<String>>,
    ) -> Result<Route, HarnessError> {
        self.bind_surface(
            handle,
            (stamp, BindIdentity::new("test", "session")),
            mode,
            stamped_scope(stamp, attributes),
            consumer_capabilities,
            RouteTarget::ToolProvider {
                module_id: "basal".into(),
            },
        )
        .await
    }

    async fn bind_surface(
        &self,
        handle: &Live,
        (stamp, identity): (&RouteStamp, BindIdentity),
        mode: Option<CallMode>,
        scope: Option<ScopeStamp>,
        consumer_capabilities: Option<Vec<String>>,
        target: RouteTarget,
    ) -> Result<Route, HarnessError> {
        let channel = handle.wire.channel.fetch_add(1, Ordering::SeqCst);
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target,
            identity,
            principal: Some(principal(&stamp.principal)),
            consumer_capabilities,
            role_versions: None,
            admission_facts: None,
            scope,
            call_mode: mode,
        };
        let (corr, mut reply) = handle
            .wire
            .send(0, serde_json::to_value(bind).unwrap())
            .await;
        let response = bounded("the provider's route bind reply", reply.recv())
            .await
            .expect("the provider closed before answering the route bind");
        handle.wire.pending.lock().unwrap().remove(&(0, corr));
        assert_eq!(response.header.ty, FrameType::Response, "{response:?}");
        Ok(Route {
            wire: handle.wire.clone(),
            channel,
        })
    }
}
#[async_trait]
impl ToolProviderSubject for Subject {
    fn capabilities(&self) -> BTreeSet<Capability> {
        [
            Capability::ScopeStamp,
            Capability::LaterEpoch,
            Capability::CallKey,
            Capability::SchemaPin,
            Capability::HeldCalls,
            Capability::HeldReplyV1,
            Capability::Cancellation,
            Capability::LateResults,
            Capability::CallModes,
            Capability::SystemText,
            Capability::SystemTextOptionalPreset,
            Capability::SystemTextDefault,
        ]
        .into_iter()
        .collect()
    }
    fn plain_stamp(&self) -> RouteStamp {
        principals().stamp("reserved:broca")
    }
    async fn route_with_consumer_capabilities(
        &self,
        handle: &Live,
        stamp: &RouteStamp,
        consumer_capabilities: &[String],
    ) -> Result<Route, HarnessError> {
        self.bind_route(
            handle,
            stamp,
            None,
            None,
            Some(consumer_capabilities.to_vec()),
        )
        .await
    }
    fn scoped_principals(&self) -> Option<ScopedPrincipals> {
        Some(principals())
    }
    fn catalog_arguments(&self) -> Value {
        json!({"params":{}})
    }
    fn system_text_catalog_arguments(&self) -> Option<Value> {
        Some(json!({
            "params":{},
            "system_text":{"params":{}}
        }))
    }
    fn quick_call(&self) -> CallSpec {
        ("flow".into(), json!({"action":"list"}))
    }
    fn tool_result_v1_calls(&self) -> Vec<CallSpec> {
        vec![
            self.quick_call(),
            (
                "codemode".into(),
                json!({"code":"throw new Error('probe failure');"}),
            ),
            ("codemode".into(), json!({"code":"while (true) {}"})),
        ]
    }
    fn tool_version_fixture(&self) -> Option<ToolVersionFixture> {
        use cortexkit_role_tool_provider::{
            call::SchemaPin,
            catalog::{ToolVersion, schema_digest},
        };
        let tool = basal_module::tool::catalog_tool();
        let mut input_schema = tool.input_schema.clone();
        input_schema["properties"]["locale"] = json!({"type":"string"});
        let current = tool.version.expect("codemode declares a version");
        let newer = MinorVersionProbe {
            version: ToolVersion::new(current.major, current.minor + 1, 0),
            input_schema,
            arguments: json!({"code":"return 1;","locale":"en"}),
        };
        // A schema from before the tool declared a version, which counts as 1.0.0.
        let older = MinorVersionProbe {
            version: ToolVersion::new(1, 0, 0),
            input_schema: serde_json::from_str(include_str!(
                "../src/schema_history/codemode-30a862f9.json"
            ))
            .unwrap(),
            arguments: json!({"code":"return 1;"}),
        };
        let digest = schema_digest(&older.input_schema).unwrap();
        let shipped = SchemaPin::new(&tool.name, &digest, tool.semantics);
        Some(ToolVersionFixture {
            shipped_tp1: shipped.encode().unwrap(),
            tool: tool.name,
            older,
            newer,
            argument_refusal_code: "invalid_request".into(),
        })
    }
    fn call_mode_probe(&self) -> Option<CallModeProbe> {
        Some(CallModeProbe {
            call: ("codemode".into(), json!({"code":"return 1;"})),
            unlisted_mode: CallMode::Codemode,
        })
    }
    async fn route_with_mode(
        &self,
        handle: &Live,
        stamp: &RouteStamp,
        mode: &CallMode,
    ) -> Result<Route, HarnessError> {
        let attributes = match mode {
            CallMode::Codemode => Some(json!({"agent_id":"agent","run_id":"parent-run"})),
            CallMode::Flow => Some(json!({"agent_id":"agent","flow_id":"flow"})),
            CallMode::Classic | CallMode::Unknown(_) => None,
        };
        self.bind_route(handle, stamp, Some(mode.clone()), attributes, None)
            .await
    }
    fn slow_call(&self) -> Option<CallSpec> {
        Some(("codemode".into(), json!({"code":"while (true) {}"})))
    }
    fn disabled_tool(&self) -> Option<String> {
        None
    }
    fn held_call(&self, marker: &Path) -> Option<CallSpec> {
        self.core
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .scopes
            .hold_next_open();
        Some((
            "codemode".into(),
            json!({"code":format!("return await tools.write_marker({{path:{}}});",serde_json::to_string(&marker.to_string_lossy()).unwrap())}),
        ))
    }
    async fn await_held(&self, _: &str) -> Result<(), HarnessError> {
        let core = self.core.lock().unwrap().as_ref().unwrap().clone();
        tokio::task::spawn_blocking(move || core.scopes.await_held())
            .await
            .unwrap();
        Ok(())
    }
    async fn approve(&self, _: &str) -> Result<(), HarnessError> {
        Err(HarnessError::new("basal never owns or answers approvals"))
    }
    async fn settle(&self) {
        tokio::task::yield_now().await;
    }

    async fn stop_session_fixture(
        &self,
        live: &Live,
    ) -> Result<
        Option<cortexkit_role_tool_provider_conformance::StopSessionFixture<Route>>,
        HarnessError,
    > {
        stop_session::fixture(self, live).await.map(Some)
    }

    async fn stop_session_work_running(&self, live: &Live, id: &str) -> Result<bool, HarnessError> {
        Ok(stop_session::status(live, id)? == "running")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn basal_tool_provider_conforms_for_declared_capabilities() {
    let root = common::scratch("tool-conformance");
    let subject = Subject::default();
    let report = cortexkit_role_tool_provider_conformance::run_suite(&subject, &root.join("suite"))
        .await
        .unwrap();
    use cortexkit_role_tool_provider_conformance::{CaseOutcome, SuiteVerdict};
    println!("{}", report.render());
    for name in [
        "role_describe_shape",
        "withdraw_under_a_later_epoch",
        "withdraw_under_an_earlier_epoch_refused",
        "call_mode_matches_catalog",
        "system_text_digests_match_text",
        "system_text_preflight_digest_stable",
        "system_text_preset_optional_served",
        "system_text_default_served",
        "catalog_listed_presets_served",
        "catalog_unknown_preset_refused",
        "catalog_tools_narrowed",
        "catalog_tools_refused",
        "catalog_direct_narrowed",
        "catalog_direct_refused",
        "stop_session_other_principal_isolated",
        "stop_session_body_address_refused",
        "stop_session_label_bounded",
        "stop_session_items_bounded",
        "stop_session_other_session_isolated",
    ] {
        assert!(
            report
                .cases
                .iter()
                .any(|case| { case.case == name && matches!(case.outcome, CaseOutcome::Passed) }),
            "{name} did not pass: {}",
            report.render()
        );
    }
    assert!(
        matches!(
            report.verdict,
            SuiteVerdict::ConformingForDeclaredCapabilities { .. }
        ),
        "{}",
        report.render()
    );
    let skipped: BTreeSet<_> = report
        .cases
        .iter()
        .filter(|case| matches!(case.outcome, CaseOutcome::Skipped { .. }))
        .map(|case| case.case)
        .collect();
    assert_eq!(
        skipped,
        [
            "catalog_disabled_tool_absent",
            "call_disabled_tool_refused_by_name",
            // Conformance 0.15.37 cases for catalog text overrides, a capability
            // Basal doesn't declare.
            "catalog_text_override_applied",
            "catalog_text_override_refused",
            "late_results_cursor_round_trip",
            "late_results_ack",
            "crash_after_prepared_not_started",
            "crash_after_authorized_not_started",
            "user_commands_reply",
            "user_commands_repeat",
            "user_commands_codemode_refused",
            "user_commands_flow_refused",
            "user_commands_accepted_late",
            // Basal does not declare reply-custody capabilities.
            "reply_custody_dependencies",
            "reply_custody_immediate",
            "reply_custody_held",
            "reply_custody_refusal_after_dispatch",
            "reply_custody_route_close",
            "reply_custody_restart",
            "reply_custody_fresh_key",
            "reply_custody_pure_direct",
            "reply_custody_pure_route_close",
            "reply_custody_pure_held",
            "reply_custody_frozen_catalog",
            "reply_custody_retention_ack",
            // Basal's catalog does not advertise model selection.
            "catalog_model_malformed_refused",
            // Basal reads removal notices from other providers but does not publish them.
            "catalog_removed",
            // Legacy replies have direct route tests, not a shared-suite fixture.
            "tool_result_legacy_route_unchanged",
            // The shared held-reply case requires provider-owned approval execution;
            // basal instead waits for providers and core to release their holds.
            "tool_result_held_reply_route_gating",
            // Basal's tools do not declare system-text facts
            // (the suite's SystemTextFacts capability, added in 0.15.9).
            "system_text_facts_accepted",
            "system_text_facts_malformed_refused",
        ]
        .into_iter()
        .collect()
    );
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

async fn content_route(subject: &Subject, live: &Live, stamp: RouteStamp) -> Route {
    subject
        .route_with_consumer_capabilities(live, &stamp, &["tool-result/v1".into()])
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_running_held_reply_uses_bind_capabilities_and_retains_final_content() {
    let root = common::scratch("running-held-route");
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    for (index, caps) in [
        vec![],
        vec!["tool-result/v1".into()],
        vec!["held-reply/v1".into()],
        vec!["held-reply/v1".into(), "tool-result/v1".into()],
    ]
    .into_iter()
    .enumerate()
    {
        let route = subject
            .route_with_consumer_capabilities(&live, &principals().stamp("reserved:broca"), &caps)
            .await
            .unwrap();
        let key = format!("running-route-{index}");
        let marker = root.join(format!("action-{index}.marker"));
        *live.core.action_gate.lock().unwrap() = Some(false);
        let code = format!(
            "return await tools.write_marker({{path:{}}});",
            serde_json::to_string(&marker.to_string_lossy()).unwrap()
        );
        let request = json!({"name":"codemode","arguments":{"code":code},"call_key":key});
        response(&route, request.clone()).await;
        bounded("tool action entry", live.core.action_entered.notified()).await;
        live.core.clock.advance(26_000);
        let reply = response(&route, request).await;
        assert_eq!(
            reply.get("held"),
            (index == 3).then(|| json!({"reason":"running"})).as_ref()
        );
        if caps.contains(&"tool-result/v1".into()) {
            assert_eq!(reply["structuredContent"]["status"], "running");
            assert!(
                reply["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("Still running")
            );
        } else {
            assert_eq!(reply["status"], "running");
            assert!(reply["text"].as_str().unwrap().contains("Still running"));
        }
        *live.core.action_gate.lock().unwrap() = Some(true);
        live.core.action_changed.notify_all();
        let final_route =
            content_route(&subject, &live, principals().stamp("reserved:broca")).await;
        let final_reply = complete(&final_route, &key).await;
        assert!(final_reply.get("held").is_none());
        let page = response(
            &final_route,
            json!({"name":"late_results","arguments":{"since":null}}),
        )
        .await;
        let entry = page["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["call_key"] == key)
            .unwrap();
        assert_eq!(entry["result"], final_reply);
        assert_eq!(std::fs::read(marker).unwrap(), b"executed");
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// The time in which a caller hears that its program still runs counts from the
/// call, so it can end while core has not opened the program's scope yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_is_answered_in_time_while_its_program_is_still_being_set_up() {
    let root = common::scratch("answer-during-setup");
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    live.core.scopes.hold_next_open();
    let reply = tokio::time::timeout(
        HARNESS_WAIT,
        response(
            &route,
            json!({"name":"codemode","arguments":{"code":"return 42;"},"call_key":"setup"}),
        ),
    )
    .await;
    // Core parks this open until it is released below.
    let core = live.core.clone();
    tokio::task::spawn_blocking(move || core.scopes.await_held())
        .await
        .unwrap();
    live.core.scopes.release();
    let reply = reply.expect("the reply waited for core to open the scope");
    assert_eq!(reply["structuredContent"]["status"], "running", "{reply}");

    // The program goes on, and its result is owed like any other late one.
    let deadline = tokio::time::Instant::now() + HARNESS_WAIT;
    let entry = loop {
        let page = response(
            &route,
            json!({"name":"late_results","arguments":{"since":null}}),
        )
        .await;
        if let Some(entry) = page["entries"].as_array().unwrap().first() {
            break entry.clone();
        }
        assert!(tokio::time::Instant::now() < deadline, "no late result");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(entry["call_key"], "setup");
    assert_eq!(entry["result"]["structuredContent"]["value"], 42, "{entry}");
    drop((route, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

async fn response(route: &Route, body: Value) -> Value {
    let exchange = route.request(body).await.unwrap();
    match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
        ObservedFrame::Response(value) => value.clone(),
        other => panic!("expected response, got {other:?}"),
    }
}
async fn complete(route: &Route, key: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    loop {
        // The short loop keeps the program running past a zero foreground
        // window, so the first answer is always `running` and the run owes a
        // late result. Without it a fast worker can finish before the first
        // answer, which then reports the result inline and owes none. (`sleep`
        // would follow the test's paused clock and never wake.)
        let result = response(route,json!({"name":"codemode","arguments":{"code":"console.log('kept'); for (let i = 0; i < 2000000; i++) {} return 42;"},"call_key":key})).await;
        if result["structuredContent"]["status"] != "running" {
            assert_eq!(
                result["structuredContent"]["status"], "completed",
                "{result}"
            );
            return result;
        }
        assert!(tokio::time::Instant::now() < deadline, "run never settled");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_late_cursor_ack_and_custodian_only_serving() {
    let root = common::scratch("late-cursor");
    // A zero foreground window answers the first call `running`, so basal owes
    // a late result. A result answered inline owes none.
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let carrier = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    let other = subject
        .route(&live, &principals().stamp("reserved:aft"))
        .await
        .unwrap();
    let owner = subject
        .route(&live, &principals().stamp("reserved:prefrontal"))
        .await
        .unwrap();
    let final_result = complete(&carrier, "cursor-round-trip").await;
    let request = json!({"name":"late_results","arguments":{"since":null,"limit":1}});
    let page = response(&carrier, request.clone()).await;
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["result"], final_result);
    assert_eq!(page["entries"][0]["custodian"], "reserved:broca");
    assert_eq!(response(&carrier, request.clone()).await, page);
    for route in [&other, &owner] {
        assert_eq!(response(route, request.clone()).await["entries"], json!([]));
    }
    assert_eq!(
        response(
            &carrier,
            json!({"name":"late_results","arguments":{"since":page["cursor"]}})
        )
        .await["entries"],
        json!([])
    );
    assert_eq!(
        response(
            &carrier,
            json!({"name":"late_results.ack","arguments":{"through":page["cursor"]}})
        )
        .await,
        json!({})
    );
    assert_eq!(
        response(&carrier, request).await["entries"],
        json!([]),
        "an ack must not republish its entry"
    );
    drop((carrier, other, owner, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_late_retention_and_direct_call_owner_custody() {
    let root = common::scratch("late-retention");
    // Held first, as above, so the run owes a late result.
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let direct = content_route(&subject, &live, principals().stamp("direct")).await;
    let owner = subject
        .route(&live, &principals().stamp("reserved:prefrontal"))
        .await
        .unwrap();
    complete(&direct, "retained").await;
    let request = json!({"name":"late_results","arguments":{"since":null}});
    assert_eq!(
        response(&direct, request.clone()).await["entries"],
        json!([])
    );
    let page = response(&owner, request.clone()).await;
    assert_eq!(page["entries"][0]["kind"], "result");
    assert_eq!(page["entries"][0]["custodian"], "reserved:prefrontal");
    live.core.clock.advance(24 * 60 * 60 * 1000 - 1);
    assert_eq!(
        response(&owner, request.clone()).await["entries"][0]["kind"],
        "result"
    );
    live.core.clock.advance(1);
    let expired = response(&owner, request).await;
    assert_eq!(expired["entries"][0]["kind"], "expired");
    assert_eq!(expired["entries"][0]["reduced"], true);
    assert!(expired["entries"][0].get("result").is_none());
    for key in [
        "owner",
        "ref",
        "scope_epoch",
        "custodian",
        "call_key",
        "event_id",
        "settled_at",
    ] {
        assert_eq!(expired["entries"][0][key], page["entries"][0][key]);
    }
    drop((direct, owner, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_late_incarnation_changes_and_event_identity_survives_restart() {
    let root = common::scratch("late-restart");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    complete(&route, "restart-event").await;
    let page = response(
        &route,
        json!({"name":"late_results","arguments":{"since":null}}),
    )
    .await;
    drop((route, live));
    let live = subject.restart(&root).await.unwrap();
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    let rejected = route
        .request(json!({"name":"late_results","arguments":{"since":page["cursor"]}}))
        .await
        .unwrap();
    assert!(
        matches!(cortexkit_role_tool_provider_conformance::single_terminal(&rejected).unwrap(),ObservedFrame::Error(error) if error.code == "cursor_incarnation_changed")
    );
    let reread = response(
        &route,
        json!({"name":"late_results","arguments":{"since":null}}),
    )
    .await;
    assert_ne!(
        page["cursor"]["provider_incarnation"],
        reread["cursor"]["provider_incarnation"]
    );
    assert_eq!(page["entries"], reread["entries"]);
    drop((route, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_held_action_reaches_marker_after_core_releases_admission() {
    let root = common::scratch("held-marker-control");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    let marker = root.join("action.marker");
    let (name, arguments) = subject.held_call(&marker).unwrap();
    let request =
        route.request(json!({"name":name,"arguments":arguments,"call_key":"marker-control"}));
    let release = async {
        subject.await_held("marker-control").await.unwrap();
        live.core.scopes.release();
    };
    let (result, ()) = tokio::join!(request, release);
    result.unwrap();
    complete(&route, "marker-control").await;
    assert_eq!(std::fs::read(&marker).unwrap(), b"executed");
    drop((route, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_route_malformed_key_types_and_withdraw_null_key_name_the_field() {
    let root = common::scratch("malformed-key-types");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = subject
        .route(&live, &principals().stamp("reserved:broca"))
        .await
        .unwrap();
    for (body, field) in [
        (
            json!({"name":"codemode","arguments":{"code":"return 1;"},"call_key":1}),
            "call_key",
        ),
        (
            json!({"name":"codemode","arguments":{"code":"return 1;"},"schema_pin":false}),
            "schema_pin",
        ),
        (
            json!({"name":"tool.withdraw","arguments":{"call_key":"missing"},"call_key":null}),
            "call_key",
        ),
    ] {
        let exchange = route.request(body).await.unwrap();
        assert!(
            matches!(cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap(),ObservedFrame::Error(error) if error.code=="invalid_request" && error.detail.as_ref().unwrap()["field"] == field)
        );
    }
    drop((route, live));
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

fn assert_mode_refusal(exchange: &Exchange, mode: &str) {
    match cortexkit_role_tool_provider_conformance::single_terminal(exchange).unwrap() {
        ObservedFrame::Error(error) => {
            assert_eq!(error.code, "call_mode_unsupported", "{error:?}");
            assert_eq!(error.detail, Some(json!({"tool":"codemode","mode":mode})));
            let message = &error.message;
            assert!(
                message.contains("codemode") && message.contains(mode),
                "{error:?}"
            );
        }
        other => panic!("expected mode refusal, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unserved_modes_are_refused_from_the_bind_not_the_body() {
    let root = common::scratch("unserved-mode");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    for (mode, spelling) in [(CallMode::Flow, "flow"), (CallMode::Codemode, "codemode")] {
        let route = subject
            .route_with_mode(&live, &subject.plain_stamp(), &mode)
            .await
            .unwrap();
        let exchange = route
            .request(
                json!({"name":"codemode","arguments":{"code":"return 42;"},"call_mode":"classic"}),
            )
            .await
            .unwrap();
        assert_mode_refusal(&exchange, spelling);
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_bind_mode_is_refused_for_tools_and_role_operations() {
    let root = common::scratch("unknown-mode");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = subject
        .route_with_mode(
            &live,
            &subject.plain_stamp(),
            &CallMode::Unknown("future".into()),
        )
        .await
        .unwrap();
    let exchange = route
        .request(json!({"name":"codemode","arguments":{"code":"return 42;"}}))
        .await
        .unwrap();
    assert_mode_refusal(&exchange, "future");
    let exchange = route
        .request(json!({"name":"tool.catalog","arguments":{}}))
        .await
        .unwrap();
    match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
        ObservedFrame::Error(error) => {
            assert_eq!(error.code, "call_mode_unsupported");
            assert_eq!(
                error.detail,
                Some(json!({"tool":"tool.catalog","mode":"future"}))
            );
        }
        other => panic!("unknown mode reached a role operation: {other:?}"),
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn role_describe_keeps_the_tool_capability_index_without_the_filter() {
    let describe = basal_module::tool::describe();
    assert!(
        describe["capabilities"]
            .as_array()
            .is_none_or(|capabilities| {
                !capabilities
                    .iter()
                    .any(|capability| capability == "tool-catalog-capability-filter/v1")
            })
    );
    // Prefrontal's discover_head_capability reads this index to find the head codemode provider.
    assert_eq!(
        serde_json::to_vec(&describe["tool_capabilities"]).unwrap(),
        br#"["basal:codemode/v1","basal:flow.manage/v1"]"#
    );
}

#[test]
fn role_describe_advertises_tool_and_direct_catalog_selectors() {
    let describe = basal_module::tool::describe();
    let capabilities = describe["capabilities"].as_array().unwrap();
    assert!(capabilities.contains(&json!("tool-catalog-tools/v1")));
    assert!(capabilities.contains(&json!("tool-catalog-direct/v1")));
}

#[test]
fn role_describe_tool_capabilities_match_catalog_tool_union() {
    let describe = basal_module::tool::describe();
    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let union: BTreeSet<String> = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|tool| {
            tool["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tag| tag.as_str().unwrap().to_owned())
        })
        .collect();
    assert_eq!(
        describe["tool_capabilities"],
        serde_json::to_value(&union).unwrap()
    );
    assert_eq!(
        union,
        ["basal:codemode/v1", "basal:flow.manage/v1"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    );
}

#[test]
fn catalog_refuses_requests_with_a_capability_filter() {
    use cortexkit_role_tool_provider::errors::INVALID_REQUEST;

    for request in [
        json!({"params":{"capabilities":["basal:flow.manage/v1"]}}),
        json!({"params":{"capabilities":[]}}),
        json!({"params":{"capabilities":null}}),
        json!({"preset":"head","params":{"capabilities":["basal:codemode/v1"]}}),
    ] {
        let error = basal_module::tool::catalog(request).unwrap_err();
        assert_eq!(error.code, INVALID_REQUEST);
        assert_eq!(error.detail, Some(json!({"field":"params.capabilities"})));
    }
}

#[test]
fn every_public_tool_declares_its_served_modes() {
    use cortexkit_role_tool_provider::catalog::{check_modes, serves_call_mode};
    let catalog = basal_module::tool::catalog(json!({"params":{}})).unwrap();
    let catalog: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(catalog).unwrap();
    let tools = catalog.tools;
    assert_eq!(
        tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["codemode", "flow"]
    );
    for (tool, expected) in tools.iter().zip([
        [CallMode::Classic].as_slice(),
        [CallMode::Classic, CallMode::Codemode].as_slice(),
    ]) {
        assert_eq!(check_modes(tool), Ok(()));
        // The tool-provider crate encodes a Classic-only list with no `modes` field.
        assert_eq!(
            tool.modes.as_deref().unwrap_or(&[CallMode::Classic]),
            expected,
            "{}",
            tool.name
        );
        assert!(serves_call_mode(tool, &CallMode::Classic));
        assert_eq!(
            serves_call_mode(tool, &CallMode::Codemode),
            tool.name == "flow"
        );
        assert!(!serves_call_mode(tool, &CallMode::Flow));
    }
}

#[test]
fn declares_call_modes_capability() {
    let manifest = serde_json::to_value(basal_module::manifest::manifest()).unwrap();
    assert!(
        manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .iter()
            .any(|cap| cap == "call-modes/v1")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_daemon_binds_derive_modes_and_missing_run_expiry_still_runs() {
    let root = common::scratch("legacy-modes");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    for (attributes, spelling) in [
        (
            json!({"agent_id":"agent","run_id":"parent-run"}),
            "codemode",
        ),
        (json!({"agent_id":"agent","flow_id":"flow"}), "flow"),
    ] {
        let route = subject
            .bind_route(&live, &subject.plain_stamp(), None, Some(attributes), None)
            .await
            .unwrap();
        let exchange = route
            .request(json!({"name":"codemode","arguments":{"code":"return 42;"}}))
            .await
            .unwrap();
        assert_mode_refusal(&exchange, spelling);
    }
    let classic = content_route(&subject, &live, subject.plain_stamp()).await;
    let result = response(
        &classic,
        json!({"name":"codemode","arguments":{"code":"return 42;"}}),
    )
    .await;
    assert_eq!(
        result["structuredContent"]["status"], "completed",
        "{result}"
    );
    assert_eq!(result["structuredContent"]["value"], 42, "{result}");
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}
