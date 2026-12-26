//! Exercise scoped provider calls and journaled retry delays with the real
//! confined JavaScript worker. An injectable clock advances retries and expiry
//! without sleeping.
use basal_core::channel::WorkerChannel;
use basal_core::{
    ActivationEnd, Clock, Config, InstallGate, InstallRequest, NoHooks, RunState, Runtime, Store,
};
use basal_host::core_host::CoreHost;
use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
use basal_host::flow_scope::{FlowScope, RegisteredScope, ScopedRoutes, flow_route_key};
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError, management_body, tool_body};
use basal_host::{CallRequest, Dispatched, Host};
use basal_proto::{CallKind, JsonText, Settlement};
use basal_testkit::harness::{World, test_manifest, wait_until};
use serde_json::{Value, json};
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};
use subc_protocol::{Principal, RouteTarget};

#[derive(Default)]
struct Wire {
    head_slots: Mutex<BTreeSet<(String, u32)>>,
    stall: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    closed: Mutex<Vec<u64>>,
    retained: Mutex<Vec<String>>,
    routes: Mutex<ScopedRoutes<u64>>,
    opens: Mutex<Vec<FlowScope>>,
    calls: Mutex<Vec<(Option<u64>, String, Value)>>,
    refusals: Mutex<VecDeque<WireError>>,
    open_refusals: Mutex<VecDeque<WireError>>,
    core_capable: Mutex<bool>,
    flow_authority: Mutex<bool>,
    target_scopes: Mutex<basal_host::target_scope::TargetScopes>,
    target_answers: Mutex<VecDeque<Result<Value, WireError>>>,
    target_asks: Mutex<Vec<Value>>,
    now: Mutex<i64>,
    keyed: Mutex<bool>,
}
impl Wire {
    fn invoke(&self, route: Option<u64>, module: &str, body: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((route, module.into(), body.clone()));
        if module == "mock" {
            let stall = self.stall.lock().unwrap().take();
            if let Some((entered, release)) = stall {
                entered.send(()).unwrap();
                release.recv_timeout(ACTIVATION_WAIT).unwrap();
            }
        }
        if let Some(refusal) = self.refusals.lock().unwrap().pop_front() {
            if matches!(refusal, WireError::ScopeCut(_))
                && let Some(route) = route
            {
                self.routes.lock().unwrap().closed(route, true);
            }
            return Err(refusal);
        }
        Ok(body
            .get("params")
            .or_else(|| body.get("arguments"))
            .cloned()
            .unwrap_or(body))
    }
    fn route(&self, flow: &str, target: &RouteTarget) -> Result<Option<u64>, WireError> {
        self.routes.lock().unwrap().route(flow, target, |scope| {
            let mut opens = self.opens.lock().unwrap();
            opens.push(scope.clone());
            if let Some(refusal) = self.open_refusals.lock().unwrap().pop_front() {
                return Err(refusal);
            }
            Ok(opens.len() as u64)
        })
    }

    fn target_lease(&self, params: Value) -> Result<Value, WireError> {
        let mut asks = self.target_asks.lock().unwrap();
        asks.push(params.clone());
        if let Some(answer) = self.target_answers.lock().unwrap().pop_front() {
            return answer;
        }
        Ok(
            json!({"ref":format!("target-{}",asks.len()),"epoch":1,"delegates":true,"expires_at_ms":params["expires_at_ms"].as_i64().unwrap()+600_000}),
        )
    }
}
impl Transport for Wire {
    fn supports_flow_authority(&self) -> bool {
        *self.flow_authority.lock().unwrap()
    }

    fn target_flow(
        &self,
        request: &CallRequest,
        call: &basal_host::target_scope::TargetCall,
    ) -> Result<String, WireError> {
        let mut cache = self.target_scopes.lock().unwrap();
        let result = cache.resolve(&request.flow_id, &request.run_id, call, *self.now.lock().unwrap(),
            |scope| self.routes.lock().unwrap().ended(&scope.route_key()),
            || self.target_lease(json!({"flow_id":request.flow_id,"version":call.version,"agent":call.agent,"expires_at_ms":call.expires_at_ms})),
        );
        for key in cache.take_retired() {
            self.configure_flow(&key, None);
        }
        let scope = result?;
        let key = scope.route_key();
        let targets = self
            .routes
            .lock()
            .unwrap()
            .targets(&request.route_key())
            .unwrap();
        self.configure_flow(
            &key,
            Some(RegisteredScope {
                selector: scope.selector(),
                targets,
            }),
        );
        Ok(key)
    }
    fn provider_ready(&self, flow: &str, module: &str, action: &str) -> Result<(), FlowRefusal> {
        self.routes.lock().unwrap().ready(flow, module, action)
    }
    fn configure_flow(&self, flow: &str, scope: Option<RegisteredScope>) {
        let dropped = self.routes.lock().unwrap().configure(flow, scope);
        self.closed.lock().unwrap().extend(dropped);
    }
    fn retain_flow_routes(&self, flow_id: &str, live: &std::collections::HashSet<String>) {
        self.retained.lock().unwrap().push(flow_id.into());
        let dropped = self
            .routes
            .lock()
            .unwrap()
            .retain_flow_routes_for(flow_id, live);
        self.closed.lock().unwrap().extend(dropped);
    }
    fn catalog(&self) -> Result<Value, WireError> {
        let mut modules = vec![
            json!({"module_id":"mock","roles":[{"role":"management_surface","operations":[{"name":"send","kind":"mutate"},{"name":"post","kind":"mutate"},{"name":"echo","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}],"control_ops":[]}),
            json!({"module_id":"plexus","roles":[{"role":"management_surface","operations":[{"name":"pr.comment","kind":"mutate"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}],"control_ops":[]}),
        ];
        if *self.keyed.lock().unwrap() {
            modules[0]["roles"][0]["operations"] =
                json!([{"name":"echo","kind":"query"},{"name":"post","kind":"mutate"}]);
            modules[0]["roles"].as_array_mut().unwrap().push(json!({"role":"tool_provider","tools":[{"name":"send","execution_mode":"mutating","schema":{}}],"identity_scope":[],"config_schema":{},"observability":[],"concurrency":"serial","emits_push":false,"sub_supervises":false}));
        }
        modules.push(json!({"module_id":"prefrontal", "capabilities":{"provides":if *self.core_capable.lock().unwrap() {vec!["flow-scopes/v1"]} else {vec![]}}, "roles":[{"role":"management_surface","operations":[{"name":"board.read","kind":"query"},{"name":"work.unsettled","kind":"query"},{"name":"board.write","kind":"mutate"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]}));
        Ok(json!({"generation":1,"modules":modules,"subc_ops":[]}))
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_ne!(op, "flow.install_status", "approval is local");
        if op == "sink.digest" {
            self.calls
                .lock()
                .unwrap()
                .push((None, module.into(), management_body(op, params)));
            if let Some(refusal) = self.refusals.lock().unwrap().pop_front() {
                return Err(refusal);
            }
            return Ok(json!({"disposition":"stored","fire_id":"wf-test","replayed":false}));
        }
        self.invoke(None, module, management_body(op, params))
    }
    fn tool(&self, module: &str, name: &str, args: Value, key: &str) -> Result<Value, WireError> {
        self.invoke(None, module, tool_body(name, args, key)?)
    }
    fn management_for_flow(
        &self,
        flow: &str,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        let route = self.route(
            flow,
            &RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
        )?;
        self.invoke(route, module, management_body(op, params))
    }
    fn tool_for_flow(
        &self,
        flow: &str,
        module: &str,
        name: &str,
        args: Value,
        key: &str,
    ) -> Result<Value, WireError> {
        let route = self.route(
            flow,
            &RouteTarget::ToolProvider {
                module_id: module.into(),
            },
        )?;
        self.invoke(route, module, tool_body(name, args, key)?)
    }
}

fn scope(epoch: u64) -> RegisteredScope {
    RegisteredScope {
        selector: FlowScope {
            owner: Principal::Reserved {
                module_id: "basal".into(),
            },
            scope_ref: "flow:flow-test".into(),
            epoch,
        },
        targets: ["mock".into()].into_iter().collect(),
    }
}
struct Fixture {
    world: World,
    wire: Arc<Wire>,
    clock: Clock,
    rt: Runtime,
}
// Healthy scoped calls keep the production activation budget under host load.
const ACTIVATION_WAIT: Duration = Duration::from_secs(60);

impl Fixture {
    fn new(tag: &str, script: &str, registered: bool, owned: bool) -> Self {
        Self::with_hooks(
            tag,
            script,
            registered,
            owned,
            ACTIVATION_WAIT,
            Arc::new(NoHooks),
        )
    }
    fn with_hooks(
        tag: &str,
        script: &str,
        registered: bool,
        owned: bool,
        activation_deadline: Duration,
        hooks: Arc<dyn basal_core::hooks::Hooks>,
    ) -> Self {
        Self::with_host_options(
            tag,
            script,
            registered,
            owned,
            activation_deadline,
            hooks,
            false,
        )
    }
    fn with_host_options(
        tag: &str,
        script: &str,
        registered: bool,
        owned: bool,
        activation_deadline: Duration,
        hooks: Arc<dyn basal_core::hooks::Hooks>,
        keyed: bool,
    ) -> Self {
        let world = World::new(tag);
        let wire = Arc::new(Wire::default());
        *wire.keyed.lock().unwrap() = keyed;
        let clock = Clock::manual(1_000);
        let catalog = Arc::new(SubcCatalog::new(wire.clone()));
        let host = Arc::new(RoutingHost::new(
            Arc::new(
                ModuleOpsHost::new(wire.clone(), catalog).with_idempotent_ops(if keyed {
                    [("mock".into(), "send".into())].into_iter().collect()
                } else {
                    Default::default()
                }),
            ),
            Arc::new(CoreHost::new(wire.clone())),
        ));
        let rt = {
            let runtime = Runtime::new(
                Arc::new(Store::open(world.store_path(), world.durability).unwrap()),
                host,
                Arc::new(world.catalog.clone()),
                hooks,
                Some(world.source.clone()),
                Config {
                    activation_deadline,
                    // Without a registered route, these tests exercise the
                    // dispatch refusal, not the earlier activation gate.
                    install_gate: if registered {
                        InstallGate::Core
                    } else {
                        InstallGate::Off
                    },
                    clock: clock.clone(),
                    deferral_retry: Duration::from_millis(100),
                    auto_resume: false,
                    ..Config::default()
                },
            )
            .expect("runtime startup");
            runtime.retain_detail_for_test().expect("rig inspection");
            runtime
        };
        let mut manifest = test_manifest();
        manifest.as_object_mut().unwrap().remove("llm");
        manifest["ops"] = json!([{"module":"mock","op":"send"}]);
        let installed = rt
            .install(&InstallRequest {
                script: script.into(),
                manifest: manifest.to_string(),
                author: if owned { "ALF" } else { "operator" }.into(),
                loop_override: false,
            })
            .unwrap();
        rt.approve("flow-test", 1, &installed.code_hash, "approval")
            .unwrap();
        let fixture = Self {
            world,
            wire,
            clock,
            rt,
        };
        if registered {
            fixture.configure_head("flow-test", 1, scope(1));
        }
        fixture
    }

    fn configure_head(&self, flow: &str, version: u32, registered: RegisteredScope) {
        self.wire
            .configure_flow(&flow_route_key(flow, version), Some(registered));
        self.wire
            .head_slots
            .lock()
            .unwrap()
            .insert((flow.into(), version));
        self.rt.set_test_flow_head_ready(flow, version, true);
    }

    fn approved_hash(&self) -> String {
        basal_core::ids::hex(
            &self
                .rt
                .store()
                .read(|c| basal_core::install::approved(c, "flow-test"))
                .unwrap()
                .unwrap()
                .code_hash,
        )
    }
    fn admit(&self, trigger: &str) -> String {
        self.rt
            .admit_trigger("flow-test", trigger, JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .into()
    }
    fn restart(self) -> Self {
        let Self {
            world,
            wire,
            clock,
            rt,
        } = self;
        let install_gate = rt.config().install_gate;
        drop(rt);
        world.mock.detach();
        let catalog = Arc::new(SubcCatalog::new(wire.clone()));
        let keyed = *wire.keyed.lock().unwrap();
        let host = Arc::new(RoutingHost::new(
            Arc::new(
                ModuleOpsHost::new(wire.clone(), catalog).with_idempotent_ops(if keyed {
                    [("mock".into(), "send".into())].into_iter().collect()
                } else {
                    Default::default()
                }),
            ),
            Arc::new(CoreHost::new(wire.clone())),
        ));
        let rt = {
            let runtime = Runtime::new(
                Arc::new(Store::open(world.store_path(), world.durability).unwrap()),
                host,
                Arc::new(world.catalog.clone()),
                Arc::new(NoHooks),
                Some(world.source.clone()),
                Config {
                    install_gate,
                    clock: clock.clone(),
                    auto_resume: false,
                    ..Config::default()
                },
            )
            .expect("runtime startup");
            runtime.retain_detail_for_test().expect("rig inspection");
            runtime
        };
        for (flow, version) in wire.head_slots.lock().unwrap().iter() {
            rt.set_test_flow_head_ready(flow, *version, true);
        }
        Self {
            world,
            wire,
            clock,
            rt,
        }
    }
    fn activate(&self, run: &str) {
        self.rt.startable().unwrap();
        self.rt.resume(run).unwrap();
        self.rt.quiesce();
    }
    fn defer(&self, reason: RefusalReason) -> String {
        let queue = if matches!(
            reason,
            RefusalReason::ConsentUnavailable
                | RefusalReason::AgentRetired
                | RefusalReason::ResourceBusy
        ) {
            &self.wire.refusals
        } else {
            &self.wire.open_refusals
        };
        queue
            .lock()
            .unwrap()
            .push_back(basal_host::transport::refusal(
                subc_protocol::ErrorBody::new(reason.as_str(), "ignored"),
            ));
        let run = self.admit("one");
        self.activate(&run);
        run
    }
    fn retry_at(&self, run: &str) -> i64 {
        self.rt.fixture_deferral(run, 0).unwrap().retry_not_before
    }
    fn target_deadline(&self, run: &str) -> i64 {
        let intent = self.rt.fixture_call_state(run, 0).unwrap().intent.unwrap();
        serde_json::from_str::<Value>(intent.frozen_request.as_str()).unwrap()["expires_at_ms"]
            .as_i64()
            .unwrap()
    }
    fn sends(&self) -> usize {
        self.wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, v)| v["method"] == "send" || v["name"] == "send")
            .count()
    }
}
const SCRIPT: &str = "return await ops.call('mock','send',{value:7});";

#[derive(Default)]
struct LiveCallRetirementProbe {
    context: Mutex<Option<(Runtime, Arc<Wire>)>>,
    observed: std::sync::atomic::AtomicBool,
}
impl basal_core::hooks::Hooks for LiveCallRetirementProbe {
    fn at(&self, run: &str, boundary: &basal_core::hooks::Boundary) -> basal_core::hooks::Step {
        if *boundary == basal_core::hooks::Boundary::DriverBeforeClose {
            let (rt, wire) = self.context.lock().unwrap().clone().unwrap();
            // Drain the dispatch threads before ending the run, so the counter
            // observes every unregister while the run is still live.
            rt.quiesce();
            assert_eq!(rt.run(run).unwrap().state, RunState::Running);
            assert_eq!(
                wire.calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, module, body)| module == "mock" && body["method"] == "send")
                    .count(),
                3
            );
            assert!(
                wire.retained.lock().unwrap().is_empty(),
                "live calls must not run route retirement"
            );
            self.observed
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        basal_core::hooks::Step::Continue
    }
}

#[test]
fn live_calls_do_not_retire_flow_routes_until_the_run_ends() {
    let probe = Arc::new(LiveCallRetirementProbe::default());
    let f = Fixture::with_hooks(
        "live-call-retirement",
        "for (let n=0;n<3;n++) await ops.call('mock','send',{n}); return 7;",
        true,
        true,
        ACTIVATION_WAIT,
        probe.clone(),
    );
    f.wire.retained.lock().unwrap().clear();
    *probe.context.lock().unwrap() = Some((f.rt.clone(), f.wire.clone()));
    let run = f.admit("several-calls");
    f.activate(&run);
    *probe.context.lock().unwrap() = None;
    assert!(probe.observed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(*f.wire.retained.lock().unwrap(), vec!["flow-test"]);
}

fn approve_second_version(f: &Fixture, shared: bool) {
    let mut manifest = test_manifest();
    manifest.as_object_mut().unwrap().remove("llm");
    manifest["version"] = json!(2);
    manifest["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    manifest["ops"] = json!([{"module":"mock","op":"send"}]);
    let installed =
        f.rt.install(&InstallRequest {
            script: SCRIPT.into(),
            manifest: manifest.to_string(),
            author: "ALF".into(),
            loop_override: false,
        })
        .unwrap();
    f.rt.approve("flow-test", 2, &installed.code_hash, "approval-2")
        .unwrap();
    f.configure_head("flow-test", 2, scope(if shared { 1 } else { 2 }));
}

#[test]
fn v1_closing_dispatch_keeps_its_route_while_v2_scope_registers() {
    for shared in [false, true] {
        let f = Fixture::new("version-overlap", SCRIPT, true, true);
        let (entered, waiting) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        *f.wire.stall.lock().unwrap() = Some((entered, stalled));
        let first = f.admit("v1");
        let rt = f.rt.clone();
        let first_id = first.clone();
        let activation = std::thread::spawn(move || rt.resume(&first_id).unwrap());
        waiting.recv_timeout(ACTIVATION_WAIT).unwrap();
        assert_eq!(
            f.wire.opens.lock().unwrap().as_slice(),
            &[scope(1).selector]
        );
        approve_second_version(&f, shared);
        assert!(f.wire.closed.lock().unwrap().is_empty());
        let cancel = {
            let rt = f.rt.clone();
            let first = first.clone();
            std::thread::spawn(move || rt.cancel(&first, "operator"))
        };
        wait_until(
            Instant::now() + ACTIVATION_WAIT,
            "v1 to seal Closing",
            || f.rt.fixture_routing(&first) == Some(basal_core::run_store::Routing::Closing),
        )
        .unwrap();
        // A second version may register its scope, but the same flow's slot
        // stays held until the first version's authorized entrant has drained.
        let second = f.admit("v2");
        assert!(
            matches!(f.rt.resume(&second).unwrap(),basal_core::ActivationEnd::Waiting {holder} if holder == first)
        );
        assert!(f.wire.closed.lock().unwrap().is_empty());
        let target = RouteTarget::ManagementSurface {
            module_id: "mock".into(),
        };
        assert_eq!(
            f.wire
                .route(&flow_route_key("flow-test", 1), &target)
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            f.wire
                .route(&flow_route_key("flow-test", 2), &target)
                .unwrap(),
            Some(if shared { 1 } else { 2 })
        );
        release.send(()).unwrap();
        activation.join().unwrap();
        cancel.join().unwrap().unwrap();
        f.rt.quiesce();
        assert_eq!(f.rt.run(&first).unwrap().state, RunState::Cancelled);
        f.rt.resume(&second).unwrap();
        assert_eq!(f.rt.run(&second).unwrap().state, RunState::Succeeded);
        assert!(matches!(
            f.wire.route(&flow_route_key("flow-test", 1), &target),
            Err(WireError::Typed(_))
        ));
        assert_eq!(
            *f.wire.closed.lock().unwrap(),
            if shared { vec![] } else { vec![1] }
        );
        f.rt.uninstall_flow("flow-test").unwrap();
        assert_eq!(
            *f.wire.closed.lock().unwrap(),
            if shared { vec![1] } else { vec![1, 2] }
        );
    }
}

#[test]
fn needs_reconcile_v1_keeps_its_route_when_v2_scope_registers() {
    let f = Fixture::new("version-reconcile", SCRIPT, true, true);
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::Unknown("reply lost".into()));
    let first = f.admit("v1");
    f.activate(&first);
    assert_eq!(f.rt.run(&first).unwrap().state, RunState::NeedsReconcile);
    approve_second_version(&f, false);
    let second = f.admit("v2");
    assert!(matches!(
        f.rt.resume(&second).unwrap(),
        basal_core::ActivationEnd::Waiting { .. }
    ));
    let target = RouteTarget::ManagementSurface {
        module_id: "mock".into(),
    };
    assert_eq!(
        f.wire
            .route(&flow_route_key("flow-test", 1), &target)
            .unwrap(),
        Some(1)
    );
    assert!(f.wire.closed.lock().unwrap().is_empty());
    f.rt.cancel(&first, "operator").unwrap();
    // Terminal close does not erase the ambiguous send. Its open obligation
    // retains the old authority until an outcome or reconciliation settles it.
    assert!(f.wire.closed.lock().unwrap().is_empty());
    assert_eq!(
        f.wire
            .route(&flow_route_key("flow-test", 1), &target)
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        f.rt.store()
            .read(|c| Ok(basal_core::run_store_sql::obligation(c, &first, 0)?
                .unwrap()
                .state))
            .unwrap(),
        basal_core::run_store_sql::ObligationState::Unknown
    );
}

#[test]
fn instance_provider_uses_the_basal_slot_for_its_own_flow_id() {
    let f = Fixture::new("instance-scope", SCRIPT, true, true);
    let agent = "agent_47120287c700722b";
    f.world.catalog.add_named_agent(agent, "Renamable");
    let mut m = test_manifest();
    m["id"] = json!("dark-wake");
    m["sinks"][0]["agent"] = json!("$self");
    m["status"] = json!(["$self"]);
    m["facts"]["targets"] = json!(["$self"]);
    f.rt.register_approved_package_fixture(SCRIPT, &m.to_string())
        .unwrap();
    let id = f.rt.ensure_instance("dark-wake", 1, agent, 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut returned = scope(17);
    returned.selector.scope_ref = format!("flow:{id}");
    let run =
        f.rt.admit_trigger(&id, "instance", JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
    assert!(matches!(
        f.rt.resume(&run).unwrap(),
        ActivationEnd::Deferred { .. }
    ));
    assert!(f.wire.opens.lock().unwrap().is_empty());
    f.configure_head(&id, 1, returned.clone());
    f.clock.advance(1_000);
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(*f.wire.opens.lock().unwrap(), vec![returned.selector]);
    let calls = f.wire.calls.lock().unwrap();
    assert!(
        !calls
            .iter()
            .any(|(_, _, body)| body["method"] == "flow.install_status")
    );
    assert!(
        calls
            .iter()
            .any(|(route, _, body)| *route == Some(1) && body["method"] == "send")
    );
}

#[test]
fn only_the_uncaught_readiness_rejection_object_is_exempt_from_failures() {
    for script in [
        "Date.now(); return await ops.call('mock','send',{});",
        // A later delivered call must not replace the originating position.
        "Date.now(); let rejection; try { await ops.call('mock','send',{}); } catch (e) { rejection=e; } Date.now(); rejection.name='Changed'; rejection.data=null; throw rejection;",
    ] {
        let uncaught = Fixture::new("uncaught-readiness", script, false, true);
        let run = uncaught.admit("one");
        // The unregistered scope first waits out its 60 s readiness grace;
        // only then does the refusal reach the script.
        uncaught.activate(&run);
        uncaught.clock.set(61_000);
        uncaught.activate(&run);
        assert_eq!(
            uncaught.rt.run(&run).unwrap().error_kind.as_deref(),
            Some("readiness_rejection")
        );
        assert_eq!(
            uncaught.rt.flow_health().unwrap()[0].consecutive_failures,
            0
        );
        assert_eq!(uncaught.rt.calls(&run).unwrap()[1].position, 1);
    }
    for script in [
        "try { await ops.call('mock','send',{}); } catch (_) {} throw new Error('unrelated');",
        "try { await ops.call('mock','send',{}); } catch (e) { const fake = new Error(e.message); fake.name=e.name; fake.data=e.data; throw fake; }",
        "try { await ops.call('mock','send',{}); } catch (_) {} throw 'unrelated';",
        "try { await ops.call('mock','send',{}); } catch (_) {} throw null;",
    ] {
        let caught = Fixture::new("caught-then-throw", script, false, true);
        let run = caught.admit("one");
        caught.activate(&run);
        caught.clock.set(61_000);
        caught.activate(&run);
        assert_eq!(
            caught.rt.run(&run).unwrap().error_kind.as_deref(),
            Some("script")
        );
        assert_eq!(caught.rt.flow_health().unwrap()[0].consecutive_failures, 1);
    }

    // Both rejections are genuine host errors. Only the uncaught one's row
    // determines whether the failure is a readiness problem.
    let other_host = Fixture::new(
        "caught-readiness-then-host-rejection",
        "try { await ops.call('mock','send',{}); } catch (_) {} return await sink.digest('ALF',{title:'denied'});",
        false,
        true,
    );
    other_host
        .wire
        .refusals
        .lock()
        .unwrap()
        .push_back(basal_host::transport::refusal(
            subc_protocol::ErrorBody::new("denied", "denied"),
        ));
    let run = other_host.admit("one");
    other_host.activate(&run);
    other_host.clock.set(61_000);
    other_host.activate(&run);
    assert_eq!(
        other_host.rt.run(&run).unwrap().error_kind.as_deref(),
        Some("script")
    );
    assert_eq!(
        other_host.rt.flow_health().unwrap()[0].consecutive_failures,
        1
    );
    let calls = other_host.rt.calls(&run).unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|call| call.outcome.as_ref().unwrap().settlement == Settlement::Rejected)
    );
}

#[test]
fn module_ops_open_under_basal_selector_and_reuse_across_runs() {
    let f = Fixture::new("scope-reuse", SCRIPT, true, true);
    for trigger in ["first", "second"] {
        let run = f.admit(trigger);
        f.activate(&run);
        assert_eq!(f.rt.run(&run).unwrap().state, RunState::Succeeded);
    }
    assert_eq!(*f.wire.opens.lock().unwrap(), vec![scope(1).selector]);
    assert_eq!(f.sends(), 2);
    assert!(
        f.wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, v)| v["method"] == "send")
            .all(|(route, _, _)| *route == Some(1))
    );
}

#[test]
fn new_epoch_or_ref_drops_the_old_route() {
    let f = Fixture::new("scope-epoch", SCRIPT, true, true);
    for (n, scope) in [
        (1, scope(1)),
        (2, scope(2)),
        (3, {
            let mut s = scope(2);
            s.selector.scope_ref = "replacement".into();
            s
        }),
    ] {
        f.configure_head("flow-test", 1, scope);
        let run = f.admit(&n.to_string());
        f.activate(&run);
    }
    assert_eq!(f.wire.opens.lock().unwrap().len(), 3);
    // Route ids count opens, so a new epoch closes route 1 and a new
    // scope_ref closes route 2; the current route 3 stays open.
    assert_eq!(*f.wire.closed.lock().unwrap(), vec![1, 2]);
}

#[test]
fn all_flows_without_scope_defer_then_reject_unsent_after_grace() {
    for owned in [true, false] {
        let f = Fixture::new("no-scope", SCRIPT, false, owned);
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(f.rt.run(&run).unwrap().state, RunState::Suspended);
        assert_eq!(
            f.rt.calls(&run).unwrap()[0].dispatch,
            basal_core::DispatchState::Deferred
        );
        assert_eq!(f.sends(), 0);
        f.clock.set(61_000);
        f.activate(&run);
        assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
        assert_eq!(f.sends(), 0);
        assert!(f.wire.opens.lock().unwrap().is_empty());
        let call = &f.rt.calls(&run).unwrap()[0];
        assert_ne!(call.dispatch, basal_core::DispatchState::Deferred);
        let error: Value =
            serde_json::from_str(call.outcome.as_ref().unwrap().value.as_str()).unwrap();
        assert_eq!(error["code"], "no_flow_scope");
        assert_eq!(error["module"], "mock");
        let health = &f.rt.flow_health().unwrap()[0];
        assert_eq!(health.consecutive_failures, 0);
        assert!(
            health
                .waiting_reason
                .as_ref()
                .unwrap()
                .contains("waiting for core")
        );
        let counts: (i64, i64) =
            f.rt.store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT SUM(runs),SUM(dispatches) FROM rate_windows",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?)
                })
                .unwrap();
        assert_eq!(counts, (1, 0));
    }
}

fn assert_deferred(reason: RefusalReason) {
    let f = Fixture::new(reason.as_str(), SCRIPT, true, true);
    let run = f.defer(reason);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Suspended);
    assert_eq!(
        f.rt.calls(&run).unwrap()[0].dispatch,
        basal_core::DispatchState::Deferred
    );
    assert_eq!(f.retry_at(&run), 1100);
    let health = &f.rt.flow_health().unwrap()[0];
    assert_eq!(health.consecutive_failures, 0);
    assert!(!health.auto_disabled);
    let detail = health.waiting_reason.as_ref().unwrap();
    assert!(detail.contains(reason.as_str()) && detail.contains("mock") && detail.contains("send"));
    let before = f.rt.calls(&run).unwrap()[0].clone();
    f.clock.set(1100);
    f.activate(&run);
    let after = f.rt.calls(&run).unwrap()[0].clone();
    assert_eq!(after.position, before.position);
    assert_eq!(after.idempotency_key, before.idempotency_key);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(after.attempts, 2);
}
macro_rules! mapping {
    ($name:ident,$reason:ident) => {
        #[test]
        fn $name() {
            assert_deferred(RefusalReason::$reason);
        }
    };
}
mapping!(scope_not_carrier_is_deferred_unsent, ScopeNotCarrier);
mapping!(scope_ended_is_deferred_unsent, ScopeEnded);
mapping!(scope_not_live_is_deferred_unsent, ScopeNotLive);
mapping!(scope_epoch_required_is_deferred_unsent, ScopeEpochRequired);
mapping!(scope_not_synced_is_deferred_unsent, ScopeNotSynced);
mapping!(scope_changed_is_deferred_unsent, ScopeChanged);
mapping!(scope_unsupported_is_deferred_unsent, ScopeUnsupported);
#[test]
fn daemon_target_flow_unsupported_defers_without_dispatch_or_failure_count() {
    let f = Fixture::new("target-unsupported", SCRIPT, true, true);
    let run = f.defer(RefusalReason::TargetFlowUnsupported);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Suspended);
    assert_eq!(f.sends(), 0);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    assert_eq!(
        f.rt.calls(&run).unwrap()[0].dispatch,
        basal_core::DispatchState::Deferred
    );
    f.clock.set(61_000);
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    assert_eq!(f.sends(), 0);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    let dispatches: i64 = f
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT SUM(dispatches) FROM rate_windows", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(dispatches, 0);
}

#[test]
fn flow_scope_required_from_multiple_targets_fails_unsent_without_retry() {
    for module in ["mock", "plexus"] {
        let f = Fixture::new("scope-required", SCRIPT, true, true);
        let mut manifest = test_manifest();
        manifest.as_object_mut().unwrap().remove("llm");
        manifest["version"] = json!(2);
        manifest["changes"] =
            json!("Changes the test behavior to exercise an upgrade while retaining its state.");
        manifest["ops"] =
            json!([{"module":module,"op":if module=="mock" {"send"} else {"pr.comment"}}]);
        let op = if module == "mock" {
            "send"
        } else {
            "pr.comment"
        };
        // The provider code is authoritative even when its optional detail
        // differs between providers; prose and transmission hints are not parsed.
        let body = subc_protocol::ErrorBody::new("flow_scope_required", "no scope")
            .with_detail(json!({"transmission":"not_sent"}));
        f.wire
            .open_refusals
            .lock()
            .unwrap()
            .push_back(basal_host::transport::refusal(body));
        if module == "plexus" {
            // The transport's catalog resolves both test targets as ordinary
            // mutating operations; each is approved independently.
            let installed =
                f.rt.install(&InstallRequest {
                    script: format!("return await ops.call('{module}','{op}',{{}});"),
                    manifest: manifest.to_string(),
                    author: "ALF".into(),
                    loop_override: true,
                })
                .unwrap();
            f.rt.approve("flow-test", 2, &installed.code_hash, "approval-2")
                .unwrap();
            let mut registered = scope(2);
            registered.targets.insert(module.into());
            f.configure_head("flow-test", 2, registered);
        }
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
        let call = &f.rt.calls(&run).unwrap()[0];
        assert_ne!(call.dispatch, basal_core::DispatchState::Deferred);
        assert_eq!(call.attempts, 1);
        let value: Value =
            serde_json::from_str(call.outcome.as_ref().unwrap().value.as_str()).unwrap();
        assert_eq!(value["code"], "flow_scope_required");
        assert_eq!(value["module"], module);
        assert_eq!(f.sends(), 0);
    }
}

#[test]
fn resource_busy_wait_uses_relative_hint_and_counts_against_expiry() {
    let f = Fixture::new("busy-expiry", SCRIPT, true, true);
    let mut refusal = FlowRefusal::new(RefusalReason::ResourceBusy, "mock", "send");
    refusal.retry_after_ms = Some(250);
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::Typed(refusal));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(f.retry_at(&run), 1250);
    f.clock.set(1249);
    assert!(f.rt.startable().unwrap().is_empty());
    assert_eq!(f.sends(), 1);
    let deadline = f.rt.run(&run).unwrap().deadline_at.unwrap();
    f.clock.set(deadline);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    assert_eq!(
        f.rt.run(&run).unwrap().error_kind.as_deref(),
        Some("deadline")
    );
    assert_eq!(f.sends(), 1);
    let open: i64 =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT COUNT(*) FROM obligations WHERE run_id=?1 AND state<>'settled'",
                    [&run],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(open, 0);
    let call = f.rt.fixture_call_state(&run, 0).unwrap();
    let outcome: Value =
        serde_json::from_str(call.arrival.as_ref().unwrap().value.as_str()).unwrap();
    assert_eq!(outcome["code"], "resource_busy");
    f.rt.recover().unwrap();
    assert!(f.rt.startable().unwrap().is_empty());
    assert_eq!(f.sends(), 1);
}

#[test]
fn resource_busy_hint_is_capped_by_existing_run_deadline() {
    let f = Fixture::new("busy-hint-cap", SCRIPT, true, true);
    let mut refusal = FlowRefusal::new(RefusalReason::ResourceBusy, "mock", "send");
    refusal.retry_after_ms = Some(u64::MAX);
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::Typed(refusal));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(
        f.retry_at(&run),
        f.rt.run(&run).unwrap().deadline_at.unwrap()
    );
}

#[test]
fn scope_close_follows_new_install_selector_without_reopening_the_old_route() {
    let f = Fixture::new("scope-close-host", SCRIPT, true, true);
    let first = f.admit("first");
    f.activate(&first);
    f.wire.routes.lock().unwrap().closed(1, true);
    let second = f.admit("second");
    f.activate(&second);
    assert_eq!(f.rt.run(&second).unwrap().state, RunState::Suspended);
    assert_eq!(f.wire.opens.lock().unwrap().len(), 1);
    f.configure_head("flow-test", 1, scope(2));
    f.clock.set(1100);
    f.activate(&second);
    assert_eq!(f.rt.run(&second).unwrap().state, RunState::Succeeded);
    assert_eq!(f.wire.opens.lock().unwrap()[1], scope(2).selector);
}

#[test]
fn consent_unavailable_waits_for_explicit_grant_and_names_provider_action() {
    let f = Fixture::new("consent-wait", SCRIPT, true, true);
    let run = f.defer(RefusalReason::ConsentUnavailable);
    assert_eq!(f.retry_at(&run), i64::MAX);
    f.clock.set(5000);
    assert!(f.rt.startable().unwrap().is_empty());
    let health = f.rt.flow_health().unwrap();
    let reason = health[0].waiting_reason.as_ref().unwrap();
    assert!(
        reason.contains("consent_unavailable")
            && reason.contains("mock")
            && reason.contains("send")
    );
    assert!(f.rt.decision_cards().unwrap().is_empty());
}

#[test]
fn agent_retired_fails_and_basal_disables_without_auto_disable_count() {
    let f = Fixture::new(
        "retired",
        "return await sink.digest('ALF',{title:'retired'});",
        true,
        true,
    );
    let run = f.defer(RefusalReason::AgentRetired);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    let flow = f.rt.flow("flow-test").unwrap().unwrap();
    assert!(!flow.enabled);
    assert_eq!(flow.disabled_by.as_deref(), Some("basal"));
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    assert!(f.rt.decision_cards().unwrap().is_empty());
    assert_eq!(f.sends(), 0);
}

#[test]
fn unsupported_target_preflight_waits_then_rejects_without_sending() {
    let f = Fixture::new(
        "activation-cap",
        "return await ops.call('mock','send',{}).catch(e=>e.data.code);",
        true,
        true,
    );
    let mut head = scope(1);
    head.targets.clear();
    f.configure_head("flow-test", 1, head);
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(f.rt.activation_count(&run).unwrap(), 1);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Suspended);
    f.clock.set(61_000);
    f.activate(&run);
    assert_eq!(f.rt.activation_count(&run).unwrap(), 2);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(
        f.rt.run(&run).unwrap().result.as_deref(),
        Some("\"target_flow_unsupported\"")
    );
    assert_eq!(f.sends(), 0);
    assert!(
        f.rt.flow_health().unwrap()[0]
            .waiting_reason
            .as_ref()
            .unwrap()
            .contains("mock")
    );
}

#[test]
fn carrier_core_payload_and_route_remain_unchanged() {
    let f = Fixture::new(
        "core-carrier",
        "return await sink.digest('ALF',{title:'title',body:'body'});",
        true,
        true,
    );
    let run = f.admit("one");
    f.activate(&run);
    let state = f.rt.run(&run).unwrap();
    assert_eq!(state.state, RunState::Succeeded, "{state:#?}");
    let calls = f.wire.calls.lock().unwrap();
    let (route, module, body) = calls
        .iter()
        .find(|(_, _, v)| v["method"] == "sink.digest")
        .unwrap();
    assert_eq!(*route, None);
    assert_eq!(module, "prefrontal");
    assert!(f.wire.opens.lock().unwrap().is_empty());
    let intent = f.rt.calls(&run).unwrap()[0].request.clone().unwrap();
    assert_eq!(
        body,
        &management_body(
            "sink.digest",
            serde_json::from_str(intent.as_str()).unwrap()
        )
    );
    assert!(body["params"].get("scope").is_none() && body["params"].get("flow").is_none());
}

#[test]
fn a_stalled_scope_activation_deadline_reaps_its_worker() {
    for route_timeout in [false, true] {
        let f = Fixture::new(
            "scope-activation-wait",
            "await ops.call('mock','send',{n:7}); return await ops.call('mock','send',{n:8});",
            true,
            true,
        );
        let run = f.admit("one");
        let mut worker = f.world.source.spawn().expect("worker");
        // Only provider dispatch reads this queue. Hold its reply without blocking
        // the install gate, deadline checks, SQLite or another flow's actor.
        let mut held_reply = f.wire.refusals.lock().unwrap();
        if route_timeout {
            held_reply.push_back(WireError::TimedOut(
                "synthetic provider route timeout".into(),
            ));
        }
        let (began, beginning) = mpsc::channel();
        let driver = {
            let rt = f.rt.clone();
            let run = run.clone();
            std::thread::spawn(move || {
                let started = Instant::now();
                began.send(started).unwrap();
                let end = rt.activate(&run, &mut worker);
                (end, worker)
            })
        };
        let started = beginning.recv_timeout(ACTIVATION_WAIT).unwrap();
        // The run passes its own deadline while the provider holds the reply.
        // An activation's time limit alone would only start another one. A call
        // that has not reached the provider by then would be refused unsent.
        let sending = wait_until(
            started + ACTIVATION_WAIT,
            "the call to reach the provider",
            || f.sends() == 1,
        );
        f.clock
            .advance(i64::try_from(f.rt.config().limits.default_deadline.as_millis()).unwrap());
        let killed = wait_until(
            started + ACTIVATION_WAIT,
            "deadline to reap the worker",
            || {
                f.world
                    .source
                    .counts
                    .live_pid
                    .load(std::sync::atomic::Ordering::SeqCst)
                    == 0
            },
        );
        let kill_time = started.elapsed();
        let closing = wait_until(
            Instant::now() + ACTIVATION_WAIT,
            "deadline to seal the run Closing",
            || f.rt.fixture_routing(&run) == Some(basal_core::run_store::Routing::Closing),
        );
        let still_draining = !driver.is_finished();
        let queued =
            f.rt.admit_trigger("flow-test", "while-closing", JsonText::null())
                .unwrap()
                .run_id()
                .unwrap()
                .to_owned();
        let held_slot = f.rt.resume(&queued).unwrap();

        let mut manifest = test_manifest();
        manifest["id"] = json!("independent-flow");
        let spec = f.world.spec_with(&f.rt, "return 2;", &manifest).unwrap();
        let mut independent_head = scope(1);
        independent_head.selector.scope_ref = "flow:independent-flow".into();
        f.configure_head("independent-flow", 1, independent_head);
        let other = f.rt.admit(&spec).unwrap().run_id().unwrap().to_owned();
        let mut other_worker = f.world.source.spawn().expect("independent worker");
        let (finished, finish) = mpsc::channel();
        let independent = {
            let rt = f.rt.clone();
            std::thread::spawn(move || {
                let result = rt.activate(&other, &mut other_worker);
                finished.send(result).unwrap();
            })
        };
        let independent_result = finish.recv_timeout(ACTIVATION_WAIT);
        // Returning a terminal result before the reply is no longer the contract:
        // Closing retains the flow slot until its already-authorized entrant drains.
        // The child and independent flows must nevertheless make progress on time.
        drop(held_reply);
        wait_until(
            Instant::now() + ACTIVATION_WAIT,
            "close to finish after the held reply",
            || driver.is_finished(),
        )
        .expect("bounded drain");
        let (end, mut worker) = driver.join().unwrap();
        independent.join().unwrap();
        let reaped = worker.exited(ACTIVATION_WAIT);
        worker.kill();
        f.rt.quiesce();
        sending.expect("the provider call never started");
        killed.expect("deadline did not reap its worker");
        closing.expect("deadline did not seal the run");
        assert!(
            kill_time < Config::default().activation_deadline,
            "deadline reap took {kill_time:?}"
        );
        assert!(still_draining, "close did not retain the in-flight entrant");
        assert!(matches!(held_slot,basal_core::ActivationEnd::Waiting {holder} if holder == run));
        let independent_end = independent_result
            .expect("another flow was blocked")
            .unwrap();
        assert!(
            matches!(&independent_end, basal_core::ActivationEnd::Succeeded {value} if value == "2"),
            "{independent_end:?}"
        );
        assert!(
            matches!(end.unwrap(), basal_core::ActivationEnd::Failed {kind,..} if kind == "deadline")
        );
        assert_eq!(
            f.rt.run(&run).unwrap().error_kind.as_deref(),
            Some("deadline")
        );
        assert_eq!(
            f.sends(),
            1,
            "the sealed run must execute no later script call"
        );
        assert!(reaped);
    }
}

#[test]
fn other_core_flow_ops_require_a_scope_and_never_change_script_arguments() {
    let wire = Arc::new(Wire::default());
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire.clone())));
    let args = json!({"agent":"ALF","limit":3});
    let request = CallRequest {
        flow_version: None,
        flow_id: "flow-a".into(),
        run_id: "run-a".into(),
        position: 0,
        kind: CallKind::Op {
            module: "prefrontal".into(),
            op: "board.write".into(),
        },
        args: JsonText::new(args.to_string()).unwrap(),
        idempotency_key: "key-a".into(),
        attempt: 1,
    };
    let Dispatched::Completed(outcome) = host.dispatch(&request).unwrap() else {
        panic!("core op must fail loudly")
    };
    assert_eq!(outcome.settlement, Settlement::Rejected);
    assert!(outcome.value.as_str().contains("basal_scope_bug"));
    assert!(wire.calls.lock().unwrap().is_empty());
    *wire.core_capable.lock().unwrap() = true;
    let mut core_scope = scope(1);
    core_scope.targets.insert("prefrontal".into());
    host.configure_flow("flow-a", Some(core_scope));
    host.dispatch(&request).unwrap();
    assert_eq!(
        wire.calls.lock().unwrap()[0],
        (
            Some(1),
            "prefrontal".into(),
            management_body("board.write", args)
        )
    );
    host.configure_flow("flow-a", None);
    assert!(matches!(
        host.dispatch(&request),
        Err(basal_host::TransportError::Refused(FlowRefusal {
            reason: RefusalReason::NoFlowScope,
            ..
        }))
    ));
    assert_eq!(wire.calls.lock().unwrap().len(), 1);
}

fn board_read_fixture(tag: &str, script: &str) -> Fixture {
    let f = Fixture::new(tag, script, false, false);
    f.world.catalog.set_flow_capable("prefrontal", false);
    f.world.catalog.set_op(
        "prefrontal",
        "board.read",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    install_target_manifest(&f, |manifest| {
        manifest["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
        manifest["board_read"] = json!(["$audience"]);
    });
    configure_carrier_scope(&f);
    f
}

fn configure_carrier_scope(f: &Fixture) {
    *f.wire.flow_authority.lock().unwrap() = true;
    let mut registered = scope(2);
    registered.targets.insert("prefrontal".into());
    f.configure_head("flow-test", 2, registered);
}

fn approved_carrier_stamp(f: &Fixture) -> Value {
    let install_id: String =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT install_id FROM installs WHERE flow_id='flow-test' AND version=2",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
    json!({"flow_id":"flow-test","flow_version":2,"flow_install_id":install_id,
        "code_hash":f.approved_hash()})
}

#[test]
fn board_read_uses_flow_route_with_journaled_approved_stamp_and_audience() {
    let f = board_read_fixture(
        "board-carrier",
        "return await ops.call('prefrontal', 'board.read', {limit: 3, cursor: 'agent_0'});",
    );
    let run = f.admit("board-carrier");
    f.activate(&run);
    let expected = json!({"limit":3,"cursor":"agent_0","stamp":approved_carrier_stamp(&f),
        "audience":{"all":true}});
    assert_eq!(run_result(&f, &run), expected);
    let calls = f.wire.calls.lock().unwrap();
    let board_calls: Vec<_> = calls
        .iter()
        .filter(|(_, _, body)| body["method"] == "board.read")
        .collect();
    assert_eq!(board_calls.len(), 1);
    assert_eq!(
        *board_calls[0],
        (
            Some(1),
            "prefrontal".into(),
            management_body("board.read", expected.clone())
        )
    );
    assert_eq!(*f.wire.opens.lock().unwrap(), vec![scope(2).selector]);
    assert!(f.wire.target_asks.lock().unwrap().is_empty());
    let call = f.rt.fixture_call_state(&run, 0).unwrap();
    let class = call.identity.class.as_str();
    let request = call.intent.unwrap().frozen_request;
    let original = call.identity.args;
    assert_eq!(class, "query");
    assert_eq!(
        serde_json::from_str::<Value>(request.as_str()).unwrap(),
        expected
    );
    assert_eq!(
        serde_json::from_str::<Value>(original.as_str()).unwrap(),
        json!({"limit":3,"cursor":"agent_0"})
    );
}

#[test]
fn board_read_refuses_script_supplied_stamp_fields() {
    for (field, value) in [
        (
            "stamp",
            json!({"flow_id":"forged","flow_version":99,"code_hash":"forged"}),
        ),
        ("stamp", Value::Null),
        ("flow_id", json!("forged")),
        ("flow_version", json!(99)),
        ("code_hash", json!("forged")),
    ] {
        let args = json!({field: value});
        let f = board_read_fixture(
            "board-forged-stamp",
            &format!(
                "try {{ await ops.call('prefrontal', 'board.read', {args}); return 'sent'; }} catch (e) {{ return e.data; }}"
            ),
        );
        let run = f.admit("board-forged-stamp");
        f.activate(&run);
        let result = run_result(&f, &run);
        assert_eq!(result["code"], "invalid_arguments", "{field}: {result}");
        assert!(result["message"].as_str().unwrap().contains("stamp"));
        assert!(
            f.wire
                .calls
                .lock()
                .unwrap()
                .iter()
                .all(|(_, _, body)| body["method"] != "board.read")
        );
        assert!(f.wire.opens.lock().unwrap().is_empty());
    }
}

#[test]
fn board_read_requires_object_arguments_and_refuses_targeted_calls() {
    for call in [
        "ops.call('prefrontal', 'board.read', null)",
        "ops.call('prefrontal', 'board.read', [])",
        "ops.call('prefrontal', 'board.read', {limit: 1}, {for: 'Alice'})",
    ] {
        let f = board_read_fixture(
            "board-carrier-args",
            &format!("try {{ await {call}; return 'sent'; }} catch (e) {{ return e.data; }}"),
        );
        let run = f.admit("board-carrier-args");
        f.activate(&run);
        assert_eq!(run_result(&f, &run)["code"], "invalid_arguments", "{call}");
        assert!(
            f.wire
                .calls
                .lock()
                .unwrap()
                .iter()
                .all(|(_, _, body)| body["method"] != "board.read")
        );
        assert!(f.wire.target_asks.lock().unwrap().is_empty());
    }
}

fn work_unsettled_fixture(tag: &str, script: &str) -> Fixture {
    let f = Fixture::new(tag, script, false, false);
    // Carrier ops do not require core's flow-service declaration at install.
    f.world.catalog.set_flow_capable("prefrontal", false);
    f.world.catalog.set_op(
        "prefrontal",
        "work.unsettled",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    install_target_manifest(&f, |manifest| {
        manifest["ops"] = json!([{"module":"prefrontal","op":"work.unsettled"}]);
    });
    configure_carrier_scope(&f);
    f
}

/// Core's captured `work.unsettled` vectors, copied unchanged from prefrontal
/// and pinned by hash in basal-module's `board_hygiene` tests.
fn work_unsettled_vector(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/work-unsettled-v1")
            .join(name),
    )
    .unwrap()
}

/// The bytes core's vectors would hold for `params`. The vectors were captured
/// for a placeholder install (`flow-hygiene` version 1, an all-zero hash), so
/// after checking that basal stamped this fixture's approved install, swap in
/// that placeholder stamp. Everything else is compared byte for byte.
fn as_vector_bytes(f: &Fixture, mut params: Value) -> Vec<u8> {
    assert_eq!(params["stamp"], approved_carrier_stamp(f));
    params["stamp"] = json!({"flow_id":"flow-hygiene","flow_version":1,"code_hash":"0".repeat(64)});
    (serde_json::to_string_pretty(&params).unwrap() + "\n").into_bytes()
}

#[test]
fn work_unsettled_requests_match_core_vectors_on_flow_route() {
    let f = work_unsettled_fixture(
        "work-unsettled-carrier",
        "const first = await ops.call('prefrontal', 'work.unsettled', {});
         const next = await ops.call('prefrontal', 'work.unsettled', {cursor: '1199:bg_page_199'});
         return [first, next];",
    );
    let run = f.admit("work-unsettled-carrier");
    f.activate(&run);
    // The wire echoes each request's params, so the result is what was sent.
    let result = run_result(&f, &run);
    let calls = f.wire.calls.lock().unwrap();
    let sent: Vec<_> = calls
        .iter()
        .filter(|(_, _, body)| body["method"] == "work.unsettled")
        .collect();
    assert_eq!(sent.len(), 2);
    for (index, vector) in ["request-global.json", "request-page-2.json"]
        .into_iter()
        .enumerate()
    {
        let (route, module, body) = sent[index];
        assert_eq!(*route, Some(1), "{vector}: sent on the flow-scoped route");
        assert_eq!(module, "prefrontal");
        assert_eq!(
            body,
            &management_body("work.unsettled", result[index].clone())
        );
        assert_eq!(
            as_vector_bytes(&f, body["params"].clone()),
            work_unsettled_vector(vector),
            "{vector}"
        );
    }
    assert_eq!(*f.wire.opens.lock().unwrap(), vec![scope(2).selector]);
    assert!(f.wire.target_asks.lock().unwrap().is_empty());
    let classes: Vec<String> =
        f.rt.fixture_calls(&run)
            .unwrap()
            .iter()
            .map(|call| call.class.as_str().to_owned())
            .collect();
    assert_eq!(classes, ["query", "query"]);
}

#[test]
fn work_unsettled_refusals_reach_the_script_typed() {
    let mut refusals: Vec<Value> = ["refusal-non-global.json", "refusal-unknown-stamp.json"]
        .into_iter()
        .map(|name| serde_json::from_slice(&work_unsettled_vector(name)).unwrap())
        .collect();
    // Core's other documented refusals have no captured vector; they use the
    // same `{code, message}` body.
    for code in [
        "sink_principal_refused",
        "sink_item_invalid",
        "sink_flow_hash_mismatch",
        "work_unsettled_not_granted",
    ] {
        refusals.push(json!({"code":code,"message":code}));
    }
    for refusal in refusals {
        let f = work_unsettled_fixture(
            "work-unsettled-refused",
            "try { await ops.call('prefrontal', 'work.unsettled', {}); return 'sent'; } catch (e) { return e.data; }",
        );
        f.wire
            .refusals
            .lock()
            .unwrap()
            .push_back(WireError::Refused {
                code: refusal["code"].as_str().unwrap().into(),
                message: refusal["message"].as_str().unwrap().into(),
            });
        let run = f.admit("work-unsettled-refused");
        f.activate(&run);
        assert_eq!(run_result(&f, &run), refusal);
        let calls = f.wire.calls.lock().unwrap();
        let sent: Vec<_> = calls
            .iter()
            .filter(|(_, _, body)| body["method"] == "work.unsettled")
            .collect();
        assert_eq!(sent.len(), 1, "{refusal}");
        assert_eq!(sent[0].0, Some(1), "{refusal}");
    }
}

#[test]
fn work_unsettled_uses_flow_route_only_with_authority_and_version() {
    let wire = Arc::new(Wire::default());
    let host = ModuleOpsHost::new(wire.clone(), Arc::new(SubcCatalog::new(wire.clone())));
    let request = |op: &str, flow_version| CallRequest {
        flow_version,
        flow_id: "flow-a".into(),
        run_id: "run-a".into(),
        position: 0,
        kind: CallKind::Op {
            module: "prefrontal".into(),
            op: op.into(),
        },
        args: JsonText::new(
            json!({"stamp":{"flow_id":"flow-a","flow_version":1,"code_hash":"0".repeat(64)}})
                .to_string(),
        )
        .unwrap(),
        idempotency_key: "key-a".into(),
        attempt: 1,
    };
    host.dispatch(&request("work.unsettled", Some(1))).unwrap();
    *wire.core_capable.lock().unwrap() = true;
    *wire.flow_authority.lock().unwrap() = true;
    let mut core_scope = scope(1);
    core_scope.targets.insert("prefrontal".into());
    host.configure_flow(&flow_route_key("flow-a", 1), Some(core_scope));
    host.dispatch(&request("work.unsettled", None)).unwrap();
    host.dispatch(&request("work.unsettled", Some(1))).unwrap();
    host.dispatch(&request("board.write", Some(1))).unwrap();
    let routes: Vec<_> = wire
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(route, _, body)| (*route, body["method"].as_str().unwrap().to_owned()))
        .collect();
    assert_eq!(
        routes,
        [
            (None, "work.unsettled".to_owned()),
            (None, "work.unsettled".to_owned()),
            (Some(1), "work.unsettled".to_owned()),
            (Some(1), "board.write".to_owned()),
        ]
    );
}

fn install_target_manifest(f: &Fixture, modify: impl FnOnce(&mut Value)) {
    f.world.catalog.add_named_agent("agent_alice", "Alice");
    for i in 0..80 {
        f.world
            .catalog
            .add_named_agent(&format!("agent_{i}"), &format!("Agent{i}"));
    }
    let mut manifest = test_manifest();
    manifest["version"] = json!(2);
    manifest["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    manifest["audience"] = json!({"kind":"global"});
    manifest["sinks"] = json!([]);
    manifest["status"] = json!([]);
    manifest["claims"] = json!([]);
    manifest.as_object_mut().unwrap().remove("facts");
    manifest.as_object_mut().unwrap().remove("llm");
    manifest["ops"] = json!([
        {"module":"mock","op":"echo"},
        {"module":"mock","op":"send","for_target":"delegate"},
        {"module":"mock","op":"post"}
    ]);
    modify(&mut manifest);
    let script =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT script FROM installs WHERE flow_id='flow-test' AND version=1",
                    [],
                    |r| r.get::<_, String>(0),
                )?)
            })
            .unwrap();
    let installed =
        f.rt.install(&InstallRequest {
            script,
            manifest: manifest.to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    f.rt.approve("flow-test", 2, &installed.code_hash, "approval")
        .unwrap();
    if f.rt.config().install_gate != InstallGate::Off {
        f.configure_head("flow-test", 2, scope(2));
    }
}

fn target_fixture(tag: &str, script: &str) -> Fixture {
    let f = Fixture::new(tag, script, true, false);
    install_target_manifest(&f, |_| {});
    f
}

fn run_result(f: &Fixture, run: &str) -> Value {
    let row = f.rt.run(run).unwrap();
    assert_eq!(row.state, RunState::Succeeded, "{row:?}");
    serde_json::from_str(row.result.unwrap().as_str()).unwrap()
}

#[test]
fn for_requires_an_audience_and_never_sends() {
    let f = Fixture::new(
        "for-without-audience",
        "try { await ops.call('mock','send',{}, {for:'ALF'}); } catch(e) { return e.data.code; }",
        true,
        false,
    );
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(run_result(&f, &run), json!("for_requires_audience"));
    assert!(f.wire.target_asks.lock().unwrap().is_empty());
    assert_eq!(f.sends(), 0);
}

#[test]
fn targeted_call_opens_target_scope_and_ordinary_call_keeps_flow_scope() {
    let f = target_fixture(
        "for-scopes",
        "const a=await ops.call('mock','echo',{n:1},{for:'Alice'}); const b=await ops.call('mock','send',{n:2}); const c=await ops.call('mock','echo',{n:3},{for:'agent_alice'}); return [a.n,b.n,c.n];",
    );
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(run_result(&f, &run), json!([1, 2, 3]));
    let asks = f.wire.target_asks.lock().unwrap();
    assert_eq!(asks.len(), 1);
    assert_eq!(
        asks[0],
        json!({"flow_id":"flow-test","version":2,"agent":"agent_alice","expires_at_ms":f.target_deadline(&run)})
    );
    let opens = f.wire.opens.lock().unwrap();
    assert_eq!(opens.len(), 2);
    assert_eq!(opens[0].scope_ref, "target-1");
    assert_eq!(opens[1].scope_ref, "flow:flow-test");
    let journal = f.rt.calls(&run).unwrap();
    assert!(matches!(journal[0].kind, CallKind::OpFor { .. }));
    let request: Value =
        serde_json::from_str(journal[0].request.as_ref().unwrap().as_str()).unwrap();
    assert_eq!(request["agent"], "agent_alice");
    assert_eq!(request["args"], json!({"n":1}));
}

#[test]
fn target_mutation_requires_its_own_delegating_grant_but_queries_do_not() {
    let f = target_fixture(
        "per-op-delegation",
        "let code; try { await ops.call('mock','post',{}, {for:'Alice'}); } catch(e) { code=e.data.code; } const q=await ops.call('mock','echo',{n:7},{for:'Alice'}); await ops.call('mock','send',{n:8},{for:'Alice'}); return [code,q.n];",
    );
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(
        run_result(&f, &run),
        json!(["for_target_requires_delegate", 7])
    );
    assert_eq!(f.sends(), 1);
    assert!(
        !f.wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, _, v)| v["method"] == "post")
    );
    assert_eq!(f.rt.calls(&run).unwrap()[0].attempts, 0);
    assert!(f.rt.flow_health().unwrap()[0].waiting_reason.is_none());
}

#[test]
fn target_core_refusals_are_typed_unsent_without_retry_or_health_penalty() {
    for code in [
        "sink_target_not_in_audience",
        "flow_not_approved",
        "flow_has_no_audience",
        "scope_expiry_too_far",
    ] {
        let f = target_fixture(
            code,
            "try { await ops.call('mock','send',{}, {for:'Alice'}); } catch(e) { return e.data.code; }",
        );
        f.wire
            .target_answers
            .lock()
            .unwrap()
            .push_back(Err(basal_host::transport::refusal(
                subc_protocol::ErrorBody::new(code, "refused"),
            )));
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(run_result(&f, &run), json!(code));
        assert_eq!(f.sends(), 0);
        assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
        let row = &f.rt.calls(&run).unwrap()[0];
        assert_ne!(row.dispatch, basal_core::DispatchState::Deferred);
        assert_eq!(row.attempts, 1);
        assert!(f.rt.flow_health().unwrap()[0].waiting_reason.is_none());
    }
}

#[test]
fn a_target_record_refused_for_its_number_is_asked_for_once_more() {
    let regressed = || {
        Err(basal_host::transport::refusal(
            subc_protocol::ErrorBody::new("scope_epoch_regressed", "a higher one is live"),
        ))
    };
    for (refusals, result, sends) in [
        (1, "sent", 1),
        // The third refusal is never fetched.
        (3, "scope_epoch_regressed", 0),
    ] {
        let f = target_fixture(
            &format!("target-number-{refusals}"),
            "try { await ops.call('mock','send',{}, {for:'Alice'}); return 'sent'; } catch(e) { return e.data.code; }",
        );
        f.wire
            .target_answers
            .lock()
            .unwrap()
            .extend((0..refusals).map(|_| regressed()));
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(run_result(&f, &run), json!(result));
        assert_eq!(f.sends(), sends);
        assert_eq!(f.wire.target_asks.lock().unwrap().len(), 2);
    }
}

#[test]
fn provider_delegation_unsupported_is_typed_unsent_without_retry_or_health_penalty() {
    let f = target_fixture(
        "provider-delegation",
        "try { await ops.call('mock','send',{}, {for:'Alice'}); } catch(e) { return e.data.code; }",
    );
    f.wire
        .open_refusals
        .lock()
        .unwrap()
        .push_back(basal_host::transport::refusal(
            subc_protocol::ErrorBody::new(
                "flow_delegation_unsupported",
                "provider has not opted in",
            ),
        ));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(run_result(&f, &run), json!("flow_delegation_unsupported"));
    assert_eq!(f.sends(), 0);
    assert_eq!(f.wire.opens.lock().unwrap().len(), 1);
    let row = &f.rt.calls(&run).unwrap()[0];
    assert_eq!(row.attempts, 1);
    assert_ne!(row.dispatch, basal_core::DispatchState::Deferred);
    assert!(f.rt.flow_health().unwrap()[0].waiting_reason.is_none());
    let health: Option<String> =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT scope_health FROM flows WHERE flow_id='flow-test'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert!(health.is_none());
}

#[test]
fn distinct_target_default_bound_and_manifest_override() {
    let script = "let count=0; let code=null; for(let i=0;i<65;i++) { try { await ops.call('mock','echo',{}, {for:'agent_'+i}); count++; } catch(e) { code=e.data.code; } } await ops.call('mock','echo',{}, {for:'agent_0'}); return [count,code];";
    for (tag, limit, expected) in [
        ("target-default", None, 64),
        ("target-raised", Some(65), 65),
        ("target-lowered", Some(1), 1),
    ] {
        let f = Fixture::new(tag, script, true, false);
        install_target_manifest(&f, |m| {
            if let Some(limit) = limit {
                m["max_targets"] = json!(limit);
            }
        });
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(
            run_result(&f, &run),
            json!([
                expected,
                if expected == 65 {
                    Value::Null
                } else {
                    json!("too_many_targets")
                }
            ])
        );
        assert_eq!(f.wire.target_asks.lock().unwrap().len(), expected);
    }
}

#[test]
fn target_scope_is_shared_across_runs_while_it_covers_both_deadlines() {
    let f = target_fixture(
        "shared-target-epoch",
        "return await ops.call('mock','echo',{n:1},{for:'Alice'});",
    );
    let a = f.admit("a");
    f.activate(&a);
    run_result(&f, &a);
    f.clock.advance(1000);
    let b = f.admit("b");
    f.activate(&b);
    run_result(&f, &b);
    assert!(f.target_deadline(&b) > f.target_deadline(&a));
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
    assert_eq!(f.wire.opens.lock().unwrap().len(), 1);
}

fn target_request(run: &str, deadline: i64) -> (CallRequest, basal_host::target_scope::TargetCall) {
    let call = basal_host::target_scope::TargetCall {
        agent: "agent_alice".into(),
        version: 2,
        expires_at_ms: deadline,
        args: json!({}),
        replay: false,
    };
    let request = CallRequest {
        flow_version: None,
        flow_id: "flow-test".into(),
        run_id: run.into(),
        position: 0,
        kind: CallKind::OpFor {
            module: "mock".into(),
            op: "echo".into(),
        },
        args: JsonText::null(),
        idempotency_key: format!("key-{run}"),
        attempt: 1,
    };
    (request, call)
}

fn answer(reference: &str, epoch: u64, expiry: i64) -> Result<Value, WireError> {
    Ok(json!({"ref":reference,"epoch":epoch,"delegates":false,"expires_at_ms":expiry}))
}

#[test]
fn rolling_target_scopes_preserve_each_runs_pinned_ref() {
    let f = target_fixture("rolling-target-scopes", "return 1;");
    f.wire.configure_flow("flow-test", Some(scope(1)));
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .extend([answer("old", 1, 200), answer("new", 1, 400)]);
    let (a, acall) = target_request("run-a", 100);
    let (b, bcall) = target_request("run-b", 300);
    let first = f.wire.target_flow(&a, &acall).unwrap();
    f.wire
        .management_for_flow(&first, "mock", "echo", json!({"a":1}))
        .unwrap();
    let second = f.wire.target_flow(&b, &bcall).unwrap();
    f.wire
        .management_for_flow(&second, "mock", "echo", json!({"b":1}))
        .unwrap();
    let pinned = f.wire.target_flow(&a, &acall).unwrap();
    f.wire
        .management_for_flow(&pinned, "mock", "echo", json!({"a":2}))
        .unwrap();
    assert_eq!(first, "target:old");
    assert_eq!(second, "target:new");
    assert_eq!(pinned, first);
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 2);
    let calls = f.wire.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|(route, _, _)| *route)
            .collect::<Vec<_>>(),
        vec![1, 2, 1]
    );
}

#[test]
fn target_scope_expiry_and_deadline_extension_reask_and_expired_refs_are_dropped() {
    let f = target_fixture("expired-target-scopes", "return 1;");
    f.wire.configure_flow("flow-test", Some(scope(1)));
    f.wire.target_answers.lock().unwrap().extend([
        answer("first", 1, 200),
        answer("second", 1, 400),
        answer("third", 1, 800),
    ]);
    let (a, acall) = target_request("run-a", 100);
    assert_eq!(f.wire.target_flow(&a, &acall).unwrap(), "target:first");
    let (b, bcall) = target_request("run-b", 300);
    assert_eq!(f.wire.target_flow(&b, &bcall).unwrap(), "target:second");
    *f.wire.now.lock().unwrap() = 401;
    let (c, ccall) = target_request("run-c", 500);
    assert_eq!(f.wire.target_flow(&c, &ccall).unwrap(), "target:third");
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 3);
    let routes = f.wire.routes.lock().unwrap();
    assert!(routes.targets("target:first").is_none());
    assert!(routes.targets("target:second").is_none());
}

#[test]
fn closed_target_scope_reasks_and_never_reopens_the_ended_ref() {
    let f = target_fixture("closed-target-scopes", "return 1;");
    f.wire.configure_flow("flow-test", Some(scope(1)));
    f.wire.target_answers.lock().unwrap().extend([
        answer("first", 1, 200),
        answer("first", 1, 200),
        answer("second", 1, 200),
    ]);
    let (a, call) = target_request("run-a", 100);
    let first = f.wire.target_flow(&a, &call).unwrap();
    f.wire
        .management_for_flow(&first, "mock", "echo", json!({}))
        .unwrap();
    f.wire.routes.lock().unwrap().closed(1, true);
    let error = f.wire.target_flow(&a, &call).unwrap_err();
    assert!(matches!(error,WireError::Refused { code,.. } if code=="scope_ended"));
    assert_eq!(f.wire.opens.lock().unwrap().len(), 1);
    let second = f.wire.target_flow(&a, &call).unwrap();
    f.wire
        .management_for_flow(&second, "mock", "echo", json!({}))
        .unwrap();
    assert_eq!(second, "target:second");
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 3);
    assert_eq!(f.wire.opens.lock().unwrap()[1].scope_ref, "second");
}

#[test]
fn changed_target_epoch_drops_old_routes_and_invalidates_old_run_pins() {
    let f = target_fixture("changed-target-epoch", "return 1;");
    f.wire.configure_flow("flow-test", Some(scope(1)));
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .extend([answer("shared", 1, 200), answer("shared", 2, 200)]);
    let (a, call) = target_request("run-a", 100);
    let first = f.wire.target_flow(&a, &call).unwrap();
    f.wire
        .management_for_flow(&first, "mock", "echo", json!({}))
        .unwrap();
    let (b, mut replay) = target_request("run-b", 100);
    replay.replay = true;
    let changed = f.wire.target_flow(&b, &replay).unwrap();
    f.wire
        .management_for_flow(&changed, "mock", "echo", json!({}))
        .unwrap();
    let pinned = f.wire.target_flow(&a, &call).unwrap();
    f.wire
        .management_for_flow(&pinned, "mock", "echo", json!({}))
        .unwrap();
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 2);
    let opens = f.wire.opens.lock().unwrap();
    assert_eq!(
        opens.iter().map(|s| s.epoch).collect::<Vec<_>>(),
        vec![1, 2]
    );
    let calls = f.wire.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|(route, _, _)| *route)
            .collect::<Vec<_>>(),
        vec![1, 2, 2]
    );
}

#[test]
fn replay_reasks_core_and_outside_audience_call_fails_unsent() {
    let script = "const codes=[]; for(let i=0;i<2;i++) { try { await ops.call('mock','echo',{}, {for:'Alice'}); codes.push(null); } catch(e) { codes.push(e.data.code); } } return codes;";
    let probe = Arc::new(basal_testkit::harness::Probe::crash_at(
        basal_testkit::harness::Point::parse("DriverDispatched { position: 0 }#1").unwrap(),
    ));
    let f = Fixture::with_hooks(
        "target-replay",
        script,
        true,
        false,
        ACTIVATION_WAIT,
        probe.clone(),
    );
    install_target_manifest(&f, |_| {});
    let run = f.admit("one");
    f.activate(&run);
    assert!(probe.fired());
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
    let f = f.restart();
    f.rt.recover().unwrap();
    assert!(f.rt.calls(&run).unwrap()[0].outcome.is_none());
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .extend((0..2).map(|_| {
            Err(basal_host::transport::refusal(
                subc_protocol::ErrorBody::new("sink_target_not_in_audience", "audience changed"),
            ))
        }));
    f.activate(&run);
    assert_eq!(
        run_result(&f, &run),
        json!(["sink_target_not_in_audience", "sink_target_not_in_audience"])
    );
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 3);
    let call = f.rt.fixture_call_state(&run, 0).unwrap();
    let original = &call.prior_intents[0];
    let retry = call.intent.as_ref().unwrap();
    let mut before: Value = serde_json::from_str(original.frozen_request.as_str()).unwrap();
    let mut after: Value = serde_json::from_str(retry.frozen_request.as_str()).unwrap();
    assert_eq!(before.get("replay"), None);
    assert_eq!(after["replay"], true);
    before.as_object_mut().unwrap().remove("replay");
    after.as_object_mut().unwrap().remove("replay");
    assert_eq!(
        before.to_string(),
        after.to_string(),
        "only the replay transport control may change"
    );
    assert_eq!(original.idempotency_key, retry.idempotency_key);
    assert_eq!(
        f.wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, v)| v["method"] == "echo")
            .count(),
        1
    );
}

#[test]
fn midcall_target_scope_cut_makes_even_keyed_mutations_outcome_unknown() {
    let script = "return await ops.call('mock','send',{}, {for:'Alice'});";
    let f = Fixture::with_host_options(
        "target-mutation-cut",
        script,
        true,
        false,
        ACTIVATION_WAIT,
        Arc::new(NoHooks),
        true,
    );
    install_target_manifest(&f, |_| {});
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::ScopeCut("scope ended during call".into()));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::NeedsReconcile);
    let row = &f.rt.calls(&run).unwrap()[0];
    assert_eq!(row.class, basal_core::StoredClass::KeyedMutation);
    assert_eq!(row.dispatch, basal_core::DispatchState::Unknown);
    assert!(row.scope_cut);
    assert_eq!(
        f.rt.unknown_reason(&run, 0).unwrap(),
        Some(basal_host::UnknownReason::ConnectionLost)
    );
    assert_eq!(f.sends(), 1);
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
    f.activate(&run);
    assert_eq!(f.sends(), 1);
}

#[test]
fn midcall_target_scope_cut_retries_a_query_on_a_new_ref() {
    let f = target_fixture(
        "target-query-cut",
        "return await ops.call('mock','echo',{n:7},{for:'Alice'});",
    );
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::ScopeCut("scope changed during call".into()));
    let run = f.admit("one");
    f.rt.startable().unwrap();
    let end = f.rt.resume(&run).unwrap();
    f.rt.quiesce();
    let end = if end == ActivationEnd::Requeued {
        // The worker can yield after seeing the deferral but before the driver
        // starts the retry. The engine would pick up the requeued run; this
        // fixture drives activations manually.
        assert_eq!(f.rt.run(&run).unwrap().broken, 0);
        assert!(
            f.rt.startable().unwrap().iter().any(|(id, _)| id == &run),
            "the query retry should already be runnable"
        );
        let end = f.rt.resume(&run).unwrap();
        f.rt.quiesce();
        end
    } else {
        end
    };
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert_eq!(run_result(&f, &run), json!({"n":7}));
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 2);
    assert_eq!(
        f.wire
            .opens
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.scope_ref.as_str())
            .collect::<Vec<_>>(),
        vec!["target-1", "target-2"]
    );
}

#[test]
fn delegation_refusals_do_not_penalize_uncaught_runs() {
    for (op, code) in [
        ("post", "for_target_requires_delegate"),
        ("send", "flow_delegation_unsupported"),
    ] {
        let script = format!("return await ops.call('mock','{op}',{{}}, {{for:'Alice'}});");
        let f = target_fixture("delegation-no-health-penalty", &script);
        if op == "send" {
            f.wire
                .open_refusals
                .lock()
                .unwrap()
                .push_back(basal_host::transport::refusal(
                    subc_protocol::ErrorBody::new(code, "not supported"),
                ));
        }
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
        assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
        let outcome = f.rt.calls(&run).unwrap()[0].outcome.clone().unwrap();
        let value: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
        assert_eq!(value["code"], code);
        assert_eq!(f.sends(), 0);
    }
}

#[test]
fn midcall_target_scope_cut_survives_restart_without_resending_keyed_mutation() {
    let probe = Arc::new(basal_testkit::harness::Probe::crash_at(
        basal_testkit::harness::Point::parse("DriverDispatched { position: 0 }#1").unwrap(),
    ));
    let f = Fixture::with_host_options(
        "target-cut-restart",
        "return await ops.call('mock','send',{}, {for:'Alice'});",
        true,
        false,
        ACTIVATION_WAIT,
        probe.clone(),
        true,
    );
    install_target_manifest(&f, |_| {});
    f.wire
        .refusals
        .lock()
        .unwrap()
        .push_back(WireError::ScopeCut("scope ended during call".into()));
    let run = f.admit("one");
    f.activate(&run);
    assert!(probe.fired());
    let f = f.restart();
    f.rt.recover().unwrap();
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::NeedsReconcile);
    assert_eq!(f.sends(), 1);
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
}

#[test]
fn transient_target_audience_unavailability_defers_until_recovery_or_run_deadline() {
    let f = target_fixture(
        "target-audience-transient",
        "return await ops.call('mock','echo',{n:7},{for:'Alice'});",
    );
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .push_back(Err(WireError::Refused {
            code: "sink_audience_unavailable".into(),
            message: "registry offline".into(),
        }));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Suspended);
    assert_eq!(
        f.rt.calls(&run).unwrap()[0].dispatch,
        basal_core::DispatchState::Deferred
    );
    assert!(f.wire.opens.lock().unwrap().is_empty());
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
    f.clock.advance(101);
    f.activate(&run);
    assert_eq!(run_result(&f, &run), json!({"n":7}));
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 2);

    let f = target_fixture(
        "target-audience-deadline",
        "return await ops.call('mock','echo',{}, {for:'Alice'});",
    );
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .push_back(Err(WireError::Refused {
            code: "sink_audience_unavailable".into(),
            message: "registry offline".into(),
        }));
    let run = f.admit("one");
    f.activate(&run);
    f.clock.set(f.rt.run(&run).unwrap().deadline_at.unwrap());
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    let refused: String =
        f.rt.fixture_call_state(&run, 0)
            .unwrap()
            .arrival
            .unwrap()
            .value
            .as_str()
            .to_owned();
    let value: Value = serde_json::from_str(&refused).unwrap();
    assert_eq!(value["code"], "sink_audience_unavailable");
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    assert!(f.wire.opens.lock().unwrap().is_empty());
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
}

#[test]
fn target_agent_registry_failure_defers_unsent_until_recovery_or_run_deadline() {
    for failure in [
        WireError::NeverSent("core restarting".into()),
        WireError::TimedOut("agent.list timed out".into()),
        WireError::Unreadable("agent.list reply undecodable".into()),
    ] {
        let f = target_fixture(
            "target-registry-down",
            "return await ops.call('mock','echo',{n:7},{for:'Alice'});",
        );
        f.world.catalog.fail_agent_registry(Some(failure.clone()));
        let run = f.admit("one");
        f.activate(&run);
        assert_eq!(
            f.rt.run(&run).unwrap().state,
            RunState::Suspended,
            "{failure:?}"
        );
        let row = &f.rt.calls(&run).unwrap()[0];
        assert_eq!(row.dispatch, basal_core::DispatchState::Deferred);
        assert!(row.request.is_none(), "nothing is frozen before resolution");
        assert!(row.outcome.is_none());
        let reason =
            f.rt.fixture_refusal(&run, 0)
                .unwrap()
                .reason
                .as_str()
                .to_owned();
        assert_eq!(reason, "sink_audience_unavailable");
        assert!(f.wire.target_asks.lock().unwrap().is_empty());
        assert!(f.wire.opens.lock().unwrap().is_empty());
        // The registry answers again: the due retry resolves the target,
        // freezes its stable id and sends the call.
        f.world.catalog.fail_agent_registry(None);
        f.clock.set(f.retry_at(&run));
        f.activate(&run);
        assert_eq!(run_result(&f, &run), json!({"n":7}));
        let asks = f.wire.target_asks.lock().unwrap();
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0]["agent"], "agent_alice");
        let row = &f.rt.calls(&run).unwrap()[0];
        let request: Value = serde_json::from_str(row.request.as_ref().unwrap().as_str()).unwrap();
        assert_eq!(request["agent"], "agent_alice");
        assert_eq!(request["args"], json!({"n":7}));
    }

    let f = target_fixture(
        "target-registry-deadline",
        "return await ops.call('mock','echo',{}, {for:'Alice'});",
    );
    f.world
        .catalog
        .fail_agent_registry(Some(WireError::NeverSent("core restarting".into())));
    let run = f.admit("one");
    f.activate(&run);
    f.clock.set(f.rt.run(&run).unwrap().deadline_at.unwrap());
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    let refused: String =
        f.rt.fixture_call_state(&run, 0)
            .unwrap()
            .arrival
            .unwrap()
            .value
            .as_str()
            .to_owned();
    let value: Value = serde_json::from_str(&refused).unwrap();
    assert_eq!(value["code"], "sink_audience_unavailable");
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    assert!(f.wire.target_asks.lock().unwrap().is_empty());
    assert_eq!(f.sends(), 0);
}

#[test]
fn target_absent_from_an_answered_agent_registry_is_refused_finally() {
    let f = target_fixture(
        "target-registry-absent",
        "try { await ops.call('mock','echo',{}, {for:'Nobody'}); } catch(e) { return e.data.code; }",
    );
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(run_result(&f, &run), json!("sink_audience_unavailable"));
    let row = &f.rt.calls(&run).unwrap()[0];
    assert_ne!(row.dispatch, basal_core::DispatchState::Deferred);
    assert_eq!(row.attempts, 0);
    assert!(f.wire.target_asks.lock().unwrap().is_empty());
    assert!(f.wire.opens.lock().unwrap().is_empty());
}
#[test]
fn target_scope_principal_refusal_is_a_terminal_carrier_bug() {
    let f = target_fixture(
        "target-carrier-bug",
        "return await ops.call('mock','echo',{}, {for:'Alice'});",
    );
    f.wire
        .target_answers
        .lock()
        .unwrap()
        .push_back(Err(WireError::Refused {
            code: "flow_target_scope_principal_refused".into(),
            message: "wrong principal".into(),
        }));
    let run = f.admit("one");
    f.activate(&run);
    assert_eq!(f.rt.run(&run).unwrap().state, RunState::Failed);
    let row = &f.rt.calls(&run).unwrap()[0];
    assert_eq!(row.attempts, 1);
    assert_ne!(row.dispatch, basal_core::DispatchState::Deferred);
    let value: Value = serde_json::from_str(row.outcome.as_ref().unwrap().value.as_str()).unwrap();
    assert_eq!(value["code"], "flow_target_scope_principal_refused");
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 1);
    assert!(f.wire.opens.lock().unwrap().is_empty());
    assert_eq!(f.wire.target_asks.lock().unwrap().len(), 1);
}
