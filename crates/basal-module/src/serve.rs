//! basal on subc: the handler `subc_client_rs::serve` drives.
//!
//! subc-client-rs owns HELLO, route binding, health and the frame lifecycle.
//! This handler records the principal and the scope the daemon stamps on
//! each route when it is bound ([`Routes`]), opens the store the daemon
//! names in HELLO_ACK, starts the module (recovery first) and its loop, and
//! runs each op on a blocking thread, because the core and the pool are
//! blocking code.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use serde::Deserialize;
use serde_json::{Value, json};
use subc_client_rs::{
    BindDecision, ConnectionEnd, HandlerOutcome, HealthAnswer, HealthReport, HealthStatus,
    ModuleHandle, ModuleHandler, RequestCtx, ResumeRefused, RouteBindRequest, RouteHandle,
};
use subc_protocol::scope::ScopeStamp;
use subc_protocol::{ModuleHelloAckBody, Principal};

use crate::caller::{self, Caller};
use crate::health_summary::{Unhealthy, health_summary};
use crate::module::{Hosts, Module, ModuleConfig};
use crate::pool::{ProcessSpawner, Spawn};

#[path = "store_failure.rs"]
pub(crate) mod store_failure;
use store_failure::{StartupFailure, StoreStamp};

/// Builds the module's configuration once the store path is known.
pub type Configure = Box<dyn Fn(PathBuf) -> ModuleConfig + Send + Sync>;
/// Builds the hosts the module runs with.
pub type MakeHosts = Box<dyn Fn() -> Hosts + Send + Sync>;
/// Initializes local storage before serving. Flow hosts are absent during a hold.
pub type InitializeHosts = Box<
    dyn Fn(
            Arc<basal_core::Store>,
            Option<Arc<basal_core::run_host::RecoveredHosts>>,
        ) -> Result<(), String>
        + Send
        + Sync,
>;
pub type MakeHooks = Box<dyn Fn() -> Arc<dyn basal_core::Hooks> + Send + Sync>;
/// Starts adapter polling only after module preparation has succeeded.
pub type ReadyHosts = Box<dyn Fn() + Send + Sync>;
/// What the serving process does with the first store failure the module
/// latches. Production exits so supervision restarts it and recovery runs.
pub type OnStoreFailure = Box<dyn Fn(String) + Send + Sync>;

enum Phase {
    Starting,
    Ready(Arc<Module>),
    Failed(StartupFailure),
    Stopped,
}

type RouteKey = (u16, u32);

/// Admission to the dedicated Catalog route, proven by the daemon's bind stamp.
pub(crate) struct CatalogConsumerRoute(());

/// The daemon records the route's principal, scope and operator-app stamp
/// when binding it. Bind identity can exclude a stamped app but cannot
/// establish one (see [`crate::caller::caller_for_route`]).
#[derive(Debug, Clone)]
struct RouteStamp {
    principal: Option<Principal>,
    scope: Option<ScopeStamp>,
    operator_app: Option<subc_protocol::peer::OperatorApp>,
    tool_surface: bool,
    management_surface: bool,
    /// The route reaches the `agent-data` internal service.
    agent_data: bool,
    /// The route reaches the `catalog-consumer` internal service.
    catalog_consumer: bool,
    bind_identity: subc_protocol::BindIdentity,
    call_mode: subc_client_rs::CallMode,
    consumer_capabilities: Option<Vec<String>>,
}

/// The stamp of every bound route, and the caller each one names.
///
/// The daemon stamps a route once, at `route.bind`, never per request, and
/// a scope's stamp is fixed for the route's life (a change that revokes
/// authority closes the route), so the stamp kept here is what every
/// request on the route is decided by.
#[derive(Debug, Default)]
pub struct Routes {
    stamps: Mutex<HashMap<RouteKey, RouteStamp>>,
}

impl Routes {
    /// Records the daemon's facts about a route it has just bound.
    pub fn bind(&self, request: &RouteBindRequest) {
        lock(&self.stamps).insert(
            (request.handle.channel, request.handle.epoch),
            RouteStamp {
                principal: request.principal.clone(),
                scope: request.scope.clone(),
                operator_app: request.peer.operator_app.clone(),
                bind_identity: request.identity.clone(),
                call_mode: request.call_mode.clone(),
                consumer_capabilities: request.consumer_capabilities.clone(),
                tool_surface: matches!(
                    request.target,
                    subc_protocol::RouteTarget::ToolProvider { .. }
                ),
                management_surface: matches!(
                    &request.target,
                    subc_protocol::RouteTarget::ManagementSurface { .. }
                ),
                agent_data: matches!(
                    &request.target,
                    subc_protocol::RouteTarget::InternalService { service_id, .. }
                        if service_id == cortexkit_role_agent_data::SERVICE_ID
                ),
                catalog_consumer: matches!(
                    &request.target,
                    subc_protocol::RouteTarget::InternalService { service_id, .. }
                        if service_id == basal_host::catalog_consumer::SERVICE_ID
                ),
            },
        );
    }

    /// Forgets a route that has gone.
    pub fn forget(&self, handle: &RouteHandle) {
        lock(&self.stamps).remove(&(handle.channel, handle.epoch));
    }

    /// Who calls on a route, from its stamp. A route with no recorded stamp
    /// has no principal and no scope, so it is refused by every op.
    pub fn caller(&self, handle: &RouteHandle) -> Caller {
        let stamp = lock(&self.stamps)
            .get(&(handle.channel, handle.epoch))
            .cloned();
        match stamp {
            Some(s) => caller::caller_for_route(
                s.principal.as_ref(),
                s.scope.as_ref(),
                &s.bind_identity,
                s.operator_app.as_ref(),
            ),
            None => caller::from_route(None, None),
        }
    }

    /// `Some(admitted)` for a route to the `agent-data` service: admitted
    /// only when the daemon stamped Entorhinal's own principal and no scope.
    fn agent_data(&self, handle: &RouteHandle) -> Option<bool> {
        lock(&self.stamps)
            .get(&(handle.channel, handle.epoch))
            .filter(|stamp| stamp.agent_data)
            .map(|stamp| agent_data_admitted(stamp.principal.as_ref(), stamp.scope.as_ref()))
    }

    /// The Catalog service serves only its own operations. A held request also
    /// needs proof that the same stamp names unscoped Entorhinal.
    fn catalog_consumer(&self, handle: &RouteHandle) -> (bool, Option<CatalogConsumerRoute>) {
        let stamps = lock(&self.stamps);
        let Some(stamp) = stamps
            .get(&(handle.channel, handle.epoch))
            .filter(|stamp| stamp.catalog_consumer)
        else {
            return (false, None);
        };
        let admitted = stamp.scope.is_none()
            && matches!(&stamp.principal, Some(Principal::Reserved { module_id })
                if module_id == basal_host::catalog_consumer::MODULE);
        (true, admitted.then_some(CatalogConsumerRoute(())))
    }

    fn diagnostics_admitted(&self, handle: &RouteHandle) -> bool {
        lock(&self.stamps)
            .get(&(handle.channel, handle.epoch))
            .is_some_and(|stamp| {
                caller::diagnostics_admitted(stamp.principal.as_ref(), stamp.scope.as_ref())
            })
    }

    /// `restore.here` admits only a plain unscoped `direct` management route
    /// whose caller is [`Caller::Local`]. `caller_for_route` also calls some
    /// `fed-` routes `Local`, so their harness prefix is excluded explicitly;
    /// `fed:` is excluded for the same reason. Neither prefix check can admit
    /// a route on its own.
    fn restore_here_admitted(&self, handle: &RouteHandle) -> bool {
        lock(&self.stamps)
            .get(&(handle.channel, handle.epoch))
            .is_some_and(|stamp| {
                stamp.management_surface
                    && matches!(stamp.principal.as_ref(), Some(Principal::Direct))
                    && stamp.scope.is_none()
                    && !stamp.bind_identity.harness.starts_with("fed-")
                    && !stamp.bind_identity.harness.starts_with("fed:")
                    && matches!(
                        caller::caller_for_route(
                            stamp.principal.as_ref(),
                            stamp.scope.as_ref(),
                            &stamp.bind_identity,
                            stamp.operator_app.as_ref(),
                        ),
                        Caller::Local
                    )
            })
    }

    /// Whether the route was opened under a flow's scope. The daemon admits
    /// such routes because basal declares `flow-scopes/v1`, which it does
    /// only so flows can read `diagnostics.findings`.
    fn flow_scoped(&self, handle: &RouteHandle) -> bool {
        lock(&self.stamps)
            .get(&(handle.channel, handle.epoch))
            .and_then(|stamp| stamp.scope.as_ref())
            .and_then(|scope| scope.attributes.flow_id.as_deref())
            .is_some_and(|id| !id.is_empty())
    }

    fn tool_context(&self, handle: &RouteHandle) -> Option<crate::tool::Context> {
        let stamps = lock(&self.stamps);
        let stamp = stamps.get(&(handle.channel, handle.epoch))?;
        stamp.tool_surface.then(|| crate::tool::Context {
            principal: stamp.principal.clone().unwrap_or(Principal::Unverified),
            scope: stamp.scope.clone(),
            bind_identity: stamp.bind_identity.clone(),
            call_mode: stamp.call_mode.clone(),
            consumer_capabilities: stamp.consumer_capabilities.clone(),
        })
    }
}

#[derive(Clone)]
pub struct BasalHandler {
    overview_watches: Arc<crate::overview_watch::Registry>,
    phase: Arc<Mutex<Phase>>,
    routes: Arc<Routes>,
    configure: Arc<Configure>,
    hosts: Arc<MakeHosts>,
    startup_hooks: Arc<MakeHooks>,
    initialize: Arc<InitializeHosts>,
    ready: Arc<ReadyHosts>,
    event_transport: Arc<Option<Arc<dyn basal_host::transport::Transport>>>,
    registration: Arc<OnceLock<Registration>>,
    restore_service: Arc<OnceLock<crate::restore_service::Connection>>,
    daemon_capabilities: Arc<basal_host::subc_catalog::DaemonCapabilities>,
    install_settings: Arc<basal_host::install_settings::DaemonInstallSettings>,
    install_settings_file: Option<String>,
    tool_foreground: Duration,
    display: Arc<crate::display::Publisher>,
    on_store_failure: Arc<OnStoreFailure>,
    startup: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
    open_retry: Duration,
    failed_retry: Duration,
    shutdown: Arc<tokio::sync::Mutex<()>>,
    drain_limit: Duration,
    /// Production always drains when its one connection ends. Only a test
    /// that serves one handler over several connections turns this off.
    drain_on_connection_end: bool,
    /// Set when a drain ran out of time, so the process exits rather than
    /// waiting on the shutdown thread it left running.
    drain_overran: Arc<std::sync::atomic::AtomicBool>,
}

/// How long basal's drain may take once its daemon connection ends. The
/// daemon gives a stopping module about 30 seconds in all, and the SDK spends
/// a few of them finishing requests before `on_connection_end` runs. A normal
/// drain takes well under a second.
pub const DRAIN_LIMIT: Duration = Duration::from_secs(15);

use basal_proto::util::lock;

impl BasalHandler {
    #[cfg(test)]
    pub(crate) fn overview_test(
        module: Arc<Module>,
        registry: Arc<crate::overview_watch::Registry>,
    ) -> Self {
        let mut handler = Self::ready_test(module);
        handler.overview_watches = registry;
        handler
    }

    #[cfg(test)]
    pub(crate) fn ready_test(module: Arc<Module>) -> Self {
        let handler = Self::new(Box::new(|_| unreachable!()), Box::new(|| unreachable!()));
        *lock(&handler.phase) = Phase::Ready(module);
        handler
    }

    pub fn new(configure: Configure, hosts: MakeHosts) -> Self {
        Self {
            overview_watches: Arc::default(),
            phase: Arc::new(Mutex::new(Phase::Starting)),
            routes: Arc::new(Routes::default()),
            configure: Arc::new(configure),
            hosts: Arc::new(hosts),
            startup_hooks: Arc::new(Box::new(|| Arc::new(basal_core::NoHooks))),
            initialize: Arc::new(Box::new(|_, _| Ok(()))),
            ready: Arc::new(Box::new(|| {})),
            event_transport: Arc::new(None),
            registration: Arc::default(),
            restore_service: Arc::default(),
            daemon_capabilities: Arc::new(basal_host::subc_catalog::DaemonCapabilities::default()),
            install_settings: Arc::default(),
            install_settings_file: None,
            tool_foreground: Duration::from_secs(25),
            display: Arc::default(),
            on_store_failure: Arc::new(Box::new(crate::fatal::exit_after_store_failure)),
            startup: Arc::new(Mutex::new(None)),
            open_retry: OPEN_RETRY,
            failed_retry: Duration::from_secs(30),
            shutdown: Arc::new(tokio::sync::Mutex::new(())),
            drain_limit: DRAIN_LIMIT,
            drain_on_connection_end: true,
            drain_overran: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Call once after the SDK returns the initial registration, before serving
    /// requests. Only the handle says when this computer regained its place
    /// after a replacement. The earlier HELLO_ACK callback omits that fact.
    pub fn start_registered(&self, handle: &ModuleHandle) {
        self.restore_service
            .get_or_init(|| crate::restore_service::Connection::new(handle));
        // A descriptor that cannot name a store cannot become healthy by
        // serving more requests. Let supervision retry registration.
        let path = match store_path(handle.storage()) {
            Ok(path) => path,
            Err(error) => return crate::fatal::exit_after_store_failure(error),
        };
        match Registration::with_path(handle, path) {
            Ok(registration) => self.start_registration(registration),
            Err(error) => *lock(&self.phase) = Phase::Failed(StartupFailure::other(error)),
        }
    }

    fn start_registration(&self, registration: Registration) {
        if self.registration.set(registration.clone()).is_err() {
            return;
        }
        start(registration, self);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn start_test_registration(&self, ack: &ModuleHelloAckBody) {
        self.start_registration(Registration {
            path: store_path(ack.storage.as_ref()).unwrap(),
            machine: ack.machine_id.clone(),
            replacement: None,
        });
    }

    pub fn with_install_settings_file(mut self, path: String) -> Self {
        self.install_settings_file = Some(path);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_startup_retry_intervals(mut self, quick: Duration, failed: Duration) -> Self {
        self.open_retry = quick;
        self.failed_retry = failed;
        self
    }

    /// Keep the module running when a connection ends, so a test can serve
    /// the same handler over a replacement connection. Production never
    /// reconnects a handler: the process exits once its connection ends.
    #[cfg(feature = "test-support")]
    pub fn keep_running_after_connection_end(mut self) -> Self {
        self.drain_on_connection_end = false;
        self
    }

    /// [`Self::shutdown`], bounded by [`DRAIN_LIMIT`]. Returns false when the
    /// limit ran out first; the shutdown keeps running on its own thread, and
    /// anything it had not finished is left for startup recovery, as after a
    /// crash. Later calls return the first call's answer.
    pub async fn drain(&self) -> bool {
        let finished = tokio::time::timeout(self.drain_limit, self.shutdown())
            .await
            .is_ok();
        if !finished {
            tracing::error!(
                limit = ?self.drain_limit,
                "basal's shutdown did not finish in time; runs it cut stay running for startup recovery"
            );
            self.drain_overran
                .store(true, std::sync::atomic::Ordering::Release);
        }
        !self
            .drain_overran
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// End admission before draining blocking work. Aborting an SDK request
    /// future does not cancel the blocking closure it already started.
    pub async fn shutdown(&self) {
        let _serial = self.shutdown.lock().await;
        self.overview_watches.stop();
        let module = match std::mem::replace(&mut *lock(&self.phase), Phase::Stopped) {
            Phase::Ready(module) => Some(module),
            Phase::Stopped => return,
            _ => None,
        };
        if let Some(service) = self.restore_service.get() {
            service.stop().await;
        }
        let startup = lock(&self.startup).take();
        if let Some(startup) = &startup {
            startup.thread().unpark();
        }
        let transport = self.event_transport.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(module) = module.as_ref() {
                module.stop_execution();
            }
            // Close the consumer before joining threads that can be waiting on
            // its reconnect gate or an RPC. Closing never cuts a store write.
            if let Some(transport) = transport.as_ref() {
                transport.shutdown();
            }
            if let Some(startup) = startup {
                startup.join().expect("module preparation panicked");
            }
            if let Some(module) = module {
                module.shutdown();
            }
        })
        .await
        .expect("module shutdown panicked");
    }
    pub fn with_daemon_capabilities(
        mut self,
        capabilities: Arc<basal_host::subc_catalog::DaemonCapabilities>,
    ) -> Self {
        self.daemon_capabilities = capabilities;
        self
    }
    /// Startup hooks are obtained without constructing hosts or workers.
    pub fn with_startup_hooks(mut self, hooks: MakeHooks) -> Self {
        self.startup_hooks = Arc::new(hooks);
        self
    }

    pub fn with_store_initializer(mut self, initialize: InitializeHosts) -> Self {
        self.initialize = Arc::new(initialize);
        self
    }
    pub fn with_ready_hosts(mut self, ready: ReadyHosts) -> Self {
        self.ready = Arc::new(ready);
        self
    }

    /// Replace exiting the process on a latched store failure. Only an
    /// in-process test harness should use this: exiting there would end the
    /// whole test binary before it reports which test hit the failure. The
    /// module still latches the failure and its health reports `Failing`.
    pub fn with_store_failure_action(mut self, action: OnStoreFailure) -> Self {
        self.on_store_failure = Arc::new(action);
        self
    }

    /// Start consuming events after recovery, so new admissions cannot race
    /// with requeuing runs that the previous module process left running.
    pub fn with_event_reader(
        mut self,
        transport: Arc<dyn basal_host::transport::Transport>,
    ) -> Self {
        self.event_transport = Arc::new(Some(transport));
        self
    }

    /// Shorten only the initial wait for a reply. Runs with a call key continue
    /// within their budgets and keep their result available for later retrieval.
    pub fn with_tool_foreground(mut self, wait: Duration) -> Self {
        self.tool_foreground = wait.min(self.tool_foreground);
        self
    }

    /// One `agent-data/v1` request. Admission is decided first, from the
    /// route's stamp alone: a caller other than Entorhinal learns nothing
    /// about the request or about basal's state.
    async fn agent_data_request(&self, admitted: bool, body: Vec<u8>) -> HandlerOutcome {
        use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
        if !admitted {
            return agent_data_error(ErrorBody::new(
                RefusalCode::CallerForbidden,
                "agent-data serves reserved:entorhinal only",
            ));
        }
        let request = match serde_json::from_slice::<WireRequest>(&body) {
            Ok(request) => request,
            Err(e) => {
                return agent_data_error(ErrorBody::new(
                    RefusalCode::InvalidRequest,
                    format!("a request is JSON with method and params: {e}"),
                ));
            }
        };
        let module = match &*lock(&self.phase) {
            Phase::Ready(m) => m.clone(),
            Phase::Failed(failure) => {
                return agent_data_error(ErrorBody::new(
                    RefusalCode::Unavailable,
                    failure.sentence(),
                ));
            }
            _ => {
                return agent_data_error(ErrorBody::new(
                    RefusalCode::Unavailable,
                    "basal is not serving its store yet",
                ));
            }
        };
        if let Err(error) = crate::agent_data::AgentData::guard_restore(&module.rt, &request.method)
        {
            return agent_data_error(error);
        }
        let outcome = tokio::task::spawn_blocking(move || {
            module
                .agent_data
                .handle(&module.rt, &request.method, &request.params)
        })
        .await;
        match outcome {
            Ok(Ok(result)) => match serde_json::to_vec(&json!({ "result": result })) {
                Ok(bytes) => HandlerOutcome::Response(bytes),
                Err(e) => agent_data_error(ErrorBody::new(RefusalCode::Unavailable, e.to_string())),
            },
            Ok(Err(error)) => agent_data_error(error),
            Err(e) => agent_data_error(ErrorBody::new(
                RefusalCode::Unavailable,
                format!("the op's thread ended: {e}"),
            )),
        }
    }

    async fn tool_request(
        &self,
        ctx: RequestCtx,
        context: crate::tool::Context,
        body: Vec<u8>,
    ) -> HandlerOutcome {
        let value: Value = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(error) => return tool_error(crate::tool::invalid("request", error.to_string())),
        };
        for field in ["call_key", "schema_pin"] {
            if let Some(value) = value.get(field)
                && !value.is_null()
                && !value.is_string()
            {
                return tool_error(crate::tool::invalid(field, "expected an opaque string"));
            }
        }
        if value["name"] == "tool.withdraw" && value.get("call_key").is_some() {
            return tool_error(crate::tool::invalid(
                "call_key",
                "withdraw has no top-level call key",
            ));
        }
        if value["name"] == cortexkit_role_tool_provider::ops::TOOL_STOP_SESSION
            && value.get("call_key").is_some()
        {
            return tool_error(crate::tool::invalid(
                "call_key",
                "stop_session is not a held call",
            ));
        }
        let request: cortexkit_role_tool_provider::call::ToolCallRequest =
            match serde_json::from_value(value) {
                Ok(request) => request,
                Err(error) => {
                    return tool_error(crate::tool::invalid("request", error.to_string()));
                }
            };
        if let Err(error) = crate::tool::check_call_mode(&request.name, &context.call_mode) {
            return tool_error(error);
        }
        let accepts_tool_result_v1 = cortexkit_role_tool_provider::consumer_reads_tool_result_v1(
            context.consumer_capabilities.as_deref(),
        );
        let module = match &*lock(&self.phase) {
            Phase::Ready(module) => module.clone(),
            Phase::Failed(failure) => {
                return tool_error(subc_protocol::ErrorBody::new(
                    failure.refusal_code(),
                    failure.sentence(),
                ));
            }
            _ => {
                return tool_error(subc_protocol::ErrorBody::new(
                    "module_warming",
                    "basal is opening its store",
                ));
            }
        };
        use crate::tool::InvocationRefusal;
        if request.name == "flow" {
            if let Err(error) = module.guard_flow_tool() {
                return tool_error(error);
            }
            let call = crate::display::Call::new(&context.principal, &request);
            let fields = call
                .as_ref()
                .map(|_| crate::display::FlowFields::from_arguments(&request.arguments));
            let transport = call.as_ref().map(|_| module.flow_transport.clone());
            let outcome = tokio::task::spawn_blocking(move || {
                let start = std::time::Instant::now();
                let mut queued = Duration::ZERO;
                let result = module.flow_tool_timed(&context, &request, &mut queued);
                (result, start.elapsed().saturating_sub(queued))
            })
            .await;
            let (result, elapsed) = match outcome {
                Ok((Err(InvocationRefusal::Restored(error)), _)) => return tool_error(error),
                Ok((result, elapsed)) => (result.map_err(InvocationRefusal::into_error), elapsed),
                Err(error) => (
                    Err(subc_protocol::ErrorBody::new("internal", error.to_string())),
                    Duration::ZERO,
                ),
            };
            let publication = fields.map(|fields| {
                crate::display::Publication::Record(fields.record(result.as_ref(), elapsed))
            });
            let reply = tool_result_outcome(result, accepts_tool_result_v1);
            if let (Some(call), Some(transport), Some(publication)) = (call, transport, publication)
            {
                self.display.publish(transport, call, publication);
            }
            return reply;
        }
        if request.name != "codemode" {
            let outcome =
                tokio::task::spawn_blocking(move || module.codemode.role(&context, &request)).await;
            return tool_outcome(outcome);
        }
        let call = crate::display::Call::new(&context.principal, &request);
        let start = std::time::Instant::now();
        let transport = call.as_ref().map(|_| module.flow_transport.clone());
        if crate::codemode::is_read(&request) {
            let codemode = module.codemode.clone();
            let result = match tokio::task::spawn_blocking(move || {
                codemode.read_on_with_origin(&context, &request)
            })
            .await
            {
                Ok(Err(InvocationRefusal::Restored(error))) => return tool_error(error),
                Ok(result) => result.map_err(InvocationRefusal::into_error),
                Err(error) => Err(subc_protocol::ErrorBody::new("internal", error.to_string())),
            };
            let fields = crate::display::read_record(result.as_ref(), start.elapsed());
            let reply = tool_result_outcome(result, accepts_tool_result_v1);
            if let (Some(call), Some(transport)) = (call, transport) {
                self.display
                    .publish(transport, call, crate::display::Publication::Record(fields));
            }
            return reply;
        }
        let finish = |result: Result<Value, subc_protocol::ErrorBody>, deferred| {
            let publication = call.as_ref().map(|_| {
                let elapsed = start.elapsed();
                match deferred {
                    Some(run) => crate::display::Publication::Deferred(run, elapsed),
                    None => crate::display::Publication::Record(crate::display::codemode_record(
                        result.as_ref(),
                        elapsed,
                    )),
                }
            });
            let reply = tool_result_outcome(result, accepts_tool_result_v1);
            if let (Some(call), Some(transport), Some(publication)) = (call, transport, publication)
            {
                self.display.publish(transport, call, publication);
            }
            reply
        };
        let keyed = request.call_key.is_some();
        let consumer_capabilities = context.consumer_capabilities.clone();
        let cancellation = ctx.cancellation_token();
        let mut abort_admission = module.codemode.admission_cancellation();
        let abandoned = abort_admission.flag();
        let codemode = module.codemode.clone();
        // The caller hears within this time whether its program still runs. The
        // time counts from the receipt of the call, because waiting for a slot
        // and asking the providers for their tools can take most of it.
        let deadline = tokio::time::Instant::from_std(start + self.tool_foreground);
        let (tell_stored, stored) = tokio::sync::oneshot::channel();
        let tell_stored = Mutex::new(Some(tell_stored));
        // Set once the program goes on without this request.
        let detached = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let on_its_own = detached.clone();
        let mut starting = tokio::task::spawn_blocking(move || {
            use std::sync::atomic::Ordering::Acquire;
            codemode.begin_watched(
                &context,
                &request,
                || {
                    abandoned.load(Acquire)
                        || (cancellation.is_cancelled() && !on_its_own.load(Acquire))
                },
                |invocation| {
                    if let Some(tell) = lock(&tell_stored).take() {
                        let _ = tell.send(invocation);
                    }
                },
            )
        });
        // A program that has no row yet can't be called running, and a call
        // without a key only takes the final result.
        let overdue = async {
            let invocation = if keyed { stored.await.ok() } else { None };
            match invocation {
                Some(invocation) => {
                    tokio::time::sleep_until(deadline).await;
                    invocation
                }
                None => std::future::pending().await,
            }
        };
        let started = tokio::select! {
            biased;
            outcome = &mut starting => outcome,
            id = overdue => {
                detached.store(true, std::sync::atomic::Ordering::Release);
                Ok(Ok(id))
            }
            _ = ctx.cancelled() => {
                abort_admission.cancel();
                starting.await
            }
        };
        abort_admission.disarm();
        let id = match started {
            Ok(Ok(id)) => id,
            Ok(Err(InvocationRefusal::Restored(error))) => return tool_error(error),
            Ok(Err(InvocationRefusal::Ordinary(error))) => return finish(Err(error), None),
            Err(error) => {
                return finish(
                    Err(subc_protocol::ErrorBody::new("internal", error.to_string())),
                    None,
                );
            }
        };
        let codemode = module.codemode.clone();
        let waiting_id = id.clone();
        let timeout = if keyed {
            deadline.saturating_duration_since(tokio::time::Instant::now())
        } else {
            Duration::from_secs(42 * 60)
        };
        let waiting = tokio::task::spawn_blocking(move || codemode.wait(&waiting_id, timeout));
        tokio::select! {
            outcome = waiting => match outcome {
                Ok(Ok(Some(result))) => finish(Ok(result), None),
                Ok(Ok(None)) if keyed => {
                    let (result, waiting_on_person) = module.codemode.running_with_hold(&id, consumer_capabilities.as_deref());
                    finish(Ok(result), Some(crate::display::Deferred {
                        supervisor: module.codemode.supervisor(), id: id.id, waiting_on_person,
                    }))
                },
                Ok(Ok(None)) => finish(Err(subc_protocol::ErrorBody::new("outcome_unknown","keyless codemode reply was lost")), None),
                Ok(Err(error)) => finish(Err(error), None),
                Err(error) => finish(Err(subc_protocol::ErrorBody::new("internal",error.to_string())), None),
            },
            _ = ctx.cancelled() => {
                let codemode = module.codemode.clone();
                let outcome = tokio::task::spawn_blocking(move || {
                    codemode.cancel(&id)?;
                    codemode.wait(&id, Duration::ZERO)
                }).await;
                match outcome {
                    Ok(Ok(Some(result))) => finish(Ok(result), None),
                    Ok(Ok(None)) => finish(Err(subc_protocol::ErrorBody::new("cancelled","codemode cancelled")), None),
                    Ok(Err(error)) => finish(Err(error), None),
                    Err(error) => finish(Err(subc_protocol::ErrorBody::new("internal",error.to_string())), None),
                }
            }
        }
    }

    /// Who calls on a route this handler has seen bound: what `handle`
    /// decides each request by.
    pub fn caller(&self, handle: &RouteHandle) -> Caller {
        self.routes.caller(handle)
    }
}

/// The daemon must name the store's place. A guessed one would open an empty
/// store beside the real one, or in a folder other accounts share.
fn store_path(storage: Option<&Value>) -> Result<PathBuf, String> {
    let descriptor = match storage {
        Some(value) => serde_json::from_value::<StorageDescriptor>(value.clone())
            .map_err(|e| format!("HELLO_ACK's storage descriptor is invalid: {e}"))?,
        None => return Err("the daemon named no place for the store".to_owned()),
    };
    match descriptor.backend {
        StorageBackend::Sqlite { path } => Ok(PathBuf::from(path)),
        other => Err(format!(
            "basal needs a SQLite store, the daemon offered {other:?}"
        )),
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Registration {
    path: PathBuf,
    machine: Option<String>,
    replacement: Option<basal_core::replacement_decision::ReplacementDecision>,
}

impl Registration {
    fn read(handle: &ModuleHandle) -> Result<Self, String> {
        Self::with_path(handle, store_path(handle.storage())?)
    }

    fn with_path(handle: &ModuleHandle, path: PathBuf) -> Result<Self, String> {
        let machine = handle.machine_id().map(|id| id.as_str());
        let replacement = basal_core::replacement_decision::ReplacementDecision::from_registration(
            machine,
            handle.counts_again_ms(),
        )
        .map_err(|error| error.to_string())?;
        Ok(Self {
            path,
            machine: machine.map(str::to_owned),
            replacement,
        })
    }
}

/// How long a new process retries opening a store whose single-writer
/// lease a predecessor still holds while it exits.
const OPEN_RETRY: Duration = Duration::from_secs(10);

pub(super) fn start_assigned_mail(
    rt: &basal_core::Runtime,
    transport: &Arc<dyn basal_host::transport::Transport>,
    machine_id: Option<&str>,
    fatal: &crate::fatal::Fatal,
    wakes: &mut crate::events::ReaderWakes,
) -> Option<crate::mail_worker::Worker> {
    let Some(machine_id) = machine_id.filter(|id| !id.is_empty()) else {
        tracing::warn!(target: "mail", "assigned Mail notices need the daemon's machine ID");
        return None;
    };
    let worker = crate::mail_worker::Worker::start(
        rt.clone(),
        transport.clone(),
        machine_id.to_owned(),
        fatal,
    );
    wakes.mail = Some(worker.signals());
    Some(worker)
}

/// Opens the store and starts the module on its own thread: opening can wait
/// for an exiting predecessor's lease, and HELLO_ACK must not wait with it.
fn start(registration: Registration, handler: &BasalHandler) {
    let Registration {
        path,
        machine: machine_id,
        replacement,
    } = registration;
    let mut startup = lock(&handler.startup);
    let runtime = tokio::runtime::Handle::current();
    let BasalHandler {
        configure,
        hosts,
        startup_hooks,
        initialize,
        ready,
        phase,
        event_transport,
        restore_service,
        install_settings,
        on_store_failure,
        open_retry,
        failed_retry,
        ..
    } = handler.clone();
    *startup = Some(std::thread::spawn(move || {
        let deadline = Instant::now() + open_retry;
        let mut quick = true;
        let mut first_attempt = true;
        let mut wait_for_change: Option<(PathBuf, Option<StoreStamp>)> = None;
        let (mut module, released) = loop {
            if matches!(*lock(&phase), Phase::Stopped) {
                return;
            }
            if let Some((path, previous)) = &wait_for_change {
                match StoreStamp::read(path) {
                    Ok(current) if previous.as_ref() != Some(&current) => (),
                    _ => {
                        wait_for_retry(&phase, failed_retry);
                        continue;
                    }
                }
            }
            let config = configure(path.clone());
            let store_path = config.store_path.clone();
            if first_attempt {
                first_attempt = false;
                if let Err(error) = store_failure::cleanup_leftovers(&store_path) {
                    tracing::warn!(target: "store", %error, "could not clean up an old database inspection copy");
                }
            }
            let stamp = StoreStamp::read(&store_path);
            // Every attempt owns fresh adapters. Retaining a failed attempt's
            // bound Broca store would hold the old write lease across retries.
            let attempt = (|| {
                let prepared = Module::prepare(&config, replacement.as_ref(), startup_hooks())
                    .map_err(|error| match &stamp {
                        Ok(stamp) => error.after_open_attempt(&store_path, stamp),
                        Err(_) => error,
                    })?;
                let dependencies = hosts();
                let spawner: Arc<dyn Spawn> = Arc::new(ProcessSpawner::new(&config.pool));
                let mut released = None;
                let module = Module::start_prepared(
                    config,
                    dependencies,
                    spawner,
                    prepared,
                    |store, recovered| {
                        if store.opened_after_restore_release() {
                            released = Some(Arc::downgrade(&store));
                        }
                        initialize(store, recovered)
                    },
                )?;
                Ok::<_, StartupFailure>((module, released))
            })();
            match attempt {
                Ok(module) => break module,
                Err(e) if quick && e.quick_retry() && Instant::now() < deadline => {
                    tracing::warn!(target: "store", detail = %e.detail, "starting; retrying the store");
                    wait_for_retry(&phase, Duration::from_millis(250));
                }
                Err(e) => {
                    quick = false;
                    if e.is_damaged()
                        && let Err(error) = store_failure::mark_damage(&store_path)
                    {
                        tracing::warn!(target: "store", %error, "could not record damage found during startup");
                    }
                    wait_for_change = if e.wait_for_file_change() {
                        let seen = if e.untouched() {
                            stamp.ok()
                        } else {
                            StoreStamp::read(&store_path).ok()
                        };
                        Some((store_path, seen))
                    } else {
                        None
                    };
                    {
                        let mut phase = lock(&phase);
                        if matches!(*phase, Phase::Stopped) {
                            return;
                        }
                        tracing::error!(target: "store", detail = %e.detail, "basal could not start");
                        *phase = Phase::Failed(e);
                    }
                    wait_for_retry(&phase, failed_retry);
                }
            }
        };
        {
            let mut phase = lock(&phase);
            if matches!(*phase, Phase::Stopped) {
                drop(phase);
                drop(module);
                return;
            }
            let ordinary = matches!(
                module.rt.store().restore_hold(),
                basal_core::RestoreHold::Absent
            );
            if ordinary {
                // A vault grant on an install card must be held on this
                // computer; the filer checks it against the daemon's ID.
                if let Some(machine_id) = machine_id.as_deref().filter(|id| !id.is_empty()) {
                    module.consent.set_machine_id(machine_id);
                }
                ready();
            }
            if ordinary && let Some(transport) = event_transport.as_ref() {
                let catalog = crate::catalog_consumer::Worker::start(
                    &module,
                    module.flow_transport.clone(),
                    module.catalog_filer_sender(),
                );
                let mut wakes = crate::events::ReaderWakes {
                    consent: Some(module.consent.clone()),
                    catalog: Some(catalog.wake()),
                    mail: None,
                };
                let mail = start_assigned_mail(
                    &module.rt,
                    &module.flow_transport,
                    machine_id.as_deref(),
                    &module.fatal,
                    &mut wakes,
                );
                *lock(&module.event_reader) = Some(crate::events::Reader::start_with_wakes(
                    module.rt.clone(),
                    transport.clone(),
                    Some(module.codemode.supervisor()),
                    wakes,
                ));
                *lock(&module.mail_worker) = mail;
                *lock(&module.catalog_worker) = Some(catalog);
                if let Some(machine_id) = machine_id.filter(|id| !id.is_empty()) {
                    match module.rt.start_catalog_use(
                        module.flow_transport.clone(),
                        machine_id,
                        module.fatal.on_panic(),
                    ) {
                        Ok(worker) => *lock(&module.catalog_use_worker) = Some(worker),
                        Err(error) => {
                            tracing::error!(target: "catalog_use", %error, "starting use-index delivery")
                        }
                    }
                } else {
                    tracing::warn!(target: "catalog_use", "use-index delivery needs the daemon's machine ID");
                }
            } else if let Some(transport) = event_transport.as_ref() {
                let catalog = crate::catalog_consumer::Worker::start(
                    &module,
                    module.flow_transport.clone(),
                    None,
                );
                *lock(&module.event_reader) = Some(crate::events::Reader::start_held(
                    module.rt.clone(),
                    transport.clone(),
                    module.codemode.supervisor(),
                    catalog.wake(),
                ));
                *lock(&module.catalog_worker) = Some(catalog);
            }
            module.use_install_settings(install_settings);
            let module = Arc::new(module);
            module.fatal.when_raised(move |why| on_store_failure(why));
            if ordinary {
                module.engine.spawn_loop();
                module.engine.start_restored_homes(
                    module.flow_transport.clone(),
                    module.catalog_filer_sender(),
                    runtime,
                );
                if let (Some(service), Some(store)) = (restore_service.get(), released) {
                    service.start(store);
                }
            }
            tracing::info!(target: "engine", "basal is serving");
            let held = (!ordinary).then(|| Arc::downgrade(&module));
            *phase = Phase::Ready(module);
            if let Some(module) = held
                && let Some(service) = restore_service.get()
            {
                service.start_no_review(module);
            }
        }
    }));
}

fn wait_for_retry(phase: &Mutex<Phase>, interval: Duration) {
    let deadline = Instant::now() + interval;
    while !matches!(*lock(phase), Phase::Stopped) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }
        std::thread::park_timeout(remaining);
    }
}

#[derive(Deserialize)]
pub(crate) struct WireRequest {
    pub(crate) method: String,
    #[serde(default)]
    pub(crate) params: Value,
}

/// Whether a route's stamp admits it to `agent-data`: Entorhinal's own
/// attested principal on an unscoped route, and nothing else (`direct`,
/// other modules, or any scope, a flow's or an agent's included).
fn agent_data_admitted(principal: Option<&Principal>, scope: Option<&ScopeStamp>) -> bool {
    scope.is_none()
        && matches!(principal, Some(Principal::Reserved { module_id })
            if cortexkit_role_agent_data::caller_admitted(&format!("reserved:{module_id}")))
}

/// An `agent-data/v1` refusal as the ERROR frame the contract names.
fn agent_data_error(error: cortexkit_role_agent_data::errors::ErrorBody) -> HandlerOutcome {
    match error.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: error.code.as_str().to_owned(),
            message: error.message,
            detail,
        },
        None => HandlerOutcome::Error {
            code: error.code.as_str().to_owned(),
            message: error.message,
        },
    }
}

pub(crate) fn op_error_outcome(e: crate::ops::OpError) -> HandlerOutcome {
    match e.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: e.code,
            message: e.message,
            detail,
        },
        None => HandlerOutcome::Error {
            code: e.code,
            message: e.message,
        },
    }
}

/// The final refusal for a flow-scoped route reaching any management op but
/// `diagnostics.findings`, with core's code for the same
/// case. Basal's tools need no gate here: neither serves the `flow` call
/// mode, so the tool-provider contract already refuses a flow-scoped bind
/// with `call_mode_unsupported`.
fn flow_scope_gate(flow_scoped: bool, method: &str) -> Option<HandlerOutcome> {
    if !flow_scoped || method == "diagnostics.findings" {
        return None;
    }
    Some(HandlerOutcome::Error {
        code: if method == "attribution.read" {
            "not_permitted"
        } else {
            "flow_scope_not_supported"
        }
        .into(),
        message: format!("flows may call only diagnostics.findings on basal, not {method}"),
    })
}

#[async_trait]
impl ModuleHandler for BasalHandler {
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        if let Some(admitted) = self.routes.agent_data(&ctx.route_handle()) {
            return self.agent_data_request(admitted, body).await;
        }
        if let Some(context) = self.routes.tool_context(&ctx.route_handle()) {
            return self.tool_request(ctx, context, body).await;
        }
        let request = match serde_json::from_slice::<WireRequest>(&body) {
            Ok(r) => r,
            Err(e) => {
                return HandlerOutcome::Error {
                    code: "invalid_request".into(),
                    message: format!("a request is JSON with method and params: {e}"),
                };
            }
        };
        // A flow reaches basal's management surface only for
        // `diagnostics.findings`. Its scope can carry its author's agent id,
        // so any other op would let a flow act as that agent here.
        let flow_scoped = self.routes.flow_scoped(&ctx.route_handle());
        if let Some(refusal) = flow_scope_gate(flow_scoped, &request.method) {
            return refusal;
        }
        let (catalog_service, catalog_route) = self.routes.catalog_consumer(&ctx.route_handle());
        if catalog_service
            && !basal_host::catalog_consumer::SERVICE_OPS.contains(&request.method.as_str())
        {
            return HandlerOutcome::Error {
                code: "unknown_method".into(),
                message: format!("the catalog-consumer service has no {}", request.method),
            };
        }
        let caller = self.caller(&ctx.route_handle());
        let diagnostics_admitted = self.routes.diagnostics_admitted(&ctx.route_handle());
        let is_restore_here = request.method == "restore.here";
        let module = match &*lock(&self.phase) {
            Phase::Ready(m) => m.clone(),
            Phase::Starting => {
                return HandlerOutcome::Error {
                    code: "module_warming".into(),
                    message: "basal is opening its store".into(),
                };
            }
            Phase::Failed(e) if is_restore_here && e.wait_for_file_change() => {
                if !self.routes.restore_here_admitted(&ctx.route_handle()) {
                    return op_error_outcome(crate::ops::restore_here_not_permitted());
                }
                if !request
                    .params
                    .as_object()
                    .is_some_and(|object| object.is_empty())
                {
                    return HandlerOutcome::Error {
                        code: "invalid_params".into(),
                        message: "restore.here takes an empty object".into(),
                    };
                }
                return HandlerOutcome::Response(
                    br#"{"here_now":[],"refused":{"code":"here_unreadable"}}"#.to_vec(),
                );
            }
            Phase::Failed(e) => {
                return HandlerOutcome::Error {
                    code: e.refusal_code().into(),
                    message: e.sentence(),
                };
            }
            Phase::Stopped => {
                return HandlerOutcome::Error {
                    code: "storage_unavailable".into(),
                    message: "basal is stopping".into(),
                };
            }
        };
        if matches!(
            request.method.as_str(),
            "flow.restore_status" | "flow.restore_resume"
        ) {
            let Some(service) = self.restore_service.get() else {
                return op_error_outcome(crate::ops::restore_request::not_ready(&caller));
            };
            // The restore decoder needs the original params to reject duplicate keys.
            return match crate::ops::restore_request::handle(
                module, &caller, &request, &body, service,
            )
            .await
            {
                Ok(result) => management_response(json!({ "result": result })),
                Err(error) => op_error_outcome(error),
            };
        }
        let method = request.method;
        let params = request.params;
        if is_restore_here && !self.routes.restore_here_admitted(&ctx.route_handle()) {
            return op_error_outcome(crate::ops::restore_here_not_permitted());
        }
        if method == "diagnostics.findings" && !diagnostics_admitted {
            return op_error_outcome(crate::ops::OpError::not_permitted(&method, &caller));
        }
        if let Err(error) = module.guard_management(&method, catalog_route.as_ref()) {
            return op_error_outcome(error);
        }
        if method == crate::overview_watch::METHOD {
            return crate::overview_watch::serve(
                self.overview_watches.clone(),
                module,
                caller,
                params,
                ctx,
            )
            .await;
        }
        let outcome = tokio::task::spawn_blocking(move || {
            if method == "diagnostics.findings" {
                module.diagnostics_findings(params)
            } else {
                module.handle_management(&caller, &method, params, catalog_route.as_ref())
            }
        })
        .await;
        match outcome {
            Ok(Ok(result)) => {
                // restore.here's caller reads the object itself, including
                // refusals, straight from the response body; other ops wrap
                // their reply in `result`.
                if is_restore_here {
                    management_response(result)
                } else {
                    management_response(json!({ "result": result }))
                }
            }
            Ok(Err(e)) => op_error_outcome(e),
            Err(e) => HandlerOutcome::Error {
                code: "internal".into(),
                message: format!("the op's thread ended: {e}"),
            },
        }
    }

    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        self.routes.bind(request);
        BindDecision::accept()
    }

    fn request_pools(&self) -> subc_client_rs::RequestPools {
        crate::overview_watch::request_pools()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.overview_watches.end_route(handle);
        self.routes.forget(handle);
    }

    async fn on_draining_notice(&self, notice: subc_client_rs::DrainNotice) {
        tracing::info!(reason = ?notice.reason, "the daemon is stopping basal");
        if let Phase::Ready(module) = &*lock(&self.phase) {
            module.codemode.expect_restart();
        }
    }

    async fn on_connection_end(&self, end: ConnectionEnd) {
        self.install_settings.unavailable();
        if !self.drain_on_connection_end {
            return;
        }
        // Every end drains here, not after serve returns: under a daemon
        // registration channel the SDK exits the process as soon as this hook
        // returns, so code after serve never runs on that path.
        tracing::info!(?end, "daemon connection ended; stopping basal");
        self.drain().await;
    }

    fn config_declaration(&self) -> Option<subc_client_rs::config::ConfigDeclareRequest> {
        self.install_settings_file
            .as_deref()
            .map(basal_host::install_settings::declaration)
    }

    async fn config_review(
        &self,
        request: subc_client_rs::config::ConfigReviewRequest,
    ) -> subc_client_rs::config::ConfigReviewReply {
        basal_host::install_settings::review(request)
    }

    async fn config_apply(
        &self,
        view: subc_client_rs::config::ConfigView,
    ) -> Result<(), Vec<String>> {
        self.install_settings
            .apply_view(&view)
            .map_err(|reason| vec![reason])
    }

    async fn on_config_state(&self, state: subc_client_rs::config::ConfigState) {
        use subc_client_rs::config::ConfigState;
        match state {
            ConfigState::Active(_) | ConfigState::Pending(_) | ConfigState::Unstamped(_) => {}
            _ => {
                self.install_settings.unavailable();
                tracing::warn!(
                    status = state.as_str(),
                    "daemon install settings unavailable"
                );
            }
        }
    }

    async fn on_config_error(&self, error: subc_client_rs::config::ConfigError) {
        self.install_settings.unavailable();
        tracing::warn!(%error, "cannot read daemon install settings");
    }

    async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
        // Reconnects can change daemon capabilities without reopening the store.
        self.daemon_capabilities.observe_hello_ack(ack);
    }

    async fn check_resume(&self, handle: &ModuleHandle) -> Result<(), ResumeRefused> {
        // A new decision needs a fresh recovery, not another store owner on
        // the connection that is already using the writer lease.
        let incoming = Registration::read(handle).map_err(|reason| ResumeRefused { reason })?;
        if self.registration.get() != Some(&incoming) {
            return Err(ResumeRefused {
                reason: "The computer, replacement decision or store changed. Restart Automations."
                    .into(),
            });
        }
        Ok(())
    }

    async fn health(&self) -> HealthReport {
        self.health_snapshot().into_report()
    }

    async fn health_answer(&self) -> HealthAnswer {
        self.health_snapshot().into_answer()
    }
}

fn management_response(value: Value) -> HandlerOutcome {
    match serde_json::to_vec(&value) {
        Ok(bytes) => HandlerOutcome::Response(bytes),
        Err(e) => HandlerOutcome::Error {
            code: "encode_failed".into(),
            message: e.to_string(),
        },
    }
}

impl BasalHandler {
    fn health_snapshot(&self) -> HealthSnapshot {
        // Read from memory only: the daemon's health path must answer even
        // while an op holds the store.
        match &*lock(&self.phase) {
            Phase::Starting => HealthSnapshot::not_ready(
                HealthStatus::Degraded,
                "opening the store".into(),
                Unhealthy::Starting,
            ),
            Phase::Failed(e) => {
                HealthSnapshot::not_ready(HealthStatus::Failing, e.detail.clone(), e.reason())
            }
            Phase::Stopped => HealthSnapshot::not_ready(
                HealthStatus::Failing,
                "basal is stopping".into(),
                Unhealthy::Stopping,
            ),
            Phase::Ready(module) => match module.fatal.get() {
                Some(why) => {
                    HealthSnapshot::not_ready(HealthStatus::Failing, why, Unhealthy::StoreFailed)
                }
                None => {
                    let pool = module.pool.stats();
                    let events = lock(&module.event_reader)
                        .as_ref()
                        .map(crate::events::Reader::health);
                    let metrics = module.metrics.to_json();
                    // The daemon refuses every record with this code when
                    // `flow_scope_authority_owners` doesn't name basal.
                    let held = module.automations_held();
                    let refused = if !held {
                        module
                            .rt
                            .flow_scope_issues()
                            .iter()
                            .filter(|issue| issue.code == "scope_attribute_not_permitted")
                            .count()
                    } else {
                        0
                    };
                    let mut snapshot =
                        ready_health(metrics, pool.spawn_error, refused, events, Instant::now());
                    if held && snapshot.reason.is_none() {
                        snapshot.summary =
                            Some(if module.held_catalog_handoff.release_recorded() {
                                "Automations wait for a restart after the restore."
                            } else {
                                "Automations wait for your review after the restore."
                            });
                    }
                    snapshot
                }
            },
        }
    }
}

pub(crate) struct HealthSnapshot {
    status: HealthStatus,
    detail: Option<String>,
    metrics: Option<Value>,
    reason: Option<Unhealthy>,
    summary: Option<&'static str>,
}

impl HealthSnapshot {
    fn not_ready(status: HealthStatus, detail: String, reason: Unhealthy) -> Self {
        Self {
            status,
            detail: Some(detail),
            metrics: None,
            reason: Some(reason),
            summary: None,
        }
    }

    pub(crate) fn into_report(self) -> HealthReport {
        HealthReport {
            status: self.status,
            detail: self.detail,
            metrics: self.metrics,
            summary: self
                .summary
                .map(str::to_owned)
                .or_else(|| health_summary(self.reason)),
        }
    }

    pub(crate) fn into_answer(self) -> HealthAnswer {
        let causes = self.reason.map(|reason| reason.cause().into());
        HealthAnswer::new(self.into_report()).with_causes(causes)
    }
}

pub(crate) fn ready_health(
    mut metrics: Value,
    spawn_error: Option<String>,
    permissions_refused: usize,
    events: Option<crate::events::Health>,
    now: Instant,
) -> HealthSnapshot {
    let event_error = events
        .as_ref()
        .filter(|h| h.service.reader_error)
        .and_then(|h| h.error.clone());
    let bus_outage = events
        .as_ref()
        .and_then(|h| h.service.bus_unreachable_since_ms(now));
    if let Some(since_ms) = bus_outage {
        metrics["bus_disconnected_since_ms"] = json!(since_ms);
    }
    // Choose the operator detail and the person-facing reason together.
    let problem = if let Some(error) = spawn_error {
        #[cfg(all(windows, target_arch = "x86_64"))]
        let x64_on_arm = crate::windows::x64_on_arm();
        #[cfg(not(all(windows, target_arch = "x86_64")))]
        let x64_on_arm = false;
        Some((Unhealthy::WorkerSpawnFailed { x64_on_arm }, error))
    } else if permissions_refused > 0 {
        Some((
            Unhealthy::PermissionsRefused(permissions_refused),
            "scope_attribute_not_permitted".into(),
        ))
    } else if let Some(error) = event_error {
        Some((Unhealthy::EventReaderFailed, error))
    } else {
        events
            .as_ref()
            .and_then(|h| h.service.bus_unreachable_for(now))
            .map(|duration| {
                (
                    Unhealthy::BusUnreachable(duration),
                    "bus_unreachable".into(),
                )
            })
    };
    metrics["events"] = serde_json::to_value(events).unwrap_or(Value::Null);
    let (status, reason, detail) = match problem {
        Some((reason, detail)) => (HealthStatus::Degraded, Some(reason), Some(detail)),
        None => (HealthStatus::Ok, None, None),
    };
    HealthSnapshot {
        status,
        detail,
        metrics: Some(metrics),
        reason,
        summary: None,
    }
}

fn tool_error(error: subc_protocol::ErrorBody) -> HandlerOutcome {
    match error.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: error.code,
            message: error.message,
            detail,
        },
        None => HandlerOutcome::Error {
            code: error.code,
            message: error.message,
        },
    }
}

fn tool_response(value: Value) -> HandlerOutcome {
    match serde_json::to_vec(&value) {
        Ok(bytes) => HandlerOutcome::Response(bytes),
        Err(error) => tool_error(subc_protocol::ErrorBody::new(
            "encode_failed",
            error.to_string(),
        )),
    }
}

fn tool_result_response(value: Value, accepts_tool_result_v1: bool) -> HandlerOutcome {
    if accepts_tool_result_v1 {
        tool_response(value)
    } else {
        tool_response(legacy_tool_result(value))
    }
}

fn legacy_tool_result(value: Value) -> Value {
    let Some(text) = value
        .get("content")
        .and_then(Value::as_array)
        .and_then(|content| content.first())
        .and_then(|part| part.get("text"))
        .and_then(Value::as_str)
    else {
        return value;
    };
    let Some(fields) = value.get("structuredContent").and_then(Value::as_object) else {
        return value;
    };
    // Legacy callers receive the same text and machine fields in one JSON object.
    let mut legacy = fields.clone();
    legacy.insert("text".into(), Value::String(text.to_owned()));
    Value::Object(legacy)
}

fn tool_result_outcome(
    outcome: Result<Value, subc_protocol::ErrorBody>,
    accepts_tool_result_v1: bool,
) -> HandlerOutcome {
    match outcome {
        Ok(value) => tool_result_response(value, accepts_tool_result_v1),
        Err(error) => tool_error(error),
    }
}

fn tool_outcome(
    outcome: Result<Result<Value, subc_protocol::ErrorBody>, tokio::task::JoinError>,
) -> HandlerOutcome {
    match outcome {
        Ok(Ok(value)) => tool_response(value),
        Ok(Err(error)) => tool_error(error),
        Err(error) => tool_error(subc_protocol::ErrorBody::new("internal", error.to_string())),
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[test]
    fn only_entorhinal_on_an_unscoped_route_reaches_agent_data() {
        let reserved = |id: &str| Principal::Reserved {
            module_id: id.into(),
        };
        let scope = ScopeStamp::new(
            reserved("prefrontal"),
            "s-1",
            1,
            subc_protocol::scope::ScopeKind::Head,
        );
        assert!(agent_data_admitted(Some(&reserved("entorhinal")), None));
        for (principal, scope) in [
            (Some(reserved("entorhinal")), Some(&scope)),
            (Some(reserved("broca")), None),
            (Some(reserved("callosum")), None),
            (Some(Principal::Direct), None),
            (Some(Principal::Unverified), None),
            (None, None),
        ] {
            assert!(
                !agent_data_admitted(principal.as_ref(), scope),
                "{principal:?} {scope:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_refused_caller_learns_nothing_about_the_request() {
        let handler = BasalHandler::new(Box::new(|_| unreachable!()), Box::new(|| unreachable!()));
        // Not even whether the body parses, or whether basal is ready.
        for body in [
            b"not json".to_vec(),
            br#"{"method":"agent_data.describe","params":{}}"#.to_vec(),
        ] {
            match handler.agent_data_request(false, body).await {
                HandlerOutcome::Error { code, .. } => assert_eq!(code, "caller_forbidden"),
                _ => panic!("an unattested caller was answered"),
            }
        }
        match handler
            .agent_data_request(
                true,
                br#"{"method":"agent_data.describe","params":{}}"#.to_vec(),
            )
            .await
        {
            HandlerOutcome::Error { code, .. } => assert_eq!(code, "unavailable"),
            _ => panic!("a module still starting answered"),
        }
    }
    #[test]
    fn refusal_without_detail_keeps_the_plain_error_frame() {
        let outcome = op_error_outcome(crate::ops::OpError {
            code: "not_permitted".into(),
            message: "refused".into(),
            detail: None,
        });
        assert!(
            matches!(outcome,HandlerOutcome::Error {code,message} if code == "not_permitted" && message == "refused")
        );
    }
    #[test]
    fn stale_generation_detail_uses_a_machine_readable_error_frame() {
        let outcome = op_error_outcome(crate::ops::OpError {
            code: "generation_stale".into(),
            message: "stale".into(),
            detail: Some(json!({"current":9})),
        });
        assert!(
            matches!(outcome,HandlerOutcome::ErrorWithDetail {code,message,detail} if code == "generation_stale" && message == "stale" && detail == json!({"current":9}))
        );
    }
}

#[cfg(test)]
mod capability_tests {
    use super::*;

    #[tokio::test]
    async fn hello_ack_refreshes_catalog_events_on_reconnect() {
        let capabilities = Arc::new(basal_host::subc_catalog::DaemonCapabilities::default());
        let handler = BasalHandler::new(
            Box::new(|_| panic!("reconnect must not configure the store")),
            Box::new(|| panic!("reconnect must not rebuild hosts")),
        )
        .with_daemon_capabilities(capabilities.clone());
        assert!(!capabilities.supports_catalog_events());
        for present in [false, true, false, true] {
            let ack = serde_json::from_value(json!({
                "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
                "subc_ops": [],
                "subc_capabilities": if present {
                    vec![subc_protocol::manifest::CAP_CATALOG_EVENTS_V1]
                } else {
                    vec!["flow-scopes/v1"]
                },
                "storage": null,
                "machine_id": null,
            }))
            .unwrap();
            handler.on_hello_ack(&ack).await;
            assert_eq!(capabilities.supports_catalog_events(), present);
        }
    }
}

#[cfg(test)]
mod diagnostics_route_tests {
    use super::*;
    use subc_protocol::peer::{OperatorApp, RouteBindPeer};
    use subc_protocol::{BindIdentity, RouteTarget};

    #[test]
    fn diagnostics_requires_a_bound_stamp_and_rejects_the_operator_app() {
        let routes = Routes::default();
        let handle = RouteHandle::detached(12, 1);
        assert!(!routes.diagnostics_admitted(&handle));
        let request = RouteBindRequest::new(
            handle,
            RouteTarget::ManagementSurface {
                module_id: "basal".into(),
            },
            BindIdentity::new("ckdesk", "desktop-session"),
        )
        .with_principal(Principal::Direct);
        routes.bind(&request);
        assert_eq!(routes.caller(&handle), Caller::Local);
        assert!(!routes.diagnostics_admitted(&handle));
        let request = request.with_peer(
            RouteBindPeer::new().with_operator_app(Some(OperatorApp::new("alfonso-desktop", 4242))),
        );
        routes.bind(&request);
        assert_eq!(routes.caller(&handle), Caller::OperatorApp);
        assert!(!routes.diagnostics_admitted(&handle));
        let request = request.with_principal(Principal::Reserved {
            module_id: caller::OPERATOR_MODULE.into(),
        });
        routes.bind(&request);
        assert_eq!(routes.caller(&handle), Caller::Operator);
        assert!(routes.diagnostics_admitted(&handle));
        routes.forget(&handle);
        assert!(!routes.diagnostics_admitted(&handle));
    }

    /// A flow's scope may carry its author's agent id, so a flow-scoped route
    /// must reach nothing on basal but `diagnostics.findings`.
    #[test]
    fn a_flow_scoped_route_reaches_only_diagnostics() {
        use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
        let routes = Routes::default();
        let handle = RouteHandle::detached(13, 1);
        let flow_scope = ScopeStamp::new(
            Principal::Reserved {
                module_id: caller::CORE_MODULE.into(),
            },
            "flow-ref",
            1,
            ScopeKind::Head,
        )
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(Some("agent_author".into()))
                .with_flow_id(Some("alf-self-diagnosis".into())),
        )
        .with_owner_authorized(true);
        routes.bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ManagementSurface {
                    module_id: "basal".into(),
                },
                BindIdentity::new("basal", "flow"),
            )
            .with_principal(Principal::Reserved {
                module_id: "basal".into(),
            })
            .with_scope(flow_scope),
        );
        assert!(routes.flow_scoped(&handle));
        assert!(routes.diagnostics_admitted(&handle));
        // Without the gate this route would be its author agent to every op.
        assert!(matches!(routes.caller(&handle), Caller::Agent { .. }));
        assert!(flow_scope_gate(true, "diagnostics.findings").is_none());
        assert!(
            matches!(flow_scope_gate(true,"attribution.read"),Some(HandlerOutcome::Error{code,..}) if code=="not_permitted")
        );
        for method in ["flow.list", "flow.install", "flow.disable"] {
            match flow_scope_gate(true, method) {
                Some(HandlerOutcome::Error { code, .. }) => {
                    assert_eq!(code, "flow_scope_not_supported", "{method}")
                }
                _ => panic!("{method} reached basal from a flow scope"),
            }
        }
        // An agent's own head route is untouched.
        assert!(flow_scope_gate(false, "flow.list").is_none());
    }
}

#[cfg(test)]
mod restore_route_tests {
    use super::*;
    use subc_protocol::peer::{OperatorApp, RouteBindPeer};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::{BindIdentity, RouteTarget};

    fn bind(
        channel: u16,
        target: RouteTarget,
        principal: Option<Principal>,
        scope: Option<ScopeStamp>,
        harness: &str,
    ) -> RouteBindRequest {
        let mut request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            target,
            BindIdentity::new(harness, "session-1"),
        );
        request.principal = principal;
        request.scope = scope;
        request
    }

    fn scope(kind: ScopeKind, attributes: ScopeAttributes) -> ScopeStamp {
        ScopeStamp::new(
            Principal::Reserved {
                module_id: caller::CORE_MODULE.into(),
            },
            "scope-restore",
            1,
            kind,
        )
        .with_attributes(attributes)
        .with_owner_authorized(true)
    }

    #[test]
    fn only_a_bound_plain_unscoped_direct_management_route_is_admitted() {
        let routes = Routes::default();
        let unbound = RouteHandle::detached(90, 1);
        assert!(!routes.restore_here_admitted(&unbound));

        let management = RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        };
        let admitted = bind(1, management.clone(), Some(Principal::Direct), None, "ck");
        let handle = admitted.handle;
        routes.bind(&admitted);
        assert_eq!(routes.caller(&handle), Caller::Local);
        assert!(routes.restore_here_admitted(&handle));
        routes.forget(&handle);
        assert!(!routes.restore_here_admitted(&handle));

        let direct = Some(Principal::Direct);
        let reserved = |id: &str| {
            Some(Principal::Reserved {
                module_id: id.into(),
            })
        };
        let cases: Vec<(&str, RouteBindRequest)> = vec![
            (
                "operator",
                bind(2, management.clone(), reserved("callosum"), None, "ck"),
            ),
            (
                "core",
                bind(3, management.clone(), reserved("prefrontal"), None, "ck"),
            ),
            (
                "module",
                bind(4, management.clone(), reserved("entorhinal"), None, "ck"),
            ),
            (
                "unverified",
                bind(
                    5,
                    management.clone(),
                    Some(Principal::Unverified),
                    None,
                    "ck",
                ),
            ),
            (
                "missing-principal",
                bind(6, management.clone(), None, None, "ck"),
            ),
            (
                "agent-head-scope",
                bind(
                    7,
                    management.clone(),
                    direct.clone(),
                    Some(scope(
                        ScopeKind::Head,
                        ScopeAttributes::new().with_agent_id(Some("agent_a".into())),
                    )),
                    "ck",
                ),
            ),
            (
                "worker-scope",
                bind(
                    8,
                    management.clone(),
                    direct.clone(),
                    Some(scope(
                        ScopeKind::Worker,
                        ScopeAttributes::new()
                            .with_agent_id(Some("agent_a".into()))
                            .with_run_id(Some("run-1".into())),
                    )),
                    "ck",
                ),
            ),
            (
                "flow-scope",
                bind(
                    9,
                    management.clone(),
                    direct.clone(),
                    Some(scope(
                        ScopeKind::Head,
                        ScopeAttributes::new().with_flow_id(Some("flow-1".into())),
                    )),
                    "ck",
                ),
            ),
            (
                "federated-scope",
                bind(
                    10,
                    management.clone(),
                    direct.clone(),
                    Some(scope(ScopeKind::Federated, ScopeAttributes::new())),
                    "ck",
                ),
            ),
            (
                "fed-dash-harness",
                bind(11, management.clone(), direct.clone(), None, "fed-phone"),
            ),
            (
                "fed-colon-harness",
                bind(
                    12,
                    management.clone(),
                    direct.clone(),
                    None,
                    "fed:0123456789abcdef",
                ),
            ),
            (
                "operator-app",
                bind(13, management.clone(), direct.clone(), None, "ckdesk").with_peer(
                    RouteBindPeer::new()
                        .with_operator_app(Some(OperatorApp::new("alfonso-desktop", 42))),
                ),
            ),
            (
                "tool-surface",
                bind(
                    14,
                    RouteTarget::ToolProvider {
                        module_id: "basal".into(),
                    },
                    direct.clone(),
                    None,
                    "ck",
                ),
            ),
            (
                "agent-data-service",
                bind(
                    15,
                    RouteTarget::InternalService {
                        module_id: "basal".into(),
                        service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
                    },
                    direct.clone(),
                    None,
                    "ck",
                ),
            ),
            (
                "catalog-service",
                bind(
                    16,
                    RouteTarget::InternalService {
                        module_id: "basal".into(),
                        service_id: basal_host::catalog_consumer::SERVICE_ID.into(),
                    },
                    direct,
                    None,
                    "ck",
                ),
            ),
        ];

        for (name, request) in cases {
            let handle = request.handle;
            routes.bind(&request);
            assert!(!routes.restore_here_admitted(&handle), "{name} admitted");
            if name == "fed-dash-harness" || name == "fed-colon-harness" {
                assert_eq!(routes.caller(&handle), Caller::Local, "{name}");
            }
            routes.forget(&handle);
        }

        assert!(flow_scope_gate(true, "restore.here").is_some());
    }
}

#[cfg(test)]
mod reader_health_tests {
    use super::*;
    use basal_host::transport::{Transport, WireError};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use subc_protocol::session::{HEALTH_CAUSES_MAX_BYTES, ModuleControlResponse};

    async fn assert_health_answer(handler: &BasalHandler, expected: HealthReport, cause: Value) {
        let answer = handler.health_answer().await;
        assert_eq!(answer.report(), &expected);
        assert_eq!(handler.health().await, expected);

        let wire = serde_json::to_vec(&answer).unwrap();
        let legacy: ModuleControlResponse = serde_json::from_slice(&wire).unwrap();
        assert_eq!(legacy.health_report(), Some(expected));

        let wire: Value = serde_json::from_slice(&wire).unwrap();
        assert_eq!(wire["causes"], json!([cause]));
        assert!(serde_json::to_vec(&wire["causes"]).unwrap().len() <= HEALTH_CAUSES_MAX_BYTES);
    }

    #[tokio::test]
    async fn lifecycle_health_causes_preserve_the_legacy_answer() {
        let handler = BasalHandler::new(Box::new(|_| unreachable!()), Box::new(|| unreachable!()));
        for (phase, status, detail, summary, cause) in [
            (
                Phase::Starting,
                HealthStatus::Degraded,
                "opening the store".into(),
                "Starting up: opening its store",
                json!({"code": "starting", "group": "wait"}),
            ),
            (
                Phase::Failed(StartupFailure::other(
                    "could not load the store".repeat(200),
                )),
                HealthStatus::Failing,
                "could not load the store".repeat(200),
                "Automations can't open its database, so automations don't run. It tries again every 30 seconds. Run `ck doctor`",
                json!({"code": "start_failed", "group": "defect"}),
            ),
            (
                Phase::Stopped,
                HealthStatus::Failing,
                "basal is stopping".into(),
                "Shutting down",
                json!({"code": "stopping", "group": "wait"}),
            ),
        ] {
            *lock(&handler.phase) = phase;
            assert_health_answer(
                &handler,
                HealthReport {
                    status,
                    detail: Some(detail),
                    metrics: None,
                    summary: Some(summary.into()),
                },
                cause,
            )
            .await;
        }
    }

    struct PanickingCredentials(AtomicUsize);

    impl Transport for PanickingCredentials {
        fn catalog(&self) -> Result<Value, WireError> {
            unreachable!()
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            unreachable!()
        }
        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected reader credential panic");
            }
            std::thread::sleep(Duration::from_millis(500));
            Err(WireError::NeverSent("credential retry reached".into()))
        }
    }

    #[tokio::test]
    async fn dead_reader_degrades_top_level_health_and_retries() {
        let dir = std::env::temp_dir().join(format!("basal-reader-health-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut pool =
            crate::pool::PoolConfig::new("unused-worker", crate::process::WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let config = ModuleConfig {
            store_path: dir.join("store.db"),
            durability: basal_core::Durability::throwaway(),
            runtime: basal_core::Config::default(),
            pool: pool.clone(),
            engine: Default::default(),
            dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
        };
        let transport = Arc::new(PanickingCredentials(AtomicUsize::new(0)));
        let hosts = Hosts {
            transport: transport.clone(),
            host: Arc::new(basal_host::mock::MockHost::new()),
            catalog: Arc::new(basal_host::MockCatalog::standard()),
            consent: Arc::new(basal_host::MockConsent::new()),
            hooks: Arc::new(basal_core::NoHooks),
        };
        let module =
            Arc::new(Module::start(config, hosts, Arc::new(ProcessSpawner::new(&pool))).unwrap());
        let handler = BasalHandler::new(Box::new(|_| unreachable!()), Box::new(|| unreachable!()));
        *lock(&handler.phase) = Phase::Ready(module.clone());
        assert_eq!(handler.health().await.status, HealthStatus::Ok);
        let healthy = handler.health_answer().await;
        assert_eq!(healthy.report().status, HealthStatus::Ok);
        assert!(
            serde_json::to_value(healthy)
                .unwrap()
                .get("causes")
                .is_none()
        );
        *lock(&module.event_reader) = Some(crate::events::Reader::start(
            module.rt.clone(),
            transport.clone(),
        ));
        let until = std::time::Instant::now() + Duration::from_secs(5);
        let answer = loop {
            let answer = handler.health_answer().await;
            if answer
                .report()
                .detail
                .as_ref()
                .is_some_and(|e| e.contains("injected reader credential panic"))
            {
                break answer;
            }
            assert!(
                std::time::Instant::now() < until,
                "panic missing from top-level health"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(
            json!(answer.causes()),
            json!([{"code": "event_reader_retrying", "group": "wait"}])
        );
        let legacy: ModuleControlResponse =
            serde_json::from_value(serde_json::to_value(&answer).unwrap()).unwrap();
        let (report, _) = answer.into_parts();
        assert_eq!(legacy.health_report().as_ref(), Some(&report));
        assert_eq!(report.status, HealthStatus::Degraded);
        assert!(report.detail.unwrap().starts_with("reader stopped:"));
        let events = &report.metrics.unwrap()["events"];
        assert_eq!(events["connected"], false);
        assert!(events["retry_in_ms"].as_u64().unwrap() >= 250);
        while transport.0.load(Ordering::SeqCst) < 2 {
            assert!(
                std::time::Instant::now() < until,
                "reader never retried after panic"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        module.fatal.raise("latched store failure");
        assert_health_answer(
            &handler,
            HealthReport {
                status: HealthStatus::Failing,
                detail: Some("latched store failure".into()),
                metrics: None,
                summary: Some("Store error; restarting to recover".into()),
            },
            json!({"code": "restarting_after_error", "group": "defect"}),
        )
        .await;
        *lock(&handler.phase) = Phase::Starting;
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use crate::restore_service::tests as restore_peer;
    use basal_core::{Store, restore_at_rest};
    use basal_host::catalog_consumer::StatusSubscription;
    use basal_host::transport::{Transport, WireError};
    use subc_client_rs::test_support::{BindIdentity, FrameType, ModuleHarness, RouteTarget};

    #[derive(Default)]
    struct StartupProbe(Mutex<Vec<&'static str>>);

    impl StartupProbe {
        fn record(&self, call: &'static str) {
            lock(&self.0).push(call);
        }

        fn hosts(self: &Arc<Self>) -> Hosts {
            Hosts {
                host: self.clone(),
                transport: self.clone(),
                consent: self.clone(),
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                hooks: Arc::new(basal_core::NoHooks),
            }
        }
    }

    impl Transport for StartupProbe {
        fn catalog(&self) -> Result<Value, WireError> {
            self.record("catalog read");
            Ok(json!({"modules": []}))
        }

        fn management(&self, module: &str, op: &str, _: Value) -> Result<Value, WireError> {
            match (module, op) {
                ("entorhinal", "catalog.install_generation") => {
                    self.record("install generation");
                    return Ok(json!({"generation":0,"ready":[],"active":null,"locked":[]}));
                }
                ("entorhinal", "catalog.read_blob") => self.record("blob read"),
                ("ckbus", "ckbus.credential") => self.record("bus credential"),
                _ => self.record("management call"),
            }
            Err(WireError::NeverSent("startup probe".into()))
        }

        fn open_catalog_status_watch(
            &self,
            _: Option<&str>,
        ) -> Result<Option<Box<dyn StatusSubscription>>, WireError> {
            self.record("status watch");
            Ok(None)
        }

        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            self.record("tool call");
            Err(WireError::NeverSent("startup probe".into()))
        }

        fn supports_flow_authority(&self) -> bool {
            self.record("scope authority setup");
            false
        }

        fn supports_identity_watch(&self) -> bool {
            self.record("identity watch setup");
            false
        }
    }

    impl basal_host::Host for StartupProbe {
        fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {
            self.record("flow host attach");
        }

        fn on_catalog_change(&self, _: Arc<dyn Fn() + Send + Sync>) {
            self.record("flow catalog callback");
        }

        fn classify(&self, _: &basal_proto::CallKind) -> basal_host::CallClass {
            self.record("flow classify");
            basal_host::CallClass::Query
        }

        fn dispatch(
            &self,
            _: &basal_host::CallRequest,
        ) -> Result<basal_host::Dispatched, basal_host::TransportError> {
            self.record("flow dispatch");
            Err(basal_host::TransportError::unsent("startup probe"))
        }

        fn secret_revoke(&self, _: Value) -> Result<Value, WireError> {
            self.record("secret revocation");
            Ok(json!({"status":"revoked","grants":1}))
        }

        fn now_ms(&self) -> f64 {
            120_000.0
        }

        fn random(&self) -> f64 {
            0.5
        }
    }

    impl basal_host::Consent for StartupProbe {
        fn attach(&self, _: Arc<dyn basal_host::DecisionSink>) {
            self.record("consent attach");
        }

        fn bind_restore_store(
            &self,
            store_id: Option<&str>,
        ) -> Result<(), basal_host::ConsentError> {
            if store_id.is_some() {
                self.record("consent restore bind");
            }
            Ok(())
        }

        fn set_machine_id(&self, _: &str) {
            self.record("consent machine setup");
        }
    }

    impl Spawn for StartupProbe {
        fn spawn(&self) -> Result<crate::process::WorkerProcess, crate::process::SpawnError> {
            self.record("worker spawn");
            Err(crate::process::SpawnError::Exec("startup probe".into()))
        }
    }

    fn startup_config(path: PathBuf) -> ModuleConfig {
        let mut pool = crate::pool::PoolConfig::new("unused", crate::process::WorkerLaunch::Plain);
        pool.warm_spares = 0;
        ModuleConfig {
            dry_run: crate::dryrun::DryRunConfig::new(path.with_extension("dry")),
            store_path: path,
            durability: basal_core::Durability::throwaway(),
            runtime: basal_core::Config {
                clock: basal_core::Clock::manual(120_000),
                ..Default::default()
            },
            pool,
            engine: Default::default(),
        }
    }

    fn backup_store(config: &ModuleConfig, dir: &std::path::Path) -> Arc<Store> {
        let store = Arc::new(config.open_store().unwrap());
        let run_log = dir.join("run-log");
        basal_core::run_cutover::Migration::new(
            store.clone(),
            &run_log,
            Arc::new(basal_core::NoHooks),
        )
        .run()
        .unwrap();
        std::fs::remove_dir_all(run_log).unwrap();
        store
    }

    fn prepare_restore(store: &Store) {
        restore_at_rest::prepare(
            store,
            restore_at_rest::Inputs {
                run_id: "startup-restore",
                this_computer: false,
                restored_at_ms: 100_000,
                read_at_ms: 120_000,
            },
        )
        .unwrap();
    }

    fn prepare_service_restore(config: &ModuleConfig, expired: bool) {
        let store = backup_store(config, config.store_path.parent().unwrap());
        if expired {
            store
                .write(|tx| {
                    tx.execute_batch(
                        "INSERT INTO flows(flow_id,created_at,owner) VALUES('expired',1,'agent-a');
                         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                           VALUES('expired','{}','[]',110000);",
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        restore_at_rest::prepare(
            &store,
            restore_at_rest::Inputs {
                run_id: restore_peer::RUN,
                this_computer: false,
                restored_at_ms: 100_000,
                read_at_ms: 120_000,
            },
        )
        .unwrap();
    }

    fn restore_handler() -> BasalHandler {
        BasalHandler::new(
            Box::new(startup_config),
            Box::new(|| Arc::new(StartupProbe::default()).hosts()),
        )
    }

    fn restore_module(handler: &BasalHandler) -> Arc<Module> {
        let Phase::Ready(module) = &*lock(&handler.phase) else {
            panic!("the registered module was not ready");
        };
        module.clone()
    }

    fn start_restore_handler(handler: &BasalHandler, handle: &ModuleHandle) {
        handler.start_registered(handle);
        lock(&handler.startup).take().unwrap().join().unwrap();
    }

    #[tokio::test]
    async fn no_review_starts_no_job_on_pristine_or_unsupported_stores_and_keeps_expired_holds() {
        for (pristine, supported, expired) in [
            (true, true, false),
            (false, false, false),
            (false, true, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = startup_config(dir.path().join("store.db"));
            if !pristine {
                prepare_service_restore(&config, expired);
            }
            let handler = restore_handler();
            restore_peer::exercise_at(
                Some(&config.store_path),
                supported,
                true,
                vec![],
                |_| unreachable!(),
                async |handle| {
                    start_restore_handler(&handler, handle);
                    let module = restore_module(&handler);
                    let snapshot = restore_at_rest::review::read_store(module.rt.store()).unwrap();
                    assert_eq!(snapshot.is_none(), pristine);
                    if expired {
                        let snapshot = snapshot.unwrap();
                        assert_eq!(snapshot.held_count(), 1);
                        assert!(
                            snapshot
                                .candidates()
                                .all(|row| row.expired && !row.locally_eligible)
                        );
                    }
                    assert_eq!(
                        restore_peer::join_job(handler.restore_service.get().unwrap()).await,
                        expired
                    );
                    assert_eq!(
                        restore_at_rest::review::read_store(module.rt.store())
                            .unwrap()
                            .is_none(),
                        pristine
                    );
                    drop(module);
                    handler.shutdown().await;
                },
            )
            .await;
        }
    }

    #[tokio::test]
    async fn no_review_waits_for_service_and_catalog_then_retries_a_refused_restart() {
        use restore_peer::{RUN, Reply, error, get_active, get_run, restart, run_report};

        let dir = tempfile::tempdir().unwrap();
        let config = startup_config(dir.path().join("store.db"));
        prepare_service_restore(&config, false);
        let handler = restore_handler();
        let idle = || Reply::Response(json!({"op":"restore.active"}));
        let mut busy: Option<(std::sync::mpsc::Sender<()>, crate::catalog_consumer::Worker)> = None;
        restore_peer::exercise_at(
            Some(&config.store_path),
            true,
            true,
            vec![
                get_run(error("unknown_control_op")),
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Response(json!({"op":"restore.active", "run":RUN}))),
                get_run(error("run_unknown")),
                get_active(idle()),
                get_run(run_report(RUN, "finished")),
                get_active(idle()),
                restart(error("restart_refused")),
                restart(Reply::Response(
                    json!({"op":"module.restart_self", "state":"scheduled"}),
                )),
            ],
            |index| {
                if index == 5 {
                    let (resume, worker) = busy.take().unwrap();
                    resume.send(()).unwrap();
                    drop(worker);
                }
                let module = restore_module(&handler);
                let store = module.rt.store();
                assert!(matches!(
                    store.restore_hold(),
                    basal_core::RestoreHold::Held(_)
                ));
                assert!(
                    store
                        .read(restore_at_rest::pending_tasks)
                        .unwrap()
                        .is_empty()
                );
                assert_eq!(
                    restore_at_rest::review::read_store(store)
                        .unwrap()
                        .is_none(),
                    index >= 7
                );
                if index == 4 {
                    // The held Catalog worker owns its handoff while this write is parked.
                    let (entered, entered_write) = std::sync::mpsc::channel();
                    let (resume, resume_write) = std::sync::mpsc::channel();
                    store.on_next_write_for_test(move || {
                        entered.send(()).unwrap();
                        resume_write.recv_timeout(Duration::from_secs(10)).unwrap();
                    });
                    let worker = crate::catalog_consumer::Worker::start(
                        &module,
                        Arc::new(StartupProbe::default()),
                        None,
                    );
                    entered_write.recv_timeout(Duration::from_secs(10)).unwrap();
                    busy = Some((resume, worker));
                }
            },
            async |handle| {
                start_restore_handler(&handler, handle);
                assert!(restore_peer::join_job(handler.restore_service.get().unwrap()).await);
                handler.shutdown().await;
            },
        )
        .await;

        let reopened = restore_handler();
        restore_peer::exercise_at(
            Some(&config.store_path),
            true,
            true,
            vec![],
            |_| unreachable!(),
            async |handle| {
                start_restore_handler(&reopened, handle);
                let module = restore_module(&reopened);
                let store = module.rt.store();
                assert!(matches!(
                    store.restore_hold(),
                    basal_core::RestoreHold::Absent
                ));
                assert!(store.opened_after_restore_release());
                assert!(
                    store
                        .read(restore_at_rest::pending_tasks)
                        .unwrap()
                        .is_empty()
                );
                drop(module);
                reopened.shutdown().await;
            },
        )
        .await;
    }

    #[tokio::test]
    async fn no_review_shutdown_joins_a_local_finish_without_requesting_restart() {
        use restore_peer::{RUN, Reply, get_active, get_run, run_report};

        let dir = tempfile::tempdir().unwrap();
        let config = startup_config(dir.path().join("store.db"));
        prepare_service_restore(&config, false);
        let handler = restore_handler();
        let (entered, entered_write) = tokio::sync::oneshot::channel();
        let (resume, resume_write) = std::sync::mpsc::channel();
        let mut park = Some(move || {
            entered.send(()).unwrap();
            resume_write.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        restore_peer::exercise_at(
            Some(&config.store_path),
            true,
            true,
            vec![
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Response(json!({"op":"restore.active"}))),
            ],
            |index| {
                if index == 1 {
                    restore_module(&handler)
                        .rt
                        .store()
                        .on_next_write_for_test(park.take().unwrap());
                }
            },
            async |handle| {
                start_restore_handler(&handler, handle);
                let module = restore_module(&handler);
                entered_write.await.unwrap();
                let mut shutdown = std::pin::pin!(handler.shutdown());
                tokio::select! {
                    biased;
                    _ = &mut shutdown => panic!("shutdown did not join the restore write"),
                    _ = std::future::ready(()) => {},
                }
                resume.send(()).unwrap();
                shutdown.await;
                assert!(
                    restore_at_rest::review::read_store(module.rt.store())
                        .unwrap()
                        .is_none()
                );
            },
        )
        .await;
    }

    #[tokio::test]
    async fn no_review_write_failure_keeps_the_hold_without_requesting_restart() {
        use restore_peer::{RUN, Reply, get_active, get_run, run_report};

        let dir = tempfile::tempdir().unwrap();
        let config = startup_config(dir.path().join("store.db"));
        prepare_service_restore(&config, false);
        let handler = restore_handler();
        let (entered, mut entered_write) = tokio::sync::oneshot::channel();
        let mut entered = Some(entered);
        restore_peer::exercise_at(
            Some(&config.store_path),
            true,
            true,
            vec![
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Response(json!({"op":"restore.active"}))),
            ],
            |index| {
                if index == 1 {
                    let module = restore_module(&handler);
                    let store = module.rt.store();
                    store
                        .write(|tx| {
                            tx.execute_batch(
                                "CREATE TRIGGER refuse_release BEFORE UPDATE ON meta
                                 WHEN NEW.key = 'restore.program_exclusions'
                                 BEGIN SELECT RAISE(ABORT, 'fixture rejects restore release'); END;",
                            )?;
                            Ok(())
                        })
                        .unwrap();
                    let entered = entered.take().unwrap();
                    store.on_next_write_for_test(move || entered.send(()).unwrap());
                }
            },
            async |handle| {
                start_restore_handler(&handler, handle);
                assert!(restore_peer::join_job(handler.restore_service.get().unwrap()).await);
                entered_write.try_recv().expect("the job attempted a write");
                let module = restore_module(&handler);
                assert_eq!(
                    restore_at_rest::review::read_store(module.rt.store())
                        .unwrap()
                        .unwrap()
                        .run_id(),
                    RUN
                );
                drop(module);
                handler.shutdown().await;
            },
        )
        .await;
    }

    fn seed_startup_work(store: &Store, copied_work: bool) {
        let manifest = json!({
            "id":"old-flow", "version":1, "purpose":"Run recovery", "explanation":"Startup fixture",
            "trigger":{"events":[{"module":"source","name":"changed","version":1}]},
        })
        .to_string();
        let hash = basal_core::ids::code_hash("return 1;", &manifest);
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,created_at,owner,approved_version,first_approved_at)
                 VALUES('old-flow',1,'agent-a',1,1);",
            )?;
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at)
                 VALUES('old-flow',1,?1,?2,'return 1;','operator','test','approved',1,1)",
                rusqlite::params![hash.as_slice(), manifest],
            )?;
            tx.execute(
                "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
                 VALUES(1,'old-flow',1,?1,'return 1;',?2)",
                rusqlite::params![hash.as_slice(), manifest],
            )?;
            tx.execute_batch(
                "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                     trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,
                     deadline_ms,self_input,params_input,grant_guards,end_instance)
                 VALUES('old-run','old-flow',1,1,'event:test.run','event','{}',0,1,1,1,1,0,500000,'null','{}','[]',0);
                 INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
                 VALUES('old-flow','event:test.run',0,'old-run',1);",
            )?;
            if !copied_work {
                return Ok(());
            }
            tx.execute_batch(
                "INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,charged,args)
                 VALUES('flow','old-run',0,1,1,1,'{\"kept\":true}');
                 INSERT INTO outbox(at,kind,flow_id,body) VALUES
                    (1,'secret.revoke_flow_grants','old-flow','{\"version\":1,\"request\":{\"flow_install_id\":\"former-install\",\"flow_version\":1}}'),
                    (1,'secret.flow_install_status','old-flow','{}'),
                    (1,'flow.owner_notice','old-flow','{}'),
                    (1,'refusal_committed','old-flow','{}');
                 INSERT INTO flows(flow_id,created_at,owner,package) VALUES('old-template',1,'agent-a','templates');
                 INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version,seq)
                 VALUES('old-template','{}','[]',9000,1,1);
                 INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
                 VALUES('old-template',1,'flow_instance_created','{}',1);
                 INSERT INTO flow_version_event_outbox(position,flow_id,version,seq,body,retry_at)
                 VALUES(1,'old-flow',1,1,'{}',1);
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                 VALUES('old-flow','provider','a','test',1,'old-run',1,'polling',1,1);
                 INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,
                     attempt,install_id,send_result,request_id,request,provider)
                 VALUES('old-card','old-flow',1,zeroblob(32),'operator','{}','pending',1,
                     1,'old-install','filed','provider-card','{}','approvals');
                 INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,
                     elicitation_id,revision,raised_revision)
                 VALUES('old-decision','reenable','old-flow',1,1,'{}','open',1,'provider-decision',3,3);
                 INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES('old-package',1,'return 1;','{}',zeroblob(32),1);
                 INSERT INTO package_approvals(package,version,code_hash) VALUES('old-package',1,zeroblob(32));
                 INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,
                     send_result,request_id,request,provider)
                 VALUES('old-package',1,'old-package-card',zeroblob(32),'operator','{}','pending',1,
                     'filed','provider-package','{}','approvals');
                 INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
                     intent_seq,state,created_at,send_result,request_id,request,provider)
                 VALUES('old-flow',1,1,'old-copy-card','ensure',zeroblob(32),'copy-install',1,'pending',1,
                     'filed','provider-copy','{}','approvals');
                 INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES('moving','frozen','prepared',1);
                 INSERT INTO codemode_scopes(run_id,request,opened)
                 VALUES('copied-program','{\"run_id\":\"copied-program\",\"expires_at_ms\":9999999}',
                     '{\"scope\":{\"epoch\":7},\"expires_at_ms\":9999999}');",
            )?;
            Ok(())
        }).unwrap();
    }

    fn startup_rows(store: &Store) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
        store
            .read(|conn| {
                [
                    "flows",
                    "live_runs",
                    "run_history",
                    "classify_costs",
                    "outbox",
                    "template_instances",
                    "template_event_outbox",
                    "flow_version_event_outbox",
                    "flow_grant_losses",
                    "install_cards",
                    "decision_cards",
                    "package_approvals",
                    "package_cards",
                    "catalog_copy_cards",
                    "agent_move_holds",
                    "codemode_scopes",
                ]
                .into_iter()
                .map(|table| {
                    let mut stmt = conn.prepare(&format!("SELECT * FROM {table}"))?;
                    let columns = stmt.column_count();
                    Ok(stmt
                        .query_map([], |row| (0..columns).map(|pos| row.get(pos)).collect())?
                        .collect::<rusqlite::Result<_>>()?)
                })
                .collect()
            })
            .unwrap()
    }

    async fn request_route(
        harness: &mut ModuleHarness,
        channel: u16,
        target: RouteTarget,
        principal: Principal,
        scope: Option<ScopeStamp>,
    ) -> RouteHandle {
        let mut bind = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            target,
            BindIdentity::new("ck", "held-request-guard"),
        )
        .with_principal(principal);
        bind.scope = scope;
        harness.bind_route(bind).await
    }

    async fn request_reply(
        harness: &mut ModuleHarness,
        route: RouteHandle,
        body: Value,
    ) -> (FrameType, Value) {
        let corr = harness
            .send_request(route, serde_json::to_vec(&body).unwrap())
            .await;
        let frame = harness.read_reply(route, corr).await;
        (
            frame.header.ty,
            serde_json::from_slice(&frame.body).unwrap(),
        )
    }

    async fn assert_request_refused(
        harness: &mut ModuleHarness,
        route: RouteHandle,
        body: Value,
        code: &str,
    ) {
        let (kind, reply) = request_reply(harness, route, body.clone()).await;
        assert_eq!(kind, FrameType::Error, "{body}: {reply}");
        assert_eq!(reply["code"], code, "{body}: {reply}");
        if code == "restore_pending" {
            assert_eq!(reply["detail"]["retryable"], true, "{body}: {reply}");
        }
    }

    fn reserved(module_id: &str) -> Principal {
        Principal::Reserved {
            module_id: module_id.into(),
        }
    }

    fn request_head() -> ScopeStamp {
        ScopeStamp::new(
            reserved(caller::CORE_MODULE),
            "head-session",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )
        .with_attributes(
            subc_protocol::scope::ScopeAttributes::new().with_agent_id(Some("agent-a".into())),
        )
        .with_owner_authorized(true)
    }

    #[tokio::test]
    async fn held_requests_refuse_at_service_and_direct_entries_without_effects() {
        let dir = basal_testkit::harness::scratch("held-requests");
        let config = startup_config(dir.join("store.db"));
        let store = backup_store(&config, &dir);
        seed_startup_work(&store, false);
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at)
                 VALUES('reserved:broca','cached-flow','agent-a','{\"Ok\":{\"old_reply\":true}}',1)",
            )?;
            Ok(())
        }).unwrap();
        prepare_restore(&store);
        drop(store);

        let probe = Arc::new(StartupProbe::default());
        let module = Arc::new(Module::start(config, probe.hosts(), probe.clone()).unwrap());
        let store = module.rt.store();
        let before = store.write_transactions_for_test();
        let handler = BasalHandler::ready_test(module.clone());
        let mut harness = ModuleHarness::start(|_| handler, []).await;
        let management = RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        };
        let operator_route = request_route(
            &mut harness,
            1,
            management.clone(),
            reserved("callosum"),
            None,
        )
        .await;
        let caller = Caller::Operator;
        // Agent Coordination must keep the saved automation settings and retry
        // after review. Record both operations under its actual caller role.
        let coordination = request_route(
            &mut harness,
            9,
            management.clone(),
            reserved(caller::CORE_MODULE),
            None,
        )
        .await;
        let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
        let mut exchanges = Vec::new();
        for name in ["register-first-persona.json", "ensure-alfonso.json"] {
            let mut request: Value = serde_json::from_slice(
                &std::fs::read(vectors.join("package-persona-v1").join(name)).unwrap(),
            )
            .unwrap();
            request.as_object_mut().unwrap().remove("reply").unwrap();
            let (kind, error) = request_reply(&mut harness, coordination, request.clone()).await;
            assert_eq!(kind, FrameType::Error);
            assert_eq!(error["code"], "restore_pending");
            assert_eq!(error["detail"]["retryable"], true);
            exchanges.push(json!({"request":request,"error":error}));
        }
        let path = vectors.join("restore-pending-v1.json");
        let recording = serde_json::to_string_pretty(&exchanges).unwrap() + "\n";
        if std::env::var_os("BASAL_CAPTURE_RESTORE_PENDING").is_some() {
            std::fs::write(&path, &recording).unwrap();
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), recording);
        for &(method, _, _) in crate::manifest::OPERATIONS {
            if matches!(
                method,
                "flow.overview"
                    | "flow.details"
                    | "flow.overview_watch"
                    | "flow.health"
                    | "restore.here"
            ) {
                continue;
            }
            let params = json!({"flow_id":"old-flow"});
            assert_eq!(
                module
                    .handle(&caller, method, params.clone())
                    .unwrap_err()
                    .code,
                "restore_pending",
                "{method}"
            );
            assert_request_refused(
                &mut harness,
                operator_route,
                json!({"method":method,"params":params}),
                "restore_pending",
            )
            .await;
        }
        for method in ["flow.this_does_not_exist", "restore.here"] {
            let code = if method == "restore.here" {
                "not_permitted"
            } else {
                "unknown_method"
            };
            assert_eq!(
                module.handle(&caller, method, json!({})).unwrap_err().code,
                code
            );
            assert_request_refused(
                &mut harness,
                operator_route,
                json!({"method":method,"params":{}}),
                code,
            )
            .await;
        }
        assert_eq!(
            module
                .file_package_card("old-package", 1, &[0; 32], false)
                .unwrap_err()
                .code,
            "restore_pending"
        );

        let internal = |service_id: &str| RouteTarget::InternalService {
            module_id: "basal".into(),
            service_id: service_id.into(),
        };
        let catalog = request_route(
            &mut harness,
            2,
            internal(basal_host::catalog_consumer::SERVICE_ID),
            reserved("entorhinal"),
            None,
        )
        .await;
        for method in ["catalog_consumer.check", "catalog_consumer.prefetch"] {
            assert_request_refused(
                &mut harness,
                catalog,
                json!({"method":method,"params":{}}),
                "invalid_params",
            )
            .await;
        }
        let agent_data = internal(cortexkit_role_agent_data::SERVICE_ID);
        let admitted = request_route(
            &mut harness,
            3,
            agent_data.clone(),
            reserved("entorhinal"),
            None,
        )
        .await;
        let forbidden =
            request_route(&mut harness, 4, agent_data, reserved("callosum"), None).await;
        let describe = json!({"method":"agent_data.describe","params":{}});
        use cortexkit_role_agent_data::errors::RefusalCode;
        assert_request_refused(
            &mut harness,
            admitted,
            describe.clone(),
            RefusalCode::Unavailable.as_str(),
        )
        .await;
        assert_request_refused(
            &mut harness,
            forbidden,
            describe,
            RefusalCode::CallerForbidden.as_str(),
        )
        .await;
        assert_eq!(
            module
                .agent_data
                .handle(&module.rt, "agent_data.describe", &json!({}))
                .unwrap_err()
                .code,
            RefusalCode::Unavailable
        );

        let tools = RouteTarget::ToolProvider {
            module_id: "basal".into(),
        };
        let tool_route = request_route(
            &mut harness,
            5,
            tools.clone(),
            reserved("broca"),
            Some(request_head()),
        )
        .await;
        let context = crate::tool::Context {
            principal: reserved("broca"),
            scope: Some(request_head()),
            bind_identity: BindIdentity::new("ck", "held-request-guard"),
            call_mode: cortexkit_role_tool_provider::CallMode::Classic,
            consumer_capabilities: None,
        };
        for action in ["disable", "events", "install", "unknown"] {
            let body = json!({"name":"flow","arguments":{"action":action,"flow_id":"old-flow"},"call_key":"cached-flow"});
            let request = serde_json::from_value(body.clone()).unwrap();
            assert_eq!(
                module
                    .handle_tool(&context, request, Duration::ZERO)
                    .unwrap_err()
                    .code,
                "restore_pending"
            );
            assert_request_refused(&mut harness, tool_route, body, "restore_pending").await;
        }
        let program_scope = ScopeStamp::new(
            reserved(caller::CORE_MODULE),
            "program-scope",
            1,
            subc_protocol::scope::ScopeKind::Ephemeral,
        )
        .with_attributes(
            subc_protocol::scope::ScopeAttributes::new()
                .with_agent_id(Some("agent-a".into()))
                .with_run_id(Some("new-program".into())),
        )
        .with_owner_authorized(true);
        let program_route = request_route(
            &mut harness,
            6,
            tools,
            reserved("basal"),
            Some(program_scope),
        )
        .await;
        assert_request_refused(
            &mut harness,
            program_route,
            json!({"name":"flow","arguments":{"action":"install"}}),
            "restore_pending",
        )
        .await;

        assert_eq!(store.write_transactions_for_test(), before);
        assert_eq!(*lock(&probe.0), Vec::<&str>::new());

        let local = request_route(&mut harness, 7, management, Principal::Direct, None).await;
        let (kind, reply) = request_reply(
            &mut harness,
            local,
            json!({"method":"restore.here","params":{}}),
        )
        .await;
        assert_eq!(kind, FrameType::Response);
        assert!(reply["here_now"].is_array());
        for (method, params) in [
            ("flow.overview", json!({})),
            ("flow.details", json!({"flow_id":"old-flow"})),
            ("flow.health", json!({})),
        ] {
            assert_eq!(
                request_reply(
                    &mut harness,
                    operator_route,
                    json!({"method":method,"params":params})
                )
                .await
                .0,
                FrameType::Response,
                "{method}"
            );
        }
        let corr = harness
            .send_request(
                operator_route,
                br#"{"method":"flow.overview_watch","params":{}}"#.to_vec(),
            )
            .await;
        let frame = harness.next_frame().await.unwrap();
        assert_eq!(frame.header.corr, corr);
        assert_eq!(frame.header.ty, FrameType::StreamData);
        let frame: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(frame["body"]["flows"][0]["flow_id"], "old-flow");
        assert_eq!(frame["body"]["flows"][0]["allowed_actions"], json!([]));
    }

    struct DisplayProbe {
        writes: tokio::sync::mpsc::UnboundedSender<Value>,
        scope_gate: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Transport for DisplayProbe {
        fn catalog(&self) -> Result<Value, WireError> {
            Ok(json!({"modules":[]}))
        }

        fn cached_catalog_snapshot(
            &self,
        ) -> Option<Arc<basal_host::catalog_snapshot::CatalogSnapshot>> {
            Some(basal_host::catalog_snapshot::CatalogSnapshot::from_value(json!({"modules":[{
                "module_id":"display-probe","capabilities":{"provides":[cortexkit_role_tool_display::TOOL_DISPLAY_CAPABILITY]}
            }]})).unwrap())
        }

        fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
            assert_eq!(op, "codemode.run_scope.open");
            lock(&self.scope_gate)
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
            Err(WireError::Refused {
                code: "fixture_refusal".into(),
                message: "fixture ends the new program".into(),
            })
        }

        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("the fixture has no provider tools")
        }

        fn display_write(&self, module: &str, arguments: Value) -> Result<Value, WireError> {
            assert_eq!(module, "display-probe");
            let write: cortexkit_role_tool_display::DisplayWrite =
                serde_json::from_value(arguments.clone()).unwrap();
            let bytes = cortexkit_role_tool_display::canonical_body(&write.body).unwrap();
            self.writes.send(arguments).unwrap();
            Ok(serde_json::to_value(write.write_outcome(None, &bytes).unwrap()).unwrap())
        }
    }

    #[tokio::test]
    async fn held_requests_display_only_ordinary_misses_and_new_programs() {
        use cortexkit_role_tool_provider::views::ViewTool;
        let pin = |tool: cortexkit_role_tool_provider::catalog::CatalogTool| {
            ViewTool::new(tool.name, tool.input_schema, tool.semantics)
                .schema_pin()
                .unwrap()
        };
        let codemode_pin = pin(crate::tool::catalog_tool());
        let flow_pin = pin(crate::flow_tool::catalog_tool());
        let dir = basal_testkit::harness::scratch("held-requests-display");
        let config = startup_config(dir.join("store.db"));
        let store = backup_store(&config, &dir);
        let copied = crate::codemode::run_id("agent-a", "copied-key");
        let pruned = crate::codemode::run_id("agent-a", "ordinary-pruned");
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO codemode_scopes(run_id,request) VALUES(?1,'{}')",
                    [&copied],
                )?;
                tx.execute(
                    "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES(?1,1)",
                    [&pruned],
                )?;
                Ok(())
            })
            .unwrap();
        prepare_restore(&store);
        drop(store);

        let (writes, mut display_writes) = tokio::sync::mpsc::unbounded_channel();
        let (end_scope_open, scope_gate) = std::sync::mpsc::channel();
        let probe = Arc::new(StartupProbe::default());
        let mut hosts = probe.hosts();
        hosts.transport = Arc::new(DisplayProbe {
            writes,
            scope_gate: Mutex::new(scope_gate),
        });
        let module = Arc::new(Module::start(config, hosts, probe.clone()).unwrap());
        let handler = BasalHandler::ready_test(module.clone()).with_tool_foreground(Duration::ZERO);
        let publisher = handler.display.clone();
        let mut harness = ModuleHarness::start(|_| handler, []).await;
        let route = request_route(
            &mut harness,
            1,
            RouteTarget::ToolProvider {
                module_id: "basal".into(),
            },
            reserved("broca"),
            Some(request_head()),
        )
        .await;
        let program = |key| json!({"name":"codemode","schema_pin":codemode_pin,"call_key":key,"arguments":{"code":"return 42;"}});
        let read = |key, id: &str| json!({"name":"codemode","schema_pin":codemode_pin,"call_key":key,"arguments":{"run_id":id}});
        let flow = json!({"name":"flow","schema_pin":flow_pin,"call_key":"flow-try","arguments":{"action":"list"}});
        let store = module.rt.store();
        let before = store.write_transactions_for_test();
        for (request, code) in [
            (flow, "restore_pending"),
            (program("copied-key"), "unknown_run"),
            (read("copied-read", &copied), "run_not_found"),
        ] {
            let decoded = serde_json::from_value(request.clone()).unwrap();
            assert!(crate::display::Call::new(&reserved("broca"), &decoded).is_some());
            assert_request_refused(&mut harness, route, request, code).await;
            assert_eq!(
                publisher.submissions(),
                (0, 0),
                "no record or deferred observer"
            );
        }
        assert_eq!(store.write_transactions_for_test(), before);
        assert_eq!(*lock(&probe.0), Vec::<&str>::new());

        for (request, code, key) in [
            (program("ordinary-pruned"), "unknown_run", "ordinary-pruned"),
            (
                read("ordinary-missing", "unknown-id"),
                "run_not_found",
                "ordinary-missing",
            ),
        ] {
            assert_request_refused(&mut harness, route, request, code).await;
            let record = tokio::time::timeout(Duration::from_secs(20), display_writes.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(record["call_key"], key);
            assert_eq!(record["kind"], "record");
        }
        let (kind, reply) = request_reply(&mut harness, route, program("new-key")).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(reply["status"], "running");
        let record = tokio::time::timeout(Duration::from_secs(20), display_writes.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record["call_key"], "new-key");
        assert_eq!(record["kind"], "record");
        assert_eq!(publisher.submissions(), (2, 1));
        end_scope_open.send(()).unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(20), display_writes.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion["call_key"], "new-key");
        assert_eq!(completion["kind"], "completion");
    }

    #[tokio::test]
    async fn exchanged_tool_answers_are_read_only_until_retention_forgets_them() {
        use basal_core::exchanged_requests::{Identity, insert};
        use cortexkit_role_tool_provider::views::ViewTool;

        let dir = basal_testkit::harness::scratch("exchanged-tool-answers");
        let config = startup_config(dir.join("store.db"));
        let clock = config.runtime.clock.clone();
        let (writes, mut display_writes) = tokio::sync::mpsc::unbounded_channel();
        let (_end_scope_open, scope_gate) = std::sync::mpsc::channel();
        let probe = Arc::new(StartupProbe::default());
        let mut hosts = probe.hosts();
        hosts.transport = Arc::new(DisplayProbe {
            writes,
            scope_gate: Mutex::new(scope_gate),
        });
        let module = Arc::new(Module::start(config, hosts, probe.clone()).unwrap());
        let store = module.rt.store();
        let program_id = crate::codemode::run_id("agent-a", "carried-program");
        let expires_at = clock.now_ms() + 1;
        store
            .write(|tx| {
                for (identity, until) in [
                    (Identity::FlowCall { carrier: "reserved:broca", call_key: "carried-flow" }, expires_at),
                    (Identity::FlowCall { carrier: "reserved:broca", call_key: "local-flow" }, expires_at),
                    (Identity::ProgramCall { carrier: "reserved:broca", call_key: "carried-program" }, expires_at),
                    (Identity::ProgramRun { run_id: &program_id }, expires_at + 1),
                ] {
                    insert(tx, identity.kind(), identity.digest(), until)?;
                }
                tx.execute(
                    "INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at)
                     VALUES('reserved:broca','local-flow','agent-a','{\"Ok\":{\"old_reply\":true}}',?1)",
                    [clock.now_ms()],
                )?;
                Ok(())
            })
            .unwrap();
        let handler = BasalHandler::ready_test(module.clone());
        let publisher = handler.display.clone();
        let mut harness = ModuleHarness::start(|_| handler, []).await;
        let tools = RouteTarget::ToolProvider {
            module_id: "basal".into(),
        };
        let broca = request_route(
            &mut harness,
            1,
            tools.clone(),
            reserved("broca"),
            Some(request_head()),
        )
        .await;
        let other = request_route(
            &mut harness,
            2,
            tools,
            reserved("other-carrier"),
            Some(request_head()),
        )
        .await;
        let pin = |tool: cortexkit_role_tool_provider::catalog::CatalogTool| {
            ViewTool::new(tool.name, tool.input_schema, tool.semantics)
                .schema_pin()
                .unwrap()
        };
        let flow_pin = pin(crate::flow_tool::catalog_tool());
        let program_pin = pin(crate::tool::catalog_tool());
        let flow = |key| json!({"name":"flow","schema_pin":flow_pin,"call_key":key,"arguments":{"action":"list"}});
        let program = || json!({"name":"codemode","schema_pin":program_pin,"call_key":"carried-program","arguments":{"code":"return 42;"}});
        let before = store.write_transactions_for_test();
        let host_calls_before = lock(&probe.0).len();
        for now in [expires_at - 1, expires_at] {
            clock.set(now);
            for (request, subject) in [(flow("carried-flow"), "call"), (program(), "program")] {
                let decoded = serde_json::from_value(request.clone()).unwrap();
                assert!(crate::display::Call::new(&reserved("broca"), &decoded).is_some());
                let (kind, error) = request_reply(&mut harness, broca, request).await;
                assert_eq!(kind, FrameType::Error, "{subject} retry: {error}");
                assert_eq!(error["code"], "outcome_unknown");
                assert_eq!(
                    error["message"],
                    format!(
                        "This {subject} was accepted before Automations' data was exchanged in a restore. It isn't known how it ended. It won't be run again. Check where it was sent whether it took effect."
                    )
                );
                assert!(error["detail"]["retryable"].is_null());
            }
            for key in ["carried-flow", "local-flow"] {
                let withdraw = json!({"name":"tool.withdraw","arguments":{"call_key":key}});
                assert_eq!(
                    request_reply(&mut harness, broca, withdraw).await,
                    (FrameType::Response, json!({"answer":"unknown_call"}))
                );
            }
        }
        assert_eq!(publisher.submissions(), (0, 0));
        assert_eq!(store.write_transactions_for_test(), before);
        assert!(display_writes.try_recv().is_err());
        assert_eq!(lock(&probe.0).len(), host_calls_before);

        let local = (FrameType::Response, json!({"old_reply":true}));
        assert_eq!(
            request_reply(&mut harness, broca, flow("local-flow")).await,
            local
        );
        assert_eq!(
            request_reply(&mut harness, other, flow("carried-flow"))
                .await
                .0,
            FrameType::Response
        );
        module.rt.enforce_deadlines().unwrap();

        let after_pass = store.write_transactions_for_test();
        assert_request_refused(&mut harness, broca, program(), "outcome_unknown").await;
        assert_eq!(
            request_reply(&mut harness, broca, flow("local-flow")).await,
            local
        );
        assert_eq!(store.write_transactions_for_test(), after_pass);
        assert_eq!(
            request_reply(&mut harness, broca, flow("carried-flow"))
                .await
                .0,
            FrameType::Response
        );
        assert_eq!(store.write_transactions_for_test(), after_pass + 2);
    }

    #[tokio::test]
    async fn held_startup_serves_without_recovering_copied_work() {
        let dir = basal_testkit::harness::scratch("serve-held-start");
        let data = dir.join("data");
        let config = startup_config(data.join("store.db"));
        let store = backup_store(&config, &data);
        seed_startup_work(&store, true);
        prepare_restore(&store);
        let original_id = store.store_id().to_owned();
        let rows = startup_rows(&store);
        assert!(
            rows[1].is_empty(),
            "preparation must stop the copied live run"
        );
        drop(store);

        let mut serving_id = None;
        for retry in [true, false] {
            let probe = Arc::new(StartupProbe::default());
            let handler = BasalHandler::new(
                Box::new(startup_config),
                Box::new({
                    let probe = probe.clone();
                    move || probe.hosts()
                }),
            )
            .with_ready_hosts(Box::new({
                let probe = probe.clone();
                move || probe.record("adapter polling started")
            }));
            let ids = Arc::new(Mutex::new(Vec::new()));
            let handler = handler
                .with_store_initializer(Box::new({
                    let ids = ids.clone();
                    move |store, recovered| {
                        assert!(recovered.is_none());
                        let mut ids = lock(&ids);
                        ids.push(store.store_id().to_owned());
                        if retry && ids.len() == 1 {
                            return Err("test initializer retries once".into());
                        }
                        Ok(())
                    }
                }))
                .with_event_reader(probe.clone());

            handler.start_registration(Registration {
                path: config.store_path.clone(),
                machine: Some("local".into()),
                replacement: None,
            });
            let startup = lock(&handler.startup).take().unwrap();
            startup.join().unwrap();
            let module = {
                let phase = lock(&handler.phase);
                let Phase::Ready(module) = &*phase else {
                    panic!("a validated restore should serve");
                };
                module.clone()
            };
            assert!(matches!(handler.health().await.status, HealthStatus::Ok));
            assert!(!module.rt.uses_run_log());
            assert!(module.catalog_filer_sender().is_none());
            assert!(lock(&module.catalog_worker).is_some());
            assert!(lock(&module.catalog_use_worker).is_none());
            assert!(lock(&module.event_reader).is_some());
            assert!(config.store_path.with_extension("dry").is_dir());
            assert_eq!(
                module.engine.pass().unwrap(),
                crate::engine::PassReport::default()
            );
            {
                let ids = lock(&ids);
                assert_eq!(ids.len(), if retry { 2 } else { 1 });
                let id = serving_id.get_or_insert_with(|| ids[0].clone());
                assert_ne!(id.as_str(), original_id);
                assert!(ids.iter().all(|observed| observed == id));
            }

            let observer = module.engine.spawn_loop();
            let startup_calls = ["bus credential", "install generation", "status watch"];
            tokio::time::timeout(Duration::from_secs(5), async {
                while !startup_calls
                    .iter()
                    .all(|call| lock(&probe.0).contains(call))
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the held reader and Catalog worker should start");
            handler.shutdown().await;
            observer.join().unwrap();
            assert_eq!(startup_rows(module.rt.store()), rows);
            let calls = lock(&probe.0);
            assert!(
                calls
                    .iter()
                    .all(|call| startup_calls.contains(call) || *call == "blob read"),
                "unexpected startup traffic: {calls:?}"
            );
            assert!(!data.join("run-log").exists());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn held_startup_retention_prunes_programs_and_late_rows_without_flow_work_or_bus() {
        use basal_core::codemode::{retention::RETENTION_MS, store as programs};
        use rusqlite::OptionalExtension;

        let dir = basal_testkit::harness::scratch("serve-held-retention");
        let config = startup_config(dir.join("store.db"));
        let clock = config.runtime.clock.clone();
        let now = clock.now_ms();
        let store = backup_store(&config, &dir);
        seed_startup_work(&store, true);
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
                        VALUES('reserved:broca','{}','copied-result',?1)",
                    [now],
                )?;
                Ok(())
            })
            .unwrap();
        prepare_restore(&store);
        let copied = startup_rows(&store);
        drop(store);

        let probe = Arc::new(StartupProbe::default());
        let module = Module::start(config, probe.hosts(), probe.clone()).unwrap();
        let store = module.rt.store();
        assert!(lock(&module.event_reader).is_none());
        assert_eq!(module.rt.next_bus_event_at().unwrap(), None);
        let one_week = 7 * RETENTION_MS;
        let delay = |ms| Some(Duration::from_millis(ms as u64));
        assert_eq!(
            module.held_retention_parked_for_test(),
            (delay(one_week), 0)
        );

        store
            .write(|tx| {
                programs::insert_run(
                    tx,
                    &programs::NewRun {
                        run_id: "new-run",
                        agent_id: "agent-a",
                        program: "return 1;",
                        catalog: "[]",
                        catalog_digest: &"a".repeat(64),
                        description: None,
                        limits: "{}",
                        scope: "{}",
                        admitted_at: now,
                        deadline_ms: now + 100,
                    },
                    None,
                )?;
                Ok(())
            })
            .unwrap();
        module.codemode.supervisor().interrupt("new-run").unwrap();
        let run_due = RETENTION_MS + 1;
        assert_eq!(module.held_retention_parked_for_test(), (delay(run_due), 0));
        clock.advance(run_due);
        assert_eq!(
            module.held_retention_parked_for_test(),
            (delay(one_week - run_due), 1)
        );
        store
            .read(|conn| {
                let count = |table| {
                    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                        row.get::<_, i64>(0)
                    })
                };
                assert_eq!(count("codemode_runs")?, 0);
                assert_eq!(count("codemode_tombstones")?, 1);
                assert_eq!(count("codemode_late_results")?, 1);
                Ok(())
            })
            .unwrap();

        clock.set(now + one_week);
        assert_eq!(module.held_retention_parked_for_test(), (None, 2));
        store.read(|conn| {
            let through: Option<i64> = conn.query_row(
                "SELECT through_seq FROM codemode_late_acks WHERE custodian='reserved:broca'", [], |row| row.get(0),
            ).optional()?;
            assert_eq!(through, Some(1), "age deletion preserves cursor validity");
            let late: i64 = conn.query_row("SELECT count(*) FROM codemode_late_results", [], |row| row.get(0))?;
            assert_eq!(late, 0);
            Ok(())
        }).unwrap();
        assert_eq!(
            module.engine.pass().unwrap(),
            crate::engine::PassReport::default()
        );
        assert_eq!(module.rt.next_bus_event_at().unwrap(), None);
        assert_eq!(startup_rows(store), copied);
        assert!(lock(&probe.0).is_empty());
        drop(module);
        // Shutdown joins the now-indefinitely parked worker and frees the lease.
        drop(
            Store::open_serving(dir.join("store.db"), basal_core::Durability::throwaway()).unwrap(),
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn held_startup_accepts_an_empty_restore() {
        let dir = basal_testkit::harness::scratch("empty-held-start");
        let mut config = startup_config(dir.join("store.db"));
        config.pool.warm_spares = 1;
        let store = backup_store(&config, &dir);
        prepare_restore(&store);
        drop(store);
        let probe = Arc::new(StartupProbe::default());
        let mut calls = 0;
        let module =
            Module::start_with_store(config, probe.hosts(), probe.clone(), |_, recovered| {
                assert!(recovered.is_none());
                calls += 1;
                Ok(())
            })
            .expect("an empty held restore starts without flow recovery");
        assert_eq!(calls, 1);
        drop(module);
        assert!(lock(&probe.0).is_empty());
        assert!(!dir.join("run-log").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    const MAIL_MACHINE: &str = "01010101010101010101010101010101";
    const MAIL_ASSIGNMENT: &str = "restored-mail";

    struct RestoreMailPeer {
        catalog: Arc<basal_host::catalog_snapshot::CatalogSnapshot>,
        requests: tokio::sync::mpsc::UnboundedSender<(String, Value)>,
    }

    impl Transport for RestoreMailPeer {
        fn cached_catalog_snapshot(
            &self,
        ) -> Option<Arc<basal_host::catalog_snapshot::CatalogSnapshot>> {
            Some(self.catalog.clone())
        }

        fn catalog(&self) -> Result<Value, WireError> {
            Ok(json!({"modules":[]}))
        }

        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            Err(WireError::NeverSent("restore mail peer".into()))
        }

        fn management_with_timeout(
            &self,
            module: &str,
            method: &str,
            params: Value,
            _: Duration,
        ) -> Result<Value, WireError> {
            if method.starts_with("mail.") || method.starts_with("mail_notice.") {
                self.requests.send((method.into(), params)).unwrap();
            }
            match (module, method) {
                ("entorhinal", "mail.active") => Ok(json!({"assignments":[{
                    "assignment_id":MAIL_ASSIGNMENT, "agent_id":"owner", "source":"gmail",
                    "computer_id":MAIL_MACHINE, "module_id":"plexus",
                    "address":"mail@example.test", "revision":"7"
                }], "residence_revision":"12", "log_position":"42", "sync_state":"current"})),
                ("plexus", "mail.next_batch") => {
                    Ok(json!({"outcome":"nothing", "position":"source-position", "more":false}))
                }
                _ => Err(WireError::NeverSent(format!(
                    "no stand-in for {module}.{method}"
                ))),
            }
        }

        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            Err(WireError::NeverSent("restore mail peer".into()))
        }
    }

    #[tokio::test]
    async fn held_startup_keeps_mail_silent_until_ordinary_start_with_null_position() {
        use basal_core::mail_notices::{AssignmentIdentity, Record, Records, Source};
        use basal_host::catalog_snapshot::CatalogSnapshot;
        use basal_host::core_identity::CORE_MODULE;

        let dir = tempfile::tempdir().unwrap();
        let config = startup_config(dir.path().join("store.db"));
        let store = backup_store(&config, dir.path());
        let mut copied = Record::live(
            AssignmentIdentity {
                assignment_id: MAIL_ASSIGNMENT.into(),
                agent_id: "owner".into(),
                source: Source::Gmail,
                computer_id: MAIL_MACHINE.into(),
                module_id: "plexus".into(),
            },
            7.into(),
        );
        copied.state.work_mut().unwrap().safe_position = Some("copied-position".into());
        let mut records = Records::default();
        records.load(&store).unwrap();
        records
            .commit(&store, copied, config.runtime.clock.now_ms())
            .unwrap();
        prepare_restore(&store);
        drop(store);

        let (requests, mut traffic) = tokio::sync::mpsc::unbounded_channel();
        let catalog = CatalogSnapshot::from_value(json!({"modules":[
            {"module_id":"entorhinal", "state":"running", "capabilities":{
                "provides":[crate::mail_port::REGISTRY_CAPABILITY]}},
            {"module_id":"plexus", "state":"running", "capabilities":{"provides":["mail-source/v1"]}},
            {"module_id":CORE_MODULE, "state":"running", "spawn":1, "capabilities":{
                "provides":[crate::mail_inbox::INBOX_CAPABILITY]}}
        ]}))
        .unwrap();
        let peer = Arc::new(RestoreMailPeer { catalog, requests });
        let start = || {
            let probe = Arc::new(StartupProbe::default());
            let handler = BasalHandler::new(
                Box::new(startup_config),
                Box::new({
                    let probe = probe.clone();
                    let peer = peer.clone();
                    move || Hosts {
                        transport: peer.clone(),
                        ..probe.hosts()
                    }
                }),
            )
            .with_event_reader(probe);
            handler.start_registration(Registration {
                path: config.store_path.clone(),
                machine: Some(MAIL_MACHINE.into()),
                replacement: None,
            });
            lock(&handler.startup).take().unwrap().join().unwrap();
            handler
        };

        let handler = start();
        let held = restore_module(&handler);
        assert!(lock(&held.event_reader).is_some());
        assert!(lock(&held.mail_worker).is_none());
        assert_eq!(
            restore_at_rest::finish(
                held.rt.store(),
                "startup-restore",
                restore_at_rest::FinishDecision::NoReview,
            )
            .unwrap(),
            restore_at_rest::FinishOutcome::Recorded { receipt: None },
        );
        drop(held);
        handler.shutdown().await;
        assert_eq!(
            traffic.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );

        let handler = start();
        assert!(lock(&restore_module(&handler).mail_worker).is_some());
        let (registry, (method, request)) = tokio::time::timeout(Duration::from_secs(5), async {
            (traffic.recv().await.unwrap(), traffic.recv().await.unwrap())
        })
        .await
        .expect("ordinary startup should consult the registry and local mail source");
        assert_eq!(registry, ("mail.active".into(), json!({})));
        assert_eq!(method, "mail.next_batch");
        assert_eq!(request["assignment_id"], MAIL_ASSIGNMENT);
        assert_eq!(request.get("accepted_position"), Some(&Value::Null));
        handler.shutdown().await;
    }

    #[test]
    fn held_startup_release_then_ordinary_start_ends_a_lost_run() {
        let dir = basal_testkit::harness::scratch("ordinary-start-after-release");
        let config = startup_config(dir.join("store.db"));
        let store = backup_store(&config, &dir);
        prepare_restore(&store);
        drop(store);
        let probe = Arc::new(StartupProbe::default());
        let held = Module::start(config.clone(), probe.hosts(), probe.clone()).unwrap();
        assert!(!held.rt.uses_run_log());
        let store = held.rt.store();
        let id = store.store_id().to_owned();
        assert_eq!(
            restore_at_rest::finish(
                store,
                "startup-restore",
                restore_at_rest::FinishDecision::NoReview
            )
            .unwrap(),
            restore_at_rest::FinishOutcome::Recorded { receipt: None },
        );
        drop(held);

        // A valid hold contains no live flow rows. Model work whose log is
        // lost when the store is ordinary again, after the release commit.
        let store = config.open_store().unwrap();
        seed_startup_work(&store, false);
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE live_runs SET history_lost=1 WHERE run_id='old-run'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        drop(store);
        let spawner = Arc::new(ProcessSpawner::new(&config.pool));
        let probe = Arc::new(StartupProbe::default());
        let mut calls = 0;
        let module =
            Module::start_with_store(config, probe.hosts(), spawner, |store, recovered| {
                assert!(recovered.is_some());
                assert_eq!(store.store_id(), id);
                calls += 1;
                Ok(())
            })
            .expect("ordinary start after release recovers");
        assert_eq!(calls, 1);
        assert!(module.rt.uses_run_log());
        assert_eq!(
            module.rt.run("old-run").unwrap().state,
            basal_core::model::RunState::Cancelled
        );
        module.rt.store().read(|conn| {
            let (state, history_lost): (String, i64) = conn.query_row(
                "SELECT flows.state, history_lost FROM flows JOIN run_history USING(flow_id) WHERE run_id='old-run'",
                [], |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((state.as_str(), history_lost), ("enabled", 1));
            Ok(())
        }).unwrap();
        let calls = lock(&probe.0);
        assert!(calls.contains(&"flow host attach"));
        assert!(calls.contains(&"consent attach"));
        drop(calls);
        drop(module);
        assert!(dir.join("run-log").is_dir());
        std::fs::remove_dir_all(dir).unwrap();
    }

    struct InstallTargetPeer {
        reads: tokio::sync::mpsc::UnboundedSender<()>,
        syncs: tokio::sync::mpsc::UnboundedSender<Value>,
    }

    impl Transport for InstallTargetPeer {
        fn catalog(&self) -> Result<Value, WireError> {
            Ok(json!({"modules":[]}))
        }

        fn management(&self, module: &str, method: &str, _: Value) -> Result<Value, WireError> {
            if (module, method) == ("entorhinal", "catalog.install_generation") {
                let _ = self.reads.send(());
                return Ok(json!({"generation":0,"ready":[],"active":null,"locked":[]}));
            }
            Err(WireError::NeverSent(format!(
                "no stand-in for {module}.{method}"
            )))
        }

        fn management_with_timeout(
            &self,
            module: &str,
            method: &str,
            params: Value,
            _: Duration,
        ) -> Result<Value, WireError> {
            match (module, method) {
                ("prefrontal", "agent.list") => Ok(json!({"agents":[{
                    "agent_id":"agent_0000000000000042",
                    "residence":{"machine_id":"local"},
                    "residence_state":"live"
                }]})),
                ("entorhinal", "catalog.use_sync") => {
                    let _ = self.syncs.send(params);
                    Ok(json!({"generation":0,"incarnation":"fixture","noop":true}))
                }
                _ => Err(WireError::NeverSent(format!(
                    "no stand-in for {module}.{method}"
                ))),
            }
        }

        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn serve_starts_catalog_consumer_and_reads_install_target() {
        let dir = basal_testkit::harness::scratch("serve-catalog-consumer");
        let (reads, mut read) = tokio::sync::mpsc::unbounded_channel();
        let (syncs, mut sync) = tokio::sync::mpsc::unbounded_channel();
        let transport = Arc::new(InstallTargetPeer { reads, syncs });
        let hosts_transport = transport.clone();
        let handler = BasalHandler::new(
            Box::new(|path| {
                let mut pool =
                    crate::pool::PoolConfig::new("unused", crate::process::WorkerLaunch::Plain);
                pool.warm_spares = 0;
                ModuleConfig {
                    dry_run: crate::dryrun::DryRunConfig::new(path.with_extension("dry")),
                    store_path: path,
                    durability: basal_core::Durability::throwaway(),
                    runtime: basal_core::Config::default(),
                    pool,
                    engine: Default::default(),
                }
            }),
            Box::new(move || Hosts {
                host: Arc::new(basal_host::mock::MockHost::new()),
                transport: hosts_transport.clone(),
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
        )
        .with_event_reader(transport);
        handler.start_registration(Registration {
            path: dir.join("data/store.db"),
            machine: Some("local".into()),
            replacement: None,
        });
        let first = tokio::time::timeout(Duration::from_secs(5), read.recv()).await;
        let first_sync = tokio::time::timeout(Duration::from_secs(5), sync.recv()).await;
        handler.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(
            first.expect("consumer must request the install target"),
            Some(())
        );
        assert_eq!(
            first_sync
                .expect("catalog use worker must sync after startup")
                .unwrap()["users"],
            json!([{"kind":"agent","id":"agent_0000000000000042"}])
        );
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use basal_host::transport::{Transport, WireError};

    struct ClosingTransport {
        runtime: basal_core::Runtime,
        closed: std::sync::atomic::AtomicBool,
    }
    impl Transport for ClosingTransport {
        fn shutdown(&self) {
            assert!(
                matches!(
                    self.runtime
                        .admit_trigger("unused", "shutdown", basal_proto::JsonText::null()),
                    Err(basal_core::CoreError::Unavailable(_))
                ),
                "execution must stop before transport closure can produce a rejected result"
            );
            self.closed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        fn catalog(&self) -> Result<Value, WireError> {
            unreachable!()
        }
        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            unreachable!()
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn connection_shutdown_stops_execution_before_closing_the_event_transport() {
        let dir = basal_testkit::harness::scratch("stop-before-close");
        let mut pool = crate::pool::PoolConfig::new("unused", crate::process::WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let module = Module::start(
            ModuleConfig {
                store_path: dir.join("store.db"),
                durability: basal_core::Durability::throwaway(),
                runtime: basal_core::Config {
                    install_gate: basal_core::InstallGate::Off,
                    ..Default::default()
                },
                pool: pool.clone(),
                engine: Default::default(),
                dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry")),
            },
            Hosts {
                host: Arc::new(basal_host::mock::MockHost::new()),
                transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            },
            Arc::new(ProcessSpawner::new(&pool)),
        )
        .unwrap();
        let transport = Arc::new(ClosingTransport {
            runtime: module.rt.clone(),
            closed: std::sync::atomic::AtomicBool::new(false),
        });
        let handler = BasalHandler::new(Box::new(|_| unreachable!()), Box::new(|| unreachable!()))
            .with_event_reader(transport.clone());
        *lock(&handler.phase) = Phase::Ready(Arc::new(module));
        handler.shutdown().await;
        assert!(transport.closed.load(std::sync::atomic::Ordering::Acquire));
        drop(handler);
        drop(transport);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
#[path = "serve_config_retry_tests.rs"]
mod config_retry_tests;

#[cfg(test)]
#[path = "restore_review_wiring_tests.rs"]
mod restore_review_wiring_tests;
