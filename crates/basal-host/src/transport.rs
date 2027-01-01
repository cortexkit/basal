//! Blocking consumer boundary. The runtime dispatches off its activation thread.
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use subc_client_rs::RouteHandle;
use subc_client_rs::consumer::{
    CallError, CallOptions, ConnectionState, ConsumerOptions, NotSentCause, OutcomeUnknownCause,
    RouteCloseDisposition, RouteEndReason, SubcConsumer,
};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::flow_scope::{ScopeAuthority, ScopeSession};
use crate::target_scope::LeaseUse;
use subc_protocol::scope::{
    ScopeEnd, ScopeEnded, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult, ScopeSelector,
};

/// How a call over the daemon failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    Typed(crate::flow_refusal::FlowRefusal),
    /// The local target authorizer did not permit a send while Catalog waits.
    CatalogWaiting,
    /// Provably never reached the target.
    NeverSent(String),
    /// Sent, and then the route closed or the connection failed before a
    /// reply: its outcome is unknown (`connection_lost`).
    Unknown(String),
    /// A scope close cut an in-flight request; even keyed mutations must reconcile.
    ScopeCut(String),
    /// Sent, and no reply came within the call's deadline: its outcome is
    /// unknown (`reply_timeout`).
    TimedOut(String),
    /// A reply came that could not be decoded, or named a disposition basal
    /// does not know: its outcome is unknown (`reply_unreadable`).
    Unreadable(String),
    Refused {
        code: String,
        message: String,
    },
    RefusedDetails {
        code: String,
        message: String,
        detail: Value,
    },
    /// The daemon or the module refused to open the route for a program's
    /// call, so the call was never sent.
    RouteRefused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
}

/// Plain words for people and agents. A refusal is given with its code; the
/// callers that can carry the code and detail separately read the fields.
impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused { code, message }
            | Self::RefusedDetails { code, message, .. }
            | Self::RouteRefused { code, message, .. } => write!(f, "refused ({code}): {message}"),
            Self::Typed(refusal) => write!(
                f,
                "refused ({}): {}",
                refusal.reason.as_str(),
                refusal
                    .message
                    .as_deref()
                    .unwrap_or_else(|| refusal.message())
            ),
            Self::NeverSent(message) => write!(f, "not sent: {message}"),
            Self::CatalogWaiting => write!(f, "not sent: awaiting local Catalog confirmation"),
            Self::Unknown(message) => write!(f, "outcome unknown: {message}"),
            Self::ScopeCut(message) => write!(f, "scope closed: {message}"),
            Self::TimedOut(message) => write!(f, "timed out: {message}"),
            Self::Unreadable(message) => write!(f, "unreadable reply: {message}"),
        }
    }
}

impl WireError {
    /// The refusal's machine-readable code, without inspecting its message.
    pub fn refusal_code(&self) -> Option<&str> {
        match self {
            Self::Refused { code, .. }
            | Self::RefusedDetails { code, .. }
            | Self::RouteRefused { code, .. } => Some(code),
            Self::Typed(refusal) => Some(refusal.reason.as_str()),
            _ => None,
        }
    }

    /// Why the call's outcome is unknown, or `None` when it provably never
    /// left or was answered with a refusal.
    pub fn unknown_reason(&self) -> Option<crate::UnknownReason> {
        use crate::UnknownReason;
        match self {
            Self::CatalogWaiting
            | Self::NeverSent(_)
            | Self::Refused { .. }
            | Self::RefusedDetails { .. }
            | Self::RouteRefused { .. }
            | Self::Typed(_) => None,
            Self::Unknown(_) | Self::ScopeCut(_) => Some(UnknownReason::ConnectionLost),
            Self::TimedOut(_) => Some(UnknownReason::ReplyTimeout),
            Self::Unreadable(_) => Some(UnknownReason::ReplyUnreadable),
        }
    }
}

/// Returns decoded provider payloads, not the management response envelope.
pub trait Transport: Send + Sync {
    /// Stop reconnecting and settle pending callers before joining module threads.
    /// Called on a blocking thread; transports without a connection need no work.
    fn shutdown(&self) {}

    /// Wake durable work when a catalog read observes a different generation.
    /// Registrations are additive. Owners should register once and use weak
    /// captures so notifications do not keep their state alive.
    fn on_catalog_change(&self, _notify: Arc<dyn Fn() + Send + Sync>) {}

    /// Read a caller's file under the invoking head or relay scope, never with
    /// basal's own file grants.
    fn flow_read_exact(
        &self,
        _scope: &subc_protocol::scope::ScopeSelector,
        _identity: &BindIdentity,
        _path: &str,
    ) -> Result<Value, WireError> {
        Err(WireError::NeverSent("scoped file reads unavailable".into()))
    }

    fn supports_flow_authority(&self) -> bool {
        false
    }
    fn flow_scope_session(&self) -> Option<ScopeSession> {
        None
    }
    fn publish_flow_scopes(
        &self,
        _session: ScopeSession,
        _records: Vec<ScopeRecord>,
        _ends: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        Err(WireError::NeverSent(
            "flow scope authority unavailable".into(),
        ))
    }
    fn set_target_authorizer(&self, _authorize: Arc<crate::target_scope::TargetAuthorizer>) {}
    /// Reads an accepted, configured target pin on this connection without I/O.
    fn retained_target_pin(
        &self,
        _session: ScopeSession,
        _run: &str,
        _agent: &str,
        _now: i64,
    ) -> Option<crate::target_scope::TargetScope> {
        None
    }
    fn flow_head_configured(&self, _key: &str) -> bool {
        true
    }
    /// Returns a route-table key for a targeted scope, never an unscoped fallback.
    fn target_flow(
        &self,
        _request: &crate::CallRequest,
        _call: &crate::target_scope::TargetCall,
    ) -> Result<String, WireError> {
        Err(WireError::NeverSent("target scopes unavailable".into()))
    }
    fn watch_run_scope(&self, _run: &str, _ended: Arc<RunScopeEnded>) {}
    /// Unlike the compatibility flow-call defaults, this read may never fall
    /// back to an unscoped management call.
    fn grant_would_ask(
        &self,
        _flow: &str,
        _route: &str,
        _agent: Option<&str>,
        _module: &str,
        _grant: &str,
    ) -> Result<bool, WireError> {
        Err(WireError::NeverSent(
            "scoped grant diagnostics unavailable".into(),
        ))
    }
    fn provider_ready(
        &self,
        _flow: &str,
        _module: &str,
        _action: &str,
    ) -> Result<(), crate::flow_refusal::FlowRefusal> {
        Ok(())
    }
    fn configure_flow(&self, _flow: &str, _scope: Option<crate::flow_scope::RegisteredScope>) {}
    fn retain_flow_routes(&self, _flow_id: &str, _live: &std::collections::HashSet<String>) {}
    fn management_for_flow(
        &self,
        _flow: &str,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        self.management(module, op, params)
    }
    fn tool_for_flow(
        &self,
        _flow: &str,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
    ) -> Result<Value, WireError> {
        self.tool(module, name, arguments, call_key)
    }
    fn tool_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        let _ = (run, module, name, arguments, call_key, options);
        Err(WireError::NeverSent(
            "run-scoped tool dispatch unavailable".into(),
        ))
    }
    /// Custody operations may reopen the run's tool route after reconnect, but
    /// never resend the tool call or fall back to an unscoped management route.
    /// They carry no top-level call key.
    fn role_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        arguments: Value,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        let _ = (run, module, name, arguments, options);
        Err(WireError::ScopeCut("run custody route unavailable".into()))
    }
    /// Asks `module` about one tool call of a program: sends `call`, a
    /// `transform.hook` request, and returns the answer. The route is the run's
    /// own for this module and purpose, opened at the first call. Opening it
    /// and the answer together take at most `options.reply_timeout`. A call
    /// that can't be sent that way is an error, and is never sent another way.
    fn hook_for_run(
        &self,
        run: &str,
        module: &str,
        call: Value,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        let _ = (run, module, call, options);
        Err(WireError::NeverSent(
            "run-scoped hook calls unavailable".into(),
        ))
    }
    fn catalog(&self) -> Result<Value, WireError>;
    /// Typed acquisition avoids rebuilding a whole JSON registry. The default
    /// adapts legacy test transports; the production transport reads directly.
    fn catalog_snapshot(&self) -> Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError> {
        crate::catalog_snapshot::CatalogSnapshot::from_value(self.catalog()?)
    }
    /// Return the current watch-fed catalog without making a daemon request.
    fn cached_catalog_snapshot(&self) -> Option<Arc<crate::catalog_snapshot::CatalogSnapshot>> {
        None
    }
    /// One fresh read after a module was missing from `seen`, when `seen`
    /// came from a shared cached copy that may lag a module's registration.
    /// `None` means a fresh read would show nothing new: `seen` was itself
    /// read for the caller, or the transport keeps no shared copy.
    fn refresh_catalog_snapshot(
        &self,
        _seen: &Arc<crate::catalog_snapshot::CatalogSnapshot>,
    ) -> Option<Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError>> {
        None
    }
    /// Whether the operator has turned `module` off on this computer: the
    /// daemon reports it disabled and does not expect it back. A module
    /// stopped for an update or a restart is not turned off. Any doubt,
    /// including a failed read, answers false, so callers keep treating the
    /// module as only temporarily unavailable. The catalog check consults it
    /// only for flows with no version installed on this computer.
    fn module_turned_off(&self, _module: &str) -> bool {
        false
    }
    /// Dispatch to an already resolved module id. Callers targeting core use
    /// their declaration snapshot or `core_module`, never another catalog read.
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError>;
    /// A management call whose budget includes connection, route and reply time.
    fn management_with_timeout(
        &self,
        _module: &str,
        _op: &str,
        _params: Value,
        _timeout: Duration,
    ) -> Result<Value, WireError> {
        Err(WireError::NeverSent(
            "bounded management unavailable".into(),
        ))
    }
    /// Bounded local replacement read, whose response body is bare JSON.
    fn replacement_read(&self, _timeout: Duration) -> Result<Value, WireError> {
        Err(WireError::NeverSent("replacement read unavailable".into()))
    }
    fn supports_identity_watch(&self) -> bool {
        false
    }
    fn open_identity_watch(
        &self,
        _token: Option<&str>,
    ) -> Result<Box<dyn crate::identity_watch::Subscription>, WireError> {
        Err(WireError::NeverSent("identity watch unavailable".into()))
    }
    fn open_residence_watch(&self) -> Result<Box<dyn crate::residence::Subscription>, WireError> {
        Err(WireError::NeverSent("residence watch unavailable".into()))
    }
    fn open_replacement_watch(
        &self,
    ) -> Result<Box<dyn crate::replacement::Subscription>, WireError> {
        Err(WireError::NeverSent("replacement watch unavailable".into()))
    }
    fn open_catalog_status_watch(
        &self,
        _token: Option<&str>,
    ) -> Result<Option<Box<dyn crate::catalog_consumer::StatusSubscription>>, WireError> {
        Ok(None)
    }
    fn tool(
        &self,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
    ) -> Result<Value, WireError>;
    /// Send display metadata on Basal's own unscoped tool-provider route.
    fn display_write(&self, _module: &str, _arguments: Value) -> Result<Value, WireError> {
        Err(WireError::NeverSent("tool display unavailable".into()))
    }
    /// Sends one request to `module`'s internal service `service`, as basal
    /// on its own unscoped route. Agent moves use it to reach Engram's
    /// session door. The default refuses without sending.
    fn internal_service(
        &self,
        module: &str,
        service: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        let _ = (module, service, op, params);
        Err(WireError::NeverSent(
            "this transport reaches no internal services".into(),
        ))
    }
    /// Sends one tool-provider role request (`role.describe`, `tool.catalog`)
    /// to `module` on a route opened under a codemode run's own scope
    /// `scope` and bound with `identity`, then closes that route.
    ///
    /// The daemon derives the call mode from the scope it stamps on the bind:
    /// a run scope (one carrying `run_id`) makes the call `codemode`. Opening
    /// under the run scope is therefore what makes a provider see a codemode
    /// call; an unscoped route reaches it as `classic`. Role requests carry no
    /// envelope `call_key`: providers refuse one there as `invalid_request`.
    /// The identity is bind configuration (project root, harness label,
    /// session), never authority.
    ///
    /// The default refuses without sending, so a transport that cannot open
    /// run-scoped routes never falls back to an unscoped read.
    fn role_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &BindIdentity,
        module: &str,
        name: &str,
        arguments: Value,
    ) -> Result<Value, WireError> {
        let _ = (scope, identity, module, name, arguments);
        Err(WireError::NeverSent(
            "run-scoped role requests unavailable".into(),
        ))
    }

    /// Reads management data on an already-open run's scope, never on an
    /// unscoped route or a route belonging to the invoking session.
    fn management_on_run_scope(
        &self,
        _scope: &subc_protocol::scope::ScopeSelector,
        _identity: &BindIdentity,
        _module: &str,
        _op: &str,
        _params: Value,
    ) -> Result<Value, WireError> {
        Err(WireError::NeverSent(
            "run-scoped management requests unavailable".into(),
        ))
    }
}

pub type RunScopeEnded = dyn Fn(&str) + Send + Sync;

/// How long a turned-off probe keeps retrying a route the daemon says is
/// coming back. One local `route.open` answer takes milliseconds.
const MODULE_OFF_PROBE_DEADLINE: Duration = Duration::from_secs(2);

/// Whether a `route.open` refusal says the operator turned the module off:
/// `target_unavailable` with the supervisor state `disabled` and an explicit
/// `expected_back: false`. A module stopped for an update carries the same
/// state with `expected_back: true`, and a module that lacks the requested
/// role says `expected_back: false` without a state; neither is turned off.
/// During a restore the service also says not to wait. That is not an
/// operator opt-out and must not remove packages from an install plan.
fn module_off_refusal(body: &subc_protocol::ErrorBody) -> bool {
    let detail = body.detail.as_ref();
    body.code == subc_protocol::error_codes::TARGET_UNAVAILABLE
        && detail.and_then(|d| d.get("reason")).and_then(Value::as_str) != Some("restoring")
        && detail.and_then(|d| d.get("state")).and_then(Value::as_str) == Some("disabled")
        && detail
            .and_then(|d| d.get("expected_back"))
            .and_then(Value::as_bool)
            == Some(false)
}

/// Configuration copied from the invoking bind; it doesn't establish who the caller is.
#[derive(Clone)]
pub struct RunToolOptions {
    pub identity: BindIdentity,
    pub reply_timeout: Duration,
    /// Core's catalog preset for the run. Only `tool_for_run` sends it, in
    /// the tool call's `ToolCallRequest.preset`.
    pub preset: Option<String>,
    /// A target chosen with a routing argument, not the tool's own provider.
    pub routed: bool,
}

/// What sets one scoped route open apart from the usual one.
#[derive(Default)]
struct OpenOptions {
    /// Bounds the whole attempt, also the wait behind another opener.
    budget: Option<Duration>,
    /// Keeps the target's own refusal code and message.
    preserve_bind_refusal: bool,
    /// Opens the route that checks of tool calls go over.
    hooks: bool,
}

/// The role that a route for checks of tool calls is bound with.
fn hook_role() -> std::collections::BTreeMap<String, String> {
    use cortexkit_role_step_transform_provider::{ROLE, VERSION};
    [(ROLE.to_owned(), VERSION.to_owned())].into()
}

/// The daemon's answer to a request for a module that is stopping for a
/// restart or for an update of the daemon itself. The protocol guarantees that
/// such a request never reached the module (`error_codes::MODULE_RELOADING`),
/// so a flow run waits and sends the same call again. Only the error frame of
/// the call carries that guarantee; the same code inside a provider's reply
/// body does not, and is never read here.
fn reloading(body: &subc_protocol::ErrorBody) -> Option<crate::flow_refusal::FlowRefusal> {
    (body.code == subc_protocol::error_codes::MODULE_RELOADING).then(|| module_reloading(body))
}

fn daemon_refused_reload(error: &CallError) -> bool {
    error.never_forwarded() == Some(true)
        && matches!(
            error.not_sent_cause(),
            Some(NotSentCause::DaemonRefusedBeforeForward { code })
                if code == subc_protocol::error_codes::MODULE_RELOADING
        )
}

fn reloading_error(error: &CallError) -> Option<crate::flow_refusal::FlowRefusal> {
    if let CallError::Module(body) = error {
        return reloading(body);
    }
    if daemon_refused_reload(error) {
        // The client keeps the refusal code, but not the daemon's ErrorBody.
        use crate::flow_refusal::{FlowRefusal, RefusalReason};
        return Some(FlowRefusal::new(RefusalReason::ModuleReloading, "", ""));
    }
    None
}

/// The refusal that makes a flow run wait and send the same call again.
fn module_reloading(body: &subc_protocol::ErrorBody) -> crate::flow_refusal::FlowRefusal {
    use crate::flow_refusal::{FlowRefusal, RefusalReason};
    let mut refusal = FlowRefusal::new(RefusalReason::ModuleReloading, "", "");
    refusal.message = Some(body.message.as_str().into());
    refusal.detail.clone_from(&body.detail);
    refusal
}

/// Maps the client's typed send disposition without guessing from prose.
pub fn map_error(error: CallError) -> WireError {
    if let Some(body) = error.route_open_refusal() {
        if body.code == "scope_expired" || body.code == "flow_delegation_unsupported" {
            return refusal(body.clone());
        }
        return match crate::flow_refusal::FlowRefusal::decode(body) {
            Ok(Some(decoded)) => WireError::Typed(decoded),
            Ok(None) if !body.code.starts_with("scope_") => {
                WireError::NeverSent(match &body.detail {
                    Some(detail) => format!("{}: {} (detail: {detail})", body.code, body.message),
                    None => format!("{}: {}", body.code, body.message),
                })
            }
            _ => WireError::Unreadable(format!(
                "unrecognised scoped route refusal: {}: {}",
                body.code, body.message
            )),
        };
    }
    // Read before the match moves the error apart; `None` for every variant
    // other than OutcomeUnknown.
    let cause = error.outcome_cause();
    match error {
        CallError::NotSent(e) => WireError::NeverSent(e.to_string()),
        CallError::Module(e) => refusal(e),
        // Stale handles and capability resolution errors are rejected before
        // any request frame is written, unlike failures of accepted requests.
        e @ (CallError::StaleRouteHandle(_)
        | CallError::CapabilityUnprovided { .. }
        | CallError::CapabilityAmbiguous { .. }
        | CallError::InvalidCapabilityIdentifier { .. }) => WireError::NeverSent(e.to_string()),
        // A request the writer accepted and that got no reply; the client
        // names why with OutcomeUnknownCause.
        CallError::OutcomeUnknown(e) => outcome_unknown(cause, e.to_string()),
        // SubscriptionBackpressure ends a subscription whose request was
        // already sent, and the client counts it as outcome unknown.
        other => WireError::Unknown(other.to_string()),
    }
}

/// Maps a failure on a codemode run's own route, for a program that has no
/// flow scope to be refused one. A provider refusal keeps the provider's own
/// `code`, `message` and `detail`. A flow refusal (`flow_scope_required`,
/// `no_flow_scope`, ...) names a scope the program never had, so reporting
/// basal's wording for it would both describe the wrong thing and drop what
/// the provider said. Flow runs keep their flow-refusal handling by mapping
/// through [`refusal`] instead.
fn run_scope_error(error: CallError) -> WireError {
    match error {
        CallError::Module(body) => run_scope_refusal(body),
        // Everything else keeps `map_error`'s meaning: a request that never
        // left or whose outcome is unknown is not the provider's refusal. A
        // route open on a run's own scope is mapped where it happens
        // ([`bind_error`]), so a flow-coded bind refusal keeps the provider's
        // words too.
        error => map_error(error),
    }
}

fn run_scope_refusal(body: subc_protocol::ErrorBody) -> WireError {
    // Scope-state refusals describe the run's own scope. The supervisor uses
    // the typed reason to recognize when that scope has ended. Flow refusals
    // keep the provider's wording.
    if body.code.starts_with("scope_") {
        refusal(body)
    } else {
        provider_refusal(body)
    }
}

/// A program's request that `module` refused after it was sent. A provider on
/// another computer checks the run's scope as that computer knows it, so its
/// scope codes say nothing about the scope here and stay plain refusals.
fn run_reply_error(module: &str, error: CallError) -> WireError {
    match error {
        CallError::Module(body) if is_remote(module) => provider_refusal(body),
        error => run_scope_error(error),
    }
}

/// Whether a provider's module id names one on another computer.
pub fn is_remote(module: &str) -> bool {
    module.starts_with("fed:")
}

/// A failed route open as the caller that opens it should read it. A codemode
/// run's route belongs to a program with no flow scope, so a refusal there
/// keeps the provider's own code and message; a flow route keeps `map_error`'s
/// flow refusal, which the flow's deferral and health read.
fn bind_error(open: WireError, codemode: bool) -> WireError {
    if !codemode {
        return open;
    }
    match open {
        WireError::Refused { code, message } => {
            run_scope_refusal(subc_protocol::ErrorBody::new(code, message))
        }
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } => run_scope_refusal(subc_protocol::ErrorBody::new(code, message).with_detail(detail)),
        // A module that is still restarting got no request, which the
        // supervisor reads from the typed reason.
        WireError::Typed(typed)
            if typed.reason.as_str().starts_with("scope_")
                || typed.reason == crate::flow_refusal::RefusalReason::ModuleReloading =>
        {
            WireError::Typed(typed)
        }
        // The daemon's bind refusal is decoded before this route is opened, so
        // a flow code arrives as a flow refusal. The program reads it under the
        // code the provider sent, with the provider's own message and detail.
        WireError::Typed(refusal) => {
            let message = refusal
                .message
                .as_deref()
                .unwrap_or(refusal.reason.as_str())
                .to_owned();
            let body = subc_protocol::ErrorBody::new(refusal.reason.as_str(), message);
            match &refusal.detail {
                Some(detail) => provider_refusal(body.with_detail(detail.clone())),
                None => provider_refusal(body),
            }
        }
        error => error,
    }
}

/// Whether a flow's call to `module` should wait after this `route.open`
/// refusal, because the module is stopped for now. The daemon says so with
/// `expected_back: true`. Outside a restore, wait even if the daemon doesn't
/// expect Prefrontal back: a placement script turns a module off to replace
/// it, and a message given up meanwhile is lost for good.
fn stopped_for_now(body: &subc_protocol::ErrorBody, module: &str) -> bool {
    let detail = |name| body.detail.as_ref().and_then(|detail| detail.get(name));
    body.code == subc_protocol::error_codes::TARGET_UNAVAILABLE
        && detail("reason").and_then(Value::as_str) != Some("restoring")
        && detail("state").is_some()
        && (detail("expected_back").and_then(Value::as_bool) == Some(true)
            || module == crate::core_identity::CORE_MODULE)
}

/// A failed route open on a flow's or a program's scope; see [`bind_error`].
fn route_open_error(error: CallError, module: &str, codemode: bool) -> WireError {
    let refused = error.route_open_refusal().cloned();
    if !codemode
        && let Some(body) = &refused
        && stopped_for_now(body, module)
    {
        return WireError::Typed(module_reloading(body));
    }
    match (map_error(error), refused) {
        // A code that flows have no use for. A program still reads it.
        (WireError::NeverSent(_), Some(body)) if codemode => provider_refusal(body),
        (mapped, _) => bind_error(mapped, codemode),
    }
}

/// The refusal as the provider sent it, for a codemode program: its own
/// `code` and `message`, with `detail` when it sent one.
fn provider_refusal(body: subc_protocol::ErrorBody) -> WireError {
    match body.detail {
        Some(detail) => WireError::RefusedDetails {
            code: body.code,
            message: body.message,
            detail,
        },
        None => WireError::Refused {
            code: body.code,
            message: body.message,
        },
    }
}

pub fn refusal(body: subc_protocol::ErrorBody) -> WireError {
    if body.code == "scope_expired" {
        return match body.detail {
            Some(detail) => WireError::RefusedDetails {
                code: body.code,
                message: body.message,
                detail,
            },
            None => WireError::Refused {
                code: body.code,
                message: body.message,
            },
        };
    }
    match crate::flow_refusal::FlowRefusal::decode(&body) {
        Ok(Some(decoded)) => WireError::Typed(decoded),
        Ok(None) => match body.detail {
            Some(detail) => WireError::RefusedDetails {
                code: body.code,
                message: body.message,
                detail,
            },
            None => WireError::Refused {
                code: body.code,
                message: body.message,
            },
        },
        Err(detail) => WireError::Unreadable(detail),
    }
}

/// Records why a sent call's outcome is unknown, from the cause the client
/// attached to `CallError::OutcomeUnknown`.
fn outcome_unknown(cause: Option<OutcomeUnknownCause>, message: String) -> WireError {
    match cause {
        Some(OutcomeUnknownCause::Deadline) => WireError::TimedOut(message),
        Some(
            OutcomeUnknownCause::WriterClosed
            | OutcomeUnknownCause::ConsumerClosed
            | OutcomeUnknownCause::ConnectionFailed
            | OutcomeUnknownCause::RouteEnded,
        )
        | None => WireError::Unknown(message),
        // A completion inside the client was dropped or did not match its
        // request, so basal never received a usable reply.
        Some(OutcomeUnknownCause::CompletionFailed) => WireError::Unreadable(message),
        // The client attaches a cause to its OutcomeUnknown errors. A missing
        // cause still means a request may have left, so it uses Unknown rather
        // than NeverSent. New causes are logged with that same uncertainty.
        Some(other) => {
            // Failure messages can reflect a provider payload. Leave logging
            // them to the caller, after its request-specific sanitization.
            tracing::warn!(cause = ?other, "unrecognised subc outcome-unknown cause; recording a lost connection");
            WireError::Unknown(message)
        }
    }
}

pub struct SubcTransport {
    catalog_changes: Arc<CatalogChanges>,
    /// The watch-fed catalog every request shares; see `catalog_watch`.
    shared_catalog: Arc<crate::catalog_watch::SharedCatalog>,
    runtime: Option<tokio::runtime::Runtime>,
    handle: tokio::runtime::Handle,
    /// Set once by `attach`. Under a daemon registration channel a consumer
    /// can only be bound after the module's HELLO_ACK, so the transport is
    /// built first and connected later; see `consumer()` for callers that
    /// arrive in between.
    consumer: std::sync::OnceLock<Arc<SubcConsumer>>,
    connection: Mutex<Connection>,
    connection_settled: std::sync::Condvar,
    on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    identity: BindIdentity,
    timeout: Duration,
    routes: Arc<Mutex<crate::flow_scope::ScopedRoutes<subc_client_rs::RouteHandle>>>,
    flow_read_routes: Mutex<HashMap<FlowReadRouteKey, Weak<FlowReadUsers>>>,
    run_watchers: Arc<Mutex<std::collections::HashMap<String, Arc<RunScopeEnded>>>>,
    target_scopes: Arc<Mutex<crate::target_scope::TargetScopes>>,
    flow_authority: Arc<Mutex<FlowAuthorityConnection>>,
    target_authorizer: Mutex<Option<Arc<crate::target_scope::TargetAuthorizer>>>,
    open_gates: Mutex<
        std::collections::HashMap<
            crate::flow_scope::RouteKey,
            std::sync::Weak<tokio::sync::Mutex<()>>,
        >,
    >,
}

#[derive(PartialEq, Eq, Hash)]
struct FlowReadRouteKey {
    selector: String,
    harness: String,
    session: String,
}

type FlowReadUsers = tokio::sync::Mutex<HashMap<RouteHandle, usize>>;

struct FlowReadLease<'a> {
    runtime: &'a tokio::runtime::Handle,
    consumer: Arc<SubcConsumer>,
    users: Arc<FlowReadUsers>,
    handle: Option<RouteHandle>,
}

impl FlowReadLease<'_> {
    async fn release(&mut self) {
        Self::release_handle(&self.consumer, &self.users, &mut self.handle).await;
    }

    async fn release_handle(
        consumer: &SubcConsumer,
        users: &FlowReadUsers,
        handle: &mut Option<RouteHandle>,
    ) {
        // Keep opens behind the last close so a new reader cannot acquire a
        // cached handle whose GOODBYE is about to be sent.
        let mut users = users.lock().await;
        if let Some(handle) = handle.take() {
            let count = users.get_mut(&handle).expect("registered read lease");
            *count -= 1;
            if *count == 0 {
                users.remove(&handle);
                let _ = consumer.close_handle(&handle, Default::default()).await;
            }
        }
    }
}

impl Drop for FlowReadLease<'_> {
    fn drop(&mut self) {
        if self.handle.is_some() {
            // A dropped request or unwinding reader still owes its lease.
            let consumer = self.consumer.clone();
            let users = self.users.clone();
            let mut handle = self.handle.take();
            self.runtime.spawn(async move {
                Self::release_handle(&consumer, &users, &mut handle).await;
            });
        }
    }
}

fn retry_file_read(error: &CallError) -> bool {
    match error.close_reason() {
        Some(RouteEndReason::Daemon(reason))
            if reason.disposition() == RouteCloseDisposition::MustNotReopen =>
        {
            false
        }
        Some(RouteEndReason::ConnectionLost) => false,
        reason => {
            matches!(error, CallError::StaleRouteHandle(_))
                || error.outcome_cause() == Some(OutcomeUnknownCause::RouteEnded)
                || (matches!(error, CallError::NotSent(_)) && reason.is_some())
        }
    }
}

#[derive(Default)]
struct FlowAuthorityConnection {
    control: Option<(subc_client_rs::ModuleHandle, tokio::runtime::Handle)>,
    authority: ScopeAuthority,
}

/// Where the transport's one daemon connection stands.
enum Connection {
    /// Built, not yet attached.
    Pending,
    Ready,
    /// Attaching failed; calls refuse with this reason.
    Failed(String),
    /// Shut down, before or after attaching.
    Closed,
}

#[derive(Default)]
struct CatalogChanges {
    generation: Mutex<Option<Value>>,
    notify: Mutex<Vec<Arc<dyn Fn() + Send + Sync>>>,
}
impl CatalogChanges {
    fn subscribe(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        self.notify
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(notify);
    }

    fn observe(&self, generation: Value) {
        let changed = {
            let mut previous = self.generation.lock().unwrap_or_else(|p| p.into_inner());
            let changed = previous.as_ref() != Some(&generation);
            *previous = Some(generation);
            changed
        };
        if changed {
            self.wake();
        }
    }

    fn wake(&self) {
        let listeners = self
            .notify
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        for notify in listeners {
            notify();
        }
    }
}
impl Drop for SubcTransport {
    fn drop(&mut self) {
        // The serving handler can be dropped inside Tokio. Background shutdown
        // cancels held subscriptions without blocking or nesting runtimes.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
enum ManagementReply {
    Envelope,
    Bare,
}

impl SubcTransport {
    fn flow_read_users(
        &self,
        scope: &ScopeSelector,
        identity: &BindIdentity,
    ) -> Arc<FlowReadUsers> {
        // AFT is always the target. Match the rest of the client's route key:
        // all selector fields and the bind's harness and session.
        let key = FlowReadRouteKey {
            selector: serde_json::to_string(scope).expect("file read scope selector"),
            harness: identity.harness.clone(),
            session: identity.session.clone(),
        };
        let mut routes = self
            .flow_read_routes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        routes.retain(|_, users| users.strong_count() > 0);
        let users = routes.get(&key).and_then(Weak::upgrade).unwrap_or_default();
        routes.insert(key, Arc::downgrade(&users));
        users
    }

    fn scoped_handle(
        &self,
        flow: &str,
        target: &RouteTarget,
        action: &str,
    ) -> Result<Option<subc_client_rs::RouteHandle>, WireError> {
        self.open_scoped_handle_with(
            flow,
            target,
            None,
            BindIdentity::new("basal", format!("basal:flow:{flow}")),
            OpenOptions {
                preserve_bind_refusal: action == crate::catalog::EVENT_BODY_OP,
                ..Default::default()
            },
        )
        .map(Some)
    }

    fn open_scoped_handle(
        &self,
        flow: &str,
        target: &RouteTarget,
        identity: Option<&BindIdentity>,
        bind: BindIdentity,
    ) -> Result<subc_client_rs::RouteHandle, WireError> {
        self.open_scoped_handle_with(flow, target, identity, bind, OpenOptions::default())
    }

    /// Custody and checks bound the entire open attempt, including a wait behind
    /// another opener. Ordinary tool and model opens keep their existing timeout
    /// policy.
    fn open_scoped_handle_with(
        &self,
        flow: &str,
        target: &RouteTarget,
        identity: Option<&BindIdentity>,
        bind: BindIdentity,
        wanted: OpenOptions,
    ) -> Result<subc_client_rs::RouteHandle, WireError> {
        let OpenOptions {
            budget,
            preserve_bind_refusal,
            hooks,
        } = wanted;
        let consumer = self.consumer()?;
        self.handle.block_on(async {
            let opening = async {
                let key = {
                    let routes = self.routes.lock().unwrap_or_else(|p| p.into_inner());
                    let plan = routes.prepare_for(flow, target, identity, hooks)?;
                    if let Some(handle) = plan.handle {
                        return Ok(handle);
                    }
                    plan.key
                };
                let gate = {
                    let mut gates = self.open_gates.lock().unwrap_or_else(|p| p.into_inner());
                    gates.retain(|_, gate| gate.strong_count() > 0);
                    let gate = gates
                        .get(&key)
                        .and_then(std::sync::Weak::upgrade)
                        .unwrap_or_else(|| Arc::new(tokio::sync::Mutex::new(())));
                    gates.insert(key, Arc::downgrade(&gate));
                    gate
                };
                // Only opens for this route identity wait for one another. Control
                // pushes and other providers never wait on a network round trip.
                let _opening = gate.lock().await;
                let plan = self
                    .routes
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .prepare_for(flow, target, identity, hooks)?;
                if let Some(handle) = plan.handle {
                    return Ok(handle);
                }
                let mut options = CallOptions {
                    timeout: budget.unwrap_or(self.timeout),
                    ..Default::default()
                };
                if hooks {
                    options.role_versions = Some(hook_role());
                } else if flow.starts_with("codemode:")
                    && matches!(target, RouteTarget::ToolProvider { .. })
                {
                    options = run_tool_route_options(options);
                }
                let handle = consumer
                    .open_route_scoped(target.clone(), bind, plan.scope.selector(), options)
                    .await
                    .map_err(|e| {
                        // Fetching an event's body before a flow run starts keeps the
                        // target's own refusal code and message, so the run can end
                        // with that reason instead of treating it as a transport outage.
                        if preserve_bind_refusal && let Some(body) = e.route_open_refusal() {
                            return refusal(body.clone());
                        }
                        let module = match target {
                            RouteTarget::ManagementSurface { module_id }
                            | RouteTarget::ToolProvider { module_id } => module_id,
                            _ => "",
                        };
                        route_open_error(e, module, flow.starts_with("codemode:"))
                    })?;
                let result = self
                    .routes
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .install(flow, plan, handle);
                if !result.as_ref().is_ok_and(|installed| *installed == handle) {
                    let _ = consumer.close_handle(&handle, Default::default()).await;
                }
                result
            };
            if let Some(budget) = budget {
                tokio::time::timeout(budget, opening)
                    .await
                    .map_err(|_| WireError::TimedOut("the route did not open in time".into()))?
            } else {
                opening.await
            }
        })
    }

    fn evict_retry_route(
        &self,
        consumer: &SubcConsumer,
        handle: RouteHandle,
        close_before_retry: bool,
        budget: Duration,
    ) {
        self.routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .closed(handle, false);
        if close_before_retry {
            // Evict the client's cached route as well, so opening waits for the
            // replacement module instead of resending on the draining route.
            // Default options do not wait for outstanding work to drain.
            let _ = self.handle.block_on(async {
                tokio::time::timeout(budget, consumer.close_handle(&handle, Default::default()))
                    .await
            });
        }
    }

    fn call_for_flow(
        &self,
        flow: &str,
        target: RouteTarget,
        bytes: Vec<u8>,
        management: bool,
        module: &str,
        action: &str,
    ) -> Result<Value, WireError> {
        let result = match self
            .scoped_handle(flow, &target, action)
            .map_err(|e| contextual(e, module, action))?
        {
            Some(handle) => {
                let consumer = self.consumer().map_err(|e| contextual(e, module, action))?;
                let result = self.handle.block_on(consumer.request(
                    &handle,
                    bytes,
                    CallOptions {
                        timeout: self.timeout,
                        ..Default::default()
                    },
                ));
                if result
                    .as_ref()
                    .is_err_and(|e| target_route_ended(flow, e.outcome_cause()))
                {
                    // The client can report a route end before the control-push reader
                    // installs its tombstone. Do not resend a target mutation in that gap.
                    self.routes
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .closed(handle, true);
                    return Err(WireError::ScopeCut("target route ended during call".into()));
                }
                if let Err(CallError::StaleRouteHandle(_)) = &result {
                    // A stale connection handle says nothing about scope expiry.
                    // Only a daemon scope-close push may leave a tombstone.
                    self.routes
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .closed(handle, false);
                }
                if let Err(error) = &result
                    && let Some(refusal) = reloading_error(error)
                {
                    self.evict_retry_route(
                        consumer,
                        handle,
                        daemon_refused_reload(error),
                        self.timeout,
                    );
                    return Err(contextual(WireError::Typed(refusal), module, action));
                }
                let mapped = result.map_err(map_error);
                if mapped.as_ref().is_err_and(|e| e.unknown_reason().is_some())
                    && flow.starts_with("target:")
                    && self
                        .routes
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .ended(flow)
                {
                    return Err(WireError::ScopeCut("scope closed during call".into()));
                }
                mapped.and_then(|bytes| decode_response(&bytes, management))
            }
            None => Err(WireError::Typed(crate::flow_refusal::FlowRefusal::new(
                crate::flow_refusal::RefusalReason::NoFlowScope,
                module,
                action,
            ))),
        };
        result.map_err(|e| contextual(e, module, action))
    }

    /// Builds the transport without connecting it. Calls made before
    /// [`Self::attach`] finishes wait for it, at most the call timeout, and
    /// then refuse as never sent. Must be constructed and used on blocking
    /// threads, not inside a Tokio task.
    pub fn deferred(timeout: Duration) -> Result<Arc<Self>, WireError> {
        Self::unconnected(timeout, None)
    }

    fn unconnected(
        timeout: Duration,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Result<Arc<Self>, WireError> {
        let runtime =
            tokio::runtime::Runtime::new().map_err(|e| WireError::NeverSent(e.to_string()))?;
        Ok(Arc::new(Self {
            catalog_changes: Arc::default(),
            shared_catalog: Arc::default(),
            handle: runtime.handle().clone(),
            runtime: Some(runtime),
            consumer: std::sync::OnceLock::new(),
            connection: Mutex::new(Connection::Pending),
            connection_settled: std::sync::Condvar::new(),
            on_close,
            // Core's answer ownership is principal plus session. This label must
            // remain stable across process restarts, not include a process id.
            identity: BindIdentity::new("basal", "basal:flows"),
            timeout,
            routes: Arc::default(),
            flow_read_routes: Mutex::default(),
            run_watchers: Arc::default(),
            open_gates: Mutex::new(std::collections::HashMap::new()),
            target_scopes: Arc::default(),
            flow_authority: Arc::default(),
            target_authorizer: Mutex::default(),
        }))
    }

    #[cfg(test)]
    fn connect_with_file(
        timeout: Duration,
        file: Option<&std::path::Path>,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Result<Arc<Self>, WireError> {
        let transport = Self::unconnected(timeout, on_close)?;
        transport.attach_to(file)?;
        Ok(transport)
    }

    /// Opens the daemon connection, through the connection file the daemon
    /// named for this process. Call it once, on a blocking thread, after the
    /// module's registration is acknowledged and its serve future is running:
    /// under a registration channel the connection is bound by a claim the
    /// module connection mints. A failure is final; calls then refuse.
    pub fn attach(&self) -> Result<(), WireError> {
        self.attach_to(None)
    }

    /// Scope authority belongs to the registered module control connection,
    /// not the consumer that will dispatch calls under its published scopes.
    pub fn attach_flow_authority(
        &self,
        control: subc_client_rs::ModuleHandle,
        runtime: tokio::runtime::Handle,
    ) {
        let mut state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        state.control = Some((control, runtime));
        self.reset_flow_session(&mut state);
    }

    fn reset_flow_session(&self, state: &mut FlowAuthorityConnection) {
        state.authority.reconnect();
        self.routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear_basal_slots();
        *self.target_scopes.lock().unwrap_or_else(|p| p.into_inner()) = Default::default();
    }

    fn attach_to(&self, file: Option<&std::path::Path>) -> Result<(), WireError> {
        let opts = ConsumerOptions {
            call_timeout: self.timeout,
            ..Default::default()
        };
        let connected = match file {
            Some(file) => self.handle.block_on(SubcConsumer::connect(file, opts)),
            None => self.handle.block_on(SubcConsumer::connect_default(opts)),
        };
        let consumer = match connected {
            Ok(consumer) => Arc::new(consumer),
            Err(error) => {
                let error = error.to_string();
                self.settle(Connection::Failed(error.clone()));
                return Err(WireError::NeverSent(error));
            }
        };
        let restored_routes = self.routes.clone();
        let restored_authority = self.flow_authority.clone();
        let restored_targets = self.target_scopes.clone();
        let restored_wakeup = self.catalog_changes.clone();
        consumer.on_connection_state(move |state| {
            if matches!(state, ConnectionState::Restored { .. }) {
                let mut authority = restored_authority.lock().unwrap_or_else(|p| p.into_inner());
                let mut routes = restored_routes.lock().unwrap_or_else(|p| p.into_inner());
                authority.authority.reconnect();
                routes.connection_restored();
                routes.clear_basal_slots();
                *restored_targets.lock().unwrap_or_else(|p| p.into_inner()) = Default::default();
                drop(routes);
                drop(authority);
                restored_wakeup.wake();
            }
        });
        let mut pushes = consumer.control_pushes(256);
        let route_events = self.routes.clone();
        let scope_events = self.run_watchers.clone();
        let on_close = self.on_close.clone();
        self.handle.spawn(async move {
            while let Some(push) = pushes.recv().await {
                if push.op != "route.closed" {
                    continue;
                }
                let mut routes = route_events.lock().unwrap_or_else(|p| p.into_inner());
                routes.control_push(&push, |handle| handle.channel);
                let ended = scope_events
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .iter()
                    .filter(|(run, _)| routes.ended(run))
                    .map(|(_, ended)| ended.clone())
                    .collect::<Vec<_>>();
                drop(routes);
                let reason = push
                    .body
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("scope_ended");
                for ended in ended {
                    ended(reason);
                }
                if let Some(on_close) = &on_close {
                    on_close();
                }
            }
        });
        let changes = self.catalog_changes.clone();
        self.handle.spawn(crate::catalog_watch::follow(
            consumer.clone(),
            self.shared_catalog.clone(),
            move |generation| changes.observe(json!(generation)),
        ));
        let mut connection = self.connection.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(*connection, Connection::Closed) {
            drop(connection);
            self.shared_catalog.stop();
            self.handle.block_on(consumer.close());
            return Err(WireError::NeverSent(
                "basal's daemon connection was shut down while it opened".into(),
            ));
        }
        let _ = self.consumer.set(consumer);
        *connection = Connection::Ready;
        self.connection_settled.notify_all();
        Ok(())
    }

    fn settle(&self, state: Connection) {
        let mut connection = self.connection.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(*connection, Connection::Pending) {
            *connection = state;
        }
        self.connection_settled.notify_all();
    }

    /// The connected consumer. Before `attach` has finished, waits for it at
    /// most one call timeout; a call that cannot get a connection refuses as
    /// never sent, because nothing left basal.
    fn consumer(&self) -> Result<&SubcConsumer, WireError> {
        self.consumer_until(Instant::now() + self.timeout)
            .map(Arc::as_ref)
    }

    fn consumer_until(&self, deadline: Instant) -> Result<&Arc<SubcConsumer>, WireError> {
        if let Some(consumer) = self.consumer.get() {
            return Ok(consumer);
        }
        let mut connection = self.connection.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            match &*connection {
                Connection::Ready => {
                    return self.consumer.get().ok_or_else(|| {
                        WireError::NeverSent("basal's daemon connection is missing".into())
                    });
                }
                Connection::Failed(why) => {
                    return Err(WireError::NeverSent(format!(
                        "basal's daemon connection could not be opened: {why}"
                    )));
                }
                Connection::Closed => {
                    return Err(WireError::NeverSent(
                        "basal's daemon connection is closed".into(),
                    ));
                }
                Connection::Pending => {}
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(WireError::NeverSent(
                    "basal's daemon connection is not open yet".into(),
                ));
            }
            connection = self
                .connection_settled
                .wait_timeout(connection, left)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
    }

    /// One `catalog.list`, offered to the shared copy. `replace` lets a read
    /// of the generation already held replace it (a refresh after a miss).
    fn read_catalog_snapshot(
        &self,
        replace: bool,
    ) -> Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError> {
        let consumer = self.consumer()?;
        let catalog = self
            .handle
            .block_on(consumer.catalog_list())
            .map_err(map_error)?;
        let snapshot = crate::catalog_snapshot::CatalogSnapshot::new(catalog);
        self.shared_catalog.offer(&snapshot, replace);
        // A listener looks at the shared copy, and later reads of the same
        // generation don't wake it again.
        self.catalog_changes.observe(json!(snapshot.generation));
        Ok(snapshot)
    }
    fn call(&self, target: RouteTarget, body: Value, management: bool) -> Result<Value, WireError> {
        let bytes = serde_json::to_vec(&body).map_err(|e| WireError::NeverSent(e.to_string()))?;
        self.call_as(target, self.identity.clone(), bytes, management)
    }
    fn call_as(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        bytes: Vec<u8>,
        management: bool,
    ) -> Result<Value, WireError> {
        // The client caches routes by target and identity and only retries a
        // dead channel when the daemon proves it was not forwarded.
        let response = self
            .handle
            .block_on(self.consumer()?.call(
                target,
                identity,
                bytes,
                CallOptions {
                    timeout: self.timeout,
                    ..Default::default()
                },
            ))
            .map_err(map_error)?;
        decode_response(&response, management)
    }

    fn bounded_management(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
        reply: ManagementReply,
    ) -> Result<Value, WireError> {
        let deadline = Instant::now() + timeout.min(self.timeout);
        let timed_out = || WireError::TimedOut(format!("{module}.{op} deadline passed"));
        let bytes = serde_json::to_vec(&management_body(op, params))
            .map_err(|e| WireError::NeverSent(e.to_string()))?;
        let consumer = self.consumer_until(deadline)?;
        let response = self.handle.block_on(async {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(timed_out());
            }
            tokio::time::timeout_at(
                deadline.into(),
                consumer.call(
                    RouteTarget::ManagementSurface {
                        module_id: module.into(),
                    },
                    self.identity.clone(),
                    bytes,
                    CallOptions {
                        timeout: remaining,
                        ..Default::default()
                    },
                ),
            )
            .await
            .map_err(|_| timed_out())?
            .map_err(map_error)
        })?;
        decode_response(&response, matches!(reply, ManagementReply::Envelope))
    }
}

fn target_route_ended(flow: &str, cause: Option<OutcomeUnknownCause>) -> bool {
    flow.starts_with("target:") && matches!(cause, Some(OutcomeUnknownCause::RouteEnded))
}
impl Transport for SubcTransport {
    fn supports_flow_authority(&self) -> bool {
        true
    }

    fn flow_scope_session(&self) -> Option<ScopeSession> {
        let state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        state.control.as_ref().map(|_| state.authority.session())
    }

    fn publish_flow_scopes(
        &self,
        session: ScopeSession,
        records: Vec<ScopeRecord>,
        ends: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        let mut state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let (control, runtime) = state.control.clone().ok_or_else(|| {
            WireError::NeverSent("flow scope control connection unavailable".into())
        })?;
        let full = !session.synced;
        let batch = state
            .authority
            .begin(session.connection, full, &records, &ends)?;
        {
            let mut routes = self.routes.lock().unwrap_or_else(|p| p.into_inner());
            for end in &ends {
                routes.clear_epoch(&end.scope_ref, end.scope_epoch);
            }
        }

        let call = async {
            if full {
                control
                    .scope_sync(batch.generation, records.clone())
                    .await
                    .map(|reply| (reply.generation, reply.results, reply.ended))
            } else {
                control
                    .scope_apply(batch.generation, records.clone(), ends)
                    .await
                    .map(|reply| (reply.generation, reply.results, reply.ended))
            }
        };
        // Poll through the SDK's enqueue in generation order. Do not hold the
        // lock while waiting for a reply: unrelated refs may finish first.
        let mut call = std::pin::pin!(call);
        let mut enqueue = Some(state);
        let response = runtime.block_on(std::future::poll_fn(|cx| {
            let result = std::future::Future::poll(call.as_mut(), cx);
            drop(enqueue.take());
            result
        }));
        let mut state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if state.authority.session().connection != session.connection {
            return Err(WireError::NeverSent("stale flow scope connection".into()));
        }
        let (generation, results, ended): (_, _, Vec<ScopeEnded>) = match response {
            Ok(reply) => reply,
            Err(subc_client_rs::ScopeCallError::Refused { code, message, .. }) => {
                if code == "scope_sync_required" || code == "scope_sync_not_authority" {
                    self.reset_flow_session(&mut state);
                }
                return Err(WireError::Refused { code, message });
            }
            Err(error) => {
                // The daemon may already have applied the call. Rebuild a
                // complete baseline before publishing any more deltas.
                self.reset_flow_session(&mut state);
                return Err(WireError::NeverSent(format!(
                    "flow scope publication: {error}"
                )));
            }
        };
        if generation != batch.generation
            || results.len() != records.len()
            || results.iter().zip(&records).any(|(result, record)| {
                result.scope_ref != record.scope_ref || result.scope_epoch != record.scope_epoch
            })
        {
            self.reset_flow_session(&mut state);
            return Err(WireError::NeverSent(
                "invalid flow scope publication reply".into(),
            ));
        }
        state.authority.finish(batch, generation)?;
        let mut routes = self.routes.lock().unwrap_or_else(|p| p.into_inner());
        for end in ended {
            state.authority.end(&end.scope_ref, end.scope_epoch);
            routes.clear_epoch(&end.scope_ref, end.scope_epoch);
        }
        let mut current = Vec::new();
        for (result, record) in results.into_iter().zip(&records) {
            if !state.authority.result(batch, &result) {
                continue;
            }
            if result.outcome == ScopeRecordOutcome::Refused {
                routes.clear_epoch(&record.scope_ref, record.scope_epoch);
            }
            current.push(result);
        }
        Ok(current)
    }

    fn set_target_authorizer(&self, authorize: Arc<crate::target_scope::TargetAuthorizer>) {
        *self
            .target_authorizer
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(authorize);
    }

    fn retained_target_pin(
        &self,
        session: ScopeSession,
        run: &str,
        agent: &str,
        now: i64,
    ) -> Option<crate::target_scope::TargetScope> {
        let state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let current = state.authority.session();
        if state.control.is_none()
            || !session.synced
            || !current.synced
            || current.connection != session.connection
        {
            return None;
        }
        let pin = self
            .target_scopes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .live_pin(run, agent, now)?
            .clone();
        let selector = pin.selector();
        let configured = self
            .routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .configured_scope(&pin.route_key(), &selector);
        (configured && state.authority.accepted(&selector)).then_some(pin)
    }

    fn flow_head_configured(&self, key: &str) -> bool {
        self.routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .configured(key)
    }

    fn shutdown(&self) {
        self.shared_catalog.stop();
        self.settle(Connection::Closed);
        if let Some(consumer) = self.consumer.get() {
            self.handle.block_on(consumer.close());
        }
    }

    fn flow_read_exact(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &BindIdentity,
        path: &str,
    ) -> Result<Value, WireError> {
        const MAX_RETRIES: usize = 2;
        let deadline = Instant::now() + self.timeout;
        let consumer = self.consumer_until(deadline)?;
        let users = self.flow_read_users(scope, identity);
        let options = || CallOptions {
            timeout: deadline.saturating_duration_since(Instant::now()),
            ..Default::default()
        };
        let timed_out = |_| WireError::TimedOut("file.read_exact deadline passed".into());
        // AFT intercepts this flat request before tool-call parsing. The reply
        // is the bare {bytes_base64, size, sha256} or a protocol Error frame.
        let body = serde_json::to_vec(&json!({"op":"file.read_exact","path":path}))
            .expect("file read request");
        self.handle.block_on(async {
            let mut retries = 0;
            loop {
                let (handle, mut lease) = tokio::time::timeout_at(deadline.into(), async {
                    let mut counts = users.lock().await;
                    // Keep the caller's scope and bind identity on the route so
                    // AFT resolves the path at the caller's root.
                    let handle = consumer
                        .open_route_scoped(
                            RouteTarget::ToolProvider {
                                module_id: "aft".into(),
                            },
                            identity.clone(),
                            scope.clone(),
                            options(),
                        )
                        .await
                        .map_err(|error| match error.route_open_refusal() {
                            Some(body) => refusal(body.clone()),
                            None => map_error(error),
                        })?;
                    // A daemon close can replace a handle while readers of the
                    // old handle are still unwinding. Count each handle separately.
                    *counts.entry(handle).or_default() += 1;
                    Ok::<_, WireError>((
                        handle,
                        FlowReadLease {
                            runtime: &self.handle,
                            consumer: consumer.clone(),
                            users: users.clone(),
                            handle: Some(handle),
                        },
                    ))
                })
                .await
                .map_err(timed_out)??;
                // This client API sends at most once, even for a busy refusal.
                let (_, reply) = consumer.request_cancellable_with_reply(
                    &handle,
                    body.clone(),
                    false,
                    options(),
                );
                let result = tokio::time::timeout_at(deadline.into(), reply).await;
                let _ = tokio::time::timeout_at(deadline.into(), lease.release()).await;
                match result.map_err(timed_out)? {
                    // The file read is a pure query. Losing its route is not a
                    // provider reply; it is safe to ask again on a replacement.
                    Err(error)
                        if retries < MAX_RETRIES
                            && Instant::now() < deadline
                            && retry_file_read(&error) =>
                    {
                        retries += 1;
                    }
                    reply => return decode_response(reply.map_err(map_error)?.body(), false),
                }
            }
        })
    }
    fn target_flow(
        &self,
        request: &crate::CallRequest,
        call: &crate::target_scope::TargetCall,
    ) -> Result<String, WireError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| WireError::NeverSent(e.to_string()))?
            .as_millis();
        let session = self
            .flow_scope_session()
            .filter(|s| s.synced)
            .ok_or_else(|| WireError::NeverSent("flow scope baseline unavailable".into()))?;
        let authorize = self
            .target_authorizer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| WireError::NeverSent("target authorization unavailable".into()))?;
        let pin = self
            .target_scopes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pinned(&request.run_id, &call.agent)
            .filter(|_| !call.replay)
            .map(str::to_owned);
        let lease = authorize(request, call, session, pin.as_deref())?;
        let selector = lease.scope.selector();
        let key = lease.scope.route_key();
        let ended = self
            .routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .ended(&key);
        if ended {
            if pin.as_deref() != Some(lease.scope.scope_ref.as_str())
                && matches!((lease.verify_current)(), Err(WireError::CatalogWaiting))
            {
                // A just-reserved lease can be ended by cutover before it is
                // even published. This is not the loss of the run's pinned lease.
                return Err(WireError::CatalogWaiting);
            }
            (lease.retire)()?;
            return Err(WireError::Refused {
                code: "scope_ended".into(),
                message: "target scope ended before dispatch".into(),
            });
        }
        let record = crate::flow_scope::target_record(
            &selector,
            request.flow_id.clone(),
            call.agent.clone(),
            lease.scope.delegates,
            lease.scope.expires_at_ms as u64,
            &lease.targets,
        );
        let accepted = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .authority
            .accepted_record(&record);
        if !accepted {
            if (lease.verify_current)()? == LeaseUse::ExistingOnly {
                return Err(WireError::CatalogWaiting);
            }
            let results = self.publish_flow_scopes(session, vec![record.clone()], Vec::new())?;
            if let Some(refused) = results
                .into_iter()
                .find(|r| r.outcome == ScopeRecordOutcome::Refused)
            {
                let code = refused.code.unwrap_or_else(|| "scope_unavailable".into());
                let message = refused
                    .message
                    .unwrap_or_else(|| "target scope was refused".into());
                (lease.report_result)(Some((code.clone(), message.clone())));
                if matches!(code.as_str(), "scope_expired" | "scope_epoch_ended") {
                    (lease.retire)()?;
                }
                return Err(WireError::Refused { code, message });
            }
        }
        let allowed = (lease.verify_current)()?;
        let state = self
            .flow_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if state.authority.session().connection != session.connection
            || !state.authority.accepted_record(&record)
        {
            return Err(WireError::NeverSent(
                "target scope changed before dispatch".into(),
            ));
        }
        {
            let mut routes = self.routes.lock().unwrap_or_else(|p| p.into_inner());
            if routes.ended(&key) {
                return Err(WireError::Refused {
                    code: "scope_ended".into(),
                    message: "target scope ended before dispatch".into(),
                });
            }
            if allowed == LeaseUse::ExistingOnly {
                // Verification cannot turn a missing route or a record this
                // call just published into retained authority.
                if !accepted || !routes.configured(&key) {
                    return Err(WireError::CatalogWaiting);
                }
            } else {
                routes.configure(&key, Some(crate::flow_scope::registered(&record)));
            }
        }
        if allowed == LeaseUse::Publish {
            self.target_scopes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pin(
                    &request.run_id,
                    &call.agent,
                    lease.scope,
                    i64::try_from(now).unwrap_or(i64::MAX),
                );
        }
        drop(state);
        (lease.report_result)(None);
        Ok(key)
    }
    fn grant_would_ask(
        &self,
        flow: &str,
        route: &str,
        agent: Option<&str>,
        module: &str,
        grant: &str,
    ) -> Result<bool, WireError> {
        let mut params = json!({"flow_id":flow,"items":[{"grant":grant}]});
        if let Some(agent) = agent {
            params["agent_id"] = json!(agent);
        }
        let reply = self.call_for_flow(
            route,
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            serde_json::to_vec(&management_body("grants.would_ask", params))
                .map_err(|e| WireError::NeverSent(e.to_string()))?,
            true,
            module,
            "grants.would_ask",
        )?;
        grant_verdict(&reply, grant)
    }
    fn provider_ready(
        &self,
        flow: &str,
        module: &str,
        action: &str,
    ) -> Result<(), crate::flow_refusal::FlowRefusal> {
        self.routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .ready(flow, module, action)
    }
    fn configure_flow(&self, flow: &str, scope: Option<crate::flow_scope::RegisteredScope>) {
        if scope.is_none() {
            self.run_watchers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(flow);
        }
        let dropped = {
            let state = self
                .flow_authority
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if scope.as_ref().is_some_and(|scope| {
                scope.selector.owner == crate::flow_scope::basal_principal()
                    && !state.authority.accepted(&scope.selector)
            }) {
                return;
            }
            self.routes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .configure(flow, scope)
        };
        if let Some(consumer) = self.consumer.get() {
            for handle in dropped {
                let _ = self
                    .handle
                    .block_on(consumer.close_handle(&handle, Default::default()));
            }
        }
    }
    fn retain_flow_routes(&self, flow_id: &str, live: &std::collections::HashSet<String>) {
        let dropped = self
            .routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain_flow_routes_for(flow_id, live);
        if let Some(consumer) = self.consumer.get() {
            for handle in dropped {
                let _ = self
                    .handle
                    .block_on(consumer.close_handle(&handle, Default::default()));
            }
        }
    }
    fn watch_run_scope(&self, run: &str, ended: Arc<RunScopeEnded>) {
        self.run_watchers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(run.into(), ended);
    }
    fn management_for_flow(
        &self,
        flow: &str,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        self.call_for_flow(
            flow,
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            serde_json::to_vec(&management_body(op, params))
                .map_err(|e| WireError::NeverSent(e.to_string()))?,
            true,
            module,
            op,
        )
    }
    fn tool_for_flow(
        &self,
        flow: &str,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
    ) -> Result<Value, WireError> {
        self.call_for_flow(
            flow,
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            serde_json::to_vec(&tool_body(name, arguments, call_key)?)
                .map_err(|e| WireError::NeverSent(e.to_string()))?,
            false,
            module,
            name,
        )
    }
    fn tool_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        let target = RouteTarget::ToolProvider {
            module_id: module.into(),
        };
        let mut request = tool_body(name, arguments, call_key)?;
        if let Some(preset) = &options.preset {
            request["preset"] = Value::String(preset.clone());
        }
        let body = serde_json::to_vec(&request).map_err(|e| WireError::NeverSent(e.to_string()))?;
        let consumer = self
            .consumer()
            .map_err(|error| contextual(error, module, name))?;
        // A re-opened attempt gets only what is left of the call's reply time.
        let deadline = std::time::Instant::now() + options.reply_timeout;
        // The program calling this tool owns no flow scope, so its route's
        // refusals reach it as the provider sent them.
        send_run_request(
            || {
                self.open_scoped_handle(
                    run,
                    &target,
                    Some(&options.identity),
                    options.identity.clone(),
                )
            },
            |handle| {
                self.handle.block_on(
                    consumer.request(
                        &handle,
                        body.clone(),
                        CallOptions {
                            timeout: deadline
                                .saturating_duration_since(std::time::Instant::now())
                                .max(Duration::from_millis(1)),
                            ..Default::default()
                        },
                    ),
                )
            },
            |handle, close_before_retry| {
                self.evict_retry_route(
                    consumer,
                    handle,
                    close_before_retry,
                    deadline.saturating_duration_since(Instant::now()),
                );
            },
            |error| run_reply_error(module, error),
            |error| {
                if options.routed {
                    // This is a bind failure, not a reply to the tool request.
                    routed_bind_error(error)
                } else {
                    route_refused(error)
                }
            },
        )
        .map_err(|mut error| {
            if let WireError::Typed(refusal) = &mut error
                && refusal.reason == crate::flow_refusal::RefusalReason::ModuleReloading
            {
                refusal.provider = module.into();
            }
            error
        })
        .and_then(|bytes| decode_response(&bytes, false))
    }
    fn role_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        arguments: Value,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        let target = RouteTarget::ToolProvider {
            module_id: module.into(),
        };
        let custody_deadline =
            std::time::Instant::now() + options.reply_timeout.min(Duration::from_secs(2));
        let handle = self
            .open_scoped_handle_with(
                run,
                &target,
                Some(&options.identity),
                options.identity.clone(),
                OpenOptions {
                    budget: Some(
                        custody_deadline.saturating_duration_since(std::time::Instant::now()),
                    ),
                    ..Default::default()
                },
            )
            .map_err(|error| {
                if is_remote(module) {
                    own_scope_end(error).map_or_else(|error| error, WireError::Typed)
                } else {
                    error
                }
            })?;
        // Custody requests carry no preset: the tool-provider role gives it
        // no meaning on these ops.
        let body = serde_json::to_vec(&subc_protocol::tool_call::ToolCallRequest::new(
            name, arguments,
        ))
        .map_err(|e| WireError::NeverSent(e.to_string()))?;
        let remaining = custody_deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(WireError::TimedOut(
                "custody request deadline passed".into(),
            ));
        }
        let reply = self.handle.block_on(self.consumer()?.request(
            &handle,
            body,
            CallOptions {
                timeout: remaining,
                ..Default::default()
            },
        ));
        if matches!(&reply, Err(CallError::StaleRouteHandle(_))) {
            self.routes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .closed(handle, false);
        }
        let bytes = reply.map_err(|error| run_reply_error(module, error))?;
        decode_response(&bytes, false)
    }
    fn hook_for_run(
        &self,
        run: &str,
        module: &str,
        call: Value,
        options: &RunToolOptions,
    ) -> Result<Value, WireError> {
        use cortexkit_role_step_transform_provider::{OpRequest, ops::TRANSFORM_HOOK};
        let target = RouteTarget::ToolProvider {
            module_id: module.into(),
        };
        let body = serde_json::to_vec(&OpRequest::new(TRANSFORM_HOOK, call))
            .map_err(|e| WireError::NeverSent(e.to_string()))?;
        let deadline = Instant::now() + options.reply_timeout;
        let left = || match deadline.saturating_duration_since(Instant::now()) {
            Duration::ZERO => Err(WireError::TimedOut("the time for the check is over".into())),
            left => Ok(left),
        };
        let consumer = self.consumer()?;
        let mut reopened = false;
        loop {
            let handle = self.open_scoped_handle_with(
                run,
                &target,
                Some(&options.identity),
                options.identity.clone(),
                OpenOptions {
                    budget: Some(left()?),
                    hooks: true,
                    ..Default::default()
                },
            )?;
            let reply = self.handle.block_on(consumer.request(
                &handle,
                body.clone(),
                CallOptions {
                    timeout: left()?,
                    ..Default::default()
                },
            ));
            // In both cases the module got nothing: the route is one of an
            // earlier connection, or the module is stopping for a restart.
            let not_sent = match &reply {
                Err(CallError::StaleRouteHandle(_)) => true,
                Err(error) => reloading_error(error).is_some(),
                Ok(_) => false,
            };
            if not_sent {
                self.evict_retry_route(
                    consumer,
                    handle,
                    !reopened && reply.as_ref().is_err_and(daemon_refused_reload),
                    deadline.saturating_duration_since(Instant::now()),
                );
                if !reopened {
                    reopened = true;
                    continue;
                }
            }
            let bytes = reply.map_err(|error| run_reply_error(module, error))?;
            return decode_response(&bytes, false);
        }
    }
    fn catalog(&self) -> Result<Value, WireError> {
        let consumer = self.consumer()?;
        let catalog = self
            .handle
            .block_on(consumer.catalog_list())
            .map_err(map_error)?;
        self.catalog_changes.observe(json!(catalog.generation));
        Ok(
            json!({"generation": catalog.generation, "modules": catalog.modules, "subc_ops": catalog.subc_ops}),
        )
    }
    /// The shared watch-fed copy when it is current, otherwise one read.
    fn catalog_snapshot(&self) -> Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError> {
        if let Some(snapshot) = self.cached_catalog_snapshot() {
            return Ok(snapshot);
        }
        self.read_catalog_snapshot(false)
    }
    fn cached_catalog_snapshot(&self) -> Option<Arc<crate::catalog_snapshot::CatalogSnapshot>> {
        self.shared_catalog.current()
    }
    fn refresh_catalog_snapshot(
        &self,
        seen: &Arc<crate::catalog_snapshot::CatalogSnapshot>,
    ) -> Option<Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError>> {
        // Only a copy served from the cache can be behind a module that just
        // registered; a copy this request read itself is already the newest.
        self.shared_catalog
            .is_serving(seen)
            .then(|| self.read_catalog_snapshot(true))
    }
    fn module_turned_off(&self, module: &str) -> bool {
        // The catalog lists a disabled module with its last registration, so
        // its lifecycle state is the cheap first test. A module listed in any
        // other state is not turned off, and a daemon that omits the state
        // keeps the caller's ordinary handling.
        let Ok(catalog) = self.catalog_snapshot() else {
            return false;
        };
        let Some(entry) = catalog.module(module) else {
            return false;
        };
        if entry.state != Some(subc_client_rs::CatalogState::Disabled) {
            return false;
        }
        // A module stopped for an update is listed as disabled too. Only the
        // daemon's refusal of a route says whether it expects the module
        // back, so open one. The open is unscoped, as ordinary calls are.
        let target = if entry.roles.iter().any(|role| {
            matches!(
                role,
                subc_protocol::manifest::ProviderRole::ToolProvider { .. }
            )
        }) {
            RouteTarget::ToolProvider {
                module_id: module.into(),
            }
        } else {
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            }
        };
        let Ok(consumer) = self.consumer() else {
            return false;
        };
        // The client stops at the first refusal that says the module is not
        // coming back. A refusal that invites a retry would otherwise keep
        // the probe waiting for the whole call timeout, and the answer is
        // already known: not turned off.
        let options = CallOptions {
            timeout: self.timeout,
            route_retry_deadline: MODULE_OFF_PROBE_DEADLINE.min(self.timeout),
            ..Default::default()
        };
        match self
            .handle
            .block_on(consumer.open_route(target, self.identity.clone(), options))
        {
            // The module came back since the catalog was read. The client
            // keeps the route for the calls that follow.
            Ok(_) => false,
            Err(error) => error.route_open_refusal().is_some_and(module_off_refusal),
        }
    }
    fn on_catalog_change(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        self.catalog_changes.subscribe(notify);
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.call(
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            management_body(op, params),
            true,
        )
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        self.bounded_management(module, op, params, timeout, ManagementReply::Envelope)
    }

    fn replacement_read(&self, timeout: Duration) -> Result<Value, WireError> {
        use crate::replacement;

        self.bounded_management(
            replacement::MODULE,
            replacement::READ,
            json!({}),
            timeout,
            ManagementReply::Bare,
        )
    }

    fn supports_identity_watch(&self) -> bool {
        true
    }

    fn open_catalog_status_watch(
        &self,
        token: Option<&str>,
    ) -> Result<Option<Box<dyn crate::catalog_consumer::StatusSubscription>>, WireError> {
        use crate::catalog_consumer::{self, SubcStatusWatch};
        use subc_client_rs::consumer::SubscribeOptions;

        let body = management_body(
            catalog_consumer::STATUS_WATCH,
            catalog_consumer::status_watch_params(token),
        );
        let bytes = serde_json::to_vec(&body).map_err(|e| WireError::NeverSent(e.to_string()))?;
        let subscription = self
            .handle
            .block_on(self.consumer()?.subscribe(
                RouteTarget::ManagementSurface {
                    module_id: catalog_consumer::MODULE.into(),
                },
                self.identity.clone(),
                bytes,
                SubscribeOptions {
                    route_open_timeout: self.timeout,
                    route_retry_deadline: self.timeout,
                    ..Default::default()
                },
            ))
            .map_err(map_error)?;
        Ok(Some(Box::new(SubcStatusWatch {
            handle: self.handle.clone(),
            subscription,
        })))
    }

    fn open_identity_watch(
        &self,
        token: Option<&str>,
    ) -> Result<Box<dyn crate::identity_watch::Subscription>, WireError> {
        use crate::identity_watch::{self, SubcWatch};
        use subc_client_rs::consumer::SubscribeOptions;

        let body = management_body(identity_watch::WATCH, identity_watch::params(token));
        let bytes = serde_json::to_vec(&body).map_err(|e| WireError::NeverSent(e.to_string()))?;
        let subscription = self
            .handle
            .block_on(self.consumer()?.subscribe(
                RouteTarget::ManagementSurface {
                    module_id: identity_watch::MODULE.into(),
                },
                self.identity.clone(),
                bytes,
                SubscribeOptions {
                    route_open_timeout: self.timeout,
                    route_retry_deadline: self.timeout,
                    ..Default::default()
                },
            ))
            .map_err(map_error)?;
        Ok(Box::new(SubcWatch {
            handle: self.handle.clone(),
            subscription,
        }))
    }

    fn open_residence_watch(&self) -> Result<Box<dyn crate::residence::Subscription>, WireError> {
        use crate::residence::{SubcWatch, WATCH};
        use subc_client_rs::consumer::SubscribeOptions;

        let body = management_body(WATCH, json!({}));
        let bytes = serde_json::to_vec(&body).map_err(|e| WireError::NeverSent(e.to_string()))?;
        let subscription = self
            .handle
            .block_on(self.consumer()?.subscribe(
                RouteTarget::ManagementSurface {
                    module_id: crate::identity_watch::MODULE.into(),
                },
                self.identity.clone(),
                bytes,
                SubscribeOptions {
                    route_open_timeout: self.timeout,
                    route_retry_deadline: self.timeout,
                    ..Default::default()
                },
            ))
            .map_err(map_error)?;
        Ok(Box::new(SubcWatch {
            handle: self.handle.clone(),
            subscription,
        }))
    }

    fn open_replacement_watch(
        &self,
    ) -> Result<Box<dyn crate::replacement::Subscription>, WireError> {
        use crate::replacement::{self, SubcWatch};
        use subc_client_rs::consumer::SubscribeOptions;

        let body = management_body(replacement::WATCH, json!({}));
        let bytes = serde_json::to_vec(&body).map_err(|e| WireError::NeverSent(e.to_string()))?;
        let subscription = self
            .handle
            .block_on(self.consumer()?.subscribe(
                RouteTarget::ManagementSurface {
                    module_id: replacement::MODULE.into(),
                },
                self.identity.clone(),
                bytes,
                SubscribeOptions {
                    route_open_timeout: self.timeout,
                    route_retry_deadline: self.timeout,
                    ..Default::default()
                },
            ))
            .map_err(map_error)?;
        Ok(Box::new(SubcWatch {
            handle: self.handle.clone(),
            subscription,
        }))
    }

    fn internal_service(
        &self,
        module: &str,
        service: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        let bytes = serde_json::to_vec(&management_body(op, params))
            .map_err(|e| WireError::NeverSent(e.to_string()))?;
        // A label of its own keeps move traffic on its own cached route.
        self.call_as(
            RouteTarget::InternalService {
                module_id: module.into(),
                service_id: service.into(),
            },
            BindIdentity::new("basal", "basal:agent-move"),
            bytes,
            true,
        )
    }
    fn tool(
        &self,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
    ) -> Result<Value, WireError> {
        let body = tool_body(name, arguments, call_key)?;
        self.call(
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            body,
            false,
        )
    }
    fn display_write(&self, module: &str, arguments: Value) -> Result<Value, WireError> {
        self.call(
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            json!({"name": "display.write", "arguments": arguments}),
            false,
        )
    }
    fn role_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &BindIdentity,
        module: &str,
        name: &str,
        arguments: Value,
    ) -> Result<Value, WireError> {
        // A role request names no call key and no preset in its envelope.
        let body = serde_json::to_vec(&subc_protocol::tool_call::ToolCallRequest::new(
            name, arguments,
        ))
        .map_err(|e| WireError::NeverSent(e.to_string()))?;
        self.read_on_run_scope(
            scope,
            identity,
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            body,
        )
    }

    fn management_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &BindIdentity,
        module: &str,
        op: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        let body = serde_json::to_vec(&management_body(op, params))
            .map_err(|e| WireError::NeverSent(e.to_string()))?;
        self.read_on_run_scope(
            scope,
            identity,
            RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            body,
        )
    }
}

impl SubcTransport {
    fn read_on_run_scope(
        &self,
        scope: &subc_protocol::scope::ScopeSelector,
        identity: &BindIdentity,
        target: RouteTarget,
        body: Vec<u8>,
    ) -> Result<Value, WireError> {
        let management = matches!(target, RouteTarget::ManagementSurface { .. });
        let options = || CallOptions {
            timeout: self.timeout,
            ..Default::default()
        };
        let consumer = self.consumer()?;
        self.handle.block_on(async {
            let handle = consumer
                .open_route_scoped(
                    target,
                    identity.clone(),
                    scope.clone(),
                    if management {
                        options()
                    } else {
                        run_tool_route_options(options())
                    },
                )
                .await
                .map_err(|error| {
                    // Keep the provider's bind refusal code (for example
                    // `principal_denied`), so the caller can tell a permanent
                    // refusal from a transient one. This route belongs to a
                    // program with no flow scope, so a flow code in it is the
                    // provider's own refusal, not a flow-scope diagnosis.
                    match error.route_open_refusal() {
                        Some(body) => provider_refusal(body.clone()),
                        None => map_error(error),
                    }
                })?;
            let result = consumer
                .request(&handle, body, options())
                .await
                .map_err(run_scope_error)
                .and_then(|bytes| decode_response(&bytes, management));
            // Callers pass identities that are not reused (one per codemode
            // run), so the route is closed rather than left in the client's
            // route cache.
            let _ = consumer.close_handle(&handle, Default::default()).await;
            result
        })
    }
}

/// The consumer capabilities every tool-provider route of a codemode run
/// declares: tool-result/v1 results and held replies.
fn run_tool_route_options(options: CallOptions) -> CallOptions {
    options
        .with_consumer_capability(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY)
        .expect("static capability")
        .with_consumer_capability("held-reply/v1")
        .expect("static capability")
        .with_consumer_capability(cortexkit_role_tool_provider::HELD_UPDATE_CAPABILITY)
        .expect("static capability")
}

/// The end of the run's own scope, if that is why a route could not be opened.
/// It is always typed here, because a plain refusal with the same code is the
/// answer of a provider on another computer.
fn own_scope_end(error: WireError) -> Result<crate::flow_refusal::FlowRefusal, WireError> {
    use crate::flow_refusal::{FlowRefusal, RefusalReason};
    match error {
        WireError::Typed(refusal)
            if matches!(
                refusal.reason,
                RefusalReason::ScopeEnded
                    | RefusalReason::ScopeNotLive
                    | RefusalReason::ScopeNotSynced
            ) =>
        {
            Ok(refusal)
        }
        WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. }
            if code == "scope_expired" =>
        {
            let mut refusal = FlowRefusal::new(RefusalReason::ScopeEnded, "", "");
            refusal.message = Some(message.into());
            Ok(refusal)
        }
        error => Err(error),
    }
}

/// Marks the refusal of a route as one of a call that was never sent. The end
/// of the run's own scope stays as it is, because it ends the run.
fn route_refused(error: WireError) -> WireError {
    match error {
        WireError::Refused { code, message } if code != "scope_expired" => {
            WireError::RouteRefused {
                code,
                message,
                detail: None,
            }
        }
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } if code != "scope_expired" => WireError::RouteRefused {
            code,
            message,
            detail: Some(detail),
        },
        error => error,
    }
}

fn routed_bind_error(error: WireError) -> WireError {
    let error = match own_scope_end(error) {
        Ok(refusal) => return WireError::Typed(refusal),
        Err(error) => error,
    };
    let message = match error {
        WireError::CatalogWaiting => return WireError::CatalogWaiting,
        WireError::Typed(refusal) => refusal.message().to_owned(),
        WireError::NeverSent(message)
        | WireError::Unknown(message)
        | WireError::ScopeCut(message)
        | WireError::TimedOut(message)
        | WireError::Unreadable(message) => message,
        WireError::Refused { code, message }
        | WireError::RefusedDetails { code, message, .. }
        | WireError::RouteRefused { code, message, .. } => {
            format!("{code}: {message}")
        }
    };
    WireError::NeverSent(message)
}

/// Sends one codemode tool request, opening (or reusing) its route with `open`
/// and sending with `send`. When the request provably never left basal, the
/// route is opened again and the request sent once more; a second such failure
/// is returned. Three failures qualify:
/// - the daemon refused the bind `scope_changed` or `scope_not_synced` (the
///   client has already retried these until its own deadline). Either means
///   no route was bound, so no request was sent; `scope_changed` means the run
///   scope's record changed while the bind was in flight, for example when
///   its owner re-pointed the scope's parent;
/// - the request was refused `StaleRouteHandle`, which the client returns
///   before writing a request frame: the cached route belongs to a closed
///   route or to a connection that has since been restored. `evict` drops it
///   so the next open binds a fresh route;
/// - the daemon refused the request because the module is stopping for a
///   restart; see [`reloading_error`]. The next open waits for the module.
///
/// Every other failure, including a `scope_changed` error frame the provider
/// sent after receiving the request, is returned without a resend: that
/// request may have reached the provider.
///
/// A refusal of the sent request is returned as `map_error` maps it,
/// so the program reads the provider's own code and message; a refused bind is
/// mapped by [`bind_error`] where the route is opened.
fn send_run_request<H: Copy>(
    mut open: impl FnMut() -> Result<H, WireError>,
    mut send: impl FnMut(H) -> Result<Vec<u8>, CallError>,
    mut evict: impl FnMut(H, bool),
    map_error: impl Fn(CallError) -> WireError,
    map_open_error: impl Fn(WireError) -> WireError,
) -> Result<Vec<u8>, WireError> {
    let mut reopened = false;
    loop {
        let handle = match open() {
            Ok(handle) => handle,
            Err(error)
                if !reopened
                    && matches!(
                        error.refusal_code(),
                        Some("scope_changed" | "scope_not_synced")
                    ) =>
            {
                reopened = true;
                continue;
            }
            Err(error) => return Err(map_open_error(error)),
        };
        let (error, marked_reload) = match send(handle) {
            Ok(bytes) => return Ok(bytes),
            Err(error @ CallError::StaleRouteHandle(_)) => (map_error(error), false),
            Err(error) => match reloading_error(&error) {
                Some(refusal) => (WireError::Typed(refusal), daemon_refused_reload(&error)),
                None => return Err(map_error(error)),
            },
        };
        evict(handle, marked_reload && !reopened);
        if reopened {
            return Err(error);
        }
        reopened = true;
    }
}

pub fn contextual(error: WireError, module: &str, action: &str) -> WireError {
    match error {
        WireError::Typed(mut refusal) => {
            refusal.provider = module.into();
            refusal.action = action.into();
            WireError::Typed(refusal)
        }
        WireError::Refused { code, message } => {
            let error = refusal(subc_protocol::ErrorBody::new(code, message));
            if matches!(error, WireError::Typed(_)) {
                contextual(error, module, action)
            } else {
                error
            }
        }
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } => {
            let error = refusal(subc_protocol::ErrorBody::new(code, message).with_detail(detail));
            if matches!(error, WireError::Typed(_)) {
                contextual(error, module, action)
            } else {
                error
            }
        }
        other => other,
    }
}

fn grant_verdict(reply: &Value, grant: &str) -> Result<bool, WireError> {
    let bad = || WireError::Unreadable("invalid grant diagnostic reply".into());
    let items = reply["items"].as_array().ok_or_else(bad)?;
    if items.len() != 1
        || items[0]["grant"].as_str() != Some(grant)
        || items[0]["reason"].as_str().is_none()
    {
        return Err(bad());
    }
    match items[0]["verdict"].as_str() {
        Some("yes") => Ok(true),
        Some("no" | "would_ask") => Ok(false),
        _ => Err(bad()),
    }
}

pub(crate) fn decode_response(response: &[u8], management: bool) -> Result<Value, WireError> {
    let mut value: Value =
        serde_json::from_slice(response).map_err(|e| WireError::Unreadable(e.to_string()))?;
    if !management {
        return Ok(value);
    }
    let object = value
        .as_object_mut()
        .ok_or_else(|| WireError::Unreadable("management reply is not an object".into()))?;
    if let Some(error) = object.remove("error") {
        let body: subc_protocol::ErrorBody = serde_json::from_value(error)
            .map_err(|e| WireError::Unreadable(format!("invalid error envelope: {e}")))?;
        return Err(refusal(body));
    }
    object
        .remove("result")
        .ok_or_else(|| WireError::Unreadable("missing management result".into()))
}

pub fn management_body(op: &str, params: Value) -> Value {
    json!({"method":op,"params":params})
}
pub fn tool_body(name: &str, arguments: Value, call_key: &str) -> Result<Value, WireError> {
    let mut request = subc_protocol::tool_call::ToolCallRequest::new(name, arguments);
    request.call_key = Some(call_key.to_owned());
    serde_json::to_value(request).map_err(|e| WireError::NeverSent(e.to_string()))
}

#[cfg(test)]
#[path = "run_scope_wire_tests.rs"]
mod run_scope_wire_tests;

#[cfg(test)]
#[path = "hook_route_tests.rs"]
mod hook_route_tests;

#[cfg(test)]
#[path = "catalog_watch_wire_tests.rs"]
mod catalog_watch_wire_tests;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::UnknownReason;
    use subc_protocol::{Flags, Frame, FrameType, Priority};

    #[test]
    fn only_a_disabled_module_the_daemon_does_not_expect_back_is_turned_off() {
        let refusal = |code: &str, detail: Option<Value>| {
            let body = subc_protocol::ErrorBody::new(code, "module_id 'plexus' is not active");
            module_off_refusal(&match detail {
                Some(detail) => body.with_detail(detail),
                None => body,
            })
        };
        // The shape the daemon sends for a module the operator disabled.
        assert!(refusal(
            "target_unavailable",
            Some(json!({"state":"disabled","expected_back":false}))
        ));
        // Stopped for an update: same state, but the daemon expects it back.
        assert!(!refusal(
            "target_unavailable",
            Some(
                json!({"state":"disabled","expected_back":true,"reason":"updating","until_ms":1_800_000_600_000_u64})
            )
        ));
        // A restore stops callers from waiting, not from keeping their packages.
        assert!(!refusal(
            "target_unavailable",
            Some(json!({"reason":"restoring","state":"disabled","expected_back":false}))
        ));
        // A daemon that could not read its recovery verdict omits it.
        assert!(!refusal(
            "target_unavailable",
            Some(json!({"state":"disabled"}))
        ));
        assert!(!refusal("target_unavailable", None));
        // A crashed module that will not restart is broken, not turned off.
        assert!(!refusal(
            "target_unavailable",
            Some(json!({"state":"failed","expected_back":false}))
        ));
        // A live module without the requested role is not turned off either.
        assert!(!refusal(
            "target_unavailable",
            Some(json!({"reason":"role_not_provided","expected_back":false}))
        ));
        assert!(!refusal(
            "unknown_module",
            Some(json!({"state":"disabled","expected_back":false}))
        ));
        assert!(!refusal(
            "target_unavailable",
            Some(json!({"state":"disabled","expected_back":"false"}))
        ));
    }
    #[test]
    fn observed_catalog_generation_wakes_once_per_change() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let changes = CatalogChanges::default();
        let wakes = Arc::new(AtomicUsize::new(0));
        let count = wakes.clone();
        changes.subscribe(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        changes.observe(json!(1));
        changes.observe(json!(1));
        changes.observe(json!(2));
        assert_eq!(wakes.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn observed_catalog_generation_wakes_both_subscribers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let changes = CatalogChanges::default();
        let wakes = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        for count in &wakes {
            let count = count.clone();
            changes.subscribe(Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
            }));
        }
        changes.observe(json!(1));
        changes.observe(json!(1));
        for count in &wakes {
            assert_eq!(count.load(Ordering::SeqCst), 1);
        }
    }

    fn registered() -> crate::flow_scope::RegisteredScope {
        crate::flow_scope::RegisteredScope {
            selector: crate::flow_scope::FlowScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                scope_ref: "flow:stale".into(),
                epoch: 1,
            },
            targets: ["broca".into()].into_iter().collect(),
        }
    }
    #[test]
    fn opening_a_route_does_not_hold_the_control_table_lock() {
        let (entered, received) = std::sync::mpsc::sync_channel(1);
        let (release, paused) = tokio::sync::oneshot::channel();
        with_paused_open(Some((entered, paused)), |transport, _, _, _| {
            transport.configure_flow("a", Some(registered()));
            let opening = transport.clone();
            let thread = std::thread::spawn(move || {
                opening.scoped_handle(
                    "a",
                    &RouteTarget::ManagementSurface {
                        module_id: "broca".into(),
                    },
                    "echo",
                )
            });
            received.recv_timeout(Duration::from_secs(10)).unwrap();
            // The daemon has not replied yet; control pushes must still be able
            // to acquire the table. Release and join before reporting failure.
            let unlocked = transport.routes.try_lock().is_ok();
            release.send(()).unwrap();
            thread.join().unwrap().unwrap();
            assert!(
                unlocked,
                "route open held the control table while awaiting the daemon"
            );
        });
    }
    #[test]
    fn stale_handle_does_not_leave_a_scope_tombstone() {
        with_scoped_transport(|transport, _, _, _| {
            let scope = registered();
            transport.configure_flow("a", Some(scope.clone()));
            let target = RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            };
            let handle = transport
                .scoped_handle("a", &target, "echo")
                .unwrap()
                .unwrap();
            transport
                .handle
                .block_on(
                    transport
                        .consumer()
                        .unwrap()
                        .close_handle(&handle, Default::default()),
                )
                .unwrap();
            assert!(matches!(
                transport.management_for_flow("a", "broca", "echo", json!({})),
                Err(WireError::NeverSent(_))
            ));
            // A reconnect and the same core selector must not preserve a local stale handle.
            transport.routes.lock().unwrap().connection_restored();
            transport.configure_flow("a", Some(scope));
            assert_eq!(
                transport
                    .management_for_flow("a", "broca", "echo", json!({"n":1}))
                    .unwrap(),
                json!({"n":1})
            );
        });
    }
    #[test]
    fn stale_handle_mapping_keeps_the_client_handle_detail() {
        with_scoped_transport(|transport, _, _, _| {
            transport.configure_flow("a", Some(registered()));
            let handle = transport
                .scoped_handle(
                    "a",
                    &RouteTarget::ManagementSurface {
                        module_id: "broca".into(),
                    },
                    "echo",
                )
                .unwrap()
                .unwrap();
            assert!(
                matches!(map_error(CallError::StaleRouteHandle(handle)), WireError::NeverSent(detail) if detail.contains(&format!("{handle:?}")))
            );
        });
    }
    #[test]
    fn malformed_management_errors_are_unreadable_not_connection_loss() {
        for bytes in [
            br#"{"error":{}}"#.as_slice(),
            br#"{"error":{"code":"resource_busy","message":"busy"}}"#.as_slice(),
        ] {
            assert_eq!(
                decode_response(bytes, true).unwrap_err().unknown_reason(),
                Some(UnknownReason::ReplyUnreadable)
            );
        }
    }

    fn with_scoped_transport(
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_paused_open(None, test);
    }

    fn with_paused_open(
        pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_paused_open_timeout(pause, Duration::from_secs(10), test);
    }

    /// How long the fixture daemon holds a `slow_echo` reply. A test that
    /// passes a shorter `call_timeout` to `with_paused_open_timeout` gets the
    /// reply only if the call's own `reply_timeout` replaces that timeout.
    const SLOW_ECHO_DELAY: Duration = Duration::from_millis(500);

    /// `with_paused_open` with `call_timeout` as the consumer's default
    /// per-call timeout instead of 10 s.
    fn with_paused_open_timeout(
        pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        call_timeout: Duration,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_request_observer(pause, call_timeout, |_, _| {}, test);
    }

    fn with_request_observer(
        pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        call_timeout: Duration,
        observe: impl Fn(u16, &[u8]) + Send + 'static,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_reply_override(pause, call_timeout, observe, |_| None, test);
    }

    pub(crate) fn with_secret_use_reply(
        ty: subc_protocol::FrameType,
        bytes: &'static [u8],
        test: impl FnOnce(Arc<SubcTransport>),
    ) {
        with_reply_override(
            None,
            Duration::from_secs(10),
            |_, _| {},
            move |body| (body["method"] == "secret.use").then(|| (ty, bytes.to_vec())),
            |transport, opens, calls, _| {
                test(transport);
                assert_eq!(opens.lock().unwrap()[0]["target"]["module_id"], "claustrum");
                let calls = calls.lock().unwrap();
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(_, body)| body["method"] == "secret.use")
                        .count(),
                    1,
                    "{calls:?}"
                );
            },
        );
    }

    /// `answer` can give a request's reply. An empty one means that the module
    /// never answers.
    pub(super) fn with_reply_override(
        pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        call_timeout: Duration,
        observe: impl Fn(u16, &[u8]) + Send + 'static,
        answer: impl Fn(&Value) -> Option<(subc_protocol::FrameType, Vec<u8>)> + Send + 'static,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_reply_frames(
            pause,
            call_timeout,
            observe,
            move |body| {
                answer(body).map(|(ty, bytes)| {
                    if bytes.is_empty() {
                        Vec::new()
                    } else {
                        vec![(ty, bytes)]
                    }
                })
            },
            test,
        );
    }

    /// Reply to one request with zero or more frames on its correlation id.
    pub(crate) fn with_reply_frames(
        pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        call_timeout: Duration,
        observe: impl Fn(u16, &[u8]) + Send + 'static,
        answer: impl Fn(&Value) -> Option<Vec<(FrameType, Vec<u8>)>> + Send + 'static,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        with_scripted_daemon(
            pause,
            call_timeout,
            observe,
            move |frame, body| {
                if frame.header.ty != FrameType::Request {
                    return None;
                }
                answer(body).map(|frames| {
                    frames
                        .into_iter()
                        .map(|(ty, bytes)| reply_frame(frame, ty, bytes))
                        .collect()
                })
            },
            test,
        );
    }

    fn reply_frame(request: &Frame, ty: FrameType, bytes: Vec<u8>) -> Frame {
        Frame::build(
            ty,
            Flags::new(false, Priority::Passive, false),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            bytes,
        )
        .unwrap()
    }

    fn with_scripted_daemon(
        mut pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        call_timeout: Duration,
        observe: impl Fn(u16, &[u8]) + Send + 'static,
        mut script: impl FnMut(&Frame, &Value) -> Option<Vec<Frame>> + Send + 'static,
        test: impl FnOnce(
            Arc<SubcTransport>,
            Arc<Mutex<Vec<Value>>>,
            Arc<Mutex<Vec<(u16, Value)>>>,
            std::sync::mpsc::Receiver<()>,
        ),
    ) {
        use std::sync::atomic::{AtomicU64, Ordering};
        use subc_transport::connection_file::{
            ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic,
        };
        use subc_transport::{authenticate_server, read_frame, write_frame};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "basal-scoped-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("subc-connection.json");
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind(("127.0.0.1", 0)))
            .unwrap();
        let address = listener.local_addr().unwrap();
        let info = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: address.port(),
            }],
            key: vec![7; 32],
            daemon_id: [9; 16],
            pid: std::process::id(),
            daemon_ver: "0.44.5".into(),
        };
        write_atomic(&file, &info).unwrap();
        let opens = Arc::new(Mutex::new(Vec::<Value>::new()));
        let records = opens.clone();
        let calls = Arc::new(Mutex::new(Vec::<(u16, Value)>::new()));
        let recorded_calls = calls.clone();
        let scope_closed = Arc::new(tokio::sync::Notify::new());
        let close_applied = scope_closed.clone();
        let daemon = runtime.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                &info.key,
                &info.daemon_id,
                "0.44.5",
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            while let Some(frame) = read_frame(&mut stream).await.unwrap() {
                let body = if frame.header.ty == FrameType::Request {
                    observe(frame.header.channel, &frame.body);
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    recorded_calls.lock().unwrap().push((frame.header.channel, body.clone()));
                    body
                } else {
                    Value::Null
                };
                if let Some(replies) = script(&frame, &body) {
                    for reply in replies {
                        write_frame(&mut stream, &reply).await.unwrap();
                    }
                    continue;
                }
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                if body["method"] == "cut_scope" {
                    let push=Frame::build(FrameType::Push,Flags::new(false,Priority::Passive,false),0,0,0,
                        serde_json::to_vec(&json!({"op":"route.closed","channels":[frame.header.channel],"reason":"scope_ended"})).unwrap()).unwrap();
                    write_frame(&mut stream,&push).await.unwrap();
                    scope_closed.notified().await;
                    break;
                }
                let end_scope = body["method"] == "end_scope";
                if body["name"] == "changed_after_send" {
                    // The provider received the request and answers with an
                    // Error frame whose code is scope_changed.
                    let error = Frame::build(
                        FrameType::Error,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({"code":"scope_changed","message":"changed"}))
                            .unwrap(),
                    )
                    .unwrap();
                    write_frame(&mut stream, &error).await.unwrap();
                    continue;
                }
                if body["op"] == "route.open" && let Some((entered, release)) = pause.take() {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                if body["op"] == "route.open"
                    && let Some(code) = body["target"]["module_id"].as_str().and_then(|id| id.strip_prefix("refuse-"))
                {
                    records.lock().unwrap().push(body.clone());
                    let error = Frame::build(
                        FrameType::Error,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({"code":code,"message":"opaque route refusal"})).unwrap(),
                    ).unwrap();
                    write_frame(&mut stream, &error).await.unwrap();
                    continue;
                }
                let reply = if body["op"] == "route.open" {
                    let mut records = records.lock().unwrap();
                    records.push(body);
                    json!({"op":"route.open","route_channel":10+records.len(),"route_epoch":1})
                } else if body["method"] == "grants.would_ask" {
                    json!({"result":{"items":[{"grant":body["params"]["items"][0]["grant"],"verdict":"yes","reason":"allowed"}]}})
                } else if body["method"] == "refuse" {
                    json!({"error":{"code":"scope_ended","message":"ended"}})
                } else if body["op"] == "file.read_exact" {
                    // AFT answers the flat read with a bare object, unwrapped.
                    json!({"path":body["path"]})
                } else if body["name"] == "display.write" {
                    json!({"result":"stored"})
                } else if body["name"] == "echo" || body["name"] == "slow_echo" {
                    if body["name"] == "slow_echo" { tokio::time::sleep(SLOW_ECHO_DELAY).await; }
                    body["arguments"].clone()
                } else {
                    json!({"result":body["params"]})
                };
                let response = Frame::build(
                    FrameType::Response,
                    Flags::new(false, Priority::Passive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &response).await.unwrap();
                if end_scope {
                    let push = Frame::build(
                        FrameType::Push,
                        Flags::new(false, Priority::Passive, false),
                        0,
                        0,
                        0,
                        serde_json::to_vec(
                            &json!({"op":"route.closed","channels":[11],"reason":"scope_expired"}),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                    write_frame(&mut stream, &push).await.unwrap();
                }
            }
        });
        let (closed, close_seen) = std::sync::mpsc::sync_channel(1);
        let transport = SubcTransport::connect_with_file(
            call_timeout,
            Some(&file),
            Some(Arc::new(move || {
                closed.send(()).unwrap();
                close_applied.notify_one();
            })),
        )
        .unwrap();
        test(transport.clone(), opens, calls, close_seen);
        daemon.abort();
        drop(transport);
        drop(runtime);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn display_write_uses_basal_unscoped_tool_provider_route() {
        with_scoped_transport(|transport, opens, calls, _| {
            let args = json!({"call_key":"synthetic-call"});
            assert_eq!(
                transport.display_write("chat-views", args.clone()).unwrap(),
                json!({"result":"stored"})
            );
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1);
            assert_eq!(
                opens[0]["target"],
                json!({"kind":"tool_provider","module_id":"chat-views"})
            );
            assert!(opens[0]["scope"].is_null());
            assert_eq!(
                opens[0]["identity"],
                serde_json::to_value(&transport.identity).unwrap()
            );
            let calls = calls.lock().unwrap();
            let writes: Vec<_> = calls
                .iter()
                .filter(|(_, body)| body["name"] == "display.write")
                .collect();
            assert_eq!(
                writes,
                vec![&(11, json!({"name":"display.write","arguments":args}))]
            );
        });
    }

    #[test]
    fn flow_file_reads_open_aft_on_the_exact_invoking_scope() {
        with_scoped_transport(|transport, opens, calls, _| {
            let selector = subc_protocol::scope::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "flow-read/call",
                Some(1),
            );
            let identity = BindIdentity::new("agent", "session");
            for path in ["flow.js", "flow.json"] {
                assert_eq!(
                    transport
                        .flow_read_exact(&selector, &identity, path)
                        .unwrap(),
                    json!({"path":path})
                );
            }
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 2);
            for open in opens.iter() {
                assert_eq!(
                    open["target"],
                    json!({"kind":"tool_provider","module_id":"aft"})
                );
                assert_eq!(open["scope"], serde_json::to_value(&selector).unwrap());
                assert_eq!(open["identity"], serde_json::to_value(&identity).unwrap());
            }
            let calls = calls.lock().unwrap();
            let reads: Vec<_> = calls
                .iter()
                .filter(|(_, body)| body["op"] == "file.read_exact")
                .collect();
            assert_eq!(reads.len(), 2);
            assert_eq!(reads[0].0, 11);
            assert_eq!(reads[1].0, 12);
        });
    }

    #[test]
    fn flow_file_reads_share_a_route_until_the_last_reply() {
        let timeout = Duration::from_secs(10);
        let (first_seen, first_sent) = std::sync::mpsc::channel();
        let (mut first, mut second) = (None, None);
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        with_scripted_daemon(
            None,
            timeout,
            |_, _| {},
            move |frame, body| {
                if frame.header.ty == FrameType::Goodbye {
                    recorded
                        .lock()
                        .unwrap()
                        .push(("goodbye", frame.header.channel));
                }
                match (body["op"].as_str(), body["path"].as_str()) {
                    (Some("file.read_exact"), Some("flow.js")) => {
                        first = Some(reply_frame(
                            frame,
                            FrameType::Response,
                            br#"{"path":"flow.js"}"#.to_vec(),
                        ));
                        first_seen.send(()).unwrap();
                        Some(vec![])
                    }
                    (Some("file.read_exact"), Some("flow.json")) => {
                        second = Some(reply_frame(
                            frame,
                            FrameType::Response,
                            br#"{"path":"flow.json"}"#.to_vec(),
                        ));
                        Some(vec![first.take().unwrap()])
                    }
                    (Some("catalog.list"), _) => {
                        // The control request follows all previously queued goodbyes.
                        recorded.lock().unwrap().push(("barrier", 0));
                        let reply = reply_frame(
                            frame,
                            FrameType::Response,
                            br#"{"op":"catalog.list","generation":1,"modules":[],"subc_ops":[]}"#
                                .to_vec(),
                        );
                        Some(second.take().into_iter().chain([reply]).collect())
                    }
                    _ => None,
                }
            },
            |transport, opens, calls, _| {
                let selector = ScopeSelector::new(
                    subc_protocol::Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    "head/parallel",
                    Some(1),
                );
                let identity = BindIdentity::new("runner", "head-session");
                let barrier = || {
                    transport
                        .handle
                        .block_on(transport.consumer().unwrap().catalog_list())
                        .unwrap();
                };
                std::thread::scope(|threads| {
                    let first = threads
                        .spawn(|| transport.flow_read_exact(&selector, &identity, "flow.js"));
                    first_sent.recv_timeout(timeout).unwrap();
                    let second = threads
                        .spawn(|| transport.flow_read_exact(&selector, &identity, "flow.json"));
                    assert_eq!(first.join().unwrap().unwrap(), json!({"path":"flow.js"}));
                    barrier();
                    assert_eq!(second.join().unwrap().unwrap(), json!({"path":"flow.json"}));
                });
                barrier();
                assert_eq!(opens.lock().unwrap().len(), 1);
                let read_channels: Vec<_> = calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, body)| body["op"] == "file.read_exact")
                    .map(|(channel, _)| *channel)
                    .collect();
                assert_eq!(read_channels, [11, 11]);
                assert_eq!(
                    *events.lock().unwrap(),
                    [("barrier", 0), ("goodbye", 11), ("barrier", 0)]
                );
            },
        );
    }

    #[test]
    fn flow_file_reads_reopen_after_goodbye_with_at_most_two_retries() {
        for closes in [1, 3] {
            let mut remaining = closes;
            with_scripted_daemon(
                None,
                Duration::from_secs(10),
                |_, _| {},
                move |frame, body| {
                    if body["op"] != "file.read_exact" || remaining == 0 {
                        return None;
                    }
                    remaining -= 1;
                    Some(vec![
                        Frame::build(
                            FrameType::Goodbye,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            0,
                            Vec::new(),
                        )
                        .unwrap(),
                    ])
                },
                |transport, opens, calls, _| {
                    let scope = ScopeSelector::new(
                        subc_protocol::Principal::Reserved {
                            module_id: "prefrontal".into(),
                        },
                        "head/reopen",
                        Some(1),
                    );
                    let identity = BindIdentity::new("runner", "head-session");
                    let result = transport.flow_read_exact(&scope, &identity, "flow.js");
                    let channels: &[u16] = if closes == 1 {
                        assert_eq!(result.unwrap(), json!({"path":"flow.js"}));
                        &[11, 12]
                    } else {
                        assert!(matches!(result, Err(WireError::Unknown(_))), "{result:?}");
                        &[11, 12, 13]
                    };
                    let reads: Vec<_> = calls
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, body)| body["op"] == "file.read_exact")
                        .cloned()
                        .collect();
                    let expected: Vec<_> = channels
                        .iter()
                        .map(|&channel| (channel, json!({"op":"file.read_exact","path":"flow.js"})))
                        .collect();
                    assert_eq!(reads, expected);
                    let opens = opens.lock().unwrap();
                    assert_eq!(opens.len(), channels.len());
                    assert!(opens.windows(2).all(|pair| pair[0] == pair[1]));
                },
            );
        }
    }

    #[test]
    fn flow_file_reads_do_not_repeat_a_provider_refusal() {
        with_reply_override(
            None,
            Duration::from_secs(10),
            |_, _| {},
            |body| {
                (body["op"] == "file.read_exact").then(|| {
                    (
                        FrameType::Error,
                        br#"{"code":"path_outside_root","message":"outside the project"}"#.to_vec(),
                    )
                })
            },
            |transport, opens, calls, _| {
                let scope = ScopeSelector::new(
                    subc_protocol::Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    "head/refusal",
                    Some(1),
                );
                let identity = BindIdentity::new("runner", "head-session");
                let error = transport
                    .flow_read_exact(&scope, &identity, "flow.js")
                    .unwrap_err();
                assert_eq!(error.refusal_code(), Some("path_outside_root"));
                assert_eq!(opens.lock().unwrap().len(), 1);
                assert_eq!(
                    calls
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, body)| body["op"] == "file.read_exact")
                        .count(),
                    1
                );
            },
        );
    }

    #[test]
    fn flow_file_reads_pin_head_scope_request_bytes() {
        use sha2::{Digest, Sha256};
        use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeSelector, ScopeStamp};

        let frames = Arc::new(Mutex::new(Vec::new()));
        let captured = frames.clone();
        with_request_observer(
            None,
            Duration::from_secs(10),
            move |channel, body| captured.lock().unwrap().push((channel, body.to_vec())),
            |transport, _, _, _| {
                let stamp = ScopeStamp::new(
                    subc_protocol::Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    "head/fixture",
                    37,
                    ScopeKind::Head,
                )
                .with_attributes(ScopeAttributes::new().with_agent_id(Some("fixture-agent".into())))
                .with_owner_authorized(true);
                let scope =
                    ScopeSelector::new(stamp.owner, stamp.scope_ref, Some(stamp.scope_epoch));
                // A head's install reads carry the head's own bind identity;
                // Thalamus-hosted heads bind as `runner`.
                let identity = BindIdentity::new("runner", "fixture-session");
                assert_eq!(
                    transport
                        .flow_read_exact(&scope, &identity, "flows/sample.js")
                        .unwrap(),
                    json!({"path":"flows/sample.js"})
                );

                let frames = frames.lock().unwrap();
                let body_for = |channel, op| {
                    let mut matches = frames.iter().filter(|(ch, body)| {
                        *ch == channel && serde_json::from_slice::<Value>(body).unwrap()["op"] == op
                    });
                    let body = &matches.next().expect("request not captured").1;
                    assert!(matches.next().is_none(), "duplicate {op} request");
                    std::str::from_utf8(body).unwrap()
                };
                let open = body_for(0, "route.open");
                let request = body_for(11, "file.read_exact");
                let sample =
                    format!("{{\n  \"route_open\": {open},\n  \"request\": {request}\n}}\n");
                let sums = format!("{:x}  request.json\n", Sha256::digest(sample.as_bytes()));
                let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../test-vectors/flow-head-read-v1");
                let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some_and(|v| v == "1");
                for (name, bytes) in [("request.json", sample), ("SHA256SUMS", sums)] {
                    let path = dir.join(name);
                    if write {
                        std::fs::write(&path, &bytes).unwrap();
                    }
                    assert_eq!(
                        std::fs::read(&path).unwrap(),
                        bytes.as_bytes(),
                        "{}",
                        path.display()
                    );
                }
            },
        );
    }

    #[test]
    fn role_on_run_scope_binds_the_run_scope_with_no_call_key_and_closes_it() {
        with_scoped_transport(|transport, opens, calls, _| {
            let identity = BindIdentity::new("runner", "basal:codemode:run-1");
            let scope = subc_protocol::scope::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "run-1",
                Some(19),
            );
            assert_eq!(
                transport
                    .role_on_run_scope(&scope, &identity, "aft", "echo", json!({"n":1}))
                    .unwrap(),
                json!({"n":1})
            );
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1);
            assert_eq!(opens[0]["scope"], serde_json::to_value(&scope).unwrap());
            assert_eq!(
                opens[0]["identity"],
                serde_json::to_value(&identity).unwrap()
            );
            let calls = calls.lock().unwrap();
            let sent = calls
                .iter()
                .find(|(_, body)| body["name"] == "echo")
                .unwrap();
            assert_eq!(sent.0, 11, "sent on the route opened under the run scope");
            assert!(sent.1.get("call_key").is_none(), "{}", sent.1);
        });
    }

    #[test]
    fn management_on_run_scope_uses_the_run_selector_and_management_surface() {
        let observe = |channel, body: &[u8]| {
            if channel != 0 {
                let expected = include_bytes!(
                    "../../../test-vectors/ability-access-v1/list.codemode.request.json"
                );
                assert_eq!(body, expected.strip_suffix(b"\n").unwrap());
            }
        };
        let timeout = Duration::from_secs(10);
        with_request_observer(None, timeout, observe, |transport, opens, calls, _| {
            let identity = crate::run_scope::catalog_read_identity("run-1");
            let scope = subc_protocol::scope::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "run-1",
                Some(19),
            );
            let params = json!({"agent_id":"agent"});
            // Repeat the request to check that the first read released its
            // route rather than leaving a cached handle for the same scope.
            for _ in 0..2 {
                assert_eq!(
                    transport
                        .management_on_run_scope(
                            &scope,
                            &identity,
                            "cerebellum",
                            "ability_access.list",
                            params.clone(),
                        )
                        .unwrap(),
                    params
                );
            }
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 2);
            for open in opens.iter() {
                assert_eq!(open["scope"], serde_json::to_value(&scope).unwrap());
                assert_eq!(open["identity"], serde_json::to_value(&identity).unwrap());
                assert_eq!(
                    open["target"],
                    serde_json::to_value(RouteTarget::ManagementSurface {
                        module_id: "cerebellum".into(),
                    })
                    .unwrap()
                );
            }
            let calls = calls.lock().unwrap();
            for channel in [11, 12] {
                let on_route: Vec<_> = calls.iter().filter(|(ch, _)| *ch == channel).collect();
                assert_eq!(on_route.len(), 1);
                assert_eq!(
                    on_route[0].1,
                    json!({"method":"ability_access.list", "params":params})
                );
            }
        });
    }

    #[test]
    fn grant_polling_never_uses_an_unscoped_route() {
        with_scoped_transport(|transport, opens, calls, _| {
            // A copy from the Catalog has its install id in the key, so the
            // ordinary key of the same flow and version finds no route.
            let route = crate::flow_scope::catalog_flow_route_key("flow-a", 1, "install-a");
            assert!(
                transport
                    .grant_would_ask("flow-a", &route, Some("owner"), "mock", "g1.ref")
                    .is_err()
            );
            assert!(opens.lock().unwrap().is_empty());
            let mut scope = registered();
            scope.targets.insert("mock".into());
            transport.configure_flow(&route, Some(scope));
            assert!(
                transport
                    .grant_would_ask("flow-a", &route, Some("owner"), "mock", "g1.ref")
                    .unwrap()
            );
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1);
            assert!(opens[0].get("scope").is_some());
            let calls = calls.lock().unwrap();
            let poll = calls
                .iter()
                .find(|(_, body)| body["method"] == "grants.would_ask")
                .unwrap();
            assert_eq!(poll.0, 11);
            assert_eq!(
                poll.1["params"],
                json!({"agent_id":"owner","flow_id":"flow-a","items":[{"grant":"g1.ref"}]})
            );
        });
    }

    #[test]
    fn grant_reply_must_name_the_requested_reference_and_known_verdict() {
        assert!(
            grant_verdict(
                &json!({"items":[{"grant":"g","verdict":"yes","reason":"allowed"}]}),
                "g"
            )
            .unwrap()
        );
        for verdict in ["no", "would_ask"] {
            assert!(
                !grant_verdict(
                    &json!({"items":[{"grant":"g","verdict":verdict,"reason":"blocked"}]}),
                    "g"
                )
                .unwrap()
            );
        }
        for reply in [
            json!({"items":[]}),
            json!({"items":[{"grant":"foreign","verdict":"yes","reason":"allowed"}]}),
            json!({"items":[{"grant":"g","verdict":"unknown","reason":"allowed"}]}),
        ] {
            assert!(grant_verdict(&reply, "g").is_err());
        }
    }

    #[test]
    fn run_tool_routes_carry_no_project_fields_and_outlive_transport_fallback_wait() {
        // The 200 ms consumer call timeout is shorter than SLOW_ECHO_DELAY,
        // so the reply comes back only because the 2 s per-call
        // reply_timeout replaces the consumer's fallback wait.
        let call_timeout = Duration::from_millis(200);
        with_paused_open_timeout(None, call_timeout, |transport, opens, calls, _| {
            let selector = crate::flow_scope::FlowScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                scope_ref: "run-scope".into(),
                epoch: 19,
            };
            transport.configure_flow(
                "codemode:run",
                Some(crate::flow_scope::RegisteredScope {
                    selector: selector.clone(),
                    targets: ["mock".into()].into_iter().collect(),
                }),
            );
            let identity = BindIdentity::new("agent:other", "invoking-session");
            let options = RunToolOptions {
                identity: identity.clone(),
                reply_timeout: Duration::from_secs(2),
                preset: None,
                routed: false,
            };
            assert_eq!(
                transport
                    .tool_for_run(
                        "codemode:run",
                        "mock",
                        "slow_echo",
                        json!({"n":7}),
                        "run:call:1",
                        &options
                    )
                    .unwrap(),
                json!({"n":7})
            );
            assert_eq!(
                opens.lock().unwrap()[0]["identity"],
                json!({"harness":"agent:other","session":"invoking-session"})
            );
            assert_eq!(
                opens.lock().unwrap()[0]["scope"],
                serde_json::to_value(selector.selector()).unwrap()
            );
            assert_eq!(
                calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, body)| body["name"] == "slow_echo")
                    .count(),
                1
            );
            transport.configure_flow("codemode:run", None);
        });
    }

    #[test]
    fn run_custody_reuses_the_declared_route_and_never_resends_the_tool() {
        with_scoped_transport(|transport, opens, calls, _| {
            let options = run_scope(&transport);
            transport
                .tool_for_run(
                    "codemode:run",
                    "mock",
                    "echo",
                    json!(7),
                    "stable-key",
                    &options,
                )
                .unwrap();
            assert_eq!(
                opens.lock().unwrap()[0]["consumer_capabilities"],
                json!(["held-reply/v1", "held-update/v1", "tool-result/v1"])
            );
            for name in ["late_results", "late_results.ack", "tool.withdraw"] {
                transport
                    .role_for_run(
                        "codemode:run",
                        "mock",
                        name,
                        json!({"call_key":"stable-key"}),
                        &options,
                    )
                    .unwrap();
            }
            let recorded = calls.lock().unwrap();
            let tool = recorded
                .iter()
                .find(|(_, body)| body["name"] == "echo")
                .unwrap();
            for name in ["late_results", "late_results.ack", "tool.withdraw"] {
                let call = recorded
                    .iter()
                    .find(|(_, body)| body["name"] == name)
                    .unwrap();
                assert_eq!(call.0, tool.0);
                assert!(call.1.get("call_key").is_none());
                assert!(call.1.get("method").is_none());
            }
            drop(recorded);
            assert_eq!(opens.lock().unwrap().len(), 1);
            transport.configure_flow("codemode:run", None);
            assert!(
                transport
                    .role_for_run(
                        "codemode:run",
                        "mock",
                        "late_results",
                        json!({"since":null}),
                        &options
                    )
                    .is_err()
            );
            assert_eq!(
                opens.lock().unwrap().len(),
                1,
                "custody never opens a replacement route"
            );
        });
    }

    #[test]
    fn custody_reconnect_reopens_the_same_scope_for_metadata_without_resending_the_tool() {
        with_scoped_transport(|transport, opens, calls, _| {
            let options = run_scope(&transport);
            transport
                .tool_for_run("codemode:run", "mock", "echo", json!(7), "once", &options)
                .unwrap();
            let handle = cached_run_route(&transport, &options);
            transport
                .handle
                .block_on(
                    transport
                        .consumer()
                        .unwrap()
                        .close_handle(&handle, Default::default()),
                )
                .unwrap();
            transport.routes.lock().unwrap().connection_restored();
            for name in ["late_results", "late_results.ack", "tool.withdraw"] {
                transport
                    .role_for_run("codemode:run", "mock", name, json!({}), &options)
                    .unwrap();
            }
            let opened = opens.lock().unwrap();
            assert_eq!(opened.len(), 2);
            assert_eq!(
                opened[0]["scope"], opened[1]["scope"],
                "reconnect keeps the same scope epoch"
            );
            assert_eq!(opened[0]["identity"], opened[1]["identity"]);
            assert_eq!(
                requests_named(&calls, "echo"),
                1,
                "the tool action is never resent"
            );
            drop(opened);
            transport.configure_flow("codemode:run", None);
        });
    }

    #[test]
    fn custody_deadline_includes_waiting_for_a_shared_route_open() {
        let (entered, received) = std::sync::mpsc::sync_channel(1);
        let (release, paused) = tokio::sync::oneshot::channel();
        with_paused_open(Some((entered, paused)), |transport, _, calls, _| {
            let options = run_scope(&transport);
            let action_transport = transport.clone();
            let action_options = options.clone();
            let action = std::thread::spawn(move || {
                action_transport.tool_for_run(
                    "codemode:run",
                    "mock",
                    "echo",
                    json!(7),
                    "once",
                    &action_options,
                )
            });
            received.recv_timeout(Duration::from_secs(10)).unwrap();
            let custody_transport = transport.clone();
            let mut custody_options = options;
            custody_options.reply_timeout = Duration::from_millis(50);
            let (finished, done) = std::sync::mpsc::sync_channel(1);
            let custody = std::thread::spawn(move || {
                let reply = custody_transport.role_for_run(
                    "codemode:run",
                    "mock",
                    "late_results",
                    json!({"since":null}),
                    &custody_options,
                );
                finished.send(reply).unwrap();
            });
            let reply = done.recv_timeout(Duration::from_millis(500));
            release.send(()).unwrap();
            action.join().unwrap().unwrap();
            custody.join().unwrap();
            assert!(
                matches!(reply, Ok(Err(WireError::TimedOut(_)))),
                "custody must time out while the unrelated route opener is still waiting"
            );
            assert_eq!(requests_named(&calls, "echo"), 1);
            assert_eq!(requests_named(&calls, "late_results"), 0);
            transport.configure_flow("codemode:run", None);
        });
    }

    /// Registers the run scope `codemode:run` targeting `mock`, and the
    /// options a codemode tool call carries.
    pub(super) fn run_scope(transport: &SubcTransport) -> RunToolOptions {
        transport.configure_flow(
            "codemode:run",
            Some(crate::flow_scope::RegisteredScope {
                selector: crate::flow_scope::FlowScope {
                    owner: subc_protocol::Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    scope_ref: "run-scope".into(),
                    epoch: 19,
                },
                targets: ["mock".into()].into_iter().collect(),
            }),
        );
        RunToolOptions {
            identity: BindIdentity::new("agent:other", "invoking-session"),
            reply_timeout: Duration::from_secs(5),
            preset: None,
            routed: false,
        }
    }

    fn requests_named(calls: &Mutex<Vec<(u16, Value)>>, name: &str) -> usize {
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == name)
            .count()
    }

    /// The route basal has cached for `mock` on the run scope.
    fn cached_run_route(
        transport: &SubcTransport,
        options: &RunToolOptions,
    ) -> subc_client_rs::RouteHandle {
        transport
            .routes
            .lock()
            .unwrap()
            .prepare(
                "codemode:run",
                &RouteTarget::ToolProvider {
                    module_id: "mock".into(),
                },
                Some(&options.identity),
            )
            .unwrap()
            .handle
            .expect("an earlier call's route is cached")
    }

    /// What `send_run_request` did: how many opens and sends it made.
    fn reopen_trace(
        mut opens: Vec<Result<u8, WireError>>,
        mut sends: Vec<Result<Vec<u8>, CallError>>,
    ) -> (Result<Vec<u8>, WireError>, usize, usize) {
        opens.reverse();
        sends.reverse();
        let (mut opened, mut sent) = (0, 0);
        let result = send_run_request(
            || {
                opened += 1;
                opens.pop().expect("no more opens expected")
            },
            |_| {
                sent += 1;
                sends.pop().expect("no more sends expected")
            },
            |_, _| {},
            run_scope_error,
            |error| error,
        );
        (result, opened, sent)
    }

    fn bind_refused(reason: crate::flow_refusal::RefusalReason) -> WireError {
        WireError::Typed(crate::flow_refusal::FlowRefusal::new(
            reason, "mock", "echo",
        ))
    }

    #[test]
    fn routed_run_tool_bind_refusal_does_not_send_a_request() {
        let result = send_run_request::<u8>(
            || {
                Err(WireError::Refused {
                    code: "fed_unreachable".into(),
                    message: "target unavailable".into(),
                })
            },
            |_| panic!("a refused bind must not send"),
            |_, _| {},
            run_scope_error,
            routed_bind_error,
        );
        assert_eq!(
            result,
            Err(WireError::NeverSent(
                "fed_unreachable: target unavailable".into()
            ))
        );
    }

    #[test]
    fn run_tool_bind_refused_scope_changed_reopens_once_and_sends_one_request() {
        use crate::flow_refusal::RefusalReason::{ScopeChanged, ScopeNotSynced};
        for reason in [ScopeChanged, ScopeNotSynced] {
            for error in [
                bind_refused(reason),
                WireError::Refused {
                    code: reason.as_str().into(),
                    message: "refused bind".into(),
                },
            ] {
                let (result, opened, sent) =
                    reopen_trace(vec![Err(error), Ok(1)], vec![Ok(b"{}".to_vec())]);
                assert_eq!(result, Ok(b"{}".to_vec()), "{reason:?}");
                assert_eq!((opened, sent), (2, 1), "{reason:?}");
            }
        }
    }

    #[test]
    fn run_tool_waits_for_a_restarting_module_and_sends_the_request_again() {
        use crate::flow_refusal::RefusalReason::ModuleReloading;
        let reloading = || {
            Err(CallError::Module(subc_protocol::ErrorBody::new(
                subc_protocol::error_codes::MODULE_RELOADING,
                "mock is restarting",
            )))
        };
        let (result, opened, sent) =
            reopen_trace(vec![Ok(1), Ok(2)], vec![reloading(), Ok(b"{}".to_vec())]);
        assert_eq!(result, Ok(b"{}".to_vec()));
        assert_eq!((opened, sent), (2, 2));

        let still_restarting = |result: &Result<Vec<u8>, WireError>| {
            matches!(result, Err(WireError::Typed(refusal))
                if refusal.reason == ModuleReloading
                    && refusal.message.as_deref() == Some("mock is restarting"))
        };
        let (result, opened, sent) =
            reopen_trace(vec![Ok(1), Ok(2)], vec![reloading(), reloading()]);
        assert!(still_restarting(&result), "{result:?}");
        assert_eq!((opened, sent), (2, 2));

        // The route can't be opened again either.
        let mut bind = crate::flow_refusal::FlowRefusal::new(ModuleReloading, "", "");
        bind.message = Some("mock is restarting".into());
        let bind = bind_error(WireError::Typed(bind), true);
        let (result, opened, sent) = reopen_trace(vec![Ok(1), Err(bind)], vec![reloading()]);
        assert!(still_restarting(&result), "{result:?}");
        assert_eq!((opened, sent), (2, 1));
    }

    #[test]
    fn run_tool_second_bind_refusal_is_returned_without_a_send() {
        use crate::flow_refusal::RefusalReason::ScopeChanged;
        let (result, opened, sent) = reopen_trace(
            vec![
                Err(bind_refused(ScopeChanged)),
                Err(bind_refused(ScopeChanged)),
            ],
            vec![],
        );
        assert!(
            matches!(result, Err(WireError::Typed(ref refusal)) if refusal.reason == ScopeChanged)
        );
        assert_eq!((opened, sent), (2, 0));
    }

    #[test]
    fn run_tool_other_bind_refusals_and_sent_requests_are_never_retried() {
        use crate::flow_refusal::RefusalReason::{ScopeChanged, ScopeEnded, ScopeNotLive};
        // A terminal bind refusal is not re-opened.
        for reason in [ScopeEnded, ScopeNotLive] {
            let error = bind_error(bind_refused(reason), true);
            let (result, opened, sent) = reopen_trace(vec![Err(error)], vec![]);
            assert!(
                matches!(result, Err(WireError::Typed(ref refusal)) if refusal.reason == reason)
            );
            assert_eq!((opened, sent), (1, 0));
        }
        // The provider received the request and answered scope_changed: the
        // answer is returned as the scope reason the supervisor reads, never
        // followed by a second request.
        let (result, opened, sent) = reopen_trace(
            vec![Ok(1)],
            vec![Err(CallError::Module(subc_protocol::ErrorBody::new(
                "scope_changed",
                "changed",
            )))],
        );
        assert!(
            matches!(&result, Err(WireError::Typed(refusal)) if refusal.reason == ScopeChanged),
            "{result:?}"
        );
        assert_eq!((opened, sent), (1, 1));
    }

    #[test]
    fn run_tool_provider_scope_changed_frame_after_send_is_not_resent() {
        with_scoped_transport(|transport, opens, calls, _| {
            let options = run_scope(&transport);
            let result = transport.tool_for_run(
                "codemode:run",
                "mock",
                "changed_after_send",
                json!({}),
                "run:call:1",
                &options,
            );
            // A scope-state refusal keeps its typed reason.
            assert!(
                matches!(&result, Err(WireError::Typed(refusal)) if refusal.reason == crate::flow_refusal::RefusalReason::ScopeChanged),
                "{result:?}"
            );
            assert_eq!(requests_named(&calls, "changed_after_send"), 1);
            assert_eq!(opens.lock().unwrap().len(), 1);
            transport.configure_flow("codemode:run", None);
        });
    }

    #[test]
    fn run_tool_retries_daemon_marked_reload_on_a_fresh_route() {
        let mut refused_channel = None;
        let mut closed = false;
        with_scripted_daemon(
            None,
            Duration::from_secs(5),
            |_, _| {},
            move |frame, body| {
                if frame.header.ty == FrameType::Goodbye
                    && Some(frame.header.channel) == refused_channel
                {
                    closed = true;
                }
                if body["name"] != "echo" {
                    return None;
                }
                if let Some(channel) = refused_channel {
                    assert!(closed, "the draining route must close before retrying");
                    assert_ne!(frame.header.channel, channel);
                    return None;
                }
                refused_channel = Some(frame.header.channel);
                let mut reply = reply_frame(
                    frame,
                    FrameType::Error,
                    serde_json::to_vec(&subc_protocol::ErrorBody::new(
                        subc_protocol::error_codes::MODULE_RELOADING,
                        "mock is restarting",
                    ))
                    .unwrap(),
                );
                reply.header.flags = reply.header.flags.with_daemon_origin();
                Some(vec![reply])
            },
            |transport, opens, calls, _| {
                let options = run_scope(&transport);
                let result = transport.tool_for_run(
                    "codemode:run",
                    "mock",
                    "echo",
                    json!({"value": 7}),
                    "run:call:1",
                    &options,
                );
                assert_eq!(result.unwrap(), json!({"value": 7}));
                assert_eq!(opens.lock().unwrap().len(), 2);
                assert_eq!(requests_named(&calls, "echo"), 2);
                transport.configure_flow("codemode:run", None);
            },
        );
    }

    /// A cached route that died (closed here; a dropped connection leaves its
    /// handle stale the same way) is refused `StaleRouteHandle` before any
    /// frame is written, so the same call re-opens a fresh route and the
    /// provider still sees the request exactly once.
    #[test]
    fn run_tool_dead_route_reopens_once_and_the_provider_sees_one_request() {
        with_scoped_transport(|transport, opens, calls, _| {
            let options = run_scope(&transport);
            let call = |key: &str| {
                transport.tool_for_run(
                    "codemode:run",
                    "mock",
                    "echo",
                    json!({"k":key}),
                    key,
                    &options,
                )
            };
            assert_eq!(call("run:call:1").unwrap(), json!({"k":"run:call:1"}));
            let handle = cached_run_route(&transport, &options);
            transport
                .handle
                .block_on(
                    transport
                        .consumer()
                        .unwrap()
                        .close_handle(&handle, Default::default()),
                )
                .unwrap();
            assert_eq!(call("run:call:2").unwrap(), json!({"k":"run:call:2"}));
            assert_eq!(opens.lock().unwrap().len(), 2, "a fresh route was opened");
            assert_eq!(requests_named(&calls, "echo"), 2, "one request per call");
            transport.configure_flow("codemode:run", None);
        });
    }

    /// After a connection is restored, a later call in the same run opens a
    /// fresh route instead of reusing the handle from the old connection.
    #[test]
    fn run_tool_after_a_reconnect_opens_a_fresh_route() {
        with_scoped_transport(|transport, opens, calls, _| {
            let options = run_scope(&transport);
            let call = |key: &str| {
                transport.tool_for_run(
                    "codemode:run",
                    "mock",
                    "echo",
                    json!({"k":key}),
                    key,
                    &options,
                )
            };
            assert_eq!(call("run:call:1").unwrap(), json!({"k":"run:call:1"}));
            assert_eq!(call("run:call:2").unwrap(), json!({"k":"run:call:2"}));
            assert_eq!(opens.lock().unwrap().len(), 1, "a live route is reused");
            // A dropped connection takes its routes with it; the restore then
            // clears every handle basal cached for the old connection.
            let handle = cached_run_route(&transport, &options);
            transport
                .handle
                .block_on(
                    transport
                        .consumer()
                        .unwrap()
                        .close_handle(&handle, Default::default()),
                )
                .unwrap();
            transport.routes.lock().unwrap().connection_restored();
            assert!(
                transport
                    .routes
                    .lock()
                    .unwrap()
                    .prepare(
                        "codemode:run",
                        &RouteTarget::ToolProvider {
                            module_id: "mock".into()
                        },
                        Some(&options.identity)
                    )
                    .unwrap()
                    .handle
                    .is_none(),
                "no handle from the old connection is kept"
            );
            assert_eq!(call("run:call:3").unwrap(), json!({"k":"run:call:3"}));
            assert_eq!(opens.lock().unwrap().len(), 2, "a fresh route was opened");
            assert_eq!(requests_named(&calls, "echo"), 3);
            transport.configure_flow("codemode:run", None);
        });
    }

    #[test]
    fn management_route_misses_keep_ordinary_never_sent_mapping() {
        // The daemon refuses the open at once, so the call never waits on its
        // deadline. A short deadline here could expire during connection setup
        // on a loaded runner, before the open is sent, and hide the refusal.
        with_paused_open_timeout(None, Duration::from_secs(5), |transport, opens, _, _| {
            let error = transport
                .management("refuse-unknown_module", "echo", json!({}))
                .unwrap_err();
            assert!(matches!(error, WireError::NeverSent(_)));
            assert!(!opens.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn bounded_management_read_times_out_during_route_open() {
        let (entered, opening) = std::sync::mpsc::sync_channel(1);
        let (release, paused) = tokio::sync::oneshot::channel();
        with_paused_open(Some((entered, paused)), |transport, _, calls, _| {
            let (finished, done) = std::sync::mpsc::sync_channel(1);
            let reader = transport.clone();
            let read = std::thread::spawn(move || {
                let reply = reader.management_with_timeout(
                    "entorhinal",
                    "agent.fleet_identity",
                    json!({"read":"blocked"}),
                    Duration::from_millis(250),
                );
                finished.send(reply).unwrap();
            });
            let opened = opening.recv_timeout(Duration::from_secs(2));
            let result = done.recv_timeout(Duration::from_secs(2));
            release.send(()).unwrap();
            read.join().unwrap();
            opened.expect("the fleet read started opening its route");
            // The daemon saw the open and never answered it before the read
            // ended. Either our deadline fired or the client abandoned the open.
            assert!(
                matches!(
                    &result,
                    Ok(Err(WireError::TimedOut(_) | WireError::NeverSent(_)))
                ),
                "fleet identity read must time out before the daemon opens its route: {result:?}"
            );
            // Wait for a complete exchange on the same connection. Merely
            // inspecting the queue while the daemon is paused proves nothing.
            let after = json!({"read":"after"});
            assert_eq!(
                transport
                    .management("entorhinal", "agent.fleet_identity", after.clone())
                    .unwrap(),
                after
            );
            let calls = calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(_, body)| body["method"] == "agent.fleet_identity")
                    .map(|(_, body)| &body["params"])
                    .collect::<Vec<_>>(),
                [&after]
            );
        });
    }

    #[test]
    fn real_subc_transport_opens_scoped_ops_and_reuses_routes() {
        use crate::flow_scope::{FlowScope, RegisteredScope};
        with_scoped_transport(|transport, opens, _, close_seen| {
            let selector = FlowScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                scope_ref: "registered-flow".into(),
                epoch: 7,
            };
            let registered = RegisteredScope {
                selector: selector.clone(),
                targets: ["mock".into(), "broca".into()].into_iter().collect(),
            };
            transport.configure_flow("flow-a", Some(registered));
            let (scope_ended, scope_events) = std::sync::mpsc::channel();
            transport.watch_run_scope(
                "flow-a",
                Arc::new(move |code| {
                    scope_ended.send(code.to_owned()).unwrap();
                }),
            );
            for _ in 0..2 {
                assert_eq!(
                    transport
                        .management_for_flow("flow-a", "mock", "echo", json!({"n":7}))
                        .unwrap(),
                    json!({"n":7})
                );
            }
            assert_eq!(
                transport
                    .management("entorhinal", "agent.fleet_identity", json!({}))
                    .unwrap(),
                json!({})
            );
            let records = opens.lock().unwrap().clone();
            assert_eq!(
                records.len(),
                2,
                "scoped ops share a route; the fleet lookup has a separate route"
            );
            assert_eq!(
                records[0]["scope"],
                serde_json::to_value(selector.selector()).unwrap()
            );
            assert!(
                records[1].get("scope").is_none(),
                "the fleet lookup uses basal's own unscoped route"
            );
            transport
                .management_for_flow("flow-a", "mock", "end_scope", json!({}))
                .unwrap();
            close_seen.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(
                scope_events.recv_timeout(Duration::from_secs(10)).unwrap(),
                "scope_expired"
            );
            transport.configure_flow(
                "flow-a",
                Some(RegisteredScope {
                    selector: selector.clone(),
                    targets: ["mock".into(), "broca".into()].into_iter().collect(),
                }),
            );
            assert!(
                matches!(
                    transport.management_for_flow("flow-a", "mock", "echo", json!({})),
                    Err(WireError::Typed(_))
                ),
                "a daemon scope close must not trigger an automatic reopen"
            );
            assert_eq!(opens.lock().unwrap().len(), 2);
            let mut next = selector;
            next.epoch += 1;
            transport.configure_flow(
                "flow-a",
                Some(RegisteredScope {
                    selector: next.clone(),
                    targets: ["mock".into(), "broca".into()].into_iter().collect(),
                }),
            );
            transport
                .management_for_flow("flow-a", "mock", "echo", json!({}))
                .unwrap();
            transport.configure_flow("flow-a", None);
            assert!(
                !transport
                    .run_watchers
                    .lock()
                    .unwrap()
                    .contains_key("flow-a")
            );
            assert_eq!(
                opens.lock().unwrap()[2]["scope"],
                serde_json::to_value(next.selector()).unwrap()
            );
        });
    }

    #[test]
    fn event_body_bind_refusal_keeps_provider_code_and_message() {
        with_scoped_transport(|transport, opens, calls, _| {
            let module = "refuse-scope_owner_mismatch";
            let mut scope = registered();
            scope.selector.owner = crate::flow_scope::basal_principal();
            scope.targets.insert(module.into());
            let selector = serde_json::to_value(scope.selector.selector()).unwrap();
            // Install the route-table entry basal publishes once the daemon
            // accepts this flow's access record.
            transport
                .routes
                .lock()
                .unwrap()
                .configure("flow-a", Some(scope));

            assert_eq!(
                transport.management_for_flow(
                    "flow-a",
                    module,
                    crate::catalog::EVENT_BODY_OP,
                    json!({"event_key":"fixture"}),
                ),
                Err(WireError::Refused {
                    code: "scope_owner_mismatch".into(),
                    message: "opaque route refusal".into(),
                })
            );
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1);
            assert_eq!(opens[0]["scope"], selector);
            assert!(
                !calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, body)| { body["method"] == crate::catalog::EVENT_BODY_OP })
            );
        });
    }

    /// A flow waits for Prefrontal during an update, but not during a restore.
    #[test]
    fn a_flow_call_waits_for_a_module_that_is_stopped_for_now() {
        use crate::flow_refusal::RefusalReason::ModuleReloading;
        for (module, detail, waits) in [
            (
                "broca",
                json!({"state":"disabled","expected_back":true}),
                true,
            ),
            (
                "broca",
                json!({"state":"disabled","expected_back":false}),
                false,
            ),
            (
                "prefrontal",
                json!({"state":"disabled","expected_back":false}),
                true,
            ),
            (
                "prefrontal",
                json!({"reason":"restoring","state":"disabled","expected_back":false}),
                false,
            ),
            (
                "prefrontal",
                json!({"reason":"restoring","expected_back":false}),
                false,
            ),
            (
                "prefrontal",
                json!({"reason":"role_not_provided","expected_back":false}),
                false,
            ),
        ] {
            let sent = detail.clone();
            with_reply_override(
                None,
                Duration::from_secs(10),
                |_, _| {},
                move |body| {
                    (body["op"] == "route.open" && body["scope"].is_object()).then(|| {
                        (
                            subc_protocol::FrameType::Error,
                            serde_json::to_vec(&json!({"code":"target_unavailable",
                                "message":"supervised but not available","detail":sent}))
                            .unwrap(),
                        )
                    })
                },
                |transport, _, calls, _| {
                    let mut scope = registered();
                    scope.targets.insert(module.into());
                    transport.configure_flow("flow-a", Some(scope));
                    let error = transport
                        .management_for_flow("flow-a", module, "sink.digest", json!({}))
                        .unwrap_err();
                    let case = format!("{module} {detail}");
                    if waits {
                        let WireError::Typed(refusal) = error else {
                            panic!("{case}: {error:?}")
                        };
                        assert_eq!(refusal.reason, ModuleReloading, "{case}");
                        assert_eq!(refusal.provider, module);
                        assert_eq!(refusal.detail, Some(detail));
                    } else {
                        assert!(
                            matches!(error, WireError::NeverSent(_)),
                            "{case}: {error:?}"
                        );
                    }
                    let calls = calls.lock().unwrap();
                    assert!(
                        !calls
                            .iter()
                            .any(|(_, body)| body["method"] == "sink.digest")
                    );
                },
            );
        }
    }

    #[test]
    fn malformed_typed_busy_is_unreadable_not_provably_unsent() {
        let error = map_error(CallError::Module(subc_protocol::ErrorBody::new(
            "resource_busy",
            "retry safely",
        )));
        assert_eq!(error.unknown_reason(), Some(UnknownReason::ReplyUnreadable));
    }

    fn boxed(text: &str) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::other(text.to_owned()))
    }

    /// One case per subc-client-rs 0.26.1 `CallError` variant basal can build
    /// (a `StaleRouteHandle` needs a route handle only the client can make;
    /// it maps to never sent). Each names whether the call can have been
    /// sent and, if so, the unknown reason recorded for it. An
    /// `OutcomeUnknown` built here carries no cause; the client offers no
    /// public way to attach one, so the tests below check each cause on
    /// `outcome_unknown` directly.
    #[test]
    fn only_the_daemons_reloading_answer_is_a_restart_wait() {
        let body = subc_protocol::ErrorBody::new(
            "module_reloading",
            "route channel 7 is draining; reopen the route",
        );
        let refusal = reloading(&body).unwrap();
        assert_eq!(refusal.reason.as_str(), "module_reloading");
        assert_eq!(refusal.message.as_deref(), Some(body.message.as_str()));
        let other = subc_protocol::ErrorBody::new("module_warming", "starting");
        assert!(reloading(&other).is_none());
        // A provider can pass this code on from a call of its own, after it has
        // done part of the work. That reply must not be repeated as unsent.
        let relayed = contextual(
            WireError::Refused {
                code: "module_reloading".into(),
                message: "a module I called is restarting".into(),
            },
            "plexus",
            "github_write",
        );
        assert!(matches!(relayed, WireError::Refused { .. }), "{relayed:?}");
    }

    #[test]
    fn every_call_error_variant_maps_to_never_sent_or_one_unknown_reason() {
        let cases: Vec<(CallError, Option<UnknownReason>, bool)> = vec![
            (CallError::NotSent(boxed("never wrote")), None, true),
            (
                CallError::OutcomeUnknown(boxed("no cause attached")),
                Some(UnknownReason::ConnectionLost),
                false,
            ),
            (
                CallError::SubscriptionBackpressure(boxed(
                    "subscription event receiver closed before the stream ended",
                )),
                Some(UnknownReason::ConnectionLost),
                false,
            ),
            (
                CallError::CapabilityUnprovided {
                    capability: "x/v1".into(),
                },
                None,
                true,
            ),
            (
                CallError::CapabilityAmbiguous {
                    capability: "x/v1".into(),
                    claimants: vec!["a".into(), "b".into()],
                },
                None,
                true,
            ),
            (
                CallError::InvalidCapabilityIdentifier {
                    capability: "not a capability".into(),
                },
                None,
                true,
            ),
        ];
        for (error, reason, never_sent) in cases {
            let label = format!("{error}");
            let mapped = map_error(error);
            assert_eq!(mapped.unknown_reason(), reason, "{label}");
            assert_eq!(
                matches!(mapped, WireError::NeverSent(_)),
                never_sent,
                "{label}"
            );
        }
        let refused =
            serde_json::from_value(json!({"code":"provider_denied","message":"no"})).unwrap();
        let mapped = map_error(CallError::Module(refused));
        assert_eq!(mapped.unknown_reason(), None);
        assert!(matches!(mapped, WireError::Refused { .. }));
    }

    /// The reason recorded for an unknown outcome with this cause; the
    /// client's message is kept as the error's text.
    fn reason_for(cause: Option<OutcomeUnknownCause>) -> Option<UnknownReason> {
        let mapped = outcome_unknown(cause, "the client's message".into());
        match &mapped {
            WireError::TimedOut(m) | WireError::Unknown(m) | WireError::Unreadable(m) => {
                assert_eq!(m, "the client's message")
            }
            other => panic!("an unknown outcome mapped to {other:?}"),
        }
        mapped.unknown_reason()
    }

    #[test]
    fn deadline_is_a_reply_timeout() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::Deadline)),
            Some(UnknownReason::ReplyTimeout)
        );
    }

    #[test]
    fn writer_closed_is_a_lost_connection() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::WriterClosed)),
            Some(UnknownReason::ConnectionLost)
        );
    }

    #[test]
    fn consumer_closed_is_a_lost_connection() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::ConsumerClosed)),
            Some(UnknownReason::ConnectionLost)
        );
    }

    #[test]
    fn connection_failed_is_a_lost_connection() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::ConnectionFailed)),
            Some(UnknownReason::ConnectionLost)
        );
    }

    #[test]
    fn route_ended_is_a_lost_connection() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::RouteEnded)),
            Some(UnknownReason::ConnectionLost)
        );
    }
    #[test]
    fn target_route_end_is_a_scope_cut_even_before_the_control_push() {
        assert!(target_route_ended(
            "target:ref",
            Some(OutcomeUnknownCause::RouteEnded)
        ));
        assert!(!target_route_ended(
            "flow-test",
            Some(OutcomeUnknownCause::RouteEnded)
        ));
        assert!(!target_route_ended(
            "target:ref",
            Some(OutcomeUnknownCause::ConnectionFailed)
        ));
        assert!(!target_route_ended("target:ref", None));
    }

    #[test]
    fn real_target_scope_cut_is_unknown_while_ordinary_flow_keeps_connection_loss() {
        for (flow, reference, targeted) in [
            ("flow-a", "ordinary", false),
            ("target:target-ref", "target-ref", true),
        ] {
            with_scoped_transport(|transport, opens, _calls, closed| {
                let mut scope = registered();
                scope.selector.scope_ref = reference.into();
                scope.targets.insert("mock".into());
                transport.configure_flow(flow, Some(scope));
                let error = transport
                    .management_for_flow(flow, "mock", "cut_scope", json!({}))
                    .unwrap_err();
                if targeted {
                    assert!(matches!(error, WireError::ScopeCut(_)), "{error:?}");
                } else {
                    assert!(matches!(error, WireError::Unknown(_)), "{error:?}");
                }
                assert_eq!(
                    error.unknown_reason(),
                    Some(crate::UnknownReason::ConnectionLost)
                );
                closed.recv_timeout(Duration::from_secs(5)).unwrap();
                let opens = opens.lock().unwrap();
                assert_eq!(opens.len(), 1);
                assert_eq!(opens[0]["scope"]["ref"], reference);
            });
        }
    }

    #[test]
    fn completion_failed_is_an_unreadable_reply() {
        assert_eq!(
            reason_for(Some(OutcomeUnknownCause::CompletionFailed)),
            Some(UnknownReason::ReplyUnreadable)
        );
    }

    #[test]
    fn no_cause_is_a_lost_connection() {
        assert_eq!(reason_for(None), Some(UnknownReason::ConnectionLost));
    }

    #[test]
    fn workspace_registry_reads_the_real_decoded_management_payload() {
        struct RegistryReply(Vec<u8>);
        impl Transport for RegistryReply {
            fn catalog(&self) -> Result<Value, WireError> {
                Ok(
                    serde_json::json!({"modules":[{"module_id":"entorhinal","roles":[{
                        "role":"management_surface","operations":[{"name":"enumerate","kind":"query"}],
                        "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"
                    }]}]}),
                )
            }
            fn management(
                &self,
                module: &str,
                op: &str,
                params: Value,
            ) -> Result<Value, WireError> {
                assert_eq!((module, op), ("entorhinal", "enumerate"));
                assert_eq!(params, serde_json::json!({"workspaceId":"team"}));
                // Use the production decoder so a fake cannot retain the wire
                // envelope that SubcTransport removes before catalog reads it.
                decode_response(&self.0, true)
            }
            fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
                panic!("workspace lookup must use management")
            }
        }
        for (raw, known) in [
            (
                r#"{"result":{"workspaces":[{"workspaceId":"team"}],"projects":[],"generation":1,"incarnation":"isolated"}}"#,
                true,
            ),
            (
                r#"{"result":{"workspaces":[{"workspaceId":"other","name":"team"}],"projects":[],"generation":2}}"#,
                false,
            ),
            (
                r#"{"result":{"workspaces":[],"projects":[],"generation":3}}"#,
                false,
            ),
        ] {
            let catalog = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(
                RegistryReply(raw.as_bytes().to_vec()),
            ));
            assert_eq!(catalog.known_workspace("team").unwrap(), known);
        }
    }

    #[test]
    fn fleet_membership_reads_the_real_decoded_management_payload() {
        use crate::Catalog;
        struct FleetReply(Value);
        impl Transport for FleetReply {
            fn catalog(&self) -> Result<Value, WireError> {
                Ok(
                    serde_json::json!({"modules":[{"module_id":"entorhinal","roles":[{
                        "role":"management_surface","operations":[{"name":"agent.fleet_identity","kind":"query"}],
                        "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"
                    }]}]}),
                )
            }
            fn management(
                &self,
                module: &str,
                op: &str,
                params: Value,
            ) -> Result<Value, WireError> {
                assert_eq!((module, op), ("entorhinal", "agent.fleet_identity"));
                assert_eq!(params, serde_json::json!({}));
                decode_response(&serde_json::to_vec(&self.0).unwrap(), true)
            }
            fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
                panic!("membership must use management")
            }
        }
        let payload = serde_json::json!({"agents":[
            {"agentId":"agent_placed","displayName":"Placed","role":"engineer","tag":"P","labels":[],
             "project":{"id":"project_synthetic","name":"Synthetic","canonicalRoot":null},
             "workspace":{"id":"workspace_synthetic","name":"Synthetic workspace"}},
             {"agentId":"agent_unplaced","displayName":"Unplaced","role":"engineer","tag":"U","labels":[]},
             {"agentId":"agent_no_project","workspace":{"id":"workspace_synthetic"}}
        ],"generation":1,"incarnation":"synthetic","logPosition":1,"token":"synthetic","unchanged":false});
        let catalog = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
            serde_json::json!({"result":payload}),
        )));
        assert_eq!(
            catalog.workspaces_of("agent_placed").unwrap(),
            ["workspace_synthetic"]
        );
        assert!(catalog.workspaces_of("agent_unplaced").unwrap().is_empty());
        assert!(catalog.workspaces_of("agent_unknown").unwrap().is_empty());
        assert_eq!(
            catalog.project_workspaces_of("agent_placed").unwrap(),
            ["workspace_synthetic"]
        );
        assert!(
            catalog
                .project_workspaces_of("agent_no_project")
                .unwrap()
                .is_empty()
        );
        let double = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
            serde_json::json!({"result":{"result":payload}}),
        )));
        assert!(double.workspaces_of("agent_placed").is_err());
        let failed = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
            serde_json::json!({"error":{"code":"offline","message":"unavailable"}}),
        )));
        assert!(failed.workspaces_of("agent_placed").is_err());
    }
}
