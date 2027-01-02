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
#[path = "transport_tests.rs"]
pub(crate) mod tests;
