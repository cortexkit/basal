//! Send module ops to their providers and grant-checked facts and sinks to core.
use crate::builtins::BuiltinHost;
use crate::core_host::{is_core_carrier_op, outcome};
use crate::subc_catalog::{SubcCatalog, Surface};
use crate::tool_reply::{Reply, classify};
use crate::transport::{Transport, WireError};
use crate::{CallClass, CallRequest, CompletionSink, Dispatched, Host, OpKind, TransportError};
use basal_proto::{CallKind, Primitive};
use cortexkit_role_tool_provider::result::ResultFormat;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};

fn decode_plugin_flow_reply(value: Value) -> Result<Value, WireError> {
    // The dynamic plugin tool contract requires tool-result/v1 on every
    // route, including when a tool is no longer listed in the flow preset.
    let detail = match classify(value, Some(&ResultFormat::ToolResultV1)) {
        Reply::Final(Err(WireError::Unreadable(detail))) => detail.chars().take(200).collect(),
        Reply::Final(result) => return result,
        Reply::Held { .. } => "flows cannot receive held tool replies".into(),
    };
    Err(WireError::RefusedDetails {
        code: "reply_unreadable".into(),
        message: "The plugin reply could not be read.".into(),
        detail: Value::String(detail),
    })
}

#[cfg(feature = "test-support")]
type TestDescribe = dyn Fn(
        &subc_protocol::Principal,
        &str,
    ) -> Result<crate::ScopeDescription, crate::ScopeDescribeError>
    + Send
    + Sync;

pub struct ModuleOpsHost {
    transport: Arc<dyn Transport>,
    catalog: Arc<SubcCatalog>,
    keyed: BTreeSet<(String, String)>,
    scope_describer: RwLock<Option<Arc<crate::scope_describe::ModuleScopeDescriber>>>,
    #[cfg(feature = "test-support")]
    test_describe: Option<Box<TestDescribe>>,
    secret_scopes: RwLock<std::collections::HashMap<String, crate::flow_scope::FlowScope>>,
}
impl ModuleOpsHost {
    pub fn new(transport: Arc<dyn Transport>, catalog: Arc<SubcCatalog>) -> Self {
        Self {
            transport,
            catalog,
            keyed: BTreeSet::new(),
            scope_describer: RwLock::new(None),
            #[cfg(feature = "test-support")]
            test_describe: None,
            secret_scopes: RwLock::new(std::collections::HashMap::new()),
        }
    }

    #[cfg(feature = "test-support")]
    pub fn with_test_scope_describer(mut self, describe: Box<TestDescribe>) -> Self {
        self.test_describe = Some(describe);
        self
    }
    /// Attach the registered module connection that may read daemon scopes.
    /// The module's serve future must keep running on `runtime`; admission
    /// invokes this blocking host from a separate thread.
    pub fn with_scope_describer(
        self,
        handle: subc_client_rs::ModuleHandle,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        self.set_scope_describer(handle, runtime);
        self
    }

    /// Replace the control connection before serving a reconnected module.
    /// A describe already in flight keeps its original connection and fails
    /// closed if that connection was lost; new admits use the replacement.
    pub fn set_scope_describer(
        &self,
        handle: subc_client_rs::ModuleHandle,
        runtime: tokio::runtime::Handle,
    ) {
        *self.scope_describer.write().unwrap() = Some(Arc::new(
            crate::scope_describe::ModuleScopeDescriber::new(handle, runtime),
        ));
    }
    /// Only operator-approved tool contracts may make a mutation repeatable.
    /// Management calls have no typed call-key field in this protocol.
    pub fn with_idempotent_ops(mut self, ops: BTreeSet<(String, String)>) -> Self {
        self.keyed = ops;
        self
    }
    fn declared_class(
        &self,
        module: &str,
        op: &str,
        decl: &crate::subc_catalog::CatalogOp,
    ) -> CallClass {
        if decl.declaration.kind == Some(OpKind::Query) {
            return CallClass::Query;
        }
        let unfenceable =
            decl.execution_mode == Some(subc_protocol::manifest::ExecutionMode::Unfenceable);
        CallClass::Mutation {
            honours_idempotency_keys: decl.surface == Surface::Tool
                && !unfenceable
                && self.keyed.contains(&(module.to_owned(), op.to_owned())),
        }
    }
    fn dispatch_checked(
        &self,
        request: &CallRequest,
        expected: Option<CallClass>,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        let (module, op) = match &request.kind {
            CallKind::Op { module, op } | CallKind::OpFor { module, op } => {
                (module.as_str(), op.as_str())
            }
            _ => return outcome(Err(WireError::NeverSent("not a module op".into()))),
        };
        // The vault carrier is basal's authority, not an ordinary op grant.
        // Returning a release through this path would hand the key to a script.
        if module == "claustrum" && op.starts_with("secret.") {
            return outcome(Err(WireError::Refused {
                code: "secret_control_forbidden".into(),
                message: "vault secret management is not a script operation".into(),
            }));
        }
        let result = (|| {
            let (decl, flow_capable) = self.catalog.resolve_flow_call(module, op).map_err(|e| {
                WireError::NeverSent(format!("catalog lookup before dispatch: {e}"))
            })?;
            let carrier =
                is_core_carrier_op(module, op) && matches!(request.kind, CallKind::Op { .. });
            if crate::core_identity::is_core_module(module) && !carrier && !flow_capable {
                return Err(WireError::Refused {
                    code: "basal_scope_bug".into(),
                    message: format!("core flow op {op} cannot use the carrier route"),
                });
            }
            let decl = decl.ok_or_else(|| WireError::Refused {
                code: "op_missing".into(),
                message: "operation is not catalogued".into(),
            })?;
            if decl.declaration.shell_capable {
                return Err(WireError::Refused {
                    code: "shell_forbidden".into(),
                    message: "flows cannot run shell operations".into(),
                });
            }
            // The call's class was journaled when it was issued, and the
            // retry policy for an unknown outcome was chosen from it. If the
            // catalog could not resolve the op then, the call was journaled
            // as a mutation that does not honour idempotency keys, the class
            // that is never repeated; whatever the catalog declares now,
            // that stricter policy stays safe, so the call proceeds. A call
            // journaled as safe to repeat (a query, or a mutation that
            // deduplicates on its key) is refused if the op's declared class
            // has changed since: its policy may resend it, and that is safe
            // only while the op still behaves as it was declared.
            if expected.is_some_and(|class| {
                class.safe_to_repeat() && class != self.declared_class(module, op, &decl)
            }) {
                return Err(WireError::Refused {
                    code: "op_kind_changed".into(),
                    message: "catalog declaration changed after the retry policy was journaled"
                        .into(),
                });
            }
            let args = serde_json::from_str(request.args.as_str())
                .map_err(|e| WireError::NeverSent(e.to_string()))?;
            let (flow, args) = if matches!(request.kind, CallKind::OpFor { .. }) {
                let call: crate::target_scope::TargetCall = serde_json::from_value(args)
                    .map_err(|e| WireError::NeverSent(e.to_string()))?;
                let flow = match self.transport.target_flow(request, &call) {
                    // The daemon knows a higher number for the agent's access
                    // record, and the refusal ended that record here. Ask once
                    // more for a new one; nothing has been sent yet.
                    Err(error)
                        if error.refusal_code()
                            == Some(subc_protocol::error_codes::SCOPE_EPOCH_REGRESSED) =>
                    {
                        self.transport.target_flow(request, &call)
                    }
                    flow => flow,
                }?;
                (flow, call.args)
            } else {
                (route.to_owned(), args)
            };
            match decl.surface {
                Surface::Management
                    if carrier
                        && (request.flow_version.is_none()
                            || !self.transport.supports_flow_authority()) =>
                {
                    self.transport.management(module, op, args)
                }
                Surface::Management => self.transport.management_for_flow(&flow, module, op, args),
                Surface::Tool => {
                    self.transport
                        .tool_for_flow(&flow, module, op, args, &request.idempotency_key)
                }
            }
            .map(|value| (value, decl.dynamic_flow_tool))
        })();
        outcome(
            result
                .map_err(|e| crate::transport::contextual(e, module, op))
                .map_err(|e| {
                    if crate::core_identity::is_core_module(module) {
                        crate::core_host::store_failed_refusal(e, op)
                    } else {
                        e
                    }
                })
                .and_then(|(value, dynamic)| {
                    if dynamic {
                        decode_plugin_flow_reply(value)
                    } else {
                        Ok(value)
                    }
                }),
        )
    }
}
impl Host for ModuleOpsHost {
    fn secret_revoke(&self, params: serde_json::Value) -> Result<serde_json::Value, WireError> {
        self.transport
            .management("claustrum", "secret.revoke_flow_grants", params)
    }
    fn supports_flow_install_status(&self) -> Result<bool, WireError> {
        crate::flow_install_keys::supported(self.transport.as_ref())
    }
    fn flow_install_key_status(
        &self,
        identity: &crate::flow_install_keys::Identity,
    ) -> Result<crate::flow_install_keys::Status, WireError> {
        crate::flow_install_keys::read(self.transport.as_ref(), identity)
    }
    fn secret_use(
        &self,
        request: &CallRequest,
        code_hash: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, WireError> {
        self.secret_use_on_route(request, &request.route_key(), code_hash, params)
    }
    fn secret_use_on_route(
        &self,
        request: &CallRequest,
        route: &str,
        code_hash: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, WireError> {
        let scope = self
            .secret_scopes
            .read()
            .unwrap()
            .get(route)
            .cloned()
            .ok_or_else(crate::secrets::not_ready)?;
        crate::secrets::use_attested(
            self,
            self.transport.as_ref(),
            &scope,
            request,
            code_hash,
            params,
        )
    }
    fn scope_describe(
        &self,
        owner: &subc_protocol::Principal,
        scope_ref: &str,
    ) -> Result<crate::ScopeDescription, crate::ScopeDescribeError> {
        #[cfg(feature = "test-support")]
        if let Some(describe) = &self.test_describe {
            return describe(owner, scope_ref);
        }
        let describer = self.scope_describer.read().unwrap().clone();
        describer
            .ok_or(crate::ScopeDescribeError::Unavailable)?
            .describe(owner, scope_ref)
    }
    fn grant_would_ask(
        &self,
        flow_id: &str,
        route: &str,
        agent_id: Option<&str>,
        provider: &str,
        grant: &str,
    ) -> Result<bool, TransportError> {
        self.transport
            .grant_would_ask(flow_id, route, agent_id, provider, grant)
            .map_err(|e| match e {
                WireError::Typed(refusal) => TransportError::Refused(refusal),
                other => TransportError::unsent(format!("grant diagnostic: {other}")),
            })
    }
    fn provider_ready(
        &self,
        flow_id: &str,
        kind: &CallKind,
    ) -> Result<(), crate::flow_refusal::FlowRefusal> {
        if let CallKind::Op { module, op } = kind {
            if is_core_carrier_op(module, op) {
                Ok(())
            } else {
                self.transport.provider_ready(flow_id, module, op)
            }
        } else {
            Ok(())
        }
    }
    fn configure_flow(&self, flow_id: &str, scope: Option<crate::flow_scope::RegisteredScope>) {
        let mut scopes = self.secret_scopes.write().unwrap();
        if let Some(scope) = &scope {
            scopes.insert(flow_id.into(), scope.selector.clone());
        } else {
            scopes.remove(flow_id);
        }
        drop(scopes);
        self.transport.configure_flow(flow_id, scope);
    }
    fn flow_head_configured(&self, flow_id: &str) -> bool {
        self.transport.flow_head_configured(flow_id)
    }
    fn retain_flow_routes(&self, flow_id: &str, live: &std::collections::HashSet<String>) {
        let prefix = format!("flow:{}:{flow_id}:", flow_id.len());
        self.secret_scopes
            .write()
            .unwrap()
            .retain(|key, _| !key.starts_with(&prefix) || live.contains(key));
        self.transport.retain_flow_routes(flow_id, live);
    }
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.known_class(kind).unwrap_or(CallClass::Mutation {
            honours_idempotency_keys: false,
        })
    }
    fn known_class(&self, kind: &CallKind) -> Option<CallClass> {
        let (CallKind::Op { module, op } | CallKind::OpFor { module, op }) = kind else {
            return None;
        };
        let (decl, _) = self.catalog.resolve_flow_call(module, op).ok()?;
        Some(self.declared_class(module, op, &decl?))
    }
    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        self.dispatch_checked(request, None, &request.route_key())
    }
    fn dispatch_classified(
        &self,
        request: &CallRequest,
        class: CallClass,
    ) -> Result<Dispatched, TransportError> {
        self.dispatch_classified_on_route(request, class, &request.route_key())
    }
    fn dispatch_classified_on_route(
        &self,
        request: &CallRequest,
        class: CallClass,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        self.dispatch_checked(request, Some(class), route)
    }
    crate::live_host_services!();
}

pub struct RoutingHost {
    ops: Arc<dyn Host>,
    core: Arc<dyn Host>,
    builtins: Arc<dyn Host>,
}
impl RoutingHost {
    /// Routes the file, git and network built-ins to basal's own
    /// [`BuiltinHost`], assuming no optional vault capabilities.
    pub fn new(ops: Arc<dyn Host>, core: Arc<dyn Host>) -> Self {
        Self::new_with_vault_capabilities(ops, core, |_| false)
    }

    /// Look up the vault's advertised capabilities in the cached daemon catalog.
    pub fn new_with_vault_capabilities(
        ops: Arc<dyn Host>,
        core: Arc<dyn Host>,
        vault_provides: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        let builtins = Arc::new(
            BuiltinHost::default()
                .with_secret_host(ops.clone())
                .with_vault_capabilities(vault_provides),
        );
        Self {
            ops,
            core,
            builtins,
        }
    }
    /// Replaces the host the built-ins go to.
    pub fn with_builtins(mut self, builtins: Arc<dyn Host>) -> Self {
        self.builtins = builtins;
        self
    }
    fn target(&self, kind: &CallKind) -> Option<&dyn Host> {
        match kind {
            CallKind::Op { .. } | CallKind::OpFor { .. } => Some(self.ops.as_ref()),
            CallKind::Primitive(
                Primitive::SinkDigest
                | Primitive::SinkStatus
                | Primitive::SinkBoard
                | Primitive::SinkWaitResolve
                | Primitive::SinkRoomPost
                | Primitive::SinkNoticeSend
                | Primitive::SinkNoticeResolve
                | Primitive::Facts,
            ) => Some(self.core.as_ref()),
            CallKind::Primitive(p) if p.is_builtin() => Some(self.builtins.as_ref()),
            _ => None,
        }
    }
}
impl Host for RoutingHost {
    fn shutdown(&self) {
        self.ops.shutdown();
        self.core.shutdown();
        self.builtins.shutdown();
    }

    fn secret_revoke(&self, params: serde_json::Value) -> Result<serde_json::Value, WireError> {
        self.ops.secret_revoke(params)
    }
    fn supports_flow_install_status(&self) -> Result<bool, WireError> {
        self.ops.supports_flow_install_status()
    }
    fn flow_install_key_status(
        &self,
        identity: &crate::flow_install_keys::Identity,
    ) -> Result<crate::flow_install_keys::Status, WireError> {
        self.ops.flow_install_key_status(identity)
    }
    fn scope_describe(
        &self,
        owner: &subc_protocol::Principal,
        scope_ref: &str,
    ) -> Result<crate::ScopeDescription, crate::ScopeDescribeError> {
        self.ops.scope_describe(owner, scope_ref)
    }
    fn grant_would_ask(
        &self,
        flow_id: &str,
        route: &str,
        agent_id: Option<&str>,
        provider: &str,
        grant: &str,
    ) -> Result<bool, TransportError> {
        self.ops
            .grant_would_ask(flow_id, route, agent_id, provider, grant)
    }
    fn provider_ready(
        &self,
        flow_id: &str,
        kind: &CallKind,
    ) -> Result<(), crate::flow_refusal::FlowRefusal> {
        self.target(kind)
            .map_or(Ok(()), |host| host.provider_ready(flow_id, kind))
    }
    fn supports_core_capability(&self, capability: &str) -> bool {
        self.core.supports_core_capability(capability)
    }
    fn on_catalog_change(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        self.core.on_catalog_change(notify);
    }
    fn refusal_committed(&self, request: &CallRequest, refusal: &crate::flow_refusal::FlowRefusal) {
        if let Some(host) = self.target(&request.kind) {
            host.refusal_committed(request, refusal);
        }
    }
    fn configure_flow(&self, flow_id: &str, scope: Option<crate::flow_scope::RegisteredScope>) {
        self.ops.configure_flow(flow_id, scope);
    }
    fn flow_head_configured(&self, flow_id: &str) -> bool {
        self.ops.flow_head_configured(flow_id)
    }
    fn retain_flow_routes(&self, flow_id: &str, live: &std::collections::HashSet<String>) {
        self.ops.retain_flow_routes(flow_id, live);
    }
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.target(kind)
            .map_or(CallClass::Query, |host| host.classify(kind))
    }
    fn known_class(&self, kind: &CallKind) -> Option<CallClass> {
        self.target(kind)
            .map_or(Some(CallClass::Query), |host| host.known_class(kind))
    }
    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        match self.target(&request.kind) {
            Some(host) => host.dispatch(request),
            None => Err(TransportError::unsent("no host for this call kind")),
        }
    }
    fn dispatch_classified(
        &self,
        request: &CallRequest,
        class: CallClass,
    ) -> Result<Dispatched, TransportError> {
        match self.target(&request.kind) {
            Some(host) => host.dispatch_classified(request, class),
            None => Err(TransportError::unsent("no host for this call kind")),
        }
    }
    fn dispatch_classified_on_route(
        &self,
        request: &CallRequest,
        class: CallClass,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        match self.target(&request.kind) {
            Some(host) => host.dispatch_classified_on_route(request, class, route),
            None => Err(TransportError::unsent("no host for this call kind")),
        }
    }
    fn dispatch_committed(&self, request: &CallRequest) {
        if let Some(host) = self.target(&request.kind) {
            host.dispatch_committed(request);
        }
    }
    fn now_ms(&self) -> f64 {
        self.ops.now_ms()
    }
    fn random(&self) -> f64 {
        self.ops.random()
    }
    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.ops.attach(sink.clone());
        self.core.attach(sink);
    }
    fn bind_fs_temps(&self, ledger: Arc<dyn crate::builtins::fs::TempLedger>) {
        self.builtins.bind_fs_temps(ledger);
    }
}
