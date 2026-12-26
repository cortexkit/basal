//! Daemon declarations come from the transport's catalog: a shared copy the
//! daemon's catalog watch keeps current, or a read per request when no watch
//! is open, so a revocation never outlives the generation that announced it.
use crate::transport::{Transport, WireError};
use crate::{Catalog, EventBody, EventDecl, EventOrigin, OpDecl, OpKind};
use cortexkit_role_tool_provider::catalog::{CatalogAnswer, CatalogRequest};
use cortexkit_role_tool_provider::{CATALOG_REMOVED, describe::RoleDescribe};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::manifest::{
    CAP_CATALOG_EVENTS_V1, EventDeclaration, ExecutionMode, ManagementOperationKind, ProviderRole,
};

/// Daemon-wide capabilities from basal's latest registration acknowledgement.
/// Until an acknowledgement arrives, catalog event fields are not authoritative.
#[derive(Default)]
pub struct DaemonCapabilities {
    catalog_events: AtomicBool,
}

impl DaemonCapabilities {
    pub fn supports_catalog_events(&self) -> bool {
        self.catalog_events.load(Ordering::SeqCst)
    }

    pub fn observe_hello_ack(&self, ack: &subc_protocol::ModuleHelloAckBody) {
        self.catalog_events.store(
            ack.subc_capabilities
                .iter()
                .any(|cap| cap == CAP_CATALOG_EVENTS_V1),
            Ordering::SeqCst,
        );
    }
}

/// Convert the publisher's manifest declarations, not inferred subject names.
/// Notices contain no event body; the read-only `events_get` tool supplies
/// that body under the receiving flow's own daemon scope, before script startup.
pub fn declared_event(events: &[EventDeclaration], name: &str, version: u32) -> Option<EventDecl> {
    events
        .iter()
        .find(|e| e.name == name && e.version == version)
        .map(|event| EventDecl {
            headers: event.headers.clone(),
            // The declaration has no provenance marker. Treat all publisher text
            // as external rather than granting trust the publisher did not declare.
            origin: EventOrigin::External,
            body: EventBody::Resolved {
                resolve_op: crate::catalog::EVENT_BODY_OP.into(),
            },
        })
}

/// Only explicit declarations count; roles and subject names do not declare events.
#[cfg(test)]
fn catalog_event_declarations(entry: &Value) -> Option<Vec<EventDeclaration>> {
    entry
        .get("events")?
        .as_array()?
        .iter()
        .map(|event| {
            let mut event = event.clone();
            // Missing filter hints do not change whether the event is declared.
            event.as_object_mut()?.entry("headers").or_insert(json!([]));
            serde_json::from_value(event).ok()
        })
        .collect()
}

/// A fresh call key for a read-only role op (`role.describe`,
/// `tool.catalog`). Such a read changes nothing, so the key only has to be
/// well formed and not collide with an earlier call.
fn role_call_key() -> String {
    use std::sync::atomic::AtomicU64;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "basal-catalog-read-{nanos}-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Reads `module`'s own `tool.catalog` answer: `role.describe` first, then
/// a preset-less `tool.catalog`. Only an empty answer leads to a read of the
/// `flow` preset, if listed. The answer carries per-tool declarations the
/// daemon catalog does not, such as `emits_events` and `modes`.
///
/// Each request is bounded by the transport's call timeout. A failed call,
/// an invalid description, or an answer that does not decode is an error.
pub fn read_tool_catalog(
    transport: &dyn Transport,
    module: &str,
) -> Result<CatalogAnswer, WireError> {
    read_tool_catalog_with(Some("flow"), false, |name, arguments| {
        transport.tool(module, name, arguments, &role_call_key())
    })
    .map(|(answer, _)| answer)
}

/// `read_tool_catalog` for a codemode run: the requests go on a route
/// opened under the run's own scope `scope` and bound with `identity`, so the
/// provider sees the codemode call mode its run binds will carry, and they
/// carry no envelope call key. Providers such as AFT refuse a bind whose
/// harness is not one they recognise, and providers such as cerebellum admit
/// basal only on a codemode run scope.
///
/// The first `tool.catalog` request names no preset. Only an empty answer
/// that lists the run's preset gets a second read naming it, in the catalog
/// arguments, not the envelope. The boolean records whether the first answer
/// lists the run's preset, so the program can send it on tool calls even when
/// the catalog came from a preset-less read.
pub fn read_tool_catalog_on_run(
    transport: &dyn Transport,
    scope: &subc_protocol::scope::ScopeSelector,
    identity: &subc_protocol::BindIdentity,
    module: &str,
    preset: Option<&str>,
) -> Result<(CatalogAnswer, bool), WireError> {
    read_tool_catalog_with(preset, true, |name, arguments| {
        transport.role_on_run_scope(scope, identity, module, name, arguments)
    })
}

fn read_tool_catalog_with(
    preset: Option<&str>,
    want_removed: bool,
    mut send: impl FnMut(&str, Value) -> Result<Value, WireError>,
) -> Result<(CatalogAnswer, bool), WireError> {
    let describe = describe_then(&mut send)?;
    let want_removed = want_removed
        && describe
            .capabilities
            .iter()
            .any(|cap| cap == CATALOG_REMOVED);
    let mut read = |request: &CatalogRequest| catalog_read(&mut send, request);
    let request = CatalogRequest::new(Default::default());
    let request = if want_removed {
        request.with_removed(true)
    } else {
        request
    };
    let mut answer = read(&request)?;
    if !want_removed {
        answer.removed.clear();
    }
    let serves_preset =
        preset.is_some_and(|preset| crate::run_scope::provider_serves_preset(&answer, preset));
    // A named preset may list only direct-call tools, omitting tools that
    // the preset-less catalog exposes to programs.
    if !answer.tools.is_empty() {
        return Ok((answer, serves_preset));
    }
    if let Some(preset) = preset.filter(|_| serves_preset) {
        // The preset can narrow the tool list, but the removal reasons are
        // for the program's unfiltered catalog, not for that preset.
        let mut fallback = read(&CatalogRequest::new(Default::default()).with_preset(preset))?;
        fallback.removed = answer.removed;
        answer = fallback;
    }
    Ok((answer, serves_preset))
}

/// Reads and checks the provider's `role.describe`, which must precede a
/// `tool.catalog` read.
fn describe_then(
    send: &mut impl FnMut(&str, Value) -> Result<Value, WireError>,
) -> Result<RoleDescribe, WireError> {
    use cortexkit_role_tool_provider::describe::check_describe;
    let describe = send("role.describe", json!({}))?;
    check_describe(&describe)
        .map_err(|problems| WireError::Unreadable(format!("role.describe: {problems:?}")))
}

fn catalog_read(
    send: &mut impl FnMut(&str, Value) -> Result<Value, WireError>,
    request: &CatalogRequest,
) -> Result<CatalogAnswer, WireError> {
    let request = serde_json::to_value(request).map_err(|e| WireError::NeverSent(e.to_string()))?;
    let answer = send("tool.catalog", request)?;
    serde_json::from_value(answer)
        .map_err(|e| WireError::Unreadable(format!("tool.catalog answer: {e}")))
}

/// Reads `module`'s `tool.catalog` answer for the `flow` preset on basal's
/// own route: `role.describe`, then one `tool.catalog` naming the preset. A
/// provider serving dynamic tools lists there the plugin tools flows may
/// call, which its preset-less answer and its daemon manifest don't name.
///
/// Each request is bounded by the transport's call timeout. A failed call,
/// an invalid description, or an answer that does not decode is an error.
pub fn read_flow_preset_catalog(
    transport: &dyn Transport,
    module: &str,
) -> Result<CatalogAnswer, WireError> {
    let mut send =
        |name: &str, arguments: Value| transport.tool(module, name, arguments, &role_call_key());
    describe_then(&mut send)?;
    let mut request = CatalogRequest::new(Default::default());
    request.preset = Some("flow".to_owned());
    catalog_read(&mut send, &request)
}

pub use crate::core_identity::CORE_MODULE as CORE;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    Management,
    Tool,
}
#[derive(Debug, Clone)]
pub struct CatalogOp {
    pub declaration: OpDecl,
    pub surface: Surface,
    pub execution_mode: Option<ExecutionMode>,
    pub(crate) dynamic_flow_tool: bool,
}

pub struct SubcCatalog {
    transport: Arc<dyn Transport>,
    denylist: Vec<(String, String)>,
    daemon_capabilities: Arc<DaemonCapabilities>,
    snapshot: Option<Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError>>,
}
impl SubcCatalog {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self {
            transport,
            snapshot: None,
            daemon_capabilities: Arc::new(DaemonCapabilities::default()),
            denylist: vec![
                ("aft".into(), "bash".into()),
                ("basal".into(), "codemode".into()),
            ],
        }
    }
    pub fn with_daemon_capabilities(mut self, capabilities: Arc<DaemonCapabilities>) -> Self {
        self.daemon_capabilities = capabilities;
        self
    }
    /// Whether `module` advertises `capability` in the last daemon catalog
    /// snapshot. Reads only the cached snapshot, so a call path can ask without
    /// a daemon round trip; no snapshot yet answers false.
    pub fn cached_provides(&self, module: &str, capability: &str) -> bool {
        self.transport
            .cached_catalog_snapshot()
            .is_some_and(|catalog| {
                catalog
                    .module(module)
                    .is_some_and(|entry| entry.provides(capability))
            })
    }

    pub fn resolve(&self, module: &str, op: &str) -> Result<Option<CatalogOp>, WireError> {
        self.resolve_for_dispatch(module, op).map(|(decl, _)| decl)
    }
    /// Scope capability and operation kind come from the same fresh snapshot.
    /// A missing provider is not evidence that an operation was removed: the
    /// provider may simply be disconnected while the daemon rebuilds its catalog.
    pub fn resolve_for_dispatch(
        &self,
        module: &str,
        op: &str,
    ) -> Result<(Option<CatalogOp>, bool), WireError> {
        let catalog = self.snapshot_for(module)?;
        let entry = registered_entry(&catalog, module, op)?;
        self.resolve_entry(module, op, entry)
    }

    /// `resolve_for_dispatch` for a flow call. An op the provider's daemon
    /// manifest doesn't declare resolves, when the provider declares
    /// `tool-catalog-dynamic/v1`, as a plugin read tool (see
    /// `catalog::dynamic_read_decl`): install admitted it from the
    /// provider's `flow`-preset row, and the provider refuses the call if
    /// the tool is no longer read-only.
    pub fn resolve_flow_call(
        &self,
        module: &str,
        op: &str,
    ) -> Result<(Option<CatalogOp>, bool), WireError> {
        let catalog = self.snapshot_for(module)?;
        let entry = registered_entry(&catalog, module, op)?;
        let (found, flow_capable) = self.resolve_entry(module, op, entry)?;
        if found.is_some() || !entry.provides(crate::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY) {
            return Ok((found, flow_capable));
        }
        let mut declaration = crate::catalog::dynamic_read_decl();
        declaration.shell_capable = self.denied(module, op);
        Ok((
            Some(CatalogOp {
                declaration,
                surface: Surface::Tool,
                execution_mode: None,
                dynamic_flow_tool: true,
            }),
            flow_capable,
        ))
    }

    /// Whether the operator's shell denylist names `module`'s `op`.
    fn denied(&self, module: &str, op: &str) -> bool {
        self.denylist
            .iter()
            .any(|(m, o)| m.eq_ignore_ascii_case(module) && o.eq_ignore_ascii_case(op))
    }

    fn resolve_entry(
        &self,
        module: &str,
        op: &str,
        entry: &crate::catalog_snapshot::Module,
    ) -> Result<(Option<CatalogOp>, bool), WireError> {
        let mut found = None;
        for role in &entry.roles {
            let candidate = match role {
                ProviderRole::ManagementSurface { operations, .. } => {
                    operations.iter().find(|o| o.name == op).map(|o| {
                        (
                            Surface::Management,
                            match o.kind {
                                ManagementOperationKind::Query => OpKind::Query,
                                ManagementOperationKind::Mutate => OpKind::Mutate,
                            },
                            None,
                        )
                    })
                }
                ProviderRole::ToolProvider { tools, .. } => {
                    tools.iter().find(|t| t.name == op).map(|t| {
                        (
                            Surface::Tool,
                            if t.execution_mode == ExecutionMode::Pure {
                                OpKind::Query
                            } else {
                                OpKind::Mutate
                            },
                            Some(t.execution_mode),
                        )
                    })
                }
                _ => None,
            };
            if let Some((surface, kind, execution_mode)) = candidate {
                if found.is_some() {
                    return Err(WireError::Unknown(
                        "ambiguous op on management and tool surfaces".into(),
                    ));
                }
                // The protocol describes replay safety but does not declare
                // whether an operation runs a shell. The operator's denylist
                // supplies that missing declaration for known shell operations.
                let shell_capable = self.denied(module, op);
                found = Some(CatalogOp {
                    declaration: OpDecl {
                        kind: Some(kind),
                        cause_echo: false,
                        shell_capable,
                    },
                    surface,
                    execution_mode,
                    dynamic_flow_tool: false,
                });
            }
        }
        let flow_capable = entry.provides("flow-scopes/v1");
        Ok((found, flow_capable))
    }
    fn snapshot(&self) -> Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError> {
        self.snapshot
            .clone()
            .unwrap_or_else(|| self.transport.catalog_snapshot())
    }
    /// A snapshot to look `module` up in. When a copy the transport served from
    /// its shared cache doesn't list the module, or lists it as never
    /// registered, the module may have registered after that copy was read, so
    /// the transport reads once more. A failed refresh keeps the first answer.
    fn snapshot_for(
        &self,
        module: &str,
    ) -> Result<Arc<crate::catalog_snapshot::CatalogSnapshot>, WireError> {
        let snapshot = self.snapshot()?;
        if snapshot.module(module).is_some_and(|m| m.registered) {
            return Ok(snapshot);
        }
        match self.transport.refresh_catalog_snapshot(&snapshot) {
            Some(Ok(fresh)) => Ok(fresh),
            Some(Err(error)) => {
                tracing::debug!(
                    ?error,
                    module,
                    "catalog refresh after a missing module failed"
                );
                Ok(snapshot)
            }
            None => Ok(snapshot),
        }
    }
    /// Reads `module`'s own declaration of whether its tool `op` can make it
    /// emit an event: the typed `emits_events` of the tool's entry in the
    /// module's `tool.catalog` answer. A management op, or a tool the answer
    /// does not list, declares nothing (`Ok(None)`). A failed call or an
    /// answer that does not decode is an error, never a declaration.
    ///
    /// Each request is bounded by the transport's call timeout.
    pub fn tool_emits_events(&self, module: &str, op: &str) -> Result<Option<bool>, WireError> {
        // Only tools carry the declaration; a management op has none to read.
        match self.resolve(module, op)? {
            Some(found) if found.surface == Surface::Tool => {}
            _ => return Ok(None),
        }
        let answer = read_tool_catalog(self.transport.as_ref(), module)?;
        Ok(answer
            .tools
            .into_iter()
            .find(|tool| tool.name == op)
            .and_then(|tool| tool.emits_events))
    }
    pub fn known_agent(&self, agent: &str) -> Result<bool, WireError> {
        self.resolve_agent(agent).map(|id| id.is_some())
    }

    pub fn known_workspace(&self, id: &str) -> Result<bool, WireError> {
        Ok(self.workspace_entry(id)?.is_some())
    }

    fn enumerate_workspace(&self, id: &str) -> Result<Value, WireError> {
        self.enumerate(json!({"workspaceId": id}))
    }

    fn enumerate(&self, params: Value) -> Result<Value, WireError> {
        let Some(op) = self.resolve("entorhinal", "enumerate")? else {
            return Err(WireError::Unreadable("entorhinal.enumerate missing".into()));
        };
        if op.surface != Surface::Management || op.declaration.kind != Some(OpKind::Query) {
            return Err(WireError::Unreadable(
                "entorhinal.enumerate is not a management query".into(),
            ));
        }
        self.transport.management("entorhinal", "enumerate", params)
    }

    fn workspace_entry(&self, id: &str) -> Result<Option<Value>, WireError> {
        let reply = self.enumerate_workspace(id)?;
        Ok(Self::find_workspace(&reply, id)?.cloned())
    }

    fn find_workspace<'a>(reply: &'a Value, id: &str) -> Result<Option<&'a Value>, WireError> {
        let workspaces = reply["workspaces"].as_array().ok_or_else(|| {
            WireError::Unreadable("entorhinal.enumerate workspaces missing".into())
        })?;
        let mut found = None;
        for workspace in workspaces {
            let workspace_id = workspace["workspaceId"]
                .as_str()
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| {
                    WireError::Unreadable("entorhinal.enumerate workspaceId missing".into())
                })?;
            if workspace_id == id {
                found = Some(workspace);
            }
        }
        Ok(found)
    }

    /// Resolves either public agent identifier through core's agent registry.
    pub fn resolve_agent(&self, agent: &str) -> Result<Option<String>, WireError> {
        Ok(self.lookup_agent(agent, true)?.map(|(id, _)| id))
    }

    fn lookup_agent(
        &self,
        agent: &str,
        allow_name: bool,
    ) -> Result<Option<(String, crate::catalog::AgentProfile)>, WireError> {
        let module = CORE;
        let mut cursor: Option<String> = None;
        let mut seen = std::collections::BTreeSet::new();
        let mut named = std::collections::BTreeSet::new();
        loop {
            let mut params = json!({});
            if let Some(c) = &cursor {
                params["cursor"] = Value::String(c.clone());
            }
            let reply = self.transport.management(module, "agent.list", params)?;
            let agents = reply
                .get("agents")
                .and_then(Value::as_array)
                .ok_or_else(|| WireError::Unknown("agent.list agents missing".into()))?;
            for entry in agents {
                let id = entry
                    .get("agent_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| WireError::Unreadable("agent.list agent_id missing".into()))?;
                let name = entry
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty());
                if id == agent {
                    return Ok(Some((
                        id.to_owned(),
                        crate::catalog::AgentProfile {
                            name: name.map(str::to_owned),
                        },
                    )));
                }
                if allow_name && name == Some(agent) {
                    named.insert(id.to_owned());
                }
            }
            match reply.get("next_cursor") {
                None | Some(Value::Null) => {
                    return match named.len() {
                        0 => Ok(None),
                        1 => Ok(named.into_iter().next().map(|id| {
                            (
                                id,
                                crate::catalog::AgentProfile {
                                    name: Some(agent.to_owned()),
                                },
                            )
                        })),
                        _ => Err(WireError::Unreadable("ambiguous agent display name".into())),
                    };
                }
                Some(Value::String(c)) if seen.insert(c.clone()) => cursor = Some(c.clone()),
                _ => {
                    return Err(WireError::Unknown(
                        "invalid or repeated agent cursor".into(),
                    ));
                }
            }
        }
    }
    fn fleet_workspace_membership(
        &self,
        agent_id: &str,
        require_project: bool,
    ) -> Result<Vec<String>, WireError> {
        let Some(op) = self.resolve("entorhinal", "agent.fleet_identity")? else {
            return Err(WireError::Unreadable(
                "entorhinal.agent.fleet_identity missing".into(),
            ));
        };
        if op.surface != Surface::Management || op.declaration.kind != Some(OpKind::Query) {
            return Err(WireError::Unreadable(
                "entorhinal.agent.fleet_identity is not a management query".into(),
            ));
        }
        // Transport already decodes the management result envelope. Decoding it
        // again would hide a malformed double envelope or discard a valid reply.
        let reply = self
            .transport
            .management("entorhinal", "agent.fleet_identity", json!({}))?;
        let agents = reply["agents"]
            .as_array()
            .ok_or_else(|| WireError::Unreadable("agent.fleet_identity agents missing".into()))?;
        let mut membership = Vec::new();
        let mut seen = false;
        for entry in agents {
            let id = entry["agentId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    WireError::Unreadable("agent.fleet_identity agentId missing".into())
                })?;
            let workspace = match entry.get("workspace") {
                None => None,
                Some(value) => Some(
                    value["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| {
                            WireError::Unreadable(
                                "agent.fleet_identity workspace id missing".into(),
                            )
                        })?,
                ),
            };
            if id != agent_id {
                continue;
            }
            if require_project && std::mem::replace(&mut seen, true) {
                return Err(WireError::Unreadable(
                    "duplicate agent workspace placement".into(),
                ));
            }
            if !require_project
                || entry
                    .pointer("/project/id")
                    .and_then(Value::as_str)
                    .is_some_and(|project| !project.is_empty())
            {
                membership.extend(workspace.map(str::to_owned));
            }
        }
        if membership.len() > 1 {
            return Err(WireError::Unreadable(
                "duplicate agent workspace placement".into(),
            ));
        }
        Ok(membership)
    }
}

/// What `module` declared when it last registered. A module that the daemon
/// doesn't list, or that has never registered, is a readiness error and not an
/// answer: on a first start the modules appear one after another, and one that
/// isn't there yet says nothing about the operations and events it will have.
fn registered_entry<'a>(
    catalog: &'a crate::catalog_snapshot::CatalogSnapshot,
    module: &str,
    action: &str,
) -> Result<&'a crate::catalog_snapshot::Module, WireError> {
    catalog
        .module(module)
        .filter(|entry| entry.registered)
        .ok_or_else(|| {
            WireError::Typed(crate::flow_refusal::FlowRefusal::new(
                crate::flow_refusal::RefusalReason::ProviderNotCatalogued,
                module,
                action,
            ))
        })
}

/// The approved folders in Agents and Projects' reply to `enumerate`. One
/// malformed row refuses the whole reply: skipping it could turn a reply this
/// build doesn't understand into "no project has a folder here".
fn registered_folders(reply: &Value) -> Result<Vec<String>, WireError> {
    let malformed = |what: &str| WireError::Unreadable(format!("entorhinal.enumerate {what}"));
    let mut folders = Vec::new();
    for project in reply["projects"]
        .as_array()
        .ok_or_else(|| malformed("projects missing"))?
    {
        if !project["projectId"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty())
        {
            return Err(malformed("project projectId missing"));
        }
        let roots = project["roots"]
            .as_array()
            .filter(|roots| roots.iter().all(Value::is_string))
            .ok_or_else(|| malformed("project roots invalid"))?;
        // Approval is only in the records. Roots without records come from an
        // Agents and Projects that can't say which of them are approved.
        let records = match project.get("rootRecords") {
            Some(Value::Array(records)) if !records.is_empty() || roots.is_empty() => records,
            None | Some(Value::Null) if roots.is_empty() => continue,
            _ => return Err(malformed("project rootRecords missing or invalid")),
        };
        for record in records {
            let root = record["root"]
                .as_str()
                .filter(|root| std::path::Path::new(root).is_absolute())
                .ok_or_else(|| malformed("project folder path invalid"))?;
            match record["approval"]["state"].as_str() {
                Some("approved") => folders.push(root.to_owned()),
                Some("unapproved") => {}
                _ => return Err(malformed("project folder approval invalid")),
            }
        }
    }
    Ok(folders)
}

impl Catalog for SubcCatalog {
    fn resolve_agent_identity(
        &self,
        id: &str,
    ) -> Result<crate::identity_watch::AgentIdentity, WireError> {
        crate::identity_watch::resolve(self.transport.as_ref(), id)
    }

    fn request_snapshot(&self) -> Option<Arc<dyn Catalog>> {
        Some(Arc::new(Self {
            transport: self.transport.clone(),
            denylist: self.denylist.clone(),
            daemon_capabilities: self.daemon_capabilities.clone(),
            snapshot: Some(self.snapshot()),
        }))
    }
    fn module_display_name(&self, module: &str) -> Option<String> {
        let snapshot = match self.snapshot.as_ref() {
            Some(Ok(snapshot)) => Some(snapshot.clone()),
            Some(Err(_)) => None,
            None => self.transport.cached_catalog_snapshot(),
        }?;
        snapshot
            .module(module)?
            .display_name
            .clone()
            .filter(|name| !name.trim().is_empty())
    }
    fn workspace_name(&self, id: &str) -> Result<Option<String>, WireError> {
        Ok(self
            .workspace_entry(id)?
            .and_then(|entry| entry["name"].as_str().map(str::to_owned)))
    }
    fn workspaces_of(&self, agent_id: &str) -> Result<Vec<String>, WireError> {
        self.fleet_workspace_membership(agent_id, false)
    }
    fn project_workspaces_of(&self, agent_id: &str) -> Result<Vec<String>, WireError> {
        self.fleet_workspace_membership(agent_id, true)
    }
    fn workspace_project_ids(&self, id: &str) -> Result<Vec<String>, WireError> {
        let reply = self.enumerate_workspace(id)?;
        if Self::find_workspace(&reply, id)?.is_none() {
            return Err(WireError::Unreadable("workspace is not registered".into()));
        }
        let projects = reply["projects"]
            .as_array()
            .ok_or_else(|| WireError::Unreadable("entorhinal.enumerate projects missing".into()))?;
        let mut ids = Vec::new();
        for project in projects {
            let project = project.as_object().ok_or_else(|| {
                WireError::Unreadable("entorhinal.enumerate project is not an object".into())
            })?;
            let workspace = project.get("workspaceId").filter(|value| !value.is_null());
            let Some(workspace) = workspace else {
                continue;
            };
            let workspace = workspace
                .as_str()
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| WireError::Unreadable("project workspaceId invalid".into()))?;
            if workspace == id {
                let project_id = project
                    .get("projectId")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| WireError::Unreadable("project projectId missing".into()))?;
                ids.push(project_id.to_owned());
            }
        }
        Ok(ids)
    }
    fn project_folders(&self) -> Result<Vec<String>, WireError> {
        registered_folders(&self.enumerate(json!({}))?)
    }
    fn workspace_agents(
        &self,
        workspace: &str,
        timeout: std::time::Duration,
    ) -> Result<Vec<String>, WireError> {
        crate::install_settings::workspace_agents(self.transport.as_ref(), workspace, timeout)
    }
    fn workspace_known(&self, id: &str) -> Result<bool, WireError> {
        self.known_workspace(id)
    }
    fn supports_flow_scopes(&self, module: &str) -> bool {
        self.snapshot_for(module).ok().is_some_and(|c| {
            c.module(module)
                .is_some_and(|m| m.provides("flow-scopes/v1"))
        })
    }
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.snapshot_for(module).ok().is_some_and(|c| {
            c.module(module)
                .is_some_and(|m| m.provides("flow-scopes/v1") || m.provides("call-modes/v1"))
        })
    }
    fn flow_operations(&self, module: &str) -> Result<Option<Vec<String>>, WireError> {
        let catalog = self.snapshot_for(module)?;
        let entry = catalog.module(module).ok_or_else(|| {
            WireError::Unreadable(format!("module {module} missing from catalog"))
        })?;
        Ok(entry.flow_operations.clone())
    }
    fn event(&self, module: &str, name: &str, version: u32) -> Option<EventDecl> {
        self.lookup_event(module, name, version).ok().flatten()
    }
    fn lookup_event(
        &self,
        module: &str,
        name: &str,
        version: u32,
    ) -> Result<Option<EventDecl>, WireError> {
        if !self.daemon_capabilities.supports_catalog_events() {
            return Ok(None);
        }
        let catalog = self.snapshot_for(module)?;
        Ok(registered_entry(&catalog, module, name)?
            .events
            .as_ref()
            .and_then(|events| declared_event(events, name, version)))
    }
    fn event_undeclared(&self, module: &str, name: &str, version: u32) -> bool {
        // Without the capability the daemon relays no declarations at all, so a
        // missing one proves nothing.
        self.daemon_capabilities.supports_catalog_events()
            && self.snapshot_for(module).is_ok_and(|catalog| {
                catalog.module(module).is_some_and(|entry| {
                    entry.registered
                        && entry
                            .events
                            .as_ref()
                            .and_then(|events| declared_event(events, name, version))
                            .is_none()
                })
            })
    }
    fn event_body_schema(&self, module: &str, name: &str, version: u32) -> Option<Value> {
        if !self.daemon_capabilities.supports_catalog_events() {
            return None;
        }
        let catalog = self.snapshot_for(module).ok()?;
        catalog
            .module(module)?
            .events
            .as_ref()?
            .iter()
            .find(|event| event.name == name && event.version == version)?
            .body_schema
            .clone()
    }
    fn op(&self, module: &str, op: &str) -> Option<OpDecl> {
        self.lookup_op(module, op).ok().flatten()
    }
    fn lookup_op(&self, module: &str, op: &str) -> Result<Option<OpDecl>, WireError> {
        self.resolve(module, op)
            .map(|decl| decl.map(|o| o.declaration))
    }
    fn emits_events(&self, module: &str, op: &str) -> Result<Option<bool>, WireError> {
        self.tool_emits_events(module, op)
    }
    fn tool_contract(&self, module: &str, op: &str) -> Result<Option<Value>, WireError> {
        match self.resolve(module, op)? {
            Some(found) if found.surface == Surface::Tool => {}
            _ => return Ok(None),
        }
        let answer = read_tool_catalog(self.transport.as_ref(), module)?;
        let mut tools = answer.tools.into_iter().filter(|tool| tool.name == op);
        let tool = tools
            .next()
            .ok_or_else(|| WireError::Unreadable("tool missing from provider catalog".into()))?;
        if tools.next().is_some() {
            return Err(WireError::Unreadable("duplicate provider tool".into()));
        }
        serde_json::to_value(tool)
            .map(Some)
            .map_err(|e| WireError::Unreadable(e.to_string()))
    }
    fn serves_dynamic_tools(&self, module: &str) -> Result<bool, WireError> {
        let catalog = self.snapshot_for(module)?;
        Ok(catalog
            .module(module)
            .is_some_and(|entry| entry.provides(crate::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY)))
    }
    fn dynamic_flow_tool(&self, module: &str, op: &str) -> Result<Option<Value>, WireError> {
        let (declared, _) = self.resolve_for_dispatch(module, op)?;
        if declared.is_some() || !self.serves_dynamic_tools(module)? {
            return Ok(None);
        }
        let answer = read_flow_preset_catalog(self.transport.as_ref(), module)?;
        let mut tools = answer.tools.into_iter().filter(|tool| tool.name == op);
        let Some(tool) = tools.next() else {
            return Ok(None);
        };
        if tools.next().is_some() {
            return Err(WireError::Unreadable("duplicate provider tool".into()));
        }
        serde_json::to_value(tool)
            .map(Some)
            .map_err(|e| WireError::Unreadable(e.to_string()))
    }
    fn agent_known(&self, agent: &str) -> Result<bool, WireError> {
        self.known_agent(agent)
    }
    fn agent_profile(&self, id: &str) -> Result<Option<crate::catalog::AgentProfile>, WireError> {
        Ok(self.lookup_agent(id, false)?.map(|(_, profile)| profile))
    }
    fn agent_id(&self, agent: &str) -> Result<Option<String>, WireError> {
        self.resolve_agent(agent)
    }
    fn resolve_agents(&self, agents: &[&str]) -> Result<Vec<Option<String>>, WireError> {
        self.read_agent_directory().resolve(agents)
    }

    fn agent_directory(&self) -> Option<crate::catalog::AgentDirectory> {
        Some(self.read_agent_directory())
    }
}

impl SubcCatalog {
    fn read_agent_directory(&self) -> crate::catalog::AgentDirectory {
        let mut entries = Vec::new();
        let error = self.read_agent_pages(&mut entries).err();
        crate::catalog::AgentDirectory { entries, error }
    }

    fn read_agent_pages(
        &self,
        entries: &mut Vec<(String, Option<String>)>,
    ) -> Result<(), WireError> {
        let module = CORE;
        let mut cursor: Option<String> = None;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let mut params = json!({});
            if let Some(cursor) = &cursor {
                params["cursor"] = json!(cursor);
            }
            let reply = self.transport.management(module, "agent.list", params)?;
            for entry in reply["agents"]
                .as_array()
                .ok_or_else(|| WireError::Unreadable("agent.list agents missing".into()))?
            {
                let id = entry["agent_id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| WireError::Unreadable("agent.list agent_id missing".into()))?;
                entries.push((id.to_owned(), entry["name"].as_str().map(str::to_owned)));
            }
            match reply.get("next_cursor") {
                None | Some(Value::Null) => break,
                Some(Value::String(next)) if seen.insert(next.clone()) => {
                    cursor = Some(next.clone())
                }
                _ => {
                    return Err(WireError::Unreadable(
                        "invalid or repeated agent cursor".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "install_tool_contract_vectors_tests.rs"]
mod install_tool_contract_vectors_tests;

#[cfg(test)]
mod event_tests {
    use super::*;

    #[test]
    fn catalog_event_mapping_preserves_names_versions_and_filter_headers() {
        let entry = json!({"events":[
            {"name":"github_pr_changed","version":1,"headers":["repo","project","pr"]},
            {"name":"digest_delivered","version":2}
        ]});
        let events = catalog_event_declarations(&entry).unwrap();
        assert_eq!(
            events,
            vec![
                EventDeclaration::new("github_pr_changed", 1).with_headers(vec![
                    "repo".into(),
                    "project".into(),
                    "pr".into()
                ]),
                EventDeclaration::new("digest_delivered", 2),
            ]
        );
        assert_eq!(
            catalog_event_declarations(&json!({"events":[]})),
            Some(vec![])
        );
        assert!(catalog_event_declarations(&json!({})).is_none());
        assert!(catalog_event_declarations(&json!({"events":[{"name":"broken"}]})).is_none());
    }

    #[test]
    fn catalog_event_lookup_requires_the_declared_name_and_version() {
        let events =
            vec![EventDeclaration::new("github_pr_changed", 1).with_headers(vec!["repo".into()])];
        let declaration = declared_event(&events, "github_pr_changed", 1).expect("declared event");
        assert_eq!(
            declaration.body,
            EventBody::Resolved {
                resolve_op: crate::catalog::EVENT_BODY_OP.into()
            }
        );
        assert_eq!(declaration.origin, EventOrigin::External);
        assert!(declared_event(&events, "github_issue_changed", 1).is_none());
        assert!(declared_event(&events, "github_pr_changed", 2).is_none());
        assert!(declared_event(&[], "github_pr_changed", 1).is_none());
    }
}

#[cfg(test)]
mod op_lookup_tests {
    use super::*;
    use crate::flow_refusal::RefusalReason;
    use std::sync::Mutex;

    struct Daemon(Mutex<Result<Value, WireError>>);
    impl Transport for Daemon {
        fn catalog(&self) -> Result<Value, WireError> {
            self.0.lock().unwrap().clone()
        }
        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            panic!("authorization must not dispatch management calls")
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("authorization must not dispatch tools")
        }
    }

    #[test]
    fn op_lookup_distinguishes_missing_provider_missing_op_and_unreadable_catalog() {
        let daemon = Arc::new(Daemon(Mutex::new(Ok(json!({"modules":[]})))));
        let catalog = SubcCatalog::new(daemon.clone());
        let Err(WireError::Typed(refusal)) = catalog.lookup_op("provider", "query") else {
            panic!("a missing provider must remain a typed readiness error")
        };
        assert_eq!(refusal.reason, RefusalReason::ProviderNotCatalogued);
        assert_eq!(refusal.provider, "provider");
        assert_eq!(refusal.action, "query");
        assert!(refusal.readiness());

        *daemon.0.lock().unwrap() = Ok(json!({"modules":[{
            "module_id":"provider","roles":[],"capabilities":{"provides":[]}
        }]}));
        assert_eq!(catalog.lookup_op("provider", "query"), Ok(None));
        *daemon.0.lock().unwrap() = Ok(json!({"modules":[{
            "module_id":"provider","capabilities":{"provides":[]},
            "roles":[{"role":"management_surface","operations":[{"name":"query","kind":"query"}],
                "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]
        }]}));
        let declaration = catalog.lookup_op("provider", "query").unwrap().unwrap();
        assert_eq!(declaration.kind, Some(OpKind::Query));
        assert!(!declaration.shell_capable);

        let failure = WireError::Unreadable("daemon disconnected".into());
        *daemon.0.lock().unwrap() = Err(failure.clone());
        assert_eq!(catalog.lookup_op("provider", "query"), Err(failure));
    }

    fn assert_not_there_yet<T: std::fmt::Debug>(answer: Result<T, WireError>, action: &str) {
        let Err(WireError::Typed(refusal)) = answer else {
            panic!("a module that isn't there yet answered {answer:?}")
        };
        assert_eq!(refusal.reason, RefusalReason::ProviderNotCatalogued);
        assert_eq!(refusal.provider, "provider");
        assert_eq!(refusal.action, action);
    }

    /// On a computer's first start the daemon lists a module that it is still
    /// starting by its id and state alone.
    #[test]
    fn a_module_that_never_registered_has_no_known_events_or_operations() {
        let daemon = Arc::new(Daemon(Mutex::new(Ok(json!({"modules":[]})))));
        let capabilities = Arc::new(DaemonCapabilities::default());
        capabilities.catalog_events.store(true, Ordering::SeqCst);
        let catalog = SubcCatalog::new(daemon.clone()).with_daemon_capabilities(capabilities);
        for modules in [
            json!([]),
            json!([{"module_id":"provider","state":"starting","ready":false,
                "roles":[],"control_ops":[]}]),
        ] {
            *daemon.0.lock().unwrap() = Ok(json!({"modules":modules}));
            assert_not_there_yet(catalog.lookup_event("provider", "changed", 1), "changed");
            assert_not_there_yet(catalog.lookup_op("provider", "query"), "query");
            assert!(catalog.event("provider", "changed", 1).is_none());
            assert!(!catalog.event_undeclared("provider", "changed", 1));
        }

        // Turned off, but registered before: the daemon keeps its declarations.
        let mut entry = json!({"module_id":"provider","state":"disabled","ready":false,
            "module_version":"1.0.0","roles":[],"control_ops":[]});
        *daemon.0.lock().unwrap() = Ok(json!({"modules":[entry.clone()]}));
        assert_eq!(catalog.lookup_event("provider", "changed", 1), Ok(None));
        assert_eq!(catalog.lookup_op("provider", "query"), Ok(None));
        assert!(catalog.event_undeclared("provider", "changed", 1));
        entry["events"] = json!([{"name":"changed","version":1,"headers":[]}]);
        *daemon.0.lock().unwrap() = Ok(json!({"modules":[entry]}));
        assert!(matches!(
            catalog.lookup_event("provider", "changed", 1),
            Ok(Some(_))
        ));
        assert_eq!(catalog.lookup_event("provider", "changed", 2), Ok(None));
    }
}

#[cfg(test)]
mod emits_events_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    /// A daemon whose catalog lists plexus with a management mutation
    /// `label` and a mutating tool `react`, and whose plexus answers each
    /// role op with what the test set for it.
    struct Plexus {
        describe: Value,
        catalogs: Mutex<VecDeque<Result<Value, WireError>>>,
        /// Each role op call: its name, arguments and call key.
        calls: Mutex<Vec<(String, Value, String)>>,
    }

    impl Plexus {
        fn answering(describe: Value, catalog: Result<Value, WireError>) -> Arc<Self> {
            Self::answering_catalogs(describe, [catalog])
        }
        fn answering_catalogs(
            describe: Value,
            catalogs: impl IntoIterator<Item = Result<Value, WireError>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                describe,
                catalogs: Mutex::new(catalogs.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            })
        }
        fn calls(&self) -> Vec<(String, Value, String)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl Transport for Plexus {
        fn catalog(&self) -> Result<Value, WireError> {
            Ok(
                json!({"modules":[{"module_id":"plexus","capabilities":{"provides":[]},"roles":[
                    {"role":"management_surface","operations":[{"name":"label","kind":"mutate"}],
                     "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"},
                    {"role":"tool_provider","tools":[{"name":"react","execution_mode":"mutating","schema":{}}],
                     "identity_scope":[],"concurrency":"serial","emits_push":false,"sub_supervises":false}
                ]}]}),
            )
        }
        fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
            panic!("unexpected management op {op}")
        }
        fn tool(
            &self,
            module: &str,
            name: &str,
            arguments: Value,
            call_key: &str,
        ) -> Result<Value, WireError> {
            assert_eq!(module, "plexus");
            self.calls
                .lock()
                .unwrap()
                .push((name.into(), arguments, call_key.into()));
            match name {
                "role.describe" => Ok(self.describe.clone()),
                "tool.catalog" => self
                    .catalogs
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("catalog reply"),
                _ => panic!("unexpected role op {name}"),
            }
        }
    }

    fn describe() -> Value {
        json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],
            "stability":"alpha"}],"implementation_version":"1"})
    }

    /// A `tool.catalog` answer listing `react` with `emits_events` set to
    /// `declared`, or without the member when `declared` is `None`.
    fn answer(declared: Option<Value>) -> Value {
        let mut react = json!({"name":"react","schema_digest":"0".repeat(64),"semantics":1,
            "capabilities":[],"input_schema":{"type":"object"}});
        if let Some(declared) = declared {
            react["emits_events"] = declared;
        }
        json!({"generation":"g","catalog_digest":"d","tools":[react]})
    }

    fn read(plexus: &Arc<Plexus>, op: &str) -> Result<Option<bool>, WireError> {
        SubcCatalog::new(plexus.clone()).emits_events("plexus", op)
    }

    #[test]
    fn removed_tool_catalog_preserves_notices_across_an_empty_answer_fallback() {
        for on_run in [true, false] {
            let mut description = describe();
            description["capabilities"] = json!([CATALOG_REMOVED]);
            let first = json!({"generation":"g","catalog_digest":"first","presets":["flow"],
                "removed":[{"name":"old","message":"The provider removed this tool."}]});
            let mut fallback = answer(None);
            fallback["removed"] = json!([{"name":"preset_only","message":"Not requested."}]);
            let mut replies = VecDeque::from([description, first, fallback]);
            let mut calls = Vec::new();
            let (catalog, serves_preset) =
                read_tool_catalog_with(Some("flow"), on_run, |name, args| {
                    calls.push((name.to_owned(), args));
                    Ok(replies.pop_front().unwrap())
                })
                .unwrap();
            assert!(serves_preset);
            assert_eq!(catalog.tools[0].name, "react");
            let names: Vec<_> = catalog.read_removed().map(|n| n.name.as_str()).collect();
            let expected: &[&str] = if on_run { &["old"] } else { &[] };
            assert_eq!(names, expected);
            assert_eq!(
                calls,
                [
                    ("role.describe".into(), json!({})),
                    (
                        "tool.catalog".into(),
                        if on_run {
                            json!({"params":{"removed":true}})
                        } else {
                            json!({"params":{}})
                        }
                    ),
                    ("tool.catalog".into(), json!({"preset":"flow","params":{}})),
                ]
            );
        }
    }

    #[test]
    fn reads_the_tools_typed_declaration_from_its_modules_catalog() {
        for (declared, expected) in [
            (Some(json!(false)), Some(false)),
            (Some(json!(true)), Some(true)),
            (None, None),
            // An explicit null decodes as absent, as the contract says.
            (Some(Value::Null), None),
        ] {
            let plexus = Plexus::answering(describe(), Ok(answer(declared.clone())));
            assert_eq!(read(&plexus, "react"), Ok(expected), "{declared:?}");
            let calls = plexus.calls();
            let names: Vec<&str> = calls.iter().map(|(name, ..)| name.as_str()).collect();
            assert_eq!(names, ["role.describe", "tool.catalog"]);
            assert_eq!(calls[1].1, json!({"params":{}}));
            assert_ne!(calls[0].2, calls[1].2, "each call has its own key");
        }
    }

    #[test]
    fn a_capability_index_without_the_catalog_filter_is_readable() {
        // Providers that dropped the retired capability filter keep
        // `tool_capabilities`; reading such a describe must not refuse
        // installs or catalog reads.
        let mut describe = describe();
        describe["tool_capabilities"] = json!(["plexus:github.read/v1"]);
        let plexus = Plexus::answering(describe, Ok(answer(Some(json!(false)))));
        assert_eq!(read(&plexus, "react"), Ok(Some(false)));
    }

    #[test]
    fn a_management_op_or_an_unlisted_tool_declares_nothing() {
        let plexus = Plexus::answering(describe(), Ok(answer(Some(json!(false)))));
        assert_eq!(read(&plexus, "label"), Ok(None));
        assert!(plexus.calls().is_empty(), "management ops are not fetched");
        let other = Plexus::answering(
            describe(),
            Ok(json!({"generation":"g","catalog_digest":"d","tools":[]})),
        );
        assert_eq!(read(&other, "react"), Ok(None));
    }

    #[test]
    fn a_malformed_or_unreadable_answer_is_an_error_not_a_declaration() {
        let malformed = Plexus::answering(describe(), Ok(answer(Some(json!("false")))));
        assert!(
            matches!(read(&malformed, "react"), Err(WireError::Unreadable(e)) if e.contains("tool.catalog")),
            "a non-boolean emits_events does not decode"
        );
        let timed_out = Plexus::answering(describe(), Err(WireError::TimedOut("no reply".into())));
        assert_eq!(
            read(&timed_out, "react"),
            Err(WireError::TimedOut("no reply".into()))
        );
        let bad_describe = Plexus::answering(json!({"majors":[]}), Ok(answer(Some(json!(false)))));
        assert!(matches!(
            read(&bad_describe, "react"),
            Err(WireError::Unreadable(e)) if e.contains("role.describe")
        ));
        assert_eq!(
            bad_describe.calls().len(),
            1,
            "no catalog fetch after a bad describe"
        );
    }

    #[test]
    fn an_empty_preset_catalog_does_not_fall_back_to_a_capability_filter() {
        let mut legacy = describe();
        legacy["capabilities"] = json!(["tool-catalog-capability-filter/v1"]);
        legacy["tool_capabilities"] = json!(["plexus:github.react/v1"]);
        let mut default = json!({"generation":"g","catalog_digest":"default","tools":[]});
        default["presets"] = json!(["flow"]);
        let flow = json!({"generation":"g","catalog_digest":"flow","tools":[]});
        let plexus = Plexus::answering_catalogs(legacy, [Ok(default), Ok(flow)]);
        assert_eq!(read(&plexus, "react"), Ok(None));
        assert_eq!(
            plexus
                .calls()
                .into_iter()
                .map(|(_, args, _)| args)
                .collect::<Vec<_>>(),
            [
                json!({}),
                json!({"params":{}}),
                json!({"params":{},"preset":"flow"}),
            ]
        );
    }
}
