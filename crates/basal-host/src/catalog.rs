//! What the fleet declares: module events, module ops and known agents.
//!
//! basal validates a flow's manifest against this before it can be
//! approved (every event and version it binds to exists, every op it lists
//! exists and says whether it only reads, no op can run a shell, every
//! agent it names exists), and checks the shell marker again before each
//! dispatch, so an op that a module marks shell-capable after a flow was
//! approved is still refused. In production the catalog is the daemon's
//! module catalog; [`MockCatalog`] stands in for it in tests.

#[cfg(any(test, feature = "test-support"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Read-only tool used by install validation and the event-body fetch that
/// runs before an event-triggered script starts.
pub const EVENT_BODY_OP: &str = "events_get";

/// The marker a module declares on an op: whether it only reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    Query,
    Mutate,
}

impl OpKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Mutate => "mutate",
        }
    }
}

/// One module op as its module declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpDecl {
    /// `None` when the module did not mark the op. A flow may not list an
    /// unmarked op: nothing would say whether calling it changes anything.
    pub kind: Option<OpKind>,
    /// The op copies a call's cause into the events it emits as a
    /// consequence, so loop protection can follow it.
    pub cause_echo: bool,
    /// The op can run commands (a shell, or something that wraps one). A
    /// flow never reaches such an op, listed or not.
    pub shell_capable: bool,
}

/// Whether an event's payload carries text from outside the fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOrigin {
    External,
    Internal,
}

/// Where an event's body lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventBody {
    /// The payload carries the body.
    Inline,
    /// The payload carries an id; the module's `resolve_op` reads the body.
    Resolved { resolve_op: String },
}

/// One versioned event as its module declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventDecl {
    pub origin: EventOrigin,
    pub body: EventBody,
    /// Header names the publisher allows in admission filters. Their values
    /// can skip notices, but do not prove anything about the verified body.
    pub headers: Vec<String>,
}

/// The refusal code for an op that needed core's agent registry while it
/// could not be read (core restarting, a timeout, an undecodable reply). It
/// is never a verdict about the agent: the caller should try again.
pub const AGENT_REGISTRY_UNAVAILABLE: &str = "agent_registry_unavailable";

pub struct AgentProfile {
    pub name: Option<String>,
}

/// A request's agent registry scan, including any error that ended it early.
pub struct AgentDirectory {
    pub(crate) entries: Vec<(String, Option<String>)>,
    pub(crate) error: Option<crate::transport::WireError>,
}

impl AgentDirectory {
    /// Every registered agent's stable id with its name, or `None` if the scan
    /// ended early: names that weren't read could repeat one that was.
    pub fn into_names(self) -> Option<Vec<(String, Option<String>)>> {
        self.error.is_none().then_some(self.entries)
    }

    /// Stable IDs already seen remain usable even if a later page failed.
    pub fn profile(&self, id: &str) -> Option<AgentProfile> {
        self.entries
            .iter()
            .find(|(found, _)| found == id)
            .map(|(_, name)| AgentProfile { name: name.clone() })
    }

    pub fn resolve(
        &self,
        agents: &[&str],
    ) -> Result<Vec<Option<String>>, crate::transport::WireError> {
        use crate::transport::WireError;
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        agents
            .iter()
            .map(|agent| {
                if let Some((id, _)) = self.entries.iter().find(|(id, _)| id == agent) {
                    return Ok(Some(id.clone()));
                }
                let named: std::collections::BTreeSet<_> = self
                    .entries
                    .iter()
                    .filter(|(_, name)| name.as_deref() == Some(*agent))
                    .map(|(id, _)| id)
                    .collect();
                match named.len() {
                    0 => Ok(None),
                    1 => Ok(named.into_iter().next().cloned()),
                    _ => Err(WireError::Unreadable("ambiguous agent display name".into())),
                }
            })
            .collect()
    }
}

/// The declarations basal validates manifests against. Implementations
/// must be safe to call from several threads.
pub trait Catalog: Send + Sync {
    /// Freeze daemon declarations for this request. Static catalogs need no
    /// replacement. Callers must acquire this outside the store write lock.
    fn request_snapshot(&self) -> Option<Arc<dyn Catalog>> {
        None
    }
    /// The module's operator-facing product name in this catalog's declarations.
    /// Implementations use only a frozen or cached snapshot, never a new daemon
    /// request. `None` means no display name is available.
    fn module_display_name(&self, _module: &str) -> Option<String> {
        None
    }
    fn supports_flow_scopes(&self, _module: &str) -> bool {
        false
    }
    /// Whether the daemon admits flow calls to the module, through either
    /// `flow-scopes/v1` or `call-modes/v1`.
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.supports_flow_scopes(module)
    }
    /// Management operations the module serves to flows. `None` means the
    /// daemon did not relay a declaration, not that the module serves none.
    fn flow_operations(
        &self,
        _module: &str,
    ) -> Result<Option<Vec<String>>, crate::transport::WireError> {
        Ok(None)
    }
    /// The declaration of `module`'s event `name` at `version`, if declared.
    fn event(&self, module: &str, name: &str, version: u32) -> Option<EventDecl>;

    /// Intake must distinguish an event its module doesn't declare (`Ok(None)`)
    /// from a failed catalog read and from a module that isn't listed or has
    /// never registered. Those are errors, because asking again later can help.
    fn lookup_event(
        &self,
        module: &str,
        name: &str,
        version: u32,
    ) -> Result<Option<EventDecl>, crate::transport::WireError> {
        Ok(self.event(module, name, version))
    }
    /// Whether the module is listed now and does not declare this event version.
    /// False when the catalog cannot be read, does not list the module, or
    /// lists it as never registered: a restarting module leaves the catalog for
    /// a while, so its absence says nothing about the events it publishes. A
    /// static catalog lists every module it knows, so a missing declaration
    /// there is final.
    fn event_undeclared(&self, module: &str, name: &str, version: u32) -> bool {
        self.event(module, name, version).is_none()
    }
    /// Publisher schema for a dry run's sample body. Live delivery does not use it.
    fn event_body_schema(
        &self,
        _module: &str,
        _name: &str,
        _version: u32,
    ) -> Option<serde_json::Value> {
        None
    }
    /// The declaration of `module`'s op `op`, if declared.
    fn op(&self, module: &str, op: &str) -> Option<OpDecl>;
    /// A fresh declaration for authorization. `Ok(None)` means the provider
    /// answered without the op; a failed or incomplete catalog read is an error,
    /// not evidence that the op was removed. Static catalogs can use `op`.
    fn lookup_op(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Option<OpDecl>, crate::transport::WireError> {
        Ok(self.op(module, op))
    }
    /// Provider-owned tool metadata, including capability tags and input schema.
    fn tool_contract(
        &self,
        _module: &str,
        _op: &str,
    ) -> Result<Option<serde_json::Value>, crate::transport::WireError> {
        Ok(None)
    }
    /// Whether `module` declares `tool-catalog-dynamic/v1`: it serves tools
    /// its daemon manifest doesn't name, such as the tools of the plugins and
    /// MCP servers it connects to. Only the daemon catalog is read.
    fn serves_dynamic_tools(&self, _module: &str) -> Result<bool, crate::transport::WireError> {
        Ok(false)
    }
    /// The row `module`'s own `tool.catalog` answer for the `flow` preset
    /// lists for `op`, when `module` serves dynamic tools (see
    /// `serves_dynamic_tools`) and its daemon manifest doesn't declare `op`.
    /// `Ok(None)` means the provider isn't dynamic, declares `op` itself, or
    /// its answer doesn't list `op`; a failed read is an error. Read only
    /// while validating an install or a dry run.
    fn dynamic_flow_tool(
        &self,
        _module: &str,
        _op: &str,
    ) -> Result<Option<serde_json::Value>, crate::transport::WireError> {
        Ok(None)
    }
    /// Whether calling `module`'s tool `op` can make `module` emit an event,
    /// as the module declares it on the tool in its own `tool.catalog`
    /// answer. `Ok(Some(false))` is the module's promise that no call to the
    /// tool, with any arguments, makes it emit or relay an event. `Ok(None)`
    /// means nothing was declared: the field is absent, the tool is not in
    /// the answer, or the op is not a tool. Callers must treat `None` like
    /// `Some(true)`. `Err` means the answer could not be read or decoded, so
    /// nothing is known and a retry may help.
    ///
    /// Install's loop rule refuses a mutation on a module whose events
    /// trigger the flow, since the call could trigger the flow again; a tool
    /// declaring `Some(false)` is exempt. This can be a live call to the
    /// module, so it is read only for an op that rule would otherwise
    /// refuse, never on dispatch.
    fn emits_events(
        &self,
        _module: &str,
        _op: &str,
    ) -> Result<Option<bool>, crate::transport::WireError> {
        Ok(None)
    }
    /// Whether `agent` names a known agent. `Ok(false)` means the registry
    /// answered without it; a failed registry read must remain an error.
    fn agent_known(&self, agent: &str) -> Result<bool, crate::transport::WireError>;
    /// Look up a live agent by its stored stable ID, not a display-name match.
    fn agent_profile(&self, id: &str) -> Result<Option<AgentProfile>, crate::transport::WireError> {
        Ok(self
            .agent_id(id)?
            .filter(|found| found == id)
            .map(|_| AgentProfile { name: None }))
    }
    /// Resolves an agent's display name or stable id to its stable id.
    /// `Ok(None)` means the registry answered and no agent has that name or
    /// id. A failed registry read must remain an error: it says nothing about
    /// whether the agent exists, so callers must not treat it as unknown.
    fn agent_id(&self, agent: &str) -> Result<Option<String>, crate::transport::WireError>;
    /// Confirm a stable id directly when a live-list read has gone stale.
    fn resolve_agent_identity(
        &self,
        id: &str,
    ) -> Result<crate::identity_watch::AgentIdentity, crate::transport::WireError> {
        use crate::identity_watch::AgentIdentity;
        Ok(if self.agent_id(id)?.as_deref() == Some(id) {
            AgentIdentity::Live
        } else {
            AgentIdentity::Unknown
        })
    }
    /// Resolve related references from one registry read. An answered unknown
    /// reference is `None`; a failed registry read must remain an error.
    fn resolve_agents(
        &self,
        agents: &[&str],
    ) -> Result<Vec<Option<String>>, crate::transport::WireError>;
    /// Share a paginated registry read across name and alias lookups. A local
    /// catalog can return `None` and answer lookups directly.
    fn agent_directory(&self) -> Option<AgentDirectory> {
        None
    }
    /// The workspace registry must be readable before a workspace audience is admitted.
    fn workspace_known(&self, _id: &str) -> Result<bool, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "workspace registry unavailable".into(),
        ))
    }
    /// Project IDs registered under a workspace, not just projects with agents.
    fn workspace_project_ids(&self, _id: &str) -> Result<Vec<String>, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "workspace membership unavailable".into(),
        ))
    }

    /// The display name from the workspace registry, not a caller's label.
    fn workspace_name(&self, _id: &str) -> Result<Option<String>, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "workspace registry unavailable".into(),
        ))
    }
    /// Live placement from Entorhinal. An unplaced or absent agent has no
    /// memberships; a failed read must not be mistaken for that answer.
    fn workspaces_of(&self, _agent_id: &str) -> Result<Vec<String>, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "workspace membership unavailable".into(),
        ))
    }
    /// Live workspace membership through an actual project placement, for
    /// audience-scoped calls that act for the target agent.
    fn project_workspaces_of(
        &self,
        agent_id: &str,
    ) -> Result<Vec<String>, crate::transport::WireError> {
        self.workspaces_of(agent_id)
    }
    /// Absolute paths of the approved folders of every project registered on
    /// this computer, as registered. Callers must still filter them with
    /// `ProjectFolders::from_registered`. A failed or unreadable read is an
    /// error: an empty list means that no project has a folder here.
    fn project_folders(&self) -> Result<Vec<String>, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "project folders unavailable".into(),
        ))
    }
    /// Read the workspace's current live agent IDs within the caller's budget.
    fn workspace_agents(
        &self,
        _workspace: &str,
        _timeout: std::time::Duration,
    ) -> Result<Vec<String>, crate::transport::WireError> {
        Err(crate::transport::WireError::Unreadable(
            "workspace membership unavailable".into(),
        ))
    }
}

/// The declaration a flow call uses for a plugin tool: an op the daemon
/// manifest of a provider serving dynamic tools doesn't declare. Install
/// admits such an op only when the provider's `flow`-preset row marks it
/// read-only, and the provider refuses any call to a tool that isn't, so it
/// is a query here. The shell denylist is checked separately.
pub fn dynamic_read_decl() -> OpDecl {
    OpDecl {
        kind: Some(OpKind::Query),
        cause_echo: false,
        shell_capable: false,
    }
}

/// Whether a provider's `flow`-preset `tool.catalog` row offers the tool to
/// flows as a read: `read_only` is true and `modes` includes `flow`.
pub fn flow_preset_row_is_read(row: &serde_json::Value) -> bool {
    row["read_only"].as_bool() == Some(true)
        && row["modes"]
            .as_array()
            .is_some_and(|modes| modes.iter().any(|mode| mode == "flow"))
}

/// `catalog.lookup_op` for a call a flow makes: an op the daemon manifest
/// doesn't declare, on a provider serving dynamic tools, is a plugin read
/// (see `dynamic_read_decl`). Install has already checked the provider's
/// row for it, and the provider checks the tool again on every call.
pub fn lookup_flow_op(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
) -> Result<Option<OpDecl>, crate::transport::WireError> {
    match catalog.lookup_op(module, op)? {
        Some(decl) => Ok(Some(decl)),
        None if catalog.serves_dynamic_tools(module)? => Ok(Some(dynamic_read_decl())),
        None => Ok(None),
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
struct Entries {
    tool_contracts: BTreeMap<(String, String), serde_json::Value>,
    tool_contract_reads: Vec<(String, String)>,
    /// Providers that declare `tool-catalog-dynamic/v1`.
    dynamic_providers: BTreeSet<String>,
    /// The `flow`-preset rows of tools dynamic providers serve undeclared.
    dynamic_flow_tools: BTreeMap<(String, String), serde_json::Value>,
    flow_capable: BTreeSet<String>,
    flow_call_support: BTreeMap<String, bool>,
    events: BTreeMap<(String, String, u32), EventDecl>,
    ops: BTreeMap<(String, String), OpDecl>,
    op_lookup_failure: Option<crate::transport::WireError>,
    /// Modules that the daemon doesn't list, whatever they would declare.
    missing_modules: BTreeSet<String>,
    module_names: BTreeMap<String, String>,
    /// What each tool declares for `emits_events`, or the error reading it
    /// returns. A tool without an entry declares nothing.
    emits_events: BTreeMap<(String, String), Result<Option<bool>, crate::transport::WireError>>,
    /// Every `emits_events` read, in order, so a test can see which tools
    /// install asked about.
    emits_events_reads: Vec<(String, String)>,
    agents: BTreeMap<String, String>,
    workspaces: BTreeSet<String>,
    workspace_names: BTreeMap<String, String>,
    memberships: BTreeMap<String, String>,
    membership_failure: Option<crate::transport::WireError>,
    /// When set, every agent registry read fails with this error, as when
    /// core's `agent.list` cannot be read.
    agent_registry_failure: Option<crate::transport::WireError>,
    agent_registry_reads: usize,
    /// `None` until a test sets it, which reads as unavailable.
    project_folders: Option<Result<Vec<String>, crate::transport::WireError>>,
    project_folder_reads: usize,
}

/// An in-memory catalog. Cloning shares the same entries, so a test can
/// change a declaration after a flow was approved and watch the runtime
/// react.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Default)]
pub struct MockCatalog {
    entries: Arc<RwLock<Entries>>,
}

#[cfg(any(test, feature = "test-support"))]
impl MockCatalog {
    /// Simulates a catalog read that cannot currently classify operations.
    pub fn fail_op_lookup(&self, error: Option<crate::transport::WireError>) {
        self.write().op_lookup_failure = error;
    }
    /// Takes `module` out of the catalog, as when it isn't installed or is still
    /// starting, or puts it back with everything it declared.
    pub fn set_module_missing(&self, module: &str, missing: bool) {
        let mut entries = self.write();
        if missing {
            entries.missing_modules.insert(module.into());
        } else {
            entries.missing_modules.remove(module);
        }
    }
    /// Sets the product name of `module`.
    pub fn name_module(&self, module: &str, name: &str) {
        self.write().module_names.insert(module.into(), name.into());
    }
    pub fn remove_op(&self, module: &str, op: &str) {
        self.write().ops.remove(&(module.into(), op.into()));
    }
    /// Metadata lookups that would read the provider's tool.catalog on SubcCatalog.
    pub fn tool_contract_reads(&self) -> Vec<(String, String)> {
        self.read().tool_contract_reads.clone()
    }
    pub fn set_tool_contract(&self, module: &str, op: &str, entry: serde_json::Value) {
        self.write()
            .tool_contracts
            .insert((module.into(), op.into()), entry);
    }
    /// Makes `module` a provider serving dynamic tools (it declares
    /// `tool-catalog-dynamic/v1`).
    pub fn set_dynamic_provider(&self, module: &str) {
        self.write().dynamic_providers.insert(module.into());
    }
    /// Lists `row` for `op` in dynamic provider `module`'s `flow`-preset
    /// catalog answer.
    pub fn set_dynamic_flow_tool(&self, module: &str, op: &str, row: serde_json::Value) {
        self.set_dynamic_provider(module);
        self.write()
            .dynamic_flow_tools
            .insert((module.into(), op.into()), row);
    }
    pub fn set_flow_capable(&self, module: &str, capable: bool) {
        self.write()
            .flow_call_support
            .insert(module.into(), capable);
        if capable {
            self.write().flow_capable.insert(module.into());
        } else {
            self.write().flow_capable.remove(module);
        }
    }
    pub fn new() -> Self {
        Self::default()
    }

    /// The catalog the test suites use: the mock host's ops, a GitHub-like
    /// event source with a mutation that does not echo causes, the shell
    /// tools the flow profile must never reach, and a few agents.
    pub fn standard() -> Self {
        let c = Self::new();
        let query = OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        };
        let mutate = OpDecl {
            kind: Some(OpKind::Mutate),
            cause_echo: false,
            shell_capable: false,
        };
        for op in ["echo", "fail", "unlisted"] {
            c.set_op("mock", op, query.clone());
        }
        for op in ["send", "long", "post"] {
            c.set_op("mock", op, mutate.clone());
        }
        c.set_op(
            "mock",
            "unmarked",
            OpDecl {
                kind: None,
                ..query
            },
        );
        c.set_op("plexus", "pr.get", query);
        c.set_op("plexus", "pr.comment", mutate.clone());
        c.set_op(
            "plexus",
            "pr.label",
            OpDecl {
                cause_echo: true,
                ..mutate
            },
        );
        c.set_op(
            "aft",
            "bash",
            OpDecl {
                shell_capable: true,
                ..mutate
            },
        );
        c.set_event(
            "plexus",
            "pull_request_review",
            1,
            EventDecl {
                headers: vec![],
                origin: EventOrigin::External,
                body: EventBody::Inline,
            },
        );
        c.set_event(
            "plexus",
            "pull_request",
            2,
            EventDecl {
                headers: vec![],
                origin: EventOrigin::External,
                body: EventBody::Resolved {
                    resolve_op: "pr.get".into(),
                },
            },
        );
        for agent in ["SYNAPSE", "BASAL", "ALF", "SUBC"] {
            c.add_agent(agent);
        }
        c
    }

    fn read(&self) -> RwLockReadGuard<'_, Entries> {
        // A panic in another test thread must not make the catalog unusable.
        self.entries.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Entries> {
        self.entries.write().unwrap_or_else(|p| p.into_inner())
    }

    pub fn set_op(&self, module: &str, op: &str, decl: OpDecl) {
        self.write()
            .ops
            .insert((module.to_owned(), op.to_owned()), decl);
    }

    /// Sets what `module`'s tool `op` declares for `emits_events`; `None`
    /// leaves the field absent.
    pub fn set_emits_events(&self, module: &str, op: &str, emits_events: Option<bool>) {
        self.write()
            .emits_events
            .insert((module.to_owned(), op.to_owned()), Ok(emits_events));
    }

    /// Makes reading `module`'s tool `op` declaration fail with `failure`,
    /// as when the module's `tool.catalog` answer cannot be read.
    pub fn fail_emits_events(&self, module: &str, op: &str, failure: crate::transport::WireError) {
        self.write()
            .emits_events
            .insert((module.to_owned(), op.to_owned()), Err(failure));
    }

    /// Every `(module, op)` whose `emits_events` was read, in order.
    pub fn emits_events_reads(&self) -> Vec<(String, String)> {
        self.read().emits_events_reads.clone()
    }

    /// Whether anything of `module` was set here, which stands for a module that
    /// the daemon lists with its declarations.
    pub fn lists_module(&self, module: &str) -> bool {
        let entries = self.read();
        entries.ops.keys().any(|(listed, _)| listed == module)
            || entries.events.keys().any(|(listed, ..)| listed == module)
    }

    pub fn set_event(&self, module: &str, name: &str, version: u32, decl: EventDecl) {
        self.write()
            .events
            .insert((module.to_owned(), name.to_owned(), version), decl);
    }

    pub fn add_agent(&self, agent: &str) {
        self.add_named_agent(agent, agent);
    }

    /// Makes every later agent registry read fail with `failure`, or answer
    /// again when `None`.
    pub fn fail_agent_registry(&self, failure: Option<crate::transport::WireError>) {
        self.write().agent_registry_failure = failure;
    }
    /// How often references were resolved, failed reads included. Core answers
    /// each such read with its whole list of agents.
    pub fn agent_registry_reads(&self) -> usize {
        self.read().agent_registry_reads
    }

    pub fn add_workspace(&self, id: &str) {
        self.write().workspaces.insert(id.to_owned());
    }
    pub fn name_workspace(&self, id: &str, name: &str) {
        self.add_workspace(id);
        self.write().workspace_names.insert(id.into(), name.into());
    }
    pub fn place_agent(&self, agent: &str, workspace: &str) {
        self.write()
            .memberships
            .insert(agent.into(), workspace.into());
    }
    pub fn fail_memberships(&self, error: Option<crate::transport::WireError>) {
        self.write().membership_failure = error;
    }

    /// Sets the registered, approved project folders every later read answers.
    pub fn set_project_folders(&self, folders: &[&std::path::Path]) {
        self.write().project_folders = Some(Ok(folders
            .iter()
            .map(|path| path.to_str().expect("test paths are UTF-8").to_owned())
            .collect()));
    }
    /// Makes every later read of the project folders fail with `failure`.
    pub fn fail_project_folders(&self, failure: crate::transport::WireError) {
        self.write().project_folders = Some(Err(failure));
    }
    /// How often the project folders were read, failed reads included.
    pub fn project_folder_reads(&self) -> usize {
        self.read().project_folder_reads
    }

    pub fn add_named_agent(&self, agent_id: &str, name: &str) {
        let mut entries = self.write();
        entries
            .agents
            .insert(agent_id.to_owned(), agent_id.to_owned());
        entries.agents.insert(name.to_owned(), agent_id.to_owned());
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Entries {
    /// What the daemon's catalog answers for a module that it doesn't list.
    fn listed(&self, module: &str, action: &str) -> Result<(), crate::transport::WireError> {
        use crate::flow_refusal::{FlowRefusal, RefusalReason};
        if self.missing_modules.contains(module) {
            return Err(crate::transport::WireError::Typed(FlowRefusal::new(
                RefusalReason::ProviderNotCatalogued,
                module,
                action,
            )));
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Catalog for MockCatalog {
    fn module_display_name(&self, module: &str) -> Option<String> {
        self.read().module_names.get(module).cloned()
    }
    fn project_folders(&self) -> Result<Vec<String>, crate::transport::WireError> {
        let mut entries = self.write();
        entries.project_folder_reads += 1;
        entries.project_folders.clone().unwrap_or_else(|| {
            Err(crate::transport::WireError::Unreadable(
                "the test set no project folders".into(),
            ))
        })
    }
    fn tool_contract(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Option<serde_json::Value>, crate::transport::WireError> {
        let mut entries = self.write();
        entries.tool_contract_reads.push((module.into(), op.into()));
        Ok(entries
            .tool_contracts
            .get(&(module.into(), op.into()))
            .cloned())
    }
    fn serves_dynamic_tools(&self, module: &str) -> Result<bool, crate::transport::WireError> {
        Ok(self.read().dynamic_providers.contains(module))
    }
    fn dynamic_flow_tool(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Option<serde_json::Value>, crate::transport::WireError> {
        let entries = self.read();
        let key = (module.to_owned(), op.to_owned());
        if !entries.dynamic_providers.contains(module) || entries.ops.contains_key(&key) {
            return Ok(None);
        }
        Ok(entries.dynamic_flow_tools.get(&key).cloned())
    }
    fn workspace_name(&self, id: &str) -> Result<Option<String>, crate::transport::WireError> {
        Ok(self.read().workspace_names.get(id).cloned())
    }
    fn workspaces_of(&self, agent_id: &str) -> Result<Vec<String>, crate::transport::WireError> {
        let entries = self.read();
        if let Some(error) = &entries.membership_failure {
            return Err(error.clone());
        }
        Ok(entries
            .memberships
            .get(agent_id)
            .cloned()
            .into_iter()
            .collect())
    }
    fn workspace_known(&self, id: &str) -> Result<bool, crate::transport::WireError> {
        Ok(self.read().workspaces.contains(id))
    }
    fn supports_flow_scopes(&self, module: &str) -> bool {
        self.read().flow_capable.contains(module)
    }
    fn supports_flow_calls(&self, module: &str) -> bool {
        // Non-core test providers serve flows unless a fixture disables them.
        self.read()
            .flow_call_support
            .get(module)
            .copied()
            .unwrap_or(!crate::core_identity::is_core_module(module))
    }
    fn event(&self, module: &str, name: &str, version: u32) -> Option<EventDecl> {
        self.lookup_event(module, name, version).ok().flatten()
    }

    fn lookup_event(
        &self,
        module: &str,
        name: &str,
        version: u32,
    ) -> Result<Option<EventDecl>, crate::transport::WireError> {
        let entries = self.read();
        entries.listed(module, name)?;
        Ok(entries
            .events
            .get(&(module.to_owned(), name.to_owned(), version))
            .cloned())
    }

    fn op(&self, module: &str, op: &str) -> Option<OpDecl> {
        self.lookup_op(module, op).ok().flatten()
    }

    fn lookup_op(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Option<OpDecl>, crate::transport::WireError> {
        let entries = self.read();
        if let Some(error) = &entries.op_lookup_failure {
            return Err(error.clone());
        }
        entries.listed(module, op)?;
        Ok(entries.ops.get(&(module.into(), op.into())).cloned())
    }

    fn emits_events(
        &self,
        module: &str,
        op: &str,
    ) -> Result<Option<bool>, crate::transport::WireError> {
        let key = (module.to_owned(), op.to_owned());
        let mut entries = self.write();
        entries.emits_events_reads.push(key.clone());
        entries.emits_events.get(&key).cloned().unwrap_or(Ok(None))
    }

    fn agent_known(&self, agent: &str) -> Result<bool, crate::transport::WireError> {
        Ok(self.agent_id(agent)?.is_some())
    }

    fn agent_profile(&self, id: &str) -> Result<Option<AgentProfile>, crate::transport::WireError> {
        let entries = self.read();
        if let Some(failure) = &entries.agent_registry_failure {
            return Err(failure.clone());
        }
        Ok(entries
            .agents
            .get(id)
            .filter(|found| found.as_str() == id)
            .map(|_| AgentProfile {
                name: entries
                    .agents
                    .iter()
                    .filter(|(name, stable)| name.as_str() != id && stable.as_str() == id)
                    .map(|(name, _)| name)
                    .min()
                    .cloned(),
            }))
    }

    fn agent_id(&self, agent: &str) -> Result<Option<String>, crate::transport::WireError> {
        let entries = self.read();
        if let Some(failure) = &entries.agent_registry_failure {
            return Err(failure.clone());
        }
        Ok(entries.agents.get(agent).cloned())
    }
    fn resolve_agents(
        &self,
        agents: &[&str],
    ) -> Result<Vec<Option<String>>, crate::transport::WireError> {
        let mut entries = self.write();
        entries.agent_registry_reads += 1;
        if let Some(failure) = &entries.agent_registry_failure {
            return Err(failure.clone());
        }
        Ok(agents
            .iter()
            .map(|agent| entries.agents.get(*agent).cloned())
            .collect())
    }
}
