//! prefrontal authorizes run scopes. The invoking tool route's daemon stamp
//! records the verified principal, scope owner, reference, epoch and agent_id.
//! Basal sends that agent and scope identity with a fixed expiry to core over its
//! own route stamped reserved:basal, the daemon-verified basal module principal.
//! The confined worker never makes these authority-bearing control requests.
//!
//! A worker (a session working for a head, such as a mason) has no agent_id on
//! its scope. Basal opens its run with the worker's own scope as
//! `invoking_scope` and no `agent_id` member at all; core derives who the run
//! works for from that scope. The result is a *worker run*: its scope names the
//! head in `on_behalf_of_agent`, for attribution only, never as authority.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cortexkit_role_llm_runner::tool_routes::ToolRoutes;
use cortexkit_role_tool_provider::catalog::{
    CatalogAnswer, CatalogTool, check_modes, serves_call_mode,
};
use cortexkit_role_tool_provider::result::ResultFormat;
use cortexkit_role_tool_provider::{CALL_MODES_CAPABILITY, CallMode, PLUGIN_NAMESPACE};

#[cfg(test)]
use crate::subc_catalog::CORE;
use crate::subc_catalog::read_tool_catalog_on_run;
use crate::transport::{Transport, WireError};

pub const WALL_MS: i64 = 30 * 60 * 1_000;
pub const PERSON_WAIT_MS: i64 = 10 * 60 * 1_000;
pub const SCOPE_LIFETIME_MS: i64 = WALL_MS + PERSON_WAIT_MS + 60 * 1_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    #[serde(rename = "ref")]
    pub reference: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Open {
    /// The head that asked for the run. `None` for a worker run, and then the
    /// member is left out of the request entirely: core refuses an explicit
    /// `null`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub invoking_scope: Scope,
    pub run_id: String,
    pub expires_at_ms: i64,
    /// The provider key of the `codemode` call that started the program, so
    /// prefrontal can resolve user-message tags relative to that call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outer_call_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogEntry {
    pub tool: String,
    pub module: String,
    pub op: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedProvider {
    pub module: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Opened {
    pub scope: Scope,
    pub expires_at_ms: i64,
    pub catalog: Vec<CatalogEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omitted_providers: Vec<OmittedProvider>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "decode_tool_routes"
    )]
    pub tool_routes: BTreeMap<String, ToolRoutes>,
}

fn decode_tool_routes<'de, D: Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<String, ToolRoutes>, D::Error> {
    let routes = BTreeMap::<String, Value>::deserialize(decoder)
        .map_err(|error| serde::de::Error::custom(format!("tool_routes: {error}")))?;
    routes
        .into_iter()
        .map(|(module, value)| {
            let invalid =
                || serde::de::Error::custom(format!("invalid tool_routes for {module:?}"));
            let routes: ToolRoutes = serde_json::from_value(value).map_err(|_| invalid())?;
            if !routes.valid() {
                return Err(invalid());
            }
            Ok((module, routes))
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Close {
    pub run_id: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Closed {
    pub closed: bool,
    pub already_closed: bool,
}

/// The optional member of an open reply with the tool lists of its catalog's
/// modules.
const TOOL_CATALOGS: &str = "tool_catalogs";

/// The `tool.catalog` answers that core sent along with an open reply, still
/// undecoded. They save Basal its own reads and nothing depends on them: a
/// module that is missing here, or whose entry is not usable, is read as if
/// core had sent nothing.
///
/// They are kept apart from `Opened`, which is stored with every run, because
/// they are far larger than the rest of the reply.
#[derive(Debug, Default)]
pub struct ToolCatalogs(BTreeMap<String, Value>);

impl ToolCatalogs {
    fn take_from(reply: &mut Value) -> Self {
        let member = reply
            .as_object_mut()
            .and_then(|reply| reply.remove(TOOL_CATALOGS));
        match member {
            Some(Value::Object(modules)) => Self(modules.into_iter().collect()),
            _ => Self::default(),
        }
    }

    /// `module`'s answer, if it says everything that Basal's own read for a
    /// run with `preset` would.
    fn take_answer(&mut self, module: &str, preset: Option<&str>) -> Option<IndexedAnswer> {
        let mut entry = self.0.remove(module)?;
        let entry = entry.as_object_mut()?;
        let answer: CatalogAnswer = serde_json::from_value(entry.remove("answer")?).ok()?;
        let serves_preset = match entry.get("preset") {
            // Core names the preset it asked with only if the module serves it.
            // The answer to such a request never lists presets. A preset other
            // than the run's says nothing about the run's.
            Some(asked) => {
                if preset.is_none() || asked.as_str() != preset {
                    return None;
                }
                true
            }
            // Without `preset`, core asked for none. Such an answer leaves out
            // `presets` exactly when the module serves none, so a missing list
            // is a complete answer and needs no read.
            None => preset.is_some_and(|preset| provider_serves_preset(&answer, preset)),
        };
        // Basal's own read would go on to the preset's list here.
        if answer.tools.is_empty() && serves_preset {
            return None;
        }
        // A provider may name the result format that the asking route
        // negotiated. Another format than Basal's means that core asked
        // without Basal's capabilities, so the calls will be answered
        // differently from what this list says.
        if answer
            .tools
            .iter()
            .any(|tool| matches!(tool.result_format, Some(ResultFormat::Unknown(_))))
        {
            return None;
        }
        let answer = IndexedAnswer::new(answer, serves_preset);
        answer.invalid.is_none().then_some(answer)
    }
}

/// A tool of the session that core left out of the program, for example because
/// a plugin wants a person to approve its calls. A program that calls it gets
/// this code and message.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct OmittedTool {
    pub tool: String,
    pub module: String,
    pub code: String,
    pub message: String,
}

/// The optional member of an open reply with those tools.
const OMITTED_TOOLS: &str = "omitted_tools";

/// The optional member of an open reply with the plugins that check the
/// session's tool calls.
const STEP_HOOKS: &str = "step_hooks";

/// What an open reply has only for the start that asked for it. It is kept
/// apart from `Opened`, which is stored with every run.
///
/// It has no `Debug`: the parameters in `step_hooks` belong to the plan and the
/// plugin, can hold secrets, and must never reach the store or a log.
#[derive(Default)]
pub struct ForThisStart {
    pub tool_catalogs: ToolCatalogs,
    pub omitted_tools: Vec<OmittedTool>,
    /// Whom to ask about the program's tool calls, still undecoded. Absent when
    /// the session has no such plugin.
    pub step_hooks: Option<Value>,
}

pub fn open(transport: &dyn Transport, request: &Open) -> Result<Opened, WireError> {
    open_for_start(transport, request).map(|(opened, _)| opened)
}

/// `open`, with what core sent along for this start alone.
pub fn open_for_start(
    transport: &dyn Transport,
    request: &Open,
) -> Result<(Opened, ForThisStart), WireError> {
    let mut reply: Value = call(transport, "codemode.run_scope.open", request)?;
    let tool_catalogs = ToolCatalogs::take_from(&mut reply);
    let mut take = |member| reply.as_object_mut().and_then(|reply| reply.remove(member));
    let step_hooks = take(STEP_HOOKS);
    let omitted_tools = take(OMITTED_TOOLS)
        .map_or(Ok(Vec::new()), serde_json::from_value)
        .map_err(|e| WireError::Unreadable(format!("{OMITTED_TOOLS}: {e}")))?;
    let for_this_start = ForThisStart {
        tool_catalogs,
        omitted_tools,
        step_hooks,
    };
    let opened: Opened =
        serde_json::from_value(reply).map_err(|e| WireError::Unreadable(e.to_string()))?;
    if !opened.tool_routes.is_empty() {
        if request.agent_id.is_none() {
            return Err(WireError::Unreadable(
                "tool_routes are not allowed on worker runs".into(),
            ));
        }
        for module in opened.tool_routes.keys() {
            if !opened.catalog.iter().any(|entry| &entry.module == module) {
                return Err(WireError::Unreadable(format!(
                    "tool_routes names provider {module:?} outside the run catalog"
                )));
            }
        }
    }
    Ok((opened, for_this_start))
}

pub fn close(transport: &dyn Transport, request: &Close) -> Result<Closed, WireError> {
    call(transport, "codemode.run_scope.close", request)
}

fn call<T: Serialize, R: for<'de> Deserialize<'de>>(
    transport: &dyn Transport,
    op: &str,
    request: &T,
) -> Result<R, WireError> {
    let params = serde_json::to_value(request).map_err(|e| WireError::NeverSent(e.to_string()))?;
    let value: Value = transport.management(crate::core_identity::CORE_MODULE, op, params)?;
    serde_json::from_value(value).map_err(|e| WireError::Unreadable(e.to_string()))
}

/// The legacy module capability: every tool of a provider declaring it may be
/// called from a codemode run, without reading its tool catalog. It stays
/// honoured until the providers still declaring it have moved to
/// `call-modes/v1`.
pub const LEGACY_RUN_SCOPES_CAPABILITY: &str = "agent-run-scopes/v1";

/// The module capability of a provider whose tool list changes at run time,
/// such as one serving the tools of an MCP server it connects to. Codemode
/// programs may call a tool such a provider lists in its own `tool.catalog`
/// answer with a `plugin:` capability tag, even though its daemon manifest
/// doesn't name the tool; the tool's input schema then comes from that
/// answer. Classic (non-program) calls still need a manifest declaration.
pub const TOOL_CATALOG_DYNAMIC_CAPABILITY: &str = "tool-catalog-dynamic/v1";

/// Whether `tool`, from a provider's `tool.catalog` answer, carries a
/// `plugin:` capability tag: it comes from a plugin the provider loaded, not
/// from the provider's own fixed tool set.
fn is_plugin_tool(tool: &CatalogTool) -> bool {
    tool.capabilities.iter().any(|tag| {
        tag.strip_prefix(PLUGIN_NAMESPACE)
            .is_some_and(|rest| rest.starts_with(':'))
    })
}

/// The harness label on the routes basal binds to read a provider's
/// `role.describe` and `tool.catalog` at codemode admission. AFT accepts only
/// host harness names in a bind (`opencode`, `pi`, `runner`, `mcp:<client>`,
/// `fed:<fingerprint>`) and refuses basal's own generic `basal` label;
/// `runner` is AFT's label for headless executors. The harness is bind
/// configuration only: the daemon still stamps the route as basal's, under
/// the run's scope.
pub const CATALOG_READ_HARNESS: &str = "runner";

/// The bind identity for a codemode run's admission-time catalog reads: the
/// `runner` harness and a session naming the run. Project attribution comes
/// from the admitted run scope, not the bind identity.
pub fn catalog_read_identity(run_id: &str) -> subc_protocol::BindIdentity {
    subc_protocol::BindIdentity::new(CATALOG_READ_HARNESS, format!("basal:codemode:{run_id}"))
}

/// The scope and bind identity a codemode run's admission-time catalog reads
/// use: the run's own scope, which core has registered before admission reads
/// catalogs, and `catalog_read_identity`.
pub struct CatalogRead<'a> {
    pub scope: &'a subc_protocol::scope::ScopeSelector,
    pub identity: &'a subc_protocol::BindIdentity,
}

/// Whether a failed catalog read may succeed if the run is retried: the
/// connection was lost, the reply timed out, or the provider or daemon
/// refused with a code the tool-provider role marks transient (such as
/// `scope_not_synced` or `module_reloading`). A permanent refusal, such as
/// `principal_denied`, or an answer basal can't read fails the same way again.
///
/// `run_parent_unavailable` also counts as recoverable: a provider such as
/// cerebellum refuses a run's bind until the head has a live route to it, and
/// that changes as soon as the head calls the provider.
pub fn catalog_read_may_recover(error: &WireError) -> bool {
    match error {
        WireError::TimedOut(_) | WireError::Unknown(_) => true,
        WireError::Typed(refusal) => matches!(
            refusal.reason,
            crate::flow_refusal::RefusalReason::ScopeNotSynced
                | crate::flow_refusal::RefusalReason::ScopeChanged
        ),
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. } => {
            code == "run_parent_unavailable"
                || cortexkit_role_tool_provider::errors::is_transient(code)
        }
        _ => false,
    }
}

/// Why basal left one catalog entry out of a codemode run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    /// The provider declares neither `agent-run-scopes/v1` nor `call-modes/v1`.
    NotOptedIn,
    /// The provider's own `tool.catalog` does not list `codemode` in the
    /// tool's `modes` (absent `modes` means classic only), or does not list
    /// the tool at all.
    ModeNotServed,
    /// The provider's `role.describe` or `tool.catalog` could not be read.
    CatalogUnreadable,
    /// The provider's `tool.catalog` answer has a `modes` list that fails
    /// `check_modes` (empty, duplicate or unknown mode), or lists the tool
    /// twice.
    InvalidAnswer,
    /// The daemon catalog has no such provider, or the provider's daemon
    /// manifest declares no tool with this name, so basal has no schema it
    /// trusts for the entry. For a provider declaring
    /// `tool-catalog-dynamic/v1`, also an undeclared name its own
    /// `tool.catalog` answer doesn't list as a plugin tool.
    NotDeclared,
    /// The daemon refused to bind the provider on the run's scope with
    /// `target_agent_run_unsupported`: for a worker run, the provider does not
    /// declare `worker-runs/v1`. The gap keeps the refusal so each call to one
    /// of the provider's tools rejects with that code and message.
    RunUnsupported,
}

/// The code the daemon refuses a run-scope bind with when the target provider
/// does not accept that kind of run (for a worker run: it does not declare
/// `worker-runs/v1`).
pub const TARGET_AGENT_RUN_UNSUPPORTED: &str =
    subc_protocol::error_codes::TARGET_AGENT_RUN_UNSUPPORTED;

/// A refusal the program sees exactly as it was sent, with its code and
/// message, when it calls a tool of the provider that was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRefusal {
    pub code: String,
    pub message: String,
}

impl RefusalReason {
    /// The reason code a dropped tool reports.
    pub fn code(self) -> &'static str {
        match self {
            Self::NotOptedIn => "provider_not_opted_in",
            Self::ModeNotServed => "call_mode_unsupported",
            Self::CatalogUnreadable => "catalog_unreadable",
            Self::InvalidAnswer => "invalid_answer",
            Self::NotDeclared => "tool_not_declared",
            Self::RunUnsupported => TARGET_AGENT_RUN_UNSUPPORTED,
        }
    }

    /// Whether the reason is about the provider's whole answer rather than
    /// one tool. Such a provider has every one of its entries dropped, since
    /// no result format can be trusted from an answer basal could not read
    /// or that is invalid.
    fn whole_provider(self) -> bool {
        matches!(
            self,
            Self::CatalogUnreadable | Self::InvalidAnswer | Self::RunUnsupported
        )
    }
}

/// Catalog entries basal dropped from a codemode run, all from one provider
/// and for one reason. The run still starts with the other entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogGap {
    pub reason: RefusalReason,
    pub module: String,
    /// The run's names for the dropped tools, in catalog order.
    pub tools: Vec<String>,
    /// Plain-language detail, such as the read error or the failing check.
    pub problem: String,
    /// Bounded provider detail for an unreadable catalog, when supplied.
    pub detail: Option<Value>,
    /// For `RunUnsupported`, the refusal as the daemon sent it, which a call
    /// to any of `tools` rejects with. `None` for every other reason.
    pub refusal: Option<ProviderRefusal>,
}

impl CatalogGap {
    pub fn message(&self) -> String {
        format!(
            "codemode can't use {} from provider {}: {}",
            self.tools.join(", "),
            self.module,
            self.problem
        )
    }
}

/// The tools a codemode run may call, and the entries left out of it.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedCatalog {
    /// The usable entries, each `{name, module, op, input_schema,
    /// result_format?}`, in the order core sent them.
    pub catalog: Value,
    pub gaps: Vec<CatalogGap>,
    /// Valid removal notices from the providers read on this run's scope.
    pub removed: Vec<cortexkit_role_tool_provider::catalog::RemovedTool>,
    /// The providers with usable entries whose preset-less catalog answer
    /// lists the run's preset in `presets` (see `provider_serves_preset`).
    /// Only tool calls to these providers carry the run's preset.
    pub preset_modules: BTreeSet<String>,
    /// Choices for tools marked `remote: true`, separate from the durable catalog view.
    pub tool_routes: BTreeMap<String, Arc<ToolRoutes>>,
    /// What plugins may do to the results of a tool, for the tools that don't
    /// allow everything (`result_ops` in the tool's own list).
    pub result_ops: BTreeMap<String, Vec<String>>,
    /// The provider whose tool list took longest to read, if one was read.
    pub slowest_read: Option<(String, Duration)>,
}

/// Whether the provider that gave `answer` serves `preset`: its preset-less
/// catalog answer lists that preset in `presets`. Only an answer to a
/// preset-less read can contain this list.
///
/// A provider that lists no presets, or lists other presets, gets no preset
/// on its tool calls: the call then runs the provider's default variant,
/// since an absent `preset` means exactly that (tool-provider contract §4.1),
/// and a provider must serve every preset it lists (contract §4.3).
pub fn provider_serves_preset(answer: &CatalogAnswer, preset: &str) -> bool {
    answer.lists_preset(preset)
}

/// Provider metadata indexed and checked once for the whole admission.
#[derive(Debug)]
struct IndexedAnswer {
    answer: CatalogAnswer,
    serves_preset: bool,
    tools: BTreeMap<String, usize>,
    invalid: Option<String>,
}

/// Each module's indexed answer, or why it could not be read.
type Answers = BTreeMap<String, Result<IndexedAnswer, WireError>>;

#[cfg(test)]
thread_local! {
    static MODE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl IndexedAnswer {
    fn new(answer: CatalogAnswer, serves_preset: bool) -> Self {
        let mut tools = BTreeMap::new();
        let mut invalid = None;
        for (index, tool) in answer.tools.iter().enumerate() {
            #[cfg(test)]
            MODE_VISITS.with(|visits| visits.set(visits.get() + 1));
            if let Err(problem) = check_modes(tool) {
                invalid.get_or_insert_with(|| {
                    format!("its tool.catalog answer is invalid: {problem}")
                });
            }
            if tools.insert(tool.name.clone(), index).is_some() {
                invalid.get_or_insert_with(|| {
                    format!("its tool.catalog lists {} more than once", tool.name)
                });
            }
        }
        Self {
            answer,
            serves_preset,
            tools,
            invalid,
        }
    }
}

/// Whether the provider serves `entry` in codemode, as it declares it. A
/// provider declaring the legacy capability serves every tool. A provider
/// declaring `call-modes/v1` serves the tools whose `modes`, in its own
/// `tool.catalog` answer, include `codemode`. `answers` holds the
/// indexed answer of every module from `modules_to_read`, so catalog lookup
/// and validation happen once per provider.
///
/// `dynamic` marks an entry its provider's daemon manifest doesn't declare,
/// from a provider declaring `tool-catalog-dynamic/v1`. Such an entry is
/// served only if the answer lists it with a `plugin:` capability tag and
/// with `codemode` in its `modes`, even from a provider declaring the legacy
/// capability.
fn codemode_served<'a>(
    module: &crate::catalog_snapshot::Module,
    entry: &CatalogEntry,
    dynamic: bool,
    answers: &'a Answers,
) -> Result<&'a CatalogTool, (RefusalReason, String)> {
    let legacy = module.provides(LEGACY_RUN_SCOPES_CAPABILITY);
    if !opted_in(module) {
        return Err((
            RefusalReason::NotOptedIn,
            format!(
                "it declares neither {CALL_MODES_CAPABILITY} nor {LEGACY_RUN_SCOPES_CAPABILITY}"
            ),
        ));
    }
    let answer = answers[&entry.module].as_ref().map_err(|error| {
        if run_refusal(error).is_some() {
            return (
                RefusalReason::RunUnsupported,
                format!("it does not accept this run: {error}"),
            );
        }
        let hint = if catalog_read_may_recover(error) {
            "; retrying the run may succeed"
        } else {
            ""
        };
        let reason = match error {
            WireError::RefusedDetails { detail, .. } => detail
                .get("reason")
                .and_then(Value::as_str)
                .filter(|reason| reason.len() <= 128 && !reason.chars().any(char::is_control))
                .map(|reason| format!(" (reason: {reason})"))
                .unwrap_or_default(),
            _ => String::new(),
        };
        (
            RefusalReason::CatalogUnreadable,
            format!("its tool.catalog could not be read for this run: {error}{hint}{reason}"),
        )
    })?;
    if let Some(problem) = &answer.invalid {
        return Err((RefusalReason::InvalidAnswer, problem.clone()));
    }
    let listed = answer
        .tools
        .get(&entry.op)
        .map(|index| &answer.answer.tools[*index]);
    if dynamic && !listed.is_some_and(is_plugin_tool) {
        return Err((
            RefusalReason::NotDeclared,
            format!("its tool.catalog lists no plugin tool named {}", entry.op),
        ));
    }
    let Some(tool) = listed else {
        return Err((
            RefusalReason::ModeNotServed,
            format!("its tool.catalog does not list {}", entry.op),
        ));
    };
    if (dynamic || !legacy) && !serves_call_mode(tool, &CallMode::Codemode) {
        return Err((
            RefusalReason::ModeNotServed,
            format!("the modes of {} do not include codemode", entry.op),
        ));
    }
    Ok(tool)
}

/// Whether the provider serves codemode programs at all.
fn opted_in(module: &crate::catalog_snapshot::Module) -> bool {
    module.provides(LEGACY_RUN_SCOPES_CAPABILITY) || module.provides(CALL_MODES_CAPABILITY)
}

fn recursive(entry: &CatalogEntry) -> bool {
    entry.tool == "codemode" || (entry.module == "basal" && entry.op == "codemode")
}

/// The providers whose own `tool.catalog` decides about some entry, in entry
/// order. The list ends at an entry that fails the whole catalog, because
/// `catalog_from_snapshot` goes no further than that entry either.
fn modules_to_read<'a>(
    daemon: &crate::catalog_snapshot::CatalogSnapshot,
    entries: &'a [CatalogEntry],
) -> Vec<&'a str> {
    let mut modules: Vec<&str> = Vec::new();
    for entry in entries {
        if recursive(entry) {
            break;
        }
        let Some(module) = daemon.module(&entry.module) else {
            continue;
        };
        let Ok(schema) = module.tool_schema(&entry.op) else {
            break;
        };
        if (schema.is_some() || module.provides(TOOL_CATALOG_DYNAMIC_CAPABILITY))
            && opted_in(module)
            && !modules.contains(&entry.module.as_str())
        {
            modules.push(&entry.module);
        }
    }
    modules
}

/// The `tool.catalog` answers of `modules`: those `given` with the open reply,
/// and the others read at the same time, each on a thread of its own, so a slow
/// provider delays the program's start only by its own time. Every read keeps
/// its own request limits and its own failure. Also names the slowest read.
fn read_answers(
    transport: &dyn Transport,
    read: &CatalogRead<'_>,
    modules: &[&str],
    preset: Option<&str>,
    mut given: ToolCatalogs,
) -> (Answers, Option<(String, Duration)>) {
    let mut known = BTreeMap::new();
    let mut modules = modules.to_vec();
    modules.retain(|module| match given.take_answer(module, preset) {
        Some(answer) => {
            known.insert((*module).to_owned(), Ok(answer));
            false
        }
        None => true,
    });
    let read_one = |module: &str| {
        let asked_at = Instant::now();
        let answer = read_tool_catalog_on_run(transport, read.scope, read.identity, module, preset);
        (answer, asked_at.elapsed())
    };
    let answers: Vec<_> = std::thread::scope(|threads| {
        let started: Vec<_> = modules
            .iter()
            .map(|module| {
                std::thread::Builder::new()
                    .name("codemode:tool-list".into())
                    .spawn_scoped(threads, move || read_one(module))
            })
            .collect();
        started
            .into_iter()
            .zip(&modules)
            .map(|(thread, module)| match thread {
                Ok(thread) => thread
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                // The system has no thread left; the read itself can still work.
                Err(_) => read_one(module),
            })
            .collect()
    });
    let slowest = modules
        .iter()
        .zip(&answers)
        .max_by_key(|(_, (_, took))| *took)
        .map(|(module, (_, took))| ((*module).to_owned(), *took));
    known.extend(modules.iter().zip(answers).map(|(module, (answer, _))| {
        let answer =
            answer.map(|(answer, serves_preset)| IndexedAnswer::new(answer, serves_preset));
        ((*module).to_owned(), answer)
    }));
    (known, slowest)
}

/// The daemon's `target_agent_run_unsupported` refusal of a run-scope bind, if
/// `error` is one.
fn run_refusal(error: &WireError) -> Option<ProviderRefusal> {
    match error {
        WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. }
            if code == TARGET_AGENT_RUN_UNSUPPORTED =>
        {
            Some(ProviderRefusal {
                code: code.clone(),
                message: message.clone(),
            })
        }
        _ => None,
    }
}

/// Record `entry` as dropped, joining an existing gap with the same provider,
/// reason and problem.
fn add_gap(
    gaps: &mut Vec<CatalogGap>,
    entry: &CatalogEntry,
    reason: RefusalReason,
    problem: String,
) {
    match gaps
        .iter_mut()
        .find(|gap| gap.module == entry.module && gap.reason == reason && gap.problem == problem)
    {
        Some(gap) => gap.tools.push(entry.tool.clone()),
        None => gaps.push(CatalogGap {
            reason,
            module: entry.module.clone(),
            tools: vec![entry.tool.clone()],
            problem,
            detail: None,
            refusal: None,
        }),
    }
}

/// Resolve only tools declared by the daemon, not schemas carried by core or
/// script input. Basal inserts its own model tools separately.
///
/// An entry naming codemode itself, or a tool the daemon declares twice, fails
/// the whole catalog. An entry whose provider or tool the daemon catalog
/// doesn't declare is dropped and named in a gap. The one exception is a
/// plugin tool of a provider declaring `tool-catalog-dynamic/v1`: an
/// undeclared name that provider's own `tool.catalog` answer for this run
/// lists with a `plugin:` tag and the `codemode` mode is kept, with the input
/// schema from that answer.
///
/// An entry its provider does not serve in codemode (see `codemode_served`)
/// is dropped and named in a gap; the run still gets the other entries. When
/// a provider's `role.describe` or `tool.catalog` can't be read, or its answer
/// is invalid, every entry from that provider is dropped: basal never guesses
/// a result format. Every provider catalog is read, including legacy
/// providers whose capability admits codemode without per-tool mode opt-in.
///
/// The reads go over the run's own scope and bind with the identity in `read`
/// (see `CatalogRead`). Each module is read once and all of them at the same
/// time, with requests bounded by the transport timeout. The result depends
/// only on the order of `entries`, never on which provider answers first.
/// Callers must not hold a store lock across this function.
///
/// `preset` is core's preset for the run, when it chose one. Basal reads that
/// preset's catalog only if the first answer is empty and lists it. A provider
/// with usable entries goes in `preset_modules` if its first answer lists the
/// preset, regardless of which catalog supplied the entries.
pub fn catalog(
    transport: &dyn Transport,
    read: &CatalogRead<'_>,
    daemon: &Value,
    entries: &[CatalogEntry],
    preset: Option<&str>,
) -> Result<ResolvedCatalog, WireError> {
    let snapshot = crate::catalog_snapshot::CatalogSnapshot::from_value(daemon.clone())?;
    catalog_from_snapshot(
        transport,
        read,
        &snapshot,
        entries,
        preset,
        &BTreeMap::new(),
        ToolCatalogs::default(),
    )
}

/// Assemble the run catalog from the request's already decoded daemon list.
/// `given` holds the answers that came with the open reply. The result is the
/// same as without them; they only save reads.
pub fn catalog_from_snapshot(
    transport: &dyn Transport,
    read: &CatalogRead<'_>,
    daemon: &crate::catalog_snapshot::CatalogSnapshot,
    entries: &[CatalogEntry],
    preset: Option<&str>,
    provider_routes: &BTreeMap<String, ToolRoutes>,
    given: ToolCatalogs,
) -> Result<ResolvedCatalog, WireError> {
    let (answers, slowest_read) = read_answers(
        transport,
        read,
        &modules_to_read(daemon, entries),
        preset,
        given,
    );
    let mut shared_routes = BTreeMap::new();
    let mut result_ops = BTreeMap::new();
    // Each usable entry with its provider, so a provider that fails on a later
    // entry can still have its earlier entries removed.
    let mut usable = Vec::new();
    let mut gaps: Vec<CatalogGap> = Vec::new();
    // Providers whose whole answer is unusable, in the order first seen.
    let mut failed: Vec<(&str, RefusalReason, String)> = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        if recursive(entry) {
            return Err(WireError::Unreadable(
                "recursive codemode catalog entry".into(),
            ));
        }
        // An entry the daemon doesn't declare is dropped with a gap, never
        // run with a schema core carried: one undeclared entry must not stop
        // the program from using every other tool.
        let Some(module) = daemon.module(&entry.module) else {
            add_gap(
                &mut gaps,
                entry,
                RefusalReason::NotDeclared,
                "the daemon catalog has no such provider".into(),
            );
            continue;
        };
        let static_schema = module.tool_schema(&entry.op)?;
        // A provider declaring tool-catalog-dynamic/v1 may serve tools its
        // manifest doesn't name; whether it does is settled by its own
        // tool.catalog answer below. A name the manifest declares always
        // takes the static path.
        let dynamic = static_schema.is_none() && module.provides(TOOL_CATALOG_DYNAMIC_CAPABILITY);
        if static_schema.is_none() && !dynamic {
            add_gap(
                &mut gaps,
                entry,
                RefusalReason::NotDeclared,
                // Tool-independent, so every undeclared tool from one provider
                // shares one gap and one warning line.
                "its daemon manifest doesn't declare them".into(),
            );
            continue;
        }
        if failed.iter().any(|(module, ..)| *module == entry.module) {
            continue;
        }
        match codemode_served(module, entry, dynamic, &answers) {
            Ok(tool) => {
                // A plugin tool has no manifest schema; the provider's own
                // answer, read for this run, is the only declaration of it.
                let schema = static_schema.unwrap_or(&tool.input_schema);
                let mut resolved = serde_json::json!({"name":entry.tool,"module":entry.module,"op":entry.op,"input_schema":schema});
                if let Some(format) = &tool.result_format {
                    resolved["result_format"] = serde_json::to_value(format).unwrap();
                }
                if !tool.capabilities.is_empty() {
                    resolved["capabilities"] = serde_json::to_value(&tool.capabilities).unwrap();
                }
                let routes = if let Some(routes) = provider_routes
                    .get(&entry.module)
                    .filter(|routes| routes.offered(tool))
                {
                    // Codemode validates against the schema resolved above.
                    // Neither it nor the provider's schema may use the
                    // routing argument.
                    if routes.check_schema(&tool.input_schema, index).is_err()
                        || routes.check_schema(schema, index).is_err()
                    {
                        return Err(WireError::Unreadable(format!(
                            "tool_routes argument '{}' clashes with the input schema of {}:{}",
                            routes.argument, entry.module, entry.op
                        )));
                    }
                    Some(Arc::clone(
                        shared_routes
                            .entry(&entry.module)
                            .or_insert_with(|| Arc::new(routes.clone())),
                    ))
                } else {
                    None
                };
                if let Some(ops) = &tool.result_ops {
                    result_ops.insert(entry.tool.clone(), ops.clone());
                }
                usable.push((entry.module.as_str(), resolved, routes));
            }
            Err((reason, problem)) if reason.whole_provider() => {
                failed.push((&entry.module, reason, problem));
            }
            Err((reason, problem)) => add_gap(&mut gaps, entry, reason, problem),
        }
    }
    // A failed provider's gap names all of its entries and replaces any
    // per-tool gap recorded for it before the failure was seen.
    let is_failed = |module: &str| failed.iter().any(|(failed, ..)| *failed == module);
    usable.retain(|(module, ..)| !is_failed(module));
    gaps.retain(|gap| !is_failed(&gap.module));
    let preset_modules = answers
        .iter()
        .filter(|(module, answer)| {
            !is_failed(module)
                && usable.iter().any(|(usable, ..)| *usable == module.as_str())
                && answer.as_ref().is_ok_and(|answer| answer.serves_preset)
        })
        .map(|(module, _)| module.clone())
        .collect();
    for (module, reason, problem) in &failed {
        let detail = answers
            .get(*module)
            .and_then(|answer| answer.as_ref().err())
            .and_then(|error| match error {
                WireError::RefusedDetails { detail, .. }
                    if *reason == RefusalReason::CatalogUnreadable && detail.is_object() =>
                {
                    crate::tool_reply::bounded_detail(detail, 1024)
                }
                _ => None,
            });
        let refusal = answers
            .get(*module)
            .and_then(|answer| answer.as_ref().err())
            .and_then(run_refusal)
            .filter(|_| *reason == RefusalReason::RunUnsupported);
        gaps.push(CatalogGap {
            reason: *reason,
            module: (*module).to_owned(),
            tools: entries
                .iter()
                .filter(|entry| entry.module == *module)
                .map(|entry| entry.tool.clone())
                .collect(),
            problem: problem.clone(),
            detail,
            refusal,
        });
    }
    let tool_routes = usable
        .iter()
        .filter_map(|(_, tool, routes)| {
            Some((tool["name"].as_str()?.to_owned(), routes.as_ref()?.clone()))
        })
        .collect();
    let removed = answers
        .iter()
        .filter(|(module, _)| !is_failed(module))
        .filter_map(|(_, answer)| answer.as_ref().ok())
        .flat_map(|answer| answer.answer.read_removed().cloned())
        .collect();
    Ok(ResolvedCatalog {
        catalog: Value::Array(usable.into_iter().map(|(_, tool, _)| tool).collect()),
        gaps,
        removed,
        preset_modules,
        tool_routes,
        result_ops,
        slowest_read,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_run_scope_wire_shapes() {
        let request = Open {
            agent_id: Some("agent-1".into()),
            invoking_scope: Scope {
                reference: "agent:1".into(),
                epoch: 7,
            },
            run_id: "run-1".into(),
            expires_at_ms: 2_460_123,
            outer_call_key: Some("codemode-call-1".into()),
        };
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"agent_id":"agent-1","invoking_scope":{"ref":"agent:1","epoch":7},"run_id":"run-1","expires_at_ms":2_460_123,"outer_call_key":"codemode-call-1"})
        );
        let reply = json!({"scope":{"ref":"run:1","epoch":9},"expires_at_ms":2_460_123,"catalog":[{"tool":"read","module":"aft","op":"read"}]});
        assert_eq!(
            serde_json::to_value(serde_json::from_value::<Opened>(reply.clone()).unwrap()).unwrap(),
            reply
        );
        assert_eq!(
            serde_json::to_value(Close {
                run_id: "run-1".into(),
                epoch: 9
            })
            .unwrap(),
            json!({"run_id":"run-1","epoch":9})
        );
        let reply = json!({"closed":false,"already_closed":true});
        assert_eq!(
            serde_json::to_value(serde_json::from_value::<Closed>(reply.clone()).unwrap()).unwrap(),
            reply
        );
    }

    #[test]
    fn remote_tools_open_reply_vectors_match_prefrontal_bytes() {
        use sha2::{Digest, Sha256};
        const SUMS: &[u8] = include_bytes!("../test-vectors/codemode-run-scope-v1/SHA256SUMS");
        const FIXTURES: [(&str, &[u8]); 2] = [
            (
                "open-reply.json",
                include_bytes!("../test-vectors/codemode-run-scope-v1/open-reply.json"),
            ),
            (
                "open-reply-remote-tools.json",
                include_bytes!(
                    "../test-vectors/codemode-run-scope-v1/open-reply-remote-tools.json"
                ),
            ),
        ];
        assert_eq!(
            format!("{:x}", Sha256::digest(SUMS)),
            "145965d74046c14071024d17f37b30127b9d4412acf7f2449516b8c18d7e68cc"
        );
        let reproduced_sums: String = FIXTURES
            .iter()
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect();
        assert_eq!(reproduced_sums.as_bytes(), SUMS);

        let local: Opened = serde_json::from_slice(FIXTURES[0].1).unwrap();
        let remote: Opened = serde_json::from_slice(FIXTURES[1].1).unwrap();
        assert!(local.tool_routes.is_empty());
        let aft = &remote.tool_routes["aft"];
        assert_eq!(aft.argument, "machine");
        assert_eq!(aft.values[0].value, "Fixture Desktop");
        assert_eq!(
            aft.values[0].provider,
            "fed:00000000000000000000000000000001:aft"
        );
        assert_eq!(
            Opened {
                tool_routes: BTreeMap::new(),
                ..remote
            },
            local
        );
    }

    #[test]
    fn omitted_providers_open_reply_vectors_match_prefrontal_bytes() {
        use sha2::{Digest, Sha256};
        const SUMS: &[u8] =
            include_bytes!("../../../test-vectors/codemode-run-scope-omitted-v1/SHA256SUMS");
        const FIXTURES: [(&str, &[u8]); 2] = [
            (
                "open-reply-broca-unavailable.json",
                include_bytes!(
                    "../../../test-vectors/codemode-run-scope-omitted-v1/open-reply-broca-unavailable.json"
                ),
            ),
            (
                "open-reply-worker-basal-restarting.json",
                include_bytes!(
                    "../../../test-vectors/codemode-run-scope-omitted-v1/open-reply-worker-basal-restarting.json"
                ),
            ),
        ];
        assert_eq!(
            format!("{:x}", Sha256::digest(SUMS)),
            "47c1a4ad658d3971a01b4f4d816d1596ca183b875bb04caf537eb92cde8411d1"
        );
        let sums: String = FIXTURES
            .iter()
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect();
        assert_eq!(sums.as_bytes(), SUMS);
        let broca: Opened = serde_json::from_slice(FIXTURES[0].1).unwrap();
        assert_eq!(broca.omitted_providers, vec![OmittedProvider { module: "broca".into(), code: "preflight_admission_retry_exhausted".into(), message: "broca preflight failed at core call admission: preflight_admission_retry_exhausted: request not sent: route.open admission retry budget exhausted after 2 attempts (10003 ms)".into() }]);
        let worker: Opened = serde_json::from_slice(FIXTURES[1].1).unwrap();
        assert_eq!(
            worker.omitted_providers,
            vec![OmittedProvider {
                module: "basal".into(),
                code: "module_warming".into(),
                message: "restarting".into()
            }]
        );
        let mut unknown: Value = serde_json::from_slice(FIXTURES[0].1).unwrap();
        unknown["omitted_providers"][0]["code"] = json!("future_code");
        assert_eq!(
            serde_json::from_value::<Opened>(unknown)
                .unwrap()
                .omitted_providers[0]
                .code,
            "future_code"
        );
    }

    #[test]
    fn a_worker_run_open_has_no_agent_id_member() {
        let request = Open {
            agent_id: None,
            invoking_scope: Scope {
                reference: "task:1".into(),
                epoch: 3,
            },
            run_id: "run-1".into(),
            expires_at_ms: 2_460_123,
            outer_call_key: None,
        };
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(
            wire,
            json!({"invoking_scope":{"ref":"task:1","epoch":3},"run_id":"run-1","expires_at_ms":2_460_123})
        );
        assert!(wire.get("agent_id").is_none());
        // A stored worker open reads back as a worker open, and a stored head
        // open written before the member became optional still reads.
        assert_eq!(serde_json::from_value::<Open>(wire).unwrap(), request);
        let head: Open = serde_json::from_value(
            json!({"agent_id":"a","invoking_scope":{"ref":"s","epoch":1},"run_id":"r","expires_at_ms":1}),
        )
        .unwrap();
        assert_eq!(head.agent_id.as_deref(), Some("a"));
        assert!(head.outer_call_key.is_none());
    }
}

#[cfg(test)]
mod call_mode_tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;
    use subc_protocol::BindIdentity;
    use subc_protocol::scope::ScopeSelector;

    /// Providers whose `tool.catalog` answers are set by each test. The
    /// daemon catalog is passed to `catalog` directly, so this transport only
    /// answers the providers' own role ops and records each one. Like AFT, it
    /// refuses a bind whose harness is not a host harness name, so a read
    /// with basal's generic `basal` identity never gets an answer. Like
    /// cerebellum, it admits basal only on the run's own scope, refusing any
    /// other route `principal_denied`, and refuses a `tool.catalog` request
    /// carrying a member the role does not define.
    struct Provider {
        catalogs: BTreeMap<String, Result<Value, WireError>>,
        /// Answers `tool.catalog` only once every other provider was asked too.
        holding: Option<&'static str>,
        asked: std::sync::Condvar,
        preset_catalogs: BTreeMap<(String, String), Value>,
        /// Offers `tool-catalog-removed/v1`.
        names_removed: Option<&'static str>,
        calls: Mutex<Vec<(String, String, Value)>>,
        identities: Mutex<Vec<BindIdentity>>,
        scopes: Mutex<Vec<ScopeSelector>>,
    }

    impl Provider {
        fn answering(catalog: Result<Value, WireError>) -> Self {
            Self::answering_each([("mock", catalog)])
        }
        fn answering_each<const N: usize>(catalogs: [(&str, Result<Value, WireError>); N]) -> Self {
            Self {
                catalogs: catalogs
                    .into_iter()
                    .map(|(module, catalog)| (module.to_owned(), catalog))
                    .collect(),
                holding: None,
                asked: std::sync::Condvar::new(),
                preset_catalogs: BTreeMap::new(),
                names_removed: None,
                calls: Mutex::new(Vec::new()),
                identities: Mutex::new(Vec::new()),
                scopes: Mutex::new(Vec::new()),
            }
        }
        fn with_preset_catalog(mut self, module: &str, preset: &str, answer: Value) -> Self {
            self.preset_catalogs
                .insert((module.into(), preset.into()), answer);
            self
        }
        /// The role ops sent to `mock`, in order.
        fn calls(&self) -> Vec<String> {
            self.calls_to("mock")
        }
        fn calls_to(&self, provider: &str) -> Vec<String> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(module, ..)| module == provider)
                .map(|(_, name, _)| name.clone())
                .collect()
        }
        fn catalog_arguments(&self, provider: &str) -> Vec<Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(module, name, _)| module == provider && name == "tool.catalog")
                .map(|(_, _, arguments)| arguments.clone())
                .collect()
        }
        fn answer(&self, module: &str, name: &str, arguments: &Value) -> Result<Value, WireError> {
            self.calls
                .lock()
                .unwrap()
                .push((module.into(), name.into(), arguments.clone()));
            self.asked.notify_all();
            if self.holding == Some(module) && name == "tool.catalog" {
                self.wait_for_the_others(module);
            }
            match name {
                "role.describe" => {
                    let mut describe = json!({"majors":[{"version":"tool-provider/v1",
                        "ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                        "implementation_version":"1"});
                    if self.names_removed == Some(module) {
                        describe["capabilities"] =
                            json!([cortexkit_role_tool_provider::CATALOG_REMOVED]);
                    }
                    Ok(describe)
                }
                "tool.catalog" => {
                    let allowed = [
                        "params",
                        "preset",
                        "composition",
                        "system_text",
                        "digest_only",
                    ];
                    if let Some(member) = arguments.as_object().and_then(|members| {
                        members.keys().find(|key| !allowed.contains(&key.as_str()))
                    }) {
                        return Err(WireError::Refused {
                            code: "invalid_request".into(),
                            message: format!("unknown catalog member {member}"),
                        });
                    }
                    let mut answer = self.catalogs[module].clone()?;
                    if let Some(preset) = arguments.get("preset") {
                        if !answer["presets"]
                            .as_array()
                            .is_some_and(|names| names.contains(preset))
                        {
                            return Err(WireError::Refused {
                                code: "invalid_request".into(),
                                message: format!("unsupported preset {preset}"),
                            });
                        }
                        let key = (module.to_owned(), preset.as_str().unwrap().to_owned());
                        if let Some(named) = self.preset_catalogs.get(&key) {
                            return Ok(named.clone());
                        }
                        answer.as_object_mut().unwrap().remove("presets");
                    }
                    Ok(answer)
                }
                other => panic!("unexpected role op {other}"),
            }
        }
    }

    impl Provider {
        fn wait_for_the_others(&self, holding: &str) {
            let missing = |calls: &mut Vec<(String, String, Value)>| {
                self.catalogs.keys().any(|module| {
                    module != holding
                        && !calls
                            .iter()
                            .any(|(asked, name, _)| asked == module && name == "tool.catalog")
                })
            };
            let (calls, waited) = self
                .asked
                .wait_timeout_while(
                    self.calls.lock().unwrap(),
                    std::time::Duration::from_secs(20),
                    missing,
                )
                .unwrap();
            drop(calls);
            assert!(
                !waited.timed_out(),
                "{holding} was awaited before the other providers were asked"
            );
        }
    }

    /// AFT's bind check: the harness must be a host harness name.
    fn host_harness(harness: &str) -> bool {
        matches!(harness, "opencode" | "pi" | "runner")
            || harness.starts_with("mcp:")
            || harness.starts_with("fed:")
    }

    impl Transport for Provider {
        fn catalog(&self) -> Result<Value, WireError> {
            panic!("the daemon catalog is passed in, never read here")
        }
        fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
            panic!("unexpected management op {op}")
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            // An unscoped route reaches the provider as a classic call.
            Err(WireError::Refused {
                code: "principal_denied".into(),
                message: "basal may call only on a codemode run scope".into(),
            })
        }
        fn role_on_run_scope(
            &self,
            scope: &ScopeSelector,
            identity: &BindIdentity,
            module: &str,
            name: &str,
            arguments: Value,
        ) -> Result<Value, WireError> {
            self.identities.lock().unwrap().push(identity.clone());
            self.scopes.lock().unwrap().push(scope.clone());
            if scope != &run_selector() {
                return Err(WireError::Refused {
                    code: "principal_denied".into(),
                    message: "basal may call only on a codemode run scope".into(),
                });
            }
            if !host_harness(&identity.harness) {
                return Err(WireError::NeverSent(
                    "config_divergence: configure payload invalid field 'harness'".into(),
                ));
            }
            self.answer(module, name, &arguments)
        }
    }

    /// The run scope core opened for `run-1`.
    fn run_selector() -> ScopeSelector {
        ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: CORE.into(),
            },
            "run:1",
            Some(9),
        )
    }

    fn identity() -> BindIdentity {
        catalog_read_identity("run-1")
    }

    fn provider_module(module: &str, provides: &[&str]) -> Value {
        json!({"module_id":module,"capabilities":{"provides":provides},"roles":[
            {"role":"tool_provider","tools":[
                {"name":"read","execution_mode":"pure","schema":{"type":"object"}},
                {"name":"write","execution_mode":"mutating","schema":{"type":"object"}}
            ],"identity_scope":[],"concurrency":"serial","emits_push":false,"sub_supervises":false}
        ]})
    }

    /// A daemon catalog listing `mock`, declaring `provides`, with the tools
    /// `read` and `write`.
    fn daemon(provides: &[&str]) -> Value {
        json!({"modules":[provider_module("mock", provides)]})
    }

    fn daemon_with_tools(module: &str, tools: &[&str]) -> Value {
        let mut provider = provider_module(module, &[CALL_MODES_CAPABILITY]);
        provider["roles"][0]["tools"] = Value::Array(
            tools
                .iter()
                .map(|name| json!({"name":name,"execution_mode":"pure","schema":{"type":"object"}}))
                .collect(),
        );
        json!({"modules":[provider]})
    }

    /// One `tool.catalog` tool entry named `name`, with `modes` set to
    /// `modes`, or without the member when `modes` is `None`.
    fn tool(name: &str, modes: Option<Value>) -> Value {
        let mut tool = json!({"name":name,"schema_digest":"0".repeat(64),"semantics":1,
            "capabilities":[],"input_schema":{"type":"object"}});
        if let Some(modes) = modes {
            tool["modes"] = modes;
        }
        tool
    }

    fn answer(tools: Vec<Value>) -> Value {
        json!({"generation":"g","catalog_digest":"d","tools":tools})
    }

    fn entry(op: &str) -> CatalogEntry {
        module_entry("mock", op)
    }

    fn module_entry(module: &str, op: &str) -> CatalogEntry {
        CatalogEntry {
            tool: format!("{module}_{op}"),
            module: module.into(),
            op: op.into(),
        }
    }

    fn resolve(provider: &Provider, daemon: &Value, entries: &[CatalogEntry]) -> ResolvedCatalog {
        read_catalog(provider, daemon, entries).expect("the catalog resolves")
    }

    fn read_catalog(
        provider: &Provider,
        daemon: &Value,
        entries: &[CatalogEntry],
    ) -> Result<ResolvedCatalog, WireError> {
        read_catalog_with_preset(provider, daemon, entries, None)
    }

    fn read_catalog_with_preset(
        provider: &Provider,
        daemon: &Value,
        entries: &[CatalogEntry],
        preset: Option<&str>,
    ) -> Result<ResolvedCatalog, WireError> {
        let (scope, identity) = (run_selector(), identity());
        let read = CatalogRead {
            scope: &scope,
            identity: &identity,
        };
        catalog(provider, &read, daemon, entries, preset)
    }

    /// A provider answer whose one tool serves codemode and whose answer
    /// lists `presets`.
    fn answer_listing(presets: &[&str]) -> Value {
        let mut answer = answer(vec![tool("read", Some(json!(["codemode"])))]);
        answer["presets"] = json!(presets);
        answer
    }

    /// Resolve the catalog of `provider` for a run whose core preset is
    /// `preset`.
    fn preset_modules_for(provider: &Provider, preset: Option<&str>) -> BTreeSet<String> {
        read_catalog_with_preset(
            provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read")],
            preset,
        )
        .expect("the catalog resolves")
        .preset_modules
    }

    fn names(resolved: &ResolvedCatalog) -> Vec<&str> {
        resolved
            .catalog
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn provider_modes_are_indexed_once_and_invalid_answers_drop_only_their_provider() {
        let tools: Vec<_> = (0..64)
            .map(|i| tool(&format!("t{i}"), Some(json!(["codemode"]))))
            .collect();
        let mut module = provider_module("mock", &[CALL_MODES_CAPABILITY]);
        module["roles"][0]["tools"] = Value::Array((0..64).map(|i| json!({"name":format!("t{i}"),"execution_mode":"pure","schema":{"type":"object"}})).collect());
        let entries: Vec<_> = (0..64).map(|i| entry(&format!("t{i}"))).collect();
        let provider = Provider::answering(Ok(answer(tools.clone())));
        MODE_VISITS.with(|visits| visits.set(0));
        let resolved = resolve(&provider, &json!({"modules":[module.clone()]}), &entries);
        assert_eq!(resolved.catalog.as_array().unwrap().len(), 64);
        assert!(resolved.gaps.is_empty());
        assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
        MODE_VISITS.with(|visits| assert_eq!(visits.get(), 64));

        for bad in [
            tool("unused", Some(json!(["not-a-mode"]))),
            tools[0].clone(),
        ] {
            let mut invalid = tools.clone();
            invalid.push(bad);
            let provider = Provider::answering_each([
                ("mock", Ok(answer(invalid))),
                (
                    "other",
                    Ok(answer(vec![tool("read", Some(json!(["codemode"])))])),
                ),
            ]);
            let mut mixed = entries.clone();
            mixed.push(module_entry("other", "read"));
            let resolved = resolve(
                &provider,
                &json!({"modules":[module.clone(),provider_module("other", &[CALL_MODES_CAPABILITY])]}),
                &mixed,
            );
            assert_eq!(names(&resolved), ["other_read"]);
            assert_eq!(resolved.gaps.len(), 1);
            assert_eq!(resolved.gaps[0].reason, RefusalReason::InvalidAnswer);
            assert_eq!(resolved.gaps[0].tools.len(), 64);
        }
    }

    /// The only gap in `resolved`.
    fn gap(resolved: &ResolvedCatalog) -> &CatalogGap {
        assert_eq!(resolved.gaps.len(), 1, "{:?}", resolved.gaps);
        &resolved.gaps[0]
    }

    #[test]
    fn a_provider_listing_the_runs_preset_serves_it() {
        let provider = Provider::answering(Ok(answer_listing(&["head", "worker", "reader"])));
        assert_eq!(
            preset_modules_for(&provider, Some("worker")),
            BTreeSet::from(["mock".to_owned()])
        );
    }

    #[test]
    fn a_provider_listing_other_presets_serves_none() {
        let provider = Provider::answering(Ok(answer_listing(&["head", "worker"])));
        assert!(preset_modules_for(&provider, Some("reader")).is_empty());
        assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
    }

    #[test]
    fn callosum_resolves_without_a_preset_and_is_not_a_preset_module() {
        let provider = Provider::answering_each([(
            "callosum",
            Ok(answer(vec![tool("read", Some(json!(["codemode"])))])),
        )]);
        let resolved = read_catalog_with_preset(
            &provider,
            &daemon_with_tools("callosum", &["read"]),
            &[module_entry("callosum", "read")],
            Some("head"),
        )
        .unwrap();
        assert_eq!(names(&resolved), ["callosum_read"]);
        assert!(resolved.gaps.is_empty());
        assert!(resolved.preset_modules.is_empty());
        assert_eq!(
            provider.calls_to("callosum"),
            ["role.describe", "tool.catalog"]
        );
        assert_eq!(
            provider.catalog_arguments("callosum"),
            [json!({"params":{}})]
        );
    }

    /// A tool tagged `code.read/v1` once marked a provider as serving presets.
    /// That stand-in is gone: a preset must be listed in the answer.
    #[test]
    fn a_code_reading_tool_without_a_listed_preset_serves_none() {
        let mut tagged = tool("read", Some(json!(["codemode"])));
        tagged["capabilities"] = json!(["code.read/v1"]);
        let provider = Provider::answering(Ok(answer(vec![tagged])));
        assert!(preset_modules_for(&provider, Some("worker")).is_empty());
    }

    #[test]
    fn a_run_without_a_preset_serves_none_whatever_the_answer_lists() {
        let provider = Provider::answering(Ok(answer_listing(&["head", "worker", "reader"])));
        assert!(preset_modules_for(&provider, None).is_empty());
        assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
    }

    #[test]
    fn catalog_reads_select_the_listed_run_preset_when_the_default_is_empty() {
        let mut default = answer(vec![]);
        default["presets"] = json!(["head", "flow"]);
        let head = answer(vec![
            tool("web_search", Some(json!(["codemode"]))),
            tool("web_fetch", Some(json!(["codemode"]))),
        ]);
        let provider = Provider::answering_each([("plexus", Ok(default))])
            .with_preset_catalog("plexus", "head", head);
        let resolved = read_catalog_with_preset(
            &provider,
            &daemon_with_tools("plexus", &["web_search", "web_fetch"]),
            &[
                module_entry("plexus", "web_search"),
                module_entry("plexus", "web_fetch"),
            ],
            Some("head"),
        )
        .unwrap();
        assert_eq!(names(&resolved), ["plexus_web_search", "plexus_web_fetch"]);
        assert!(resolved.gaps.is_empty());
        assert_eq!(
            resolved.preset_modules,
            BTreeSet::from(["plexus".to_owned()])
        );
        assert_eq!(
            provider.calls_to("plexus"),
            ["role.describe", "tool.catalog", "tool.catalog"]
        );
        assert_eq!(
            provider.catalog_arguments("plexus"),
            [json!({"params":{}}), json!({"params":{},"preset":"head"})]
        );
    }

    #[test]
    fn prefrontal_board_resolves_from_the_presetless_catalog() {
        let mut default = answer(vec![tool("board", Some(json!(["codemode"])))]);
        default["presets"] = json!(["head"]);
        let head = answer(vec![tool("read", Some(json!(["classic"])))]);
        let provider = Provider::answering_each([("prefrontal", Ok(default))]).with_preset_catalog(
            "prefrontal",
            "head",
            head,
        );
        let resolved = read_catalog_with_preset(
            &provider,
            &daemon_with_tools("prefrontal", &["board"]),
            &[CatalogEntry {
                tool: "board".into(),
                module: "prefrontal".into(),
                op: "board".into(),
            }],
            Some("head"),
        )
        .unwrap();
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        assert_eq!(names(&resolved), ["board"]);
        assert_eq!(
            resolved.preset_modules,
            BTreeSet::from(["prefrontal".to_owned()])
        );
        assert_eq!(
            provider.catalog_arguments("prefrontal"),
            [json!({"params":{}})]
        );
    }

    #[test]
    fn a_missing_tool_in_a_nonempty_catalog_does_not_trigger_a_preset_read() {
        let provider = Provider::answering(Ok(answer_listing(&["head"]))).with_preset_catalog(
            "mock",
            "head",
            answer(vec![tool("write", Some(json!(["codemode"])))]),
        );
        let resolved = read_catalog_with_preset(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read"), entry("write")],
            Some("head"),
        )
        .unwrap();
        assert_eq!(names(&resolved), ["mock_read"]);
        let missing = gap(&resolved);
        assert_eq!(missing.reason, RefusalReason::ModeNotServed);
        assert_eq!(missing.tools, ["mock_write"]);
        assert_eq!(missing.problem, "its tool.catalog does not list write");
        assert_eq!(provider.catalog_arguments("mock"), [json!({"params":{}})]);
    }

    /// The first provider answers only after every other one was asked, so
    /// this ends only if none of them waits for an earlier one's answer.
    /// Names and gaps still come out in the order of the entries.
    #[test]
    fn every_provider_is_asked_before_the_first_one_answers() {
        let usable = |op| Ok(answer(vec![tool(op, Some(json!(["codemode"])))]));
        let refused = |code: &str| {
            Err(WireError::Refused {
                code: code.into(),
                message: "no".into(),
            })
        };
        let mut provider = Provider::answering_each([
            ("zeta", usable("read")),
            ("mu", refused("principal_denied")),
            ("beta", usable("write")),
            ("alpha", refused("module_reloading")),
        ]);
        provider.holding = Some("zeta");
        let modules: Vec<_> = ["alpha", "beta", "mu", "zeta"]
            .iter()
            .map(|module| provider_module(module, &[CALL_MODES_CAPABILITY]))
            .collect();
        let resolved = resolve(
            &provider,
            &json!({"modules":modules}),
            &[
                module_entry("zeta", "read"),
                module_entry("mu", "read"),
                module_entry("beta", "write"),
                module_entry("alpha", "read"),
                module_entry("mu", "write"),
            ],
        );
        assert_eq!(names(&resolved), ["zeta_read", "beta_write"]);
        let messages: Vec<_> = resolved.gaps.iter().map(CatalogGap::message).collect();
        assert_eq!(
            messages,
            [
                "codemode can't use mu_read, mu_write from provider mu: its tool.catalog could not be read for this run: refused (principal_denied): no",
                "codemode can't use alpha_read from provider alpha: its tool.catalog could not be read for this run: refused (module_reloading): no; retrying the run may succeed",
            ]
        );
        for module in ["alpha", "beta", "mu", "zeta"] {
            assert_eq!(
                provider.calls_to(module),
                ["role.describe", "tool.catalog"],
                "{module} is read once"
            );
        }
    }

    /// Answers an open with `reply`, and nothing else.
    struct OpenReply(Value);

    impl Transport for OpenReply {
        fn catalog(&self) -> Result<Value, WireError> {
            panic!("an open does not read the daemon catalog")
        }
        fn management(&self, module: &str, op: &str, _: Value) -> Result<Value, WireError> {
            assert_eq!((module, op), (CORE, "codemode.run_scope.open"));
            Ok(self.0.clone())
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("an open calls no tool")
        }
    }

    fn opened_by(reply: Value) -> (Opened, ToolCatalogs) {
        let request = Open {
            agent_id: None,
            invoking_scope: Scope {
                reference: "task:1".into(),
                epoch: 3,
            },
            run_id: "run-1".into(),
            expires_at_ms: 1,
            outer_call_key: None,
        };
        let (opened, for_this_start) =
            open_for_start(&OpenReply(reply), &request).expect("the reply opens the scope");
        (opened, for_this_start.tool_catalogs)
    }

    /// The recorded replies of core with plugins that check tool calls.
    #[test]
    fn step_hooks_open_reply_vectors_match_prefrontal_bytes() {
        use sha2::{Digest, Sha256};
        macro_rules! sample {
            ($name:literal) => {
                (
                    $name,
                    include_bytes!(concat!(
                        "../../../test-vectors/codemode-step-hooks-v1/",
                        $name
                    ))
                    .as_slice(),
                )
            };
        }
        let sums = include_str!("../../../test-vectors/codemode-step-hooks-v1/SHA256SUMS");
        let samples = [
            sample!("open-reply-approval.json"),
            sample!("open-reply-fonso-checked.json"),
            sample!("open-reply-fonso-unchecked.json"),
            sample!("open-reply-no-hooks.json"),
            sample!("open-reply-result-hook-with-grant.json"),
            sample!("open-reply-two-providers.json"),
            sample!("open-reply-worker.json"),
        ];
        let counted: String = samples
            .iter()
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect();
        assert_eq!(counted, sums);
        let request = Open {
            agent_id: Some("agent-1".into()),
            invoking_scope: Scope {
                reference: "agent:1".into(),
                epoch: 1,
            },
            run_id: "run-1".into(),
            expires_at_ms: 1,
            outer_call_key: None,
        };
        for (name, bytes) in samples {
            let reply: Value = serde_json::from_slice(bytes).unwrap();
            let (opened, start) = open_for_start(&OpenReply(reply.clone()), &request).unwrap();
            assert_eq!(start.step_hooks.as_ref(), reply.get("step_hooks"), "{name}");
            let omitted: Vec<_> = start
                .omitted_tools
                .iter()
                .map(|tool| {
                    json!({"tool":tool.tool,"module":tool.module,"code":tool.code,
                        "message":tool.message})
                })
                .collect();
            assert_eq!(
                json!(omitted),
                reply.get("omitted_tools").cloned().unwrap_or(json!([])),
                "{name}"
            );
            // What is stored with the run has neither, so a plugin's
            // parameters never reach the store.
            let stored = serde_json::to_value(opened).unwrap();
            assert!(stored.get("step_hooks").is_none(), "{name}");
            assert!(stored.get("omitted_tools").is_none(), "{name}");
        }
    }

    /// Resolves the catalog of an open reply the way a program's start does.
    fn resolve_reply(provider: &Provider, daemon: &Value, reply: Value) -> ResolvedCatalog {
        let (opened, given) = opened_by(reply);
        let snapshot =
            crate::catalog_snapshot::CatalogSnapshot::from_value(daemon.clone()).unwrap();
        let (scope, identity) = (run_selector(), identity());
        let read = CatalogRead {
            scope: &scope,
            identity: &identity,
        };
        catalog_from_snapshot(
            provider,
            &read,
            &snapshot,
            &opened.catalog,
            opened.preset.as_deref(),
            &opened.tool_routes,
            given,
        )
        .expect("the catalog resolves")
    }

    const CATALOG_SUMS: &str =
        include_str!("../../../test-vectors/codemode-run-scope-catalogs-v1/SHA256SUMS");
    const HEAD_REPLY: &str =
        include_str!("../../../test-vectors/codemode-run-scope-catalogs-v1/open-reply-head.json");
    const WORKER_REPLY: &str =
        include_str!("../../../test-vectors/codemode-run-scope-catalogs-v1/open-reply-worker.json");

    #[test]
    fn tool_catalogs_vectors_are_the_pinned_bytes() {
        use sha2::{Digest, Sha256};
        assert_eq!(
            format!("{:x}", Sha256::digest(CATALOG_SUMS)),
            "1cd6d4439f0a08de97aa69ad9472b76103d9ed6f6691cc8e7a791cbd556ff5d8"
        );
        let sums = format!(
            "{:x}  open-reply-head.json\n{:x}  open-reply-worker.json\n",
            Sha256::digest(HEAD_REPLY),
            Sha256::digest(WORKER_REPLY)
        );
        assert_eq!(sums, CATALOG_SUMS);
    }

    /// The recorded reply gives the same tools, notices and presets as
    /// Basal's own reads of the same modules, and only `plexus`, which the
    /// member leaves out, is still asked.
    #[test]
    fn recorded_tool_catalogs_replace_basals_own_reads() {
        let reply: Value = serde_json::from_str(HEAD_REPLY).unwrap();
        let recorded = |module: &str| reply["tool_catalogs"][module]["answer"].clone();
        // `aft` was asked with a preset. Without one it says that it serves it.
        let mut aft = recorded("aft");
        aft["presets"] = json!(["head"]);
        let provider = || {
            let mut provider = Provider::answering_each([
                ("aft", Ok(aft.clone())),
                ("entorhinal", Ok(recorded("entorhinal"))),
                ("prefrontal", Ok(recorded("prefrontal"))),
                (
                    "plexus",
                    Ok(answer(vec![tool(
                        "kestrel_search",
                        Some(json!(["codemode"])),
                    )])),
                ),
            ]);
            provider.names_removed = Some("entorhinal");
            provider
        };
        let modules: Vec<_> = [
            ("aft", vec!["read", "kestrel_count"]),
            ("entorhinal", vec!["kestrel_find"]),
            ("plexus", vec!["kestrel_search"]),
            ("prefrontal", vec!["inbox", "notify"]),
        ]
        .iter()
        .map(|(module, tools)| daemon_with_tools(module, tools)["modules"][0].clone())
        .collect();
        let daemon = json!({"modules":modules});

        let given = provider();
        let resolved = resolve_reply(&given, &daemon, reply.clone());
        assert_eq!(
            names(&resolved),
            [
                "inbox",
                "kestrel_count",
                "kestrel_find",
                "kestrel_search",
                "notify",
                "read"
            ]
        );
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        assert_eq!(
            resolved.preset_modules,
            ["aft", "entorhinal", "prefrontal"].map(String::from).into()
        );
        assert_eq!(resolved.removed.len(), 1);
        assert_eq!(resolved.removed[0].name, "kestrel_sort");
        for module in ["aft", "entorhinal", "prefrontal"] {
            assert!(given.calls_to(module).is_empty(), "{module} was read again");
        }
        assert_eq!(given.calls_to("plexus"), ["role.describe", "tool.catalog"]);

        let mut without = reply.clone();
        without.as_object_mut().unwrap().remove(TOOL_CATALOGS);
        let read = provider();
        let by_reads = resolve_reply(&read, &daemon, without);
        assert_eq!(resolved.slowest_read.as_ref().unwrap().0, "plexus");
        assert_eq!(
            ResolvedCatalog {
                slowest_read: resolved.slowest_read.clone(),
                ..by_reads
            },
            resolved
        );
        assert_eq!(read.calls_to("aft"), ["role.describe", "tool.catalog"]);
    }

    #[test]
    fn a_recorded_worker_reply_needs_no_read() {
        let provider = Provider::answering_each([]);
        let resolved = resolve_reply(
            &provider,
            &daemon_with_tools("aft", &["read"]),
            serde_json::from_str(WORKER_REPLY).unwrap(),
        );
        assert_eq!(names(&resolved), ["read"]);
        assert_eq!(resolved.preset_modules, BTreeSet::from(["aft".to_owned()]));
        assert_eq!(resolved.slowest_read, None);
        assert!(provider.calls.lock().unwrap().is_empty());
    }

    /// An open reply for `mock`'s `read` in a run with preset `head`.
    fn reply_with(tool_catalogs: Value) -> Value {
        json!({"scope":{"ref":"run:1","epoch":9},"expires_at_ms":1,"preset":"head",
            "catalog":[{"tool":"mock_read","module":"mock","op":"read"}],
            "tool_catalogs":tool_catalogs})
    }

    #[test]
    fn a_member_that_cannot_stand_for_a_read_is_ignored_and_the_module_read() {
        let usable = || answer(vec![tool("read", Some(json!(["codemode"])))]);
        let mut empty = answer(vec![]);
        empty["presets"] = json!(["head"]);
        let mut other_format = usable();
        other_format["tools"][0]["result_format"] = json!("content/v1");
        for member in [
            json!(null),
            json!([usable()]),
            json!({}),
            json!({"other":{"answer":usable()}}),
            json!({"mock":null}),
            json!({"mock":{"preset":"head"}}),
            json!({"mock":{"preset":"head","answer":{"tools":"none"}}}),
            // Not the run's preset, or none at all.
            json!({"mock":{"preset":"worker","answer":usable()}}),
            json!({"mock":{"preset":7,"answer":usable()}}),
            json!({"mock":{"preset":null,"answer":usable()}}),
            // Basal's own read would ask again with the preset.
            json!({"mock":{"answer":empty}}),
            // Read on a route without the result format that Basal negotiates.
            json!({"mock":{"answer":other_format}}),
            // Fails the checks every answer has to pass.
            json!({"mock":{"answer":answer(vec![tool("read", Some(json!(["not-a-mode"])))])}}),
        ] {
            let provider = Provider::answering(Ok(answer_listing(&["head"])));
            let resolved = resolve_reply(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                reply_with(member.clone()),
            );
            assert_eq!(names(&resolved), ["mock_read"], "{member}");
            assert!(resolved.gaps.is_empty(), "{member}");
            assert!(resolved.preset_modules.contains("mock"), "{member}");
            assert_eq!(
                provider.calls(),
                ["role.describe", "tool.catalog"],
                "{member}"
            );
        }
    }

    /// `presets` is left out of an answer exactly when the module serves none.
    #[test]
    fn a_given_answer_without_presets_is_complete_and_its_module_gets_no_preset() {
        let provider = Provider::answering(Ok(answer_listing(&["head"])));
        let resolved = resolve_reply(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            reply_with(json!({"mock":{"answer":
                answer(vec![tool("read", Some(json!(["codemode"])))])}})),
        );
        assert_eq!(names(&resolved), ["mock_read"]);
        assert!(resolved.preset_modules.is_empty());
        assert!(provider.calls().is_empty(), "the module was read");
    }

    /// Core's list says no more than the provider's own: a module that doesn't
    /// take part in programs, or a tool that isn't for them, stays out.
    #[test]
    fn a_given_answer_does_not_widen_what_a_program_may_call() {
        let provider = Provider::answering_each([]);
        let given = |modes: Value| {
            reply_with(json!({"mock":{"preset":"head","answer":
                answer(vec![tool("read", Some(modes))])}}))
        };
        let classic = resolve_reply(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            given(json!(["classic"])),
        );
        assert_eq!(gap(&classic).reason, RefusalReason::ModeNotServed);
        assert!(names(&classic).is_empty());
        let closed = resolve_reply(&provider, &daemon(&[]), given(json!(["codemode"])));
        assert_eq!(gap(&closed).reason, RefusalReason::NotOptedIn);
        assert!(names(&closed).is_empty());
        assert!(provider.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn catalog_reads_bind_as_a_runner_on_the_run_scope() {
        let provider =
            Provider::answering(Ok(answer(vec![tool("read", Some(json!(["codemode"])))])));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read")],
        );
        assert_eq!(names(&resolved), ["mock_read"]);
        assert!(resolved.gaps.is_empty());
        let expected = BindIdentity::new("runner", "basal:codemode:run-1");
        assert_eq!(
            provider.identities.lock().unwrap().as_slice(),
            [expected.clone(), expected],
            "role.describe and tool.catalog both bind as the runner"
        );
        assert_eq!(
            provider.scopes.lock().unwrap().as_slice(),
            [run_selector(), run_selector()],
            "role.describe and tool.catalog both go over the run's own scope"
        );
    }

    #[test]
    fn a_call_modes_provider_whose_tool_lists_codemode_is_admitted() {
        let provider = Provider::answering(Ok(answer(vec![
            tool("read", Some(json!(["classic", "codemode"]))),
            tool("write", Some(json!(["codemode"]))),
        ])));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read"), entry("write")],
        );
        assert_eq!(names(&resolved), ["mock_read", "mock_write"]);
        assert!(resolved.gaps.is_empty());
        assert_eq!(
            provider.calls(),
            ["role.describe", "tool.catalog"],
            "a provider listed for two entries is read once"
        );
    }

    #[test]
    fn a_call_modes_tool_that_does_not_list_codemode_is_dropped_by_name() {
        for modes in [
            None,
            Some(json!(["classic"])),
            Some(json!(["classic", "flow"])),
        ] {
            let provider = Provider::answering(Ok(answer(vec![
                tool("read", Some(json!(["codemode"]))),
                tool("write", modes.clone()),
            ])));
            // Only the tool that does not serve codemode is dropped.
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read"), entry("write")],
            );
            assert_eq!(names(&resolved), ["mock_read"], "{modes:?}");
            let dropped = gap(&resolved);
            assert_eq!(dropped.reason, RefusalReason::ModeNotServed, "{modes:?}");
            assert_eq!(dropped.reason.code(), "call_mode_unsupported");
            assert_eq!(
                (dropped.module.as_str(), dropped.tools.as_slice()),
                ("mock", ["mock_write".to_owned()].as_slice())
            );
            assert!(dropped.message().contains("mock_write from provider mock"));
        }
        let unlisted = Provider::answering(Ok(answer(vec![tool("read", None)])));
        let resolved = resolve(
            &unlisted,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("write")],
        );
        assert!(names(&resolved).is_empty());
        assert_eq!(gap(&resolved).reason, RefusalReason::ModeNotServed);
        assert_eq!(gap(&resolved).tools, ["mock_write"]);
    }

    #[test]
    fn result_format_is_frozen_from_each_provider_tool_catalog() {
        for capability in [CALL_MODES_CAPABILITY, LEGACY_RUN_SCOPES_CAPABILITY] {
            let mut read = tool("read", Some(json!(["codemode"])));
            read["result_format"] = json!("tool-result/v1");
            let provider = Provider::answering(Ok(answer(vec![
                read,
                tool("write", Some(json!(["codemode"]))),
            ])));
            let resolved = resolve(
                &provider,
                &daemon(&[capability]),
                &[entry("read"), entry("write")],
            );
            assert_eq!(resolved.catalog[0]["result_format"], "tool-result/v1");
            assert!(resolved.catalog[1].get("result_format").is_none());
            assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
        }
    }

    #[test]
    fn capability_tags_are_frozen_from_provider_catalogs() {
        let mut read = tool("read", Some(json!(["codemode"])));
        read["capabilities"] = json!(["code.read/v1"]);
        let provider = Provider::answering(Ok(answer(vec![read])));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read")],
        );
        assert_eq!(resolved.catalog[0]["capabilities"], json!(["code.read/v1"]));
    }

    /// The tool entries are the ones that the two mail services offer a Fonso
    /// with an assigned address. Without an address their answers leave the tool
    /// out, also when the run was admitted while there still was one.
    #[test]
    fn a_program_gets_an_assigned_mail_tool_only_while_an_address_is_assigned() {
        for (module, other, recorded) in [
            (
                "cerebellum",
                "ability_use",
                include_str!("run_scope/mail_apple.json"),
            ),
            (
                "plexus",
                "web_search",
                include_str!("run_scope/mail_gmail.json"),
            ),
        ] {
            let mail: Value = serde_json::from_str(recorded).unwrap();
            let name = mail["name"].as_str().unwrap();
            let kept = tool(other, Some(json!(["classic", "codemode"])));
            let mut daemon = daemon_with_tools(module, &[other, name]);
            daemon["modules"][0]["roles"][0]["tools"][1]["schema"] = mail["input_schema"].clone();
            let entries = [other, name].map(|op| CatalogEntry {
                tool: op.into(),
                module: module.into(),
                op: op.into(),
            });

            let assigned =
                Provider::answering_each([(module, Ok(answer(vec![kept.clone(), mail.clone()])))]);
            let resolved = resolve(&assigned, &daemon, &entries);
            assert_eq!(names(&resolved), [other, name]);
            assert!(resolved.gaps.is_empty());
            let served = &resolved.catalog[1];
            for member in ["input_schema", "result_format", "capabilities"] {
                assert_eq!(served[member], mail[member], "{name} {member}");
            }

            let unassigned = Provider::answering_each([(module, Ok(answer(vec![kept])))]);
            let resolved = resolve(&unassigned, &daemon, &entries);
            assert_eq!(names(&resolved), [other]);
            assert_eq!(gap(&resolved).tools, [name]);
            assert_eq!(
                gap(&resolved).problem,
                format!("its tool.catalog does not list {name}")
            );
        }
    }

    #[test]
    fn an_unreadable_provider_is_dropped_while_another_provider_still_resolves() {
        // Run routes advertise tool-result/v1 and held-reply/v1, so even legacy
        // providers must disclose each result_format: an unreadable one has
        // every entry dropped rather than a guessed format.
        let provider = Provider::answering_each([
            ("mock", Err(WireError::TimedOut("offline".into()))),
            (
                "other",
                Ok(answer(vec![tool("read", Some(json!(["codemode"])))])),
            ),
        ]);
        let daemon = json!({"modules":[
            provider_module("mock", &[LEGACY_RUN_SCOPES_CAPABILITY]),
            provider_module("other", &[CALL_MODES_CAPABILITY]),
        ]});
        let resolved = resolve(
            &provider,
            &daemon,
            &[entry("read"), module_entry("other", "read"), entry("write")],
        );
        assert_eq!(names(&resolved), ["other_read"]);
        let dropped = gap(&resolved);
        assert_eq!(dropped.reason, RefusalReason::CatalogUnreadable);
        assert_eq!(dropped.reason.code(), "catalog_unreadable");
        assert_eq!(dropped.module, "mock");
        assert_eq!(dropped.tools, ["mock_read", "mock_write"]);
        // A timeout may clear up, so the message says a retry may succeed.
        assert!(dropped.message().contains("retrying the run may succeed"));
        assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
    }

    #[test]
    fn only_a_recoverable_catalog_read_failure_suggests_retrying_the_run() {
        let refused = |code: &str| WireError::Refused {
            code: code.into(),
            message: "refused".into(),
        };
        for (failure, recoverable) in [
            (WireError::TimedOut("no reply".into()), true),
            (WireError::Unknown("connection lost".into()), true),
            (refused("module_reloading"), true),
            (refused("scope_not_synced"), true),
            (refused("principal_denied"), false),
            // Clears once the head has a live route to the provider.
            (refused("run_parent_unavailable"), true),
            (WireError::Unreadable("garbled".into()), false),
        ] {
            assert_eq!(
                catalog_read_may_recover(&failure),
                recoverable,
                "{failure:?}"
            );
            let provider = Provider::answering(Err(failure.clone()));
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read")],
            );
            let dropped = gap(&resolved);
            assert_eq!(dropped.reason, RefusalReason::CatalogUnreadable);
            assert_eq!(
                dropped.message().contains("retrying the run may succeed"),
                recoverable,
                "{failure:?}: {}",
                dropped.message()
            );
        }
    }

    #[test]
    fn a_refused_catalog_read_has_a_plain_warning() {
        let code = "invalid_request";
        let message = "broca does not serve this route target";
        for failure in [
            WireError::Refused {
                code: code.into(),
                message: message.into(),
            },
            WireError::RefusedDetails {
                code: code.into(),
                message: message.into(),
                detail: json!({"route":"tool.catalog"}),
            },
        ] {
            let provider = Provider::answering(Err(failure));
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read")],
            );
            assert_eq!(
                gap(&resolved).message(),
                "codemode can't use mock_read from provider mock: its tool.catalog could not be read for this run: refused (invalid_request): broca does not serve this route target"
            );
        }
    }

    #[test]
    fn catalog_refusal_keeps_the_reason_when_only_causes_cross_the_limit() {
        let provider = Provider::answering(Err(WireError::RefusedDetails {
            code: "codemode_chat_unavailable".into(),
            message: "unavailable".into(),
            detail: json!({"reason":"pending","causes":[{"name":"x".repeat(1024)}]}),
        }));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read")],
        );
        assert_eq!(gap(&resolved).detail, Some(json!({"reason":"pending"})));
    }

    #[test]
    fn catalog_refusal_details_are_bounded_without_changing_the_object() {
        for (detail, kept, suffix) in [
            (
                json!({"reason":"parent_pending","extra":[1,2]}),
                true,
                " (reason: parent_pending)",
            ),
            (json!({"padding":"x".repeat(1010)}), true, ""),
            (json!({"padding":"x".repeat(1011)}), false, ""),
            (json!({"reason":"x".repeat(128)}), true, "reason"),
            (json!({"reason":"x".repeat(129)}), true, ""),
            (json!({"reason":"bad\nreason"}), true, ""),
            (json!({"reason":42}), true, ""),
            (json!(["not an object"]), false, ""),
        ] {
            let provider = Provider::answering(Err(WireError::RefusedDetails {
                code: "codemode_chat_unavailable".into(),
                message: "unavailable".into(),
                detail: detail.clone(),
            }));
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read")],
            );
            let dropped = gap(&resolved);
            assert_eq!(dropped.detail, kept.then_some(detail));
            let message = dropped.message();
            if suffix == "reason" {
                assert!(message.ends_with(&format!(" (reason: {})", "x".repeat(128))));
            } else {
                assert_eq!(
                    message,
                    format!(
                        "codemode can't use mock_read from provider mock: its tool.catalog could not be read for this run: refused (codemode_chat_unavailable): unavailable{suffix}"
                    )
                );
            }
        }
    }

    /// In a worker run the daemon refuses to bind a provider that does not
    /// declare `worker-runs/v1`. Its tools stay named in the run, each
    /// carrying the daemon's refusal for the program to see when it calls
    /// them, while other providers still resolve.
    #[test]
    fn a_run_unsupported_refusal_is_kept_for_each_of_the_providers_tools() {
        let message = "mock does not declare worker-runs/v1";
        let provider = Provider::answering_each([
            (
                "mock",
                Err(WireError::Refused {
                    code: TARGET_AGENT_RUN_UNSUPPORTED.into(),
                    message: message.into(),
                }),
            ),
            (
                "other",
                Ok(answer(vec![tool("read", Some(json!(["codemode"])))])),
            ),
        ]);
        let modules = json!({"modules":[
            provider_module("mock", &[CALL_MODES_CAPABILITY]),
            provider_module("other", &[CALL_MODES_CAPABILITY]),
        ]});
        let resolved = resolve(
            &provider,
            &modules,
            &[entry("read"), module_entry("other", "read"), entry("write")],
        );
        assert_eq!(names(&resolved), ["other_read"]);
        let dropped = gap(&resolved);
        assert_eq!(dropped.reason, RefusalReason::RunUnsupported);
        assert_eq!(dropped.reason.code(), "target_agent_run_unsupported");
        assert_eq!(dropped.tools, ["mock_read", "mock_write"]);
        assert_eq!(
            dropped.refusal,
            Some(ProviderRefusal {
                code: "target_agent_run_unsupported".into(),
                message: message.into(),
            })
        );
        assert!(!dropped.message().contains("retrying the run may succeed"));
        // Any other refusal keeps no refusal for the program.
        let provider = Provider::answering(Err(WireError::Refused {
            code: "principal_denied".into(),
            message: "no".into(),
        }));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read")],
        );
        assert_eq!(gap(&resolved).reason, RefusalReason::CatalogUnreadable);
        assert_eq!(gap(&resolved).refusal, None);
    }

    #[test]
    fn a_readable_legacy_catalog_does_not_require_per_tool_mode_opt_in() {
        let provider =
            Provider::answering(Ok(answer(vec![tool("read", None), tool("write", None)])));
        let resolved = resolve(
            &provider,
            &daemon(&[LEGACY_RUN_SCOPES_CAPABILITY]),
            &[entry("read"), entry("write")],
        );
        assert_eq!(names(&resolved), ["mock_read", "mock_write"]);
        assert!(
            resolved
                .catalog
                .as_array()
                .unwrap()
                .iter()
                .all(|tool| tool.get("result_format").is_none())
        );
    }

    #[test]
    fn undeclared_tools_and_providers_are_dropped_while_declared_tools_resolve() {
        let provider =
            Provider::answering(Ok(answer(vec![tool("read", Some(json!(["codemode"])))])));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[
                entry("read"),
                entry("board"),
                module_entry("prefrontal", "work"),
                entry("delete"),
            ],
        );
        assert_eq!(names(&resolved), ["mock_read"]);
        assert_eq!(resolved.gaps.len(), 2, "{:?}", resolved.gaps);
        assert!(
            resolved
                .gaps
                .iter()
                .all(|gap| gap.reason == RefusalReason::NotDeclared)
        );
        assert_eq!(resolved.gaps[0].tools, ["mock_board", "mock_delete"]);
        assert_eq!(resolved.gaps[1].module, "prefrontal");
        assert_eq!(resolved.gaps[1].tools, ["prefrontal_work"]);
        assert_eq!(resolved.gaps[0].reason.code(), "tool_not_declared");
    }

    #[test]
    fn a_provider_declaring_neither_capability_is_dropped_unread() {
        let provider =
            Provider::answering(Ok(answer(vec![tool("read", Some(json!(["codemode"])))])));
        let resolved = resolve(
            &provider,
            &daemon(&["flow-scopes/v1"]),
            &[entry("read"), entry("write")],
        );
        assert!(names(&resolved).is_empty());
        let dropped = gap(&resolved);
        assert_eq!(dropped.reason, RefusalReason::NotOptedIn);
        assert_eq!(dropped.reason.code(), "provider_not_opted_in");
        assert_eq!(dropped.tools, ["mock_read", "mock_write"]);
        assert!(provider.calls().is_empty(), "no catalog read");
    }

    #[test]
    fn an_invalid_answer_drops_every_entry_from_its_provider() {
        for modes in [
            json!([]),
            json!(["codemode", "codemode"]),
            json!(["codemode", "someday"]),
        ] {
            // The invalid list is on another tool: it still invalidates the
            // whole answer.
            let provider = Provider::answering(Ok(answer(vec![
                tool("read", Some(json!(["codemode"]))),
                tool("write", Some(modes.clone())),
            ])));
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read")],
            );
            assert!(names(&resolved).is_empty(), "{modes}");
            let dropped = gap(&resolved);
            assert_eq!(dropped.reason, RefusalReason::InvalidAnswer, "{modes}");
            assert_eq!(dropped.reason.code(), "invalid_answer");
            assert!(
                dropped.problem.contains("write modes"),
                "{}",
                dropped.problem
            );
        }
        // `write` is listed twice. `read` was usable before that was seen,
        // and is dropped with it.
        let twice = Provider::answering(Ok(answer(vec![
            tool("read", Some(json!(["codemode"]))),
            tool("write", Some(json!(["codemode"]))),
            tool("write", Some(json!(["codemode"]))),
        ])));
        let resolved = resolve(
            &twice,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("read"), entry("write")],
        );
        assert!(names(&resolved).is_empty());
        assert_eq!(gap(&resolved).reason, RefusalReason::InvalidAnswer);
        assert_eq!(gap(&resolved).tools, ["mock_read", "mock_write"]);
    }

    #[test]
    fn an_unreadable_catalog_is_dropped_and_never_admitted() {
        for failure in [
            Err(WireError::TimedOut("no reply".into())),
            Err(WireError::Unknown("route closed".into())),
            // `modes` must be a list of strings; this does not decode.
            Ok(answer(vec![tool("read", Some(json!("codemode")))])),
        ] {
            let provider = Provider::answering(failure.clone());
            let resolved = resolve(
                &provider,
                &daemon(&[CALL_MODES_CAPABILITY]),
                &[entry("read")],
            );
            assert!(names(&resolved).is_empty(), "{failure:?}");
            assert_eq!(
                gap(&resolved).reason,
                RefusalReason::CatalogUnreadable,
                "{failure:?}"
            );
            assert_eq!(gap(&resolved).tools, ["mock_read"]);
        }
    }

    /// A recursive codemode entry, or a tool the daemon declares twice, still
    /// fails the whole catalog. Undeclared providers and tools are dropped
    /// instead (see `undeclared_tools_and_providers_are_dropped_while_declared_tools_resolve`).
    #[test]
    fn recursive_or_ambiguous_entries_still_fail_the_whole_catalog() {
        let provider =
            Provider::answering(Ok(answer(vec![tool("read", Some(json!(["codemode"])))])));
        let mut ambiguous = daemon(&[CALL_MODES_CAPABILITY]);
        let duplicate = ambiguous["modules"][0]["roles"][0].clone();
        ambiguous["modules"][0]["roles"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        let recursive = CatalogEntry {
            tool: "codemode".into(),
            module: "basal".into(),
            op: "codemode".into(),
        };
        for (daemon, bad) in [
            (daemon(&[CALL_MODES_CAPABILITY]), recursive),
            (ambiguous, entry("read")),
        ] {
            // An unreadable provider listed first does not hide the invalid
            // entry after it.
            let unreadable = Provider::answering(Err(WireError::TimedOut("offline".into())));
            for provider in [&provider, &unreadable] {
                let result = read_catalog(provider, &daemon, &[entry("read"), bad.clone()]);
                assert!(result.is_err(), "{bad:?}: {result:?}");
            }
        }
    }

    /// A `tool.catalog` entry for a plugin tool, as a provider serving an
    /// MCP server's tools lists it: a `plugin:` capability tag, both call
    /// modes, and the input schema the server gave.
    fn plugin_tool(name: &str) -> Value {
        let mut tool = tool(name, Some(json!(["classic", "codemode"])));
        tool["capabilities"] = json!(["plugin:cortexkit.linear/v1"]);
        tool["input_schema"] = json!({"type":"object",
            "properties":{"title":{"type":"string"}},"required":["title"]});
        tool
    }

    /// A provider declaring call modes and dynamic catalogs, whose manifest
    /// names only `read` and `write`.
    fn dynamic_daemon() -> Value {
        daemon(&[CALL_MODES_CAPABILITY, TOOL_CATALOG_DYNAMIC_CAPABILITY])
    }

    #[test]
    fn a_dynamic_providers_plugin_tool_is_admitted_with_the_answers_schema() {
        let provider = Provider::answering(Ok(answer(vec![
            tool("read", Some(json!(["codemode"]))),
            plugin_tool("linear_create_issue"),
        ])));
        let resolved = resolve(
            &provider,
            &dynamic_daemon(),
            &[entry("read"), entry("linear_create_issue")],
        );
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        assert_eq!(names(&resolved), ["mock_read", "mock_linear_create_issue"]);
        assert_eq!(
            resolved.catalog[1],
            json!({"name":"mock_linear_create_issue","module":"mock","op":"linear_create_issue",
                "input_schema":plugin_tool("linear_create_issue")["input_schema"],
                "capabilities":["plugin:cortexkit.linear/v1"]})
        );
        // One catalog read serves both entries.
        assert_eq!(provider.calls(), ["role.describe", "tool.catalog"]);
    }

    #[test]
    fn a_name_missing_from_a_dynamic_providers_answer_is_a_gap() {
        let provider = Provider::answering(Ok(answer(vec![
            tool("read", Some(json!(["codemode"]))),
            plugin_tool("linear_create_issue"),
        ])));
        let resolved = resolve(
            &provider,
            &dynamic_daemon(),
            &[entry("read"), entry("linear_delete_issue")],
        );
        assert_eq!(names(&resolved), ["mock_read"]);
        let gap = gap(&resolved);
        assert_eq!(gap.reason, RefusalReason::NotDeclared);
        assert_eq!(gap.tools, ["mock_linear_delete_issue"]);
        assert_eq!(
            gap.problem,
            "its tool.catalog lists no plugin tool named linear_delete_issue"
        );
    }

    #[test]
    fn a_listed_tool_without_a_plugin_tag_is_a_gap() {
        // No tag at all, an unrelated tag, and a namespace that only starts
        // with the word plugin.
        for tags in [
            json!([]),
            json!(["code.read/v1"]),
            json!(["pluginx:cortexkit.linear/v1"]),
        ] {
            let mut untagged = plugin_tool("linear_create_issue");
            untagged["capabilities"] = tags.clone();
            let provider = Provider::answering(Ok(answer(vec![untagged])));
            let resolved = resolve(
                &provider,
                &dynamic_daemon(),
                &[entry("linear_create_issue")],
            );
            assert!(names(&resolved).is_empty(), "{tags}");
            assert_eq!(gap(&resolved).reason, RefusalReason::NotDeclared, "{tags}");
            assert_eq!(
                gap(&resolved).problem,
                "its tool.catalog lists no plugin tool named linear_create_issue"
            );
        }
    }

    /// The legacy capability serves every tool without reading `modes`; a
    /// plugin tool still needs `codemode` in its own `modes`.
    #[test]
    fn a_plugin_tool_must_list_codemode_even_from_a_legacy_provider() {
        for capability in [CALL_MODES_CAPABILITY, LEGACY_RUN_SCOPES_CAPABILITY] {
            let mut classic = plugin_tool("linear_create_issue");
            classic.as_object_mut().unwrap().remove("modes");
            let provider = Provider::answering(Ok(answer(vec![classic])));
            let resolved = resolve(
                &provider,
                &daemon(&[capability, TOOL_CATALOG_DYNAMIC_CAPABILITY]),
                &[entry("linear_create_issue")],
            );
            assert!(names(&resolved).is_empty(), "{capability}");
            assert_eq!(
                gap(&resolved).reason,
                RefusalReason::ModeNotServed,
                "{capability}"
            );
        }
    }

    #[test]
    fn a_provider_without_the_dynamic_capability_keeps_the_manifest_gap() {
        let provider = Provider::answering(Ok(answer(vec![plugin_tool("linear_create_issue")])));
        let resolved = resolve(
            &provider,
            &daemon(&[CALL_MODES_CAPABILITY]),
            &[entry("linear_create_issue")],
        );
        assert!(names(&resolved).is_empty());
        assert_eq!(gap(&resolved).reason, RefusalReason::NotDeclared);
        assert_eq!(
            gap(&resolved).problem,
            "its daemon manifest doesn't declare them"
        );
        // The manifest check comes first, so the provider is never read.
        assert!(provider.calls().is_empty());
    }

    #[test]
    fn a_static_tool_of_a_dynamic_provider_keeps_the_manifest_schema() {
        let manifest_schema = json!({"type":"object","properties":{"path":{"type":"string"}}});
        let mut daemon = dynamic_daemon();
        daemon["modules"][0]["roles"][0]["tools"][0]["schema"] = manifest_schema.clone();
        // The answer tags the static tool as a plugin tool too and gives it
        // another schema; the manifest's still wins.
        let provider = Provider::answering(Ok(answer(vec![plugin_tool("read")])));
        let resolved = resolve(&provider, &daemon, &[entry("read")]);
        assert!(resolved.gaps.is_empty(), "{:?}", resolved.gaps);
        assert_eq!(names(&resolved), ["mock_read"]);
        assert_eq!(resolved.catalog[0]["input_schema"], manifest_schema);
    }
}
