//! Ordered admission checks for one-attempt codemode runs.
//!
//! Only a newly committed, running row grants a start token. Repeated ids,
//! refusals and runs already at their deadline cannot register a scope or
//! start a worker. The caller consumes the token after this transaction ends.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use basal_host::flow_scope::{FlowScope, RegisteredScope};
use basal_host::{Host, ScopeStatus};
use basal_proto::{MAX_NAME_BYTES, MAX_SCRIPT_BYTES};
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subc_protocol::Principal;

use super::abilities::{self, AbilityNames};
use super::catalog::{InputSchema, catalog_digest, compile_input_schema};
use super::names::{Claim, group_claims, program_name};
use super::start_times::StartTimes;
use super::step_hooks::{Checks, HookPlan};
use super::store::{self, Budget, Lookup, NewRun, RunError, RunRecord, Status, Terminal};
use crate::clock::Clock;
use crate::error::{CoreError, Result};
use crate::exchanged_requests;
use crate::store::Store;

pub const MAX_DESCRIPTION_BYTES: usize = 1_024;
const LINE_BREAKS: [char; 4] = ['\n', '\r', '\u{2028}', '\u{2029}'];
// The refusal of a longer program names this limit.
const _: () = assert!(MAX_SCRIPT_BYTES == 1024 * 1024);
pub const MAX_AGENT_RUNS: u64 = 2;
pub const MAX_BASAL_RUNS: u64 = 16;

const TOOL_CATALOG: &str = "the daemon's tool catalog";
const MIN_INTEGER_LIMIT: i64 = 1;
const MAX_WALL_MS: i64 = basal_host::run_scope::WALL_MS;
const MAX_TOOL_CALLS: i64 = 200;
const MAX_OUTPUT_BYTES: i64 = 65_536;
const MIN_MODEL_COST_USD: i64 = 0;
const MAX_MODEL_COST_USD: f64 = crate::classify_cost::DEFAULT_USD;

/// Codemode's advertised limits, using the same bounds as admission.
pub fn limits_schema() -> Value {
    let integer = |maximum| json!({"type":"integer","minimum":MIN_INTEGER_LIMIT,"maximum":maximum});
    json!({"type":"object","properties":{
        "wall_ms":integer(MAX_WALL_MS),
        "tool_calls":integer(MAX_TOOL_CALLS),
        "output_bytes":integer(MAX_OUTPUT_BYTES),
        "model_cost_usd":{"type":"number","minimum":MIN_MODEL_COST_USD,"maximum":MAX_MODEL_COST_USD}
    },"additionalProperties":false})
}

/// The admission caller's operating system. Scope and budget checks are the
/// same on every supported platform; worker confinement is checked at launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Unix,
    Windows,
}

impl Platform {
    pub fn current() -> Self {
        if cfg!(windows) {
            Self::Windows
        } else {
            Self::Unix
        }
    }
}

/// Budgets for one codemode run's wall time, tool calls and captured output.
/// These never change the budgets used by approved flow activations.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wall_ms: Option<i64>,
    pub tool_calls: u64,
    pub output_bytes: u64,
    #[serde(default = "default_model_cost")]
    pub model_cost_usd: f64,
}

fn default_model_cost() -> f64 {
    MAX_MODEL_COST_USD
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            wall_ms: Some(MAX_WALL_MS),
            tool_calls: MAX_TOOL_CALLS as u64,
            output_bytes: MAX_OUTPUT_BYTES as u64,
            model_cost_usd: default_model_cost(),
        }
    }
}

/// A catalog tool with its compiled input validator. Invalid schemas are
/// dropped before any worker can call the tool.
#[derive(Debug)]
pub struct Tool {
    pub module: String,
    pub op: String,
    /// The catalog spelling before mapping, if different from the program name.
    pub(super) original_name: Option<String>,
    pub input_schema: InputSchema,
    pub result_format: Option<cortexkit_role_tool_provider::result::ResultFormat>,
    pub classify_cost: bool,
    pub routes: Option<Arc<ToolRoutes>>,
}

impl Tool {
    pub(super) fn dispatch(
        &self,
        input: Value,
    ) -> std::result::Result<(String, Value, Option<ToolRoute>), String> {
        if let Some(routes) = &self.routes
            && let Some(value) = input.get(&routes.argument)
        {
            return routes
                .dispatch(&self.module, &input)
                .map_err(|_| routes.unknown_value_text(value));
        }
        Ok((self.module.clone(), input, None))
    }

    fn targets(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.module.as_str()).chain(
            self.routes
                .iter()
                .flat_map(|routes| routes.values.iter().map(|value| value.provider.as_str())),
        )
    }
}

/// A tool core put in the run's catalog that basal dropped because its
/// provider does not serve it in codemode or its catalog entry could not be used.
/// The program can still call the exact name; the call rejects with
/// `tool_unavailable`, naming the provider and the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable {
    pub module: String,
    /// A provider refusal code or the reason its catalog entry was dropped.
    pub reason: String,
    pub message: String,
    /// When set, a call rejects with this refusal's own code and message
    /// instead of `tool_unavailable`: the daemon refused to bind the provider
    /// on the run's scope, and the program should see that refusal as sent.
    pub refusal: Option<basal_host::run_scope::ProviderRefusal>,
}

/// Permission to register `codemode:<run_id>` and start its fresh worker.
/// This is deliberately not cloneable: duplicate admits never get a token.
#[derive(Debug)]
pub struct Start {
    pub scope: RegisteredScope,
    /// Core's catalog preset for the run, keyed by the provider modules whose
    /// tool calls carry it: only providers whose preset-less catalog answer
    /// lists that preset. A call to any other provider names none, which
    /// selects that provider's default variant. Empty when core chose no
    /// preset.
    pub presets: BTreeMap<String, String>,
    pub tools: BTreeMap<String, Tool>,
    /// Dropped tools by name, never also in `tools`.
    pub unavailable: BTreeMap<String, Unavailable>,
    /// Provider reasons for absent names, kept in the parent for terminal errors.
    pub(super) removed: BTreeMap<String, String>,
    pub(super) abilities: AbilityNames,
    /// The plugins to ask about the program's tool calls, if there are any.
    /// In memory only, because their parameters can hold secrets.
    pub(super) checks: Option<Arc<Checks>>,
    pub limits: Limits,
    pub wall_deadline_ms: i64,
    pub(super) times: StartTimes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
    pub field: Option<&'static str>,
    pub capacity: Option<Capacity>,
    pub origin: RefusalOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalOrigin {
    Ordinary,
    RestoredProgram,
    ExchangedRequest,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            field: None,
            capacity: None,
            origin: RefusalOrigin::Ordinary,
        }
    }

    fn busy(owner: store::RunOwner<'_>, own: u64, total: u64) -> Option<Self> {
        let capacity = if own >= MAX_AGENT_RUNS {
            Capacity {
                scope: match owner {
                    store::RunOwner::Agent(_) => "agent",
                    store::RunOwner::Worker(_) => "worker",
                },
                limit: MAX_AGENT_RUNS,
                running: own,
            }
        } else if total >= MAX_BASAL_RUNS {
            Capacity {
                scope: "basal",
                limit: MAX_BASAL_RUNS,
                running: total,
            }
        } else {
            return None;
        };
        Some(Self {
            capacity: Some(capacity),
            ..Self::new("busy", "codemode concurrency limit reached")
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capacity {
    pub scope: &'static str,
    pub limit: u64,
    pub running: u64,
}

#[derive(Debug)]
pub enum Admission {
    Existing(Box<RunRecord>),
    Admitted {
        run: Box<RunRecord>,
        /// Absent when the absolute deadline has elapsed at admission: the row
        /// is already terminal and must not register a scope or start a worker.
        start: Option<Box<Start>>,
    },
    Refused(Refusal),
}

type Checked<T> = std::result::Result<T, Refusal>;

/// Accepts raw operation arguments so earlier checks precede decoding later
/// fields, including on a repeat whose new arguments are entirely invalid.
/// Known ids return through a read-only lookup. Scope attestation and schema
/// compilation run without a write lock so they cannot stall flow writes.
/// An immediate transaction rechecks the id, counts concurrency and inserts;
/// only its winner returns a start token, and only after commit.
pub fn admit(
    store: &Store,
    host: &dyn Host,
    clock: &Clock,
    _platform: Platform,
    request: &Value,
) -> Result<Admission> {
    store::check_restore_binding(store)?;
    let times = StartTimes::since(Instant::now());
    if let Some(run_id) = request.get("run_id").and_then(Value::as_str)
        && let Some(known) = store.read(|conn| known(conn, run_id))?
    {
        return Ok(known);
    }
    let checked = (|| {
        let scope = scope_shape(request)?;
        let agent_id = attest(host, &scope, request, None)?;
        // This path admits agent runs only, so it needs the agent's id too.
        request
            .get("agent_id")
            .and_then(Value::as_str)
            .ok_or_else(|| Refusal::new("invalid_request", "invalid codemode request fields"))?;
        let fields = request_fields(request)?;
        let limits = limits(request.get("limits"))?;
        let catalog = catalog(fields.catalog, &[])?;
        Ok((scope, agent_id, fields, limits, catalog))
    })();
    let (scope, agent_id, fields, limits, catalog) = match checked {
        Ok(checked) => checked,
        Err(refusal) => return Ok(Admission::Refused(refusal)),
    };
    let catalog_text = catalog.callable.to_string();
    let digest =
        catalog_digest(&catalog.callable).map_err(|e| CoreError::Invalid(e.to_string()))?;
    let limits_text =
        serde_json::to_string(&limits).map_err(|e| CoreError::Invalid(e.to_string()))?;
    let scope_text =
        serde_json::to_string(&scope).map_err(|e| CoreError::Invalid(e.to_string()))?;
    store.write(|tx| {
        // Another caller may have admitted or pruned this id while the daemon
        // was describing its scope. That caller's stored payload takes priority.
        if let Some(known) = known(tx, fields.run_id)? {
            return Ok(known);
        }
        let owner = store::RunOwner::Agent(&agent_id);
        let (own, total) = store::running_counts(tx, owner)?;
        if let Some(busy) = Refusal::busy(owner, own, total) {
            return Ok(Admission::Refused(busy));
        }
        let admitted_at = clock.now_ms();
        let wall_deadline_ms = limits.wall_ms.map_or(fields.deadline_ms, |wall| {
            fields.deadline_ms.min(admitted_at.saturating_add(wall))
        });
        let ended = (admitted_at >= fields.deadline_ms).then(|| Terminal {
            status: Status::BudgetExhausted(Budget::Wall),
            value: None,
            value_head: None,
            error: Some(RunError {
                code: "budget_exhausted:wall".into(),
                message: "the run's deadline has already elapsed".into(),
            }),
            output: String::new(),
            warnings: serde_json::to_string(&catalog.warnings).unwrap(),
        });
        let new = NewRun {
            run_id: fields.run_id,
            agent_id: &agent_id,
            program: fields.program,
            catalog: &catalog_text,
            catalog_digest: &digest,
            description: fields.description,
            limits: &limits_text,
            scope: &scope_text,
            deadline_ms: fields.deadline_ms,
            admitted_at,
        };
        if !store::insert_run(tx, &new, ended.as_ref())? {
            return Err(CoreError::Corrupt(
                "admission lost its transaction's run id".into(),
            ));
        }
        if ended.is_none() {
            tx.execute(
                "UPDATE codemode_runs SET warnings=?2 WHERE run_id=?1",
                rusqlite::params![
                    fields.run_id,
                    serde_json::to_string(&catalog.warnings).unwrap()
                ],
            )?;
        }
        let Lookup::Found(run) = store::lookup(tx, fields.run_id)? else {
            return Err(CoreError::Corrupt("admitted run is missing".into()));
        };
        let start = ended.is_none().then(|| {
            Box::new(Start {
                scope: RegisteredScope {
                    selector: scope,
                    targets: catalog
                        .tools
                        .values()
                        .map(|tool| tool.module.clone())
                        .collect(),
                },
                presets: BTreeMap::new(),
                tools: catalog.tools,
                unavailable: catalog.unavailable,
                removed: BTreeMap::new(),
                abilities: AbilityNames::default(),
                checks: None,
                limits,
                wall_deadline_ms,
                times: times.clone(),
            })
        });
        Ok(Admission::Admitted { run, start })
    })
}

fn known(conn: &Connection, run_id: &str) -> Result<Option<Admission>> {
    if store::is_restored_program(conn, run_id)? {
        return Ok(Some(Admission::Refused(restored_run())));
    }
    retained_run(conn, run_id)
}

fn retained_run(conn: &Connection, run_id: &str) -> Result<Option<Admission>> {
    Ok(match store::lookup(conn, run_id)? {
        Lookup::Found(run) => Some(Admission::Existing(run)),
        Lookup::Pruned => Some(unknown_run()),
        Lookup::Unknown => None,
    })
}

fn unknown_run() -> Admission {
    Admission::Refused(Refusal::new("unknown_run", "the run was pruned"))
}

fn restored_run() -> Refusal {
    Refusal {
        origin: RefusalOrigin::RestoredProgram,
        ..Refusal::new("unknown_run", "the run was pruned")
    }
}

fn scope_shape(request: &Value) -> Checked<FlowScope> {
    let scope: FlowScope =
        serde_json::from_value(request.get("scope").cloned().unwrap_or(Value::Null))
            .map_err(|e| Refusal::new("no_scope", format!("invalid scope selector: {e}")))?;
    if !matches!(scope.owner, Principal::Reserved { .. }) || scope.scope_ref.trim().is_empty() {
        return Err(Refusal::new("no_scope", "invalid scope selector"));
    }
    Ok(scope)
}

fn attest(
    host: &dyn Host,
    scope: &FlowScope,
    request: &Value,
    deadline_bounds: Option<(i64, i64)>,
) -> Checked<String> {
    let stamp = described_stamp(host, scope, deadline_bounds)?;
    let agent_id = stamp
        .attributes
        .agent_id
        .ok_or_else(|| Refusal::new("scope_mismatch", "scope has no attested agent identity"))?;
    // A record carries at most one of the two; a stamp naming both is not an
    // agent run's, whatever else it says.
    if stamp.attributes.on_behalf_of_agent.is_some() {
        return Err(Refusal::new(
            "scope_mismatch",
            "an agent run's scope also names an agent it works on behalf of",
        ));
    }
    // Missing or non-string agent_id and run_id request fields are rejected as
    // invalid_request by request_fields. Compare only string identities here
    // so invalid field types are not mislabeled as scope_mismatch. Mismatched
    // strings refuse before request-field, limit and catalog validation.
    if request
        .get("agent_id")
        .and_then(Value::as_str)
        .is_some_and(|id| id != agent_id)
    {
        return Err(Refusal::new(
            "scope_mismatch",
            "agent identity does not match the scope",
        ));
    }
    attest_run_id(stamp.attributes.run_id, request.get("run_id"))?;
    Ok(agent_id)
}

/// Attests a worker run's scope and returns the head it works for, which basal
/// records for display and audit only and never acts as. The scope must name
/// that head in `on_behalf_of_agent` and carry no `agent_id`, `delegates` or
/// `flow_id`; its parent must be the worker's own scope at the epoch the
/// worker called from; and its `run_id` must be this run's.
fn attest_worker(
    host: &dyn Host,
    scope: &FlowScope,
    run_id: &str,
    invoking: &basal_host::run_scope::Scope,
    deadline_bounds: Option<(i64, i64)>,
) -> Checked<String> {
    let stamp = described_stamp(host, scope, deadline_bounds)?;
    let attributes = &stamp.attributes;
    if attributes.agent_id.is_some() || attributes.delegates || attributes.flow_id.is_some() {
        return Err(Refusal::new(
            "scope_mismatch",
            "a worker run's scope carries an agent's identity",
        ));
    }
    let head = attributes
        .on_behalf_of_agent
        .clone()
        .filter(|head| !head.is_empty())
        .ok_or_else(|| {
            Refusal::new(
                "scope_mismatch",
                "a worker run's scope names no agent it works on behalf of",
            )
        })?;
    if !stamp.parent.as_ref().is_some_and(|parent| {
        matches!(&parent.owner, Principal::Reserved { module_id } if basal_host::core_identity::is_core_module(module_id))
            && parent.scope_ref == invoking.reference
            && parent.scope_epoch == invoking.epoch
    }) {
        return Err(Refusal::new(
            "scope_mismatch",
            "a worker run's scope is not a child of the scope that asked for it",
        ));
    }
    attest_run_id(attributes.run_id.clone(), Some(&Value::from(run_id)))?;
    Ok(head)
}

/// The live stamp the daemon describes for `scope`, refused unless it is the
/// requested owner, ref and epoch and its owner may set authority-bearing
/// attributes.
fn described_stamp(
    host: &dyn Host,
    scope: &FlowScope,
    deadline_bounds: Option<(i64, i64)>,
) -> Checked<subc_protocol::scope::ScopeStamp> {
    let description = host
        .scope_describe(&scope.owner, &scope.scope_ref)
        .map_err(|e| Refusal::new("no_scope", format!("scope cannot be attested: {e}")))?;
    if description.status != ScopeStatus::Live || description.scope_epoch != Some(scope.epoch) {
        return Err(Refusal::new(
            "no_scope",
            "scope is not live at the requested epoch",
        ));
    }
    let stamp = description
        .scope
        .ok_or_else(|| Refusal::new("no_scope", "scope description has no live stamp"))?;
    if stamp.owner != scope.owner
        || stamp.scope_ref != scope.scope_ref
        || stamp.scope_epoch != scope.epoch
        || !stamp.owner_authorized
    {
        return Err(Refusal::new(
            "scope_mismatch",
            "the daemon stamp does not attest the requested scope",
        ));
    }
    if let Some((requested, core_cap)) = deadline_bounds {
        log_stamp_deadline(stamp.expires_at_ms, requested, core_cap);
    }
    Ok(stamp)
}

/// The stamp must carry a `run_id`, equal to the requested one when the
/// request names it as a string.
fn attest_run_id(stamped: Option<String>, requested: Option<&Value>) -> Checked<()> {
    let run_id = stamped
        .ok_or_else(|| Refusal::new("scope_mismatch", "scope has no attested run identity"))?;
    if requested
        .and_then(Value::as_str)
        .is_some_and(|id| id != run_id)
    {
        return Err(Refusal::new(
            "scope_mismatch",
            "run identity does not match the scope",
        ));
    }
    Ok(())
}

fn log_stamp_deadline(expiry: Option<u64>, requested: i64, core_cap: i64) {
    match expiry {
        Some(expiry)
            if i128::from(expiry) < i128::from(requested)
                || i128::from(expiry) > i128::from(core_cap) =>
        {
            tracing::warn!(
                target: "codemode",
                stamp_expires_at_ms = expiry,
                requested_expires_at_ms = requested,
                core_expires_at_ms = core_cap,
                "run scope stamp deadline mismatch"
            );
        }
        None => {
            // SUBC daemons predating call modes omit ScopeStamp::expires_at_ms.
            // Basal still enforces the run's wall-time and person-wait limits.
            tracing::debug!(target: "codemode", "run scope stamp deadline absent");
        }
        Some(_) => {}
    }
}

struct Fields<'a> {
    run_id: &'a str,
    program: &'a str,
    catalog: &'a Value,
    deadline_ms: i64,
    description: Option<&'a str>,
}

/// An agent's description as it is stored: one line of at most
/// [`MAX_DESCRIPTION_BYTES`]. It only labels the program, so one that breaks
/// these rules is no reason to refuse the call.
fn label(description: &str) -> String {
    let line = description.replace("\r\n", " ").replace(LINE_BREAKS, " ");
    basal_proto::utf8_prefix(&line, MAX_DESCRIPTION_BYTES).to_owned()
}

fn request_fields(request: &Value) -> Checked<Fields<'_>> {
    let invalid = || Refusal::new("invalid_request", "invalid codemode request fields");
    let run_id = request
        .get("run_id")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let program = request
        .get("program")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let catalog = request.get("catalog").ok_or_else(invalid)?;
    let deadline_ms = request
        .get("deadline_ms")
        .and_then(Value::as_i64)
        .ok_or_else(invalid)?;
    let description = request
        .get("description")
        .map(|v| v.as_str().ok_or_else(invalid))
        .transpose()?;
    if program.len() > MAX_SCRIPT_BYTES
        || description.is_some_and(|s| s.len() > MAX_DESCRIPTION_BYTES || s.contains(LINE_BREAKS))
    {
        return Err(invalid());
    }
    Ok(Fields {
        run_id,
        program,
        catalog,
        deadline_ms,
        description,
    })
}

/// Whether a run's stored limits carry the [`READ_ON`](super::READ_ON) mark.
pub(super) fn caller_can_read_on(limits: &str) -> Result<bool> {
    let limits: Value =
        serde_json::from_str(limits).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    Ok(limits[super::READ_ON] == true)
}

fn limits(value: Option<&Value>) -> Checked<Limits> {
    let mut limits = Limits::default();
    let Some(value) = value else {
        return Ok(limits);
    };
    let invalid = |message| Refusal::new("invalid_limits", message);
    let shown = |value: &Value| {
        let text = value.to_string();
        let prefix = basal_proto::utf8_prefix(&text, 160);
        if prefix.len() == text.len() {
            text
        } else {
            format!("{prefix}…")
        }
    };
    let fields = value
        .as_object()
        .ok_or_else(|| invalid(format!("limits is {}; it must be an object.", shown(value))))?;
    for (key, value) in fields {
        if key == "model_cost_usd" {
            limits.model_cost_usd = value
                .as_f64()
                .filter(|n| (MIN_MODEL_COST_USD as f64..=MAX_MODEL_COST_USD).contains(n))
                .ok_or_else(|| {
                    invalid(format!(
                        "limits.{key} is {}; it must be a number from {MIN_MODEL_COST_USD} to {MAX_MODEL_COST_USD}.",
                        shown(value)
                    ))
                })?;
            continue;
        }
        let integer = |maximum| {
            value
                .as_i64()
                .filter(|n| (MIN_INTEGER_LIMIT..=maximum).contains(n))
                .ok_or_else(|| {
                    invalid(format!(
                        "limits.{key} is {}; it must be a whole number from {MIN_INTEGER_LIMIT} to {maximum}.",
                        shown(value)
                    ))
                })
        };
        match key.as_str() {
            "wall_ms" => limits.wall_ms = Some(integer(MAX_WALL_MS)?),
            "tool_calls" => limits.tool_calls = integer(MAX_TOOL_CALLS)? as u64,
            "output_bytes" => limits.output_bytes = integer(MAX_OUTPUT_BYTES)? as u64,
            _ => {
                let key: String = key.chars().take(128).flat_map(char::escape_debug).collect();
                return Err(invalid(format!(
                    "limits.{key} is not a limit. Limits are wall_ms, tool_calls, output_bytes and model_cost_usd."
                )));
            }
        }
    }
    Ok(limits)
}

#[derive(Debug, Default)]
struct Catalog {
    tools: BTreeMap<String, Tool>,
    unavailable: BTreeMap<String, Unavailable>,
    warnings: Vec<Value>,
    callable: Value,
    warned_duplicates: BTreeSet<String>,
}

impl Catalog {
    fn drop_entry(
        &mut self,
        name: Option<&str>,
        module: Option<&str>,
        index: usize,
        reason: &str,
        clash: Option<&[&str]>,
    ) {
        if clash.is_some() && !self.warned_duplicates.insert(name.unwrap().to_owned()) {
            return;
        }
        let tool = name.map_or_else(|| Value::from(index), Value::from);
        let label = name.map_or_else(|| index.to_string(), |name| format!("{name:?}"));
        let originals: BTreeSet<_> = clash.into_iter().flatten().copied().collect();
        let message = if originals.iter().any(|original| Some(*original) != name) {
            let originals = originals
                .iter()
                .map(|name| format!("{name:?}"))
                .collect::<Vec<_>>();
            format!(
                "Catalog entry {label} was dropped: {reason}; {} map to the same name.",
                originals.join(", ")
            )
        } else {
            format!("Catalog entry {label} was dropped: {reason}.")
        };
        let mut warning = serde_json::json!({
            "code":"tool_entry_invalid", "tool":tool, "reason":reason, "message":message
        });
        if let Some(module) = module {
            warning["module"] = Value::from(module);
        }
        self.warnings.push(warning);
        // Only safe identifiers reach the worker's namespace, including names
        // whose calls reject locally rather than routing to a provider.
        if let Some(name) = name.filter(|name| check_name(name).is_ok()) {
            self.unavailable.insert(
                name.to_owned(),
                Unavailable {
                    module: module.unwrap_or_default().to_owned(),
                    reason: reason.to_owned(),
                    message,
                    refusal: None,
                },
            );
        }
    }
}

fn catalog(value: &Value, gaps: &[basal_host::run_scope::CatalogGap]) -> Checked<Catalog> {
    let entries = value
        .as_array()
        .ok_or_else(|| Refusal::new("invalid_catalog", "catalog must be an array"))?;
    // Count claims before validating entries: even a malformed claim makes
    // routing that name ambiguous, including claims from unavailable providers.
    let claims = group_claims(
        entries
            .iter()
            .filter_map(|entry| entry.get("name").and_then(Value::as_str))
            .chain(
                gaps.iter()
                    .flat_map(|gap| gap.tools.iter().map(String::as_str)),
            ),
    );
    let mut catalog = Catalog::default();
    let mut callable = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let original = entry.get("name").and_then(Value::as_str);
        let mapped = original.map(program_name);
        let name = mapped.as_deref();
        let module = entry.get("module").and_then(Value::as_str);
        if let Some(name) = name
            && let Claim::Clash(originals) = &claims[name]
        {
            catalog.drop_entry(
                Some(name),
                module,
                index,
                "duplicate tool name",
                Some(originals),
            );
            continue;
        }
        let checked = (|| -> std::result::Result<Tool, String> {
            let fields = entry.as_object().ok_or("must be an object")?;
            if fields.len()
                != 4 + usize::from(fields.contains_key("result_format"))
                    + usize::from(fields.contains_key("capabilities"))
                || !["name", "input_schema", "module", "op"]
                    .iter()
                    .all(|k| fields.contains_key(*k))
            {
                return Err(
                    "expected name, input_schema, module, op and optional result_format".into(),
                );
            }
            let name = name.ok_or("name must be a string")?;
            check_name(name)?;
            let module = fields["module"]
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= MAX_NAME_BYTES)
                .ok_or("invalid module")?;
            let op = fields["op"]
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= MAX_NAME_BYTES)
                .ok_or("invalid op")?;
            let input_schema =
                compile_input_schema(&fields["input_schema"]).map_err(|e| e.to_string())?;
            let result_format = fields
                .get("result_format")
                .map(|format| {
                    format
                        .as_str()
                        .map(|format| {
                            cortexkit_role_tool_provider::result::ResultFormat::from(
                                format.to_owned(),
                            )
                        })
                        .ok_or("result_format must be a string")
                })
                .transpose()?;
            Ok(Tool {
                module: module.to_owned(),
                op: op.to_owned(),
                original_name: original
                    .filter(|original| *original != name)
                    .map(str::to_owned),
                input_schema,
                result_format,
                classify_cost: crate::classify_cost::is_model_tool(entry),
                routes: None,
            })
        })();
        match checked {
            Ok(tool) => {
                let name = name.unwrap();
                let mut issued = entry.clone();
                issued["name"] = Value::from(name);
                catalog.tools.insert(name.to_owned(), tool);
                callable.push(issued);
            }
            Err(reason) => catalog.drop_entry(name, module, index, &reason, None),
        }
    }
    unavailable_tools(gaps, &claims, &mut catalog);
    catalog.callable = Value::Array(callable);
    Ok(catalog)
}

/// The names a program may use for a tool: a JavaScript identifier that is
/// not one of the names the codemode prelude reserves.
fn check_name(name: &str) -> std::result::Result<(), &'static str> {
    if !valid_name(name) {
        return Err("invalid tool name");
    }
    if matches!(
        name,
        "__proto__" | "constructor" | "prototype" | "tools" | "console"
    ) {
        return Err("reserved tool name");
    }
    Ok(())
}

fn removed_reasons(
    catalog: &Catalog,
    notices: Vec<cortexkit_role_tool_provider::catalog::RemovedTool>,
) -> BTreeMap<String, String> {
    let mut reasons = BTreeMap::new();
    for notice in notices {
        let name = program_name(&notice.name);
        if check_name(&name).is_err()
            || catalog.tools.contains_key(name.as_ref())
            || catalog.unavailable.contains_key(name.as_ref())
            // The catalog reader rejects control characters and line breaks.
            // Reject direction controls too, so the quote cannot spoof its boundary.
            || notice.message.contains(['\u{061c}', '\u{200e}', '\u{200f}'])
            || notice.message.chars().any(|c| matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        {
            continue;
        }
        reasons.entry(name.into_owned()).or_insert(notice.message);
    }
    reasons
}

/// Unavailable providers' names must be safe and unambiguous too; a bad name
/// must not prevent unrelated tools from running.
fn unavailable_tools(
    gaps: &[basal_host::run_scope::CatalogGap],
    claims: &BTreeMap<String, Claim<&str>>,
    catalog: &mut Catalog,
) {
    for gap in gaps {
        let gap = program_gap(gap);
        for name in &gap.tools {
            if let Claim::Clash(originals) = &claims[name] {
                catalog.drop_entry(
                    Some(name),
                    Some(&gap.module),
                    0,
                    "duplicate tool name",
                    Some(originals),
                );
                continue;
            }
            if let Err(reason) = check_name(name) {
                catalog.drop_entry(Some(name), Some(&gap.module), 0, reason, None);
                continue;
            }
            catalog.unavailable.insert(
                name.clone(),
                Unavailable {
                    module: gap.module.clone(),
                    reason: gap.reason.code().into(),
                    message: gap.message(),
                    refusal: gap.refusal.clone(),
                },
            );
        }
    }
}

/// Gives the tools that core left out their names, so that a call to one ends
/// with core's own code and message. A tool that the program has keeps its
/// name.
fn omit_tools(omitted: Vec<basal_host::run_scope::OmittedTool>, catalog: &mut Catalog) {
    for tool in omitted {
        let name = program_name(&tool.tool);
        if check_name(&name).is_err()
            || catalog.tools.contains_key(name.as_ref())
            || catalog.unavailable.contains_key(name.as_ref())
        {
            continue;
        }
        catalog.unavailable.insert(
            name.into_owned(),
            Unavailable {
                module: tool.module,
                reason: tool.code.clone(),
                message: tool.message.clone(),
                refusal: Some(basal_host::run_scope::ProviderRefusal {
                    code: tool.code,
                    message: tool.message,
                }),
            },
        );
    }
}

/// Whom to ask about the program's tool calls, from the open reply. A program
/// doesn't start with a check that Basal can't read: leaving it out would let
/// through what it is there to stop.
fn checks(run_id: &str, step_hooks: Option<Value>) -> std::result::Result<Option<HookPlan>, Value> {
    let Some(step_hooks) = step_hooks else {
        return Ok(None);
    };
    let plan = HookPlan::decode(&step_hooks).map_err(|problem| {
        json!({"code":"step_hooks_unsupported","message":format!(
            "The program did not start, so nothing ran: a module checks this session's tool calls, and Basal can't read that check ({problem}). Trying again won't help until one of them is updated.")})
    })?;
    if plan.is_empty() {
        return Ok(None);
    }
    tracing::info!(
        run_id,
        providers = ?plan.providers(),
        subscriptions = plan.subscriptions(),
        "a program's tool calls are checked"
    );
    Ok(Some(plan))
}

fn program_gap(gap: &basal_host::run_scope::CatalogGap) -> basal_host::run_scope::CatalogGap {
    let mut gap = gap.clone();
    for name in &mut gap.tools {
        if let std::borrow::Cow::Owned(mapped) = program_name(name) {
            *name = mapped;
        }
    }
    gap
}

pub(super) fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_NAME_BYTES
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[cfg(test)]
#[path = "admission_tests.rs"]
mod tests;

/// basal-module builds this invocation from the principal and scope the daemon
/// records when binding the caller's codemode tool route. The caller's identity
/// and the invoking scope come only from that record; bind identity configures
/// provider harnesses and sessions, not authority. Program arguments supply
/// only code, a description and lower limits.
pub struct ToolInvocation<'a> {
    pub run_id: &'a str,
    pub caller: RunCaller<'a>,
    pub invoking_scope: basal_host::run_scope::Scope,
    pub carrier: &'a str,
    pub call_key: Option<&'a str>,
    pub record_scope: &'a str,
    pub custodian: &'a str,
    pub bind_identity: &'a subc_protocol::BindIdentity,
    /// Whether the definition the caller holds has `run_id`, so its replies
    /// may offer reading on. Kept with the run, because a late result can be
    /// rendered after a restart.
    pub read_on: bool,
    /// When the call arrived. Waiting for a free slot counts from here.
    pub asked_at: Instant,
    /// Checked in the insertion transaction so a cancellation while waiting
    /// for the store does not leave a run or carrier record behind.
    pub cancelled: &'a dyn Fn() -> bool,
}

/// Who asked for a codemode run, from the daemon's stamp on the invoking route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCaller<'a> {
    /// A head, by the `agent_id` its session scope carries. The run is an
    /// agent run and counts against that agent's cap.
    Agent(&'a str),
    /// A worker session, such as a mason or a sidekick session working for one,
    /// identified by its own scope (`ToolInvocation::invoking_scope`). Core
    /// decides whether it may open a run and which head the run works for. The
    /// run is a worker run: it counts against the worker's own cap, never the
    /// head's, and basal never acts as that head.
    Worker,
}

fn carrier_run(conn: &Connection, invocation: &ToolInvocation<'_>) -> Result<Option<String>> {
    let Some(key) = invocation.call_key else {
        return Ok(None);
    };
    Ok(conn
        .query_row(
            "SELECT run_id FROM codemode_tool_calls WHERE carrier=?1 AND call_key=?2",
            rusqlite::params![invocation.carrier, key],
            |row| row.get(0),
        )
        .optional()?)
}

fn key_collision() -> Admission {
    Admission::Refused(Refusal {
        field: Some("call_key"),
        ..Refusal::new(
            "invalid_request",
            "this carrier already used the key for another agent",
        )
    })
}

fn copied_key(conn: &Connection, run_id: &str, record: Option<&str>) -> Result<bool> {
    if store::is_restored_program(conn, run_id)? {
        return Ok(true);
    }
    match record.filter(|id| *id != run_id) {
        Some(other) => store::is_restored_program(conn, other),
        None => Ok(false),
    }
}

fn exchanged_tool_refusal(
    conn: &Connection,
    invocation: &ToolInvocation<'_>,
) -> Result<Option<Refusal>> {
    let Some(key) = invocation.call_key else {
        return Ok(None);
    };
    if !exchanged_requests::contains_program(
        conn,
        invocation.carrier,
        key,
        Some(invocation.run_id),
    )? {
        return Ok(None);
    }
    Ok(Some(Refusal {
        origin: RefusalOrigin::ExchangedRequest,
        ..Refusal::new(
            "outcome_unknown",
            "This program was accepted before Automations' data was exchanged in a restore. It isn't known how it ended. It won't be run again. Check where it was sent whether it took effect.",
        )
    }))
}

/// Refuse a cancelled request for a copied or exchanged program without
/// changing the program or recording the caller's attachment to it.
pub fn restored_tool_refusal(
    store: &Store,
    invocation: &ToolInvocation<'_>,
) -> Result<Option<Refusal>> {
    if invocation.call_key.is_none() {
        return Ok(None);
    }
    let has_restored_programs = store.restored_program_floor()?.is_some();
    store.read(|conn| {
        let record = carrier_run(conn, invocation)?;
        if has_restored_programs && copied_key(conn, invocation.run_id, record.as_deref())? {
            return Ok(Some(restored_run()));
        }
        if record.is_none()
            && retained_run(conn, invocation.run_id)?.is_none()
            && let Some(refusal) = exchanged_tool_refusal(conn, invocation)?
        {
            return Ok(Some(refusal));
        }
        Ok(None)
    })
}

fn known_tool(
    conn: &Connection,
    invocation: &ToolInvocation<'_>,
) -> Result<(bool, Option<Admission>)> {
    let record = carrier_run(conn, invocation)?;
    if copied_key(conn, invocation.run_id, record.as_deref())? {
        return Ok((record.is_some(), Some(Admission::Refused(restored_run()))));
    }
    if record.as_deref().is_some_and(|id| id != invocation.run_id) {
        return Ok((true, Some(key_collision())));
    }
    let known = retained_run(conn, invocation.run_id)?;
    if record.is_none() && known.is_none() {
        return Ok((
            false,
            exchanged_tool_refusal(conn, invocation)?.map(Admission::Refused),
        ));
    }
    Ok((record.is_some(), known))
}

fn attach_carrier(tx: &rusqlite::Transaction<'_>, invocation: &ToolInvocation<'_>) -> Result<()> {
    if let Some(key) = invocation.call_key {
        // A new record owes nothing until the foreground wait returns held.
        tx.execute(
            "INSERT OR IGNORE INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published)
             VALUES (?1,?2,?3,?4,?5,1)",
            rusqlite::params![
                invocation.carrier,
                key,
                invocation.run_id,
                invocation.record_scope,
                invocation.custodian
            ],
        )?;
    }
    Ok(())
}

/// Stores the scope core opened for a run and, for a worker run, the agent on
/// whose behalf it works. That agent is recorded for display and audit only,
/// and is never the run's identity.
fn record_scope(
    tx: &rusqlite::Transaction<'_>,
    run_id: &str,
    opened: &basal_host::run_scope::Opened,
    on_behalf_of_agent: Option<&str>,
) -> Result<()> {
    tx.execute(
        "UPDATE codemode_scopes SET opened=?2 WHERE run_id=?1",
        rusqlite::params![run_id, serde_json::to_string(opened).unwrap()],
    )?;
    if let Some(head) = on_behalf_of_agent {
        tx.execute(
            "UPDATE codemode_runs SET on_behalf_of_agent=?2 WHERE run_id=?1 AND status='running'",
            rusqlite::params![run_id, head],
        )?;
    }
    Ok(())
}

pub fn admit_tool(
    store: &Store,
    host: &dyn Host,
    transport: &dyn basal_host::transport::Transport,
    clock: &Clock,
    invocation: &ToolInvocation<'_>,
    arguments: &Value,
    on_admitted: impl FnOnce(Option<&str>),
) -> Result<Admission> {
    use basal_host::run_scope;
    use serde_json::json;
    store::check_restore_binding(store)?;
    let (attached, existing) = store.read(|conn| known_tool(conn, invocation))?;
    if let Some(existing) = existing {
        if matches!(existing, Admission::Existing(_)) && invocation.call_key.is_some() && !attached
        {
            return store.write(|tx| {
                let existing = known_tool(tx, invocation)?.1.unwrap_or(existing);
                if matches!(existing, Admission::Existing(_)) {
                    attach_carrier(tx, invocation)?;
                }
                Ok(existing)
            });
        }
        return Ok(existing);
    }
    let Some(fields_in) = arguments.as_object() else {
        return Ok(Admission::Refused(Refusal::new(
            "invalid_request",
            "codemode arguments must be an object",
        )));
    };
    if fields_in
        .keys()
        .any(|key| !matches!(key.as_str(), "code" | "description" | "limits"))
    {
        return Ok(Admission::Refused(Refusal::new(
            "invalid_request",
            "unknown codemode argument",
        )));
    }
    if !fields_in.contains_key("code") {
        return Ok(Admission::Refused(Refusal {
            field: Some("code"),
            ..Refusal::new(
                "invalid_request",
                "Give code to run a program, or run_id to read on in an earlier result.",
            )
        }));
    }
    let wrong = |field, message| {
        Ok(Admission::Refused(Refusal {
            field: Some(field),
            ..Refusal::new("invalid_request", message)
        }))
    };
    let Some(program) = arguments["code"].as_str() else {
        return wrong("code", "code must be text: the JavaScript program to run.");
    };
    if program.len() > MAX_SCRIPT_BYTES {
        return wrong("code", "code is longer than 1 MiB.");
    }
    let description = match arguments.get("description") {
        None => None,
        Some(Value::String(text)) => Some(label(text)),
        Some(_) => return wrong("description", "description must be text."),
    };
    let started = clock.now_ms();
    let expires_at_ms = started.saturating_add(run_scope::SCOPE_LIFETIME_MS);
    let agent_id = match invocation.caller {
        RunCaller::Agent(agent_id) => Some(agent_id),
        RunCaller::Worker => None,
    };
    let mut request = json!({"run_id":invocation.run_id,
        "program":program,"catalog":[],"deadline_ms":expires_at_ms});
    if let Some(agent_id) = agent_id {
        request["agent_id"] = agent_id.into();
    }
    if let Some(description) = description {
        request["description"] = description.into();
    }
    let fields = match request_fields(&request) {
        Ok(fields) => fields,
        Err(refusal) => return Ok(Admission::Refused(refusal)),
    };
    let limits = match limits(arguments.get("limits")) {
        Ok(limits) => limits,
        Err(refusal) => return Ok(Admission::Refused(refusal)),
    };
    let open = run_scope::Open {
        agent_id: agent_id.map(str::to_owned),
        invoking_scope: invocation.invoking_scope.clone(),
        run_id: invocation.run_id.into(),
        expires_at_ms,
        outer_call_key: invocation.call_key.map(str::to_owned),
    };
    // A worker run's cap is the worker's own, keyed by its scope ref; it has
    // no agent of its own, so its row's agent_id is left empty.
    let (owner, worker_scope) = match agent_id {
        Some(agent_id) => (store::RunOwner::Agent(agent_id), None),
        None => {
            let reference = invocation.invoking_scope.reference.as_str();
            (store::RunOwner::Worker(reference), Some(reference))
        }
    };
    let mut stored_limits = serde_json::to_value(limits).unwrap();
    if invocation.read_on {
        stored_limits[super::READ_ON] = true.into();
    }
    let limits_text = stored_limits.to_string();
    let empty_digest = catalog_digest(&json!([])).unwrap();
    let won = store.write(|tx| {
        let known = known_tool(tx, invocation)?.1;
        // An exchanged request has a final answer even if the caller cancelled
        // while waiting for the writer. Other cancelled requests still do not attach.
        if (invocation.cancelled)() && !matches!(&known, Some(Admission::Refused(Refusal {
            origin: RefusalOrigin::ExchangedRequest, ..
        }))) {
            return Ok(Err(Admission::Refused(Refusal::new("cancelled", "codemode cancelled before admission"))));
        }
        if let Some(known) = known {
            if matches!(known, Admission::Existing(_)) {
                attach_carrier(tx, invocation)?;
            }
            return Ok(Err(known));
        }
        let (own, total) = store::running_counts(tx, owner)?;
        if let Some(busy) = Refusal::busy(owner, own, total) {
            return Ok(Err(Admission::Refused(busy)));
        }
        store::insert_run(tx,&NewRun {
            run_id:invocation.run_id,agent_id:agent_id.unwrap_or_default(),program:fields.program,
            catalog:"[]",catalog_digest:&empty_digest,description:fields.description,
            limits:&limits_text,scope:"{}",deadline_ms:expires_at_ms,admitted_at:started,
        },None)?;
        tx.execute("UPDATE codemode_runs SET keyless=?2,program_digest=?3,bind_identity=?4,worker_scope=?5 WHERE run_id=?1",rusqlite::params![invocation.run_id,invocation.call_key.is_none(),blake3::hash(fields.program.as_bytes()).to_hex().to_string(),serde_json::to_string(invocation.bind_identity).unwrap(),worker_scope])?;
        tx.execute("INSERT INTO codemode_scopes(run_id,request) VALUES (?1,?2)",rusqlite::params![invocation.run_id,serde_json::to_string(&open).unwrap()])?;
        attach_carrier(tx, invocation)?;
        Ok(Ok(()))
    })?;
    if let Err(known) = won {
        return Ok(known);
    }
    let mut times = StartTimes::since(invocation.asked_at);
    times.slot = invocation.asked_at.elapsed();
    on_admitted(fields.description);
    // Stored with the tool list in one commit. If Basal dies before it, the
    // next start opens the scope again under the same run id to close it, as it
    // does for a lost answer.
    let mut opened_scope = None;
    let mut on_behalf_of_agent = None;
    let prepared = (|| -> std::result::Result<Start, Value> {
        let step = Instant::now();
        let reply = run_scope::open_for_start(transport, &open);
        times.open = step.elapsed();
        let (opened, for_this_start) = match reply {
            Ok(opened) => opened,
            Err(error) => {
                if matches!(
                    error,
                    basal_host::transport::WireError::Refused { .. }
                        | basal_host::transport::WireError::RefusedDetails { .. }
                        | basal_host::transport::WireError::RouteRefused { .. }
                        | basal_host::transport::WireError::Typed(_)
                ) {
                    store
                        .write(|tx| {
                            tx.execute(
                                "UPDATE codemode_scopes SET refused=1 WHERE run_id=?1",
                                [invocation.run_id],
                            )?;
                            Ok(())
                        })
                        .map_err(
                            |e| json!({"code":"storage_unavailable","message":e.to_string()}),
                        )?;
                }
                return Err(super::scope::error_value("Agent Coordination", error));
            }
        };
        let opened = &*opened_scope.insert(opened);
        let selector = FlowScope {
            owner: Principal::Reserved {
                module_id: basal_host::core_identity::CORE_MODULE.into(),
            },
            scope_ref: opened.scope.reference.clone(),
            epoch: opened.scope.epoch,
        };
        if opened.expires_at_ms != expires_at_ms {
            return Err(
                json!({"code":"scope_mismatch","message":"core changed the immutable run expiry"}),
            );
        }
        let bounds = Some((expires_at_ms, opened.expires_at_ms));
        let step = Instant::now();
        on_behalf_of_agent = match agent_id {
            Some(_) => attest(host, &selector, &request, bounds).map(|_| None),
            None => attest_worker(
                host,
                &selector,
                invocation.run_id,
                &invocation.invoking_scope,
                bounds,
            )
            .map(Some),
        }
        .map_err(|e| json!({"code":e.code,"message":e.message}))?;
        times.confirm = step.elapsed();
        let plan = checks(invocation.run_id, for_this_start.step_hooks)?;
        let step = Instant::now();
        let daemon = transport
            .catalog_snapshot()
            .map_err(|error| super::scope::error_value(TOOL_CATALOG, error))?;
        // Reading each opted-in provider's own tool catalog makes live calls,
        // so it runs here, outside every store write. The reads go over the
        // run's own scope, which core registered before answering the open:
        // the daemon stamps a run scope's binds with the codemode call mode,
        // and providers such as cerebellum admit basal only there. Catalog
        // reads bind as a headless runner, which providers such as AFT accept. Project
        // attribution comes from the admitted run scope; the program's tool
        // calls use the caller's harness and session on that same scope.
        let read_identity = run_scope::catalog_read_identity(invocation.run_id);
        let run_scope_selector = selector.selector();
        let read = run_scope::CatalogRead {
            scope: &run_scope_selector,
            identity: &read_identity,
        };
        let is_abilities =
            |module: &str, op: &str| module == abilities::PROVIDER && op == abilities::TOOL;
        // Worker runs act for no agent of their own, so they get no abilities.
        let abilities_of = agent_id.filter(|_| {
            opened.catalog.iter().any(|entry| {
                program_name(&entry.tool) == abilities::TOOL
                    && is_abilities(&entry.module, &entry.op)
            })
        });
        let (resolved, ability_list) = std::thread::scope(|threads| {
            let read_abilities =
                || abilities_of.map(|agent_id| abilities::read(transport, &read, agent_id));
            let list = std::thread::Builder::new()
                .name("codemode:abilities".into())
                .spawn_scoped(threads, read_abilities);
            let resolved = run_scope::catalog_from_snapshot(
                transport,
                &read,
                &daemon,
                &opened.catalog,
                opened.preset.as_deref(),
                &opened.tool_routes,
                for_this_start.tool_catalogs,
            );
            let list = match list {
                Ok(list) => list
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                // The system has no thread left; the read itself can still work.
                Err(_) => read_abilities(),
            };
            (resolved, list)
        });
        let resolved = resolved.map_err(|error| super::scope::error_value(TOOL_CATALOG, error))?;
        times.tool_lists = step.elapsed();
        times.slowest = resolved.slowest_read;
        let gaps = resolved.gaps;
        let presets: BTreeMap<String, String> = match &opened.preset {
            Some(preset) => resolved
                .preset_modules
                .into_iter()
                .map(|module| (module, preset.clone()))
                .collect(),
            None => BTreeMap::new(),
        };
        let mut catalog = catalog(&resolved.catalog, &gaps)
            .map_err(|e| json!({"code":e.code,"message":e.message}))?;
        for (name, routes) in resolved.tool_routes {
            if let Some(tool) = catalog.tools.get_mut(program_name(&name).as_ref()) {
                tool.routes = Some(routes);
            }
        }
        omit_tools(for_this_start.omitted_tools, &mut catalog);
        let removed = removed_reasons(&catalog, resolved.removed);
        let mut warnings: Vec<Value> = gaps
            .iter()
            .map(program_gap)
            .map(|gap| {
                let mut warning = json!({"code":"tools_unavailable","module":gap.module,"reason":gap.reason.code(),
                    "tools":gap.tools,"message":gap.message()});
                if let Some(detail) = &gap.detail {
                    warning["detail"] = detail.clone();
                }
                warning
            })
            .collect();
        warnings.extend(opened.omitted_providers.iter().map(|provider| {
            let reason = match provider.code.as_str() {
                "module_warming" | "module_reloading" | "module_restarting" => "it was restarting",
                _ => "it could not be reached",
            };
            json!({"code":"tools_unavailable", "module":provider.module,
                "reason":"provider_unavailable", "tools":[],
                "message":format!("{} was left out of this program: {reason}; retry the program if you need its tools", provider.module),
                "detail":{"code":provider.code}})
        }));
        warnings.extend(catalog.warnings);
        let abilities = match (ability_list, catalog.tools.get(abilities::TOOL)) {
            (Some(list), Some(tool)) if is_abilities(&tool.module, &tool.op) => list.names(
                |name| catalog.tools.contains_key(name) || catalog.unavailable.contains_key(name),
                &mut warnings,
            ),
            _ => AbilityNames::default(),
        };
        // The digest covers only the tools the program can call; dropped
        // tools are reported in the warnings instead.
        let digest = catalog_digest(&catalog.callable).unwrap();
        store.write(|tx| {
            record_scope(tx, invocation.run_id, opened, on_behalf_of_agent.as_deref())?;
            store::set_catalog(tx, invocation.run_id, &catalog.callable.to_string(), &digest)?;
            tx.execute("UPDATE codemode_runs SET scope=?2,warnings=?3 WHERE run_id=?1 AND status='running'",
                rusqlite::params![invocation.run_id,serde_json::to_string(&selector).unwrap(),serde_json::to_string(&warnings).unwrap()])?;
            Ok(())
        }).map_err(|e| json!({"code":"storage_unavailable","message":e.to_string()}))?;
        let mut targets: BTreeSet<String> = catalog
            .tools
            .values()
            .flat_map(Tool::targets)
            .map(str::to_owned)
            .collect();
        let checks = plan.map(|plan| {
            targets.extend(plan.providers().into_iter().map(str::to_owned));
            Arc::new(Checks::new(plan, resolved.result_ops))
        });
        Ok(Start {
            scope: RegisteredScope { selector, targets },
            presets,
            tools: catalog.tools,
            unavailable: catalog.unavailable,
            removed,
            abilities,
            checks,
            limits,
            wall_deadline_ms: started.saturating_add(limits.wall_ms.unwrap_or(run_scope::WALL_MS)),
            times,
        })
    })();
    let start = match prepared {
        Ok(start) => Some(Box::new(start)),
        Err(error) => {
            let mut warnings = Vec::new();
            // Closing needs the scope's epoch. Without this record it would ask
            // core for the scope a second time.
            if let Some(opened) = &opened_scope
                && let Err(error) = store.write(|tx| {
                    record_scope(tx, invocation.run_id, opened, on_behalf_of_agent.as_deref())
                })
            {
                tracing::warn!(run_id = %invocation.run_id, %error, "an opened run scope could not be recorded");
            }
            if let Err(e) = super::scope::close(store, transport, invocation.run_id, clock.now_ms())
            {
                warnings.push(json!({"code":"scope_close_failed","message":e.to_string()}));
            }
            if let Some(detail) = error.get("detail") {
                warnings.push(json!({"code":"core_refusal_detail","detail":detail}));
            }
            store.write(|tx| {
                tx.execute(
                    "UPDATE codemode_scopes SET refusal=?2 WHERE run_id=?1 AND EXISTS (SELECT 1 FROM codemode_runs WHERE run_id=?1 AND status='running')",
                    rusqlite::params![invocation.run_id, error.to_string()],
                )?;
                store::commit_terminal(
                    tx,
                    invocation.run_id,
                    &Terminal {
                        status: Status::Failed,
                        value: None,
                        value_head: None,
                        error: Some(RunError {
                            code: error["code"]
                                .as_str()
                                .unwrap_or("codemode_unavailable")
                                .into(),
                            message: error["message"]
                                .as_str()
                                .unwrap_or("run scope could not open")
                                .into(),
                        }),
                        output: String::new(),
                        warnings: serde_json::to_string(&warnings).unwrap(),
                    },
                    clock.now_ms(),
                )?;
                Ok(())
            })?;
            None
        }
    };
    let Lookup::Found(run) = store.read(|conn| store::lookup(conn, invocation.run_id))? else {
        return Err(CoreError::Corrupt("admitted tool run disappeared".into()));
    };
    let start = if run.status == Status::Running {
        start
    } else {
        None
    };
    Ok(Admission::Admitted { run, start })
}

#[cfg(test)]
#[path = "deadline_tests.rs"]
mod deadline_tests;

#[cfg(test)]
#[path = "worker_run_tests.rs"]
mod worker_run_tests;

#[cfg(test)]
#[path = "tool_catalog_dynamic_vectors.rs"]
mod tool_catalog_dynamic_vectors;
