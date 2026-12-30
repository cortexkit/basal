//! Schema-pinned tool views and the best-effort display data for their calls.

use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use basal_host::transport::Transport;
use cortexkit_role_tool_display::{
    DISPLAY_WRITE_CONFLICT, DisplayKind, DisplayWrite, FieldKind, RecordSchema,
    TOOL_DISPLAY_CAPABILITY, WriteReply,
    schema::{validate_code, validate_id},
};
use cortexkit_role_tool_provider::call::ToolCallRequest;
use cortexkit_role_tool_provider::catalog::ToolVersion;
use cortexkit_role_tool_provider::views::{
    Summary, SummaryCase, SummaryWhat, SummaryWhen, ViewEntry, ViewManifest, ViewTool, ViewsReply,
    ViewsRequest,
};
use serde_json::{Map, Value, json};
use subc_protocol::{ErrorBody, Principal};

/// The view revisions that carry the current summary words. Views served
/// before had revision 0 and no words; the contract lets words change only
/// with a higher revision, so a display server that kept the old view replaces
/// it, and the schema pins stay the same. Codemode's second revision tells
/// reading on in a result apart from running a program. The flow tool's
/// second revision uses the name shown in the app, Automations.
const CODEMODE_REVISION: u64 = 2;
const FLOW_REVISION: u64 = 2;

/// The `action` of a codemode call that read on in an earlier result. A call
/// that ran a program has no `action`.
const READ_RESULT: &str = "read_result";

/// One summary case with a noun, so a group reads "Ran 3 programs".
fn counted(verb: &str, now: &str, one: &str, many: &str, kind: &str) -> SummaryCase {
    let mut case = SummaryCase::new(verb, now);
    case.one = Some(one.into());
    case.many = Some(many.into());
    case.kind = Some(kind.into());
    case
}

/// The words for a codemode call: "Read 2 result parts" for reading on in an
/// earlier result, otherwise "Ran 3 programs" / "Running". Every outcome
/// shares them; apps mark failed and held calls from the standard `outcome`.
fn codemode_summary() -> Summary {
    let mut read = counted("Read", "Reading", "result part", "result parts", "read");
    read.when = Some(SummaryWhen::new("action", json!(READ_RESULT)));
    Summary::new(vec![
        read,
        counted("Ran", "Running", "program", "programs", "command"),
    ])
}

/// The words for a flow call, chosen by its recorded `action`. Reading the
/// flows is housekeeping, a dry run previews one flow, and every action that
/// changes a flow counts as an edit so the collapsed view never hides it.
/// Calls on the same `flow_id` count once.
fn flow_summary() -> Summary {
    let mut checked = SummaryCase::new("Checked automations", "Checking automations");
    checked.when = Some(SummaryWhen::new("action", json!(["list", "events"])));
    checked.kind = Some("housekeeping".into());

    let on_flow = |action: Value, verb: &str, now: &str, kind: &str| {
        let mut case = counted(verb, now, "automation", "automations", kind);
        case.when = Some(SummaryWhen::new("action", action));
        case.same = Some("flow_id".into());
        case.what = Some(SummaryWhat::new("flow_id", None));
        case
    };
    Summary::new(vec![
        checked,
        on_flow(json!("dry_run"), "Previewed", "Previewing", "read"),
        // `FlowFields::from_arguments` records these write actions. A future
        // write action must be added here too, or its calls get no words.
        on_flow(
            json!(["install", "instantiate", "enable", "disable", "end"]),
            "Changed",
            "Changing",
            "edit",
        ),
    ])
}

static VIEWS: LazyLock<BTreeMap<String, ViewManifest>> = LazyLock::new(|| {
    use FieldKind::{Boolean, Code, Id, Integer};
    let mut views = BTreeMap::new();
    let definitions = [
        (
            crate::tool::catalog_tool(),
            crate::schema_history::CODEMODE_SCHEMAS.as_slice(),
            RecordSchema::new(
                "basal.codemode",
                2,
                BTreeMap::from([
                    ("action".into(), Code),
                    ("basal_outcome".into(), Code),
                    ("error_code".into(), Code),
                    ("tools_called".into(), Integer),
                    ("held".into(), Boolean),
                ]),
            ),
            codemode_summary(),
            CODEMODE_REVISION,
        ),
        (
            crate::flow_tool::catalog_tool(),
            crate::schema_history::FLOW_SCHEMAS.as_slice(),
            RecordSchema::new(
                "basal.flow",
                1,
                BTreeMap::from([
                    ("action".into(), Code),
                    ("basal_outcome".into(), Code),
                    ("error_code".into(), Code),
                    ("flow_id".into(), Id),
                    ("template".into(), Id),
                ]),
            ),
            flow_summary(),
            FLOW_REVISION,
        ),
    ];
    for (current, history, record, summary, revision) in definitions {
        record.validate().expect("static record schema");
        // The contract forbids serving a view whose words fail this check.
        summary.validate_for(&record).expect("static summary words");
        // Older runners pin a definition by its semantics. Newer ones pin it by
        // its major version once the catalog has declared one.
        let tools = |schema: Value, version: Option<ToolVersion>| {
            let name = &current.name;
            version
                .map(|version| ViewTool::new_versioned(name, schema.clone(), version))
                .into_iter()
                .chain([ViewTool::new(name, schema, current.semantics)])
        };
        let historical = history.iter().flat_map(|shipped| {
            let schema = serde_json::from_str(shipped.schema).expect("shipped input schema");
            tools(schema, shipped.version)
        });
        for tool in tools(current.input_schema.clone(), current.version).chain(historical) {
            let pin = tool.schema_pin().expect("shipped tool definition");
            // An empty template keeps the default tool chip; the app can still join records.
            let view = ViewManifest::new(record.clone(), vec![], json!({}))
                .with_tool(tool)
                .with_template_revision(revision)
                .with_summary(summary.clone());
            assert!(
                views.insert(pin, view).is_none(),
                "duplicate published view"
            );
        }
    }
    views
});

pub(crate) fn views(arguments: Value) -> Result<Value, ErrorBody> {
    let request: ViewsRequest = serde_json::from_value(arguments)
        .map_err(|_| crate::tool::invalid("pins", "expected an array of pins"))?;
    request.validate()?;
    let entries = request.pins.into_iter().map(|pin| {
        let entry = VIEWS
            .get(&pin)
            .cloned()
            .map_or(ViewEntry::Unknown, ViewEntry::Manifest);
        (pin, entry)
    });
    Ok(serde_json::to_value(ViewsReply::new(entries.collect())).expect("static views serialize"))
}

pub(crate) struct Call {
    runner: Principal,
    key: String,
    pin: String,
    tool: String,
}

impl Call {
    pub(crate) fn new(runner: &Principal, request: &ToolCallRequest) -> Option<Self> {
        // Basal's runner calls are direct, not relayed. Nothing in tool arguments
        // can choose which runner or transcript row receives display data.
        if request.origin.is_some()
            || !matches!(runner, Principal::Reserved { .. } | Principal::Direct)
        {
            return None;
        }
        let key = request.call_key.as_ref()?;
        let pin = request.schema_pin.as_ref()?;
        if !validate_id(key) || !validate_id(pin) {
            return None;
        }
        Some(Self {
            runner: runner.clone(),
            key: key.clone(),
            pin: pin.clone(),
            tool: request.name.clone(),
        })
    }
}

pub(crate) struct Deferred {
    pub(crate) supervisor: basal_core::codemode::supervisor::Supervisor,
    pub(crate) id: String,
    pub(crate) waiting_on_person: bool,
}

pub(crate) struct FlowFields(Map<String, Value>);

impl FlowFields {
    pub(crate) fn from_arguments(args: &Value) -> Self {
        let mut fields = Map::new();
        let target = match args["action"].as_str() {
            Some(action @ ("dry_run" | "disable" | "enable" | "end")) => {
                Some((action, Some("flow_id")))
            }
            Some("instantiate") => Some(("instantiate", Some("template"))),
            Some(action @ ("install" | "list" | "events")) => Some((action, None)),
            _ => None,
        };
        if let Some((action, target)) = target {
            fields.insert("action".into(), action.into());
            if let Some(field) = target
                && let Some(id) = args[field].as_str().filter(|id| validate_id(id))
            {
                fields.insert(field.into(), id.into());
            }
        }
        Self(fields)
    }

    pub(crate) fn record(
        mut self,
        result: Result<&Value, &ErrorBody>,
        elapsed: Duration,
    ) -> Map<String, Value> {
        let error = error_code(result);
        // An install takes two paths, not an id; its reply names the flow it filed.
        if self
            .0
            .get("action")
            .is_some_and(|action| action == "install")
            && let Some(id) = result
                .ok()
                .and_then(|reply| reply["structuredContent"]["flow_id"].as_str())
                .filter(|id| validate_id(id))
        {
            self.0.insert("flow_id".into(), id.into());
        }
        self.0.extend(record(
            if error.is_some() { "error" } else { "success" },
            if error.is_some() { "failed" } else { "ok" },
            millis(elapsed),
            error,
        ));
        self.0
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn error_code<'a>(result: Result<&'a Value, &'a ErrorBody>) -> Option<&'a str> {
    match result {
        Err(error) => Some(&error.code),
        Ok(reply) if reply["isError"] == true => {
            Some(reply["errorCode"].as_str().unwrap_or("failed"))
        }
        Ok(_) => None,
    }
}

fn record(
    outcome: &str,
    basal_outcome: &str,
    duration: i64,
    error: Option<&str>,
) -> Map<String, Value> {
    let mut fields = Map::from_iter([
        ("outcome".into(), outcome.into()),
        ("basal_outcome".into(), basal_outcome.into()),
        ("durationMs".into(), duration.max(0).into()),
    ]);
    if let Some(code) = error {
        let code = if code.starts_with("budget_exhausted:") {
            "budget_exhausted"
        } else {
            code
        };
        fields.insert(
            "error_code".into(),
            if validate_code(code) { code } else { "failed" }.into(),
        );
    }
    fields
}

pub(crate) fn codemode_record(
    result: Result<&Value, &ErrorBody>,
    elapsed: Duration,
) -> Map<String, Value> {
    let facts = result
        .ok()
        .and_then(|reply| reply.get("structuredContent"))
        .unwrap_or(&Value::Null);
    final_codemode(facts, millis(elapsed), error_code(result))
}

/// The record of a call that read on in an earlier result. It ran no program,
/// so it counts no tools and never reports the read run's own outcome.
pub(crate) fn read_record(
    result: Result<&Value, &ErrorBody>,
    elapsed: Duration,
) -> Map<String, Value> {
    let error = error_code(result);
    let mut fields = record(
        if error.is_some() { "error" } else { "success" },
        if error.is_some() { "failed" } else { "ok" },
        millis(elapsed),
        error,
    );
    fields.insert("action".into(), READ_RESULT.into());
    fields
}

fn person_wait(facts: &Value) -> i64 {
    facts["person_wait_ms"].as_i64().unwrap_or(0)
}

fn codemode_counts(fields: &mut Map<String, Value>, facts: &Value, waiting_now: bool) {
    fields.insert(
        "tools_called".into(),
        facts["call_count"].as_i64().unwrap_or(0).into(),
    );
    let waited = waiting_now
        || person_wait(facts) > 0
        || facts["calls"]
            .as_array()
            .is_some_and(|calls| calls.iter().any(|call| call["waited_on_person"] == true));
    fields.insert("held".into(), waited.into());
}

fn final_codemode(facts: &Value, elapsed: i64, reply_error: Option<&str>) -> Map<String, Value> {
    let status = facts["status"].as_str();
    let error = reply_error
        .or_else(|| facts["error"]["code"].as_str())
        .or(status.filter(|status| *status != "completed"));
    // A completed run whose reply shows only part of its result is a success:
    // the program finished, and its size says nothing about its outcome.
    let (outcome, basal_outcome) = match (status, error) {
        (Some("interrupted"), _) | (_, Some("outcome_unknown")) => ("partial", "outcome_unknown"),
        (_, Some(_)) if facts["partial"] == true => ("partial", "failed"),
        (_, Some(_)) => ("error", "failed"),
        _ => ("success", "ok"),
    };
    let held_ms = person_wait(facts);
    let duration = facts["duration_ms"]
        .as_i64()
        .unwrap_or(elapsed)
        .saturating_sub(held_ms);
    let mut fields = record(
        outcome,
        basal_outcome,
        duration,
        (basal_outcome == "failed").then_some(error).flatten(),
    );
    if held_ms > 0 {
        fields.insert("heldMs".into(), held_ms.into());
    }
    codemode_counts(&mut fields, facts, false);
    fields
}

pub(crate) enum Publication {
    Record(Map<String, Value>),
    Deferred(Deferred, Duration),
}

pub(crate) struct Publisher {
    slots: Arc<tokio::sync::Semaphore>,
    last_warning: Mutex<Option<Instant>>,
    #[cfg(test)]
    submissions: Mutex<(usize, usize)>,
}

impl Default for Publisher {
    fn default() -> Self {
        Self {
            // A down display server or many duplicate held calls must not pile
            // up unlimited blocking tasks behind the tool handlers.
            slots: Arc::new(tokio::sync::Semaphore::new(32)),
            last_warning: Mutex::default(),
            #[cfg(test)]
            submissions: Mutex::default(),
        }
    }
}

impl Publisher {
    #[cfg(test)]
    pub(crate) fn submissions(&self) -> (usize, usize) {
        *self.submissions.lock().unwrap()
    }

    /// Call only after the tool reply is ready. This never waits for a slot,
    /// store read, daemon read or display reply.
    pub(crate) fn publish(
        self: &Arc<Self>,
        transport: Arc<dyn Transport>,
        call: Call,
        publication: Publication,
    ) {
        #[cfg(test)]
        {
            let mut counts = self.submissions.lock().unwrap();
            match &publication {
                Publication::Record(_) => counts.0 += 1,
                Publication::Deferred(..) => counts.1 += 1,
            }
        }
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            return;
        };
        let publisher = self.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            if VIEWS
                .get(&call.pin)
                .and_then(|view| view.tool.as_ref())
                .is_none_or(|tool| tool.name != call.tool)
            {
                return;
            }
            let Some(module) = publisher.discover(&*transport) else {
                return;
            };
            match publication {
                Publication::Record(fields) => {
                    publisher.write(&*transport, &module, &call, DisplayKind::Record, fields)
                }
                Publication::Deferred(run, elapsed) => {
                    let elapsed = millis(elapsed);
                    let facts = run
                        .supervisor
                        .result(&run.id)
                        .ok()
                        .flatten()
                        .unwrap_or(Value::Null);
                    let observed = facts["duration_ms"]
                        .as_i64()
                        .unwrap_or(elapsed)
                        .min(elapsed);
                    let mut fields = record(
                        "held",
                        "held",
                        observed.saturating_sub(person_wait(&facts)),
                        None,
                    );
                    codemode_counts(&mut fields, &facts, run.waiting_on_person);
                    if fields.get("held") == Some(&Value::Bool(true)) {
                        // The live snapshot does not meter an ongoing person wait.
                        // Report no unverified processing time; completion gets the
                        // settled duration with the full wait subtracted.
                        fields.insert("durationMs".into(), 0.into());
                    }
                    publisher.write(&*transport, &module, &call, DisplayKind::Record, fields);

                    // This is an observation of the existing run, not a second invocation.
                    // The run has at most 30 minutes of wall time and 10 minutes of person wait.
                    match run.supervisor.wait(&run.id, Duration::from_secs(42 * 60)) {
                        Ok(Some(facts)) if facts["status"] != "interrupted" => {
                            if let Some(module) = publisher.discover(&*transport) {
                                publisher.write(
                                    &*transport,
                                    &module,
                                    &call,
                                    DisplayKind::Completion,
                                    final_codemode(&facts, elapsed, None),
                                );
                            }
                        }
                        Ok(_) => {}
                        Err(_) => publisher.warn("could not read deferred result"),
                    }
                }
            }
        });
    }

    fn discover(&self, transport: &dyn Transport) -> Option<String> {
        // Skip the write while the catalog watch has no current snapshot.
        // Display data is best effort; a write must not trigger a catalog read.
        let snapshot = transport.cached_catalog_snapshot()?;
        let mut providers = snapshot
            .modules()
            .filter(|(_, module)| module.provides(TOOL_DISPLAY_CAPABILITY));
        let (id, _) = providers.next()?;
        if providers.next().is_some() {
            self.warn("multiple display servers declared");
            return None;
        }
        Some(id.into())
    }

    fn write(
        &self,
        transport: &dyn Transport,
        module: &str,
        call: &Call,
        kind: DisplayKind,
        fields: Map<String, Value>,
    ) {
        let write = DisplayWrite::new(call.runner.clone(), &call.key, kind, &call.pin, fields);
        let arguments = serde_json::to_value(write).expect("display write serializes");
        match transport.display_write(module, arguments) {
            Ok(reply) => {
                if serde_json::from_value::<WriteReply>(reply).is_err() {
                    self.warn("display server sent an unreadable reply");
                }
            }
            Err(error) if error.refusal_code() == Some(DISPLAY_WRITE_CONFLICT) => {
                tracing::debug!("tool display write already has different data");
            }
            _ => self.warn("display server did not store the write"),
        }
    }

    fn warn(&self, reason: &str) {
        let mut last = basal_proto::util::lock(&self.last_warning);
        let now = Instant::now();
        if last.is_none_or(|previous| now.duration_since(previous) >= Duration::from_secs(60)) {
            *last = Some(now);
            tracing::warn!(reason, "tool display data was not published");
        }
    }
}
