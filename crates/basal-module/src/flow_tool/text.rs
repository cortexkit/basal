//! Short agent-facing replies; the tool-result/v1 envelope retains the complete report.

use crate::ops::FlowListText;

use basal_core::dry_run_text::{CAPTURED_CODE, CAPTURED_MESSAGE};
use serde_json::Value;

use super::EventGroup;

const MAX_OUTCOMES: usize = 5;
const MAX_PARAM_CHARS: usize = 80;

fn items(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn field<'a>(value: &'a Value, name: &str) -> &'a str {
    value[name].as_str().unwrap_or("unknown")
}

fn plural(count: u64) -> &'static str {
    if count == 1 { "" } else { "s" }
}

// Keep script-supplied errors on one short line, never serialized as JSON.
fn short(text: &str) -> String {
    let mut chars = text.chars().map(|c| if c.is_control() { ' ' } else { c });
    let mut text: String = chars.by_ref().take(160).collect();
    if chars.next().is_some() {
        text.push('…');
    }
    text
}

fn call_name(call: &Value) -> String {
    if call["kind"] == "op" {
        format!("{} {}", field(call, "module"), field(call, "op"))
    } else {
        field(call, "kind").into()
    }
}

fn is_captured(call: &Value) -> bool {
    call["action"] == "captured" || call["outcome"]["rejected"] == CAPTURED_CODE
}

fn outcome(run: &Value) -> String {
    let calls = items(&run["calls"]);
    let capture_error = format!("HostError: {CAPTURED_MESSAGE}");
    let stopped = run["state"] == "failed"
        && run["error"]["kind"] == "script"
        && run["error"]["detail"]
            .as_str()
            .and_then(|detail| detail.lines().next())
            == Some(capture_error.as_str());
    if stopped && let Some(call) = calls.iter().rev().find(|call| is_captured(call)) {
        return format!(
            "stopped at {}, because a dry run doesn't make that call. What comes after it is untested.",
            short(&call_name(call))
        );
    }
    let mut text = if let Some(admission) = run["admission"].as_str() {
        format!("not admitted: {}", short(admission))
    } else {
        let mut text = field(run, "state").to_owned();
        if let Some(kind) = run["error"]["kind"].as_str() {
            text.push_str(&format!(" ({})", short(kind)));
            if let Some(detail) = run["error"]["detail"].as_str() {
                text.push_str(&format!(
                    ": {}",
                    short(detail.lines().next().unwrap_or(detail))
                ));
            }
        }
        let total = run["calls_total"].as_u64().unwrap_or(calls.len() as u64);
        text.push_str(&format!("; {total} call{}", plural(total)));
        let mut call_groups: Vec<(String, usize)> = Vec::new();
        for call in calls {
            let detail = if is_captured(call) {
                " (not executed)".into()
            } else if let Some(code) = call["outcome"]["rejected"].as_str() {
                format!(" (rejected: {})", short(code))
            } else {
                String::new()
            };
            let label = format!(
                "{} {}{detail}",
                field(call, "action"),
                short(&call_name(call))
            );
            if let Some((_, count)) = call_groups
                .iter_mut()
                .find(|(existing, _)| *existing == label)
            {
                *count += 1;
            } else {
                call_groups.push((label, 1));
            }
        }
        if !call_groups.is_empty() {
            text.push_str(": ");
            text.push_str(
                &call_groups
                    .iter()
                    .take(3)
                    .map(|(label, count)| format!("{count} {label}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            if call_groups.len() > 3 {
                text.push_str(&format!(", {} other call outcomes", call_groups.len() - 3));
            }
        }
        if total > calls.len() as u64 {
            text.push_str(" (call listing truncated)");
        }
        text
    };
    if run["partial"] == true {
        text.push_str("; what comes after a call that wasn't executed is untested");
    }
    text.push('.');
    text
}

fn span(window: &Value) -> String {
    let parse = |name: &str| {
        window["requested"][name]
            .as_str()?
            .parse::<jiff::Timestamp>()
            .ok()
    };
    let Some(ms) = parse("to")
        .zip(parse("from"))
        .and_then(|(to, from)| to.as_millisecond().checked_sub(from.as_millisecond()))
        .filter(|ms| *ms > 0)
    else {
        return "in the requested window".into();
    };
    if ms % 3_600_000 == 0 {
        format!("in the last {} h", ms / 3_600_000)
    } else if ms % 60_000 == 0 {
        format!("in the last {} min", ms / 60_000)
    } else {
        format!("in the last {} s", ms / 1_000)
    }
}

fn dry_run(report: &Value) -> Vec<String> {
    if let Some(error) = report["error"].as_str() {
        return vec![format!("Dry run could not be completed: {}", short(error))];
    }
    let runs = items(&report["runs"]);
    let window = &report["window"];
    let tried = |which: String| {
        let count = runs.len();
        format!(
            "{count} run{}{which} {} tried.",
            plural(count as u64),
            if count == 1 { "was" } else { "were" }
        )
    };
    let description = match window["kind"].as_str() {
        Some("schedule") => {
            let replayed = window["replayed"].as_u64().unwrap_or(runs.len() as u64);
            let due = window["due_times_in_window"].as_u64().unwrap_or(replayed);
            let lower_bound = window["due_times_is_lower_bound"] == true;
            if due == 0 && !lower_bound {
                format!("no run was due {}.", span(window))
            } else {
                format!(
                    "{replayed} of {}{due} runs due {} {} tried{}.",
                    if lower_bound { "at least " } else { "the " },
                    span(window),
                    if replayed == 1 { "was" } else { "were" },
                    if window["capped"] == true {
                        ", because one dry run tries only a few"
                    } else {
                        ""
                    }
                )
            }
        }
        Some("events") => "it starts on events, so there was no run to try. The action dry_run with a sample trigger tries one.".into(),
        Some("synthetic") => tried(" with the sample trigger".into()),
        Some("at") => tried(format!(" for its one time, {},", field(window, "at"))),
        _ => tried(String::new()),
    };
    let mode = match field(report, "mode") {
        "capture" => "nothing was called or sent".to_owned(),
        "live" => "only reading calls were made".to_owned(),
        mode => format!("{mode} mode"),
    };
    let mut lines = vec![format!("Dry run, {mode}: {description}")];
    // Run IDs, trigger times and call arguments differ between equivalent outcomes.
    let mut groups: Vec<(String, usize)> = Vec::new();
    for run in runs {
        let text = outcome(run);
        if let Some((_, count)) = groups.iter_mut().find(|(existing, _)| *existing == text) {
            *count += 1;
        } else {
            groups.push((text, 1));
        }
    }
    for (text, count) in groups.iter().take(MAX_OUTCOMES) {
        lines.push(format!(
            "{count} {}: {text}",
            if *count == 1 { "run" } else { "runs" }
        ));
    }
    if groups.len() > MAX_OUTCOMES {
        let omitted: usize = groups[MAX_OUTCOMES..].iter().map(|(_, count)| count).sum();
        lines.push(format!(
            "{omitted} more runs across {} other outcomes; see structuredContent for details.",
            groups.len() - MAX_OUTCOMES
        ));
    }
    lines
}

fn warnings(lines: &mut Vec<String>, sources: &[&Value]) {
    let mut seen = Vec::new();
    for warning in sources.iter().flat_map(|source| items(source)) {
        let texts = if let Some(message) = warning.as_str() {
            vec![short(message)]
        } else {
            let context = if warning["module"].is_string() {
                format!("{} {}", field(warning, "module"), field(warning, "op"))
            } else {
                warning["path"]
                    .as_str()
                    .or_else(|| warning["host"].as_str())
                    .unwrap_or("")
                    .into()
            };
            let context = if context.is_empty() {
                String::new()
            } else {
                format!("; {}", short(&context))
            };
            // A warning's text may hold several lines, such as one per
            // operating system; each becomes its own warning line.
            let text = warning["text"]
                .as_str()
                .filter(|text| !text.trim().is_empty())
                .unwrap_or("No description available.");
            text.split(['\n', '\r'])
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(|line| format!("{}{}: {}", field(warning, "kind"), context, line))
                .collect()
        };
        for text in texts {
            if !seen.contains(&text) {
                lines.push(format!("Warning: {text}"));
                seen.push(text);
            }
        }
    }
}

fn version(value: &Value) -> String {
    value
        .as_u64()
        .map_or_else(|| "none".into(), |version| version.to_string())
}

fn timestamp(value: &Value) -> String {
    value
        .as_i64()
        .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        .map_or_else(|| "unknown time".into(), |stamp| stamp.to_string())
}

fn list_params(value: &Value) -> Value {
    match value {
        Value::String(value) => {
            let mut chars = value.chars();
            let mut text: String = chars
                .by_ref()
                .take(MAX_PARAM_CHARS)
                .map(|c| if matches!(c, '\n' | '\r') { ' ' } else { c })
                .collect();
            if chars.next().is_some() {
                text.push('…');
            }
            Value::String(text)
        }
        Value::Array(values) => Value::Array(values.iter().map(list_params).collect()),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, value)| (key.clone(), list_params(value)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

pub(super) fn events(groups: &[EventGroup<'_>], requested: Option<&str>) -> String {
    use std::fmt::Write as _;

    if groups.is_empty() {
        return match requested {
            Some(id) => format!("Module {id:?} declares no events."),
            None => "No modules declare events.".into(),
        };
    }
    let mut text = String::new();
    for group in groups {
        let _ = writeln!(text, "{}:", group.module);
        for event in group.events {
            let _ = write!(text, "  {} v{}", event.name, event.version);
            if let Some(summary) = &event.summary {
                let _ = write!(text, " — {}", summary.replace(['\n', '\r'], " "));
            }
            let headers = if event.headers.is_empty() {
                "none".into()
            } else {
                event.headers.join(", ")
            };
            let _ = writeln!(text, " (filter headers: {headers})");
            if let Some(schema) = &event.body_schema {
                let _ = writeln!(
                    text,
                    "    Body schema (required): {}",
                    required_members(schema)
                );
            }
        }
    }
    text.push_str(
        "\nIn your manifest, add an entry to trigger.events[] with module, name, and version; \
         use optional match to filter on the listed headers.",
    );
    text
}

fn required_members(schema: &Value) -> String {
    let required = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|name| {
            let property = &schema["properties"][name];
            let kind = match &property["type"] {
                Value::String(kind) => kind.clone(),
                Value::Array(kinds) => kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" | "),
                _ => "unspecified".into(),
            }
            .replace(['\n', '\r'], " ");
            let mut description = format!("{}: {kind}", Value::String(name.into()));
            if property["enum"].is_array() {
                use std::fmt::Write as _;
                let _ = write!(description, " {}", property["enum"]);
            }
            description
        })
        .collect::<Vec<_>>();
    if required.is_empty() {
        "none".into()
    } else {
        required.join("; ")
    }
}

pub(super) fn unknown_event_module(module: &str, groups: &[EventGroup<'_>]) -> String {
    let available: Vec<_> = groups.iter().map(|group| group.module).collect();
    if available.is_empty() {
        format!("Unknown module {module:?}. No modules declare events.")
    } else {
        format!(
            "Unknown module {module:?}. Modules declaring events: {}.",
            available.join(", ")
        )
    }
}

pub(super) fn summary(
    action: &str,
    result: &Value,
    list_text: &FlowListText,
    persona_managed: bool,
) -> String {
    let id = field(result, "flow_id");
    let mut lines = match action {
        "install" => {
            let note = result["note"].as_str();
            // The reply also names a card that was answered before, so only the
            // state says whether one is still waiting.
            let approval = match field(result, "state") {
                // An approved version of a removed flow doesn't run, so the
                // note stands instead of the usual word on its approval.
                "approved" if note.is_some() => String::new(),
                "approved" if result["approval"]["kind"] == "policy" => {
                    "Approved by install policy; no approval card is needed.".into()
                }
                "approved" => "Already approved; no new card is needed.".into(),
                "declined" if result["reason"] == "keys_ended" => {
                    "Declined: the vault did not grant every requested key.".into()
                }
                "declined" if result["reason"] == "keys_deadline_elapsed" => {
                    "Declined: the deadline passed before the vault confirmed every requested key."
                        .into()
                }
                "declined" => "The person declined this version, so it never runs. If they want it now, raise the version and install it again.".into(),
                _ if result["waiting_on"] == "keys" => {
                    "Approved; waiting for the vault to confirm its keys.".into()
                }
                _ => match result["card_id"].as_str() {
                    Some(card) => format!("The approval card is waiting in Alfonso ({card})."),
                    None => "No approval card is available.".into(),
                },
            };
            let approval = [approval.as_str(), note.unwrap_or_default()]
                .into_iter()
                .filter(|text| !text.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            let mut lines = vec![
                format!(
                    "Install requested for {id} v{}. {approval}",
                    version(&result["version"])
                ),
                format!("Code hash (full): {}.", field(result, "code_hash")),
            ];
            lines.extend(dry_run(&result["dry_run"]));
            warnings(
                &mut lines,
                &[&result["warnings"], &result["dry_run"]["warnings"]],
            );
            lines
        }
        "dry_run" => {
            let mut lines = vec![format!(
                "Preview for {id} v{}.",
                version(&result["version"])
            )];
            lines.extend(dry_run(&result["summary"]));
            if result["state_reset"] == true {
                lines.push("The declared state epoch changed; a live run would reset state. This preview did not clear it.".into());
            }
            warnings(
                &mut lines,
                &[&result["warnings"], &result["summary"]["warnings"]],
            );
            lines
        }
        "list" => items(&result["flows"])
            .iter()
            .map(|flow| {
                let run = &flow["last_run"];
                let last = if run.is_object() {
                    let mut last = format!("{} ({})", field(run, "state"), field(run, "run_id"));
                    // Without the time, an automation that stopped running
                    // days ago looks healthy.
                    if !run["ended_at"].is_null() {
                        last.push_str(&format!(" at {}", timestamp(&run["ended_at"])));
                    }
                    // `flow.list` sets `error_kind` only for runs that did
                    // not succeed.
                    if let Some(kind) = run["error_kind"].as_str() {
                        last.push_str(&format!("; {kind}"));
                        if let Some(error) = run["error"].as_str() {
                            last.push_str(&format!(": {error}"));
                        }
                    }
                    last
                } else {
                    "none".into()
                };
                let state = match flow["install_hold"]["reason"].as_str() {
                    _ if flow["over"].is_string() => {
                        format!("over ({})", field(flow, "over"))
                    }
                    Some(reason) => format!(
                        "{}; held: {}",
                        field(flow, "state"),
                        match reason {
                            "catalog_status_stale" => "catalog status stale",
                            _ => reason,
                        }
                    ),
                    None => field(flow, "state").to_owned(),
                };
                // Show parameter names and short values so instances of the same
                // template can be told apart without printing full reminder notes.
                let id = field(flow, "flow_id");
                let settable = list_text.settable.get(id);
                let values = settable.map_or(&flow["params"], |copy| &copy.values);
                let template = flow["template"]
                    .as_str()
                    .or(settable.map(|copy| copy.template.as_str()));
                let instance = match (list_text.names.get(id), template) {
                    (Some(name), _) => {
                        let params = if values.is_null() {
                            "{}".to_owned()
                        } else {
                            list_params(values).to_string()
                        };
                        format!("; {name} with params {params}")
                    }
                    (None, Some(template)) => {
                        format!("; template {template} with params {}", list_params(values))
                    }
                    (None, None) => String::new(),
                };
                let mut line = format!(
                    "{id}: {}; approved version {}{instance}; last run {last}",
                    state,
                    version(&flow["approved_version"])
                );
                if let Some(reason) = flow["over_reason"].as_str() {
                    line.push_str(&format!(". {reason}"));
                }
                if (flow["disabled"]["code"] == "restored" || matches!(
                    flow["disabled"]["causes"][0]["code"].as_str(),
                    Some("returned_without_data" | "agent_moved" | "agent_archived")
                ))
                    && let Some(reason) = flow["disabled"]["reason"].as_str()
                {
                    line.push_str(&format!(". {reason}"));
                }
                // Somebody else's stop of such a flow has a reason of its own.
                if let Some(why) = list_text.waiting.get(id)
                    && flow["disabled"]["reason"] == why.as_str()
                {
                    line.push_str(&format!(". {}", why.trim_end_matches('.')));
                }
                if let Some(copy) = settable {
                    line.push_str(&format!(
                        ". To change its params, such as its time, instantiate template {} with the new ones and omit expires_in; a param you leave out gets its default",
                        copy.template
                    ));
                }
                line
            })
            .collect(),
        "enable" | "disable" => vec![format!(
            "{id}: {}{}.",
            field(result, "state"),
            if result["changed"] == false {
                " (unchanged)"
            } else {
                ""
            }
        )],
        "instantiate" if persona_managed => {
            let mut line = format!(
                "Your copy {id} of {} v{} now has params {}; it came with your persona or an ability and has no end",
                field(result, "template"),
                version(&result["version"]),
                list_params(&result["params"])
            );
            if result["next_fire_at_ms"].is_i64() {
                line.push_str(&format!(
                    "; next run {}",
                    timestamp(&result["next_fire_at_ms"])
                ));
            }
            line.push('.');
            vec![line]
        }
        "instantiate" if result["expires_at"].is_null() => vec![format!(
            "Instance {id} {} from {} v{}; {}.",
            if result["new"] == true { "created" } else { "kept" },
            field(result, "template"),
            version(&result["version"]),
            if result["paused"] == true { "no end date" } else { "runs until stopped" }
        )],
        "instantiate" => vec![format!(
            "Instance {id} {} from {} v{}; expires {}.",
            if result["new"] == true {
                "created"
            } else {
                "extended"
            },
            field(result, "template"),
            version(&result["version"]),
            timestamp(&result["expires_at"])
        )],
        "end" => vec![format!(
            "Instance {id}: {}.",
            if result["ended"] == true {
                "ended"
            } else {
                "already ended"
            }
        )],
        _ => vec!["Flow action completed.".into()],
    };
    if list_text.over_instances > 0 {
        lines.push(format!(
            "{} ended template instances not shown.",
            list_text.over_instances
        ));
    }
    if lines.is_empty() {
        lines.push("No flows.".into());
    }
    if !list_text.templates.is_empty() {
        lines.push("Templates you can instantiate, with their params:".into());
        lines.extend(list_text.templates.iter().map(|line| format!("- {line}")));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests;
