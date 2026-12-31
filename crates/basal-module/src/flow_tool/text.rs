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

fn problems(run: &Value, install: bool) -> Vec<String> {
    let calls = items(&run["calls"]);
    let capture_error = format!("HostError: {CAPTURED_MESSAGE}");
    let stopped = run["state"] == "failed"
        && run["error"]["kind"] == "script"
        && run["error"]["detail"]
            .as_str()
            .and_then(|detail| detail.lines().next())
            == Some(capture_error.as_str());
    let mut problems = Vec::new();
    if stopped {
        if !install {
            let call = calls.iter().rev().find(|call| is_captured(call));
            problems.push(match call {
                Some(call) => format!("Stopped at {} (not sent).", short(&call_name(call))),
                None => "Stopped at a call that wasn't sent.".into(),
            });
        }
    } else if let Some(admission) = run["admission"].as_str() {
        problems.push(format!("Couldn't start a run: {}.", short(admission)));
    } else if run["state"] != "succeeded" {
        let detail = run["error"]["detail"]
            .as_str()
            .and_then(|detail| detail.lines().next())
            .or_else(|| run["error"]["kind"].as_str());
        return vec![match detail {
            Some(detail) => format!("Failed: {}", short(detail)),
            None => "The preview did not finish.".into(),
        }];
    }
    for call in calls.iter().filter(|call| !is_captured(call)) {
        if let Some(code) = call["outcome"]["rejected"].as_str() {
            problems.push(format!(
                "{} refused: {}.",
                short(&call_name(call)),
                short(code)
            ));
        }
    }
    problems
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

fn dry_run(report: &Value, install: bool) -> Vec<String> {
    if let Some(error) = report["error"].as_str() {
        return vec![format!("Dry run failed: {}", short(error))];
    }
    let runs = items(&report["runs"]);
    let window = &report["window"];
    let count = runs.len() as u64;
    let mut lines = Vec::new();
    if !install {
        let message = match window["kind"].as_str() {
            Some("events") => "No events replayed. Supply a sample trigger to try a run.".into(),
            Some("schedule") if count == 0 => format!("No run was due {}.", span(window)),
            _ if count == 0 => "No runs tried.".into(),
            Some("schedule") if window["capped"] == true => {
                let due = window["due_times_in_window"].as_u64().unwrap_or(count);
                let bound = if window["due_times_is_lower_bound"] == true {
                    "at least "
                } else {
                    ""
                };
                format!("Tried {count} of {bound}{due} due runs.")
            }
            _ => format!("Tried {count} run{}.", plural(count)),
        };
        lines.push(message);
    }
    let mut seen = Vec::new();
    for problem in runs.iter().flat_map(|run| problems(run, install)) {
        if !seen.contains(&problem) {
            seen.push(problem);
        }
    }
    if seen.len() > MAX_OUTCOMES {
        lines.extend(seen.drain(..MAX_OUTCOMES));
        lines.push(format!(
            "{} more problems in the structured result.",
            seen.len()
        ));
    } else {
        lines.extend(seen);
    }
    if !install && count > 0 {
        if report["partial"] == true || runs.iter().any(|run| run["partial"] == true) {
            lines.push("Calls that weren't sent may leave later steps untested.".into());
        } else if lines.len() == 1 {
            lines[0].push_str(" No errors.");
        }
    }
    lines
}

fn warnings(lines: &mut Vec<String>, sources: &[&Value]) {
    let mut seen = Vec::new();
    for warning in sources.iter().flat_map(|source| items(source)) {
        if matches!(
            warning["kind"].as_str(),
            Some("loop_override" | "loop_exempt_no_events")
        ) {
            continue;
        }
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
                format!("{}: ", short(&context))
            };
            // A warning's text may hold several lines, such as one per
            // operating system; each becomes its own warning line.
            let Some(text) = warning["text"].as_str() else {
                continue;
            };
            text.lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(|line| format!("{context}{}", short(line)))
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
    let mut lines = Vec::new();
    for group in groups {
        for event in group.events {
            let mut line = format!("{}:{} v{}", group.module, event.name, event.version);
            if let Some(summary) = &event.summary {
                let _ = write!(line, " — {}", short(summary));
            }
            if !event.headers.is_empty() {
                let _ = write!(line, " (filter: {})", event.headers.join(", "));
            }
            if let Some(schema) = &event.body_schema
                && let Some(required) = required_members(schema)
            {
                let _ = write!(line, " (required body: {required})");
            }
            lines.push(line);
        }
    }
    lines.join("\n")
}

fn required_members(schema: &Value) -> Option<String> {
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
    (!required.is_empty()).then(|| required.join("; "))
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

#[derive(Default)]
pub(super) struct InstallText {
    pub next: String,
    pub off: bool,
    pub reason: Option<String>,
}

pub(super) fn local_time(ms: i64, now: i64, zone: &jiff::tz::TimeZone) -> Option<String> {
    let at = jiff::Timestamp::from_millisecond(ms)
        .ok()?
        .to_zoned(zone.clone());
    let today = jiff::Timestamp::from_millisecond(now)
        .ok()?
        .to_zoned(zone.clone())
        .date();
    let time = at.strftime("%H:%M");
    Some(if at.date() == today {
        format!("today at {time}")
    } else if today.tomorrow().ok() == Some(at.date()) {
        format!("tomorrow at {time}")
    } else {
        format!("{} at {time}", at.date())
    })
}

pub(super) fn summary(
    action: &str,
    result: &Value,
    list_text: &FlowListText,
    persona_managed: bool,
    install: &InstallText,
    now: i64,
    zone: &jiff::tz::TimeZone,
) -> String {
    let id = field(result, "flow_id");
    let mut lines = match action {
        "install" => {
            let subject = format!("{id} v{}", version(&result["version"]));
            let line = match field(result, "state") {
                "approved" if result["note"].is_string() => format!("{subject} stays removed. Install a new version to ask for approval again."),
                "approved" if result["new"] == false => {
                    let off = if install.off { " It is off." } else { "" };
                    return format!("{subject} unchanged.{off}{}", install.next);
                }
                "approved" if install.off => format!("{subject} is off."),
                "approved" => format!("{subject} is on.{}", install.next),
                "declined" if result["reason"] == "keys_ended" => format!("{subject} is off: the vault did not grant every key."),
                "declined" if result["reason"] == "keys_deadline_elapsed" => format!("{subject} is off: the vault did not confirm the keys in time."),
                "declined" => format!("The person declined {subject}. Install a new version to ask again."),
                _ if result["waiting_on"] == "keys" => format!("{subject} waits for the vault to confirm its keys."),
                _ if result["outcome"] == "deferred_persona_off" => format!("{subject} waits for the person to turn on persona flows."),
                _ if result["note"].is_string() => format!("{subject} waits for the person's approval. They removed it before."),
                _ => {
                    let why = install.reason.as_deref().map_or_else(String::new, |why| format!(" {}", short(why)));
                    format!("{subject} waits for the person's approval.{why}")
                }
            };
            let mut lines = vec![line];
            lines.extend(dry_run(&result["dry_run"], true));
            warnings(
                &mut lines,
                &[&result["warnings"], &result["dry_run"]["warnings"]],
            );
            lines
        }
        "dry_run" => {
            let mut lines = dry_run(&result["summary"], false);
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
                let id = field(flow, "flow_id");
                let state = match flow["install_hold"]["reason"].as_str() {
                    _ if flow["over_reason"].is_string() || flow["over"] == "ended" => "ended".into(),
                    _ if flow["over"].is_string() => format!("ended ({})", plain_reason(field(flow, "over"))),
                    Some(reason) => format!("on hold: {}", plain_reason(reason)),
                    _ if list_text.waiting.get(id).is_some_and(|why| flow["disabled"]["reason"] == why.as_str()) => {
                        format!("off: {}", field(&flow["disabled"], "reason"))
                    }
                    None if flow["state"] == "enabled" => "on".into(),
                    None if flow["disabled"]["by"] == "restore" && flow["disabled"]["reason"].is_string() => {
                        format!("off: {}", plain_reason(field(&flow["disabled"], "reason")))
                    }
                    None if flow["state"] == "disabled" => match flow["disabled"]["reason"].as_str() {
                        Some("disabled by request") if flow["disabled"]["by"] == "owner" => "off (you stopped it)".into(),
                        Some(reason) => format!("off: {}", plain_reason(reason)),
                        None => match flow["disabled"]["by"].as_str() {
                            Some("owner") => "off (you stopped it)".into(),
                            Some("operator") => "off (the person stopped it)".into(),
                            _ => "off".into(),
                        },
                    },
                    None if flow["pending_version"].is_number() || flow["state"] == "pending" => "waiting for approval".into(),
                    None => "not approved".into(),
                };
                // Show parameter names and short values so instances of the same
                // template can be told apart without printing full reminder notes.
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
                let approved = flow["approved_version"].as_u64().map_or_else(String::new, |v| format!(" v{v}"));
                let mut line = format!("{id}{approved}: {state}{instance}");
                if let Some(reason) = flow["over_reason"].as_str() {
                    line.push_str(&format!(". {reason}"));
                }
                if let Some(v) = flow["pending_version"].as_u64() && !approved.is_empty() {
                    line.push_str(&format!("; v{v} waits for approval"));
                }
                if flow["needs_reconcile"] == true {
                    line.push_str("; a run needs the person's decision");
                }
                let last = match run["state"].as_str() {
                    Some("failed") => Some("failed"),
                    Some("cancelled") => Some("was cancelled"),
                    Some("engine_mismatch") => Some("stopped after a change to the runtime or code"),
                    _ => None,
                };
                if let Some(last) = last {
                    line.push_str(&format!("; last run {last}"));
                    if let Some(at) = run["ended_at"].as_i64().and_then(|ms| local_time(ms, now, zone)) {
                        line.push_str(&format!(" {at}"));
                    }
                    if let Some(error) = run["error"].as_str().or_else(|| run["error_kind"].as_str()) {
                        line.push_str(&format!(": {}", short(error)));
                    }
                }
                if let Some(copy) = settable {
                    line.push_str(&format!(
                        ". To change settings, instantiate {} without expires_in; omitted params use their defaults.",
                        copy.template
                    ));
                }
                line
            })
            .collect(),
        "enable" | "disable" => {
            let state = if action == "enable" { "on" } else { "off" };
            let already = if result["changed"] == false { "already " } else { "" };
            vec![format!("{id} is {already}{state}.")]
        }
        "instantiate" => {
            let expires = result["expires_at"].as_i64().and_then(|ms| local_time(ms, now, zone));
            let next = result["next_fire_at_ms"].as_i64().and_then(|ms| local_time(ms, now, zone));
            let paused = result["paused"] == true;
            let mut line = if persona_managed {
                format!("Updated {id} (from your persona or an ability).")
            } else if paused {
                format!("{id} is off.")
            } else {
                format!("{id} is on.")
            };
            if !paused && let Some(next) = next {
                line.push_str(&format!(" Next run: {next}."));
            }
            if let Some(expires) = expires {
                line.push_str(&format!(" Ends {expires}."));
            } else if !persona_managed && !paused {
                line.push_str(" Runs until stopped.");
            }
            vec![line]
        }
        "end" => vec![format!(
            "{id} {}.",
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
        lines.push("Templates:".into());
        lines.extend(list_text.templates.iter().map(|line| format!("- {line}")));
    }
    lines.join("\n")
}

fn plain_reason(reason: &str) -> String {
    let one_line = short(reason);
    if one_line
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b == b'_')
    {
        one_line.replace('_', " ")
    } else {
        one_line
    }
}

#[cfg(test)]
mod tests;
