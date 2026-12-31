//! The text of the `list` action. Every agent pays for its length, so what runs
//! well is only named, and what an agent can act on has a line of its own.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{field, items, local_time, plain_reason, short, version, zone_name};
use crate::ops::FlowListText;

/// After this time, a flow that is off gets no line of its own any more.
const OFF_LINE_MS: i64 = 30 * 24 * 60 * 60 * 1000;
/// How many of the flows that are off are named.
const MAX_OFF: usize = 10;
/// The most of a value that tells two copies apart, in characters.
const VALUE_CHARS: usize = 24;

/// Where a flow stands in the list. The variants are in the order of the lines.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    /// It has its only run ahead.
    Once,
    NeedsSomebody,
    Failed,
    /// Somebody or something else switched it off lately.
    Off,
    RunsWell,
    /// The agent switched it off itself, or it has been off for long.
    OffQuietly,
}

struct Words<'a> {
    text: &'a FlowListText,
    now: i64,
    zone: &'a jiff::tz::TimeZone,
    /// A time was written, so the text has to name the zone.
    timed: Cell<bool>,
}

pub(in crate::flow_tool) fn list(
    result: &Value,
    text: &FlowListText,
    now: i64,
    zone: &jiff::tz::TimeZone,
) -> String {
    let words = Words {
        text,
        now,
        zone,
        timed: Cell::new(false),
    };
    let flows = items(&result["flows"]);
    if text.detailed {
        let mut lines: Vec<_> = flows.iter().map(|flow| words.details(flow)).collect();
        if words.timed.get() {
            lines.push(format!("Times are in {}.", zone_name(zone)));
        }
        lines.extend(text.templates.iter().cloned());
        if lines.is_empty() {
            lines.push("No flows.".into());
        }
        return lines.join("\n");
    }
    words.overview(flows)
}

/// Whether a run or an approval waits for somebody, or the flow is held back.
fn needs_somebody(flow: &Value, moved: bool) -> bool {
    moved
        || flow["install_hold"].is_object()
        || flow["pending_version"].is_number()
        || flow["state"] == "pending"
        || flow["needs_reconcile"] == true
}

/// How the last run ended, if it did not succeed.
fn failure(flow: &Value) -> Option<&'static str> {
    match flow["last_run"]["state"].as_str() {
        Some("failed") => Some("failed"),
        Some("cancelled") => Some("cancelled"),
        Some("engine_mismatch") => Some("stopped after a change to the runtime or code"),
        _ => None,
    }
}

fn names(names: &[String]) -> String {
    names.join(", ")
}

impl Words<'_> {
    fn time(&self, ms: Option<i64>) -> Option<String> {
        let time = local_time(ms?, self.now, self.zone)?;
        self.timed.set(true);
        Some(time)
    }

    /// The flow came along with a moved agent and waits since then.
    fn moved(&self, flow: &Value) -> bool {
        let why = self.text.waiting.get(field(flow, "flow_id"));
        why.is_some_and(|why| flow["disabled"]["reason"] == why.as_str())
    }

    fn next_run(&self, flow: &Value) -> Option<i64> {
        // A held flow keeps its schedule, but doesn't run at that time.
        let runs = flow["state"] == "enabled" && !flow["install_hold"].is_object();
        let facts = self.text.facts.get(field(flow, "flow_id"));
        facts.filter(|_| runs)?.next_due_ms
    }

    fn state(&self, flow: &Value) -> String {
        match flow["install_hold"]["reason"].as_str() {
            _ if flow["over_reason"].is_string() || flow["over"] == "ended" => "ended".into(),
            _ if flow["over"].is_string() => {
                format!("ended ({})", plain_reason(field(flow, "over")))
            }
            Some(reason) => format!("on hold: {}", plain_reason(reason)),
            _ if self.moved(flow) => format!("off: {}", field(&flow["disabled"], "reason")),
            None if flow["state"] == "enabled" => "on".into(),
            // A restore says so also for an automation whose approval it took back.
            None if flow["disabled"]["by"] == "restore"
                && flow["disabled"]["reason"].is_string() =>
            {
                format!("off: {}", plain_reason(field(&flow["disabled"], "reason")))
            }
            None if flow["state"] == "disabled" => match flow["disabled"]["reason"].as_str() {
                Some("disabled by request") if flow["disabled"]["by"] == "owner" => {
                    "off (you stopped it)".into()
                }
                Some(reason) => format!("off: {}", plain_reason(reason)),
                None => match flow["disabled"]["by"].as_str() {
                    Some("owner") => "off (you stopped it)".into(),
                    Some("operator") => "off (the person stopped it)".into(),
                    _ => "off".into(),
                },
            },
            None if flow["pending_version"].is_number() || flow["state"] == "pending" => {
                "waiting for approval".into()
            }
            None => "not approved".into(),
        }
    }

    fn place(&self, flow: &Value) -> Place {
        let facts = self.text.facts.get(field(flow, "flow_id"));
        if needs_somebody(flow, self.moved(flow)) {
            Place::NeedsSomebody
        } else if flow["state"] == "enabled" {
            if failure(flow).is_some() {
                Place::Failed
            } else if facts.is_some_and(|facts| facts.once) && self.next_run(flow).is_some() {
                Place::Once
            } else {
                Place::RunsWell
            }
        } else if (flow["state"] == "disabled" && flow["disabled"]["by"] == "owner")
            || self.off_since(flow) < self.now.saturating_sub(OFF_LINE_MS)
        {
            Place::OffQuietly
        } else {
            Place::Off
        }
    }

    fn off_since(&self, flow: &Value) -> i64 {
        let since = flow["disabled"]["at"].as_i64().or_else(|| {
            let facts = self.text.facts.get(field(flow, "flow_id"));
            facts.and_then(|facts| facts.off_since_ms)
        });
        // Without a time it counts as switched off just now.
        since.unwrap_or(self.now)
    }

    fn overview(&self, flows: &[Value]) -> String {
        let mut placed: Vec<_> = flows.iter().map(|flow| (self.place(flow), flow)).collect();
        placed.sort_by_key(|(place, flow)| {
            let due = self.next_run(flow).unwrap_or(i64::MAX);
            (*place, due, field(flow, "flow_id"))
        });
        let mut own = Vec::new();
        let (mut well, mut off) = (Vec::new(), Vec::new());
        for (place, flow) in placed {
            match place {
                Place::RunsWell => well.push(flow),
                Place::OffQuietly => off.push(flow),
                _ => own.push(format!("- {}", self.line(flow, place))),
            }
        }
        let mut lines = Vec::new();
        if flows.is_empty() {
            lines.push("No automations.".into());
        }
        if !own.is_empty() {
            lines.push(if self.timed.get() {
                format!("Yours (times in {}):", zone_name(self.zone))
            } else {
                "Yours:".into()
            });
            lines.extend(own);
        }
        if !well.is_empty() {
            lines.push(format!("Running well: {}.", names(&self.told_apart(&well))));
        }
        if !off.is_empty() {
            off.sort_by_key(|flow| std::cmp::Reverse(self.off_since(flow)));
            let ids: Vec<_> = off.iter().map(|flow| field(flow, "flow_id")).collect();
            let more = match ids.len().saturating_sub(MAX_OFF) {
                0 => String::new(),
                more => format!(" and {more} more"),
            };
            let shown = &ids[..ids.len().min(MAX_OFF)];
            lines.push(format!("Off: {}{more}.", shown.join(", ")));
        }
        if !self.text.others.is_empty() {
            lines.push(format!("Also write to you: {}.", names(&self.text.others)));
        }
        if !self.text.offers.is_empty() {
            lines.push("Start with instantiate (* = needed):".into());
        }
        for offer in &self.text.offers {
            let mut line = format!("- {}", offer.id);
            if let Some(words) = &offer.words {
                line.push_str(&format!(": {words}"));
            }
            let params: Vec<_> = offer
                .params
                .iter()
                .map(|(name, needed)| format!("{name}{}", if *needed { "*" } else { "" }))
                .collect();
            if !params.is_empty() {
                line.push_str(&format!(" ({})", names(&params)));
            }
            lines.push(line);
        }
        if !flows.is_empty() || !self.text.offers.is_empty() {
            lines.push("Details of one: flow_ids.".into());
        }
        lines.join("\n")
    }

    /// The line of one flow that the agent should notice.
    fn line(&self, flow: &Value, place: Place) -> String {
        let id = field(flow, "flow_id");
        let once = self.text.facts.get(id).is_some_and(|facts| facts.once);
        let mut label = id.to_owned();
        let mut parts = Vec::new();
        let state = self.state(flow);
        if state != "on" {
            parts.push(state);
        }
        if once && let Some(at) = self.time(self.next_run(flow)) {
            parts.push(at);
        }
        // The id of a copy doesn't say what the copy is for.
        if once && let Some(note) = self.text.notes.get(id) {
            match parts.last_mut() {
                Some(last) => last.push_str(&format!(", \"{note}\"")),
                None => parts.push(format!("\"{note}\"")),
            }
        } else if let Some(name) = self.text.names.get(id)
            && self
                .text
                .facts
                .get(id)
                .is_some_and(|facts| facts.package.is_some())
        {
            label.push_str(&format!(" ({name})"));
        }
        if let Some(version) = flow["pending_version"].as_u64()
            && flow["approved_version"].is_number()
        {
            parts.push(format!("v{version} waits for approval"));
        }
        if flow["needs_reconcile"] == true {
            parts.push("a run needs the person's decision".into());
        }
        if place != Place::Off
            && flow["state"] == "enabled"
            && let Some(how) = failure(flow)
        {
            let run = &flow["last_run"];
            let mut failed = how.to_owned();
            if let Some(at) = self.time(run["ended_at"].as_i64()) {
                failed.push_str(&format!(" {at}"));
            }
            if let Some(error) = run["error"].as_str().or(run["error_kind"].as_str()) {
                failed.push_str(&format!(": {}", short(error)));
            }
            parts.push(failed);
        }
        format!("{label}: {}", parts.join("; "))
    }

    /// The names of `flows`. Where several have the same one, each also shows
    /// the values that only it has, or else its id.
    fn told_apart(&self, flows: &[&Value]) -> Vec<String> {
        let name = |flow: &Value| -> String {
            let id = field(flow, "flow_id");
            self.text.names.get(id).map_or(id, String::as_str).into()
        };
        let mut groups = BTreeMap::<String, Vec<&str>>::new();
        for flow in flows {
            let group = groups.entry(name(flow)).or_default();
            group.push(field(flow, "flow_id"));
        }
        let mut labels = Vec::new();
        for (name, ids) in groups {
            if let [_] = ids[..] {
                labels.push(name);
                continue;
            }
            let differences: Vec<_> = ids.iter().map(|id| self.difference(id, &ids)).collect();
            let distinct: BTreeSet<_> = differences.iter().flatten().collect();
            let enough = distinct.len() == ids.len();
            for (id, difference) in ids.iter().zip(&differences) {
                let difference = difference.as_deref().filter(|_| enough).unwrap_or(id);
                labels.push(format!("{name} ({difference})"));
            }
        }
        labels
    }

    /// The values of the copy `id` that aren't the same in all of `ids`.
    fn difference(&self, id: &str, ids: &[&str]) -> Option<String> {
        let own = self.text.facts.get(id)?.values.as_object()?;
        let parts: Vec<_> = own
            .iter()
            .filter(|(key, value)| {
                ids.iter().any(|other| {
                    let facts = self.text.facts.get(*other);
                    facts.is_none_or(|facts| facts.values[key.as_str()] != **value)
                })
            })
            .map(|(key, value)| {
                let value = value.as_str().map_or_else(|| value.to_string(), Into::into);
                let mut chars = value.chars().map(|c| if c.is_control() { ' ' } else { c });
                let mut value: String = chars.by_ref().take(VALUE_CHARS).collect();
                if chars.next().is_some() {
                    value.push('…');
                }
                format!("{key} {value}")
            })
            .collect();
        (!parts.is_empty()).then(|| parts.join(", "))
    }

    /// Everything about one flow, on one line.
    fn details(&self, flow: &Value) -> String {
        let id = field(flow, "flow_id");
        let facts = self.text.facts.get(id);
        let mut line = match self.text.names.get(id) {
            Some(name) => format!("{name} ({id}): "),
            None => format!("{id}: "),
        };
        line.push_str(self.state(flow).trim_end_matches('.'));
        if flow["over"].is_null() && flow["state"] == "enabled" {
            if let Some(next) = self.time(self.next_run(flow)) {
                line.push_str(&format!(", next run {next}"));
            }
            if facts.is_some_and(|facts| facts.events) {
                line.push_str(", starts on events");
            }
        }
        let mut say = |sentence: String| line.push_str(&format!(". {sentence}"));
        if let Some(reason) = flow["over_reason"].as_str() {
            say(reason.trim_end_matches('.').to_owned());
        }
        say(if flow["approved_version"].is_number() {
            format!("Version {}", version(&flow["approved_version"]))
        } else {
            "No approved version".into()
        });
        if let Some(version) = flow["pending_version"].as_u64() {
            say(format!("Version {version} waits for approval"));
        }
        if flow["needs_reconcile"] == true {
            say("A run needs the person's decision".into());
        }
        if let Some((package, values)) =
            facts.and_then(|facts| Some((facts.package.as_ref()?, &facts.values)))
        {
            let values = if values.is_null() {
                "{}".into()
            } else {
                values.to_string()
            };
            say(format!("Made from {package} with params {values}"));
        }
        if flow["over"].is_null()
            && let Some(end) = self.time(flow["expires_at"].as_i64())
        {
            say(format!("Ends {end}"));
        }
        let run = &flow["last_run"];
        if run.is_object() {
            let mut last = format!(
                "Last run {}",
                failure(flow).unwrap_or_else(|| field(run, "state"))
            );
            if let Some(at) = self.time(run["ended_at"].as_i64()) {
                last.push_str(&format!(" {at}"));
            }
            last.push_str(&format!(" ({})", field(run, "run_id")));
            let why: Vec<_> = [&run["error_kind"], &run["error"]]
                .into_iter()
                .filter_map(Value::as_str)
                .collect();
            if !why.is_empty() {
                last.push_str(&format!(": {}", why.join(": ").trim_end_matches('.')));
            }
            say(last);
        } else {
            say("No run yet".into());
        }
        if let Some(template) = self.text.settable.get(id) {
            say(format!(
                "To change settings, instantiate {template} without expires_in; omitted params use their defaults"
            ));
        }
        line.push('.');
        line
    }
}

#[cfg(test)]
#[path = "list_tests.rs"]
mod tests;
