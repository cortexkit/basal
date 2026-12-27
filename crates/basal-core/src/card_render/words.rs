//! Every word a flow approval card's structured members show. The person reads
//! these on the phone and the desktop, so each phrase names what the flow does
//! in plain words; `structure.rs` decides which facts appear, this file only
//! says them.

use super::AgentNames;
use super::structure::{
    Event, Fetch, FlowCardFacts, Key, Mention, Op, ROW_TEXT_MAX_BYTES, Runs, Schedule, Secret,
    SecretSelector, Sink, catalog_event, catalog_module, clean, dynamic_operation,
    operation_description,
};
use crate::templates::is_placeholder;
use serde_json::Value;
use std::collections::BTreeSet;

/// The manifest's placeholder for the module chosen when the flow is set up.
const CHOSEN_MODULE: &str = "$params.module";
/// The manifest's placeholder for the agent that installed the flow.
const SELF_AGENT: &str = "$self";
/// The manifest's placeholder for the agents of an audience-scoped flow; each
/// write names one of them.
const AUDIENCE_AGENT: &str = "$audience";

pub(super) fn label(key: &Key) -> String {
    match key {
        Key::Runs => "Runs".into(),
        Key::Reads => "Can read".into(),
        Key::ChangesData => "Can change".into(),
        Key::Web => "Reaches the web".into(),
        Key::Secrets => "Uses secrets".into(),
        Key::Undeclared => "Can call".into(),
        Key::Sinks => "Notifies".into(),
        Key::Setup(parameter) if parameter == "module" => "Can be set up for".into(),
        Key::Setup(parameter) => format!("Choices for {parameter}"),
        Key::Script => "Script".into(),
    }
}

pub(super) fn none() -> String {
    "Nothing".into()
}

pub(super) fn and_more(count: usize) -> String {
    format!("and {count} more")
}

pub(super) fn against(version: Option<i64>) -> String {
    match version {
        Some(version) => format!("version {version}, which you approved"),
        None => "the version you approved".into(),
    }
}

/// Show whole minutes instead of making the reader count seconds. Never round.
fn interval(raw: &str) -> String {
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (count, unit) = raw.split_at(split);
    let unit = match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        _ => return format!("every {raw}"),
    };
    match count.parse::<u64>() {
        Ok(60) if unit == "second" => "every minute".into(),
        Ok(n) if unit == "second" && n > 60 && n.is_multiple_of(60) => {
            format!("every {} minutes", n / 60)
        }
        Ok(1) => format!("every {unit}"),
        Ok(count) => format!("every {count} {unit}s"),
        Err(_) => format!("every {raw}"),
    }
}

fn cron_number(field: &str, max: u8) -> Option<u8> {
    if field.is_empty() || field.len() > 2 || !field.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    field.parse::<u8>().ok().filter(|&n| n <= max)
}

fn cron_step(field: &str, period: u8) -> Option<u8> {
    let step = cron_number(field.strip_prefix("*/")?, period)?;
    // At the next hour or day the cron starts counting from zero again.
    (step >= 2 && period.is_multiple_of(step)).then_some(step)
}

/// Only paraphrase five-field patterns whose fields all have a known meaning.
fn cron_words(cron: &str, zone: &str) -> Option<String> {
    let mut fields = cron.split_ascii_whitespace();
    let (minute, hour, day, month, weekday) = (
        fields.next()?,
        fields.next()?,
        fields.next()?,
        fields.next()?,
        fields.next()?,
    );
    if day != "*" || month != "*" || fields.next().is_some() {
        return None;
    }
    if weekday == "*" {
        if hour == "*" {
            return Some(if minute == "*" {
                "every minute".into()
            } else if let Some(step) = cron_step(minute, 60) {
                format!("every {step} minutes")
            } else {
                match cron_number(minute, 59)? {
                    0 => "every hour".into(),
                    minute => format!("every hour at :{minute:02}"),
                }
            });
        }
        if cron_number(minute, 59) == Some(0)
            && let Some(step) = cron_step(hour, 24)
        {
            return Some(format!("every {step} hours"));
        }
    }
    let minute = cron_number(minute, 59)?;
    let hour = cron_number(hour, 23)?;
    // The scheduler's croner parser uses 0 and 7 for Sunday, and 1 for Monday.
    let day = match weekday {
        "*" => "daily",
        "1-5" => "weekdays",
        "0" | "7" => "Sundays",
        "1" => "Mondays",
        "2" => "Tuesdays",
        "3" => "Wednesdays",
        "4" => "Thursdays",
        "5" => "Fridays",
        "6" => "Saturdays",
        _ => return None,
    };
    let zone = if zone.is_empty() { " (UTC)" } else { zone };
    Some(format!("{day} at {hour:02}:{minute:02}{zone}"))
}

/// Parameter descriptions read as a continuation of the Runs label. Fixed
/// schedules keep their leading capital when they appear in a row by themselves.
pub(super) fn schedule(schedule: &Schedule, standalone: bool) -> String {
    let zone = if schedule.timezone.is_empty() {
        String::new()
    } else if is_placeholder(&schedule.timezone) {
        " in a time zone each Fonso sets".into()
    } else {
        format!(" ({})", schedule.timezone)
    };
    let phrase = if let Some(value) = &schedule.interval {
        if is_placeholder(value) {
            return "on an interval each Fonso sets".into();
        }
        interval(value)
    } else if let Some(cron) = &schedule.cron {
        if is_placeholder(cron) {
            return "on a schedule each Fonso sets".into();
        }
        cron_words(cron, &zone).unwrap_or_else(|| format!("on the schedule `{cron}`{zone}"))
    } else if let Some(at) = &schedule.at {
        if is_placeholder(at) {
            return "once, at a time each Fonso sets".into();
        }
        format!("once, at {at}{zone}")
    } else {
        "on a schedule".into()
    };
    if standalone {
        capitalized(phrase)
    } else {
        phrase
    }
}

fn summary_clause(summary: &str) -> Option<String> {
    let summary = one_line(&clean(summary, false));
    let clause = summary.strip_suffix('.').unwrap_or(&summary).trim_end();
    let clause = clause.strip_prefix("When ").unwrap_or(clause);
    let first = clause.split(' ').next()?;
    if matches!(
        first,
        "A" | "An"
            | "The"
            | "Some"
            | "Somebody"
            | "Someone"
            | "One"
            | "Another"
            | "Each"
            | "Every"
            | "Any"
            | "New"
            | "No"
    ) {
        Some(format!(
            "{}{}",
            first.to_ascii_lowercase(),
            &clause[first.len()..]
        ))
    } else {
        (!clause.is_empty()).then(|| clause.to_owned())
    }
}

fn event_clause(catalog: &[Value], module: &str, event: &Event) -> String {
    catalog_event(catalog, module, event)
        .and_then(|declaration| declaration["summary"].as_str())
        .and_then(summary_clause)
        .unwrap_or_else(|| {
            one_line(&clean(
                &format!(
                    "{} sends {}",
                    module_name(catalog, module),
                    event.name.replace(['_', '.'], " ")
                ),
                false,
            ))
        })
}

fn event_sentence(earlier: &[String], last: &str, budget: usize) -> String {
    let full = if earlier.is_empty() {
        format!("When {last}")
    } else {
        format!("When {} or {last}", earlier.join(", "))
    };
    if full.len() <= budget {
        return full;
    }

    // Leave room for the omission count before keeping each whole clause.
    let mut prefix = "When ".to_owned();
    let mut tail = None;
    for (i, clause) in earlier.iter().enumerate() {
        let separator = if i == 0 { "" } else { ", " };
        let omitted = format!(" or one of {} other events", earlier.len() - i);
        if prefix.len() + separator.len() + clause.len() + omitted.len() > budget {
            break;
        }
        prefix.push_str(separator);
        prefix.push_str(clause);
        tail = Some(omitted);
    }
    if let Some(tail) = tail {
        prefix.push_str(&tail);
        prefix
    } else if earlier.is_empty() {
        "When the event occurs".into()
    } else {
        format!("When one of {} events occurs", earlier.len() + 1)
    }
}

pub(super) fn capitalized(text: String) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => text,
    }
}

pub(super) fn runs(
    runs: &Runs,
    facts: &FlowCardFacts,
    catalog: &[Value],
    on_create: Option<String>,
) -> Vec<String> {
    let events = runs
        .events
        .iter()
        .flat_map(|event| {
            facts
                .modules_for(&event.module)
                .into_iter()
                .map(move |module| event_clause(catalog, module, event))
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut parts = Vec::new();
    let manual = if events.is_empty() && runs.schedule.is_none() && on_create.is_none() {
        "Only when started by hand"
    } else {
        "Also when started by hand"
    };
    if let Some((last, earlier)) = events.split_last() {
        let backup = runs.schedule.as_ref().map_or_else(String::new, |value| {
            format!(", and {} as a backup", schedule(value, false))
        });
        // Reserve room for the other Runs wording, including the compact view's
        // two-byte separator. Creation settings are listed separately.
        let reserved = backup.len() + if runs.manual { manual.len() + 2 } else { 0 };
        let mut sentence =
            event_sentence(earlier, last, ROW_TEXT_MAX_BYTES.saturating_sub(reserved));
        sentence.push_str(&backup);
        parts.push(sentence);
    } else if let Some(value) = &runs.schedule {
        parts.push(schedule(value, true));
    }
    parts.extend(on_create);
    if runs.manual {
        parts.push(manual.into());
    }
    parts
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Keep the first sentence, with an ellipsis if it exceeds 200 characters.
fn short_description(text: &str) -> String {
    let text = one_line(&clean(text, false));
    let sentence_end = text.char_indices().find_map(|(at, c)| {
        let next = text[at + c.len_utf8()..].chars().next();
        matches!(c, '.' | '!' | '?')
            .then_some(at + c.len_utf8())
            .filter(|_| next.is_none_or(char::is_whitespace))
    });
    let sentence = sentence_end.map_or(text.as_str(), |end| &text[..end]);
    let mut chars = sentence.chars();
    let clipped: String = chars.by_ref().take(200).collect();
    if chars.next().is_none() {
        clipped
    } else {
        let mut clipped: String = sentence.chars().take(199).collect();
        clipped.push('…');
        clipped
    }
}

fn display_name<'a>(catalog: &'a [Value], module: &str) -> Option<&'a str> {
    catalog_module(catalog, module)?["display_name"]
        .as_str()
        .filter(|name| !name.trim().is_empty())
}

pub(super) fn module_name(catalog: &[Value], module: &str) -> String {
    clean(display_name(catalog, module).unwrap_or(module), false)
}

fn readable_name(name: &str) -> String {
    one_line(&name.replace(['.', '_', '-'], " "))
}

pub(super) fn operation_lines<'a>(
    facts: &FlowCardFacts,
    catalog: &[Value],
    operations: impl IntoIterator<Item = &'a Op>,
) -> Vec<String> {
    let mut lines = BTreeSet::new();
    for op in operations {
        let modules = facts.modules_for(&op.module);
        if modules.is_empty() {
            lines.insert(format!("the chosen module: {}", readable_name(&op.name)));
        }
        for module in modules {
            // A plugin tool's row carries its own access line, already naming
            // the plugin ("Linear: List issues."), so no module name is added.
            if let Some(line) = dynamic_operation(catalog, module, &op.name)
                .and_then(|row| row["description"].as_str())
                .map(short_description)
                .filter(|text| !text.is_empty())
            {
                lines.insert(line);
                continue;
            }
            let description = operation_description(catalog, module, &op.name)
                .map(|text| short_description(&text))
                .filter(|text| !text.is_empty())
                .unwrap_or_else(|| readable_name(&op.name));
            let name = display_name(catalog, module)
                .map(|name| clean(name, false))
                .unwrap_or_else(|| readable_name(module));
            lines.insert(format!("{name}: {description}"));
        }
    }
    lines.into_iter().collect()
}

/// One operation in its provider's own words, for a reader that checks the text
/// strictly: one clean line of at most `max` characters. `None` when the catalog
/// has no description.
pub(super) fn operation_text(
    catalog: &[Value],
    module: &str,
    op: &str,
    max: usize,
) -> Option<String> {
    let description = short_description(&operation_description(catalog, module, op)?);
    if description.is_empty() {
        return None;
    }
    // A plugin tool's own line already names the plugin.
    let text = if dynamic_operation(catalog, module, op).is_some() {
        description
    } else {
        format!("{}: {description}", module_name(catalog, module))
    };
    let text = one_line(&clean(&text, false));
    if text.chars().count() <= max {
        return Some(text);
    }
    let mut cut: String = text.chars().take(max - 1).collect();
    cut.truncate(cut.trim_end().len());
    cut.push('…');
    Some(cut)
}

fn configured(value: &str) -> String {
    value.strip_prefix("$params.").map_or_else(
        || value.to_owned(),
        |parameter| format!("the {parameter} it is set up with"),
    )
}

pub(super) fn file(root: &str) -> String {
    format!("Files under {}", configured(root))
}

pub(super) fn git(root: &str) -> String {
    format!("Git repository at {}", configured(root))
}

fn method_list(methods: &std::collections::BTreeSet<String>) -> String {
    let mut ordered: Vec<&str> = basal_host::builtins::net::METHODS
        .iter()
        .copied()
        .filter(|method| methods.contains(*method))
        .collect();
    let mut other: Vec<&str> = methods
        .iter()
        .filter(|method| !basal_host::builtins::net::METHODS.contains(&method.as_str()))
        .map(String::as_str)
        .collect();
    other.sort_unstable();
    ordered.extend(other);
    ordered.join(", ")
}

pub(super) fn fetch(fetch: &Fetch) -> String {
    let host = configured(&fetch.host);
    if fetch.methods.is_empty() {
        format!("{host} (no methods)")
    } else if fetch.methods.len() == basal_host::builtins::net::METHODS.len()
        && basal_host::builtins::net::METHODS
            .iter()
            .all(|method| fetch.methods.contains(*method))
    {
        host
    } else {
        format!("{host} ({})", method_list(&fetch.methods))
    }
}

pub(super) fn web_change(fetch: &Fetch) -> String {
    format!(
        "Web requests to {} ({})",
        configured(&fetch.host),
        method_list(&fetch.methods)
    )
}

pub(super) fn secret(secret: &Secret) -> String {
    let selector = match &secret.selector {
        SecretSelector::Name(name) => name.clone(),
        SecretSelector::Provider(provider) => format!("{provider} provider"),
        SecretSelector::Credential { id, name } => match name {
            Some(name) => format!("{name} (credential {id})"),
            None => format!("credential {id}"),
        },
    };
    format!("{selector} for {}", secret.host)
}

/// What a wait grant allows, said as a change to data.
pub(super) const RESOLVES_WAITS: &str = "Resolves board waits";

/// A notice grant: messages to the person, up to a severity.
pub(super) fn notices(severity: Option<&str>) -> String {
    format!("notices up to {}", severity.unwrap_or("attention"))
}

pub(super) fn mention(mention: &Mention, names: &AgentNames) -> String {
    format!(
        "{}, by a mention in the room {}",
        names.label(&mention.agent),
        mention.room
    )
}

pub(super) fn sink(sink: &Sink, names: &AgentNames) -> String {
    match sink.kind.as_deref() {
        Some("notice") => return format!("You, with {}", notices(sink.severity.as_deref())),
        Some("wait") => return RESOLVES_WAITS.into(),
        _ => {}
    }
    let target = match (&sink.agent, &sink.room) {
        (Some(agent), _) if agent == SELF_AGENT => "This Fonso".to_owned(),
        (Some(agent), _) if agent == AUDIENCE_AGENT => {
            sink.audience_recipient.as_deref().map_or_else(
                || "A Fonso in its audience".to_owned(),
                |id| names.label(id),
            )
        }
        (Some(agent), _) => names.label(agent),
        (None, Some(room)) => format!("The room {room}"),
        (None, None) => "Its owner".to_owned(),
    };
    let how = match sink.delivery.as_deref() {
        Some("wake") => ", waking it",
        Some("ride") => ", with its next message",
        Some("silent") => ", quietly",
        _ => "",
    };
    let through = if sink.break_through {
        ", even during do-not-disturb"
    } else {
        ""
    };
    format!("{target}{how}{through}")
}

/// Compact install reviews name the recipient as a Fonso and lead with
/// whether a digest may wake it. This deliberately leaves the older card row
/// wording above unchanged.
pub(super) fn notification(sink: &Sink) -> String {
    let recipient = match sink.agent.as_deref() {
        None | Some(SELF_AGENT) => "this Fonso".to_owned(),
        Some(AUDIENCE_AGENT) => "a Fonso in its audience".to_owned(),
        Some(agent) => agent.to_owned(),
    };
    if sink.delivery.as_deref() == Some("wake") {
        let through = if sink.break_through {
            ", even during do-not-disturb"
        } else {
            ""
        };
        format!("Wakes {recipient}{through}")
    } else {
        let recipient = if recipient.starts_with("this Fonso") || recipient.starts_with("a Fonso") {
            capitalized(recipient)
        } else {
            recipient
        };
        format!("{recipient}, without waking it")
    }
}

pub(super) fn script_changed() -> String {
    "New version. The source view shows it.".into()
}

pub(super) fn script_unverified() -> String {
    "Automations couldn't load the approved version's script, so it can't say whether the script changed. The source view shows this version.".into()
}

pub(super) fn missing_event(event: &Event, backup: Option<&Schedule>) -> String {
    // Module ids stay as written; only the placeholder phrase is capitalized.
    let who = if event.module == CHOSEN_MODULE {
        "The chosen module".to_owned()
    } else {
        event.module.clone()
    };
    match backup {
        Some(backup) => format!(
            "{who} doesn't send its {} event yet, so for now this automation runs only {}.",
            event.name,
            schedule(backup, false)
        ),
        None => format!(
            "{who} doesn't send its {} event yet, so this automation won't run until it does.",
            event.name
        ),
    }
}

#[cfg(test)]
mod sink_words_tests {
    use super::*;

    fn sink(agent: &str) -> Sink {
        Sink {
            kind: Some("digest".into()),
            agent: Some(agent.into()),
            audience_recipient: None,
            room: None,
            delivery: Some("wake".into()),
            break_through: false,
            severity: None,
        }
    }

    #[test]
    fn seconds_are_only_converted_to_exact_minutes() {
        assert_eq!(interval("60s"), "every minute");
        assert_eq!(interval("600s"), "every 10 minutes");
        assert_eq!(interval("601s"), "every 601 seconds");
    }

    #[test]
    fn manifest_placeholders_are_said_in_words() {
        let names = AgentNames::default();
        assert_eq!(super::sink(&sink("$self"), &names), "This Fonso, waking it");
        assert_eq!(
            super::sink(&sink("$audience"), &names),
            "A Fonso in its audience, waking it"
        );
        assert_eq!(super::sink(&sink("ag_1"), &names), "ag_1, waking it");
    }
}
