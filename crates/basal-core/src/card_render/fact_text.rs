//! Plain-text renderers for flow and package approval card facts.
//!
//! The phone shows each fact as a label and a short phrase, so every renderer
//! reads one manifest or Basal field and returns human text, never JSON.
//! A renderer returns `None` when its field is absent or empty, and the card
//! then leaves that row out instead of showing a placeholder.

use serde_json::Value;

use super::AgentNames;
use crate::manifest::TemplateLifetime;

/// Names the agent a grant points at, in words the operator recognises.
pub(super) fn agent(raw: &str, names: &AgentNames) -> String {
    match raw {
        "$self" => "this Fonso".into(),
        "$audience" => "a Fonso in that audience, chosen per write".into(),
        id => names.label(id),
    }
}

/// The agent in a grant's `agent` member.
fn named(member: &Value, names: &AgentNames) -> String {
    member
        .as_str()
        .map_or_else(|| "an unnamed Fonso".into(), |raw| agent(raw, names))
}

/// Upper-cases the first letter so a value reads as a phrase on its own row.
pub(super) fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Upper-cases a leading "this Fonso" or "a Fonso" phrase, and leaves a
/// value that starts with an agent id as written, since ids are case-sensitive.
fn capitalize_phrase(text: &str) -> String {
    if text.starts_with("this Fonso") || text.starts_with("a Fonso") {
        capitalize(text)
    } else {
        text.into()
    }
}

/// A scalar shown as written: strings without quotes, numbers and booleans
/// as their digits or words. Empty strings, lists, objects and null are absent.
pub(super) fn scalar(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(flag) => Some(if *flag { "yes" } else { "no" }.into()),
        _ => None,
    }
}

/// Any manifest value as plain words, for bounds this module has no
/// dedicated phrase for. Lists are joined with commas and objects become
/// `key value` pairs, so nothing is hidden and nothing reads as JSON.
fn words(value: &Value) -> String {
    match value {
        Value::Array(items) => items.iter().map(words).collect::<Vec<_>>().join(", "),
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| format!("{key} {}", words(value)))
            .collect::<Vec<_>>()
            .join(", "),
        Value::Null => "none".into(),
        other => scalar(Some(other)).unwrap_or_default(),
    }
}

fn agents_of(value: &Value, names: &AgentNames) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|raw| agent(raw, names))
        .collect()
}

/// `sinks`: who receives the flow's digests and whether a digest may wake them.
pub(super) fn digests(
    sinks: Option<&Value>,
    names: &AgentNames,
    works_for: Option<&Value>,
) -> Option<String> {
    let lines = sinks?
        .as_array()?
        .iter()
        .filter(|sink| {
            !["wait", "room", "notice"]
                .iter()
                .any(|kind| sink["kind"] == *kind)
        })
        .map(|sink| {
            let who = match works_for.filter(|_| sink["agent"] == "$audience") {
                Some(target) if target["kind"] == "agent" => named(&target["id"], names),
                Some(_) => "One of these Fonsos, chosen each time".into(),
                None => named(&sink["agent"], names),
            };
            let delivery = match sink["digest_max"].as_str() {
                Some("wake") => "may wake it".to_string(),
                Some("piggyback") => "delivered with its next turn".to_string(),
                Some("silent") => "kept silent, never wakes it".to_string(),
                Some(other) => format!("delivery {other}"),
                None => "delivery not stated".to_string(),
            };
            let breaks = if sink["break_through"].as_bool() == Some(true) {
                ", may break through quiet hours"
            } else {
                ""
            };
            format!("{who}, {delivery}{breaks}")
        })
        .collect::<Vec<_>>();
    (!lines.is_empty()).then(|| capitalize_phrase(&lines.join("; ")))
}

/// A list of agent names, such as `status`.
pub(super) fn agents(list: Option<&Value>, names: &AgentNames) -> Option<String> {
    let agents = agents_of(list?, names);
    (!agents.is_empty()).then(|| capitalize_phrase(&agents.join(", ")))
}

/// Board reads describe the whole approved audience, not a write recipient.
pub(super) fn board_reads(manifest: &Value, names: &AgentNames) -> Option<String> {
    let audience = &manifest["audience"];
    let boards = manifest["board_read"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .map(|target| match target {
            "$audience" => match audience["kind"].as_str() {
                Some("agent") => match audience["id"].as_str() {
                    Some(id) => (agent(id, names), false),
                    None => ("the Fonso it runs for".into(), false),
                },
                Some("global") => (
                    "any Fonso in any workspace, chosen on each read".into(),
                    true,
                ),
                _ => (
                    "any Fonso in its audience, chosen on each read".into(),
                    true,
                ),
            },
            target => (agent(target, names), false),
        })
        .collect::<Vec<(String, bool)>>();
    match boards.as_slice() {
        [] => None,
        [(name, false)] => Some(format!("What's on {name}'s board")),
        _ => {
            let boards = boards
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>();
            Some(format!("Boards of {}", boards.join(", ")))
        }
    }
}

/// `claims`: which agent's idle time the flow may claim.
pub(super) fn claims(claims: Option<&Value>, names: &AgentNames) -> Option<String> {
    let lines = claims?
        .as_array()?
        .iter()
        .map(|claim| {
            let who = named(&claim["agent"], names);
            match claim["source_kind"].as_str() {
                Some("idleness") => format!("{who}, when it is idle"),
                Some(kind) => format!("{who}, {kind}"),
                None => who,
            }
        })
        .collect::<Vec<_>>();
    (!lines.is_empty()).then(|| capitalize_phrase(&lines.join("; ")))
}

/// `facts`: whose facts the flow may read, and whether private text is included.
pub(super) fn facts_access(facts: Option<&Value>, names: &AgentNames) -> Option<String> {
    let facts = facts?;
    let targets = facts.get("targets")?;
    let with_text = facts["text"].as_bool() == Some(true);
    if targets
        .as_array()
        .is_some_and(|targets| targets.iter().any(|target| target == "$audience"))
    {
        if with_text {
            // A global facts grant cannot include private text.
            return Some(
                "Facts for every Fonso (global audience); private text is not granted".into(),
            );
        }
        return Some("How busy every Fonso is (global audience): its status, model and chat, and counts of its work, questions and messages. It can't see what they say.".into());
    }
    let agents = agents_of(targets, names);
    let (last, rest) = agents.split_last()?;
    if with_text {
        return Some(format!("Facts and private text for {}", agents.join(", ")));
    }
    if rest.is_empty() {
        return Some(format!(
            "How busy {last} is: its status, model and chat, and counts of its work, questions and messages. It can't see what they say."
        ));
    }
    let first = rest.join(", ");
    Some(format!(
        "How busy {first} and {last} are: their status, model and chat, and counts of their work, questions and messages. It can't see what they say."
    ))
}

/// `board`: which board lanes the flow may post to.
pub(super) fn board(lanes: Option<&Value>, names: &AgentNames) -> Option<String> {
    let lines = lanes?
        .as_array()?
        .iter()
        .map(|lane| {
            let who = named(&lane["agent"], names);
            match lane["title"].as_str() {
                Some(title) => format!("{who}, lane {title}"),
                None => who,
            }
        })
        .collect::<Vec<_>>();
    (!lines.is_empty()).then(|| capitalize_phrase(&lines.join("; ")))
}
/// Splits a manifest duration such as `15m` or `1d` into a count and a unit.
fn duration(raw: &str) -> Option<(u64, &'static str)> {
    let split = raw.find(|c: char| !c.is_ascii_digit())?;
    let count = raw[..split].parse().ok()?;
    let unit = match &raw[split..] {
        "ms" => "millisecond",
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        _ => return None,
    };
    Some((count, unit))
}

/// `15m` as `15 minutes`, `1d` as `1 day`; anything else as written.
pub(super) fn span(raw: &str) -> String {
    match duration(raw) {
        Some((1, unit)) => format!("1 {unit}"),
        Some((count, unit)) => format!("{count} {unit}s"),
        None => raw.into(),
    }
}
/// `1d` as `day`, `12h` as `12 hours`, for phrases like "per day".
fn per(raw: &str) -> String {
    match duration(raw) {
        Some((1, unit)) => unit.into(),
        _ => span(raw),
    }
}

/// `llm.token_cap`: the token budget, such as `1234 tokens per day`.
pub(super) fn token_limit(cap: Option<&Value>) -> Option<String> {
    let cap = cap?;
    if let Some(tokens) = cap.as_u64() {
        return Some(format!("{tokens} tokens"));
    }
    let tokens = cap.get("tokens")?.as_u64()?;
    Some(match cap["window"].as_str() {
        Some(window) => format!("{tokens} tokens per {}", per(window)),
        None => format!("{tokens} tokens"),
    })
}

/// `llm.max_output`: the most tokens one model reply may produce.
pub(super) fn output_limit(max: Option<&Value>) -> Option<String> {
    Some(format!("{} tokens per reply", max?.as_u64()?))
}

/// `model_cost_usd.per_run`: the declared dollar cap, without the rolling cap.
pub(super) fn model_spend(per_run: Option<&Value>) -> Option<String> {
    let usd = per_run?
        .as_f64()
        .filter(|usd| usd.is_finite() && *usd >= 0.0)?;
    // Round the decimal digits: scaling a float before taking its ceiling can
    // turn an exact cent amount like $0.07 into $0.08.
    let decimal = usd.abs().to_string();
    let (whole, fraction) = decimal.split_once('.').unwrap_or((&decimal, ""));
    let places = if usd < 0.01 {
        fraction.len().clamp(2, 9)
    } else {
        2
    };
    let kept = fraction.len().min(places);
    let mut digits = format!("{whole}{:0<places$}", &fraction[..kept]).into_bytes();
    if fraction[kept..].bytes().any(|digit| digit != b'0') {
        if let Some(last) = digits.iter().rposition(|&digit| digit != b'9') {
            digits[last] += 1;
            digits[last + 1..].fill(b'0');
        } else {
            digits.fill(b'0');
            digits.insert(0, b'1');
        }
    }
    let decimal_at = digits.len() - places;
    while digits.len() > decimal_at + 2 && digits.last() == Some(&b'0') {
        digits.pop();
    }
    digits.insert(decimal_at, b'.');
    let amount = String::from_utf8(digits).expect("decimal digits are ASCII");
    Some(format!("up to ${amount} per run"))
}

/// `model_cost_usd.per_run` as integer nanodollars, rounded up.
///
/// The phone apps need the cap as a number, so the card carries the per-run
/// cap times 10^9. The multiplier is applied to the decimal text, never to
/// the binary float, so an exact decimal like 0.07 becomes exactly 70000000.
/// Any remainder rounds up: 0.0000000001 becomes 1. Returns `None` when no
/// cap is declared, or when the cap is negative or not a number, matching
/// the fact row's absence.
pub(super) fn model_cost_nanousd(per_run: Option<&Value>) -> Option<u64> {
    let value = per_run?;
    if !value.is_number() {
        return None;
    }
    // Mirror the fact row: only finite, non-negative caps appear. JSON
    // numbers are always finite, but a stored manifest could hold anything.
    if let Some(as_float) = value.as_f64() {
        if !as_float.is_finite() || as_float < 0.0 {
            return None;
        }
        if as_float == 0.0 {
            return Some(0);
        }
    }
    let text = value.to_string();
    if text.starts_with('-') {
        return None;
    }
    let text = text.strip_prefix('+').unwrap_or(&text);
    let (mantissa, exp) = match text.find(['e', 'E']) {
        Some(at) => {
            let exp: i64 = text[at + 1..].parse().ok()?;
            (&text[..at], exp)
        }
        None => (text, 0),
    };
    let (whole, fraction) = match mantissa.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (mantissa, ""),
    };
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    if !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let stripped = digits.trim_start_matches('0');
    if stripped.is_empty() {
        return Some(0);
    }
    let shift = exp - fraction.len() as i64 + 9;
    if shift >= 0 {
        // Appending zeros multiplies by 10^shift without float error.
        if shift > 30 {
            return None;
        }
        let total = stripped.len() + shift as usize;
        // u64::MAX has 20 decimal digits; anything longer overflows.
        if total > 20 {
            return None;
        }
        let mut decimal = String::with_capacity(total);
        decimal.push_str(stripped);
        decimal.extend(std::iter::repeat_n('0', shift as usize));
        decimal.parse::<u64>().ok()
    } else {
        let places = (-shift) as usize;
        if stripped.len() <= places {
            // A positive value below one nanodollar still rounds up to one.
            return Some(1);
        }
        let (high, low) = stripped.split_at(stripped.len() - places);
        let mut nanos: u64 = high.parse().ok()?;
        if low.bytes().any(|byte| byte != b'0') {
            nanos = nanos.checked_add(1)?;
        }
        Some(nanos)
    }
}

/// The warnings that belong to the decision itself, as sentences for the card's
/// open list. Several of one kind say it once.
pub(super) fn open_warnings(warnings: &Value) -> Vec<String> {
    let mut open: Vec<String> = Vec::new();
    let mut add = |sentence: String| {
        if !open.contains(&sentence) {
            open.push(sentence);
        }
    };
    for entry in warnings.as_array().into_iter().flatten() {
        match entry["code"].as_str() {
            Some("private_text_with_outbound_op" | "private_text_with_net_fetch") => add(
                "It can read private text and send data out, so private text could leave this computer."
                    .into(),
            ),
            // One line per operating system, and only this computer's applies.
            Some("protected_root") => entry["detail"]
                .as_str()
                .into_iter()
                .flat_map(str::lines)
                .filter(|line| {
                    (cfg!(target_os = "macos") && line.starts_with("On macOS,"))
                        || (cfg!(windows) && line.starts_with("On Windows,"))
                })
                .for_each(|line| add(line.replace("asks the operator", "asks you"))),
            _ => {}
        }
    }
    open
}

/// The remaining warnings as sentences for one fact. Basal sends a warning as
/// `{code, detail}`, where `detail` is the readable text and `code` only names
/// its kind, so the detail is read first. An entry that is not text still shows,
/// so a warning is never silently dropped.
pub(super) fn other_warnings(warnings: &Value) -> Option<String> {
    let entries: Vec<&Value> = match warnings {
        Value::Array(items) => items.iter().collect(),
        Value::Null => Vec::new(),
        other => vec![other],
    };
    let sentences = entries
        .into_iter()
        .filter(|entry| {
            !matches!(
                entry["code"].as_str(),
                Some(
                    "private_text_with_outbound_op"
                        | "private_text_with_net_fetch"
                        | "protected_root"
                )
            )
        })
        .map(|entry| {
            let text = entry
                .as_str()
                .or_else(|| entry.get("detail").and_then(Value::as_str))
                .or_else(|| entry.get("message").and_then(Value::as_str));
            match text {
                None => "Basal reported a warning that is not plain text.".into(),
                Some(text) if text.ends_with(['.', '!', '?']) => capitalize(text),
                Some(text) => format!("{}.", capitalize(text)),
            }
        })
        .collect::<Vec<_>>();
    (!sentences.is_empty()).then(|| sentences.join(" "))
}

/// Where a path setting may point. `plain` names the value beside literal roots
/// alone, and `in_project` names it when it may be in any registered project.
fn bounded_path(plain: &str, in_project: &str, under: &Value) -> Option<String> {
    let under = under.as_array()?;
    let literal: Vec<_> = under
        .iter()
        .filter(|root| *root != crate::project_folders::PROJECTS)
        .map(words)
        .collect();
    if literal.len() == under.len() {
        return Some(format!("A {plain} under {}", literal.join(" or ")));
    }
    let mut text = format!("A {in_project} in one of your projects on this computer");
    if !literal.is_empty() {
        text.push_str(&format!(" or under {}", literal.join(" or ")));
    }
    Some(text)
}

/// One template parameter's type, bounds and optional default.
pub(super) fn parameter(declaration: &Value) -> String {
    let fields = declaration.as_object();
    let field = |key: &str| declaration.get(key);
    let list = |key: &str, joiner: &str| {
        field(key)
            .and_then(Value::as_array)
            .map(|items| items.iter().map(words).collect::<Vec<_>>().join(joiner))
    };
    // A parameter's title and labels are wording for the apps and bound
    // nothing, so the card describes the declaration without them.
    let known = |keys: &[&str]| {
        fields.is_some_and(|fields| {
            fields.keys().all(|key| {
                matches!(key.as_str(), "type" | "title" | "labels" | "default")
                    || keys.contains(&key.as_str())
            })
        })
    };
    let range = |noun: &str, show: &dyn Fn(&Value) -> String| match (field("min"), field("max")) {
        (Some(min), Some(max)) => format!("{noun} from {} to {}", show(min), show(max)),
        (Some(min), None) => format!("{noun} of at least {}", show(min)),
        (None, Some(max)) => format!("{noun} of at most {}", show(max)),
        (None, None) => capitalize(noun),
    };
    let duration_words = |value: &Value| value.as_str().map(span).unwrap_or_else(|| words(value));
    let kind = field("type").and_then(Value::as_str);
    let rendered = match kind {
        Some("string") if known(&["max_bytes"]) => Some(match field("max_bytes") {
            Some(max) => format!("Text up to {} bytes", words(max)),
            None => "Text".into(),
        }),
        Some("integer") if known(&["min", "max"]) => Some(range("A whole number", &words)),
        Some("duration") if known(&["min", "max"]) => Some(range("A duration", &duration_words)),
        Some("enum") if known(&["values"]) => list("values", ", ").map(|v| format!("One of: {v}")),
        Some("path") if known(&["under"]) => {
            field("under").and_then(|under| bounded_path("path", "file", under))
        }
        Some("repo") if known(&["under"]) => {
            field("under").and_then(|under| bounded_path("repository", "Git repository", under))
        }
        Some("url") if known(&["hosts"]) => list("hosts", " or ").map(|v| format!("A URL on {v}")),
        Some("timestamp") if known(&["max_ahead"]) => Some(match field("max_ahead") {
            Some(ahead) => format!("A time at most {} ahead", duration_words(ahead)),
            None => "A time".into(),
        }),
        Some("cron") if known(&["max_per_day"]) => field("max_per_day").map(|max| {
            let runs = if max.as_u64() == Some(1) {
                "run"
            } else {
                "runs"
            };
            format!("Up to {} {runs} a day", words(max))
        }),
        Some("tz") if known(&["values"]) => match field("values") {
            None => Some("Any time zone".into()),
            Some(_) => list("values", ", ").map(|zones| {
                if zones.is_empty() {
                    "No time zones allowed".into()
                } else {
                    format!("One of: {zones}")
                }
            }),
        },
        _ => None,
    };
    let mut rendered = rendered.unwrap_or_else(|| {
        // A type or bound this card has no phrase for is still shown in full.
        let kind = field("type").map(words).unwrap_or_else(|| "unknown".into());
        let bounds = fields
            .into_iter()
            .flatten()
            .filter(|(key, _)| !matches!(key.as_str(), "type" | "default"))
            .map(|(key, value)| format!("{key} {}", words(value)))
            .collect::<Vec<_>>();
        if bounds.is_empty() {
            format!("Type {kind}")
        } else {
            format!("Type {kind}; {}", bounds.join("; "))
        }
    });
    if let Some(value) = field("default") {
        rendered.push_str(&format!(
            ", default {}",
            crate::templates::default_words(kind, value)
        ));
    }
    rendered
}

/// A template limit such as `At most 3`, `Up to 7 days` or `Until stopped`.
pub(super) fn template_limit(value: &Value) -> String {
    match value {
        Value::String(text)
            if TemplateLifetime::parse(text) == Some(TemplateLifetime::UntilStopped) =>
        {
            "Until stopped".into()
        }
        Value::String(text) => format!("Up to {}", span(text)),
        other => format!("At most {}", words(other)),
    }
}

#[cfg(test)]
mod tests {
    use crate::card_render::{
        CardInput, History, Version, catalog_install_compact_review, package,
    };
    use serde_json::json;

    #[test]
    fn ongoing_template_lifetime_is_worded_on_install_and_update_reviews() {
        let mut manifest = json!({
            "id":"repeating","version":1,"purpose":"Run every hour.",
            "explanation":"Checks for changes every hour.",
            "trigger":{"schedule":{"interval":"1h"}},
            "params":{},"template":{"max_per_agent":2,"max_lifetime":"7d"},
        });
        let script = "return true;";
        let before = manifest.to_string();
        manifest["version"] = json!(2);
        manifest["changes"] = json!("Allows copies to run until stopped.");
        manifest["template"]["max_lifetime"] = json!("until_stopped");
        let after = manifest.to_string();
        let previous = Version {
            manifest_json: &before,
            script,
        };
        let ongoing = Version {
            manifest_json: &after,
            script,
        };
        for (version, approved, words) in [
            (previous, None, "Up to 7 days"),
            (ongoing, None, "Until stopped"),
            (ongoing, Some(previous), "Until stopped"),
        ] {
            let history = || History {
                approved,
                has_earlier_version: approved.is_some(),
            };
            let card = package(&CardInput {
                version,
                history: history(),
                attempt: 1,
                install_id: "0123456789abcdef0123456789abcdef",
                provider: "cingulate",
                catalog: &[],
            })
            .unwrap();
            let expected = json!({"label":"How long a copy lives","value":words});
            assert!(
                card["facts"].as_array().unwrap().contains(&expected),
                "{card}"
            );
            let permission = json!({"label":"Permissions","value":
                "New copies can run until you stop them. Before, they ended after 7 days at most."});
            assert_eq!(
                card["facts"].as_array().unwrap().contains(&permission),
                approved.is_some()
            );

            let (review, update) = catalog_install_compact_review(version, history(), &[]).unwrap();
            assert!(
                review
                    .lines()
                    .any(|line| line == format!("How long a copy lives: {words}")),
                "{review}"
            );
            assert_eq!(update.is_some(), approved.is_some());
        }
    }
}
