use serde::Deserialize;
use serde_json::Value;

use crate::manifest::Audience;

use super::agent_names::one_line;
use super::{AgentNames, Author, Fact, FlowDetails, RenderError, fact_text, templates, words};

pub(super) fn manifest_facts(
    raw: &Value,
    hash: &str,
    flow: Option<&FlowDetails<'_>>,
    ordinary_flow: bool,
    names: &AgentNames,
    catalog_self_audience: Option<&str>,
) -> Result<Vec<Fact>, RenderError> {
    let mut facts = Vec::new();
    // Catalog approval binds the hash in its proof without showing it as text.
    if catalog_self_audience.is_none() {
        push(&mut facts, "Code hash", hash.to_owned());
    }
    if let Some(audience) = Option::<Audience>::deserialize(&raw["audience"])
        .map_err(|err| RenderError::new("elicitation_invalid_request", err.to_string()))?
    {
        let name = flow.and_then(|details| details.audience_name);
        // A single Fonso needs no limit on how many a run acts for.
        let single = ordinary_flow && matches!(audience, Audience::Agent { .. });
        let text = match audience {
            Audience::Global {} if ordinary_flow => "Every Fonso in every workspace".into(),
            Audience::Workspace { id } if ordinary_flow => {
                let name = name.map(one_line).filter(|name| !name.is_empty());
                format!("Every Fonso in the workspace {}", name.unwrap_or(id))
            }
            Audience::Agent { id } if ordinary_flow => match id.as_str() {
                "$self" => "This Fonso".into(),
                _ => names.label(&id),
            },
            Audience::Global {} => {
                "every Fonso in every workspace (global); only with your explicit approval".into()
            }
            Audience::Workspace { id } => {
                let name = name.unwrap_or(&id);
                let suffix = if flow.is_some_and(|details| details.workspace_name_error.is_some()) {
                    " (name unavailable)"
                } else {
                    ""
                };
                format!("every Fonso in workspace {name}{suffix}")
            }
            Audience::Agent { id } => match catalog_self_audience {
                Some(audience) if id == "$self" => audience.to_owned(),
                _ => format!("Fonso {}", name.unwrap_or(&id)),
            },
        };
        let label = if ordinary_flow {
            "Works for"
        } else {
            "Audience"
        };
        push(&mut facts, label, text);
        let delegates = raw["ops"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|op| op["for_target"] == "delegate")
            .map(|op| {
                format!(
                    "{} {}",
                    op["module"].as_str().unwrap_or_default(),
                    op["op"].as_str().unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>();
        if !delegates.is_empty() {
            push(
                &mut facts,
                if ordinary_flow {
                    "Can act for each of these Fonsos with"
                } else {
                    "Can act as each Fonso in the audience for"
                },
                delegates.join(", "),
            );
        }
        if !single {
            let max_targets = raw["max_targets"].as_u64().unwrap_or(64);
            push(
                &mut facts,
                "Acts for at most",
                format!("{max_targets} Fonsos per run"),
            );
        }
    }
    push(
        &mut facts,
        if flow.is_some() {
            "Automation"
        } else {
            "Package"
        },
        fact_text::scalar(raw.get("id")),
    );
    push(&mut facts, "Version", fact_text::scalar(raw.get("version")));
    if flow.is_some_and(|details| details.removed_before) {
        push(
            &mut facts,
            "Removed before",
            "You removed this automation. Approving it lets it run again.".to_owned(),
        );
    }
    if flow.is_some_and(|details| details.came_along) {
        push(
            &mut facts,
            "Came with a move",
            "This automation ran on another computer. Approving it lets it run here too."
                .to_owned(),
        );
    }
    if let Some(providers) = raw["private_content_providers"]
        .as_array()
        .and_then(|entries| {
            entries
                .iter()
                .map(Value::as_str)
                .collect::<Option<Vec<_>>>()
        })
        .filter(|providers| !providers.is_empty())
    {
        push(
            &mut facts,
            "May send private content to",
            providers.join(", "),
        );
    }
    push(
        &mut facts,
        "Runs on",
        fact_text::scalar(raw.get("placement")),
    );
    push(
        &mut facts,
        "Sends digests to",
        fact_text::digests(
            raw.get("sinks"),
            names,
            raw.get("audience").filter(|_| ordinary_flow),
        ),
    );
    for sink in raw["sinks"].as_array().into_iter().flatten() {
        if sink["kind"] == "notice" {
            let notices = words::notices(sink["severity_max"].as_str());
            push(&mut facts, "Can send you", words::capitalized(notices));
        }
    }
    if raw["sinks"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|sink| sink["kind"] == "wait")
    {
        push(
            &mut facts,
            "Waits",
            "Can mark your board waits on this automation as met or failed".to_owned(),
        );
    }
    for (label, value) in [
        (
            "Can set status for",
            fact_text::agents(raw.get("status"), names),
        ),
        ("Can claim", fact_text::claims(raw.get("claims"), names)),
        ("Can read", fact_text::facts_access(raw.get("facts"), names)),
        (
            "Can post to board",
            fact_text::board(raw.get("board"), names),
        ),
        ("Board reads", fact_text::board_reads(raw, names)),
    ] {
        push(&mut facts, label, value);
    }
    for event in raw["trigger"]["events"].as_array().into_iter().flatten() {
        if let Some(value) = event_conditions(event) {
            push(&mut facts, "Event trigger", value);
        }
    }
    // Old stored manifests can still carry these grants. Keep their facts
    // visible even though intake no longer accepts the grants for new bytes.
    push(
        &mut facts,
        "Token limit",
        fact_text::token_limit(raw.pointer("/llm/token_cap")),
    );
    push(
        &mut facts,
        "Output limit",
        fact_text::output_limit(raw.pointer("/llm/max_output")),
    );
    push(
        &mut facts,
        "Model spend",
        fact_text::model_spend(raw.pointer("/model_cost_usd/per_run")),
    );
    templates::append_facts(raw, &mut facts)?;
    if let Some(flow) = flow {
        let author = match &flow.author {
            Author::Operator => "You".into(),
            Author::Local => "unverified local caller".into(),
            Author::Scope { verified_name, .. } => format!("{verified_name} (verified)"),
            Author::Moved { name, .. } | Author::Restored { name, .. } => (*name).to_owned(),
        };
        push(&mut facts, "Author", author);
        push(&mut facts, "Warnings", fact_text::warnings(flow.warnings));
    }
    Ok(facts)
}

pub(super) fn observed(facts: &mut Vec<Fact>, details: &FlowDetails<'_>, ordinary_flow: bool) {
    if let Some(error) = details.workspace_name_error {
        let (label, value) = if ordinary_flow {
            ("Workspace name", "couldn't be read")
        } else {
            ("Workspace name (core-observed)", error)
        };
        push(facts, label, value.to_owned());
    }
    for room in details.room_titles {
        push(facts, "Room", format!("Posts in #{room}"));
    }
}

pub(super) fn delivery(facts: &mut Vec<Fact>, deferred_agents: impl Iterator<Item = String>) {
    for agent in deferred_agents {
        push(
            facts,
            "Delivery (core-observed)",
            format!("{agent}: digest items wait for an OpenCode or Pi residence"),
        );
    }
}

pub(super) fn reset(facts: &mut Vec<Fact>, has_instances: bool) {
    let value = if has_instances {
        "This update clears what copies of the old version have stored."
    } else {
        "This update clears what the automation has stored."
    };
    push(facts, "Before you update", value.to_owned());
}

pub(super) fn package_runs_as(facts: &mut Vec<Fact>, catalog_install: bool) {
    let value = if catalog_install {
        "nothing runs until you turn it on for a Fonso"
    } else {
        "Each Fonso whose persona lists it, with that Fonso's own data only."
    };
    push(facts, "Runs as", value.to_owned());
}

fn push(facts: &mut Vec<Fact>, label: &str, value: impl Into<Option<String>>) {
    if let Some(value) = value.into() {
        facts.push(Fact {
            label: label.into(),
            value,
        });
    }
}

// Runs rows show the event name but not its filters. Keep a separate fact only
// when the filter narrows which notices run the flow.
fn event_conditions(event: &Value) -> Option<String> {
    let filters = event["match"]
        .as_object()
        .filter(|filters| !filters.is_empty())?;
    let name = safe_event_text(event["name"].as_str()?);
    let module = safe_event_text(event["module"].as_str()?);
    let mut filters: Vec<_> = filters.iter().collect();
    filters.sort_by_key(|(key, _)| *key);
    let conditions = filters
        .into_iter()
        .map(|(key, value)| {
            let key = safe_event_text(key);
            let pattern = value.as_str();
            let parameter = pattern.and_then(|pattern| pattern.strip_prefix("$params."));
            if parameter.is_some_and(|name| {
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            }) {
                format!("{key} (set for each copy)")
            } else {
                let operator = if pattern.is_some_and(|pattern| pattern.contains('*')) {
                    "matches"
                } else {
                    "is"
                };
                let pattern = pattern.map_or_else(|| value.to_string(), str::to_owned);
                format!("{key} {operator} {}", safe_event_text(&pattern))
            }
        })
        .collect::<Vec<_>>()
        .join(" and ");
    Some(format!("{name} from {module}: runs only when {conditions}"))
}

fn safe_event_text(value: &str) -> String {
    const EVENT_TEXT_MAX_CHARS: usize = 256;
    let mut text = String::new();
    let mut chars = value.chars();
    for c in chars.by_ref().take(EVENT_TEXT_MAX_CHARS) {
        match c {
            '\n' => text.push_str("\\n"),
            '\r' => text.push_str("\\r"),
            '\t' => text.push_str("\\t"),
            c if c.is_control() => text.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => text.push(c),
        }
    }
    if chars.next().is_some() {
        text.push('…');
    }
    text
}
