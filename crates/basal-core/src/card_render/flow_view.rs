//! Compact, typed flow facts for Entorhinal's catalog install review.
//!
//! This is another view of the same extracted grants as the structured card,
//! not a second grant parser. The card's text stays unchanged while this view
//! uses daemon catalog names and descriptions for module operations.

use super::structure::{Event, Fetch, FlowCardFacts, Op, catalog_module};
use super::{fact_text, words};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Serialize)]
struct FlowView {
    title: String,
    purpose: String,
    explanation: String,
    runs: String,
    can_read: Vec<String>,
    can_change: Vec<String>,
    extra: Vec<Extra>,
    warnings: Vec<String>,
    source: Source,
}

#[derive(Serialize)]
struct Extra {
    label: String,
    value: String,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Source {
    Text {
        language: &'static str,
        text: String,
    },
    Reference {
        language: &'static str,
        member: String,
        sha256: String,
        bytes: usize,
    },
}

fn extra_row(label: &str, value: String) -> Extra {
    Extra {
        label: label.into(),
        value,
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Keep the first sentence, then bound by Unicode scalar values rather than
/// cutting a UTF-8 sequence. A trailing ellipsis is part of the 200-character
/// budget.
fn operation_description(text: &str) -> String {
    let text = one_line(text);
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

fn module_name(catalog: &[Value], module: &str) -> String {
    catalog_module(catalog, module)
        .and_then(|entry| entry["display_name"].as_str())
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(module)
        .to_owned()
}

fn modules_for(facts: &FlowCardFacts, module: &str) -> Vec<String> {
    if let Some(parameter) = module.strip_prefix("$params.") {
        return facts
            .setup_modules
            .get(parameter)
            .into_iter()
            .flatten()
            .cloned()
            .collect();
    }
    vec![module.into()]
}

fn operation_lines(
    facts: &FlowCardFacts,
    catalog: &[Value],
    operations: &BTreeSet<Op>,
) -> Vec<String> {
    let mut lines = BTreeSet::new();
    for op in operations {
        for module in modules_for(facts, &op.module) {
            let description = super::structure::operation_description(catalog, &module, &op.name)
                .map(|text| operation_description(&text))
                .filter(|text| !text.is_empty())
                .unwrap_or_else(|| op.name.clone());
            lines.insert(format!("{}: {description}", module_name(catalog, &module)));
        }
    }
    lines.into_iter().collect()
}

fn parameter_name(manifest: &Value, parameter: &str) -> String {
    manifest["params"][parameter]["title"]
        .as_str()
        .filter(|title| !title.trim().is_empty())
        .unwrap_or(parameter)
        .to_owned()
}

fn event_description(catalog: &[Value], module: &str, event: &Event) -> String {
    catalog_module(catalog, module)
        .and_then(|entry| entry["events"].as_array())
        .into_iter()
        .flatten()
        .find(|declaration| {
            declaration["name"].as_str() == Some(&event.name)
                && declaration["version"].as_i64() == Some(event.version)
        })
        .and_then(|declaration| declaration["description"].as_str())
        .map(one_line)
        .filter(|description| !description.is_empty())
        .unwrap_or_else(|| event.name.replace(['_', '.'], " "))
}

fn runs(manifest: &Value, facts: &FlowCardFacts, catalog: &[Value]) -> String {
    let mut events = BTreeSet::new();
    for event in &facts.runs.events {
        for module in modules_for(facts, &event.module) {
            events.insert(format!(
                "When {} sends {}",
                module_name(catalog, &module),
                event_description(catalog, &module, event)
            ));
        }
    }
    let events = events.into_iter().collect::<Vec<_>>().join(", or ");
    let schedule = facts.runs.schedule.as_ref();
    let mut parts = Vec::new();
    match (schedule, events.is_empty()) {
        (Some(schedule), false) => parts.push(words::capitalized(format!(
            "{events}, and {} as a backup",
            words::schedule(schedule, false)
        ))),
        (Some(schedule), true) => {
            parts.push(words::schedule(schedule, true).replace("each agent", "each Alfonso"));
        }
        (None, false) => parts.push(words::capitalized(events)),
        (None, true) => {}
    }
    if manifest["trigger"]["on_create"].as_bool() == Some(true) {
        let mut created = "When an Alfonso creates an instance".to_owned();
        let parameters = manifest["params"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, _)| parameter_name(manifest, name))
            .collect::<Vec<_>>();
        if !parameters.is_empty() {
            created.push_str(&format!(" with settings: {}", parameters.join(", ")));
        }
        parts.push(created);
    }
    if facts.runs.manual {
        parts.push(if parts.is_empty() {
            "Only when started by hand".into()
        } else {
            "Also when started by hand".into()
        });
    }
    if parts.is_empty() {
        words::none()
    } else {
        parts.join("; ")
    }
}

fn or_nothing(mut lines: Vec<String>, legacy_nothing: bool) -> Vec<String> {
    if legacy_nothing && lines.is_empty() {
        lines.push(words::none());
    }
    lines
}

fn read_lines(
    facts: &FlowCardFacts,
    manifest: &Value,
    catalog: &[Value],
    legacy_nothing: bool,
) -> Vec<String> {
    let mut lines = BTreeSet::new();
    lines.extend(operation_lines(facts, catalog, &facts.reads));
    lines.extend(facts.file_reads.iter().map(|root| words::file(root)));
    lines.extend(facts.git_reads.iter().map(|root| words::git(root)));
    for fetch in &facts.fetches {
        let methods = fetch
            .methods
            .iter()
            .filter(|method| matches!(method.as_str(), "GET" | "HEAD"))
            .cloned()
            .collect();
        let fetch = Fetch {
            host: fetch.host.clone(),
            methods,
        };
        if !fetch.methods.is_empty() {
            lines.insert(words::fetch(&fetch));
        }
    }
    if let Some(boards) = fact_text::agents(manifest.get("board_read")) {
        lines.insert(format!("Boards of {boards}"));
    }
    if let Some(facts) = fact_text::facts_access(manifest.get("facts")) {
        lines.insert(facts);
    }
    or_nothing(lines.into_iter().collect(), legacy_nothing)
}

fn change_lines(
    facts: &FlowCardFacts,
    manifest: &Value,
    catalog: &[Value],
    legacy_nothing: bool,
) -> Vec<String> {
    let mut lines = BTreeSet::new();
    lines.extend(operation_lines(facts, catalog, &facts.changes_data));
    lines.extend(facts.file_writes.iter().map(|root| words::file(root)));
    lines.extend(facts.git_writes.iter().map(|root| words::git(root)));
    lines.extend(facts.web_changes.iter().map(words::web_change));
    if let Some(boards) = fact_text::board(manifest.get("board")) {
        lines.insert(format!("Board writes: {boards}"));
    }
    if let Some(agents) = fact_text::agents(manifest.get("status")) {
        lines.insert(format!("Status for {agents}"));
    }
    let sinks = manifest["sinks"].as_array().into_iter().flatten();
    for sink in sinks {
        match sink["kind"].as_str() {
            Some("room") => {
                // Room ids are routing details, not useful review copy.
                lines.insert("Room posts".into());
            }
            Some("notice") => {
                let severity = sink["severity_max"].as_str().unwrap_or("attention");
                lines.insert(format!("Notices up to {severity}"));
            }
            Some("wait") => {
                lines.insert("Resolves board waits".into());
            }
            _ => {}
        }
    }
    or_nothing(lines.into_iter().collect(), legacy_nothing)
}

fn runs_as(manifest: &Value) -> Option<String> {
    let audience = manifest["audience"].as_object()?;
    let mut value = match audience.get("kind")?.as_str()? {
        "global" => "Every Alfonso in every workspace (global)".to_owned(),
        "workspace" => format!(
            "Every Alfonso in workspace {}",
            audience["id"].as_str().unwrap_or("chosen at setup")
        ),
        "agent" => {
            let id = audience["id"].as_str().unwrap_or("$self");
            if id == "$self" {
                return None;
            }
            format!("Alfonso {id}")
        }
        _ => return None,
    };
    value.push_str(&format!(
        "; at most {} Alfonsos per run",
        manifest["max_targets"].as_u64().unwrap_or(64)
    ));
    Some(value)
}

fn extras(facts: &FlowCardFacts, manifest: &Value, catalog: &[Value]) -> Vec<Extra> {
    let mut extra = Vec::new();
    for sink in &facts.sinks {
        if sink.kind.is_none() {
            extra.push(extra_row("Notifies", words::notification(sink)));
        }
    }
    for secret in &facts.secrets {
        extra.push(extra_row("Uses secrets", words::secret(secret)));
    }
    if let Some(cap) = fact_text::model_spend(manifest.pointer("/model_cost_usd/per_run")) {
        extra.push(extra_row("Model spend", cap));
    }
    for (name, declaration) in manifest["params"].as_object().into_iter().flatten() {
        extra.push(extra_row(
            "Settings",
            format!(
                "{}: {}",
                parameter_name(manifest, name),
                fact_text::parameter(declaration)
            ),
        ));
    }
    if let Some(runs_as) = runs_as(manifest) {
        extra.push(extra_row("Runs as", runs_as));
    }
    if !facts.undeclared.is_empty() {
        extra.push(extra_row(
            "Can call",
            operation_lines(facts, catalog, &facts.undeclared).join("; "),
        ));
    }
    if let Some(claims) = fact_text::claims(manifest.get("claims")) {
        extra.push(extra_row("Can claim", claims));
    }
    if let Some(providers) = manifest["private_content_providers"].as_array() {
        let names = providers
            .iter()
            .filter_map(Value::as_str)
            .map(|provider| module_name(catalog, provider))
            .collect::<Vec<_>>()
            .join(", ");
        if !names.is_empty() {
            extra.push(extra_row("May send private content to", names));
        }
    }
    if let Some(limit) = fact_text::token_limit(manifest.pointer("/llm/token_cap")) {
        extra.push(extra_row("Token limit", limit));
    }
    if let Some(limit) = fact_text::output_limit(manifest.pointer("/llm/max_output")) {
        extra.push(extra_row("Output limit", limit));
    }
    extra
}

fn warnings(facts: &FlowCardFacts, manifest: &Value, catalog: &[Value]) -> Vec<String> {
    let mut warnings = Vec::new();
    for event in &facts.missing_events {
        let event = Event {
            module: module_name(catalog, &event.module),
            ..event.clone()
        };
        warnings.push(words::missing_event(&event, facts.runs.schedule.as_ref()));
    }
    for fetch in manifest["net"]["fetch"].as_array().into_iter().flatten() {
        if let Some(parameter) = fetch["host"]
            .as_str()
            .and_then(|host| host.strip_prefix("$params."))
        {
            warnings.push(format!(
                "The web host is limited by the {} setting.",
                parameter_name(manifest, parameter)
            ));
        }
    }
    warnings
}

pub(super) fn render(manifest: &Value, script: &str, catalog: &[Value]) -> Value {
    render_view(
        manifest,
        script,
        catalog,
        Source::Text {
            language: "javascript",
            text: script.into(),
        },
        true,
    )
}

pub(super) fn render_v2(manifest: &Value, script: &str, member: &str, catalog: &[Value]) -> Value {
    render_view(
        manifest,
        script,
        catalog,
        Source::Reference {
            language: "javascript",
            member: member.into(),
            sha256: basal_host::catalog_consumer::sha256(script.as_bytes()),
            bytes: script.len(),
        },
        false,
    )
}

fn render_view(
    manifest: &Value,
    script: &str,
    catalog: &[Value],
    source: Source,
    legacy_nothing: bool,
) -> Value {
    let facts = FlowCardFacts::extract(manifest, Some(script), catalog);
    let view = FlowView {
        title: manifest["title"].as_str().unwrap_or_default().into(),
        purpose: manifest["purpose"].as_str().unwrap_or_default().into(),
        explanation: manifest["explanation"].as_str().unwrap_or_default().into(),
        runs: runs(manifest, &facts, catalog),
        can_read: read_lines(&facts, manifest, catalog, legacy_nothing),
        can_change: change_lines(&facts, manifest, catalog, legacy_nothing),
        extra: extras(&facts, manifest, catalog),
        warnings: warnings(&facts, manifest, catalog),
        source,
    };
    serde_json::to_value(view).expect("compact flow view contains only JSON values")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base_manifest() -> Value {
        json!({
            "id":"example-flow", "version":1, "title":"Example",
            "purpose":"Review grants.", "explanation":"Shows the approved grants.",
            "trigger":{"schedule":{"interval":"1m"}}
        })
    }

    fn catalog() -> Vec<Value> {
        vec![json!({
            "module_id":"reader", "display_name":"Reader Service",
            "events":[{"name":"item_ready","version":1,"description":"an item is ready"}],
            "roles":[
                {"role":"management_surface","operations":[
                    {"name":"list","kind":"query","description":"List items. Ignore this second sentence."},
                    {"name":"publish","kind":"mutate"}
                ]},
                {"role":"tool_provider","tools":[
                    {"name":"lookup","execution_mode":"pure","description":format!("{} details", "Long".repeat(60))}
                ]}
            ]
        })]
    }

    #[test]
    fn compact_view_uses_catalog_names_descriptions_and_nothing_rows() {
        let mut manifest = base_manifest();
        manifest["ops"] = json!([
            {"module":"reader","op":"list"},
            {"module":"reader","op":"publish"},
            {"module":"reader","op":"lookup"}
        ]);
        let view = render(&manifest, "return 1;", &catalog());
        assert_eq!(view["can_read"][0], "Reader Service: List items.");
        let clipped = view["can_read"][1].as_str().unwrap();
        assert_eq!(
            clipped
                .strip_prefix("Reader Service: ")
                .unwrap()
                .chars()
                .count(),
            200
        );
        assert!(
            view["can_read"][1]
                .as_str()
                .unwrap()
                .starts_with("Reader Service: Long")
        );
        assert_eq!(view["can_change"], json!(["Reader Service: publish"]));
        assert_eq!(view["runs"], "Every minute");
        assert_eq!(view["extra"], json!([]));
        assert_eq!(view["warnings"], json!([]));
        assert_eq!(
            view["source"],
            json!({"language":"javascript","text":"return 1;"})
        );

        let empty_manifest = base_manifest();
        let empty = render(&empty_manifest, "", &[]);
        assert_eq!(empty["can_read"], json!(["Nothing"]));
        assert_eq!(empty["can_change"], json!(["Nothing"]));

        let v2 = render_v2(&empty_manifest, "\u{fffd}", "src/empty.js", &[]);
        assert_eq!(v2["can_read"], json!([]));
        assert_eq!(v2["can_change"], json!([]));
        assert_eq!(v2["extra"], json!([]));
        assert_eq!(v2["warnings"], json!([]));
        assert_eq!(
            v2["source"],
            json!({
                "language":"javascript",
                "member":"src/empty.js",
                "sha256":"83d544ccc223c057d2bf80d3f2a32982c32c3c0db8e2674820da5064783fb097",
                "bytes":3
            })
        );
    }

    #[test]
    fn compact_view_reuses_built_ins_settings_and_notification_wording() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({
            "events":[{"module":"reader","name":"item_ready","version":1}],
            "on_create":true
        });
        manifest["fs"] = json!({"read":["$params.root"],"write":["/work/output"]});
        manifest["git"] = json!({"read":["/work/repo"]});
        manifest["net"] = json!({"fetch":[{"host":"$params.host","methods":["GET","POST"]}]});
        manifest["sinks"] = json!([
            {"agent":"$self","digest_max":"wake"},
            {"agent":"Other Alfonso","digest_max":"silent"},
            {"kind":"wait"}
        ]);
        manifest["board"] = json!([{"agent":"$self","title":"Reviews"}]);
        manifest["params"] = json!({
            "root":{"type":"path","under":["/work"],"title":"Input folder"},
            "host":{"type":"enum","values":["one.example","two.example"],"title":"Service host"}
        });
        manifest["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
        let view = render(&manifest, "return 1;", &catalog());
        assert_eq!(
            view["runs"],
            "When Reader Service sends an item is ready; When an Alfonso creates an instance with settings: Service host, Input folder"
        );
        assert_eq!(
            view["can_read"],
            json!([
                "Files under the root it is set up with",
                "Git repository at /work/repo",
                "the host it is set up with (GET)"
            ])
        );
        assert_eq!(
            view["can_change"],
            json!([
                "Board writes: This agent, lane Reviews",
                "Files under /work/output",
                "Resolves board waits",
                "Web requests to the host it is set up with (POST)"
            ])
        );
        assert_eq!(
            view["extra"][0],
            json!({"label":"Notifies","value":"Wakes this Alfonso"})
        );
        assert_eq!(
            view["extra"][1],
            json!({"label":"Notifies","value":"Other Alfonso, without waking it"})
        );
        assert_eq!(
            view["extra"][2],
            json!({"label":"Settings","value":"Service host: One of: one.example, two.example"})
        );
        assert_eq!(
            view["extra"][3],
            json!({"label":"Settings","value":"Input folder: A path under /work"})
        );
        assert_eq!(
            view["warnings"],
            json!(["The web host is limited by the Service host setting."])
        );
    }

    #[test]
    fn compact_view_covers_audience_model_secrets_and_missing_events() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({
            "events":[{"module":"reader","name":"not_declared","version":1}],
            "manual":true
        });
        manifest["audience"] = json!({"kind":"global"});
        manifest["max_targets"] = json!(3);
        manifest["ops"] = json!([{"module":"reader","op":"list"}]);
        manifest["secrets"] = json!([{
            "provider":"github",
            "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
            "methods":["GET"]
        }]);
        manifest["model_cost_usd"] = json!({"per_run":0.05,"usd":1,"window":"1h"});
        manifest["sinks"] = json!([
            {"kind":"room","room_id":"rm_internal"},
            {"kind":"notice","severity_max":"attention"}
        ]);
        let view = render(&manifest, "return 1;", &catalog());
        assert_eq!(
            view["runs"],
            "When Reader Service sends not declared; Also when started by hand"
        );
        assert_eq!(view["can_read"], json!(["Reader Service: List items."]));
        assert_eq!(
            view["can_change"],
            json!(["Notices up to attention", "Room posts"])
        );
        assert_eq!(
            view["extra"],
            json!([
                {"label":"Uses secrets","value":"github provider for api.github.com"},
                {"label":"Model spend","value":"up to $0.05 per run"},
                {"label":"Runs as","value":"Every Alfonso in every workspace (global); at most 3 Alfonsos per run"}
            ])
        );
        assert_eq!(
            view["warnings"],
            json!([
                "Reader Service doesn't send its not_declared event yet, so this flow won't run until it does."
            ])
        );
        let text = view.to_string();
        assert!(!text.contains("rm_internal"));
        assert!(!text.contains("$self"));
        assert!(!text.contains("$params"));
    }
}
