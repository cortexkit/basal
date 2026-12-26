//! Compact, typed flow facts for Entorhinal's catalog install review.
//!
//! This view shares its extracted grants with the structured card.

use super::structure::{Event, Fetch, FlowCardFacts};
use super::{AgentNames, fact_text, words};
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

fn parameter_name(manifest: &Value, parameter: &str) -> String {
    manifest["params"][parameter]["title"]
        .as_str()
        .filter(|title| !title.trim().is_empty())
        .unwrap_or(parameter)
        .to_owned()
}

fn runs(manifest: &Value, facts: &FlowCardFacts, catalog: &[Value]) -> String {
    let on_create = (manifest["trigger"]["on_create"].as_bool() == Some(true)).then(|| {
        let mut created = "When a Fonso starts a copy".to_owned();
        let parameters = manifest["params"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, _)| parameter_name(manifest, name))
            .collect::<Vec<_>>();
        if !parameters.is_empty() {
            created.push_str(&format!(" with settings: {}", parameters.join(", ")));
        }
        created
    });
    let parts = words::runs(&facts.runs, facts, catalog, on_create);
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
    lines.extend(words::operation_lines(facts, catalog, &facts.reads));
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
    if let Some(boards) = fact_text::board_reads(manifest, &AgentNames::default()) {
        lines.insert(boards);
    }
    if let Some(facts) = fact_text::facts_access(manifest.get("facts"), &AgentNames::default()) {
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
    lines.extend(words::operation_lines(facts, catalog, &facts.changes_data));
    lines.extend(facts.file_writes.iter().map(|root| words::file(root)));
    lines.extend(facts.git_writes.iter().map(|root| words::git(root)));
    lines.extend(facts.web_changes.iter().map(words::web_change));
    if let Some(boards) = fact_text::board(manifest.get("board"), &AgentNames::default()) {
        lines.insert(format!("Board writes: {boards}"));
    }
    if let Some(agents) = fact_text::agents(manifest.get("status"), &AgentNames::default()) {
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
                let notices = words::notices(sink["severity_max"].as_str());
                lines.insert(words::capitalized(notices));
            }
            Some("wait") => {
                lines.insert(words::RESOLVES_WAITS.into());
            }
            _ => {}
        }
    }
    or_nothing(lines.into_iter().collect(), legacy_nothing)
}

fn runs_as(manifest: &Value) -> Option<String> {
    let audience = manifest["audience"].as_object()?;
    let mut value = match audience.get("kind")?.as_str()? {
        "global" => "Every Fonso in every workspace (global)".to_owned(),
        "workspace" => format!(
            "Every Fonso in workspace {}",
            audience["id"].as_str().unwrap_or("chosen at setup")
        ),
        "agent" => {
            let id = audience["id"].as_str().unwrap_or("$self");
            if id == "$self" {
                return None;
            }
            format!("Fonso {id}")
        }
        _ => return None,
    };
    value.push_str(&format!(
        "; at most {} Fonsos per run",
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
            words::operation_lines(facts, catalog, &facts.undeclared).join("; "),
        ));
    }
    if let Some(claims) = fact_text::claims(manifest.get("claims"), &AgentNames::default()) {
        extra.push(extra_row("Can claim", claims));
    }
    if let Some(providers) = manifest["private_content_providers"].as_array() {
        let names = providers
            .iter()
            .filter_map(Value::as_str)
            .map(|provider| words::module_name(catalog, provider))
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
            module: words::module_name(catalog, &event.module),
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
            "events":[{"name":"item_ready","version":1,"summary":"An item is ready."}],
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

    fn structured_runs(manifest: &Value, catalog: &[Value]) -> String {
        use super::super::{Presentation, structure};

        let mut card = Presentation::default();
        structure::attach(
            &mut card,
            manifest,
            "",
            false,
            None,
            catalog,
            &AgentNames::default(),
        );
        card.capabilities
            .unwrap()
            .rows
            .into_iter()
            .find(|row| row.label == "Runs")
            .unwrap()
            .value
    }

    #[test]
    fn event_runs_uses_two_catalog_summaries() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({"events":[
            {"module":"plexus","name":"github_ci_run_completed","version":2},
            {"module":"plexus","name":"github_ci_job_failed","version":2}
        ]});
        let catalog = [json!({
            "module_id":"plexus", "display_name":"Service Connections",
            "events":[
                {"name":"github_ci_run_completed","version":2,
                 "summary":"A GitHub Actions workflow run completed in a watched repository."},
                {"name":"github_ci_job_failed","version":2,
                 "summary":"A GitHub Actions job failed in a watched repository."}
            ]
        })];
        let expected = "When a GitHub Actions job failed in a watched repository or a GitHub Actions workflow run completed in a watched repository";
        assert_eq!(render(&manifest, "", &catalog)["runs"], expected);
        assert_eq!(
            render_v2(&manifest, "", "flow.js", &catalog)["runs"],
            expected
        );
        assert_eq!(structured_runs(&manifest, &catalog), expected);
    }

    #[test]
    fn event_runs_joins_three_clauses_without_changing_names() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({"events":[
            {"module":"reader","name":"review","version":2},
            {"module":"reader","name":"skills","version":1},
            {"module":"reader","name":"issue","version":1}
        ]});
        let catalog = [json!({"module_id":"reader","events":[
            {"name":"review","version":2,"summary":"Somebody reviews a pull request on GitHub."},
            {"name":"skills","version":1,
             "summary":"When The skills that a Fonso gets from plugins\u{2028}change."},
            {"name":"issue","version":1,"summary":"An issue changes in a GitHub repository."}
        ]})];
        let expected = "When an issue changes in a GitHub repository, somebody reviews a pull request on GitHub or the skills that a Fonso gets from plugins change";
        assert_eq!(render(&manifest, "", &catalog)["runs"], expected);
        assert_eq!(structured_runs(&manifest, &catalog), expected);
    }

    #[test]
    fn event_runs_deduplicates_summaries_and_falls_back_for_the_exact_version() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({"events":[
            {"module":"reader","name":"job_failed","version":1},
            {"module":"reader","name":"job_failed","version":2},
            {"module":"reader","name":"item.ready","version":2}
        ]});
        let catalog = [
            json!({"module_id":"reader","display_name":"Reader Service","events":[
                {"name":"job_failed","version":1,"summary":"A GitHub test job fails."},
                {"name":"job_failed","version":2,"summary":"A GitHub test job fails."},
                {"name":"item.ready","version":1,"summary":"An old item is ready."},
                {"name":"item.ready","version":2}
            ]}),
        ];
        let expected = "When Reader Service sends item ready or a GitHub test job fails";
        let view = render(&manifest, "", &catalog);
        assert_eq!(view["runs"], expected);
        assert_eq!(view["warnings"], json!([]));
        assert_eq!(structured_runs(&manifest, &catalog), expected);
    }

    #[test]
    fn event_runs_preserves_a_name_at_the_front_and_the_backup_schedule() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({
            "events":[{"module":"magic-context","name":"memory_keeper_list","version":1}],
            "schedule":{"interval":"5m"}
        });
        let catalog = [json!({"module_id":"magic-context","events":[{
            "name":"memory_keeper_list","version":1,
            "summary":"Magic Context's daily list of memory keeper decisions"
        }]})];
        let expected = "When Magic Context's daily list of memory keeper decisions, and every 5 minutes as a backup";
        assert_eq!(render(&manifest, "", &catalog)["runs"], expected);
        assert_eq!(structured_runs(&manifest, &catalog), expected);
    }

    #[test]
    fn event_runs_counts_bytes_and_omits_whole_clauses() {
        let mut manifest = base_manifest();
        manifest["trigger"] = json!({
            "events":(1..=4).map(|i| json!({
                "module":"reader","name":format!("event_{i}"),"version":1
            })).collect::<Vec<_>>(),
            "schedule":{"interval":"5m"}, "manual":true
        });
        let repeated = "🦀 ".repeat(95);
        let catalog = [json!({
            "module_id":"reader",
            "events":(1..=4).map(|i| json!({
                "name":format!("event_{i}"),"version":1,"summary":format!("A {i} {repeated}ends.")
            })).collect::<Vec<_>>()
        })];
        let expected = format!(
            "When a 1 {repeated}ends, a 2 {repeated}ends or one of 2 other events, and every 5 minutes as a backup"
        );
        let view = render(&manifest, "", &catalog);
        let runs = view["runs"].as_str().unwrap();
        assert_eq!(runs, format!("{expected}; Also when started by hand"));
        assert!(runs.len() <= 1200);
        let runs = structured_runs(&manifest, &catalog);
        assert_eq!(runs, format!("{expected}\nAlso when started by hand"));
        assert!(runs.len() <= 1200);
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
            "When an item is ready; When a Fonso starts a copy with settings: Service host, Input folder"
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
                "Board writes: This Fonso, lane Reviews",
                "Files under /work/output",
                "Resolves board waits",
                "Web requests to the host it is set up with (POST)"
            ])
        );
        assert_eq!(
            view["extra"][0],
            json!({"label":"Notifies","value":"Wakes this Fonso"})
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
                {"label":"Runs as","value":"Every Fonso in every workspace (global); at most 3 Fonsos per run"}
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
