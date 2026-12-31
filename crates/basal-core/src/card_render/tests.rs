use super::*;
use crate::manifest::Manifest;
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{InstallError, InstallRequest, cards};
use basal_host::consent::CarriedApproval;
use std::collections::BTreeSet;

#[path = "../../../basal-module/tests/common/automation_words.rs"]
mod automation_words;

const SCRIPT: &str = "return 1;";
const INSTALL_ID: &str = "0123456789abcdef0123456789abcdef";

fn provider(text: bool) -> Value {
    let mut provides = vec!["consent/v1", CARD_EXPLANATIONS];
    if text {
        provides.push(CARD_TEXT);
    }
    json!({"module_id":"cingulate","capabilities":{"provides":provides}})
}

fn input<'a>(manifest_json: &'a str, catalog: &'a [Value]) -> CardInput<'a> {
    CardInput {
        version: Version {
            manifest_json,
            script: SCRIPT,
        },
        history: History::default(),
        attempt: 1,
        install_id: INSTALL_ID,
        provider: "cingulate",
        catalog,
    }
}

fn no_names() -> &'static AgentNames {
    static NONE: std::sync::LazyLock<AgentNames> = std::sync::LazyLock::new(AgentNames::default);
    &NONE
}

fn details() -> FlowDetails<'static> {
    FlowDetails {
        author: Author::Operator,
        removed_before: false,
        came_along: false,
        session_ref: None,
        agent_names: no_names(),
        audience_name: None,
        workspace_name_error: None,
        room_titles: &[],
        deferred_digest_agents: &[],
        warnings: &Value::Null,
        dry_run_summary: &Value::Null,
        dry_run_text: None,
        secrets: &[],
    }
}

#[test]
fn approval_card_names_its_author_in_words_and_by_verified_agent_id() {
    let manifest = r#"{"id":"review-flow","version":1,"audience":{"kind":"global"}}"#;
    let input = input(manifest, &[]);
    for (author, expected, member) in [
        (Author::Operator, "You", json!({"operator":true})),
        (
            Author::Local,
            "unverified local caller",
            json!({"local":true}),
        ),
        (
            Author::Scope {
                reference: "scope-ref",
                agent_id: "agent_sample",
                verified_name: "Scoped Agent",
            },
            "Scoped Agent (verified)",
            json!({"scope":"scope-ref","agent_id":"agent_sample"}),
        ),
        (
            Author::Moved {
                agent_id: "agent_sample",
                name: "Moved Agent",
            },
            "Moved Agent",
            json!({"agent_id":"agent_sample"}),
        ),
    ] {
        let rendered = flow(
            &input,
            &FlowDetails {
                author,
                ..details()
            },
        )
        .unwrap();
        let facts = rendered["facts"].as_array().unwrap();
        assert!(facts.contains(&json!({"label":"Author","value":expected})));
        assert_eq!(rendered["flow_install"]["author"], member);
        assert!(rendered["flow_install"].get("token_usage").is_none());
        assert!(facts.contains(&json!({
            "label":"Works for",
            "value":"Every Fonso in every workspace"
        })));
    }
}

fn model_spend_fact(card: &Value) -> Option<&Value> {
    card["facts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["label"] == "Model spend")
}

#[test]
fn model_spend_fact_formats_caps_without_rounding_down() {
    for (cap, expected) in [
        (0.05, "$0.05"),
        (0.07, "$0.07"),
        (0.0501, "$0.06"),
        (0.999, "$1.00"),
        (12.0, "$12.00"),
        (0.005, "$0.005"),
        (0.0001234561, "$0.000123457"),
        (0.0000000001, "$0.000000001"),
        (0.0099999999, "$0.01"),
        (-0.0, "$0.00"),
    ] {
        let manifest = json!({
            "id":"review-flow","version":1,
            "model_cost_usd":{"per_run":cap,"usd":20,"window":"1d"}
        })
        .to_string();
        let card = flow(&input(&manifest, &[]), &details()).unwrap();
        assert_eq!(
            model_spend_fact(&card),
            Some(&json!({"label":"Model spend","value":format!("up to {expected} per run")})),
            "per-run cap {cap}"
        );
    }
}

#[test]
fn model_spend_fact_is_on_every_install_card_with_a_declared_cap() {
    let uncapped = r#"{"id":"review-flow","version":1}"#;
    let capped = r#"{"id":"review-flow","version":1,"model_cost_usd":{"per_run":0.05,"usd":1,"window":"1d"}}"#;
    let copy =
        |manifest| catalog_copy(&input(manifest, &[]), &details(), "copy-id", "Agent").unwrap();
    assert!(model_spend_fact(&flow(&input(uncapped, &[]), &details()).unwrap()).is_none());
    assert!(model_spend_fact(&copy(uncapped)).is_none());
    assert!(model_spend_fact(&package(&input(uncapped, &[])).unwrap()).is_none());
    assert_eq!(
        model_spend_fact(&copy(capped)),
        Some(&json!({"label":"Model spend","value":"up to $0.05 per run"}))
    );
    assert_eq!(
        model_spend_fact(&package(&input(capped, &[])).unwrap()),
        Some(&json!({"label":"Model spend","value":"up to $0.05 per run"}))
    );
    let review = catalog_install_section(
        Version {
            manifest_json: capped,
            script: SCRIPT,
        },
        History::default(),
        &[],
    )
    .unwrap();
    assert!(
        review.contains("\nModel spend: up to $0.05 per run\n"),
        "{review}"
    );
}

#[test]
fn flow_install_carries_model_cost_nanousd_rounded_up() {
    for (cap, expected) in [
        (json!(0.05), 50_000_000),
        (json!(0.07), 70_000_000),
        (json!(0.0000011), 1_100),
        (json!(0), 0),
        (json!(1.5), 1_500_000_000),
        (json!(0.0000000001), 1),
    ] {
        let manifest = json!({
            "id":"review-flow","version":1,
            "model_cost_usd":{"per_run":cap,"usd":20,"window":"1d"}
        })
        .to_string();
        let card = flow(&input(&manifest, &[]), &details()).unwrap();
        assert_eq!(
            card["flow_install"]["model_cost_nanousd"],
            json!(expected),
            "per-run cap {cap}"
        );
        // The human-readable fact row is still present.
        assert!(model_spend_fact(&card).is_some(), "per-run cap {cap}");
    }
}

#[test]
fn model_cost_nanousd_is_only_for_flow_install_cards_with_a_declared_cap() {
    let uncapped = r#"{"id":"review-flow","version":1}"#;
    let capped = r#"{"id":"review-flow","version":1,"model_cost_usd":{"per_run":0.05,"usd":1,"window":"1d"}}"#;
    let copy =
        |manifest| catalog_copy(&input(manifest, &[]), &details(), "copy-id", "Agent").unwrap();
    assert!(
        flow(&input(uncapped, &[]), &details()).unwrap()["flow_install"]
            .get("model_cost_nanousd")
            .is_none()
    );
    assert!(
        copy(uncapped)["flow_install"]
            .get("model_cost_nanousd")
            .is_none()
    );
    assert_eq!(
        copy(capped)["flow_install"]["model_cost_nanousd"],
        json!(50_000_000)
    );
    assert!(
        package(&input(capped, &[])).unwrap()["package"]
            .get("model_cost_nanousd")
            .is_none()
    );
    assert!(package(&input(capped, &[])).unwrap()["flow_install"].is_null());
}

#[test]
fn approval_wording_describes_parameterized_schedules() {
    for (schedule, expected) in [
        (
            json!({"interval":"$params.frequency"}),
            "on an interval each Fonso sets",
        ),
        (
            json!({"at":"$params.run_at"}),
            "once, at a time each Fonso sets",
        ),
        (
            json!({"cron":"$params.cron"}),
            "on a schedule each Fonso sets",
        ),
        (json!({"interval":"15m"}), "Every 15 minutes"),
        (json!({"cron":"0 12 * * *"}), "Daily at 12:00 (UTC)"),
        (
            json!({"cron":"0 12 * * *","tz":"$params.zone"}),
            "Daily at 12:00 in a time zone each Fonso sets",
        ),
        (
            json!({"at":"2027-01-01T12:00:00Z"}),
            "Once, at 2027-01-01T12:00:00Z (UTC)",
        ),
    ] {
        let manifest = json!({
            "id":"schedule-template","version":1,"template":{},"trigger":{"schedule":schedule}
        })
        .to_string();
        let rendered = package(&input(&manifest, &[])).unwrap();
        let row = rendered["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["label"] == "Runs")
            .unwrap();
        assert_eq!(row["value"], expected, "{schedule}");
    }
}

#[test]
fn cron_schedule_wording_only_paraphrases_known_patterns() {
    for (cron, zone, expected) in [
        ("* * * * *", "Europe/Madrid", "every minute"),
        ("*/5 * * * *", "Europe/Madrid", "every 5 minutes"),
        ("*/2 * * * *", "", "every 2 minutes"),
        ("0 * * * *", "UTC", "every hour"),
        ("5 * * * *", "UTC", "every hour at :05"),
        ("15 * * * *", "UTC", "every hour at :15"),
        ("0 */6 * * *", "Europe/Madrid", "every 6 hours"),
        ("0 12 * * *", "", "daily at 12:00 (UTC)"),
        (
            "30 9 * * 1-5",
            "Europe/Madrid",
            "weekdays at 09:30 (Europe/Madrid)",
        ),
        (
            "0 12 * * *",
            "$params.zone",
            "daily at 12:00 in a time zone each Fonso sets",
        ),
        ("0 9 * * 0", "UTC", "Sundays at 09:00 (UTC)"),
        ("0 9 * * 1", "UTC", "Mondays at 09:00 (UTC)"),
        ("0 9 * * 2", "UTC", "Tuesdays at 09:00 (UTC)"),
        ("0 9 * * 3", "UTC", "Wednesdays at 09:00 (UTC)"),
        ("0 9 * * 4", "UTC", "Thursdays at 09:00 (UTC)"),
        ("0 9 * * 5", "UTC", "Fridays at 09:00 (UTC)"),
        ("0 9 * * 6", "UTC", "Saturdays at 09:00 (UTC)"),
        ("0 9 * * 7", "UTC", "Sundays at 09:00 (UTC)"),
    ] {
        let schedule = cron_schedule(cron, zone);
        assert_eq!(words::schedule(&schedule, false), expected, "{cron}");
        let standalone = expected[..1].to_uppercase() + &expected[1..];
        assert_eq!(words::schedule(&schedule, true), standalone, "{cron}");
    }
    for cron in [
        "*/7 * * * *",
        "*/1 * * * *",
        "*/0 * * * *",
        "0 */5 * * *",
        "5 */6 * * *",
        "0 9,17 * * *",
        "0 9-17 * * *",
        "0 9 * * 1-6",
        "0 9 * * 1,5",
        "0 9 * * MON",
        "0 9 * * 8",
        "0 9 1 * *",
        "0 9 * 1 *",
        "0 0 9 * * *",
        "0 24 * * *",
        "60 * * * *",
        "+1 * * * *",
    ] {
        let schedule = cron_schedule(cron, "UTC");
        assert_eq!(
            words::schedule(&schedule, false),
            format!("on the schedule `{cron}` (UTC)"),
        );
        assert_eq!(
            words::schedule(&schedule, true),
            format!("On the schedule `{cron}` (UTC)"),
        );
    }
}

fn cron_schedule(cron: &str, zone: &str) -> structure::Schedule {
    structure::Schedule {
        cron: Some(cron.into()),
        timezone: zone.into(),
        interval: None,
        at: None,
        missed: "once".into(),
    }
}

#[test]
fn day_of_week_wording_matches_the_schedulers_next_fire() {
    use crate::schedule::{ScheduleSpec, validate};
    use jiff::Timestamp;

    let friday: Timestamp = "2027-03-05T12:00:00Z".parse().unwrap();
    for (cron, zone, words, next) in [
        (
            "0 9 * * 0",
            None,
            "Sundays at 09:00 (UTC)",
            "2027-03-07T09:00:00Z",
        ),
        (
            "0 9 * * 7",
            None,
            "Sundays at 09:00 (UTC)",
            "2027-03-07T09:00:00Z",
        ),
        (
            "0 9 * * 1",
            None,
            "Mondays at 09:00 (UTC)",
            "2027-03-08T09:00:00Z",
        ),
        (
            "30 9 * * 1-5",
            Some("Europe/Madrid"),
            "Weekdays at 09:30 (Europe/Madrid)",
            "2027-03-08T08:30:00Z",
        ),
    ] {
        let compiled = validate(&ScheduleSpec {
            cron: Some(cron.into()),
            tz: zone.map(str::to_owned),
            ..ScheduleSpec::default()
        })
        .unwrap();
        assert_eq!(
            compiled.next_due_after(friday, friday).unwrap(),
            Some(next.parse().unwrap()),
            "{cron}",
        );
        assert_eq!(
            super::words::schedule(&cron_schedule(cron, zone.unwrap_or("")), true),
            words,
            "{cron}",
        );
    }
}

#[test]
fn cron_template_bounds_are_plain_words_on_the_card_and_both_catalog_views() {
    let mut manifest = json!({
        "id":"daily-check-in", "version":1,
        "trigger":{"schedule":{"cron":"$params.at","tz":"$params.zone"}},
        "params":{
            "at":{"type":"cron","title":"Daily time and days","default":"0 9 * * 1-5"},
            "zone":{"type":"tz","title":"Time zone","default":"local"}
        },
        "template":{"max_per_agent":2,"max_lifetime":"7d"}
    });
    for (max, bound, zone_bound) in [
        (
            1,
            "Up to 1 run a day, default 0 9 * * 1-5",
            "Any time zone, default this computer's time zone",
        ),
        (
            2,
            "Up to 2 runs a day, default 0 9 * * 1-5",
            "One of: America/New_York, Europe/Madrid, default this computer's time zone",
        ),
    ] {
        manifest["params"]["at"]["max_per_day"] = json!(max);
        if max == 2 {
            manifest["params"]["zone"]["values"] = json!(["America/New_York", "Europe/Madrid"]);
        }
        let text = manifest.to_string();
        let card = package(&input(&text, &[])).unwrap();
        let facts = card["facts"].as_array().unwrap();
        for expected in [
            json!({"label":"Setting: at","value":bound}),
            json!({"label":"Setting: zone","value":zone_bound}),
        ] {
            assert!(facts.contains(&expected), "missing {expected} in {facts:?}");
        }
        // Schedule settings have no per-copy row: the Runs row says each Fonso sets them.
        assert!(
            facts
                .iter()
                .all(|fact| fact["label"] != "Set for each copy"),
            "unexpected per-copy row in {facts:?}"
        );
        assert_eq!(
            capability_row(&card, "Runs"),
            "on a schedule each Fonso sets"
        );
        for view in [
            catalog_install_flow_view(input(&text, &[]).version, &[]).unwrap(),
            catalog_install_flow_view_v2(input(&text, &[]).version, "flow.js", &[]).unwrap(),
        ] {
            assert_eq!(
                view["extra"],
                json!([
                    {"label":"Settings","value":format!("Daily time and days: {bound}")},
                    {"label":"Settings","value":format!("Time zone: {zone_bound}")},
                ])
            );
        }
    }
}

#[test]
fn approval_cards_use_clear_words_for_settings_copies_rooms_and_updates() {
    let template = json!({
        "id":"watch-repo", "version":2, "state_epoch":2,
        "purpose":"Watch a repository.", "explanation":"Watches files and git.",
        "trigger":{"schedule":{"interval":"$params.every"}},
        "params":{
            "every":{"type":"duration","min":"5m","max":"1h"},
            "path":{"type":"path","under":["/work"]},
            "repo":{"type":"repo","under":["/work"]},
            "site":{"type":"url","hosts":["example.com"]}
        },
        "template":{"max_per_agent":2,"max_live":3,"max_lifetime":"1h"},
        "fs":{"read":["$params.path"],"write":["$params.path"]},
        "git":{"read":["$params.repo"]},
        "net":{"fetch":[{"host":"$params.site"}]}
    });
    let mut prior_template = template.clone();
    prior_template["version"] = json!(1);
    prior_template["state_epoch"] = json!(1);
    let template_text = template.to_string();
    let prior_template_text = prior_template.to_string();
    let mut template_input = input(&template_text, &[]);
    template_input.history.approved = Some(Version {
        manifest_json: &prior_template_text,
        script: SCRIPT,
    });
    let card = package(&template_input).unwrap();
    let facts = card["facts"].as_array().unwrap();
    for name in ["every", "path", "repo", "site"] {
        assert!(
            facts
                .iter()
                .any(|fact| fact["label"] == format!("Setting: {name}")),
            "missing Setting: {name} in {facts:?}"
        );
    }
    for expected in [
        json!({"label":"Copies per Fonso","value":"At most 2"}),
        json!({"label":"Copies on this computer","value":"At most 3"}),
        json!({"label":"How long a copy lives","value":"Up to 1 hour"}),
        json!({"label":"Set for each copy","value":"path is the one file it may read"}),
        json!({"label":"Set for each copy","value":"path is the one file it may write"}),
        json!({"label":"Set for each copy","value":"repo is the one Git repository it may read"}),
        json!({"label":"Set for each copy","value":"site names the website it may load from, any page there"}),
        json!({"label":"Runs as","value":"Each Fonso whose persona lists it, with that Fonso's own data only."}),
        json!({"label":"Before you update","value":"This update clears what copies of the old version have stored."}),
    ] {
        assert!(facts.contains(&expected), "missing {expected} in {facts:?}");
    }
    assert!(
        facts
            .iter()
            .all(|fact| !fact["label"].as_str().unwrap().starts_with("Parameter ")),
        "old Parameter label still present in {facts:?}"
    );
    // An update card shows comparison rows instead of capabilities; a new
    // install card for the same manifest carries the Runs row.
    let fresh_card = package(&input(&template_text, &[])).unwrap();
    assert_eq!(
        capability_row(&fresh_card, "Runs"),
        "on an interval each Fonso sets"
    );

    let flow_manifest = json!({
        "id":"room-flow", "version":2, "state_epoch":2,
        "purpose":"Post room updates.", "explanation":"Posts updates.",
        "trigger":{"schedule":{"interval":"1h"}},
        "sinks":[{"kind":"room","room_id":"rm_general"}]
    });
    let prior_flow = json!({
        "id":"room-flow", "version":1, "state_epoch":1,
        "purpose":"Post room updates.", "explanation":"Posts updates.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    let flow_text = flow_manifest.to_string();
    let prior_flow_text = prior_flow.to_string();
    let mut flow_input = input(&flow_text, &[]);
    flow_input.history.approved = Some(Version {
        manifest_json: &prior_flow_text,
        script: SCRIPT,
    });
    let room_details = FlowDetails {
        room_titles: &["general"],
        ..details()
    };
    let card = flow(&flow_input, &room_details).unwrap();
    let facts = card["facts"].as_array().unwrap();
    assert!(facts.contains(&json!({"label":"Room","value":"Posts in #general"})));
    assert!(facts.contains(&json!({
        "label":"Before you update",
        "value":"This update clears what the automation has stored."
    })));
}

#[test]
fn approval_wording_titles_only_templates_as_templates() {
    let template = r#"{"id":"review-flow","version":2,"template":{}}"#;
    let manifest = r#"{"id":"review-flow","version":2}"#;
    let mut template_input = input(template, &[]);
    let mut ordinary_input = input(manifest, &[]);
    for (update, template_title, flow_title) in [
        (false, "New template", "New automation"),
        (true, "Template update", "Automation update"),
    ] {
        template_input.history.has_earlier_version = update;
        ordinary_input.history.has_earlier_version = update;
        let rendered = package(&template_input).unwrap();
        assert_eq!(rendered["title"], template_title);
        assert_eq!(rendered["kind"], "package");
        assert_eq!(package(&ordinary_input).unwrap()["title"], flow_title);
        assert_eq!(
            flow(&ordinary_input, &details()).unwrap()["title"],
            flow_title
        );
    }
}

#[test]
fn package_requests_match_handler_captures_with_template_titles() {
    const EXPLANATION: &str = "Checks the repository every 15 minutes and tells the agent what changed.\nIt reads nothing outside the repository.";
    const PACKAGE_SCRIPT: &str = "// package script bytes\n";
    historical_capture_matches_sha256sums(
        "package-v2.json",
        include_str!("../../../../test-vectors/flow-install-card-v1/package-v2.json"),
    );
    let mut v1 = json!({"format":1,"id":"explanations","version":1,"template":{},
        "purpose":"Check the repository every 15 minutes.","trigger":{"schedule":{"interval":"15m"}},
        "sinks":[{"agent":"$self","digest_max":"silent"}]});
    let legacy = v1.to_string();
    v1["explanation"] = json!(EXPLANATION);
    let mut v2 = v1.clone();
    v2["version"] = json!(2);
    v2["sinks"][0]["digest_max"] = json!("wake");
    v2["template"] = json!({"fire_is_due":true});
    v2["changes"] = json!("Wakes the agent on review comments too.");
    for (manifest, prior, has_card_text, capture) in [
        (
            legacy.clone(),
            None,
            true,
            include_str!("../../../../test-vectors/flow-install-card-v1/legacy-package.json"),
        ),
        (
            v1.to_string(),
            None,
            true,
            include_str!("../../../../test-vectors/flow-install-card-v1/package-v1.json"),
        ),
        (
            v1.to_string(),
            None,
            false,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/package-v1.without-card-text.json"
            ),
        ),
        (
            v2.to_string(),
            Some(legacy.as_str()),
            true,
            include_str!("../../../../test-vectors/flow-install-card-v1.1-pretag/package-v2.json"),
        ),
    ] {
        let catalog = [provider(has_card_text)];
        let mut input = input(&manifest, &catalog);
        input.version.script = PACKAGE_SCRIPT;
        input.history.approved = prior.map(|manifest_json| Version {
            manifest_json,
            script: PACKAGE_SCRIPT,
        });
        let rendered = package(&input).unwrap();
        if prior.is_some()
            && let Some(directory) = std::env::var_os("BASAL_RECORD_PACKAGE_UPDATE_CARD")
        {
            let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                directory.join("package-v2.json"),
                serde_json::to_string(&rendered).unwrap(),
            )
            .unwrap();
            continue;
        }
        let expected = if prior.is_some() {
            capture.to_owned()
        } else {
            package_capture_with_fonso_wording(capture.replacen(
                r#""title":"New flow""#,
                r#""title":"New template""#,
                1,
            ))
        };
        assert_eq!(rendered, serde_json::from_str::<Value>(&expected).unwrap());
        assert_eq!(serde_json::to_string(&rendered).unwrap(), expected);
    }
}

fn package_capture_with_fonso_wording(capture: String) -> String {
    // Keep the published captures intact and allow only these complete display values.
    const WORDING: &[(&str, &str)] = &[
        (
            "This agent, kept silent, never wakes it",
            "This Fonso, kept silent, never wakes it",
        ),
        ("This agent, may wake it", "This Fonso, may wake it"),
        ("This agent, quietly", "This Fonso, quietly"),
        ("This agent, waking it", "This Fonso, waking it"),
        (
            "This flow runs as each agent whose persona lists it. Agent-scoped grants apply to this agent's own data only.",
            "This flow runs as each Fonso whose persona lists it. Fonso-scoped grants apply to this Fonso's own data only.",
        ),
        (
            "This flow runs as each Fonso whose persona lists it. Fonso-scoped grants apply to this Fonso's own data only.",
            "Each Fonso whose persona lists it, with that Fonso's own data only.",
        ),
    ];
    WORDING.iter().fold(capture, |capture, (old, new)| {
        capture.replace(&format!("\"{old}\""), &format!("\"{new}\""))
    })
}

fn historical_capture_matches_sha256sums(name: &str, capture: &str) {
    use sha2::{Digest, Sha256};

    let checksum = format!("{:x}  {name}", Sha256::digest(capture.as_bytes()));
    assert!(
        include_str!("../../../../test-vectors/flow-install-card-v1/SHA256SUMS")
            .lines()
            .any(|line| line == checksum),
        "historical capture does not match SHA256SUMS: {name}"
    );
}

#[test]
fn facts_access_wording_names_the_targets_and_explains_the_text_limit() {
    for (facts, expected) in [
        (
            json!({"targets":["$self"]}),
            "How busy this Fonso is: its status, model and chat, and counts of its work, questions and messages. It can't see what they say.",
        ),
        (
            json!({"targets":["Alba"],"text":false}),
            "How busy Alba is: its status, model and chat, and counts of its work, questions and messages. It can't see what they say.",
        ),
        (
            json!({"targets":["Alba","Basil"]}),
            "How busy Alba and Basil are: their status, model and chat, and counts of their work, questions and messages. It can't see what they say.",
        ),
        (
            json!({"targets":["$audience"]}),
            "How busy every Fonso is (global audience): its status, model and chat, and counts of its work, questions and messages. It can't see what they say.",
        ),
        (
            json!({"targets":["$self"],"text":true}),
            "Facts and private text for this Fonso",
        ),
        (
            json!({"targets":["Alba","Basil"],"text":true}),
            "Facts and private text for Alba, Basil",
        ),
    ] {
        assert_eq!(
            fact_text::facts_access(Some(&facts), no_names()).as_deref(),
            Some(expected)
        );
    }
    assert_eq!(
        fact_text::facts_access(Some(&json!({"targets":[]})), no_names()),
        None
    );
}

#[test]
fn flow_requests_match_handler_captures_with_updated_facts() {
    const V1: &str = r#"{"explanation":"Reads the clock once an hour and changes nothing.","id":"review-flow","purpose":"Review the clock.","sinks":[{"agent":"ag_test","digest_max":"piggyback"}],"trigger":{"schedule":{"interval":"1h"}},"version":1}"#;
    const V2: &str = r#"{"changes":"Checks twice as often and wakes the agent instead of adding context.","explanation":"Reads the clock twice an hour and changes nothing.","id":"review-flow","purpose":"Review the clock.","sinks":[{"agent":"ag_test","digest_max":"wake"}],"title":"Review the clock","trigger":{"schedule":{"interval":"30m"}},"version":2}"#;
    // The synthetic input statement, re-encoded with the hash of the manifest below.
    const STATEMENT: &str = "eyJkdXJhdGlvbnMiOlsidmVyc2lvbiJdLCJmbG93Ijp7ImNvZGVfaGFzaCI6IjUyZTk0Yjc3YjNiNTgyMGZlM2Q5YzFkYmFlYmE1YTg0Mjk3MjgzNzMwZTgxNTMyYTE0Y2EwZGIzMDIxZDdkY2MiLCJmbG93X2lkIjoic2VjcmV0LXNhbXBsZSIsImluc3RhbGxfaWQiOiJzZWNyZXRfc2FtcGxlX3YxIiwidmVyc2lvbiI6MX0sIm1lbWJlcl9pZCI6ImZlZC1jb21wdXRlcjppbGx1c3RyYXRpdmUiLCJyZXF1ZXN0X2V4cGlyZXNfYXRfbXMiOjIwMDAwMDAwMDAwMDAsInJlcXVlc3RfaWQiOiIwMUpCWjdYM1FLNU44UjJUNFY2VzlZME0xQSIsInNlY3JldCI6eyJpbmNhcm5hdGlvbiI6ImlsbHVzdHJhdGl2ZS1pbmNhcm5hdGlvbi0xIiwia2luZCI6ImFnZW50X2FwaV9rZXkiLCJuYW1lIjoia2V5In0sInVzZSI6eyJob3N0IjoieC50ZXN0IiwibG9jYXRpb24iOiJoZWFkZXI6WC1BcGktS2V5IiwibWV0aG9kcyI6WyJHRVQiXSwicGF0aF9wcmVmaXgiOiIvcmVwb3MvYSJ9LCJ2IjoiY2stc2VjcmV0LWZsb3ctc3RhdGVtZW50L3YxIn0";
    let request: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/flow-install-secrets-v1/install-request.json"
    ))
    .unwrap();
    let original = &request["flow_install"];
    let mut secret_manifest: Value =
        serde_json::from_str(original["manifest_json"].as_str().unwrap()).unwrap();
    secret_manifest["sinks"] = json!([{"agent":"ag_test","digest_max":"piggyback"}]);
    let secret_manifest = secret_manifest.to_string();
    assert_eq!(
        hex(&code_hash("return 1;\n", &secret_manifest)),
        "52e94b77b3b5820fe3d9c1dbaeba5a84297283730e81532a14ca0db3021d7dcc"
    );
    let carried = CarriedApproval::Statement {
        statement_b64url: STATEMENT.into(),
    };
    let secret = [SecretStatement {
        request_id: "01JBZ7X3QK5N8R2T4V6W9Y0M1A",
        carried: &carried,
    }];
    let dry = DryRunText {
        summary: "Reads nothing.".into(),
        would: vec![],
        problems: vec![],
    };
    let summary = json!({"stopped":"not_executed"});
    let warnings = Value::Null;
    for (name, manifest, script, is_update, has_card_text, capture) in [
        (
            "new with text",
            V1,
            "return 1;",
            false,
            true,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-new.with-card-text.json"
            ),
        ),
        (
            "new without text",
            V1,
            "return 1;",
            false,
            false,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-new.without-card-text.json"
            ),
        ),
        (
            "update with text",
            V2,
            "return 2;",
            true,
            true,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-update.with-card-text.json"
            ),
        ),
        (
            "update without text",
            V2,
            "return 2;",
            true,
            false,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-update.without-card-text.json"
            ),
        ),
        (
            "secrets with text",
            secret_manifest.as_str(),
            "return 1;\n",
            false,
            true,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-secrets.with-card-text.json"
            ),
        ),
        (
            "secrets without text",
            secret_manifest.as_str(),
            "return 1;\n",
            false,
            false,
            include_str!(
                "../../../../test-vectors/flow-install-card-v1/flow-secrets.without-card-text.json"
            ),
        ),
    ] {
        let is_secret = manifest == secret_manifest;
        let mut catalog = vec![provider(has_card_text)];
        if is_secret {
            catalog[0]["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!("flow-install-secrets/v1"));
            catalog.push(json!({"module_id":"prefrontal","capabilities":{"provides":["flow-install-secrets/v1"]}}));
        }
        let mut input = input(manifest, &catalog);
        input.version.script = script;
        input.install_id = if is_secret {
            "secret_sample_v1"
        } else if is_update {
            "install-review-flow-2"
        } else {
            "install-review-flow-1"
        };
        if is_update {
            input.history = History {
                has_earlier_version: true,
                approved: Some(Version {
                    manifest_json: V1,
                    script: "return 1;",
                }),
            };
        }
        let details = FlowDetails {
            // The handler fixture supplies its session independently of the request.
            session_ref: Some("ses_test"),
            warnings: if is_secret {
                &original["warnings"]
            } else {
                &warnings
            },
            dry_run_summary: if is_secret {
                &original["dry_run_summary"]
            } else {
                &summary
            },
            dry_run_text: Some(&dry),
            secrets: if is_secret { &secret } else { &[] },
            ..details()
        };
        if is_secret {
            // The v1 secret captures are checksum-only; current rendering is covered by v1.8.
            let name = if has_card_text {
                "flow-secrets.with-card-text.json"
            } else {
                "flow-secrets.without-card-text.json"
            };
            historical_capture_matches_sha256sums(name, capture);
            continue;
        }
        let rendered = flow(&input, &details).unwrap();
        let expected = capture.replacen(
            r#"{"label":"Author","value":"operator"}"#,
            r#"{"label":"Author","value":"You"}"#,
            1,
        );
        // Downstream apps pin these capture files unchanged, so compare with
        // the `token_usage` they captured removed.
        let mut expected: Value = serde_json::from_str(&expected).unwrap();
        expected["flow_install"]
            .as_object_mut()
            .unwrap()
            .remove("token_usage")
            .expect("capture carries token_usage");
        automation_words::say_automation(&mut expected);
        assert_eq!(rendered, expected, "{name}");
        assert_eq!(
            serde_json::to_string(&rendered).unwrap(),
            serde_json::to_string(&expected).unwrap(),
            "{name}"
        );
    }
}

fn manifest(version: u32) -> Value {
    json!({"id":"review-flow","version":version,"purpose":"Review the clock.",
        "explanation":"Reads the clock once an hour and changes nothing.",
        "trigger":{"schedule":{"interval":"1h"}}})
}

fn install_request(manifest: &Value) -> InstallRequest {
    InstallRequest {
        manifest: manifest.to_string(),
        script: SCRIPT.into(),
        author: "operator".into(),
        loop_override: false,
    }
}

#[test]
fn declined_v1_remains_update_history_and_multibyte_changes_are_uncut() {
    let fixture = TestRuntime::new();
    let v1 = fixture.rt.install(&install_request(&manifest(1))).unwrap();
    fixture.rt.store().write(|tx| {
        let card = cards::record(tx, &v1.flow_id, v1.version, &v1.code_hash, "operator", "{}", 1)?;
        tx.execute("UPDATE install_cards SET state='declined',decided_by='operator',decided_at=2 WHERE card_id=?1", [&card.card_id])?;
        Ok(())
    }).unwrap();
    let mut v2 = manifest(2);
    let changes = "🦀".repeat(300);
    let explanation = "語".repeat(1500);
    v2["changes"] = json!(changes);
    v2["explanation"] = json!(explanation);
    v2["title"] = json!("Review the clock");
    let request = install_request(&v2);
    fixture.rt.install(&request).unwrap();
    let catalog = [provider(false)];
    let mut input = input(&request.manifest, &catalog);
    input.history.has_earlier_version = fixture
        .rt
        .store()
        .read(|conn| Ok(earlier_flow_version(conn, &v1.flow_id, 2)?))
        .unwrap();
    let params = flow(&input, &details()).unwrap();
    assert_eq!(params["title"], "Automation update");
    assert_eq!(params["prompt"], "Update “Review the clock” to version 2?");
    assert_eq!(params["changes"]["text"], changes);
    assert_eq!(params["explanation"]["text"], explanation);
    assert!(params.get("comparison").is_none());
    assert!(params.get("capabilities").is_some());
}

#[test]
fn byte_ceiling_refuses_new_flow_and_package_but_exact_legacy_bytes_still_replay() {
    let fixture = TestRuntime::new();
    let mut value = manifest(2);
    value["changes"] = json!("🦀".repeat(301));
    let request = install_request(&value);
    // A package may not share a flow's id, so its legacy row needs its own.
    let mut package_value = value.clone();
    package_value["id"] = json!("review-package");
    let package_manifest = package_value.to_string();
    let expected = ManifestError::ApprovalTextTooLong {
        field: "changes",
        bytes: 1204,
        cap: 1200,
    };
    assert_eq!(Manifest::parse(&request.manifest), Err(expected.clone()));
    assert_eq!(
        Manifest::parse_stored(&request.manifest)
            .unwrap()
            .changes
            .as_deref(),
        value["changes"].as_str()
    );
    assert!(
        matches!(fixture.rt.install(&request), Err(InstallError::Manifest(error)) if error == expected)
    );
    assert!(
        matches!(fixture.rt.register_package(SCRIPT, &package_manifest), Err(crate::packages::PackageError::Install(InstallError::Manifest(error))) if error == expected)
    );

    let hash = code_hash(SCRIPT, &request.manifest);
    let package_hash = code_hash(SCRIPT, &package_manifest);
    fixture.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,created_at) VALUES('review-flow',0)", [])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,loop_override,state,installed_at,approval_ref,approved_at) VALUES('review-flow',2,?1,?2,?3,'operator',0,'approved',0,'legacy',1)", params![hash.as_slice(), request.manifest, SCRIPT])?;
        tx.execute("UPDATE flows SET approved_version=2 WHERE flow_id='review-flow'", [])?;
        tx.execute("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES('review-package',2,?1,?2,?3,0)", params![SCRIPT, package_manifest, package_hash.as_slice()])?;
        // The approval-records migration gives every stored version this row.
        tx.execute("INSERT INTO package_approvals(package,version,code_hash) VALUES('review-package',2,?1)", params![package_hash.as_slice()])?;
        Ok(())
    }).unwrap();
    let flow = fixture.rt.install(&request).unwrap();
    assert!(!flow.new);
    assert_eq!(flow.code_hash, hash);
    assert_eq!(
        fixture
            .rt
            .register_package(SCRIPT, &package_manifest)
            .unwrap()["new"],
        false
    );
    assert!(
        matches!(fixture.rt.install(&InstallRequest { script: "return 2;".into(), ..request }), Err(InstallError::Manifest(error)) if error == expected)
    );
}

#[test]
fn card_text_is_selected_by_provider_and_secrets_only_live_under_flow_identity() {
    let text = manifest(1).to_string();
    let dry = DryRunText {
        summary: "Reads nothing.".into(),
        would: vec![],
        problems: vec![],
    };
    let carried = CarriedApproval::Statement {
        statement_b64url: "dGVzdA".into(),
    };
    let secrets = [SecretStatement {
        request_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        carried: &carried,
    }];
    let details = FlowDetails {
        dry_run_text: Some(&dry),
        secrets: &secrets,
        ..details()
    };
    for has_card_text in [false, true] {
        let catalog = [
            provider(has_card_text),
            json!({"module_id":"other","capabilities":{"provides":[CARD_TEXT]}}),
        ];
        let mut input = input(&text, &catalog);
        input.attempt = 2;
        let params = flow(&input, &details).unwrap();
        let hash = hex(&code_hash(SCRIPT, &text));
        assert_eq!(
            params["binding"],
            json!({"flow_id":"review-flow","version":1,"code_hash":hash,"attempt":2})
        );
        assert_eq!(
            params["dedup_key"],
            format!("flow_install:review-flow:1:2:{hash}")
        );
        assert_eq!(
            params["flow_install"]["flow_identity"]["install_id"],
            INSTALL_ID
        );
        assert_eq!(params["flow_install"]["secrets"], json!(secrets));
        assert!(params["flow_install"].get("install_id").is_none());
        assert!(params["flow_install"].get("dry_run_text").is_none());
        assert!(params.get("expires_in_ms").is_none());
        if has_card_text {
            assert_eq!(
                params["source"],
                json!({"language":"javascript","text":SCRIPT})
            );
            assert_eq!(params["dry_run_text"], json!(dry));
        } else {
            assert!(params.get("source").is_none());
            assert!(params.get("dry_run_text").is_none());
        }
    }
}

/// The vault owner's fleet-mode recordings, read by the filer's vault reader,
/// put each grant on the card as `{request_id, grant: {record_b64url,
/// payload_b64url}}` and each statement as `{request_id, statement_b64url}`,
/// in the manifest's order.
#[test]
fn recorded_vault_grants_ride_on_the_flow_install_card() {
    use basal_host::test_support::flow_grant_vectors::{Vault, calls, card_entry, case};
    let text = manifest(1).to_string();
    let catalog = [provider(false)];
    for name in ["one-key", "two-keys", "saved-key-plus-connection"] {
        let vault = Vault::fleet();
        let consent = vault.consent();
        let calls = calls(&case(name));
        let prepared: Vec<_> = calls
            .iter()
            .map(|call| vault.prepare(&consent, call).unwrap())
            .collect();
        let secrets: Vec<_> = prepared
            .iter()
            .map(|prepared| SecretStatement {
                request_id: &prepared.request_id,
                carried: &prepared.carried,
            })
            .collect();
        let details = FlowDetails {
            secrets: &secrets,
            ..details()
        };
        let params = flow(&input(&text, &catalog), &details).unwrap();
        let expected: Vec<_> = calls.iter().map(|call| card_entry(&call.reply)).collect();
        assert_eq!(params["flow_install"]["secrets"], json!(expected), "{name}");
    }
}

#[test]
fn reasons_to_hesitate_stand_open_and_first() {
    let mut value = manifest(1);
    value["trigger"]["events"] = json!(
        (1..=2)
            .map(|n| json!({"module":format!("module-{n}"), "name":"changed","version":1}))
            .collect::<Vec<_>>()
    );
    let text = value.to_string();
    let catalog = [provider(false)];
    let private =
        "It can read private text and send data out, so private text could leave this computer.";
    let warnings = json!([
        {"code":"private_text_with_net_fetch","detail":"stored words"},
        {"code":"private_text_with_outbound_op","detail":"stored words"},
        {"code":"loop_override","detail":"the operator overrode the loop install rule"},
        {"code":"protected_root","detail":"On macOS, the first access to ~/Documents asks the operator for permission.\nOn Windows, writes under ~/Documents are blocked while Controlled Folder Access is on."},
    ]);
    let details = FlowDetails {
        removed_before: true,
        warnings: &warnings,
        ..details()
    };
    let mut card = flow(&input(&text, &catalog), &details).unwrap();
    let removed = "You removed this automation. Approving it lets it run again.";
    let sent =
        |card: &Value| -> Vec<String> { serde_json::from_value(card["warnings"].clone()).unwrap() };
    let shown = sent(&card);
    assert_eq!(shown[..2], [removed, private]);
    assert!(shown.last().unwrap().contains("module-2"), "{shown:?}");
    let mac = "On macOS, the first access to ~/Documents asks you for permission.";
    assert_eq!(shown.iter().any(|w| w == mac), cfg!(target_os = "macos"));
    assert!(!shown.concat().contains("Controlled Folder") || cfg!(windows));
    assert_eq!(
        fact_value(&card, "Warnings"),
        Some("The operator overrode the loop install rule.")
    );

    let long = format!("It reaches {}, which isn't on your list.", "x".repeat(300));
    let reasons = [
        json!({"label":"Why you're asked","value":long}),
        json!({"label":"Why you're asked","value":"It can write files on this computer."}),
        json!({"label":"Why you're asked","value":"It can spend money on AI models."}),
    ];
    super::add_policy_reasons(&mut card, &reasons);
    let shown = sent(&card);
    assert_eq!(
        shown[..2],
        [
            "Why you're asked: It can write files on this computer. It can spend money on AI models.",
            removed,
        ]
    );
    assert_eq!(shown.len(), 4);
    assert!(shown.iter().all(|w| w.len() <= 300 && !w.contains('\n')));

    let mut card = flow(&input(&text, &catalog), &self::details()).unwrap();
    let before = card.clone();
    super::add_policy_reasons(&mut card, &[]);
    assert_eq!(card, before);
    super::add_policy_reasons(&mut card, &reasons[..1]);
    assert_eq!(
        sent(&card)[0],
        "Why you're asked: It can do more than your settings allow without a card."
    );
}

#[test]
fn missing_events_and_op_effects_come_from_the_daemon_catalog() {
    let mut value = manifest(1);
    value["trigger"]["events"] = json!(
        (1..=6)
            .map(|n| json!({"module":format!("module-{n}"), "name":"changed","version":1}))
            .collect::<Vec<_>>()
    );
    value["ops"] = json!([{"module":"module-1","op":"list"}, {"module":"module-2","op":"list"}]);
    let text = value.to_string();
    let catalog = [
        json!({"module_id":"module-1","events":[{"name":"changed","version":1}],
        "roles":[{"role":"management_surface","operations":[{"name":"list","kind":"query"}]}]}),
        provider(false),
    ];
    let params = flow(&input(&text, &catalog), &details()).unwrap();
    let warnings = params["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 4);
    for (warning, n) in warnings[..3].iter().zip(2..=4) {
        assert!(warning.as_str().unwrap().contains(&format!("module-{n}")));
    }
    for n in 5..=6 {
        assert!(
            warnings[3]
                .as_str()
                .unwrap()
                .contains(&format!("module-{n}"))
        );
    }
    let rows = params["capabilities"]["rows"].as_array().unwrap();
    let row = |label| {
        rows.iter().find(|row| row["label"] == label).unwrap()["value"]
            .as_str()
            .unwrap()
    };
    assert!(row("Can read").contains("module 1: "));
    assert!(!row("Can read").contains("module 2"));
    assert_eq!(row("Can call"), "module 2: list");
}

fn capability_row<'a>(card: &'a Value, label: &str) -> &'a str {
    card["capabilities"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["label"] == label)
        .unwrap_or_else(|| panic!("missing {label} row in {card}"))["value"]
        .as_str()
        .unwrap()
}

#[test]
fn install_review_board_reads_name_the_full_granted_audience() {
    for (targets, audience, expected) in [
        (
            json!(["Alba", "Basil"]),
            Value::Null,
            "Boards of Alba, Basil",
        ),
        (json!(["Alba"]), Value::Null, "What's on Alba's board"),
        (
            json!(["$self"]),
            Value::Null,
            "What's on this Fonso's board",
        ),
        (
            json!(["$audience"]),
            json!({"kind":"agent","id":"$self"}),
            "What's on this Fonso's board",
        ),
        (
            json!(["$audience"]),
            json!({"kind":"agent","id":"Alba"}),
            "What's on Alba's board",
        ),
        (
            json!(["$audience"]),
            json!({"kind":"workspace","id":"work"}),
            "Boards of any Fonso in its audience, chosen on each read",
        ),
        (
            json!(["$audience"]),
            json!({"kind":"global"}),
            "Boards of any Fonso in any workspace, chosen on each read",
        ),
        (
            json!(["$self", "$audience"]),
            json!({"kind":"workspace","id":"work"}),
            "Boards of this Fonso, any Fonso in its audience, chosen on each read",
        ),
    ] {
        let mut raw = manifest(1);
        raw["board_read"] = targets;
        if !audience.is_null() {
            raw["audience"] = audience;
        }
        raw["ops"] = json!([{"module":"prefrontal","op":"board.read"}]);
        let bytes = raw.to_string();
        let input = input(&bytes, &[]);
        let view = catalog_install_flow_view_v2(input.version, "flow.js", &[]).unwrap();
        assert_eq!(view["can_read"], json!([expected]), "{raw}");
        let section = catalog_install_section(input.version, History::default(), &[]).unwrap();
        assert!(
            section
                .lines()
                .any(|line| line == format!("Board reads: {expected}"))
        );
        let card = flow(&input, &details()).unwrap();
        assert!(
            card["facts"]
                .as_array()
                .unwrap()
                .contains(&json!({"label":"Board reads","value":expected}))
        );
    }
}

#[test]
fn install_review_does_not_repeat_carrier_ops_covered_by_read_grants() {
    let mut raw = manifest(1);
    raw["audience"] = json!({"kind":"agent","id":"$self"});
    raw["board_read"] = json!(["$audience"]);
    raw["facts"] = json!({"targets":["$self"]});
    raw["ops"] = json!([
        {"module":"prefrontal","op":"board.read"},
        {"module":"prefrontal","op":"board.waits_on_me"},
        {"module":"prefrontal","op":"work.unsettled"}
    ]);
    let bytes = raw.to_string();
    let input = input(&bytes, &[]);
    let view = catalog_install_flow_view(input.version, &[]).unwrap();
    assert_eq!(view["extra"], json!([]));
    let section = catalog_install_section(input.version, History::default(), &[]).unwrap();
    assert!(!section.contains("Can call:"));
    let card = flow(&input, &details()).unwrap();
    assert!(
        !card["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["label"] == "Can call")
    );

    // Neither a grant for another carrier nor an identical name on a different
    // module should hide a callable operation.
    raw["facts"] = json!({"targets":[]});
    raw["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":"other","op":"board.read"}));
    let facts = structure::FlowCardFacts::extract(&raw, None, &[]);
    assert_eq!(
        facts
            .undeclared
            .into_iter()
            .map(|op| (op.module, op.name))
            .collect::<Vec<_>>(),
        [
            ("other".into(), "board.read".into()),
            ("prefrontal".into(), "work.unsettled".into())
        ]
    );
}

#[test]
fn install_review_keeps_carrier_ops_when_read_grants_have_different_reach() {
    for (audience, targets, expected) in [
        (
            json!({"kind":"agent","id":"Alba"}),
            json!(["Basil"]),
            vec!["work.unsettled"],
        ),
        (json!({"kind":"agent","id":"Alba"}), json!(["Alba"]), vec![]),
        (
            json!({"kind":"workspace","id":"work"}),
            json!(["Alba"]),
            vec!["board.waits_on_me", "work.unsettled"],
        ),
        (
            json!({"kind":"global"}),
            json!(["Alba"]),
            vec!["board.waits_on_me", "work.unsettled"],
        ),
        (
            json!({"kind":"global"}),
            json!(["$audience"]),
            vec!["board.waits_on_me"],
        ),
    ] {
        let mut raw = manifest(1);
        raw["audience"] = audience;
        raw["board_read"] = json!(["$audience"]);
        raw["facts"] = json!({"targets":targets});
        raw["ops"] = json!([
            {"module":"prefrontal","op":"board.read"},
            {"module":"prefrontal","op":"board.waits_on_me"},
            {"module":"prefrontal","op":"work.unsettled"}
        ]);
        let facts = structure::FlowCardFacts::extract(&raw, None, &[]);
        let unclassified: Vec<_> = facts.undeclared.iter().map(|op| op.name.as_str()).collect();
        assert_eq!(unclassified, expected, "{raw}");
    }
}

#[test]
fn install_review_unclassified_operations_use_descriptions_or_readable_words() {
    let mut raw = manifest(1);
    raw["ops"] = json!([
        {"module":"reader","op":"list.items"},
        {"module":"other_reader","op":"board.waits_on_me"}
    ]);
    let catalog = [json!({
        "module_id":"reader", "display_name":"Reader Service",
        "roles":[{"role":"management_surface","operations":[{
            "name":"list.items", "description":"List items. Internal details."
        }]}]
    })];
    let bytes = raw.to_string();
    let card_input = input(&bytes, &catalog);
    let view = catalog_install_flow_view(card_input.version, &catalog).unwrap();
    assert_eq!(
        view["extra"],
        json!([{
            "label":"Can call","value":"Reader Service: List items.; other reader: board waits on me"
        }])
    );
    let card = flow(&card_input, &details()).unwrap();
    let expected = "other reader: board waits on me\nReader Service: List items.";
    assert_eq!(capability_row(&card, "Can call"), expected);
    let section =
        catalog_install_section(card_input.version, History::default(), &catalog).unwrap();
    assert!(section.contains(&format!("Can call: {expected}\n")));

    raw["version"] = json!(2);
    let update_bytes = raw.to_string();
    let prior = manifest(1).to_string();
    let mut update = input(&update_bytes, &catalog);
    update.history.approved = Some(Version {
        manifest_json: &prior,
        script: SCRIPT,
    });
    let card = flow(&update, &details()).unwrap();
    assert_eq!(
        card["comparison"]["rows"],
        json!([
            {"label":"Can call","change":"added","after":expected}
        ])
    );
}

fn sinks_manifest(version: u32, sinks: Value) -> String {
    json!({"id":"review-flow","version":version,"sinks":sinks}).to_string()
}

#[test]
fn own_flow_self_spelling_does_not_change_the_card_grants() {
    let grants = |version, agent| {
        json!({"id":"review-flow","version":version,
        "purpose":"Send a digest.","explanation":"Remind this agent.","changes":"Use another spelling for the owner.",
        "trigger":{"schedule":{"interval":"1h"}},"sinks":[{"agent":agent,"digest_max":"wake"}]}).to_string()
    };
    let owner = FlowDetails {
        author: Author::Scope {
            reference: "scope",
            agent_id: "agent_owner",
            verified_name: "Owner",
        },
        ..details()
    };
    for (from, to) in [("$self", "agent_owner"), ("agent_owner", "$self")] {
        let prior = grants(1, from);
        let next = grants(2, to);
        let mut review = input(&next, &[]);
        review.history.approved = Some(Version {
            manifest_json: &prior,
            script: SCRIPT,
        });
        let card = flow(&review, &owner).unwrap();
        assert!(card["comparison"].is_null(), "{card:#}");
    }
}

#[test]
fn own_flow_self_event_filter_names_its_fonso_on_the_card() {
    let raw = json!({"id":"review-flow","version":1,"trigger":{"events":[{
        "module":"source","name":"changed","version":1,"match":{"agent":"$self"}
    }]}})
    .to_string();
    let card = flow(&input(&raw, &[]), &details()).unwrap();
    assert!(card["facts"].to_string().contains("agent is this Fonso"));
}

#[test]
fn notices_waits_and_mentions_are_said_for_what_they_are() {
    let manifest = sinks_manifest(
        1,
        json!([
            {"kind":"notice","severity_max":"attention"},
            {"kind":"wait"},
            {"kind":"room","room_id":"rm_fleet","mentions":["agent_b","agent_a"]},
            {"agent":"$self","digest_max":"wake"}
        ]),
    );
    let card = flow(&input(&manifest, &[]), &details()).unwrap();
    assert_eq!(
        capability_row(&card, "Notifies"),
        "This Fonso, waking it\n\
         You, with notices up to attention\n\
         The room rm_fleet\n\
         agent_a, by a mention in the room rm_fleet\n\
         agent_b, by a mention in the room rm_fleet"
    );
    assert_eq!(capability_row(&card, "Can change"), "Resolves board waits");
    let facts = card["facts"].as_array().unwrap();
    assert!(facts.contains(&json!({"label":"Can send you","value":"Notices up to attention"})));
    assert!(facts.contains(&json!({"label":"Sends digests to","value":"This Fonso, may wake it"})));

    let manifest = sinks_manifest(1, json!([{"kind":"notice","severity_max":"info"}]));
    let card = flow(&input(&manifest, &[]), &details()).unwrap();
    assert!(!card.to_string().contains("unnamed Fonso"));
    assert!(
        card["facts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|fact| fact["label"] != "Sends digests to")
    );
}

#[test]
fn an_update_shows_louder_notices_added_mentions_and_added_waits() {
    let room = |mentions: &[&str]| json!({"kind":"room","room_id":"rm_fleet","mentions":mentions});
    let notice = |severity: &str| json!({"kind":"notice","severity_max":severity});
    let prior = sinks_manifest(1, json!([notice("info"), room(&["agent_a"])]));
    let changes = |sinks: Value| {
        let next = sinks_manifest(2, sinks);
        let mut input = input(&next, &[]);
        input.history = History {
            has_earlier_version: true,
            approved: Some(Version {
                manifest_json: &prior,
                script: SCRIPT,
            }),
        };
        flow(&input, &details()).unwrap()["comparison"]["rows"].clone()
    };
    assert_eq!(
        changes(json!([notice("info"), room(&["agent_a"])])),
        Value::Null
    );
    assert_eq!(
        changes(json!([
            notice("attention"),
            room(&["agent_a", "agent_b"]),
            {"kind":"wait"}
        ])),
        json!([
            {"label":"Can change","change":"added","after":"Resolves board waits"},
            {"label":"Notifies","change":"removed","before":"You, with notices up to info"},
            {"label":"Notifies","change":"added","after":"You, with notices up to attention\nagent_b, by a mention in the room rm_fleet"}
        ])
    );
}

#[test]
fn built_in_web_grants_show_hosts_methods_and_data_changes() {
    let mut value = manifest(1);
    value["net"] = json!({"fetch":[
        {"host":"github.com"},
        {"host":"api.example.com","methods":["GET"]},
        {"host":"all.example.com","methods":basal_host::builtins::net::METHODS}
    ]});
    let card = flow(&input(&value.to_string(), &[]), &details()).unwrap();

    let web = capability_row(&card, "Reaches the web");
    assert_eq!(web.lines().count(), 3);
    assert!(web.contains("github.com (GET, HEAD)"));
    assert!(web.contains("api.example.com (GET)"));
    assert!(web.lines().any(|line| line == "all.example.com"));
    assert_eq!(capability_row(&card, "Can read"), "Nothing");
    assert_eq!(
        capability_row(&card, "Can change"),
        "Web requests to all.example.com (POST, PUT, PATCH, DELETE)"
    );
}

#[test]
fn built_in_web_host_changes_appear_in_update_comparisons() {
    let prior = json!({
        "id":"review-flow","version":1,"trigger":{"schedule":{"interval":"1h"}},
        "net":{"fetch":[{"host":"github.com"}]}
    })
    .to_string();
    let current = json!({
        "id":"review-flow","version":2,"trigger":{"schedule":{"interval":"1h"}},
        "net":{"fetch":[{"host":"api.github.com","methods":["GET"]}]}
    })
    .to_string();
    let mut input = input(&current, &[]);
    input.history = History {
        has_earlier_version: true,
        approved: Some(Version {
            manifest_json: &prior,
            script: SCRIPT,
        }),
    };

    let card = flow(&input, &details()).unwrap();
    assert_eq!(
        card["comparison"]["rows"],
        json!([
            {"label":"Reaches the web","change":"removed","before":"github.com (GET, HEAD)"},
            {"label":"Reaches the web","change":"added","after":"api.github.com (GET)"}
        ])
    );
}

#[test]
fn built_in_file_grants_separate_read_and_write_roots() {
    let mut value = manifest(1);
    value["fs"] = json!({"read":["/srv/input"],"write":["/srv/output"]});
    let card = flow(&input(&value.to_string(), &[]), &details()).unwrap();

    assert_eq!(capability_row(&card, "Can read"), "Files under /srv/input");
    assert_eq!(
        capability_row(&card, "Can change"),
        "Files under /srv/output"
    );
}

#[test]
fn built_in_git_grants_separate_read_and_write_repositories() {
    let mut value = manifest(1);
    value["git"] = json!({"read":["/srv/repo"],"write":["/srv/other-repo"]});
    let card = flow(&input(&value.to_string(), &[]), &details()).unwrap();

    assert_eq!(
        capability_row(&card, "Can read"),
        "Git repository at /srv/repo"
    );
    assert_eq!(
        capability_row(&card, "Can change"),
        "Git repository at /srv/other-repo"
    );
}

#[test]
fn built_in_secret_grants_name_each_selector_and_target_host() {
    let mut value = manifest(1);
    value["secrets"] = json!([
        {"name":"inventory-token","target":{"scheme":"https","host":"service.test","path":"/inventory"},"methods":["GET"]},
        {"provider":"github","target":{"scheme":"https","host":"api.github.com","path":"/repos"},"methods":["GET"]},
        {"credential":"signin:example","target":{"origin":"https://login.example.com"}},
        {"name":"inventory-backup","credential":"key:inventory","target":{"scheme":"https","host":"service.test","path":"/backup"},"methods":["GET"]}
    ]);
    let card = flow(&input(&value.to_string(), &[]), &details()).unwrap();

    let secrets = capability_row(&card, "Uses secrets");
    assert_eq!(secrets.lines().count(), 4);
    assert!(secrets.contains("inventory-token for service.test"));
    assert!(secrets.contains("github provider for api.github.com"));
    assert!(secrets.contains("credential signin:example for login.example.com"));
    assert!(secrets.contains("inventory-backup (credential key:inventory) for service.test"));
}

#[test]
fn built_in_template_grants_name_the_configured_parameter() {
    let mut value = manifest(1);
    value["fs"] = json!({"read":["$params.source"],"write":["$params.destination"]});
    value["git"] = json!({"read":["$params.repo"]});
    value["net"] = json!({"fetch":[{"host":"$params.site","methods":["GET"]}]});
    let card = package(&input(&value.to_string(), &[])).unwrap();

    let reads = capability_row(&card, "Can read");
    assert!(reads.contains("Files under the source it is set up with"));
    assert!(reads.contains("Git repository at the repo it is set up with"));
    assert_eq!(
        capability_row(&card, "Can change"),
        "Files under the destination it is set up with"
    );
    assert_eq!(
        capability_row(&card, "Reaches the web"),
        "the site it is set up with (GET)"
    );
}

/// A plugin tool its provider serves without declaring it in the daemon
/// manifest appears under "Can read" with the access line from the
/// provider's `flow`-preset row, not with the op name or the provider's
/// display name. A row that isn't read-only stays an op of unknown effect.
#[test]
fn plugin_read_tools_show_the_providers_access_line() {
    let mut value = manifest(1);
    value["ops"] = json!([
        {"module":"plexus","op":"linear_list_issues"},
        {"module":"plexus","op":"linear_create_issue"}
    ]);
    let manifest_json = value.to_string();
    let reader = basal_host::MockCatalog::new();
    let row = |name: &str, description: &str, read_only: bool| {
        let mut row = json!({"name":name,"modes":["flow"],"description":description,
            "input_schema":{"type":"object"}});
        if read_only {
            row["read_only"] = json!(true);
        }
        row
    };
    reader.set_dynamic_flow_tool(
        "plexus",
        "linear_list_issues",
        row(
            "linear_list_issues",
            "Linear: List issues. Lists a team's issues.",
            true,
        ),
    );
    reader.set_dynamic_flow_tool(
        "plexus",
        "linear_create_issue",
        row("linear_create_issue", "Linear: Create an issue.", false),
    );
    let mut catalog = vec![
        provider(false),
        json!({"module_id":"plexus","display_name":"Service Connections","roles":[],
            "capabilities":{"provides":["tool-catalog-dynamic/v1"]}}),
    ];
    add_dynamic_tools(&mut catalog, &manifest_json, &reader);

    let card = flow(&input(&manifest_json, &catalog), &details()).unwrap();
    assert_eq!(capability_row(&card, "Can read"), "Linear: List issues.");
    assert_eq!(
        capability_row(&card, "Can call"),
        "Linear: Create an issue."
    );

    let view = catalog_install_flow_view(
        Version {
            manifest_json: &manifest_json,
            script: SCRIPT,
        },
        &catalog,
    )
    .unwrap();
    assert_eq!(view["can_read"], json!(["Linear: List issues."]));
}

#[test]
fn a_projects_bound_reads_as_the_persons_projects() {
    let words =
        |kind: &str, under: Value| super::fact_text::parameter(&json!({"type":kind,"under":under}));
    assert_eq!(
        words("path", json!(["$projects"])),
        "A file in one of your projects on this computer"
    );
    assert_eq!(
        words("repo", json!(["$projects"])),
        "A Git repository in one of your projects on this computer"
    );
    assert_eq!(
        words("path", json!(["~/Work", "$projects"])),
        "A file in one of your projects on this computer or under ~/Work"
    );
    assert_eq!(
        words("repo", json!(["$projects", "~/Work", "/srv/code"])),
        "A Git repository in one of your projects on this computer or under ~/Work or /srv/code"
    );
    assert_eq!(
        words("path", json!(["~/Work", "/srv/code"])),
        "A path under ~/Work or /srv/code"
    );
    assert_eq!(
        words("repo", json!(["~/Work"])),
        "A repository under ~/Work"
    );
}

#[test]
fn a_templates_event_filter_says_that_it_is_set_for_each_copy() {
    let manifest = include_str!("../../../../templates/github-repo-events/manifest.json");
    let card = package(&input(manifest, &[provider(true)])).unwrap();
    let triggers: Vec<_> = card["facts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|fact| fact["label"] == "Event trigger")
        .map(|fact| fact["value"].as_str().unwrap())
        .collect();
    assert!(!triggers.is_empty());
    for trigger in triggers {
        assert!(
            trigger.ends_with("runs only when repo (set for each copy)"),
            "{trigger}"
        );
    }
}

fn names(entries: &[(&str, &str)]) -> AgentNames {
    AgentNames::new(
        entries
            .iter()
            .map(|(id, name)| ((*id).to_owned(), Some((*name).to_owned()))),
    )
}

fn fact_value<'a>(card: &'a Value, label: &str) -> Option<&'a str> {
    let facts = card["facts"].as_array().unwrap();
    let fact = facts.iter().find(|fact| fact["label"] == label)?;
    fact["value"].as_str()
}

#[test]
fn a_flow_card_says_for_whom_the_flow_works() {
    let registry = names(&[("ag_alba", "Alba")]);
    let home = Some("Home");
    let failed = Some("workspace display name unavailable");
    let limit = Some("7 Fonsos per run");
    let agent = |id: &str| json!({"kind":"agent","id":id});
    let workspace = json!({"kind":"workspace","id":"ws_1"});
    for (audience, name, error, expected, expected_limit) in [
        (agent("ag_alba"), None, None, "Alba", None),
        (agent("ag_unknown"), None, None, "ag_unknown", None),
        (agent("$self"), None, None, "This Fonso", None),
        (
            workspace.clone(),
            home,
            None,
            "Every Fonso in the workspace Home",
            limit,
        ),
        (
            workspace.clone(),
            Some(" \n"),
            None,
            "Every Fonso in the workspace ws_1",
            limit,
        ),
        (
            workspace,
            None,
            failed,
            "Every Fonso in the workspace ws_1",
            limit,
        ),
        (
            json!({"kind":"global"}),
            None,
            None,
            "Every Fonso in every workspace",
            limit,
        ),
    ] {
        let mut raw = manifest(1);
        raw["audience"] = audience;
        raw["max_targets"] = json!(7);
        raw["ops"] = json!([{"module":"mail","op":"send","for_target":"delegate"}]);
        let bytes = raw.to_string();
        let details = FlowDetails {
            agent_names: &registry,
            audience_name: name,
            workspace_name_error: error,
            ..details()
        };
        let card = flow(&input(&bytes, &[]), &details).unwrap();
        assert_eq!(fact_value(&card, "Works for"), Some(expected), "{raw}");
        assert_eq!(
            fact_value(&card, "Acts for at most"),
            expected_limit,
            "{raw}"
        );
        assert_eq!(
            fact_value(&card, "Can act for each of these Fonsos with"),
            Some("mail send")
        );
        assert_eq!(
            fact_value(&card, "Workspace name"),
            error.map(|_| "couldn't be read")
        );
        for old in [
            "Audience",
            "Can act as each Fonso in the audience for",
            "Workspace name (core-observed)",
        ] {
            assert_eq!(fact_value(&card, old), None, "{raw}");
        }
        assert_eq!(card["flow_install"]["manifest_json"], bytes);
    }
}

#[test]
fn a_single_audience_names_the_same_recipient_on_install_and_update() {
    let registry = names(&[("ag_alba", "Alba"), ("ag_basil", "Basil")]);
    let details = FlowDetails {
        agent_names: &registry,
        ..details()
    };
    let make = |version, id: &str| {
        let mut raw = manifest(version);
        raw["audience"] = json!({"kind":"agent","id":id});
        raw["sinks"] = json!([{"agent":"$audience","digest_max":"wake"}]);
        raw["trigger"] = json!({"schedule":{"interval":"600s","missed":"skip"}});
        raw.to_string()
    };
    let first = make(1, "ag_alba");
    let card = flow(&input(&first, &[]), &details).unwrap();
    assert_eq!(fact_value(&card, "Works for"), Some("Alba"));
    assert_eq!(capability_row(&card, "Notifies"), "Alba, waking it");
    assert_eq!(capability_row(&card, "Runs"), "Every 10 minutes");
    assert_eq!(card["flow_install"]["manifest_json"], first);

    let second = make(2, "ag_basil");
    let mut update = input(&second, &[]);
    update.history = History {
        has_earlier_version: true,
        approved: Some(Version {
            manifest_json: &first,
            script: SCRIPT,
        }),
    };
    let card = flow(&update, &details).unwrap();
    assert_eq!(
        card["comparison"]["rows"],
        json!([
            {"label":"Notifies","change":"removed","before":"Alba, waking it"},
            {"label":"Notifies","change":"added","after":"Basil, waking it"}
        ])
    );
}

#[test]
fn a_flow_card_names_every_listed_fonso_and_changes_only_display_text() {
    let mut raw = manifest(1);
    raw["purpose"] = json!("Tell ag_basil about ag_alba.");
    raw["explanation"] = json!("Sends ag_basil a digest.");
    raw["sinks"] = json!([
        {"agent":"ag_basil","digest_max":"wake"},
        {"agent":"$self","digest_max":"silent"},
        {"agent":"ag_gone","digest_max":"piggyback"},
        {"kind":"room","room_id":"ag_basil","mentions":["ag_basil"]}
    ]);
    raw["status"] = json!(["ag_basil", "$self"]);
    raw["claims"] = json!([{"agent":"ag_basil","source_kind":"idleness"}]);
    raw["facts"] = json!({"targets":["ag_alba","ag_basil"]});
    raw["board"] = json!([{"agent":"ag_basil","title":"ag_basil"}]);
    raw["board_read"] = json!(["ag_basil"]);
    let bytes = raw.to_string();
    let registry = names(&[("ag_basil", "Basil")]);
    let warnings = json!([{"code":"note","detail":"ag_basil is busy"}]);
    let details = FlowDetails {
        // The author is named from its own verified name, not the registry read.
        author: Author::Scope {
            reference: "scope-ref",
            agent_id: "ag_alba",
            verified_name: "Alba",
        },
        agent_names: &registry,
        warnings: &warnings,
        ..details()
    };
    let card = flow(&input(&bytes, &[provider(true)]), &details).unwrap();
    for (label, expected) in [
        (
            "Sends digests to",
            "Basil, may wake it; this Fonso, kept silent, never wakes it; ag_gone, delivered with its next turn",
        ),
        ("Can set status for", "Basil, this Fonso"),
        ("Can claim", "Basil, when it is idle"),
        ("Can post to board", "Basil, lane ag_basil"),
        ("Board reads", "What's on Basil's board"),
        ("Author", "Alba (verified)"),
        ("Warnings", "Ag_basil is busy."),
    ] {
        assert_eq!(fact_value(&card, label), Some(expected), "{label}");
    }
    assert!(
        fact_value(&card, "Can read")
            .unwrap()
            .starts_with("How busy Alba and Basil are")
    );
    let notifies: BTreeSet<_> = capability_row(&card, "Notifies").lines().collect();
    assert_eq!(
        notifies,
        BTreeSet::from([
            "Basil, waking it",
            "Basil, by a mention in the room ag_basil",
            "This Fonso, quietly",
            "ag_gone",
            "The room ag_basil",
        ])
    );
    assert_eq!(card["explanation"]["text"], raw["explanation"]);
    assert_eq!(card["flow_install"]["manifest_json"], bytes);
    assert_eq!(card["flow_install"]["author"]["agent_id"], "ag_alba");
    let hash = hex(&code_hash(SCRIPT, &bytes));
    assert_eq!(card["binding"]["code_hash"], hash);
    assert_eq!(fact_value(&card, "Code hash"), Some(hash.as_str()));

    // Reviews and copies of catalog packages keep their wording.
    for card in [
        package(&input(&bytes, &[])).unwrap(),
        catalog_copy(&input(&bytes, &[]), &details, "copy-id", "Alba").unwrap(),
    ] {
        assert!(
            fact_value(&card, "Sends digests to")
                .unwrap()
                .starts_with("ag_basil, may wake it")
        );
    }
}

#[test]
fn fonsos_that_could_be_mistaken_for_each_other_keep_their_id() {
    let mut registry = AgentNames::new([
        ("ag_1".into(), Some("Alba".into())),
        ("ag_2".into(), Some(" Al\u{202e}ba\n".into())),
        ("ag_3".into(), Some("ag_4".into())),
        ("ag_4".into(), None),
        ("ag_5".into(), Some("$self".into())),
        ("ag_6".into(), Some("Basil".into())),
        ("ag_7".into(), Some("\u{200b}".into())),
        // The label that the second name gets because the first is the same.
        ("ag_8".into(), Some("Alba (ag_1)".into())),
        ("ag_9".into(), Some("This Fonso".into())),
        ("ag_10".into(), Some("A Fonso in its audience".into())),
        ("ag_11".into(), Some("Cleo, waking it".into())),
        ("ag_12".into(), Some("Dora".into())),
        ("ag_13".into(), Some("do\u{200b}ra".into())),
        ("ag_14".into(), Some("Edda (north)".into())),
    ]);
    for (id, expected) in [
        ("ag_1", "Alba (ag_1)"),
        ("ag_2", "Alba (ag_2)"),
        ("ag_3", "ag_4 (ag_3)"),
        ("ag_4", "ag_4"),
        ("ag_5", "$self (ag_5)"),
        ("ag_6", "Basil"),
        ("ag_7", "ag_7"),
        ("ag_8", "Alba (ag_1) (ag_8)"),
        ("ag_9", "This Fonso (ag_9)"),
        ("ag_10", "A Fonso in its audience (ag_10)"),
        ("ag_11", "Cleo, waking it (ag_11)"),
        ("ag_12", "Dora (ag_12)"),
        ("ag_13", "do\u{200b}ra (ag_13)"),
        ("ag_14", "Edda (north)"),
        // A name is not an id, so it is never matched against the registry.
        ("Basil", "Basil"),
    ] {
        assert_eq!(registry.label(id), expected);
    }
    // An id on the card that isn't registered can read like a Fonso's name.
    let listed = json!({"status":["Basil"]}).to_string();
    registry = registry.for_card(Author::Operator, [listed.as_str()].into_iter());
    assert_eq!(registry.label("ag_6"), "Basil (ag_6)");
    assert_eq!(registry.label("Basil"), "Basil");
}

#[test]
fn the_verified_author_name_fills_in_for_one_that_the_registry_lacks() {
    let registry = AgentNames::new([
        ("ag_alba".into(), None),
        ("ag_basil".into(), Some("Basil".into())),
    ]);
    let author = |agent_id, name| Author::Moved { agent_id, name };
    let listed = json!({"status":["ag_alba","ag_basil"]}).to_string();
    let card = registry.for_card(author("ag_alba", "Alba"), [listed.as_str()].into_iter());
    assert_eq!(card.label("ag_alba"), "Alba");
    // An author without a name is given by its id.
    let card = registry.for_card(
        author("ag_basil", "ag_basil"),
        [listed.as_str()].into_iter(),
    );
    assert_eq!(card.label("ag_basil"), "Basil");
}

/// An update's `Notifies` rows for the change from one digest recipient to
/// another, as `(before, after)`.
fn recipient_change(registry: &AgentNames, from: &str, to: &str) -> (String, String) {
    let prior = sinks_manifest(1, json!([{"agent":from,"digest_max":"wake"}]));
    let next = sinks_manifest(2, json!([{"agent":to,"digest_max":"wake"}]));
    let mut input = input(&next, &[]);
    input.history = History {
        has_earlier_version: true,
        approved: Some(Version {
            manifest_json: &prior,
            script: SCRIPT,
        }),
    };
    let details = FlowDetails {
        agent_names: registry,
        ..details()
    };
    let card = flow(&input, &details).unwrap();
    let rows = card["comparison"]["rows"].as_array().unwrap();
    let [removed, added] = rows.as_slice() else {
        panic!("{from} to {to}: {rows:?}");
    };
    assert_eq!(removed["change"], "removed");
    assert_eq!(added["change"], "added");
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    (text(&removed["before"]), text(&added["after"]))
}

#[test]
fn an_update_shows_every_change_of_recipient_whatever_the_names_are() {
    // The third is called what the first is shown as.
    let registry = names(&[
        ("ag_a", "Twin"),
        ("ag_b", "Twin"),
        ("ag_c", "Twin (ag_a)"),
        ("ag_d", "$self"),
        ("ag_e", "This Fonso"),
        ("ag_f", "A Fonso in its audience"),
        ("ag_g", "Gone"),
    ]);
    for (from, to, before, after) in [
        ("ag_a", "ag_c", "Twin (ag_a)", "Twin (ag_a) (ag_c)"),
        ("ag_c", "ag_a", "Twin (ag_a) (ag_c)", "Twin (ag_a)"),
        ("ag_a", "ag_b", "Twin (ag_a)", "Twin (ag_b)"),
        ("$self", "ag_d", "This Fonso", "$self (ag_d)"),
        ("$self", "ag_e", "This Fonso", "This Fonso (ag_e)"),
        (
            "$audience",
            "ag_f",
            "A Fonso in its audience",
            "A Fonso in its audience (ag_f)",
        ),
        // The approved version lists an id that nobody has any more.
        ("Gone", "ag_g", "Gone", "Gone (ag_g)"),
    ] {
        assert_eq!(
            recipient_change(&registry, from, to),
            (
                format!("{before}, waking it"),
                format!("{after}, waking it")
            )
        );
    }
}

/// The same recipients stay as they were while one that reads like them is added
/// and another is dropped.
#[test]
fn an_update_keeps_overlapping_recipients_apart() {
    let registry = names(&[("ag_a", "Twin"), ("ag_b", "Twin"), ("ag_c", "Twin (ag_a)")]);
    let sinks = |agents: &[&str]| {
        agents
            .iter()
            .map(|agent| json!({"agent":agent,"digest_max":"wake"}))
            .collect::<Value>()
    };
    let prior = sinks_manifest(1, sinks(&["ag_a", "ag_b"]));
    let next = sinks_manifest(2, sinks(&["ag_a", "ag_c"]));
    let mut input = input(&next, &[]);
    input.history = History {
        has_earlier_version: true,
        approved: Some(Version {
            manifest_json: &prior,
            script: SCRIPT,
        }),
    };
    let details = FlowDetails {
        agent_names: &registry,
        ..details()
    };
    assert_eq!(
        flow(&input, &details).unwrap()["comparison"]["rows"],
        json!([
            {"label":"Notifies","change":"removed","before":"Twin (ag_b), waking it"},
            {"label":"Notifies","change":"added","after":"Twin (ag_a) (ag_c), waking it"}
        ])
    );
}

#[test]
fn an_update_names_the_fonsos_that_a_version_no_longer_reaches() {
    let prior = sinks_manifest(1, json!([{"agent":"ag_basil","digest_max":"wake"}]));
    let next = sinks_manifest(2, json!([{"agent":"ag_alba","digest_max":"wake"}]));
    let mut input = input(&next, &[]);
    input.history = History {
        has_earlier_version: true,
        approved: Some(Version {
            manifest_json: &prior,
            script: SCRIPT,
        }),
    };
    let registry = names(&[("ag_alba", "Alba"), ("ag_basil", "Basil")]);
    let details = FlowDetails {
        agent_names: &registry,
        ..details()
    };
    assert_eq!(
        flow(&input, &details).unwrap()["comparison"]["rows"],
        json!([
            {"label":"Notifies","change":"removed","before":"Basil, waking it"},
            {"label":"Notifies","change":"added","after":"Alba, waking it"}
        ])
    );
}
