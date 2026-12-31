use super::*;
use std::collections::BTreeSet;

const DIRECTORY: &str = "catalog-flow-update-access-v1.3";
const LIFETIME_DIRECTORY: &str = "catalog-flow-update-access-v1.4-pretag";
/// The refused notice update has no review text, so its sample stays here.
const REFUSAL_DIRECTORY: &str = "catalog-flow-update-access-v1.1";
const GROWTH_TEXT_DIRECTORY: &str = "catalog-flow-growth-text-v1.1";
const TEMPLATE_TEXT_DIRECTORY: &str = "catalog-flow-template-text-v1-pretag2";
const TEMPLATE_WORDS_DIRECTORY: &str = "catalog-flow-template-words-v1-pretag";
const SCRIPT: &str = "return null;";
const ROOTS_SAMPLE: &str = "roots.json";
#[cfg(not(windows))]
const ROOTS_CHILD: &str = "BASAL_CATALOG_UPDATE_ACCESS_ROOTS_CHILD";
const SAMPLE_FILES: &[&str] = &[
    "ops.json",
    "sinks.json",
    "facts-claims.json",
    ROOTS_SAMPLE,
    "web-keys.json",
    "spend-events-templates.json",
    "clearing.json",
];

fn grants(version: u32, title: &str, purpose: &str, fields: Value) -> Value {
    let mut value = manifest(version);
    value["title"] = json!(title);
    value["purpose"] = json!(purpose);
    value["explanation"] = json!(purpose);
    value
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    value
}

fn install_versions(fixture: &Fixture, packages: Vec<Value>) {
    fixture.generation(1, packages);
    fixture.apply().unwrap();
}

fn record_update(name: &str, fixture: &Fixture, packages: &[Value]) {
    let reply = check_compact_v2(fixture, packages);
    assert_eq!(reply["ok"], true, "{name}: {reply}");
    assert_eq!(reply["flows"].as_array().unwrap().len(), packages.len());
    for (flow, package) in reply["flows"].as_array().unwrap().iter().zip(packages) {
        assert_eq!(flow["name"], package["name"], "{name}");
        assert_eq!(flow["version"], "2.0.0", "{name}");
        assert_eq!(flow["flow"]["update"]["from_version"], 1, "{name}");
        assert_eq!(
            reply["card_facts"][flow["name"].as_str().unwrap()]["version"],
            2
        );
    }
    let directory = if name == "spend-events-templates.json" {
        vector_checksum(DIRECTORY, name);
        LIFETIME_DIRECTORY
    } else {
        DIRECTORY
    };
    flow_vector_for(directory, name, &reply);
}

fn record_pair(name: &str, package: &str, fixture: &Fixture, before: Value, after: Value) {
    install_versions(
        fixture,
        vec![fixture.version(package, "1.0.0", before, SCRIPT)],
    );
    record_update(
        name,
        fixture,
        &[fixture.version(package, "2.0.0", after, SCRIPT)],
    );
}

#[test]
fn board_tidy_v10_update_needs_no_new_access() {
    check_board_tidy_update(
        (
            "9.0.0",
            9,
            include_str!("../tests/fixtures/board-tidy-v9/manifest.json"),
            include_str!("../tests/fixtures/board-tidy-v9/flow.js"),
        ),
        BOARD_TIDY_V10,
        &["version", "explanation", "changes"],
    );
}

const BOARD_TIDY_V10: (&str, u32, &str, &str) = (
    "9.0.1",
    10,
    include_str!("../tests/fixtures/board-tidy-v10/manifest.json"),
    include_str!("../tests/fixtures/board-tidy-v10/flow.js"),
);

#[test]
fn board_tidy_v14_update_needs_no_new_access() {
    check_board_tidy_update(
        BOARD_TIDY_V10,
        (
            "9.0.5",
            14,
            include_str!("../../../templates/board-tidy/manifest.json"),
            include_str!("../../../templates/board-tidy/flow.js"),
        ),
        &[
            "version",
            "title",
            "purpose",
            "explanation",
            "changes",
            "display",
        ],
    );
}

fn check_board_tidy_update(
    (before_semver, before_version, before_manifest, before_script): (&str, u32, &str, &str),
    (after_semver, after_version, after_manifest, after_script): (&str, u32, &str, &str),
    changed_fields: &[&str],
) {
    let fixture = Fixture::new();
    fixture.catalog.mock.set_flow_capable("prefrontal", true);
    for op in ["board.read", "board.waits_on_me", "work.unsettled"] {
        fixture.catalog.mock.set_op(
            "prefrontal",
            op,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    let mut before: Value = serde_json::from_str(before_manifest).unwrap();
    let mut after: Value = serde_json::from_str(after_manifest).unwrap();
    assert_eq!(before["version"], before_version);
    assert_eq!(after["version"], after_version);
    let package = |semver: &str, flow: &Value, script: &str| {
        let mut flow = flow.clone();
        flow["id"] = json!(wire::map_name(BOARD_TIDY).unwrap());
        let manifest = release_json(flow);
        let published_hash = match semver {
            "9.0.0" => Some("8c14164295a2234b52d27ea9462e6c3e936de1b4d3f7bf6cb3422748f3d9483d"),
            "9.0.1" => Some("f113d5477d6a814554c78f90a72a779d2da44486e76f281688bf634f948b562f"),
            _ => None,
        };
        if let Some(published_hash) = published_hash {
            assert_eq!(
                basal_core::ids::hex(&basal_core::ids::code_hash(script, &manifest)),
                published_hash
            );
        }
        let envelope = release_json(json!({
            "schema":"ck-package/v1","kind":"flow","name":BOARD_TIDY,"version":semver,
            "files":[],"body":{"manifest":"flow.json","script":"flow.js"}
        }));
        let archive = ustar(&[
            ("ck.json", &envelope),
            ("flow.json", &manifest),
            ("flow.js", script),
        ]);
        fixture.add_archive(BOARD_TIDY, semver, &envelope, archive)
    };
    install_versions(
        &fixture,
        vec![package(before_semver, &before, before_script)],
    );
    let reply = check_compact_v2(&fixture, &[package(after_semver, &after, after_script)]);
    assert_eq!(reply["ok"], true, "{reply}");
    let facts = &reply["card_facts"][BOARD_TIDY];
    assert_eq!(facts["version"], after_version);
    assert_eq!(
        facts["update"],
        json!({"wider":false,"growth":[],"clears_values":false})
    );
    let flow = &reply["flows"][0];
    assert_eq!(flow["name"], BOARD_TIDY);
    assert_eq!(flow["version"], after_semver);
    assert_eq!(flow["flow"]["update"]["from_version"], before_version);
    assert_eq!(flow["asks"], false);

    for &field in changed_fields {
        let old = before.as_object_mut().unwrap().remove(field).unwrap();
        let new = after.as_object_mut().unwrap().remove(field).unwrap();
        assert_ne!(old, new, "{field}");
    }
    assert_eq!(before, after, "no other manifest field may change");
}

fn ops() {
    const PACKAGE: &str = "@example/ticket-triage";
    let fixture = Fixture::new();
    model_op(&fixture, OpKind::Query);
    fixture
        .catalog
        .mock
        .set_tool_contract("mock", "get", json!({"modes":["flow"]}));
    let before = grants(
        1,
        "Ticket triage",
        "Classify tickets and route follow-ups.",
        json!({
            "audience":{"kind":"agent","id":AGENT},
            "ops":[{"module":"mock","op":"get"}]
        }),
    );
    install_versions(
        &fixture,
        vec![fixture.version(PACKAGE, "1.0.0", before, SCRIPT)],
    );

    model_op(&fixture, OpKind::Mutate);
    let after = grants(
        2,
        "Ticket triage",
        "Classify tickets and route follow-ups.",
        json!({
            "changes":"Classify tickets with a model and let the flow act for its audience.",
            "audience":{"kind":"global"},
            "ops":[{"module":"mock","op":"get","for_target":"delegate"},{"module":"mock","op":"echo"}],
            "model_cost_usd":{"per_run":0.25,"usd":1.0,"window":"1h"}
        }),
    );
    record_update(
        "ops.json",
        &fixture,
        &[fixture.version(PACKAGE, "2.0.0", after, SCRIPT)],
    );
}

fn sinks() {
    const PACKAGE: &str = "@example/queue-alerts";
    let fixture = Fixture::new();
    let before = grants(
        1,
        "Queue alerts",
        "Report delays in the example queue.",
        json!({
            "audience":{"kind":"agent","id":AGENT},
            "sinks":[{"agent":"$audience","digest_max":"silent"}]
        }),
    );
    let after = grants(
        2,
        "Queue alerts",
        "Report delays in the example queue.",
        json!({
            "changes":"Wake the recipient for delays and mention them in the example room.",
            "audience":{"kind":"agent","id":AGENT},
            "sinks":[{"agent":"$audience","digest_max":"wake","break_through":true},
                     {"kind":"room","room_id":"rm_example_queue","mentions":[AGENT]}]
        }),
    );
    record_pair("sinks.json", PACKAGE, &fixture, before, after);
}

fn facts_claims() {
    const PACKAGE: &str = "@example/case-board";
    let fixture = Fixture::new();
    let before = grants(
        1,
        "Case board",
        "Summarize activity on the example case board.",
        json!({"max_targets":1}),
    );
    let after = grants(
        2,
        "Case board",
        "Summarize activity on the example case board.",
        json!({
            "changes":"Read case details, claim cases and start tracking two targets.",
            "status":[AGENT], "max_targets":2,
            "facts":{"targets":[AGENT],"text":true},
            "claims":[{"agent":AGENT,"source_kind":"case"}],
            "private_content_providers":["example-models"]
        }),
    );
    record_pair("facts-claims.json", PACKAGE, &fixture, before, after);
}

fn web_keys() {
    const PACKAGE: &str = "@example/inventory-sync";
    let fixture = Fixture::new();
    let before = grants(
        1,
        "Inventory sync",
        "Synchronize the example inventory services.",
        json!({
            "net":{"fetch":[{"host":"inventory.example.com","methods":["GET"]}]},
            "secrets":[{"provider":"example-inventory","target":{"scheme":"https","host":"inventory.example.com","path":"/stock"},"methods":["GET"]}]
        }),
    );
    let after = grants(
        2,
        "Inventory sync",
        "Synchronize the example inventory services.",
        json!({
            "changes":"Write inventory records and read from the archive service.",
            "net":{"fetch":[{"host":"inventory.example.com","methods":["GET","POST"]},
                            {"host":"archive.example.com","methods":["GET"]}]},
            "secrets":[{"provider":"example-inventory","target":{"scheme":"https","host":"inventory.example.com","path":"/stock"},"methods":["GET","POST"]},
                       {"provider":"example-archive","target":{"scheme":"https","host":"archive.example.com","path":"/stock"},"methods":["GET"]}]
        }),
    );
    record_pair("web-keys.json", PACKAGE, &fixture, before, after);
}

fn spend_events_templates() {
    const SUMMARIES: &str = "@example/ticket-summaries";
    const REMINDER: &str = "@example/shipment-reminder";
    let fixture = Fixture::new();
    model_op(&fixture, OpKind::Query);
    fixture.catalog.mock.set_event(
        "example-shipping",
        "shipment_ready",
        1,
        EventDecl {
            headers: vec![],
            origin: EventOrigin::External,
            body: EventBody::Inline,
        },
    );
    let summaries = |version| {
        let mut value = model_manifest(version);
        value["title"] = json!("Ticket summaries");
        value["purpose"] = json!("Summarize example tickets in batches.");
        value["explanation"] = value["purpose"].clone();
        value
    };
    let reminder = |version| {
        grants(
            version,
            "Shipment reminder",
            "Send a reminder for example shipments.",
            json!({
                "params":{"batch_size":{"type":"integer","min":1,"max":5}},
                "template":{"max_per_agent":4,"max_lifetime":"1h"}
            }),
        )
    };
    install_versions(
        &fixture,
        vec![
            fixture.version(SUMMARIES, "1.0.0", summaries(1), SCRIPT),
            fixture.version(REMINDER, "1.0.0", reminder(1), SCRIPT),
        ],
    );

    let mut more_spend = summaries(2);
    more_spend["changes"] = json!("Summarize larger batches more often.");
    more_spend["model_cost_usd"] = json!({"per_run":0.75,"usd":2.0,"window":"30m"});
    let mut event = reminder(2);
    event["changes"] = json!("Also run when a shipment is ready and allow larger, longer batches.");
    event["trigger"]["events"] =
        json!([{"module":"example-shipping","name":"shipment_ready","version":1}]);
    event["params"]["batch_size"]["max"] = json!(10);
    event["template"]["max_lifetime"] = json!("2h");
    record_update(
        "spend-events-templates.json",
        &fixture,
        &[
            fixture.version(SUMMARIES, "2.0.0", more_spend, SCRIPT),
            fixture.version(REMINDER, "2.0.0", event, SCRIPT),
        ],
    );
}

/// The provider's own words for new access go only to a caller that asks.
#[test]
fn new_operations_carry_their_providers_words_for_a_caller_that_reads_them() {
    const PACKAGE: &str = "@example/repository-watch";
    let description = format!(
        "Read {} on Example Forge. Technical details follow.",
        "issues, ".repeat(30)
    );
    let fixture = with_install_catalog(
        Fixture::new(),
        vec![json!({
            "module_id":"example-forge", "display_name":"Example Forge",
            "roles":[{"role":"management_surface","operations":[
                {"name":"events_get","kind":"query","description":"Read one event."},
                {"name":"issues.read","kind":"query",
                 "description":"Read issues\u{202e} and comments\non Example Forge. Uses the module's grants."},
                {"name":"long_read","kind":"query","description":description},
                {"name":"plain_read","kind":"query"}
            ]}]
        })],
    );
    fixture.catalog.mock.set_flow_capable("example-forge", true);
    for op in ["events_get", "issues.read", "long_read", "plain_read"] {
        fixture.catalog.mock.set_op(
            "example-forge",
            op,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    let watch = |version, ops: &[&str]| {
        let ops: Vec<_> = ops
            .iter()
            .map(|op| json!({"module":"example-forge","op":op}))
            .collect();
        grants(
            version,
            "Repository watch",
            "Watch one repository.",
            json!({"ops":ops}),
        )
    };
    install_versions(
        &fixture,
        vec![fixture.version(PACKAGE, "1.0.0", watch(1, &["events_get"]), SCRIPT)],
    );
    let packages = [fixture.version(
        PACKAGE,
        "2.0.0",
        watch(2, &["events_get", "issues.read", "long_read", "plain_read"]),
        SCRIPT,
    )];
    let check = |accepts: Option<Value>| {
        let mut params = check_params(&packages);
        params["review"] = json!("compact/v2");
        if let Some(accepts) = accepts {
            params["accepts"] = accepts;
        }
        fixture
            .module
            .handle(&caller(), "catalog_consumer.check", params)
            .unwrap()
    };
    let growth = |reply: &Value| reply["card_facts"][PACKAGE]["update"]["growth"].clone();

    let without = check(None);
    assert_eq!(
        growth(&without),
        json!([
            {"kind":"op_added","item":"example-forge.issues.read"},
            {"kind":"op_added","item":"example-forge.long_read"},
            {"kind":"op_added","item":"example-forge.plain_read"}
        ])
    );
    assert_eq!(check(Some(json!(["something.else"]))), without);

    let with = check(Some(json!(["something.else", "flow.growth_text"])));
    let entries = growth(&with);
    assert_eq!(
        entries[0]["text"],
        "Example Forge: Read issues and comments on Example Forge."
    );
    let long = entries[1]["text"].as_str().unwrap();
    assert_eq!(long.chars().count(), 200, "{long}");
    assert!(long.starts_with("Example Forge: Read issues, ") && long.ends_with('…'));
    assert!(entries[2].get("text").is_none(), "{entries}");
    assert_eq!(
        check(Some(json!([
            "flow.growth_text",
            "flow.template_text",
            "flow.template_words"
        ]))),
        with
    );
    // The comparison names an operation as the review's own list does.
    let rows = with["flows"][0]["flow"]["update"]["rows"].to_string();
    assert!(
        rows.contains("Example Forge: Read issues"),
        "the technical name is still shown: {rows}"
    );
    assert!(!rows.contains("issues.read on"), "{rows}");
    flow_vector_for(GROWTH_TEXT_DIRECTORY, "without-text.json", &without);
    flow_vector_for(GROWTH_TEXT_DIRECTORY, "with-text.json", &with);
}

fn ongoing_catalog_updates() -> (Fixture, Vec<Value>) {
    macro_rules! previous {
        ($file:literal) => {
            include_str!(concat!("../tests/fixtures/lifetime-updates/", $file))
        };
    }
    macro_rules! current {
        ($name:literal, $file:literal) => {
            include_str!(concat!("../../../templates/", $name, "/", $file))
        };
    }
    let fixture = Fixture::new();
    fixture.catalog.mock.set_flow_capable("plexus", true);
    let mut before = Vec::new();
    let mut after = Vec::new();
    for (name, from, to, previous, current, previous_script, current_script) in [
        (
            "github-ci-watch",
            5,
            7,
            previous!("github-ci-watch.json"),
            current!("github-ci-watch", "manifest.json"),
            current!("github-ci-watch", "flow.js"),
            current!("github-ci-watch", "flow.js"),
        ),
        (
            "github-repo-events",
            8,
            10,
            previous!("github-repo-events.json"),
            current!("github-repo-events", "manifest.json"),
            previous!("github-repo-events.js"),
            current!("github-repo-events", "flow.js"),
        ),
        (
            "review-findings",
            5,
            7,
            previous!("review-findings.json"),
            current!("review-findings", "manifest.json"),
            current!("review-findings", "flow.js"),
            current!("review-findings", "flow.js"),
        ),
    ] {
        let name = format!("@cortexkit/flow-{name}");
        let load = |manifest: &str, version| {
            let mut manifest: Value = serde_json::from_str(manifest).unwrap();
            assert_eq!(manifest["version"], version);
            manifest["id"] = json!(wire::map_name(&name).unwrap());
            for event in manifest["trigger"]["events"].as_array().unwrap() {
                fixture.catalog.mock.set_event(
                    "plexus",
                    event["name"].as_str().unwrap(),
                    event["version"].as_u64().unwrap() as u32,
                    EventDecl {
                        headers: event["match"]
                            .as_object()
                            .unwrap()
                            .keys()
                            .cloned()
                            .collect(),
                        origin: EventOrigin::External,
                        body: EventBody::Inline,
                    },
                );
            }
            for op in manifest["ops"].as_array().unwrap() {
                fixture.catalog.mock.set_op(
                    "plexus",
                    op["op"].as_str().unwrap(),
                    OpDecl {
                        kind: Some(OpKind::Query),
                        cause_echo: false,
                        shell_capable: false,
                    },
                );
            }
            manifest
        };
        before.push(fixture.version(
            &name,
            &format!("{from}.0.0"),
            load(previous, from),
            previous_script,
        ));
        after.push(fixture.version(
            &name,
            &format!("{to}.0.0"),
            load(current, to),
            current_script,
        ));
    }
    install_versions(&fixture, before);
    (fixture, after)
}

fn check_template_words(fixture: &Fixture, packages: &[Value], accepts: &[&str]) -> Value {
    let mut params = check_params(packages);
    params["review"] = json!("compact/v2");
    params["accepts"] = json!(accepts);
    let reply = fixture
        .module
        .handle(&caller(), "catalog_consumer.check", params)
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["card_facts"].as_object().unwrap().len(),
        packages.len()
    );
    reply
}

#[test]
fn catalog_flow_update_real_lifetime_updates_need_no_new_access() {
    let (fixture, packages) = ongoing_catalog_updates();
    let reply = check_template_words(&fixture, &packages, &["flow.growth_text"]);
    for package in &packages {
        let name = package["name"].as_str().unwrap();
        let update = &reply["card_facts"][name]["update"];
        assert_eq!(update["wider"], false, "{name}");
        assert_eq!(update["growth"], json!([]), "{name}");
    }
    assert_eq!(check_template_words(&fixture, &packages, &[]), reply);
    assert_eq!(
        check_template_words(&fixture, &packages, &["flow.template_text"]),
        reply
    );
}

fn template_update_examples(examples: &str) -> (Fixture, Vec<Value>) {
    let fixture = Fixture::new();
    let examples: Vec<Value> = serde_json::from_str(examples).unwrap();
    let mut before = Vec::new();
    let mut packages = Vec::new();
    for example in &examples {
        let name = example["name"].as_str().unwrap();
        let title = example["title"].as_str().unwrap();
        let make = |version, field: &str| {
            grants(
                version,
                title,
                "Run the example automation.",
                example[field].clone(),
            )
        };
        before.push(fixture.version(name, "1.0.0", make(1, "before"), SCRIPT));
        packages.push(fixture.version(name, "2.0.0", make(2, "after"), SCRIPT));
    }
    install_versions(&fixture, before);
    (fixture, packages)
}

#[test]
fn catalog_flow_update_template_text_examples() {
    let (fixture, packages) = template_update_examples(include_str!(
        "../../../test-vectors/catalog-flow-template-text-v1-pretag2/fixtures/examples.json"
    ));
    let without = check_template_words(&fixture, &packages, &["flow.growth_text"]);
    flow_vector_for(TEMPLATE_TEXT_DIRECTORY, "growth-text-only.json", &without);
    let mut reply = check_template_words(
        &fixture,
        &packages,
        &["flow.growth_text", "flow.template_text"],
    );
    let growth = |name| reply["card_facts"][name]["update"]["growth"].clone();
    let copies = json!({"kind":"template_changed","item":"template","text":"A Fonso can have up to 5 copies, before 2."});
    let setting = json!({"kind":"template_changed","item":"params","text":"The setting \"Count\" allows more than before."});
    assert_eq!(growth("@example/copy-limit"), json!([copies]));
    assert_eq!(growth("@example/setting-limit"), json!([setting]));
    assert_eq!(growth("@example/both-limits"), json!([setting, copies]));
    assert_eq!(growth("@example/longer-running"), json!([]));
    assert_eq!(
        reply["card_facts"]["@example/longer-running"]["update"]["wider"],
        false
    );
    flow_vector_for(TEMPLATE_TEXT_DIRECTORY, "with-template-text.json", &reply);
    for facts in reply["card_facts"].as_object_mut().unwrap().values_mut() {
        for growth in facts["update"]["growth"].as_array_mut().unwrap() {
            growth.as_object_mut().unwrap().remove("text");
        }
    }
    assert_eq!(reply, without);
}

#[test]
fn catalog_flow_update_template_words_examples() {
    use cortexkit_causes::{CauseList, Text};

    let (fixture, packages) = template_update_examples(include_str!(
        "../../../test-vectors/catalog-flow-template-words-v1-pretag/fixtures/examples.json"
    ));
    let check = |accepts: &[&str]| check_template_words(&fixture, &packages, accepts);
    let without = check(&["flow.growth_text", "flow.template_text"]);
    let mut reply = check(&[
        "flow.growth_text",
        "flow.template_text",
        "flow.template_words",
    ]);
    let growth = |name| reply["card_facts"][name]["update"]["growth"].clone();
    let copies = json!({"kind":"template_changed","item":"template",
        "text":"A Fonso can have up to 5 copies, before 2.",
        "words":[{"module":"basal","code":"template_copies_per_fonso","values":{"after":5,"before":2}}]});
    let setting_word = |title| json!({"module":"basal","code":"template_setting_wider","values":{"setting":{"text":title}}});
    let setting = json!({"kind":"template_changed","item":"params",
        "text":"The setting \"Count\" allows more than before.","words":[setting_word("Count")]});
    assert_eq!(growth("@example/copy-limit"), json!([copies]));
    assert_eq!(growth("@example/setting-limit"), json!([setting]));
    assert_eq!(growth("@example/both-limits"), json!([setting, copies]));
    assert_eq!(
        growth("@example/due-date"),
        json!([{"kind":"template_changed","item":"template",
            "text":"Board items that wait for it now show its time as their due date.",
            "words":[{"module":"basal","code":"template_due_date_shown"}]}])
    );
    let ordered_words = [
        "First limit",
        "Second limit",
        "Third limit",
        "Fourth limit",
        "Fifth limit",
        "Sixth limit",
    ]
    .map(setting_word);
    assert_eq!(
        growth("@example/many-settings"),
        json!([{"kind":"template_changed","item":"params","text":concat!(
            "The setting \"First limit\" allows more than before. ",
            "The setting \"Second limit\" allows more than before. ",
            "The setting \"Third limit\" allows more than before. ",
            "Other template rules also changed."
        ),"words":ordered_words}])
    );
    let list = CauseList::parse(include_bytes!("../causes-basal.json")).unwrap();
    flow_vector_for(TEMPLATE_WORDS_DIRECTORY, "with-template-words.json", &reply);
    flow_vector_for(
        TEMPLATE_WORDS_DIRECTORY,
        "without-template-words.json",
        &without,
    );
    if flow_vector_record_dir().is_none() {
        vector_checksum(TEMPLATE_WORDS_DIRECTORY, "fixtures/examples.json");
        vector_checksum(TEMPLATE_WORDS_DIRECTORY, "README.md");
    }
    for facts in reply["card_facts"].as_object_mut().unwrap().values_mut() {
        for growth in facts["update"]["growth"].as_array_mut().unwrap() {
            let words = growth.as_object_mut().unwrap().remove("words").unwrap();
            for word in words.as_array().unwrap() {
                let Text::Phrase(phrase) = Text::from_json(word).unwrap() else {
                    panic!("expected a phrase: {word}");
                };
                list.allows_phrase(&phrase).unwrap();
            }
        }
    }
    assert_eq!(reply, without);
    assert_eq!(
        check(&["flow.growth_text", "flow.template_words"]),
        check(&["flow.growth_text"])
    );
    assert_eq!(
        check(&["flow.template_text", "flow.template_words"]),
        check(&[])
    );
}

#[test]
fn moving_a_watch_from_one_folder_to_all_projects_is_new_access() {
    let release = |text: &str, id: &str| {
        let mut flow: Value = serde_json::from_str(text).unwrap();
        flow["id"] = json!(wire::map_name(id).unwrap());
        flow
    };
    for (package, version, setting, manifest, script, words, title) in [
        (
            "@cortexkit/flow-watch-file",
            8,
            "path",
            include_str!("../../../templates/watch-file/manifest.json"),
            include_str!("../../../templates/watch-file/flow.js"),
            "File: A file in one of your projects on this computer",
            "File",
        ),
        (
            "@cortexkit/flow-watch-git",
            9,
            "repo",
            include_str!("../../../templates/watch-git/manifest.json"),
            include_str!("../../../templates/watch-git/flow.js"),
            "Repository: A Git repository in one of your projects on this computer",
            "Repository",
        ),
    ] {
        let after = release(manifest, package);
        assert_eq!(after["version"], version);
        let mut before = after.clone();
        before["version"] = json!(version - 1);
        before["params"][setting]["under"] = json!(["~/Work"]);
        let fixture = Fixture::new();
        install_versions(
            &fixture,
            vec![fixture.version(package, "5.0.1", before, script)],
        );
        let packages = [fixture.version(package, "5.1.0", after, script)];
        let reply = check_compact_v2(&fixture, &packages);
        assert_eq!(reply["ok"], true, "{reply}");
        let update = &reply["card_facts"][package]["update"];
        assert_eq!(update["wider"], true, "{reply}");
        assert_eq!(
            update["growth"],
            json!([{"item":"params","kind":"template_changed"}])
        );
        let flow = &reply["flows"][0]["flow"];
        assert!(
            flow["extra"]
                .as_array()
                .unwrap()
                .contains(&json!({"label":"Settings","value":words})),
            "{flow:#}"
        );
        assert_eq!(flow["warnings"], json!([]));

        let with_text = check_template_words(
            &fixture,
            &packages,
            &["flow.growth_text", "flow.template_text"],
        );
        assert_eq!(
            with_text["card_facts"][package]["update"]["growth"],
            json!([{"item":"params","kind":"template_changed",
                "text":format!("The setting \"{title}\" allows more than before.")}]),
        );
    }
}

fn clearing() {
    let before = grants(
        1,
        "Stock counter",
        "Keep a running count of example stock.",
        json!({}),
    );
    let mut after = before.clone();
    after["version"] = json!(2);
    after["state_epoch"] = json!(2);
    after["changes"] = json!("Start the stock count over for the new reporting period.");
    record_pair(
        "clearing.json",
        "@example/stock-counter",
        &Fixture::new(),
        before,
        after,
    );
}

fn notice_refusal() {
    let fixture = Fixture::new();
    let mut notice = grants(
        1,
        "Queue alerts",
        "Report delays in the example queue.",
        json!({
            "audience":{"kind":"agent","id":AGENT}
        }),
    );
    const PACKAGE: &str = "@example/queue-notice";
    install_versions(
        &fixture,
        vec![fixture.version(PACKAGE, "1.0.0", notice.clone(), SCRIPT)],
    );
    notice["version"] = json!(2);
    notice["changes"] = json!("Report delays as notices.");
    let check_notice = |severity| {
        let mut next = notice.clone();
        next["sinks"] = json!([{"kind":"notice","severity_max":severity}]);
        check_compact_v2(&fixture, &[fixture.version(PACKAGE, "2.0.0", next, SCRIPT)])
    };
    let reply = check_notice("info");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["refusals"][0]["field"], "manifest", "{reply}");
    assert_eq!(
        reply["refusals"][0]["reason"],
        "sinks.notice: notices require an ordinary flow install with per-instance approval"
    );
    assert_eq!(reply, check_notice("attention"));
    flow_vector_for(REFUSAL_DIRECTORY, "notice-refused.json", &reply);
}

#[cfg(not(windows))]
fn roots() {
    let before = grants(
        1,
        "Export index",
        "Index the example export folders.",
        json!({
            "fs":{"read":["~/example-exports/daily"]}
        }),
    );
    let after = grants(
        2,
        "Export index",
        "Index the example export folders.",
        json!({
            "changes":"Index all exports and reference files, and write the daily index.",
            "fs":{"read":["~/example-exports","~/example-reference"],"write":["~/example-exports/daily"]}
        }),
    );
    record_pair(
        ROOTS_SAMPLE,
        "@example/export-index",
        &Fixture::new(),
        before,
        after,
    );
}

#[cfg(not(windows))]
fn record_roots_in_scratch_home() {
    // Intake checks that roots exist. Only the child gets a scratch HOME, so
    // parallel tests do not see a different environment and the reply keeps
    // the same synthetic paths on every machine.
    let home = tempfile::tempdir().unwrap();
    for path in ["example-exports/daily", "example-reference"] {
        std::fs::create_dir_all(home.path().join(path)).unwrap();
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("{module}::catalog_flow_update_access_recordings"),
            "--nocapture",
        ])
        .env("HOME", home.path())
        .env(ROOTS_CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("recorded example roots"),
        "root recording failed: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn assert_coverage() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let recording = flow_vector_record_dir();
    let mut items = BTreeSet::new();
    for name in SAMPLE_FILES {
        // Windows resolves ~ through the OS profile, not HOME, so it checks
        // the committed roots sample without creating folders in that profile.
        let directory = if cfg!(windows) && *name == ROOTS_SAMPLE {
            vector_checksum(DIRECTORY, name);
            root.join(DIRECTORY)
        } else if let Some(recording) = &recording {
            recording.clone()
        } else if *name == "spend-events-templates.json" {
            root.join(LIFETIME_DIRECTORY)
        } else {
            root.join(DIRECTORY)
        };
        let reply: Value =
            serde_json::from_slice(&std::fs::read(directory.join(name)).unwrap()).unwrap();
        for facts in reply["card_facts"].as_object().unwrap().values() {
            let update = &facts["update"];
            let growth = update["growth"].as_array().unwrap();
            assert_eq!(update["wider"], !growth.is_empty(), "{name}");
            assert_eq!(update["clears_values"], *name == "clearing.json", "{name}");
            assert_eq!(growth.is_empty(), *name == "clearing.json", "{name}");
            for entry in growth {
                items.insert((
                    entry["kind"].as_str().unwrap().to_owned(),
                    entry["item"].as_str().unwrap().to_owned(),
                ));
            }
        }
    }
    let template_examples: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/catalog-flow-template-text-v1-pretag2/growth-text-only.json"
    ))
    .unwrap();
    for facts in template_examples["card_facts"]
        .as_object()
        .unwrap()
        .values()
    {
        for entry in facts["update"]["growth"].as_array().unwrap() {
            items.insert((
                entry["kind"].as_str().unwrap().to_owned(),
                entry["item"].as_str().unwrap().to_owned(),
            ));
        }
    }
    for (kind, item) in [
        ("op_model_spend", "mock.get"),
        ("op_model_spend", "model_cost_usd"),
        ("spend_cap_higher", "per_run"),
        ("spend_cap_higher", "usd"),
        ("spend_cap_higher", "window"),
        ("template_changed", "params"),
        ("template_changed", "template"),
    ] {
        assert!(
            items.contains(&(kind.into(), item.into())),
            "missing {kind}: {item}"
        );
    }
    // Read the literal kinds constructed by the comparison, both through
    // GrowthSet and directly for template entries.
    let source = include_str!("../../basal-core/src/grant_growth.rs");
    let mut emitted: BTreeSet<_> = source
        .split("self.add(")
        .skip(1)
        .map(|site| {
            site.trim_start()
                .strip_prefix('"')
                .and_then(|literal| literal.split_once('"'))
                .expect("a grant growth kind must be a string literal")
                .0
        })
        .collect();
    emitted.extend(
        source
            .split("kind: \"")
            .skip(1)
            .map(|site| site.split_once('"').unwrap().0),
    );
    let recorded: BTreeSet<_> = items.iter().map(|(kind, _)| kind.as_str()).collect();
    assert!(recorded.is_subset(&emitted));
    assert_eq!(
        emitted.difference(&recorded).copied().collect::<Vec<_>>(),
        ["notice_louder", "notice_sink_added"],
        "every other grant growth kind needs a real catalog reply"
    );
    if recording.is_none() {
        vector_checksum(DIRECTORY, "README.md");
    }
}

#[test]
fn catalog_flow_update_access_recordings() {
    #[cfg(not(windows))]
    if std::env::var_os(ROOTS_CHILD).is_some() {
        roots();
        println!("recorded example roots");
        return;
    }
    ops();
    sinks();
    facts_claims();
    web_keys();
    spend_events_templates();
    clearing();
    notice_refusal();
    #[cfg(not(windows))]
    record_roots_in_scratch_home();
    assert_coverage();
}
