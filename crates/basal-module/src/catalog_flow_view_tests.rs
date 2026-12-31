use super::*;

use basal_host::consent::{Consent, ConsentError, DecisionSink};
use basal_host::{EventBody, EventOrigin};

#[path = "catalog_flow_view_v2_tests.rs"]
mod compact_v2;
#[path = "catalog_flow_update_access_tests.rs"]
mod update_access;

const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";
const BOARD_TIDY: &str = "@cortexkit/flow-board-tidy";
const REMIND_AT: &str = "@cortexkit/flow-remind-at";
const KEEPER_SCRIPT: &str = include_str!("../../../packages/flow-memory-keeper-list/flow.js");
const KEEPER_MANIFEST: &str =
    include_str!("../../../packages/flow-memory-keeper-list/manifest.json");
// keeper-v1-initial.json and keeper-v2-changed.json recorded the keeper script
// as it was before catalog version 4. They read this byte copy of that script
// so the recorded replies stay exact while the live package script changes.
const KEEPER_RECORDED_SCRIPT: &str = include_str!(
    "../../../test-vectors/catalog-flow-view-v1/packages/flow-memory-keeper-list/flow.js"
);
const KEEPER_V2_MANIFEST: &str = include_str!(
    "../../../test-vectors/catalog-flow-view-v1/packages/flow-memory-keeper-list/manifest.json"
);
const BOARD_TIDY_SCRIPT: &str =
    include_str!("../../../test-vectors/catalog-flow-view-v1/packages/flow-board-tidy/flow.js");
const BOARD_TIDY_FLOW: &str =
    include_str!("../../../test-vectors/catalog-flow-view-v1/packages/flow-board-tidy/flow.json");
const REMIND_AT_SCRIPT: &str =
    include_str!("../../../test-vectors/catalog-flow-view-v1/packages/flow-remind-at/flow.js");
const REMIND_AT_FLOW: &str =
    include_str!("../../../test-vectors/catalog-flow-view-v1/packages/flow-remind-at/flow.json");
const FLOW_VIEW_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1";
const PRESENT_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1.1";
const SETTINGS_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1.3";
const LATEST_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1.4";
const KEEPER_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1.5-pretag";

#[derive(Clone)]
struct InstallCatalogConsent {
    inner: MockConsent,
    modules: Vec<Value>,
}

impl Consent for InstallCatalogConsent {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        Ok(("cingulate".into(), self.modules.clone()))
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        self.inner.attach(sink);
    }
}

fn with_install_catalog(mut fixture: Fixture, modules: Vec<Value>) -> Fixture {
    fixture.module.consent = Arc::new(InstallCatalogConsent {
        inner: fixture.consent.clone(),
        modules,
    });
    fixture
}

fn check(fixture: &Fixture, packages: &[Value]) -> Value {
    fixture
        .module
        .handle(&caller(), "catalog_consumer.check", check_params(packages))
        .unwrap()
}

fn check_compact_v2(fixture: &Fixture, packages: &[Value]) -> Value {
    let mut params = check_params(packages);
    params["review"] = json!("compact/v2");
    fixture
        .module
        .handle(&caller(), "catalog_consumer.check", params)
        .unwrap()
}

fn flow_vector(name: &str, reply: &Value) {
    flow_vector_for(FLOW_VIEW_VECTOR_DIRECTORY, name, reply);
}

fn flow_vector_record_dir() -> Option<PathBuf> {
    std::env::var_os("BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS").map(|directory| {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(directory)
    })
}

fn flow_vector_for(vector_directory: &str, name: &str, reply: &Value) {
    let text = format!("{}\n", serde_json::to_string_pretty(reply).unwrap());
    if let Some(directory) = flow_vector_record_dir() {
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(name), text).unwrap();
    } else {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(vector_directory);
        assert_eq!(
            std::fs::read_to_string(directory.join(name)).unwrap(),
            text,
            "{vector_directory}/{name}"
        );
        vector_checksum(vector_directory, name);
    }
}

/// Apps pin these replies, which still say "flow" in the review text, so the files
/// must keep the bytes that their `SHA256SUMS` name.
#[test]
fn superseded_catalog_samples_keep_their_bytes() {
    for (directory, names) in [
        (
            FLOW_VIEW_VECTOR_DIRECTORY,
            ["two-flows.json", "oversize-omitted.json"].as_slice(),
        ),
        (PRESENT_VECTOR_DIRECTORY, &["persona-mixed.json"]),
        (
            SETTINGS_VECTOR_DIRECTORY,
            &[
                "keeper-v1-initial.json",
                "keeper-v2-changed.json",
                "extra-access.json",
                "persona-cto-check.reply.json",
            ],
        ),
        (
            "catalog-flow-view-v2",
            &[
                "added-provider-need.json",
                "added-two-keyed-flows.json",
                "present-and-added.json",
                "update-changed.json",
                "update-empty.json",
            ],
        ),
        (
            "catalog-flow-view-v2.6",
            &["cto-added-legacy.json", "cto-added.json"],
        ),
        (
            "catalog-flow-update-access-v1.1",
            &[
                "facts-claims.json",
                "ops.json",
                "roots.json",
                "sinks.json",
                "web-keys.json",
            ],
        ),
        (
            "catalog-flow-update-access-v1.2",
            &["clearing.json", "spend-events-templates.json"],
        ),
        (
            "catalog-flow-growth-text-v1",
            &["with-text.json", "without-text.json"],
        ),
        (
            "catalog-flows-v1",
            &["check-reply.json", "first-use-card-request.json"],
        ),
        ("catalog-flows-v1.6", &["check-reply.json"]),
        (
            "catalog-connect-v1",
            &[
                "check-needs.json",
                "ensure-missing-reference.json",
                "ensure-provider.json",
            ],
        ),
    ] {
        for name in names {
            vector_checksum(directory, name);
        }
    }
}

fn magic_context_catalog() -> Vec<Value> {
    vec![json!({
        "module_id":"magic-context",
        "display_name":"Magic Context",
        "events":[{
            "name":"memory_keeper_list", "version":1,
            "summary":"the daily list of memory suggestions is ready"
        }],
        "roles":[{"role":"management_surface","operations":[{
            "name":"events_get", "kind":"query",
            "description":"Read an event body. This second sentence is not shown."
        }]}]
    })]
}

fn keeper_v1() -> Value {
    json!({
        "format":1,
        "id":"cortexkit--flow-memory-keeper-list",
        "version":1,
        "title":"Magic Context memory keeper list",
        "purpose":"Wake Alfonso with Magic Context's daily memory keeper decisions for its home project.",
        "explanation":"Wake Alfonso with Magic Context's daily memory keeper list. Each Alfonso has its own copy of this flow and receives only the list addressed to it for its home project. The digest lists proposed memory decisions with their accept and keep calls, applied changes with their restore calls, and undecided memory ids. A resent list for the same project and date replaces an older digest that has not been delivered yet. The flow writes no files and changes no memories itself.",
        "changes":"First catalog version: one copy per Alfonso, waking with its home project's daily memory keeper list",
        "display":{"icon":"list-checks","name":["Memory keeper list for {agent}"]},
        "trigger":{"events":[{
            "module":"magic-context", "name":"memory_keeper_list", "version":1,
            "match":{"agent":"$self"}, "max_age":"24h"
        }]},
        "ops":[{"module":"magic-context","op":"events_get"}],
        "sinks":[{"agent":"$self","digest_max":"wake"}]
    })
}

fn keeper_package(fixture: &Fixture, version: &str, manifest: &str, script: &str) -> Value {
    let ck = json!({"schema":"ck-package/v1","kind":"flow","name":KEEPER,"version":version,
        "files":[],"body":{"manifest":"src/definition.json","script":"src/main.js"}})
    .to_string();
    let archive = ustar(&[
        ("ck.json", &ck),
        ("src/definition.json", manifest),
        ("src/main.js", script),
    ]);
    fixture.add_archive(KEEPER, version, &ck, archive)
}

fn release_json(mut value: Value) -> String {
    value.sort_all_objects();
    let mut text = serde_json::to_string_pretty(&value).unwrap();
    text.push('\n');
    text
}

fn published_flow_package(
    fixture: &Fixture,
    flow_name: &str,
    revision: &str,
    envelope_sha256: &str,
) -> Value {
    // This check uses the published package folders checked in under
    // test-vectors/catalog-flow-view-v1/packages, so shallow checkouts and
    // build servers without git history still see the exact bytes the release
    // published. The revision only names the source URL in the envelope.
    let (script, manifest_text) = match flow_name {
        "board-tidy" => (BOARD_TIDY_SCRIPT, BOARD_TIDY_FLOW),
        "remind-at" => (REMIND_AT_SCRIPT, REMIND_AT_FLOW),
        _ => panic!("unknown published flow fixture {flow_name}"),
    };
    let script = script.to_owned();
    let mut flow: Value = serde_json::from_str(manifest_text).unwrap();
    let name = format!("@cortexkit/flow-{flow_name}");
    let version = flow["version"].as_u64().unwrap();
    flow["id"] = json!(wire::map_name(&name).unwrap());
    let manifest = release_json(flow.clone());
    assert_eq!(
        manifest, manifest_text,
        "checked-in {name} flow.json must match its canonical bytes"
    );
    let summary = flow["explanation"]
        .as_str()
        .unwrap()
        .split_inclusive(". ")
        .next()
        .unwrap()
        .trim();
    let semver = format!("{version}.0.0");
    let envelope = release_json(json!({
        "schema":"ck-package/v1",
        "name":name,
        "version":semver,
        "kind":"flow",
        "summary":summary,
        "license":"MIT",
        "source":format!("https://github.com/cortexkit/basal/tree/{revision}/templates/{flow_name}"),
        "requires":{"capabilities":[],"packages":{}},
        "files":[
            {"path":"flow.js","sha256":wire::sha256(&script),"bytes":script.len()},
            {"path":"flow.json","sha256":wire::sha256(&manifest),"bytes":manifest.len()}
        ],
        "body":{"manifest":"flow.json","script":"flow.js"}
    }));
    assert_eq!(
        wire::sha256(&envelope),
        envelope_sha256,
        "published {name} envelope"
    );
    let archive = ustar(&[
        ("ck.json", &envelope),
        ("flow.json", &manifest),
        ("flow.js", &script),
    ]);
    let mut package = fixture.add_archive(&name, &semver, &envelope, archive);
    package["status"] = json!("added");
    package
}

fn keeper_fixture() -> Fixture {
    let fixture = with_install_catalog(Fixture::new(), magic_context_catalog());
    fixture.catalog.mock.set_flow_capable("magic-context", true);
    fixture.catalog.mock.set_op(
        "magic-context",
        "events_get",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    fixture.catalog.mock.set_event(
        "magic-context",
        "memory_keeper_list",
        1,
        EventDecl {
            headers: ["agent", "event_key", "project_id"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            origin: EventOrigin::External,
            body: EventBody::Resolved {
                resolve_op: "events_get".into(),
            },
        },
    );
    fixture
}

#[test]
fn catalog_flow_view_keeper_v2_full_object_and_real_handler_samples() {
    let fixture = keeper_fixture();
    let v1 = fixture.version(KEEPER, "1.0.0", keeper_v1(), KEEPER_RECORDED_SCRIPT);
    let initial = check(&fixture, std::slice::from_ref(&v1));
    assert_eq!(initial["ok"], true, "{initial}");
    assert_eq!(initial["flows"][0]["name"], KEEPER);
    assert_eq!(initial["flows"][0]["version"], "1.0.0");
    assert_eq!(
        initial["flows"][0]["flow"]["purpose"],
        keeper_v1()["purpose"]
    );
    assert_eq!(
        initial["flows"][0]["flow"]["can_read"],
        json!(["Magic Context: Read an event body."])
    );
    assert_eq!(
        initial["flows"][0]["flow"]["can_change"],
        json!(["Nothing"])
    );
    flow_vector_for(KEEPER_VECTOR_DIRECTORY, "keeper-v1-initial.json", &initial);

    fixture.generation(1, vec![v1]);
    fixture.apply().unwrap();
    let v2 = keeper_package(
        &fixture,
        "2.0.0",
        KEEPER_V2_MANIFEST,
        KEEPER_RECORDED_SCRIPT,
    );
    let changed = check(&fixture, std::slice::from_ref(&v2));
    assert_eq!(changed["ok"], true, "{changed}");
    let expected = json!({
        "title":"Magic Context memory keeper list",
        "purpose":"Wakes an Alfonso when its project's daily memory review is ready.",
        "explanation":"Suggested changes, changes the Alfonso can undo, and memories that still need a decision. A new copy replaces any undelivered list for the same project and day.",
        "runs":"When the daily list of memory suggestions is ready",
        "can_read":["Magic Context: Read an event body."],
        "can_change":["Nothing"],
        "extra":[{"label":"Notifies","value":"Wakes this Fonso"}],
        "warnings":[],
        "source":{"language":"javascript","text":KEEPER_RECORDED_SCRIPT}
    });
    assert_eq!(changed["flows"][0]["flow"], expected);
    assert_eq!(changed["flows"][0]["name"], KEEPER);
    assert_eq!(changed["flows"][0]["version"], "2.0.0");
    assert_eq!(changed["flows"].as_array().unwrap().len(), 1);
    assert!(changed["card_facts"][KEEPER]["update"].is_object());
    assert_eq!(changed["card_facts"][KEEPER]["asks"], false);
    println!(
        "keeper v2 code hash: {}",
        changed["card_facts"][KEEPER]["code_hash"].as_str().unwrap()
    );
    flow_vector_for(KEEPER_VECTOR_DIRECTORY, "keeper-v2-changed.json", &changed);
}

#[test]
fn catalog_flow_view_keeper_current_package() {
    let fixture = keeper_fixture();
    let v2 = keeper_package(
        &fixture,
        "2.0.0",
        KEEPER_V2_MANIFEST,
        KEEPER_RECORDED_SCRIPT,
    );
    fixture.generation(1, vec![v2]);
    fixture.apply().unwrap();
    let current = keeper_package(&fixture, "4.0.0", KEEPER_MANIFEST, KEEPER_SCRIPT);
    let reply = check(&fixture, std::slice::from_ref(&current));
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["flows"][0]["name"], KEEPER);
    assert_eq!(reply["flows"][0]["version"], "4.0.0");
    assert_eq!(
        reply["flows"][0]["flow"],
        json!({
            "title":"Magic Context memory keeper list",
            "purpose":"Wakes a Fonso when the daily check of its project's memory is ready to be read. It runs by itself.",
            "explanation":"Suggested changes, changes the Fonso can undo, and memories that still need a decision. A new copy replaces any undelivered list for the same project and day.",
            "runs":"When the daily list of memory suggestions is ready",
            "can_read":["Magic Context: Read an event body."],
            "can_change":["Nothing"],
            "extra":[{"label":"Notifies","value":"Wakes this Fonso"}],
            "warnings":[],
            "source":{"language":"javascript","text":KEEPER_SCRIPT}
        })
    );
    let manifest: serde_json::Value = serde_json::from_str(KEEPER_MANIFEST).unwrap();
    let changes = manifest["changes"].as_str().unwrap();
    let card = reply["card_section"].as_str().unwrap();
    assert!(card.contains(changes), "{card}");
}

#[test]
fn catalog_flow_view_extra_access_and_template_real_handler_samples() {
    let fixture = with_install_catalog(
        Fixture::with_catalog_secrets(),
        vec![json!({
            "module_id":"mock", "display_name":"Mock Service",
            "roles":[{"role":"management_surface","operations":[{
                "name":"get", "kind":"query", "description":"Read model input."
            }]}]
        })],
    );
    model_op(&fixture, OpKind::Query);
    let mut extra = manifest(1);
    extra["title"] = json!("Synthetic extra access");
    extra["ops"] = json!([{"module":"mock","op":"get"}]);
    extra["net"] = json!({"fetch":[
        {"host":"api.github.com","methods":["GET"]},
        {"host":"example.com","methods":["GET","POST"]}
    ]});
    extra["secrets"] = json!([{
        "provider":"github",
        "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
        "methods":["GET"]
    }]);
    extra["model_cost_usd"] = json!({"per_run":0.50,"usd":1.0,"window":"1h"});
    extra["board"] = json!([{"agent":"$self","title":"Reviews"}]);
    extra["sinks"] = json!([{"agent":"$self","digest_max":"silent"}]);
    let package = fixture.version(NAME, "1.0.0", extra, "return 'extra';");
    let mut reply = check(&fixture, std::slice::from_ref(&package));
    assert_eq!(reply["ok"], true, "{reply}");
    let flow = &reply["flows"][0]["flow"];
    assert_eq!(
        flow["can_read"],
        json!([
            "Mock Service: Read model input.",
            "api.github.com (GET)",
            "example.com (GET)"
        ])
    );
    assert_eq!(
        flow["can_change"],
        json!([
            "Board writes: This Fonso, lane Reviews",
            "Web requests to example.com (POST)"
        ])
    );
    assert_eq!(
        flow["extra"],
        json!([
            {"label":"Notifies","value":"This Fonso, without waking it"},
            {"label":"Uses secrets","value":"github provider for api.github.com"},
            {"label":"Model spend","value":"up to $0.50 per run"}
        ])
    );
    assert_eq!(
        reply.as_object_mut().unwrap().remove("needs"),
        Some(json!([{"provider":"github","package":"@example/flow-watch","version":"1.0.0"}]))
    );
    flow_vector_for(LATEST_VECTOR_DIRECTORY, "extra-access.json", &reply);

    let fixture = Fixture::new();
    let mut template = manifest(1);
    template["title"] = json!("Synthetic parameterized web watch");
    template["params"] = json!({"endpoint":{
        "type":"url", "hosts":["one.example","two.example"], "title":"Service URL"
    }});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"7d"});
    template["net"] = json!({"fetch":[{"host":"$params.endpoint"}]});
    template["board"] = json!([{"agent":"$self","title":"Watches"}]);
    let package = fixture.version(SECOND, "1.0.0", template, "return 'template';");
    let reply = check(&fixture, std::slice::from_ref(&package));
    assert_eq!(reply["ok"], true, "{reply}");
    let flow = &reply["flows"][0]["flow"];
    assert_eq!(flow["runs"], "Every minute");
    assert_eq!(
        flow["can_read"],
        json!(["the endpoint it is set up with (GET, HEAD)"])
    );
    assert_eq!(
        flow["can_change"],
        json!(["Board writes: This Fonso, lane Watches"])
    );
    assert_eq!(
        flow["extra"],
        json!([{
            "label":"Settings",
            "value":"Service URL: A URL on one.example or two.example"
        }])
    );
    assert_eq!(
        flow["warnings"],
        json!(["The web host is limited by the Service URL setting."])
    );
    flow_vector_for(SETTINGS_VECTOR_DIRECTORY, "template-parameter.json", &reply);
}

#[test]
fn catalog_flow_view_two_flow_and_oversize_real_handler_samples() {
    let fixture = Fixture::new();
    let mut first = manifest(1);
    first["title"] = json!("Persona main");
    let first = fixture.version("@example/persona-main", "1.0.0", first, "return 'main';");
    let mut second = manifest(4);
    second["title"] = json!("Persona say");
    let second = fixture.version("@example/persona-say", "2.0.0", second, "return 'say';");
    let reply = check(&fixture, &[first, second]);
    assert_eq!(reply["ok"], true, "{reply}");
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len(), 2);
    assert_eq!(flows[0]["name"], "@example/persona-main");
    assert_eq!(flows[0]["version"], "1.0.0");
    assert_eq!(flows[0]["flow"]["title"], "Persona main");
    assert_eq!(flows[1]["name"], "@example/persona-say");
    assert_eq!(flows[1]["version"], "2.0.0");
    assert_eq!(flows[1]["flow"]["title"], "Persona say");
    flow_vector_for(LATEST_VECTOR_DIRECTORY, "two-flows.json", &reply);

    let script = format!("/*{}*/\nreturn 1;", "synthetic-".repeat(2_000));
    assert!(script.len() > 16 * 1024);
    let package = fixture.version(NAME, "1.0.0", manifest(1), &script);
    let reply = check(&fixture, std::slice::from_ref(&package));
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["flows"], json!([]));
    assert!(reply["card_facts"][NAME]["code_hash"].is_string());
    assert!(reply["card_section"].as_str().unwrap().contains(&script));
    flow_vector_for(LATEST_VECTOR_DIRECTORY, "oversize-omitted.json", &reply);
}

#[test]
fn catalog_flow_view_persona_cto_published_packages() {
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
    let board_tidy = published_flow_package(
        &fixture,
        "board-tidy",
        "bbb781dfef5cdab68d8b842711d4c03ed1b56c4a",
        "d55666020c83d615325a4f5a35e6cf65b522c6d76c7500ef9dad78e6e6fe2026",
    );
    let remind_at = published_flow_package(
        &fixture,
        "remind-at",
        "597054d26aa5f7878afb887f8e5858ee668c6a41",
        "2620b0513e2e8c26e11f107b5e1500333586e7a33138f9b858fad98b2037beba",
    );
    let request = json!({
        "method":"catalog_consumer.check",
        "params":check_params(&[board_tidy, remind_at])
    });
    let reply = fixture
        .module
        .handle(
            &caller(),
            "catalog_consumer.check",
            request["params"].clone(),
        )
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len(), 1, "{reply}");
    assert_eq!(flows[0]["name"], REMIND_AT);
    assert_eq!(flows[0]["version"], "6.0.0");
    assert_eq!(
        reply["card_facts"][BOARD_TIDY]["version"], 5,
        "board-tidy is still reviewed when its flow view is omitted"
    );
    assert!(
        reply["card_section"]
            .as_str()
            .unwrap()
            .contains("Install “Tidy this agent's board”?"),
        "board-tidy retains its text install review"
    );
    flow_vector("persona-cto-check.request.json", &request);
    flow_vector_for(
        LATEST_VECTOR_DIRECTORY,
        "persona-cto-check.reply.json",
        &json!({"result":reply}),
    );
}

fn present(mut package: Value) -> Value {
    package["status"] = json!("present");
    package
}

#[test]
fn catalog_flow_view_present_persona_flows_are_display_only() {
    let fixture = Fixture::new();
    let mut main = manifest(1);
    main["title"] = json!("Parent persona main");
    let main = fixture.version("@example/persona-main", "1.0.0", main, "return 'main';");
    let mut say = manifest(4);
    say["title"] = json!("Parent persona say");
    let say = fixture.version("@example/persona-say", "2.0.0", say, "return 'say';");
    let parent_views = check(&fixture, &[main.clone(), say.clone()]);
    assert_eq!(parent_views["ok"], true, "{parent_views}");
    fixture.generation(1, vec![main.clone(), say.clone()]);
    fixture.apply().unwrap();
    let progress = fixture.module.rt.catalog_progress().unwrap();
    let installed = fixture.installed();

    let mut added = manifest(1);
    added["title"] = json!("Child persona notes");
    let mut added = fixture.version("@example/persona-notes", "1.0.0", added, "return 'notes';");
    let added_only = check(&fixture, std::slice::from_ref(&added));
    assert_eq!(added_only["ok"], true, "{added_only}");
    added["status"] = json!("added");
    assert_eq!(check(&fixture, std::slice::from_ref(&added)), added_only);
    let child =
        json!({"kind":"persona", "name":"@example/child", "version":"1.0.0", "status":"added"});
    let parent = present(json!({"kind":"persona", "name":"@example/parent", "version":"1.0.0"}));
    let main = present(main);
    let say = present(say);
    let mixed = check(
        &fixture,
        &[child, parent.clone(), main.clone(), added, say.clone()],
    );
    assert_eq!(mixed["ok"], true, "{mixed}");
    assert_eq!(mixed["card_section"], added_only["card_section"]);
    assert_eq!(mixed["card_facts"], added_only["card_facts"]);
    assert_eq!(
        mixed["flows"],
        json!([
            parent_views["flows"][0],
            added_only["flows"][0],
            parent_views["flows"][1]
        ])
    );
    assert_eq!(mixed.as_object().unwrap().len(), 4, "{mixed}");
    flow_vector_for(LATEST_VECTOR_DIRECTORY, "persona-mixed.json", &mixed);

    let all_present = check(&fixture, &[parent, main, say]);
    assert_eq!(
        all_present,
        json!({"ok":true, "card_section":"", "card_facts":{}, "flows":parent_views["flows"]})
    );
    flow_vector_for(PRESENT_VECTOR_DIRECTORY, "all-present.json", &all_present);

    assert_eq!(fixture.installed(), installed);
    assert_eq!(fixture.module.rt.catalog_progress().unwrap(), progress);
    let counts: (u32, u32) = fixture
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT (SELECT count(*) FROM catalog_installs),
                        (SELECT count(*) FROM catalog_copy_cards)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(
        counts,
        (2, 0),
        "check must not record a version or reserve a card"
    );
}

fn assert_present_refusal(reply: &Value, package: &str) {
    assert_eq!(reply["ok"], false, "{reply}");
    let refusals = reply["refusals"].as_array().unwrap();
    assert_eq!(refusals.len(), 1, "{reply}");
    assert_eq!(refusals[0]["package"], package);
    assert_eq!(refusals[0]["field"], "status");
    assert!(reply.get("flows").is_none(), "{reply}");
    assert!(reply.get("card_section").is_none(), "{reply}");
    assert!(reply.get("card_facts").is_none(), "{reply}");
}

#[test]
fn catalog_flow_view_present_requires_exact_installed_version() {
    let fixture = Fixture::new();
    let v1 = fixture.version(NAME, "1.0.0", manifest(1), "return 1;");
    fixture.generation(1, vec![v1.clone()]);
    fixture.apply().unwrap();

    let changed = fixture.version(NAME, "1.0.0", manifest(1), "return 'changed';");
    let added = fixture.version(SECOND, "1.0.0", manifest(1), "return 'added';");
    let reply = check(&fixture, &[added, present(changed)]);
    assert_present_refusal(&reply, NAME);
    flow_vector_for(
        PRESENT_VECTOR_DIRECTORY,
        "present-bytes-refused.json",
        &reply,
    );

    let mut changed_manifest = manifest(1);
    changed_manifest["purpose"] = json!("Different purpose");
    for (name, entry) in [
        (
            NAME,
            fixture.version(NAME, "1.0.0", changed_manifest, "return 1;"),
        ),
        (
            NAME,
            fixture.version(NAME, "1.0.1", manifest(1), "return 1;"),
        ),
        (
            NAME,
            fixture.version(NAME, "1.0.0", manifest(2), "return 1;"),
        ),
        (
            SECOND,
            fixture.version(SECOND, "1.0.0", manifest(1), "return 1;"),
        ),
    ] {
        assert_present_refusal(&check(&fixture, &[present(entry)]), name);
    }

    fixture.generation(2, vec![]);
    fixture.activate();
    fixture.apply().unwrap();
    assert!(fixture.installed().is_empty());
    assert_present_refusal(&check(&fixture, &[present(v1)]), NAME);
}

#[test]
fn catalog_flow_view_present_still_validates_archive_manifest_and_intake() {
    let fixture = Fixture::new();
    let valid = fixture.version(NAME, "1.0.0", manifest(1), "return 1;");
    fixture.generation(1, vec![valid.clone()]);
    fixture.apply().unwrap();

    let bad_archive = fixture.add_archive(NAME, "1.0.0", "{}", vec![b'x'; 1024]);
    let mut bad_digest = valid;
    bad_digest["manifest_sha256"] = json!(wire::sha256(b"not ck.json"));
    let mut bad_manifest = manifest(1);
    bad_manifest["title"] = json!(false);
    let bad_intake = fixture.version(NAME, "1.0.0", bad_manifest, "return 1;");
    for (field, entry) in [
        ("archive", bad_archive),
        ("manifest_sha256", bad_digest),
        ("manifest", bad_intake),
    ] {
        let added = check(&fixture, std::slice::from_ref(&entry));
        let shown = check(&fixture, &[present(entry)]);
        assert_eq!(shown, added);
        assert_eq!(shown["ok"], false, "{shown}");
        assert_eq!(shown["refusals"][0]["package"], NAME);
        assert_eq!(shown["refusals"][0]["field"], field);
    }
}

#[test]
fn catalog_flow_view_checks_status_values_only_in_check() {
    let fixture = Fixture::new();
    let flow = fixture.version(NAME, "1.0.0", manifest(1), "return 1;");
    for status in [
        json!("other"),
        Value::Null,
        json!(false),
        json!(1),
        json!([]),
        json!({}),
    ] {
        for mut entry in [flow.clone(), plugin()] {
            entry["status"] = status.clone();
            let error = fixture
                .module
                .handle(&caller(), "catalog_consumer.check", check_params(&[entry]))
                .unwrap_err();
            assert_eq!(error.code, "invalid_params");
            assert!(error.message.contains("status"), "{error:?}");
            assert_eq!(error.detail, None);
        }
    }

    let flow = present(flow);
    let mut other = fixture.version(SECOND, "1.0.0", manifest(1), "return 2;");
    other["status"] = json!("other");
    let packages = vec![flow, other];
    assert_eq!(
        fixture
            .module
            .handle(
                &caller(),
                "catalog_consumer.prefetch",
                check_params(&packages)
            )
            .unwrap(),
        json!({"ready":true})
    );
    assert!(fixture.installed().is_empty());
    fixture.generation(1, packages);
    fixture.apply().unwrap();
    assert_eq!(fixture.installed().len(), 2);
}

#[test]
fn catalog_flow_view_compact_v2_binds_sources_without_script_text() {
    let fixture = Fixture::new();
    let script = "return 'compact-v2-source-marker';";
    let package = fixture.version(NAME, "1.0.0", manifest(1), script);
    let reply = check_compact_v2(&fixture, std::slice::from_ref(&package));
    assert!(!reply.to_string().contains(script), "{reply}");
    assert!(
        !reply["card_section"]
            .as_str()
            .unwrap()
            .contains("Source (JavaScript)")
    );
    assert_eq!(reply["flows"][0]["status"], "added");
    for field in ["can_read", "can_change", "extra", "warnings"] {
        assert_eq!(reply["flows"][0]["flow"][field], json!([]), "{field}");
    }
    assert_eq!(
        reply["flows"][0]["flow"]["source"],
        json!({
            "language":"javascript",
            "member":"src/main.js",
            "sha256":wire::sha256(script),
            "bytes":script.len()
        })
    );
}

#[test]
fn catalog_flow_view_present_uses_the_same_16_kib_limit() {
    let fixture = Fixture::new();
    let script = |len| format!("/*{}*/\nreturn 1;", "x".repeat(len));
    let entry = |name, len| fixture.version(name, "1.0.0", manifest(1), &script(len));
    let short = check(&fixture, &[entry(NAME, 0)]);
    let size = basal_core::codemode::canonical::to_canonical_json(&short["flows"][0]["flow"]).len();
    let at_limit = entry(NAME, 16 * 1024 - size);
    let over_limit = entry(SECOND, 16 * 1024 - size + 1);
    let added = check(&fixture, &[at_limit.clone(), over_limit.clone()]);
    assert_eq!(added["flows"].as_array().unwrap().len(), 1);
    assert_eq!(added["flows"][0]["name"], NAME);
    assert_eq!(
        basal_core::codemode::canonical::to_canonical_json(&added["flows"][0]["flow"]).len(),
        16 * 1024
    );
    fixture.generation(1, vec![at_limit.clone(), over_limit.clone()]);
    fixture.apply().unwrap();

    let shown = check(&fixture, &[present(at_limit), present(over_limit)]);
    assert_eq!(
        shown,
        json!({"ok":true, "card_section":"", "card_facts":{}, "flows":added["flows"]})
    );
}

/// The text section of a check reply. The typed view is additive and must not
/// perturb the bytes that existing install reviews already consume.
pub(super) const EXISTING_CARD_SECTION: &str = concat!(
    "Automation update\n",
    "Update “Catalog fixture” to version 2?\n",
    "Package: example--flow-watch\n",
    "Version: 2\n",
    "Before you update: This update clears what copies of the old version have stored.\n",
    "Runs as: nothing runs until you turn it on for a Fonso\n",
    "What it does: An automation for checking the install target. It does not run when installed.\n",
    "Updates version 1, installed on your computers\n",
    "Reaches the web: + example.com (GET, HEAD)\n",
    "Script: + New version. The source view shows it.\n",
    "Source (JavaScript)\n",
    "```javascript\n",
    "return 2;\n",
    "```\n\n",
    "New automation\n",
    "Install “Catalog fixture”?\n",
    "Package: example--flow-note\n",
    "Version: 3\n",
    "Runs as: nothing runs until you turn it on for a Fonso\n",
    "What it does: An automation for checking the install target. It does not run when installed.\n",
    "Runs: Every minute\n",
    "Can read: Nothing\n",
    "Can change: Nothing\n",
    "Notifies: Nothing\n",
    "Source (JavaScript)\n",
    "```javascript\n",
    "return 'dependency';\n",
    "```"
);
