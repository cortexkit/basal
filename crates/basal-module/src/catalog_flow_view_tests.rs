use super::*;

use basal_host::consent::{Consent, ConsentError, DecisionSink};
use basal_host::{EventBody, EventOrigin};

const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";
const KEEPER_SCRIPT: &str = include_str!("../../../packages/flow-memory-keeper-list/flow.js");
const KEEPER_MANIFEST: &str =
    include_str!("../../../packages/flow-memory-keeper-list/manifest.json");
const FLOW_VIEW_VECTOR_DIRECTORY: &str = "catalog-flow-view-v1";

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

fn flow_vector(name: &str, reply: &Value) {
    let text = format!("{}\n", serde_json::to_string_pretty(reply).unwrap());
    if let Some(directory) = std::env::var_os("BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS") {
        let directory = PathBuf::from(directory);
        let directory = if directory.is_absolute() {
            directory
        } else {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(directory)
        };
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(name), text).unwrap();
    } else {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(FLOW_VIEW_VECTOR_DIRECTORY);
        assert_eq!(
            std::fs::read_to_string(directory.join(name)).unwrap(),
            text,
            "{FLOW_VIEW_VECTOR_DIRECTORY}/{name}"
        );
        vector_checksum(FLOW_VIEW_VECTOR_DIRECTORY, name);
    }
}

fn magic_context_catalog() -> Vec<Value> {
    vec![json!({
        "module_id":"magic-context",
        "display_name":"Magic Context",
        "events":[{
            "name":"memory_keeper_list", "version":1,
            "description":"a daily memory review"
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

fn keeper_v2_package(fixture: &Fixture) -> Value {
    let ck = json!({"schema":"ck-package/v1","kind":"flow","name":KEEPER,"version":"2.0.0",
        "files":[],"body":{"manifest":"src/definition.json","script":"src/main.js"}})
    .to_string();
    let archive = ustar(&[
        ("ck.json", &ck),
        ("src/definition.json", KEEPER_MANIFEST),
        ("src/main.js", KEEPER_SCRIPT),
    ]);
    fixture.add_archive(KEEPER, "2.0.0", &ck, archive)
}

#[test]
fn catalog_flow_view_keeper_v2_full_object_and_real_handler_samples() {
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

    let v1 = fixture.version(KEEPER, "1.0.0", keeper_v1(), KEEPER_SCRIPT);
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
    flow_vector("keeper-v1-initial.json", &initial);

    fixture.generation(1, vec![v1]);
    fixture.apply().unwrap();
    let v2 = keeper_v2_package(&fixture);
    let changed = check(&fixture, std::slice::from_ref(&v2));
    assert_eq!(changed["ok"], true, "{changed}");
    let expected = json!({
        "title":"Magic Context memory keeper list",
        "purpose":"Wakes an Alfonso when its project's daily memory review is ready.",
        "explanation":"Suggested changes, changes the Alfonso can undo, and memories that still need a decision. A new copy replaces any undelivered list for the same project and day.",
        "runs":"When Magic Context sends a daily memory review",
        "can_read":["Magic Context: Read an event body."],
        "can_change":["Nothing"],
        "extra":[{"label":"Notifies","value":"Wakes this Alfonso"}],
        "warnings":[],
        "source":{"language":"javascript","text":KEEPER_SCRIPT}
    });
    assert_eq!(changed["flows"][0]["flow"], expected);
    assert_eq!(changed["flows"][0]["name"], KEEPER);
    assert_eq!(changed["flows"][0]["version"], "2.0.0");
    assert_eq!(changed["flows"].as_array().unwrap().len(), 1);
    assert!(changed["card_facts"][KEEPER]["update"].is_object());
    println!(
        "keeper v2 code hash: {}",
        changed["card_facts"][KEEPER]["code_hash"].as_str().unwrap()
    );
    flow_vector("keeper-v2-changed.json", &changed);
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
    let reply = check(&fixture, std::slice::from_ref(&package));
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
            "Board writes: This agent, lane Reviews",
            "Web requests to example.com (POST)"
        ])
    );
    assert_eq!(
        flow["extra"],
        json!([
            {"label":"Notifies","value":"This Alfonso, without waking it"},
            {"label":"Uses secrets","value":"github provider for api.github.com"},
            {"label":"Model spend","value":"up to $0.50 per run"}
        ])
    );
    flow_vector("extra-access.json", &reply);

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
        json!(["Board writes: This agent, lane Watches"])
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
    flow_vector("template-parameter.json", &reply);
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
    flow_vector("two-flows.json", &reply);

    let script = format!("/*{}*/\nreturn 1;", "synthetic-".repeat(2_000));
    assert!(script.len() > 16 * 1024);
    let package = fixture.version(NAME, "1.0.0", manifest(1), &script);
    let reply = check(&fixture, std::slice::from_ref(&package));
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["flows"], json!([]));
    assert!(reply["card_facts"][NAME]["code_hash"].is_string());
    assert!(reply["card_section"].as_str().unwrap().contains(&script));
    flow_vector("oversize-omitted.json", &reply);
}

/// The pre-flow-view capture's text section. The typed view is additive and
/// must not perturb the bytes that existing install reviews already consume.
pub(super) const EXISTING_CARD_SECTION: &str = concat!(
    "Flow update\n",
    "Update “Catalog fixture” to version 2?\n",
    "Package: example--flow-watch\n",
    "Version: 2\n",
    "Upgrade warning: Upgrading clears stored values for every instance whose epoch differs.\n",
    "Runs as: nothing runs until you turn it on for an Alfonso\n",
    "What it does: An automation for checking the install target. It does not run when installed.\n",
    "Updates version 1, installed on your computers\n",
    "Reaches the web: + example.com (GET, HEAD)\n",
    "Script: + New version. The source view shows it.\n",
    "Source (JavaScript)\n",
    "```javascript\n",
    "return 2;\n",
    "```\n\n",
    "New flow\n",
    "Install “Catalog fixture”?\n",
    "Package: example--flow-note\n",
    "Version: 3\n",
    "Runs as: nothing runs until you turn it on for an Alfonso\n",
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
