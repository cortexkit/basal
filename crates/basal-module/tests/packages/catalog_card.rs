#[path = "catalog_provider_secrets.rs"]
mod provider_secrets;
#[path = "catalog_card_vectors.rs"]
mod vectors;

use super::{OWNER, manifest};
use crate::common::{Fixture, Options, fixture};
use basal_core::ids::{code_hash, hex};
use basal_host::consent::{Consent, DecisionSink};
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{ConsentError, InstallCard, MockCatalog};
use basal_module::{caller::Caller, module::Hosts};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const SCRIPT: &str = "/*\n```\n*/\nreturn 1;\n";
const CARD: &str = "catalog-install-card";
const OTHER: &str = "agent_d1e7002e2c9b9f43";
#[derive(Default)]
struct EntorhinalStatusStandIn(
    Mutex<Option<Value>>,
    Mutex<Vec<Value>>,
    Mutex<std::collections::VecDeque<Result<Value, WireError>>>,
    AtomicUsize,
);

impl Transport for EntorhinalStatusStandIn {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        if (module, op) == ("claustrum", "secret.request_flow_approval") {
            self.1.lock().unwrap().push(params);
            return self
                .2
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected vault call");
        }
        self.3.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            (module, op, params),
            ("entorhinal", "catalog.card_status", json!({"card_id":CARD}))
        );
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| WireError::NeverSent("stand-in disconnected".into()))
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("a management status read cannot use a tool route");
    }
}

#[derive(Default)]
struct BasalCards(Mutex<Vec<Value>>);

impl Consent for BasalCards {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        Ok((
            "cingulate".into(),
            vec![json!({"module_id":"cingulate","capabilities":{"provides":[
            "consent/v1", basal_core::card_render::CARD_EXPLANATIONS, basal_core::card_render::CARD_TEXT
            ]}})],
        ))
    }

    fn file_install(&self, _: &str, request: &Value, _: &InstallCard) -> Result<String, WireError> {
        let mut cards = self.0.lock().unwrap();
        cards.push(request.clone());
        Ok(format!("basal-card-{}", cards.len()))
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

fn setup(tag: &str) -> (Fixture, Arc<EntorhinalStatusStandIn>, Arc<BasalCards>) {
    let status = Arc::new(EntorhinalStatusStandIn::default());
    let cards = Arc::new(BasalCards::default());
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(OWNER, "Owner");
    catalog.add_named_agent(OTHER, "Other");
    let f = fixture(
        tag,
        Options {
            hosts: Some(catalog_hosts(status.clone(), cards.clone(), catalog)),
            ..Options::default()
        },
    );
    (f, status, cards)
}

fn catalog_hosts(
    status: Arc<EntorhinalStatusStandIn>,
    cards: Arc<BasalCards>,
    catalog: MockCatalog,
) -> Hosts {
    Hosts {
        transport: status,
        host: Arc::new(MockHost::new()),
        consent: cards,
        catalog: Arc::new(catalog),
        hooks: Arc::new(basal_core::NoHooks),
    }
}

fn request(m: &Value, agent: Option<&str>, source: bool) -> Value {
    let mut args = json!({"script":SCRIPT,"manifest":m.to_string()});
    if source {
        args["catalog_card"] = json!({"card_id":CARD});
    }
    if let Some(agent) = agent {
        args["agent_id"] = json!(agent);
    }
    args
}

fn facts(m: &Value, agent: Option<&str>) -> Value {
    let mut facts = json!({"basal_id":m["id"],"version":m["version"],"code_hash":hex(&code_hash(SCRIPT, &m.to_string())),"audience":m["audience"]});
    if let Some(agent) = agent {
        facts["agent_id"] = json!(agent);
    }
    facts
}

fn preview_input(m: &Value, agent: Option<&str>) -> Value {
    let mut input = request(m, agent, false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    input
}

fn answer(state: &str, proof: Value) -> Value {
    json!({"state":state,"subject":{"name":"@example/flow","version":"1.0.0"},"answered_at_ms":1,"facts":{"prefrontal":proof}})
}

fn pinned_reply(name: &str) -> Value {
    let vectors: Value =
        serde_json::from_str(include_str!("../vectors/ck-catalog-v1/card-proof.json")).unwrap();
    vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap()["reply"]
        .clone()
}

fn register(f: &Fixture, m: &Value, agent: Option<&str>, source: bool) -> Value {
    f.module
        .handle(&Caller::Core, "package.register", request(m, agent, source))
        .unwrap()
}

#[test]
fn catalog_registration_moved_refuses_legacy_members_without_store_or_peer_calls() {
    let (f, status, cards) = setup("catalog-registration-moved");
    let m = manifest(1);
    let catalog = json!({
        "install_id":"dark-wake-v1", "name":"@example/dark-wake", "version":"1.0.0"
    });
    let mut bare = request(&m, None, false);
    bare["catalog"] = catalog.clone();
    let approved = request(&m, Some(OWNER), true);
    let mut both = approved.clone();
    both["catalog"] = catalog;
    let mut null_catalog = request(&m, None, false);
    null_catalog["catalog"] = Value::Null;
    let mut null_card = request(&m, None, false);
    null_card["catalog_card"] = Value::Null;
    let capture = |args| vectors::exchange(&f, "package.register", args);
    let recorded = capture(bare);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OWNER))));
    for args in [approved.clone(), both, null_catalog, null_card] {
        assert_eq!(capture(args)["reply"], recorded["reply"]);
    }
    *status.0.lock().unwrap() = None;
    assert_eq!(capture(approved)["reply"], recorded["reply"]);
    assert_eq!(
        recorded["reply"]["error"]["code"],
        "catalog_registration_moved"
    );
    assert_eq!(status.3.load(Ordering::Relaxed), 0);
    assert!(cards.0.lock().unwrap().is_empty());
    f.module
        .rt
        .store()
        .read(|c| {
            let writes: i64 = c.query_row(
            "SELECT (SELECT count(*) FROM package_versions) + (SELECT count(*) FROM package_owners)
               + (SELECT count(*) FROM package_approvals) + (SELECT count(*) FROM package_cards)
               + (SELECT count(*) FROM catalog_installs) + (SELECT count(*) FROM flows)",
            [], |r| r.get(0),
        )?;
            assert_eq!(writes, 0);
            Ok(())
        })
        .unwrap();

    let sample = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-flows-v1/register-catalog-registration-moved.json");
    let serialized = serde_json::to_string_pretty(&recorded).unwrap() + "\n";
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::create_dir_all(sample.parent().unwrap()).unwrap();
        std::fs::write(&sample, &serialized).unwrap();
    }
    assert_eq!(std::fs::read_to_string(sample).unwrap(), serialized);
}

#[test]
fn package_registration_refuses_retired_manifest_fields_as_unknown() {
    let (f, _, cards) = setup("package-unknown-manifest-fields");
    for field in ["abilities", "destinations"] {
        let mut manifest = manifest(1);
        manifest[field] = json!([]);
        let err = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                request(&manifest, None, false),
            )
            .unwrap_err();
        assert_eq!(err.code, "install_refused");
        assert!(
            err.message.contains(&format!("unknown field `{field}`")),
            "{err:?}"
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn catalog_provider_secret_requires_connect_inputs() {
    let (f, _, _) = setup("catalog-provider-connect");
    let mut m = manifest(1);
    m["secrets"] = json!([{
        "provider":"github",
        "target":{"scheme":"https","host":"api.github.com","path":"/repos"},
        "methods":["GET"]
    }]);
    let error = f
        .module
        .handle(
            &Caller::Core,
            "flow.card_preview",
            preview_input(&m, Some(OWNER)),
        )
        .unwrap_err();
    assert_eq!(error.code, "connect_ref_required");
}

#[test]
fn catalog_preview_words_self_audience_without_showing_the_code_hash() {
    let (f, _, _) = setup("catalog-preview-self-audience");
    let mut m = crate::common::events_manifest("dark-wake");
    m["audience"] = json!({"kind":"agent","id":"$self"});
    m["sinks"][0]["agent"] = json!("$audience");
    for (agent, audience) in [
        (Some(OWNER), "Audience: Owner"),
        (
            Some("agent_0000000000000000"),
            "Audience: the Alfonso it's installed for",
        ),
        (None, "Audience: the Alfonso it's installed for"),
    ] {
        let input = preview_input(&m, agent);
        for input in [input.clone(), json!({"flows":[input]})] {
            let reply = f
                .module
                .handle(&Caller::Core, "flow.card_preview", input)
                .unwrap();
            let section = reply["card_section"].as_str().unwrap();
            assert!(section.lines().any(|line| line == audience), "{section}");
            assert!(!section.contains("$self"), "{section}");
            assert!(!section.contains("Code hash"), "{section}");
        }
    }
}

#[test]
fn catalog_preview_uses_the_basal_presentation_without_registering() {
    let (f, _, cards) = setup("catalog-preview");
    let m = manifest(1);
    let input = preview_input(&m, Some(OWNER));
    let preview = f
        .module
        .handle(&Caller::Core, "flow.card_preview", input.clone())
        .unwrap();
    assert_eq!(preview["card_facts"], facts(&m, Some(OWNER)));
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
    assert!(cards.0.lock().unwrap().is_empty());
    assert!(
        f.module
            .handle(&Caller::Operator, "flow.card_preview", input.clone())
            .is_err()
    );
    assert!(
        f.module
            .handle(&crate::common::agent(OWNER), "flow.card_preview", input)
            .is_err()
    );

    assert_eq!(register(&f, &m, None, false)["outcome"], "card_raised");
    let captured = cards.0.lock().unwrap();
    let card = &captured[0];
    let mut lines = vec![
        card["title"].as_str().unwrap().to_owned(),
        card["prompt"].as_str().unwrap().to_owned(),
    ];
    let row = |r: &Value| {
        format!(
            "{}: {}",
            r["label"].as_str().unwrap(),
            r["value"].as_str().unwrap()
        )
    };
    let captured_facts = card["facts"].as_array().unwrap();
    assert!(
        captured_facts
            .iter()
            .any(|fact| fact["label"] == "Code hash")
    );
    lines.extend(
        captured_facts
            .iter()
            .filter(|fact| fact["label"] != "Code hash")
            .map(row),
    );
    lines.push(format!(
        "What it does: {}",
        card["explanation"]["text"].as_str().unwrap()
    ));
    lines.extend(
        card["warnings"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|warning| warning.as_str().unwrap().to_owned()),
    );
    lines.extend(
        card["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(row),
    );
    assert_eq!(card["source"]["text"], SCRIPT);
    lines.push(format!(
        "Source (JavaScript)\n````javascript\n{}````",
        card["source"]["text"].as_str().unwrap(),
    ));
    assert_eq!(
        preview.to_string(),
        json!({"card_section":lines.join("\n"),"card_facts":facts(&m, Some(OWNER))}).to_string()
    );
    assert!(
        lines
            .join("\n")
            .starts_with("New flow\nInstall dark wake?\n")
    );
    println!("sample preview: {} bytes", lines.join("\n").len());
}

#[test]
fn catalog_preview_combines_flows_in_request_order_without_filing() {
    let (f, _, cards) = setup("catalog-preview-batch");
    let first = manifest(1);
    let mut template = manifest(1);
    template["id"] = json!("bounded-template");
    template["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    let mut last = manifest(1);
    last["id"] = json!("alpha-flow");
    let inputs = [&first, &template, &last].map(|m| preview_input(m, Some(OWNER)));
    let preview = |input| f.module.handle(&Caller::Core, "flow.card_preview", input);
    let batch = preview(json!({"flows":inputs})).unwrap();
    let [a, b, c] = inputs.map(|input| {
        preview(input).unwrap()["card_section"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    assert_eq!(
        batch["card_section"],
        format!("{a}\n\n{b}\nNeeds separate Basal approval.\n\n{c}")
    );
    let mut template_facts = facts(&template, Some(OWNER));
    template_facts["requires_basal_approval"] = json!(true);
    assert_eq!(
        batch["card_facts"],
        json!({"flows":[facts(&first, Some(OWNER)),template_facts,facts(&last, Some(OWNER))]})
    );
    for m in [&first, &template, &last] {
        assert!(
            f.module
                .rt
                .get_package(m["id"].as_str().unwrap(), 1)
                .is_err()
        );
    }
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn catalog_preview_rejects_mixed_agents_duplicates_and_bad_flow_counts() {
    let (f, _, _) = setup("catalog-preview-batch-invalid");
    let first = manifest(1);
    let mut second = manifest(1);
    second["id"] = json!("second-flow");
    let code = |flows| {
        f.module
            .handle(&Caller::Core, "flow.card_preview", json!({"flows":flows}))
            .unwrap_err()
            .code
    };
    let named = preview_input(&first, Some(OWNER));
    for agent in [Some(OTHER), None] {
        assert_eq!(
            code(vec![named.clone(), preview_input(&second, agent)]),
            "mixed_agent_ids"
        );
    }
    assert_eq!(code(vec![named.clone(), named.clone()]), "duplicate_flow");
    assert_eq!(code(vec![]), "invalid_params");
    assert_eq!(code(vec![named; 65]), "invalid_params");
}

#[test]
fn catalog_preview_enforces_the_serialized_batch_facts_limit() {
    let (f, _, cards) = setup("catalog-preview-batch-size");
    let m = manifest(1);
    let base = json!({"flows":[facts(&m, Some(""))]}).to_string().len();
    let at_cap = "a".repeat(16_384 - base);
    let over_cap = format!("{at_cap}a");
    let preview = |agent| {
        f.module.handle(
            &Caller::Core,
            "flow.card_preview",
            json!({"flows":[preview_input(&m, Some(agent))]}),
        )
    };
    let proof = preview(&at_cap).unwrap()["card_facts"].clone();
    assert_eq!(proof.to_string().len(), 16_384);
    assert_eq!(preview(&over_cap).unwrap_err().code, "card_facts_too_large");

    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn catalog_preview_refuses_bad_manifests_and_registration_refuses_secrets() {
    let (f, status, cards) = setup("catalog-preview-refuse");
    let mut m = manifest(1);
    m.as_object_mut().unwrap().remove("explanation");
    let mut input = request(&m, None, false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    let baseline = f
        .module
        .handle(&Caller::Core, "package.register", request(&m, None, false))
        .unwrap_err();
    assert_eq!(baseline.code, "explanation_required");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.card_preview", input)
            .unwrap_err()
            .code,
        baseline.code
    );
    let mut m = manifest(1);
    m["secrets"] = json!([]);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let baseline = f
        .module
        .handle(&Caller::Core, "package.register", request(&m, None, false))
        .unwrap_err();
    assert_eq!(baseline.code, "secrets_require_flow_install");
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", request(&m, None, true))
            .unwrap_err()
            .code,
        "catalog_registration_moved"
    );
    assert!(cards.0.lock().unwrap().is_empty());
    assert!(f.module.rt.get_package("dark-wake", 1).is_err());
}

#[test]
fn catalog_preview_matches_tagged_fact_types() {
    let (f, _, _) = setup("catalog-fact-types");
    let check = pinned_reply("card_facts_pass_through");
    let approved = pinned_reply("card_status_approved");
    assert_eq!(approved["facts"]["prefrontal"], check["card_facts"]);
    let agent = check["card_facts"]["agent_id"].as_str().unwrap();
    let m = json!({
        "id":check["card_facts"]["basal_id"], "version":3,
        "purpose":"Compare catalog approval facts.",
        "explanation":"Tests the catalog card fact shapes.",
        "trigger":{"schedule":{"interval":"1m"}},
        "audience":{"kind":"agent","id":"$self"}
    });
    let mut input = request(&m, Some(agent), false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
    let preview = f
        .module
        .handle(&Caller::Core, "flow.card_preview", input)
        .unwrap();

    // The sample supplies no matching source bytes. Compare the fact shape
    // using the test package's hash and its stored $self audience placeholder.
    let mut expected = approved["facts"]["prefrontal"].clone();
    assert!(expected["code_hash"].is_string());
    assert!(expected["audience"]["id"].is_string());
    expected["code_hash"] = json!(hex(&code_hash(SCRIPT, &m.to_string())));
    expected["audience"]["id"] = json!("$self");
    assert_eq!(preview["card_facts"], expected);
}
#[test]
fn catalog_preview_marks_templates_without_an_approved_template_or_with_an_agent() {
    let (f, _, _) = setup("catalog-template");
    let ordinary = manifest(1);
    assert_eq!(
        register(&f, &ordinary, None, false)["outcome"],
        "card_raised"
    );
    f.module.rt.approve_package_fixture("dark-wake", 1).unwrap();
    let mut m = manifest(2);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    m["changes"] = json!("Introduce a bounded template.");
    let preview = |m: &Value, agent| {
        f.module
            .handle(
                &Caller::Core,
                "flow.card_preview",
                json!({"flows":[preview_input(m, agent)]}),
            )
            .unwrap()["card_facts"]["flows"][0]
            .clone()
    };
    assert_eq!(preview(&m, None)["requires_basal_approval"], true);
    assert_eq!(
        register(&f, &m, None, false)["outcome"],
        "card_raised",
        "ordinary predecessor"
    );
    m["version"] = json!(3);
    assert_eq!(
        preview(&m, None)["requires_basal_approval"],
        true,
        "pending template predecessor"
    );
    f.module.rt.approve_package_fixture("dark-wake", 2).unwrap();
    m["version"] = json!(4);
    assert_eq!(preview(&m, Some(OWNER))["requires_basal_approval"], true);
    m["version"] = json!(5);
    assert_eq!(preview(&m, None), facts(&m, None));
}
