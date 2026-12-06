use super::{OWNER, manifest};
use crate::common::{Fixture, Options, fixture};
use basal_core::ids::{code_hash, hex};
use basal_host::consent::{Consent, DecisionSink};
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{ConsentError, InstallCard, MockCatalog};
use basal_module::{caller::Caller, module::Hosts};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

const SCRIPT: &str = "/*\n```\n*/\nreturn 1;\n";
const CARD: &str = "catalog-install-card";
const OTHER: &str = "agent_d1e7002e2c9b9f43";

#[derive(Default)]
struct EntorhinalStatusStandIn(Mutex<Option<Value>>);

impl Transport for EntorhinalStatusStandIn {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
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
            hosts: Some(Hosts {
                transport: status.clone(),
                host: Arc::new(MockHost::new()),
                consent: cards.clone(),
                catalog: Arc::new(catalog),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::default()
        },
    );
    (f, status, cards)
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

fn ensure(f: &Fixture, agent: &str) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &Caller::Core,
        "flow.instance.ensure",
        json!({"package":"dark-wake","version":1,"agent_id":agent,"generation":1}),
    )
}

#[test]
fn catalog_preview_uses_the_basal_presentation_without_registering() {
    let (f, _, cards) = setup("catalog-preview");
    let m = manifest(1);
    let mut input = request(&m, Some(OWNER), false);
    input["package"] = m["id"].clone();
    input["version"] = m["version"].clone();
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
    lines.extend(card["facts"].as_array().unwrap().iter().map(row));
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
    assert_eq!(preview["card_section"], lines.join("\n"));
    assert!(
        lines
            .join("\n")
            .starts_with("New flow\nInstall dark wake?\n")
    );
    println!("sample preview: {} bytes", lines.join("\n").len());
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
        baseline.code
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
fn catalog_card_approves_only_the_named_copy_and_remembers_the_card() {
    let (f, status, cards) = setup("catalog-scoped");
    let m = manifest(1);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OWNER))));
    let approval = json!({"kind":"catalog_card","card_id":CARD});
    let got = register(&f, &m, Some(OWNER), true);
    assert_eq!(got["outcome"], "approved");
    assert_eq!(got["card_id"], Value::Null);
    assert_eq!(got["approval"], approval);
    assert_eq!(register(&f, &m, Some(OWNER), true)["new"], false);
    assert_eq!(
        f.module.rt.install_status("dark-wake", Some(1)).unwrap()["state"],
        "pending"
    );
    assert_eq!(ensure(&f, OTHER).unwrap_err().code, "version_pending");
    let owner = ensure(&f, OWNER).unwrap();
    let id = owner["flow_id"].as_str().unwrap();
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":id}))
        .unwrap();
    assert_eq!(details["approval"], approval);
    assert_eq!(
        f.module.rt.install_status(id, Some(1)).unwrap()["approval"],
        approval
    );
    assert!(cards.0.lock().unwrap().is_empty());
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, Some(OTHER))));
    assert_eq!(register(&f, &m, Some(OTHER), true)["approval"], approval);
    assert!(ensure(&f, OTHER).is_ok());
    assert!(cards.0.lock().unwrap().is_empty());
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({"package":"dark-wake","version":1,"state":"revoked","observed_at_ms":3}),
        )
        .unwrap();
    assert_eq!(
        f.module.rt.install_status(id, Some(1)).unwrap()["state"],
        "revoked"
    );
    assert_eq!(ensure(&f, OWNER).unwrap_err().code, "version_revoked");
}

#[test]
fn catalog_card_without_an_agent_approves_the_package_version() {
    let (f, status, cards) = setup("catalog-global");
    let m = manifest(1);
    *status.0.lock().unwrap() = Some(answer("approved", facts(&m, None)));
    let got = register(&f, &m, None, true);
    assert_eq!(
        got["approval"],
        json!({"kind":"catalog_card","card_id":CARD})
    );
    assert_eq!(got["card_id"], Value::Null);
    assert!(ensure(&f, OTHER).is_ok());
    assert!(cards.0.lock().unwrap().is_empty());
}

#[test]
fn catalog_card_unusable_proofs_fall_back_to_basal() {
    let (f, status, cards) = setup("catalog-mismatch");
    for (index, case) in [
        "basal_id",
        "version",
        "code_hash",
        "audience",
        "agent_id",
        "agent_missing",
        "agent_extra",
        "pending",
        "declined",
        "expired",
        "unknown",
        "failed_read",
        "wrong_module",
    ]
    .into_iter()
    .enumerate()
    {
        let mut m = manifest(1);
        m["id"] = json!(format!("catalog-{index}"));
        let agent = (case != "agent_extra").then_some(OWNER);
        let mut proof = facts(&m, Some(OWNER));
        let mut reply = match case {
            "pending" | "declined" | "expired" | "unknown" => {
                pinned_reply(&format!("card_status_{case}"))
            }
            "agent_extra" => answer("approved", proof),
            "agent_missing" => answer("approved", facts(&m, None)),
            "failed_read" | "wrong_module" => answer("approved", proof),
            field => {
                proof[field] = json!("mismatch");
                answer("approved", proof)
            }
        };
        if case == "wrong_module" {
            reply["facts"] = json!({"not-prefrontal":facts(&m, agent)});
        }
        *status.0.lock().unwrap() = (case != "failed_read").then_some(reply);
        let got = register(&f, &m, agent, true);
        assert_eq!(got["outcome"], "card_raised", "{case}");
        assert_ne!(got["card_id"], CARD, "{case}");
        assert_eq!(cards.0.lock().unwrap().len(), index + 1, "{case}");
    }
}

#[test]
fn catalog_card_template_needs_an_earlier_approved_template_and_an_unbound_proof() {
    let (f, status, cards) = setup("catalog-template");
    let apply = |m: &Value, agent| {
        *status.0.lock().unwrap() = Some(answer("approved", facts(m, agent)));
        register(&f, m, agent, true)
    };
    let ordinary = manifest(1);
    assert_eq!(apply(&ordinary, None)["outcome"], "approved");
    let mut m = manifest(2);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":2}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    m["changes"] = json!("Introduce a bounded template.");
    assert_eq!(
        apply(&m, None)["outcome"],
        "card_raised",
        "ordinary predecessor"
    );
    m["version"] = json!(3);
    assert_eq!(
        apply(&m, None)["outcome"],
        "card_raised",
        "pending template predecessor"
    );
    f.module.rt.approve_package_fixture("dark-wake", 2).unwrap();
    m["version"] = json!(4);
    assert_eq!(
        apply(&m, Some(OWNER))["outcome"],
        "card_raised",
        "bound template proof"
    );
    m["version"] = json!(5);
    assert_eq!(apply(&m, None)["approval"]["kind"], "catalog_card");
    assert_eq!(cards.0.lock().unwrap().len(), 3);
}
