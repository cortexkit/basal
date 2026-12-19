//! Approvals' tagged `flow-install-grants-v1.2` filings, compared with the
//! filing Automations' real `flow.install` produces for the same automation and
//! the vault's recorded fleet-mode replies.
//!
//! The samples' code hash is synthetic (`0123…`), and no script hashes to it,
//! so Automations files under its real hash. Each vault grant names the code
//! hash in its row's holder, so this test re-encodes the recorded grant for
//! the real hash (recomputing the payload digest) before Automations reads it,
//! and maps the real hash back to the synthetic one before comparing. The
//! vault's exact grant bytes are compared with the samples in basal-host's
//! `flow_install_grants_vectors_tests`.
mod common;

use std::sync::{Arc, Mutex};

use basal_core::Store;
use basal_core::card_render::{CARD_EXPLANATIONS, CARD_TEXT};
use basal_host::Consent;
use basal_host::MockCatalog;
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::mock::MockHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_module::module::Hosts;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const SYNTHETIC_HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
/// The computer the vault's grant rows are held on.
const MACHINE_ID: &str = "deadbeef100000000000000000000000";
const AGENT_ID: &str = "ag_vector_sample";
const SCRIPT: &str = "return 1;";

const VAULT_REQUESTS: &str =
    include_str!("../../../test-vectors/vault-secret-fleet-readers-v1/flow-requests.json");

/// Approvals with grants and entry statements, and a vault that accepts
/// `client_features`.
fn catalog() -> Value {
    json!({"modules":[{"module_id":"cingulate","capabilities":{
        "provides":["consent/v1",CARD_EXPLANATIONS,CARD_TEXT,"consent-no-expiry/v1",
            "flow-install-grants/v1","flow-install-entry-statements/v1"]}},
        {"module_id":"claustrum","capabilities":{"provides":["flow-install-grants/v1"]}}]})
}

/// The vault's recorded `secret.request_flow_approval` calls for `case`.
fn vault_calls(case: &str) -> Vec<Value> {
    let cases: Value = serde_json::from_str(VAULT_REQUESTS).unwrap();
    cases
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["case"] == case && c["mode"] == "fleet")
        .unwrap_or_else(|| panic!("no fleet case {case}"))["calls"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "secret.request_flow_approval")
        .cloned()
        .collect()
}

fn decoded(encoded: &Value) -> String {
    String::from_utf8(URL_SAFE_NO_PAD.decode(encoded.as_str().unwrap()).unwrap()).unwrap()
}

/// `reply` with its grant held by the flow under `real` instead of the
/// synthetic code hash. Only the hash and the payload digest change.
fn rehash(reply: &Value, real: &str) -> Value {
    let mut reply = reply.clone();
    let Some(grant) = reply.get("grant").cloned() else {
        return reply;
    };
    let payload = decoded(&grant["payload_b64url"]).replace(SYNTHETIC_HASH, real);
    let record = decoded(&grant["record_b64url"]);
    let old_digest = serde_json::from_str::<Value>(&record).unwrap()["payload_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let new_digest = format!("{:x}", Sha256::digest(payload.as_bytes()));
    let record = record
        .replace(&old_digest, &new_digest)
        .replace(SYNTHETIC_HASH, real);
    reply["grant"] = json!({"record_b64url":URL_SAFE_NO_PAD.encode(record),
        "payload_b64url":URL_SAFE_NO_PAD.encode(payload)});
    reply["binding"] =
        serde_json::from_str(&reply["binding"].to_string().replace(SYNTHETIC_HASH, real)).unwrap();
    reply
}

/// `value` with `real` written as the synthetic code hash.
fn as_synthetic(value: &Value, real: &str) -> Value {
    serde_json::from_str(&value.to_string().replace(real, SYNTHETIC_HASH)).unwrap()
}

struct Wire {
    snapshot: Arc<CatalogSnapshot>,
    replies: Mutex<Vec<Value>>,
    vault_requests: Mutex<Vec<Value>>,
    filings: Mutex<Vec<Value>>,
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(catalog())
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        Some(self.snapshot.clone())
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("filing a card executes no tools")
    }

    fn management(&self, provider: &str, method: &str, params: Value) -> Result<Value, WireError> {
        match (provider, method) {
            ("cingulate", "consent.request") => {
                self.filings.lock().unwrap().push(params);
                Ok(json!({"elicitation_id":"el_1"}))
            }
            ("claustrum", "secret.request_flow_approval") => {
                let real = params["flow"]["code_hash"].as_str().unwrap().to_owned();
                self.vault_requests.lock().unwrap().push(params);
                let reply = self.replies.lock().unwrap().remove(0);
                Ok(rehash(&reply, &real))
            }
            _ => panic!("unexpected management call {provider}:{method}"),
        }
    }
}

/// Installs the sample's automation as its author agent and returns the
/// install reply and the wire.
fn install(case: &str, manifest: &str) -> (Result<Value, String>, Arc<Wire>) {
    let wire = Arc::new(Wire {
        snapshot: CatalogSnapshot::from_value(catalog()).unwrap(),
        replies: Mutex::new(
            vault_calls(case)
                .iter()
                .map(|call| call["reply"].clone())
                .collect(),
        ),
        vault_requests: Mutex::default(),
        filings: Mutex::default(),
    });
    let agents = MockCatalog::new();
    agents.add_named_agent(AGENT_ID, "Sample Agent");
    let consent = Arc::new(CingulateConsent::new(wire.clone()));
    consent.set_machine_id(MACHINE_ID);
    let f = common::fixture_with_store(
        "flow-install-grants-vectors",
        common::Options {
            hosts: Some(Hosts {
                transport: wire.clone(),
                host: Arc::new(RoutingHost::new(
                    Arc::new(ModuleOpsHost::new(
                        wire.clone(),
                        Arc::new(SubcCatalog::new(wire.clone())),
                    )),
                    Arc::new(MockHost::new()),
                )),
                catalog: Arc::new(agents),
                consent,
                hooks: Arc::new(basal_core::NoHooks),
            }),
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
        // The vault's grants name install `install-A`; pin the minted ID to it.
        |store: Arc<Store>| {
            store
                .write(|tx| {
                    tx.execute_batch(
                        "CREATE TRIGGER vector_install_id AFTER INSERT ON installs BEGIN
                            UPDATE installs SET install_id='install-A' WHERE rowid=NEW.rowid;
                         END;",
                    )?;
                    Ok(())
                })
                .map_err(|e| e.to_string())
        },
    );
    let reply = common::call(
        &f,
        &common::agent(AGENT_ID),
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest}),
    );
    (reply, wire)
}

fn filing(text: &str) -> Value {
    let sample: Value = serde_json::from_str(text).unwrap();
    let filing = &sample["routes"]["local-desktop"]["file"];
    assert_eq!(filing["method"], "consent.request");
    filing["params"].clone()
}

/// Automations asks the vault exactly the recorded request and files the
/// sample's card, except in two places where the sample does not follow
/// Automations' renderer: Automations lists the web host and the secret among
/// the card's capability rows, and, for a manifest without a title, its prompt
/// writes the automation's ID with spaces for hyphens ("daily fetch").
#[test]
fn declared_filing_matches_automations_except_its_rows_and_prompt() {
    let expected = filing(include_str!(
        "../../../test-vectors/flow-install-grants-v1.2/vault-declared.json"
    ));
    let manifest = expected["flow_install"]["manifest_json"].as_str().unwrap();
    let (reply, wire) = install("declared", manifest);
    let reply = reply.unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    let real = reply["code_hash"].as_str().unwrap().to_owned();
    assert_ne!(real, SYNTHETIC_HASH);

    let calls = vault_calls("declared");
    let sent = wire.vault_requests.lock().unwrap().clone();
    let sent: Vec<_> = sent.iter().map(|r| as_synthetic(r, &real)).collect();
    let recorded: Vec<_> = calls.iter().map(|call| call["request"].clone()).collect();
    assert_eq!(sent, recorded);

    let filings = wire.filings.lock().unwrap().clone();
    let [filed] = filings.as_slice() else {
        panic!("one filing: {filings:?}");
    };
    let mut filed = filed.clone();
    // The grant Automations filed is the (re-encoded) vault grant, unchanged;
    // put the vault's original bytes back for the comparison.
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            filed["flow_install"]["secrets"][index]["grant"],
            rehash(&call["reply"], &real)["grant"]
        );
        filed["flow_install"]["secrets"][index]["grant"] = call["reply"]["grant"].clone();
    }
    let filed = as_synthetic(&filed, &real);

    let mut expected = expected;
    expected["capabilities"]["rows"] = json!([
        {"label":"Runs","value":"Every hour"},
        {"label":"Can read","value":"Nothing"},
        {"label":"Can change","value":"Nothing"},
        {"label":"Reaches the web","value":"api.example.test (GET)"},
        {"label":"Uses secrets","value":"release-key for api.example.test"},
        {"label":"Notifies","value":"Nothing"},
    ]);
    expected["prompt"] = json!("Install daily fetch?");
    assert_eq!(filed, expected);
}

/// The mixed sample's manifest declares its connection as
/// `{connect_ref, name, provider, …}`. Automations' manifests have no
/// `connect_ref` and name a provider secret by its provider alone; a
/// Connect reference reaches the vault only with a catalog copy. So
/// `flow.install` refuses this manifest, and the card can't come from it.
#[test]
fn mixed_filing_manifest_is_not_one_automations_accepts() {
    let expected = filing(include_str!(
        "../../../test-vectors/flow-install-grants-v1.2/vault-mixed-flow-and-connection-batch.json"
    ));
    let manifest = expected["flow_install"]["manifest_json"].as_str().unwrap();
    let (reply, wire) = install("mixed-flow-and-connection-batch", manifest);
    let error = reply.unwrap_err();
    assert!(
        error.starts_with("install_refused:") && error.contains("unknown field `connect_ref`"),
        "{error}"
    );
    assert!(wire.vault_requests.lock().unwrap().is_empty());
    assert!(wire.filings.lock().unwrap().is_empty());
}
