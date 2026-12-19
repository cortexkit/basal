//! Approvals' tagged `flow-install-grants-v1.4` filings, compared with the
//! filing Automations' real `flow.install` produces for the same automation and
//! the vault's recorded fleet-mode replies.
//!
//! The samples' code hash is synthetic (`0123…`), and no script hashes to it,
//! so Automations files under its real hash. Each vault grant names the code
//! hash in its row's holder, and each vault statement names it in its flow, so
//! this test re-encodes the recorded grant or statement for the real hash
//! (recomputing a grant's payload digest) before Automations reads it, and
//! maps the real hash back to the synthetic one before comparing. The vault's
//! exact grant bytes are compared with the samples in basal-host's
//! `flow_install_grants_vectors_tests`.
mod common;

use std::sync::{Arc, Mutex};

use basal_core::Store;
use basal_core::card_render::{CARD_EXPLANATIONS, CARD_TEXT};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::consent::PreparedStatement;
use basal_host::mock::MockHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_host::{
    Consent, ConsentError, DecisionCard, DecisionPath, DecisionSink, InstallCard, InstallOutcome,
    MockCatalog,
};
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

/// `reply` with its grant or statement naming the flow under `real` instead
/// of the synthetic code hash. Only the hash and a grant's payload digest
/// change.
fn rehash(reply: &Value, real: &str) -> Value {
    let mut reply = reply.clone();
    if let Some(statement) = reply.get("statement_b64url") {
        let statement = decoded(statement).replace(SYNTHETIC_HASH, real);
        reply["statement_b64url"] = json!(URL_SAFE_NO_PAD.encode(statement));
        return reply;
    }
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

/// Automations' consent plane, except that a provider secret is asked for with
/// `connect_ref`. Automations sends a Connect reference to the vault only for
/// a catalog copy, from the copy's `catalog_installs.connect_refs`; an
/// author's `flow.install` has none. Supplying it here lets the author's
/// install produce the filing a catalog copy with that reference would ask
/// the vault for, without a catalog round trip.
struct WithConnectRef {
    inner: Arc<CingulateConsent>,
    connect_ref: Option<&'static str>,
}

impl Consent for WithConnectRef {
    fn raise(&self, card: &InstallCard) -> Result<InstallOutcome, ConsentError> {
        self.inner.raise(card)
    }

    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        self.inner.install_catalog()
    }

    fn supports_card_presence(&self, provider: &str) -> bool {
        self.inner.supports_card_presence(provider)
    }

    fn supports_entry_statement_cards(&self, provider: &str) -> bool {
        self.inner.supports_entry_statement_cards(provider)
    }

    fn supports_flow_install_grants(&self, provider: &str) -> bool {
        self.inner.supports_flow_install_grants(provider)
    }

    fn set_machine_id(&self, machine_id: &str) {
        self.inner.set_machine_id(machine_id)
    }

    fn prepare_install_statement(
        &self,
        flow: &Value,
        secret: &Value,
        connect_ref: Option<&str>,
    ) -> Result<PreparedStatement, ConsentError> {
        // As Automations does for a catalog copy: only a provider secret
        // carries the reference.
        let connect_ref =
            connect_ref.or(self.connect_ref.filter(|_| secret["provider"].is_string()));
        self.inner
            .prepare_install_statement(flow, secret, connect_ref)
    }

    fn file_install(
        &self,
        provider: &str,
        request: &Value,
        local_card: &InstallCard,
    ) -> Result<String, WireError> {
        self.inner.file_install(provider, request, local_card)
    }

    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        self.inner.decision_path()
    }

    fn raise_decision_on(
        &self,
        path: &DecisionPath,
        card: &DecisionCard,
    ) -> Result<String, ConsentError> {
        self.inner.raise_decision_on(path, card)
    }

    fn withdraw_decision_on(
        &self,
        path: &DecisionPath,
        elicitation_id: &str,
    ) -> Result<(), ConsentError> {
        self.inner.withdraw_decision_on(path, elicitation_id)
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        self.inner.attach(sink)
    }

    fn card_settled(&self) {
        self.inner.card_settled()
    }

    fn card_settled_on(&self, path: DecisionPath) {
        self.inner.card_settled_on(path)
    }
}

/// Installs the sample's automation as its author agent, under the install ID
/// the vault's replies name and asking for provider secrets with
/// `connect_ref`, and returns the install reply and the wire.
fn install(
    case: &str,
    manifest: &str,
    install_id: &str,
    connect_ref: Option<&'static str>,
) -> (Result<Value, String>, Arc<Wire>) {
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
    let consent = Arc::new(WithConnectRef {
        inner: Arc::new(CingulateConsent::new(wire.clone())),
        connect_ref,
    });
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
        // The vault's replies name the install; pin the minted ID to it.
        move |store: Arc<Store>| {
            store
                .write(|tx| {
                    tx.execute_batch(&format!(
                        "CREATE TRIGGER vector_install_id AFTER INSERT ON installs BEGIN
                            UPDATE installs SET install_id='{install_id}' WHERE rowid=NEW.rowid;
                         END;"
                    ))?;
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

/// Installs the automation of the sample in `text`, built from the vault's
/// fleet-mode `case`, and checks that Automations asks the vault exactly the
/// recorded requests and files exactly the sample's card.
fn assert_files_sample(text: &str, case: &str, connect_ref: Option<&'static str>) {
    let expected = filing(text);
    let manifest = expected["flow_install"]["manifest_json"].as_str().unwrap();
    let install_id = expected["flow_install"]["flow_identity"]["install_id"]
        .as_str()
        .unwrap();
    let (reply, wire) = install(case, manifest, install_id, connect_ref);
    let reply = reply.unwrap();
    assert_eq!(reply["outcome"], "card_raised", "{case}");
    let real = reply["code_hash"].as_str().unwrap().to_owned();
    assert_ne!(real, SYNTHETIC_HASH);

    let calls = vault_calls(case);
    let sent = wire.vault_requests.lock().unwrap().clone();
    let sent: Vec<_> = sent.iter().map(|r| as_synthetic(r, &real)).collect();
    let recorded: Vec<_> = calls.iter().map(|call| call["request"].clone()).collect();
    assert_eq!(sent, recorded, "{case}: vault requests");

    let filings = wire.filings.lock().unwrap().clone();
    let [filed] = filings.as_slice() else {
        panic!("{case}: one filing: {filings:?}");
    };
    let mut filed = filed.clone();
    // Each grant or statement Automations filed is the (re-encoded) vault
    // reply's, unchanged; put the vault's original bytes back for the
    // comparison.
    for (index, call) in calls.iter().enumerate() {
        let rehashed = rehash(&call["reply"], &real);
        let carried = ["grant", "statement_b64url"]
            .into_iter()
            .find(|key| call["reply"].get(key).is_some())
            .unwrap_or_else(|| panic!("{case}: reply {index} carries no approval"));
        let entry = &mut filed["flow_install"]["secrets"][index];
        assert_eq!(entry[carried], rehashed[carried], "{case}: entry {index}");
        entry[carried] = call["reply"][carried].clone();
    }
    let filed = as_synthetic(&filed, &real);
    assert_eq!(filed, expected, "{case}");
}

/// Automations asks the vault exactly the recorded request and files exactly
/// the sample's card.
#[test]
fn declared_filing_matches_automations() {
    assert_files_sample(
        include_str!("../../../test-vectors/flow-install-grants-v1.4/vault-declared.json"),
        "declared",
        None,
    );
}

/// The mixed sample's provider secret is approved through the vault's Connect
/// reference `new-key`, which Automations sends only for a catalog copy (see
/// [`WithConnectRef`]). Given that reference, Automations asks the vault
/// exactly the recorded requests and files exactly the sample's card.
#[test]
fn mixed_filing_matches_automations_given_the_connect_ref() {
    assert_files_sample(
        include_str!(
            "../../../test-vectors/flow-install-grants-v1.4/vault-mixed-flow-and-connection-batch.json"
        ),
        "mixed-flow-and-connection-batch",
        Some("new-key"),
    );
}
