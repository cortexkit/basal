//! Approvals' tagged `flow-install-grants-v1.6` filings, compared with the
//! filing Automations' real `flow.install` produces for the same automation and
//! the vault's recorded fleet-mode replies.
//!
//! The samples use a synthetic code hash (`0123…`) rather than the hash of the
//! script and manifest, so Automations files under its real hash. A grant names
//! that hash in its row's holder, and a statement names it in its flow. These
//! tests re-encode the recorded grant or statement for the real hash (including
//! the grant's payload digest) before Automations reads it, and map the real
//! hash back to the synthetic one before comparing. The unmodified vault
//! replies are compared with the samples in basal-host's
//! `flow_install_grants_vectors_tests`.
mod common;

use std::sync::{Arc, Mutex};

use basal_core::Store;
use basal_core::card_render::{CARD_EXPLANATIONS, CARD_TEXT};
use basal_core::ids::{code_hash, hex};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind, PreparedStatement};
use basal_host::mock::MockHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::test_support::flow_grant_vectors::{
    CONNECT_FLOW_V21_MACHINE_ID, Call, card_entry, connect_flow_v21_calls, recorded_call,
};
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
const AGENT_ID: &str = "ag_vector_sample";
const SCRIPT: &str = "return 1;";

fn catalog(vault_accepts_client_features: bool, vault_install_status: bool) -> Value {
    let mut vault_features = Vec::new();
    if vault_accepts_client_features {
        vault_features.push("flow-install-grants/v1");
    }
    if vault_install_status {
        vault_features.push("secret-flow-install-status/v1");
    }
    json!({"modules":[{"module_id":"cingulate","capabilities":{
        "provides":["consent/v1",CARD_EXPLANATIONS,CARD_TEXT,"consent-no-expiry/v1",
            "flow-install-grants/v1","flow-install-entry-statements/v1","flow-install-fleet-statements/v1"]}},
        {"module_id":"claustrum","capabilities":{"provides":vault_features}}]})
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
    catalog: Value,
    snapshot: Arc<CatalogSnapshot>,
    replies: Mutex<Vec<Value>>,
    vault_requests: Mutex<Vec<Value>>,
    filings: Mutex<Vec<Value>>,
    filing_reply: Result<Value, WireError>,
    install_status: Option<Value>,
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(self.catalog.clone())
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
                self.filing_reply.clone()
            }
            ("claustrum", "secret.request_flow_approval") => {
                let real = params["flow"]["code_hash"].as_str().unwrap().to_owned();
                self.vault_requests.lock().unwrap().push(params);
                let reply = self.replies.lock().unwrap().remove(0);
                Ok(rehash(&reply, &real))
            }
            ("claustrum", "secret.flow_install_status") => {
                Ok(self.install_status.clone().expect("mock install status"))
            }
            ("claustrum", "secret.revoke_flow_grants") => Ok(json!({"revoked":0})),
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
    connect_ref: Option<String>,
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

    fn supports_fleet_statement_cards(&self, provider: &str) -> bool {
        self.inner.supports_fleet_statement_cards(provider)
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
        let connect_ref = connect_ref.or(self
            .connect_ref
            .as_deref()
            .filter(|_| secret["provider"].is_string()));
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
/// `connect_ref`, and returns the install reply, the wire and the running fixture.
fn install(
    expected: &Value,
    calls: &[Call],
    filing_reply: Result<Value, WireError>,
    machine_id: &str,
    install_status: Option<Value>,
) -> (Result<Value, String>, Arc<Wire>, common::Fixture) {
    let manifest = expected["flow_install"]["manifest_json"].as_str().unwrap();
    let install_id = expected["flow_install"]["flow_identity"]["install_id"]
        .as_str()
        .unwrap();
    let catalog = catalog(
        calls[0].request.get("client_features").is_some(),
        install_status.is_some(),
    );
    let wire = Arc::new(Wire {
        snapshot: CatalogSnapshot::from_value(catalog.clone()).unwrap(),
        catalog,
        replies: Mutex::new(calls.iter().map(|call| call.reply.clone()).collect()),
        vault_requests: Mutex::default(),
        filings: Mutex::default(),
        filing_reply,
        install_status,
    });
    let agents = MockCatalog::new();
    agents.add_named_agent(AGENT_ID, "Sample Agent");
    let consent = Arc::new(WithConnectRef {
        inner: Arc::new(CingulateConsent::new(wire.clone())),
        connect_ref: calls.iter().find_map(|call| call.connect_ref.clone()),
    });
    consent.set_machine_id(machine_id);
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
    (reply, wire, f)
}

fn replay_filing(
    expected: &Value,
    calls: &[Call],
    machine_id: &str,
    filing_reply: Result<Value, WireError>,
) -> (Result<Value, String>, Value) {
    let (reply, wire, _) = install(expected, calls, filing_reply, machine_id, None);
    let real = hex(&code_hash(
        SCRIPT,
        expected["flow_install"]["manifest_json"].as_str().unwrap(),
    ));
    assert_ne!(real, SYNTHETIC_HASH);

    let sent = wire.vault_requests.lock().unwrap().clone();
    let sent: Vec<_> = sent.iter().map(|r| as_synthetic(r, &real)).collect();
    let recorded: Vec<_> = calls.iter().map(|call| call.request.clone()).collect();
    assert_eq!(sent, recorded, "vault requests");

    let filings = wire.filings.lock().unwrap().clone();
    let [filed] = filings.as_slice() else {
        panic!("expected one filing, got {filings:?}; install: {reply:?}");
    };
    let mut filed = filed.clone();
    // Each grant or statement Automations filed is the (re-encoded) vault
    // reply's, unchanged; put the vault's original bytes back for the
    // comparison.
    for (index, call) in calls.iter().enumerate() {
        let rehashed = rehash(&call.reply, &real);
        let carried = ["grant", "statement_b64url"]
            .into_iter()
            .find(|key| call.reply.get(key).is_some())
            .unwrap_or_else(|| panic!("reply {index} carries no approval"));
        let entry = &mut filed["flow_install"]["secrets"][index];
        assert_eq!(entry[carried], rehashed[carried], "entry {index}");
        entry[carried] = call.reply[carried].clone();
    }
    // Approvals captured its samples before cards named the agent by id.
    let filed = common::without_author_agent_id(filed, "/flow_install/author", AGENT_ID);
    (reply, as_synthetic(&filed, &real))
}

fn assert_files_sample(text: &str) {
    let sample: Value = serde_json::from_str(text).unwrap();
    let filing = &sample["routes"]["local-desktop"]["file"];
    assert_eq!(filing["method"], "consent.request");
    let expected = &filing["params"];
    let case = sample["source"]["case"].as_str().unwrap();
    let calls = connect_flow_v21_calls(case);
    let calls: Vec<_> = expected["flow_install"]["secrets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            calls
                .iter()
                .find(|call| call.reply["request_id"] == entry["request_id"])
                .unwrap()
                .clone()
        })
        .collect();
    let (reply, filed) = replay_filing(
        expected,
        &calls,
        CONNECT_FLOW_V21_MACHINE_ID,
        Ok(json!({"elicitation_id":"el_1"})),
    );
    assert_eq!(reply.unwrap()["outcome"], "card_raised", "{case}");

    assert_filing_matches_sample(&filed, expected, &format!("{case}: filing body"));
}

fn assert_filing_matches_sample(filed: &Value, expected: &Value, label: &str) {
    let mut expected = expected.clone();
    common::automation_words::say_automation(&mut expected);
    let (pinned, current) =
        common::pinned_cards::without_token_usage(expected, filed.clone(), "/flow_install");
    assert_eq!(pinned.to_string(), current.to_string(), "{label}");
}

macro_rules! filing_test {
    ($test:ident, $file:literal) => {
        #[test]
        fn $test() {
            assert_files_sample(include_str!(concat!(
                "../../../test-vectors/flow-install-grants-v1.6/",
                $file
            )));
        }
    };
}

filing_test!(fleet_connect_only_filing, "fleet-connect-only.json");
filing_test!(fleet_bound_credential_filing, "fleet-bound-credential.json");
filing_test!(
    fleet_mixed_filing,
    "fleet-mixed-flow-and-connection-batch.json"
);
filing_test!(vault_declared_filing, "vault-declared.json");

#[test]
fn mixed_filing_keeps_the_vault_member_distinct_from_the_grant_holder() {
    let recordings: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-vectors/vault-flow-approval-grant-replies-v1.1-pretag/cases.json"
    ))
    .unwrap();
    let case = recordings
        .iter()
        .find(|case| case["case"] == "saved-key-plus-connection")
        .unwrap();
    let calls: Vec<_> = case["calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(recorded_call)
        .collect();
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/flow-install-grants-v1.6/fleet-mixed-flow-and-connection-batch.json"
    ))
    .unwrap();
    let request = &sample["routes"]["local-desktop"]["file"]["params"];
    let (reply, filed) = replay_filing(
        request,
        &calls,
        "deadbeef200000000000000000000000",
        Ok(json!({"elicitation_id":"el_1"})),
    );
    assert_eq!(reply.unwrap()["outcome"], "card_raised");
    assert_eq!(filed["flow_install"]["flow_identity"], calls[0].flow);
    let entries: Vec<_> = calls.iter().map(|call| card_entry(&call.reply)).collect();
    assert_eq!(filed["flow_install"]["secrets"], json!(entries));
}

// Automations accepts the two vault replies individually. Approvals is where
// this combination is refused, and flow.install must report that refusal.
#[test]
fn fleet_home_statement_with_grant_filing_reaches_approvals() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/flow-install-grants-v1.6/fleet-refusals.json"
    ))
    .unwrap();
    let refusal = &sample["grant_with_home_statement"];
    assert_eq!(refusal["method"], "consent.request");
    let expected = &refusal["params"];
    let recorded_error = &refusal["reply"]["error"];
    assert_eq!(recorded_error["code"], "elicitation_invalid_request");
    let calls = [
        connect_flow_v21_calls("mixed-flow-and-connection-batch").remove(0),
        connect_flow_v21_calls("home-v1-registered-key-granted").remove(0),
    ];
    let (reply, filed) = replay_filing(
        expected,
        &calls,
        CONNECT_FLOW_V21_MACHINE_ID,
        Err(WireError::Refused {
            code: recorded_error["code"].as_str().unwrap().into(),
            message: recorded_error["message"].as_str().unwrap().into(),
        }),
    );
    assert_eq!(
        reply.unwrap_err(),
        "consent_refused: Cingulate refused the install card: elicitation_invalid_request"
    );
    assert_filing_matches_sample(&filed, expected, "fleet home refusal filing");
}

#[test]
fn flow_v21_filing_keeps_the_vault_member_and_daemon_machine_separate() {
    const VAULT_MEMBER: &str = "fed-computer:0000000000000000000000000000000a";
    let template: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/flow-install-grants-v1.6/fleet-mixed-flow-and-connection-batch.json"
    ))
    .unwrap();
    let template = &template["routes"]["local-desktop"]["file"]["params"];
    let calls = connect_flow_v21_calls("mixed-flow-and-connection-batch");
    let status = json!({"items":[
        {"kind":"grant","name":"fetch-key","state":"pending"},
        {"kind":"connect","name":"anthropic","state":"pending"}
    ]});
    let (reply, wire, fixture) = install(
        template,
        &calls,
        Ok(json!({"elicitation_id":"el_1"})),
        CONNECT_FLOW_V21_MACHINE_ID,
        Some(status),
    );
    let reply = reply.unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    let filings = wire.filings.lock().unwrap();
    let [filed] = filings.as_slice() else {
        panic!("expected one mixed filing, got {filings:?}");
    };
    let flow = &filed["flow_install"];
    let code_hash = flow["code_hash"].as_str().unwrap();
    let expected_entries: Vec<_> = calls
        .iter()
        .map(|call| card_entry(&rehash(&call.reply, code_hash)))
        .collect();
    assert_eq!(flow["secrets"], json!(expected_entries));

    let rt = &fixture.module.rt;
    let flow_id = flow["flow_id"].as_str().unwrap();
    assert!(
        rt.answer_install_on(
            &DecisionPath::Consent("cingulate".into()),
            &InstallAnswer {
                kind: InstallKind::Flow,
                elicitation_id: "el_1".into(),
                dedup_key: Some(filed["dedup_key"].as_str().unwrap().into()),
                subject: flow_id.into(),
                version: 7,
                code_hash: code_hash.into(),
                binding: filed["binding"].clone(),
                attempt: 1,
                choice: InstallChoice::Approved,
                presence_verified: true,
            }
        )
        .unwrap()
    );
    rt.poll_flow_install_keys().unwrap();
    let targets = rt
        .store()
        .read(|conn| {
            basal_core::cards::connect_needed(
                conn,
                flow_id,
                reply["card_id"].as_str().unwrap(),
                "install-A",
                fixture.clock.now_ms(),
            )
        })
        .unwrap();
    assert_eq!(
        targets.unwrap(),
        json!([{
            "name":"anthropic", "provider":"anthropic", "connect_ref":"new-key",
            "vault":VAULT_MEMBER,
            "install":{"flow_install_id":"install-A","flow_version":7,"flow_code_hash":code_hash},
            "expires_at_ms":1800086400000_i64
        }])
    );

    let (reply, wire, _) = install(
        template,
        &calls,
        Ok(json!({"elicitation_id":"el_1"})),
        VAULT_MEMBER.strip_prefix("fed-computer:").unwrap(),
        None,
    );
    let error = reply.unwrap_err();
    assert!(error.starts_with("secret_statement_mismatch:"), "{error}");
    assert!(
        error.contains("the grant row is not held by this automation version on this computer"),
        "{error}"
    );
    assert!(wire.filings.lock().unwrap().is_empty());
}
