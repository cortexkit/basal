//! The vault owner's pre-tag recordings of `secret.request_flow_approval` on a
//! computer the vault runs in fleet mode (see the README beside them),
//! replayed through [`CoreConsent`] the way Automations files an install card.
use crate::consent::{ConsentError, PreparedStatement};
use crate::core_consent::CoreConsent;
use crate::transport::{Transport, WireError};
use crate::{Consent, catalog_snapshot::CatalogSnapshot};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

pub const VECTORS: &str = include_str!(
    "../../../../test-vectors/vault-flow-approval-grant-replies-v1-pretag/flow-approval-grant-replies-v1.json"
);

/// The computer every recorded grant row is held on.
pub const MACHINE_ID: &str = "deadbeef100000000000000000000000";

/// The computer used by the vault's pre-tag Connect recordings.
pub const CONNECT_FLOW_MACHINE_ID: &str = "0000000000000000000000000000000a";

const CONNECT_FLOW_CASES: &str =
    include_str!("../../../../test-vectors/claustrum-connect-flow-v2-pretag/cases.json");

/// The daemon's ID in the v2.1 recordings, distinct from the vault member.
pub const CONNECT_FLOW_V21_MACHINE_ID: &str = "0000000000000000000000000000000b";

pub const CONNECT_FLOW_V21_CASES: &str =
    include_str!("../../../../test-vectors/claustrum-connect-flow-v2.1-pretag/cases.json");

/// The vault's Connect approval requests, without the subsequent device approvals.
pub fn connect_flow_calls(case: &str) -> Vec<Call> {
    connect_flow_calls_from(CONNECT_FLOW_CASES, case)
}

pub fn connect_flow_v21_calls(case: &str) -> Vec<Call> {
    connect_flow_calls_from(CONNECT_FLOW_V21_CASES, case)
}

fn connect_flow_calls_from(cases: &str, case: &str) -> Vec<Call> {
    let recordings: Value = serde_json::from_str(cases).unwrap();
    recordings["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sample| sample["case"] == case)
        .unwrap_or_else(|| panic!("no Connect recording {case}"))["calls"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "secret.request_flow_approval")
        .map(recorded_call)
        .collect()
}

/// The recorded case named `name`.
pub fn case(name: &str) -> Value {
    let cases: Value = serde_json::from_str(VECTORS).expect("vectors are JSON");
    cases
        .as_array()
        .expect("vectors are a list of cases")
        .iter()
        .find(|case| case["case"] == name)
        .unwrap_or_else(|| panic!("no recorded case {name}"))
        .clone()
}

/// One recorded call, as Automations makes it.
#[derive(Clone, Debug)]
pub struct Call {
    /// `{flow_id, version, code_hash, install_id}`.
    pub flow: Value,
    /// The manifest's secret declaration the request is built from.
    pub secret: Value,
    pub connect_ref: Option<String>,
    /// The exact request Automations must send.
    pub request: Value,
    /// The vault's reply.
    pub reply: Value,
}

/// The calls of a recorded case. A connect request uses the provider as the
/// key's name, as Automations sends it, and its statement is re-encoded with
/// that name; every other request and reply is used as recorded.
pub fn calls(case: &Value) -> Vec<Call> {
    case["calls"]
        .as_array()
        .expect("a case lists its calls")
        .iter()
        .map(|call| {
            let mut call = recorded_call(call);
            if call.connect_ref.is_some() {
                let provider = call.request["provider"].clone();
                call.request["name"] = provider.clone();
                let encoded = call.reply["statement_b64url"]
                    .as_str()
                    .expect("a statement");
                let mut statement: Value =
                    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).unwrap()).unwrap();
                statement["connect"]["name"] = provider;
                call.reply["statement_b64url"] =
                    json!(URL_SAFE_NO_PAD.encode(statement.to_string()));
            }
            call
        })
        .collect()
}

/// One recorded `secret.request_flow_approval` call with its request and
/// reply exactly as recorded, and the manifest declaration Automations builds
/// that request from: a connect request's key is the provider, a saved key's
/// is its credential with the secret's name, and any other key is the name.
pub fn recorded_call(call: &Value) -> Call {
    let request = call["request"].clone();
    let connect_ref = request["connect_ref"].as_str().map(str::to_owned);
    let mut secret = json!({"target": request["target"]});
    if let Some(methods) = request.get("methods") {
        secret["methods"] = methods.clone();
    }
    if connect_ref.is_some() {
        secret["provider"] = request["provider"].clone();
    } else if let Some(credential) = request.get("credential") {
        secret["credential"] = credential.clone();
        secret["name"] = request["name"].clone();
    } else {
        secret["name"] = request["name"].clone();
    }
    Call {
        flow: request["flow"].clone(),
        secret,
        connect_ref,
        request,
        reply: call["reply"].clone(),
    }
}

/// The vault owner's tagged recordings of `secret.request_flow_approval` for
/// fleet secret permissions, each case made with the vault in a named mode
/// (see the README beside them). Unlike [`VECTORS`], they are replayed
/// exactly as recorded.
pub const FLEET_READER_REQUESTS: &str =
    include_str!("../../../../test-vectors/vault-secret-fleet-readers-v1/flow-requests.json");

/// The SHA-256 list pinning the tagged flow requests and README.
pub const FLEET_READER_SUMS: &str =
    include_str!("../../../../test-vectors/vault-secret-fleet-readers-v1/SHA256SUMS");

/// The fleet-readers case named `name`, recorded with the vault in `mode`
/// (`fleet` or `forwarded`).
pub fn fleet_reader_case(name: &str, mode: &str) -> Value {
    let cases: Value = serde_json::from_str(FLEET_READER_REQUESTS).expect("recordings are JSON");
    cases
        .as_array()
        .expect("recordings are a list of cases")
        .iter()
        .find(|case| case["case"] == name && case["mode"] == mode)
        .unwrap_or_else(|| panic!("no recorded case {name} in {mode} mode"))
        .clone()
}

/// The `flow_install.secrets[]` entry Approvals expects for a recorded reply:
/// a grant's record and payload, or a statement, with the reply's request ID.
pub fn card_entry(reply: &Value) -> Value {
    match reply.get("grant") {
        Some(grant) => json!({"request_id": reply["request_id"], "grant": {
            "record_b64url": grant["record_b64url"], "payload_b64url": grant["payload_b64url"]}}),
        None => json!({"request_id": reply["request_id"],
            "statement_b64url": reply["statement_b64url"]}),
    }
}

/// A daemon with Approvals and the vault. Each `secret.request_flow_approval`
/// gets the next queued reply; `consent.request` is accepted.
pub struct Vault {
    catalog: Value,
    replies: Mutex<VecDeque<Result<Value, WireError>>>,
    calls: Mutex<Vec<(String, String, Value)>>,
}

impl Vault {
    /// Approvals carries grants and entry statements, and the vault accepts
    /// `client_features`.
    pub fn fleet() -> Arc<Self> {
        Self::with(
            &[
                "consent/v1",
                crate::flow_grant::FLOW_INSTALL_GRANTS_V1,
                crate::core_consent::ENTRY_STATEMENT_CARDS,
            ],
            &[crate::flow_grant::VAULT_FLOW_APPROVAL_CLIENT_FEATURES],
        )
    }

    pub fn with(cingulate: &[&str], claustrum: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            catalog: json!({"modules":[
                {"module_id":"cingulate","capabilities":{"provides":cingulate}},
                {"module_id":"claustrum","capabilities":{"provides":claustrum}}]}),
            replies: Mutex::new(VecDeque::new()),
            calls: Mutex::new(Vec::new()),
        })
    }

    /// A consent reader that knows this computer as [`MACHINE_ID`].
    pub fn consent(self: &Arc<Self>) -> CoreConsent {
        let consent = CoreConsent::new(self.clone());
        consent.set_machine_id(MACHINE_ID);
        consent
    }

    pub fn calls(&self) -> Vec<(String, String, Value)> {
        self.calls.lock().unwrap().clone()
    }

    /// Answers `call` with its recorded reply and prepares it.
    pub fn prepare(
        &self,
        consent: &CoreConsent,
        call: &Call,
    ) -> Result<PreparedStatement, ConsentError> {
        self.answer(Ok(call.reply.clone()));
        consent.prepare_install_statement(&call.flow, &call.secret, call.connect_ref.as_deref())
    }

    pub fn answer(&self, reply: Result<Value, WireError>) {
        self.replies.lock().unwrap().push_back(reply);
    }
}

impl Transport for Vault {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(self.catalog.clone())
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        CatalogSnapshot::from_value(self.catalog.clone()).ok()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool call")
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), op.into(), params));
        match (module, op) {
            ("claustrum", "secret.request_flow_approval") => self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("a queued vault reply"),
            ("cingulate", "consent.request") => Ok(json!({"elicitation_id":"el-grant"})),
            _ => panic!("unexpected management call {module}:{op}"),
        }
    }
}
