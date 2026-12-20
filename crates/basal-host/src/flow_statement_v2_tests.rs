use super::{
    ENTRY_STATEMENT_CARDS, FLEET_STATEMENT_CARDS, SECRET_CARD_UNSUPPORTED, decode_flow_statement,
};
use crate::consent::{ConsentError, PreparedStatement};
use crate::flow_grant::FLOW_INSTALL_GRANTS_V1;
use crate::test_support::flow_grant_vectors::{
    CONNECT_FLOW_V21_CASES, CONNECT_FLOW_V21_MACHINE_ID, Call, Vault, card_entry, recorded_call,
};
use crate::transport::WireError;
use crate::{Consent, InstallCard};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const CASES: &str =
    include_str!("../../../test-vectors/claustrum-connect-flow-v2-pretag/cases.json");
const SUMS: &str =
    include_str!("../../../test-vectors/claustrum-connect-flow-v2-pretag/SHA256SUMS");
const V21_SUMS: &str =
    include_str!("../../../test-vectors/claustrum-connect-flow-v2.1-pretag/SHA256SUMS");
const MACHINE_ID: &str = "0000000000000000000000000000000a";

fn recordings() -> Value {
    serde_json::from_str(CASES).unwrap()
}

fn flow_calls(case: &Value) -> Vec<Call> {
    case["calls"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "secret.request_flow_approval")
        .map(recorded_call)
        .collect()
}

#[test]
fn pinned_files_are_the_recorded_bytes() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS.as_bytes())),
        "095e9e1253cc64c28b629f8a3924cf45100c08cac44c99c8efcf10cb8482aac8"
    );
    assert_eq!(
        SUMS,
        format!("{:x}  cases.json\n", Sha256::digest(CASES.as_bytes()))
    );
}

#[test]
fn recorded_flow_approval_replies_replay() {
    replay_flow_approval_replies(&recordings(), MACHINE_ID);
}

#[test]
fn v21_pinned_files_are_the_recorded_bytes() {
    assert_eq!(
        format!("{:x}", Sha256::digest(V21_SUMS.as_bytes())),
        "81aa4e1f0ea3e628dfbc6b756bc9f06aff800374fa0ab20619a311702062a22e"
    );
    assert_eq!(
        V21_SUMS,
        format!(
            "{:x}  cases.json\n",
            Sha256::digest(CONNECT_FLOW_V21_CASES.as_bytes())
        )
    );
}

#[test]
fn v21_recorded_flow_approval_replies_replay() {
    let recordings: Value = serde_json::from_str(CONNECT_FLOW_V21_CASES).unwrap();
    replay_flow_approval_replies(&recordings, CONNECT_FLOW_V21_MACHINE_ID);
}

fn replay_flow_approval_replies(recordings: &Value, machine_id: &str) {
    let cases = recordings["cases"].as_array().unwrap();
    let expected = [
        ("connection-item", 1),
        ("declared-connection-only", 1),
        ("mixed-flow-and-connection-batch", 2),
        ("registered-key-refused", 0),
        ("consent-key-granted", 0),
        ("v1-superseded-after-switch", 1),
        ("home-v1-registered-key-granted", 1),
        ("home-connection-v2-refused", 1),
        ("trusted-desktop-unsigned-granted", 1),
        ("fleet-bound-credential-v2-granted", 2),
        ("home-credential-v2-refused", 2),
        ("paired-desktop-consent-key-granted", 1),
        ("desktop-mixed-install-partial-outcome", 2),
    ];
    assert_eq!(cases.len(), expected.len());
    for (case, (name, count)) in cases.iter().zip(expected) {
        assert_eq!(case["case"], name);
        let calls = flow_calls(case);
        assert_eq!(calls.len(), count, "{name}");
        let Some(first) = calls.first() else {
            // These cases only answer an existing request with secret.approve.
            continue;
        };
        let vault = if first.request.get("client_features").is_some() {
            Vault::fleet()
        } else {
            Vault::with(&["consent/v1", ENTRY_STATEMENT_CARDS], &[])
        };
        let consent = vault.consent();
        consent.set_machine_id(machine_id);
        let mut entries = Vec::new();
        for (index, call) in calls.iter().enumerate() {
            let prepared = vault
                .prepare(&consent, call)
                .unwrap_or_else(|error| panic!("{name} reply {index}: {error:?}"));
            let reply = &call.reply;
            let is_statement = reply.get("statement_b64url").is_some();
            assert_eq!(
                prepared.requires_entry_card, is_statement,
                "{name} reply {index}"
            );
            let expiry = if is_statement {
                "expires_at_ms"
            } else {
                "deliver_until_ms"
            };
            assert_eq!(
                prepared.expires_at_ms,
                reply[expiry].as_i64().unwrap(),
                "{name} reply {index}"
            );
            let mut entry = serde_json::to_value(&prepared.carried).unwrap();
            entry["request_id"] = json!(prepared.request_id);
            assert_eq!(entry, card_entry(reply), "{name} reply {index}");
            entries.push(entry);
        }
        let sent: Vec<_> = calls
            .iter()
            .map(|call| {
                (
                    "claustrum".into(),
                    "secret.request_flow_approval".into(),
                    call.request.clone(),
                )
            })
            .collect();
        assert_eq!(vault.calls(), sent, "{name}: requests to the vault");
        if name == "mixed-flow-and-connection-batch" {
            check_mixed_filing(entries);
        }
    }
}

fn check_mixed_filing(entries: Vec<Value>) {
    let request = json!({"kind":"flow_install","flow_install":{"secrets":entries}});
    let card = InstallCard {
        card_id: "card".into(),
        flow_id: "daily-fetch".into(),
        version: 7,
        fields: json!({}),
    };
    for (provides, refused) in [
        (
            &[
                "consent/v1",
                FLOW_INSTALL_GRANTS_V1,
                ENTRY_STATEMENT_CARDS,
                FLEET_STATEMENT_CARDS,
            ][..],
            None,
        ),
        (
            &["consent/v1", FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS][..],
            Some("Approvals can't show fleet statements on install cards yet"),
        ),
        (
            &["consent/v1", FLOW_INSTALL_GRANTS_V1, FLEET_STATEMENT_CARDS][..],
            Some("Approvals can't show this kind of key approval yet"),
        ),
        (
            &["consent/v1", ENTRY_STATEMENT_CARDS, FLEET_STATEMENT_CARDS][..],
            Some("Approvals can't show this kind of key approval yet"),
        ),
    ] {
        let approvals = Vault::with(provides, &[]);
        let result = approvals
            .consent()
            .file_install("cingulate", &request, &card);
        if let Some(message) = refused {
            assert_eq!(
                result,
                Err(WireError::Refused {
                    code: SECRET_CARD_UNSUPPORTED.into(),
                    message: message.into()
                })
            );
            assert!(
                approvals.calls().is_empty(),
                "{provides:?}: nothing is sent"
            );
        } else {
            assert_eq!(result.unwrap(), "el-grant");
            assert_eq!(
                approvals.calls(),
                [(
                    "cingulate".into(),
                    "consent.request".into(),
                    request.clone()
                )]
            );
        }
    }
}

fn statement_examples() -> [(&'static str, Call, Value); 4] {
    let recordings = recordings();
    let cases = recordings["cases"].as_array().unwrap();
    let calls = |name| flow_calls(cases.iter().find(|case| case["case"] == name).unwrap());
    let decode = |call: &Call| {
        decode_flow_statement(call.reply["statement_b64url"].as_str().unwrap()).unwrap()
    };
    let connect = calls("connection-item").remove(0);
    let connection = decode(&connect);
    let bound = calls("fleet-bound-credential-v2-granted").remove(1);
    let credential = decode(&bound);
    let mut provider = bound.clone();
    provider.connect_ref = None;
    let mut exact = provider.clone();
    exact.secret.as_object_mut().unwrap().remove("provider");
    exact.secret["credential"] = credential["credential"]["id"].clone();
    exact.secret["name"] = credential["credential"]["name"].clone();
    [
        ("connect", connect, connection),
        ("bound connect", bound, credential.clone()),
        ("provider without connect ref", provider, credential.clone()),
        ("exact credential", exact, credential),
    ]
}

fn prepare_statement(call: &Call, statement: &Value) -> Result<PreparedStatement, ConsentError> {
    let mut call = call.clone();
    call.reply["statement_b64url"] = json!(URL_SAFE_NO_PAD.encode(statement.to_string()));
    let vault = Vault::fleet();
    vault.prepare(&vault.consent(), &call)
}

fn assert_mismatch(result: Result<PreparedStatement, ConsentError>, label: &str) {
    assert_eq!(
        result,
        Err(ConsentError::Secret {
            code: "secret_statement_mismatch".into(),
            retryable: false,
            vault_message: None,
            vault_detail: None,
        }),
        "{label}"
    );
}

#[test]
fn entry_statement_versions_require_the_matching_mode() {
    for (label, call, statement) in statement_examples() {
        let kind = statement["v"]
            .as_str()
            .unwrap()
            .strip_suffix("/v2")
            .unwrap();
        for (version, mode, accepted) in [
            ("v2", Some(json!("fleet")), true),
            ("v2", None, false),
            ("v2", Some(json!("home")), false),
            ("v2", Some(Value::Null), false),
            ("v1", Some(json!("fleet")), false),
            ("v1", Some(Value::Null), false),
            ("v1", None, true),
        ] {
            let mut statement = statement.clone();
            statement["v"] = json!(format!("{kind}/{version}"));
            let context = format!("{label}, {version}, mode {mode:?}");
            if let Some(mode) = mode {
                statement["mode"] = mode;
            } else {
                statement.as_object_mut().unwrap().remove("mode");
            }
            let result = prepare_statement(&call, &statement);
            if accepted {
                let prepared = result.unwrap_or_else(|error| panic!("{context}: {error:?}"));
                assert!(prepared.requires_entry_card, "{context}");
                assert_eq!(
                    prepared.requires_fleet_statement_card,
                    version == "v2",
                    "{context}"
                );
                assert_eq!(
                    prepared.statement_b64url(),
                    Some(URL_SAFE_NO_PAD.encode(statement.to_string()).as_str()),
                    "{context}"
                );
            } else {
                assert_mismatch(result, &context);
            }
        }
    }
}

#[test]
fn v2_entry_statements_still_check_the_request_binding() {
    for (label, call, statement) in statement_examples() {
        let selector_fields: &[&str] = if statement.get("connect").is_some() {
            &["/connect/connect_ref", "/connect/provider", "/connect/name"]
        } else {
            &["/credential/id", "/credential/name"]
        };
        for field in selector_fields.iter().copied().chain([
            "/flow/code_hash",
            "/request_id",
            "/use/host",
            "/use/path_prefix",
            "/use/methods/0",
            "/use/location",
        ]) {
            let mut statement = statement.clone();
            let value = if field == "/credential/id" && label != "exact credential" {
                ""
            } else {
                "not-matching"
            };
            *statement.pointer_mut(field).unwrap() = json!(value);
            assert_mismatch(
                prepare_statement(&call, &statement),
                &format!("{label} {field}"),
            );
        }
    }
}
