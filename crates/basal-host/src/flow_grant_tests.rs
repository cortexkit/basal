use crate::consent::{CarriedApproval, ConsentError, PreparedStatement, VaultGrant};
use crate::core_consent::{ENTRY_STATEMENT_CARDS, SECRET_CARD_UNSUPPORTED};
use crate::flow_grant::{
    CLIENT_FEATURE_REQUIRED, FLOW_INSTALL_GRANTS_FEATURE, FLOW_INSTALL_GRANTS_V1,
    VAULT_FLOW_APPROVAL_CLIENT_FEATURES,
};
use crate::test_support::flow_grant_vectors::{Call, Vault, calls, case};
use crate::transport::WireError;
use crate::{Consent, InstallCard};
use serde_json::{Value, json};

#[path = "flow_grant_v11_tests.rs"]
mod v11;

#[test]
fn recorded_vault_path_rules() {
    for file in [
        include_str!("../../../test-vectors/vault-flow-grant-paths-v1/vault-060.json"),
        include_str!("../../../test-vectors/vault-flow-grant-paths-v1/vault-070.json"),
    ] {
        let cases: Vec<Value> = serde_json::from_str(file).unwrap();
        assert_eq!(cases.len(), 5);
        let names = ["all", "exact", "child", "narrow", "sibling"];
        for (case, expected) in cases.iter().zip(names) {
            assert_eq!(case["case"], expected);
            let vault = Vault::fleet();
            let consent = vault.consent();
            let flow = json!({"flow_id":"release watcher", "version":3,
                "code_hash":"0a".repeat(32),"install_id":"install-one"});
            let secret = json!({"name":"mango-key","target":case["target"],"methods":["GET"]});
            vault.answer(Ok(case["reply"].clone()));
            let result = consent.prepare_install_statement(&flow, &secret, None);
            match expected {
                "all" | "exact" => {
                    let CarriedApproval::Grant { grant } = result.unwrap().carried else {
                        panic!("expected a grant for {expected}");
                    };
                    assert_eq!(
                        grant.payload_b64url,
                        case["reply"]["grant"]["payload_b64url"]
                    );
                    assert_eq!(grant.record_b64url, case["reply"]["grant"]["record_b64url"]);
                }
                "child" | "narrow" => assert_eq!(refusal(result).0, "secret_statement_mismatch"),
                "sibling" => assert_eq!(refusal(result).0, "not_found"),
                _ => unreachable!(),
            }
            assert_eq!(vault_requests(&vault)[0]["target"], case["target"]);
        }
    }
}

fn vault_requests(vault: &Vault) -> Vec<Value> {
    vault
        .calls()
        .into_iter()
        .map(|(module, op, params)| {
            assert_eq!(
                (module.as_str(), op.as_str()),
                ("claustrum", "secret.request_flow_approval"),
                "only the vault is asked"
            );
            params
        })
        .collect()
}

fn refusal(result: Result<PreparedStatement, ConsentError>) -> (String, String) {
    match result {
        Err(ConsentError::Secret {
            code,
            retryable: false,
            vault_message,
            ..
        }) => (code, vault_message.unwrap_or_default()),
        other => panic!("expected a non-retryable secret refusal, got {other:?}"),
    }
}

/// The good cases' grants come out byte for byte as the vault sent them, and
/// every request is exactly the recorded one.
#[test]
fn recorded_grants_are_read_from_the_vault_replies() {
    for name in ["one-key", "two-keys", "saved-key-plus-connection"] {
        let case = case(name);
        let vault = Vault::fleet();
        let consent = vault.consent();
        let calls = calls(&case);
        for call in &calls {
            let prepared = vault.prepare(&consent, call).unwrap_or_else(|error| {
                panic!("{name}: {} refused: {error:?}", call.request["name"])
            });
            assert_eq!(prepared.request_id, call.reply["request_id"], "{name}");
            if let Some(grant) = call.reply.get("grant") {
                assert_eq!(
                    prepared.carried,
                    CarriedApproval::Grant {
                        grant: VaultGrant {
                            record_b64url: grant["record_b64url"].as_str().unwrap().into(),
                            payload_b64url: grant["payload_b64url"].as_str().unwrap().into(),
                        }
                    },
                    "{name}"
                );
                assert_eq!(
                    prepared.expires_at_ms,
                    call.reply["deliver_until_ms"].as_i64().unwrap()
                );
                assert!(!prepared.requires_entry_card);
            } else {
                assert_eq!(
                    prepared.statement_b64url(),
                    call.reply["statement_b64url"].as_str(),
                    "{name}"
                );
                assert!(prepared.requires_entry_card);
            }
        }
        let requests = vault_requests(&vault);
        let expected: Vec<_> = calls.iter().map(|call| call.request.clone()).collect();
        assert_eq!(requests, expected, "{name}");
    }
}

/// The vault may refuse in the reply body instead of with a wire refusal.
/// A code Automations doesn't know is still the vault's refusal, with its
/// message and detail, not an unreadable statement.
#[test]
fn an_in_body_vault_error_is_read_as_its_refusal() {
    let call = calls(&case("one-key")).remove(0);
    for (class, detail, retryable) in [
        (Some("permanent"), Some(json!({"why": "smoke"})), false),
        (Some("transient"), None, true),
        (None, None, true),
    ] {
        let mut error = json!({"code": "vault_on_fire", "message": "the vault is on fire"});
        if let Some(class) = class {
            error["class"] = json!(class);
        }
        if let Some(detail) = &detail {
            error["detail"] = detail.clone();
        }
        let vault = Vault::fleet();
        vault.answer(Ok(json!({ "error": error })));
        let result = vault
            .consent()
            .prepare_install_statement(&call.flow, &call.secret, None);
        assert_eq!(
            result,
            Err(ConsentError::Secret {
                code: "vault_on_fire".into(),
                retryable,
                vault_message: Some("the vault is on fire".into()),
                vault_detail: detail,
            }),
            "{class:?}"
        );
        assert_eq!(vault_requests(&vault).len(), 1, "nothing is filed");
    }
}

/// The vault's own refusals, in the in-body form it sends them (no message),
/// keep each code's meaning, and their class decides whether they are retried.
#[test]
fn the_vaults_in_body_refusals_keep_their_meaning() {
    let named = calls(&case("one-key")).remove(0);
    let connect = calls(&case("saved-key-plus-connection")).remove(1);
    let candidates = json!([{"id": "apikey:openai", "label": null},
        {"id": "apikey:openai:work", "label": "work"}]);
    let cases = [
        (
            "client_feature_required",
            &named,
            json!({"class": "permanent", "code": "client_feature_required",
                "detail": {"feature": FLOW_INSTALL_GRANTS_FEATURE}}),
            SECRET_CARD_UNSUPPORTED,
            false,
        ),
        (
            "grant_conflict",
            &named,
            json!({"class": "permanent", "code": "grant_conflict"}),
            "grant_conflict",
            false,
        ),
        (
            "grant_conflict, transient",
            &named,
            json!({"class": "transient", "code": "grant_conflict"}),
            "grant_conflict",
            true,
        ),
        (
            "not_found, transient",
            &named,
            json!({"class": "transient", "code": "not_found"}),
            "not_found",
            true,
        ),
        (
            "entry_choice_required",
            &named,
            json!({"class": "permanent", "code": "entry_choice_required",
                "candidates": candidates}),
            "entry_choice_required",
            false,
        ),
        (
            "entry_choice_required, connect",
            &connect,
            json!({"class": "permanent", "code": "entry_choice_required",
                "candidates": candidates}),
            "secret_vault_choice_required",
            false,
        ),
        (
            "needs_connect",
            &connect,
            json!({"class": "permanent", "code": "needs_connect", "provider": "anthropic"}),
            "needs_connect",
            false,
        ),
    ];
    for (label, call, error, code, retryable) in cases {
        let vault = Vault::fleet();
        vault.answer(Ok(json!({ "error": error })));
        let connect_ref = if label == "needs_connect" {
            // The vault asks for a connection when a provider request names
            // no key to connect.
            None
        } else {
            call.connect_ref.as_deref()
        };
        let result =
            vault
                .consent()
                .prepare_install_statement(&call.flow, &call.secret, connect_ref);
        match result {
            Err(ConsentError::Secret {
                code: read,
                retryable: read_retryable,
                ..
            }) => assert_eq!(
                (read.as_str(), read_retryable),
                (code, retryable),
                "{label}"
            ),
            other => panic!("{label}: expected the vault's refusal, got {other:?}"),
        }
        assert_eq!(vault_requests(&vault).len(), 1, "{label}: nothing is filed");
    }
}

#[test]
fn binding_mismatch_is_refused() {
    let vault = Vault::fleet();
    let consent = vault.consent();
    let [call] = calls(&case("binding-mismatch")).try_into().unwrap();
    let (code, message) = refusal(vault.prepare(&consent, &call));
    assert_eq!(code, "secret_statement_mismatch");
    assert!(
        message.contains("binding.methods differs from the grant row's methods"),
        "{message}"
    );
    assert_eq!(vault_requests(&vault).len(), 1, "nothing is filed");
}

/// One rejected case per check, each made by editing one member of a good case.
#[test]
fn each_mismatch_refuses_the_grant() {
    type Edit = fn(&mut Call);
    type Case = (&'static str, fn() -> Call, Edit, &'static str);
    let one_key = || calls(&case("one-key")).remove(0);
    let site_login = || calls(&case("two-keys")).remove(1);
    let saved_key = || calls(&case("saved-key-plus-connection")).remove(0);
    let cases: [Case; 13] = [
        (
            "binding holder",
            one_key,
            |call| call.reply["binding"]["holder"]["install_id"] = json!("install-B"),
            "binding.holder differs",
        ),
        (
            "asked holder",
            one_key,
            |call| call.flow["version"] = json!(8),
            "not held by this automation version",
        ),
        (
            "binding destination",
            one_key,
            |call| {
                call.reply["binding"]["destination"]["use"]["path_prefix"] = json!("/v2");
            },
            "binding.destination differs",
        ),
        (
            "declared host",
            one_key,
            |call| call.secret["target"]["host"] = json!("api.other.test"),
            "not the manifest's declared target",
        ),
        (
            "declared path",
            one_key,
            |call| call.secret["target"]["path"] = json!("/v2"),
            "not the manifest's declared target",
        ),
        (
            "declared origin",
            site_login,
            |call| call.secret["target"]["origin"] = json!("https://other.example.test"),
            "not the manifest's declared target",
        ),
        (
            "declared methods",
            one_key,
            |call| call.secret["methods"] = json!(["GET", "POST"]),
            "not the manifest's declared methods",
        ),
        (
            "binding methods",
            one_key,
            |call| call.reply["binding"]["methods"] = json!(["POST"]),
            "binding.methods differs",
        ),
        (
            "binding name",
            one_key,
            |call| call.reply["binding"]["name"] = json!("other-key"),
            "binding.name differs",
        ),
        (
            "binding credential",
            saved_key,
            |call| call.reply["binding"]["credential"] = json!("apikey:openai:work"),
            "binding.credential differs",
        ),
        (
            "binding provider",
            saved_key,
            |call| {
                call.reply["binding"]
                    .as_object_mut()
                    .unwrap()
                    .remove("provider");
            },
            "names no provider",
        ),
        (
            "saved key on a named secret",
            one_key,
            |call| call.reply["binding"]["credential"] = json!("apikey:openai"),
            "names a saved key",
        ),
        (
            "deliver_until_ms",
            one_key,
            |call| call.reply["deliver_until_ms"] = json!(1_800_086_400_001_i64),
            "deliver_until_ms differs",
        ),
    ];
    for (label, call, edit, reason) in cases {
        let vault = Vault::fleet();
        let consent = vault.consent();
        let mut call = call();
        let control = Vault::fleet();
        assert!(
            control.prepare(&control.consent(), &call).is_ok(),
            "{label}: the unedited case is accepted"
        );
        edit(&mut call);
        let (code, message) = refusal(vault.prepare(&consent, &call));
        assert_eq!(code, "secret_statement_mismatch", "{label}");
        assert!(message.contains(reason), "{label}: {message}");
    }
}

#[test]
fn only_a_named_whole_site_key_accepts_the_vaults_empty_prefix() {
    let mut secret = json!({"name":"test-key", "methods":["GET"],
        "target":{"scheme":"https","host":"example.com","path":"/"}});
    let mut destination = json!({"kind":"agent_api_key","use":{
        "host":"example.com","location":"authorization_bearer","path_prefix":""}});
    let check = crate::flow_grant::check_destination;
    assert_eq!(check(&destination, &secret), Ok(()));
    for selector in ["provider", "credential"] {
        let mut other = secret.clone();
        other[selector] = json!("other");
        assert!(check(&destination, &other).is_err());
    }
    secret["target"]["path"] = json!("/v1");
    assert!(check(&destination, &secret).is_err());
    destination["use"]["path_prefix"] = json!("/");
    assert!(check(&destination, &secret).is_err());
    secret["target"]["path"] = json!("/");
    assert_eq!(check(&destination, &secret), Ok(()));
    for malformed in [Value::Null, json!(false), json!(" "), json!("/v1")] {
        destination["use"]["path_prefix"] = malformed;
        assert!(check(&destination, &secret).is_err());
    }
    destination["use"]
        .as_object_mut()
        .unwrap()
        .remove("path_prefix");
    assert!(check(&destination, &secret).is_err());
}

/// Without its port the row would look like the manifest's target, and the
/// person would be asked for a key that no request can carry.
#[test]
fn a_row_for_another_port_is_refused() {
    let secret = json!({"target":{"host":"api.example.test","path":"/v1"}});
    let mut destination = json!({"kind":"agent_api_key","use":{"host":"api.example.test",
        "path_prefix":"/v1","methods":["GET"],"location":"header:x-api-key"}});
    let check = |destination: &Value| crate::flow_grant::check_destination(destination, &secret);
    assert_eq!(check(&destination), Ok(()));
    destination["use"]["port"] = json!(8443);
    assert_eq!(
        check(&destination),
        Err("the key may only be sent to api.example.test:8443, and automations reach websites on port 443 only".into())
    );
}

#[test]
fn another_computer_is_refused() {
    let vault = Vault::fleet();
    let consent = vault.consent();
    consent.set_machine_id("feedface100000000000000000000000");
    let call = calls(&case("one-key")).remove(0);
    let (code, message) = refusal(vault.prepare(&consent, &call));
    assert_eq!(code, "secret_statement_mismatch");
    assert!(message.contains("on this computer"), "{message}");
}

#[test]
fn a_grant_is_refused_until_the_machine_id_is_known() {
    let vault = Vault::fleet();
    let consent = crate::core_consent::CoreConsent::new(vault.clone());
    let call = calls(&case("one-key")).remove(0);
    assert!(matches!(
        vault.prepare(&consent, &call),
        Err(ConsentError::Unavailable(message)) if message.contains("machine ID")
    ));
}

/// Without both capabilities, the request omits `client_features`, and a grant
/// reply or a `client_feature_required` refusal is refused as unsupported.
#[test]
fn grants_are_asked_for_only_when_approvals_and_the_vault_both_list_them() {
    let cingulate = ["consent/v1", FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS];
    let claustrum = [VAULT_FLOW_APPROVAL_CLIENT_FEATURES];
    for (cingulate, claustrum) in [
        (&cingulate[..], &[][..]),
        (&["consent/v1", ENTRY_STATEMENT_CARDS][..], &claustrum[..]),
    ] {
        let call = calls(&case("one-key")).remove(0);
        let mut expected = call.request.clone();
        expected.as_object_mut().unwrap().remove("client_features");

        let vault = Vault::with(cingulate, claustrum);
        let (code, _) = refusal(vault.prepare(&vault.consent(), &call));
        assert_eq!(code, SECRET_CARD_UNSUPPORTED);
        assert_eq!(vault_requests(&vault), [expected.clone()]);

        let vault = Vault::with(cingulate, claustrum);
        vault.answer(Err(WireError::Refused {
            code: CLIENT_FEATURE_REQUIRED.into(),
            message: "this vault needs flow-install-grants".into(),
        }));
        let (code, message) = refusal(vault.consent().prepare_install_statement(
            &call.flow,
            &call.secret,
            None,
        ));
        assert_eq!(code, SECRET_CARD_UNSUPPORTED);
        assert_eq!(message, "this vault needs flow-install-grants");
        assert_eq!(vault_requests(&vault), [expected]);
    }
    let vault = Vault::fleet();
    vault
        .prepare(&vault.consent(), &calls(&case("one-key"))[0])
        .unwrap();
    assert_eq!(
        vault_requests(&vault)[0]["client_features"],
        json!([FLOW_INSTALL_GRANTS_FEATURE])
    );
}

/// A stored request is checked again when it is sent: a grant needs
/// Approvals' grant support, and a card mixing grants and statements also
/// needs entry-statement support.
#[test]
fn a_stored_grant_card_is_sent_only_to_approvals_that_can_carry_it() {
    let grant = json!({"request_id":"r1","grant":{"record_b64url":"e30","payload_b64url":"e30"}});
    let statement = json!({"request_id":"r2","statement_b64url":"e30"});
    let card = InstallCard {
        card_id: "card".into(),
        flow_id: "daily-fetch".into(),
        version: 7,
        fields: json!({}),
    };
    for (provides, secrets, sent) in [
        (vec![FLOW_INSTALL_GRANTS_V1], vec![grant.clone()], true),
        (vec![], vec![grant.clone()], false),
        (vec![ENTRY_STATEMENT_CARDS], vec![grant.clone()], false),
        (
            vec![FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS],
            vec![grant.clone(), statement.clone()],
            true,
        ),
        (
            vec![FLOW_INSTALL_GRANTS_V1],
            vec![grant.clone(), statement.clone()],
            false,
        ),
    ] {
        let mut cingulate = vec!["consent/v1"];
        cingulate.extend(&provides);
        let vault = Vault::with(&cingulate, &[]);
        let request = json!({"kind":"flow_install","flow_install":{"secrets":secrets.clone()}});
        let result = vault.consent().file_install("cingulate", &request, &card);
        if sent {
            assert_eq!(result.unwrap(), "el-grant", "{provides:?} {secrets:?}");
        } else {
            assert!(
                matches!(&result, Err(WireError::Refused { code, .. }) if code == SECRET_CARD_UNSUPPORTED),
                "{provides:?} {secrets:?}: {result:?}"
            );
            assert!(vault.calls().is_empty(), "nothing is sent");
        }
    }
}

#[test]
fn a_grant_entry_serializes_as_approvals_reads_it() {
    let prepared = PreparedStatement {
        request_id: "r1".into(),
        carried: CarriedApproval::Grant {
            grant: VaultGrant {
                record_b64url: "rec".into(),
                payload_b64url: "pay".into(),
            },
        },
        expires_at_ms: 5,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: None,
    };
    assert_eq!(
        serde_json::to_value(&prepared).unwrap(),
        json!({"request_id":"r1","grant":{"record_b64url":"rec","payload_b64url":"pay"},"expires_at_ms":5})
    );
}

/// The vault owner's fleet-readers recordings of
/// `secret.request_flow_approval`, replayed through [`crate::core_consent::CoreConsent`]
/// with every request and reply exactly as recorded.
mod fleet_readers {
    use super::*;
    use crate::test_support::flow_grant_vectors::{
        FLEET_READER_REQUESTS, FLEET_READER_SUMS, card_entry, fleet_reader_case, recorded_call,
    };
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::sync::Arc;

    const CASES: [(&str, &str); 7] = [
        ("declared", "fleet"),
        ("undeclared-refused", "fleet"),
        ("connection-item", "fleet"),
        ("connection-item", "forwarded"),
        ("declared-connection-only", "fleet"),
        ("member-present", "forwarded"),
        ("mixed-flow-and-connection-batch", "fleet"),
    ];

    /// The case's `secret.request_flow_approval` calls, leaving out the
    /// phone's `secret.approve`.
    fn flow_calls(case: &Value) -> Vec<Call> {
        case["calls"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "secret.request_flow_approval")
            .map(recorded_call)
            .collect()
    }

    /// Daemons whose capabilities match a recorded request: when it names
    /// `client_features`, both Approvals and the vault list grants; when it
    /// doesn't, either or both of them leave grants out.
    pub(super) fn matching_daemons(declared: bool) -> Vec<(&'static str, Arc<Vault>)> {
        if declared {
            return vec![("both list grants", Vault::fleet())];
        }
        vec![
            (
                "Approvals lists no grants",
                Vault::with(
                    &["consent/v1", ENTRY_STATEMENT_CARDS],
                    &[VAULT_FLOW_APPROVAL_CLIENT_FEATURES],
                ),
            ),
            (
                "the vault lists no grants",
                Vault::with(
                    &["consent/v1", FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS],
                    &[],
                ),
            ),
            (
                "neither lists grants",
                Vault::with(&["consent/v1", ENTRY_STATEMENT_CARDS], &[]),
            ),
        ]
    }

    /// `text` with the whitespace outside JSON strings removed.
    fn compact(text: &str) -> String {
        let (mut out, mut in_string, mut escaped) = (String::new(), false, false);
        for c in text.chars() {
            if in_string {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    in_string = false;
                }
            } else if c == '"' {
                in_string = true;
            } else if c.is_ascii_whitespace() {
                continue;
            }
            out.push(c);
        }
        out
    }

    /// The copy is the vault owner's file byte for byte, and its bytes are
    /// serde_json's own serialization of what they hold, pretty-printed. So
    /// comparing serde_json's bytes for a sent request with its bytes for the
    /// recorded one compares the members, their order and every value with
    /// the recording as written.
    #[test]
    fn fleet_reader_recordings_are_the_shipped_bytes() {
        use sha2::{Digest, Sha256};
        let digest: String = Sha256::digest(FLEET_READER_REQUESTS.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert!(
            FLEET_READER_SUMS
                .lines()
                .any(|line| line == format!("{digest}  flow-requests.json")),
            "flow-requests.json hashes to {digest}, which SHA256SUMS does not list"
        );
        let parsed: Value = serde_json::from_str(FLEET_READER_REQUESTS).unwrap();
        assert_eq!(
            compact(FLEET_READER_REQUESTS),
            serde_json::to_string(&parsed).unwrap()
        );
    }

    /// Checks what Automations read from `call`'s recorded reply.
    pub(super) fn check_reading(
        label: &str,
        call: &Call,
        result: Result<PreparedStatement, ConsentError>,
    ) -> Option<PreparedStatement> {
        let reply = &call.reply;
        if let Some(grant) = reply.get("grant") {
            let prepared = result.unwrap_or_else(|error| panic!("{label}: refused: {error:?}"));
            assert_eq!(prepared.request_id, reply["request_id"], "{label}");
            assert_eq!(
                prepared.carried,
                CarriedApproval::Grant {
                    grant: VaultGrant {
                        record_b64url: grant["record_b64url"].as_str().unwrap().into(),
                        payload_b64url: grant["payload_b64url"].as_str().unwrap().into(),
                    }
                },
                "{label}"
            );
            assert_eq!(
                prepared.expires_at_ms,
                reply["deliver_until_ms"].as_i64().unwrap(),
                "{label}"
            );
            assert!(!prepared.requires_entry_card, "{label}");
            assert!(!prepared.requires_fleet_statement_card, "{label}");
            Some(prepared)
        } else if let Some(encoded) = reply["statement_b64url"].as_str() {
            let prepared = result.unwrap_or_else(|error| panic!("{label}: refused: {error:?}"));
            assert_eq!(prepared.request_id, reply["request_id"], "{label}");
            assert_eq!(prepared.statement_b64url(), Some(encoded), "{label}");
            assert_eq!(
                prepared.expires_at_ms,
                reply["expires_at_ms"].as_i64().unwrap(),
                "{label}"
            );
            let statement: Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).unwrap()).unwrap();
            let (entry_card, fleet_card) = match statement["v"].as_str() {
                Some("ck-secret-flow-connect-statement/v2") => (true, true),
                Some("ck-secret-flow-connect-statement/v1") => (true, false),
                Some("ck-secret-flow-statement/v1") => (false, false),
                other => panic!("{label}: unexpected statement {other:?}"),
            };
            assert_eq!(prepared.requires_entry_card, entry_card, "{label}");
            assert_eq!(
                prepared.requires_fleet_statement_card, fleet_card,
                "{label}"
            );
            Some(prepared)
        } else {
            assert_eq!(reply["error"]["code"], CLIENT_FEATURE_REQUIRED, "{label}");
            assert_eq!(
                reply["error"]["detail"]["feature"], FLOW_INSTALL_GRANTS_FEATURE,
                "{label}"
            );
            let (code, _) = refusal(result);
            assert_eq!(code, SECRET_CARD_UNSUPPORTED, "{label}");
            None
        }
    }

    /// Each recorded request is the exact request Automations sends under the
    /// matching capabilities, and each recorded reply is read as the vault
    /// meant it. The vault's replies are fed as the recorded `result` of the
    /// management call.
    #[test]
    fn fleet_reader_requests_and_replies_replay_through_core_consent() {
        for (name, mode) in CASES {
            let calls = flow_calls(&fleet_reader_case(name, mode));
            let declared = calls[0].request.get("client_features").is_some();
            assert!(
                calls
                    .iter()
                    .all(|call| call.request.get("client_features").is_some() == declared),
                "{name} ({mode}): every call of one install declares the same features"
            );
            for (daemon, vault) in matching_daemons(declared) {
                let consent = vault.consent();
                for (index, call) in calls.iter().enumerate() {
                    let label = format!("{name} ({mode}), call {index}, {daemon}");
                    let result = vault.prepare(&consent, call);
                    let sent = vault_requests(&vault)
                        .pop()
                        .unwrap_or_else(|| panic!("{label}: nothing was sent"));
                    let sent_bytes = serde_json::to_string(&sent).unwrap();
                    let recorded_bytes = serde_json::to_string(&call.request).unwrap();
                    assert_eq!(
                        sent_bytes, recorded_bytes,
                        "{label}: Automations' request (left) differs from the recorded request (right)"
                    );
                    if call.connect_ref.is_some() {
                        assert_eq!(sent["name"], sent["provider"], "{label}");
                    }
                    let _ = check_reading(&label, call, result);
                }
                // Only the vault was asked: nothing was filed with Approvals.
                assert_eq!(
                    vault_requests(&vault).len(),
                    calls.len(),
                    "{name} ({mode}), {daemon}"
                );
            }
        }
    }

    /// The mixed batch's card carries the saved key's grant and the
    /// connection's statement, so it is sent only to Approvals that read both
    /// grants and entry statements. The phone's recorded approval answers the
    /// card's statement.
    #[test]
    fn fleet_reader_mixed_batch_card_carries_a_grant_and_a_statement() {
        let case = fleet_reader_case("mixed-flow-and-connection-batch", "fleet");
        let calls = flow_calls(&case);
        let vault = Vault::fleet();
        let consent = vault.consent();
        let secrets: Vec<Value> = calls
            .iter()
            .map(|call| {
                let prepared = vault.prepare(&consent, call).unwrap();
                let mut entry = serde_json::to_value(&prepared.carried).unwrap();
                entry["request_id"] = json!(prepared.request_id);
                entry
            })
            .collect();
        let expected: Vec<_> = calls.iter().map(|call| card_entry(&call.reply)).collect();
        assert_eq!(secrets, expected);
        let [grant, statement] = secrets.as_slice() else {
            panic!("two entries: {secrets:?}");
        };
        assert!(grant.get("grant").is_some(), "{grant}");
        assert!(statement.get("statement_b64url").is_some(), "{statement}");

        let approve = &case["calls"][2];
        assert_eq!(approve["method"], "secret.approve");
        assert_eq!(
            approve["reply"]["results"],
            json!([{"outcome": "granted", "request_id": statement["request_id"]}])
        );

        let request = json!({"kind":"flow_install","flow_install":{"secrets":secrets}});
        let card = InstallCard {
            card_id: "card".into(),
            flow_id: "weekly-report".into(),
            version: 7,
            fields: json!({}),
        };
        for (provides, sent) in [
            (&[FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS][..], true),
            (&[FLOW_INSTALL_GRANTS_V1][..], false),
            (&[ENTRY_STATEMENT_CARDS][..], false),
        ] {
            let mut cingulate = vec!["consent/v1"];
            cingulate.extend(provides);
            let approvals = Vault::with(&cingulate, &[]);
            let result = approvals
                .consent()
                .file_install("cingulate", &request, &card);
            if sent {
                assert_eq!(result.unwrap(), "el-grant", "{provides:?}");
                assert_eq!(
                    approvals.calls(),
                    [(
                        "cingulate".into(),
                        "consent.request".into(),
                        request.clone()
                    )]
                );
            } else {
                assert!(
                    matches!(&result, Err(WireError::Refused { code, .. }) if code == SECRET_CARD_UNSUPPORTED),
                    "{provides:?}: {result:?}"
                );
                assert!(
                    approvals.calls().is_empty(),
                    "{provides:?}: nothing is sent"
                );
            }
        }
    }
}
