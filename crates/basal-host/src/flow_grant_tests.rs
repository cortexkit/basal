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
    };
    assert_eq!(
        serde_json::to_value(&prepared).unwrap(),
        json!({"request_id":"r1","grant":{"record_b64url":"rec","payload_b64url":"pay"},"expires_at_ms":5})
    );
}
