//! Approvals' tagged `flow-install-grants-v1.2` install cards whose grant
//! entries are the vault's own bytes (see the README of the vault's
//! `secret-fleet-readers-v1` recordings for the source cases), replayed
//! against what Automations files and how it reads the answers.
//!
//! Each file records the same exchanges on three routes (`local-desktop`,
//! `paired-desktop`, `paired-phone`): the filing, the readers' get, list and
//! watch, an approval with `grantSignatures`, the requester's `consent.get`
//! after it, and a decline with the requester's `consent.get` after that.
//! Automations is a party to the filing and to the requester's reads only.
use super::install_answer;
use crate::consent::{InstallChoice, InstallKind};
use crate::core_consent::{ENTRY_STATEMENT_CARDS, SECRET_CARD_UNSUPPORTED};
use crate::flow_grant::FLOW_INSTALL_GRANTS_V1;
use crate::test_support::flow_grant_vectors::{Vault, fleet_reader_case, recorded_call};
use crate::transport::WireError;
use crate::{Consent, InstallCard};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The digest of Approvals' `SHA256SUMS` at the `flow-install-grants-v1.2` tag.
const TAGGED_SUMS_SHA256: &str = "970c0087bb81de75c5ba15ec570c358517c353f6e58629b39448eb56d8caa6eb";

const SUMS: &str = include_str!("../../../test-vectors/flow-install-grants-v1.2/SHA256SUMS");

/// Each pinned file with the vault's fleet-mode case it was built from.
const FILES: [(&str, &str, &str); 2] = [
    (
        "vault-declared.json",
        include_str!("../../../test-vectors/flow-install-grants-v1.2/vault-declared.json"),
        "declared",
    ),
    (
        "vault-mixed-flow-and-connection-batch.json",
        include_str!(
            "../../../test-vectors/flow-install-grants-v1.2/vault-mixed-flow-and-connection-batch.json"
        ),
        "mixed-flow-and-connection-batch",
    ),
];

const ROUTES: [&str; 3] = ["local-desktop", "paired-desktop", "paired-phone"];

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn sample(text: &str) -> Value {
    serde_json::from_str(text).expect("the sample is JSON")
}

/// The vault's recorded `secret.request_flow_approval` calls for `case`, in
/// order, leaving out the phone's `secret.approve` of a connect statement.
fn vault_calls(case: &str) -> Vec<crate::test_support::flow_grant_vectors::Call> {
    fleet_reader_case(case, "fleet")["calls"]
        .as_array()
        .expect("a case lists its calls")
        .iter()
        .filter(|call| call["method"] == "secret.request_flow_approval")
        .map(recorded_call)
        .collect()
}

#[test]
fn pinned_files_are_the_tagged_bytes() {
    assert_eq!(hex_sha256(SUMS.as_bytes()), TAGGED_SUMS_SHA256);
    for (name, text, _) in FILES {
        let line = format!("{}  {name}", hex_sha256(text.as_bytes()));
        assert!(
            SUMS.lines().any(|listed| listed == line),
            "SHA256SUMS does not list {line}"
        );
    }
}

/// The card's `secrets[]` are the entries Automations builds from the vault's
/// recorded replies, after asking the vault exactly the recorded requests, and
/// its `flow_identity` is the flow those requests name. The filing is the same
/// on every route.
#[test]
fn filed_secrets_are_what_automations_builds_from_the_vault_replies() {
    for (name, text, case) in FILES {
        let sample = sample(text);
        let calls = vault_calls(case);
        let vault = Vault::fleet();
        let consent = vault.consent();
        let entries: Vec<Value> = calls
            .iter()
            .map(|call| {
                let prepared = vault
                    .prepare(&consent, call)
                    .unwrap_or_else(|error| panic!("{name}: refused: {error:?}"));
                let mut entry = serde_json::to_value(&prepared.carried).unwrap();
                entry["request_id"] = json!(prepared.request_id);
                entry
            })
            .collect();
        let sent: Vec<Value> = vault
            .calls()
            .into_iter()
            .map(|(_, _, params)| params)
            .collect();
        let recorded: Vec<Value> = calls.iter().map(|call| call.request.clone()).collect();
        assert_eq!(sent, recorded, "{name}: Automations' vault requests");
        for route in ROUTES {
            let filing = &sample["routes"][route]["file"];
            assert_eq!(filing["method"], "consent.request", "{name} {route}");
            let card = &filing["params"]["flow_install"];
            assert_eq!(card["secrets"], json!(entries), "{name} {route}");
            assert!(
                calls.iter().all(|call| card["flow_identity"] == call.flow),
                "{name} {route}: flow_identity"
            );
        }
    }
}

/// Automations sends each filing, as recorded, only to Approvals that can
/// show it: one with grants, and for the mixed card, whose connect statement
/// sits next to a grant, one that also shows entry statements.
#[test]
fn each_filing_goes_only_to_approvals_that_can_show_it() {
    for (name, text, _) in FILES {
        let sample = sample(text);
        let request = &sample["routes"]["local-desktop"]["file"]["params"];
        let card = InstallCard {
            card_id: "card".into(),
            flow_id: request["flow_install"]["flow_id"].as_str().unwrap().into(),
            version: 7,
            fields: json!({}),
        };
        let has_statement = request["flow_install"]["secrets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry.get("statement_b64url").is_some());
        for (provides, sent) in [
            (&[FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS][..], true),
            (&[FLOW_INSTALL_GRANTS_V1][..], !has_statement),
            (&[ENTRY_STATEMENT_CARDS][..], false),
        ] {
            let mut cingulate = vec!["consent/v1"];
            cingulate.extend(provides);
            let approvals = Vault::with(&cingulate, &[]);
            let result = approvals
                .consent()
                .file_install("cingulate", request, &card);
            if sent {
                assert_eq!(result.unwrap(), "el-grant", "{name} {provides:?}");
                assert_eq!(
                    approvals.calls(),
                    [(
                        "cingulate".into(),
                        "consent.request".into(),
                        request.clone()
                    )],
                    "{name} {provides:?}"
                );
            } else {
                assert!(
                    matches!(&result, Err(WireError::Refused { code, .. }) if code == SECRET_CARD_UNSUPPORTED),
                    "{name} {provides:?}: {result:?}"
                );
                assert!(approvals.calls().is_empty(), "{name} {provides:?}");
            }
        }
    }
}

/// The requester's reads after the approval and after the decline, as
/// `consent.answers` records (`consent.get` serves the same record), read by
/// Automations' install-answer reader.
///
/// The approved record carries `grant_containers`, one signed container per
/// grant. Automations deliberately leaves them unread: Approvals writes each
/// signed container to its fleet outbox in the answer's transaction, and its
/// publisher delivers them to the vaults. Automations only needs the answer.
#[test]
fn requester_reads_settle_the_install() {
    for (name, text, _) in FILES {
        let sample = sample(text);
        for route in ROUTES {
            let label = format!("{name} {route}");
            let exchanges = &sample["routes"][route];
            let filing = &exchanges["file"]["params"];
            let grants = filing["flow_install"]["secrets"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry.get("grant").is_some())
                .count();
            for (read, choice) in [
                (&exchanges["requester_get"], InstallChoice::Approved),
                (
                    &exchanges["decline"]["requester_get"],
                    InstallChoice::Declined,
                ),
            ] {
                assert_eq!(read["method"], "consent.get", "{label}");
                let record = &read["reply"]["result"];
                let containers = record
                    .get("grant_containers")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                let expected = if choice == InstallChoice::Approved {
                    grants
                } else {
                    0
                };
                assert_eq!(containers, expected, "{label} {choice:?}: grant_containers");
                let answer = install_answer(record)
                    .unwrap_or_else(|| panic!("{label} {choice:?}: undecodable"));
                assert_eq!(answer.kind, InstallKind::Flow, "{label}");
                assert_eq!(answer.choice, choice, "{label}");
                assert_eq!(answer.elicitation_id, "el_1", "{label}");
                assert_eq!(
                    answer.dedup_key.as_deref(),
                    filing["dedup_key"].as_str(),
                    "{label}"
                );
                assert_eq!(answer.subject, filing["binding"]["flow_id"], "{label}");
                assert_eq!(answer.version, 7, "{label}");
                assert_eq!(answer.code_hash, filing["binding"]["code_hash"], "{label}");
                assert_eq!(answer.binding, filing["binding"], "{label}");
                assert_eq!(answer.attempt, 1, "{label}");
                assert!(!answer.presence_verified, "{label}");
            }
        }
    }
}
