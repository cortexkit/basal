//! Approvals' tagged `flow-install-grants-v1.6` install cards, replayed with
//! the vault's `connect-flow-v2.1-pretag` replies and Automations' answer reader.
//!
//! Each file records the same exchanges on three routes (`local-desktop`,
//! `paired-desktop`, `paired-phone`): the filing, the readers' get, list and
//! watch, an approval (with `grantSignatures` for grants), the requester's `consent.get`
//! after it, and a decline with the requester's `consent.get` after that.
//! Automations is a party to the filing and to the requester's reads only.
//!
//! It also pins Approvals' `flow-install-grants-v2.1` cards in basal's real
//! filing form, where an approval with several signed things carries one
//! `grantListSignature` over a list of digests instead of one signature per
//! grant. Only those cards and the README are copied from that tag; its
//! simplified cards and app/vault-only vectors are not.
use crate::consent::{InstallChoice, InstallKind};
use crate::core_consent::{
    ENTRY_STATEMENT_CARDS, FLEET_STATEMENT_CARDS, SECRET_CARD_UNSUPPORTED, install_answer,
};
use crate::flow_grant::{FLOW_INSTALL_GRANTS_V1, VAULT_FLOW_APPROVAL_CLIENT_FEATURES};
use crate::test_support::flow_grant_vectors::{
    CONNECT_FLOW_V21_MACHINE_ID, Vault, connect_flow_v21_calls,
};
use crate::transport::WireError;
use crate::{Consent, InstallCard};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The digest of Approvals' `SHA256SUMS` at the `flow-install-grants-v1.6` tag.
const TAGGED_SUMS_SHA256: &str = "976a4a5b506d24b35d1e074775e5c1ccec69ca77cfa82769a046c9a4e19486d2";

const SUMS: &str = include_str!("../../../test-vectors/flow-install-grants-v1.6/SHA256SUMS");

macro_rules! vector_files {
    ($($name:literal),+ $(,)?) => {
        [$(($name, include_str!(concat!("../../../test-vectors/flow-install-grants-v1.6/", $name)))),+]
    };
}

const FILING_FILES: [(&str, &str); 4] = vector_files![
    "fleet-connect-only.json",
    "fleet-bound-credential.json",
    "fleet-mixed-flow-and-connection-batch.json",
    "vault-declared.json",
];

const OTHER_FILES: [(&str, &str); 9] = vector_files![
    "README.md",
    "approve-refusals.json",
    "filing-refusals.json",
    "fleet-refusals.json",
    "old-reader.json",
    "one-key.json",
    "requester-reads.json",
    "saved-key-and-connection.json",
    "two-keys.json",
];

const ROUTES: [&str; 3] = ["local-desktop", "paired-desktop", "paired-phone"];

/// The digest of Approvals' `SHA256SUMS` at the `flow-install-grants-v2.1` tag.
const V21_TAGGED_SUMS_SHA256: &str =
    "6a1fab41c2d7c2c6adf5f0260290f918e45cdcd39b288d2d5f9ae181cd23782c";

const V21_SUMS: &str = include_str!("../../../test-vectors/flow-install-grants-v2.1/SHA256SUMS");
const V21_README: &str = include_str!("../../../test-vectors/flow-install-grants-v2.1/README.md");
const V21_MIXED: &str = include_str!(
    "../../../test-vectors/flow-install-grants-v2.1/real-mixed-flow-and-connection.json"
);
const V21_TWO_KEYS: &str =
    include_str!("../../../test-vectors/flow-install-grants-v2.1/real-two-keys.json");

/// Only the v2.1 cards in basal's real filing form and the README are pinned
/// byte for byte; the rest of the tag's `SHA256SUMS` is not checked file by file.
const V21_PINNED_FILES: [(&str, &str); 3] = [
    ("README.md", V21_README),
    ("real-mixed-flow-and-connection.json", V21_MIXED),
    ("real-two-keys.json", V21_TWO_KEYS),
];

/// The two requester reads recorded after an answer, with their method names.
/// Each entry's `reply` is the handler's body; a live frame wraps it in `result`.
const V21_REQUESTER_READS: [(&str, &str); 2] = [
    ("filer_get", "consent.get"),
    ("filer_await", "consent.await"),
];

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn sample(text: &str) -> Value {
    serde_json::from_str(text).expect("the sample is JSON")
}

#[test]
fn pinned_files_are_the_tagged_bytes() {
    assert_eq!(hex_sha256(SUMS.as_bytes()), TAGGED_SUMS_SHA256);
    assert_eq!(SUMS.lines().count(), FILING_FILES.len() + OTHER_FILES.len());
    for (name, text) in FILING_FILES.into_iter().chain(OTHER_FILES) {
        let line = format!("{}  {name}", hex_sha256(text.as_bytes()));
        assert!(
            SUMS.lines().any(|listed| listed == line),
            "SHA256SUMS does not list {line}"
        );
    }
}

/// Pins the tagged v2.1 `SHA256SUMS` itself and checks ONLY `V21_PINNED_FILES`
/// against it. The tag's `SHA256SUMS` also lists simplified cards and other
/// files basal leaves out, so their lines are neither present nor counted.
#[test]
fn pinned_v21_files_check_only_the_pinned_bytes() {
    assert_eq!(hex_sha256(V21_SUMS.as_bytes()), V21_TAGGED_SUMS_SHA256);
    assert!(
        V21_SUMS.lines().count() > V21_PINNED_FILES.len(),
        "v2.1 SHA256SUMS is expected to list unpinned files besides the pinned ones"
    );
    for (name, text) in V21_PINNED_FILES {
        let line = format!("{}  {name}", hex_sha256(text.as_bytes()));
        assert!(
            V21_SUMS.lines().any(|listed| listed == line),
            "checking only pinned v2.1 files: SHA256SUMS does not list {line}"
        );
    }
}

/// Replay the vault's exact bytes through Automations' consent transport.
/// The module-level replay checks the fields that the install renderer builds.
#[test]
fn filed_secrets_are_what_automations_builds_from_the_vault_replies() {
    for (name, text) in FILING_FILES {
        let sample = sample(text);
        let expected = &sample["routes"]["local-desktop"]["file"]["params"];
        let calls = connect_flow_v21_calls(sample["source"]["case"].as_str().unwrap());
        // A filing can use only part of a recording: the bound credential uses
        // the reply after connecting, and the grant-only card omits the connection.
        let calls: Vec<_> = expected["flow_install"]["secrets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                calls
                    .iter()
                    .find(|call| call.reply["request_id"] == entry["request_id"])
                    .unwrap_or_else(|| panic!("{name}: no vault reply for {entry}"))
            })
            .collect();
        // The connection-only recording does not ask the vault for grants.
        let vault_features: &[_] = if calls[0].request.get("client_features").is_some() {
            &[VAULT_FLOW_APPROVAL_CLIENT_FEATURES]
        } else {
            &[]
        };
        let vault = Vault::with(
            &[
                "consent/v1",
                FLOW_INSTALL_GRANTS_V1,
                ENTRY_STATEMENT_CARDS,
                FLEET_STATEMENT_CARDS,
            ],
            vault_features,
        );
        let consent = vault.consent();
        consent.set_machine_id(CONNECT_FLOW_V21_MACHINE_ID);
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
        assert!(
            calls.iter().all(|call| call.flow == calls[0].flow),
            "{name}"
        );
        let mut request = expected.clone();
        request["flow_install"]["secrets"] = json!(entries);
        request["flow_install"]["flow_identity"] = calls[0].flow.clone();
        let card = local_card(&request);
        assert_eq!(
            consent.file_install("cingulate", &request, &card).unwrap(),
            "el-grant"
        );
        let (provider, method, params) = vault.calls().pop().unwrap();
        assert_eq!(provider, "cingulate", "{name}");
        for route in ROUTES {
            let filing = &sample["routes"][route]["file"];
            assert_eq!(method, filing["method"], "{name} {route}");
            assert_eq!(params, filing["params"], "{name} {route}");
            assert_eq!(
                serde_json::to_vec(&params).unwrap(),
                serde_json::to_vec(&filing["params"]).unwrap(),
                "{name} {route}: request body bytes"
            );
        }
    }
}

fn local_card(request: &Value) -> InstallCard {
    InstallCard {
        card_id: "card".into(),
        flow_id: request["flow_install"]["flow_id"].as_str().unwrap().into(),
        version: 7,
        fields: json!({}),
    }
}

/// Automations sends each filing only to Approvals that can show all of its entries.
#[test]
fn each_filing_goes_only_to_approvals_that_can_show_it() {
    for (name, text) in FILING_FILES {
        let sample = sample(text);
        assert_filing_capability_gating(name, &sample["routes"]["local-desktop"]["file"]["params"]);
    }
}

/// `file_install` sends `request` unchanged to Approvals that provide every
/// capability its secret entries need, and refuses before sending anything to
/// Approvals that lack one.
fn assert_filing_capability_gating(name: &str, request: &Value) {
    let card = local_card(request);
    let entries = request["flow_install"]["secrets"].as_array().unwrap();
    let has_statement = entries
        .iter()
        .any(|entry| entry.get("statement_b64url").is_some());
    let has_grant = entries.iter().any(|entry| entry.get("grant").is_some());
    for (provides, sent) in [
        (
            &[
                FLOW_INSTALL_GRANTS_V1,
                ENTRY_STATEMENT_CARDS,
                FLEET_STATEMENT_CARDS,
            ][..],
            true,
        ),
        (
            &[FLOW_INSTALL_GRANTS_V1, ENTRY_STATEMENT_CARDS][..],
            !has_statement,
        ),
        (
            &[FLOW_INSTALL_GRANTS_V1, FLEET_STATEMENT_CARDS][..],
            !has_statement,
        ),
        (
            &[ENTRY_STATEMENT_CARDS, FLEET_STATEMENT_CARDS][..],
            !has_grant,
        ),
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
            let (_, _, sent_params) = &approvals.calls()[0];
            assert_eq!(
                serde_json::to_vec(sent_params).unwrap(),
                serde_json::to_vec(request).unwrap(),
                "{name} {provides:?}: sent request body bytes"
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

/// `real-mixed-flow-and-connection` records the exact `consent.request` params
/// of v1.6's `fleet-mixed-flow-and-connection-batch.json`. Basal's `flow.install`
/// already proves it builds those params in basal-module's `flow_install_grants_vectors`
/// tests, so byte equality with that filing covers this one too.
#[test]
fn v21_real_mixed_filing_is_the_v16_mixed_filing() {
    let sample = sample(V21_MIXED);
    let filing = &sample["filing"];
    assert_eq!(filing["method"], "consent.request");
    let v16: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/flow-install-grants-v1.6/fleet-mixed-flow-and-connection-batch.json"
    ))
    .unwrap();
    for route in ROUTES {
        let expected = &v16["routes"][route]["file"]["params"];
        assert_eq!(filing["params"], *expected, "v2.1 mixed filing {route}");
        assert_eq!(
            serde_json::to_vec(&filing["params"]).unwrap(),
            serde_json::to_vec(expected).unwrap(),
            "v2.1 mixed filing {route}: request body bytes"
        );
    }
}

/// The two-key card holds two grants and no statement: basal forwards it
/// unchanged to Approvals that provide `flow-install-grants/v1` (with or without
/// the statement capabilities) and refuses to send it without that capability.
#[test]
fn v21_two_keys_filing_goes_only_to_approvals_that_can_show_grants() {
    let sample = sample(V21_TWO_KEYS);
    let filing = &sample["filing"];
    assert_eq!(filing["method"], "consent.request");
    assert_filing_capability_gating("real-two-keys", &filing["params"]);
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
    for (name, text) in FILING_FILES {
        let sample = sample(text);
        for route in ROUTES {
            let label = format!("{name} {route}");
            let exchanges = &sample["routes"][route];
            let filing = &exchanges["file"]["params"];
            let grants = grant_entry_count(filing);
            for (read, choice) in [
                (&exchanges["requester_get"], InstallChoice::Approved),
                (
                    &exchanges["decline"]["requester_get"],
                    InstallChoice::Declined,
                ),
            ] {
                assert_eq!(read["method"], "consent.get", "{label}");
                assert_install_answer_record(
                    &label,
                    &read["reply"]["result"],
                    filing,
                    grants,
                    choice,
                );
            }
        }
    }
}

fn grant_entry_count(filing: &Value) -> usize {
    filing["flow_install"]["secrets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry.get("grant").is_some())
        .count()
}

/// `record` is one served install-answer record (the handler's body, which is
/// what Automations' poller reads), and `filing` is the card's `consent.request`
/// params.
fn assert_install_answer_record(
    label: &str,
    record: &Value,
    filing: &Value,
    grants: usize,
    choice: InstallChoice,
) {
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
    let answer =
        install_answer(record).unwrap_or_else(|| panic!("{label} {choice:?}: undecodable"));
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

/// One-signature answers (`grantListSignature`) on cards in basal's real form,
/// read by Automations' real install-answer reader from both `consent.get`
/// (`filer_get`) and `consent.await` (`filer_await`) for every answering device,
/// plus each decline's reads.
///
/// After an approval with `grantListSignature`, `grant_containers` holds one
/// container per grant and every container carries the same one list of
/// `digests` and the same one `signature` over that list (alongside that
/// container's own record, signer and payload). Automations deliberately leaves
/// `grant_containers` unread: Approvals writes the containers to its outbox in
/// the answer's transaction and its publisher delivers them to the vaults, so
/// Automations needs only the card's own `answered_choice_id` and binding.
#[test]
fn v21_one_signature_answers_settle_the_install() {
    for (name, text) in [
        ("real-mixed-flow-and-connection.json", V21_MIXED),
        ("real-two-keys.json", V21_TWO_KEYS),
    ] {
        let sample = sample(text);
        let filing = &sample["filing"]["params"];
        let grants = grant_entry_count(filing);
        for route in ROUTES {
            let approve = &sample["approve"][route];
            let label = format!("{name} {route}");
            assert_eq!(
                approve["filer_get"]["reply"], approve["filer_await"]["reply"],
                "{label}: consent.get and consent.await serve the same record"
            );
            for (read_name, method) in V21_REQUESTER_READS {
                let read = &approve[read_name];
                assert_eq!(read["method"], method, "{label} {read_name}");
                assert_install_answer_record(
                    &format!("{label} {read_name}"),
                    &read["reply"],
                    filing,
                    grants,
                    InstallChoice::Approved,
                );
                assert_list_containers(&read["reply"], &approve["answer"], &label);
            }
        }
        for (read_name, method) in V21_REQUESTER_READS {
            let read = &sample["decline"][read_name];
            let label = format!("{name} decline {read_name}");
            assert_eq!(read["method"], method, "{label}");
            assert_install_answer_record(
                &label,
                &read["reply"],
                filing,
                grants,
                InstallChoice::Declined,
            );
        }
        assert_eq!(
            sample["decline"]["filer_get"]["reply"], sample["decline"]["filer_await"]["reply"],
            "{name}: decline get and await serve the same record"
        );
    }
}

/// Every container of a list-signed answer holds the answer's one `digests`
/// list and one `signature`, not a per-record signature.
fn assert_list_containers(record: &Value, answer: &Value, label: &str) {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    let list_signature = &answer["params"]["grantListSignature"];
    assert!(
        list_signature.is_object(),
        "{label}: expected a grantListSignature answer"
    );
    let containers = record["grant_containers"].as_array().unwrap();
    assert!(!containers.is_empty(), "{label}: no containers");
    for container in containers {
        let bytes = URL_SAFE_NO_PAD
            .decode(container["container_b64url"].as_str().unwrap())
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["digests"], list_signature["digests"],
            "{label}: digests"
        );
        assert_eq!(
            body["signature"], list_signature["signature_b64url"],
            "{label}: signature"
        );
    }
}
