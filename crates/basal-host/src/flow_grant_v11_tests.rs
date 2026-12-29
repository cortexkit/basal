use super::fleet_readers::{check_reading, matching_daemons};
use super::{refusal, vault_requests};
use crate::Consent;
use crate::core_consent::stored_fleet_connection;
use crate::test_support::flow_grant_vectors::{MACHINE_ID, Vault, card_entry, recorded_call};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const GRANT_REPLIES: &str =
    include_str!("../../../test-vectors/vault-flow-approval-grant-replies-v1.1-pretag/cases.json");
const GRANT_SUMS: &str =
    include_str!("../../../test-vectors/vault-flow-approval-grant-replies-v1.1-pretag/SHA256SUMS");
const FLEET_REQUESTS: &str =
    include_str!("../../../test-vectors/vault-secret-fleet-readers-v1.1-pretag/flow-requests.json");
const FLEET_SUMS: &str =
    include_str!("../../../test-vectors/vault-secret-fleet-readers-v1.1-pretag/SHA256SUMS");

// These two flow recording rigs use the same daemon machine id. The old grant
// recordings used the vault federation member's suffix instead.
const DAEMON_MACHINE_ID: &str = "deadbeef200000000000000000000000";
const VAULT_MEMBER_ID: &str = "fed-computer:deadbeef100000000000000000000000";

#[test]
fn pinned_files_are_the_recorded_bytes() {
    for (name, contents, sums, digest) in [
        (
            "cases.json",
            GRANT_REPLIES,
            GRANT_SUMS,
            "72be05e69fe76d41eb0f69ca975a0fd94a4dcd4843247b09ef52979e4b513405",
        ),
        (
            "flow-requests.json",
            FLEET_REQUESTS,
            FLEET_SUMS,
            "87a527bae0521610329b343ace96e218f419e1ab38b03923db4d9277e91d149d",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(sums)), digest, "{name}");
        let line = format!("{:x}  {name}", Sha256::digest(contents));
        assert!(sums.lines().any(|entry| entry == line), "{name}");
    }
}

fn recording(source: &str, name: &str) -> Value {
    let cases: Vec<Value> = serde_json::from_str(source).unwrap();
    assert_eq!(cases.len(), 4);
    cases.into_iter().find(|case| case["case"] == name).unwrap()
}

fn replay_grant_case(name: &str, expected_replies: usize, accepts: bool) -> Vec<Value> {
    let case = recording(GRANT_REPLIES, name);
    assert_eq!(case["reader"], if accepts { "accepts" } else { "rejects" });
    let calls = case["calls"].as_array().unwrap();
    assert_eq!(calls.len(), expected_replies, "{name}");
    let vault = Vault::fleet();
    let consent = vault.consent();
    consent.set_machine_id(DAEMON_MACHINE_ID);
    let mut entries = Vec::new();
    for (index, call) in calls.iter().enumerate() {
        let label = format!("{name} reply {index}");
        let call = recorded_call(call);
        let result = vault.prepare(&consent, &call);
        if accepts {
            let prepared = check_reading(&label, &call, result).expect("approval reply");
            let mut entry = serde_json::to_value(&prepared.carried).unwrap();
            entry["request_id"] = json!(prepared.request_id);
            assert_eq!(entry, card_entry(&call.reply), "{label}");
            entries.push(entry);
        } else {
            let (code, message) = refusal(result);
            assert_eq!(code, "secret_statement_mismatch", "{label}");
            assert!(
                message.contains("binding.methods differs from the grant row's methods"),
                "{label}: {message}"
            );
        }
    }
    let expected: Vec<_> = calls.iter().map(|call| call["request"].clone()).collect();
    assert_eq!(vault_requests(&vault), expected, "{name}");
    entries
}

#[test]
fn one_key() {
    replay_grant_case("one-key", 1, true);
}

#[test]
fn two_keys() {
    let entries = replay_grant_case("two-keys", 2, true);
    for entry in &entries {
        let id = crate::flow_grant::stored_record_id(entry).unwrap();
        let (_, payload) =
            crate::flow_grant::decode(entry["grant"]["payload_b64url"].as_str().unwrap()).unwrap();
        assert_eq!(id, payload["grant_id"]);
    }
    assert_ne!(
        crate::flow_grant::stored_record_id(&entries[0]),
        crate::flow_grant::stored_record_id(&entries[1])
    );
}

#[test]
fn binding_mismatch() {
    replay_grant_case("binding-mismatch", 1, false);
}

#[test]
fn saved_key_plus_connection() {
    let entries = replay_grant_case("saved-key-plus-connection", 2, true);
    assert!(entries[0].get("grant").is_some());
    let connection = stored_fleet_connection(&entries[1]).expect("fleet connection target");
    assert_eq!(connection.vault, VAULT_MEMBER_ID);
    assert_eq!(connection.provider, "anthropic");
    assert_eq!(connection.connect_ref, "new-key");
}

#[test]
fn a_vault_member_suffix_does_not_identify_the_grant_holder() {
    let case = recording(GRANT_REPLIES, "saved-key-plus-connection");
    let vault = Vault::fleet();
    let consent = vault.consent();
    // The stand-in's default machine id matches the statement's member suffix,
    // not the grant's holder. Only the grant should be refused.
    assert_eq!(
        VAULT_MEMBER_ID.strip_prefix("fed-computer:"),
        Some(MACHINE_ID)
    );
    let (code, message) = refusal(vault.prepare(&consent, &recorded_call(&case["calls"][0])));
    assert_eq!(code, "secret_statement_mismatch");
    assert!(message.contains("on this computer"), "{message}");
    let statement_call = recorded_call(&case["calls"][1]);
    let result = vault.prepare(&consent, &statement_call);
    assert!(check_reading("connection statement", &statement_call, result).is_some());
}

fn replay_fleet_case(name: &str, mode: &str, has_approval: bool) {
    let case = recording(FLEET_REQUESTS, name);
    assert_eq!(case["mode"], mode);
    let [call] = case["calls"].as_array().unwrap().as_slice() else {
        panic!("{name}: expected one recorded call");
    };
    assert_eq!(call["method"], "secret.request_flow_approval");
    let call = recorded_call(call);
    for (daemon, vault) in matching_daemons(call.request.get("client_features").is_some()) {
        let label = format!("{name} ({mode}), {daemon}");
        let consent = vault.consent();
        consent.set_machine_id(DAEMON_MACHINE_ID);
        let result = vault.prepare(&consent, &call);
        assert_eq!(
            vault_requests(&vault),
            std::slice::from_ref(&call.request),
            "{label}"
        );
        assert_eq!(
            check_reading(&label, &call, result).is_some(),
            has_approval,
            "{label}"
        );
    }
}

#[test]
fn fleet_declared() {
    replay_fleet_case("declared", "fleet", true);
}

#[test]
fn fleet_undeclared_refused() {
    replay_fleet_case("undeclared-refused", "fleet", false);
}

#[test]
fn forwarded_connection_item() {
    replay_fleet_case("connection-item", "forwarded", true);
}

#[test]
fn forwarded_member_present() {
    replay_fleet_case("member-present", "forwarded", true);
}
