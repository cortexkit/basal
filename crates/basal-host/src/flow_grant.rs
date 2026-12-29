//! The vault's fleet-mode answer to an automation's key approval.
//!
//! While the vault forwards requests, `secret.request_flow_approval` answers
//! with a statement for Approvals to show. Once the vault has switched this
//! computer to fleet mode, it answers instead with a prepared, unsigned grant:
//!
//! ```json
//! {"request_id": "…", "binding": {…},
//!  "grant": {"record_b64url": "…", "payload_b64url": "…"},
//!  "deliver_until_ms": 1800086400000}
//! ```
//!
//! with no top-level `status`. The grant record is a `fleet-grant/v1` record,
//! the payload a one-row `grant-payload/v2` payload, and the approving device
//! signs the record from the install card. `binding` restates, in plain
//! members, what the payload's row says: `holder` (copied from the row),
//! `name`, `credential` and `provider` (saved keys only), `destination`
//! (byte-copied from the row) and `methods` (API-key rows only).
//!
//! A device signature makes the grant live, so before the grant goes on a
//! card Automations checks that it is exactly the one it asked for: held by
//! this automation version on this computer, sent only where the manifest
//! declares, for the named key, and deliverable for as long as the record
//! says. Any difference refuses the card.
use crate::consent::VaultGrant;
use serde_json::{Value, json};

/// Approvals (Cingulate) lists this when an automation install card may carry
/// vault grants in `flow_install.secrets[].grant`.
pub const FLOW_INSTALL_GRANTS_V1: &str = "flow-install-grants/v1";

/// The client feature Automations names in `secret.request_flow_approval`'s
/// `client_features` to tell the vault it can put a grant on the install card.
/// A fleet-mode vault refuses a request without it (`client_feature_required`).
pub const FLOW_INSTALL_GRANTS_FEATURE: &str = "flow-install-grants";

/// The vault's capability for accepting `client_features` on
/// `secret.request_flow_approval`: the same name Approvals lists. An older
/// vault refuses the unknown member as `invalid_params`, so the member is
/// sent only when the vault lists this.
pub const VAULT_FLOW_APPROVAL_CLIENT_FEATURES: &str = FLOW_INSTALL_GRANTS_V1;

/// The vault's refusal of a fleet-mode request that does not name
/// [`FLOW_INSTALL_GRANTS_FEATURE`].
pub const CLIENT_FEATURE_REQUIRED: &str = "client_feature_required";

/// Whether a `secret.request_flow_approval` reply is the fleet-mode grant
/// form. The two forms are told apart by shape: a grant reply carries a
/// `grant` member, and a statement reply never does.
pub(crate) fn is_grant_reply(reply: &Value) -> bool {
    reply.get("grant").is_some()
}

/// What Automations asked the vault for, which the grant must match.
pub(crate) struct GrantAsk<'a> {
    /// `{flow_id, version, code_hash, install_id}`, as sent in the request.
    pub flow: &'a Value,
    /// The daemon's ID for this computer.
    pub machine_id: &'a str,
    /// The manifest's secret declaration: `target`, and `methods` for an API key.
    pub secret: &'a Value,
    /// The key's name: the `name` sent in the request.
    pub name: &'a str,
    /// The saved credential the request named, if any.
    pub credential: Option<&'a str>,
    /// The provider the request named, if any.
    pub provider: Option<&'a str>,
}

/// A grant reply that matched the request.
#[derive(Debug)]
pub(crate) struct CheckedGrant {
    pub request_id: String,
    pub grant: VaultGrant,
    pub deliver_until_ms: i64,
}

/// Reads a grant reply and checks it against `ask`. The error is a reason a
/// person can read, naming the member that did not match.
pub(crate) fn read(reply: &Value, ask: &GrantAsk<'_>) -> Result<CheckedGrant, String> {
    if reply.get("status").is_some() {
        return Err("the reply carries both a grant and a status".into());
    }
    let request_id = reply["request_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or("the reply has no request_id")?;
    let binding = &reply["binding"];
    if !binding.is_object() {
        return Err("the reply has no binding".into());
    }
    let record_b64url = reply["grant"]["record_b64url"]
        .as_str()
        .ok_or("the grant has no record")?;
    let payload_b64url = reply["grant"]["payload_b64url"]
        .as_str()
        .ok_or("the grant has no payload")?;
    let deliver_until_ms = reply["deliver_until_ms"]
        .as_i64()
        .ok_or("the reply has no deliver_until_ms")?;

    let (payload_bytes, payload) =
        decode(payload_b64url).ok_or("the grant payload is unreadable")?;
    let (_, record) = decode(record_b64url).ok_or("the grant record is unreadable")?;
    if payload["kind"] != "grant-payload/v2" {
        return Err("the grant payload is not a grant-payload/v2 payload".into());
    }
    if record["kind"] != "fleet-grant/v1" {
        return Err("the grant record is not a fleet-grant/v1 record".into());
    }
    if record["payload_digest"] != hex_sha256(&payload_bytes) {
        return Err("the grant record does not carry this payload's digest".into());
    }
    if record["id"].as_str().is_none() || record["id"] != payload["grant_id"] {
        return Err("the grant record and payload name different grants".into());
    }
    if record["deliver_until_ms"].as_i64() != Some(deliver_until_ms) {
        return Err("deliver_until_ms differs from the grant record's".into());
    }

    let row = match payload["rows"].as_array().map(Vec::as_slice) {
        Some([row]) => row,
        _ => return Err("the grant payload does not hold exactly one row".into()),
    };
    let asked_holder = json!({
        "kind": "flow",
        "flow_id": ask.flow["flow_id"],
        "install_id": ask.flow["install_id"],
        "version": ask.flow["version"],
        "code_hash": ask.flow["code_hash"],
        "machine_id": ask.machine_id,
    });
    if row["holder"] != asked_holder {
        return Err("the grant row is not held by this automation version on this computer".into());
    }
    if binding["holder"] != row["holder"] {
        return Err("binding.holder differs from the grant row's holder".into());
    }

    let subject = &row["subject"];
    let destination = &subject["destination"];
    if binding["destination"] != *destination {
        return Err("binding.destination differs from the grant row's destination".into());
    }
    check_destination(destination, ask.secret)?;
    check_methods(row, binding, ask.secret)?;
    check_key(subject, binding, ask)?;

    Ok(CheckedGrant {
        request_id: request_id.into(),
        grant: VaultGrant {
            record_b64url: record_b64url.into(),
            payload_b64url: payload_b64url.into(),
        },
        deliver_until_ms,
    })
}

/// Why an automation can't use a key whose rule names a port. The vault leaves
/// the port out for 443, the only one that `net.fetch` reaches, and a manifest
/// can't declare another. So the person must not be asked for such a key.
pub(crate) fn unreachable_port(scope: &Value) -> Option<String> {
    let port = scope.get("port")?;
    let host = scope["host"].as_str().unwrap_or("its host");
    Some(format!(
        "the key may only be sent to {host}:{port}, and automations reach websites on port 443 only"
    ))
}

fn path_matches(scope: &Value, secret: &Value) -> bool {
    let Some(path) = secret["target"]["path"].as_str() else {
        return false;
    };
    // A named key carries its saved rule. The vault spells “all paths” as
    // an empty prefix; every valid request path starts with '/'. Credentials
    // and providers instead carry the requested path verbatim.
    match scope["path_prefix"].as_str() {
        Some("") => {
            path == "/"
                && secret["name"].is_string()
                && secret.get("credential").is_none()
                && secret.get("provider").is_none()
        }
        Some(prefix) => prefix == path,
        None => false,
    }
}

/// The row's destination must be the one the manifest declares: an API key's
/// host and path prefix with a location Automations can place the key in, or
/// a site login's origin.
pub(crate) fn check_destination(destination: &Value, secret: &Value) -> Result<(), String> {
    let target = &secret["target"];
    let scope = &destination["use"];
    if let Some(reason) = unreachable_port(scope) {
        return Err(reason);
    }
    let matches = if let Some(host) = target["host"].as_str() {
        destination["kind"] == "agent_api_key"
            && scope["host"] == host
            && path_matches(scope, secret)
            && scope["location"].as_str().is_some_and(|location| {
                crate::builtins::net::parse_secret_location(location).is_ok()
            })
    } else if let Some(origin) = target["origin"].as_str() {
        destination["kind"] == "site_login" && scope["origin"] == origin
    } else {
        false
    };
    if matches {
        Ok(())
    } else {
        Err("the grant row's destination is not the manifest's declared target".into())
    }
}

/// An API-key row carries the manifest's methods, in any order; a site-login
/// row carries none. `binding.methods` restates the row's.
fn check_methods(row: &Value, binding: &Value, secret: &Value) -> Result<(), String> {
    if binding.get("methods") != row.get("methods") {
        return Err("binding.methods differs from the grant row's methods".into());
    }
    let matches =
        match (row.get("methods"), secret.get("methods")) {
            (None, None) => true,
            (Some(methods), Some(declared)) => methods
                .as_array()
                .zip(declared.as_array())
                .is_some_and(|(methods, declared)| {
                    methods.len() == declared.len()
                        && declared.iter().all(|method| methods.contains(method))
                }),
            _ => false,
        };
    if matches {
        Ok(())
    } else {
        Err("the grant row's methods are not the manifest's declared methods".into())
    }
}

/// The row's subject names the key the request named: a vault secret by its
/// name, or a saved credential by its ID. `binding` names the key the same way.
fn check_key(subject: &Value, binding: &Value, ask: &GrantAsk<'_>) -> Result<(), String> {
    if binding["name"] != ask.name {
        return Err("binding.name differs from the requested name".into());
    }
    let saved_key = ask.credential.is_some() || ask.provider.is_some();
    if !saved_key {
        if binding.get("credential").is_some() || binding.get("provider").is_some() {
            return Err("the binding names a saved key the request did not ask for".into());
        }
        if subject["kind"] != "secret" || subject["id"] != ask.name {
            return Err("the grant row's subject is not the requested secret".into());
        }
        return Ok(());
    }
    let credential = binding["credential"]
        .as_str()
        .filter(|credential| !credential.is_empty())
        .ok_or("the binding names no credential")?;
    if ask.credential.is_some_and(|asked| asked != credential) {
        return Err("binding.credential differs from the requested credential".into());
    }
    let provider = binding["provider"]
        .as_str()
        .filter(|provider| !provider.is_empty())
        .ok_or("the binding names no provider")?;
    if ask.provider.is_some_and(|asked| asked != provider) {
        return Err("binding.provider differs from the requested provider".into());
    }
    if subject["kind"] != "credential" || subject["id"] != format!("credential:{credential}") {
        return Err("the grant row's subject is not the binding's credential".into());
    }
    Ok(())
}

/// Recover the record named by a previously checked grant on an install card.
/// The request id identifies the preparation, not the record the person signs.
pub fn stored_record_id(entry: &Value) -> Option<String> {
    let (_, record) = decode(entry["grant"]["record_b64url"].as_str()?)?;
    if record["kind"] != "fleet-grant/v1" {
        return None;
    }
    record["id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn decode(encoded: &str) -> Option<(Vec<u8>, Value)> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    let value = serde_json::from_slice::<Value>(&bytes).ok()?;
    value.is_object().then_some((bytes, value))
}

fn hex_sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
#[path = "flow_grant_tests.rs"]
mod tests;
