//! Read the vault's status on Automations' own route, not on a run's scope.

use crate::transport::{Transport, WireError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Instant;

const VAULT: &str = "claustrum";
const OP: &str = "secret.flow_install_status";
const CAPABILITY: &str = "secret-flow-install-status/v1";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Identity {
    pub flow_install_id: String,
    pub flow_version: u32,
    pub flow_code_hash: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Grant,
    Connect,
    Credential,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub kind: Kind,
    pub name: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Granted,
    Pending,
    Ended,
}

#[derive(Debug, Deserialize, Serialize)]
struct Item {
    #[serde(flatten)]
    key: Key,
    state: State,
    #[serde(default)]
    bound: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(transparent)]
pub struct Status(Vec<Item>);

impl Status {
    /// The vault's reported record and state, without treating a different
    /// record as pending or equating a missing item with an ended one.
    pub fn reported(&self, name: &str, kind: Kind) -> Option<(Option<&str>, State)> {
        self.0
            .iter()
            .find(|item| item.key.kind == kind && item.key.name == name)
            .map(|item| (item.record_id.as_deref(), item.state))
    }

    /// The vault reports one record per name and kind. It may show an
    /// earlier grant while the signed record identified by `record_id` is
    /// still being delivered. That tells us nothing about the new decision.
    pub fn grant_state(&self, key: &Key, record_id: &str) -> State {
        match self.item(key) {
            None => State::Ended,
            Some(item) if item.record_id.as_deref() == Some(record_id) => item.state,
            Some(_) => State::Pending,
        }
    }

    pub fn state(&self, key: &Key) -> State {
        // The vault removes consumed or expired requests. A missing pair is
        // no longer approvable, just like an explicit ended item.
        self.item(key).map_or(State::Ended, |item| item.state)
    }

    /// An unanswered device request cannot bind a key, even though it is pending.
    pub fn can_connect(&self, key: &Key) -> bool {
        key.kind == Kind::Connect
            && self.item(key).is_some_and(|item| {
                item.state == State::Pending && !item.bound && item.request_id.is_none()
            })
    }

    fn item(&self, key: &Key) -> Option<&Item> {
        self.0.iter().find(|item| &item.key == key)
    }
}

/// The refusal that [`read`] gives for a vault that runs here but can't answer,
/// for example an older version that was put back. Waiting doesn't help then.
pub const UNSUPPORTED: &str = "flow_install_status_unsupported";

pub(crate) fn supported(transport: &dyn Transport) -> Result<bool, WireError> {
    Ok(transport
        .catalog_snapshot()?
        .module(VAULT)
        .is_some_and(|vault| vault.provides(CAPABILITY)))
}

pub(crate) fn read(transport: &dyn Transport, identity: &Identity) -> Result<Status, WireError> {
    check_support(transport.catalog_snapshot()?.as_ref())?;
    let request = serde_json::to_value(identity).expect("install status identity serializes");
    decode(transport.management(VAULT, OP, request)?)
}

/// A restore review shares one deadline across all rows. It must not open an
/// unbounded catalog read while the vault or the service is starting up.
pub fn read_for_review(
    transport: &dyn Transport,
    identity: &Identity,
    deadline: Instant,
) -> Result<Status, WireError> {
    let snapshot = transport
        .cached_catalog_snapshot()
        .ok_or_else(|| WireError::NeverSent("the local catalog isn't available yet".into()))?;
    check_support(&snapshot)?;
    let request = serde_json::to_value(identity).expect("install status identity serializes");
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(WireError::NeverSent("the review deadline passed".into()));
    }
    let reply = transport.management_with_timeout(VAULT, OP, request, left);
    // A late refusal must stop the batch just like a late status reply.
    if Instant::now() >= deadline {
        return Err(WireError::TimedOut("the review deadline passed".into()));
    }
    decode(reply?)
}

fn check_support(snapshot: &crate::catalog_snapshot::CatalogSnapshot) -> Result<(), WireError> {
    match snapshot.module(VAULT) {
        Some(vault) if vault.provides(CAPABILITY) => Ok(()),
        Some(_) => Err(WireError::Refused {
            code: UNSUPPORTED.into(),
            message: "the vault doesn't tell the state of an install".into(),
        }),
        None => Err(WireError::NeverSent("the vault isn't running".into())),
    }
}

fn decode(reply: Value) -> Result<Status, WireError> {
    let unreadable = || WireError::Unreadable("vault install status reply is invalid".into());
    if let Some(error) = reply.get("error") {
        return Err(WireError::Refused {
            code: error["code"].as_str().ok_or_else(unreadable)?.into(),
            message: String::new(),
        });
    }
    let items = reply["items"].as_array().ok_or_else(unreadable)?;
    if items.len() > 64 {
        return Err(unreadable());
    }
    let items = items
        .iter()
        .map(|item| Item::deserialize(item).map_err(|_| unreadable()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut seen = BTreeSet::new();
    for item in &items {
        if item.key.name.is_empty() || !seen.insert(&item.key) {
            return Err(unreadable());
        }
    }
    Ok(Status(items))
}

#[cfg(test)]
mod tests;
