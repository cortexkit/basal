//! Read the vault's status on Automations' own route, not on a run's scope.

use crate::transport::{Transport, WireError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const VAULT: &str = "claustrum";
const OP: &str = "secret.flow_install_status";
const CAPABILITY: &str = "secret-flow-install-status/v1";

#[derive(Debug, Deserialize, Serialize)]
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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Granted,
    Pending,
    Ended,
}

#[derive(Debug)]
pub struct Status(BTreeMap<Key, State>);

impl Status {
    pub fn state(&self, key: &Key) -> State {
        // The vault removes consumed or expired requests. A missing pair is
        // no longer approvable, just like an explicit ended item.
        self.0.get(key).copied().unwrap_or(State::Ended)
    }
}

pub(crate) fn supported(transport: &dyn Transport) -> Result<bool, WireError> {
    Ok(transport
        .catalog_snapshot()?
        .module(VAULT)
        .is_some_and(|vault| vault.provides(CAPABILITY)))
}

pub(crate) fn read(transport: &dyn Transport, identity: &Identity) -> Result<Status, WireError> {
    if !supported(transport)? {
        return Err(WireError::NeverSent(
            "vault no longer advertises install status".into(),
        ));
    }
    let request = serde_json::to_value(identity).expect("install status identity serializes");
    decode(transport.management(VAULT, OP, request)?)
}

fn decode(reply: Value) -> Result<Status, WireError> {
    #[derive(Deserialize)]
    struct Item {
        #[serde(flatten)]
        key: Key,
        state: State,
    }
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
    let mut states = BTreeMap::new();
    for item in items {
        let Item { key, state } = Item::deserialize(item).map_err(|_| unreadable())?;
        if key.name.is_empty() || states.insert(key, state).is_some() {
            return Err(unreadable());
        }
    }
    Ok(Status(states))
}

#[cfg(test)]
mod tests;
