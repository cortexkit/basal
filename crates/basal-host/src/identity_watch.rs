//! Entorhinal's identity reads and the held-open management watch.

use std::collections::BTreeSet;
use std::time::Instant;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::transport::{Transport, WireError};

pub const MODULE: &str = "entorhinal";
pub const WATCH: &str = "agent.fleet_identity_watch";

#[derive(Debug, PartialEq, Eq)]
pub enum AgentIdentity {
    Live,
    Unknown,
    Retired,
    Merged(String),
}

pub fn resolve(transport: &dyn Transport, agent: &str) -> Result<AgentIdentity, WireError> {
    match transport.management(MODULE, "agent.resolve", json!({"agent_id": agent})) {
        Ok(reply) => decode_resolve(&reply, agent),
        Err(error) if error.refusal_code() == Some("unknown_agent") => Ok(AgentIdentity::Unknown),
        Err(error) => Err(error),
    }
}

fn decode_resolve(reply: &Value, agent: &str) -> Result<AgentIdentity, WireError> {
    let malformed = || WireError::Unreadable("invalid Entorhinal agent.resolve result".into());
    if reply["agent_id"].as_str() != Some(agent) {
        return Err(malformed());
    }
    match (reply["status"].as_str(), reply.get("merged_into")) {
        (Some("live"), Some(Value::Null)) => Ok(AgentIdentity::Live),
        (Some("unknown"), Some(Value::Null)) => Ok(AgentIdentity::Unknown),
        (Some("retired"), Some(Value::Null)) => Ok(AgentIdentity::Retired),
        (Some("merged"), Some(Value::String(target))) if !target.is_empty() && target != agent => {
            Ok(AgentIdentity::Merged(target.clone()))
        }
        _ => Err(malformed()),
    }
}

pub fn fleet(transport: &dyn Transport) -> Result<BTreeSet<String>, WireError> {
    let reply = transport.management(MODULE, "agent.fleet_identity", json!({}))?;
    decode_fleet(&reply)
}

fn decode_fleet(reply: &Value) -> Result<BTreeSet<String>, WireError> {
    let malformed =
        || WireError::Unreadable("invalid Entorhinal agent.fleet_identity result".into());
    let mut ids = BTreeSet::new();
    for row in reply["agents"].as_array().ok_or_else(malformed)? {
        let id = row["agentId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(malformed)?;
        if !ids.insert(id.to_owned()) {
            return Err(malformed());
        }
    }
    Ok(ids)
}

/// Application refusals and undecodable answers don't confirm anything and
/// aren't retried until the next notice. Only transport failures use backoff.
pub fn retry_resolution(error: &WireError) -> bool {
    matches!(
        error,
        WireError::NeverSent(_)
            | WireError::Unknown(_)
            | WireError::ScopeCut(_)
            | WireError::TimedOut(_)
    )
}

#[derive(Debug, PartialEq, Eq)]
pub struct Notice {
    pub token: String,
    pub resync: bool,
}

pub fn params(token: Option<&str>) -> Value {
    token.map_or_else(|| json!({}), |token| json!({"token":token}))
}

pub fn decode_notice(bytes: &[u8]) -> Result<Notice, WireError> {
    let malformed = || WireError::Unreadable("invalid Entorhinal identity watch notice".into());
    let body: Value = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    let token = body["token"]
        .as_str()
        .filter(|token| !token.is_empty())
        .ok_or_else(malformed)?;
    let resync = match body["kind"].as_str() {
        Some("resync") => true,
        Some("changes") => false,
        _ => return Err(malformed()),
    };
    Ok(Notice {
        token: token.into(),
        resync,
    })
}

pub enum Next {
    Notice(Notice),
    Deadline,
    Stop,
}

pub trait Subscription: Send {
    /// Wait for a notice, shutdown, or the next pending confirmation's retry.
    fn next(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<Next, WireError>;
}

pub(crate) struct SubcWatch {
    pub handle: tokio::runtime::Handle,
    pub subscription: subc_client_rs::consumer::Subscription,
}

impl Subscription for SubcWatch {
    fn next(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<Next, WireError> {
        if *stop.borrow() {
            return Ok(Next::Stop);
        }
        self.handle.block_on(async {
            tokio::select! {
                biased;
                _ = stop.changed() => Ok(Next::Stop),
                bytes = self.subscription.events().recv() => match bytes {
                    Some(bytes) => decode_notice(&bytes).map(Next::Notice),
                    None => match self.subscription.closed().await {
                        Ok(()) => Err(WireError::Unknown("Entorhinal identity watch ended".into())),
                        Err(error) => Err(crate::transport::map_error(error)),
                    },
                },
                () = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at.into()).await,
                        None => std::future::pending().await,
                    }
                } => Ok(Next::Deadline),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_watch_decodes_pinned_entorhinal_resumes_and_resyncs() {
        for (capture, resync, token) in [
            (
                include_str!(
                    "../../../test-vectors/agent-identity-reads-v1/entorhinal-85c27b70d/identity-resync.json"
                ),
                true,
                "0123456789abcdef:4",
            ),
            (
                include_str!(
                    "../../../test-vectors/agent-identity-reads-v1/entorhinal-85c27b70d/identity-changes.json"
                ),
                false,
                "0123456789abcdef:6",
            ),
        ] {
            let records: Value = serde_json::from_str(capture).unwrap();
            let record = &records[0];
            assert_eq!(record["op"], WATCH);
            assert_eq!(
                params(record["request"]["token"].as_str()),
                record["request"]
            );
            assert_eq!(record["frames"][0]["type"], "StreamData");
            let bytes = serde_json::to_vec(&record["frames"][0]["body"]).unwrap();
            assert_eq!(
                decode_notice(&bytes).unwrap(),
                Notice {
                    token: token.into(),
                    resync
                }
            );
        }
        assert_eq!(params(None), json!({}));
        assert_eq!(params(Some("cursor")), json!({"token":"cursor"}));
        assert!(decode_notice(br#"{"kind":"resync"}"#).is_err());
        let resumed: Value = serde_json::from_str(include_str!("../../../test-vectors/agent-identity-reads-v1/entorhinal-85c27b70d/identity-resumed.json")).unwrap();
        assert!(resumed[0]["frames"].as_array().unwrap().is_empty());
        assert_eq!(resumed[0]["request"], resumed[1]["request"]);
        assert!(
            decode_notice(&serde_json::to_vec(&resumed[1]["frames"][0]["body"]).unwrap()).is_ok()
        );
    }

    #[test]
    fn retirement_only_accepts_an_explicit_verdict_for_the_requested_agent() {
        let records: Value = serde_json::from_str(include_str!("../../../test-vectors/agent-identity-reads-v1/entorhinal-agent-identity-reads-v1.3/agent-resolve.json")).unwrap();
        for (record, expected) in records.as_array().unwrap().iter().zip([
            AgentIdentity::Live,
            AgentIdentity::Live,
            AgentIdentity::Retired,
            AgentIdentity::Unknown,
        ]) {
            assert_eq!(
                decode_resolve(
                    &record["reply"]["result"],
                    record["request"]["agent_id"].as_str().unwrap()
                )
                .unwrap(),
                expected
            );
        }
        let merged = json!({"status":"merged","agent_id":"old","merged_into":"new"});
        assert!(decode_resolve(&merged, "unrelated").is_err());
        assert!(
            decode_resolve(
                &json!({"status":"merged","agent_id":"old","merged_into":null}),
                "old"
            )
            .is_err()
        );
        assert!(!retry_resolution(&WireError::Unreadable(
            "malformed body".into()
        )));
        assert!(retry_resolution(&WireError::TimedOut("reply lost".into())));
    }

    #[test]
    fn identity_watch_requires_a_complete_fleet_identity_answer() {
        let records: Value = serde_json::from_str(include_str!("../../../test-vectors/agent-identity-reads-v1/entorhinal-agent-identity-reads-v1.3/fleet-identity.json")).unwrap();
        let ids = decode_fleet(&records[0]["reply"]["result"]).unwrap();
        assert_eq!(ids.len(), 3);
        assert!(ids.contains("agent_0000000000000001"));
        assert!(decode_fleet(&records[1]["reply"]["result"]).is_err());
        assert!(decode_fleet(&json!({"agents":[{"agentId":"dup"},{"agentId":"dup"}]})).is_err());
    }
}
