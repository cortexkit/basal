//! Read and watch Connected Devices' local replacement notice.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::transport::{Transport, WireError};

pub const MODULE: &str = "callosum";
pub const CAPABILITY: &str = "replacement/v1";
pub const READ: &str = "callosum.replacement_read";
pub const WATCH: &str = "callosum.replacement_watch";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replacement {
    /// Opaque identity of this replacement, unchanged when it is kept.
    pub id: String,
    /// Account service time. Do not compare it with this computer's clock.
    pub at_ms: i64,
    /// Display name of the other computer, if the account supplied one.
    pub by: Option<String>,
    pub state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Replaced,
    Kept,
}

/// Read the local notice within one budget for connection, route and reply.
/// `None` means no known replacement, not a refusal or a failed read.
pub fn read(
    transport: &dyn Transport,
    timeout: Duration,
) -> Result<Option<Replacement>, WireError> {
    let reply = transport.management_with_timeout(MODULE, READ, json!({}), timeout)?;
    decode_body(&reply)
}

fn malformed() -> WireError {
    WireError::Unreadable("invalid Callosum replacement notice".into())
}

fn decode_body(body: &Value) -> Result<Option<Replacement>, WireError> {
    let row = body.get("replacement").ok_or_else(malformed)?;
    if row.is_null() {
        return Ok(None);
    }
    let id = row["id"]
        .as_str()
        .filter(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or_else(malformed)?;
    let at_ms = row["at_ms"]
        .as_i64()
        .filter(|at_ms| *at_ms >= 0)
        .ok_or_else(malformed)?;
    let by = match row.get("by") {
        None => None,
        Some(Value::String(name)) => Some(name.clone()),
        Some(_) => return Err(malformed()),
    };
    let state = match row["state"].as_str() {
        Some("replaced") => State::Replaced,
        Some("kept") => State::Kept,
        _ => return Err(malformed()),
    };
    Ok(Some(Replacement {
        id: id.into(),
        at_ms,
        by,
        state,
    }))
}

fn decode_notice(bytes: &[u8]) -> Result<Option<Replacement>, WireError> {
    let body = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    decode_body(&body)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Notice(Option<Replacement>),
    Stop,
}

pub trait Subscription: Send {
    /// Wait for the initial notice or a change, unless asked to stop. A
    /// stream error is not a notice; drop the subscription when done.
    fn next(&mut self, stop: &mut watch::Receiver<bool>) -> Result<Next, WireError>;
}

pub(crate) struct SubcWatch {
    pub handle: tokio::runtime::Handle,
    pub subscription: subc_client_rs::consumer::Subscription,
}

impl Subscription for SubcWatch {
    fn next(&mut self, stop: &mut watch::Receiver<bool>) -> Result<Next, WireError> {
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
                        Ok(()) => Err(WireError::Unknown("Callosum replacement watch ended".into())),
                        Err(error) => Err(crate::transport::map_error(error)),
                    },
                },
            }
        })
    }
}

#[cfg(test)]
#[path = "replacement_tests.rs"]
mod tests;
