//! A decision that a previously replaced computer counts again.

use crate::{CoreError, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementDecision {
    #[serde(deserialize_with = "read_machine_id")]
    machine_id: String,
    counts_again_ms: u64,
}

fn read_machine_id<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<String, D::Error> {
    let id = String::deserialize(input)?;
    if id.trim().is_empty() {
        return Err(serde::de::Error::custom("missing computer identity"));
    }
    Ok(id)
}

impl ReplacementDecision {
    /// Only the service's replacement decision counts. A later choice about
    /// a copy changes `counts_since_ms`, not `counts_again_ms`. Absence of the
    /// latter gives us nothing to apply and never erases an earlier receipt.
    pub fn from_registration(
        machine_id: Option<&str>,
        counts_again_ms: Option<u64>,
    ) -> Result<Option<Self>> {
        let Some(counts_again_ms) = counts_again_ms else {
            return Ok(None);
        };
        let machine_id = machine_id
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                CoreError::Invalid("replacement decision has no computer identity".into())
            })?;
        Ok(Some(Self {
            machine_id: machine_id.into(),
            counts_again_ms,
        }))
    }

    /// The service makes the number strictly increasing for one computer,
    /// even across clock changes. Another computer's receipt proves nothing.
    pub fn needs_pause(&self, receipt: Option<&Self>) -> bool {
        receipt.is_none_or(|old| {
            old.machine_id != self.machine_id || old.counts_again_ms < self.counts_again_ms
        })
    }

    pub(crate) fn machine_id(&self) -> &str {
        &self.machine_id
    }
}

#[cfg(test)]
#[path = "replacement_decision_tests.rs"]
mod tests;
