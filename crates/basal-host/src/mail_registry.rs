//! Read the current local Mail routes as one snapshot. A partial list must
//! never look like the removal of an assignment on a later page.

use crate::transport::Transport;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Gmail,
    AppleMail,
}

impl Source {
    pub fn module_id(self) -> &'static str {
        match self {
            Self::Gmail => "plexus",
            Self::AppleMail => "cerebellum",
        }
    }
}

// Deliberately not Debug: addresses must not end up in diagnostics.
#[derive(Deserialize)]
pub struct Assignment {
    pub agent_id: String,
    pub assignment_id: String,
    #[serde(deserialize_with = "counter")]
    pub revision: u64,
    pub address: String,
    pub source: Source,
    pub computer_id: String,
    module_id: String,
}

pub struct Snapshot {
    pub log_position: u64,
    pub assignments: Vec<Assignment>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unavailable {
    Transport,
    NotCurrent,
    Invalid,
    Incomplete,
}

#[derive(Deserialize)]
struct Page {
    sync_state: String,
    #[serde(deserialize_with = "counter")]
    log_position: u64,
    assignments: Vec<Assignment>,
    next_cursor: Option<String>,
}

fn counter<'de, D: serde::Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
    let text = String::deserialize(input)?;
    text.parse::<u64>()
        .ok()
        .filter(|value| value.to_string() == text)
        .ok_or_else(|| serde::de::Error::custom("invalid decimal counter"))
}

/// A single deadline covers the entire read, not one timeout per page.
pub fn active(transport: &dyn Transport, deadline: Instant) -> Result<Snapshot, Unavailable> {
    collect(deadline, |params, remaining| {
        transport
            .management_with_timeout("entorhinal", "mail.active", params, remaining)
            .map_err(|_| Unavailable::Transport)
    })
}

fn collect(
    deadline: Instant,
    mut read: impl FnMut(Value, Duration) -> Result<Value, Unavailable>,
) -> Result<Snapshot, Unavailable> {
    let mut params = json!({});
    let mut seen = HashSet::new();
    let mut ids = HashSet::new();
    let mut addresses = HashSet::new();
    let mut assignments: Vec<Assignment> = Vec::new();
    let mut position = None;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Unavailable::Incomplete);
        }
        let value = read(params, left)?;
        // Serde also accepts positional arrays for structs. Neither an array
        // nor a malformed final cursor can prove a snapshot is complete.
        if !value["assignments"]
            .as_array()
            .is_some_and(|rows| rows.iter().all(Value::is_object))
            || value.get("next_cursor").is_some_and(|v| !v.is_string())
        {
            return Err(Unavailable::Invalid);
        }
        let page: Page = serde_json::from_value(value).map_err(|_| Unavailable::Invalid)?;
        if page.sync_state != "current" || position.is_some_and(|p| p != page.log_position) {
            return Err(Unavailable::NotCurrent);
        }
        position = Some(page.log_position);
        if page.assignments.is_empty() && page.next_cursor.is_some() {
            return Err(Unavailable::Incomplete);
        }
        for row in page.assignments {
            if row.source.module_id() != row.module_id
                || !valid_id(&row.assignment_id)
                || !valid_id(&row.agent_id)
                || !valid_id(&row.computer_id)
                || row.address.is_empty()
                || row.address.len() > 100
                || !row.address.bytes().all(|b| b.is_ascii_graphic())
                || !ids.insert(row.assignment_id.clone())
                || !addresses.insert(row.address.to_ascii_lowercase())
                || assignments.last().is_some_and(|last| {
                    last.computer_id != row.computer_id
                        || (&last.agent_id, &last.assignment_id)
                            >= (&row.agent_id, &row.assignment_id)
                })
            {
                return Err(Unavailable::Invalid);
            }
            assignments.push(row);
        }
        if Instant::now() >= deadline {
            return Err(Unavailable::Incomplete);
        }
        let Some(cursor) = page.next_cursor else {
            return Ok(Snapshot {
                log_position: page.log_position,
                assignments,
            });
        };
        if cursor.is_empty() || !seen.insert(cursor.clone()) {
            return Err(Unavailable::Incomplete);
        }
        params = json!({"cursor":cursor});
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && id.bytes().all(|b| b.is_ascii_graphic())
}

#[cfg(test)]
mod tests;
