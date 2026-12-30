//! Fresh Fonso residence evidence and notifications that prompt a fresh read.

use crate::{
    identity_watch::MODULE,
    transport::{Transport, WireError},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

#[cfg(test)]
mod tests;
mod watch;

pub use watch::{Next, Subscription};
pub(crate) use watch::{SubcWatch, WATCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    /// A positive epoch identifies a claim. Zero means sharing is confirmed off.
    Here(u64),
    Elsewhere(u64),
    Archived(String),
}

/// A fresh claim or archive row whose residence facts are all usable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocationFacts {
    pub location: Location,
    pub holder: Option<String>,
    pub cut_id: Option<String>,
    /// An in-progress move was reported, regardless of its step.
    pub moving: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    Decoded,
    Failed,
    Undecodable,
    Unsupported,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LocationBatch {
    pub agent_ids: Vec<String>,
    pub outcome: BatchOutcome,
}

#[derive(Debug, Default)]
pub struct Locations {
    /// Missing facts are not evidence of a departure or a return.
    pub facts: BTreeMap<String, LocationFacts>,
    /// A decoded batch may have no usable facts at all.
    pub batches: Vec<LocationBatch>,
    legacy: BTreeMap<String, Location>,
}

/// A positive epoch is a verified claim. Zero requires separate confirmation
/// that sharing is disabled. Neither a cached claim nor a missing row counts.
pub fn confirmed_here<'a>(
    transport: &dyn Transport,
    agents: impl Iterator<Item = &'a str>,
    deadline: Instant,
) -> BTreeMap<String, u64> {
    locations(transport, agents, deadline)
        .legacy
        .into_iter()
        .filter_map(|(id, location)| match location {
            Location::Here(epoch) => Some((id, epoch)),
            _ => None,
        })
        .collect()
}

/// Read fresh residence evidence by the deadline, along with which batches
/// need to be retried rather than waiting for the next notification.
pub fn locations<'a>(
    transport: &dyn Transport,
    agents: impl Iterator<Item = &'a str>,
    deadline: Instant,
) -> Locations {
    const LIMIT: usize = 64;
    let read = |op, params| {
        let remaining = deadline.checked_duration_since(Instant::now())?;
        if remaining.is_zero() {
            return None;
        }
        Some(transport.management_with_timeout(MODULE, op, params, remaining))
    };
    let ids: Vec<_> = agents.collect::<BTreeSet<_>>().into_iter().collect();
    let mut locations = Locations::default();
    for batch in ids.chunks(LIMIT) {
        let outcome = match read("agent.where_many", json!({"agentIds":batch})) {
            Some(Ok(reply)) => match decode_locations(batch, &reply) {
                Some(decoded) => {
                    locations.legacy.extend(decoded.legacy);
                    locations.facts.extend(decoded.facts);
                    BatchOutcome::Decoded
                }
                None => BatchOutcome::Undecodable,
            },
            Some(Err(error)) if error.refusal_code() == Some("unknown_op") => {
                BatchOutcome::Unsupported
            }
            Some(Err(WireError::Unreadable(_))) => BatchOutcome::Undecodable,
            Some(Err(_)) | None => BatchOutcome::Failed,
        };
        locations.batches.push(LocationBatch {
            agent_ids: batch.iter().map(|&id| id.to_owned()).collect(),
            outcome,
        });
    }
    // A shared computer can report an unclaimed Fonso before it learns
    // which computer holds the claim.
    if locations
        .legacy
        .values()
        .any(|loc| *loc == Location::Here(0))
        && !read("identity_log.status", json!({}))
            .is_some_and(|reply| reply.is_ok_and(|reply| reply["state"] == "disabled"))
    {
        locations.legacy.retain(|_, loc| *loc != Location::Here(0));
    }
    locations
}

#[derive(Default)]
struct DecodedLocations {
    facts: BTreeMap<String, LocationFacts>,
    legacy: BTreeMap<String, Location>,
}

fn decode_locations(batch: &[&str], reply: &Value) -> Option<DecodedLocations> {
    let mut confirmed = DecodedLocations::default();
    let mut seen = BTreeSet::new();
    for row in reply["agents"].as_array()? {
        let id = row["agent_id"].as_str()?;
        if batch.binary_search(&id).is_err() || !seen.insert(id) {
            return None;
        }
        if row["known"] != true || row["stale"] != false {
            continue;
        }
        let location = match (row["status"].as_str(), row["epoch"].as_u64()) {
            (Some("held_here"), Some(epoch @ 1..)) => Location::Here(epoch),
            // When a local claim is replaced, Entorhinal can report the
            // remote epoch with both holder fields null.
            (Some("held_elsewhere"), Some(epoch @ 1..)) => Location::Elsewhere(epoch),
            (Some("unclaimed"), Some(0)) if row.get("holder") == Some(&Value::Null) => {
                Location::Here(0)
            }
            (Some("archived"), _) => {
                let Some(archive_id) = row["archive_id"].as_str().filter(|id| !id.is_empty())
                else {
                    continue;
                };
                Location::Archived(archive_id.to_owned())
            }
            _ => continue,
        };
        if location != Location::Here(0)
            && let Some(facts) = decode_facts(row, &location)
        {
            confirmed.facts.insert(id.to_owned(), facts);
        }
        confirmed.legacy.insert(id.to_owned(), location);
    }
    Some(confirmed)
}

fn decode_facts(row: &Value, location: &Location) -> Option<LocationFacts> {
    fn nullable_string(value: &Value) -> Option<Option<String>> {
        match value {
            Value::Null => Some(None),
            Value::String(value) if !value.is_empty() => Some(Some(value.clone())),
            _ => None,
        }
    }

    Some(LocationFacts {
        location: location.clone(),
        holder: match (row.get("holder"), location) {
            // An archived Fonso is on no computer, so its row has no holder.
            (None, Location::Archived(_)) => None,
            (holder, _) => nullable_string(holder?)?,
        },
        cut_id: nullable_string(row.get("cut_id")?)?,
        moving: match row.get("moving") {
            None | Some(Value::Null) => false,
            Some(Value::Object(_)) => true,
            _ => return None,
        },
    })
}
