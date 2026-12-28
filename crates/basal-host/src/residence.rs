//! Fresh Fonso residence evidence and notifications that prompt a fresh read.

use crate::{identity_watch::MODULE, transport::Transport};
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

/// A positive epoch is a verified claim. Zero requires separate confirmation
/// that sharing is disabled. Neither a cached claim nor a missing row counts.
pub fn confirmed_here<'a>(
    transport: &dyn Transport,
    agents: impl Iterator<Item = &'a str>,
    deadline: Instant,
) -> BTreeMap<String, u64> {
    locations(transport, agents, deadline)
        .into_iter()
        .filter_map(|(id, location)| match location {
            Location::Here(epoch) => Some((id, epoch)),
            _ => None,
        })
        .collect()
}

/// Read fresh residence evidence by the deadline. An absent key says nothing
/// about an agent's residence.
pub fn locations<'a>(
    transport: &dyn Transport,
    agents: impl Iterator<Item = &'a str>,
    deadline: Instant,
) -> BTreeMap<String, Location> {
    const LIMIT: usize = 64;
    let read = |op, params| {
        let remaining = deadline.checked_duration_since(Instant::now())?;
        if remaining.is_zero() {
            return None;
        }
        transport
            .management_with_timeout(MODULE, op, params, remaining)
            .ok()
    };
    let ids: Vec<_> = agents.collect::<BTreeSet<_>>().into_iter().collect();
    let mut locations = BTreeMap::new();
    for batch in ids.chunks(LIMIT) {
        let Some(reply) = read("agent.where_many", json!({"agentIds":batch})) else {
            continue;
        };
        if let Some(confirmed) = decode_locations(batch, &reply) {
            locations.extend(confirmed);
        }
    }
    // A shared computer can report an unclaimed Fonso before it learns
    // which computer holds the claim.
    if locations.values().any(|loc| *loc == Location::Here(0))
        && !read("identity_log.status", json!({})).is_some_and(|reply| reply["state"] == "disabled")
    {
        locations.retain(|_, loc| *loc != Location::Here(0));
    }
    locations
}

fn decode_locations(batch: &[&str], reply: &Value) -> Option<BTreeMap<String, Location>> {
    let mut confirmed = BTreeMap::new();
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
        confirmed.insert(id.to_owned(), location);
    }
    Some(confirmed)
}
