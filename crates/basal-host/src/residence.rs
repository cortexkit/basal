//! Fresh home claims for the Fonsos whose restored automations are under review.

use crate::{identity_watch::MODULE, transport::Transport};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

#[cfg(test)]
mod tests;

/// A positive epoch is a verified claim. Zero requires separate confirmation
/// that sharing is disabled. Neither a cached claim nor a missing row counts.
pub fn confirmed_here<'a>(
    transport: &dyn Transport,
    agents: impl Iterator<Item = &'a str>,
    deadline: Instant,
) -> BTreeMap<String, u64> {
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
    let mut homes = BTreeMap::new();
    for batch in ids.chunks(LIMIT) {
        let Some(reply) = read("agent.where_many", json!({"agentIds":batch})) else {
            continue;
        };
        if let Some(confirmed) = claims(batch, &reply) {
            homes.extend(confirmed);
        }
    }
    // A shared computer can report an unclaimed Fonso before it learns
    // which computer holds the claim.
    if homes.values().any(|&epoch| epoch == 0)
        && !read("identity_log.status", json!({})).is_some_and(|reply| reply["state"] == "disabled")
    {
        homes.retain(|_, epoch| *epoch != 0);
    }
    homes
}

fn claims(batch: &[&str], reply: &Value) -> Option<BTreeMap<String, u64>> {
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
        match (row["status"].as_str(), row["epoch"].as_u64()) {
            (Some("held_here"), Some(epoch @ 1..)) => {
                confirmed.insert(id.to_owned(), epoch);
            }
            (Some("unclaimed"), Some(0)) if row.get("holder") == Some(&Value::Null) => {
                confirmed.insert(id.to_owned(), 0);
            }
            _ => {}
        }
    }
    Some(confirmed)
}
