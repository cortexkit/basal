//! Receiver-local waits for confirmation of a restored agent's home.

pub(super) mod refresh;

use std::collections::BTreeSet;

use rusqlite::{Connection, Transaction, params};

use crate::{Result, agent_move::restored_use, agent_retirement::is_agent};

pub(crate) const PREFIX: &str = "restore.home.wait:";
// Exclusive upper bound of the prefix in the meta key's binary order.
pub(crate) const END: &str = "restore.home.wait;";

fn key(agent: &str) -> String {
    format!("{PREFIX}{agent}")
}

pub(crate) fn contains(conn: &Connection, agent: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM meta WHERE key=?1)")?
        .query_row([key(agent)], |row| row.get(0))?)
}

pub(crate) fn clear_in_tx(tx: &Transaction<'_>, agent: &str) -> Result<()> {
    if contains(tx, agent)? {
        tx.prepare_cached("DELETE FROM meta WHERE key=?1")?
            .execute([key(agent)])?;
    }
    Ok(())
}

pub(super) fn clear_all_in_tx(tx: &Transaction<'_>) -> Result<()> {
    tx.execute("DELETE FROM meta WHERE key>=?1 AND key<?2", [PREFIX, END])?;
    Ok(())
}

/// Capture the prepared owners before release retires or detaches any copies.
pub(super) fn record_in_tx(
    tx: &Transaction<'_>,
    run: &str,
    would_resume: &BTreeSet<String>,
) -> Result<()> {
    let mut proven = BTreeSet::new();
    for flow in would_resume {
        // The review asks only about agents, not local authors or the operator.
        if let Some(owner) = restored_use::flow_owner(tx, flow)?.filter(|owner| is_agent(owner)) {
            proven.insert(owner);
        }
    }
    let owners = restored_use::prepared_owners(tx)?;
    let mut insert = tx.prepare_cached("INSERT INTO meta(key,value) VALUES (?1,?2)")?;
    for owner in owners {
        if !proven.contains(&owner) {
            insert.execute(params![key(&owner), run])?;
        }
    }
    Ok(())
}
