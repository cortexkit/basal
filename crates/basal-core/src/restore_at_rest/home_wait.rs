//! Receiver-local waits for confirmation of a restored agent's home.

pub(super) mod refresh;

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{CoreError, Result, agent_move::restored_use, agent_retirement::is_agent};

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

pub(crate) fn recorded_wait(conn: &Connection, agent: &str) -> Result<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT value FROM meta WHERE key=?1")?
        .query_row([key(agent)], |row| row.get(0))
        .optional()?)
}

pub(crate) fn refuse_owner(conn: &Connection, agent: &str) -> Result<()> {
    if contains(conn, agent)? {
        return Err(CoreError::RestoreHomePending);
    }
    Ok(())
}

/// A SQL condition on an already resolved owner.
pub(crate) fn contains_sql(owner: &str) -> String {
    format!("EXISTS(SELECT 1 FROM meta AS home_wait WHERE home_wait.key='{PREFIX}' || {owner})")
}

/// Without an explicit owner, a flow belongs to its only author. Installing a
/// version can change that, and approval gives ownership to the version's author.
pub(crate) fn refuse_flow_install(conn: &Connection, flow: &str, author: &str) -> Result<()> {
    if blocks_execution(conn, flow)? {
        return Err(CoreError::RestoreHomePending);
    }
    refuse_owner(conn, author)
}

/// A version approval assigns the flow to its stored author, even when the
/// flow used to have no owner. Both the old and prospective owner matter.
pub(crate) fn blocks_approval(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    if blocks_execution(conn, flow)? {
        return Ok(true);
    }
    let author_waits =
        contains_sql("(SELECT author FROM installs WHERE flow_id=?1 AND version=?2)");
    Ok(conn
        .prepare_cached(&format!("SELECT {author_waits}"))?
        .query_row(params![flow, version], |row| row.get(0))?)
}

/// A SQL condition on a flow id. Find the effective owner before probing its
/// one meta key, so unrelated waits and other metadata are not visited.
pub(crate) fn blocks_execution_sql(flow: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM meta AS home_wait WHERE home_wait.key='{PREFIX}' || (
            SELECT COALESCE(home_flow.owner, (
                SELECT MIN(authored.author) FROM installs AS authored
                WHERE authored.flow_id=home_flow.flow_id
                HAVING COUNT(DISTINCT authored.author)=1
            )) FROM flows AS home_flow WHERE home_flow.flow_id={flow}
        ))"
    )
}

pub(crate) fn blocks_execution(conn: &Connection, flow: &str) -> Result<bool> {
    let waiting = blocks_execution_sql("?1");
    Ok(conn
        .prepare_cached(&format!("SELECT {waiting}"))?
        .query_row([flow], |row| row.get(0))?)
}

pub(crate) fn clear_in_tx(tx: &Transaction<'_>, agent: &str) -> Result<()> {
    if contains(tx, agent)? {
        tx.prepare_cached("DELETE FROM meta WHERE key=?1")?
            .execute([key(agent)])?;
        crate::agent_move::residence::changes::owe(agent);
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
