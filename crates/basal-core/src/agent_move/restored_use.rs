//! Receiver-local evidence of whether a Fonso's restored automations were used.

use rusqlite::{Connection, OptionalExtension, Transaction, params, types::ValueRef};

use crate::{CoreError, Result, decisions::OPERATOR_ACTOR};

#[cfg(test)]
#[path = "restored_use_tests.rs"]
pub(crate) mod tests;

const PREFIX: &str = "restore.agent.use:";

/// Whether any local work has used this Fonso's automations since restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Unused,
    Used,
}

fn key(agent: &str) -> String {
    format!("{PREFIX}{agent}")
}

/// Reads the exact record for this Fonso. An invalid value is not absence.
pub fn read(conn: &Connection, agent: &str) -> Result<Option<State>> {
    let value = conn
        .query_row("SELECT value FROM meta WHERE key=?1", [key(agent)], |row| {
            Ok(match row.get_ref(0)? {
                ValueRef::Text(b"unused") => Some(State::Unused),
                ValueRef::Text(b"used") => Some(State::Used),
                _ => None,
            })
        })
        .optional()?;
    match value {
        None => Ok(None),
        Some(Some(state)) => Ok(Some(state)),
        Some(None) => Err(CoreError::Corrupt(
            "invalid restore agent use record".into(),
        )),
    }
}

/// Marks an automation owner's first local use in the transaction that records
/// the action. Missing or invalid records are left alone.
pub fn mark_used_in_tx(tx: &Transaction<'_>, agent: &str) -> Result<()> {
    tx.prepare_cached("UPDATE meta SET value='used' WHERE key=?1 AND value='unused'")?
        .execute([key(agent)])?;
    Ok(())
}

/// Capture the move inventory's owner before an edit can change attribution.
pub(crate) fn flow_owner(tx: &Transaction<'_>, flow: &str) -> Result<Option<String>> {
    Ok(tx
        .prepare_cached("SELECT agent_id FROM agent_move_flow_agents WHERE flow_id=?1")?
        .query_row([flow], |row| row.get(0))
        .optional()?)
}

/// Marks a use when the writer knows the flow but has not resolved its owner.
pub(crate) fn mark_flow_used_in_tx(tx: &Transaction<'_>, flow: &str) -> Result<()> {
    let owner = flow_owner(tx, flow)?;
    mark_owners_in_tx(tx, owner.as_deref(), None)
}

/// A version can involve both the current owner and a different author.
pub(crate) fn mark_owners_in_tx(
    tx: &Transaction<'_>,
    owner: Option<&str>,
    author: Option<&str>,
) -> Result<()> {
    for agent in owner
        .into_iter()
        .chain(author.filter(|a| Some(*a) != owner))
    {
        if !agent.is_empty() && agent != OPERATOR_ACTOR && !agent.starts_with("local:") {
            mark_used_in_tx(tx, agent)?;
        }
    }
    Ok(())
}

/// Seed an unused mark for tests of local actions after the restore hold ends.
#[cfg(any(test, feature = "test-support"))]
pub fn seed_unused_for_test(tx: &Transaction<'_>, agent: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,'unused') ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        [key(agent)],
    )?;
    Ok(())
}

/// Removes the record in the transaction that completes a move or archive.
pub fn clear_in_tx(tx: &Transaction<'_>, agent: &str) -> Result<()> {
    tx.execute("DELETE FROM meta WHERE key=?1", [key(agent)])?;
    Ok(())
}

/// Owners recorded at preparation, regardless of their first-use state.
pub(crate) fn prepared_owners(tx: &Transaction<'_>) -> Result<Vec<String>> {
    Ok(tx
        .prepare("SELECT substr(key,length(?1)+1) FROM meta WHERE key>=?1 AND key<?2")?
        .query_map([PREFIX, "restore.agent.use;"], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Rebuilds the records from the staged backup after unfinished moves end.
pub(crate) fn rebuild_in_tx(tx: &Transaction<'_>) -> Result<()> {
    tx.execute("DELETE FROM meta WHERE key GLOB ?1", [format!("{PREFIX}*")])?;
    // As in the move inventory, uninstalled and expired flows are still live
    // unless they are move or Catalog tombstones. A Catalog row can supply an
    // owner only when there is no flow row to attribute.
    tx.execute(
        "WITH owners(agent_id) AS (
            SELECT a.agent_id FROM agent_move_flow_agents a JOIN flows f USING(flow_id)
            WHERE COALESCE(f.removed_by,'') NOT LIKE 'moved:%'
              AND f.removed_by IS NOT 'catalog'
              AND f.agent_retirement IS NULL
              AND COALESCE(f.disabled_reason,'') <> 'agent_retired'
            UNION
            SELECT c.agent_id FROM catalog_copies c
            WHERE c.removed_by IS NULL
              AND NOT EXISTS (SELECT 1 FROM flows f WHERE f.flow_id=c.flow_id)
        )
        INSERT INTO meta(key,value)
        SELECT ?1 || o.agent_id,'unused' FROM owners o
        WHERE o.agent_id<>'' AND o.agent_id<>?2 AND o.agent_id NOT GLOB 'local:*'
          AND NOT EXISTS (SELECT 1 FROM agent_move_holds h
                          WHERE h.agent_id=o.agent_id AND h.kind IN ('moved','archived'))
          AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=o.agent_id)",
        params![PREFIX, OPERATOR_ACTOR],
    )?;
    Ok(())
}
