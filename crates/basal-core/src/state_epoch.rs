//! Stored-value compatibility, changed only in the transaction admitting work.

#[cfg(test)]
#[path = "state_epoch_tests.rs"]
mod tests;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::error::Result;

pub fn recorded(conn: &Connection, flow_id: &str) -> Result<u32> {
    Ok(conn.query_row(
        "SELECT state_epoch FROM flows WHERE flow_id=?1",
        [flow_id],
        |r| r.get(0),
    )?)
}

fn catalog_epoch(conn: &Connection, flow_id: &str) -> Result<Option<Option<u32>>> {
    Ok(conn
        .query_row(
            "SELECT c.kv_epoch FROM catalog_copies c JOIN flows f
             ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
             WHERE c.flow_id=?1",
            [flow_id],
            |r| r.get(0),
        )
        .optional()?)
}

/// All live runs share the recorded epoch: admission cannot change it while
/// any of those runs still holds a slot, even if the run is suspended.
pub(crate) fn matches(conn: &Connection, flow_id: &str, epoch: u32) -> Result<bool> {
    if let Some(recorded) = catalog_epoch(conn, flow_id)? {
        return Ok(recorded == Some(epoch));
    }
    Ok(recorded(conn, flow_id)? == epoch)
}

/// Compare a named flow, or all instances when naming a template. Flow and
/// package ids have separate namespaces and can contain the same name.
pub fn would_reset(
    conn: &Connection,
    flow_id: &str,
    epoch: u32,
    all_instances: bool,
) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows WHERE ((?3 AND package=?1) OR (NOT ?3 AND flow_id=?1)) AND state_epoch<>?2)",
        params![flow_id, epoch, all_instances],
        |r| r.get(0),
    )?)
}

/// Durable reset history is the log: it cannot describe a rolled-back reset.
pub(crate) fn reset(tx: &Transaction, flow_id: &str, new_epoch: u32, now: i64) -> Result<()> {
    let catalog = catalog_epoch(tx, flow_id)?;
    let old_epoch = catalog
        .flatten()
        .map_or_else(|| recorded(tx, flow_id), Ok)?;
    if catalog.unwrap_or(Some(old_epoch)) != Some(new_epoch) {
        let keys_cleared = tx.execute("DELETE FROM kv WHERE flow_id=?1", [flow_id])?;
        if catalog.is_some() {
            tx.execute(
                "UPDATE catalog_copies SET kv_epoch=?2 WHERE flow_id=?1",
                params![flow_id, new_epoch],
            )?;
        }
        if old_epoch != new_epoch || keys_cleared != 0 {
            tx.execute(
                "UPDATE flows SET state_epoch=?2,last_state_reset_at=?3 WHERE flow_id=?1",
                params![flow_id, new_epoch, now],
            )?;
            tx.execute("INSERT INTO state_resets(flow_id,old_epoch,new_epoch,keys_cleared,at) VALUES (?1,?2,?3,?4,?5)", params![flow_id, old_epoch, new_epoch, crate::store::sqlite_integer(keys_cleared)?, now])?;
        }
    }
    Ok(())
}
