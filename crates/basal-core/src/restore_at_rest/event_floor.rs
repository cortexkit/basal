use rusqlite::{Transaction, params};

use crate::{Result, events::restore};

#[cfg(test)]
mod tests;

/// Keeps the boundary with the flow ID, even when it is paused, removed, or
/// only exists as a Catalog intent. An earlier restore may have seen a later
/// clock, so a new release must not lower its boundary.
pub(super) fn record(tx: &Transaction<'_>, cutoff_ms: i64) -> Result<()> {
    let mut flows =
        tx.prepare_cached("SELECT flow_id FROM flows UNION SELECT flow_id FROM catalog_copies")?;
    let mut upsert = tx.prepare_cached(
        "INSERT INTO meta(key,value) VALUES (?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
    )?;
    let cutoff = cutoff_ms.to_string();
    for flow in flows.query_map([], |row| row.get::<_, String>(0))? {
        let key = restore::key(&flow?);
        if restore::floor(tx, &key)?.is_none_or(|old| old < cutoff_ms) {
            upsert.execute(params![key, cutoff])?;
        }
    }
    Ok(())
}
