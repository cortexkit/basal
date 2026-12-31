use rusqlite::{Transaction, params};

use crate::{CoreError, Result, events::restore};

#[cfg(test)]
mod tests;

/// Keeps the boundary with the flow ID, even when it is paused, removed, or
/// only exists as a Catalog intent. On release the writer's present time is
/// the latest possible cutoff; known copied receipts still deduplicate events.
pub(super) fn record(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let mut flows =
        tx.prepare_cached("SELECT flow_id FROM flows UNION SELECT flow_id FROM catalog_copies")?;
    for flow in flows.query_map([], |row| row.get::<_, String>(0))? {
        advance(tx, &flow?, now)?;
    }
    Ok(())
}

fn set(tx: &Transaction<'_>, key: &str, cutoff_ms: i64) -> Result<()> {
    let mut upsert = tx.prepare_cached(
        "INSERT INTO meta(key,value) VALUES (?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
    )?;
    upsert.execute(params![key, cutoff_ms.to_string()])?;
    Ok(())
}

/// A new local approval does not take pre-approval events.
pub(super) fn advance(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<i64> {
    let key = restore::key(flow);
    restore::floor(tx, &key)?;
    set(tx, &key, now)?;
    tx.prepare_cached("DELETE FROM meta WHERE key=?1")?
        .execute([reminder_key(flow)])?;
    Ok(now)
}

fn reminder_key(flow: &str) -> String {
    format!("restore.reminder_floor:{flow}")
}

pub(crate) fn correct_live(tx: &Transaction<'_>, flow: &str, old: i64, now: i64) -> Result<()> {
    // Let event delivery recover without changing which reminders Resume
    // considers missed. Keep the boundary from before the first live setback.
    tx.prepare_cached("INSERT OR IGNORE INTO meta(key,value) VALUES (?1,?2)")?
        .execute(params![reminder_key(flow), old.to_string()])?;
    set(tx, &restore::key(flow), now)
}

fn correct(tx: &Transaction<'_>, key: &str, now: i64) -> Result<Option<i64>> {
    let old = restore::floor(tx, key)?;
    if old.is_some_and(|floor| floor > now) {
        set(tx, key, now)?;
    }
    Ok(old.map(|floor| floor.min(now)))
}

pub(crate) fn correct_flow(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<Option<i64>> {
    let Some(event_floor) = correct(tx, &restore::key(flow), now)? else {
        return Ok(None);
    };
    Ok(Some(
        restore::floor(tx, &reminder_key(flow))?.map_or(event_floor, |floor| floor.min(now)),
    ))
}

pub(crate) fn correct_all(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let keys = tx
        .prepare(
            "SELECT key FROM meta WHERE key>='restore.event_floor:' AND key<'restore.event_floor;'",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for key in keys {
        match correct(tx, &key, now) {
            // Event admission already refuses this flow's notices. A damaged
            // floor should not hold the other automations off at startup.
            Ok(_) | Err(CoreError::Corrupt(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
