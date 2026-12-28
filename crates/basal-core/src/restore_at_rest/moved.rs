use rusqlite::{Transaction, params};
use serde_json::{Map, Value};

use crate::{
    CoreError,
    agent_move::{COPIED_PENDING, waiting},
};

/// Stop automatic checks for moves still awaiting approval in the backup.
/// The restore hold blocks new moves, so every pending row came from the backup.
/// A fresh request or move after the review can still supersede it.
pub(super) fn retire(tx: &Transaction<'_>) -> crate::Result<()> {
    let rows = tx
        .prepare(
            "SELECT flow_id,restore,last_check,retry_at IS NOT NULL OR retries<>0
             FROM agent_move_pending",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow_id, text, last_check, retrying) in rows {
        let mut restore: Map<String, Value> = serde_json::from_str(&text)
            .map_err(|error| CoreError::Corrupt(format!("move restore of {flow_id}: {error}")))?;
        if restore.get(COPIED_PENDING).and_then(Value::as_bool) != Some(true) {
            restore.insert(COPIED_PENDING.into(), Value::Bool(true));
            tx.execute(
                "UPDATE agent_move_pending SET restore=?2,retry_at=NULL,retries=0 WHERE flow_id=?1",
                params![flow_id, Value::Object(restore).to_string()],
            )?;
        } else if retrying {
            tx.execute(
                "UPDATE agent_move_pending SET retry_at=NULL,retries=0 WHERE flow_id=?1",
                [&flow_id],
            )?;
        }
        waiting::mark_pending_told(tx, &flow_id, last_check.as_deref())?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests;
