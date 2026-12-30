//! The last confirmed local residence of a Fonso.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::{CoreError, Result};

const KEY_PREFIX: &str = "residence.epoch:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SavedEpoch {
    pub epoch: u64,
    pub move_returned: bool,
}

fn key(agent_id: &str) -> String {
    format!("{KEY_PREFIX}{agent_id}")
}

pub fn read(conn: &Connection, agent_id: &str) -> Result<Option<SavedEpoch>> {
    let value: Option<String> = conn
        .prepare_cached("SELECT value FROM meta WHERE key=?1")?
        .query_row([key(agent_id)], |row| row.get(0))
        .optional()?;
    value
        .map(|value| {
            serde_json::from_str(&value)
                .map_err(|error| CoreError::Corrupt(format!("invalid residence epoch: {error}")))
        })
        .transpose()
}

/// Save the confirmed local epoch and clear the flag left by an aborted move,
/// even if the epoch did not change.
pub fn record(tx: &Transaction<'_>, agent_id: &str, epoch: u64) -> Result<()> {
    let saved = SavedEpoch {
        epoch,
        move_returned: false,
    };
    if read(tx, agent_id)? != Some(saved) {
        write(tx, agent_id, saved)?;
    }
    Ok(())
}

pub fn mark_move_returned(tx: &Transaction<'_>, agent_id: &str) -> Result<()> {
    set_move_returned(tx, agent_id, true)
}

pub fn clear_move_returned(tx: &Transaction<'_>, agent_id: &str) -> Result<()> {
    set_move_returned(tx, agent_id, false)
}

fn set_move_returned(tx: &Transaction<'_>, agent_id: &str, move_returned: bool) -> Result<()> {
    if let Some(mut saved) = read(tx, agent_id)?
        && saved.move_returned != move_returned
    {
        saved.move_returned = move_returned;
        write(tx, agent_id, saved)?;
    }
    Ok(())
}

fn write(tx: &Transaction<'_>, agent_id: &str, saved: SavedEpoch) -> Result<()> {
    let value = serde_json::to_string(&saved).map_err(|e| CoreError::Invalid(e.to_string()))?;
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key(agent_id), value],
    )?;
    Ok(())
}

pub fn delete(tx: &Transaction<'_>, agent_id: &str) -> Result<()> {
    tx.execute("DELETE FROM meta WHERE key=?1", [key(agent_id)])?;
    Ok(())
}

pub(crate) fn delete_all(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "DELETE FROM meta WHERE key GLOB ?1",
        [format!("{KEY_PREFIX}*")],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
