//! A local pause that stands even when a flow's visible stop ends.

use rusqlite::{Connection, OptionalExtension, Transaction, types::ValueRef};
use serde::{Deserialize, Serialize};

use crate::{CoreError, Result};

pub(crate) const ACTOR: &str = "operator:replacement";
pub(crate) const REASON: &str = "computer_replaced";
pub(crate) const RETURN_ACTOR: &str = "operator:residence_return";
pub(crate) const RETURN_REASON: &str = "returned_without_data";
pub(crate) const KEY_PREFIX: &str = "replacement_stop:";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stop {
    pub(crate) replacement: bool,
    pub(crate) donor_pause: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) returned_without_data: bool,
    /// Wall-clock time of the first write, not the service's `counts_again_ms`.
    pub(crate) at_ms: i64,
}

impl Stop {
    fn active(self) -> bool {
        self.replacement || self.donor_pause || self.returned_without_data
    }

    pub(crate) fn labels(self) -> (&'static str, &'static str) {
        if self.replacement {
            (ACTOR, REASON)
        } else if self.returned_without_data {
            (RETURN_ACTOR, RETURN_REASON)
        } else {
            ("operator:operator", "paused")
        }
    }
}

pub(crate) fn key(flow_id: &str) -> String {
    format!("{KEY_PREFIX}{flow_id}")
}

/// A present but unreadable record is still a stop, never permission to run.
pub(crate) fn read(conn: &Connection, flow_id: &str) -> Result<Option<Stop>> {
    Ok(conn
        .prepare_cached("SELECT value FROM meta WHERE key=?1")?
        .query_row([key(flow_id)], |row| {
            let stop: Option<Stop> = match row.get_ref(0)? {
                ValueRef::Text(bytes) => serde_json::from_slice(bytes).ok(),
                _ => None,
            };
            Ok(stop.filter(|s| s.active()).unwrap_or(Stop {
                replacement: true,
                ..Stop::default()
            }))
        })
        .optional()?)
}

pub(crate) fn write(tx: &Transaction, flow_id: &str, stop: Stop) -> Result<()> {
    if !stop.active() {
        tx.execute("DELETE FROM meta WHERE key=?1", [key(flow_id)])?;
    } else {
        let value = serde_json::to_string(&stop).map_err(|e| CoreError::Invalid(e.to_string()))?;
        tx.execute(
            "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value
             WHERE meta.value IS NOT excluded.value",
            rusqlite::params![key(flow_id), value],
        )?;
    }
    Ok(())
}

pub(crate) fn clear(tx: &Transaction, flow_id: &str) -> Result<()> {
    write(tx, flow_id, Stop::default())
}

pub(crate) fn clear_returned(tx: &Transaction, flow_id: &str) -> Result<()> {
    if let Some(mut stop) = read(tx, flow_id)?
        && stop.returned_without_data
    {
        stop.returned_without_data = false;
        write(tx, flow_id, stop)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "replacement_stop_tests.rs"]
mod tests;
