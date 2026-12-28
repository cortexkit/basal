use rusqlite::{OptionalExtension, Transaction};

use crate::{CoreError, Result};

pub(crate) fn key(flow: &str) -> String {
    format!("restore.event_floor:{flow}")
}

pub(crate) fn floor(tx: &Transaction<'_>, key: &str) -> Result<Option<i64>> {
    tx.prepare_cached("SELECT value FROM meta WHERE key=?1")?
        .query_row([key], |row| {
            Ok(row.get_ref(0)?.as_str().ok().and_then(|text| {
                text.parse::<i64>()
                    .ok()
                    .filter(|value| value.to_string() == text)
            }))
        })
        .optional()?
        .map(|value| value.ok_or_else(|| CoreError::Corrupt("invalid restore event floor".into())))
        .transpose()
}
