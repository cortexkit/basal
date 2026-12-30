//! Leave donor pauses in place without carrying donor decisions to this copy.

use rusqlite::{Transaction, params};

use super::stopped::RESTORE_HOLD;
use crate::{
    Result, install,
    replacement::{RECEIPT_KEY, STAGED_PREFIX, VETO_KEY},
    replacement_stop::{self as stop, Stop},
};

pub(super) fn convert_donor_stops(tx: &Transaction<'_>, restored_at_ms: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM meta WHERE key IN (?1,?2) OR key GLOB ?3 || '*'",
        params![RECEIPT_KEY, VETO_KEY, STAGED_PREFIX],
    )?;

    let rows = tx
        .prepare(
            "SELECT substr(m.key,length(?1)+1), f.flow_id IS NOT NULL,
                    CASE WHEN f.state='disabled' THEN f.disabled_by END
             FROM meta m LEFT JOIN flows f ON f.flow_id=substr(m.key,length(?1)+1)
             WHERE m.key GLOB ?1 || '*'",
        )?
        .query_map([stop::KEY_PREFIX], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    for (id, has_row, disabled_by) in rows {
        let independent = disabled_by
            .as_deref()
            .filter(|&by| !matches!(by, RESTORE_HOLD | stop::ACTOR | stop::RETURN_ACTOR));
        if independent.is_some_and(install::is_operator) {
            stop::clear(tx, &id)?;
        } else if independent.is_some() || !has_row {
            // A requested Catalog copy may still await its first flow row. Keep
            // the pause so approving and creating that row cannot start the copy.
            if let Some(old) = stop::read(tx, &id)? {
                stop::write(
                    tx,
                    &id,
                    Stop {
                        replacement: false,
                        donor_pause: true,
                        returned_without_data: false,
                        ..old
                    },
                )?;
            }
        } else {
            let (by, reason) = Stop::default().labels();
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by=?2,disabled_reason=?3,disabled_at=?4
                 WHERE flow_id=?1",
                params![id, by, reason, restored_at_ms],
            )?;
            stop::clear(tx, &id)?;
        }
    }
    Ok(())
}
