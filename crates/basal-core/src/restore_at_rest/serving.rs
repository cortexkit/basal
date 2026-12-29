use std::collections::BTreeSet;

use rusqlite::{Connection, params};

use super::{
    binding::{Binding, LocalInitialization},
    positions,
    stopped::RESTORE_HOLD,
};
use crate::{CoreError, Result};

pub(crate) fn validate_serving(conn: &Connection, binding: &Binding) -> Result<()> {
    let summary = &binding.summary;
    if matches!(
        binding.initialization,
        LocalInitialization::NotInitialized { .. }
    ) {
        // After initialization these tables can contain legitimate local work.
        // The binding alone still checks the integrity of the saved exclusions.
        require_none(
            conn,
            "SELECT run_id FROM codemode_runs AS source
             WHERE NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=source.run_id)
             UNION ALL
             SELECT run_id FROM codemode_tool_calls AS source
             WHERE NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=source.run_id)
             UNION ALL
             SELECT run_id FROM codemode_scopes AS source
             WHERE NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=source.run_id)",
            "copied program missing from restored_programs",
        )?;
        positions::check_copied(conn, &summary.old_rows_through)?;
    }
    require_none(conn, "SELECT 1 FROM live_runs", "live flow runs remain")?;
    require_none(
        conn,
        "SELECT 1 FROM flows WHERE removed=0 AND state IS NOT 'disabled'",
        "an unremoved flow is not disabled",
    )?;
    require_none(
        conn,
        "SELECT 1 FROM codemode_runs AS run JOIN restored_programs USING (run_id)
         WHERE run.status='running'",
        "a restored program is still running",
    )?;

    if summary
        .counts
        .flows_held
        .checked_add(summary.counts.flows_still_held)
        != Some(summary.held_flow_ids.len())
    {
        return Err(CoreError::Corrupt(
            "restore held flow count does not match the list".into(),
        ));
    }
    let mut seen = BTreeSet::new();
    let mut listed = conn.prepare(
        "SELECT EXISTS (SELECT 1 FROM flows
         WHERE flow_id=?1 AND removed=0 AND state='disabled' AND disabled_by=?2)",
    )?;
    for id in &summary.held_flow_ids {
        if !seen.insert(id) {
            return Err(CoreError::Corrupt(format!(
                "duplicate restore held flow {id}"
            )));
        }
        if !listed.query_row(params![id, RESTORE_HOLD], |row| row.get::<_, bool>(0))? {
            return Err(CoreError::Corrupt(format!(
                "listed flow {id} is not paused by restore"
            )));
        }
    }
    Ok(())
}

fn require_none(conn: &Connection, sql: &str, reason: &str) -> Result<()> {
    let exists: bool = conn.query_row(&format!("SELECT EXISTS ({sql})"), [], |row| row.get(0))?;
    if exists {
        return Err(CoreError::Corrupt(format!("restore hold: {reason}")));
    }
    Ok(())
}
