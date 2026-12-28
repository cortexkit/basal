use rusqlite::Transaction;

use crate::{CoreError, packages::catalog_copies};

/// Complete Catalog removals that were deferred while a Fonso was frozen for
/// a move, after preparation drops the holds for unfinished moves.
/// The caller retires copied requests before this step and handles old outboxes
/// separately. Finishing the removal here must not create any new work.
pub(super) fn finish(tx: &Transaction<'_>, now_ms: i64) -> crate::Result<()> {
    let copies = tx
        .prepare(
            "SELECT c.flow_id,c.package,c.agent_id,
                    EXISTS(SELECT 1 FROM live_runs r JOIN flows f USING (flow_id)
                           WHERE f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id),
                    EXISTS(SELECT 1 FROM catalog_copy_cards a WHERE a.flow_id=c.flow_id AND a.state='pending')
             FROM catalog_copies c
             WHERE c.detach_deferred='moving' AND c.detach_generation IS NOT NULL
               AND NOT EXISTS(SELECT 1 FROM agent_move_holds h WHERE h.agent_id=c.agent_id)
             ORDER BY c.flow_id",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    for (flow, _, _, live, pending) in &copies {
        if *live {
            return Err(CoreError::Corrupt(format!(
                "live run remains for deferred Catalog removal of {flow}"
            )));
        }
        if *pending {
            return Err(CoreError::Corrupt(format!(
                "pending card remains for deferred Catalog removal of {flow}"
            )));
        }
    }
    for (flow, package, agent, _, _) in copies {
        if catalog_copies::mark_detached_flow(tx, &flow, &package, &agent, now_ms)? {
            catalog_copies::clear_detached_flow_work(tx, &flow)?;
        }
        catalog_copies::clear_detached_intent(tx, &flow)?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests;
