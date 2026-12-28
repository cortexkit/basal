use std::collections::BTreeSet;

use rusqlite::Transaction;

use super::finish::refuse_selected;
use crate::{CoreError, Result, packages::catalog_copies};

/// Complete Catalog removals that were deferred while a Fonso was frozen for
/// a move, after preparation drops the holds for unfinished moves.
/// The caller retires copied requests before this step and handles old outboxes
/// separately. Finishing the removal here must not create any new work.
pub(super) fn finish(tx: &Transaction<'_>, selected: &BTreeSet<String>, now_ms: i64) -> Result<()> {
    let copies = CatalogCopy::read(tx, None)?;
    for copy in &copies {
        copy.check_selection(selected)?;
        copy.check_quiet("deferred Catalog removal")?;
    }
    for copy in copies {
        copy.detach(tx, now_ms)?;
    }
    Ok(())
}

pub(super) fn withdraw(
    tx: &Transaction<'_>,
    package: &str,
    generation: i64,
    selected: &BTreeSet<String>,
    now_ms: i64,
) -> Result<()> {
    for copy in CatalogCopy::read(tx, Some(package))? {
        copy.check_selection(selected)?;
        if !catalog_copies::defer_detach_if_held(tx, &copy.flow, &copy.agent, generation)? {
            copy.check_quiet("Catalog withdrawal")?;
            copy.detach(tx, now_ms)?;
        }
    }
    Ok(())
}

struct CatalogCopy {
    flow: String,
    package: String,
    agent: String,
    owned: bool,
    live: bool,
    pending: bool,
}

impl CatalogCopy {
    fn read(tx: &Transaction<'_>, withdrawal: Option<&str>) -> Result<Vec<Self>> {
        // A withdrawal leaves earlier deferrals alone and does not detach a
        // copy again after settling its interrupted move above.
        Ok(tx
            .prepare(
                "WITH copies AS (
                     SELECT * FROM catalog_copies c
                     WHERE ?1 IS NULL AND c.detach_deferred='moving' AND c.detach_generation IS NOT NULL
                       AND NOT EXISTS(SELECT 1 FROM agent_move_holds h WHERE h.agent_id=c.agent_id)
                     UNION ALL
                     SELECT * FROM catalog_copies
                     WHERE package=?1 AND detach_deferred IS NULL AND detach_generation IS NULL
                       AND (removed_by IS NOT 'catalog' OR intent<>'off')
                 )
                 SELECT c.flow_id,c.package,c.agent_id,f.flow_id IS NOT NULL,
                        EXISTS(SELECT 1 FROM live_runs r WHERE r.flow_id=f.flow_id),
                        EXISTS(SELECT 1 FROM catalog_copy_cards a WHERE a.flow_id=c.flow_id AND a.state='pending')
                 FROM copies c LEFT JOIN flows f
                   ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
                 ORDER BY c.flow_id",
            )?
            .query_map([withdrawal], |row| {
                Ok(Self {
                    flow: row.get(0)?,
                    package: row.get(1)?,
                    agent: row.get(2)?,
                    owned: row.get(3)?,
                    live: row.get(4)?,
                    pending: row.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn check_selection(&self, selected: &BTreeSet<String>) -> Result<()> {
        if self.owned {
            refuse_selected(selected, &self.flow)?;
        }
        Ok(())
    }

    fn check_quiet(&self, reason: &str) -> Result<()> {
        if self.live {
            return Err(CoreError::Corrupt(format!(
                "live run remains for {reason} of {}",
                self.flow
            )));
        }
        if self.pending {
            return Err(CoreError::Corrupt(format!(
                "pending card remains for {reason} of {}",
                self.flow
            )));
        }
        Ok(())
    }

    fn detach(&self, tx: &Transaction<'_>, now_ms: i64) -> Result<()> {
        if catalog_copies::mark_detached_flow(tx, &self.flow, &self.package, &self.agent, now_ms)? {
            catalog_copies::clear_detached_flow_work(tx, &self.flow)?;
        }
        catalog_copies::clear_detached_intent(tx, &self.flow)
    }
}

#[cfg(test)]
pub(super) mod tests;
