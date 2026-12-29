//! Store-local suppression of timer debt carried by Undo.

use jiff::Timestamp;
use rusqlite::{Connection, Transaction, params};

use super::due::DueScan;
use super::spec::CompiledSchedule;
use super::table::{ScheduleRow, due_error, from_ms, to_ms, version_sql};
use crate::Result;

#[cfg(test)]
mod apply;
#[cfg(test)]
pub(crate) use apply::apply_undo;

// Used both for the point check on a planned fire and to read whole ranges
// for recurrence scans. NULL generation is earlier than any known generation.
fn lower_bound(generation: &str) -> String {
    format!(
        "CASE WHEN skips.generation={generation} THEN skips.current_from_ms ELSE skips.other_from_ms END"
    )
}

/// A fire stored before generation tags has only a version. A matching version
/// is not enough: a fire at or before the anchor belongs to an earlier schedule.
pub(crate) fn planned_generation_sql(fire: &str) -> String {
    format!(
        "COALESCE({fire}.generation, (SELECT generation FROM schedules s
         WHERE s.flow_id={fire}.flow_id AND s.version={fire}.version AND s.anchor_ms<{fire}.due_ms))"
    )
}

fn suppressed_sql(flow: &str, generation: &str, due: &str) -> String {
    let from = lower_bound(generation);
    format!(
        "EXISTS (SELECT 1 FROM undo_schedule_skips skips WHERE skips.flow_id={flow}
         AND {due} BETWEEN COALESCE({from}, {min}) AND skips.through_ms)",
        min = i64::MIN,
    )
}

pub(crate) fn suppressed_plan_sql(fire: &str) -> String {
    suppressed_sql(
        &format!("{fire}.flow_id"),
        &planned_generation_sql(fire),
        &format!("{fire}.due_ms"),
    )
}

pub(super) fn suppresses(c: &Connection, row: &ScheduleRow, due: Timestamp) -> Result<bool> {
    Ok(
        c.prepare_cached(&format!("SELECT {}", suppressed_sql("?1", "?2", "?3")))?
            .query_row(params![row.flow_id, row.generation, to_ms(due)], |r| {
                r.get(0)
            })?,
    )
}

/// A fire without a stored generation can move from an earlier generation to
/// the current one when the anchor moves back past it. Keep the anchor if that
/// change would lose queued debt under an existing Undo window.
pub(super) fn preserves_legacy_debt(
    c: &Connection,
    row: &ScheduleRow,
    proposed_anchor: Timestamp,
) -> Result<bool> {
    let earlier = suppressed_sql("fire.flow_id", "NULL", "fire.due_ms");
    let current = suppressed_sql("fire.flow_id", "?5", "fire.due_ms");
    let would_lose = c
        .prepare_cached(&format!(
            "SELECT EXISTS (SELECT 1 FROM schedule_fires fire
             WHERE fire.flow_id=?1 AND fire.version=?2 AND fire.generation IS NULL
             AND fire.due_ms>?3 AND fire.due_ms<=?4 AND NOT {earlier} AND {current})"
        ))?
        .query_row(
            params![
                row.flow_id,
                version_sql(row.version)?,
                to_ms(proposed_anchor),
                to_ms(row.anchor),
                row.generation
            ],
            |r| r.get::<_, bool>(0),
        )?;
    Ok(!would_lose)
}

/// Drop skipped queued debt against the old generation, before deleting its
/// records. Remaining legacy fires all belong to an earlier generation of
/// the replacement, even if a later clock or rebind changes their anchor test.
pub(super) fn retire_for_replacement(
    tx: &Transaction,
    flow_id: &str,
    prior_generation: i64,
) -> Result<()> {
    let suppressed = suppressed_plan_sql("schedule_fires");
    tx.prepare_cached(&format!(
        "DELETE FROM schedule_fires WHERE flow_id=?1 AND {suppressed}"
    ))?
    .execute([flow_id])?;
    tx.execute(
        "UPDATE schedule_fires SET generation=?2 WHERE flow_id=?1 AND generation IS NULL",
        params![flow_id, prior_generation],
    )?;
    retire(tx, flow_id)
}

pub(super) fn retire(tx: &Transaction, flow_id: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM undo_schedule_skips WHERE flow_id=?1",
        [flow_id],
    )?;
    Ok(())
}

#[derive(Clone, Copy)]
struct Window {
    from: i64,
    through: i64,
}

pub(super) struct Windows {
    merged: Vec<Window>,
    // A repair may recompute a due time, but may not go back over a cutoff
    // the stored next due time already passed. This is not a skip window.
    repair_floor: Option<i64>,
}

impl Windows {
    pub(super) fn load(c: &Connection, row: &ScheduleRow) -> Result<Self> {
        let from = lower_bound("?2");
        let mut stmt = c.prepare_cached(&format!(
            "SELECT COALESCE({from}, {min}), through_ms FROM undo_schedule_skips skips
             WHERE flow_id=?1 ORDER BY 1, through_ms",
            min = i64::MIN,
        ))?;
        let mut merged: Vec<Window> = Vec::new();
        let mut repair_floor = None;
        for window in stmt.query_map(params![row.flow_id, row.generation], |r| {
            Ok(Window {
                from: r.get(0)?,
                through: r.get(1)?,
            })
        })? {
            let window = window?;
            if row.next_due.is_none_or(|next| window.through < to_ms(next)) {
                repair_floor =
                    Some(repair_floor.map_or(window.through, |ms: i64| ms.max(window.through)));
            }
            if let Some(last) = merged.last_mut()
                && window.from <= last.through.saturating_add(1)
            {
                last.through = last.through.max(window.through);
            } else {
                merged.push(window);
            }
        }
        Ok(Self {
            merged,
            repair_floor,
        })
    }

    pub(super) fn repair_from(&self, after: Timestamp) -> Result<Timestamp> {
        match self.repair_floor {
            Some(floor) if floor > to_ms(after) => from_ms(floor, "schedule skip cutoff"),
            _ => Ok(after),
        }
    }

    /// A due time retained before or between skip windows is already owed.
    /// Repair must keep that promise, even if the present rules differ.
    pub(super) fn preserves_debt(&self, next: Option<Timestamp>) -> bool {
        next.is_some_and(|next| {
            let due = to_ms(next);
            let i = self.merged.partition_point(|window| window.through < due);
            self.merged.get(i).is_some_and(|window| due < window.from)
        })
    }

    fn after_window(
        row: &ScheduleRow,
        compiled: &CompiledSchedule,
        anchor: Timestamp,
        window: Window,
    ) -> Result<Option<Timestamp>> {
        compiled
            .next_due_after(anchor, from_ms(window.through, "schedule skip cutoff")?)
            .map_err(|e| due_error(&row.flow_id, e))
    }

    pub(super) fn first_allowed(
        &self,
        row: &ScheduleRow,
        compiled: &CompiledSchedule,
        anchor: Timestamp,
        mut due: Option<Timestamp>,
    ) -> Result<Option<Timestamp>> {
        for &window in &self.merged {
            let Some(at) = due else { break };
            if to_ms(at) < window.from {
                break;
            }
            if to_ms(at) <= window.through {
                due = Self::after_window(row, compiled, anchor, window)?;
            }
        }
        Ok(due)
    }

    /// Scan only the unsuppressed ranges, with a shared counting budget and
    /// a bounded tail. In particular, a long skip costs one recurrence jump,
    /// not a walk through its occurrences or part of the catch-up budget.
    pub(super) fn scan(
        &self,
        row: &ScheduleRow,
        compiled: &CompiledSchedule,
        first: Timestamp,
        now: Timestamp,
        keep: usize,
        limit: u64,
    ) -> Result<(Option<DueScan>, Option<Timestamp>)> {
        let limit = limit.max(1);
        let mut whole: Option<DueScan> = None;
        let mut scan = |first, last| -> Result<Option<Timestamp>> {
            let remaining = limit.saturating_sub(whole.as_ref().map_or(0, |s| s.count));
            let part = compiled
                .scan(first, last, keep, remaining)
                .map_err(|e| due_error(&row.flow_id, e))?;
            let next = part.next;
            if let Some(whole) = &mut whole {
                whole.count += part.count.min(remaining);
                whole.count_is_lower_bound |= part.count_is_lower_bound || part.count > remaining;
                whole.newest.extend(part.newest);
                whole
                    .newest
                    .drain(..whole.newest.len().saturating_sub(keep));
            } else {
                whole = Some(part);
            }
            Ok(next)
        };
        let mut cursor = Some(first);
        for &window in &self.merged {
            let Some(at) = cursor else { break };
            if at > now || window.from > to_ms(now) {
                break;
            }
            if to_ms(at) > window.through {
                continue;
            }
            if to_ms(at) < window.from {
                scan(at, from_ms(window.from - 1, "schedule skip boundary")?)?;
            }
            cursor = Self::after_window(row, compiled, row.anchor, window)?;
        }
        if let Some(at) = cursor
            && at <= now
        {
            cursor = scan(at, now)?;
        }
        let next = self.first_allowed(row, compiled, row.anchor, cursor)?;
        if let Some(whole) = &mut whole {
            whole.next = next;
        }
        Ok((whole, next))
    }
}

#[cfg(test)]
pub(crate) fn fixture_skip(
    tx: &Transaction,
    flow: &str,
    exchange: &str,
    generation: Option<i64>,
    (current_from, other_from, through): (Option<i64>, Option<i64>, i64),
) -> Result<()> {
    tx.execute(
        "INSERT INTO undo_exchanges VALUES (?1,?1,?2,?3,zeroblob(32))",
        params![exchange, other_from.unwrap_or(0), through],
    )?;
    tx.execute(
        "INSERT INTO undo_schedule_skips VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            flow,
            exchange,
            generation,
            current_from,
            other_from,
            through
        ],
    )?;
    Ok(())
}
