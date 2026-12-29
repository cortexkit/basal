use jiff::Timestamp;
use rusqlite::{Transaction, params};

use super::{Windows, suppressed_plan_sql};
use crate::Result;
use crate::schedule::When;
use crate::schedule::table::{self, ScheduleRow, due_error, from_ms, to_ms};

pub(crate) fn apply_undo(
    tx: &Transaction<'_>,
    exchange_id: &str,
    from: Option<i64>,
    cutoff: i64,
) -> Result<()> {
    let through = from_ms(cutoff, "Undo timer cutoff")?;
    // Recurrence lookup is exclusive. Start one millisecond before the lower
    // bound so an occurrence exactly at the start of the window counts.
    let before = from
        .map(|from| from_ms(from - 1, "Undo timer lower bound"))
        .transpose()?;
    for row in table::list(tx)? {
        skip_schedule(tx, exchange_id, &row, before, from, through)?;
    }

    // Some fires outlive their schedule, and others remain after the next due
    // time advances. Add the window even if no schedule's next due time was skipped.
    tx.execute(
        "INSERT INTO undo_schedule_skips
             (flow_id, exchange_id, generation, current_from_ms, other_from_ms, through_ms)
         SELECT DISTINCT fire.flow_id, ?1, s.generation,
                CASE WHEN s.generation IS NOT NULL THEN ?2 END, ?2, ?3
         FROM schedule_fires fire LEFT JOIN schedules s USING (flow_id)
         WHERE fire.due_ms BETWEEN COALESCE(?2, ?4) AND ?3
         ON CONFLICT (flow_id, exchange_id) DO NOTHING",
        params![exchange_id, from, cutoff, i64::MIN],
    )?;

    let flows = tx
        .prepare("SELECT flow_id FROM undo_schedule_skips WHERE exchange_id=?1 ORDER BY flow_id")?
        .query_map([exchange_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let suppressed = suppressed_plan_sql("schedule_fires");
    let mut delete = tx.prepare(&format!(
        "DELETE FROM schedule_fires WHERE flow_id=?1 AND {suppressed}"
    ))?;
    for flow in flows {
        if !crate::agent_move::flow_held(tx, &flow)? {
            delete.execute([flow])?;
        }
    }
    Ok(())
}

fn skip_schedule(
    tx: &Transaction<'_>,
    exchange_id: &str,
    row: &ScheduleRow,
    before: Option<Timestamp>,
    from: Option<i64>,
    through: Timestamp,
) -> Result<()> {
    let compiled = row.compiled()?;
    let next_after = |after: Timestamp| {
        compiled
            .next_due_after(row.anchor, after)
            .map_err(|error| due_error(&row.flow_id, error))
    };
    let cutoff = to_ms(through);
    let has_regular = match compiled.when {
        When::At { at } => contains(from, cutoff, at),
        _ => next_after(before.map_or(row.anchor, |before| before.max(row.anchor)))?
            .is_some_and(|at| at <= through),
    };
    // A regular occurrence in the window also skips the current generation's
    // backlog from before the lower bound. Earlier generations keep those fires.
    let current_from = if has_regular { None } else { from };
    let skip_next = row
        .next_due
        .is_some_and(|at| contains(current_from, cutoff, at));
    if !has_regular && !skip_next {
        return Ok(());
    }
    tx.execute(
        "INSERT INTO undo_schedule_skips
             (flow_id, exchange_id, generation, current_from_ms, other_from_ms, through_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            row.flow_id,
            exchange_id,
            row.generation,
            current_from,
            from,
            cutoff
        ],
    )?;
    if skip_next && !crate::agent_move::flow_held(tx, &row.flow_id)? {
        // A one-shot is cleared, not fired or ended. The durable skip keeps
        // a paused reminder from getting this due time back on Resume.
        let mut next = next_after(through)?;
        if next.is_some() {
            // A previous exchange may also cover the first candidate after this
            // cutoff. Use exact membership so an uncovered date stays due.
            next = Windows::load(tx, row)?.first_allowed(row, &compiled, row.anchor, next)?;
        }
        tx.execute(
            "UPDATE schedules SET next_due_ms=?2, updated_at=?3 WHERE flow_id=?1",
            params![row.flow_id, next.map(to_ms), cutoff],
        )?;
        crate::template_events::enqueue_rescheduled(tx, &row.flow_id, cutoff)?;
    }
    Ok(())
}

fn contains(from: Option<i64>, through: i64, at: Timestamp) -> bool {
    let at = to_ms(at);
    at <= through && from.is_none_or(|from| from <= at)
}
