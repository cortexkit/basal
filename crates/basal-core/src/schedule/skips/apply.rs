use jiff::Timestamp;
use rusqlite::{Transaction, params};

use super::{Windows, planned_generation_sql, suppressed_plan_sql};
use crate::Result;
use crate::schedule::table::{self, ScheduleRow, due_error, from_ms, to_ms, version_sql};
use crate::schedule::{ScheduleState, When, fire_trigger_id};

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
    let mut skipped_one_times = Vec::new();
    for row in table::list(tx)? {
        if let Some(due) = skip_schedule(tx, exchange_id, &row, before, from, through)? {
            skipped_one_times.push((row.flow_id, due));
        }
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
    for (flow, due) in skipped_one_times {
        end_skipped_instance(tx, &flow, due, cutoff)?;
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
) -> Result<Option<Timestamp>> {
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
        return Ok(None);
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
    let one_time = match compiled.when {
        When::At { at } if has_regular && row.state == ScheduleState::Active => Some(at),
        _ => None,
    };
    if (!skip_next && one_time.is_none()) || crate::agent_move::flow_held(tx, &row.flow_id)? {
        return Ok(None);
    }
    if skip_next {
        // The durable skip also keeps a paused reminder from getting this due
        // time back on Resume.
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
        if next.is_some() {
            crate::template_events::enqueue_rescheduled(tx, &row.flow_id, cutoff)?;
        }
    }
    let Some(due) = one_time else {
        return Ok(None);
    };
    // Planning clears a one-time cursor before admission. A missing cursor
    // alone does not tell us that Undo skipped this occurrence.
    if row.next_due == Some(due) || (row.next_due.is_none() && has_current_plan(tx, row, due)?) {
        Ok(Some(due))
    } else {
        Ok(None)
    }
}

fn has_current_plan(tx: &Transaction<'_>, row: &ScheduleRow, due: Timestamp) -> Result<bool> {
    let generation = planned_generation_sql("fire");
    Ok(tx
        .prepare_cached(&format!(
            "SELECT EXISTS (SELECT 1 FROM schedule_fires fire
             WHERE fire.flow_id=?1 AND fire.due_ms=?2 AND fire.version=?3 AND {generation}=?4)"
        ))?
        .query_row(
            params![
                row.flow_id,
                to_ms(due),
                version_sql(row.version)?,
                row.generation
            ],
            |r| r.get(0),
        )?)
}

fn end_skipped_instance(
    tx: &Transaction<'_>,
    flow: &str,
    due: Timestamp,
    cutoff: i64,
) -> Result<()> {
    let trigger = fire_trigger_id(due);
    // End deletes all plans and captures live runs. Leave the instance open
    // if any work is still owed or a run for this date was already admitted.
    let can_end = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM template_instances t JOIN flows f USING(flow_id)
             WHERE f.flow_id=?1 AND f.state='enabled' AND f.removed=0 AND t.expires_at>?2
             AND NOT EXISTS (SELECT 1 FROM schedule_fires WHERE flow_id=?1)
             AND NOT EXISTS (SELECT 1 FROM live_runs WHERE flow_id=?1)
             AND NOT EXISTS (SELECT 1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?3)
             AND NOT EXISTS (SELECT 1 FROM run_history WHERE flow_id=?1 AND trigger_id=?3)
             AND NOT EXISTS (SELECT 1 FROM tombstones WHERE kind='trigger' AND key=?4))",
        )?
        .query_row(
            params![
                flow,
                cutoff,
                trigger,
                crate::admission::trigger_key(flow, &trigger)
            ],
            |r| r.get::<_, bool>(0),
        )?;
    if can_end {
        crate::templates::end_without_expiry_pass(tx, flow, cutoff)?;
    }
    Ok(())
}

fn contains(from: Option<i64>, through: i64, at: Timestamp) -> bool {
    let at = to_ms(at);
    at <= through && from.is_none_or(|from| from <= at)
}
