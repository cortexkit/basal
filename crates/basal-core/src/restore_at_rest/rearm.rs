//! Schedule changes inside the transaction that finishes a backup review.

use super::{ReminderOutcome, binding::Binding, review::Review, stopped::RESTORE_HOLD};
use crate::{CoreError, Result, schedule::table};
use rusqlite::{Transaction, params};
use std::collections::BTreeSet;

#[cfg(test)]
mod tests;

/// `selected` is empty for Keep all off, otherwise it comes from the review
/// recomputed in this transaction. Never use ordinary Resume here: it can clear
/// a lost permission and make an overdue reminder ring immediately.
pub(super) fn apply(
    tx: &Transaction<'_>,
    binding: &Binding,
    selected: &BTreeSet<String>,
    review: Option<&Review>,
) -> Result<()> {
    let now = crate::clock::write_time()
        .ok_or_else(|| CoreError::Store("restoring schedules requires a store write".into()))?;
    let summary = &binding.summary;
    let cutoff = binding.watermark.effective_cutoff(summary).max(now);
    let when = table::from_ms(cutoff, "restore schedule cutoff")?;
    // enable() leaves a running schedule untouched, including any old due time.
    // Preparation stops every schedule and discards all planned fires.
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM schedules WHERE state='active')
             OR EXISTS(SELECT 1 FROM schedule_fires)",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(CoreError::Corrupt(
            "scheduled work survived restore preparation".into(),
        ));
    }
    let missed: BTreeSet<_> = summary
        .reminders
        .iter()
        .filter(|r| r.outcome != ReminderOutcome::Upcoming || r.due_ms <= cutoff)
        .map(|r| (r.flow_id.as_str(), r.due_ms))
        .collect();
    let has_missed = |id: &str| {
        missed
            .range((id, i64::MIN)..=(id, i64::MAX))
            .next()
            .is_some()
    };
    let held: BTreeSet<_> = summary.held_flow_ids.iter().map(String::as_str).collect();
    if selected
        .iter()
        .any(|id| !held.contains(id.as_str()) || has_missed(id))
    {
        return Err(CoreError::Corrupt(
            "invalid selection of restored schedules".into(),
        ));
    }

    // End only the bound lifetime. A pause that predates the backup isn't
    // part of this review. A missed run of a previous version must not end a
    // newer schedule of the same automation. Do not send an expiry notice;
    // the new computer will report the current set on its first live read.
    for end in binding.watermark.end_facts() {
        let id = &end.flow_id;
        if review.is_some_and(|review| review.timing_unknown(id)) {
            continue;
        }
        let expired = end.end_ms.is_some_and(|at| at <= cutoff);
        if expired && selected.contains(id) {
            return Err(CoreError::Corrupt(
                "selected an expired restored watch".into(),
            ));
        }
        if !expired && !has_missed(id) {
            continue;
        }
        if !expired {
            let Some(schedule) = table::load(tx, id)? else {
                continue;
            };
            let crate::schedule::When::At { at } = schedule.compiled()?.when else {
                continue;
            };
            if !missed.contains(&(id.as_str(), at.as_millisecond())) {
                continue;
            }
        }
        tx.execute(
            "UPDATE flows SET removed=1,removed_at=?3 WHERE flow_id=?1 AND removed=0
             AND state='disabled' AND disabled_by=?4
             AND EXISTS (SELECT 1 FROM template_instances WHERE flow_id=?1 AND incarnation=?2)",
            params![id, end.incarnation, now, RESTORE_HOLD],
        )?;
    }
    for id in selected {
        let paused: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND state='disabled'
             AND disabled_by=?2 AND removed=0)",
            params![id, RESTORE_HOLD],
            |row| row.get(0),
        )?;
        if !paused
            || crate::install::restore_enable_flag(tx, id, now)?
                != crate::install::EnableChange::Enabled
        {
            return Err(CoreError::Corrupt("restore pause no longer matches".into()));
        }
        table::enable(tx, id, when)?;
    }
    Ok(())
}
