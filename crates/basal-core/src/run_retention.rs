//! Retention for log-backed runs and their SQLite finished-run history.
//! Successful log-backed runs have no payloads.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{Result, Store, admission::trigger_key, retention::PruneReport, run_store_sql as sql};

#[cfg(test)]
#[path = "run_retention_tests.rs"]
mod tests;

/// At most 128 candidates per maintenance pass, in transactions of 16 runs.
/// The connection is returned between chunks so admission and callbacks can run.
pub(crate) const RUN_CHUNK: usize = 16;
const BATCH: usize = crate::retention::BATCH;

// Filter before LIMIT so permanently open obligations cannot starve deletions.
const OBLIGATIONS: &str = "EXISTS (SELECT 1 FROM obligations o WHERE o.run_id=r.run_id AND o.state<>'settled') \
    OR EXISTS (SELECT 1 FROM classify_costs c WHERE c.kind='flow' AND c.run_id=r.run_id AND c.charged IS NULL) \
    OR EXISTS (SELECT 1 FROM decision_cards d WHERE d.run_id=r.run_id AND d.state='open') \
    OR EXISTS (SELECT 1 FROM broca_calls b WHERE b.run_id=r.run_id AND COALESCE(json_extract(b.snapshot,'$.acknowledged'),0)=0) \
    OR EXISTS (SELECT 1 FROM outbox o WHERE o.kind='refusal_committed' AND CAST(json_extract(o.body,'$.run_id') AS TEXT)=r.run_id)";

// A frozen or archived agent's flows are compared with the copy that was made of
// them, and a run missing here would count as a local change that stops the
// agent from being restored. An agent that moved away needs no such care.
fn not_kept_for_a_cut() -> String {
    format!(
        "NOT {}",
        crate::agent_move::held("r.flow_id", "hold.kind<>'moved'")
    )
}

const HISTORY_PREDICATES: &[(&str, &str)] = &[
    (
        "quarantine",
        "at<=?1 AND NOT EXISTS (SELECT 1 FROM run_identities r WHERE r.run_id=quarantine.run_id)",
    ),
    // The audit row is the only marker distinguishing a quarantined schedule
    // from one stopped by removal. Keep it until that disable is superseded.
    (
        "audit",
        "at<=?1 AND NOT EXISTS (SELECT 1 FROM run_identities r WHERE r.run_id=audit.run_id)
         AND NOT EXISTS (SELECT 1 FROM decision_cards d WHERE d.elicitation_id=audit.elicitation_id AND d.state='open')
         AND (action<>'schedule.corrupt' OR NOT EXISTS (
            SELECT 1 FROM schedules s WHERE s.state='disabled' AND s.updated_at<=audit.at
            AND s.flow_id=json_extract(CASE WHEN json_valid(audit.detail) THEN audit.detail END,'$.flow_id')))",
    ),
    (
        "outbox",
        "(kind IN ('flow.owner_notice','codemode.late_result_ready','attribution.fact','flow_copy_changed.v1') AND bus_published_at<=?1) \
          OR (kind NOT IN ('flow.owner_notice','codemode.late_result_ready','attribution.fact','flow_copy_changed.v1','refusal_committed') AND delivered_at<=?1)",
    ),
    ("schedule_dropped", "at<=?1"),
    (
        "decision_cards",
        "state<>'open' AND answered_at<=?1 AND NOT EXISTS (SELECT 1 FROM run_identities r WHERE r.run_id=decision_cards.run_id) AND (kind<>'reenable' OR EXISTS (SELECT 1 FROM decision_cards newer WHERE newer.kind='reenable' AND newer.flow_id=decision_cards.flow_id AND newer.instance>decision_cards.instance))",
    ),
];

// Live reservations are checked separately against a pre-transaction snapshot.
// Closing a live run records its outstanding calls as obligations, so their
// rate windows remain protected after the live accounting entries are removed.
const RATE_WINDOWS_PREDICATE: &str = "window_start + window_ms<=?1 AND NOT EXISTS (SELECT 1 FROM obligations o JOIN run_history r USING(run_id) WHERE r.flow_id=rate_windows.flow_id AND o.state<>'settled' AND o.audit_at>=rate_windows.window_start AND o.audit_at<rate_windows.window_start+rate_windows.window_ms)";

/// A finished run by its end and its ID, the order of `run_history_retention`.
pub(crate) type Position = (i64, String);

/// Before every run.
const START: Position = (i64::MIN, String::new());

// Names the index so that the planner walks the runs from the oldest on and
// never sorts every due run for one batch. `?1` and `?2` are the position to go
// on from, `?3` the cutoff.
fn candidates_sql(unsettled: bool) -> String {
    let predicate = if unsettled { "" } else { "NOT" };
    format!(
        "SELECT r.ended_at,r.run_id FROM run_history r INDEXED BY run_history_retention
         WHERE (r.ended_at,r.run_id)>(?1,?2) AND r.ended_at<=?3 AND {} AND {predicate} ({OBLIGATIONS})
         ORDER BY r.ended_at,r.run_id LIMIT {BATCH}",
        not_kept_for_a_cut()
    )
}

/// The oldest due runs after `from`: those with something unsettled, or those
/// with nothing.
fn candidates(
    conn: &Connection,
    from: &Position,
    cutoff: i64,
    unsettled: bool,
) -> Result<Vec<Position>> {
    let mut stmt = conn.prepare(&candidates_sql(unsettled))?;
    Ok(stmt
        .query_map(params![from.0, from.1, cutoff], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Finished runs considered for receipt removal in one transaction. Each one
/// costs a few index lookups and at most one small row update.
const RECEIPT_CHUNK: usize = 64;

// Names the index so that the planner can never fall back to reading the whole
// history. `?1` and `?2` are the saved position, `?3` the cutoff.
const RECEIPT_CANDIDATES: &str =
    "SELECT r.ended_at,r.run_id FROM run_history r INDEXED BY run_history_retention
    WHERE (r.ended_at,r.run_id)>(?1,?2) AND r.ended_at<=?3 ORDER BY r.ended_at,r.run_id";

/// Replies of the `flow` tool cleared in one transaction. A preview's reply can
/// hold several MB.
const FLOW_REPLY_CHUNK: usize = 16;

/// Clears the replies of `flow` calls that were saved before `cutoff` and keeps
/// their keys, so that a late repeat is still recognised and never acts again.
/// `saved_at` stays above zero, which tells such a call from one whose reply
/// was never saved. Returns whether more may be left.
pub(crate) fn clear_flow_replies(store: &Store, cutoff: i64) -> Result<bool> {
    const OLD: &str = "SELECT rowid FROM flow_tool_calls INDEXED BY flow_tool_calls_saved
         WHERE result IS NOT NULL AND saved_at < ?1";
    for _ in 0..BATCH / FLOW_REPLY_CHUNK {
        let due: bool = store.read(|conn| {
            Ok(conn.query_row(&format!("SELECT EXISTS({OLD})"), [cutoff], |r| r.get(0))?)
        })?;
        if !due {
            return Ok(false);
        }
        store.write(|tx| {
            tx.execute(
                &format!(
                    "UPDATE flow_tool_calls SET result=NULL, saved_at=max(saved_at,1)
                     WHERE rowid IN ({OLD} LIMIT {FLOW_REPLY_CHUNK})"
                ),
                [cutoff],
            )?;
            Ok(())
        })?;
    }
    Ok(true)
}

/// Replaces the receipts of runs that ended at or before `cutoff` with an empty
/// object, one batch per call, oldest run first. Returns whether a full batch
/// was read, so more may wait.
///
/// The position in `meta` moves past every run once. A run that still has
/// something unsettled at its turn is skipped and keeps its receipts until its
/// history row is pruned. With no run past the position, this only reads.
pub(crate) fn trim_receipts(store: &Store, cutoff: i64) -> Result<bool> {
    let runs = store.read(|conn| {
        let (ended_at, run_id) =
            sql::meta_position(conn, sql::RECEIPTS_TRIMMED)?.unwrap_or((i64::MIN, String::new()));
        let mut stmt = conn.prepare(&format!("{RECEIPT_CANDIDATES} LIMIT {BATCH}"))?;
        Ok(stmt
            .query_map(params![ended_at, run_id, cutoff], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<rusqlite::Result<Vec<(i64, String)>>>()?)
    })?;
    for chunk in runs.chunks(RECEIPT_CHUNK) {
        store.write(|tx| {
            let mut trim = tx.prepare_cached(&format!(
                "UPDATE run_history AS r SET receipts='{{}}' WHERE r.run_id=?1 AND r.receipts<>'{{}}' AND NOT ({OBLIGATIONS})"
            ))?;
            for (_, run_id) in chunk {
                trim.execute([run_id])?;
            }
            sql::set_meta_position(tx, sql::RECEIPTS_TRIMMED, chunk.last().expect("a chunk is never empty"))
        })?;
    }
    Ok(runs.len() == BATCH)
}

/// Records the run's trigger for good, so that it can never start a run again.
/// After a retry the trigger's record names its first run, so the retried run
/// gets one of its own. The cleanup of the run log deletes a file only once
/// every run in it has provably ended, and when a run's history is gone, a
/// record with its id is the only proof. That holds for a run that made no call
/// as well: it still wrote to the log.
pub(crate) fn tombstone_trigger(
    tx: &Transaction<'_>,
    flow_id: &str,
    trigger_id: &str,
    run_id: &str,
    at: i64,
) -> Result<()> {
    let key = trigger_key(flow_id, trigger_id);
    tx.execute(
        "INSERT OR IGNORE INTO tombstones(kind,key,run_id,pruned_at) VALUES('trigger',?1,?2,?3)",
        params![key, run_id, at],
    )?;
    // The table takes no third kind without a schema change. Earlier builds
    // recorded a retried run's write keys under this one, and a write key never
    // looks like a run id.
    tx.execute(
        "INSERT OR IGNORE INTO tombstones(kind,key,run_id,pruned_at) \
         SELECT 'idempotency_key',?2,?2,?3 \
         WHERE (SELECT run_id FROM tombstones WHERE kind='trigger' AND key=?1)<>?2",
        params![key, run_id, at],
    )?;
    Ok(())
}

// A snapshot belongs to one flow, so only that flow's runs can still use it.
// Reading them oldest first finds the remaining runs of an old version at once;
// only pruning the last one reads on through the flow's runs. Names the index
// so that the planner can never fall back to reading the whole history.
const DELETE_UNUSED_SNAPSHOT: &str = "DELETE FROM run_snapshots WHERE snapshot_id=?1
    AND NOT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?2 AND snapshot_id=?1)
    AND (SELECT 1 FROM run_history INDEXED BY run_history_flow_order
         WHERE flow_id=?2 AND snapshot_id=?1 ORDER BY admit_seq,run_id LIMIT 1) IS NULL";

fn prune_in(tx: &Transaction<'_>, cutoff: i64, now: i64, run_id: &str) -> Result<PruneReport> {
    // Candidates are advisory: age, every obligation and the agent's hold are
    // rechecked in the chunk's transaction, including runs changed after the
    // candidate scan.
    let candidate = tx.query_row(
        &format!("SELECT r.flow_id,r.trigger_id,({OBLIGATIONS}),i.snapshot_id FROM run_history r JOIN run_identities i USING(run_id) WHERE r.ended_at<=?1 AND r.run_id=?2 AND {}", not_kept_for_a_cut()),
        params![cutoff, run_id],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,bool>(2)?,r.get::<_,i64>(3)?)),
    ).optional()?;
    let Some((flow, trigger, unsettled, snapshot)) = candidate else {
        return Ok(PruneReport::default());
    };
    if unsettled {
        return Ok(PruneReport {
            kept_unsettled: vec![run_id.into()],
            ..PruneReport::default()
        });
    }
    tombstone_trigger(tx, &flow, &trigger, run_id, now)?;
    if trigger.starts_with("event:") {
        // Closing the run writes a tombstone so its run log can be reclaimed.
        // Undo also needs to know when retention actually pruned the history,
        // which may happen after a restore even if the run closed before it.
        tx.execute(
            "UPDATE tombstones SET pruned_at=?2 WHERE kind='trigger' AND key=?1 AND pruned_at<?2",
            params![trigger_key(&flow, &trigger), now],
        )?;
    }
    // Only acknowledged Broca snapshots pass the pruning check. Deleting their
    // broca_calls rows fires a trigger that removes waits and wakes before the
    // run identity is deleted.
    tx.execute("DELETE FROM broca_calls WHERE run_id=?1", [run_id])?;
    tx.execute("DELETE FROM trigger_inbox WHERE run_id=?1", [run_id])?;
    tx.execute("DELETE FROM catalog_run_installs WHERE run_id=?1", [run_id])?;
    crate::run_store_sql::prune_history(tx, run_id)?;
    tx.execute(DELETE_UNUSED_SNAPSHOT, params![snapshot, flow])?;
    Ok(PruneReport {
        pruned: vec![run_id.into()],
        ..PruneReport::default()
    })
}

fn chunks(
    due: &[Position],
    mut write: impl FnMut(&[Position]) -> Result<PruneReport>,
) -> Result<PruneReport> {
    let mut report = PruneReport::default();
    for chunk in due.chunks(RUN_CHUNK) {
        let pruned = write(chunk)?;
        report.pruned.extend(pruned.pruned);
        report.kept_unsettled.extend(pruned.kept_unsettled);
    }
    Ok(report)
}

/// Deletes one batch of due runs and also reports runs that something
/// unsettled still keeps.
pub(crate) fn prune(store: &Store, now: i64, retention: i64) -> Result<PruneReport> {
    let cutoff = now.saturating_sub(retention);
    let (due, kept) = store.read(|c| {
        Ok((
            candidates(c, &START, cutoff, false)?,
            candidates(c, &START, cutoff, true)?,
        ))
    })?;
    let mut report = chunks(&due, |chunk| {
        store.write(|tx| prune_chunk(tx, chunk, cutoff, now))
    })?;
    report
        .kept_unsettled
        .extend(kept.into_iter().map(|(_, id)| id));
    Ok(report)
}

/// Deletes one batch of due runs, oldest first, and returns whether more may
/// wait.
///
/// `from` is where the batch starts and then where the next one goes on, so that
/// a long cleanup passes the runs that it must keep only once. It is `None`
/// again after the last batch: the next cleanup begins with the oldest run and
/// finds the kept ones that have been settled since. A failed batch leaves it
/// as it was.
pub(crate) fn prune_next(
    store: &Store,
    now: i64,
    retention: i64,
    from: &mut Option<Position>,
) -> Result<bool> {
    let cutoff = now.saturating_sub(retention);
    let mut due = store.read(|c| candidates(c, from.as_ref().unwrap_or(&START), cutoff, false))?;
    chunks(&due, |chunk| {
        store.write(|tx| prune_chunk(tx, chunk, cutoff, now))
    })?;
    let more = due.len() == BATCH;
    *from = if more { due.pop() } else { None };
    Ok(more)
}

fn prune_chunk(
    tx: &Transaction<'_>,
    due: &[Position],
    cutoff: i64,
    now: i64,
) -> Result<PruneReport> {
    let mut report = PruneReport::default();
    for (_, id) in due {
        let pruned = prune_in(tx, cutoff, now, id)?;
        report.pruned.extend(pruned.pruned);
        report.kept_unsettled.extend(pruned.kept_unsettled);
    }
    Ok(report)
}

pub(crate) fn prune_history(
    store: &Store,
    cutoff: i64,
    rate_cutoff: i64,
    audit_at: impl Fn(&str) -> Vec<i64>,
) -> Result<bool> {
    let flows = store.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT DISTINCT flow_id FROM rate_windows WHERE window_start+window_ms<=?1",
        )?;
        Ok(stmt
            .query_map([rate_cutoff], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    })?;
    let mut live = BTreeMap::new();
    for flow in flows {
        // audit_at takes the accounting lock only for the copy. Neither the
        // candidate read nor the following write holds it across SQLite.
        live.insert(flow.clone(), audit_at(&flow));
    }
    // One JSON parameter avoids SQLite's variable limit for large live sets.
    // Apply the live fence before LIMIT so pinned windows cannot starve others.
    let live_json =
        serde_json::to_string(&live).map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
    let mut full = false;
    for &(table, predicate) in HISTORY_PREDICATES {
        full |= delete_history_batch(store, table, predicate, cutoff, None)? == BATCH;
    }
    full |= delete_history_batch(
        store,
        "rate_windows",
        RATE_WINDOWS_PREDICATE,
        rate_cutoff,
        Some(&live_json),
    )? == BATCH;
    // A close can make the snapshot conservative. Revalidate outside SQLite
    // and promptly revisit windows when live accounting changed during the pass.
    full |= live.iter().any(|(flow, before)| *before != audit_at(flow));
    Ok(full)
}

fn delete_history_batch(
    store: &Store,
    table: &str,
    predicate: &str,
    cutoff: i64,
    live_json: Option<&str>,
) -> Result<usize> {
    // Live dispatch counts are folded into SQLite at close. Protect those
    // windows as well as the ones pinned by committed obligations.
    let live = if live_json.is_some() {
        format!(
            "AND NOT EXISTS (SELECT 1 FROM json_each(?2) flow, json_each(flow.value) stamp WHERE flow.key={table}.flow_id AND stamp.value>={table}.window_start AND stamp.value<{table}.window_start+{table}.window_ms)"
        )
    } else {
        String::new()
    };
    let (key, order) = if table == "rate_windows" {
        (
            "(flow_id,window_ms,window_start)",
            "flow_id,window_ms,window_start",
        )
    } else {
        ("rowid", "+rowid")
    };
    let columns = if table == "rate_windows" { order } else { key };
    let query = format!(
        "DELETE FROM {table} WHERE {key} IN (SELECT {columns} FROM {table} WHERE {predicate} {live} ORDER BY {order} LIMIT {BATCH})"
    );
    store.write(|tx| {
        Ok(if let Some(json) = live_json {
            tx.execute(&query, params![cutoff, json])?
        } else {
            tx.execute(&query, [cutoff])?
        })
    })
}
