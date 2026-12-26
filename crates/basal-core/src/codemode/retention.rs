//! Codemode retention: 24 runtime-clock hours after a run ends, its program,
//! catalog, description, output and calls are deleted, and a permanent
//! tombstone keeps its id so the id is never admitted or executed again.
//!
//! The sweep runs from the runtime's deadline pass (see
//! `Runtime::retention_due`), on the engine's own thread, never on an async
//! executor. A few overdue runs share a transaction, so that a computer waking
//! up with a day's programs to delete doesn't make one durable commit for each.
//! Between these groups the engine starts the flow runs that are due
//! ([`sweep_between`]). A full run batch leaves the next one due at once.
//! Uncollected late results are also swept in bounded batches, without
//! scheduling a separate wake.
//!
//! Runs share their tool lists, so a list outlives each of its runs until no
//! stored run names it. Every sweep checks for such lists once, which also
//! finds those whose runs an older build pruned.
//!
//! A run's `codemode_scopes` row goes with the run once its scope is settled.
//! Older builds left those rows behind; [`sweep_settled_scopes`] removes them.

use rusqlite::{Connection, Transaction, params};

use crate::error::Result;
use crate::run_store_sql as sql;
use crate::store::Store;

/// How long an ended run stays readable: 24 hours on the runtime's clock.
pub const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;

// Seven days from settlement is well beyond a live custodian's collection
// cadence (core drains every five minutes). The 24-hour payload reduction
// runs on publication or collection, so an idle feed may still have full rows.
const LATE_RESULT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

const BATCH: usize = 128;

/// The most runs one transaction prunes, and the most stored text it deletes,
/// so that no group holds the store's only writer for long. A run larger than
/// the limit goes alone.
const GROUP: usize = 16;
const GROUP_BYTES: u64 = 1024 * 1024;

/// About how much deleting a run's rows takes, without reading its texts. A
/// stored call has a tool name, a key and a few numbers.
const RUN_BYTES: &str = "octet_length(program) + octet_length(catalog) + octet_length(output) \
     + octet_length(warnings) + ifnull(octet_length(value), 0) \
     + ifnull(octet_length(value_head), 0) + 256 * tool_call_count";

/// The candidate test, shared by the candidate scan and the re-check under the
/// write transaction so the two can never disagree: `?1` is the cutoff. A
/// running run has no `ended_at` and never matches.
const PRUNABLE: &str = "ended_at IS NOT NULL AND ended_at < ?1";

/// A scope core closed, or refused to open so that there is nothing to close.
/// Any other row still owes core a close, which startup recovery reads it for.
const SETTLED_SCOPE: &str = "(closed<>0 OR refused<>0)";

/// The `meta` key of the last tombstone, by rowid, whose scope row was
/// considered for removal. Tombstones are only ever appended, so their rowids
/// grow without gaps, and those an older build adds after a rollback come after
/// this position too.
const SCOPES_SWEPT: &str = "codemode_scopes_swept";

/// Pruned runs whose scope rows one transaction considers.
const SCOPE_CHUNK: usize = 64;

/// When the earliest ended run becomes prunable, if any run has ended. A run
/// is prunable once more than [`RETENTION_MS`] has passed since it ended.
pub fn next_sweep_at(conn: &Connection) -> Result<Option<i64>> {
    let ended: Option<i64> = conn.query_row(
        "SELECT MIN(ended_at) FROM codemode_runs WHERE ended_at IS NOT NULL",
        [],
        |r| r.get(0),
    )?;
    Ok(ended.map(|at| at.saturating_add(RETENTION_MS).saturating_add(1)))
}

/// Prunes up to one batch of runs that ended more than [`RETENTION_MS`]
/// before `now_ms`, oldest first, and returns their ids. A running run is
/// never pruned. Also prunes up to one batch each of tool lists no run names
/// any more and of overdue late results.
pub fn sweep(store: &Store, now_ms: i64) -> Result<Vec<String>> {
    sweep_between(store, now_ms, || Ok(()))
}

/// [`sweep`], calling `first` before each group of runs, outside its
/// transaction, for work that must not wait until the whole batch is gone.
/// `first` is not called when no run is due.
pub(crate) fn sweep_between(
    store: &Store,
    now_ms: i64,
    mut first: impl FnMut() -> Result<()>,
) -> Result<Vec<String>> {
    let cutoff = now_ms.saturating_sub(RETENTION_MS);
    let due: Vec<(String, u64)> = store.read(|c| {
        let mut stmt = c.prepare(&format!(
            "SELECT run_id, {RUN_BYTES} FROM codemode_runs WHERE {PRUNABLE} \
             ORDER BY ended_at, run_id LIMIT {BATCH}"
        ))?;
        Ok(stmt
            .query_map([cutoff], |r| {
                Ok((r.get(0)?, crate::store::read_unsigned(r, 1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    })?;
    let mut pruned = Vec::with_capacity(due.len());
    let mut rest = due.as_slice();
    while !rest.is_empty() {
        let (group, later) = rest.split_at(group_len(rest));
        rest = later;
        first()?;
        pruned.extend(store.write(|tx| {
            let mut gone = Vec::with_capacity(group.len());
            for (id, _) in group {
                if prune(tx, id, cutoff, now_ms)? {
                    gone.push(id.clone());
                }
            }
            Ok(gone)
        })?);
    }
    sweep_unused_catalogs(store)?;
    sweep_pruned_payloads(store)?;
    sweep_late_results(store, now_ms)?;
    Ok(pruned)
}

/// How many of the oldest `due` runs go in one transaction: at least one.
fn group_len(due: &[(String, u64)]) -> usize {
    let mut bytes = 0_u64;
    due.iter()
        .take(GROUP)
        .take_while(|(_, size)| {
            bytes = bytes.saturating_add(*size);
            bytes <= GROUP_BYTES
        })
        .count()
        .max(1)
}

/// Tool lists no stored run names. Both sides are read from indexes alone: the
/// lists' digests, of which there are few, and one lookup of each among the
/// runs. A run that kept its own list still counts as naming the digest.
const UNUSED_CATALOG: &str = "SELECT c.digest FROM codemode_catalogs c
     WHERE NOT EXISTS (SELECT 1 FROM codemode_runs r WHERE r.catalog_digest = c.digest)";

fn sweep_unused_catalogs(store: &Store) -> Result<()> {
    let due: bool = store.read(|conn| {
        Ok(
            conn.query_row(&format!("SELECT EXISTS({UNUSED_CATALOG})"), [], |r| {
                r.get(0)
            })?,
        )
    })?;
    if due {
        // The write repeats the test, because a run may have been admitted
        // with the list since the read.
        store.write(|tx| {
            tx.execute(
                &format!(
                    "DELETE FROM codemode_catalogs WHERE digest IN ({UNUSED_CATALOG} LIMIT {BATCH})"
                ),
                [],
            )?;
            Ok(())
        })?;
    }
    Ok(())
}

// Include runs pruned by older builds. Their tombstones prove that no model
// retry can need the saved request, even if spend is still uncertain.
// SQLite can prefer searching classify_costs by kind alone, which visits
// every program row. Require the partial index over rows with saved input.
const MODEL: &str = "SELECT c.rowid FROM classify_costs c INDEXED BY classify_costs_program_args
                    JOIN codemode_tombstones t USING(run_id)
                    WHERE c.kind='program' AND c.args <> '{}'";
const WITHDRAWAL: &str =
    "SELECT c.rowid FROM codemode_tool_calls c JOIN codemode_tombstones t USING(run_id)
                         WHERE json_type(c.withdrawal,'$.result') IS NOT NULL";

fn sweep_pruned_payloads(store: &Store) -> Result<()> {
    let due = store.read(|conn| {
        Ok(conn.query_row(
            &format!("SELECT EXISTS({MODEL}) OR EXISTS({WITHDRAWAL})"),
            [],
            |r| r.get::<_, bool>(0),
        )?)
    })?;
    if due {
        store.write(|tx| {
            tx.execute(
                &format!("UPDATE classify_costs SET args='{{}}' WHERE rowid IN ({MODEL} LIMIT {BATCH})"),
                [],
            )?;
            tx.execute(
                &format!("UPDATE codemode_tool_calls SET withdrawal=?1 WHERE rowid IN ({WITHDRAWAL} LIMIT {BATCH})"),
                [r#"{"answer":"completed","outcome":"unknown","result_retained":false}"#],
            )?;
            Ok(())
        })?;
    }
    Ok(())
}

/// Deletes the settled scope rows of runs an older build pruned, one batch of
/// tombstones per call. Returns whether a full batch was read, so more may
/// wait. With no tombstone past the saved position, this only reads.
pub(crate) fn sweep_settled_scopes(store: &Store) -> Result<bool> {
    let pruned = store.read(|conn| {
        let mut stmt = conn.prepare(&format!(
            "SELECT rowid,run_id FROM codemode_tombstones WHERE rowid>?1 ORDER BY rowid LIMIT {BATCH}"
        ))?;
        Ok(stmt
            .query_map([scopes_swept(conn)?], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(i64, String)>>>()?)
    })?;
    for chunk in pruned.chunks(SCOPE_CHUNK) {
        store.write(|tx| {
            for (_, run_id) in chunk {
                delete_settled_scope(tx, run_id)?;
            }
            let (last, _) = chunk.last().expect("a chunk is never empty");
            sql::set_meta_position(tx, SCOPES_SWEPT, last)
        })?;
    }
    Ok(pruned.len() == BATCH)
}

fn scopes_swept(conn: &Connection) -> Result<i64> {
    Ok(sql::meta_position(conn, SCOPES_SWEPT)?.unwrap_or(0))
}

/// Deletes the scope row of a pruned run, unless its close is still owed.
/// Closing the scope calls this again, so an owed row goes once it is closed.
pub(super) fn delete_settled_scope(tx: &Transaction, run_id: &str) -> Result<()> {
    tx.prepare_cached(&format!(
        "DELETE FROM codemode_scopes WHERE run_id=?1 AND {SETTLED_SCOPE}
         AND EXISTS (SELECT 1 FROM codemode_tombstones WHERE run_id=?1)"
    ))?
    .execute([run_id])?;
    Ok(())
}

fn sweep_late_results(store: &Store, now_ms: i64) -> Result<()> {
    let cutoff = now_ms.saturating_sub(LATE_RESULT_RETENTION_MS);
    let due = store.read(|conn| {
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM codemode_late_results WHERE expired IN (0,1) AND settled_at <= ?1)",
            [cutoff],
            |r| r.get::<_, bool>(0),
        )?)
    })?;
    if !due {
        return Ok(());
    }

    store.write(|tx| {
        let deleted = {
            let mut stmt = tx.prepare(
                "DELETE FROM codemode_late_results WHERE seq IN (
                    SELECT seq FROM codemode_late_results
                    WHERE expired IN (0,1) AND settled_at <= ?1 LIMIT ?2
                ) RETURNING custodian, seq",
            )?;
            stmt.query_map(params![cutoff, crate::store::sqlite_integer(BATCH)?], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
        };

        raise_late_cursor_floors(tx, deleted)
    })
}

/// Preserve cursor validity after deleting rows. Reads still start at the
/// caller's cursor, not at this floor. Call inside the deletion transaction.
pub fn raise_late_cursor_floors(
    tx: &Transaction,
    deleted: impl IntoIterator<Item = (String, i64)>,
) -> Result<()> {
    let mut floor = tx.prepare(
        "INSERT INTO codemode_late_acks(custodian, through_seq) VALUES (?1, ?2)
         ON CONFLICT(custodian) DO UPDATE SET through_seq = MAX(through_seq, excluded.through_seq)",
    )?;
    for (custodian, seq) in deleted {
        floor.execute(params![custodian, seq])?;
    }
    Ok(())
}

fn prune(tx: &Transaction, run_id: &str, cutoff: i64, now_ms: i64) -> Result<bool> {
    // Re-check under the write transaction; the candidate read released the
    // connection.
    let due: bool = tx.query_row(
        &format!("SELECT EXISTS (SELECT 1 FROM codemode_runs WHERE {PRUNABLE} AND run_id = ?2)"),
        params![cutoff, run_id],
        |r| r.get(0),
    )?;
    if !due {
        return Ok(false);
    }
    tx.execute(
        "INSERT INTO codemode_tombstones (run_id, pruned_at) VALUES (?1, ?2)",
        params![run_id, now_ms],
    )?;
    let tombstone = tx.last_insert_rowid();
    delete_settled_scope(tx, run_id)?;
    // This tombstone needs no visit from the backlog sweep. Skipping it keeps
    // that sweep read-only once the older tombstones are done.
    if scopes_swept(tx)? == tombstone - 1 {
        sql::set_meta_position(tx, SCOPES_SWEPT, &tombstone)?;
    }
    tx.execute("DELETE FROM codemode_calls WHERE run_id = ?1", [run_id])?;
    tx.execute("DELETE FROM codemode_runs WHERE run_id = ?1", [run_id])?;
    Ok(true)
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
