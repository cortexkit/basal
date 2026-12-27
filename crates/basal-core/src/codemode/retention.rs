//! Codemode retention: 24 runtime-clock hours after a run ends, its program,
//! catalog, description, output and calls are deleted, and a permanent
//! tombstone keeps its id so the id is never admitted or executed again.
//!
//! Ordinary startup runs the sweep from the engine's deadline pass (see
//! `Runtime::retention_due`). While a restore is held, [`HeldWorker`] runs it
//! on its own thread and watches program and late-result deadlines without
//! starting the engine. A few overdue runs share a transaction. The engine can
//! start due flows between groups ([`sweep_between`]); the held worker never
//! does. A full batch leaves the next one due at once.
//!
//! Runs share their tool lists, so a list outlives each of its runs until no
//! stored run names it. Every sweep checks for such lists once, which also
//! finds those whose runs an older build pruned.
//!
//! A run's `codemode_scopes` row goes with the run once core no longer holds the
//! scope (see [`super::scope`]). Older builds left some of those rows behind;
//! [`sweep_settled_scopes`] removes them.

use rusqlite::{Connection, Transaction, named_params, params};

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::change_bell::ChangeBell;
use crate::error::Result;
use crate::run_store_sql as sql;
use crate::store::Store;
use crate::{Clock, clock::Watcher};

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
/// stored call has a tool name, a key and a few numbers. Older builds also kept
/// the model requests of a program, which go with it.
const RUN_BYTES: &str = "octet_length(program) + octet_length(catalog) + octet_length(output) \
     + octet_length(warnings) + ifnull(octet_length(value), 0) \
     + ifnull(octet_length(value_head), 0) + 256 * tool_call_count \
     + (SELECT ifnull(sum(octet_length(c.args)), 0) FROM classify_costs c \
        WHERE c.kind = 'program' AND c.run_id = codemode_runs.run_id)";

/// The candidate test, shared by the candidate scan and the re-check under the
/// write transaction so the two can never disagree: `?1` is the cutoff. A
/// running run has no `ended_at` and never matches.
const PRUNABLE: &str = "ended_at IS NOT NULL AND ended_at < ?1";

/// The `meta` key of the last tombstone, by rowid, whose scope row was
/// considered for removal. Tombstones are only ever appended, so their rowids
/// grow without gaps, and those an older build adds after a rollback come after
/// this position too. Older builds passed over the rows of expired scopes and
/// noted their position as `codemode_scopes_swept`. This key is another one, so
/// that all tombstones are looked at once more.
const SCOPES_SWEPT: &str = "codemode_ended_scopes_swept";

/// Tombstones one pass reads to find those that still have a scope row.
const TOMBSTONE_PAGE: usize = 4_096;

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

fn next_held_sweep_at(conn: &Connection) -> Result<Option<i64>> {
    // Both probes use the (expired, settled_at) index. An empty program
    // table doesn't mean the late feed has nothing left to age out.
    let mut late = conn
        .prepare_cached("SELECT MIN(settled_at) FROM codemode_late_results WHERE expired = ?1")?;
    let mut next = next_sweep_at(conn)?;
    for expired in [0, 1] {
        let settled: Option<i64> = late.query_row([expired], |row| row.get(0))?;
        if let Some(at) = settled.and_then(|at| at.checked_add(LATE_RESULT_RETENTION_MS)) {
            next = Some(next.map_or(at, |prior| prior.min(at)));
        }
    }
    Ok(next)
}

/// A retained permit for work committed after the held worker reads its timer.
#[derive(Clone, Default)]
pub struct Signal(Arc<ChangeBell>);

impl Signal {
    pub fn notify(&self) {
        self.0.ring();
    }
}

/// The held module's program sweep, independent of flow maintenance and the bus.
pub struct HeldWorker {
    changed: Signal,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    #[cfg(any(test, feature = "test-support"))]
    passes: Arc<std::sync::atomic::AtomicUsize>,
}

impl HeldWorker {
    pub(super) fn start(
        store: Arc<Store>,
        clock: Clock,
        changed: Signal,
        on_failure: impl Fn(&str) + Clone + Send + Sync + 'static,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let work = changed.clone();
        let clock_change = changed.clone();
        let clock_watch: Watcher = Arc::new(move || clock_change.notify());
        clock.watch(&clock_watch);
        #[cfg(any(test, feature = "test-support"))]
        let passes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(any(test, feature = "test-support"))]
        let pass_count = passes.clone();
        let failure = on_failure.clone();
        let thread = basal_host::guarded::spawn("program-retention", on_failure, move || {
            let _clock_watch = clock_watch;
            let stopped = || stopping.load(Ordering::Acquire);
            let run = || -> Result<()> {
                while !stopped() {
                    // Retain a wake for commits during the read or before sleep.
                    work.0.take();
                    let next = store.read(next_held_sweep_at)?;
                    let now = clock.now_ms();
                    if next.is_some_and(|at| at <= now) {
                        sweep(&store, now)?;
                        #[cfg(any(test, feature = "test-support"))]
                        pass_count.fetch_add(1, Ordering::Release);
                    } else {
                        work.0.sleep(
                            || {
                                next.map(|at| {
                                    Duration::from_millis(
                                        at.saturating_sub(clock.now_ms()).max(0) as u64
                                    )
                                })
                            },
                            stopped,
                        );
                    }
                }
                Ok(())
            };
            if let Err(error) = run() {
                failure(&format!("program retention: {error}"));
            }
        })
        .expect("starting the program retention thread");
        Self {
            changed,
            stop,
            thread: Some(thread),
            #[cfg(any(test, feature = "test-support"))]
            passes,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn parked_for_test(&self) -> (Option<Duration>, usize) {
        let sleep = self.changed.0.wait_asleep_for_test();
        (sleep.limit, self.passes.load(Ordering::Acquire))
    }
}

impl Drop for HeldWorker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.changed.0.nudge();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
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
    sweep_withdrawal_results(store)?;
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

// Model requests that older builds kept with a program's reservations, of runs
// that are already pruned. This build writes none, and `prune` clears those of
// the runs it prunes.
// SQLite can prefer searching classify_costs by kind alone, which visits
// every program row. Require the partial index over rows with saved input.
const MODEL: &str = "SELECT c.rowid FROM classify_costs c INDEXED BY classify_costs_program_args
                    JOIN codemode_tombstones t USING(run_id)
                    WHERE c.kind='program' AND c.args <> '{}'";

/// Clears one batch of these requests. Returns whether the batch was full, so
/// more may wait. The runtime calls it with its other backlog work rather than
/// on every pass. Once no such request is left, a call only looks into an empty
/// index.
pub(crate) fn sweep_saved_requests(store: &Store) -> Result<bool> {
    let due = store.read(|conn| {
        Ok(conn.query_row(&format!("SELECT EXISTS({MODEL})"), [], |r| {
            r.get::<_, bool>(0)
        })?)
    })?;
    if !due {
        return Ok(false);
    }
    let cleared = store.write(|tx| {
        Ok(tx.execute(
            &format!(
                "UPDATE classify_costs SET args='{{}}' WHERE rowid IN ({MODEL} LIMIT {BATCH})"
            ),
            [],
        )?)
    })?;
    Ok(cleared == BATCH)
}

// Saved replies to the withdrawal of a `codemode` call, which can hold the
// program's result. Include runs pruned by older builds.
const WITHDRAWAL: &str =
    "SELECT c.rowid FROM codemode_tool_calls c JOIN codemode_tombstones t USING(run_id)
                         WHERE json_type(c.withdrawal,'$.result') IS NOT NULL";

fn sweep_withdrawal_results(store: &Store) -> Result<()> {
    let due = store.read(|conn| {
        Ok(
            conn.query_row(&format!("SELECT EXISTS({WITHDRAWAL})"), [], |r| {
                r.get::<_, bool>(0)
            })?,
        )
    })?;
    if due {
        store.write(|tx| {
            tx.execute(
                &format!("UPDATE codemode_tool_calls SET withdrawal=?1 WHERE rowid IN ({WITHDRAWAL} LIMIT {BATCH})"),
                [r#"{"answer":"completed","outcome":"unknown","result_retained":false}"#],
            )?;
            Ok(())
        })?;
    }
    Ok(())
}

/// Deletes the scope rows that older builds left of runs they pruned, unless
/// their close is still owed: at most one batch per call, among at most one
/// page of tombstones. Returns whether more may wait. With no tombstone past
/// the saved position, this only looks for one.
pub(crate) fn sweep_settled_scopes(store: &Store, now_ms: i64) -> Result<bool> {
    let (found, last, more) = store.read(|conn| {
        let mut stmt = conn.prepare(&format!(
            "SELECT t.rowid,t.run_id,
                    EXISTS(SELECT 1 FROM codemode_scopes s WHERE s.run_id=t.run_id)
             FROM codemode_tombstones t WHERE t.rowid>?1 ORDER BY t.rowid LIMIT {TOMBSTONE_PAGE}"
        ))?;
        let mut rows = stmt.query([scopes_swept(conn)?])?;
        let mut found: Vec<(i64, String)> = Vec::new();
        let (mut last, mut seen) = (None, 0);
        while found.len() < BATCH
            && let Some(row) = rows.next()?
        {
            let at: i64 = row.get(0)?;
            if row.get(2)? {
                found.push((at, row.get(1)?));
            }
            last = Some(at);
            seen += 1;
        }
        let more = found.len() == BATCH || seen == TOMBSTONE_PAGE;
        Ok((found, last, more))
    })?;
    for chunk in found.chunks(SCOPE_CHUNK) {
        store.write(|tx| {
            for (_, run_id) in chunk {
                delete_settled_scope(tx, run_id, now_ms)?;
            }
            let (at, _) = chunk.last().expect("a chunk is never empty");
            sql::set_meta_position(tx, SCOPES_SWEPT, at)
        })?;
    }
    // Tombstones without a scope row can follow the last one that has one.
    if let Some(last) = last
        && found.last().is_none_or(|(at, _)| *at < last)
    {
        store.write(|tx| sql::set_meta_position(tx, SCOPES_SWEPT, &last))?;
    }
    Ok(more)
}

fn scopes_swept(conn: &Connection) -> Result<i64> {
    Ok(sql::meta_position(conn, SCOPES_SWEPT)?.unwrap_or(0))
}

/// Deletes the scope row of a pruned run, unless its close is still owed.
/// Closing the scope calls this again, so an owed row goes once it is closed.
pub(super) fn delete_settled_scope(tx: &Transaction, run_id: &str, now_ms: i64) -> Result<()> {
    tx.prepare_cached(&format!(
        "DELETE FROM codemode_scopes WHERE run_id=:run_id AND {STATE}<>'owed'
         AND EXISTS (SELECT 1 FROM codemode_tombstones WHERE run_id=:run_id)",
        STATE = super::scope::STATE
    ))?
    .execute(named_params! {":run_id": run_id, ":now": now_ms})?;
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
    delete_settled_scope(tx, run_id, now_ms)?;
    // This tombstone needs no visit from the backlog sweep. Skipping it keeps
    // that sweep read-only once the older tombstones are done.
    if scopes_swept(tx)? == tombstone - 1 {
        sql::set_meta_position(tx, SCOPES_SWEPT, &tombstone)?;
    }
    // Older builds kept the model requests of a program with its reservations.
    tx.execute(
        "UPDATE classify_costs SET args = '{}' WHERE kind = 'program' AND run_id = ?1 AND args <> '{}'",
        [run_id],
    )?;
    tx.execute("DELETE FROM codemode_calls WHERE run_id = ?1", [run_id])?;
    tx.execute("DELETE FROM codemode_runs WHERE run_id = ?1", [run_id])?;
    Ok(true)
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
