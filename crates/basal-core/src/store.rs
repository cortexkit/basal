//! basal's SQLite store: open, durability settings, migrations, and the two
//! ways to touch it (a read, and a write transaction that commits or rolls
//! back as a whole).

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use cortexkit_store::{SqliteStore, StoreError, open_sqlite};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::{Connection, OptionalExtension, Row, Transaction};

use crate::error::{CoreError, Result};
use crate::schema::{CHAIN, FRESH_BOOTSTRAP, INSTANCE_ID_BACKFILL, MIGRATIONS, NAMESPACE};

const STORE_OWNER_NAMESPACE: &str = "core";
const DRY_RUN_OWNER_NAMESPACE: &str = "dry-run";
const SLOW_STORE: Duration = Duration::from_secs(1);
static LAST_WAIT_WARNING: Mutex<Option<Instant>> = Mutex::new(None);

fn relative_caller(file: &'static str) -> &'static str {
    if file.starts_with("crates/") || file.starts_with("crates\\") {
        file
    } else if let Some(pos) = file.find("/crates/").or_else(|| file.find("\\crates\\")) {
        &file[pos + 1..]
    } else {
        "<unknown>"
    }
}

struct StoreTiming {
    started: Instant,
    entered: Option<Duration>,
    finished: Option<Duration>,
}

impl StoreTiming {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            entered: None,
            finished: None,
        }
    }

    fn enter(&mut self) {
        self.entered = Some(self.started.elapsed());
    }

    fn finish(&mut self) {
        self.finished = Some(self.started.elapsed());
    }

    fn report(
        &self,
        write: bool,
        caller: &'static std::panic::Location<'static>,
        threshold: Duration,
        last_warning: &Mutex<Option<Instant>>,
    ) {
        let total = self.started.elapsed();
        if total < threshold {
            return;
        }
        // The library does not expose connection acquisition separately: this
        // also includes opening the transaction and checking the lease epoch.
        let entered = self.entered.unwrap_or(total);
        let finished = self.finished.unwrap_or(entered);
        let warn = total.saturating_sub(entered) >= threshold || {
            let mut last = last_warning.lock().unwrap_or_else(|p| p.into_inner());
            let now = Instant::now();
            if last.is_none_or(|time| now.duration_since(time) >= Duration::from_secs(60)) {
                *last = Some(now);
                true
            } else {
                false
            }
        };
        let before_ms = entered.as_millis() as u64;
        let closure_ms = (finished.as_millis() - entered.as_millis()) as u64;
        let after_ms = (total.as_millis() - finished.as_millis()) as u64;
        let total_ms = total.as_millis() as u64;
        let file = relative_caller(caller.file());
        let line = caller.line();
        match (write, warn) {
            (true, true) => {
                tracing::warn!(target: "store", file, line, before_ms, closure_ms, after_ms, total_ms, "slow database write")
            }
            (true, false) => {
                tracing::debug!(target: "store", file, line, before_ms, closure_ms, after_ms, total_ms, "slow database write")
            }
            (false, true) => {
                tracing::warn!(target: "store", file, line, before_ms, closure_ms, total_ms, "slow database read")
            }
            (false, false) => {
                tracing::debug!(target: "store", file, line, before_ms, closure_ms, total_ms, "slow database read")
            }
        }
    }
}

fn descriptor(path: &Path, storage_namespace: &str) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: storage_namespace.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    }
}

pub(crate) fn sqlite_integer<T>(value: T) -> rusqlite::Result<i64>
where
    i64: TryFrom<T, Error = std::num::TryFromIntError>,
{
    i64::try_from(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

fn unsigned_integer<T: TryFrom<i64>>(index: usize, value: i64) -> rusqlite::Result<T> {
    T::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

pub(crate) fn read_unsigned<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    unsigned_integer(index, row.get::<_, i64>(index)?)
}

pub(crate) fn read_optional_unsigned<T: TryFrom<i64>>(
    row: &Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| unsigned_integer(index, value))
        .transpose()
}

/// How hard a commit tries to reach stable storage.
///
/// Production stores run `synchronous = FULL`: an inbox commit precedes a
/// broker acknowledgement and an intent precedes a dispatch, so a commit that
/// a power loss could undo would break both promises. On macOS, `fsync` only
/// hands data to the drive, which may still hold it in a volatile cache;
/// `fullfsync` makes SQLite issue `F_FULLFSYNC`, which asks the drive to
/// flush that cache too. It is far more expensive, so it is a separate
/// choice: measured on an Apple M5 Max under heavy load, a small commit's
/// median was 5.8 ms with `F_FULLFSYNC` against 0.11 ms without, about 50
/// times more (`evidence/slice-2-measurements.json`, from `journal-bench`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Durability {
    pub synchronous: Synchronous,
    pub fullfsync: bool,
}

/// Whether SQLite waits for committed writes to reach stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Synchronous {
    Full,
    Off,
}

/// No disk syncs and no power-loss safety, for a store that is deleted when its
/// work is done. Outside tests only [`Store::open_dry_run`] uses it.
const THROWAWAY: Durability = Durability {
    synchronous: Synchronous::Off,
    fullfsync: false,
};

impl Durability {
    /// For disposable test stores only: no disk syncs and no power-loss safety.
    /// Process kills leave the OS page cache intact, so WAL recovery still
    /// exercises committed writes in the crash harnesses without disk flushes.
    #[cfg(any(test, feature = "test-support"))]
    pub fn throwaway() -> Self {
        THROWAWAY
    }
}

impl Default for Durability {
    /// `F_FULLFSYNC` on every commit, so a power loss cannot undo a commit
    /// basal has already acted on. At about 6 ms per commit and three
    /// commits per new asynchronous call, that is a small share of flow
    /// calls that take tens of milliseconds to seconds.
    fn default() -> Self {
        Self {
            synchronous: Synchronous::Full,
            fullfsync: true,
        }
    }
}

/// The pragmas actually in effect on the connection, read back after
/// setting them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pragmas {
    /// SQLite's code: 2 is FULL.
    pub synchronous: i64,
    pub fullfsync: bool,
    pub checkpoint_fullfsync: bool,
    pub journal_mode_wal: bool,
}

pub struct Store {
    inner: SqliteStore,
    overview_changes: std::sync::Arc<crate::overview_changes::OverviewChanges>,
    pub(crate) event_subscriptions: crate::events::SubscriptionDiagnostics,
    pub(crate) event_manifests: crate::events::ParsedManifests,
    pub(crate) instance_ends: crate::templates::InstanceEnds,
    pub(crate) schedule_starts: crate::schedule::table::Starts,
    cut: AtomicBool,
    pub(crate) catalog_use_sender: AtomicBool,
    store_id: String,
    clock: Mutex<crate::clock::Clock>,
    fresh: bool,
    /// Set for the scratch store of a dry run.
    disposable: bool,
    #[cfg(any(test, feature = "test-support"))]
    write_transactions: std::sync::atomic::AtomicU64,
    #[cfg(feature = "test-support")]
    next_write_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(any(test, feature = "test-support"))]
    burst_reads: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "test-support"))]
    burst_fences: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "test-support"))]
    burst_fence_wait_ns: std::sync::atomic::AtomicU64,
}

fn backend(e: StoreError) -> CoreError {
    e.into()
}

pub(crate) fn now_ms() -> i64 {
    crate::clock::write_time().unwrap_or_else(system_now_ms)
}

pub(crate) fn system_now_ms() -> i64 {
    basal_proto::util::unix_millis() as i64
}

impl Store {
    /// Opens (creating if needed) the store at `path`, takes the
    /// single-writer lease, sets the durability pragmas and applies the
    /// schema.
    pub fn open(path: impl AsRef<Path>, durability: Durability) -> Result<Self> {
        Self::open_with_bootstrap_hook(path.as_ref(), STORE_OWNER_NAMESPACE, durability, || Ok(()))
    }

    /// Run a read-only check after excluding other Basal writers, but before
    /// opening a writable SQLite connection that can checkpoint the database.
    pub fn open_checked(
        path: &Path,
        durability: Durability,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        crate::sqlite::initialize()?;
        let lease = cortexkit_store::acquire_store_lease(&descriptor(path, STORE_OWNER_NAMESPACE))?;
        check()?;
        let inner = lease.open_live(Default::default())?;
        Self::open_inner(inner, STORE_OWNER_NAMESPACE, durability, || Ok(()))
    }

    /// Opens the store of a dry run, which nothing reads after it. Nothing in it
    /// has to survive a power loss, so neither its commits nor its run log wait
    /// for the disk. A live store can't be opened this way: its file names
    /// another owner, and the ownership check refuses it.
    pub(crate) fn open_dry_run(directory: &Path) -> Result<Self> {
        // A scratch database must not pass the ownership check for a live store.
        Self::open_with_bootstrap_hook(
            &directory.join("scratch.db"),
            DRY_RUN_OWNER_NAMESPACE,
            THROWAWAY,
            || Ok(()),
        )
    }

    fn open_with_bootstrap_hook(
        path: &Path,
        storage_namespace: &str,
        durability: Durability,
        after_bootstrap: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        crate::sqlite::initialize()?;
        let inner = open_sqlite(&descriptor(path, storage_namespace)).map_err(backend)?;
        Self::open_inner(inner, storage_namespace, durability, after_bootstrap)
    }

    fn open_inner(
        inner: SqliteStore,
        storage_namespace: &str,
        durability: Durability,
        after_bootstrap: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        let overview_changes =
            std::sync::Arc::new(crate::overview_changes::OverviewChanges::default());
        inner
            .with_conn_mut(|c| {
                // SqliteStore has one writer connection, shared by migrations
                // and fenced writes. Install before either can mutate it.
                overview_changes.install(c)?;
                crate::sqlite::keep_statements(c)?;
                c.pragma_update(
                    None,
                    "synchronous",
                    match durability.synchronous {
                        Synchronous::Full => "FULL",
                        Synchronous::Off => "OFF",
                    },
                )?;
                c.pragma_update(None, "fullfsync", durability.fullfsync)?;
                c.pragma_update(None, "checkpoint_fullfsync", durability.fullfsync)
            })
            .map_err(backend)?;
        let mut store = Self {
            inner,
            overview_changes,
            event_subscriptions: Default::default(),
            event_manifests: Default::default(),
            instance_ends: Default::default(),
            schedule_starts: Default::default(),
            cut: AtomicBool::new(false),
            catalog_use_sender: AtomicBool::new(false),
            store_id: String::new(),
            clock: Mutex::new(crate::clock::Clock::system()),
            fresh: false,
            disposable: storage_namespace == DRY_RUN_OWNER_NAMESPACE,
            #[cfg(any(test, feature = "test-support"))]
            write_transactions: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "test-support")]
            next_write_hook: Mutex::default(),
            #[cfg(any(test, feature = "test-support"))]
            burst_reads: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-support"))]
            burst_fences: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-support"))]
            burst_fence_wait_ns: std::sync::atomic::AtomicU64::new(0),
        };
        // Check the live schema-version record before migrating. The read-only
        // check before opening the writer cannot see committed WAL frames.
        let compatibility = store.read(|c| CHAIN.check(c, NAMESPACE).map_err(backend))?;
        if !compatibility.can_serve() {
            return Err(CoreError::newer_store(compatibility));
        }
        let has_meta = store.read(|c| Ok(has_table(c, "meta")?))?;
        if has_meta {
            // A store killed after bootstrap but before its identity was saved
            // is still fresh. Older builds used the approvals marker for this.
            store.fresh = store.read(|c| {
                Ok(c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM meta WHERE key IN ('fresh_bootstrap','approvals_import_done') AND value='1')
                         AND NOT EXISTS(SELECT 1 FROM meta WHERE key='store_id')",
                    [],
                    |r| r.get(0),
                )?)
            })?;
        } else {
            // An empty version ledger may survive a crash before the first
            // migration. Only a recorded version makes missing meta an error.
            let version = store
                .inner
                .migrate(NAMESPACE, &[])
                .map_err(backend)?
                .recorded;
            if version != 0 {
                return Err(CoreError::Corrupt(format!(
                    "schema version {version} has no meta table"
                )));
            }
            store.fresh = true;
            crate::run_cutover::initialize_pages(&store)?;
            store
                .inner
                .migrate(NAMESPACE, &[FRESH_BOOTSTRAP])
                .map_err(backend)?;
            after_bootstrap()?;
        }
        let before_backfill = MIGRATIONS.partition_point(|m| m.version < INSTANCE_ID_BACKFILL);
        let outcome = store
            .inner
            .migrate(NAMESPACE, &MIGRATIONS[..before_backfill])
            .map_err(backend)?;
        if outcome.recorded < INSTANCE_ID_BACKFILL {
            store
                .inner
                .with_conn(crate::run_cutover::stage_instance_work)
                .map_err(backend)?;
        }
        let outcome = store
            .inner
            .migrate_marked(NAMESPACE, CHAIN)
            .map_err(backend)?;
        if !outcome.can_serve() {
            return Err(CoreError::newer_store(outcome));
        }
        store.store_id = store.write(|tx| {
            tx.execute_batch(crate::schema::CODEMODE_CATALOGS)?;
            let existing: Option<String> = tx
                .query_row("SELECT value FROM meta WHERE key = 'store_id'", [], |r| {
                    r.get(0)
                })
                .optional()?;
            if let Some(id) = existing {
                return Ok(id);
            }
            // A per-store identity mixed into every run id, so run ids (and
            // the idempotency keys derived from them) are never reused even
            // if the store is recreated from scratch.
            let seed = format!(
                "{}:{}:{:?}",
                std::process::id(),
                now_ms(),
                SystemTime::now()
            );
            let id = blake3::hash(seed.as_bytes()).to_hex()[..16].to_owned();
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('store_id', ?1)",
                [&id],
            )?;
            Ok(id)
        })?;
        Ok(store)
    }

    pub fn store_id(&self) -> &str {
        &self.store_id
    }

    pub fn overview_changes(&self) -> &std::sync::Arc<crate::overview_changes::OverviewChanges> {
        &self.overview_changes
    }

    #[cfg(test)]
    pub(crate) fn with_writer_for_test<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>,
    ) -> Result<T> {
        self.inner.with_conn_mut(f).map_err(backend)
    }

    /// Runs `f` and counts the steps SQLite takes for it on the store's own
    /// connection. Unlike the time, the number shows how much of the store a
    /// query visits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn steps_for_test<T>(&self, f: impl FnOnce() -> T) -> (T, u64) {
        let steps = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let counted = steps.clone();
        let handler = move || {
            counted.fetch_add(1, Ordering::Relaxed);
            false
        };
        self.inner
            .with_conn_mut(|c| c.progress_handler(1, Some(handler)))
            .unwrap();
        let value = f();
        self.inner
            .with_conn_mut(|c| c.progress_handler(0, None::<fn() -> bool>))
            .unwrap();
        (value, steps.load(Ordering::Relaxed))
    }

    /// Whether this is the scratch store of a dry run, whose files need not
    /// survive a power loss.
    pub(crate) fn is_disposable(&self) -> bool {
        self.disposable
    }

    pub(crate) fn is_fresh(&self) -> bool {
        self.fresh
    }

    /// The held SQLite writer lease, also carried by run-log segment headers.
    pub fn lease_epoch(&self) -> u64 {
        self.inner.epoch()
    }

    #[track_caller]
    pub(crate) fn persisted_lease_epoch_on_writer(&self) -> Result<u64> {
        self.read(|conn| Ok(persisted_lease_epoch(conn)?))
    }

    #[track_caller]
    pub(crate) fn persisted_lease_epoch(&self) -> Result<u64> {
        let _order =
            crate::run_store::lock_order::enter(crate::run_store::lock_order::Lock::Sqlite);
        self.check_cut()?;
        #[cfg(any(test, feature = "test-support"))]
        let started = std::time::Instant::now();
        // The pool belongs to this leased SqliteStore and opens the same resolved
        // database read-only. Reopening a restored store creates a new pool along
        // with the writer. Each with_read starts and ends its own read transaction:
        // a committed replacement epoch is visible on the very next check.
        let mut timing = StoreTiming::new();
        let out = self.inner.with_read(|conn| {
            timing.enter();
            #[cfg(any(test, feature = "test-support"))]
            self.observe_burst_fence(started);
            let result = persisted_lease_epoch(conn);
            timing.finish();
            result
        });
        timing.report(
            false,
            std::panic::Location::caller(),
            SLOW_STORE,
            &LAST_WAIT_WARNING,
        );
        out.map_err(backend)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn observe_burst_fence(&self, started: std::time::Instant) {
        self.burst_fences.fetch_add(1, Ordering::Relaxed);
        self.burst_fence_wait_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Counts ordinary reads, separate fence reads, and nanoseconds to enter
    /// the fence read callback. The wait count does not include the query.
    pub fn burst_reads_for_test(&self) -> (u64, u64, u64) {
        (
            self.burst_reads.load(Ordering::Relaxed),
            self.burst_fences.load(Ordering::Relaxed),
            self.burst_fence_wait_ns.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn set_clock(&self, clock: crate::clock::Clock) {
        *self.clock.lock().unwrap_or_else(|p| p.into_inner()) = clock;
    }

    /// The durability pragmas as SQLite reports them.
    #[track_caller]
    pub fn pragmas(&self) -> Result<Pragmas> {
        self.read(|c| {
            let synchronous: i64 = c.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
            let fullfsync: i64 = c.query_row("PRAGMA fullfsync", [], |r| r.get(0))?;
            let checkpoint: i64 = c.query_row("PRAGMA checkpoint_fullfsync", [], |r| r.get(0))?;
            let mode: String = c.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
            Ok(Pragmas {
                synchronous,
                fullfsync: fullfsync != 0,
                checkpoint_fullfsync: checkpoint != 0,
                journal_mode_wal: mode.eq_ignore_ascii_case("wal"),
            })
        })
    }

    /// Cuts the store: every later read and write fails with
    /// [`CoreError::Cut`]. Simulates the process dying at this instant for
    /// anything still running in it, without closing the database.
    pub fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
    }

    pub fn is_cut(&self) -> bool {
        self.cut.load(Ordering::SeqCst)
    }

    fn check_cut(&self) -> Result<()> {
        if self.is_cut() {
            Err(CoreError::Cut)
        } else {
            Ok(())
        }
    }

    /// Runs `f` against the connection.
    #[track_caller]
    pub fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.read_timed(f, SLOW_STORE, &LAST_WAIT_WARNING)
    }

    #[track_caller]
    fn read_timed<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T>,
        threshold: Duration,
        last_warning: &Mutex<Option<Instant>>,
    ) -> Result<T> {
        let _order =
            crate::run_store::lock_order::enter(crate::run_store::lock_order::Lock::Sqlite);
        self.check_cut()?;
        let mut timing = StoreTiming::new();
        let mut failure = None;
        let out = self.inner.with_conn(|c| {
            timing.enter();
            let result = match f(c) {
                Ok(v) => Ok(Some(v)),
                Err(e) => {
                    failure = Some(e);
                    Ok(None)
                }
            };
            timing.finish();
            result
        });
        timing.report(
            false,
            std::panic::Location::caller(),
            threshold,
            last_warning,
        );
        #[cfg(any(test, feature = "test-support"))]
        self.burst_reads.fetch_add(1, Ordering::Relaxed);
        match (out, failure) {
            (_, Some(e)) => Err(e),
            (Ok(Some(v)), None) => Ok(v),
            (Ok(None), None) => Err(CoreError::Store("read produced no value".into())),
            (Err(e), None) => Err(backend(e)),
        }
    }

    /// Runs `f` in one immediate write transaction, fenced by the store
    /// lease's epoch. Any error from `f` rolls the whole transaction back.
    #[track_caller]
    pub fn write<T>(&self, f: impl FnOnce(&Transaction) -> Result<T>) -> Result<T> {
        self.write_timed(f, SLOW_STORE, &LAST_WAIT_WARNING)
    }

    #[track_caller]
    fn write_timed<T>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T>,
        threshold: Duration,
        last_warning: &Mutex<Option<Instant>>,
    ) -> Result<T> {
        let _order =
            crate::run_store::lock_order::enter(crate::run_store::lock_order::Lock::Sqlite);
        self.check_cut()?;
        let mut timing = StoreTiming::new();
        let mut failure = None;
        let out = self.inner.with_conn_fenced(|tx| {
            timing.enter();
            #[cfg(any(test, feature = "test-support"))]
            self.write_transactions.fetch_add(1, Ordering::Relaxed);
            let now = self
                .clock
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .now_ms();
            let _time = crate::clock::WriteTime::enter(now);
            let _starts = self.schedule_starts.during_write();
            #[cfg(feature = "test-support")]
            {
                let hook = self.next_write_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let approvals = self.overview_changes.approvals_revision();
            let result = f(tx);
            let dirty = self.overview_changes.take_dirty();
            let outbox_dirty = self.overview_changes.take_outbox_dirty();
            let scope_dirty = self.overview_changes.scope.take_dirty();
            let use_dirty = self.overview_changes.catalog_use.take_dirty();
            let result = match result {
                Ok(v) => Ok((v, dirty, outbox_dirty, scope_dirty, use_dirty)),
                Err(e) => {
                    if self.overview_changes.approvals_revision() != approvals {
                        self.overview_changes.approvals_rolled_back();
                    }
                    // `with_conn_fenced` rolls the transaction back when the
                    // closure returns an SQLite error, so save the closure's
                    // own error, return a placeholder SQLite error to trigger
                    // the rollback, and report the saved error to the caller
                    // instead of the placeholder.
                    failure = Some(e);
                    Err(rusqlite::Error::InvalidQuery)
                }
            };
            timing.finish();
            result
        });
        timing.report(
            true,
            std::panic::Location::caller(),
            threshold,
            last_warning,
        );
        if let Some(e) = failure {
            return Err(e);
        }
        let (value, dirty, outbox_dirty, scope_dirty, use_dirty) = out.map_err(|error| {
            // The commit itself failed.
            self.overview_changes.approvals_rolled_back();
            backend(error)
        })?;
        // A cut that landed while the transaction ran happened "after" the
        // commit: the caller must not act on it, exactly as a process that
        // died right after committing would not.
        self.check_cut()?;
        drop(_order);
        if dirty {
            self.overview_changes.publish();
        }
        if outbox_dirty {
            self.overview_changes.publish_outbox();
        }
        if scope_dirty {
            self.overview_changes.scope.ring();
        }
        if use_dirty {
            self.overview_changes.catalog_use.ring();
        }
        Ok(value)
    }

    /// Counts opened write transactions, including transactions later rolled back.
    #[cfg(any(test, feature = "test-support"))]
    pub fn write_transactions_for_test(&self) -> u64 {
        self.write_transactions.load(Ordering::Relaxed)
    }

    /// Runs `hook` on the next writer thread after its transaction has opened.
    #[cfg(feature = "test-support")]
    pub fn on_next_write_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        assert!(
            self.next_write_hook
                .lock()
                .unwrap()
                .replace(Box::new(hook))
                .is_none()
        );
    }
}

fn persisted_lease_epoch(conn: &Connection) -> rusqlite::Result<u64> {
    conn.prepare_cached("SELECT epoch FROM cortexkit_fence WHERE id=0")?
        .query_row([], |row| read_unsigned(row, 0))
}

pub(crate) fn has_table(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use basal_host::test_support::logs::CapturedLogs;
    use std::sync::Arc;

    fn timing_store(name: &str) -> (Arc<Store>, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "basal-timing-{name}-{}-{}",
            std::process::id(),
            system_now_ms()
        ));
        let store = Store::open(root.join("store.db"), Durability::throwaway()).unwrap();
        (Arc::new(store), root)
    }

    fn field(fields: &str, name: &str) -> u64 {
        fields
            .split(';')
            .find_map(|part| part.strip_prefix(&format!("{name}=")))
            .unwrap()
            .parse()
            .unwrap()
    }

    #[test]
    fn slow_write_reports_caller_and_parts_and_fast_write_is_silent() {
        let (store, root) = timing_store("slow");
        let logs = CapturedLogs::new();
        let limit = Duration::from_millis(10);
        let last = Mutex::new(None);
        let line = line!() + 2;
        store
            .write_timed(
                |_| {
                    std::thread::sleep(Duration::from_millis(30));
                    Ok(())
                },
                limit,
                &last,
            )
            .unwrap();
        store
            .write_timed(|_| Ok(()), Duration::from_secs(60), &last)
            .unwrap();
        let events = logs.0.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        let (level, fields) = &events[0];
        assert_eq!(*level, tracing::Level::WARN);
        assert!(
            fields.contains(&format!("file={:?};", relative_caller(file!()))),
            "{fields}"
        );
        assert!(fields.contains(&format!("line={line};")), "{fields}");
        assert!(field(fields, "closure_ms") >= 10, "{fields}");
        assert_eq!(
            field(fields, "before_ms") + field(fields, "closure_ms") + field(fields, "after_ms"),
            field(fields, "total_ms"),
            "{fields}"
        );
        eprintln!("release caller fields: {fields}");
        drop(events);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn waiting_writes_warn_once_then_debug() {
        // Wide margins: a slow test computer must not turn a waiter into a holder.
        let (store, root) = timing_store("wait");
        let logs = CapturedLogs::new();
        let last = Mutex::new(None);
        for _ in 0..2 {
            let (entered, ready) = std::sync::mpsc::channel();
            store.on_next_write_for_test(move || {
                entered.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(600));
            });
            let holder = Arc::clone(&store);
            let thread = std::thread::spawn(move || holder.write(|_| Ok(())).unwrap());
            ready.recv().unwrap();
            store
                .write_timed(|_| Ok(()), Duration::from_millis(200), &last)
                .unwrap();
            thread.join().unwrap();
        }
        let events = logs.0.lock().unwrap();
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].0, tracing::Level::WARN);
        assert_eq!(events[1].0, tracing::Level::DEBUG);
        for (_, fields) in events.iter() {
            assert!(field(fields, "before_ms") >= 200, "{fields}");
            assert!(
                field(fields, "closure_ms") + field(fields, "after_ms") < 200,
                "{fields}"
            );
        }
        drop(events);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn slow_read_reports_and_fast_read_is_silent() {
        let (store, root) = timing_store("read");
        let logs = CapturedLogs::new();
        let last = Mutex::new(None);
        store
            .read_timed(
                |_| {
                    std::thread::sleep(Duration::from_millis(30));
                    Ok(())
                },
                Duration::from_millis(10),
                &last,
            )
            .unwrap();
        store
            .read_timed(|_| Ok(()), Duration::from_secs(60), &last)
            .unwrap();
        let events = logs.0.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].0, tracing::Level::WARN);
        assert!(events[0].1.contains("slow database read"), "{events:?}");
        assert!(field(&events[0].1, "closure_ms") >= 10);
        drop(events);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn caller_paths_never_expose_workspace_parent() {
        assert_eq!(
            relative_caller("/private/home/project/crates/foo/src/lib.rs"),
            "crates/foo/src/lib.rs"
        );
        assert_eq!(
            relative_caller("C:\\private\\project\\crates\\foo\\src\\lib.rs"),
            "crates\\foo\\src\\lib.rs"
        );
        assert_eq!(
            relative_caller("/private/home/project/other.rs"),
            "<unknown>"
        );
    }

    #[test]
    fn real_and_dry_run_store_owners_refuse_each_others_copies() {
        let root = std::env::temp_dir().join(format!(
            "basal-store-owner-{}-{}",
            std::process::id(),
            system_now_ms(),
        ));
        let real = root.join("real/store.db");
        let scratch_dir = root.join("scratch");
        drop(Store::open(&real, Durability::throwaway()).unwrap());
        drop(Store::open_dry_run(&scratch_dir).unwrap());

        let copied_real = root.join("real-copy");
        std::fs::create_dir(&copied_real).unwrap();
        std::fs::copy(&real, copied_real.join("scratch.db")).unwrap();
        let copied_scratch = root.join("scratch-copy/store.db");
        std::fs::create_dir(copied_scratch.parent().unwrap()).unwrap();
        std::fs::copy(scratch_dir.join("scratch.db"), &copied_scratch).unwrap();

        assert_mismatch(Store::open_dry_run(&copied_real), "core", "dry-run");
        assert_mismatch(
            Store::open(&copied_scratch, Durability::throwaway()),
            "dry-run",
            "core",
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    fn assert_mismatch(result: Result<Store>, recorded: &str, requested: &str) {
        let expected = StoreError::OwnershipMismatch {
            recorded_module_id: "basal".into(),
            recorded_storage_namespace: recorded.into(),
            requested_module_id: "basal".into(),
            requested_storage_namespace: requested.into(),
        };
        assert!(
            matches!(result, Err(CoreError::Store(ref error)) if error == &expected.to_string()),
            "expected {expected}, got {:?}",
            result.map(|_| ())
        );
    }

    #[test]
    fn sqlite_unsigned_values_are_checked_at_the_boundary() {
        let conn = crate::sqlite::open_in_memory().unwrap();
        let max = u64::try_from(i64::MAX).unwrap();
        assert_eq!(
            conn.query_row("SELECT ?1", [sqlite_integer(max).unwrap()], |row| {
                read_unsigned::<u64>(row, 0)
            })
            .unwrap(),
            max
        );
        assert!(matches!(
            sqlite_integer(max + 1),
            Err(rusqlite::Error::ToSqlConversionFailure(_))
        ));
        assert!(matches!(
            conn.query_row("SELECT -1", [], |row| read_unsigned::<usize>(row, 0)),
            Err(rusqlite::Error::IntegralValueOutOfRange(0, -1))
        ));
        assert!(matches!(
            conn.query_row("SELECT -1", [], |row| read_optional_unsigned::<u64>(row, 0)),
            Err(rusqlite::Error::IntegralValueOutOfRange(0, -1))
        ));
        assert_eq!(
            conn.query_row("SELECT NULL", [], |row| read_optional_unsigned::<u64>(
                row, 0
            ))
            .unwrap(),
            None
        );
    }
}

#[cfg(test)]
mod approval_migrations {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn v1_migration_sql_is_unchanged() {
        let original = include_str!("run_cutover/initial_schema_v1.sql");
        assert_eq!(MIGRATIONS[0].version, 1);
        assert_eq!(MIGRATIONS[0].statements.as_bytes(), original.as_bytes());
        assert!(FRESH_BOOTSTRAP.statements.starts_with(original));
        assert_eq!(
            crate::ids::hex(&Sha256::digest(original)),
            "c011b6dd880790a732595ae7aebe824aa573d0c1ed9a6736ca6ab697b5edeec3",
        );
    }

    #[test]
    fn fresh_bootstrap_survives_both_commit_windows() {
        let path = std::env::temp_dir().join(format!(
            "basal-approval-bootstrap-{}-{}",
            std::process::id(),
            system_now_ms(),
        ));
        let db = path.join("store.db");
        {
            crate::sqlite::initialize().unwrap();
            let inner = open_sqlite(&descriptor(&db, STORE_OWNER_NAMESPACE)).unwrap();
            // Only the shared version ledger committed, not the meta table.
            assert_eq!(inner.migrate(NAMESPACE, &[]).unwrap().recorded, 0);
            assert!(!inner.with_conn(|conn| has_table(conn, "meta")).unwrap());
        }
        // Stop the real opener just after v1 commits, before any later migration.
        assert!(matches!(
            Store::open_with_bootstrap_hook(
                &db,
                STORE_OWNER_NAMESPACE,
                Durability::default(),
                || Err(CoreError::Cut)
            ),
            Err(CoreError::Cut)
        ));
        {
            let conn = crate::sqlite::open(&db).unwrap();
            assert!(has_table(&conn, "meta").unwrap());
            assert!(!has_table(&conn, "flows").unwrap());
            assert_no_import_marker(&conn);
            assert!(
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM meta WHERE key='fresh_bootstrap' AND value='1')
                         AND NOT EXISTS(SELECT 1 FROM meta WHERE key='store_id')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
            );
        }
        let store = Store::open(&db, Durability::default()).unwrap();
        assert!(store.is_fresh());
        store
            .read(|conn| {
                assert_no_import_marker(conn);
                assert!(has_table(conn, "flows")?);
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn legacy_bootstrap_marker_survives_crash_before_store_id() {
        // The old opener could commit this v1 batch and crash before saving
        // store_id. Open those bytes as-is instead of modifying a new store.
        const OLD_BOOTSTRAP: cortexkit_store::Migration = cortexkit_store::Migration {
            version: 1,
            statements: concat!(
                include_str!("run_cutover/initial_schema_v1.sql"),
                "INSERT INTO meta(key,value) VALUES('approvals_import_done','1');\n",
            ),
        };
        let path = std::env::temp_dir().join(format!(
            "basal-legacy-bootstrap-{}-{}",
            std::process::id(),
            system_now_ms(),
        ));
        let db = path.join("store.db");
        {
            crate::sqlite::initialize().unwrap();
            let inner = open_sqlite(&descriptor(&db, STORE_OWNER_NAMESPACE)).unwrap();
            inner.migrate(NAMESPACE, &[OLD_BOOTSTRAP]).unwrap();
        }
        let store = Store::open(&db, Durability::default()).unwrap();
        assert!(store.is_fresh());
        drop(store);
        let reopened = Store::open(&db, Durability::default()).unwrap();
        assert!(!reopened.is_fresh());
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn assert_no_import_marker(conn: &Connection) {
        let done: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key='approvals_import_done'",
                [],
                |r| r.get(0),
            )
            .optional()
            .unwrap();
        assert_eq!(done, None);
    }
}
