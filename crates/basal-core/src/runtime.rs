//! The runtime: the store, the host, and everything that runs beside an
//! activation (dispatches in flight, completions arriving, wakeups).
//!
//! Concurrency model: plain threads. An activation runs on the caller's
//! thread and talks to its worker over blocking frames; every remote call is
//! dispatched on its own thread, so several calls of one run are in flight
//! at once and finish in any order; completions of long-running calls arrive
//! on whatever thread the host uses. All of them meet in the store, whose
//! single connection serialises transactions, and in one condition variable
//! that wakes a blocked activation when anything arrives. Nothing here needs
//! an async runtime: SQLite and the worker pipes are blocking, and a module
//! that embeds this next to an async client calls it from blocking threads.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(test)]
use basal_host::CallRequest;
use basal_host::{
    Catalog, Completion, CompletionAck, CompletionSink, Host, HostOutcome, SinkError,
    UnknownOutcome, UnknownReason,
};
use basal_proto::{Budgets, CallKind, JsonText};
use serde_json::json;

use crate::admission::{self, Admission, AdmitContext, TriggerSpec};
use crate::authorize::ShellDenylist;
use crate::channel::WorkerSource;
use crate::clock::Clock;
use crate::error::{CoreError, Result};
use crate::hooks::Hooks;

use crate::kv::KvLimits;
use crate::model::{CallRow, Run, RunState, StoredClass};
use crate::rate::RateLimits;
use crate::runs::Lease;
use crate::store::{RestoreHold, Store};

#[cfg(test)]
#[path = "runtime_regressions.rs"]
mod regressions;

/// Per-run limits, besides the per-activation budgets the worker enforces.
/// The JS heap limit does not cover the parent's buffers or the store, so
/// every argument and result is capped in bytes in the parent before
/// anything parses it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimits {
    /// Host calls one run may issue; the next one fails the run.
    pub max_calls: u64,
    /// Bytes one run's journal may hold (arguments, requests sent and
    /// outcomes); a call that would pass it fails the run. Kept well under
    /// the IPC frame cap, so a run's replay prefix always fits one frame.
    pub max_journal_bytes: u64,
    /// The largest argument of one call; a larger one is refused as a
    /// journaled rejection before it is parsed.
    pub max_arg_bytes: usize,
    /// The largest result of one call; a larger one is recorded as a
    /// rejection with code `result_too_large` before anything parses it.
    pub max_result_bytes: usize,
    /// How long a run may take whose manifest sets no deadline. The time the
    /// computer sleeps doesn't count.
    pub default_deadline: Duration,
}

impl Default for RunLimits {
    fn default() -> Self {
        Self {
            max_calls: 10_000,
            max_journal_bytes: 16 * 1024 * 1024,
            max_arg_bytes: 256 * 1024,
            max_result_bytes: 512 * 1024,
            default_deadline: Duration::from_secs(600),
        }
    }
}

/// Runtime settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// This process's owner identity, written into every run it drives.
    pub owner: String,
    pub budgets: Budgets,
    /// Wall-clock limit for one activation, from the `Activate` frame to the
    /// worker's ending. Waiting on the host counts. A run that got further in
    /// it goes on in another activation, up to the run's own deadline.
    pub activation_deadline: Duration,
    /// How many times a transient `Unavailable` is retried inside one call,
    /// when retrying is safe.
    pub unavailable_retries: u32,
    pub retry_backoff: Duration,
    /// Backoff for a provider's known-unsent refusal when it supplies no hint.
    /// These retries replay an activation, rather than retrying a transport send.
    pub deferral_retry: Duration,
    pub deferral_retry_max: Duration,
    /// The run fails after this many activations have ended with a broken
    /// worker, or after this many in a row have reached their time limit without
    /// getting the run any further.
    pub max_broken_activations: u32,
    /// How long whoever ends a run waits for a call of it that has not
    /// returned. After that the run ends on a thread of its own.
    pub close_patience: Duration,
    /// A run made runnable by a completion is resumed at once on a worker
    /// from the source.
    pub auto_resume: bool,
    /// Route authorized self-ending calls to a capture host instead of applying
    /// the local instance lifecycle effect. Only disposable dry-run runtimes
    /// enable this; ordinary-flow authorization still refuses the primitive.
    pub capture_instance_end: bool,
    /// The clock for rate windows and run deadlines.
    pub clock: Clock,
    /// Module ops no flow may call, even when its manifest lists them.
    pub shell_denylist: ShellDenylist,
    pub limits: RunLimits,
    pub kv: KvLimits,
    pub rate: RateLimits,
    /// The scheduler's settings, used when an approval plans the fires a
    /// replaced schedule owed, and by [`Runtime::scheduler`].
    pub schedule: crate::schedule::SchedulerConfig,
    /// Whether the install gate requires a configured head scope (see
    /// [`crate::gate`]). Local approval is always required.
    pub install_gate: crate::gate::InstallGate,
    /// How long a deferred run waits for its next install gate check.
    /// Each further deferral doubles it, up to
    /// `install_gate_retry_max`.
    pub install_gate_retry: Duration,
    pub install_gate_retry_max: Duration,
    /// Let tests reapply generations containing versions seeded with named secrets.
    /// New catalog versions still go through provider-only manifest intake.
    pub catalog_secrets: bool,
    pub retention: crate::retention::RetentionConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            owner: format!("basal-{}", std::process::id()),
            budgets: Budgets::default(),
            activation_deadline: Duration::from_secs(60),
            unavailable_retries: 3,
            retry_backoff: Duration::from_millis(5),
            deferral_retry: Duration::from_secs(1),
            deferral_retry_max: Duration::from_secs(60),
            max_broken_activations: 3,
            close_patience: crate::run_store::CLOSE_PATIENCE,
            auto_resume: false,
            capture_instance_end: false,
            clock: Clock::system(),
            shell_denylist: ShellDenylist::default(),
            limits: RunLimits::default(),
            kv: KvLimits::default(),
            rate: RateLimits::default(),
            schedule: crate::schedule::SchedulerConfig::default(),
            install_gate: crate::gate::InstallGate::Core,
            install_gate_retry: Duration::from_secs(1),
            install_gate_retry_max: Duration::from_secs(60),
            catalog_secrets: false,
            retention: crate::retention::RetentionConfig::default(),
        }
    }
}

/// How an activation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationEnd {
    Succeeded {
        value: String,
    },
    Failed {
        kind: String,
        detail: String,
    },
    /// An activation could not be completed because SQLite reported damage.
    StoreDamaged(CoreError),
    Suspended {
        awaited: Vec<u64>,
    },
    /// The run is runnable again: something arrived as it suspended, the
    /// activation reached its time limit, or the worker broke. The run will be
    /// replayed on another worker.
    Requeued,
    NeedsReconcile {
        positions: Vec<u64>,
    },
    EngineMismatch {
        detail: String,
    },
    /// Another activation took the run, or it was cancelled. Nothing more
    /// was written for this one and its worker was killed.
    OwnerLost,
    /// A hook simulated a crash.
    Crashed,
    /// The run was not pending, so no activation started.
    NotRunnable {
        state: RunState,
    },
    /// An earlier run of the same flow holds the flow's slot; this one
    /// waits until that run reaches a terminal state.
    Waiting {
        holder: String,
    },
    /// The install gate got no answer from core (unreachable, timed out, or
    /// a reply basal cannot read), so nothing was activated. The run stays
    /// pending and is not offered again for `retry_in`.
    Deferred {
        detail: String,
        retry_in: Duration,
    },
    /// Core no longer stands behind the run's flow version: the version is
    /// recorded as revoked and the run was cancelled before activating.
    Revoked {
        version: u32,
        cause: crate::gate::RevokeCause,
        detail: String,
    },
}

impl std::fmt::Display for ActivationEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let calls = |positions: &[u64]| {
            positions
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self {
            Self::Succeeded { .. } => f.write_str("succeeded"),
            Self::Failed { kind, detail } => write!(f, "failed ({kind}): {detail}"),
            Self::StoreDamaged(error) => write!(f, "failed (store): {error}"),
            Self::Suspended { awaited } => write!(f, "waiting for calls {}", calls(awaited)),
            Self::Requeued => f.write_str("queued again"),
            Self::NeedsReconcile { positions } => {
                write!(f, "the outcome of calls {} is unknown", calls(positions))
            }
            Self::EngineMismatch { detail } => write!(f, "not run: {detail}"),
            Self::OwnerLost => f.write_str("stopped: the run was cancelled or taken over"),
            Self::Crashed => f.write_str("crashed"),
            Self::NotRunnable { state } => write!(f, "not started: the run is {}", state.as_str()),
            Self::Waiting { holder } => write!(f, "waiting for run {holder} of the same flow"),
            Self::Deferred { detail, .. } => write!(f, "deferred: {detail}"),
            Self::Revoked {
                version, detail, ..
            } => write!(f, "version {version} was revoked: {detail}"),
        }
    }
}

/// A wake-up counter: bumped whenever anything a blocked activation might
/// wait for is committed.
pub(crate) struct Signal {
    epoch: Mutex<u64>,
    cond: Condvar,
    listener: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Signal {
    fn lock(&self) -> MutexGuard<'_, u64> {
        lock(&self.epoch)
    }

    pub(crate) fn current(&self) -> u64 {
        *self.lock()
    }

    pub(crate) fn bump(&self) {
        *self.lock() += 1;
        self.cond.notify_all();
        let listener = lock(&self.listener).clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    /// Waits until the counter moves past `seen` or `timeout` passes.
    pub(crate) fn wait(&self, seen: u64, timeout: Duration) {
        let guard = self.lock();
        let _ = self
            .cond
            .wait_timeout_while(guard, timeout, |epoch| *epoch == seen);
    }
}

/// State shared by every runtime handle over one store in one process.
pub(crate) struct Shared {
    pub(crate) staged_hosts: Option<Arc<crate::run_host::RecoveredHosts>>,
    pub(crate) staged_owners: Mutex<HashMap<String, (u64, String)>>,
    pub(crate) staged_workers: Mutex<HashMap<(String, u64), std::thread::ThreadId>>,
    pub(crate) staged_stopped: Condvar,
    /// A store failure of a close that went on without its caller. The next
    /// deadline sweep returns it, so it ends the engine like its own failures.
    close_failure: Mutex<Option<CoreError>>,
    pub(crate) ready: AtomicBool,
    pub(crate) removal_drain: Mutex<()>,
    stopping: AtomicBool,
    pub(crate) store: Arc<Store>,
    pub(crate) host: Arc<dyn Host>,
    pub(crate) catalog: Arc<dyn Catalog>,
    pub(crate) hooks: Arc<dyn Hooks>,
    pub(crate) source: Option<Arc<dyn WorkerSource>>,

    pub(crate) flow_routes: Mutex<()>,
    pub(crate) flow_head_slots: crate::gate::HeadSlots,
    pub(crate) flow_scope_enabled: AtomicBool,
    pub(crate) flow_scope_progress: Mutex<crate::flow_scope::ScopeProgress>,
    pub(crate) scope_dispatches: Mutex<crate::flow_scope::ScopeDispatches>,
    /// The access publisher's last pass failed, and it waits before it tries
    /// again.
    pub(crate) flow_scope_backing_off: AtomicBool,
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) flow_scope_passes: std::sync::atomic::AtomicU64,
    /// Deferred runs and when they may be checked again. In memory: a restart
    /// checks every run at once.
    pub(crate) gate_backoff: Mutex<HashMap<String, crate::gate::Backoff>>,
    /// The vault's last answers about installs that wait for their keys, by
    /// outbox row. In memory: after a restart, the first one is a new start.
    pub(crate) key_looks: Mutex<HashMap<i64, crate::secret_install_wait::KeyLook>>,
    event_scope_warnings: Mutex<EventScopeWarnings>,
    // Missing-scope warnings survive retries and run closure until restart.
    warned_missing_flow_scopes: Mutex<HashSet<String>>,
    pub(crate) project_folders: Mutex<crate::project_folders::Cache>,

    pub(crate) signal: Signal,
    threads: Mutex<Vec<JoinHandle<()>>>,
    pub(crate) retention_next: Mutex<Option<i64>>,
    /// When the run log is next cleaned up. `None` until the first retention
    /// pass after a start, which does it too.
    pub(crate) log_next: Mutex<Option<i64>>,
    /// Where the deletion of old runs goes on after a full batch.
    pub(crate) prune_from: Mutex<Option<crate::run_retention::Position>>,
    /// When the next batch of [`Runtime::trim_backlog`] is due. `None` while
    /// no batch is known to wait.
    pub(crate) trim_next: Mutex<Option<i64>>,
    pub(crate) refusal_flush: Mutex<()>,
    /// The `fs.write` temporary files this process is writing now.
    pub(crate) fs_temps: crate::retention::FsTemps,
}

const EVENT_SCOPE_WARNING_HISTORY: usize = 4096;

/// Warning state is process-local, so one repeat after restart is expected.
/// Ended runs are removed and FIFO eviction bounds the remaining live IDs.
#[derive(Default)]
struct EventScopeWarnings {
    run_ids: HashSet<String>,
    order: VecDeque<String>,
}

impl EventScopeWarnings {
    fn insert_once(&mut self, run_id: &str) -> bool {
        if !self.run_ids.insert(run_id.to_owned()) {
            return false;
        }
        self.order.push_back(run_id.to_owned());
        while self.order.len() > EVENT_SCOPE_WARNING_HISTORY {
            if let Some(expired) = self.order.pop_front() {
                self.run_ids.remove(&expired);
            }
        }
        true
    }

    fn remove(&mut self, run_id: &str) {
        if self.run_ids.remove(run_id) {
            self.order.retain(|id| id != run_id);
        }
    }
}

/// A handle on the runtime. Cheap to clone.
#[derive(Clone)]
pub struct Runtime {
    pub(crate) shared: Arc<Shared>,
    pub(crate) config: Arc<Config>,
}

/// The completion sink handed to the host. It holds the runtime weakly, so
/// a host outliving the runtime does not keep its store open.
struct Sink {
    shared: Weak<Shared>,
    config: Arc<Config>,
}

impl CompletionSink for Sink {
    fn complete(&self, c: &Completion) -> std::result::Result<CompletionAck, SinkError> {
        let shared = self
            .shared
            .upgrade()
            .ok_or_else(|| SinkError("the runtime is gone".into()))?;
        let rt = Runtime {
            shared,
            config: self.config.clone(),
        };
        rt.complete(c).map_err(|e| SinkError(e.to_string()))
    }

    fn unknown(&self, u: &UnknownOutcome) -> std::result::Result<CompletionAck, SinkError> {
        let shared = self
            .shared
            .upgrade()
            .ok_or_else(|| SinkError("the runtime is gone".into()))?;
        Runtime {
            shared,
            config: self.config.clone(),
        }
        .unknown(u)
        .map_err(|e| SinkError(e.to_string()))?
        .ok_or_else(|| SinkError("the run is running; report the unknown outcome again".into()))
    }
}

use basal_proto::util::lock;

/// The rejection recorded for a call the host could not be reached for,
/// when the call provably had no effect.
pub(crate) fn unavailable_rejection(detail: &str) -> HostOutcome {
    HostOutcome::rejected(
        JsonText::new(
            json!({"message": "host unavailable", "code": "unavailable", "detail": detail})
                .to_string(),
        )
        .unwrap_or_else(|_| JsonText::null()),
    )
}

impl Runtime {
    /// Migrate and recover the log before constructing or attaching a runtime.
    pub fn new(
        store: Arc<Store>,
        host: Arc<dyn Host>,
        catalog: Arc<dyn Catalog>,
        hooks: Arc<dyn Hooks>,
        source: Option<Arc<dyn WorkerSource>>,
        config: Config,
    ) -> Result<Self> {
        let recovered = Self::recover_hosts(store, hooks.clone(), &config)?;
        let rt = Self::new_staged(recovered, host, catalog, hooks, source, config)?;
        rt.recover()?;
        Ok(rt)
    }

    /// Startup preparation has no host, runtime or worker side effects. The
    /// returned registry is complete before decision adapters or sinks attach.
    pub fn recover_hosts(
        store: Arc<Store>,
        hooks: Arc<dyn Hooks>,
        config: &Config,
    ) -> Result<Arc<crate::run_host::RecoveredHosts>> {
        store.require_unheld()?;
        let directory = store.read(crate::store::run_log_path)?;
        crate::run_cutover::Migration::new(store.clone(), &directory, hooks.clone()).run()?;
        store.write(|tx| {
            Self::ensure_startup_indexes(tx)?;
            crate::restore_at_rest::event_floor::correct_all(tx, config.clock.now_ms())?;
            // Earlier builds kept the input of settled flow model calls. The
            // limit keeps a start short; later starts clear what is left.
            tx.execute(
                "UPDATE classify_costs SET args='{}' WHERE rowid IN (
                     SELECT rowid FROM classify_costs
                     WHERE kind='flow' AND charged IS NOT NULL AND args<>'{}' LIMIT 10000)",
                [],
            )?;
            Ok(())
        })?;
        let meta = store.read(crate::run_store_sql::meta)?;
        let (writer, recovered) =
            crate::run_log::RunLog::<crate::run_records::Record>::open_restoring(
                crate::run_log::Config {
                    directory,
                    identity: crate::run_log::Identity {
                        store_id: meta.store_id.as_bytes().try_into().map_err(|_| {
                            CoreError::Corrupt("store identity must contain 16 bytes".into())
                        })?,
                        log_epoch: meta.log_epoch,
                    },
                    lease_epoch: store.lease_epoch(),
                    target_size: crate::run_log::Config::TARGET_SIZE,
                    hooks: hooks.clone(),
                },
                store.clone(),
            )
            .map_err(|e| CoreError::Store(e.to_string()))?;
        // Not before the log is open: a log with a run number that this store
        // has yet to give out shows that the store was restored, and a raised
        // counter would hide that.
        crate::run_admission::raise_sequence_above_queue(&store)?;
        let log = Arc::new(writer);
        let budgets = crate::run_driver::Budgets {
            dispatch_window_ms: i64::try_from(config.rate.window.as_millis())
                .map_err(|_| CoreError::Invalid("invalid rate window".into()))?,
            dispatches: u64::from(config.rate.max_dispatches),
            cost_micros: u64::MAX,
            cost_window: None,
        };
        Ok(Arc::new(crate::run_host::RecoveredHosts::recover(
            store,
            log.clone(),
            Arc::new(log.watermark()),
            &recovered.records,
            budgets,
            hooks,
            config.clock.clone(),
        )?))
    }

    // Older stores may lack these additive indexes. In particular, program
    // recovery must be able to find the small set of unpublished replies
    // without scanning every keyed call that the store has ever seen.
    fn ensure_startup_indexes(tx: &rusqlite::Transaction<'_>) -> Result<()> {
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS run_history_flow_ended
             ON run_history(flow_id, ended_at DESC, admit_seq DESC, run_id DESC);
             CREATE INDEX IF NOT EXISTS outbox_waiting ON outbox(kind, seq)
             WHERE delivered_at IS NULL AND bus_published_at IS NULL;
             CREATE INDEX IF NOT EXISTS schedules_updated ON schedules(state, updated_at);
             CREATE INDEX IF NOT EXISTS template_event_published
             ON template_event_outbox(published_at) WHERE published_at IS NOT NULL;
             CREATE INDEX IF NOT EXISTS flow_grant_losses_polling
             ON flow_grant_losses(flow_id, provider, grant_key) WHERE state='polling';
             CREATE INDEX IF NOT EXISTS codemode_tool_calls_owed
             ON codemode_tool_calls(run_id) WHERE published=0;",
        )?;
        Ok(())
    }

    /// Builds the flow readers for a held serving store. There is no run log,
    /// recovery, worker source or host attachment, and execution stays disabled.
    pub fn new_held(
        store: Arc<Store>,
        host: Arc<dyn Host>,
        catalog: Arc<dyn Catalog>,
        hooks: Arc<dyn Hooks>,
        config: Config,
    ) -> Result<Self> {
        match store.restore_hold() {
            RestoreHold::Held(_) => {}
            RestoreHold::Absent => {
                return Err(CoreError::Invalid(
                    "a held runtime requires a restore".into(),
                ));
            }
            RestoreHold::Invalid(reason) => {
                return Err(CoreError::Corrupt(format!(
                    "invalid restore evidence: {reason}"
                )));
            }
        }
        store.write(Self::ensure_startup_indexes)?;
        Ok(Self::new_inner(
            store, host, catalog, hooks, None, config, None,
        ))
    }

    /// Staged construction requires completed registry recovery before attach
    /// can poll saved host work. The production host bundle is built between
    /// recovery and this constructor so its adapters see the complete registry.
    pub fn new_staged(
        hosts: Arc<crate::run_host::RecoveredHosts>,
        host: Arc<dyn Host>,
        catalog: Arc<dyn Catalog>,
        hooks: Arc<dyn Hooks>,
        source: Option<Arc<dyn WorkerSource>>,
        config: Config,
    ) -> Result<Self> {
        hosts.store.require_unheld()?;
        let rt = Self::new_inner(
            hosts.store.clone(),
            host,
            catalog,
            hooks,
            source,
            config,
            Some(hosts),
        );
        rt.configure_staged_decisions()?;
        rt.capture_existing_removals()?;
        rt.resume_run_removals()?;
        if !rt.removals_complete()? {
            return Err(CoreError::Unavailable(
                "removed runs are still closing during startup".into(),
            ));
        }
        rt.shared
            .staged_hosts
            .as_ref()
            .expect("staged runtime")
            .end_lost_runs()?;
        rt.lift_replaced_after_update()?;
        crate::packages::catalog_copies::reconcile_schedules_at_startup(&rt)?;
        rt.follow_zone_data()?;
        rt.raise_early_ends_after_update()?;
        rt.keep_disabled_after_update()?;
        rt.resume_replaced_versions_after_update()?;
        rt.attach_host();
        rt.flush_staged_live_refusals()?;
        rt.flush_refusals()?;
        rt.shared.ready.store(true, Ordering::Release);
        rt.start_owed_creations()?;
        Ok(rt)
    }

    fn follow_zone_data(&self) -> Result<()> {
        let now = jiff::Timestamp::from_millisecond(self.config.clock.now_ms())
            .map_err(|error| CoreError::Invalid(error.to_string()))?;
        let release = crate::schedule::spec::zone_data_release();
        let moved = crate::schedule::table::follow_zone_data(self.store(), release, now)?;
        if moved > 0 {
            tracing::info!(
                release,
                moved,
                "schedules follow the time zone rules of this version"
            );
        }
        Ok(())
    }

    fn new_inner(
        store: Arc<Store>,
        host: Arc<dyn Host>,
        catalog: Arc<dyn Catalog>,
        hooks: Arc<dyn Hooks>,
        source: Option<Arc<dyn WorkerSource>>,
        config: Config,
        staged_hosts: Option<Arc<crate::run_host::RecoveredHosts>>,
    ) -> Self {
        store.set_clock(config.clock.clone());
        let shared = Arc::new(Shared {
            staged_hosts,
            staged_owners: Mutex::new(HashMap::new()),
            staged_workers: Mutex::new(HashMap::new()),
            staged_stopped: Condvar::new(),
            close_failure: Mutex::new(None),
            ready: AtomicBool::new(false),
            removal_drain: Mutex::new(()),
            stopping: AtomicBool::new(false),
            store,
            host,
            catalog,
            hooks,
            source,

            flow_routes: Mutex::new(()),
            flow_head_slots: Default::default(),
            flow_scope_enabled: AtomicBool::new(false),
            flow_scope_progress: Default::default(),
            scope_dispatches: Default::default(),
            flow_scope_backing_off: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-support"))]
            flow_scope_passes: Default::default(),
            gate_backoff: Mutex::new(HashMap::new()),
            key_looks: Mutex::new(HashMap::new()),
            event_scope_warnings: Mutex::new(EventScopeWarnings::default()),
            warned_missing_flow_scopes: Mutex::new(HashSet::new()),
            project_folders: Default::default(),

            signal: Signal {
                epoch: Mutex::new(0),
                cond: Condvar::new(),
                listener: Mutex::new(None),
            },
            threads: Mutex::new(Vec::new()),
            retention_next: Mutex::new(None),
            log_next: Mutex::new(None),
            prune_from: Mutex::new(None),
            trim_next: Mutex::new(None),
            refusal_flush: Mutex::new(()),
            fs_temps: crate::retention::FsTemps::default(),
        });
        let config = Arc::new(config);
        if matches!(shared.store.restore_hold(), RestoreHold::Absent) {
            let work = Arc::downgrade(&shared);
            shared.host.on_catalog_change(Arc::new(move || {
                if let Some(shared) = work.upgrade() {
                    // Only the access records depend on the daemon's connection
                    // and catalog. Every other wait that ends when a module is
                    // back has a timer of its own, which a wake-up can't shorten.
                    shared.store.overview_changes().scope.ring_daemon();
                }
            }));
        }
        let rt = Self { shared, config };
        {}
        rt
    }

    fn attach_host(&self) {
        self.shared.host.attach(Arc::new(Sink {
            shared: Arc::downgrade(&self.shared),
            config: self.config.clone(),
        }));
        self.shared
            .host
            .bind_fs_temps(crate::retention::fs_temp_ledger(&self.shared));
    }

    /// Exposes individual startup probes without attaching a host or draining
    /// pending deliveries first. Admission needs the recovered run log; readers
    /// that only query tables do not.
    #[cfg(test)]
    pub(crate) fn for_restore_probe(
        store: Arc<Store>,
        recovered: Option<Arc<crate::run_host::RecoveredHosts>>,
        host: Arc<dyn Host>,
        catalog: Arc<dyn Catalog>,
        source: Arc<dyn WorkerSource>,
        config: Config,
    ) -> Result<Self> {
        store.require_unheld()?;
        Ok(Self::new_inner(
            store,
            host,
            catalog,
            Arc::new(crate::NoHooks),
            Some(source),
            config,
            recovered,
        ))
    }

    /// Another handle on the same store and process state with a different
    /// owner identity, standing in for a second owner taking runs over.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_owner(&self, owner: &str) -> Self {
        let mut config = (*self.config).clone();
        config.owner = owner.to_owned();
        Self {
            shared: self.shared.clone(),
            config: Arc::new(config),
        }
    }

    /// Another handle on the same process state with other settings.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_config_for_test(&self, config: Config) -> Self {
        Self {
            shared: self.shared.clone(),
            config: Arc::new(config),
        }
    }

    pub fn store(&self) -> &Store {
        &self.shared.store
    }

    /// Selects the stored package bytes and any copy binding for a dry run.
    /// This does not authorize the caller or check whether the version may serve.
    pub fn select_package_preview(
        &self,
        flow_id: &str,
        version: Option<u32>,
        params_present: bool,
    ) -> Result<crate::PreviewSelection> {
        self.store().read(|conn| {
            // Store::read borrows a connection, but does not start a transaction.
            let tx = conn.unchecked_transaction()?;
            let selection =
                crate::standing::preview::select(&tx, flow_id, version, params_present)?;
            tx.commit()?;
            Ok(selection)
        })
    }

    pub fn start_catalog_use(
        &self,
        transport: Arc<dyn basal_host::transport::Transport>,
        computer_id: String,
        panicked: impl FnOnce(&str) + Send + 'static,
    ) -> Result<crate::catalog_use::Worker> {
        crate::catalog_use::Worker::start(
            self.shared.store.clone(),
            Arc::new(crate::catalog_use::EntorhinalClient(transport)),
            computer_id,
            panicked,
        )
    }

    /// Whether this runtime was built with recovered run-log hosts.
    pub fn uses_run_log(&self) -> bool {
        self.shared.staged_hosts.is_some()
    }

    /// Stop this runtime's execution writes before closing hosts or workers.
    /// Durable running claims and unfinished calls are left for a new runtime's
    /// recovery. A transaction already executing is allowed to finish normally.
    pub fn stop_for_recovery(&self) {
        self.shared.stopping.store(true, Ordering::Release);
        self.shared.signal.bump();
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.shared.stopping.load(Ordering::Acquire)
    }

    fn write_execution<T>(
        &self,
        write: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.shared.store.write(|tx| {
            // Check after acquiring the writer: a queued dispatch/completion may
            // wake only after shutdown has closed the transport that served it.
            if self.is_stopping() {
                return Err(CoreError::Unavailable(
                    "runtime stopped for recovery".into(),
                ));
            }
            write(tx)
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// How many full passes the access publisher made.
    #[cfg(any(test, feature = "test-support"))]
    pub fn flow_scope_passes_for_test(&self) -> u64 {
        self.shared.flow_scope_passes.load(Ordering::SeqCst)
    }

    /// Attaches the engine's coalescing wake signal. The callback must not
    /// read the store: commits may notify while holding other runtime locks.
    pub fn on_work(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        *lock(&self.shared.signal.listener) = Some(notify);
    }

    // ---- Admission ---------------------------------------------------------

    pub(crate) fn admit_context(&self) -> Result<AdmitContext> {
        Ok(AdmitContext {
            now_ms: self.config.clock.now_ms(),
            rate: self.config.rate,
            default_deadline_ms: i64::try_from(self.config.limits.default_deadline.as_millis())
                .map_err(|_| CoreError::Invalid("default deadline too long".into()))?,
        })
    }

    /// Admits a trigger whose spec carries the flow's approved script and
    /// manifest. Anything else is refused as [`Admission::NotApproved`].
    pub fn admit(&self, spec: &TriggerSpec) -> Result<Admission> {
        self.staged_admit(spec)
    }

    /// Admits a trigger under the flow's currently approved version.
    pub fn admit_trigger(
        &self,
        flow_id: &str,
        trigger_id: &str,
        trigger: JsonText,
    ) -> Result<Admission> {
        self.staged_admit_trigger(flow_id, trigger_id, trigger)
    }

    /// A scheduler sharing this runtime's clock and admission limits.
    pub fn scheduler(&self) -> Result<crate::schedule::Scheduler> {
        self.store().require_unheld()?;
        let ctx = self.admit_context()?;
        Ok(crate::schedule::Scheduler::new(
            self.clone(),
            Arc::new(self.config.clock.clone()),
            self.config.schedule.clone(),
        )
        .with_limits(crate::schedule::AdmitLimits {
            rate: ctx.rate,
            default_deadline_ms: ctx.default_deadline_ms,
        }))
    }

    pub fn retrigger(&self, run_id: &str) -> Result<Admission> {
        self.staged_retrigger(run_id)
    }

    // ---- Reading -----------------------------------------------------------

    pub fn run(&self, run_id: &str) -> Result<Run> {
        self.staged_run(run_id)
    }

    pub fn calls(&self, run_id: &str) -> Result<Vec<CallRow>> {
        self.staged_calls(run_id)
    }

    /// Why a call was last recorded unknown, if it ever was.
    pub fn unknown_reason(&self, run_id: &str, position: u64) -> Result<Option<UnknownReason>> {
        if let Some(s) = self.staged_snapshot(run_id) {
            return Ok(s
                .calls
                .get(&position)
                .and_then(|c| c.unknown.as_deref())
                .and_then(crate::run_records::parse_unknown_reason));
        }
        self.store().read(|c| {
            let call = crate::run_store_sql::call(c, run_id, position)?;
            Ok(call.and_then(|c| {
                c.detail["unknown"]
                    .as_str()
                    .and_then(crate::run_records::parse_unknown_reason)
            }))
        })
    }

    pub fn activation_count(&self, run_id: &str) -> Result<u64> {
        if let Some(s) = self.staged_snapshot(run_id) {
            return Ok(s.activation_count);
        }
        self.store().read(|c| {
            crate::run_store_sql::history(c, run_id)?
                .map(|h| h.activation_count)
                .ok_or_else(|| CoreError::NoSuchRun(run_id.into()))
        })
    }

    // ---- Ownership ---------------------------------------------------------

    /// Moves every `running` run back to `pending`. Called once when the
    /// process starts: the store's lease proves their owners are gone.
    pub fn recover(&self) -> Result<Vec<String>> {
        self.store().require_unheld()?;
        self.staged_recover()
    }

    /// Takes a running run from the activation holding `generation`.
    pub fn take_over(&self, run_id: &str, generation: u64) -> Result<Lease> {
        self.staged_take_over(run_id, generation)
    }

    pub fn cancel(&self, run_id: &str, actor: &str) -> Result<()> {
        self.staged_cancel(run_id, actor)
    }

    // ---- Waiting -----------------------------------------------------------

    /// Waits until the run's state satisfies `done`, or `timeout` passes.
    pub fn wait_for(
        &self,
        run_id: &str,
        timeout: Duration,
        done: impl Fn(RunState) -> bool,
    ) -> Result<RunState> {
        let deadline = Instant::now() + timeout;
        loop {
            let seen = self.shared.signal.current();
            let state = { self.run(run_id)?.state };
            let now = Instant::now();
            if done(state) {
                return Ok(state);
            }
            if now >= deadline {
                return Err(CoreError::Timeout {
                    run_id: run_id.to_owned(),
                    state,
                });
            }
            self.shared
                .signal
                .wait(seen, (deadline - now).min(Duration::from_millis(50)));
        }
    }

    /// Joins every dispatch and wake thread this runtime started.
    pub fn quiesce(&self) {
        loop {
            let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *lock(&self.shared.threads));
            if handles.is_empty() {
                return;
            }
            for h in handles {
                let _ = h.join();
            }
        }
    }

    /// Includes finished threads while their handles remain in the runtime's thread list.
    #[cfg(test)]
    pub(crate) fn thread_handle_count(&self) -> usize {
        lock(&self.shared.threads).len()
    }

    pub(crate) fn spawn(&self, f: impl FnOnce() + Send + 'static) {
        let handle = thread::spawn(f);
        let mut threads = lock(&self.shared.threads);
        threads.retain(|h| !h.is_finished());
        threads.push(handle);
    }

    fn reap_threads(&self) {
        lock(&self.shared.threads).retain(|h| !h.is_finished());
    }

    /// Deliver only committed refusal intents. A flush lock prevents two
    /// activations acknowledging the same intent concurrently. A crash may
    /// redeliver an intent, as the host's acknowledgement API allows.
    pub(crate) fn flush_refusals(&self) -> Result<()> {
        use crate::restore_at_rest::undo::denial::is_run_denied;

        if self.is_stopping() {
            return Ok(());
        }
        let _flush = lock(&self.shared.refusal_flush);
        let rows = self.store().read(|c| {
            let mut stmt = c.prepare(
                "SELECT seq,body FROM outbox WHERE kind='refusal_committed' AND delivered_at IS NULL AND bus_published_at IS NULL ORDER BY seq LIMIT 128",
            )?;
            Ok(stmt
                .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (seq, body) in rows {
            let decoded = serde_json::from_str::<crate::refusal_receipt::SavedRefusal>(&body)
                .map_err(|e| CoreError::Corrupt(e.to_string()))
                .and_then(|saved| Ok((saved.request()?, saved.refusal()?)));
            match decoded {
                Ok((request, refusal)) => {
                    // The outcome is already recorded. Drop only the queued
                    // acknowledgement when the run's installation is denied.
                    if !self
                        .store()
                        .read(|c| Ok(is_run_denied(c, &request.run_id)?))?
                    {
                        self.shared.host.refusal_committed(&request, &refusal);
                    }
                }
                // It can never be delivered, and the refusal itself is already
                // recorded with its run. Every activation and every start
                // flushes this queue, so failing here would stop all flows.
                Err(error) => {
                    tracing::warn!(seq, %error, "dropping an unreadable refusal acknowledgement");
                }
            }
            self.write_execution(|tx| {
                tx.execute(
                    "DELETE FROM outbox WHERE seq=?1 AND kind='refusal_committed'",
                    [seq],
                )?;
                Ok(())
            })?;
        }
        Ok(())
    }

    // ---- Outcomes ----------------------------------------------------------

    /// Accepts a long-running call's completion. The same entry point the
    /// host's completion sink uses; callers that learn of completions
    /// another way (a subscription replayed after a restart) use it
    /// directly.
    pub fn complete(&self, completion: &Completion) -> Result<CompletionAck> {
        let hosts = self.shared.staged_hosts.as_ref().expect("recovered hosts");
        let capped = self
            .cap_result(&completion.outcome)
            .map(|outcome| Completion {
                outcome,
                ..completion.clone()
            });
        let ack = hosts
            .complete(capped.as_ref().unwrap_or(completion))
            .map_err(|e| CoreError::Unavailable(e.to_string()))?;
        self.shared.signal.bump();
        Ok(ack)
    }

    /// Records a host's report that an accepted call's outcome cannot be
    /// established. The same entry point the host's completion sink uses.
    /// `None` means the run's activation is still running and the report
    /// was not recorded: the host must make it again later.
    pub fn unknown(&self, u: &UnknownOutcome) -> Result<Option<CompletionAck>> {
        let hosts = self.shared.staged_hosts.as_ref().expect("recovered hosts");
        let ack = hosts
            .unknown(u)
            .map_err(|e| CoreError::Unavailable(e.to_string()))?;
        self.shared.signal.bump();
        Ok(Some(ack))
    }

    /// A result over the byte cap, replaced before anything parses it by a
    /// rejection that names its size. The replacement depends only on the
    /// size, so a redelivery of the same oversized result is recognised as
    /// a duplicate.
    pub(crate) fn cap_result(&self, outcome: &HostOutcome) -> Option<HostOutcome> {
        let cap = self.config.limits.max_result_bytes;
        let bytes = outcome.value.len();
        (bytes > cap).then(|| {
            let mut rejected = crate::kv::rejection(
                "result_too_large",
                &format!("the host's result of {bytes} bytes exceeds the cap of {cap}"),
            );
            rejected.usage = outcome.usage;
            rejected
        })
    }

    /// Starts an activation for a run made runnable, if configured to.
    pub(crate) fn wake(&self, run_id: &str) {
        if !self.shared.ready.load(Ordering::Acquire)
            || self.is_stopping()
            || !self.config.auto_resume
            || self.shared.source.is_none()
        {
            return;
        }
        let rt = self.clone();
        let run_id = run_id.to_owned();
        self.spawn(move || {
            // An activation that ends requeued wakes the run again itself.
            let _ = rt.resume(&run_id);
        });
    }

    /// Drives a run until it rests: terminal, `needs_reconcile`, or
    /// `suspended` (nothing more happens until a completion arrives), or
    /// until `timeout` passes.
    pub fn run_to_rest(&self, run_id: &str, timeout: Duration) -> Result<Run> {
        let deadline = Instant::now() + timeout;
        loop {
            let seen = self.shared.signal.current();
            let run = self.run(run_id)?;
            let now = Instant::now();
            let resting = run.state.is_terminal()
                || matches!(run.state, RunState::NeedsReconcile | RunState::Suspended);
            if resting || now >= deadline {
                return Ok(run);
            }
            match run.state {
                RunState::Pending => {
                    if let ActivationEnd::Waiting { .. } | ActivationEnd::Deferred { .. } =
                        self.resume(run_id)?
                    {
                        // An earlier run of the flow holds the slot (the
                        // signal is bumped when that run ends), or core gave
                        // the install gate no answer and the run waits to
                        // ask again.
                        self.shared
                            .signal
                            .wait(seen, (deadline - now).min(Duration::from_millis(50)));
                    }
                }
                _ => self
                    .shared
                    .signal
                    .wait(seen, (deadline - now).min(Duration::from_millis(50))),
            }
        }
    }

    // ---- Dispatch ----------------------------------------------------------

    pub(crate) fn mark_event_scope_warning(&self, run_id: &str) -> bool {
        lock(&self.shared.event_scope_warnings).insert_once(run_id)
    }

    pub(crate) fn clear_event_scope_warning(&self, run_id: &str) {
        lock(&self.shared.event_scope_warnings).remove(run_id);
    }

    pub(crate) fn warn_missing_flow_scope(
        &self,
        flow: &str,
        run: &str,
        route: &str,
        provider: &str,
        action: &str,
        event_name: Option<&str>,
    ) {
        self.request_flow_scope_pass();
        if lock(&self.shared.warned_missing_flow_scopes).insert(flow.to_owned()) {
            tracing::warn!(
                flow_id = %flow,
                run_id = %run,
                route = %route,
                provider = %provider,
                action,
                event_name,
                reason = basal_host::flow_refusal::RefusalReason::NoFlowScope.as_str(),
                "flow call was refused because its scope is not registered"
            );
        }
    }

    /// The request for a journaled call.
    #[cfg(test)]
    pub(crate) fn request(run: &Run, row: &CallRow, attempt: u32) -> CallRequest {
        CallRequest {
            flow_version: run.flow_version,
            flow_id: run.flow_id.clone(),
            run_id: run.run_id.clone(),
            position: row.position,
            kind: row.kind.clone(),
            args: row.dispatch_args(),
            idempotency_key: row.idempotency_key.clone(),
            attempt,
        }
    }

    pub(crate) fn class_of(
        &self,
        kind: &CallKind,
        args: Option<&serde_json::Value>,
    ) -> StoredClass {
        if kind.is_synchronous() {
            return StoredClass::Sync;
        }
        if crate::kv::is_kv(kind)
            || (!self.config.capture_instance_end
                && matches!(
                    kind,
                    basal_proto::CallKind::Primitive(basal_proto::Primitive::InstanceEnd)
                ))
        {
            return StoredClass::Local;
        }
        // A built-in's class is basal's own rule, not the host's, and for
        // `net.fetch` it depends on the method in the arguments. Arguments
        // over the cap are refused before dispatch, so they are not parsed.
        let class = args.and_then(|parsed| basal_host::builtins::class(kind, parsed));
        class
            .unwrap_or_else(|| self.shared.host.classify(kind))
            .into()
    }

    // ---- Operations --------------------------------------------------------

    /// Stops admitting runs. Returns the runs not yet finished, by state, so
    /// the caller can wait for suspended ones before an engine upgrade.
    pub fn drain(&self) -> Result<BTreeMap<String, Vec<String>>> {
        self.write_execution(|tx| admission::set_draining(tx, true))?;
        let health = self.health()?;
        Ok(health.unfinished)
    }

    pub fn undrain(&self) -> Result<()> {
        self.write_execution(|tx| admission::set_draining(tx, false))
    }

    pub fn health(&self) -> Result<crate::ops::Health> {
        self.log_health()
    }

    /// The age of the oldest pending, suspended and `needs_reconcile` run,
    /// on the runtime's clock.
    pub fn run_ages(&self) -> Result<crate::ops::RunAges> {
        let now = self.config.clock.now_ms();

        let reports = self.live_reports(None);
        let runs = self
            .store()
            .read(|c| crate::run_readers::reported_runs(c, reports, None))?;
        let oldest = |state| {
            runs.iter()
                .filter(|r| r.report.state == state)
                .map(|r| now.saturating_sub(r.admitted_at).max(0))
                .max()
        };
        Ok(crate::ops::RunAges {
            oldest_pending_ms: oldest(RunState::Pending),
            oldest_suspended_ms: oldest(RunState::Suspended),
            oldest_needs_reconcile_ms: oldest(RunState::NeedsReconcile),
        })
    }

    /// Every flow's health, on the runtime's clock.
    pub fn flow_health(&self) -> Result<Vec<crate::ops::FlowHealth>> {
        self.health_of(None)
    }

    /// The health of the flows with these ids, in the order of their ids. A
    /// flow that is not stored is left out.
    pub fn flow_health_of(&self, flows: &[String]) -> Result<Vec<crate::ops::FlowHealth>> {
        self.health_of(Some(flows))
    }

    fn health_of(&self, flows: Option<&[String]>) -> Result<Vec<crate::ops::FlowHealth>> {
        let now = self.config.clock.now_ms();
        let reports = self.live_reports(flows);
        let flows = flows.map(|flows| serde_json::json!(flows).to_string());
        let flows = flows.as_deref();
        self.store().read(|c| {
            let runs = crate::run_readers::reported_runs(c, reports, flows)?;
            crate::ops::flow_health(c, now, flows, runs)
        })
    }

    /// The failures of every flow that can run or that the runtime stopped, for
    /// a caller that needs nothing else of their health.
    pub fn flow_failures(&self) -> Result<Vec<crate::ops::FlowFailures>> {
        self.store().read(crate::ops::flow_failures)
    }

    /// Pending runs no earlier run of their flow holds back, as (run,
    /// flow), in admission order: what can start now.
    pub fn startable(&self) -> Result<Vec<(String, String)>> {
        self.resume_run_removals()?;
        self.flush_refusals()?;
        self.staged_startable()
    }

    pub fn catalog(&self) -> &dyn Catalog {
        self.shared.catalog.as_ref()
    }

    // ---- Slots and deadlines ----------------------------------------------

    /// Fails runs past their deadline, ends runs whose interrupted change nobody
    /// decided about, then services durable provider
    /// acknowledgements and retention on the runtime's own cadence.
    pub fn enforce_deadlines(&self) -> Result<Vec<String>> {
        self.enforce_deadlines_after(|| Ok(()))
    }

    /// [`Self::enforce_deadlines`], calling `due_runs` before each transaction
    /// that deletes old programs. A computer that wakes up may have a day's
    /// programs to delete, and the runs that are due then go first.
    pub fn enforce_deadlines_after(
        &self,
        due_runs: impl FnMut() -> Result<()>,
    ) -> Result<Vec<String>> {
        if let Some(error) = lock(&self.shared.close_failure).take() {
            return Err(error);
        }
        self.resume_run_removals()?;
        self.flush_refusals()?;
        let now = self.config.clock.now_ms();
        let retention_due = self.retention_timer_due(now);
        let mut expired = Vec::new();
        let timers = self.live_run_timers()?;
        for (id, flow, timer) in &timers {
            // A run that is closing already may be waiting for a call to
            // return. Every other flow depends on this loop, so it never waits.
            if timer.closing {
                continue;
            }
            if timer.deadline_at.is_some_and(|at| at <= now)
                && (!timer.close_failed || retention_due)
            {
                let closed = self.event_body_deadline_failure(id).and_then(|failure| {
                    let (kind, detail) = failure.unwrap_or_else(|| {
                        (
                            "deadline".into(),
                            "the run passed its wall-clock deadline".into(),
                        )
                    });
                    self.staged_finish_deadline(id, &kind, &detail)
                });
                match closed {
                    Ok(true) => {
                        expired.push(id.clone());
                        self.wake_flow(flow);
                    }
                    Ok(false) => {}
                    Err(error) if error.is_storage() => return Err(error),
                    // Another closer took the run between the check and now.
                    Err(CoreError::Unavailable(_)) if self.close_in_progress(id) => {}
                    Err(error) => self.record_deadline_close_failure(id, now, &error)?,
                }
            }
        }
        self.end_undecided_runs(&timers, now, retention_due)?;
        self.flush_refusals()?;
        self.retention_due(now, due_runs)?;
        self.reap_threads();
        Ok(expired)
    }

    pub(crate) fn close_in_progress(&self, id: &str) -> bool {
        self.shared
            .staged_hosts
            .as_ref()
            .and_then(|hosts| hosts.registry().get(id))
            .is_some_and(|run| run.close_in_progress())
    }

    /// Keeps the outcome of a close that failed after its caller went on.
    pub(crate) fn note_close_failure(&self, id: &str, error: CoreError) {
        let failure = match error {
            // Another closer has the run and reports its own result.
            CoreError::OwnerLost { .. } | CoreError::Unavailable(_) => None,
            _ if error.is_storage() => Some(error),
            error => self
                .record_deadline_close_failure(id, self.config.clock.now_ms(), &error)
                .err(),
        };
        if let Some(error) = failure {
            *lock(&self.shared.close_failure) = Some(error);
        }
        self.shared.signal.bump();
    }

    fn record_deadline_close_failure(&self, id: &str, now: i64, error: &CoreError) -> Result<()> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let Some(actor) = hosts.registry().get(id) else {
            // A concurrent closer already retired this actor.
            return Ok(());
        };
        if actor.deadline_close_failed() {
            return Ok(());
        }
        let inserted = self.store().write(|tx| {
            Ok(tx.execute(
                "INSERT INTO audit (at,actor,action,run_id,detail)
                 SELECT ?1,'runtime','run.deadline_close_failed',?2,?3 WHERE NOT EXISTS (
                     SELECT 1 FROM audit WHERE action='run.deadline_close_failed' AND run_id=?2)",
                rusqlite::params![
                    now,
                    id,
                    serde_json::json!({"error":error.to_string()}).to_string()
                ],
            )? != 0)
        })?;
        actor.mark_deadline_close_failed();
        if inserted {
            tracing::warn!(run_id = id, flow_id = actor.flow(), %error, "deadline close failed; retrying on retention cadence");
        }
        Ok(())
    }

    /// Wakes the next startable run while respecting the flow slot.
    pub(crate) fn wake_flow(&self, flow_id: &str) {
        if !self.shared.ready.load(Ordering::Acquire)
            || !self.config.auto_resume
            || self.shared.source.is_none()
        {
            return;
        }
        if let Ok(runs) = self.staged_startable()
            && let Some((id, _)) = runs.into_iter().find(|(_, flow)| flow == flow_id)
        {
            self.wake(&id);
        }
    }
}

#[cfg(test)]
#[path = "grant_loss_tests.rs"]
mod grant_loss_tests;
