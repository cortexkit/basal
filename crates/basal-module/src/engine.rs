//! The loops: tick the scheduler, enforce run deadlines, and drive runnable
//! runs on pool workers.
//!
//! All decisions about time read the runtime's clock, which a test sets; the
//! production loops wait for a timer or a coalesced work signal. Each
//! pass of the flow loop:
//! 1. ticks the scheduler, which plans due fires and admits them as runs;
//! 2. fails runs past their wall-clock deadline;
//! 3. lets the pool retire idle workers and top up its spares;
//! 4. starts an activation, each on its own thread, for every run that can
//!    start now (at most one per flow, since a flow's runs hold its slot one
//!    at a time), up to the configured number of activations at once.
//!
//! Work that waits for another module's answer has a loop and a thread of its
//! own, because such an answer can take as long as a call may take. It checks
//! lost permissions, asks the vault about fleet keys and revocations, withdraws
//! queued approval cards and raises unfiled operator decisions.
//!
//! A run resumed by a completion, or requeued after its worker was killed,
//! is simply pending again and is picked up by the next pass.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use basal_core::schedule::Scheduler;
use basal_core::{ActivationEnd, CoreError, RevokeCause, Runtime};
use basal_host::identity_watch::{self, Next as IdentityNext};
use basal_host::transport::Transport;
use basal_host::{Consent, ConsentError, DecisionPath};

#[allow(
    dead_code,
    reason = "the residence reader is not switched on in production"
)]
mod residence_reader;
mod restored_homes;

fn final_withdrawal_refusal(code: &str) -> bool {
    // Approvals returns not_owner when no record exists under this owner, including
    // after retention deletes a settled card. Startup backfills recent ended cards,
    // so retrying that refusal cannot restore the record. An existing settled card
    // instead returns a successful withdrawal with withdrawn=false.
    matches!(
        code,
        "elicitation_not_owner" | "elicitation_not_found" | "not_found"
    )
}

struct RetryBackoff {
    next: Duration,
    max: Duration,
}

impl Default for RetryBackoff {
    fn default() -> Self {
        Self {
            next: Duration::from_secs(30),
            max: Duration::from_secs(15 * 60),
        }
    }
}

impl RetryBackoff {
    fn on_failure(&mut self) -> Duration {
        let wait = self.next;
        self.next = (wait * 2).min(self.max);
        wait
    }

    /// The wait after a connection ended. One that held longer than this wait
    /// worked, so the waits start anew instead of growing with every
    /// disconnect in the life of the process.
    fn on_disconnect(&mut self, held: Duration) -> Duration {
        if held >= self.next {
            *self = Self {
                max: self.max,
                ..Self::default()
            };
        }
        self.on_failure()
    }
}

/// When something a consent provider did not take may be sent again.
struct CardRetry {
    due: Instant,
    backoff: RetryBackoff,
}

impl CardRetry {
    fn waiting(&self) -> bool {
        self.due > Instant::now()
    }
    fn failed(&mut self) {
        self.due = Instant::now() + self.backoff.on_failure();
    }
}

impl Default for CardRetry {
    fn default() -> Self {
        Self {
            due: Instant::now(),
            // An operator waits for these, so they are tried more often than
            // the other retries here.
            backoff: RetryBackoff {
                next: Duration::from_secs(1),
                max: Duration::from_secs(60),
            },
        }
    }
}

/// What failed in earlier rounds of [`Engine::raise_decisions`]. One call to a
/// provider that hangs can take half a minute, so a provider that did not
/// answer is left alone until its retry is due, whatever waits for it.
#[derive(Default)]
struct CardRetries {
    providers: BTreeMap<DecisionPath, CardRetry>,
    /// No provider could be chosen for a new card.
    choosing: Option<CardRetry>,
    /// Cards their provider refused and cards that cannot be read, each with the
    /// revision this happened to.
    refused: BTreeMap<i64, (u64, CardRetry)>,
}

impl CardRetries {
    fn provider_waits(&self, path: &DecisionPath) -> bool {
        self.providers.get(path).is_some_and(CardRetry::waiting)
    }
    fn card_waits(&self, seq: i64, revision: u64) -> bool {
        self.refused
            .get(&seq)
            .is_some_and(|(refused, retry)| *refused == revision && retry.waiting())
    }
    fn card_refused(&mut self, seq: i64, revision: u64) {
        let entry = self.refused.entry(seq).or_default();
        if entry.0 != revision {
            *entry = (revision, CardRetry::default());
        }
        entry.1.failed();
    }
    /// Forgets what this round, begun at `began`, did not see fail again. It
    /// tried everything that was due, so the rest succeeded or is gone.
    fn settle(&mut self, began: Instant) {
        self.providers.retain(|_, retry| retry.due > began);
        self.refused.retain(|_, (_, retry)| retry.due > began);
        self.choosing.take_if(|retry| retry.due <= began);
    }
    fn next_due(&self) -> Option<Instant> {
        self.providers
            .values()
            .chain(self.refused.values().map(|(_, retry)| retry))
            .chain(&self.choosing)
            .map(|retry| retry.due)
            .min()
    }
}

struct PendingIdentity {
    due: Instant,
    backoff: RetryBackoff,
}

#[derive(Default)]
struct RetirementSweep {
    pending: BTreeMap<String, PendingIdentity>,
    answered: BTreeSet<String>,
    started: bool,
}

impl RetirementSweep {
    fn start(&mut self, rt: &Runtime) -> basal_core::Result<()> {
        if !self.started {
            self.enqueue(rt.retirement_candidates(None)?);
            self.started = true;
        }
        Ok(())
    }

    fn enqueue(&mut self, candidates: BTreeSet<String>) {
        let now = Instant::now();
        for agent in candidates.difference(&self.answered) {
            self.pending
                .entry(agent.clone())
                .or_insert_with(|| PendingIdentity {
                    due: now,
                    backoff: RetryBackoff::default(),
                });
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.pending.values().map(|retry| retry.due).min()
    }

    fn resolve_due(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> basal_core::Result<()> {
        let now = Instant::now();
        let due: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, retry)| retry.due <= now)
            .map(|(agent, _)| agent.clone())
            .collect();
        for agent in due {
            if *stop.borrow() {
                break;
            }
            match identity_watch::resolve(transport, &agent) {
                Ok(identity) => rt.observe_agent_identity(&agent, identity)?,
                Err(error) if identity_watch::retry_resolution(&error) => {
                    let retry = self.pending.get_mut(&agent).expect("agent was due");
                    retry.due = Instant::now() + retry.backoff.on_failure();
                    continue;
                }
                Err(error) => tracing::warn!(%agent, ?error, "identity confirmation refused"),
            }
            self.pending.remove(&agent);
            self.answered.insert(agent);
        }
        Ok(())
    }
}

use crate::fatal::Fatal;
use crate::metrics::Metrics;
use crate::pool::{Binding, Pool, PoolError};

/// A missed notification must not strand work indefinitely. This is a safety
/// net, not the normal scheduler cadence: idle stores need no frequent writes.
pub const FALLBACK_INTERVAL: Duration = Duration::from_secs(30);

/// A run deferred by the install gate logs at INFO until it has waited this
/// long, then warns once per run: every restart holds the gate for about a
/// second while the flow scopes register, so warning on every retry would
/// page on healthy restarts while saying nothing about how long the wait is.
const INSTALL_GATE_DEFER_WARN_AFTER: Duration = Duration::from_secs(30);
/// How long a withdrawal that failed waits for its next try.
const WITHDRAWAL_RETRY: Duration = Duration::from_secs(60);

/// A deferral streak older than this is dropped: no run waits this long.
const STALE_GATE_DEFER_MS: i64 = 24 * 60 * 60 * 1000;

/// One run's current install-gate deferral streak: when the run was first
/// deferred (on the runtime clock, which tests control) and whether the long
/// wait has been warned about. Only runs in a current streak hold an entry:
/// any other activation ending clears it, and streaks older than a day are
/// dropped, so the map cannot outgrow the runs recently waiting on the gate.
struct GateDefer {
    first_ms: i64,
    warned: bool,
}

#[derive(Default)]
struct Wake {
    state: Mutex<(u64, bool)>,
    cond: Condvar,
}

impl Wake {
    fn notify(&self) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.0 = state.0.wrapping_add(1);
        self.cond.notify_all();
    }

    fn snapshot(&self) -> (u64, bool) {
        *self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn wait(&self, seen: u64, timeout: Duration) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let _ = self
            .cond
            .wait_timeout_while(state, timeout, |s| s.0 == seen && !s.1);
    }
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Activations running at once, across all flows.
    pub max_concurrent_activations: usize,
    /// Maximum silence between passes. Timers and work signals wake earlier.
    pub pass_interval: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_concurrent_activations: 4,
            pass_interval: FALLBACK_INTERVAL,
        }
    }
}

/// What one pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassReport {
    /// Runs the scheduler admitted.
    pub admitted: Vec<String>,
    /// Runs failed for passing their deadline.
    pub expired: Vec<String>,
    /// Runs an activation was started for.
    pub started: Vec<String>,
}

#[derive(Default)]
struct Active {
    runs: HashSet<String>,
    flows: HashSet<String>,
}

struct Inner {
    rt: Runtime,
    pool: Pool,
    consent: Arc<dyn Consent>,
    scheduler: Option<Scheduler>,
    config: EngineConfig,
    metrics: Arc<Metrics>,
    fatal: Fatal,
    active: Mutex<Active>,
    cond: Condvar,
    /// Bumped whenever an activation ran: any ending except finding the run
    /// not pending or its flow's slot held by an earlier run, the two that
    /// leave everything as it was.
    progress: AtomicU64,
    /// Runs currently waiting on the install gate. See [`GateDefer`].
    gate_defers: Mutex<BTreeMap<String, GateDefer>>,
    warned_withdrawals: Mutex<BTreeSet<(DecisionPath, String)>>,
    /// When each withdrawal that was tried may be tried again.
    withdrawal_attempts: Mutex<BTreeMap<(DecisionPath, String), i64>>,
    wake: Arc<Wake>,
    // None prevents new engine threads. Register under this lock so shutdown
    // cannot miss a thread between its spawn and its handle being saved.
    threads: Mutex<Option<Vec<thread::JoinHandle<()>>>>,
    identity_watch: Mutex<Option<Arc<dyn Transport>>>,
    flow_scope_authority: Mutex<Option<Arc<dyn Transport>>>,
    /// Wakes the worker that asks for the approval of flows that came with a
    /// move. It waits for other modules, which this loop must not do.
    moved_flows: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    identity_stop: tokio::sync::watch::Sender<bool>,
    residence_signal: tokio::sync::watch::Sender<bool>,
    #[cfg(test)]
    activation_exit: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    joining: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// Release both reservations even if a host, hook or spawner unwinds. A panic
/// may have left a durable claim behind, so supervision must run recovery.
struct ActivationSlot<'a> {
    engine: &'a Engine,
    run_id: &'a str,
    flow_id: &'a str,
    notify: bool,
}

impl Drop for ActivationSlot<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.engine
                .inner
                .fatal
                .raise(format!("activation of {} panicked", self.run_id));
        }
        let mut active = self.engine.active();
        active.runs.remove(self.run_id);
        active.flows.remove(self.flow_id);
        self.engine.inner.cond.notify_all();
        if self.notify {
            self.engine.inner.wake.notify();
        }
    }
}

/// The engine. Cloning shares it.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<Inner>,
}

/// A loop observer. The engine owns the actual thread handle so module
/// shutdown can join it even when its caller discards this observer.
pub struct EngineLoop {
    done: std::sync::mpsc::Receiver<thread::Result<()>>,
}

#[cfg(test)]
struct ActivationExit<'a>(&'a Engine);

#[cfg(test)]
impl Drop for ActivationExit<'_> {
    fn drop(&mut self) {
        if let Some(exit) = self
            .0
            .inner
            .activation_exit
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            exit();
        }
    }
}

impl EngineLoop {
    pub fn join(self) -> thread::Result<()> {
        self.done.recv().expect("engine loop completion was lost")
    }
}

impl Engine {
    pub fn new(
        rt: Runtime,
        pool: Pool,
        consent: Arc<dyn Consent>,
        config: EngineConfig,
        metrics: Arc<Metrics>,
        fatal: Fatal,
    ) -> Result<Self, CoreError> {
        let scheduler = rt.scheduler()?;
        Ok(Self::with_scheduler(
            rt,
            pool,
            consent,
            config,
            metrics,
            fatal,
            Some(scheduler),
        ))
    }

    /// With no scheduler the engine is dormant: it does not subscribe to work
    /// or run either loop. A held module still shares its readers and shutdown.
    pub(crate) fn with_scheduler(
        rt: Runtime,
        pool: Pool,
        consent: Arc<dyn Consent>,
        config: EngineConfig,
        metrics: Arc<Metrics>,
        fatal: Fatal,
        scheduler: Option<Scheduler>,
    ) -> Self {
        let wake = Arc::new(Wake::default());
        if scheduler.is_some() {
            let weak = Arc::downgrade(&wake);
            let notify: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                if let Some(wake) = weak.upgrade() {
                    wake.notify();
                }
            });
            rt.on_work(notify.clone());
            pool.on_change(notify);
        }
        Self {
            inner: Arc::new(Inner {
                rt,
                pool,
                consent,
                scheduler,
                config,
                metrics,
                fatal,
                active: Mutex::new(Active::default()),
                cond: Condvar::new(),
                progress: AtomicU64::new(0),
                gate_defers: Mutex::new(BTreeMap::new()),
                warned_withdrawals: Mutex::default(),
                withdrawal_attempts: Mutex::default(),
                wake,
                threads: Mutex::new(Some(Vec::new())),
                identity_watch: Mutex::new(None),
                flow_scope_authority: Mutex::new(None),
                moved_flows: Mutex::new(None),
                identity_stop: tokio::sync::watch::channel(false).0,
                residence_signal: tokio::sync::watch::channel(false).0,
                #[cfg(test)]
                activation_exit: Mutex::new(None),
                #[cfg(test)]
                joining: Mutex::new(None),
            }),
        }
    }

    fn active(&self) -> MutexGuard<'_, Active> {
        self.inner.active.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Activations in progress.
    pub fn active_count(&self) -> usize {
        self.active().runs.len()
    }

    /// One pass of all the engine's work on the caller's thread, for tests and
    /// the harness. Production does the two parts on threads of their own (see
    /// [`Self::spawn_loop`]). A storage error raises the fatal latch and is
    /// returned.
    pub fn pass(&self) -> Result<PassReport, String> {
        self.check_alive()?;
        if self.inner.scheduler.is_none() {
            return Ok(PassReport::default());
        }
        self.ask_modules()?;
        let mut report = self.advance_flows()?;
        self.raise_decisions(&mut CardRetries::default())
            .map_err(|e| self.fail(e))?;
        report
            .started
            .extend(self.start_runs().map_err(|e| self.fail(e))?);
        Ok(report)
    }

    /// One pass of the flow loop. Every flow depends on it, so nothing here
    /// waits for another module or for a run's call.
    fn flow_pass(&self) -> Result<PassReport, String> {
        self.check_alive()?;
        let mut report = self.advance_flows()?;
        report
            .started
            .extend(self.start_runs().map_err(|e| self.fail(e))?);
        Ok(report)
    }

    /// One pass of the loop that waits for other modules. Nothing in the flow
    /// loop needs its results: whatever it changes signals the engine.
    fn contact_pass(&self, retries: &mut CardRetries) -> Result<(), String> {
        self.check_alive()?;
        self.raise_decisions(retries).map_err(|e| self.fail(e))?;
        self.ask_modules()
    }

    fn check_alive(&self) -> Result<(), String> {
        self.inner.fatal.get().map_or(Ok(()), Err)
    }

    fn fail(&self, e: CoreError) -> String {
        let why = e.to_string();
        // These calls take no input but the store's own contents, so an
        // error means the store failed or holds something this build
        // cannot read. Serving on cannot fix either; a restart runs
        // recovery.
        if !(matches!(e, CoreError::Unavailable(_)) && self.stopping()) {
            self.inner.fatal.raise_core(&e, why.clone());
        }
        why
    }

    fn stopping(&self) -> bool {
        self.inner.wake.snapshot().1
    }

    fn ask_modules(&self) -> Result<(), String> {
        let rt = &self.inner.rt;
        rt.poll_lost_grants()
            .and_then(|_| rt.poll_flow_install_keys())
            .and_then(|()| rt.drain_secret_revocations())
            .map_err(|e| self.fail(e))
    }

    fn advance_flows(&self) -> Result<PassReport, String> {
        let inner = &self.inner;
        let Some(scheduler) = &inner.scheduler else {
            return Ok(PassReport::default());
        };
        let fatal = |e: CoreError| self.fail(e);
        // Moved flows waiting for local approval.
        let moved = inner.rt.check_due_moved_flows().map_err(fatal)?;
        if !moved.waiting.is_empty()
            && let Some(wake) = &*basal_proto::util::lock(&inner.moved_flows)
        {
            // A full channel holds a wake that the worker hasn't taken yet.
            let _ = wake.try_send(());
        }
        inner.rt.drain_event_backlog().map_err(fatal)?;
        let tick = scheduler.tick().map_err(fatal)?;
        let mut admitted: Vec<String> = tick.new_runs().into_iter().map(str::to_owned).collect();
        let mut started = Vec::new();
        // Deleting old programs may take many commits, so whatever is due
        // starts before each of them.
        let expired = inner
            .rt
            .enforce_deadlines_after(|| {
                let tick = scheduler.tick()?;
                admitted.extend(tick.new_runs().into_iter().map(str::to_owned));
                started.extend(self.start_runs()?);
                Ok(())
            })
            .map_err(fatal)?;
        inner.pool.maintain();
        Ok(PassReport {
            admitted,
            expired,
            started,
        })
    }

    fn start_runs(&self) -> Result<Vec<String>, CoreError> {
        let inner = &self.inner;
        let mut started = Vec::new();
        let mut threads = inner.threads.lock().unwrap_or_else(|p| p.into_inner());
        let Some(threads) = threads.as_mut() else {
            return Ok(started);
        };
        for index in (0..threads.len()).rev() {
            if threads[index].is_finished() {
                threads
                    .swap_remove(index)
                    .join()
                    .expect("engine thread failed outside its panic boundary");
            }
        }
        for (run_id, flow_id) in inner.rt.startable()? {
            {
                let mut active = self.active();
                if active.runs.len() >= inner.config.max_concurrent_activations {
                    break;
                }
                if active.flows.contains(&flow_id) || active.runs.contains(&run_id) {
                    continue;
                }
                active.runs.insert(run_id.clone());
                active.flows.insert(flow_id.clone());
            }
            started.push(run_id.clone());
            threads.push(
                self.spawn_task(move |engine| {
                    // The slot is released inside activate, before the captured
                    // engine is dropped. Empty run/flow slots are not thread exit.
                    #[cfg(test)]
                    let _exit = ActivationExit(engine);
                    engine.activate(run_id, flow_id);
                })
                .0,
            );
        }
        inner.cond.notify_all();
        Ok(started)
    }

    /// Withdraws queued cards and raises decision revisions not yet accepted.
    /// Both are recorded before the call, so a crash or an unreachable consent
    /// provider only delays the work until a later round on the recorded path.
    fn raise_decisions(&self, retries: &mut CardRetries) -> Result<(), CoreError> {
        let inner = &self.inner;
        let began = Instant::now();
        for (path, id) in inner.rt.decision_withdrawals_on()? {
            if self.stopping() {
                return Ok(());
            }
            if retries.provider_waits(&path) {
                continue;
            }
            let key = (path.clone(), id.clone());
            let now = inner.rt.config().clock.now_ms();
            {
                let mut attempts = inner
                    .withdrawal_attempts
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if attempts
                    .get(&key)
                    .is_some_and(|next| !basal_core::clock::timer_due(*next, now, WITHDRAWAL_RETRY))
                {
                    continue;
                }
                let next = now.saturating_add(WITHDRAWAL_RETRY.as_millis() as i64);
                attempts.insert(key.clone(), next);
            }
            match inner.consent.withdraw_decision_on(&path, &id) {
                Ok(()) => {
                    inner.rt.decision_withdrawn_on(&path, &id)?;
                    inner
                        .withdrawal_attempts
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&key);
                    inner
                        .warned_withdrawals
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&(path, id));
                }
                Err(ConsentError::WithdrawalRefused { code, .. })
                    if final_withdrawal_refusal(&code) =>
                {
                    inner.rt.decision_withdrawn_on(&path, &id)?;
                    inner
                        .withdrawal_attempts
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&key);
                    inner
                        .warned_withdrawals
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&key);
                    tracing::info!(target: "consent", elicitation_id=%id, code=%code, "dropping withdrawal for a final refusal");
                }
                Err(e) => {
                    if matches!(e, ConsentError::Unavailable(_)) {
                        retries.providers.entry(path.clone()).or_default().failed();
                    }
                    let first_failure = inner
                        .warned_withdrawals
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert((path, id.clone()));
                    if first_failure {
                        tracing::warn!(target:"consent", elicitation_id=%id, "withdrawing an approval card: {e}");
                    }
                }
            }
        }
        let records = inner.rt.decisions_due()?;
        // Catalog acquisition can make a daemon request, so keep it outside the
        // store transaction that produced the due records and share one snapshot.
        let catalog = if records.is_empty() {
            None
        } else {
            inner.rt.catalog().request_snapshot()
        };
        for mut record in records {
            if self.stopping() {
                return Ok(());
            }
            if retries.card_waits(record.seq, record.revision) {
                continue;
            }
            let path = match &record.consent_path {
                Some(path) => path.clone(),
                None if retries.choosing.as_ref().is_some_and(CardRetry::waiting) => continue,
                None => match inner.consent.decision_path() {
                    Ok(path) => {
                        let basal_host::DecisionPath::Consent(provider) = &path;
                        let require_presence = inner.consent.supports_card_presence(provider);
                        let (path, saved) =
                            inner
                                .rt
                                .select_decision_path(record.seq, &path, require_presence)?;
                        record.require_presence = saved;
                        path
                    }
                    Err(e) => {
                        retries.choosing.get_or_insert_default().failed();
                        tracing::warn!(target: "consent", key = %record.dedup_key, "selecting a decision provider: {e}");
                        continue;
                    }
                },
            };
            if retries.provider_waits(&path) {
                continue;
            }
            // The path is stored before the first send. So this card may already
            // be with its provider, and an answer there has to be read first. The
            // engine is woken when that is done.
            if record.consent_path.is_some() && !inner.consent.answers_read(&path) {
                continue;
            }
            let zone = basal_core::schedule::spec::system_zone();
            let name = inner.rt.shown_flow_name(&record.flow_id, &zone)?;
            let agent = inner.rt.decision_agent_name(&record);
            let once = inner.rt.decides_about_one_time_run(&record)?;
            let card = match record.to_card_for(&name, agent.as_deref(), once, &zone, |module| {
                catalog
                    .as_ref()
                    .and_then(|catalog| catalog.module_display_name(module))
            }) {
                Ok(card) => card,
                // One stored card that cannot be read must not keep the other
                // cards, or the engine, from going on. It waits like a refused
                // one, or every round would log it again.
                Err(error @ CoreError::Corrupt(_)) => {
                    retries.card_refused(record.seq, record.revision);
                    tracing::warn!(target: "consent", key = %record.dedup_key, "skipping an unreadable decision card: {error}");
                    continue;
                }
                Err(error) => return Err(error),
            };
            match inner.consent.raise_decision_on(&path, &card) {
                Ok(elicitation_id) => {
                    inner
                        .rt
                        .decision_raised(record.seq, record.revision, &elicitation_id)?;
                }
                Err(e) => {
                    if matches!(e, ConsentError::Unavailable(_)) {
                        retries.providers.entry(path).or_default().failed();
                    } else {
                        retries.card_refused(record.seq, record.revision);
                    }
                    tracing::warn!(target: "consent", key = %record.dedup_key, "raising a decision card: {e}");
                }
            }
        }
        retries.settle(began);
        Ok(())
    }

    /// One activation of `run_id`, on its own thread.
    fn activate(&self, run_id: String, flow_id: String) {
        let mut slot = ActivationSlot {
            engine: self,
            run_id: &run_id,
            flow_id: &flow_id,
            notify: true,
        };
        let inner = &self.inner;
        let replayed = match journal_rows(&inner.rt, &run_id) {
            Ok(n) => n,
            Err(e) => {
                inner
                    .fatal
                    .raise_core(&e, format!("reading replay size for {run_id}: {e}"));
                return;
            }
        };
        let started = Instant::now();
        let changed = match self.drive_on_pool(&run_id, &flow_id) {
            None => {
                // No worker was available. A failed spawn has already signalled
                // its retry time, and a pool that is backing off has no new
                // capacity, so waking the loop now would only spin.
                slot.notify = false;
                false
            }
            Some(Err(e)) => {
                // `Runtime::activate` returns an error only when claiming
                // the run failed in the store; everything after the claim
                // is reported as an ending.
                inner
                    .fatal
                    .raise_core(&e, format!("activating {run_id}: {e}"));
                false
            }
            Some(Ok(end)) => {
                let micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                if !matches!(
                    end,
                    ActivationEnd::Waiting { .. }
                        | ActivationEnd::NotRunnable { .. }
                        | ActivationEnd::Deferred { .. }
                        | ActivationEnd::Revoked { .. }
                ) {
                    inner.metrics.activation(replayed, micros);
                }
                self.after(&run_id, end)
            }
        };
        if changed {
            inner.progress.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Drives the run on a worker bound to its flow. The worker is acquired
    /// first and the run claimed after, so the run's wall-clock deadline,
    /// fixed at its first claim, never counts the time a spawn and its
    /// handshake took (a launch can stall for over a minute on macOS).
    /// `None` when no worker could be had; the run stays pending.
    fn drive_on_pool(
        &self,
        run_id: &str,
        flow_id: &str,
    ) -> Option<Result<ActivationEnd, CoreError>> {
        let mut lease = match self.inner.pool.acquire(Binding::Flow(flow_id.to_owned())) {
            Ok(lease) => lease,
            Err(PoolError::Backoff { .. }) => return None,
            Err(e) => {
                tracing::warn!(target: "engine", run = %run_id, "no worker for the run: {e}");
                return None;
            }
        };
        lease.serve_run(run_id);
        Some(self.inner.rt.activate(run_id, &mut lease))
    }

    /// An activation ended on a store failure. During shutdown that is the
    /// planned stop, and the run resumes at the next start, so it is logged
    /// as such rather than raised as a fault.
    fn store_ended(&self, run_id: &str, detail: &str, error: Option<&CoreError>) {
        if self.inner.wake.snapshot().1 {
            tracing::info!(
                target: "engine",
                run = %run_id,
                "activation stopped for shutdown; the run resumes at the next start: {detail}"
            );
        } else if let Some(error) = error {
            self.inner
                .fatal
                .raise_core(error, format!("activation of {run_id}: {detail}"));
        } else {
            self.inner
                .fatal
                .raise(format!("activation of {run_id}: {detail}"));
        }
    }

    /// Handles an activation's end; returns whether anything changed.
    fn after(&self, run_id: &str, end: ActivationEnd) -> bool {
        if !matches!(end, ActivationEnd::Deferred { .. }) {
            self.inner
                .gate_defers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(run_id);
        }
        match end {
            // The driver turns every error inside an activation, other than
            // a lost ownership, into this ending. Each one left the run
            // `running` with no activation driving it, and only recovery at
            // the next start puts it back in line.
            ActivationEnd::Failed { kind, detail } if kind == "store" => {
                self.store_ended(run_id, &detail, None);
                false
            }
            ActivationEnd::StoreDamaged(error) => {
                self.store_ended(run_id, &error.to_string(), Some(&error));
                false
            }
            // The store was cut under the activation: shutdown cuts it on
            // purpose, and `Store::cut` simulates a storage failure. Every
            // later write fails.
            ActivationEnd::Crashed => {
                self.store_ended(run_id, "the store was cut", None);
                false
            }
            ActivationEnd::Waiting { .. } | ActivationEnd::NotRunnable { .. } => false,
            // The local install gate could not decide yet: the run is pending
            // as it was and waits out a backoff, during which
            // `Runtime::startable` does not offer it, so nothing changed.
            ActivationEnd::Deferred { detail, retry_in } => {
                let now_ms = self.inner.rt.config().clock.now_ms();
                let (waited, warn) = {
                    let mut defers = self
                        .inner
                        .gate_defers
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    // A run can also leave the gate without another activation
                    // ending here (cancelled, or failed past its deadline), so
                    // forget streaks older than any run's time limit.
                    defers.retain(|_, defer| {
                        now_ms.saturating_sub(defer.first_ms) < STALE_GATE_DEFER_MS
                    });
                    let defer = defers.entry(run_id.to_owned()).or_insert(GateDefer {
                        first_ms: now_ms,
                        warned: false,
                    });
                    let waited_ms = now_ms.saturating_sub(defer.first_ms).max(0);
                    let warn = waited_ms >= INSTALL_GATE_DEFER_WARN_AFTER.as_millis() as i64
                        && !defer.warned;
                    if warn {
                        defer.warned = true;
                    }
                    (Duration::from_millis(waited_ms as u64), warn)
                };
                if warn {
                    tracing::warn!(
                        target: "engine",
                        run = %run_id,
                        "not activated yet for {waited:?}, checking the install gate again in {retry_in:?}: {detail}"
                    );
                } else {
                    tracing::info!(
                        target: "engine",
                        run = %run_id,
                        "not activated yet, checking the install gate again in {retry_in:?}: {detail}"
                    );
                }
                false
            }
            ActivationEnd::Revoked {
                version,
                cause: RevokeCause::HashMismatch { core, run },
                detail,
            } => {
                // basal and core disagree about what was approved: never
                // expected, so it is reported as loudly as the engine can.
                tracing::error!(
                    target: "engine",
                    run = %run_id,
                    version,
                    core_code_hash = %core,
                    run_code_hash = %run,
                    "core approved other code for this version; the version is revoked and the run cancelled: {detail}"
                );
                true
            }
            ActivationEnd::Revoked {
                version, detail, ..
            } => {
                tracing::warn!(target: "engine", run = %run_id, version, "{detail}");
                true
            }
            ActivationEnd::Failed { kind, detail } => {
                tracing::info!(target: "engine", run = %run_id, kind = %kind, "run failed: {detail}");
                true
            }
            other => {
                tracing::debug!(target: "engine", run = %run_id, "activation ended: {other:?}");
                true
            }
        }
    }

    /// Runs passes until nothing more happens: no run admitted, expired or
    /// changed by an activation, and no activation in progress. For tests
    /// and the harness; production uses [`Engine::spawn_loop`].
    pub fn run_until_idle(&self, max_passes: usize) -> Result<(), String> {
        for _ in 0..max_passes {
            let before = self.inner.progress.load(Ordering::SeqCst);
            let report = self.pass()?;
            self.wait_quiet();
            if let Some(why) = self.inner.fatal.get() {
                return Err(why);
            }
            let after = self.inner.progress.load(Ordering::SeqCst);
            if report.admitted.is_empty() && report.expired.is_empty() && before == after {
                return Ok(());
            }
        }
        Err(format!("still busy after {max_passes} passes"))
    }

    /// Waits until no activation is in progress.
    pub fn wait_quiet(&self) {
        let mut active = self.active();
        while !active.runs.is_empty() {
            active = self
                .inner
                .cond
                .wait(active)
                .unwrap_or_else(|p| p.into_inner());
        }
    }

    /// Waits until an activation is in progress for `run_id`, up to
    /// `timeout`. For tests that act while a run is being driven.
    #[cfg(any(test, feature = "test-support"))]
    pub fn wait_active(&self, run_id: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut active = self.active();
        loop {
            if active.runs.contains(run_id) {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            active = self
                .inner
                .cond
                .wait_timeout(active, deadline - now)
                .map(|(g, _)| g)
                .unwrap_or_else(|p| p.into_inner().0);
        }
    }

    /// Stops the loop even when no timer or store work is due.
    pub fn stop(&self) {
        self.inner.residence_signal.send_replace(true);
        if self.inner.scheduler.is_none() {
            return;
        }
        {
            let mut state = self
                .inner
                .wake
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            state.1 = true;
            self.inner.wake.cond.notify_all();
        }
        // The access publisher sleeps on the store's bell, and asks
        // `stopping`, which takes the lock released above, when it wakes.
        self.inner
            .rt
            .store()
            .overview_changes()
            .scope_bell()
            .nudge();
        self.inner.identity_stop.send_replace(true);
    }

    pub(crate) fn join_threads(&self) {
        self.stop();
        let handles = self
            .inner
            .threads
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        #[cfg(test)]
        if let Some(joining) = self
            .inner
            .joining
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            joining();
        }
        for handle in handles.into_iter().flatten() {
            handle
                .join()
                .expect("engine thread failed outside its panic boundary");
        }
    }

    fn spawn_task(
        &self,
        f: impl FnOnce(&Engine) + Send + 'static,
    ) -> (thread::JoinHandle<()>, EngineLoop) {
        let engine = self.clone();
        let (done, receiver) = std::sync::mpsc::channel();
        let handle = thread::spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&engine)));
            if result.is_err() {
                engine.inner.fatal.raise("engine thread panicked");
            }
            drop(engine);
            let _ = done.send(result);
        });
        (handle, EngineLoop { done: receiver })
    }

    pub(crate) fn stage_moved_flows(&self, wake: Option<std::sync::mpsc::SyncSender<()>>) {
        *basal_proto::util::lock(&self.inner.moved_flows) = wake;
    }

    pub(crate) fn stage_identity_watch(&self, transport: Arc<dyn Transport>) {
        if transport.supports_identity_watch() {
            *basal_proto::util::lock(&self.inner.identity_watch) = Some(transport);
        }
    }

    fn run_flow_scope_authority(&self, transport: &dyn Transport) {
        let mut publisher = basal_core::flow_scope::ScopePublisher::default();
        let mut backoff = RetryBackoff::default();
        let rt = &self.inner.rt;
        while !self.stopping() {
            let limit = if publisher.reconcile(rt, transport) {
                backoff.on_failure()
            } else {
                backoff = RetryBackoff::default();
                self.inner.config.pass_interval
            };
            publisher.sleep(rt, transport, limit, || self.stopping());
        }
    }

    pub(crate) fn stage_flow_scope_authority(&self, transport: Arc<dyn Transport>) {
        if transport.supports_flow_authority() {
            self.inner.rt.start_flow_scope_authority(&transport);
            *basal_proto::util::lock(&self.inner.flow_scope_authority) = Some(transport);
        }
    }

    fn run_identity_watch(&self, transport: &dyn Transport) -> basal_core::Result<()> {
        let rt = &self.inner.rt;
        let wake = &self.inner.wake;
        let mut stop = self.inner.identity_stop.subscribe();
        let mut sweep = RetirementSweep::default();
        let mut watch_backoff = RetryBackoff::default();
        let mut open_at = Instant::now();
        let mut opened_at = open_at;
        let mut recovering = false;
        let mut token = None;
        let mut stream = None;
        loop {
            let (seen, stopped) = wake.snapshot();
            if stopped {
                return Ok(());
            }
            sweep.resolve_due(rt, transport, &stop)?;
            if stream.is_none() && open_at <= Instant::now() {
                let opened = transport.open_identity_watch(token.as_deref());
                // The stream might not produce data after a successful resume.
                // Refresh explicitly after loss, even if the next open is refused.
                let refresh = if recovering {
                    rt.advance_identity_epoch()?;
                    match identity_watch::fleet(transport) {
                        Ok(fleet) => {
                            sweep.enqueue(rt.retirement_candidates(Some(&fleet))?);
                            Ok(())
                        }
                        Err(error) => Err(error),
                    }
                } else {
                    Ok(())
                };
                match (opened, refresh) {
                    (Ok(opened), Ok(())) => {
                        recovering = false;
                        opened_at = Instant::now();
                        stream = Some(opened);
                    }
                    (Err(error), _) | (_, Err(error)) => {
                        tracing::debug!(?error, "opening Entorhinal identity watch");
                        sweep.start(rt)?;
                        token = None;
                        recovering = true;
                        open_at = Instant::now() + watch_backoff.on_failure();
                        continue;
                    }
                }
            }
            let Some(subscription) = stream.as_mut() else {
                let deadline = open_at.min(sweep.deadline().unwrap_or(open_at));
                wake.wait(seen, deadline.saturating_duration_since(Instant::now()));
                continue;
            };
            match subscription.next(&mut stop, sweep.deadline()) {
                Ok(IdentityNext::Stop) => return Ok(()),
                Ok(IdentityNext::Deadline) => continue,
                Ok(IdentityNext::Notice(notice)) => {
                    rt.advance_identity_epoch()?;
                    sweep.answered.clear();
                    // Resolve the stored authors and instance owners once the
                    // cursor is known, so changes during startup can be resumed.
                    sweep.start(rt)?;
                    match identity_watch::fleet(transport) {
                        Ok(fleet) => {
                            sweep.enqueue(rt.retirement_candidates(Some(&fleet))?);
                            if notice.resync {
                                token = Some(notice.token);
                                stream = None;
                                open_at = Instant::now();
                            } else {
                                watch_backoff = RetryBackoff::default();
                            }
                            continue;
                        }
                        Err(error) => tracing::debug!(?error, "reading Entorhinal fleet identity"),
                    }
                }
                Err(error) => tracing::debug!(?error, "Entorhinal identity watch ended"),
            }
            sweep.start(rt)?;
            token = None;
            stream = None;
            recovering = true;
            open_at = Instant::now() + watch_backoff.on_disconnect(opened_at.elapsed());
        }
    }

    /// The wait for [`Self::pass`], which does both loops' work.
    #[cfg(test)]
    fn next_wait(&self) -> Result<Duration, CoreError> {
        let pool = self.inner.pool.next_maintenance_at();
        Ok(self.until(self.inner.rt.next_wake_at(pool)?))
    }

    fn next_flow_wait(&self) -> Result<Duration, CoreError> {
        let pool = self.inner.pool.next_maintenance_at();
        Ok(self.until(self.inner.rt.next_flow_wake_at(pool)?))
    }

    fn next_contact_wait(&self, retries: &CardRetries) -> Result<Duration, CoreError> {
        let work = self.until(self.inner.rt.next_contact_at()?);
        Ok(retries.next_due().map_or(work, |due| {
            work.min(due.saturating_duration_since(Instant::now()))
        }))
    }

    /// How long to wait for `next` on the runtime clock, at most a fallback.
    fn until(&self, next: Option<i64>) -> Duration {
        // Querying can wait behind a writer; do not add that wait to the
        // remaining time of a deadline that was already armed.
        let now = self.inner.rt.config().clock.now_ms();
        next.map_or(self.inner.config.pass_interval, |at| {
            Duration::from_millis(at.saturating_sub(now).max(0) as u64)
                .min(self.inner.config.pass_interval)
        })
    }

    /// The production loops: work signals and the earliest timer, with a slow
    /// fallback. The observer watches the flow loop.
    pub fn spawn_loop(&self) -> EngineLoop {
        if self.inner.scheduler.is_none() {
            let (done, receiver) = std::sync::mpsc::channel();
            let _ = done.send(Ok(()));
            return EngineLoop { done: receiver };
        }
        let mut threads = self.inner.threads.lock().unwrap_or_else(|p| p.into_inner());
        let threads = threads.as_mut().expect("cannot start a stopped engine");
        if let Some(transport) = basal_proto::util::lock(&self.inner.flow_scope_authority).take() {
            threads.push(
                self.spawn_task(move |engine| engine.run_flow_scope_authority(transport.as_ref()))
                    .0,
            );
        }
        if let Some(transport) = basal_proto::util::lock(&self.inner.identity_watch).take() {
            threads.push(
                self.spawn_task(move |engine| {
                    if let Err(error) = engine.run_identity_watch(transport.as_ref())
                        && !engine.inner.wake.snapshot().1
                    {
                        engine
                            .inner
                            .fatal
                            .raise_core(&error, format!("processing agent retirements: {error}"));
                    }
                })
                .0,
            );
        }
        let (contact, _) = self.spawn_task(|engine| {
            let mut retries = CardRetries::default();
            engine.repeat(
                || {
                    engine.contact_pass(&mut retries)?;
                    engine
                        .next_contact_wait(&retries)
                        .map_err(|e| engine.fail(e))
                },
                |seen, wait| engine.inner.wake.wait(seen, wait),
            );
        });
        threads.push(contact);
        let (handle, observer) = self.spawn_task(|engine| {
            engine.repeat(
                || {
                    engine.flow_pass()?;
                    engine.next_flow_wait().map_err(|e| engine.fail(e))
                },
                |seen, wait| engine.inner.wake.wait(seen, wait),
            );
        });
        threads.push(handle);
        observer
    }

    /// Both loops' work on one thread, with the wait in the test's hands.
    #[cfg(test)]
    fn run_loop(&self, wait: impl FnMut(u64, Duration)) {
        self.repeat(
            || {
                self.pass()?;
                self.next_wait().map_err(|e| self.fail(e))
            },
            wait,
        );
    }

    /// Repeats `pass`, which returns how long to wait, until the engine stops.
    /// Capture the epoch before the pass so a commit between the scan and the
    /// wait cannot be lost.
    fn repeat(
        &self,
        mut pass: impl FnMut() -> Result<Duration, String>,
        mut wait: impl FnMut(u64, Duration),
    ) {
        loop {
            let (seen, stopped) = self.inner.wake.snapshot();
            if stopped {
                return;
            }
            match pass() {
                Ok(timeout) => wait(seen, timeout),
                Err(why) => {
                    // Shutdown stops the runtime under a running pass, which
                    // then fails; that is the planned stop, not a fault.
                    if self.stopping() {
                        tracing::info!(target: "engine", "the engine stopped for shutdown: {why}");
                    } else {
                        tracing::error!(target: "engine", "the engine stopped: {why}");
                    }
                    return;
                }
            }
        }
    }
}

/// How many calls the run has journaled: what its next activation replays.
fn journal_rows(rt: &Runtime, run_id: &str) -> Result<u64, CoreError> {
    rt.replay_size(run_id)
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod lifecycle_tests;
