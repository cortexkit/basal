//! One blocking supervisor per codemode run. The worker cannot authorize a
//! call, write its outcome, or decide which scope the provider receives.
//!
//! Blocking dispatch lanes belong to the supervisor, not to an async executor.
//! Only the supervisor records answers and delivers them to the worker, so
//! dropping its event receiver also discards answers that arrive after a kill.
//!
//! Each run's driver sleeps on one event channel until something happens:
//! a worker frame (forwarded by the run's reader thread), a provider answer,
//! a cancel, or a move of a manual clock. Without held replies or reconnect waits,
//! its only timeout is the run's wall deadline, looked at every [`LOOK_AGAIN`],
//! so an ordinary slow RPC costs next to no CPU.
//! Frames to the worker go out through the run's writer thread, so neither
//! a worker that has stopped reading its input nor a full pipe can keep the
//! driver from handling events or ending the run at its deadline.
//! Plugins that check tool calls are asked on threads of their own, see
//! [`checked_calls`]. Calls held by a provider schedule bounded reads for their final replies.
//! Calls awaiting a restarting provider use the same event wait with a bounded
//! retry timer.
//!
//! Every commit waits for a full disk sync, and all programs and flows share
//! the store's one writer. So the driver keeps what it learns in memory
//! ([`Unsaved`]) and commits it together: before a call leaves, because a call
//! may depend on any of it, at the end of the run, and otherwise after
//! [`SAVE_INTERVAL`]. The starts of calls that a program makes together go
//! into one commit as well; see [`Driver::start_ready`].

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

#[path = "checked_calls.rs"]
mod checked_calls;
#[path = "held.rs"]
mod held;
#[path = "held_time.rs"]
mod held_time;

use basal_host::flow_refusal::RefusalReason;
use basal_host::transport::{Transport, WireError, is_remote};
use basal_proto::{
    ActivationRequest, ActivationResult, BudgetKind, Budgets, CODEMODE_HEAP_BYTES, CallKind,
    Failure, HostCall, JsonText, MAX_VALUE_BYTES, Outcome as Delivery, ParentMessage, PreludeHash,
    Profile, Settlement, WorkerMessage,
};
use serde_json::{Value, json};

use super::admission::Start;
use super::catalog::InputSchema;
use super::store::{
    self, Budget, CallStart, Lookup, Outcome, RunError, RunRecord, Status, Terminal,
};
use crate::authorize::ShellDenylist;
use crate::channel::{ChannelError, WorkerChannel, WorkerReceiver, WorkerSource, WorkerWriter};
use crate::clock::{Clock, Watcher};
use crate::error::{CoreError, Result};
use crate::store::Store;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};

const IN_FLIGHT: usize = 8;
const QUEUED_BYTES: usize = 4 * 1024 * 1024;
const PROVIDER_HOLD_MS: i64 = 15_000;
const PROVIDER_RECHECK_MS: i64 = 1_000;
/// The longest single `sleep` a program may ask for. The worker's prelude
/// refuses longer ones; the parent checks again, so a worker that bypassed
/// the prelude cannot hold a longer pause.
const MAX_SLEEP_MS: u64 = 10_000;
/// The most `sleep` requests one run may make. Each one is answered with a
/// delivery queued for the worker's writer, so this cap, with the tool-call
/// budget, bounds that queue; see [`Driver::write`].
const MAX_SLEEPS: u64 = 10_000;
// The refusal message in `Driver::sleep` spells this limit out.
const _: () = assert!(MAX_SLEEPS == 10_000);
/// How long an answer or a console line may wait in memory when nothing else
/// causes a write. Every write takes the store's one writer, which flows need
/// too, so a program that logs in a loop must not make one per line. A crash
/// loses at most the lines of this time, and calls answered in it read as
/// unknown.
const SAVE_INTERVAL: Duration = Duration::from_secs(1);

/// How long a call that is ready to go waits for others when the program goes
/// on computing instead of waiting for it.
const START_DELAY: Duration = Duration::from_millis(5);

/// The longest a driver waits before it looks at the wall clock again. On macOS
/// and Linux a timed wait stands still while the computer sleeps, but a
/// program's deadlines don't. Without this, a program whose time ran out during
/// the sleep would keep its slot for as long as it had left before it.
const LOOK_AGAIN: Duration = Duration::from_secs(30);

/// How many scopes of earlier programs are closed at the same time.
const LEFTOVER_CLOSERS: usize = 4;
/// How long a thread that closes them waits after a failure, before it asks
/// about the next scope. The wait doubles up to the limit.
const LEFTOVER_PAUSE: Duration = Duration::from_secs(1);
const LEFTOVER_PAUSE_MAX: Duration = Duration::from_secs(30);

/// Everything that can wake a run's driver, in the order it happened.
enum Event {
    /// The worker this run asked for, or why there is none, and how long
    /// getting it took.
    Started(
        std::result::Result<Box<dyn WorkerChannel>, ChannelError>,
        Duration,
    ),
    /// A frame from the worker, or the error that ended its channel.
    Worker(std::result::Result<WorkerMessage, ChannelError>),
    /// The worker's receiver panicked on the reader thread.
    ReaderPanicked,
    /// The writer thread could not write a frame to the worker.
    WriteFailed(ChannelError),
    /// The worker's writer panicked on the writer thread.
    WriterPanicked,
    /// A provider answer from a dispatch thread.
    Answer(Answer),
    LateAnswer {
        call: HostCall,
        // Boxed: a decoded late entry is large, and every other event is small.
        entry:
            std::result::Result<Box<cortexkit_role_tool_provider::late_results::LateEntry>, String>,
        intake: held::IntakeIdentity,
        ack: mpsc::SyncSender<()>,
    },
    /// The checks of one call are over.
    Checked(Box<checked_calls::Done>),
    CustodyChanged,
    CatalogChanged,
    Cancel {
        reason: Option<String>,
        /// The caller's request was cut, which says nothing about why.
        cut: bool,
        ack: mpsc::SyncSender<Result<bool>>,
    },
    /// Basal is stopping. Answers whether this ended the run, if anyone asks.
    Restart(Option<mpsc::SyncSender<Result<bool>>>),
    Held {
        position: u64,
        held: bool,
        ack: mpsc::SyncSender<()>,
    },
    /// A manual clock moved, so the wall deadline may have passed without
    /// any real time elapsing.
    ClockMoved,
    ScopeEnded(String),
    /// Commit what waits in memory now, so a test can read it in the store.
    #[cfg(test)]
    Save(mpsc::SyncSender<()>),
}

/// How long the end of a cut request waits for the withdrawal that says why.
/// The runner sends both together, and either can arrive first.
const CUT_REASON_WAIT: Duration = Duration::from_secs(1);

/// Why a run is ended from outside its driver.
enum Ending<'a> {
    Cancelled(Option<&'a str>),
    Cut,
    Restarting,
}

#[derive(Default)]
struct Drivers {
    stopped: bool,
    threads: Vec<thread::JoinHandle<()>>,
}

/// Until when the run may start calls, or nothing once it is ending. The
/// driver alone starts calls and ends the run, so this needs no lock.
struct EntryFence(Option<i64>);

impl EntryFence {
    /// Whether a call may start at `now`. Ask only inside the transaction that
    /// records the start: waiting for the store's writer can outlast the
    /// deadline.
    fn permits(&self, now: i64) -> bool {
        self.0.is_some_and(|deadline| now < deadline)
    }
}

struct Shared {
    store: Arc<Store>,
    transport: Arc<dyn Transport>,
    workers: Arc<dyn WorkerSource>,
    clock: Clock,
    prelude_hash: PreludeHash,
    active: Mutex<BTreeMap<String, mpsc::Sender<Event>>>,
    /// Set once basal is stopping. Every driver ends its run at its next step.
    restarting: AtomicBool,
    /// Wakes a thread that pauses between two closes once `restarting` is set.
    stopping: (Mutex<()>, Condvar),
    /// Runs that had ended before this start and whose scope is still to be
    /// closed, until [`Supervisor::close_leftovers`] takes them.
    leftovers: Mutex<VecDeque<String>>,
    drivers: Mutex<Drivers>,
    custody: Arc<held::Custody>,
    /// Calls each live run is awaiting while a person decides, so a reply
    /// sent before the run ends can say what it is waiting on.
    holds: Mutex<BTreeMap<String, BTreeMap<u64, Hold>>>,
    terminal_changed: (Mutex<u64>, Condvar),
    terminal_hook: Mutex<Option<Arc<TerminalHook>>>,
    retention: Option<super::retention::Signal>,
    #[cfg(test)]
    before_terminal_sleep: Mutex<Option<ProgramWaitHook>>,
    /// Set once a driver holds a finished program's value.
    #[cfg(any(test, feature = "test-support"))]
    value_held: AtomicBool,
    /// Called by a call's own thread after its start is committed and before
    /// it is sent.
    #[cfg(test)]
    before_send: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_record: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Called by a driver that has something to commit, before it opens the
    /// transaction.
    #[cfg(test)]
    before_save: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Replaces [`SAVE_INTERVAL`], so a test can keep the timer from firing.
    #[cfg(test)]
    save_interval: Mutex<Option<Duration>>,
    /// Replaces [`START_DELAY`] in the same way.
    #[cfg(test)]
    start_delay: Mutex<Option<Duration>>,
    /// Replaces [`LOOK_AGAIN`], so a test need not wait that long.
    #[cfg(test)]
    look_again: Mutex<Option<Duration>>,
    #[cfg(test)]
    before_exit: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_reader_exit: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Called by a driver after it handled the worker's `Blocked` frame, so a
    /// test can send frames that must follow that handling.
    #[cfg(test)]
    after_block: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Called by a driver while it judges its budgets, after it has brought
    /// its time accounting up to date and before it compares that time with
    /// the deadline, so a test can move the clock at that instant.
    #[cfg(test)]
    after_account: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Called by a driver just before it blocks waiting for its next event.
    #[cfg(test)]
    before_wait: Mutex<Option<ParkedHook>>,
    /// How many times a driver has returned from its wait for an event.
    #[cfg(test)]
    wakes: std::sync::atomic::AtomicUsize,
    /// How often drivers have heard that their program waits.
    #[cfg(test)]
    waiting_reports: std::sync::atomic::AtomicUsize,
    /// How many threads were started to ask about calls.
    #[cfg(test)]
    check_threads: std::sync::atomic::AtomicUsize,
    /// Frames queued for a writer thread and not yet through its write, so
    /// a test can wait until every queued delivery has reached the worker.
    #[cfg(test)]
    unwritten: std::sync::atomic::AtomicUsize,
}

/// A program's worker, asked for while its run scope is still being opened,
/// so that most of the worker's start costs the program no time. It has the
/// event channel its driver will read, where the worker arrives. Dropping it,
/// because the scope did not open or the program was stopped before it
/// started, ends the worker, even one that is only just starting.
pub struct StartingWorker {
    events: Option<(mpsc::Sender<Event>, mpsc::Receiver<Event>)>,
    /// Whether some thread is getting the worker. The driver asks for one
    /// itself if not.
    asked: bool,
}

impl StartingWorker {
    fn not_asked() -> Self {
        Self {
            events: Some(mpsc::channel()),
            asked: false,
        }
    }
}

impl Drop for StartingWorker {
    fn drop(&mut self) {
        let Some((sender, events)) = self.events.take() else {
            return;
        };
        drop(sender);
        while let Ok(event) = events.try_recv() {
            if let Event::Started(Ok(mut worker), _) = event {
                worker.kill();
            }
        }
        // Dropping the receiver makes the starter end a worker it gets later.
    }
}

/// Owns codemode supervisors only. Supply a fresh-worker source, never a flow
/// pool, and the parent's codemode prelude hash, never the worker's claim.
#[derive(Clone)]
pub struct Supervisor(Arc<Shared>);

pub type TerminalHook = dyn Fn(&str) -> Result<()> + Send + Sync;

#[cfg(test)]
type ProgramWaitHook = Arc<dyn Fn(&str) + Send + Sync>;

/// A test's callback for a driver about to block; see [`Parked`].
#[cfg(test)]
type ParkedHook = Arc<dyn Fn(&Parked) + Send + Sync>;

/// What a driver reports to a test just before it blocks for its next event,
/// so the test can wait for the driver to go idle instead of sleeping.
#[cfg(test)]
#[derive(Clone, Copy)]
struct Parked {
    /// The driver's wake count so far; the wake that ends this wait is next.
    wakes: usize,
    /// How long the driver will block unless an event arrives first.
    wait: Duration,
    /// The program has finished, but the run cannot end yet, for example
    /// because a late-result page is still unacknowledged.
    completion_pending: bool,
}

/// A tool call a running program is awaiting while a person decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    /// The call's zero-based index among the run's tool calls, in the order
    /// the program made them. Sleeps are not counted.
    pub index: u64,
    pub tool: String,
    /// The provider's snake_case reason, such as `consent`, when its held
    /// reply named one.
    pub reason: Option<String>,
    /// The provider's held detail, passed through unread so the agent that
    /// called codemode can see what the person is asked, such as a consent
    /// card's `ask_id`.
    pub detail: Option<Value>,
}

impl Supervisor {
    /// Observe bus wake delivery without relying on intake-thread timing.
    #[cfg(any(test, feature = "test-support"))]
    pub fn test_late_stream(&self, provider: &str, open: bool) -> Option<(u64, bool)> {
        self.0.custody.test_stream_state(provider, open)
    }
    /// Whether some program has finished, even if its run is still open.
    #[cfg(any(test, feature = "test-support"))]
    pub fn test_value_held(&self) -> bool {
        self.0.value_held.load(Ordering::SeqCst)
    }
    /// Deliver a provider wake before the bus reader acknowledges its notice.
    pub fn late_result_ready(&self, provider: &str) -> bool {
        self.0.custody.late_result_ready(provider)
    }

    pub fn held_retention_signal(&self) -> Option<super::retention::Signal> {
        self.0.retention.clone()
    }

    pub fn start_held_retention(
        &self,
        on_failure: impl Fn(&str) + Clone + Send + Sync + 'static,
    ) -> Option<super::retention::HeldWorker> {
        let signal = self.held_retention_signal()?;
        Some(super::retention::HeldWorker::start(
            self.0.store.clone(),
            self.0.clock.clone(),
            signal,
            on_failure,
        ))
    }
    /// Recover durable runs before exposing any operation. A recovery failure
    /// prevents startup rather than leaving old runs eligible for dispatch.
    pub fn new(
        store: Arc<Store>,
        transport: Arc<dyn Transport>,
        workers: Arc<dyn WorkerSource>,
        clock: Clock,
        prelude_hash: PreludeHash,
        _denylist: ShellDenylist,
    ) -> Result<Self> {
        store::check_restore_binding(&store)?;
        let retention = matches!(store.restore_hold(), crate::RestoreHold::Held(_))
            .then(super::retention::Signal::default);
        let custody = Arc::new(held::Custody::new(store.clone()));
        let supervisor = Self(Arc::new(Shared {
            store,
            transport,
            workers,
            clock,
            prelude_hash,
            active: Mutex::new(BTreeMap::new()),
            restarting: AtomicBool::new(false),
            stopping: (Mutex::new(()), Condvar::new()),
            leftovers: Mutex::new(VecDeque::new()),
            drivers: Mutex::new(Drivers::default()),
            custody,
            holds: Mutex::new(BTreeMap::new()),
            terminal_changed: (Mutex::new(0), Condvar::new()),
            terminal_hook: Mutex::new(None),
            retention,
            #[cfg(test)]
            before_terminal_sleep: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            value_held: AtomicBool::new(false),
            #[cfg(test)]
            before_send: Mutex::new(None),
            #[cfg(test)]
            before_record: Mutex::new(None),
            #[cfg(test)]
            before_save: Mutex::new(None),
            #[cfg(test)]
            save_interval: Mutex::new(None),
            #[cfg(test)]
            start_delay: Mutex::new(None),
            #[cfg(test)]
            look_again: Mutex::new(None),
            #[cfg(test)]
            before_exit: Mutex::new(None),
            #[cfg(test)]
            before_reader_exit: Mutex::new(None),
            #[cfg(test)]
            after_block: Mutex::new(None),
            #[cfg(test)]
            after_account: Mutex::new(None),
            #[cfg(test)]
            before_wait: Mutex::new(None),
            #[cfg(test)]
            wakes: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            waiting_reports: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            check_threads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            unwritten: std::sync::atomic::AtomicUsize::new(0),
        }));
        let shared = Arc::downgrade(&supervisor.0);
        supervisor.0.transport.on_catalog_change(Arc::new(move || {
            if let Some(shared) = shared.upgrade() {
                for events in shared.active.lock().unwrap().values() {
                    let _ = events.send(Event::CatalogChanged);
                }
            }
        }));
        supervisor.recover()?;
        Ok(supervisor)
    }

    /// Closes the scopes that ended programs of earlier processes left open, on
    /// threads of its own. Call it once startup can no longer fail. Each scope is
    /// tried once: if that fails, the next start tries again, unless the scope
    /// has expired by then. [`Self::shutdown`] waits for these threads, which
    /// begin no other close once basal is stopping.
    pub fn close_leftovers(&self) {
        let left = std::mem::take(&mut *self.0.leftovers.lock().unwrap());
        let closers = left.len().min(LEFTOVER_CLOSERS);
        let left = Arc::new(Mutex::new(left));
        let mut drivers = self.0.drivers.lock().unwrap();
        if drivers.stopped {
            return;
        }
        for _ in 0..closers {
            let (shared, left) = (self.0.clone(), left.clone());
            match thread::Builder::new()
                .name("codemode-closer".into())
                .spawn(move || close_leftovers(&shared, &left))
            {
                Ok(handle) => drivers.threads.push(handle),
                Err(error) => {
                    tracing::warn!(%error, "leftover run scopes stay open until the next start");
                }
            }
        }
    }

    /// Observe which closes recovery queued without sending any of them.
    #[cfg(test)]
    pub(crate) fn owed_scopes_for_test(&self) -> Vec<String> {
        self.0.leftovers.lock().unwrap().iter().cloned().collect()
    }

    /// Lets go of the threads that have ended since the last program started.
    fn reap(&self) {
        let finished: Vec<_> = self
            .0
            .drivers
            .lock()
            .unwrap()
            .threads
            .extract_if(.., |handle| handle.is_finished())
            .collect();
        for handle in finished {
            if handle.join().is_err() {
                tracing::error!("codemode driver panicked");
            }
        }
    }

    /// Asks for the worker of an admitted run whose scope is not open yet. The
    /// worker gets no program and no authority before [`Self::start_with`].
    /// Call it only for a run that has its row: that row holds one of the
    /// slots which keep the number of workers within the pool's limit.
    pub fn start_worker(&self, id: &str) -> StartingWorker {
        let mut starting = StartingWorker::not_asked();
        if !matches!(
            self.0
                .store
                .read(|conn| store::is_restored_program(conn, id)),
            Ok(false)
        ) {
            return starting;
        }
        self.reap();
        let (events, _) = starting.events.as_ref().expect("a new channel");
        let mut drivers = self.0.drivers.lock().unwrap();
        // The thread is registered like a driver's, because shutdown must wait
        // for it whether or not its run ever starts.
        if !drivers.stopped
            && let Ok(thread) = starter(&self.0, id, events.clone())
        {
            drivers.threads.push(thread);
            starting.asked = true;
        }
        drop(drivers);
        starting
    }

    /// [`Self::start_with`] for a run whose worker nobody has asked for yet.
    pub fn start(&self, run: RunRecord, start: Start) -> Result<()> {
        self.start_with(run, start, StartingWorker::not_asked())
    }

    /// Consumes the admission winner's token. No worker is acquired on the
    /// caller's thread; even worker startup is performed off the event loop.
    pub fn start_with(
        &self,
        run: RunRecord,
        start: Start,
        mut starting: StartingWorker,
    ) -> Result<()> {
        if self
            .0
            .store
            .read(|conn| store::is_restored_program(conn, &run.run_id))?
        {
            return Err(CoreError::Invalid("cannot start a restored program".into()));
        }
        self.reap();
        let mut drivers = self.0.drivers.lock().unwrap();
        if drivers.stopped {
            return Err(CoreError::Invalid("codemode supervisor is stopped".into()));
        }
        let mut active = self.0.active.lock().unwrap();
        if run.status == Status::Running
            && let Lookup::Found(current) =
                self.0.store.read(|conn| store::lookup(conn, &run.run_id))?
            && current.status.is_terminal()
        {
            return Ok(());
        }
        if active.contains_key(&run.run_id) || run.status != Status::Running {
            return Err(CoreError::Invalid("run cannot be started twice".into()));
        }
        let id = run.run_id.clone();
        let (events, rx) = starting.events.take().expect("a channel taken once");
        let worker_asked = starting.asked;
        active.insert(id.clone(), events.clone());
        let shared = self.0.clone();
        match thread::Builder::new()
            .name(format!("codemode:{id}"))
            .spawn(move || {
                let mut driver = Driver::new(shared.clone(), run, start, events, rx);
                driver.worker_asked = worker_asked;
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| driver.drive()))
                        .unwrap_or_else(|_| Err(CoreError::Invalid("supervisor panicked".into())));
                if let Err(error) = result {
                    // A broken worker channel or store must not leave a live worker
                    // with authority. Preserve any output collected before the error.
                    let terminal = failed("engine_error", error.to_string());
                    if let Err(error) = driver.end(terminal) {
                        tracing::error!(%error, "codemode termination could not commit");
                        // A cleanup write can fail before termination reaches the
                        // kill. Closing the signal to read the next frame does
                        // not unblock a reader already waiting in the pipe.
                        if let Some(mut worker) = driver.worker.take() {
                            worker.kill();
                        }
                    }
                }
                shared.active.lock().unwrap().remove(&driver.run.run_id);
                driver.stop_starter();
                driver.stop_reader();
                driver.stop_writer();
                #[cfg(test)]
                if let Some(hook) = shared.before_exit.lock().unwrap().as_ref() {
                    hook();
                }
            }) {
            Ok(handle) => drivers.threads.push(handle),
            Err(error) => {
                active.remove(&id);
                store_end(
                    &self.0,
                    &id,
                    &failed("worker_lost", error.to_string()),
                    None,
                )?;
                drop(active);
                drop(drivers);
                release(&self.0, &id);
            }
        }
        Ok(())
    }

    /// Ends every run because basal is stopping. Call it before the connection
    /// closes: from here on no driver hands its program an answer, so the
    /// failures a closing connection produces never reach one. It doesn't
    /// wait; [`Self::shutdown`] does.
    pub fn stop_for_restart(&self) {
        self.0.restarting.store(true, Ordering::SeqCst);
        // Whoever read the flag before it was set holds this lock until it
        // waits, and so hears the notification.
        drop(self.0.stopping.0.lock().unwrap());
        self.0.stopping.1.notify_all();
        for events in self.0.active.lock().unwrap().values() {
            let _ = events.send(Event::Restart(None));
        }
    }

    /// Stop admitting drivers, end every live run as [`Self::stop_for_restart`]
    /// does and release all driver
    /// store references before returning. Provider calls already in flight may
    /// finish later, but they retain no store and their answer receiver is gone.
    pub fn shutdown(&self) -> Result<()> {
        self.stop_for_restart();
        let mut drivers = {
            let mut registered = self.0.drivers.lock().unwrap();
            registered.stopped = true;
            Drivers {
                stopped: true,
                threads: std::mem::take(&mut registered.threads),
            }
        };
        let ids = self
            .0
            .active
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let mut error = None;
        let mut endings = Vec::new();
        for id in ids {
            if let Some(sender) = self.0.active.lock().unwrap().get(&id).cloned() {
                let (ack, done) = mpsc::sync_channel(1);
                if sender.send(Event::Restart(Some(ack))).is_ok() {
                    endings.push(done);
                }
            }
        }
        for done in endings {
            if let Ok(Err(failure)) = done.recv() {
                error.get_or_insert(failure);
            }
        }
        for handle in drivers.threads.drain(..) {
            if handle.join().is_err() {
                error.get_or_insert_with(|| CoreError::Invalid("codemode driver panicked".into()));
            }
        }
        self.0.custody.shutdown();
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Unknown and pruned ids return `None`. Running durations use the same
    /// injected clock as deadlines; terminal durations are the stored ones.
    pub fn result(&self, id: &str) -> Result<Option<Value>> {
        Self::result_for(&self.0.store, &self.0.clock, id)
    }

    /// The calls a running program is currently awaiting on a person, in
    /// position order. Empty for unknown and ended runs.
    pub fn holds(&self, id: &str) -> Vec<Hold> {
        self.0
            .holds
            .lock()
            .unwrap()
            .get(id)
            .map(|holds| holds.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Tells the hook when a thread that takes in the late results of a provider
    /// has panicked. The caller ends the program, which then starts anew.
    pub fn on_intake_panic(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        self.0.custody.on_panic(hook);
    }

    /// Notify the hook of a run's durable end without assembling its result.
    pub fn on_terminal(&self, hook: Arc<TerminalHook>) {
        *self.0.terminal_hook.lock().unwrap() = Some(hook);
    }

    pub fn result_for(store: &Store, clock: &Clock, id: &str) -> Result<Option<Value>> {
        store.read(|conn| {
            if store::is_restored_program(conn, id)? { return Ok(None); }
            let Lookup::Found(run) = store::lookup(conn, id)? else { return Ok(None) };
            let calls = store::calls(conn, id)?.into_iter().map(|call| {
                let mut value = json!({"tool": call.tool, "outcome": call.outcome.as_str(), "waited_on_person": call.waited_on_person});
                if let Some(code) = call.code { value["code"] = code.into(); }
                if let Some(duration) = call.duration_ms { value["duration_ms"] = duration.into(); }
                value
            }).collect::<Vec<_>>();
            let mut value = json!({
                "status": run.status.as_str(), "output": run.output, "calls": calls,
                "warnings": parse(&run.warnings)?, "catalog_digest": run.catalog_digest,
                "duration_ms": run.duration_ms.unwrap_or_else(|| clock.now_ms().saturating_sub(run.admitted_at).max(0))
            });
            let (keyless,person,count): (bool,i64,u64) = conn.query_row("SELECT keyless,person_wait_ms,tool_call_count FROM codemode_runs WHERE run_id=?1",[id],|row| Ok((row.get(0)?,row.get(1)?,crate::store::read_unsigned(row, 2)?)))?;
            value["keyless"] = keyless.into();
            value["person_wait_ms"] = person.into();
            value["call_count"] = count.into();
            let limits: super::admission::Limits = serde_json::from_str(&run.limits)
                .map_err(|e| CoreError::Corrupt(e.to_string()))?;
            let spent = crate::classify_cost::spent(conn, "program", id)?;
            value["budgets"] = json!({"model_cost_usd": {"limit":limits.model_cost_usd,
                "spent":spent,"remaining":limits.model_cost_usd - spent}});
            if super::admission::caller_can_read_on(&run.limits)? {
                value[super::READ_ON] = true.into();
            }
            if let Some(result) = run.value { value["value"] = parse(&result)?; }
            if run.status == Status::Failed
                && run.error.as_ref().is_some_and(|error| error.code == "result_too_large")
                && let Some(head) = run.value_head
            {
                value["value_head"] = head.into();
            }
            if let Some(error) = run.error { value["error"] = json!({"code": error.code, "message": error.message}); }
            if let Some(description) = run.description { value["description"] = description.into(); }
            use rusqlite::OptionalExtension;
            let refusal: Option<(Option<String>,bool)> = conn.query_row("SELECT refusal,refused FROM codemode_scopes WHERE run_id=?1",[id],|row| Ok((row.get(0)?,row.get(1)?))).optional()?;
            if let Some((Some(error),refused)) = refusal {
                let error = parse(&error)?;
                if refused { value["status"] = error["code"].clone(); }
                if let Some(detail) = error.get("detail") { value["detail"] = detail.clone(); }
                value["error"] = error;
            }
            Ok(Some(value))
        })
    }

    /// Only assemble a result after the durable run row says it has ended.
    pub fn terminal_result(&self, id: &str) -> Result<Option<Value>> {
        if self.0.store.read(|conn| store::has_ended(conn, id))? {
            Ok(self
                .result(id)?
                .filter(|result| result["status"] != "running"))
        } else {
            Ok(None)
        }
    }

    /// Sleep on terminal commits, not a polling loop. A caller may leave a
    /// keyed run alive after its foreground wait and collect the late result.
    /// `timeout` counts only the time the computer is awake. That is enough: a
    /// short one ends soon after the computer wakes, and one that outlasts
    /// every program is only a backstop. The program's own driver looks at the
    /// wall clock, and what it stores ends the wait.
    pub fn wait(&self, id: &str, timeout: Duration) -> Result<Option<Value>> {
        let (generation, changed) = &self.0.terminal_changed;
        let deadline = std::time::Instant::now() + timeout;
        loop {
            // Snapshot before reading SQLite so an end during the read cannot
            // be missed. Never hold the signal lock while reading the store.
            let seen = *generation.lock().unwrap();
            if let Some(result) = self.terminal_result(id)? {
                return Ok(Some(result));
            }
            #[cfg(test)]
            {
                let hook = self.0.before_terminal_sleep.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook(id);
                }
            }
            let current = generation.lock().unwrap();
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            if *current != seen {
                continue;
            }
            let (_current, expired) = changed.wait_timeout(current, remaining).unwrap();
            if expired.timed_out() {
                return Ok(None);
            }
        }
    }

    /// Cancellation is serialized with answer recording by the run's driver.
    /// Its acknowledgement follows scope release and the terminal commit.
    pub fn cancel(&self, id: &str) -> Result<Option<Value>> {
        self.cancel_with_started(id, None).map(|(result, _)| result)
    }

    /// Ends a run whose caller's request was cut. A caller that has a reason
    /// sends it as a withdrawal of its own at about the same time, so the run's
    /// open calls are taken back only after a short wait for it.
    pub fn cut(&self, id: &str) -> Result<()> {
        self.end_run(id, Ending::Cut).map(|_| ())
    }

    pub fn cancel_with_started(
        &self,
        id: &str,
        reason: Option<&str>,
    ) -> Result<(Option<Value>, bool)> {
        self.end_run(id, Ending::Cancelled(reason))
            .map(|(result, started, _)| (result, started))
    }

    /// Cancel a run and distinguish this cancellation from a run that ended
    /// before the driver handled it.
    pub fn cancel_run(&self, id: &str) -> Result<bool> {
        let (result, _, cancelled) = self.end_run(id, Ending::Cancelled(None))?;
        if result.is_some_and(|value| value["status"] == "running") {
            return Err(CoreError::Invalid(
                "run is still active after cancel".into(),
            ));
        }
        Ok(cancelled)
    }

    /// Ends one run as [`Self::stop_for_restart`] ends all of them, for a
    /// caller whose request was cut because basal is stopping.
    pub fn interrupt(&self, id: &str) -> Result<()> {
        self.end_run(id, Ending::Restarting).map(|_| ())
    }

    /// The run's result, whether a driver had it, and whether this ended it.
    fn end_run(&self, id: &str, ending: Ending<'_>) -> Result<(Option<Value>, bool, bool)> {
        if self
            .0
            .store
            .read(|conn| store::is_restored_program(conn, id))?
        {
            return Ok((None, false, false));
        }
        let active = self.0.active.lock().unwrap();
        let sender = active.get(id).cloned();
        let started = sender.is_some();
        let mut ended = false;
        if sender.is_none()
            && let Lookup::Found(run) = self.0.store.read(|conn| store::lookup(conn, id))?
            && run.status == Status::Running
        {
            let mut terminal = match ending {
                Ending::Cancelled(_) | Ending::Cut => terminal(Status::Cancelled, None, None),
                Ending::Restarting => restarted(),
            };
            terminal.output = run.output;
            terminal.warnings = run.warnings;
            store_end(&self.0, id, &terminal, None)?;
            ended = true;
        }
        // The stored end keeps `start` from running the program after all.
        // Closing its scope asks core, and every other run needs this lock.
        drop(active);
        if ended {
            release(&self.0, id);
        }
        if let Some(sender) = sender {
            let (tx, rx) = mpsc::sync_channel(1);
            let event = match ending {
                Ending::Cancelled(reason) => Event::Cancel {
                    reason: reason.map(str::to_owned),
                    cut: false,
                    ack: tx,
                },
                Ending::Cut => Event::Cancel {
                    reason: None,
                    cut: true,
                    ack: tx,
                },
                Ending::Restarting => Event::Restart(Some(tx)),
            };
            if sender.send(event).is_ok() {
                match rx.recv() {
                    Ok(result) => ended = result?,
                    Err(_) => {
                        if let Some(value) = self.result(id)?
                            && value["status"] != "running"
                        {
                            return Ok((Some(value), started, false));
                        }
                        return Err(CoreError::Invalid("supervisor lost during cancel".into()));
                    }
                }
            }
        }
        self.result(id).map(|result| (result, started, ended))
    }

    /// A provider may report that a dispatched call is waiting for a person's
    /// approval or decision, then deliver its final answer later as a late result.
    /// Mark that call held: the program's await must remain pending until the
    /// final answer arrives, so the initial held reply does not settle its promise.
    pub fn held(&self, id: &str, position: u64, held: bool) -> Result<()> {
        let sender = self.0.active.lock().unwrap().get(id).cloned();
        if let Some(sender) = sender {
            let (ack, done) = mpsc::sync_channel(1);
            if sender
                .send(Event::Held {
                    position,
                    held,
                    ack,
                })
                .is_ok()
            {
                let _ = done.recv();
            }
        }
        Ok(())
    }

    /// Tells everyone who waits for run `id` that admission stored its end, for
    /// example because core refused its scope. Such a run never had a driver.
    pub fn ended_in_admission(&self, id: &str) -> Result<()> {
        announce_end(&self.0, id)
    }

    // Construction is the only production caller: there can be no live driver
    // yet. There is deliberately no call recovery or re-send, even for queries.
    fn recover(&self) -> Result<()> {
        if !self.0.active.lock().unwrap().is_empty() {
            return Err(CoreError::Invalid("cannot recover live supervisors".into()));
        }
        let runs = self.0.store.read(store::local_running_runs)?;
        for id in &runs {
            let Lookup::Found(run) = self.0.store.read(|conn| store::lookup(conn, id))? else {
                continue;
            };
            let mut terminal = restarted();
            terminal.output = run.output;
            terminal.warnings = run.warnings;
            terminate(&self.0, &run.run_id, None, terminal, None)?;
        }
        // The programs that had ended have nothing left to stop, so their scopes
        // are closed once basal serves. One whose close just failed isn't tried
        // again before the next start. An expired scope isn't among them. Core
        // has ended it already, and one whose close keeps failing (its invoking
        // session is gone) would be retried, and warned about, at every restart.
        let now = self.0.clock.now_ms();
        let mut owed = self.0.store.read(|conn| super::scope::owed(conn, now))?;
        owed.retain(|id| !runs.contains(id));
        *self.0.leftovers.lock().unwrap() = owed.into();
        Ok(())
    }
}

fn parse(text: &str) -> Result<Value> {
    serde_json::from_str(text).map_err(|error| CoreError::Corrupt(error.to_string()))
}

struct Answer {
    call: HostCall,
    result: std::result::Result<Value, WireError>,
    /// Whether a refusal comes from the tool's own result rather than from
    /// sending the call.
    from_tool: bool,
}

/// What the driver knows about its run and the store doesn't yet.
#[derive(Default)]
struct Unsaved {
    calls: Vec<UnsavedCall>,
    /// Whether console output or warnings changed.
    output: bool,
    /// How many tool calls the program has made, if that changed.
    count: Option<u64>,
    /// The run's final person wait, once the run is ending.
    person_wait_ms: Option<i64>,
    /// When the oldest part came in.
    since: Option<Instant>,
}

/// What is known about the price of a call to a priced model tool that ended.
enum Cost {
    /// The call provably never ran, so it costs nothing.
    NeverRan,
    /// The part of the answer that says what the call cost, and the code to
    /// charge it by. Without proof of a price it costs what was reserved.
    Answered(Option<Value>, Option<String>),
}

/// How a call that has a stored start ended.
struct CallEnd {
    outcome: Outcome,
    code: Option<String>,
    /// When the outcome was known, which is before it is written.
    at: i64,
    /// Set for a call to a priced model tool.
    cost: Option<Cost>,
}

impl CallEnd {
    /// Writes the outcome and what the call cost into one transaction, so that
    /// neither is ever stored without the other. A recorded outcome and a
    /// recorded charge both stay as they are.
    fn write(&self, tx: &rusqlite::Transaction<'_>, run_id: &str, position: u64) -> Result<()> {
        match &self.cost {
            None => {}
            Some(Cost::NeverRan) => crate::classify_cost::settle_never_ran(tx, run_id, position)?,
            Some(Cost::Answered(value, code)) => crate::classify_cost::settle(
                tx,
                "program",
                run_id,
                position,
                value.as_ref(),
                code.as_deref(),
            )?,
        }
        store::record_outcome(
            tx,
            run_id,
            position,
            self.outcome,
            self.code.as_deref(),
            self.at,
        )?;
        Ok(())
    }
}

enum UnsavedCall {
    /// A call whose start is stored and that now has an outcome.
    Settled { position: u64, end: CallEnd },
    /// A call that was never sent. It gets its row only now.
    Unsent {
        row: CallRow,
        outcome: Outcome,
        code: Option<String>,
    },
}

/// What the row of a call says before the call is sent or settled.
struct CallRow {
    position: u64,
    tool: String,
    input_bytes: u64,
}

impl CallRow {
    fn of(call: &HostCall) -> Self {
        let CallKind::Tool { name } = &call.kind else {
            unreachable!()
        };
        Self {
            position: call.position,
            tool: name.clone(),
            input_bytes: call.args.as_str().len() as u64,
        }
    }
}

impl Unsaved {
    fn is_empty(&self) -> bool {
        self.calls.is_empty()
            && !self.output
            && self.count.is_none()
            && self.person_wait_ms.is_none()
    }

    /// Starts the clock of [`SAVE_INTERVAL`] unless it runs already.
    fn touch(&mut self) {
        self.since.get_or_insert_with(Instant::now);
    }

    fn call(&mut self, call: UnsavedCall) {
        self.calls.push(call);
        self.touch();
    }

    /// Writes all of it into `tx`. The store's own conditions stay a second
    /// guard: an outcome never replaces a recorded one, and nothing is added
    /// to a run that has ended.
    fn write(&self, tx: &rusqlite::Transaction<'_>, run: &RunRecord) -> Result<()> {
        let id = &run.run_id;
        for call in &self.calls {
            match call {
                UnsavedCall::Settled { position, end } => end.write(tx, id, *position)?,
                UnsavedCall::Unsent { row, outcome, code } => {
                    let start = CallStart::Settled {
                        outcome: *outcome,
                        code: code.as_deref(),
                    };
                    store::insert_call(tx, id, row.position, &row.tool, row.input_bytes, start)?;
                }
            }
        }
        if self.output {
            tx.execute(
                "UPDATE codemode_runs SET output = ?2, warnings = ?3 WHERE run_id = ?1 AND status = 'running'",
                rusqlite::params![id, run.output, run.warnings],
            )?;
        }
        if let Some(count) = self.count {
            tx.execute(
                "UPDATE codemode_runs SET tool_call_count=?2 WHERE run_id=?1 AND status='running'",
                rusqlite::params![id, crate::store::sqlite_integer(count)?],
            )?;
        }
        if let Some(person_wait_ms) = self.person_wait_ms {
            tx.execute(
                "UPDATE codemode_runs SET person_wait_ms=?2 WHERE run_id=?1 AND status='running'",
                rusqlite::params![id, person_wait_ms],
            )?;
        }
        Ok(())
    }
}

struct ProviderWait {
    call: HostCall,
    provider: String,
    deadline_ms: i64,
    recheck_ms: i64,
}

/// A call that passed every check that needs no store. It takes an in-flight
/// slot, but nothing is stored or sent yet.
struct ReadyCall {
    call: HostCall,
    module: String,
    op: String,
    input: Value,
    route: Option<ToolRoute>,
    preset: Option<String>,
    classify_cost: bool,
}

struct InFlightTool {
    provider: String,
    call: HostCall,
    route: Option<ToolRoute>,
}

struct Driver {
    shared: Arc<Shared>,
    run: RunRecord,
    start: Start,
    worker: Option<Box<dyn WorkerChannel>>,
    /// Whether a thread is already getting the worker, from before this driver
    /// existed.
    worker_asked: bool,
    worker_took: Duration,
    starter: Option<thread::JoinHandle<()>>,
    entry: EntryFence,
    events: mpsc::Receiver<Event>,
    event_tx: mpsc::Sender<Event>,
    /// Lets the reader thread read the worker's next frame. One frame at a
    /// time keeps a worker that floods its channel from queueing frames in
    /// memory faster than the driver handles them.
    credit: Option<mpsc::Sender<()>>,
    reader: Option<thread::JoinHandle<()>>,
    /// Frames for the worker, in the order the writer thread writes them;
    /// see [`Driver::write`].
    frames: Option<mpsc::Sender<ParentMessage>>,
    writer: Option<thread::JoinHandle<()>>,
    /// Kept alive for as long as the driver runs; the clock holds it weakly.
    clock_watch: Option<Watcher>,
    /// Set while a clock move is waiting in the event channel, so repeated
    /// moves queue one event rather than one each.
    clock_moved: Arc<AtomicBool>,
    /// Calls waiting for an in-flight slot. Like all calls that wait here,
    /// they have no row; if the run ends first, it stores them as cancelled.
    queue: VecDeque<HostCall>,
    queued_bytes: usize,
    ready: Vec<ReadyCall>,
    /// When the oldest ready call became ready.
    ready_since: Option<Instant>,
    /// The call just taken off `queue` or `provider_waits` and not yet put
    /// anywhere else, so that an end of the run at that moment stores it too.
    placing: Option<CallRow>,
    in_flight: usize,
    flight_positions: BTreeSet<u64>,
    held_positions: BTreeSet<u64>,
    /// Calls waiting for a provider to reconnect
    /// occupy in-flight slots but have no row. They spend wall time, not person time.
    provider_waits: BTreeMap<u64, ProviderWait>,
    tool_calls: BTreeMap<u64, InFlightTool>,
    /// Calls that plugins are asked about, before they go out or after they
    /// were answered. They take no in-flight slot.
    checking: checked_calls::Checking,
    /// The tool, provider code and message of each call that rejected, so a
    /// program ending on an uncaught rejection reports them as plain text.
    rejections: BTreeMap<u64, Rejection>,
    result_shapes: VecDeque<(String, String)>,
    /// Named abilities unwrap their result in the prelude; remember the name
    /// the program used so diagnostics describe the payload it actually saw.
    tool_aliases: BTreeMap<u64, String>,
    /// The reason each provider gave when it held a call. Only the
    /// tool-provider person-wait reasons mean a person must act; see
    /// `waits_on_person`.
    hold_reasons: BTreeMap<u64, held_time::Reason>,
    person_time: held_time::PersonTime,
    late_entries: BTreeSet<held::IntakeIdentity>,
    /// Pending sleeps as (due time on the run's clock, position), earliest
    /// first. The driver's event wait ends at the earliest one.
    sleeps: BTreeSet<(i64, u64)>,
    /// How many sleeps the program has asked for; see [`MAX_SLEEPS`].
    sleep_requests: u64,
    /// Each tool call's 1-based number among the run's tool calls. Sleeps
    /// take positions too, so messages number tool calls from this map
    /// rather than from positions.
    tool_numbers: BTreeMap<u64, u64>,
    blocked: bool,
    person_wait_ms: i64,
    last_tick_ms: i64,
    invocations: u64,
    delivery_order: u64,
    /// The finished program's value, held until a provider has taken the
    /// acknowledgement of a late result. If something else ends the run
    /// meanwhile, the run still ends as completed with this value.
    completion: Option<Terminal>,
    stopping: bool,
    parent_owned_kill: bool,
    output_truncated: bool,
    unsaved: Unsaved,
    identity: Option<subc_protocol::BindIdentity>,
    scope_lost: bool,
}

impl Driver {
    fn new(
        shared: Arc<Shared>,
        run: RunRecord,
        start: Start,
        event_tx: mpsc::Sender<Event>,
        events: mpsc::Receiver<Event>,
    ) -> Self {
        let last_tick_ms = run.admitted_at;
        let entry = EntryFence(Some(start.wall_deadline_ms));
        Self {
            shared,
            run,
            start,
            worker: None,
            worker_asked: false,
            worker_took: Duration::ZERO,
            starter: None,
            entry,
            events,
            event_tx,
            credit: None,
            reader: None,
            frames: None,
            writer: None,
            clock_watch: None,
            clock_moved: Arc::new(AtomicBool::new(false)),
            queue: VecDeque::new(),
            queued_bytes: 0,
            ready: Vec::new(),
            ready_since: None,
            placing: None,
            in_flight: 0,
            flight_positions: BTreeSet::new(),
            held_positions: BTreeSet::new(),
            provider_waits: BTreeMap::new(),
            tool_calls: BTreeMap::new(),
            checking: checked_calls::Checking::default(),
            rejections: BTreeMap::new(),
            result_shapes: VecDeque::new(),
            tool_aliases: BTreeMap::new(),
            hold_reasons: BTreeMap::new(),
            person_time: held_time::PersonTime::default(),
            late_entries: BTreeSet::new(),
            sleeps: BTreeSet::new(),
            sleep_requests: 0,
            tool_numbers: BTreeMap::new(),
            blocked: false,
            person_wait_ms: 0,
            last_tick_ms,
            invocations: 0,
            delivery_order: 0,
            completion: None,
            stopping: false,
            parent_owned_kill: false,
            output_truncated: false,
            unsaved: Unsaved::default(),
            identity: None,
            scope_lost: false,
        }
    }

    fn key(&self) -> String {
        format!("codemode:{}", self.run.run_id)
    }

    fn drive(&mut self) -> Result<()> {
        let identity: Option<String> = self.shared.store.read(|conn| {
            Ok(conn.query_row(
                "SELECT bind_identity FROM codemode_runs WHERE run_id=?1",
                [&self.run.run_id],
                |row| row.get(0),
            )?)
        })?;
        self.identity = identity
            .map(|identity| serde_json::from_str(&identity))
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        self.watch_clock();
        if self.wall()? {
            return Ok(());
        }
        self.shared
            .transport
            .configure_flow(&self.key(), Some(self.start.scope.clone()));
        let scope_events = self.event_tx.clone();
        self.shared.transport.watch_run_scope(
            &self.key(),
            Arc::new(move |code| {
                let _ = scope_events.send(Event::ScopeEnded(code.into()));
            }),
        );
        if !self.worker_asked {
            self.spawn_starter()?;
        }
        while self.worker.is_none() && !self.stopping {
            if self.wall()? {
                break;
            }
            let event = self.next_event();
            self.handle(event)?;
        }
        if self.stopping || self.wall()? {
            return Ok(());
        }
        self.start.times.log(&self.run.run_id, self.worker_took);
        let (tools, diagnostic_only_tools) = self.worker_catalog();
        let request = ActivationRequest {
            activation_id: 1,
            profile: Profile::Codemode,
            tools,
            prelude_hash: self.shared.prelude_hash,
            script: self.run.program.clone(),
            trigger: JsonText::null(),
            self_input: JsonText::new(
                json!({"worker": self.run.agent_id.is_empty(), "diagnostic_only_tools": diagnostic_only_tools})
                    .to_string(),
            )
            .expect("codemode metadata fits in a JSON value"),
            params_input: JsonText::null(),
            budgets: Budgets {
                js_time_micros: 10_000_000,
                memory_bytes: CODEMODE_HEAP_BYTES,
                stack_bytes: 1024 * 1024,
                max_value_bytes: MAX_VALUE_BYTES as u32,
            },
            prefix: Vec::new(),
        };
        self.spawn_writer()?;
        if self.stopping {
            return Ok(());
        }
        self.write(ParentMessage::Activate(Box::new(request)));
        self.spawn_reader()?;
        while !self.stopping {
            if self.wall()? {
                break;
            }
            if self.save_wait().is_some_and(|wait| wait.is_zero()) {
                self.save()?;
            }
            self.wake_sleepers()?;
            self.retry_providers(false)?;
            if self.stopping {
                break;
            }
            self.drain()?;
            if self.stopping {
                break;
            }
            self.give_up_on_people()?;
            if self.stopping {
                break;
            }
            if self.ready_due() {
                self.start_ready()?;
                // A refused call frees its slot for one that waits.
                continue;
            }
            if self.in_flight == 0
                && self.queue.is_empty()
                && self.checking.is_idle()
                && self.shared.custody.is_idle(&self.run.run_id)
                && let Some(terminal) = self.completion.take()
            {
                self.end(terminal)?;
                break;
            }
            let event = self.next_event();
            self.handle(event)?;
        }
        Ok(())
    }

    fn handle(&mut self, event: Option<Event>) -> Result<()> {
        match event {
            // Both loops of `drive` check the wall deadline first.
            None => {}
            Some(Event::ClockMoved) => self.clock_moved.store(false, Ordering::SeqCst),
            Some(Event::Started(Ok(worker), took)) => {
                self.worker = Some(worker);
                self.worker_took = took;
            }
            Some(Event::Started(Err(error), _)) => {
                self.end(failed("worker_lost", error.to_string()))?;
            }
            Some(Event::Cancel { reason, cut, ack }) => {
                self.cancel(reason.as_deref(), cut, ack)?;
            }
            Some(Event::Restart(ack)) => self.restart(ack)?,
            Some(Event::Answer(answer)) => self.answer(answer)?,
            Some(Event::LateAnswer {
                call,
                entry,
                intake,
                ack,
            }) => {
                self.late_answer(call, entry, intake)?;
                // Once this result is acknowledged, the provider may discard it,
                // so it must be on disk first.
                self.save()?;
                let _ = ack.send(());
            }
            #[cfg(test)]
            Some(Event::Save(ack)) => {
                if self.ready.is_empty() {
                    self.save()?;
                } else {
                    self.start_ready()?;
                }
                let _ = ack.send(());
            }
            Some(Event::Checked(done)) => self.checked(*done)?,
            Some(Event::CustodyChanged) => {}
            Some(Event::CatalogChanged) => self.retry_providers(true)?,
            Some(Event::ScopeEnded(code)) => {
                self.scope_lost = true;
                if !self.wall()? {
                    self.end(interrupted(&code, SCOPE_ENDED))?;
                }
            }
            Some(Event::Held {
                position,
                held,
                ack,
            }) => {
                if self.wall()? {
                    let _ = ack.send(());
                    return Ok(());
                }
                self.mark_held(position, held)?;
                if held {
                    self.start_intake(position)?;
                }
                let _ = ack.send(());
            }
            Some(Event::Worker(Ok(message))) => {
                if self.wall()? {
                    return Ok(());
                }
                self.message(message)?;
                if let Some(credit) = &self.credit {
                    let _ = credit.send(());
                }
            }
            Some(Event::Worker(Err(error)) | Event::WriteFailed(error)) => {
                if !self.parent_owned_kill {
                    self.end(failed("worker_lost", error.to_string()))?;
                }
            }
            Some(Event::ReaderPanicked) => {
                return Err(CoreError::Invalid("worker receiver panicked".into()));
            }
            Some(Event::WriterPanicked) => {
                return Err(CoreError::Invalid("worker writer panicked".into()));
            }
        }
        Ok(())
    }

    /// Sleeps until an event, the applicable deadline (the injected wall
    /// deadline, or the person-wait budget while only people are awaited),
    /// the earliest program sleep or provider retry falling due, or the time
    /// to start a ready call or to store what waits in memory, but never longer
    /// than [`LOOK_AGAIN`]. Separate intake workers poll for final replies to
    /// calls already held by a provider.
    fn next_event(&mut self) -> Option<Event> {
        let deadline = if self.person_only() {
            basal_host::run_scope::PERSON_WAIT_MS.saturating_sub(self.person_wait_ms)
        } else {
            self.start
                .wall_deadline_ms
                .saturating_add(self.person_wait_ms)
                .saturating_sub(self.shared.clock.now_ms())
        };
        let sleep = self.sleeps.first().map_or(i64::MAX, |(due, _)| {
            due.saturating_sub(self.shared.clock.now_ms())
        });
        let provider = self
            .provider_waits
            .values()
            .map(|wait| {
                wait.recheck_ms
                    .min(wait.deadline_ms)
                    .saturating_sub(self.shared.clock.now_ms())
            })
            .min()
            .unwrap_or(i64::MAX);
        let remaining = deadline.min(sleep).min(provider);
        // A wait of zero means something is due, but a countdown that reaches
        // zero does not: `wall` decides the deadline after adding the
        // person-wait allowance back, so nothing may actually be due. A
        // zero-length receive returns at once without blocking on the events,
        // so the driver needs this floor to keep waiting either way.
        let wait = Duration::from_millis(remaining.max(1) as u64).min(self.look_again());
        let wait = match self.save_wait() {
            Some(save) => wait.min(save.max(Duration::from_millis(1))),
            None => wait,
        };
        let wait = match self.ready_wait() {
            Some(ready) => wait.min(ready.max(Duration::from_millis(1))),
            None => wait,
        };
        #[cfg(test)]
        {
            let hook = self.shared.before_wait.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(&Parked {
                    wakes: self.shared.wakes.load(Ordering::SeqCst),
                    wait,
                    completion_pending: self.completion.is_some(),
                });
            }
        }
        let event = self.events.recv_timeout(wait).ok();
        #[cfg(test)]
        self.shared.wakes.fetch_add(1, Ordering::SeqCst);
        event
    }

    fn look_again(&self) -> Duration {
        #[cfg(test)]
        if let Some(replaced) = *self.shared.look_again.lock().unwrap() {
            return replaced;
        }
        LOOK_AGAIN
    }

    /// A manual clock does not move with real time, so a driver sleeping
    /// until its deadline must also wake when the clock is moved.
    fn watch_clock(&mut self) {
        let events = self.event_tx.clone();
        let pending = self.clock_moved.clone();
        let watcher: Watcher = Arc::new(move || {
            if !pending.swap(true, Ordering::SeqCst) {
                let _ = events.send(Event::ClockMoved);
            }
        });
        self.shared.clock.watch(&watcher);
        self.clock_watch = Some(watcher);
    }

    /// Asks for the worker on a thread of its own. The pool may take minutes
    /// when all its workers are busy, and meanwhile this run must still answer
    /// a cancel, a restart and its own deadline.
    fn spawn_starter(&mut self) -> Result<()> {
        match starter(&self.shared, &self.run.run_id, self.event_tx.clone()) {
            Ok(handle) => {
                self.starter = Some(handle);
                Ok(())
            }
            Err(error) => self.end(failed("worker_lost", error.to_string())),
        }
    }

    /// Joins the starter, so that a worker it still gets is gone before the
    /// supervisor counts as shut down. The event channel closes first: a
    /// cancel must not wait here for an answer, and a worker already handed
    /// over is dropped with it. A starter from before this driver isn't joined
    /// here, but by the supervisor's shutdown.
    fn stop_starter(&mut self) {
        drop(std::mem::replace(&mut self.events, mpsc::channel().1));
        if let Some(starter) = self.starter.take()
            && starter.join().is_err()
        {
            tracing::error!("codemode worker starter panicked");
        }
    }

    /// Moves the worker's receive side to a thread of its own, which
    /// forwards each frame into the driver's event channel, so the kill never
    /// waits on a blocked receive. Frames to the worker go through the writer
    /// thread (see [`Driver::spawn_writer`]): the driver gives the reader its
    /// next credit without waiting for a worker that has stopped reading its
    /// input until its own output is drained.
    fn spawn_reader(&mut self) -> Result<()> {
        let receiver = self.worker.as_mut().unwrap().receiver();
        let events = self.event_tx.clone();
        let (credit, credits) = mpsc::channel();
        #[cfg(test)]
        let before_exit = self.shared.before_reader_exit.lock().unwrap().clone();
        match thread::Builder::new()
            .name(format!("{}:reader", self.key()))
            .spawn(move || {
                read_worker(receiver, events, credits);
                #[cfg(test)]
                if let Some(hook) = before_exit {
                    hook();
                }
            }) {
            Ok(handle) => {
                self.reader = Some(handle);
                self.credit = Some(credit);
                Ok(())
            }
            Err(error) => self.end(failed("worker_lost", error.to_string())),
        }
    }

    /// Waits for the reader thread once the run has ended. The reader is
    /// blocked either on the worker, which every ending kills, or on its next
    /// credit, whose sender is dropped here.
    fn stop_reader(&mut self) {
        self.credit = None;
        if let Some(reader) = self.reader.take()
            && reader.join().is_err()
        {
            tracing::error!("codemode worker reader panicked");
        }
    }

    /// Moves the worker's send side to a thread of its own. A worker that
    /// stops reading its input while its own output waits to be read makes a
    /// write block until the pipe has room. Writing on the driver would then
    /// stop the driver from giving the reader its next credit, so the output
    /// would never drain, and from checking the deadline, so nothing would
    /// end the run. The driver only queues frames; see [`Driver::write`].
    fn spawn_writer(&mut self) -> Result<()> {
        let Some(writer) = self.worker.as_mut().unwrap().writer() else {
            return self.end(failed(
                "worker_lost",
                "the worker channel cannot split off its send side",
            ));
        };
        let events = self.event_tx.clone();
        let (frames, queued) = mpsc::channel();
        #[cfg(test)]
        let written = {
            let shared = self.shared.clone();
            move || {
                shared.unwritten.fetch_sub(1, Ordering::SeqCst);
            }
        };
        #[cfg(not(test))]
        let written = || {};
        match thread::Builder::new()
            .name(format!("{}:writer", self.key()))
            .spawn(move || write_worker(writer, queued, events, written))
        {
            Ok(handle) => {
                self.writer = Some(handle);
                self.frames = Some(frames);
                Ok(())
            }
            Err(error) => self.end(failed("worker_lost", error.to_string())),
        }
    }

    /// Queues a frame for the writer thread, which writes frames in the
    /// order they were queued, so `delivery_order` matches what the worker
    /// receives. Never blocks.
    ///
    /// The queue is unbounded, but what can enter it is not: one activation,
    /// at most one delivery per tool call, with tool calls capped by the run's
    /// budget (at most 200) and each value capped at `MAX_VALUE_BYTES`, and
    /// one null delivery per sleep, capped at [`MAX_SLEEPS`].
    fn write(&mut self, message: ParentMessage) {
        // The writer stops only after a failed write or a panic, and it
        // reports either one as an event before it stops. That event ends
        // the run, so a frame the stopped writer cannot take needs nothing.
        if let Some(frames) = &self.frames {
            #[cfg(test)]
            self.shared.unwritten.fetch_add(1, Ordering::SeqCst);
            let _ = frames.send(message);
        }
    }

    /// Waits for the writer thread once the run has ended. The writer is
    /// blocked either in a write to the worker, which fails once every
    /// ending has killed the worker, or on its next frame, whose sender is
    /// dropped here.
    fn stop_writer(&mut self) {
        self.frames = None;
        if let Some(writer) = self.writer.take()
            && writer.join().is_err()
        {
            tracing::error!("codemode worker writer panicked");
        }
    }

    fn start_intake(&self, position: u64) -> Result<()> {
        if let Some(tool) = self.tool_calls.get(&position) {
            let provider = self.custody_provider(tool)?;
            self.shared
                .custody
                .ensure_worker(&provider, self.shared.transport.clone())?;
        }
        Ok(())
    }

    fn custody_provider(&self, tool: &InFlightTool) -> Result<String> {
        if tool.route.is_none() {
            return Ok(tool.provider.clone());
        }
        self.shared.store.read(|conn| {
            store::target_provider(conn, &self.run.run_id, tool.call.position)?
                .ok_or_else(|| CoreError::Corrupt("routed call has no durable target".into()))
        })
    }

    fn mark_held(&mut self, position: u64, held: bool) -> Result<()> {
        self.account_time();
        // Only a call that was started and has no answer yet can be held.
        if self.flight_positions.contains(&position) && self.tool_calls.contains_key(&position) {
            if let Some(tool) = self.tool_calls.get(&position) {
                self.shared
                    .custody
                    .mark_held(&tool.provider, &self.run.run_id, position, held);
            }
            if held {
                // Every held call stays in custody until its late result
                // arrives and is recorded as held, which is what lets it be
                // withdrawn. Only a person wait is also listed for the
                // person, recorded as one, and able to stop the wall clock.
                self.held_positions.insert(position);
                self.hold_reasons
                    .entry(position)
                    .or_insert_with(|| held_time::Reason {
                        reason: None,
                        detail: None,
                        since_ms: self.shared.clock.now_ms(),
                    });
                let person = self.waits_on_person(position);
                if let Some(tool) = self.tool_calls.get(&position) {
                    self.shared.custody.mark_person(
                        &tool.provider,
                        &self.run.run_id,
                        position,
                        person,
                    );
                }
                self.shared.store.write(|tx| {
                    tx.execute("UPDATE codemode_calls SET held=1, waited_on_person=MAX(waited_on_person, ?3) WHERE run_id=?1 AND position=?2 AND outcome='pending'", rusqlite::params![self.run.run_id, crate::store::sqlite_integer(position)?, person])?;
                    Ok(())
                })?;
                if !person {
                    self.forget_hold(position);
                    return Ok(());
                }
                if let Some(tool) = self.tool_calls.get(&position)
                    && let CallKind::Tool { name } = &tool.call.kind
                {
                    self.shared
                        .holds
                        .lock()
                        .unwrap()
                        .entry(self.run.run_id.clone())
                        .or_default()
                        .insert(
                            position,
                            Hold {
                                index: self.tool_numbers.get(&position).map_or(position, |n| n - 1),
                                tool: name.clone(),
                                reason: self
                                    .hold_reasons
                                    .get(&position)
                                    .and_then(|r| r.reason.clone()),
                                detail: self
                                    .hold_reasons
                                    .get(&position)
                                    .and_then(|r| r.detail.clone()),
                            },
                        );
                }
            } else {
                self.held_positions.remove(&position);
                self.hold_reasons.remove(&position);
                self.forget_hold(position);
            }
        }
        Ok(())
    }

    /// Whether a held call is waiting on a person. A provider's held reason
    /// decides: the tool-provider contract names the reasons that mean a
    /// person must act (`consent`, `login_handoff`, `login_capture`). Any
    /// other reason, including `running`, is treated as a hold without a
    /// person, so the call spends ordinary wall time. A hold with no
    /// recorded reason is a person wait: `Supervisor::held` marks a person's
    /// approval, and a late result that overtakes its held reply proves a
    /// hold without saying why.
    fn waits_on_person(&self, position: u64) -> bool {
        self.hold_reasons
            .get(&position)
            .and_then(|record| record.reason.as_deref())
            .is_none_or(cortexkit_role_tool_provider::result::is_person_wait)
    }

    fn forget_hold(&self, position: u64) {
        let mut holds = self.shared.holds.lock().unwrap();
        if let Some(run) = holds.get_mut(&self.run.run_id) {
            run.remove(&position);
            if run.is_empty() {
                holds.remove(&self.run.run_id);
            }
        }
    }

    fn custody_scope(&self) -> cortexkit_role_tool_provider::scope::ScopeIdentity {
        let scope = &self.start.scope.selector;
        let owner = match &scope.owner {
            subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
            subc_protocol::Principal::Direct => "direct".into(),
            subc_protocol::Principal::Unverified => "unverified".into(),
        };
        cortexkit_role_tool_provider::scope::ScopeIdentity {
            owner,
            scope_ref: scope.scope_ref.clone(),
            scope_epoch: scope.epoch,
        }
    }

    fn custody_options(&self) -> basal_host::transport::RunToolOptions {
        basal_host::transport::RunToolOptions {
            identity: self.identity.clone().unwrap_or_else(|| {
                subc_protocol::BindIdentity::new("basal", format!("basal:flow:{}", self.key()))
            }),
            reply_timeout: Duration::from_secs(2),
            // Custody requests never carry a preset.
            preset: None,
            routed: false,
        }
    }

    /// Takes back held calls, plus unanswered calls when the caller supplied a
    /// reason: a provider may have opened a card before sending its held reply.
    /// Returns the events read while waiting for the reason of a cut request.
    fn withdraw_held(&mut self, reason: Option<&str>, cut: bool) -> Result<Vec<Event>> {
        if self.scope_lost {
            return Ok(Vec::new());
        }
        let mut queued = Vec::new();
        let mut late_reason = None;
        if cut && !self.tool_calls.is_empty() {
            let until = Instant::now() + CUT_REASON_WAIT;
            while late_reason.is_none()
                && let Ok(event) = self
                    .events
                    .recv_timeout(until.saturating_duration_since(Instant::now()))
            {
                let scope_ended = matches!(event, Event::ScopeEnded(_));
                if let Event::Cancel { reason, .. } = &event {
                    late_reason.clone_from(reason);
                }
                queued.push(event);
                if scope_ended {
                    return Ok(queued);
                }
            }
        }
        let reason = reason.or(late_reason.as_deref());
        let positions = if reason.is_some() {
            self.tool_calls.keys().copied().collect::<Vec<_>>()
        } else {
            self.held_positions.iter().copied().collect()
        };
        let answers = self.withdraw(&positions, reason)?;
        for (position, answer) in answers {
            let Some(tool) = self.tool_calls.get(&position) else {
                continue;
            };
            let (mapped, reported) = match answer {
                held::Withdrawal::NotRun => {
                    let mut mapped = Mapped::never_ran(
                        "withdrawn",
                        "the provider confirmed that the action never started",
                    );
                    if !self.held_positions.contains(&position) {
                        // The journal reserves `withdrawn` for calls with a recorded hold.
                        // Keep the proof in the code and release any cost reservation.
                        mapped.outcome = Outcome::OutcomeUnknown;
                        mapped.code = Some(held::NOT_STARTED.into());
                    }
                    (mapped, None)
                }
                held::Withdrawal::Completed(result) => {
                    let format = self.result_format(&tool.call);
                    let late = held::Late::Reply(held::decode(result, format.as_ref()));
                    map_late(late, Some(tool))
                }
                held::Withdrawal::Unknown(message) => (
                    Mapped::rejected(Outcome::OutcomeUnknown, store::NO_OUTCOME, message),
                    None,
                ),
            };
            let cost = self.priced(&tool.call).then(|| cost_of(&mapped, reported));
            // Nobody has checked this answer, and the run is over; see
            // `end_unchecked`.
            let mapped = if !mapped.never_ran && self.checks_result(&tool.call) {
                Mapped::rejected(
                    Outcome::OutcomeUnknown,
                    store::NO_OUTCOME,
                    "the run ended before the answer was checked",
                )
            } else {
                mapped
            };
            let end = self.call_end(&mapped, cost);
            self.shared
                .store
                .write(|tx| end.write(tx, &self.run.run_id, position))?;
        }
        Ok(queued)
    }

    /// Asks the providers of these held calls to take them back, all at the
    /// same time.
    fn withdraw(
        &self,
        positions: &[u64],
        reason: Option<&str>,
    ) -> Result<Vec<(u64, held::Withdrawal)>> {
        let mut calls = Vec::new();
        for position in positions {
            if let Some(tool) = self.tool_calls.get(position) {
                calls.push((*position, self.custody_provider(tool)?));
            }
        }
        Ok(thread::scope(|threads| {
            let mut pending = Vec::new();
            for (position, module) in calls {
                let transport = self.shared.transport.clone();
                let custody_route = self.key();
                let options = self.custody_options();
                let request = cortexkit_role_tool_provider::withdraw::WithdrawArguments::new(
                    store::call_key(&self.run.run_id, position),
                )
                .with_scope(self.custody_scope());
                pending.push((
                    position,
                    threads.spawn(move || {
                        held::withdraw(
                            transport.as_ref(),
                            &custody_route,
                            &module,
                            request,
                            options,
                            reason,
                        )
                    }),
                ));
            }
            pending
                .into_iter()
                .map(|(position, answer)| {
                    (
                        position,
                        answer
                            .join()
                            .unwrap_or(held::Withdrawal::Unknown("withdrawal worker failed")),
                    )
                })
                .collect()
        }))
    }

    /// Once the run has waited for people as long as it may, takes back the
    /// calls that still wait for one. Each ends as an error the program can
    /// catch, so it keeps what it has done so far and goes on. A call that a
    /// person has to answer after that ends the same way at once.
    ///
    /// The provider's word is needed before the program hears anything: if the
    /// person answered at the last moment, the call may be done.
    fn give_up_on_people(&mut self) -> Result<()> {
        if self.person_wait_ms < basal_host::run_scope::PERSON_WAIT_MS || self.scope_lost {
            return Ok(());
        }
        let positions = self
            .held_positions
            .iter()
            .copied()
            .filter(|position| self.waits_on_person(*position))
            .collect::<Vec<_>>();
        if positions.is_empty() {
            return Ok(());
        }
        for (position, answer) in self.withdraw(&positions, None)? {
            if self.stopping {
                break;
            }
            let Some(tool) = self.tool_calls.get(&position) else {
                continue;
            };
            let call = tool.call.clone();
            let (mapped, reported) = match answer {
                held::Withdrawal::NotRun => (
                    Mapped::never_ran(
                        PERSON_NOT_ANSWERED,
                        "the person hasn't answered yet, and nothing was done; a program may wait for people for 10 minutes altogether, and they are used up; go on without it, or call again later from a new program",
                    ),
                    None,
                ),
                held::Withdrawal::Completed(result) => {
                    let format = self.result_format(&call);
                    let late = held::Late::Reply(held::decode(result, format.as_ref()));
                    if self.checks_result(&call) {
                        self.check_late(call, late)?;
                        continue;
                    }
                    map_late(late, Some(tool))
                }
                held::Withdrawal::Unknown(_) => (
                    Mapped::rejected(
                        Outcome::OutcomeUnknown,
                        Outcome::OutcomeUnknown.as_str(),
                        "the person didn't answer in time, and the tool can't say whether the call was done; a program may wait for people for 10 minutes altogether, and they are used up; look before you call again",
                    ),
                    None,
                ),
            };
            self.settle(&call, mapped, reported)?;
        }
        Ok(())
    }

    fn result_format(
        &self,
        call: &HostCall,
    ) -> Option<cortexkit_role_tool_provider::result::ResultFormat> {
        let CallKind::Tool { name } = &call.kind else {
            return None;
        };
        self.start
            .tools
            .get(name)
            .and_then(|tool| tool.result_format.clone())
    }

    fn answer(&mut self, mut answer: Answer) -> Result<()> {
        if !self.flight_positions.contains(&answer.call.position) {
            return Ok(());
        }
        let checked = self.checks_result(&answer.call);
        let value = match answer.result {
            Ok(value) => value,
            Err(_) if checked => return self.check_refusal(answer),
            Err(_) => return self.settle_answer(answer),
        };
        let format = self.result_format(&answer.call);
        match held::decode(value, format.as_ref()) {
            held::Decoded::Held { reason, detail } => {
                if self.wall()? {
                    return Ok(());
                }
                self.account_time();
                let record = self
                    .hold_reasons
                    .entry(answer.call.position)
                    .or_insert_with(|| held_time::Reason {
                        reason: None,
                        detail: None,
                        since_ms: self.shared.clock.now_ms(),
                    });
                if record.reason.is_none() {
                    record.reason = Some(reason);
                    record.detail = detail;
                }
                self.mark_held(answer.call.position, true)?;
                self.start_intake(answer.call.position)
            }
            reply if checked => self.check_answer(answer.call, reply),
            reply => {
                let held::Reply::Final(result) = reply.into_reply() else {
                    unreachable!("a held reply is handled above")
                };
                answer.result = result;
                answer.from_tool = true;
                self.settle_answer(answer)
            }
        }
    }

    fn late_answer(
        &mut self,
        call: HostCall,
        entry: std::result::Result<
            Box<cortexkit_role_tool_provider::late_results::LateEntry>,
            String,
        >,
        intake: held::IntakeIdentity,
    ) -> Result<()> {
        if !self.late_entries.insert(intake) {
            return Ok(());
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(message) => return self.record_malformed_entry(&message),
        };
        if !self.tool_calls.contains_key(&call.position) {
            return Ok(());
        }
        let settled_at = i64::try_from(entry.settled_at).unwrap_or(i64::MAX);
        let format = self.result_format(&call);
        match held::read_entry(*entry, format.as_ref()) {
            Some(held::Update::Held(held)) => {
                self.mark_held(call.position, true)?;
                self.update_hold_reason(call.position, held.reason, held.detail, settled_at)?;
            }
            Some(held::Update::Malformed(message)) => self.record_malformed_entry(&message)?,
            Some(held::Update::Final(late)) => {
                self.mark_held(call.position, true)?;
                self.account_time();
                if self.waits_on_person(call.position)
                    && let Some(previous) = self.hold_reasons.get_mut(&call.position)
                {
                    // Once the provider settled, any delay reaching this driver
                    // belongs to the wall budget, just as for a running update.
                    let end = settled_at.min(self.last_tick_ms).max(previous.since_ms);
                    self.person_time.revise(call.position, end, false);
                    self.person_wait_ms = self.person_time.total();
                    previous.reason = None;
                }
                self.mark_held(call.position, false)?;
                if self.checks_result(&call) {
                    self.check_late(call, late)?;
                } else {
                    let tool = self.tool_calls.get(&call.position);
                    let (mapped, reported) = map_late(late, tool);
                    self.settle(&call, mapped, reported)?;
                }
            }
            None => {}
        }
        Ok(())
    }

    fn update_hold_reason(
        &mut self,
        position: u64,
        reason: String,
        detail: Option<Value>,
        settled_at: i64,
    ) -> Result<()> {
        self.account_time();
        let now = self.last_tick_ms;
        let Some(previous) = self.hold_reasons.get(&position) else {
            return Ok(());
        };
        // The provider's late-results cursor orders reason changes. Clamp each
        // timestamp to the current hold's start and the local clock so
        // an update cannot refund earlier holds or future time.
        let since_ms = settled_at.min(now).max(previous.since_ms);
        let person = cortexkit_role_tool_provider::result::is_person_wait(&reason);
        self.person_time.revise(position, since_ms, person);
        self.person_wait_ms = self.person_time.total();
        let record = self.hold_reasons.get_mut(&position).unwrap();
        record.reason = Some(reason);
        record.detail = detail;
        self.mark_held(position, true)?;
        // Recovery interrupts runs rather than resuming their calls. It only
        // needs the accrued total and the existing held/waited_on_person bits.
        self.shared.store.write(|tx| {
            tx.execute(
                "UPDATE codemode_runs SET person_wait_ms=?2 WHERE run_id=?1 AND status='running'",
                rusqlite::params![self.run.run_id, self.person_wait_ms],
            )?;
            Ok(())
        })
    }

    fn record_malformed_entry(&mut self, message: &str) -> Result<()> {
        let mut warnings: Vec<Value> = serde_json::from_str(&self.run.warnings)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        if warnings.len() < 256 && self.run.warnings.len() < 65_536 {
            warnings.push(json!({"code":"reply_unreadable","message":format!("skipped malformed late entry: {}", diagnostic_text(message, 1024))}));
            self.run.warnings = serde_json::to_string(&warnings).unwrap();
            self.output_changed();
        }
        Ok(())
    }

    fn settle_answer(&mut self, answer: Answer) -> Result<()> {
        let reported = reported_cost(&answer.result);
        let tool = self.tool_calls.get(&answer.call.position);
        let mapped = map_tool_answer(answer.result, tool, answer.from_tool);
        self.settle(&answer.call, mapped, reported)
    }

    /// Ends a call that is under way with what its answer means. `reported` is
    /// the cost at the top level of that answer.
    fn settle(&mut self, call: &HostCall, mapped: Mapped, reported: Option<Value>) -> Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.shared.before_record.lock().unwrap().as_ref() {
            hook();
        }
        self.account_time();
        if !self.flight_positions.contains(&call.position) {
            return Ok(());
        }
        self.release_flight(call.position);
        let cost = self.priced(call).then(|| cost_of(&mapped, reported));
        self.conclude(call, mapped, cost)
    }

    /// What to store of a call that ends now.
    fn call_end(&self, mapped: &Mapped, cost: Option<Cost>) -> CallEnd {
        CallEnd {
            outcome: mapped.outcome,
            code: mapped.code.clone(),
            at: self.shared.clock.now_ms(),
            cost,
        }
    }

    fn priced(&self, call: &HostCall) -> bool {
        matches!(&call.kind, CallKind::Tool { name }
            if self.start.tools.get(name).is_some_and(|tool| tool.classify_cost))
    }

    /// Takes back the slot of a call that has its answer.
    fn release_flight(&mut self, position: u64) -> Option<InFlightTool> {
        self.in_flight -= 1;
        self.flight_positions.remove(&position);
        self.held_positions.remove(&position);
        self.forget_hold(position);
        self.hold_reasons.remove(&position);
        let tool = self.tool_calls.remove(&position);
        if let Some(tool) = &tool {
            self.shared
                .custody
                .remove(&tool.provider, &self.run.run_id, position);
        }
        tool
    }

    /// Notes the outcome of a call that was sent, and tells the program.
    fn conclude(&mut self, call: &HostCall, mapped: Mapped, cost: Option<Cost>) -> Result<()> {
        // The program gets the answer below, before it is on disk: it can act
        // on it only through another call, and that call's start is never
        // committed before this outcome. If basal dies in between, the call
        // reads as unknown.
        let end = self.call_end(&mapped, cost);
        self.unsaved.call(UnsavedCall::Settled {
            position: call.position,
            end,
        });
        if mapped.scope_loss {
            self.scope_lost = true;
            return self.end(interrupted(
                mapped.code.as_deref().unwrap(),
                &mapped.message,
            ));
        }
        if self.wall()? {
            return Ok(());
        }
        self.deliver(call, mapped)
    }

    fn cancel(
        &mut self,
        reason: Option<&str>,
        cut: bool,
        ack: mpsc::SyncSender<Result<bool>>,
    ) -> Result<()> {
        if self.wall()? {
            let _ = ack.send(Ok(false));
            return Ok(());
        }
        let finished = self.completion.is_some();
        let result = self.end_with_reason(terminal(Status::Cancelled, None, None), reason, cut);
        let failed = result.is_err();
        let _ = ack.send(result.map(|()| !finished));
        if failed {
            return Err(CoreError::Invalid("cancel could not commit".into()));
        }
        Ok(())
    }

    fn restart(&mut self, ack: Option<mpsc::SyncSender<Result<bool>>>) -> Result<()> {
        let result = self.end_for_restart();
        let failed = result.is_err();
        if let Some(ack) = ack {
            let _ = ack.send(result.map(|()| true));
        }
        if failed {
            return Err(CoreError::Invalid("restart could not commit".into()));
        }
        Ok(())
    }

    fn account_time(&mut self) {
        let now = self.shared.clock.now_ms();
        if !self.stopping && self.blocked && self.sleeps.is_empty() && self.in_flight > 0 {
            let people = self
                .held_positions
                .iter()
                .copied()
                .filter(|position| self.waits_on_person(*position))
                .collect();
            // A check is no person, so the time until it answers is the
            // program's.
            let mut flights = self.flight_positions.clone();
            flights.extend(self.checking.positions());
            self.person_time
                .tick(self.last_tick_ms, now, flights, people);
            self.person_wait_ms = self.person_time.total();
        }
        self.last_tick_ms = now;
        self.update_entry_deadline();
    }

    fn update_entry_deadline(&mut self) {
        if let Some(deadline) = self.entry.0.as_mut() {
            *deadline = self
                .start
                .wall_deadline_ms
                .saturating_add(self.person_wait_ms);
        }
    }

    fn wall(&mut self) -> Result<bool> {
        if !self.stopping && self.shared.restarting.load(Ordering::SeqCst) {
            self.end_for_restart()?;
            return Ok(true);
        }
        self.account_time();
        #[cfg(test)]
        if let Some(hook) = self.shared.after_account.lock().unwrap().clone() {
            hook();
        }
        // Judge the deadline at the instant the person-wait allowance was
        // just counted up to, not at a fresh clock reading. Time that passes
        // between the two readings is not yet classified: while every call
        // waits on a person it is person time and extends the deadline, so
        // comparing a later reading with the earlier allowance could end a
        // run that is not over. Time after this instant is judged on the
        // driver's next pass: its event wait never outlasts the deadline, and
        // a manual clock's move wakes it.
        let now = self.last_tick_ms;
        if !self.stopping
            && now
                >= self
                    .start
                    .wall_deadline_ms
                    .saturating_add(self.person_wait_ms)
        {
            self.end(exhausted(Budget::Wall))?;
        }
        Ok(self.stopping)
    }

    /// Whether the blocked program is waiting only on people. A pending sleep is the
    /// program's own wait, so it keeps the time on the wall budget.
    fn person_only(&self) -> bool {
        if !self.sleeps.is_empty() || !self.checking.is_idle() {
            return false;
        }
        let person_holds = self
            .held_positions
            .iter()
            .filter(|position| self.waits_on_person(**position))
            .count();
        self.blocked && self.in_flight > 0 && person_holds == self.in_flight
    }

    /// Starts a program sleep. It is not a tool call: it has no call row and
    /// counts against neither the call budget nor the worker's CPU budget,
    /// only the run's wall time, which `wall` checks before any sleep is
    /// woken, so a sleep running past the deadline ends the run there.
    fn sleep(&mut self, call: HostCall) -> Result<()> {
        let ms = serde_json::from_str::<Value>(call.args.as_str())
            .ok()
            .and_then(|value| value.as_u64())
            .filter(|ms| *ms <= MAX_SLEEP_MS);
        let Some(ms) = ms else {
            return self.end(failed(
                "profile_violation",
                format!("sleep takes an integer from 0 to {MAX_SLEEP_MS} milliseconds"),
            ));
        };
        self.sleep_requests += 1;
        if self.sleep_requests > MAX_SLEEPS {
            return self.end(failed(
                "profile_violation",
                "this program asked to sleep more than 10,000 times; the limit is 10,000 per run",
            ));
        }
        let due = self.shared.clock.now_ms().saturating_add(ms as i64);
        self.sleeps.insert((due, call.position));
        Ok(())
    }

    /// Completes every sleep whose time has come, earliest first.
    fn wake_sleepers(&mut self) -> Result<()> {
        let now = self.shared.clock.now_ms();
        while let Some(&(due, position)) = self.sleeps.first() {
            if due > now || self.stopping {
                break;
            }
            self.sleeps.pop_first();
            self.blocked = false;
            self.delivery_order += 1;
            let delivery_order = self.delivery_order;
            self.write(ParentMessage::Deliver(Delivery {
                position,
                settlement: Settlement::Fulfilled,
                value: JsonText::null(),
                delivery_order,
            }));
        }
        Ok(())
    }

    fn message(&mut self, message: WorkerMessage) -> Result<()> {
        self.blocked = matches!(message, WorkerMessage::Blocked { .. });
        #[cfg(test)]
        if self.blocked {
            self.shared.waiting_reports.fetch_add(1, Ordering::SeqCst);
        }
        match message {
            WorkerMessage::Warning { message } => {
                let mut warnings: Vec<Value> = serde_json::from_str(&self.run.warnings)
                    .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                if warnings.len() < 256 && self.run.warnings.len() < 65_536 {
                    warnings.push(json!({"code":"unhandled_rejection","message":message}));
                    self.run.warnings = serde_json::to_string(&warnings).unwrap();
                    self.output_changed();
                }
                Ok(())
            }
            WorkerMessage::Console { line } => self.console(line),
            WorkerMessage::HostCall(call) if self.completion.is_none() => self.call(call),
            WorkerMessage::HostCall(_) => {
                // Such a worker's value can't be trusted either.
                self.completion = None;
                self.end(failed(
                    "engine_error",
                    "worker called after reporting completion",
                ))
            }
            WorkerMessage::Blocked { .. } => {
                #[cfg(test)]
                if let Some(hook) = self.shared.after_block.lock().unwrap().clone() {
                    hook();
                }
                // Keep this worker alive until a provider reply can settle its promises.
                Ok(())
            }
            WorkerMessage::Finished {
                activation_id: 1,
                mut result,
            } => {
                if let ActivationResult::Failed(Failure::Script { message }) = &mut result {
                    self.hint_for_original_name(message);
                }
                if let ActivationResult::Failed(Failure::ResultTooLarge { bytes, cap }) = &result {
                    // `end` stores this list with the terminal status.
                    let mut warnings: Vec<Value> = serde_json::from_str(&self.run.warnings)
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                    warnings.push(result_not_kept(*bytes, *cap));
                    self.run.warnings = serde_json::to_string(&warnings).unwrap();
                }
                let terminal = activation_end(result, &self.rejections, &self.result_shapes);
                if terminal.status == Status::Completed {
                    self.completion = Some(terminal);
                    #[cfg(any(test, feature = "test-support"))]
                    self.shared.value_held.store(true, Ordering::SeqCst);
                    Ok(())
                } else {
                    self.end(terminal)
                }
            }
            _ => {
                self.completion = None;
                self.end(failed("engine_error", "unexpected worker frame"))
            }
        }
    }

    fn asks_a_person(&self, tool: &super::admission::Tool) -> bool {
        self.start
            .checks
            .as_ref()
            .is_some_and(|checks| checks.plan.asks_a_person(&tool.op))
    }

    fn worker_catalog(&self) -> (Vec<String>, usize) {
        let mut usable = Vec::new();
        let mut diagnostic_only = Vec::new();
        for (name, tool) in &self.start.tools {
            if self.asks_a_person(tool) {
                diagnostic_only.push(name.clone());
            } else {
                usable.push(name.clone());
            }
        }
        let abilities = self.start.abilities.worker_names();
        if self
            .start
            .tools
            .get(super::abilities::TOOL)
            .is_some_and(|tool| self.asks_a_person(tool))
        {
            diagnostic_only.extend(abilities);
        } else {
            usable.extend(abilities);
        }
        // The prelude hides this suffix from discovery. Calls by exact name
        // still reach the parent on the usual path for their typed refusal.
        diagnostic_only.extend(self.start.unavailable.keys().cloned());
        let count = diagnostic_only.len();
        usable.extend(diagnostic_only);
        (usable, count)
    }

    fn hint_for_original_name(&self, message: &mut String) {
        let Some((original, rest)) = message
            .strip_prefix("TypeError: tools.")
            .and_then(|error| error.split_once(" is not available in this codemode run."))
        else {
            return;
        };
        let name = super::names::program_name(original);
        let end = message.len() - rest.len();
        // Suggest a replacement only for the exact provider spelling, not
        // for every alternate spelling that maps to the same program name.
        if self
            .start
            .tools
            .get(name.as_ref())
            .filter(|tool| !self.asks_a_person(tool))
            .and_then(|tool| tool.original_name.as_deref())
            == Some(original)
        {
            message.insert_str(end, &format!(" Use tools.{name} instead."));
        } else if let Some(reason) = self.start.removed.get(name.as_ref()) {
            // Quote the reason as data so it cannot impersonate the worker's
            // available-tools list or the surrounding diagnostic.
            let quoted = serde_json::to_string(reason).expect("a string encodes as JSON");
            message.insert_str(end, &format!(" Provider note: {quoted}"));
        }
    }

    fn console(&mut self, line: String) -> Result<()> {
        if self.output_truncated {
            return Ok(());
        }
        if self.run.output.len().saturating_add(line.len())
            <= self.start.limits.output_bytes as usize
        {
            self.run.output.push_str(&line);
        } else {
            self.output_truncated = true;
            // Appended, so warnings recorded earlier (such as tools dropped
            // at admission) stay in the result.
            let mut warnings: Vec<Value> = serde_json::from_str(&self.run.warnings)
                .map_err(|e| CoreError::Corrupt(e.to_string()))?;
            warnings.push(json!({"code":"output_truncated", "message":"console output exceeded the byte limit"}));
            self.run.warnings = serde_json::to_string(&warnings).unwrap();
        }
        self.output_changed();
        Ok(())
    }

    fn output_changed(&mut self) {
        self.unsaved.output = true;
        self.unsaved.touch();
    }

    /// Commits what waits in memory, if anything does.
    fn save(&mut self) -> Result<()> {
        if self.unsaved.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        if let Some(hook) = self.shared.before_save.lock().unwrap().clone() {
            hook();
        }
        self.shared
            .store
            .write(|tx| self.unsaved.write(tx, &self.run))?;
        self.unsaved = Unsaved::default();
        Ok(())
    }

    /// How long what waits in memory may stay there, or nothing when the store
    /// has all of it.
    fn save_wait(&self) -> Option<Duration> {
        #[cfg(not(test))]
        let interval = SAVE_INTERVAL;
        #[cfg(test)]
        let interval = self
            .shared
            .save_interval
            .lock()
            .unwrap()
            .unwrap_or(SAVE_INTERVAL);
        self.unsaved
            .since
            .map(|since| interval.saturating_sub(since.elapsed()))
    }

    fn call(&mut self, mut call: HostCall) -> Result<()> {
        if call.kind.is_sleep() {
            return self.sleep(call);
        }
        let CallKind::Tool { name } = &call.kind else {
            return self.end(failed(
                "profile_violation",
                "codemode accepts only tool calls",
            ));
        };
        // A position names the call's row, which may be written only later, so
        // a worker's bad one has to be found here.
        crate::store::sqlite_integer(call.position)?;
        if self.tool_numbers.contains_key(&call.position) {
            return Err(CoreError::Invalid(format!(
                "the worker used call position {} twice",
                call.position
            )));
        }
        self.invocations += 1;
        self.tool_numbers.insert(call.position, self.invocations);
        self.unsaved.count = Some(self.invocations);
        self.unsaved.touch();
        if self.invocations > self.start.limits.tool_calls {
            return self.end(exhausted(Budget::ToolCalls));
        }
        // Resolve aliases before validation or recording so they follow the
        // same path as a direct ability_use call, even when waiting on approval.
        if let Some((ability, action)) = self.start.abilities.operation(name) {
            self.tool_aliases.insert(call.position, name.clone());
            call.kind = CallKind::Tool {
                name: super::abilities::TOOL.into(),
            };
            let input = match serde_json::from_str::<Value>(call.args.as_str()) {
                Ok(input) => input,
                Err(error) => {
                    let message = if too_deep(&error) {
                        INPUT_TOO_DEEP
                    } else {
                        "ability input must be JSON"
                    };
                    return self.refuse(call, Outcome::Refused, "invalid_input", message, true);
                }
            };
            let Ok(args) = JsonText::new(
                json!({"ability": ability, "action": action, "input": input}).to_string(),
            ) else {
                return self.refuse(
                    call,
                    Outcome::Refused,
                    "invalid_input",
                    "ability arguments exceed the 1 MiB value limit",
                    true,
                );
            };
            call.args = args;
        }
        let CallKind::Tool { name } = &call.kind else {
            unreachable!()
        };
        if let Some(dropped) = self.start.unavailable.get(name) {
            // The daemon refused the provider for this run when the run
            // started, or core left the tool out of it: the program sees that
            // refusal with its own code and message, as it would from a call
            // the provider refused.
            if let Some(refusal) = &dropped.refusal {
                let mut mapped =
                    Mapped::rejected(Outcome::Refused, &refusal.code, &refusal.message);
                mapped.detail = Some(json!({"module":dropped.module}));
                self.never_sent(&call, &mapped);
                return self.deliver(&call, mapped);
            }
            let mut mapped = Mapped::rejected(
                Outcome::ToolUnavailable,
                "tool_unavailable",
                &dropped.message,
            );
            mapped.detail = Some(json!({"reason":dropped.reason,"module":dropped.module}));
            self.never_sent(&call, &mapped);
            return self.deliver(&call, mapped);
        }
        let Some(tool) = self.start.tools.get(name) else {
            let message = format!("{name} was not admitted for this program");
            return self.refuse(call, Outcome::Refused, "unknown_tool", &message, true);
        };
        if self.asks_a_person(tool) {
            let message = format!(
                "{name} isn't available in programs: a module asks a person to approve this tool's calls, and a program can't wait for that."
            );
            let code = checked_calls::NEEDS_APPROVAL;
            return self.refuse(call, Outcome::Refused, code, &message, true);
        }
        let input: Value = match serde_json::from_str(call.args.as_str()) {
            Ok(value) => value,
            Err(error) => {
                let problem = if too_deep(&error) {
                    INPUT_TOO_DEEP
                } else {
                    "arguments are not valid JSON"
                };
                let mapped = invalid_input(name, &tool.input_schema, Err(problem));
                return self.refuse_input(call, mapped);
            }
        };
        let (_, mut input, _) = match tool.dispatch(input) {
            Ok(dispatch) => dispatch,
            Err(message) => {
                return self.refuse(call, Outcome::Refused, "invalid_input", &message, true);
            }
        };
        if tool.classify_cost && input.is_object() && input.get("max_cost_usd").is_none() {
            input["max_cost_usd"] = 0.into();
        }
        if !tool.input_schema.is_valid(&input) {
            let mapped = invalid_input(name, &tool.input_schema, Ok(&input));
            return self.refuse_input(call, mapped);
        }
        if self.in_flight >= IN_FLIGHT || !self.queue.is_empty() {
            if self.queued_bytes.saturating_add(call.args.as_str().len()) > QUEUED_BYTES {
                return self.queue_full(call);
            }
            self.queued_bytes += call.args.as_str().len();
            self.queue.push_back(call);
            Ok(())
        } else {
            self.dispatch(call, None)
        }
    }

    fn queue_full(&mut self, call: HostCall) -> Result<()> {
        self.refuse(
            call,
            Outcome::Refused,
            "queue_full",
            "the program's queued tool arguments exceed the queue byte limit",
            false,
        )
    }

    /// Notes the outcome of a call that is never sent.
    fn never_sent(&mut self, call: &HostCall, mapped: &Mapped) {
        self.placing = None;
        self.unsaved.call(UnsavedCall::Unsent {
            row: CallRow::of(call),
            outcome: mapped.outcome,
            code: mapped.code.clone(),
        });
    }

    fn refuse(
        &mut self,
        call: HostCall,
        outcome: Outcome,
        code: &str,
        message: &str,
        row: bool,
    ) -> Result<()> {
        let mapped = Mapped::rejected(outcome, code, message);
        if row {
            self.never_sent(&call, &mapped);
        }
        self.deliver(&call, mapped)
    }

    fn refuse_input(&mut self, call: HostCall, mapped: Mapped) -> Result<()> {
        self.never_sent(&call, &mapped);
        self.deliver(&call, mapped)
    }

    fn unavailable(&mut self, call: HostCall, module: &str, removed: bool) -> Result<()> {
        let CallKind::Tool { name } = &call.kind else {
            unreachable!()
        };
        let message = if removed {
            format!("{name} is no longer declared by module {module}")
        } else {
            format!("{module} is restarting or not connected; retry shortly")
        };
        let mut mapped = Mapped::rejected(Outcome::ToolUnavailable, "tool_unavailable", &message);
        mapped.detail = Some(json!({
            "reason": if removed { "tool_removed" } else { "provider_unavailable" },
            "module": module,
            "retryable": !removed,
        }));
        self.never_sent(&call, &mapped);
        self.deliver(&call, mapped)
    }

    fn retry_providers(&mut self, catalog_changed: bool) -> Result<()> {
        if self.provider_waits.is_empty() || self.wall()? {
            return Ok(());
        }
        let now = self.shared.clock.now_ms();
        let due: Vec<_> = self
            .provider_waits
            .iter()
            .filter_map(|(position, wait)| {
                (catalog_changed || now >= wait.recheck_ms || now >= wait.deadline_ms)
                    .then_some(*position)
            })
            .collect();
        for position in due {
            if self.wall()? {
                break;
            }
            let wait = &self.provider_waits[&position];
            // Keep the original bound even if the catalog disappears again
            // between the notification and the dispatch check.
            self.dispatch(wait.call.clone(), Some(wait.deadline_ms))?;
        }
        Ok(())
    }

    fn release_provider_wait(&mut self, position: u64) {
        if self.provider_waits.remove(&position).is_some() {
            self.in_flight -= 1;
            self.flight_positions.remove(&position);
        }
    }

    /// Checks everything that decides whether a call may go and that needs no
    /// store, and makes it ready.
    fn dispatch(&mut self, call: HostCall, provider_deadline: Option<i64>) -> Result<()> {
        if self.wall()? {
            return Ok(());
        }
        let CallKind::Tool { name } = &call.kind else {
            unreachable!()
        };
        let tool = &self.start.tools[name];
        let (module, input, tool_route) = tool
            .dispatch(serde_json::from_str(call.args.as_str()).expect("validated input"))
            .expect("validated route");
        let routed = tool_route.is_some();
        let op = tool.op.clone();
        let classify_cost = tool.classify_cost;
        let preset = self.start.presets.get(&tool.module).cloned();
        let now = self.shared.clock.now_ms();
        if provider_deadline.is_some_and(|deadline| now >= deadline) {
            self.release_provider_wait(call.position);
            return self.unavailable(call, &module, false);
        }
        // A fresh look at the provider before every call. The transport's
        // shared catalog copy answers it without a read while it is current.
        // A federated target can be absent from the daemon's local catalog.
        // Let the daemon decide if it can open a route on this run's scope.
        let declaration = if routed && is_remote(&module) {
            Some(true)
        } else {
            self.shared
                .transport
                .catalog_snapshot()
                .ok()
                .and_then(|catalog| live_declaration(&catalog, &module, &op))
        };
        if self.wall()? {
            return Ok(());
        }
        if provider_deadline.is_some_and(|deadline| self.shared.clock.now_ms() >= deadline) {
            self.release_provider_wait(call.position);
            return self.unavailable(call, &module, false);
        }
        if declaration.is_none() {
            let deadline_ms = provider_deadline
                .unwrap_or_else(|| now.saturating_add(PROVIDER_HOLD_MS))
                .min(self.run.deadline_ms);
            if provider_deadline.is_none() {
                self.in_flight += 1;
                self.flight_positions.insert(call.position);
            }
            self.placing = None;
            self.provider_waits.insert(
                call.position,
                ProviderWait {
                    call,
                    provider: module,
                    deadline_ms,
                    recheck_ms: self
                        .shared
                        .clock
                        .now_ms()
                        .saturating_add(PROVIDER_RECHECK_MS),
                },
            );
            return Ok(());
        }
        if self.provider_waits.contains_key(&call.position) {
            self.release_provider_wait(call.position);
            self.placing = Some(CallRow::of(&call));
        }
        if declaration == Some(false) {
            return self.unavailable(call, &module, true);
        }
        if let Err(error) = self
            .shared
            .transport
            .provider_ready(&self.key(), &module, &op)
        {
            return self.refuse(
                call,
                Outcome::ToolUnavailable,
                "tool_unavailable",
                error.message(),
                true,
            );
        }
        if self.wall()? {
            return Ok(());
        }
        self.check_or_place(ReadyCall {
            call,
            module,
            op,
            input,
            route: tool_route,
            preset,
            classify_cost,
        })
    }

    /// Gives a call its in-flight slot. It goes out with the next start.
    fn place(&mut self, ready: ReadyCall) {
        self.placing = None;
        self.in_flight += 1;
        self.flight_positions.insert(ready.call.position);
        self.ready_since.get_or_insert_with(Instant::now);
        self.ready.push(ready);
    }

    /// How long the ready calls still wait for others, or nothing without a
    /// ready call.
    fn ready_wait(&self) -> Option<Duration> {
        #[cfg(not(test))]
        let delay = START_DELAY;
        #[cfg(test)]
        let delay = self
            .shared
            .start_delay
            .lock()
            .unwrap()
            .unwrap_or(START_DELAY);
        self.ready_since
            .map(|since| delay.saturating_sub(since.elapsed()))
    }

    /// Whether the ready calls go now: the program waits or has finished, so
    /// no more calls can join them, or they fill all slots, or the oldest has
    /// waited long enough.
    fn ready_due(&self) -> bool {
        self.ready_wait().is_some_and(|wait| {
            self.blocked
                || self.completion.is_some()
                || self.ready.len() >= IN_FLIGHT
                || wait.is_zero()
        })
    }

    /// Commits the start of every ready call, after everything the program
    /// may have learned before it made them, and then sends them. A start is
    /// on disk before its request leaves, so a call without one was never
    /// sent.
    fn start_ready(&mut self) -> Result<()> {
        if self.wall()? {
            return Ok(());
        }
        #[cfg(test)]
        if let Some(hook) = self.shared.before_save.lock().unwrap().clone() {
            hook();
        }
        let mut ready = std::mem::take(&mut self.ready);
        // Calls reserve money in the order the program made them, and one that
        // waited for its provider may have become ready after a later one.
        ready.sort_by_key(|ready| ready.call.position);
        let started = self.shared.store.write(|tx| {
            self.unsaved.write(tx, &self.run)?;
            let now = self.shared.clock.now_ms();
            if !self.entry.permits(now) {
                return Ok(None);
            }
            ready
                .iter()
                .map(|ready| self.record_start(tx, ready, now))
                .collect::<Result<Vec<_>>>()
                .map(Some)
        });
        let started = match started {
            Ok(Some(started)) => started,
            // The deadline passed while the driver waited for the writer. Its
            // next step ends the run, or moves the deadline by a person's time.
            Ok(None) => {
                self.unsaved = Unsaved::default();
                self.ready = ready;
                return Ok(());
            }
            Err(error) => {
                self.ready = ready;
                return Err(error);
            }
        };
        self.unsaved = Unsaved::default();
        self.ready_since = None;
        let mut refused = Vec::new();
        let mut lost = None;
        for (ready, started) in ready.into_iter().zip(started) {
            let position = ready.call.position;
            match started {
                Err(mapped) => refused.push((ready.call, mapped)),
                Ok(input) => {
                    if lost.is_none() {
                        lost = self.send(ready, input).err();
                    }
                    if lost.is_some() {
                        self.not_sent_after_start(position);
                    }
                }
            }
        }
        if let Some(error) = lost {
            return self.end(failed("worker_lost", error.to_string()));
        }
        for (call, mapped) in refused {
            self.in_flight -= 1;
            self.flight_positions.remove(&call.position);
            self.deliver(&call, mapped)?;
        }
        Ok(())
    }

    /// Records one call's start and reserves its money. Answers the arguments
    /// to send if the reservation changed them. A call that gets no money is
    /// recorded as refused instead, which doesn't touch the others.
    fn record_start(
        &self,
        tx: &rusqlite::Transaction<'_>,
        ready: &ReadyCall,
        now: i64,
    ) -> Result<std::result::Result<Option<Value>, Mapped>> {
        let id = &self.run.run_id;
        let row = CallRow::of(&ready.call);
        let mut priced = None;
        if ready.classify_cost {
            let mut input = ready.input.clone();
            if let Err(error) = crate::classify_cost::reserve(
                tx,
                id,
                row.position,
                now,
                self.start.limits.model_cost_usd,
                &mut input,
            )? {
                let mut mapped = map_answer(Err(error));
                // The store keeps `error` for calls that were sent.
                mapped.outcome = Outcome::Refused;
                let start = CallStart::Settled {
                    outcome: mapped.outcome,
                    code: mapped.code.as_deref(),
                };
                store::insert_call(tx, id, row.position, &row.tool, row.input_bytes, start)?;
                return Ok(Err(mapped));
            }
            priced = Some(input);
        }
        let target = ready.route.is_some().then_some(ready.module.as_str());
        if !store::start_call(
            tx,
            id,
            row.position,
            &row.tool,
            row.input_bytes,
            now,
            target,
        )? {
            return Err(CoreError::Invalid(
                "the run ended before its call could start".into(),
            ));
        }
        Ok(Ok(priced))
    }

    /// Sends a call whose start is committed, on a thread of its own.
    fn send(&mut self, ready: ReadyCall, priced: Option<Value>) -> std::io::Result<()> {
        let ReadyCall {
            call,
            module,
            op,
            input,
            route: tool_route,
            preset,
            classify_cost: _,
        } = ready;
        let input = priced.unwrap_or(input);
        let key = store::call_key(&self.run.run_id, call.position);
        let route = self.key();
        let transport = self.shared.transport.clone();
        let options = basal_host::transport::RunToolOptions {
            identity: self.identity.clone().unwrap_or_else(|| {
                subc_protocol::BindIdentity::new("basal", format!("basal:flow:{}", self.key()))
            }),
            preset,
            routed: tool_route.is_some(),
            // The ck-basal process supervises the separate ck-basal-worker and
            // enforces 30 minutes of wall time, excluding person waits. A person
            // wait means the worker is blocked and every in-flight provider call
            // awaits a person's approval or decision; these intervals have one
            // cumulative 10-minute cap. The supervisor closes the scope at the
            // first cap, so a slow RPC can wait up to the fixed scope expiry
            // without giving the program more execution time.
            reply_timeout: Duration::from_millis(
                self.run
                    .deadline_ms
                    .saturating_sub(self.shared.clock.now_ms())
                    .max(1) as u64,
            ),
        };
        let events = self.event_tx.clone();
        #[cfg(test)]
        let before_send = self.shared.before_send.lock().unwrap().clone();
        self.shared.custody.register(
            &module,
            held::Target {
                run: self.run.run_id.clone(),
                scope: self.custody_scope(),
                call: call.clone(),
                events: events.clone(),
                options: options.clone(),
                held: false,
                person: false,
            },
        );
        self.tool_calls.insert(
            call.position,
            InFlightTool {
                provider: module.clone(),
                call: call.clone(),
                route: tool_route,
            },
        );
        thread::Builder::new()
            .name(format!("{route}:tool"))
            .spawn(move || {
                #[cfg(test)]
                if let Some(hook) = before_send {
                    hook();
                }
                let result = transport.tool_for_run(&route, &module, &op, input, &key, &options);
                let _ = events.send(Event::Answer(Answer {
                    call,
                    result,
                    from_tool: false,
                }));
            })
            .map(|_| ())
    }

    /// Notes that a call with a committed start was not sent after all,
    /// because no thread could be started for it.
    fn not_sent_after_start(&mut self, position: u64) {
        self.tool_calls.remove(&position);
        self.unsaved.call(UnsavedCall::Settled {
            position,
            end: CallEnd {
                outcome: Outcome::ToolUnavailable,
                code: Some("tool_unavailable".into()),
                at: self.shared.clock.now_ms(),
                cost: Some(Cost::NeverRan),
            },
        });
    }

    fn drain(&mut self) -> Result<()> {
        while self.in_flight < IN_FLIGHT
            && let Some(ready) = self.checking.next_passed()
        {
            self.place(ready);
        }
        while self.in_flight < IN_FLIGHT && !self.queue.is_empty() {
            if self.wall()? {
                break;
            }
            let call = self.queue.pop_front().unwrap();
            self.queued_bytes -= call.args.as_str().len();
            self.placing = Some(CallRow::of(&call));
            self.dispatch(call, None)?;
        }
        Ok(())
    }

    fn deliver(&mut self, call: &HostCall, mapped: Mapped) -> Result<()> {
        self.blocked = false;
        let CallKind::Tool { name } = &call.kind else {
            unreachable!()
        };
        let alias = self.tool_aliases.remove(&call.position);
        let (settlement, value) = if mapped.outcome == Outcome::Ok {
            let value = mapped.value.unwrap();
            if let Ok(result) = serde_json::from_str::<Value>(value.as_str()) {
                let tool = alias.as_ref().unwrap_or(name);
                let mut shape = String::new();
                if alias.is_some() && result.get("result").is_none() {
                    shape.push_str("undefined");
                } else {
                    let result = if alias.is_some() {
                        &result["result"]
                    } else {
                        &result
                    };
                    result_shape(&mut shape, result, 2);
                }
                self.result_shapes.retain(|(previous, _)| previous != tool);
                self.result_shapes.truncate(2);
                self.result_shapes.push_front((tool.clone(), shape));
            }
            (Settlement::Fulfilled, value)
        } else {
            let mut rejection = json!({
                "code":mapped.code, "tool":name, "outcome":mapped.outcome.as_str(),
                "message":mapped.message
            });
            self.rejections.insert(
                call.position,
                Rejection {
                    code: mapped.code.clone().unwrap_or_else(|| "tool_error".into()),
                    message: rejection_message(
                        name,
                        self.tool_numbers
                            .get(&call.position)
                            .copied()
                            .unwrap_or(call.position + 1),
                        &mapped.message,
                        mapped.reason.as_deref(),
                    ),
                },
            );
            if let Some(reason) = mapped.reason {
                rejection["reason"] = json!(reason);
            }
            if let Some(detail) = mapped.detail {
                if let Some(budget) = detail.get("budget") {
                    rejection["budget"] = budget.clone();
                }
                rejection["detail"] = detail;
            }
            let value = basal_host::tool_reply::refusal_text(&mut rejection)
                .or_else(|_| JsonText::new(small_rejection(rejection).to_string()))
                .map_err(|error| CoreError::Invalid(error.to_string()))?;
            (Settlement::Rejected, value)
        };
        self.delivery_order += 1;
        let delivery_order = self.delivery_order;
        self.write(ParentMessage::Deliver(Delivery {
            position: call.position,
            settlement,
            value,
            delivery_order,
        }));
        Ok(())
    }

    /// Takes away the run's permission to send, and its part in custody.
    fn revoke(&mut self) {
        self.entry.0 = None;
        self.checking.stop();
        self.shared.custody.end(&self.run.run_id);
        self.shared.holds.lock().unwrap().remove(&self.run.run_id);
        self.account_time();
        self.stopping = true;
    }

    /// Notes every call that still waits in memory as cancelled. None of them
    /// was sent.
    fn cancel_unsent(&mut self) {
        let ready = std::mem::take(&mut self.ready);
        self.ready_since = None;
        let waits = std::mem::take(&mut self.provider_waits);
        let rows = self
            .placing
            .take()
            .into_iter()
            .chain(ready.iter().map(|ready| CallRow::of(&ready.call)))
            .chain(
                self.checking
                    .take_unsent()
                    .map(|ready| CallRow::of(&ready.call)),
            )
            .chain(self.queue.drain(..).map(|call| CallRow::of(&call)))
            .chain(waits.values().map(|wait| CallRow::of(&wait.call)));
        for row in rows {
            self.unsaved.call(UnsavedCall::Unsent {
                row,
                outcome: Outcome::Cancelled,
                code: None,
            });
        }
    }

    /// Ends the run because basal is stopping. The connection may be closing,
    /// and waiting for it would hold up the whole process, so the end is
    /// stored before anything is sent.
    fn end_for_restart(&mut self) -> Result<()> {
        self.revoke();
        self.cancel_unsent();
        self.end_unchecked();
        let terminal = self.completion.take().unwrap_or_else(restarted);
        self.end_before_release(terminal)
    }

    /// Kills the worker, stores the end with everything still in memory in one
    /// commit, and answers whoever waits for the run. Only then is its scope
    /// closed. If that fails, the next start repeats it.
    fn end_before_release(&mut self, mut terminal: Terminal) -> Result<()> {
        self.parent_owned_kill = true;
        if let Some(worker) = self.worker.as_deref_mut() {
            worker.kill();
        }
        terminal.output = self.run.output.clone();
        terminal.warnings = self.run.warnings.clone();
        self.unsaved.person_wait_ms = Some(self.person_wait_ms);
        let ended = store_end(
            &self.shared,
            &self.run.run_id,
            &terminal,
            Some(&|tx| self.unsaved.write(tx, &self.run)),
        );
        self.unsaved = Unsaved::default();
        release(&self.shared, &self.run.run_id);
        ended
    }

    /// Ends the run as `terminal` says, or as completed if the program had
    /// already finished.
    fn end(&mut self, terminal: Terminal) -> Result<()> {
        self.end_with_reason(terminal, None, false)
    }

    fn end_with_reason(
        &mut self,
        terminal: Terminal,
        reason: Option<&str>,
        cut: bool,
    ) -> Result<()> {
        let mut terminal = self.completion.take().unwrap_or(terminal);
        self.revoke();
        if terminal.status == Status::BudgetExhausted(Budget::Wall) {
            for wait in std::mem::take(&mut self.provider_waits).into_values() {
                let row = CallRow::of(&wait.call);
                if let Some(error) = terminal.error.as_mut() {
                    error.message.push_str(&format!(
                        "; {} (call {}) was not sent while waiting for {} to reconnect",
                        row.tool, self.tool_numbers[&row.position], wait.provider,
                    ));
                }
                self.unsaved.call(UnsavedCall::Unsent {
                    row,
                    outcome: Outcome::ToolUnavailable,
                    code: Some("tool_unavailable".into()),
                });
            }
        }
        self.cancel_unsent();
        if terminal.status == Status::Completed
            && self.tool_calls.is_empty()
            && !self.checking.has_answers()
        {
            // No call is under way that closing the scope would have to stop,
            // so the caller need not wait for it.
            return self.end_before_release(terminal);
        }
        self.end_unchecked();
        self.parent_owned_kill = true;
        terminal.output = self.run.output.clone();
        terminal.warnings = self.run.warnings.clone();
        // Closing the scope can take long, so what is known goes to disk first.
        self.unsaved.person_wait_ms = Some(self.person_wait_ms);
        let saved = self.save();
        let queued = self.withdraw_held(reason, cut)?;
        let ended = terminate(
            &self.shared,
            &self.run.run_id,
            self.worker.as_deref_mut(),
            terminal,
            Some(&|tx| self.unsaved.write(tx, &self.run)),
        );
        // Dropping a cancel acknowledgement makes its caller read the stored
        // result, which must be terminal before it reads it.
        drop(queued);
        self.unsaved = Unsaved::default();
        ended.and(saved)
    }
}

/// Makes a rejection that is over the size limit fit, so that the program can
/// still catch it: its detail is left out and its message cut.
fn small_rejection(mut rejection: Value) -> Value {
    if rejection.get("detail").is_some() {
        rejection["detail"] = json!({"omitted": true});
    }
    if let Some(message) = rejection["message"].as_str() {
        const MESSAGE_BYTES: usize = 16 * 1024;
        rejection["message"] = basal_proto::utf8_prefix(message, MESSAGE_BYTES).into();
    }
    rejection
}

/// Resolve presence and operation from one snapshot. Catalog::op flattens read
/// errors into missing operations, which cannot distinguish a restart from a
/// tool that was removed. None means the provider or readable declarations are
/// unavailable, not that the tool was removed.
fn live_declaration(
    catalog: &basal_host::catalog_snapshot::CatalogSnapshot,
    module: &str,
    op: &str,
) -> Option<bool> {
    use subc_protocol::manifest::ProviderRole;
    let provider = catalog.module(module)?;
    let count = provider
        .roles
        .iter()
        .map(|role| match role {
            ProviderRole::ToolProvider { tools, .. } => {
                tools.iter().filter(|tool| tool.name == op).count()
            }
            ProviderRole::ManagementSurface { operations, .. } => operations
                .iter()
                .filter(|operation| operation.name == op)
                .count(),
            _ => 0,
        })
        .sum::<usize>();
    // A provider declaring dynamic catalogs serves plugin tools its manifest
    // never names; admission took them from its own tool.catalog for this run,
    // and the provider checks each call's grant itself.
    if count == 0 && provider.provides(basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY) {
        return Some(true);
    }
    (count <= 1).then_some(count == 1)
}

fn terminate(
    shared: &Shared,
    id: &str,
    worker: Option<&mut (dyn WorkerChannel + 'static)>,
    mut terminal: Terminal,
    unsaved: Option<WriteUnsaved<'_>>,
) -> Result<()> {
    // The driver has stopped accepting calls and marked the worker kill as
    // parent-initiated. Cancel calls not yet sent, mark unanswered attempts as
    // unknown, then release the registered scope before making the run terminal.
    // Admission counts running rows, so the terminal commit frees its slot.
    if let Err(error) = close_scope(shared, id) {
        let mut warnings: Vec<Value> = serde_json::from_str(&terminal.warnings)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        tracing::warn!(run_id = %id, %error, "a run's scope could not be closed");
        warnings.push(json!({"code":"scope_close_failed","message":
            "Agent Coordination did not confirm that this program's access is closed. It ends by itself, and the program's result is not affected."}));
        terminal.warnings = serde_json::to_string(&warnings).unwrap();
    }
    if let Some(worker) = worker {
        worker.kill();
    }
    let at = shared.clock.now_ms();
    shared
        .store
        .write(|tx| store::settle_pending_calls(tx, id, at))?;
    shared
        .transport
        .configure_flow(&format!("codemode:{id}"), None);
    store_end(shared, id, &terminal, unsaved)
}

/// Writes what a driver still holds in memory, see [`Unsaved::write`].
type WriteUnsaved<'a> = &'a dyn Fn(&rusqlite::Transaction<'_>) -> Result<()>;

/// Stores the end of a run, with what its driver still holds in memory, and
/// tells everyone who waits for it. Sends nothing, so it is safe under a lock
/// and while the connection closes.
fn store_end(
    shared: &Shared,
    id: &str,
    terminal: &Terminal,
    unsaved: Option<WriteUnsaved<'_>>,
) -> Result<()> {
    let at = shared.clock.now_ms();
    let end = |unsaved: Option<WriteUnsaved<'_>>| {
        shared.store.write(|tx| {
            if let Some(write) = unsaved {
                write(tx)?;
            }
            store::commit_terminal(tx, id, terminal, at)
        })
    };
    if let Err(error) = end(unsaved) {
        if unsaved.is_none() {
            return Err(error);
        }
        // A run must end even if its last calls can't be recorded: it holds a
        // slot, and those calls then read as unknown.
        tracing::error!(run_id = %id, %error, "a program's last calls could not be recorded");
        end(None)?;
    }
    announce_end(shared, id)
}

/// Tells everyone who waits for a run that its end is stored.
fn announce_end(shared: &Shared, id: &str) -> Result<()> {
    if let Some(retention) = &shared.retention {
        retention.notify();
    }
    // Clone the hook out of its lock before calling it, so no other run waits
    // for this one's hook.
    let hook = shared.terminal_hook.lock().unwrap().clone();
    let hook_result = hook.map_or(Ok(()), |hook| hook(id));
    let (generation, changed) = &shared.terminal_changed;
    *generation.lock().unwrap() += 1;
    changed.notify_all();
    hook_result
}

/// Gives up the scope of a run whose end is already stored. A close that
/// fails is repeated by the next start, until the scope expires.
fn release(shared: &Shared, id: &str) {
    shared
        .transport
        .configure_flow(&format!("codemode:{id}"), None);
    if let Err(error) = close_scope(shared, id) {
        tracing::warn!(run_id = %id, %error, "the scope of an ended run is still open");
    }
}

/// Closes the scopes of `left` one after another. After a failure the thread
/// pauses, because core may be starting too.
fn close_leftovers(shared: &Shared, left: &Mutex<VecDeque<String>>) {
    let mut pause = LEFTOVER_PAUSE;
    while !shared.restarting.load(Ordering::SeqCst) {
        let Some(id) = left.lock().unwrap().pop_front() else {
            return;
        };
        let Err(error) = close_scope(shared, &id) else {
            pause = LEFTOVER_PAUSE;
            continue;
        };
        if shared.restarting.load(Ordering::SeqCst) {
            return;
        }
        tracing::warn!(run_id = %id, %error, "leftover run scope relies on its fixed expiry");
        if left.lock().unwrap().is_empty() {
            return;
        }
        let (lock, wake) = &shared.stopping;
        let _ = wake.wait_timeout_while(lock.lock().unwrap(), pause, |()| {
            !shared.restarting.load(Ordering::SeqCst)
        });
        pause = (pause * 2).min(LEFTOVER_PAUSE_MAX);
    }
}

fn close_scope(shared: &Shared, id: &str) -> Result<()> {
    super::scope::close(
        &shared.store,
        shared.transport.as_ref(),
        id,
        shared.clock.now_ms(),
    )
}

/// Starts the thread that gets run `id`'s worker and hands it over on
/// `events`, or ends it if nobody listens there any more.
fn starter(
    shared: &Shared,
    id: &str,
    events: mpsc::Sender<Event>,
) -> std::io::Result<thread::JoinHandle<()>> {
    let workers = shared.workers.clone();
    thread::Builder::new()
        .name(format!("codemode:{id}:starter"))
        .spawn(move || {
            let asked_at = Instant::now();
            let worker =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| workers.worker()))
                    .unwrap_or_else(|_| {
                        Err(ChannelError::Broken("starting a worker panicked".into()))
                    });
            if let Err(mpsc::SendError(Event::Started(Ok(mut worker), _))) =
                events.send(Event::Started(worker, asked_at.elapsed()))
            {
                worker.kill();
            }
        })
}

/// The body of a run's reader thread. It forwards one frame, then waits for
/// the driver's credit before reading the next. It stops at the first channel
/// error, which every kill produces, or once the driver is gone.
fn read_worker(
    mut receiver: Box<dyn WorkerReceiver>,
    events: mpsc::Sender<Event>,
    credits: mpsc::Receiver<()>,
) {
    loop {
        let frame = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| receiver.recv()));
        match frame {
            Ok(Ok(message)) => {
                if events.send(Event::Worker(Ok(message))).is_err() || credits.recv().is_err() {
                    return;
                }
            }
            Ok(Err(error)) => {
                let _ = events.send(Event::Worker(Err(error)));
                return;
            }
            Err(_) => {
                let _ = events.send(Event::ReaderPanicked);
                return;
            }
        }
    }
}

/// The body of a run's writer thread. It writes queued frames in order and
/// stops at the first failed write, which a kill produces even for a write
/// already blocked on a full pipe, or once the driver drops the queue.
fn write_worker(
    mut writer: Box<dyn WorkerWriter>,
    frames: mpsc::Receiver<ParentMessage>,
    events: mpsc::Sender<Event>,
    written: impl Fn(),
) {
    while let Ok(frame) = frames.recv() {
        let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writer.send(&frame)));
        written();
        match sent {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = events.send(Event::WriteFailed(error));
                return;
            }
            Err(_) => {
                let _ = events.send(Event::WriterPanicked);
                return;
            }
        }
    }
}

// Five enum lists may each use 600 bytes, in addition to paths and tool names.
const INPUT_DIAGNOSTIC_BYTES: usize = 4096;
const INPUT_ERRORS: usize = 5;
const INPUT_ENUM_BYTES: usize = 600;

fn diagnostic_text(text: &str, bytes: usize) -> String {
    let mut result = String::new();
    let mut used = 0;
    for c in text.chars() {
        let cost = match c {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            '\u{0}'..='\u{1f}' => 6,
            _ => c.len_utf8(),
        };
        if used + cost > bytes - '…'.len_utf8() {
            result.push('…');
            return result;
        }
        result.push(c);
        used += cost;
    }
    result
}

fn diagnostic_names(names: &[String]) -> Vec<String> {
    let mut selected = Vec::new();
    for name in names {
        selected.push(name.clone());
        if serde_json::to_string(&selected).unwrap().len() > 96 {
            selected.pop();
            break;
        }
    }
    selected
}

fn input_error(error: &jsonschema::ValidationError<'_>, schema: &InputSchema) -> Value {
    use jsonschema::error::ValidationErrorKind;

    let path = diagnostic_text(&error.instance_path().to_string(), 32);
    match error.kind() {
        ValidationErrorKind::AnyOf { .. } | ValidationErrorKind::OneOfNotValid { .. }
            if path.is_empty() =>
        {
            json!({"path":path,"message":"no input form matches; check the fields for this operation"})
        }
        ValidationErrorKind::Enum { options } => {
            let options = options.as_array().expect("enum options are an array");
            let mut allowed = Vec::new();
            let mut rendered = Vec::new();
            for value in options {
                let text = value.to_string();
                let mut candidate = rendered.clone();
                candidate.push(text.clone());
                let mut candidate_values = allowed.clone();
                candidate_values.push(value.clone());
                if serde_json::to_string(&candidate.join(", ")).unwrap().len() > INPUT_ENUM_BYTES
                    || serde_json::to_string(&candidate_values).unwrap().len() > INPUT_ENUM_BYTES
                {
                    break;
                }
                rendered.push(text);
                allowed.push(value.clone());
            }
            let list = loop {
                let mut list = rendered.join(", ");
                if allowed.len() < options.len() {
                    if !list.is_empty() {
                        list.push_str(", ");
                    }
                    list.push_str(&format!(
                        "… ({} more; see the tool's description)",
                        options.len() - allowed.len()
                    ));
                }
                if serde_json::to_string(&list).unwrap().len() <= INPUT_ENUM_BYTES {
                    break list;
                }
                rendered.pop();
                allowed.pop();
            };
            json!({"path":path, "message":format!("must be one of: {list}"), "allowed":allowed})
        }
        ValidationErrorKind::Required { property } => {
            let name = property.as_str().unwrap_or("");
            let location = error.schema_path().to_string();
            let description = location
                .strip_suffix("/required")
                .and_then(|pointer| schema.source.pointer(pointer))
                .and_then(|object| object.get("properties"))
                .and_then(|properties| properties.get(name))
                // An action's form can require a field that the schema
                // describes only at the top.
                .or_else(|| {
                    let top = schema.source.get("properties")?.get(name)?;
                    path.is_empty().then_some(top)
                })
                .and_then(|property| property.get("description"))
                .and_then(Value::as_str)
                .map(|description| diagnostic_text(description, 120));
            let mut message = format!(
                "missing required field {}",
                diagnostic_text(&property.to_string(), 72)
            );
            if let Some(description) = &description {
                message.push_str(&format!(" ({description})"));
            }
            let mut result = json!({"path":path, "message":message});
            if let Some(description) = description {
                result["description"] = json!(description);
            }
            result
        }
        _ => json!({"path":path, "message":diagnostic_text(&error.to_string(), 72)}),
    }
}

#[path = "input_form.rs"]
mod input_form;

/// `input` is the parsed arguments, or why they could not be parsed.
fn invalid_input(
    name: &str,
    schema: &InputSchema,
    input: std::result::Result<&Value, &str>,
) -> Mapped {
    let tool = name;
    let (form, errors): (_, Vec<Value>) = match input {
        Ok(input) => {
            let failures: Vec<_> = schema.iter_errors(input).take(INPUT_ERRORS).collect();
            if let [failure] = failures.as_slice()
                && let Some((selected, errors)) = input_form::select(schema, input, failure)
            {
                (Some(selected), errors)
            } else {
                (
                    None,
                    failures
                        .iter()
                        .map(|error| input_error(error, schema))
                        .collect(),
                )
            }
        }
        Err(problem) => (None, vec![json!({"path":"", "message":problem})]),
    };
    let (all_properties, all_required) = match &form {
        Some(selected) => (&selected.properties, &selected.required),
        None => (&schema.properties, &schema.required),
    };
    let properties = diagnostic_names(all_properties);
    let required = diagnostic_names(all_required);
    let message = if let Err(problem) = input {
        format!("{tool}: {problem}")
    } else {
        let errors = errors
            .iter()
            .map(|error| {
                let path = error["path"].as_str().unwrap();
                let message = error["message"].as_str().unwrap();
                if path.is_empty() {
                    message.to_owned()
                } else {
                    format!("{path}: {message}")
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        let mut names = properties
            .iter()
            .map(|property| {
                if all_required.contains(property) {
                    format!("{property} (required)")
                } else {
                    property.clone()
                }
            })
            .collect::<Vec<_>>();
        if properties.len() < all_properties.len() {
            names.push("…".into());
        }
        let context = form
            .as_ref()
            .map(|f| format!("{}: ", f.selector))
            .unwrap_or_default();
        let mut message = format!("{tool}: invalid input: {context}{errors}.");
        // A form can serve several actions. Its fields describe the schema,
        // not a promise that every action uses each one.
        if !names.is_empty() {
            if form.is_some() {
                message.push_str(&format!(" Form fields: {}.", names.join(", ")));
            } else {
                message.push_str(&format!(" {tool} takes: {}.", names.join(", ")));
            }
        }
        message
    };
    let mut mapped = Mapped::rejected(
        Outcome::Refused,
        "invalid_input",
        &diagnostic_text(&message, INPUT_DIAGNOSTIC_BYTES),
    );
    mapped.detail =
        Some(json!({"tool":tool, "errors":errors, "properties":properties, "required":required}));
    mapped
}

/// What a late answer means for the program, and what it says at its top level
/// that the call cost.
fn map_late(late: held::Late, tool: Option<&InFlightTool>) -> (Mapped, Option<Value>) {
    let mut reported = None;
    let mapped = late.map(|result| {
        reported = reported_cost(&result);
        map_tool_answer(result, tool, true)
    });
    (mapped, reported)
}

/// What a reply says at its top level that it cost.
fn reported_cost(result: &std::result::Result<Value, WireError>) -> Option<Value> {
    let cost = result.as_ref().ok()?.get("cost_usd")?;
    Some(json!({"cost_usd":cost}))
}

/// What is known of a priced call's cost. `reported` is the cost at the top
/// level of the reply.
fn cost_of(mapped: &Mapped, reported: Option<Value>) -> Cost {
    if mapped.never_ran {
        return Cost::NeverRan;
    }
    let value = reported
        .or_else(|| {
            mapped
                .value
                .as_ref()
                .and_then(|value| serde_json::from_str::<Value>(value.as_str()).ok())
        })
        // A provider refusal's spend marker lives in the detail layer that
        // `deliver` adds later, so settle reads it from there rather than from
        // a reply value that has none.
        .or_else(|| {
            mapped
                .detail
                .as_ref()
                .map(|detail| json!({"detail": detail}))
        });
    Cost::Answered(value, mapped.code.clone())
}

struct Mapped {
    outcome: Outcome,
    code: Option<String>,
    message: String,
    value: Option<JsonText>,
    scope_loss: bool,
    reason: Option<String>,
    detail: Option<Value>,
    /// The call provably never ran, so a call to a priced model tool is charged
    /// nothing, whatever code it failed with.
    never_ran: bool,
}

impl Mapped {
    fn rejected(outcome: Outcome, code: &str, message: &str) -> Self {
        Self {
            outcome,
            code: Some(code.into()),
            message: message.into(),
            value: None,
            scope_loss: false,
            reason: None,
            detail: None,
            never_ran: false,
        }
    }

    /// A call that was sent and held, and that never ran, as its provider says.
    fn never_ran(code: &str, message: &str) -> Self {
        Self {
            never_ran: true,
            ..Self::rejected(Outcome::Withdrawn, code, message)
        }
    }
}

/// What a call's answer means for the program. A scope code ends the run only
/// if it speaks of the run's own scope: a refusal from this computer of the
/// call itself does, an error in the tool's own result (`from_tool`) or an
/// answer from another computer doesn't.
fn map_tool_answer(
    result: std::result::Result<Value, WireError>,
    tool: Option<&InFlightTool>,
    from_tool: bool,
) -> Mapped {
    let refused = match (&result, tool) {
        (Err(WireError::RouteRefused { code, .. }), Some(tool)) => {
            program_refused(code, &tool.provider)
        }
        _ => None,
    };
    let mut mapped = map_provider_answer(result, tool, from_tool);
    if let Some(text) = refused {
        if !mapped.message.is_empty() {
            mapped.message.push('\n');
        }
        mapped.message.push_str(&text);
    }
    mapped
}

/// Says who refused a call because of the program itself. When Basal has the
/// provider's tool list from the open reply, the provider first sees the
/// program's scope at the first call, so no earlier warning has named it.
fn program_refused(code: &str, provider: &str) -> Option<String> {
    match code {
        basal_host::run_scope::TARGET_AGENT_RUN_UNSUPPORTED => Some(format!(
            "{provider} does not accept this program, so the call was not sent."
        )),
        "run_parent_unavailable" => Some(format!(
            "{provider} did not accept this program, so the call was not sent. Trying again may succeed."
        )),
        _ => None,
    }
}

fn map_provider_answer(
    result: std::result::Result<Value, WireError>,
    tool: Option<&InFlightTool>,
    from_tool: bool,
) -> Mapped {
    let remote = tool.is_some_and(|tool| is_remote(&tool.provider));
    let own_scope = !from_tool && !remote;
    let Some(route) = tool.and_then(|tool| tool.route.as_ref()) else {
        return map_answer_inner(result, own_scope);
    };
    let answered = match &result {
        Err(
            WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. },
        ) => {
            // Federation has not established that these refusals precede
            // forwarding, so the provider may already have run the call.
            if remote && code.starts_with("fed_") {
                return Mapped::rejected(Outcome::OutcomeUnknown, "outcome_unknown", message);
            }
            true
        }
        _ => false,
    };
    let mut mapped = map_answer_inner(result, own_scope);
    if answered && !mapped.scope_loss {
        if !mapped.message.is_empty() {
            mapped.message.push('\n');
        }
        mapped
            .message
            .push_str(&ToolRoutes::ran_on_text(&route.value));
    }
    mapped
}

fn map_answer(result: std::result::Result<Value, WireError>) -> Mapped {
    map_answer_inner(result, true)
}

fn map_answer_inner(result: std::result::Result<Value, WireError>, own_scope: bool) -> Mapped {
    match result {
        Ok(value) => match JsonText::new(value.to_string()) {
            Ok(value) => Mapped {
                outcome: Outcome::Ok,
                code: None,
                message: String::new(),
                value: Some(value),
                scope_loss: false,
                reason: None,
                detail: None,
                never_ran: false,
            },
            Err(_) => Mapped::rejected(
                Outcome::Error,
                "value_too_large",
                "provider answer exceeded 1 MiB",
            ),
        },
        Err(WireError::Typed(refusal)) => {
            use RefusalReason::*;
            let (outcome, code, scope_loss) = match refusal.reason {
                ScopeEnded | ScopeNotLive | ScopeNotSynced => {
                    (Outcome::Refused, refusal.reason.as_str(), true)
                }
                // The run scope is still live: its record changed while a bind
                // was in flight. The transport has already re-opened such a
                // bind once, and never resends a request the provider may have
                // received, so this refusal ends only this call.
                ScopeChanged => (Outcome::Refused, refusal.reason.as_str(), false),
                ConsentUnavailable => (Outcome::Refused, "consent_unavailable", false),
                ScopeNotCarrier
                | ScopeEpochRequired
                | ScopeUnsupported
                | TargetFlowUnsupported
                | ProviderNotCatalogued
                | CatalogUnavailable
                | ResourceBusy
                | Transient
                | AccountSelectionRefused
                | AccountLimitExhausted
                | ModuleGrantAbsent
                | AgentGrantAbsent
                | NoFlowScope
                | AgentRetired
                | FlowDelegationUnsupported
                | SinkTargetNotInAudience
                | FlowNotApproved
                | SinkAudienceUnavailable
                | SinkStoreFailed
                | SecretVaultUnavailable
                | GrantRevocationsPending
                | SinkBoardTargetUnavailable
                | FlowHasNoAudience
                | ScopeExpiryTooFar
                | FlowTargetScopePrincipalRefused
                | FlowScopeRequired
                | ProjectFoldersUnavailable
                | ModuleReloading => (Outcome::ToolUnavailable, "tool_unavailable", false),
            };
            // Basal's own words for most reasons speak of a flow's scope, which
            // a program doesn't have.
            let message = match refusal.message.as_deref() {
                _ if refusal.reason == ModuleReloading => refusal.message(),
                Some(sent) => sent,
                None if scope_loss => SCOPE_ENDED,
                None => refusal.message(),
            };
            let mut mapped = Mapped::rejected(outcome, code, message);
            mapped.scope_loss = scope_loss;
            if refusal.reason == ModuleReloading {
                // Tells the program that trying again later can work.
                mapped.detail = Some(json!({
                    "reason": "provider_unavailable",
                    "module": refusal.provider,
                    "retryable": true,
                }));
            }
            mapped
        }
        Err(WireError::RouteRefused {
            code,
            message,
            detail,
        }) => {
            let mut mapped = map_answer_inner(
                Err(match detail {
                    Some(detail) => WireError::RefusedDetails {
                        code,
                        message,
                        detail,
                    },
                    None => WireError::Refused { code, message },
                }),
                own_scope,
            );
            if mapped.outcome == Outcome::Error {
                mapped.outcome = Outcome::ToolUnavailable;
            }
            mapped.never_ran = true;
            mapped
        }
        Err(WireError::NeverSent(message)) => {
            Mapped::rejected(Outcome::ToolUnavailable, "tool_unavailable", &message)
        }
        Err(error @ WireError::CatalogWaiting) => Mapped::rejected(
            Outcome::ToolUnavailable,
            "tool_unavailable",
            &error.to_string(),
        ),
        Err(WireError::Unknown(message) | WireError::ScopeCut(message)) => {
            Mapped::rejected(Outcome::OutcomeUnknown, "connection_lost", &message)
        }
        Err(WireError::TimedOut(message)) => {
            Mapped::rejected(Outcome::OutcomeUnknown, "reply_timeout", &message)
        }
        Err(WireError::Unreadable(message)) => {
            Mapped::rejected(Outcome::OutcomeUnknown, "reply_unreadable", &message)
        }
        Err(
            WireError::Refused { code, message } | WireError::RefusedDetails { code, message, .. },
        ) if own_scope
            && matches!(
                code.as_str(),
                "scope_ended" | "scope_expired" | "scope_not_synced"
            ) =>
        {
            let mut mapped = Mapped::rejected(Outcome::Refused, &code, &message);
            mapped.scope_loss = true;
            mapped
        }
        Err(WireError::RefusedDetails {
            code,
            message,
            detail,
        }) => {
            // The provider's refusal reaches the program as the provider sent
            // it. A codemode run has no flow, so its refusal must not be turned
            // into basal's flow wording. The whole detail is kept, so a program
            // sees everything the provider said; the run error text still names
            // the payload's own `reason` when it carries one.
            let mut mapped = map_answer_inner(Err(WireError::Refused { code, message }), own_scope);
            mapped.reason = detail["reason"].as_str().map(str::to_owned);
            mapped.detail = Some(detail);
            mapped
        }
        Err(WireError::Refused { code, message }) => Mapped::rejected(
            if code == "denied" {
                Outcome::Denied
            } else if code == "tool_unavailable" {
                Outcome::ToolUnavailable
            } else if matches!(
                code.as_str(),
                "budget_exhausted" | "route_unavailable" | "price_unknown"
            ) {
                Outcome::Refused
            } else {
                Outcome::Error
            },
            &code,
            &message,
        ),
    }
}

fn terminal(status: Status, value: Option<String>, error: Option<RunError>) -> Terminal {
    Terminal {
        status,
        value,
        value_head: None,
        error,
        output: String::new(),
        warnings: "[]".into(),
    }
}

fn failed(code: &str, message: impl Into<String>) -> Terminal {
    terminal(
        Status::Failed,
        None,
        Some(RunError {
            code: code.into(),
            message: message.into(),
        }),
    )
}

fn interrupted(code: &str, message: impl Into<String>) -> Terminal {
    terminal(
        Status::Interrupted,
        None,
        Some(RunError {
            code: code.into(),
            message: message.into(),
        }),
    )
}

pub(crate) fn restarted() -> Terminal {
    interrupted("basal_restarted", RESTARTED)
}

fn exhausted(budget: Budget) -> Terminal {
    let status = Status::BudgetExhausted(budget);
    terminal(
        status,
        None,
        Some(RunError {
            code: status.as_str().into(),
            message: match budget {
                Budget::JsCpu => "the program used up its JavaScript computing time, so it ended",
                Budget::Memory => "the program used up its memory, so it ended",
                Budget::Stack => "the program nested its calls too deeply, so it ended",
                Budget::Wall => "the program used up its running time, so it ended",
                // Only older runs ended this way; now just the call ends.
                Budget::PersonWait => {
                    "the person didn't answer within 10 minutes, so the program ended"
                }
                Budget::ToolCalls => "the program used up its number of tool calls, so it ended",
            }
            .into(),
        }),
    )
}

/// Whether JSON was refused for its depth. The parser has no other way to
/// tell this from text that isn't JSON.
fn too_deep(error: &serde_json::Error) -> bool {
    error.to_string().starts_with("recursion limit exceeded")
}

/// The error code of a call that ended because no person answered in time.
const PERSON_NOT_ANSWERED: &str = "person_not_answered";

const INPUT_TOO_DEEP: &str = "arguments are nested deeper than 127 levels";

fn activation_end(
    result: ActivationResult,
    rejections: &BTreeMap<u64, Rejection>,
    result_shapes: &VecDeque<(String, String)>,
) -> Terminal {
    match result {
        ActivationResult::Completed { value } => {
            match serde_json::from_str::<Value>(value.as_str()) {
                Err(error) if too_deep(&error) => failed(
                    "result_not_json",
                    "The program finished and its tool calls ran. Its return value is nested deeper than Basal can keep (127 levels). Return a flatter value.",
                ),
                Err(_) => failed("result_not_json", "return value is not JSON"),
                Ok(_) => terminal(Status::Completed, Some(value.as_str().into()), None),
            }
        }
        ActivationResult::Stalled => failed("stalled", "program awaits an unsettled promise"),
        ActivationResult::Suspended { .. } => {
            failed("engine_error", "codemode cannot suspend or replay")
        }
        ActivationResult::BudgetExhausted(budget) => exhausted(match budget {
            BudgetKind::JsTime => Budget::JsCpu,
            BudgetKind::Memory => Budget::Memory,
            BudgetKind::Stack => Budget::Stack,
        }),
        ActivationResult::Failed(Failure::ScriptHostRejection { position, .. })
            if rejections.contains_key(&position) =>
        {
            let rejection = &rejections[&position];
            failed(&rejection.code, rejection.message.clone())
        }
        ActivationResult::Failed(Failure::Script { mut message }) => {
            if (message.starts_with("TypeError: ") || message.starts_with("SyntaxError: "))
                && !result_shapes.is_empty()
            {
                let mut addition = String::from("\nWhat the tools returned last: ");
                for (index, (name, shape)) in result_shapes.iter().enumerate() {
                    if index != 0 {
                        addition.push_str("; ");
                    }
                    let _ = write!(addition, "{name}: {shape}");
                }
                message.push_str(basal_proto::utf8_prefix(&addition, RESULT_SHAPE_BYTES));
            }
            failed("script", message)
        }
        ActivationResult::Failed(failure) => {
            let code = match &failure {
                // The program finished and its calls ran, so size alone is no
                // failure. The worker sent only the size, which a stored
                // warning reports.
                Failure::ResultTooLarge { .. } => return terminal(Status::Completed, None, None),
                Failure::ProfileViolation { .. } => "profile_violation",
                Failure::EngineMismatch { .. } => "engine_mismatch",
                Failure::ArgumentsTooLarge { .. } => "arguments_too_large",
                Failure::ResultNotSerializable { .. } => "result_not_json",
                Failure::Script { .. } | Failure::ScriptHostRejection { .. } => "script",
                Failure::Nondeterminism(_)
                | Failure::InvalidRequest { .. }
                | Failure::InvalidHostValue { .. }
                | Failure::HostLink { .. }
                | Failure::Engine { .. } => "engine_error",
            };
            failed(code, failure.to_string())
        }
    }
}

/// Agent Coordination owns every program's scope, and the daemon ends the
/// scopes of a module that disconnects. So a restart of it is the usual cause,
/// but not the only one: a worker's scope can also end before its program.
const RESTARTED: &str = "The program was stopped because Basal restarted. Finished calls stand; a call that was still open may or may not have happened. Check those, then run the rest again.";
const SCOPE_ENDED: &str = "The program was stopped because its access ended, usually because Agent Coordination restarted. Finished calls stand; a call that was still open may or may not have happened. Check those, then run the rest again.";

const RESULT_SHAPE_BYTES: usize = 600;
const RESULT_SHAPE_MEMBERS: usize = 12;

fn result_kind(value: &Value) -> (&'static str, &'static str) {
    match value {
        Value::Null => ("null", "nulls"),
        Value::Bool(_) => ("boolean", "booleans"),
        Value::Number(_) => ("number", "numbers"),
        Value::String(_) => ("text", "texts"),
        Value::Array(_) => ("array", "arrays"),
        Value::Object(_) => ("object", "objects"),
    }
}

fn result_shape(text: &mut String, value: &Value, depth: usize) {
    if text.len() >= RESULT_SHAPE_BYTES {
        return;
    }
    match value {
        Value::Object(map) if !map.is_empty() => {
            text.push_str("object with ");
            for (index, (name, value)) in map.iter().take(RESULT_SHAPE_MEMBERS).enumerate() {
                if index != 0 {
                    text.push_str(", ");
                }
                for ch in name.chars().flat_map(char::escape_debug) {
                    if text.len() >= RESULT_SHAPE_BYTES {
                        return;
                    }
                    text.push(ch);
                }
                if depth > 0 && !matches!(value, Value::Bool(_) | Value::Number(_)) {
                    text.push_str(" (");
                    result_shape(text, value, depth - 1);
                    text.push(')');
                }
            }
            if map.len() > RESULT_SHAPE_MEMBERS {
                text.push_str(", …");
            }
        }
        Value::Array(values) => {
            let len = values.len();
            let _ = write!(text, "array of {len}");
            if let Some(first) = values.first() {
                let (kind, plural) = result_kind(first);
                if !matches!(first, Value::Object(_) | Value::Array(_))
                    && values.iter().all(|value| result_kind(value).0 == kind)
                {
                    let _ = write!(text, " {}", if len == 1 { kind } else { plural });
                } else if depth > 0 {
                    text.push_str(": ");
                    // Items mostly look alike; each different shape is named once.
                    let mut shapes: Vec<String> = Vec::new();
                    for value in values.iter().take(RESULT_SHAPE_MEMBERS) {
                        let mut shape = String::new();
                        result_shape(&mut shape, value, depth - 1);
                        if !shapes.contains(&shape) {
                            shapes.push(shape);
                        }
                    }
                    text.push_str(&shapes.join(" or "));
                }
            }
        }
        _ => text.push_str(result_kind(value).0),
    }
}

/// The warning of a completed run whose return value was over the worker's
/// value cap. `bytes` is the size of the value as JSON.
fn result_not_kept(bytes: u64, cap: u64) -> Value {
    json!({
        "code": super::RESULT_NOT_KEPT,
        "bytes": bytes,
        "message": format!(
            "The program finished and its tool calls ran. Its result has {} bytes; results over {} MiB are not kept, so return less to see it.",
            super::grouped(bytes),
            cap / (1024 * 1024)
        ),
    })
}

/// A tool call's rejection as the program received it.
struct Rejection {
    /// The provider's code, or basal's own when basal refused the call.
    code: String,
    /// One plain-text line naming the tool and the call.
    message: String,
}

/// Provider messages can be long and span lines; the run error keeps one
/// readable line of bounded size.
const REJECTION_MESSAGE_BYTES: usize = 4096;

/// `number` is the call's 1-based number among the run's tool calls.
fn rejection_message(tool: &str, number: u64, message: &str, reason: Option<&str>) -> String {
    let mut text = String::new();
    for line in message
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        if !text.is_empty() {
            text.push(' ');
        }
        append_rejection_prefix(&mut text, line);
        if text.len() > REJECTION_MESSAGE_BYTES {
            break;
        }
    }
    if let Some(reason) = reason.map(str::trim).filter(|r| !r.is_empty())
        && text.len() <= REJECTION_MESSAGE_BYTES
        && !text.contains(reason)
    {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str("Reason: ");
        append_rejection_prefix(&mut text, reason);
        if !reason.ends_with(['.', '!', '?']) {
            text.push('.');
        }
    }
    if text.len() > REJECTION_MESSAGE_BYTES {
        let mut end = REJECTION_MESSAGE_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push('…');
    }
    if text.is_empty() {
        format!("{tool} (call {number}) failed.")
    } else {
        format!("{tool} (call {number}) failed: {text}")
    }
}

fn append_rejection_prefix(text: &mut String, part: &str) {
    let mut end = part.len().min(
        REJECTION_MESSAGE_BYTES
            .saturating_add(4)
            .saturating_sub(text.len()),
    );
    while !part.is_char_boundary(end) {
        end -= 1;
    }
    text.push_str(&part[..end]);
}

#[cfg(test)]
#[path = "supervisor_tests.rs"]
mod tests;

#[cfg(test)]
mod producer_tests {
    use super::*;

    #[test]
    fn rejection_message_does_not_join_the_omitted_tail() {
        let message = " a long provider line é\n".repeat(100_000);
        let largest = crate::dry_run_text::producer_alloc::largest(|| {
            let text = rejection_message("tool", 1, &message, Some("detail"));
            assert!(text.starts_with("tool (call 1) failed: a long provider line é a long"));
            assert!(text.ends_with('…'));
            assert!(text.len() <= REJECTION_MESSAGE_BYTES + 32);
        });
        assert!(
            largest < 32_768,
            "omitted refusal text allocated {largest} bytes"
        );
    }
}
