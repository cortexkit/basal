use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use basal_host::flow_refusal::FlowRefusal;
use basal_host::flow_scope::RegisteredScope;
use basal_host::{Catalog, MockCatalog, OpDecl, OpKind};
use basal_proto::{Confinement, PROTOCOL_VERSION, Primitive, Welcome};

use super::super::admission::{Limits, Tool, Unavailable};
use super::super::catalog::compile_input_schema;
use super::super::start_times::StartTimes;
use super::super::store::tests::{DIGEST, new_run, prepare_restore};
use crate::store::Durability;

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(10);

// Cleanup may hit the same broken invariant that is already failing a test.
// Run it off the unwinding thread so that a second panic cannot abort libtest,
// and bound the join observation so a stuck event-driven driver fails the test.
fn teardown(action: impl FnOnce() + Send + 'static) {
    let unwinding = thread::panicking();
    let (done, finished) = mpsc::channel();
    let cleanup = thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(action));
        let _ = done.send(result);
    });
    match finished.recv_timeout(TIMEOUT) {
        Ok(result) => {
            cleanup.join().unwrap();
            if let Err(panic) = result {
                if unwinding {
                    tracing::error!("codemode test cleanup panicked while unwinding");
                } else {
                    std::panic::resume_unwind(panic);
                }
            }
        }
        Err(error) if unwinding => {
            tracing::error!(%error, "codemode test cleanup did not finish while unwinding");
        }
        Err(error) => panic!("codemode test cleanup did not finish: {error}"),
    }
}

/// A helper thread whose join the test bounds. `shutdown` and `cancel` wait
/// for a run's driver to exit, so a driver that never exits would block a bare
/// join forever and hang the whole test binary instead of failing the test.
struct BoundedThread<T> {
    finished: mpsc::Receiver<std::thread::Result<T>>,
    thread: thread::JoinHandle<()>,
}

fn spawn_bounded<T: Send + 'static>(
    action: impl FnOnce() -> T + Send + 'static,
) -> BoundedThread<T> {
    let (done, finished) = mpsc::channel();
    let thread = thread::spawn(move || {
        let _ = done.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            action,
        )));
    });
    BoundedThread { finished, thread }
}

impl<T> BoundedThread<T> {
    /// Returns the thread's value, re-raises its panic, or fails the test
    /// naming `what` when the thread has not finished within `TIMEOUT`.
    fn join(self, what: &str) -> T {
        match self.finished.recv_timeout(TIMEOUT) {
            Ok(result) => {
                self.thread.join().unwrap();
                result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            }
            Err(error) => panic!("{what} did not return within {TIMEOUT:?}: {error}"),
        }
    }
}

struct Attempt {
    flow: String,
    module: String,
    op: String,
    input: Value,
    key: String,
    thread: String,
    reply: mpsc::SyncSender<std::result::Result<Value, WireError>>,
}

type Provider = dyn Fn(&str, Value, &str) -> std::result::Result<Value, WireError> + Send + Sync;

type CoreClose = dyn Fn() -> std::result::Result<(), WireError> + Send + Sync;

struct CustodyAttempt {
    name: String,
    input: Value,
    timeout: Duration,
    reply: mpsc::SyncSender<std::result::Result<Value, WireError>>,
}

struct FakeTransport {
    attempts: mpsc::Sender<Attempt>,
    events: Arc<Mutex<Vec<String>>>,
    registrations: Mutex<Vec<(String, Option<RegisteredScope>)>>,
    catalog_error: AtomicBool,
    notes_present: AtomicBool,
    catalog_notices: Mutex<Vec<Arc<dyn Fn() + Send + Sync>>>,
    catalog: Arc<MockCatalog>,
    catalog_tools: Mutex<BTreeMap<String, BTreeSet<String>>>,
    broca_opted_in: AtomicBool,
    readiness: Mutex<Option<FlowRefusal>>,
    readiness_clock: Mutex<Option<(Clock, i64)>>,
    store: Arc<Store>,
    provider: Mutex<Option<Arc<Provider>>>,
    scope_end: Mutex<Option<Arc<basal_host::transport::RunScopeEnded>>>,
    /// Called when core is asked to close the run's scope. An error is core's
    /// answer.
    core_close: Mutex<Option<Arc<CoreClose>>>,
    /// The runs whose scope core was asked to close, in order.
    closes: Mutex<Vec<String>>,
    custody_controlled: AtomicBool,
    custody_attempts: mpsc::Sender<CustodyAttempt>,
    custody_count: AtomicUsize,
    content_results: AtomicBool,
    hooks: hooks::Hooks,
}

impl Transport for FakeTransport {
    fn hook_for_run(
        &self,
        run: &str,
        module: &str,
        call: Value,
        options: &basal_host::transport::RunToolOptions,
    ) -> std::result::Result<Value, WireError> {
        self.hooks.ask(run, module, call, options)
    }
    fn role_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        input: Value,
        options: &basal_host::transport::RunToolOptions,
    ) -> std::result::Result<Value, WireError> {
        assert_eq!(run, "codemode:r");
        assert!(matches!(module, "notes" | "broca"), "{module}");
        self.custody_count.fetch_add(1, Ordering::SeqCst);
        if self.custody_controlled.load(Ordering::SeqCst) {
            let (reply, done) = mpsc::sync_channel(1);
            self.custody_attempts
                .send(CustodyAttempt {
                    name: name.into(),
                    input,
                    timeout: options.reply_timeout,
                    reply,
                })
                .unwrap();
            return done
                .recv_timeout(TIMEOUT)
                .unwrap_or_else(|_| Err(WireError::Unknown("fake route drained".into())));
        }
        Ok(match name {
            "late_results" => {
                json!({"entries":[],"cursor":{"provider_incarnation":"fake","seq":0},"more":false})
            }
            "late_results.ack" => json!({}),
            "tool.withdraw" => json!({"answer":"unknown_call"}),
            _ => panic!("unexpected custody operation {name}"),
        })
    }
    fn tool_for_run(
        &self,
        run: &str,
        module: &str,
        name: &str,
        input: Value,
        key: &str,
        _: &basal_host::transport::RunToolOptions,
    ) -> std::result::Result<Value, WireError> {
        self.tool_for_flow(run, module, name, input, key)
    }
    fn watch_run_scope(&self, run: &str, ended: Arc<basal_host::transport::RunScopeEnded>) {
        assert_eq!(run, "codemode:r");
        *self.scope_end.lock().unwrap() = Some(ended);
    }
    fn catalog(&self) -> std::result::Result<Value, WireError> {
        self.events.lock().unwrap().push("catalog".into());
        if self.catalog_error.load(Ordering::SeqCst) {
            Err(WireError::NeverSent("offline".into()))
        } else {
            let mut modules = vec![
                json!({"module_id":"broca","capabilities":{"provides":if self.broca_opted_in.load(Ordering::SeqCst) {vec!["agent-run-scopes/v1"]} else {vec![]}}}),
            ];
            for (module, ops) in self.catalog_tools.lock().unwrap().iter() {
                if module == "notes" && !self.notes_present.load(Ordering::SeqCst) {
                    continue;
                }
                let tools: Vec<_> = ops
                    .iter()
                    .filter(|op| self.catalog.op(module, op).is_some())
                    .map(|op| json!({"name":op,"execution_mode":"pure","schema":{}}))
                    .collect();
                modules.push(json!({"module_id":module,"roles":[{
                    "role":"tool_provider", "tools":tools, "identity_scope":[],
                    "concurrency":"serial", "emits_push":false, "sub_supervises":false,
                }]}));
            }
            Ok(json!({"modules":modules}))
        }
    }
    fn on_catalog_change(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        self.catalog_notices.lock().unwrap().push(notify);
    }
    fn configure_flow(&self, key: &str, scope: Option<RegisteredScope>) {
        self.registrations
            .lock()
            .unwrap()
            .push((key.into(), scope.clone()));
        if scope.is_some() {
            self.events.lock().unwrap().push("register".into());
        } else {
            let id = key.strip_prefix("codemode:").unwrap();
            let calls = self.store.read(|c| store::calls(c, id)).unwrap();
            assert!(
                calls.iter().all(|c| c.outcome != Outcome::Pending),
                "settlement must precede release"
            );
            let Lookup::Found(run) = self.store.read(|c| store::lookup(c, id)).unwrap() else {
                panic!()
            };
            // A stopping basal stores the end first, because the connection
            // may already be closing.
            let restarting = run.status == Status::Interrupted
                && run
                    .error
                    .is_some_and(|error| error.code == "basal_restarted");
            // Only a run's own driver thread can send its calls. When another
            // thread ends the run there is none, so its end is stored first
            // and doesn't wait for core.
            let by_driver = thread::current().name() == Some(key);
            // A completed program's caller doesn't wait for core either,
            // unless one of its calls was still under way.
            let done = run.status == Status::Completed
                && calls
                    .iter()
                    .all(|c| c.code.as_deref() != Some(store::NO_OUTCOME));
            assert!(
                run.status == Status::Running || restarting || done || !by_driver,
                "release must precede terminal commit"
            );
            self.events.lock().unwrap().push("release".into());
        }
    }
    fn provider_ready(
        &self,
        flow: &str,
        module: &str,
        op: &str,
    ) -> std::result::Result<(), FlowRefusal> {
        assert_eq!(flow, "codemode:r");
        self.events
            .lock()
            .unwrap()
            .push(format!("ready:{module}:{op}"));
        if let Some((clock, time)) = self.readiness_clock.lock().unwrap().as_ref() {
            clock.set(*time);
        }
        self.readiness.lock().unwrap().clone().map_or(Ok(()), Err)
    }
    fn management(
        &self,
        module: &str,
        op: &str,
        params: Value,
    ) -> std::result::Result<Value, WireError> {
        assert_eq!(module, "prefrontal");
        assert_eq!(op, "codemode.run_scope.close");
        let id = params["run_id"].as_str().unwrap();
        assert_eq!(params, json!({"run_id":id,"epoch":7}));
        assert!(id == "r" || id.starts_with("left-"), "{id}");
        self.closes.lock().unwrap().push(id.into());
        self.events.lock().unwrap().push("core_close".into());
        let hook = self.core_close.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook()?;
        }
        Ok(json!({"closed":true,"already_closed":false}))
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("no unscoped calls")
    }
    fn tool_for_flow(
        &self,
        flow: &str,
        module: &str,
        op: &str,
        input: Value,
        key: &str,
    ) -> std::result::Result<Value, WireError> {
        let running: bool = self.store.read(|c| Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM codemode_calls WHERE idempotency_key=?1 AND intent_at IS NOT NULL AND entered_at IS NOT NULL AND outcome='pending')",[key],|r|r.get(0))?)).unwrap();
        assert!(
            running,
            "durable intent and entry must precede provider send"
        );
        let provider = self.provider.lock().unwrap().clone();
        if let Some(provider) = provider {
            return provider(flow, input, key);
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.events.lock().unwrap().push("send".into());
        self.attempts
            .send(Attempt {
                flow: flow.into(),
                module: module.into(),
                op: op.into(),
                input,
                key: key.into(),
                thread: thread::current().name().unwrap_or("").into(),
                reply: tx,
            })
            .unwrap();
        rx.recv_timeout(TIMEOUT)
            .unwrap_or_else(|_| Err(WireError::Unknown("test reply dropped".into())))
    }
}

/// What the fake worker's queue carries: a frame, or a nudge that makes a
/// blocked receive look at the fake's flags again.
enum Inbox {
    Frame(WorkerMessage),
    PipeTail(WorkerMessage, Arc<FullPipe>),
    Wake,
}

/// Models a worker that cannot read stdin until its stdout tail drains.
struct FullPipe {
    state: Mutex<(bool, bool)>, // (write started, stdout drained or closed)
    changed: Condvar,
    entered: mpsc::Sender<thread::ThreadId>,
}

impl FullPipe {
    fn write(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        let _ = self.entered.send(thread::current().id());
        self.changed.notify_all();
        drop(self.changed.wait_while(state, |state| !state.1).unwrap());
    }

    fn read_tail(&self) {
        let mut state = self.state.lock().unwrap();
        // Keep the tail pending until the write is known to be blocked.
        while !state.0 && !state.1 {
            state = self.changed.wait(state).unwrap();
        }
        state.1 = true;
        self.changed.notify_all();
    }

    fn close(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

/// The test's end of the fake worker's outgoing frames.
struct Frames(mpsc::Sender<Inbox>);
impl Frames {
    fn send(&self, message: WorkerMessage) -> std::result::Result<(), ChannelError> {
        self.0
            .send(Inbox::Frame(message))
            .map_err(|_| ChannelError::Closed)
    }
}

/// A fake worker condition a test switches on. Setting it wakes a receive
/// blocked on the fake's queue, as a real worker's exit would.
struct Flag {
    set: AtomicBool,
    wake: mpsc::Sender<Inbox>,
}
impl Flag {
    fn new(wake: &mpsc::Sender<Inbox>) -> Arc<Self> {
        Arc::new(Self {
            set: AtomicBool::new(false),
            wake: wake.clone(),
        })
    }
    fn store(&self, value: bool, order: Ordering) {
        self.set.store(value, order);
        let _ = self.wake.send(Inbox::Wake);
    }
    fn get(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }
}

/// The fake worker's incoming side, shared by its channel and any receiver
/// split off from it.
#[derive(Clone)]
struct FakeQueue {
    panic_recv: Arc<Flag>,
    exit: Arc<Flag>,
    killed: Arc<AtomicBool>,
    messages: Arc<Mutex<mpsc::Receiver<Inbox>>>,
}
impl FakeQueue {
    /// `None` blocks until a frame or the end of the channel, as a real
    /// worker's receiver does.
    fn next(&self, timeout: Option<Duration>) -> std::result::Result<WorkerMessage, ChannelError> {
        let messages = self.messages.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            assert!(!self.panic_recv.get(), "test channel panic");
            if self.exit.get() || self.killed.load(Ordering::SeqCst) {
                return Err(ChannelError::Closed);
            }
            let next = match timeout {
                Some(timeout) => messages.recv_timeout(timeout).map_err(|error| match error {
                    mpsc::RecvTimeoutError::Timeout => ChannelError::Timeout,
                    mpsc::RecvTimeoutError::Disconnected => ChannelError::Closed,
                }),
                None => messages.recv().map_err(|_| ChannelError::Closed),
            };
            match next? {
                Inbox::Frame(message) => return Ok(message),
                Inbox::PipeTail(message, pipe) => {
                    pipe.read_tail();
                    return Ok(message);
                }
                Inbox::Wake => {}
            }
        }
    }
}
impl WorkerReceiver for FakeQueue {
    fn recv(&mut self) -> std::result::Result<WorkerMessage, ChannelError> {
        self.next(None)
    }
}

struct FakeWorker {
    queue: FakeQueue,
    wake: mpsc::Sender<Inbox>,
    welcome: Welcome,
    parent: mpsc::Sender<ParentMessage>,
    events: Arc<Mutex<Vec<String>>>,
    pipe: Option<Arc<FullPipe>>,
    split: bool,
}
impl FakeWorker {
    fn input(&self) -> FakeInput {
        FakeInput {
            parent: self.parent.clone(),
            pipe: self.pipe.clone(),
            killed: self.queue.killed.clone(),
        }
    }
}

/// The fake worker's input side, written by its channel or by a writer split
/// off from it.
struct FakeInput {
    parent: mpsc::Sender<ParentMessage>,
    pipe: Option<Arc<FullPipe>>,
    killed: Arc<AtomicBool>,
}
impl WorkerWriter for FakeInput {
    fn send(&mut self, message: &ParentMessage) -> std::result::Result<(), ChannelError> {
        if matches!(message, ParentMessage::Deliver(_))
            && let Some(pipe) = &self.pipe
        {
            pipe.write();
            // A real write blocked on a full pipe fails once the kill closes
            // the pipe.
            if self.killed.load(Ordering::SeqCst) {
                return Err(ChannelError::Closed);
            }
        }
        self.parent
            .send(message.clone())
            .map_err(|_| ChannelError::Closed)
    }
}
impl WorkerChannel for FakeWorker {
    fn welcome(&self) -> &Welcome {
        &self.welcome
    }
    fn send(&mut self, message: &ParentMessage) -> std::result::Result<(), ChannelError> {
        if self.split {
            // As a real worker's: the input pipe went to the split writer.
            return Err(ChannelError::Closed);
        }
        self.input().send(message)
    }
    fn recv(&mut self, timeout: Duration) -> std::result::Result<WorkerMessage, ChannelError> {
        self.queue.next(Some(timeout))
    }
    fn receiver(&mut self) -> Box<dyn WorkerReceiver> {
        Box::new(self.queue.clone())
    }
    fn writer(&mut self) -> Option<Box<dyn WorkerWriter>> {
        self.split = true;
        Some(Box::new(self.input()))
    }
    fn kill(&mut self) {
        self.events.lock().unwrap().push("kill".into());
        // A killed worker's channel ends, which releases a blocked receive.
        self.queue.killed.store(true, Ordering::SeqCst);
        if let Some(pipe) = &self.pipe {
            pipe.close();
        }
        let _ = self.wake.send(Inbox::Wake);
    }
}
struct FakeSource(Mutex<Option<FakeWorker>>);
impl WorkerSource for FakeSource {
    fn worker(&self) -> std::result::Result<Box<dyn WorkerChannel>, ChannelError> {
        self.0
            .lock()
            .unwrap()
            .take()
            .map(|w| Box::new(w) as Box<dyn WorkerChannel>)
            .ok_or(ChannelError::Closed)
    }
}

struct Fixture {
    worker_panic: Arc<Flag>,
    worker_exit: Arc<Flag>,
    supervisor: Supervisor,
    worker: Frames,
    parent: mpsc::Receiver<ParentMessage>,
    attempts: mpsc::Receiver<Attempt>,
    custody_attempts: mpsc::Receiver<CustodyAttempt>,
    host: Arc<FakeTransport>,
    catalog: Arc<MockCatalog>,
    source: Arc<FakeSource>,
    clock: Clock,
    dir: PathBuf,
    pipe: Option<Arc<FullPipe>>,
}
impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "basal-supervisor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        Self::at(dir)
    }
    fn at(dir: PathBuf) -> Self {
        Self::at_with_provider(dir, None)
    }
    fn at_with_provider(dir: PathBuf, provider: Option<Arc<Provider>>) -> Self {
        let store = Arc::new(Store::open(dir.join("core.db"), Durability::throwaway()).unwrap());
        let events = Arc::new(Mutex::new(Vec::new()));
        let (worker, messages) = mpsc::channel();
        let (parent_tx, parent) = mpsc::channel();
        let (attempt_tx, attempts) = mpsc::channel();
        let (custody_tx, custody_attempts) = mpsc::channel();
        let hash = PreludeHash::of("parent's codemode prelude");
        let worker_panic = Flag::new(&worker);
        let worker_exit = Flag::new(&worker);
        let source = Arc::new(FakeSource(Mutex::new(Some(FakeWorker {
            queue: FakeQueue {
                panic_recv: worker_panic.clone(),
                exit: worker_exit.clone(),
                killed: Arc::new(AtomicBool::new(false)),
                messages: Arc::new(Mutex::new(messages)),
            },
            wake: worker.clone(),
            welcome: Welcome {
                protocol_version: PROTOCOL_VERSION,
                engine: "fake".into(),
                prelude_hash: PreludeHash::of("flow"),
                codemode_prelude_hash: hash,
                confinement: Confinement::None,
            },
            parent: parent_tx,
            events: events.clone(),
            pipe: None,
            split: false,
        }))));
        let catalog = Arc::new(MockCatalog::new());
        let host = Arc::new(FakeTransport {
            attempts: attempt_tx,
            events,
            registrations: Mutex::new(Vec::new()),
            catalog_error: AtomicBool::new(false),
            notes_present: AtomicBool::new(true),
            catalog_notices: Mutex::new(Vec::new()),
            catalog: catalog.clone(),
            catalog_tools: Mutex::new(BTreeMap::new()),
            broca_opted_in: AtomicBool::new(true),
            readiness: Mutex::new(None),
            readiness_clock: Mutex::new(None),
            store: store.clone(),
            provider: Mutex::new(provider),
            scope_end: Mutex::new(None),
            core_close: Mutex::new(None),
            closes: Mutex::new(Vec::new()),
            custody_controlled: AtomicBool::new(false),
            custody_attempts: custody_tx,
            custody_count: AtomicUsize::new(0),
            content_results: AtomicBool::new(false),
            hooks: Default::default(),
        });
        catalog.set_op(
            "notes",
            "read",
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        let clock = Clock::manual(100);
        let supervisor = Supervisor::new(
            store,
            host.clone(),
            source.clone(),
            clock.clone(),
            hash,
            ShellDenylist::default(),
        )
        .unwrap();
        Self {
            worker_panic,
            worker_exit,
            supervisor,
            worker: Frames(worker),
            parent,
            attempts,
            custody_attempts,
            host,
            catalog,
            source,
            clock,
            dir,
            pipe: None,
        }
    }
    fn start(&self, tools: &[(&str, &str, &str, Value)], limits: Limits, deadline: i64) {
        self.start_with(tools, Default::default(), limits, deadline);
    }
    fn start_with(
        &self,
        tools: &[(&str, &str, &str, Value)],
        unavailable: BTreeMap<String, Unavailable>,
        limits: Limits,
        deadline: i64,
    ) {
        let mut new = new_run("r");
        let limits_text = serde_json::to_string(&limits).unwrap();
        new.limits = &limits_text;
        new.catalog_digest = DIGEST;
        new.deadline_ms = deadline;
        self.host
            .store
            .write(|tx| store::insert_run(tx, &new, None))
            .unwrap();
        let Lookup::Found(run) = self.host.store.read(|c| store::lookup(c, "r")).unwrap() else {
            panic!()
        };
        let scope = RegisteredScope {
            selector: serde_json::from_value(
                json!({"owner":{"kind":"reserved","module_id":"core"}, "ref":"scope-r", "epoch":7}),
            )
            .unwrap(),
            targets: tools.iter().map(|t| t.1.to_string()).collect(),
        };
        for (_, module, op, _) in tools {
            self.host
                .catalog_tools
                .lock()
                .unwrap()
                .entry((*module).into())
                .or_default()
                .insert((*op).into());
        }
        let tools = tools
            .iter()
            .map(|(name, module, op, schema)| {
                (
                    name.to_string(),
                    Tool {
                        original_name: None,
                        routes: None,
                        classify_cost: self
                            .catalog
                            .tool_contract(module, op)
                            .unwrap()
                            .as_ref()
                            .is_some_and(crate::classify_cost::is_model_tool),
                        module: module.to_string(),
                        op: op.to_string(),
                        input_schema: compile_input_schema(schema).unwrap(),
                        result_format: self.host.content_results.load(Ordering::SeqCst).then_some(
                            cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1,
                        ),
                    },
                )
            })
            .collect();
        self.supervisor
            .start(
                *run,
                Start {
                    scope,
                    presets: Default::default(),
                    tools,
                    unavailable,
                    removed: Default::default(),
                    abilities: Default::default(),
                    checks: self.host.hooks.checks(),
                    limits,
                    wall_deadline_ms: deadline,
                    times: StartTimes::since(Instant::now()),
                },
            )
            .unwrap();
    }
    fn standard(&self) {
        self.start(
            &[("read", "notes", "read", json!({}))],
            Limits::default(),
            10_000,
        );
        let ParentMessage::Activate(request) = self.parent.recv_timeout(TIMEOUT).unwrap() else {
            panic!()
        };
        assert_eq!(request.profile, Profile::Codemode);
        assert_eq!(request.tools, ["read"]);
        assert_eq!(
            request.prelude_hash,
            PreludeHash::of("parent's codemode prelude")
        );
        assert_eq!(request.budgets.js_time_micros, 10_000_000);
        assert_eq!(request.budgets.memory_bytes, 64 * 1024 * 1024);
        assert_eq!(request.budgets.max_value_bytes, MAX_VALUE_BYTES as u32);
    }
    fn issue(&self, position: u64, name: &str, input: Value) {
        self.worker
            .send(WorkerMessage::HostCall(HostCall {
                position,
                kind: CallKind::Tool { name: name.into() },
                args: JsonText::new(input.to_string()).unwrap(),
            }))
            .unwrap();
    }
    fn delivery(&self) -> Delivery {
        let ParentMessage::Deliver(value) = self.parent.recv_timeout(TIMEOUT).unwrap() else {
            panic!()
        };
        value
    }
    fn attempt(&self) -> Attempt {
        self.attempts.recv_timeout(TIMEOUT).unwrap()
    }
    /// Makes a live driver commit what it holds in memory.
    fn save(&self) {
        let sender = self.supervisor.0.active.lock().unwrap().get("r").cloned();
        if let Some(sender) = sender {
            let (ack, saved) = mpsc::sync_channel(1);
            if sender.send(Event::Save(ack)).is_ok() {
                let saved = saved.recv_timeout(TIMEOUT);
                assert_ne!(saved, Err(mpsc::RecvTimeoutError::Timeout), "no save");
            }
        }
    }
    /// Keeps the timer from writing during this test, so only the program's
    /// own steps do.
    fn save_only_when_needed(&self) {
        *self.supervisor.0.save_interval.lock().unwrap() = Some(Duration::from_secs(3_600));
    }
    /// The run's calls as the store has them now.
    fn stored_calls(&self) -> Vec<store::CallRecord> {
        self.host.store.read(|c| store::calls(c, "r")).unwrap()
    }
    /// The run's calls, with those the driver has not committed yet.
    fn calls(&self) -> Vec<store::CallRecord> {
        self.save();
        self.stored_calls()
    }
    fn finish(&self, value: &str) {
        self.worker
            .send(WorkerMessage::Finished {
                activation_id: 1,
                result: ActivationResult::Completed {
                    value: JsonText::new(value).unwrap(),
                },
            })
            .unwrap();
    }
    /// The run's result, once its driver is done with it too. A completed
    /// program has its result before its scope is closed.
    fn terminal(&self) -> Value {
        let until = Instant::now() + TIMEOUT;
        loop {
            let value = self.supervisor.result("r").unwrap().unwrap();
            if value["status"] != "running" && self.supervisor.0.active.lock().unwrap().is_empty() {
                return value;
            }
            assert!(Instant::now() < until, "run did not terminate: {value}");
            thread::yield_now();
        }
    }
    fn assert_order(&self) {
        let until = Instant::now() + TIMEOUT;
        while !self.supervisor.0.active.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < until,
                "supervisor did not stop after termination"
            );
            thread::yield_now();
        }
        let events = self.host.events.lock().unwrap();
        let kill = events.iter().position(|e| e == "kill").unwrap();
        let release = events.iter().position(|e| e == "release").unwrap();
        assert!(kill < release, "kill must precede release: {events:?}");
        assert_eq!(events.iter().filter(|e| *e == "release").count(), 1);
        assert_eq!(
            self.host
                .store
                .read(|c| store::running_counts(c, store::RunOwner::Agent("agent")))
                .unwrap(),
            (0, 0)
        );
    }
    fn cleanup(&self, shutdown: bool) {
        if thread::panicking() {
            // Release the fake reader and wake the driver only after an assertion
            // has failed; normal teardown must still prove the real kill and join.
            self.worker_exit.store(true, Ordering::SeqCst);
            self.clock.set(i64::MAX);
            if let Some(pipe) = &self.pipe {
                pipe.close();
            }
        }
        let supervisor = self.supervisor.clone();
        teardown(move || {
            if shutdown {
                supervisor.shutdown().unwrap();
            } else {
                let _ = supervisor.cancel("r");
            }
        });
    }
}

#[path = "restart_tests.rs"]
mod restart;

#[path = "dollar_tests.rs"]
mod dollars;

#[path = "plugin_result_vectors.rs"]
mod plugin_result_vectors;

#[path = "hook_tests.rs"]
mod hooks;

#[test]
fn shutdown_joins_a_driver_after_its_active_slot_is_released() {
    let f = Fixture::new();
    let (entered, at_exit) = mpsc::channel();
    let release = Arc::new(std::sync::Barrier::new(2));
    let exiting = release.clone();
    *f.supervisor.0.before_exit.lock().unwrap() = Some(Arc::new(move || {
        entered.send(()).unwrap();
        exiting.wait();
    }));
    f.standard();
    f.finish("1");
    at_exit.recv_timeout(TIMEOUT).unwrap();
    assert!(f.supervisor.0.active.lock().unwrap().is_empty());
    let supervisor = f.supervisor.clone();
    let (done, finished) = mpsc::channel();
    let shutdown = thread::spawn(move || {
        supervisor.shutdown().unwrap();
        done.send(()).unwrap();
    });
    let prematurely_returned = finished.recv_timeout(Duration::from_secs(2)).is_ok();
    release.wait();
    shutdown.join().unwrap();
    assert!(
        !prematurely_returned,
        "shutdown returned while the driver still held its store"
    );
}

#[test]
fn shutdown_refuses_to_start_a_new_driver() {
    let f = Fixture::new();
    f.supervisor.shutdown().unwrap();
    f.host
        .store
        .write(|tx| store::insert_run(tx, &new_run("after-shutdown"), None))
        .unwrap();
    let Lookup::Found(run) = f
        .host
        .store
        .read(|conn| store::lookup(conn, "after-shutdown"))
        .unwrap()
    else {
        panic!("missing run")
    };
    let error = f.supervisor.start(*run, Start {
        scope: RegisteredScope {
            selector: serde_json::from_value(json!({"owner":{"kind":"reserved","module_id":"core"}, "ref":"scope-r", "epoch":7})).unwrap(),
            targets: Default::default(),
        },
        presets: Default::default(),
         tools: Default::default(), unavailable: Default::default(), removed: Default::default(), abilities: Default::default(), checks: None, limits: Limits::default(), wall_deadline_ms: 10000, times: StartTimes::since(Instant::now()),
    }).unwrap_err();
    assert_eq!(
        error.to_string(),
        CoreError::Invalid("codemode supervisor is stopped".into()).to_string()
    );
}

/// Drives a whole run on the test's own thread, where its log is captured.
#[test]
fn a_started_program_logs_its_start_once() {
    use basal_host::test_support::logs::CapturedLogs;
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| store::insert_run(tx, &new_run("r"), None))
        .unwrap();
    let Lookup::Found(run) = f.host.store.read(|c| store::lookup(c, "r")).unwrap() else {
        panic!("missing run")
    };
    let (events, receiver) = mpsc::channel();
    let start = Start {
        scope: RegisteredScope {
            selector: serde_json::from_value(
                json!({"owner":{"kind":"reserved","module_id":"core"},"ref":"r","epoch":7}),
            )
            .unwrap(),
            targets: Default::default(),
        },
        presets: Default::default(),
        tools: Default::default(),
        unavailable: Default::default(),
        removed: Default::default(),
        abilities: Default::default(),
        checks: None,
        limits: Limits::default(),
        wall_deadline_ms: 10_000,
        times: StartTimes::since(Instant::now()),
    };
    let mut driver = Driver::new(f.supervisor.0.clone(), *run, start, events, receiver);
    f.finish("1");
    let logs = CapturedLogs::new();
    driver.drive().unwrap();
    driver.stop_starter();
    driver.stop_reader();
    driver.stop_writer();
    let lines = logs.0.lock().unwrap();
    let starts: Vec<_> = lines
        .iter()
        .filter(|(_, line)| line.contains("program start"))
        .collect();
    assert_eq!(starts.len(), 1, "{lines:?}");
    assert!(starts[0].1.contains("run_id=\"r\""), "{}", starts[0].1);
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
    let until = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < until, "{what}");
        thread::yield_now();
    }
}

/// The scope of a run can fail to open before or after its worker is ready.
/// The worker must be ended in both cases.
#[test]
fn a_worker_whose_run_never_starts_is_ended() {
    let killed = |f: &Fixture| *f.host.events.lock().unwrap() == ["kill"];

    let ready = Fixture::new();
    let starting = ready.supervisor.start_worker("r");
    wait_until("the starter did not finish", || {
        ready.supervisor.0.drivers.lock().unwrap().threads[0].is_finished()
    });
    assert!(ready.source.0.lock().unwrap().is_none(), "no worker taken");
    drop(starting);
    assert!(killed(&ready), "a ready worker outlived its run");

    let late = Fixture::new();
    // Holding the source keeps the starter waiting for its worker.
    let source = late.source.0.lock().unwrap();
    drop(late.supervisor.start_worker("r"));
    drop(source);
    // Shutdown returns only once the starter has handed over or ended it.
    late.supervisor.shutdown().unwrap();
    assert!(killed(&late), "a late worker outlived its run");
}

#[test]
fn a_stopped_supervisor_asks_for_no_worker() {
    let f = Fixture::new();
    f.supervisor.shutdown().unwrap();
    drop(f.supervisor.start_worker("r"));
    assert!(f.supervisor.0.drivers.lock().unwrap().threads.is_empty());
    assert!(f.source.0.lock().unwrap().is_some());
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.cleanup(false);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn teardown_preserves_the_original_panic_when_cleanup_also_panics() {
    const CHILD: &str = "BASAL_CODEMODE_UNWIND_CHILD";
    if std::env::var_os(CHILD).is_some() {
        struct FailingCleanup;
        impl Drop for FailingCleanup {
            fn drop(&mut self) {
                teardown(|| panic!("cleanup failure"));
            }
        }
        let original = std::panic::catch_unwind(|| {
            let _cleanup = FailingCleanup;
            panic!("original failure");
        })
        .unwrap_err();
        assert_eq!(original.downcast_ref::<&str>(), Some(&"original failure"));
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "codemode::supervisor::tests::teardown_preserves_the_original_panic_when_cleanup_also_panics",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "cleanup aborted the child: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn teardown_still_propagates_cleanup_panics_without_an_existing_panic() {
    let failure = std::panic::catch_unwind(|| teardown(|| panic!("cleanup failure"))).unwrap_err();
    assert_eq!(failure.downcast_ref::<&str>(), Some(&"cleanup failure"));
}

fn rejection(delivery: Delivery, tool: &str, outcome: &str, code: &str) {
    assert_eq!(delivery.settlement, Settlement::Rejected);
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    assert_eq!(value["tool"], tool);
    assert_eq!(value["outcome"], outcome);
    assert_eq!(value["code"], code);
    assert!(!value["message"].as_str().unwrap().is_empty());
    assert_ne!(value["message"], value["code"]);
}

#[test]
fn supervisor_registers_routes_records_before_delivery_and_releases() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({"n":1}));
    let sent = f.attempt();
    assert_eq!(
        (sent.flow.as_str(), sent.module.as_str(), sent.op.as_str()),
        ("codemode:r", "notes", "read")
    );
    assert_eq!(sent.key, store::call_key("r", 0));
    assert_eq!(sent.input, json!({"n":1}));
    assert_eq!(sent.thread, "codemode:r:tool");
    let pending = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(pending["status"], "running");
    assert_eq!(
        pending["calls"][0],
        json!({"tool":"read", "outcome":"pending", "waited_on_person":false})
    );
    f.clock.advance(37);
    sent.reply.send(Ok(json!({"answer":42}))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    assert_eq!(f.calls()[0].duration_ms, Some(37));
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["value"], 42);
    assert_eq!(result["duration_ms"], 37);
    assert!(result.get("error").is_none());
    assert_eq!(result["description"], "count the notes");
    let registrations = f.host.registrations.lock().unwrap();
    assert_eq!(registrations.len(), 2);
    assert_eq!(registrations[0].0, "codemode:r");
    let scope = registrations[0].1.as_ref().unwrap();
    assert_eq!(
        serde_json::to_value(&scope.selector).unwrap(),
        json!({"owner":{"kind":"reserved","module_id":"core"},"ref":"scope-r","epoch":7})
    );
    assert!(scope.targets.contains("notes"));
    assert_eq!(registrations[1], ("codemode:r".into(), None));
    f.assert_order();
}

#[test]
fn raw_ops_and_all_primitives_are_profile_violations_without_rows_or_sends() {
    let mut kinds = vec![CallKind::Op {
        module: "notes".into(),
        op: "read".into(),
    }];
    for code in 1..=21 {
        if let Some(p) = Primitive::from_code(code) {
            kinds.push(CallKind::Primitive(p));
        }
    }
    for kind in kinds {
        let f = Fixture::new();
        f.standard();
        f.worker
            .send(WorkerMessage::HostCall(HostCall {
                position: 0,
                kind,
                args: JsonText::null(),
            }))
            .unwrap();
        let result = f.terminal();
        assert_eq!(result["status"], "failed");
        assert_eq!(result["error"]["code"], "profile_violation");
        assert!(f.calls().is_empty());
        assert!(f.attempts.try_recv().is_err());
        f.assert_order();
    }
}

#[test]
fn provider_restart_catalog_notice_resumes_once() {
    let f = Fixture::new();
    f.start(
        &[("returning", "notes", "returning", json!({}))],
        Limits::default(),
        60_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.host.notes_present.store(false, Ordering::SeqCst);
    f.issue(0, "returning", json!(null));
    f.console_handshake("waiting for provider");
    assert!(f.calls().is_empty(), "a waiting call has no row");
    assert!(f.parent.try_recv().is_err());
    assert!(f.attempts.try_recv().is_err());
    f.catalog.set_op(
        "notes",
        "returning",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.host.notes_present.store(true, Ordering::SeqCst);
    for notify in f.host.catalog_notices.lock().unwrap().clone() {
        notify();
    }
    f.attempt().reply.send(Ok(json!("back"))).unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(delivery.delivery_order, 1);
    assert_eq!(delivery.value.as_str(), "\"back\"");
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    assert!(f.attempts.try_recv().is_err());
    assert!(f.parent.try_recv().is_err());
}

impl Fixture {
    fn provider_restart_wait(&self, deadline: i64) {
        self.start(
            &[("read", "notes", "read", json!({}))],
            Limits::default(),
            deadline,
        );
        self.parent.recv_timeout(TIMEOUT).unwrap();
        self.host.notes_present.store(false, Ordering::SeqCst);
        self.issue(0, "read", json!(null));
        self.console_handshake("waiting for provider");
        assert!(self.calls().is_empty(), "a waiting call has no row");
        assert!(self.attempts.try_recv().is_err());
    }

    fn catalog_notice(&self) {
        for notify in self.host.catalog_notices.lock().unwrap().clone() {
            notify();
        }
    }

    fn assert_never_sent(&self, position: usize, outcome: Outcome) {
        let calls = self.calls();
        let call = &calls[position];
        assert_eq!(call.outcome, outcome);
        assert_eq!(call.intent_at, None);
        assert_eq!(call.entered_at, None);
        assert_eq!(call.duration_ms, None);
    }
}

#[test]
fn provider_restart_expires_after_fifteen_seconds() {
    let f = Fixture::new();
    f.provider_restart_wait(60_000);
    f.clock.set(15_099);
    f.console_handshake("still within hold");
    assert!(f.parent.try_recv().is_err());
    assert!(f.attempts.try_recv().is_err());
    f.clock.set(15_100);
    let delivery = f.delivery();
    rejection(
        delivery.clone(),
        "read",
        "tool_unavailable",
        "tool_unavailable",
    );
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    assert_eq!(
        value["detail"],
        json!({"reason":"provider_unavailable", "module":"notes", "retryable":true})
    );
    assert!(value["message"].as_str().unwrap().contains("notes"));
    f.assert_never_sent(0, Outcome::ToolUnavailable);
    f.finish("true");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["person_wait_ms"], 0);
    assert_eq!(f.calls().len(), 1);
    assert!(f.parent.try_recv().is_err());
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn provider_restart_fallback_timer_resumes_without_notice() {
    let f = Fixture::new();
    f.provider_restart_wait(60_000);
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.clock.advance(999);
    f.console_handshake("not due yet");
    assert!(f.attempts.try_recv().is_err());
    f.clock.advance(1);
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls().len(), 1);
}

#[test]
fn provider_restart_wall_budget_ends_without_send_or_person_wait() {
    let f = Fixture::new();
    f.provider_restart_wait(1_000);
    let blocked = f.block_handled();
    f.worker
        .send(WorkerMessage::Blocked { awaiting: vec![0] })
        .unwrap();
    blocked.recv_timeout(TIMEOUT).unwrap();
    assert!(f.supervisor.holds("r").is_empty());
    f.clock.set(1_000);
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(
        result["error"]["message"],
        "the program used up its running time, so it ended; read (call 1) was not sent while waiting for notes to reconnect"
    );
    assert_eq!(result["person_wait_ms"], 0);
    assert_eq!(result["calls"][0]["outcome"], "tool_unavailable");
    assert_eq!(result["calls"][0]["code"], "tool_unavailable");
    f.assert_never_sent(0, Outcome::ToolUnavailable);
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.catalog_notice();
    assert!(f.attempts.try_recv().is_err());
    assert!(f.parent.try_recv().is_err());
    f.assert_order();
}

#[test]
fn provider_restart_cancel_releases_without_send() {
    let f = Fixture::new();
    f.provider_restart_wait(60_000);
    assert_eq!(
        f.supervisor.cancel("r").unwrap().unwrap()["status"],
        "cancelled"
    );
    f.assert_never_sent(0, Outcome::Cancelled);
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.catalog_notice();
    assert!(f.attempts.try_recv().is_err());
    assert!(f.parent.try_recv().is_err());
    f.assert_order();
}

#[test]
fn provider_restart_missing_op_is_removed_immediately() {
    let f = Fixture::new();
    f.start(
        &[("removed", "notes", "gone", json!({}))],
        Limits::default(),
        60_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "removed", json!(null));
    let delivery = f.delivery();
    rejection(
        delivery.clone(),
        "removed",
        "tool_unavailable",
        "tool_unavailable",
    );
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    assert_eq!(
        value["detail"],
        json!({"reason":"tool_removed", "module":"notes", "retryable":false})
    );
    let message = value["message"].as_str().unwrap();
    assert!(message.contains("removed") && message.contains("notes"));
    f.assert_never_sent(0, Outcome::ToolUnavailable);
    assert_eq!(f.clock.now_ms(), 100);
    assert!(f.attempts.try_recv().is_err());
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn provider_restart_unreadable_catalog_holds_then_recovers() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits::default(),
        60_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.host.catalog_error.store(true, Ordering::SeqCst);
    f.issue(0, "read", json!(null));
    f.console_handshake("catalog unavailable");
    assert!(f.calls().is_empty(), "a waiting call has no row");
    assert!(f.parent.try_recv().is_err());
    f.clock.advance(5_000);
    f.console_handshake("catalog still unavailable");
    assert!(f.parent.try_recv().is_err());
    f.host.catalog_error.store(false, Ordering::SeqCst);
    f.catalog_notice();
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls().len(), 1);
}

#[test]
fn provider_restart_queued_call_rechecks_and_holds_at_dispatch() {
    let f = Fixture::new();
    f.standard();
    let mut sent = Vec::new();
    for position in 0..8 {
        f.issue(position, "read", json!(null));
        sent.push(f.attempt());
    }
    f.issue(8, "read", json!(null));
    f.console_handshake("queued");
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    f.host.notes_present.store(false, Ordering::SeqCst);
    sent.pop().unwrap().reply.send(Ok(json!(true))).unwrap();
    f.delivery();
    f.console_handshake("queue held at dispatch");
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    assert!(f.attempts.try_recv().is_err());
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.catalog_notice();
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().position, 8);
    for attempt in sent {
        attempt.reply.send(Ok(json!(true))).unwrap();
        f.delivery();
    }
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls().len(), 9);
    assert!(f.parent.try_recv().is_err());
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn provider_restart_holds_occupy_all_in_flight_slots() {
    let f = Fixture::new();
    f.provider_restart_wait(60_000);
    for position in 1..9 {
        f.issue(position, "read", json!(null));
    }
    f.console_handshake("eight holds and one queued");
    f.host.notes_present.store(true, Ordering::SeqCst);
    f.catalog_notice();
    let mut sent = Vec::new();
    for _ in 0..8 {
        sent.push(f.attempt());
    }
    assert!(f.attempts.try_recv().is_err());
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    sent.pop().unwrap().reply.send(Ok(json!(true))).unwrap();
    f.delivery();
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    f.delivery();
    for attempt in sent {
        attempt.reply.send(Ok(json!(true))).unwrap();
        f.delivery();
    }
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls().len(), 9);
}

#[test]
fn provider_restart_catalog_subscription_is_weak_and_once_per_supervisor() {
    let f = Fixture::new();
    let host = f.host.clone();
    let shared = Arc::downgrade(&f.supervisor.0);
    assert_eq!(host.catalog_notices.lock().unwrap().len(), 1);
    f.standard();
    assert_eq!(host.catalog_notices.lock().unwrap().len(), 1);
    f.supervisor.cancel("r").unwrap();
    f.assert_order();
    f.cleanup(true);
    drop(f);
    assert!(shared.upgrade().is_none());
    for notify in host.catalog_notices.lock().unwrap().clone() {
        notify();
    }
}

#[test]
fn per_call_checks_are_ordered_and_never_write_intent_before_readiness() {
    let f = Fixture::new();
    f.start(
        &[
            ("strict", "notes", "read", json!({"type":"integer"})),
            ("shell", "aft", "bash", json!({})),
            ("marked", "notes", "shell", json!({})),
            ("absent", "notes", "missing", json!({})),
        ],
        Limits::default(),
        10_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.catalog.set_op(
        "notes",
        "shell",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: true,
        },
    );
    f.host.catalog_error.store(true, Ordering::SeqCst);
    for (position, name, input, outcome, code) in [
        (0, "unknown", json!(null), "refused", "unknown_tool"),
        (1, "strict", json!("bad"), "refused", "invalid_input"),
    ] {
        f.issue(position, name, input);
        rejection(f.delivery(), name, outcome, code);
    }
    f.issue(2, "shell", json!(null));
    f.console_handshake("catalog read failed");
    assert_eq!(f.calls().len(), 2, "a waiting call has no row");
    assert!(
        f.host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "catalog")
            .count()
            == 1
    );
    f.host.catalog_error.store(false, Ordering::SeqCst);
    f.catalog_notice();
    rejection(
        f.delivery(),
        "shell",
        "tool_unavailable",
        "tool_unavailable",
    );
    for (position, name, code) in [
        (3, "shell", "tool_unavailable"),
        (5, "absent", "tool_unavailable"),
    ] {
        f.issue(position, name, json!(null));
        rejection(f.delivery(), name, "tool_unavailable", code);
    }
    f.issue(4, "marked", json!(null));
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    *f.host.readiness.lock().unwrap() = Some(FlowRefusal::new(
        RefusalReason::NoFlowScope,
        "notes",
        "read",
    ));
    f.issue(6, "strict", json!(1));
    rejection(
        f.delivery(),
        "strict",
        "tool_unavailable",
        "tool_unavailable",
    );
    assert_eq!(f.calls().len(), 7);
    assert!(
        f.calls()
            .iter()
            .filter(|c| c.tool != "marked")
            .all(|c| c.intent_at.is_none() && c.duration_ms.is_none())
    );
    assert!(f.attempts.try_recv().is_err());
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn invalid_input_reports_the_unique_action_form_without_echoing_arguments() {
    let f = Fixture::new();
    let forms = json!({"anyOf":[
        {"type":"object","properties":{"action":{"enum":["create","append"]},"request_id":{}},"additionalProperties":false},
        {"type":"object","properties":{"action":{"enum":["create","list","read","append"]},"after":{"type":"string"},"state":{}},"additionalProperties":false}
    ]});
    f.start(&[("ask", "notes", "ask", forms)], Limits::default(), 10_000);
    f.parent.recv_timeout(TIMEOUT).unwrap();
    for (i, (args, path, problem)) in [
        (
            json!({"action":"list","limit":60}),
            "/limit",
            "unexpected field",
        ),
        (
            json!({"action":"list","after":{"after":"private-cursor"}}),
            "/after",
            "expected string, got object",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        f.issue(i as u64, "ask", args);
        let delivery = f.delivery();
        let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        rejection(delivery, "ask", "refused", "invalid_input");
        let message = value["message"].as_str().unwrap();
        assert_eq!(
            message,
            format!(
                "ask: invalid input: action=list: {path}: {problem}. Form fields: action, after, state."
            )
        );
        assert_eq!(
            value["detail"]["properties"],
            json!(["action", "after", "state"])
        );
        assert_eq!(value["detail"]["errors"][0]["path"], path);
        assert!(!value.to_string().contains("private-cursor"));
    }
    assert!(f.attempts.try_recv().is_err());
    assert!(f.calls().iter().all(|call| call.intent_at.is_none()));
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn invalid_input_selects_only_an_unambiguous_root_form() {
    let schema = compile_input_schema(&json!({"oneOf":[
        {"properties":{"op":{"const":"open"},"path":{"description":"File to open"}},"required":["path"]},
        {"properties":{"op":{"const":"list"},"dir":{}},"required":["dir"]}
    ]})).unwrap();
    let mapped = invalid_input("files", &schema, Ok(&json!({"op":"open"})));
    assert!(
        mapped.message.contains("File to open"),
        "{}",
        mapped.message
    );
    assert_eq!(mapped.detail.unwrap()["required"], json!(["path"]));

    let schema = compile_input_schema(&json!({"anyOf":[
        {"properties":{"op":{"enum":["add","edit"]}},"required":["id"]},
        {"properties":{"op":{"enum":["edit","read"]}},"required":["path"]}
    ]}))
    .unwrap();
    for input in [
        json!({"op":"edit","text":"private"}),
        json!({"op":"other"}),
        json!({}),
    ] {
        let mapped = invalid_input("files", &schema, Ok(&input));
        assert_eq!(mapped.detail.unwrap()["properties"], json!([]));
        assert_eq!(
            mapped.message,
            "files: invalid input: no input form matches; check the fields for this operation."
        );
    }
}

/// Mail and browser tools declare every field at the top and put only the rules
/// of each action into `oneOf`.
#[test]
fn invalid_input_names_the_missing_field_of_an_action_with_shared_fields() {
    let schema = compile_input_schema(&json!({"type":"object","properties":{
        "action":{"enum":["list","open"]}, "revision":{"type":"string"},
        "cursor":{"type":"string"}, "message_ref":{"type":"string","description":"from the list"}
    },"required":["action","revision"],"additionalProperties":false,"oneOf":[
        {"properties":{"action":{"const":"list"}},"not":{"required":["message_ref"]}},
        {"properties":{"action":{"const":"open"}},"required":["message_ref"],
            "not":{"required":["cursor"]}}
    ]}))
    .unwrap();
    let mapped = invalid_input(
        "mail_gmail",
        &schema,
        Ok(&json!({"action":"open","revision":"7"})),
    );
    assert_eq!(
        mapped.message,
        "mail_gmail: invalid input: action=open: missing required field \"message_ref\" (from the list). Form fields: action (required), message_ref (required), revision (required)."
    );

    // The rule of the action forbids a field that the tool has.
    let mapped = invalid_input(
        "mail_gmail",
        &schema,
        Ok(&json!({"action":"list","revision":"7","message_ref":"private-ref"})),
    );
    assert_eq!(
        mapped.message,
        "mail_gmail: invalid input: action=list: /message_ref: not allowed for this action. Form fields: action (required), cursor, revision (required)."
    );

    let schema = compile_input_schema(&json!({"type":"object","properties":{
        "action":{"enum":["list","open"]}, "from":{"type":"string"}, "to":{"type":"string"}
    },"oneOf":[
        {"properties":{"action":{"const":"list"}},
            "not":{"anyOf":[{"required":["from"]},{"required":["to"]}]}},
        {"properties":{"action":{"const":"open"}},"not":{"required":["from","to"]}}
    ]}))
    .unwrap();
    let message = |input: Value| invalid_input("mail", &schema, Ok(&input)).message;
    assert_eq!(
        message(json!({"action":"list","to":"private"})),
        "mail: invalid input: action=list: /to: not allowed for this action. Form fields: action."
    );
    // Either field alone is allowed here, so neither may be called forbidden.
    let combined = message(json!({"action":"open","from":"private","to":"private"}));
    assert!(
        !combined.contains("not allowed for this action"),
        "{combined}"
    );
    assert!(
        combined.contains("Form fields: action, from, to"),
        "{combined}"
    );
    assert!(!combined.contains("private"), "{combined}");
}

#[test]
fn invalid_input_names_schema_errors_and_fields_without_sending_or_storing_detail() {
    let f = Fixture::new();
    f.start(
        &[(
            "read",
            "notes",
            "read",
            json!({"type":"object", "properties":{
                "path":{"type":"string"}, "startLine":{"type":"integer"},
                "endLine":{"type":"integer"}, "offset":{"type":"integer"},
                "limit":{"type":"integer"}}, "required":["path"], "additionalProperties":false}),
        )],
        Limits::default(),
        10_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({"filePath":"Cargo.toml"}));
    let delivery = f.delivery();
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    rejection(delivery, "read", "refused", "invalid_input");
    let message = value["message"].as_str().unwrap();
    assert!(message.starts_with("read: invalid input: "), "{message}");
    assert!(
        message.contains("missing required field \"path\""),
        "{message}"
    );
    assert!(message.contains("'filePath' was unexpected"), "{message}");
    assert!(
        message.contains("read takes: endLine, limit, offset, path (required), startLine."),
        "{message}"
    );
    assert_eq!(value["detail"]["tool"], "read");
    assert_eq!(
        value["detail"]["properties"],
        json!(["endLine", "limit", "offset", "path", "startLine"])
    );
    assert_eq!(value["detail"]["required"], json!(["path"]));
    let errors = value["detail"]["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 2);
    assert!(errors.iter().all(|error| error["path"] == ""));
    assert!(
        errors
            .iter()
            .any(|error| error["message"].as_str().unwrap().contains("\"path\""))
    );
    assert!(
        errors
            .iter()
            .any(|error| error["message"].as_str().unwrap().contains("filePath"))
    );
    assert!(f.attempts.try_recv().is_err());
    assert!(!f.host.events.lock().unwrap().iter().any(|e| e == "catalog"));
    let calls = f.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].outcome, Outcome::Refused);
    assert_eq!(calls[0].code.as_deref(), Some("invalid_input"));
    assert!(calls[0].intent_at.is_none());
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::ScriptHostRejection {
                position: 0,
                message: "HostError: invalid_input".into(),
            }),
        })
        .unwrap();
    let result = f.terminal();
    assert_eq!(result["error"]["code"], "invalid_input");
    assert_eq!(
        result["error"]["message"],
        format!("read (call 1) failed: {message}")
    );
    assert!(result["calls"][0].get("message").is_none());
    assert!(result["calls"][0].get("detail").is_none());
}

#[test]
fn invalid_input_enum_lists_all_action_values_with_discriminated_branches() {
    let actions: Vec<String> = (0..22).map(|i| format!("action_{i:02}")).collect();
    let branches: Vec<Value> = actions
        .iter()
        .map(|action| {
            json!({
                "properties":{"action":{"const":action}}, "required":["action"]
            })
        })
        .collect();
    let schema = compile_input_schema(&json!({"type":"object", "properties":{
        "action":{"enum":actions}}, "required":["action"], "oneOf":branches}))
    .unwrap();
    let input = json!({"action":"tabs"});
    let kinds: Vec<_> = schema
        .iter_errors(&input)
        .map(|e| e.kind().keyword().to_owned())
        .collect();
    assert!(kinds.contains(&"enum".to_owned()), "{kinds:?}");
    assert!(kinds.contains(&"oneOf".to_owned()), "{kinds:?}");
    let mapped = invalid_input("browser_use", &schema, Ok(&input));
    let detail = mapped.detail.unwrap();
    let error = detail["errors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|error| error.get("allowed").is_some())
        .unwrap();
    assert_eq!(error["allowed"], json!(actions));
    for action in &actions {
        assert!(mapped.message.contains(action), "{}", mapped.message);
    }
    assert!(mapped.message.contains("/action: must be one of:"));
}

#[test]
fn invalid_input_enum_limits_values_and_reports_remaining_count() {
    let actions: Vec<String> = (0..100)
        .map(|i| format!("action_{i:03}_{}", "x".repeat(15)))
        .collect();
    let schema = compile_input_schema(&json!({"properties":{"action":{"enum":actions}}})).unwrap();
    let mapped = invalid_input("tool", &schema, Ok(&json!({"action":"wrong"})));
    let detail = mapped.detail.unwrap();
    let error = &detail["errors"][0];
    let allowed = error["allowed"].as_array().unwrap();
    assert!(allowed.len() < actions.len());
    assert_eq!(
        allowed,
        &actions[..allowed.len()]
            .iter()
            .map(|s| json!(s))
            .collect::<Vec<_>>()
    );
    assert!(error["allowed"].to_string().len() <= 600);
    let list = error["message"]
        .as_str()
        .unwrap()
        .strip_prefix("must be one of: ")
        .unwrap();
    assert!(json!(list).to_string().len() <= 600);
    assert!(error["message"].as_str().unwrap().ends_with(&format!(
        "… ({} more; see the tool's description)",
        actions.len() - allowed.len()
    )));
    assert!(mapped.message.ends_with(". tool takes: action."));
}

#[test]
fn invalid_input_missing_description_and_other_errors() {
    let schema = compile_input_schema(&json!({"properties":{"outer":{"type":"object",
        "properties":{"path":{"description":"File to read"}, "count":{"type":"integer"}},
        "required":["path"]}}}))
    .unwrap();
    let mapped = invalid_input("read", &schema, Ok(&json!({"outer":{"count":"bad"}})));
    let detail = mapped.detail.unwrap();
    let errors = detail["errors"].as_array().unwrap();
    assert!(errors.iter().any(|e| e["message"]
        == "missing required field \"path\" (File to read)"
        && e["description"] == "File to read"));
    assert!(errors.iter().any(
        |e| e["path"] == "/outer/count" && e["message"] == "\"bad\" is not of type \"integer\""
    ));
}

#[test]
fn invalid_input_detail_and_message_are_bounded_for_many_errors_and_unknown_properties() {
    let properties: serde_json::Map<String, Value> = (0..50)
        .map(|i| (format!("field_{i:02}_\n雪"), json!({"type":"integer"})))
        .collect();
    let required: Vec<_> = properties.keys().cloned().collect();
    let schema = compile_input_schema(&json!({"type":"object", "properties":properties,
        "required":required, "additionalProperties":false}))
    .unwrap();
    let unknown: serde_json::Map<String, Value> = (0..50)
        .map(|i| (format!("unknown_{i}_{}", "雪\n".repeat(100)), json!(null)))
        .collect();
    let wrong_types: serde_json::Map<String, Value> = properties
        .keys()
        .map(|name| (name.clone(), json!("wrong type")))
        .collect();
    for input in [json!(unknown), json!(wrong_types)] {
        let mapped = invalid_input(&"r".repeat(128), &schema, Ok(&input));
        let detail = mapped.detail.unwrap();
        assert!(mapped.message.len() <= 1024, "{}", mapped.message.len());
        assert!(
            detail.to_string().len() <= 1024,
            "{}",
            detail.to_string().len()
        );
        let errors = detail["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 5);
        for error in errors {
            assert!(error["path"].to_string().len() <= 34);
            assert!(error["message"].to_string().len() <= 82);
        }
        assert!(detail["properties"].as_array().unwrap().len() < 50);
        assert!(detail["required"].as_array().unwrap().len() < 50);
    }
    let schema =
        compile_input_schema(&json!({"properties":{"path":{}}, "additionalProperties":false}))
            .unwrap();
    let detail = invalid_input("read", &schema, Ok(&json!(unknown)))
        .detail
        .unwrap();
    assert!(detail.to_string().len() <= 1024);
    assert_eq!(detail["errors"].as_array().unwrap().len(), 1);
    assert!(
        detail["errors"][0]["message"]
            .as_str()
            .unwrap()
            .ends_with('…')
    );
}

#[test]
fn invalid_input_lists_only_own_top_level_properties_and_required() {
    let schema = compile_input_schema(&json!({
        "$defs":{"args":{"properties":{"referenced":{}}, "required":["referenced"]}},
        "$ref":"#/$defs/args",
        "properties":{"own":{"properties":{"nested":{}}}}, "required":["own"]
    }))
    .unwrap();
    let mapped = invalid_input("read", &schema, Ok(&json!({})));
    let detail = mapped.detail.unwrap();
    assert_eq!(detail["properties"], json!(["own"]));
    assert_eq!(detail["required"], json!(["own"]));
    assert!(mapped.message.ends_with("read takes: own (required)."));
}

#[test]
fn deeply_nested_json_is_refused_for_its_depth() {
    let nested = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    for (levels, kept) in [(127, true), (128, false)] {
        let f = Fixture::new();
        f.standard();
        f.worker
            .send(WorkerMessage::HostCall(HostCall {
                position: 0,
                kind: CallKind::Tool {
                    name: "read".into(),
                },
                args: JsonText::new(nested(levels)).unwrap(),
            }))
            .unwrap();
        if kept {
            f.attempt().reply.send(Ok(json!(1))).unwrap();
            assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
        } else {
            let value: Value = serde_json::from_str(f.delivery().value.as_str()).unwrap();
            assert_eq!(value["code"], "invalid_input");
            assert_eq!(
                value["message"],
                "read: arguments are nested deeper than 127 levels"
            );
        }
        f.finish(&nested(levels));
        let result = f.terminal();
        if kept {
            assert_eq!(result["status"], "completed");
        } else {
            assert_eq!(result["error"]["code"], "result_not_json");
            assert_eq!(
                result["error"]["message"],
                "The program finished and its tool calls ran. Its return value is nested deeper than Basal can keep (127 levels). Return a flatter value."
            );
        }
    }
}

#[test]
fn invalid_input_parse_failure_names_tool_without_sending() {
    let f = Fixture::new();
    f.standard();
    f.worker
        .send(WorkerMessage::HostCall(HostCall {
            position: 0,
            kind: CallKind::Tool {
                name: "read".into(),
            },
            args: JsonText::new("{not JSON").unwrap(),
        }))
        .unwrap();
    let delivery = f.delivery();
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    rejection(delivery, "read", "refused", "invalid_input");
    assert_eq!(value["message"], "read: arguments are not valid JSON");
    assert_eq!(
        value["detail"],
        json!({"tool":"read", "errors":[{"path":"", "message":"arguments are not valid JSON"}], "properties":[], "required":[]})
    );
    assert!(f.attempts.try_recv().is_err());
    assert_eq!(f.calls()[0].outcome, Outcome::Refused);
    assert!(f.calls()[0].intent_at.is_none());
}

#[test]
fn valid_schema_input_dispatches_and_delivers_unchanged() {
    let f = Fixture::new();
    f.start(&[("read", "notes", "read", json!({"type":"object", "properties":{"path":{"type":"string"}}, "required":["path"], "additionalProperties":false}))], Limits::default(), 10_000);
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({"path":"Cargo.toml"}));
    f.attempt()
        .reply
        .send(Ok(json!({"text":"contents"})))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(
        serde_json::from_str::<Value>(delivery.value.as_str()).unwrap(),
        json!({"text":"contents"})
    );
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn two_hundred_refusals_count_and_the_next_invocation_has_no_row() {
    let f = Fixture::new();
    f.standard();
    for n in 0..200 {
        f.issue(n, "absent", json!(null));
        rejection(f.delivery(), "absent", "refused", "unknown_tool");
    }
    assert_eq!(f.calls().len(), 200);
    f.issue(200, "absent", json!(null));
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:tool_calls");
    assert_eq!(result["error"]["code"], "budget_exhausted:tool_calls");
    assert_eq!(f.calls().len(), 200);
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn eight_in_flight_queue_fifo_and_completion_drains_unawaited_calls() {
    let f = Fixture::new();
    f.standard();
    let mut held = Vec::new();
    for n in 0..8 {
        f.issue(n, "read", json!(n));
        held.push(f.attempt());
    }
    for n in 8..11 {
        f.issue(n, "read", json!(n));
    }
    f.console_handshake("queued");
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "running"
    );
    assert!(f.attempts.try_recv().is_err());
    f.finish("7");
    for n in 8..11 {
        held.pop().unwrap().reply.send(Ok(json!(true))).unwrap();
        f.delivery();
        let next = f.attempt();
        assert_eq!(next.input, json!(n));
        held.push(next);
    }
    for sent in held {
        sent.reply.send(Ok(json!(true))).unwrap();
        f.delivery();
    }
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(f.calls().len(), 11);
    assert!(f.calls().iter().all(|c| c.outcome == Outcome::Ok));
    f.assert_order();
}

#[test]
fn queue_byte_cap_is_inclusive_and_overflow_has_no_row_or_intent() {
    let f = Fixture::new();
    f.standard();
    let mut held = Vec::new();
    for n in 0..8 {
        f.issue(n, "read", json!(n));
        held.push(f.attempt());
    }
    let input = Value::String("x".repeat(MAX_VALUE_BYTES - 2));
    assert_eq!(input.to_string().len(), MAX_VALUE_BYTES);
    for n in 8..12 {
        f.issue(n, "read", input.clone());
    }
    f.console_handshake("queued");
    f.issue(12, "read", json!(0));
    rejection(f.delivery(), "read", "refused", "queue_full");
    assert_eq!(f.calls().len(), 8);
    assert!(f.attempts.try_recv().is_err());
    let result = f.supervisor.cancel("r").unwrap().unwrap();
    assert_eq!(result["status"], "cancelled");
    assert_eq!(f.calls().len(), 12);
    for position in 8..12 {
        f.assert_never_sent(position, Outcome::Cancelled);
    }
    drop(held);
}

#[test]
fn input_and_answer_at_one_mib_pass_but_larger_answer_rejects() {
    let f = Fixture::new();
    f.standard();
    let cap = Value::String("x".repeat(MAX_VALUE_BYTES - 2));
    f.issue(0, "read", cap.clone());
    let sent = f.attempt();
    assert_eq!(sent.input.to_string().len(), MAX_VALUE_BYTES);
    sent.reply.send(Ok(cap)).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.issue(1, "read", json!(null));
    f.attempt()
        .reply
        .send(Ok(Value::String("x".repeat(MAX_VALUE_BYTES - 1))))
        .unwrap();
    rejection(f.delivery(), "read", "error", "value_too_large");
    assert_eq!(f.calls()[1].outcome, Outcome::Error);
    f.finish("true");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn every_non_scope_wire_error_is_recorded_then_rejected_without_ending_run() {
    let f = Fixture::new();
    f.standard();
    let mut cases = vec![
        (
            WireError::NeverSent("offline".into()),
            "tool_unavailable",
            "tool_unavailable",
        ),
        (
            WireError::Unknown("lost".into()),
            "outcome_unknown",
            "connection_lost",
        ),
        (
            WireError::TimedOut("late".into()),
            "outcome_unknown",
            "reply_timeout",
        ),
        (
            WireError::Unreadable("bad".into()),
            "outcome_unknown",
            "reply_unreadable",
        ),
        (
            WireError::Refused {
                code: "denied".into(),
                message: "no".into(),
            },
            "denied",
            "denied",
        ),
        (
            WireError::RefusedDetails {
                code: "detail_denied".into(),
                message: "no".into(),
                detail: json!({}),
            },
            "error",
            "detail_denied",
        ),
    ];
    use RefusalReason::*;
    for reason in [
        ScopeNotCarrier,
        ScopeEpochRequired,
        ScopeUnsupported,
        TargetFlowUnsupported,
        ResourceBusy,
        ModuleGrantAbsent,
        AgentGrantAbsent,
        NoFlowScope,
        AgentRetired,
        FlowScopeRequired,
        ConsentUnavailable,
    ] {
        let (outcome, code) = if reason == ConsentUnavailable {
            ("refused", "consent_unavailable")
        } else {
            ("tool_unavailable", "tool_unavailable")
        };
        cases.push((
            WireError::Typed(FlowRefusal::new(reason, "notes", "read")),
            outcome,
            code,
        ));
    }
    for (n, (error, outcome, code)) in cases.into_iter().enumerate() {
        f.issue(n as u64, "read", json!(null));
        f.attempt().reply.send(Err(error)).unwrap();
        rejection(f.delivery(), "read", outcome, code);
        let call = &f.calls()[n];
        assert_eq!(call.outcome.as_str(), outcome);
        assert_eq!(call.code.as_deref(), Some(code));
        assert_eq!(
            f.supervisor.result("r").unwrap().unwrap()["status"],
            "running"
        );
    }
    f.finish("1");
    assert_eq!(f.terminal()["status"], "completed");
}

/// A provider refusal reaches the program with its own code, message and
/// detail. A codemode run has no flow, so basal's flow-refusal message would
/// misdescribe the refusal, and dropping the detail would hide what the
/// provider said.
#[test]
fn a_provider_refusal_keeps_the_provider_code_message_and_detail() {
    let detail = json!({"scope_kind":"codemode","code":"flow_scope_required"});
    let mapped = map_answer(Err(WireError::RefusedDetails {
        code: "flow_scope_required".into(),
        message: "provider's own text".into(),
        detail: detail.clone(),
    }));
    assert_eq!(mapped.outcome, Outcome::Error);
    assert_eq!(mapped.code.as_deref(), Some("flow_scope_required"));
    assert_eq!(mapped.message, "provider's own text");
    assert_eq!(mapped.detail, Some(detail));
    assert!(!mapped.scope_loss);
}

#[test]
fn each_scope_loss_records_the_refusal_preserves_earlier_ok_and_interrupts() {
    // ScopeChanged is not here: it leaves the run scope live, so it ends only
    // its call (see the next test).
    for reason in [
        RefusalReason::ScopeEnded,
        RefusalReason::ScopeNotLive,
        RefusalReason::ScopeNotSynced,
    ] {
        let f = Fixture::new();
        f.standard();
        f.issue(0, "read", json!(null));
        f.attempt().reply.send(Ok(json!(1))).unwrap();
        f.delivery();
        f.issue(1, "read", json!(null));
        f.attempt()
            .reply
            .send(Err(WireError::Typed(FlowRefusal::new(
                reason, "notes", "read",
            ))))
            .unwrap();
        let result = f.terminal();
        assert_eq!(result["status"], "interrupted");
        assert_eq!(result["error"]["code"], reason.as_str());
        assert_eq!(f.calls()[0].outcome, Outcome::Ok);
        assert_eq!(f.calls()[1].outcome, Outcome::Refused);
        assert_eq!(f.calls()[1].code.as_deref(), Some(reason.as_str()));
        assert!(f.parent.try_recv().is_err());
        f.assert_order();
    }
}

/// A `scope_changed` that reaches the supervisor came after the transport's
/// one re-open, or from the provider after it received the request. Either way
/// the call is refused, it is not dispatched again, and the run goes on.
#[test]
fn scope_changed_refuses_only_its_call_and_the_run_continues() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!(null));
    f.attempt()
        .reply
        .send(Err(WireError::Typed(FlowRefusal::new(
            RefusalReason::ScopeChanged,
            "notes",
            "read",
        ))))
        .unwrap();
    rejection(f.delivery(), "read", "refused", "scope_changed");
    assert!(
        f.attempts.try_recv().is_err(),
        "the call is not dispatched again"
    );
    assert_eq!(f.calls()[0].outcome, Outcome::Refused);
    assert_eq!(f.calls()[0].code.as_deref(), Some("scope_changed"));
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "running"
    );
    f.issue(1, "read", json!(null));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    assert_eq!(f.calls()[1].outcome, Outcome::Ok);
    f.finish("1");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn closed_scope_without_another_dispatch_still_completes() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!(null));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    *f.host.readiness.lock().unwrap() =
        Some(FlowRefusal::new(RefusalReason::ScopeEnded, "notes", "read"));
    f.finish("2");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn cancel_settles_sent_and_queued_calls_never_sends_queue_or_records_late_answer() {
    let f = Fixture::new();
    f.standard();
    let mut held = Vec::new();
    for n in 0..8 {
        f.issue(n, "read", json!(n));
        held.push(f.attempt());
    }
    f.issue(8, "read", json!(8));
    f.console_handshake("queued");
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    f.clock.advance(19);
    let result = f.supervisor.cancel("r").unwrap().unwrap();
    assert_eq!(result["status"], "cancelled");
    assert!(result.get("error").is_none());
    for call in &f.calls()[..8] {
        assert_eq!(call.outcome, Outcome::OutcomeUnknown);
        assert_eq!(call.code.as_deref(), Some("no_outcome"));
        assert_eq!(call.duration_ms, Some(19));
    }
    assert_eq!(f.calls()[8].outcome, Outcome::Cancelled);
    assert_eq!(f.calls()[8].duration_ms, None);
    let before = f.calls();
    for sent in held {
        sent.reply.send(Ok(json!("late"))).unwrap();
    }
    assert_eq!(f.calls(), before);
    assert!(f.attempts.try_recv().is_err());
    assert_eq!(f.supervisor.cancel("r").unwrap(), Some(result));
    assert_eq!(f.supervisor.cancel("unknown").unwrap(), None);
    f.assert_order();
}

#[test]
fn output_cap_is_inclusive_truncates_whole_lines_once_and_survives_wall_kill() {
    let f = Fixture::new();
    f.standard();
    let kept = format!("{}\n", "x".repeat(65_535));
    f.worker
        .send(WorkerMessage::Console { line: kept.clone() })
        .unwrap();
    f.worker
        .send(WorkerMessage::Console {
            line: "drop\n".into(),
        })
        .unwrap();
    f.worker
        .send(WorkerMessage::Console {
            line: "also drop\n".into(),
        })
        .unwrap();
    f.issue(0, "read", json!(null));
    let held = f.attempt();
    let running = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(running["output"], kept);
    assert_eq!(running["warnings"].as_array().unwrap().len(), 1);
    f.clock.set(10_000);
    let result = f.terminal();
    assert_eq!(result["output"], kept);
    assert_eq!(result["warnings"], running["warnings"]);
    assert_eq!(result["status"], "budget_exhausted:wall");
    drop(held);
    f.assert_order();
}

#[test]
fn many_console_lines_are_stored_with_few_writes() {
    let f = Fixture::new();
    f.standard();
    let before = f.host.store.write_transactions_for_test();
    for n in 0..1_000 {
        f.worker
            .send(WorkerMessage::Console {
                line: format!("line {n}\n"),
            })
            .unwrap();
    }
    f.finish("null");
    let result = f.terminal();
    let writes = f.host.store.write_transactions_for_test() - before;
    assert_eq!(result["output"].as_str().unwrap().lines().count(), 1_000);
    // Ending the run takes a handful, and each second of printing one more.
    assert!(writes < 50, "{writes} write transactions");
}

#[test]
fn lines_after_the_output_limit_are_never_written() {
    let f = Fixture::new();
    f.standard();
    for line in ["x".repeat(65_537), "later\n".into()] {
        f.worker.send(WorkerMessage::Console { line }).unwrap();
    }
    f.issue(0, "unknown", json!({}));
    f.delivery();
    f.save_only_when_needed();
    f.save();
    let before = f.host.store.write_transactions_for_test();
    for _ in 0..200 {
        f.worker
            .send(WorkerMessage::Console {
                line: "more\n".into(),
            })
            .unwrap();
    }
    f.save();
    assert_eq!(f.host.store.write_transactions_for_test(), before);
    f.issue(1, "unknown", json!({}));
    f.delivery();
    f.save();
    assert_eq!(f.host.store.write_transactions_for_test() - before, 1);
}

#[test]
fn an_answer_reaches_the_program_before_it_is_stored_and_is_stored_before_the_next_call() {
    let f = Fixture::new();
    f.save_only_when_needed();
    f.standard();
    f.issue(0, "read", json!(null));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.issue(1, "unknown", json!(null));
    rejection(f.delivery(), "unknown", "refused", "unknown_tool");
    f.worker
        .send(WorkerMessage::Console {
            line: "seen\n".into(),
        })
        .unwrap();
    f.worker
        .send(WorkerMessage::Warning {
            message: "careful".into(),
        })
        .unwrap();
    assert_eq!(f.stored_calls()[0].outcome, Outcome::Pending);
    let before = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(before["output"], "");
    f.clock.advance(7);
    f.issue(2, "read", json!(null));
    let held = f.attempt();
    // Call 2 has reached its provider, so all it may depend on is on disk.
    let after = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(after["calls"][0]["outcome"], "ok");
    assert_eq!(
        after["calls"][0]["duration_ms"], 0,
        "a call ends when its answer comes, not when it is stored"
    );
    assert_eq!(after["calls"][1]["code"], "unknown_tool");
    assert_eq!(after["output"], "seen\n");
    assert_eq!(after["warnings"][0]["message"], "careful");
    assert_eq!(after["call_count"], 3);
    drop(held);
}

#[test]
fn a_quiet_program_has_its_last_answer_stored() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!(null));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    let until = Instant::now() + TIMEOUT;
    while f.stored_calls()[0].outcome != Outcome::Ok {
        assert!(Instant::now() < until, "the answer was not stored");
        thread::yield_now();
    }
}

#[test]
fn a_late_result_is_acknowledged_only_after_it_is_stored() {
    let f = Fixture::new();
    f.save_only_when_needed();
    let (call, pull) = f.provider_held();
    let reply = json!({"content":[{"type":"text","text":"done"}]});
    pull.reply
        .send(Ok(late_page(
            "i1",
            1,
            vec![late_entry(&call.key, "e", reply)],
        )))
        .unwrap();
    let ack = f.custody_attempt("late_results.ack");
    assert_eq!(f.stored_calls()[0].outcome, Outcome::Ok);
    ack.reply.send(Ok(json!({}))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
}

#[test]
fn a_worker_that_repeats_a_call_position_ends_the_run_and_keeps_the_first_answer() {
    let f = Fixture::new();
    f.save_only_when_needed();
    f.standard();
    f.issue(0, "read", json!(null));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    f.issue(0, "read", json!(null));
    assert_eq!(f.terminal()["error"]["code"], "engine_error");
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn a_quiet_program_and_one_about_to_call_a_tool_have_their_lines_stored() {
    let f = Fixture::new();
    f.standard();
    let print = |line: &str| {
        f.worker
            .send(WorkerMessage::Console { line: line.into() })
            .unwrap();
    };
    let stored = || f.supervisor.result("r").unwrap().unwrap()["output"].clone();
    print("first\n");
    print("before the call\n");
    f.issue(0, "read", json!(null));
    let held = f.attempt();
    assert_eq!(stored(), "first\nbefore the call\n");
    // Nothing follows this line, and the manual clock doesn't move.
    print("during the wait\n");
    let until = Instant::now() + TIMEOUT;
    while stored() != "first\nbefore the call\nduring the wait\n" {
        assert!(Instant::now() < until, "the last line was not stored");
        thread::yield_now();
    }
    drop(held);
}

#[test]
fn manual_clock_fires_omitted_wall_at_deadline_and_wall_one_at_admission_plus_one() {
    for deadline in [1_000, 101] {
        let f = Fixture::new();
        f.start(
            &[("read", "notes", "read", json!({}))],
            Limits::default(),
            deadline,
        );
        f.parent.recv_timeout(TIMEOUT).unwrap();
        f.clock.set(deadline - 1);
        f.issue(0, "read", json!(null));
        let held = f.attempt();
        assert_eq!(
            f.supervisor.result("r").unwrap().unwrap()["status"],
            "running"
        );
        f.clock.set(deadline);
        let result = f.terminal();
        assert_eq!(result["status"], "budget_exhausted:wall");
        assert_eq!(result["duration_ms"], deadline - 100);
        drop(held);
        f.assert_order();
    }
}

#[test]
fn large_returns_are_kept_whole_and_non_json_and_stalled_have_exact_terminal_codes() {
    // The last length fills the largest value the worker can send.
    for length in [16_382, 16_383, 93_411, MAX_VALUE_BYTES - 2] {
        let f = Fixture::new();
        f.standard();
        f.finish(&format!("\"{}\"", "x".repeat(length)));
        let result = f.terminal();
        assert_eq!(result["status"], "completed");
        assert_eq!(result["value"], "x".repeat(length));
        assert_eq!(result["warnings"], json!([]));
        assert!(result.get("error").is_none());
        assert!(result.get("value_head").is_none());
        f.assert_order();
    }
    let f = Fixture::new();
    f.standard();
    f.finish("undefined");
    let result = f.terminal();
    assert_eq!(result["status"], "failed");
    assert_eq!(result["error"]["code"], "result_not_json");
    assert!(result.get("value").is_none());
    f.assert_order();
    let f = Fixture::new();
    f.standard();
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Stalled,
        })
        .unwrap();
    assert_eq!(f.terminal()["error"]["code"], "stalled");
    f.assert_order();
}

#[test]
fn a_return_over_the_worker_cap_completes_and_records_that_it_was_not_kept() {
    let f = Fixture::new();
    f.standard();
    f.worker
        .send(WorkerMessage::Console {
            line: "kept\n".into(),
        })
        .unwrap();
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::ResultTooLarge {
                bytes: 2_955_615,
                cap: MAX_VALUE_BYTES as u64,
            }),
        })
        .unwrap();
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["output"], "kept\n");
    for absent in ["value", "value_head", "error"] {
        assert!(result.get(absent).is_none(), "{absent}");
    }
    assert_eq!(
        result["warnings"],
        json!([{"code":"result_not_kept","bytes":2_955_615,
            "message":"The program finished and its tool calls ran. Its result has 2,955,615 bytes; results over 1 MiB are not kept, so return less to see it."}])
    );
    f.assert_order();
}

#[test]
fn sizes_are_grouped_by_thousands() {
    for (n, text) in [
        (0, "0"),
        (999, "999"),
        (1_000, "1,000"),
        (93_411, "93,411"),
        (2_955_615, "2,955,615"),
    ] {
        assert_eq!(crate::codemode::grouped(n), text);
    }
}

#[test]
fn spawn_failure_and_restart_use_ordered_termination_without_resending() {
    let f = Fixture::new();
    f.source.0.lock().unwrap().take();
    f.start(&[], Limits::default(), 10_000);
    let result = f.terminal();
    assert_eq!(result["status"], "failed");
    assert_eq!(result["error"]["code"], "worker_lost");
    assert_eq!(*f.host.events.lock().unwrap(), ["register", "release"]);
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| {
            store::insert_run(tx, &new_run("r"), None)?;
            store::insert_call(tx, "r", 0, "read", 4, CallStart::Intent { at: 100 })?;
            store::record_outcome(tx, "r", 0, Outcome::Ok, None, 100)?;
            store::insert_call(tx, "r", 1, "read", 4, CallStart::Intent { at: 100 })?;
            store::insert_call(tx, "r", 2, "read", 4, CallStart::Queued)?;
            Ok(())
        })
        .unwrap();
    f.clock.advance(9);
    f.supervisor.recover().unwrap();
    let result = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "basal_restarted");
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    assert_eq!(f.calls()[1].code.as_deref(), Some("no_outcome"));
    assert_eq!(f.calls()[2].outcome, Outcome::Cancelled);
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn activation_failure_table_and_engine_budgets_are_exhaustive() {
    let hash = PreludeHash::of("hash");
    let cases = [
        (
            Failure::ProfileViolation {
                kind: CallKind::Primitive(Primitive::Sh),
            },
            "profile_violation",
        ),
        (
            Failure::EngineMismatch {
                expected: hash,
                actual: PreludeHash::of("other"),
            },
            "engine_mismatch",
        ),
        (
            Failure::ArgumentsTooLarge {
                bytes: 1_048_577,
                cap: 1_048_576,
            },
            "arguments_too_large",
        ),
        (
            Failure::ResultNotSerializable {
                detail: "undefined".into(),
            },
            "result_not_json",
        ),
        (
            Failure::Script {
                message: "throw".into(),
            },
            "script",
        ),
        (
            Failure::ScriptHostRejection {
                position: 0,
                message: "reject".into(),
            },
            "script",
        ),
        (
            Failure::InvalidRequest {
                detail: "bad".into(),
            },
            "engine_error",
        ),
        (
            Failure::InvalidHostValue {
                position: 0,
                detail: "bad".into(),
            },
            "engine_error",
        ),
        (
            Failure::HostLink {
                detail: "bad".into(),
            },
            "engine_error",
        ),
        (
            Failure::Engine {
                detail: "bad".into(),
            },
            "engine_error",
        ),
        (
            Failure::Nondeterminism(basal_proto::Nondeterminism::UnconsumedCall { position: 0 }),
            "engine_error",
        ),
    ];
    for (failure, code) in cases {
        let f = Fixture::new();
        f.standard();
        f.worker
            .send(WorkerMessage::Finished {
                activation_id: 1,
                result: ActivationResult::Failed(failure),
            })
            .unwrap();
        let result = f.terminal();
        assert_eq!(result["error"]["code"], code);
        assert!(result.get("value").is_none());
        assert!(result.get("value_head").is_none());
        f.assert_order();
    }
    for (budget, status) in [
        (BudgetKind::JsTime, "budget_exhausted:js_cpu"),
        (BudgetKind::Memory, "budget_exhausted:memory"),
        (BudgetKind::Stack, "budget_exhausted:stack"),
    ] {
        let f = Fixture::new();
        f.standard();
        f.worker
            .send(WorkerMessage::Finished {
                activation_id: 1,
                result: ActivationResult::BudgetExhausted(budget),
            })
            .unwrap();
        let result = f.terminal();
        assert_eq!(result["status"], status);
        assert_eq!(result["error"]["code"], status);
        f.assert_order();
    }
}

#[test]
fn uncaught_tool_rejection_ends_the_run_with_the_provider_code_as_plain_text() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt()
        .reply
        .send(Ok(json!({"content":"previous result"})))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.issue(1, "read", json!({}));
    f.attempt()
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "no_session".into(),
            message: "No session.\nCall browser.launch, then retry the browser action.".into(),
            detail: json!({"reason":"no browser session is open"}),
        }))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Rejected);
    // The worker reports the rejection it delivered, by position, with the
    // JavaScript text of the error the program left uncaught.
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::ScriptHostRejection {
                position: 1,
                message: "HostError: No session.\n    at deliver (codemode_prelude.js:77:5)".into(),
            }),
        })
        .unwrap();
    let result = f.terminal();
    assert_eq!(result["status"], "failed");
    assert_eq!(
        result["error"],
        json!({"code":"no_session","message":"read (call 2) failed: No session. Call browser.launch, then retry the browser action. Reason: no browser session is open."})
    );
    assert_eq!(result["calls"][1]["code"], "no_session");
}

#[test]
fn script_error_is_the_plain_javascript_message() {
    let f = Fixture::new();
    f.standard();
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::Script {
                message: "TypeError: tools.work is not available in this codemode run.".into(),
            }),
        })
        .unwrap();
    assert_eq!(
        f.terminal()["error"],
        json!({"code":"script","message":"TypeError: tools.work is not available in this codemode run."})
    );
}

#[test]
fn script_error_lists_the_three_most_recent_delivered_tools() {
    let f = Fixture::new();
    for op in ["glob", "grep", "search"] {
        f.catalog.set_op(
            "notes",
            op,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    f.start(
        &[
            ("read", "notes", "read", json!({})),
            ("glob", "notes", "glob", json!({})),
            ("grep", "notes", "grep", json!({})),
            ("search", "notes", "search", json!({})),
        ],
        Limits::default(),
        10_000,
    );
    assert!(matches!(
        f.parent.recv_timeout(TIMEOUT).unwrap(),
        ParentMessage::Activate(_)
    ));
    for (position, (tool, answer)) in [
        ("read", json!({"old":null})),
        ("glob", json!({"paths":vec!["synthetic path"; 58]})),
        ("grep", json!(null)),
        ("search", json!("synthetic text")),
        ("read", json!({"content":"new value"})),
    ]
    .into_iter()
    .enumerate()
    {
        f.issue(position as u64, tool, json!({}));
        f.attempt().reply.send(Ok(answer)).unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    }
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::Script {
                message: "TypeError: not a function".into(),
            }),
        })
        .unwrap();
    assert_eq!(
        f.terminal()["error"]["message"],
        "TypeError: not a function\nWhat the tools returned last: read: object with content (text); search: text; grep: null"
    );
}

#[test]
fn a_call_is_entered_with_its_intent_and_old_unentered_intents_have_no_duration() {
    let f = Fixture::new();
    f.standard();
    f.clock.set(141);
    f.issue(0, "read", json!(null));
    let sent = f.attempt();
    let call = &f.calls()[0];
    assert_eq!(call.intent_at, Some(141));
    assert_eq!(call.entered_at, Some(141));
    assert_eq!(call.duration_ms, None);
    f.clock.advance(23);
    sent.reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    assert_eq!(f.calls()[0].duration_ms, Some(23));
    f.finish("1");
    assert_eq!(f.terminal()["duration_ms"], 64);
    // Older builds stored the intent first, so one of their crashes can leave
    // a call that was never entered.
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| {
            store::insert_run(tx, &new_run("r"), None)?;
            store::insert_call(tx, "r", 0, "read", 4, CallStart::Intent { at: 130 })?;
            store::insert_call(tx, "r", 1, "read", 4, CallStart::Prepared { at: 100 })?;
            Ok(())
        })
        .unwrap();
    f.clock.set(160);
    f.supervisor.recover().unwrap();
    assert_eq!(f.calls()[0].duration_ms, Some(30));
    assert_eq!(f.calls()[1].outcome, Outcome::OutcomeUnknown);
    assert_eq!(f.calls()[1].duration_ms, None);
}

#[test]
fn entry_time_migration_preserves_old_calls_and_reinstalls_guards() {
    let mut conn = crate::sqlite::open_in_memory().unwrap();
    for migration in &crate::schema::MIGRATIONS[..17] {
        conn.execute_batch(migration.statements).unwrap();
    }
    let tx = conn.transaction().unwrap();
    tx.execute("INSERT INTO codemode_runs (run_id,agent_id,program,catalog,catalog_digest,limits,scope,deadline_ms,status,admitted_at)
        VALUES ('r','agent','return 1','[]',?1,'{}','{}',1000,'running',100)",[DIGEST]).unwrap();
    tx.execute("INSERT INTO codemode_calls (run_id,position,tool,idempotency_key,input_bytes,intent_at,outcome,duration_ms)
        VALUES ('r',0,'read','legacy',4,100,'ok',13)",[]).unwrap();
    tx.commit().unwrap();
    conn.execute_batch(crate::schema::MIGRATIONS[17].statements)
        .unwrap();
    assert!(
        conn.execute(
            "UPDATE codemode_calls SET outcome='error',code='bad' WHERE run_id='r'",
            []
        )
        .is_err()
    );
    // Current store code may touch tables from later migrations, so finish
    // migrating before exercising it.
    for migration in &crate::schema::MIGRATIONS[18..] {
        conn.execute_batch(migration.statements).unwrap();
    }
    let calls = store::calls(&conn, "r").unwrap();
    assert_eq!(calls[0].outcome, Outcome::Ok);
    assert_eq!(calls[0].entered_at, Some(100));
    assert_eq!(calls[0].duration_ms, Some(13));
    let tx = conn.transaction().unwrap();
    store::insert_call(&tx, "r", 1, "read", 4, CallStart::Prepared { at: 100 }).unwrap();
    assert!(tx.execute("UPDATE codemode_runs SET status='cancelled',ended_at=100,duration_ms=0 WHERE run_id='r'",[]).is_err());
    store::settle_pending_calls(&tx, "r", 110).unwrap();
    assert_eq!(store::calls(&tx, "r").unwrap()[1].duration_ms, None);
    tx.commit().unwrap();
}

#[test]
fn admission_limits_drive_the_supervisor_deadline() {
    use super::super::admission::{self, Admission, Platform};
    use basal_host::mock::MockHost;
    for (limits, deadline) in [(json!({}), 1000), (json!({"wall_ms":1}), 101)] {
        let f = Fixture::new();
        let host = MockHost::new();
        let owner = subc_protocol::Principal::Reserved {
            module_id: "core".into(),
        };
        let description = serde_json::from_value(json!({"status":"live","scope_epoch":7,
            "daemon_incarnation":"daemon:test","owner_synced":true,"owner_configured":true,
            "scope":{"owner":{"kind":"reserved","module_id":"core"},"ref":"scope-r","scope_epoch":7,"kind":"head",
                "attributes":{"agent_id":"agent","run_id":"r"},"owner_authorized":true}})).unwrap();
        host.set_scope_description(owner, "scope-r", Ok(description));
        let request = json!({"run_id":"r","agent_id":"agent","program":"return 1;",
            "catalog":[{"name":"read","module":"notes","op":"read","input_schema":{}}],
            "limits":limits,"scope":{"owner":{"kind":"reserved","module_id":"core"},"ref":"scope-r","epoch":7},"deadline_ms":1000});
        let Admission::Admitted {
            run,
            start: Some(start),
        } = admission::admit(&f.host.store, &host, &f.clock, Platform::Unix, &request).unwrap()
        else {
            panic!()
        };
        assert_eq!(start.wall_deadline_ms, deadline);
        f.supervisor.start(*run, *start).unwrap();
        f.parent.recv_timeout(TIMEOUT).unwrap();
        f.clock.set(deadline);
        let result = f.terminal();
        assert_eq!(result["status"], "budget_exhausted:wall");
        assert_eq!(result["duration_ms"], deadline - 100);
        f.assert_order();
    }
}

#[test]
fn live_supervisors_cannot_be_recovered_and_return_unknown_ids_as_absent() {
    let f = Fixture::new();
    f.standard();
    assert!(f.supervisor.recover().is_err());
    assert_eq!(f.supervisor.result("unknown").unwrap(), None);
    f.finish("null");
    f.terminal();
}

#[test]
fn configured_tool_budget_is_enforced_before_the_unknown_tool_check() {
    let f = Fixture::new();
    f.start(
        &[],
        Limits {
            tool_calls: 1,
            ..Limits::default()
        },
        10_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "absent", json!(null));
    rejection(f.delivery(), "absent", "refused", "unknown_tool");
    f.issue(1, "absent", json!(null));
    assert_eq!(f.terminal()["status"], "budget_exhausted:tool_calls");
    assert_eq!(f.calls().len(), 1);
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn a_tool_dropped_at_admission_rejects_typed_and_named_while_others_still_run() {
    let f = Fixture::new();
    let unavailable = [(
        "apply_patch".to_owned(),
        Unavailable {
            module: "aft".into(),
            reason: "catalog_unreadable".into(),
            message: "codemode can't use apply_patch from provider aft: unreadable".into(),
            refusal: None,
        },
    )]
    .into_iter()
    .collect();
    f.start_with(
        &[("read", "notes", "read", json!({}))],
        unavailable,
        Limits::default(),
        10_000,
    );
    let ParentMessage::Activate(request) = f.parent.recv_timeout(TIMEOUT).unwrap() else {
        panic!()
    };
    // The program sees the dropped name, so calling it reaches the parent.
    assert_eq!(request.tools, ["read", "apply_patch"]);
    f.issue(0, "apply_patch", json!({}));
    let delivery = f.delivery();
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    rejection(
        delivery,
        "apply_patch",
        "tool_unavailable",
        "tool_unavailable",
    );
    assert_eq!(
        value["detail"],
        json!({"reason":"catalog_unreadable","module":"aft"})
    );
    assert!(value["message"].as_str().unwrap().contains("provider aft"));
    assert!(f.attempts.try_recv().is_err(), "nothing was sent");
    let call = &f.calls()[0];
    assert_eq!(call.code.as_deref(), Some("tool_unavailable"));
    f.issue(1, "read", json!({"n":1}));
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}

/// In a worker run the daemon refuses to bind a provider that does not
/// declare `worker-runs/v1`. The program sees that refusal's own code and
/// message when it calls the provider's tool, and other tools still run.
#[test]
fn a_providers_run_refusal_reaches_the_program_as_that_refusal() {
    let f = Fixture::new();
    let message = "aft does not declare worker-runs/v1";
    let unavailable = [(
        "apply_patch".to_owned(),
        Unavailable {
            module: "aft".into(),
            reason: "target_agent_run_unsupported".into(),
            message: "codemode can't use apply_patch from provider aft".into(),
            refusal: Some(basal_host::run_scope::ProviderRefusal {
                code: "target_agent_run_unsupported".into(),
                message: message.into(),
            }),
        },
    )]
    .into_iter()
    .collect();
    f.start_with(
        &[("read", "notes", "read", json!({}))],
        unavailable,
        Limits::default(),
        10_000,
    );
    let ParentMessage::Activate(request) = f.parent.recv_timeout(TIMEOUT).unwrap() else {
        panic!()
    };
    assert_eq!(request.tools, ["read", "apply_patch"]);
    f.issue(0, "apply_patch", json!({}));
    let delivery = f.delivery();
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    rejection(
        delivery,
        "apply_patch",
        "refused",
        "target_agent_run_unsupported",
    );
    assert_eq!(value["message"], message);
    assert_eq!(value["detail"], json!({"module":"aft"}));
    assert!(f.attempts.try_recv().is_err(), "nothing was sent");
    let call = &f.calls()[0];
    assert_eq!(call.code.as_deref(), Some("target_agent_run_unsupported"));
    f.issue(1, "read", json!({"n":1}));
    f.attempt().reply.send(Ok(json!(true))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn queued_readiness_refusal_has_no_intent_and_wall_expiring_during_readiness_never_sends() {
    let f = Fixture::new();
    f.standard();
    let mut held = Vec::new();
    for n in 0..8 {
        f.issue(n, "read", json!(n));
        held.push(f.attempt());
    }
    f.issue(8, "read", json!(8));
    f.console_handshake("queued");
    assert_eq!(f.calls().len(), 8, "a waiting call has no row");
    *f.host.readiness.lock().unwrap() = Some(FlowRefusal::new(
        RefusalReason::NoFlowScope,
        "notes",
        "read",
    ));
    held.pop().unwrap().reply.send(Ok(json!(true))).unwrap();
    f.delivery();
    rejection(f.delivery(), "read", "tool_unavailable", "tool_unavailable");
    let call = &f.calls()[8];
    assert_eq!(call.intent_at, None);
    assert_eq!(call.duration_ms, None);
    assert!(f.attempts.try_recv().is_err());
    f.supervisor.cancel("r").unwrap();
    drop(held);
    let f = Fixture::new();
    f.standard();
    *f.host.readiness_clock.lock().unwrap() = Some((f.clock.clone(), 10_000));
    f.issue(0, "read", json!(null));
    assert_eq!(f.terminal()["status"], "budget_exhausted:wall");
    assert!(f.calls().is_empty());
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn an_output_overflow_drops_even_later_lines_that_would_fit() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits {
            output_bytes: 10,
            ..Limits::default()
        },
        10_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    for line in ["a\n", "0123456789\n", "b\n"] {
        f.worker
            .send(WorkerMessage::Console { line: line.into() })
            .unwrap();
    }
    f.finish("null");
    let result = f.terminal();
    assert_eq!(result["output"], "a\n");
    assert_eq!(result["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(result["warnings"][0]["code"], "output_truncated");
}

#[test]
fn calls_after_a_completion_frame_are_not_recorded_and_unowned_exit_is_worker_lost() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!(null));
    let held = f.attempt();
    f.finish("1");
    f.issue(1, "read", json!(null));
    assert_eq!(f.terminal()["error"]["code"], "engine_error");
    assert_eq!(f.calls().len(), 1);
    assert_eq!(f.calls()[0].code.as_deref(), Some("no_outcome"));
    drop(held);
    f.assert_order();
    let f = Fixture::new();
    f.standard();
    f.worker
        .send(WorkerMessage::Refused(
            basal_proto::Refusal::UnknownPosition { position: 99 },
        ))
        .unwrap();
    assert_eq!(f.terminal()["error"]["code"], "engine_error");
    f.assert_order();
    let f = Fixture::new();
    f.standard();
    f.worker_exit.store(true, Ordering::SeqCst);
    assert_eq!(f.terminal()["error"]["code"], "worker_lost");
    f.assert_order();
}

#[test]
fn panicking_driver_terminates_and_start_rejects_duplicate_or_terminal_runs() {
    let f = Fixture::new();
    f.standard();
    let make_start = || Start {
        scope: RegisteredScope {
            selector: serde_json::from_value(
                json!({"owner":{"kind":"reserved","module_id":"core"},"ref":"scope-r","epoch":7}),
            )
            .unwrap(),
            targets: Default::default(),
        },
        presets: Default::default(),
        tools: Default::default(),
        unavailable: Default::default(),
        removed: Default::default(),
        abilities: Default::default(),
        checks: None,
        limits: Limits::default(),
        wall_deadline_ms: 10_000,
        times: StartTimes::since(Instant::now()),
    };
    let Lookup::Found(run) = f.host.store.read(|c| store::lookup(c, "r")).unwrap() else {
        panic!()
    };
    assert!(f.supervisor.start(*run, make_start()).is_err());
    f.worker_panic.store(true, Ordering::SeqCst);
    assert_eq!(f.terminal()["error"]["code"], "engine_error");
    f.assert_order();
    let until = Instant::now() + TIMEOUT;
    while !f.supervisor.0.active.lock().unwrap().is_empty() {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    let Lookup::Found(run) = f.host.store.read(|c| store::lookup(c, "r")).unwrap() else {
        panic!()
    };
    assert!(f.supervisor.start(*run, make_start()).is_err());
}

/// A wall deadline so far ahead in real time that a run reaching it inside a
/// test can only have been ended by a move of the manual clock.
const FAR_DEADLINE: i64 = 1_000_000_000;

impl Fixture {
    /// Starts a run with `FAR_DEADLINE`, issues one call and returns the held
    /// provider attempt.
    fn held_far_from_its_deadline(&self) -> Attempt {
        self.start(
            &[("read", "notes", "read", json!({}))],
            Limits::default(),
            FAR_DEADLINE,
        );
        self.parent.recv_timeout(TIMEOUT).unwrap();
        self.issue(0, "read", json!(null));
        self.attempt()
    }

    fn wakes(&self) -> usize {
        self.supervisor.0.wakes.load(Ordering::SeqCst)
    }

    /// Sends a console line and waits until the driver has stored it. The
    /// worker's frames reach the driver one at a time, so every frame sent
    /// before this line has been processed once it returns.
    fn console_handshake(&self, line: &str) {
        self.worker
            .send(WorkerMessage::Console { line: line.into() })
            .unwrap();
        let until = Instant::now() + TIMEOUT;
        while {
            self.save();
            !self.supervisor.result("r").unwrap().unwrap()["output"]
                .as_str()
                .is_some_and(|output| output.ends_with(line))
        } {
            assert!(Instant::now() < until, "the console line was not stored");
            thread::yield_now();
        }
    }

    /// Reports once the driver has handled the worker's next `Blocked` frame.
    fn block_handled(&self) -> mpsc::Receiver<()> {
        let (handled, reports) = mpsc::channel();
        *self.supervisor.0.after_block.lock().unwrap() = Some(Arc::new(move || {
            let _ = handled.send(());
        }));
        reports
    }

    /// Pauses the driver once, the next time it judges its deadline, right
    /// after it has brought its time accounting up to date. The receiver
    /// reports the pause; a send on the sender lets the driver go on.
    fn pause_deadline_check(&self) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (paused, reports) = mpsc::channel();
        let (release, released) = mpsc::sync_channel(1);
        let once = Mutex::new(Some((paused, released)));
        *self.supervisor.0.after_account.lock().unwrap() = Some(Arc::new(move || {
            let first = once.lock().unwrap().take();
            if let Some((paused, released)) = first {
                let _ = paused.send(());
                let _ = released.recv_timeout(TIMEOUT);
            }
        }));
        (reports, release)
    }

    /// Reports every time the driver is about to block for its next event.
    fn parked(&self) -> mpsc::Receiver<Parked> {
        let (parked, reports) = mpsc::channel();
        *self.supervisor.0.before_wait.lock().unwrap() = Some(Arc::new(move |state: &Parked| {
            let _ = parked.send(*state);
        }));
        reports
    }

    fn fill_worker_pipe(&mut self) -> mpsc::Receiver<thread::ThreadId> {
        let (entered, writing) = mpsc::channel();
        let pipe = Arc::new(FullPipe {
            state: Mutex::new((false, false)),
            changed: Condvar::new(),
            entered,
        });
        self.source.0.lock().unwrap().as_mut().unwrap().pipe = Some(pipe.clone());
        self.pipe = Some(pipe);
        writing
    }
}

#[test]
fn a_run_waiting_on_a_held_tool_sleeps_until_the_answer_wakes_it() {
    let f = Fixture::new();
    let parked = f.parked();
    let held = f.held_far_from_its_deadline();
    // Once the console line is stored, the driver has processed that console
    // event and counted its wake. Nothing else is due before the answer.
    f.console_handshake("idle\n");
    let idle = f.wakes();
    // The driver reports how long it will block before every wait. In the wait
    // that follows the `idle`-th wake it must look at nothing but the wall
    // clock, and at that only now and then: a driver polling on a timer would
    // block for less.
    let wait = loop {
        let report = parked
            .recv_timeout(TIMEOUT)
            .expect("the driver did not go back to waiting after the console line");
        if report.wakes == idle {
            break report.wait;
        }
    };
    assert_eq!(
        wait,
        Duration::from_secs(30),
        "the driver must sleep between two looks at the clock while the provider is held"
    );
    held.reply.send(Ok(json!(1))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    assert_eq!(
        f.clock.now_ms(),
        100,
        "the answer was delivered without moving the clock"
    );
    assert_eq!(f.wakes(), idle + 1, "one answer is one wake");
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
}

#[test]
fn a_manual_clock_jump_past_the_deadline_ends_a_sleeping_run() {
    let f = Fixture::new();
    let held = f.held_far_from_its_deadline();
    f.clock.set(FAR_DEADLINE);
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(result["duration_ms"], FAR_DEADLINE - 100);
    assert_eq!(f.calls()[0].code.as_deref(), Some("no_outcome"));
    drop(held);
    f.assert_order();
}

/// The computer slept past the deadline: the clock shows it, but no event says
/// so and the driver's wait has not run out.
#[test]
fn a_quiet_program_past_its_deadline_ends_at_the_next_look_at_the_clock() {
    let f = Fixture::new();
    *f.supervisor.0.look_again.lock().unwrap() = Some(Duration::from_millis(10));
    let held = f.held_far_from_its_deadline();
    f.console_handshake("idle\n");
    let before = (f.wakes(), f.host.events.lock().unwrap().len());
    let writes = f.writes_of(|| wait_until("three more looks", || f.wakes() >= before.0 + 3));
    assert_eq!(writes, 0, "a look at the clock stores nothing");
    assert_eq!(f.host.events.lock().unwrap().len(), before.1);
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "running"
    );

    f.clock.set_unnoticed(FAR_DEADLINE);
    assert_eq!(f.terminal()["status"], "budget_exhausted:wall");
    drop(held);
}

/// The same for a program that waits for a person.
#[test]
fn a_persons_time_that_ran_out_unnoticed_ends_the_call_at_the_next_look() {
    let f = Fixture::new();
    *f.supervisor.0.look_again.lock().unwrap() = Some(Duration::from_millis(10));
    let (_, pull) = f.provider_held();
    f.clock.set_unnoticed(600_100);
    f.custody_attempt("tool.withdraw")
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Rejected);
    let error: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    assert_eq!(error["code"], "person_not_answered");
    drop(pull);
}

/// A worker that writes faster than it reads: its next frame stays unread
/// until the parent drains it, and until then the worker reads no input, so a
/// delivery's write blocks. If the driver wrote that delivery itself, it could
/// not give the reader its next credit, the frame would never drain, and the
/// run would stall with the worker and both parent threads waiting on each
/// other.
#[test]
fn a_full_worker_pipe_does_not_stop_reader_credits() {
    let mut f = Fixture::new();
    let writing = f.fill_worker_pipe();
    f.standard();
    // An unknown tool is rejected while its frame is handled, so its
    // delivery is written before the driver gives the reader its next credit.
    f.issue(0, "unknown", json!({}));
    f.worker
        .0
        .send(Inbox::PipeTail(
            WorkerMessage::HostCall(HostCall {
                position: 1,
                kind: CallKind::Tool {
                    name: "read".into(),
                },
                args: JsonText::new("{}").unwrap(),
            }),
            f.pipe.as_ref().unwrap().clone(),
        ))
        .unwrap();
    writing.recv_timeout(TIMEOUT).unwrap();
    let next = f.attempt();
    next.reply.send(Ok(json!(1))).unwrap();
    for position in 0..2 {
        let delivery = f.delivery();
        assert_eq!(delivery.position, position);
        assert_eq!(delivery.delivery_order, position + 1);
    }
}

/// A delivery whose write never completes must not keep the run past its wall
/// deadline, and the kill that ends the run must release the blocked write so
/// shutdown can join every thread of the run.
#[test]
fn wall_deadline_kills_a_worker_with_a_blocked_delivery() {
    let mut f = Fixture::new();
    let writing = f.fill_worker_pipe();
    let (driver_thread, driving) = mpsc::channel();
    *f.supervisor.0.before_wait.lock().unwrap() = Some(Arc::new(move |_| {
        let _ = driver_thread.send(thread::current().id());
    }));
    let (terminal, ended) = mpsc::channel();
    let store = f.host.store.clone();
    let clock = f.clock.clone();
    f.supervisor.on_terminal(Arc::new(move |id| {
        let result = Supervisor::result_for(&store, &clock, id)?.unwrap();
        let _ = terminal.send(result);
        Ok(())
    }));
    f.standard();
    let driver = driving.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({}));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    let writer = writing.recv_timeout(TIMEOUT).unwrap();
    f.clock.set(10_000);
    let result = if writer == driver {
        // Nothing drains this fake pipe before the kill. A driver blocked in
        // the write cannot see the clock move, so the run would stay
        // running however long the test waited: read the result as it is.
        f.supervisor.result("r").unwrap().unwrap()
    } else {
        ended.recv_timeout(TIMEOUT).unwrap()
    };
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(result["duration_ms"], 9_900);
    f.supervisor.shutdown().unwrap();
    assert!(matches!(
        f.parent.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn shutdown_joins_the_worker_reader_of_a_cancelled_run() {
    let f = Fixture::new();
    let (entered, at_exit) = mpsc::channel();
    let release = Arc::new(std::sync::Barrier::new(2));
    let exiting = release.clone();
    *f.supervisor.0.before_reader_exit.lock().unwrap() = Some(Arc::new(move || {
        entered.send(()).unwrap();
        exiting.wait();
    }));
    let held = f.held_far_from_its_deadline();
    let supervisor = f.supervisor.clone();
    let (done, finished) = mpsc::channel();
    let shutdown = thread::spawn(move || {
        supervisor.shutdown().unwrap();
        done.send(()).unwrap();
    });
    // The cancel killed the worker, which ended the reader's wait.
    at_exit.recv_timeout(TIMEOUT).unwrap();
    let prematurely_returned = finished.recv_timeout(Duration::from_millis(500)).is_ok();
    release.wait();
    // A driver that never exits keeps shutdown joining it forever, and a bare
    // join on the shutdown thread would hang the whole test run instead of
    // failing this test. A disconnect means shutdown panicked; the join below
    // reports that panic.
    if !prematurely_returned
        && let Err(mpsc::RecvTimeoutError::Timeout) = finished.recv_timeout(TIMEOUT)
    {
        panic!("shutdown did not return after the run's worker reader exited");
    }
    shutdown.join().unwrap();
    assert!(
        !prematurely_returned,
        "shutdown returned while the run's worker reader was still running"
    );
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "interrupted"
    );
    drop(held);
}

#[test]
fn stopping_basal_interrupts_a_program_before_its_calls_can_fail() {
    let f = Fixture::new();
    f.standard();
    save_core_scope(&f);
    f.worker
        .send(WorkerMessage::Console {
            line: "started\n".into(),
        })
        .unwrap();
    f.issue(0, "read", json!({}));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    f.issue(1, "read", json!({}));
    let open = f.attempt();
    // The driver is busy with an event when basal stops and the connection
    // closes, so both reach it at the same time.
    let (paused, release) = f.pause_deadline_check();
    f.clock.advance(1);
    paused.recv_timeout(TIMEOUT).unwrap();
    f.supervisor.stop_for_restart();
    open.reply
        .send(Err(WireError::Unknown("connection closed".into())))
        .unwrap();
    release.send(()).unwrap();
    // Before the shutdown, which would end the program too, but only after the
    // connection has closed.
    let result = f.terminal();
    f.supervisor.shutdown().unwrap();

    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "basal_restarted");
    assert_eq!(result["output"], "started\n");
    assert_eq!(result["calls"][0]["outcome"], "ok");
    assert_eq!(result["calls"][1]["outcome"], "outcome_unknown");
    assert!(
        !f.parent
            .try_iter()
            .any(|message| matches!(message, ParentMessage::Deliver(_))),
        "the program saw a failure that only the restart produced"
    );
    let events = f.host.events.lock().unwrap();
    let at = |name: &str| events.iter().position(|event| event == name).unwrap();
    assert!(at("kill") < at("release"), "{events:?}");
    assert!(at("release") < at("core_close"), "{events:?}");
}

#[test]
fn a_program_started_while_basal_stops_is_interrupted() {
    let f = Fixture::new();
    f.supervisor.stop_for_restart();
    f.start(&[], Limits::default(), 10_000);
    let result = f.terminal();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "basal_restarted");
}

fn block_worker(f: &Fixture) {
    let awaiting: Vec<_> = f
        .calls()
        .iter()
        .filter(|call| call.outcome == Outcome::Pending)
        .map(|call| call.position)
        .collect();
    f.blocked(&awaiting);
}

fn save_core_scope(f: &Fixture) {
    f.host.store.write(|tx| {
        tx.execute("INSERT INTO codemode_scopes(run_id,request,opened) VALUES ('r',?1,?2)",rusqlite::params![
            json!({"agent_id":"agent","invoking_scope":{"ref":"agent","epoch":2},"run_id":"r","expires_at_ms":2_460_100}).to_string(),
            json!({"scope":{"ref":"scope-r","epoch":7},"expires_at_ms":2_460_100,"catalog":[]}).to_string()])?;
        Ok(())
    }).unwrap();
}

#[test]
fn waits_for_people_add_up_and_the_call_past_the_limit_ends() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits::default(),
        1_800_100,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({}));
    let sent = f.attempt();
    block_worker(&f);
    f.supervisor.held("r", 0, true).unwrap();
    f.clock.advance(200_000);
    f.supervisor.held("r", 0, false).unwrap();
    sent.reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    f.clock.advance(100);
    f.issue(1, "read", json!({}));
    let second = f.attempt();
    block_worker(&f);
    f.supervisor.held("r", 1, true).unwrap();
    f.clock.advance(400_000);
    let delivery = f.delivery();
    assert_eq!(delivery.position, 1);
    assert_eq!(delivery.settlement, Settlement::Rejected);
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["person_wait_ms"], 600_000);
    assert_eq!(result["calls"][0]["outcome"], "ok");
    assert_eq!(result["calls"][1]["outcome"], "outcome_unknown");
    assert_eq!(result["calls"][1]["waited_on_person"], true);
    drop(second);
}

#[test]
fn person_time_requires_blocked_worker_and_every_flight_held() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits::default(),
        1_800_100,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({}));
    let first = f.attempt();
    f.supervisor.held("r", 0, true).unwrap();
    f.clock.advance(100);
    f.supervisor.held("r", 0, true).unwrap();
    f.issue(1, "read", json!({}));
    let second = f.attempt();
    block_worker(&f);
    f.clock.advance(100);
    f.supervisor.held("r", 1, true).unwrap();
    f.clock.advance(500);
    f.supervisor.held("r", 0, false).unwrap();
    first.reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    second.reply.send(Ok(json!(2))).unwrap();
    f.delivery();
    f.finish("3");
    assert_eq!(f.terminal()["person_wait_ms"], 500);
}

#[test]
fn cancel_closes_core_scope_before_worker_kill() {
    let f = Fixture::new();
    f.standard();
    save_core_scope(&f);
    f.supervisor.cancel("r").unwrap();
    let events = f.host.events.lock().unwrap();
    assert!(
        events.iter().position(|e| e == "core_close").unwrap()
            < events.iter().position(|e| e == "kill").unwrap(),
        "{events:?}"
    );
    assert_eq!(events.iter().filter(|e| *e == "core_close").count(), 1);
}

#[test]
fn a_program_still_waiting_for_a_worker_can_be_cancelled_and_runs_out_of_time() {
    for timed_out in [false, true] {
        let f = Fixture::new();
        // Asking for a worker blocks until this is dropped.
        let busy = f.source.0.lock().unwrap();
        f.start(&[], Limits::default(), 10_000);
        // The program registers its scope just before it asks for a worker.
        let until = Instant::now() + TIMEOUT;
        while f.host.registrations.lock().unwrap().is_empty() {
            assert!(Instant::now() < until, "the program did not start");
            thread::yield_now();
        }
        if timed_out {
            f.clock.set(10_000);
        } else {
            let supervisor = f.supervisor.clone();
            let (done, cancelled) = mpsc::channel();
            thread::spawn(move || {
                let _ = done.send(supervisor.cancel_run("r"));
            });
            let cancelled = cancelled.recv_timeout(TIMEOUT);
            assert!(cancelled.expect("the cancel waited for a worker").unwrap());
        }
        let status = f.terminal()["status"].clone();
        assert_eq!(
            status,
            if timed_out {
                "budget_exhausted:wall"
            } else {
                "cancelled"
            }
        );
        drop(busy);
        f.supervisor.shutdown().unwrap();
        // The worker that came too late is gone, and it was never sent the
        // program.
        assert!(f.source.0.lock().unwrap().is_none());
        assert_eq!(
            f.parent.recv_timeout(TIMEOUT).unwrap_err(),
            mpsc::RecvTimeoutError::Disconnected
        );
    }
}

#[test]
fn a_slow_scope_close_of_an_unstarted_run_holds_up_no_other_run() {
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| store::insert_run(tx, &new_run("r"), None))
        .unwrap();
    save_core_scope(&f);
    // The fake core records the close here, so the close blocks.
    let core = f.host.events.lock().unwrap();
    let cancel = |id: &'static str| {
        let supervisor = f.supervisor.clone();
        let (done, cancelled) = mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(supervisor.cancel_run(id));
        });
        cancelled
    };
    let slow = cancel("r");
    let until = Instant::now() + TIMEOUT;
    while f.supervisor.result("r").unwrap().unwrap()["status"] != "cancelled" {
        assert!(Instant::now() < until, "the end waited for core");
        thread::yield_now();
    }
    let other = cancel("other").recv_timeout(TIMEOUT);
    assert!(!other.expect("another run waited for core").unwrap());
    assert!(slow.try_recv().is_err());
    drop(core);
    assert!(slow.recv_timeout(TIMEOUT).unwrap().unwrap());
    assert!(f.host.events.lock().unwrap().contains(&"core_close".into()));
}

#[test]
fn restart_closes_leftover_core_scope_without_starting_worker() {
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| store::insert_run(tx, &new_run("r"), None))
        .unwrap();
    save_core_scope(&f);
    f.supervisor.recover().unwrap();
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "interrupted"
    );
    assert_eq!(
        f.host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "core_close")
            .count(),
        1
    );
    assert!(f.source.0.lock().unwrap().is_some());
}

#[test]
fn restart_leaves_an_expired_leftover_scope_alone() {
    let f = Fixture::new();
    // Never confirmed opened, and past its fixed expiry: core has already
    // ended it. Recovery must neither re-open it to learn an epoch nor close it.
    f.host.store.write(|tx| {
        tx.execute("INSERT INTO codemode_scopes(run_id,request) VALUES ('r',?1)",[
            json!({"agent_id":"agent","invoking_scope":{"ref":"agent","epoch":2},"run_id":"r","expires_at_ms":50}).to_string()])?;
        Ok(())
    }).unwrap();
    f.supervisor.recover().unwrap();
    close_leftovers(&f);
    let events = f.host.events.lock().unwrap();
    assert!(!events.iter().any(|e| e == "core_close"), "{events:?}");
}

/// Closes what recovery left for later, and waits until that is done.
fn close_leftovers(f: &Fixture) {
    f.supervisor.close_leftovers();
    join_closers(f);
}

fn join_closers(f: &Fixture) {
    let threads = std::mem::take(&mut f.supervisor.0.drivers.lock().unwrap().threads);
    for closer in threads {
        closer.join().unwrap();
    }
}

/// `count` programs that ended before this start and whose scope is open.
fn ended_with_open_scopes(f: &Fixture, count: usize) -> Vec<String> {
    let ids: Vec<String> = (0..count).map(|n| format!("left-{n}")).collect();
    f.host
        .store
        .write(|tx| {
            for id in &ids {
                store::insert_run(tx, &new_run(id), None)?;
                let completed = super::super::store::tests::completed();
                store::commit_terminal(tx, id, &completed, 100)?;
                tx.execute(
                    "INSERT INTO codemode_scopes(run_id,request,opened) VALUES (?1,?2,?3)",
                    rusqlite::params![
                        id,
                        json!({"expires_at_ms":2_460_100}).to_string(),
                        json!({"scope":{"ref":id,"epoch":7},"expires_at_ms":2_460_100,"catalog":[]})
                            .to_string()
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
    ids
}

/// Startup closes only the scope of the program that was under way. The others
/// follow once it is over, a few at a time, and none is asked about twice.
#[test]
fn a_start_does_not_wait_for_the_scopes_of_programs_that_had_ended() {
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| store::insert_run(tx, &new_run("r"), None))
        .unwrap();
    save_core_scope(&f);
    let ids = ended_with_open_scopes(&f, 6);
    *f.host.core_close.lock().unwrap() =
        Some(Arc::new(|| Err(WireError::NeverSent("offline".into()))));
    f.supervisor.recover().unwrap();
    assert_eq!(*f.host.closes.lock().unwrap(), ["r"]);
    let result = f.supervisor.result("r").unwrap().unwrap();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["warnings"][0]["code"], "scope_close_failed");

    let (closing, asked) = mpsc::channel();
    let (go_on, may_close) = mpsc::channel::<()>();
    let may_close = Mutex::new(may_close);
    let open = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    *f.host.core_close.lock().unwrap() = Some(Arc::new({
        let (open, most) = (open.clone(), most.clone());
        move || {
            let now = open.fetch_add(1, Ordering::SeqCst) + 1;
            most.fetch_max(now, Ordering::SeqCst);
            closing.send(()).unwrap();
            let _ = may_close.lock().unwrap().recv();
            open.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }));
    f.supervisor.close_leftovers();
    for _ in 0..LEFTOVER_CLOSERS {
        asked.recv_timeout(TIMEOUT).unwrap();
    }
    // Core has answered none of them, and Basal serves.
    assert_eq!(
        f.supervisor.result("left-0").unwrap().unwrap()["status"],
        "completed"
    );
    drop(go_on);
    join_closers(&f);
    assert_eq!(most.load(Ordering::SeqCst), LEFTOVER_CLOSERS);
    let mut closes = f.host.closes.lock().unwrap().clone();
    closes.sort();
    assert_eq!(closes[..6], ids[..]);
    assert_eq!(closes[6..], ["r"], "its close had just failed");
}

#[test]
fn a_stop_begins_no_other_close_of_a_leftover_scope() {
    let f = Fixture::new();
    ended_with_open_scopes(&f, 9);
    f.supervisor.recover().unwrap();
    let (closing, asked) = mpsc::channel();
    let (go_on, may_close) = mpsc::channel::<()>();
    let may_close = Mutex::new(may_close);
    *f.host.core_close.lock().unwrap() = Some(Arc::new(move || {
        closing.send(()).unwrap();
        let _ = may_close.lock().unwrap().recv();
        Err(WireError::NeverSent("the connection is closing".into()))
    }));
    f.supervisor.close_leftovers();
    for _ in 0..LEFTOVER_CLOSERS {
        asked.recv_timeout(TIMEOUT).unwrap();
    }
    f.supervisor.stop_for_restart();
    drop(go_on);
    f.supervisor.shutdown().unwrap();
    assert_eq!(f.host.closes.lock().unwrap().len(), LEFTOVER_CLOSERS);
    // The next start finds all of them again.
    let owed = f
        .host
        .store
        .read(|conn| super::super::scope::owed(conn, 100))
        .unwrap();
    assert_eq!(owed.len(), 9);
}

/// Startup asks core to close a scope only while core may still hold it. An
/// expired one is neither closed nor opened again to learn its epoch: the fake
/// core answers nothing but a close. Its row never says that it was closed.
#[test]
fn restart_asks_core_only_about_scopes_that_can_still_be_open() {
    const NOW: i64 = 100;
    for running in [false, true] {
        for expiry in [Some(NOW), Some(NOW + 1), None] {
            let f = Fixture::new();
            let expired = expiry == Some(NOW);
            f.host
                .store
                .write(|tx| {
                    store::insert_run(tx, &new_run("r"), None)?;
                    if !running {
                        let completed = super::super::store::tests::completed();
                        store::commit_terminal(tx, "r", &completed, NOW)?;
                    }
                    let request = expiry.map_or(json!({}), |at| json!({"expires_at_ms":at}));
                    let opened = (!expired).then(|| {
                        json!({"scope":{"ref":"scope-r","epoch":7},
                            "expires_at_ms":expiry.unwrap_or(1),"catalog":[]})
                        .to_string()
                    });
                    tx.execute(
                        "INSERT INTO codemode_scopes(run_id,request,opened) VALUES ('r',?1,?2)",
                        rusqlite::params![request.to_string(), opened],
                    )?;
                    Ok(())
                })
                .unwrap();
            f.supervisor.recover().unwrap();
            close_leftovers(&f);
            let case = format!("running: {running}, expiry: {expiry:?}");
            let asked = f.host.events.lock().unwrap().clone();
            let asked = asked.iter().filter(|event| *event == "core_close").count();
            assert_eq!(asked, usize::from(!expired), "{case}");
            assert_eq!(scope_closed(&f.host.store), !expired, "{case}");
            let result = f.supervisor.result("r").unwrap().unwrap();
            let status = if running { "interrupted" } else { "completed" };
            assert_eq!(result["status"], status, "{case}");
            assert_eq!(result["warnings"], json!([]), "{case}");
        }
    }
}

/// A computer that slept through the expiry ends the program it still has. Its
/// scope is over, so core isn't asked, and nothing claims that it was closed.
#[test]
fn a_program_that_ends_after_its_scope_expired_asks_core_nothing() {
    let f = Fixture::new();
    f.standard();
    save_core_scope(&f);
    f.clock.set(2_460_100);
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(result["warnings"], json!([]));
    assert!(!f.host.events.lock().unwrap().contains(&"core_close".into()));
    assert!(!scope_closed(&f.host.store));
}

#[test]
fn tool_provider_migration_preserves_calls_and_schedules_legacy_scope_close() {
    let mut conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    for migration in &crate::schema::MIGRATIONS[..19] {
        conn.execute_batch(migration.statements).unwrap();
    }
    let tx = conn.transaction().unwrap();
    super::super::store::tests::insert_pre_49_run(&tx, "r");
    tx.execute(
        "UPDATE codemode_runs SET scope=?1 WHERE run_id='r'",
        [r#"{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"legacy","epoch":7}"#],
    )
    .unwrap();
    store::insert_call(&tx, "r", 0, "read", 4, CallStart::Intent { at: 100 }).unwrap();
    store::record_outcome(&tx, "r", 0, Outcome::Ok, None, 137).unwrap();
    store::insert_call(&tx, "r", 1, "read", 4, CallStart::Queued).unwrap();
    tx.commit().unwrap();
    conn.execute_batch(crate::schema::MIGRATIONS[19].statements)
        .unwrap();
    let calls = store::calls(&conn, "r").unwrap();
    assert_eq!(calls[0].outcome, Outcome::Ok);
    assert_eq!(calls[0].entered_at, Some(100));
    assert_eq!(calls[0].duration_ms, Some(37));
    assert_eq!(calls[1].outcome, Outcome::Pending);
    assert_eq!(calls[1].intent_at, None);
    let opened: String = conn
        .query_row(
            "SELECT opened FROM codemode_scopes WHERE run_id='r'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let opened: basal_host::run_scope::Opened = serde_json::from_str(&opened).unwrap();
    assert_eq!(
        opened.scope,
        basal_host::run_scope::Scope {
            reference: "legacy".into(),
            epoch: 7
        }
    );
    assert!(
        conn.execute(
            "UPDATE codemode_calls SET outcome='error',code='bad' WHERE run_id='r' AND position=0",
            []
        )
        .is_err()
    );
    // Current store code may touch tables from later migrations, so finish
    // migrating before exercising it.
    for migration in &crate::schema::MIGRATIONS[20..] {
        conn.execute_batch(migration.statements).unwrap();
    }
    let tx = conn.transaction().unwrap();
    store::settle_pending_calls(&tx, "r", 140).unwrap();
    store::commit_terminal(&tx, "r", &exhausted(Budget::PersonWait), 140).unwrap();
    tx.commit().unwrap();
    assert_eq!(
        store::calls(&conn, "r").unwrap()[1].outcome,
        Outcome::Cancelled
    );
    assert!(
        conn.execute(
            "UPDATE codemode_runs SET output='changed' WHERE run_id='r'",
            []
        )
        .is_err()
    );
}

#[test]
fn daemon_scope_end_interrupts_without_waiting_for_another_dispatch() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    let sent = f.attempt();
    f.host.scope_end.lock().unwrap().as_ref().unwrap()("scope_expired");
    let result = f.terminal();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "scope_expired");
    assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
    drop(sent);
}

#[test]
fn raw_scope_expired_refusal_and_provider_denial_have_distinct_outcomes() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt()
        .reply
        .send(Err(WireError::Refused {
            code: "denied".into(),
            message: "provider policy".into(),
        }))
        .unwrap();
    rejection(f.delivery(), "read", "denied", "denied");
    f.issue(1, "read", json!({}));
    f.attempt()
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "scope_expired".into(),
            message: "expired epoch".into(),
            detail: json!({}),
        }))
        .unwrap();
    let result = f.terminal();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "scope_expired");
    assert_eq!(result["calls"][0]["outcome"], "denied");
}

fn held_reply() -> Value {
    json!({"content":[{"type":"text","text":"Waiting for approval"}],"held":{"reason":"consent","detail":{"site":"example.test"}}})
}

fn late_entry(key: &str, event: &str, result: Value) -> Value {
    json!({"kind":"result","owner":"reserved:core","ref":"scope-r","scope_epoch":7,"custodian":"reserved:basal","call_key":key,"event_id":event,"settled_at":100,"result":result})
}

fn late_page(incarnation: &str, seq: u64, entries: Vec<Value>) -> Value {
    json!({"entries":entries,"cursor":{"provider_incarnation":incarnation,"seq":seq},"more":false})
}

impl Fixture {
    fn custody_attempt(&self, name: &str) -> CustodyAttempt {
        let attempt = self.custody_attempts.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(attempt.name, name);
        attempt
    }
    fn provider_held(&self) -> (Attempt, CustodyAttempt) {
        self.provider_held_with(held_reply(), FAR_DEADLINE)
    }
    /// Starts a run with the given wall deadline, issues one call, blocks the
    /// program on it, and has the provider hold it with `reply`.
    fn provider_held_with(&self, reply: Value, deadline: i64) -> (Attempt, CustodyAttempt) {
        self.host.content_results.store(true, Ordering::SeqCst);
        self.host.custody_controlled.store(true, Ordering::SeqCst);
        self.start(
            &[("read", "notes", "read", json!({}))],
            Limits::default(),
            deadline,
        );
        self.parent.recv_timeout(TIMEOUT).unwrap();
        self.issue(0, "read", json!(null));
        let call = self.attempt();
        // The provider's answer is sent only after the driver has handled the
        // program's block, so a run this test moves past its wall deadline is
        // ended by the hold it knows the program waits on, never by the interval
        // before the worker reported that wait.
        let handled = self.block_handled();
        self.worker
            .send(WorkerMessage::Blocked { awaiting: vec![0] })
            .unwrap();
        handled.recv_timeout(TIMEOUT).unwrap();
        call.reply.send(Ok(reply)).unwrap();
        // The driver starts late-result intake only after it has handled the
        // reply as held, so the first pull shows that handling is done.
        let pull = self.custody_attempt("late_results");
        assert_eq!(pull.input["since"], Value::Null);
        assert!(
            matches!(self.parent.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "a held reply must not settle the program's await"
        );
        assert_eq!(self.calls()[0].outcome, Outcome::Pending);
        (call, pull)
    }
}

#[test]
fn restore_hold_allows_live_program_delivery_and_stop() {
    for stop in [false, true] {
        let f = Fixture::new();
        prepare_restore(&f.host.store, &f.dir);
        let (call, pull) = f.provider_held();
        save_core_scope(&f);
        assert_eq!(f.supervisor.holds("r").len(), 1);
        if stop {
            // End the outstanding pull and let the fake provider answer the
            // subsequent withdrawal without a test thread handling it.
            f.host.custody_controlled.store(false, Ordering::SeqCst);
            pull.reply.send(Ok(late_page("i1", 0, vec![]))).unwrap();
            assert!(f.supervisor.cancel_run("r").unwrap());
            assert_eq!(f.terminal()["status"], "cancelled");
        } else {
            let entry = late_entry(
                &call.key,
                "live",
                json!({
                    "content":[{"type":"text","text":"approved"}],
                    "structuredContent":{"answer":42},
                }),
            );
            pull.reply
                .send(Ok(late_page("i1", 1, vec![entry])))
                .unwrap();
            assert_eq!(
                f.delivery().value,
                JsonText::new(r#"{"answer":42}"#).unwrap()
            );
            f.custody_attempt("late_results.ack")
                .reply
                .send(Ok(json!({})))
                .unwrap();
            f.finish("42");
            assert_eq!(f.terminal()["value"], 42);
        }
        assert_eq!(*f.host.closes.lock().unwrap(), ["r"]);
        assert!(scope_closed(&f.host.store));
    }
}

#[test]
fn restore_hold_finishes_a_new_program_without_acknowledging_a_mixed_page() {
    let f = Fixture::new();
    f.host
        .store
        .write(|tx| {
            assert!(store::insert_run(tx, &new_run("copied"), None)?);
            assert!(store::start_call(
                tx,
                "copied",
                0,
                "read",
                0,
                100,
                Some("notes")
            )?);
            Ok(())
        })
        .unwrap();
    prepare_restore(&f.host.store, &f.dir);

    let (call, pull) = f.provider_held();
    save_core_scope(&f);
    let old = late_entry(&store::call_key("copied", 0), "old", json!(null));
    let new = late_entry(
        &call.key,
        "live",
        json!({"content":[{"type":"text","text":"done"}],"structuredContent":{"answer":42}}),
    );
    // Let any unexpected provider request return instead of blocking the test.
    f.host.custody_controlled.store(false, Ordering::SeqCst);
    pull.reply
        .send(Ok(late_page("i1", 2, vec![old, new])))
        .unwrap();
    assert_eq!(
        f.delivery().value,
        JsonText::new(r#"{"answer":42}"#).unwrap()
    );
    f.finish("42");
    assert_eq!(f.terminal()["value"], 42);
    assert_eq!(*f.host.closes.lock().unwrap(), ["r"]);
    assert!(scope_closed(&f.host.store));
    assert_eq!(
        f.host.custody_count.load(Ordering::SeqCst),
        1,
        "the pull must be the only provider request; the mixed page cannot be acknowledged"
    );
}

#[test]
fn provider_held_reply_stays_pending_until_late_value_and_counts_person_wait() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held();
    assert!(f.parent.try_recv().is_err(), "held is not the final answer");
    assert_eq!(
        f.supervisor.holds("r"),
        [Hold {
            index: 0,
            tool: "read".into(),
            reason: Some("consent".into()),
            // The provider's detail passes through unread to the calling agent's reply.
            detail: Some(json!({"site":"example.test"})),
        }]
    );
    assert_eq!(f.calls()[0].outcome, Outcome::Pending);
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["calls"][0]["waited_on_person"],
        true
    );
    f.clock.set(1_100);
    let mut entry = late_entry(
        &call.key,
        "e1",
        json!({"content":[{"type":"text","text":"approved"}],"structuredContent":{"answer":42}}),
    );
    entry["settled_at"] = json!(1_100);
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(delivery.value, JsonText::new(r#"{"answer":42}"#).unwrap());
    assert!(
        f.supervisor.holds("r").is_empty(),
        "a settled call is no longer held"
    );
    let ack = f.custody_attempt("late_results.ack");
    assert_eq!(
        ack.input,
        json!({"through":{"provider_incarnation":"i1","seq":1}})
    );
    assert_eq!(f.calls()[0].outcome, Outcome::Ok, "settlement precedes ack");
    ack.reply.send(Ok(json!({}))).unwrap();
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["person_wait_ms"], 1_000);
    assert!(
        f.custody_attempts
            .recv_timeout(Duration::from_millis(75))
            .is_err()
    );
}

fn running_held_reply() -> Value {
    json!({"content":[{"type":"text","text":"Still working; the result will arrive later."}],"held":{"reason":"running"}})
}

/// A `running` hold is not a person wait: the call stays in custody and its
/// late result still settles it, but nobody is listed as waiting, the call
/// is not recorded as having waited on a person, and the held time is not
/// charged to the person-wait allowance.
#[test]
fn running_hold_delivers_its_late_result_without_counting_as_a_person_wait() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held_with(running_held_reply(), FAR_DEADLINE);
    assert!(f.parent.try_recv().is_err(), "held is not the final answer");
    assert!(
        f.supervisor.holds("r").is_empty(),
        "a running hold is not listed as waiting on a person"
    );
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["calls"][0]["waited_on_person"],
        false
    );
    f.clock.set(1_100);
    pull.reply.send(Ok(late_page("i1", 1, vec![late_entry(&call.key, "e1", json!({"content":[{"type":"text","text":"done"}],"structuredContent":{"answer":42}}))]))).unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(delivery.value, JsonText::new(r#"{"answer":42}"#).unwrap());
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["person_wait_ms"], 0);
    assert_eq!(result["calls"][0]["waited_on_person"], false);
}

/// With every call held and the program blocked, a consent hold stops the
/// run's wall clock and spends the person-wait allowance instead, so the run
/// outlives its wall deadline.
#[test]
fn consent_hold_pauses_the_wall_clock_and_spends_the_person_allowance() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held_with(held_reply(), 10_100);
    // The person's wait carries the clock past the run's wall deadline while
    // the call is held.
    f.clock.set(20_100);
    let mut entry = late_entry(
        &call.key,
        "e1",
        json!({"content":[{"type":"text","text":"approved"}],"structuredContent":{"answer":42}}),
    );
    entry["settled_at"] = json!(20_100);
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["person_wait_ms"], 20_000);
    assert_eq!(result["calls"][0]["waited_on_person"], true);
}

/// The clock can move while the driver judges its deadline, between counting
/// the person-wait allowance and comparing the time with the deadline. A run
/// waiting only on a person must not end at that instant: the time the clock
/// moved by is person time too, so the approval that arrives afterwards still
/// reaches the program.
#[test]
fn consent_hold_survives_a_clock_move_while_the_deadline_is_judged() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held_with(held_reply(), 10_100);
    let (paused, release) = f.pause_deadline_check();
    // A clock move wakes the driver to judge its deadline. This one leaves the
    // time unchanged, so the driver pauses having counted time up to 100.
    f.clock.advance(0);
    paused.recv_timeout(TIMEOUT).unwrap();
    // The person's wait carries the clock past the wall deadline at that
    // instant.
    f.clock.set(20_100);
    release.send(()).unwrap();
    let mut entry = late_entry(
        &call.key,
        "e1",
        json!({"content":[{"type":"text","text":"approved"}],"structuredContent":{"answer":42}}),
    );
    entry["settled_at"] = json!(20_100);
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["person_wait_ms"], 20_000);
    assert_eq!(result["calls"][0]["waited_on_person"], true);
}

/// The same hold with reason `running` keeps the wall clock going: the run
/// ends at its wall deadline, the held call is withdrawn, and nothing is
/// charged to the person-wait allowance.
#[test]
fn running_hold_spends_wall_time_and_ends_at_the_wall_deadline() {
    let f = Fixture::new();
    let (_, pull) = f.provider_held_with(running_held_reply(), 10_100);
    f.clock.set(20_100);
    let withdraw = f.custody_attempt("tool.withdraw");
    assert!(withdraw.input.get("reason").is_none());
    withdraw
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(result["person_wait_ms"], 0);
    assert_eq!(result["calls"][0]["waited_on_person"], false);
    assert_eq!(f.calls()[0].outcome, Outcome::Withdrawn);
    drop(pull);
}

#[test]
fn cancel_while_provider_held_withdraws_before_closing_scope() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held();
    let supervisor = f.supervisor.clone();
    let cancelled = thread::spawn(move || supervisor.cancel("r").unwrap().unwrap());
    let withdraw = f.custody_attempt("tool.withdraw");
    assert_eq!(
        withdraw.input,
        json!({"call_key":call.key,"scope":{"owner":"reserved:core","ref":"scope-r","scope_epoch":7}})
    );
    assert!(
        !f.host
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "core_close")
    );
    withdraw
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    assert_eq!(cancelled.join().unwrap()["status"], "cancelled");
    assert_eq!(f.calls()[0].outcome, Outcome::Withdrawn);
    drop(pull);
    assert!(
        f.attempts.try_recv().is_err(),
        "the held tool is never resent"
    );
}

#[test]
fn tagged_withdrawal_takes_back_held_and_unanswered_calls_in_parallel() {
    let f = Fixture::new();
    let (held_call, _pull) = f.provider_held();
    for position in 1..IN_FLIGHT as u64 {
        f.issue(position, "read", json!({}));
    }
    let calls = (1..IN_FLIGHT).map(|_| f.attempt()).collect::<Vec<_>>();
    let supervisor = f.supervisor.clone();
    let cancelled = spawn_bounded(move || {
        supervisor
            .cancel_with_started("r", Some("future_stop_v2"))
            .unwrap()
            .0
            .unwrap()
    });
    // Every withdrawal must be in flight before any provider answers, with
    // its own short deadline, not a series of two-second waits.
    let mut pending = BTreeMap::new();
    for _ in 0..IN_FLIGHT {
        let withdraw = f.custody_attempt("tool.withdraw");
        assert_eq!(withdraw.input["reason"], "future_stop_v2");
        assert!(withdraw.timeout <= Duration::from_secs(2));
        let key = withdraw.input["call_key"].as_str().unwrap().to_owned();
        assert!(pending.insert(key, withdraw.reply).is_none());
    }
    pending
        .remove(&held_call.key)
        .unwrap()
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    for (position, answer) in [
        (1, json!({"answer":"withdrawn"})),
        (
            2,
            json!({"answer":"completed","result_retained":true,"result":{"content":[{"type":"text","text":"done"}]}}),
        ),
    ] {
        pending
            .remove(&store::call_key("r", position))
            .unwrap()
            .send(Ok(answer))
            .unwrap();
    }
    for reply in pending.into_values() {
        reply.send(Ok(json!({"answer":"unknown_call"}))).unwrap();
    }
    assert_eq!(cancelled.join("tagged cancellation")["status"], "cancelled");
    let recorded = f.calls();
    assert_eq!(recorded[0].outcome, Outcome::Withdrawn);
    assert_eq!(recorded[1].outcome, Outcome::OutcomeUnknown);
    assert_eq!(recorded[1].code.as_deref(), Some("not_started"));
    assert_eq!(recorded[2].outcome, Outcome::Ok);
    assert_eq!(recorded[3].outcome, Outcome::OutcomeUnknown);
    assert_eq!(recorded[3].code.as_deref(), Some("no_outcome"));
    drop(calls);
}

#[test]
fn tagged_withdrawal_retries_once_when_provider_refuses_reason() {
    let f = Fixture::new();
    let (call, _pull) = f.provider_held();
    let supervisor = f.supervisor.clone();
    let cancelled = spawn_bounded(move || {
        supervisor
            .cancel_with_started("r", Some("person_stopped"))
            .unwrap()
            .0
            .unwrap()
    });
    let first = f.custody_attempt("tool.withdraw");
    assert_eq!(first.input["reason"], "person_stopped");
    let initial_timeout = first.timeout;
    first
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "invalid_request".into(),
            message: "unsupported reason".into(),
            detail: json!({"field":"arguments.reason"}),
        }))
        .unwrap();
    let repeat = f.custody_attempt("tool.withdraw");
    assert_eq!(repeat.input["call_key"], call.key);
    assert!(repeat.input.get("reason").is_none());
    assert!(repeat.timeout <= initial_timeout);
    repeat
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    assert_eq!(cancelled.join("reason refusal")["status"], "cancelled");
    assert_eq!(f.calls()[0].outcome, Outcome::Withdrawn);
    assert!(f.custody_attempts.try_recv().is_err());
}

/// The runner cuts its request and withdraws the call at the same time, and
/// the cut can arrive first. The provider must still learn that a person stopped.
#[test]
fn a_cut_waits_for_the_reason_before_it_takes_calls_back() {
    let f = Fixture::new();
    let (call, _pull) = f.provider_held();
    let supervisor = f.supervisor.clone();
    let cut = spawn_bounded(move || supervisor.cut("r").unwrap());
    // Let the cut arrive first; a cut that doesn't wait would withdraw now.
    assert!(
        f.custody_attempts
            .recv_timeout(Duration::from_millis(100))
            .is_err()
    );
    let supervisor = f.supervisor.clone();
    let withdrawn = spawn_bounded(move || {
        supervisor
            .cancel_with_started("r", Some("person_stopped"))
            .unwrap()
    });
    let withdraw = f.custody_attempt("tool.withdraw");
    assert_eq!(withdraw.input["call_key"], call.key);
    assert_eq!(withdraw.input["reason"], "person_stopped");
    withdraw
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    cut.join("request cut");
    assert_eq!(
        withdrawn.join("tagged withdrawal").0.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(f.calls()[0].outcome, Outcome::Withdrawn);
    assert!(f.custody_attempts.try_recv().is_err());
}

#[test]
fn a_cut_without_a_reason_takes_held_calls_back_without_one() {
    let f = Fixture::new();
    let (call, _pull) = f.provider_held();
    let supervisor = f.supervisor.clone();
    let cut = spawn_bounded(move || supervisor.cut("r").unwrap());
    let withdraw = f.custody_attempt("tool.withdraw");
    assert_eq!(withdraw.input["call_key"], call.key);
    assert!(withdraw.input.get("reason").is_none());
    withdraw
        .reply
        .send(Ok(json!({"answer":"withdrawn"})))
        .unwrap();
    cut.join("request cut");
    assert_eq!(f.terminal()["status"], "cancelled");
    assert_eq!(f.calls()[0].outcome, Outcome::Withdrawn);
}

#[test]
fn restart_with_a_held_call_sends_no_withdrawal() {
    let f = Fixture::new();
    let (_call, pull) = f.provider_held();
    f.supervisor.stop_for_restart();
    assert_eq!(f.terminal()["error"]["code"], "basal_restarted");
    drop(pull);
    f.supervisor.shutdown().unwrap();
    assert_eq!(
        f.host.custody_count.load(Ordering::SeqCst),
        1,
        "only the late-results read"
    );
}

#[test]
fn a_cut_alone_does_not_withdraw_an_unanswered_call() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    let _call = f.attempt();
    assert_eq!(
        f.supervisor.cancel("r").unwrap().unwrap()["status"],
        "cancelled"
    );
    assert_eq!(f.host.custody_count.load(Ordering::SeqCst), 0);
    assert_eq!(f.calls()[0].outcome, Outcome::OutcomeUnknown);
}

/// The person's time is used up: the call ends as an error the program can
/// catch, and the program goes on. What the error says depends on what the
/// provider answers, because the person may have said yes at the last moment.
#[test]
fn a_program_goes_on_when_no_person_answers() {
    for (answer, code, outcome) in [
        (
            json!({"answer":"withdrawn"}),
            "person_not_answered",
            Outcome::Withdrawn,
        ),
        (
            json!({"answer":"already_started","outcome":"unknown"}),
            "outcome_unknown",
            Outcome::OutcomeUnknown,
        ),
    ] {
        let f = Fixture::new();
        let (_, pull) = f.provider_held();
        f.clock.set(600_099);
        assert!(f.custody_attempts.try_recv().is_err(), "still time left");
        f.clock.set(600_100);
        let withdraw = f.custody_attempt("tool.withdraw");
        assert!(withdraw.input.get("reason").is_none());
        withdraw.reply.send(Ok(answer)).unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.position, 0);
        assert_eq!(delivery.settlement, Settlement::Rejected);
        let error: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        assert_eq!(error["code"], code);
        assert_eq!(error["outcome"], outcome.as_str());
        assert!(
            error["message"].as_str().unwrap().contains(
                "a program may wait for people for 10 minutes altogether, and they are used up"
            ),
            "{error}"
        );
        assert!(f.supervisor.holds("r").is_empty());

        // The rest of the program works as before.
        f.issue(1, "read", json!({}));
        f.attempt()
            .reply
            .send(Ok(json!({"content":[{"type":"text","text":"more"}]})))
            .unwrap();
        assert_eq!(f.delivery().settlement, Settlement::Fulfilled);

        // No time is left for a second question.
        f.issue(2, "read", json!({}));
        f.attempt().reply.send(Ok(held_reply())).unwrap();
        loop {
            let custody = f.custody_attempts.recv_timeout(TIMEOUT).unwrap();
            if custody.name == "tool.withdraw" {
                custody
                    .reply
                    .send(Ok(json!({"answer":"withdrawn"})))
                    .unwrap();
                break;
            }
        }
        let delivery = f.delivery();
        assert_eq!(delivery.position, 2);
        assert_eq!(delivery.settlement, Settlement::Rejected);

        // The run ends only once no request for late answers is under way.
        drop(pull);
        f.finish("42");
        let result = f.terminal();
        assert_eq!(result["status"], "completed");
        assert_eq!(result["person_wait_ms"], 600_000);
        assert_eq!(f.calls()[0].outcome, outcome);
        assert_eq!(f.calls()[2].outcome, Outcome::Withdrawn);
    }
}

/// The person answered just before the call was taken back.
#[test]
fn an_answer_at_the_last_moment_still_reaches_the_program() {
    let f = Fixture::new();
    let (_, pull) = f.provider_held();
    f.clock.set(600_100);
    f.custody_attempt("tool.withdraw")
        .reply
        .send(Ok(json!({"answer":"completed","result_retained":true,"result":{"content":[{"type":"text","text":"done"}],"structuredContent":{"n":42}}})))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    let value: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
    assert_eq!(value, json!({"n":42}));
    drop(pull);
    f.finish("42");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
}

#[test]
fn scope_end_while_provider_held_is_unknown_and_never_resent() {
    let f = Fixture::new();
    let (_, pull) = f.provider_held();
    f.host.scope_end.lock().unwrap().as_ref().unwrap()("scope_parent_ended");
    let result = f.terminal();
    assert_eq!(result["status"], "interrupted");
    assert_eq!(result["error"]["code"], "scope_parent_ended");
    assert_eq!(f.calls()[0].outcome, Outcome::OutcomeUnknown);
    assert!(f.custody_attempts.try_recv().is_err());
    assert!(f.attempts.try_recv().is_err());
    drop(pull);
}

#[test]
fn provider_incarnation_rereads_from_null_without_double_settlement() {
    let f = Fixture::new();
    let (first, pull) = f.provider_held();
    f.issue(1, "read", json!({}));
    let second = f.attempt();
    second.reply.send(Ok(held_reply())).unwrap();
    let e1 = late_entry(
        &first.key,
        "e1",
        json!({"content":[{"type":"text","text":"first"}],"structuredContent":{"n":11}}),
    );
    pull.reply
        .send(Ok(late_page("i1", 1, vec![e1.clone()])))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(delivery.value.as_str(), r#"{"n":11}"#);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    let stale = f.custody_attempt("late_results");
    assert_eq!(
        stale.input["since"],
        json!({"provider_incarnation":"i1","seq":1})
    );
    stale
        .reply
        .send(Err(WireError::Refused {
            code: "cursor_incarnation_changed".into(),
            message: "restarted".into(),
        }))
        .unwrap();
    let fresh = f.custody_attempt("late_results");
    assert_eq!(fresh.input["since"], Value::Null);
    fresh
        .reply
        .send(Ok(late_page(
            "i2",
            2,
            vec![e1, late_entry(&second.key, "e2", json!({"content":[{"type":"text","text":"second"}],"structuredContent":{"n":22}}))],
        )))
        .unwrap();
    let delivery = f.delivery();
    assert_eq!(delivery.position, 1);
    assert_eq!(delivery.settlement, Settlement::Fulfilled);
    assert_eq!(delivery.value.as_str(), r#"{"n":22}"#);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("33");
    assert_eq!(f.terminal()["status"], "completed");
    assert!(
        f.parent.try_recv().is_err(),
        "duplicate entry must not settle twice"
    );
    assert_eq!(
        f.calls()
            .iter()
            .filter(|c| c.outcome == Outcome::Ok)
            .count(),
        2
    );
}

#[test]
fn no_late_results_traffic_without_a_provider_held_reply() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    let call = f.attempt();
    // A dispatch slot and a provider route alone must not start the poller.
    f.worker
        .send(WorkerMessage::Blocked { awaiting: vec![0] })
        .unwrap();
    f.console_handshake("blocked\n");
    assert!(
        !f.supervisor.0.custody.has_held("codemode:r", "notes"),
        "blocking on a call must not put it in custody"
    );
    assert_eq!(
        f.host.custody_count.load(Ordering::SeqCst),
        0,
        "a blocked program without a held reply made custody requests"
    );
    call.reply.send(Ok(json!(123))).unwrap();
    f.delivery();
    f.finish("123");
    assert_eq!(f.terminal()["status"], "completed");
    assert_eq!(f.host.custody_count.load(Ordering::SeqCst), 0);
}

#[test]
fn onward_content_results_map_structured_text_and_errors_and_reject_malformed_held() {
    for (body, expected) in [
        (
            json!({"content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}),
            Ok(json!("one\ntwo")),
        ),
        (
            json!({"content":[{"type":"text","text":"display"}],"structuredContent":{"machine":7}}),
            Ok(json!({"machine":7})),
        ),
        (
            json!({"content":[{"type":"text","text":"denied"}],"isError":true,"errorCode":"permission_denied"}),
            Err("permission_denied"),
        ),
        (
            json!({"content":[{"type":"text","text":"bad"}],"isError":true,"errorCode":"bad_held","held":{"reason":"consent"}}),
            Err("reply_unreadable"),
        ),
        (
            json!({"content":[{"type":"text","text":"bad"}],"held":{"reason":"Not Snake Case"}}),
            Err("reply_unreadable"),
        ),
    ] {
        let f = Fixture::new();
        f.host.content_results.store(true, Ordering::SeqCst);
        f.standard();
        f.issue(0, "read", json!({}));
        f.attempt().reply.send(Ok(body)).unwrap();
        let delivery = f.delivery();
        match expected {
            Ok(value) => {
                assert_eq!(delivery.settlement, Settlement::Fulfilled);
                assert_eq!(delivery.value, JsonText::new(value.to_string()).unwrap());
            }
            Err(code) => {
                assert_eq!(delivery.settlement, Settlement::Rejected);
                let error: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
                assert_eq!(error["code"], code);
            }
        }
        assert_eq!(f.host.custody_count.load(Ordering::SeqCst), 0);
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
    }
}

#[test]
fn translation_data_does_not_crowd_out_a_refusals_retry_hint() {
    let f = Fixture::new();
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt()
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "rate_limited".into(),
            message: "wait".into(),
            detail: json!({"retry_after_ms":250,"causes":["x".repeat(MAX_VALUE_BYTES)]}),
        }))
        .unwrap();
    let delivered = f.delivery();
    assert_eq!(delivered.settlement, Settlement::Rejected);
    let error: Value = serde_json::from_str(delivered.value.as_str()).unwrap();
    assert_eq!(error["detail"], json!({"retry_after_ms":250}));
    f.finish("null");
    assert_eq!(f.terminal()["status"], "completed");
}

#[test]
fn a_refusal_larger_than_one_mib_only_rejects_its_call() {
    let large = "x".repeat(MAX_VALUE_BYTES);
    for (tool_result, message) in [
        (false, "rate limited"),
        (true, "rate limited"),
        (false, large.as_str()),
    ] {
        let f = Fixture::new();
        f.host.content_results.store(tool_result, Ordering::SeqCst);
        f.standard();
        f.issue(0, "read", json!({}));
        let detail = json!({"padding":large});
        let reply = if tool_result {
            Ok(json!({
                "content":[{"type":"text","text":message}],
                "isError":true,
                "errorCode":"rate_limited",
                "structuredContent":detail
            }))
        } else {
            Err(WireError::RefusedDetails {
                code: "rate_limited".into(),
                message: message.into(),
                detail,
            })
        };
        f.attempt().reply.send(reply).unwrap();
        let delivered = f.delivery();
        assert_eq!(delivered.settlement, Settlement::Rejected);
        let error: Value = serde_json::from_str(delivered.value.as_str()).unwrap();
        assert_eq!(error["code"], "rate_limited");
        assert_eq!(error["message"], message[..message.len().min(16 * 1024)]);
        assert_eq!(error["detail"], json!({"omitted":true}));
        assert_eq!(f.calls()[0].outcome, Outcome::Error);
        assert_eq!(f.calls()[0].code.as_deref(), Some("rate_limited"));
        f.finish("42");
        let result = f.terminal();
        assert_eq!(result["status"], "completed", "{result}");
        assert_eq!(result["value"], 42);
    }
}

#[test]
fn a_scope_code_in_a_tools_own_result_only_rejects_the_call() {
    let reply = json!({
        "content":[{"type":"text","text":"that session's scope ended"}],
        "isError":true,
        "errorCode":"scope_ended"
    });
    for late in [false, true] {
        let f = Fixture::new();
        if late {
            let (call, pull) = f.provider_held();
            pull.reply
                .send(Ok(late_page(
                    "i1",
                    1,
                    vec![late_entry(&call.key, "e", reply.clone())],
                )))
                .unwrap();
        } else {
            f.host.content_results.store(true, Ordering::SeqCst);
            f.standard();
            f.issue(0, "read", json!({}));
            f.attempt().reply.send(Ok(reply.clone())).unwrap();
        }
        rejection(f.delivery(), "read", "error", "scope_ended");
        if late {
            f.custody_attempt("late_results.ack")
                .reply
                .send(Ok(json!({})))
                .unwrap();
        }
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed", "late: {late}");
    }
}

#[test]
fn late_tool_result_errors_keep_structured_content_as_refusal_detail() {
    for detail in [
        Some(json!({"code":"rate_limited","message":"slow down","retry_after_ms":1500})),
        None,
    ] {
        let f = Fixture::new();
        let (call, pull) = f.provider_held();
        let mut reply = json!({
            "content":[{"type":"text","text":"rate limited"}],
            "isError":true,
            "errorCode":"rate_limited"
        });
        if let Some(detail) = &detail {
            reply["structuredContent"] = detail.clone();
        }
        let entry = late_entry(&call.key, "rate-limit", reply);
        pull.reply
            .send(Ok(late_page("i1", 1, vec![entry])))
            .unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Rejected);
        let rejection: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        assert_eq!(rejection["code"], "rate_limited");
        assert_eq!(rejection["message"], "rate limited");
        assert_eq!(rejection.get("detail"), detail.as_ref());
        assert_eq!(f.calls()[0].outcome, Outcome::Error);
        assert_eq!(f.calls()[0].code.as_deref(), Some("rate_limited"));
        f.custody_attempt("late_results.ack")
            .reply
            .send(Ok(json!({})))
            .unwrap();
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
        assert!(f.attempts.try_recv().is_err());
    }
}

#[test]
fn late_not_started_expired_and_error_results_are_terminal_without_retry() {
    for (kind, result, outcome, code) in [
        ("not_started", None, Outcome::Withdrawn, "not_started"),
        ("expired", None, Outcome::OutcomeUnknown, "result_expired"),
        (
            "result",
            Some(
                json!({"content":[{"type":"text","text":"No approval"}],"isError":true,"errorCode":"permission_denied"}),
            ),
            Outcome::Error,
            "permission_denied",
        ),
    ] {
        let f = Fixture::new();
        let (call, pull) = f.provider_held();
        let mut entry = late_entry(&call.key, "event", Value::Null);
        entry["kind"] = json!(kind);
        entry["reason"] = json!("restart_before_dispatch");
        entry.as_object_mut().unwrap().remove("result");
        if let Some(value) = result {
            entry["result"] = value;
        }
        pull.reply
            .send(Ok(late_page("i1", 1, vec![entry])))
            .unwrap();
        let delivery = f.delivery();
        assert_eq!(delivery.settlement, Settlement::Rejected);
        let rejection: Value = serde_json::from_str(delivery.value.as_str()).unwrap();
        assert_eq!(rejection["code"], code);
        assert_eq!(f.calls()[0].outcome, outcome);
        f.custody_attempt("late_results.ack")
            .reply
            .send(Ok(json!({})))
            .unwrap();
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
        assert!(f.attempts.try_recv().is_err());
    }
}

#[test]
fn route_draining_while_held_is_unknown_without_reopening() {
    let f = Fixture::new();
    let (_, pull) = f.provider_held();
    pull.reply
        .send(Err(WireError::ScopeCut("route drained".into())))
        .unwrap();
    assert_eq!(f.terminal()["status"], "interrupted");
    assert_eq!(f.calls()[0].outcome, Outcome::OutcomeUnknown);
    assert!(f.attempts.try_recv().is_err());
    assert!(f.custody_attempts.try_recv().is_err());
}

#[test]
fn wall_deadline_with_a_held_call_withdraws_even_when_worker_is_not_blocked() {
    let f = Fixture::new();
    f.host.custody_controlled.store(true, Ordering::SeqCst);
    f.host.content_results.store(true, Ordering::SeqCst);
    f.standard();
    f.issue(0, "read", json!({}));
    f.attempt().reply.send(Ok(held_reply())).unwrap();
    let pull = f.custody_attempt("late_results");
    f.clock.set(10_000);
    let withdraw = f.custody_attempt("tool.withdraw");
    withdraw
        .reply
        .send(Err(WireError::ScopeCut(
            "deadline drained the route".into(),
        )))
        .unwrap();
    assert_eq!(f.terminal()["status"], "budget_exhausted:wall");
    assert_eq!(f.calls()[0].outcome, Outcome::OutcomeUnknown);
    drop(pull);
}

#[path = "custody_review_tests.rs"]
mod custody_review;
#[path = "held_update_tests.rs"]
mod held_updates;

impl Fixture {
    fn sleep(&self, position: u64, args: &str) {
        self.worker
            .send(WorkerMessage::HostCall(HostCall {
                position,
                kind: CallKind::Primitive(Primitive::Sleep),
                args: JsonText::new(args).unwrap(),
            }))
            .unwrap();
    }

    /// Returns once the driver has handled every event sent before this call
    /// and the writer has passed every frame queued by then to the worker.
    /// Worker frames reach the driver in order and a manual clock move queues
    /// its event before returning, so a console line stored after them proves
    /// they were handled, without waiting on real time.
    fn settled(&self, marker: &str) {
        let line = format!("{marker}\n");
        self.worker
            .send(WorkerMessage::Console { line: line.clone() })
            .unwrap();
        let until = Instant::now() + TIMEOUT;
        while {
            self.save();
            !self.supervisor.result("r").unwrap().unwrap()["output"]
                .as_str()
                .unwrap()
                .ends_with(&line)
                || self.supervisor.0.unwritten.load(Ordering::SeqCst) != 0
        } {
            assert!(Instant::now() < until, "{marker} was not stored");
            thread::yield_now();
        }
    }
}

#[test]
fn a_sleep_completes_when_the_clock_reaches_it_and_is_not_a_tool_call() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits {
            tool_calls: 1,
            ..Limits::default()
        },
        FAR_DEADLINE,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.sleep(0, "250");
    f.settled("issued");
    assert!(
        f.parent.try_recv().is_err(),
        "the sleep ended before its time"
    );
    f.clock.advance(249);
    f.settled("almost");
    assert!(
        f.parent.try_recv().is_err(),
        "the sleep ended a millisecond early"
    );
    f.clock.advance(1);
    let woke = f.delivery();
    assert_eq!(
        (woke.position, woke.settlement, woke.value.as_str()),
        (0, Settlement::Fulfilled, "null")
    );
    // More sleeps still leave the whole one-call budget to the tool call.
    f.sleep(1, "0");
    assert_eq!(f.delivery().position, 1);
    f.sleep(2, "10000");
    f.settled("long");
    f.clock.advance(10_000);
    assert_eq!(f.delivery().position, 2);
    assert!(f.calls().is_empty(), "a sleep wrote a call row");
    f.issue(3, "read", json!({}));
    f.attempt()
        .reply
        .send(Err(WireError::RefusedDetails {
            code: "no_session".into(),
            message: "No session.".into(),
            detail: json!({}),
        }))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Rejected);
    f.worker
        .send(WorkerMessage::Finished {
            activation_id: 1,
            result: ActivationResult::Failed(Failure::ScriptHostRejection {
                position: 3,
                message: "HostError: No session.".into(),
            }),
        })
        .unwrap();
    let result = f.terminal();
    // The first tool call is call 1, although three sleeps came before it.
    assert_eq!(
        result["error"],
        json!({"code":"no_session","message":"read (call 1) failed: No session."})
    );
    assert_eq!(result["call_count"], 1);
    assert_eq!(f.calls().len(), 1);
    f.assert_order();
}

#[test]
fn a_sleep_outside_0_to_10000_ms_from_the_worker_is_a_profile_violation() {
    for args in ["10001", "-1", "1.5", "null", "\"5\""] {
        let f = Fixture::new();
        f.standard();
        f.sleep(0, args);
        let result = f.terminal();
        assert_eq!(result["status"], "failed", "{args}");
        assert_eq!(result["error"]["code"], "profile_violation", "{args}");
        assert!(f.calls().is_empty());
        f.assert_order();
    }
}

#[test]
fn the_10001st_sleep_of_a_run_is_a_profile_violation() {
    let f = Fixture::new();
    f.standard();
    // Long sleeps that never fall due, so every request stays a request.
    for position in 0..10_000 {
        f.sleep(position, "10000");
    }
    f.settled("at the limit");
    assert_eq!(
        f.supervisor.result("r").unwrap().unwrap()["status"],
        "running"
    );
    f.sleep(10_000, "10000");
    let result = f.terminal();
    assert_eq!(result["status"], "failed");
    assert_eq!(
        result["error"],
        json!({
            "code": "profile_violation",
            "message": "this program asked to sleep more than 10,000 times; the limit is 10,000 per run",
        })
    );
    f.assert_order();
}

#[test]
fn a_sleep_running_past_the_wall_deadline_ends_the_run_as_wall_exhausted() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits::default(),
        1_000,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.sleep(0, "10000");
    f.settled("sleeping");
    f.clock.set(999);
    f.settled("before the deadline");
    assert!(f.parent.try_recv().is_err());
    // The clock reaches the sleep's own end too, but the deadline came first.
    f.clock.set(10_100);
    let result = f.terminal();
    assert_eq!(result["status"], "budget_exhausted:wall");
    assert_eq!(result["error"]["code"], "budget_exhausted:wall");
    f.assert_order();
    assert!(
        !matches!(f.parent.try_recv(), Ok(ParentMessage::Deliver(_))),
        "the sleep was completed after the deadline"
    );
}

#[test]
fn cancelling_a_run_ends_its_sleep_at_once() {
    let f = Fixture::new();
    f.standard();
    f.sleep(0, "10000");
    f.settled("sleeping");
    let result = f.supervisor.cancel("r").unwrap().unwrap();
    assert_eq!(result["status"], "cancelled");
    assert_eq!(f.clock.now_ms(), 100, "the cancel needed no clock move");
    f.assert_order();
    assert!(
        !matches!(f.parent.try_recv(), Ok(ParentMessage::Deliver(_))),
        "a cancelled sleep was completed"
    );
}

#[test]
fn a_pending_sleep_keeps_held_time_off_the_person_wait_budget() {
    let f = Fixture::new();
    f.start(
        &[("read", "notes", "read", json!({}))],
        Limits::default(),
        FAR_DEADLINE,
    );
    f.parent.recv_timeout(TIMEOUT).unwrap();
    f.issue(0, "read", json!({}));
    let held = f.attempt();
    f.supervisor.held("r", 0, true).unwrap();
    f.sleep(1, "10000");
    block_worker(&f);
    // Every tool call is held on a person, but the program is also sleeping,
    // so this time is the program's own wait, not the person's.
    f.clock.advance(5_000);
    f.supervisor.held("r", 0, true).unwrap();
    f.clock.advance(5_000);
    assert_eq!(f.delivery().position, 1);
    f.supervisor.held("r", 0, false).unwrap();
    held.reply.send(Ok(json!(1))).unwrap();
    assert_eq!(f.delivery().position, 0);
    f.finish("1");
    assert_eq!(f.terminal()["person_wait_ms"], 0);
}

#[test]
fn starting_a_supervisor_reaps_finished_drivers() {
    let f = Fixture::new();
    let finished = thread::spawn(|| {});
    let until = Instant::now() + TIMEOUT;
    while !finished.is_finished() {
        assert!(Instant::now() < until, "fixture thread did not finish");
        thread::yield_now();
    }
    f.supervisor
        .0
        .drivers
        .lock()
        .unwrap()
        .threads
        .push(finished);
    f.standard();
    assert_eq!(f.supervisor.0.drivers.lock().unwrap().threads.len(), 1);
    f.finish("1");
    f.terminal();
}

#[test]
fn late_final_counts_person_time_only_through_provider_settlement() {
    let f = Fixture::new();
    let (call, pull) = f.provider_held();
    f.clock.set(1_100);
    let mut entry = late_entry(
        &call.key,
        "finished",
        json!({"content":[{"type":"text","text":"approved"}],"structuredContent":{"answer":42}}),
    );
    entry["settled_at"] = json!(400);
    pull.reply
        .send(Ok(late_page("i1", 1, vec![entry])))
        .unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
    f.custody_attempt("late_results.ack")
        .reply
        .send(Ok(json!({})))
        .unwrap();
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["person_wait_ms"], 300);
    assert_eq!(result["calls"][0]["waited_on_person"], true);
}

/// Waiting for the store's writer can take longer than the run has left.
#[test]
fn a_deadline_that_passes_before_the_starts_are_written_keeps_them_unsent() {
    let f = Fixture::new();
    f.save_only_when_needed();
    f.standard();
    f.issue(0, "read", json!(0));
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    let clock = f.clock.clone();
    *f.supervisor.0.before_save.lock().unwrap() = Some(Arc::new(move || clock.set(10_000)));
    f.issue(1, "read", json!(1));
    f.issue(2, "read", json!(2));
    assert_eq!(f.terminal()["status"], "budget_exhausted:wall");
    assert_eq!(f.calls()[0].outcome, Outcome::Ok);
    f.assert_never_sent(1, Outcome::Cancelled);
    // The run may end before the driver has read the second start.
    if f.calls().len() > 2 {
        f.assert_never_sent(2, Outcome::Cancelled);
    }
    assert!(f.attempts.try_recv().is_err());
}

#[test]
fn failed_held_cleanup_releases_the_worker_and_unblocks_its_reader() {
    let f = Fixture::new();
    let (exited, reader_exit) = mpsc::channel();
    *f.supervisor.0.before_reader_exit.lock().unwrap() = Some(Arc::new(move || {
        let _ = exited.send(());
    }));
    let (_, pull) = f.provider_held();
    f.host.store.write(|tx| {
        tx.execute_batch("CREATE TRIGGER test_fail_withdraw BEFORE UPDATE ON codemode_calls
            WHEN NEW.outcome='withdrawn' BEGIN SELECT RAISE(ABORT, 'withdrawal write failed'); END;")?;
        Ok(())
    }).unwrap();
    let supervisor = f.supervisor.clone();
    let cancel = thread::spawn(move || supervisor.cancel("r"));
    for _ in 0..2 {
        f.custody_attempt("tool.withdraw")
            .reply
            .send(Ok(json!({"answer":"withdrawn"})))
            .unwrap();
    }
    let error = cancel.join().unwrap().unwrap_err();
    assert!(
        error.to_string().contains("withdrawal write failed"),
        "{error}"
    );
    drop(pull);
    let reader_unblocked = reader_exit.recv_timeout(TIMEOUT).is_ok();
    assert!(
        reader_unblocked,
        "cleanup write failed and the worker reader stayed blocked"
    );
    f.supervisor.shutdown().unwrap();
    assert!(
        f.host
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "kill")
    );
    assert!(
        matches!(f.parent.try_recv(), Err(mpsc::TryRecvError::Disconnected)),
        "driver still owns the worker channel"
    );
}

/// A plugin tool admitted from a dynamic provider's own catalog is not named
/// in its manifest; the call-time check must not read that as a removed tool.
#[test]
fn a_dynamic_providers_undeclared_tool_stays_callable() {
    let snapshot = |provides: Value| {
        basal_host::catalog_snapshot::CatalogSnapshot::from_value(json!({"modules":[{
            "module_id":"plexus","capabilities":{"provides":provides},
            "roles":[{"role":"tool_provider","tools":[{"name":"web_search","execution_mode":"pure",
                "schema":{"type":"object"}}],"identity_scope":[],"concurrency":"serial",
                "emits_push":false,"sub_supervises":false}]}]}))
        .unwrap()
    };
    let dynamic = snapshot(json!([
        "call-modes/v1",
        basal_host::run_scope::TOOL_CATALOG_DYNAMIC_CAPABILITY
    ]));
    assert_eq!(
        super::live_declaration(&dynamic, "plexus", "linear_whoami"),
        Some(true)
    );
    assert_eq!(
        super::live_declaration(&dynamic, "plexus", "web_search"),
        Some(true)
    );
    let fixed = snapshot(json!(["call-modes/v1"]));
    assert_eq!(
        super::live_declaration(&fixed, "plexus", "linear_whoami"),
        Some(false)
    );
    assert_eq!(
        super::live_declaration(&dynamic, "absent", "linear_whoami"),
        None
    );
}

impl Fixture {
    /// Counts the transactions of `steps`. Only the program's own steps cause
    /// any: both timers are off.
    fn writes_of(&self, steps: impl FnOnce()) -> u64 {
        let before = self.host.store.write_transactions_for_test();
        steps();
        self.host.store.write_transactions_for_test() - before
    }

    /// Reports that the program waits for `awaiting`, and for nothing else.
    /// Returns when the driver knows it, because a tool's answer comes on
    /// another way and could overtake the report.
    fn blocked(&self, awaiting: &[u64]) {
        let reports = || self.supervisor.0.waiting_reports.load(Ordering::SeqCst);
        let before = reports();
        self.worker
            .send(WorkerMessage::Blocked {
                awaiting: awaiting.to_vec(),
            })
            .unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while reports() == before {
            assert!(Instant::now() < deadline, "blocked frame was not processed");
            thread::yield_now();
        }
    }

    fn only_the_programs_steps_write(&self) {
        self.save_only_when_needed();
        *self.supervisor.0.start_delay.lock().unwrap() = Some(Duration::from_secs(3_600));
    }
}

/// What a program costs besides its calls: one commit for its end, with the
/// last answers and output, and one that notes that its scope is closed.
const END_WRITES: u64 = 2;

#[test]
fn ten_calls_in_a_row_make_one_commit_each() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    f.standard();
    save_core_scope(&f);
    let writes = f.writes_of(|| {
        for n in 0..10 {
            f.worker
                .send(WorkerMessage::Console {
                    line: format!("{n}\n"),
                })
                .unwrap();
            f.issue(n, "read", json!(n));
            f.blocked(&[n]);
            f.attempt().reply.send(Ok(json!(n))).unwrap();
            assert_eq!(f.delivery().position, n);
        }
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
    });
    assert!(writes <= 10 + END_WRITES, "{writes} commits");
    assert!(f.calls().iter().all(|call| call.outcome == Outcome::Ok));
}

#[test]
fn ten_calls_together_make_two_commits() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    f.standard();
    save_core_scope(&f);
    let writes = f.writes_of(|| {
        for n in 0..10 {
            f.issue(n, "read", json!(n));
        }
        f.blocked(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let mut held: Vec<_> = (0..8).map(|_| f.attempt()).collect();
        for sent in held.drain(..2) {
            sent.reply.send(Ok(json!(true))).unwrap();
            f.delivery();
        }
        assert!(f.attempts.try_recv().is_err(), "sent before its commit");
        f.blocked(&[2, 3, 4, 5, 6, 7, 8, 9]);
        held.extend([f.attempt(), f.attempt()]);
        for sent in held {
            sent.reply.send(Ok(json!(true))).unwrap();
            f.delivery();
            f.blocked(&[]);
        }
        f.finish("null");
        assert_eq!(f.terminal()["status"], "completed");
    });
    assert!(writes <= 2 + END_WRITES, "{writes} commits");
    assert_eq!(f.calls().len(), 10);
    assert!(f.calls().iter().all(|call| call.outcome == Outcome::Ok));
}

#[test]
fn calls_start_when_eight_are_ready_even_if_the_program_goes_on() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    f.standard();
    for n in 0..7 {
        f.issue(n, "read", json!(n));
    }
    // A sleep that is over at once shows that the driver is past the calls.
    f.sleep(7, "0");
    assert_eq!(f.delivery().position, 7);
    assert!(f.attempts.try_recv().is_err());
    assert!(f.stored_calls().is_empty());
    f.issue(8, "read", json!(8));
    for _ in 0..8 {
        f.attempt();
    }
    assert_eq!(f.stored_calls().len(), 8);
}

#[test]
fn a_call_starts_soon_although_the_program_goes_on_computing() {
    let f = Fixture::new();
    f.save_only_when_needed();
    f.standard();
    f.issue(0, "read", json!(null));
    // No other frame follows, so only the driver's own timer can start it.
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    assert_eq!(f.delivery().settlement, Settlement::Fulfilled);
}

#[test]
fn a_run_that_ends_while_starts_wait_sends_none_and_stores_them_as_cancelled() {
    for ending in ["cancel", "restart", "failure", "wall"] {
        let f = Fixture::new();
        f.only_the_programs_steps_write();
        f.standard();
        f.issue(0, "read", json!(0));
        f.issue(1, "read", json!(1));
        f.sleep(2, "0");
        assert_eq!(f.delivery().position, 2);
        match ending {
            "cancel" => drop(f.supervisor.cancel("r").unwrap()),
            "restart" => f.supervisor.stop_for_restart(),
            "wall" => f.clock.set(10_000),
            _ => f
                .worker
                .send(WorkerMessage::Finished {
                    activation_id: 1,
                    result: ActivationResult::Failed(Failure::Script {
                        message: "Error: no".into(),
                    }),
                })
                .unwrap(),
        }
        let result = f.terminal();
        assert_eq!(result["call_count"], 2, "{ending}");
        f.assert_never_sent(0, Outcome::Cancelled);
        f.assert_never_sent(1, Outcome::Cancelled);
        assert!(f.attempts.try_recv().is_err(), "{ending} sent a call");
    }
}

#[test]
fn a_finished_program_still_sends_the_calls_it_did_not_wait_for() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    f.standard();
    f.issue(0, "read", json!(0));
    f.finish("7");
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["calls"][0]["outcome"], "ok");
}

/// Whether core has confirmed the close of the run's scope, as the store has
/// it.
fn scope_closed(store: &Store) -> bool {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT closed FROM codemode_scopes WHERE run_id='r'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn one_program_ending_loads_only_its_calls_in_constant_statements() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let exercise = |call_count| {
        let f = Fixture::new();
        let store = &f.host.store;
        for id in ["a", "b"] {
            store
                .write(|tx| {
                    assert!(store::insert_run(tx, &new_run(id), None)?);
                    for position in 0..call_count {
                        assert!(store::start_call(tx, id, position, "read", 0, 100, None)?);
                    }
                    tx.execute(
                        "UPDATE codemode_calls SET outcome='ok', duration_ms=1, held=1, \
                         waited_on_person=(position % 2 = 0) WHERE run_id=?1",
                        [id],
                    )?;
                    Ok(())
                })
                .unwrap();
        }

        let selects = Arc::new(AtomicUsize::new(0));
        let call_lists = Arc::new(AtomicUsize::new(0));
        let select_count = selects.clone();
        let call_list_count = call_lists.clone();
        store
            .with_writer_for_test(|conn| {
                // These result queries are prepared on every read. Count the
                // statements and how often one asks for a call's tool name.
                conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                    match ctx.action {
                        AuthAction::Select => {
                            select_count.fetch_add(1, Ordering::Relaxed);
                        }
                        AuthAction::Read {
                            table_name: "codemode_calls",
                            column_name: "tool",
                            ..
                        } => {
                            call_list_count.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                    Authorization::Allow
                }))
            })
            .unwrap();

        let (ending, endings) = mpsc::channel();
        f.supervisor.on_terminal(Arc::new(move |id| {
            ending.send(id.to_owned()).unwrap();
            Ok(())
        }));
        let (checked, checks) = mpsc::channel();
        *f.supervisor.0.before_terminal_sleep.lock().unwrap() = Some(Arc::new(move |id| {
            let (resume, paused) = mpsc::channel();
            if checked.send((id.to_owned(), resume)).is_ok() {
                let _ = paused.recv_timeout(TIMEOUT);
            }
        }));

        let wait = |id: &'static str| {
            let supervisor = f.supervisor.clone();
            spawn_bounded(move || supervisor.wait(id, TIMEOUT).unwrap())
        };
        let a = wait("a");
        let b = wait("b");
        let parked: BTreeMap<_, _> = (0..2)
            .map(|_| checks.recv_timeout(TIMEOUT).unwrap())
            .collect();
        assert_eq!(
            parked.keys().map(String::as_str).collect::<Vec<_>>(),
            ["a", "b"]
        );
        let terminal = super::super::store::tests::completed();
        f.clock.set(101);
        // Commit while both waiters are between checking SQLite and sleeping.
        store_end(&f.supervisor.0, "a", &terminal, None).unwrap();
        assert_eq!(endings.recv_timeout(TIMEOUT).unwrap(), "a");
        for resume in parked.into_values() {
            resume.send(()).unwrap();
        }
        let (still_running, resume_b) = checks.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(still_running, "b");
        let result = a.join("wait for a").expect("missed a's end");
        assert_eq!(result["status"], "completed");
        let calls = result["calls"].as_array().unwrap();
        assert_eq!(calls.len() as u64, call_count);
        for (position, call) in calls.iter().enumerate() {
            assert_eq!(call["waited_on_person"], position % 2 == 0);
        }
        assert_eq!(
            call_lists.load(Ordering::Relaxed),
            1,
            "only a's waiter reads calls"
        );
        let statements = selects.load(Ordering::Relaxed);

        // Release the other waiter only after taking the measurements.
        store_end(&f.supervisor.0, "b", &terminal, None).unwrap();
        resume_b.send(()).unwrap();
        assert!(b.join("wait for b").is_some());
        statements
    };

    assert_eq!(exercise(1), exercise(200));
}

#[test]
fn a_completed_program_is_answered_before_its_scope_is_closed() {
    let f = Fixture::new();
    f.only_the_programs_steps_write();
    f.standard();
    save_core_scope(&f);
    f.issue(0, "read", json!(null));
    f.blocked(&[0]);
    f.attempt().reply.send(Ok(json!(1))).unwrap();
    f.delivery();
    let (closing, asked) = mpsc::channel();
    let (go_on, may_close) = mpsc::channel::<()>();
    let may_close = Mutex::new(may_close);
    *f.host.core_close.lock().unwrap() = Some(Arc::new(move || {
        closing.send(()).unwrap();
        let _ = may_close.lock().unwrap().recv_timeout(TIMEOUT);
        Ok(())
    }));
    let writes = f.writes_of(|| {
        f.finish("42");
        asked.recv_timeout(TIMEOUT).unwrap();
    });
    assert_eq!(writes, 1, "the whole end is one commit");
    // Core has not answered yet.
    let result = f.supervisor.wait("r", TIMEOUT).unwrap().unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["value"], 42);
    assert_eq!(result["calls"][0]["outcome"], "ok");
    assert!(!scope_closed(&f.host.store));
    go_on.send(()).unwrap();
    f.terminal();
    assert!(scope_closed(&f.host.store));
    let events = f.host.events.lock().unwrap();
    let at = |name: &str| events.iter().position(|event| event == name).unwrap();
    assert!(at("kill") < at("core_close"), "{events:?}");
}

#[test]
fn a_scope_that_fails_to_close_doesnt_change_a_completed_result() {
    let f = Fixture::new();
    f.standard();
    save_core_scope(&f);
    *f.host.core_close.lock().unwrap() =
        Some(Arc::new(|| Err(WireError::NeverSent("offline".into()))));
    f.finish("42");
    let result = f.terminal();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["warnings"], json!([]));
    assert!(!scope_closed(&f.host.store));
    *f.host.core_close.lock().unwrap() = None;
    f.supervisor.recover().unwrap();
    close_leftovers(&f);
    assert!(scope_closed(&f.host.store), "the next start repeats it");
}

/// Closing the scope stops calls at their providers, so an ending with a call
/// under way still closes it before the run counts as over.
#[test]
fn other_endings_close_the_scope_before_the_run_is_over() {
    for finished in [false, true] {
        let f = Fixture::new();
        f.standard();
        save_core_scope(&f);
        f.issue(0, "read", json!(null));
        let open = f.attempt();
        if finished {
            f.finish("42");
            f.console_handshake("finished");
        }
        let (closing, seen) = mpsc::channel();
        let store = Arc::downgrade(&f.host.store);
        *f.host.core_close.lock().unwrap() = Some(Arc::new(move || {
            let store = store.upgrade().unwrap();
            let Lookup::Found(run) = store.read(|c| store::lookup(c, "r")).unwrap() else {
                panic!()
            };
            closing.send(run.status).unwrap();
            Ok(())
        }));
        f.supervisor.cancel("r").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), Status::Running);
        let result = f.terminal();
        let status = if finished { "completed" } else { "cancelled" };
        assert_eq!(result["status"], status);
        assert_eq!(result["calls"][0]["outcome"], "outcome_unknown");
        drop(open);
    }
}
