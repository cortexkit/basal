use super::*;
use crate::{
    NoHooks,
    model::RunState,
    run_log::{Lsn, RecoveredRecord},
    run_records::{Deferred, DispatchCount, Record, RecordLog},
    run_store::{TerminalWrite, lock_order},
    run_store_sql::{self as sql, EpochLsn, GcFloor, Meta},
};
use basal_proto::{CallKind, Primitive};
use serde_json::json;
use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
        mpsc,
    },
};

#[path = "verification_tests.rs"]
mod verification_matrix;

#[derive(Default)]
struct MemoryLog {
    records: Mutex<Vec<Record>>,
    synced: Mutex<usize>,
}
impl RecordLog for MemoryLog {
    fn reclaim(&self, _: std::collections::BTreeMap<String, Lsn>) -> Result<usize> {
        Ok(0)
    }
    fn append(&self, record: Record) -> Result<Lsn> {
        let mut records = self.records.lock().unwrap();
        records.push(record);
        Ok(Lsn {
            sequence: 1,
            offset: records.len() as u64,
        })
    }
    fn sync_through(&self, lsn: Lsn) -> Result<()> {
        lock_order::assert_sync_allowed();
        let mut synced = self.synced.lock().unwrap();
        *synced = (*synced).max(lsn.offset as usize);
        Ok(())
    }
}
impl MemoryLog {
    fn recover(self: &Arc<Self>, id: &str) -> Records {
        let mut records = self.records.lock().unwrap();
        records.truncate(*self.synced.lock().unwrap());
        let recovered: Vec<_> = records
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, record)| RecoveredRecord {
                lsn: Lsn {
                    sequence: 1,
                    offset: i as u64 + 1,
                },
                record,
            })
            .collect();
        Records::recover(id.into(), 10, self.clone(), &recovered).unwrap()
    }
}

struct Cut(Mutex<Option<Boundary>>);
impl Hooks for Cut {
    fn at(&self, _: &str, boundary: &Boundary) -> Step {
        lock_order::assert_lock_free();
        let mut cut = self.0.lock().unwrap();
        if cut.as_ref() == Some(boundary) {
            cut.take();
            Step::Crash
        } else {
            Step::Continue
        }
    }
}

type DispatchJob = Box<dyn FnOnce() + Send>;

struct Service {
    now: AtomicI64,
    slept: AtomicI64,
    gate: Mutex<Gate>,
    log: Arc<MemoryLog>,
    sent: Mutex<Vec<Intent>>,
    replies: Mutex<VecDeque<Reply>>,
    acks: Mutex<Vec<u64>>,
    refusals: Mutex<Vec<u64>>,
    closed: AtomicBool,
    stopped: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    file_log: Mutex<Option<Arc<crate::run_log::RunLog<Record>>>>,
    dispatch_revoked: AtomicBool,
    /// Returned by the next dispatch in place of a reply.
    dispatch_error: Mutex<Option<CoreError>>,
    patience: Mutex<Duration>,
    before_release: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    after_release_miss: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    held_dispatches: Mutex<Option<Vec<DispatchJob>>>,
    poll: Mutex<Duration>,
    force_expired_drain: AtomicBool,
}
impl CloseDriver for Service {
    fn stop_worker(&self, _: &str) -> Result<()> {
        lock_order::assert_lock_free();
        if let Some(sender) = self.stopped.lock().unwrap().take() {
            sender.send(()).unwrap();
        }
        Ok(())
    }
    fn closed(&self, _: &str) {
        lock_order::assert_lock_free();
        self.closed.store(true, Ordering::Release);
    }
    fn close_patience(&self) -> Duration {
        *self.patience.lock().unwrap()
    }
}
fn call(position: u64, op: &str) -> HostCall {
    HostCall {
        position,
        kind: CallKind::Op {
            module: "test".into(),
            op: op.into(),
        },
        args: JsonText::null(),
    }
}
fn arrival(position: u64, value: &str) -> Arrival {
    let value = JsonText::new(value).unwrap();
    Arrival {
        position,
        arrival_seq: 0,
        outcome: "fulfilled".into(),
        settlement: Settlement::Fulfilled,
        value_hash: crate::ids::payload_hash(Settlement::Fulfilled, &value),
        value,
        handle: None,
        usage: None,
        cost_micros: None,
        kv_effect: None,
        durability: Default::default(),
    }
}
impl Services for Service {
    fn spawn_dispatch(&self, job: Box<dyn FnOnce() + Send>) -> Result<()> {
        if let Some(held) = self.held_dispatches.lock().unwrap().as_mut() {
            held.push(job);
            return Ok(());
        }
        std::thread::spawn(job);
        Ok(())
    }
    fn install(&self, _: &LiveRun) -> Result<Gate> {
        lock_order::assert_lock_free();
        Ok(self.gate.lock().unwrap().clone())
    }
    fn prepare(
        &self,
        _: &LiveRun,
        call: &HostCall,
        _: &PrepareView,
        _: &Budgets,
    ) -> Result<Prepared> {
        lock_order::assert_lock_free();
        if crate::kv::is_kv(&call.kind) {
            return Ok(Prepared::Kv(crate::kv::KvLimits::default()));
        }
        if call.kind.is_synchronous() {
            return Ok(Prepared::Sync {
                value: JsonText::new("25").unwrap(),
                clock_ms: Some(self.now_ms()),
            });
        }
        let op = CallIdentity::new(call.clone(), StoredClass::Query).op;
        if op == "local" {
            return Ok(Prepared::Local {
                value: JsonText::null(),
                effect: Some(KvEffect::Set {
                    key: "counter".into(),
                    value: JsonText::new("7").unwrap(),
                }),
            });
        }
        if op == "refuse" {
            return Ok(Prepared::Refused {
                class: StoredClass::Query,
                value: JsonText::new("{\"code\":\"denied\"}").unwrap(),
                notify: true,
            });
        }
        let class = match op.as_str() {
            "write" => StoredClass::Mutation,
            "keyed" => StoredClass::KeyedMutation,
            _ => StoredClass::Query,
        };
        Ok(Prepared::Remote(Box::new(Intent {
            call: CallIdentity::new(call.clone(), class),
            idempotency_key: None,
            frozen_request: JsonText::new("{\"frozen\":true}").unwrap(),
            attempts: 1,
            dispatch_count_window: Some(DispatchCount {
                window_start: 0,
                count: 1,
            }),
            audit_at: self.now_ms(),
            reservation: (op == "model").then_some(crate::run_records::Reservation {
                input_tokens: 5,
                output_tokens: 3,
                cost_micros: 2,
                window_start: 0,
            }),
        })))
    }
    fn dispatch(&self, _: &LiveRun, intent: &Intent) -> Result<Reply> {
        lock_order::assert_lock_free();
        if let Some(file) = self.file_log.lock().unwrap().as_ref() {
            assert!(file.synced_lsn() > Lsn::default());
        } else {
            let records = self.log.records.lock().unwrap();
            let synced = *self.log.synced.lock().unwrap();
            assert!(
                records[..synced]
                    .iter()
                    .any(|r| matches!(&r.body, Body::Intent(i) if i == intent)),
                "host observed an unsynced Intent"
            );
        }
        self.sent.lock().unwrap().push(intent.clone());
        if let Some(error) = self.dispatch_error.lock().unwrap().take() {
            return Err(error);
        }
        Ok(self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Reply::Completed(arrival(intent.call.position, "42"))))
    }
    fn dispatch_committed(&self, _: &LiveRun, position: u64, _: Option<&str>) {
        lock_order::assert_lock_free();
        self.acks.lock().unwrap().push(position);
    }
    fn refusal_committed(&self, _: &LiveRun, position: u64) {
        lock_order::assert_lock_free();
        self.refusals.lock().unwrap().push(position);
    }
    fn dispatch_check(
        &self,
        tx: &rusqlite::Transaction<'_>,
        _: &LiveRun,
        _: &Intent,
    ) -> Result<DispatchCheck> {
        tx.execute("UPDATE meta SET value=value WHERE key='store_id'", [])?;
        if self.dispatch_revoked.load(Ordering::Acquire) {
            return Err(CoreError::Invalid("version revoked".into()));
        }
        Ok(DispatchCheck::Authorized(None))
    }
    fn before_worker_release(&self) {
        let hook = self.before_release.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
    fn after_worker_release_miss(&self) {
        let hook = self.after_release_miss.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
    fn worker_poll(&self) -> Duration {
        *self.poll.lock().unwrap()
    }
    fn writer_drain_deadline(&self, until: std::time::Instant) -> std::time::Instant {
        if self.force_expired_drain.load(Ordering::Acquire) {
            std::time::Instant::now()
        } else {
            until
        }
    }
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::Acquire)
    }
    fn slept_ms(&self) -> i64 {
        self.slept.load(Ordering::Acquire)
    }
}

#[test]
fn dollar_reservation_is_replaced_by_actual_cost_at_close() {
    let f = Fixture::new();
    let a = f.claim(0);
    let mut result = arrival(0, "7");
    result.cost_micros = Some(1);
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Completed(result));
    f.send(&a, 0, "model");
    let rows = accounting::rows(&a.state().unwrap(), &budgets()).unwrap();
    assert_eq!(
        rows.iter()
            .find(|r| r.window.0.starts_with("cost:"))
            .unwrap()
            .amount,
        1
    );
    a.finish(f.terminal(RunState::Failed)).unwrap();
    f.store
        .read(|conn| {
            let h = sql::history(conn, &f.live.run_id)?.unwrap();
            assert_eq!((h.tokens_charged, h.cost_microusd), (0, 1));
            let cost: f64 =
                conn.query_row("SELECT charged FROM classify_costs", [], |r| r.get(0))?;
            assert_eq!(cost, 0.000001);
            Ok(())
        })
        .unwrap();
}

struct Worker {
    welcome: basal_proto::Welcome,
    messages: VecDeque<basal_proto::WorkerMessage>,
    sent: Vec<basal_proto::ParentMessage>,
    killed: bool,
    after_long_running: Option<Box<dyn FnOnce() + Send>>,
    before_suspended: Option<Box<dyn FnOnce() + Send>>,
    timeout_once: bool,
}
impl Worker {
    fn new(messages: Vec<basal_proto::WorkerMessage>) -> Self {
        Self {
            welcome: basal_proto::Welcome {
                protocol_version: basal_proto::PROTOCOL_VERSION,
                engine: "staged-test".into(),
                prelude_hash: basal_proto::PreludeHash([0; 32]),
                codemode_prelude_hash: basal_proto::PreludeHash([0; 32]),
                confinement: basal_proto::Confinement::None,
            },
            messages: messages.into(),
            sent: Vec::new(),
            killed: false,
            after_long_running: None,
            before_suspended: None,
            timeout_once: false,
        }
    }
}
impl crate::channel::WorkerChannel for Worker {
    fn welcome(&self) -> &basal_proto::Welcome {
        &self.welcome
    }
    fn send(
        &mut self,
        message: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        self.sent.push(message.clone());
        if matches!(message, basal_proto::ParentMessage::LongRunning { .. })
            && let Some(hook) = self.after_long_running.take()
        {
            hook();
            self.timeout_once = true;
        }
        Ok(())
    }
    fn recv(
        &mut self,
        _: Duration,
    ) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        if std::mem::take(&mut self.timeout_once) {
            return Err(crate::ChannelError::Timeout);
        }
        let message = self
            .messages
            .pop_front()
            .ok_or(crate::ChannelError::Closed)?;
        if matches!(
            message,
            basal_proto::WorkerMessage::Finished {
                result: basal_proto::ActivationResult::Suspended { .. },
                ..
            }
        ) && let Some(hook) = self.before_suspended.take()
        {
            hook();
        }
        Ok(message)
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        panic!("driver uses timed receives")
    }
    fn fixture_inline_recv(&self) -> bool {
        true
    }
    fn kill(&mut self) {
        self.killed = true;
    }
}
fn request() -> basal_proto::ActivationRequest {
    basal_proto::ActivationRequest {
        activation_id: 0,
        profile: basal_proto::Profile::Flow,
        tools: Vec::new(),
        prelude_hash: basal_proto::PreludeHash([0; 32]),
        script: "return 1".into(),
        trigger: JsonText::null(),
        self_input: JsonText::null(),
        params_input: JsonText::null(),
        budgets: basal_proto::Budgets::default(),
        prefix: Vec::new(),
    }
}

fn control_failure_between_check_and_release(kind: &'static str) {
    use basal_proto::{ParentMessage, WorkerMessage};

    let f = Fixture::new();
    let a = f.claim(0);
    let Issued::Dispatch(dispatch) = a.issue(call(0, "query")).unwrap() else {
        panic!("expected a dispatch");
    };
    if kind == "agent_retired" {
        f.service
            .replies
            .lock()
            .unwrap()
            .push_back(Reply::Refused(Box::new(
                basal_host::flow_refusal::FlowRefusal::new(
                    basal_host::flow_refusal::RefusalReason::AgentRetired,
                    "test",
                    "query",
                ),
            )));
    } else {
        assert_eq!(kind, "version_revoked");
        f.service.dispatch_revoked.store(true, Ordering::Release);
    }
    assert!(control_failure(&a.state().unwrap()).is_none());
    let log = f.log.clone();
    *f.service.before_release.lock().unwrap() = Some(Box::new(move || {
        // The worker has checked for control failures, but has not taken the
        // actor lock to release an awaited arrival. Finish the held dispatch
        // here so its refusal lands deterministically inside that gap.
        dispatch.send().unwrap();
        let records = log.records.lock().unwrap();
        let synced = *log.synced.lock().unwrap();
        assert!(records[..synced].iter().any(|record| {
            matches!(&record.body, Body::Arrived(arrival) if arrival.position == 0)
        }));
    }));
    let mut worker = Worker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        WorkerMessage::Blocked { awaiting: vec![0] },
    ]);
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(matches!(end, crate::ActivationEnd::Failed { kind: actual, .. } if actual == kind));
    assert!(f.service.before_release.lock().unwrap().is_none());
    f.store
        .read(|conn| {
            let calls = crate::run_readers::calls(conn, &f.live.run_id, None)?;
            assert_eq!(calls.len(), 1);
            assert!(
                calls[0].outcome.is_none(),
                "a control refusal must stay unreleased"
            );
            let stored = sql::call(conn, &f.live.run_id, 0)?.unwrap();
            assert_eq!(stored.outcome, sql::CallOutcome::Rejected);
            assert_eq!(stored.error_code.as_deref(), Some(kind));
            let state: crate::run_records::CallState =
                serde_json::from_value(stored.detail).unwrap();
            assert!(state.delivery_order.is_none());
            let refusal = state.arrival.unwrap();
            assert_eq!(refusal.settlement, Settlement::Rejected);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(refusal.value.as_str()).unwrap()["code"],
                kind
            );
            assert!(state.deferred.unwrap().proven_unsent);
            let history = sql::history(conn, &f.live.run_id)?.unwrap();
            assert_eq!(history.state, RunState::Failed);
            assert_eq!(history.error_kind.as_deref(), Some(kind));
            assert_eq!(history.call_counts["outcome"]["rejected"], 1);
            Ok(())
        })
        .unwrap();
    assert!(worker.killed);
    assert!(
        !worker
            .sent
            .iter()
            .any(|message| matches!(message, ParentMessage::Deliver(_)))
    );
    if kind == "version_revoked" {
        assert!(f.service.sent.lock().unwrap().is_empty());
    }
}

#[test]
fn version_revoked_between_check_and_release_stays_unreleased() {
    control_failure_between_check_and_release("version_revoked");
}

#[test]
fn agent_retired_between_check_and_release_stays_unreleased() {
    control_failure_between_check_and_release("agent_retired");
}

#[test]
fn worker_loop_serves_real_kv_overlay_and_shared_sync_release_order() {
    use basal_proto::{ActivationResult, ParentMessage, WorkerMessage};
    let f = Fixture::new();
    let a = f.claim(0);
    let kv = |position, primitive, args: &str| HostCall {
        position,
        kind: CallKind::Primitive(primitive),
        args: JsonText::new(args).unwrap(),
    };
    let mut worker = Worker::new(vec![
        WorkerMessage::HostCall(kv(0, Primitive::KvSet, "{\"key\":\"x\",\"value\":3}")),
        WorkerMessage::HostCall(kv(1, Primitive::Now, "null")),
        WorkerMessage::Blocked { awaiting: vec![0] },
        WorkerMessage::HostCall(kv(2, Primitive::KvGet, "{\"key\":\"x\"}")),
        WorkerMessage::Blocked { awaiting: vec![2] },
        WorkerMessage::Finished {
            activation_id: a.generation,
            result: ActivationResult::Completed {
                value: JsonText::new("3").unwrap(),
            },
        },
    ]);
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(end, crate::ActivationEnd::Succeeded { value: "3".into() });
    let deliveries: Vec<_> = worker
        .sent
        .iter()
        .filter_map(|m| {
            if let ParentMessage::Deliver(o) = m {
                Some((o.position, o.delivery_order, o.value.as_str()))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(deliveries, vec![(1, 0, "20"), (0, 1, "true"), (2, 2, "3")]);
    assert!(!worker.killed);
    f.store
        .read(|conn| {
            let bytes: i64 =
                conn.query_row("SELECT bytes FROM kv WHERE key='x'", [], |r| r.get(0))?;
            assert_eq!(bytes, 2);
            assert!(sql::call(conn, &f.live.run_id, 0)?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
fn expired_run_never_resends_or_starts_worker() {
    let f = Fixture::new();
    let a = f.claim(0);
    drop(a.issue(call(0, "keyed")).unwrap());
    f.service.now.store(2000, Ordering::Release);
    let mut worker = Worker::new(Vec::new());
    assert!(
        matches!(a.drive(&mut worker,request(),Arc::new(Effects),Duration::from_secs(5)).unwrap(),crate::ActivationEnd::Failed { kind, .. } if kind == "deadline")
    );
    assert!(worker.sent.is_empty());
    assert!(f.service.sent.lock().unwrap().is_empty());
    assert!(
        f.store
            .read(|c| sql::call(c, &f.live.run_id, 0))
            .unwrap()
            .is_some()
    );
}

type WriteResult = std::result::Result<(), crate::ChannelError>;

struct BlockedInput {
    entered: mpsc::Sender<std::thread::ThreadId>,
    resume: mpsc::Receiver<WriteResult>,
}
impl crate::channel::WorkerWriter for BlockedInput {
    fn send(
        &mut self,
        message: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        use basal_proto::ParentMessage;
        match message {
            ParentMessage::Activate(_) => Ok(()),
            ParentMessage::Deliver(_) => {
                self.entered.send(std::thread::current().id()).unwrap();
                self.resume
                    .recv()
                    .unwrap_or(Err(crate::ChannelError::Closed))
            }
            other => panic!("unexpected parent message {other:?}"),
        }
    }
}

struct BufferedOutput(mpsc::Receiver<basal_proto::WorkerMessage>);
impl crate::channel::WorkerReceiver for BufferedOutput {
    fn recv(&mut self) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        self.0.recv().map_err(|_| crate::ChannelError::Closed)
    }
}

struct WedgedWorker {
    welcome: basal_proto::Welcome,
    input: Option<BlockedInput>,
    output: Option<BufferedOutput>,
    close: Option<mpsc::Sender<WriteResult>>,
}
impl crate::WorkerChannel for WedgedWorker {
    fn welcome(&self) -> &basal_proto::Welcome {
        &self.welcome
    }
    fn send(
        &mut self,
        message: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        crate::channel::WorkerWriter::send(self.input.as_mut().unwrap(), message)
    }
    fn recv(
        &mut self,
        _: Duration,
    ) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        panic!("the driver reads the worker through its split receiver")
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        Box::new(self.output.take().unwrap())
    }
    fn writer(&mut self) -> Option<Box<dyn crate::channel::WorkerWriter>> {
        Some(Box::new(self.input.take().unwrap()))
    }
    fn restore_writer(&mut self, writer: Box<dyn crate::channel::WorkerWriter>) -> Option<()> {
        let writer: Box<dyn std::any::Any + Send> = writer;
        self.input = Some(*writer.downcast::<BlockedInput>().ok()?);
        Some(())
    }
    fn kill(&mut self) {
        if let Some(close) = self.close.take() {
            let _ = close.send(Err(crate::ChannelError::Closed));
        }
    }
}

fn drive_with_blocked_delivery(
    next_frame: impl FnOnce(&Fixture, &Activation) -> basal_proto::WorkerMessage,
    effects: impl FnOnce(mpsc::Sender<WriteResult>) -> Arc<dyn TerminalEffects>,
) -> (crate::ActivationEnd, WedgedWorker) {
    use basal_proto::WorkerMessage;

    let f = Fixture::new();
    *f.service.poll.lock().unwrap() = Duration::from_secs(600);
    let a = f.claim(0);
    let (entered, writing) = mpsc::channel();
    let (close, resume) = mpsc::channel();
    let (output, frames) = mpsc::channel();
    let mut worker = WedgedWorker {
        welcome: Worker::new(Vec::new()).welcome,
        input: Some(BlockedInput { entered, resume }),
        output: Some(BufferedOutput(frames)),
        close: Some(close.clone()),
    };
    output
        .send(WorkerMessage::HostCall(HostCall {
            position: 0,
            kind: CallKind::Primitive(Primitive::Now),
            args: JsonText::null(),
        }))
        .unwrap();
    let end = std::thread::scope(|scope| {
        let (done, result) = mpsc::channel();
        let channel = &mut worker;
        let activation = &a;
        let effects = effects(close.clone());
        let driver = scope.spawn(move || {
            let end = activation.drive(channel, request(), effects, Duration::from_secs(600));
            let _ = done.send(end);
        });
        let safety_limit = Duration::from_secs(20);
        let send_thread = writing.recv_timeout(safety_limit);
        // Buffer another frame. The reader cannot take it until the driver
        // asks for the next frame.
        let _ = output.send(next_frame(&f, &a));
        drop(output);
        if send_thread == Ok(driver.thread().id()) {
            // An inline write pins the driver even after the clock advances.
            // Close the fake pipe so the old loop returns instead of hanging the test.
            assert!(!driver.is_finished());
            close.send(Err(crate::ChannelError::Closed)).unwrap();
        }
        let end = result.recv_timeout(safety_limit);
        if end.is_err() {
            // Let the scope join even if the driver incorrectly joins before kill.
            let _ = close.send(Err(crate::ChannelError::Closed));
        }
        driver.join().unwrap();
        send_thread.unwrap();
        end.expect("the driver did not end with a delivery blocked")
            .unwrap()
    });
    (end, worker)
}

#[test]
fn blocked_worker_input_does_not_hide_the_activation_deadline() {
    let (end, worker) = drive_with_blocked_delivery(
        |f, activation| {
            let deadline_at = activation
                .with_state(|state| state.claim.as_ref().unwrap().deadline_at)
                .unwrap();
            f.service.now.store(deadline_at + 1, Ordering::Release);
            basal_proto::WorkerMessage::Blocked { awaiting: vec![] }
        },
        |_| Arc::new(Effects),
    );
    assert_eq!(
        end,
        crate::ActivationEnd::Failed {
            kind: "deadline".into(),
            detail: "the run passed its wall-clock deadline".into(),
        }
    );
    assert!(worker.close.is_none(), "the blocked writer must be killed");
}

#[test]
fn finished_with_a_write_blocked_at_the_deadline_kills_instead_of_restoring_writer() {
    let (end, worker) = drive_with_blocked_delivery(
        |f, activation| {
            f.service.force_expired_drain.store(true, Ordering::Release);
            basal_proto::WorkerMessage::Finished {
                activation_id: activation.generation,
                result: basal_proto::ActivationResult::Completed {
                    value: JsonText::null(),
                },
            }
        },
        |_| Arc::new(Effects),
    );
    assert_eq!(
        end,
        crate::ActivationEnd::Succeeded {
            value: "null".into()
        }
    );
    assert!(worker.close.is_none(), "the worker was not killed");
    assert!(worker.input.is_none(), "the worker's input was restored");
}

struct FinishDelivery(mpsc::Sender<WriteResult>);
impl TerminalEffects for FinishDelivery {
    fn capture(&self, _: &LiveRun, _: &State, state: RunState) -> Result<Box<dyn TerminalWrite>> {
        assert_eq!(state, RunState::Succeeded);
        // The worker received the delivery before sending Finished. Delay the
        // successful return from send until the driver is committing that result.
        self.0.send(Ok(())).unwrap();
        Ok(Box::new(Effects))
    }
}

#[test]
fn finished_before_the_last_write_returns_keeps_the_worker() {
    let (end, worker) = drive_with_blocked_delivery(
        |_, activation| basal_proto::WorkerMessage::Finished {
            activation_id: activation.generation,
            result: basal_proto::ActivationResult::Completed {
                value: JsonText::null(),
            },
        },
        |resume| Arc::new(FinishDelivery(resume)),
    );
    assert_eq!(
        end,
        crate::ActivationEnd::Succeeded {
            value: "null".into()
        }
    );
    assert!(worker.close.is_some(), "a healthy worker was killed");
    assert!(worker.input.is_some(), "the writer was not restored");
}

#[test]
fn blocked_frame_flood_fills_the_writer_queue_and_retires_the_worker() {
    use basal_proto::WorkerMessage;

    let f = Fixture::new();
    let a = f.claim(0);
    let (entered, _writing) = mpsc::channel();
    let (close, resume) = mpsc::channel();
    let (output, frames) = mpsc::channel();
    let mut worker = WedgedWorker {
        welcome: Worker::new(Vec::new()).welcome,
        input: Some(BlockedInput { entered, resume }),
        output: Some(BufferedOutput(frames)),
        close: Some(close.clone()),
    };
    for position in 0..300 {
        assert!(matches!(
            a.issue(call(position, "local")).unwrap(),
            Issued::Pending
        ));
        output
            .send(WorkerMessage::Blocked {
                awaiting: vec![position],
            })
            .unwrap();
    }

    let end = std::thread::scope(|scope| {
        let (done, result) = mpsc::channel();
        let channel = &mut worker;
        let activation = &a;
        let driver = scope.spawn(move || {
            let end = activation.drive(
                channel,
                request(),
                Arc::new(Effects),
                Duration::from_secs(600),
            );
            let _ = done.send(end);
        });
        // Keep both pipes open and the manual clock unchanged. Queue overflow,
        // not EOF or the deadline, must make the activation return.
        let end = result.recv_timeout(Duration::from_secs(20));
        drop(output);
        if end.is_err() {
            let _ = close.send(Err(crate::ChannelError::Closed));
        }
        driver.join().unwrap();
        end.expect("a full writer queue did not end the activation")
            .unwrap()
    });
    assert_eq!(end, crate::ActivationEnd::Requeued);
    assert!(worker.close.is_none(), "the worker was not killed");
    assert!(worker.input.is_none(), "the worker's input was restored");

    let released = f
        .log
        .records
        .lock()
        .unwrap()
        .iter()
        .filter(|r| matches!(r.body, Body::Released { .. }))
        .count();
    // The driver records a release before enqueueing it. Depending on whether
    // Activate or the first delivery has left the queue, the failed enqueue
    // accounts for release 64, 65 or 66.
    assert!(
        (64..=66).contains(&released),
        "unexpected release count: {released}"
    );
}

/// A worker read through a split receiver, as the driver reads real workers:
/// it issues `calls` queries one at a time, blocking on each. It completes
/// once the last outcome arrives, or suspends if the blocked call is long-running.
struct SplitWorker {
    welcome: basal_proto::Welcome,
    input: Option<SplitInput>,
    frames: mpsc::Sender<SplitFrame>,
    receiver: Option<SplitReceiver>,
    delivered: Arc<Mutex<Vec<basal_proto::Outcome>>>,
}

type SplitFrame = std::result::Result<basal_proto::WorkerMessage, crate::ChannelError>;

struct SplitInput {
    generation: u64,
    calls: u64,
    frames: mpsc::Sender<SplitFrame>,
    log: Arc<MemoryLog>,
    delivered: Arc<Mutex<Vec<basal_proto::Outcome>>>,
}
impl SplitWorker {
    fn new(f: &Fixture, generation: u64, calls: u64) -> Self {
        let (frames, receiver) = mpsc::channel();
        let delivered = Arc::new(Mutex::new(Vec::new()));
        Self {
            welcome: Worker::new(Vec::new()).welcome,
            input: Some(SplitInput {
                generation,
                calls,
                frames: frames.clone(),
                log: f.log.clone(),
                delivered: delivered.clone(),
            }),
            frames,
            receiver: Some(SplitReceiver {
                frames: receiver,
                service: f.service.clone(),
                reads: 0,
            }),
            delivered,
        }
    }
}

impl SplitInput {
    fn issue(position: u64) -> Vec<basal_proto::WorkerMessage> {
        vec![
            basal_proto::WorkerMessage::HostCall(call(position, "query")),
            basal_proto::WorkerMessage::Blocked {
                awaiting: vec![position],
            },
        ]
    }
}
struct SplitReceiver {
    frames: mpsc::Receiver<SplitFrame>,
    service: Arc<Service>,
    reads: usize,
}
impl crate::channel::WorkerReceiver for SplitReceiver {
    fn recv(&mut self) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        self.reads += 1;
        if self.reads == 3 {
            // The driver has handled the call and the Blocked frame and now
            // waits for a frame that only the delivery will cause. Finish the
            // held dispatch only now, so nothing but its completion can end
            // that wait.
            let held = self.service.held_dispatches.lock().unwrap().take();
            for job in held.unwrap_or_default() {
                std::thread::spawn(job);
            }
        }
        self.frames
            .recv()
            .map_err(|_| crate::ChannelError::Closed)?
    }
}

impl crate::channel::WorkerWriter for SplitInput {
    fn send(
        &mut self,
        message: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        use basal_proto::{ActivationResult, ParentMessage, WorkerMessage};
        let reply = match message {
            ParentMessage::Activate(_) => Self::issue(0),
            ParentMessage::Deliver(outcome) => {
                let records = self.log.records.lock().unwrap();
                let synced = *self.log.synced.lock().unwrap();
                assert!(
                    records[..synced].iter().any(|r| matches!(
                        &r.body,
                        Body::Arrived(a) if a.position == outcome.position
                    )),
                    "an outcome was delivered before its arrival was synced"
                );
                self.delivered.lock().unwrap().push(outcome.clone());
                if outcome.position + 1 < self.calls {
                    Self::issue(outcome.position + 1)
                } else {
                    vec![WorkerMessage::Finished {
                        activation_id: self.generation,
                        result: ActivationResult::Completed {
                            value: JsonText::new("1").unwrap(),
                        },
                    }]
                }
            }
            ParentMessage::LongRunning { positions } => vec![WorkerMessage::Finished {
                activation_id: self.generation,
                result: ActivationResult::Suspended {
                    awaited: positions.clone(),
                },
            }],
            other => panic!("unexpected parent message {other:?}"),
        };
        for frame in reply {
            self.frames
                .send(Ok(frame))
                .map_err(|_| crate::ChannelError::Closed)?;
        }
        Ok(())
    }
}

impl crate::channel::WorkerChannel for SplitWorker {
    fn welcome(&self) -> &basal_proto::Welcome {
        &self.welcome
    }
    fn send(
        &mut self,
        _: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        panic!("the driver writes to split workers through their writer")
    }
    fn recv(
        &mut self,
        _: Duration,
    ) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        panic!("the driver reads split workers through their receiver")
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        Box::new(self.receiver.take().expect("one receiver per activation"))
    }
    fn writer(&mut self) -> Option<Box<dyn crate::channel::WorkerWriter>> {
        Some(Box::new(self.input.take()?))
    }
    // Killing ends a blocked receive, as it does for a real worker.
    fn kill(&mut self) {
        let _ = self.frames.send(Err(crate::ChannelError::Closed));
    }
}

#[test]
fn finished_dispatch_wakes_the_frame_wait_and_keeps_synced_release_order() {
    let f = Fixture::new();
    // A frame poll longer than the activation timeout: only the finished
    // dispatch itself can wake the driver in time to deliver the outcome.
    *f.service.poll.lock().unwrap() = Duration::from_secs(600);
    *f.service.held_dispatches.lock().unwrap() = Some(Vec::new());
    let a = f.claim(0);
    let mut worker = SplitWorker::new(&f, a.generation, 1);
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(end, crate::ActivationEnd::Succeeded { value: "1".into() });
    assert!(f.service.held_dispatches.lock().unwrap().is_none());
    assert_eq!(
        worker
            .delivered
            .lock()
            .unwrap()
            .iter()
            .map(|o| (o.position, o.delivery_order, o.value.as_str()))
            .collect::<Vec<_>>(),
        vec![(0, 0, "42")]
    );
    // The call's records keep their causal order: the intent, then the
    // arrival, then its release under the shared delivery counter.
    let order: Vec<_> = f
        .log
        .records
        .lock()
        .unwrap()
        .iter()
        .filter_map(|r| match &r.body {
            Body::Intent(i) => Some(format!("intent:{}", i.call.position)),
            Body::Arrived(a) => Some(format!("arrived:{}", a.position)),
            Body::Released {
                position,
                delivery_order,
            } => Some(format!("released:{position}:{delivery_order}")),
            _ => None,
        })
        .collect();
    assert_eq!(order, vec!["intent:0", "arrived:0", "released:0:0"]);
    assert_eq!(*f.service.acks.lock().unwrap(), vec![0]);
}

#[test]
fn refusal_arriving_after_release_miss_is_delivered_without_suspending() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};

    let f = Fixture::new();
    let refusal = FlowRefusal::new(RefusalReason::SinkTargetNotInAudience, "test", "query");
    let value = refusal.outcome().value;
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Refused(Box::new(refusal)));
    *f.service.held_dispatches.lock().unwrap() = Some(Vec::new());
    let service = f.service.clone();
    *f.service.after_release_miss.lock().unwrap() = Some(Box::new(move || {
        // Record the refusal after release found no arrival, but before the
        // driver checks whether to report the blocked call as long-running.
        let mut jobs = service.held_dispatches.lock().unwrap().take().unwrap();
        assert_eq!(jobs.len(), 1);
        jobs.pop().unwrap()();
    }));
    // Only the recorded reply's wake, not a frame poll, should resume the loop.
    *f.service.poll.lock().unwrap() = Duration::from_secs(600);
    let a = f.claim(0);
    let mut worker = SplitWorker::new(&f, a.generation, 1);
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(end, crate::ActivationEnd::Succeeded { value: "1".into() });
    let delivered = worker.delivered.lock().unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].settlement, Settlement::Rejected);
    assert_eq!(delivered[0].value, value);
}

#[test]
fn worker_loop_and_preparation_never_copy_the_whole_run_state() {
    const CALLS: u64 = 32;
    let f = Fixture::new();
    let a = f.claim(0);
    let mut worker = SplitWorker::new(&f, a.generation, CALLS);
    super::STATE_COPIES.with(|copies| copies.set(0));
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(10),
        )
        .unwrap();
    assert_eq!(end, crate::ActivationEnd::Succeeded { value: "1".into() });
    // The loop borrows the state under the actor and preparation gets a
    // PrepareView; copying the whole state per pass or per call made a run's
    // cost grow with the square of its call count.
    let copies = super::STATE_COPIES.with(std::cell::Cell::get);
    assert_eq!(copies, 0, "{copies} full state copies for {CALLS} calls");
    assert_eq!(
        worker
            .delivered
            .lock()
            .unwrap()
            .iter()
            .map(|o| (o.position, o.delivery_order))
            .collect::<Vec<_>>(),
        (0..CALLS).map(|p| (p, p)).collect::<Vec<_>>()
    );
}

/// The activation loop looks up single calls to recover, prepare and release
/// them. How many it looks up for one more call must not depend on how many the
/// run has made before. This counts only those lookups on the loop's own thread
/// (see [`visited`]). The accounting still walks all calls for each new one.
#[test]
fn the_loops_call_lookups_per_new_call_do_not_grow_with_the_run() {
    use crate::run_records::CALLS_VISITED;
    let visits = |calls: u64| {
        let f = Fixture::new();
        // Only frames and recorded replies wake the loop, so that a slow
        // machine makes no extra passes.
        *f.service.poll.lock().unwrap() = Duration::from_secs(600);
        let a = f.claim(0);
        let mut worker = SplitWorker::new(&f, a.generation, calls);
        CALLS_VISITED.with(|visited| visited.set(0));
        let end = a
            .drive(
                &mut worker,
                request(),
                Arc::new(Effects),
                Duration::from_secs(60),
            )
            .unwrap();
        assert_eq!(end, crate::ActivationEnd::Succeeded { value: "1".into() });
        CALLS_VISITED.with(std::cell::Cell::get)
    };
    // A sequential script has one open call. Each pass looks at it for a
    // recovery and for a release, and a call takes a few passes: one for its
    // frame, one for the wait and one for the reply.
    for calls in [8, 80] {
        let visited = visits(calls);
        // Releasing a reply looks up its call, so a count below this would mean
        // that the lookups are no longer counted.
        assert!(
            visited >= calls as usize,
            "only {visited} looks for {calls} calls"
        );
        assert!(
            visited <= 8 * calls as usize,
            "{visited} looks for {calls} calls"
        );
    }
}

struct Effects;
impl TerminalEffects for Effects {
    fn capture(&self, _: &LiveRun, _: &State, _: RunState) -> Result<Box<dyn TerminalWrite>> {
        Ok(Box::new(Effects))
    }
}
impl TerminalWrite for Effects {
    fn apply(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
        tx.execute("INSERT INTO terminal_effects VALUES(1)", [])?;
        Ok(())
    }
}
fn budgets() -> Budgets {
    Budgets {
        dispatch_window_ms: 1000,
        dispatches: 100,
        cost_micros: 100,
        cost_window: None,
    }
}

struct Fixture {
    store: Arc<Store>,
    log: Arc<MemoryLog>,
    registry: Arc<RunStore<Records>>,
    service: Arc<Service>,
    driver: Arc<Driver>,
    live: LiveRun,
    cut: Arc<Cut>,
}
impl Fixture {
    fn new() -> Self {
        let dir = crate::test_support::timestamp_scratch("run-driver", "staged");
        let store =
            Arc::new(Store::open(dir.join("store.db"), crate::Durability::default()).unwrap());
        let epoch = EpochLsn {
            log_epoch: 1,
            lsn: Lsn::default(),
        };
        let live = LiveRun {
            run_id: "run-driver".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            trigger_id: "trigger".into(),
            trigger_kind: "manual".into(),
            trigger: json!({}),
            attempt: 0,
            admitted_at: 10,
            admit_seq: 1,
            admit_lsn: epoch,
            deadline_ms: 1000,
            self_input: json!({}),
            params_input: json!({}),
            grant_guards: json!([]),
            template_incarnation: None,
            end_instance: false,
        };
        store.write(|tx| {
            sql::create_test_schema(tx, &Meta { store_id: store.store_id().into(), log_epoch: 1, log_hwm: epoch, commit_seq: 0, gc_floor: GcFloor { log_epoch: 1, first_retained: 0, predecessor: None, synced_lsn: Lsn::default(), live_starts: Default::default() }, migration_phase: "test".into() })?;
            tx.execute("INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES(1,'flow',1,?1,'return 1','{}')", [crate::ids::code_hash("return 1","{}").as_slice()])?;
            tx.execute_batch("CREATE TABLE terminal_effects(value INTEGER)")?;
            sql::insert_live(tx,&live, &sql::RunIdentity { run_id: live.run_id.clone(), flow_id: live.flow_id.clone(), flow_version: 1, code_hash: crate::ids::code_hash("return 1","{}"), snapshot_id: 1 })
        }).unwrap();
        let log = Arc::new(MemoryLog::default());
        let service = Arc::new(Service {
            now: AtomicI64::new(20),
            slept: AtomicI64::new(0),
            gate: Mutex::new(Gate::Open),
            log: log.clone(),
            sent: Mutex::new(Vec::new()),
            replies: Mutex::new(VecDeque::new()),
            acks: Mutex::new(Vec::new()),
            refusals: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            stopped: Mutex::new(None),
            file_log: Mutex::new(None),
            dispatch_revoked: AtomicBool::new(false),
            dispatch_error: Mutex::new(None),
            patience: Mutex::new(crate::run_store::CLOSE_PATIENCE),
            before_release: Mutex::new(None),
            after_release_miss: Mutex::new(None),
            held_dispatches: Mutex::new(None),
            poll: Mutex::new(worker::WORKER_POLL),
            force_expired_drain: AtomicBool::new(false),
        });
        let cut = Arc::new(Cut(Mutex::new(None)));
        let registry = Arc::new(RunStore::new_staged(store.clone(), Arc::new(NoHooks)));
        registry
            .insert(
                live.run_id.clone(),
                live.flow_id.clone(),
                0,
                Records::new(live.run_id.clone(), 10, log.clone()),
            )
            .unwrap();
        let driver = Driver::new_staged(
            store.clone(),
            registry.clone(),
            service.clone(),
            cut.clone(),
            budgets(),
        );
        Self {
            store,
            log,
            registry,
            service,
            driver,
            live,
            cut,
        }
    }
    fn claim(&self, generation: u64) -> Activation {
        match self.driver.claim(self.live.clone(), generation).unwrap() {
            Claim::Active(a) => *a,
            _ => panic!("gate did not pass"),
        }
    }
    fn send(&self, a: &Activation, position: u64, op: &str) {
        match a.issue(call(position, op)).unwrap() {
            Issued::Dispatch(d) => d.send().unwrap(),
            _ => panic!("not remote"),
        }
    }
    fn terminal(&self, state: RunState) -> Terminal {
        Terminal::new(self.live.clone(), state, 50, budgets(), Arc::new(Effects))
    }
}

#[test]
fn an_activation_leaves_the_end_of_its_run_to_a_call_that_hangs() {
    let f = Fixture::new();
    *f.service.patience.lock().unwrap() = Duration::ZERO;
    let a = f.claim(0);
    let Issued::Dispatch(hanging) = a.issue(call(0, "write")).unwrap() else {
        panic!("not remote")
    };
    // A success that can never be committed is refused at once, so that the
    // activation can still record why the run failed.
    assert_eq!(
        a.finish(f.terminal(RunState::Succeeded)),
        Err(CoreError::Invalid(
            "success requires every call released".into()
        ))
    );
    a.finish(f.terminal(RunState::Failed)).unwrap();
    let history = || {
        f.store
            .read(|c| sql::history(c, &f.live.run_id))
            .unwrap()
            .map(|h| h.state)
    };
    assert_eq!(history(), None, "the call has not returned");
    assert!(f.registry.get(&f.live.run_id).unwrap().close_in_progress());
    assert!(matches!(
        a.issue(call(1, "write")),
        Err(CoreError::OwnerLost { .. })
    ));

    hanging.send().unwrap();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while f.registry.get(&f.live.run_id).is_some() {
        assert!(std::time::Instant::now() < until, "the run never ended");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(history(), Some(RunState::Failed));
    let call = f
        .store
        .read(|c| sql::call(c, &f.live.run_id, 0))
        .unwrap()
        .unwrap();
    assert_eq!(call.outcome, sql::CallOutcome::Fulfilled);
    assert_eq!(f.service.sent.lock().unwrap().len(), 1);
}

#[test]
fn an_error_during_a_send_never_becomes_the_recorded_reason() {
    for (error, recorded) in [
        (CoreError::Store("database is locked".into()), None),
        (
            CoreError::Corrupt("unreadable reply".into()),
            Some("reply_unreadable"),
        ),
    ] {
        let f = Fixture::new();
        let a = f.claim(0);
        let Issued::Dispatch(dispatch) = a.issue(call(0, "write")).unwrap() else {
            panic!("not remote")
        };
        *f.service.dispatch_error.lock().unwrap() = Some(error.clone());
        assert_eq!(
            dispatch.send(),
            if recorded.is_none() {
                Err(error)
            } else {
                Ok(())
            }
        );
        let call = a.state().unwrap().calls[&0].clone();
        assert_eq!(call.unknown.as_deref(), recorded);
        assert!(call.arrival.is_none());
    }
}

#[test]
fn closing_counts_dispatch_before_its_append_to_sync_gap() {
    use std::sync::mpsc;
    struct Pause {
        arrived: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    impl Hooks for Pause {
        fn at(&self, _: &str, boundary: &Boundary) -> Step {
            lock_order::assert_lock_free();
            if boundary == &(Boundary::DriverAppended { position: 0 }) {
                self.arrived.send(()).unwrap();
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            Step::Continue
        }
    }
    let f = Fixture::new();
    let (arrived_tx, arrived_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let driver = Driver::new_staged(
        f.store.clone(),
        f.registry.clone(),
        f.service.clone(),
        Arc::new(Pause {
            arrived: arrived_tx,
            resume: Mutex::new(resume_rx),
        }),
        budgets(),
    );
    let Claim::Active(a) = driver.claim(f.live.clone(), 0).unwrap() else {
        panic!("gate closed")
    };
    let issuing = std::thread::spawn(move || a.issue(call(0, "write")));
    arrived_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (stopped_tx, stopped_rx) = mpsc::channel();
    *f.service.stopped.lock().unwrap() = Some(stopped_tx);
    let (done_tx, done_rx) = mpsc::channel();
    let terminal = f.terminal(RunState::Cancelled);
    let closer = std::thread::spawn(move || {
        done_tx.send(driver.cancel(terminal)).unwrap();
    });
    stopped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
    resume_tx.send(()).unwrap();
    let Issued::Dispatch(dispatch) = issuing.join().unwrap().unwrap() else {
        panic!("not dispatch")
    };
    dispatch.send().unwrap();
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    closer.join().unwrap();
    let detail = f
        .store
        .read(|c| sql::call(c, &f.live.run_id, 0))
        .unwrap()
        .unwrap();
    assert_eq!(detail.outcome, sql::CallOutcome::Fulfilled);
}

#[test]
fn long_running_deferral_keeps_its_witness_until_suspension() {
    use basal_proto::{ActivationResult, ParentMessage, WorkerMessage};
    let f = Fixture::new();
    let a = f.claim(0);
    assert!(matches!(
        a.issue(HostCall {
            position: 0,
            kind: CallKind::Primitive(Primitive::Now),
            args: JsonText::null(),
        })
        .unwrap(),
        Issued::Reply(_)
    ));
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Deferred(Deferred {
            position: 1,
            retry_not_before: 30,
            cause: "reply_timeout".into(),
            audit_at: 20,
            proven_unsent: false,
            refund_dispatch: false,
            attempt: None,
        }));
    f.send(&a, 1, "query");
    *f.service.held_dispatches.lock().unwrap() = Some(Vec::new());
    let mut worker = Worker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![1] },
        WorkerMessage::Finished {
            activation_id: a.generation,
            result: ActivationResult::Suspended { awaited: vec![1] },
        },
    ]);
    let service = f.service.clone();
    worker.after_long_running = Some(Box::new(move || {
        // The parent times out reading Finished after promising suspension.
        // Advancing the clock makes the deferred retry due during that gap.
        service.now.store(30, Ordering::Release);
    }));
    let service = f.service.clone();
    worker.before_suspended = Some(Box::new(move || {
        // An incorrectly started retry has not received any host reply. Drop
        // its queued job so a failing driver's terminal close cannot hang.
        drop(service.held_dispatches.lock().unwrap().take());
    }));
    let end = a
        .drive(
            &mut worker,
            request(),
            Arc::new(Effects),
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(end, crate::ActivationEnd::Requeued);
    assert!(worker.sent.iter().any(|m| matches!(
        m, ParentMessage::LongRunning { positions } if positions == &[1]
    )));
    assert_eq!(f.service.sent.lock().unwrap().len(), 1);
    assert_eq!(
        a.state().unwrap().calls[&1]
            .intent
            .as_ref()
            .unwrap()
            .attempts,
        1
    );

    let next = f.claim(a.generation);
    let dispatches = next.recover_dispatches().unwrap();
    assert_eq!(dispatches.len(), 1);
    for dispatch in dispatches {
        dispatch.send().unwrap();
    }
    assert!(next.recover_dispatches().unwrap().is_empty());
    let sent = f.service.sent.lock().unwrap();
    assert_eq!(
        sent.iter()
            .map(|i| (i.call.position, i.attempts))
            .collect::<Vec<_>>(),
        vec![(1, 1), (1, 2)]
    );
    assert_eq!(next.release(&[1]).unwrap().unwrap().value.as_str(), "42");
}

/// A call whose reply timed out waits for a resend. When the run's deadline
/// closes the run first, no resend and no reply can ever come, so the
/// obligation must not be left `open` with nothing able to settle it.
#[test]
fn timed_out_query_and_keyed_write_settle_when_the_deadline_closes_their_run() {
    let f = Fixture::new();
    let a = f.claim(0);
    let timed_out = || {
        Reply::Deferred(Deferred {
            position: 0,
            retry_not_before: 30,
            cause: "reply_timeout".into(),
            audit_at: 20,
            proven_unsent: false,
            refund_dispatch: false,
            attempt: None,
        })
    };
    f.service
        .replies
        .lock()
        .unwrap()
        .extend([timed_out(), timed_out()]);
    f.send(&a, 0, "query");
    f.send(&a, 1, "keyed");
    let mut terminal = f.terminal(RunState::Failed);
    terminal.error_kind = Some("deadline".into());
    a.finish(terminal).unwrap();
    f.store
        .read(|conn| {
            for position in [0, 1] {
                let row = sql::obligation(conn, &f.live.run_id, position)?.unwrap();
                assert_eq!(
                    (row.state, row.receipt),
                    (sql::ObligationState::Settled, Some(sql::Receipt::Unknown)),
                    "position {position}"
                );
            }
            let reasons = conn
                .prepare("SELECT detail FROM audit WHERE action='obligation.settled_unobserved' ORDER BY position")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                reasons,
                [
                    json!({"class":"query","reason":"reply_timeout"}).to_string(),
                    json!({"class":"keyed_mutation","reason":"reply_timeout"}).to_string(),
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn park_wake_does_not_lose_arrival_racing_suspension() {
    let f = Fixture::new();
    let a = f.claim(0);
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Accepted("handle".into()));
    f.send(&a, 0, "query");
    assert!(a.park(&[0]).unwrap());
    let run = f.registry.get(&f.live.run_id).unwrap();
    let entrant = run.enter().unwrap_or_else(|_| panic!("closed"));
    entrant
        .finish(|records| {
            let mut arrived = arrival(0, "9");
            arrived.handle = Some("handle".into());
            arrived.durability.host_callback = true;
            records
                .append(a.generation, Body::Arrived(arrived))
                .map(|_| ())
        })
        .unwrap();
    drop(entrant);
    assert!(f.driver.wake(&f.live.run_id).unwrap());
    assert!(!f.driver.wake(&f.live.run_id).unwrap());
    let next = f.claim(a.generation);
    assert!(!next.park(&[0]).unwrap());
    assert_eq!(next.release(&[0]).unwrap().unwrap().value.as_str(), "9");
    assert_eq!(next.state().unwrap().activation_count, 2);
}

#[test]
fn a_kv_call_reads_only_what_it_needs() {
    let f = Fixture::new();
    let a = f.claim(0);
    f.store
        .write(|tx| {
            // A blob cannot be read as text, so a call that reads this value
            // without needing it fails.
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES
                 ('flow','other',zeroblob(100),105,1),('flow','mine','1',5,1),('flow','gone','22',6,1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let mut state = a.state().unwrap();
    state.overlay.insert("gone".into(), None);
    state.overlay.insert("new".into(), Some("333".into()));
    let prepare = |kind: Primitive, args: serde_json::Value, max_flow_bytes: usize| {
        let call = HostCall {
            position: 9,
            kind: CallKind::Primitive(kind),
            args: JsonText::new(args.to_string()).unwrap(),
        };
        let limits = crate::kv::KvLimits {
            max_flow_bytes,
            ..Default::default()
        };
        let view = PrepareView::of(&state, &Summary::of(&state), &call);
        match local::prepare(&f.store, &f.live, &view, &call, limits).unwrap() {
            Prepared::Local { value, .. } => value.as_str().to_owned(),
            Prepared::Refused { value, .. } => {
                assert!(value.as_str().contains("flow kv is too large"));
                "refused".into()
            }
            _ => panic!("not a kv answer"),
        }
    };
    let limit = crate::kv::KvLimits::default().max_flow_bytes;
    for (key, value) in [
        ("mine", "1"),
        ("new", "333"),
        ("gone", "null"),
        ("none", "null"),
    ] {
        assert_eq!(
            prepare(Primitive::KvGet, json!({ "key": key }), limit),
            value
        );
    }
    for (key, existed) in [
        ("mine", "true"),
        ("new", "true"),
        ("gone", "false"),
        ("none", "false"),
    ] {
        assert_eq!(
            prepare(Primitive::KvDelete, json!({ "key": key }), limit),
            existed
        );
    }
    // Keys and values together: `other` has 105 bytes and `new` has 6. The
    // value that is replaced and the one this run deleted don't count.
    for (key, value, total) in [
        ("mine", 7, 105 + 6 + 5),
        ("new", 7, 105 + 5 + 4),
        ("gone", 7, 105 + 6 + 5 + 5),
        ("other", 7, 6 + 5 + 6),
    ] {
        let args = json!({ "key": key, "value": value });
        assert_eq!(
            prepare(Primitive::KvSet, args.clone(), total),
            "true",
            "{key}"
        );
        assert_eq!(
            prepare(Primitive::KvSet, args, total - 1),
            "refused",
            "{key}"
        );
    }
}

#[test]
fn only_kv_calls_copy_pending_writes_and_a_read_copies_one() {
    let mut state = State::new(0);
    for (key, value) in [("big", Some("1".repeat(4096))), ("gone", None)] {
        state.overlay.insert(key.into(), value);
    }
    let copied = |kind: CallKind, args: serde_json::Value| {
        let call = HostCall {
            position: 0,
            kind,
            args: JsonText::new(args.to_string()).unwrap(),
        };
        PrepareView::of(&state, &Summary::of(&state), &call).overlay
    };
    let one = |key: &str| BTreeMap::from([(key.to_owned(), state.overlay[key].clone())]);
    for kind in [Primitive::KvGet, Primitive::KvDelete] {
        for key in ["big", "gone"] {
            let copy = copied(CallKind::Primitive(kind), json!({ "key": key }));
            assert_eq!(copy, one(key));
        }
        for args in [json!({"key":"other"}), json!({}), json!(null)] {
            assert!(copied(CallKind::Primitive(kind), args).is_empty());
        }
    }
    // The size limit counts all of them.
    let set = json!({"key":"other","value":1});
    assert_eq!(
        copied(CallKind::Primitive(Primitive::KvSet), set),
        state.overlay
    );
    for kind in [
        CallKind::Primitive(Primitive::Now),
        CallKind::Primitive(Primitive::SinkDigest),
        call(0, "query").kind,
    ] {
        assert!(copied(kind, json!({"key":"big"})).is_empty());
    }
}

#[test]
fn terminal_effect_failure_rolls_back_summary_overlay_counts_and_tombstones() {
    struct Fail;
    impl TerminalEffects for Fail {
        fn capture(&self, _: &LiveRun, _: &State, _: RunState) -> Result<Box<dyn TerminalWrite>> {
            Ok(Box::new(Fail))
        }
    }
    impl TerminalWrite for Fail {
        fn apply(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
            tx.execute("INSERT INTO terminal_effects VALUES(99)", [])?;
            Err(CoreError::Invalid("injected terminal failure".into()))
        }
    }
    let f = Fixture::new();
    let a = f.claim(0);
    a.issue(call(0, "local")).unwrap();
    f.send(&a, 1, "write");
    let mut terminal = f.terminal(RunState::Cancelled);
    terminal.effects = Arc::new(Fail);
    assert!(a.finish(terminal).is_err());
    f.store
        .read(|conn| {
            assert!(sql::live(conn, &f.live.run_id)?.is_some());
            assert!(sql::history(conn, &f.live.run_id)?.is_none());
            for table in [
                "kv",
                "run_calls",
                "tombstones",
                "obligations",
                "terminal_effects",
                "rate_windows",
            ] {
                let count: i64 =
                    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                assert_eq!(count, 0, "{table}");
            }
            Ok(())
        })
        .unwrap();
    a.finish(f.terminal(RunState::Cancelled)).unwrap();
    assert_eq!(
        f.store
            .read(
                |c| Ok(c.query_row("SELECT dispatches FROM rate_windows", [], |r| r
                    .get::<_, i64>(0))?)
            )
            .unwrap(),
        1
    );
}

#[test]
fn real_runlog_driver_commits_history_watermark_and_terminal_receipts() {
    use crate::run_log::{Config, Identity, RunLog, SqliteRegistry};
    let f = Fixture::new();
    let directory = crate::test_support::timestamp_scratch("run-driver", "real-log");
    let log = Arc::new(
        RunLog::create(
            Config {
                directory,
                identity: Identity {
                    store_id: [7; 16],
                    log_epoch: 1,
                },
                lease_epoch: f.store.lease_epoch(),
                target_size: Config::TARGET_SIZE,
                hooks: Arc::new(NoHooks),
            },
            Arc::new(SqliteRegistry::new(f.store.clone(), 1)),
        )
        .unwrap(),
    );
    *f.service.file_log.lock().unwrap() = Some(log.clone());
    let registry = Arc::new(RunStore::new_bound(
        f.store.clone(),
        Arc::new(NoHooks),
        Arc::new(log.watermark()),
    ));
    let driver = Driver::new_staged(
        f.store.clone(),
        registry,
        f.service.clone(),
        Arc::new(NoHooks),
        budgets(),
    );
    driver
        .register(
            &f.live,
            Records::new(f.live.run_id.clone(), 10, log.clone()),
        )
        .unwrap();
    let Claim::Active(a) = driver.claim(f.live.clone(), 0).unwrap() else {
        panic!("gate closed")
    };
    f.send(&a, 0, "keyed");
    a.release(&[0]).unwrap().unwrap();
    let mut terminal = f.terminal(RunState::Succeeded);
    terminal.result = Some(json!({"answer":42}));
    a.finish(terminal).unwrap();
    f.store
        .read(|conn| {
            let history = sql::history(conn, &f.live.run_id)?.unwrap();
            assert_eq!(history.result, Some(json!({"answer":42})));
            assert_eq!(history.commit_seq, 1);
            assert!(sql::call(conn, &f.live.run_id, 0)?.is_none());
            assert_eq!(
                sql::obligation(conn, &f.live.run_id, 0)?.unwrap().state,
                sql::ObligationState::Settled
            );
            assert!(sql::meta(conn)?.log_hwm.lsn > Lsn::default());
            Ok(())
        })
        .unwrap();
}

#[test]
fn gate_deferral_writes_no_claim_and_durable_deadline_is_fixed() {
    let f = Fixture::new();
    *f.service.gate.lock().unwrap() = Gate::Deferred;
    assert!(matches!(
        f.driver.claim(f.live.clone(), 0).unwrap(),
        Claim::Deferred
    ));
    assert!(f.log.records.lock().unwrap().is_empty());
    *f.service.gate.lock().unwrap() = Gate::Open;
    let first = f.claim(0);
    first.requeue(true).unwrap();
    f.service.now.store(100, Ordering::Release);
    let second = f.claim(first.generation);
    assert_eq!(second.state().unwrap().claim.unwrap().deadline_at, 1020);
    assert_eq!(second.state().unwrap().broken, 1);
    assert!(matches!(
        first.script_started(),
        Err(CoreError::OwnerLost { .. })
    ));
}

#[test]
fn a_call_authorized_before_the_computer_slept_is_still_sent() {
    let f = Fixture::new();
    let sleep = |ms: i64| {
        f.service.now.fetch_add(ms, Ordering::AcqRel);
        f.service.slept.fetch_add(ms, Ordering::AcqRel);
    };
    // Sleep before the claim is not the run's.
    sleep(3_600_000);
    let a = f.claim(0);
    let Issued::Dispatch(before) = a.issue(call(0, "query")).unwrap() else {
        panic!("not remote")
    };
    sleep(7_200_000);
    assert!(!a.deadline_passed().unwrap());
    before.send().unwrap();
    assert_eq!(f.service.sent.lock().unwrap().len(), 1);

    // The time awake still counts, for a call that is authorized already too.
    let Issued::Dispatch(late) = a.issue(call(1, "query")).unwrap() else {
        panic!("not remote")
    };
    f.service
        .now
        .fetch_add(f.live.deadline_ms, Ordering::AcqRel);
    assert!(a.deadline_passed().unwrap());
    late.send().unwrap();
    assert_eq!(f.service.sent.lock().unwrap().len(), 1);
}

#[test]
fn local_overlay_sync_order_and_non_success_terminal_detail() {
    for terminal_state in [
        RunState::Failed,
        RunState::EngineMismatch,
        RunState::Cancelled,
    ] {
        let f = Fixture::new();
        let a = f.claim(0);
        a.issue(call(0, "local")).unwrap();
        a.issue(HostCall {
            position: 1,
            kind: CallKind::Primitive(Primitive::KvGet),
            args: JsonText::new(r#"{"key":"counter"}"#).unwrap(),
        })
        .unwrap();
        let issued = HostCall {
            position: 2,
            kind: CallKind::Primitive(Primitive::Now),
            args: JsonText::null(),
        };
        let Issued::Reply(sync) = a.issue(issued).unwrap() else {
            panic!("no sync reply")
        };
        assert_eq!(sync.delivery_order, 0);
        assert_eq!(a.release(&[1]).unwrap().unwrap().value.as_str(), "7");
        assert_eq!(a.release(&[0]).unwrap().unwrap().delivery_order, 2);
        a.issue(call(3, "refuse")).unwrap();
        f.send(&a, 4, "write");
        a.requeue(true).unwrap();
        a.finish(f.terminal(terminal_state)).unwrap();
        assert!(f.registry.get(&f.live.run_id).is_none());
        f.store
            .read(|conn| {
                let h = sql::history(conn, &f.live.run_id)?.unwrap();
                assert_eq!(h.broken, 1);
                assert_eq!(h.activation_count, 1);
                assert_eq!(h.writes_sent, 1);
                assert_eq!(h.state, terminal_state);
                assert!(sql::live(conn, &f.live.run_id)?.is_none());
                for p in 0..5 {
                    assert!(sql::call(conn, &f.live.run_id, p)?.is_some());
                }
                let kv: String = conn.query_row(
                    "SELECT value FROM kv WHERE flow_id='flow' AND key='counter'",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(kv, "7");
                let tombstones: i64 =
                    conn.query_row("SELECT COUNT(*) FROM tombstones", [], |r| r.get(0))?;
                assert_eq!(tombstones, 1, "the trigger's record names this run");
                assert_eq!(
                    sql::obligation(conn, &f.live.run_id, 4)?.unwrap().state,
                    sql::ObligationState::Settled
                );
                Ok(())
            })
            .unwrap();
        assert!(f.service.closed.load(Ordering::Acquire));
        assert_eq!(*f.service.refusals.lock().unwrap(), vec![3]);
    }
}

#[test]
fn recovery_snapshot_cannot_resend_a_completed_or_accepted_call() {
    for reply in [
        Reply::Completed(arrival(0, "42")),
        Reply::Accepted("h".into()),
    ] {
        let f = Fixture::new();
        let a = f.claim(0);
        a.defer_preparation(call(0, "query"), StoredClass::Query, "not sent".into(), 0)
            .unwrap();
        let mut prepared = a.recover_dispatches().unwrap();
        assert_eq!(prepared.len(), 1);
        let dispatch = prepared.pop().unwrap();
        f.service.replies.lock().unwrap().push_back(reply);

        // Recovery has copied the unresolved Intent. Finish the first send and
        // drop its entrant before recovery checks whether the position is idle.
        let retries = a
            .recover_dispatches_after_snapshot(false, || {
                std::thread::spawn(move || dispatch.send().unwrap())
                    .join()
                    .unwrap();
            })
            .unwrap();
        for dispatch in retries {
            dispatch.send().unwrap();
        }

        assert_eq!(f.service.sent.lock().unwrap().len(), 1);
        let state = a.state().unwrap();
        assert_eq!(state.calls[&0].intent.as_ref().unwrap().attempts, 1);
        assert!(state.calls[&0].prior_intents.is_empty());
        assert!(state.calls[&0].arrival.is_some() || state.calls[&0].accepted.is_some());
    }
}

#[test]
fn pending_preparation_recovery_has_one_authorization_owner() {
    let f = Fixture::new();
    let a = f.claim(0);
    a.defer_preparation(call(0, "query"), StoredClass::Query, "not sent".into(), 0)
        .unwrap();

    // Both recovery paths observe the pending preparation. The second path
    // publishes its Intent and completes before the first path can authorize.
    let retries = a
        .recover_dispatches_after_snapshot(false, || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let dispatches = a.recover_dispatches().unwrap();
                        assert_eq!(dispatches.len(), 1);
                        for dispatch in dispatches {
                            dispatch.send().unwrap();
                        }
                    })
                    .join()
                    .unwrap();
            });
        })
        .unwrap();
    for dispatch in retries {
        dispatch.send().unwrap();
    }

    assert_eq!(f.service.sent.lock().unwrap().len(), 1);
    let state = a.state().unwrap();
    assert_eq!(state.calls[&0].intent.as_ref().unwrap().attempts, 1);
    assert!(state.calls[&0].prior_intents.is_empty());
    assert!(state.calls[&0].arrival.is_some());
}

#[test]
fn retry_consumes_unsent_proof_before_another_possible_send() {
    let f = Fixture::new();
    let a = f.claim(0);
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Deferred(Deferred {
            position: 0,
            retry_not_before: 0,
            cause: "not sent".into(),
            audit_at: 20,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        }));
    f.send(&a, 0, "write");
    let mut retries = a.recover_dispatches().unwrap();
    assert_eq!(retries.len(), 1);
    let retry = retries.pop().unwrap();
    // The retry's durable Intent is possibly sent even if its thread dies.
    drop(retry);
    assert!(a.recover_dispatches().unwrap().is_empty());
    assert!(a.state().unwrap().calls[&0].unknown.is_some());
    assert_eq!(f.service.sent.lock().unwrap().len(), 1);
}

#[test]
fn each_driver_boundary_preserves_every_causal_recovery_clause() {
    for boundary in Boundary::RUN_DRIVER {
        crash_case(boundary);
    }
}

pub(crate) fn crash_case(boundary: Boundary) {
    // Boundary::ALL uses position zero, but this scenario has earlier durable
    // calls. Cut the new authorization at a non-zero position so the hook must
    // carry the actual call's position rather than a constant representative.
    let boundary = match boundary {
        Boundary::DriverActivated { .. } => Boundary::DriverActivated { generation: 2 },
        Boundary::DriverAppended { .. } => Boundary::DriverAppended { position: 5 },
        Boundary::DriverSynced { .. } => Boundary::DriverSynced { position: 5 },
        Boundary::DriverDispatched { .. } => Boundary::DriverDispatched { position: 5 },
        other => other,
    };
    let f = Fixture::new();
    let a = f.claim(0);
    a.requeue(true).unwrap();
    f.send(&a, 0, "write");
    f.send(&a, 1, "keyed");
    let mut model = arrival(2, "11");
    model.usage = Some(crate::run_records::Usage {
        input_tokens: 4,
        output_tokens: 2,
    });
    model.cost_micros = Some(1);
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Completed(model));
    f.send(&a, 2, "model");
    let deadline = a.state().unwrap().claim.unwrap().deadline_at;
    let key = a.state().unwrap().calls[&1]
        .intent
        .as_ref()
        .unwrap()
        .idempotency_key
        .clone();
    // A durable unkeyed Intent with no outcome must not be resent. A keyed
    // one may retry, but must retain its frozen request and original key.
    drop(a.issue(call(3, "write")).unwrap());
    drop(a.issue(call(4, "keyed")).unwrap());
    let retry_key = a.state().unwrap().calls[&4]
        .intent
        .as_ref()
        .unwrap()
        .idempotency_key
        .clone();
    *f.cut.0.lock().unwrap() = Some(boundary.clone());
    let result = if boundary == (Boundary::DriverActivated { generation: 2 }) {
        let next = f.claim(a.generation);
        let sends = f.service.sent.lock().unwrap().len();
        let result = next
            .drive(
                &mut Worker::new(Vec::new()),
                request(),
                Arc::new(Effects),
                Duration::from_secs(5),
            )
            .map(|_| ());
        assert_eq!(
            f.service.sent.lock().unwrap().len(),
            sends,
            "no recovered dispatch before activation cut"
        );
        result
    } else if boundary == (Boundary::DriverReleased { position: 0 }) {
        a.release(&[0]).map(|_| ())
    } else if boundary == Boundary::DriverBeforeClose {
        a.finish(f.terminal(RunState::Cancelled))
    } else {
        match a.issue(call(5, "keyed")) {
            Ok(Issued::Dispatch(d)) => d.send(),
            Err(e) => Err(e),
            _ => panic!("not dispatch"),
        }
    };
    assert!(matches!(result, Err(CoreError::Cut)), "{boundary:?}");
    let recovered = f.log.recover(&f.live.run_id);
    let state = recovered.state();
    assert_eq!(
        state.claim.as_ref().unwrap().deadline_at,
        deadline,
        "{boundary:?}"
    );
    assert_eq!(state.broken, 1, "{boundary:?}");
    // The outcome was synced before acknowledgement, even if its later
    // Released record and worker delivery order were not synced.
    for p in [0, 1] {
        assert_eq!(
            state.calls[&p].arrival.as_ref().unwrap().value.as_str(),
            "42",
            "{boundary:?}"
        );
    }
    assert_eq!(
        state.calls[&1].intent.as_ref().unwrap().idempotency_key,
        key,
        "{boundary:?}"
    );
    let synced_sends = state.calls.values().filter(|c| c.intent.is_some()).count();
    assert_eq!(
        state.calls[&2].arrival.as_ref().unwrap().value.as_str(),
        "11"
    );
    assert_eq!(
        state.calls[&2]
            .arrival
            .as_ref()
            .unwrap()
            .usage
            .as_ref()
            .unwrap()
            .input_tokens,
        4
    );
    let accounted = accounting::rows(state, &budgets()).unwrap();
    assert_eq!(
        accounted
            .iter()
            .filter(|r| r.window.0.starts_with("cost:"))
            .map(|r| r.amount)
            .sum::<u64>(),
        1,
        "{boundary:?}: dollar budget"
    );
    assert!(
        synced_sends >= f.service.sent.lock().unwrap().len(),
        "{boundary:?}: budget undercount"
    );
    // Resume in a new registry. A possibly sent unkeyed write is Unknown,
    // never automatically dispatched a second time.
    let resumed_fixture = Fixture::new();
    let store = resumed_fixture.store.clone();
    let registry = Arc::new(RunStore::new_staged(store.clone(), Arc::new(NoHooks)));
    let generation = state.generation;
    registry
        .insert(
            f.live.run_id.clone(),
            f.live.flow_id.clone(),
            generation,
            recovered,
        )
        .unwrap();
    let driver = Driver::new_staged(
        store,
        registry,
        f.service.clone(),
        Arc::new(NoHooks),
        budgets(),
    );
    let Claim::Active(resume) = driver.claim(f.live.clone(), generation).unwrap() else {
        panic!("not resumed")
    };
    for dispatch in resume.recover_dispatches().unwrap() {
        dispatch.send().unwrap();
    }
    let resumed = resume.state().unwrap();
    assert!(resumed.calls[&3].unknown.is_some());
    assert_eq!(
        resumed.calls[&4].intent.as_ref().unwrap().idempotency_key,
        retry_key
    );
    assert_eq!(
        resumed.calls[&4]
            .intent
            .as_ref()
            .unwrap()
            .frozen_request
            .as_str(),
        "{\"frozen\":true}"
    );
    let rows = accounting::rows(&resumed, &budgets()).unwrap();
    assert!(
        rows.iter()
            .filter(|r| r.window.0.starts_with("dispatch:"))
            .map(|r| r.amount)
            .sum::<u64>()
            >= f.service.sent.lock().unwrap().len() as u64
    );
    assert_eq!(resume.state().unwrap().claim.unwrap().deadline_at, deadline);
    assert_eq!(
        f.service
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|i| i.call.position == 0)
            .count(),
        1
    );
}

#[test]
fn history_lost_is_never_registered_or_claimed_for_activation() {
    let f = Fixture::new();
    f.store
        .write(|tx| {
            tx.execute("UPDATE live_runs SET history_lost=1", [])?;
            Ok(())
        })
        .unwrap();
    let before = f.log.records.lock().unwrap().len();
    assert!(
        f.driver
            .register(
                &f.live,
                Records::new(f.live.run_id.clone(), f.live.admitted_at, f.log.clone())
            )
            .is_err()
    );
    assert!(f.driver.claim(f.live.clone(), 0).is_err());
    assert_eq!(f.log.records.lock().unwrap().len(), before);
    assert!(f.service.sent.lock().unwrap().is_empty());
}

#[test]
fn not_applied_authorizes_only_one_unkeyed_retry_and_retains_its_key() {
    let f = Fixture::new();
    let a = f.claim(0);
    let Issued::Dispatch(dispatch) = a.issue(call(0, "write")).unwrap() else {
        panic!("dispatch")
    };
    drop(dispatch);
    assert!(a.recover_dispatches().unwrap().is_empty());
    let intent = a.state().unwrap().calls[&0].intent.clone().unwrap();
    a.run
        .enter()
        .unwrap()
        .finish(|r| {
            r.append(
                a.generation,
                Body::Resolution(crate::run_records::Resolution {
                    position: 0,
                    attempts: intent.attempts,
                    idempotency_key: intent.idempotency_key.clone(),
                    choice: "not_applied".into(),
                    observed_outcome: None,
                    usage: None,
                    elicitation_id: "operator-answer".into(),
                }),
            )?;
            Ok(())
        })
        .unwrap();
    let mut retries = a.recover_dispatches().unwrap();
    assert_eq!(retries.len(), 1);
    let retry = retries.pop().unwrap();
    assert_eq!(retry.intent.idempotency_key, intent.idempotency_key);
    assert_eq!(retry.intent.attempts, 2);
    drop(retry);
    assert!(a.recover_dispatches().unwrap().is_empty());
    assert!(a.state().unwrap().calls[&0].unknown.is_some());
    assert!(f.service.sent.lock().unwrap().is_empty());
}

#[test]
fn successful_remote_receipt_keeps_hash_metadata_without_call_payloads() {
    let f = Fixture::new();
    let a = f.claim(0);
    let private = serde_json::to_string(&"PRIVATE-RECEIPT-VALUE".repeat(4096)).unwrap();
    f.service
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Completed(arrival(0, &private)));
    f.send(&a, 0, "query");
    a.release(&[0]).unwrap().unwrap();
    a.finish(f.terminal(RunState::Succeeded)).unwrap();
    f.store.read(|c| {
        let (receipts,calls):(String,i64)=c.query_row("SELECT receipts,(SELECT COUNT(*) FROM run_calls WHERE run_id=run_history.run_id) FROM run_history WHERE run_id=?1",[&f.live.run_id],|r|Ok((r.get(0)?,r.get(1)?)))?;
        assert_eq!(calls,0);
        assert!(!receipts.contains("PRIVATE-RECEIPT-VALUE"));
        assert!(!receipts.contains("frozen"));
        let value:serde_json::Value=serde_json::from_str(&receipts).unwrap();
        let keys:std::collections::BTreeSet<_>=value["0"].as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys,std::collections::BTreeSet::from(["handle","audit_at","settled_at","value_hash"]));
        assert!(receipts.len()<512,"receipt grew with the result: {}",receipts.len());
        assert!(crate::run_store_sql::obligation(c,&f.live.run_id,0)?.unwrap().detail.is_null());
        Ok(())
    }).unwrap();
}
