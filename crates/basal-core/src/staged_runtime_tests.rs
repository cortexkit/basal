use super::*;
use crate::{Clock, Durability, NoHooks, Store, test_support::ScriptedWorker};
use basal_host::{
    CompletionSink, Host,
    catalog::{MockCatalog, OpDecl, OpKind},
};
use basal_proto::{ActivationResult, ParentMessage, WorkerMessage};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[path = "staged_transport_tests.rs"]
mod transport;

#[path = "staged_reclamation_tests.rs"]
mod reclamation;

#[path = "staged_preparation_tests.rs"]
mod preparation;

#[path = "staged_readiness_tests.rs"]
mod readiness;

#[path = "staged_undo_denial_tests.rs"]
mod undo_denial;

#[path = "schedule_undo_restart_tests.rs"]
mod schedule_undo_restart;

#[path = "staged_verification_tests.rs"]
pub(crate) mod verification_matrix;

#[derive(Default)]
struct TestHost {
    sent: Mutex<Vec<CallRequest>>,
    replies: Mutex<std::collections::VecDeque<HostOutcome>>,
    transports: Mutex<std::collections::VecDeque<std::result::Result<Dispatched, TransportError>>>,
    committed: Mutex<Vec<CallRequest>>,
    refused: Mutex<Vec<CallRequest>>,
    revokes: std::sync::atomic::AtomicUsize,
    accept: AtomicBool,
    class_override: Mutex<Option<CallClass>>,
    /// Whether nothing says any more what an operation does.
    class_unknown: AtomicBool,
    readiness: Mutex<Option<basal_host::flow_refusal::FlowRefusal>>,
    before_send: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl Host for TestHost {
    fn provider_ready(
        &self,
        _: &str,
        _: &CallKind,
    ) -> std::result::Result<(), basal_host::flow_refusal::FlowRefusal> {
        match self.readiness.lock().unwrap().clone() {
            Some(refusal) => Err(refusal),
            None => Ok(()),
        }
    }
    fn install_status(
        &self,
        _: &str,
        _: u32,
    ) -> std::result::Result<InstallStatus, TransportError> {
        Err(TransportError::Unavailable {
            sent: basal_host::Sent::Never,
            detail: "core restarting".into(),
        })
    }
    fn classify(&self, kind: &CallKind) -> CallClass {
        if let Some(class) = *self.class_override.lock().unwrap() {
            return class;
        }
        match kind {
            CallKind::Op { op, .. } if op == "write" => CallClass::Mutation {
                honours_idempotency_keys: false,
            },
            CallKind::Op { op, .. } if op == "keyed" => CallClass::Mutation {
                honours_idempotency_keys: true,
            },
            _ => CallClass::Query,
        }
    }
    fn known_class(&self, kind: &CallKind) -> Option<CallClass> {
        (!self.class_unknown.load(Ordering::SeqCst)).then(|| self.classify(kind))
    }
    fn dispatch(&self, request: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        let before_send = self.before_send.lock().unwrap().take();
        if let Some(before_send) = before_send {
            before_send();
        }
        self.sent.lock().unwrap().push(request.clone());
        if let Some(reply) = self.transports.lock().unwrap().pop_front() {
            return reply;
        }
        if self.accept.load(Ordering::SeqCst) {
            return Ok(Dispatched::Accepted {
                handle: format!("handle:{}", request.run_id),
            });
        }
        if let Some(outcome) = self.replies.lock().unwrap().pop_front() {
            return Ok(Dispatched::Completed(outcome));
        }
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new(
                if matches!(&request.kind,CallKind::Op { op,.. } if op=="classify") {
                    "{\"cost_usd\":0.9}"
                } else {
                    "7"
                },
            )
            .unwrap(),
        )))
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
    fn dispatch_committed(&self, request: &CallRequest) {
        self.committed.lock().unwrap().push(request.clone());
    }
    fn refusal_committed(&self, request: &CallRequest, _: &basal_host::flow_refusal::FlowRefusal) {
        self.refused.lock().unwrap().push(request.clone());
    }
    fn secret_revoke(
        &self,
        _: Value,
    ) -> std::result::Result<Value, basal_host::transport::WireError> {
        self.revokes.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"status":"revoked","grants":0}))
    }
    fn now_ms(&self) -> f64 {
        100.0
    }
    fn random(&self) -> f64 {
        0.5
    }
}

struct Fixture {
    rt: Runtime,
    root: PathBuf,
    host: Arc<TestHost>,
    catalog: Arc<MockCatalog>,
    clock: Clock,
}
impl Fixture {
    fn new(retain: bool) -> Self {
        Self::with_hooks(retain, Arc::new(NoHooks))
    }
    fn with_hooks(retain: bool, hooks: Arc<dyn crate::Hooks>) -> Self {
        let root = crate::test_support::timestamp_scratch("staged-runtime", "reader");
        let store = Arc::new(Store::open(root.join("store.db"), Durability::default()).unwrap());
        let host = Arc::new(TestHost::default());
        let catalog = Arc::new(MockCatalog::standard());
        for op in ["query", "classify", "write", "keyed"] {
            catalog.set_op(
                "test",
                op,
                OpDecl {
                    kind: Some(if matches!(op, "write" | "keyed") {
                        OpKind::Mutate
                    } else {
                        OpKind::Query
                    }),
                    cause_echo: true,
                    shell_capable: false,
                },
            );
        }
        catalog.set_flow_capable("test", true);
        catalog.add_agent("agent_reader");
        catalog.set_tool_contract(
            "test",
            "classify",
            json!({"capabilities":[cortexkit_llm_tools::classify::TAG],"modes":["flow"]}),
        );
        let clock = Clock::manual(3_700_000);
        let rt = Runtime::new_staged_scratch(
            store,
            host.clone(),
            catalog.clone(),
            hooks,
            None,
            config(&clock),
            retain,
        )
        .unwrap();
        Self {
            rt,
            root,
            host,
            catalog,
            clock,
        }
    }
    fn install(&self, id: &str, version: u32, extra: Value) {
        let mut manifest = json!({"id":id,"version":version,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Exercise staged runtime readers","trigger":{"schedule":{"interval":"1h"}},"ops":[{"module":"test","op":"query"}]});
        for (key, value) in extra.as_object().unwrap() {
            manifest[key] = value.clone();
        }
        crate::test_support::describe_test_upgrade(&self.rt, &mut manifest, false);
        let installed = self
            .rt
            .install(&crate::InstallRequest {
                script: "return 7;".into(),
                manifest: manifest.to_string(),
                author: "operator".into(),
                loop_override: false,
            })
            .unwrap();
        self.rt
            .approve(id, version, &installed.code_hash, "reader test")
            .unwrap();
    }
    fn restart(self) -> Self {
        let Self {
            rt,
            root,
            host,
            catalog,
            clock,
        } = self;
        let store = rt.shared.store.clone();
        drop(rt);
        let rt = Runtime::new(
            store,
            host.clone(),
            catalog.clone(),
            Arc::new(NoHooks),
            None,
            config(&clock),
        )
        .unwrap();
        Self {
            rt,
            root,
            host,
            catalog,
            clock,
        }
    }
    fn admit(&self, id: &str, trigger: &str) -> String {
        match self
            .rt
            .admit_trigger(id, trigger, JsonText::new("{\"kind\":\"manual\"}").unwrap())
            .unwrap()
        {
            Admission::Admitted { run_id } => run_id,
            other => panic!("{other:?}"),
        }
    }
}
fn config(clock: &Clock) -> Config {
    Config {
        clock: clock.clone(),
        install_gate: crate::InstallGate::Off,
        deferral_retry: Duration::from_millis(10),
        // Deadline tests advance the manual run clock. The real-time activation
        // watchdog must not turn ordinary worker progress into a speed test.
        activation_deadline: Duration::from_secs(24 * 60 * 60),
        ..Default::default()
    }
}
fn call(position: u64, primitive: Primitive, args: Value) -> WorkerMessage {
    WorkerMessage::HostCall(HostCall {
        position,
        kind: CallKind::Primitive(primitive),
        args: JsonText::new(args.to_string()).unwrap(),
    })
}
fn op(position: u64, name: &str, args: Value) -> WorkerMessage {
    WorkerMessage::HostCall(HostCall {
        position,
        kind: CallKind::Op {
            module: "test".into(),
            op: name.into(),
        },
        args: JsonText::new(args.to_string()).unwrap(),
    })
}
fn finished() -> WorkerMessage {
    WorkerMessage::Finished {
        activation_id: 0,
        result: ActivationResult::Completed {
            value: JsonText::new("7").unwrap(),
        },
    }
}
fn suspended(awaited: Vec<u64>) -> WorkerMessage {
    WorkerMessage::Finished {
        activation_id: 0,
        result: ActivationResult::Suspended { awaited },
    }
}

#[test]
fn restored_home_wait_defers_admission_activation_and_route_publication() {
    let f = Fixture::new(false);
    for flow in ["explicit", "sole-author", "unrelated", "local", "paused"] {
        f.install(flow, 1, json!({}));
    }
    let pending = f.admit("explicit", "pre-existing");
    // Keep the flow enabled and the run unclaimed so the wait is the only
    // obstacle to execution.
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_reader' WHERE flow_id IN ('explicit','paused');
             UPDATE flows SET owner='agent_other' WHERE flow_id='unrelated';
             UPDATE flows SET owner=NULL WHERE flow_id='sole-author';
             UPDATE installs SET author='agent_reader' WHERE flow_id IN ('sole-author','unrelated');
             INSERT INTO meta VALUES ('restore.home.wait:agent_reader','restored');",
            )?;
            Ok(())
        })
        .unwrap();
    f.rt.disable_flow(
        "paused",
        &crate::install::Actor::Operator("test".into()),
        "independent pause",
    )
    .unwrap();
    for flow in ["explicit", "sole-author"] {
        assert_eq!(
            f.rt.admit_trigger(flow, "during-wait", JsonText::null())
                .unwrap(),
            Admission::RestorePending,
            "{flow}"
        );
    }
    assert!(f.rt.startable().unwrap().is_empty());
    let mut worker = ScriptedWorker::new(vec![finished()]);
    let end = f.rt.activate(&pending, &mut worker).unwrap();
    assert!(
        matches!(end, ActivationEnd::Deferred { detail, .. } if detail.contains("location is not yet confirmed"))
    );
    assert!(worker.sent.is_empty());
    assert_eq!(f.rt.activation_count(&pending).unwrap(), 0);
    assert_eq!(f.rt.run(&pending).unwrap().deadline_at, None);

    f.rt.store()
        .read(|c| {
            let flows = crate::standing::scope_all(c, f.clock.now_ms())?
                .into_iter()
                .map(|candidate| candidate.flow)
                .collect::<Vec<_>>();
            assert_eq!(flows, ["local", "unrelated"]);
            // Historical lookup still describes the pinned install.
            assert!(
                crate::standing::scope_one(c, f.clock.now_ms(), "explicit", 1, None)?.is_some()
            );
            Ok(())
        })
        .unwrap();
    for flow in ["local", "unrelated"] {
        let id = f.admit(flow, "ordinary");
        let mut worker = ScriptedWorker::new(vec![finished()]);
        assert!(matches!(
            f.rt.activate(&id, &mut worker).unwrap(),
            ActivationEnd::Succeeded { .. }
        ));
    }

    f.rt.store()
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent_reader"))
        .unwrap();
    let f = f.restart();
    assert_eq!(
        f.rt.startable().unwrap(),
        vec![(pending.clone(), "explicit".into())]
    );
    assert!(matches!(
        f.rt.activate(&pending, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    for flow in ["explicit", "sole-author"] {
        f.admit(flow, "during-wait");
    }
    assert_eq!(
        f.rt.admit_trigger("paused", "after-clear", JsonText::null())
            .unwrap(),
        Admission::Disabled
    );
    assert!(!f.rt.flow("paused").unwrap().unwrap().enabled);
}

#[test]
fn staged_runtime_admits_executes_and_reads_without_execution_rows() {
    let f = Fixture::new(false);
    f.install("reader", 1, json!({}));
    let id = f.admit("reader", "first");
    assert_eq!(
        f.rt.startable().unwrap(),
        vec![(id.clone(), "reader".into())]
    );
    assert_eq!(f.rt.run_ages().unwrap().oldest_pending_ms, Some(0));
    let mut worker = ScriptedWorker::new(vec![
        call(0, Primitive::KvSet, json!({"key":"x","value":7})),
        call(1, Primitive::Now, Value::Null),
        op(2, "query", json!({})),
        WorkerMessage::Blocked {
            awaiting: vec![0, 2],
        },
        call(3, Primitive::KvGet, json!({"key":"x"})),
        WorkerMessage::Blocked { awaiting: vec![3] },
        finished(),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { value: "7".into() }
    );
    assert_eq!(
        f.rt.wait_for(&id, Duration::ZERO, RunState::is_terminal)
            .unwrap(),
        RunState::Succeeded
    );
    assert_eq!(f.rt.run(&id).unwrap().result.as_deref(), Some("7"));
    assert_eq!(f.rt.activation_count(&id).unwrap(), 1);
    assert!(
        f.rt.calls(&id).unwrap().is_empty(),
        "successful production-shaped runs retain no call payloads"
    );
    assert_eq!(f.rt.health().unwrap().runs.get("succeeded"), Some(&1));
    assert_eq!(
        f.rt.flow_health().unwrap()[0]
            .last_run
            .as_ref()
            .unwrap()
            .run_id,
        id
    );
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name='runs'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name='journal'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            assert_eq!(
                c.query_row(
                    "SELECT value FROM kv WHERE flow_id='reader' AND key='x'",
                    [],
                    |r| r.get::<_, String>(0)
                )?,
                "7"
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE 'rig_%'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
    assert!(
        worker.sent.iter().any(
            |m| matches!(m,ParentMessage::Deliver(o) if o.position==3 && o.value.as_str()=="7")
        )
    );
    assert!(f.root.join("run-log").is_dir());
}

#[test]
fn staged_deadline_service_prunes_history_on_its_retention_cadence() {
    let f = Fixture::new(false);
    f.install("retained", 1, json!({}));
    let closed = f.admit("retained", "first");
    let mut worker = ScriptedWorker::new(vec![op(0, "query", json!({})), finished()]);
    assert!(matches!(
        f.rt.activate(&closed, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.rt.prune_payloads(i64::MAX, 0).unwrap(), 0);
    let ended = f.clock.now_ms();
    f.clock.set(ended + 90 * 24 * 3_600_000 - 1);
    f.rt.enforce_deadlines().unwrap();
    assert!(f.rt.run(&closed).is_ok());
    let due = f.rt.shared.retention_next.lock().unwrap().unwrap();
    assert_eq!(due, f.clock.now_ms() + 3_600_000);
    f.clock.advance(1);
    f.rt.enforce_deadlines().unwrap();
    assert!(f.rt.run(&closed).is_ok(), "not due for maintenance yet");
    f.clock.set(due);
    f.rt.enforce_deadlines().unwrap();
    f.rt.store()
        .read(|c| {
            for table in [
                "run_history",
                "obligations",
                "run_identities",
                "run_snapshots",
            ] {
                assert_eq!(
                    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))?,
                    0,
                    "{table}"
                );
            }
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM tombstones WHERE kind='trigger'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_full_batch_of_old_runs_goes_on_where_it_stopped() {
    const BATCH: i64 = crate::retention::BATCH as i64;
    let f = Fixture::new(false);
    let ended = f.clock.now_ms();
    f.rt.store()
        .write(|tx| {
            tx.execute("INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES(9000,'old',1,zeroblob(32),'return 1','{}')", [])?;
            for n in 0..BATCH + 5 {
                tx.execute("INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,snapshot_id) VALUES('old-'||?1,'old',1,?1,'schedule','{}',0,1,?2,'failed',0,'{}',0,0,0,0,1,1,'script',0,0,1,9000)", rusqlite::params![n, ended + n])?;
            }
            Ok(())
        })
        .unwrap();
    let left = || -> i64 {
        f.rt.store()
            .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM run_history", [], |r| r.get(0))?))
            .unwrap()
    };
    let from = || f.rt.shared.prune_from.lock().unwrap().clone();
    let next = || f.rt.shared.retention_next.lock().unwrap().unwrap();
    f.clock.set(ended + BATCH + 5 + 90 * 24 * 3_600_000);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(left(), 5);
    assert_eq!(
        from(),
        Some((ended + BATCH - 1, format!("old-{}", BATCH - 1)))
    );
    assert_eq!(next(), f.clock.now_ms() + 1_000);
    f.clock.advance(1_000);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(left(), 0);
    assert_eq!(from(), None);
    assert_eq!(next(), f.clock.now_ms() + 3_600_000);
}

#[test]
fn cleanup_goes_on_after_the_clock_was_put_back() {
    let f = Fixture::new(false);
    let start = f.clock.now_ms();
    let next = || f.rt.shared.retention_next.lock().unwrap().unwrap();
    f.clock.set(start + 365 * 24 * 3_600_000);
    f.rt.enforce_deadlines().unwrap();
    f.clock.set(start);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(next(), start + 3_600_000);
    f.clock.advance(1_000);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(next(), start + 3_600_000, "it is not due every pass");
}

#[test]
fn a_trigger_never_runs_twice_before_or_after_its_run_is_pruned() {
    let mut f = Fixture::new(false);
    f.install("retained", 1, json!({}));
    let first = f.admit("retained", "once");
    let again = |rt: &Runtime| {
        rt.admit_trigger(
            "retained",
            "once",
            JsonText::new("{\"kind\":\"manual\"}").unwrap(),
        )
        .unwrap()
    };
    assert_eq!(
        again(&f.rt),
        Admission::Duplicate {
            run_id: first.clone()
        }
    );
    let mut worker = ScriptedWorker::new(vec![op(0, "query", json!({})), finished()]);
    f.rt.activate(&first, &mut worker).unwrap();
    let refused = Admission::Tombstoned {
        run_id: first.clone(),
    };
    let ended = f.clock.now_ms();
    const DAY: i64 = 24 * 3_600_000;
    // Right after the run ended, once its receipts are gone, and once the run
    // itself is gone.
    for (days, kept) in [(0, 1), (1, 1), (91, 0)] {
        f.clock.set(ended + days * DAY);
        *f.rt.shared.retention_next.lock().unwrap() = None;
        f.rt.enforce_deadlines().unwrap();
        for table in ["run_history", "trigger_inbox"] {
            let rows: i64 = f
                .rt
                .store()
                .read(|c| {
                    Ok(c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?)
                })
                .unwrap();
            assert_eq!(rows, kept, "{table} after {days} days");
        }
        assert_eq!(again(&f.rt), refused, "after {days} days");
        f = f.restart();
        assert_eq!(again(&f.rt), refused, "after {days} days and a restart");
    }
}

#[test]
fn unreadable_queued_jobs_do_not_stop_the_engine_or_the_jobs_behind_them() {
    let f = Fixture::new(false);
    f.rt.store()
        .write(|tx| {
            for (kind, body) in [
                ("refusal_committed", "{}"),
                ("secret.revoke_flow_grants", "{}"),
                (
                    "secret.revoke_flow_grants",
                    "{\"request\":{\"flow_install_id\":\"i\"},\"retirement\":false,\"version\":1}",
                ),
                ("secret.flow_install_status", "{}"),
            ] {
                tx.execute(
                    "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES(0,?1,'flow',?2,0)",
                    rusqlite::params![kind, body],
                )?;
            }
            Ok(())
        })
        .unwrap();
    f.rt.flush_refusals().unwrap();
    f.rt.drain_secret_revocations().unwrap();
    f.rt.poll_flow_install_keys().unwrap();
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 1);
    let waiting: Vec<(String, i64, i64)> =
        f.rt.store()
            .read(|c| {
                Ok(c.prepare(
                "SELECT kind,attempts,retry_at FROM outbox WHERE delivered_at IS NULL ORDER BY seq",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap();
    let retry_at = f.clock.now_ms() + 1_000;
    assert_eq!(
        waiting,
        [
            ("secret.revoke_flow_grants".to_owned(), 1, retry_at),
            ("secret.flow_install_status".to_owned(), 1, retry_at),
        ]
    );
}

#[test]
fn retained_projection_keeps_success_calls_and_one_row_per_activation() {
    let f = Fixture::new(true);
    f.install("retained", 1, json!({}));
    let id = f.admit("retained", "first");
    let mut worker = ScriptedWorker::new(vec![
        call(0, Primitive::Now, Value::Null),
        op(1, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![1] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.rt.calls(&id).unwrap().len(), 2);
    assert_eq!(f.rt.activation_count(&id).unwrap(), 1);
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT state FROM rig_runs WHERE run_id=?1", [&id], |r| {
                    r.get::<_, String>(0)
                })?,
                "succeeded"
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM rig_calls WHERE run_id=?1",
                    [&id],
                    |r| r.get::<_, i64>(0)
                )?,
                2
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM rig_activations WHERE run_id=?1",
                    [&id],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn retained_projection_does_not_count_an_install_gate_deferral_as_an_activation() {
    let mut f = Fixture::new(true);
    f.install("gated", 1, json!({}));
    let id = f.admit("gated", "first");
    Arc::make_mut(&mut f.rt.config).install_gate = crate::InstallGate::Core;
    assert!(matches!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![finished()]))
            .unwrap(),
        ActivationEnd::Deferred { .. }
    ));
    assert_eq!(f.rt.activation_count(&id).unwrap(), 0);
    assert!(f.rt.staged_snapshot(&id).unwrap().claim.is_none());
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT COUNT(*) FROM rig_activations", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordinary_constructor_recovers_run_log_without_rig_projection() {
    let root = crate::test_support::timestamp_scratch("staged-runtime", "ordinary");
    let store = Arc::new(Store::open(root.join("store.db"), Durability::throwaway()).unwrap());
    let rt = Runtime::new(
        store,
        Arc::new(TestHost::default()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .expect("runtime startup");
    assert!(rt.uses_run_log());
    assert!(root.join("run-log").exists());
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE 'rig_%'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn recovery_closes_a_retired_model_call_without_dispatch() {
    use crate::run_records::{Body, Reservation, State};
    use basal_proto::RetiredModel;

    let f = Fixture::new(false);
    f.install("retired", 1, json!({}));
    let now = f.clock.now_ms();
    let id = "legacy-model-run";
    let manifest =
        json!({"llm":{"iq":50,"max_output":10,"token_cap":{"tokens":1000,"window":"1h"}}});
    let kind = CallKind::RetiredModel(RetiredModel::Llm);
    f.rt.fixture_run(
        id,
        "retired",
        1,
        "return llm({});",
        &manifest.to_string(),
        State::new(now),
    )
    .unwrap();
    f.rt.fixture_append(
        id,
        Body::Intent(Intent {
            call: CallIdentity::new(
                HostCall {
                    position: 0,
                    kind: kind.clone(),
                    args: JsonText::null(),
                },
                StoredClass::KeyedMutation,
            ),
            idempotency_key: Some(crate::ids::idempotency_key("retired", id, 0)),
            frozen_request: JsonText::new(r#"{"session":"historical","request":{}}"#).unwrap(),
            audit_at: now,
            attempts: 1,
            dispatch_count_window: None,
            reservation: Some(Reservation {
                input_tokens: 20,
                output_tokens: 10,
                cost_micros: 2_000,
                window_start: crate::rate::window_start(now, 3_600_000),
            }),
        }),
    )
    .unwrap();
    f.rt.fixture_append(
        id,
        Body::Accepted {
            position: 0,
            handle: "old-broca-run".into(),
        },
    )
    .unwrap();
    let snapshot = r#"{"acknowledged":false,"handle":"old-broca-run","params":"{}"}"#;
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO broca_calls VALUES ('old-send',?1,0,?2)",
                params![id, snapshot],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!f.rt.run(id).unwrap().state.is_terminal());
    let Fixture {
        rt,
        root,
        host,
        catalog,
        clock,
    } = f;
    rt.store().cut();
    drop(rt);
    let rt = Runtime::new(
        Arc::new(Store::open(root.join("store.db"), Durability::throwaway()).unwrap()),
        host.clone(),
        catalog,
        Arc::new(NoHooks),
        None,
        config(&clock),
    )
    .unwrap();
    assert_eq!(rt.run(id).unwrap().state, RunState::EngineMismatch);
    assert!(host.sent.lock().unwrap().is_empty());
    rt.store()
        .read(|c| {
            assert_eq!(sql::call(c, id, 0)?.unwrap().kind, kind);
            assert_eq!(
                sql::obligation(c, id, 0)?.unwrap().state,
                sql::ObligationState::Settled
            );
            let historical: String = c.query_row(
                "SELECT snapshot FROM broca_calls WHERE run_id=?1",
                [id],
                |r| r.get(0),
            )?;
            assert_eq!(historical, snapshot);
            let token_rows: i64 = c.query_row(
                "SELECT COUNT(*) FROM token_ledger WHERE run_id=?1",
                [id],
                |r| r.get(0),
            )?;
            assert_eq!(token_rows, 0);
            let charged: f64 = c.query_row(
                "SELECT charged FROM classify_costs WHERE run_id=?1",
                [id],
                |r| r.get(0),
            )?;
            assert_eq!(charged, 0.002);
            Ok(())
        })
        .unwrap();
}

#[test]
fn owner_lost_worker_is_reaped_before_close_can_drain() {
    use crate::channel::{ChannelError, WorkerReceiver};
    use std::sync::mpsc;

    struct HeldKill {
        peer: ScriptedWorker,
        killing: mpsc::Sender<()>,
        release: Option<mpsc::Receiver<()>>,
    }
    impl WorkerChannel for HeldKill {
        fn welcome(&self) -> &basal_proto::Welcome {
            self.peer.welcome()
        }
        fn send(&mut self, _: &ParentMessage) -> std::result::Result<(), ChannelError> {
            panic!("a stale lease must not start an activation")
        }
        fn recv(&mut self, _: Duration) -> std::result::Result<WorkerMessage, ChannelError> {
            panic!("a stale lease must not read worker messages")
        }
        fn receiver(&mut self) -> Box<dyn WorkerReceiver> {
            panic!("a stale lease must not start a receiver")
        }
        fn kill(&mut self) {
            if let Some(release) = self.release.take() {
                self.killing.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(30)).unwrap();
            }
            self.peer.kill();
        }
    }

    let f = Fixture::new(true);
    f.install("kill-order", 1, json!({}));
    let id = f.admit("kill-order", "first");
    let lease = f.rt.staged_claim(&id).unwrap().unwrap();
    f.rt.take_over(&id, lease.generation).unwrap();
    let (killing, kill_began) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let driver = {
        let rt = f.rt.clone();
        std::thread::spawn(move || {
            rt.staged_drive(
                lease,
                &mut HeldKill {
                    peer: ScriptedWorker::new(vec![]),
                    killing,
                    release: Some(released),
                },
            )
        })
    };
    kill_began.recv_timeout(Duration::from_secs(30)).unwrap();
    // Hold kill before the worker has stopped. The map is the close driver's
    // gate to entrant draining, not just a list of activation threads.
    let registered =
        f.rt.shared
            .staged_workers
            .lock()
            .unwrap()
            .keys()
            .any(|(run, _)| run == &id);
    let (stopped, stop_finished) = mpsc::channel();
    let stopper = {
        let rt = f.rt.clone();
        let id = id.clone();
        std::thread::spawn(move || {
            let services = Services {
                shared: Arc::downgrade(&rt.shared),
                config: rt.config.clone(),
                acknowledgements: Default::default(),
                audit_actor: None,
                pinned: Default::default(),
                uncaught: Default::default(),
            };
            stopped.send(services.stop_worker(&id)).unwrap();
        })
    };
    let before_reap = stop_finished.recv_timeout(Duration::from_millis(100));
    release.send(()).unwrap();
    assert_eq!(driver.join().unwrap(), ActivationEnd::OwnerLost);
    if before_reap.is_err() {
        stop_finished
            .recv_timeout(Duration::from_secs(30))
            .unwrap()
            .unwrap();
    }
    stopper.join().unwrap();
    assert!(
        registered,
        "close could begin draining while worker.kill was still in progress"
    );
    assert!(
        before_reap.is_err(),
        "stop_worker returned before the worker was reaped"
    );
}

fn target(position: u64) -> WorkerMessage {
    WorkerMessage::HostCall(HostCall {
        position,
        kind: CallKind::OpFor {
            module: "test".into(),
            op: "query".into(),
        },
        args: JsonText::new("{\"for\":\"agent_reader\",\"args\":{}}").unwrap(),
    })
}
fn pending_preparation(f: &Fixture, flow: &str) -> String {
    let mut extra = json!({"model_cost_usd":{"per_run":0.50,"usd":1.00,"window":"1h"}});
    extra["audience"] = json!({"kind":"global"});
    f.install(flow, 1, extra);
    let id = f.admit(flow, "first");
    f.catalog
        .fail_agent_registry(Some(basal_host::transport::WireError::NeverSent(
            "registry restarting".into(),
        )));
    let mut worker = ScriptedWorker::new(vec![
        target(0),
        call(1, Primitive::KvGet, json!({"key":"x"})),
        WorkerMessage::Blocked {
            awaiting: vec![0, 1],
        },
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let state = f.rt.staged_snapshot(&id).unwrap();
    assert_eq!(
        state.calls.len(),
        2,
        "a pending preparation must not reuse another concurrent call's position"
    );
    assert!(state.calls[&0].intent.is_none());
    assert!(state.calls[&0].deferred.as_ref().unwrap().proven_unsent);
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert_eq!(f.rt.classify_cost_spent(&id).unwrap(), 0.0);
    id
}

#[test]
fn pending_preparation_retries_once_after_registry_recovers_without_charging_the_failure() {
    let f = Fixture::new(true);
    let id = pending_preparation(&f, "pending");
    assert!(f.rt.startable().unwrap().is_empty());
    assert!(
        f.rt.flow_health().unwrap()[0]
            .waiting_reason
            .as_ref()
            .unwrap()
            .contains("sink_audience_unavailable")
    );
    f.catalog.fail_agent_registry(None);
    f.clock.advance(11);
    assert_eq!(
        f.rt.startable().unwrap(),
        vec![(id.clone(), "pending".into())]
    );
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    let state = f.rt.staged_snapshot(&id).unwrap();
    assert_eq!(state.calls[&0].intent.as_ref().unwrap().attempts, 1);
    assert!(state.calls[&0].prior_intents.is_empty());
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT SUM(dispatches) FROM rate_windows WHERE flow_id='pending'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn pending_preparation_survives_restart_and_reprepares_without_duplicate_send() {
    let f = Fixture::new(false);
    let id = pending_preparation(&f, "recovered");
    f.catalog.fail_agent_registry(None);
    let mut newer = json!({"model_cost_usd":{"per_run":1.00,"usd":2.00,"window":"1d"}});
    newer["audience"] = json!({"kind":"global"});
    f.install("recovered", 2, newer);
    f.rt.store().cut();
    let Fixture {
        rt,
        root,
        host,
        catalog,
        clock,
    } = f;
    drop(rt);
    catalog.fail_agent_registry(None);
    clock.advance(11);
    let store = Arc::new(Store::open(root.join("store.db"), Durability::default()).unwrap());
    let (log, recovered) = crate::run_log::RunLog::<crate::run_records::Record>::open(
        crate::run_log::Config {
            directory: root.join("run-log"),
            identity: crate::run_log::Identity {
                store_id: store.store_id().as_bytes().try_into().unwrap(),
                log_epoch: 1,
            },
            lease_epoch: store.lease_epoch(),
            target_size: crate::run_log::Config::TARGET_SIZE,
            hooks: Arc::new(NoHooks),
        },
        Arc::new(crate::run_log::SqliteRegistry::new(store.clone(), 1)),
    )
    .unwrap();
    let log = Arc::new(log);
    let hosts = Arc::new(
        crate::run_host::RecoveredHosts::recover(
            store,
            log.clone(),
            Arc::new(log.watermark()),
            &recovered.records,
            run_driver::Budgets {
                dispatch_window_ms: 60_000,
                dispatches: 1000,
                cost_micros: u64::MAX,
                cost_window: None,
            },
            Arc::new(NoHooks),
            clock.clone(),
        )
        .unwrap(),
    );
    assert_eq!(
        hosts.budgets_for(&id).unwrap().cost_window,
        Some((3_600_000, 1_000_000)),
        "recovery uses the admitted snapshot, not the newly approved manifest"
    );
    let rt = Runtime::new_staged(
        hosts,
        host.clone(),
        catalog,
        Arc::new(NoHooks),
        None,
        config(&clock),
    )
    .unwrap();
    rt.recover().unwrap();
    assert_eq!(
        rt.startable().unwrap(),
        vec![(id.clone(), "recovered".into())]
    );
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(host.sent.lock().unwrap().len(), 1);
}

#[test]
fn pending_preparation_deadline_keeps_typed_unsent_refusal_without_an_intent() {
    let f = Fixture::new(false);
    let id = pending_preparation(&f, "expired");
    f.clock.advance(600_001);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
    let call =
        f.rt.store()
            .read(|c| sql::call(c, &id, 0))
            .unwrap()
            .unwrap();
    assert!(call.detail["intent"].is_null());
    let value: Value =
        serde_json::from_str(call.detail["arrival"]["value"].as_str().unwrap()).unwrap();
    assert_eq!(value["code"], "sink_audience_unavailable");
    assert!(f.host.sent.lock().unwrap().is_empty());
}

fn pending_catalog_call(
    f: &Fixture,
    error: basal_host::transport::WireError,
    expected_code: &str,
) -> String {
    f.install("catalog-readiness", 1, json!({}));
    let id = f.admit("catalog-readiness", "first");
    f.catalog.fail_op_lookup(Some(error));
    let refusal = crate::authorize::shell_or_unknown(
        &crate::authorize::ShellDenylist::default(),
        f.catalog.as_ref(),
        "test",
        "query",
    )
    .expect("an unavailable declaration must not authorize a call");
    assert_eq!(refusal.code, expected_code);
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let state = f.rt.staged_snapshot(&id).unwrap();
    assert!(state.calls[&0].intent.is_none());
    let deferred = state.calls[&0].deferred.as_ref().unwrap();
    assert!(deferred.proven_unsent);
    assert!(deferred.refund_dispatch);
    assert_eq!(deferred.retry_not_before, f.clock.now_ms() + 10);
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    assert_eq!(catalog_dispatches(f), 0);
    id
}

fn missing_provider() -> basal_host::transport::WireError {
    basal_host::transport::WireError::Typed(basal_host::flow_refusal::FlowRefusal::new(
        basal_host::flow_refusal::RefusalReason::ProviderNotCatalogued,
        "test",
        "query",
    ))
}

fn catalog_dispatches(f: &Fixture) -> i64 {
    f.rt.store()
        .read(|c| {
            c.query_row(
                "SELECT COALESCE(SUM(dispatches),0) FROM rate_windows WHERE flow_id='catalog-readiness'",
                [],
                |r| r.get(0),
            )
            .map_err(Into::into)
        })
        .unwrap()
}

#[test]
fn catalog_readiness_missing_provider_defers_then_succeeds() {
    let f = Fixture::new(true);
    let id = pending_catalog_call(&f, missing_provider(), "provider_not_catalogued");
    assert!(f.rt.startable().unwrap().is_empty());
    let state = f.rt.staged_snapshot(&id).unwrap();
    let cause: basal_host::flow_refusal::FlowRefusal =
        serde_json::from_str(&state.calls[&0].deferred.as_ref().unwrap().cause).unwrap();
    assert_eq!(cause.reason.as_str(), "provider_not_catalogued");
    assert!(cause.readiness());
    f.catalog.fail_op_lookup(None);
    f.clock.advance(11);
    assert_eq!(
        f.rt.startable().unwrap(),
        vec![(id.clone(), "catalog-readiness".into())]
    );
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    assert_eq!(catalog_dispatches(&f), 1);
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
}

/// The daemon can stop between the check of a call and the look at what its
/// operation does. A read recorded as a mutation then, and cut off, would hold
/// the flow until a person decides about it.
#[test]
fn a_call_waits_when_the_catalog_goes_away_after_its_check() {
    let f = Fixture::new(true);
    f.install("catalog-readiness", 1, json!({}));
    let id = f.admit("catalog-readiness", "first");
    f.host.class_unknown.store(true, Ordering::SeqCst);
    // What a guess would record.
    *f.host.class_override.lock().unwrap() = Some(CallClass::Mutation {
        honours_idempotency_keys: false,
    });
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let state = f.rt.staged_snapshot(&id).unwrap();
    let call = &state.calls[&0];
    assert!(call.intent.is_none(), "nothing may be sent under a guess");
    let deferred = call.deferred.as_ref().unwrap();
    assert!(deferred.proven_unsent);
    let cause: basal_host::flow_refusal::FlowRefusal =
        serde_json::from_str(&deferred.cause).unwrap();
    assert_eq!(cause.reason.as_str(), "catalog_unavailable");
    assert!(f.host.sent.lock().unwrap().is_empty());

    f.host.class_unknown.store(false, Ordering::SeqCst);
    *f.host.class_override.lock().unwrap() = None;
    f.clock.advance(11);
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        WorkerMessage::Finished {
            activation_id: 0,
            result: basal_proto::ActivationResult::Failed(basal_proto::Failure::Script {
                message: "keeps the call's record".into(),
            }),
        },
    ]);
    f.rt.activate(&id, &mut worker).unwrap();
    f.rt.quiesce();
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    let call =
        f.rt.store()
            .read(|c| sql::call(c, &id, 0))
            .unwrap()
            .unwrap();
    assert_eq!(call.class, crate::model::StoredClass::Query);
}

#[test]
fn catalog_readiness_restart_promotes_class_and_projects_actual_run_call() {
    use crate::model::StoredClass;
    let mutation = CallClass::Mutation {
        honours_idempotency_keys: false,
    };
    for (provisional, registered, expected_provisional, expected_registered) in [
        (
            mutation,
            CallClass::Query,
            StoredClass::Mutation,
            StoredClass::Query,
        ),
        (
            CallClass::Query,
            mutation,
            StoredClass::Query,
            StoredClass::Mutation,
        ),
    ] {
        let f = Fixture::new(false);
        *f.host.class_override.lock().unwrap() = Some(provisional);
        let id = pending_catalog_call(&f, missing_provider(), "provider_not_catalogued");
        let state = f.rt.staged_snapshot(&id).unwrap();
        assert_eq!(state.calls[&0].identity.class, expected_provisional);
        assert!(state.calls[&0].intent.is_none());
        f.rt.stop_for_recovery();
        f.rt.quiesce();
        f.rt.store().cut();
        let Fixture {
            rt,
            root,
            host,
            catalog,
            clock,
        } = f;
        drop(rt);

        let store = Arc::new(Store::open(root.join("store.db"), Durability::default()).unwrap());
        let rt = Runtime::new(
            store,
            host.clone(),
            catalog.clone(),
            Arc::new(NoHooks),
            None,
            config(&clock),
        )
        .unwrap();
        let recovered = rt.staged_snapshot(&id).unwrap();
        assert_eq!(recovered.calls, state.calls);
        // Registration supplies a definitive class only after the unsent
        // identity has survived a real run-log reopen.
        catalog.fail_op_lookup(None);
        *host.class_override.lock().unwrap() = Some(registered);
        clock.advance(11);
        assert_eq!(
            rt.startable().unwrap(),
            vec![(id.clone(), "catalog-readiness".into())]
        );
        let mut worker = ScriptedWorker::new(vec![
            WorkerMessage::Blocked { awaiting: vec![0] },
            WorkerMessage::Finished {
                activation_id: 0,
                result: basal_proto::ActivationResult::Failed(basal_proto::Failure::Script {
                    message: "synthetic failure after the call".into(),
                }),
            },
        ]);
        assert!(
            matches!(rt.activate(&id, &mut worker).unwrap(), ActivationEnd::Failed { kind, .. } if kind == "script")
        );
        rt.quiesce();
        assert_eq!(host.sent.lock().unwrap().len(), 1);
        // Successful runs discard payloads. A script failure after the call
        // exercises the production run_calls projection, rather than the
        // test-only retained payloads.
        let call = rt.store().read(|c| sql::call(c, &id, 0)).unwrap().unwrap();
        assert_eq!(call.class, expected_registered);
        assert_eq!(
            call.detail["identity"]["class"],
            expected_registered.as_str()
        );
        assert_eq!(
            call.detail["intent"]["call"]["class"],
            expected_registered.as_str()
        );
        assert_eq!(call.detail["intent"]["attempts"], 1);
    }
}

#[test]
fn catalog_readiness_deadline_keeps_typed_unsent_rejection() {
    let f = Fixture::new(false);
    let id = pending_catalog_call(&f, missing_provider(), "provider_not_catalogued");
    f.clock.advance(600_001);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
    let call =
        f.rt.store()
            .read(|c| sql::call(c, &id, 0))
            .unwrap()
            .unwrap();
    assert!(call.detail["intent"].is_null());
    let value: Value =
        serde_json::from_str(call.detail["arrival"]["value"].as_str().unwrap()).unwrap();
    assert_eq!(value["code"], "provider_not_catalogued");
    assert_eq!(value["module"], "test");
    assert_eq!(value["action"], "query");
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert_eq!(catalog_dispatches(&f), 0);
    // The wait is free, but exhausting the run deadline still counts as one
    // failed run, just like other deferred calls that never become ready.
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 1);
}

#[test]
fn catalog_readiness_unreadable_catalog_defers() {
    let f = Fixture::new(true);
    let id = pending_catalog_call(
        &f,
        basal_host::transport::WireError::Unreadable("daemon disconnected".into()),
        "catalog_unavailable",
    );
    let state = f.rt.staged_snapshot(&id).unwrap();
    let cause: basal_host::flow_refusal::FlowRefusal =
        serde_json::from_str(&state.calls[&0].deferred.as_ref().unwrap().cause).unwrap();
    assert_eq!(cause.reason.as_str(), "catalog_unavailable");
    assert!(cause.readiness());
}

#[test]
fn catalog_readiness_missing_op_is_still_final_denied() {
    let f = Fixture::new(true);
    f.install("catalog-readiness", 1, json!({}));
    let id = f.admit("catalog-readiness", "first");
    f.catalog.remove_op("test", "query");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    let state = f.rt.staged_snapshot(&id).unwrap();
    assert!(state.calls[&0].deferred.is_none());
    let value: Value =
        serde_json::from_str(state.calls[&0].arrival.as_ref().unwrap().value.as_str()).unwrap();
    assert_eq!(value["code"], "denied");
    assert_eq!(value["message"], "op (test, query) is not in the catalog");
    assert!(f.host.sent.lock().unwrap().is_empty());
}

#[test]
fn catalog_readiness_intake_refuses_unavailable_provider_with_clear_reason() {
    let f = Fixture::new(true);
    let manifest = Manifest::parse_ordinary(
        &json!({"id":"intake","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Check catalog readiness at intake",
            "trigger":{"schedule":{"interval":"1h"}},"ops":[{"module":"test","op":"query"}]})
        .to_string(),
    )
    .unwrap();
    for (error, expected) in [
        (
            missing_provider(),
            "provider test is not currently catalogued",
        ),
        (
            basal_host::transport::WireError::Unreadable("daemon disconnected".into()),
            "catalog unavailable",
        ),
    ] {
        f.catalog.fail_op_lookup(Some(error));
        let error = crate::install::validate(
            &manifest,
            "operator",
            f.catalog.as_ref(),
            &crate::authorize::ShellDenylist::default(),
            false,
        )
        .unwrap_err();
        let crate::InstallError::OpCatalogUnavailable {
            module, op, reason, ..
        } = error
        else {
            panic!("intake must refuse unavailable declarations, not call them absent: {error:?}")
        };
        assert_eq!(module, "test");
        assert_eq!(op, "query");
        assert!(reason.contains(expected), "{reason}");
    }
}

/// An activation that reaches its time limit is followed by another one, which
/// replays the recorded calls. That must charge nothing twice, and only several
/// in a row that get the run no further end it.
#[test]
fn activation_time_limits_charge_nothing_twice_and_count_only_idle_ones() {
    let f = Fixture::new(false);
    f.install("limited",1,json!({"ops":[{"module":"test","op":"query"},{"module":"test","op":"classify"}],"model_cost_usd":{"per_run":1.0,"usd":100.0,"window":"1d"}}));
    let mut config = f.rt.config().clone();
    config.activation_deadline = Duration::from_millis(500);
    let rt = f.rt.with_config_for_test(config);
    // This frame never becomes due, so the worker is silent from here on.
    let silent = || suspended(vec![99]);
    let activate = |id: &str, messages| {
        let mut worker = ScriptedWorker::new(messages);
        (rt.activate(id, &mut worker).unwrap(), worker.killed)
    };

    let id = f.admit("limited", "first");
    let progress = |position, name, args| {
        vec![
            op(position, name, args),
            WorkerMessage::Blocked {
                awaiting: vec![position],
            },
            silent(),
        ]
    };
    // Four idle ones, more than a run may have in a row.
    for messages in [
        progress(0, "classify", json!({"max_cost_usd":1.0})),
        vec![silent()],
        vec![silent()],
        progress(1, "query", json!({})),
        vec![silent()],
        vec![silent()],
    ] {
        assert_eq!(activate(&id, messages), (ActivationEnd::Requeued, true));
        assert_eq!(rt.run(&id).unwrap().state, RunState::Pending);
    }
    let last = vec![
        op(2, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![2] },
        finished(),
    ];
    assert_eq!(
        activate(&id, last).0,
        ActivationEnd::Succeeded { value: "7".into() }
    );
    assert_eq!(f.host.sent.lock().unwrap().len(), 3);
    let (history, dispatches) = rt
        .store()
        .read(|c| {
            Ok((
                sql::history(c, &id)?.unwrap(),
                c.query_row(
                    "SELECT SUM(dispatches) FROM rate_windows WHERE flow_id='limited'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(dispatches, 3);
    assert_eq!(history.cost_microusd, 900_000);
    assert_eq!((history.activation_count, history.broken), (7, 0));
    assert!(history.script_started);

    let stuck = f.admit("limited", "second");
    for _ in 0..2 {
        assert_eq!(
            activate(&stuck, vec![silent()]),
            (ActivationEnd::Requeued, true)
        );
    }
    let (ActivationEnd::Failed { kind, detail }, _) = activate(&stuck, vec![silent()]) else {
        panic!("a stuck script must not run until its deadline")
    };
    assert_eq!(kind, "worker");
    assert!(detail.contains("longer than 500ms"), "{detail}");
}

#[test]
fn consecutive_runs_each_keep_their_own_dollar_cap() {
    let f = Fixture::new(false);
    f.install("dollars",1,json!({"ops":[{"module":"test","op":"classify"}],"model_cost_usd":{"per_run":1.0,"usd":100.0,"window":"1d"}}));
    for trigger in ["first", "second"] {
        let id = f.admit("dollars", trigger);
        let mut worker = ScriptedWorker::new(vec![
            op(0, "classify", json!({"max_cost_usd":1.0})),
            WorkerMessage::Blocked { awaiting: vec![0] },
            finished(),
        ]);
        assert_eq!(
            f.rt.activate(&id, &mut worker).unwrap(),
            ActivationEnd::Succeeded { value: "7".into() }
        );
        assert!((f.rt.classify_cost_spent(&id).unwrap() - 0.9).abs() < 0.000001);
    }
    assert_eq!(f.host.sent.lock().unwrap().len(), 2);
}

#[test]
fn a_model_call_may_spend_exactly_what_is_left_of_the_budget() {
    // The run's own cap leaves one cent, then the rolling cap of the flow.
    for (id, cap, runs) in [
        (
            "per-run",
            json!({"per_run":0.1,"usd":100.0,"window":"1d"}),
            1,
        ),
        ("window", json!({"per_run":0.1,"usd":0.1,"window":"1d"}), 2),
    ] {
        let f = Fixture::new(false);
        f.install(
            id,
            1,
            json!({"ops":[{"module":"test","op":"classify"}],"model_cost_usd":cap}),
        );
        for cost in ["0.09", "0.01"] {
            f.host
                .replies
                .lock()
                .unwrap()
                .push_back(HostOutcome::fulfilled(
                    JsonText::new(format!("{{\"cost_usd\":{cost}}}")).unwrap(),
                ));
        }
        let ask = |position| {
            [
                op(position, "classify", json!({})),
                WorkerMessage::Blocked {
                    awaiting: vec![position],
                },
            ]
        };
        // The last call finds nothing left.
        let scripts = if runs == 1 {
            vec![[ask(0), ask(1), ask(2)].concat()]
        } else {
            vec![ask(0).to_vec(), [ask(0), ask(1)].concat()]
        };
        for (n, mut script) in scripts.into_iter().enumerate() {
            let run = f.admit(id, &format!("run-{n}"));
            script.push(finished());
            assert!(matches!(
                f.rt.activate(&run, &mut ScriptedWorker::new(script).answers_first())
                    .unwrap(),
                ActivationEnd::Succeeded { .. }
            ));
        }
        let ceilings: Vec<Value> = f
            .host
            .sent
            .lock()
            .unwrap()
            .iter()
            .map(|sent| {
                serde_json::from_str::<Value>(sent.args.as_str()).unwrap()["max_cost_usd"].clone()
            })
            .collect();
        assert_eq!(ceilings, [json!(0.1), json!(0.01)], "{id}");
    }
}

#[test]
fn a_settled_model_call_keeps_its_cost_and_not_its_input() {
    const INPUT: &str = "text a flow sent to a model";
    let f = Fixture::new(false);
    f.install("private",1,json!({"ops":[{"module":"test","op":"classify"}],"model_cost_usd":{"per_run":1.0,"usd":100.0,"window":"1d"}}));
    let id = f.admit("private", "first");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "classify", json!({"prompt":INPUT})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    f.rt.activate(&id, &mut worker).unwrap();
    assert!(
        f.host.sent.lock().unwrap()[0].args.as_str().contains(INPUT),
        "the model got the text"
    );
    let ledger = |f: &Fixture| -> Vec<(f64, String)> {
        f.rt.store()
            .read(|c| {
                Ok(c.prepare(
                    "SELECT COALESCE(charged,-1.0),args FROM classify_costs ORDER BY position",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    };
    assert_eq!(ledger(&f), [(0.9, "{}".to_owned())]);

    // Rows of an earlier build: a settled call, and one whose outcome is open.
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,charged,args)
                 VALUES ('flow','old',1,'private',1,0.5,0.4,?1),('flow','old',2,'private',1,0.5,NULL,?1)",
                [json!({"prompt":INPUT}).to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    let f = f.restart();
    let open = json!({"prompt":INPUT}).to_string();
    assert_eq!(
        ledger(&f),
        [(0.9, "{}".to_owned()), (0.4, "{}".to_owned()), (-1.0, open)]
    );
    f.rt.store()
        .write(|tx| {
            crate::classify_cost::settle(tx, "flow", "old", 2, Some(&json!({"cost_usd":0.3})), None)
        })
        .unwrap();
    assert_eq!(ledger(&f)[2], (0.3, "{}".to_owned()));
    let end = f.clock.now_ms();
    assert_eq!(f.rt.prune(end + 1, 0).unwrap().pruned, [id]);
    assert_eq!(ledger(&f)[0], (0.9, "{}".to_owned()));
}

#[test]
fn second_close_returns_while_the_first_is_parked_in_the_committer() {
    use std::sync::mpsc;

    struct PauseCommit {
        reached: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    impl crate::Hooks for PauseCommit {
        fn at(&self, _: &str, boundary: &crate::Boundary) -> crate::Step {
            if *boundary == crate::Boundary::RunStoreBuilt {
                self.reached.send(()).unwrap();
                self.resume.lock().unwrap().recv().unwrap();
            }
            crate::Step::Continue
        }
    }

    let (reached, at) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let f = Fixture::with_hooks(
        false,
        Arc::new(PauseCommit {
            reached,
            resume: Mutex::new(wait),
        }),
    );
    f.install("closing", 1, json!({}));
    let id = f.admit("closing", "first");
    let finish = || f.rt.staged_finish(&id, RunState::Failed, None, None);
    let timeout = Duration::from_secs(10);
    std::thread::scope(move |scope| {
        let first = scope.spawn(finish);
        at.recv_timeout(timeout).unwrap();
        let (reply, result) = mpsc::channel();
        let second = scope.spawn(move || reply.send(finish()).unwrap());
        let while_parked = result.recv_timeout(timeout);
        resume.send(()).unwrap();
        drop(resume);
        first.join().unwrap().unwrap();
        second.join().unwrap();
        assert_eq!(
            while_parked.expect("the second close waited for the terminal committer"),
            Err(CoreError::Unavailable("another closer is active".into()))
        );
    });
}

#[test]
fn a_run_that_the_engine_ends_at_its_deadline_is_not_a_store_failure_for_its_activation() {
    let f = Fixture::new(false);
    let mut engine_was_first = 0;
    // The activation has to look at the run before the engine's loop ends it, and
    // to go on after that. No hook lies between, so the activation starts a
    // little later in each round.
    for round in 0..300_u32 {
        let id = pending_preparation(&f, &format!("late-{round}"));
        f.catalog.fail_agent_registry(None);
        // The engine offers the run again shortly before its deadline.
        f.clock.advance(11);
        let offered = f.rt.startable().unwrap();
        assert!(offered.iter().any(|(run, _)| *run == id), "{offered:?}");
        f.clock.advance(600_001);
        let together = std::sync::Barrier::new(2);
        let (ended, end) = std::thread::scope(|scope| {
            let activation = scope.spawn(|| {
                together.wait();
                let later =
                    std::time::Instant::now() + Duration::from_micros(u64::from(round) * 10);
                while std::time::Instant::now() < later {
                    std::hint::spin_loop();
                }
                f.rt.activate(&id, &mut ScriptedWorker::new(vec![]))
            });
            together.wait();
            (f.rt.enforce_deadlines(), activation.join().unwrap())
        });
        engine_was_first += u32::from(ended.unwrap() == [id.clone()]);
        assert!(
            matches!(end, Ok(ActivationEnd::NotRunnable { .. })),
            "round {round}: {end:?}"
        );
        assert_eq!(f.rt.run(&id).unwrap().state, RunState::Failed);
    }
    assert!(engine_was_first > 0);
}

#[test]
fn run_limit_also_bounds_pre_authorization_refusals() {
    let mut f = Fixture::new(true);
    Arc::make_mut(&mut f.rt.config).limits.max_calls = 1;
    f.install("bounded", 1, json!({}));
    let id = f.admit("bounded", "first");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "not_granted", json!({})),
        op(1, "not_granted", json!({})),
        finished(),
    ]);
    assert!(
        matches!(f.rt.activate(&id,&mut worker).unwrap(),ActivationEnd::Failed {kind,..} if kind=="limit")
    );
    assert_eq!(f.rt.calls(&id).unwrap().len(), 1);
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 1);
}

#[test]
fn target_limit_counts_registry_intents_instead_of_the_empty_journal() {
    let f = Fixture::new(true);
    f.catalog.add_agent("agent_second");
    f.install(
        "targets",
        1,
        json!({"audience":{"kind":"global"},"max_targets":1}),
    );
    let id = f.admit("targets", "first");
    let other = WorkerMessage::HostCall(HostCall {
        position: 1,
        kind: CallKind::OpFor {
            module: "test".into(),
            op: "query".into(),
        },
        args: JsonText::new("{\"for\":\"agent_second\",\"args\":{}}").unwrap(),
    });
    let mut worker = ScriptedWorker::new(vec![
        target(0),
        WorkerMessage::Blocked { awaiting: vec![0] },
        other,
        WorkerMessage::Blocked { awaiting: vec![1] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    let calls = f.rt.calls(&id).unwrap();
    let value: Value =
        serde_json::from_str(calls[1].outcome.as_ref().unwrap().value.as_str()).unwrap();
    assert_eq!(value["code"], "too_many_targets");
}

#[test]
fn idle_startable_does_not_visit_unrelated_flows() {
    let f = Fixture::new(false);
    f.install("idle", 1, json!({}));
    let store = f.rt.store();
    store.write(|tx| Ok(tx.execute_batch("ANALYZE")?)).unwrap();
    let steps = || {
        // Warm the same statements after ANALYZE at each size so the count
        // measures execution, not loading SQLite's planner statistics.
        assert!(f.rt.startable().unwrap().is_empty());
        let (ready, steps) = store.steps_for_test(|| f.rt.startable().unwrap());
        assert!(ready.is_empty());
        steps
    };
    let small = steps();
    store
        .write(|tx| {
            tx.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
                 INSERT INTO flows(flow_id,owner,created_at)
                 SELECT printf('unrelated-%d',i),'another-agent',1 FROM n;
                 ANALYZE;",
            )?;
            Ok(())
        })
        .unwrap();
    let large = steps();
    // The planner can spend one more step on the larger analyzed table.
    assert!(
        large <= small + 1,
        "idle run selection took {large} steps instead of {small}"
    );
}

#[test]
fn scheduler_admissions_publish_registry_entries_before_they_are_startable() {
    let f = Fixture::new(false);
    f.install("scheduled", 1, json!({}));
    f.clock.advance(3_600_000);
    let report =
        f.rt.scheduler()
            .unwrap()
            .tick_at(jiff::Timestamp::from_millisecond(f.clock.now_ms()).unwrap())
            .unwrap();
    assert_eq!(report.new_runs().len(), 1);
    let id = report.new_runs()[0];
    assert_eq!(
        f.rt.startable().unwrap(),
        vec![(id.into(), "scheduled".into())]
    );
    let mut worker = ScriptedWorker::new(vec![finished()]);
    assert!(matches!(
        f.rt.activate(id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.rt.run(id).unwrap().state, RunState::Succeeded);
}

#[test]
fn recurring_schedule_caps_live_runs_while_core_is_unreachable() {
    let mut f = Fixture::new(false);
    for flow in ["first", "second"] {
        f.install(flow, 1, json!({"trigger":{"schedule":{"interval":"1m"}}}));
    }
    Arc::make_mut(&mut f.rt.config).install_gate = crate::InstallGate::Core;
    let scheduler = f.rt.scheduler().unwrap();
    f.clock.advance(60_000);
    let first = scheduler.tick().unwrap();
    assert_eq!(first.new_runs().len(), 2);
    for id in first.new_runs() {
        assert!(matches!(
            f.rt.activate(id, &mut ScriptedWorker::new(vec![finished()]))
                .unwrap(),
            ActivationEnd::Deferred { .. }
        ));
        assert!(!f.rt.staged_snapshot(id).unwrap().script_started);
    }
    let mut coalesced = 0;
    for _ in 0..6 {
        f.clock.advance(60_000);
        let report = scheduler.tick().unwrap();
        assert_eq!(report.waiting, 0);
        coalesced += report.coalesced.len();
        for fire in report.coalesced {
            assert_eq!(fire.due.as_millisecond(), f.clock.now_ms());
        }
    }
    let live =
        f.rt.store()
            .read(|c| {
                Ok(c.prepare(
                    "SELECT flow_id, count(*) FROM live_runs GROUP BY flow_id ORDER BY flow_id",
                )?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
    assert_eq!(live, vec![("first".into(), 2), ("second".into(), 2)]);
    assert_eq!(coalesced, 10);
    for flow in ["first", "second"] {
        let row = scheduler.schedule(flow).unwrap().unwrap();
        assert_eq!(
            row.next_due.unwrap().as_millisecond(),
            f.clock.now_ms() + 60_000
        );
    }
    assert_eq!(
        scheduler.tick().unwrap(),
        crate::schedule::TickReport::default()
    );
}

const HOUR: i64 = 3_600_000;

/// A run that was claimed just now, with ten minutes, and waits for a call that
/// was accepted and never gets an answer.
fn run_waiting_for_an_answer(f: &Fixture) -> String {
    f.install("sleeper", 1, json!({"deadline":"10m"}));
    let id = f.admit("sleeper", "first");
    f.host.accept.store(true, Ordering::SeqCst);
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    f.rt.quiesce();
    id
}

#[test]
fn a_run_has_its_own_time_however_the_time_of_day_moves() {
    // The computer sleeps, the clock is put back, and both.
    for jumps in [vec![2 * HOUR], vec![-HOUR / 2], vec![5 * HOUR, -HOUR]] {
        let f = Fixture::new(false);
        let id = run_waiting_for_an_answer(&f);
        let stored = f.rt.run(&id).unwrap().deadline_at.unwrap();
        f.clock.advance(1_000);
        for jump in &jumps {
            f.clock.sleep(*jump);
        }
        let moved = stored + jumps.iter().sum::<i64>();
        assert!(f.rt.enforce_deadlines().unwrap().is_empty(), "{jumps:?}");
        assert_eq!(f.rt.run_timer(&id).unwrap().deadline_at, Some(moved));
        assert_eq!(f.rt.unfinished_runs().unwrap()[0].deadline_at, Some(moved));
        // The answer never comes, and the run still ends when the computer has
        // been awake for its ten minutes.
        f.clock.advance(599_000 - 1);
        assert!(f.rt.enforce_deadlines().unwrap().is_empty(), "{jumps:?}");
        f.clock.advance(1);
        assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
        assert_eq!(
            f.rt.run(&id).unwrap().error_kind.as_deref(),
            Some("deadline")
        );
    }
}

#[test]
fn after_a_restart_the_stored_deadline_holds() {
    let f = Fixture::new(false);
    let id = run_waiting_for_an_answer(&f);
    f.clock.sleep(2 * HOUR);
    assert!(f.rt.enforce_deadlines().unwrap().is_empty());
    let f = f.restart();
    assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id]);
}

#[test]
fn a_run_goes_on_with_its_calls_after_the_computer_slept() {
    let f = Fixture::new(false);
    let id = pending_preparation(&f, "pending");
    let stored = f.rt.run(&id).unwrap().deadline_at.unwrap();
    f.catalog.fail_agent_registry(None);
    f.clock.sleep(2 * HOUR);
    assert_eq!(f.rt.startable().unwrap().len(), 1);
    // The first try after the sleep gets no answer, and the computer sleeps
    // again before the second one.
    f.host
        .transports
        .lock()
        .unwrap()
        .push_back(Err(TransportError::Unavailable {
            sent: basal_host::Sent::Maybe(basal_host::UnknownReason::ConnectionLost),
            detail: "the computer slept".into(),
        }));
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    f.rt.quiesce();
    f.clock.sleep(3 * HOUR);
    assert_eq!(f.rt.startable().unwrap().len(), 1);
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    // The access record for the call must last until the run's time is up, and
    // a time that has passed would be refused.
    let expiries: Vec<_> = f
        .host
        .sent
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            let envelope: Value = serde_json::from_str(request.args.as_str()).unwrap();
            envelope["expires_at_ms"].as_i64().unwrap()
        })
        .collect();
    assert_eq!(expiries, vec![stored + 2 * HOUR, stored + 5 * HOUR]);
}

/// The computer can also sleep between the record of a call and its first send.
#[test]
fn a_first_send_after_the_computer_slept_carries_the_moved_deadline() {
    struct SleepBeforeSend(Mutex<Option<Clock>>);
    impl crate::Hooks for SleepBeforeSend {
        fn at(&self, _: &str, boundary: &crate::Boundary) -> crate::Step {
            if matches!(boundary, crate::Boundary::DriverSynced { .. })
                && let Some(clock) = self.0.lock().unwrap().take()
            {
                clock.sleep(2 * HOUR);
            }
            crate::Step::Continue
        }
    }
    let hooks = Arc::new(SleepBeforeSend(Mutex::new(None)));
    let f = Fixture::with_hooks(false, hooks.clone());
    f.install("targets", 1, json!({"audience":{"kind":"global"}}));
    let id = f.admit("targets", "first");
    let started = f.clock.now_ms();
    *hooks.0.lock().unwrap() = Some(f.clock.clone());
    let mut worker = ScriptedWorker::new(vec![
        target(0),
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.clock.now_ms(), started + 2 * HOUR);
    let sent = f.host.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    let envelope: Value = serde_json::from_str(sent[0].args.as_str()).unwrap();
    // A run has ten minutes, and the time asleep doesn't count.
    assert_eq!(
        envelope["expires_at_ms"].as_i64(),
        Some(started + 600_000 + 2 * HOUR)
    );
}

#[test]
fn recurring_schedule_queues_one_run_behind_a_started_run() {
    let f = Fixture::new(false);
    let mut manifest = json!({});
    manifest["trigger"] = json!({"schedule":{"interval":"1m"}});
    f.install("scheduled", 1, manifest);
    f.host.accept.store(true, Ordering::SeqCst);
    let scheduler = f.rt.scheduler().unwrap();
    f.clock.advance(60_000);
    let first = scheduler.tick().unwrap();
    let id = first.new_runs()[0];
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert!(matches!(
        f.rt.activate(id, &mut worker).unwrap(),
        ActivationEnd::Suspended { .. }
    ));
    assert!(f.rt.staged_snapshot(id).unwrap().script_started);
    f.clock.advance(60_000);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), 1);
    f.clock.advance(60_000);
    let report = scheduler.tick().unwrap();
    assert!(report.new_runs().is_empty());
    assert_eq!(report.coalesced.len(), 1);
}

fn waiting_for_event_body() -> (Fixture, crate::events::Notice, String, &'static str) {
    use sha2::{Digest, Sha256};
    let f = Fixture::new(false);
    f.catalog.set_op(
        "test",
        "events_get",
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: true,
            shell_capable: false,
        },
    );
    f.catalog.set_event(
        "test",
        "tick",
        1,
        basal_host::catalog::EventDecl {
            origin: basal_host::catalog::EventOrigin::Internal,
            body: basal_host::catalog::EventBody::Resolved {
                resolve_op: "events_get".into(),
            },
            headers: vec![],
        },
    );
    f.install("events",1,json!({"trigger":{"events":[{"module":"test","name":"tick","version":1}]},"ops":[{"module":"test","op":"events_get"}]}));
    let body = "{\"changed\":true}";
    let notice = crate::events::Notice {
        subject: "ck.account.event.test.tick.v1".into(),
        event_key: format!("{:064x}", 1),
        digest: format!("{:x}", Sha256::digest(body.as_bytes())),
        headers: Default::default(),
        published_at_ms: f.clock.now_ms(),
    };
    let admission = f.rt.admit_events(std::slice::from_ref(&notice)).unwrap();
    assert_eq!(admission.admitted, 1);
    let id = f.rt.startable().unwrap()[0].0.clone();
    f.host.replies.lock().unwrap().push_back(event_refusal());
    assert_eq!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![]))
            .unwrap(),
        ActivationEnd::Requeued
    );
    assert!(f.rt.startable().unwrap().is_empty());
    (f, notice, id, body)
}

fn event_refusal() -> HostOutcome {
    HostOutcome {
        settlement: Settlement::Rejected,
        value: JsonText::new(
            "{\"error\":{\"code\":\"flow_audience_unavailable\",\"retryable\":true}}",
        )
        .unwrap(),
        usage: None,
    }
}

#[test]
fn event_body_retry_deadline_and_engine_timers_read_registry_records() {
    let (f, mut notice, id, body) = waiting_for_event_body();
    *f.rt.shared.retention_next.lock().unwrap() = Some(f.clock.now_ms() + 100_000);
    let retry = f.clock.now_ms() + 10;
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(retry));
    // A clock put back by two hours doesn't make the wait two hours long.
    assert!(!f.rt.body_retry_due(retry, retry - 10));
    assert!(f.rt.body_retry_due(retry, retry - 2 * 60 * 60 * 1000));
    assert_eq!(
        f.rt.event_body_deadline_failure(&id).unwrap().unwrap().0,
        "flow_audience_unavailable"
    );
    f.clock.set(retry);
    f.host.replies.lock().unwrap().push_back(HostOutcome::fulfilled(JsonText::new(json!({"result":{"body":body,"digest":notice.digest,"event_key":notice.event_key,"event_name":"tick"}}).to_string()).unwrap()));
    assert_eq!(f.rt.startable().unwrap()[0].0, id);
    let mut worker = ScriptedWorker::new(vec![finished()]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    let trigger = worker
        .sent
        .iter()
        .find_map(|m| {
            if let ParentMessage::Activate(r) = m {
                Some(serde_json::from_str::<Value>(r.trigger.as_str()).unwrap())
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(trigger["event"]["body"], json!({"changed":true}));
    notice.event_key = format!("{:064x}", 2);
    notice.published_at_ms = f.clock.now_ms();
    assert_eq!(f.rt.admit_events(&[notice]).unwrap().admitted, 1);
    let id = f.rt.startable().unwrap()[0].0.clone();
    f.host.replies.lock().unwrap().push_back(event_refusal());
    assert_eq!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![]))
            .unwrap(),
        ActivationEnd::Requeued
    );
    f.clock.advance(600_001);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
    assert_eq!(
        f.rt.run(&id).unwrap().error_kind.as_deref(),
        Some("flow_audience_unavailable")
    );
    assert!(
        f.rt.fixture_state(&id).is_err(),
        "closed runs retain no event-body actor"
    );
}
