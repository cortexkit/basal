use super::*;
use crate::pool::{PoolConfig, Spawn};
use crate::process::{SpawnError, WorkerLaunch, WorkerProcess};
use basal_core::{Config, Durability, NoHooks, Store};
use basal_host::{MockCatalog, MockConsent, mock::MockHost};
use std::sync::atomic::AtomicUsize;

struct RefuseOrPanic(bool);
impl Spawn for RefuseOrPanic {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        assert!(!self.0, "spawn panic");
        Err(SpawnError::Exec("missing worker".into()))
    }
}

#[test]
fn the_wait_for_the_identity_watch_starts_anew_after_a_connection_that_held() {
    let mut backoff = RetryBackoff::default();
    for _ in 0..7 {
        assert_eq!(
            backoff.on_disconnect(Duration::from_secs(3600)),
            Duration::from_secs(30)
        );
    }
    // A connection that ends at once still makes the waits longer.
    let waits: Vec<_> = (0..6)
        .map(|_| backoff.on_disconnect(Duration::ZERO).as_secs())
        .collect();
    assert_eq!(waits, [60, 120, 240, 480, 900, 900]);
}

fn engine(panic: bool) -> (Engine, std::path::PathBuf) {
    engine_with_spawner(Arc::new(RefuseOrPanic(panic)), EngineConfig::default())
}

fn engine_with_spawner(
    spawner: Arc<dyn Spawn>,
    engine_config: EngineConfig,
) -> (Engine, std::path::PathBuf) {
    engine_with_host(
        PoolConfig::new("missing", WorkerLaunch::Plain),
        spawner,
        engine_config,
        Arc::new(MockHost::new()),
        Arc::new(NoHooks),
        Config {
            clock: basal_core::Clock::manual(0),
            ..Config::default()
        },
    )
}

fn engine_with_host(
    pool_config: PoolConfig,
    spawner: Arc<dyn Spawn>,
    engine_config: EngineConfig,
    host: Arc<MockHost>,
    hooks: Arc<dyn basal_core::Hooks>,
    config: Config,
) -> (Engine, std::path::PathBuf) {
    engine_with_consent(
        pool_config,
        spawner,
        engine_config,
        host,
        hooks,
        config,
        Arc::new(MockConsent::new()),
    )
}

fn engine_with_consent(
    mut pool_config: PoolConfig,
    spawner: Arc<dyn Spawn>,
    engine_config: EngineConfig,
    host: Arc<MockHost>,
    hooks: Arc<dyn basal_core::Hooks>,
    config: Config,
    consent: Arc<dyn Consent>,
) -> (Engine, std::path::PathBuf) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "basal-engine-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.db");
    let clock = config.clock.clone();
    let rt = Runtime::new(
        Arc::new(Store::open(&path, Durability::throwaway()).unwrap()),
        host,
        Arc::new(MockCatalog::standard()),
        hooks,
        None,
        config,
    )
    .expect("runtime startup");
    let metrics = Arc::new(Metrics::default());
    pool_config.warm_spares = 0;
    let pool = Pool::new(pool_config, spawner, clock, metrics.clone());
    (
        Engine::new(rt, pool, consent, engine_config, metrics, Fatal::new()).unwrap(),
        path,
    )
}

#[test]
fn idle_engine_runs_only_startup_and_fallback_passes() {
    let (engine, path) = engine(false);
    let mut passes = 0;
    let clock = engine.inner.rt.config().clock.clone();
    // Advance the clock by the actual timeout requested by the production
    // loop. Several old 200ms intervals fit before the first fallback.
    engine.run_loop(|_, timeout| {
        passes += 1;
        clock.advance(timeout.as_millis() as i64);
        if clock.now_ms() >= 1_200 {
            engine.stop();
        }
    });
    assert_eq!(
        passes, 1,
        "scheduler and retention were serviced only at startup"
    );
    cleanup(engine, path);
}

#[test]
fn idle_passes_do_not_self_wake_or_open_write_transactions() {
    let (engine, path) = engine(false);
    // Startup maintenance is allowed to write and arms the retention timer.
    engine.pass().unwrap();
    let writes = engine.inner.rt.store().write_transactions_for_test();
    for _ in 0..32 {
        let seen = engine.inner.wake.snapshot();
        engine.pass().unwrap();
        assert_eq!(
            engine.inner.wake.snapshot(),
            seen,
            "idle pass self-woke ({} write transactions)",
            engine.inner.rt.store().write_transactions_for_test() - writes
        );
        assert_eq!(
            engine.inner.rt.store().write_transactions_for_test(),
            writes
        );
        assert!(engine.next_wait().unwrap() > Duration::ZERO);
    }
    cleanup(engine, path);
}

#[test]
fn closed_obligations_and_open_cards_do_not_spin_idle_passes() {
    use basal_core::run_records::{Body, CallIdentity, Deferred, Intent};
    let (engine, path) = engine(false);
    let rt = &engine.inner.rt;
    install_flow(rt, "closed");
    rt.config().clock.set(60_000);
    for i in 0..8 {
        let run = rt
            .admit_trigger(
                "closed",
                &format!("trigger-{i}"),
                basal_proto::JsonText::null(),
            )
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        rt.fixture_append(
            &run,
            Body::Intent(Intent {
                call: CallIdentity::new(
                    basal_proto::HostCall {
                        position: 0,
                        kind: basal_proto::CallKind::Op {
                            module: "mock".into(),
                            op: "send".into(),
                        },
                        args: basal_proto::JsonText::null(),
                    },
                    // Plain mutations: a closed run settles queries and keyed
                    // mutations it can never observe, so only these stay
                    // unknown and keep a reconcile card open.
                    basal_core::StoredClass::Mutation,
                ),
                idempotency_key: None,
                frozen_request: basal_proto::JsonText::null(),
                attempts: 1,
                dispatch_count_window: None,
                audit_at: 0,
                reservation: None,
            }),
        )
        .unwrap();
        let body = if i < 6 {
            Body::Deferred(Deferred {
                position: 0,
                retry_not_before: 10,
                cause: "reply_timeout".into(),
                audit_at: 0,
                proven_unsent: false,
                refund_dispatch: false,
                attempt: None,
            })
        } else {
            Body::Unknown {
                position: 0,
                reason: "basal_restarted".into(),
            }
        };
        rt.fixture_append(&run, body).unwrap();
        rt.fixture_close(
            &run,
            basal_core::RunState::Failed,
            None,
            Some(if i < 6 {
                ("deadline", "expired")
            } else {
                ("script", "failed")
            }),
        )
        .unwrap();
    }
    // The first pass durably creates and raises the eight reconcile cards.
    engine.pass().unwrap();
    let inventory: (i64, i64, i64) = rt
        .store()
        .read(|c| {
            Ok((
                c.query_row(
                    "SELECT COUNT(*) FROM obligations WHERE state='open'",
                    [],
                    |r| r.get(0),
                )?,
                c.query_row(
                    "SELECT COUNT(*) FROM obligations WHERE state='unknown'",
                    [],
                    |r| r.get(0),
                )?,
                c.query_row(
                    "SELECT COUNT(*) FROM decision_cards WHERE state='open'",
                    [],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(inventory, (0, 8, 8));
    let writes = rt.store().write_transactions_for_test();
    for _ in 0..32 {
        let seen = engine.inner.wake.snapshot();
        engine.pass().unwrap();
        assert_eq!(
            engine.inner.wake.snapshot(),
            seen,
            "idle pass self-woke ({} write transactions)",
            rt.store().write_transactions_for_test() - writes
        );
        assert_eq!(rt.store().write_transactions_for_test(), writes);
        assert!(rt.next_wake_at(None).unwrap().unwrap() > rt.config().clock.now_ms());
        assert!(engine.next_wait().unwrap() > Duration::ZERO);
    }
    cleanup(engine, path);
}

/// Refuses every card of the flow `refused` and does not answer while down.
#[derive(Default)]
struct FlakyConsent {
    asked: Mutex<Vec<String>>,
    down: std::sync::atomic::AtomicBool,
}
impl Consent for FlakyConsent {
    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        Ok(DecisionPath::Consent("approvals".into()))
    }
    fn raise_decision_on(
        &self,
        _: &DecisionPath,
        card: &basal_host::DecisionCard,
    ) -> Result<String, ConsentError> {
        self.asked.lock().unwrap().push(card.flow_id.clone());
        if self.down.load(Ordering::SeqCst) {
            Err(ConsentError::Unavailable("starting".into()))
        } else if card.flow_id == "refused" {
            Err(ConsentError::Refused("no".into()))
        } else {
            Ok(format!("card-of-{}", card.flow_id))
        }
    }
    fn attach(&self, _: Arc<dyn basal_host::DecisionSink>) {}
}

#[test]
fn cards_wait_out_a_backoff_and_an_idle_contact_loop_only_falls_back() {
    let consent = Arc::new(FlakyConsent::default());
    let (engine, path) = engine_with_consent(
        PoolConfig::new("missing", WorkerLaunch::Plain),
        Arc::new(RefuseOrPanic(false)),
        EngineConfig::default(),
        Arc::new(MockHost::new()),
        Arc::new(NoHooks),
        Config {
            clock: basal_core::Clock::manual(0),
            ..Config::default()
        },
        consent.clone(),
    );
    let round = |retries: &mut CardRetries| {
        engine.contact_pass(retries).unwrap();
        std::mem::take(&mut *consent.asked.lock().unwrap())
    };
    let mut retries = CardRetries::default();
    let idle = EngineConfig::default().pass_interval;
    let store = engine.inner.rt.store();
    let writes = store.write_transactions_for_test();
    let seen = engine.inner.wake.snapshot();
    assert!(round(&mut retries).is_empty());
    assert_eq!(engine.next_contact_wait(&retries).unwrap(), idle);
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(engine.inner.wake.snapshot(), seen);

    store
        .write(|tx| {
            for flow in ["first", "refused", "last"] {
                tx.execute(
                    "INSERT INTO flows(flow_id,created_at,state,disabled_by) VALUES(?1,0,'disabled',?2)",
                    [flow, basal_core::install::RUNTIME_ACTOR],
                )?;
                let card = serde_json::json!({"disabled_at_ms":0,"disabled_reason":"run_limit_saturated",
                    "limit":1,"window_ms":60_000,"saturated_windows":3});
                tx.execute(
                    "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at)
                     VALUES(?1,'reenable',?1,1,1,?2,'open',0)",
                    [flow, &card.to_string()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let due = |retries: &mut CardRetries| {
        for retry in retries.providers.values_mut() {
            retry.due = Instant::now();
        }
        for (_, retry) in retries.refused.values_mut() {
            retry.due = Instant::now();
        }
    };
    consent.down.store(true, Ordering::SeqCst);
    for wait in [1, 2, 4] {
        // One card finds out that the provider is down; the others don't try,
        // and neither does a round that begins before the retry is due.
        assert_eq!(round(&mut retries), ["first"]);
        assert!(round(&mut retries).is_empty());
        let next = engine.next_contact_wait(&retries).unwrap();
        let wait = Duration::from_secs(wait);
        assert!(next <= wait && next > wait / 2, "{next:?}");
        due(&mut retries);
    }
    consent.down.store(false, Ordering::SeqCst);
    // One refused card waits by itself.
    assert_eq!(round(&mut retries), ["first", "refused", "last"]);
    assert!(round(&mut retries).is_empty());
    due(&mut retries);
    assert_eq!(round(&mut retries), ["refused"]);
    store
        .write(|tx| {
            tx.execute(
                "UPDATE decision_cards SET state='stale',answered_at=1 WHERE state='open'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    due(&mut retries);
    assert!(round(&mut retries).is_empty());
    assert_eq!(
        engine.next_contact_wait(&retries).unwrap(),
        idle,
        "a card that is gone must not keep the loop awake"
    );
    cleanup(engine, path);
}

/// The contact loop runs with every work signal, so without a waiting time one
/// such card could write many lines a second.
#[test]
fn an_unreadable_card_waits_like_a_refused_one() {
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    let consent = Arc::new(FlakyConsent::default());
    let (engine, path) = engine_with_consent(
        PoolConfig::new("missing", WorkerLaunch::Plain),
        Arc::new(RefuseOrPanic(false)),
        EngineConfig::default(),
        Arc::new(MockHost::new()),
        Arc::new(NoHooks),
        Config {
            clock: basal_core::Clock::manual(0),
            ..Config::default()
        },
        consent.clone(),
    );
    engine
        .inner
        .rt
        .store()
        .write(|tx| {
            // Whether the call of an ended run is still in doubt is known without
            // reading the card, so the card is due and only fails when it is built.
            tx.execute_batch(
                r#"INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
                     VALUES(1,'flow',1,zeroblob(32),'return 1','{}');
                   INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                     admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,
                     cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
                     VALUES('run','flow',1,1,'t','schedule','{}',0,1,0,'failed',0,'{}',0,0,0,0,1,1,'done',0,0,1);
                   INSERT INTO obligations(run_id,position,state,audit_at,detail)
                     VALUES('run',0,'unknown',0,'{"intent":{"attempts":1}}');
                   INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at)
                     VALUES('unreadable','reconcile','flow',1,'run',0,'call',1,'{}','open',0);"#,
            )?;
            Ok(())
        })
        .unwrap();
    let warnings = || {
        let logs = logs.0.lock().unwrap();
        logs.iter()
            .filter(|(_, fields)| fields.contains("unreadable decision card"))
            .count()
    };
    let mut retries = CardRetries::default();
    for (round, wait) in [(1, 1), (2, 2)] {
        for _ in 0..5 {
            engine.contact_pass(&mut retries).unwrap();
            assert_eq!(warnings(), round);
        }
        let next = engine.next_contact_wait(&retries).unwrap();
        let wait = Duration::from_secs(wait);
        assert!(next <= wait && next > wait / 2, "{next:?}");
        for (_, retry) in retries.refused.values_mut() {
            retry.due = Instant::now();
        }
    }
    assert!(consent.asked.lock().unwrap().is_empty());
    cleanup(engine, path);
}

struct ObserveSpawn(std::sync::mpsc::Sender<()>);
impl Spawn for ObserveSpawn {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        self.0.send(()).unwrap();
        Err(SpawnError::Exec("missing worker".into()))
    }
}

fn install_flow(rt: &Runtime, id: &str) -> basal_core::Installed {
    let installed = rt.install(&request(id)).unwrap();
    rt.approve(id, 1, &installed.code_hash, "operator").unwrap();
    installed
}

fn request(id: &str) -> basal_core::InstallRequest {
    basal_core::InstallRequest {
        script: "return 1;".into(),
        manifest: serde_json::json!({"id":id,"version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Wake test", "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]}}).to_string(),
        author: "SYNAPSE".into(),
        loop_override: false,
    }
}

fn scheduled_request(id: &str) -> basal_core::InstallRequest {
    let mut request = request(id);
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["trigger"] = serde_json::json!({"schedule":{"interval":"1m"}});
    request.manifest = manifest.to_string();
    request
}

/// Wait observers are barriers, not elapsed-time assertions. The fallback is
/// ten minutes, far longer than the unchanged 60s observer hang bound.
fn wake_case(event: impl FnOnce(&Engine), raw_admit: bool) {
    let (started_tx, started) = std::sync::mpsc::channel();
    let (engine, path) = engine_with_spawner(
        Arc::new(ObserveSpawn(started_tx)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..EngineConfig::default()
        },
    );
    install_flow(&engine.inner.rt, "due");
    engine.inner.rt.install(&request("control")).unwrap();
    let (park_tx, park) = std::sync::mpsc::channel();
    let thread_engine = engine.clone();
    let loop_thread = thread::spawn(move || {
        thread_engine.run_loop(|seen, timeout| {
            let _ = park_tx.send(());
            thread_engine.inner.wake.wait(seen, timeout);
        })
    });
    park.recv_timeout(Duration::from_secs(60)).unwrap();
    if raw_admit {
        let rt = &engine.inner.rt;
        rt.fixture_admit_without_wake("due", "raw", basal_proto::JsonText::null())
            .unwrap();
    }
    event(&engine);
    let result = started.recv_timeout(Duration::from_secs(60));
    engine.stop();
    loop_thread.join().unwrap();
    engine.wait_quiet();
    assert!(
        result.is_ok(),
        "the work signal never started the due activation"
    );
    cleanup(engine, path);
}

#[test]
fn admission_wakes_the_sleeping_engine() {
    wake_case(
        |engine| {
            engine
                .inner
                .rt
                .admit_trigger("due", "event", basal_proto::JsonText::null())
                .unwrap();
        },
        false,
    );
}

#[test]
fn a_late_unknown_dispatch_wakes_the_sleeping_engine() {
    use basal_core::{Boundary, Step};
    use basal_host::mock::Fault;
    use basal_testkit::harness::FnHooks;
    use std::sync::mpsc;

    let (sibling_returned, first_may_return) = mpsc::channel();
    let (release_sibling, sibling_may_return) = mpsc::channel();
    let first_may_return = Mutex::new(first_may_return);
    let sibling_may_return = Mutex::new(sibling_may_return);
    let hooks = Arc::new(FnHooks(move |_: &str, boundary: &Boundary| {
        let bound = Duration::from_secs(10);
        match boundary {
            Boundary::DriverDispatched { position: 0 } => {
                first_may_return
                    .lock()
                    .unwrap()
                    .recv_timeout(bound)
                    .unwrap();
            }
            Boundary::DriverDispatched { position: 1 } => {
                sibling_returned.send(()).unwrap();
                sibling_may_return
                    .lock()
                    .unwrap()
                    .recv_timeout(bound)
                    .unwrap();
            }
            _ => {}
        }
        Step::Continue
    }));
    let host = Arc::new(MockHost::new());
    host.inject(
        "mock",
        "post",
        &[Fault {
            proven_unsent: false,
            effect_applied: false,
        }; 2],
    );
    let pool = PoolConfig::new(basal_testkit::channel::worker_binary(), WorkerLaunch::Plain);
    let spawner = Arc::new(crate::pool::ProcessSpawner::new(&pool));
    let (engine, path) = engine_with_host(
        pool,
        spawner,
        EngineConfig::default(),
        host,
        hooks,
        Config {
            clock: basal_core::Clock::manual(0),
            install_gate: basal_core::InstallGate::Off,
            ..Config::default()
        },
    );
    let rt = &engine.inner.rt;
    let mut install = request("late-unknown");
    install.script = "return await Promise.allSettled([ops.call('mock','post',{}), \
                      ops.call('mock','post',{})]);"
        .into();
    let mut manifest: serde_json::Value = serde_json::from_str(&install.manifest).unwrap();
    manifest["ops"] = serde_json::json!([{"module":"mock","op":"post"}]);
    install.manifest = manifest.to_string();
    let installed = rt.install(&install).unwrap();
    rt.approve("late-unknown", 1, &installed.code_hash, "operator")
        .unwrap();
    let run = rt
        .admit_trigger("late-unknown", "event", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    engine.pass().unwrap();
    engine.wait_quiet();
    assert_eq!(
        rt.run(&run).unwrap().state,
        basal_core::RunState::NeedsReconcile
    );

    let raised = || {
        rt.decision_cards()
            .unwrap()
            .into_iter()
            .filter_map(|card| card.raised_revision.and(card.position))
            .collect::<Vec<_>>()
    };
    let mut release_sibling = Some(release_sibling);
    let mut raised_on_next_pass = false;
    engine.run_loop(|seen, timeout| {
        assert!(timeout > Duration::ZERO, "the engine should be idle");
        assert_eq!(
            engine.inner.wake.snapshot(),
            (seen, false),
            "idle pass self-woke"
        );
        if let Some(release) = release_sibling.take() {
            assert_eq!(raised(), [0]);
            release.send(()).unwrap();
            rt.quiesce();
            assert!(rt.unknown_reason(&run, 1).unwrap().is_some());
            // The manual clock never advances. An epoch change makes the
            // production wait return immediately, without a timer firing.
            assert_ne!(
                engine.inner.wake.snapshot(),
                (seen, false),
                "late unknown did not wake the engine"
            );
            engine.inner.wake.wait(seen, timeout);
        } else {
            assert_eq!(raised(), [0, 1]);
            raised_on_next_pass = true;
            engine.stop();
        }
    });
    assert!(raised_on_next_pass);
    cleanup(engine, path);
}

#[test]
fn a_reply_to_a_running_activation_does_not_wake_the_engine() {
    use basal_core::{Boundary, Step};
    use basal_testkit::harness::FnHooks;

    let wake = Arc::new(std::sync::OnceLock::<Arc<Wake>>::new());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hooks = Arc::new(FnHooks({
        let (wake, seen) = (wake.clone(), seen.clone());
        move |_: &str, boundary: &Boundary| {
            // The script makes each call only after it got the last reply.
            if let Boundary::DriverDispatched { position } = boundary {
                let rings = wake.get().unwrap().snapshot().0;
                seen.lock().unwrap().push((*position, rings));
            }
            Step::Continue
        }
    }));
    let pool = PoolConfig::new(basal_testkit::channel::worker_binary(), WorkerLaunch::Plain);
    let spawner = Arc::new(crate::pool::ProcessSpawner::new(&pool));
    let (engine, path) = engine_with_host(
        pool,
        spawner,
        EngineConfig::default(),
        Arc::new(MockHost::new()),
        hooks,
        Config {
            clock: basal_core::Clock::manual(0),
            install_gate: basal_core::InstallGate::Off,
            ..Config::default()
        },
    );
    assert!(wake.set(engine.inner.wake.clone()).is_ok());
    let rt = &engine.inner.rt;
    let mut install = request("three-calls");
    install.script = "for (let i = 0; i < 3; i++) await ops.call('mock','post',{i});".into();
    let mut manifest: serde_json::Value = serde_json::from_str(&install.manifest).unwrap();
    manifest["ops"] = serde_json::json!([{"module":"mock","op":"post"}]);
    install.manifest = manifest.to_string();
    let installed = rt.install(&install).unwrap();
    rt.approve("three-calls", 1, &installed.code_hash, "operator")
        .unwrap();
    let run = rt
        .admit_trigger("three-calls", "event", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    engine.pass().unwrap();
    engine.wait_quiet();
    assert_eq!(rt.run(&run).unwrap().state, basal_core::RunState::Succeeded);
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert!(
        seen.iter().all(|(_, rings)| *rings == seen[0].1),
        "the run goes on by itself: {seen:?}"
    );
    cleanup(engine, path);
}

/// The daemon as the access publisher sees it.
struct Authority {
    refuses: bool,
    synced: std::sync::atomic::AtomicBool,
}

impl Transport for Authority {
    fn catalog(&self) -> Result<serde_json::Value, basal_host::transport::WireError> {
        Ok(serde_json::json!({"modules":[]}))
    }
    fn management(
        &self,
        _: &str,
        _: &str,
        _: serde_json::Value,
    ) -> Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!()
    }
    fn tool(
        &self,
        _: &str,
        _: &str,
        _: serde_json::Value,
        _: &str,
    ) -> Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!()
    }
    fn supports_flow_authority(&self) -> bool {
        true
    }
    fn flow_scope_session(&self) -> Option<basal_host::flow_scope::ScopeSession> {
        Some(basal_host::flow_scope::ScopeSession {
            connection: 1,
            synced: self.synced.load(Ordering::SeqCst),
        })
    }
    fn publish_flow_scopes(
        &self,
        _: basal_host::flow_scope::ScopeSession,
        _: Vec<subc_protocol::scope::ScopeRecord>,
        _: Vec<subc_protocol::scope::ScopeEnd>,
    ) -> Result<Vec<subc_protocol::scope::ScopeRecordResult>, basal_host::transport::WireError>
    {
        if self.refuses {
            return Err(basal_host::transport::WireError::NeverSent("busy".into()));
        }
        self.synced.store(true, Ordering::SeqCst);
        Ok(Vec::new())
    }
}

/// Both sleeps of the access publisher: after a full pass, and after a failed
/// one. The engine's own bell ends neither, and a stop ends both at once.
#[test]
fn the_access_publisher_sleeps_through_the_engine_bell_and_stops_at_once() {
    for refuses in [false, true] {
        let (engine, path) = engine_with_spawner(
            Arc::new(RefuseOrPanic(false)),
            EngineConfig {
                pass_interval: Duration::from_secs(3600),
                ..EngineConfig::default()
            },
        );
        engine.stage_flow_scope_authority(Arc::new(Authority {
            refuses,
            synced: false.into(),
        }));
        let _observer = engine.spawn_loop();
        let rt = engine.inner.rt.clone();
        let asleep = || {
            let changes = rt.store().overview_changes();
            changes.scope_bell().wait_asleep_for_test()
        };
        let limit = asleep().limit.unwrap();
        let expected = if refuses { 30 } else { 3600 };
        assert!(limit > Duration::from_secs(expected - 5), "{limit:?}");
        assert_eq!(rt.flow_scope_passes_for_test(), 1);
        for _ in 0..100 {
            rt.agent_move_changed();
        }
        asleep();
        assert_eq!(rt.flow_scope_passes_for_test(), 1);

        let (stopped, joined) = std::sync::mpsc::channel();
        let stopping = thread::spawn({
            let engine = engine.clone();
            move || {
                engine.join_threads();
                stopped.send(()).unwrap();
            }
        });
        joined
            .recv_timeout(Duration::from_secs(20))
            .expect("a stop must end the publisher's sleep");
        stopping.join().unwrap();
        drop(rt);
        cleanup(engine, path);
    }
}

fn template(rt: &Runtime, mut request: basal_core::InstallRequest) -> String {
    let mut m: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    m["params"] = serde_json::json!({});
    m["template"] = serde_json::json!({"max_per_agent":1,"max_lifetime":"1h"});
    request.manifest = m.to_string();
    rt.register_approved_package_fixture(&request.script, &request.manifest)
        .unwrap();
    rt.catalog().agent_id("BASAL").unwrap().unwrap()
}

#[test]
fn template_instantiation_wakes_sleeping_engine() {
    wake_case(
        |engine| {
            let rt = &engine.inner.rt;
            let agent = template(rt, request("watch"));
            rt.instantiate("watch", 1, &agent, &serde_json::json!({}), "1m")
                .unwrap();
        },
        true,
    );
}

#[test]
fn idle_engine_wakes_at_unscheduled_instance_expiry() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..Default::default()
        },
    );
    let rt = &engine.inner.rt;
    let agent = template(rt, request("watch"));
    rt.instantiate("watch", 1, &agent, &serde_json::json!({}), "1m")
        .unwrap();
    let mut waits = Vec::new();
    engine.run_loop(|_, timeout| {
        waits.push(timeout);
        if waits.len() == 1 {
            rt.config().clock.advance(timeout.as_millis() as i64);
        } else {
            engine.stop();
        }
    });
    assert_eq!(waits[0], Duration::from_secs(60));
    let events = rt.pending_template_events(32).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event_name, "flow_instance_expired");
    cleanup(engine, path);
}

#[test]
fn settled_template_expiry_is_not_rewritten_by_other_due_work() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            // Admit the other schedule without starting an activation thread.
            max_concurrent_activations: 0,
            ..Default::default()
        },
    );
    let rt = &engine.inner.rt;
    let clock = &rt.config().clock;
    let agent = template(rt, scheduled_request("watch"));
    let instance = rt
        .instantiate("watch", 1, &agent, &serde_json::json!({}), "1m")
        .unwrap();
    let flow_id = instance["flow_id"].as_str().unwrap();
    let schedule = || -> (String, i64) {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT state, updated_at FROM schedules WHERE flow_id=?1",
                    [flow_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .unwrap()
    };
    clock.set(instance["expires_at"].as_i64().unwrap());
    engine.pass().unwrap();
    let settled = schedule();
    assert_eq!(settled, ("disabled".into(), clock.now_ms()));

    let installed = rt.install(&scheduled_request("due")).unwrap();
    rt.approve("due", 1, &installed.code_hash, "operator")
        .unwrap();
    clock.advance(60_000);
    assert_eq!(engine.pass().unwrap().admitted.len(), 1);
    assert_eq!(schedule(), settled, "settled expiry was rewritten");

    let writes = rt.store().write_transactions_for_test();
    let wake = engine.inner.wake.snapshot();
    engine.pass().unwrap();
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(engine.inner.wake.snapshot(), wake);
    assert!(engine.next_wait().unwrap() > Duration::ZERO);
    cleanup(engine, path);
}

#[test]
fn install_approval_enable_and_disable_wake_the_engine() {
    wake_case(
        |engine| {
            engine.inner.rt.install(&request("installed")).unwrap();
        },
        true,
    );
    wake_case(
        |engine| {
            let hash = basal_core::ids::code_hash(
                &request("control").script,
                &request("control").manifest,
            );
            engine
                .inner
                .rt
                .approve("control", 1, &hash, "operator")
                .unwrap();
        },
        true,
    );
    wake_case(
        |engine| {
            engine
                .inner
                .rt
                .store()
                .write(|tx| {
                    basal_core::install::disable(
                        tx,
                        "control",
                        &basal_core::Actor::Operator("op".into()),
                        "stop",
                        0,
                    )
                    .map_err(|e| basal_core::CoreError::Invalid(e.to_string()))?;
                    Ok(())
                })
                .unwrap();
            engine.inner.rt.enable_flow("control").unwrap();
        },
        true,
    );
    wake_case(
        |engine| {
            engine
                .inner
                .rt
                .disable_flow("control", &basal_core::Actor::Operator("op".into()), "stop")
                .unwrap();
        },
        true,
    );
}

#[test]
fn a_decision_answer_wakes_the_sleeping_engine() {
    wake_case(
        |engine| {
            let rt = &engine.inner.rt;
            rt.store()
                .write(|tx| {
                    basal_core::install::disable(
                        tx,
                        "control",
                        &basal_core::Actor::Runtime,
                        "run_limit_saturated",
                        0,
                    )
                    .map_err(|e| basal_core::CoreError::Invalid(e.to_string()))?;
                    basal_core::decisions::record_auto_disable(
                        tx,
                        "control",
                        &basal_host::DecisionContext::Reenable {
                            disabled_at_ms: 0,
                            disabled_reason: basal_host::DisabledReason::RunLimitSaturated,
                            limit: 10,
                            window_ms: 60_000,
                            saturated_windows: 3,
                        },
                        0,
                    )
                })
                .unwrap();
            let card = rt.decision_cards().unwrap().pop().unwrap();
            let path = basal_host::MockConsent::path();
            rt.select_decision_path(card.seq, &path, false).unwrap();
            rt.decision_raised(card.seq, card.revision, "answer-id")
                .unwrap();
            rt.answer_decision_on(
                &path,
                &basal_host::DecisionAnswer {
                    grant_context: None,
                    elicitation_id: "answer-id".into(),
                    choice: Some(basal_core::decisions::KEEP.into()),
                    presence_verified: false,
                    dedup_key: Some(card.dedup_key),
                    decision: basal_host::DecisionKind::Reenable,
                    run_id: None,
                    call_key: None,
                    flow_id: "control".into(),
                    version: 1,
                },
            )
            .unwrap();
        },
        true,
    );
}

#[test]
fn a_run_deadline_wakes_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(3600),
            ..EngineConfig::default()
        },
    );
    install_flow(&engine.inner.rt, "deadline");
    let run = engine
        .inner
        .rt
        .admit_trigger("deadline", "trigger", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    engine
        .inner
        .rt
        .fixture_update_state(&run, |state| {
            state.claim = Some(basal_core::run_records::Claim {
                first_claim_ms: 0,
                deadline_at: 600000,
            });
            state.parked = true;
        })
        .unwrap();
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    assert_eq!(clock.now_ms(), 600_000);
    assert_eq!(
        engine.inner.rt.run(&run).unwrap().state,
        basal_core::RunState::Failed
    );
    cleanup(engine, path);
}

#[test]
fn a_schedule_wakes_at_its_due_time_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..EngineConfig::default()
        },
    );
    let installed = engine
        .inner
        .rt
        .install(&scheduled_request("scheduled"))
        .unwrap();
    engine
        .inner
        .rt
        .approve("scheduled", 1, &installed.code_hash, "operator")
        .unwrap();
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    engine.wait_quiet();
    let admitted: Vec<i64> = engine
        .inner
        .rt
        .store()
        .read(|c| {
            Ok(c.prepare("SELECT admitted_at FROM live_runs")
                .unwrap()
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap();
    assert_eq!(admitted, [60_000]);
    cleanup(engine, path);
}

/// A computer that wakes up may have a day of programs to delete. The run that
/// is due then doesn't wait for those commits.
#[test]
fn a_due_run_starts_before_old_programs_are_deleted() {
    use basal_core::codemode::store::{self, NewRun, Status, Terminal};
    let (engine, path) = engine(false);
    let rt = &engine.inner.rt;
    let installed = rt.install(&scheduled_request("scheduled")).unwrap();
    rt.approve("scheduled", 1, &installed.code_hash, "operator")
        .unwrap();
    let digest = "a".repeat(64);
    rt.store()
        .write(|tx| {
            for n in 0..40 {
                let id = format!("old-{n:02}");
                store::insert_run(
                    tx,
                    &NewRun {
                        run_id: &id,
                        agent_id: "agent",
                        program: "return 1;",
                        catalog: "[]",
                        catalog_digest: &digest,
                        description: None,
                        limits: "{}",
                        scope: "{}",
                        deadline_ms: 1,
                        admitted_at: 0,
                    },
                    None,
                )?;
                let ended = Terminal {
                    status: Status::Completed,
                    value: Some("1".into()),
                    value_head: None,
                    error: None,
                    output: String::new(),
                    warnings: "[]".into(),
                };
                store::commit_terminal(tx, &id, &ended, 0)?;
            }
            Ok(())
        })
        .unwrap();
    rt.config().clock.set(25 * 60 * 60 * 1000);
    // This is the part of a pass that comes before the engine starts whatever
    // is startable, so a run in the report started ahead of the deletions.
    let report = engine.advance_flows().unwrap();
    assert!(!report.admitted.is_empty());
    assert!(
        report.started.contains(&report.admitted[0]),
        "started {:?} of {:?}",
        report.started,
        report.admitted
    );
    let left: i64 = rt
        .store()
        .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM codemode_runs", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(left, 0);
    engine.wait_quiet();
    cleanup(engine, path);
}

#[test]
fn retention_wakes_on_its_own_cadence_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(7200),
            ..EngineConfig::default()
        },
    );
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    assert_eq!(clock.now_ms(), 3_600_000);
    // That retention pass moved the next retention time another hour on.
    assert_eq!(engine.inner.rt.next_wake_at(None).unwrap(), Some(7_200_000));
    cleanup(engine, path);
}

struct GateOnly;
impl basal_core::WorkerChannel for GateOnly {
    fn welcome(&self) -> &basal_proto::Welcome {
        panic!("an unanswered gate must not enter the worker")
    }
    fn send(&mut self, _: &basal_proto::ParentMessage) -> Result<(), basal_core::ChannelError> {
        panic!("worker entered")
    }
    fn recv(
        &mut self,
        _: Duration,
    ) -> Result<basal_proto::WorkerMessage, basal_core::ChannelError> {
        panic!("worker entered")
    }
    fn receiver(&mut self) -> Box<dyn basal_core::channel::WorkerReceiver> {
        panic!("worker entered")
    }
    fn kill(&mut self) {}
}

#[test]
fn an_install_gate_retry_wakes_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..EngineConfig::default()
        },
    );
    install_flow(&engine.inner.rt, "gate");
    let run = engine
        .inner
        .rt
        .admit_trigger("gate", "trigger", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    let ActivationEnd::Deferred { retry_in, .. } =
        engine.inner.rt.activate(&run, &mut GateOnly).unwrap()
    else {
        panic!("core is unreachable, so the gate must defer")
    };
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    engine.wait_quiet();
    assert_eq!(clock.now_ms(), retry_in.as_millis() as i64);
    cleanup(engine, path);
}

#[test]
fn a_deferred_call_retry_wakes_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..EngineConfig::default()
        },
    );
    install_flow(&engine.inner.rt, "deferred");
    let run = engine
        .inner
        .rt
        .admit_trigger("deferred", "trigger", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    use basal_core::run_records::{Body, CallIdentity, Deferred};
    let rt = &engine.inner.rt;
    rt.fixture_update_state(&run, |state| {
        state.generation = 1;
        state.claim = Some(basal_core::run_records::Claim {
            first_claim_ms: 0,
            deadline_at: 600_000,
        });
        state.activation_count = 1;
    })
    .unwrap();
    rt.fixture_append(
        &run,
        Body::Issued(CallIdentity::new(
            basal_proto::HostCall {
                position: 0,
                kind: basal_proto::CallKind::Op {
                    module: "mock".into(),
                    op: "send".into(),
                },
                args: basal_proto::JsonText::null(),
            },
            basal_core::StoredClass::KeyedMutation,
        )),
    )
    .unwrap();
    let refusal = basal_host::flow_refusal::FlowRefusal::new(
        basal_host::flow_refusal::RefusalReason::ResourceBusy,
        "mock",
        "send",
    );
    rt.fixture_append(
        &run,
        Body::Deferred(Deferred {
            position: 0,
            retry_not_before: 10_000,
            cause: serde_json::to_string(&refusal).unwrap(),
            audit_at: 0,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        }),
    )
    .unwrap();
    rt.fixture_append(&run, Body::Parked { awaited: vec![0] })
        .unwrap();
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    engine.wait_quiet();
    assert_eq!(clock.now_ms(), 10_000);
    assert_eq!(
        engine.inner.rt.run(&run).unwrap().state,
        basal_core::RunState::Pending
    );
    cleanup(engine, path);
}

#[test]
fn worker_retirement_wakes_before_the_fallback() {
    let config = PoolConfig::new(basal_testkit::channel::worker_binary(), WorkerLaunch::Plain);
    let spawner = Arc::new(crate::pool::ProcessSpawner::new(&config));
    let (engine, path) = engine_with_spawner(
        spawner,
        EngineConfig {
            pass_interval: Duration::from_secs(7200),
            ..EngineConfig::default()
        },
    );
    let worker = engine
        .inner
        .pool
        .acquire(Binding::Flow("idle".into()))
        .unwrap();
    drop(worker);
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    assert_eq!(clock.now_ms(), 600_000);
    assert_eq!(
        engine.inner.metrics.workers_retired.load(Ordering::Relaxed),
        1
    );
    assert_eq!(engine.inner.pool.stats().live, 0);
    cleanup(engine, path);
}

#[test]
fn a_pool_spawn_retry_wakes_before_the_fallback() {
    let (engine, path) = engine_with_spawner(
        Arc::new(RefuseOrPanic(false)),
        EngineConfig {
            pass_interval: Duration::from_secs(600),
            ..EngineConfig::default()
        },
    );
    assert!(
        engine
            .inner
            .pool
            .acquire(Binding::Flow("retry".into()))
            .is_err()
    );
    let clock = engine.inner.rt.config().clock.clone();
    let mut passes = 0;
    engine.run_loop(|_, timeout| {
        passes += 1;
        if passes == 2 {
            engine.stop();
        } else {
            clock.advance(timeout.as_millis() as i64);
        }
    });
    assert_eq!(clock.now_ms(), 250);
    cleanup(engine, path);
}

/// A withdrawal that failed is tried again after a minute, also when the clock
/// was put back by an hour in the meantime.
#[test]
fn a_failed_withdrawal_does_not_wait_as_long_as_the_clock_was_put_back() {
    let consent = Arc::new(MockConsent::new());
    let (engine, path) = engine_with_consent(
        PoolConfig::new("missing", WorkerLaunch::Plain),
        Arc::new(RefuseOrPanic(false)),
        EngineConfig::default(),
        Arc::new(MockHost::new()),
        Arc::new(NoHooks),
        Config {
            clock: basal_core::Clock::manual(3_600_000),
            ..Config::default()
        },
        consent.clone(),
    );
    let rt = &engine.inner.rt;
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO decision_withdrawals(consent_path,elicitation_id) VALUES(?1,'card')",
                [MockConsent::path().key()],
            )?;
            Ok(())
        })
        .unwrap();
    // Fresh retries each time, so that only the wait of this card counts and
    // not the one of its provider.
    let round = || engine.contact_pass(&mut CardRetries::default()).unwrap();
    consent.set_unavailable(true);
    round();
    consent.set_unavailable(false);
    round();
    assert!(consent.withdrawn_decisions().is_empty());

    rt.config().clock.set(0);
    round();
    assert_eq!(consent.withdrawn_decisions(), ["card"]);
    assert!(rt.decision_withdrawals_on().unwrap().is_empty());
    cleanup(engine, path);
}

fn cleanup(engine: Engine, path: std::path::PathBuf) {
    engine.inner.pool.stop();
    // An activation releases its slot before its thread drops the runtime and
    // scheduler store handles. Empty slots are not enough to permit deletion.
    engine.join_threads();
    engine.inner.rt.quiesce();
    drop(engine);
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[test]
fn engine_cleanup_joins_activation_before_removing_its_store() {
    use std::sync::mpsc;

    let (engine, path) = engine(false);
    install_flow(&engine.inner.rt, "cleanup");
    engine
        .inner
        .rt
        .admit_trigger("cleanup", "event", basal_proto::JsonText::null())
        .unwrap();

    let (release, released) = mpsc::channel();
    let released = Mutex::new(released);
    let (parked_tx, parked) = mpsc::channel();
    *engine.inner.activation_exit.lock().unwrap() = Some(Arc::new(move || {
        parked_tx.send(()).unwrap();
        released.lock().unwrap().recv().unwrap();
    }));
    engine.pass().unwrap();
    parked.recv_timeout(Duration::from_secs(60)).unwrap();
    engine.wait_quiet();
    assert_eq!(engine.active_count(), 0);

    #[derive(Debug)]
    enum Event {
        Joining,
        CleanupFinished,
    }
    let (event_tx, events) = mpsc::channel();
    let joining_tx = event_tx.clone();
    *engine.inner.joining.lock().unwrap() = Some(Arc::new(move || {
        joining_tx.send(Event::Joining).unwrap();
    }));
    let retained = Arc::downgrade(&engine.inner);
    let directory = path.parent().unwrap().to_path_buf();
    let cleaning = thread::spawn(move || {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cleanup(engine, path)));
        event_tx.send(Event::CleanupFinished).unwrap();
        result
    });
    let first = events.recv_timeout(Duration::from_secs(60));
    let directory_present_before_release = directory.exists();
    let store_owner_present_before_release = retained.upgrade().is_some();
    // Release the activation even when cleanup failed, so a failed ordering
    // assertion cannot strand the thread that still owns the store.
    release.send(()).unwrap();
    let cleaned = cleaning.join().unwrap();
    assert!(matches!(first, Ok(Event::Joining)), "{first:?}");
    assert!(directory_present_before_release);
    assert!(store_owner_present_before_release);
    assert!(cleaned.is_ok(), "store removal failed after joining");
    assert!(retained.upgrade().is_none());
    assert!(!directory.exists());
}

#[test]
fn a_store_cut_is_a_fault_only_when_the_engine_is_not_stopping() {
    let (stopping, path) = engine(true);
    stopping.stop();
    stopping.after("r", ActivationEnd::Crashed);
    assert!(
        stopping.inner.fatal.get().is_none(),
        "shutdown cuts the store on purpose; the run resumes at the next start"
    );
    cleanup(stopping, path);

    let (running, path) = engine(true);
    running.after("r", ActivationEnd::Crashed);
    assert!(running.inner.fatal.get().is_some());
    cleanup(running, path);
}

#[test]
fn panicking_activation_releases_run_and_flow_slots() {
    let (engine, path) = engine(true);
    engine.active().runs.insert("r".into());
    engine.active().flows.insert("f".into());
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.activate("r".into(), "f".into())
    }));
    assert!(result.is_err(), "control reached the panicking spawner");
    assert_eq!(engine.active_count(), 0);
    assert!(engine.active().flows.is_empty());
    assert!(
        engine.inner.fatal.get().is_some(),
        "a panic may leave the run claimed and must trigger recovery"
    );
    engine.wait_quiet();
    cleanup(engine, path);
}

/// Starts a whole module on a fresh store. Its worker spawner panics when
/// `spawn_panics` is set and refuses otherwise. Returns the store path and the
/// consent adapter, which stays attached.
fn module(spawn_panics: bool) -> (crate::module::Module, std::path::PathBuf, Arc<MockConsent>) {
    use crate::dryrun::DryRunConfig;
    use crate::module::{Hosts, Module, ModuleConfig};

    let (old_engine, path) = engine(false);
    cleanup(old_engine, path.clone());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let consent = Arc::new(MockConsent::new());
    let mut pool = PoolConfig::new("missing", WorkerLaunch::Plain);
    pool.warm_spares = 0;
    let module = Module::start(
        ModuleConfig {
            store_path: path.clone(),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: basal_core::Clock::manual(0),
                install_gate: basal_core::InstallGate::Off,
                ..Config::default()
            },
            pool,
            engine: EngineConfig::default(),
            dry_run: DryRunConfig::new(path.parent().unwrap().join("dry")),
        },
        Hosts {
            transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
            host: Arc::new(MockHost::new()),
            catalog: Arc::new(MockCatalog::standard()),
            consent: consent.clone(),
            hooks: Arc::new(NoHooks),
        },
        Arc::new(RefuseOrPanic(spawn_panics)),
    )
    .unwrap();
    (module, path, consent)
}

#[test]
fn shutdown_cut_run_is_recovered_without_failure_or_rejected_outcome() {
    shutdown_cut_run_is_recovered(drop);
}

/// The same cut, reached the way a daemon connection end reaches it. Under a
/// registration channel the SDK exits the process when `on_connection_end`
/// returns, so that hook alone must leave the same durable state. A planned
/// stop (GOODBYE) is the case serve did not drain before.
#[test]
fn connection_end_drain_leaves_a_cut_run_running_for_recovery() {
    shutdown_cut_run_is_recovered(|module| {
        use subc_client_rs::ModuleHandler;
        let handler = crate::serve::BasalHandler::overview_test(Arc::new(module), Arc::default());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            handler
                .on_connection_end(subc_client_rs::ConnectionEnd::Goodbye)
                .await;
            // The hook alone stopped the module; nothing else has run a
            // shutdown yet when it returns.
            assert_eq!(
                handler.health().await.detail.as_deref(),
                Some("basal is stopping"),
                "on_connection_end must drain before it returns"
            );
            assert!(handler.drain().await, "the drain finished within its limit");
        });
    });
}

/// Cuts a run in the middle of a host call by ending the module with `stop`,
/// then checks the run stays `running` with no failure recorded and no
/// failing-flow notice, and that startup recovery puts it back in line.
fn shutdown_cut_run_is_recovered(stop: impl FnOnce(crate::module::Module) + Send + 'static) {
    use basal_core::{Clock, RunState, Runtime};
    use basal_host::{CallClass, CallRequest, Dispatched, Host, TransportError};
    use std::sync::mpsc;

    struct HeldQuery {
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl Host for HeldQuery {
        fn classify(&self, _: &basal_proto::CallKind) -> CallClass {
            CallClass::Query
        }
        fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
            let _ = self.entered.send(());
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(60));
            Err(TransportError::unsent(
                "daemon connection closed during shutdown",
            ))
        }
        fn now_ms(&self) -> f64 {
            0.0
        }
        fn random(&self) -> f64 {
            0.0
        }
        fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
    }
    fn notices(rt: &Runtime) -> i64 {
        rt.store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM outbox WHERE kind='flow.owner_notice'",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap()
    }

    let dir = basal_testkit::harness::scratch("shutdown-cut-recovery");
    let clock = Clock::manual(0);
    let (called, calls) = mpsc::channel();
    let (answer, answered) = mpsc::channel();
    let host = Arc::new(HeldQuery {
        entered: called,
        release: Mutex::new(answered),
    });
    let mut pool = PoolConfig::new(basal_testkit::channel::worker_binary(), WorkerLaunch::Plain);
    pool.warm_spares = 0;
    // Admission policy is tested separately; this case needs a real child even
    // on a test kernel that provides seccomp but not Landlock.
    pool.landlock = crate::pool::LandlockPolicy::Optional;
    let mut store = None;
    let module = crate::module::Module::start_with_store(
        crate::module::ModuleConfig {
            store_path: dir.join("store.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: clock.clone(),
                install_gate: basal_core::InstallGate::Off,
                max_broken_activations: 1,
                unavailable_retries: 0,
                ..Config::default()
            },
            pool: pool.clone(),
            engine: EngineConfig::default(),
            dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry")),
        },
        crate::module::Hosts {
            host,
            transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
            catalog: Arc::new(MockCatalog::standard()),
            consent: Arc::new(MockConsent::new()),
            hooks: Arc::new(NoHooks),
        },
        Arc::new(crate::pool::ProcessSpawner::new(&pool)),
        |opened, _recovered| {
            store = Some(opened);
            Ok(())
        },
    )
    .unwrap();
    let rt = module.rt.clone();
    let mut request = request("shutdown-cut");
    request.script = "if (trigger && trigger.seed) throw new Error('prior failure'); return await ops.call('mock', 'echo', {n:1});".into();
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["ops"] = serde_json::json!([{"module":"mock", "op":"echo"}]);
    request.manifest = manifest.to_string();
    let installed = rt.install(&request).unwrap();
    rt.approve("shutdown-cut", 1, &installed.code_hash, "operator")
        .unwrap();
    // Two real failure records make an accidental third failure observable both
    // in the streak and in the failing-flow owner-notice threshold.
    for n in 0..2 {
        clock.advance(1);
        let seed = rt
            .admit_trigger(
                "shutdown-cut",
                &format!("seed-{n}"),
                basal_proto::JsonText::new(r#"{"seed":true}"#).unwrap(),
            )
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        let mut worker = module
            .pool
            .acquire(Binding::Flow("shutdown-cut".into()))
            .unwrap();
        assert!(
            matches!(rt.activate(&seed, &mut worker).unwrap(), ActivationEnd::Failed { kind, .. } if kind == "script")
        );
    }
    clock.advance(1);
    let run = rt
        .admit_trigger("shutdown-cut", "cut", basal_proto::JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    let before_notices = notices(&rt);
    assert_eq!(rt.flow_health().unwrap()[0].consecutive_failures, 2);
    module.engine.pass().unwrap();
    calls.recv_timeout(Duration::from_secs(60)).unwrap();
    let before = rt.run(&run).unwrap();
    assert_eq!(before.state, RunState::Running);
    assert_eq!(rt.calls(&run).unwrap().len(), 1);
    assert!(rt.calls(&run).unwrap()[0].outcome.is_none());
    let (joining, joins) = mpsc::channel();
    *module.engine.inner.joining.lock().unwrap() = Some(Arc::new(move || {
        let _ = joining.send(());
    }));
    let shutdown = thread::spawn(move || stop(module));
    // Module shutdown has killed the leased child before joining activations.
    // Only now release the host call and its shutdown-induced RPC error. Host
    // entry, not the timing of the worker's Blocked frame, fixes this cut.
    joins.recv_timeout(Duration::from_secs(60)).unwrap();
    answer.send(()).unwrap();
    shutdown.join().unwrap();

    let cut = rt.run(&run).unwrap();
    assert_eq!(
        cut, before,
        "shutdown must not change the durable run record"
    );
    assert_eq!(
        cut.state,
        RunState::Running,
        "shutdown must leave the durable claim for recovery: {cut:?}"
    );
    assert_eq!(cut.broken, 0);
    assert_eq!(cut.error_kind, None);
    assert_eq!(cut.error_detail, None);
    assert_eq!(cut.ended_at, None);
    assert_eq!(rt.flow_health().unwrap()[0].consecutive_failures, 2);
    assert_eq!(notices(&rt), before_notices);
    assert!(
        rt.calls(&run).unwrap()[0].outcome.is_none(),
        "shutdown must not reject the in-flight query"
    );
    drop(rt);
    let recovered = Runtime::new(
        store.take().unwrap(),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock,
            auto_resume: false,
            install_gate: basal_core::InstallGate::Off,
            ..Config::default()
        },
    )
    .expect("runtime startup");
    assert!(
        recovered.recover().unwrap().is_empty(),
        "construction already recovered the run; repeat recovery is idempotent"
    );
    let pending = recovered.run(&run).unwrap();
    assert_eq!(pending.state, RunState::Pending);
    assert_eq!(pending.error_kind, None);
    assert_eq!(pending.broken, 0);
    assert_eq!(recovered.flow_health().unwrap()[0].consecutive_failures, 2);
    assert_eq!(notices(&recovered), before_notices);
    assert!(recovered.calls(&run).unwrap()[0].outcome.is_none());
    drop(recovered);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn module_drop_joins_activation_after_slot_release() {
    use std::sync::{Barrier, mpsc};

    let (module, path, consent) = module(true);
    install_flow(&module.rt, "cut");
    module
        .rt
        .admit_trigger("cut", "event", basal_proto::JsonText::null())
        .unwrap();

    let release = Arc::new(Barrier::new(2));
    let tail_release = release.clone();
    let (parked_tx, parked) = mpsc::channel();
    *module.engine.inner.activation_exit.lock().unwrap() = Some(Arc::new(move || {
        parked_tx.send(()).unwrap();
        tail_release.wait();
    }));
    module.engine.pass().unwrap();
    parked.recv_timeout(Duration::from_secs(60)).unwrap();
    assert_eq!(module.engine.active_count(), 0);
    assert!(module.fatal.get().unwrap().contains("panicked"));

    #[derive(Debug, PartialEq)]
    enum Event {
        Joining,
        Dropped,
    }
    let (event_tx, events) = mpsc::channel();
    let joining_tx = event_tx.clone();
    *module.engine.inner.joining.lock().unwrap() = Some(Arc::new(move || {
        joining_tx.send(Event::Joining).unwrap();
    }));
    let dropping = thread::spawn(move || {
        drop(module);
        event_tx.send(Event::Dropped).unwrap();
    });
    // With the join removed, Dropped arrives while the activation still owns
    // the engine. Open before releasing that barrier to expose the lease race
    // without depending on the scheduler or an elapsed-time assertion.
    let first = events.recv_timeout(Duration::from_secs(60)).unwrap();
    if first == Event::Joining {
        release.wait();
        assert_eq!(
            events.recv_timeout(Duration::from_secs(60)).unwrap(),
            Event::Dropped
        );
    }
    let reopened = Store::open(&path, Durability::throwaway());
    if first == Event::Dropped {
        release.wait();
    }
    dropping.join().unwrap();
    assert!(
        reopened.is_ok(),
        "drop returned with the storage lease still held: {:?}",
        reopened.err()
    );
    // The consent adapter is deliberately still alive and attached here.
    drop(consent);
    // On Windows an open database blocks deleting its directory.
    drop(reopened);
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// Makes the module's shutdown stall inside the engine's thread join until the
/// returned sender is dropped, and shortens how long drop waits for it.
fn stall_shutdown(module: &mut crate::module::Module) -> std::sync::mpsc::Sender<()> {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    *module.engine.inner.joining.lock().unwrap() = Some(Arc::new(move || {
        let _ = released.lock().unwrap_or_else(|p| p.into_inner()).recv();
    }));
    module.shutdown_grace = Duration::from_millis(100);
    release
}

const UNWINDING_DROP_CHILD: &str =
    "engine::lifecycle_tests::stalled_module_drop_while_unwinding_child";
const UNWINDING_DROP_ENV: &str = "BASAL_STALLED_MODULE_DROP_CHILD";
const UNWINDING_DROP_SURVIVED: &str = "the process survived a stalled module drop while unwinding";

/// Does its work only in the subprocess the next test starts: a panic unwinds
/// past a module whose shutdown stalls, so the module is dropped while the
/// thread is already panicking. A second panic from that drop would abort the
/// process, which only a separate process can observe.
#[test]
fn stalled_module_drop_while_unwinding_child() {
    if std::env::var_os(UNWINDING_DROP_ENV).is_none() {
        return;
    }
    let (mut module, path, consent) = module(false);
    let release = stall_shutdown(&mut module);
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _owned = module;
        panic!("a failure while the module is alive");
    }));
    let payload = unwound.expect_err("the closure panics");
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"a failure while the module is alive"),
        "the original panic must be the one that reaches the caller"
    );
    println!("{UNWINDING_DROP_SURVIVED}");
    drop(release);
    drop(consent);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn a_stalled_module_drop_while_unwinding_does_not_abort_the_process() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", UNWINDING_DROP_CHILD, "--nocapture"])
        .env(UNWINDING_DROP_ENV, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    // The marker also proves the child test ran rather than matching nothing.
    assert!(
        output.status.success() && stdout.contains(UNWINDING_DROP_SURVIVED),
        "child exited with {:?}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_stalled_module_drop_panics_when_not_unwinding() {
    let (mut module, path, consent) = module(false);
    let release = stall_shutdown(&mut module);
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(module)));
    let payload = dropped.expect_err("a stalled shutdown must fail loudly");
    let message = payload
        .downcast_ref::<String>()
        .expect("the stall panic carries a formatted message");
    assert!(
        message.contains("module shutdown did not release its threads"),
        "{message}"
    );
    drop(release);
    drop(consent);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn retirement_watch_resolves_startup_once_then_refreshes_each_notice_and_parks() {
    use basal_host::identity_watch::{Next, Notice, Subscription};
    use basal_host::transport::WireError;
    use serde_json::{Value, json};
    use std::sync::{atomic::AtomicBool, mpsc};
    use tokio::sync::watch;

    struct Registry {
        calls: mpsc::Sender<Value>,
        changed: Arc<AtomicBool>,
    }

    struct Stream {
        notice: Option<Notice>,
        calls: mpsc::Sender<Value>,
        changed: Arc<AtomicBool>,
    }

    impl Subscription for Stream {
        fn next(
            &mut self,
            stop: &mut watch::Receiver<bool>,
            deadline: Option<Instant>,
        ) -> Result<Next, WireError> {
            if let Some(notice) = self.notice.take() {
                if !notice.resync {
                    self.changed.store(true, Ordering::SeqCst);
                }
                return Ok(Next::Notice(notice));
            }
            assert!(
                deadline.is_none(),
                "a caught-up watch has no idle retry deadline"
            );
            self.calls.send(json!("parked")).unwrap();
            if !*stop.borrow() {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(stop.changed())
                    .unwrap();
            }
            Ok(Next::Stop)
        }
    }

    impl Transport for Registry {
        fn catalog(&self) -> Result<Value, WireError> {
            unreachable!()
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            unreachable!()
        }
        fn supports_identity_watch(&self) -> bool {
            true
        }
        fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
            assert_eq!(module, "entorhinal");
            self.calls.send(json!([op, params])).unwrap();
            match op {
                "agent.resolve" if self.changed.load(Ordering::SeqCst) => {
                    Ok(json!({"agent_id":"SYNAPSE","status":"retired","merged_into":null}))
                }
                "agent.resolve" => {
                    Ok(json!({"agent_id":"SYNAPSE","status":"unknown","merged_into":null}))
                }
                "agent.fleet_identity" => Ok(json!({"agents":[]})),
                _ => unreachable!("unexpected identity read {op}"),
            }
        }
        fn open_identity_watch(
            &self,
            token: Option<&str>,
        ) -> Result<Box<dyn Subscription>, WireError> {
            self.calls
                .send(json!([
                    "agent.fleet_identity_watch",
                    identity_watch::params(token)
                ]))
                .unwrap();
            let notice = match token {
                None => Notice {
                    token: "cursor-1".into(),
                    resync: true,
                },
                Some("cursor-1") => Notice {
                    token: "cursor-2".into(),
                    resync: false,
                },
                Some(token) => panic!("unexpected identity token {token}"),
            };
            Ok(Box::new(Stream {
                notice: Some(notice),
                calls: self.calls.clone(),
                changed: self.changed.clone(),
            }))
        }
    }

    let (engine, path) = engine(false);
    install_flow(&engine.inner.rt, "watched-a");
    install_flow(&engine.inner.rt, "watched-b");
    let (calls, observed) = mpsc::channel();
    engine.stage_identity_watch(Arc::new(Registry {
        calls,
        changed: Arc::new(AtomicBool::new(false)),
    }));
    let _observer = engine.spawn_loop();
    for expected in [
        json!(["agent.fleet_identity_watch", {}]),
        json!(["agent.fleet_identity", {}]),
        json!(["agent.resolve", {"agent_id":"SYNAPSE"}]),
        json!(["agent.fleet_identity_watch", {"token":"cursor-1"}]),
        json!(["agent.fleet_identity", {}]),
        json!(["agent.resolve", {"agent_id":"SYNAPSE"}]),
        json!("parked"),
    ] {
        assert_eq!(
            observed.recv_timeout(Duration::from_secs(5)).unwrap(),
            expected
        );
    }
    for id in ["watched-a", "watched-b"] {
        let flow = engine.inner.rt.flow(id).unwrap().unwrap();
        assert_eq!(flow.disabled_reason.as_deref(), Some("agent_retired"));
    }
    let epoch: i64 = engine
        .inner
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT CAST(value AS INTEGER) FROM meta WHERE key='identity_epoch'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(epoch, 2);
    assert!(observed.try_recv().is_err());
    cleanup(engine, path);
}

#[test]
fn install_gate_deferral_logs_info_until_it_lasts_30s() {
    use basal_host::test_support::logs::CapturedLogs;

    fn deferred() -> ActivationEnd {
        ActivationEnd::Deferred {
            detail: "core unreachable".into(),
            retry_in: Duration::from_secs(1),
        }
    }

    let (engine, path) = engine(false);
    let clock = engine.inner.rt.config().clock.clone();
    let logs = CapturedLogs::new();
    engine.after("run-a", deferred());
    clock.advance(1_000);
    engine.after("run-a", deferred());
    clock.advance(28_999);
    engine.after("run-a", deferred());
    clock.advance(1);
    engine.after("run-a", deferred());
    clock.advance(5_000);
    engine.after("run-a", deferred());
    assert!(!engine.inner.gate_defers.lock().unwrap().is_empty());
    engine.after("run-a", ActivationEnd::Succeeded { value: "1".into() });
    assert!(engine.inner.gate_defers.lock().unwrap().is_empty());
    clock.advance(1_000);
    engine.after("run-a", deferred());

    let gate_logs: Vec<_> = logs
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, fields)| fields.contains("checking the install gate again"))
        .cloned()
        .collect();
    let levels: Vec<_> = gate_logs.iter().map(|(level, _)| *level).collect();
    assert_eq!(
        levels,
        [
            tracing::Level::INFO,
            tracing::Level::INFO,
            tracing::Level::INFO,
            tracing::Level::WARN,
            tracing::Level::INFO,
            tracing::Level::INFO,
        ],
        "short waits log at INFO, the 30 s crossing warns once, later retries go back to INFO: {gate_logs:?}"
    );
    let warned = &gate_logs[3].1;
    assert!(
        warned.contains("30s"),
        "the warning names how long the run has waited: {warned}"
    );
    assert!(
        warned.contains("core unreachable"),
        "the warning keeps the deferral detail: {warned}"
    );
    drop(logs);
    cleanup(engine, path);
}
