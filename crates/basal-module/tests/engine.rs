//! The engine's loops in-process: bounded activations across flows, a
//! storage error that stops everything, and the production binary's
//! unconfigured host refusing every dispatch as never sent.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use basal_core::{
    Boundary, Clock, Config, Durability, Hooks, InstallRequest, NoHooks, RunState, Step,
};
use basal_host::mock::MockHost;
use basal_host::{
    Consent, ConsentError, DecisionCard, DecisionPath, DecisionSink, MockCatalog, MockConsent,
};
use basal_module::caller::Caller;
use basal_module::dryrun::DryRunConfig;
use basal_module::engine::EngineConfig;
use basal_module::module::{Hosts, Module, ModuleConfig};
use basal_module::pool::ProcessSpawner;
use basal_module::unconfigured::UnconfiguredHost;
use common::{
    Options, T0, admit, agent, events_manifest, fixture, install_approved, pool_config,
    schedule_manifest, scratch,
};
use serde_json::json;

#[test]
fn activations_are_bounded_across_flows() {
    let f = fixture(
        "engine-bound",
        Options {
            max_concurrent: 1,
            ..Options::with_worker()
        },
    );
    let held = install_approved(
        &f,
        &agent("SYNAPSE"),
        "await ops.call('mock', 'echo', { gate: 'hold' }); return 1;",
        &events_manifest("flow-held"),
    );
    let other = install_approved(
        &f,
        &agent("SYNAPSE"),
        "return 2;",
        &events_manifest("flow-other"),
    );
    let first = admit(&f, &held, "h-1");
    let second = admit(&f, &other, "o-1");
    let report = f.module.engine.pass().expect("pass");
    assert_eq!(
        report.started,
        vec![first.clone()],
        "one activation at a time"
    );
    assert!(f.module.engine.wait_active(&first, Duration::from_secs(60)));
    // The first run waits at the gate, inside the host; another pass starts
    // nothing, although the other flow's run could start.
    let report = f.module.engine.pass().expect("pass");
    assert!(report.started.is_empty(), "{report:?}");
    assert_eq!(
        f.module.rt.run(&second).expect("run").state,
        RunState::Pending
    );
    f.mock.open_gate("hold");
    f.module.engine.run_until_idle(50).expect("idle");
    for run in [&first, &second] {
        assert_eq!(
            f.module.rt.run(run).expect("run").state,
            RunState::Succeeded
        );
    }
}

/// The time limit of one activation bounds a worker, not the run. Scripts whose
/// calls together take longer go on in the next activation.
#[test]
fn a_run_outlives_the_time_limit_of_one_activation() {
    let f = fixture(
        "engine-long-run",
        Options {
            activation_deadline: Duration::from_secs(1),
            ..Options::with_worker()
        },
    );
    let flow = install_approved(
        &f,
        &agent("SYNAPSE"),
        "let sum = 0; for (let n = 1; n <= 5; n++) { \
         await ops.call('mock', 'send', { n, delay_ms: 400 }); sum += n; } return sum;",
        &events_manifest("flow-long"),
    );
    let run = admit(&f, &flow, "l-1");
    f.module.engine.run_until_idle(50).expect("idle");
    let done = f.module.rt.run(&run).expect("run");
    assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
    assert_eq!(done.result.as_deref(), Some("15"));
    assert_eq!(done.broken, 0);
    assert!(f.module.rt.activation_count(&run).unwrap() >= 2);
    assert_eq!(f.mock.total_sends(), 5, "each call is sent once");
}

/// Each call here takes longer than an activation may, so each one leaves at
/// least one activation without anything to do. There are more calls than such
/// activations are allowed in a row, but the run gets on after every call.
#[test]
fn slow_calls_do_not_add_up_against_a_run() {
    let f = fixture(
        "engine-slow-calls",
        Options {
            activation_deadline: Duration::from_millis(400),
            ..Options::with_worker()
        },
    );
    let flow = install_approved(
        &f,
        &agent("SYNAPSE"),
        "let sum = 0; for (let n = 1; n <= 5; n++) { \
         await ops.call('mock', 'send', { n, delay_ms: 1000 }); sum += n; } return sum;",
        &events_manifest("flow-slow-calls"),
    );
    let run = admit(&f, &flow, "s-1");
    f.module.engine.spawn_loop();
    let end = f
        .module
        .rt
        .wait_for(&run, Duration::from_secs(60), RunState::is_terminal);
    let done = f.module.rt.run(&run).expect("run");
    assert_eq!(end, Ok(RunState::Succeeded), "{done:#?}");
    assert_eq!(done.result.as_deref(), Some("15"));
    assert_eq!(f.mock.total_sends(), 5, "each call is sent once");
}

/// A call that is still in flight when an activation reaches its time limit
/// belongs to the thread that sent it. The next activation waits for its reply.
#[test]
fn a_call_in_flight_survives_the_time_limit_of_its_activation() {
    // `send` honours idempotency keys and could be repeated; `post` does not,
    // so giving it up would leave its outcome unknown.
    for op in ["send", "post"] {
        let f = fixture(
            "engine-slow-mutation",
            Options {
                activation_deadline: Duration::from_secs(1),
                ..Options::with_worker()
            },
        );
        let mut manifest = events_manifest("flow-slow");
        manifest["ops"] = json!([{ "module": "mock", "op": op }]);
        let flow = install_approved(
            &f,
            &agent("SYNAPSE"),
            &format!("await ops.call('mock', '{op}', {{ gate: 'slow' }}); return 'done';"),
            &manifest,
        );
        let rt = &f.module.rt;
        let limit = Duration::from_secs(60);
        let run = admit(&f, &flow, "s-1");
        f.module.engine.spawn_loop();
        let until = std::time::Instant::now() + limit;
        let mut second = false;
        while !second && std::time::Instant::now() < until {
            second = rt.activation_count(&run).expect("count") >= 2;
            std::thread::sleep(Duration::from_millis(5));
        }
        let state = rt.run(&run).expect("run").state;
        // Open the gate before any assertion, so a failure can still shut down.
        f.mock.open_gate("slow");
        assert!(second, "{op}: the run ended with its first activation");
        assert!(!state.is_terminal(), "{op}: {state:?}");
        assert_eq!(
            rt.wait_for(&run, limit, RunState::is_terminal),
            Ok(RunState::Succeeded),
            "{op}"
        );
        assert_eq!(f.mock.total_sends(), 1, "{op}");
        assert_eq!(f.mock.effects().len(), 1, "{op}");
        let calls = rt.calls(&run).expect("calls");
        assert_eq!((calls.len(), calls[0].attempts), (1, 1), "{op}");
    }
}

/// Takes decision cards for as long as the test lets it.
#[derive(Default)]
struct HangingConsent {
    asked: Mutex<usize>,
    changed: Condvar,
    answers: AtomicBool,
}

impl HangingConsent {
    fn wait_asked(&self, limit: Duration) -> usize {
        let asked = self.asked.lock().unwrap();
        *self
            .changed
            .wait_timeout_while(asked, limit, |asked| *asked == 0)
            .unwrap()
            .0
    }
    fn answer(&self) {
        self.answers.store(true, Ordering::SeqCst);
        self.changed.notify_all();
    }
}

impl Consent for HangingConsent {
    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        Ok(DecisionPath::Consent("approvals".into()))
    }
    fn raise_decision_on(
        &self,
        _: &DecisionPath,
        card: &DecisionCard,
    ) -> Result<String, ConsentError> {
        let mut asked = self.asked.lock().unwrap();
        *asked += 1;
        self.changed.notify_all();
        while !self.answers.load(Ordering::SeqCst) {
            // The answer's signal can come between the check and the wait.
            let poll = Duration::from_millis(20);
            asked = self.changed.wait_timeout(asked, poll).unwrap().0;
        }
        Ok(format!("card-of-{}", card.flow_id))
    }
    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

/// Approvals can take half a minute for each card when it hangs.
#[test]
fn a_consent_provider_that_hangs_delays_no_schedule_and_no_run() {
    let consent = Arc::new(HangingConsent::default());
    let f = fixture(
        "engine-hanging-consent",
        Options {
            hosts: Some(Hosts {
                transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                host: Arc::new(MockHost::new()),
                catalog: Arc::new(MockCatalog::standard()),
                consent: consent.clone(),
                hooks: Arc::new(NoHooks),
            }),
            ..Options::with_worker()
        },
    );
    let rt = &f.module.rt;
    rt.store()
        .write(|tx| {
            // Two flows that were switched off wait for the operator's answer.
            for flow in ["paused-a", "paused-b"] {
                tx.execute(
                    "INSERT INTO flows(flow_id,created_at,state,disabled_by) VALUES(?1,0,'disabled',?2)",
                    [flow, basal_core::install::RUNTIME_ACTOR],
                )?;
                let card = json!({"disabled_at_ms":0,"disabled_reason":"run_limit_saturated",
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
    let installed = rt
        .install(&InstallRequest {
            script: "return 1;".into(),
            manifest: schedule_manifest("flow-timed", json!({ "interval": "1m" })).to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .expect("install");
    rt.approve("flow-timed", 1, &installed.code_hash, "test")
        .expect("approve");
    let limit = Duration::from_secs(60);
    f.clock.advance(60_000);
    f.module.engine.spawn_loop();
    let asked = consent.wait_asked(limit);
    let until = std::time::Instant::now() + limit;
    let mut finished = false;
    while !finished && std::time::Instant::now() < until {
        finished = rt
            .runs_for_flow("flow-timed")
            .expect("runs")
            .iter()
            .any(|run| run.state == RunState::Succeeded);
        std::thread::sleep(Duration::from_millis(5));
    }
    // Stop while the call is in flight. It returns, but the second card must
    // not be sent any more, and the stop is no failure.
    f.module.engine.stop();
    consent.answer();
    assert!(finished, "the schedule waited for the consent provider");
    assert_eq!(asked, 1);
    let fatal = f.module.fatal.clone();
    drop(f);
    assert_eq!(*consent.asked.lock().unwrap(), 1);
    assert_eq!(fatal.get(), None);
}

/// A call can hang far past its run's deadline, for example a file read on a
/// network share that is gone. With room for one activation at a time, the other
/// flow can run only once the hanging run's activation has ended.
#[test]
fn a_hanging_call_holds_up_only_its_own_flow() {
    let f = fixture(
        "engine-hanging-call",
        Options {
            max_concurrent: 1,
            ..Options::with_worker()
        },
    );
    let hanging = install_approved(
        &f,
        &agent("SYNAPSE"),
        "await ops.call('mock', 'echo', { gate: 'hang' }); return 1;",
        &events_manifest("flow-hanging"),
    );
    let other = install_approved(
        &f,
        &agent("SYNAPSE"),
        "return 2;",
        &events_manifest("flow-other"),
    );
    let rt = &f.module.rt;
    let limit = Duration::from_secs(60);
    let first = admit(&f, &hanging, "h-1");
    f.module.engine.spawn_loop();
    let until = std::time::Instant::now() + limit;
    // A call that has not reached the host when the deadline passes is never
    // sent, and its run ends at once.
    while !f.mock.gate_reached("hang") {
        assert!(std::time::Instant::now() < until, "the call never started");
        std::thread::sleep(Duration::from_millis(5));
    }

    f.clock
        .advance(rt.config().limits.default_deadline.as_millis() as i64);
    let second = admit(&f, &other, "o-1");
    let after_deadline = rt.wait_for(&second, limit, RunState::is_terminal);
    let hanging_state = rt.run(&first).expect("run").state;
    // A third run needs another pass of the loop, while the call still hangs.
    let third = admit(&f, &other, "o-2");
    let next_pass = rt.wait_for(&third, limit, RunState::is_terminal);
    // Open the gate before any assertion, so a failure can still shut down.
    f.mock.open_gate("hang");
    assert_eq!(after_deadline, Ok(RunState::Succeeded));
    assert_eq!(next_pass, Ok(RunState::Succeeded));
    assert!(!hanging_state.is_terminal(), "{hanging_state:?}");

    assert_eq!(
        rt.wait_for(&first, limit, RunState::is_terminal),
        Ok(RunState::Failed)
    );
    let run = rt.run(&first).expect("run");
    assert_eq!(run.error_kind.as_deref(), Some("deadline"));
    let failed_closes: i64 = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM audit WHERE action='run.deadline_close_failed'",
                [],
                |r| r.get(0),
            )?)
        })
        .expect("audit");
    assert_eq!(failed_closes, 0);
    assert!(f.module.fatal.get().is_none());
}

/// Cuts the store (a storage failure) when a run's second call commits.
struct CutAtSecondCall;

impl Hooks for CutAtSecondCall {
    fn at(&self, _run_id: &str, boundary: &Boundary) -> Step {
        if *boundary == (Boundary::DriverSynced { position: 1 }) {
            Step::Crash
        } else {
            Step::Continue
        }
    }
}

#[test]
fn a_storage_error_stops_the_engine_and_raises_the_fatal_latch() {
    let f = fixture(
        "engine-fatal",
        Options {
            hooks: Arc::new(CutAtSecondCall),
            ..Options::with_worker()
        },
    );
    let flow = install_approved(
        &f,
        &agent("SYNAPSE"),
        "await ops.call('mock', 'echo', { n: 1 }); await ops.call('mock', 'echo', { n: 2 }); return 1;",
        &events_manifest("flow-cut"),
    );
    admit(&f, &flow, "c-1");
    let err = f
        .module
        .engine
        .run_until_idle(50)
        .expect_err("the engine stops");
    assert!(f.module.fatal.get().is_some(), "{err}");
    // The latch stays raised: no further pass runs.
    assert!(f.module.engine.pass().is_err());
}

#[test]
fn the_unconfigured_host_refuses_every_dispatch_as_never_sent() {
    let dir = scratch("engine-unconfigured");
    let clock = Clock::manual(T0);
    let o = Options::with_worker();
    let pool = pool_config(&o);
    let consent = MockConsent::new();
    let module = Module::start(
        ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock,
                install_gate: basal_core::InstallGate::Off,
                ..Config::default()
            },
            pool: pool.clone(),
            engine: EngineConfig::default(),
            dry_run: DryRunConfig::new(dir.join("dry-run")),
        },
        Hosts {
            transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
            host: Arc::new(UnconfiguredHost::new()),
            // The mock catalog, so the flow can be installed at all.
            catalog: Arc::new(MockCatalog::standard()),
            consent: Arc::new(consent.clone()),
            hooks: Arc::new(NoHooks),
        },
        Arc::new(ProcessSpawner::new(&pool)),
    )
    .expect("start");
    let reply = module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({
                "script": "return await ops.call('mock', 'send', { n: 1 }).catch((e) => e.data.code);",
                "manifest": events_manifest("flow-nowhere").to_string(),
                "author": "SYNAPSE",
            }),
        )
        .expect("install");
    let card = reply["card_id"].as_str().expect("card");
    assert!(consent.decide(card, basal_host::CardDecision::Approve, "operator"));
    let run = module
        .rt
        .admit_trigger("flow-nowhere", "n-1", basal_proto::JsonText::null())
        .expect("admit")
        .run_id()
        .expect("admitted")
        .to_owned();
    module.rt.retain_detail_for_test().unwrap();
    for _ in 0..=module.rt.config().unavailable_retries {
        module.engine.run_until_idle(50).expect("idle");
        if module.rt.run(&run).unwrap().state.is_terminal() {
            break;
        }
        let deferred = module.rt.fixture_deferral(&run, 0).unwrap();
        assert!(
            !deferred.refund_dispatch,
            "this is a transport retry, not a policy hold"
        );
        module.rt.config().clock.set(deferred.retry_not_before);
    }
    let done = module.rt.run(&run).expect("run");
    // A mutation that cannot be proven unsent would stop in
    // needs_reconcile; this one is proven unsent, so the script sees a
    // journaled rejection and the run completes.
    assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
    assert_eq!(done.result.as_deref(), Some("\"unavailable\""));
    let calls = module.rt.calls(&run).expect("calls");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].dispatch, basal_core::DispatchState::Sent);
    module.pool.stop();
    drop(module);
    std::fs::remove_dir_all(&dir).expect("remove store after module shutdown");
}
