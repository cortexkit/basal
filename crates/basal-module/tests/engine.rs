//! The engine's loops in-process: bounded activations across flows, a
//! storage error that stops everything, and the production binary's
//! unconfigured host refusing every dispatch as never sent.

mod common;

use std::sync::Arc;
use std::time::Duration;

use basal_core::{Boundary, Clock, Config, Durability, Hooks, NoHooks, RunState, Step};
use basal_host::{MockCatalog, MockConsent};
use basal_module::caller::Caller;
use basal_module::dryrun::DryRunConfig;
use basal_module::engine::EngineConfig;
use basal_module::module::{Hosts, Module, ModuleConfig};
use basal_module::pool::ProcessSpawner;
use basal_module::unconfigured::UnconfiguredHost;
use common::{
    Options, T0, admit, agent, events_manifest, fixture, install_approved, pool_config, scratch,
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
    while rt.calls(&first).expect("calls").is_empty() {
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
