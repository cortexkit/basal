use std::{path::Path, sync::mpsc};

use basal_core::{Clock, Config, Durability, NoHooks, install::InstallRequest, residence_epoch};
use basal_host::{
    MockCatalog, MockConsent, mock::MockHost, residence::Subscription, transport::WireError,
};
use serde_json::{Value, json};
use tokio::sync::mpsc as async_mpsc;

use super::*;
use crate::{
    module::{Hosts, Module, ModuleConfig},
    pool::{PoolConfig, ProcessSpawner},
    process::WorkerLaunch,
    unconfigured::UnconfiguredTransport,
};

const NOW: i64 = 20_000;
const LIMIT: Duration = Duration::from_secs(8);

type Answer = std::result::Result<Value, WireError>;
type Notice = std::result::Result<Next, WireError>;

#[derive(Debug)]
enum Event {
    Open(async_mpsc::UnboundedSender<Notice>),
    Call(Value, mpsc::Sender<Answer>),
    Sleeping,
}

struct Script {
    events: mpsc::Sender<Event>,
    runtime: Handle,
}

struct Stream {
    events: mpsc::Sender<Event>,
    notices: async_mpsc::UnboundedReceiver<Notice>,
    runtime: Handle,
}

impl Transport for Script {
    fn catalog(&self) -> Answer {
        UnconfiguredTransport.catalog()
    }

    fn management(&self, module: &str, op: &str, args: Value) -> Answer {
        assert_ne!(op, "agent.where_many", "residence reads must be bounded");
        UnconfiguredTransport.management(module, op, args)
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        args: Value,
        timeout: Duration,
    ) -> Answer {
        if op != "agent.where_many" {
            return self.management(module, op, args);
        }
        assert_eq!(module, "entorhinal");
        assert!(!timeout.is_zero() && timeout <= Duration::from_secs(5));
        let (send, receive) = mpsc::channel();
        self.events.send(Event::Call(args, send)).unwrap();
        receive
            .recv_timeout(timeout)
            .unwrap_or_else(|_| Err(timed_out()))
    }

    fn tool(&self, scope: &str, name: &str, args: Value, key: &str) -> Answer {
        UnconfiguredTransport.tool(scope, name, args, key)
    }

    fn open_residence_watch(&self) -> std::result::Result<Box<dyn Subscription>, WireError> {
        let (send, notices) = async_mpsc::unbounded_channel();
        send.send(Ok(Next::Resync)).unwrap();
        self.events.send(Event::Open(send)).unwrap();
        Ok(Box::new(Stream {
            events: self.events.clone(),
            notices,
            runtime: self.runtime.clone(),
        }))
    }
}

impl Subscription for Stream {
    fn next(&mut self, control: &mut watch::Receiver<bool>, deadline: Option<Instant>) -> Notice {
        if deadline.is_none() && !control.has_changed().unwrap_or(true) {
            self.events.send(Event::Sleeping).unwrap();
        }
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                changed = control.changed() => Ok(if changed.is_err() || *control.borrow() { Next::Stop } else { Next::Wake }),
                notice = self.notices.recv() => notice.unwrap_or_else(|| Err(disconnected())),
                () = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at.into()).await,
                        None => std::future::pending().await,
                    }
                } => Ok(Next::Deadline),
            }
        })
    }
}

fn timed_out() -> WireError {
    WireError::TimedOut("scripted timeout".into())
}

fn disconnected() -> WireError {
    WireError::NeverSent("scripted watch disconnect".into())
}

fn open_module(path: &Path, script: Arc<Script>, catalog: Arc<MockCatalog>) -> Module {
    let mut pool = PoolConfig::new(path.join("unused"), WorkerLaunch::Plain);
    pool.warm_spares = 0;
    let spawner = Arc::new(ProcessSpawner::new(&pool));
    Module::start(
        ModuleConfig {
            store_path: path.join("store.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: Clock::manual(NOW),
                ..Config::default()
            },
            pool,
            engine: Default::default(),
            dry_run: crate::dryrun::DryRunConfig::new(path.join("dry-run")),
        },
        Hosts {
            host: Arc::new(MockHost::new()),
            transport: script,
            catalog,
            consent: Arc::new(MockConsent::new()),
            hooks: Arc::new(NoHooks),
        },
        spawner,
    )
    .unwrap()
}

fn open(events: &mpsc::Receiver<Event>) -> async_mpsc::UnboundedSender<Notice> {
    let Event::Open(notices) = events.recv_timeout(LIMIT).unwrap() else {
        panic!("expected a watch open")
    };
    notices
}

fn call(events: &mpsc::Receiver<Event>, ids: &[&str]) -> mpsc::Sender<Answer> {
    let event = events.recv_timeout(LIMIT).unwrap();
    let Event::Call(request, reply) = event else {
        panic!("expected a residence read for {ids:?}, got {event:?}")
    };
    assert_eq!(request, json!({"agentIds": ids}));
    reply
}

fn sleeping(events: &mpsc::Receiver<Event>) {
    assert!(matches!(
        events.recv_timeout(LIMIT).unwrap(),
        Event::Sleeping
    ));
}

fn reply(answer: mpsc::Sender<Answer>, rows: Vec<Value>) {
    answer.send(Ok(json!({"agents":rows}))).unwrap();
}

fn row(id: &str, status: &str, epoch: u64) -> Value {
    json!({"agent_id":id,"status":status,"epoch":epoch,"holder":null,"cut_id":null,"known":true,"stale":false})
}

fn install(rt: &Runtime, agent: &str, flow: &str) -> [u8; 32] {
    rt.install(&InstallRequest {
        script: "return 1;".into(),
        manifest: json!({"id":flow,"version":1,"purpose":"Test residence reads","explanation":"An automation for testing residence.","trigger":{"schedule":{"interval":"1h"}}}).to_string(),
        author: agent.into(),
        loop_override: false,
    }).unwrap().code_hash
}

fn saved(rt: &Runtime, agent: &str) -> Option<u64> {
    rt.store()
        .read(|c| Ok(residence_epoch::read(c, agent)?.map(|s| s.epoch)))
        .unwrap()
}

fn status(rt: &Runtime, flow: &str) -> (String, Option<String>) {
    rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,disabled_reason FROM flows WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap()
}

#[test]
fn residence_reader_reads_members_and_owes_entries_even_during_a_call() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (send, events) = mpsc::channel();
    let script = Arc::new(Script {
        events: send,
        runtime: runtime.handle().clone(),
    });
    let path = tempfile::tempdir().unwrap();
    let catalog = Arc::new(MockCatalog::standard());
    for n in 0..1000 {
        let id = format!("agent-{n:04}");
        catalog.add_named_agent(&id, &id);
    }
    let module = open_module(path.path(), script.clone(), catalog);
    assert!(!module.rt.store().opened_after_restore_release());
    for (id, flow) in [
        ("agent-0001", "one"),
        ("agent-0002", "two"),
        ("agent-0003", "three"),
    ] {
        install(&module.rt, id, flow);
    }
    module.rt.store().write(|tx| {
        tx.execute_batch("INSERT INTO flows(flow_id,owner,state,disabled_by,removed,removed_by,created_at)
            VALUES ('tombstone','agent-0004','disabled','move',1,'moved:Pine',1),('local','local:author','enabled',NULL,0,NULL,1),
            ('retired','agent-0005','disabled','core',0,NULL,1);
            INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms) VALUES ('agent-0005','retired',1);
            INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('agent-0004','moved','release','Pine',1);")?;
        residence_epoch::record(tx, "agent-0006", 1)?;
        Ok(())
    }).unwrap();
    assert!(matches!(
        events.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));

    module
        .engine
        .start_residence_reader(script, &module.agent_data, runtime.handle().clone());
    let watch = open(&events);
    let initial = call(
        &events,
        &["agent-0001", "agent-0002", "agent-0003", "agent-0004"],
    );
    install(&module.rt, "agent-0006", "six");
    assert_eq!(saved(&module.rt, "agent-0006"), None);
    reply(initial, vec![]);
    reply(
        call(&events, &["agent-0006"]),
        vec![row("agent-0006", "held_here", 9)],
    );
    sleeping(&events);
    assert_eq!(saved(&module.rt, "agent-0006"), Some(9));

    install(&module.rt, "agent-0006", "six-more");
    assert!(matches!(
        events.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(module.rt.uninstall_flow("six").unwrap());
    assert!(module.rt.uninstall_flow("six-more").unwrap());
    install(&module.rt, "agent-0006", "six-again");
    assert_eq!(saved(&module.rt, "agent-0006"), None);
    reply(
        call(&events, &["agent-0006"]),
        vec![row("agent-0006", "held_here", 20)],
    );
    sleeping(&events);
    assert_eq!(saved(&module.rt, "agent-0006"), Some(20));
    assert_ne!(
        status(&module.rt, "six-again").1.as_deref(),
        Some("returned_without_data")
    );

    let rt = &module.rt;
    let package = "residence-catalog";
    let agent = "agent-0007";
    let root = rt
        .prepare_catalog_root(basal_core::catalog_consumer::Root {
            item_id: "residence-item".into(),
            incarnation: "fixture".into(),
            catalog_semver: "1.0.0".into(),
            archive_sha256: "00".repeat(32),
            package: package.into(),
            version: 1,
            script: "return 1;".into(),
            manifest: json!({"id":package,"version":1,"purpose":"Test a Catalog intent",
            "explanation":"The residence reader sees a copy before it has a flow row.",
            "trigger":{"schedule":{"interval":"1h"}},"status":[agent]})
            .to_string(),
        })
        .unwrap();
    rt.commit_catalog_generation(
        rt.catalog_progress().unwrap().committed,
        "residence-generation",
        &[root],
        &[],
    )
    .unwrap();
    rt.store()
        .write(|tx| residence_epoch::record(tx, agent, 1))
        .unwrap();
    let ensured = rt
        .ensure_catalog_instance(
            basal_core::packages::PackageReconciler::Core,
            package,
            agent,
            1,
            Default::default(),
        )
        .unwrap();
    assert_eq!(ensured["state"], "pending");
    assert!(
        rt.flow(ensured["flow_id"].as_str().unwrap())
            .unwrap()
            .is_none()
    );
    assert_eq!(saved(rt, agent), None);
    reply(call(&events, &[agent]), vec![row(agent, "held_here", 9)]);
    sleeping(&events);
    assert_eq!(saved(rt, agent), Some(9));

    drop(module);
    assert!(watch.is_closed(), "module joined the sleeping worker");
}

#[test]
fn residence_reader_retries_only_the_failed_batch_without_a_notice() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (send, events) = mpsc::channel();
    let script = Arc::new(Script {
        events: send,
        runtime: runtime.handle().clone(),
    });
    let path = tempfile::tempdir().unwrap();
    let module = open_module(
        path.path(),
        script.clone(),
        Arc::new(MockCatalog::standard()),
    );
    let ids: Vec<_> = (0..65).map(|id| format!("agent-{id:02}")).collect();
    module
        .rt
        .store()
        .write(|tx| {
            for id in &ids {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,state,created_at) VALUES (?1,?1,'enabled',1)",
                    [id],
                )?;
            }
            Ok(())
        })
        .unwrap();
    module
        .engine
        .start_residence_reader(script, &module.agent_data, runtime.handle().clone());
    let watch = open(&events);
    let first = &ids[..64].iter().map(String::as_str).collect::<Vec<_>>();
    call(&events, first).send(Err(timed_out())).unwrap();
    let mut stale = row("agent-64", "held_elsewhere", 2);
    stale["stale"] = json!(true);
    reply(call(&events, &["agent-64"]), vec![stale]);
    reply(
        call(&events, first),
        vec![row("agent-00", "held_elsewhere", 2)],
    );
    sleeping(&events);
    module
        .rt
        .store()
        .read(|c| {
            assert!(basal_core::agent_move::hold(c, "agent-00")?.is_some());
            assert!(basal_core::agent_move::hold(c, "agent-64")?.is_none());
            Ok(())
        })
        .unwrap();
    watch.send(Err(disconnected())).unwrap();
    let _next_watch = open(&events);
    reply(call(&events, first), vec![]);
    reply(call(&events, &["agent-64"]), vec![]);
    sleeping(&events);
}

#[test]
fn residence_reader_distinguishes_a_round_trip_from_reclaims_after_restart() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (departure, reclaim, restart, pause) in [
        (true, false, false, true),
        (false, false, false, true),
        (false, false, true, true),
        (false, true, true, false),
    ] {
        let (send, events) = mpsc::channel();
        let script = Arc::new(Script {
            events: send,
            runtime: runtime.handle().clone(),
        });
        let path = tempfile::tempdir().unwrap();
        let catalog = Arc::new(MockCatalog::standard());
        let agent = "agent-round-trip";
        catalog.add_agent(agent);
        let mut module = open_module(path.path(), script.clone(), catalog.clone());
        let hash = install(&module.rt, agent, "there-and-back");
        module
            .rt
            .approve("there-and-back", 1, &hash, "synthetic-card")
            .unwrap();
        module.engine.start_residence_reader(
            script.clone(),
            &module.agent_data,
            runtime.handle().clone(),
        );
        let mut watch = open(&events);
        reply(call(&events, &[agent]), vec![row(agent, "held_here", 1)]);
        sleeping(&events);
        if departure || reclaim {
            watch.send(Ok(Next::Resync)).unwrap();
            let status = if departure {
                "held_elsewhere"
            } else {
                "held_here"
            };
            reply(call(&events, &[agent]), vec![row(agent, status, 2)]);
            sleeping(&events);
        }
        if restart {
            drop(module);
            module = open_module(path.path(), script.clone(), catalog);
            module.engine.start_residence_reader(
                script,
                &module.agent_data,
                runtime.handle().clone(),
            );
            watch = open(&events);
        } else {
            watch.send(Ok(Next::Resync)).unwrap();
        }
        reply(call(&events, &[agent]), vec![row(agent, "held_here", 3)]);
        sleeping(&events);
        assert_eq!(saved(&module.rt, agent), Some(3));
        assert_eq!(
            status(&module.rt, "there-and-back").1.as_deref(),
            pause.then_some("returned_without_data")
        );
        drop(module);
        assert!(watch.is_closed());
    }
}

#[test]
fn residence_reader_discards_in_flight_departure_after_activate_and_ignores_removed_owner() {
    use basal_core::agent_move::{self, Cut};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (send, events) = mpsc::channel();
    let script = Arc::new(Script {
        events: send,
        runtime: runtime.handle().clone(),
    });
    let path = tempfile::tempdir().unwrap();
    let module = open_module(
        path.path(),
        script.clone(),
        Arc::new(MockCatalog::standard()),
    );
    let rt = &module.rt;
    let mut cut = Cut {
        cut_id: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
        agent: Some("agent-a".into()),
        side: "receiver".into(),
        step: "imported".into(),
        refs: json!([]),
        session_ref: None,
        end_offset: None,
        digest: None,
        fingerprint: None,
        dropped: None,
    };
    let archive_cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,state,created_at)
            VALUES ('archived-flow','agent-a','enabled',1),('about-to-go','agent-b','enabled',1);",
            )?;
            agent_move::archive(tx, "agent-a", archive_cut, "archive", NOW)?;
            agent_move::save_cut(tx, &cut, NOW)
        })
        .unwrap();
    module
        .engine
        .start_residence_reader(script, &module.agent_data, runtime.handle().clone());
    let watch = open(&events);
    let mut here = row("agent-a", "held_here", 10);
    here["cut_id"] = json!(cut.cut_id);
    reply(call(&events, &["agent-a", "agent-b"]), vec![here.clone()]);
    sleeping(&events);
    assert_eq!(saved(rt, "agent-a"), None, "import alone is not activation");

    watch.send(Ok(Next::Resync)).unwrap();
    let old = call(&events, &["agent-a", "agent-b"]);
    rt.uninstall_flow("about-to-go").unwrap();
    rt.store()
        .write(|tx| {
            assert!(agent_move::reopen(tx, "agent-a", archive_cut, NOW)?);
            cut.step = "activated".into();
            agent_move::save_cut(tx, &cut, NOW)
        })
        .unwrap();
    reply(
        old,
        vec![
            row("agent-a", "held_elsewhere", 9),
            row("agent-b", "held_elsewhere", 2),
        ],
    );
    let fresh = call(&events, &["agent-a"]);
    rt.store()
        .read(|c| {
            assert!(agent_move::hold(c, "agent-a")?.is_none());
            assert!(agent_move::hold(c, "agent-b")?.is_none());
            Ok(())
        })
        .unwrap();
    reply(fresh, vec![here]);
    sleeping(&events);
    assert_eq!(saved(rt, "agent-a"), Some(10));
    watch.send(Ok(Next::Resync)).unwrap();
    reply(
        call(&events, &["agent-a"]),
        vec![row("agent-a", "held_here", 11)],
    );
    sleeping(&events);
    assert_eq!(status(rt, "archived-flow"), ("enabled".into(), None));
}

#[test]
fn residence_reader_reopens_only_the_watch_after_an_unsupported_read() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (send, events) = mpsc::channel();
    let script = Arc::new(Script {
        events: send,
        runtime: runtime.handle().clone(),
    });
    let path = tempfile::tempdir().unwrap();
    let module = open_module(
        path.path(),
        script.clone(),
        Arc::new(MockCatalog::standard()),
    );
    install(&module.rt, "agent-member", "member");
    module
        .engine
        .start_residence_reader(script, &module.agent_data, runtime.handle().clone());
    let first = open(&events);
    call(&events, &["agent-member"])
        .send(Err(WireError::Refused {
            code: "unknown_op".into(),
            message: "not implemented".into(),
        }))
        .unwrap();
    let second = open(&events);
    assert!(first.is_closed());
    sleeping(&events);
    second.send(Ok(Next::Resync)).unwrap();
    sleeping(&events);
    assert_eq!(saved(&module.rt, "agent-member"), None);
}

#[test]
fn residence_reader_retries_after_the_home_wait_clears_during_a_call() {
    use super::super::restored_homes::tests::{engine, released};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (send, events) = mpsc::channel();
    let script = Arc::new(Script {
        events: send,
        runtime: runtime.handle().clone(),
    });
    let path = tempfile::tempdir().unwrap();
    let agent = "agent-restored";
    let rt = released(&path.path().join("store.db"), &[agent.into()]);
    let engine = engine(rt.clone());
    let agent_data = AgentData::new(
        Arc::new(basal_host::door::TransportDoor(script.clone())),
        script.clone(),
        path.path().join("agent-move"),
    );
    engine.start_residence_reader(script.clone(), &agent_data, runtime.handle().clone());
    let watch = open(&events);
    reply(call(&events, &[agent]), vec![row(agent, "held_here", 9)]);
    sleeping(&events);
    assert_eq!(saved(&rt, agent), None);

    watch.send(Ok(Next::Resync)).unwrap();
    let in_flight = call(&events, &[agent]);
    std::thread::scope(|scope| {
        let refresh = scope.spawn(|| {
            rt.refresh_restored_homes(script.as_ref(), Instant::now() + CALL_BUDGET, None)
        });
        reply(call(&events, &[agent]), vec![row(agent, "held_here", 10)]);
        assert!(matches!(
            refresh.join().unwrap().unwrap(),
            basal_core::restore_at_rest::HomeWaitRefresh::Page { cleared: 1, .. }
        ));
    });
    reply(in_flight, vec![row(agent, "held_elsewhere", 10)]);
    let fresh = call(&events, &[agent]);
    assert!(
        rt.store()
            .read(|c| basal_core::agent_move::hold(c, agent))
            .unwrap()
            .is_none()
    );
    assert_eq!(saved(&rt, agent), None);
    reply(fresh, vec![row(agent, "held_here", 10)]);
    sleeping(&events);
    assert_eq!(saved(&rt, agent), Some(10));
    engine.join_threads();
}
