use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Mutex, mpsc};

use basal_core::restore_at_rest::{self, FinishDecision, FinishOutcome, Inputs};
use basal_core::{Clock, Config, Durability, NoHooks, RestoreHold, Store};
use basal_host::residence::Subscription;
use basal_host::transport::WireError;
use basal_host::{MockCatalog, MockConsent, mock::MockHost};
use basal_proto::util::lock;
use serde_json::{Value, json};

use super::*;
use crate::engine::{EngineConfig, Fatal, Metrics};
use crate::pool::{Pool, PoolConfig, Spawn};
use crate::process::{SpawnError, WorkerLaunch, WorkerProcess};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "arrival",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

fn staged(path: &Path, owners: &[String]) -> Store {
    drop(runtime(
        Store::open_serving(path, Durability::throwaway()).unwrap(),
    ));
    std::fs::remove_dir_all(path.with_file_name("run-log")).unwrap();
    let store = Store::open(path, Durability::throwaway()).unwrap();
    store
        .write(|tx| {
            for owner in owners {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,state,disabled_by,created_at)
                     VALUES (?1,?1,'disabled','operator:person',1)",
                    [owner],
                )?;
            }
            Ok(())
        })
        .unwrap();
    restore_at_rest::prepare(&store, INPUTS).unwrap();
    drop(store);
    Store::open_serving(path, Durability::throwaway()).unwrap()
}

fn finish(held: Store) -> Runtime {
    let held = runtime(held);
    assert_eq!(
        restore_at_rest::finish(held.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None },
    );
    assert!(matches!(held.store().restore_hold(), RestoreHold::Held(_)));
    held
}

pub(in crate::engine) fn released(path: &Path, owners: &[String]) -> Runtime {
    drop(finish(staged(path, owners)));
    runtime(Store::open_serving(path, Durability::throwaway()).unwrap())
}

fn runtime(store: Store) -> Runtime {
    let store = Arc::new(store);
    let host = Arc::new(MockHost::new());
    let catalog = Arc::new(MockCatalog::standard());
    let config = Config {
        clock: Clock::manual(INPUTS.read_at_ms),
        ..Config::default()
    };
    if matches!(store.restore_hold(), RestoreHold::Held(_)) {
        Runtime::new_held(store, host, catalog, Arc::new(NoHooks), config).unwrap()
    } else {
        Runtime::new(store, host, catalog, Arc::new(NoHooks), None, config).unwrap()
    }
}

struct NoWorkers;

impl Spawn for NoWorkers {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        panic!("the first-home worker does not launch a flow worker")
    }
}

pub(in crate::engine) fn engine(rt: Runtime) -> Engine {
    let metrics = Arc::new(Metrics::default());
    let pool = Pool::new(
        PoolConfig::new("missing", WorkerLaunch::Plain),
        Arc::new(NoWorkers),
        rt.config().clock.clone(),
        metrics.clone(),
    );
    let scheduler =
        matches!(rt.store().restore_hold(), RestoreHold::Absent).then(|| rt.scheduler().unwrap());
    Engine::with_scheduler(
        rt,
        pool,
        Arc::new(MockConsent::new()),
        EngineConfig::default(),
        metrics,
        Fatal::new(),
        scheduler,
    )
}

enum Step {
    Read(Value, Value),
    ReadAndStop(Value),
    Open,
    Unavailable,
    Watch(Next),
    Disconnect,
    Backoff,
    StopDuringBackoff,
}

fn read(owners: &[String], confirmed: &[String]) -> Step {
    let rows: Vec<_> = confirmed
        .iter()
        .map(|owner| {
            json!({
                "agent_id":owner,"known":true,"stale":false,"status":"held_here","epoch":1
            })
        })
        .collect();
    Step::Read(json!({"agentIds": owners}), json!({"agents": rows}))
}

#[derive(Clone)]
struct Script {
    steps: Arc<Mutex<VecDeque<Step>>>,
    now: Arc<Mutex<Instant>>,
    stop: watch::Sender<bool>,
}

impl Script {
    fn new(steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            steps: Arc::new(Mutex::new(steps.into_iter().collect())),
            now: Arc::new(Mutex::new(Instant::now())),
            stop: watch::channel(false).0,
        }
    }

    fn next_step(&self) -> Step {
        lock(&self.steps)
            .pop_front()
            .expect("unexpected extra work")
    }

    fn run(&self, rt: &Runtime, filer: Option<&SyncSender<()>>) {
        retry(
            rt,
            self,
            filer,
            self.stop.subscribe(),
            || *lock(&self.now),
            |_, delay| match self.next_step() {
                Step::Backoff => {
                    *lock(&self.now) += delay;
                    false
                }
                Step::StopDuringBackoff => {
                    self.stop.send_replace(true);
                    true
                }
                _ => panic!("unexpected sleep without a stream"),
            },
        )
        .unwrap();
        self.assert_done();
    }

    fn assert_done(&self) {
        assert!(lock(&self.steps).is_empty(), "the script stopped early");
    }
}

fn lost() -> WireError {
    WireError::NeverSent("scripted residence watch loss".into())
}

impl Transport for Script {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected Catalog lookup")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unexpected unbounded call")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        _: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!((module, op), ("entorhinal", "agent.where_many"));
        match self.next_step() {
            Step::Read(expected, reply) => {
                assert_eq!(params, expected);
                Ok(reply)
            }
            Step::ReadAndStop(expected) => {
                assert_eq!(params, expected);
                self.stop.send_replace(true);
                Ok(json!({"agents": []}))
            }
            _ => panic!("unexpected residence lookup"),
        }
    }

    fn open_residence_watch(&self) -> Result<Box<dyn Subscription>, WireError> {
        match self.next_step() {
            Step::Open => Ok(Box::new(self.clone())),
            Step::Unavailable => Err(lost()),
            _ => panic!("unexpected residence watch open"),
        }
    }
}

impl Subscription for Script {
    fn next(
        &mut self,
        _: &mut watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<Next, WireError> {
        match self.next_step() {
            Step::Watch(Next::Deadline) => {
                *lock(&self.now) = deadline.expect("a residence watch must have a backstop");
                Ok(Next::Deadline)
            }
            Step::Watch(next) => Ok(next),
            Step::Disconnect => Err(lost()),
            _ => panic!("unexpected residence watch read"),
        }
    }
}

#[test]
fn revisits_missed_owners_across_pages_only_clearing_on_fresh_proof() {
    let dir = tempfile::tempdir().unwrap();
    let owners: Vec<_> = (0..66).map(|id| format!("agent-{id:02}")).collect();
    let missed = [owners[0].clone(), owners[65].clone()];
    let rt = released(&dir.path().join("store.db"), &owners);
    let script = Script::new([
        read(&owners[..64], &owners[1..64]),
        read(&owners[64..], &owners[64..65]),
        Step::Open,
        Step::Watch(Next::Resync),
        Step::Watch(Next::Resync),
        Step::Watch(Next::Deadline),
        read(&missed, &[]),
        Step::Watch(Next::Resync),
        Step::Watch(Next::Deadline),
        read(&missed, &missed),
    ]);
    let (wake, filed) = mpsc::sync_channel(16);
    script.run(&rt, Some(&wake));
    assert_eq!(
        filed.try_iter().count(),
        3,
        "one wake for each cleared page"
    );
}

#[test]
fn rechecks_after_unavailable_and_disconnected_watches_and_a_silent_watch() {
    let dir = tempfile::tempdir().unwrap();
    let owners = ["agent-late".to_owned()];
    let rt = released(&dir.path().join("store.db"), &owners);
    let script = Script::new([
        read(&owners, &[]),
        Step::Unavailable,
        Step::Backoff,
        read(&owners, &[]),
        Step::Open,
        Step::Watch(Next::Resync),
        Step::Disconnect,
        Step::Backoff,
        read(&owners, &[]),
        Step::Open,
        Step::Watch(Next::Deadline),
        read(&owners, &owners),
    ]);
    script.run(&rt, None);
}

#[test]
fn stops_before_the_next_page_or_the_next_watch_retry() {
    let dir = tempfile::tempdir().unwrap();
    let owners: Vec<_> = (0..65).map(|id| format!("agent-{id:02}")).collect();
    let rt = released(&dir.path().join("store.db"), &owners);
    let (wake, filed) = mpsc::sync_channel(16);
    Script::new([Step::ReadAndStop(json!({"agentIds": &owners[..64]}))]).run(&rt, Some(&wake));
    Script::new([
        read(&owners[..64], &[]),
        read(&owners[64..], &[]),
        Step::Unavailable,
        Step::StopDuringBackoff,
    ])
    .run(&rt, Some(&wake));
    assert!(matches!(filed.try_recv(), Err(mpsc::TryRecvError::Empty)));
}

#[tokio::test]
async fn pristine_and_still_held_do_not_spawn_and_an_empty_release_exits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let script = Script::new([]);
    let never = |rt| {
        let engine = engine(rt);
        engine.start_restored_homes(Arc::new(script.clone()), None, Handle::current());
        assert!(lock(&engine.inner.threads).as_ref().unwrap().is_empty());
    };
    never(runtime(
        Store::open_serving(&path, Durability::throwaway()).unwrap(),
    ));
    never(finish(staged(&path, &["agent-held".to_owned()])));

    let empty = engine(released(&dir.path().join("empty.db"), &[]));
    let (wake, filed) = mpsc::sync_channel(1);
    empty.start_restored_homes(Arc::new(script.clone()), Some(wake), Handle::current());
    assert_eq!(
        filed.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the empty release must finish without waiting on the watch",
    );
    empty.join_threads();
    assert_eq!(empty.inner.fatal.get(), None);
    script.assert_done();
}

#[tokio::test]
async fn released_start_runs_a_supervised_retry_until_the_last_owner_is_proven() {
    let dir = tempfile::tempdir().unwrap();
    let owners = ["agent-here".to_owned()];
    let engine = engine(released(&dir.path().join("store.db"), &owners));
    let script = Script::new([read(&owners, &owners)]);
    let (wake, filed) = mpsc::sync_channel(2);
    engine.start_restored_homes(Arc::new(script.clone()), Some(wake), Handle::current());
    assert_eq!(
        filed.recv_timeout(Duration::from_secs(5)),
        Ok(()),
        "the last owner must clear and wake the Catalog filer",
    );
    assert_eq!(
        filed.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the retry must exit without any further Catalog wake",
    );
    assert_eq!(lock(&engine.inner.threads).as_ref().unwrap().len(), 1);
    engine.join_threads();
    assert_eq!(engine.inner.fatal.get(), None);
    script.assert_done();
}
