use super::*;

use basal_core::{
    Config, Durability, NoHooks, classify_cost::ToolPolicy, test_support::assert_not_in_store_write,
};
use basal_host::catalog::{EventDecl, OpDecl, OpKind};
use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
use basal_host::{Catalog, MockCatalog, MockConsent, mock::MockHost};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cortexkit_bus_trait::Revision;
use rusqlite::Connection;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::dryrun::DryRunConfig;
use crate::engine::EngineConfig;
use crate::module::{Hosts, ModuleConfig};
use crate::pool::{PoolConfig, Spawn};
use crate::process::{SpawnError, WorkerLaunch, WorkerProcess};

#[path = "../tests/common/pinned_cards.rs"]
mod pinned_cards;

#[path = "catalog_asks_tests.rs"]
mod asks;
#[path = "catalog_copy_card_tests.rs"]
mod copy_cards;
#[path = "catalog_flow_view_tests.rs"]
mod flow_view;
#[path = "catalog_held_review_tests.rs"]
mod held_review;
#[path = "catalog_template_tests.rs"]
mod templates;

const NAME: &str = "@example/flow-watch";
const ID: &str = "example--flow-watch";
const SECOND: &str = "@example/flow-note";
const AGENT: &str = "agent_0123456789abcdef";

#[test]
fn tagged_install_generation_reads_decode() {
    use sha2::{Digest, Sha256};

    let sums = include_str!("../tests/fixtures/catalog-install-target-v1.1/SHA256SUMS");
    let served = include_str!("../tests/fixtures/catalog-install-target-v1.1/served.json");
    let detach =
        include_str!("../tests/fixtures/catalog-install-target-v1.1/detach-from-lock.json");
    for (name, bytes) in [
        ("served.json", served),
        ("detach-from-lock.json", detach),
        (
            "README.md",
            include_str!("../tests/fixtures/catalog-install-target-v1.1/README.md"),
        ),
    ] {
        let checksum = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(sums.lines().any(|line| line == checksum), "{name} checksum");
    }

    for (capture, expected) in [(served, &[7, 7, 8][..]), (detach, &[10][..])] {
        let entries: Vec<Value> = serde_json::from_str(capture).unwrap();
        let mut generations = Vec::new();
        for entry in entries {
            let request: Value =
                serde_json::from_str(entry["request_bytes"].as_str().unwrap()).unwrap();
            if request["method"] != "catalog.install_generation" {
                continue;
            }
            let reply: Value =
                serde_json::from_str(entry["reply_bytes"].as_str().unwrap()).unwrap();
            let read: GenerationRead = serde_json::from_value(reply["result"].clone())
                .unwrap_or_else(|error| panic!("{}: {error}", entry["case"]));
            generations.push(read.generation);
        }
        assert_eq!(generations, expected);
    }
}

#[test]
fn catalog_consumer_tagged_generation_consumers_decode() {
    let bytes = include_str!("../../../test-vectors/catalog-install-consumers-v1/consumers.json");
    let sums = include_str!("../../../test-vectors/catalog-install-consumers-v1/SHA256SUMS");
    assert_eq!(
        sums.trim(),
        format!("{}  consumers.json", wire::sha256(bytes))
    );

    let entries: Vec<Value> = serde_json::from_str(bytes).unwrap();
    let cases = [
        ("legacy", 7, "generation:install:legacy", None),
        (
            "ready",
            8,
            "generation:install:legacy",
            Some("generation:install:replacement"),
        ),
        ("active", 8, "generation:install:replacement", None),
    ];
    assert_eq!(entries.len(), cases.len());
    for (entry, (case, generation, active_id, ready_id)) in entries.iter().zip(cases) {
        assert_eq!(entry["case"], case);
        let reply: Value = serde_json::from_str(entry["reply_bytes"].as_str().unwrap()).unwrap();
        let read: GenerationRead = serde_json::from_value(reply["result"].clone())
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(read.generation, generation);
        assert_eq!(read.ready_id(), ready_id);
        assert_eq!(
            read.active.as_ref().unwrap().target.generation_id,
            active_id
        );

        if case == "active" {
            let f = Fixture::new();
            f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
            f.apply().unwrap();
            *f.entorhinal.generation.lock().unwrap() = reply["result"].clone();
            f.apply().unwrap();
            assert_eq!(f.installed(), [(ID.into(), 1)]);
        }
    }
}

struct CheckedCatalog {
    mock: MockCatalog,
    op_failures: AtomicUsize,
    agent_failures: AtomicUsize,
    before_agent: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Modules whose ops and tool contracts cannot be read, as when the
    /// daemon refuses a route to a module that is not running.
    unreachable: Mutex<BTreeSet<String>>,
}

fn consume(counter: &AtomicUsize) -> bool {
    let mut left = counter.load(Ordering::Acquire);
    while let Some(next) = left.checked_sub(1) {
        match counter.compare_exchange_weak(left, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(current) => left = current,
        }
    }
    false
}

impl Catalog for CheckedCatalog {
    fn event(&self, module: &str, name: &str, version: u32) -> Option<EventDecl> {
        assert_not_in_store_write();
        self.mock.event(module, name, version)
    }
    fn lookup_event(
        &self,
        module: &str,
        name: &str,
        version: u32,
    ) -> Result<Option<EventDecl>, WireError> {
        // As with the daemon: a module that is off stays listed with its events,
        // and one that isn't listed is no answer about them.
        if !self.mock.lists_module(module) {
            return Err(WireError::Typed(FlowRefusal::new(
                RefusalReason::ProviderNotCatalogued,
                module,
                name,
            )));
        }
        Ok(self.event(module, name, version))
    }
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.mock.supports_flow_calls(module)
    }
    fn op(&self, module: &str, op: &str) -> Option<OpDecl> {
        self.lookup_op(module, op).ok().flatten()
    }
    fn lookup_op(&self, module: &str, op: &str) -> Result<Option<OpDecl>, WireError> {
        assert_not_in_store_write();
        if consume(&self.op_failures) {
            return Err(WireError::TimedOut("module catalog offline".into()));
        }
        self.reach(module)?;
        self.mock.lookup_op(module, op)
    }
    fn tool_contract(&self, module: &str, op: &str) -> Result<Option<Value>, WireError> {
        assert_not_in_store_write();
        self.reach(module)?;
        self.mock.tool_contract(module, op)
    }
    fn agent_known(&self, agent: &str) -> Result<bool, WireError> {
        self.agent_id(agent).map(|id| id.is_some())
    }
    fn agent_profile(
        &self,
        agent: &str,
    ) -> Result<Option<basal_host::catalog::AgentProfile>, WireError> {
        assert_not_in_store_write();
        self.mock.agent_profile(agent)
    }
    fn agent_id(&self, agent: &str) -> Result<Option<String>, WireError> {
        assert_not_in_store_write();
        if let Some(hook) = self.before_agent.lock().unwrap().take() {
            hook();
        }
        if consume(&self.agent_failures) {
            return Err(WireError::TimedOut("agent registry offline".into()));
        }
        self.mock.agent_id(agent)
    }
    fn resolve_agents(&self, agents: &[&str]) -> Result<Vec<Option<String>>, WireError> {
        agents.iter().map(|agent| self.agent_id(agent)).collect()
    }
}

type DelayedRead = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

impl CheckedCatalog {
    fn reach(&self, module: &str) -> Result<(), WireError> {
        if self.unreachable.lock().unwrap().contains(module) {
            return Err(WireError::NeverSent(format!(
                "target_unavailable: module_id '{module}' is supervised but not available"
            )));
        }
        Ok(())
    }
}

struct StatusWatchPeer {
    opens: std::sync::mpsc::Sender<Option<String>>,
    streams: VecDeque<tokio::sync::mpsc::UnboundedReceiver<StatusNotice>>,
}

struct PeerStatusStream {
    events: tokio::sync::mpsc::UnboundedReceiver<StatusNotice>,
    runtime: tokio::runtime::Runtime,
}

impl wire::StatusSubscription for PeerStatusStream {
    fn next(
        &mut self,
        stop: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<StatusNotice>, WireError> {
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                _ = stop.changed() => Ok(None),
                notice = self.events.recv() => notice.map(Some)
                    .ok_or_else(|| WireError::Unknown("status stream disconnected".into())),
            }
        })
    }
}

struct Entorhinal {
    db: PathBuf,
    blobs: Mutex<BTreeMap<String, Vec<u8>>>,
    generation: Mutex<Value>,
    requests: Mutex<Vec<Value>>,
    generation_read: Mutex<Option<Value>>,
    delayed_read: Mutex<Option<DelayedRead>>,
    generation_failures: AtomicUsize,
    blob_failures: AtomicUsize,
    ack_failures: AtomicUsize,
    ack_replies: Mutex<BTreeMap<String, Result<Value, WireError>>>,
    expected_pending_removals_at_ack: AtomicUsize,
    status_watch: Mutex<Option<StatusWatchPeer>>,
    /// Modules the daemon reports as turned off by the operator.
    modules_off: Mutex<BTreeSet<String>>,
}

impl Transport for Entorhinal {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("the Entorhinal test transport serves only catalog management calls")
    }

    fn open_catalog_status_watch(
        &self,
        token: Option<&str>,
    ) -> Result<Option<Box<dyn wire::StatusSubscription>>, WireError> {
        let mut peer = self.status_watch.lock().unwrap();
        let Some(peer) = peer.as_mut() else {
            return Ok(None);
        };
        let events = peer
            .streams
            .pop_front()
            .expect("unexpected status watch open");
        peer.opens.send(token.map(str::to_owned)).unwrap();
        Ok(Some(Box::new(PeerStatusStream {
            events,
            runtime: tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
        })))
    }

    fn management(&self, module: &str, method: &str, params: Value) -> Result<Value, WireError> {
        assert_not_in_store_write();
        if let Some(reply) = crate::unconfigured::no_waiting_reply(module, method, &params) {
            return Ok(reply);
        }
        let request = json!({"method":method,"params":params});
        assert_eq!(module, wire::MODULE, "unexpected request {request}");
        self.requests.lock().unwrap().push(request.clone());
        match method {
            "catalog.install_generation" => {
                assert_eq!(params, json!({}));
                if consume(&self.generation_failures) {
                    return Err(WireError::TimedOut("install generation read lost".into()));
                }
                let result = self.generation.lock().unwrap().clone();
                let delayed = self.delayed_read.lock().unwrap().take();
                if let Some((entered, release)) = delayed {
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(5)).unwrap();
                }
                *self.generation_read.lock().unwrap() =
                    Some(json!({"request":request,"response":{"result":result}}));
                Ok(result)
            }
            "catalog.read_blob" => {
                if consume(&self.blob_failures) {
                    return Err(WireError::TimedOut("one blob read lost".into()));
                }
                let blobs = self.blobs.lock().unwrap();
                let blob = &blobs[params["sha256"].as_str().unwrap()];
                let offset = params["offset"].as_u64().unwrap() as usize;
                let length = params["length"].as_u64().unwrap() as usize;
                Ok(
                    json!({"bytes":STANDARD.encode(&blob[offset..(offset+length).min(blob.len())]),"offset":offset,"total":blob.len()}),
                )
            }
            "catalog.ack_activation" => {
                assert_eq!(params["target"], "install");
                let db = Connection::open(&self.db).unwrap();
                let (committed, pending): (String, i64) = db
                    .query_row("SELECT committed_id,(SELECT count(*) FROM outbox WHERE kind='run.removed'
                        AND delivered_at IS NULL AND json_extract(body,'$.install_generation')<=committed)
                        FROM catalog_generation", [], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap();
                assert_eq!(
                    params["generation"], committed,
                    "ack must follow its commit"
                );
                assert_eq!(
                    usize::try_from(pending).unwrap(),
                    self.expected_pending_removals_at_ack
                        .load(Ordering::Acquire),
                    "unexpected pending run removals at acknowledgement"
                );
                if consume(&self.ack_failures) {
                    return Err(WireError::TimedOut("ack reply lost".into()));
                }
                if let Some(reply) = self.ack_replies.lock().unwrap().get(&committed) {
                    return reply.clone();
                }
                Ok(json!({"generation":{"generation_id":committed,"state":"active"}}))
            }
            _ => panic!("unexpected method {method}"),
        }
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("generation must not invoke a tool")
    }

    fn module_turned_off(&self, module: &str) -> bool {
        assert_not_in_store_write();
        self.modules_off.lock().unwrap().contains(module)
    }
}

struct NoWorkers;

impl Spawn for NoWorkers {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        panic!("installing catalog bytes must not start a worker")
    }
}

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixture {
    module: Module,
    catalog: Arc<CheckedCatalog>,
    entorhinal: Arc<Entorhinal>,
    consent: MockConsent,
    dir: TestDir,
}

const FIXTURE_START_MS: i64 = 20_000;

impl Fixture {
    fn config() -> Config {
        Config {
            clock: basal_core::Clock::manual(FIXTURE_START_MS),
            ..Config::default()
        }
    }

    fn open(
        db: &Path,
        catalog: Arc<dyn Catalog>,
        entorhinal: Arc<Entorhinal>,
        consent: MockConsent,
    ) -> Module {
        Self::open_configured(
            db,
            catalog,
            entorhinal,
            Arc::new(consent),
            Arc::new(MockHost::new()),
            false,
            (Self::config(), Arc::new(NoHooks)),
        )
    }

    fn open_configured(
        db: &Path,
        catalog: Arc<dyn Catalog>,
        transport: Arc<dyn Transport>,
        consent: Arc<dyn basal_host::Consent>,
        host: Arc<dyn basal_host::Host>,
        start_workers: bool,
        (runtime, hooks): (Config, Arc<dyn basal_core::Hooks>),
    ) -> Module {
        let binary = if start_workers {
            basal_testkit::channel::worker_binary()
        } else {
            PathBuf::from("missing")
        };
        let mut pool = PoolConfig::new(binary, WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner: Arc<dyn Spawn> = if start_workers {
            Arc::new(crate::pool::ProcessSpawner::new(&pool))
        } else {
            Arc::new(NoWorkers)
        };
        Module::start(
            ModuleConfig {
                store_path: db.to_path_buf(),
                durability: Durability::throwaway(),
                runtime,
                pool,
                engine: EngineConfig::default(),
                dry_run: DryRunConfig::new(db.with_extension("dry")),
            },
            Hosts {
                host,
                transport,
                catalog,
                consent,
                hooks,
            },
            spawner,
        )
        .unwrap()
    }

    fn new() -> Self {
        Self::new_configured(Self::config())
    }

    fn restart(self) -> Self {
        drop(self.module);
        let module = Self::open(
            &self.entorhinal.db,
            self.catalog.clone(),
            self.entorhinal.clone(),
            self.consent.clone(),
        );
        Self { module, ..self }
    }

    fn with_catalog_secrets() -> Self {
        Self::new_configured(Config {
            catalog_secrets: true,
            ..Self::config()
        })
    }

    fn new_configured(runtime: Config) -> Self {
        let dir = TestDir(basal_core::test_support::timestamp_scratch(
            "catalog-consumer",
            "store",
        ));
        let db = dir.0.join("store.db");
        let catalog = Arc::new(CheckedCatalog {
            mock: MockCatalog::standard(),
            op_failures: 0.into(),
            agent_failures: 0.into(),
            before_agent: Mutex::default(),
            unreachable: Mutex::default(),
        });
        catalog.mock.add_agent(AGENT);
        let entorhinal = Arc::new(Entorhinal {
            db: db.clone(),
            blobs: Mutex::default(),
            generation: Mutex::new(json!({"generation":0,"ready":[],"active":null,"locked":[]})),
            requests: Mutex::default(),
            generation_read: Mutex::default(),
            delayed_read: Mutex::default(),
            generation_failures: 0.into(),
            blob_failures: 0.into(),
            ack_failures: 0.into(),
            ack_replies: Mutex::default(),
            expected_pending_removals_at_ack: 0.into(),
            status_watch: Mutex::default(),
            modules_off: Mutex::default(),
        });
        let consent = MockConsent::new();
        let module = Self::open_configured(
            &db,
            catalog.clone(),
            entorhinal.clone(),
            Arc::new(consent.clone()),
            Arc::new(MockHost::new()),
            false,
            (runtime, Arc::new(NoHooks)),
        );
        Self {
            module,
            catalog,
            entorhinal,
            consent,
            dir,
        }
    }

    fn apply(&self) -> Result<(), Failure> {
        self.apply_at_status(0)
    }

    fn apply_at_status(&self, status_revision: u64) -> Result<(), Failure> {
        let wake = Wake {
            pending: Mutex::new(Pending {
                status_revision,
                ..Pending::default()
            }),
            ..Wake::default()
        };
        self.apply_with_wake(&wake)
    }

    fn apply_with_wake(&self, wake: &Wake) -> Result<(), Failure> {
        refresh(
            &self.module.rt,
            self.entorhinal.as_ref(),
            &self.module.catalog_findings,
            wake,
            || self.module.wake_catalog_filer(),
        )
        .map_err(|retry| *retry.failure)
    }

    fn version(&self, name: &str, semver: &str, mut manifest: Value, script: &str) -> Value {
        if manifest["id"].is_null() {
            manifest["id"] = json!(wire::map_name(name).unwrap());
        }
        let ck = json!({"schema":"ck-package/v1","kind":"flow","name":name,"version":semver,
            "files":[],"body":{"manifest":"src/definition.json","script":"src/main.js"}})
        .to_string();
        let archive = ustar(&[
            ("ck.json", &ck),
            ("src/definition.json", &manifest.to_string()),
            ("src/main.js", script),
        ]);
        self.add_archive(name, semver, &ck, archive)
    }

    fn add_archive(&self, name: &str, semver: &str, ck: &str, archive: Vec<u8>) -> Value {
        let digest = wire::sha256(&archive);
        self.entorhinal
            .blobs
            .lock()
            .unwrap()
            .insert(digest.clone(), archive);
        json!({"kind":"flow","root":true,"name":name,"version":semver,"range":format!("={semver}"),
            "archive_sha256":digest,"manifest_sha256":wire::sha256(ck),
            "publisher_fingerprint":"0303030303030303030303030303030303030303030303030303030303030303",
            "root_certified":false,"trust":"trusted","capabilities":[],"has_scripts":false})
    }

    fn generation(&self, generation: i64, mut packages: Vec<Value>) {
        let locked: Vec<_> = packages.iter_mut().filter(|p| p["root"] == true).map(|p| {
            p["incarnation"] = json!("41414141414141414141414141414141");
            p["publisher"] = json!({"first_party":false,"scope":"@example","fingerprint":p["publisher_fingerprint"]});
            p["installed_by"] = json!("person");
            p.as_object_mut().unwrap().retain(|key, _| !matches!(key.as_str(), "capabilities" | "has_scripts" | "root_certified" | "trust"));
            json!({"name":p["name"],"incarnation":p["incarnation"]})
        }).collect();
        *self.entorhinal.generation.lock().unwrap() = json!({"generation":generation,"active":null,"locked":locked,"ready":[{
            "target":"install","state":"ready","created_at_ms":100,"activated_at_ms":null,"error":null,
            "pin_digest":"5cc531fefc62afd6c83fb183b2880b2654c80ecbde0bb4cbeff98842359ebc71",
            "generation_id":format!("generation:install:fixture-{generation}"),"closure":packages
        }]});
    }

    fn activate(&self) {
        let mut reply = self.entorhinal.generation.lock().unwrap();
        let mut active = reply["ready"][0].take();
        assert_eq!(active["state"], "ready");
        active["state"] = json!("active");
        active["activated_at_ms"] = json!(110);
        reply["active"] = active;
        reply["ready"] = json!([]);
    }

    fn count(&self, method: &str) -> usize {
        self.entorhinal
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r["method"] == method)
            .count()
    }

    fn installed(&self) -> Vec<(String, u32)> {
        self.module.rt.store().read(|c| {
            let mut query = c.prepare("SELECT package,version FROM catalog_installs WHERE installed=1 ORDER BY package")?;
            Ok(query.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)
        }).unwrap()
    }

    fn diagnostics(&self) -> Value {
        self.module
            .handle(&Caller::Core, "diagnostics.findings", json!({}))
            .unwrap()["findings"]
            .clone()
    }
}

fn status_cases() -> BTreeMap<String, Value> {
    let bytes = include_bytes!("../tests/fixtures/catalog-install-target-v1.2/status.json");
    let sum = include_str!("../tests/fixtures/catalog-install-target-v1.2/SHA256SUMS");
    assert_eq!(format!("{}  status.json\n", wire::sha256(bytes)), sum);
    serde_json::from_slice::<Vec<Value>>(bytes)
        .unwrap()
        .into_iter()
        .map(|case| (case["case"].as_str().unwrap().to_owned(), case))
        .collect()
}

fn case_reply(case: &Value) -> Value {
    serde_json::from_str::<Value>(case["reply_bytes"].as_str().unwrap()).unwrap()["result"].clone()
}

fn case_request(case: &Value) -> Value {
    serde_json::from_str(case["request_bytes"].as_str().unwrap()).unwrap()
}

fn replay_ack(f: &Fixture, case: &Value) -> Value {
    let request = case_request(case);
    let id = request["params"]["generation"].as_str().unwrap();
    let reply = if case["outcome"] == "error" {
        Err(WireError::Refused {
            code: case["error"]["code"].as_str().unwrap().into(),
            message: case["error"]["message"].as_str().unwrap().into(),
        })
    } else {
        Ok(case_reply(case))
    };
    f.entorhinal
        .ack_replies
        .lock()
        .unwrap()
        .insert(id.into(), reply);
    request
}

fn install_flow_before_status_replay(f: &Fixture) -> Value {
    // The captured ready targets have no flows. Start with an installed flow
    // so Basal must acknowledge a proposed removal.
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    f.entorhinal.requests.lock().unwrap().clear();
    f.entorhinal.generation.lock().unwrap()["ready"][0]["closure"][0].clone()
}

fn degraded_with_installed_flow(case: &Value, entry: Value) -> Value {
    // Keep the installed flow in the degraded active closure so the empty
    // ready target remains the proposal that removes it.
    let mut reply = case_reply(case);
    reply["active"]["closure"]
        .as_array_mut()
        .unwrap()
        .push(entry);
    reply
}

#[test]
fn catalog_consumer_replays_tagged_status_cases_without_retrying_a_blocked_ack() {
    let cases = status_cases();
    let available = Fixture::new();
    install_flow_before_status_replay(&available);
    let ack = replay_ack(&available, &cases["ack_success"]);
    for name in ["ready", "active_available", "active_withdrawn"] {
        let case = &cases[name];
        *available.entorhinal.generation.lock().unwrap() = case_reply(case);
        let before = available.entorhinal.requests.lock().unwrap().len();
        available.apply().unwrap();
        let requests = available.entorhinal.requests.lock().unwrap();
        assert_eq!(requests[before], case_request(case));
        if name == "ready" {
            assert_eq!(requests[before + 1], ack);
        } else {
            assert_eq!(requests.len(), before + 1);
        }
    }
    assert_eq!(available.module.rt.catalog_progress().unwrap().acked, 2);
    assert_eq!(available.diagnostics(), json!([]));

    let blocked = Fixture::new();
    let installed = install_flow_before_status_replay(&blocked);
    let case = &cases["degraded_and_ready_blocked"];
    let ack = replay_ack(&blocked, &cases["ack_blocked"]);
    *blocked.entorhinal.generation.lock().unwrap() = degraded_with_installed_flow(case, installed);
    blocked.apply().unwrap();
    assert_eq!(
        *blocked.entorhinal.requests.lock().unwrap(),
        [case_request(case), ack]
    );
    let progress = blocked.module.rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, 2);
    assert_eq!(progress.acked, 1);
    assert_eq!(blocked.diagnostics()[0]["key"], "activation_blocked");
    assert_eq!(
        blocked.diagnostics()[0]["samples"][0],
        json!({"generation":2,"generation_id":"generation:blocked","reason":"activation_blocked"}),
    );

    // The catalog journal can advance without a different ready generation.
    blocked.entorhinal.generation.lock().unwrap()["generation"] = json!(5);
    blocked.apply().unwrap();
    assert_eq!(blocked.module.rt.catalog_progress().unwrap(), progress);
    assert_eq!(blocked.count("catalog.ack_activation"), 1);

    blocked.apply_at_status(1).unwrap();
    blocked.apply_at_status(1).unwrap();
    assert_eq!(blocked.module.rt.catalog_progress().unwrap(), progress);
    assert_eq!(blocked.count("catalog.ack_activation"), 2);

    blocked.generation(
        6,
        vec![blocked.version(NAME, "1.0.0", manifest(1), "return 1;")],
    );
    blocked.apply_at_status(1).unwrap();
    assert_eq!(blocked.module.rt.catalog_progress().unwrap().acked, 3);
    assert_eq!(blocked.count("catalog.ack_activation"), 3);
    assert_eq!(blocked.diagnostics(), json!([]));
}

#[test]
fn catalog_consumer_revokes_only_the_matching_pinned_flow_version() {
    let cases = status_cases();
    for state in ["revoked", "tombstoned"] {
        // The Entorhinal status captures contain skills. Use real flow archives in the same
        // closure so the pin's SemVer is resolved to the independent flow version.
        let f = Fixture::new();
        let name = "@example/hello-skill";
        let package = wire::map_name(name).unwrap();
        let semver = "1.0.0";
        let prior = f.version(name, semver, manifest(5), "return 5;");
        f.generation(1, vec![prior]);
        f.apply().unwrap();
        let pinned = f.version(name, semver, manifest(7), "return 7;");
        let unrelated = f.version(SECOND, "2.3.4", manifest(9), "return 9;");
        f.generation(4, vec![pinned, unrelated]);
        f.entorhinal.generation.lock().unwrap()["generation"] = json!(1);
        f.apply().unwrap();
        assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 2);
        let active = f.entorhinal.generation.lock().unwrap()["ready"][0].clone();
        let revoked = || {
            f.module
                .rt
                .store()
                .read(|c| {
                    let mut stmt =
                        c.prepare("SELECT revoked_at FROM catalog_installs ORDER BY version")?;
                    Ok(stmt
                        .query_map([], |r| r.get::<_, Option<i64>>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?)
                })
                .unwrap()
        };

        let mut withdrawn = case_reply(&cases["active_withdrawn"]);
        withdrawn["generation"] = json!(1);
        withdrawn["active"]["closure"] = active["closure"].clone();
        *f.entorhinal.generation.lock().unwrap() = withdrawn;
        f.apply().unwrap();
        assert_eq!(revoked(), [None, None, None]);

        let mut degraded = case_reply(&cases["degraded_and_ready_blocked"]);
        degraded["generation"] = json!(1);
        degraded["active"]["closure"] = active["closure"].clone();
        degraded["active"]["pinned_status"][0]["state"] = json!(state);
        degraded["ready"] = json!([]);
        let mut wrong_archive = degraded.clone();
        wrong_archive["active"]["closure"][0]["archive_sha256"] = json!("0".repeat(64));
        *f.entorhinal.generation.lock().unwrap() = wrong_archive;
        f.apply().unwrap();
        assert_eq!(revoked(), [None, None, None]);

        *f.entorhinal.generation.lock().unwrap() = degraded;
        f.apply().unwrap();
        assert_eq!(
            revoked(),
            [None, Some(20_000), None],
            "sticky revocation for {state}"
        );
        let error = ensure(
            &f.module,
            json!({"package":package,"agent_id":AGENT,"generation":1}),
        )
        .unwrap_err();
        assert_eq!(error.code, "version_revoked");
        f.module.rt.config().clock.advance(1);
        f.apply().unwrap();
        assert_eq!(revoked(), [None, Some(20_000), None]);
        assert_eq!(
            f.installed(),
            [(wire::map_name(SECOND).unwrap(), 9), (package, 7)]
        );
        assert_eq!(f.count("catalog.ack_activation"), 2);
        assert_eq!(
            f.count("catalog.read_blob"),
            3,
            "status requires no archive downloads"
        );
    }
}

#[test]
fn catalog_consumer_matches_legacy_pin_only_in_its_own_activation() {
    let f = Fixture::new();
    let v1 = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    let v2 = f.version(NAME, "2.0.0", manifest(2), "return 2;");
    f.generation(1, vec![v1]);
    f.apply().unwrap();
    let old = f.entorhinal.generation.lock().unwrap()["ready"][0].clone();
    f.generation(2, vec![v2]);
    f.apply().unwrap();
    let installed = f.entorhinal.generation.lock().unwrap()["ready"][0].clone();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET catalog_semver=NULL, archive_sha256=NULL",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let publish_degraded = |mut active: Value| {
        active["state"] = json!("degraded");
        active["error"] = json!({"code":"pinned_revoked"});
        active["pinned_status"] = json!([{
            "state":"revoked", "name":NAME, "version":active["closure"][0]["version"],
        }]);
        *f.entorhinal.generation.lock().unwrap() =
            json!({"active":active,"generation":2,"locked":[],"ready":[]});
        f.apply().unwrap();
        f.module
            .rt
            .store()
            .read(|c| {
                let mut query =
                    c.prepare("SELECT version FROM catalog_installs WHERE revoked_at IS NOT NULL")?;
                Ok(query
                    .query_map([], |row| row.get::<_, u32>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    };
    assert!(publish_degraded(old).is_empty());
    assert_eq!(publish_degraded(installed), [2]);
}

#[test]
fn catalog_consumer_records_new_revoked_pin_in_the_ready_commit() {
    let f = Fixture::new();
    let cases = status_cases();
    let name = "@example/hello-skill";
    let flow = f.version(name, "1.0.0", manifest(7), "return 7;");
    f.generation(4, vec![flow]);
    let ready_flow = f.entorhinal.generation.lock().unwrap().clone();
    let mut reply = case_reply(&cases["degraded_and_ready_blocked"]);
    let closure = &ready_flow["ready"][0]["closure"];
    reply["active"]["closure"] = closure.clone();
    reply["ready"][0]["closure"] = closure.clone();
    reply["locked"] = ready_flow["locked"].clone();
    replay_ack(&f, &cases["ack_blocked"]);
    *f.entorhinal.generation.lock().unwrap() = reply;

    let store = f.module.rt.store();
    let writes = store.write_transactions_for_test();
    f.apply().unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 0);
    assert_eq!(f.diagnostics()[0]["key"], "activation_blocked");
    store
        .read(|conn| {
            let row = conn.query_row(
                "SELECT installed, revoked_at FROM catalog_installs WHERE item_id=?1 AND version=7",
                [name],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<i64>>(1)?)),
            )?;
            assert_eq!(row, (true, Some(20_000)));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.write_transactions_for_test(),
        writes + 2,
        "only the existing-pin check and the ready commit may write; revocation cannot lag the commit"
    );
}

#[test]
fn catalog_consumer_status_watch_rereads_and_resumes_without_looping_blocked_ack() {
    let f = Fixture::new();
    let installed = install_flow_before_status_replay(&f);
    let cases = status_cases();
    replay_ack(&f, &cases["ack_blocked"]);
    *f.entorhinal.generation.lock().unwrap() =
        degraded_with_installed_flow(&cases["degraded_and_ready_blocked"], installed);
    let (opens, opened) = std::sync::mpsc::channel();
    let (first, first_stream) = tokio::sync::mpsc::unbounded_channel();
    let (second, second_stream) = tokio::sync::mpsc::unbounded_channel();
    *f.entorhinal.status_watch.lock().unwrap() = Some(StatusWatchPeer {
        opens,
        streams: VecDeque::from([first_stream, second_stream]),
    });
    let worker = Worker::start(
        f.module.rt.clone(),
        f.entorhinal.clone(),
        f.module.catalog_findings.clone(),
        None,
        &f.module.fatal,
    );
    let timeout = Duration::from_secs(5);
    let wait = |reads, acks| {
        let deadline = Instant::now() + timeout;
        while f.count("catalog.install_generation") < reads
            || f.count("catalog.ack_activation") < acks
        {
            assert!(
                Instant::now() < deadline,
                "expected {reads} reads and {acks} acks"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    assert_eq!(opened.recv_timeout(timeout).unwrap(), None);
    wait(1, 1);
    first
        .send(StatusNotice::Resync {
            token: "old:6".into(),
        })
        .unwrap();
    wait(2, 1);
    first
        .send(StatusNotice::Changes {
            token: "old:7".into(),
        })
        .unwrap();
    wait(3, 2);
    assert!(opened.try_recv().is_err(), "one subscription at a time");

    drop(first);
    wait(4, 2);
    assert_eq!(
        opened.recv_timeout(timeout).unwrap().as_deref(),
        Some("old:7")
    );
    second
        .send(StatusNotice::Resync {
            token: "new:0".into(),
        })
        .unwrap();
    wait(5, 2);
    second
        .send(StatusNotice::Changes {
            token: "new:1".into(),
        })
        .unwrap();
    wait(6, 3);
    drop(worker);
    assert_eq!(f.count("catalog.install_generation"), 6);
    assert_eq!(f.count("catalog.ack_activation"), 3);
}

struct MarkerWatch {
    events: tokio::sync::mpsc::UnboundedReceiver<WatchEvent>,
    snapshot: bool,
}

#[async_trait::async_trait]
impl RegisterWatch for MarkerWatch {
    async fn next(&mut self) -> BusResult<WatchEvent> {
        let event = self
            .events
            .recv()
            .await
            .ok_or_else(|| BusError::unavailable("test marker watch disconnected"))?;
        self.snapshot |= matches!(event, WatchEvent::Snapshot { .. });
        Ok(event)
    }

    fn has_snapshot(&self) -> bool {
        self.snapshot
    }
}

#[tokio::test]
async fn catalog_consumer_install_marker_wakes_ready_generation_and_reattach() {
    let f = Fixture::new();
    f.generation(1, vec![]);
    let worker = Worker::start(
        f.module.rt.clone(),
        f.entorhinal.clone(),
        f.module.catalog_findings.clone(),
        None,
        &f.module.fatal,
    );
    let timeout = Duration::from_secs(5);
    let wait = async |reads, acks, phase| {
        tokio::time::timeout(timeout, async {
            while f.count("catalog.install_generation") < reads
                || f.count("catalog.ack_activation") < acks
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{phase}: expected {reads} install reads and {acks} acks"));
    };
    wait(1, 0, "startup with an empty install set").await;
    assert!(f.installed().is_empty());

    let (opens, mut opened) = tokio::sync::mpsc::unbounded_channel();
    let wake = worker.wake();
    let watcher = follow_install_markers(&wake, async || {
        let events = opened.recv().await.expect("test watch source dropped");
        Ok(MarkerWatch {
            events,
            snapshot: false,
        })
    });
    let entry = |revision, generation| RegisterEntry {
        key: "catalog.install".into(),
        value: json!({"incarnation":"process-a", "generation": generation})
            .to_string()
            .into_bytes(),
        revision: Revision(revision),
    };
    let attach = |marker: RegisterEntry| {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        send.send(WatchEvent::Snapshot {
            revision: marker.revision,
            entries: vec![marker],
        })
        .unwrap();
        opens.send(receive).unwrap();
        send
    };
    let exercise = async {
        let first = attach(entry(1, 1));
        wait(2, 0, "first attach").await;
        let package = f.version(NAME, "1.0.0", manifest(1), "function main() {}");
        f.generation(2, vec![package]);
        first
            .send(WatchEvent::Update(RegisterUpdate::Put(entry(2, 2))))
            .unwrap();
        wait(
            3,
            1,
            "changed marker must commit and ack the new ready generation",
        )
        .await;
        assert_eq!(f.installed(), [(ID.to_string(), 1)]);

        first
            .send(WatchEvent::Update(RegisterUpdate::Put(entry(3, 2))))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(f.count("catalog.install_generation"), 3, "duplicate value");

        let package = f.version(NAME, "2.0.0", manifest(2), "function main() { return 2; }");
        f.generation(3, vec![package]);
        drop(first);
        // Nothing new arrives on the replacement watch. Its attach alone must
        // recover the install-set change missed during the disconnect.
        let _second = attach(entry(3, 2));
        wait(4, 2, "reattach with the same marker value").await;
        assert_eq!(f.installed(), [(ID.to_string(), 2)]);
        assert_eq!(wake.begin_refresh(), 0);
    };
    tokio::select! {
        _ = watcher => unreachable!("watch should stay attached"),
        () = exercise => {}
    }

    drop(worker);
    assert_eq!(f.count("catalog.install_generation"), 4);
    assert_eq!(f.count("catalog.ack_activation"), 2);
}

#[tokio::test(start_paused = true)]
async fn catalog_consumer_startup_recheck_fires_once_after_thirty_seconds() {
    let wake = Arc::new(Wake::default());
    let mut timer = std::pin::pin!(recheck_after_startup(wake.clone()));
    assert!(futures_util::poll!(&mut timer).is_pending());
    tokio::time::advance(Duration::from_secs(29)).await;
    assert!(futures_util::poll!(&mut timer).is_pending());
    assert!(!wake.pending.lock().unwrap().wake);

    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_millis(1), &mut timer)
        .await
        .expect("the startup check must finish after its first wake");
    assert!(wake.pending.lock().unwrap().wake);
    assert_eq!(wake.begin_refresh(), 0);
}

fn ustar(members: &[(&str, &str)]) -> Vec<u8> {
    let mut blob = Vec::new();
    for (name, text) in members {
        let mut header = [0; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        header[124..136].copy_from_slice(format!("{:011o}\0", text.len()).as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[148..156].fill(b' ');
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        let sum: u32 = header.iter().map(|b| u32::from(*b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        blob.extend_from_slice(&header);
        blob.extend_from_slice(text.as_bytes());
        blob.resize(blob.len().next_multiple_of(512), 0);
    }
    blob.resize(blob.len() + 1024, 0);
    blob
}

fn manifest(version: u32) -> Value {
    json!({"version":version,"title":"Catalog fixture","purpose":"Review or install a catalog flow",
        "explanation":"An automation for checking the install target. It does not run when installed.","trigger":{"schedule":{"interval":"1m"}}})
}

fn card_manifest(version: u32) -> Value {
    let mut m = manifest(version);
    m["audience"] = json!({"kind":"agent","id":AGENT});
    m
}

fn secret_manifest(selector: Value) -> Value {
    let mut m = manifest(1);
    m["net"] = json!({"fetch":[{"host":"api.github.com","methods":["GET"]}]});
    let mut secret = selector;
    secret["target"] = json!({"scheme":"https","host":"api.github.com","path":"/repos"});
    secret["methods"] = json!(["GET"]);
    m["secrets"] = json!([secret]);
    m
}

fn caller() -> Caller {
    crate::caller::from_route(
        Some(&subc_protocol::Principal::Reserved {
            module_id: wire::MODULE.into(),
        }),
        None,
    )
}

fn check_params(packages: &[Value]) -> Value {
    json!({"plan_id":"plan:catalog-consumer-fixture","packages":packages})
}

fn plugin() -> Value {
    json!({"kind":"plugin","root":true,"name":"@example/plugin-stand-in","version":"1.0.0","range":"=1.0.0",
        "archive_sha256":"0202020202020202020202020202020202020202020202020202020202020202",
        "manifest_sha256":"0101010101010101010101010101010101010101010101010101010101010101",
        "publisher_fingerprint":"0303030303030303030303030303030303030303030303030303030303030303"})
}

fn model_manifest(version: u32) -> Value {
    let mut m = manifest(version);
    m["audience"] = json!({"kind":"agent","id":AGENT});
    m["ops"] = json!([{"module":"mock","op":"get"}]);
    m["model_cost_usd"] = json!({"per_run":0.50,"usd":1.0,"window":"1h"});
    m
}

fn model_op(f: &Fixture, kind: OpKind) {
    f.catalog.mock.set_op(
        "mock",
        "get",
        OpDecl {
            kind: Some(kind),
            cause_echo: false,
            shell_capable: false,
        },
    );
    f.catalog.mock.set_tool_contract(
        "mock",
        "get",
        json!({"modes":["flow"],"capabilities":["llm.classify/v1"]}),
    );
}

fn register(handle: &Module, id: &str) -> OpResult {
    let mut m = manifest(1);
    m["id"] = json!(id);
    handle.handle(
        &Caller::Core,
        "package.register",
        json!({"manifest":m.to_string(),"script":"return 0;"}),
    )
}

fn ensure_params(generation: i64) -> Value {
    json!({"package":ID,"agent_id":AGENT,"generation":generation})
}

fn ensure(module: &Module, params: Value) -> OpResult {
    module.handle(&Caller::Core, "flow.instance.ensure", params)
}

#[test]
fn catalog_probe_rejects_lookup_inside_store_write() {
    let f = Fixture::new();
    let result = f
        .module
        .rt
        .store()
        .write(|_| {
            Ok(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || f.catalog.agent_id(AGENT),
            )))
        })
        .unwrap();
    let panic = result.expect_err("the probe let a lookup run inside Store::write");
    assert_eq!(
        panic.downcast_ref::<&str>().copied(),
        Some("an external read ran under the SQLite writer")
    );
}

#[test]
fn catalog_consumer_flow_dependency_installs_and_drop_keeps_history() {
    let f = Fixture::new();
    let mut dependency = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    dependency["root"] = json!(false);
    dependency["incarnation"] = json!("dependency-incarnation");
    f.generation(1, vec![plugin(), dependency.clone()]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    // The dependency stays within the persona bound, so its install approval
    // covers the copy.
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap()["state"],
        "ensured"
    );

    // A lock entry takes precedence over the dependency's own incarnation.
    f.generation(2, vec![dependency]);
    f.entorhinal.generation.lock().unwrap()["locked"] =
        json!([{"name":NAME,"incarnation":"lock-incarnation"}]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(
        f.count("catalog.read_blob"),
        2,
        "the plugin was never fetched"
    );

    f.generation(3, vec![]);
    f.activate();
    f.apply().unwrap();
    assert!(f.installed().is_empty());
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap()["state"],
        "not_installed"
    );
    f.module
        .rt
        .store()
        .read(|c| {
            let row: (String, i64, Option<i64>) = c.query_row(
                "SELECT incarnation,installed,revoked_at FROM catalog_installs WHERE package=?1",
                [ID],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(row, ("lock-incarnation".into(), 0, None));
            let copies: i64 =
                c.query_row("SELECT count(*) FROM catalog_copies", [], |r| r.get(0))?;
            assert_eq!(copies, 1, "intake does not change copy intent");
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_consumer_active_and_committed_ready_closures_both_protect_flows() {
    let f = Fixture::new();
    let flow = |name| f.version(name, "1.0.0", manifest(1), "return 1;");
    let mut dependency = flow(NAME);
    dependency["root"] = json!(false);
    dependency["incarnation"] = json!("dependency-incarnation");
    f.generation(1, vec![dependency.clone(), flow("@example/flow-old")]);
    f.apply().unwrap();

    // The superseded local target supplied flow-old, but neither the active
    // target nor the next ready target includes it.
    f.generation(2, vec![dependency]);
    f.activate();
    let active = f.entorhinal.generation.lock().unwrap()["active"].clone();
    f.generation(3, vec![flow(SECOND)]);
    f.entorhinal.generation.lock().unwrap()["active"] = active;
    let both = [("example--flow-note".into(), 1), (ID.into(), 1)];
    f.apply().unwrap();
    assert_eq!(f.installed(), both, "flow-old was omitted by both targets");
    f.apply().unwrap();
    assert_eq!(
        f.installed(),
        both,
        "the older active target must keep ready additions"
    );

    f.activate();
    f.apply().unwrap();
    assert_eq!(f.installed(), [("example--flow-note".into(), 1)]);
    assert_eq!(f.count("catalog.read_blob"), 3);
}

#[test]
fn catalog_consumer_missing_active_or_failed_read_leaves_installs_intact() {
    for (case, active, read_fails) in [
        ("timeout", Some(Value::Null), true),
        ("missing", None, false),
        ("null", Some(Value::Null), false),
    ] {
        let f = Fixture::new();
        f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
        f.apply().unwrap();
        f.generation(2, vec![]);
        if case == "timeout" {
            f.entorhinal.generation_failures.store(1, Ordering::Release);
        }
        if let Some(active) = active {
            f.entorhinal.generation.lock().unwrap()["active"] = active;
        } else {
            f.entorhinal
                .generation
                .lock()
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove("active");
        }
        let result = f.apply();
        assert_eq!(f.installed(), [(ID.into(), 1)], "{case}");
        assert_eq!(
            matches!(result, Err(Failure::Read(_))),
            read_fails,
            "{case}: {result:?}"
        );
    }
}

#[test]
fn catalog_consumer_unreadable_active_skips_detach_but_commits_ready() {
    for (case, active) in [
        (
            "no closure",
            json!({"generation_id":"active","state":"active"}),
        ),
        (
            "wrong closure type",
            json!({"generation_id":"active","state":"active","closure":{}}),
        ),
        (
            "malformed flow entry",
            json!({"generation_id":"active","state":"active",
            "closure":[{"kind":"flow","name":42}]}),
        ),
    ] {
        let f = Fixture::new();
        f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
        f.apply().unwrap();
        f.generation(
            2,
            vec![f.version(SECOND, "1.0.0", manifest(1), "return 2;")],
        );
        f.entorhinal.generation.lock().unwrap()["active"] = active;
        let logs = basal_host::test_support::logs::CapturedLogs::new();
        f.apply()
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
        f.apply().unwrap();
        assert_eq!(
            f.installed(),
            [("example--flow-note".into(), 1), (ID.into(), 1)],
            "{case}"
        );
        assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 2, "{case}");
        let logs = logs.0.lock().unwrap();
        let warnings: Vec<_> = logs
            .iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN && fields.contains("skipping catalog detach")
            })
            .collect();
        assert_eq!(warnings.len(), 1, "{case}: {warnings:?}");
        assert!(warnings[0].1.contains("generation_id=\"active\""));
    }
}

#[test]
fn catalog_consumer_unreadable_ready_skips_detach() {
    let f = Fixture::new();
    f.generation(1, vec![]);
    f.apply().unwrap();
    f.activate();
    let active = f.entorhinal.generation.lock().unwrap()["active"].clone();
    f.generation(2, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    {
        let mut reply = f.entorhinal.generation.lock().unwrap();
        reply["active"] = active;
        reply["ready"][0]["closure"][0]["name"] = json!(42);
    }
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
}

#[test]
fn catalog_consumer_degraded_active_revokes_its_pin_and_detaches_omissions() {
    let f = Fixture::new();
    let pinned = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    let omitted = f.version(SECOND, "1.0.0", manifest(1), "return 2;");
    f.generation(1, vec![pinned.clone(), omitted]);
    f.apply().unwrap();
    f.generation(2, vec![pinned]);
    f.activate();
    {
        let mut reply = f.entorhinal.generation.lock().unwrap();
        reply["active"]["state"] = json!("degraded");
        reply["active"]["error"] = json!({"code":"pinned_revoked"});
        reply["active"]["pinned_status"] =
            json!([{"name":NAME,"version":"1.0.0","state":"revoked"}]);
    }

    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap_err().code,
        "version_revoked"
    );
}

#[test]
fn catalog_ensure_first_reply_records_intent_and_concurrent_retries_share_the_attempt() {
    let f = Fixture::new();
    let id = basal_core::packages::instance_id(ID, AGENT);
    let before_install = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(
        before_install,
        json!({"flow_id":id,"generation":1,"state":"not_installed","seq":0})
    );
    f.module.rt.store().read(|c| {
        let row: (String, String, i64, i64, i64) = c.query_row(
            "SELECT flow_id,intent,intent_seq,(SELECT generation FROM catalog_ensure_generations),
               (SELECT count(*) FROM catalog_copy_cards) FROM catalog_copies WHERE package=?1 AND agent_id=?2",
            rusqlite::params![ID, AGENT], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        assert_eq!(row, (id.clone(), "on".into(), 1, 1, 0));
        Ok(())
    }).unwrap();
    f.generation(
        1,
        vec![f.version(NAME, "1.0.0", card_manifest(1), "return 1;")],
    );
    f.apply().unwrap();
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), before_install);

    drop(f.module);
    // A concurrent request can hold the writer during another's agent read.
    // Use a catalog double that doesn't probe the lock during that read.
    let catalog = MockCatalog::standard();
    catalog.add_agent(AGENT);
    let module = Fixture::open(
        &f.entorhinal.db,
        Arc::new(catalog),
        f.entorhinal.clone(),
        f.consent.clone(),
    );
    use basal_host::install_settings::{InstallMode, InstallSettings};
    module.install_settings.apply(InstallSettings {
        self_install: Some(InstallMode::Allow),
        workspace: Some(InstallMode::Allow),
        persona: Some(InstallMode::Allow),
        ..Default::default()
    });
    let barrier = std::sync::Barrier::new(4);
    let replies = std::thread::scope(|scope| {
        let requests: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    ensure(&module, ensure_params(2)).unwrap()
                })
            })
            .collect();
        requests
            .into_iter()
            .map(|request| request.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(replies.iter().all(|reply| reply == &replies[0]));
    let pending = &replies[0];
    assert_eq!(pending["state"], "pending");
    assert_eq!(
        ensure(&module, ensure_params(3)).unwrap()["card_id"],
        pending["card_id"]
    );
    module
        .rt
        .store()
        .read(|c| {
            let row: (i64, String, String, bool) = c.query_row(
                "SELECT attempt,card_id,install_id,state='pending' AND statements_requested=0
             FROM catalog_copy_cards WHERE flow_id=?1 AND author=?2 AND version=1 AND intent_seq=1",
                rusqlite::params![id, AGENT],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            assert_eq!(row.0, 1);
            assert_eq!(row.1, pending["card_id"]);
            assert!(basal_core::packages::valid_catalog_install_id(&row.2));
            assert!(row.3);
            for (table, count) in [
                ("catalog_copy_cards", 1),
                ("flows", 0),
                ("catalog_use_calls", 0),
            ] {
                assert_eq!(
                    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))?,
                    count
                );
            }
            Ok(())
        })
        .unwrap();
    copy_cards::wait_for(|| {
        f.consent
            .card(pending["card_id"].as_str().unwrap())
            .is_some()
    });
    assert_eq!(f.consent.cards().len(), 1);
    let stale = ensure(&module, ensure_params(2)).unwrap_err();
    assert_eq!(
        (stale.code.as_str(), stale.detail),
        ("generation_stale", Some(json!({"current":3})))
    );
}

#[test]
fn catalog_ensure_refusals_do_not_record_and_agent_resolution_goes_first() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    let mut params = ensure_params(1);
    params["version"] = Value::Null;
    params["agent_id"] = json!("agent_1111111111111111");
    assert_eq!(
        ensure(&f.module, params.clone()).unwrap_err().code,
        "agent_unknown"
    );
    params["agent_id"] = json!(AGENT);
    f.catalog.agent_failures.store(1, Ordering::Release);
    let unavailable = ensure(&f.module, params.clone()).unwrap_err();
    assert_eq!(unavailable.code, "agent_registry_unavailable");
    assert_eq!(unavailable.detail, Some(json!({"retryable":true})));

    let missing_version = "ordinary-package";
    register(&f.module, missing_version).unwrap();
    for (params, field) in [
        (params, "version"),
        (
            json!({"package":ID,"agent_id":AGENT,"generation":1,"persona":{"invalid":"shape"}}),
            "persona",
        ),
        (
            json!({"package":missing_version,"agent_id":AGENT,"generation":1}),
            "version",
        ),
    ] {
        let error = ensure(&f.module, params).unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail, Some(json!({"field":field})));
    }

    let id = basal_core::packages::instance_id(ID, AGENT);
    // Let an unrelated install claim the derived id during agent resolution.
    let db = f.entorhinal.db.clone();
    *f.catalog.before_agent.lock().unwrap() = Some(Box::new(move || {
        Connection::open(db)
            .unwrap()
            .execute("INSERT INTO flows(flow_id,created_at) VALUES (?1,0)", [&id])
            .unwrap();
    }));
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap_err().code,
        "instance_id_conflict"
    );

    // Install a provider version with no connection from the generation.
    let package = wire::map_name(SECOND).unwrap();
    let provider = f.version(
        SECOND,
        "1.0.0",
        secret_manifest(json!({"provider":"github"})),
        "return 2;",
    );
    f.generation(2, vec![provider]);
    f.apply().unwrap();
    let mut params = ensure_params(1);
    params["package"] = json!(package);
    assert_eq!(
        ensure(&f.module, params).unwrap_err().code,
        "connect_ref_required"
    );
    f.module
        .rt
        .store()
        .read(|c| {
            for table in [
                "catalog_copies",
                "catalog_copy_cards",
                "catalog_ensure_generations",
                "instance_generations",
            ] {
                assert_eq!(
                    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))?,
                    0,
                    "{table}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_ensure_generation_conflicts_only_with_another_operation() {
    let f = Fixture::new();
    let before = ensure(&f.module, ensure_params(1)).unwrap();
    f.generation(
        1,
        vec![f.version(NAME, "1.0.0", card_manifest(1), "return 1;")],
    );
    f.apply().unwrap();
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), before);

    // Catalog remove is a separate path. Model its recorded reply here.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_ensure_generations SET generation=2,operation='remove',reply='{}'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "generation_conflict"
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE catalog_ensure_generations SET reply=NULL", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "generation_stale"
    );
    assert_eq!(
        ensure(&f.module, ensure_params(3)).unwrap()["state"],
        "pending"
    );
}

#[test]
fn catalog_ensure_revoked_install_records_nothing_even_without_a_copy() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({
                "package":ID,"version":1,"state":"revoked","observed_at_ms":20001
            }),
        )
        .unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap_err().code,
        "version_revoked"
    );
    f.module
        .rt
        .store()
        .read(|c| {
            for table in [
                "catalog_copies",
                "catalog_copy_cards",
                "catalog_ensure_generations",
            ] {
                assert_eq!(
                    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))?,
                    0,
                    "{table}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_ensure_waits_for_a_new_card_on_a_turned_off_copy() {
    let f = Fixture::new();
    f.generation(
        1,
        vec![f.version(NAME, "1.0.0", card_manifest(1), "return 1;")],
    );
    f.apply().unwrap();
    let id = basal_core::packages::instance_id(ID, AGENT);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq,version)
            VALUES (?1,?2,?3,'off',2,1)",
                rusqlite::params![id, ID, AGENT],
            )?;
            tx.execute(
                "INSERT INTO flows(flow_id,package,owner,approved_version,removed,created_at)
            VALUES (?1,?2,?3,1,1,20000)",
                rusqlite::params![id, ID, AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    let first = ensure(&f.module, ensure_params(1)).unwrap();
    let second = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(first["state"], "pending");
    assert_eq!(second["state"], "pending");
    assert_eq!(second["card_id"], first["card_id"]);
}

#[test]
fn catalog_consumer_generation_isolated_from_registered_packages_and_pins_model_policies() {
    let f = Fixture::new();
    model_op(&f, OpKind::Query);
    let v1 = f.version(NAME, "1.0.0", model_manifest(1), "return 1;");
    f.generation(1, vec![v1.clone()]);
    f.apply().unwrap();
    f.generation(2, vec![plugin(), v1.clone()]);
    f.apply().unwrap();
    f.generation(3, vec![v1]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(f.count("catalog.ack_activation"), 3);
    assert_eq!(f.count("catalog.read_blob"), 3, "never fetch the plugin");
    assert!(f.consent.cards().is_empty());
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "package.get",
                json!({"package":ID,"version":1})
            )
            .unwrap_err()
            .code,
        "package_unknown"
    );
    assert_eq!(
        register(&f.module, ID).unwrap_err().code,
        "catalog_conflict"
    );
    assert!(f.consent.cards().is_empty());
    f.module.rt.store().write(|tx| {
        let empty: bool = tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM package_versions) AND NOT EXISTS(SELECT 1 FROM package_approvals) AND NOT EXISTS(SELECT 1 FROM package_tool_policies) AND NOT EXISTS(SELECT 1 FROM flows)", [], |r| r.get(0))?;
        assert!(empty);
        tx.execute("INSERT INTO flows(flow_id,package,created_at) VALUES ('copy',?1,0)", [ID])?;
        let policy = basal_core::classify_cost::load(tx, "copy", 1)?;
        assert_eq!(policy.get(&("mock".to_owned(), "get".to_owned())), Some(&ToolPolicy::Classify));
        Ok(())
    }).unwrap();
    assert_eq!(f.diagnostics(), json!([]));
}

#[test]
fn catalog_consumer_unchanged_bytes_keep_observations_and_sticky_revocation() {
    let f = Fixture::new();
    model_op(&f, OpKind::Query);
    let v1 = f.version(NAME, "1.0.0", model_manifest(1), "return 1;");
    f.generation(1, vec![v1.clone()]);
    f.apply().unwrap();
    f.catalog.mock.remove_op("mock", "get");
    let other = f.version(SECOND, "1.0.0", manifest(1), "return 2;");
    f.generation(2, vec![v1.clone(), other]);
    f.apply().unwrap();
    assert_eq!(f.installed().len(), 2);
    let report =
        |version, state, observed_at_ms| {
            f.module.handle(&Caller::Core, "package.catalog_status",
        json!({"package":ID,"version":version,"state":state,"observed_at_ms":observed_at_ms}))
        };
    assert_eq!(
        report(9, "revoked", 10).unwrap_err().code,
        "version_unregistered"
    );
    assert_eq!(report(1, "fresh", 10).unwrap(), json!({"applied":true}));
    assert_eq!(report(1, "revoked", 9).unwrap(), json!({"applied":true}));
    assert_eq!(report(1, "fresh", 11).unwrap(), json!({"applied":false}));

    model_op(&f, OpKind::Mutate);
    f.catalog
        .mock
        .set_tool_contract("mock", "get", json!({"modes":["flow"],"capabilities":[]}));
    let v2 = f.version(NAME, "2.0.0", model_manifest(2), "return 3;");
    f.generation(3, vec![v2]);
    f.apply().unwrap();
    assert_eq!(f.diagnostics()[0]["key"], "observation_changed");
    f.activate();
    f.apply().unwrap();
    f.generation(4, vec![v1]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    let (kind, policy, revoked): (String, String, i64) = f.module.rt.store().read(|c| Ok(c.query_row(
        "SELECT json_extract(i.op_kinds,'$[0].kind'),p.policy,i.revoked_at FROM catalog_installs i JOIN catalog_tool_policies p USING(package,version) WHERE i.version=1 AND i.package=?1",
        [ID], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    )?)).unwrap();
    assert_eq!(
        (kind.as_str(), policy.as_str(), revoked),
        ("query", "classify", 20_000)
    );
    assert_eq!(f.count("catalog.ack_activation"), 4);
}

#[test]
fn catalog_consumer_check_refuses_unsupported_secret_declarations() {
    let f = Fixture::new();
    for m in [
        secret_manifest(json!({"name":"github-token"})),
        secret_manifest(json!({"credential":"test-credential"})),
        secret_manifest(json!({"name":"github-token","credential":"test-credential"})),
        {
            let mut m = secret_manifest(json!({"provider":"github"}));
            m["params"] =
                json!({"endpoint":{"type":"url","hosts":["api.github.com"],"title":"Service URL"}});
            m["template"] = json!({"max_per_agent":2,"max_lifetime":"7d"});
            m
        },
        {
            let mut m = manifest(1);
            m["secrets"] = json!([]);
            m
        },
        {
            let mut m = manifest(1);
            m["secrets"] = Value::Null;
            m
        },
    ] {
        let package = f.version(NAME, "1.0.0", m, "return 1;");
        let params = check_params(&[package]);
        let reply = f
            .module
            .handle(&caller(), "catalog_consumer.check", params.clone())
            .unwrap();
        assert_eq!(
            reply,
            json!({"ok":false,"refusals":[{
                "package":NAME,
                "field":"secrets",
                "reason":"catalog_secrets_unsupported: Flows that declare secrets cannot be installed through the catalog yet. Install this flow as your own flow instead."
            }]})
        );
        assert_eq!(
            f.module
                .handle(&caller(), "catalog_consumer.prefetch", params)
                .unwrap(),
            json!({"ready":true})
        );
    }
}

#[test]
fn catalog_consumer_check_refuses_colliding_or_invalid_provider_names() {
    let f = Fixture::new();
    let mut duplicate = secret_manifest(json!({"provider":"github"}));
    let mut second = duplicate["secrets"][0].clone();
    second["target"]["path"] = json!("/orgs");
    duplicate["secrets"].as_array_mut().unwrap().push(second);
    for (manifest, expected) in [
        (duplicate, Some("invalid or duplicate secret declaration")),
        (
            secret_manifest(json!({"provider":".github"})),
            Some("invalid or duplicate secret declaration"),
        ),
        (
            secret_manifest(json!({"provider":"github","name":"slot"})),
            None,
        ),
    ] {
        let package = f.version(NAME, "1.0.0", manifest, "return 1;");
        let reply = f
            .module
            .handle(
                &caller(),
                "catalog_consumer.check",
                check_params(&[package]),
            )
            .unwrap();
        assert_eq!(reply["ok"], false, "{reply}");
        if let Some(reason) = expected {
            assert_eq!(reply["refusals"][0]["field"], "manifest");
            assert!(
                reply["refusals"][0]["reason"]
                    .as_str()
                    .unwrap()
                    .contains(reason),
                "{reply}"
            );
        }
    }
}

#[test]
fn catalog_consumer_check_binds_added_provider_needs_to_packages_and_omits_present_needs() {
    let f = Fixture::new();
    let mut present = f.version(
        NAME,
        "1.0.0",
        secret_manifest(json!({"provider":"notion"})),
        "return 1;",
    );
    f.generation(1, vec![present.clone()]);
    f.apply().unwrap();
    present["status"] = json!("present");
    let added = f.version(
        SECOND,
        "1.0.0",
        secret_manifest(json!({"provider":"github"})),
        "return 2;",
    );
    let another = f.version(
        "@example/another",
        "1.0.0",
        secret_manifest(json!({"provider":"github"})),
        "return 3;",
    );
    let check = |packages: &[Value]| {
        f.module
            .handle(&caller(), "catalog_consumer.check", check_params(packages))
            .unwrap()
    };
    let only_present = check(std::slice::from_ref(&present));
    assert_eq!(only_present["ok"], true, "{only_present}");
    assert!(only_present.get("needs").is_none());
    assert_eq!(only_present["flows"][0]["name"], NAME);
    let mixed = check(&[present, added, another]);
    assert_eq!(mixed["ok"], true, "{mixed}");
    assert_eq!(
        mixed["needs"],
        json!([{"provider":"github","package":"@example/another","version":"1.0.0"},{"provider":"github","package":"@example/flow-note","version":"1.0.0"}])
    );
}

fn plexus_ops_manifest() -> Value {
    let mut m = manifest(1);
    m["ops"] = json!([{"module":"plexus","op":"pr.get"}]);
    m
}

/// The operator turned `module` off: the daemon refuses routes to it, so
/// validation cannot read its ops, and reports it as not coming back.
fn turn_off(f: &Fixture, module: &str) {
    f.catalog.unreachable.lock().unwrap().insert(module.into());
    f.entorhinal
        .modules_off
        .lock()
        .unwrap()
        .insert(module.into());
}

fn check_with_skips(f: &Fixture, packages: &[Value], skip_codes: Option<Value>) -> OpResult {
    let mut params = check_params(packages);
    if let Some(codes) = skip_codes {
        params["skip_codes"] = codes;
    }
    f.module.handle(&caller(), "catalog_consumer.check", params)
}

fn module_off(package: &str, module: &str) -> Value {
    json!({"package":package,"version":"1.0.0","code":"module_off","module":module})
}

/// Entorhinal repeats a check for as long as a module that a flow needs can't be
/// reached, so a repeated check must not read the archives again.
#[test]
fn catalog_consumer_repeated_checks_read_each_archive_once() {
    let f = Fixture::new();
    let packages = [
        f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;"),
        f.version(SECOND, "1.0.0", card_manifest(1), "return 2;"),
    ];
    f.catalog
        .unreachable
        .lock()
        .unwrap()
        .insert("plexus".into());
    // An archive that couldn't be read is asked for again.
    f.entorhinal.blob_failures.store(1, Ordering::SeqCst);
    for _ in 0..3 {
        let refused = check_with_skips(&f, &packages, None).unwrap_err();
        assert_eq!(refused.code, "catalog_unavailable");
    }
    assert_eq!(
        f.count("catalog.read_blob"),
        2,
        "one lost read and one of the first flow"
    );

    f.catalog.unreachable.lock().unwrap().clear();
    let first = check_with_skips(&f, &packages, None).unwrap();
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(check_with_skips(&f, &packages, None).unwrap(), first);
    assert_eq!(f.count("catalog.read_blob"), 3);
}

#[test]
fn catalog_archives_keep_the_latest_ones_within_their_limit() {
    let archives = Archives::default();
    let half = Arc::new(vec![0; MAX_KEPT_ARCHIVE_BYTES / 2]);
    let kept = || {
        lock(&archives.0)
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>()
    };
    archives.keep("a", half.clone());
    archives.keep("b", half.clone());
    archives.keep("a", half.clone());
    assert_eq!(kept(), ["b", "a"]);
    archives.keep("c", half);
    assert_eq!(kept(), ["a", "c"], "the one used least recently goes first");
    archives.keep("d", Arc::new(vec![0; MAX_KEPT_ARCHIVE_BYTES + 1]));
    assert_eq!(kept(), ["a", "c"], "one that is too large empties nothing");
    assert!(archives.take("b").is_none());
}

#[test]
fn catalog_consumer_check_skips_a_flow_whose_module_is_turned_off_and_reviews_the_rest() {
    let f = Fixture::new();
    turn_off(&f, "plexus");
    let off = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    let live = f.version(SECOND, "1.0.0", card_manifest(1), "return 2;");
    let reply = check_with_skips(&f, &[off, live.clone()], Some(json!(["module_off"]))).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["skipped"], json!([module_off(NAME, "plexus")]));
    let flows: Vec<_> = reply["flows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|flow| flow["name"].clone())
        .collect();
    assert_eq!(flows, [json!(SECOND)]);
    let facts = reply["card_facts"].as_object().unwrap();
    assert_eq!(facts.keys().collect::<Vec<_>>(), [SECOND]);

    // The package that needs only live modules is reviewed exactly as it is
    // without the skip.
    let alone = check_with_skips(&f, &[live], None).unwrap();
    assert_eq!(alone["card_section"], reply["card_section"]);
    assert_eq!(alone["card_facts"], reply["card_facts"]);
    assert_eq!(alone["flows"], reply["flows"]);
    assert!(alone.get("skipped").is_none());
}

#[test]
fn catalog_consumer_check_never_skips_a_present_flow_at_its_installed_bytes() {
    let f = Fixture::new();
    let mut present = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    f.generation(1, vec![present.clone()]);
    f.apply().unwrap();
    present["status"] = json!("present");
    let before = check_with_skips(&f, std::slice::from_ref(&present), None).unwrap();
    assert_eq!(before["ok"], true, "{before}");

    turn_off(&f, "plexus");
    let added = f.version(SECOND, "1.0.0", plexus_ops_manifest(), "return 2;");
    let reply = check_with_skips(&f, &[present, added], Some(json!(["module_off"]))).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["skipped"], json!([module_off(SECOND, "plexus")]));
    assert_eq!(reply["flows"], before["flows"]);
    assert_eq!(reply["card_section"], before["card_section"]);
    assert_eq!(reply["card_facts"], before["card_facts"]);
}

#[test]
fn catalog_consumer_check_never_skips_an_update_of_an_installed_flow() {
    let f = Fixture::new();
    let installed = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    f.generation(1, vec![installed]);
    f.apply().unwrap();

    turn_off(&f, "plexus");
    let mut newer = plexus_ops_manifest();
    newer["version"] = json!(2);
    let update = f.version(NAME, "2.0.0", newer, "return 2;");
    let error = check_with_skips(&f, &[update], Some(json!(["module_off"]))).unwrap_err();
    assert_eq!(error.code, "catalog_unavailable", "{error:?}");
}

#[test]
fn catalog_consumer_check_without_the_module_off_skip_code_stays_unavailable() {
    let f = Fixture::new();
    turn_off(&f, "plexus");
    let off = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    let live = f.version(SECOND, "1.0.0", card_manifest(1), "return 2;");
    for codes in [
        None,
        Some(json!([])),
        Some(json!(["something_else"])),
        Some(json!(["something_else", 7, null])),
    ] {
        let error = check_with_skips(&f, &[off.clone(), live.clone()], codes.clone()).unwrap_err();
        assert_eq!(error.code, "catalog_unavailable", "{codes:?}: {error:?}");
    }
}

#[test]
fn catalog_consumer_check_keeps_retrying_a_module_expected_back() {
    let f = Fixture::new();
    // Stopped for an update: unreachable now, but not turned off.
    f.catalog
        .unreachable
        .lock()
        .unwrap()
        .insert("plexus".into());
    let stopped = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    let error = check_with_skips(&f, &[stopped], Some(json!(["module_off"]))).unwrap_err();
    assert_eq!(error.code, "catalog_unavailable", "{error:?}");
}

#[test]
fn catalog_consumer_check_with_every_package_skipped_is_ok_with_only_skips() {
    let f = Fixture::new();
    turn_off(&f, "plexus");
    let mut event = manifest(1);
    event["trigger"] =
        json!({"events":[{"module":"plexus","name":"pull_request_review","version":1}]});
    let mut template = manifest(1);
    template["params"] = json!({"source":{"type":"enum","values":["mock","plexus"]}});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    template["ops"] = json!([{"module":"$params.source","op":"pr.get"}]);
    let packages = [
        f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;"),
        f.version(SECOND, "1.0.0", event, "return 2;"),
        f.version("@example/template", "1.0.0", template, "return 3;"),
    ];
    let reply = check_with_skips(&f, &packages, Some(json!(["other", "module_off"]))).unwrap();
    assert_eq!(
        reply,
        json!({"ok":true,"card_section":"","card_facts":{},"flows":[],"skipped":[
            module_off(NAME, "plexus"),
            module_off(SECOND, "plexus"),
            module_off("@example/template", "plexus"),
        ]})
    );
}

#[test]
fn catalog_consumer_check_refuses_a_skipped_package_named_twice() {
    let f = Fixture::new();
    turn_off(&f, "plexus");
    let off = f.version(NAME, "1.0.0", plexus_ops_manifest(), "return 1;");
    let reply = check_with_skips(&f, &[off.clone(), off], Some(json!(["module_off"]))).unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(
        reply["refusals"][0]["reason"],
        "check repeats a flow package"
    );
}

#[test]
fn catalog_consumer_commit_refuses_unchecked_secret_declarations() {
    let f = Fixture::new();
    let valid = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    let secret = f.version(
        SECOND,
        "1.0.0",
        secret_manifest(json!({"name":"github-token"})),
        "return 2;",
    );
    f.generation(1, vec![valid, secret]);
    f.apply().unwrap();
    assert!(f.installed().is_empty());
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 0);
    assert_eq!(f.count("catalog.ack_activation"), 0);
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":1,"field":"secrets"})
    );
}

#[test]
fn catalog_consumer_bad_generations_have_no_partial_writes_or_ack() {
    let f = Fixture::new();
    let valid = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    let bad_id = f.version(
        SECOND,
        "1.0.0",
        json!({"id":"unrelated","version":1}),
        "return 2;",
    );
    f.generation(1, vec![valid.clone(), bad_id]);
    f.apply().unwrap();
    assert!(f.installed().is_empty());
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 0);
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":1,"field":"id"})
    );
    f.apply().unwrap();
    assert_eq!(
        f.count("catalog.read_blob"),
        2,
        "bad content is not fetched again"
    );
    let bad_version = f.version(SECOND, "1.0.0", manifest(0), "return 2;");
    f.generation(2, vec![valid.clone(), bad_version]);
    f.apply().unwrap();
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":2,"field":"version"})
    );
    let invalid_manifest = f.version(SECOND, "1.0.0", json!({"version":1}), "return 2;");
    f.generation(3, vec![valid.clone(), invalid_manifest]);
    f.apply().unwrap();
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":3,"field":"manifest"})
    );
    assert!(f.installed().is_empty());
    assert_eq!(f.count("catalog.ack_activation"), 0);
    f.generation(4, vec![valid]);
    // A replacement may fix the invalid closure without a registry write.
    f.entorhinal.generation.lock().unwrap()["generation"] = json!(3);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    let conflict = f.version(NAME, "2.0.0", manifest(1), "return 'different';");
    f.generation(5, vec![conflict]);
    f.apply().unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 1);
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":5,"field":"version"})
    );
    assert_eq!(f.count("catalog.ack_activation"), 1);
}

/// A daemon whose list of modules the test sets.
#[derive(Default)]
struct ModuleList(Mutex<Vec<Value>>);

impl Transport for ModuleList {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":*self.0.lock().unwrap()}))
    }
    fn management(&self, module: &str, _: &str, _: Value) -> Result<Value, WireError> {
        Err(WireError::NeverSent(format!("{module} isn't running")))
    }
    fn tool(&self, module: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        Err(WireError::NeverSent(format!("{module} isn't running")))
    }
}

/// On the first start of a new computer the modules appear one after another,
/// and Automations can read its packages before the module they listen to has
/// registered. That must not make the packages count as wrong for good.
#[test]
fn catalog_consumer_installs_a_generation_once_its_module_has_registered() {
    use basal_host::subc_catalog::{DaemonCapabilities, SubcCatalog};

    let f = Fixture::new();
    let modules = Arc::new(ModuleList::default());
    let capabilities = Arc::new(DaemonCapabilities::default());
    let ack = serde_json::from_value(json!({
        "negotiated_ver": subc_protocol::PROTOCOL_VERSION, "subc_ops": [],
        "subc_capabilities": [subc_protocol::manifest::CAP_CATALOG_EVENTS_V1],
        "storage": null, "machine_id": null,
    }))
    .unwrap();
    capabilities.observe_hello_ack(&ack);
    drop(f.module);
    let module = Fixture::open(
        &f.entorhinal.db,
        Arc::new(SubcCatalog::new(modules.clone()).with_daemon_capabilities(capabilities)),
        f.entorhinal.clone(),
        f.consent.clone(),
    );
    let f = Fixture { module, ..f };

    let mut on_event = manifest(1);
    on_event["trigger"] =
        json!({"events":[{"module":"plexus","name":"github_pr_changed","version":1}]});
    on_event["ops"] = json!([{"module":"plexus","op":"events_get"}]);
    let mut by_schedule = manifest(1);
    by_schedule["ops"] = json!([{"module":"plexus","op":"events_get"}]);
    let packages = [
        f.version(NAME, "1.0.0", on_event, "return 1;"),
        f.version(SECOND, "1.0.0", by_schedule, "return 2;"),
    ];
    let check = |package: &Value| {
        f.module.handle(
            &caller(),
            "catalog_consumer.check",
            check_params(std::slice::from_ref(package)),
        )
    };
    f.generation(1, packages.to_vec());
    let starting = json!({"module_id":"plexus","state":"starting","ready":false,
        "roles":[],"control_ops":[]});
    for listed in [vec![], vec![starting]] {
        *modules.0.lock().unwrap() = listed.clone();
        assert!(
            matches!(f.apply(), Err(Failure::Transient(_))),
            "{listed:?}"
        );
        assert!(f.installed().is_empty());
        assert_eq!(f.diagnostics(), json!([]));
        for package in &packages {
            assert_eq!(check(package).unwrap_err().code, "catalog_unavailable");
        }
    }

    let mut registered = json!({"module_id":"plexus","state":"running","module_version":"1.0.0",
        "capabilities":{"provides":["flow-scopes/v1"]},"control_ops":[],"events":[],
        "roles":[{"role":"management_surface","operations":[{"name":"events_get","kind":"query"}],
            "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]});
    *modules.0.lock().unwrap() = vec![registered.clone()];
    let refused = check(&packages[0]).unwrap();
    assert_eq!(
        refused["ok"], false,
        "a registered module without the event is an answer: {refused}"
    );

    registered["events"] = json!([{"name":"github_pr_changed","version":1,"headers":["repo"]}]);
    *modules.0.lock().unwrap() = vec![registered];
    f.apply().unwrap();
    assert_eq!(
        f.installed(),
        [(wire::map_name(SECOND).unwrap(), 1), (ID.into(), 1)]
    );
    assert_eq!(
        f.module
            .rt
            .catalog_progress()
            .unwrap()
            .committed_id
            .as_deref(),
        Some("generation:install:fixture-1")
    );
}

#[test]
fn catalog_consumer_register_landing_after_check_loses_no_data_and_blocks_generation() {
    let f = Fixture::new();
    model_op(&f, OpKind::Query);
    let v1 = f.version(NAME, "1.0.0", model_manifest(1), "return 1;");
    assert_eq!(
        f.module
            .handle(
                &caller(),
                "catalog_consumer.check",
                check_params(std::slice::from_ref(&v1))
            )
            .unwrap()["ok"],
        true
    );
    let rt = f.module.rt.clone();
    *f.catalog.before_agent.lock().unwrap() = Some(Box::new(move || {
        let mut m = manifest(1);
        m["id"] = json!(ID);
        rt.register_package("return 0;", &m.to_string()).unwrap();
    }));
    f.generation(1, vec![v1.clone()]);
    f.apply().unwrap();
    assert!(f.installed().is_empty());
    assert_eq!(f.count("catalog.ack_activation"), 0);
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":1,"field":"id"})
    );
    let review = f
        .module
        .handle(&caller(), "catalog_consumer.check", check_params(&[v1]))
        .unwrap();
    assert_eq!(review["ok"], false);
    assert_eq!(review["refusals"][0]["field"], "id");
    assert_eq!(
        f.module.rt.get_package(ID, 1).unwrap()["script"],
        "return 0;"
    );
}

#[test]
fn catalog_consumer_transients_back_off_then_commit_without_findings() {
    let f = Fixture::new();
    model_op(&f, OpKind::Query);
    let install = f.version(NAME, "1.0.0", model_manifest(1), "return 1;");
    f.generation(1, vec![install]);
    f.entorhinal.blob_failures.store(1, Ordering::Release);
    f.catalog.op_failures.store(1, Ordering::Release);
    f.catalog.agent_failures.store(1, Ordering::Release);
    let rt = &f.module.rt;
    let start = Instant::now();
    let worker = Worker::start(
        rt.clone(),
        f.entorhinal.clone(),
        f.module.catalog_findings.clone(),
        f.module.catalog_filer_sender(),
        &f.module.fatal,
    );
    while rt.catalog_progress().unwrap().acked != 1 {
        assert!(
            start.elapsed() < Duration::from_secs(8),
            "generation did not recover"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(worker);
    assert!(
        start.elapsed() >= Duration::from_millis(1750),
        "backoff did not cover three failures"
    );
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(f.count("catalog.install_generation"), 4);
    assert_eq!(f.count("catalog.read_blob"), 4);
    assert_eq!(f.count("catalog.ack_activation"), 1);
    assert_eq!(f.diagnostics(), json!([]));
}

#[test]
fn catalog_consumer_applies_only_an_unambiguous_ready_target() {
    let f = Fixture::new();
    let flow = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    f.generation(1, vec![flow.clone()]);
    let mut snapshot = f.entorhinal.generation.lock().unwrap().clone();
    snapshot["active"] = snapshot["ready"][0].clone();
    snapshot["ready"] = json!([]);
    *f.entorhinal.generation.lock().unwrap() = snapshot;
    f.apply().unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 0);
    assert_eq!(f.count("catalog.read_blob"), 0);
    assert_eq!(f.count("catalog.ack_activation"), 0);

    f.generation(1, vec![flow.clone()]);
    f.apply().unwrap();
    f.generation(2, vec![flow]);
    {
        let mut snapshot = f.entorhinal.generation.lock().unwrap();
        snapshot["ready"] = json!([snapshot["ready"][0], snapshot["ready"][0]]);
    }
    f.apply().unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 1);
    assert_eq!(f.count("catalog.ack_activation"), 1);
    assert_eq!(
        f.diagnostics()[0]["samples"][0],
        json!({"generation":2,"field":"generation"})
    );
}

fn active_consumers(f: &Fixture, consumers: Value) {
    f.entorhinal.generation.lock().unwrap()["active"]["consumers"] = consumers;
}

#[test]
fn catalog_consumer_takes_an_active_target_that_its_store_lacks() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    // Basal acknowledged generation 2 before its store went back.
    f.generation(
        2,
        vec![
            f.version(NAME, "2.0.0", manifest(2), "return 2;"),
            f.version(SECOND, "1.0.0", manifest(1), "return 1;"),
        ],
    );
    f.activate();
    for consumers in [Value::Null, json!(["prefrontal"]), json!(["basal", 42])] {
        active_consumers(&f, consumers.clone());
        f.apply().unwrap();
        assert_eq!(f.installed(), [(ID.into(), 1)], "{consumers}");
    }

    active_consumers(&f, json!(["basal", "prefrontal"]));
    let before = f.module.rt.catalog_progress().unwrap();
    f.entorhinal.blob_failures.store(1, Ordering::Release);
    assert!(matches!(f.apply(), Err(Failure::Read(_))));
    assert_eq!(f.module.rt.catalog_progress().unwrap(), before);

    f.apply().unwrap();
    assert_eq!(
        f.installed(),
        [("example--flow-note".into(), 1), (ID.into(), 2)]
    );
    let progress = f.module.rt.catalog_progress().unwrap();
    assert_eq!((progress.committed, progress.acked), (2, 2));
    assert_eq!(
        progress.committed_id.as_deref(),
        Some("generation:install:fixture-2")
    );
    assert_eq!(f.count("catalog.ack_activation"), 1, "only generation 1");

    let writes = f.module.rt.store().write_transactions_for_test();
    let blobs = f.count("catalog.read_blob");
    f.apply().unwrap();
    assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
    assert_eq!(f.count("catalog.read_blob"), blobs);
    assert_eq!(f.diagnostics(), json!([]));
}

#[test]
fn catalog_consumer_unreadable_active_target_changes_nothing() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    f.generation(
        2,
        vec![f.version(SECOND, "1.0.0", manifest(1), "return 1;")],
    );
    f.activate();
    active_consumers(&f, json!(["basal"]));
    f.entorhinal.generation.lock().unwrap()["active"]["closure"][0]["name"] = json!(42);
    let writes = f.module.rt.store().write_transactions_for_test();
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
    assert_eq!(f.diagnostics(), json!([]));
}

#[test]
fn catalog_consumer_keeps_a_committed_target_that_was_withdrawn_before_activation() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    f.activate();
    active_consumers(&f, json!(["basal", "prefrontal"]));
    let older = f.entorhinal.generation.lock().unwrap().clone();
    f.generation(2, vec![f.version(NAME, "2.0.0", manifest(2), "return 2;")]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 2)]);

    // Prefrontal hasn't acknowledged generation 2 yet when the selection
    // changes. Until the next target is ready, only the older one is listed.
    *f.entorhinal.generation.lock().unwrap() = older;
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 2)]);
    assert_eq!(f.module.rt.catalog_progress().unwrap().committed, 2);
}

#[test]
fn catalog_consumer_delayed_read_cannot_reinstall_a_removed_root() {
    for delay_wire_read in [true, false] {
        let f = Fixture::new();
        model_op(&f, OpKind::Query);
        f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
        f.apply().unwrap();
        f.generation(
            2,
            vec![f.version(NAME, "2.0.0", model_manifest(2), "return 2;")],
        );
        let (enter_tx, enter_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        if delay_wire_read {
            *f.entorhinal.delayed_read.lock().unwrap() = Some((enter_tx, release_rx));
        } else {
            // Pause preparation after the wire reply has passed the early check.
            *f.catalog.before_agent.lock().unwrap() = Some(Box::new(move || {
                enter_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
        }
        std::thread::scope(|s| {
            let delayed = s.spawn(|| f.apply().unwrap());
            enter_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            f.generation(3, vec![]);
            f.apply().unwrap();
            f.activate();
            f.apply().unwrap();
            release_tx.send(()).unwrap();
            delayed.join().unwrap();
        });
        assert!(
            f.installed().is_empty(),
            "delay_wire_read={delay_wire_read}"
        );
        let progress = f.module.rt.catalog_progress().unwrap();
        assert_eq!(progress.committed, 2);
        assert_eq!(progress.acked, 2);
        assert_eq!(
            progress.committed_id.as_deref(),
            Some("generation:install:fixture-3")
        );
        assert_eq!(
            f.count("catalog.read_blob"),
            if delay_wire_read { 1 } else { 2 }
        );
        assert_eq!(f.count("catalog.ack_activation"), 2);
        assert_eq!(
            f.count("catalog.install_generation"),
            5,
            "the overtaken read must be retried"
        );
    }
}

#[test]
fn catalog_consumer_empty_flow_closure_settles_without_ack() {
    let f = Fixture::new();
    f.generation(1, vec![plugin()]);
    f.apply().unwrap();
    let progress = f.module.rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, 1);
    assert_eq!(progress.acked, 1);
    assert!(f.installed().is_empty());
    assert_eq!(f.count("catalog.read_blob"), 0);
    assert_eq!(f.count("catalog.ack_activation"), 0);
}

fn seed_stale_ack(f: &Fixture, code: &str) {
    let id = "generation:install:fixture-1025";
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_generation SET committed=1025, committed_id=?1, acked=0",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
    f.entorhinal.ack_replies.lock().unwrap().insert(
        id.into(),
        Err(WireError::Refused {
            code: code.into(),
            message: "fixture refusal".into(),
        }),
    );
    f.generation(
        1026,
        vec![f.version(NAME, "2.0.0", card_manifest(2), "return 2;")],
    );
}

#[test]
fn catalog_consumer_drops_each_terminal_ack_before_reading_the_replacement() {
    for code in ["caller_forbidden", "invalid_transition", "plan_stale"] {
        let f = Fixture::new();
        seed_stale_ack(&f, code);
        let (entered, read_started) = std::sync::mpsc::channel();
        let (release_read, release) = std::sync::mpsc::channel();
        *f.entorhinal.delayed_read.lock().unwrap() = Some((entered, release));
        std::thread::scope(|s| {
            let apply = s.spawn(|| f.apply());
            read_started.recv_timeout(Duration::from_secs(5)).unwrap();
            let progress = f.module.rt.catalog_progress().unwrap();
            release_read.send(()).unwrap();
            assert_eq!(progress.committed, 1025, "{code}");
            assert_eq!(progress.acked, 1025, "{code} must settle before the read");
            apply.join().unwrap().unwrap();
        });
        assert_eq!(
            f.module.rt.catalog_progress().unwrap().acked,
            1026,
            "{code}"
        );
        assert_eq!(f.installed(), [(ID.into(), 2)], "{code}");
        assert_eq!(f.count("catalog.install_generation"), 1, "{code}");
        assert_eq!(f.count("catalog.ack_activation"), 2, "{code}");
    }
}

#[test]
fn catalog_consumer_rereads_when_a_new_ack_is_refused() {
    let f = Fixture::new();
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    f.generation(2, vec![]);
    f.entorhinal.ack_replies.lock().unwrap().insert(
        "generation:install:fixture-2".into(),
        Err(WireError::Refused {
            code: "plan_stale".into(),
            message: "fixture refusal".into(),
        }),
    );
    let (entered, read_started) = std::sync::mpsc::channel();
    let (release_read, release) = std::sync::mpsc::channel();
    *f.entorhinal.delayed_read.lock().unwrap() = Some((entered, release));
    std::thread::scope(|s| {
        let apply = s.spawn(|| f.apply());
        read_started.recv_timeout(Duration::from_secs(5)).unwrap();
        f.generation(
            3,
            vec![f.version(SECOND, "1.0.0", manifest(1), "return 3;")],
        );
        release_read.send(()).unwrap();
        apply.join().unwrap().unwrap();
    });
    f.activate();
    f.apply().unwrap();
    assert_eq!(f.installed(), [("example--flow-note".into(), 1)]);
    assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 3);
    assert_eq!(f.count("catalog.install_generation"), 4);
    assert_eq!(
        f.count("catalog.ack_activation"),
        3,
        "the empty ready closure needed an ack attempt because a flow was installed"
    );
}

#[test]
fn catalog_consumer_startup_installs_a_new_ready_id_at_the_stored_journal_generation() {
    let f = Fixture::new();
    let rt = &f.module.rt;
    let previous_id = "generation:install:1cec6092";
    let ready_id = "generation:install:992b465c";
    let keeper = "@cortexkit/flow-memory-keeper-list";
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_generation SET committed=1033, committed_id=?1, acked=1033",
                [previous_id],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(f.installed().is_empty());

    f.generation(
        1033,
        vec![f.version(keeper, "2.0.0", manifest(2), "return 2;")],
    );
    f.entorhinal.generation.lock().unwrap()["ready"][0]["generation_id"] = json!(ready_id);
    let worker = Worker::start(
        rt.clone(),
        f.entorhinal.clone(),
        f.module.catalog_findings.clone(),
        None,
        &f.module.fatal,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while rt.catalog_progress().unwrap().acked != 1034 {
        assert!(
            Instant::now() < deadline,
            "startup did not acknowledge the new ready id at the unchanged registry generation"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(worker);
    let progress = rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, 1034);
    assert_eq!(progress.committed_id.as_deref(), Some(ready_id));
    assert_eq!(f.installed(), [(wire::map_name(keeper).unwrap(), 2)]);
    let requests = f.entorhinal.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0]["method"], "catalog.install_generation");
    assert_eq!(requests[1]["method"], "catalog.read_blob");
    assert_eq!(requests[2]["method"], "catalog.ack_activation");
    assert_eq!(requests[2]["params"]["generation"], ready_id);
}

#[test]
fn a_panic_of_either_catalog_thread_ends_the_program() {
    for thread in ["catalog-status", "catalog-installs"] {
        let f = Fixture::new();
        let entorhinal = f.entorhinal.clone();
        if thread == "catalog-status" {
            // The peer has no stream to hand out, and panics when it is asked.
            *entorhinal.status_watch.lock().unwrap() = Some(StatusWatchPeer {
                opens: std::sync::mpsc::channel().0,
                streams: VecDeque::new(),
            });
        } else {
            // A poisoned lock makes the peer panic when the set is read.
            let _ = std::thread::spawn(move || {
                let _held = entorhinal.generation.lock().unwrap();
                panic!("poisoning the install set");
            })
            .join();
        }
        let worker = Worker::start(
            f.module.rt.clone(),
            f.entorhinal.clone(),
            f.module.catalog_findings.clone(),
            None,
            &f.module.fatal,
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        let why = loop {
            if let Some(why) = f.module.fatal.get() {
                break why;
            }
            assert!(Instant::now() < deadline, "nobody noticed the panic");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(why.contains(thread), "{why}");
        drop(worker);
    }
}

#[test]
fn catalog_consumer_startup_recovers_from_a_pending_ack_for_a_non_consumer() {
    let f = Fixture::new();
    seed_stale_ack(&f, "caller_forbidden");
    let worker = Worker::start(
        f.module.rt.clone(),
        f.entorhinal.clone(),
        f.module.catalog_findings.clone(),
        None,
        &f.module.fatal,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while f.module.rt.catalog_progress().unwrap().acked != 1026 {
        assert!(
            Instant::now() < deadline,
            "startup did not advance past the refused acknowledgement"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(worker);
    assert_eq!(f.module.fatal.get(), None, "a stopped worker didn't panic");
    assert_eq!(f.installed(), [(ID.into(), 2)]);
    let requests = f.entorhinal.requests.lock().unwrap();
    let sequence: Vec<_> = requests
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap(),
                request["params"]["generation"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        sequence,
        [
            (
                "catalog.ack_activation",
                Some("generation:install:fixture-1025")
            ),
            ("catalog.install_generation", None),
            ("catalog.read_blob", None),
            (
                "catalog.ack_activation",
                Some("generation:install:fixture-1026")
            ),
        ]
    );
    drop(requests);
    let params = ensure_params(1027);
    let result = ensure(&f.module, params.clone()).unwrap();
    assert_eq!(result["state"], "pending");
    let sample = json!({"request":{"method":"flow.instance.ensure","params":params},"response":{"result":result}});
    let directory = "catalog-ack-recovery-v1";
    let name = "ensure-recovered.json";
    vector_in(directory, name, &sample);
    if std::env::var_os("BASAL_RECORD_CATALOG_VECTORS").is_none() {
        vector_checksum(directory, name);
    }
}

#[test]
fn catalog_consumer_retry_warnings_are_rate_limited_by_generation_and_code() {
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    let mut warnings = RetryWarnings::default();
    let generation = "generation:install:fixture-1";
    let unavailable = |generation, message: &str| {
        Retry::new(
            Some(generation),
            WireError::Refused {
                code: "unavailable".into(),
                message: message.into(),
            },
        )
    };
    let start = Instant::now();
    let delay = Duration::from_millis(250);
    warnings.log_retry(&unavailable(generation, "first"), delay, start);
    warnings.log_retry(
        &Retry::new(Some(generation), WireError::TimedOut("lost".into())),
        delay,
        start,
    );
    warnings.log_retry(
        &unavailable("generation:install:fixture-2", "first"),
        delay,
        start,
    );
    warnings.log_retry(
        &unavailable(generation, "different message"),
        delay,
        start + Duration::from_secs(3599),
    );
    warnings.log_retry(
        &unavailable(generation, "first"),
        delay,
        start + Duration::from_secs(3600),
    );
    let logs = logs.0.lock().unwrap();
    let warned: Vec<_> = logs
        .iter()
        .filter(|(level, _)| *level == tracing::Level::WARN)
        .map(|(_, fields)| fields.as_str())
        .collect();
    assert_eq!(warned.len(), 4, "{warned:?}");
    assert!(warned[0].contains(generation) && warned[0].contains("code=\"unavailable\""));
    assert!(warned[1].contains(generation) && warned[1].contains("code=\"reply_timeout\""));
    assert!(
        warned[2].contains("generation:install:fixture-2")
            && warned[2].contains("code=\"unavailable\"")
    );
    assert_eq!(warned[3], warned[0]);
    assert_eq!(
        logs.iter()
            .filter(|(level, _)| *level == tracing::Level::DEBUG)
            .count(),
        5
    );
}

#[test]
fn catalog_consumer_restarts_after_commit_and_retries_only_the_ack() {
    let f = Fixture::new();
    let flow = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    f.generation(1, vec![flow]);
    f.entorhinal.ack_failures.store(1, Ordering::Release);
    let writes = f.module.rt.store().write_transactions_for_test();
    assert!(matches!(
        f.apply(),
        Err(Failure::Read(WireError::TimedOut(_)))
    ));
    assert_eq!(
        f.module.rt.store().write_transactions_for_test(),
        writes + 1
    );
    let progress = f.module.rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, 1);
    assert_eq!(progress.acked, 0);
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    let Fixture {
        module,
        catalog,
        entorhinal,
        consent,
        dir,
    } = f;
    drop(module);
    let reopened = Fixture::open(
        &dir.0.join("store.db"),
        catalog,
        entorhinal.clone(),
        consent,
    );
    let writes = reopened.rt.store().write_transactions_for_test();
    refresh(
        &reopened.rt,
        entorhinal.as_ref(),
        &reopened.catalog_findings,
        &Wake::default(),
        || reopened.wake_catalog_filer(),
    )
    .unwrap();
    assert_eq!(reopened.rt.catalog_progress().unwrap().acked, 1);
    assert_eq!(
        reopened.rt.store().write_transactions_for_test(),
        writes + 1,
        "only the ack watermark was written"
    );
    let requests = entorhinal.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r["method"] == "catalog.read_blob")
            .count(),
        1
    );
    let acknowledgements: Vec<_> = requests
        .iter()
        .filter(|r| r["method"] == "catalog.ack_activation")
        .collect();
    assert_eq!(acknowledgements.len(), 2);
    assert_eq!(acknowledgements[0], acknowledgements[1]);
}

fn vector_checksum(directory: &str, name: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(directory);
    let bytes = std::fs::read(dir.join(name)).unwrap();
    let checksum = format!("{}  {name}", wire::sha256(&bytes));
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert!(
        sums.lines().any(|line| line == checksum),
        "{directory}/{name} does not match SHA256SUMS"
    );
}

fn flow_vector_directory(name: &str) -> &'static str {
    match name {
        "check-reply.json" => "catalog-flows-v1.6",
        "ensure-catalog-install-replaced-pending.json"
        | "ensure-catalog-install.json"
        | "ensure-declined.json"
        | "ensure-ensured.json"
        | "ensure-out-of-bound-pending.json"
        | "ensure-pending.json"
        | "ensure-require-covered-repeat.json"
        | "ensure-require-covered.json"
        | "ensure-template-defaults.json" => "catalog-flows-v1.7",
        _ if name.starts_with("flow-copy-changed-") => "catalog-flows-v1.7",
        _ => "catalog-flows-v1",
    }
}

fn vector(name: &str, value: &Value) {
    let directory = flow_vector_directory(name);
    vector_in(directory, name, value);
    if name == "check-reply.json" && std::env::var_os("BASAL_RECORD_CATALOG_VECTORS").is_none() {
        vector_checksum("catalog-flows-v1", name);
        vector_checksum(directory, name);
    }
}

fn vector_in(directory: &str, name: &str, value: &Value) {
    let text = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    if let Some(dir) = std::env::var_os("BASAL_RECORD_CATALOG_VECTORS") {
        let dir = PathBuf::from(dir);
        let dir = if dir.is_absolute() {
            dir
        } else {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(dir)
        };
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), text).unwrap();
    } else {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(directory)
            .join(name);
        assert_eq!(std::fs::read_to_string(path).unwrap(), text, "{name}");
    }
}

fn handler_sample(f: &Fixture, method: &str, params: Value) -> Value {
    let result = f.module.handle(&caller(), method, params.clone()).unwrap();
    json!({"request":{"method":method,"params":params},"response":{"result":result}})
}

fn ensure_sample(f: &Fixture, name: &str, generation: i64) -> OpResult {
    ensure_sample_with_params(f, name, ensure_params(generation))
}

fn ensure_sample_with_params(f: &Fixture, name: &str, params: Value) -> OpResult {
    let result = ensure(&f.module, params.clone());
    let response = match &result {
        Ok(value) => json!({"result":value}),
        Err(error) => {
            let mut response = json!({"error":{"code":error.code,"message":error.message}});
            if let Some(detail) = &error.detail {
                response["error"]["detail"] = detail.clone();
            }
            response
        }
    };
    vector(
        name,
        &json!({"request":{"method":"flow.instance.ensure","params":params},"response":response}),
    );
    result
}

#[test]
fn catalog_ensure_records_real_handler_replies() {
    let f = Fixture::new();
    let id = basal_core::packages::instance_id(ID, AGENT);
    assert_eq!(
        ensure_sample(&f, "ensure-not-installed.json", 1).unwrap()["state"],
        "not_installed"
    );
    f.generation(
        1,
        vec![f.version(NAME, "1.0.0", card_manifest(1), "return 1;")],
    );
    f.apply().unwrap();
    let pending = ensure_sample(&f, "ensure-pending.json", 2).unwrap();
    assert_eq!(pending["state"], "pending");
    let card = copy_cards::filed(&f.module, &pending);
    assert!(
        f.consent
            .decide(card, basal_host::consent::CardDecision::Reject, "operator")
    );
    let declined = ensure_sample(&f, "ensure-declined.json", 2).unwrap();
    assert_eq!(
        declined,
        json!({"flow_id":id,"generation":2,"state":"declined","card_id":card,"seq":copy_cards::event_number(2)})
    );
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap()["state"],
        "declined"
    );
    let next = ensure(&f.module, ensure_params(3)).unwrap();
    assert_eq!(next["state"], "pending");
    assert_ne!(next["card_id"], pending["card_id"]);
    let next_card = copy_cards::filed(&f.module, &next);
    assert!(f.consent.decide(
        next_card,
        basal_host::consent::CardDecision::Approve,
        "operator"
    ));
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap(), next);
    let accepted = ensure_sample(&f, "ensure-ensured.json", 4).unwrap();
    assert_eq!(
        accepted,
        json!({"flow_id":id,"generation":4,"state":"ensured","version":1,"seq":copy_cards::event_number(4)})
    );
    // Keep v1 serving so its revocation is distinct from revoking the target.
    let mut wider = card_manifest(2);
    wider["net"] = json!({"fetch":[{"host":"example.com"}]});
    wider["changes"] = json!("The new version can fetch example.com.");
    f.generation(2, vec![f.version(NAME, "2.0.0", wider, "return 2;")]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 2)]);
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({
                "package":ID,"version":1,"state":"revoked","observed_at_ms":20001
            }),
        )
        .unwrap();
    assert_eq!(
        ensure_sample(&f, "ensure-version-revoked.json", 5)
            .unwrap_err()
            .code,
        "version_revoked"
    );
    assert_eq!(ensure(&f.module, ensure_params(4)).unwrap(), accepted);
    let mut covered = ensure_params(4);
    covered["require_covered"] = json!(true);
    assert_eq!(ensure(&f.module, covered).unwrap(), accepted);
    f.module.rt.store().read(|c| {
        let row: (i64, i64) = c.query_row("SELECT generation,(SELECT count(*) FROM catalog_copy_cards) FROM catalog_ensure_generations", [], |r| Ok((r.get(0)?, r.get(1)?)))?;
        assert_eq!(row, (4, 3));
        Ok(())
    }).unwrap();
    f.generation(3, vec![]);
    f.activate();
    f.apply().unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(5)).unwrap()["state"],
        "not_installed"
    );
    f.module.rt.store().read(|c| {
        assert!(c.query_row("SELECT revoked_at IS NOT NULL AND installed=0 FROM catalog_installs WHERE package=?1 AND version=1", [ID], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
}

#[test]
fn catalog_consumer_records_real_handler_replies_and_generation_read() {
    let f = Fixture::new();
    let v1 = f.version(NAME, "1.0.0", manifest(1), "return 1;");
    f.generation(1, vec![plugin(), v1]);
    f.apply().unwrap();
    vector(
        "install-generation-read.json",
        f.entorhinal
            .generation_read
            .lock()
            .unwrap()
            .as_ref()
            .unwrap(),
    );

    let mut next = manifest(2);
    next["state_epoch"] = json!(2);
    next["net"] = json!({"fetch":[{"host":"example.com"}]});
    let update = f.version(NAME, "1.1.0", next, "return 2;");
    let mut dependency = f.version(SECOND, "2.0.0", manifest(3), "return 'dependency';");
    dependency["root"] = json!(false);
    dependency["range"] = Value::Null;
    let params = check_params(&[update, dependency]);
    let check = handler_sample(&f, "catalog_consumer.check", params.clone());
    let prefetch = handler_sample(&f, "catalog_consumer.prefetch", params.clone());
    let result = &check["response"]["result"];
    assert_eq!(result["ok"], true);
    assert_eq!(result["card_facts"][NAME]["version"], 2);
    assert_eq!(result["card_facts"][NAME]["basal_id"], ID);
    assert!(result["card_facts"][NAME].get("asks").is_none());
    assert_eq!(
        result["card_facts"][NAME]["update"],
        json!({"wider":true,"clears_values":true,
        "growth":[{"kind":"web_host_added","item":"example.com"}]})
    );
    assert_eq!(result["card_facts"][SECOND]["version"], 3);
    assert!(result["card_facts"][SECOND].get("update").is_none());
    let section = result["card_section"].as_str().unwrap();
    assert_eq!(section, flow_view::EXISTING_CARD_SECTION);
    assert_eq!(
        section
            .lines()
            .filter(|line| *line == "Runs as: nothing runs until you turn it on for a Fonso")
            .count(),
        2
    );
    assert!(
        section
            .lines()
            .any(|line| line == "Updates version 1, installed on your computers")
    );
    assert_eq!(prefetch["response"]["result"], json!({"ready":true}));
    assert!(
        f.module
            .handle(&Caller::Core, "catalog_consumer.check", params)
            .is_err()
    );
    assert_eq!(
        f.installed(),
        [(ID.into(), 1)],
        "check and prefetch are read only"
    );
    vector(
        "check-reply.json",
        &json!({"check":check,"prefetch":prefetch}),
    );

    let conflict = f.version(NAME, "1.0.1", manifest(1), "return 'changed';");
    let refusal = handler_sample(&f, "catalog_consumer.check", check_params(&[conflict]));
    assert_eq!(
        refusal["response"]["result"]["refusals"][0]["field"],
        "version"
    );
    vector("check-refused-version.json", &refusal);
}
