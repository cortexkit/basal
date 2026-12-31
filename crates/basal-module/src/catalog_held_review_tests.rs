use super::*;

use basal_core::catalog_consumer::held::{EvidenceWrite, GenerationEvidence, HeldCommit};
use basal_core::restore_at_rest;
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::consent::{Consent, ConsentError, DecisionSink};
use basal_host::core_consent::CoreConsent;
use subc_client_rs::test_support::{BindIdentity, FrameType, ModuleHarness, RouteTarget};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::Principal;
use subc_protocol::scope::{ScopeKind, ScopeStamp};

#[path = "catalog_held_refresh_tests.rs"]
mod refresh_cases;
#[path = "catalog_released_refresh_tests.rs"]
mod released_reader;
#[path = "catalog_held_service_tests.rs"]
mod service;

const INCARNATION: &str = "41414141414141414141414141414141";
const SCRIPT: &str = "return 'same script';";
const TIMEOUT: Duration = Duration::from_secs(5);

type BlobBarrier = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);
type ObserveRequest = Box<dyn FnMut(&str) + Send>;
type BoundedRead =
    Box<dyn Fn(&str, &str, Value, Duration) -> Result<Value, WireError> + Send + Sync>;

struct ReviewTransport {
    entorhinal: Arc<Entorhinal>,
    next_blob: Mutex<Option<BlobBarrier>>,
    generation_gate: Mutex<Option<tokio::sync::mpsc::UnboundedSender<ReadPermit>>>,
    observe_request: Mutex<Option<ObserveRequest>>,
    bounded_read: Option<BoundedRead>,
    cached_catalog: Option<Arc<CatalogSnapshot>>,
}

type ReadPermit = std::sync::mpsc::Sender<()>;

impl Transport for ReviewTransport {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.cached_catalog.clone()
    }

    fn catalog(&self) -> Result<Value, WireError> {
        assert_not_in_store_write();
        Ok(
            json!({"modules":[{"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}]}),
        )
    }

    fn management(&self, module: &str, method: &str, params: Value) -> Result<Value, WireError> {
        if method == "catalog.install_generation" {
            let gate = lock(&self.generation_gate).clone();
            if let Some(gate) = gate {
                let (permit, waiting) = std::sync::mpsc::channel();
                gate.send(permit).unwrap();
                waiting.recv_timeout(TIMEOUT).unwrap();
            }
        }
        if method == "catalog.read_blob" {
            let barrier = self.next_blob.lock().unwrap().take();
            if let Some((entered, release)) = barrier {
                entered.send(()).unwrap();
                release.recv_timeout(TIMEOUT).unwrap();
            }
        }
        let reply = self.entorhinal.management(module, method, params);
        if let Some(observe) = self.observe_request.lock().unwrap().as_mut() {
            observe(method);
        }
        reply
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        if let Some(read) = &self.bounded_read {
            return read(module, method, params, timeout);
        }
        self.entorhinal
            .management_with_timeout(module, method, params, timeout)
    }

    fn open_catalog_status_watch(
        &self,
        token: Option<&str>,
    ) -> Result<Option<Box<dyn wire::StatusSubscription>>, WireError> {
        self.entorhinal.open_catalog_status_watch(token)
    }

    fn tool(&self, module: &str, op: &str, args: Value, key: &str) -> Result<Value, WireError> {
        self.entorhinal.tool(module, op, args, key)
    }

    fn module_turned_off(&self, module: &str) -> bool {
        self.entorhinal.module_turned_off(module)
    }
}

struct UnattachedConsent(CoreConsent);

impl Consent for UnattachedConsent {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        self.0.install_catalog()
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {
        panic!("a held module must not attach a consent sink")
    }
}

struct Held {
    module: Arc<Module>,
    transport: Arc<ReviewTransport>,
    catalog: Arc<CheckedCatalog>,
    _dir: TestDir,
}

impl Held {
    fn open(fixture: Fixture) -> Self {
        let (catalog, transport, dir) = Self::stage(fixture);
        let module = Self::serving_module(catalog.clone(), transport.clone());
        Self {
            module,
            transport,
            catalog,
            _dir: dir,
        }
    }

    fn stage(fixture: Fixture) -> (Arc<CheckedCatalog>, Arc<ReviewTransport>, TestDir) {
        let (catalog, transport, dir) = Self::stop_fixture(fixture);
        // A staged backup contains the store but not the serving run log.
        std::fs::remove_dir_all(dir.0.join("run-log")).unwrap();
        prepare_restore(
            &transport.entorhinal.db,
            "catalog-held-review",
            FIXTURE_START_MS,
        );
        (catalog, transport, dir)
    }

    fn stop_fixture(fixture: Fixture) -> (Arc<CheckedCatalog>, Arc<ReviewTransport>, TestDir) {
        let Fixture {
            module,
            catalog,
            entorhinal,
            dir,
            ..
        } = fixture;
        drop(module);
        let transport = Arc::new(ReviewTransport {
            entorhinal,
            next_blob: Mutex::default(),
            generation_gate: Mutex::default(),
            observe_request: Mutex::default(),
            bounded_read: None,
            cached_catalog: None,
        });
        (catalog, transport, dir)
    }

    fn serving_module(
        catalog: Arc<CheckedCatalog>,
        transport: Arc<ReviewTransport>,
    ) -> Arc<Module> {
        Arc::new(Fixture::open_configured(
            &transport.entorhinal.db,
            catalog,
            transport.clone(),
            Arc::new(UnattachedConsent(CoreConsent::new(transport.clone()))),
            Arc::new(MockHost::new()),
            false,
            (Fixture::config(), Arc::new(NoHooks)),
        ))
    }

    fn restart(self) -> Self {
        drop(self.module);
        let module = Self::serving_module(self.catalog.clone(), self.transport.clone());
        Self { module, ..self }
    }

    async fn harness(&self) -> ModuleHarness {
        let handler = crate::serve::BasalHandler::ready_test(self.module.clone());
        ModuleHarness::start(|_| handler, []).await
    }

    fn block_blob(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        *self.transport.next_blob.lock().unwrap() = Some((entered, blocked));
        (waiting, release)
    }

    fn confirm(&self, package: &Value) {
        let id = "generation:install:held-review";
        let mut entry = package.clone();
        entry["incarnation"] = json!(INCARNATION);
        let reply = json!({
            "generation":3,
            "ready":[],
            "active":{"generation_id":id,"state":"active","consumers":["basal"],"closure":[entry]},
            "locked":[{"name":package["name"],"incarnation":INCARNATION}]
        });
        let rt = &self.module.rt;
        let store = rt.store();
        let position = store.held_catalog_progress().unwrap().unwrap();
        let read = GenerationEvidence::decode(&reply);
        store.mark_held_catalog_evidence_unsaved();
        assert!(matches!(
            store
                .record_held_catalog_evidence(&position, &read, false)
                .unwrap(),
            EvidenceWrite::Saved { .. }
        ));
        let root = fetch(package, self.transport.as_ref());
        let prepared = rt
            .prepare_held_catalog_root(&position, root)
            .unwrap()
            .unwrap();
        assert!(matches!(
            rt.commit_held_active_catalog_generation(&position, id, &[prepared], &read, false)
                .unwrap(),
            HeldCommit::Applied { .. }
        ));
    }
}

pub(crate) struct RestoreEvidenceFixture(Held);

impl RestoreEvidenceFixture {
    pub(crate) fn new(run: Option<&str>, flows: &[&str], bounded_read: BoundedRead) -> Self {
        Self::with_setup(run, flows, bounded_read, |_| {})
    }

    pub(crate) fn with_setup(
        run: Option<&str>,
        flows: &[&str],
        bounded_read: BoundedRead,
        setup: impl FnOnce(&Module),
    ) -> Self {
        let fixture = Fixture::new();
        for id in flows {
            let installed = fixture
                .module
                .rt
                .install(&basal_core::InstallRequest {
                    script: "return 1;".into(),
                    manifest: json!({
                        "id": id, "version": 1,
                        "purpose": "Check for changes",
                        "explanation": "Return a summary without making any calls.",
                        "trigger": {"schedule": {"interval": "1m"}},
                    })
                    .to_string(),
                    author: AGENT.into(),
                    loop_override: false,
                })
                .unwrap();
            fixture
                .module
                .rt
                .approve(id, 1, &installed.code_hash, "operator")
                .unwrap();
        }
        setup(&fixture.module);
        Self::stage(run, fixture, bounded_read, false)
    }

    pub(crate) fn with_own_computer(
        run: &str,
        bounded_read: BoundedRead,
        setup: impl FnOnce(&Module),
    ) -> Self {
        let fixture = Fixture::new();
        setup(&fixture.module);
        Self::stage(Some(run), fixture, bounded_read, true)
    }

    pub(crate) fn with_catalog_pin(run: &str, bounded_read: BoundedRead) -> Self {
        let fixture = Fixture::new();
        echo_kind(&fixture.catalog, OpKind::Query);
        let package = query_version(&fixture, 1);
        seed(&fixture, "copied-pin", std::slice::from_ref(&package));
        fixture
            .module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,package,approved_version,created_at)
                 VALUES('catalog-template',?1,?2,1,1)",
                    rusqlite::params![AGENT, ID],
                )?;
                tx.execute(
                    "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES('catalog-template','{}','[]',?1)",
                    [i64::MAX],
                )?;
                Ok(())
            })
            .unwrap();
        let held = Self::stage(Some(run), fixture, bounded_read, false);
        held.0.confirm(&package);
        held
    }

    fn stage(run: Option<&str>, fixture: Fixture, bounded_read: BoundedRead, own: bool) -> Self {
        let (catalog, mut transport, dir) = Held::stop_fixture(fixture);
        let scripted = Arc::get_mut(&mut transport).unwrap();
        scripted.bounded_read = Some(bounded_read);
        if own {
            scripted.cached_catalog = Some(
                CatalogSnapshot::from_value(json!({"modules":[{"module_id":"claustrum",
                    "capabilities":{"provides":["secret-flow-install-status/v1"]},
                    "ops":[],"events":[]}]}))
                .unwrap(),
            );
        }
        if let Some(run) = run {
            // The staged backup contains the store but not the serving run log.
            std::fs::remove_dir_all(dir.0.join("run-log")).unwrap();
            prepare_restore_from(&transport.entorhinal.db, run, FIXTURE_START_MS, own);
        }
        Self::open(catalog, transport, dir)
    }

    fn open(catalog: Arc<CheckedCatalog>, transport: Arc<ReviewTransport>, dir: TestDir) -> Self {
        let module = Arc::new(Fixture::open_configured(
            &transport.entorhinal.db,
            catalog.clone(),
            transport.clone(),
            Arc::new(CoreConsent::new(transport.clone())),
            Arc::new(MockHost::new()),
            false,
            (Fixture::config(), Arc::new(NoHooks)),
        ));
        Self(Held {
            module,
            transport,
            catalog,
            _dir: dir,
        })
    }

    pub(crate) fn module(&self) -> &Arc<Module> {
        &self.0.module
    }

    pub(crate) fn register_workspace(&self, workspace: &str, owner: &str) {
        self.0.catalog.mock.add_workspace(workspace);
        self.0.catalog.mock.add_agent(owner);
    }

    pub(crate) fn reopen(self) -> Self {
        let Held {
            module,
            catalog,
            transport,
            _dir,
        } = self.0;
        drop(module);
        Self::open(catalog, transport, _dir)
    }
}

fn prepare_restore(db: &Path, run_id: &str, now: i64) {
    prepare_restore_from(db, run_id, now, false);
}

fn prepare_restore_from(db: &Path, run_id: &str, now: i64, this_computer: bool) {
    let staged = basal_core::Store::open(db, Durability::throwaway()).unwrap();
    restore_at_rest::prepare(
        &staged,
        restore_at_rest::Inputs {
            run_id,
            this_computer,
            restored_at_ms: now - 2,
            read_at_ms: now - 1,
        },
    )
    .unwrap();
}

fn fetch(package: &Value, transport: &dyn Transport) -> Root {
    Package::decode(package.clone())
        .unwrap()
        .fetch(
            |digest| wire::read_blob(transport, digest, MAX_ARCHIVE_BYTES).map(Arc::new),
            INCARNATION.into(),
        )
        .unwrap()
        .0
}

fn seed(fixture: &Fixture, id: &str, packages: &[Value]) {
    let rt = &fixture.module.rt;
    let roots = packages
        .iter()
        .map(|package| {
            rt.prepare_catalog_root(fetch(package, fixture.entorhinal.as_ref()))
                .unwrap()
        })
        .collect::<Vec<_>>();
    let seq = rt.catalog_progress().unwrap().committed;
    assert!(matches!(
        rt.commit_active_catalog_generation(seq, id, &roots, &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
}

fn catalog_target() -> RouteTarget {
    RouteTarget::InternalService {
        module_id: "basal".into(),
        service_id: wire::SERVICE_ID.into(),
    }
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

async fn bind(
    harness: &mut ModuleHarness,
    channel: u16,
    target: RouteTarget,
    principal: Principal,
) -> RouteHandle {
    harness
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                target,
                BindIdentity::new("ck", "held-catalog-review"),
            )
            .with_principal(principal),
        )
        .await
}

fn request(op: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":op,"params":params})).unwrap()
}

async fn reply(
    harness: &mut ModuleHarness,
    route: RouteHandle,
    op: &str,
    params: Value,
) -> (FrameType, Value) {
    let corr = harness.send_request(route, request(op, params)).await;
    let frame = tokio::time::timeout(TIMEOUT, harness.read_reply(route, corr))
        .await
        .unwrap();
    (
        frame.header.ty,
        serde_json::from_slice(&frame.body).unwrap(),
    )
}

fn query_version(fixture: &Fixture, version: u32) -> Value {
    let mut definition = manifest(version);
    definition["ops"] = json!([{"module":"mock","op":"echo"}]);
    fixture.version(NAME, &format!("{version}.0.0"), definition, SCRIPT)
}

fn echo_kind(catalog: &CheckedCatalog, kind: OpKind) {
    catalog.mock.set_op(
        "mock",
        "echo",
        OpDecl {
            kind: Some(kind),
            cause_echo: false,
            shell_capable: false,
        },
    );
}

fn params(package: &Value, compact: bool) -> Value {
    let mut params = check_params(std::slice::from_ref(package));
    if compact {
        params["review"] = json!("compact/v2");
    }
    params
}

const CHECK: &str = "catalog_consumer.check";
const PREFETCH: &str = "catalog_consumer.prefetch";

fn ordinary_reply(fixture: &Fixture, params: Value) -> Value {
    fixture.module.handle(&caller(), CHECK, params).unwrap()
}

fn asks(reply: &Value, compact: bool) -> Option<&Value> {
    let entry = if compact {
        &reply["flows"][0]
    } else {
        &reply["card_facts"][NAME]
    };
    entry.get("asks")
}

#[tokio::test]
async fn held_review_reply_matches_new_confirmed_and_growing_reviews() {
    // The ordinary reference has no copied rows. It supplies full wire replies
    // for the same package bytes and observed operation kinds, including rendered text.
    let reference = Fixture::new();
    echo_kind(&reference.catalog, OpKind::Query);
    let candidate = query_version(&reference, 3);
    let formats = [false, true];
    let new = formats.map(|compact| ordinary_reply(&reference, params(&candidate, compact)));
    seed(&reference, "reference-v2", &[query_version(&reference, 2)]);
    let update = formats.map(|compact| ordinary_reply(&reference, params(&candidate, compact)));
    echo_kind(&reference.catalog, OpKind::Mutate);
    let growth = formats.map(|compact| ordinary_reply(&reference, params(&candidate, compact)));

    let fixture = Fixture::new();
    echo_kind(&fixture.catalog, OpKind::Query);
    let v3 = query_version(&fixture, 3);
    let v2 = query_version(&fixture, 2);
    let v1 = query_version(&fixture, 1);
    seed(&fixture, "copied-v3", std::slice::from_ref(&v3));
    seed(&fixture, "copied-v1", &[v1]);
    assert_eq!(fixture.installed(), vec![(ID.into(), 1)]);
    let catalog = fixture.catalog.clone();
    let held = Held::open(fixture);
    let mut harness = held.harness().await;
    let route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
    let store = held.module.rt.store();
    let before = store.write_transactions_for_test();
    for (index, compact) in formats.into_iter().enumerate() {
        let (kind, body) = reply(&mut harness, route, CHECK, params(&v3, compact)).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(body, json!({"result":new[index]}));
        let result = &body["result"];
        assert_eq!(result["ok"], true);
        assert!(asks(result, compact).is_none());
        assert!(result["card_facts"][NAME].get("update").is_none());
        assert!(result["flows"][0]["flow"].get("update").is_none());
        assert!(!result["card_section"].as_str().unwrap().contains("v1"));
    }
    assert_eq!(store.write_transactions_for_test(), before);

    held.confirm(&v2);
    let before = store.write_transactions_for_test();
    for (index, compact) in formats.into_iter().enumerate() {
        let (kind, body) = reply(&mut harness, route, CHECK, params(&v3, compact)).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(body, json!({"result":update[index]}));
        assert_eq!(asks(&body["result"], compact), Some(&json!(false)));
        assert_eq!(
            body["result"]["card_facts"][NAME]["update"]["growth"],
            json!([])
        );
    }

    // The old v3 row says echo was a query; it must not hide the live mutation.
    echo_kind(&catalog, OpKind::Mutate);
    for (index, compact) in formats.into_iter().enumerate() {
        let (kind, body) = reply(&mut harness, route, CHECK, params(&v3, compact)).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(body, json!({"result":growth[index]}));
        let result = &body["result"];
        assert!(asks(result, compact).is_none());
        assert_eq!(
            result["card_facts"][NAME]["update"],
            json!({
                "wider":true,"clears_values":false,"growth":[{"kind":"op_mutate","item":"mock.echo"}]
            })
        );
    }
    assert_eq!(store.write_transactions_for_test(), before);
}

#[tokio::test]
async fn held_review_skips_copied_installed_only_when_requested() {
    let fixture = Fixture::new();
    let v1 = query_version(&fixture, 1);
    let v2 = query_version(&fixture, 2);
    seed(&fixture, "copied-v1", std::slice::from_ref(&v1));
    turn_off(&fixture, "mock");
    let held = Held::open(fixture);
    let mut harness = held.harness().await;
    let route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
    let store = held.module.rt.store();
    let before = store.write_transactions_for_test();
    for compact in [false, true] {
        let unskipped = params(&v2, compact);
        let mut skipped = unskipped.clone();
        skipped["skip_codes"] = json!(["module_off"]);
        let (kind, body) = reply(&mut harness, route, CHECK, skipped.clone()).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(
            body,
            json!({"result":{"ok":true,"card_facts":{},"card_section":"","flows":[],
            "skipped":[{"package":NAME,"version":"2.0.0","module":"mock","code":"module_off"}]}})
        );
        let (kind, body) = reply(&mut harness, route, CHECK, unskipped).await;
        assert_eq!(kind, FrameType::Error);
        assert_eq!(body["code"], "catalog_unavailable");

        let mut present = v1.clone();
        present["status"] = json!("present");
        skipped["packages"] = json!([present]);
        let (kind, body) = reply(&mut harness, route, CHECK, skipped).await;
        assert_eq!(kind, FrameType::Response);
        assert_eq!(body["result"]["ok"], true);
        assert!(body["result"].get("skipped").is_none());
        assert_eq!(body["result"]["flows"][0]["version"], "1.0.0");
        assert!(asks(&body["result"], compact).is_none());
    }
    assert_eq!(store.write_transactions_for_test(), before);
}

fn assert_error(kind: FrameType, body: Value, code: &str) {
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    if code == "restore_pending" {
        assert_eq!(body["detail"]["retryable"], true, "{body}");
    }
}

#[tokio::test]
async fn held_review_requires_the_stamped_caller_route_and_valid_marker() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let mut harness = held.harness().await;
    let management = bind(
        &mut harness,
        1,
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        reserved(wire::MODULE),
    )
    .await;
    let admitted = bind(&mut harness, 2, catalog_target(), reserved(wire::MODULE)).await;
    let forbidden = bind(&mut harness, 3, catalog_target(), reserved("callosum")).await;
    let direct = bind(&mut harness, 4, catalog_target(), Principal::Direct).await;
    let mut scoped = RouteBindRequest::new(
        RouteHandle::detached(5, 1),
        catalog_target(),
        BindIdentity::new("ck", "held-catalog-review"),
    )
    .with_principal(reserved(wire::MODULE));
    scoped.scope = Some(ScopeStamp::new(
        reserved(crate::caller::CORE_MODULE),
        "head",
        1,
        ScopeKind::Head,
    ));
    let scoped = harness.bind_route(scoped).await;
    let store = held.module.rt.store();
    let before = store.write_transactions_for_test();
    let traffic = held.transport.entorhinal.requests.lock().unwrap().len();
    for op in [CHECK, PREFETCH] {
        for route in [management, forbidden, direct, scoped] {
            let (kind, body) = reply(
                &mut harness,
                route,
                op,
                check_params(std::slice::from_ref(&package)),
            )
            .await;
            assert_error(kind, body, "restore_pending");
        }
        assert_eq!(
            held.module
                .handle(&caller(), op, json!({"packages":[]}))
                .unwrap_err()
                .code,
            "restore_pending"
        );
    }
    for op in ["flow.instance.live", "flow.instance.ensure"] {
        let (kind, body) = reply(&mut harness, admitted, op, json!({})).await;
        assert_error(kind, body, "unknown_method");
        let (kind, body) = reply(&mut harness, management, op, json!({})).await;
        assert_error(kind, body, "restore_pending");
    }
    assert_eq!(store.write_transactions_for_test(), before);

    for corrupt in [
        "UPDATE meta SET value='not JSON' WHERE key='restore.catalog'",
        "DELETE FROM meta WHERE key='restore.catalog'",
    ] {
        store
            .write(|tx| {
                assert_eq!(tx.execute(corrupt, [])?, 1);
                Ok(())
            })
            .unwrap();
        let before = store.write_transactions_for_test();
        for op in [CHECK, PREFETCH] {
            for params in [
                json!({"packages":[]}),
                check_params(std::slice::from_ref(&package)),
            ] {
                let (kind, body) = reply(&mut harness, admitted, op, params).await;
                assert_error(kind, body, "restore_pending");
            }
        }
        assert_eq!(store.write_transactions_for_test(), before);
    }
    assert_eq!(
        held.transport.entorhinal.requests.lock().unwrap().len(),
        traffic
    );
}

#[tokio::test]
async fn held_review_dispatch_does_not_wait_for_an_independent_download() {
    let fixture = Fixture::new();
    let waiting = query_version(&fixture, 1);
    let candidate = query_version(&fixture, 2);
    let held = Held::open(fixture);
    let mut harness = held.harness().await;
    let route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
    let (downloading, release) = held.block_blob();
    let copy = held.transport.clone();
    // Park the same uncached archive fetch the installer uses, without starting
    // the ordinary installer on the held store.
    let download = tokio::task::spawn_blocking(move || fetch(&waiting, copy.as_ref()));
    tokio::time::timeout(TIMEOUT, downloading)
        .await
        .unwrap()
        .unwrap();
    let (kind, body) = reply(&mut harness, route, CHECK, params(&candidate, false)).await;
    assert_eq!(kind, FrameType::Response);
    assert_eq!(body["result"]["ok"], true);
    let (kind, body) = reply(&mut harness, route, PREFETCH, check_params(&[candidate])).await;
    assert_eq!(
        (kind, body),
        (FrameType::Response, json!({"result":{"ready":true}}))
    );
    release.send(()).unwrap();
    assert_eq!(download.await.unwrap().version, 1);
}

#[tokio::test]
async fn held_review_prefetch_rechecks_after_archive_work() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let mut harness = held.harness().await;
    let route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
    let (downloading, release) = held.block_blob();
    let corr = harness
        .send_request(route, request(PREFETCH, check_params(&[package])))
        .await;
    tokio::time::timeout(TIMEOUT, downloading)
        .await
        .unwrap()
        .unwrap();
    let store = held.module.rt.store();
    store
        .write(|tx| {
            assert_eq!(
                tx.execute("DELETE FROM meta WHERE key='restore.catalog'", [])?,
                1
            );
            Ok(())
        })
        .unwrap();
    let before = store.write_transactions_for_test();
    release.send(()).unwrap();
    let frame = tokio::time::timeout(TIMEOUT, harness.read_reply(route, corr))
        .await
        .unwrap();
    assert_error(
        frame.header.ty,
        serde_json::from_slice(&frame.body).unwrap(),
        "restore_pending",
    );
    assert_eq!(store.write_transactions_for_test(), before);
}
