use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use basal_core::{Durability, NoHooks, Store};
use basal_host::mock::MockHost;
use basal_host::{MockCatalog, MockConsent};
use basal_module::dryrun::DryRunConfig;
use basal_module::module::{Hosts, ModuleConfig};
use basal_module::serve::BasalHandler;
use cortexkit_doctor::Mode;
use cortexkit_doctor::runner::{self, Options};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{Value, json};
use subc_client_rs::test_support::ModuleHarness;
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, Frame, FrameType, Principal, RouteTarget};
use tempfile::TempDir;

const DAMAGED: &str = "The database of Automations is damaged, so automations don't run. Nothing in it was changed. Run `ck doctor`";
const NEWER: &str = "The database of Automations comes from a newer version, so automations don't run. Update CortexKit.";
const LEASE: &str = "Another copy of Automations has its database open. This one starts as soon as the other one has ended.";
#[cfg(unix)]
const OTHER: &str = "Automations can't open its database, so automations don't run. It tries again every 30 seconds. Run `ck doctor`";
const TIMEOUT: Duration = Duration::from_secs(60);
const CHILD_STORE: &str = "BASAL_DAMAGE_TEST_CHILD_STORE";
const STORE_LEASE: &str = "a820ffc03d506451.lease";

struct Fixture {
    home: TempDir,
    store: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let store = home.path().join("cortexkit/basal/store.db");
        fs::create_dir_all(store.parent().unwrap()).unwrap();
        Self { home, store }
    }

    fn doctor(&self, mode: Mode) -> cortexkit_doctor::CheckOutput {
        let program = basal_testkit::dev_binary(env!("CARGO_BIN_EXE_ck-basal"));
        let options = Options::new()
            .with_data_home(self.home.path())
            .with_force_setsid(true);
        runner::check(&program, mode, &options).unwrap()
    }

    fn check_doctor(&self) {
        for mode in [Mode::Quick, Mode::Full] {
            let result = self.doctor(mode);
            assert!(
                result
                    .findings()
                    .iter()
                    .any(|finding| finding.id().as_str() == "store.corrupt")
            );
            assert!(
                result
                    .findings()
                    .iter()
                    .all(|finding| finding.id().as_str() != "store.in_use")
            );
        }
    }
}

fn interrupted_checkpoint(wal_covers_schema: bool) -> Fixture {
    let fixture = Fixture::new();
    drop(Store::open(&fixture.store, Durability::throwaway()).unwrap());
    let seed = fixture.store.with_file_name("seed.db");
    fs::copy(&fixture.store, &seed).unwrap();

    let writer = rusqlite::Connection::open(&seed).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA wal_autocheckpoint=0;
             CREATE TABLE checkpoint_fixture(value TEXT);
             INSERT INTO checkpoint_fixture VALUES ('checkpointed');
             PRAGMA wal_checkpoint(TRUNCATE);
             INSERT INTO checkpoint_fixture VALUES ('committed in WAL');",
        )
        .unwrap();
    if wal_covers_schema {
        // Changing user_version writes page 1 to the WAL without changing the schema.
        writer.execute_batch("PRAGMA user_version=127;").unwrap();
    }
    let wal = fs::read(seed.with_file_name("seed.db-wal")).unwrap();
    let page_size = u32::from_be_bytes(wal[8..12].try_into().unwrap()) as usize;
    let mut frames = wal[32..].chunks_exact(24 + page_size);
    assert!(frames.remainder().is_empty());
    assert!(wal.len() > 32);
    assert_eq!(
        frames.any(|frame| frame[..4] == [0, 0, 0, 1]),
        wal_covers_schema,
        "the fixture must control whether SQLite can recover page 1"
    );

    let mut db = fs::read(&seed).unwrap();
    // Keep the 100-byte SQLite header, including the WAL-mode flag. Damage the
    // schema B-tree header that a later committed frame can replace.
    assert_ne!(db[100], 0);
    db[100] = 0;
    fs::write(&fixture.store, db).unwrap();
    fs::write(fixture.store.with_file_name("store.db-wal"), wal).unwrap();
    fixture
}

fn wal_without_main(empty_main: bool) -> Fixture {
    let fixture = Fixture::new();
    let seed = tempfile::tempdir().unwrap();
    let writer = rusqlite::Connection::open(seed.path().join("store.db")).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA wal_autocheckpoint=0;
             CREATE TABLE sample (n INTEGER);
             PRAGMA wal_checkpoint(TRUNCATE);
             INSERT INTO sample VALUES (42);",
        )
        .unwrap();
    let directory = fixture.store.parent().unwrap();
    for name in ["store.db-wal", "store.db-shm"] {
        fs::copy(seed.path().join(name), directory.join(name)).unwrap();
    }
    assert!(directory.join("store.db-wal").metadata().unwrap().len() > 32);
    if empty_main {
        fs::write(&fixture.store, b"").unwrap();
    }
    fs::create_dir(directory.join("run-log")).unwrap();
    fs::write(directory.join("run-log/kept"), b"existing run data").unwrap();
    fs::write(
        directory.join("store.db-journal"),
        b"existing rollback journal",
    )
    .unwrap();
    fixture
}

fn store_directory_bytes(store: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn snapshot(root: &Path, dir: &Path, entries: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if path.is_dir() {
                entries.insert(relative, None);
                snapshot(root, &path, entries);
            } else {
                entries.insert(relative, Some(fs::read(path).unwrap()));
            }
        }
    }
    let directory = store.parent().unwrap();
    let mut entries = BTreeMap::new();
    snapshot(directory, directory, &mut entries);
    entries
}

fn handler(quick: Duration, attempts: Arc<AtomicUsize>) -> BasalHandler {
    BasalHandler::new(
        Box::new(move |store_path| {
            attempts.fetch_add(1, Ordering::SeqCst);
            let mut pool = basal_module::pool::PoolConfig::beside_current_exe().unwrap();
            pool.warm_spares = 0;
            ModuleConfig {
                dry_run: DryRunConfig::new(store_path.with_file_name("dry-run")),
                store_path,
                durability: Durability::throwaway(),
                runtime: Default::default(),
                pool,
                engine: Default::default(),
            }
        }),
        Box::new(|| Hosts {
            host: Arc::new(MockHost::new()),
            transport: Arc::new(basal_module::unconfigured::UnconfiguredTransport),
            catalog: Arc::new(MockCatalog::standard()),
            consent: Arc::new(MockConsent::default()),
            hooks: Arc::new(NoHooks),
        }),
    )
    .with_startup_retry_intervals(quick, Duration::from_millis(10))
}

fn descriptor(store: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: store.to_str().unwrap().into(),
        },
    }
}

async fn start(handler: &BasalHandler, store: &Path) -> ModuleHarness {
    let ack = serde_json::from_value(json!({
        "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
        "subc_ops": [], "subc_capabilities": [],
        "storage": descriptor(store),
    }))
    .unwrap();
    handler.on_hello_ack(&ack).await;
    handler.start_test_registration(&ack);
    ModuleHarness::start(|_| handler.clone(), []).await
}

async fn health(handler: &BasalHandler, status: &str) -> Value {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let reply = serde_json::to_value(handler.health_answer().await).unwrap();
            if reply["status"] == status {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the module never reported {status}"))
}

async fn bind(
    wire: &mut ModuleHarness,
    index: u16,
    target: RouteTarget,
    principal: &str,
) -> RouteHandle {
    wire.bind_route(
        RouteBindRequest::new(
            RouteHandle::detached(index, 1),
            target,
            BindIdentity::new("test", "basal-store-failure"),
        )
        .with_principal(Principal::Reserved {
            module_id: principal.into(),
        }),
    )
    .await
}

async fn request(wire: &mut ModuleHarness, route: RouteHandle, body: Value) -> Frame {
    let corr = wire
        .send_request(route, serde_json::to_vec(&body).unwrap())
        .await;
    wire.read_reply(route, corr).await
}

async fn assert_restore_here_unreadable(wire: &mut ModuleHarness) {
    let bind = |index, principal| {
        RouteBindRequest::new(
            RouteHandle::detached(index, 1),
            RouteTarget::ManagementSurface {
                module_id: "basal".into(),
            },
            BindIdentity::new("test", "basal-store-failure"),
        )
        .with_principal(principal)
    };
    let route = wire.bind_route(bind(4, Principal::Direct)).await;
    let unadmitted = wire
        .bind_route(bind(
            5,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
        ))
        .await;
    let body = json!({"method":"restore.here","params":{}});
    let accepted = request(wire, route, body.clone()).await;
    assert_eq!(accepted.header.ty, FrameType::Response);
    assert_eq!(
        serde_json::from_slice::<Value>(&accepted.body).unwrap(),
        json!({"here_now":[],"refused":{"code":"here_unreadable"}})
    );
    let refused = request(wire, unadmitted, body).await;
    assert_eq!(refused.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.body).unwrap()["code"],
        "not_permitted"
    );
}

async fn refusals(wire: &mut ModuleHarness, sentence: &str, store_code: &str) {
    let ops = bind(
        wire,
        1,
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        "prefrontal",
    )
    .await;
    let tools = bind(
        wire,
        2,
        RouteTarget::ToolProvider {
            module_id: "basal".into(),
        },
        "prefrontal",
    )
    .await;
    let agent_data = bind(
        wire,
        3,
        RouteTarget::InternalService {
            module_id: "basal".into(),
            service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
        },
        "entorhinal",
    )
    .await;
    for (route, body, code) in [
        (
            ops,
            json!({"method": "flow.list", "params": {}}),
            store_code,
        ),
        (
            ops,
            json!({"method": "flow.overview_watch", "params": {}}),
            store_code,
        ),
        (tools, json!({"name": "flow", "arguments": {}}), store_code),
        (
            tools,
            json!({"name": "codemode", "arguments": {}}),
            store_code,
        ),
        (
            tools,
            json!({"name": "tool.withdraw", "arguments": {}}),
            store_code,
        ),
        (
            agent_data,
            json!({"method": "describe", "params": {}}),
            "unavailable",
        ),
    ] {
        let reply = request(wire, route, body).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{reply:?}");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], code, "{body}");
        assert_eq!(body["message"], sentence, "{body}");
    }
}

async fn failing(handler: &BasalHandler, summary: &str, code: &str) {
    let reply = health(handler, "failing").await;
    assert_eq!(reply["summary"], summary);
    assert_eq!(reply["causes"][0]["code"], code);
    assert!(
        reply["detail"]
            .as_str()
            .is_some_and(|detail| !detail.is_empty() && detail != summary)
    );
}

fn bytes(store: &Path) -> (Vec<u8>, Option<Vec<u8>>) {
    let wal = store.with_file_name("store.db-wal");
    let wal = match fs::read(wal) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("reading the WAL: {error}"),
    };
    (fs::read(store).unwrap(), wal)
}

async fn assert_damaged(fixture: &Fixture) -> (BasalHandler, ModuleHarness) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let handler = handler(Duration::from_secs(10), attempts.clone());
    let before = bytes(&fixture.store);
    let mut wire = start(&handler, &fixture.store).await;
    failing(&handler, DAMAGED, "database_damaged").await;
    refusals(&mut wire, DAMAGED, "store_damaged").await;
    assert_restore_here_unreadable(&mut wire).await;
    fixture.check_doctor();
    drop(
        cortexkit_store::acquire_store_lease(&descriptor(&fixture.store))
            .expect("a failed process must not hold the database lease"),
    );
    assert_eq!(bytes(&fixture.store), before);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "unchanged damage must not reopen"
    );
    (handler, wire)
}

async fn stop(handler: BasalHandler, mut wire: ModuleHarness) {
    wire.shutdown().await;
    assert!(handler.drain().await, "the startup thread did not stop");
}

#[tokio::test]
async fn store_failure_wal_without_main_never_opens_for_writing() {
    for empty_main in [false, true] {
        let fixture = wal_without_main(empty_main);
        let before = store_directory_bytes(&fixture.store);
        // Check a second start as well: there is now a damage marker beside the WAL.
        for _ in 0..2 {
            let attempts = Arc::new(AtomicUsize::new(0));
            let handler = handler(Duration::from_secs(10), attempts.clone());
            let mut wire = start(&handler, &fixture.store).await;
            tokio::select! {
                _ = failing(&handler, DAMAGED, "database_damaged") => (),
                reply = health(&handler, "ok") => panic!("started with a WAL but no usable database (empty main: {empty_main}): {reply}"),
            }
            refusals(&mut wire, DAMAGED, "store_damaged").await;
            fixture.check_doctor();
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                1,
                "unchanged damage must not reopen"
            );
            stop(handler, wire).await;

            let mut after = store_directory_bytes(&fixture.store);
            // Only the writer lease and damage marker may be added or updated.
            after.remove(Path::new(STORE_LEASE));
            after.remove(Path::new(".basal-damage-marker"));
            assert_eq!(after, before, "empty main: {empty_main}");
        }
    }
}

#[test]
fn store_failure_doctor_reports_wal_without_main_before_start() {
    for empty_main in [false, true] {
        let fixture = wal_without_main(empty_main);
        let before = store_directory_bytes(&fixture.store);
        fixture.check_doctor();
        assert_eq!(store_directory_bytes(&fixture.store), before);
    }
}

#[tokio::test]
async fn store_failure_missing_main_without_wal_data_starts_fresh() {
    for wal in [None, Some(vec![]), Some(vec![0; 32])] {
        let fixture = Fixture::new();
        if let Some(wal) = wal {
            fs::write(fixture.store.with_file_name("store.db-wal"), wal).unwrap();
        }
        let handler = handler(Duration::ZERO, Arc::default());
        let wire = start(&handler, &fixture.store).await;
        tokio::select! {
            _ = health(&handler, "ok") => (),
            failure = health(&handler, "failing") => panic!("fresh store was refused: {failure}"),
        }
        stop(handler, wire).await;
        assert!(fixture.store.metadata().unwrap().len() > 0);
    }
}

#[tokio::test]
async fn store_failure_checkpoint_replays_committed_wal() {
    let fixture = interrupted_checkpoint(true);
    let canonical_store = fixture
        .store
        .parent()
        .unwrap()
        .canonicalize()
        .unwrap()
        .join("store.db");
    let key = blake3::hash(canonical_store.as_os_str().as_encoded_bytes());
    let scratch = std::env::temp_dir().join(format!("cortexkit-basal-integrity-{key}"));
    assert!(!scratch.exists());
    let handler = handler(Duration::ZERO, Arc::default());
    let wire = start(&handler, &fixture.store).await;
    tokio::select! {
        _ = health(&handler, "ok") => (),
        failure = health(&handler, "failing") => panic!("recoverable WAL was refused: {failure}"),
    }
    assert!(!scratch.exists(), "serving startup used an integrity copy");
    stop(handler, wire).await;
    let conn = rusqlite::Connection::open(&fixture.store).unwrap();
    let mut stmt = conn
        .prepare("SELECT value FROM checkpoint_fixture ORDER BY rowid")
        .unwrap();
    let values = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(values, ["checkpointed", "committed in WAL"]);
}

#[test]
fn store_failure_checkpoint_is_not_corruption_in_doctor() {
    let fixture = interrupted_checkpoint(true);
    let before = bytes(&fixture.store);
    for mode in [Mode::Quick, Mode::Full] {
        let output = fixture.doctor(mode);
        if mode == Mode::Quick {
            assert!(
                output
                    .findings()
                    .iter()
                    .any(|f| f.id().as_str() == "store.in_use")
            );
        }
        assert!(
            output
                .findings()
                .iter()
                .all(|f| f.id().as_str() != "store.corrupt")
        );
        assert_eq!(bytes(&fixture.store), before);
    }
}

#[tokio::test]
async fn store_failure_checkpoint_wal_cannot_hide_uncovered_damage() {
    let fixture = interrupted_checkpoint(false);
    let before = bytes(&fixture.store);
    let (handler, wire) = assert_damaged(&fixture).await;
    assert!(
        fixture
            .store
            .with_file_name(".basal-damage-marker")
            .is_file()
    );
    stop(handler, wire).await;
    assert_eq!(bytes(&fixture.store), before);
}

#[tokio::test]
async fn store_failure_not_a_database_keeps_even_a_stale_wal() {
    let fixture = Fixture::new();
    fs::write(
        &fixture.store,
        b"this file is not a SQLite database".repeat(32),
    )
    .unwrap();
    fs::write(
        fixture.store.with_file_name("store.db-wal"),
        b"orphaned WAL",
    )
    .unwrap();
    let before = bytes(&fixture.store);
    let registration = serde_json::to_value(basal_module::manifest::manifest()).unwrap();
    assert_ne!(
        registration["ready"], false,
        "the daemon must route calls to the failed handler"
    );
    let (handler, wire) = assert_damaged(&fixture).await;
    stop(handler, wire).await;
    assert_eq!(bytes(&fixture.store), before);
}

#[tokio::test]
async fn store_failure_damage_on_hold_refuses_before_recovery_and_retries_as_held() {
    let fixture = Fixture::new();
    let data = fixture.store.parent().unwrap();
    let store = Arc::new(Store::open(&fixture.store, Durability::throwaway()).unwrap());
    let log = data.join("run-log");
    basal_core::run_cutover::Migration::new(store.clone(), &log, Arc::new(NoHooks))
        .run()
        .unwrap();
    fs::remove_dir_all(&log).unwrap();
    basal_core::restore_at_rest::prepare(
        &store,
        basal_core::restore_at_rest::Inputs {
            run_id: "damaged-held-start",
            this_computer: false,
            restored_at_ms: 100_000,
            read_at_ms: 120_000,
        },
    )
    .unwrap();
    drop(store);
    let pristine = fs::read(&fixture.store).unwrap();
    let mut broken = pristine.clone();
    broken[100] = 0;
    fs::write(&fixture.store, &broken).unwrap();

    let handler = handler(Duration::from_secs(10), Arc::default()).with_store_initializer(
        Box::new(|store, recovered| {
            assert!(matches!(
                store.restore_hold(),
                basal_core::RestoreHold::Held(_)
            ));
            assert!(recovered.is_none());
            Ok(())
        }),
    );
    let mut wire = start(&handler, &fixture.store).await;
    failing(&handler, DAMAGED, "database_damaged").await;
    assert_restore_here_unreadable(&mut wire).await;
    assert_eq!(bytes(&fixture.store), (broken, None));
    assert!(!log.exists());
    assert!(data.join(".basal-damage-marker").is_file());

    let replacement = data.join("healthy.db");
    fs::write(&replacement, pristine).unwrap();
    fs::rename(replacement, &fixture.store).unwrap();
    health(&handler, "ok").await;
    assert!(!log.exists());
    assert!(!data.join(".basal-damage-marker").exists());
    stop(handler, wire).await;
}

#[tokio::test]
async fn store_failure_unfinished_undo_wins_over_damage_and_leaves_the_lock_free() {
    const UNDO: &str = "Undo isn't finished. Run the same Undo again.";
    let fixture = Fixture::new();
    let data = fixture.store.parent().unwrap();
    let pending = data.parent().unwrap().join(".basal.undo.pending");
    fs::write(&pending, b"unfinished Undo").unwrap();
    fs::write(&fixture.store, b"not SQLite").unwrap();
    let before = bytes(&fixture.store);
    let quick = Duration::from_secs(10);
    let handler = handler(quick, Arc::default())
        .with_startup_retry_intervals(quick, Duration::from_millis(250));
    let mut wire = start(&handler, &fixture.store).await;
    let reply = tokio::time::timeout(Duration::from_secs(5), health(&handler, "failing"))
        .await
        .expect("unfinished Undo must not go through quick retries");
    assert_eq!(reply["detail"], UNDO);
    assert_eq!(reply["summary"], UNDO);
    assert_eq!(
        reply["causes"],
        json!([{"code":"restore_undo_pending","group":"wait"}])
    );
    refusals(&mut wire, UNDO, "restore_undo_pending").await;
    assert_eq!(bytes(&fixture.store), before);
    assert!(!data.join(".basal-damage-marker").exists());
    let undo = tokio::time::timeout(TIMEOUT, async {
        loop {
            match basal_module::restore_lock::RestoreLock::acquire(data) {
                Ok(undo) => break undo,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("locking the folder for Undo: {error}"),
            }
        }
    })
    .await
    .expect("an unfinished Undo can take the lock between startup attempts");
    fs::remove_file(pending).unwrap();
    drop(undo);
    // The failed phase still reports Undo until the next attempt finishes.
    tokio::time::timeout(TIMEOUT, async {
        while health(&handler, "failing").await["causes"][0]["code"] != "database_damaged" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("startup should check SQLite after Undo releases the lock");
    failing(&handler, DAMAGED, "database_damaged").await;
    assert!(data.join(".basal-damage-marker").is_file());
    assert_eq!(bytes(&fixture.store), before);
    stop(handler, wire).await;
}

#[tokio::test]
async fn store_failure_malformed_schema_waits_for_a_replacement() {
    let fixture = Fixture::new();
    drop(Store::open(&fixture.store, Durability::throwaway()).unwrap());
    let backup = fixture.store.with_file_name("backup.db");
    fs::copy(&fixture.store, &backup).unwrap();
    rusqlite::Connection::open(&fixture.store)
        .unwrap()
        .execute_batch(
            "CREATE TABLE sample(n INTEGER);
         PRAGMA writable_schema=ON;
         UPDATE sqlite_schema SET sql='CREATE TABLE sample (' WHERE name='sample';",
        )
        .unwrap();
    let (handler, wire) = assert_damaged(&fixture).await;
    fs::rename(backup, &fixture.store).unwrap();
    health(&handler, "ok").await;
    stop(handler, wire).await;
}

#[tokio::test]
async fn store_failure_newer_database_stays_unavailable() {
    let fixture = Fixture::new();
    let store = Store::open(&fixture.store, Durability::throwaway()).unwrap();
    let version = basal_core::schema::program_version() + 1;
    let namespace = basal_core::schema::NAMESPACE;
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix)
                 VALUES (?1, ?2, 0)",
                (namespace, version),
            )?;
            tx.execute(
                "UPDATE cortexkit_schema_needed SET version=?2 WHERE namespace=?1",
                (namespace, version),
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);
    let before = bytes(&fixture.store);
    let attempts = Arc::new(AtomicUsize::new(0));
    let quick = Duration::from_secs(10);
    let handler = handler(quick, attempts.clone())
        .with_startup_retry_intervals(quick, Duration::from_secs(60 * 60));
    let mut wire = start(&handler, &fixture.store).await;
    failing(&handler, NEWER, "database_newer").await;
    refusals(&mut wire, NEWER, "store_unavailable").await;
    assert_restore_here_unreadable(&mut wire).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    stop(handler, wire).await;
    assert_eq!(bytes(&fixture.store), before);
}

#[tokio::test]
async fn store_failure_newer_schema_in_wal_is_never_opened_for_writes() {
    let fixture = Fixture::new();
    drop(Store::open(&fixture.store, Durability::throwaway()).unwrap());
    let seed = fixture.store.with_file_name("seed.db");
    fs::copy(&fixture.store, &seed).unwrap();
    let writer = rusqlite::Connection::open(&seed).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; BEGIN;")
        .unwrap();
    let version = basal_core::schema::program_version() + 1;
    let namespace = basal_core::schema::NAMESPACE;
    writer.execute(
        "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES (?1, ?2, 0)",
        (namespace, version),
    ).unwrap();
    writer
        .execute(
            "UPDATE cortexkit_schema_needed SET version=?2 WHERE namespace=?1",
            (namespace, version),
        )
        .unwrap();
    writer.execute_batch("COMMIT;").unwrap();
    assert_eq!(fs::read(&seed).unwrap(), fs::read(&fixture.store).unwrap());
    fs::copy(
        seed.with_file_name("seed.db-wal"),
        fixture.store.with_file_name("store.db-wal"),
    )
    .unwrap();
    assert!(
        fs::metadata(fixture.store.with_file_name("store.db-wal"))
            .unwrap()
            .len()
            > 32
    );
    let before = bytes(&fixture.store);
    let handler = handler(Duration::ZERO, Arc::default());
    let mut wire = start(&handler, &fixture.store).await;
    failing(&handler, NEWER, "database_newer").await;
    assert_restore_here_unreadable(&mut wire).await;
    stop(handler, wire).await;
    let after = bytes(&fixture.store);
    assert!(after.1 == before.1, "startup changed the WAL");
    assert!(after.0 == before.0, "startup changed the database");
}

#[tokio::test]
async fn store_failure_lease_release_allows_another_attempt() {
    let fixture = Fixture::new();
    let lease = Store::open(&fixture.store, Durability::throwaway()).unwrap();
    let handler = handler(Duration::ZERO, Arc::default());
    let wire = start(&handler, &fixture.store).await;
    failing(&handler, LEASE, "database_in_use").await;
    drop(lease);
    health(&handler, "ok").await;
    stop(handler, wire).await;
}

#[tokio::test]
async fn store_failure_folder_lock_is_reported_as_database_in_use() {
    let fixture = Fixture::new();
    let lock =
        basal_module::restore_lock::RestoreLock::acquire(fixture.store.parent().unwrap()).unwrap();
    let handler = handler(Duration::ZERO, Arc::default());
    let wire = start(&handler, &fixture.store).await;
    failing(&handler, LEASE, "database_in_use").await;
    drop(lock);
    health(&handler, "ok").await;
    stop(handler, wire).await;
}

#[cfg(unix)]
#[tokio::test]
async fn store_failure_unreadable_directory_retries_after_access_returns() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let directory = fixture.store.parent().unwrap();
    let set_mode = |mode| fs::set_permissions(directory, fs::Permissions::from_mode(mode)).unwrap();
    set_mode(0o000);
    if !matches!(fs::metadata(&fixture.store), Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied)
    {
        set_mode(0o700);
        eprintln!("skipped permission denial: the test account can read through mode 000");
        return;
    }
    let handler = handler(Duration::ZERO, Arc::default());
    let wire = start(&handler, &fixture.store).await;
    failing(&handler, OTHER, "start_failed").await;
    set_mode(0o700);
    health(&handler, "ok").await;
    stop(handler, wire).await;
}

struct CrashProcess(Child);

impl CrashProcess {
    async fn wait(&mut self) -> ExitStatus {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the serving process did not exit after reading damage")
    }
}

impl Drop for CrashProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn store_failure_serving_damage_marks_the_store_for_the_next_start() {
    let fixture = Fixture::new();
    // Finish the one-time run-log migration before injecting damage. That
    // migration checks every page, unlike normal startup after it completes.
    let setup = handler(Duration::ZERO, Arc::default());
    let wire = start(&setup, &fixture.store).await;
    health(&setup, "ok").await;
    stop(setup, wire).await;

    let store = Store::open(&fixture.store, Durability::throwaway()).unwrap();
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO revoked_install_ids (install_id) VALUES ('old')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let (page, size) = store
        .read(|conn| {
            let page: u32 = conn.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='revoked_install_ids'",
                [],
                |row| row.get(0),
            )?;
            let size: u32 = conn.pragma_query_value(None, "page_size", |row| row.get(0))?;
            Ok((page as usize, size as usize))
        })
        .unwrap();
    drop(store);
    assert!(page > 1, "the corruption must not hit the schema table");
    let mut before = fs::read(&fixture.store).unwrap();
    let good = before.clone();
    assert_ne!(before[(page - 1) * size], 0);
    before[(page - 1) * size] = 0;
    fs::write(&fixture.store, before).unwrap();
    let observer = rusqlite::Connection::open_with_flags(
        &fixture.store,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let error = observer
        .query_row(
            "SELECT seq,install_id FROM revoked_install_ids WHERE seq>0 ORDER BY seq LIMIT 201",
            [],
            |row| row.get::<_, String>(1),
        )
        .unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseCorrupt)
    );
    drop(observer);

    let mut child = CrashProcess(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "store_damage_crash_child", "--nocapture"])
            .env(CHILD_STORE, &fixture.store)
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    assert_eq!(
        child.wait().await.code(),
        Some(basal_module::fatal::EXIT_STORE_FAILURE)
    );
    let marker = fixture.store.with_file_name(".basal-damage-marker");
    let marker_text = fs::read_to_string(&marker).unwrap();
    let lines: Vec<_> = marker_text.lines().collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0], "1");
    assert!(lines[1].parse::<u64>().unwrap() > 0);
    let before = bytes(&fixture.store);
    let (handler, wire) = assert_damaged(&fixture).await;
    stop(handler, wire).await;
    assert_eq!(bytes(&fixture.store), before);
    assert!(marker.exists());

    // Restoring a checkpointed database also sets its old sidecars aside.
    let wal = fixture.store.with_file_name("store.db-wal");
    let shm = fixture.store.with_file_name("store.db-shm");
    for sidecar in [wal, shm] {
        if sidecar.exists() {
            fs::rename(&sidecar, sidecar.with_extension("preserved")).unwrap();
        }
    }
    let restored = fixture.store.with_file_name("restored.db");
    fs::write(&restored, good).unwrap();
    fs::rename(restored, &fixture.store).unwrap();
    let handler = self::handler(Duration::ZERO, Arc::default());
    let wire = start(&handler, &fixture.store).await;
    health(&handler, "ok").await;
    assert!(
        !marker.exists(),
        "a healthy replacement clears the old marker"
    );
    stop(handler, wire).await;
}

#[tokio::test]
async fn store_damage_crash_child() {
    let Some(store) = std::env::var_os(CHILD_STORE) else {
        return;
    };
    let handler = handler(Duration::ZERO, Arc::default());
    let mut wire = start(&handler, Path::new(&store)).await;
    let ready = tokio::time::timeout(TIMEOUT, async {
        loop {
            let reply = serde_json::to_value(handler.health_answer().await).unwrap();
            if reply["status"] != "degraded" {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the child did not finish starting");
    assert_eq!(ready["status"], "ok", "{ready}");
    let route = bind(
        &mut wire,
        1,
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        "prefrontal",
    )
    .await;
    let reply = request(
        &mut wire,
        route,
        json!({"method": "flow.revoked_install_ids", "params": {}}),
    )
    .await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], "store_failure", "{body}");
    // The operation can return an error before the process exits for the damage.
    std::future::pending::<()>().await;
}
