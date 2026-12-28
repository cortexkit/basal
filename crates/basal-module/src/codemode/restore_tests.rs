use super::*;
use basal_core::codemode::store::{NewRun, Status, Terminal};
use basal_core::{Durability, RestoreHold, restore_at_rest};
use basal_host::run_scope;
use basal_host::transport::{Transport, WireError};
use cortexkit_role_tool_provider::{CallMode, call::ToolCallRequestExt};
use rusqlite::{Transaction, params};
use std::path::PathBuf;
use std::sync::mpsc;
use subc_protocol::{BindIdentity, Principal};

#[path = "late_restore_tests.rs"]
mod late_restore_tests;

const NOW: i64 = 10_000;

#[derive(Default)]
struct Core {
    calls: Mutex<Vec<(String, Value)>>,
    closing: Mutex<Option<mpsc::Sender<()>>>,
}

impl Transport for Core {
    fn catalog(&self) -> Result<Value, WireError> {
        self.management("prefrontal", "catalog", Value::Null)
    }

    fn management(&self, _: &str, op: &str, request: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((op.into(), request.clone()));
        match op {
            "codemode.run_scope.open" => Ok(json!({
                "scope":{"ref":"opened","epoch":21}, "catalog":[],
                "expires_at_ms":request["expires_at_ms"],
            })),
            "codemode.run_scope.close" => {
                if let Some(closing) = self.closing.lock().unwrap().take() {
                    closing.send(()).unwrap();
                }
                Ok(json!({"closed":true,"already_closed":false}))
            }
            _ => Err(WireError::NeverSent(format!("unexpected operation {op}"))),
        }
    }

    fn tool(&self, module: &str, op: &str, request: Value, _: &str) -> Result<Value, WireError> {
        self.management(module, op, request)
    }
}

struct Fixture {
    root: PathBuf,
    clock: Clock,
    core: Arc<Core>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            root: std::env::temp_dir()
                .join(format!("basal-program-isolation-{}", random_id().unwrap())),
            clock: Clock::manual(NOW),
            core: Arc::default(),
        }
    }

    fn staged(&self) -> Store {
        let path = self.root.join("store.db");
        let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
        let log = self.root.join("run-log");
        basal_core::run_cutover::Migration::new(store.clone(), &log, Arc::new(basal_core::NoHooks))
            .run()
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(log).unwrap();
        Store::open(path, Durability::throwaway()).unwrap()
    }

    fn prepare(&self, store: Store) {
        restore_at_rest::prepare(
            &store,
            restore_at_rest::Inputs {
                run_id: "copy",
                this_computer: false,
                restored_at_ms: NOW - 1,
                read_at_ms: NOW - 1,
            },
        )
        .unwrap();
    }

    fn serving(&self) -> Arc<Store> {
        let store =
            Store::open_serving(self.root.join("store.db"), Durability::throwaway()).unwrap();
        assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
        Arc::new(store)
    }

    fn simulate_release_and_reopen(&self) -> Arc<Store> {
        let held = self.serving();
        let id = held.store_id().to_owned();
        held.write(|tx| {
            let key = "restore.program_exclusions";
            let text: String =
                tx.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))?;
            let mut record: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(record["disposition"]["identity"]["store_id"], id);
            record["disposition"] = json!({"state":"released", "store_id":id});
            let body = json!([
                record["version"],
                record["run_id"],
                record["disposition"],
                record["restored_programs_count"],
                record["restored_programs_digest"],
                record["codemode_late_results"],
            ]);
            let mut checksum = blake3::Hasher::new();
            checksum.update(b"basal.restore.program_exclusions.v1\0");
            checksum.update(body.to_string().as_bytes());
            record["checksum"] = json!(checksum.finalize().to_hex().to_string());
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key=?2",
                params![record.to_string(), key],
            )?;
            assert_eq!(
                tx.execute(
                    "DELETE FROM meta WHERE key IN
                ('restore.at_rest','restore.local_initialization')",
                    []
                )?,
                2
            );
            Ok(())
        })
        .unwrap();
        assert!(matches!(held.restore_hold(), RestoreHold::Held(_)));
        drop(held);
        let released =
            Store::open_serving(self.root.join("store.db"), Durability::throwaway()).unwrap();
        assert_eq!(released.store_id(), id);
        assert!(matches!(released.restore_hold(), RestoreHold::Absent));
        Arc::new(released)
    }

    fn start(&self, store: Arc<Store>) -> Codemode {
        let mut pool = crate::pool::PoolConfig::new("missing", crate::process::WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner = Arc::new(crate::pool::ProcessSpawner::codemode(&pool));
        Codemode::new(
            store,
            &crate::module::Hosts {
                host: Arc::new(basal_host::mock::MockHost::new()),
                transport: self.core.clone(),
                catalog: Arc::new(basal_host::catalog::MockCatalog::new()),
                consent: Arc::new(basal_host::consent::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            },
            Pool::new(pool, spawner, self.clock.clone(), Arc::default()),
            &basal_core::Config {
                clock: self.clock.clone(),
                ..Default::default()
            },
        )
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn route(worker: bool) -> crate::tool::Context {
    let (kind, attributes) = if worker {
        ("worker", json!({"on_behalf_of_agent":"agent"}))
    } else {
        ("head", json!({"agent_id":"agent"}))
    };
    crate::tool::Context {
        principal: Principal::Reserved {
            module_id: "broca".into(),
        },
        scope: Some(
            serde_json::from_value(json!({
                "owner":{"kind":"reserved","module_id":"prefrontal"},
                "ref":"invoking-scope","scope_epoch":7,"kind":kind,
                "attributes":attributes,"owner_authorized":true,
            }))
            .unwrap(),
        ),
        bind_identity: BindIdentity::new("broca", "test"),
        call_mode: CallMode::Classic,
        consumer_capabilities: None,
    }
}

fn seed_run(
    tx: &Transaction<'_>,
    id: &str,
    worker: bool,
    result: Option<&str>,
) -> basal_core::Result<()> {
    let terminal = result.map(|value| Terminal {
        status: Status::Completed,
        value: Some(value.into()),
        value_head: None,
        error: None,
        output: String::new(),
        warnings: "[]".into(),
    });
    store::insert_run(
        tx,
        &NewRun {
            run_id: id,
            agent_id: if worker { "" } else { "agent" },
            program: "return 42;",
            catalog: "[]",
            catalog_digest: &"a".repeat(64),
            description: None,
            limits: "{}",
            scope: "{}",
            admitted_at: NOW - 10,
            deadline_ms: NOW + 100,
        },
        None,
    )?;
    if worker {
        tx.execute(
            "UPDATE codemode_runs SET worker_scope='invoking-scope' WHERE run_id=?1",
            [id],
        )?;
    }
    if let Some(terminal) = terminal {
        store::commit_terminal(tx, id, &terminal, NOW - 2)?;
    }
    Ok(())
}

fn seed_carrier(
    tx: &Transaction<'_>,
    id: &str,
    key: &str,
    worker: bool,
    published: bool,
    saved: Option<&str>,
) -> basal_core::Result<()> {
    tx.execute(
        "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published,withdrawal)
         VALUES ('reserved:broca',?1,?2,?3,'reserved:broca',?4,?5)",
        params![key, id, serde_json::to_string(&route(worker).identity()).unwrap(), published, saved],
    )?;
    Ok(())
}

fn keyed(key: &str) -> ToolCallRequest {
    ToolCallRequest::new("codemode", json!({"code":"return 42;"})).with_call_key(key)
}

fn read_on(id: &str) -> ToolCallRequest {
    ToolCallRequest::new("codemode", json!({"run_id":id}))
}

fn withdraw_key(key: &str) -> ToolCallRequest {
    ToolCallRequest::new("tool.withdraw", json!({"call_key":key}))
}

#[test]
fn copied_keyed_programs_never_reattach_read_or_withdraw_saved_data() {
    let f = Fixture::new();
    let store = f.staged();
    let saved =
        json!({"answer":"completed","result_retained":true,"result":"copied secret"}).to_string();
    let cases = [
        (
            false,
            "head-saved",
            run_id("agent", "head-saved"),
            Some(saved.as_str()),
        ),
        (
            true,
            "worker-unsaved",
            worker_run_id("invoking-scope", "worker-unsaved"),
            None,
        ),
        (false, "carrier-only", "another-restored-run".into(), None),
    ];
    store
        .write(|tx| {
            for (worker, key, id, answer) in &cases {
                seed_run(tx, id, *worker, Some("\"copied secret\""))?;
                seed_carrier(tx, id, key, *worker, true, *answer)?;
            }
            Ok(())
        })
        .unwrap();
    f.prepare(store);
    let store = f.serving();
    let codemode = f.start(store.clone());
    let before = store.write_transactions_for_test();
    let unknown = json!({"answer":"completed","outcome":"unknown","result_retained":false});

    for (worker, key, id, _) in &cases {
        let broca = route(*worker);
        let mut other = broca.clone();
        other.principal = Principal::Reserved {
            module_id: "other-carrier".into(),
        };
        let carriers = if *key == "carrier-only" {
            &[][..]
        } else {
            std::slice::from_ref(&other)
        };
        for carrier in std::iter::once(&broca).chain(carriers) {
            for cancelled in [false, true] {
                let refusal = codemode
                    .begin_watched(
                        carrier,
                        &keyed(key),
                        || cancelled,
                        |_| panic!("a copied program entered admission"),
                    )
                    .err()
                    .unwrap();
                let InvocationRefusal::Restored(refusal) = refusal else {
                    panic!("expected a copied-program refusal, got {refusal:?}");
                };
                assert_eq!(refusal.code, "unknown_run");
            }
            assert_eq!(
                codemode.read_on(carrier, &read_on(id)).unwrap_err().code,
                "run_not_found"
            );
            assert_eq!(
                codemode.withdraw(carrier, &withdraw_key(key)).unwrap(),
                unknown
            );
        }
        let mut wrong_scope = broca.clone();
        wrong_scope.scope.as_mut().unwrap().scope_epoch += 1;
        assert!(codemode.withdraw(&wrong_scope, &withdraw_key(key)).is_err());
        assert_eq!(
            codemode.withdraw(&other, &withdraw_key("missing")).unwrap(),
            json!({"answer":"unknown_call"})
        );
        let no_scope = crate::tool::Context {
            scope: None,
            ..other
        };
        assert_eq!(
            codemode.withdraw(&no_scope, &withdraw_key(key)).unwrap(),
            json!({"answer":"unknown_call"})
        );
    }
    let rows = store
        .read(|conn| {
            let mut rows = conn
                .prepare("SELECT call_key,withdrawal FROM codemode_tool_calls ORDER BY call_key")?;
            Ok(rows
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    assert_eq!(
        rows,
        [
            ("carrier-only".into(), None),
            ("head-saved".into(), Some(saved)),
            ("worker-unsaved".into(), None),
        ]
    );
    assert_eq!(store.write_transactions_for_test(), before);
    assert!(f.core.calls.lock().unwrap().is_empty());
    codemode.stop().unwrap();
}

fn seed_owed_scope(tx: &Transaction<'_>, id: &str) -> basal_core::Result<()> {
    let open = run_scope::Open {
        agent_id: Some("agent".into()),
        invoking_scope: run_scope::Scope {
            reference: "invoking-scope".into(),
            epoch: 7,
        },
        run_id: id.into(),
        expires_at_ms: NOW + 100,
        outer_call_key: None,
    };
    tx.execute(
        "INSERT INTO codemode_scopes(run_id,request) VALUES (?1,?2)",
        params![id, serde_json::to_string(&open).unwrap()],
    )?;
    Ok(())
}

#[test]
fn held_reopen_recovers_only_local_programs_scopes_and_unpublished_replies() {
    let f = Fixture::new();
    let staged = f.staged();
    staged
        .write(|tx| {
            seed_run(tx, "copied-running", false, None)?;
            seed_run(tx, "copied-settled", false, Some("43"))?;
            seed_owed_scope(tx, "copied-running")?;
            seed_owed_scope(tx, "copied-settled")?;
            seed_carrier(tx, "copied-settled", "old-key", false, false, None)?;
            Ok(())
        })
        .unwrap();
    f.prepare(staged);

    // Initialize as serving before sowing the state left behind by a crash.
    let initialized = f.serving();
    initialized
        .write(|tx| {
            seed_run(tx, "local-running", false, None)?;
            seed_run(tx, "local-settled", false, Some("42"))?;
            seed_owed_scope(tx, "local-settled")?;
            seed_carrier(tx, "local-settled", "new-key", false, false, None)?;
            Ok(())
        })
        .unwrap();
    drop(initialized);

    let serving = f.serving();
    let codemode = f.start(serving.clone());
    let local = codemode
        .supervisor
        .result("local-running")
        .unwrap()
        .unwrap();
    assert_eq!(local["status"], "interrupted");
    assert_eq!(local["error"]["code"], "basal_restarted");
    let broca = route(false);
    assert!(codemode.read_on(&broca, &read_on("local-settled")).is_ok());
    let page = codemode.late(&broca, json!({})).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "new-key");
    assert_eq!(
        page["entries"][0]["result"]["structuredContent"]["value"],
        42
    );

    let (closing, closed) = mpsc::channel();
    *f.core.closing.lock().unwrap() = Some(closing);
    codemode.supervisor.close_leftovers();
    closed.recv_timeout(Duration::from_secs(5)).unwrap();
    codemode.stop().unwrap();
    assert_eq!(
        *f.core.calls.lock().unwrap(),
        [
            (
                "codemode.run_scope.open".into(),
                json!({
                    "agent_id":"agent","invoking_scope":{"ref":"invoking-scope","epoch":7},
                    "run_id":"local-settled","expires_at_ms":NOW + 100,
                })
            ),
            (
                "codemode.run_scope.close".into(),
                json!({"run_id":"local-settled","epoch":21})
            ),
        ]
    );
    serving.read(|conn| {
        assert_eq!(conn.query_row(
            "SELECT ended_at FROM codemode_runs WHERE run_id='copied-running' AND status='interrupted'",
            [], |r| r.get::<_, i64>(0),
        )?, NOW - 1);
        assert_eq!(conn.query_row(
            "SELECT COUNT(*) FROM codemode_scopes WHERE run_id LIKE 'copied-%' AND closed=0 AND opened IS NULL",
            [], |r| r.get::<_, i64>(0),
        )?, 2);
        assert!(!conn.query_row(
            "SELECT published FROM codemode_tool_calls WHERE call_key='old-key'", [], |r| r.get::<_, bool>(0),
        )?);
        Ok(())
    }).unwrap();
    drop((codemode, serving));

    let serving = f.serving();
    let before = serving.write_transactions_for_test();
    let again = f.start(serving.clone());
    again.supervisor.close_leftovers();
    assert_eq!(
        again.late(&broca, json!({})).unwrap()["entries"],
        page["entries"]
    );
    again.stop().unwrap();
    assert_eq!(serving.write_transactions_for_test(), before);
    assert_eq!(f.core.calls.lock().unwrap().len(), 2);
}

#[test]
fn released_chat_reads_local_results_but_never_copied_or_pruned_programs() {
    let f = Fixture::new();
    let staged = f.staged();
    let copied = run_id("agent", "old-key");
    let pruned = run_id("agent", "pruned-key");
    let saved =
        json!({"answer":"completed","result_retained":true,"result":"copied secret"}).to_string();
    staged
        .write(|tx| {
            for (id, key) in [(&copied, "old-key"), (&pruned, "pruned-key")] {
                seed_run(tx, id, false, Some("\"copied secret\""))?;
                seed_carrier(tx, id, key, false, true, Some(&saved))?;
            }
            Ok(())
        })
        .unwrap();
    f.prepare(staged);

    let store = f.simulate_release_and_reopen();
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES (?1,?2)",
                params![pruned, NOW],
            )?;
            tx.execute("DELETE FROM codemode_runs WHERE run_id=?1", [&pruned])?;
            seed_run(tx, "local", false, Some("42"))?;
            seed_carrier(tx, "local", "local-key", false, true, None)
        })
        .unwrap();
    let codemode = f.start(store.clone());
    assert!(codemode.supervisor.held_retention_signal().is_none());
    let broca = route(false);
    let before = store.write_transactions_for_test();
    for (id, key) in [(&copied, "old-key"), (&pruned, "pruned-key")] {
        let refusal = codemode
            .read_on_with_origin(&broca, &read_on(id))
            .unwrap_err();
        let InvocationRefusal::Restored(refusal) = refusal else {
            panic!("expected a copied-program read refusal, got {refusal:?}");
        };
        assert_eq!(refusal.code, "run_not_found");
        for cancelled in [false, true] {
            let refusal = codemode
                .begin_watched(
                    &broca,
                    &keyed(key),
                    || cancelled,
                    |_| panic!("a copied program entered admission"),
                )
                .err()
                .unwrap();
            let InvocationRefusal::Restored(refusal) = refusal else {
                panic!("expected a copied-program refusal, got {refusal:?}");
            };
            assert_eq!(refusal.code, "unknown_run");
        }
        assert_eq!(
            codemode.withdraw(&broca, &withdraw_key(key)).unwrap(),
            json!({"answer":"completed","outcome":"unknown","result_retained":false})
        );
    }
    assert_eq!(store.write_transactions_for_test(), before);
    let reply = codemode.read_on(&broca, &read_on("local")).unwrap();
    assert!(reply["content"][0]["text"].as_str().unwrap().contains("42"));
    codemode.stop().unwrap();
}

#[test]
fn released_chat_late_results_and_acknowledgements_exclude_the_copied_prefix() {
    let f = Fixture::new();
    let staged = f.staged();
    let old_entry = json!({"call_key":"copied","result":"copied secret"}).to_string();
    staged.write(|tx| {
        tx.execute("INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
            VALUES ('reserved:broca',?1,'copied',?2)", params![old_entry, NOW])?;
        tx.execute("INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('reserved:broca',40)", [])?;
        Ok(())
    }).unwrap();
    f.prepare(staged);
    let store = f.simulate_release_and_reopen();
    let codemode = f.start(store.clone());
    let broca = route(false);
    let empty = codemode.late(&broca, json!({})).unwrap();
    assert_eq!(empty["entries"], json!([]));
    assert_eq!(empty["cursor"]["seq"], 0);
    let copied_cursor = json!({"provider_incarnation":codemode.incarnation,"seq":40});
    let before = store.write_transactions_for_test();
    assert!(
        codemode
            .late(&broca, json!({"since":copied_cursor}))
            .is_err()
    );
    assert!(
        codemode
            .ack(&broca, json!({"through":copied_cursor}))
            .is_err()
    );
    assert_eq!(store.write_transactions_for_test(), before);

    store
        .write(|tx| {
            seed_run(tx, "local", false, Some("42"))?;
            seed_carrier(tx, "local", "local-key", false, false, None)
        })
        .unwrap();
    codemode.publish_recovered().unwrap();
    let page = codemode
        .late(&broca, json!({"since":empty["cursor"]}))
        .unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "local-key");
    assert_eq!(page["cursor"]["seq"], 41);
    let before = store.write_transactions_for_test();
    assert_eq!(
        codemode
            .ack(&broca, json!({"through":copied_cursor}))
            .unwrap(),
        json!({})
    );
    assert_eq!(store.write_transactions_for_test(), before);
    codemode
        .ack(&broca, json!({"through":page["cursor"]}))
        .unwrap();
    store
        .read(|conn| {
            let left = conn
                .prepare("SELECT seq,entry FROM codemode_late_results")?
                .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(left, [(1, old_entry)]);
            let through: i64 = conn.query_row(
                "SELECT through_seq FROM codemode_late_acks WHERE custodian='reserved:broca'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(through, 41);
            Ok(())
        })
        .unwrap();
    codemode.stop().unwrap();
}
