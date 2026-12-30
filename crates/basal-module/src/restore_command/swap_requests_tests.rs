use std::sync::Arc;

use basal_core::codemode::store::{self as program_store, NewRun, Status, Terminal};
use basal_core::exchanged_requests::{Identity, carried_expiry, contains, insert};
use basal_core::restore_at_rest::{self, FinishDecision, FinishOutcome};
use basal_host::consent::{Consent, ConsentError, DecisionSink};
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use cortexkit_role_tool_provider::{
    CallMode,
    call::{ToolCallRequest, ToolCallRequestExt},
};
use rusqlite::{Connection, params};
use subc_protocol::{BindIdentity, Principal};

use super::super::super::test_support::{seed_store, set_layout};
use super::*;
use crate::module::{Hosts, Module, ModuleConfig};
use crate::pool::{PoolConfig, Spawn};
use crate::process::{SpawnError, WorkerLaunch, WorkerProcess};
use crate::tool::{Context, InvocationRefusal};

#[path = "swap_undo_requests_tests.rs"]
mod undo_requests_tests;

const NOW: i64 = 4_000_000_000;
const CARRIER: &str = "reserved:broca";
const AGENT: &str = "fixture-agent";

fn flow(call_key: &str) -> Identity<'_> {
    Identity::FlowCall {
        carrier: CARRIER,
        call_key,
    }
}

fn store_call(conn: &Connection, key: &str, result: Option<&str>, saved_at: i64) {
    conn.execute(
        "INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at) VALUES(?1,?2,?3,?4,?5)",
        params![CARRIER, key, AGENT, result, saved_at],
    )
    .unwrap();
}

fn backup(this_computer: bool, seed: impl FnOnce(&Store)) -> HandoffFixture {
    let (main, lease) = converted_store_pair(seed);
    backup_with_pair(this_computer, &main, &lease)
}

fn backup_with_pair(this_computer: bool, main: &[u8], lease: &[u8]) -> HandoffFixture {
    let fixture = HandoffFixture::with_files(Phase::Place, this_computer, None, main, lease);
    private_dir(fixture.run.undo.clone());
    fixture
}

fn read_ids(path: &Path) -> Vec<(String, Vec<u8>, i64)> {
    Connection::open(path)
        .unwrap()
        .prepare("SELECT kind,digest,expires_at FROM exchanged_requests ORDER BY kind,digest")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn context() -> Context {
    Context {
        principal: Principal::Reserved {
            module_id: "broca".into(),
        },
        scope: Some(
            serde_json::from_value(json!({
                "owner":{"kind":"reserved","module_id":"prefrontal"},
                "ref":"fixture-scope","scope_epoch":7,"kind":"head",
                "attributes":{"agent_id":AGENT},"owner_authorized":true,
            }))
            .unwrap(),
        ),
        bind_identity: BindIdentity::new("broca", "test"),
        call_mode: CallMode::Classic,
        consumer_capabilities: None,
    }
}

struct NoExecution;

impl Transport for NoExecution {
    fn catalog(&self) -> Result<Value, WireError> {
        Err(WireError::NeverSent("fixture catalog unavailable".into()))
    }

    fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
        assert!(
            !op.starts_with("codemode.run_scope."),
            "unexpected scope operation {op}"
        );
        Err(WireError::NeverSent(
            "fixture management unavailable".into(),
        ))
    }

    fn tool(&self, module: &str, op: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("a carried request reached {module}/{op}");
    }
}

impl Spawn for NoExecution {
    fn spawn(&self) -> Result<WorkerProcess, SpawnError> {
        panic!("a carried request tried to spawn a worker");
    }
}

impl Consent for NoExecution {
    fn bind_restore_store(&self, _: Option<&str>) -> Result<(), ConsentError> {
        Ok(())
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

fn start_placed(run: &RunFixture) -> Module {
    let path = run.data.join(STORE_FILE);
    {
        let held = Store::open_serving(&path, disk::sqlite_durability()).unwrap();
        assert_eq!(
            restore_at_rest::finish(&held, RUN_ID, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None },
        );
    }
    start_module(run, NOW)
}

fn start_module(run: &RunFixture, now: i64) -> Module {
    start_module_with_host(run, now, Arc::new(MockHost::new()))
}

fn module_config(run: &RunFixture, now: i64) -> ModuleConfig {
    let mut pool = PoolConfig::new(run.data.join("unused-worker"), WorkerLaunch::Plain);
    pool.warm_spares = 0;
    ModuleConfig {
        store_path: run.data.join(STORE_FILE),
        durability: disk::sqlite_durability(),
        runtime: basal_core::Config {
            clock: basal_core::Clock::manual(now),
            ..Default::default()
        },
        pool,
        engine: Default::default(),
        dry_run: crate::dryrun::DryRunConfig::new(run.data.join("dry-run")),
    }
}

fn start_module_with_host(run: &RunFixture, now: i64, host: Arc<dyn basal_host::Host>) -> Module {
    Module::start(
        module_config(run, now),
        Hosts {
            host,
            transport: Arc::new(NoExecution),
            catalog: Arc::new(basal_host::catalog::MockCatalog::standard()),
            consent: Arc::new(NoExecution),
            hooks: Arc::new(basal_core::NoHooks),
        },
        Arc::new(NoExecution),
    )
    .unwrap()
}

fn flow_request(key: &str) -> ToolCallRequest {
    ToolCallRequest::new("flow", json!({"action":"list"})).with_call_key(key)
}

fn assert_unknown_flow(module: &Module, key: &str) {
    let error = module
        .flow_tool(&context(), &flow_request(key))
        .unwrap_err();
    assert_eq!(error.code, "outcome_unknown", "flow replay for {key}");
    assert!(
        error
            .message
            .contains("before Automations' data was exchanged")
    );
}

const PROGRAM_KEYS: [&str; 3] = ["finished-program", "running-program", "pruned-program"];

fn seed_programs(tx: &rusqlite::Transaction<'_>) {
    for (index, key) in PROGRAM_KEYS.into_iter().enumerate() {
        let run_id = crate::codemode::run_id(AGENT, key);
        if index < 2 {
            program_store::insert_run(
                tx,
                &NewRun {
                    run_id: &run_id,
                    agent_id: AGENT,
                    program: "return 2;",
                    catalog: "[]",
                    catalog_digest: &"a".repeat(64),
                    description: None,
                    limits: "{}",
                    scope: "{}",
                    admitted_at: NOW - 10,
                    deadline_ms: NOW + 100,
                },
                None,
            )
            .unwrap();
            if index == 0 {
                assert!(
                    program_store::commit_terminal(
                        tx,
                        &run_id,
                        &Terminal {
                            status: Status::Completed,
                            value: Some("2".into()),
                            value_head: None,
                            error: None,
                            output: String::new(),
                            warnings: "[]".into(),
                        },
                        NOW - 2
                    )
                    .unwrap()
                );
            }
        } else {
            tx.execute(
                "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES(?1,?2)",
                (&run_id, NOW - 1),
            )
            .unwrap();
        }
        tx.execute(
            "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian) VALUES(?1,?2,?3,?4,?1)",
            params![CARRIER, key, run_id, serde_json::to_string(&context().identity()).unwrap()],
        ).unwrap();
    }
}

#[tokio::test]
async fn fresh_place_carries_accepted_calls_without_results_or_runs() {
    const LOCAL_REPLY: &str = r#"{"Ok":{"saved_in_backup":true}}"#;
    const FLOW_KEYS: [&str; 4] = ["answered-flow", "open-flow", "cleared-flow", "old-flow"];

    let fixture = backup(false, |store| {
        store
            .write(|tx| {
                store_call(tx, "backup-knows", Some(LOCAL_REPLY), NOW - 1);
                Ok(())
            })
            .unwrap();
    });
    let run = &fixture.run;
    let path = seed_store(&run.data);
    let mut conn = Connection::open(path).unwrap();
    let tx = conn.transaction().unwrap();
    for (key, reply, at) in [
        (FLOW_KEYS[0], Some(LOCAL_REPLY), NOW - 1),
        (FLOW_KEYS[1], None, 0),
        (FLOW_KEYS[2], None, NOW - 25 * 60 * 60 * 1_000),
        (
            FLOW_KEYS[3],
            Some(LOCAL_REPLY),
            NOW - 31 * 24 * 60 * 60 * 1_000,
        ),
        ("backup-knows", None, 0),
    ] {
        store_call(&tx, key, reply, at);
    }
    seed_programs(&tx);
    tx.execute_batch(
        "INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
           VALUES('example-flow','event:delivered',0,'event-run',3999999999);",
    )
    .unwrap();
    tx.commit().unwrap();
    drop(conn);

    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW).unwrap();
    assert_eq!(
        read_ids(staged.store_path()).len(),
        11,
        "only the five flow and six program identities"
    );
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
    drop(held);

    let module = start_placed(run);
    let store = module.rt.store();
    let before = store.write_transactions_for_test();
    for key in FLOW_KEYS {
        assert_unknown_flow(&module, key);
    }
    assert_eq!(
        module
            .flow_tool(&context(), &flow_request("backup-knows"))
            .unwrap(),
        json!({"saved_in_backup":true})
    );
    for key in PROGRAM_KEYS {
        let request =
            ToolCallRequest::new("codemode", json!({"code":"return 2;"})).with_call_key(key);
        let refusal = module
            .codemode
            .begin_watched(
                &context(),
                &request,
                || false,
                |_| {
                    panic!("a carried program entered admission");
                },
            )
            .err()
            .unwrap();
        assert!(matches!(refusal, InvocationRefusal::Restored(refusal)
            if refusal.code == "outcome_unknown" && refusal.message.contains("before Automations' data was exchanged")));
    }
    assert_eq!(store.write_transactions_for_test(), before);
}

#[tokio::test]
async fn fresh_place_merges_unexpired_backup_rows_at_the_frozen_reference() {
    let expires_at = carried_expiry(NOW).unwrap();
    let fixture = backup(false, |store| {
        store
            .write(|tx| {
                for (key, expiry) in [
                    ("shared", NOW + 1),
                    ("backup-only", NOW + 1),
                    ("later-expiry", expires_at + 1),
                    ("expired-backup", NOW),
                ] {
                    insert(tx, flow(key).kind(), flow(key).digest(), expiry)?;
                }
                Ok(())
            })
            .unwrap();
    });
    let run = &fixture.run;
    let mut conn = Connection::open(seed_store(&run.data)).unwrap();
    let tx = conn.transaction().unwrap();
    let trigger_key = basal_core::admission::trigger_key("example-flow", "event:from-undo");
    let event = Identity::Event {
        trigger_key: &trigger_key,
    };
    for (identity, expiry) in [
        (flow("shared"), NOW + 1),
        (flow("later-expiry"), NOW + 1),
        (flow("expired-outgoing"), NOW),
        (event, NOW + 1),
    ] {
        insert(&tx, identity.kind(), identity.digest(), expiry).unwrap();
    }
    tx.commit().unwrap();
    drop(conn);

    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW).unwrap();
    let mut expected = [
        (flow("shared"), expires_at),
        (flow("backup-only"), expires_at),
        (flow("later-expiry"), expires_at + 1),
        (event, expires_at),
    ]
    .map(|(identity, expiry)| {
        (
            identity.kind().as_str().to_owned(),
            identity.digest().to_vec(),
            expiry,
        )
    });
    expected.sort();
    assert_eq!(read_ids(staged.store_path()), expected);

    // The final loss check uses wall time (well past NOW + 1). The identifiers
    // must still be compared at the timestamp used to prepare the staged store.
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
    assert_eq!(read_ids(&run.data.join(STORE_FILE)), expected);
}

#[tokio::test]
async fn fresh_place_refuses_new_requests_after_staging_before_any_move() {
    let fixture = fixture();
    let run = &fixture.run;
    let path = seed_store(&run.data);
    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW).unwrap();
    let [_, undo, handoff, stage] = trees(run, &staged);
    let expected_data = Cell::new(None);
    let error = place_with(&held, &run.call, &staged, &inventory(run), &async |call| {
        assert!(
            expected_data.take().is_none(),
            "refuse on the first recheck"
        );
        store_call(
            &Connection::open(&path).unwrap(),
            "accepted-after-staging",
            None,
            0,
        );
        expected_data.set(Some(snapshot(&run.data)));
        check_step(call, run.reply.clone())
    })
    .await
    .unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::PlanChanged);
    let answer = error.refusal();
    assert_eq!(answer.code, "plan_changed");
    assert!(
        answer
            .sentence
            .contains("Automations accepted something new")
    );
    assert!(answer.sentence.contains("Make a new restore plan"));
    assert_eq!(
        trees(run, &staged),
        [expected_data.take().unwrap(), undo, handoff, stage]
    );
}

#[tokio::test]
async fn fresh_place_accepts_an_original_pre_79_store_without_migrating_it() {
    for version in [77, 78] {
        let fixture = fixture();
        let run = &fixture.run;
        let path = seed_store(&run.data);
        let conn = Connection::open(&path).unwrap();
        set_layout(&conn, version);
        store_call(&conn, "legacy-key", None, 0);
        drop(conn);
        let before = snapshot(&run.data);
        let held = lock(run).await;
        let staged = try_stage(run, &held, NOW).unwrap();
        run_place(run, &held, &staged, &inventory(run))
            .await
            .unwrap();
        assert_eq!(snapshot(&run.undo.join(ORIGINAL)), before);
        assert!(contains(&Connection::open(path).unwrap(), flow("legacy-key")).unwrap());
    }
}

#[tokio::test]
async fn fresh_place_refuses_missing_or_damaged_request_columns() {
    for damage in [
        "DROP TABLE exchanged_requests;",
        "DROP INDEX exchanged_requests_expiry;",
        "DROP TABLE flow_tool_calls;",
        "ALTER TABLE codemode_tool_calls RENAME COLUMN run_id TO missing_run_id;",
        "INSERT INTO flow_tool_calls(carrier,call_key,agent) VALUES('fixture', X'80', 'agent');",
    ] {
        let fixture = fixture();
        let run = &fixture.run;
        let path = seed_store(&run.data);
        Connection::open(path)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        let held = lock(run).await;
        let before = [&run.data, &run.undo, &run.handoff].map(|path| snapshot(path));
        let error = try_stage(run, &held, NOW).unwrap_err();
        assert_eq!(error.kind(), RestoreErrorKind::HereUnreadable, "{damage}");
        assert_eq!(
            [&run.data, &run.undo, &run.handoff].map(|path| snapshot(path)),
            before
        );
    }
}

#[tokio::test]
async fn fresh_place_carries_calls_known_only_to_the_previous_backup() {
    let first = backup(true, |store| {
        store
            .write(|tx| {
                store_call(tx, "backup-a-call", None, 0);
                let prior = flow("prior-exchange");
                insert(tx, prior.kind(), prior.digest(), NOW + 1)?;
                Ok(())
            })
            .unwrap();
    });
    let run = &first.run;
    assert!(!run.data.exists());
    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW - 1).unwrap();
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
    drop(held);

    let mut second = backup(false, |_| {});
    let run = &mut second.run;
    run.data = first.run.data.clone();
    run.reply["step"]["storage"] = storage_at(run.data.join(STORE_FILE));
    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW).unwrap();
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
    drop(held);

    let module = start_placed(run);
    let before = module.rt.store().write_transactions_for_test();
    for key in ["backup-a-call", "prior-exchange"] {
        assert_unknown_flow(&module, key);
    }
    assert_eq!(module.rt.store().write_transactions_for_test(), before);
}

#[tokio::test]
async fn fresh_place_carries_two_hundred_thousand_accepted_calls() {
    let fixture = fixture();
    let run = &fixture.run;
    let conn = Connection::open(seed_store(&run.data)).unwrap();
    conn.execute(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<199999)
         INSERT INTO flow_tool_calls(carrier,call_key,agent)
         SELECT ?1, printf('bulk-call-%06d',i), ?2 FROM n",
        (CARRIER, AGENT),
    )
    .unwrap();
    drop(conn);

    let held = lock(run).await;
    let staged = try_stage(run, &held, NOW).unwrap();
    let staged_conn = Connection::open(staged.store_path()).unwrap();
    let count: i64 = staged_conn
        .query_row(
            "SELECT count(*) FROM exchanged_requests WHERE kind='flow_call' AND expires_at=?1",
            [carried_expiry(NOW).unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 200_000);
    drop(staged_conn);
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
    drop(held);

    let module = start_placed(run);
    let before = module.rt.store().write_transactions_for_test();
    for key in ["bulk-call-000000", "bulk-call-100000", "bulk-call-199999"] {
        assert_unknown_flow(&module, key);
    }
    assert_eq!(module.rt.store().write_transactions_for_test(), before);
}
