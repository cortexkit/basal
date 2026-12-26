use super::*;
use std::sync::Arc;

use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_proto::CallKind;

use crate::codemode::store::tests::{
    DIGEST, READ_TOOL, WRITE_TOOL, admit_with_catalog, completed, digest_of, new_run,
    shared_digests,
};
use crate::codemode::store::{
    CallStart, Lookup, NewRun, Outcome, commit_terminal, insert_call, insert_run, lookup,
};
use crate::{Clock, Config, InstallGate, NoHooks, Runtime};

/// A host that fails the test if anything is ever sent: neither codemode
/// retention nor any flow path may dispatch a codemode call.
struct NoDispatch;

impl Host for NoDispatch {
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        panic!("no codemode row may reach a flow dispatch")
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
}

struct Fixture {
    rt: Runtime,
    clock: Clock,
    dir: std::path::PathBuf,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn fixture(now: i64) -> Fixture {
    let dir = std::env::temp_dir().join(format!(
        "basal-codemode-retention-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    let store = Store::open(dir.join("core.db"), crate::Durability::throwaway()).unwrap();
    let clock = Clock::manual(now);
    let rt = runtime(Arc::new(store), &clock);
    Fixture { rt, clock, dir }
}

fn runtime(store: Arc<Store>, clock: &Clock) -> Runtime {
    Runtime::new(
        store,
        Arc::new(NoDispatch),
        Arc::new(basal_host::catalog::MockCatalog::new()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: clock.clone(),
            install_gate: InstallGate::Off,
            // Flow retention runs once a week here, so the engine's next
            // wake shows the codemode horizon rather than the flow
            // retention interval.
            retention: crate::retention::RetentionConfig {
                interval: std::time::Duration::from_secs(7 * 24 * 3600),
                ..Default::default()
            },
            ..Config::default()
        },
    )
    .expect("runtime startup")
}

const ENDED_AT: i64 = 5_000;

/// 24 hours, written out rather than read from `RETENTION_MS`, so changing
/// the retention period fails these tests instead of moving them along.
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// A run admitted at 100 with one call the parent refused before sending,
/// ended at `ENDED_AT`.
fn ended_run(f: &Fixture, run_id: &str) {
    f.rt.store()
        .write(|tx| {
            assert!(insert_run(tx, &new_run(run_id), None)?);
            let refused = CallStart::Settled {
                outcome: Outcome::Refused,
                code: Some("unknown_tool"),
            };
            insert_call(tx, run_id, 0, "find", 2, refused)?;
            commit_terminal(tx, run_id, &completed(), ENDED_AT)
        })
        .unwrap();
}

fn lookup_in(f: &Fixture, run_id: &str) -> Lookup {
    f.rt.store().read(|c| lookup(c, run_id)).unwrap()
}

fn count(f: &Fixture, sql: &str) -> i64 {
    f.rt.store()
        .read(|c| Ok(c.query_row(sql, [], |r| r.get(0))?))
        .unwrap()
}

#[test]
fn a_run_is_pruned_24_hours_and_1_ms_after_it_ends() {
    let f = fixture(ENDED_AT);
    ended_run(&f, "r1");
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(
        f.rt.next_wake_at(None).unwrap(),
        Some(ENDED_AT + DAY_MS + 1)
    );
    assert_eq!(
        f.rt.store().read(next_sweep_at).unwrap(),
        Some(ENDED_AT + DAY_MS + 1)
    );

    // Exactly 24 hours after the end the run is still readable.
    f.clock.set(ENDED_AT + DAY_MS);
    f.rt.enforce_deadlines().unwrap();
    assert!(matches!(lookup_in(&f, "r1"), Lookup::Found(_)));

    // One millisecond later the deadline pass prunes it.
    f.clock.advance(1);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(lookup_in(&f, "r1"), Lookup::Pruned);
    assert_eq!(count(&f, "SELECT COUNT(*) FROM codemode_runs"), 0);
    assert_eq!(count(&f, "SELECT COUNT(*) FROM codemode_calls"), 0);
    assert_eq!(
        count(
            &f,
            "SELECT pruned_at FROM codemode_tombstones WHERE run_id = 'r1'"
        ),
        ENDED_AT + DAY_MS + 1
    );
    assert_eq!(f.rt.store().read(next_sweep_at).unwrap(), None);

    // The id is never admitted again, whatever the request carries.
    let mut again = new_run("r1");
    again.program = "return 2;";
    assert!(
        !f.rt
            .store()
            .write(|tx| insert_run(tx, &again, None))
            .unwrap()
    );
    assert_eq!(lookup_in(&f, "r1"), Lookup::Pruned);
}

#[test]
fn a_running_run_is_never_pruned() {
    let f = fixture(100);
    f.rt.store()
        .write(|tx| {
            insert_run(tx, &new_run("live"), None)?;
            insert_call(tx, "live", 0, "find", 2, CallStart::Intent { at: 100 })
        })
        .unwrap();
    f.clock.set(100 + 10 * DAY_MS);
    assert_eq!(
        sweep(f.rt.store(), f.clock.now_ms()).unwrap(),
        Vec::<String>::new()
    );
    f.rt.enforce_deadlines().unwrap();
    assert!(matches!(lookup_in(&f, "live"), Lookup::Found(_)));
    assert_eq!(f.rt.store().read(next_sweep_at).unwrap(), None);
}

#[test]
fn the_sweep_prunes_oldest_first_in_bounded_batches() {
    let f = fixture(0);
    let ids: Vec<String> = (0..(BATCH + 3)).map(|i| format!("run-{i:04}")).collect();
    f.rt.store()
        .write(|tx| {
            for (i, id) in ids.iter().enumerate() {
                let run = NewRun {
                    admitted_at: 0,
                    ..new_run(id)
                };
                insert_run(tx, &run, None)?;
                // Later ids end earlier, so age order is not id order.
                commit_terminal(tx, id, &completed(), (ids.len() - i) as i64)?;
            }
            Ok(())
        })
        .unwrap();
    let now = DAY_MS + 1_000;
    let first = sweep(f.rt.store(), now).unwrap();
    assert_eq!(first.len(), BATCH);
    assert_eq!(first[0], ids[ids.len() - 1]);
    // The rest is due at once, so the engine's next pass continues.
    assert!(f.rt.store().read(next_sweep_at).unwrap().unwrap() <= now);
    assert_eq!(sweep(f.rt.store(), now).unwrap().len(), 3);
    assert_eq!(
        count(&f, "SELECT COUNT(*) FROM codemode_tombstones"),
        ids.len() as i64
    );
}

/// Runs that all ended more than a day before `now`, the first one first.
fn overdue_runs(f: &Fixture, programs: &[String]) -> i64 {
    f.rt.store()
        .write(|tx| {
            for (n, program) in programs.iter().enumerate() {
                let id = format!("run-{n:04}");
                let run = NewRun {
                    program,
                    admitted_at: 0,
                    ..new_run(&id)
                };
                insert_run(tx, &run, None)?;
                commit_terminal(tx, &id, &completed(), n as i64)?;
            }
            Ok(())
        })
        .unwrap();
    DAY_MS + 1_000
}

const TOMBSTONES: &str = "SELECT COUNT(*) FROM codemode_tombstones";

#[test]
fn overdue_runs_go_in_groups_and_due_work_goes_between_them() {
    let f = fixture(0);
    let now = overdue_runs(&f, &vec!["return 1;".to_owned(); 40]);
    let writes = f.rt.store().write_transactions_for_test();
    let mut gone_before = Vec::new();
    let pruned = sweep_between(f.rt.store(), now, || {
        gone_before.push(count(&f, TOMBSTONES));
        Ok(())
    })
    .unwrap();
    assert_eq!(gone_before, [0, 16, 32]);
    assert_eq!(f.rt.store().write_transactions_for_test(), writes + 3);
    let oldest_first: Vec<String> = (0..40).map(|n| format!("run-{n:04}")).collect();
    assert_eq!(pruned, oldest_first);
    assert_eq!(count(&f, TOMBSTONES), 40);
}

#[test]
fn a_group_holds_no_more_text_than_its_limit() {
    let f = fixture(0);
    let half = "x".repeat(usize::try_from(GROUP_BYTES).unwrap() / 2);
    let over = half.repeat(3);
    // The two halves are just over the limit with their other columns.
    let now = overdue_runs(
        &f,
        &[
            over,
            half.clone(),
            half,
            "return 1;".into(),
            "return 2;".into(),
        ],
    );
    let mut gone_before = Vec::new();
    sweep_between(f.rt.store(), now, || {
        gone_before.push(count(&f, TOMBSTONES));
        Ok(())
    })
    .unwrap();
    assert_eq!(gone_before, [0, 1, 2]);
    assert_eq!(count(&f, TOMBSTONES), 5);
}

#[test]
fn an_interrupted_sweep_leaves_each_run_whole_or_gone() {
    let f = fixture(0);
    let now = overdue_runs(&f, &vec!["return 1;".to_owned(); 20]);
    let mut groups = 0;
    sweep_between(f.rt.store(), now, || {
        groups += 1;
        if groups == 2 {
            return Err(crate::CoreError::Invalid("stopped".into()));
        }
        Ok(())
    })
    .unwrap_err();
    assert_eq!(count(&f, TOMBSTONES), 16);
    assert_eq!(count(&f, "SELECT COUNT(*) FROM codemode_runs"), 4);
    for n in 0..20 {
        let found = lookup_in(&f, &format!("run-{n:04}"));
        assert_eq!(matches!(found, Lookup::Pruned), n < 16, "{n}");
    }
    assert_eq!(sweep(f.rt.store(), now).unwrap().len(), 4);
}

#[test]
fn deadline_pass_prunes_uncollected_late_results_after_seven_days() {
    let now = ENDED_AT + 7 * DAY_MS;
    let f = fixture(now);
    f.rt.store()
        .write(|tx| {
            for (id, settled_at, expired) in [
                ("old-expired", ENDED_AT - 1, true),
                ("old-unreduced", ENDED_AT, false),
                ("recent-expired", ENDED_AT + 1, true),
                ("recent-result", now - 1, false),
            ] {
                tx.execute(
                    "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at,expired)
                     VALUES ('reserved:retired','{}',?1,?2,?3)",
                    params![id, settled_at, expired],
                )?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(f.rt.store().read(next_sweep_at).unwrap(), None);
    f.rt.enforce_deadlines().unwrap();
    let remaining =
        f.rt.store()
            .read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT event_id FROM codemode_late_results ORDER BY seq")?;
                Ok(stmt
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
    assert_eq!(remaining, ["recent-expired", "recent-result"]);
}

#[test]
fn late_result_sweep_limits_writes_and_leaves_idle_store_read_only() {
    let now = ENDED_AT + 7 * DAY_MS;
    let f = fixture(now);
    f.rt.store()
        .write(|tx| {
            for n in 0..BATCH + 3 {
                tx.execute(
                    "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
                     VALUES ('reserved:retired','{}',?1,?2)",
                    params![n.to_string(), ENDED_AT],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let writes = f.rt.store().write_transactions_for_test();
    sweep(f.rt.store(), now).unwrap();
    assert_eq!(count(&f, "SELECT COUNT(*) FROM codemode_late_results"), 3);
    assert_eq!(f.rt.store().write_transactions_for_test(), writes + 1);
    sweep(f.rt.store(), now).unwrap();
    assert_eq!(count(&f, "SELECT COUNT(*) FROM codemode_late_results"), 0);
    assert_eq!(f.rt.store().write_transactions_for_test(), writes + 2);
    sweep(f.rt.store(), now).unwrap();
    assert_eq!(f.rt.store().write_transactions_for_test(), writes + 2);
}

#[test]
fn the_schema_refuses_to_reuse_a_pruned_run_id() {
    let f = fixture(ENDED_AT);
    ended_run(&f, "r1");
    f.clock.set(ENDED_AT + DAY_MS + 1);
    assert_eq!(sweep(f.rt.store(), f.clock.now_ms()).unwrap(), ["r1"]);
    let err =
        f.rt.store()
            .write(|tx| {
                Ok(tx.execute(
                "INSERT INTO codemode_runs (run_id, agent_id, program, catalog, catalog_digest, \
                 limits, scope, deadline_ms, status, admitted_at) \
                 VALUES ('r1', 'agent', 'return 1;', '[]', ?1, '{}', '{}', 0, 'running', 0)",
                [DIGEST],
            )?)
            })
            .unwrap_err();
    assert!(err.to_string().contains("never used again"), "{err}");
}

#[test]
fn the_schema_deletes_a_run_only_behind_its_tombstone() {
    let f = fixture(ENDED_AT);
    ended_run(&f, "r1");
    f.rt.store()
        .write(|tx| insert_run(tx, &new_run("live"), None))
        .unwrap();
    for (run_id, tombstone) in [("r1", false), ("live", true)] {
        let err =
            f.rt.store()
                .write(|tx| {
                    if tombstone {
                        tx.execute(
                            "INSERT INTO codemode_tombstones (run_id, pruned_at) VALUES (?1, 0)",
                            [run_id],
                        )?;
                    }
                    tx.execute("DELETE FROM codemode_calls WHERE run_id = ?1", [run_id])?;
                    Ok(tx.execute("DELETE FROM codemode_runs WHERE run_id = ?1", [run_id])?)
                })
                .unwrap_err();
        assert!(err.to_string().contains("tombstoned"), "{run_id}: {err}");
    }
}

#[test]
fn tombstones_are_permanent() {
    let f = fixture(ENDED_AT);
    ended_run(&f, "r1");
    f.clock.set(ENDED_AT + DAY_MS + 1);
    sweep(f.rt.store(), f.clock.now_ms()).unwrap();
    for sql in [
        "DELETE FROM codemode_tombstones",
        "UPDATE codemode_tombstones SET run_id = 'other'",
    ] {
        let err =
            f.rt.store()
                .write(|tx| Ok(tx.execute(sql, [])?))
                .unwrap_err();
        assert!(err.to_string().contains("permanent"), "{sql}: {err}");
    }
}

#[test]
fn flow_paths_never_see_codemode_rows() {
    let f = fixture(100);
    f.rt.store()
        .write(|tx| {
            insert_run(tx, &new_run("cm"), None)?;
            // An unresolved sent call of a query-classified tool: a flow
            // journal row like it would be resent by call recovery.
            insert_call(tx, "cm", 0, "find", 2, CallStart::Intent { at: 100 })?;
            insert_call(tx, "cm", 1, "find", 2, CallStart::Queued)
        })
        .unwrap();
    let before =
        f.rt.store()
            .read(|c| crate::codemode::store::calls(c, "cm"))
            .unwrap();

    // Restart recovery, the deadline and retention pass, flow pruning and the
    // flow run lookups all leave codemode rows alone; the host panics if
    // anything is dispatched.
    assert!(f.rt.recover().unwrap().is_empty());
    f.clock.set(100 + 10 * DAY_MS);
    assert!(f.rt.enforce_deadlines().unwrap().is_empty());
    f.rt.prune(f.clock.now_ms(), 0).unwrap();
    assert!(f.rt.startable().unwrap().is_empty());
    assert!(f.rt.run("cm").is_err());
    assert!(f.rt.calls("cm").unwrap_or_default().is_empty());
    f.rt.quiesce();

    assert_eq!(
        f.rt.store()
            .read(|c| crate::codemode::store::calls(c, "cm"))
            .unwrap(),
        before
    );
    assert!(matches!(lookup_in(&f, "cm"), Lookup::Found(_)));
    assert_eq!(count(&f, "SELECT COUNT(*) FROM run_identities"), 0);
    assert_eq!(count(&f, "SELECT COUNT(*) FROM run_calls"), 0);
}

#[test]
fn run_retention_removes_model_and_withdrawal_bodies_but_keeps_metadata() {
    let f = fixture(ENDED_AT);
    ended_run(&f, "r1");
    let store = f.rt.store();
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,charged,args)
                 VALUES ('program','r1',0,100,0.5,0.25,'{\"prompt\":\"private model input\"}')",
                [],
            )?;
            tx.execute(
                "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published,withdrawal)
                 VALUES ('direct','key','r1','null','reserved:prefrontal',1,?1)",
                [serde_json::json!({"answer":"completed","result_retained":true,
                    "result":{"structuredContent":{"value":"private program output"}}}).to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    sweep(store, ENDED_AT + DAY_MS + 1).unwrap();
    let (args, charged, cached) = store
        .read(|c| {
            let (args, charged) = c.query_row(
                "SELECT args,charged FROM classify_costs WHERE kind='program' AND run_id='r1'",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)),
            )?;
            let cached = c.query_row(
                "SELECT withdrawal FROM codemode_tool_calls WHERE carrier='direct' AND call_key='key'",
                [],
                |r| r.get::<_, String>(0),
            )?;
            Ok((args, charged, cached))
        })
        .unwrap();
    assert!(
        !args.contains("private model input"),
        "retained model args: {args}"
    );
    assert_eq!(charged, 0.25);
    let cached: serde_json::Value = serde_json::from_str(&cached).unwrap();
    assert_eq!(cached["answer"], "completed");
    assert_eq!(cached["result_retained"], false);
    assert!(cached.get("result").is_none());
}

#[test]
fn model_requests_an_older_build_left_go_in_batches_with_the_backlog_and_not_on_every_pass() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    store
        .write(|tx| {
            for sql in [
                "INSERT INTO codemode_tombstones(run_id,pruned_at) SELECT 'old-'||n,1 FROM seq",
                "INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,args)
                 SELECT 'program','old-'||n,0,1,0.5,'{\"prompt\":\"private\"}' FROM seq",
            ] {
                tx.execute(
                    &format!("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1) {sql}"),
                    [crate::store::sqlite_integer(BATCH + 3)?],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let left = || count(&f, "SELECT COUNT(*) FROM classify_costs WHERE args<>'{}'");
    let all = left();

    // This part of the clean-up runs on every pass, so it leaves them alone.
    sweep(store, ENDED_AT).unwrap();
    assert_eq!(left(), all);

    // The first pass after a start does the backlog's work as well.
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(left(), 3);
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(ENDED_AT + 1_000));
    f.clock.set(ENDED_AT + 1_000);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(left(), 0);
    let writes = store.write_transactions_for_test();
    assert!(!sweep_saved_requests(store).unwrap());
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[test]
fn migration_67_indexes_legacy_payload_cleanup_on_populated_v66() {
    use crate::schema::MIGRATIONS;
    use rusqlite::StatementStatus;

    let f = fixture(ENDED_AT);
    let conn = crate::sqlite::open(f.dir.join("v66.db")).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    let at = MIGRATIONS.partition_point(|migration| migration.version <= 66);
    assert_eq!(MIGRATIONS[at - 1].version, 66);
    for migration in &MIGRATIONS[..at] {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<12000)
             INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,args)
             SELECT CASE WHEN n%4=0 THEN 'program' ELSE 'flow' END,
                    'run-'||n,0,100,0.5,CASE WHEN n%128=0 THEN '{\"input\":true}' ELSE '{}' END
             FROM seq;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<12000)
             INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,withdrawal)
             SELECT 'direct','key-'||n,'run-'||n,'null','reserved:prefrontal',
                    CASE WHEN n%128=0 THEN '{\"result\":true}' END FROM seq;
             INSERT INTO codemode_tombstones(run_id,pruned_at)
             SELECT run_id,200 FROM classify_costs WHERE kind='program' AND args='{}';",
    )
    .unwrap();

    let sql = format!("SELECT EXISTS({MODEL}) OR EXISTS({WITHDRAWAL})");
    let old_sql = sql.replace(" INDEXED BY classify_costs_program_args", "");
    let explain = |sql: &str| {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let steps = |sql: &str| {
        let mut stmt = conn.prepare(sql).unwrap();
        assert!(!stmt.query_row([], |row| row.get::<_, bool>(0)).unwrap());
        stmt.get_status(StatementStatus::VmStep)
    };
    let before = steps(&old_sql);
    eprintln!(
        "v66 plan: {:?}; probe VM steps: {before}",
        explain(&old_sql)
    );

    assert_eq!(MIGRATIONS[at].version, 67);
    conn.execute_batch(MIGRATIONS[at].statements).unwrap();
    let after = steps(&sql);
    let plan = explain(&sql);
    eprintln!("v67 plan: {plan:?}; probe VM steps: {after}");
    for index in [
        "classify_costs_program_args",
        "codemode_tool_calls_withdrawal_result",
    ] {
        assert!(plan.iter().any(|line| line.contains(index)), "{plan:?}");
    }
    assert!(after < before / 10, "v66={before}, v67={after}");

    conn.execute(
        "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('run-128',200)",
        [],
    )
    .unwrap();
    for candidate in [MODEL, WITHDRAWAL] {
        let run: String = conn
            .query_row(
                &format!(
                    "SELECT c.run_id FROM ({candidate}) due JOIN {} c ON c.rowid=due.rowid",
                    if candidate == MODEL {
                        "classify_costs"
                    } else {
                        "codemode_tool_calls"
                    }
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(run, "run-128");
    }
}

/// Core, answering only the close of a run scope.
struct ClosingCore;

impl basal_host::transport::Transport for ClosingCore {
    fn catalog(&self) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!("closing a scope reads no catalog")
    }
    fn management(
        &self,
        _: &str,
        op: &str,
        _: serde_json::Value,
    ) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        assert_eq!(op, "codemode.run_scope.close");
        Ok(serde_json::json!({"closed":true,"already_closed":false}))
    }
    fn tool(
        &self,
        _: &str,
        _: &str,
        _: serde_json::Value,
        _: &str,
    ) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!("closing a scope calls no tool")
    }
}

const OPENED: &str = r#"{"scope":{"ref":"scope","epoch":7},"expires_at_ms":1,"catalog":[]}"#;

fn scopes(store: &Store) -> Vec<String> {
    store
        .read(|c| {
            Ok(
                c.prepare("SELECT run_id FROM codemode_scopes ORDER BY run_id")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap()
}

#[test]
fn a_settled_scope_goes_with_its_run_and_an_owed_one_waits_for_its_close() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    for (run, refused, closed) in [("closed", 0, 1), ("refused", 1, 0), ("owed", 0, 0)] {
        ended_run(&f, run);
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO codemode_scopes(run_id,request,opened,refused,closed) VALUES (?1,'{}',?2,?3,?4)",
                    params![run, OPENED, refused, closed],
                )?;
                Ok(())
            })
            .unwrap();
    }
    sweep(store, ENDED_AT + DAY_MS).unwrap();
    assert_eq!(scopes(store).len(), 3, "the runs are still readable");
    assert_eq!(sweep(store, ENDED_AT + DAY_MS + 1).unwrap().len(), 3);
    assert_eq!(scopes(store), ["owed"]);
    for run in ["closed", "refused", "owed"] {
        assert_eq!(lookup_in(&f, run), Lookup::Pruned);
    }

    crate::codemode::scope::close(store, &ClosingCore, "owed", ENDED_AT).unwrap();
    assert!(scopes(store).is_empty());
    // Closing a scope that is gone asks core nothing.
    crate::codemode::scope::close(store, &NoCore, "closed", ENDED_AT).unwrap();
}

#[test]
fn a_repeated_call_key_of_a_pruned_run_is_refused_without_its_scope() {
    use crate::codemode::admission::{Admission, RunCaller, ToolInvocation, admit_tool};
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    ended_run(&f, "r1");
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO codemode_scopes(run_id,request,closed) VALUES ('r1','{}',1);
                 INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published)
                 VALUES ('reserved:broca','key','r1','parent','reserved:prefrontal',1);",
            )?;
            Ok(())
        })
        .unwrap();
    sweep(store, ENDED_AT + DAY_MS + 1).unwrap();
    assert!(scopes(store).is_empty());
    let bind = subc_protocol::BindIdentity::new("test", "session");
    let again = admit_tool(
        store,
        &NoDispatch,
        &NoCore,
        &f.clock,
        &ToolInvocation {
            run_id: "r1",
            caller: RunCaller::Agent("agent"),
            invoking_scope: basal_host::run_scope::Scope {
                reference: "parent".into(),
                epoch: 1,
            },
            carrier: "reserved:broca",
            call_key: Some("key"),
            record_scope: "parent",
            custodian: "reserved:prefrontal",
            bind_identity: &bind,
            read_on: true,
            asked_at: std::time::Instant::now(),
            cancelled: &|| false,
        },
        &serde_json::json!({"code":"return 42;"}),
        |_| panic!("a pruned run is never admitted again"),
    )
    .unwrap();
    assert!(
        matches!(&again, Admission::Refused(refusal) if refusal.code == "unknown_run"),
        "{again:?}"
    );
    assert!(scopes(store).is_empty());
}

struct NoCore;

impl basal_host::transport::Transport for NoCore {
    fn catalog(&self) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!()
    }
    fn management(
        &self,
        _: &str,
        _: &str,
        _: serde_json::Value,
    ) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!()
    }
    fn tool(
        &self,
        _: &str,
        _: &str,
        _: serde_json::Value,
        _: &str,
    ) -> std::result::Result<serde_json::Value, basal_host::transport::WireError> {
        unreachable!()
    }
}

#[test]
fn pruning_a_run_leaves_the_scope_sweep_nothing_to_write() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    // A tombstone from an older build, then one from this build.
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('older',1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!sweep_settled_scopes(store, ENDED_AT).unwrap());
    ended_run(&f, "r1");
    sweep(store, ENDED_AT + DAY_MS + 1).unwrap();
    let writes = store.write_transactions_for_test();
    assert!(!sweep_settled_scopes(store, ENDED_AT).unwrap());
    assert_eq!(store.write_transactions_for_test(), writes);
}

/// Core never confirmed the close of any of these. A row still goes with its run
/// once the expiry that Basal asked for has passed.
#[test]
fn an_expired_scope_goes_with_its_run_and_any_other_unclosed_one_stays() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    let pruned_at = ENDED_AT + DAY_MS + 1;
    let known = |at: i64| format!(r#"{{"expires_at_ms":{at}}}"#);
    for (run, request, opened) in [
        ("expired", known(pruned_at), None),
        ("expired-open", known(pruned_at), Some(known(pruned_at))),
        ("later", known(pruned_at + 1), None),
        (
            "later-as-core-says",
            known(pruned_at),
            Some(known(pruned_at + 1)),
        ),
        ("unknown", "{}".into(), Some(known(1))),
    ] {
        ended_run(&f, run);
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO codemode_scopes(run_id,request,opened) VALUES (?1,?2,?3)",
                    params![run, request, opened],
                )?;
                Ok(())
            })
            .unwrap();
    }
    sweep(store, pruned_at - 1).unwrap();
    assert_eq!(scopes(store).len(), 5, "the runs are still readable");
    assert_eq!(sweep(store, pruned_at).unwrap().len(), 5);
    assert_eq!(scopes(store), ["later", "later-as-core-says", "unknown"]);
}

/// An older build pruned these runs, kept the rows of their expired scopes and
/// went on past them.
#[test]
fn expired_scopes_that_an_older_build_passed_over_go_once_and_for_all() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    store
        .write(|tx| {
            tx.execute(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                 INSERT INTO codemode_tombstones(run_id,pruned_at) SELECT printf('cm-%05d',n),1 FROM seq",
                [crate::store::sqlite_integer(TOMBSTONE_PAGE + 5)?],
            )?;
            tx.execute(
                "INSERT INTO codemode_scopes(run_id,request) SELECT run_id,
                    CASE run_id WHEN 'cm-00002' THEN '{}' ELSE '{\"expires_at_ms\":1}' END
                 FROM codemode_tombstones WHERE rowid IN (1,2,?1)",
                [crate::store::sqlite_integer(TOMBSTONE_PAGE + 4)?],
            )?;
            sql::set_meta_position(tx, "codemode_scopes_swept", &(TOMBSTONE_PAGE + 5))
        })
        .unwrap();
    assert!(
        sweep_settled_scopes(store, ENDED_AT).unwrap(),
        "one page a pass"
    );
    assert_eq!(scopes(store), ["cm-00002", "cm-04100"]);
    assert!(!sweep_settled_scopes(store, ENDED_AT).unwrap());
    assert_eq!(scopes(store), ["cm-00002"]);

    // The end is reached for good: later passes find no tombstone to look at.
    let writes = store.write_transactions_for_test();
    assert!(!sweep_settled_scopes(store, i64::MAX).unwrap());
    assert_eq!(store.write_transactions_for_test(), writes);
    let position = store.read(scopes_swept).unwrap();
    assert_eq!(
        position,
        count(&f, "SELECT MAX(rowid) FROM codemode_tombstones")
    );
}

/// What an older build left behind: finished flow runs with receipts, and scope
/// rows of codemode runs it pruned.
fn seed_backlog(store: &Store, rows: i64) {
    store
        .write(|tx| {
            tx.execute("INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES(1,'flow',1,zeroblob(32),'return 1','{}')", [])?;
            tx.execute(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                 INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,snapshot_id,receipts)
                 SELECT printf('run-%05d',n),'flow',1,printf('trigger-%05d',n),'schedule','{}',0,n,?2,'succeeded',0,'{\"class\":{\"query\":1}}',0,0,0,0,1,1,'script',0,0,n,1,
                        '{\"0\":{\"handle\":null,\"audit_at\":1,\"value_hash\":null,\"settled_at\":2}}' FROM seq",
                params![rows, ENDED_AT],
            )?;
            for sql in [
                "INSERT INTO codemode_tombstones(run_id,pruned_at) SELECT printf('cm-%05d',n),1 FROM seq",
                "INSERT INTO codemode_scopes(run_id,request,closed) SELECT printf('cm-%05d',n),'{}',n<>7 FROM seq",
            ] {
                tx.execute(
                    &format!("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1) {sql}"),
                    [rows],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn an_old_backlog_empties_over_several_passes_and_a_restart_then_stays_idle() {
    const ROWS: i64 = 300;
    let dir = crate::test_support::timestamp_scratch("codemode-retention", "backlog");
    let store = Arc::new(Store::open(dir.join("core.db"), crate::Durability::throwaway()).unwrap());
    let clock = Clock::manual(ENDED_AT + DAY_MS);
    let rt = runtime(store.clone(), &clock);
    seed_backlog(&store, ROWS);
    let left = || -> (i64, i64) {
        store
            .read(|c| {
                Ok(c.query_row(
                    "SELECT (SELECT COUNT(*) FROM run_history WHERE receipts<>'{}'),
                            (SELECT COUNT(*) FROM codemode_scopes)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .unwrap()
    };

    rt.enforce_deadlines().unwrap();
    let first = left();
    assert_eq!(first, (ROWS - 128, ROWS - 127), "one batch of each");
    // Work signals run passes far more often than the backlog's own timer.
    rt.enforce_deadlines().unwrap();
    assert_eq!(left(), first);
    assert_eq!(rt.next_wake_at(None).unwrap(), Some(clock.now_ms() + 1_000));

    drop(rt);
    let rt = runtime(store.clone(), &clock);
    let mut passes = 1;
    loop {
        rt.enforce_deadlines().unwrap();
        passes += 1;
        let next = rt.next_wake_at(None).unwrap().unwrap();
        if next > clock.now_ms() + 1_000 {
            break;
        }
        assert!(passes < 10, "the backlog never ends");
        clock.set(next);
    }
    assert_eq!(passes, 3);
    // The scope that still owes core its close stays.
    assert_eq!(left(), (0, 1));
    assert_eq!(scopes(&store), ["cm-00007"]);

    let (writes, wake) = (
        store.write_transactions_for_test(),
        rt.next_wake_at(None).unwrap(),
    );
    assert!(wake > Some(clock.now_ms() + 6 * DAY_MS), "{wake:?}");
    for _ in 0..3 {
        clock.advance(60_000);
        rt.enforce_deadlines().unwrap();
        assert_eq!(rt.next_wake_at(None).unwrap(), wake);
    }
    assert_eq!(store.write_transactions_for_test(), writes);
    drop(rt);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

/// A run admitted with `catalog` that ended at `ended_at`.
fn ended_run_with_catalog(f: &Fixture, run_id: &str, catalog: &str, ended_at: i64) {
    admit_with_catalog(f.rt.store(), run_id, catalog);
    f.rt.store()
        .write(|tx| commit_terminal(tx, run_id, &completed(), ended_at))
        .unwrap();
}

#[test]
fn a_tool_list_goes_with_the_last_run_that_names_it() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    ended_run_with_catalog(&f, "first", READ_TOOL, ENDED_AT);
    ended_run_with_catalog(&f, "last", READ_TOOL, ENDED_AT + 10);
    ended_run_with_catalog(&f, "other", WRITE_TOOL, ENDED_AT);
    // A running run keeps its list however old it is.
    let live = READ_TOOL.replace("read", "live");
    admit_with_catalog(store, "running", &live);
    assert_eq!(shared_digests(store).len(), 3);

    assert_eq!(
        sweep(store, ENDED_AT + DAY_MS + 1).unwrap(),
        ["first", "other"]
    );
    let mut kept = [digest_of(READ_TOOL), digest_of(&live)];
    kept.sort();
    assert_eq!(shared_digests(store), kept);
    let list = store
        .read(|c| crate::codemode::store::run_catalog(c, "last"))
        .unwrap();
    assert_eq!(list.as_deref(), Some(READ_TOOL));

    assert_eq!(sweep(store, ENDED_AT + DAY_MS + 11).unwrap(), ["last"]);
    assert_eq!(shared_digests(store), [digest_of(&live)]);
    // Nothing is left to remove, so later passes only read.
    let writes = store.write_transactions_for_test();
    sweep(store, ENDED_AT + 10 * DAY_MS).unwrap();
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[test]
fn lists_whose_runs_an_older_build_pruned_go_in_bounded_batches() {
    let f = fixture(ENDED_AT);
    let store = f.rt.store();
    store
        .write(|tx| {
            tx.execute(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                 INSERT INTO codemode_catalogs(digest,catalog) SELECT printf('%064x',n),'[1]' FROM seq",
                [crate::store::sqlite_integer(BATCH + 3)?],
            )?;
            Ok(())
        })
        .unwrap();
    sweep(store, ENDED_AT).unwrap();
    assert_eq!(shared_digests(store).len(), 3);
    sweep(store, ENDED_AT).unwrap();
    assert!(shared_digests(store).is_empty());
}

#[test]
fn the_unused_list_check_reads_indexes_not_runs_or_lists() {
    let f = fixture(ENDED_AT);
    let plan: Vec<String> =
        f.rt.store()
            .read(|c| {
                Ok(c.prepare(&format!("EXPLAIN QUERY PLAN {UNUSED_CATALOG}"))?
                    .query_map([], |r| r.get(3))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap();
    assert_eq!(
        plan,
        [
            "SCAN c USING COVERING INDEX sqlite_autoindex_codemode_catalogs_1",
            "CORRELATED SCALAR SUBQUERY 1",
            "SEARCH r USING COVERING INDEX codemode_runs_catalog (catalog_digest=?)",
        ]
    );
}
