use super::*;
use std::sync::Arc;

use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_proto::CallKind;

use crate::codemode::store::tests::{DIGEST, completed, new_run};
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
    let rt = Runtime::new(
        Arc::new(store),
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
    .expect("runtime startup");
    Fixture { rt, clock, dir }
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
