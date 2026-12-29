//! Offline close of work that was under way when the staged copy was taken.
//!
//! The helper runs inside the caller's SQLite transaction on a staged store.
//! It never reads or writes a run log, contacts a host, consults an old run
//! actor or touches runtime state, and it uses only the `restored_at_ms` given
//! by the caller.

use rusqlite::Transaction;
use serde::{Deserialize, Serialize};

use crate::{
    CoreError, Result,
    codemode::{
        store::{self as codemode_store, Lookup},
        supervisor,
    },
    run_store_sql as sql,
};

/// Transitions made by [`settle_interrupted`]. Running it again on an already
/// settled store makes no changes and returns all zeros.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct InterruptedCounts {
    /// Live flow runs moved from `live_runs` to `run_history` by this pass.
    pub runs_closed: usize,
    /// Obligations that became `unknown` in this pass: both Broca snapshots of
    /// closed live runs recorded as `unknown` and pre-existing `open`
    /// obligations marked `unknown`. Obligations already `unknown` or settled
    /// are not counted.
    pub obligations_unknown: usize,
    /// `codemode_runs` rows moved from `running` to `interrupted` by this pass.
    pub programs_interrupted: usize,
    /// Pending program calls without a stored intent that became `cancelled`.
    pub program_calls_cancelled: usize,
    /// Pending program calls with a stored intent that became `outcome_unknown`.
    pub program_calls_unknown: usize,
}

/// Closes every live flow run and every running program found in a staged copy
/// at `restored_at_ms`, inside `tx`.
///
/// `restored_at_ms` is written as `ended_at`, obligation `audit_at` and receipt
/// `settled_at` exactly as given, even when it is earlier than stored start
/// times; computed durations are clamped to 0 by the underlying store writers.
///
/// Deliberately left unchanged. This pass never delivers, exports, resumes or
/// requests anything. Rows that later startup code could still select to send
/// must be held back by guards the integration adds before restore is exposed;
/// ordinary retention still prunes old history on its own schedule:
/// - `codemode_scopes` rows, never marked closed, and owed scopes left open;
/// - template copies of runs with `end_instance=1`, not ended and still held;
/// - unsettled model charges of flow runs (`classify_costs` `kind='flow'`), never
///   recorded as zero;
/// - recorded program outcomes, dedup keys, late results and their
///   acknowledgements, and Broca snapshot rows themselves;
/// - decision, install and copy cards, install attempts, and undelivered or
///   unpublished outbox rows, including revocations; no card or notice is queued;
/// - run-log metadata (`log_epoch`, `log_hwm`, `gc_floor`, `run_log_segments` and
///   `restore_pending`); no audit row is written because there is no actor.
pub(super) fn settle_interrupted(
    tx: &Transaction<'_>,
    restored_at_ms: i64,
) -> Result<InterruptedCounts> {
    // Read all three work lists before writing. Live runs then gain history
    // rows and new obligations, and the `open` rows selected here belong only
    // to runs that had already ended before this pass.
    let live_ids: Vec<String> = {
        let mut stmt = tx.prepare("SELECT run_id FROM live_runs ORDER BY run_id")?;
        stmt.query_map([], |r| r.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?
    };
    let open_obligations: Vec<(String, u64)> = {
        let mut stmt = tx.prepare(
            "SELECT run_id,position FROM obligations WHERE state='open' ORDER BY run_id,position",
        )?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                crate::store::read_unsigned::<u64>(r, 1)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?
    };
    let program_ids = codemode_store::running_runs(tx)?;

    let mut counts = InterruptedCounts::default();
    for run_id in &live_ids {
        let live = sql::live(tx, run_id)?.ok_or_else(|| {
            CoreError::Corrupt(format!(
                "live run {run_id} missing inside its own transaction"
            ))
        })?;
        // Offline restore never marks a live row `history_lost` first and never
        // requires it: every live row in the staged copy is closed.
        counts.obligations_unknown += sql::close_history_lost(
            tx,
            &live,
            restored_at_ms,
            sql::LostSnapshotMode::OfflineRestore,
        )?;
        counts.runs_closed += 1;
    }

    for (run_id, position) in open_obligations {
        if sql::mark_obligation_unknown(tx, &run_id, position)? {
            counts.obligations_unknown += 1;
        }
    }

    for run_id in program_ids {
        let Lookup::Found(run) = codemode_store::lookup(tx, &run_id)? else {
            return Err(CoreError::Corrupt(format!(
                "running codemode run {run_id} not found"
            )));
        };
        // Same end record as startup recovery (`restarted` plus the output and
        // warnings already saved on the run), committed without `terminate`:
        // the scope stays owed and no waiter is signalled.
        let mut terminal = supervisor::restarted();
        terminal.output = run.output;
        terminal.warnings = run.warnings;
        let (changed, cancelled, unknown) =
            codemode_store::commit_terminal_counted(tx, &run_id, &terminal, restored_at_ms)?;
        if changed {
            counts.programs_interrupted += 1;
            counts.program_calls_cancelled += cancelled;
            counts.program_calls_unknown += unknown;
        }
    }

    Ok(counts)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        Clock, Durability, NoHooks, Store,
        codemode::store::{
            CallStart, NewRun, Outcome, RunError, Status, Terminal, calls as program_calls,
            commit_terminal, insert_call, insert_run, lookup, record_outcome,
        },
        model::RunState,
        run_log::Lsn,
        run_store_sql::{
            self as sql, EpochLsn, LiveRun, Obligation, ObligationState, Receipt, RunIdentity,
        },
    };
    use rusqlite::{Connection, Transaction, params, types::Value as SqlValue};
    use serde_json::{Value, json};
    use std::{path::PathBuf, sync::Arc};

    /// The explicit time passed to the offline pass.
    const RESTORED_AT: i64 = 10_000;
    /// The store's own manual clock, deliberately different from `RESTORED_AT`
    /// so any writer that reads the store clock instead of `restored_at_ms`
    /// produces rows the exact assertions reject.
    const STORE_CLOCK: i64 = 77_777;
    const EMPTY_CATALOG_DIGEST: &str =
        "0000000000000000000000000000000000000000000000000000000000000000";
    const RESTART_MESSAGE: &str = "The program was stopped because Basal restarted. Finished calls stand; a call that was still open may or may not have happened. Check those, then run the rest again.";

    /// Tables that this pass must leave byte-for-byte unchanged.
    const UNCHANGED_TABLES: &[&str] = &[
        "flows",
        "schedules",
        "schedule_fires",
        "trigger_inbox",
        "broca_calls",
        "run_calls",
        "flow_tool_calls",
        "codemode_scopes",
        "codemode_tool_calls",
        "codemode_models",
        "codemode_broca_calls",
        "codemode_late_results",
        "codemode_late_acks",
        "codemode_tombstones",
        "decision_cards",
        "outbox",
        "template_instances",
        "template_event_outbox",
        "run_log_segments",
        "audit",
        "kv",
    ];

    pub(in crate::restore_at_rest) struct Fixture {
        root: PathBuf,
        store: Option<Store>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            drop(self.store.take());
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    impl Fixture {
        pub(in crate::restore_at_rest) fn store(&self) -> &Store {
            self.store.as_ref().unwrap()
        }

        pub(in crate::restore_at_rest) fn root(&self) -> &std::path::Path {
            &self.root
        }
    }

    fn query_rows(
        conn: &Connection,
        sql_text: &str,
        params: impl rusqlite::Params,
    ) -> Vec<Vec<SqlValue>> {
        let mut stmt = conn.prepare(sql_text).unwrap();
        let n = stmt.column_count();
        stmt.query_map(params, |row| {
            (0..n)
                .map(|i| row.get::<_, SqlValue>(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    pub(in crate::restore_at_rest) fn dump(conn: &Connection, table: &str) -> Vec<Vec<SqlValue>> {
        let stmt = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let n = stmt.column_count();
        drop(stmt);
        let order = (1..=n).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
        query_rows(conn, &format!("SELECT * FROM {table} ORDER BY {order}"), [])
    }

    fn dump_entire_conn(conn: &Connection) -> Vec<(String, Vec<Vec<SqlValue>>)> {
        let tables: Vec<String> = query_rows(
            conn,
            "SELECT name FROM sqlite_schema WHERE type='table'
             AND (name NOT LIKE 'sqlite_%' OR name='sqlite_sequence') ORDER BY name",
            [],
        )
        .into_iter()
        .map(|mut row| match row.remove(0) {
            SqlValue::Text(name) => name,
            other => panic!("unexpected table name {other:?}"),
        })
        .collect();
        tables
            .into_iter()
            .map(|name| {
                let rows = dump(conn, &name);
                (name, rows)
            })
            .collect()
    }

    pub(in crate::restore_at_rest) fn dump_entire_store(
        store: &Store,
    ) -> Vec<(String, Vec<Vec<SqlValue>>)> {
        store.read(|c| Ok(dump_entire_conn(c))).unwrap()
    }

    fn unchanged_snapshot(store: &Store) -> Vec<(&'static str, Vec<Vec<SqlValue>>)> {
        store
            .read(|c| {
                Ok(UNCHANGED_TABLES
                    .iter()
                    .map(|t| (*t, dump(c, t)))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    }

    fn meta_without_commit_seq(store: &Store) -> Vec<Vec<SqlValue>> {
        store
            .read(|c| {
                let mut stmt = c
                    .prepare("SELECT key,value FROM meta WHERE key<>'commit_seq' ORDER BY key")
                    .unwrap();
                Ok(stmt
                    .query_map([], |r| {
                        Ok(vec![r.get::<_, SqlValue>(0)?, r.get::<_, SqlValue>(1)?])
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    }

    impl Fixture {
        /// A real temporary store, migrated through `run_cutover::Migration` to
        /// the run-log control plane, with its run-log directory removed and
        /// reopened by `Store::open` alone (migrations only, no run log), and a
        /// manual clock different from `RESTORED_AT`.
        pub(in crate::restore_at_rest) fn new(name: &str) -> Self {
            let root = crate::test_support::timestamp_scratch("restore-at-rest-s1", name);
            let migrated =
                Arc::new(Store::open(root.join("core.db"), Durability::throwaway()).unwrap());
            crate::run_cutover::Migration::new(
                migrated.clone(),
                root.join("run-log"),
                Arc::new(NoHooks),
            )
            .run()
            .unwrap();
            drop(migrated);
            let _ = std::fs::remove_dir_all(root.join("run-log"));
            assert!(!root.join("run-log").exists());

            let store = Store::open(root.join("core.db"), Durability::throwaway()).unwrap();
            store.set_clock(Clock::manual(STORE_CLOCK));
            store
                .write(|tx| {
                    let has_live: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='live_runs')",
                        [],
                        |r| r.get(0),
                    )?;
                    assert!(has_live);
                    // Non-default log watermarks and floors catch any attempt by
                    // the offline pass to advance or rewrite log metadata.
                    let mut meta = sql::meta(tx)?;
                    meta.log_hwm.lsn = Lsn {
                        sequence: 41,
                        offset: 512,
                    };
                    meta.gc_floor.first_retained = 3;
                    meta.gc_floor.synced_lsn = Lsn {
                        sequence: 40,
                        offset: 128,
                    };
                    sql::write_meta(tx, &meta)?;
                    Ok(())
                })
                .unwrap();
            store
                .read(|c| {
                    assert_eq!(
                        c.query_row(
                            "SELECT count(*) FROM sqlite_schema WHERE name='runs' AND type='table'",
                            [],
                            |r| r.get::<_, i64>(0)
                        )?,
                        0,
                        "legacy runs table dropped by cutover"
                    );
                    Ok(())
                })
                .unwrap();
            Self {
                root,
                store: Some(store),
            }
        }

        pub(in crate::restore_at_rest) fn reopen(&mut self, clock_ms: i64) {
            drop(self.store.take());
            let store = Store::open(self.root.join("core.db"), Durability::throwaway()).unwrap();
            store.set_clock(Clock::manual(clock_ms));
            self.store = Some(store);
        }

        pub(in crate::restore_at_rest) fn take_reopened(&mut self) -> Arc<Store> {
            self.reopen(STORE_CLOCK);
            Arc::new(self.store.take().unwrap())
        }
    }

    fn add_flow(tx: &Transaction<'_>, flow_id: &str, package: Option<&str>) {
        tx.execute(
            "INSERT INTO flows(flow_id,owner,state,approved_version,created_at,package) VALUES (?1,'agent-a','enabled',1,10,?2)",
            params![flow_id, package],
        )
        .unwrap();
    }

    fn code_hash(snapshot_id: i64) -> [u8; 32] {
        let mut hash = [0u8; 32];
        hash[..8].copy_from_slice(&snapshot_id.to_be_bytes());
        hash
    }

    fn add_snapshot(tx: &Transaction<'_>, snapshot_id: i64, flow_id: &str) -> [u8; 32] {
        let hash = code_hash(snapshot_id);
        tx.execute(
            "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES (?1,?2,1,?3,'return 1','{}')",
            params![snapshot_id, flow_id, hash.as_slice()],
        )
        .unwrap();
        hash
    }

    #[allow(clippy::too_many_arguments)]
    fn add_live(
        tx: &Transaction<'_>,
        run_id: &str,
        flow_id: &str,
        trigger_id: &str,
        snapshot_id: i64,
        admitted_at: i64,
        end_instance: bool,
        template_incarnation: Option<i64>,
    ) -> LiveRun {
        let hash = add_snapshot(tx, snapshot_id, flow_id);
        let live = LiveRun {
            run_id: run_id.into(),
            flow_id: flow_id.into(),
            flow_version: 1,
            trigger_id: trigger_id.into(),
            trigger_kind: "schedule".into(),
            trigger: json!({"kind":"schedule","due":admitted_at}),
            attempt: 1,
            admitted_at,
            admit_seq: snapshot_id + 10,
            admit_lsn: EpochLsn {
                log_epoch: 1,
                lsn: Lsn {
                    sequence: 2,
                    offset: snapshot_id as u64,
                },
            },
            deadline_ms: admitted_at + 60_000,
            self_input: json!({}),
            params_input: json!({}),
            grant_guards: json!([]),
            template_incarnation,
            end_instance,
        };
        sql::insert_live(
            tx,
            &live,
            &RunIdentity {
                run_id: run_id.into(),
                flow_id: flow_id.into(),
                flow_version: 1,
                code_hash: hash,
                snapshot_id,
            },
        )
        .unwrap();
        tx.execute(
            "INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at) VALUES (?1,?2,1,?3,?4)",
            params![flow_id, trigger_id, run_id, admitted_at],
        )
        .unwrap();
        live
    }

    fn add_broca(tx: &Transaction<'_>, run_id: &str, position: u64, snapshot: Value) -> Value {
        let text = snapshot.to_string();
        tx.execute(
            "INSERT INTO broca_calls(send_id,run_id,position,snapshot) VALUES (?1,?2,?3,?4)",
            params![
                format!("send-{run_id}-{position}"),
                run_id,
                position as i64,
                text
            ],
        )
        .unwrap();
        snapshot
    }

    pub(in crate::restore_at_rest) fn new_program(run_id: &str, admitted_at: i64) -> NewRun<'_> {
        NewRun {
            run_id,
            agent_id: "agent-a",
            program: "return 1;",
            catalog: "[]",
            catalog_digest: EMPTY_CATALOG_DIGEST,
            description: Some("synthetic restore program"),
            limits: "{}",
            scope: r#"{"owner":"reserved:core","ref":"r","epoch":1}"#,
            deadline_ms: admitted_at + 3_600_000,
            admitted_at,
        }
    }

    fn add_scope(tx: &Transaction<'_>, run_id: &str) {
        let request = json!({"run_id":run_id,"expires_at_ms":9_999_999_999_i64}).to_string();
        let opened = json!({"scope":{"epoch":7},"expires_at_ms":9_999_999_999_i64}).to_string();
        tx.execute(
            "INSERT INTO codemode_scopes(run_id,request,opened,refused,closed) VALUES (?1,?2,?3,0,0)",
            params![run_id, request, opened],
        )
        .unwrap();
    }

    fn add_program_cost(tx: &Transaction<'_>, run_id: &str, position: u64, reserved: f64) {
        tx.execute(
            "INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,args) VALUES ('program',?1,?2,100,?3,'{}')",
            params![run_id, position as i64, reserved],
        )
        .unwrap();
    }

    pub(in crate::restore_at_rest) fn rich_fixture(name: &str) -> Fixture {
        let f = Fixture::new(name);
        f.store()
            .write(|tx| {
                for (flow, package) in [
                    ("flow-live", None),
                    ("flow-retry", None),
                    ("flow-tpl", Some("tpl-pack")),
                    ("flow-later", None),
                    ("flow-ended", None),
                ] {
                    add_flow(tx, flow, package);
                }
                tx.execute(
                    "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version) VALUES ('flow-tpl','{\"p\":1}','[]',99999999,7,1)",
                    [],
                )
                .unwrap();

                add_live(tx, "run-live-broca", "flow-live", "trig-live-1", 101, 500, false, None);
                add_live(tx, "run-retry", "flow-retry", "trig-retry", 102, 600, false, None);
                add_live(
                    tx,
                    "run-end-instance",
                    "flow-tpl",
                    "trig-tpl",
                    103,
                    700,
                    true,
                    Some(7),
                );
                add_live(
                    tx,
                    "run-later",
                    "flow-later",
                    "trig-later",
                    104,
                    RESTORED_AT + 50_000,
                    false,
                    None,
                );

                // A live run's dedup key, an existing trigger tombstone naming
                // a first run (retry), and an unrelated idempotency tombstone.
                tx.execute(
                    "INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at) VALUES ('carrier-live','dedup-live-key','agent-a','{\"saved\":true}',550)",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO tombstones(kind,key,run_id,pruned_at) VALUES('trigger',?1,'run-first',400)",
                    [crate::admission::trigger_key("flow-retry", "trig-retry")],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO tombstones(kind,key,run_id,pruned_at) VALUES('idempotency_key','existing-idem-key','run-pruned-9',350)",
                    [],
                )
                .unwrap();

                // Six Broca snapshot kinds on one live run with a dedup key.
                add_broca(
                    tx,
                    "run-live-broca",
                    1,
                    json!({"acknowledged":true,"handle":"h-val","params":"{}","outcome":{"value":"\"ok\"","rejected":false}}),
                );
                add_broca(
                    tx,
                    "run-live-broca",
                    2,
                    json!({"acknowledged":true,"handle":"h-rej","params":"{}","outcome":{"value":"\"bad\"","rejected":true}}),
                );
                add_broca(
                    tx,
                    "run-live-broca",
                    3,
                    json!({"acknowledged":true,"handle":"h-au","unknown":"basal_restarted"}),
                );
                add_broca(
                    tx,
                    "run-live-broca",
                    4,
                    json!({"acknowledged":false,"handle":"h-uu","unknown":"basal_restarted","params":"{\"x\":1}"}),
                );
                add_broca(
                    tx,
                    "run-live-broca",
                    5,
                    json!({"acknowledged":false,"handle":"h-handle","params":"{\"y\":2}"}),
                );
                add_broca(tx, "run-live-broca", 6, json!({"acknowledged":true}));

                add_broca(
                    tx,
                    "run-retry",
                    0,
                    json!({"acknowledged":false,"unknown":"provider_down","handle":"h-retry"}),
                );
                add_broca(
                    tx,
                    "run-later",
                    0,
                    json!({"acknowledged":false,"handle":"h-later"}),
                );

                // Already-ended run with open, unknown and settled obligations.
                add_snapshot(tx, 105, "flow-ended");
                tx.execute(
                    "INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,snapshot_id) VALUES('run-ended','flow-ended',1,'trig-ended','manual','{}',100,105,900,'failed',0,'{}',0,0,0,0,1,1,'script',0,0,1,105)",
                    [],
                )
                .unwrap();
                for (position, state, handle, audit_at, receipt, settled_at) in [
                    (0, ObligationState::Open, Some("open-h0"), 850, None, None),
                    (1, ObligationState::Unknown, None, 860, None, None),
                    (
                        2,
                        ObligationState::Settled,
                        Some("settled-h2"),
                        870,
                        Some(Receipt::Value([7u8; 32])),
                        Some(875),
                    ),
                    (3, ObligationState::Open, Some("open-h3"), 855, None, None),
                ] {
                    sql::insert_obligation(
                        tx,
                        &Obligation {
                            run_id: "run-ended".into(),
                            position,
                            handle: handle.map(str::to_owned),
                            state,
                            audit_at,
                            detail: json!({"call":position}),
                            receipt,
                            settled_at,
                        },
                    )
                    .unwrap();
                }

                // Unsettled model charges of flow runs (never recorded as zero),
                // an open card, and undelivered outbox rows including revocation.
                tx.execute(
                    "INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,args) VALUES ('flow','run-ended',0,'flow-ended',820,0.75,'{}'),('flow','run-live-broca',9,'flow-live',510,0.4,'{}')",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at) VALUES ('dk-ended-0','reconcile','flow-ended',1,'run-ended',0,'ck-0',1,'{\"card\":\"existing\"}','open',860)",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO outbox(at,kind,flow_id,body,retry_at,bus_retry_at) VALUES (700,'secret.revoke_flow_grants','flow-live','{\"run_id\":\"run-live-broca\",\"version\":1,\"request\":{\"flow_install_id\":\"former-install\"}}',700,700)",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO outbox(at,kind,flow_id,body) VALUES (710,'refusal_committed','flow-live','{\"run_id\":\"run-live-broca\",\"position\":4}')",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO outbox(at,kind,flow_id,body,bus_retry_at) VALUES (720,'flow.owner_notice','flow-tpl','{\"notice\":true}',720)",
                    [],
                )
                .unwrap();

                // Running programs: recorded (ok and error), queued, sent calls,
                // saved output and warnings, and open (owed) scopes.
                assert!(
                    insert_run(tx, &new_program("prog-main", 1_000), None).unwrap(),
                );
                tx.execute(
                    "UPDATE codemode_runs SET output='saved line\n', warnings='[{\"code\":\"saved_warning\",\"message\":\"kept\"}]' WHERE run_id='prog-main'",
                    [],
                )
                .unwrap();
                assert!(
                    insert_call(
                        tx,
                        "prog-main",
                        0,
                        "tool.recorded",
                        11,
                        CallStart::Intent { at: 1_010 }
                    )
                    .unwrap()
                );
                assert!(
                    record_outcome(tx, "prog-main", 0, Outcome::Ok, None, 1_020).unwrap()
                );
                assert!(
                    insert_call(
                        tx,
                        "prog-main",
                        1,
                        "tool.failed",
                        12,
                        CallStart::Intent { at: 1_030 }
                    )
                    .unwrap()
                );
                assert!(
                    record_outcome(
                        tx,
                        "prog-main",
                        1,
                        Outcome::Error,
                        Some("tool_failed"),
                        1_040,
                    )
                    .unwrap()
                );
                assert!(
                    insert_call(tx, "prog-main", 2, "tool.queued", 13, CallStart::Queued)
                        .unwrap()
                );
                assert!(
                    insert_call(
                        tx,
                        "prog-main",
                        3,
                        "tool.sent",
                        14,
                        CallStart::Intent { at: 1_500 },
                    )
                    .unwrap()
                );
                add_program_cost(tx, "prog-main", 0, 0.5);
                tx.execute(
                    "UPDATE classify_costs SET charged=0.25 WHERE kind='program' AND run_id='prog-main' AND position=0",
                    [],
                )
                .unwrap();
                add_program_cost(tx, "prog-main", 2, 0.3);
                add_program_cost(tx, "prog-main", 3, 0.4);
                tx.execute(
                    "INSERT INTO codemode_models(run_id,position,reserved,charged,envelope) VALUES ('prog-main',0,17,11,'{\"model\":true}')",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO codemode_broca_calls(send_id,run_id,position,snapshot) VALUES ('cb-prog-0','prog-main',0,'{\"pending\":true}'),('cb-prog-3','prog-main',3,'{\"pending\":true}')",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published,withdrawal) VALUES ('direct','key-prog-main-0','prog-main','{}','reserved:tool',1,'{\"answer\":\"completed\"}')",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES ('reserved:tool','{\"late\":1}','evt-late-1',1800)",
                    [],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('reserved:tool',0)",
                    [],
                )
                .unwrap();
                add_scope(tx, "prog-main");

                assert!(
                    insert_run(tx, &new_program("prog-later", RESTORED_AT + 40_000), None)
                        .unwrap()
                );
                assert!(
                    insert_call(
                        tx,
                        "prog-later",
                        0,
                        "tool.sent_late",
                        10,
                        CallStart::Intent {
                            at: RESTORED_AT + 45_000,
                        },
                    )
                    .unwrap()
                );
                add_program_cost(tx, "prog-later", 0, 0.5);
                add_scope(tx, "prog-later");

                // Already-completed program with its own scope row.
                assert!(insert_run(tx, &new_program("prog-done", 2_000), None).unwrap());
                assert!(
                    commit_terminal(
                        tx,
                        "prog-done",
                        &Terminal {
                            status: Status::Completed,
                            value: Some("42".into()),
                            value_head: None,
                            error: None,
                            output: "done out".into(),
                            warnings: "[]".into(),
                        },
                        2_500,
                    )
                    .unwrap()
                );
                add_scope(tx, "prog-done");

                tx.execute(
                    "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('cm-pruned-1',123)",
                    [],
                )
                .unwrap();
                Ok(())
            })
            .unwrap();
        f
    }

    fn expected_full_counts() -> InterruptedCounts {
        InterruptedCounts {
            // run-live-broca, run-retry, run-end-instance, run-later.
            runs_closed: 4,
            // 3 from run-live-broca (positions 4,5,6), 1 from run-retry,
            // 1 from run-later, and 2 open obligations on run-ended (0 and 3).
            obligations_unknown: 7,
            programs_interrupted: 2,
            program_calls_cancelled: 1,
            program_calls_unknown: 2,
        }
    }

    fn expected_settled(
        run_id: &str,
        position: u64,
        handle: &str,
        receipt: Receipt,
    ) -> Option<Obligation> {
        Some(Obligation {
            run_id: run_id.into(),
            position,
            handle: Some(handle.into()),
            state: ObligationState::Settled,
            audit_at: RESTORED_AT,
            detail: Value::Null,
            receipt: Some(receipt),
            settled_at: Some(RESTORED_AT),
        })
    }

    fn expected_unknown(
        run_id: &str,
        position: u64,
        handle: Option<&str>,
        detail: Value,
        audit_at: i64,
    ) -> Option<Obligation> {
        Some(Obligation {
            run_id: run_id.into(),
            position,
            handle: handle.map(str::to_owned),
            state: ObligationState::Unknown,
            audit_at,
            detail,
            receipt: None,
            settled_at: None,
        })
    }

    #[test]
    fn offline_settle_closes_live_runs_and_programs_and_leaves_barred_rows_alone() {
        use basal_proto::{JsonText, Settlement};

        let f = rich_fixture("main");
        let s = f.store();

        // Contrast before the pass: work and barriable rows really exist.
        let count = |sql_text: &str| -> i64 {
            s.read(|c| Ok(c.query_row(sql_text, [], |r| r.get(0))?))
                .unwrap()
        };
        assert_eq!(count("SELECT count(*) FROM live_runs"), 4);
        assert_eq!(count("SELECT count(*) FROM run_history"), 1);
        assert_eq!(
            count("SELECT count(*) FROM obligations WHERE state='open'"),
            2
        );
        assert_eq!(
            count("SELECT count(*) FROM codemode_runs WHERE status='running'"),
            2
        );
        for (table, rows) in [
            ("flows", 5),
            ("template_instances", 1),
            ("trigger_inbox", 4),
            ("broca_calls", 8),
            ("flow_tool_calls", 1),
            ("decision_cards", 1),
            ("outbox", 3),
            ("codemode_scopes", 3),
            ("codemode_tool_calls", 1),
            ("codemode_models", 1),
            ("codemode_broca_calls", 2),
            ("codemode_late_results", 1),
            ("codemode_late_acks", 1),
            ("codemode_tombstones", 1),
        ] {
            assert_eq!(
                count(&format!("SELECT count(*) FROM {table}")),
                rows,
                "{table} fixture row count"
            );
        }

        let unchanged_before = unchanged_snapshot(s);
        let meta_other_before = meta_without_commit_seq(s);
        let log_meta_before = s.read(sql::meta).unwrap();
        let commit_seq_before = log_meta_before.commit_seq;
        assert_eq!(log_meta_before.log_hwm.lsn.sequence, 41);
        assert!(!s.read(|c| sql::history_lost(c, "run-live-broca")).unwrap());

        let ended_row_before = s
            .read(|c| {
                Ok(query_rows(
                    c,
                    "SELECT * FROM run_history WHERE run_id='run-ended'",
                    [],
                ))
            })
            .unwrap();
        let prog_done_before = s.read(|c| lookup(c, "prog-done")).unwrap();
        let prog_done_calls_before = s.read(|c| program_calls(c, "prog-done")).unwrap();
        let main_recorded_before = s
            .read(|c| {
                let calls = program_calls(c, "prog-main")?;
                Ok(calls[..2].to_vec())
            })
            .unwrap();
        let costs_before: Vec<(String, String, i64, Option<f64>)> = s
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT kind,run_id,position,charged FROM classify_costs ORDER BY kind,run_id,position",
                )?;
                Ok(stmt
                    .query_map([], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
        assert!(
            costs_before
                .iter()
                .any(|r| r.0 == "flow" && r.1 == "run-ended" && r.3.is_none())
        );
        assert!(
            costs_before
                .iter()
                .any(|r| r.0 == "flow" && r.1 == "run-live-broca" && r.3.is_none())
        );

        let counts = s.write(|tx| settle_interrupted(tx, RESTORED_AT)).unwrap();
        assert_eq!(counts, expected_full_counts());

        // Every barred table and every log-metadata key is byte-identical.
        assert_eq!(unchanged_snapshot(s), unchanged_before);
        assert_eq!(meta_without_commit_seq(s), meta_other_before);
        let meta_after = s.read(sql::meta).unwrap();
        assert_eq!(meta_after.commit_seq, commit_seq_before + 4);
        assert_eq!(meta_after.log_epoch, log_meta_before.log_epoch);
        assert_eq!(meta_after.log_hwm, log_meta_before.log_hwm);
        assert_eq!(meta_after.gc_floor, log_meta_before.gc_floor);
        assert_eq!(
            s.read(|c| Ok(query_rows(
                c,
                "SELECT * FROM run_history WHERE run_id='run-ended'",
                []
            )))
            .unwrap(),
            ended_row_before
        );

        // All live rows moved to cancelled history_lost history at RESTORED_AT.
        assert_eq!(count("SELECT count(*) FROM live_runs"), 0);
        assert_eq!(count("SELECT count(*) FROM run_history"), 5);
        let mut commit_seqs = Vec::new();
        for (id, flow, trigger_id) in [
            ("run-live-broca", "flow-live", "trig-live-1"),
            ("run-retry", "flow-retry", "trig-retry"),
            ("run-end-instance", "flow-tpl", "trig-tpl"),
            ("run-later", "flow-later", "trig-later"),
        ] {
            let h = s.read(|c| sql::history(c, id)).unwrap().unwrap();
            assert_eq!(h.flow_id, flow);
            assert_eq!(h.trigger_id, trigger_id);
            assert_eq!(h.state, RunState::Cancelled);
            assert_eq!(h.error_kind.as_deref(), Some("history_lost"));
            assert!(h.history_lost);
            assert_eq!(h.ended_at, RESTORED_AT);
            assert_eq!(h.first_claim_at, None);
            assert_eq!(h.result, None);
            assert_eq!(h.result_size, 0);
            assert_eq!(
                h.call_counts,
                json!({"history":"lost","detail":"unavailable","accounting":"unavailable"})
            );
            assert!(h.error_detail.as_deref().unwrap().contains("under-count"));
            assert!(!h.script_started);
            commit_seqs.push(h.commit_seq);
            assert!(s.read(|c| sql::live(c, id)).unwrap().is_none());
        }
        // run-later was admitted after RESTORED_AT: ended_at is still RESTORED_AT.
        assert!(
            s.read(|c| sql::history(c, "run-later"))
                .unwrap()
                .unwrap()
                .admitted_at
                > RESTORED_AT
        );
        commit_seqs.sort_unstable();
        assert_eq!(
            commit_seqs,
            (commit_seq_before + 1..=commit_seq_before + 4).collect::<Vec<_>>()
        );

        // Trigger tombstones: new ones name this run at RESTORED_AT; the retry's
        // existing tombstone still names the first run and no tombstone names
        // the retry's own id (that is left to ordinary retention).
        let tombs: Vec<(String, String, String, i64)> = s
            .read(|c| {
                Ok(
                    c.prepare("SELECT kind,key,run_id,pruned_at FROM tombstones")?
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .unwrap();
        assert_eq!(tombs.len(), 5, "{tombs:?}");
        let find_tomb = |kind: &str, key: &str| -> Option<(String, String, String, i64)> {
            tombs
                .iter()
                .find(|(k, tkey, _, _)| k == kind && tkey == key)
                .cloned()
        };
        assert_eq!(
            find_tomb(
                "trigger",
                &crate::admission::trigger_key("flow-retry", "trig-retry")
            ),
            Some((
                "trigger".into(),
                crate::admission::trigger_key("flow-retry", "trig-retry"),
                "run-first".into(),
                400,
            ))
        );
        assert_eq!(
            find_tomb("idempotency_key", "existing-idem-key"),
            Some((
                "idempotency_key".into(),
                "existing-idem-key".into(),
                "run-pruned-9".into(),
                350,
            ))
        );
        for (flow, trig, run_id) in [
            ("flow-live", "trig-live-1", "run-live-broca"),
            ("flow-tpl", "trig-tpl", "run-end-instance"),
            ("flow-later", "trig-later", "run-later"),
        ] {
            let key = crate::admission::trigger_key(flow, trig);
            assert_eq!(
                find_tomb("trigger", &key),
                Some(("trigger".into(), key, run_id.into(), RESTORED_AT))
            );
        }
        assert!(tombs.iter().all(|(_, _, run_id, _)| run_id != "run-retry"));

        // Obligations and settled receipts.
        assert_eq!(
            count("SELECT count(*) FROM obligations WHERE state='open'"),
            0
        );
        assert_eq!(count("SELECT count(*) FROM obligations"), 8);
        let ob = |run_id: &str, pos: u64| s.read(|c| sql::obligation(c, run_id, pos)).unwrap();

        assert_eq!(
            ob("run-live-broca", 1),
            expected_settled(
                "run-live-broca",
                1,
                "h-val",
                Receipt::Value(crate::ids::payload_hash(
                    Settlement::Fulfilled,
                    &JsonText::new("\"ok\"").unwrap(),
                )),
            )
        );
        // Rejection hashes under Settlement::Rejected, distinct from fulfilled.
        assert_eq!(
            ob("run-live-broca", 2),
            expected_settled(
                "run-live-broca",
                2,
                "h-rej",
                Receipt::Value(crate::ids::payload_hash(
                    Settlement::Rejected,
                    &JsonText::new("\"bad\"").unwrap(),
                )),
            )
        );
        assert_eq!(
            ob("run-live-broca", 3),
            expected_settled("run-live-broca", 3, "h-au", Receipt::Unknown)
        );
        assert_eq!(
            ob("run-live-broca", 4),
            expected_unknown(
                "run-live-broca",
                4,
                Some("h-uu"),
                json!({"acknowledged":false,"handle":"h-uu","unknown":"basal_restarted","params":"{\"x\":1}"}),
                RESTORED_AT,
            )
        );
        assert_eq!(
            ob("run-live-broca", 5),
            expected_unknown(
                "run-live-broca",
                5,
                Some("h-handle"),
                json!({"acknowledged":false,"handle":"h-handle","params":"{\"y\":2}"}),
                RESTORED_AT,
            )
        );
        assert_eq!(
            ob("run-live-broca", 6),
            expected_unknown(
                "run-live-broca",
                6,
                None,
                json!({"acknowledged":true}),
                RESTORED_AT,
            )
        );
        let receipts_text: String = s
            .read(|c| {
                Ok(c.query_row(
                    "SELECT receipts FROM run_history WHERE run_id='run-live-broca'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        let receipts: Value = serde_json::from_str(&receipts_text).unwrap();
        let mut receipt_keys = receipts
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        receipt_keys.sort();
        assert_eq!(receipt_keys, vec!["1", "2", "3"]);

        assert_eq!(
            ob("run-retry", 0),
            expected_unknown(
                "run-retry",
                0,
                Some("h-retry"),
                json!({"acknowledged":false,"unknown":"provider_down","handle":"h-retry"}),
                RESTORED_AT,
            )
        );
        assert_eq!(
            ob("run-later", 0),
            expected_unknown(
                "run-later",
                0,
                Some("h-later"),
                json!({"acknowledged":false,"handle":"h-later"}),
                RESTORED_AT,
            )
        );
        // Pre-existing open rows became unknown through mark_obligation_unknown
        // (audit_at and detail untouched); already-unknown and settled unchanged.
        assert_eq!(
            ob("run-ended", 0),
            expected_unknown("run-ended", 0, Some("open-h0"), json!({"call":0}), 850,)
        );
        assert_eq!(
            ob("run-ended", 1),
            expected_unknown("run-ended", 1, None, json!({"call":1}), 860)
        );
        assert_eq!(
            ob("run-ended", 3),
            expected_unknown("run-ended", 3, Some("open-h3"), json!({"call":3}), 855,)
        );
        let ended_settled = ob("run-ended", 2).unwrap();
        assert_eq!(ended_settled.state, ObligationState::Settled);
        assert_eq!(ended_settled.receipt, Some(Receipt::Value([7u8; 32])));
        assert_eq!(ended_settled.audit_at, 870);
        assert_eq!(ended_settled.settled_at, Some(875));
        assert_eq!(ended_settled.handle.as_deref(), Some("settled-h2"));

        // Model charges: only the cancelled program call's reservation went to 0.
        let costs_after: Vec<(String, String, i64, Option<f64>)> = s
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT kind,run_id,position,charged FROM classify_costs ORDER BY kind,run_id,position",
                )?;
                Ok(stmt
                    .query_map([], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
        let mut expected_costs = costs_before.clone();
        let mut changed_rows = 0;
        for row in &mut expected_costs {
            if row.0 == "program" && row.1 == "prog-main" && row.2 == 2 {
                assert_eq!(row.3, None);
                row.3 = Some(0.0);
                changed_rows += 1;
            }
        }
        assert_eq!(changed_rows, 1);
        assert_eq!(costs_after, expected_costs);
        for (kind, run_id, pos, charged) in &costs_after {
            if kind == "flow" {
                assert!(
                    charged.is_none(),
                    "flow charge for {run_id} became {charged:?}"
                );
            }
            if kind == "program" && (pos == &3 || run_id == "prog-later") {
                assert!(charged.is_none(), "unknown call charge became {charged:?}");
            }
        }

        // Codemode runs, calls, saved output/warnings, restart error and scopes.
        let Lookup::Found(main_run) = s.read(|c| lookup(c, "prog-main")).unwrap() else {
            panic!("prog-main must still be stored");
        };
        assert_eq!(main_run.status, Status::Interrupted);
        assert_eq!(
            main_run.error,
            Some(RunError {
                code: "basal_restarted".into(),
                message: RESTART_MESSAGE.into(),
            })
        );
        assert_eq!(main_run.output, "saved line\n");
        assert_eq!(
            main_run.warnings,
            "[{\"code\":\"saved_warning\",\"message\":\"kept\"}]"
        );
        assert_eq!(main_run.value, None);
        assert_eq!(main_run.ended_at, Some(RESTORED_AT));
        assert_eq!(main_run.duration_ms, Some(RESTORED_AT - 1_000));

        let main_calls = s.read(|c| program_calls(c, "prog-main")).unwrap();
        assert_eq!(main_calls.len(), 4);
        assert_eq!(main_calls[..2], main_recorded_before[..]);
        assert_eq!(
            main_calls[2],
            crate::codemode::store::CallRecord {
                position: 2,
                tool: "tool.queued".into(),
                idempotency_key: crate::codemode::store::call_key("prog-main", 2),
                input_bytes: 13,
                intent_at: None,
                entered_at: None,
                outcome: Outcome::Cancelled,
                code: None,
                duration_ms: None,
                waited_on_person: false,
            }
        );
        assert_eq!(
            main_calls[3],
            crate::codemode::store::CallRecord {
                position: 3,
                tool: "tool.sent".into(),
                idempotency_key: crate::codemode::store::call_key("prog-main", 3),
                input_bytes: 14,
                intent_at: Some(1_500),
                entered_at: Some(1_500),
                outcome: Outcome::OutcomeUnknown,
                code: Some("no_outcome".into()),
                duration_ms: Some(RESTORED_AT - 1_500),
                waited_on_person: false,
            }
        );

        // Later-starting program and sent call: durations clamp to 0, ended_at
        // is RESTORED_AT as given.
        let Lookup::Found(later_run) = s.read(|c| lookup(c, "prog-later")).unwrap() else {
            panic!("prog-later must still be stored");
        };
        assert_eq!(later_run.status, Status::Interrupted);
        assert_eq!(later_run.ended_at, Some(RESTORED_AT));
        assert_eq!(later_run.duration_ms, Some(0));
        assert_eq!(
            later_run.error.as_ref().map(|e| e.code.as_str()),
            Some("basal_restarted")
        );
        let later_calls = s.read(|c| program_calls(c, "prog-later")).unwrap();
        assert_eq!(
            later_calls,
            vec![crate::codemode::store::CallRecord {
                position: 0,
                tool: "tool.sent_late".into(),
                idempotency_key: crate::codemode::store::call_key("prog-later", 0),
                input_bytes: 10,
                intent_at: Some(RESTORED_AT + 45_000),
                entered_at: Some(RESTORED_AT + 45_000),
                outcome: Outcome::OutcomeUnknown,
                code: Some("no_outcome".into()),
                duration_ms: Some(0),
                waited_on_person: false,
            }]
        );

        // Already-terminal program and its open scope are untouched, and no
        // scope was closed or marked for close.
        assert_eq!(
            s.read(|c| lookup(c, "prog-done")).unwrap(),
            prog_done_before
        );
        assert_eq!(
            s.read(|c| program_calls(c, "prog-done")).unwrap(),
            prog_done_calls_before
        );
        assert_eq!(
            count("SELECT count(*) FROM codemode_scopes WHERE closed=0 AND refused=0"),
            3
        );
        assert_eq!(
            s.read(codemode_store::running_runs).unwrap(),
            Vec::<String>::new()
        );
        assert!(!s.read(sql::restore_pending).unwrap());
        assert!(!f.root.join("run-log").exists());
    }

    #[test]
    fn offline_settle_repeat_and_reopen_without_run_log_change_nothing() {
        let mut f = rich_fixture("repeat");
        let first = f
            .store()
            .write(|tx| settle_interrupted(tx, RESTORED_AT))
            .unwrap();
        assert_eq!(first, expected_full_counts());

        let settled_once = dump_entire_store(f.store());
        // `cortexkit_fence` holds the Store's writer lease epoch and advances
        // on every `Store::open`, before the pass itself runs.
        let settled_once_no_fence: Vec<_> = settled_once
            .iter()
            .filter(|(name, _)| name != "cortexkit_fence")
            .cloned()
            .collect();
        let writes_before = f.store().write_transactions_for_test();
        let second = f
            .store()
            .write(|tx| settle_interrupted(tx, RESTORED_AT))
            .unwrap();
        assert_eq!(second, InterruptedCounts::default());
        assert_eq!(f.store().write_transactions_for_test(), writes_before + 1);
        assert_eq!(dump_entire_store(f.store()), settled_once);

        // Reopen with only Store::open (no run log, no run-log directory), a new
        // store clock and a different restored_at_ms: nothing is settled twice.
        f.reopen(STORE_CLOCK + 5_000_000);
        assert!(!f.root.join("run-log").exists());
        let writes_before_reopen_run = f.store().write_transactions_for_test();
        let third = f
            .store()
            .write(|tx| settle_interrupted(tx, RESTORED_AT + 123_456))
            .unwrap();
        assert_eq!(third, InterruptedCounts::default());
        assert_eq!(
            f.store().write_transactions_for_test(),
            writes_before_reopen_run + 1
        );
        let after_reopen = dump_entire_store(f.store());
        let after_reopen_no_fence: Vec<_> = after_reopen
            .into_iter()
            .filter(|(name, _)| name != "cortexkit_fence")
            .collect();
        assert_eq!(after_reopen_no_fence, settled_once_no_fence);
    }

    #[test]
    fn offline_settle_rolls_back_every_table_on_injected_failure() {
        let f = rich_fixture("rollback");
        let s = f.store();
        let before = dump_entire_store(s);

        // 1. Caller closure fails after the helper already closed everything
        // inside the transaction.
        let closure_err = s
            .write(|tx| -> crate::Result<InterruptedCounts> {
                let counts = settle_interrupted(tx, RESTORED_AT)?;
                assert_eq!(counts, expected_full_counts());
                Err(CoreError::Invalid("injected caller failure".into()))
            })
            .unwrap_err();
        assert_eq!(
            closure_err,
            CoreError::Invalid("injected caller failure".into())
        );
        assert_eq!(dump_entire_store(s), before);

        // 2. A database trigger aborts on the last live run in run_id order,
        // after three runs were already closed inside the helper.
        s.write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER fail_mid_restore BEFORE INSERT ON run_history
                 WHEN NEW.run_id='run-retry'
                 BEGIN SELECT RAISE(ABORT, 'injected mid-pass failure'); END;",
            )?;
            Ok(())
        })
        .unwrap();
        let trigger_err = s
            .write(|tx| settle_interrupted(tx, RESTORED_AT))
            .unwrap_err();
        assert!(
            trigger_err
                .to_string()
                .contains("injected mid-pass failure"),
            "unexpected error: {trigger_err}"
        );
        s.write(|tx| {
            tx.execute_batch("DROP TRIGGER fail_mid_restore;")?;
            Ok(())
        })
        .unwrap();
        assert_eq!(dump_entire_store(s), before);

        // Running again after the rollback settles every run cleanly once.
        let after = s.write(|tx| settle_interrupted(tx, RESTORED_AT)).unwrap();
        assert_eq!(after, expected_full_counts());
    }

    #[test]
    fn offline_settle_on_empty_migrated_store_writes_nothing() {
        let f = Fixture::new("empty");
        let s = f.store();
        let before = dump_entire_store(s);
        let counts = s.write(|tx| settle_interrupted(tx, RESTORED_AT)).unwrap();
        assert_eq!(counts, InterruptedCounts::default());
        assert_eq!(dump_entire_store(s), before);
        assert!(!f.root.join("run-log").exists());
    }

    #[test]
    fn live_mode_of_shared_helper_keeps_open_obligations_and_receipts() {
        use basal_proto::{JsonText, Settlement};

        let f = Fixture::new("live-mode");
        let s = f.store();
        s.write(|tx| {
            add_flow(tx, "flow-live", None);
            add_live(tx, "run-live-close", "flow-live", "trig-live", 201, 50, false, None);
            tx.execute("UPDATE live_runs SET history_lost=1 WHERE run_id='run-live-close'", [])?;
            add_broca(
                tx,
                "run-live-close",
                0,
                json!({"acknowledged":true,"handle":"h0","outcome":{"value":"\"ok\"","rejected":false}}),
            );
            add_broca(
                tx,
                "run-live-close",
                1,
                json!({"acknowledged":true,"handle":"h1","outcome":{"value":"\"no\"","rejected":true}}),
            );
            add_broca(
                tx,
                "run-live-close",
                2,
                json!({"acknowledged":true,"handle":"h2","unknown":"lost"}),
            );
            add_broca(
                tx,
                "run-live-close",
                3,
                json!({"acknowledged":false,"handle":"h3","unknown":"provider_lost"}),
            );
            add_broca(
                tx,
                "run-live-close",
                4,
                json!({"acknowledged":false,"handle":"h-open","params":"{\"a\":1}"}),
            );
            Ok(())
        })
        .unwrap();

        let newly_unknown = s
            .write(|tx| {
                let live = sql::live(tx, "run-live-close")?.expect("live row exists");
                sql::close_history_lost(tx, &live, 101, sql::LostSnapshotMode::LiveReconcile)
            })
            .unwrap();
        assert_eq!(newly_unknown, 1);

        let ob = |pos: u64| {
            s.read(|c| sql::obligation(c, "run-live-close", pos))
                .unwrap()
        };
        assert_eq!(
            ob(0),
            Some(Obligation {
                run_id: "run-live-close".into(),
                position: 0,
                handle: Some("h0".into()),
                state: ObligationState::Settled,
                audit_at: 101,
                detail: Value::Null,
                receipt: Some(Receipt::Value(crate::ids::payload_hash(
                    Settlement::Fulfilled,
                    &JsonText::new("\"ok\"").unwrap(),
                ))),
                settled_at: Some(101),
            })
        );
        assert_eq!(
            ob(1),
            Some(Obligation {
                run_id: "run-live-close".into(),
                position: 1,
                handle: Some("h1".into()),
                state: ObligationState::Settled,
                audit_at: 101,
                detail: Value::Null,
                receipt: Some(Receipt::Value(crate::ids::payload_hash(
                    Settlement::Rejected,
                    &JsonText::new("\"no\"").unwrap(),
                ))),
                settled_at: Some(101),
            })
        );
        assert_eq!(
            ob(2),
            Some(Obligation {
                run_id: "run-live-close".into(),
                position: 2,
                handle: Some("h2".into()),
                state: ObligationState::Settled,
                audit_at: 101,
                detail: Value::Null,
                receipt: Some(Receipt::Unknown),
                settled_at: Some(101),
            })
        );
        assert_eq!(
            ob(3),
            Some(Obligation {
                run_id: "run-live-close".into(),
                position: 3,
                handle: Some("h3".into()),
                state: ObligationState::Unknown,
                audit_at: 101,
                detail: json!({"acknowledged":false,"handle":"h3","unknown":"provider_lost"}),
                receipt: None,
                settled_at: None,
            })
        );
        // Live reconcile still inserts `open` for a snapshot with a handle and
        // no unknown reason; offline mode must never produce this row.
        assert_eq!(
            ob(4),
            Some(Obligation {
                run_id: "run-live-close".into(),
                position: 4,
                handle: Some("h-open".into()),
                state: ObligationState::Open,
                audit_at: 101,
                detail: json!({"acknowledged":false,"handle":"h-open","params":"{\"a\":1}"}),
                receipt: None,
                settled_at: None,
            })
        );
        let h = s
            .read(|c| sql::history(c, "run-live-close"))
            .unwrap()
            .unwrap();
        assert_eq!(h.state, RunState::Cancelled);
        assert_eq!(h.ended_at, 101);
        assert!(h.history_lost);
    }
}
