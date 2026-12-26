use super::LOAD_CALLS;
use crate::{
    Clock, InstallGate, RunState, StoredClass,
    ops::{Health, LastRun, RunAges},
    run_records::{Body, CallIdentity, Claim, Deferred, Intent, State},
    runtime_authorization_regressions::TestRuntime,
};
use basal_proto::{CallKind, HostCall, JsonText};
use std::{collections::BTreeMap, sync::Arc};

fn intent(position: u64) -> Body {
    Body::Intent(Intent {
        call: CallIdentity::new(
            HostCall {
                position,
                kind: CallKind::Op {
                    module: "mock".into(),
                    op: "send".into(),
                },
                args: JsonText::null(),
            },
            StoredClass::KeyedMutation,
        ),
        idempotency_key: Some(format!("key-{position}")),
        frozen_request: JsonText::null(),
        attempts: 1,
        dispatch_count_window: None,
        audit_at: 0,
        reservation: None,
    })
}

fn fixture() -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(1000);
    config.install_gate = InstallGate::Off;
    config.limits.default_deadline = std::time::Duration::from_millis(60_000);
    *f.rt.shared.retention_next.lock().unwrap() = Some(3_600_000);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at) VALUES ('flow',0),('empty',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    // The old failure is separated from the current streak by 189 successes.
    for n in 1..=200 {
        let (state, kind, exempt) = match n {
            1 | 191 | 200 => (RunState::Failed, Some("script"), false),
            192 | 199 => (RunState::Cancelled, None, false),
            193 => (RunState::Failed, Some("readiness_rejection"), false),
            194 => (RunState::Failed, Some("agent_retired"), false),
            195 => (RunState::Failed, Some("version_revoked"), false),
            196 => (RunState::Failed, Some("deadline"), true),
            197 => (RunState::Failed, Some("deadline"), false),
            198 => (RunState::EngineMismatch, None, false),
            _ => (RunState::Succeeded, None, false),
        };
        let id = format!("finished-{n:03}");
        let mut snapshot = State::new(n);
        snapshot.deadline_exempt = exempt;
        f.rt.fixture_run(&id, "flow", 1, "return 1", "{}", snapshot)
            .unwrap();
        // Admission order, not end time, defines the last run. The newest
        // failure also has the earliest end time in the counted streak.
        f.rt.config.clock.set(if n == 200 { 999 } else { 3000 + n });
        f.rt.fixture_close(&id, state, None, kind.map(|k| (k, "test failure")))
            .unwrap();
    }
    f.rt.config.clock.set(1000);
    for (id, at) in [
        ("pending", 100),
        ("suspended", 200),
        ("reconcile", 300),
        ("running", 400),
    ] {
        let mut state = State::new(at);
        if matches!(id, "running" | "suspended") {
            state.claim = Some(Claim {
                first_claim_ms: 1000,
                deadline_at: 61_000,
            });
            state.parked = id == "suspended";
        }
        f.rt.fixture_run(id, "flow", 1, "return 1", "{}", state)
            .unwrap();
    }
    f.rt.fixture_append("suspended", intent(0)).unwrap();
    f.rt.fixture_append(
        "suspended",
        Body::Deferred(Deferred {
            position: 0,
            retry_not_before: 10_000,
            cause: "provider busy".into(),
            audit_at: 1000,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        }),
    )
    .unwrap();
    f.rt.fixture_append("reconcile", intent(0)).unwrap();
    f.rt.fixture_append(
        "reconcile",
        Body::Unknown {
            position: 0,
            reason: "connection_lost".into(),
        },
    )
    .unwrap();
    f.rt.store().write(|tx| {
        tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES ('finished-001',7,'unknown',0,'{}'),('finished-002',8,'open',0,'{}')", [])?;
        Ok(())
    }).unwrap();
    f
}

fn measured<T>(reader: impl FnOnce() -> T) -> (T, usize) {
    LOAD_CALLS.with(|calls| calls.set(0));
    let value = reader();
    (value, LOAD_CALLS.with(|calls| calls.get()))
}

#[test]
fn health_counts_history_but_loads_only_live_runs() {
    let f = fixture();
    f.rt.store()
        .write(|tx| {
            tx.execute("INSERT INTO meta(key,value) VALUES('draining','1')", [])?;
            Ok(())
        })
        .unwrap();
    let (health, loads) = measured(|| f.rt.health().unwrap());
    assert_eq!(loads, 0, "health must not load whole runs");
    assert_eq!(
        health,
        Health {
            runs: BTreeMap::from([
                ("succeeded".into(), 189),
                ("failed".into(), 8),
                ("cancelled".into(), 2),
                ("engine_mismatch".into(), 1),
                ("pending".into(), 1),
                ("running".into(), 1),
                ("suspended".into(), 1),
                ("needs_reconcile".into(), 1),
            ]),
            unfinished: BTreeMap::from([
                ("pending".into(), vec!["pending".into()]),
                ("running".into(), vec!["running".into()]),
                ("suspended".into(), vec!["suspended".into()]),
                ("needs_reconcile".into(), vec!["reconcile".into()]),
            ]),
            unknown_calls: vec![("finished-001".into(), 7), ("reconcile".into(), 0)],
            open_obligations: vec![
                ("finished-001".into(), 7),
                ("finished-002".into(), 8),
                ("reconcile".into(), 0),
                ("suspended".into(), 0)
            ],
            quarantined: 0,
            draining: true,
        }
    );
}

#[test]
fn flow_health_preserves_streak_and_loads_only_live_runs() {
    let f = fixture();
    let (flows, loads) = measured(|| f.rt.flow_health().unwrap());
    assert_eq!(loads, 0, "flow health must not load whole runs");
    assert_eq!(flows.len(), 2);
    let empty = &flows[0];
    assert_eq!(empty.flow_id, "empty");
    assert_eq!(empty.last_run, None);
    assert_eq!(empty.consecutive_failures, 0);
    assert_eq!(empty.failure_first_seen_ms, None);
    assert_eq!(empty.oldest_overdue_ms, None);
    assert!(empty.needs_reconcile.is_empty());
    let flow = &flows[1];
    assert_eq!(flow.flow_id, "flow");
    assert_eq!(
        flow.last_run,
        Some(LastRun {
            run_id: "finished-200".into(),
            state: "failed".into(),
            error_kind: Some("script".into()),
            ended_at: 999,
        })
    );
    assert_eq!(flow.consecutive_failures, 4);
    assert_eq!(flow.failure_first_seen_ms, Some(999));
    assert_eq!(flow.oldest_overdue_ms, Some(900));
    assert_eq!(flow.waiting_reason.as_deref(), Some("provider busy"));
    assert_eq!(flow.needs_reconcile, ["reconcile"]);
}

#[test]
fn engine_readers_load_only_live_runs_amid_history() {
    let f = fixture();
    let (wake, loads) = measured(|| f.rt.next_wake_at(None).unwrap());
    // Timer passes read each live run's few timer fields under its actor, so
    // they load no run at all, live or finished.
    assert_eq!(loads, 0, "wake calculation must not materialize runs");
    assert_eq!(wake, Some(10_000));
    let (ages, loads) = measured(|| f.rt.run_ages().unwrap());
    assert_eq!(loads, 0, "run ages must not load whole runs");
    assert_eq!(
        ages,
        RunAges {
            oldest_pending_ms: Some(900),
            oldest_suspended_ms: Some(800),
            oldest_needs_reconcile_ms: Some(700),
        }
    );
    let (expired, loads) = measured(|| f.rt.enforce_deadlines().unwrap());
    assert_eq!(loads, 0, "deadline enforcement must not materialize runs");
    assert!(expired.is_empty());
    f.rt.config.clock.set(61_000);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), ["suspended", "running"]);
    assert_eq!(
        f.rt.run("reconcile").unwrap().state,
        RunState::NeedsReconcile
    );
}

#[test]
fn recent_flow_runs_bound_loads_and_preserve_admission_order() {
    let f = fixture();
    f.rt.fixture_run("other-flow", "empty", 1, "return 1", "{}", State::new(0))
        .unwrap();
    let (runs, loads) = measured(|| f.rt.recent_runs_for_flow("flow", 20).unwrap());
    assert_eq!(loads, 0, "a page needs no script, manifest or result");
    let mut expected: Vec<_> = (185..=200).map(|n| format!("finished-{n:03}")).collect();
    expected.extend(["pending", "suspended", "reconcile", "running"].map(String::from));
    assert_eq!(
        runs.iter().map(|r| r.run_id.clone()).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(runs[0].state, RunState::Succeeded);
    assert_eq!(runs[6].state, RunState::Failed);
    assert_eq!(runs[7].state, RunState::Cancelled);
    assert_eq!(runs[16].state, RunState::Pending);
    assert_eq!(runs[18].state, RunState::NeedsReconcile);
    for (flow, limit) in [("flow", 0), ("missing", 20)] {
        let (runs, loads) = measured(|| f.rt.recent_runs_for_flow(flow, limit).unwrap());
        assert!(runs.is_empty());
        assert_eq!(loads, 0);
    }
    let all = f.rt.runs_for_flow("flow").unwrap();
    assert_eq!(all.len(), 204);
    assert_eq!(all.first().unwrap().run_id, "finished-001");
    assert_eq!(all.last().unwrap().run_id, "running");
    // A tie at the page boundary must use the same run-id ordering across
    // live and finished rows, rather than preferring either table.
    f.rt.store().write(|tx| {
        tx.execute("UPDATE run_history SET admit_seq=(SELECT admit_seq FROM live_runs WHERE run_id='running') WHERE run_id='finished-200'", [])?;
        Ok(())
    }).unwrap();
    let (runs, loads) = measured(|| f.rt.recent_runs_for_flow("flow", 2).unwrap());
    assert_eq!(loads, 0);
    assert_eq!(
        runs.iter().map(|r| r.run_id.as_str()).collect::<Vec<_>>(),
        ["finished-200", "running"]
    );
    assert_eq!(
        f.rt.recent_runs_for_flow("flow", 1).unwrap()[0].run_id,
        "running"
    );
}

#[test]
fn timer_passes_do_not_read_run_snapshot_blobs() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let f = TestRuntime::new();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at) VALUES ('flow',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.rt.fixture_run("run", "flow", 1, "return 1", "{}", State::new(0))
        .unwrap();
    *f.rt.shared.retention_next.lock().unwrap() = Some(i64::MAX);
    let reads = Arc::new(AtomicUsize::new(0));
    let meter = reads.clone();
    f.rt.store()
        .with_writer_for_test(|conn| {
            conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                if let AuthAction::Read {
                    table_name: "run_snapshots",
                    column_name: "script" | "manifest",
                    ..
                } = ctx.action
                {
                    meter.fetch_add(1, Ordering::Relaxed);
                }
                Authorization::Allow
            }))
        })
        .unwrap();
    f.rt.next_wake_at(None).unwrap();
    let wake = reads.swap(0, Ordering::Relaxed);
    assert!(f.rt.enforce_deadlines().unwrap().is_empty());
    let deadlines = reads.swap(0, Ordering::Relaxed);
    assert_eq!(
        f.rt.staged_startable().unwrap(),
        [("run".into(), "flow".into())]
    );
    let startable = reads.swap(0, Ordering::Relaxed);
    assert_eq!(
        [wake, deadlines, startable],
        [0, 0, 0],
        "script/manifest column reads (wake, deadlines, startable)"
    );
}

/// Everything of a flow's health that no run decides, so that a wrong join or
/// column shows.
fn add_details(f: &TestRuntime) {
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a',approved_version=2,state_epoch=3,last_state_reset_at=70,
                     scope_health='{}' WHERE flow_id='flow';
                 INSERT INTO flows(flow_id,owner,package,approved_version,created_at,state,disabled_by,disabled_reason,disabled_at,scope_health,agent_retirement)
                     VALUES('stopped','agent_b','pack',1,0,'disabled','runtime','saturated',9,'{\"code\":\"no_flow_scope\"}','{\"agent_id\":\"agent_b\"}'),
                           ('paused',NULL,NULL,1,0,'disabled','operator:x','pause',8,NULL,NULL),
                           ('revoked','agent_b','pack',1,0,'enabled',NULL,NULL,NULL,NULL,NULL);
                 INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES('revoked',1,'test',0);
                 INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,installed_at,approved_at,approval_kind,approval_rule,install_check_error)
                     VALUES('flow',1,zeroblob(32),'{}','','agent_a','superseded','card',0,0,'card',NULL,'old check'),
                           ('flow',2,zeroblob(32),'{}','','agent_a','approved','rule',0,0,'policy','own',NULL),
                           ('flow',3,zeroblob(32),'{}','','agent_a','validated',NULL,0,NULL,NULL,NULL,'new check');
                 INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                     VALUES('flow',2,'{}','active',0,50,0),('empty',1,'{}','disabled',0,1,0);
                 INSERT INTO schedule_fires(seq,flow_id,trigger_id,version,due_ms,payload,planned_at)
                     VALUES(900001,'stopped','a',1,20,'{}',0),(900002,'stopped','b',1,10,'{}',0);
                 INSERT INTO event_flow_health(flow_id,overflow,skipped_before_install,filtered_out,stale_dropped)
                     VALUES('flow',1,2,3,4),('stopped',5,6,7,8);
                 INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                     VALUES('stopped','s','1','{}','backlog',0),('stopped','s','2','{}','backlog',0),
                           ('stopped','s','3','{}','refused',0),('flow','s','1','{}','admitted',0);
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                     VALUES('flow','plexus','a','A',1,'run',2,'polling',0,0),('flow','plexus','b','B',1,'run',2,'cleared',0,0),
                           ('stopped','plexus','c','C',0,'run',1,'stopped',0,0);",
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn the_joined_health_says_what_one_query_for_each_field_says() {
    let f = fixture();
    add_details(&f);
    let flows = f.rt.flow_health().unwrap();
    assert_eq!(
        flows.iter().map(|h| h.flow_id.as_str()).collect::<Vec<_>>(),
        ["empty", "flow", "paused", "revoked", "stopped"]
    );
    for health in &flows {
        let id = health.flow_id.as_str();
        let number = |sql: &str| -> Option<i64> {
            use rusqlite::OptionalExtension;
            f.rt.store()
                .read(|c| Ok(c.query_row(sql, [id], |r| r.get(0)).optional()?.flatten()))
                .unwrap()
        };
        let text = |sql: &str| -> Option<String> {
            f.rt.store()
                .read(|c| Ok(c.query_row(sql, [id], |r| r.get(0))?))
                .unwrap()
        };
        let counter = |column: &str| {
            let sql = format!("SELECT {column} FROM event_flow_health WHERE flow_id=?1");
            u64::try_from(number(&sql).unwrap_or(0)).unwrap()
        };
        assert_eq!(health.filtered_out, counter("filtered_out"), "{id}");
        assert_eq!(health.stale_dropped, counter("stale_dropped"), "{id}");
        assert_eq!(
            health.skipped_before_install,
            counter("skipped_before_install"),
            "{id}"
        );
        assert_eq!(health.event_overflow, counter("overflow"), "{id}");
        assert_eq!(
            Some(health.event_backlog as i64),
            number("SELECT COUNT(*) FROM event_receipts WHERE flow_id=?1 AND state='backlog'"),
            "{id}"
        );
        assert_eq!(
            Some(i64::from(health.state_epoch)),
            number("SELECT state_epoch FROM flows WHERE flow_id=?1")
        );
        assert_eq!(
            health.last_state_reset_at,
            number("SELECT last_state_reset_at FROM flows WHERE flow_id=?1")
        );
        let record =
            f.rt.store()
                .read(|c| crate::install::flow(c, id))
                .unwrap()
                .unwrap();
        assert_eq!(
            (
                health.owner.clone(),
                health.enabled,
                health.approved_version,
                health.disabled_by.clone(),
                health.disabled_reason.clone(),
            ),
            (
                record.owner,
                record.enabled,
                record.approved_version,
                record.disabled_by,
                record.disabled_reason
            )
        );
        assert_eq!(health.auto_disabled, id == "stopped");
        let losses: Vec<_> =
            f.rt.store()
                .read(|c| crate::grant_loss::losses(c, Some(id)))
                .unwrap()
                .into_iter()
                .filter(|loss| matches!(loss.state.as_str(), "polling" | "stopped"))
                .collect();
        assert_eq!(health.grant_losses, losses, "{id}");
        assert_eq!(
            health
                .agent_retirement
                .as_ref()
                .map(serde_json::Value::to_string),
            text("SELECT agent_retirement FROM flows WHERE flow_id=?1")
        );
        if id != "flow" {
            // This one's reason comes from a deferred call of its run.
            assert_eq!(
                health.waiting_reason,
                text("SELECT scope_health FROM flows WHERE flow_id=?1")
            );
        }
        let pending = (id == "flow").then_some(100);
        let since = [
            number("SELECT next_due_ms FROM schedules WHERE flow_id=?1 AND state='active'"),
            number("SELECT MIN(due_ms) FROM schedule_fires WHERE flow_id=?1"),
            pending,
        ];
        assert_eq!(
            health.oldest_overdue_ms,
            since.into_iter().flatten().map(|at| 1000 - at).max(),
            "{id}"
        );
    }
    let flow = &flows[1];
    assert_eq!(flow.waiting_reason.as_deref(), Some("provider busy"));
    assert_eq!(
        flow.approval,
        Some(serde_json::json!({"kind":"policy","rule":"own"}))
    );
    assert_eq!(
        flow.install_checks,
        [
            serde_json::json!({"version":1,"error":"old check"}),
            serde_json::json!({"version":3,"error":"new check"})
        ]
    );
    assert_eq!(
        flows[2].approval,
        Some(serde_json::json!({"kind":"unknown"}))
    );
    assert_eq!(flows[3].approval, None, "its approval was revoked");
}

#[test]
fn health_of_chosen_flows_is_that_part_of_all_and_costs_nothing_for_the_rest() {
    let f = fixture();
    add_details(&f);
    let all = f.rt.flow_health().unwrap();
    let chosen = |ids: &[&str]| {
        let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
        f.rt.flow_health_of(&ids).unwrap()
    };
    for ids in [
        &[][..],
        &["missing"],
        &["flow"],
        &["stopped", "flow", "missing", "flow"],
        &["revoked", "paused", "empty"],
    ] {
        let expected: Vec<_> = all
            .iter()
            .filter(|health| ids.contains(&health.flow_id.as_str()))
            .cloned()
            .collect();
        assert_eq!(chosen(ids), expected, "{ids:?}");
    }

    let steps = || f.rt.store().steps_for_test(|| chosen(&["empty"])).1;
    steps();
    let few = steps();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at,removed)
                 WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2000)
                 SELECT 'ended-'||x,0,1 FROM n",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let many = steps();
    assert!(many <= few + few / 10, "{few} steps became {many}");
}

#[test]
fn the_diagnoses_get_the_same_facts_as_from_whole_runs_and_full_health() {
    let f = fixture();
    add_details(&f);
    let (runs, loads) = measured(|| f.rt.unfinished_runs().unwrap());
    assert_eq!(loads, 0);
    let expected: Vec<_> =
        f.rt.health()
            .unwrap()
            .unfinished
            .values()
            .flatten()
            .map(|id| {
                let run = f.rt.run(id).unwrap();
                crate::UnfinishedRun {
                    run_id: run.run_id,
                    flow_id: run.flow_id,
                    state: run.state,
                    admitted_at: run.admitted_at,
                    deadline_at: run.deadline_at,
                }
            })
            .collect();
    assert_eq!(runs, expected);
    assert_eq!(runs.len(), 4);

    let failures = f.rt.flow_failures().unwrap();
    let expected: Vec<_> =
        f.rt.flow_health()
            .unwrap()
            .into_iter()
            .filter(|health| health.enabled || health.auto_disabled)
            .map(|health| {
                (
                    health.flow_id,
                    health.auto_disabled,
                    health.consecutive_failures,
                    health.failure_first_seen_ms,
                )
            })
            .collect();
    assert_eq!(
        failures
            .iter()
            .map(|flow| (
                flow.flow_id.clone(),
                flow.auto_disabled,
                flow.consecutive_failures,
                flow.failure_first_seen_ms
            ))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        failures.last().map(|flow| flow.disabled_at),
        Some(Some(9)),
        "the runtime stopped it"
    );

    let (deferred, loads) = measured(|| f.rt.deferred_calls().unwrap());
    assert_eq!(loads, 0);
    assert_eq!(
        deferred,
        vec![("suspended".to_owned(), "flow".to_owned(), 0, 10_000)]
    );
}

#[test]
fn a_history_page_shows_what_the_whole_runs_say() {
    let f = fixture();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE live_runs SET history_lost=1 WHERE run_id='running'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let whole = f.rt.runs_for_flow("flow").unwrap();
    for limit in [1, 3, 20, 300] {
        let page = f.rt.recent_runs_for_flow("flow", limit).unwrap();
        let expected: Vec<_> = whole
            .iter()
            .skip(whole.len().saturating_sub(limit as usize))
            .map(|run| crate::RunSummary {
                run_id: run.run_id.clone(),
                trigger: run.trigger.clone(),
                admitted_at: run.admitted_at,
                ended_at: run.ended_at,
                state: run.state,
                error_kind: run.error_kind.clone(),
                error_detail: run.error_detail.clone(),
            })
            .collect();
        assert_eq!(page, expected, "limit {limit}");
    }
    let page = f.rt.recent_runs_for_flow("flow", 4).unwrap();
    let kinds: Vec<_> = page.iter().map(|run| run.error_kind.as_deref()).collect();
    assert_eq!(
        kinds,
        [None, None, Some("unknown_outcome"), Some("history_lost")]
    );
}
