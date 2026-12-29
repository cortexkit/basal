//! When the engine should next wake, read without doing any of the work: the
//! earliest schedule, run deadline, end of a run nobody decided about,
//! deferred-call retry, retention pass
//! (codemode runs' 24-hour pruning included), install-gate retry or pool
//! timer, and whether any consent card is open.

use crate::{Result, Runtime, clock::timer_due};

/// The earliest due time of a schedule that can plan its next fire.
fn next_schedule_sql() -> String {
    format!(
        "SELECT MIN(next_due_ms) FROM schedules WHERE state='active' AND {}",
        crate::admission::execution_ready_sql("schedules.flow_id")
    )
}

fn next_schedule(conn: &rusqlite::Connection) -> Result<Option<i64>> {
    Ok(conn
        .prepare_cached(&next_schedule_sql())?
        .query_row([], |r| r.get(0))?)
}

impl Runtime {
    /// The earlier of [`Self::next_flow_wake_at`] and
    /// [`Self::next_contact_at`], for a caller that does both kinds of work on
    /// one thread.
    pub fn next_wake_at(&self, pool_next: Option<i64>) -> Result<Option<i64>> {
        Ok(
            [self.next_flow_wake_at(pool_next)?, self.next_contact_at()?]
                .into_iter()
                .flatten()
                .min(),
        )
    }

    /// When work that waits for another module's answer is next due: a check of
    /// a lost permission, a vault revocation or a wait for fleet keys. The
    /// engine does this apart from its flows, whose timers must not include it:
    /// while a module does not answer, the work stays due.
    pub fn next_contact_at(&self) -> Result<Option<i64>> {
        let grant: Option<i64> = self.store().read(|c| {
            let waiting = crate::restore_at_rest::home_wait::blocks_execution_sql("l.flow_id");
            Ok(c.query_row(
                &format!("SELECT MIN(next_poll_at) FROM flow_grant_losses l WHERE state='polling' AND echoable=1 AND NOT {waiting}"),
                [],
                |r| r.get(0),
            )?)
        })?;
        Ok([
            grant,
            self.secret_revocation_next_wake()?,
            self.secret_install_wait_next_wake()?,
        ]
        .into_iter()
        .flatten()
        .min())
    }

    /// Earliest durable timer, retention pass, install-gate retry, or pool
    /// timer, on the runtime clock. Pending work is signalled separately:
    /// including it here would spin while all activation slots are occupied.
    pub fn next_flow_wake_at(&self, pool_next: Option<i64>) -> Result<Option<i64>> {
        let runs = self.live_run_timers()?;
        // A failed close is retried by retention, not by that run's stale
        // timers. A close in progress wakes the engine when it is done; until
        // then its passed deadline would keep the engine from ever waiting.
        let timers = || {
            runs.iter()
                .map(|(_, _, timer)| timer)
                .filter(|timer| !timer.close_failed && !timer.closing)
        };
        let deadline = timers().filter_map(|timer| timer.deadline_at).min();
        let retry = timers()
            .flat_map(|timer| [timer.deferral_retry_at, timer.body_retry_at])
            .flatten()
            .min();
        let durable = self.store().read(|c| {
            let schedule = next_schedule(c)?;
            let expiry = crate::templates::InstanceEnds::next_expiry(self.store(), c)?;
            let codemode = crate::codemode::retention::next_sweep_at(c)?;
            let moved = crate::agent_move::next_check_at(c)?;
            let undecided = crate::undecided::next_at(c, &runs)?;
            Ok([
                schedule, deadline, retry, codemode, expiry, moved, undecided,
            ]
            .into_iter()
            .flatten()
            .min())
        })?;
        let retention = *self
            .shared
            .retention_next
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let trim = *self
            .shared
            .trim_next
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let log = *self
            .shared
            .log_next
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let now = self.config.clock.now_ms();
        let gate = self
            .shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|b| b.retry_at_ms)
            .filter(|at| !timer_due(*at, now, self.config.install_gate_retry_max))
            .min();
        Ok(
            [durable, retention.or(Some(now)), trim, log, gate, pool_next]
                .into_iter()
                .flatten()
                .min(),
        )
    }

    /// Whether basal has any operator decision card still waiting for an
    /// answer. Install cards instead read status when core signals a committed
    /// decision. The operator-answer poller reads durable inventory so it stays
    /// correct across a restart.
    pub fn has_open_cards(&self) -> Result<bool> {
        self.store().read(|c| {
            Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM decision_cards WHERE state='open')",
                [],
                |r| r.get(0),
            )?)
        })
    }
}

#[cfg(test)]
#[path = "idle_pass_tests.rs"]
mod idle_pass_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Clock, RunState, StoredClass,
        run_records::{Body, CallIdentity, Claim, Deferred, Intent, State},
    };
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    use basal_proto::{CallKind, JsonText};
    use std::sync::Arc;

    fn fixture() -> crate::runtime_authorization_regressions::TestRuntime {
        let mut f = crate::runtime_authorization_regressions::TestRuntime::new();
        Arc::make_mut(&mut f.rt.config).clock = Clock::manual(0);
        Arc::make_mut(&mut f.rt.config).install_gate = crate::InstallGate::Off;
        Arc::make_mut(&mut f.rt.config).limits.default_deadline =
            std::time::Duration::from_millis(600000);
        *f.rt.shared.retention_next.lock().unwrap() = Some(3_600_000);
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,created_at) VALUES ('flow',0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        f
    }

    fn pending(rt: &Runtime) {
        rt.store().write(|tx| {
            tx.execute("UPDATE flows SET approved_version=1 WHERE flow_id='flow'", [])?;
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
                VALUES ('flow',1,?1,'{}','return 1','operator','approved',0,'fixture')",
                [crate::ids::code_hash("return 1", "{}").as_slice()])?;
            Ok(())
        }).unwrap();
        rt.fixture_run("run", "flow", 1, "return 1", "{}", State::new(0))
            .unwrap();
    }

    #[test]
    fn migrated_install_card_retry_at_does_not_wake_the_engine() {
        let f = fixture();
        let rt = &f.rt;
        rt.store().write(|tx| {
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                VALUES ('flow',1,zeroblob(32),'{}','return 1','operator','validated',0)", [])?;
            tx.execute("INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,retry_at)
                VALUES ('legacy','flow',1,zeroblob(32),'operator','{}','pending',0,-1)", [])?;
            Ok(())
        }).unwrap();
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(3_600_000));
    }

    #[test]
    fn next_wake_combines_schedule_deadline_deferred_pool_and_retention() {
        let f = fixture();
        let rt = &f.rt;
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(3_600_000));
        assert_eq!(rt.next_wake_at(Some(900000)).unwrap(), Some(900000));
        pending(rt);
        let activation = rt.fixture_activation("run").unwrap();
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(600000));
        let call = basal_proto::HostCall {
            position: 0,
            kind: CallKind::Op {
                module: "mock".into(),
                op: "send".into(),
            },
            args: JsonText::null(),
        };
        rt.fixture_append(
            "run",
            Body::Intent(Intent {
                call: CallIdentity::new(call, StoredClass::KeyedMutation),
                idempotency_key: Some("key".into()),
                frozen_request: JsonText::null(),
                attempts: 1,
                dispatch_count_window: None,
                audit_at: 0,
                reservation: None,
            }),
        )
        .unwrap();
        rt.fixture_append(
            "run",
            Body::Deferred(Deferred {
                position: 0,
                retry_not_before: 10000,
                cause: serde_json::to_string(&FlowRefusal::new(
                    RefusalReason::ResourceBusy,
                    "mock",
                    "send",
                ))
                .unwrap(),
                audit_at: 0,
                proven_unsent: true,
                refund_dispatch: true,
                attempt: None,
            }),
        )
        .unwrap();
        activation.park(&[0]).unwrap();
        rt.shared.staged_owners.lock().unwrap().remove("run");
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(10000));
        rt.config.clock.set(10000);
        assert_eq!(rt.startable().unwrap().len(), 1);
        assert_eq!(rt.run("run").unwrap().state, RunState::Pending);
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(600000));
        rt.store().write(|tx|{tx.execute("INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at) VALUES('flow',1,'{}','active',0,20000,0)",[])?;Ok(())}).unwrap();
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(20000));
        rt.store()
            .write(|tx| {
                tx.execute("UPDATE schedules SET state='disabled'", [])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(600000));
        rt.config.clock.set(600000);
        assert_eq!(rt.enforce_deadlines().unwrap(), ["run"]);
        assert_eq!(rt.next_wake_at(None).unwrap(), Some(3_600_000));
    }

    #[test]
    fn a_deferred_call_does_not_wait_as_long_as_the_clock_was_put_back() {
        const HOUR: i64 = 3_600_000;
        let f = fixture();
        let rt = &f.rt;
        rt.config.clock.set(HOUR);
        pending(rt);
        let activation = rt.fixture_activation("run").unwrap();
        let call = basal_proto::HostCall {
            position: 0,
            kind: CallKind::Op {
                module: "mock".into(),
                op: "send".into(),
            },
            args: JsonText::null(),
        };
        rt.fixture_append(
            "run",
            Body::Intent(Intent {
                call: CallIdentity::new(call, StoredClass::KeyedMutation),
                idempotency_key: Some("key".into()),
                frozen_request: JsonText::null(),
                attempts: 1,
                dispatch_count_window: None,
                audit_at: HOUR,
                reservation: None,
            }),
        )
        .unwrap();
        let deferred = Deferred {
            position: 0,
            retry_not_before: HOUR + 10_000,
            cause: serde_json::to_string(&FlowRefusal::new(
                RefusalReason::ResourceBusy,
                "mock",
                "send",
            ))
            .unwrap(),
            audit_at: HOUR,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        };
        rt.fixture_append("run", Body::Deferred(deferred.clone()))
            .unwrap();
        activation.park(&[0]).unwrap();
        rt.shared.staged_owners.lock().unwrap().remove("run");
        assert!(rt.startable().unwrap().is_empty());
        rt.config.clock.set(0);
        assert_eq!(rt.startable().unwrap().len(), 1);

        // A hold has no end of its own, whatever the clock does.
        let hold = Deferred {
            retry_not_before: i64::MAX,
            ..deferred
        };
        assert!(!hold.due(0));
    }

    #[test]
    fn completed_runs_do_not_keep_deferred_or_deadline_timers_live() {
        let f = fixture();
        pending(&f.rt);
        f.rt.fixture_finish("run", RunState::Failed, None, Some(("test", "ended")))
            .unwrap();
        assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(3_600_000));
    }

    fn failed_deadline_close_fixture() -> crate::runtime_authorization_regressions::TestRuntime {
        let f = fixture();
        *f.rt.shared.retention_next.lock().unwrap() = None;
        let mut state = State::new(0);
        state.claim = Some(Claim {
            first_claim_ms: 0,
            deadline_at: 10,
        });
        for id in ["bad", "good"] {
            f.rt.fixture_run(id, "flow", 1, "return 1", "{}", state.clone())
                .unwrap();
        }
        f.rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "CREATE TRIGGER reject_bad_deadline_close BEFORE INSERT ON run_history
                WHEN NEW.run_id='bad' BEGIN SELECT RAISE(ABORT,'bad run projection'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        f.rt.config.clock.set(10);
        f
    }

    fn deadline_failure_audits(rt: &Runtime) -> Vec<(i64, String)> {
        rt.store().read(|c| {
            Ok(c.prepare("SELECT at,detail FROM audit WHERE action='run.deadline_close_failed' AND run_id='bad'")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?)
        }).unwrap()
    }

    #[test]
    fn failed_deadline_close_leaves_other_runs_and_timers_unblocked() {
        let f = failed_deadline_close_fixture();
        assert_eq!(f.rt.enforce_deadlines().unwrap(), ["good"]);
        assert_eq!(f.rt.run("good").unwrap().state, RunState::Failed);
        let due = f.rt.shared.retention_next.lock().unwrap().unwrap();
        assert_eq!(due, 3_600_010);
        assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(due));
        assert!(f.rt.staged_startable().unwrap().is_empty());
        let audits = deadline_failure_audits(&f.rt);
        assert_eq!(audits.len(), 1);
        assert!(audits[0].1.contains("bad run projection"));
    }

    #[test]
    fn failed_deadline_close_retries_only_on_retention_without_reauditing() {
        let f = failed_deadline_close_fixture();
        assert_eq!(f.rt.enforce_deadlines().unwrap(), ["good"]);
        let audits = deadline_failure_audits(&f.rt);
        assert_eq!(audits.len(), 1);
        f.rt.config.clock.set(3_600_010);
        assert!(f.rt.enforce_deadlines().unwrap().is_empty());
        assert_eq!(deadline_failure_audits(&f.rt), audits);
        f.rt.store()
            .write(|tx| {
                tx.execute_batch("DROP TRIGGER reject_bad_deadline_close")?;
                Ok(())
            })
            .unwrap();
        f.rt.config.clock.set(3_600_011);
        assert!(f.rt.enforce_deadlines().unwrap().is_empty());
        assert!(!f.rt.run("bad").unwrap().state.is_terminal());
        f.rt.config.clock.set(7_200_010);
        assert_eq!(f.rt.enforce_deadlines().unwrap(), ["bad"]);
        assert_eq!(deadline_failure_audits(&f.rt), audits);
    }

    #[test]
    fn next_schedule_uses_the_due_index() {
        let conn = crate::runtime_authorization_regressions::connection();
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", next_schedule_sql()))
            .unwrap()
            .query_map([], |r| r.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH schedules USING COVERING INDEX schedules_due")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("SCAN schedules")),
            "{plan:?}"
        );
        for catalog_lookup in [
            "SEARCH active USING INDEX catalog_installs_active (package=?)",
            "SEARCH i USING INDEX sqlite_autoindex_catalog_installs_1 (package=? AND version=?)",
        ] {
            assert!(
                plan.iter().any(|line| line.contains(catalog_lookup)),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn restored_home_wait_is_not_a_due_wake_and_costs_one_key_lookup() {
        use rusqlite::StatementStatus;

        let c = crate::runtime_authorization_regressions::connection();
        c.execute_batch(
            "INSERT INTO flows(flow_id,created_at,state) VALUES ('due',1,'enabled');
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES ('due',1,zeroblob(32),'{}','','sole-author','validated',1);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES ('due',1,'{}','active',1,2,1);",
        ).unwrap();
        let steps = || {
            let mut query = c.prepare(&next_schedule_sql()).unwrap();
            assert_eq!(query.query_row([], |r| r.get::<_, i64>(0)).unwrap(), 2);
            query.get_status(StatementStatus::VmStep)
        };
        let baseline = steps();
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<512)
                 INSERT INTO meta SELECT 'restore.home.wait:agent-'||i,'restored' FROM n;",
        )
        .unwrap();
        assert_eq!(steps(), baseline);
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4096)
                 INSERT INTO meta SELECT 'history-'||i,'old' FROM n;",
        )
        .unwrap();
        assert_eq!(steps(), baseline);
        c.execute(
            "INSERT INTO meta VALUES ('restore.home.wait:sole-author','restored')",
            [],
        )
        .unwrap();
        assert_eq!(next_schedule(&c).unwrap(), None);
        c.execute(
            "UPDATE flows SET owner='explicit-wait-free' WHERE flow_id='due'",
            [],
        )
        .unwrap();
        assert_eq!(next_schedule(&c).unwrap(), Some(2));
    }
}
