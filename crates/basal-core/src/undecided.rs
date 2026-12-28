//! Ends a run when nobody decides about its interrupted change.
//!
//! A change that was cut off leaves its run in `needs_reconcile`, and a card
//! asks the operator what happened. If a day passes without a decision, the
//! run is cancelled, so that the flow's later runs don't wait behind it for
//! ever. The interrupted call is never sent again.
//!
//! The rule reads the settled card, not the moment it settled: it holds after a
//! restart, and for runs that were waiting before this rule existed.

use std::sync::Arc;

use basal_host::core_consent::DECISION_EXPIRES_IN_MS;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{
    Result, Runtime,
    model::RunState,
    run_driver::TerminalEffects,
    run_host::RecoveredHosts,
    run_readers::RunTimer,
    run_records::{Body, Resolution, State},
    run_store::{CloseMark, TerminalWrite},
    run_store_sql::LiveRun,
};

/// `error_kind` of such a run, the reason its unknown calls are settled with,
/// and the kind of the notice to the flow's owner.
pub(crate) const UNDECIDED: &str = "undecided";
const DETAIL: &str = "Nobody decided within a day whether an interrupted change took effect, so this run ended. Its next run starts at the usual time.";
const ACTOR: &str = "basal";
/// What prefrontal provides once it can read a notice of kind `undecided`.
const NOTICE_V1: &str = "flow-owner-notice-undecided/v1";

/// A call of a live run whose outcome is unknown, as the run's log records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnknownCall {
    position: u64,
    attempts: u64,
    /// The decision card named by a recorded cancellation of this attempt.
    /// Empty when the operator cancelled without a card.
    cancelled: Option<String>,
}

pub(crate) fn unknown_calls(state: &State) -> Vec<UnknownCall> {
    state
        .calls
        .values()
        .filter(|call| call.unknown.is_some() && call.arrival.is_none())
        .filter_map(|call| {
            let attempts = call.intent.as_ref()?.attempts;
            Some(UnknownCall {
                position: call.identity.position,
                attempts,
                cancelled: call
                    .resolutions
                    .last()
                    .filter(|r| r.attempts == attempts && r.choice == crate::decisions::CANCEL)
                    .map(|r| r.elicitation_id.clone()),
            })
        })
        .collect()
}

/// Why and when a run ends without a decision.
pub(crate) struct Due {
    at: i64,
    position: u64,
    attempts: u64,
    card: String,
    /// The run's log already says that it ends this way. Only the end itself
    /// is missing, for example after a crash.
    pub(crate) recorded: bool,
}

/// When a run with these unknown calls ends without a decision, if it does.
/// Only the card of exactly the unknown attempt counts, and an open card never
/// ends a run: its provider expires it first.
pub(crate) fn due(
    conn: &Connection,
    flow: &str,
    run: &str,
    calls: &[UnknownCall],
) -> Result<Option<Due>> {
    let mut first: Option<Due> = None;
    for call in calls {
        let card: Option<(i64, String)> = conn
            .prepare_cached(
                "SELECT created_at,COALESCE(elicitation_id,dedup_key) FROM decision_cards
                 WHERE kind='reconcile' AND flow_id=?1 AND run_id=?2 AND position=?3 AND instance=?4
                   AND state IN ('expired','declined') ORDER BY seq LIMIT 1",
            )?
            .query_row(
                params![
                    flow,
                    run,
                    crate::model::position_i64(call.position)?,
                    crate::store::sqlite_integer(call.attempts)?
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let recorded = match (&call.cancelled, &card) {
            (None, _) => false,
            (Some(cancelled), Some((_, id))) if cancelled == id => true,
            // The operator cancelled the run, and that ends it.
            (Some(_), _) => return Ok(None),
        };
        let Some((created_at, card)) = card else {
            continue;
        };
        let expires = i64::try_from(DECISION_EXPIRES_IN_MS).unwrap_or(i64::MAX);
        let due = Due {
            at: if recorded {
                created_at
            } else {
                created_at.saturating_add(expires)
            },
            position: call.position,
            attempts: call.attempts,
            card,
            recorded,
        };
        if first
            .as_ref()
            .is_none_or(|first| (!due.recorded, due.at) < (!first.recorded, first.at))
        {
            first = Some(due);
        }
    }
    Ok(first)
}

/// Runs to look at in this pass. A run that is closing, or whose close failed,
/// has no timer; see [`Runtime::next_flow_wake_at`].
fn waiting(
    timers: &[(String, String, RunTimer)],
    retry_failed: bool,
) -> impl Iterator<Item = &(String, String, RunTimer)> {
    timers.iter().filter(move |(_, _, timer)| {
        !timer.unknown.is_empty() && !timer.closing && (retry_failed || !timer.close_failed)
    })
}

/// When the next run ends without a decision. With no run waiting for one,
/// this reads nothing.
pub(crate) fn next_at(
    conn: &Connection,
    timers: &[(String, String, RunTimer)],
) -> Result<Option<i64>> {
    let mut next: Option<i64> = None;
    for (id, flow, timer) in waiting(timers, false) {
        if let Some(due) = due(conn, flow, id, &timer.unknown)? {
            next = Some(next.map_or(due.at, |next| next.min(due.at)));
        }
    }
    Ok(next)
}

impl Runtime {
    /// Ends the runs whose day without a decision is over. The engine's loop
    /// calls this, so a thread of its own does the work: asking what prefrontal
    /// provides can cost a request to the daemon, and a run can still be
    /// waiting for a call to return.
    pub(crate) fn end_undecided_runs(
        &self,
        timers: &[(String, String, RunTimer)],
        now: i64,
        retry_failed: bool,
    ) -> Result<()> {
        if waiting(timers, retry_failed).next().is_none() {
            return Ok(());
        }
        let ids = self.store().read(|conn| {
            let mut ids = Vec::new();
            for (id, flow, timer) in waiting(timers, retry_failed) {
                if due(conn, flow, id, &timer.unknown)?.is_some_and(|due| due.at <= now) {
                    ids.push(id.clone());
                }
            }
            Ok(ids)
        })?;
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        // Until its mark is dropped, a run counts as closing: no later pass
        // takes it again, and its passed due time doesn't keep the engine awake.
        let runs: Vec<_> = ids
            .iter()
            .filter_map(|id| hosts.registry().get(id))
            .map(|run| (CloseMark::new(&run), run))
            .collect();
        if runs.is_empty() {
            return Ok(());
        }
        let rt = self.clone();
        self.spawn(move || {
            let hosts = rt.shared.staged_hosts.as_ref().expect("staged runtime");
            let notify = rt.shared.host.supports_core_capability(NOTICE_V1);
            for (mark, run) in runs {
                if rt.is_stopping() {
                    return;
                }
                match hosts.end_undecided(run.id(), notify) {
                    Ok(true) if !notify => tracing::info!(
                        run_id = run.id(),
                        flow_id = run.flow(),
                        "a run ended because nobody decided about it; its owner isn't told, because prefrontal doesn't provide {NOTICE_V1}"
                    ),
                    Ok(_) => {}
                    Err(error) => rt.note_close_failure(run.id(), error),
                }
                // Only now, so that no pass finds a failed end still due.
                drop(mark);
            }
            rt.shared.signal.bump();
        });
        Ok(())
    }
}

impl RecoveredHosts {
    /// Ends the run if its day without a decision is over. False when it isn't,
    /// for example because an answer came first. The cancellation is recorded
    /// under the same lock as every answer, so only one of the two can win.
    pub(crate) fn end_undecided(&self, id: &str, notify: bool) -> Result<bool> {
        let Some(run) = self.registry().get(id) else {
            return Ok(false);
        };
        let now = self.clock.now_ms();
        let found = match run.enter() {
            Ok(entrant) => entrant.finish(|records| {
                let calls = unknown_calls(records.state());
                let Some(due) = self
                    .store
                    .read(|conn| due(conn, run.flow(), id, &calls))?
                    .filter(|due| due.at <= now)
                else {
                    return Ok(None);
                };
                if !due.recorded {
                    let state = records.state();
                    let resolution = Resolution {
                        position: due.position,
                        attempts: due.attempts,
                        idempotency_key: state
                            .calls
                            .get(&due.position)
                            .and_then(|call| call.intent.as_ref())
                            .and_then(|intent| intent.idempotency_key.clone()),
                        // Recorded like the operator's own cancellation, so an
                        // older build that reads this log ends the run as well.
                        choice: crate::decisions::CANCEL.into(),
                        observed_outcome: None,
                        usage: None,
                        elicitation_id: due.card.clone(),
                    };
                    records.append(state.generation, Body::Resolution(resolution))?;
                }
                Ok(Some(due))
            })?,
            // An earlier try recorded the end, but its close failed.
            Err(_) => {
                let calls = run.read_state(unknown_calls);
                self.store
                    .read(|conn| due(conn, run.flow(), id, &calls))?
                    .filter(|due| due.recorded)
            }
        };
        let Some(due) = found else {
            return Ok(false);
        };
        let ended = self.close_cancelled(id, now, |terminal, patience| {
            terminal.error_kind = Some(UNDECIDED.into());
            terminal.error_detail = Some(DETAIL.into());
            terminal.isolate_constraint_errors = true;
            terminal.effects = Arc::new(EndEffects {
                inner: terminal.effects.clone(),
                end: End {
                    run: id.into(),
                    position: due.position,
                    card: due.card,
                    now,
                    notify,
                },
            });
            *patience = std::time::Duration::ZERO;
        });
        match ended {
            // Another closer finished the run first.
            Err(crate::CoreError::NoSuchRun(_)) => Ok(false),
            ended => ended.map(|()| true),
        }
    }
}

#[derive(Clone)]
struct End {
    run: String,
    position: u64,
    card: String,
    now: i64,
    notify: bool,
}

struct EndEffects {
    inner: Arc<dyn TerminalEffects>,
    end: End,
}

struct EndWrite {
    inner: Box<dyn TerminalWrite>,
    flow: String,
    incarnation: Option<i64>,
    end: End,
}

impl TerminalEffects for EndEffects {
    fn capture(
        &self,
        live: &LiveRun,
        state: &State,
        terminal: RunState,
    ) -> Result<Box<dyn TerminalWrite>> {
        Ok(Box::new(EndWrite {
            inner: self.inner.capture(live, state, terminal)?,
            flow: live.flow_id.clone(),
            incarnation: live.template_incarnation,
            end: self.end.clone(),
        }))
    }
}

impl TerminalWrite for EndWrite {
    fn apply(&self, tx: &Transaction<'_>) -> Result<()> {
        self.inner.apply(tx)?;
        let end = &self.end;
        crate::decisions::withdraw_run_cards(tx, &end.run, end.now)?;
        crate::reconcile::audit_answer(
            tx,
            ACTOR,
            "reconcile.undecided",
            Some(&end.run),
            Some(end.position),
            "",
            Some(&end.card),
        )?;
        if end.notify && crate::run_removal::same_incarnation(tx, &self.flow, self.incarnation)? {
            crate::owner_notice::undecided(tx, &end.run, end.now)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        run_records::{CallIdentity, Intent},
        runtime_authorization_regressions::TestRuntime,
        test_support::logs::CapturedLogs,
    };
    use basal_proto::{CallKind, HostCall, JsonText};
    use std::time::{Duration, Instant};

    /// A run of `flow` whose card expired long ago.
    fn undecided(flow: &str) -> TestRuntime {
        let f = interrupted(flow, "{}");
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE decision_cards SET state='expired',created_at=0,answered_at=1,elicitation_id='card'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        f
    }

    /// A run of `flow` with an open card about its interrupted call.
    fn interrupted(flow: &str, manifest: &str) -> TestRuntime {
        let f = TestRuntime::new();
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,created_at) VALUES (?1,0)",
                    [flow],
                )?;
                Ok(())
            })
            .unwrap();
        f.rt.fixture_run("run", flow, 1, "return 1", manifest, State::new(0))
            .unwrap();
        let call = HostCall {
            position: 0,
            kind: CallKind::Op {
                module: "mock".into(),
                op: "send".into(),
            },
            args: JsonText::null(),
        };
        f.rt.fixture_append(
            "run",
            Body::Intent(Intent {
                call: CallIdentity::new(call, crate::StoredClass::Mutation),
                idempotency_key: Some("key".into()),
                frozen_request: JsonText::null(),
                attempts: 1,
                dispatch_count_window: None,
                audit_at: 0,
                reservation: None,
            }),
        )
        .unwrap();
        let reason = "connection_lost".into();
        f.rt.fixture_append(
            "run",
            Body::Unknown {
                position: 0,
                reason,
            },
        )
        .unwrap();
        assert_eq!(f.rt.decisions_due().unwrap().len(), 1);
        f
    }

    #[test]
    fn the_card_says_whether_a_next_run_can_repeat_the_step() {
        const GOES_ON: &str = "If nobody decides within a day, this run ends and the automation goes on. Its next run may do the same step again.";
        const ENDS: &str = "If nobody decides within a day, this run ends.";
        for (trigger, instance, words) in [
            (r#"{"schedule":{"interval":"1h"}}"#, false, GOES_ON),
            (r#"{"schedule":{"at":"2027-01-01T09:00:00Z"}}"#, true, ENDS),
            // Such an instance may wait for one merge, which comes only once.
            (r#"{"events":[]}"#, true, ENDS),
            (r#"{"events":[]}"#, false, GOES_ON),
        ] {
            let f = interrupted("asked", &format!(r#"{{"trigger":{trigger}}}"#));
            if instance {
                f.rt.store()
                    .write(|tx| {
                        tx.execute(
                            "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES ('asked','{}','[]',9000000000000)",
                            [],
                        )?;
                        Ok(())
                    })
                    .unwrap();
            }
            let card = &f.rt.decisions_due().unwrap()[0];
            let once = f.rt.decides_about_one_time_run(card).unwrap();
            let shown = card
                .to_card("asked", once, &jiff::tz::TimeZone::UTC, |_| None)
                .unwrap();
            assert_eq!(shown.no_answer.as_deref(), Some(words), "{trigger}");
        }
    }

    fn pass(rt: &Runtime) {
        rt.enforce_deadlines().unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while rt.close_in_progress("run") {
            assert!(Instant::now() < deadline, "the end of the run hangs");
            std::thread::sleep(Duration::from_millis(5));
        }
        // close_in_progress can return false while the thread still owns the
        // store. Join it so Windows can remove the files when the test ends.
        rt.quiesce();
        assert_eq!(rt.thread_handle_count(), 0, "the closer was not joined");
    }

    fn count(rt: &Runtime, sql: &str) -> i64 {
        rt.store()
            .read(|c| Ok(c.query_row(sql, [], |r| r.get(0))?))
            .unwrap()
    }

    #[test]
    fn a_run_ends_without_a_notice_that_prefrontal_cannot_read() {
        let logs = CapturedLogs::all_threads();
        let f = undecided("untold");
        pass(&f.rt);
        assert_eq!(
            f.rt.run("run").unwrap().error_kind.as_deref(),
            Some(UNDECIDED)
        );
        assert_eq!(
            count(
                &f.rt,
                "SELECT count(*) FROM outbox WHERE kind='flow.owner_notice'"
            ),
            0
        );
        let told = || {
            logs.0
                .lock()
                .unwrap()
                .iter()
                .filter(|(level, fields)| {
                    // Tests running beside this one log here, too.
                    *level == tracing::Level::INFO
                        && fields.contains("its owner isn't told")
                        && fields.contains("untold")
                })
                .count()
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while told() == 0 {
            assert!(Instant::now() < deadline, "nothing was logged");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(told(), 1);
    }

    #[test]
    fn a_failed_end_waits_for_retention_instead_of_keeping_the_engine_awake() {
        let f = undecided("failed-end");
        let later = f.rt.config.clock.now_ms() + 3_600_000;
        *f.rt.shared.retention_next.lock().unwrap() = Some(later);
        assert_eq!(
            f.rt.next_flow_wake_at(None).unwrap(),
            i64::try_from(DECISION_EXPIRES_IN_MS).ok()
        );
        f.rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "CREATE TRIGGER reject_end BEFORE INSERT ON run_history
                     BEGIN SELECT RAISE(ABORT,'rejected'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        pass(&f.rt);
        let failures = "SELECT count(*) FROM audit WHERE action='run.deadline_close_failed'";
        let deadline = Instant::now() + Duration::from_secs(20);
        while count(&f.rt, failures) == 0 {
            assert!(Instant::now() < deadline, "the failure was not recorded");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(f.rt.next_flow_wake_at(None).unwrap(), Some(later));
        f.rt.store()
            .write(|tx| Ok(tx.execute_batch("DROP TRIGGER reject_end")?))
            .unwrap();
        pass(&f.rt);
        assert!(!f.rt.run("run").unwrap().state.is_terminal());

        *f.rt.shared.retention_next.lock().unwrap() = None;
        pass(&f.rt);
        assert_eq!(
            f.rt.run("run").unwrap().error_kind.as_deref(),
            Some(UNDECIDED)
        );
        let ends = "SELECT count(*) FROM audit WHERE action='reconcile.undecided'";
        assert_eq!(count(&f.rt, ends), 1);
    }
}
