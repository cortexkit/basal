//! Reader snapshots of log-backed runs. Actors are copied before
//! SQLite is opened; a terminal row wins if a run closed between the two reads.

use basal_proto::{JsonText, RecordedOutcome};
use rusqlite::{Connection, OptionalExtension};
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CoreError, Result,
    model::{CallRow, DispatchState, Run, RunState},
    run_records::{CallState, State},
    run_store_sql as sql,
};

#[cfg(test)]
thread_local! {
    /// Whole runs loaded from the store, and whole states copied from actors.
    static LOAD_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "run_reader_tests.rs"]
mod tests;

/// Whether a retired version's vault grants must stay. A secret is fetched only
/// by the `net.fetch` built-in inside a live dispatch, and scripts cannot call
/// the vault's own ops, so a closed run cannot use a grant again: its
/// unsettled obligations only wait to record an outcome, and its decision
/// cards only settle that record. Neither is checked here.
pub(crate) const RETIREMENT_PENDING: &str =
    "EXISTS(SELECT 1 FROM classify_costs c WHERE c.kind='flow' AND c.run_id=r.run_id AND c.charged IS NULL)
        OR EXISTS(SELECT 1 FROM outbox o WHERE o.kind='refusal_committed' AND CAST(json_extract(o.body,'$.run_id') AS TEXT)=r.run_id)";

const RETIREMENT_LIVE: &str = "EXISTS(SELECT 1 FROM live_runs l WHERE l.run_id=r.run_id)";

pub(crate) fn retirement_busy(conn: &Connection, flow: &str, version: u64) -> Result<bool> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM run_identities r WHERE r.flow_id=?1 AND r.flow_version=?2 AND ({RETIREMENT_LIVE} OR {RETIREMENT_PENDING}))"),
        rusqlite::params![flow, crate::store::sqlite_integer(version)?],
        |r| r.get(0),
    )?)
}

pub(crate) fn catalog_retirement_busy(conn: &Connection, install: &str) -> Result<bool> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM catalog_run_installs r WHERE r.install_id=?1 AND ({RETIREMENT_LIVE} OR {RETIREMENT_PENDING}))"),
        [install],
        |r| r.get(0),
    )?)
}

#[cfg(test)]
pub(crate) fn undo_retirement_busy(
    conn: &Connection,
    exchange_id: &str,
    position: i64,
) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM undo_denied_runs r WHERE r.exchange_id=?1 AND r.position=?2
           AND ({RETIREMENT_LIVE} OR {RETIREMENT_PENDING}))"
    ))?
        .query_row(rusqlite::params![exchange_id, position], |r| r.get(0))?)
}

pub(crate) fn lifecycle(state: &State, active: bool) -> RunState {
    if state
        .calls
        .values()
        .any(|c| c.unknown.is_some() && c.arrival.is_none())
    {
        RunState::NeedsReconcile
    } else if active {
        RunState::Running
    } else if state.parked {
        RunState::Suspended
    } else {
        RunState::Pending
    }
}

pub(crate) struct RunTimer {
    pub(crate) lifecycle: RunState,
    /// When the run's time is up; see [`crate::run_store::Run::deadline`].
    pub(crate) deadline_at: Option<i64>,
    pub(crate) deferral_retry_at: Option<i64>,
    pub(crate) body_retry_at: Option<i64>,
    pub(crate) close_failed: bool,
    /// The run is being closed, perhaps waiting for a call to return. None of
    /// its timers matters any more.
    pub(crate) closing: bool,
    /// Its calls that wait for a decision; see [`crate::undecided`].
    pub(crate) unknown: Vec<crate::undecided::UnknownCall>,
}

impl RunTimer {
    pub(crate) fn of(
        state: &State,
        owner_generation: Option<u64>,
        close_failed: bool,
        closing: bool,
    ) -> Self {
        let lifecycle = lifecycle(state, owner_generation == Some(state.generation));
        let deferral_retry_at = if lifecycle == RunState::Suspended {
            state
                .calls
                .values()
                .filter(|call| call.arrival.is_none())
                .filter_map(|call| call.deferred.as_ref().map(|d| d.retry_not_before))
                .min()
        } else {
            None
        };
        let body_retry_at = state.event_bodies.last().and_then(|body| match body {
            crate::run_records::Body::EventBody {
                body: None,
                retry_at,
                ..
            } => *retry_at,
            _ => None,
        });
        Self {
            lifecycle,
            deadline_at: matches!(
                lifecycle,
                RunState::Pending | RunState::Running | RunState::Suspended
            )
            .then(|| state.claim.as_ref().map(|claim| claim.deadline_at))
            .flatten(),
            deferral_retry_at,
            body_retry_at,
            close_failed,
            closing,
            unknown: crate::undecided::unknown_calls(state),
        }
    }
}

/// What the reports on all runs need of a live one. It is read in place under
/// the run's actor, because copying the state would copy every request and
/// result of the run.
pub(crate) struct LiveReport {
    pub(crate) state: RunState,
    pub(crate) deadline_at: Option<i64>,
    /// Why the first of its calls that wait to be sent again was put off.
    pub(crate) waiting: Option<String>,
    /// Calls whose outcome is unknown.
    pub(crate) unknown: Vec<u64>,
    /// Calls without any outcome yet.
    pub(crate) open: Vec<u64>,
}

impl LiveReport {
    fn of(state: &State, active: bool) -> Self {
        let without_arrival = || state.calls.values().filter(|call| call.arrival.is_none());
        Self {
            state: lifecycle(state, active),
            deadline_at: state.claim.as_ref().map(|claim| claim.deadline_at),
            waiting: without_arrival()
                .find_map(|call| call.deferred.as_ref().map(|d| d.cause.clone())),
            unknown: without_arrival()
                .filter(|call| call.unknown.is_some())
                .map(|call| call.identity.position)
                .collect(),
            open: without_arrival()
                .filter(|call| call.sync.is_none())
                .map(|call| call.identity.position)
                .collect(),
        }
    }
}

/// An unfinished run with its report.
pub(crate) struct ReportedRun {
    pub(crate) run_id: String,
    pub(crate) flow_id: String,
    pub(crate) admitted_at: i64,
    pub(crate) report: LiveReport,
}

/// The unfinished runs in admission order, of the flows in the JSON array
/// `flows` or of all. A run that ended after `reports` were read has left
/// `live_runs` and is not listed; one admitted since has no report yet.
pub(crate) fn reported_runs(
    conn: &Connection,
    mut reports: BTreeMap<String, LiveReport>,
    flows: Option<&str>,
) -> Result<Vec<ReportedRun>> {
    let mut stmt = conn.prepare_cached(
        "SELECT run_id,flow_id,admitted_at,history_lost FROM live_runs
         WHERE ?1 IS NULL OR flow_id IN (SELECT value FROM json_each(?1))
         ORDER BY admit_seq,run_id",
    )?;
    let runs = stmt.query_map([flows], |r| {
        let run_id: String = r.get(0)?;
        let admitted_at = r.get(2)?;
        let mut report = reports
            .remove(&run_id)
            .unwrap_or_else(|| LiveReport::of(&State::new(admitted_at), false));
        if r.get(3)? {
            report.state = RunState::NeedsReconcile;
        }
        Ok(ReportedRun {
            run_id,
            flow_id: r.get(1)?,
            admitted_at,
            report,
        })
    })?;
    Ok(runs.collect::<rusqlite::Result<_>>()?)
}

/// An unfinished run as the diagnoses show it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnfinishedRun {
    pub run_id: String,
    pub flow_id: String,
    pub state: RunState,
    pub admitted_at: i64,
    /// When the run's time is up, with what the computer slept since its claim.
    pub deadline_at: Option<i64>,
}

/// A run as a history page lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct RunSummary {
    pub run_id: String,
    pub trigger: JsonText,
    pub admitted_at: i64,
    pub ended_at: Option<i64>,
    pub state: RunState,
    pub error_kind: Option<String>,
    pub error_detail: Option<String>,
}

/// The fields of a reader's [`Run`] that come from the live actor state,
/// copied under the actor.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveFields {
    fingerprint: Option<String>,
    generation: u64,
    readiness: u64,
    awaited: Vec<u64>,
    broken: u64,
    lifecycle: RunState,
    deadline_at: Option<i64>,
    /// The first unresolved calls, as shown in `error_detail`.
    unknown: Vec<serde_json::Value>,
}

impl LiveFields {
    pub(crate) fn of(state: &State, active: bool) -> Self {
        let unknown = state.calls.values().filter(|c| c.arrival.is_none() && c.unknown.is_some()).take(5).map(|call| {
            let reason = call.unknown.as_deref().and_then(crate::run_records::parse_unknown_reason);
            let code = if reason == Some(basal_host::UnknownReason::ProviderLostRun) { "unknown_run" } else { reason.map_or("unknown", |r| r.as_str()) };
            serde_json::json!({"position":call.identity.position,"code":code,"reason":reason.map(|r| r.as_str()),"handle":call.accepted.as_ref().map(|h| h.chars().take(256).collect::<String>())})
        }).collect();
        Self {
            fingerprint: state.fingerprint.clone(),
            generation: state.generation,
            readiness: state.readiness,
            awaited: state.awaited.clone(),
            broken: state.broken,
            lifecycle: lifecycle(state, active),
            deadline_at: state.claim.as_ref().map(|c| c.deadline_at),
            unknown,
        }
    }

    /// Why the run can't go on, as a finished run says why it failed.
    fn error_kind(&self, history_lost: bool) -> Option<String> {
        if history_lost {
            Some("history_lost".into())
        } else {
            (!self.unknown.is_empty()).then(|| "unknown_outcome".into())
        }
    }

    fn error_detail(&self) -> Option<String> {
        (!self.unknown.is_empty())
            .then(|| serde_json::json!({"positions":self.unknown}).to_string())
    }
}

pub(crate) fn load(
    conn: &Connection,
    id: &str,
    snapshot: Option<&State>,
    active: bool,
    owner: &str,
) -> Result<Run> {
    load_with(
        conn,
        id,
        snapshot.map(|s| LiveFields::of(s, active)),
        active,
        owner,
    )
}

/// The code hash and the manifest that a run was admitted with. Neither ever
/// changes, so a caller may keep them for as long as it handles the run.
pub(crate) fn pinned_manifest(conn: &Connection, id: &str) -> Result<([u8; 32], String)> {
    let identity = sql::identity(conn, id)?.ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
    let manifest = conn.query_row(
        "SELECT manifest FROM run_snapshots WHERE snapshot_id=?1",
        [identity.snapshot_id],
        |r| r.get(0),
    )?;
    Ok((identity.code_hash, manifest))
}

/// Whether a run has ended, for a caller that copied its live fields under the
/// actor before this read. A run without a live or a finished row is an error.
pub(crate) fn ended(conn: &Connection, id: &str) -> Result<bool> {
    let (finished, live): (bool, bool) = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM run_history WHERE run_id=?1),
                    EXISTS(SELECT 1 FROM live_runs WHERE run_id=?1)",
        )?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if !finished && !live {
        return Err(CoreError::NoSuchRun(id.into()));
    }
    Ok(finished)
}

fn load_with(
    conn: &Connection,
    id: &str,
    fields: Option<LiveFields>,
    active: bool,
    owner: &str,
) -> Result<Run> {
    #[cfg(test)]
    LOAD_CALLS.with(|calls| calls.set(calls.get() + 1));
    let identity = sql::identity(conn, id)?.ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
    let (script, manifest) = conn.query_row(
        "SELECT script,manifest FROM run_snapshots WHERE snapshot_id=?1",
        [identity.snapshot_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let history = sql::history(conn, id)?;
    let live = sql::live(conn, id)?;
    let history_lost = live.is_some() && sql::history_lost(conn, id)?;
    let state = fields.unwrap_or_else(|| {
        LiveFields::of(
            &State::new(live.as_ref().map_or(0, |l| l.admitted_at)),
            active,
        )
    });
    let (trigger_id, trigger, admitted_at, admit_seq) = if let Some(h) = &history {
        (
            h.trigger_id.clone(),
            h.trigger.clone(),
            h.admitted_at,
            h.admit_seq,
        )
    } else if let Some(l) = &live {
        (
            l.trigger_id.clone(),
            l.trigger.clone(),
            l.admitted_at,
            l.admit_seq,
        )
    } else {
        return Err(CoreError::NoSuchRun(id.into()));
    };
    let attempt = if let Some(l) = &live {
        l.attempt
    } else {
        conn.query_row(
            "SELECT attempt FROM trigger_inbox WHERE run_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(1)
    };
    Ok(Run {
        run_id: id.into(),
        flow_id: identity.flow_id,
        trigger_id,
        attempt,
        trigger: crate::model::json(trigger.to_string(), "trigger")?,
        // Finished summaries deliberately do not retain activation inputs.
        self_input: crate::model::json(
            live.as_ref()
                .map_or_else(|| "null".into(), |l| l.self_input.to_string()),
            "self input",
        )?,
        params_input: crate::model::json(
            live.as_ref()
                .map_or_else(|| "null".into(), |l| l.params_input.to_string()),
            "params input",
        )?,
        grant_guards: crate::model::json(
            live.as_ref()
                .map_or_else(|| "[]".into(), |l| l.grant_guards.to_string()),
            "grant guards",
        )?,
        script,
        manifest,
        code_hash: identity.code_hash,
        fingerprint: state.fingerprint.clone(),
        state: match &history {
            Some(history) => history.state,
            None if history_lost => RunState::NeedsReconcile,
            None => state.lifecycle,
        },
        owner: (history.is_none() && active).then(|| owner.into()),
        generation: state.generation,
        readiness: state.readiness,
        awaited: state.awaited.clone(),
        result: history
            .as_ref()
            .and_then(|h| h.result.as_ref().map(ToString::to_string)),
        error_kind: history
            .as_ref()
            .and_then(|h| h.error_kind.clone())
            .or_else(|| state.error_kind(history_lost)),
        error_detail: history
            .as_ref()
            .and_then(|h| h.error_detail.clone())
            .or_else(|| state.error_detail()),
        broken: history
            .as_ref()
            .map_or(u32::try_from(state.broken).unwrap_or(u32::MAX), |h| {
                h.broken
            }),
        admitted_at,
        ended_at: history.as_ref().map(|h| h.ended_at),
        flow_version: Some(identity.flow_version),
        admit_seq: Some(admit_seq),
        deadline_ms: live.as_ref().map(|l| l.deadline_ms),
        deadline_at: history.is_none().then_some(state.deadline_at).flatten(),
    })
}

pub(crate) fn call(call: &CallState) -> Result<CallRow> {
    let intent = call.intent.as_ref();
    let outcome = if let Some(sync) = &call.sync {
        Some(RecordedOutcome {
            settlement: basal_proto::Settlement::Fulfilled,
            value: sync.value.clone(),
            delivery_order: sync.delivery_order,
        })
    } else {
        call.delivery_order.and_then(|order| {
            call.arrival.as_ref().map(|a| RecordedOutcome {
                settlement: a.settlement,
                value: a.value.clone(),
                delivery_order: order,
            })
        })
    };
    Ok(CallRow {
        position: call.identity.position,
        kind: call.identity.kind.clone(),
        args: call.identity.args.clone(),
        args_digest: call.identity.args_digest,
        idempotency_key: intent
            .and_then(|i| i.idempotency_key.clone())
            .unwrap_or_default(),
        class: call.identity.class,
        dispatch: if call.unknown.is_some() && call.arrival.is_none() {
            DispatchState::Unknown
        } else if call.deferred.is_some() && call.arrival.is_none() {
            DispatchState::Deferred
        } else if call.accepted.is_some() {
            DispatchState::Accepted
        } else if intent.is_some() {
            DispatchState::Sent
        } else {
            DispatchState::None
        },
        attempts: u32::try_from(intent.map_or(0, |i| i.attempts))
            .map_err(|_| CoreError::Corrupt("attempts overflow".into()))?,
        handle: call.accepted.clone(),
        outcome,
        request: intent.map(|i| i.frozen_request.clone()),
        scope_cut: call.scope_cut,
        payload_pruned: false,
    })
}

pub(crate) fn calls(conn: &Connection, id: &str, snapshot: Option<&State>) -> Result<Vec<CallRow>> {
    let mut calls: Vec<CallRow> = if let Some(state) = snapshot {
        state.calls.values().map(call).collect::<Result<_>>()?
    } else {
        let mut stmt =
            conn.prepare("SELECT detail FROM run_calls WHERE run_id=?1 ORDER BY position")?;
        let rows = stmt
            .query_map([id], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|text| {
                let state: CallState =
                    serde_json::from_str(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                call(&state)
            })
            .collect::<Result<_>>()?
    };
    if calls.iter().any(|c| c.idempotency_key.is_empty()) {
        let identity = sql::identity(conn, id)?.ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
        for call in &mut calls {
            if call.idempotency_key.is_empty() {
                // Preparation may not have authorized an Intent yet. Its public
                // key is still determined by the durable run identity/position.
                call.idempotency_key =
                    crate::ids::idempotency_key(&identity.flow_id, id, call.position);
            }
        }
    }
    Ok(calls)
}

pub(crate) fn json(value: &serde_json::Value) -> Result<JsonText> {
    crate::model::json(value.to_string(), "run input")
}

impl crate::Runtime {
    pub(crate) fn live_run_timers(&self) -> Result<Vec<(String, String, RunTimer)>> {
        let ids = self.store().read(|c| {
            Ok(c.prepare("SELECT run_id,flow_id FROM live_runs WHERE history_lost=0 ORDER BY admit_seq,run_id")?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        Ok(ids
            .into_iter()
            .filter_map(|(id, flow)| {
                let timer = self.run_timer(&id)?;
                Some((id, flow, timer))
            })
            .collect())
    }

    pub(crate) fn run_timer(&self, id: &str) -> Option<RunTimer> {
        let owner = self
            .shared
            .staged_owners
            .lock()
            .unwrap()
            .get(id)
            .map(|(generation, _)| *generation);
        let actor = self.shared.staged_hosts.as_ref()?.registry().get(id)?;
        let (failed, closing) = (actor.deadline_close_failed(), actor.close_in_progress());
        let mut timer = actor.read_state(|state| RunTimer::of(state, owner, failed, closing));
        let slept = self.config.clock.slept_ms();
        timer.deadline_at = timer.deadline_at.map(|at| actor.deadline(at, slept));
        Some(timer)
    }
    pub fn classify_cost_spent(&self, id: &str) -> Result<f64> {
        {}
        let identity = self
            .store()
            .read(|c| sql::identity(c, id))?
            .ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
        self.shared
            .staged_hosts
            .as_ref()
            .unwrap()
            .registry()
            .accounting_read(&identity.flow_id, self.store(), |conn, runs| {
                let committed = crate::classify_cost::spent(conn, "flow", id)?;
                let live = runs
                    .get(id)
                    .into_iter()
                    .flatten()
                    .filter(|r| r.window.0.starts_with("cost:"))
                    .fold(0u64, |n, r| n.saturating_add(r.amount));
                Ok(committed + live as f64 / 1_000_000.0)
            })
    }

    pub fn deferred_calls(&self) -> Result<Vec<(String, String, u64, i64)>> {
        {}
        let mut calls = Vec::new();
        let hosts = self.shared.staged_hosts.as_ref().unwrap();
        for run in hosts.registry().snapshot() {
            run.read_state(|state| {
                if state.commit_seq.is_some() {
                    return;
                }
                for call in state.calls.values().filter(|c| c.arrival.is_none()) {
                    if let Some(d) = &call.deferred {
                        calls.push((
                            run.id().to_owned(),
                            run.flow().to_owned(),
                            call.identity.position,
                            d.retry_not_before,
                        ));
                    }
                }
            });
        }
        calls.sort_by(|a, b| (a.3, &a.0, a.2).cmp(&(b.3, &b.0, b.2)));
        Ok(calls)
    }
    /// All runs for a flow, in ascending (admission sequence, run id) order.
    /// Readers showing a history page should use `recent_runs_for_flow` instead.
    pub fn runs_for_flow(&self, flow: &str) -> Result<Vec<Run>> {
        self.log_flow_runs(flow)
    }

    /// The newest `limit` runs of a flow, in ascending (admission sequence, run
    /// id) order, just like `runs_for_flow`, with only what a page of them
    /// shows.
    pub fn recent_runs_for_flow(&self, flow: &str, limit: u32) -> Result<Vec<RunSummary>> {
        let mut live = self.read_live(|of| of == flow, LiveFields::of);
        self.store().read(|c| {
            let mut stmt = c.prepare_cached(
                "SELECT run_id,admit_seq,trigger,admitted_at,NULL AS ended_at,NULL AS state,
                        NULL AS error_kind,NULL AS error_detail,history_lost
                 FROM live_runs WHERE flow_id=?1
                 UNION ALL
                 SELECT run_id,admit_seq,trigger,admitted_at,ended_at,state,error_kind,error_detail,0
                 FROM run_history WHERE flow_id=?1
                 ORDER BY admit_seq DESC,run_id DESC LIMIT ?2",
            )?;
            let mut rows = stmt.query(rusqlite::params![flow, limit])?;
            let mut runs = Vec::new();
            while let Some(r) = rows.next()? {
                let run_id: String = r.get(0)?;
                let admitted_at = r.get(3)?;
                let finished: Option<String> = r.get(5)?;
                let (state, error_kind, error_detail) = match finished {
                    Some(state) => (RunState::parse(&state)?, r.get(6)?, r.get(7)?),
                    None => {
                        let history_lost = r.get(8)?;
                        let fields = live
                            .remove(&run_id)
                            .unwrap_or_else(|| LiveFields::of(&State::new(admitted_at), false));
                        let state = if history_lost {
                            RunState::NeedsReconcile
                        } else {
                            fields.lifecycle
                        };
                        (state, fields.error_kind(history_lost), fields.error_detail())
                    }
                };
                runs.push(RunSummary {
                    run_id,
                    trigger: crate::model::json(r.get(2)?, "trigger")?,
                    admitted_at,
                    ended_at: r.get(4)?,
                    state,
                    error_kind,
                    error_detail,
                });
            }
            runs.reverse();
            Ok(runs)
        })
    }

    /// Runs not yet finished, in the order of their states' names and then of
    /// their admission.
    pub fn unfinished_runs(&self) -> Result<Vec<UnfinishedRun>> {
        let reports = self.live_reports(None);
        let mut runs: Vec<_> = self
            .store()
            .read(|c| reported_runs(c, reports, None))?
            .into_iter()
            .map(|run| UnfinishedRun {
                deadline_at: run
                    .report
                    .deadline_at
                    .map(|at| self.run_deadline(&run.run_id, at)),
                run_id: run.run_id,
                flow_id: run.flow_id,
                state: run.report.state,
                admitted_at: run.admitted_at,
            })
            .collect();
        runs.sort_by_key(|run| run.state.as_str());
        Ok(runs)
    }

    /// Reads a little of each live run of the `wanted` flows, in place under
    /// its actor. Call this before opening SQLite, as with every read of the
    /// actors.
    fn read_live<T>(
        &self,
        wanted: impl Fn(&str) -> bool,
        read: impl Fn(&State, bool) -> T,
    ) -> BTreeMap<String, T> {
        let Some(hosts) = self.shared.staged_hosts.as_ref() else {
            return BTreeMap::new();
        };
        let owners: std::collections::HashMap<String, u64> = self
            .shared
            .staged_owners
            .lock()
            .unwrap()
            .iter()
            .map(|(id, (generation, _))| (id.clone(), *generation))
            .collect();
        hosts
            .registry()
            .snapshot()
            .iter()
            .filter(|run| wanted(run.flow()))
            .map(|run| {
                let owner = owners.get(run.id()).copied();
                let read = run.read_state(|state| read(state, owner == Some(state.generation)));
                (run.id().to_owned(), read)
            })
            .collect()
    }

    /// The reports of the live runs of `flows`, or of all.
    pub(crate) fn live_reports(&self, flows: Option<&[String]>) -> BTreeMap<String, LiveReport> {
        self.read_live(
            |flow| flows.is_none_or(|flows| flows.iter().any(|wanted| wanted == flow)),
            LiveReport::of,
        )
    }

    /// Snapshot candidate run IDs before acquiring a store read. This does not
    /// materialize run summaries or clone the actors' call records.
    pub fn reconcile_candidates(&self) -> BTreeSet<String> {
        self.shared
            .staged_hosts
            .as_ref()
            .map(|hosts| {
                hosts
                    .registry()
                    .snapshot()
                    .iter()
                    .filter_map(|run| run.reconcile_candidate())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn log_flow_runs(&self, flow: &str) -> Result<Vec<Run>> {
        let states = self.log_states();
        let owners = self.shared.staged_owners.lock().unwrap().clone();
        self.store().read(|c| {
            let mut stmt = c.prepare("SELECT run_id,admit_seq FROM live_runs WHERE flow_id=?1 UNION ALL SELECT run_id,admit_seq FROM run_history WHERE flow_id=?1 ORDER BY admit_seq,run_id")?;
            let ids = stmt.query_map([flow], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            ids.iter().map(|id| load(c, id, states.get(id), owners.get(id).is_some_and(|(g,_)|states.get(id).is_some_and(|s|s.generation==*g)), owners.get(id).map_or("", |(_,owner)|owner))).collect()
        })
    }

    pub(crate) fn log_states(&self) -> std::collections::BTreeMap<String, State> {
        self.shared
            .staged_hosts
            .as_ref()
            .map(|h| {
                h.registry()
                    .snapshot()
                    .into_iter()
                    .map(|r| {
                        #[cfg(test)]
                        LOAD_CALLS.with(|calls| calls.set(calls.get() + 1));
                        let (id, _, _, state) = r.reader_snapshot();
                        (id, state)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn replay_size(&self, id: &str) -> Result<u64> {
        Ok(self.staged_snapshot(id).map_or(0, |s| s.calls.len() as u64))
    }

    pub(crate) fn log_health(&self) -> Result<crate::ops::Health> {
        let reports = self.live_reports(None);
        self.store().read(|c| {
            // Read both halves under one store lock: a finishing run must not
            // appear in both the live projection and the history counts.
            let runs = reported_runs(c, reports, None)?;
            let mut health = crate::ops::Health::default();
            let mut counts = c.prepare("SELECT state, count(*) FROM run_history GROUP BY state")?;
            for row in counts.query_map([], |r| Ok((r.get::<_, String>(0)?, crate::store::read_unsigned::<u64>(r, 1)?)))? {
                let (state, count) = row?;
                health.runs.insert(state, count);
            }
            for run in &runs {
                let state = run.report.state.as_str();
                *health.runs.entry(state.into()).or_default() += 1;
                health.unfinished.entry(state.into()).or_default().push(run.run_id.clone());
                let calls = |positions: &[u64]| -> Vec<(String, u64)> {
                    positions.iter().map(|position| (run.run_id.clone(), *position)).collect()
                };
                health.unknown_calls.extend(calls(&run.report.unknown));
                health.open_obligations.extend(calls(&run.report.open));
            }
            let mut stmt = c.prepare("SELECT run_id,position,state FROM obligations WHERE state<>'settled' ORDER BY run_id,position")?;
            for row in stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,crate::store::read_unsigned::<u64>(r, 1)?,r.get::<_,String>(2)?)))? {
                let (id, position, state) = row?;
                health.open_obligations.push((id.clone(),position));
                if state == "unknown" { health.unknown_calls.push((id,position)); }
            }
            health.open_obligations.sort(); health.open_obligations.dedup();
            health.unknown_calls.sort(); health.unknown_calls.dedup();
            health.quarantined = c.query_row("SELECT COUNT(*) FROM quarantine", [], |r| crate::store::read_unsigned(r, 0))?;
            health.draining = c.query_row("SELECT value FROM meta WHERE key='draining'", [], |r| r.get::<_,String>(0)).optional()?.as_deref() == Some("1");
            Ok(health)
        })
    }
}
