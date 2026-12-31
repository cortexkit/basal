//! Health: what an operator needs to see at a glance.

use std::collections::BTreeMap;

use rusqlite::Connection;

use crate::error::Result;

/// A snapshot of the runtime's state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Health {
    /// Run count per state.
    pub runs: BTreeMap<String, u64>,
    /// Non-terminal runs by state (`pending`, `running`, `suspended`,
    /// `needs_reconcile`).
    pub unfinished: BTreeMap<String, Vec<String>>,
    /// Calls whose outcome is unknown, as (run, position).
    pub unknown_calls: Vec<(String, u64)>,
    /// Calls with no outcome anywhere, across every run, as (run, position).
    pub open_obligations: Vec<(String, u64)>,
    pub quarantined: u64,
    pub draining: bool,
}

/// How long the oldest run in each waiting state has existed, in
/// milliseconds on the runtime's clock, measured from its admission (the
/// store keeps no time of entry into each state, and admission is the time
/// that matters to whoever is waiting for the run's effect).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunAges {
    pub oldest_pending_ms: Option<i64>,
    pub oldest_suspended_ms: Option<i64>,
    pub oldest_needs_reconcile_ms: Option<i64>,
}

/// A flow's most recent finished run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastRun {
    pub run_id: String,
    pub state: String,
    pub error_kind: Option<String>,
    /// When it ended, in milliseconds since the Unix epoch (its admission
    /// time if the store holds no end time, which a finished run always has).
    pub ended_at: i64,
}

/// One flow's health, as core reads it to decide whether a claim holds:
/// whether it is enabled, how its last run ended, how old its oldest due and
/// unstarted work is, how many runs in a row failed, and which runs wait for
/// an operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowHealth {
    pub skipped_before_install: u64,
    pub filtered_out: u64,
    pub stale_dropped: u64,
    pub event_backlog: u64,
    pub event_overflow: u64,
    pub grant_losses: Vec<crate::grant_loss::GrantLoss>,
    pub agent_retirement: Option<serde_json::Value>,
    pub waiting_reason: Option<String>,
    pub flow_id: String,
    pub state_epoch: u32,
    pub last_state_reset_at: Option<i64>,
    pub enabled: bool,
    pub owner: Option<String>,
    pub approved_version: Option<u32>,
    pub approval: Option<serde_json::Value>,
    pub install_checks: Vec<serde_json::Value>,
    /// Who disabled the flow, as recorded with the disable:
    /// `operator:<who>`, `agent:<id>` or `runtime` (auto-disable).
    pub disabled_by: Option<String>,
    /// Why, as recorded with the disable.
    pub disabled_reason: Option<String>,
    /// Whether this computer's stop record confirms a replacement pause.
    pub replacement_pause: crate::flow_actions::ReplacementPause,
    /// Disabled by the runtime itself for sustained saturation.
    pub auto_disabled: bool,
    pub last_run: Option<LastRun>,
    /// The age of the oldest work that is due and has not started: a
    /// schedule's passed due time not yet planned, a planned fire not yet
    /// admitted, or an admitted run not yet started. `None` when there is
    /// none, which is healthy: a quiet flow had nothing to do.
    pub oldest_overdue_ms: Option<i64>,
    /// Finished runs that failed (or hit an engine mismatch) since the last
    /// one that succeeded. Cancelled runs neither count nor reset it.
    pub consecutive_failures: u64,
    /// Earliest end time in the counted failure streak, falling back to
    /// admission time when a terminal run has no recorded end time.
    pub failure_first_seen_ms: Option<i64>,
    pub needs_reconcile: Vec<String>,
}

/// Resolve the actor candidates in a store snapshot without reading history.
pub fn reconcile_flows(
    conn: &Connection,
    candidates: &std::collections::BTreeSet<String>,
) -> Result<std::collections::BTreeSet<String>> {
    // Lost history is recorded only in the store. Checking the live rows also
    // drops any candidate that closed while the read was being opened.
    let mut statement = conn.prepare_cached("SELECT run_id,flow_id,history_lost FROM live_runs")?;
    let mut rows = statement.query([])?;
    let mut flows = std::collections::BTreeSet::new();
    while let Some(row) = rows.next()? {
        if row.get::<_, bool>(2)? || candidates.contains(&row.get::<_, String>(0)?) {
            flows.insert(row.get(1)?);
        }
    }
    Ok(flows)
}

pub(crate) fn counted_failure_staged(
    conn: &Connection,
    id: &str,
    state: &str,
    kind: Option<&str>,
) -> Result<bool> {
    counted_failure(state, kind, || {
        Ok(conn.query_row(
            "SELECT deadline_exempt FROM run_history WHERE run_id=?1",
            [id],
            |r| r.get(0),
        )?)
    })
}

/// Whether a finished run counts as a failure of its flow. `deadline_exempt`
/// is asked only for a run that passed its deadline.
fn counted_failure(
    state: &str,
    kind: Option<&str>,
    deadline_exempt: impl FnOnce() -> Result<bool>,
) -> Result<bool> {
    if state == "engine_mismatch" {
        return Ok(true);
    }
    if state != "failed"
        || matches!(
            kind,
            Some("readiness_rejection" | "agent_retired" | "version_revoked")
        )
    {
        return Ok(false);
    }
    Ok(kind != Some("deadline") || !deadline_exempt()?)
}

/// What a flow's newest finished runs say, back to the last that succeeded.
#[derive(Default)]
struct RecentEnds {
    last_run: Option<LastRun>,
    consecutive_failures: u64,
    failure_first_seen_ms: Option<i64>,
}

fn recent_ends(conn: &Connection, flow_id: &str) -> Result<RecentEnds> {
    let mut stmt = conn.prepare_cached(
        "SELECT run_id,state,error_kind,ended_at,deadline_exempt FROM run_history
         WHERE flow_id=?1 ORDER BY admit_seq DESC,run_id DESC",
    )?;
    let mut rows = stmt.query([flow_id])?;
    let mut ends = RecentEnds::default();
    while let Some(row) = rows.next()? {
        let run = LastRun {
            run_id: row.get(0)?,
            state: row.get(1)?,
            error_kind: row.get(2)?,
            ended_at: row.get(3)?,
        };
        let failed = counted_failure(&run.state, run.error_kind.as_deref(), || Ok(row.get(4)?))?;
        let succeeded = run.state == "succeeded";
        if failed {
            ends.consecutive_failures += 1;
            ends.failure_first_seen_ms = Some(
                ends.failure_first_seen_ms
                    .map_or(run.ended_at, |at| at.min(run.ended_at)),
            );
        }
        ends.last_run.get_or_insert(run);
        if succeeded {
            break;
        }
    }
    Ok(ends)
}

/// The failures of a flow that can run, or that the runtime stopped for them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowFailures {
    pub flow_id: String,
    /// Disabled by the runtime itself for sustained saturation. Every other
    /// flow here is enabled.
    pub auto_disabled: bool,
    pub disabled_at: Option<i64>,
    /// As in [`FlowHealth`].
    pub consecutive_failures: u64,
    /// As in [`FlowHealth`].
    pub failure_first_seen_ms: Option<i64>,
}

pub(crate) fn flow_failures(conn: &Connection) -> Result<Vec<FlowFailures>> {
    let mut stmt = conn.prepare_cached(
        "SELECT flow_id,state<>'enabled',disabled_at FROM flows
         WHERE state='enabled' OR disabled_by=?1 ORDER BY flow_id",
    )?;
    let mut rows = stmt.query([crate::install::RUNTIME_ACTOR])?;
    let mut flows = Vec::new();
    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let ends = recent_ends(conn, &flow_id)?;
        flows.push(FlowFailures {
            flow_id,
            auto_disabled: row.get(1)?,
            disabled_at: row.get(2)?,
            consecutive_failures: ends.consecutive_failures,
            failure_first_seen_ms: ends.failure_first_seen_ms,
        });
    }
    Ok(flows)
}

/// What a flow's unfinished runs wait for.
#[derive(Default)]
struct FlowWork {
    needs_reconcile: Vec<String>,
    oldest_pending: Option<i64>,
    waiting_reason: Option<String>,
}

/// The health of the flows in the JSON array `flows`, or of all, by flow id. A
/// flow that is not stored is left out. `runs` are the unfinished runs of the
/// same flows, in admission order.
pub(crate) fn flow_health(
    conn: &Connection,
    now_ms: i64,
    flows: Option<&str>,
    runs: Vec<crate::run_readers::ReportedRun>,
) -> Result<Vec<FlowHealth>> {
    let mut work = BTreeMap::<String, FlowWork>::new();
    for run in runs {
        let work = work.entry(run.flow_id).or_default();
        match run.report.state {
            crate::RunState::NeedsReconcile => work.needs_reconcile.push(run.run_id),
            crate::RunState::Pending => {
                let oldest = work.oldest_pending.unwrap_or(run.admitted_at);
                work.oldest_pending = Some(oldest.min(run.admitted_at));
            }
            _ => {}
        }
        if work.waiting_reason.is_none() {
            work.waiting_reason = run.report.waiting;
        }
    }
    let selected = match flows {
        Some(_) => "WHERE flows.flow_id IN (SELECT value FROM json_each(?1))",
        None => "WHERE ?1 IS NULL",
    };
    // Every join finds at most one row, so none of them repeats a flow.
    let mut stmt = conn.prepare(&format!(
        "SELECT flows.flow_id,flows.owner,flows.state='enabled',{},flows.disabled_by,
                flows.disabled_reason,flows.scope_health,flows.state_epoch,flows.last_state_reset_at,
                flows.agent_retirement,s.next_due_ms,
                (SELECT MIN(p.due_ms) FROM schedule_fires p WHERE p.flow_id=flows.flow_id),
                COALESCE(h.filtered_out,0),COALESCE(h.stale_dropped,0),
                COALESCE(h.skipped_before_install,0),COALESCE(h.overflow,0),
                (SELECT COUNT(*) FROM event_receipts e WHERE e.flow_id=flows.flow_id AND e.state='backlog'),
                i.approval_kind,i.approval_rule
         FROM flows
         LEFT JOIN schedules s ON s.flow_id=flows.flow_id AND s.state='active'
         LEFT JOIN event_flow_health h ON h.flow_id=flows.flow_id
         LEFT JOIN installs i ON i.flow_id=flows.flow_id AND i.version=flows.approved_version
         {selected} ORDER BY flows.flow_id",
        crate::install::STANDING_VERSION
    ))?;
    let unsigned = crate::store::read_unsigned::<u64>;
    let mut rows = stmt.query([flows])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let work = work.remove(&flow_id).unwrap_or_default();
        let ends = recent_ends(conn, &flow_id)?;
        let approved_version: Option<u32> = row.get(3)?;
        let disabled_by: Option<String> = row.get(4)?;
        let disabled_reason: Option<String> = row.get(5)?;
        let replacement_pause = match disabled_by.as_deref() {
            Some(by) => crate::flow_actions::replacement_pause(
                conn,
                &flow_id,
                by,
                disabled_reason.as_deref(),
            )?,
            None => crate::flow_actions::ReplacementPause::Unrelated,
        };
        let scope_health: Option<String> = row.get(6)?;
        let retirement: Option<String> = row.get(9)?;
        let approval = match approved_version {
            Some(_) => Some(crate::install_policy::approval_view(
                row.get(17)?,
                row.get(18)?,
            )),
            None => None,
        };
        entries.push(FlowHealth {
            state_epoch: row.get(7)?,
            last_state_reset_at: row.get(8)?,
            filtered_out: unsigned(row, 12)?,
            stale_dropped: unsigned(row, 13)?,
            skipped_before_install: unsigned(row, 14)?,
            event_overflow: unsigned(row, 15)?,
            event_backlog: unsigned(row, 16)?,
            grant_losses: Vec::new(),
            agent_retirement: retirement
                .map(|body| {
                    serde_json::from_str(&body)
                        .map_err(|e| crate::CoreError::Corrupt(e.to_string()))
                })
                .transpose()?,
            waiting_reason: work.waiting_reason.or(scope_health),
            approval,
            install_checks: Vec::new(),
            auto_disabled: disabled_by.as_deref() == Some(crate::install::RUNTIME_ACTOR),
            disabled_reason,
            replacement_pause,
            enabled: row.get(2)?,
            owner: row.get(1)?,
            approved_version,
            disabled_by,
            last_run: ends.last_run,
            oldest_overdue_ms: [row.get(10)?, row.get(11)?, work.oldest_pending]
                .into_iter()
                .flatten()
                .filter(|since| *since <= now_ms)
                .map(|since| now_ms - since)
                .max(),
            consecutive_failures: ends.consecutive_failures,
            failure_first_seen_ms: ends.failure_first_seen_ms,
            needs_reconcile: work.needs_reconcile,
            flow_id,
        });
    }
    // One read for all listed flows, not one for each.
    let listed: Vec<&str> = entries.iter().map(|flow| flow.flow_id.as_str()).collect();
    let listed = serde_json::json!(listed).to_string();
    let mut losses = crate::grant_loss::open_losses_of(conn, &listed)?;
    let mut checks = crate::install_policy::check_errors_of(conn, &listed)?;
    for flow in &mut entries {
        flow.grant_losses = losses.remove(&flow.flow_id).unwrap_or_default();
        flow.install_checks = checks.remove(&flow.flow_id).unwrap_or_default();
    }
    Ok(entries)
}

pub(crate) fn typed_scope_rejection(value: &str, readiness_only: bool) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(value) else {
        return false;
    };
    if !value["module"].is_string() {
        return false;
    }
    match value["code"].as_str() {
        Some(
            "no_flow_scope"
            | "target_flow_unsupported"
            | "project_folders_unavailable"
            | "flow_delegation_unsupported"
            | "for_target_requires_delegate",
        ) => true,
        Some(
            "scope_not_carrier"
            | "scope_ended"
            | "scope_not_live"
            | "scope_epoch_required"
            | "scope_not_synced"
            | "scope_changed"
            | "scope_unsupported"
            | "resource_busy"
            | "sink_audience_unavailable"
            | "consent_unavailable",
        ) => !readiness_only,
        _ => false,
    }
}
