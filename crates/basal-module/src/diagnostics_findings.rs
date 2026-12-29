//! Read-only diagnoses. Evidence is allowlisted here rather than forwarding
//! health strings or stored payloads, which can contain provider secrets.

use basal_core::Store;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::events;
use crate::ops::{OpError, OpResult};

const DEFAULT_WINDOW_MS: i64 = 21_600_000;
const MAX_WINDOW_MS: i64 = 604_800_000;
const BODY_CAP: usize = 65_536;
const SAMPLE_CAP: usize = 5;

// Three consecutive failures distinguish a broken flow from an isolated retry.
const FAILURE_THRESHOLD: i64 = 3;
// Allow a minute for the engine's deadline sweep or deferred-call retry pass.
const OVERDUE_GRACE_MS: i64 = 60_000;
// Human decisions and delivery retries may normally take minutes, not hours.
const STUCK_MS: i64 = 3_600_000;
/// How long a moved flow may wait for approval here before it is reported.
const MOVED_PENDING_MS: i64 = 24 * 3_600_000;
/// How long an agent may stay frozen for a move before it is reported.
const MOVE_FROZEN_MS: i64 = 6 * 3_600_000;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    window_ms: Option<i64>,
}

fn window(params: Value) -> Result<i64, OpError> {
    let params: Params = if params.is_null() {
        Params::default()
    } else {
        serde_json::from_value(params).map_err(|_| {
            OpError::new("invalid_params", "expected only integer window_ms or null")
        })?
    };
    let window = params.window_ms.unwrap_or(DEFAULT_WINDOW_MS);
    if !(1..=MAX_WINDOW_MS).contains(&window) {
        return Err(OpError::new(
            "invalid_params",
            "window_ms must be in 1..=604800000",
        ));
    }
    Ok(window)
}

#[derive(Debug, Serialize)]
struct Finding {
    check: &'static str,
    key: String,
    severity: &'static str,
    count: u64,
    first_seen_ms: i64,
    last_seen_ms: i64,
    summary: &'static str,
    samples: Vec<Value>,
    hint: &'static str,
}

impl crate::module::Module {
    pub(crate) fn diagnostics_findings(&self, params: Value) -> OpResult {
        let window = window(params)?;
        let now = self.rt.config().clock.now_ms();
        let events = self
            .event_reader
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(events::Reader::health);
        let pool = self.pool.stats();
        let codemode_pool = self.codemode_pool.stats();
        let log = {
            let read = || -> basal_core::Result<LogFindings> {
                Ok(LogFindings {
                    catalog: self
                        .catalog_findings
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .entries()
                        .cloned()
                        .collect(),
                    ..LogFindings::read(&self.rt)?
                })
            };
            read()
                .map_err(|_| OpError::new("storage_unavailable", "cannot read basal diagnostics"))?
        };
        reply_with(
            self.rt.store(),
            now,
            window,
            events.as_ref(),
            &[("flows", &pool), ("codemode", &codemode_pool)],
            &log,
        )
    }
}

/// How long a reader disconnect without an error is tolerated before it is a
/// finding; see `reply`.
const READER_DOWN_GRACE_MS: i64 = 30_000;

#[cfg(test)]
fn reply(
    store: &Store,
    now: i64,
    window: i64,
    events: Option<&events::Health>,
    pools: &[(&str, &crate::pool::PoolStats)],
) -> OpResult {
    reply_with(store, now, window, events, pools, &LogFindings::default())
}

#[derive(Default)]
struct LogFindings {
    flows: Vec<basal_core::ops::FlowFailures>,
    runs: Vec<basal_core::UnfinishedRun>,
    deferred: Vec<(String, String, u64, i64)>,
    catalog: Vec<crate::catalog_consumer::Finding>,
}

impl LogFindings {
    /// What the runtime knows; the caller adds the catalog's findings.
    fn read(rt: &basal_core::Runtime) -> basal_core::Result<Self> {
        Ok(Self {
            flows: rt.flow_failures()?,
            runs: rt.unfinished_runs()?,
            deferred: rt.deferred_calls()?,
            catalog: Vec::new(),
        })
    }
}

fn reply_with(
    store: &Store,
    now: i64,
    window: i64,
    events: Option<&events::Health>,
    pools: &[(&str, &crate::pool::PoolStats)],
    log: &LogFindings,
) -> OpResult {
    let mut findings = store_findings_with(store, now, window, log)
        .map_err(|_| OpError::new("storage_unavailable", "cannot read basal diagnostics"))?;
    for entry in log
        .catalog
        .iter()
        .filter(|entry| entry.at_ms >= now.saturating_sub(window))
    {
        use crate::catalog_consumer::FindingKind;
        let (key, severity, summary, samples) = match &entry.kind {
            FindingKind::BadGeneration { field, package } => (
                "bad_generation",
                "error",
                "A catalog install generation failed content validation.",
                vec![match package {
                    Some(package) => {
                        json!({"generation":entry.generation,"field":field,"package":package})
                    }
                    None => json!({"generation":entry.generation,"field":field}),
                }],
            ),
            FindingKind::ObservationChanged => (
                "observation_changed",
                "warn",
                "A catalog version observed a different operation kind or tool policy than a stored version.",
                vec![json!({"generation":entry.generation})],
            ),
            FindingKind::ActivationBlocked { generation_id } => (
                "activation_blocked",
                "error",
                "Entorhinal blocked activation of a committed catalog install generation.",
                vec![
                    json!({"generation":entry.generation,"generation_id":generation_id,"reason":"activation_blocked"}),
                ],
            ),
            FindingKind::PackageKindChanged(changes) => (
                "package_kind_changed",
                "warn",
                "A catalog package changed between a parameterized template and a flow without parameters.",
                changes
                    .iter()
                    .map(|change| {
                        json!({"generation":entry.generation,"package":change.package,
                    "from_version":change.from_version,"to_version":change.to_version})
                    })
                    .collect(),
            ),
        };
        findings.push(Finding {
            check: "catalog_consumer", key: key.into(), severity, count: samples.len() as u64,
            first_seen_ms: entry.at_ms, last_seen_ms: entry.at_ms, summary, samples,
            hint: "Inspect the install target and the module catalog before activating another generation.",
        });
    }
    // The reader reconnects on purpose shortly before each bus credential
    // expires (about every 14 minutes) and is back within a second. A
    // disconnect counts only once it outlasts this grace, or carries an error.
    let down = |h: &&events::Health| {
        h.error.is_some()
            || (!h.connected
                && h.disconnected_since_ms
                    .is_none_or(|since| now.saturating_sub(since) >= READER_DOWN_GRACE_MS))
    };
    if let Some(health) = events.filter(down) {
        findings.push(Finding {
            check: "event_reader", key: "bus".into(), severity: "error", count: 1,
            first_seen_ms: health.disconnected_since_ms.unwrap_or(now), last_seen_ms: now,
            summary: "The bus event reader is not connected or is restarting.",
            samples: vec![json!({"code": if health.error.is_some() { "reader_failed" } else { "reader_connecting" },
                "retry_in_ms": health.retry_in_ms, "connected": health.connected})],
            hint: "Inspect basal event-reader health and bus connectivity; provider error text is deliberately omitted.",
        });
    }
    for (name, pool) in pools {
        if pool.spawn_error.is_some() || pool.spawn_retry_in_ms > 0 {
            findings.push(Finding {
                check: "worker_pool",
                key: (*name).into(),
                severity: "warn",
                count: 1,
                first_seen_ms: now,
                last_seen_ms: now,
                summary: "Worker spawning has failed or is in backoff.",
                samples: vec![
                    json!({"code":"spawn_backoff", "retry_in_ms":pool.spawn_retry_in_ms}),
                ],
                hint: "Inspect basal worker-pool health and worker launch configuration.",
            });
        }
    }
    bounded(now, window, findings)
}

fn finding(
    check: &'static str,
    key: &str,
    severity: &'static str,
    summary: &'static str,
    hint: &'static str,
) -> Finding {
    Finding {
        check,
        key: key.into(),
        severity,
        count: 0,
        first_seen_ms: i64::MAX,
        last_seen_ms: i64::MIN,
        summary,
        samples: Vec::new(),
        hint,
    }
}

fn aggregate<P: rusqlite::Params>(
    conn: &rusqlite::Connection,
    sql: &str,
    params: P,
    mut finding: Finding,
    mut evidence: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<(i64, Value)>,
    standing_at: Option<i64>,
) -> basal_core::Result<Option<Finding>> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params)?;
    while let Some(row) = rows.next()? {
        let at = if finding.samples.len() < SAMPLE_CAP {
            let (at, sample) = evidence(row)?;
            finding.samples.push(sample);
            at
        } else {
            row.get(0)?
        };
        finding.count += 1;
        finding.first_seen_ms = finding.first_seen_ms.min(at);
        finding.last_seen_ms = finding.last_seen_ms.max(at);
    }
    if finding.count == 0 {
        return Ok(None);
    }
    if let Some(now) = standing_at {
        finding.last_seen_ms = now;
    }
    Ok(Some(finding))
}

fn sampled<T>(
    items: impl IntoIterator<Item = (i64, T)>,
    mut f: Finding,
    now: i64,
    mut sample: impl FnMut(i64, T) -> Value,
) -> Option<Finding> {
    let mut earliest = Vec::with_capacity(SAMPLE_CAP + 1);
    for (at, item) in items {
        f.count += 1;
        f.first_seen_ms = f.first_seen_ms.min(at);
        // Insert after equal timestamps to preserve the iterator's stable order.
        let index = earliest.partition_point(|(time, _)| *time <= at);
        if index < SAMPLE_CAP {
            earliest.insert(index, (at, item));
            earliest.truncate(SAMPLE_CAP);
        }
    }
    if f.count == 0 {
        return None;
    }
    f.last_seen_ms = now;
    f.samples = earliest
        .into_iter()
        .map(|(at, item)| sample(at, item))
        .collect();
    Some(f)
}

fn store_findings_with(
    store: &Store,
    now: i64,
    window: i64,
    log: &LogFindings,
) -> basal_core::Result<Vec<Finding>> {
    store.read(|conn| {
        let mut findings = Vec::new();
        findings.extend(aggregate(conn,
            "SELECT f.created_at,f.flow_id FROM template_instances t JOIN flows f USING(flow_id)
             WHERE f.removed=0 AND t.current_version IS NULL ORDER BY f.created_at,f.flow_id",
            [], finding("template_instance_version_missing", "instances", "error",
                "Template instances with no recorded version were omitted from the live snapshot.",
                "Inspect the instance's stored versions before renewing it."),
            |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"flow_id":r.get::<_,String>(1)?}))) }, Some(now))?);
        findings.extend(aggregate(conn,
            "SELECT answer_error_at,provider,flow_id,version,answer_error FROM install_cards WHERE answer_error_at>=?1
             UNION ALL SELECT answer_error_at,provider,package,version,answer_error FROM package_cards WHERE answer_error_at>=?1
             UNION ALL SELECT answer_error_at,consent_path,NULL,NULL,answer_error FROM decision_answer_cursors WHERE answer_error_at>=?1
             ORDER BY 1,2,3,4",
            [now.saturating_sub(window)],
            finding("consent_answer", "cards", "warn", "Basal could not apply one or more consent answers.",
                "An unapproved install remains pending; inspect its card before installing again."),
             |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"provider":r.get::<_,Option<String>>(1)?,
                 "subject":r.get::<_,Option<String>>(2)?,"version":r.get::<_,Option<u32>>(3)?,"code":r.get::<_,String>(4)?}))) }, None)?);
        findings.extend(aggregate(conn,
            "SELECT a.answer_error_at,c.flow_id,a.version,c.update_code
             FROM catalog_copies c JOIN catalog_copy_cards a ON a.flow_id=c.flow_id AND a.version=c.update_version
             WHERE a.origin='update' AND a.state='refused' AND a.answer_error=c.update_code AND a.answer_error_at>=?1
               AND a.attempt=(SELECT MAX(n.attempt) FROM catalog_copy_cards n WHERE n.flow_id=a.flow_id AND n.version=a.version)
             ORDER BY a.answer_error_at,c.flow_id",
            [now.saturating_sub(window)],
            finding("catalog_consumer", "update_preparation_failed", "warn",
                "A catalog update could not prepare its approval card; the copy keeps its previous version.",
                "Inspect the update refusal before activating another catalog version."),
            |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"flow_id":r.get::<_,String>(1)?,
                "version":r.get::<_,u32>(2)?,"code":r.get::<_,String>(3)?}))) }, None)?);
        let staged: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='live_runs')", [], |r| r.get(0))?;
        if staged {
            findings.extend(aggregate(conn,
                "SELECT admitted_at,flow_id,run_id FROM live_runs WHERE history_lost=1 ORDER BY admitted_at,run_id",
                [], finding("history_lost", "runs", "error", "Live runs lost their log during a restore and hold their flow slots.",
                    "Use flow.reconcile with run_id and resolution cancel or retrigger; never resend unknown writes automatically."),
                |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"flow_id":r.get::<_,String>(1)?,"run_id":r.get::<_,String>(2)?}))) }, Some(now))?);
            // A finished run's call without an outcome either waits on an
            // open decision card or on nobody. Past an hour without a card,
            // nothing will settle it unless someone looks.
            findings.extend(aggregate(conn,
                "SELECT o.audit_at,h.flow_id,o.run_id,o.position FROM obligations o JOIN run_history h USING(run_id) WHERE o.state<>'settled' AND o.audit_at<=?1 AND NOT EXISTS(SELECT 1 FROM decision_cards d WHERE d.run_id=o.run_id AND d.position=o.position AND d.state='open') ORDER BY o.audit_at,o.run_id,o.position",
                [now.saturating_sub(STUCK_MS)], finding("reconcile_pending", "obligations", "warn", "Calls of finished runs have had no outcome for over an hour, and no decision card is open for them.",
                    "Inspect the runs' unsettled calls; use flow.reconcile with an observed result once an outcome is established."),
                |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"flow_id":r.get::<_,String>(1)?,"run_id":r.get::<_,String>(2)?,"position":r.get::<_,i64>(3)?}))) }, Some(now))?);
        }
        for flow in &log.flows {
            if flow.auto_disabled || flow.consecutive_failures >= FAILURE_THRESHOLD as u64 {
                findings.push(Finding {
                    check: "flows_failing", key: flow.flow_id.clone(),
                    severity: if flow.auto_disabled { "error" } else { "warn" },
                    count: flow.consecutive_failures.max(1),
                    first_seen_ms: flow.failure_first_seen_ms.or(flow.disabled_at).unwrap_or(now), last_seen_ms: now,
                    summary: if flow.auto_disabled { "A flow was auto-disabled by the runtime." }
                        else { "An enabled flow has repeated consecutive failures." },
                    samples: vec![json!({"flow_id":flow.flow_id, "consecutive_failures":flow.consecutive_failures,
                        "auto_disabled":flow.auto_disabled})],
                    hint: "Inspect flow.health and recent run outcomes before deciding whether to re-enable the flow.",
                });
            }
        }
        {
            let sample = |at, r: &basal_core::UnfinishedRun| json!({"at_ms":at,"flow_id":r.flow_id,"run_id":r.run_id});
            let deadline = log.runs.iter().filter(|r| !r.state.is_terminal()).filter_map(|r|r.deadline_at.filter(|at|*at<=now.saturating_sub(OVERDUE_GRACE_MS)).map(|at|(at,r)));
            let deferred = log.deferred.iter().filter(|(_,_,_,at)|*at<=now.saturating_sub(OVERDUE_GRACE_MS)).map(|r|(r.3,r));
            let reconcile = log.runs.iter().filter(|r|r.state==basal_core::RunState::NeedsReconcile && r.admitted_at<=now.saturating_sub(STUCK_MS)).map(|r|(r.admitted_at,r));
            findings.extend(sampled(deadline, finding("runs_overdue", "deadline", "warn", "Unfinished runs are past their recorded deadlines.", "Inspect run state and the deadline sweep; diagnostics never cancels runs."), now, sample));
            findings.extend(sampled(deferred, finding("runs_overdue", "deferred", "warn", "Deferred calls are past their scheduled retry times.", "Inspect flow.health and deferred-call wake processing."), now, |at,(id,flow,p,_)|json!({"at_ms":at,"flow_id":flow,"run_id":id,"position":p})));
            findings.extend(sampled(reconcile, finding("reconcile_pending", "runs", "warn", "Runs admitted over an hour ago now need operator reconciliation; state-entry time is unavailable.", "Inspect unknown calls and use flow.reconcile only after establishing their outcomes."), now, sample));
        }
        findings.extend(aggregate(conn,
            "SELECT created_at,flow_id,run_id,position,seq FROM decision_cards WHERE state='open' AND created_at<=?1 ORDER BY created_at,seq",
            [now.saturating_sub(STUCK_MS)],
            finding("reconcile_pending", "decisions", "warn", "Decision cards have been pending for over an hour.",
                "Inspect pending basal decision cards with the operator."),
            |r| { let at: i64 = r.get(0)?; Ok((at,json!({"at_ms":at,"flow_id":r.get::<_,String>(1)?,
                "run_id":r.get::<_,Option<String>>(2)?,"position":r.get::<_,Option<i64>>(3)?,"seq":r.get::<_,i64>(4)?}))) }, Some(now))?);
        findings.extend(aggregate(conn,
            "SELECT COALESCE(disabled_at,0),flow_id FROM flows WHERE state='disabled' AND disabled_reason='grant_lost' ORDER BY disabled_at,flow_id",
            [], finding("grant_lost", "disabled", "warn", "Flows are disabled because a grant was lost.",
                "Inspect grant status through flow.health; grant references and labels are omitted."),
            |r| { let at: i64 = r.get(0)?; Ok((at, json!({"flow_id":r.get::<_,String>(1)?,"at_ms":at}))) }, Some(now))?);
        {
            // A flow that moved in from another computer stays disabled until it
            // can run here. After a day that is worth a look, except where nothing
            // is left to do: the person declined it or let its card end, or its
            // agent isn't here at the moment.
            use basal_core::agent_move::waiting::{self, CARD_ENDED, DECLINED};
            let waiting = waiting::list(conn, None, now)?;
            let moved = waiting.iter()
                .filter(|flow| flow.since_ms <= now.saturating_sub(MOVED_PENDING_MS) && !flow.held
                    && !matches!(flow.reason.code.as_str(), DECLINED | CARD_ENDED))
                .map(|flow| (flow.since_ms, flow));
            findings.extend(sampled(moved, finding("moved_flows_pending", "approval", "warn",
                "Flows that moved in from another computer have waited over a day to run here.",
                "flow.list says why each of them waits."), now,
                |at, flow| json!({"at_ms":at,"flow_id":flow.flow_id,"agent_id":flow.agent,"reason":flow.reason.code})));
        }
        // A freeze stops the agent's flows until its move is released or
        // aborted; one held for hours means the move stalled.
        findings.extend(aggregate(conn,
            "SELECT at,agent_id,cut_id FROM agent_move_holds WHERE kind='frozen' AND at<=?1 ORDER BY at,agent_id",
            [now.saturating_sub(MOVE_FROZEN_MS)],
            finding("agent_move_frozen", "freeze", "warn", "An agent's flows have been frozen for a move for over six hours; they run nothing until the move is released or aborted.",
                "Check the move's state in Entorhinal; abort it there to give the agent's flows back."),
            |r| { let at: i64 = r.get(0)?; Ok((at, json!({"at_ms":at,"agent_id":r.get::<_,String>(1)?,"cut_id":r.get::<_,String>(2)?}))) }, Some(now))?);
        findings.extend(aggregate(conn,
            "SELECT first_live_seen_at_ms,agent_id FROM retired_agent_confirmations WHERE first_live_seen_at_ms IS NOT NULL ORDER BY first_live_seen_at_ms,agent_id",
            [],
            finding("retired_agent_seen_live", "identity", "error", "Entorhinal reported a confirmed retired agent live again; Basal still refuses that identity.",
                "Investigate the conflicting agent identity in Entorhinal."),
            |r| { let at: i64 = r.get(0)?; Ok((at,json!({"at_ms":at,"agent_id":r.get::<_,String>(1)?}))) }, None)?);
        let outbox_sample = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(i64, Value)> {
            let at: i64 = r.get(0)?;
            Ok((at, json!({"at_ms":at, "flow_id":r.get::<_,String>(1)?, "seq":r.get::<_,i64>(2)?})))
        };
        let bus = basal_core::bus_outbox::BUS_KINDS;
        findings.extend(aggregate(conn,
            &format!("SELECT at,flow_id,seq FROM outbox WHERE at<=?1 AND ((kind IN {bus} AND bus_published_at IS NULL) OR (kind NOT IN {bus} AND delivered_at IS NULL AND NOT (kind='secret.revoke_flow_grants' AND failed_at IS NOT NULL))) ORDER BY at,seq"),
            [now.saturating_sub(STUCK_MS)],
            finding("outbox_stuck", "undelivered", "warn", "Outbox rows remain undelivered for over an hour.",
                "Inspect basal outbox delivery and bus connectivity."), outbox_sample, Some(now))?);
        findings.extend(aggregate(conn,
            "SELECT failed_at,flow_id,seq FROM outbox WHERE delivered_at IS NULL AND kind='secret.revoke_flow_grants' AND failed_at IS NOT NULL ORDER BY failed_at,seq",
            [], finding("outbox_stuck", "secret_revocations", "error", "Secret grant revocations failed permanently; grants may still be live.",
                "Have the operator inspect vault grants and failed basal revocation obligations."), outbox_sample, Some(now))?);
        findings.extend(aggregate(conn,
            "SELECT at,seq FROM audit WHERE action='schedule.corrupt' AND at>=?1 AND at<=?2 ORDER BY at,seq",
            rusqlite::params![now.saturating_sub(window),now],
            finding("quarantined", "schedules_and_fires", "warn", "Corrupt schedules or fires were quarantined in the requested window.",
                "Inspect scheduler quarantine audit entries; corrupt payloads are omitted."),
            |r| { let at: i64 = r.get(0)?; Ok((at,json!({"at_ms":at,"seq":r.get::<_,i64>(1)?,"code":"schedule_corrupt"}))) }, None)?);
        findings.extend(aggregate(conn,
            "SELECT at,run_id,position FROM quarantine WHERE at>=?1 AND at<=?2 ORDER BY at,seq",
            rusqlite::params![now.saturating_sub(window),now],
            finding("quarantined", "outcomes", "warn", "Call outcomes were quarantined in the requested window.",
                "Inspect quarantine records without treating their payloads as trusted outcomes."),
            |r| { let at: i64 = r.get(0)?; Ok((at,json!({"at_ms":at,"run_id":r.get::<_,String>(1)?,"position":r.get::<_,i64>(2)?}))) }, None)?);
        Ok(findings)
    })
}

fn bounded(now: i64, window: i64, mut findings: Vec<Finding>) -> OpResult {
    findings.sort_by(|a, b| {
        (a.severity != "error")
            .cmp(&(b.severity != "error"))
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.check.cmp(b.check))
            .then_with(|| a.key.cmp(&b.key))
    });
    for finding in &mut findings {
        finding.samples.truncate(SAMPLE_CAP);
    }
    let encoded_len = |value: &Value| {
        serde_json::to_vec(value)
            .map(|bytes| bytes.len())
            .map_err(|_| OpError::new("encode_failed", "cannot encode diagnostics"))
    };
    let mut len = encoded_len(&json!({"result":{
        "generated_at_ms":now,"window_ms":window,"findings":findings}}))?;
    while len >= BODY_CAP {
        if let Some(finding) = findings
            .iter_mut()
            .find(|finding| !finding.samples.is_empty())
        {
            let sample = finding.samples.pop().expect("nonempty samples");
            len -= encoded_len(&sample)? + usize::from(!finding.samples.is_empty());
        } else {
            let finding = findings.pop().expect("empty result fits below the cap");
            len -= encoded_len(&json!(finding))? + usize::from(!findings.is_empty());
        }
    }
    Ok(json!({"generated_at_ms":now,"window_ms":window,"findings":findings}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    const NOW: i64 = 1_777_593_600_000;
    const SECRET: &str = "PRIVATE-provider-error-script-arguments-event-body";

    #[test]
    fn earliest_samples_render_only_the_stable_prefix_and_keep_totals() {
        let mut rendered = 0;
        let f = sampled(
            (0..1000).rev().map(|i| (i / 2, i)),
            finding("test", "test", "warn", "test", "test"),
            1000,
            |at, i| {
                rendered += 1;
                json!({"at":at,"id":i})
            },
        )
        .unwrap();
        assert_eq!(rendered, SAMPLE_CAP);
        assert_eq!(f.count, 1000);
        assert_eq!(f.first_seen_ms, 0);
        assert_eq!(f.last_seen_ms, 1000);
        assert_eq!(
            f.samples,
            vec![
                json!({"at":0,"id":1}),
                json!({"at":0,"id":0}),
                json!({"at":1,"id":3}),
                json!({"at":1,"id":2}),
                json!({"at":2,"id":5})
            ]
        );
    }

    #[test]
    fn sql_samples_do_not_render_omitted_rows() {
        let c = basal_core::sqlite::open_in_memory().unwrap();
        let mut rendered = 0;
        let f = aggregate(&c, "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000) SELECT x FROM n ORDER BY x", [], finding("test","test","warn","test","test"), |r| { rendered += 1; let at: i64 = r.get(0)?; Ok((at,json!({"at":at}))) }, None).unwrap().unwrap();
        assert_eq!(rendered, SAMPLE_CAP);
        assert_eq!(f.count, 1000);
        assert_eq!(f.first_seen_ms, 1);
        assert_eq!(f.last_seen_ms, 1000);
    }

    struct Fixture {
        rt: basal_core::Runtime,
    }
    impl std::ops::Deref for Fixture {
        type Target = Store;
        fn deref(&self) -> &Store {
            self.rt.store()
        }
    }
    fn with_store(tag: &str, test: impl FnOnce(&Fixture)) {
        let dir = basal_testkit::harness::scratch(&format!("diagnostics-{tag}"));
        let store = Store::open(dir.join("basal.db"), basal_core::Durability::throwaway()).unwrap();
        let fixture = Fixture {
            rt: basal_core::Runtime::new(
                std::sync::Arc::new(store),
                std::sync::Arc::new(basal_host::mock::MockHost::new()),
                std::sync::Arc::new(basal_host::MockCatalog::standard()),
                std::sync::Arc::new(basal_core::NoHooks),
                None,
                basal_core::Config {
                    clock: basal_core::Clock::manual(NOW),
                    install_gate: basal_core::InstallGate::Off,
                    ..Default::default()
                },
            )
            .unwrap(),
        };
        test(&fixture);
        drop(fixture);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn seed(store: &Store, sql: &str) {
        store
            .write(|tx| {
                tx.execute_batch(sql)?;
                Ok(())
            })
            .unwrap();
    }

    fn read(store: &Fixture) -> Value {
        let changes = store.read(|c| Ok(c.total_changes())).unwrap();
        let log = LogFindings::read(&store.rt).unwrap();
        let result = reply_with(store, NOW, DEFAULT_WINDOW_MS, None, &[], &log).unwrap();
        assert_eq!(store.read(|c| Ok(c.total_changes())).unwrap(), changes);
        assert_contract(&json!({"result":result}));
        assert!(!result.to_string().contains(SECRET));
        result
    }

    fn quiet(store: &Fixture) {
        assert_eq!(read(store)["findings"], json!([]));
    }

    fn only(store: &Fixture, check: &str, key: &str) -> Value {
        let result = read(store);
        let findings = result["findings"].as_array().unwrap();
        assert_eq!(findings.len(), 1, "{result}");
        assert_eq!(findings[0]["check"], check);
        assert_eq!(findings[0]["key"], key);
        assert!(matches!(
            findings[0]["severity"].as_str(),
            Some("warn" | "error")
        ));
        findings[0].clone()
    }

    fn run(store: &Fixture, id: &str, state: &str, at: i64, seq: i64) {
        if state == "failed" {
            store.write(|tx| {
                let snapshot = basal_core::runs::snapshot(tx, "f", Some(1), &basal_core::ids::code_hash(SECRET,"{}"), SECRET, "{}")?;
                tx.execute("INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,error_kind,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,snapshot_id) VALUES(?1,'f',1,?1,'manual',?2,?3,?4,?5,'failed','script',0,'{}',0,0,0,0,1,1,'script',0,0,1,?6)",rusqlite::params![id,json!(SECRET).to_string(),at,seq,at+1,snapshot])?;
                Ok(())
            }).unwrap();
        } else {
            store
                .rt
                .fixture_run(
                    id,
                    "f",
                    1,
                    SECRET,
                    "{}",
                    basal_core::run_records::State::new(at),
                )
                .unwrap();
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE live_runs SET admit_seq=?2,trigger=?3 WHERE run_id=?1",
                        rusqlite::params![id, seq, json!(SECRET).to_string()],
                    )?;
                    Ok(())
                })
                .unwrap();
            if state == "needs_reconcile" {
                use basal_core::run_records::{Body, CallIdentity};
                store
                    .rt
                    .fixture_append(
                        id,
                        Body::Issued(CallIdentity::new(
                            basal_proto::HostCall {
                                position: 0,
                                kind: basal_proto::CallKind::Op {
                                    module: "mock".into(),
                                    op: "post".into(),
                                },
                                args: basal_proto::JsonText::null(),
                            },
                            basal_core::StoredClass::Mutation,
                        )),
                    )
                    .unwrap();
                store
                    .rt
                    .fixture_append(
                        id,
                        Body::Unknown {
                            position: 0,
                            reason: "basal_restarted".into(),
                        },
                    )
                    .unwrap();
            } else {
                assert_eq!(state, "pending");
            }
        }
    }

    #[test]
    fn healthy_store_is_empty_and_read_failures_are_errors() {
        with_store("healthy", |store| {
            quiet(store);
            store.cut();
            let error = reply(store, NOW, 1, None, &[]).unwrap_err();
            assert_eq!(error.code, "storage_unavailable");
        });
    }

    #[test]
    fn event_reader_down_is_an_error_without_private_error_text() {
        with_store("reader", |store| {
            let mut health = events::Health {
                connected: true,
                ..Default::default()
            };
            assert_eq!(
                reply(store, NOW, 1, Some(&health), &[]).unwrap()["findings"],
                json!([])
            );
            health.connected = false;
            health.error = Some(SECRET.into());
            health.retry_in_ms = 30_000;
            let result = reply(store, NOW, 1, Some(&health), &[]).unwrap();
            assert_contract(&json!({"result":result}));
            let findings = result["findings"].as_array().unwrap();
            assert_eq!(findings.len(), 1);
            assert_eq!(findings[0]["check"], "event_reader");
            assert_eq!(findings[0]["severity"], "error");
            assert_eq!(findings[0]["count"], 1);
            assert_eq!(findings[0]["samples"][0]["retry_in_ms"], 30_000);
            assert!(!result.to_string().contains(SECRET));
            health.error = None;
            assert_eq!(
                reply(store, NOW, 1, Some(&health), &[]).unwrap()["findings"][0]["samples"][0]["code"],
                "reader_connecting"
            );
        });
    }

    #[test]
    fn a_brief_planned_reconnect_is_not_a_finding_but_a_long_outage_is() {
        with_store("reader-grace", |store| {
            // The reconnect before a credential expires: down for under a second.
            let mut health = events::Health {
                connected: false,
                disconnected_since_ms: Some(NOW - 300),
                ..Default::default()
            };
            assert_eq!(
                reply(store, NOW, 1, Some(&health), &[]).unwrap()["findings"],
                json!([])
            );
            // Down past the grace: a finding that dates the outage's start.
            health.disconnected_since_ms = Some(NOW - 45_000);
            let findings = reply(store, NOW, 1, Some(&health), &[]).unwrap()["findings"].clone();
            assert_eq!(findings[0]["check"], "event_reader");
            assert_eq!(findings[0]["first_seen_ms"], NOW - 45_000);
            // An error is a finding at once, however recent the disconnect.
            health.disconnected_since_ms = Some(NOW - 300);
            health.error = Some("bus refused".into());
            assert_eq!(
                reply(store, NOW, 1, Some(&health), &[]).unwrap()["findings"][0]["check"],
                "event_reader"
            );
        });
    }

    #[test]
    fn failure_streak_and_auto_disable_are_standing_conditions() {
        with_store("failures", |store| {
            seed(
                store,
                "INSERT INTO flows(flow_id,created_at) VALUES ('f',0)",
            );
            run(store, "r1", "failed", NOW - 30_000_000, 1);
            run(store, "r2", "failed", NOW - 29_000_000, 2);
            quiet(store);
            run(store, "r3", "failed", NOW - 28_000_000, 3);
            let finding = only(store, "flows_failing", "f");
            assert_eq!(finding["severity"], "warn");
            assert_eq!(finding["count"], 3);
            assert_eq!(finding["first_seen_ms"], NOW - 30_000_000 + 1);
            seed(
                store,
                "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1",
            );
            quiet(store);
            seed(store, "UPDATE flows SET disabled_by='runtime'");
            assert_eq!(only(store, "flows_failing", "f")["severity"], "error");
        });
    }

    #[test]
    fn overdue_deadlines_and_deferred_retries_allow_a_minute_grace() {
        with_store("deadlines", |store| {
            run(store, "r", "pending", NOW - 120_000, 1);
            store
                .rt
                .fixture_update_state("r", |state| {
                    state.claim = Some(basal_core::run_records::Claim {
                        first_claim_ms: NOW - 120_000,
                        deadline_at: NOW - 60_000 + 1,
                    })
                })
                .unwrap();
            quiet(store);
            store
                .rt
                .fixture_update_state("r", |state| state.claim.as_mut().unwrap().deadline_at -= 1)
                .unwrap();
            assert_eq!(only(store, "runs_overdue", "deadline")["count"], 1);
            store
                .rt
                .fixture_update_state("r", |state| state.claim = None)
                .unwrap();
            use basal_core::run_records::{Body, CallIdentity, Deferred};
            store
                .rt
                .fixture_append(
                    "r",
                    Body::Issued(CallIdentity::new(
                        basal_proto::HostCall {
                            position: 0,
                            kind: basal_proto::CallKind::Op {
                                module: SECRET.into(),
                                op: SECRET.into(),
                            },
                            args: basal_proto::JsonText::new(json!(SECRET).to_string()).unwrap(),
                        },
                        basal_core::StoredClass::Query,
                    )),
                )
                .unwrap();
            let refusal = basal_host::flow_refusal::FlowRefusal::new(
                basal_host::flow_refusal::RefusalReason::ScopeEnded,
                SECRET,
                SECRET,
            );
            store
                .rt
                .fixture_append(
                    "r",
                    Body::Deferred(Deferred {
                        position: 0,
                        retry_not_before: NOW - 60_000 + 1,
                        cause: serde_json::to_string(&refusal).unwrap(),
                        audit_at: NOW - 120_000,
                        proven_unsent: true,
                        refund_dispatch: true,
                        attempt: None,
                    }),
                )
                .unwrap();
            quiet(store);
            store
                .rt
                .fixture_update_state("r", |state| {
                    state
                        .calls
                        .get_mut(&0)
                        .unwrap()
                        .deferred
                        .as_mut()
                        .unwrap()
                        .retry_not_before -= 1
                })
                .unwrap();
            only(store, "runs_overdue", "deferred");
            let value = refusal.outcome().value;
            store
                .rt
                .fixture_append(
                    "r",
                    Body::Arrived(basal_core::run_records::Arrival {
                        position: 0,
                        arrival_seq: 0,
                        outcome: "rejected".into(),
                        settlement: basal_proto::Settlement::Rejected,
                        value_hash: basal_core::ids::payload_hash(
                            basal_proto::Settlement::Rejected,
                            &value,
                        ),
                        value,
                        handle: None,
                        usage: None,
                        cost_micros: None,
                        kv_effect: None,
                        durability: basal_core::run_records::ArrivalDurability {
                            refusal_committed: true,
                            ..Default::default()
                        },
                    }),
                )
                .unwrap();
            store
                .rt
                .fixture_append(
                    "r",
                    Body::Released {
                        position: 0,
                        delivery_order: 0,
                    },
                )
                .unwrap();
            store
                .rt
                .fixture_close("r", basal_core::RunState::Succeeded, None, None)
                .unwrap();
            quiet(store);
        });
    }

    #[test]
    fn reconciliation_uses_admission_age_and_decisions_use_creation_age() {
        with_store("reconcile", |store| {
            run(store, "r", "needs_reconcile", NOW - 3_600_000 + 1, 1);
            quiet(store);
            seed(store, "UPDATE live_runs SET admitted_at=admitted_at-1");
            only(store, "reconcile_pending", "runs");
            store
                .rt
                .fixture_update_state("r", |state| state.calls.clear())
                .unwrap();
            seed(
                store,
                &format!(
                    "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at) VALUES ('d','reenable','f',1,1,'{SECRET}','open',{})",
                    NOW - 3_600_000 + 1
                ),
            );
            quiet(store);
            seed(store, "UPDATE decision_cards SET created_at=created_at-1");
            only(store, "reconcile_pending", "decisions");
            seed(
                store,
                &format!("UPDATE decision_cards SET state='applied',answered_at={NOW}"),
            );
            quiet(store);
        });
    }

    #[test]
    fn finished_runs_unsettled_calls_without_an_open_card_are_reported_after_an_hour() {
        with_store("closed-obligation", |store| {
            run(store, "closed", "failed", NOW - 7_200_000, 1);
            seed(
                store,
                &format!(
                    "INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES('closed',3,'unknown',{},'{{}}')",
                    NOW - 3_600_000 + 1
                ),
            );
            quiet(store);
            seed(store, "UPDATE obligations SET audit_at=audit_at-1");
            let finding = only(store, "reconcile_pending", "obligations");
            assert_eq!(
                finding["samples"],
                json!([{"at_ms":NOW - 3_600_000,"flow_id":"f","run_id":"closed","position":3}])
            );
            // An open card already puts the call in front of the operator.
            seed(
                store,
                &format!(
                    "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at) VALUES ('c','reconcile','f',1,'closed',3,'',1,'{{}}','open',{NOW})"
                ),
            );
            quiet(store);
        });
    }

    #[test]
    fn a_moved_flow_waiting_a_day_for_approval_is_reported() {
        with_store("moved", |store| {
            let since = NOW - MOVED_PENDING_MS + 1;
            seed(
                store,
                &format!("INSERT INTO flows(flow_id,owner,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES ('f','agent_a',0,'disabled','move','moved_pending_approval',1);
                 INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since) VALUES ('f','agent_a','c',1,zeroblob(32),'{{}}',{since})"),
            );
            quiet(store);
            seed(store, "UPDATE agent_move_pending SET since=since-1");
            let finding = only(store, "moved_flows_pending", "approval");
            assert_eq!(finding["count"], 1);
            assert_eq!(finding["severity"], "warn");
            assert_eq!(
                finding["samples"],
                json!([{"at_ms": since - 1, "flow_id": "f", "agent_id": "agent_a", "reason": "not_checked"}])
            );
            // Nobody has to do anything about a flow that was uninstalled or
            // declined, or whose agent is archived.
            seed(store, "UPDATE flows SET removed=1");
            quiet(store);
            seed(
                store,
                "UPDATE flows SET removed=0;
                 INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('agent_a','archived','c2','archive',1)",
            );
            quiet(store);
            seed(
                store,
                "DELETE FROM agent_move_holds WHERE agent_id='agent_a';
                 INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at) VALUES ('f',1,zeroblob(32),'{}','','agent_a','validated',1);
                 INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,decided_by,decided_at) VALUES ('card','f',1,zeroblob(32),'agent_a','{}','declined',1,'operator',2)",
            );
            quiet(store);
            seed(store, "UPDATE install_cards SET state='expired'");
            quiet(store);
        });
    }

    #[test]
    fn a_freeze_held_six_hours_is_reported_naming_the_agent_and_cut() {
        with_store("frozen", |store| {
            let at = NOW - MOVE_FROZEN_MS + 1;
            seed(
                store,
                &format!(
                    "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('agent_a','frozen','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',NULL,{at}),('agent_b','moved','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','h',0)"
                ),
            );
            quiet(store);
            seed(
                store,
                "UPDATE agent_move_holds SET at=at-1 WHERE kind='frozen'",
            );
            let finding = only(store, "agent_move_frozen", "freeze");
            assert_eq!(finding["count"], 1);
            assert_eq!(
                finding["samples"],
                json!([{"at_ms": at - 1, "agent_id": "agent_a", "cut_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}])
            );
        });
    }

    #[test]
    fn lost_grant_disable_is_reported_immediately() {
        with_store("grant", |store| {
            seed(
                store,
                "INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES ('f',0,'disabled','core','operator',1)",
            );
            quiet(store);
            seed(store, "UPDATE flows SET disabled_reason='grant_lost'");
            let finding = only(store, "grant_lost", "disabled");
            assert_eq!(finding["count"], 1);
            assert_eq!(finding["first_seen_ms"], 1);
            assert_eq!(finding["severity"], "warn");
        });
    }

    #[test]
    fn owner_notices_and_outbox_wait_an_hour_but_failed_revokes_are_immediate() {
        with_store("outbox", |store| {
            for kind in [
                "flow.owner_notice",
                "flow.lifecycle",
                "secret.revoke_flow_grants",
            ] {
                seed(
                    store,
                    &format!(
                        "INSERT INTO outbox(at,kind,flow_id,body) VALUES ({},'{kind}','f','{SECRET}')",
                        NOW - 3_600_000 + 1
                    ),
                );
            }
            quiet(store);
            seed(
                store,
                "UPDATE outbox SET at=at-1 WHERE kind='flow.owner_notice'",
            );
            only(store, "outbox_stuck", "undelivered");
            seed(
                store,
                &format!(
                    "UPDATE outbox SET bus_published_at={NOW} WHERE kind='flow.owner_notice'; UPDATE outbox SET at=at-1 WHERE kind='flow.lifecycle'"
                ),
            );
            only(store, "outbox_stuck", "undelivered");
            seed(
                store,
                &format!(
                    "UPDATE outbox SET delivered_at={NOW} WHERE kind='flow.lifecycle'; UPDATE outbox SET failed_at={NOW},failure_code='{SECRET}' WHERE kind='secret.revoke_flow_grants'"
                ),
            );
            assert_eq!(
                only(store, "outbox_stuck", "secret_revocations")["severity"],
                "error"
            );
        });
    }

    #[test]
    fn owner_notice_samples_omit_payload_and_legacy_call_failure_code() {
        with_store("owner-notice-code", |store| {
            seed(
                store,
                &format!(
                    "INSERT INTO outbox(at,kind,flow_id,body,failure_code) VALUES ({},'flow.owner_notice','f','{SECRET}','legacy_call_code'),({},'flow.owner_notice','g','{SECRET}',NULL)",
                    NOW - STUCK_MS,
                    NOW - STUCK_MS
                ),
            );
            let finding = only(store, "outbox_stuck", "undelivered");
            assert_eq!(
                finding["samples"],
                json!([
                    {"at_ms": NOW - STUCK_MS, "flow_id": "f", "seq": 1},
                    {"at_ms": NOW - STUCK_MS, "flow_id": "g", "seq": 2},
                ])
            );
            assert!(!finding.to_string().contains(SECRET));
            assert!(!finding.to_string().contains("legacy_call_code"));
        });
    }

    #[test]
    fn a_message_about_cards_counts_as_stuck_until_it_is_published() {
        with_store("owner-cards", |store| {
            seed(
                store,
                &format!(
                    "INSERT INTO outbox(at,kind,flow_id,body) VALUES ({},'flow.owner_cards','','{SECRET}')",
                    NOW - STUCK_MS
                ),
            );
            only(store, "outbox_stuck", "undelivered");
            seed(
                store,
                &format!("UPDATE outbox SET bus_published_at={NOW},delivered_at={NOW}"),
            );
            quiet(store);
        });
    }

    #[test]
    fn bus_and_call_outbox_findings_follow_their_own_delivery_path() {
        with_store("bus-paths", |store| {
            seed(
                store,
                &format!(
                    "INSERT INTO outbox(at,kind,flow_id,body,bus_published_at) VALUES({},'flow.owner_notice','f','{{}}',{NOW})",
                    NOW - STUCK_MS
                ),
            );
            quiet(store);
            seed(
                store,
                &format!("UPDATE outbox SET delivered_at={NOW},bus_published_at=NULL"),
            );
            only(store, "outbox_stuck", "undelivered");
            seed(
                store,
                &format!(
                    "UPDATE outbox SET bus_published_at={NOW}; INSERT INTO outbox(at,kind,flow_id,body) VALUES({},'codemode.late_result_ready','','{{\"seq\":1}}')",
                    NOW - STUCK_MS
                ),
            );
            only(store, "outbox_stuck", "undelivered");
            seed(
                store,
                &format!(
                    "UPDATE outbox SET bus_published_at={NOW} WHERE kind='codemode.late_result_ready'"
                ),
            );
            quiet(store);
            for kind in ["attribution.fact", "flow_copy_changed.v1"] {
                seed(
                    store,
                    &format!(
                        "INSERT INTO outbox(at,kind,flow_id,body) VALUES({},'{kind}','f','{{}}')",
                        NOW - STUCK_MS
                    ),
                );
                only(store, "outbox_stuck", "undelivered");
                seed(
                    store,
                    &format!("UPDATE outbox SET bus_published_at={NOW} WHERE kind='{kind}'"),
                );
                quiet(store);
            }
        });
    }

    #[test]
    fn quarantine_history_respects_window_and_omits_payloads() {
        with_store("quarantine", |store| {
            seed(
                store,
                &format!(
                    "INSERT INTO audit(at,actor,action,detail) VALUES ({},'runtime','schedule.corrupt','{SECRET}')",
                    NOW - DEFAULT_WINDOW_MS - 1
                ),
            );
            quiet(store);
            seed(store, "UPDATE audit SET at=at+1");
            only(store, "quarantined", "schedules_and_fires");
            seed(store, "DELETE FROM audit");
            seed(
                store,
                &format!(
                    "INSERT INTO quarantine(run_id,position,settlement,value,payload_hash,reason,at) VALUES ('r',0,'rejected','{SECRET}',zeroblob(32),'unknown_call',{})",
                    NOW - DEFAULT_WINDOW_MS - 1
                ),
            );
            quiet(store);
            seed(store, "UPDATE quarantine SET at=at+1");
            only(store, "quarantined", "outcomes");
            assert_eq!(
                reply(store, NOW, 1, None, &[]).unwrap()["findings"],
                json!([])
            );
        });
    }

    #[test]
    fn worker_health_backoff_is_reported_without_paths_or_error_text() {
        with_store("worker", |store| {
            let mut pool = crate::pool::PoolStats {
                live: 0,
                spares: 0,
                spawning: 0,
                busy: 0,
                bound: vec![],
                spawn_error: None,
                spawn_retry_in_ms: 0,
            };
            assert_eq!(
                reply(store, NOW, 1, None, &[("flows", &pool)]).unwrap()["findings"],
                json!([])
            );
            for error in [None, Some(SECRET.into())] {
                pool.spawn_error = error;
                pool.spawn_retry_in_ms = 250;
                let result = reply(store, NOW, 1, None, &[("flows", &pool)]).unwrap();
                assert_eq!(result["findings"][0]["check"], "worker_pool");
                assert_eq!(result["findings"][0]["severity"], "warn");
                assert!(!result.to_string().contains(SECRET));
            }
        });
    }

    #[test]
    fn aggregate_counts_are_not_sample_lengths() {
        with_store("counts", |store| {
            for _ in 0..8 {
                seed(
                    store,
                    "INSERT INTO outbox(at,kind,flow_id,body) VALUES (1,'flow.owner_notice','f','{}')",
                );
            }
            let finding = only(store, "outbox_stuck", "undelivered");
            assert_eq!(finding["count"], 8);
            assert_eq!(finding["samples"].as_array().unwrap().len(), 5);
        });
    }

    #[test]
    fn windows_and_unknown_params_are_strict() {
        for params in [Value::Null, json!({}), json!({"window_ms":null})] {
            assert_eq!(window(params).unwrap(), 21_600_000);
        }
        for valid in [1, 60_000, 604_800_000] {
            assert_eq!(window(json!({"window_ms":valid})).unwrap(), valid);
        }
        for params in [
            json!({"window_ms":0}),
            json!({"window_ms":-1}),
            json!({"window_ms":604_800_001i64}),
            json!({"window_ms":1.5}),
            json!({"window_ms":"60000"}),
            json!({"agent_id":"head"}),
            json!([]),
        ] {
            assert_eq!(window(params).unwrap_err().code, "invalid_params");
        }
    }

    fn assert_contract(body: &Value) {
        let result = body["result"].as_object().unwrap();
        assert!(result["generated_at_ms"].as_i64().is_some());
        assert!(result["window_ms"].as_i64().is_some());
        for finding in result["findings"].as_array().unwrap() {
            for field in ["check", "key", "severity", "summary", "hint"] {
                assert!(finding[field].as_str().is_some(), "{field}");
            }
            assert!(matches!(
                finding["severity"].as_str(),
                Some("warn" | "warning" | "error")
            ));
            assert!(finding["count"].as_u64().unwrap() > 0);
            for field in ["first_seen_ms", "last_seen_ms"] {
                assert!(finding[field].as_i64().is_some());
            }
            let samples = finding["samples"].as_array().unwrap();
            assert!(samples.len() <= 5);
            assert!(samples.iter().all(Value::is_object));
            assert!(finding.get("next").is_none());
        }
    }

    #[test]
    fn published_samples_are_pinned_and_follow_the_contract() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/diagnostics-findings-v1");
        for line in include_str!("../../../test-vectors/diagnostics-findings-v1/SHA256SUMS").lines()
        {
            let (digest, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(dir.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
            if name.starts_with("reply-") {
                assert_contract(&serde_json::from_slice(&bytes).unwrap());
            } else if name.starts_with("request-") {
                let request: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(request["method"], "diagnostics.findings");
                window(request["params"].clone()).unwrap();
            }
        }
    }

    #[test]
    fn cap_trims_samples_then_tail_without_changing_counts() {
        let make = |key: String, severity| Finding {
            check: "flows_failing",
            key,
            severity,
            count: 12,
            first_seen_ms: 1,
            last_seen_ms: 2,
            summary: "Repeated failures.",
            samples: vec![json!({"flow_id":"x".repeat(10_000)}); 5],
            hint: "Inspect flow health.",
        };
        let result = bounded(
            3,
            1,
            (0..500)
                .map(|i| {
                    make(
                        format!("flow-{i:04}"),
                        if i == 499 { "error" } else { "warn" },
                    )
                })
                .collect(),
        )
        .unwrap();
        let body = json!({"result":result});
        assert_contract(&body);
        assert!(serde_json::to_vec(&body).unwrap().len() < 65_536);
        let findings = body["result"]["findings"].as_array().unwrap();
        assert!(findings.len() < 500);
        assert_eq!(findings[0]["severity"], "error");
        assert_eq!(findings[0]["key"], "flow-0499");
        for finding in findings {
            assert_eq!(finding["count"], 12);
            assert!(finding["samples"].as_array().unwrap().is_empty());
        }
    }
}
