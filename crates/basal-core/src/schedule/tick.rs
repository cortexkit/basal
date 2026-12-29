//! Ticking: turning due times that have passed into admitted runs.
//!
//! A tick works in two kinds of commit, so that no crash can mint a fire
//! twice or lose one:
//!
//! 1. **Plan** (one commit per schedule): find the due times that have
//!    passed, decide the fires by the `missed` policy, store those fires in
//!    `schedule_fires`, and advance the schedule past `now`. Because the
//!    fires and the advance commit together, a restart after this commit
//!    finds the fires waiting and the schedule already advanced, so it
//!    admits exactly those fires and never recomputes a catch-up over the
//!    same due times (a later recomputation would see more missed time and
//!    name a different catch-up fire).
//! 2. **Admit** (one commit per fire): admit the oldest planned fire
//!    through trigger admission and delete it from `schedule_fires`. A
//!    fire's trigger id is its due time, so admitting the same fire again
//!    is a duplicate, never a second run.
//!
//! A fire binds to the flow's approved, enabled version at the moment it is
//! admitted, like every trigger: a fire planned before a newer version was
//! approved runs the newer version. A fire admission refuses for good (the
//! flow is disabled, has no approved version, or is over its run rate
//! limit) is dropped and recorded in `schedule_dropped`. While admission is
//! draining, planned fires stay in `schedule_fires` and are admitted by the
//! first tick after the drain ends.
//! A recurring fire is consumed without admission when the flow reaches its
//! live recurring run cap: two for `once` or `skip`, or `each_cap + 1` for
//! `each`. The tick reports the consumed fire as coalesced.
//!
//! **Which fires.** The due times in `[next due, now]` are examined. The
//! newest is on time if it is at most the grace period old; every other
//! one is missed (a newer due time has passed, or it is older than the
//! grace period: the machine slept, basal was down, or the clock jumped).
//! An on-time due time always fires. Missed due times follow the policy:
//! `once` makes one catch-up fire identified by the last missed due time,
//! `skip` makes none, `each` makes one per missed due time up to the cap,
//! keeping the newest and admitting them oldest first. Catch-up fires come
//! before the on-time fire.

use basal_proto::JsonText;
use jiff::Timestamp;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use super::config::SchedulerConfig;
use super::due::DueScan;
use super::skips::{self, Windows};
use super::spec::{DEFAULT_EACH_CAP, MAX_EACH_CAP, MissedPolicy};
use super::table::{self, ScheduleState, from_ms, to_ms};
use crate::admission::{Admission, AdmitContext};
use crate::error::{CoreError, Result};

/// The trigger id of the fire for one due time. Admission deduplicates on
/// (flow, trigger id), so a due time can start at most one run of a flow
/// however often it is planned or admitted.
pub fn fire_trigger_id(due: Timestamp) -> String {
    format!("schedule:{due}")
}

/// One fire decided by planning.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedFire {
    pub trigger_id: String,
    pub due: Timestamp,
    /// What the script sees as `trigger`.
    pub payload: Value,
}

/// The fires for a scan of due times, oldest first.
pub fn plan_fires(
    scan: &DueScan,
    policy: MissedPolicy,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Vec<PlannedFire>> {
    let Some(&newest) = scan.newest.last() else {
        return Err(CoreError::Corrupt(
            "a due-time scan found no due time".into(),
        ));
    };
    let on_time = now.duration_since(newest) <= config.grace();
    // The missed due times among the newest ones the scan kept, and how
    // many were missed in all.
    let kept_missed: &[Timestamp] = if on_time {
        &scan.newest[..scan.newest.len() - 1]
    } else {
        &scan.newest
    };
    let missed_count = if on_time {
        scan.count.saturating_sub(1)
    } else {
        scan.count
    };
    let mut fires = Vec::new();
    if missed_count > 0 {
        let Some(&last_missed) = kept_missed.last() else {
            return Err(CoreError::Corrupt(
                "a due-time scan kept no missed due time".into(),
            ));
        };
        let mut catch_up = json!({
            "policy": policy.as_str(),
            "missed_count": missed_count,
            "missed_window": {
                "first": scan.first.to_string(),
                "last": last_missed.to_string(),
            },
        });
        if scan.count_is_lower_bound {
            catch_up["missed_count_is_lower_bound"] = json!(true);
        }
        let fire = |due: Timestamp| PlannedFire {
            trigger_id: fire_trigger_id(due),
            due,
            payload: json!({
                "kind": "schedule",
                "due": due.to_string(),
                "catch_up": catch_up.clone(),
            }),
        };
        match policy {
            MissedPolicy::Once => fires.push(fire(last_missed)),
            MissedPolicy::Skip => {}
            MissedPolicy::Each { cap } => {
                let cap = usize::try_from(cap).unwrap_or(usize::MAX);
                let start = kept_missed.len().saturating_sub(cap);
                fires.extend(kept_missed[start..].iter().map(|d| fire(*d)));
            }
        }
    }
    if on_time {
        fires.push(PlannedFire {
            trigger_id: fire_trigger_id(newest),
            due: newest,
            payload: json!({ "kind": "schedule", "due": newest.to_string() }),
        });
    }
    Ok(fires)
}

/// What planning did for one schedule.
#[derive(Debug, Clone, PartialEq)]
pub struct Planned {
    pub flow_id: String,
    pub fires: Vec<PlannedFire>,
    pub next_due: Option<Timestamp>,
}

/// Plans one schedule up to `now`, in the caller's transaction: stores its
/// fires and advances it. Does nothing (returns `None`) when the schedule
/// does not exist, is disabled, is not due, or still needs confirmation of its
/// owner or Catalog package. Used where a new version is
/// about to replace the schedule, so the next due time it leaves behind is
/// not announced.
pub fn plan_flow(
    tx: &Transaction,
    flow_id: &str,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Option<Planned>> {
    plan_flow_in(tx, flow_id, now, config, false)
}

pub(crate) fn plan_flow_staged(
    tx: &Transaction,
    flow_id: &str,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Option<Planned>> {
    plan_flow_in(tx, flow_id, now, config, true)
}

fn plan_flow_in(
    tx: &Transaction,
    flow_id: &str,
    now: Timestamp,
    config: &SchedulerConfig,
    announce_next_due: bool,
) -> Result<Option<Planned>> {
    if (!announce_next_due && crate::agent_move::flow_held(tx, flow_id)?)
        || crate::restore_at_rest::home_wait::blocks_execution(tx, flow_id)?
        || crate::standing::flow_catalog_wait(tx, flow_id)?
    {
        return Ok(None);
    }
    let Some(row) = table::load(tx, flow_id)? else {
        return Ok(None);
    };
    if row.state != ScheduleState::Active {
        return Ok(None);
    }
    let Some(first) = row.next_due else {
        return Ok(None);
    };
    if first > now {
        return Ok(None);
    }
    let compiled = row.compiled()?;
    // Keep one more than the policy can fire, so the last missed due time
    // is known even when the newest one is on time.
    let keep = match compiled.missed {
        MissedPolicy::Each { cap } => usize::try_from(cap).unwrap_or(usize::MAX - 1) + 1,
        MissedPolicy::Once | MissedPolicy::Skip => 2,
    };
    let (scan, next_due) =
        Windows::load(tx, &row)?.scan(&row, &compiled, first, now, keep, config.count_limit)?;
    let fires = match scan {
        Some(scan) => plan_fires(&scan, compiled.missed, now, config)?,
        None => Vec::new(),
    };
    let at = to_ms(now);
    for fire in &fires {
        // Every fire takes its number from the shared counter. A number that
        // SQLite picked itself would leave the counter behind, and the next
        // fire planned while this one is still queued would get the same one.
        let seq = crate::run_admission::next_sequence(tx)?;
        tx.execute(
            "INSERT INTO schedule_fires (flow_id, trigger_id, version, due_ms, payload, \
             planned_at, seq, generation) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
             ON CONFLICT (flow_id, trigger_id) DO NOTHING",
            params![
                flow_id,
                fire.trigger_id,
                i64::try_from(row.version)
                    .map_err(|_| CoreError::Corrupt(format!("schedule version {}", row.version)))?,
                to_ms(fire.due),
                fire.payload.to_string(),
                at,
                seq,
                row.generation
            ],
        )?;
    }
    let last_fired = fires
        .iter()
        .map(|f| f.due)
        .max()
        .or(row.last_fired_due)
        .map(to_ms);
    tx.execute(
        "UPDATE schedules SET next_due_ms = ?2, last_fired_ms = ?3, updated_at = ?4 \
         WHERE flow_id = ?1",
        params![flow_id, next_due.map(to_ms), last_fired, at],
    )?;
    // Version replacement reports its final schedule in the extended event,
    // rather than announcing the old version's intermediate due time.
    if announce_next_due && next_due != row.next_due {
        crate::template_events::enqueue_rescheduled(tx, flow_id, at)?;
    }
    Ok(Some(Planned {
        flow_id: flow_id.to_owned(),
        fires,
        next_due,
    }))
}

fn due_flows_sql() -> String {
    format!(
        "SELECT flow_id FROM schedules WHERE state = 'active' AND next_due_ms IS NOT NULL \
         AND next_due_ms <= ?1 AND {} ORDER BY next_due_ms, flow_id",
        crate::admission::execution_ready_sql("schedules.flow_id")
    )
}

/// Active schedules whose next due time is not after `now`. Leave a move-held
/// or unconfirmed flow's due times untouched until it can plan them again.
pub fn due_flows(c: &rusqlite::Connection, now: Timestamp) -> Result<Vec<String>> {
    let mut stmt = c.prepare_cached(&due_flows_sql())?;
    let ids = stmt
        .query_map([to_ms(now)], |r| r.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// Active schedules that are not yet due and were last written before the clock
/// was put back. Their next due time was chosen after the wrong time, so they
/// would stay silent until it is reached.
pub(crate) fn flows_from_the_future(
    c: &rusqlite::Connection,
    now: Timestamp,
) -> Result<Vec<String>> {
    let mut stmt = c.prepare(&format!(
        "SELECT flow_id FROM schedules WHERE state = 'active' AND updated_at > ?2 \
         AND (next_due_ms IS NULL OR next_due_ms > ?1) AND {} ORDER BY flow_id",
        crate::admission::execution_ready_sql("schedules.flow_id")
    ))?;
    let now = to_ms(now);
    let ids = stmt
        .query_map([now, now.saturating_add(crate::clock::PUT_BACK_MS)], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// A planned fire that went through admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedFire {
    pub flow_id: String,
    pub trigger_id: String,
    pub due: Timestamp,
    pub admission: Admission,
}

/// A recurring fire consumed without admitting another run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoalescedFire {
    pub flow_id: String,
    pub due: Timestamp,
}

pub(crate) enum FireOutcome {
    Admission(AdmittedFire),
    Coalesced(CoalescedFire),
    Suppressed,
}

// Look only for the run that fills the cap, using its zero-based offset.
// With `each`, leave room for all requested catch-ups and one on-time fire.
// Fall back to the two-run cap if a stored `each_cap` is invalid.
// A version change can leave behind a fire from a one-shot template.
pub(crate) const RECURRING_SCHEDULE_AT_CAP: &str = "WITH recurring AS MATERIALIZED (
    SELECT CASE WHEN json_extract(s.spec, '$.missed')='each'
                THEN COALESCE(json_extract(s.spec, '$.each_cap'), ?3)
                ELSE 1 END AS cap_offset
    FROM schedules s WHERE s.flow_id=?1
      AND CASE WHEN json_valid(s.spec) THEN json_type(s.spec, '$.at') IS NULL END
      AND (s.version=?2 OR NOT EXISTS(
          SELECT 1 FROM flows f JOIN package_versions p ON p.package=f.package
           WHERE f.flow_id=?1 AND p.version=?2
             AND CASE WHEN json_valid(p.manifest)
                      THEN json_type(p.manifest, '$.trigger.schedule.at')='text' END
           UNION ALL
           SELECT 1 FROM flows f JOIN catalog_installs i ON i.package=f.package
           WHERE f.flow_id=?1 AND i.version=?2
             AND json_type(i.manifest,'$.trigger.schedule.at')='text'))
)
SELECT CASE WHEN EXISTS(SELECT 1 FROM recurring) THEN EXISTS(
    SELECT 1 FROM live_runs WHERE flow_id=?1 AND trigger_kind='schedule' AND end_instance=0
    LIMIT 1 OFFSET (
        SELECT CASE WHEN typeof(cap_offset)='integer' AND cap_offset BETWEEN 1 AND ?4
                    THEN cap_offset ELSE 1 END FROM recurring
    )
) ELSE 0 END";

/// Why a planned fire was dropped instead of admitted, if it was.
fn dropped_reason(admission: &Admission) -> Option<&'static str> {
    match admission {
        Admission::Disabled => Some("disabled"),
        Admission::NotApproved => Some("not_approved"),
        Admission::RateLimited => Some("rate_limited"),
        _ => None,
    }
}

pub(crate) fn admit_next_with(
    tx: &Transaction,
    ctx: &AdmitContext,
    blocked: &std::collections::BTreeSet<String>,
    fire_error: impl Fn(&CoreError) -> bool,
    admit: impl Fn(&str, &str, JsonText) -> Result<Admission>,
) -> Result<Option<FireOutcome>> {
    let blocked = serde_json::json!(blocked).to_string();
    let ready = crate::admission::execution_ready_sql("schedule_fires.flow_id");
    // Selection and quarantine must agree on which row can be processed.
    let eligible = format!("{ready} AND flow_id NOT IN (SELECT value FROM json_each(?1))");
    loop {
        // Admitting a fire can fail on stored data this build cannot use (a
        // planned payload that is not valid JSON, an approved manifest that
        // does not decode, a due time out of range). Admission may already
        // have written rate counters by then, so roll back to the savepoint
        // first. Then quarantine only the offending fire: record it as
        // dropped and write an audit row naming the error, delete it from
        // the planned fires, and go on to the next one, so one bad fire
        // cannot block every fire behind it.
        tx.execute_batch("SAVEPOINT schedule_admission")?;
        match admit_oldest(tx, ctx, &blocked, &eligible, &admit) {
            Ok(fire) => {
                tx.execute_batch("RELEASE schedule_admission")?;
                return Ok(fire);
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO schedule_admission; RELEASE schedule_admission")?;
                if !fire_error(&error) {
                    return Err(error);
                }
                let detail = match error {
                    CoreError::Corrupt(detail) | CoreError::Invalid(detail) => detail,
                    other => other.to_string(),
                };
                tx.execute(&format!("INSERT INTO schedule_dropped(flow_id,trigger_id,due_ms,payload,reason,at) SELECT flow_id,trigger_id,due_ms,payload,'not_approved',?2 FROM schedule_fires WHERE {eligible} ORDER BY seq LIMIT 1"), params![blocked, ctx.now_ms])?;
                tx.execute("INSERT INTO audit(at,actor,action,detail) VALUES (?1,'runtime','schedule.corrupt',?2)", params![ctx.now_ms, serde_json::json!({"error":detail}).to_string()])?;
                tx.execute(
                    &format!("DELETE FROM schedule_fires WHERE seq=(SELECT MIN(seq) FROM schedule_fires WHERE {eligible})"),
                    [&blocked],
                )?;
            }
        }
    }
}

fn admit_oldest(
    tx: &Transaction,
    ctx: &AdmitContext,
    blocked: &str,
    eligible: &str,
    admit: &impl Fn(&str, &str, JsonText) -> Result<Admission>,
) -> Result<Option<FireOutcome>> {
    let suppressed = skips::suppressed_plan_sql("schedule_fires");
    let row = tx
        .prepare_cached(&format!(
            "SELECT seq, flow_id, trigger_id, due_ms, payload, version, {suppressed}
         FROM schedule_fires WHERE {eligible} ORDER BY seq LIMIT 1"
        ))?
        .query_row([blocked], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                if r.get::<_, bool>(6)? {
                    None
                } else {
                    Some(r.get::<_, String>(4)?)
                },
                r.get::<_, i64>(5)?,
            ))
        })
        .optional()?;
    let Some((seq, flow_id, trigger_id, due_ms, payload, version)) = row else {
        return Ok(None);
    };
    let Some(payload) = payload else {
        tx.execute("DELETE FROM schedule_fires WHERE seq = ?1", [seq])?;
        return Ok(Some(FireOutcome::Suppressed));
    };
    let trigger = JsonText::new(payload.clone())
        .map_err(|e| CoreError::Corrupt(format!("planned fire {trigger_id}: {e:?}")))?;
    let due = from_ms(due_ms, "planned fire due time")?;
    let at_cap = tx.query_row(
        RECURRING_SCHEDULE_AT_CAP,
        params![flow_id, version, DEFAULT_EACH_CAP, MAX_EACH_CAP],
        |r| r.get::<_, bool>(0),
    )?;
    if at_cap && !crate::admission::draining(tx)? {
        tx.execute("DELETE FROM schedule_fires WHERE seq = ?1", [seq])?;
        return Ok(Some(FireOutcome::Coalesced(CoalescedFire { flow_id, due })));
    }
    let admission = admit(&flow_id, &trigger_id, trigger)?;
    if !matches!(
        admission,
        Admission::Draining | Admission::StateBusy | Admission::Frozen | Admission::RestorePending
    ) {
        if let Some(reason) = dropped_reason(&admission) {
            tx.execute(
                "INSERT INTO schedule_dropped (flow_id, trigger_id, due_ms, payload, reason, at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![flow_id, trigger_id, due_ms, payload, reason, ctx.now_ms],
            )?;
        }
        tx.execute("DELETE FROM schedule_fires WHERE seq = ?1", [seq])?;
    }
    Ok(Some(FireOutcome::Admission(AdmittedFire {
        flow_id,
        trigger_id,
        due,
        admission,
    })))
}

/// How many fires are planned and not yet admitted.
pub fn planned_count(c: &rusqlite::Connection) -> Result<u64> {
    let n: i64 = c.query_row("SELECT COUNT(*) FROM schedule_fires", [], |r| r.get(0))?;
    u64::try_from(n).map_err(|_| CoreError::Corrupt(format!("planned fire count {n}")))
}

/// A planned fire admission refused for good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedFire {
    pub flow_id: String,
    pub trigger_id: String,
    /// `disabled`, `not_approved` or `rate_limited`. A fire quarantined
    /// because its stored data is unusable is also recorded as
    /// `not_approved`: the schema allows only these three reasons and none
    /// fits better, and the audit log's `schedule.corrupt` row holds the
    /// actual error.
    pub reason: String,
}

/// Every dropped fire, oldest first.
pub fn dropped(c: &rusqlite::Connection) -> Result<Vec<DroppedFire>> {
    let mut stmt =
        c.prepare("SELECT flow_id, trigger_id, reason FROM schedule_dropped ORDER BY seq")?;
    let rows = stmt
        .query_map([], |r| {
            Ok(DroppedFire {
                flow_id: r.get(0)?,
                trigger_id: r.get(1)?,
                reason: r.get(2)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn restored_home_wait_uses_one_indexed_key_in_the_correlated_due_query() {
        let c = crate::runtime_authorization_regressions::connection();
        c.execute_batch(
            "INSERT INTO flows(flow_id,created_at,state) VALUES ('due',1,'enabled');
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES ('due',1,zeroblob(32),'{}','','sole-author','validated',1);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES ('due',1,'{}','active',1,2,1);",
        ).unwrap();
        let count_steps = || {
            let mut query = c.prepare(&due_flows_sql()).unwrap();
            assert_eq!(
                query
                    .query_map([2], |r| r.get::<_, String>(0))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap(),
                ["due"]
            );
            query.get_status(StatementStatus::VmStep)
        };
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {}", due_flows_sql()))
            .unwrap()
            .query_map([2], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        for (alias, key) in [
            ("home_flow", "flow_id"),
            ("authored", "flow_id"),
            ("home_wait", "key"),
        ] {
            assert!(
                plan.iter()
                    .any(|line| line.starts_with(&format!("SEARCH {alias} "))
                        && line.contains(&format!("({key}=?)"))),
                "{plan:?}"
            );
        }
        let baseline = count_steps();
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<512)
                 INSERT INTO flows(flow_id,owner,created_at,state) SELECT 'other-'||i,'agent-'||i,1,'enabled' FROM n;
             INSERT INTO meta SELECT 'restore.home.wait:'||owner,'restored' FROM flows WHERE owner IS NOT NULL;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4096)
                 INSERT INTO meta SELECT 'history-'||i,'old' FROM n;",
        ).unwrap();
        assert_eq!(count_steps(), baseline);

        c.execute(
            "INSERT INTO meta VALUES ('restore.home.wait:sole-author','restored')",
            [],
        )
        .unwrap();
        let now = Timestamp::from_millisecond(2).unwrap();
        assert!(due_flows(&c, now).unwrap().is_empty());
        c.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES ('due',2,zeroblob(32),'{}','','another-author','validated',1)",
            [],
        ).unwrap();
        assert_eq!(due_flows(&c, now).unwrap(), ["due"]);
    }
}
