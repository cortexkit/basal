//! Read reminder evidence and stop stored flow work without publishing anything.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
};

use jiff::Timestamp;
use rusqlite::{Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    CoreError, Result,
    admission::trigger_key,
    schedule::{spec::ScheduleSpec, table, tick::fire_trigger_id},
    templates::timestamp,
};

pub(super) const RESTORE_HOLD: &str = "operator:restore";

/// A permission returning, a persona switch, or startup housekeeping cannot
/// decide to resume an automation that was paused in the backup.
pub(super) fn hold_automatic_pauses(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE flows SET disabled_by=?1,disabled_reason='restored',disabled_at=?2
         WHERE state='disabled' AND (
           (removed=0 AND disabled_by IN ('basal','core') AND disabled_reason='grant_lost')
           OR disabled_by=?3 OR (disabled_by=?4 AND disabled_reason=?5))",
        params![
            RESTORE_HOLD,
            now,
            crate::persona_off::DISABLED_BY,
            crate::agent_move::MOVE_ACTOR,
            crate::agent_move::REPLACED_REASON,
        ],
    )?;
    Ok(())
}

/// The result of classifying a one-shot using only the staged copy's evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReminderOutcome {
    /// The copy holds no start, but the original could have started it later.
    NotStarted,
    StartedUnknown,
    Upcoming,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reminder {
    pub flow_id: String,
    pub trigger_id: String,
    pub due_ms: i64,
    pub outcome: ReminderOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) note: Option<String>,
}

impl fmt::Debug for Reminder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reminder")
            .field("flow_id", &self.flow_id)
            .field("trigger_id", &self.trigger_id)
            .field("due_ms", &self.due_ms)
            .field("outcome", &self.outcome)
            .field("agent_id", &self.agent_id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct StoppedWork {
    pub held_flow_ids: Vec<String>,
    pub schedules_stopped: usize,
    pub fires_cleared: usize,
    pub event_receipts_retired: usize,
}

/// Holds enabled flows and clears queued work in the caller's transaction.
/// Read reminder evidence before calling this or settling interrupted runs.
pub(super) fn stop_flows(tx: &Transaction<'_>, restored_at_ms: i64) -> Result<StoppedWork> {
    let mut held_flow_ids: Vec<String> = tx
        .prepare(
            "UPDATE flows SET state='disabled',disabled_by=?1,disabled_reason='restored',disabled_at=?2
             WHERE state='enabled' AND removed=0 RETURNING flow_id",
        )?
        .query_map(params![RESTORE_HOLD, restored_at_ms], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    held_flow_ids.sort_unstable();

    let active: Vec<String> = tx
        .prepare("SELECT flow_id FROM schedules WHERE state='active'")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    // Disabling an active schedule also deletes its planned fires. Count all
    // fires first, including any left behind by a disabled or removed flow.
    let fires_cleared = tx.query_row("SELECT count(*) FROM schedule_fires", [], |r| {
        crate::store::read_unsigned(r, 0)
    })?;
    for flow_id in &active {
        table::disable_at_ms(tx, flow_id, restored_at_ms)?;
    }
    tx.execute("DELETE FROM schedule_fires", [])?;
    let event_receipts_retired = tx.execute(
        "UPDATE event_receipts SET state='refused' WHERE state='backlog'",
        [],
    )?;
    Ok(StoppedWork {
        held_flow_ids,
        schedules_stopped: active.len(),
        fires_cleared,
        event_receipts_retired,
    })
}

type Reminders = BTreeMap<(String, String), Reminder>;

/// Classifies each one-shot occurrence once. Run before making any changes to
/// the staged copy: holds, queue cleanup and run settlement erase evidence.
pub(super) fn classify_reminders(
    tx: &Transaction<'_>,
    restored_at_ms: i64,
) -> Result<Vec<Reminder>> {
    let mut reminders = BTreeMap::new();
    classify_live(tx, &mut reminders)?;
    classify_planned(tx, restored_at_ms, &mut reminders)?;
    classify_active(tx, restored_at_ms, &mut reminders)?;
    Ok(reminders.into_values().collect())
}

fn evidence_error(context: &str, detail: impl std::fmt::Display) -> CoreError {
    CoreError::Corrupt(format!("{context}: {detail}"))
}

fn decode<T: serde::de::DeserializeOwned>(text: &str, context: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|err| evidence_error(context, err))
}

pub(super) fn manifest_schedule(manifest: &Value, context: &str) -> Result<Option<ScheduleSpec>> {
    // Decode the schedule field, not today's full manifest format. Older
    // snapshots can omit a trigger, but a malformed trigger is not evidence
    // that the schedule was ordinary.
    let manifest = manifest
        .as_object()
        .ok_or_else(|| evidence_error(context, "manifest is not an object"))?;
    let Some(trigger) = manifest.get("trigger") else {
        return Ok(None);
    };
    let trigger = trigger
        .as_object()
        .ok_or_else(|| evidence_error(context, "manifest trigger is not an object"))?;
    match trigger.get("schedule") {
        None | Some(Value::Null) => Ok(None),
        Some(spec) => decode_spec(spec.clone(), context).map(Some),
    }
}

fn decode_spec(spec: Value, context: &str) -> Result<ScheduleSpec> {
    if !spec.is_object() {
        return Err(evidence_error(context, "schedule spec is not an object"));
    }
    serde_json::from_value(spec).map_err(|err| evidence_error(context, err))
}

fn one_shot_at(at: Option<String>, allow_param: bool, context: &str) -> Result<Option<String>> {
    let Some(at) = at else {
        return Ok(None);
    };
    if timestamp(&at).is_some()
        || (allow_param && at.strip_prefix("$params.").is_some_and(|s| !s.is_empty()))
    {
        Ok(Some(at))
    } else {
        Err(evidence_error(context, "invalid one-shot time"))
    }
}

fn is_reminder_template(id: Option<&str>) -> bool {
    matches!(id, Some("remind-at" | "cortexkit--flow-remind-at"))
}

fn reminder_note(bindings: &Value, due: Timestamp) -> Option<String> {
    if bindings
        .get("at")
        .and_then(Value::as_str)
        .and_then(timestamp)
        != Some(due)
    {
        return None;
    }
    bindings
        .get("note")?
        .as_str()
        .filter(|note| note.len() <= 4096)
        .map(str::to_owned)
}

fn agent_id(owner: Option<String>) -> Option<String> {
    owner.filter(|id| {
        !id.is_empty() && !crate::install::is_operator(id) && !id.starts_with("local:")
    })
}

fn classify_live(tx: &Transaction<'_>, reminders: &mut Reminders) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT r.run_id,r.flow_id,r.trigger_id,r.trigger,r.params_input,s.manifest,
                r.self_input,r.template_incarnation IS NOT NULL,f.owner
         FROM live_runs r LEFT JOIN run_snapshots s ON s.snapshot_id=r.snapshot_id
            AND s.flow_id=r.flow_id AND s.flow_version=r.flow_version
         LEFT JOIN flows f ON f.flow_id=r.flow_id
         WHERE r.trigger_kind='schedule'",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let run_id: String = row.get(0)?;
        let context = format!("pinned schedule of run {run_id}");
        let manifest: String = row
            .get::<_, Option<String>>(5)?
            .ok_or_else(|| evidence_error(&context, "missing snapshot manifest"))?;
        let manifest: Value = decode(&manifest, &context)?;
        let Some(at) = manifest_schedule(&manifest, &context)?.and_then(|spec| spec.at) else {
            continue;
        };
        let bound_name = at.strip_prefix("$params.");
        let pinned: Value;
        let (at, bindings) = if let Some(name) = bound_name {
            pinned = decode(&row.get::<_, String>(4)?, &context)?;
            let at = pinned.get(name).and_then(Value::as_str).ok_or_else(|| {
                evidence_error(
                    &context,
                    format_args!("missing or invalid binding for {name}"),
                )
            })?;
            (at, Some(&pinned))
        } else {
            (at.as_str(), None)
        };
        let at = timestamp(at).ok_or_else(|| evidence_error(&context, "invalid one-shot time"))?;
        let payload: Value = decode(&row.get::<_, String>(3)?, &context)?;
        let due = payload
            .get("due")
            .and_then(Value::as_str)
            .and_then(timestamp)
            .ok_or_else(|| evidence_error(&context, "invalid trigger due time"))?;
        // A fire left by an older version can be admitted under a newer
        // version's code. A pinned one-shot at a different time does not
        // establish that this run was a one-shot.
        if due != at {
            continue;
        }
        let flow_id: String = row.get(1)?;
        let trigger_id: String = row.get(2)?;
        require_trigger_id(&trigger_id, due, &context)?;
        let self_input: Option<Value> = serde_json::from_str(&row.get::<_, String>(6)?).ok();
        let owner = match self_input
            .as_ref()
            .and_then(|input| input["agent_id"].as_str())
        {
            Some(id) => Some(id.to_owned()),
            None => row.get(8)?,
        };
        // The current instance may be a different copy from the one that ran.
        // Only the pinned manifest and inputs can identify the run's note.
        let note = if bound_name == Some("at")
            && row.get::<_, bool>(7)?
            && is_reminder_template(manifest.get("id").and_then(Value::as_str))
        {
            bindings.and_then(|bindings| reminder_note(bindings, due))
        } else {
            None
        };
        reminders.insert(
            (flow_id.clone(), trigger_id.clone()),
            Reminder {
                flow_id,
                trigger_id,
                due_ms: due.as_millisecond(),
                outcome: ReminderOutcome::StartedUnknown,
                agent_id: agent_id(owner),
                note,
            },
        );
    }
    Ok(())
}

fn require_trigger_id(trigger_id: &str, due: Timestamp, context: &str) -> Result<()> {
    if trigger_id != fire_trigger_id(due) {
        return Err(evidence_error(
            context,
            "trigger id does not match the due time",
        ));
    }
    Ok(())
}

fn classify_planned(
    tx: &Transaction<'_>,
    restored_at_ms: i64,
    reminders: &mut Reminders,
) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT f.flow_id,p.trigger_id,p.due_ms,p.version,s.version=p.version,
            CASE WHEN s.version=p.version THEN s.spec
                 ELSE coalesce(v.manifest,c.manifest,i.manifest) END
         FROM schedule_fires p JOIN flows f ON f.flow_id=p.flow_id
         LEFT JOIN schedules s ON s.flow_id=p.flow_id
         LEFT JOIN package_versions v ON v.package=f.package AND v.version=p.version
         LEFT JOIN catalog_installs c ON c.package=f.package AND c.version=p.version
         LEFT JOIN installs i ON i.flow_id=p.flow_id AND i.version=p.version
         WHERE f.state='enabled' AND f.removed=0",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let Some(evidence) = row.get::<_, Option<String>>(5)? else {
            // A retired version can have no surviving manifest. Its fire is
            // treated as ordinary rather than using the current schedule.
            continue;
        };
        let version: i64 = row.get(3)?;
        let context = format!("planned schedule of {flow_id} version {version}");
        let same_version = row.get::<_, Option<bool>>(4)?.unwrap_or(false);
        let at = if same_version {
            decode_spec(decode(&evidence, &context)?, &context)?.at
        } else {
            manifest_schedule(&decode(&evidence, &context)?, &context)?.and_then(|spec| spec.at)
        };
        if let Some(at) = one_shot_at(at, !same_version, &context)? {
            let trigger_id: String = row.get(1)?;
            let due_ms: i64 = row.get(2)?;
            let due =
                Timestamp::from_millisecond(due_ms).map_err(|e| evidence_error(&context, e))?;
            require_trigger_id(&trigger_id, due, &context)?;
            add_waiting(tx, reminders, flow_id, trigger_id, &at, due, restored_at_ms)?;
        }
    }
    Ok(())
}

fn classify_active(
    tx: &Transaction<'_>,
    restored_at_ms: i64,
    reminders: &mut Reminders,
) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT s.flow_id,s.next_due_ms,s.spec FROM schedules s JOIN flows f USING(flow_id)
         WHERE s.state='active' AND s.next_due_ms IS NOT NULL AND f.state='enabled' AND f.removed=0",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let spec: String = row.get(2)?;
        let context = format!("active schedule of {flow_id}");
        let at = decode_spec(decode(&spec, &context)?, &context)?.at;
        if let Some(at) = one_shot_at(at, false, &context)? {
            let due_ms: i64 = row.get(1)?;
            let due =
                Timestamp::from_millisecond(due_ms).map_err(|e| evidence_error(&context, e))?;
            add_waiting(
                tx,
                reminders,
                flow_id,
                fire_trigger_id(due),
                &at,
                due,
                restored_at_ms,
            )?;
        }
    }
    Ok(())
}

fn add_waiting(
    tx: &Transaction<'_>,
    reminders: &mut Reminders,
    flow_id: String,
    trigger_id: String,
    at: &str,
    due: Timestamp,
    restored_at_ms: i64,
) -> Result<()> {
    let Entry::Vacant(entry) = reminders.entry((flow_id.clone(), trigger_id.clone())) else {
        return Ok(());
    };
    // Pinned live one-shots are already in the map. A different live run
    // with the same trigger also prevents claiming the occurrence had no start.
    let consumed: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2)
                 OR EXISTS(SELECT 1 FROM tombstones WHERE kind='trigger' AND key=?3)
                 OR EXISTS(SELECT 1 FROM run_history WHERE flow_id=?1 AND trigger_id=?2)
                 OR EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1 AND trigger_id=?2)",
        )?
        .query_row(
            params![flow_id, trigger_id, trigger_key(&flow_id, &trigger_id)],
            |r| r.get(0),
        )?;
    if !consumed {
        let (owner, package, bindings): (Option<String>, Option<String>, Option<String>) = tx
            .prepare_cached(
                "SELECT f.owner,f.package,t.params FROM flows f
                 LEFT JOIN template_instances t USING(flow_id) WHERE f.flow_id=?1",
            )?
            .query_row([&flow_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        // A planned fire can outlast the schedule version that created it.
        // Only copy a note if that schedule and the stored binding agree on the time.
        let note = if is_reminder_template(package.as_deref())
            && (at == "$params.at" || timestamp(at) == Some(due))
        {
            bindings
                .and_then(|text| serde_json::from_str(&text).ok())
                .and_then(|bindings| reminder_note(&bindings, due))
        } else {
            None
        };
        let due_ms = due.as_millisecond();
        entry.insert(Reminder {
            flow_id,
            trigger_id,
            due_ms,
            outcome: if due_ms <= restored_at_ms {
                ReminderOutcome::NotStarted
            } else {
                ReminderOutcome::Upcoming
            },
            agent_id: agent_id(owner),
            note,
        });
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{Store, clock::Clock, hooks::NoHooks, store::Durability};
    use rusqlite::{Connection, types::Value as SqlValue};
    use serde_json::json;
    use std::{path::PathBuf, sync::Arc};

    const RESTORED_AT: i64 = 10_000;
    const STORE_TIME: i64 = 77_777;
    const ORDINARY: &str = r#"{"interval":"1h"}"#;

    struct Fixture {
        root: PathBuf,
        store: Option<Store>,
    }

    impl Fixture {
        fn new(name: &str) -> Self {
            let root = crate::test_support::timestamp_scratch("restore-at-rest-stopped", name);
            let db = root.join("core.db");
            let run_log = root.join("run-log");
            let store = Arc::new(Store::open(&db, Durability::throwaway()).unwrap());
            crate::run_cutover::Migration::new(store.clone(), &run_log, Arc::new(NoHooks))
                .run()
                .unwrap();
            drop(store);
            if run_log.exists() {
                std::fs::remove_dir_all(run_log).unwrap();
            }
            let store = Store::open(&db, Durability::throwaway()).unwrap();
            store.set_clock(Clock::manual(STORE_TIME));
            Self {
                root,
                store: Some(store),
            }
        }

        fn store(&self) -> &Store {
            self.store.as_ref().unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            drop(self.store.take());
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }

    fn stamp(ms: i64) -> Timestamp {
        Timestamp::from_millisecond(ms).unwrap()
    }

    pub(in crate::restore_at_rest) fn one_shot(due_ms: i64) -> String {
        json!({"at": stamp(due_ms).to_string()}).to_string()
    }

    pub(in crate::restore_at_rest) fn manifest(spec: &str) -> String {
        json!({"trigger": {"schedule": serde_json::from_str::<Value>(spec).unwrap()}}).to_string()
    }

    pub(in crate::restore_at_rest) fn add_flow(
        tx: &Transaction<'_>,
        flow: &str,
        kind: &str,
        pause: Option<&str>,
        removed: bool,
    ) {
        let package = (kind != "own").then_some(flow);
        tx.execute(
            "INSERT INTO flows(flow_id,owner,state,approved_version,created_at,package,persona_id,
                 removed,removed_at,removed_by,disabled_by,disabled_reason,disabled_at,params)
             VALUES(?1,'agent-a',CASE WHEN ?2 IS NULL THEN 'enabled' ELSE 'disabled' END,2,1,?3,?4,
                 ?5,CASE WHEN ?5 THEN 90 END,CASE WHEN ?5 THEN 'agent-a' END,
                 ?2,CASE WHEN ?2 IS NOT NULL THEN 'prior reason' END,CASE WHEN ?2 IS NOT NULL THEN 99 END,
                 '{\"label\":\"keep\"}')",
            params![flow, pause, package, (kind == "persona").then_some("persona-a"), removed],
        )
        .unwrap();
        if kind == "catalog" {
            tx.execute(
                "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,event_seq)
                 VALUES(?1,?1,'agent-a','on',5,2,8)",
                [flow],
            )
            .unwrap();
        }
        if kind == "template" {
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version,seq)
                 VALUES(?1,'{\"when\":\"1970-01-01T00:00:20Z\"}','[]',75000,3,2,9)",
                [flow],
            )
            .unwrap();
        }
    }

    pub(in crate::restore_at_rest) fn schedule(
        tx: &Transaction<'_>,
        flow: &str,
        spec: &str,
        due_ms: Option<i64>,
        disabled: bool,
    ) {
        tx.execute(
            "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,last_fired_ms,updated_at)
             VALUES(?1,2,?2,?3,12,?4,10,75)",
            params![flow, spec, if disabled { "disabled" } else { "active" }, due_ms],
        )
        .unwrap();
    }

    pub(in crate::restore_at_rest) fn fire(
        tx: &Transaction<'_>,
        flow: &str,
        version: i64,
        due_ms: i64,
    ) {
        let due = stamp(due_ms);
        tx.execute(
            "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
             VALUES(?1,?2,?3,?4,?5,42)",
            params![
                flow,
                fire_trigger_id(due),
                version,
                due_ms,
                json!({"kind":"schedule", "due":due.to_string()}).to_string()
            ],
        )
        .unwrap();
    }

    pub(in crate::restore_at_rest) fn run(
        tx: &Transaction<'_>,
        flow: &str,
        due_ms: i64,
        manifest: &str,
        bindings: &str,
        live: bool,
    ) {
        let due = stamp(due_ms);
        let trigger = json!({"kind":"schedule", "due":due.to_string()}).to_string();
        let trigger_id = fire_trigger_id(due);
        let snapshot_id = tx
            .query_row(
                "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
                 VALUES(?1,1,zeroblob(32),'return 1;',?2) RETURNING snapshot_id",
                params![flow, manifest],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        if live {
            tx.execute(
                "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                    trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,
                    deadline_ms,self_input,params_input,grant_guards,end_instance)
                 VALUES(?1,?1,1,?2,?3,'schedule',?4,0,2000,?2,1,1,0,5000,'null',?5,'[]',0)",
                params![flow, snapshot_id, trigger_id, trigger, bindings],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
                 VALUES(?1,?2,0,?1,2000)",
                params![flow, trigger_id],
            )
            .unwrap();
        } else {
            tx.execute(
                "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                    trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,
                    tokens_charged,cost_microusd,broken,activation_count,script_started,phase,
                    deadline_exempt,history_lost,commit_seq)
                 VALUES(?1,?1,1,?2,?3,'schedule',?4,2000,?2,3000,'succeeded',0,'{}',0,0,0,0,1,1,'',0,0,0)",
                params![flow, snapshot_id, trigger_id, trigger],
            )
            .unwrap();
        }
    }

    type Snapshot = BTreeMap<String, Vec<BTreeMap<String, SqlValue>>>;

    fn snapshot(conn: &Connection) -> Result<Snapshot> {
        let tables = conn
            .prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        tables
            .into_iter()
            .map(|table| {
                let filter = if table == "meta" {
                    "WHERE key<>'commit_seq'"
                } else {
                    ""
                };
                let query = format!("SELECT * FROM \"{table}\" {filter}");
                let stmt = conn.prepare(&query)?;
                let count = stmt.column_count();
                let order = (1..=count)
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                let mut stmt = conn.prepare(&format!("{query} ORDER BY {order}"))?;
                let columns = stmt.column_names().map(str::to_owned).collect::<Vec<_>>();
                let rows = stmt
                    .query_map([], |r| {
                        columns
                            .iter()
                            .enumerate()
                            .map(|(i, key)| Ok((key.clone(), r.get(i)?)))
                            .collect()
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok((table, rows))
            })
            .collect()
    }

    #[test]
    fn holds_only_enabled_flows_stops_schedules_and_retires_waiting_receipts() {
        let f = Fixture::new("mixed-stops");
        let store = f.store();
        let mut held = Vec::new();
        store.write(|tx| {
            for kind in ["own", "package", "catalog", "persona", "template"] {
                for (suffix, pause, removed) in [
                    ("enabled", None, false),
                    ("person", Some("agent-a"), false),
                    ("operator", Some("operator:local"), false),
                    ("basal", Some("basal"), false),
                    ("restore-label", Some("operator:restore"), false),
                    ("removed", None, true),
                ] {
                    let flow = format!("{kind}-{suffix}");
                    add_flow(tx, &flow, kind, pause, removed);
                    schedule(tx, &flow, ORDINARY, Some(8_000), pause.is_some());
                    fire(tx, &flow, 2, 8_000);
                    if pause.is_none() && !removed {
                        held.push(flow);
                    }
                }
            }
            // Also clear a fire with no corresponding schedule at all.
            fire(tx, "no-schedule", 1, 5_000);
            tx.execute_batch(
                "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES
                    ('own-enabled','event','waiting','{\"x\":1}','backlog',7),
                    ('own-enabled','event','already-admitted','{\"x\":2}','admitted',8),
                    ('own-person','event','already-refused','{\"x\":3}','refused',9);
                 INSERT INTO trigger_inbox VALUES('own-enabled','already-admitted',0,'some-run',8);
                 INSERT INTO tombstones VALUES('trigger','older','old-run',3);
                 INSERT INTO schedule_dropped(flow_id,trigger_id,due_ms,payload,reason,at)
                    VALUES('own-enabled','earlier',1,'{}','rate_limited',2);
                 INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES('own-enabled','key','42',2,1);
                 INSERT INTO outbox(at,kind,flow_id,recipient,body)
                    VALUES(4,'flow.owner_notice','own-enabled','agent-a','{}');
                 INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
                    VALUES('template-enabled',9,'flow_instance_created','{}',4);
                 INSERT INTO flow_version_event_sequences VALUES('own-enabled',2,6);
                 INSERT INTO flow_version_event_outbox(flow_id,version,seq,body,retry_at)
                    VALUES('own-enabled',2,6,'{}',4);",
            )?;
            Ok(())
        }).unwrap();
        held.sort_unstable();
        let before = store.read(snapshot).unwrap();
        assert_eq!(before["flows"].len(), 30);
        assert_eq!(before["schedule_fires"].len(), 31);
        let injected = store.write::<()>(|tx| {
            stop_flows(tx, RESTORED_AT)?;
            assert_eq!(
                tx.query_row("SELECT count(*) FROM schedule_fires", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            Err(CoreError::Cut)
        });
        assert!(matches!(injected, Err(CoreError::Cut)));
        assert_eq!(store.read(snapshot).unwrap(), before);

        let after = store.write(|tx| stop_flows(tx, RESTORED_AT)).unwrap();
        assert_eq!(
            after,
            StoppedWork {
                held_flow_ids: held.clone(),
                schedules_stopped: 10,
                fires_cleared: 31,
                event_receipts_retired: 1,
            }
        );
        let mut expected = before;
        for flow in expected.get_mut("flows").unwrap() {
            if held
                .iter()
                .any(|id| flow["flow_id"] == SqlValue::Text(id.clone()))
            {
                flow.insert("state".into(), SqlValue::Text("disabled".into()));
                flow.insert(
                    "disabled_by".into(),
                    SqlValue::Text("operator:restore".into()),
                );
                flow.insert("disabled_reason".into(), SqlValue::Text("restored".into()));
                flow.insert("disabled_at".into(), SqlValue::Integer(RESTORED_AT));
            }
        }
        for schedule in expected.get_mut("schedules").unwrap() {
            if schedule["state"] == SqlValue::Text("active".into()) {
                schedule.insert("state".into(), SqlValue::Text("disabled".into()));
                schedule.insert("updated_at".into(), SqlValue::Integer(RESTORED_AT));
            }
        }
        expected.get_mut("schedule_fires").unwrap().clear();
        let receipt = expected
            .get_mut("event_receipts")
            .unwrap()
            .iter_mut()
            .find(|r| r["event_key"] == SqlValue::Text("waiting".into()))
            .unwrap();
        receipt.insert("state".into(), SqlValue::Text("refused".into()));
        assert_eq!(store.read(snapshot).unwrap(), expected);

        assert_eq!(
            store.write(|tx| stop_flows(tx, RESTORED_AT + 1)).unwrap(),
            StoppedWork::default()
        );
        assert_eq!(store.read(snapshot).unwrap(), expected);
    }

    #[test]
    fn stops_schedules_at_the_exact_raw_millisecond_time() {
        let f = Fixture::new("raw-milliseconds");
        f.store()
            .write(|tx| {
                add_flow(tx, "flow", "own", None, false);
                schedule(tx, "flow", ORDINARY, Some(10_000), false);
                fire(tx, "flow", 2, 9_000);
                assert_eq!(
                    stop_flows(tx, i64::MAX)?,
                    StoppedWork {
                        held_flow_ids: vec!["flow".into()],
                        schedules_stopped: 1,
                        fires_cleared: 1,
                        event_receipts_retired: 0,
                    }
                );
                Ok(())
            })
            .unwrap();
        f.store().read(|c| {
            assert_eq!(c.query_row(
                "SELECT f.disabled_at,s.updated_at,s.next_due_ms,s.spec,
                     (SELECT count(*) FROM schedule_fires) FROM flows f JOIN schedules s USING(flow_id)",
                [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?, (i64::MAX, i64::MAX, 10_000_i64, ORDINARY.to_owned(), 0_i64));
            Ok(())
        }).unwrap();
    }

    pub(in crate::restore_at_rest) fn reminder(
        flow: &str,
        due_ms: i64,
        outcome: ReminderOutcome,
    ) -> Reminder {
        Reminder {
            flow_id: flow.into(),
            trigger_id: fire_trigger_id(stamp(due_ms)),
            due_ms,
            outcome,
            agent_id: Some("agent-a".into()),
            note: None,
        }
    }

    #[test]
    fn classifies_one_shots_from_their_own_evidence() {
        use ReminderOutcome::{NotStarted, StartedUnknown, Upcoming};
        let f = Fixture::new("reminders");
        let store = f.store();
        let past = 8_000;
        let future = 20_000;
        let past_spec = one_shot(past);
        let past_manifest = manifest(&past_spec);
        let future_spec = one_shot(future);
        let future_manifest = manifest(&future_spec);
        let param_manifest = manifest(r#"{"at":"$params.when"}"#);
        store.write(|tx| {
            for (flow, kind, pause, removed) in [
                ("completed", "own", None, false),
                ("exhausted", "own", None, false),
                ("future", "own", None, false),
                ("inbox", "own", None, false),
                ("live-changed", "own", None, false),
                ("live-pinned-param", "template", None, false),
                ("live-wrong-due", "own", None, false),
                ("old-catalog", "catalog", None, false),
                ("old-missing", "package", None, false),
                ("old-ordinary", "package", None, false),
                ("old-own", "own", None, false),
                ("old-package", "package", None, false),
                ("ordinary", "own", None, false),
                ("ordinary-live", "own", None, false),
                ("past", "own", None, false),
                ("paused-live", "own", Some("agent-a"), false),
                ("planned", "own", None, false),
                ("removed", "own", None, true),
                ("stale-paused", "own", Some("agent-a"), false),
                ("tombstone", "own", None, false),
                ("unrelated-ended", "own", None, false),
            ] {
                add_flow(tx, flow, kind, pause, removed);
            }
            for flow in ["completed", "inbox", "live-wrong-due", "ordinary-live", "past", "removed", "stale-paused", "tombstone", "unrelated-ended"] {
                schedule(tx, flow, &past_spec, Some(past), flow == "stale-paused");
            }
            schedule(tx, "future", &future_spec, Some(future), false);
            schedule(tx, "exhausted", &past_spec, None, false);
            schedule(tx, "planned", &past_spec, None, false);
            schedule(tx, "live-changed", ORDINARY, Some(future), false);
            schedule(tx, "live-pinned-param", &future_spec, Some(future), false);
            schedule(tx, "paused-live", &past_spec, None, true);
            schedule(tx, "ordinary", ORDINARY, Some(past), false);
            for flow in ["planned", "removed", "stale-paused", "live-wrong-due"] {
                fire(tx, flow, 2, past);
            }
            // A retry can still be live when a tombstone names the first run.
            run(tx, "paused-live", past, &past_manifest, "null", true);
            tx.execute("INSERT INTO tombstones VALUES('trigger',?1,'first-run',3000)",
                [trigger_key("paused-live", &fire_trigger_id(stamp(past)))])?;
            run(tx, "live-changed", past, &past_manifest, "null", true);
            run(tx, "live-pinned-param", past, &param_manifest, r#"{"when":"1970-01-01T00:00:08Z"}"#, true);
            run(tx, "ordinary-live", past, &manifest(ORDINARY), "null", true);
            run(tx, "live-wrong-due", past, &future_manifest, "null", true);
            run(tx, "completed", past, &past_manifest, "null", false);
            run(tx, "unrelated-ended", 2_000, &manifest(ORDINARY), "null", false);
            tx.execute("INSERT INTO trigger_inbox VALUES('inbox',?1,0,'run-inbox',2000)",
                [fire_trigger_id(stamp(past))])?;
            tx.execute("INSERT INTO tombstones VALUES('trigger',?1,'run-pruned',3000)",
                [trigger_key("tombstone", &fire_trigger_id(stamp(past)))])?;

            for flow in ["old-catalog", "old-missing", "old-ordinary", "old-own", "old-package"] {
                schedule(tx, flow, ORDINARY, None, false);
                fire(tx, flow, 1, past);
            }
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES('old-own',1,zeroblob(32),?1,'return 1;','agent-a','validated',1)",
                [&past_manifest],
            )?;
            tx.execute(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES
                    ('old-package',1,'return 1;',?1,zeroblob(32),1),
                    ('old-ordinary',1,'return 1;',?2,zeroblob(32),1)",
                params![param_manifest, manifest(ORDINARY)],
            )?;
            tx.execute(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                     state_epoch,op_kinds,generation,installed)
                 VALUES('old-catalog',1,'item','inc',zeroblob(32),'return 1;',?1,1,'[]',1,0)",
                [&past_manifest],
            )?;
            Ok(())
        }).unwrap();

        let expected = vec![
            reminder("future", future, Upcoming),
            reminder("live-changed", past, StartedUnknown),
            reminder("live-pinned-param", past, StartedUnknown),
            reminder("live-pinned-param", future, Upcoming),
            reminder("old-catalog", past, NotStarted),
            reminder("old-own", past, NotStarted),
            reminder("old-package", past, NotStarted),
            reminder("past", past, NotStarted),
            reminder("paused-live", past, StartedUnknown),
            reminder("planned", past, NotStarted),
            reminder("unrelated-ended", past, NotStarted),
        ];
        let before = store.read(snapshot).unwrap();
        assert_eq!(
            store
                .write(|tx| classify_reminders(tx, RESTORED_AT))
                .unwrap(),
            expected
        );
        assert_eq!(store.read(snapshot).unwrap(), before);
        assert_eq!(
            store
                .write(|tx| {
                    let reminders = classify_reminders(tx, RESTORED_AT)?;
                    stop_flows(tx, RESTORED_AT)?;
                    Ok(reminders)
                })
                .unwrap(),
            expected
        );
        assert_eq!(
            store
                .write(|tx| classify_reminders(tx, RESTORED_AT))
                .unwrap(),
            vec![
                reminder("live-changed", past, StartedUnknown),
                reminder("live-pinned-param", past, StartedUnknown),
                reminder("paused-live", past, StartedUnknown),
            ]
        );
    }

    #[test]
    fn due_at_restore_is_not_started_and_listed_once() {
        let f = Fixture::new("exact-due");
        let reminders = f
            .store()
            .write(|tx| {
                add_flow(tx, "boundary", "own", None, false);
                schedule(
                    tx,
                    "boundary",
                    &one_shot(RESTORED_AT),
                    Some(RESTORED_AT),
                    false,
                );
                fire(tx, "boundary", 2, RESTORED_AT);
                classify_reminders(tx, RESTORED_AT)
            })
            .unwrap();
        assert_eq!(
            reminders,
            vec![reminder(
                "boundary",
                RESTORED_AT,
                ReminderOutcome::NotStarted
            )]
        );
    }

    #[test]
    fn corrupt_pinned_evidence_refuses_to_commit_a_partial_list() {
        let param_manifest = manifest(r#"{"at":"$params.when"}"#);
        for (case, pinned, binding) in [
            ("bad-manifest", "not json", "null"),
            ("bad-binding", param_manifest.as_str(), r#"{"when":8}"#),
            ("absent-binding", param_manifest.as_str(), "{}"),
        ] {
            let f = Fixture::new(case);
            let store = f.store();
            store
                .write(|tx| {
                    add_flow(tx, "valid", "own", None, false);
                    add_flow(tx, "corrupt", "own", Some("agent-a"), false);
                    let spec = one_shot(8_000);
                    run(tx, "valid", 8_000, &manifest(&spec), "null", true);
                    run(tx, "corrupt", 8_000, pinned, binding, true);
                    schedule(tx, "valid", &spec, None, false);
                    Ok(())
                })
                .unwrap();
            let before = store.read(snapshot).unwrap();
            let error = store
                .write(|tx| {
                    classify_reminders(tx, RESTORED_AT)?;
                    stop_flows(tx, RESTORED_AT)
                })
                .unwrap_err();
            assert!(
                matches!(error, CoreError::Corrupt(detail) if detail.contains("pinned schedule of run corrupt"))
            );
            assert_eq!(store.read(snapshot).unwrap(), before);
        }
    }
}
