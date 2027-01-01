//! Offline preparation of a staged copy of a Basal store before it is placed
//! back into service after a backup or a move to another computer.
//!
//! The API in this module works on a dedicated, already-opened staged
//! [`crate::Store`] that the caller opened with current migrations and no run
//! log. It is only for a newly staged database and has no authority to open a
//! live module data directory. It never consults a run log or an old run actor,
//! connects no host, starts no worker, and exposes no RPC, command or hook.
//!
//! **Precondition for the caller before placement:** before the first normal
//! open of the placed copy, the run-log directory for that store must be absent
//! or moved aside. This applies on either the original or a replacement
//! computer. Preparation keeps the store id and log epoch. The first held
//! serving open refuses an existing run log and assigns a new store id;
//! ordinary flow recovery cannot open a prepared copy.
//!
//! **After any error, do not place the copy.** An error before commit rolls
//! back the entire pass, but the store can report an error after commit. Either
//! discard the copy or reopen it and call [`prepare`] with the same inputs. If
//! the pass committed, the retry returns the saved summary without writing.
//!
//! This pass leaves pending deliveries in place. Serving a held store requires
//! the held startup and delivery paths, not ordinary recovery or senders.

pub(crate) mod binding;
pub(crate) mod catalog;
pub(crate) mod customs;
mod detach;
pub(crate) mod event_floor;
mod finish;
pub(crate) mod home_wait;
mod interrupted;
mod moved;
mod positions;
mod programs;
mod queues;
mod rearm;
pub(crate) use rearm::end_reminder_before_floor;
mod replacement;
mod retire_requests;
pub mod review;
mod serving;
mod stopped;
pub mod undo;
mod watermark;

#[cfg(test)]
mod barriers;
#[cfg(test)]
mod binding_tests;
#[cfg(test)]
mod move_tests;
#[cfg(test)]
mod origin_tests;
#[cfg(test)]
pub(crate) mod programs_tests;
#[cfg(test)]
mod review_tests;
#[cfg(test)]
mod serving_tests;

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use self::binding::Evidence;
use crate::{CoreError, Result, Store};

pub use crate::secret_install_wait::restored_resume_tracks_keys;
pub(crate) use binding::load_binding;
pub use binding::{PlacementIdentity, released_receipt, staged_placement_identity};
pub use customs::RestoredCustomOrigin;
pub use customs::resume::{RestoredResumeTarget, ValidatedRestoredResume};
pub use finish::{FinishDecision, FinishOutcome, finish};
pub use home_wait::refresh::{HomeWaitPosition, HomeWaitRefresh};
pub use programs::ReleaseChoice;
pub use programs::release::{PendingTask, confirm_pending_task, pending_tasks};
pub(crate) use serving::validate_serving;
pub use stopped::{Reminder, ReminderOutcome};

/// Stored actor for automations held off when a backup is restored.
pub const RESTORE_HOLD: &str = stopped::RESTORE_HOLD;
const MARKER_KEY: &str = "restore.at_rest";
const MARKER_VERSION: u32 = 1;

/// Identifies this restore and supplies its two timestamps in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inputs<'a> {
    pub run_id: &'a str,
    /// True on the original computer and false on a replacement.
    pub this_computer: bool,
    /// The only clock used for classification and row changes.
    pub restored_at_ms: i64,
    /// Recorded for the caller; it may come from a different clock.
    pub read_at_ms: i64,
}

/// The summary saved in the staged store for future startup checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub version: u32,
    pub run_id: String,
    pub this_computer: bool,
    pub restored_at_ms: i64,
    pub read_at_ms: i64,
    pub replacement_checks_pending: bool,
    pub counts: Counts,
    pub held_flow_ids: Vec<String>,
    pub reminders: Vec<Reminder>,
    pub old_rows_through: OldRowsThrough,
    pub restored_programs_count: u64,
    pub restored_programs_digest: String,
}

impl Summary {
    /// What the person should review. These counts overlap: a paused
    /// automation can also have a reminder in the backup. A missing start
    /// says nothing about delivery on the source computer after the backup.
    pub fn todo(&self) -> Vec<cortexkit_causes::Cause> {
        use cortexkit_causes::{Cause, Value};

        let mut due = 0;
        let mut unfinished = 0;
        for reminder in &self.reminders {
            match reminder.outcome {
                ReminderOutcome::NotStarted => due += 1,
                ReminderOutcome::StartedUnknown => unfinished += 1,
                ReminderOutcome::Upcoming => {}
            }
        }
        [
            (
                "restore_automations_paused",
                "settings",
                self.held_flow_ids.len(),
            ),
            ("restore_reminders_due", "other", due),
            ("restore_reminders_unfinished", "other", unfinished),
        ]
        .into_iter()
        .filter(|&(_, _, count)| count != 0)
        .map(|(code, group, count)| {
            Cause::new(code, group).with_value("count", Value::Integer(count as u64))
        })
        .collect()
    }
}

/// Counts for this pass. Existing pauses and removals are counted separately
/// from transitions. Reminder counts include entries carried forward.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub flows_held: usize,
    pub flows_still_held: usize,
    pub flows_already_paused: usize,
    pub flows_removed: usize,
    pub schedules_stopped: usize,
    pub fires_cleared: usize,
    pub event_receipts_retired: usize,
    pub runs_closed: usize,
    pub obligations_unknown: usize,
    pub programs_interrupted: usize,
    pub program_calls_cancelled: usize,
    pub program_calls_unknown: usize,
    pub reminders_not_started: usize,
    pub reminders_started_unknown: usize,
    pub reminders_upcoming: usize,
}

/// Positions reserved for copied rows, including deliveries already pruned.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OldRowsThrough {
    pub outbox: u64,
    pub codemode_late_results: u64,
    pub flow_version_event_outbox: u64,
    pub template_event_outbox: BTreeMap<String, u64>,
}

/// Prepares a dedicated, already-opened staged store. See the [module
/// documentation](self) for placement and error recovery preconditions.
pub fn prepare(store: &Store, inputs: Inputs<'_>) -> Result<Summary> {
    validate(inputs)?;
    // A repeat must not publish an older cached hold after a newer preparation
    // has committed on the same handle.
    let _preparation = store.restore_preparation.lock().unwrap();
    // A repeat needs only a read, not even an empty write transaction.
    if let Some(summary) = store.read(|conn| {
        let tx = conn.unchecked_transaction()?;
        let evidence = load_binding(&tx)?;
        catalog::Preparation::read(&tx, &evidence)?;
        let summary = evidence.repeat(inputs)?.cloned();
        tx.commit()?;
        Ok(summary)
    })? {
        store.cache_restore_summary(&summary);
        return Ok(summary);
    }
    store.write_after_commit(
        |tx| {
            // Check the binding again in the snapshot used for carry-forward.
            let evidence = load_binding(tx)?;
            let catalog = catalog::Preparation::read(tx, &evidence)?;
            match evidence.repeat(inputs)? {
                Some(summary) => Ok(summary.clone()),
                None => prepare_in_tx(tx, inputs, evidence, catalog),
            }
        },
        |summary| store.cache_restore_summary(summary),
    )
}

fn validate(inputs: Inputs<'_>) -> Result<()> {
    if inputs.run_id.is_empty() || inputs.restored_at_ms < 0 || inputs.read_at_ms < 0 {
        return Err(CoreError::Invalid(
            "restore requires a non-empty run id and non-negative times".into(),
        ));
    }
    Ok(())
}

impl Summary {
    fn inputs(&self) -> Inputs<'_> {
        Inputs {
            run_id: &self.run_id,
            this_computer: self.this_computer,
            restored_at_ms: self.restored_at_ms,
            read_at_ms: self.read_at_ms,
        }
    }
}

impl Evidence {
    fn repeat(&self, inputs: Inputs<'_>) -> Result<Option<&Summary>> {
        match self {
            Self::Released(record) if record.run_id == inputs.run_id => Err(CoreError::Invalid(
                "restore run id was already released".into(),
            )),
            Self::Held(binding) if binding.summary.run_id == inputs.run_id => {
                if binding.summary.inputs() != inputs {
                    return Err(CoreError::Invalid(
                        "restore run id was already used with different inputs".into(),
                    ));
                }
                Ok(Some(&binding.summary))
            }
            _ => Ok(None),
        }
    }
}

/// Fonsos and Projects won't resume a move found in a backup. A freeze can
/// predate its first checkpoint. Keep an aborted checkpoint even then, so a
/// delayed request can't resume the move or get a cached success. A completed
/// move or archive still determines whose copy this is.
fn end_unfinished_moves(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM agent_move_replies WHERE cut_id IN
             (SELECT cut_id FROM agent_move_cuts WHERE step IN ('prepared','exported','imported'))",
        [],
    )?;
    tx.execute(
        "INSERT INTO agent_move_cuts(cut_id,agent_id,side,step,refs,updated_at)
         SELECT cut_id,agent_id,'source','aborted',
                json_array(json_object('ref_kind','agent','ref',agent_id)),?1
         FROM agent_move_holds h WHERE kind='frozen' AND NOT EXISTS
             (SELECT 1 FROM agent_move_cuts c WHERE c.cut_id=h.cut_id)",
        [now],
    )?;
    tx.execute(
        "UPDATE agent_move_cuts SET step='aborted',updated_at=?1,session_ref=NULL,
                end_offset=NULL,digest=NULL,fingerprint=NULL,dropped=NULL
         WHERE step IN ('prepared','exported','imported')",
        [now],
    )?;
    // Ordinary abort reconciles the Catalog and can ask for new approvals.
    // The restored copy must stay quiet until its owner's review instead.
    tx.execute("DELETE FROM agent_move_holds WHERE kind='frozen'", [])?;
    Ok(())
}

/// The first open that serves requests after a restore assigns a fresh store
/// ID for new notices. This is not a permission check: it reads only metadata
/// so that earlier schemas can still record ownership during migration.
pub(crate) fn notice_store_id(tx: &Transaction<'_>) -> Result<Option<String>> {
    Ok(tx
        .prepare_cached(
            "SELECT (SELECT value FROM meta WHERE key='store_id') FROM meta WHERE key=?1",
        )?
        .query_row([programs::KEY], |row| row.get(0))
        .optional()?)
}

pub(crate) fn is_restored(tx: &rusqlite::Connection) -> Result<bool> {
    let restored = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM meta WHERE key=?1)",
        [programs::KEY],
        |row| row.get::<_, bool>(0),
    )?;
    if !restored {
        binding::check_pristine(tx)?;
    }
    Ok(restored)
}

fn prepare_in_tx(
    tx: &Transaction<'_>,
    inputs: Inputs<'_>,
    evidence: Evidence,
    catalog: catalog::Preparation,
) -> Result<Summary> {
    tx.execute("DELETE FROM local_install_ids", [])?;
    // The source owns the accepted position. A null position resumes there
    // without reusing the backup's batch or replaying old mail.
    crate::mail_notices::clear_copied_in_tx(tx)?;
    let (earlier, released_floors) = match evidence {
        Evidence::Pristine => (None, None),
        Evidence::Held(binding) => (Some(binding), None),
        Evidence::Released(record) => (
            None,
            Some(OldRowsThrough {
                codemode_late_results: record.codemode_late_results,
                ..OldRowsThrough::default()
            }),
        ),
    };
    let restored_at_ms = inputs.restored_at_ms;
    replacement::convert_donor_stops(tx, restored_at_ms)?;
    end_unfinished_moves(tx, restored_at_ms)?;
    home_wait::clear_all_in_tx(tx)?;
    crate::agent_move::restored_use::rebuild_in_tx(tx)?;
    let classified = stopped::classify_reminders(tx, restored_at_ms)?;
    let flows = PausedFlows::read(tx)?;
    let prior_floors = earlier
        .as_ref()
        .map(|binding| &binding.summary.old_rows_through)
        .or(released_floors.as_ref());
    let old_rows_through = positions::reserve(tx, prior_floors)?;
    queues::quarantine_revocations(tx, old_rows_through.outbox, restored_at_ms)?;
    undo::tracking::prepare_in_tx(tx, inputs.run_id, restored_at_ms)?;
    let (restored_programs_count, restored_programs_digest) = programs::exclude_programs(tx)?;
    let replacement_checks_pending = !inputs.this_computer
        || earlier
            .as_ref()
            .is_some_and(|binding| binding.summary.replacement_checks_pending);
    if !inputs.this_computer {
        // The service keeps this computer's settings. Older stores also hold
        // defaults imported from Agent Coordination, including allowed websites.
        // A missing setting here must not grant access from the backup.
        tx.execute(
            "DELETE FROM meta WHERE key=?1",
            [crate::install_policy::IMPORTED_INSTALL_SETTINGS_KEY],
        )?;
    }

    let mut held = BTreeSet::new();
    let mut reminders = BTreeMap::new();
    let mut end_facts = Vec::new();
    let mut cutoff = None;
    if let Some(earlier) = earlier {
        let previous_cutoff = earlier.watermark.effective_cutoff(&earlier.summary);
        held.extend(earlier.summary.held_flow_ids.into_iter().filter(|id| {
            flows
                .disabled
                .get(id)
                .is_some_and(|owner| owner == stopped::RESTORE_HOLD)
        }));
        for mut reminder in earlier.summary.reminders {
            if flows.disabled.contains_key(&reminder.flow_id) {
                if reminder.outcome == ReminderOutcome::Upcoming
                    && reminder.due_ms <= restored_at_ms.max(previous_cutoff)
                {
                    reminder.outcome = ReminderOutcome::NotStarted;
                }
                reminders.insert(reminder_key(&reminder), reminder);
            }
        }
        // Keep the original template ends for carried flows, including the
        // absence of an instance. Only newly held flows read current rows.
        end_facts.extend(
            earlier
                .watermark
                .end_facts()
                .iter()
                .filter(|fact| held.contains(&fact.flow_id))
                .cloned(),
        );
        // Carried reminders now record their settled outcomes. Only a carried
        // end can still need a cutoff above the new restore time.
        cutoff = end_facts
            .iter()
            .filter_map(|fact| fact.end_ms)
            .filter(|&end| restored_at_ms < end && end <= previous_cutoff)
            .max();
    }
    for reminder in classified {
        merge_classified(&mut reminders, reminder);
    }

    let stopped = stopped::stop_flows(tx, restored_at_ms)?;
    let interrupted = interrupted::settle_interrupted(tx, restored_at_ms)?;
    let mut counts = Counts {
        flows_held: stopped.held_flow_ids.len(),
        flows_still_held: held.len(),
        flows_already_paused: flows.disabled.len() - held.len(),
        flows_removed: flows.removed,
        schedules_stopped: stopped.schedules_stopped,
        fires_cleared: stopped.fires_cleared,
        event_receipts_retired: stopped.event_receipts_retired,
        runs_closed: interrupted.runs_closed,
        obligations_unknown: interrupted.obligations_unknown,
        programs_interrupted: interrupted.programs_interrupted,
        program_calls_cancelled: interrupted.program_calls_cancelled,
        program_calls_unknown: interrupted.program_calls_unknown,
        ..Counts::default()
    };
    for reminder in reminders.values() {
        match reminder.outcome {
            ReminderOutcome::NotStarted => counts.reminders_not_started += 1,
            ReminderOutcome::StartedUnknown => counts.reminders_started_unknown += 1,
            ReminderOutcome::Upcoming => counts.reminders_upcoming += 1,
        }
    }
    end_facts.extend(watermark::capture_end_facts(tx, &stopped.held_flow_ids)?);
    held.extend(stopped.held_flow_ids);
    let summary = Summary {
        version: MARKER_VERSION,
        run_id: inputs.run_id.into(),
        this_computer: inputs.this_computer,
        restored_at_ms,
        read_at_ms: inputs.read_at_ms,
        replacement_checks_pending,
        counts,
        held_flow_ids: held.into_iter().collect(),
        reminders: reminders.into_values().collect(),
        old_rows_through,
        restored_programs_count,
        restored_programs_digest,
    };
    binding::save_prepared(tx, &summary, end_facts, cutoff)?;
    undo::use_mark::prepare_in_tx(tx, inputs.run_id, restored_at_ms)?;
    catalog.save(tx, inputs.run_id)?;
    Ok(summary)
}

fn reminder_key(reminder: &Reminder) -> (String, String) {
    (reminder.flow_id.clone(), reminder.trigger_id.clone())
}

fn merge_classified(reminders: &mut BTreeMap<(String, String), Reminder>, reminder: Reminder) {
    let key = reminder_key(&reminder);
    // A live run can establish a start where the earlier copy had none.
    // Otherwise keep the carried record intact, including missing fields.
    if reminders.get(&key).is_none_or(|carried| {
        carried.outcome != ReminderOutcome::StartedUnknown
            && reminder.outcome == ReminderOutcome::StartedUnknown
    }) {
        reminders.insert(key, reminder);
    }
}

struct PausedFlows {
    disabled: BTreeMap<String, String>,
    removed: usize,
}

impl PausedFlows {
    fn read(tx: &Transaction<'_>) -> Result<Self> {
        let mut stmt = tx.prepare(
            "SELECT flow_id, disabled_by, removed FROM flows WHERE state='disabled' OR removed!=0",
        )?;
        let mut rows = stmt.query([])?;
        let mut disabled = BTreeMap::new();
        let mut removed = 0;
        while let Some(row) = rows.next()? {
            if row.get::<_, bool>(2)? {
                removed += 1;
            } else {
                disabled.insert(row.get(0)?, row.get(1)?);
            }
        }
        Ok(Self { disabled, removed })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use interrupted::tests::{Fixture, dump_entire_store, rich_fixture};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use stopped::tests::{add_flow, fire, manifest, one_shot, reminder, run, schedule};

    const INPUTS: Inputs<'static> = Inputs {
        run_id: "restore-one",
        this_computer: false,
        restored_at_ms: 10_000,
        read_at_ms: 20_000,
    };

    fn marker(store: &Store) -> Value {
        store
            .read(|c| {
                let text: String = c.query_row(
                    "SELECT value FROM meta WHERE key='restore.at_rest'",
                    [],
                    |r| r.get(0),
                )?;
                Ok(serde_json::from_str(&text).unwrap())
            })
            .unwrap()
    }

    fn persistent_rows(store: &Store) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
        dump_entire_store(store)
            .into_iter()
            .filter(|(table, _)| table != "cortexkit_fence")
            .collect()
    }

    fn reminder_params(due_ms: i64, note: impl Into<Value>) -> Value {
        let mut bindings: Value = serde_json::from_str(&one_shot(due_ms)).unwrap();
        bindings["note"] = note.into();
        bindings["other"] = json!("not reminder evidence");
        bindings
    }

    fn bind_reminder(
        tx: &Transaction<'_>,
        flow: &str,
        template: &str,
        bindings: &Value,
    ) -> Result<()> {
        tx.execute(
            "UPDATE flows SET package=?2 WHERE flow_id=?1",
            rusqlite::params![flow, template],
        )?;
        tx.execute(
            "UPDATE template_instances SET params=?2 WHERE flow_id=?1",
            rusqlite::params![flow, bindings.to_string()],
        )?;
        Ok(())
    }

    fn reminder_manifest(template: &str) -> String {
        json!({"id": template, "trigger": {"schedule":{"at":"$params.at"}}}).to_string()
    }

    fn pinned_reminder(
        tx: &Transaction<'_>,
        flow: &str,
        due_ms: i64,
        template: &str,
        bindings: &Value,
        agent: &Value,
    ) -> Result<()> {
        run(
            tx,
            flow,
            due_ms,
            &reminder_manifest(template),
            &bindings.to_string(),
            true,
        );
        tx.execute(
            "UPDATE live_runs SET self_input=?2, template_incarnation=1 WHERE run_id=?1",
            rusqlite::params![flow, agent.to_string()],
        )?;
        Ok(())
    }

    fn reminder_record(summary: &Summary, flow: &str) -> Value {
        serde_json::to_value(
            summary
                .reminders
                .iter()
                .find(|r| r.flow_id == flow)
                .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn prepare_keeps_only_exact_bound_reminder_notes() {
        let mut f = Fixture::new("reminder-notes");
        let past = 8_000;
        let future = 12_000;
        let pinned = "  Grüße 🌱\n見てね  ";
        let limit = "é".repeat(2048);
        f.store().write(|tx| {
            for (flow, template, due, bindings) in [
                ("active", "cortexkit--flow-remind-at", future, reminder_params(future, &*limit)),
                ("too-long", "remind-at", past, reminder_params(past, format!("{limit}x"))),
                ("not-text", "remind-at", past, reminder_params(past, json!({"text":"secret"}))),
                ("wrong-time", "remind-at", past, reminder_params(past + 1, "not this occurrence")),
                ("unrelated", "another-template", past, reminder_params(past, "not a reminder template")),
            ] {
                add_flow(tx, flow, "template", None, false);
                bind_reminder(tx, flow, template, &bindings)?;
                schedule(tx, flow, &one_shot(due), Some(due), false);
            }
            add_flow(tx, "planned", "template", None, false);
            bind_reminder(tx, "planned", "remind-at", &reminder_params(past, "from the queued copy"))?;
            tx.execute(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES('remind-at',1,'return 1;',?1,zeroblob(32),1)",
                [reminder_manifest("remind-at")],
            )?;
            schedule(tx, "planned", r#"{"interval":"1h"}"#, None, false);
            fire(tx, "planned", 1, past);
            add_flow(tx, "plain", "own", None, false);
            schedule(tx, "plain", &one_shot(past), Some(past), false);
            add_flow(tx, "no-instance", "package", None, false);
            tx.execute("UPDATE flows SET package='remind-at' WHERE flow_id='no-instance'", [])?;
            schedule(tx, "no-instance", &one_shot(past), Some(past), false);
            tx.execute(
                "UPDATE flows SET owner=CASE flow_id WHEN 'plain' THEN 'operator' ELSE NULL END,
                    params=?1 WHERE flow_id IN ('plain','no-instance')",
                [reminder_params(past, "not a template binding").to_string()],
            )?;
            for flow in ["interrupted", "paused-waiting", "missing-pinned-note"] {
                add_flow(tx, flow, "template", Some("operator:person"), false);
                bind_reminder(tx, flow, "cortexkit--flow-remind-at", &reminder_params(past, "current note"))?;
                schedule(tx, flow, &one_shot(past), Some(past), true);
                fire(tx, flow, 2, past);
            }
            pinned_reminder(tx, "interrupted", past, "remind-at", &reminder_params(past, pinned), &json!({"agent_id":"pinned-agent"}))?;
            pinned_reminder(tx, "missing-pinned-note", past, "remind-at", &json!({"at":"1970-01-01T00:00:08Z"}), &Value::Null)?;
            Ok(())
        }).unwrap();

        let summary = prepare(f.store(), INPUTS).unwrap();
        let interrupted = reminder_record(&summary, "interrupted");
        assert_eq!(
            interrupted,
            json!({
                "flow_id":"interrupted", "trigger_id":"schedule:1970-01-01T00:00:08Z",
                "due_ms":8000, "outcome":"started_unknown", "agent_id":"pinned-agent", "note":pinned
            })
        );
        assert_eq!(reminder_record(&summary, "active")["note"], limit);
        let planned = reminder_record(&summary, "planned");
        assert_eq!(planned["note"], "from the queued copy");
        assert_eq!(planned["agent_id"], "agent-a");
        for flow in [
            "wrong-time",
            "too-long",
            "not-text",
            "unrelated",
            "plain",
            "no-instance",
            "missing-pinned-note",
        ] {
            assert!(
                reminder_record(&summary, flow).get("note").is_none(),
                "{flow}"
            );
        }
        assert!(reminder_record(&summary, "plain").get("agent_id").is_none());
        assert!(
            reminder_record(&summary, "no-instance")
                .get("agent_id")
                .is_none()
        );
        assert_eq!(
            reminder_record(&summary, "missing-pinned-note")["agent_id"],
            "agent-a"
        );
        assert!(
            !summary
                .reminders
                .iter()
                .any(|r| r.flow_id == "paused-waiting")
        );
        assert_eq!(
            serde_json::to_value(summary.todo()).unwrap(),
            json!([
                {"code":"restore_automations_paused","group":"settings","values":{"count":8}},
                {"code":"restore_reminders_due","group":"other","values":{"count":7}},
                {"code":"restore_reminders_unfinished","group":"other","values":{"count":2}}
            ])
        );
        assert_eq!(
            marker(f.store())["reminders"],
            serde_json::to_value(&summary.reminders).unwrap()
        );
        f.reopen(88_000);
        assert_eq!(prepare(f.store(), INPUTS).unwrap(), summary);
    }

    #[test]
    fn carried_waiting_reminder_wins_over_later_waiting_evidence() {
        let earlier = reminder("waiting", 8_000, ReminderOutcome::NotStarted);
        let later = Reminder {
            note: Some("a later note".into()),
            agent_id: Some("later-agent".into()),
            ..earlier.clone()
        };
        let key = reminder_key(&earlier);
        let mut reminders = BTreeMap::from([(key.clone(), earlier.clone())]);
        merge_classified(&mut reminders, later);
        assert_eq!(reminders[&key], earlier);
    }

    #[test]
    fn chained_restore_preserves_settled_reminder_evidence() {
        let mut f = Fixture::new("reminder-chain");
        let due = 12_000;
        let template = "cortexkit--flow-remind-at";
        let original = reminder_params(due, "from the first backup");
        f.store()
            .write(|tx| {
                for flow in ["carry", "reclassified", "settled"] {
                    add_flow(tx, flow, "template", None, false);
                    bind_reminder(tx, flow, template, &original)?;
                    schedule(tx, flow, &one_shot(due), Some(due), false);
                }
                pinned_reminder(
                    tx,
                    "settled",
                    due,
                    template,
                    &original,
                    &json!({"agent_id":"first-agent"}),
                )?;
                Ok(())
            })
            .unwrap();
        let first = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(first.counts.reminders_upcoming, 2);
        assert_eq!(first.counts.runs_closed, 1);
        f.reopen(88_000);

        let later = reminder_params(due, "from the later instance");
        f.store().write(|tx| {
            for flow in ["carry", "reclassified", "settled"] {
                bind_reminder(tx, flow, template, &later)?;
            }
            tx.execute_batch(
                "UPDATE flows SET owner='later-agent' WHERE flow_id IN ('carry','settled');
                 UPDATE flows SET owner=NULL WHERE flow_id='reclassified';",
            )?;
            // A retry can have pinned a later incarnation for the same trigger.
            tx.execute(
                "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                    trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,
                    deadline_ms,self_input,params_input,grant_guards,template_incarnation,end_instance)
                 SELECT 'retry',flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                    trigger,1,20000,admit_seq+1,1,1,0,5000,'{\"agent_id\":\"later-agent\"}',?1,'[]',2,0
                 FROM run_history WHERE run_id='settled'",
                [later.to_string()],
            )?;
            pinned_reminder(tx, "reclassified", due, template, &one_shot(due).parse().unwrap(), &Value::Null)?;
            Ok(())
        }).unwrap();

        let second = prepare(
            f.store(),
            Inputs {
                run_id: "another-restore",
                restored_at_ms: due,
                ..INPUTS
            },
        )
        .unwrap();
        assert_eq!(second.held_flow_ids, ["carry", "reclassified", "settled"]);
        assert!(second.replacement_checks_pending);
        assert_eq!(
            reminder_record(&second, "settled"),
            reminder_record(&first, "settled")
        );
        let mut carried = reminder_record(&first, "carry");
        carried["outcome"] = json!("not_started");
        assert_eq!(reminder_record(&second, "carry"), carried);
        let reclassified = reminder_record(&second, "reclassified");
        assert_eq!(reclassified["outcome"], "started_unknown");
        assert!(reclassified.get("note").is_none());
        assert!(reclassified.get("agent_id").is_none());
        assert_eq!(second.counts.runs_closed, 2);
        assert_eq!(
            marker(f.store())["reminders"],
            serde_json::to_value(&second.reminders).unwrap()
        );
        let work: (i64, i64, i64, i64, i64) = f
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT (SELECT count(*) FROM live_runs), (SELECT count(*) FROM schedule_fires),
                         (SELECT count(*) FROM outbox), (SELECT count(*) FROM template_event_outbox),
                         (SELECT count(*) FROM tombstones WHERE kind='trigger')",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?)
            })
            .unwrap();
        assert_eq!(work, (0, 0, 0, 0, 2));
        assert!(
            matches!(f.store().restore_hold(), crate::RestoreHold::Held(summary) if *summary == second)
        );
    }

    #[test]
    fn missing_marker_runs_the_full_pass() {
        let mut f = rich_fixture("composition-full");
        let identity = f.store().store_id().to_owned();
        f.store().write(|tx| {
            for (flow, kind, pause, removed) in [
                ("a-past", "own", None, false),
                ("b-exact", "package", None, false),
                ("c-future", "catalog", None, false),
                ("d-person", "persona", Some("operator:person"), false),
                ("e-basal", "own", Some("basal:permission"), false),
                ("f-unlisted", "own", Some(stopped::RESTORE_HOLD), false),
                ("g-removed", "own", Some(stopped::RESTORE_HOLD), true),
            ] {
                add_flow(tx, flow, kind, pause, removed);
            }
            schedule(tx, "a-past", &one_shot(8_000), Some(8_000), false);
            schedule(tx, "b-exact", &one_shot(10_000), Some(10_000), false);
            schedule(tx, "c-future", &one_shot(12_000), Some(12_000), false);
            schedule(tx, "d-person", &one_shot(7_000), Some(7_000), true);
            fire(tx, "b-exact", 2, 10_000);
            run(tx, "d-person", 6_000, &manifest(&one_shot(6_000)), "{}", true);
            tx.execute_batch(
                "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                 VALUES('a-past','test','waiting','{}','backlog',7);
                 INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at) VALUES
                    ('flow-tpl',2,'flow_instance_created','{}',1),('flow-tpl',9,'flow_instance_extended','{}',1);
                 INSERT INTO flow_version_event_outbox(position,flow_id,version,seq,body,retry_at,published_at)
                 VALUES(17,'a-past',2,3,'{}',1,5);",
            )?;
            Ok(())
        }).unwrap();
        let writes = f.store().write_transactions_for_test();
        let summary = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(f.store().write_transactions_for_test(), writes + 1);
        assert_eq!(
            serde_json::to_value(summary.todo()).unwrap(),
            json!([
                {"code":"restore_automations_paused","group":"settings","values":{"count":8}},
                {"code":"restore_reminders_due","group":"other","values":{"count":2}},
                {"code":"restore_reminders_unfinished","group":"other","values":{"count":1}}
            ])
        );
        assert_eq!(
            summary.counts,
            Counts {
                flows_held: 8,
                flows_still_held: 0,
                flows_already_paused: 3,
                flows_removed: 1,
                schedules_stopped: 3,
                fires_cleared: 1,
                event_receipts_retired: 1,
                runs_closed: 5,
                obligations_unknown: 7,
                programs_interrupted: 2,
                program_calls_cancelled: 1,
                program_calls_unknown: 2,
                reminders_not_started: 2,
                reminders_started_unknown: 1,
                reminders_upcoming: 1,
            }
        );
        assert_eq!(
            summary.held_flow_ids,
            [
                "a-past",
                "b-exact",
                "c-future",
                "flow-ended",
                "flow-later",
                "flow-live",
                "flow-retry",
                "flow-tpl"
            ]
        );
        assert_eq!(
            summary.reminders,
            [
                reminder("a-past", 8_000, ReminderOutcome::NotStarted),
                reminder("b-exact", 10_000, ReminderOutcome::NotStarted),
                reminder("c-future", 12_000, ReminderOutcome::Upcoming),
                reminder("d-person", 6_000, ReminderOutcome::StartedUnknown),
            ]
        );
        assert_eq!(
            summary.old_rows_through,
            OldRowsThrough {
                outbox: 3,
                codemode_late_results: 1,
                flow_version_event_outbox: 17,
                template_event_outbox: BTreeMap::from([("flow-tpl".into(), 9)]),
            }
        );
        assert_eq!(
            marker(f.store()),
            json!({
                "version": 1, "run_id": "restore-one", "this_computer": false,
                "restored_at_ms": 10_000, "read_at_ms": 20_000, "replacement_checks_pending": true,
                "counts": summary.counts, "held_flow_ids": summary.held_flow_ids,
                "reminders": [
                    {"flow_id":"a-past", "trigger_id":summary.reminders[0].trigger_id, "due_ms":8000, "outcome":"not_started", "agent_id":"agent-a"},
                    {"flow_id":"b-exact", "trigger_id":summary.reminders[1].trigger_id, "due_ms":10000, "outcome":"not_started", "agent_id":"agent-a"},
                    {"flow_id":"c-future", "trigger_id":summary.reminders[2].trigger_id, "due_ms":12000, "outcome":"upcoming", "agent_id":"agent-a"},
                    {"flow_id":"d-person", "trigger_id":summary.reminders[3].trigger_id, "due_ms":6000, "outcome":"started_unknown", "agent_id":"agent-a"},
                ],
                "old_rows_through": {"outbox":3, "codemode_late_results":1, "flow_version_event_outbox":17, "template_event_outbox":{"flow-tpl":9}},
                "restored_programs_count": 3,
                "restored_programs_digest": summary.restored_programs_digest,
            })
        );
        let after = persistent_rows(f.store());
        f.reopen(99_000);
        assert_eq!(f.store().store_id(), identity);
        assert_eq!(persistent_rows(f.store()), after);
    }

    #[test]
    fn identical_inputs_return_the_saved_summary_without_a_write() {
        let f = rich_fixture("composition-repeat");
        let first = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(first.counts.runs_closed, 4);
        let after = dump_entire_store(f.store());
        let writes = f.store().write_transactions_for_test();
        assert_eq!(prepare(f.store(), INPUTS).unwrap(), first);
        assert_eq!(f.store().write_transactions_for_test(), writes);
        assert_eq!(dump_entire_store(f.store()), after);
    }

    #[test]
    fn reuse_of_a_run_id_with_different_inputs_is_refused_without_a_write() {
        let f = Fixture::new("composition-mismatch");
        prepare(f.store(), INPUTS).unwrap();
        let before = dump_entire_store(f.store());
        let writes = f.store().write_transactions_for_test();
        for inputs in [
            Inputs {
                this_computer: true,
                ..INPUTS
            },
            Inputs {
                restored_at_ms: 12_000,
                ..INPUTS
            },
            Inputs {
                read_at_ms: 0,
                ..INPUTS
            },
        ] {
            assert!(matches!(
                prepare(f.store(), inputs),
                Err(CoreError::Invalid(_))
            ));
        }
        assert_eq!(f.store().write_transactions_for_test(), writes);
        assert_eq!(dump_entire_store(f.store()), before);
    }

    #[test]
    fn new_run_id_carries_only_holds_and_reminders_supported_by_the_found_rows() {
        let mut f = Fixture::new("composition-carry");
        f.store()
            .write(|tx| {
                for flow in ["carry", "relabel", "resume", "remove", "gone", "reclassify"] {
                    add_flow(tx, flow, "own", None, false);
                    schedule(tx, flow, &one_shot(12_000), Some(12_000), false);
                }
                add_flow(tx, "person", "own", Some("operator:person"), false);
                add_flow(tx, "unlisted", "own", Some(stopped::RESTORE_HOLD), false);
                run(tx, "person", 8_000, &manifest(&one_shot(8_000)), "{}", true);
                Ok(())
            })
            .unwrap();
        let first = prepare(f.store(), INPUTS).unwrap();
        assert_eq!(first.counts.reminders_upcoming, 6);
        f.reopen(88_000);
        f.store().write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET disabled_by='system:permission',disabled_reason='grant lost' WHERE flow_id='relabel';
                 UPDATE flows SET state='enabled',disabled_by=NULL,disabled_reason=NULL,disabled_at=NULL WHERE flow_id='resume';
                 UPDATE flows SET removed=1 WHERE flow_id='remove';
                 DELETE FROM schedules WHERE flow_id IN ('gone','resume');
                 DELETE FROM flows WHERE flow_id='gone';",
            )?;
            schedule(tx, "resume", &one_shot(20_000), Some(20_000), false);
            run(tx, "reclassify", 12_000, &manifest(&one_shot(12_000)), "{}", true);
            Ok(())
        }).unwrap();
        let second = prepare(
            f.store(),
            Inputs {
                run_id: "restore-two",
                this_computer: true,
                restored_at_ms: 12_000,
                read_at_ms: 0,
            },
        )
        .unwrap();
        assert_eq!(second.held_flow_ids, ["carry", "reclassify", "resume"]);
        assert_eq!(
            serde_json::to_value(second.todo()).unwrap(),
            json!([
                {"code":"restore_automations_paused","group":"settings","values":{"count":3}},
                {"code":"restore_reminders_due","group":"other","values":{"count":2}},
                {"code":"restore_reminders_unfinished","group":"other","values":{"count":2}}
            ])
        );
        assert_eq!(
            second.reminders,
            [
                reminder("carry", 12_000, ReminderOutcome::NotStarted),
                reminder("person", 8_000, ReminderOutcome::StartedUnknown),
                reminder("reclassify", 12_000, ReminderOutcome::StartedUnknown),
                reminder("relabel", 12_000, ReminderOutcome::NotStarted),
                reminder("resume", 20_000, ReminderOutcome::Upcoming),
            ]
        );
        assert_eq!(
            second.counts,
            Counts {
                flows_held: 1,
                flows_still_held: 2,
                flows_already_paused: 3,
                flows_removed: 1,
                schedules_stopped: 1,
                runs_closed: 1,
                reminders_not_started: 2,
                reminders_started_unknown: 2,
                reminders_upcoming: 1,
                ..Counts::default()
            }
        );
        assert!(second.replacement_checks_pending);
        assert_eq!(marker(f.store()), serde_json::to_value(&second).unwrap());
        let pauses = f.store().read(|c| Ok(c.prepare(
            "SELECT flow_id,disabled_by,disabled_reason,disabled_at FROM flows WHERE flow_id IN ('person','relabel','resume') ORDER BY flow_id",
        )?.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)).unwrap();
        let pauses: Vec<_> = pauses
            .iter()
            .map(|(id, by, why, at)| (id.as_str(), by.as_str(), why.as_str(), *at))
            .collect();
        assert_eq!(
            pauses,
            [
                ("person", "operator:person", "prior reason", 99),
                ("relabel", "system:permission", "grant lost", 10_000),
                ("resume", stopped::RESTORE_HOLD, "restored", 12_000),
            ]
        );
    }

    #[test]
    fn malformed_and_unknown_version_markers_are_refused_without_a_write() {
        let f = Fixture::new("composition-corrupt-marker");
        let mut unknown = serde_json::to_value(prepare(f.store(), INPUTS).unwrap()).unwrap();
        unknown["version"] = json!(2);
        for text in ["{".into(), "{\"version\":1}".into(), unknown.to_string()] {
            f.store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE meta SET value=?1 WHERE key='restore.at_rest'",
                        [text],
                    )?;
                    Ok(())
                })
                .unwrap();
            let before = dump_entire_store(f.store());
            let writes = f.store().write_transactions_for_test();
            assert!(matches!(
                prepare(f.store(), INPUTS),
                Err(CoreError::Corrupt(_))
            ));
            assert_eq!(f.store().write_transactions_for_test(), writes);
            assert_eq!(dump_entire_store(f.store()), before);
        }
    }

    #[test]
    fn invalid_inputs_never_open_a_write_transaction() {
        let f = Fixture::new("composition-invalid");
        let before = dump_entire_store(f.store());
        let writes = f.store().write_transactions_for_test();
        for inputs in [
            Inputs {
                run_id: "",
                ..INPUTS
            },
            Inputs {
                restored_at_ms: -1,
                ..INPUTS
            },
            Inputs {
                read_at_ms: -1,
                ..INPUTS
            },
        ] {
            assert!(matches!(
                prepare(f.store(), inputs),
                Err(CoreError::Invalid(_))
            ));
        }
        assert_eq!(f.store().write_transactions_for_test(), writes);
        assert_eq!(dump_entire_store(f.store()), before);
    }

    #[test]
    fn each_empty_pass_writes_the_interlock_and_never_clears_replacement_checks() {
        for this_computer in [true, false] {
            let mut f = Fixture::new("composition-empty");
            let input = Inputs {
                this_computer,
                restored_at_ms: 10,
                read_at_ms: 1,
                ..INPUTS
            };
            let start = f.store().write_transactions_for_test();
            let summary = prepare(f.store(), input).unwrap();
            assert_eq!(f.store().write_transactions_for_test(), start + 1);
            assert_eq!(summary.counts, Counts::default());
            assert!(summary.todo().is_empty());
            assert_eq!(summary.old_rows_through, OldRowsThrough::default());
            assert!(summary.held_flow_ids.is_empty());
            assert!(summary.reminders.is_empty());
            assert_eq!(summary.replacement_checks_pending, !this_computer);
            assert_eq!(
                marker(f.store())["old_rows_through"],
                json!({
                    "outbox":0, "codemode_late_results":0, "flow_version_event_outbox":0, "template_event_outbox":{},
                })
            );
            f.reopen(77_777);
            let again = prepare(
                f.store(),
                Inputs {
                    run_id: "restore-two",
                    this_computer: true,
                    ..input
                },
            )
            .unwrap();
            assert_eq!(
                again,
                Summary {
                    run_id: "restore-two".into(),
                    this_computer: true,
                    ..summary
                }
            );
            assert_eq!(marker(f.store()), serde_json::to_value(again).unwrap());
        }
    }

    #[test]
    fn marker_insert_failure_rolls_back_the_whole_transformation() {
        let f = rich_fixture("composition-rollback");
        f.store()
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE codemode_late_acks SET through_seq=100;
                 CREATE TRIGGER fail_restore_marker BEFORE INSERT ON meta
                 WHEN NEW.key='restore.at_rest'
                  AND NOT EXISTS (SELECT 1 FROM live_runs)
                  AND NOT EXISTS (SELECT 1 FROM flows WHERE state='enabled')
                  AND NOT EXISTS (SELECT 1 FROM codemode_runs WHERE status='running')
                   AND EXISTS (SELECT 1 FROM restored_programs WHERE run_id='prog-main')
                   AND EXISTS (SELECT 1 FROM sqlite_sequence WHERE name='codemode_late_results' AND seq=100)
                 BEGIN SELECT RAISE(ABORT,'injected at marker insert'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        let before = dump_entire_store(f.store());
        let failure = prepare(f.store(), INPUTS).unwrap_err();
        assert!(
            failure.to_string().contains("injected at marker insert"),
            "{failure:?}"
        );
        assert_eq!(dump_entire_store(f.store()), before);
        assert!(matches!(
            f.store().restore_hold(),
            crate::RestoreHold::Absent
        ));
    }

    #[test]
    fn corrupt_pinned_evidence_leaves_no_marker_or_other_changes() {
        let f = rich_fixture("composition-corrupt-run");
        f.store()
            .write(|tx| {
                add_flow(tx, "broken", "own", None, false);
                run(tx, "broken", 12_000, "{", "{}", true);
                schedule(tx, "broken", &one_shot(12_000), Some(12_000), false);
                Ok(())
            })
            .unwrap();
        let before = dump_entire_store(f.store());
        assert!(matches!(
            prepare(f.store(), INPUTS),
            Err(CoreError::Corrupt(_))
        ));
        assert_eq!(dump_entire_store(f.store()), before);
    }

    #[test]
    fn a_cut_at_commit_returns_an_error_but_a_reopened_repeat_does_not_settle_twice() {
        let mut f = rich_fixture("composition-cut");
        let store = f.take_reopened();
        store
            .write(|tx| {
                let store = Arc::downgrade(&store);
                tx.create_scalar_function(
                    "cut_restore_store",
                    0,
                    rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                    move |_| {
                        store.upgrade().unwrap().cut();
                        Ok(0)
                    },
                )?;
                // SQLite still commits the transaction; Store::write sees the cut
                // when it checks again after commit.
                tx.execute_batch(
                    "CREATE TEMP TRIGGER cut_on_marker AFTER INSERT ON meta
                 WHEN NEW.key='restore.at_rest' BEGIN SELECT cut_restore_store(); END;",
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(prepare(&store, INPUTS), Err(CoreError::Cut));
        assert!(
            matches!(store.restore_hold(), crate::RestoreHold::Held(summary) if summary.run_id == INPUTS.run_id)
        );
        drop(store);
        f.reopen(99_000);
        let saved: Summary = serde_json::from_value(marker(f.store())).unwrap();
        assert_eq!(saved.counts.runs_closed, 4);
        assert_eq!(saved.counts.programs_interrupted, 2);
        let before = dump_entire_store(f.store());
        let writes = f.store().write_transactions_for_test();
        assert_eq!(prepare(f.store(), INPUTS).unwrap(), saved);
        assert_eq!(f.store().write_transactions_for_test(), writes);
        assert_eq!(dump_entire_store(f.store()), before);
    }
}
