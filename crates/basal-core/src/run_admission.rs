//! Admission into the run-log control plane.
//!
//! Admissions publish their durable control rows before actors are registered
//! or event receipts are acknowledged. `AdmissionLog` supplies the already
//! synced log watermark without waiting for I/O under the SQLite connection.

use std::collections::BTreeSet;
use std::sync::Arc;

use basal_proto::JsonText;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::admission::{self, Admission, AdmitContext};
use crate::agent_move::restored_use;
use crate::display::BOUND_PARAMS;
use crate::dry_run_runtime::PreparedPreview;
use crate::events::{self, HeaderMatch, Notice};
use crate::exchanged_requests::{self, Identity};
use crate::run_store_sql::{self as sql, EpochLsn, LiveRun, RunIdentity};
use crate::schedule::tick::FireOutcome;
use crate::schedule::{self, SchedulerConfig, TickReport};
use crate::templates::InstanceEnds;
use crate::{Boundary, CoreError, Hooks, Result, Step, Store, install};

/// A read of the already-published watermark, never a request to sync the log.
/// Implementations must not wait for log I/O or acquire the SQLite connection.
/// The log binding supplies the epoch together with the writer's `synced_lsn`.
pub trait AdmissionLog: Send + Sync {
    fn synced_lsn(&self) -> EpochLsn;
}

pub struct RunAdmission {
    store: Arc<Store>,
    log: Arc<dyn AdmissionLog>,
    hooks: Arc<dyn Hooks>,
}

#[derive(Clone, Default)]
pub(crate) struct RunInputs {
    self_input: Value,
    params_input: Value,
    grant_guards: Value,
    template_incarnation: Option<i64>,
    end_instance: bool,
}

impl RunInputs {
    pub(crate) fn preview(self_input: Value, params_input: Value, grant_guards: Value) -> Self {
        Self {
            self_input,
            params_input,
            grant_guards,
            ..Self::default()
        }
    }

    fn stored(tx: &Transaction<'_>, flow: &str, manifest: &str, kind: &str) -> Result<Self> {
        // Catalog and package copies store their parameters outside
        // template_instances. Only template instances may bind a parameter
        // to an allowed file or repository root, so only they need path guards.
        let (owner, params_input, grant_guards, template_incarnation, end_instance): (Option<String>, _, _, _, _) =
            tx.prepare_cached(&format!(
                "SELECT f.owner,
                 CASE WHEN t.flow_id IS NOT NULL OR json_type(?2,'$.params') IS NOT NULL THEN {BOUND_PARAMS} END,
                 CASE WHEN t.flow_id IS NOT NULL THEN t.grant_guards
                      WHEN json_type(?2,'$.params') IS NOT NULL AND {BOUND_PARAMS} IS NOT NULL THEN '[]' END,
                 t.incarnation,
                 CASE WHEN t.flow_id IS NOT NULL AND ?3!='created' AND json_type(?2,'$.trigger.schedule.at')='text' THEN 1 ELSE 0 END
                 FROM flows f LEFT JOIN template_instances t ON t.flow_id=f.flow_id WHERE f.flow_id=?1",
            ))?.query_row(params![flow, manifest, kind], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?;
        Ok(Self {
            self_input: Self::owner_input(owner.as_deref()),
            params_input: optional_json(params_input)?,
            grant_guards: optional_json(grant_guards)?,
            template_incarnation,
            end_instance,
        })
    }

    pub(crate) fn owner_input(owner: Option<&str>) -> Value {
        owner
            .and_then(install::owner_agent)
            .map_or(Value::Null, |agent| serde_json::json!({"agent_id": agent}))
    }
}

fn planned_flow_state_busy(conn: &Connection, flow: &str, now: i64) -> Result<bool> {
    let holds_slot: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1)",
        [flow],
        |r| r.get(0),
    )?;
    if !holds_slot
        || crate::packages::removed(conn, flow)?
        || crate::templates::expired(conn, flow, now)?
        || !install::flow(conn, flow)?.is_some_and(|f| f.enabled)
    {
        return Ok(false);
    }
    let Some(approved) = install::approved(conn, flow)? else {
        return Ok(false);
    };
    let Ok(manifest) = crate::manifest::Manifest::parse_stored(&approved.manifest) else {
        // Let the write path quarantine invalid approvals and planned payloads.
        return Ok(false);
    };
    Ok(
        approved.code_hash == crate::ids::code_hash(&approved.script, &approved.manifest)
            && !crate::state_epoch::matches(conn, flow, manifest.state_epoch)?,
    )
}

/// The trigger id of an instance's creation run in its `incarnation`th lifetime.
pub(crate) fn creation_trigger(incarnation: i64) -> String {
    format!("created:{incarnation}")
}

/// Whether the creation run of `flow` would be admitted now under `approved`. It
/// only reads, so it doesn't count against the limit of runs.
pub(crate) fn admits_creation(
    conn: &Connection,
    flow: &str,
    approved: &install::Approved,
    ctx: &AdmitContext,
) -> Result<bool> {
    use crate::rate::{Take, run_fits};
    if crate::standing::flow_catalog_wait(conn, flow)? {
        return Ok(false);
    }
    let gate = admission::gate_with_slots(
        conn,
        flow,
        Some(approved),
        ctx,
        || {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1)",
                [flow],
                |r| r.get(0),
            )?)
        },
        || {
            Ok(if run_fits(conn, flow, ctx.now_ms, &ctx.rate)? {
                Take::Allowed
            } else {
                Take::Refused { disabled: false }
            })
        },
    )?;
    Ok(gate.is_ok())
}

impl RunAdmission {
    /// Bind admission to the recovered log's published watermark.
    pub fn new_staged(
        store: Arc<Store>,
        log: Arc<dyn AdmissionLog>,
        hooks: Arc<dyn Hooks>,
    ) -> Self {
        Self { store, log, hooks }
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_for_test(
        store: Arc<Store>,
        log: Arc<dyn AdmissionLog>,
        hooks: Arc<dyn Hooks>,
    ) -> Self {
        Self { store, log, hooks }
    }

    fn at(&self, run_id: &str, boundary: Boundary) -> Result<()> {
        match self.hooks.at(run_id, &boundary) {
            Step::Continue => Ok(()),
            Step::Crash => {
                self.store.cut();
                Err(CoreError::Cut)
            }
        }
    }

    fn watermark(&self, tx: &Transaction<'_>) -> Result<EpochLsn> {
        let synced = self.log.synced_lsn();
        // A stale writer must not turn a new epoch's admission into a recovery
        // anchor in the previous log. Treat this as a batch-fatal fence error.
        let meta = sql::meta(tx)?;
        if synced.log_epoch != meta.log_epoch || meta.store_id != self.store.store_id() {
            return Err(CoreError::Store("admission log identity changed".into()));
        }
        sql::advance_log_hwm(tx, synced)?;
        Ok(synced)
    }

    fn batch<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let value = self.store.write(|tx| {
            self.watermark(tx)?;
            let value = f(tx)?;
            self.watermark(tx)?;
            Ok(value)
        })?;
        self.admission_committed()?;
        Ok(value)
    }

    pub(crate) fn admission_committed(&self) -> Result<()> {
        self.at("", Boundary::AdmissionCommitted)
    }

    pub(crate) fn instance_created(
        &self,
        tx: &Transaction<'_>,
        flow: &str,
        ctx: &AdmitContext,
    ) -> Result<Admission> {
        let stored_end: i64 = tx.query_row(
            "SELECT expires_at FROM template_instances WHERE flow_id=?1",
            [flow],
            |r| r.get(0),
        )?;
        let expires_at_ms = crate::templates::instance_deadline(stored_end);
        let source = crate::templates::creation_source_incarnation(tx, flow)?;
        let trigger = serde_json::json!({"kind":"created","expires_at_ms":expires_at_ms});
        self.current(
            tx,
            flow,
            &creation_trigger(source),
            JsonText::new(trigger.to_string()).expect("creation trigger serializes"),
            "created",
            ctx,
            None,
        )
    }

    /// `approved` is the flow's approval if this transaction has read it
    /// already; without it, it is read here.
    #[allow(clippy::too_many_arguments)]
    fn current(
        &self,
        tx: &Transaction<'_>,
        flow: &str,
        trigger_id: &str,
        trigger: JsonText,
        kind: &str,
        ctx: &AdmitContext,
        approved: Option<&install::Approved>,
    ) -> Result<Admission> {
        self.current_attempt(
            tx, flow, trigger_id, trigger, kind, ctx, None, approved, None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn current_attempt(
        &self,
        tx: &Transaction<'_>,
        flow: &str,
        trigger_id: &str,
        trigger: JsonText,
        kind: &str,
        ctx: &AdmitContext,
        retry: Option<u32>,
        approved: Option<&install::Approved>,
        preview_inputs: Option<&RunInputs>,
    ) -> Result<Admission> {
        if retry.is_none() {
            let trigger_key = admission::trigger_key(flow, trigger_id);
            let tomb: Option<String> = tx
                .prepare_cached("SELECT run_id FROM tombstones WHERE kind='trigger' AND key=?1")?
                .query_row([&trigger_key], |r| r.get(0))
                .optional()?;
            if let Some(run_id) = tomb {
                return Ok(Admission::Tombstoned { run_id });
            }
            let existing: Option<String> = tx.prepare_cached(
             "SELECT run_id FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2 ORDER BY attempt LIMIT 1",
         )?.query_row(
            params![flow, trigger_id], |r| r.get(0),
        ).optional()?;
            if let Some(run_id) = existing {
                return Ok(Admission::Duplicate { run_id });
            }
            if kind == "event"
                && exchanged_requests::contains(
                    tx,
                    Identity::Event {
                        trigger_key: &trigger_key,
                    },
                )?
            {
                return Ok(Admission::ExchangedEventDuplicate);
            }
        }
        if crate::standing::flow_catalog_wait(tx, flow)? {
            return Ok(Admission::Frozen);
        }
        let attempt = retry.unwrap_or(1);
        let read;
        let approved = match approved {
            Some(approved) => Some(approved),
            None => {
                read = install::approved(tx, flow)?;
                read.as_ref()
            }
        };
        let grant = match admission::gate_with_slots(
            tx,
            flow,
            approved,
            ctx,
            || {
                Ok(tx
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1)")?
                    .query_row([flow], |r| r.get(0))?)
            },
            || {
                // An event refused here keeps waiting in the flow's queue. A
                // retry of a finished run has no queue to wait in.
                if kind == "event" && retry.is_none() {
                    return crate::rate::take_queued(tx, flow, ctx.now_ms, &ctx.rate);
                }
                crate::rate::take_staged(tx, flow, crate::rate::Kind::Run, ctx.now_ms, &ctx.rate)
            },
        )? {
            Ok(grant) => grant,
            Err(refused) => return Ok(refused),
        };
        let approved = approved.expect("the gate refuses a flow without an approval");
        let owner = if preview_inputs.is_none() {
            restored_use::flow_owner(tx, flow)?
        } else {
            None
        };
        crate::state_epoch::reset(tx, flow, grant.state_epoch, ctx.now_ms)?;
        let (run_id, seq) = next_run_id(tx, self.store.store_id())?;
        let snapshot = crate::runs::snapshot(
            tx,
            flow,
            Some(grant.version),
            &grant.code_hash,
            &approved.script,
            &approved.manifest,
        )?;
        let identity = RunIdentity {
            run_id: run_id.clone(),
            flow_id: flow.into(),
            flow_version: grant.version,
            code_hash: grant.code_hash,
            snapshot_id: snapshot,
        };
        let inputs = match preview_inputs {
            Some(inputs) => inputs.clone(),
            None => RunInputs::stored(tx, flow, &approved.manifest, kind)?,
        };
        sql::insert_live(
            tx,
            &LiveRun {
                run_id: run_id.clone(),
                flow_id: flow.into(),
                flow_version: grant.version,
                trigger_id: trigger_id.into(),
                trigger_kind: kind.into(),
                trigger: decode(trigger.as_str())?,
                attempt,
                admitted_at: ctx.now_ms,
                admit_seq: seq,
                admit_lsn: self.watermark(tx)?,
                deadline_ms: grant.deadline_ms,
                self_input: inputs.self_input,
                params_input: inputs.params_input,
                grant_guards: inputs.grant_guards,
                template_incarnation: inputs.template_incarnation,
                end_instance: inputs.end_instance,
            },
            &identity,
        )?;
        // A later approval can change the serving grant without changing the
        // version. Read it under the same writer as the admission gates.
        tx.execute(
            "INSERT INTO catalog_run_installs(run_id,flow_id,install_id)
             SELECT ?1,c.flow_id,c.serving_install_id FROM catalog_copies c
             JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
             WHERE c.flow_id=?2 AND c.version=?3 AND c.intent='on'",
            params![run_id, flow, grant.version],
        )?;
        tx.execute("INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at) VALUES (?1,?2,?3,?4,?5)",
            params![flow, trigger_id, attempt, run_id, ctx.now_ms])?;
        if preview_inputs.is_none() {
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
        }
        restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
        self.at(&run_id, Boundary::AdmissionWritten)?;
        Ok(Admission::Admitted { run_id })
    }

    /// Admit an explicit trigger under the currently approved flow version.
    #[cfg(test)]
    pub(crate) fn fixture_current(
        &self,
        tx: &Transaction<'_>,
        flow: &str,
        id: &str,
        trigger: JsonText,
        ctx: &AdmitContext,
    ) -> Result<Admission> {
        self.current(tx, flow, id, trigger, "manual", ctx, None)
    }
    pub fn admit_trigger(
        &self,
        flow: &str,
        trigger_id: &str,
        trigger: JsonText,
        ctx: &AdmitContext,
    ) -> Result<Admission> {
        self.batch(|tx| {
            fire(tx, || {
                self.current(tx, flow, trigger_id, trigger, "manual", ctx, None)
            })
        })
    }

    // Take the store and clock from the preview itself. Even an identical
    // approved version in another store must never receive the preview inputs.
    pub(crate) fn admit_preview(
        preview: &PreparedPreview<'_>,
        trigger_id: &str,
        trigger: JsonText,
    ) -> Result<Admission> {
        let admission = preview.scratch().staged_admission();
        let ctx = preview.scratch().admit_context()?;
        admission.batch(|tx| {
            let flow = preview.flow_id();
            let approved = install::approved(tx, flow)?;
            let approved = approved
                .as_ref()
                .filter(|approved| preview.matches_approval(approved))
                .ok_or_else(|| CoreError::Invalid("prepared preview approval changed".into()))?;
            fire(tx, || {
                admission.current_attempt(
                    tx,
                    flow,
                    trigger_id,
                    trigger,
                    "manual",
                    &ctx,
                    None,
                    Some(approved),
                    Some(preview.inputs()),
                )
            })
        })
    }

    /// Explicitly retry finished work under the current approval and normal gate.
    /// It runs in its own transaction after close, with a new ID and attempt.
    pub fn retrigger(&self, run_id: &str, ctx: &AdmitContext) -> Result<Admission> {
        self.batch(|tx| {
            let run = sql::history(tx, run_id)?.ok_or_else(|| CoreError::NoSuchRun(run_id.into()))?;
            if run.trigger_kind == "created" {
                // Retrying a creation would run its setup twice, possibly on a later incarnation.
                return Ok(Admission::Duplicate { run_id: run.run_id });
            }
            let attempt: u32 = tx.query_row("SELECT COALESCE(MAX(attempt),0)+1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2", params![run.flow_id, run.trigger_id], |r| r.get(0))?;
            self.current_attempt(tx, &run.flow_id, &run.trigger_id, JsonText::new(run.trigger.to_string()).map_err(|e| CoreError::Invalid(e.to_string()))?, &run.trigger_kind, ctx, Some(attempt), None, None)
        })
    }

    /// One event pull commits atomically; only then may the reader acknowledge.
    /// A crash after commit returns an error, leaving redelivery to deduplication.
    pub fn admit_events(
        &self,
        notices: &[Notice],
        ctx: &AdmitContext,
        acknowledge: impl FnOnce() -> Result<()>,
    ) -> Result<events::Report> {
        self.admit_events_with(notices, ctx, |_| Ok(()), acknowledge)
    }

    pub(crate) fn admit_events_with(
        &self,
        notices: &[Notice],
        ctx: &AdmitContext,
        before_admission: impl FnOnce(&Transaction<'_>) -> Result<()>,
        acknowledge: impl FnOnce() -> Result<()>,
    ) -> Result<events::Report> {
        let report = self.batch(|tx| {
            before_admission(tx)?;
            if notices.is_empty() {
                return Ok(events::Report::default());
            }
            // A removed flow keeps its row, and ended reminders keep state
            // 'enabled' as well. They can never run again.
            let flows: Vec<(String, Option<i64>)> = tx.prepare_cached(
                "SELECT flow_id,first_approved_at FROM flows WHERE state='enabled' AND removed=0 ORDER BY flow_id"
            )?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
            events::repair_first_approval(tx, &flows, notices, ctx.now_ms)?;
            let mut report = events::Report::default();
            // Only the flows an event can concern cost a lookup of their
            // approval; most events concern none.
            let subscribers = self
                .store
                .event_subscriptions
                .subscribers(&self.store, tx)?;
            for notice in notices {
                notice.target_flow()?;
                let concerned = subscribers.of(notice);
                for (flow, first) in concerned.iter().filter_map(|id| {
                    let at = flows
                        .binary_search_by(|(flow, _)| flow.as_str().cmp(id))
                        .ok()?;
                    flows.get(at)
                }) {
                    let before = report.clone();
                    if let Err(error) = fire(tx, || {
                        self.offer_event(tx, flow, *first, notice, ctx, &mut report)
                    }) {
                        if !fire_error(&error) {
                            return Err(error);
                        }
                        report = before;
                        fire_audit(
                            tx,
                            "event.corrupt",
                            flow,
                            &notice.trigger_id(),
                            &error,
                            ctx.now_ms,
                        )?;
                    }
                }
            }
            Ok(report)
        })?;
        acknowledge()?;
        Ok(report)
    }

    fn offer_event(
        &self,
        tx: &Transaction<'_>,
        flow: &str,
        first: Option<i64>,
        notice: &Notice,
        ctx: &AdmitContext,
        report: &mut events::Report,
    ) -> Result<()> {
        #[cfg(test)]
        self.store.event_subscriptions.count_offer();
        let waiting = crate::standing::flow_catalog_wait(tx, flow)?;
        let Some(approved) = events::subscription(tx, flow, waiting)? else {
            return Ok(());
        };
        // A flow without an event trigger never matches; skipping it here also
        // keeps an unrelated problem with its parameters out of every event.
        let Some(manifest) =
            events::event_manifest(tx, &self.store.event_manifests, &approved, flow)?
        else {
            return Ok(());
        };
        match events::matches(&manifest, notice, flow)? {
            HeaderMatch::Unrelated => return Ok(()),
            HeaderMatch::Filtered => {
                tx.execute("INSERT INTO event_flow_health(flow_id,filtered_out) VALUES (?1,1) ON CONFLICT(flow_id) DO UPDATE SET filtered_out=filtered_out+1", [flow])?;
                report.filtered_out += 1;
                return Ok(());
            }
            HeaderMatch::Accepted => {}
        }
        if !events::after_first_approval(tx, flow, notice, first, ctx.now_ms, true)? {
            report.skipped_before_install += 1;
            return Ok(());
        }
        if events::stale(&manifest, notice, ctx.now_ms)? {
            events::count_stale_drop(tx, flow)?;
            report.stale_dropped += 1;
            return Ok(());
        }
        events::offer_with(tx, flow, notice, ctx, report, |trigger| {
            if waiting {
                return Ok(Admission::Frozen);
            }
            self.current(
                tx,
                flow,
                &notice.trigger_id(),
                trigger,
                "event",
                ctx,
                Some(&approved),
            )
        })
    }

    /// Schedule planning, old planned fires, new fires and accounting share
    /// one fenced commit. Planning continues while admission is draining.
    pub fn tick_at(
        &self,
        now: Timestamp,
        config: &SchedulerConfig,
        ctx: &AdmitContext,
    ) -> Result<TickReport> {
        let ctx = AdmitContext {
            now_ms: now.as_millisecond(),
            ..*ctx
        };
        // This read is only a no-work fast path. All planning, expiry and
        // admission checks still share the fenced commit below when work exists.
        let (due, waiting) = self.store.read(|c| {
            let ready = admission::execution_ready_sql("schedules.flow_id");
            let due: bool = c.prepare_cached(&format!(
                "SELECT EXISTS(SELECT 1 FROM schedules WHERE state='active' AND next_due_ms<=?1 AND {ready})
                  OR EXISTS(SELECT 1 FROM schedules WHERE state='active' AND updated_at>?3
                    AND (next_due_ms IS NULL OR next_due_ms>?1) AND {ready})
                  OR EXISTS(SELECT 1 FROM template_event_outbox WHERE published_at IS NOT NULL AND published_at<?2)
                  OR EXISTS(SELECT 1 FROM flow_version_event_outbox WHERE published_at IS NOT NULL AND published_at<?2)"
            ))?.query_row(
                params![
                    ctx.now_ms,
                    ctx.now_ms.saturating_sub(crate::template_events::BODY_RETENTION_MS),
                    ctx.now_ms.saturating_add(crate::clock::PUT_BACK_MS)
                ],
                |r| r.get::<_, bool>(0),
            )?;
            if due
                || InstanceEnds::due(&self.store, c, ctx.now_ms)?
                || !InstanceEnds::ended_early(&self.store, c, ctx.now_ms)?.is_empty()
            {
                return Ok((true, 0));
            }
            let mut fires = c.prepare_cached(&format!(
                "SELECT DISTINCT flow_id FROM schedule_fires WHERE {}",
                admission::execution_ready_sql("schedule_fires.flow_id")
            ))?;
            let mut flows = fires.query_map([], |r| r.get::<_, String>(0))?.peekable();
            if flows.peek().is_none() {
                return Ok((false, 0));
            }
            if !admission::draining(c)? {
                for flow in flows {
                    match planned_flow_state_busy(c, &flow?, ctx.now_ms) {
                        Ok(true) => {}
                        Ok(false) => return Ok((true, 0)),
                        Err(error) if fire_error(&error) => return Ok((true, 0)),
                        Err(error) => return Err(error),
                    }
                }
            }
            Ok((false, schedule::tick::planned_count(c)?))
        })?;
        if !due {
            return Ok(TickReport {
                waiting,
                ..TickReport::default()
            });
        }
        let report = self.batch(|tx| {
            for flow in InstanceEnds::ended_early(&self.store, tx, ctx.now_ms)? {
                crate::templates::undo_early_end(tx, &flow, ctx.now_ms)?;
            }
            if InstanceEnds::due(&self.store, tx, ctx.now_ms)? {
                crate::templates::expire_schedules(tx, ctx.now_ms)?;
            } else {
                crate::template_events::prune(tx, ctx.now_ms)?;
            }
            let mut report = TickReport::default();
            self.admit_planned(tx, &ctx, &mut report)?;
            for flow in schedule::tick::flows_from_the_future(tx, now)? {
                schedule_step(tx, &flow, ctx.now_ms, || {
                    schedule::table::resume_from(tx, &flow, now)
                })?;
            }
            for flow in schedule::tick::due_flows(tx, now)? {
                let planned = schedule_step(tx, &flow, ctx.now_ms, || {
                    schedule::tick::plan_flow_staged(tx, &flow, now, config)
                })?;
                report.planned.extend(planned.flatten());
            }
            self.admit_planned(tx, &ctx, &mut report)?;
            report.waiting = schedule::tick::planned_count(tx)?;
            Ok(report)
        })?;
        for fire in &report.coalesced {
            tracing::info!(flow_id = %fire.flow_id, due = %fire.due, "schedule fire coalesced");
        }
        Ok(report)
    }

    fn admit_planned(
        &self,
        tx: &Transaction<'_>,
        ctx: &AdmitContext,
        report: &mut TickReport,
    ) -> Result<()> {
        let mut blocked = BTreeSet::new();
        while let Some(outcome) = schedule::tick::admit_next_with(
            tx,
            ctx,
            &blocked,
            fire_error,
            |flow, trigger_id, trigger| {
                self.current(tx, flow, trigger_id, trigger, "schedule", ctx, None)
            },
        )? {
            let fire = match outcome {
                FireOutcome::Admission(fire) => fire,
                FireOutcome::Suppressed => continue,
                FireOutcome::Coalesced(fire) => {
                    report.coalesced.push(fire);
                    continue;
                }
            };
            match fire.admission {
                Admission::Draining => break,
                // A deferred fire remains planned without blocking other flows.
                Admission::StateBusy | Admission::Frozen | Admission::RestorePending => {
                    blocked.insert(fire.flow_id);
                }
                _ => report.admitted.push(fire),
            }
        }
        Ok(())
    }

    /// A bounded backlog pass rechecks current approval and preserves each
    /// flow's arrival order, using the same new-path admission transaction.
    pub fn drain_event_backlog(&self, ctx: &AdmitContext) -> Result<usize> {
        let not_held = crate::agent_move::not_held("f.flow_id");
        let ready = admission::execution_ready_sql("f.flow_id");
        let pending = self.store.read(|c| {
            Ok(c.prepare_cached(&format!(
                "SELECT EXISTS(SELECT 1 FROM event_receipts e JOIN flows f USING(flow_id)
                 WHERE e.state='backlog' AND (({ENDED} AND {not_held}) OR (f.state='enabled' AND {ready})))",
            ))?.query_row(
                [ctx.now_ms],
                |r| r.get::<_, bool>(0),
            )?)
        })?;
        if !pending {
            return Ok(0);
        }
        self.batch(|tx| {
            // An event that waits for an ended instance can never run. Left in
            // the queue it would hold back later ones, and run after all if
            // the instance is renewed.
            tx.execute(
                &format!(
                    "UPDATE event_receipts SET state='refused' WHERE rowid IN (
                         SELECT e.rowid FROM event_receipts e JOIN flows f USING(flow_id)
                         WHERE e.state='backlog' AND {ENDED}
                           AND {not_held}
                         LIMIT ?2)"
                ),
                params![ctx.now_ms, crate::store::sqlite_integer(DRAIN_ROWS)?],
            )?;
            let mut blocked = BTreeSet::new();
            let mut admitted = 0;
            let mut settled = 0;
            // The oldest rows can all belong to flows that take none now. Read
            // again without the flows found blocked, so that they hold back no
            // other flow. Both limits keep this transaction short.
            for _ in 0..DRAIN_ROUNDS {
                let known = blocked.len();
                // Rows are numbered as they arrive. `received_at` can't order
                // them, because the clock can be put back between two events.
                // The `+` keeps SQLite on the index of waiting rows instead of
                // a walk through every receipt in rowid order.
                let pending: Vec<(i64, String, String, Option<i64>)> = tx.prepare_cached(&format!(
                    "SELECT e.rowid,e.flow_id,e.notice,f.first_approved_at FROM event_receipts e JOIN flows f USING(flow_id) WHERE e.state='backlog' AND f.state='enabled' AND {ready} AND f.flow_id NOT IN (SELECT value FROM json_each(?1)) ORDER BY +e.rowid LIMIT ?2"
                ))?.query_map(params![serde_json::json!(blocked).to_string(), crate::store::sqlite_integer(DRAIN_ROWS)?], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?.collect::<rusqlite::Result<_>>()?;
                let more = pending.len() == DRAIN_ROWS;
                for (rowid, flow, encoded, first) in pending {
                    if blocked.contains(&flow) { continue; }
                    let outcome = fire(tx, || {
                        let notice: Notice = serde_json::from_str(&encoded).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                        if !events::after_first_approval(tx, &flow, &notice, first, ctx.now_ms, false)? { return Ok(None); }
                        let approved = install::approved(tx, &flow)?;
                        let manifest = approved.as_ref().map(|a| events::effective_manifest(tx, &self.store.event_manifests, a, &flow)).transpose()?;
                        if manifest.as_ref().map(|m| events::matches(m, &notice, &flow)).transpose()? != Some(HeaderMatch::Accepted) {
                            return Ok(None);
                        }
                        if manifest.as_ref().map(|m| events::stale(m, &notice, ctx.now_ms)).transpose()?.unwrap_or(false) {
                            events::count_stale_drop(tx, &flow)?;
                            return Ok(None);
                        }
                        self.current(tx, &flow, &notice.trigger_id(), notice.trigger()?, "event", ctx, approved.as_ref()).map(Some)
                    });
                    let state = match outcome {
                        Ok(Some(Admission::Admitted { .. })) => { admitted += 1; "admitted" }
                        Ok(Some(Admission::Duplicate { .. } | Admission::Tombstoned { .. } | Admission::ExchangedEventDuplicate)) => "admitted",
                        Ok(Some(_)) => { blocked.insert(flow); continue; }
                        Ok(None) => "refused",
                        Err(error) if fire_error(&error) => {
                            fire_audit(tx, "event.corrupt", &flow, &rowid.to_string(), &error, ctx.now_ms)?;
                            "refused"
                        }
                        Err(error) => return Err(error),
                    };
                    tx.execute("UPDATE event_receipts SET state=?2 WHERE rowid=?1", params![rowid, state])?;
                    settled += 1;
                }
                if !more || blocked.len() == known || settled >= DRAIN_ROWS { break; }
            }
            Ok(admitted)
        })
    }
}

/// One change to one schedule. A stored schedule this build cannot use is
/// switched off and recorded, so that it stops none of the others.
pub(crate) fn schedule_step<T>(
    tx: &Transaction<'_>,
    flow: &str,
    now: i64,
    step: impl FnOnce() -> Result<T>,
) -> Result<Option<T>> {
    match fire(tx, step) {
        Ok(value) => Ok(Some(value)),
        Err(error) if fire_error(&error) => {
            tx.execute(
                "UPDATE schedules SET state='disabled',updated_at=?2 WHERE flow_id=?1",
                params![flow, now],
            )?;
            fire_audit(tx, "schedule.corrupt", flow, "", &error, now)?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// A SQL condition on the flow `f`: it is an instance that was removed or has
/// expired at `?1`.
const ENDED: &str = "(f.removed=1 OR EXISTS(SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id AND t.expires_at<=?1))";

/// Waiting events read at a time by [`RunAdmission::drain_event_backlog`], and
/// about the most one pass settles.
const DRAIN_ROWS: usize = 128;
/// The most reads one pass makes. Each but the last finds at least one more
/// blocked flow.
const DRAIN_ROUNDS: usize = 32;

fn decode(text: &str) -> Result<Value> {
    serde_json::from_str(text).map_err(|e| CoreError::Corrupt(e.to_string()))
}

fn optional_json(text: Option<String>) -> Result<Value> {
    text.map(|s| decode(&s))
        .transpose()
        .map(|v| v.unwrap_or(Value::Null))
}

/// The number the next run or planned fire gets. The store never gave out
/// this number or a higher one.
pub(crate) fn upcoming_sequence(conn: &Connection) -> Result<i64> {
    let counter: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key='next_run'", [], |r| {
            r.get(0)
        })
        .optional()?;
    counter
        .as_deref()
        .unwrap_or("1")
        .parse()
        .map_err(|_| CoreError::Store("invalid admission counter".into()))
}

pub(crate) fn next_sequence(tx: &Transaction<'_>) -> Result<i64> {
    let n = upcoming_sequence(tx)?;
    let next = n
        .checked_add(1)
        .filter(|_| n > 0)
        .ok_or_else(|| CoreError::Store("admission counter exhausted".into()))?;
    tx.execute("INSERT INTO meta(key,value) VALUES ('next_run',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [next.to_string()])?;
    Ok(n)
}

/// Raises the counter above every planned fire that still waits. Earlier builds
/// let SQLite number some fires, which left the counter behind the queue. The
/// next fire to be planned would then get a number that is already taken.
pub(crate) fn raise_sequence_above_queue(store: &Store) -> Result<()> {
    let needed = |conn: &Connection| -> Result<Option<i64>> {
        let highest: Option<i64> =
            conn.query_row("SELECT MAX(seq) FROM schedule_fires", [], |r| r.get(0))?;
        let Some(highest) = highest else {
            return Ok(None);
        };
        let next = highest
            .checked_add(1)
            .ok_or_else(|| CoreError::Store("admission counter exhausted".into()))?;
        Ok((next > upcoming_sequence(conn)?).then_some(next))
    };
    if store.read(needed)?.is_none() {
        return Ok(());
    }
    store.write(|tx| {
        if let Some(next) = needed(tx)? {
            tx.execute("INSERT INTO meta(key,value) VALUES ('next_run',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [next.to_string()])?;
        }
        Ok(())
    })
}

/// The number is committed with the admission, before the run can write its
/// first log record. So a log never holds a number its own store has yet to
/// give out, whatever moment a crash hits; opening the log relies on that.
pub(crate) fn next_run_id(tx: &Transaction<'_>, store_id: &str) -> Result<(String, i64)> {
    let n = next_sequence(tx)?;
    let mut random = [0u8; 8];
    getrandom::fill(&mut random)
        .map_err(|e| CoreError::Store(format!("run identity entropy: {e}")))?;
    let random = u64::from_ne_bytes(random);
    Ok((format!("run-{store_id}-{n}-{random:016x}"), n))
}

/// The number in an ID that [`next_run_id`] made for this store. IDs of other
/// stores, and the shorter ones of older builds, give none.
pub(crate) fn run_number(run_id: &str, store_id: &[u8]) -> Option<u64> {
    let (rest, random) = run_id.strip_prefix("run-")?.rsplit_once('-')?;
    let (store, number) = rest.rsplit_once('-')?;
    if store.as_bytes() != store_id || random.len() != 16 {
        return None;
    }
    number.parse().ok()
}

pub(crate) fn fire_error(error: &CoreError) -> bool {
    matches!(error, CoreError::Corrupt(_) | CoreError::Invalid(_))
}

pub(crate) fn fire<T>(tx: &Transaction<'_>, f: impl FnOnce() -> Result<T>) -> Result<T> {
    tx.execute_batch("SAVEPOINT run_admission_fire")?;
    match f() {
        Ok(value) => {
            tx.execute_batch("RELEASE run_admission_fire")?;
            Ok(value)
        }
        Err(error) => {
            tx.execute_batch("ROLLBACK TO run_admission_fire; RELEASE run_admission_fire")?;
            Err(error)
        }
    }
}

pub(crate) fn fire_audit(
    tx: &Transaction<'_>,
    action: &str,
    flow: &str,
    trigger: &str,
    error: &CoreError,
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO audit(at,actor,action,detail) VALUES (?1,'runtime',?2,?3)",
        params![
            now,
            action,
            serde_json::json!({"flow_id":flow,"trigger_id":trigger,"error":error.to_string()})
                .to_string()
        ],
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "run_admission_tests.rs"]
pub(crate) mod tests;
