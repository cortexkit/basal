//! The sole runtime composition: recovered actors, control-plane SQL and hosts.

#[cfg(any(test, feature = "test-support"))]
#[path = "run_fixture.rs"]
pub(crate) mod fixtures;

#[cfg(test)]
#[path = "staged_runtime_tests.rs"]
pub(crate) mod tests;

use crate::{
    CoreError, Result, Runtime,
    admission::{Admission, TriggerSpec},
    channel::WorkerChannel,
    manifest::Manifest,
    model::{Run, RunState, StoredClass},
    preparation::CallPreparation,
    restore_at_rest::undo::denial::{RUN_DENIED, is_run_denied},
    run_admission::RunAdmission,
    run_driver::{self, Driver, Gate, PrepareView, Prepared, Reply, Terminal, TerminalEffects},
    run_records::{
        Arrival, ArrivalDurability, CallIdentity, DispatchCount, Intent, Records, State,
    },
    run_store::{CloseDriver, TerminalWrite},
    run_store_sql::{self as sql, LiveRun},
    runs::Lease,
    runtime::{ActivationEnd, Config, Shared},
};
#[cfg(test)]
use basal_host::InstallStatus;
use basal_host::{CallClass, CallRequest, Dispatched, HostOutcome, TransportError};
use basal_proto::{
    ActivationRequest, CallKind, HostCall, JsonText, Primitive, Profile, Settlement,
};
use rusqlite::{OptionalExtension, params};
use std::sync::{Arc, Mutex, OnceLock, Weak};

struct Services {
    shared: Weak<Shared>,
    config: Arc<Config>,
    acknowledgements: Mutex<std::collections::HashMap<(String, u64), CallRequest>>,
    audit_actor: Option<String>,
    /// Set by the first call that is prepared here. Each activation has its own
    /// `Services`, so this lives no longer than the activation.
    pinned: Mutex<Option<Arc<Pinned>>>,
    /// The position of the call whose refusal the script didn't catch, if that
    /// is how it failed.
    uncaught: OnceLock<u64>,
}

/// What a run's calls are prepared from that can't change while the run lives:
/// it belongs to the version the run was admitted with. Everything that can
/// change, such as removal, revocation, the off switch, a provider's readiness
/// and the project folders, is read again for each call.
struct Pinned {
    run_id: String,
    code_hash: [u8; 32],
    /// The approved manifest with `$self` bound to the run's agent. A template
    /// still has its placeholders here: each call binds them in its own copy,
    /// because the folders it may use depend on the current projects.
    manifest: Manifest,
    /// See [`CallPreparation::owner`].
    owner: Option<String>,
    /// Read by the first module operation; other calls don't need them.
    policies: OnceLock<crate::classify_cost::ToolPolicies>,
}

impl Services {
    fn pinned(&self, rt: &Runtime, live: &LiveRun) -> Result<Arc<Pinned>> {
        let slot = || self.pinned.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(pinned) = slot().as_ref().filter(|p| p.run_id == live.run_id) {
            return Ok(pinned.clone());
        }
        let ((code_hash, manifest), owner) = rt.store().read(|c| {
            Ok((
                crate::run_readers::pinned_manifest(c, &live.run_id)?,
                crate::agent_retirement::agent_author(c, &live.flow_id, live.flow_version)?,
            ))
        })?;
        let mut manifest =
            Manifest::parse_stored(&manifest).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        if let Some(agent) = live.self_input["agent_id"].as_str() {
            crate::authorize::resolve_self(&mut manifest, agent);
        }
        let pinned = Arc::new(Pinned {
            run_id: live.run_id.clone(),
            code_hash,
            manifest,
            owner,
            policies: OnceLock::new(),
        });
        *slot() = Some(pinned.clone());
        Ok(pinned)
    }

    fn readiness_grace(
        &self,
        rt: &Runtime,
        live: &LiveRun,
        current: Option<&crate::run_records::CallState>,
        refusal: Option<&basal_host::flow_refusal::FlowRefusal>,
    ) -> Option<(i64, i64, basal_host::flow_refusal::FlowRefusal)> {
        use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
        let bounded = |r: &FlowRefusal| {
            matches!(
                r.reason,
                RefusalReason::NoFlowScope
                    | RefusalReason::TargetFlowUnsupported
                    | RefusalReason::ProjectFoldersUnavailable
            )
        };
        if refusal.is_some_and(|r| !bounded(r)) {
            return None;
        }
        let mut since = self.config.clock.now_ms();
        let mut saved = None;
        for deferred in current
            .into_iter()
            .flat_map(|c| c.prior_deferrals.iter().chain(c.deferred.iter()))
        {
            let Ok(value) = serde_json::from_str::<serde_json::Value>(&deferred.cause) else {
                continue;
            };
            let Ok(prior) = crate::refusal_receipt::decode_refusal(&deferred.cause) else {
                continue;
            };
            if bounded(&prior) {
                // Older causes have no timestamp. Their audit time is the
                // durable evidence of when the readiness refusal happened.
                since = since.min(
                    value["readiness_since_ms"]
                        .as_i64()
                        .unwrap_or(deferred.audit_at),
                );
                saved = Some(prior);
            }
        }
        let refusal = refusal.cloned().or(saved)?;
        let deadline = rt
            .staged_read(&live.run_id, |s| s.claim.as_ref().map(|c| c.deadline_at))
            .flatten()
            .map_or(i64::MAX, |at| rt.run_deadline(&live.run_id, at));
        Some((since, since.saturating_add(60_000).min(deadline), refusal))
    }

    fn defer_refusal(
        &self,
        rt: &Runtime,
        live: &LiveRun,
        current: Option<&crate::run_records::CallState>,
        attempt: Option<u64>,
        refusal: &basal_host::flow_refusal::FlowRefusal,
    ) -> Result<Option<(i64, String)>> {
        use basal_host::flow_refusal::RefusalReason;
        let grace = self.readiness_grace(rt, live, current, Some(refusal));
        if grace.is_none()
            && ((attempt.is_some() && refusal.readiness())
                || refusal.terminal()
                || refusal.grant_absent()
                || matches!(
                    refusal.reason,
                    RefusalReason::FlowScopeRequired | RefusalReason::AgentRetired
                ))
        {
            return Ok(None);
        }
        let mut cause =
            serde_json::to_value(refusal).map_err(|e| CoreError::Invalid(e.to_string()))?;
        let attempt = attempt.unwrap_or_else(|| {
            current.map_or(1, |c| {
                c.prior_deferrals.len() as u64 + u64::from(c.deferred.is_some()) + 1
            })
        });
        let mut retry_at = self.retry_at(rt, live, attempt, refusal);
        if let Some((since, until, _)) = grace {
            if self.config.clock.now_ms() >= until {
                return Ok(None);
            }
            // Keep this in the JSON cause: older builds ignore extra members,
            // while the binary deferred-record layout stays unchanged.
            cause["readiness_since_ms"] = since.into();
            retry_at = retry_at.min(until);
        }
        Ok(Some((retry_at, cause.to_string())))
    }

    fn retry_at(
        &self,
        rt: &Runtime,
        live: &LiveRun,
        attempt: u64,
        refusal: &basal_host::flow_refusal::FlowRefusal,
    ) -> i64 {
        if refusal.reason == basal_host::flow_refusal::RefusalReason::ConsentUnavailable {
            return i64::MAX;
        }
        let now = self.config.clock.now_ms();
        let shift = u32::try_from(attempt.saturating_sub(1))
            .unwrap_or(31)
            .min(31);
        let delay = rt
            .config
            .deferral_retry
            .saturating_mul(1u32 << shift)
            .min(rt.config.deferral_retry_max)
            .max(std::time::Duration::from_millis(
                refusal.retry_delay_ms(now),
            ));
        let deadline = rt
            .staged_read(&live.run_id, |s| s.claim.as_ref().map(|c| c.deadline_at))
            .flatten()
            .map_or(i64::MAX, |at| rt.run_deadline(&live.run_id, at));
        now.saturating_add(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX))
            .min(deadline)
    }
    fn runtime(&self) -> Result<Runtime> {
        Ok(Runtime {
            shared: self
                .shared
                .upgrade()
                .ok_or_else(|| CoreError::Unavailable("runtime stopped".into()))?,
            config: self.config.clone(),
        })
    }
}

impl Services {
    /// Waits until no activation thread but the caller's drives the run, or
    /// until `until`. False when one still did.
    fn wait_for_worker(&self, id: &str, until: Option<std::time::Instant>) -> Result<bool> {
        let rt = self.runtime()?;
        let mut workers = rt.shared.staged_workers.lock().unwrap();
        while workers
            .iter()
            .any(|((run, _), thread)| run == id && *thread != std::thread::current().id())
        {
            let stopped = &rt.shared.staged_stopped;
            workers = match until {
                None => stopped.wait(workers).unwrap(),
                Some(until) => {
                    let left = until.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        return Ok(false);
                    }
                    stopped.wait_timeout(workers, left).unwrap().0
                }
            };
        }
        Ok(true)
    }
}

impl CloseDriver for Services {
    fn stop_worker(&self, id: &str) -> Result<()> {
        self.wait_for_worker(id, None).map(|_| ())
    }
    fn stop_worker_by(&self, id: &str, until: std::time::Instant) -> Result<bool> {
        self.wait_for_worker(id, Some(until))
    }
    fn close_patience(&self) -> std::time::Duration {
        self.config.close_patience
    }
    fn continue_close(&self, job: Box<dyn FnOnce() + Send>) -> Result<()> {
        self.runtime()?.spawn(job);
        Ok(())
    }
    fn close_failed(&self, id: &str, error: CoreError) {
        if let Ok(rt) = self.runtime()
            && !rt.is_stopping()
        {
            rt.note_close_failure(id, error);
        }
    }
    fn closed(&self, id: &str) {
        if let Ok(rt) = self.runtime() {
            rt.clear_event_scope_warning(id);
            rt.shared.staged_owners.lock().unwrap().remove(id);
            rt.shared.signal.bump();
            if let Ok(run) = rt.run(id) {
                let _ = rt.release_unused_flow_routes_for(&run.flow_id);
                rt.wake_flow(&run.flow_id);
            }
        }
    }
}

struct Effects {
    live: LiveRun,
    now: i64,
    end_instance: bool,
    /// Whether prefrontal reads `repeats` in an owner notice.
    tells_repeats: bool,
    /// See [`woke_a_fonso`].
    delivered: bool,
    /// See [`secret_use_notice_code`].
    secret_use_notice_code: Option<String>,
    /// See [`refused_call`].
    refused_call: Option<String>,
    refusals: Vec<String>,
    audit_actor: Option<String>,
}
impl TerminalWrite for Effects {
    fn apply(&self, tx: &rusqlite::Transaction<'_>) -> Result<()> {
        if let Some(actor) = &self.audit_actor {
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            crate::reconcile::audit(tx, actor, "cancel", Some(&self.live.run_id), None, "")?;
        }
        let owns = crate::run_removal::same_incarnation(
            tx,
            &self.live.flow_id,
            self.live.template_incarnation,
        )?;
        if owns {
            crate::owner_notice::finish_run_staged(
                tx,
                &self.live.run_id,
                self.now,
                self.tells_repeats,
                self.delivered,
                self.secret_use_notice_code.as_deref(),
                self.refused_call.as_deref(),
            )?;
        }
        for body in &self.refusals {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body) VALUES(?1,'refusal_committed',?2,?3)",
                params![self.now, self.live.flow_id, body],
            )?;
        }
        // A terminal denied run must not end the successor's instance.
        if owns && self.end_instance && !is_run_denied(tx, &self.live.run_id)? {
            let current: Option<i64> = tx
                .query_row(
                    "SELECT incarnation FROM template_instances WHERE flow_id=?1",
                    [&self.live.flow_id],
                    |r| r.get(0),
                )
                .optional()?;
            if current.is_some() && current == self.live.template_incarnation {
                crate::templates::end(tx, &self.live.flow_id, self.now)?;
            }
        }
        Ok(())
    }
}
impl TerminalEffects for Services {
    fn uncaught_refusal(&self, position: u64) {
        let _ = self.uncaught.set(position);
    }
    fn capture(
        &self,
        live: &LiveRun,
        state: &State,
        terminal: RunState,
    ) -> Result<Box<dyn TerminalWrite>> {
        // The run's lock is held here, so this must not ask the daemon.
        let tells_repeats = terminal != RunState::Succeeded
            && self.runtime().is_ok_and(|rt| {
                rt.shared
                    .host
                    .core_capability_at_hand(crate::owner_cards::OWNER_CARDS_V1)
            });
        let secret_use_notice_code = secret_use_notice_code(state);
        if terminal == RunState::Succeeded
            && let Some(code) = &secret_use_notice_code
        {
            // The script dealt with the refusal, so its owner gets no notice.
            tracing::warn!(
                target: "runtime",
                flow_id = %live.flow_id,
                version = live.flow_version,
                run_id = %live.run_id,
                %code,
                "a run succeeded although the automation could not use the saved key for a request; check the request and its permission"
            );
        }
        let mut refusals = Vec::new();
        for call in state.calls.values().filter(|c| c.arrival.is_some()) {
            if let (Some(intent), Some(deferred)) = (&call.intent, &call.deferred)
                && let Ok(refusal) = crate::refusal_receipt::decode_refusal(&deferred.cause)
            {
                let saved =
                    crate::refusal_receipt::SavedRefusal::new(&request(live, intent)?, &refusal)?;
                refusals.push(
                    serde_json::to_string(&saved).map_err(|e| CoreError::Invalid(e.to_string()))?,
                );
            }
        }
        Ok(Box::new(Effects {
            live: live.clone(),
            now: self.config.clock.now_ms(),
            end_instance: live.end_instance
                || state.calls.values().any(|c| {
                    c.identity.kind == CallKind::Primitive(Primitive::InstanceEnd)
                        && c.arrival
                            .as_ref()
                            .is_some_and(|a| a.settlement == Settlement::Fulfilled)
                }),
            tells_repeats,
            delivered: woke_a_fonso(state),
            secret_use_notice_code,
            refused_call: self
                .uncaught
                .get()
                .and_then(|position| refused_call(state, *position)),
            refusals,
            audit_actor: self.audit_actor.clone(),
        }))
    }
}

/// Whether prefrontal has stored a digest of this run that wakes its recipient.
fn woke_a_fonso(state: &State) -> bool {
    let read = |text: &JsonText| serde_json::from_str::<serde_json::Value>(text.as_str()).ok();
    state.calls.values().any(|call| {
        call.identity.kind == CallKind::Primitive(Primitive::SinkDigest)
            && read(&call.identity.args).is_some_and(|args| args["action"] == "wake")
            && call.arrival.as_ref().is_some_and(|arrival| {
                arrival.settlement == Settlement::Fulfilled
                    && read(&arrival.value).is_some_and(|reply| reply["disposition"] == "stored")
            })
    })
}

/// The last `not_found` or `credential_replaced` from a rejected fetch with a
/// declared key. These codes warrant a notice on the first failed run.
fn secret_use_notice_code(state: &State) -> Option<String> {
    let read = |text: &JsonText| serde_json::from_str::<serde_json::Value>(text.as_str()).ok();
    state.calls.values().rev().find_map(|call| {
        if call.identity.kind != CallKind::Primitive(Primitive::NetFetch) {
            return None;
        }
        let arrival = call
            .arrival
            .as_ref()
            .filter(|arrival| arrival.settlement == Settlement::Rejected)?;
        read(&call.identity.args)?["options"].get("secret")?;
        let code = read(&arrival.value)?["code"].as_str()?.to_owned();
        basal_host::secrets::is_key_unavailable_or_replaced(&code).then_some(code)
    })
}

/// What the owner reads instead of `script` if the script failed with the
/// refusal of its call at `position`: `script:<module>.<code>`. `None` for a call
/// that names no module, and for anything but plain words, because the provider
/// writes the code and a notice must not carry private text.
fn refused_call(state: &State, position: u64) -> Option<String> {
    let call = state.calls.get(&position)?;
    let (CallKind::Op { module, .. } | CallKind::OpFor { module, .. }) = &call.identity.kind else {
        return None;
    };
    let arrival = call
        .arrival
        .as_ref()
        .filter(|arrival| arrival.settlement == Settlement::Rejected)?;
    let value: serde_json::Value = serde_json::from_str(arrival.value.as_str()).ok()?;
    let code = value["code"].as_str()?;
    let word = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_';
    let plain = !module.is_empty()
        && module.bytes().all(|b| word(b) || b == b'-')
        && !code.is_empty()
        && code.bytes().all(word);
    let told = format!("script:{module}.{code}");
    (plain && told.len() <= crate::owner_notice::MAX_ERROR_KIND_BYTES).then_some(told)
}

fn request(live: &LiveRun, intent: &Intent) -> Result<CallRequest> {
    let mut kind = intent.call.kind.clone();
    // Journaled calls have already passed the approved grant check. Keep the
    // worker's original call identity for replay, but route to today's module.
    if let CallKind::Op { module, .. } | CallKind::OpFor { module, .. } = &mut kind
        && module == crate::manifest::LEGACY_PREFRONTAL
    {
        *module = basal_host::core_identity::CORE_MODULE.into();
    }
    Ok(CallRequest {
        flow_id: live.flow_id.clone(),
        flow_version: Some(live.flow_version),
        run_id: live.run_id.clone(),
        position: intent.call.position,
        kind,
        args: intent.frozen_request.clone(),
        idempotency_key: intent.idempotency_key.clone().unwrap_or_else(|| {
            crate::ids::idempotency_key(&live.flow_id, &live.run_id, intent.call.position)
        }),
        attempt: u32::try_from(intent.attempts)
            .map_err(|_| CoreError::Invalid("attempt overflow".into()))?,
    })
}

fn arrival(
    position: u64,
    outcome: HostOutcome,
    reservation: Option<&crate::run_records::Reservation>,
) -> Arrival {
    let value: Option<serde_json::Value> = serde_json::from_str(outcome.value.as_str()).ok();
    // Legacy journal conversion (run_cutover/convert.rs) can put both token
    // and dollar limits in one reservation.
    let cost_micros = reservation
        .filter(|r| r.cost_micros > 0 || r.input_tokens.saturating_add(r.output_tokens) == 0)
        .map(|r| {
            (crate::classify_cost::charge(
                r.cost_micros as f64 / 1_000_000.0,
                value.as_ref(),
                value
                    .as_ref()
                    .and_then(|v| crate::classify_cost::refusal_code(outcome.settlement, v)),
            ) * 1_000_000.0)
                .ceil() as u64
        });
    let usage = outcome.usage.map(|u| {
        let input = u
            .input_tokens
            .unwrap_or(0)
            .saturating_add(u.cache_write_tokens.unwrap_or(0));
        let output = u.output_tokens.unwrap_or(0);
        let missing =
            u.input_tokens.is_none() || u.cache_write_tokens.is_none() || u.output_tokens.is_none();
        let reserved = reservation.map_or(0, |r| r.input_tokens.saturating_add(r.output_tokens));
        crate::run_records::Usage {
            input_tokens: if missing {
                input.max(reserved.saturating_sub(output))
            } else {
                input
            },
            output_tokens: output,
        }
    });
    Arrival {
        position,
        arrival_seq: 0,
        outcome: if outcome.settlement == Settlement::Fulfilled {
            "fulfilled"
        } else {
            "rejected"
        }
        .into(),
        value_hash: crate::ids::payload_hash(outcome.settlement, &outcome.value),
        settlement: outcome.settlement,
        value: outcome.value,
        handle: None,
        usage,
        cost_micros,
        kv_effect: None,
        durability: ArrivalDurability::default(),
    }
}

impl run_driver::Services for Services {
    fn spawn_dispatch(&self, job: Box<dyn FnOnce() + Send>) -> Result<()> {
        // Register the handle without capturing this temporary Runtime in the
        // job. Its services adapter holds only a weak reference to runtime state.
        self.runtime()?.spawn(job);
        Ok(())
    }
    fn wake_after_dispatch(&self) {
        if let Ok(rt) = self.runtime() {
            rt.shared.signal.bump();
        }
    }
    fn removed(&self, live: &LiveRun) -> Result<bool> {
        let rt = self.runtime()?;
        rt.store().read(|c| crate::run_removal::removed(c, live))
    }
    fn install(&self, live: &LiveRun) -> Result<Gate> {
        self.runtime()?.check_install_gate(live)
    }
    fn prepare(
        &self,
        live: &LiveRun,
        call: &HostCall,
        view: &PrepareView,
        budgets: &run_driver::Budgets,
    ) -> Result<Prepared> {
        let rt = self.runtime()?;
        if let Some(reason) = rt.store().read(|c| {
            if is_run_denied(c, &live.run_id)? {
                Ok(Some(RUN_DENIED.into()))
            } else if crate::run_removal::removed(c, live)? {
                Ok(Some("the flow instance was removed".into()))
            } else {
                crate::install::revocation(c, &live.flow_id, live.flow_version)
            }
        })? {
            let args = serde_json::from_str::<serde_json::Value>(call.args.as_str()).ok();
            return Ok(Prepared::Revoked {
                class: view.current.as_ref().map_or_else(
                    || rt.class_of(&call.kind, args.as_ref()),
                    |c| c.identity.class,
                ),
                reason,
            });
        }
        // Calls with intents reach the cutoff in dispatch, where earlier
        // ambiguous sends cannot be mistaken for provably unsent refusals.
        if let Some((_, until, refusal)) =
            self.readiness_grace(&rt, live, view.current.as_ref(), None)
            && self.config.clock.now_ms() >= until
            && view.current.as_ref().is_some_and(|c| c.intent.is_none())
        {
            return Ok(Prepared::Refused {
                class: view
                    .current
                    .as_ref()
                    .expect("saved refusal has a call")
                    .identity
                    .class,
                value: refusal.outcome().value,
                notify: false,
            });
        }
        let bytes = view.journal_bytes;
        if view.current.is_none()
            && (view.call_count >= rt.config.limits.max_calls
                || bytes.saturating_add(call.args.len() as u64)
                    > rt.config.limits.max_journal_bytes)
        {
            return Err(CoreError::Worker(
                "run_limit: the run reached its call or replay-size limit".into(),
            ));
        }
        let pinned = self.pinned(&rt, live)?;
        // A run that was closed meanwhile has no deadline to give to a call.
        let deadline_at = if rt
            .store()
            .read(|c| crate::run_readers::ended(c, &live.run_id))?
        {
            None
        } else {
            view.deadline_at.map(|at| rt.run_deadline(&live.run_id, at))
        };
        let mut manifest = &pinned.manifest;
        let bound;
        let mut lost_folders = Vec::new();
        if manifest.params.is_some() {
            let mut guards: Vec<basal_host::builtins::TemplateRoot> =
                serde_json::from_value(live.grant_guards.clone())
                    .map_err(|e| CoreError::Corrupt(e.to_string()))?;
            if crate::project_folders::bounds_call(manifest, &call.kind) {
                match rt.recent_project_folders() {
                    Ok(folders) => {
                        lost_folders =
                            crate::project_folders::narrow(manifest, &mut guards, &folders);
                    }
                    // Not knowing the projects is no reason to refuse the path
                    // or to fail the run: wait as for an unregistered scope.
                    Err(_) => {
                        let refusal = basal_host::flow_refusal::FlowRefusal::new(
                            basal_host::flow_refusal::RefusalReason::ProjectFoldersUnavailable,
                            "entorhinal",
                            &call.kind.to_string(),
                        );
                        let class = rt.class_of(&call.kind, None);
                        return Ok(
                            match self.defer_refusal(
                                &rt,
                                live,
                                view.current.as_ref(),
                                None,
                                &refusal,
                            )? {
                                Some((retry_not_before, cause)) => Prepared::Deferred {
                                    class,
                                    cause,
                                    retry_not_before,
                                },
                                None => Prepared::Refused {
                                    class,
                                    value: refusal.outcome().value,
                                    notify: false,
                                },
                            },
                        );
                    }
                }
            }
            let mut effective = manifest.clone();
            crate::templates::effective_instance(&mut effective, &live.params_input, &guards);
            bound = effective;
            manifest = &bound;
        }
        let effective_call = if let CallKind::Op { module, op } | CallKind::OpFor { module, op } =
            &call.kind
            && module == crate::manifest::LEGACY_PREFRONTAL
        {
            if !manifest.legacy_prefrontal_ops.contains(op) {
                return Ok(Prepared::Refused {
                    class: StoredClass::Mutation,
                    value: crate::authorize::Refusal::denied("the module is now `prefrontal`")
                        .outcome()
                        .value,
                    notify: false,
                });
            }
            let mut effective = call.clone();
            if let CallKind::Op { module, .. } | CallKind::OpFor { module, .. } =
                &mut effective.kind
            {
                *module = basal_host::core_identity::CORE_MODULE.into();
            }
            Some(effective)
        } else {
            None
        };
        let effective_call = effective_call.as_ref().unwrap_or(call);
        if matches!(call.kind, CallKind::Op { .. }) && pinned.policies.get().is_none() {
            let policies = rt
                .store()
                .read(|c| crate::classify_cost::load(c, &live.flow_id, live.flow_version))?;
            let _ = pinned.policies.set(policies);
        }
        let lease = Lease {
            run_id: live.run_id.clone(),
            generation: view.generation,
            owner: rt.config.owner.clone(),
        };
        let preparation = CallPreparation {
            rt: &rt,
            lease: &lease,
            live,
            code_hash: &pinned.code_hash,
            deadline_at,
            manifest,
            owner: pinned.owner.as_deref(),
            tool_policies: pinned.policies.get(),
            view,
        }
        .prepare(effective_call);
        let mut prepared = match preparation {
            Ok(prepared) => prepared,
            Err(mut refusal) => {
                if refusal.code == crate::authorize::codes::DENIED
                    && !lost_folders.is_empty()
                    && let Ok(args) = serde_json::from_str(call.args.as_str())
                    && let Some(lost) = crate::project_folders::lost_access(&lost_folders, &args)
                {
                    refusal = lost;
                }
                let reason = match refusal.code.as_str() {
                    "no_flow_scope" => Some(basal_host::flow_refusal::RefusalReason::NoFlowScope),
                    "target_flow_unsupported" => {
                        Some(basal_host::flow_refusal::RefusalReason::TargetFlowUnsupported)
                    }
                    _ => None,
                };
                if let Some(reason) = reason {
                    let provider = refusal.module.clone().unwrap_or_else(|| "basal".into());
                    let action = match &call.kind {
                        CallKind::Op { op, .. } | CallKind::OpFor { op, .. } => op.clone(),
                        kind => kind.to_string(),
                    };
                    let refusal =
                        basal_host::flow_refusal::FlowRefusal::new(reason, &provider, &action);
                    rt.store()
                        .write(|tx| crate::flow_scope::health(tx, &live.flow_id, &refusal))?;
                    if let Some((retry_not_before, cause)) =
                        self.defer_refusal(&rt, live, view.current.as_ref(), None, &refusal)?
                    {
                        return Ok(Prepared::Deferred {
                            class: rt.class_of(&effective_call.kind, None),
                            cause,
                            retry_not_before,
                        });
                    }
                }
                return Ok(Prepared::Refused {
                    class: rt.class_of(&effective_call.kind, None),
                    value: refusal.outcome().value,
                    notify: false,
                });
            }
        };
        if bytes.saturating_add(
            (if view.current.is_some() {
                0
            } else {
                call.args.len()
            } + prepared.request.as_ref().map_or(0, JsonText::len)) as u64,
        ) > rt.config.limits.max_journal_bytes
        {
            return Err(CoreError::Worker(
                "run_limit: the run reached its replay-size limit".into(),
            ));
        }
        let class = if prepared.classify_cost {
            StoredClass::Mutation
        } else {
            match &effective_call.kind {
                CallKind::Op { module, op } | CallKind::OpFor { module, op } => {
                    if let Some(class) = rt.shared.host.known_class(&effective_call.kind) {
                        class.into()
                    } else {
                        // The operation was found when the call was authorized,
                        // but the catalog can't be read any more, as when the
                        // daemon is stopping. The class recorded here decides
                        // whether a lost reply can be asked for again, so wait
                        // for the catalog instead of guessing.
                        prepared.deferred.get_or_insert_with(|| {
                            basal_host::flow_refusal::FlowRefusal::new(
                                basal_host::flow_refusal::RefusalReason::CatalogUnavailable,
                                module,
                                op,
                            )
                        });
                        rt.class_of(&effective_call.kind, None)
                    }
                }
                kind => rt.class_of(kind, prepared.args.as_ref()),
            }
        };
        if class != StoredClass::Sync
            && rt
                .store()
                .read(|c| crate::install::is_disabled(c, &live.flow_id))?
        {
            return Ok(Prepared::Refused {
                class,
                value: crate::preparation::disabled_refusal().outcome().value,
                notify: false,
            });
        }
        let mut cost_micros = 0;
        if prepared.classify_cost {
            let hosts = rt.shared.staged_hosts.as_ref().unwrap();
            // Whole microdollars, converted as `accounting::check` does. In
            // floating point 0.10 - 0.09 is a little more than 0.01, and the
            // check would refuse a reservation of all that seems left.
            let remaining = hosts.registry().accounting_read(&live.flow_id, rt.store(), |conn, runs| {
                let committed = crate::run_driver::accounting::micros(crate::classify_cost::spent(conn, "flow", &live.run_id)?)?;
                let own: u64 = runs.get(&live.run_id).into_iter().flatten().filter(|r| r.window.0.starts_with("cost:")).map(|r| r.amount).sum();
                let mut remaining = budgets.cost_micros.saturating_sub(committed).saturating_sub(own);
                if let Some((ms, cap)) = budgets.cost_window {
                    let floor = self.now_ms().saturating_sub(ms);
                    let committed: f64 = conn.query_row("SELECT COALESCE(SUM(COALESCE(charged,reserved)),0) FROM classify_costs WHERE kind='flow' AND flow_id=?1 AND created_at>?2", params![live.flow_id,floor], |r| r.get(0))?;
                    let pending: u64 = runs.values().flatten().filter(|r| r.window.0.starts_with("cost:") && r.audit_at > floor).map(|r|r.amount).sum();
                    let committed = crate::run_driver::accounting::micros(committed)?;
                    remaining = remaining.min(cap.saturating_sub(committed).saturating_sub(pending));
                }
                Ok(remaining)
            })?;
            if remaining == 0 {
                return Ok(Prepared::Refused {
                    class,
                    value: JsonText::new(serde_json::json!({"code":"budget_exhausted","message":"model tool dollar cap exhausted","budget":"model_cost_usd","reason":"model_cost_usd"}).to_string()).expect("bounded model tool refusal"),
                    notify: false,
                });
            }
            let mut input = prepared.args.clone().unwrap_or(serde_json::Value::Null);
            if !input.is_object() {
                return Ok(Prepared::Refused {
                    class,
                    value: crate::kv::rejection(
                        "invalid_params",
                        "model tool arguments must be an object",
                    )
                    .value,
                    notify: false,
                });
            }
            crate::classify_cost::clamp(&mut input, remaining as f64 / 1_000_000.0);
            let Some(reserved) = input["max_cost_usd"]
                .as_f64()
                .filter(|n| n.is_finite() && *n >= 0.0 && *n * 1_000_000.0 <= u64::MAX as f64)
            else {
                return Ok(Prepared::Refused {
                    class,
                    value: crate::kv::rejection(
                        "invalid_params",
                        "max_cost_usd must be non-negative",
                    )
                    .value,
                    notify: false,
                });
            };
            cost_micros = ((reserved * 1_000_000.0).ceil() as u64).min(remaining);
            prepared.request = Some(crate::run_readers::json(&input)?);
        }
        if let Some(deferred) = prepared.deferred {
            return Ok(
                match self.defer_refusal(&rt, live, view.current.as_ref(), None, &deferred)? {
                    Some((retry_not_before, cause)) => Prepared::Deferred {
                        class,
                        cause,
                        retry_not_before,
                    },
                    None => Prepared::Refused {
                        class,
                        value: deferred.outcome().value,
                        notify: false,
                    },
                },
            );
        }
        match class {
            StoredClass::Sync => {
                let now = matches!(call.kind, CallKind::Primitive(Primitive::Now));
                // Script time comes from the host; the configured runtime clock
                // drives admission, deadlines and maintenance independently.
                let clock_ms = now.then(|| rt.shared.host.now_ms() as i64);
                let value = clock_ms
                    .map_or_else(|| rt.shared.host.random().to_string(), |ms| ms.to_string());
                Ok(Prepared::Sync {
                    value: JsonText::new(value).map_err(|e| CoreError::Invalid(e.to_string()))?,
                    clock_ms,
                })
            }
            StoredClass::Local => {
                if call.kind == CallKind::Primitive(Primitive::InstanceEnd) {
                    if prepared
                        .args
                        .as_ref()
                        .is_none_or(|v| !v.as_object().is_some_and(|o| o.is_empty()))
                    {
                        return Ok(Prepared::Refused {
                            class,
                            value: crate::kv::rejection(
                                "invalid_arguments",
                                "instance.end takes no arguments",
                            )
                            .value,
                            notify: false,
                        });
                    }
                    if live.template_incarnation.is_none() {
                        return Ok(Prepared::Refused {
                            class,
                            value: crate::kv::rejection(
                                "not_a_template_instance",
                                "only template instances may end themselves",
                            )
                            .value,
                            notify: false,
                        });
                    }
                    Ok(Prepared::Local {
                        value: JsonText::new("true").expect("static JSON"),
                        effect: None,
                    })
                } else {
                    Ok(Prepared::Kv(rt.config.kv))
                }
            }
            _ => {
                let now = self.now_ms();
                let window_ms = i64::try_from(rt.config.rate.window.as_millis())
                    .map_err(|_| CoreError::Invalid("invalid rate window".into()))?;
                let reservation = prepared
                    .classify_cost
                    .then(|| crate::run_records::Reservation {
                        input_tokens: 0,
                        output_tokens: 0,
                        cost_micros,
                        window_start: crate::rate::window_start(
                            now,
                            crate::run_driver::accounting::COST_BUCKET_MS,
                        ),
                    });
                Ok(Prepared::Remote(Box::new(Intent {
                    call: CallIdentity::new(call.clone(), class),
                    idempotency_key: Some(crate::ids::idempotency_key(
                        &live.flow_id,
                        &live.run_id,
                        call.position,
                    )),
                    frozen_request: prepared.request.unwrap_or_else(|| call.args.clone()),
                    attempts: 1,
                    dispatch_count_window: Some(DispatchCount {
                        window_start: now.div_euclid(window_ms) * window_ms,
                        count: 1,
                    }),
                    audit_at: now,
                    reservation,
                })))
            }
        }
    }
    fn dispatch(&self, live: &LiveRun, intent: &Intent) -> Result<Reply> {
        let rt = self.runtime()?;
        let mut request = request(live, intent)?;
        if matches!(request.kind, CallKind::OpFor { .. }) {
            // The computer may have slept since the call was prepared, and the
            // run's deadline moves with that. An access record for the old one
            // would be refused as ended.
            let stored = rt
                .staged_read(&live.run_id, |s| s.claim.as_ref().map(|c| c.deadline_at))
                .flatten();
            if let Some(stored) = stored {
                let mut envelope: serde_json::Value =
                    serde_json::from_str(request.args.as_str())
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                envelope
                    .as_object_mut()
                    .ok_or_else(|| CoreError::Corrupt("target envelope is not an object".into()))?
                    .insert(
                        "expires_at_ms".into(),
                        rt.run_deadline(&live.run_id, stored).into(),
                    );
                request.args = JsonText::new(envelope.to_string())
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
            }
        }
        let class = match intent.call.class {
            StoredClass::Query => CallClass::Query,
            class => CallClass::Mutation {
                honours_idempotency_keys: class == StoredClass::KeyedMutation,
            },
        };
        let call = rt
            .staged_read(&live.run_id, |s| {
                s.calls.get(&intent.call.position).cloned()
            })
            .flatten()
            .ok_or_else(|| CoreError::Corrupt("authorized call is absent from its actor".into()))?;
        let maybe_sent = if intent.call.class != StoredClass::Query && call.prior_maybe_sent() {
            Some(call.ambiguous_reason())
        } else {
            None
        };
        if let Some((_, until, refusal)) = self.readiness_grace(&rt, live, Some(&call), None)
            && self.config.clock.now_ms() >= until
        {
            return Ok(match maybe_sent {
                Some(reason) => Reply::Unknown(reason.as_str().into()),
                None => Reply::Refused(Box::new(refusal)),
            });
        }
        // One invocation owns exactly one host send. A retry must return to the
        // actor for another checked, counted and synced Intent with the same key.
        if matches!(request.kind, CallKind::RetiredModel(_)) {
            return Err(CoreError::Corrupt(
                "a retired model call cannot dispatch".into(),
            ));
        }
        let route = rt.run_route(&live.flow_id, Some(live.flow_version), &live.run_id)?;
        let response = rt
            .shared
            .host
            .dispatch_classified_on_route(&request, class, &route);
        if rt.is_stopping() {
            return Err(CoreError::Cut);
        }
        let answer = match response {
            Ok(reply) => Ok(reply),
            Err(TransportError::CatalogWaiting) => {
                return Ok(Reply::Deferred(crate::run_records::Deferred {
                    position: intent.call.position,
                    retry_not_before: self.catalog_retry_at(),
                    cause: "awaiting local Catalog confirmation".into(),
                    audit_at: intent.audit_at,
                    proven_unsent: true,
                    refund_dispatch: true,
                    attempt: None,
                }));
            }
            Err(TransportError::Refused(refusal)) => {
                if refusal.reason == basal_host::flow_refusal::RefusalReason::NoFlowScope {
                    rt.warn_missing_flow_scope(
                        &live.flow_id,
                        &live.run_id,
                        &route,
                        &refusal.provider,
                        &refusal.action,
                        None,
                    );
                }
                Err(refusal)
            }
            Err(TransportError::ScopeCut { .. }) if intent.call.class != StoredClass::Query => {
                return Ok(Reply::ScopeCut);
            }
            Err(error) => {
                let scope_cut = matches!(error, TransportError::ScopeCut { .. });
                let (sent, detail) = match error {
                    TransportError::Unavailable { sent, detail } => (sent, detail),
                    TransportError::ScopeCut { detail } => (
                        basal_host::Sent::Maybe(basal_host::UnknownReason::ConnectionLost),
                        detail,
                    ),
                    TransportError::Refused(_) | TransportError::CatalogWaiting => {
                        unreachable!("handled typed pre-dispatch results")
                    }
                };
                let proven_unsent = sent == basal_host::Sent::Never;
                let safe = intent.call.class.safe_to_resend() || proven_unsent;
                if safe && call.transport_failures() < u64::from(rt.config.unavailable_retries) {
                    let now = self.now_ms();
                    let cause = match sent {
                        basal_host::Sent::Never => "transport did not send the call".to_owned(),
                        basal_host::Sent::Maybe(reason) => reason.as_str().to_owned(),
                    };
                    return Ok(Reply::Deferred(crate::run_records::Deferred {
                        position: intent.call.position,
                        retry_not_before: if scope_cut {
                            now
                        } else {
                            now.saturating_add(
                                i64::try_from(rt.config.retry_backoff.as_millis())
                                    .unwrap_or(i64::MAX),
                            )
                        },
                        cause,
                        audit_at: now,
                        proven_unsent,
                        refund_dispatch: false,
                        attempt: Some(intent.attempts),
                    }));
                }
                if intent.call.class != StoredClass::Query
                    && (!proven_unsent || maybe_sent.is_some())
                {
                    let reason = if intent.call.class.safe_to_resend() {
                        basal_host::UnknownReason::RetriesExhausted
                    } else {
                        match sent {
                            basal_host::Sent::Maybe(reason) => reason,
                            basal_host::Sent::Never => {
                                maybe_sent.unwrap_or(basal_host::UnknownReason::BasalRestarted)
                            }
                        }
                    };
                    return Ok(Reply::Unknown(reason.as_str().into()));
                }
                let outcome = crate::runtime::unavailable_rejection(&detail);
                let mut arrived = arrival(
                    intent.call.position,
                    rt.cap_result(&outcome).unwrap_or(outcome),
                    intent.reservation.as_ref(),
                );
                if proven_unsent && maybe_sent.is_none() {
                    arrived.usage = Some(crate::run_records::Usage {
                        input_tokens: 0,
                        output_tokens: 0,
                    });
                    arrived.cost_micros = Some(0);
                }
                return Ok(Reply::Completed(arrived));
            }
        };
        if answer.is_ok() {
            self.acknowledgements
                .lock()
                .unwrap()
                .insert((live.run_id.clone(), intent.call.position), request.clone());
        }
        if let Err(refusal) = &answer
            && maybe_sent.is_some()
            && intent.call.class != StoredClass::Query
        {
            if refusal.grant_absent() {
                rt.store().write(|tx| {
                    crate::grant_loss::record_staged(
                        tx,
                        &live.flow_id,
                        &live.run_id,
                        refusal,
                        self.now_ms(),
                    )
                })?;
            } else if refusal.reason == basal_host::flow_refusal::RefusalReason::AgentRetired {
                let target = rt.retirement_target_id(&request);
                rt.store().write(|tx| {
                    crate::grant_loss::record_retirement_staged(
                        tx,
                        &request,
                        refusal,
                        self.now_ms(),
                        target.as_deref(),
                    )?;
                    crate::install::disable(
                        tx,
                        &live.flow_id,
                        &crate::install::Actor::Core,
                        "agent_retired",
                        self.now_ms(),
                    )
                    .map_err(|e| CoreError::Invalid(e.to_string()))
                })?;
            }
            return Ok(Reply::Unknown(
                maybe_sent.expect("checked prior send").as_str().into(),
            ));
        }
        if let Err(refusal) = &answer
            && let Some((retry_not_before, cause)) =
                self.defer_refusal(&rt, live, Some(&call), Some(intent.attempts), refusal)?
        {
            return Ok(Reply::Deferred(crate::run_records::Deferred {
                position: intent.call.position,
                retry_not_before,
                cause,
                audit_at: intent.audit_at,
                proven_unsent: true,
                refund_dispatch: true,
                attempt: None,
            }));
        }
        match answer {
            Ok(Dispatched::Accepted { handle }) => Ok(Reply::Accepted(handle)),
            Ok(Dispatched::Completed(outcome)) => {
                let report = outcome.usage.map(crate::run_records::UsageReport::from);
                let arrival = arrival(
                    intent.call.position,
                    rt.cap_result(&outcome).unwrap_or(outcome),
                    intent.reservation.as_ref(),
                );
                Ok(if let Some(report) = report {
                    Reply::Measured(arrival, report)
                } else {
                    Reply::Completed(arrival)
                })
            }
            Err(refusal) => {
                if refusal.readiness() {
                    rt.store()
                        .write(|tx| crate::flow_scope::health(tx, &live.flow_id, &refusal))?;
                }
                // A replaced version's call doesn't wait for the permission. Its
                // script gets the refusal like any other.
                if refusal.grant_absent()
                    && rt.store().write(|tx| {
                        crate::grant_loss::record_staged(
                            tx,
                            &live.flow_id,
                            &live.run_id,
                            &refusal,
                            self.now_ms(),
                        )
                    })?
                {
                    return Ok(Reply::Deferred(crate::run_records::Deferred {
                        position: intent.call.position,
                        retry_not_before: i64::MAX,
                        cause: serde_json::to_string(&refusal)
                            .map_err(|e| CoreError::Invalid(e.to_string()))?,
                        audit_at: intent.audit_at,
                        proven_unsent: true,
                        refund_dispatch: true,
                        attempt: None,
                    }));
                }
                if refusal.reason == basal_host::flow_refusal::RefusalReason::AgentRetired {
                    let target = rt.retirement_target_id(&request);
                    rt.store().write(|tx| {
                        crate::grant_loss::record_retirement_staged(
                            tx,
                            &request,
                            &refusal,
                            self.now_ms(),
                            target.as_deref(),
                        )?;
                        crate::install::disable(
                            tx,
                            &live.flow_id,
                            &crate::install::Actor::Core,
                            "agent_retired",
                            self.now_ms(),
                        )
                        .map_err(|e| CoreError::Invalid(e.to_string()))
                    })?;
                }
                self.acknowledgements
                    .lock()
                    .unwrap()
                    .insert((live.run_id.clone(), intent.call.position), request);
                Ok(Reply::Refused(Box::new(refusal)))
            }
        }
    }
    fn dispatch_committed(&self, live: &LiveRun, position: u64, _: Option<&str>) {
        if let Ok(rt) = self.runtime() {
            let request = self
                .acknowledgements
                .lock()
                .unwrap()
                .remove(&(live.run_id.clone(), position));
            if let Some(request) = request {
                rt.shared.host.dispatch_committed(&request);
            }
            // The engine isn't woken here. While the activation runs, its own
            // driver takes the reply; once it has ended, the dispatch thread
            // calls `wake_after_dispatch`.
        }
    }
    fn refusal_committed(&self, live: &LiveRun, position: u64) {
        if let Ok(rt) = self.runtime()
            && let Some(call) = rt
                .staged_read(&live.run_id, |s| s.calls.get(&position).cloned())
                .flatten()
            && let Some(intent) = &call.intent
            && let Some(deferred) = &call.deferred
            && let Ok(refusal) = serde_json::from_str(&deferred.cause)
        {
            let saved = self
                .acknowledgements
                .lock()
                .unwrap()
                .remove(&(live.run_id.clone(), position));
            if let Some(request) = saved.or_else(|| request(live, intent).ok()) {
                rt.shared.host.refusal_committed(&request, &refusal);
            }
        }
    }
    fn dispatch_check(
        &self,
        tx: &rusqlite::Transaction<'_>,
        live: &LiveRun,
        intent: &Intent,
    ) -> Result<run_driver::DispatchCheck> {
        let rt = self.runtime()?;
        if rt.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        if is_run_denied(tx, &live.run_id)? {
            return Err(CoreError::Invalid(RUN_DENIED.into()));
        }
        if crate::run_removal::removed(tx, live)? {
            return Err(CoreError::Invalid("the flow instance was removed".into()));
        }
        if let Some(reason) = crate::install::revocation(tx, &live.flow_id, live.flow_version)? {
            return Err(CoreError::Invalid(reason));
        }
        if crate::standing::pin_catalog_wait(tx, &live.flow_id, live.flow_version)? {
            return Ok(run_driver::DispatchCheck::CatalogWaiting {
                retry_not_before: self.catalog_retry_at(),
            });
        }
        #[derive(serde::Deserialize)]
        struct FrozenTarget {
            agent: String,
        }
        let target = matches!(intent.call.kind, CallKind::OpFor { .. })
            .then(|| serde_json::from_str::<FrozenTarget>(intent.frozen_request.as_str()).ok())
            .flatten()
            .map(|target| target.agent);
        Ok(run_driver::DispatchCheck::Authorized(
            rt.retain_dispatch_scope(tx, live, intent.call.position, target)?
                .map(|guard| Box::new(guard) as Box<dyn Send>),
        ))
    }
    fn stopping(&self) -> bool {
        self.runtime().map_or(true, |rt| rt.is_stopping())
    }
    fn now_ms(&self) -> i64 {
        self.config.clock.now_ms()
    }
    fn slept_ms(&self) -> i64 {
        self.config.clock.slept_ms()
    }
    fn saturated(
        &self,
        tx: &rusqlite::Transaction<'_>,
        live: &LiveRun,
        reason: &str,
    ) -> Result<()> {
        if reason.starts_with("dispatch") {
            crate::rate::saturate_dispatch(
                tx,
                &live.flow_id,
                self.config.clock.now_ms(),
                &self.config.rate,
            )?;
        }
        Ok(())
    }
}

impl Services {
    fn catalog_retry_at(&self) -> i64 {
        self.config.clock.now_ms().saturating_add(
            i64::try_from(self.config.install_gate_retry.as_millis()).unwrap_or(i64::MAX),
        )
    }
}

impl Runtime {
    pub(crate) fn flush_staged_live_refusals(&self) -> Result<()> {
        let snapshots = self.log_states();
        for (id, state) in snapshots {
            let Some(live) = self.store().read(|c| {
                if is_run_denied(c, &id)? {
                    return Ok(None);
                }
                sql::live(c, &id)
            })?
            else {
                continue;
            };
            for call in state.calls.values().filter(|c| c.arrival.is_some()) {
                if let (Some(intent), Some(deferred)) = (&call.intent, &call.deferred)
                    && let Ok(refusal) = serde_json::from_str::<basal_host::flow_refusal::FlowRefusal>(
                        &deferred.cause,
                    )
                {
                    self.shared
                        .host
                        .refusal_committed(&request(&live, intent)?, &refusal);
                }
            }
        }
        Ok(())
    }
    fn publish_pending_runs(&self) -> Result<()> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let ids: Vec<String> = self.store().read(|c| {
            Ok(
                c.prepare("SELECT run_id FROM live_runs WHERE history_lost=0 ORDER BY admit_seq")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })?;
        let mut published = false;
        for id in ids {
            if hosts.registry().get(&id).is_none()
                && let Some(live) = self.store().read(|c| sql::live(c, &id))?
            {
                self.staged_driver(&id)?
                    .register(&live, Records::new(id, live.admitted_at, hosts.log.clone()))?;
                published = true;
            }
        }
        // The engine calls this after every tick and backlog drain. Signalling
        // an unchanged registry would wake the very pass doing the scan.
        if published {
            self.shared.signal.bump();
        }
        Ok(())
    }

    pub(crate) fn staged_tick_at(
        &self,
        now: jiff::Timestamp,
        config: &crate::schedule::SchedulerConfig,
        limits: &crate::schedule::AdmitLimits,
    ) -> Result<crate::schedule::TickReport> {
        if self.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        let ctx = crate::admission::AdmitContext {
            now_ms: now.as_millisecond(),
            rate: limits.rate,
            default_deadline_ms: limits.default_deadline_ms,
        };
        let report = self.staged_admission().tick_at(now, config, &ctx)?;
        self.publish_pending_runs()?;
        Ok(report)
    }

    pub(crate) fn staged_admit_events(
        &self,
        notices: &[crate::events::Notice],
    ) -> Result<crate::events::Report> {
        if self.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        let ctx = self.admit_context()?;
        self.staged_admission()
            .admit_events(notices, &ctx, || self.publish_pending_runs())
    }

    pub(crate) fn staged_drain_event_backlog(&self) -> Result<usize> {
        if self.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        let count = self
            .staged_admission()
            .drain_event_backlog(&self.admit_context()?)?;
        self.publish_pending_runs()?;
        Ok(count)
    }
    /// A disposable fixture uses the production startup path. Detail retention
    /// is enabled only after recovery and before the fixture admits any work.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_staged_scratch(
        store: Arc<crate::Store>,
        host: Arc<dyn basal_host::Host>,
        catalog: Arc<dyn basal_host::Catalog>,
        hooks: Arc<dyn crate::Hooks>,
        source: Option<Arc<dyn crate::channel::WorkerSource>>,
        config: Config,
        retain_detail: bool,
    ) -> Result<Self> {
        let runtime = Self::new(store, host, catalog, hooks, source, config)?;
        if retain_detail {
            runtime.retain_detail_for_test()?;
        }
        Ok(runtime)
    }

    pub(crate) fn staged_admission(&self) -> RunAdmission {
        RunAdmission::new_staged(
            self.shared.store.clone(),
            self.shared
                .staged_hosts
                .as_ref()
                .expect("staged runtime")
                .watermark
                .clone(),
            self.shared.hooks.clone(),
        )
    }
    pub(crate) fn configure_staged_decisions(&self) -> Result<()> {
        let services = Arc::new(Services {
            shared: Arc::downgrade(&self.shared),
            config: self.config.clone(),
            acknowledgements: Default::default(),
            audit_actor: None,
            pinned: Default::default(),
            uncaught: Default::default(),
        });
        self.shared
            .staged_hosts
            .as_ref()
            .expect("staged runtime")
            .configure_decisions(services.clone(), services)
    }
    pub(crate) fn staged_driver(&self, id: &str) -> Result<Arc<Driver>> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let mut budgets = hosts.budgets_for(id)?;
        budgets.dispatches = u64::from(self.config.rate.max_dispatches);
        budgets.dispatch_window_ms = i64::try_from(self.config.rate.window.as_millis())
            .map_err(|_| CoreError::Invalid("invalid rate window".into()))?;
        Ok(Driver::new_staged(
            self.shared.store.clone(),
            hosts.registry().clone(),
            Arc::new(Services {
                shared: Arc::downgrade(&self.shared),
                config: self.config.clone(),
                acknowledgements: Default::default(),
                audit_actor: None,
                pinned: Default::default(),
                uncaught: Default::default(),
            }),
            self.shared.hooks.clone(),
            budgets,
        ))
    }
    pub(crate) fn register_admission(&self, admission: &Admission) -> Result<()> {
        if let Admission::Admitted { run_id } = &admission {
            let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
            let live = self
                .store()
                .read(|c| sql::live(c, run_id))?
                .ok_or_else(|| CoreError::NoSuchRun(run_id.clone()))?;
            self.staged_driver(run_id)?.register(
                &live,
                Records::new(run_id.clone(), live.admitted_at, hosts.log.clone()),
            )?;
        }
        Ok(())
    }
    pub(crate) fn publish_admission(&self, admission: Admission) -> Result<Admission> {
        self.register_admission(&admission)?;
        self.shared.signal.bump();
        Ok(admission)
    }
    /// Seed committed work without notifying the engine, so wake tests can
    /// identify the separate lifecycle signal that releases a sleeping loop.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture_admit_without_wake(
        &self,
        flow: &str,
        id: &str,
        trigger: JsonText,
    ) -> Result<Admission> {
        let admission =
            self.staged_admission()
                .admit_trigger(flow, id, trigger, &self.admit_context()?)?;
        self.register_admission(&admission)?;
        Ok(admission)
    }
    pub(crate) fn staged_admit(&self, spec: &TriggerSpec) -> Result<Admission> {
        let approved = self
            .store()
            .read(|c| crate::install::approved(c, &spec.flow_id))?;
        if approved
            .as_ref()
            .is_none_or(|a| a.script != spec.script || a.manifest != spec.manifest)
        {
            return Ok(Admission::NotApproved);
        }
        self.staged_admit_trigger(&spec.flow_id, &spec.trigger_id, spec.trigger.clone())
    }
    pub(crate) fn staged_admit_trigger(
        &self,
        flow: &str,
        trigger_id: &str,
        trigger: JsonText,
    ) -> Result<Admission> {
        if self.is_stopping() {
            return Err(CoreError::Unavailable(
                "runtime stopped for recovery".into(),
            ));
        }
        self.publish_admission(self.staged_admission().admit_trigger(
            flow,
            trigger_id,
            trigger,
            &self.admit_context()?,
        )?)
    }
    pub(crate) fn staged_retrigger(&self, id: &str) -> Result<Admission> {
        self.publish_admission(
            self.staged_admission()
                .retrigger(id, &self.admit_context()?)?,
        )
    }
    pub(crate) fn staged_snapshot(&self, id: &str) -> Option<State> {
        self.shared
            .staged_hosts
            .as_ref()?
            .registry()
            .get(id)
            .map(|r| r.reader_snapshot().3)
    }
    /// Like [`Self::staged_snapshot`], but reads the live state in place
    /// instead of copying the whole call history. `read` must not block.
    pub(crate) fn staged_read<T>(&self, id: &str, read: impl FnOnce(&State) -> T) -> Option<T> {
        self.shared
            .staged_hosts
            .as_ref()?
            .registry()
            .get(id)
            .map(|r| r.read_state(read))
    }
    /// When a run's time is up, for a caller that has its id and its `stored`
    /// deadline; see [`crate::run_store::Run::deadline`].
    pub(crate) fn run_deadline(&self, id: &str, stored: i64) -> i64 {
        let slept = self.config.clock.slept_ms();
        self.shared
            .staged_hosts
            .as_ref()
            .and_then(|hosts| hosts.registry().get(id))
            .map_or(stored, |run| run.deadline(stored, slept))
    }
    pub(crate) fn staged_run(&self, id: &str) -> Result<Run> {
        let state = self.staged_snapshot(id);
        let owner = self.shared.staged_owners.lock().unwrap().get(id).cloned();
        let active = owner.as_ref().is_some_and(|(generation, _)| {
            state.as_ref().is_some_and(|s| *generation == s.generation)
        });
        self.store().read(|c| {
            crate::runs::load_staged(
                c,
                id,
                state.as_ref(),
                active,
                owner.as_ref().map_or("", |(_, owner)| owner),
            )
        })
    }
    pub(crate) fn staged_calls(&self, id: &str) -> Result<Vec<crate::model::CallRow>> {
        let state = self.staged_snapshot(id);
        self.store()
            .read(|c| crate::run_readers::calls(c, id, state.as_ref()))
    }
    pub(crate) fn staged_claim(
        &self,
        id: &str,
    ) -> Result<std::result::Result<Lease, ActivationEnd>> {
        if self.is_stopping() {
            return Ok(Err(ActivationEnd::OwnerLost));
        }
        if let Some(retry_in) = self.gate_wait(id) {
            return Ok(Err(ActivationEnd::Deferred {
                detail: "waiting for local install gate".into(),
                retry_in,
            }));
        }
        self.staged_driver(id)?.wake(id)?;
        let run = self.staged_run(id)?;
        if run.state == RunState::Cancelled && run.error_kind.as_deref() == Some("removed") {
            return Ok(Err(ActivationEnd::Revoked {
                version: run.flow_version.unwrap_or(0),
                cause: crate::gate::RevokeCause::Removed,
                detail: "the flow instance was removed".into(),
            }));
        }
        if run.state != RunState::Pending {
            return Ok(Err(ActivationEnd::NotRunnable { state: run.state }));
        }
        if run
            .deadline_at
            .is_some_and(|at| self.run_deadline(id, at) <= self.config.clock.now_ms())
        {
            let (kind, detail) = self.event_body_deadline_failure(id)?.unwrap_or_else(|| {
                (
                    "deadline".into(),
                    "the run passed its wall-clock deadline".into(),
                )
            });
            match self.staged_finish(id, RunState::Failed, Some(&kind), Some(&detail)) {
                // The engine's loop fails overdue runs too, and can be at it
                // right now. If its close fails, it tries again and reports it.
                Ok(()) | Err(CoreError::Unavailable(_)) => {}
                Err(error) => return Err(error),
            }
            return Ok(Err(ActivationEnd::NotRunnable {
                state: RunState::Failed,
            }));
        }
        let (live, holder) = self.store().read(|c| {
            let Some(live)=sql::live(c,id)? else {return Ok((None,None))};
            let holder = c.query_row("SELECT run_id FROM live_runs WHERE flow_id=?1 AND admit_seq<?2 ORDER BY admit_seq LIMIT 1", params![live.flow_id,live.admit_seq], |r| r.get::<_,String>(0)).optional()?;
            Ok((Some(live), holder))
        })?;
        let Some(live) = live else {
            return Ok(Err(ActivationEnd::NotRunnable {
                state: self.run(id)?.state,
            }));
        };
        if let Some(holder) = holder {
            return Ok(Err(ActivationEnd::Waiting { holder }));
        }
        {
            let mut owners = self.shared.staged_owners.lock().unwrap();
            if owners.contains_key(id) {
                return Ok(Err(ActivationEnd::NotRunnable {
                    state: RunState::Running,
                }));
            }
            owners.insert(id.into(), (u64::MAX, self.config.owner.clone()));
        }
        let result = self.staged_driver(id)?.claim(live.clone(), run.generation);
        match result {
            Ok(run_driver::Claim::Active(activation)) => {
                self.shared.staged_owners.lock().unwrap().insert(
                    id.into(),
                    (activation.generation, self.config.owner.clone()),
                );
                self.shared.signal.bump();
                Ok(Ok(Lease {
                    run_id: id.into(),
                    owner: self.config.owner.clone(),
                    generation: activation.generation,
                }))
            }
            other => {
                self.shared.staged_owners.lock().unwrap().remove(id);
                match other {
                    Ok(run_driver::Claim::Deferred) => Ok(Err(ActivationEnd::Deferred {
                        detail: "waiting for local install gate".into(),
                        retry_in: self.gate_wait(id).unwrap_or(self.config.install_gate_retry),
                    })),
                    Err(error @ CoreError::RestoreHomePending) => {
                        Ok(Err(ActivationEnd::Deferred {
                            detail: error.to_string(),
                            retry_in: self.config.install_gate_retry,
                        }))
                    }
                    Ok(
                        claim @ (run_driver::Claim::Revoked { .. } | run_driver::Claim::Removed),
                    ) => {
                        let (cause, detail) = match claim {
                            run_driver::Claim::Revoked { cause, detail } => (cause, detail),
                            run_driver::Claim::Removed => (
                                crate::gate::RevokeCause::Removed,
                                "the flow instance was removed".to_owned(),
                            ),
                            _ => unreachable!(),
                        };
                        Ok(Err(self.cancel_staged_revoked(live, cause, detail)?))
                    }
                    Err(CoreError::OwnerLost { .. }) => Ok(Err(ActivationEnd::OwnerLost)),
                    Err(CoreError::NoSuchRun(_)) => Ok(Err(ActivationEnd::NotRunnable {
                        state: self.run(id)?.state,
                    })),
                    Err(e) => Err(e),
                    Ok(run_driver::Claim::Active(_)) => unreachable!(),
                }
            }
        }
    }

    fn cancel_staged_revoked(
        &self,
        live: LiveRun,
        cause: crate::gate::RevokeCause,
        detail: String,
    ) -> Result<ActivationEnd> {
        let version = live.flow_version;
        let id = live.run_id.clone();
        let mut terminal = Terminal::new(
            live,
            RunState::Cancelled,
            self.config.clock.now_ms(),
            self.shared
                .staged_hosts
                .as_ref()
                .unwrap()
                .budgets_for(&id)?,
            Arc::new(Services {
                shared: Arc::downgrade(&self.shared),
                config: self.config.clone(),
                acknowledgements: Default::default(),
                audit_actor: None,
                pinned: Default::default(),
                uncaught: Default::default(),
            }),
        );
        terminal.error_kind = match cause {
            crate::gate::RevokeCause::Removed => Some("removed".into()),
            crate::gate::RevokeCause::PersonaBound => Some("persona_bound_violation".into()),
            _ => None,
        };
        terminal.error_detail = Some(detail.clone());
        self.staged_driver(&id)?.cancel(terminal)?;
        Ok(ActivationEnd::Revoked {
            version,
            cause,
            detail,
        })
    }

    pub(crate) fn staged_drive(
        &self,
        lease: Lease,
        worker: &mut dyn WorkerChannel,
    ) -> ActivationEnd {
        let idle = std::cell::Cell::new(0);
        let result = (|| {
            let (live, denied) = self.store().read(|c| {
                let live = sql::live(c, &lease.run_id)?.ok_or_else(|| lease.lost())?;
                Ok((live, is_run_denied(c, &lease.run_id)?))
            })?;
            if denied {
                worker.kill();
                return self.cancel_staged_revoked(
                    live,
                    crate::gate::RevokeCause::AlreadyRevoked,
                    RUN_DENIED.into(),
                );
            }
            self.shared.staged_workers.lock().unwrap().insert(
                (lease.run_id.clone(), lease.generation),
                std::thread::current().id(),
            );
            let activation = self
                .staged_driver(&lease.run_id)?
                .owned(live.clone(), lease.generation)?;
            let run = self.staged_run(&lease.run_id)?;
            let mut manifest = Manifest::parse_stored(&run.manifest)
                .map_err(|e| CoreError::Invalid(e.to_string()))?;
            // The stored template still has placeholders. Check the event body's grant
            // with the run's frozen bindings, just as call authorization does. Only
            // module grants matter for the body, so the path boundaries are used as
            // recorded; `prepare` checks them against the current project folders.
            if let Some(agent) = live.self_input["agent_id"].as_str() {
                crate::authorize::resolve_self(&mut manifest, agent);
            }
            if manifest.params.is_some() {
                let guards: Vec<basal_host::builtins::TemplateRoot> =
                    serde_json::from_value(live.grant_guards.clone())
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                crate::templates::effective_instance(&mut manifest, &live.params_input, &guards);
            }
            let trigger = match self.event_preamble(&run, &manifest)? {
                crate::events::Preamble::Ready(trigger) => trigger,
                crate::events::Preamble::Retry => {
                    activation.requeue(false)?;
                    return Ok(ActivationEnd::Requeued);
                }
                crate::events::Preamble::Failed { kind, detail } => {
                    let mut terminal = Terminal::new(
                        live,
                        RunState::Failed,
                        self.config.clock.now_ms(),
                        self.shared
                            .staged_hosts
                            .as_ref()
                            .unwrap()
                            .budgets_for(&lease.run_id)?,
                        Arc::new(Services {
                            shared: Arc::downgrade(&self.shared),
                            config: self.config.clone(),
                            acknowledgements: Default::default(),
                            audit_actor: None,
                            pinned: Default::default(),
                            uncaught: Default::default(),
                        }),
                    );
                    terminal.error_kind = Some(kind.clone());
                    terminal.error_detail = Some(detail.clone());
                    activation.finish(terminal)?;
                    return Ok(ActivationEnd::Failed { kind, detail });
                }
            };
            let request = ActivationRequest {
                activation_id: lease.generation,
                profile: Profile::Flow,
                tools: vec![],
                prelude_hash: worker.welcome().prelude_hash,
                script: run.script,
                trigger,
                self_input: run.self_input,
                params_input: run.params_input,
                budgets: self.config.budgets,
                prefix: vec![],
            };
            let end = activation.drive(
                worker,
                request,
                Arc::new(Services {
                    shared: Arc::downgrade(&self.shared),
                    config: self.config.clone(),
                    acknowledgements: Default::default(),
                    audit_actor: None,
                    pinned: Default::default(),
                    uncaught: Default::default(),
                }),
                self.config.activation_deadline,
            );
            idle.set(
                activation
                    .idle_in_a_row
                    .load(std::sync::atomic::Ordering::Relaxed),
            );
            end
        })();
        let result = match result {
            Err(error)
                if !error.is_storage()
                    && !matches!(
                        error,
                        CoreError::OwnerLost { .. } | CoreError::Unavailable(_)
                    ) =>
            {
                worker.kill();
                let detail = error.to_string();
                self.staged_finish(&lease.run_id, RunState::Failed, Some("core"), Some(&detail))
                    .map(|_| ActivationEnd::Failed {
                        kind: "core".into(),
                        detail,
                    })
            }
            other => other,
        };
        let limit = self.config.max_broken_activations;
        let given_up = if !matches!(result, Ok(ActivationEnd::Requeued)) {
            None
        } else if idle.get() >= limit {
            Some(format!(
                "one call or the script's own work took longer than {:?} several times, so the run got no further",
                self.config.activation_deadline
            ))
        } else if self
            .staged_read(&lease.run_id, |s| s.broken)
            .is_some_and(|broken| broken >= u64::from(limit))
        {
            Some("the worker channel ended during activation".to_owned())
        } else {
            None
        };
        let result = if let Some(detail) = given_up {
            self.staged_finish(
                &lease.run_id,
                RunState::Failed,
                Some("worker"),
                Some(&detail),
            )
            .map(|_| ActivationEnd::Failed {
                kind: "worker".into(),
                detail,
            })
        } else {
            result
        };
        // CloseDriver::stop_worker treats removal as permission to drain entrants.
        // Reap an invalidated worker before publishing that it has stopped, even
        // when ownership was lost before the activation driver started.
        if result.is_err() {
            worker.kill();
        }
        self.shared
            .staged_workers
            .lock()
            .unwrap()
            .remove(&(lease.run_id.clone(), lease.generation));
        self.shared.staged_stopped.notify_all();
        let mut owners = self.shared.staged_owners.lock().unwrap();
        if !self.is_stopping()
            && owners
                .get(&lease.run_id)
                .is_some_and(|(g, _)| *g == lease.generation)
        {
            owners.remove(&lease.run_id);
        }
        drop(owners);
        self.shared.signal.bump();
        let result = self.flush_refusals().and(result);
        match result {
            Ok(end) => end,
            Err(CoreError::OwnerLost { .. }) => {
                worker.kill();
                ActivationEnd::OwnerLost
            }
            Err(CoreError::Cut) => {
                worker.kill();
                ActivationEnd::Crashed
            }
            Err(error) if error.is_database_damage() => {
                worker.kill();
                ActivationEnd::StoreDamaged(error)
            }
            Err(e) => {
                worker.kill();
                ActivationEnd::Failed {
                    kind: "store".into(),
                    detail: e.to_string(),
                }
            }
        }
    }

    // A denied run that cannot reach the claim gate must not keep the flow's
    // slot while it waits on reconciliation, a reply, or a stale retry timer.
    fn recover_denied_run(&self, id: &str, state: &State, retired_model: bool) -> Result<bool> {
        use crate::restore_at_rest::home_wait;

        let Some((live, held, home_waiting)) = self.store().read(|c| {
            if !is_run_denied(c, id)? {
                return Ok(None);
            }
            let live = sql::live(c, id)?.ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
            let held = crate::agent_move::flow_held(c, &live.flow_id)?;
            let home_waiting = home_wait::blocks_execution(c, &live.flow_id)?;
            Ok(Some((live, held, home_waiting)))
        })?
        else {
            return Ok(false);
        };
        if held {
            // A cut copy may still be compared with the frozen source rows.
            return Ok(true);
        }
        // A ready denied run does not need a route at all. Let it claim even
        // if a previous local gate had put it on a route's retry list.
        self.clear_backoff(id);
        let timer = crate::run_readers::RunTimer::of(state, None, false, false);
        let now = self.config.clock.now_ms();
        if retired_model
            || home_waiting
            || timer.lifecycle != RunState::Pending
            || timer
                .body_retry_at
                .is_some_and(|at| !self.body_retry_due(at, now))
            || timer
                .deadline_at
                .is_some_and(|at| self.run_deadline(id, at) <= now)
        {
            self.cancel_staged_revoked(
                live,
                crate::gate::RevokeCause::AlreadyRevoked,
                RUN_DENIED.into(),
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn staged_recover(&self) -> Result<Vec<String>> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let mut ids = Vec::new();
        for run in hosts.registry().snapshot() {
            if run.routing() != crate::run_store::Routing::Open {
                continue;
            }
            let (id, _, _, state) = run.reader_snapshot();
            let retired_model = state
                .calls
                .values()
                .any(|call| matches!(call.identity.kind, CallKind::RetiredModel(_)));
            if self.recover_denied_run(&id, &state, retired_model)? {
                continue;
            }
            if retired_model {
                self.staged_finish(
                    &id,
                    RunState::EngineMismatch,
                    Some("engine"),
                    Some("the run used a retired model primitive"),
                )?;
                continue;
            }
            // A crash can retain Arrived but lose the following Woken append.
            // Re-evaluate parked readiness even if host redelivery is a duplicate.
            if state.parked && self.staged_driver(&id)?.wake(&id)? {
                ids.push(id);
                continue;
            }
            if !state.parked && matches!(state.phase.as_str(), "claimed" | "script") {
                run.enter()
                    .map_err(|_| CoreError::Unavailable("run is closing".into()))?
                    .finish(|records| {
                        records
                            .append(
                                state.generation,
                                crate::run_records::Body::Requeued {
                                    broken: state.broken,
                                },
                            )
                            .map(|_| ())
                    })?;
                ids.push(id);
            }
        }
        self.shared.signal.bump();
        self.flush_staged_live_refusals()?;
        self.flush_refusals()?;
        self.release_unused_flow_routes()?;
        Ok(ids)
    }

    pub(crate) fn staged_take_over(&self, id: &str, generation: u64) -> Result<Lease> {
        let run = self.run(id)?;
        if run.state != RunState::Running {
            return Err(CoreError::WrongState {
                run_id: id.into(),
                state: run.state,
                operation: "take_over",
            });
        }
        if run.generation != generation {
            return Err(CoreError::OwnerLost {
                run_id: id.into(),
                generation,
            });
        }
        let live = self
            .store()
            .read(|c| sql::live(c, id))?
            .ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
        match self.staged_driver(id)?.claim(live, generation)? {
            run_driver::Claim::Active(a) => {
                self.shared
                    .staged_owners
                    .lock()
                    .unwrap()
                    .insert(id.into(), (a.generation, self.config.owner.clone()));
                Ok(Lease {
                    run_id: id.into(),
                    owner: self.config.owner.clone(),
                    generation: a.generation,
                })
            }
            _ => Err(CoreError::Unavailable(
                "install gate did not authorize takeover".into(),
            )),
        }
    }

    /// Ends the run. Its worker or a call may still be busy after the
    /// configured wait; the run then ends on a thread of its own.
    pub(crate) fn staged_finish(
        &self,
        id: &str,
        state: RunState,
        kind: Option<&str>,
        detail: Option<&str>,
    ) -> Result<()> {
        let patience = self.config.close_patience;
        self.staged_finish_with_audit(id, state, kind, detail, None, false, patience)
            .map(|_| ())
    }

    /// Fails a run past its deadline for the engine's loop, which must not wait
    /// for the run. False when the run ends later, on a thread of its own.
    pub(crate) fn staged_finish_deadline(
        &self,
        id: &str,
        kind: &str,
        detail: &str,
    ) -> Result<bool> {
        let now = std::time::Duration::ZERO;
        self.staged_finish_with_audit(
            id,
            RunState::Failed,
            Some(kind),
            Some(detail),
            None,
            true,
            now,
        )
    }

    /// Cancels a run whose flow was removed. False when it ends later.
    pub(crate) fn staged_finish_removed(
        &self,
        id: &str,
        patience: std::time::Duration,
    ) -> Result<bool> {
        self.staged_finish_with_audit(
            id,
            RunState::Cancelled,
            Some("removed"),
            Some("the flow instance was removed"),
            None,
            false,
            patience,
        )
    }

    pub(crate) fn staged_cancel(&self, id: &str, actor: &str) -> Result<()> {
        let run = self.run(id)?;
        if run.state.is_terminal() {
            return Err(CoreError::WrongState {
                run_id: id.into(),
                state: run.state,
                operation: "cancel",
            });
        }
        self.staged_finish_with_audit(
            id,
            RunState::Cancelled,
            Some("cancelled"),
            Some(&format!("cancelled by {actor}")),
            Some(actor),
            false,
            self.config.close_patience,
        )
        .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    fn staged_finish_with_audit(
        &self,
        id: &str,
        state: RunState,
        kind: Option<&str>,
        detail: Option<&str>,
        audit_actor: Option<&str>,
        isolate_constraint_errors: bool,
        patience: std::time::Duration,
    ) -> Result<bool> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let live = self
            .store()
            .read(|c| sql::live(c, id))?
            .ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
        let actor = hosts
            .registry()
            .get(id)
            .ok_or_else(|| CoreError::NoSuchRun(id.into()))?;
        let services = Arc::new(Services {
            shared: Arc::downgrade(&self.shared),
            config: self.config.clone(),
            acknowledgements: Default::default(),
            audit_actor: audit_actor.map(str::to_owned),
            pinned: Default::default(),
            uncaught: Default::default(),
        });
        let mut terminal = Terminal::with_record_budgets(
            live,
            state,
            self.config.clock.now_ms(),
            services.clone(),
        );
        terminal.error_kind = kind.map(str::to_owned);
        terminal.error_detail = detail.map(str::to_owned);
        terminal.isolate_constraint_errors = isolate_constraint_errors;
        if !terminal.close_within(hosts.registry(), &actor, None, services, patience)? {
            return Ok(false);
        }
        self.shared.signal.bump();
        self.flush_refusals()?;
        Ok(true)
    }

    pub(crate) fn staged_startable(&self) -> Result<Vec<(String, String)>> {
        let hosts = self.shared.staged_hosts.as_ref().expect("staged runtime");
        let ids: Vec<(String,String,bool)> = self.store().read(|c| {
            let waiting = crate::restore_at_rest::home_wait::blocks_execution_sql("f.flow_id");
            // Start from live runs so an idle engine does not test every flow for a restore home-wait block.
            Ok(c.prepare_cached(&format!("SELECT r.run_id,r.flow_id,f.state='enabled' FROM live_runs r CROSS JOIN flows f USING(flow_id) WHERE r.history_lost=0 AND f.removed=0 AND NOT {waiting} AND NOT EXISTS(SELECT 1 FROM outbox q WHERE q.kind='run.removed' AND q.delivered_at IS NULL AND CAST(json_extract(q.body,'$.run_id') AS TEXT)=r.run_id) AND (r.template_incarnation IS NULL OR EXISTS(SELECT 1 FROM template_instances t WHERE t.flow_id=r.flow_id AND t.incarnation=r.template_incarnation)) AND NOT EXISTS(SELECT 1 FROM live_runs o WHERE o.flow_id=r.flow_id AND o.admit_seq<r.admit_seq) ORDER BY r.admit_seq,r.run_id"))?.query_map([], |r| Ok((r.get(0)?, r.get(1)?,r.get(2)?)))?.collect::<rusqlite::Result<_>>()?)
        })?;
        let now = self.config.clock.now_ms();
        let mut ready = Vec::new();
        for (id, flow, enabled) in ids {
            let Some(actor) = hosts.registry().get(&id).filter(|r| {
                r.routing() == crate::run_store::Routing::Open && !r.deadline_close_failed()
            }) else {
                continue;
            };
            if enabled && let Ok(entrant) = actor.enter() {
                entrant.finish(|records| {
                    let deferrals: Vec<_> = records
                        .state()
                        .calls
                        .values()
                        .filter(|c| c.arrival.is_none())
                        .filter_map(|c| c.deferred.as_ref())
                        .filter(|d| {
                            // Approval clears the SQL grant hold before this
                            // actor wake. Migrated deferrals can have finite
                            // future retry times as well as the hold sentinel.
                            d.retry_not_before > now
                                && crate::refusal_receipt::decode_refusal(&d.cause)
                                    .is_ok_and(|r| r.grant_absent())
                        })
                        .cloned()
                        .collect();
                    for mut deferred in deferrals {
                        deferred.retry_not_before = now;
                        records.append(
                            records.state().generation,
                            crate::run_records::Body::Deferred(deferred),
                        )?;
                    }
                    Ok(())
                })?;
            }
            Driver::wake_actor(&actor, now)?;
            let Some(timer) = self.run_timer(&id) else {
                continue;
            };
            if timer.lifecycle == RunState::Pending
                && timer
                    .body_retry_at
                    .is_none_or(|at| self.body_retry_due(at, now))
                && self.gate_wait(&id).is_none()
                && actor.routing() == crate::run_store::Routing::Open
            {
                ready.push((id, flow));
            }
        }
        Ok(ready)
    }
}
