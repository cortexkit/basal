//! The activation driver for log-backed runs. Worker deliveries may be lazy: every value exported to a host or terminal transaction is protected
//! by a synced causal prefix, not necessarily each worker reply.
//!
//! Lock order at driver entry points. Host methods and ordinary crash hooks run
//! after these locks are released. The at_run observer receives the records under
//! the actor mutex and must not reacquire an actor or call a host.
//!
//! | Entry point | Locks, in order | Log waits |
//! | --- | --- | --- |
//! | register | accounting, registry | none |
//! | claim | actor, accounting | none |
//! | issue / authorize | actor, accounting, SQLite read | after SQLite closes |
//! | local / sync / release / park / requeue | actor | required records only |
//! | dispatch return / wake | actor, accounting where needed | required records only |
//! | terminal build | actor, accounting | before committer opens SQLite |
//! | terminal commit | SQLite, on committer thread | none |

pub(crate) mod accounting;
mod local;
mod terminal;
#[cfg(test)]
pub(crate) mod tests;
mod worker;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use basal_proto::{CallKind, HostCall, JsonText, Outcome, Primitive, Settlement};

use crate::{
    CoreError, Result, Store,
    hooks::{Boundary, Hooks, Step},
    model::StoredClass,
    run_records::{
        Arrival, ArrivalDurability, Body, CallIdentity, CallState, Intent, KvEffect, Records,
        State, Summary, visited,
    },
    run_store::{CloseDriver, Entrant, Run, RunRecords, RunStore},
    run_store_sql::LiveRun,
};

pub use accounting::Budgets;
pub use terminal::{Terminal, TerminalEffects};

/// Install/authorization and host integration are supplied by the embedding
/// runtime. Host methods run without an actor, accounting lock or SQLite
/// connection. Preparation enforces the install-approved manifest selected by
/// run_identities.snapshot_id in run_snapshots, and freezes the request. It must
/// not send the call or commit a value derived from lazy state. The explicitly
/// transactional dispatch_check is SQLite-only; now_ms is a pure clock read.
pub trait Services: CloseDriver + Send + Sync + 'static {
    /// Verify the exact version and code hash in run_identities against core's
    /// install status. Deferred and revoked answers must not activate a worker.
    fn install(&self, run: &LiveRun) -> Result<Gate>;
    /// Runs without the actor on a view copied under it (see [`PrepareView`]).
    /// `budgets` are the driver's, which stay the same while the run lives. What
    /// is left of them is read again for each call.
    fn prepare(
        &self,
        run: &LiveRun,
        call: &HostCall,
        view: &PrepareView,
        budgets: &Budgets,
    ) -> Result<Prepared>;
    fn dispatch(&self, run: &LiveRun, intent: &Intent) -> Result<Reply>;
    /// Register dispatch work with the runtime's thread owner, including sends
    /// whose sibling has already ended the activation with a crash or error.
    fn spawn_dispatch(&self, job: Box<dyn FnOnce() + Send>) -> Result<()>;
    /// Signal the engine when a dispatch records a reply after its activation exits.
    fn wake_after_dispatch(&self) {}
    fn dispatch_committed(&self, run: &LiveRun, position: u64, handle: Option<&str>);
    fn refusal_committed(&self, run: &LiveRun, position: u64);
    /// The final zero-write probe runs in a lease-fenced Store::write immediately
    /// before dispatch. It checks runtime stopping and revocation using only
    /// control-plane state, without a host call.
    fn dispatch_check(
        &self,
        tx: &rusqlite::Transaction<'_>,
        run: &LiveRun,
        intent: &Intent,
    ) -> Result<DispatchCheck>;
    fn removed(&self, _run: &LiveRun) -> Result<bool> {
        Ok(false)
    }
    fn now_ms(&self) -> i64;
    /// How long the computer has slept; see [`crate::Clock::slept_ms`].
    fn slept_ms(&self) -> i64;
    #[cfg(test)]
    fn before_worker_release(&self) {}
    #[cfg(test)]
    fn after_worker_release_miss(&self) {}
    /// Longest wait for a worker frame between the activation loop's checks.
    /// Tests lengthen it to prove that a finished dispatch wakes the loop
    /// without relying on this poll.
    #[cfg(test)]
    fn worker_poll(&self) -> Duration {
        worker::WORKER_POLL
    }
    #[cfg(test)]
    fn writer_drain_deadline(&self, until: std::time::Instant) -> std::time::Instant {
        until
    }
    /// Shutdown kills worker channels without turning their closure into a
    /// failed activation or publishing a late host reply.
    fn stopping(&self) -> bool {
        false
    }
    fn saturated(&self, _: &rusqlite::Transaction<'_>, _: &LiveRun, _: &str) -> Result<()> {
        Ok(())
    }
}

pub enum DispatchCheck {
    Authorized(Option<Box<dyn Send>>),
    CatalogWaiting { retry_not_before: i64 },
}

/// What host preparation may read about a run. It is copied while holding the
/// run actor (the per-run lock that serializes appends to the run's records),
/// so preparation can run without that lock while it reads the catalog or
/// SQLite. It holds the call being prepared and aggregates over the others,
/// never a copy of every call: a whole-state copy per call made a run's cost
/// grow with the square of its call count.
#[derive(Debug, Clone, PartialEq)]
pub struct PrepareView {
    pub generation: u64,
    /// Calls recorded so far, including the one being prepared if present.
    pub call_count: u64,
    /// Replay-journal bytes of the recorded calls: arguments, frozen requests
    /// and outcome values.
    pub journal_bytes: u64,
    /// The recorded state of the call being prepared, if it was issued before.
    pub current: Option<crate::run_records::CallState>,
    /// The run's pending KV writes that this call needs, which it sees before
    /// SQLite: all of them for `kv.set`, which counts their size, the one it
    /// names for `kv.get` and `kv.delete`, and none for any other call.
    pub overlay: BTreeMap<String, Option<String>>,
    /// Target agents of earlier `OpFor` calls; filled only when preparing one.
    pub op_for_targets: BTreeSet<String>,
    /// The deadline stored at the claim, if the run has been claimed. It is
    /// judged with `Run::deadline`, since the computer may have slept.
    pub deadline_at: Option<i64>,
}

impl PrepareView {
    pub fn of(state: &State, summary: &Summary, call: &HostCall) -> Self {
        Self {
            generation: state.generation,
            call_count: state.calls.len() as u64,
            journal_bytes: summary.journal_bytes(),
            current: state.calls.get(&call.position).map(visited).cloned(),
            overlay: pending_kv(state, call),
            op_for_targets: if matches!(call.kind, CallKind::OpFor { .. }) {
                summary.op_for_targets()
            } else {
                BTreeSet::new()
            },
            deadline_at: state.claim.as_ref().map(|claim| claim.deadline_at),
        }
    }
}

fn pending_kv(state: &State, call: &HostCall) -> BTreeMap<String, Option<String>> {
    match &call.kind {
        CallKind::Primitive(Primitive::KvSet) => state.overlay.clone(),
        CallKind::Primitive(Primitive::KvGet | Primitive::KvDelete)
            if !state.overlay.is_empty() =>
        {
            // Arguments without a usable key are refused later, without a look
            // at the pending writes.
            serde_json::from_str::<serde_json::Value>(call.args.as_str())
                .ok()
                .and_then(|args| {
                    let (key, value) = state.overlay.get_key_value(args["key"].as_str()?)?;
                    Some((key.clone(), value.clone()))
                })
                .into_iter()
                .collect()
        }
        _ => BTreeMap::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    Open,
    Deferred,
    Revoked {
        cause: crate::gate::RevokeCause,
        detail: String,
    },
    Removed,
}

pub enum Prepared {
    Revoked {
        class: StoredClass,
        reason: String,
    },
    /// No request exists yet. Retry preparation, not dispatch, after the timer.
    Deferred {
        class: StoredClass,
        cause: String,
        retry_not_before: i64,
    },
    Remote(Box<Intent>),
    Local {
        value: JsonText,
        effect: Option<KvEffect>,
    },
    /// Authorization passed; the driver serves the KV call from SQLite plus
    /// the run's overlay, applying the same size limits to their combined view.
    Kv(crate::kv::KvLimits),
    Sync {
        value: JsonText,
        clock_ms: Option<i64>,
    },
    Refused {
        class: StoredClass,
        value: JsonText,
        notify: bool,
    },
}

pub enum Reply {
    Revoked(String),
    Refused(Box<basal_host::flow_refusal::FlowRefusal>),
    Accepted(String),
    Completed(Arrival),
    Deferred(crate::run_records::Deferred),
    Unknown(String),
    ScopeCut,
    Measured(Arrival, crate::run_records::UsageReport),
}

pub struct Driver {
    store: Arc<Store>,
    registry: Arc<RunStore<Records>>,
    services: Arc<dyn Services>,
    hooks: Arc<dyn Hooks>,
    budgets: Budgets,
}

pub struct Activation {
    driver: Arc<Driver>,
    run: Arc<Run<Records>>,
    live: LiveRun,
    pub generation: u64,
    /// While the activation lives its run may complete, so the terminal
    /// committer keeps other flows' groups open for it instead of committing
    /// them alone. Released once the run's own terminal write has committed.
    completion: std::sync::Mutex<Option<crate::run_store::Expected>>,
    /// Set when this activation reached its time limit: how many have done so in
    /// a row, this one included, without the run getting any further.
    pub(crate) idle_in_a_row: std::sync::atomic::AtomicU32,
}

pub enum Claim {
    Active(Box<Activation>),
    Deferred,
    Revoked {
        cause: crate::gate::RevokeCause,
        detail: String,
    },
    Removed,
}

/// A dispatch owns its counted entrant from the Intent append until its reply
/// is recorded. Dropping an unsent dispatch cannot leave a closer waiting.
pub struct Dispatch {
    driver: Arc<Driver>,
    live: LiveRun,
    generation: u64,
    intent: Intent,
    entrant: Entrant<Records>,
    run: Arc<Run<Records>>,
    /// The deadline stored at the claim; see [`Run::deadline`].
    deadline_at: i64,
}

pub enum Issued {
    Dispatch(Box<Dispatch>),
    Reply(Outcome),
    Pending,
}

fn record_revoked(
    records: &mut Records,
    generation: u64,
    identity: CallIdentity,
    reason: &str,
    audit_at: i64,
) -> Result<()> {
    let position = identity.position;
    if let Some(call) = records.state().calls.get(&position) {
        if call.identity != identity {
            return Err(CoreError::Worker("revoked call identity changed".into()));
        }
    } else {
        records.append(generation, Body::Issued(identity))?;
    }
    let value = crate::kv::rejection("version_revoked", reason).value;
    records.append(
        generation,
        Body::Deferred(crate::run_records::Deferred {
            position,
            retry_not_before: i64::MAX,
            cause: value.as_str().to_owned(),
            audit_at,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        }),
    )?;
    records.append(
        generation,
        Body::Arrived(Arrival {
            position,
            arrival_seq: records.state().next_arrival_seq,
            outcome: "rejected".into(),
            settlement: Settlement::Rejected,
            value_hash: crate::ids::payload_hash(Settlement::Rejected, &value),
            value,
            handle: None,
            usage: Some(crate::run_records::Usage {
                input_tokens: 0,
                output_tokens: 0,
            }),
            cost_micros: Some(0),
            kv_effect: None,
            durability: ArrivalDurability {
                refusal_committed: true,
                ..Default::default()
            },
        }),
    )?;
    Ok(())
}

/// The answer of [`Records::control_failure`] for a copied state, found by
/// looking at every call.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn control_failure(state: &State) -> Option<(&'static str, String)> {
    state
        .calls
        .values()
        .find_map(crate::run_records::control_refusal)
}

impl Driver {
    pub(crate) fn owned(self: &Arc<Self>, live: LiveRun, generation: u64) -> Result<Activation> {
        let run = self
            .registry
            .get(&live.run_id)
            .ok_or_else(|| CoreError::OwnerLost {
                run_id: live.run_id.clone(),
                generation,
            })?;
        run.activate(generation, |_| Ok(()))?;
        let completion = Some(self.registry.expect_completion(&live.flow_id)).into();
        Ok(Activation {
            driver: self.clone(),
            run,
            live,
            generation,
            completion,
            idle_in_a_row: Default::default(),
        })
    }
    /// Timers and the host integration call this after making an awaited call
    /// ready. The readiness check and Woken append share the run actor.
    pub fn wake(&self, run_id: &str) -> Result<bool> {
        let Some(run) = self.registry.get(run_id) else {
            return Ok(false);
        };
        Self::wake_actor(&run, self.services.now_ms())
    }

    pub(crate) fn wake_actor(run: &Arc<Run<Records>>, now: i64) -> Result<bool> {
        let Ok(entrant) = run.enter() else {
            return Ok(false);
        };
        entrant.finish(|records| {
            let state = records.state();
            let ready = state.awaited.iter().any(|p| {
                state.calls.get(p).is_some_and(|c| {
                    c.arrival.is_some()
                        || c.unknown.is_some()
                        || c.deferred.as_ref().is_some_and(|d| d.due(now))
                })
            });
            if state.parked && ready {
                records.append(state.generation, Body::Woken)?;
                Ok(true)
            } else {
                Ok(false)
            }
        })
    }
    /// Control transitions (including a revoked install gate) close without
    /// inventing an activation or first-claim deadline.
    pub fn cancel(&self, terminal: Terminal) -> Result<()> {
        if terminal.state != crate::model::RunState::Cancelled {
            return Err(CoreError::Invalid(
                "cancel requires a cancelled terminal".into(),
            ));
        }
        let run = self
            .registry
            .get(&terminal.live.run_id)
            .ok_or_else(|| CoreError::NoSuchRun(terminal.live.run_id.clone()))?;
        let patience = self.services.close_patience();
        terminal
            .close_within(&self.registry, &run, None, self.services.clone(), patience)
            .map(|_| ())
    }
    /// Admission and recovery register the complete accounting contribution
    /// before exposing a run, including runs that have not been activated yet.
    pub fn register(&self, live: &LiveRun, mut records: Records) -> Result<Arc<Run<Records>>> {
        if self
            .store
            .read(|c| crate::run_store_sql::history_lost(c, &live.run_id))?
        {
            return Err(CoreError::Invalid(
                "history_lost runs cannot activate".into(),
            ));
        }
        if let Some(existing) = self.registry.get(&live.run_id) {
            return Ok(existing);
        }
        let identity = self.store.read(|conn| {
            crate::run_store_sql::identity(conn, &live.run_id)?
                .ok_or_else(|| CoreError::Corrupt("live run has no identity".into()))
        })?;
        records.bind_identity(identity);
        records.bind_budgets(self.budgets.clone());
        let rows = accounting::rows(records.state(), &self.budgets)?;
        let inserted = self.registry.insert_accounted(
            live.run_id.clone(),
            live.flow_id.clone(),
            records.state().generation,
            records,
            rows,
        );
        match inserted {
            Ok(run) => {
                run.note_claim(self.services.slept_ms());
                #[cfg(any(test, feature = "test-support"))]
                if self.registry.retains_detail() {
                    run.retain_detail_for_test(self.store.clone())?;
                }
                Ok(run)
            }
            Err(error) => self.registry.get(&live.run_id).ok_or(error),
        }
    }
    pub fn new_staged(
        store: Arc<Store>,
        registry: Arc<RunStore<Records>>,
        services: Arc<dyn Services>,
        hooks: Arc<dyn Hooks>,
        budgets: Budgets,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            registry,
            services,
            hooks,
            budgets,
        })
    }

    fn at(&self, run_id: &str, boundary: Boundary) -> Result<()> {
        crate::run_store::lock_order::assert_lock_free();
        if self.hooks.at(run_id, &boundary) == Step::Crash {
            self.store.cut();
            return Err(CoreError::Cut);
        }
        Ok(())
    }

    fn at_run(
        &self,
        live: &LiveRun,
        boundary: Boundary,
        position: Option<u64>,
        state: &State,
    ) -> Result<()> {
        if self
            .hooks
            .at_run(&live.run_id, &live.flow_id, &boundary, position, state)
            == Step::Crash
        {
            self.store.cut();
            return Err(CoreError::Cut);
        }
        Ok(())
    }

    /// The caller holds the flow slot while asking the install gate. A deferred
    /// gate answer publishes neither Claimed nor Activated, even if another run
    /// forces a group sync while the gate is outstanding.
    pub fn claim(self: &Arc<Self>, live: LiveRun, generation: u64) -> Result<Claim> {
        if self
            .store
            .read(|c| crate::run_store_sql::history_lost(c, &live.run_id))?
        {
            return Err(CoreError::Invalid(
                "history_lost runs cannot activate".into(),
            ));
        }
        let run = self
            .registry
            .get(&live.run_id)
            .ok_or_else(|| CoreError::NoSuchRun(live.run_id.clone()))?;
        match self.services.install(&live)? {
            Gate::Deferred => return Ok(Claim::Deferred),
            Gate::Revoked { cause, detail } => return Ok(Claim::Revoked { cause, detail }),
            Gate::Removed => return Ok(Claim::Removed),
            Gate::Open => {}
        }
        let now = self.services.now_ms();
        let generation = run.claim(generation, |next, a| {
            let records = a.records();
            if records.state().claim.is_none() {
                run.note_claim(self.services.slept_ms());
                records.append(
                    next,
                    Body::Claimed {
                        first_claim_ms: now,
                        deadline_at: now.saturating_add(live.deadline_ms),
                    },
                )?;
            }
            records.append(next, Body::Activated)?;
            a.account(|records, _| Ok(((), accounting::rows(records.state(), &self.budgets)?)))?;
            Ok(next)
        })?;
        let completion = Some(self.registry.expect_completion(&live.flow_id)).into();
        Ok(Claim::Active(Box::new(Activation {
            driver: self.clone(),
            run,
            live,
            generation,
            completion,
            idle_in_a_row: Default::default(),
        })))
    }
}

#[cfg(test)]
thread_local! {
    /// Full state copies made through [`Activation::state`] on this thread,
    /// so tests can bound how often the driver copies the whole history.
    static STATE_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Activation {
    /// A complete copy of the run's state, for callers that must use it after
    /// releasing the actor (host preparation, worker replay prefix). Each copy
    /// costs the whole call history; prefer [`Self::with_state`] for reads.
    pub fn state(&self) -> Result<State> {
        #[cfg(test)]
        STATE_COPIES.with(|copies| copies.set(copies.get() + 1));
        self.with_state(State::clone)
    }

    /// Reads the state in place under the run actor. `read` must not block or
    /// do I/O: it runs with the actor held.
    pub(crate) fn with_state<T>(&self, read: impl FnOnce(&State) -> T) -> Result<T> {
        self.with_records(|records| read(records.state()))
    }

    /// [`Self::with_state`] for a read that also uses the summary of the calls.
    fn with_records<T>(&self, read: impl FnOnce(&Records) -> T) -> Result<T> {
        self.run
            .activate(self.generation, |a| Ok(read(a.records())))
    }

    pub fn deadline_passed(&self) -> Result<bool> {
        let now = self.driver.services.now_ms();
        Ok(self.deadline()?.is_some_and(|at| now >= at))
    }

    /// When the run's time is up, if it has been claimed.
    fn deadline(&self) -> Result<Option<i64>> {
        let stored = self.with_state(|state| state.claim.as_ref().map(|c| c.deadline_at))?;
        let slept = self.driver.services.slept_ms();
        Ok(stored.map(|at| self.run.deadline(at, slept)))
    }

    pub fn fingerprint(&self, value: String) -> Result<bool> {
        self.run.activate(self.generation, |a| {
            if a.records()
                .state()
                .fingerprint
                .as_ref()
                .is_some_and(|old| old != &value)
            {
                return Ok(false);
            }
            a.records()
                .append(self.generation, Body::Fingerprint { value })?;
            Ok(true)
        })
    }

    pub fn script_started(&self) -> Result<()> {
        self.run.activate(self.generation, |a| {
            a.records()
                .append(self.generation, Body::ScriptStarted)
                .map(|_| ())
        })
    }

    /// New remote requests are authorized by Services. Existing identities are
    /// checked rather than prepared again, preserving frozen request bytes.
    pub fn issue(&self, call: HostCall) -> Result<Issued> {
        self.issue_inner(call, false)
    }

    fn issue_for_worker(&self, call: HostCall) -> Result<Issued> {
        // Direct driver callers retain the budget-error API. A script instead
        // receives a durable typed rejection that it can catch like other calls.
        self.issue_inner(call, true)
    }

    fn prepare(&self, call: &HostCall, view: &PrepareView) -> Result<Prepared> {
        let services = &self.driver.services;
        services.prepare(&self.live, call, view, &self.driver.budgets)
    }

    fn issue_inner(&self, call: HostCall, refuse_budgets: bool) -> Result<Issued> {
        if call.kind.is_sleep()
            || call.kind.is_shell()
            || matches!(call.kind, basal_proto::CallKind::Tool { .. })
        {
            return Err(CoreError::Worker(
                "call is not available to the flow profile".into(),
            ));
        }
        // Read what this call needs under the actor; preparation then runs
        // without it on the copied view.
        let view = self.with_records(|records| {
            let state = records.state();
            if let Some((kind, detail)) = records.control_failure() {
                return Err(CoreError::Worker(format!("{kind}:{detail}")));
            }
            if state.calls.contains_key(&call.position) {
                state.check_issued(&call)?;
                return Err(CoreError::Worker("worker reissued a recorded call".into()));
            }
            Ok(PrepareView::of(state, records.summary(), &call))
        })??;
        let prepared = self.prepare(&call, &view)?;
        let prepared = match prepared {
            Prepared::Kv(limits) => {
                local::prepare(&self.driver.store, &self.live, &view, &call, limits)?
            }
            other => other,
        };
        match prepared {
            Prepared::Revoked { class, reason } => {
                self.run.activate(self.generation, |a| {
                    a.account(|records, _| {
                        record_revoked(
                            records,
                            self.generation,
                            CallIdentity::new(call, class),
                            &reason,
                            self.driver.services.now_ms(),
                        )?;
                        Ok(((), accounting::rows(records.state(), &self.driver.budgets)?))
                    })
                })?;
                Ok(Issued::Pending)
            }
            Prepared::Deferred {
                class,
                cause,
                retry_not_before,
            } => {
                self.defer_preparation(call, class, cause, retry_not_before)?;
                Ok(Issued::Pending)
            }
            Prepared::Remote(mut intent) => {
                if intent.call != CallIdentity::new(call, intent.call.class)
                    || matches!(intent.call.class, StoredClass::Local | StoredClass::Sync)
                    || intent.attempts != 1
                {
                    return Err(CoreError::Invalid(
                        "prepared remote identity changed".into(),
                    ));
                }
                intent.idempotency_key = Some(crate::ids::idempotency_key(
                    &self.live.flow_id,
                    &self.live.run_id,
                    intent.call.position,
                ));
                if intent
                    .dispatch_count_window
                    .as_ref()
                    .is_none_or(|c| c.count != 1)
                {
                    return Err(CoreError::Invalid(
                        "remote call must count one dispatch".into(),
                    ));
                }
                self.authorize_or_refuse(*intent, refuse_budgets, None)
                    .map(|dispatch| match dispatch {
                        Some(dispatch) => Issued::Dispatch(Box::new(dispatch)),
                        None => Issued::Pending,
                    })
            }
            Prepared::Sync { value, clock_ms } => {
                let position = call.position;
                let reply = self.run.activate(self.generation, |a| {
                    let clock_ms = clock_ms.map(|sample| {
                        // Script time never goes back, even if the clock does.
                        a.records()
                            .summary()
                            .last_clock_ms()
                            .map_or(sample, |last| last.max(sample))
                    });
                    let value = clock_ms.map_or(value, |ms| {
                        JsonText::new(ms.to_string()).expect("integer JSON")
                    });
                    let outcome = a
                        .records()
                        .reply_sync(self.generation, call, value, clock_ms)?;
                    self.driver.at_run(
                        &self.live,
                        Boundary::DriverReleased { position },
                        Some(position),
                        a.records().state(),
                    )?;
                    Ok(Issued::Reply(outcome))
                })?;
                self.driver
                    .at(&self.live.run_id, Boundary::DriverReleased { position })?;
                Ok(reply)
            }
            Prepared::Local { value, effect } => {
                self.local(
                    call,
                    value,
                    effect,
                    false,
                    StoredClass::Local,
                    Settlement::Fulfilled,
                )?;
                Ok(Issued::Pending)
            }
            Prepared::Refused {
                class,
                value,
                notify,
            } => {
                let position = call.position;
                self.local(call, value, None, notify, class, Settlement::Rejected)?;
                if notify {
                    self.driver.services.refusal_committed(&self.live, position);
                }
                Ok(Issued::Pending)
            }
            Prepared::Kv(_) => unreachable!("KV preparation is resolved above"),
        }
    }

    fn local(
        &self,
        call: HostCall,
        value: JsonText,
        effect: Option<KvEffect>,
        notify: bool,
        class: StoredClass,
        settlement: Settlement,
    ) -> Result<()> {
        self.run.activate(self.generation, |a| {
            let records = a.records();
            let position = call.position;
            if records.state().calls.contains_key(&position) {
                records.state().check_issued(&call)?;
            } else {
                records.append(
                    self.generation,
                    Body::Issued(CallIdentity::new(call, class)),
                )?;
            }
            if settlement == Settlement::Rejected
                && serde_json::from_str::<serde_json::Value>(value.as_str())
                    .ok()
                    .is_some_and(|v| {
                        matches!(
                            v["code"].as_str(),
                            Some(
                                "no_flow_scope"
                                    | "target_flow_unsupported"
                                    | "project_folders_unavailable"
                            )
                        )
                    })
            {
                records.append(
                    self.generation,
                    Body::ScopeCut {
                        deadline_exempt: true,
                    },
                )?;
            }
            let arrival = Arrival {
                position,
                arrival_seq: records.state().next_arrival_seq,
                outcome: if settlement == Settlement::Fulfilled {
                    "fulfilled"
                } else {
                    "rejected"
                }
                .into(),
                settlement,
                value_hash: crate::ids::payload_hash(settlement, &value),
                value,
                handle: None,
                usage: None,
                cost_micros: None,
                kv_effect: effect,
                durability: ArrivalDurability {
                    refusal_committed: notify,
                    ..Default::default()
                },
            };
            records
                .append(self.generation, Body::Arrived(arrival))
                .map(|_| ())
        })
    }

    fn defer_preparation(
        &self,
        call: HostCall,
        class: StoredClass,
        cause: String,
        retry_not_before: i64,
    ) -> Result<()> {
        if matches!(class, StoredClass::Local | StoredClass::Sync) {
            return Err(CoreError::Invalid("local preparation cannot defer".into()));
        }
        self.run.activate(self.generation, |a| {
            let records = a.records();
            let position = call.position;
            if !records.state().calls.contains_key(&position) {
                records.append(
                    self.generation,
                    Body::Issued(CallIdentity::new(call, class)),
                )?;
            }
            records.append(
                self.generation,
                Body::Deferred(crate::run_records::Deferred {
                    position,
                    retry_not_before,
                    cause,
                    audit_at: self.driver.services.now_ms(),
                    proven_unsent: true,
                    refund_dispatch: true,
                    attempt: None,
                }),
            )?;
            Ok(())
        })
    }

    fn refuse_budget(&self, identity: CallIdentity, reason: &str) -> Result<()> {
        let code = if reason.starts_with("dispatch") {
            crate::authorize::codes::DISPATCH_BUDGET
        } else {
            "budget_exhausted"
        };
        self.run.activate(self.generation, |a| {
            a.account(|records, _| {
                if !records.state().calls.contains_key(&identity.position) {
                    records.append(self.generation, Body::Issued(identity.clone()))?;
                }
                // Saturation can disable the flow and enqueue an owner notice.
                // That decision may depend on local, clock or random values not
                // yet synced to disk. Sync all preceding records before writing
                // the decision to SQLite so recovery retains those inputs.
                records.sync_terminal()?;
                self.driver
                    .store
                    .write(|tx| self.driver.services.saturated(tx, &self.live, reason))?;
                let value = crate::kv::rejection(code, reason).value;
                records.append(
                    self.generation,
                    Body::Arrived(Arrival {
                        position: identity.position,
                        arrival_seq: records.state().next_arrival_seq,
                        outcome: "rejected".into(),
                        settlement: Settlement::Rejected,
                        value_hash: crate::ids::payload_hash(Settlement::Rejected, &value),
                        value,
                        handle: None,
                        usage: None,
                        cost_micros: None,
                        kv_effect: None,
                        durability: ArrivalDurability {
                            refusal_committed: true,
                            ..Default::default()
                        },
                    }),
                )?;
                Ok(((), accounting::rows(records.state(), &self.driver.budgets)?))
            })
        })
    }

    fn authorize_or_refuse(
        &self,
        intent: Intent,
        refuse_budgets: bool,
        expected: Option<&CallState>,
    ) -> Result<Option<Dispatch>> {
        let identity = intent.call.clone();
        match self.authorize(intent, expected) {
            Ok(dispatch) => Ok(dispatch),
            Err(CoreError::Invalid(reason))
                if refuse_budgets && reason.ends_with("budget exhausted") =>
            {
                self.refuse_budget(identity, &reason)?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    fn authorize(&self, intent: Intent, expected: Option<&CallState>) -> Result<Option<Dispatch>> {
        let authorized = self.run.activate(self.generation, |a| {
            // Recovery reads a snapshot without holding the actor during host
            // preparation. A send may finish and drop its entrant before we
            // return here, so an idle position alone is not permission to retry.
            // Compare and append under the same actor to give only one observer
            // ownership of the pending preparation or retry.
            if a.is_dispatching(intent.call.position)
                || a.records().state().calls.get(&intent.call.position) != expected
            {
                return Ok(None);
            }
            let cut = a.account(|records, others| {
                let body = Body::Intent(intent.clone());
                let rows = records.with_preview(self.generation, &body, |proposed| {
                    accounting::rows(proposed, &self.driver.budgets)
                })??;
                self.driver.store.read(|conn| {
                    accounting::check(
                        conn,
                        &self.live.flow_id,
                        &self.live.run_id,
                        &self.driver.budgets,
                        others,
                        &rows,
                    )
                })?;
                let (cut, _) = records.append_pending(self.generation, body)?;
                Ok((cut, rows))
            })?;
            // No closer may pass between the possibly-sent fact and this count.
            let deadline_at = a
                .records()
                .state()
                .claim
                .as_ref()
                .ok_or_else(|| CoreError::Corrupt("dispatch has no claim".into()))?
                .deadline_at;
            self.driver.at_run(
                &self.live,
                Boundary::DriverAppended {
                    position: intent.call.position,
                },
                Some(intent.call.position),
                a.records().state(),
            )?;
            Ok(Some((
                a.dispatch_entrant_for(intent.call.position),
                cut,
                deadline_at,
            )))
        })?;
        let Some((entrant, cut, deadline_at)) = authorized else {
            return Ok(None);
        };
        self.driver.at(
            &self.live.run_id,
            Boundary::DriverAppended {
                position: intent.call.position,
            },
        )?;
        entrant.finish(|records| {
            records.sync_through(cut)?;
            self.driver.at_run(
                &self.live,
                Boundary::DriverSynced {
                    position: intent.call.position,
                },
                Some(intent.call.position),
                records.state(),
            )
        })?;
        self.driver.at(
            &self.live.run_id,
            Boundary::DriverSynced {
                position: intent.call.position,
            },
        )?;
        Ok(Some(Dispatch {
            driver: self.driver.clone(),
            live: self.live.clone(),
            generation: self.generation,
            intent,
            entrant,
            run: self.run.clone(),
            deadline_at,
        }))
    }

    /// A durable unkeyed Intent is possibly sent, including a crash before the
    /// actual send. Only proven-unsent deferrals may retry it automatically.
    pub fn recover_dispatches(&self) -> Result<Vec<Dispatch>> {
        self.recover_dispatches_inner(false)
    }

    fn recover_dispatches_for_worker(&self, reported: &BTreeSet<u64>) -> Result<Vec<Dispatch>> {
        self.recover_dispatches_excluding(true, reported, || {})
    }

    fn recover_dispatches_inner(&self, refuse_budgets: bool) -> Result<Vec<Dispatch>> {
        self.recover_dispatches_after_snapshot(refuse_budgets, || {})
    }

    fn recover_dispatches_after_snapshot(
        &self,
        refuse_budgets: bool,
        after_snapshot: impl FnOnce(),
    ) -> Result<Vec<Dispatch>> {
        self.recover_dispatches_excluding(refuse_budgets, &BTreeSet::new(), after_snapshot)
    }

    fn recover_dispatches_excluding(
        &self,
        refuse_budgets: bool,
        reported: &BTreeSet<u64>,
        after_snapshot: impl FnOnce(),
    ) -> Result<Vec<Dispatch>> {
        let mut dispatches = Vec::new();
        // Look at and copy only the calls the loop below can act on. Settled,
        // accepted and already reported calls are skipped there, and walking
        // the whole history on every pass made each new call cost the run's
        // full size.
        let snapshot: Vec<CallState> = self.with_records(|records| {
            records
                .summary()
                .unsettled()
                .iter()
                .filter(|position| !reported.contains(*position))
                .filter_map(|position| records.state().calls.get(position))
                .map(visited)
                .cloned()
                .collect()
        })?;
        after_snapshot();
        for call in &snapshot {
            // LongRunning lets the worker finish with Suspended. Keep its
            // acceptance or deferral intact until that suspension is handled;
            // a retry would consume the deferral before park can check it.
            if reported.contains(&call.identity.position) {
                continue;
            }
            if call.arrival.is_some() || call.sync.is_some() || call.accepted.is_some() {
                continue;
            }
            let Some(intent) = &call.intent else {
                if let Some(deferred) = &call.deferred {
                    if self.deadline_passed()? {
                        let value = serde_json::from_str::<basal_host::flow_refusal::FlowRefusal>(
                            &deferred.cause,
                        )
                        .map(|r| r.outcome().value)
                        .unwrap_or_else(|_| {
                            crate::kv::rejection("route_unavailable", &deferred.cause).value
                        });
                        self.local(
                            HostCall {
                                position: call.identity.position,
                                kind: call.identity.kind.clone(),
                                args: call.identity.args.clone(),
                            },
                            value,
                            None,
                            true,
                            call.identity.class,
                            Settlement::Rejected,
                        )?;
                        continue;
                    }
                    if !deferred.due(self.driver.services.now_ms()) {
                        continue;
                    }
                }
                let expected = call;
                let call = HostCall {
                    position: call.identity.position,
                    kind: call.identity.kind.clone(),
                    args: call.identity.args.clone(),
                };
                let view = self.with_records(|records| {
                    PrepareView::of(records.state(), records.summary(), &call)
                })?;
                let prepared = match self.prepare(&call, &view)? {
                    Prepared::Kv(limits) => {
                        local::prepare(&self.driver.store, &self.live, &view, &call, limits)?
                    }
                    other => other,
                };
                match prepared {
                    Prepared::Revoked { class, reason } => {
                        self.run.activate(self.generation, |a| {
                            a.account(|records, _| {
                                record_revoked(
                                    records,
                                    self.generation,
                                    CallIdentity::new(call, class),
                                    &reason,
                                    self.driver.services.now_ms(),
                                )?;
                                Ok(((), accounting::rows(records.state(), &self.driver.budgets)?))
                            })
                        })?;
                    }
                    Prepared::Deferred {
                        class,
                        cause,
                        retry_not_before,
                    } => self.defer_preparation(call, class, cause, retry_not_before)?,
                    Prepared::Remote(intent)
                        if call.position == intent.call.position
                            && CallIdentity::new(call.clone(), intent.call.class)
                                == intent.call
                            && intent.attempts == 1 =>
                    {
                        if let Some(dispatch) =
                            self.authorize_or_refuse(*intent, refuse_budgets, Some(expected))?
                        {
                            dispatches.push(dispatch);
                        }
                    }
                    Prepared::Local { value, effect } => self.local(
                        call,
                        value,
                        effect,
                        false,
                        StoredClass::Local,
                        Settlement::Fulfilled,
                    )?,
                    Prepared::Refused {
                        class,
                        value,
                        notify,
                    } => {
                        let position = call.position;
                        self.local(call, value, None, notify, class, Settlement::Rejected)?;
                        if notify {
                            self.driver.services.refusal_committed(&self.live, position);
                        }
                    }
                    _ => {
                        return Err(CoreError::Corrupt(
                            "issued call changed service class".into(),
                        ));
                    }
                }
                continue;
            };
            if self.run.activate(self.generation, |a| {
                Ok(a.is_dispatching(intent.call.position))
            })? {
                continue;
            }
            if let Some(deferred) = &call.deferred
                && !deferred.due(self.driver.services.now_ms())
            {
                continue;
            }
            if call.unknown.is_some() {
                continue;
            }
            if call.scope_cut
                || (!intent.call.class.safe_to_resend()
                    && !call.deferred.as_ref().is_some_and(|d| d.proven_unsent)
                    && !call.resolutions.last().is_some_and(|r| {
                        r.choice == "not_applied" && r.attempts == intent.attempts
                    }))
            {
                self.run.activate(self.generation, |a| {
                    if a.is_dispatching(intent.call.position)
                        || a.records().state().calls.get(&intent.call.position) != Some(call)
                    {
                        return Ok(());
                    }
                    a.records()
                        .append(
                            self.generation,
                            Body::Unknown {
                                position: call.identity.position,
                                reason: if call.scope_cut {
                                    "connection_lost"
                                } else {
                                    "basal_restarted"
                                }
                                .into(),
                            },
                        )
                        .map(|_| ())
                })?;
                continue;
            }
            let mut retry = intent.clone();
            retry.attempts = retry
                .attempts
                .checked_add(1)
                .ok_or_else(|| CoreError::Corrupt("attempts exhausted".into()))?;
            if matches!(retry.call.kind, basal_proto::CallKind::OpFor { .. }) {
                // User arguments, target, approved version and key stay frozen.
                // `replay` rechecks that core still includes the target in the
                // flow's audience. The send itself sets the run's deadline.
                let mut envelope: serde_json::Value =
                    serde_json::from_str(retry.frozen_request.as_str())
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                let controls = envelope
                    .as_object_mut()
                    .ok_or_else(|| CoreError::Corrupt("target envelope is not an object".into()))?;
                controls.insert("replay".into(), serde_json::Value::Bool(true));
                retry.frozen_request = JsonText::new(envelope.to_string())
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
            }
            retry.audit_at = self.driver.services.now_ms();
            retry.dispatch_count_window = Some(crate::run_records::DispatchCount {
                window_start: retry
                    .audit_at
                    .div_euclid(self.driver.budgets.dispatch_window_ms)
                    * self.driver.budgets.dispatch_window_ms,
                count: 1,
            });
            let proven_unsent = call.deferred.as_ref().is_some_and(|d| d.proven_unsent)
                || call
                    .resolutions
                    .last()
                    .is_some_and(|r| r.choice == "not_applied");
            if let Some(dispatch) =
                self.authorize_or_refuse(retry, refuse_budgets && proven_unsent, Some(call))?
            {
                dispatches.push(dispatch);
            }
        }
        Ok(dispatches)
    }

    pub fn release(&self, awaited: &[u64]) -> Result<Option<Outcome>> {
        let outcome = self.run.activate(self.generation, |a| {
            let records = a.records();
            // A dispatch can record a control refusal after the worker loop's
            // check. Once recorded, it seals all further deliveries, including
            // the refusal itself. Check under the same actor lock as release.
            if records.control_failure().is_some() {
                return Ok(None);
            }
            let outcome = records.release_next(self.generation, awaited)?;
            if let Some(released) = &outcome {
                self.driver.at_run(
                    &self.live,
                    Boundary::DriverReleased {
                        position: released.position,
                    },
                    Some(released.position),
                    a.records().state(),
                )?;
            }
            Ok(outcome)
        })?;
        if let Some(released) = &outcome {
            self.driver.at(
                &self.live.run_id,
                Boundary::DriverReleased {
                    position: released.position,
                },
            )?;
        }
        Ok(outcome)
    }

    pub fn park(&self, awaited: &[u64]) -> Result<bool> {
        self.run.activate(self.generation, |a| {
            let records = a.records();
            let waiting: BTreeSet<_> = awaited.iter().copied().collect();
            if waiting.is_empty()
                || waiting.len() != awaited.len()
                || waiting
                    .iter()
                    .any(|p| !records.state().calls.contains_key(p))
            {
                return Err(CoreError::Worker("invalid suspended awaited set".into()));
            }
            if waiting.iter().any(|p| {
                records.state().calls.get(p).is_some_and(|c| {
                    c.arrival.is_some()
                        || c.unknown.is_some()
                        || c.deferred
                            .as_ref()
                            .is_some_and(|d| d.due(self.driver.services.now_ms()))
                })
            }) {
                return Ok(false);
            }
            if waiting.iter().any(|p| {
                records
                    .state()
                    .calls
                    .get(p)
                    .is_some_and(|c| c.accepted.is_none() && c.deferred.is_none())
            }) {
                return Err(CoreError::Worker(
                    "suspension requires accepted or deferred calls".into(),
                ));
            }
            records.append(
                self.generation,
                Body::Parked {
                    awaited: awaited.to_vec(),
                },
            )?;
            Ok(true)
        })
    }

    pub fn requeue(&self, broken: bool) -> Result<()> {
        if self.driver.services.stopping() {
            return Err(CoreError::Cut);
        }
        self.run.activate(self.generation, |a| {
            let broken = a
                .records()
                .state()
                .broken
                .checked_add(u64::from(broken))
                .ok_or_else(|| CoreError::Corrupt("broken count exhausted".into()))?;
            a.records()
                .append(self.generation, Body::Requeued { broken })
                .map(|_| ())
        })
    }

    pub fn finish(&self, mut terminal: Terminal) -> Result<()> {
        if self.driver.services.stopping() {
            return Err(CoreError::Cut);
        }
        if terminal.live != self.live {
            return Err(CoreError::Invalid("terminal admission changed".into()));
        }
        if self.driver.services.removed(&self.live)? {
            terminal.state = crate::RunState::Cancelled;
            terminal.error_kind = Some("removed".into());
            terminal.error_detail = Some("the flow instance was removed".into());
            terminal.result = None;
        }
        self.driver
            .at(&self.live.run_id, Boundary::DriverBeforeClose)?;
        let services = &self.driver.services;
        terminal.close_within(
            &self.driver.registry,
            &self.run,
            Some(self.generation),
            services.clone(),
            services.close_patience(),
        )?;
        // The run's terminal write has committed, or waits for a call that may
        // take long; other groups need not wait for it.
        drop(
            self.completion
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take(),
        );
        Ok(())
    }
}

impl Dispatch {
    fn deadline(&self) -> i64 {
        self.run
            .deadline(self.deadline_at, self.driver.services.slept_ms())
    }

    fn not_sent(&self, retry_not_before: i64, cause: &str) -> Reply {
        Reply::Deferred(crate::run_records::Deferred {
            position: self.intent.call.position,
            retry_not_before,
            cause: cause.into(),
            audit_at: self.intent.audit_at,
            proven_unsent: true,
            refund_dispatch: true,
            attempt: None,
        })
    }

    /// Embedders may move this owned dispatch to a thread. It is already synced
    /// and counted, so close can stop the worker without racing the host reply.
    pub fn send(self) -> Result<()> {
        // A plain read checks only the in-memory cut bit. Store::write checks
        // the persisted lease epoch inside an IMMEDIATE transaction, preventing
        // a process whose lease was taken over from sending. The transaction
        // changes no rows. This orders authorization with Catalog cutover;
        // the transaction and actor locks are not held when the call leaves.
        let check = self.driver.store.write(|tx| {
            self.driver
                .services
                .dispatch_check(tx, &self.live, &self.intent)
        });
        let reply = match check {
            Err(error) => match error {
                CoreError::Invalid(reason) => {
                    let uncertain = self.intent.attempts > 1
                        && self.intent.call.class != StoredClass::Query
                        && self.entrant.inspect(|_, records| {
                            Ok(records
                                .state()
                                .calls
                                .get(&self.intent.call.position)
                                .is_none_or(|c| c.prior_maybe_sent()))
                        })?;
                    if uncertain {
                        let reason = self.entrant.inspect(|_, records| {
                            Ok(records
                                .state()
                                .calls
                                .get(&self.intent.call.position)
                                .map_or(basal_host::UnknownReason::BasalRestarted, |call| {
                                    call.ambiguous_reason()
                                }))
                        })?;
                        Reply::Unknown(reason.as_str().into())
                    } else {
                        Reply::Revoked(reason)
                    }
                }
                other => return Err(other),
            },
            Ok(DispatchCheck::CatalogWaiting { retry_not_before }) => {
                self.not_sent(retry_not_before, "awaiting local Catalog confirmation")
            }
            Ok(DispatchCheck::Authorized(_scope))
                if self.driver.services.now_ms() >= self.deadline() =>
            {
                self.not_sent(self.deadline(), "run deadline elapsed before dispatch")
            }
            Ok(DispatchCheck::Authorized(_scope)) => {
                match self.driver.services.dispatch(&self.live, &self.intent) {
                    Ok(reply) => reply,
                    // The store failed or the runtime is stopping, as in the check
                    // above: record nothing and let recovery decide about this
                    // call from its synced Intent.
                    Err(
                        error @ (CoreError::Cut | CoreError::Store(_) | CoreError::Unavailable(_)),
                    ) => {
                        return Err(error);
                    }
                    Err(error) => {
                        // The record keeps one of the fixed reasons only, since
                        // the operator's card is written from it.
                        tracing::warn!(
                            run_id = %self.live.run_id,
                            position = self.intent.call.position,
                            %error,
                            "a call's reply could not be processed; its outcome is unknown"
                        );
                        Reply::Unknown(basal_host::UnknownReason::ReplyUnreadable.as_str().into())
                    }
                }
            }
        };
        let usage_report = match &reply {
            Reply::Measured(_, report) => Some(*report),
            _ => None,
        };
        if matches!(reply, Reply::ScopeCut) {
            self.entrant.finish(|records| {
                records.append(
                    self.generation,
                    Body::CallScopeCut {
                        position: self.intent.call.position,
                    },
                )?;
                Ok(())
            })?;
        }
        self.driver.at(
            &self.live.run_id,
            Boundary::DriverDispatched {
                position: self.intent.call.position,
            },
        )?;
        self.entrant.inspect(|_, records| {
            self.driver.at_run(
                &self.live,
                Boundary::DriverDispatched {
                    position: self.intent.call.position,
                },
                Some(self.intent.call.position),
                records.state(),
            )
        })?;
        let position = self.intent.call.position;
        let mut handle = None;
        let mut committed = false;
        let mut arrived = false;
        let mut refused = false;
        self.entrant.account(|records| {
            match reply {
                Reply::Revoked(reason) => {
                    record_revoked(
                        records,
                        self.generation,
                        self.intent.call.clone(),
                        &reason,
                        self.intent.audit_at,
                    )?;
                    arrived = true;
                }
                Reply::Refused(refusal) => {
                    let state = records.state();
                    let value = refusal.outcome().value;
                    let arrival_seq = state.next_arrival_seq;
                    records.append(
                        self.generation,
                        Body::Deferred(crate::run_records::Deferred {
                            position,
                            retry_not_before: i64::MAX,
                            cause: serde_json::to_string(&refusal)
                                .map_err(|e| CoreError::Invalid(e.to_string()))?,
                            audit_at: self.intent.audit_at,
                            proven_unsent: true,
                            refund_dispatch: true,
                            attempt: None,
                        }),
                    )?;
                    if refusal.readiness() {
                        records.append(
                            self.generation,
                            Body::ScopeCut {
                                deadline_exempt: true,
                            },
                        )?;
                    }
                    records.append(
                        self.generation,
                        Body::Arrived(Arrival {
                            position,
                            arrival_seq,
                            outcome: "rejected".into(),
                            settlement: Settlement::Rejected,
                            value_hash: crate::ids::payload_hash(Settlement::Rejected, &value),
                            value,
                            handle: None,
                            usage: Some(crate::run_records::Usage {
                                input_tokens: 0,
                                output_tokens: 0,
                            }),
                            cost_micros: Some(0),
                            kv_effect: None,
                            durability: ArrivalDurability {
                                refusal_committed: true,
                                immediate_completion: true,
                                ..Default::default()
                            },
                        }),
                    )?;
                    committed = true;
                    arrived = true;
                    refused = true;
                }
                Reply::Accepted(h) => {
                    records.append(
                        self.generation,
                        Body::Accepted {
                            position,
                            handle: h.clone(),
                        },
                    )?;
                    handle = Some(h);
                    committed = true;
                }
                Reply::Completed(mut arrival) | Reply::Measured(mut arrival, _) => {
                    arrival.position = position;
                    arrival.arrival_seq = records.state().next_arrival_seq;
                    arrival.durability.immediate_completion = true;
                    if let Some(report) = usage_report {
                        records
                            .append(self.generation, Body::MeasuredUsage { position, report })?;
                    }
                    records.append(self.generation, Body::Arrived(arrival))?;
                    committed = true;
                    arrived = true;
                }
                Reply::Deferred(mut deferred) => {
                    deferred.position = position;
                    records.append(self.generation, Body::Deferred(deferred))?;
                }
                Reply::ScopeCut => {
                    records.append(
                        self.generation,
                        Body::Unknown {
                            position,
                            reason: "connection_lost".into(),
                        },
                    )?;
                }
                Reply::Unknown(reason) => {
                    records.append(self.generation, Body::Unknown { position, reason })?;
                }
            }
            if records.state().parked {
                records.append(self.generation, Body::Woken)?;
            }
            if committed || arrived {
                self.driver.at_run(
                    &self.live,
                    Boundary::HostArrived { position },
                    Some(position),
                    records.state(),
                )?;
            }
            Ok(((), accounting::rows(records.state(), &self.driver.budgets)?))
        })?;
        if committed {
            self.driver
                .at(&self.live.run_id, Boundary::HostArrived { position })?;
            if refused {
                self.driver.services.refusal_committed(&self.live, position);
            } else {
                self.driver
                    .services
                    .dispatch_committed(&self.live, position, handle.as_deref());
            }
        }
        #[cfg(test)]
        self.driver
            .hooks
            .before_dispatch_drop(&self.live.run_id, position);
        Ok(())
    }
}
