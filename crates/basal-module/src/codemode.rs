//! Exposes codemode operations without running JavaScript on the request
//! handler's thread. Admission writes the run, then basal-core's Supervisor
//! drives its fresh worker and tool calls on a separate blocking thread.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use basal_core::channel::{ChannelError, WorkerChannel, WorkerSource};
use basal_core::codemode::admission::{self, Admission};
use basal_core::codemode::supervisor::{Hold, Supervisor};
use basal_core::codemode::{READ_ON, RESULT_NOT_KEPT, store};
use basal_core::exchanged_requests;
use basal_core::{Clock, CoreError, Store};
use basal_host::Host;
use basal_host::tool_reply::omit_app_causes;
use cortexkit_role_tool_provider::call::ToolCallRequest;
use cortexkit_role_tool_provider::result::MAX_MODEL_VISIBLE_BYTES;
use cortexkit_role_tool_provider::{call, late_results, ops::TOOL_STOP_SESSION, withdraw};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use subc_protocol::ErrorBody;

use crate::key_lock::KeyLocks;
use crate::pool::{Binding, Pool};
use crate::tool::InvocationRefusal;

mod admission_wait;
mod large_result;
mod stop_session;

use large_result::Room;
pub(crate) use large_result::is_read;

fn storage(error: CoreError) -> ErrorBody {
    ErrorBody::new("storage_unavailable", error.to_string())
}

struct FreshWorkers(Pool);

impl WorkerSource for FreshWorkers {
    fn worker(&self) -> Result<Box<dyn WorkerChannel>, ChannelError> {
        self.0
            .acquire(Binding::Codemode)
            .map(|lease| Box::new(lease) as Box<dyn WorkerChannel>)
            .map_err(|error| ChannelError::Broken(error.to_string()))
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct CallRecord {
    carrier: String,
    key: String,
}

#[derive(Clone)]
pub(crate) struct Invocation {
    pub(crate) id: String,
    record: Option<CallRecord>,
}

impl From<admission::Refusal> for InvocationRefusal {
    fn from(refusal: admission::Refusal) -> Self {
        let error = if let Some(field) = refusal.field {
            crate::tool::invalid(field, refusal.message)
        } else {
            ErrorBody::new(refusal.code, refusal.message)
        };
        match refusal.origin {
            admission::RefusalOrigin::Ordinary => Self::Ordinary(error),
            admission::RefusalOrigin::RestoredProgram
            | admission::RefusalOrigin::ExchangedRequest => Self::Restored(error),
        }
    }
}

#[derive(Default)]
struct LateCalls {
    /// The run owed to each carrier record that chose a held answer.
    /// Returning the result directly to a later request cannot cancel that debt.
    held: BTreeMap<CallRecord, String>,
    /// Carrier records whose late result is durable, with publication time.
    /// Remembering them stops a timeout that raced with completion from
    /// reopening publication after the caller acknowledges the late result
    /// through `late_results.ack`. Only a foreground wait that began before the
    /// program ended can race this way, so an entry is kept for
    /// `PUBLISHED_MEMORY_MS` and then dropped, which keeps the map bounded.
    published: BTreeMap<CallRecord, i64>,
}

/// How long a published held run is remembered. A racing wait started before
/// the program ended, and a foreground wait lasts at most 25 s, so ten minutes
/// leaves a wide margin.
const PUBLISHED_MEMORY_MS: i64 = 10 * 60 * 1000;

impl LateCalls {
    fn mark_published(&mut self, record: CallRecord, now_ms: i64) {
        self.held.remove(&record);
        self.published.insert(record, now_ms);
        self.published
            .retain(|_, at| now_ms.saturating_sub(*at) < PUBLISHED_MEMORY_MS);
    }

    fn owes(&self, id: &str) -> bool {
        self.held.values().any(|run| run == id)
    }

    fn records_of(&self, id: &str) -> Vec<CallRecord> {
        self.held
            .iter()
            .filter(|(_, run)| run.as_str() == id)
            .map(|(record, _)| record.clone())
            .collect()
    }
}

#[derive(Clone)]
pub(crate) struct Codemode {
    supervisor: Supervisor,
    store: Arc<Store>,
    host: Arc<dyn Host>,
    clock: Clock,
    transport: Arc<dyn basal_host::transport::Transport>,
    admissions: Arc<KeyLocks>,
    admission_changes: Arc<admission_wait::Changes>,
    sessions: Arc<Mutex<stop_session::Sessions>>,
    /// One lock for each call being withdrawn.
    withdrawals: Arc<KeyLocks>,
    late_lock: Arc<Mutex<LateCalls>>,
    /// Set once the daemon has announced that it stops this process.
    restart_expected: Arc<AtomicBool>,
    incarnation: String,
}

impl Codemode {
    pub(crate) fn supervisor(&self) -> Supervisor {
        self.supervisor.clone()
    }
    pub(crate) fn new(
        store: Arc<Store>,
        hosts: &crate::module::Hosts,
        pool: Pool,
        config: &basal_core::Config,
    ) -> Result<Self, CoreError> {
        let supervisor = Supervisor::new(
            store.clone(),
            hosts.transport.clone(),
            Arc::new(FreshWorkers(pool)),
            config.clock.clone(),
            basal_proto::PreludeHash::of(include_str!(
                "../../basal-worker/src/codemode_prelude.js"
            )),
            config.shell_denylist.clone(),
        )?;
        let late_lock = Arc::new(Mutex::new(LateCalls::default()));
        let weak_store = Arc::downgrade(&store);
        let serial = late_lock.clone();
        let clock = config.clock.clone();
        let sessions = Arc::new(Mutex::new(stop_session::Sessions::default()));
        let live_sessions = sessions.clone();
        let admission_changes = Arc::new(admission_wait::Changes::default());
        let terminal_changes = admission_changes.clone();
        let retention = supervisor.held_retention_signal();
        supervisor.on_terminal(Arc::new(move |id| {
            live_sessions.lock().unwrap().finished(id);
            terminal_changes.signal();
            // A caller that still waits gets this result as its reply. One that
            // was already told "still running" gets it through the late-result
            // feed, which is written here. A caller that is told so only after
            // this check writes the feed entry itself.
            let owes_result = serial.lock().unwrap().owes(id);
            if owes_result
                && let Some(store) = weak_store.upgrade()
                && let Some(result) = Supervisor::result_for(&store, &clock, id)?
            {
                let reply = Settled::new(id, result);
                let mut late = serial.lock().unwrap();
                for record in late.records_of(id) {
                    publish_result_with_retention(
                        &store,
                        id,
                        &reply,
                        Some(&record),
                        retention.as_ref(),
                    )
                    .map_err(|e| CoreError::Invalid(e.message))?;
                    late.mark_published(record, clock.now_ms());
                }
            }
            Ok(())
        }));
        let codemode = Self {
            supervisor,
            store,
            host: hosts.host.clone(),
            clock: config.clock.clone(),
            transport: hosts.transport.clone(),
            admissions: Arc::default(),
            admission_changes,
            sessions,
            withdrawals: Arc::default(),
            late_lock,
            restart_expected: Arc::default(),
            incarnation: random_id().map_err(|e| CoreError::Invalid(e.message))?,
        };
        codemode
            .publish_recovered()
            .map_err(|e| CoreError::Invalid(e.message))?;
        Ok(codemode)
    }

    pub(crate) fn begin(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
    ) -> Result<Invocation, ErrorBody> {
        self.begin_guarded(context, request, || false)
    }

    pub(crate) fn admission_cancellation(&self) -> admission_wait::Cancellation<'_> {
        admission_wait::Cancellation::new(&self.admission_changes)
    }

    pub(crate) fn begin_guarded(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
        cancelled: impl Fn() -> bool,
    ) -> Result<Invocation, ErrorBody> {
        self.begin_watched(context, request, cancelled, |_| {})
            .map_err(InvocationRefusal::into_error)
    }

    /// [`Self::begin_guarded`], calling `stored` as soon as this call's program
    /// has its row. Core and the providers are only asked after that, so it can
    /// take much longer until the program starts. From here on the call can be
    /// answered with [`Self::wait`] and [`Self::running`].
    pub(crate) fn begin_watched(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
        cancelled: impl Fn() -> bool,
        stored: impl Fn(Invocation),
    ) -> Result<Invocation, InvocationRefusal> {
        let asked_at = std::time::Instant::now();
        let read_on = check_pin(request)?;
        let carrier = crate::tool::principal(&context.principal)?;
        let (scope, caller) = runner(context)?;
        let id = match &request.call_key {
            Some(key) => keyed_run_id(scope, caller.as_deref(), key),
            None => random_id()?,
        };
        let deadline = self.admission_changes.now() + admission_wait::WINDOW;
        let slot = self.admissions.key(&id);
        let _same_run = slot.lock();
        let interrupted = cancelled();
        let record_scope = serde_json::to_string(&context.identity()).unwrap();
        let custodian = if context.principal == subc_protocol::Principal::Direct {
            basal_host::core_identity::CORE_PRINCIPAL.to_owned()
        } else {
            carrier.clone()
        };
        let invoking_scope = basal_host::run_scope::Scope {
            reference: scope.scope_ref.clone(),
            epoch: scope.scope_epoch,
        };
        let completed_invocation = || Invocation {
            id: id.clone(),
            record: request.call_key.clone().map(|key| CallRecord {
                carrier: carrier.clone(),
                key,
            }),
        };
        let session = stop_session::session_key(context, carrier.clone());
        let register = |description: Option<&str>| {
            session.clone().map(|session| {
                stop_session::Registration::new(
                    &self.sessions,
                    &id,
                    session,
                    invoking_scope.clone(),
                    description,
                )
            })
        };
        let mut tracked = None;
        loop {
            // Capture the generation before checking SQLite so a racing commit
            // or cancellation cannot be missed between the check and the wait.
            let seen = self.admission_changes.snapshot();
            let expired = self.admission_changes.now() >= deadline;
            let cancelled_before_insert = || {
                cancelled()
                    || tracked
                        .as_ref()
                        .is_some_and(stop_session::Registration::stop_requested)
            };
            let attempt = admission::ToolInvocation {
                run_id: &id,
                caller: match &caller {
                    Some(agent_id) => admission::RunCaller::Agent(agent_id),
                    None => admission::RunCaller::Worker,
                },
                invoking_scope: invoking_scope.clone(),
                carrier: &carrier,
                call_key: request.call_key.as_deref(),
                record_scope: &record_scope,
                custodian: &custodian,
                bind_identity: &context.bind_identity,
                read_on,
                asked_at,
                cancelled: &cancelled_before_insert,
            };
            if interrupted {
                if let Some(refusal) =
                    admission::restored_tool_refusal(&self.store, &attempt).map_err(storage)?
                {
                    return Err(refusal.into());
                }
                self.abandon(&id)?;
                return Err(
                    ErrorBody::new("cancelled", "codemode cancelled before admission").into(),
                );
            }
            let mut newly_tracked = None;
            let mut worker = None;
            let admission = admission::admit_tool(
                &self.store,
                self.host.as_ref(),
                self.transport.as_ref(),
                &self.clock,
                &attempt,
                &request.arguments,
                |description| {
                    // The run has its row and slot now. Its worker starts while
                    // core opens the scope. If the program then can't start,
                    // dropping `worker` ends the process.
                    worker = Some(self.supervisor.start_worker(&id));
                    if tracked.is_none() {
                        newly_tracked = register(description);
                    }
                    stored(completed_invocation());
                },
            );
            let admission = match admission {
                Ok(admission) => admission,
                Err(error) => {
                    if worker.is_some() {
                        self.unfinished_start(&id);
                    }
                    return Err(storage(error).into());
                }
            };
            match admission {
                Admission::Refused(refusal) => {
                    if let Some(capacity) = refusal.capacity {
                        if expired {
                            return Err(admission_wait::busy(capacity).into());
                        }
                        if tracked.is_none() {
                            // A capacity refusal has already validated the description.
                            tracked = register(request.arguments["description"].as_str());
                        }
                        self.admission_changes.wait(seen, deadline);
                        continue;
                    }
                    if refusal.code == "cancelled"
                        && let Some(tracked) = &tracked
                    {
                        tracked.cancelled_before_admission();
                    }
                    return Err(refusal.into());
                }
                Admission::Existing(_) => return Ok(completed_invocation()),
                Admission::Admitted { run, start } => {
                    let tracked = tracked.or(newly_tracked);
                    if start.is_none() {
                        // Failed scope preparation commits its terminal row without
                        // the supervisor. The caller may already have been told
                        // that the program is running, and then waits for this.
                        self.supervisor.ended_in_admission(&id).map_err(storage)?;
                    }
                    if cancelled() {
                        self.abandon(&id)?;
                    } else if let Some(start) = start {
                        // A session stop waiting for admission will settle the run
                        // without running the program if its scope has just opened.
                        if !tracked.as_ref().is_some_and(|run| run.stop_requested()) {
                            match worker {
                                Some(worker) => self.supervisor.start_with(*run, *start, worker),
                                None => self.supervisor.start(*run, *start),
                            }
                            .map_err(|error| {
                                self.unfinished_start(&id);
                                storage(error)
                            })?;
                        }
                        if let Some(tracked) = tracked {
                            tracked.hand_off();
                        }
                    }
                    return Ok(completed_invocation());
                }
            }
        }
    }

    pub(crate) fn wait(
        &self,
        invocation: &Invocation,
        timeout: Duration,
    ) -> Result<Option<Value>, ErrorBody> {
        let id = &invocation.id;
        let result = self
            .supervisor
            .wait(id, timeout)
            .map_err(storage)?
            .map(|result| render(id, result));
        if result.is_none()
            && let Some(record) = &invocation.record
        {
            let mut late = self.late_lock.lock().unwrap();
            if !late.published.contains_key(record) && !late.held.contains_key(record) {
                self.store
                    .write(|tx| {
                        // Record the held decision before running() can return
                        // it. A concurrent inline reply does not cancel the late
                        // result owed to this caller.
                        tx.execute(
                            "UPDATE codemode_tool_calls SET published=0 WHERE carrier=?1 AND call_key=?2 AND published=1",
                            rusqlite::params![record.carrier, record.key],
                        )?;
                        Ok(())
                    })
                    .map_err(storage)?;
                late.held.insert(record.clone(), id.clone());
            }
        }
        self.publish()?;
        Ok(result)
    }

    /// The reply for a keyed call whose program is still running when the
    /// foreground wait ends.
    pub(crate) fn running(
        &self,
        invocation: &Invocation,
        consumer_capabilities: Option<&[String]>,
    ) -> Value {
        self.running_with_hold(invocation, consumer_capabilities).0
    }

    pub(crate) fn running_with_hold(
        &self,
        invocation: &Invocation,
        consumer_capabilities: Option<&[String]>,
    ) -> (Value, bool) {
        let holds = self.supervisor.holds(&invocation.id);
        (
            running(&invocation.id, &holds, consumer_capabilities),
            !holds.is_empty(),
        )
    }

    pub(crate) fn cancel(&self, invocation: &Invocation) -> Result<(), ErrorBody> {
        self.abandon(&invocation.id)?;
        self.publish()
    }

    /// From here on, a request that is cut counts as cut by the restart.
    pub(crate) fn expect_restart(&self) {
        self.restart_expected.store(true, Ordering::Release);
    }

    /// Ends a program that has its row but, after a failure of the store, no
    /// driver. Its caller may have been told already that it is running, and the
    /// row would hold its slot until the next start.
    fn unfinished_start(&self, id: &str) {
        if let Err(error) = self.abandon(id) {
            tracing::warn!(run_id = %id, code = %error.code, "a program that could not start keeps its slot until the next start");
        }
    }

    /// Ends a program whose request was cut. The SDK doesn't distinguish a
    /// caller's cancel from a lost connection, so a cut doesn't say why it
    /// ended. If the daemon announced a restart, report it as such.
    fn abandon(&self, id: &str) -> Result<(), ErrorBody> {
        if self.restart_expected.load(Ordering::Acquire) {
            self.supervisor.interrupt(id)
        } else {
            self.supervisor.cancel(id).map(|_| ())
        }
        .map_err(storage)
    }

    pub(crate) fn role(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
    ) -> Result<Value, ErrorBody> {
        if !matches!(request.name.as_str(), "tool.withdraw" | TOOL_STOP_SESSION) {
            call::check_call(request)?;
        }
        match request.name.as_str() {
            "role.describe" => Ok(crate::tool::describe()),
            "tool.catalog" => crate::tool::catalog(request.arguments.clone()),
            cortexkit_role_tool_provider::ops::TOOL_VIEWS => {
                crate::display::views(request.arguments.clone())
            }
            "tool.withdraw" => self.withdraw(context, request),
            TOOL_STOP_SESSION => self.stop_session(context, request),
            "late_results" => self.late(context, request.arguments.clone()),
            "late_results.ack" => self.ack(context, request.arguments.clone()),
            _ => Err(ErrorBody::new("unknown_tool", "basal serves only codemode")
                .with_detail(json!({"tool":request.name}))),
        }
    }

    fn withdraw(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
    ) -> Result<Value, ErrorBody> {
        let arguments = withdraw::parse_withdraw_request(request)?;
        let reason = withdrawal_reason(&request.arguments);
        let caller = crate::tool::principal(&context.principal)?;
        let scope = context.identity();
        let resolution = withdraw::resolve_carrier(&caller, scope.as_ref(), &arguments)
            .map_err(|e| e.error())?;
        let derived = runner(context)
            .ok()
            .map(|(scope, agent)| keyed_run_id(scope, agent.as_deref(), &arguments.call_key));
        let carrier = match &resolution {
            withdraw::CarrierResolution::Carrier(carrier)
            | withdraw::CarrierResolution::OwnerAsCarrier(carrier) => carrier,
        };
        // A repeat waits for the answer the first one saves. Cancelling may ask
        // core and providers, so withdrawals of other calls don't wait.
        let withdrawal = self.withdrawals.key(run_id(carrier, &arguments.call_key));
        let _same_call = withdrawal.lock();
        let (record, restored_derived, exchanged) = self
            .store
            .read(|conn| {
                let record = conn
                    .query_row(
                        "SELECT c.run_id,c.scope,c.withdrawal,r.run_id IS NOT NULL,
                                EXISTS (SELECT 1 FROM restored_programs WHERE run_id=c.run_id)
             FROM codemode_tool_calls c LEFT JOIN codemode_runs r USING(run_id)
             WHERE c.carrier=?1 AND c.call_key=?2",
                        rusqlite::params![carrier, arguments.call_key],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, Option<String>>(2)?,
                                row.get::<_, bool>(3)?,
                                row.get::<_, bool>(4)?,
                            ))
                        },
                    )
                    .optional()?;
                let restored_derived = derived
                    .as_deref()
                    .map(|id| store::is_restored_program(conn, id))
                    .transpose()?
                    .unwrap_or(false);
                let exchanged = record.is_none()
                    && !restored_derived
                    && exchanged_requests::contains_program(
                        conn,
                        carrier,
                        &arguments.call_key,
                        derived.as_deref(),
                    )?;
                Ok((record, restored_derived, exchanged))
            })
            .map_err(storage)?;
        let Some((id, record_scope, answer, retained, restored_record)) = record else {
            return if restored_derived || exchanged {
                Ok(unknown_withdrawal())
            } else if matches!(resolution, withdraw::CarrierResolution::OwnerAsCarrier(_)) {
                Err(withdraw::CallerProblem::CarrierRequired.error())
            } else {
                Ok(json!({"answer":"unknown_call"}))
            };
        };
        let record_scope: Option<cortexkit_role_tool_provider::scope::ScopeIdentity> =
            serde_json::from_str(&record_scope)
                .map_err(|e| crate::tool::invalid("scope", e.to_string()))?;
        withdraw::check_record_scope(record_scope.as_ref(), scope.as_ref())
            .map_err(|e| e.error())?;
        if restored_record || restored_derived {
            return Ok(unknown_withdrawal());
        }
        if let Some(answer) = answer {
            let answer: Value = serde_json::from_str(&answer)
                .map_err(|e| crate::tool::invalid("record", e.to_string()))?;
            return Ok(if !retained && answer["result_retained"] == true {
                unknown_withdrawal()
            } else {
                answer
            });
        }
        let result = self.supervisor.result(&id).map_err(storage)?;
        let answer = if let Some(result) = result {
            if result["status"] == "running" {
                let (settled, started) = self
                    .supervisor
                    .cancel_with_started(&id, reason)
                    .map_err(storage)?;
                if settled.is_none() {
                    json!({"answer":"completed","outcome":"unknown","result_retained":false})
                } else if let Some(settled) = settled
                    && settled["status"] != "cancelled"
                    && settled["status"] != "running"
                {
                    json!({"answer":"completed","result":render(&id, settled),"result_retained":true})
                } else if started {
                    json!({"answer":"already_started","outcome":"unknown"})
                } else {
                    json!({"answer":"withdrawn"})
                }
            } else {
                json!({"answer":"completed","result":render(&id, result),"result_retained":true})
            }
        } else {
            unknown_withdrawal()
        };
        self.store.write(|tx| {
            // Retention can prune the run between rendering and saving the reply.
            let answer = if answer["result_retained"] == true && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM codemode_runs WHERE run_id=?1)", [&id], |r| r.get::<_, bool>(0),
            )? {
                unknown_withdrawal()
            } else {
                answer
            };
            tx.execute("UPDATE codemode_tool_calls SET withdrawal=?3 WHERE carrier=?1 AND call_key=?2 AND withdrawal IS NULL",rusqlite::params![carrier,arguments.call_key,answer.to_string()])?;
            Ok(answer)
        }).map_err(storage)
    }

    /// Publishes every held call whose program has ended. Replies are laid out
    /// before the lock is taken: every caller's wait and late read needs it.
    fn publish(&self) -> Result<(), ErrorBody> {
        let retention = self.supervisor.held_retention_signal();
        let owed: BTreeSet<String> = {
            let late = self.late_lock.lock().unwrap();
            late.held.values().cloned().collect()
        };
        for id in owed {
            let Some(reply) = self.settled(&id)? else {
                continue;
            };
            let mut late = self.late_lock.lock().unwrap();
            for record in late.records_of(&id) {
                publish_result_with_retention(
                    &self.store,
                    &id,
                    &reply,
                    Some(&record),
                    retention.as_ref(),
                )?;
                late.mark_published(record, self.clock.now_ms());
            }
        }
        Ok(())
    }

    /// The reply of a program that has ended, or nothing while it runs.
    fn settled(&self, id: &str) -> Result<Option<Settled>, ErrorBody> {
        Ok(self
            .supervisor
            .terminal_result(id)
            .map_err(storage)?
            .map(|result| Settled::new(id, result)))
    }

    fn publish_recovered(&self) -> Result<(), ErrorBody> {
        let retention = self.supervisor.held_retention_signal();
        // A published=0 row left by a stopped process may have answered held,
        // so recovery must publish every terminal one. Rows marked inline by
        // this build are published=1 and do not appear here.
        let ids = self
            .store
            .read(|conn| {
                let mut statement = conn.prepare(
                    "SELECT DISTINCT run_id FROM codemode_tool_calls WHERE published=0
                     AND NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=codemode_tool_calls.run_id)",
                )?;
                Ok(statement
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .map_err(storage)?;
        for id in ids {
            if let Some(reply) = self.settled(&id)? {
                let _records = self.late_lock.lock().unwrap();
                publish_result_with_retention(&self.store, &id, &reply, None, retention.as_ref())?;
            }
        }
        maintain_late(&self.store, &self.clock)
    }

    fn head(&self, custodian: &str, first_seq: i64) -> Result<u64, ErrorBody> {
        self.store.read(|conn| Ok(conn.query_row(
            "SELECT MAX(
                COALESCE((SELECT MAX(seq) FROM codemode_late_results WHERE custodian=?1 AND seq>=?2),0),
                COALESCE((SELECT through_seq FROM codemode_late_acks WHERE custodian=?1 AND through_seq>=?2),0)
             )",
            rusqlite::params![custodian, first_seq],read_late_sequence)?)).map_err(storage)
    }

    fn late(&self, context: &crate::tool::Context, arguments: Value) -> Result<Value, ErrorBody> {
        let custodian = crate::tool::principal(&context.principal)?;
        let request: late_results::LateResultsRequest = serde_json::from_value(arguments)
            .map_err(|e| crate::tool::invalid("arguments", e.to_string()))?;
        let floor = late_restore_floor(&self.store)?;
        let first_seq = first_late_seq(floor);
        if floor.is_some() {
            // A refused pull must not publish a reply or age the copied feed.
            let head = self.head(&custodian, first_seq)?;
            late_results::check_since(&self.incarnation, head, request.since.as_ref())?;
        }
        self.publish()?;
        {
            let _records = self.late_lock.lock().unwrap();
            maintain_late(&self.store, &self.clock)?;
        }
        if floor.is_none() {
            let head = self.head(&custodian, first_seq)?;
            late_results::check_since(&self.incarnation, head, request.since.as_ref())?;
        }
        let limit = request.limit.unwrap_or(100).clamp(1, 1000) as usize;
        let since = request.since.map_or(0, |cursor| cursor.seq);
        let (rows, more) = self.store.read(|conn| {
            let sql_since = sql_integer(since)?.max(floor.unwrap_or(0));
            let sql_limit = i64::try_from(limit + 1)
                .map_err(|_| CoreError::Invalid(format!("late result limit {limit} is too large")))?;
            // A backlog may exceed one maintenance batch. Do not return any
            // overdue bodies even if their rows have not been reduced yet.
            let mut statement = conn.prepare(&format!(
                "SELECT seq, CASE WHEN expired=0 AND settled_at<=?4 THEN {EXPIRED_ENTRY} ELSE entry END
                 FROM codemode_late_results WHERE custodian=?1 AND seq>?2 ORDER BY seq LIMIT ?3",
            ))?;
            let mut rows = statement.query_map(rusqlite::params![custodian,sql_since,sql_limit,late_cutoff(&self.clock)],|row| Ok((read_late_sequence(row)?,row.get::<_,String>(1)?)))?;
            // One entry can hold a result near the transport bound, so a page
            // also ends at that size. Its first entry always goes out.
            let mut page = Vec::new();
            let mut bytes = 0;
            while let Some((seq, entry)) = rows.next().transpose()? {
                bytes += entry.len();
                if page.len() == limit
                    || (!page.is_empty()
                        && bytes > cortexkit_role_tool_provider::result::MAX_RESULT_BYTES)
                {
                    return Ok((page, true));
                }
                page.push((seq, entry));
            }
            Ok((page, false))
        }).map_err(storage)?;
        let mut cursor = since;
        let entries = rows
            .into_iter()
            .map(|(seq, entry)| {
                cursor = seq;
                serde_json::from_str::<Value>(&entry).expect("stored late entry")
            })
            .collect::<Vec<_>>();
        Ok(
            json!({"entries":entries,"cursor":{"provider_incarnation":self.incarnation,"seq":cursor},"more":more}),
        )
    }

    fn ack(&self, context: &crate::tool::Context, arguments: Value) -> Result<Value, ErrorBody> {
        let _records = self.late_lock.lock().unwrap();
        let custodian = crate::tool::principal(&context.principal)?;
        let request: late_results::AckRequest = serde_json::from_value(arguments)
            .map_err(|e| crate::tool::invalid("arguments", e.to_string()))?;
        let first_seq = first_late_seq(late_restore_floor(&self.store)?);
        late_results::check_since(
            &self.incarnation,
            self.head(&custodian, first_seq)?,
            Some(&request.through),
        )?;
        let through = sql_integer(request.through.seq).map_err(storage)?;
        if through < first_seq {
            return Ok(json!({}));
        }
        self.store.write(|tx| {
            tx.execute("INSERT INTO codemode_late_acks(custodian,through_seq) VALUES (?1,?2) ON CONFLICT(custodian) DO UPDATE SET through_seq=MAX(through_seq,excluded.through_seq)",rusqlite::params![custodian,through])?;
            tx.execute("DELETE FROM codemode_late_results WHERE custodian=?1 AND seq BETWEEN ?2 AND ?3",rusqlite::params![custodian,first_seq,through])?;
            Ok(())
        }).map_err(storage)?;
        Ok(json!({}))
    }

    pub(crate) fn stop(&self) -> Result<(), CoreError> {
        self.supervisor.shutdown()
    }
}

/// Checks the definition a `codemode` call is pinned to, and returns whether
/// that definition has `run_id`. A call without a pin was made from the
/// current one.
fn check_pin(request: &ToolCallRequest) -> Result<bool, ErrorBody> {
    let current = crate::tool::catalog_tool();
    // Pins by major version exist only since the definition has `run_id`.
    let shipped = &crate::schema_history::VERSIONS;
    let Some(pin) = crate::tool::check_pin(request, &current, shipped)? else {
        return Ok(true);
    };
    let is_current = pin.schema_digest == current.schema_digest;
    if !is_current && !crate::schema_history::CODEMODE.contains(&pin.schema_digest) {
        return Err(ErrorBody::new("tool_schema_changed","codemode input schema changed")
            .with_detail(json!({"tool":"codemode","expected":pin.schema_digest,"current":current.schema_digest})));
    }
    if pin.semantics != current.semantics {
        return Err(
            ErrorBody::new("tool_semantics_changed", "codemode semantics changed").with_detail(
                json!({"tool":"codemode","expected":pin.semantics,"current":current.semantics}),
            ),
        );
    }
    Ok(is_current)
}

/// Who may use `codemode` on this route: its scope, and the agent it is, or
/// none for a worker session.
fn runner(
    context: &crate::tool::Context,
) -> Result<(&subc_protocol::scope::ScopeStamp, Option<String>), ErrorBody> {
    let Some(scope) = &context.scope else {
        return Err(ErrorBody::new("no_scope", "codemode needs an agent scope"));
    };
    if scope.attributes.run_id.is_some() {
        return Err(ErrorBody::new(
            "scope_mismatch",
            "codemode cannot recurse from a run scope",
        ));
    }
    // A head runs programs as itself. A worker session (a mason, or a
    // sidekick session working for a head or a mason) runs them as a
    // worker run: core decides whether the worker may, and which head the
    // run works for, and basal never acts as that head.
    match crate::caller::from_route(Some(&context.principal), Some(scope)) {
        crate::caller::Caller::Agent { agent_id, .. } => Ok((scope, Some(agent_id))),
        _ if crate::caller::worker_scope(scope).is_some() => Ok((scope, None)),
        _ => Err(ErrorBody::new(
            "scope_mismatch",
            "the stamp does not identify a core-owned agent or worker",
        )),
    }
}

/// Reads the optional reason directly because this version of the tool-provider
/// library does not expose it on the decoded arguments.
fn withdrawal_reason(arguments: &Value) -> Option<&str> {
    let reason = arguments.get("reason")?.as_str()?;
    (reason.len() <= 64
        && reason
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase)
        && reason.split('_').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        }))
    .then_some(reason)
}

fn unknown_withdrawal() -> Value {
    json!({"answer":"completed","outcome":"unknown","result_retained":false})
}

fn keyed_run_id(
    scope: &subc_protocol::scope::ScopeStamp,
    agent: Option<&str>,
    key: &str,
) -> String {
    match agent {
        Some(agent) => run_id(agent, key),
        None => worker_run_id(&scope.scope_ref, key),
    }
}

fn random_id() -> Result<String, ErrorBody> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)
        .map_err(|e| ErrorBody::new("entropy_unavailable", e.to_string()))?;
    Ok(blake3::Hash::from_bytes(bytes).to_hex().to_string())
}

/// Length framing keeps pairs such as (ab,c) and (a,bc) distinct, following
/// basal's existing idempotency-key convention, in a separate hash domain.
pub fn run_id(agent: &str, key: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"basal/codemode/run/v1\0");
    for field in [agent, key] {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}

/// A worker's keyed run id: the worker's own scope ref and the call key,
/// framed like [`run_id`] but in a hash domain of its own, so a worker's id
/// never equals an agent's even when the agent id and scope ref are the same
/// text.
pub fn worker_run_id(scope_ref: &str, key: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"basal/codemode/worker-run/v1\0");
    for field in [scope_ref, key] {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}

/// Whether the run was stored by a build that failed an oversized return
/// value and kept only its head. Such a run is reported as a partial success,
/// not a failure: its tool calls ran and their effects stand, and a caller
/// that reads "failed" tends to repeat work that already happened.
fn cut_return(result: &Value) -> bool {
    result["status"] == "failed"
        && result["error"]["code"] == "result_too_large"
        && result.get("value_head").is_some_and(Value::is_string)
}

fn not_kept_warning(result: &Value) -> Option<&Value> {
    result["warnings"]
        .as_array()?
        .iter()
        .find(|warning| warning["code"] == RESULT_NOT_KEPT)
}

/// The line saying that the return value was too large to keep, or nothing.
fn not_kept(result: &Value) -> String {
    not_kept_warning(result)
        .and_then(|warning| warning["message"].as_str())
        .map(|message| format!("{message}\n"))
        .unwrap_or_default()
}

/// Leaves out warnings about tools the program never called, and adds what
/// the run's own fields say.
fn settle_warnings(result: &mut Value) {
    let mut warnings = result
        .get_mut("warnings")
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default();
    let calls = result["calls"].as_array().map_or(&[][..], Vec::as_slice);
    // Omitted providers have no known tool names, so their warnings must reach
    // the reply even when no affected tool could be called.
    let called = |tool: &Value| calls.iter().any(|call| call.get("tool") == Some(tool));
    warnings.retain_mut(|warning| {
        let detail_removed = omit_app_causes(warning);
        match warning["code"].as_str() {
            Some("core_refusal_detail") => !detail_removed,
            Some("tools_unavailable") if warning["reason"] == "provider_unavailable" => true,
            Some("tools_unavailable") => warning["tools"]
                .as_array()
                .is_some_and(|tools| tools.iter().any(called)),
            Some("tool_entry_invalid") => called(&warning["tool"]),
            _ => true,
        }
    });
    if result["keyless"] == true {
        warnings.push(json!({"code":"keyless","message":"This call had no key and can't be recovered if its reply is lost."}));
    }
    if calls
        .iter()
        .any(|call| call["outcome"] == "outcome_unknown")
    {
        warnings.push(json!({"code":"calls_unsettled","message":"Some calls have unknown outcomes and may still be running; they were never retried."}));
    }
    result["warnings"] = warnings.into();
}

/// The text of a settled run within `room`, and whether part of its value or
/// console output is missing from it.
fn render_text(id: &str, result: &Value, room: Room) -> (String, bool) {
    let cut = cut_return(result);
    let status = if cut {
        "completed, return value cut".to_owned()
    } else {
        result["status"]
            .as_str()
            .unwrap_or("failed")
            .replace("budget_exhausted:", "budget_exhausted: ")
    };
    let calls = result["calls"].as_array().map_or(&[][..], Vec::as_slice);
    let status = format!(
        "{status} · {} ms · {} calls · person wait {} ms\n",
        result["duration_ms"],
        result
            .get("call_count")
            .and_then(Value::as_u64)
            .unwrap_or(calls.len() as u64),
        result["person_wait_ms"]
    );
    // Most programs call no model tool, so the budget line shows only once
    // something was charged against it. The structured result always keeps
    // the budget.
    let dollars = result
        .get("budgets")
        .and_then(|b| b.get("model_cost_usd"))
        .filter(|budget| budget["spent"].as_f64().is_some_and(|spent| spent != 0.0))
        .map(|budget| {
            format!(
                "Model-call dollars: ${} spent · ${} remaining (limit ${})\n",
                budget["spent"], budget["remaining"], budget["limit"]
            )
        })
        .unwrap_or_default();
    // A section that reaches this limit makes the whole text too long, so it
    // is never shown as if it were complete.
    let section = || BoundedText::new(MAX_MODEL_VISIBLE_BYTES);
    let mut error = section();
    if cut {
        // The stored error message points "above" at the call table, which this
        // layout prints below, and the cut marker already gives the sizes.
        error.push_str(
            "The program finished and its tool calls ran. Its return value was over the 16 KiB limit, so only its start is shown. Return counts, ids or the first items to fit.\n",
        );
    } else if let Some(stored) = result.get("error") {
        error_text(&mut error, stored);
    }
    let mut value = section();
    if let Some(head) = result.get("value_head").and_then(Value::as_str) {
        value.push_str("\nReturn value, cut:\n");
        value.push_str(head);
        if !head.ends_with('\n') {
            value.push('\n');
        }
    }
    if let Some(stored) = result.get("value") {
        return_value_text(&mut value, stored);
    }
    // Empty sections are left out rather than printed as bare headings.
    let mut output = section();
    let stored = result["output"].as_str().unwrap_or("");
    if !stored.is_empty() {
        output.push_str("\nOutput:\n");
        output.push_str(stored);
        if !stored.ends_with('\n') {
            output.push('\n');
        }
    }
    let mut table = section();
    call_tables(&mut table, calls);
    let mut warned = section();
    let warnings = result["warnings"].as_array().map_or(&[][..], Vec::as_slice);
    for warning in warnings
        .iter()
        // Its message is the line under the status.
        .filter(|warning| warning["code"] != RESULT_NOT_KEPT)
    {
        if warned.full {
            break;
        }
        if warned.text.is_empty() {
            warned.push('\n');
        }
        warned.push_str("Warning: ");
        if let Some(message) = warning.get("message").and_then(Value::as_str) {
            warned.push_str(message);
        } else {
            warned.json(warning, false);
        }
        warned.push('\n');
    }
    let sections = large_result::Sections {
        status,
        not_kept: not_kept(result),
        dollars,
        error: error.text,
        value: value.text,
        output: output.text,
        calls: table.text,
        warnings: warned.text,
    };
    let whole = sections.whole();
    if room.holds(&whole) {
        (whole, false)
    } else {
        sections.cut(result, id, room)
    }
}

fn call_tables(text: &mut BoundedText, calls: &[Value]) {
    let summarise = calls.len() > 10;
    let mut wrote_details = false;
    let mut summaries = BTreeMap::new();
    for (position, call) in calls.iter().enumerate() {
        if text.full {
            return;
        }
        let tool = call["tool"].as_str().unwrap_or("");
        let outcome = call["outcome"].as_str().unwrap_or("");
        if summarise {
            // Order summary rows by each tool's first appearance in the run,
            // including calls shown in the detail table.
            let (_, count, total_ms, longest_ms) = summaries
                .entry(tool)
                .or_insert((position, 0_usize, 0_u128, 0_u64));
            if outcome == "ok" && call["waited_on_person"] == false {
                let duration_ms = call["duration_ms"].as_u64().unwrap_or(0);
                *count += 1;
                *total_ms += u128::from(duration_ms);
                *longest_ms = (*longest_ms).max(duration_ms);
                continue;
            }
        }
        if !wrote_details {
            text.push_str(
                "\nTool | Outcome | Waited on person | Duration (ms)\n--- | --- | --- | ---\n",
            );
            wrote_details = true;
        }
        text.push_fmt(format_args!(
            "{tool} | {outcome} | {} | {}\n",
            call["waited_on_person"],
            call.get("duration_ms")
                .map_or_else(|| "—".into(), Value::to_string)
        ));
    }
    let mut summaries: Vec<_> = summaries
        .into_iter()
        .filter(|&(_, (_, count, _, _))| count > 0)
        .collect();
    if summaries.is_empty() {
        return;
    }
    summaries.sort_unstable_by_key(|&(_, (position, _, _, _))| position);
    text.push_str(
        "\nSuccessful calls (summarised):\nTool | Calls | Total (ms) | Longest (ms)\n--- | --- | --- | ---\n",
    );
    for (tool, (_, count, total_ms, longest_ms)) in summaries {
        if text.full {
            break;
        }
        text.push_fmt(format_args!(
            "{tool} | {count} | {total_ms} | {longest_ms}\n"
        ));
    }
}

/// The return value as a model reads it. A string is shown verbatim, so its
/// line breaks stay line breaks instead of `\n` escapes inside quotes; objects
/// and arrays are pretty-printed JSON with a 2-space indent; null (also what an
/// `undefined` return becomes) is `none`. structuredContent keeps the raw value.
fn return_value_text(text: &mut BoundedText, value: &Value) {
    if value.is_null() {
        text.push_str("\nReturn value: none\n");
        return;
    }
    text.push_str("\nReturn value:\n");
    if let Value::String(body) = value {
        text.push_str(body);
    } else {
        text.json(value, true);
    }
    if !value.as_str().is_some_and(|body| body.ends_with('\n')) {
        text.push('\n');
    }
}

/// The run error as plain text: its code, its message, and any provider
/// detail as compact JSON on its own line.
fn error_text(text: &mut BoundedText, error: &Value) {
    let code = error["code"].as_str().unwrap_or("error");
    text.push_fmt(format_args!("Error ({code})"));
    match &error["message"] {
        Value::Null => {}
        Value::String(message) => {
            text.push_str(": ");
            text.push_str(message);
        }
        other => {
            text.push_str(": ");
            text.json(other, false);
        }
    }
    text.push('\n');
    if let Some(detail) = error.get("detail") {
        text.push_str("Error detail: ");
        text.json(detail, false);
        text.push('\n');
    }
}

fn render(id: &str, mut result: Value) -> Value {
    omit_app_causes(&mut result);
    if let Some(error) = result.get_mut("error") {
        omit_app_causes(error);
    }
    let cut = cut_return(&result);
    settle_warnings(&mut result);
    // Decided before the text is laid out, so the note about it has room.
    let omits_fields = serialized_size(&result) >= MAX_FIELDS_BYTES;
    let (text, text_is_cut) = if omits_fields {
        let (mut text, cut) = render_text(id, &result, Room::REPLY.less(STRUCTURED_OMITTED));
        text.push_str(STRUCTURED_OMITTED);
        (text, cut)
    } else {
        render_text(id, &result, Room::REPLY)
    };
    let not_kept_bytes = not_kept_warning(&result).map(|warning| warning["bytes"].clone());
    if omits_fields {
        omit_fields(result.as_object_mut().expect("codemode fields"));
    }
    result
        .as_object_mut()
        .expect("codemode fields")
        .remove(READ_ON);
    if let Some(bytes) = &not_kept_bytes {
        result["value"] = json!({"omitted":true,"original_bytes":bytes});
    }
    result["run_id"] = id.into();
    result["termination_reason"] = result["status"].clone();
    let code = result["error"]["code"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            let status = result["status"].as_str()?;
            (status != "completed" && status != "running").then(|| status.to_owned())
        });
    let mut reply = cortexkit_role_tool_provider::result::ToolResult::new(vec![
        cortexkit_role_tool_provider::result::ContentPart::text(text),
    ]);
    if cut || text_is_cut || not_kept_bytes.is_some() {
        result["partial"] = true.into();
    }
    // A run stored as failed for its size keeps that status and error in
    // structuredContent, for readers that check them. The reply itself is
    // not an error, so callers don't take the run's work as lost.
    if !cut && let Some(code) = code {
        let code = if let Some(budget) = code.strip_prefix("budget_exhausted:") {
            result["budget"] = budget.into();
            "budget_exhausted".to_owned()
        } else if valid_error_code(&code) {
            code
        } else {
            // Providers choose their codes freely, but this member has a
            // grammar. structuredContent.error.code keeps the provider's own.
            "provider_error".to_owned()
        };
        reply = reply.with_error(code);
    }
    let Value::Object(fields) = result else {
        unreachable!("codemode fields");
    };
    reply.structured_content = Some(fields);
    checked(&reply)
}

/// Whether the contract accepts `code` as a reply's `errorCode`.
fn valid_error_code(code: &str) -> bool {
    use cortexkit_role_tool_provider::result::{ContentPart, ToolResult, validate};
    validate(&ToolResult::new(vec![ContentPart::text("")]).with_error(code)).is_ok()
}

/// What the person is asked to do, by the provider's held reason.
fn held_need(reason: Option<&str>) -> String {
    match reason {
        Some("consent") => "needs their consent".into(),
        Some("login_handoff" | "login_capture") => "needs them to sign in".into(),
        Some(other) => format!("is waiting on them ({other})"),
        None => "is waiting on them".into(),
    }
}

/// Text for a run still going when the foreground wait ends. It names any
/// calls held on a person and says what basal does next: the program keeps
/// running, and basal retains its final result for this call.
fn running_text(holds: &[Hold]) -> String {
    const AFTER: &str = "When the program finishes, basal retains its final result for this call.";
    if holds.is_empty() {
        return format!(
            "Still running: the program had not finished when this reply was due. {AFTER}"
        );
    }
    let waiting = holds
        .iter()
        .map(|hold| {
            format!(
                "{} (call {}) {}",
                hold.tool,
                hold.index + 1,
                held_need(hold.reason.as_deref())
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let minutes = basal_host::run_scope::PERSON_WAIT_MS / 60_000;
    format!(
        "Waiting on the person: {waiting}. The program resumes when they answer; a run waits on people for at most {minutes} minutes in total. {AFTER}"
    )
}

pub(crate) fn running(id: &str, holds: &[Hold], consumer_capabilities: Option<&[String]>) -> Value {
    // Providers name the reasons, so the text has no bound of its own.
    let text = large_result::shorten(running_text(holds), Room::REPLY);
    let mut reply = cortexkit_role_tool_provider::result::ToolResult::new(vec![
        cortexkit_role_tool_provider::result::ContentPart::text(text),
    ])
    .with_structured_content(
        json!({"status":"running","run_id":id})
            .as_object()
            .unwrap()
            .clone(),
    );
    if cortexkit_role_tool_provider::consumer_reads_held_reply_v1(consumer_capabilities) {
        // The first hold that names a reason speaks for the run, and its
        // detail travels with it: for a consent hold that is the card's ask
        // id, which the calling agent needs to point the person at the right
        // card.
        let named = holds.iter().find(|hold| hold.reason.is_some());
        let reason = named
            .and_then(|hold| hold.reason.as_deref())
            .unwrap_or(cortexkit_role_tool_provider::result::held_reasons::RUNNING);
        let mut held = cortexkit_role_tool_provider::result::HeldReply::new(reason);
        if let Some(Value::Object(detail)) = named.and_then(|hold| hold.detail.clone()) {
            held = held.with_detail(detail);
        }
        reply = reply.with_held(held);
    }
    checked(&reply)
}

fn serialized_size(value: &impl serde::Serialize) -> usize {
    serde_json::to_vec(value).expect("JSON result").len()
}

const STRUCTURED_OMITTED: &str = "\nStructured fields were omitted for size.\n";

/// The most the structured fields may take, so that the reply stays under the
/// transport bound beside the longest text. JSON escaping makes a control
/// character six bytes. The rest is for identity, outcome and omission markers.
const MAX_FIELDS_BYTES: usize =
    cortexkit_role_tool_provider::result::MAX_RESULT_BYTES - 6 * MAX_MODEL_VISIBLE_BYTES - 8 * 1024;

/// Text up to `limit` bytes. A full writer stops serde's traversal, so a
/// value far over the limit is never rendered whole.
struct BoundedText {
    text: String,
    limit: usize,
    full: bool,
}

impl BoundedText {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
            full: false,
        }
    }
    fn push_str(&mut self, part: &str) {
        let _ = std::io::Write::write_all(self, part.as_bytes());
    }
    fn push(&mut self, ch: char) {
        self.push_str(ch.encode_utf8(&mut [0; 4]));
    }
    fn push_fmt(&mut self, args: std::fmt::Arguments<'_>) {
        let _ = std::io::Write::write_fmt(self, args);
    }
    fn json(&mut self, value: &Value, pretty: bool) {
        if self.full {
            return;
        }
        if pretty {
            let _ = serde_json::to_writer_pretty(self, value);
        } else {
            let _ = serde_json::to_writer(self, value);
        }
    }
}

impl std::io::Write for BoundedText {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.full {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        let mut valid = bytes.len().min(self.limit - self.text.len());
        self.full = valid < bytes.len();
        // JSON writes whole characters; keep only a valid prefix when one
        // crosses the limit.
        while std::str::from_utf8(&bytes[..valid]).is_err() {
            valid -= 1;
        }
        self.text
            .push_str(std::str::from_utf8(&bytes[..valid]).expect("UTF-8 prefix"));
        if self.full {
            Err(std::io::ErrorKind::WriteZero.into())
        } else {
            Ok(valid)
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Replaces the largest reducible fields with markers until the rest fits.
fn omit_fields(fields: &mut serde_json::Map<String, Value>) {
    let mut omitted = std::collections::BTreeSet::new();
    while serialized_size(fields) >= MAX_FIELDS_BYTES {
        // Keep outcome, identity, error code and budget accounting intact. A
        // successful run may have made writes; size must never turn it into an
        // error that encourages the caller to retry those writes.
        let Some((key, bytes)) = fields
            .iter()
            .filter(|(key, _)| {
                !matches!(
                    key.as_str(),
                    "status"
                        | "budgets"
                        | "duration_ms"
                        | "person_wait_ms"
                        | "call_count"
                        | "keyless"
                        | "error"
                        | READ_ON
                ) && !omitted.contains(key.as_str())
            })
            .map(|(key, value)| (key.clone(), serialized_size(value)))
            .chain(
                fields
                    .get("error")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                    .filter(|(key, _)| key.as_str() != "code")
                    .map(|(key, value)| (format!("error.{key}"), serialized_size(value)))
                    .filter(|(key, _)| !omitted.contains(key)),
            )
            .max_by_key(|(_, bytes)| *bytes)
        else {
            return;
        };
        let marker = json!({"omitted":true,"original_bytes":bytes});
        if let Some(member) = key.strip_prefix("error.") {
            fields.get_mut("error").unwrap()[member] = marker;
        } else {
            fields.insert(key.clone(), marker);
        }
        omitted.insert(key);
    }
}

/// The reply as sent. One that breaks the contract is replaced by a short error
/// that doesn't claim the program failed: a panic here would take down every
/// caller's reply, and at startup the module.
fn checked(reply: &cortexkit_role_tool_provider::result::ToolResult) -> Value {
    use cortexkit_role_tool_provider::result::{
        MAX_MODEL_VISIBLE_LINES, model_visible_bytes, model_visible_lines, validate,
    };
    let problem = match validate(reply) {
        Err(problem) => problem.to_string(),
        Ok(())
            if model_visible_bytes(reply) > MAX_MODEL_VISIBLE_BYTES
                || model_visible_lines(reply) > MAX_MODEL_VISIBLE_LINES =>
        {
            "content: over the model-visible limit".into()
        }
        Ok(()) => return serde_json::to_value(reply).expect("JSON result"),
    };
    tracing::error!(%problem, "a codemode reply broke the tool-result contract");
    json!({
        "content":[{"type":"text","text":"Basal could not build a valid reply for this program. Its tool calls may have run, so look at what they did before repeating it."}],
        "isError":true,
        "errorCode":"engine_error",
    })
}

/// The final reply of a program that has ended, with the outcome that its
/// late-result notice names.
struct Settled {
    reply: Value,
    outcome: String,
}

impl Settled {
    fn new(id: &str, result: Value) -> Self {
        let finished = result["status"] == "completed" || cut_return(&result);
        let reply = render(id, result);
        let outcome = match reply["isError"].as_bool() {
            Some(true) => reply["errorCode"].as_str().unwrap_or("unknown"),
            _ if finished => "ok",
            _ => "unknown",
        }
        .to_owned();
        Self { reply, outcome }
    }
}

#[cfg(test)]
fn publish_result(
    store: &Store,
    id: &str,
    reply: &Settled,
    record: Option<&CallRecord>,
) -> Result<(), ErrorBody> {
    publish_result_with_retention(store, id, reply, record, None)
}

fn publish_result_with_retention(
    store: &Store,
    id: &str,
    Settled { reply, outcome }: &Settled,
    record: Option<&CallRecord>,
    retention: Option<&basal_core::codemode::retention::Signal>,
) -> Result<(), ErrorBody> {
    let first_seq = first_late_seq(late_restore_floor(store)?);
    let records = store.read(|conn| {
        let base = "SELECT carrier,call_key,scope,custodian FROM codemode_tool_calls WHERE run_id=?1 AND published=0
                    AND NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=?1)";
        let row = |row: &rusqlite::Row<'_>| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?));
        Ok(if let Some(record) = record {
            conn.prepare(&format!("{base} AND carrier=?2 AND call_key=?3"))?
                .query_map(rusqlite::params![id, record.carrier, record.key], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?
        } else {
            conn.prepare(base)?.query_map([id], row)?.collect::<rusqlite::Result<Vec<_>>>()?
        })
    }).map_err(storage)?;
    for (carrier, key, scope, custodian) in records {
        let scope: cortexkit_role_tool_provider::scope::ScopeIdentity =
            serde_json::from_str::<Option<_>>(&scope)
                .map_err(|e| crate::tool::invalid("record", e.to_string()))?
                .ok_or_else(|| crate::tool::invalid("record", "missing scope"))?;
        let settled_at: i64 = store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT ended_at FROM codemode_runs WHERE run_id=?1",
                    [id],
                    |row| row.get(0),
                )?)
            })
            .map_err(storage)?;
        let event_id = run_id(&carrier, &format!("{key}:{id}:terminal"));
        let entry = late_results::LateEntry::new(
            late_results::kinds::RESULT,
            &scope.owner,
            &scope.scope_ref,
            scope.scope_epoch,
            custodian.clone(),
            key.clone(),
            event_id.clone(),
            settled_at.max(0) as u64,
        )
        .with_result(reply.clone());
        let inserted = store.write(|tx| {
            let inserted = tx.execute("INSERT OR IGNORE INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES (?1,?2,?3,?4)",
                rusqlite::params![custodian,serde_json::to_string(&entry).unwrap(),event_id,settled_at])?;
            if inserted != 0 {
                basal_core::bus_outbox::enqueue_late_result_wake(tx, &custodian, &key, outcome, &event_id, settled_at)?;
                trim_late(tx, &custodian, Some(&scope.owner), Some((&scope.scope_ref, scope.scope_epoch)), first_seq)?;
            }
            tx.execute("UPDATE codemode_tool_calls SET published=1 WHERE carrier=?1 AND call_key=?2",rusqlite::params![carrier,key])?;
            Ok(inserted != 0)
        }).map_err(storage)?;
        if inserted && let Some(retention) = retention {
            // A late reply can be published after the worker last read its
            // deadlines, even after pruning removed the run it came from.
            retention.notify();
        }
    }
    Ok(())
}

const LATE_BATCH: i64 = 128;
const EXPIRED_ENTRY: &str = "json_set(json_remove(entry,'$.result'),'$.kind','expired',
    '$.reduced',json('true'),'$.outcome','expired')";

fn late_cutoff(clock: &Clock) -> i64 {
    clock
        .now_ms()
        .saturating_sub(basal_core::codemode::retention::RETENTION_MS)
}

fn read_late_sequence(row: &rusqlite::Row<'_>) -> rusqlite::Result<u64> {
    let value: i64 = row.get(0)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, value))
}

fn sql_integer(value: u64) -> Result<i64, CoreError> {
    i64::try_from(value)
        .map_err(|_| CoreError::Invalid(format!("SQLite integer out of range: {value}")))
}

fn late_restore_floor(store: &Store) -> Result<Option<i64>, ErrorBody> {
    store
        .restored_program_floor()
        .and_then(|floor| floor.map(sql_integer).transpose())
        .map_err(storage)
}

fn first_late_seq(floor: Option<i64>) -> i64 {
    // Restore validation guarantees room for a sequence above the floor.
    floor.map_or(i64::MIN, |floor| floor + 1)
}

fn trim_late(
    tx: &rusqlite::Transaction<'_>,
    custodian: &str,
    owner: Option<&str>,
    scope: Option<(&str, u64)>,
    first_seq: i64,
) -> Result<(), CoreError> {
    let expired = scope.is_none();
    let (reference, epoch) = scope.unzip();
    let epoch = epoch.map(sql_integer).transpose()?;
    // Limit only the affected partition of the local feed. Copied rows are
    // outside the cap and can only be removed by age retention.
    let mut trim = tx.prepare(
        "DELETE FROM codemode_late_results WHERE seq IN (
            SELECT seq FROM codemode_late_results WHERE custodian=?1 AND expired=?2
              AND seq>=?7
              AND json_extract(entry,'$.owner') IS ?3
              AND (?2 OR (json_extract(entry,'$.ref')=?4 AND json_extract(entry,'$.scope_epoch')=?5))
            ORDER BY seq DESC LIMIT ?6 OFFSET 1000
         ) RETURNING custodian,seq",
    )?;
    let deleted = trim
        .query_map(
            rusqlite::params![
                custodian, expired, owner, reference, epoch, LATE_BATCH, first_seq
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    basal_core::codemode::retention::raise_late_cursor_floors(tx, deleted)
}

fn maintain_late(store: &Store, clock: &Clock) -> Result<(), ErrorBody> {
    let first_seq = first_late_seq(late_restore_floor(store)?);
    let cutoff = late_cutoff(clock);
    let due = store
        .read(|conn| {
            Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM codemode_late_results WHERE expired=0 AND settled_at<=?1)",
        [cutoff], |r| r.get::<_, bool>(0),
    )?)
        })
        .map_err(storage)?;
    if !due {
        return Ok(());
    }
    store
        .write(|tx| {
            let affected: BTreeSet<(String, Option<String>)> = {
                let mut reduce = tx.prepare(&format!(
                    "UPDATE codemode_late_results SET
                    entry={EXPIRED_ENTRY},
                    expired=1 WHERE seq IN (
                        SELECT seq FROM codemode_late_results WHERE expired=0 AND settled_at<=?1
                        ORDER BY settled_at,seq LIMIT ?2
                    ) RETURNING custodian,json_extract(entry,'$.owner')",
                ))?;
                reduce
                    .query_map(rusqlite::params![cutoff, LATE_BATCH], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?
                    .collect::<rusqlite::Result<_>>()?
            };
            for (custodian, owner) in affected {
                trim_late(tx, &custodian, owner.as_deref(), None, first_seq)?;
            }
            Ok(())
        })
        .map_err(storage)
}

#[cfg(test)]
#[path = "codemode_result_tests.rs"]
mod result_tests;

#[cfg(test)]
#[path = "codemode_bus_tests.rs"]
mod bus_tests;

#[cfg(test)]
#[path = "codemode_tests.rs"]
mod late_cursor_tests;

#[cfg(test)]
#[path = "codemode/restore_tests.rs"]
mod restore_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_event_late_publish_reschedules_retention_even_if_the_run_was_pruned() {
        use basal_core::codemode::{
            retention::RETENTION_MS,
            store::{NewRun, Status, Terminal},
        };
        use basal_core::{Durability, NoHooks, restore_at_rest};

        struct NoWorkers;
        impl WorkerSource for NoWorkers {
            fn worker(&self) -> Result<Box<dyn WorkerChannel>, ChannelError> {
                panic!("a stored result needs no worker")
            }
        }

        let dir = basal_testkit::harness::scratch("held-late-publish-retention");
        let path = dir.join("store.db");
        let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
        let log = dir.join("run-log");
        basal_core::run_cutover::Migration::new(store.clone(), &log, Arc::new(NoHooks))
            .run()
            .unwrap();
        std::fs::remove_dir_all(log).unwrap();
        let now = 2 * RETENTION_MS;
        restore_at_rest::prepare(
            &store,
            restore_at_rest::Inputs {
                run_id: "retention-restore",
                this_computer: false,
                restored_at_ms: now,
                read_at_ms: now,
            },
        )
        .unwrap();
        drop(store);
        let store = Arc::new(Store::open_serving(&path, Durability::throwaway()).unwrap());
        let clock = Clock::manual(now);
        let supervisor = Supervisor::new(
            store.clone(),
            Arc::new(crate::unconfigured::UnconfiguredTransport),
            Arc::new(NoWorkers),
            clock.clone(),
            basal_proto::PreludeHash::of("test"),
            Default::default(),
        )
        .unwrap();
        let worker = supervisor
            .start_held_retention(|error| panic!("{error}"))
            .unwrap();
        assert_eq!(worker.parked_for_test(), (None, 0));

        let scope = cortexkit_role_tool_provider::scope::ScopeIdentity {
            owner: "reserved:prefrontal".into(),
            scope_ref: "session".into(),
            scope_epoch: 7,
        };
        store.write(|tx| {
            store::insert_run(tx, &NewRun {
                run_id: "new-run", agent_id: "agent", program: "return 1;", catalog: "[]",
                catalog_digest: &"a".repeat(64), description: None, limits: "{}", scope: "{}",
                admitted_at: 1, deadline_ms: 100,
            }, Some(&Terminal {
                status: Status::Completed, value: Some("1".into()), value_head: None,
                error: None, output: String::new(), warnings: "[]".into(),
            }))?;
            tx.execute("INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,published)
                        VALUES('reserved:broca','key','new-run',?1,'reserved:broca',0)",
                        [serde_json::to_string(&scope).unwrap()])?;
            // Simulate pruning between publication's ended_at read and its
            // commit, without racing a second thread against that short gap.
            tx.execute_batch("CREATE TRIGGER prune_during_publication BEFORE INSERT ON codemode_late_results BEGIN
                    INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES('new-run',172800000);
                    DELETE FROM codemode_runs WHERE run_id='new-run';
                END;")?;
            Ok(())
        }).unwrap();
        publish_result_with_retention(
            &store,
            "new-run",
            &Settled {
                reply: json!({"value":1}),
                outcome: "ok".into(),
            },
            None,
            supervisor.held_retention_signal().as_ref(),
        )
        .unwrap();
        assert_eq!(
            worker.parked_for_test(),
            (
                Some(Duration::from_millis((5 * RETENTION_MS + 1) as u64)),
                0
            )
        );
        clock.set(7 * RETENTION_MS + 1);
        assert_eq!(worker.parked_for_test(), (None, 1));
        store
            .read(|conn| {
                assert_eq!(
                    conn.query_row("SELECT count(*) FROM codemode_runs", [], |row| row
                        .get::<_, i64>(0))?,
                    0
                );
                assert_eq!(
                    conn.query_row("SELECT count(*) FROM codemode_late_results", [], |row| row
                        .get::<_, i64>(
                        0
                    ))?,
                    0
                );
                Ok(())
            })
            .unwrap();
        drop((worker, supervisor, store));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn withdrawal_reason_accepts_only_short_snake_case_words() {
        for reason in ["open_reason_v2".into(), "a".repeat(64)] {
            let arguments = json!({"reason":reason});
            assert_eq!(withdrawal_reason(&arguments), Some(reason.as_str()));
        }
        for reason in [
            json!(""),
            json!("_first"),
            json!("last_"),
            json!("two__words"),
            json!("two-words"),
            json!("Person_Stopped"),
            json!("é"),
            json!("1reason"),
            json!("a".repeat(65)),
            json!(17),
            json!({"person_stopped":true}),
        ] {
            assert_eq!(
                withdrawal_reason(&json!({"reason":reason})),
                None,
                "{reason}"
            );
        }
        assert_eq!(withdrawal_reason(&json!({"call_key":"call"})), None);
    }

    #[test]
    fn translation_data_is_not_a_reserved_name_in_program_values() {
        let value = json!({"detail":{"causes":["user data"]}});
        let warning = json!({"code":"tools_unavailable","reason":"provider_unavailable",
            "message":"unavailable","detail":{"causes":["app only"],"nested":value}});
        let result = render(
            "r",
            json!({"status":"completed","calls":[],"value":value,
            "duration_ms":1,"person_wait_ms":0,"warnings":[warning]}),
        );
        let fields = &result["structuredContent"];
        assert_eq!(fields["value"], value);
        assert_eq!(fields["warnings"][0]["detail"], json!({"nested":value}));
        assert!(!result.to_string().contains("app only"));
    }

    #[test]
    fn stored_failed_return_head_renders_with_calls_but_never_as_value() {
        use basal_core::codemode::store::{
            self, CallStart, NewRun, Outcome, RunError, Status, Terminal,
        };

        let root = std::env::temp_dir().join(format!("basal-return-head-{}", random_id().unwrap()));
        let store =
            Store::open(root.join("basal.db"), basal_core::Durability::throwaway()).unwrap();
        let prefix = "{\"job_id\":\"remote-123\",\"output\":\"λ";
        let head = format!(
            "{prefix}\n… cut: 20843 bytes returned, the first {} shown",
            prefix.len()
        );
        let message = "return value has 20843 bytes; the limit is 16384. The tool calls above already ran. Return only what is needed next, such as counts, ids or the first items";
        store
            .write(|tx| {
                store::insert_run(
                    tx,
                    &NewRun {
                        run_id: "r",
                        agent_id: "agent",
                        program: "return result;",
                        catalog: "[]",
                        catalog_digest: &"a".repeat(64),
                        description: None,
                        limits: "{}",
                        scope: "{}",
                        deadline_ms: 1000,
                        admitted_at: 100,
                    },
                    None,
                )?;
                store::insert_call(tx, "r", 0, "bash", 2, CallStart::Intent { at: 100 })?;
                store::record_outcome(tx, "r", 0, Outcome::Ok, None, 108)?;
                store::commit_terminal(
                    tx,
                    "r",
                    &Terminal {
                        status: Status::Failed,
                        value: None,
                        value_head: Some(head.clone()),
                        error: Some(RunError {
                            code: "result_too_large".into(),
                            message: message.into(),
                        }),
                        output: String::new(),
                        warnings: "[]".into(),
                    },
                    110,
                )?;
                Ok(())
            })
            .unwrap();
        let run = Supervisor::result_for(&store, &Clock::manual(110), "r")
            .unwrap()
            .unwrap();
        assert!(run.get("value").is_none());
        let result = render("r", run);
        let fields = &result["structuredContent"];
        assert_eq!(fields["status"], "failed");
        assert_eq!(fields["error"]["code"], "result_too_large");
        assert_eq!(fields["error"]["message"], message);
        assert_eq!(fields["value_head"], head);
        assert_eq!(fields["partial"], true);
        assert!(fields.get("value").is_none());
        // The program finished, so the reply is a partial success, not an error.
        assert_ne!(result["isError"], true);
        assert!(result.get("errorCode").is_none());
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("completed, return value cut · "), "{text}");
        assert!(!text.contains("failed"), "{text}");
        assert!(text.contains(&format!(
            "The program finished and its tool calls ran. Its return value was over the 16 KiB limit, so only its start is shown. Return counts, ids or the first items to fit.\n\nReturn value, cut:\n{head}\n"
        )));
        assert!(text.contains("\nTool | Outcome | Waited on person | Duration (ms)\n--- | --- | --- | ---\nbash | ok | false | 8\n"));
        assert!(text.find("Return value, cut:").unwrap() < text.find("Tool | Outcome").unwrap());
        assert!(!text.contains("\nReturn value:\n"));
        let decoded = serde_json::from_value(result).unwrap();
        cortexkit_role_tool_provider::result::validate(&decoded).unwrap();
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn late_retention_bounds_each_session_then_expired_owner() {
        let root = std::env::temp_dir().join(format!("basal-late-caps-{}", random_id().unwrap()));
        let store =
            Store::open(root.join("basal.db"), basal_core::Durability::throwaway()).unwrap();
        let clock = Clock::manual(100);
        store.write(|tx| {
            for session in ["one","two"] {
                for n in 0..1002 {
                    let event = format!("{session}:{n}");
                    let entry = late_results::LateEntry::new("result","reserved:prefrontal",session,7,"reserved:broca",event.clone(),event.clone(),100).with_result(json!(42));
                    tx.execute("INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES ('reserved:broca',?1,?2,100)",rusqlite::params![serde_json::to_string(&entry).unwrap(),event])?;
                }
                trim_late(tx, "reserved:broca", Some("reserved:prefrontal"), Some((session, 7)), i64::MIN)?;
            }
            Ok(())
        }).unwrap();
        maintain_late(&store, &clock).unwrap();
        store
            .read(|conn| {
                let count: i64 =
                    conn.query_row("SELECT COUNT(*) FROM codemode_late_results", [], |row| {
                        row.get(0)
                    })?;
                assert_eq!(count, 2000);
                let oldest: String = conn.query_row(
                    "SELECT event_id FROM codemode_late_results ORDER BY seq LIMIT 1",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(oldest, "one:2");
                Ok(())
            })
            .unwrap();
        clock.advance(24 * 60 * 60 * 1000);
        maintain_late(&store, &clock).unwrap();
        let expired = store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM codemode_late_results WHERE expired=1",
                    [],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap();
        assert_eq!(expired, LATE_BATCH);
        let batch = usize::try_from(LATE_BATCH).unwrap();
        for _ in 0..(2_000 - batch).div_ceil(batch) {
            maintain_late(&store, &clock).unwrap();
        }
        store
            .read(|conn| {
                let (count, expired): (i64, i64) = conn.query_row(
                    "SELECT COUNT(*),SUM(expired) FROM codemode_late_results",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                assert_eq!((count, expired), (1000, 1000));
                let entry: String = conn.query_row(
                    "SELECT entry FROM codemode_late_results ORDER BY seq LIMIT 1",
                    [],
                    |row| row.get(0),
                )?;
                let entry: Value = serde_json::from_str(&entry).unwrap();
                assert_eq!(entry["event_id"], "two:2");
                assert_eq!(entry["kind"], "expired");
                assert!(entry.get("result").is_none());
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
pub(crate) mod producer_alloc {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    struct Alloc;
    std::thread_local! { static MAX: Cell<Option<usize>> = const { Cell::new(None) }; }
    fn record(size: usize) {
        let _ = MAX.try_with(|max| {
            if let Some(old) = max.get() {
                max.set(Some(old.max(size)));
            }
        });
    }
    unsafe impl GlobalAlloc for Alloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(size);
            unsafe { System.realloc(ptr, layout, size) }
        }
    }
    #[global_allocator]
    static ALLOC: Alloc = Alloc;

    pub(crate) fn largest(f: impl FnOnce()) -> usize {
        MAX.with(|max| max.set(Some(0)));
        f();
        MAX.with(|max| max.replace(None).unwrap())
    }
}

#[cfg(test)]
mod producer_tests {
    use super::*;

    #[test]
    fn model_text_never_builds_the_omitted_output_start() {
        let result = json!({"status":"completed","duration_ms":1,"person_wait_ms":0,"output":"x".repeat(16*1024*1024),"calls":[],"warnings":[]});
        let largest = producer_alloc::largest(|| {
            let mut section = BoundedText::new(MAX_MODEL_VISIBLE_BYTES);
            section.push_str(result["output"].as_str().unwrap());
            section.json(&result, true);
            assert!(section.full);
            assert_eq!(section.text.len(), MAX_MODEL_VISIBLE_BYTES);
        });
        assert!(
            largest <= 128 * 1024,
            "omitted model text allocated {largest} bytes"
        );
    }

    #[test]
    fn a_streamed_cut_keeps_a_valid_prefix_of_split_characters() {
        let input = "é\u{0000}\"\\\n".repeat(400);
        for limit in 0..32 {
            let mut writer = BoundedText::new(limit);
            writer.push_str(&input);
            assert_eq!(writer.text, basal_proto::utf8_prefix(&input, limit));
            assert!(writer.full);
        }
    }
}
