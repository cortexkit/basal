//! Basal's `agent-data/v1` participant: what Entorhinal calls to move an
//! agent's flows to another computer (`cortexkit-role-agent-data`,
//! CONTRACT.md).
//!
//! The ten ops are served on the internal service `agent-data`, to the
//! attested `reserved:entorhinal` only (`serve.rs` decides that before any of
//! this runs). One ref names a whole agent: `{ref_kind: "agent", ref:
//! <agent_id>}` covers every flow that belongs to the agent.
//!
//! - **Source:** `prepare` freezes the agent and encodes its flows as a
//!   `basal-flows/2` stream into a private staging file in the same store
//!   transaction, then admits the bytes through Engram's door. Once the
//!   door has stored them on this computer the step is done: after
//!   Entorhinal seals the cut, Engram sends it to the other computer over
//!   the message bus the two share, so nothing here waits for a cloud
//!   backup, which many computers don't have. `export` names the stream; `release`
//!   turns the freeze into a tombstone, or, when the agent goes to an
//!   archive file, into an archive hold that keeps its flows here as they
//!   are; `abort` lifts it.
//! - **Receiver:** `import` reads Basal's stream for the cut through the
//!   door into staging and checks its digest, format and contents, writing
//!   no live row. `activate` writes the flows in one transaction. A flow
//!   approved on the source waits disabled until this computer's prefrontal
//!   reports the same code active, which the engine checks outside the
//!   store's write lock (`basal_core::agent_move`).
//! - **Restore from an archive file:** the receiver's steps, with
//!   `sourceCutId` naming the cut the archive was sealed under. On the
//!   computer that wrote the archive, `activate` reopens the retained flows
//!   as they were; anywhere else the cut is written as on a move.
//!
//! Every state-changing op records its first reply in the store with the
//! step it reached, so a repeat of the same request gets the same reply and
//! a different one is `id_reused`. `prepare` is the one op whose work spans
//! a door call after its commit: a repeat finds the cut prepared without a
//! reply and resumes the upload.

use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use basal_core::agent_move::stream::{self, FORMAT_V1, FORMAT_V2};
use basal_core::agent_move::{
    self, ActivateRefusal, ArrivalKind, Cut, DecodeError, FORMAT, Local, STREAM_CAP, restored_use,
};
use basal_core::{CoreError, Runtime};
use basal_host::door::{CHUNK, Door};
use basal_host::transport::{Transport, WireError};
use basal_proto::util::hex;
use cortexkit_role_agent_data::{
    EmptyReply, Op,
    busy::{BusyEntry, BusyReply, BusyState},
    describe::{CARRIED_IMPORT, DescribeReply, Formats, Store, sync_class},
    diverged::{DivergedEntry, DivergedReply, DivergedState, REASON_MAX_BYTES},
    errors::{
        BusyDetail, BusyRef, Detail, DigestMismatchDetail, ErrorBody, IncompatibleVersionDetail,
        InvalidStateDetail, ParticipantFailedDetail, RefusalCode, UnknownRefDetail,
        allowed_refusals,
    },
    export::{ExportReply, ExportedItem},
    import::{ImportReply, ImportedItem},
    prepare::{PrepareReply, PreparedItem},
    refs::{Ref, Refs},
    release::{ReleaseReply, ReleaseTarget},
    request::{Carried, CarriedKind, CutRequest, Request},
    status::StatusReply,
    step::{self, Step, StepRefusal},
    waiting_for::{METHOD as WAITING_FOR, WaitingForReply, WaitingForRequest},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

mod carried;

/// The only ref kind basal holds: one ref per agent.
pub const REF_KIND: &str = "agent";
/// The store `describe` names.
pub const STORE: &str = "basal-flows";
/// Basal's principal, the stream every item names.
pub const STREAM: &str = "reserved:basal";

/// The `describe` reply: one ref kind, one store, archive releases
/// accepted, and the supported formats. `prepare` puts the advertised
/// write format, [`FORMAT`], on each new item.
pub fn describe() -> DescribeReply {
    DescribeReply::new(
        vec![REF_KIND.into()],
        vec![Store::new(STORE, sync_class::AGENT)],
        false,
    )
    .with_archive(true)
    .with_formats(Formats::new(
        [(REF_KIND.to_owned(), FORMAT.to_owned())].into(),
        vec![FORMAT_V1.to_owned(), FORMAT_V2.to_owned()],
    ))
    .with_features(vec![CARRIED_IMPORT.to_owned()])
    .expect("carried_import is a valid feature name")
}

type Refusal = ErrorBody;

struct Downloaded {
    bytes: Vec<u8>,
    end: u64,
    digest: String,
}

enum DoorReadFailure<'a> {
    Pending,
    MissingItem,
    Final(&'a str),
    Other,
}

fn door_read_failure(error: &WireError) -> DoorReadFailure<'_> {
    match error.refusal_code() {
        // The cut may still become readable: `cut_not_published` means the
        // door doesn't know it yet, and older doors answer `not_found`.
        // The move's driver bounds the retries. Before Engram's
        // engram-session-door-v1.2 it also covered a released or aborted cut,
        // which now answers `cut_takeover_closed`.
        Some("cut_import_pending" | "cut_not_published" | "not_found") => DoorReadFailure::Pending,
        Some("cut_item_missing") => DoorReadFailure::MissingItem,
        Some(
            code @ ("cut_takeover_closed"
            | "cut_digest_mismatch"
            | "cut_range_not_local"
            | "verify_failed"
            // Engram's writer-contract Stop codes: final, never retried.
            // `busy` and `lease_acquiring` stay out, so they keep mapping
            // to a retried refusal (`unavailable`, or `cut_not_ready` on
            // the receiver's first read).
            | "record_too_large"
            | "invalid_request"
            | "restore_recovery_pending"),
        ) => DoorReadFailure::Final(code),
        _ => DoorReadFailure::Other,
    }
}

fn read_cut_page(
    door: &dyn Door,
    cut_id: &str,
    session: &str,
    offset: u64,
    limit: u64,
) -> Result<Value, WireError> {
    door.call(
        "session.read",
        json!({"sessionRef": session, "stream": STREAM, "cutId": cut_id, "fromOffset": offset, "limit": limit}),
    )
}

fn refuse(code: RefusalCode, message: impl Into<String>) -> Refusal {
    ErrorBody::new(code, message)
}

fn typed(detail: Detail, message: impl Into<String>) -> Refusal {
    ErrorBody::with_typed_detail(detail, message)
}

fn unavailable(message: impl std::fmt::Display) -> Refusal {
    refuse(RefusalCode::Unavailable, message.to_string())
}

thread_local! {
    /// The door or store code behind the refusal the current op is building,
    /// kept beside it because the contract's `ErrorBody` has no place for it.
    /// `AgentData::handle` clears it before an op and takes it after, only
    /// to name it in the refusal's log line. Ops run on the caller's thread.
    static CAUSE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

fn note_cause(cause: impl Into<String>) {
    CAUSE.with(|c| *c.borrow_mut() = Some(cause.into()));
}

fn take_cause() -> Option<String> {
    CAUSE.with(|c| c.borrow_mut().take())
}

/// Notes a peer failure's code: the refusal code it answered with, or why
/// its outcome is unknown. Never its message, which is another module's text.
fn note_wire_cause(error: &WireError) {
    note_cause(wire_cause(error));
}

fn wire_cause(error: &WireError) -> &str {
    error.refusal_code().unwrap_or_else(|| {
        error
            .unknown_reason()
            .map_or("never_sent", |reason| reason.as_str())
    })
}

fn waiting_read_failed(agent: &str, cause: &str, message: &str) -> Refusal {
    // Keep the first failure visible without warning on every reconcile or
    // reminder retry for the same agent, even if the peer's refusal changes.
    static WARNED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
    let first = WARNED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(agent.to_owned());
    if first {
        tracing::warn!(target: "agent_move", agent, cause, "could not read waiting flow data status from Agents and Projects");
    }
    note_cause(cause);
    unavailable(message)
}

/// The kind of a store error, for the refusal's log line.
fn store_cause(error: &CoreError) -> &'static str {
    match error {
        CoreError::Store(_) => "store",
        CoreError::TerminalConstraint(_) => "terminal_constraint",
        CoreError::Cut => "store_cut",
        CoreError::RunRecordTooLarge { .. } => "run_record_too_large",
        CoreError::OwnerLost { .. } => "owner_lost",
        CoreError::NoSuchRun(_) => "no_such_run",
        CoreError::WrongState { .. } => "wrong_state",
        CoreError::Corrupt(_) => "corrupt",
        CoreError::Worker(_) => "worker",
        CoreError::Invalid(_) => "invalid",
        CoreError::Unavailable(_) => "unavailable",
        CoreError::SlotBusy { .. } => "slot_busy",
        CoreError::Timeout { .. } => "timeout",
        CoreError::AgentHeld(_) => "agent_held",
        CoreError::RestoreHomePending => "restore_pending",
    }
}

fn import_read_refusal(error: WireError) -> Refusal {
    note_wire_cause(&error);
    let message = format!("reading the cut: {error:?}");
    match door_read_failure(&error) {
        DoorReadFailure::Pending => refuse(RefusalCode::CutNotReady, message),
        DoorReadFailure::Final("verify_failed") => refuse(RefusalCode::DigestMismatch, message),
        DoorReadFailure::Final(code) => {
            ErrorBody::with_participant_failed_detail(ParticipantFailedDetail::new(code), message)
        }
        _ => unavailable(message),
    }
}

fn source_door_refusal(action: &str, error: WireError) -> Refusal {
    note_wire_cause(&error);
    let message = format!("{action}: {error:?}");
    // Prepare and export cannot refuse with cut_not_ready or digest_mismatch.
    match door_read_failure(&error) {
        DoorReadFailure::Final(code) => {
            ErrorBody::with_participant_failed_detail(ParticipantFailedDetail::new(code), message)
        }
        _ => unavailable(message),
    }
}

fn store_error(error: CoreError) -> Refusal {
    note_cause(store_cause(&error));
    unavailable(format!("basal's store: {error}"))
}

/// The `sessionRef` of an agent's stream for one cut: stable across a
/// retried `prepare`, distinct per agent and cut.
pub fn session_ref(agent: &str, cut_id: &str) -> String {
    hex(&Sha256::digest(
        format!("{STORE}:{agent}:{cut_id}").as_bytes(),
    ))[..32]
        .to_owned()
}

/// The participant's own state: the door it ships bytes through and where
/// it stages them. Its durable state is in the store.
pub struct AgentData {
    door: Mutex<Arc<dyn Door>>,
    transport: Arc<dyn Transport>,
    dir: PathBuf,
    catalog_filer: Option<std::sync::mpsc::SyncSender<()>>,
    /// State-changing ops run one at a time, so two repeats of one request
    /// can't both start its work.
    serial: Arc<Mutex<()>>,
    /// The refusals already logged at WARN, oldest first, so a step Entorhinal
    /// retries every few seconds warns once and repeats log at DEBUG.
    warned: Mutex<std::collections::VecDeque<RefusalKey>>,
}

/// What makes two refusals the same for the log: the op, the cut, the
/// refusal code and the door or store code behind it.
type RefusalKey = (&'static str, Option<String>, String, Option<String>);

/// How many distinct refusals [`AgentData`] remembers having warned about.
const WARNED_KEYS: usize = 64;

/// The member of a receiver cut's stored `dropped` that lists the flow ids of
/// the catalog copies its import reply counted as lost.
const REPORTED_COPIES: &str = "catalog_copy_flows";

pub(crate) fn wake_hold_ended(rt: &Runtime, filer: Option<&std::sync::mpsc::SyncSender<()>>) {
    rt.recheck_moved_flows_after(None, None);
    rt.agent_move_changed();
    if let Some(sender) = filer {
        let _ = sender.try_send(());
    }
}

impl AgentData {
    pub fn new(door: Arc<dyn Door>, transport: Arc<dyn Transport>, dir: PathBuf) -> Self {
        Self {
            door: Mutex::new(door),
            transport,
            dir,
            catalog_filer: None,
            serial: Arc::new(Mutex::new(())),
            warned: Mutex::new(std::collections::VecDeque::new()),
        }
    }

    pub(crate) fn with_catalog_filer(
        mut self,
        sender: Option<std::sync::mpsc::SyncSender<()>>,
    ) -> Self {
        self.catalog_filer = sender;
        self
    }

    /// Also wakes the worker that files Catalog cards. It leaves out the cards of
    /// a held agent, and once it has nothing else to send, no timer starts it.
    /// Moved flows that waited before the hold are looked at again, too.
    fn hold_ended(&self, rt: &Runtime) {
        wake_hold_ended(rt, self.catalog_filer.as_ref());
    }

    pub(crate) fn residence_serial(&self) -> Arc<Mutex<()>> {
        self.serial.clone()
    }

    pub(crate) fn residence_filer(&self) -> Option<std::sync::mpsc::SyncSender<()>> {
        self.catalog_filer.clone()
    }

    /// Replaces the door, for tests that stand one in.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_door(&self, door: Arc<dyn Door>) {
        *self.door.lock().unwrap_or_else(|p| p.into_inner()) = door;
    }

    fn door(&self) -> Arc<dyn Door> {
        self.door.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub(crate) fn waiting_for(&self, agent: &str) -> Result<WaitingForReply, Refusal> {
        let reply = self
            .transport
            .management(
                "entorhinal",
                WAITING_FOR,
                to_value(WaitingForRequest::new(agent)),
            )
            .map_err(|error| {
                waiting_read_failed(
                    agent,
                    wire_cause(&error),
                    "could not read waiting flow data status from Agents and Projects",
                )
            })?;
        let status: WaitingForReply = serde_json::from_value(reply).map_err(|_| {
            waiting_read_failed(
                agent,
                "invalid_waiting_status",
                "Agents and Projects returned an invalid waiting status",
            )
        })?;
        if status.agent_id != agent {
            return Err(waiting_read_failed(
                agent,
                "wrong_waiting_agent",
                "the waiting status names a different agent",
            ));
        }
        Ok(status)
    }

    /// With no answer, block export so it cannot replace the agent's
    /// waiting data with an empty copy.
    fn is_waiting(&self, agent: &str) -> bool {
        self.waiting_for(agent)
            .map_or(true, |status| status.waiting)
    }

    fn check_late(&self, carried: Option<&Carried>, cut_id: &str) -> Result<(), Refusal> {
        if let Some(carried) = carried.filter(|carried| carried.kind == CarriedKind::Late) {
            let status = self.waiting_for(&carried.agent_id)?;
            if !status.waiting || status.cut_id.as_ref().map(|cut| cut.as_str()) != Some(cut_id) {
                return Err(refuse(
                    RefusalCode::NotWaiting,
                    "this cut is no longer waiting for Basal",
                ));
            }
        }
        Ok(())
    }

    /// Removes staging left behind for cuts that no longer need it: one
    /// finished (`activated`, `aborted`, `released`) before its directory
    /// was deleted, or one with no checkpoint and no freeze (a prepare or
    /// import that never committed). A cut still in progress keeps its
    /// staging. Runs at startup, before any request; returns the cuts swept.
    pub fn sweep(&self, rt: &Runtime) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut swept = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if cortexkit_role_agent_data::refs::check_cut_id(&name).is_err() {
                continue;
            }
            let state = rt.store().read(|c| {
                let frozen: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM agent_move_holds WHERE kind='frozen' AND cut_id=?1)",
                    [&name],
                    |r| r.get(0),
                )?;
                Ok((agent_move::cut(c, &name)?, frozen))
            });
            let finished = match state {
                Ok((Some(cut), _)) => {
                    matches!(cut.step.as_str(), "activated" | "aborted" | "released")
                }
                Ok((None, frozen)) => !frozen,
                Err(error) => {
                    tracing::warn!(target: "agent_data", cut_id = %name, "can't read a staged cut's state: {error}");
                    false
                }
            };
            if finished {
                match std::fs::remove_dir_all(entry.path()) {
                    Ok(()) => swept.push(name),
                    Err(error) => {
                        tracing::warn!(target: "agent_data", cut_id = %name, "removing leftover staging: {error}")
                    }
                }
            }
        }
        if !swept.is_empty() {
            tracing::info!(target: "agent_data", cuts = ?swept, "removed leftover move staging");
        }
        swept
    }

    fn staging(&self, cut_id: &str) -> PathBuf {
        self.dir.join(cut_id)
    }

    pub(crate) fn guard_restore(rt: &Runtime, method: &str) -> Result<(), ErrorBody> {
        if Op::from_method(method).is_some()
            && !matches!(rt.store().restore_hold(), basal_core::RestoreHold::Absent)
        {
            return Err(unavailable("Basal is holding automations after a restore"));
        }
        Ok(())
    }

    /// Runs one op. A refusal outside the op's row of the contract's table
    /// would be a participant bug, so any such code goes out as
    /// `unavailable`.
    pub fn handle(&self, rt: &Runtime, method: &str, params: &Value) -> Result<Value, ErrorBody> {
        Self::guard_restore(rt, method)?;
        let Some(op) = Op::from_method(method) else {
            return Err(refuse(
                RefusalCode::InvalidRequest,
                format!("{method:?} is not an agent-data/v1 op"),
            ));
        };
        // Clear any cause an earlier op on this thread left behind, so the
        // log names only what this op's refusal came from.
        take_cause();
        let result = self.dispatch(rt, op, method, params).map_err(|mut error| {
            if !allowed_refusals(op).contains(&error.code) {
                tracing::warn!(target: "agent_data", method, code = error.code.as_str(), "refusal outside the op's contract row sent as unavailable");
                error = refuse(RefusalCode::Unavailable, error.message);
            }
            error
        });
        let cause = take_cause();
        if let Err(error) = &result {
            self.log_refusal(op, method, params, error, cause);
        }
        result
    }

    /// Logs a refused step with what it names and the code behind the
    /// refusal, never the refusal's message, paths or stream bytes. The
    /// first refusal of a kind warns; the same one again logs at DEBUG.
    fn log_refusal(
        &self,
        op: Op,
        method: &str,
        params: &Value,
        error: &ErrorBody,
        cause: Option<String>,
    ) {
        let request = Request::decode(method, params).ok();
        let cut_id = request
            .as_ref()
            .and_then(|r| r.cut_id())
            .map(|c| c.as_str().to_owned());
        let agent = request
            .as_ref()
            .and_then(|r| r.refs())
            .and_then(|refs| refs.iter().find(|r| r.ref_kind == REF_KIND))
            .map(|r| r.r#ref.clone());
        let name = op_name(op);
        let code = error.code.as_str();
        let first = {
            let mut warned = self.warned.lock().unwrap_or_else(|p| p.into_inner());
            let key = (name, cut_id.clone(), code.to_owned(), cause.clone());
            if warned.contains(&key) {
                false
            } else {
                if warned.len() == WARNED_KEYS {
                    warned.pop_front();
                }
                warned.push_back(key);
                true
            }
        };
        let (agent, cut_id, cause) = (agent.as_deref(), cut_id.as_deref(), cause.as_deref());
        if first {
            tracing::warn!(target: "agent_data", op = name, agent, cut_id, code, cause, "agent-data step refused");
        } else {
            tracing::debug!(target: "agent_data", op = name, agent, cut_id, code, cause, "agent-data step refused again");
        }
    }

    fn dispatch(
        &self,
        rt: &Runtime,
        op: Op,
        method: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request = Request::decode(method, params)?;
        match &request {
            Request::Describe(_) => Ok(to_value(describe())),
            Request::Busy(r) => self.busy(rt, &r.refs),
            Request::Status(r) => {
                let cut = rt
                    .store()
                    .read(|c| agent_move::cut(c, r.cut_id.as_str()))
                    .map_err(store_error)?;
                Ok(to_value(StatusReply::new(
                    cut.map_or(Step::None, |c| parse_step(&c.step)),
                )))
            }
            Request::Diverged(r) => self.diverged(rt, r),
            _ => {
                let _serial = self.serial.lock().unwrap_or_else(|p| p.into_inner());
                self.change(rt, op, &request)
            }
        }
    }

    fn busy(&self, rt: &Runtime, refs: &Refs) -> Result<Value, Refusal> {
        for r in refs.iter() {
            if r.ref_kind != REF_KIND {
                return Err(unknown_ref(r));
            }
        }
        let now = rt.config().clock.now_ms();
        let entries = rt
            .store()
            .read(|c| {
                refs.iter()
                    .map(|r| {
                        Ok(match agent_move::cut_busy(c, &r.r#ref, now)? {
                            None => BusyEntry::new(BusyState::Idle),
                            Some(busy) => BusyEntry::new(BusyState::Busy)
                                .with_reason_code(busy.code)
                                .with_reason(busy.reason),
                        })
                    })
                    .collect::<basal_core::Result<Vec<_>>>()
            })
            .map_err(store_error)?;
        Ok(to_value(BusyReply::new(entries)))
    }

    fn diverged(&self, rt: &Runtime, request: &CutRequest) -> Result<Value, Refusal> {
        let cut_id = request.cut_id.as_str();
        let refs = &request.refs;
        // Diverged doesn't know the source cut. A carried request still
        // rules out treating it as a direct move.
        let kind = if request.carried.is_some() {
            ArrivalKind::Ordinary
        } else {
            ArrivalKind::DirectMove
        };
        let has_carried_item = if let Some(carried) = &request.carried {
            let agent = receiver_agent(refs)?;
            carried::stream(carried, &agent)?
                .map(|stream| carried::read(self.door().as_ref(), stream, &agent))
                .transpose()?
                .is_some()
        } else {
            false
        };
        let locals = rt
            .store()
            .read(|c| {
                refs.iter()
                    .map(|r| {
                        if r.ref_kind != REF_KIND {
                            return Ok(None);
                        }
                        let local = agent_move::local_for_arrival(c, &r.r#ref, kind)?;
                        let why = if local == Local::Advanced {
                            Some(why_advanced(c, &r.r#ref)?)
                        } else {
                            None
                        };
                        Ok(Some((
                            local,
                            !agent_move::can_replace_restored(c, &r.r#ref, kind)?
                                && agent_move::has_live_flows(c, &r.r#ref)?,
                            retained_archive(c, &r.r#ref)?,
                            why,
                        )))
                    })
                    .collect::<basal_core::Result<Vec<_>>>()
            })
            .map_err(store_error)?;
        // Except for a replaceable restore, live flows that match the last
        // cut are at the cut only if the incoming cut carries a basal item
        // to replace them with. A cut without one (the source had nothing
        // for the agent) would leave them here beside the agent's copy
        // elsewhere. Probe for an item only when that would be a fork.
        //
        // A restore names no source cut here, so for an agent archived on
        // this computer the incoming cut is first read for the archived
        // stream: when it carries that stream at the end and digest kept
        // here, the retained flows are exactly what the restore brings.
        //
        // Live flows that were never used are left over from a move this
        // module took no part in. Whether or not the incoming cut carries a
        // basal item, it replaces the instances and copies among them and
        // leaves the agent's own flows that it doesn't carry.
        let mut entries = Vec::with_capacity(refs.len());
        for (r, local) in refs.iter().zip(locals) {
            let entry = match local {
                None => DivergedEntry::new(DivergedState::Unknown),
                Some((Local::Advanced, _, _, why)) => advanced_entry(why.as_deref()),
                Some((Local::Unused, _, _, _)) => DivergedEntry::new(DivergedState::AtCut),
                Some((Local::AtCut, false, _, _)) => DivergedEntry::new(DivergedState::AtCut),
                // A carried item takes the place of the sealed item probe.
                // Its exact bytes were verified above, even if no local copy exists.
                Some((Local::AtCut, true, _, _)) if request.carried.is_some() => {
                    if has_carried_item {
                        DivergedEntry::new(DivergedState::AtCut)
                    } else {
                        advanced_entry(Some(NO_ITEM_REASON))
                    }
                }
                Some((Local::AtCut, true, Some(retained), _)) => {
                    match self.probe_retained(cut_id, &retained)? {
                        Some(entry) => entry,
                        None => self.probe_cut_item(cut_id, &r.r#ref)?,
                    }
                }
                Some((Local::AtCut, true, None, _)) => self.probe_cut_item(cut_id, &r.r#ref)?,
            };
            entries.push(entry);
        }
        Ok(to_value(DivergedReply::new(entries)))
    }

    /// Reads the incoming cut for the stream an archive of this computer
    /// was sealed with. `None` when the cut doesn't carry that stream at the
    /// retained end and digest, which leaves the decision to the usual rule.
    fn probe_retained(
        &self,
        cut_id: &str,
        retained: &Cut,
    ) -> Result<Option<DivergedEntry>, Refusal> {
        let Some(session) = retained.session_ref.as_deref() else {
            return Ok(None);
        };
        match read_cut_page(self.door().as_ref(), cut_id, session, 0, 1) {
            Ok(reply) => Ok((reply["streamEnd"].as_u64() == retained.end_offset
                && reply["digest"].as_str() == retained.digest.as_deref())
            .then(|| DivergedEntry::new(DivergedState::AtCut))),
            Err(error) => match door_read_failure(&error) {
                DoorReadFailure::MissingItem => Ok(None),
                DoorReadFailure::Pending => {
                    note_wire_cause(&error);
                    Err(refuse(
                        RefusalCode::CutNotReady,
                        format!("reading the cut: {error:?}"),
                    ))
                }
                DoorReadFailure::Final(code) => Ok(Some(
                    DivergedEntry::with_reason(DivergedState::Unknown, code)
                        .expect("a known door code is a valid reason"),
                )),
                DoorReadFailure::Other => {
                    note_wire_cause(&error);
                    Err(unavailable(format!("reading the cut: {error:?}")))
                }
            },
        }
    }

    fn probe_cut_item(&self, cut_id: &str, agent: &str) -> Result<DivergedEntry, Refusal> {
        let session = session_ref(agent, cut_id);
        // One byte is enough to distinguish a listed item from a missing one.
        match read_cut_page(self.door().as_ref(), cut_id, &session, 0, 1) {
            Ok(_) => Ok(DivergedEntry::new(DivergedState::AtCut)),
            Err(error) => match door_read_failure(&error) {
                DoorReadFailure::MissingItem => Ok(advanced_entry(Some(NO_ITEM_REASON))),
                DoorReadFailure::Pending => {
                    note_wire_cause(&error);
                    Err(refuse(
                        RefusalCode::CutNotReady,
                        format!("reading the cut: {error:?}"),
                    ))
                }
                DoorReadFailure::Final(code) => {
                    Ok(DivergedEntry::with_reason(DivergedState::Unknown, code)
                        .expect("a known door code is a valid reason"))
                }
                DoorReadFailure::Other => {
                    note_wire_cause(&error);
                    Err(unavailable(format!("reading the cut: {error:?}")))
                }
            },
        }
    }

    /// A state-changing op: a repeat first, then the step machine and the
    /// ref set, then the op's own work.
    fn change(&self, rt: &Runtime, op: Op, request: &Request) -> Result<Value, Refusal> {
        let cut_id = request
            .cut_id()
            .expect("state-changing ops carry a cut")
            .as_str()
            .to_owned();
        let refs = request
            .refs()
            .expect("state-changing ops carry refs")
            .clone();
        let name = op_name(op);
        let (recorded, cut, imported) = rt
            .store()
            .read(|c| {
                Ok((
                    agent_move::recorded_reply(c, &cut_id, name)?,
                    agent_move::cut(c, &cut_id)?,
                    if op == Op::Activate {
                        agent_move::recorded_reply(c, &cut_id, op_name(Op::Import))?
                    } else {
                        None
                    },
                ))
            })
            .map_err(store_error)?;
        let params = request.params();
        if let Some((import_params, _)) = &imported
            && import_params.get("carried") != params.get("carried")
        {
            return Err(carried::changed());
        }
        if let Some((first, reply)) = recorded {
            let first = Request::decode(op.method(), &first)
                .map_err(|_| unavailable("a recorded request no longer decodes"))?;
            if first.with_sorted_refs() == request.with_sorted_refs() {
                return Ok(reply);
            }
            return Err(refuse(
                RefusalCode::IdReused,
                format!("cut {cut_id} already has another {name} request"),
            ));
        }
        // A driver may wrongly ask to export a waiting agent without first
        // preparing it. Name the reason even when there is no source cut.
        if matches!(op, Op::Prepare | Op::Export)
            && let Ok(agent) = receiver_agent(&refs)
            && self.is_waiting(&agent)
        {
            return Err(refuse(
                RefusalCode::AgentDataWaiting,
                format!("agent {agent}'s flows are not available here yet"),
            ));
        }
        let current = cut.as_ref().map_or(Step::None, |c| parse_step(&c.step));
        // A prepare whose commit landed but whose reply was lost resumes its
        // upload instead of meeting its own step.
        let resuming = op == Op::Prepare && current == Step::Prepared;
        if !resuming {
            step::advance(op, current).map_err(|refusal| match refusal {
                StepRefusal::CutUnknown => refuse(
                    RefusalCode::CutUnknown,
                    format!("no {name} can start: this computer has no state for cut {cut_id}"),
                ),
                StepRefusal::InvalidState { step } => typed(
                    Detail::InvalidState(InvalidStateDetail::new(step)),
                    format!("cut {cut_id} is {}", step.as_str()),
                ),
            })?;
        }
        let started = cut
            .as_ref()
            .and_then(|c| serde_json::from_value::<Refs>(c.refs.clone()).ok());
        if resuming {
            if started.as_ref().is_some_and(|s| !s.same_set(&refs)) {
                return Err(refuse(
                    RefusalCode::IdReused,
                    format!("cut {cut_id} was prepared for other refs"),
                ));
            }
        } else {
            step::check_ref_set(op, current, started.as_ref(), &refs).map_err(|detail| {
                typed(
                    Detail::InvalidState(detail),
                    format!("cut {cut_id} started with another ref set"),
                )
            })?;
        }
        match request {
            Request::Prepare(_) => self.prepare(rt, &cut_id, &refs, cut, &params),
            Request::Export(_) => self.export(
                rt,
                &cut_id,
                cut.expect("the step machine required a cut"),
                &params,
            ),
            Request::Import(r) => self.import(rt, r, arrival_kind(r), &params),
            Request::Activate(r) => {
                if r.carried.is_some() && imported.is_none() {
                    return Err(unavailable("the imported cut has no saved import request"));
                }
                self.check_late(r.carried.as_ref(), &cut_id)?;
                let kind = if arrival_kind(r) == ArrivalKind::DirectMove
                    && imported.as_ref().is_some_and(|(saved, _)| {
                        matches!(Request::decode(Op::Import.method(), saved),
                            Ok(Request::Import(first)) if arrival_kind(&first) == ArrivalKind::DirectMove)
                    })
                {
                    ArrivalKind::DirectMove
                } else {
                    ArrivalKind::Ordinary
                };
                self.activate(
                    rt,
                    &cut_id,
                    cut.expect("the step machine required a cut"),
                    r.source_cut_id.as_ref().map(|c| c.as_str()),
                    kind,
                    &params,
                )
            }
            Request::Abort(_) => self.abort(rt, &cut_id, &refs, cut, &params),
            Request::Release(r) => {
                let cut = cut.expect("the step machine required a cut");
                match &r.target {
                    ReleaseTarget::Holder { holder, .. } => {
                        self.release(rt, &cut_id, cut, holder, &params)
                    }
                    ReleaseTarget::Archive { archive } => {
                        self.archive(rt, &cut_id, cut, archive.as_str(), &params)
                    }
                    _ => Err(refuse(
                        RefusalCode::InvalidRequest,
                        "this basal knows releases to another computer or an archive only",
                    )),
                }
            }
            _ => unreachable!("reads are answered before"),
        }
    }

    fn prepare(
        &self,
        rt: &Runtime,
        cut_id: &str,
        refs: &Refs,
        cut: Option<Cut>,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let agent = source_agent(refs)?;
        let session = session_ref(&agent, cut_id);
        let dir = self.staging(cut_id);
        let cut = match cut {
            Some(cut) => cut,
            None => self.cut_source(rt, cut_id, refs, &agent, &session)?,
        };
        if cut.session_ref.is_none() {
            // Nothing to carry: the cut gets no item from basal, so a
            // receiver without basal can still take the agent. The freeze
            // stands all the same, and `release` still leaves a tombstone.
            let reply = to_value(PrepareReply::new(vec![], vec![]));
            self.record(rt, cut_id, Op::Prepare, params, &reply, None)?;
            return Ok(reply);
        }
        let end = cut.end_offset.unwrap_or(0);
        let digest = cut.digest.clone().unwrap_or_default();
        let bytes = std::fs::read(dir.join("payload")).map_err(|e| {
            refuse(
                RefusalCode::ParticipantFailed,
                format!("the staged cut is unreadable: {e}"),
            )
        })?;
        // A prepare resumed after an upgrade may have staged bytes in the old
        // format. Only an abort may clear that cut; don't upload it as new.
        let staged_format = match stream::header(&bytes) {
            Ok(header) => header["format"]
                .as_str()
                .expect("header checked")
                .to_owned(),
            Err(DecodeError::Incompatible { found }) => found,
            Err(DecodeError::Damaged(message)) => {
                return Err(ErrorBody::with_participant_failed_detail(
                    ParticipantFailedDetail::new("staging_digest_mismatch"),
                    message,
                ));
            }
        };
        if staged_format != FORMAT {
            return Err(ErrorBody::with_participant_failed_detail(
                ParticipantFailedDetail::new(&staged_format),
                format!(
                    "the staged cut uses {staged_format}, not {FORMAT}; abort it before preparing a new cut"
                ),
            ));
        }
        if bytes.len() as u64 != end || hex(&Sha256::digest(&bytes)) != digest {
            return Err(ErrorBody::with_participant_failed_detail(
                ParticipantFailedDetail::new("staging_digest_mismatch"),
                "the staged cut no longer matches its recorded digest",
            ));
        }
        self.upload(&session, &bytes)?;
        let reply = to_value(PrepareReply::new(
            vec![PreparedItem::new(
                REF_KIND, agent, session, STREAM, end, digest, FORMAT, true,
            )],
            vec![],
        ));
        self.record(rt, cut_id, Op::Prepare, params, &reply, None)?;
        Ok(reply)
    }

    /// Takes a new cut of the agent's flows in three steps, each safe to
    /// repeat after a crash:
    ///
    /// 1. Commit the freeze, rechecking in the same transaction that nothing
    ///    is busy. From then on the flows admit nothing and changes to them
    ///    are refused, so their rows stay as they are.
    /// 2. Encode the frozen rows from a read, with no write lock held, and
    ///    write and sync the staging file.
    /// 3. Commit the `prepared` checkpoint naming those bytes.
    ///
    /// A repeat after step 1 or 2 finds the freeze its own and encodes the
    /// same rows again.
    fn cut_source(
        &self,
        rt: &Runtime,
        cut_id: &str,
        refs: &Refs,
        agent: &str,
        session: &str,
    ) -> Result<Cut, Refusal> {
        let now = rt.config().clock.now_ms();
        rt.store()
            .write(|tx| agent_move::freeze(tx, agent, cut_id, now))
            .map_err(store_error)?
            .map_err(|busy| busy_refusal(agent, busy))?;
        let (encoded, fingerprint, queued) = rt
            .store()
            .read(|c| {
                Ok((
                    agent_move::encode(c, agent, cut_id)?,
                    agent_move::fingerprint(c, agent)?,
                    agent_move::queued_events(c, agent)?,
                ))
            })
            .map_err(store_error)?;
        // Read the stream back before anything seals it: an archive that no
        // computer can read is worth nothing, and nobody would notice until the
        // agent is needed again.
        let encoded = encoded.and_then(|bytes| {
            let staged = read_back(&bytes)?;
            Ok((bytes, staged.records.is_empty()))
        });
        let bytes = match encoded {
            // No flow, instance, `kv` entry, run history or instance
            // generation: such a cut ships no item.
            Ok((_, true)) => {
                let cut = Cut {
                    cut_id: cut_id.into(),
                    agent: Some(agent.to_owned()),
                    side: "source".into(),
                    step: "prepared".into(),
                    refs: to_value(refs),
                    session_ref: None,
                    end_offset: None,
                    digest: None,
                    fingerprint: Some(fingerprint),
                    dropped: Some(json!({"queued_event": queued})),
                };
                self.save_source_cut(rt, agent, &cut, now)?;
                return Ok(cut);
            }
            Ok((bytes, false)) => bytes,
            Err(message) => {
                // The agent can't move: give its flows back before refusing.
                rt.store()
                    .write(|tx| {
                        agent_move::lift_with_schedule(
                            tx,
                            agent,
                            cut_id,
                            now,
                            &rt.config().schedule,
                        )
                    })
                    .map_err(store_error)?;
                self.hold_ended(rt);
                return Err(refuse(
                    RefusalCode::NotExportable,
                    format!("agent {agent}: {message}"),
                ));
            }
        };
        write_private(&self.staging(cut_id).join("payload"), &bytes)
            .map_err(|e| unavailable(format!("staging the cut: {e}")))?;
        let cut = Cut {
            cut_id: cut_id.into(),
            agent: Some(agent.to_owned()),
            side: "source".into(),
            step: "prepared".into(),
            refs: to_value(refs),
            session_ref: Some(session.to_owned()),
            end_offset: Some(bytes.len() as u64),
            digest: Some(hex(&Sha256::digest(&bytes))),
            fingerprint: Some(fingerprint),
            // The backlogged events the cut leaves behind; `release` adds
            // how many it discarded in the end.
            dropped: Some(json!({"queued_event": queued})),
        };
        self.save_source_cut(rt, agent, &cut, now)?;
        Ok(cut)
    }

    /// Commits a source cut's `prepared` checkpoint, under its own freeze.
    fn save_source_cut(
        &self,
        rt: &Runtime,
        agent: &str,
        cut: &Cut,
        now: i64,
    ) -> Result<(), Refusal> {
        rt.store()
            .write(|tx| {
                // Only this cut's own freeze may carry the checkpoint; ops are
                // serialized, so anything else means the store changed under it.
                match agent_move::hold(tx, agent)? {
                    Some(agent_move::Hold::Frozen { cut_id: held }) if held == cut.cut_id => {}
                    Some(agent_move::Hold::Moved { .. } | agent_move::Hold::Archived { .. }) => {}
                    _ => return Err(CoreError::Unavailable("the cut's freeze is gone".into())),
                }
                agent_move::save_cut(tx, cut, now)
            })
            .map_err(store_error)
    }

    /// Admits `bytes` as the stream `session` through the door, resuming
    /// after whatever an earlier attempt already admitted. Every accepted
    /// chunk is durable on this computer, and sealing the cut checks the
    /// whole stream again.
    fn upload(&self, session: &str, bytes: &[u8]) -> Result<(), Refusal> {
        let door = self.door();
        let mut offset = 0usize;
        while offset < bytes.len() {
            let chunk = &bytes[offset..(offset + CHUNK).min(bytes.len())];
            let next = offset + chunk.len();
            match door.call(
                "session.admit",
                json!({"sessionRef": session, "fromOffset": offset, "bytes": hex(chunk)}),
            ) {
                Ok(reply) if reply["durableOffset"].as_u64() == Some(next as u64) => {}
                Err(WireError::RefusedDetails { code, detail, .. })
                    if code == "offset_mismatch"
                        && detail["expectedOffset"]
                            .as_u64()
                            .is_some_and(|at| at >= next as u64 && at <= bytes.len() as u64) =>
                {
                    // An earlier attempt admitted this chunk: check the door
                    // holds the same bytes before going on.
                    let read = door
                        .call(
                            "session.read",
                            json!({"sessionRef": session, "fromOffset": offset, "limit": chunk.len()}),
                        )
                        .map_err(|e| source_door_refusal("reading back an admitted chunk", e))?;
                    if read["bytes"].as_str() != Some(hex(chunk).as_str()) {
                        return Err(refuse(
                            RefusalCode::ParticipantFailed,
                            "the door holds other bytes for this cut's stream",
                        ));
                    }
                }
                Err(error) => return Err(source_door_refusal("admitting the cut", error)),
                Ok(reply) => {
                    return Err(unavailable(format!(
                        "admitting the cut through the door: unexpected reply {reply:?}"
                    )));
                }
            }
            offset = next;
        }
        Ok(())
    }

    fn export(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: Cut,
        params: &Value,
    ) -> Result<Value, Refusal> {
        // A cut with nothing to carry admitted no stream.
        let items = match cut.session_ref.clone() {
            None => vec![],
            Some(session) => vec![ExportedItem::new(session, cut.end_offset.unwrap_or(0))],
        };
        let reply = to_value(ExportReply::new(items));
        self.record(
            rt,
            cut_id,
            Op::Export,
            params,
            &reply,
            Some(Cut {
                step: "exported".into(),
                ..cut
            }),
        )?;
        Ok(reply)
    }

    /// Stages the cut's basal stream. On a restore from an archive file the
    /// stream is the one the archive was sealed with: `source_cut_id` names
    /// that cut, which keys its `sessionRef` and is the cut the stream
    /// itself names. The step is still recorded under the restore's `cut_id`.
    fn import(
        &self,
        rt: &Runtime,
        request: &CutRequest,
        kind: ArrivalKind,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let cut_id = request.cut_id.as_str();
        let refs = &request.refs;
        let agent = receiver_agent(refs)?;
        let dir = self.staging(cut_id);
        let (session, download, staged) = if let Some(carried) = &request.carried {
            let stream = carried::stream(carried, &agent)?;
            self.check_late(Some(carried), cut_id)?;
            let Some(stream) = stream else {
                return self.import_nothing(rt, cut_id, refs, &agent, kind, params);
            };
            let (download, staged) = carried::read(self.door().as_ref(), stream, &agent)?;
            (stream.session_ref.clone(), download, staged)
        } else {
            let sealed_under = request
                .source_cut_id
                .as_ref()
                .map_or(cut_id, |c| c.as_str());
            let session = session_ref(&agent, sealed_under);
            let Some(download) = self.download(cut_id, &session)? else {
                return self.import_nothing(rt, cut_id, refs, &agent, kind, params);
            };
            let staged = decode_stream(&download.bytes).inspect_err(|error| {
                if error.code == RefusalCode::IncompatibleVersion {
                    let _ = std::fs::remove_dir_all(&dir);
                }
            })?;
            if staged.agent != agent || staged.cut_id != sealed_under {
                return Err(refuse(
                    RefusalCode::DigestMismatch,
                    "the cut's stream names another agent or cut",
                ));
            }
            (session, download, staged)
        };
        let Downloaded { bytes, end, digest } = download;
        let source = request.source_cut_id.as_ref().map(|c| c.as_str());
        let incoming = (Some(session.as_str()), Some(end), Some(digest.as_str()));
        let lost_copies = rt
            .store()
            .read(|c| {
                if let Err(refusal) = check_import(c, &agent, kind, true)? {
                    return Ok(Err(refusal));
                }
                if let Some(collision) = agent_move::collision(c, &agent, &staged)? {
                    return Ok(Err(collided(&collision)));
                }
                Ok(Ok(if reopens(c, &agent, source, incoming)? {
                    agent_move::copies_to_detach(c, &agent)?
                } else {
                    agent_move::copies_without_package(c, &staged)?
                }))
            })
            .map_err(store_error)??;
        // Even a paused copy can appear in the live list. One null end makes
        // the whole list unreadable to older versions of Agent Coordination.
        // Import is the last step where the source can still keep the Fonso.
        let needs_reader = staged.of_kind("instance").any(|row| {
            row["expires_at"]
                .as_i64()
                .is_some_and(|end| basal_core::templates::instance_deadline(end).is_none())
        });
        let capability = basal_host::core_host::FLOW_INSTANCES_WITHOUT_END_V1;
        if needs_reader
            && !matches!(
                basal_host::core_host::core_provides(self.transport.as_ref(), capability),
                Ok(true)
            )
        {
            return Err(typed(
                Detail::IncompatibleVersion(IncompatibleVersionDetail::new(FORMAT_V2, capability)),
                "This Fonso has an automation without an end date. Update Agent Coordination on this computer and try again.",
            ));
        }
        write_private(&dir.join("incoming"), &bytes)
            .map_err(|e| unavailable(format!("staging the cut: {e}")))?;
        let dropped = staged.dropped(lost_copies.len());
        let mut item = ImportedItem::new(session.clone(), end, digest.clone());
        if let Some(dropped) = &dropped {
            item = item
                .with_dropped(dropped.clone())
                .map_err(|e| refuse(RefusalCode::ParticipantFailed, e))?;
        }
        let reply = to_value(ImportReply::new(vec![item]));
        let cut = Cut {
            cut_id: cut_id.into(),
            agent: Some(agent),
            side: "receiver".into(),
            step: "imported".into(),
            refs: to_value(refs),
            session_ref: Some(session),
            end_offset: Some(end),
            digest: Some(digest),
            fingerprint: None,
            // The ids let `activate` tell which losses were already reported.
            dropped: dropped.map(|d| {
                let mut dropped = json!(d);
                if !lost_copies.is_empty() {
                    dropped[REPORTED_COPIES] = json!(lost_copies);
                }
                dropped
            }),
        };
        self.record_import(rt, &cut, kind, params, &reply)?;
        Ok(reply)
    }

    /// Imports a cut that carries no basal item: the source had nothing for
    /// the agent. Nothing is staged. Live flows are refused as a fork unless
    /// the empty cut can safely replace them or they have never been used.
    fn import_nothing(
        &self,
        rt: &Runtime,
        cut_id: &str,
        refs: &Refs,
        agent: &str,
        kind: ArrivalKind,
        params: &Value,
    ) -> Result<Value, Refusal> {
        rt.store()
            .read(|c| check_import(c, agent, kind, false))
            .map_err(store_error)??;
        let reply = to_value(ImportReply::new(vec![]));
        let cut = Cut {
            cut_id: cut_id.into(),
            agent: Some(agent.to_owned()),
            side: "receiver".into(),
            step: "imported".into(),
            refs: to_value(refs),
            session_ref: None,
            end_offset: None,
            digest: None,
            fingerprint: None,
            dropped: None,
        };
        self.record_import(rt, &cut, kind, params, &reply)?;
        Ok(reply)
    }

    fn record_import(
        &self,
        rt: &Runtime,
        cut: &Cut,
        kind: ArrivalKind,
        params: &Value,
        reply: &Value,
    ) -> Result<(), Refusal> {
        let agent = cut.agent.as_deref().expect("an import names its agent");
        let now = rt.config().clock.now_ms();
        rt.store()
            .write(|tx| {
                // Local work can commit while the cut is being staged.
                if let Err(refusal) = check_import(tx, agent, kind, cut.session_ref.is_some())? {
                    return Ok(Err(refusal));
                }
                agent_move::save_cut(tx, cut, now)?;
                agent_move::record_reply(tx, &cut.cut_id, op_name(Op::Import), params, reply)?;
                Ok(Ok(()))
            })
            .map_err(store_error)?
    }

    /// Reads the known stream and checks it against the sealed length and
    /// digest from its first page. Only an absent item has no download.
    fn download(&self, cut_id: &str, session: &str) -> Result<Option<Downloaded>, Refusal> {
        let door = self.door();
        let mut reply = match read_cut_page(door.as_ref(), cut_id, session, 0, CHUNK as u64) {
            Ok(reply) => reply,
            Err(error) if matches!(door_read_failure(&error), DoorReadFailure::MissingItem) => {
                return Ok(None);
            }
            Err(error) => return Err(import_read_refusal(error)),
        };
        let damaged = |message: &str| refuse(RefusalCode::DigestMismatch, message.to_owned());
        let end = reply["streamEnd"]
            .as_u64()
            .ok_or_else(|| damaged("the cut's item has no length"))?;
        if end > STREAM_CAP {
            return Err(damaged("the cut's stream is larger than a move carries"));
        }
        let digest = reply["digest"]
            .as_str()
            .ok_or_else(|| damaged("the cut's item has no digest"))?
            .to_owned();
        let mut bytes = Vec::with_capacity(usize::try_from(end).unwrap_or(0));
        loop {
            let offset = bytes.len() as u64;
            let limit = (end - offset).min(CHUNK as u64);
            if reply["fromOffset"].as_u64() != Some(offset)
                || reply["endOffset"].as_u64() != Some(offset + limit)
                || reply["streamEnd"].as_u64() != Some(end)
                || reply["digest"].as_str() != Some(digest.as_str())
            {
                return Err(damaged(
                    "the door's read of the cut doesn't match the sealed item",
                ));
            }
            let chunk = reply["bytes"]
                .as_str()
                .and_then(agent_move::stream::unhex)
                .ok_or_else(|| damaged("the door's read carries no readable bytes"))?;
            if chunk.len() as u64 != limit {
                return Err(damaged("a short read of the cut"));
            }
            bytes.extend(chunk);
            let offset = bytes.len() as u64;
            if offset == end {
                break;
            }
            reply = read_cut_page(
                door.as_ref(),
                cut_id,
                session,
                offset,
                (end - offset).min(CHUNK as u64),
            )
            .map_err(import_read_refusal)?;
        }
        if hex(&Sha256::digest(&bytes)) != digest {
            return Err(ErrorBody::with_digest_mismatch_detail(
                DigestMismatchDetail::new("staging_digest_mismatch"),
                "the cut's bytes don't hash to its sealed digest",
            ));
        }
        Ok(Some(Downloaded { bytes, end, digest }))
    }

    fn activate(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: Cut,
        source_cut_id: Option<&str>,
        kind: ArrivalKind,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let agent = cut.agent.clone().unwrap_or_default();
        let dir = self.staging(cut_id);
        if let Some(source) = source_cut_id
            && let Some((reply, lost)) = self.reopen(rt, cut_id, &cut, source, params)?
        {
            warn_unreported(&cut, &lost);
            let _ = std::fs::remove_dir_all(&dir);
            self.hold_ended(rt);
            return Ok(reply);
        }
        if cut.session_ref.is_none() {
            return self.activate_nothing(rt, cut_id, cut, kind, params);
        }
        let bytes = std::fs::read(dir.join("incoming")).map_err(|e| {
            ErrorBody::with_digest_mismatch_detail(
                DigestMismatchDetail::new("staging_digest_mismatch"),
                format!("the staged cut is unreadable: {e}"),
            )
        })?;
        if cut.digest.as_deref() != Some(hex(&Sha256::digest(&bytes)).as_str()) {
            return Err(ErrorBody::with_digest_mismatch_detail(
                DigestMismatchDetail::new("staging_digest_mismatch"),
                "the staged cut no longer matches its recorded digest",
            ));
        }
        let staged = agent_move::stream::decode(&bytes).map_err(|e| {
            ErrorBody::with_digest_mismatch_detail(
                DigestMismatchDetail::new("staging_digest_mismatch"),
                format!("{e:?}"),
            )
        })?;
        let reply = to_value(EmptyReply::new());
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Activate);
        let outcome = rt
            .store()
            .write(|tx| {
                let fingerprint =
                    match agent_move::activate_for_arrival(tx, &agent, cut_id, &staged, now, kind)?
                    {
                        Ok(fingerprint) => fingerprint,
                        Err(ActivateRefusal::Busy(busy)) => {
                            return Ok(Err(busy_refusal(&agent, busy)));
                        }
                        Err(ActivateRefusal::Advanced) => {
                            return Ok(Err(advanced(&agent, &why_advanced(tx, &agent)?)));
                        }
                        Err(ActivateRefusal::Collision(collision)) => {
                            return Ok(Err(collided(&collision)));
                        }
                        Err(ActivateRefusal::Rejected(message)) => {
                            return Ok(Err(ErrorBody::with_participant_failed_detail(
                                ParticipantFailedDetail::new("moved_rows_rejected"),
                                format!("this store refused the moved flows: {message}"),
                            )));
                        }
                    };
                let cut = Cut {
                    step: "activated".into(),
                    fingerprint: Some(fingerprint),
                    ..cut.clone()
                };
                agent_move::save_cut(tx, &cut, now)?;
                agent_move::record_reply(tx, cut_id, name, params, &reply)?;
                Ok(Ok(agent_move::copies_without_package(tx, &staged)?))
            })
            .map_err(store_error)?;
        warn_unreported(&cut, &outcome?);
        let _ = std::fs::remove_dir_all(&dir);
        // Moved flows are due for an approval check now; the engine runs it
        // without the store's write lock.
        rt.agent_move_changed();
        Ok(reply)
    }

    /// Activates a cut that carried no basal item. No flow arrives; a
    /// tombstone, an unused restored set on a direct move, or other instances
    /// and copies that were never used can be replaced. Scripts that only
    /// ever lived here stay unless the incoming cut replaces the whole set.
    fn activate_nothing(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: Cut,
        kind: ArrivalKind,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let agent = cut.agent.clone().unwrap_or_default();
        let empty = agent_move::stream::Staged {
            agent: agent.clone(),
            cut_id: cut_id.into(),
            counts: Default::default(),
            records: vec![],
        };
        let reply = to_value(EmptyReply::new());
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Activate);
        rt.store()
            .write(|tx| {
                // A live flow used since `import` would be lost beside the
                // agent's copy elsewhere.
                if let Some(why) = fork_without_item(tx, &agent, kind)? {
                    return Ok(Err(advanced(&agent, &why)));
                }
                let fingerprint = match agent_move::activate_for_arrival(
                    tx, &agent, cut_id, &empty, now, kind,
                )? {
                    Ok(fingerprint) => fingerprint,
                    Err(ActivateRefusal::Busy(busy)) => return Ok(Err(busy_refusal(&agent, busy))),
                    Err(ActivateRefusal::Advanced) => {
                        return Ok(Err(advanced(&agent, &why_advanced(tx, &agent)?)));
                    }
                    Err(ActivateRefusal::Collision(collision)) => {
                        return Ok(Err(collided(&collision)));
                    }
                    Err(ActivateRefusal::Rejected(message)) => {
                        return Ok(Err(ErrorBody::with_participant_failed_detail(
                            ParticipantFailedDetail::new("moved_rows_rejected"),
                            format!("this store refused the move: {message}"),
                        )));
                    }
                };
                let cut = Cut {
                    step: "activated".into(),
                    fingerprint: Some(fingerprint),
                    ..cut.clone()
                };
                agent_move::save_cut(tx, &cut, now)?;
                agent_move::record_reply(tx, cut_id, name, params, &reply)?;
                Ok(Ok(()))
            })
            .map_err(store_error)??;
        rt.agent_move_changed();
        Ok(reply)
    }

    /// A restore on the computer that wrote the archive. When this computer
    /// still holds the agent archived under `source` and the restore staged
    /// that same stream (same `sessionRef`, end and digest), the retained
    /// flows reopen with their local approvals and data; catalog changes
    /// deferred during the hold are applied. Writing the incoming copy
    /// instead would send approved flows back through approval. `None`
    /// means there is no retained copy, so the caller activates the staged
    /// copy as on a move. Otherwise the reply and the flow ids of the catalog
    /// copies that ended with their data.
    fn reopen(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: &Cut,
        source: &str,
        params: &Value,
    ) -> Result<Option<(Value, Vec<String>)>, Refusal> {
        let agent = cut.agent.clone().unwrap_or_default();
        let reply = to_value(EmptyReply::new());
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Activate);
        rt.store()
            .write(|tx| {
                if !reopens(tx, &agent, Some(source), stream_of(cut))? {
                    return Ok(Ok(None));
                }
                // The hold refuses every change to the archived flows, so
                // they should still match the archive's cut; if anything
                // changed them, reopening would lose that data silently.
                if agent_move::local(tx, &agent)? == Local::Advanced {
                    return Ok(Err(advanced(&agent, &why_advanced(tx, &agent)?)));
                }
                let lost = agent_move::copies_to_detach(tx, &agent)?;
                agent_move::reopen_with_schedule(tx, &agent, source, now, &rt.config().schedule)?;
                let cut = Cut {
                    step: "activated".into(),
                    fingerprint: Some(agent_move::fingerprint(tx, &agent)?),
                    ..cut.clone()
                };
                agent_move::save_cut(tx, &cut, now)?;
                agent_move::record_reply(tx, cut_id, name, params, &reply)?;
                Ok(Ok(Some((reply.clone(), lost))))
            })
            .map_err(store_error)?
    }

    fn abort(
        &self,
        rt: &Runtime,
        cut_id: &str,
        refs: &Refs,
        cut: Option<Cut>,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let reply = to_value(EmptyReply::new());
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Abort);
        let cut = cut.unwrap_or_else(|| Cut {
            cut_id: cut_id.into(),
            agent: refs
                .iter()
                .find(|r| r.ref_kind == REF_KIND)
                .map(|r| r.r#ref.clone()),
            side: "unknown".into(),
            step: "aborted".into(),
            refs: to_value(refs),
            session_ref: None,
            end_offset: None,
            digest: None,
            fingerprint: None,
            dropped: None,
        });
        rt.store()
            .write(|tx| {
                // A prepare whose freeze committed before its checkpoint left
                // no source row, so lift whatever freeze this cut holds; `lift`
                // touches only a freeze taken under this cut's id.
                if cut.side != "receiver"
                    && let Some(agent) = &cut.agent
                {
                    agent_move::abort_freeze(tx, agent, cut_id, now, &rt.config().schedule)?;
                }
                agent_move::save_cut(
                    tx,
                    &Cut {
                        step: "aborted".into(),
                        ..cut.clone()
                    },
                    now,
                )?;
                agent_move::record_reply(tx, cut_id, name, params, &reply)
            })
            .map_err(store_error)?;
        let _ = std::fs::remove_dir_all(self.staging(cut_id));
        self.hold_ended(rt);
        Ok(reply)
    }

    fn release(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: Cut,
        holder: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let agent = cut.agent.clone().unwrap_or_default();
        let reply = to_value(ReleaseReply::new(true));
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Release);
        rt.release_agent(&agent, cut_id, holder, |tx, released| {
            // Events queued during the freeze reached no cut, so the
            // receiver's `dropped` count can't include them: the source's
            // checkpoint records how many it discarded in the end.
            let mut dropped = cut.dropped.clone().unwrap_or_else(|| json!({}));
            dropped["discarded_at_release"] = json!(released.queued_events);
            agent_move::save_cut(
                tx,
                &Cut {
                    step: "released".into(),
                    dropped: Some(dropped),
                    ..cut.clone()
                },
                now,
            )?;
            agent_move::record_reply(tx, cut_id, name, params, &reply)
        })
        .map_err(store_error)?;
        let _ = std::fs::remove_dir_all(self.staging(cut_id));
        Ok(reply)
    }

    /// The archive form of `release`: the agent was saved to the archive
    /// file `archive` and no computer runs it. Its flows stay here exactly as
    /// they are, held, so changes to them are refused `agent_archived` and a
    /// restore on this computer can reopen them ([`Self::reopen`]). The
    /// cut's checkpoint keeps the stream's `sessionRef`, end and digest that
    /// a restore is compared with.
    fn archive(
        &self,
        rt: &Runtime,
        cut_id: &str,
        cut: Cut,
        archive: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let agent = cut.agent.clone().unwrap_or_default();
        let reply = to_value(ReleaseReply::new(true));
        let now = rt.config().clock.now_ms();
        let name = op_name(Op::Release);
        rt.archive_agent(&agent, cut_id, archive, |tx, archived| {
            // As on a move: events queued during the freeze reached no cut,
            // so the checkpoint records how many were discarded in the end.
            let mut dropped = cut.dropped.clone().unwrap_or_else(|| json!({}));
            dropped["discarded_at_release"] = json!(archived.queued_events);
            agent_move::save_cut(
                tx,
                &Cut {
                    step: "released".into(),
                    dropped: Some(dropped),
                    ..cut.clone()
                },
                now,
            )?;
            agent_move::record_reply(tx, cut_id, name, params, &reply)
        })
        .map_err(store_error)?;
        let _ = std::fs::remove_dir_all(self.staging(cut_id));
        Ok(reply)
    }

    /// Records `op`'s reply, with the cut's new checkpoint when it has one,
    /// in one transaction.
    fn record(
        &self,
        rt: &Runtime,
        cut_id: &str,
        op: Op,
        params: &Value,
        reply: &Value,
        cut: Option<Cut>,
    ) -> Result<(), Refusal> {
        let now = rt.config().clock.now_ms();
        rt.store()
            .write(|tx| {
                if let Some(cut) = &cut {
                    agent_move::save_cut(tx, cut, now)?;
                }
                agent_move::record_reply(tx, cut_id, op_name(op), params, reply)
            })
            .map_err(store_error)
    }
}

/// Decodes a stream this computer has just encoded, as a receiver will.
fn read_back(bytes: &[u8]) -> Result<agent_move::stream::Staged, String> {
    agent_move::stream::decode(bytes).map_err(|error| {
        note_cause("unreadable_cut");
        let why = match error {
            DecodeError::Incompatible { found } => format!("its format is {found:?}"),
            DecodeError::Damaged(message) => message,
        };
        format!("basal can't read back the copy it made of the flows: {why}")
    })
}

fn op_name(op: Op) -> &'static str {
    op.method().trim_start_matches("agent_data.")
}

fn arrival_kind(request: &CutRequest) -> ArrivalKind {
    if request.source_cut_id.is_none() && request.carried.is_none() {
        ArrivalKind::DirectMove
    } else {
        ArrivalKind::Ordinary
    }
}

/// A release records its request in the same transaction that blocks local
/// writes, so the destination box id does not need separate storage.
pub(crate) fn released_holder_box(
    conn: &rusqlite::Connection,
    cut_id: &str,
) -> basal_core::Result<Option<String>> {
    Ok(
        agent_move::recorded_reply(conn, cut_id, op_name(Op::Release))?
            .and_then(|(request, _)| request["holderBox"].as_str().map(str::to_owned)),
    )
}

/// The checkpoint of the cut an agent was archived under, when this
/// computer still holds the agent archived: its flows are the archive's own
/// rows, and the checkpoint names the stream's `sessionRef`, end and digest.
fn retained_archive(conn: &rusqlite::Connection, agent: &str) -> basal_core::Result<Option<Cut>> {
    let Some(agent_move::Hold::Archived { cut_id, .. }) = agent_move::hold(conn, agent)? else {
        return Ok(None);
    };
    Ok(agent_move::cut(conn, &cut_id)?.filter(|c| c.side == "source" && c.step == "released"))
}

/// What tells a cut's stream from another: its `sessionRef`, end and digest.
type StreamId<'a> = (Option<&'a str>, Option<u64>, Option<&'a str>);

fn stream_of(cut: &Cut) -> StreamId<'_> {
    (
        cut.session_ref.as_deref(),
        cut.end_offset,
        cut.digest.as_deref(),
    )
}

/// Whether a restore of `stream`, which an archive sealed under the cut
/// `source` holds, reopens the flows this computer kept for that archive.
fn reopens(
    conn: &rusqlite::Connection,
    agent: &str,
    source: Option<&str>,
    stream: StreamId<'_>,
) -> basal_core::Result<bool> {
    Ok(retained_archive(conn, agent)?
        .is_some_and(|kept| source == Some(kept.cut_id.as_str()) && stream == stream_of(&kept)))
}

/// Warns about each catalog copy that ended with its data at activation and
/// that the import reply didn't count.
fn warn_unreported(cut: &Cut, lost: &[String]) {
    let reported: Vec<String> = cut
        .dropped
        .as_ref()
        .and_then(|dropped| serde_json::from_value(dropped[REPORTED_COPIES].clone()).ok())
        .unwrap_or_default();
    let cut_id = cut.cut_id.as_str();
    for flow in lost.iter().filter(|flow| !reported.contains(flow)) {
        tracing::warn!(target: "agent_data", cut_id, flow_id = %flow, "a moved catalog copy was dropped with its data: its package was uninstalled here after the import");
    }
}

fn parse_step(text: &str) -> Step {
    serde_json::from_value(json!(text)).unwrap_or(Step::None)
}

fn to_value<T: serde::Serialize>(value: T) -> Value {
    serde_json::to_value(value).expect("contract types serialize")
}

fn decode_stream(bytes: &[u8]) -> Result<agent_move::stream::Staged, Refusal> {
    agent_move::stream::decode(bytes).map_err(|error| match error {
        DecodeError::Incompatible { found } => typed(
            Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, FORMAT)),
            "this computer's basal can't read the cut's format",
        ),
        DecodeError::Damaged(message) => ErrorBody::with_digest_mismatch_detail(
            DigestMismatchDetail::new("staging_digest_mismatch"),
            message,
        ),
    })
}

fn unknown_ref(r: &Ref) -> Refusal {
    typed(
        Detail::UnknownRef(UnknownRefDetail::new(r.ref_kind.clone(), r.r#ref.clone())),
        format!("basal holds refs of kind {REF_KIND:?} only"),
    )
}

/// The agent a source-side op names: one ref of kind `agent`. Basal holds
/// every agent (one without flows moves as an empty stream), so only
/// another kind is `unknown_ref`.
fn source_agent(refs: &Refs) -> Result<String, Refusal> {
    if let Some(other) = refs.iter().find(|r| r.ref_kind != REF_KIND) {
        return Err(unknown_ref(other));
    }
    receiver_agent(refs)
}

fn receiver_agent(refs: &Refs) -> Result<String, Refusal> {
    match refs.as_slice() {
        [r] if r.ref_kind == REF_KIND => Ok(r.r#ref.clone()),
        _ => Err(refuse(
            RefusalCode::InvalidRequest,
            "a move names exactly one ref, {ref_kind: \"agent\", ref: <agent id>}",
        )),
    }
}

fn busy_refusal(agent: &str, busy: agent_move::Busy) -> Refusal {
    typed(
        Detail::Busy(BusyDetail::new(vec![
            BusyRef::new(REF_KIND, agent, busy.reason.clone()).with_reason_code(busy.code),
        ])),
        busy.reason,
    )
}

/// Why live flows that match the last cut can't stay when the incoming cut
/// carries no basal item: they would keep running here beside the agent's
/// copy elsewhere.
const NO_ITEM_REASON: &str = "this computer still has the Fonso's automations, and the incoming move carries none to replace them";
const REPLACEMENT_CONFLICT_REASON: &str = "The destination has automation data from before it was replaced. Moving this Fonso there could overwrite that data.";

/// An `advanced` answer with `reason` as its operator text, or without one
/// if the role contract refuses the text.
fn advanced_entry(reason: Option<&str>) -> DivergedEntry {
    reason
        .and_then(|reason| DivergedEntry::with_reason(DivergedState::Advanced, reason).ok())
        .unwrap_or_else(|| DivergedEntry::new(DivergedState::Advanced))
}

/// `local_advanced`, naming what this computer holds that the cut lacks.
fn advanced(agent: &str, why: &str) -> Refusal {
    refuse(
        RefusalCode::LocalAdvanced,
        format!("this computer's flows for agent {agent} have data the cut doesn't hold: {why}"),
    )
}

/// Checks the receiver's state before staging an import and again before
/// recording its acceptance. Runs, unresolved outcomes and waiting cards
/// can block replacement of an unused restore, even for an empty import.
fn check_import(
    conn: &rusqlite::Connection,
    agent: &str,
    kind: ArrivalKind,
    has_item: bool,
) -> basal_core::Result<Result<(), Refusal>> {
    let restored = restored_use::read(conn, agent)?;
    if kind == ArrivalKind::DirectMove && restored == Some(restored_use::State::Used) {
        return Ok(Err(advanced(agent, &why_advanced(conn, agent)?)));
    }
    if (has_item || agent_move::can_replace_restored(conn, agent, kind)?)
        && let Some(busy) = agent_move::busy(conn, agent)?
    {
        return Ok(Err(busy_refusal(agent, busy)));
    }
    let fork = if has_item {
        if agent_move::local_for_arrival(conn, agent, kind)? == Local::Advanced {
            Some(why_advanced(conn, agent)?)
        } else {
            None
        }
    } else {
        fork_without_item(conn, agent, kind)?
    };
    Ok(match fork {
        Some(why) => Err(advanced(agent, &why)),
        None => Ok(()),
    })
}

/// Why an empty cut can't replace this copy or safely leave it in place.
fn fork_without_item(
    conn: &rusqlite::Connection,
    agent: &str,
    kind: ArrivalKind,
) -> basal_core::Result<Option<String>> {
    Ok(match agent_move::local_for_arrival(conn, agent, kind)? {
        Local::Unused => None,
        Local::Advanced => Some(why_advanced(conn, agent)?),
        Local::AtCut
            if !agent_move::can_replace_restored(conn, agent, kind)?
                && agent_move::has_live_flows(conn, agent)? =>
        {
            Some(NO_ITEM_REASON.into())
        }
        Local::AtCut => None,
    })
}

/// The operator sentence for a [`Local::Advanced`] answer.
fn why_advanced(conn: &rusqlite::Connection, agent: &str) -> basal_core::Result<String> {
    let advance = agent_move::advance(conn, agent)?;
    if advance.replacement_conflict(conn, agent)? {
        return Ok(REPLACEMENT_CONFLICT_REASON.into());
    }
    Ok(advance.sentence(REASON_MAX_BYTES))
}

fn collided(collision: &agent_move::Collision) -> Refusal {
    refuse(
        RefusalCode::LocalAdvanced,
        format!(
            "flow {} already exists on this computer and belongs to {}; rename or remove one of them, then move again",
            collision.flow_id,
            collision.owner.as_deref().unwrap_or("no recorded owner"),
        ),
    )
}

/// Writes `bytes` to `path` in a directory only this user can read, and
/// syncs both, so a staged cut survives a crash once the op that wrote it
/// has committed.
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path
        .parent()
        .expect("staging files live in a cut's directory");
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let temporary = path.with_extension("tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
#[path = "agent_data_tests.rs"]
mod tests;
