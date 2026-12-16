use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

use basal_host::run_scope::Scope;
use cortexkit_role_tool_provider::call::ToolCallRequest;
use cortexkit_role_tool_provider::stop_session::{
    self, MAX_ITEMS, MAX_LABEL_CHARS, SessionKey, StopItem, StopSessionReply, outcomes,
};
use serde_json::Value;
use subc_protocol::ErrorBody;

use super::{AdmissionSlot, Codemode};
use crate::tool::Context;

const REQUEST_MEMORY: Duration = Duration::from_secs(10 * 60);
// The runner has 15 seconds for all providers together. Give the cancellation
// path a short window here, even if a worker or daemon route stops responding.
const CONFIRMATION_WINDOW: Duration = Duration::from_secs(2);

pub(super) fn session_key(context: &Context, principal: String) -> Option<SessionKey> {
    let bind = &context.bind_identity;
    (!bind.harness.is_empty() && !bind.session.is_empty())
        .then(|| SessionKey::new(principal, &bind.harness, &bind.session))
}

// Use the original daemon-stamped route, not a replay's carrier or the head
// that a worker acts for. This index needs no durable rows: after a restart,
// the supervisor ends every old running program rather than replaying it.
struct Work {
    session: SessionKey,
    scope: Scope,
    label: String,
    stop_requested: AtomicBool,
    cancelled_before_admission: AtomicBool,
}

type Snapshot = Vec<(String, Arc<Work>)>;

struct StopRequest {
    started: Instant,
    work: Mutex<Snapshot>,
    reply: OnceLock<StopSessionReply>,
}

#[derive(Default)]
pub(super) struct Sessions {
    live: BTreeMap<String, Arc<Work>>,
    requests: BTreeMap<(SessionKey, String), Arc<StopRequest>>,
    #[cfg(test)]
    stop_reported: Option<mpsc::Sender<mpsc::Sender<()>>>,
}

impl Sessions {
    #[cfg(test)]
    pub(super) fn pause_after_next_stop_report(&mut self) -> mpsc::Receiver<mpsc::Sender<()>> {
        let (reported, observed) = mpsc::channel();
        self.stop_reported = Some(reported);
        observed
    }

    fn request(&mut self, session: SessionKey, id: String) -> Arc<StopRequest> {
        let started = Instant::now();
        self.requests
            .retain(|_, request| started.duration_since(request.started) < REQUEST_MEMORY);
        self.requests
            .entry((session.clone(), id))
            .or_insert_with(|| {
                Arc::new(StopRequest {
                    started,
                    work: Mutex::new(
                        self.live
                            .iter()
                            .filter(|(_, work)| work.session == session)
                            .map(|(id, work)| (id.clone(), work.clone()))
                            .collect(),
                    ),
                    reply: OnceLock::new(),
                })
            })
            .clone()
    }

    pub(super) fn finished(&mut self, id: &str) {
        self.live.remove(id);
    }
}

pub(super) struct Registration<'a> {
    sessions: &'a Mutex<Sessions>,
    id: &'a str,
    work: Arc<Work>,
    handed_off: bool,
}

impl<'a> Registration<'a> {
    pub(super) fn new(
        sessions: &'a Mutex<Sessions>,
        id: &'a str,
        session: SessionKey,
        scope: Scope,
        description: Option<&str>,
    ) -> Self {
        let work = Arc::new(Work {
            session,
            scope,
            label: label(description),
            stop_requested: AtomicBool::new(false),
            cancelled_before_admission: AtomicBool::new(false),
        });
        sessions
            .lock()
            .unwrap()
            .live
            .insert(id.into(), work.clone());
        Self {
            sessions,
            id,
            work,
            handed_off: false,
        }
    }

    pub(super) fn stop_requested(&self) -> bool {
        self.work.stop_requested.load(Ordering::Acquire)
    }

    pub(super) fn cancelled_before_admission(&self) {
        self.work
            .cancelled_before_admission
            .store(true, Ordering::Release);
    }

    pub(super) fn hand_off(mut self) {
        self.handed_off = true;
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if !self.handed_off {
            self.sessions.lock().unwrap().finished(self.id);
        }
    }
}

fn label(description: Option<&str>) -> String {
    let text: String = description
        .unwrap_or_default()
        .trim()
        .chars()
        .take(MAX_LABEL_CHARS)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if text.trim().is_empty() {
        "Code program".into()
    } else {
        text
    }
}

impl Codemode {
    pub(super) fn stop_session(
        &self,
        context: &Context,
        request: &ToolCallRequest,
    ) -> Result<Value, ErrorBody> {
        let session = crate::tool::principal(&context.principal)
            .ok()
            .and_then(|principal| session_key(context, principal));
        let args = stop_session::check_request(request, session.as_ref())?;
        let stop = self
            .sessions
            .lock()
            .unwrap()
            .request(session.unwrap(), args.request_id);
        let reply = stop.reply.get_or_init(|| {
            let work = std::mem::take(&mut *stop.work.lock().unwrap());
            self.stop_programs(work, stop.started + CONFIRMATION_WINDOW)
        });
        Ok(serde_json::to_value(reply).expect("session stop reply is serializable"))
    }

    fn stop_programs(&self, work: Snapshot, deadline: Instant) -> StopSessionReply {
        // Ask every program to stop before awaiting any of them, including
        // those beyond the reply's display limit.
        for (_, work) in &work {
            work.stop_requested.store(true, Ordering::Release);
        }
        if !work.is_empty() {
            self.admission_changes.signal();
        }
        let pending: Vec<_> = work
            .into_iter()
            .map(|(id, work)| {
                let codemode = self.clone();
                let (send, receive) = mpsc::sync_channel(1);
                let worker_id = id.clone();
                let worker_work = work.clone();
                #[cfg(test)]
                let reported = self.sessions.lock().unwrap().stop_reported.take();
                let launched = std::thread::Builder::new()
                    .name("codemode-session-stop".into())
                    .spawn(move || {
                        let result = codemode.stop_program(&worker_id, &worker_work);
                        // The caller can close the SQLite store as soon as it receives
                        // the result, before this detached thread exits.
                        drop(codemode);
                        let _ = send.send(result);
                        #[cfg(test)]
                        if let Some(reported) = reported {
                            let (resume, paused) = mpsc::channel();
                            if reported.send(resume).is_ok() {
                                let _ = paused.recv();
                            }
                        }
                    });
                (id, work, launched.ok().map(|_| receive))
            })
            .collect();
        let more = pending.len().saturating_sub(MAX_ITEMS);
        let items = pending
            .into_iter()
            .take(MAX_ITEMS)
            .map(|(id, work, receive)| {
                let item = |outcome| StopItem::new("program", &work.label, outcome).with_id(id);
                match receive
                    .map(|rx| rx.recv_timeout(deadline.saturating_duration_since(Instant::now())))
                {
                    Some(Ok(Ok(true))) => item(outcomes::STOPPED),
                    Some(Ok(Ok(false))) => item(outcomes::ALREADY_FINISHED),
                    Some(Ok(Err(())) | Err(mpsc::RecvTimeoutError::Disconnected)) => {
                        item(outcomes::COULD_NOT_STOP).with_reason("Cancellation failed")
                    }
                    Some(Err(mpsc::RecvTimeoutError::Timeout)) => item(outcomes::COULD_NOT_STOP)
                        .with_reason("Cancellation did not confirm in time"),
                    None => {
                        item(outcomes::COULD_NOT_STOP).with_reason("Could not start cancellation")
                    }
                }
            })
            .collect();
        let reply = StopSessionReply::new(items);
        if more == 0 {
            reply
        } else {
            reply.with_more(more as u64)
        }
    }

    fn stop_program(&self, id: &str, work: &Arc<Work>) -> Result<bool, ()> {
        // Let admission finish opening the original scope before doing cleanup.
        // The confirmation window also bounds the wait for this slot.
        let slot = AdmissionSlot::new(&self.admissions, id);
        let _same_run = slot.lock();
        if !self
            .sessions
            .lock()
            .unwrap()
            .live
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, work))
        {
            return Ok(work.cancelled_before_admission.load(Ordering::Acquire));
        }
        self.supervisor.cancel_run(id).map_err(|error| {
            tracing::warn!(
                run_id = id,
                scope_ref = %work.scope.reference,
                scope_epoch = work.scope.epoch,
                %error,
                "codemode session stop could not confirm cancellation"
            );
        })
    }
}
