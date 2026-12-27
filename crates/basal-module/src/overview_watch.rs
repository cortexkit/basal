//! The overview's watch uses the read's admission and projection. StreamData
//! carries app-read-watch-v1 envelopes; the SDK sends an empty StreamEnd when
//! the task returns Streamed, or its ordinary Error frame on a refusal.
//!
//! Watches with the same params share their reads: [`Shared`] runs one at a
//! time and keeps only the newest outcome. Each watch still has its own task,
//! which remembers what it sent last and compares the newest outcome with that.
//! So a slow client delays nobody else, and skips states instead of queueing them.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use basal_core::overview_changes::OverviewSubscription;
use basal_proto::util::lock;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subc_client_rs::{HandlerOutcome, RequestClass, RequestCtx, RequestPools, RouteHandle};
use subc_protocol::ErrorBody;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::caller::Caller;
use crate::module::Module;
use crate::ops::OpError;

const MIN_INTERVAL: Duration = Duration::from_secs(3);
const RETRY_AFTER: Duration = Duration::from_secs(5);
const NOTICE_BOUND: usize = 196_608;
const MAX_WATCHES: usize = 32;
/// Handler slots for watches, twice as many as watches may be open. The SDK
/// frees a slot only some time after the watch's last frame, but its place in
/// the [`Registry`] is free at once: with 32 slots, a watch opened right after
/// another's end could be refused. And when 32 are open, the next request must
/// still reach `serve`, which first answers a caller that isn't admitted or
/// has wrong params, and only then says that the limit is reached.
const SLOTS: usize = 2 * MAX_WATCHES;
pub(crate) const METHOD: &str = "flow.overview_watch";

#[derive(Default)]
pub(crate) struct Registry {
    state: Mutex<RegistryState>,
    #[cfg(test)]
    pub(crate) evaluations: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) evaluated: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) parked: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) woken: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) starts: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) window: Mutex<Option<(Instant, Instant)>>,
    /// The next evaluation stops here after its read, says so in `held`, and
    /// waits until the test drops the sender. The wait is bounded, because the
    /// paused clock stands still meanwhile and no test deadline would pass.
    #[cfg(test)]
    pub(crate) hold: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    #[cfg(test)]
    pub(crate) held: tokio::sync::Notify,
}

#[derive(Default)]
struct RegistryState {
    next: u64,
    stopping: bool,
    open: BTreeMap<u64, (RouteHandle, watch::Sender<bool>)>,
    /// By params. The watches and a running evaluation keep an entry alive.
    shared: BTreeMap<String, Weak<Shared>>,
}

fn limit_reached() -> ErrorBody {
    ErrorBody::new(
        "watch_limit_reached",
        format!("basal already serves {MAX_WATCHES} overview watches; close one first"),
    )
}

/// An open watch holds a handler slot until it ends. Watches get a pool of
/// their own, so that every other request keeps the SDK's 64 shared slots and
/// never waits behind one.
pub(crate) fn request_pools() -> RequestPools {
    RequestPools::new()
        .with_long_held(SLOTS, |body| {
            if is_watch(body) {
                RequestClass::long_held().with_op(METHOD)
            } else {
                RequestClass::default_pool()
            }
        })
        // Refuse instead of queueing: a queued watch would get no answer at all.
        .with_long_held_wait_limit(0, |_| limit_reached())
}

/// Reads the same top-level `method` by which the handler picks the operation,
/// and skips the params without building them. A tool call has no such member.
/// The shape must stay that of the handler's `WireRequest`, or a watch could
/// end up in the shared pool.
fn is_watch(body: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        method: Cow<'a, str>,
        #[serde(default, rename = "params")]
        _params: IgnoredAny,
    }
    serde_json::from_slice::<Request>(body).is_ok_and(|request| request.method == METHOD)
}

impl Registry {
    fn open(self: &Arc<Self>, route: RouteHandle) -> Result<Option<Slot>, HandlerOutcome> {
        let mut state = lock(&self.state);
        if state.stopping {
            return Ok(None);
        }
        if state.open.len() >= MAX_WATCHES {
            let ErrorBody { code, message, .. } = limit_reached();
            return Err(HandlerOutcome::Error { code, message });
        }
        let id = state.next;
        state.next += 1;
        let (end, ended) = watch::channel(false);
        state.open.insert(id, (route, end));
        Ok(Some(Slot {
            registry: self.clone(),
            id,
            ended,
        }))
    }

    /// The evaluations for `params`, together with every open watch that has
    /// the same ones. `caller` isn't part of the key, because it decides only
    /// the admission, which each watch has passed by itself.
    fn share(self: &Arc<Self>, module: Arc<Module>, caller: Caller, params: Value) -> Arc<Shared> {
        let mut state = lock(&self.state);
        state.shared.retain(|_, shared| shared.strong_count() > 0);
        let key = params.to_string();
        if let Some(shared) = state.shared.get(&key).and_then(Weak::upgrade) {
            return shared;
        }
        let shared = Arc::new(Shared {
            evaluations: Mutex::new(Evaluations {
                changes: module.rt.store().overview_changes().subscribe(),
                running: false,
                newest: None,
            }),
            module,
            caller,
            params,
            finished: watch::Sender::new(0),
            #[cfg(test)]
            registry: self.clone(),
        });
        state.shared.insert(key, Arc::downgrade(&shared));
        shared
    }

    pub(crate) fn end_route(&self, route: &RouteHandle) {
        lock(&self.state).open.retain(|_, (bound, end)| {
            if bound == route {
                let _ = end.send(true);
                false
            } else {
                true
            }
        });
    }

    pub(crate) fn stop(&self) {
        let mut state = lock(&self.state);
        state.stopping = true;
        for (_, end) in std::mem::take(&mut state.open).into_values() {
            let _ = end.send(true);
        }
    }
}

struct Slot {
    registry: Arc<Registry>,
    id: u64,
    ended: watch::Receiver<bool>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        lock(&self.registry.state).open.remove(&self.id);
    }
}

impl Slot {
    async fn stopped(&self, ctx: &RequestCtx) {
        let mut ended = self.ended.clone();
        tokio::select! {
            _ = ctx.cancelled() => {},
            _ = ended.wait_for(|end| *end) => {},
        }
    }
}

/// One answer of `flow.overview`, with the frame that carries all of it.
struct State {
    /// The answer without `as_of_ms`. Snapshot time isn't content: otherwise
    /// every wake would look different even when the flows and registry
    /// decorations are unchanged.
    content: Value,
    as_of_ms: Value,
    /// Of the answer's encoded bytes, `as_of_ms` included.
    digest: String,
    /// A snapshot, or a hint when the snapshot is too large to send.
    frame: Vec<u8>,
    snapshot_len: usize,
}

impl State {
    fn new(mut answer: Value) -> Self {
        let bytes = serde_json::to_vec(&answer).expect("JSON value");
        let digest = format!("{:x}", Sha256::digest(bytes));
        let snapshot =
            serde_json::to_vec(&json!({"frame":"snapshot","digest":digest,"body":answer}))
                .expect("JSON value");
        let snapshot_len = snapshot.len();
        let frame = if snapshot_len <= NOTICE_BOUND {
            snapshot
        } else {
            serde_json::to_vec(&json!({"frame":"hint","digest":digest})).expect("JSON value")
        };
        let as_of_ms = answer
            .as_object_mut()
            .expect("overview object")
            .remove("as_of_ms")
            .unwrap_or_default();
        Self {
            content: answer,
            as_of_ms,
            digest,
            frame,
            snapshot_len,
        }
    }

    fn rows(&self) -> BTreeMap<&str, &Value> {
        self.content["flows"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| (row["flow_id"].as_str().expect("flow id"), row))
            .collect()
    }

    /// The members of the answer that a `changes` frame has no place for.
    fn uncarried(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.content
            .as_object()
            .expect("overview object")
            .iter()
            .filter(|(name, _)| {
                !matches!(
                    name.as_str(),
                    "flows" | "removed_count" | "removed_next_cursor"
                )
            })
    }

    /// The frame that turns `held`, the state a client has, into this one.
    /// None when the whole state serves the client better, or when the frame
    /// couldn't tell it everything that changed.
    fn changes_since(&self, held: &State) -> Option<Vec<u8>> {
        if !self.uncarried().eq(held.uncarried()) {
            return None;
        }
        let (before, after) = (held.rows(), self.rows());
        let flows: Vec<_> = after
            .iter()
            .filter(|(id, row)| before.get(*id) != Some(*row))
            .map(|(_, row)| row)
            .collect();
        if flows.len() * 2 > after.len() {
            return None;
        }
        let gone: Vec<_> = before
            .keys()
            .filter(|id| !after.contains_key(*id))
            .collect();
        let changes = serde_json::to_vec(&json!({
            "frame": "changes",
            "base": held.digest,
            "digest": self.digest,
            "as_of_ms": self.as_of_ms,
            "flows": flows,
            "gone": gone,
            "removed_count": self.content["removed_count"],
            "removed_next_cursor": self.content["removed_next_cursor"],
        }))
        .expect("JSON value");
        (changes.len() < self.snapshot_len && changes.len() <= NOTICE_BOUND).then_some(changes)
    }
}

/// What a watch sent last.
struct Sent {
    state: Arc<State>,
    /// Whether the client has the rows of `state`. After a hint it reads them
    /// by itself, at some other moment. A row that came and went around that
    /// read would then be missing from `gone`, and stay in its list for good.
    held: bool,
}

#[derive(Clone)]
struct Outcome {
    /// Counts this group's evaluations from 1.
    number: u64,
    /// The generation of changes that the read includes.
    covers: u64,
    finished_at: Instant,
    result: Result<Arc<State>, OpError>,
}

impl Outcome {
    fn in_window(&self) -> bool {
        Instant::now() < self.finished_at + MIN_INTERVAL
    }
}

struct Evaluations {
    /// Changes are counted only while someone subscribes. This subscription
    /// keeps the count going for as long as `newest` can be handed out.
    changes: OverviewSubscription,
    running: bool,
    newest: Option<Outcome>,
}

/// The evaluations that all watches with the same params share. An evaluation
/// starts only when a watch asks for one, so a group of parked or stuck
/// watches reads nothing.
struct Shared {
    module: Arc<Module>,
    caller: Caller,
    params: Value,
    evaluations: Mutex<Evaluations>,
    /// The number of the last finished evaluation.
    finished: watch::Sender<u64>,
    #[cfg(test)]
    registry: Arc<Registry>,
}

impl Shared {
    /// The number after which an outcome may be a new watch's first. An answer
    /// less than one interval old is good enough to open with, because the
    /// watch then follows every change since.
    fn opening(&self) -> u64 {
        lock(&self.evaluations)
            .newest
            .as_ref()
            .map_or(0, |newest| newest.number - u64::from(newest.in_window()))
    }

    /// The newest outcome after number `handled` that covers the changes up to
    /// `wanted`. Without one, waits for the running evaluation or starts the
    /// next, but never within [`MIN_INTERVAL`] of the last. Dropping this
    /// future never ends an evaluation that others may be waiting for.
    async fn outcome(self: &Arc<Self>, mut handled: u64, wanted: u64) -> Outcome {
        // Subscribed before the first look, so that an evaluation which ends
        // between the look and the wait still wakes this watch.
        let mut finished = self.finished.subscribe();
        // A read that failed before this watch asked isn't its own failure.
        if let Some(newest) = &lock(&self.evaluations).newest
            && newest.result.is_err()
        {
            handled = handled.max(newest.number);
        }
        loop {
            let not_before = {
                let mut evaluations = lock(&self.evaluations);
                match &evaluations.newest {
                    Some(newest) if newest.number > handled && newest.covers >= wanted => {
                        return newest.clone();
                    }
                    _ if evaluations.running => None,
                    Some(newest) if newest.in_window() => Some(newest.finished_at + MIN_INTERVAL),
                    _ => {
                        evaluations.running = true;
                        // Before the read opens its snapshot: a change during
                        // the read stays pending for the next evaluation.
                        let covers = evaluations.changes.acknowledge();
                        tokio::spawn(self.clone().evaluate(covers));
                        None
                    }
                }
            };
            tokio::select! {
                _ = finished.changed() => {},
                _ = tokio::time::sleep_until(not_before.unwrap_or_else(Instant::now)),
                    if not_before.is_some() => {},
            }
        }
    }

    async fn evaluate(self: Arc<Self>, covers: u64) {
        #[cfg(test)]
        self.registry
            .starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let shared = self.clone();
        let result = tokio::task::spawn_blocking(move || shared.read())
            .await
            .unwrap_or_else(|e| {
                use crate::flow_causes::{self, Fact, Stage};
                Err(flow_causes::error(
                    &self.caller,
                    OpError::new("internal", format!("overview read thread ended: {e}")),
                    Fact::ReadFailed,
                    Stage::Read,
                ))
            });
        let number = {
            let mut evaluations = lock(&self.evaluations);
            let number = evaluations.newest.as_ref().map_or(1, |o| o.number + 1);
            evaluations.running = false;
            evaluations.newest = Some(Outcome {
                number,
                covers,
                finished_at: Instant::now(),
                result: result.map(Arc::new),
            });
            number
        };
        #[cfg(test)]
        {
            self.registry
                .evaluations
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.registry.evaluated.notify_one();
        }
        self.finished.send_replace(number);
    }

    fn read(&self) -> Result<State, OpError> {
        let answer = self
            .module
            .handle(&self.caller, "flow.overview", self.params.clone());
        #[cfg(test)]
        {
            let hold = lock(&self.registry.hold).take();
            if let Some(hold) = hold {
                self.registry.held.notify_one();
                let _ = hold.recv_timeout(Duration::from_secs(30));
            }
        }
        answer.map(State::new)
    }
}

fn error(error: OpError) -> HandlerOutcome {
    super::serve::op_error_outcome(error)
}

fn transient(code: &str) -> bool {
    matches!(
        code,
        "store_error" | "storage_unavailable" | "agent_registry_unavailable" | "internal"
    )
}

pub(crate) async fn serve(
    registry: Arc<Registry>,
    module: Arc<Module>,
    caller: Caller,
    params: Value,
    ctx: RequestCtx,
) -> HandlerOutcome {
    let (params, only_changes) = match module.overview_watch_params(&caller, params) {
        Ok(params) => params,
        Err(refusal) => return error(refusal),
    };
    let slot = match registry.open(ctx.route_handle()) {
        Ok(Some(slot)) => slot,
        Ok(None) => return HandlerOutcome::Streamed,
        Err(refusal) => return refusal,
    };
    // Subscribe before the first read. Commits during a read or a parked emit
    // retain their generation and will be covered by the next evaluation.
    let mut changes = module.rt.store().overview_changes().subscribe();
    let shared = registry.share(module, caller, params);
    let mut handled = shared.opening();
    let mut wanted = 0;
    let mut sent: Option<Sent> = None;
    let mut due = Instant::now();
    let mut retry = false;
    loop {
        if sent.is_some() {
            if !retry {
                #[cfg(test)]
                registry.parked.notify_one();
                tokio::select! {
                    biased;
                    _ = slot.stopped(&ctx) => return HandlerOutcome::Streamed,
                    generation = changes.changed() => {
                        wanted = generation;
                        #[cfg(test)]
                        registry.woken.notify_one();
                    },
                }
            }
            tokio::select! {
                biased;
                _ = slot.stopped(&ctx) => return HandlerOutcome::Streamed,
                _ = tokio::time::sleep_until(due) => {},
            }
        }
        let outcome = tokio::select! {
            biased;
            _ = slot.stopped(&ctx) => return HandlerOutcome::Streamed,
            outcome = shared.outcome(handled, wanted) => outcome,
        };
        handled = outcome.number;
        // Another watch may have started this evaluation before the newest
        // change. Counting on from what it covers wakes this watch for the rest.
        changes.resume_from(outcome.covers);
        due = Instant::now() + MIN_INTERVAL;
        let state = match outcome.result {
            Ok(state) => state,
            Err(refusal) if sent.is_some() && transient(&refusal.code) => {
                retry = true;
                due = Instant::now() + RETRY_AFTER;
                continue;
            }
            Err(refusal) => return error(refusal),
        };
        retry = false;
        // After a hint the client reads by itself, and that read may show a
        // change that was undone since. So it gets another hint even when the
        // content is the same as before.
        if sent
            .as_ref()
            .is_some_and(|sent| sent.held && sent.state.content == state.content)
        {
            continue;
        }
        let difference = sent
            .as_ref()
            .filter(|sent| only_changes && sent.held)
            .and_then(|sent| state.changes_since(&sent.state));
        let held = difference.is_some() || state.snapshot_len <= NOTICE_BOUND;
        let emitted = tokio::select! {
            biased;
            _ = slot.stopped(&ctx) => return HandlerOutcome::Streamed,
            emitted = ctx.emit(difference.unwrap_or_else(|| state.frame.clone())) => emitted,
        };
        if emitted.is_err() {
            return HandlerOutcome::Streamed;
        }
        sent = Some(Sent { state, held });
        // A slow consumer must not get back-to-back snapshots when changes
        // accumulated while its previous frame waited for transport capacity.
        let sent_at = Instant::now();
        due = sent_at + MIN_INTERVAL;
        #[cfg(test)]
        {
            *lock(&registry.window) = Some((sent_at, due));
        }
    }
}

#[cfg(test)]
#[path = "overview_watch_tests.rs"]
mod tests;
