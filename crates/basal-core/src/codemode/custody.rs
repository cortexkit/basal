//! One sleeping intake worker per provider, shared by all of basal's runs.

use super::*;
use basal_host::transport::RunToolOptions;
use serde::Deserialize;
use std::sync::Weak;

#[cfg(test)]
#[path = "restore_tests.rs"]
mod restore_tests;

#[derive(Clone)]
pub(in crate::codemode::supervisor) struct Target {
    pub run: String,
    pub scope: ScopeIdentity,
    pub call: HostCall,
    pub events: mpsc::Sender<Event>,
    pub options: RunToolOptions,
    pub held: bool,
    /// The call is held because a person has to answer.
    pub person: bool,
}
impl Target {
    fn is_held(&self) -> bool {
        self.held
    }
    fn route(&self) -> String {
        format!("codemode:{}", self.run)
    }
}

#[derive(Default)]
struct State {
    calls: BTreeMap<(String, String), Target>,
    live: BTreeSet<String>,
    // Keep each run's route alive until intake finishes the page, even after
    // the last call on that page has settled and left the call map.
    busy: BTreeMap<(String, String), mpsc::Sender<Event>>,
}

#[derive(Deserialize)]
struct Page {
    entries: Vec<Value>,
    cursor: Cursor,
    more: bool,
}
struct Pending {
    page: Page,
    routes: Vec<Target>,
    reread: bool,
}
#[derive(Default)]
struct Position {
    cursor: Option<Cursor>,
    // Advancing the read cursor past an unsafe entry does not make it safe to
    // acknowledge a later page: that would acknowledge the skipped entry too.
    ack_blocked: bool,
    pending: Option<Pending>,
}
impl Position {
    fn reset_cursor(&mut self) {
        self.cursor = None;
        self.ack_blocked = false;
    }
}
#[derive(Default)]
struct Stream {
    position: Mutex<Position>,
    wake: Mutex<()>,
    changed: Condvar,
    stopped: AtomicBool,
    bus_seen: AtomicBool,
    bus_pending: AtomicBool,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}
impl Stream {
    fn notify(&self) {
        let _guard = self.wake.lock().unwrap();
        self.changed.notify_all();
    }
    /// The longest pause between two looks. A provider whose notices arrive
    /// tells when a result is ready. If a notice is missing, a person who has
    /// just answered still shouldn't wait for half a minute.
    fn backoff_cap(&self, person: bool) -> Duration {
        Duration::from_secs(match (self.bus_seen.load(Ordering::SeqCst), person) {
            (false, _) => 2,
            (true, true) => 5,
            (true, false) => 30,
        })
    }
    fn ready(&self, wait: Duration) -> bool {
        self.bus_pending.swap(false, Ordering::SeqCst) || wait.is_zero()
    }
}

/// When a provider is asked for late results again.
struct Pace {
    due: Instant,
    backoff: Duration,
}
impl Pace {
    fn new() -> Self {
        Self {
            due: Instant::now(),
            backoff: Duration::from_millis(25),
        }
    }
    fn later(&mut self, cap: Duration) {
        self.due = Instant::now() + self.backoff.min(cap);
        self.backoff = (self.backoff * 2).min(cap);
    }
    /// How long until the next look. A cap that has become shorter since the
    /// last look counts from now on.
    fn wait(&mut self, cap: Duration) -> Duration {
        let now = Instant::now();
        self.due = self.due.min(now + cap);
        self.due.saturating_duration_since(now)
    }
}

/// Told why an intake worker panicked.
pub(in crate::codemode::supervisor) type PanicHook = Arc<dyn Fn(&str) + Send + Sync>;

pub(in crate::codemode::supervisor) struct Custody {
    store: Arc<Store>,
    state: Mutex<State>,
    streams: Mutex<BTreeMap<String, Arc<Stream>>>,
    panicked: Mutex<Option<PanicHook>>,
    /// Called by a provider's intake worker each time it finds nothing held
    /// and is about to sleep until custody changes.
    #[cfg(test)]
    idle: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Custody {
    pub(in crate::codemode::supervisor) fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            state: Mutex::default(),
            streams: Mutex::default(),
            panicked: Mutex::default(),
            #[cfg(test)]
            idle: Mutex::default(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::codemode::supervisor) fn test_stream_state(
        &self,
        module: &str,
        open: bool,
    ) -> Option<(u64, bool)> {
        let stream = if open {
            Some(self.stream(module))
        } else {
            self.streams.lock().unwrap().get(module).cloned()
        }?;
        Some((
            stream.backoff_cap(false).as_secs(),
            stream.bus_pending.load(Ordering::SeqCst),
        ))
    }
    pub(in crate::codemode::supervisor) fn late_result_ready(&self, module: &str) -> bool {
        let stream = self.streams.lock().unwrap().get(module).cloned();
        let Some(stream) = stream else {
            return false;
        };
        if stream.stopped.load(Ordering::SeqCst) {
            return false;
        }
        stream.bus_seen.store(true, Ordering::SeqCst);
        stream.bus_pending.store(true, Ordering::SeqCst);
        stream.notify();
        true
    }
    #[cfg(test)]
    pub(in crate::codemode::supervisor) fn on_idle(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.idle.lock().unwrap() = Some(hook);
    }
    /// Without its worker, a provider's late results never arrive again.
    pub(in crate::codemode::supervisor) fn on_panic(&self, hook: PanicHook) {
        *self.panicked.lock().unwrap() = Some(hook);
    }
    fn stream(&self, module: &str) -> Arc<Stream> {
        self.streams
            .lock()
            .unwrap()
            .entry(module.into())
            .or_default()
            .clone()
    }
    fn notify(&self, module: &str) {
        self.stream(module).notify();
    }
    pub(in crate::codemode::supervisor) fn register(&self, module: &str, target: Target) {
        let mut state = self.state.lock().unwrap();
        state.live.insert(target.run.clone());
        state.calls.insert(
            (
                module.into(),
                store::call_key(&target.run, target.call.position),
            ),
            target,
        );
    }
    pub(in crate::codemode::supervisor) fn mark_held(
        &self,
        module: &str,
        run: &str,
        position: u64,
        held: bool,
    ) {
        if let Some(target) = self
            .state
            .lock()
            .unwrap()
            .calls
            .get_mut(&(module.into(), store::call_key(run, position)))
        {
            target.held = held;
        }
        self.notify(module);
    }
    /// Whether the held call waits for a person.
    pub(in crate::codemode::supervisor) fn mark_person(
        &self,
        module: &str,
        run: &str,
        position: u64,
        person: bool,
    ) {
        if let Some(target) = self
            .state
            .lock()
            .unwrap()
            .calls
            .get_mut(&(module.into(), store::call_key(run, position)))
        {
            target.person = person;
        }
        self.notify(module);
    }
    fn person_waits(&self, module: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .calls
            .iter()
            .any(|((provider, _), target)| provider == module && target.held && target.person)
    }
    pub(in crate::codemode::supervisor) fn has_held(&self, route: &str, module: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .calls
            .iter()
            .any(|((provider, _), target)| {
                provider == module && route == target.route() && target.is_held()
            })
    }
    fn held_target(&self, module: &str) -> Option<Target> {
        self.state
            .lock()
            .unwrap()
            .calls
            .iter()
            .find(|((provider, _), target)| provider == module && target.is_held())
            .map(|(_, target)| target.clone())
    }
    fn live(&self, run: &str) -> bool {
        self.state.lock().unwrap().live.contains(run)
    }
    pub(in crate::codemode::supervisor) fn remove(&self, module: &str, run: &str, position: u64) {
        self.state
            .lock()
            .unwrap()
            .calls
            .remove(&(module.into(), store::call_key(run, position)));
        self.notify(module);
    }
    pub(in crate::codemode::supervisor) fn end(&self, run: &str) {
        let mut state = self.state.lock().unwrap();
        state.live.remove(run);
        state.calls.retain(|_, target| target.run != run);
        state.busy.retain(|(_, owner), _| owner != run);
        drop(state);
        let streams: Vec<_> = self.streams.lock().unwrap().values().cloned().collect();
        for stream in streams {
            stream.notify();
        }
    }
    /// Gives up a run's held calls on a provider of another computer that no
    /// longer lets the run in. Their results can't be read any more, but the
    /// run and its other calls go on.
    fn lose(&self, module: &str, stream: &Stream, target: &Target) {
        {
            let mut position = stream.position.lock().unwrap();
            if let Some(pending) = &mut position.pending {
                pending.routes.retain(|route| route.run != target.run);
                if pending.routes.is_empty() {
                    position.pending = None;
                }
            }
        }
        let lost: Vec<_> = {
            let mut state = self.state.lock().unwrap();
            state.busy.remove(&(module.into(), target.run.clone()));
            let keys: Vec<_> = state
                .calls
                .iter()
                .filter(|((provider, _), call)| {
                    provider == module && call.run == target.run && call.is_held()
                })
                .map(|(key, _)| key.clone())
                .collect();
            keys.iter()
                .filter_map(|key| state.calls.remove(key))
                .collect()
        };
        for call in lost {
            let _ = call.events.send(Event::Answer(Answer {
                call: call.call,
                result: Err(WireError::Unknown(REMOTE_ACCESS_ENDED.into())),
                from_tool: false,
            }));
        }
        let _ = target.events.send(Event::CustodyChanged);
    }
    pub(in crate::codemode::supervisor) fn is_idle(&self, run: &str) -> bool {
        !self
            .state
            .lock()
            .unwrap()
            .busy
            .keys()
            .any(|(_, owner)| owner == run)
    }
    fn busy(&self, module: &str, target: &Target) {
        self.state
            .lock()
            .unwrap()
            .busy
            .insert((module.into(), target.run.clone()), target.events.clone());
    }
    fn finished(&self, module: &str) {
        let mut state = self.state.lock().unwrap();
        let senders: Vec<_> = state
            .busy
            .iter()
            .filter(|((provider, _), _)| provider == module)
            .map(|(_, sender)| sender.clone())
            .collect();
        state.busy.retain(|(provider, _), _| provider != module);
        drop(state);
        for sender in senders {
            let _ = sender.send(Event::CustodyChanged);
        }
    }
    fn candidate(&self, module: &str, stream: &Stream) -> Option<Target> {
        let position = stream.position.lock().unwrap();
        position
            .pending
            .as_ref()
            .and_then(|pending| {
                pending
                    .routes
                    .iter()
                    .find(|target| self.live(&target.run))
                    .cloned()
            })
            .or_else(|| self.held_target(module))
    }
    pub(in crate::codemode::supervisor) fn ensure_worker(
        self: &Arc<Self>,
        module: &str,
        transport: Arc<dyn Transport>,
    ) -> Result<()> {
        let stream = self.stream(module);
        let mut thread = stream.thread.lock().unwrap();
        if thread.is_none() {
            let weak = Arc::downgrade(self);
            let custody = weak.clone();
            let panicked = move |why: &str| {
                // With the custody gone, nobody waits for a late result.
                let hook = custody
                    .upgrade()
                    .and_then(|custody| custody.panicked.lock().unwrap().clone());
                if let Some(hook) = hook {
                    hook(why);
                }
            };
            let name = format!("codemode:late:{module}");
            let module = module.to_owned();
            let worker_stream = stream.clone();
            let work = move || Self::work(weak, worker_stream, module, transport);
            *thread = Some(
                basal_host::guarded::spawn(name, panicked, work)
                    .map_err(|e| CoreError::Invalid(e.to_string()))?,
            );
        }
        drop(thread);
        stream.notify();
        Ok(())
    }
    fn work(weak: Weak<Self>, stream: Arc<Stream>, module: String, transport: Arc<dyn Transport>) {
        let mut pace = Pace::new();
        loop {
            let mut wake = stream.wake.lock().unwrap();
            let target = loop {
                if stream.stopped.load(Ordering::SeqCst) {
                    return;
                }
                let Some(custody) = weak.upgrade() else {
                    return;
                };
                let target = custody.candidate(&module, &stream);
                let cap = stream.backoff_cap(custody.person_waits(&module));
                #[cfg(test)]
                if target.is_none() {
                    let hook = custody.idle.lock().unwrap().clone();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                drop(custody);
                if let Some(target) = target {
                    let wait = pace.wait(cap);
                    if stream.ready(wait) {
                        break target;
                    }
                    wake = stream.changed.wait_timeout(wake, wait).unwrap().0;
                } else {
                    wake = stream.changed.wait(wake).unwrap();
                    // The next held call has nothing to do with the last one,
                    // so its pauses start short again.
                    pace = Pace::new();
                }
            };
            drop(wake);
            let Some(custody) = weak.upgrade() else {
                return;
            };
            let result = custody.pull(
                transport.as_ref(),
                &target.route(),
                &module,
                &target.options,
            );
            match result {
                Ok(true) => pace = Pace::new(),
                Ok(false) => pace.later(stream.backoff_cap(custody.person_waits(&module))),
                Err(error) => {
                    let answered = matches!(
                        error,
                        WireError::Refused { .. } | WireError::RefusedDetails { .. }
                    );
                    if definitive_scope_end(&error) && is_remote(&module) && answered {
                        custody.lose(&module, &stream, &target);
                    } else if definitive_scope_end(&error) {
                        custody.end(&target.run);
                        let _ = target
                            .events
                            .send(Event::ScopeEnded("provider_scope_ended".into()));
                    } else {
                        tracing::warn!(provider = module, ?error, "late result intake will retry");
                    }
                    pace.later(stream.backoff_cap(custody.person_waits(&module)));
                }
            }
        }
    }
    pub(in crate::codemode::supervisor) fn shutdown(&self) {
        let streams: Vec<_> = self.streams.lock().unwrap().values().cloned().collect();
        for stream in &streams {
            stream.stopped.store(true, Ordering::SeqCst);
            stream.notify();
        }
        for stream in streams {
            if let Some(thread) = stream.thread.lock().unwrap().take() {
                let _ = thread.join();
            }
        }
    }

    fn page_can_ack(&self, page: &Page) -> bool {
        match self.store.restored_program_floor() {
            Ok(None) => return true,
            Err(_) => return false,
            Ok(Some(_)) => {}
        }
        self.store
            .read(|conn| {
                for raw in &page.entries {
                    // This is the custodian's feed. Only an explicitly foreign
                    // custodian lets us ignore an entry for the prefix check.
                    if raw
                        .get("custodian")
                        .and_then(Value::as_str)
                        .is_some_and(|name| name != "reserved:basal")
                    {
                        continue;
                    }
                    let Some(key) = raw.get("call_key").and_then(Value::as_str) else {
                        return Ok(false);
                    };
                    if !store::is_local_call_key(conn, key)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            // A failed lookup isn't evidence that the prefix is safe to remove.
            .is_ok_and(|safe| safe)
    }

    pub(in crate::codemode::supervisor) fn pull(
        &self,
        transport: &dyn Transport,
        route: &str,
        module: &str,
        options: &RunToolOptions,
    ) -> std::result::Result<bool, WireError> {
        let stream = self.stream(module);
        let mut position = stream.position.lock().unwrap();
        let reread = position
            .pending
            .as_ref()
            .is_some_and(|pending| pending.reread);
        if position.pending.is_none() || reread {
            if !reread && !self.has_held(route, module) {
                return Ok(false);
            }
            let target = position
                .pending
                .as_ref()
                .and_then(|pending| {
                    pending
                        .routes
                        .iter()
                        .find(|target| target.route() == route && self.live(&target.run))
                        .cloned()
                })
                .or_else(|| {
                    self.state
                        .lock()
                        .unwrap()
                        .calls
                        .values()
                        .find(|target| target.route() == route && target.is_held())
                        .cloned()
                });
            let Some(target) = target else {
                return Ok(false);
            };
            self.busy(module, &target);
            let mut request = LateResultsRequest::new().with_limit(100);
            request.since = position.cursor.clone();
            let reply = transport.role_for_run(
                route,
                module,
                "late_results",
                serde_json::to_value(request).unwrap(),
                options,
            );
            let value = match reply {
                Err(
                    WireError::Refused { ref code, .. }
                    | WireError::RefusedDetails { ref code, .. },
                ) if code == CURSOR_INCARNATION_CHANGED => {
                    position.reset_cursor();
                    if !reread {
                        self.finished(module);
                    }
                    return Ok(true);
                }
                Ok(value) => value,
                Err(error) => {
                    if !reread {
                        self.finished(module);
                    }
                    return Err(error);
                }
            };
            let page: Page = match serde_json::from_value(value) {
                Ok(page) => page,
                Err(error) => {
                    if !reread {
                        self.finished(module);
                    }
                    return Err(WireError::Unreadable(error.to_string()));
                }
            };
            if page.entries.is_empty() {
                position.cursor = Some(page.cursor);
                position.pending = None;
                self.finished(module);
                return Ok(page.more);
            }
            if !position.ack_blocked && !self.page_can_ack(&page) {
                position.ack_blocked = true;
            }
            let routes = position
                .pending
                .take()
                .map_or_else(|| vec![target], |pending| pending.routes);
            position.pending = Some(Pending {
                page,
                routes,
                reread: false,
            });
        }
        let ack_blocked = position.ack_blocked;
        let pending = position.pending.as_mut().unwrap();
        let mut seen = BTreeSet::<IntakeIdentity>::new();
        for raw in &pending.page.entries {
            if !matches!(
                raw.get("kind").and_then(Value::as_str),
                Some("held" | "result" | "not_started" | "expired")
            ) {
                // Consume progress and future non-result entries without ending the call.
                tracing::debug!(
                    provider = module,
                    kind = ?raw.get("kind"),
                    "skipping non-terminal late entry"
                );
                continue;
            }
            if raw.get("custodian").and_then(Value::as_str) != Some("reserved:basal") {
                tracing::warn!(provider = module, "skipping foreign late-result custodian");
                continue;
            }
            let Some(call_key) = raw.get("call_key").and_then(Value::as_str) else {
                continue;
            };
            let target = self
                .state
                .lock()
                .unwrap()
                .calls
                .get(&(module.into(), call_key.into()))
                .cloned();
            if let Some(target) = target {
                // A held call belongs to this exact live scope, not to a
                // replacement scope with the same reference.
                if raw.get("owner").and_then(Value::as_str) != Some(target.scope.owner.as_str())
                    || raw.get("ref").and_then(Value::as_str)
                        != Some(target.scope.scope_ref.as_str())
                    || raw.get("scope_epoch").and_then(Value::as_u64)
                        != Some(target.scope.scope_epoch)
                {
                    tracing::warn!(provider = module, "skipping late entry from another scope");
                    continue;
                }
                let intake = intake_identity(module, raw);
                if !seen.insert(intake.clone()) {
                    continue;
                }
                let entry = match serde_json::from_value::<LateEntry>(raw.clone()) {
                    Ok(entry) => Ok(Box::new(entry)),
                    Err(error) => {
                        tracing::warn!(provider = module, ?error, "skipping malformed late entry");
                        if raw.get("kind").and_then(Value::as_str) != Some("held") {
                            continue;
                        }
                        Err(error.to_string())
                    }
                };
                self.busy(module, &target);
                if !pending.routes.iter().any(|route| route.run == target.run) {
                    pending.routes.push(target.clone());
                }
                let (ack, done) = mpsc::sync_channel(1);
                if target
                    .events
                    .send(Event::LateAnswer {
                        call: target.call.clone(),
                        entry,
                        intake,
                        ack,
                    })
                    .is_ok()
                {
                    let until = Instant::now() + Duration::from_secs(2);
                    loop {
                        match done.recv_timeout(Duration::from_millis(25)) {
                            Ok(()) => break,
                            Err(mpsc::RecvTimeoutError::Disconnected) => {
                                // The target driver ended or failed intake. Its
                                // result cannot make another run lose custody.
                                self.remove(module, &target.run, target.call.position);
                                break;
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) if !self.live(&target.run) => {
                                break;
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) if Instant::now() < until => {
                                continue;
                            }
                            Err(_) => {
                                return Err(WireError::TimedOut(
                                    "late intake still pending".into(),
                                ));
                            }
                        }
                    }
                }
            }
        }
        if !ack_blocked {
            let ack = transport.role_for_run(
                route,
                module,
                "late_results.ack",
                serde_json::to_value(AckRequest {
                    through: pending.page.cursor.clone(),
                })
                .unwrap(),
                options,
            );
            if matches!(&ack, Err(WireError::Refused {code,..}|WireError::RefusedDetails {code,..}) if code==CURSOR_INCARNATION_CHANGED)
            {
                // A restart can invalidate an acknowledgement too. Keep the page
                // pending so its runs keep their routes open while we reread.
                position.pending.as_mut().unwrap().reread = true;
                position.reset_cursor();
                return Ok(true);
            }
            ack?;
        }
        let pending = position.pending.take().unwrap();
        position.cursor = Some(pending.page.cursor);
        self.finished(module);
        Ok(pending.page.more)
    }
}
impl Drop for Custody {
    fn drop(&mut self) {
        for stream in self.streams.get_mut().unwrap().values() {
            stream.stopped.store(true, Ordering::SeqCst);
            stream.notify();
        }
    }
}

const REMOTE_ACCESS_ENDED: &str = "The other computer ended this program's access, so its answer to this call can't be read. The call may have happened.";

pub(in crate::codemode::supervisor) fn definitive_scope_end(error: &WireError) -> bool {
    use basal_host::flow_refusal::RefusalReason;
    match error {
        WireError::ScopeCut(_) => true,
        WireError::Typed(error) => matches!(
            error.reason,
            RefusalReason::ScopeEnded | RefusalReason::ScopeNotLive
        ),
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. } => matches!(
            code.as_str(),
            "scope_ended" | "scope_expired" | "scope_parent_ended" | "scope_not_live"
        ),
        _ => false,
    }
}

#[cfg(test)]
mod bus_tests {
    use super::*;
    use crate::codemode::store::tests::temp_store;

    #[test]
    fn bus_wake_interrupts_future_due_time_without_changing_other_provider_caps() {
        let t = temp_store();
        let custody = Custody::new(t.store.clone());
        let aft = custody.stream("aft");
        let other = custody.stream("cerebellum");
        let future = Duration::from_secs(30);
        assert!(!aft.ready(future));
        assert_eq!(aft.backoff_cap(false), Duration::from_secs(2));
        assert!(!custody.late_result_ready("absent"));
        assert!(custody.late_result_ready("aft"));
        assert!(
            aft.ready(future),
            "a recorded bus wake bypasses the polling deadline"
        );
        assert!(!aft.ready(future), "one wake requests one immediate pass");
        assert_eq!(aft.backoff_cap(false), Duration::from_secs(30));
        assert_eq!(other.backoff_cap(false), Duration::from_secs(2));
        assert_eq!(aft.backoff_cap(true), Duration::from_secs(5));
        assert_eq!(other.backoff_cap(true), Duration::from_secs(2));
    }

    #[test]
    fn a_person_who_begins_to_be_waited_for_shortens_a_long_pause() {
        let (long, short) = (Duration::from_secs(30), Duration::from_secs(5));
        let mut pace = Pace::new();
        assert!(pace.wait(long).is_zero(), "the first look is at once");
        for _ in 0..12 {
            pace.later(long);
        }
        assert!(pace.wait(long) > short);
        assert!(pace.wait(short) <= short);
        pace.later(short);
        assert!(pace.wait(long) <= short);
    }
}
