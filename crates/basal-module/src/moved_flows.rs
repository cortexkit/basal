//! Brings the flows of an agent that moved here back to work. The worker submits
//! each flow that the agent wrote as if the agent had installed it, and lets each
//! instance of a template go on with the version that this computer has.
//!
//! The engine wakes the worker after it has checked which moved flows are
//! approved already. Both ways ask other modules, so they can't run on the
//! engine's own loop. The store says what is still to do (see
//! [`basal_core::agent_move::waiting`]), so a stop at any point loses nothing: the
//! next start looks at every waiting flow again. A change of the daemon's list of
//! modules wakes the worker too, because it may be prefrontal's update, after
//! which prefrontal can read the message about an arrival.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use basal_core::agent_move::waiting::{CANT_RUN_HERE, Due, NOT_READY, Reason, Waiting};
use basal_core::cards::FilingOrigin;
use basal_core::install_policy::PolicyIntake;
use basal_core::{InstallError, InstallRequest, card_render};
use basal_host::consent::InstallKind;
use basal_host::guarded;
use basal_host::install_settings::EntorhinalWorkspaceAuthority;
use basal_proto::util::lock;

use super::{InstallFiler, OpError};
use crate::ops::FlowFilingRequester;

const RETRY_MIN: Duration = Duration::from_millis(250);
/// A person who installs a missing program waits this long at most. Each try of
/// a flow with keys can leave a request at the vault, so it isn't shorter.
const RETRY_MAX: Duration = Duration::from_secs(60 * 60);
/// How long a flow waits for approval settings that can't be read. Then it goes
/// on without them, which asks the person, as an install by the agent does.
const SETTINGS_WAIT: Duration = Duration::from_secs(5 * 60);
/// How long the message about an arrival is held back while an automation of it
/// waits for something other than a card, which often appears within minutes, or
/// while prefrontal, which may be starting too, can't read the message. It is
/// longer than the wait for the approval settings and the pause between two tries
/// that can follow it.
const TELL_WAIT: Duration = Duration::from_secs(10 * 60);

/// The longest pause between two looks while an agent hasn't been told about an
/// arrival, because prefrontal can't read the message.
const UNTOLD_MAX: Duration = Duration::from_secs(60 * 60);

struct Retry {
    at: Instant,
    delay: Duration,
}

pub(crate) struct Worker {
    wake: Option<mpsc::SyncSender<()>>,
    thread: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl Worker {
    pub(crate) fn start(filer: Arc<InstallFiler>) -> Self {
        let (wake, receiver) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let panicked = filer.fatal.on_panic();
        let thread = guarded::spawn("moved-flows", panicked, move || {
            let mut looks = Looks::new(TELL_WAIT);
            while !stopped.load(Ordering::Acquire) {
                match looks.pass(&filer, &stopped) {
                    Some(at) => {
                        match receiver.recv_timeout(at.saturating_duration_since(Instant::now())) {
                            Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) => {}
                            Err(mpsc::RecvTimeoutError::Disconnected) => return,
                        }
                    }
                    None if receiver.recv().is_err() => return,
                    None => {}
                }
            }
        })
        .expect("failed to spawn thread");
        Self {
            wake: Some(wake),
            thread: Some(thread),
            stop,
        }
    }

    pub(crate) fn sender(&self) -> Option<mpsc::SyncSender<()>> {
        self.wake.clone()
    }

    #[cfg(test)]
    pub(crate) fn wake(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.try_send(());
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(wake) = self.wake.take() {
            let _ = wake.try_send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// What the worker remembers between its passes.
pub(crate) struct Looks {
    retries: BTreeMap<String, Retry>,
    /// Since when the approval settings can't be read.
    settings_missing: Option<Instant>,
    /// Since when a message about an arrival is held back, by its agent and id.
    /// A start begins the wait anew: it looks at every flow again, and other
    /// modules may be starting as well.
    held_back: BTreeMap<(String, String), Instant>,
    /// [`TELL_WAIT`], except in tests.
    tell_wait: Duration,
}

impl Looks {
    pub(crate) fn new(tell_wait: Duration) -> Self {
        Self {
            retries: BTreeMap::new(),
            settings_missing: None,
            held_back: BTreeMap::new(),
            tell_wait,
        }
    }

    /// Looks at every flow that is due, tells the agents what still waits, and
    /// returns when there is something to do again.
    pub(crate) fn pass(&mut self, filer: &InstallFiler, stopped: &AtomicBool) -> Option<Instant> {
        let waiting = match filer.rt.waiting_after_move() {
            Ok(waiting) => waiting,
            Err(error) => {
                // A storage failure ends the process.
                filer.core_error(error);
                return Some(Instant::now() + RETRY_MAX);
            }
        };
        self.retries.retain(|flow, _| {
            waiting
                .iter()
                .any(|moved| moved.flow_id == *flow && moved.due != Due::Never)
        });
        for moved in waiting {
            if stopped.load(Ordering::Acquire) {
                return None;
            }
            let last = self.retries.get(&moved.flow_id);
            let delay = match (moved.due, last) {
                (Due::Never, _) => continue,
                (Due::Later, Some(last)) if last.at > Instant::now() => continue,
                (Due::Later, Some(last)) => (last.delay * 2).min(RETRY_MAX),
                (Due::Now, _) | (Due::Later, None) => RETRY_MIN,
            };
            let patient = self.waits_for_settings(filer);
            if filer.look_at_moved(&moved, patient) {
                let at = Instant::now() + delay;
                self.retries.insert(moved.flow_id, Retry { at, delay });
            } else {
                self.retries.remove(&moved.flow_id);
            }
        }
        let told = match self.tell(filer) {
            Ok(next) => next,
            Err(error) => {
                filer.core_error(error);
                Some(Instant::now() + RETRY_MAX)
            }
        };
        self.retries
            .values()
            .map(|retry| retry.at)
            .chain(told)
            .min()
    }

    /// Sends one message about each arrival of which every flow has been looked at
    /// and at least one still waits. Returns when to look again at those that are
    /// held back.
    fn tell(&mut self, filer: &InstallFiler) -> basal_core::Result<Option<Instant>> {
        let arrivals = filer.rt.untold_arrivals()?;
        self.held_back.retain(|(agent, id), _| {
            arrivals
                .iter()
                .any(|arrival| arrival.agent == *agent && arrival.id == *id)
        });
        let mut next = None;
        for arrival in arrivals {
            let readable = filer.rt.reads_owner_cards();
            if !readable || arrival.may_go_on_soon() {
                let since = *self
                    .held_back
                    .entry((arrival.agent.clone(), arrival.id.clone()))
                    .or_insert_with(Instant::now);
                let until = since + self.tell_wait;
                if Instant::now() < until {
                    next = Some(next.map_or(until, |next: Instant| next.min(until)));
                    continue;
                }
            }
            // As long as nobody can read about the arrival, a start and each
            // change of the daemon's list of modules lead here again. A wake can
            // come before the shared copy of that list has the change, so the
            // pause until the next look has an end of its own.
            if let Some(left) = filer.rt.tell_of_arrival(&arrival, readable)? {
                let until = Instant::now() + Duration::from_millis(left).min(UNTOLD_MAX);
                next = Some(next.map_or(until, |next: Instant| next.min(until)));
            }
        }
        Ok(next)
    }

    fn waits_for_settings(&mut self, filer: &InstallFiler) -> bool {
        if lock(&filer.install_settings).read().is_some() {
            self.settings_missing = None;
            return false;
        }
        self.settings_missing
            .get_or_insert_with(Instant::now)
            .elapsed()
            < SETTINGS_WAIT
    }
}

impl InstallFiler {
    /// Does what Basal can for `moved` and stores why it still waits. Returns
    /// whether another try could help.
    fn look_at_moved(&self, moved: &Waiting, wait_for_settings: bool) -> bool {
        match self.rt.begin_look(moved) {
            Ok(true) => {}
            // The engine checks the flow first and wakes the worker again.
            Ok(false) => return false,
            Err(error) => {
                self.core_error(error);
                return true;
            }
        }
        let outcome = if moved.package.is_some() {
            self.rt
                .resume_moved_instance(moved)
                .map_err(|error| self.core_error(error))
        } else {
            self.submit_moved_flow(moved, wait_for_settings)
        };
        let reason = match outcome {
            Ok(None) => {
                return self
                    .rt
                    .end_look_without_result(moved)
                    .unwrap_or_else(|error| {
                        self.core_error(error);
                        true
                    });
            }
            Ok(Some(reason)) => reason,
            Err(error) => refusal_reason(error),
        };
        if let Err(error) = self.rt.end_look(moved, &reason) {
            self.core_error(error);
        }
        true
    }

    /// Submits the stored code of a flow that `moved` here as an install by the
    /// agent that owns it: the same checks, approval settings and card. Returns
    /// why nobody could be asked yet, or `None` if the approval or the card is
    /// under way.
    fn submit_moved_flow(
        &self,
        moved: &Waiting,
        wait_for_settings: bool,
    ) -> Result<Option<Reason>, OpError> {
        let not_ready = |what: &str| Ok(Some(Reason::new(NOT_READY, Some(what.to_owned()))));
        let settings = lock(&self.install_settings).read();
        if settings.is_none() && wait_for_settings {
            // A card now could ask about what the settings allow.
            return not_ready("approval_settings_unavailable");
        }
        let names = self.recipient_names(&moved.flow_id, moved.version, Some(&moved.agent))?;
        // One submission at a time, so that an install of the same flow by its
        // agent and this one can't both file a card.
        let _filing = lock(&self.serial);
        if !self
            .rt
            .still_to_ask(moved)
            .map_err(|error| self.core_error(error))?
        {
            return Ok(None);
        }
        let Some((script, text)) = self
            .rt
            .moved_code(moved)
            .map_err(|error| self.core_error(error))?
        else {
            return Ok(None);
        };
        let manifest = match self.rt.parse_install_manifest(&script, &text) {
            Ok(manifest) => manifest,
            Err(error) => return self.not_installed(error),
        };
        let policy = PolicyIntake::read(
            &manifest,
            &moved.agent,
            settings,
            &EntorhinalWorkspaceAuthority(self.transport.clone()),
        );
        if policy.workspace_unread() {
            return not_ready("workspace_unavailable");
        }
        let name = self.agent_name(&moved.agent)?;
        let request = InstallRequest {
            script,
            manifest: text,
            author: moved.agent.clone(),
            loop_override: false,
        };
        let (installed, facts) = match self.rt.recheck_moved_install(&request, &policy) {
            Ok(outcome) => outcome,
            Err(error) => return self.not_installed(error),
        };
        let author = card_render::Author::Moved {
            agent_id: &moved.agent,
            name: &name,
        };
        let filing = self.prepare_flow_filing(
            FlowFilingRequester {
                author,
                origin: FilingOrigin::Basal,
            },
            &manifest,
            &request,
            &installed,
            facts,
            &names,
        )?;
        self.finish_filing(
            InstallKind::Flow,
            &installed.flow_id,
            installed.version,
            &installed.code_hash,
            installed.new,
            filing,
        )?;
        Ok(None)
    }

    fn not_installed(&self, error: InstallError) -> Result<Option<Reason>, OpError> {
        if let InstallError::OpCatalogUnavailable {
            module,
            module_missing: true,
            ..
        } = error
        {
            let name = self
                .catalog
                .module_display_name(&module)
                .unwrap_or_else(|| module.clone());
            let mut reason = Reason::without_module(name);
            reason.module_id = Some(module);
            return Ok(Some(reason));
        }
        let unread = matches!(
            error,
            InstallError::OpCatalogUnavailable { .. }
                | InstallError::ToolContractUnreadable { .. }
                | InstallError::WorkspaceRegistryUnavailable(_)
        );
        let error = self.install_error(error);
        if unread {
            return Ok(Some(Reason::new(NOT_READY, Some(error.code))));
        }
        Err(error)
    }
}

/// Why a flow waits after `error` ended a look at it.
fn refusal_reason(error: OpError) -> Reason {
    let again = error
        .detail
        .as_ref()
        .is_some_and(|detail| detail["retryable"] == true);
    if again || matches!(error.code.as_str(), "store_failure" | "internal") {
        return Reason::new(NOT_READY, Some(error.code));
    }
    Reason::new(CANT_RUN_HERE, Some(without_rule_name(&error.message)))
}

/// `message` without the name of the broken rule that some refusals end with,
/// like "… does not exist (MissingRoot).". Only authors look for that name.
fn without_rule_name(message: &str) -> String {
    let text = message.trim_end_matches('.');
    match text
        .strip_suffix(')')
        .and_then(|text| text.rsplit_once(" ("))
    {
        Some((text, name)) if name.chars().all(char::is_alphanumeric) => text.to_owned(),
        _ => text.to_owned(),
    }
}
