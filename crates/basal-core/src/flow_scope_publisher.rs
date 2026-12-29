//! Persist the authority set before changing the daemon, then install only current replies.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use basal_host::{
    flow_scope::{HeadScope, ScopeSession, registered},
    target_scope::TargetScope,
    transport::{Transport, WireError},
};
use rusqlite::{Connection, OptionalExtension, params};
use subc_protocol::error_codes::SCOPE_EPOCH_REGRESSED;
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult};

use super::source::{self, Candidate, ScopeAgent};
use crate::change_bell::Rung;
use crate::{CoreError, Result, Runtime};

const BASELINE_ATTEMPTS: u8 = 3;
// Surface sustained contention, not a single pass interrupted by normal store writes.
const BUSY_ISSUE_THRESHOLD: u8 = 3;
// The wait before another try when there is no full result yet, though nothing
// failed: the inputs kept changing, or an announced catalog isn't readable yet.
const SHORT_RETRY: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ScopeIssue {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    pub message: String,
}

#[derive(Default)]
pub(crate) struct ScopeProgress {
    pub connection: Option<u64>,
    pub issues: Vec<ScopeIssue>,
    pub target_issues: BTreeMap<(String, u32, String), (i64, ScopeIssue)>,
    transport: Option<std::sync::Weak<dyn Transport>>,
}

type TargetPins = BTreeMap<(String, String), Option<TargetScope>>;

#[derive(Default)]
pub struct ScopePublisher {
    connection: Option<u64>,
    published: BTreeMap<String, Published>,
    busy_passes: u8,
    /// When the earliest record of the last read ends by itself.
    next_expiry: Option<i64>,
    /// What the last pass took from the daemon; `None` if it got none.
    daemon: Option<DaemonInputs>,
    /// The last answer of the agent registry about authors.
    authors: Option<Authors>,
    /// The last pass read all its inputs and sent what it had to.
    settled: bool,
    /// Only the limit of the last sleep ran out: the coming pass is there in
    /// case something was missed, and nothing says that anything changed.
    unprompted: bool,
}

/// The registry answers with the whole list of agents, however few are asked
/// for. A pass that nothing asked for uses the last answer until it is this old.
const AUTHORS_MAX_AGE_MS: i64 = 5 * 60 * 1000;

struct Authors {
    read_at: i64,
    /// The agent each author names, if the registry has one.
    agents: BTreeMap<String, Option<String>>,
}

struct DaemonInputs {
    connection: u64,
    generation: u64,
    /// The modules a record may name as a target.
    modules: BTreeSet<String>,
}

/// How an announcement of the daemon compares with the last pass.
enum Announced {
    Changed,
    Unchanged,
    /// The transport announces a catalog before it shares its copy, so the
    /// copy may still be the one the last pass used.
    NotYetReadable,
}

struct Published {
    record: ScopeRecord,
    route: String,
    source: Candidate,
}

struct Head {
    source: Candidate,
    record: ScopeRecord,
}

struct Plan {
    heads: Vec<Head>,
    ends: Vec<ScopeEnd>,
    issues: Vec<(ScopeIssue, bool)>,
}

enum Attempt<T> {
    Stable(T),
    InputsChanged(&'static str),
}

enum PassFailure {
    InputsBusy(ScopeIssue),
    Issue(ScopeIssue),
}

#[derive(PartialEq, Eq)]
struct StoreStamp(u64, i64);

impl StoreStamp {
    fn read(conn: &Connection) -> rusqlite::Result<Self> {
        // SQLite's data_version detects other connections; total_changes
        // covers writes on the connection that reads the candidates.
        Ok(Self(
            conn.total_changes(),
            conn.pragma_query_value(None, "data_version", |row| row.get(0))?,
        ))
    }
}

/// Takes the number of a new access record. The daemon remembers the highest
/// number of each record for as long as it runs and refuses a lower one. With
/// the time of day as `floor`, numbers go on rising after an older copy of
/// this store, with an older counter, was put back.
pub(super) fn epoch(conn: &Connection, floor: i64) -> Result<u64> {
    Ok(conn.query_row(
        "UPDATE meta SET value=MAX(CAST(value AS INTEGER)+1,?1) WHERE key='flow_scope_epoch' RETURNING CAST(value AS INTEGER)",
        [floor], |row| crate::store::read_unsigned(row, 0),
    )?)
}

/// Opens a flow's own access record under a new number.
fn open_head(tx: &Connection, reference: &str, source: &Candidate, floor: i64) -> Result<u64> {
    let epoch = epoch(tx, floor)?;
    tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation) VALUES(?1,?2,?3,?4,?5,?6)",
        params![reference,crate::store::sqlite_integer(epoch)?,source.flow,source.version,source.install,crate::store::sqlite_integer(source.incarnation)?])?;
    Ok(epoch)
}

fn scope_issue(
    code: &str,
    message: impl Into<String>,
    candidate: Option<&Candidate>,
) -> ScopeIssue {
    ScopeIssue {
        code: code.into(),
        message: message.into(),
        flow_id: candidate.map(|c| c.flow.clone()),
        version: candidate.map(|c| c.version),
    }
}

/// How far to go on after the daemon refused a number as too low. The time of
/// day is already the floor, so the daemon's number is from a time when the
/// clock was ahead. A year is more than such a clock is off, and leaves room
/// for many thousand refusals below 2^53, the limit for numbers in JSON.
const SKIP_AHEAD_MS: i64 = 366 * 24 * 60 * 60 * 1000;

fn publication_error(error: WireError, fallback: &str) -> ScopeIssue {
    scope_issue(
        error.refusal_code().unwrap_or(fallback),
        format!("{error:?}"),
        None,
    )
}

impl Runtime {
    pub fn start_flow_scope_authority(&self, transport: &Arc<dyn Transport>) {
        self.shared
            .flow_scope_enabled
            .store(true, std::sync::atomic::Ordering::Release);
        self.set_scope_issues(vec![scope_issue(
            "scope_sync_pending",
            "The first full scope sync has not been accepted.",
            None,
        )]);
        let shared = Arc::downgrade(&self.shared);
        let config = self.config.clone();
        let wire = Arc::downgrade(transport);
        self.shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .transport = Some(wire.clone());
        transport.set_target_authorizer(Arc::new(move |request, call, session, pin| {
            let shared = shared
                .upgrade()
                .ok_or_else(|| WireError::NeverSent("flow store closed".into()))?;
            let wire = wire
                .upgrade()
                .ok_or_else(|| WireError::NeverSent("flow transport closed".into()))?;
            Runtime {
                shared,
                config: config.clone(),
            }
            .authorize_target(wire.as_ref(), request, call, session, pin)
        }));
    }

    /// Asks the access publisher for a full pass, for example because a run was
    /// refused for want of a record. After a failed pass it does nothing: the
    /// publisher tries again by itself, and a waiting run must not make it try
    /// more often.
    pub(crate) fn request_flow_scope_pass(&self) {
        let backing_off = &self.shared.flow_scope_backing_off;
        if !backing_off.load(std::sync::atomic::Ordering::Acquire) {
            self.store().overview_changes().scope.ring();
        }
    }

    fn set_scope_issues(&self, issues: Vec<ScopeIssue>) {
        self.shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .issues = issues;
    }

    pub fn flow_scope_issues(&self) -> Vec<ScopeIssue> {
        let progress = self
            .shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut issues: Vec<_> = progress
            .issues
            .iter()
            .chain(progress.target_issues.values().map(|(_, issue)| issue))
            .cloned()
            .collect();
        let transport = progress
            .transport
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        drop(progress);
        if issues.is_empty()
            && transport.is_some_and(|transport| {
                !transport
                    .flow_scope_session()
                    .is_some_and(|session| session.synced)
            })
        {
            issues.push(scope_issue(
                "scope_sync_pending",
                "The first full scope sync has not been accepted.",
                None,
            ));
        }
        issues
    }
}

impl ScopePublisher {
    #[cfg(test)]
    pub(crate) fn next_expiry_for_test(&self) -> Option<i64> {
        self.next_expiry
    }

    /// Makes one full pass. Returns whether to use the long retry interval
    /// before the next one.
    pub fn reconcile(&mut self, rt: &Runtime, transport: &dyn Transport) -> bool {
        // Forget what rang before the first read. Changes from here on ring
        // again, and the next sleep ends at once.
        rt.store().overview_changes().scope.take();
        #[cfg(any(test, feature = "test-support"))]
        rt.shared
            .flow_scope_passes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // A pass that fails before its reads has only its retry to wait for.
        self.daemon = None;
        self.next_expiry = None;
        let retry = self.settled_pass(rt, transport);
        self.unprompted = false;
        rt.shared
            .flow_scope_backing_off
            .store(retry, std::sync::atomic::Ordering::Release);
        retry
    }

    /// Sleeps until another full pass is needed: an input changed, the
    /// earliest expiry came, somebody asked, or `limit` ran out. Returns
    /// early when `stopped` is true; `ChangeBell::nudge` makes it look.
    pub fn sleep(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
        limit: Duration,
        stopped: impl Fn() -> bool,
    ) {
        let bell = &rt.store().overview_changes().scope;
        let limit = if self.busy_passes > 0 {
            limit.min(SHORT_RETRY)
        } else {
            limit
        };
        let until = Instant::now() + limit;
        let mut recheck: Option<Instant> = None;
        loop {
            let expiry = self.next_expiry;
            let left = || {
                let mut left = until.saturating_duration_since(Instant::now());
                if let Some(at) = expiry {
                    let ms = at.saturating_sub(rt.config.clock.now_ms()).max(0);
                    left = left.min(Duration::from_millis(ms as u64));
                }
                left
            };
            let rung = bell.sleep(
                || {
                    let left = left();
                    Some(recheck.map_or(left, |at| {
                        left.min(at.saturating_duration_since(Instant::now()))
                    }))
                },
                &stopped,
            );
            if rung.changed || stopped() || left().is_zero() {
                self.unprompted = self.settled
                    && rung == Rung::default()
                    && expiry.is_none_or(|at| at > rt.config.clock.now_ms());
                return;
            }
            match self.compare(transport) {
                Announced::Changed => return,
                Announced::Unchanged => recheck = None,
                // Look once more. If the copy is the same then, the
                // announcement was about this copy.
                Announced::NotYetReadable => {
                    recheck = rung.daemon.then(|| Instant::now() + SHORT_RETRY);
                }
            }
        }
    }

    /// Compares the daemon's connection and catalog with those of the last
    /// pass, without reading the store or asking another module.
    fn compare(&mut self, transport: &dyn Transport) -> Announced {
        let Some(seen) = &mut self.daemon else {
            return Announced::Changed;
        };
        if !transport
            .flow_scope_session()
            .is_some_and(|session| session.synced && session.connection == seen.connection)
        {
            return Announced::Changed;
        }
        let Some(catalog) = transport.cached_catalog_snapshot() else {
            return Announced::Changed;
        };
        if source::target_providers(&catalog) != seen.modules {
            return Announced::Changed;
        }
        if catalog.generation == seen.generation {
            return Announced::NotYetReadable;
        }
        seen.generation = catalog.generation;
        Announced::Unchanged
    }

    fn settled_pass(&mut self, rt: &Runtime, transport: &dyn Transport) -> bool {
        let result = self.pass(rt, transport);
        self.settled = result.is_ok();
        match result {
            Ok(issues) => {
                self.busy_passes = 0;
                let retry = !issues.is_empty();
                rt.set_scope_issues(
                    issues
                        .into_iter()
                        .filter_map(|(issue, needed)| needed.then_some(issue))
                        .collect(),
                );
                retry
            }
            Err(PassFailure::InputsBusy(issue)) => {
                self.busy_passes = self.busy_passes.saturating_add(1);
                if self.busy_passes == BUSY_ISSUE_THRESHOLD {
                    tracing::warn!(code=%issue.code, message=%issue.message, "flow scope publication repeatedly deferred");
                    rt.set_scope_issues(vec![issue]);
                } else {
                    tracing::debug!(code=%issue.code, message=%issue.message, "flow scope publication deferred");
                }
                false
            }
            Err(PassFailure::Issue(issue)) => {
                self.busy_passes = 0;
                tracing::warn!(code=%issue.code, message=%issue.message, "flow scope publication deferred");
                rt.set_scope_issues(vec![issue]);
                true
            }
        }
    }

    fn pass(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
    ) -> std::result::Result<Vec<(ScopeIssue, bool)>, PassFailure> {
        for attempt in 1..=BASELINE_ATTEMPTS {
            match self.try_pass(rt, transport).map_err(PassFailure::Issue)? {
                Attempt::Stable(issues) => return Ok(issues),
                Attempt::InputsChanged(input) => {
                    self.unprompted = false;
                    tracing::debug!(
                        attempt,
                        input,
                        "Basal flow-scope inputs changed during baseline read"
                    );
                }
            }
        }
        Err(PassFailure::InputsBusy(scope_issue(
            "scope_inputs_busy",
            "Basal flow-scope inputs kept changing while preparing publication.",
            None,
        )))
    }

    fn try_pass(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
    ) -> std::result::Result<Attempt<Vec<(ScopeIssue, bool)>>, ScopeIssue> {
        let session = transport.flow_scope_session().ok_or_else(|| {
            scope_issue(
                "scope_sync_pending",
                "No flow scope control connection is attached.",
                None,
            )
        })?;
        let now = rt.config.clock.now_ms();
        let new_session = self.connection != Some(session.connection);
        let (stored, stamp, next_expiry) = rt
            .store()
            .read(|conn| {
                let stamp = if session.synced && !new_session {
                    StoreStamp::read(conn).ok()
                } else {
                    None
                };
                Ok((source::all(conn, now)?, stamp, next_expiry(conn, now)?))
            })
            .map_err(store_unavailable)?;
        self.next_expiry = next_expiry;
        let catalog_error = |error| publication_error(error, "scope_catalog_unavailable");
        let catalog = transport.catalog_snapshot().map_err(catalog_error)?;
        let catalog = if session.synced {
            catalog
        } else {
            transport
                .refresh_catalog_snapshot(&catalog)
                .transpose()
                .map_err(catalog_error)?
                .unwrap_or(catalog)
        };
        self.daemon = Some(DaemonInputs {
            connection: session.connection,
            generation: catalog.generation,
            modules: source::target_providers(&catalog),
        });
        // An author is not treated as an agent unless the registry resolves
        // it. Workspace and global scopes never inherit the author's authority,
        // and an instance already names its agent, so only the authors of other
        // records are looked up.
        let inputs = stored
            .iter()
            .map(|candidate| candidate.scope_inputs().map(|inputs| (candidate, inputs)))
            .collect::<Result<Vec<_>>>()
            .map_err(store_unavailable)?;
        let authors = inputs
            .iter()
            .filter(|(_, inputs)| inputs.targets.is_ok())
            .filter_map(|(_, inputs)| match inputs.agent {
                ScopeAgent::Author(author) => Some(author),
                ScopeAgent::None | ScopeAgent::Instance(_) => None,
            })
            .collect::<BTreeSet<_>>();
        let same_connection = session.synced && !new_session;
        let agents = self.resolve_authors(rt, &authors, now, same_connection)?;
        let mut heads = Vec::new();
        let mut issues = Vec::new();
        for (candidate, inputs) in inputs {
            let mut targets = match inputs.targets {
                Ok(targets) => targets,
                Err(WireError::Refused { code, message })
                    if matches!(
                        code.as_str(),
                        "flow_scope_param_invalid" | "flow_scope_too_many_targets"
                    ) =>
                {
                    issues.push((
                        scope_issue(&code, message, Some(candidate)),
                        candidate.required,
                    ));
                    continue;
                }
                Err(error) => return Err(publication_error(error, "scope_manifest_unavailable")),
            };
            targets.insert("striatum".into());
            let agent = inputs
                .agent
                .resolve(|owner| {
                    Ok::<_, std::convert::Infallible>(agents.get(owner).cloned().flatten())
                })
                .unwrap_or_else(|never| match never {});
            heads.push((
                candidate.clone(),
                HeadScope {
                    flow: candidate.flow.clone(),
                    version: candidate.version,
                    code_hash: crate::ids::hex(&candidate.hash),
                    install_id: candidate.install.clone(),
                    agent,
                    targets: source::eligible_targets(targets, &catalog),
                },
            ));
        }
        let quiet_session = stamp.filter(|_| {
            issues.is_empty()
                && self.matches_published(&heads)
                && transport
                    .flow_scope_session()
                    .is_some_and(|s| s.synced && s.connection == session.connection)
        });
        let mut progress = rt
            .shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(stamp) = quiet_session {
            let current_now = rt.config.clock.now_ms();
            let still_quiet = rt.store().read(|conn| {
                self.can_skip(
                    conn,
                    stamp,
                    &heads,
                    now,
                    current_now,
                    rt.store().lease_epoch(),
                )
            });
            if matches!(still_quiet, Ok(true)) {
                retain_target_issues(&mut progress, &stored, current_now);
                return Ok(Attempt::Stable(issues));
            }
        }
        // Snapshot transport pins outside the writer. Calls that have already
        // selected a lease retain its exact identity in their dispatch state.
        let pins = if same_connection {
            let keys = basal_proto::util::lock(&rt.shared.scope_dispatches)
                .active
                .iter()
                .filter(|(_, active)| {
                    active.connection == session.connection && active.target_lease.is_none()
                })
                .filter_map(|((run, _), active)| Some((run.clone(), active.target.clone()?)))
                .collect::<BTreeSet<_>>();
            keys.into_iter()
                .map(|(run, agent)| {
                    let pin = transport.retained_target_pin(session, &run, &agent, now);
                    ((run, agent), pin)
                })
                .collect()
        } else {
            TargetPins::new()
        };
        let attempt = rt
            .store()
            .write(|tx| {
                // At the same `now`, membership captures eligibility. For each row, the
                // plan uses its identity, lifecycle flags, and the agent and target inputs
                // (including target errors), not the rest of the manifest or bindings.
                // Recheck those inputs without reading the catalog or registry under the writer.
                let current = source::all(tx, now)?;
                if current.len() != stored.len() {
                    return Ok(Attempt::InputsChanged("candidate_set"));
                }
                for (before, after) in stored.iter().zip(&current) {
                    if let Some(input) = before.changed_scope_input(after) {
                        return Ok(Attempt::InputsChanged(input));
                    }
                }
                let keep = if same_connection {
                    let checked_at = rt.config.clock.now_ms();
                    let Some(keep) =
                        self.keep_waiting_dispatches(rt, tx, checked_at, session, &pins)?
                    else {
                        return Ok(Attempt::InputsChanged("target_dispatch"));
                    };
                    keep
                } else {
                    BTreeSet::new()
                };
                plan(tx, now, new_session, heads, issues, &keep).map(Attempt::Stable)
            })
            .map_err(store_unavailable)?;
        let mut plan = match attempt {
            Attempt::Stable(plan) => plan,
            Attempt::InputsChanged(input) => return Ok(Attempt::InputsChanged(input)),
        };
        if new_session {
            self.connection = Some(session.connection);
            self.published.clear();
            progress.target_issues.clear();
            basal_proto::util::lock(&rt.shared.scope_dispatches).connection = None;
        }
        retain_target_issues(&mut progress, &stored, now);
        progress.connection = Some(session.connection);
        drop(progress);
        self.send(rt, transport, session, &mut plan)?;
        Ok(Attempt::Stable(plan.issues))
    }

    fn keep_waiting_dispatches(
        &self,
        rt: &Runtime,
        conn: &Connection,
        now: i64,
        session: ScopeSession,
        pins: &TargetPins,
    ) -> Result<Option<BTreeSet<(String, u64)>>> {
        let mut dispatches = basal_proto::util::lock(&rt.shared.scope_dispatches);
        let mut keep = BTreeSet::new();
        for ((run, _), active) in dispatches
            .active
            .iter_mut()
            .filter(|(_, a)| a.connection == session.connection)
        {
            let source = &active.candidate;
            if !crate::standing::pin_catalog_wait(conn, &source.flow, source.version)?
                || !source::one(
                    conn,
                    now,
                    &source.flow,
                    source.version,
                    source.catalog_install(),
                )?
                .is_some_and(|current| source.same_identity(&current))
            {
                continue;
            }
            if let Some(agent) = &active.target {
                let lease = if let Some((reference, epoch)) = &active.target_lease {
                    Some((reference.as_str(), *epoch, None))
                } else {
                    // A dispatch registered after the snapshot needs one of
                    // its own before any session can be ended by this pass.
                    let Some(pin) = pins.get(&(run.clone(), agent.clone())) else {
                        return Ok(None);
                    };
                    pin.as_ref()
                        .map(|pin| (pin.scope_ref.as_str(), pin.epoch, Some(pin.expires_at_ms)))
                };
                if let Some((reference, epoch, expiry)) = lease
                    && conn
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM flow_scope_sessions
                           WHERE ref=?1 AND epoch=?2 AND flow_id=?3 AND version=?4
                             AND install_id=?5 AND incarnation=?6 AND agent_id=?7
                             AND ended_at_ms IS NULL AND expires_at_ms>?8
                             AND (?9 IS NULL OR expires_at_ms=?9))",
                        )?
                        .query_row(
                            params![
                                reference,
                                crate::store::sqlite_integer(epoch)?,
                                source.flow,
                                source.version,
                                source.install,
                                crate::store::sqlite_integer(source.incarnation)?,
                                agent,
                                now,
                                expiry
                            ],
                            |row| row.get::<_, bool>(0),
                        )?
                {
                    keep.insert((reference.to_owned(), epoch));
                }
            } else {
                for (reference, published) in &self.published {
                    if source.same_identity(&published.source) {
                        keep.insert((reference.clone(), published.record.scope_epoch));
                    }
                }
            }
            active.retained = true;
        }
        Ok(Some(keep))
    }

    /// Which agent each of these authors names, if any. Asks the registry,
    /// except in a pass that only the fallback timer started: that one uses the
    /// last answer while it is recent.
    fn resolve_authors(
        &mut self,
        rt: &Runtime,
        authors: &BTreeSet<&str>,
        now: i64,
        same_connection: bool,
    ) -> std::result::Result<BTreeMap<String, Option<String>>, ScopeIssue> {
        if authors.is_empty() {
            return Ok(BTreeMap::new());
        }
        if self.unprompted
            && same_connection
            && let Some(held) = &self.authors
            && (0..AUTHORS_MAX_AGE_MS).contains(&now.saturating_sub(held.read_at))
            && authors
                .iter()
                .all(|author| held.agents.contains_key(*author))
        {
            return Ok(held.agents.clone());
        }
        let names = authors.iter().copied().collect::<Vec<_>>();
        let agents = rt
            .catalog()
            .resolve_agents(&names)
            .map_err(|error| publication_error(error, "scope_agent_registry_unavailable"))?;
        if names.len() != agents.len() {
            return Err(scope_issue(
                "scope_agent_registry_unavailable",
                "Agent registry returned an incomplete baseline.",
                None,
            ));
        }
        let agents = names
            .into_iter()
            .map(str::to_owned)
            .zip(agents)
            .collect::<BTreeMap<_, _>>();
        self.authors = Some(Authors {
            read_at: now,
            agents: agents.clone(),
        });
        Ok(agents)
    }

    fn matches_published(&self, heads: &[(Candidate, HeadScope)]) -> bool {
        self.published.len() == heads.len()
            && heads.iter().all(|(source, head)| {
                let reference = head_reference(source, head);
                self.published.get(&reference).is_some_and(|current| {
                    current.record == head.record(reference, current.record.scope_epoch)
                })
            })
    }

    fn can_skip(
        &self,
        conn: &Connection,
        stamp: StoreStamp,
        heads: &[(Candidate, HeadScope)],
        then: i64,
        now: i64,
        lease: u64,
    ) -> Result<bool> {
        // This path can only skip a pass. An uncertain read or any scope
        // change still takes the fenced writer path and rechecks candidates.
        if now < then || StoreStamp::read(conn)? != stamp {
            return Ok(false);
        }
        let due: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM flow_scope_sessions WHERE ended_at_ms IS NOT NULL AND end_sent=0)
               OR EXISTS(SELECT 1 FROM template_instances WHERE expires_at > ?1 AND expires_at <= ?2)",
            params![then, now],
            |row| row.get(0),
        )?;
        if due {
            return Ok(false);
        }

        let mut active_heads = 0;
        for (reference, epoch, install, incarnation, expiry) in active_sessions(conn)? {
            if let Some(expiry) = expiry {
                if expiry <= now
                    || !heads.iter().any(|(source, _)| {
                        source.approved
                            && source.install == install
                            && source.incarnation == incarnation
                    })
                {
                    return Ok(false);
                }
            } else {
                active_heads += 1;
                if self
                    .published
                    .get(&reference)
                    .is_none_or(|head| head.record.scope_epoch != epoch)
                {
                    return Ok(false);
                }
            }
        }
        let fence: u64 =
            conn.query_row("SELECT epoch FROM cortexkit_fence WHERE id=0", [], |row| {
                crate::store::read_unsigned(row, 0)
            })?;
        Ok(active_heads == heads.len() && fence <= lease && StoreStamp::read(conn)? == stamp)
    }
}

fn retain_target_issues(progress: &mut ScopeProgress, stored: &[Candidate], now: i64) {
    progress
        .target_issues
        .retain(|(flow, version, _), (expiry, _)| {
            *expiry > now
                && stored.iter().any(|source| {
                    source.required && &source.flow == flow && &source.version == version
                })
        });
}

fn store_unavailable(error: CoreError) -> ScopeIssue {
    scope_issue("scope_store_unavailable", error.to_string(), None)
}

const ENDED_SESSION_MS: i64 = 24 * 60 * 60 * 1000;
pub(crate) const ENDED_SESSION_BATCH: usize = 1_000;

/// Deletes access records a day after they ended, once the daemon knows. Each
/// daemon connection and each target lease adds one, and a pass looks through
/// all of them. Nothing reads such a record again: a ref that becomes live
/// again takes a new epoch, from a counter stored apart from the records.
/// Returns whether a full batch was deleted, so that more may be left. The
/// publisher isn't told: a pass doesn't read the records deleted here.
pub(crate) fn trim_ended_sessions(store: &crate::Store, now: i64) -> Result<bool> {
    let deleted = store.write(|tx| {
        Ok(tx.execute(
            "DELETE FROM flow_scope_sessions WHERE (ref,epoch) IN (
                SELECT ref,epoch FROM flow_scope_sessions
                WHERE end_sent=1 AND ended_at_ms<=?1 LIMIT ?2)",
            params![
                now.saturating_sub(ENDED_SESSION_MS),
                ENDED_SESSION_BATCH as i64
            ],
        )?)
    })?;
    Ok(deleted == ENDED_SESSION_BATCH)
}

/// When the next instance or target lease ends by itself. A lease that starts
/// later rings the publisher's bell.
fn next_expiry(conn: &Connection, now: i64) -> Result<Option<i64>> {
    Ok(conn.query_row(
        "SELECT MIN(at) FROM (
            SELECT MIN(t.expires_at) AS at FROM template_instances t JOIN flows f USING(flow_id)
                WHERE f.removed=0 AND t.expires_at>?1 AND t.expires_at<>?2
            UNION ALL SELECT MIN(expires_at_ms) FROM flow_scope_sessions
                WHERE ended_at_ms IS NULL AND expires_at_ms>?1)",
        [now, crate::templates::NO_INSTANCE_END],
        |row| row.get(0),
    )?)
}

type ActiveSession = (String, u64, String, u64, Option<i64>);

fn head_reference(source: &Candidate, scope: &HeadScope) -> String {
    let reference = format!("{}/{}", scope.reference(), source.incarnation);
    // The ref already contains the install id. A catalog update that does
    // not widen permissions can reuse a grant, but every version still needs
    // its own daemon stamp for the admitted code hash and version.
    if source.catalog {
        format!("{reference}/v{}", source.version)
    } else {
        reference
    }
}

fn active_sessions(conn: &Connection) -> Result<Vec<ActiveSession>> {
    Ok(conn.prepare("SELECT ref,epoch,install_id,incarnation,expires_at_ms FROM flow_scope_sessions WHERE ended_at_ms IS NULL")?
        .query_map([], |row| Ok((row.get(0)?,crate::store::read_unsigned(row, 1)?,row.get(2)?, crate::store::read_unsigned(row, 3)?,row.get(4)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn plan(
    tx: &Connection,
    now: i64,
    new_session: bool,
    heads: Vec<(Candidate, HeadScope)>,
    issues: Vec<(ScopeIssue, bool)>,
    keep: &BTreeSet<(String, u64)>,
) -> Result<Plan> {
    if new_session {
        tx.execute(
            "UPDATE flow_scope_sessions SET ended_at_ms=?1 WHERE ended_at_ms IS NULL",
            [now],
        )?;
    }
    let heads = heads
        .into_iter()
        .map(|(source, scope)| {
            let reference = head_reference(&source, &scope);
            (reference, (source, scope))
        })
        .collect::<BTreeMap<_, _>>();
    let active = active_sessions(tx)?;
    let eligible_installs = heads
        .values()
        .filter(|(source, _)| source.approved)
        .map(|(source, _)| (source.install.as_str(), source.incarnation))
        .collect::<std::collections::BTreeSet<_>>();
    let mut retained = BTreeMap::new();
    for (reference, epoch, install, incarnation, expiry) in active {
        let in_flight = keep.contains(&(reference.clone(), epoch));
        let live = if let Some(expiry) = expiry {
            expiry > now
                && (in_flight || eligible_installs.contains(&(install.as_str(), incarnation)))
        } else {
            in_flight || heads.contains_key(&reference)
        };
        if live {
            retained.insert(reference, epoch);
        } else {
            tx.execute(
                "UPDATE flow_scope_sessions SET ended_at_ms=?3 WHERE ref=?1 AND epoch=?2",
                params![reference, crate::store::sqlite_integer(epoch)?, now],
            )?;
        }
    }
    let ends = tx.prepare("SELECT ref,epoch FROM flow_scope_sessions WHERE ended_at_ms IS NOT NULL AND end_sent=0 ORDER BY ref,epoch")?
        .query_map([], |r| Ok(ScopeEnd::new(r.get::<_,String>(0)?,crate::store::read_unsigned(r, 1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Only the most recent end of a ref can still be held on the daemon.
    let ends = ends
        .into_iter()
        .map(|end| (end.scope_ref.clone(), end))
        .collect::<BTreeMap<_, _>>();
    let mut desired = Vec::new();
    for (reference, (source, scope)) in heads {
        let epoch = match retained.get(&reference) {
            Some(epoch) => *epoch,
            None => open_head(tx, &reference, &source, now)?,
        };
        desired.push(Head {
            source,
            record: scope.record(reference, epoch),
        });
    }
    Ok(Plan {
        heads: desired,
        ends: ends.into_values().collect(),
        issues,
    })
}

impl ScopePublisher {
    fn send(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
        session: ScopeSession,
        plan: &mut Plan,
    ) -> std::result::Result<(), ScopeIssue> {
        // The plan's writer has ended. A Catalog cutover can make a proposed
        // head ineligible before we reach transport; an existing head kept
        // for an authorized dispatch is never in this publication list.
        plan.heads = rt
            .store()
            .read(|conn| {
                let mut heads = Vec::new();
                for head in std::mem::take(&mut plan.heads) {
                    if !crate::standing::pin_catalog_wait(
                        conn,
                        &head.source.flow,
                        head.source.version,
                    )? {
                        heads.push(head);
                    }
                }
                Ok(heads)
            })
            .map_err(store_unavailable)?;
        let records = plan
            .heads
            .iter()
            .filter(|head| {
                !session.synced
                    || (!plan
                        .ends
                        .iter()
                        .any(|end| end.scope_ref == head.record.scope_ref)
                        && self
                            .published
                            .get(&head.record.scope_ref)
                            .map(|p| &p.record)
                            != Some(&head.record))
            })
            .map(|head| head.record.clone())
            .collect::<Vec<_>>();
        if session.synced && records.is_empty() && plan.ends.is_empty() {
            return Ok(());
        }
        let results = transport
            .publish_flow_scopes(session, records, plan.ends.clone())
            .map_err(|error| publication_error(error, "scope_publish_failed"))?;
        // An accepted head can wake an activation as soon as its route is
        // configured. Make that connection available to dispatch first.
        let connection = transport
            .flow_scope_session()
            .filter(|s| s.synced && s.connection == session.connection)
            .map(|s| s.connection);
        basal_proto::util::lock(&rt.shared.scope_dispatches).connection = connection;
        if !plan.ends.is_empty() {
            rt.store().write(|tx| {
                for end in &plan.ends {
                    tx.execute("UPDATE flow_scope_sessions SET end_sent=1 WHERE ref=?1 AND epoch<=?2 AND ended_at_ms IS NOT NULL", params![end.scope_ref,crate::store::sqlite_integer(end.scope_epoch)?])?;
                }
                Ok(())
            }).map_err(store_unavailable)?;
        }
        for end in &plan.ends {
            if let Some(published) = self.published.remove(&end.scope_ref) {
                rt.configure_route(&published.route, None);
            }
        }
        let outdated = self.apply_results(rt, plan, results)?;
        if outdated.is_empty() {
            return Ok(());
        }
        // Send these again once, under higher numbers. If the daemon refuses
        // them again, the next pass comes after the usual delay.
        let records = renumber(rt, plan, &outdated).map_err(store_unavailable)?;
        let session = ScopeSession {
            synced: true,
            ..session
        };
        let results = transport
            .publish_flow_scopes(session, records, Vec::new())
            .map_err(|error| publication_error(error, "scope_publish_failed"))?;
        let refused = self.apply_results(rt, plan, results)?;
        plan.issues.extend(
            plan.heads
                .iter()
                .filter(|head| refused.contains(&head.record.scope_ref))
                .map(|head| {
                    let issue = scope_issue(
                        SCOPE_EPOCH_REGRESSED,
                        "The daemon still holds a higher number for this scope record.",
                        Some(&head.source),
                    );
                    (issue, head.source.required)
                }),
        );
        Ok(())
    }

    /// Installs the accepted records. Returns the refs of those that the
    /// daemon refused because it knows a higher number for them.
    fn apply_results(
        &mut self,
        rt: &Runtime,
        plan: &mut Plan,
        results: Vec<ScopeRecordResult>,
    ) -> std::result::Result<BTreeSet<String>, ScopeIssue> {
        let mut outdated = BTreeSet::new();
        for result in results {
            let Some(head) = plan.heads.iter().find(|head| {
                head.record.scope_ref == result.scope_ref
                    && head.record.scope_epoch == result.scope_epoch
            }) else {
                continue;
            };
            let accepted = result.outcome != ScopeRecordOutcome::Refused;
            if !accepted {
                let issue = scope_issue(
                    result.code.as_deref().unwrap_or("scope_refused"),
                    result
                        .message
                        .unwrap_or_else(|| "The daemon refused this scope record.".into()),
                    Some(&head.source),
                );
                tracing::warn!(issue=?issue, "flow scope record refused");
                self.published.remove(&result.scope_ref);
                rt.configure_route(&head.source.route_key(), None);
                if issue.code == SCOPE_EPOCH_REGRESSED {
                    outdated.insert(result.scope_ref);
                    continue;
                }
                // The refusal may be about the agent, so the retry looks it up.
                self.authors = None;
                let authority_missing = issue.code == "scope_attribute_not_permitted";
                plan.issues
                    .push((issue, head.source.required || authority_missing));
                continue;
            }
            let now = rt.config.clock.now_ms();
            let _routes = rt
                .shared
                .flow_routes
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let current = rt
                .store()
                .read(|conn| {
                    if crate::restore_at_rest::home_wait::blocks_execution(conn, &head.source.flow)?
                        || crate::standing::pin_catalog_wait(
                            conn,
                            &head.source.flow,
                            head.source.version,
                        )?
                    {
                        return Ok(false);
                    }
                    let live = source::one(
                        conn,
                        now,
                        &head.source.flow,
                        head.source.version,
                        head.source.catalog_install(),
                    )?;
                    Ok(live.is_some_and(|live| {
                        live.install == head.source.install
                            && live.incarnation == head.source.incarnation
                    }))
                })
                .map_err(store_unavailable)?;
            if current {
                let route = head.source.route_key();
                rt.configure_route_locked(&route, Some(registered(&head.record)));
                // The same record again brings a waiting run nothing new. Such
                // a run was refused for another reason and keeps its timer.
                let new = self
                    .published
                    .get(&result.scope_ref)
                    .is_none_or(|held| held.record != head.record);
                if new {
                    rt.release_runs_waiting_for(&route);
                }
                self.published.insert(
                    result.scope_ref,
                    Published {
                        route,
                        record: head.record.clone(),
                        source: head.source.clone(),
                    },
                );
            }
        }
        // Runs may wait for these records. This wakes the engine's loops only;
        // the publisher sleeps on a bell of its own.
        rt.shared.signal.bump();
        Ok(outdated)
    }
}

/// Ends the records that the daemon holds a higher number for and opens new
/// ones in their place. The daemon never took the old ones, so it needs no
/// notice of their end.
fn renumber(rt: &Runtime, plan: &mut Plan, refs: &BTreeSet<String>) -> Result<Vec<ScopeRecord>> {
    rt.store().write(|tx| {
        let now = rt.config.clock.now_ms();
        let mut records = Vec::new();
        for head in &mut plan.heads {
            if !refs.contains(&head.record.scope_ref) {
                continue;
            }
            let refused = crate::store::sqlite_integer(head.record.scope_epoch)?;
            tx.execute(
                "UPDATE flow_scope_sessions SET ended_at_ms=?3,end_sent=1 WHERE ref=?1 AND epoch=?2",
                params![head.record.scope_ref, refused, now],
            )?;
            if crate::standing::pin_catalog_wait(tx, &head.source.flow, head.source.version)? {
                continue;
            }
            let floor = refused.saturating_add(SKIP_AHEAD_MS);
            head.record.scope_epoch = open_head(tx, &head.record.scope_ref, &head.source, floor)?;
            records.push(head.record.clone());
        }
        Ok(records)
    })
}

pub(super) fn reusable_target(
    conn: &Connection,
    source: &Candidate,
    call: &basal_host::target_scope::TargetCall,
    now: i64,
    pin: Option<&str>,
) -> Result<Option<(String, u64, i64)>> {
    Ok(conn
        .query_row(
            "SELECT ref,epoch,expires_at_ms FROM flow_scope_sessions
        WHERE flow_id=?1 AND version=?2 AND install_id=?3 AND incarnation=?4 AND agent_id=?5
          AND ended_at_ms IS NULL AND expires_at_ms>?6 AND expires_at_ms>=?7
        ORDER BY COALESCE(ref=?8,0) DESC,expires_at_ms DESC,ref LIMIT 1",
            params![
                source.flow,
                source.version,
                source.install,
                crate::store::sqlite_integer(source.incarnation)?,
                call.agent,
                now,
                call.expires_at_ms,
                pin
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    crate::store::read_unsigned(row, 1)?,
                    row.get(2)?,
                ))
            },
        )
        .optional()?)
}
