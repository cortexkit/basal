//! Fences identity-dependent writes. When an agent's retirement is confirmed,
//! revokes its versions and ends the flows it got from the Catalog.

use std::collections::BTreeSet;

use basal_host::identity_watch::AgentIdentity;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{
    CoreError, InstallError, Result, Runtime, agent_move, catalog_templates, install,
    packages::catalog_copies,
};

const MAX_RECONFIRMS: usize = 3;
const REASON: &str = "agent_retired";

pub(crate) enum Refusal {
    Retired(String),
    Unavailable,
    Unknown,
}

impl Refusal {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Retired(_) => REASON,
            Self::Unavailable => "identity_unavailable",
            Self::Unknown => "agent_unknown",
        }
    }

    pub(crate) fn install(self, flow_id: &str, agent: &str) -> InstallError {
        match self {
            Self::Retired(retirement) => InstallError::AgentRetired {
                flow_id: flow_id.to_owned(),
                retirement,
            },
            Self::Unavailable => InstallError::IdentityUnavailable,
            Self::Unknown => InstallError::UnknownAgent {
                field: "author",
                agent: agent.to_owned(),
            },
        }
    }
}

pub(crate) fn is_agent(agent: &str) -> bool {
    !agent.is_empty() && agent != crate::decisions::OPERATOR_ACTOR && !agent.starts_with("local:")
}

/// The lasting id of the Fonso that installed this version under its own name.
/// `None` for the operator, a local author, and a copy of a package or template.
pub(crate) fn agent_author(conn: &Connection, flow: &str, version: u32) -> Result<Option<String>> {
    let author: Option<String> = conn
        .query_row(
            "SELECT author FROM installs WHERE flow_id=?1 AND version=?2",
            params![flow, version],
            |r| r.get(0),
        )
        .optional()?;
    Ok(author.filter(|author| is_agent(author)))
}

pub(crate) fn for_agent(conn: &Connection, agent: &str) -> Result<Option<String>> {
    Ok(conn.query_row(
        "SELECT json_object('agent_id',agent_id,'status',status,'merged_into',merged_into,'at_ms',confirmed_at_ms,\
         'provider','entorhinal','action','agent.resolve','agent_reference',NULL) \
         FROM retired_agent_confirmations WHERE agent_id=?1",
        [agent],
        |row| row.get(0),
    ).optional()?)
}

pub(crate) fn check_author(
    tx: &Connection,
    flow_id: &str,
    author: &str,
) -> std::result::Result<(), InstallError> {
    if let Some(retirement) = for_agent(tx, author)? {
        return Err(Refusal::Retired(retirement).install(flow_id, author));
    }
    Ok(())
}

fn epoch(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT CAST(value AS INTEGER) FROM meta WHERE key='identity_epoch'",
        [],
        |r| r.get(0),
    )?)
}

pub(crate) fn before_read(rt: &Runtime, agent: &str) -> Result<Option<i64>> {
    if is_agent(agent) {
        rt.store().read(epoch).map(Some)
    } else {
        Ok(None)
    }
}

/// Only the epoch and durable confirmation are read under the writer. A stale
/// epoch exits without running `work`; network confirmation happens afterwards.
pub(crate) fn write<T, E: From<CoreError>>(
    rt: &Runtime,
    agent: &str,
    mut seen: Option<i64>,
    refuse: impl Fn(Refusal) -> E,
    work: impl FnOnce(&Transaction<'_>, bool) -> Result<T>,
) -> std::result::Result<T, E> {
    enum Attempt<T> {
        Stale,
        Unknown,
        Retired(String),
        Confirmed(String, Ended),
        Done(T),
    }
    let mut work = Some(work);
    let mut confirmation: Option<(&str, Option<String>)> = None;
    let mut unknown = false;
    for attempt in 0..=MAX_RECONFIRMS {
        let result = rt.store().write(|tx| {
            if let Some(retirement) = for_agent(tx, agent)? {
                return Ok(Attempt::Retired(retirement));
            }
            if let Some(seen) = seen
                && epoch(tx)? != seen
            {
                return Ok(Attempt::Stale);
            }
            if unknown {
                return Ok(Attempt::Unknown);
            }
            if let Some((status, merged_into)) = &confirmation {
                let (detail, ended) = revoke_agent(
                    tx,
                    agent,
                    status,
                    merged_into.as_deref(),
                    rt.config().clock.now_ms(),
                )?;
                return Ok(Attempt::Confirmed(detail, ended));
            }
            Ok(Attempt::Done(work
                .take()
                .expect("writing ends the retry loop")(
                tx, attempt > 0
            )?))
        })?;
        match result {
            Attempt::Done(result) => return Ok(result),
            Attempt::Unknown => return Err(refuse(Refusal::Unknown)),
            Attempt::Retired(detail) => return Err(refuse(Refusal::Retired(detail))),
            Attempt::Confirmed(detail, ended) => {
                rt.withdraw_retired_routes(ended)?;
                return Err(refuse(Refusal::Retired(detail)));
            }
            Attempt::Stale if attempt == MAX_RECONFIRMS => break,
            Attempt::Stale => {}
        }
        seen = before_read(rt, agent)?;
        let answer = rt.catalog().resolve_agent_identity(agent);
        unknown = matches!(answer, Ok(AgentIdentity::Unknown));
        confirmation = match answer {
            Ok(AgentIdentity::Live | AgentIdentity::Unknown) => None,
            Ok(AgentIdentity::Retired) => Some(("retired", None)),
            Ok(AgentIdentity::Merged(target)) if !target.is_empty() => {
                Some(("merged", Some(target)))
            }
            Ok(AgentIdentity::Merged(_)) | Err(_) => return Err(refuse(Refusal::Unavailable)),
        };
    }
    Err(refuse(Refusal::Unavailable))
}

impl Runtime {
    /// Invalidate identity reads already in flight before starting the refresh.
    pub fn advance_identity_epoch(&self) -> Result<()> {
        self.store().write(|tx| {
            tx.execute(
                "UPDATE meta SET value=CAST(value AS INTEGER)+1 WHERE key='identity_epoch'",
                [],
            )?;
            Ok(())
        })
    }

    pub fn retirement_candidates(
        &self,
        fleet: Option<&BTreeSet<String>>,
    ) -> Result<BTreeSet<String>> {
        self.store().read(|conn| {
            let mut stmt = conn.prepare(
                "WITH candidates(agent_id) AS (SELECT author FROM installs UNION SELECT owner FROM flows WHERE package IS NOT NULL \
                 UNION SELECT f.owner FROM restored_customs w JOIN flows f USING(flow_id) \
                 UNION SELECT agent_id FROM catalog_copies WHERE intent='on' \
                 UNION SELECT agent_id FROM retired_agent_confirmations) \
                 SELECT c.agent_id,r.agent_id IS NOT NULL FROM candidates c LEFT JOIN retired_agent_confirmations r USING(agent_id) \
                 WHERE c.agent_id IS NOT NULL",
            )?;
            let mut candidates = BTreeSet::new();
            for row in stmt.query_map([], |row| Ok((row.get::<_,String>(0)?,row.get::<_,bool>(1)?)))? {
                let (agent, confirmed) = row?;
                if is_agent(&agent) && (confirmed || fleet.is_none_or(|live| !live.contains(&agent))) {
                    candidates.insert(agent);
                }
            }
            Ok(candidates)
        })
    }

    /// Apply a direct Entorhinal verdict. Final unknown answers have no effect.
    pub fn observe_agent_identity(&self, agent: &str, identity: AgentIdentity) -> Result<()> {
        if !is_agent(agent) {
            return Ok(());
        }
        let now = self.config().clock.now_ms();
        let (status, merged_into) = match identity {
            AgentIdentity::Unknown => return Ok(()),
            AgentIdentity::Live => {
                if self.store().read(|conn| for_agent(conn, agent))?.is_none() {
                    return Ok(());
                }
                return self.store().write(|tx| {
                    tx.execute("UPDATE retired_agent_confirmations SET first_live_seen_at_ms=?2 WHERE agent_id=?1 AND first_live_seen_at_ms IS NULL", params![agent, now])?;
                    Ok(())
                });
            }
            AgentIdentity::Retired => ("retired", None),
            AgentIdentity::Merged(target) if !target.is_empty() => ("merged", Some(target)),
            AgentIdentity::Merged(_) => return Ok(()),
        };
        // A confirmed agent is asked about again after every start. Usually
        // everything it had has ended by then, and nothing needs to be written.
        if self.store().read(|conn| settled(conn, agent, now))? {
            return Ok(());
        }
        let (_, ended) = self.store().write(|tx| {
            // SQLite's update hook doesn't report this table.
            self.store().overview_changes().scope.mark();
            revoke_agent(tx, agent, status, merged_into.as_deref(), now)
        })?;
        self.withdraw_retired_routes(ended)
    }

    fn withdraw_retired_routes(&self, ended: Ended) -> Result<()> {
        if ended.versions.is_empty() && ended.flows.is_empty() {
            return Ok(());
        }
        // The engine ends the captured runs of the removed flows.
        self.shared.signal.bump();
        for (flow, version) in ended.versions {
            // Route operations are deliberately after commit. The version gate
            // sees the revocation even if a worker still has an admitted run.
            self.configure_flow_version(&flow, version, None);
        }
        for flow in ended.flows {
            self.release_unused_flow_routes_for(&flow)?;
        }
        Ok(())
    }
}

/// What a confirmed retirement ended in this transaction.
struct Ended {
    versions: Vec<(String, u32)>,
    flows: Vec<String>,
}

/// Whether the agent is already confirmed and has nothing left to end.
fn settled(conn: &Connection, agent: &str, now: i64) -> Result<bool> {
    Ok(for_agent(conn, agent)?.is_some()
        && live_versions(conn, agent)?.is_empty()
        && (keeps_flows(conn, agent)?
            || !(catalog_copies::has_open_copies(conn, agent)?
                || catalog_templates::has_agent_instances(conn, agent, now)?)))
}

/// A move or an archive needs the agent's flow rows as they are. They are
/// ended when that hold is settled, like the copies of an uninstalled package.
fn keeps_flows(conn: &Connection, agent: &str) -> Result<bool> {
    Ok(matches!(
        agent_move::hold(conn, agent)?,
        Some(agent_move::Hold::Frozen { .. } | agent_move::Hold::Archived { .. })
    ))
}

/// Ends the copies and template instances that a retired agent has from the
/// Catalog. Core sends no removal for them, and their runs would wait for ever
/// for an access record. Returns the removed flows.
pub(crate) fn end_catalog_flows(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> Result<Vec<String>> {
    if keeps_flows(tx, agent)? {
        return Ok(Vec::new());
    }
    // Copies come last: a copy doesn't clear the use of a package while an
    // instance of the same package is live.
    let mut flows = catalog_templates::end_agent_instances(tx, agent, now)?;
    flows.extend(catalog_copies::end_agent_copies(tx, agent, now)?);
    Ok(flows)
}

fn revoke_agent(
    tx: &Transaction<'_>,
    agent: &str,
    status: &str,
    merged_into: Option<&str>,
    now: i64,
) -> Result<(String, Ended)> {
    let newly_confirmed = tx.execute("INSERT INTO retired_agent_confirmations(agent_id,status,merged_into,confirmed_at_ms) VALUES(?1,?2,?3,?4) ON CONFLICT(agent_id) DO NOTHING", params![agent,status,merged_into,now])? == 1;
    let retirement = for_agent(tx, agent)?.expect("confirmation inserted or already present");
    if newly_confirmed {
        // The revocation below cancels approval for resuming the author's
        // pinned version. A different owner can retire without revoking it.
        let owned = tx
            .prepare(
                "SELECT w.flow_id FROM restored_customs w JOIN flows f USING(flow_id)
                 JOIN installs i USING(flow_id,version) WHERE f.owner=?1 AND i.author<>?1",
            )?
            .query_map([agent], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for flow in owned {
            crate::restore_at_rest::customs::displace_attempt(tx, &flow, now)?;
        }
    }
    // Ownership is checked inside this transaction against the version author
    // or the current instance owner, never against the preceding fleet read.
    let versions = live_versions(tx, agent)?;
    let mut revoked = Vec::new();
    for (flow, version, approved) in versions {
        if install::revoke(tx, &flow, version, REASON, now)? {
            if approved {
                install::disable(tx, &flow, &install::Actor::Core, REASON, now).map_err(
                    |e| match e {
                        InstallError::Store(e) => e,
                        other => CoreError::Corrupt(other.to_string()),
                    },
                )?;
                tx.execute(
                    "UPDATE flows SET agent_retirement=?2 WHERE flow_id=?1",
                    params![flow, retirement],
                )?;
                crate::grant_loss::clear(tx, &flow, now)?;
            }
            revoked.push((flow, version));
        }
    }
    let flows = end_catalog_flows(tx, agent, now)?;
    Ok((
        retirement,
        Ended {
            versions: revoked,
            flows,
        },
    ))
}

/// The agent's versions that can still run, and whether each is the approved
/// one of its flow.
fn live_versions(conn: &Connection, agent: &str) -> Result<Vec<(String, u32, bool)>> {
    crate::standing::live_versions(conn, agent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Admission, Config, Durability, InstallRequest, NoHooks, Store,
        runtime_authorization_regressions::TestRuntime,
    };
    use basal_host::{
        Catalog, EventDecl, OpDecl, identity_watch,
        mock::MockHost,
        transport::{Transport, WireError},
    };
    use basal_proto::JsonText;
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const AGENT: &str = "agent_0000000000000601";
    const SURVIVOR: &str = "agent_0000000000000602";

    struct Registry {
        store: Arc<Store>,
        resolutions: AtomicUsize,
        churn: bool,
    }

    impl Registry {
        fn probe_writer(&self, advance: bool) {
            self.store.write(|tx| {
                if advance {
                    tx.execute("UPDATE meta SET value=CAST(value AS INTEGER)+1 WHERE key='identity_epoch'", [])?;
                }
                Ok(())
            }).expect("the writer must be available while waiting for Entorhinal");
        }
    }

    impl Catalog for Registry {
        fn event(&self, _: &str, _: &str, _: u32) -> Option<EventDecl> {
            None
        }
        fn op(&self, _: &str, _: &str) -> Option<OpDecl> {
            None
        }
        fn agent_known(&self, _: &str) -> std::result::Result<bool, WireError> {
            Ok(true)
        }
        fn agent_id(&self, id: &str) -> std::result::Result<Option<String>, WireError> {
            self.probe_writer(true);
            Ok(Some(id.to_owned()))
        }
        fn resolve_agents(
            &self,
            _: &[&str],
        ) -> std::result::Result<Vec<Option<String>>, WireError> {
            unreachable!()
        }
        fn resolve_agent_identity(
            &self,
            id: &str,
        ) -> std::result::Result<AgentIdentity, WireError> {
            identity_watch::resolve(self, id)
        }
    }

    impl Transport for Registry {
        fn catalog(&self) -> std::result::Result<Value, WireError> {
            unreachable!()
        }
        fn tool(
            &self,
            _: &str,
            _: &str,
            _: Value,
            _: &str,
        ) -> std::result::Result<Value, WireError> {
            unreachable!()
        }
        fn management(
            &self,
            module: &str,
            op: &str,
            params: Value,
        ) -> std::result::Result<Value, WireError> {
            assert_eq!((module, op), ("entorhinal", "agent.resolve"));
            assert_eq!(params, json!({"agent_id": AGENT}));
            self.probe_writer(self.churn);
            self.resolutions.fetch_add(1, Ordering::SeqCst);
            if self.churn {
                return Ok(json!({"agent_id": AGENT, "status": "live", "merged_into": null}));
            }
            let records: Value = serde_json::from_str(include_str!("../../../test-vectors/agent-identity-reads-v1/entorhinal-agent-identity-reads-v1.3/agent-resolve-merged.json")).unwrap();
            assert_eq!(records[0]["request"], params);
            Ok(records[0]["reply"]["result"].clone())
        }
    }

    struct ProbeRuntime {
        rt: Runtime,
        registry: Arc<Registry>,
        _dir: Scratch,
    }

    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    impl ProbeRuntime {
        fn new(churn: bool) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "basal-identity-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            let dir = Scratch(path);
            let store =
                Arc::new(Store::open(dir.0.join("store.sqlite"), Durability::throwaway()).unwrap());
            let registry = Arc::new(Registry {
                store: store.clone(),
                resolutions: AtomicUsize::new(0),
                churn,
            });
            let rt = Runtime::new(
                store,
                Arc::new(MockHost::new()),
                registry.clone(),
                Arc::new(NoHooks),
                None,
                Config::default(),
            )
            .unwrap();
            Self {
                rt,
                registry,
                _dir: dir,
            }
        }
    }

    fn manifest(id: &str, version: u32) -> String {
        let mut manifest = json!({"id":id,"version":version,"purpose":"Review scheduled changes", "explanation":"Review the scheduled changes and return a summary without making any external calls.", "trigger":{"schedule":{"interval":"1m"}}});
        if version > 1 {
            manifest["changes"] = json!("Continue review with the updated policy.");
        }
        manifest.to_string()
    }

    fn request(id: &str, version: u32, author: &str) -> InstallRequest {
        InstallRequest {
            script: "return 1;".into(),
            manifest: manifest(id, version),
            author: author.into(),
            loop_override: false,
        }
    }

    fn install(rt: &Runtime, id: &str, version: u32, author: &str, approve: bool) {
        let installed = rt.install(&request(id, version, author)).unwrap();
        if approve {
            rt.approve(id, version, &installed.code_hash, "test-card")
                .unwrap();
        }
    }

    #[test]
    fn retirement_merge_at_ensure_reconfirms_outside_writer_and_leaves_no_generation() {
        let fixture = ProbeRuntime::new(false);
        let (rt, registry) = (&fixture.rt, &fixture.registry);
        rt.register_approved_package_fixture("return 1;", &manifest("parent", 1))
            .unwrap();
        let error = rt.ensure_instance("parent", 1, AGENT, 5).unwrap_err();
        assert!(
            matches!(
                error,
                crate::packages::PackageError::Refused {
                    code: "agent_retired",
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(registry.resolutions.load(Ordering::SeqCst), 1);
        let retirement = rt
            .store()
            .read(|conn| for_agent(conn, AGENT))
            .unwrap()
            .unwrap();
        let detail: Value = serde_json::from_str(&retirement).unwrap();
        assert_eq!(detail["status"], "merged");
        assert_eq!(detail["merged_into"], SURVIVOR);
        assert!(
            rt.flow(&crate::packages::instance_id("parent", AGENT))
                .unwrap()
                .is_none()
        );
        assert!(
            rt.store()
                .read(|conn| Ok(!conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM instance_generations WHERE agent_id=?1)",
                    [AGENT],
                    |r| r.get::<_, bool>(0)
                )?))
                .unwrap()
        );
        assert!(matches!(
            rt.ensure_instance("parent", 1, AGENT, 5),
            Err(crate::packages::PackageError::Refused {
                code: "agent_retired",
                ..
            })
        ));
    }

    #[test]
    fn retirement_identity_churn_refuses_after_three_reconfirms_without_writing() {
        let fixture = ProbeRuntime::new(true);
        let (rt, registry) = (&fixture.rt, &fixture.registry);
        rt.register_approved_package_fixture("return 1;", &manifest("parent", 1))
            .unwrap();
        let error = rt.ensure_instance("parent", 1, AGENT, 5).unwrap_err();
        assert!(
            matches!(
                error,
                crate::packages::PackageError::Refused {
                    code: "identity_unavailable",
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(registry.resolutions.load(Ordering::SeqCst), 3);
        assert!(
            rt.flow(&crate::packages::instance_id("parent", AGENT))
                .unwrap()
                .is_none()
        );
        assert!(
            rt.store()
                .read(|conn| for_agent(conn, AGENT))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn retirement_sweeps_approved_and_pending_but_keeps_another_authors_approval() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        install(rt, "stopped", 1, AGENT, true);
        install(rt, "stopped", 2, AGENT, false);
        install(rt, "paused", 1, AGENT, true);
        rt.disable_flow(
            "paused",
            &install::Actor::Operator("operator".into()),
            "scheduled pause",
        )
        .unwrap();
        install(rt, "survives", 1, AGENT, true);
        install(rt, "survives", 2, SURVIVOR, true);
        install(rt, "localer", 1, "local:unverified", true);
        install(rt, "operator-flow", 1, "operator", true);
        assert_eq!(
            rt.retirement_candidates(None).unwrap(),
            BTreeSet::from([AGENT.into(), SURVIVOR.into()])
        );
        rt.observe_agent_identity(AGENT, AgentIdentity::Retired)
            .unwrap();
        rt.store()
            .read(|conn| {
                assert_eq!(
                    install::revocation(conn, "stopped", 1)?.as_deref(),
                    Some(REASON)
                );
                assert_eq!(
                    install::revocation(conn, "stopped", 2)?.as_deref(),
                    Some(REASON)
                );
                assert_eq!(
                    install::revocation(conn, "paused", 1)?.as_deref(),
                    Some(REASON)
                );
                assert!(
                    install::revocation(conn, "survives", 1)?.is_none(),
                    "no live run or obligation"
                );
                assert!(install::revocation(conn, "survives", 2)?.is_none());
                Ok(())
            })
            .unwrap();
        let stopped = rt.flow("stopped").unwrap().unwrap();
        assert_eq!(stopped.disabled_by.as_deref(), Some("basal"));
        assert_eq!(stopped.disabled_reason.as_deref(), Some(REASON));
        let survives = rt.flow("survives").unwrap().unwrap();
        assert!(survives.enabled);
        assert_eq!(survives.approved_version, Some(2));
        assert!(matches!(
            rt.install(&request("stopped", 1, AGENT)),
            Err(InstallError::AgentRetired { .. })
        ));
        let assert_paused = || {
            let paused = rt.flow("paused").unwrap().unwrap();
            assert!(!paused.enabled);
            assert_eq!(paused.disabled_by.as_deref(), Some("operator:operator"));
            assert_eq!(paused.disabled_reason.as_deref(), Some("scheduled pause"));
        };
        assert_paused();
        install(rt, "paused", 2, SURVIVOR, true);
        assert_paused();
        install(rt, "stopped", 3, SURVIVOR, true);
        assert!(
            rt.flow("stopped").unwrap().unwrap().enabled,
            "the unrelated successor clears retirement"
        );
    }

    #[test]
    fn retirement_fences_live_superseded_and_materialized_instance_versions() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        rt.recover().unwrap();
        let agent = "ALF";
        let admit = |flow: &str| {
            let Admission::Admitted { run_id } =
                rt.admit_trigger(flow, "queued", JsonText::null()).unwrap()
            else {
                panic!("expected a live run for {flow}");
            };
            rt.store()
                .read(|conn| crate::run_store_sql::live(conn, &run_id))
                .unwrap()
                .unwrap()
        };
        install(rt, "handed-over", 1, agent, true);
        let old = admit("handed-over");
        install(rt, "handed-over", 2, SURVIVOR, true);
        rt.register_approved_package_fixture("return 1;", &manifest("parent", 1))
            .unwrap();
        rt.register_approved_package_fixture("return 2;", &manifest("parent", 2))
            .unwrap();
        let instance = rt.ensure_instance("parent", 1, agent, 1).unwrap();
        let flow = instance["flow_id"].as_str().unwrap();
        let instance_v1 = admit(flow);
        rt.ensure_instance("parent", 2, agent, 2).unwrap();

        rt.observe_agent_identity(agent, AgentIdentity::Retired)
            .unwrap();
        for live in [old, instance_v1] {
            assert!(matches!(
                rt.check_install_gate(&live).unwrap(),
                crate::run_driver::Gate::Revoked {
                    cause: crate::RevokeCause::AlreadyRevoked,
                    ..
                }
            ));
        }
        let flow = rt.flow(flow).unwrap().unwrap();
        assert_eq!(flow.approved_version, None);
        assert_eq!(flow.disabled_by.as_deref(), Some("basal"));
        assert!(rt.flow("handed-over").unwrap().unwrap().enabled);
        assert_eq!(
            rt.flow("handed-over").unwrap().unwrap().approved_version,
            Some(2)
        );
    }

    #[test]
    fn retirement_keeps_a_restore_home_wait() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        rt.store()
            .write(|tx| {
                crate::agent_move::restored_use::tests::seed_meta(
                    tx,
                    &format!("restore.home.wait:{AGENT}"),
                    "restored",
                )
            })
            .unwrap();
        rt.observe_agent_identity(AGENT, AgentIdentity::Retired)
            .unwrap();
        rt.store()
            .read(|conn| {
                assert!(for_agent(conn, AGENT)?.is_some());
                assert!(crate::restore_at_rest::home_wait::contains(conn, AGENT)?);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn retirement_without_flows_is_durable_and_refuses_a_late_approval() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        assert!(rt.retirement_candidates(None).unwrap().is_empty());
        rt.observe_agent_identity(AGENT, AgentIdentity::Unknown)
            .unwrap();
        assert!(
            rt.store()
                .read(|conn| for_agent(conn, AGENT))
                .unwrap()
                .is_none()
        );
        rt.observe_agent_identity(AGENT, AgentIdentity::Merged(SURVIVOR.into()))
            .unwrap();
        rt.observe_agent_identity(AGENT, AgentIdentity::Live)
            .unwrap();
        let mut template: Value = serde_json::from_str(&manifest("template", 1)).unwrap();
        template["params"] = json!({"note":{"type":"string","max_bytes":128}});
        template["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
        rt.register_approved_package_fixture("return 1;", &template.to_string())
            .unwrap();
        assert!(
            matches!(rt.instantiate("template", 1, AGENT, &json!({"note":"queued"}), "1h"),
            Err(crate::templates::TemplateError::Refused(refusal)) if refusal.code == "agent_retired")
        );
        // Stage the version a previously queued approval names. The install
        // operation would refuse it using the same retirement confirmation.
        let request = request("queued", 1, AGENT);
        let manifest = crate::Manifest::parse(&request.manifest).unwrap();
        let validation = install::validate_with_policies(
            &manifest,
            AGENT,
            rt.catalog(),
            &rt.config().shell_denylist,
            false,
        )
        .unwrap();
        let installed = rt
            .store()
            .write(|tx| {
                install::record(tx, &manifest, &request, validation, 1)
                    .map_err(|e| CoreError::Invalid(e.to_string()))
            })
            .unwrap();
        assert!(matches!(
            rt.approve("queued", 1, &installed.code_hash, "queued-answer"),
            Err(InstallError::AgentRetired { .. })
        ));
        assert_eq!(rt.flow("queued").unwrap().unwrap().approved_version, None);
        rt.store().read(|conn| {
            let (status, first_live): (String, Option<i64>) = conn.query_row("SELECT status,first_live_seen_at_ms FROM retired_agent_confirmations WHERE agent_id=?1", [AGENT], |r| Ok((r.get(0)?, r.get(1)?)))?;
            assert_eq!(status, "merged");
            assert!(first_live.is_some());
            Ok(())
        }).unwrap();
    }
}
