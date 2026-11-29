//! Persist the authority set before changing the daemon, then install only current replies.
use std::collections::BTreeMap;
use std::sync::Arc;

use basal_host::{
    flow_scope::{HeadScope, ScopeSession, registered},
    transport::{Transport, WireError},
};
use rusqlite::{Connection, OptionalExtension, params};
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordOutcome};

use super::source::{self, Candidate};
use crate::{CoreError, Result, Runtime};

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

#[derive(Default)]
pub struct ScopePublisher {
    connection: Option<u64>,
    published: BTreeMap<String, ScopeRecord>,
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

pub(super) fn epoch(conn: &Connection) -> Result<u64> {
    Ok(conn.query_row(
        "UPDATE meta SET value=CAST(value AS INTEGER)+1 WHERE key='flow_scope_epoch' RETURNING CAST(value AS INTEGER)",
        [], |row| crate::store::read_unsigned(row, 0),
    )?)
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
    /// Returns whether to use the long retry interval before the next pass.
    pub fn reconcile(&mut self, rt: &Runtime, transport: &dyn Transport) -> bool {
        match self.pass(rt, transport) {
            Ok(issues) => {
                let retry = !issues.is_empty();
                rt.set_scope_issues(
                    issues
                        .into_iter()
                        .filter_map(|(issue, needed)| needed.then_some(issue))
                        .collect(),
                );
                retry
            }
            Err(issue) => {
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
    ) -> std::result::Result<Vec<(ScopeIssue, bool)>, ScopeIssue> {
        let session = transport.flow_scope_session().ok_or_else(|| {
            scope_issue(
                "scope_sync_pending",
                "No flow scope control connection is attached.",
                None,
            )
        })?;
        let now = rt.config.clock.now_ms();
        let stored = rt.store().read(|conn| {
            let imported: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM meta WHERE key='approvals_import_done' AND value='1')", [], |row| row.get(0))?;
            if !imported { return Ok(None); }
            source::all(conn, now).map(Some)
        }).map_err(store_unavailable)?;
        let Some(stored) = stored else {
            // Store wakeups retry this case as soon as the import commits.
            return Ok(vec![(
                scope_issue(
                    "scope_import_pending",
                    "The approval baseline has not been imported.",
                    None,
                ),
                true,
            )]);
        };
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
        // An author is not treated as an agent unless the registry resolves
        // it. Workspace and global scopes never inherit the author's authority.
        let authors = stored
            .iter()
            .filter_map(|candidate| candidate.owner.as_deref())
            .filter(|name| !matches!(*name, "operator" | "local:unverified"))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let agents = if authors.is_empty() {
            Vec::new()
        } else {
            rt.catalog()
                .resolve_agents(&authors)
                .map_err(|error| publication_error(error, "scope_agent_registry_unavailable"))?
        };
        if authors.len() != agents.len() {
            return Err(scope_issue(
                "scope_agent_registry_unavailable",
                "Agent registry returned an incomplete baseline.",
                None,
            ));
        }
        let agents = authors.into_iter().zip(agents).collect::<BTreeMap<_, _>>();
        let mut heads = Vec::new();
        let mut issues = Vec::new();
        for candidate in &stored {
            let manifest = candidate.manifest().map_err(store_unavailable)?;
            let mut targets = match candidate.targets(&manifest) {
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
            let agent = candidate
                .scope_agent(&manifest, |owner| {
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
        let new_session = self.connection != Some(session.connection);
        let mut progress = rt
            .shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut plan = rt
            .store()
            .write(|tx| {
                // Neither catalog nor identity reads may take place under SQLite's writer.
                if source::all(tx, now)? != stored {
                    return Err(CoreError::Unavailable(
                        "scope inputs changed during baseline read".into(),
                    ));
                }
                plan(tx, now, new_session, heads, issues)
            })
            .map_err(store_unavailable)?;
        if new_session {
            self.connection = Some(session.connection);
            self.published.clear();
            progress.target_issues.clear();
        }
        progress
            .target_issues
            .retain(|(flow, version, _), (expiry, _)| {
                *expiry > now
                    && stored.iter().any(|source| {
                        source.required && &source.flow == flow && &source.version == version
                    })
            });
        progress.connection = Some(session.connection);
        drop(progress);
        self.send(rt, transport, session, &mut plan)?;
        Ok(plan.issues)
    }
}

fn store_unavailable(error: CoreError) -> ScopeIssue {
    scope_issue("scope_store_unavailable", error.to_string(), None)
}

fn plan(
    tx: &Connection,
    now: i64,
    new_session: bool,
    heads: Vec<(Candidate, HeadScope)>,
    issues: Vec<(ScopeIssue, bool)>,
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
            let reference = format!("{}/{}", scope.reference(), source.incarnation);
            (reference, (source, scope))
        })
        .collect::<BTreeMap<_, _>>();
    let active = tx.prepare("SELECT ref,epoch,install_id,incarnation,expires_at_ms FROM flow_scope_sessions WHERE ended_at_ms IS NULL")?
        .query_map([], |row| Ok((row.get::<_,String>(0)?,crate::store::read_unsigned::<u64>(row, 1)?,row.get::<_,String>(2)?, crate::store::read_unsigned::<u64>(row, 3)?,row.get::<_,Option<i64>>(4)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let eligible_installs = heads
        .values()
        .filter(|(source, _)| source.approved)
        .map(|(source, _)| (source.install.as_str(), source.incarnation))
        .collect::<std::collections::BTreeSet<_>>();
    let mut retained = BTreeMap::new();
    for (reference, epoch, install, incarnation, expiry) in active {
        let live = if let Some(expiry) = expiry {
            expiry > now && eligible_installs.contains(&(install.as_str(), incarnation))
        } else {
            heads.contains_key(&reference)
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
            None => {
                let epoch = epoch(tx)?;
                tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation) VALUES(?1,?2,?3,?4,?5,?6)",
                    params![reference,crate::store::sqlite_integer(epoch)?,source.flow,source.version,source.install,crate::store::sqlite_integer(source.incarnation)?])?;
                epoch
            }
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
        let records = plan
            .heads
            .iter()
            .filter(|head| {
                !session.synced
                    || (!plan
                        .ends
                        .iter()
                        .any(|end| end.scope_ref == head.record.scope_ref)
                        && self.published.get(&head.record.scope_ref) != Some(&head.record))
            })
            .map(|head| head.record.clone())
            .collect::<Vec<_>>();
        if session.synced && records.is_empty() && plan.ends.is_empty() {
            return Ok(());
        }
        let results = transport
            .publish_flow_scopes(session, records, plan.ends.clone())
            .map_err(|error| publication_error(error, "scope_publish_failed"))?;
        if !plan.ends.is_empty() {
            rt.store().write(|tx| {
                for end in &plan.ends {
                    tx.execute("UPDATE flow_scope_sessions SET end_sent=1 WHERE ref=?1 AND epoch<=?2 AND ended_at_ms IS NOT NULL", params![end.scope_ref,crate::store::sqlite_integer(end.scope_epoch)?])?;
                }
                Ok(())
            }).map_err(store_unavailable)?;
        }
        for end in &plan.ends {
            if let Some(record) = self.published.remove(&end.scope_ref)
                && let (Some(flow), Some(version)) =
                    (record.attributes.flow_id, record.attributes.flow_version)
                && let Ok(version) = u32::try_from(version)
            {
                rt.configure_flow_version(&flow, version, None);
            }
        }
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
                let authority_missing = issue.code == "scope_attribute_not_permitted";
                plan.issues
                    .push((issue, head.source.required || authority_missing));
                self.published.remove(&result.scope_ref);
                rt.configure_flow_version(&head.source.flow, head.source.version, None);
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
                    let live = source::one(conn, now, &head.source.flow, head.source.version)?;
                    Ok(live.is_some_and(|live| {
                        live.install == head.source.install
                            && live.incarnation == head.source.incarnation
                    }))
                })
                .map_err(store_unavailable)?;
            if current {
                rt.configure_flow_version_locked(
                    &head.source.flow,
                    head.source.version,
                    Some(registered(&head.record)),
                );
                self.published.insert(result.scope_ref, head.record.clone());
            }
        }
        rt.shared.signal.bump();
        Ok(())
    }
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
