//! Recheck the approved audience before leasing any target scope, including reuse.
use basal_host::{
    CallRequest,
    flow_scope::ScopeSession,
    target_scope::{LeaseUse, TargetCall, TargetLease, TargetScope},
    transport::{Transport, WireError},
};
use rusqlite::params;
use serde_json::Value;

use super::{publisher, source};
use crate::{CoreError, Runtime};

const MAX_SCOPE_WINDOW_MS: i64 = 24 * 3_600_000;

enum LeaseDecision {
    Allowed(LeaseUse),
    Waiting,
    NotApproved,
}

fn not_approved() -> WireError {
    source::refused("flow_not_approved", "flow version is not approved")
}

fn store_error(error: CoreError) -> WireError {
    source::refused("sink_store_failed", error.to_string())
}

fn lease_end(manifest: &Value, now: i64, requested: i64) -> Result<i64, WireError> {
    let deadline_ms = match manifest.get("deadline") {
        None => Some(600_000),
        Some(value) => value.as_str().and_then(|text| {
            let (at, unit) = text.char_indices().next_back()?;
            let digits = &text[..at];
            if digits.is_empty() || digits.len() > 9 || !digits.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            let scale = match unit {
                's' => 1_000,
                'm' => 60_000,
                'h' => 3_600_000,
                'd' => 86_400_000,
                _ => return None,
            };
            digits.parse::<i64>().ok()?.checked_mul(scale)
        }),
    }
    .filter(|ms| (1_000..=MAX_SCOPE_WINDOW_MS).contains(ms))
    .ok_or_else(|| source::refused("invalid_request", "invalid approved deadline"))?;
    let expiry = deadline_ms
        .checked_mul(2)
        .filter(|ms| *ms <= MAX_SCOPE_WINDOW_MS)
        .and_then(|ms| now.checked_add(ms))
        .ok_or_else(|| {
            source::refused(
                "scope_expiry_too_far",
                "twice the run deadline exceeds the scope window",
            )
        })?;
    if requested > expiry {
        return Err(source::refused(
            "scope_expiry_too_far",
            "requested deadline is beyond twice the approved run deadline",
        ));
    }
    Ok(expiry)
}

impl Runtime {
    fn target_lease_use(
        &self,
        conn: &rusqlite::Connection,
        request: &CallRequest,
        candidate: &source::Candidate,
        session: ScopeSession,
        agent: &str,
        pinned: bool,
    ) -> crate::Result<LeaseDecision> {
        let now = self.config.clock.now_ms();
        let Some(current) = source::for_run(
            conn,
            now,
            &request.flow_id,
            candidate.version,
            &request.run_id,
        )?
        else {
            return Ok(LeaseDecision::NotApproved);
        };
        if !current.same_identity(candidate) {
            return Ok(LeaseDecision::NotApproved);
        }
        if current.approved {
            return Ok(LeaseDecision::Allowed(LeaseUse::Publish));
        }
        if !crate::standing::pin_catalog_wait(conn, &request.flow_id, candidate.version)? {
            return Ok(LeaseDecision::NotApproved);
        }
        let dispatches = basal_proto::util::lock(&self.shared.scope_dispatches);
        Ok(
            if pinned
                && session.synced
                && dispatches
                    .active
                    .get(&(request.run_id.clone(), request.position))
                    .is_some_and(|active| {
                        active.connection == session.connection
                            && active.candidate.same_identity(&current)
                            && active.target.as_deref() == Some(agent)
                    })
            {
                LeaseDecision::Allowed(LeaseUse::ExistingOnly)
            } else {
                LeaseDecision::Waiting
            },
        )
    }

    pub(super) fn authorize_target(
        &self,
        transport: &dyn Transport,
        request: &CallRequest,
        call: &TargetCall,
        session: ScopeSession,
        pin: Option<&str>,
    ) -> Result<TargetLease, WireError> {
        let now = self.config.clock.now_ms();
        if request.flow_id.is_empty()
            || request.flow_version != Some(call.version)
            || call.version == 0
            || call.agent.is_empty()
            || call.expires_at_ms <= now
        {
            return Err(source::refused(
                "invalid_request",
                "flow, positive version, agent and future expiry required",
            ));
        }
        let (candidate, mode) = self
            .store()
            .read(|conn| {
                let candidate =
                    source::for_run(conn, now, &request.flow_id, call.version, &request.run_id)?;
                let mode = if let Some(candidate) = &candidate {
                    self.target_lease_use(
                        conn,
                        request,
                        candidate,
                        session,
                        &call.agent,
                        pin.is_some(),
                    )?
                } else {
                    LeaseDecision::NotApproved
                };
                Ok((candidate, mode))
            })
            .map_err(store_error)?;
        let candidate = match (candidate, mode) {
            (Some(candidate), LeaseDecision::Allowed(_)) => candidate,
            (_, LeaseDecision::Waiting) => return Err(WireError::CatalogWaiting),
            _ => return Err(not_approved()),
        };
        let manifest = candidate.manifest().map_err(store_error)?;
        let audience = manifest
            .get("audience")
            .filter(|value| !value.is_null())
            .ok_or_else(|| {
                source::refused("flow_has_no_audience", "flow has no approved audience")
            })?;
        let not_member = || {
            source::refused(
                "sink_target_not_in_audience",
                format!(
                    "flow {}: target {} is not in the audience",
                    candidate.flow, call.agent
                ),
            )
        };
        let unavailable = |error: WireError| {
            source::refused(
                "audience_unavailable",
                format!("flow {}: {error:?}", candidate.flow),
            )
        };
        let member = match audience["kind"].as_str() {
            Some("global") => {
                self.catalog()
                    .agent_id(&call.agent)
                    .map_err(unavailable)?
                    .as_deref()
                    == Some(&call.agent)
            }
            Some("agent") => {
                let id = audience["id"].as_str().ok_or_else(|| {
                    source::refused("invalid_request", "invalid approval audience")
                })?;
                let agents = self
                    .catalog()
                    .resolve_agents(&[&call.agent, id])
                    .map_err(unavailable)?;
                matches!(agents.as_slice(), [Some(target), Some(owner)] if target == &call.agent && owner == target)
            }
            Some("workspace") => {
                let id = audience["id"].as_str().ok_or_else(|| {
                    source::refused("invalid_request", "invalid approval audience")
                })?;
                self.catalog()
                    .agent_id(&call.agent)
                    .map_err(unavailable)?
                    .as_deref()
                    == Some(&call.agent)
                    && self
                        .catalog()
                        .project_workspaces_of(&call.agent)
                        .map_err(unavailable)?
                        .iter()
                        .any(|w| w == id)
            }
            _ => {
                return Err(source::refused(
                    "invalid_request",
                    "invalid approval audience",
                ));
            }
        };
        if !member {
            return Err(not_member());
        }
        let expires_at_ms = lease_end(&manifest, now, call.expires_at_ms)?;
        let delegates = manifest["ops"]
            .as_array()
            .is_some_and(|ops| ops.iter().any(|op| op["for_target"] == "delegate"));
        let catalog = transport.catalog_snapshot()?;
        let targets = source::eligible_targets(candidate.targets(&manifest)?, &catalog);
        let progress = self
            .shared
            .flow_scope_progress
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if progress.connection != Some(session.connection) {
            return Err(WireError::NeverSent("flow scope session changed".into()));
        }
        let (lease, waiting) = self.store().write(|tx| {
            let checked_at = self.config.clock.now_ms();
            if call.expires_at_ms <= checked_at {
                return Ok((None, false));
            }
            match self.target_lease_use(tx, request, &candidate, session, &call.agent, pin.is_some())? {
                LeaseDecision::Allowed(LeaseUse::ExistingOnly) => {
                    let lease = publisher::reusable_target(tx, &candidate, call, checked_at, pin)?
                        .filter(|(reference, _, _)| pin == Some(reference.as_str()));
                    return Ok((lease, true));
                }
                LeaseDecision::Allowed(LeaseUse::Publish) => {}
                LeaseDecision::Waiting => return Ok((None, true)),
                LeaseDecision::NotApproved => return Ok((None, false)),
            }
            if let Some(lease) = publisher::reusable_target(tx, &candidate, call, checked_at, pin)? {
                return Ok((Some(lease), false));
            }
            // The publisher ends this lease when it expires.
            self.store().overview_changes().scope.mark();
            let epoch = publisher::epoch(tx, checked_at)?;
            let reference: String = tx.query_row("SELECT 'target/'||lower(hex(randomblob(16)))", [], |row| row.get(0))?;
            tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![reference,crate::store::sqlite_integer(epoch)?,candidate.flow,candidate.version,candidate.install,crate::store::sqlite_integer(candidate.incarnation)?,call.agent,expires_at_ms])?;
            Ok((Some((reference, epoch, expires_at_ms)), false))
        }).map_err(store_error)?;
        let (scope_ref, epoch, expires_at_ms) = lease.ok_or_else(|| {
            if waiting {
                WireError::CatalogWaiting
            } else {
                not_approved()
            }
        })?;
        drop(progress);
        let rt = self.clone();
        let reference = scope_ref.clone();
        let report_rt = self.clone();
        let report_flow = candidate.flow.clone();
        let report_ref = scope_ref.clone();
        let version = candidate.version;
        let retire_rt = self.clone();
        let retire_ref = scope_ref.clone();
        let pinned = pin == Some(scope_ref.as_str());
        let target_agent = call.agent.clone();
        let target_pin = (request.run_id.clone(), target_agent.clone());
        let dispatch = (request.run_id.clone(), request.position);
        let request = request.clone();
        let accepted_identity = candidate.clone();
        Ok(TargetLease {
            scope: TargetScope {
                scope_ref,
                epoch,
                delegates,
                expires_at_ms,
            },
            targets,
            verify_current: Box::new(move || {
                let now = rt.config.clock.now_ms();
                let mode = rt.store().write(|tx| {
                    let mode = rt.target_lease_use(tx, &request, &candidate, session, &target_agent, pinned)?;
                    let open = tx.query_row("SELECT EXISTS(SELECT 1 FROM flow_scope_sessions WHERE ref=?1 AND epoch=?2 AND ended_at_ms IS NULL AND expires_at_ms>?3)",
                        params![reference, crate::store::sqlite_integer(epoch)?, now], |row| row.get::<_, bool>(0))?;
                    Ok(match (mode, open) {
                        (LeaseDecision::Waiting, _) if expires_at_ms > now => LeaseDecision::Waiting,
                        (LeaseDecision::Allowed(LeaseUse::ExistingOnly), false) if expires_at_ms > now => LeaseDecision::Waiting,
                        (mode, true) => mode,
                        _ => LeaseDecision::NotApproved,
                    })
                }).map_err(store_error)?;
                match mode {
                    LeaseDecision::Allowed(mode) => Ok(mode),
                    LeaseDecision::Waiting => Err(WireError::CatalogWaiting),
                    LeaseDecision::NotApproved => Err(not_approved()),
                }
            }),
            report_result: Box::new(move |result| {
                let mut progress = report_rt
                    .shared
                    .flow_scope_progress
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if progress.connection == Some(session.connection) {
                    let key = (report_flow.clone(), version, report_ref.clone());
                    if let Some((code, message)) = result {
                        progress.target_issues.insert(
                            key,
                            (
                                expires_at_ms,
                                super::ScopeIssue {
                                    code,
                                    message,
                                    flow_id: Some(report_flow),
                                    version: Some(version),
                                },
                            ),
                        );
                    } else {
                        progress.target_issues.remove(&key);
                        let key = (report_ref, epoch);
                        if let Some(active) =
                            basal_proto::util::lock(&report_rt.shared.scope_dispatches)
                                .active
                                .get_mut(&dispatch)
                            && active.connection == session.connection
                            && active.candidate.same_identity(&accepted_identity)
                            && active.target.as_deref() == Some(target_pin.1.as_str())
                        {
                            active.target_lease = Some(key.clone());
                        }
                        progress.accepted_targets.insert(
                            target_pin,
                            publisher::AcceptedTarget {
                                key,
                                source: accepted_identity,
                                expires_at: expires_at_ms,
                            },
                        );
                    }
                }
            }),
            retire: Box::new(move || {
                // The publisher then tells the daemon that the lease ended.
                retire_rt.store().write(|tx| {
                    let ended = tx.execute("UPDATE flow_scope_sessions SET ended_at_ms=?3 WHERE ref=?1 AND epoch=?2 AND ended_at_ms IS NULL",
                        params![retire_ref, crate::store::sqlite_integer(epoch)?, retire_rt.config.clock.now_ms()])?;
                    if ended != 0 {
                        retire_rt.store().overview_changes().scope.mark();
                    }
                    Ok(())
                }).map_err(store_error)?;
                Ok(())
            }),
        })
    }
}
