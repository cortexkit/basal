//! Recheck the approved audience before leasing any target scope, including reuse.
use basal_host::{
    CallRequest,
    flow_scope::ScopeSession,
    target_scope::{TargetCall, TargetLease, TargetScope},
    transport::{Transport, WireError},
};
use rusqlite::params;
use serde_json::Value;

use super::{publisher, source};
use crate::{CoreError, Runtime};

const MAX_SCOPE_WINDOW_MS: i64 = 24 * 3_600_000;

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
        let candidate = self
            .store()
            .read(|conn| {
                source::for_run(conn, now, &request.flow_id, call.version, &request.run_id)
            })
            .map_err(store_error)?
            .filter(|source| source.approved)
            .ok_or_else(not_approved)?;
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
                let id = if id == "$self" {
                    candidate
                        .owner
                        .as_deref()
                        .and_then(crate::install::owner_agent)
                        .ok_or_else(not_member)?
                } else {
                    id
                };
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
        let (scope_ref, epoch, expires_at_ms) = self.store().write(|tx| {
            let checked_at = self.config.clock.now_ms();
            if call.expires_at_ms <= checked_at || !source::for_run(tx, checked_at, &request.flow_id, call.version, &request.run_id)?
                .is_some_and(|current| current.approved && current.install == candidate.install
                    && current.hash == candidate.hash && current.incarnation == candidate.incarnation
                    && current.manifest == candidate.manifest && current.bindings == candidate.bindings) {
                return Ok(None);
            }
            if let Some(lease) = publisher::reusable_target(tx, &candidate, call, checked_at, pin)? {
                return Ok(Some(lease));
            }
            // The publisher ends this lease when it expires.
            self.store().overview_changes().scope.mark();
            let epoch = publisher::epoch(tx, checked_at)?;
            let reference: String = tx.query_row("SELECT 'target/'||lower(hex(randomblob(16)))", [], |row| row.get(0))?;
            tx.execute("INSERT INTO flow_scope_sessions(ref,epoch,flow_id,version,install_id,incarnation,agent_id,expires_at_ms)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![reference,crate::store::sqlite_integer(epoch)?,candidate.flow,candidate.version,candidate.install,crate::store::sqlite_integer(candidate.incarnation)?,call.agent,expires_at_ms])?;
            Ok(Some((reference, epoch, expires_at_ms)))
        }).map_err(store_error)?.ok_or_else(not_approved)?;
        drop(progress);
        let rt = self.clone();
        let reference = scope_ref.clone();
        let report_rt = self.clone();
        let report_flow = candidate.flow.clone();
        let report_ref = scope_ref.clone();
        let version = candidate.version;
        let retire_rt = self.clone();
        let retire_ref = scope_ref.clone();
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
                let current = rt.store().read(|conn| {
                    let Some(source) = source::one(conn, now, &candidate.flow, candidate.version, candidate.catalog_install())? else { return Ok(false); };
                    Ok(source.approved && source.install == candidate.install && source.incarnation == candidate.incarnation
                        && conn.query_row("SELECT EXISTS(SELECT 1 FROM flow_scope_sessions WHERE ref=?1 AND epoch=?2 AND ended_at_ms IS NULL AND expires_at_ms>?3)",
                            params![reference, crate::store::sqlite_integer(epoch)?, now], |row| row.get::<_, bool>(0))?)
                }).map_err(store_error)?;
                if current { Ok(()) } else { Err(not_approved()) }
            }),
            report_result: Box::new(move |result| {
                let mut progress = report_rt
                    .shared
                    .flow_scope_progress
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if progress.connection == Some(session.connection) {
                    let key = (report_flow.clone(), version, report_ref);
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
