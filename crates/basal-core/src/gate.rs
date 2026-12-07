//! Activation checks the run's pinned version against Basal's records, before
//! handing anything to a worker. Approval of newer code does not invalidate
//! a previously approved version. Revocation, a hash mismatch, or a persona
//! approval that lost a granted op cancels the run. An incomplete import,
//! missing approval, catalog or pack hold, or an unconfigured execution route
//! defers it with backoff. Trigger admission is independent of this check.
//!
//! Dispatch also checks revocation, which can land during an activation.
//! Calls authorized before revocation keep their obligations, as for every
//! cancel.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use basal_proto::{CallKind, Primitive};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    CoreError, Manifest, Result, Runtime,
    packages::pack_binding::{self, Binding, CopyReadiness},
    run_driver::Gate,
    run_store_sql::{self as sql, LiveRun},
};

/// A temporary block on an approved package copy, independent of enable state.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct InstallHold {
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<i64>,
}

/// Whether activations require a configured flow head slot, in addition to
/// local approval and import readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallGate {
    /// Require the head slot. Production always runs with this.
    Core,
    /// Skip only the head slot check. The dry run captures sink writes rather
    /// than sending them, and tests can run without a daemon.
    Off,
}

/// Why a run's version cannot activate again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevokeCause {
    /// The instance was removed from the agent it belonged to (the agent's
    /// persona no longer lists this package instance), so it must not run.
    /// Core's approval of the package version is unchanged.
    Removed,
    /// Core answered `revoked`.
    Revoked,
    /// Core holds no install of a version basal approved.
    Unknown,
    /// The run's pinned hash differs from the version's stored hash.
    /// `core` is the diagnostic field for the expected hash.
    HashMismatch { core: String, run: String },
    /// This version or its parent is already recorded as revoked.
    AlreadyRevoked,
    /// A granted op no longer resolves for this persona-approved version.
    PersonaBound,
}

const BOUND_OP_UNRESOLVED: &str = "bound_op_unresolved";

struct PersonaPin {
    package: String,
    hash: Vec<u8>,
    manifest: String,
}

/// Configured head slots for the current process. The scope publisher that
/// registers flow scopes with the daemon will record a slot only after
/// configuring its accepted route, and clear the slot when the scope ends.
/// A fresh runtime has no configured slots.
pub(crate) type HeadSlots = Mutex<HashSet<(String, u32)>>;

/// A deferred run and when its gate may be checked again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Backoff {
    /// On the runtime's clock (`Config::clock`), which tests set by hand.
    pub(crate) retry_at_ms: i64,
    /// Consecutive checks that deferred the run.
    failures: u32,
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl Runtime {
    pub(crate) fn check_install_gate(&self, live: &LiveRun) -> Result<Gate> {
        let (mut gate, binding, pin) = self.store().read(|c| {
            let (gate, binding) = local_gate(c, live)?;
            let pin = if matches!(gate, Gate::Open) {
                persona_pin(c, live)?
            } else {
                None
            };
            Ok((gate, binding, pin))
        })?;
        if let Some(pin) = pin {
            gate = self.check_persona_ops(live, &pin)?;
        }
        if matches!(gate, Gate::Open)
            && self.config.install_gate != InstallGate::Off
            && !self.execution_route_ready(live, binding.as_ref())
        {
            gate = Gate::Deferred;
        }
        match &gate {
            Gate::Deferred => {
                self.back_off(&live.run_id)?;
            }
            Gate::Revoked {
                cause: RevokeCause::HashMismatch { .. },
                detail,
            } => {
                self.store().write(|tx| {
                    crate::install::revoke(
                        tx,
                        &live.flow_id,
                        live.flow_version,
                        detail,
                        self.config.clock.now_ms(),
                    )
                })?;
            }
            _ => self.clear_backoff(&live.run_id),
        }
        Ok(gate)
    }

    fn execution_route_ready(&self, live: &LiveRun, binding: Option<&Binding>) -> bool {
        let configured = self
            .shared
            .flow_head_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&(live.flow_id.clone(), live.flow_version));
        let route = basal_host::flow_scope::flow_route_key(&live.flow_id, live.flow_version);
        let host = &self.shared.host;
        // A binding may update before the publisher replaces the old scope.
        // That scope is configured, but it may not admit a newly granted provider.
        configured
            && host.flow_head_configured(&route)
            && binding.is_none_or(|binding| {
                binding.granted_providers().all(|provider| {
                    host.provider_ready(
                        &route,
                        &CallKind::Op {
                            module: provider.into(),
                            op: Primitive::AbilityCall.name().into(),
                        },
                    )
                    .is_ok()
                })
            })
    }

    fn check_persona_ops(&self, live: &LiveRun, pin: &PersonaPin) -> Result<Gate> {
        let manifest = Manifest::parse_stored(&pin.manifest)
            .map_err(|err| CoreError::Corrupt(err.to_string()))?;
        let catalog = self.catalog();
        let snapshot = catalog.request_snapshot();
        let catalog = snapshot.as_deref().unwrap_or(catalog);
        let mut unresolved = false;
        // An unreadable module takes precedence over drift, even if another
        // module already reported a missing op. Tool policy stays as approved.
        for grant in &manifest.ops {
            match catalog.lookup_op(&grant.module, &grant.op) {
                Ok(decl) => unresolved |= decl.and_then(|op| op.kind).is_none(),
                Err(_) => return Ok(Gate::Deferred),
            }
        }
        if !unresolved {
            // A concurrent gate may have held the version during catalog lookup.
            return self
                .store()
                .read(|c| local_gate(c, live).map(|(gate, _)| gate));
        }
        self.store().write(|tx| {
            let changed = tx.execute(
                "UPDATE package_approvals SET state='declined', approval_kind=NULL, approval_rule=NULL
                 WHERE package=?1 AND version=?2 AND code_hash=?3
                   AND state='approved' AND approval_kind='policy' AND approval_rule='persona'",
                params![pin.package, live.flow_version, pin.hash],
            )?;
            if changed != 0 {
                tx.execute(
                    "UPDATE package_personas SET reason=?3 WHERE package=?1 AND version=?2",
                    params![pin.package, live.flow_version, BOUND_OP_UNRESOLVED],
                )?;
            }
            local_gate(tx, live).map(|(gate, _)| gate)
        })
    }

    /// Simulates a configured slot without starting a scope publisher.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_test_flow_head_ready(&self, flow: &str, version: u32, ready: bool) {
        let mut slots = self
            .shared
            .flow_head_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let key = (flow.to_owned(), version);
        if ready {
            slots.insert(key);
        } else {
            slots.remove(&key);
        }
    }

    /// How long `run_id` still waits before its gate may be checked again,
    /// if it waits at all.
    pub(crate) fn gate_wait(&self, run_id: &str) -> Option<Duration> {
        let now = self.config.clock.now_ms();
        let backoff = self
            .shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(run_id)
            .copied()?;
        let left = backoff.retry_at_ms.saturating_sub(now);
        (left > 0).then(|| Duration::from_millis(u64::try_from(left).unwrap_or(0)))
    }

    /// Records one more deferred check and returns how long the run now
    /// waits: `install_gate_retry`, doubled for each earlier deferred
    /// check in a row, at most `install_gate_retry_max`.
    pub(crate) fn back_off(&self, run_id: &str) -> Result<Duration> {
        let now = self.config.clock.now_ms();
        let live = self.store().read(|conn| {
            let mut stmt = conn.prepare("SELECT run_id FROM live_runs")?;
            let ids = stmt
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
            Ok(ids)
        })?;
        let mut table = self
            .shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // Terminal runs and deleted rows can never retry the install gate.
        // Reap them on insertion so cancellations cannot grow this map forever.
        table.retain(|id, _| live.contains(id));
        let failures = table
            .get(run_id)
            .map_or(0, |b| b.failures)
            .saturating_add(1);
        let wait = self
            .config
            .install_gate_retry
            .saturating_mul(1u32 << (failures - 1).min(16))
            .min(self.config.install_gate_retry_max);
        table.insert(
            run_id.to_owned(),
            Backoff {
                retry_at_ms: now.saturating_add(millis(wait)),
                failures,
            },
        );
        Ok(wait)
    }

    pub(crate) fn clear_backoff(&self, run_id: &str) {
        self.shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(run_id);
    }
}

fn persona_pin(conn: &Connection, live: &LiveRun) -> Result<Option<PersonaPin>> {
    // Only called after local_gate verified the package version's pinned hash.
    Ok(conn
        .query_row(
            "SELECT v.package,v.code_hash,v.manifest
             FROM flows f JOIN package_versions v ON f.package=v.package
             JOIN package_approvals a ON a.package=v.package AND a.version=v.version
             WHERE f.flow_id=?1 AND v.version=?2
               AND a.state='approved' AND a.approval_kind='policy' AND a.approval_rule='persona'
               AND EXISTS(SELECT 1 FROM package_personas p WHERE p.package=v.package AND p.version=v.version)",
            params![live.flow_id, live.flow_version],
            |r| {
                Ok(PersonaPin {
                    package: r.get(0)?,
                    hash: r.get(1)?,
                    manifest: r.get(2)?,
                })
            },
        )
        .optional()?)
}

fn local_gate(conn: &Connection, live: &LiveRun) -> Result<(Gate, Option<Binding>)> {
    let not_open = |gate| Ok((gate, None));
    if crate::run_removal::removed(conn, live)? {
        return not_open(Gate::Removed);
    }
    let flow = &live.flow_id;
    let version = live.flow_version;
    if let Some(detail) = crate::install::revocation(conn, flow, version)? {
        return not_open(Gate::Revoked {
            cause: RevokeCause::AlreadyRevoked,
            detail,
        });
    }
    let package: Option<String> =
        conn.query_row("SELECT package FROM flows WHERE flow_id=?1", [flow], |r| {
            r.get(0)
        })?;
    let stored = if let Some(package) = package {
        // The current instance may have advanced, but this run still depends
        // on the parent version that supplied its snapshot.
        conn.query_row(
            "SELECT v.code_hash,
                    COALESCE(a.catalog_held=0 AND a.code_hash=v.code_hash AND (
                        a.state='approved' OR (a.state='pending' AND c.state IS NOT 'declined'
                            AND NOT (c.state IS 'rejected' AND c.rejected_reason IS NULL) AND EXISTS (
                            SELECT 1 FROM package_catalog_card_approvals ca JOIN flows f ON f.owner=ca.agent_id
                            WHERE ca.package=v.package AND ca.version=v.version AND f.flow_id=?4 AND ca.agent_id<>''
                        ))), 0),
                    COALESCE(a.state='revoked', 0),
                    COALESCE(a.state='declined' AND a.code_hash=v.code_hash AND EXISTS(
                        SELECT 1 FROM package_personas p WHERE p.package=v.package AND p.version=v.version AND p.reason=?3
                     ), 0),
                    json_type(v.manifest, '$.abilities') IS NOT NULL
                        OR json_type(v.manifest, '$.destinations') IS NOT NULL
               FROM package_versions v LEFT JOIN package_approvals a USING(package, version)
               LEFT JOIN package_cards c USING(package, version)
             WHERE v.package=?1 AND v.version=?2",
            params![package, version, BOUND_OP_UNRESOLVED, flow],
            |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?, r.get::<_, bool>(3)?, r.get::<_, bool>(4)?)),
        )
        .optional()?
    } else {
        // Stale pending cards can also leave a row marked superseded. Only
        // rows that were actually approved may resume under an old version.
        conn.query_row(
            "SELECT code_hash,
                    state='approved' OR (state='superseded' AND approved_at IS NOT NULL), 0, 0, 0
             FROM installs WHERE flow_id=?1 AND version=?2",
            params![flow, version],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?
    };
    let Some((hash, approved, parent_revoked, persona_held, pack)) = stored else {
        return not_open(Gate::Deferred);
    };
    if parent_revoked {
        return not_open(Gate::Revoked {
            cause: RevokeCause::AlreadyRevoked,
            detail: format!("parent version {version} is revoked"),
        });
    }
    let identity = sql::identity(conn, &live.run_id)?
        .ok_or_else(|| CoreError::NoSuchRun(live.run_id.clone()))?;
    if hash != identity.code_hash {
        let stored = crate::ids::hex(&hash);
        let run = crate::ids::hex(&identity.code_hash);
        let detail = format!("stored code hash {stored}; pinned code hash {run}");
        return not_open(Gate::Revoked {
            cause: RevokeCause::HashMismatch { core: stored, run },
            detail,
        });
    }
    if persona_held {
        return not_open(Gate::Revoked {
            cause: RevokeCause::PersonaBound,
            detail: format!("persona-approved package version {version} grants an unresolved op"),
        });
    }
    if !approved || crate::agent_move::flow_held(conn, flow)? {
        return not_open(Gate::Deferred);
    }
    let binding = if pack {
        match pack_binding::check_copy(conn, flow, version)? {
            CopyReadiness::Ready(binding) => binding,
            CopyReadiness::Held(_) => return not_open(Gate::Deferred),
        }
    } else {
        None
    };
    Ok((Gate::Open, binding))
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod removal_tests;
