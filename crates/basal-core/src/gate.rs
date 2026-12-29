//! Activation checks the run's pinned version against Basal's records, before
//! handing anything to a worker. Approval of newer code does not invalidate
//! a previously approved version. Revocation, a hash mismatch, or a persona
//! approval that lost a granted op cancels the run. An incomplete import,
//! missing approval, stale catalog confirmation, or an unconfigured execution
//! route defers it with backoff. Trigger admission is independent of this check.
//!
//! Dispatch also checks revocation, which can land during an activation.
//! Calls authorized before revocation keep their obligations, as for every
//! cancel.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    CoreError, Manifest, Result, Runtime,
    clock::timer_due,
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
    /// The run's pinned install has no surviving approval.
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
pub(crate) type HeadSlots = Mutex<HashSet<String>>;

/// A deferred run and when its gate may be checked again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Backoff {
    /// On the runtime's clock (`Config::clock`), which tests set by hand.
    pub(crate) retry_at_ms: i64,
    /// Consecutive checks that deferred the run.
    failures: u32,
    /// The route whose missing access record was the only thing that held the
    /// run back, so that its acceptance ends the wait.
    record: Option<String>,
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl Runtime {
    pub(crate) fn check_install_gate(&self, live: &LiveRun) -> Result<Gate> {
        let (mut gate, pin) = self.store().read(|c| {
            let gate = local_gate(c, live)?;
            let pin = if matches!(gate, Gate::Open) {
                persona_pin(c, live)?
            } else {
                None
            };
            Ok((gate, pin))
        })?;
        if let Some(pin) = pin {
            gate = self.check_persona_ops(live, &pin)?;
        }
        let mut record = None;
        if matches!(gate, Gate::Open) && self.config.install_gate != InstallGate::Off {
            let route = self.run_route(&live.flow_id, Some(live.flow_version), &live.run_id)?;
            if !self.execution_route_ready(&route) {
                gate = Gate::Deferred;
                record = Some(route);
            }
        }
        match &gate {
            Gate::Deferred => {
                self.back_off(&live.run_id, record.clone())?;
                if let Some(route) = record {
                    // The record may have come since the check above, before
                    // this run was listed as waiting for it.
                    if self.execution_route_ready(&route) {
                        self.release_runs_waiting_for(&route);
                    } else {
                        self.request_flow_scope_pass();
                    }
                }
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

    fn execution_route_ready(&self, route: &str) -> bool {
        let configured = self
            .shared
            .flow_head_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(route);
        configured && self.shared.host.flow_head_configured(route)
    }

    /// Ends the wait of the runs held back only by the missing access record
    /// of `route`. They keep their count of refusals, so one that is refused
    /// again for another reason waits as long as it would have.
    pub(crate) fn release_runs_waiting_for(&self, route: &str) {
        let now = self.config.clock.now_ms();
        for backoff in self
            .shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values_mut()
            .filter(|backoff| backoff.record.as_deref() == Some(route))
        {
            backoff.retry_at_ms = backoff.retry_at_ms.min(now);
        }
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
            return self.store().read(|c| local_gate(c, live));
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
            local_gate(tx, live)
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
        let key = basal_host::flow_scope::flow_route_key(flow, version);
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
        let retry_at_ms = self
            .shared
            .gate_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(run_id)?
            .retry_at_ms;
        (!timer_due(retry_at_ms, now, self.config.install_gate_retry_max))
            .then(|| Duration::from_millis(retry_at_ms.abs_diff(now)))
    }

    /// Records one more deferred check and returns how long the run now
    /// waits: `install_gate_retry`, doubled for each earlier deferred
    /// check in a row, at most `install_gate_retry_max`. `record` is the
    /// route whose missing access record is all the run waits for.
    pub(crate) fn back_off(&self, run_id: &str, record: Option<String>) -> Result<Duration> {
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
                record,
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

struct CopyRunApproval<'a> {
    package: &'a str,
    install_pin: bool,
    serving: bool,
    installed: bool,
    replaced: bool,
}

fn local_gate(conn: &Connection, live: &LiveRun) -> Result<Gate> {
    use crate::restore_at_rest::undo::denial::{RUN_DENIED, is_run_denied};

    if is_run_denied(conn, &live.run_id)? {
        return Ok(Gate::Revoked {
            cause: RevokeCause::AlreadyRevoked,
            detail: RUN_DENIED.into(),
        });
    }
    if crate::run_removal::removed(conn, live)? {
        return Ok(Gate::Removed);
    }
    let flow = &live.flow_id;
    let version = live.flow_version;
    if let Some(detail) = crate::install::revocation(conn, flow, version)? {
        return Ok(Gate::Revoked {
            cause: RevokeCause::AlreadyRevoked,
            detail,
        });
    }
    let (package, catalog, waiting): (Option<String>, bool, bool) = conn.query_row(
        "SELECT f.package, EXISTS(SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id
             AND c.package=f.package AND c.agent_id=f.owner),
             CASE WHEN f.approved_version IS NULL AND f.package IS NULL THEN EXISTS (
                 SELECT 1 FROM restored_customs r WHERE r.flow_id=f.flow_id) ELSE 0 END
         FROM flows f WHERE f.flow_id=?1",
        [flow],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if waiting {
        return Ok(Gate::Deferred);
    }
    let mut copy = None;
    let stored = if let (true, Some(package)) = (catalog, package.as_deref()) {
        // Card approvals attest older versions in history. A run whose pinned
        // id is on no card started under the approval of the installation, even
        // if a card has approved the version that serves now. It still needs its
        // older version's own manifest and kinds of ops to qualify for that approval.
        let row = conn.query_row(
            "SELECT i.code_hash, c.intent='on' AND c.detach_generation IS NULL
                    AND (c.approved_card_id IS NOT NULL OR c.approved_via IS 'catalog_install')
                    AND ((c.approved_card_id IS NOT NULL AND c.version IS i.version) OR EXISTS (
                        SELECT 1 FROM catalog_run_installs pin JOIN catalog_copy_history h
                          ON h.flow_id=pin.flow_id AND h.install_id=pin.install_id
                        WHERE pin.run_id=?3 AND pin.flow_id=c.flow_id AND h.version=i.version
                          AND h.code_hash=i.code_hash AND h.state='approved'
                     )),
                     c.intent='on' AND c.detach_generation IS NULL
                     AND (c.approved_card_id IS NOT NULL OR c.approved_via IS 'catalog_install')
                     AND EXISTS (SELECT 1 FROM catalog_run_installs pin WHERE pin.run_id=?3
                        AND pin.flow_id=c.flow_id AND NOT EXISTS (SELECT 1 FROM catalog_copy_cards a
                            WHERE a.flow_id=pin.flow_id AND a.install_id=pin.install_id)),
                      c.version IS i.version, i.revoked_at IS NOT NULL OR active.revoked_at IS NOT NULL,
                      active.version IS NOT NULL,
                     c.intent='on' AND c.detach_generation IS NULL AND c.detach_deferred IS NULL
                     AND c.approved_card_id IS NOT NULL AND c.version IS NOT i.version
                     AND EXISTS (SELECT 1 FROM catalog_run_installs pin JOIN flows f USING(flow_id)
                        WHERE pin.run_id=?3 AND pin.flow_id=c.flow_id AND pin.install_id<>c.serving_install_id
                           AND f.approved_version=c.version AND f.removed=0),
                      COALESCE(active.awaiting_local_check=1 OR i.awaiting_local_check=1,0)
              FROM catalog_copies c JOIN catalog_installs i USING(package)
               LEFT JOIN catalog_installs active ON active.package=c.package AND active.installed=1
              WHERE c.flow_id=?1 AND i.version=?2",
             params![flow, version, live.run_id],
             |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?,
                     r.get::<_, bool>(3)?, r.get::<_, bool>(4)?, r.get::<_, bool>(5)?, r.get::<_, bool>(6)?,
                     r.get::<_, bool>(7)?)),
         )
        .optional()?;
        if let Some((hash, by_card, install_pin, serving, revoked, installed, replaced, waiting)) =
            row
        {
            copy = Some(CopyRunApproval {
                package,
                install_pin,
                serving,
                installed,
                replaced,
            });
            Some((
                hash,
                installed && by_card,
                revoked,
                false,
                installed && waiting,
            ))
        } else {
            None
        }
    } else if let Some(package) = package.as_deref() {
        // The current instance may have advanced, but this run still depends
        // on the parent version that supplied its snapshot. The instance's
        // install id keeps that catalog version eligible across an update,
        // but only while the package is still installed.
        conn.query_row(
            "SELECT v.code_hash,
                    COALESCE(a.catalog_held=0 AND a.code_hash=v.code_hash AND a.state='approved', 0),
                    COALESCE(a.state='revoked', 0),
                    COALESCE(a.state='declined' AND a.code_hash=v.code_hash AND EXISTS(
                        SELECT 1 FROM package_personas p WHERE p.package=v.package AND p.version=v.version AND p.reason=?3
                       ), 0), 0
               FROM package_versions v LEFT JOIN package_approvals a USING(package, version)
               WHERE v.package=?1 AND v.version=?2
             UNION ALL
             SELECT i.code_hash,
                     active.version IS NOT NULL AND i.revoked_at IS NULL,
                     i.revoked_at IS NOT NULL OR active.revoked_at IS NOT NULL, 0,
                     active.version IS NOT NULL AND (active.awaiting_local_check=1 OR i.awaiting_local_check=1)
               FROM catalog_installs i JOIN instance_install_ids pin ON pin.version=i.version
               JOIN template_instances t ON t.flow_id=pin.flow_id
                LEFT JOIN catalog_installs active ON active.package=i.package AND active.installed=1
               WHERE i.package=?1 AND i.version=?2 AND pin.flow_id=?4
                 AND json_type(i.manifest,'$.params')='object'",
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
    let Some((hash, mut approved, parent_revoked, persona_held, waiting)) = stored else {
        return Ok(Gate::Deferred);
    };
    if parent_revoked {
        return Ok(Gate::Revoked {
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
        return Ok(Gate::Revoked {
            cause: RevokeCause::HashMismatch { core: stored, run },
            detail,
        });
    }
    // A card can approve an older install, but it cannot approve copied bytes
    // on this computer. Defer before treating a replaced approval as lost.
    if waiting {
        return Ok(Gate::Deferred);
    }
    let mut catalog_approval_lost = false;
    if let Some(copy) = copy {
        let by_install = copy.install_pin
            && copy.installed
            && (copy.serving
                || crate::catalog_consumer::catalog_install_covers_run(
                    conn,
                    copy.package,
                    version,
                    &hash,
                )?);
        approved |= by_install;
        catalog_approval_lost = copy.replaced && !approved;
    }
    if persona_held {
        return Ok(Gate::Revoked {
            cause: RevokeCause::PersonaBound,
            detail: format!("persona-approved package version {version} grants an unresolved op"),
        });
    }
    if (!approved && !catalog_approval_lost) || crate::agent_move::flow_held(conn, flow)? {
        return Ok(Gate::Deferred);
    }
    if catalog_approval_lost {
        // An unstarted run has no deadline. Cancel when its approval is gone
        // rather than waiting for an install id that will not serve it again.
        return Ok(Gate::Revoked {
            cause: RevokeCause::Unknown,
            detail: "the catalog copy no longer approves the run's pinned install".into(),
        });
    }
    if crate::restore_at_rest::home_wait::blocks_execution(conn, flow)? {
        // Unlike a transient install check, a home wait ends on a store update,
        // not an install-gate retry timer.
        return Err(CoreError::RestoreHomePending);
    }
    Ok(Gate::Open)
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod removal_tests;
