use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{Result, Runtime, install};

pub(crate) const DISABLED_BY: &str = "persona-off";
const DISABLED_REASON: &str = "persona_off";

/// Whether every persona bound to a package version is off. NULL means the
/// version has no bindings.
fn version_is_off_sql(package: &str, version: &str) -> String {
    format!(
        "(SELECT MIN(o.persona_id IS NOT NULL) FROM package_personas b
             LEFT JOIN persona_off o ON o.package=b.package AND o.persona_id=b.persona_id
             WHERE b.package={package} AND b.version={version})"
    )
}

/// Whether the persona switch holds the flow, for a query whose `f` has the
/// columns of `flows`. A flow that names its persona follows that one alone.
pub(crate) fn instance_is_off_sql() -> String {
    format!(
        "CASE WHEN f.package IS NULL OR f.approved_version IS NULL THEN 0
              WHEN f.persona_id IS NOT NULL THEN EXISTS(SELECT 1 FROM persona_off o
                  WHERE o.package=f.package AND o.persona_id=f.persona_id)
              ELSE COALESCE({},0) END",
        version_is_off_sql("f.package", "f.approved_version")
    )
}

pub(crate) fn instance_is_off(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn
        .query_row(
            &format!(
                "SELECT {} FROM flows f WHERE f.flow_id=?1",
                instance_is_off_sql()
            ),
            [flow_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

/// `None` means the version has no bindings; `Some(true)` means all are off.
pub(crate) fn version_is_off(
    conn: &Connection,
    package: &str,
    version: u32,
) -> Result<Option<bool>> {
    Ok(conn.query_row(
        &format!("SELECT {}", version_is_off_sql("?1", "?2")),
        params![package, version],
        |r| r.get(0),
    )?)
}

fn pause_instance(tx: &Transaction, flow_id: &str, now: i64) -> Result<bool> {
    install::disable_enabled(tx, flow_id, DISABLED_BY, DISABLED_REASON, now)
}

/// While the persona is off, the end of another stop must not start the flow.
/// The switch's own stop replaces it instead, so switching the persona on
/// resumes the flow. Returns whether the persona is off.
pub(crate) fn keeps_stopped(tx: &Transaction, flow_id: &str, now: i64) -> Result<bool> {
    if !instance_is_off(tx, flow_id)? {
        return Ok(false);
    }
    tx.execute(
        "UPDATE flows SET disabled_by=?2,disabled_reason=?3,disabled_at=?4
         WHERE flow_id=?1 AND state='disabled' AND disabled_by IS NOT ?2
           AND disabled_by IS NOT ?5",
        params![
            flow_id,
            DISABLED_BY,
            DISABLED_REASON,
            now,
            crate::restore_at_rest::RESTORE_HOLD
        ],
    )?;
    Ok(true)
}

/// Reconcile an instance after saving its new version and schedule.
pub(crate) fn reconcile_instance(tx: &Transaction, flow_id: &str, now: i64) -> Result<()> {
    if instance_is_off(tx, flow_id)? {
        pause_instance(tx, flow_id, now)?;
    } else {
        let persona_disabled: bool = tx.query_row(
            "SELECT COALESCE(disabled_by=?2,0) FROM flows WHERE flow_id=?1",
            params![flow_id, DISABLED_BY],
            |r| r.get(0),
        )?;
        if persona_disabled {
            install::resume_disabled(tx, flow_id, now)?;
        }
    }
    Ok(())
}

fn reconcile_bound_instances(
    tx: &Transaction,
    package: &str,
    persona_id: &str,
    version: Option<u32>,
    now: i64,
    operator_switch: bool,
) -> Result<usize> {
    let mut stmt = tx.prepare(
        "SELECT f.flow_id, f.state='disabled', f.removed OR EXISTS(
            SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id AND t.expires_at<=?5
         ) FROM flows f JOIN package_personas p
           ON p.package=f.package AND p.version=f.approved_version
         WHERE p.package=?1 AND p.persona_id=?2 AND (?3 IS NULL OR p.version=?3)
           AND (f.persona_id=?2 OR f.persona_id IS NULL)
           AND (f.state='enabled' OR (f.state='disabled' AND f.disabled_by=?4))",
    )?;
    let instances = stmt
        .query_map(
            params![package, persona_id, version, DISABLED_BY, now],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, bool>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut changed = 0;
    for (id, disabled, inactive) in instances {
        let off = instance_is_off(tx, &id)?;
        if operator_switch
            && disabled
            && !off
            && crate::restore_at_rest::home_wait::blocks_execution(tx, &id)?
        {
            // The person's switch applies to the pair, but does not confirm
            // this copy's owner or lift its recorded pause.
            continue;
        }
        let owner = if operator_switch {
            crate::agent_move::restored_use::flow_owner(tx, &id)?
        } else {
            None
        };
        let toggled = if off {
            let paused = pause_instance(tx, &id, now)?;
            changed += usize::from(paused);
            paused
        } else if disabled && inactive {
            // Remove the switch's stop without reopening the instance. The
            // next ensure or template renewal can resume its schedule then.
            install::restore_enable_flag(tx, &id, now)? != install::EnableChange::Unchanged
        } else if disabled {
            // Attaching a binding still needs confirmation before it can
            // release an existing copy's pause.
            if crate::restore_at_rest::home_wait::blocks_execution(tx, &id)?
                && crate::replacement_stop::read(tx, &id)?.is_none()
            {
                return Err(crate::CoreError::RestoreHomePending);
            }
            let result = install::resume_disabled(tx, &id, now)?;
            // Lifting the persona pause is a local edit even if the copy
            // stays paused because this computer was replaced.
            changed += usize::from(result == install::EnableChange::Enabled);
            result != install::EnableChange::Unchanged
        } else {
            false
        };
        if toggled {
            crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
        }
    }
    Ok(changed)
}

pub(crate) fn record_attached(
    tx: &Transaction,
    package: &str,
    version: u32,
    persona_id: &str,
    now: i64,
) -> Result<()> {
    // A new binding can start or end a pause for instances without a named persona.
    reconcile_bound_instances(tx, package, persona_id, Some(version), now, false)?;
    Ok(())
}

impl Runtime {
    pub fn pending_persona_versions(&self, package: &str, persona_id: &str) -> Result<Vec<u32>> {
        self.store().read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT version FROM package_personas JOIN package_approvals USING(package,version)
                 WHERE package=?1 AND persona_id=?2 AND state='pending' ORDER BY version",
            )?;
            Ok(stmt
                .query_map(params![package, persona_id], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    /// `None` means the version left the pending sweep; `Some(true)` means a
    /// newer version of the package is already approved.
    pub fn pending_persona_version_is_stale(
        &self,
        package: &str,
        persona_id: &str,
        version: u32,
    ) -> Result<Option<bool>> {
        self.store().read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM package_approvals n
                         WHERE n.package=p.package AND n.version>p.version AND n.state='approved')
                     FROM package_approvals p JOIN package_personas USING(package,version)
                     WHERE p.package=?1 AND persona_id=?2 AND p.version=?3 AND p.state='pending'",
                    params![package, persona_id, version],
                    |r| r.get(0),
                )
                .optional()?)
        })
    }

    /// Switch a bound pair as an admitted operator. Returns whether the off
    /// record changed and how many instances were switched, or `None` for an
    /// unbound pair.
    pub fn switch_persona(
        &self,
        package: &str,
        persona_id: &str,
        on: bool,
        operator: &str,
    ) -> Result<Option<(bool, usize)>> {
        let now = self.config().clock.now_ms();
        let result = self.store().write(|tx| {
            let bound: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM package_personas WHERE package=?1 AND persona_id=?2)",
                params![package, persona_id],
                |r| r.get(0),
            )?;
            if !bound {
                return Ok(None);
            }
            let changed = if on {
                tx.execute(
                    "DELETE FROM persona_off WHERE package=?1 AND persona_id=?2",
                    params![package, persona_id],
                )?
            } else {
                tx.execute(
                    "INSERT INTO persona_off (package,persona_id,off_by,off_at) VALUES (?1,?2,?3,?4)
                     ON CONFLICT (package,persona_id) DO NOTHING",
                    params![package, persona_id, operator, now],
                )?
            } != 0;
            let instances = if changed {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                reconcile_bound_instances(tx, package, persona_id, None, now, true)?
            } else {
                0
            };
            Ok(Some((changed, instances)))
        })?;
        if result.is_some_and(|(changed, _)| changed) {
            self.shared.signal.bump();
        }
        Ok(result)
    }
}
