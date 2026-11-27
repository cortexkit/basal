use rusqlite::{Connection, Transaction, params};

use crate::{Result, Runtime, install};

pub(crate) const DISABLED_BY: &str = "persona-off";
const DISABLED_REASON: &str = "persona_off";

pub(crate) fn instance_is_off(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM flows f JOIN package_personas p
              ON p.package=f.package AND p.version=f.approved_version
            JOIN persona_off o ON o.package=p.package AND o.persona_id=p.persona_id
            WHERE f.flow_id=?1
         )",
        [flow_id],
        |r| r.get(0),
    )?)
}

fn pause_instance(tx: &Transaction, flow_id: &str, now: i64) -> Result<bool> {
    install::disable_enabled(tx, flow_id, DISABLED_BY, DISABLED_REASON, now)
}

fn pause_instances(
    tx: &Transaction,
    package: &str,
    persona_id: &str,
    version: Option<u32>,
    now: i64,
) -> Result<usize> {
    let mut stmt = tx.prepare(
        "SELECT f.flow_id FROM flows f JOIN package_personas p
           ON p.package=f.package AND p.version=f.approved_version
         WHERE p.package=?1 AND p.persona_id=?2 AND (?3 IS NULL OR p.version=?3)
           AND f.state='enabled'",
    )?;
    let ids = stmt
        .query_map(params![package, persona_id, version], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut instances = 0;
    for id in ids {
        instances += usize::from(pause_instance(tx, &id, now)?);
    }
    Ok(instances)
}

pub(crate) fn record_attached(
    tx: &Transaction,
    package: &str,
    version: u32,
    persona_id: &str,
    now: i64,
) -> Result<()> {
    let off: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM persona_off WHERE package=?1 AND persona_id=?2)",
        params![package, persona_id],
        |r| r.get(0),
    )?;
    if off {
        pause_instances(tx, package, persona_id, Some(version), now)?;
    }
    Ok(())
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

fn resume_instances(tx: &Transaction, package: &str, persona_id: &str, now: i64) -> Result<usize> {
    let mut stmt = tx.prepare(
        "SELECT f.flow_id, f.removed OR EXISTS(
            SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id AND t.expires_at<=?4
         ) FROM flows f JOIN package_personas p
           ON p.package=f.package AND p.version=f.approved_version
         WHERE p.package=?1 AND p.persona_id=?2 AND f.disabled_by=?3 AND f.state='disabled'",
    )?;
    let instances = stmt
        .query_map(params![package, persona_id, DISABLED_BY, now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut resumed = 0;
    for (id, inactive) in instances {
        if inactive {
            // Remove the switch's stop without reopening the instance. The
            // next ensure or template renewal can resume its schedule then.
            install::restore_enable_flag(tx, &id)?;
        } else {
            resumed += usize::from(install::resume_disabled(tx, &id, now)?);
        }
    }
    Ok(resumed)
}

impl Runtime {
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
            let instances = if !changed {
                0
            } else if on {
                resume_instances(tx, package, persona_id, now)?
            } else {
                pause_instances(tx, package, persona_id, None, now)?
            };
            Ok(Some((changed, instances)))
        })?;
        if result.is_some_and(|(changed, _)| changed) {
            self.shared.signal.bump();
        }
        Ok(result)
    }
}
