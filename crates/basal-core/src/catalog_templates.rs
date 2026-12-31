use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;

use crate::{
    Result, catalog_use,
    install::{Approved, InstallError},
    templates::Refusal,
};

pub(crate) fn has_history(conn: &Connection, package: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1
          AND CASE WHEN awaiting_local_check=1 AND NOT json_valid(manifest) THEN NULL
                   ELSE json_type(manifest,'$.params') END='object')",
        [package],
        |r| r.get(0),
    )?)
}

pub(crate) fn installed(conn: &Connection, package: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1 AND installed=1
          AND revoked_at IS NULL AND awaiting_local_check=0 AND json_type(manifest,'$.params')='object')",
        [package],
        |r| r.get(0),
    )?)
}

pub(crate) fn installed_waits(conn: &Connection, package: &str) -> Result<bool> {
    Ok(version_status(conn, package, None)?.is_some_and(|active| active.waiting))
}

#[derive(Clone, Copy)]
pub(crate) struct VersionStatus {
    pub(crate) version: u32,
    pub(crate) revoked: bool,
    pub(crate) waiting: bool,
}

impl VersionStatus {
    pub(crate) fn unchecked_history(self, active: Self) -> bool {
        self.waiting && !active.waiting && self.version != active.version
    }
}

/// Read state without opening a copied manifest. With no pin, read the installed row.
pub(crate) fn version_status(
    conn: &Connection,
    package: &str,
    pin: Option<u32>,
) -> Result<Option<VersionStatus>> {
    let read = |r: &rusqlite::Row<'_>| {
        Ok(VersionStatus {
            version: r.get(0)?,
            revoked: r.get(1)?,
            waiting: r.get(2)?,
        })
    };
    Ok(match pin {
        Some(version) => conn
            .prepare_cached(
                "SELECT version, revoked_at IS NOT NULL, awaiting_local_check
             FROM catalog_installs WHERE package=?1 AND version=?2",
            )?
            .query_row(params![package, version], read)
            .optional()?,
        None => conn
            .prepare_cached(
                "SELECT version, revoked_at IS NOT NULL, awaiting_local_check
             FROM catalog_installs WHERE package=?1 AND installed=1",
            )?
            .query_row([package], read)
            .optional()?,
    })
}

pub(crate) fn refuse_flow_version(
    conn: &Connection,
    flow: &str,
) -> std::result::Result<(), InstallError> {
    // Managed copies take precedence over local package instances. For a
    // template, don't apply a Catalog hold to a registered local package pin.
    let source = conn.prepare_cached(
        "WITH pinned AS (
            SELECT f.flow_id,f.package,f.owner,COALESCE(f.approved_version,m.version) AS version
            FROM flows f LEFT JOIN agent_move_pending m USING(flow_id)
            WHERE f.flow_id=?1 AND f.removed=0 AND f.package IS NOT NULL
         )
         SELECT f.package,i.version,i.revoked_at IS NOT NULL OR EXISTS(
             SELECT 1 FROM instance_revocations r WHERE r.flow_id=f.flow_id AND r.version=i.version
         ),i.awaiting_local_check
         FROM pinned f JOIN catalog_installs i ON i.package=f.package AND i.version=f.version
         WHERE EXISTS(SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id
                      AND c.package=f.package AND c.agent_id=f.owner)
            OR (EXISTS(SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id AND t.current_version=f.version)
                AND NOT EXISTS(SELECT 1 FROM package_versions p WHERE p.package=f.package AND p.version=f.version))",
    )?.query_row([flow], |r| Ok((r.get::<_, String>(0)?, VersionStatus {
        version: r.get(1)?, revoked: r.get(2)?, waiting: r.get(3)?,
    }))).optional()?;
    if let Some((package, pin)) = source {
        let active = version_status(conn, &package, None)?;
        if let Some(revoked) = Some(pin)
            .filter(|row| row.revoked)
            .or(active.filter(|row| row.revoked))
        {
            return Err(InstallError::Revoked {
                flow_id: flow.into(),
                version: revoked.version,
            });
        }
        if let Some(active) = active {
            if active.waiting {
                return Err(InstallError::CatalogCheckPending);
            }
            if pin.unchecked_history(active) {
                return Err(InstallError::CatalogPinNotInstalled);
            }
        }
    }
    Ok(())
}

pub(crate) fn select(
    conn: &Connection,
    package: &str,
    version: Option<u32>,
    catalog_name: Option<&str>,
) -> Result<std::result::Result<u32, Refusal>> {
    let active = version_status(conn, package, None)?;
    let named_pin = if let Some(version) = version {
        version_status(conn, package, Some(version))?
    } else {
        None
    };
    if active.is_some_and(|row| row.revoked) || named_pin.is_some_and(|row| row.revoked) {
        return Ok(Err(unavailable(
            conn,
            package,
            version,
            "version_revoked",
            "revoked",
        )?));
    }
    if active.is_some_and(|row| row.waiting) {
        return Ok(Err(local_check_pending()));
    }
    let template = active.is_some() && installed(conn, package)?;
    if let Some(name) = catalog_name
        && !template
    {
        return Ok(Err(Refusal {
            code: "not_found",
            detail: serde_json::Value::Null,
            message: Some(not_installed(conn, name)?),
        }));
    }
    if let Some(active) = active
        && version.is_none_or(|version| version == active.version)
    {
        return Ok(if !template {
            Err(Refusal {
                code: "package_not_template",
                detail: serde_json::Value::Null,
                message: None,
            })
        } else {
            Ok(active.version)
        });
    }
    let (code, reason) = match (version, named_pin, active) {
        (None, _, _) | (_, Some(_), None) => ("version_not_approved", "removed"),
        (_, Some(_), Some(_)) => ("version_not_approved", "not_installed"),
        _ => ("not_found", "not_installed"),
    };
    Ok(Err(unavailable(conn, package, version, code, reason)?))
}

fn local_check_pending() -> Refusal {
    Refusal {
        code: "restore_pending",
        detail: json!({"retryable": true}),
        message: Some(InstallError::CatalogCheckPending.to_string()),
    }
}

fn unavailable(
    conn: &Connection,
    package: &str,
    version: Option<u32>,
    code: &'static str,
    reason: &str,
) -> Result<Refusal> {
    let mut detail = json!({"template": package, "reason": reason, "source": "catalog"});
    if let Some(version) = version {
        detail["version"] = json!(version);
    }
    Ok(Refusal {
        code,
        detail,
        message: Some(match (reason, version) {
            ("not_installed", Some(version)) => {
                format!("Version {version} of {package:?} isn't installed on this computer.")
            }
            ("revoked", _) => {
                format!("{package:?} was withdrawn, so it can't be started any more.")
            }
            _ => not_installed(conn, package)?,
        }),
    })
}

/// The name in the Catalog of the package with the id `package`, or `None` for
/// an id that isn't made from such a name. A long name is cut and hashed in its
/// id (`map_name`), which leaves an underscore, and can't be told from it.
pub(crate) fn catalog_name(package: &str) -> Option<String> {
    let (scope, item) = package.split_once("--")?;
    (!item.contains('_')).then(|| format!("@{scope}/{item}"))
}

/// What a Fonso can do about a template that this computer doesn't have. It
/// can't install a package itself, so the sentence names the one to ask for,
/// and then the templates that are here.
pub(crate) fn not_installed(conn: &Connection, template: &str) -> Result<String> {
    let source = match catalog_name(template) {
        _ if template.starts_with('@') => {
            " A person can install it from the CortexKit Catalog.".to_owned()
        }
        Some(name) => format!(
            " If the CortexKit Catalog has it, it's the package {name}, which a person can install there."
        ),
        None => String::new(),
    };
    let here = crate::template_menu::offered_ids(conn)?;
    Ok(format!(
        "{template:?} isn't installed on this computer.{source} {here}"
    ))
}

pub(crate) fn get(conn: &Connection, package: &str, version: u32) -> Result<Option<Approved>> {
    read_payload(conn, package, version,
        "SELECT code_hash,script,manifest FROM checked_catalog_installs i
         WHERE package=?1 AND version=?2 AND i.revoked_at IS NULL AND json_type(manifest,'$.params')='object'
           AND EXISTS(SELECT 1 FROM checked_catalog_installs active
                      WHERE active.package=i.package AND active.installed=1 AND active.revoked_at IS NULL)")
}

pub(crate) fn get_for_restore_review(
    conn: &Connection,
    package: &str,
    version: u32,
) -> Result<Option<Approved>> {
    read_payload(
        conn,
        package,
        version,
        "SELECT code_hash,script,manifest FROM catalog_installs
         WHERE package=?1 AND version=?2 AND json_type(manifest,'$.params')='object'",
    )
}

fn read_payload(
    conn: &Connection,
    package: &str,
    version: u32,
    sql: &str,
) -> Result<Option<Approved>> {
    let row = conn
        .prepare_cached(sql)?
        .query_row(params![package, version], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()?;
    row.map(|(hash, script, manifest)| {
        Ok(Approved {
            version,
            code_hash: crate::model::digest(hash)?,
            script,
            manifest,
        })
    })
    .transpose()
}

pub(crate) fn live_for(conn: &Connection, package: &str, agent: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM template_instances t JOIN flows f USING(flow_id)
         JOIN catalog_installs i ON i.package=f.package AND i.version=t.current_version
         WHERE f.package=?1 AND f.owner=?2 AND f.removed=0 AND t.expiry_notified=0
           AND json_type(i.manifest,'$.params')='object')",
        params![package, agent],
        |r| r.get(0),
    )?)
}

/// Reports that an instance which is over was the last use of its Catalog
/// package by its agent. Call it once the instance no longer counts.
pub(crate) fn clear_last_use(tx: &Transaction<'_>, flow: &str) -> Result<()> {
    report_only_use(tx, flow, catalog_use::Change::Clear)
}

/// Reports that an instance which comes back is the first use of its Catalog
/// package by its agent. Call it before the instance counts again.
pub(crate) fn set_first_use(tx: &Transaction<'_>, flow: &str) -> Result<()> {
    report_only_use(tx, flow, catalog_use::Change::Set)
}

fn report_only_use(tx: &Transaction<'_>, flow: &str, change: catalog_use::Change) -> Result<()> {
    let user: Option<(String, String)> = tx
        .query_row(
            "SELECT f.package,f.owner FROM flows f JOIN template_instances t USING(flow_id)
         JOIN catalog_installs i ON i.package=f.package AND i.version=t.current_version
         WHERE f.flow_id=?1 AND f.owner IS NOT NULL AND json_type(i.manifest,'$.params')='object'",
            [flow],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((package, agent)) = user
        && !live_for(tx, &package, &agent)?
        && !crate::templates::ensured_live_for(tx, &package, &agent)?
    {
        catalog_use::append(tx, change, flow, &package, &agent)?;
    }
    Ok(())
}

const AGENT_INSTANCES: &str = "FROM flows f JOIN template_instances t USING(flow_id)
    JOIN catalog_installs i ON i.package=f.package AND i.version=t.current_version
    WHERE f.owner=?1 AND f.removed=0 AND t.expires_at>?2 AND json_type(i.manifest,'$.params')='object'";

pub(crate) fn has_agent_instances(conn: &Connection, agent: &str, now: i64) -> Result<bool> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {AGENT_INSTANCES})"),
        params![agent, now],
        |r| r.get(0),
    )?)
}

/// End every instance of an agent that is gone for good. Returns their flows.
pub(crate) fn end_agent_instances(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> Result<Vec<String>> {
    let ids = tx
        .prepare(&format!(
            "SELECT f.flow_id {AGENT_INSTANCES} ORDER BY f.flow_id"
        ))?
        .query_map(params![agent, now], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        crate::templates::end(tx, id, now)?;
        crate::packages::catalog_copies::stop_flow(tx, id)?;
    }
    Ok(ids)
}

pub(crate) fn end_instances(
    tx: &Transaction<'_>,
    package: &str,
    version: Option<u32>,
    generation: Option<i64>,
    now: i64,
) -> Result<Vec<String>> {
    let mut runs = Vec::new();
    for id in ending_instance_ids(tx, package, version, now)? {
        crate::templates::end(tx, &id, now)?;
        runs.extend(match generation {
            Some(generation) => crate::run_removal::capture_catalog(tx, &id, now, generation)?,
            None => crate::run_removal::capture(tx, &id, now)?,
        });
    }
    Ok(runs)
}

pub(crate) fn ending_instance_ids(
    tx: &Transaction<'_>,
    package: &str,
    version: Option<u32>,
    now: i64,
) -> Result<Vec<String>> {
    Ok(tx
        .prepare(
            "SELECT f.flow_id FROM flows f JOIN template_instances t USING(flow_id)
         JOIN catalog_installs i ON i.package=f.package AND i.version=t.current_version
         WHERE f.package=?1 AND f.removed=0 AND (?2 IS NULL OR t.current_version=?2)
           AND t.expires_at>?3 AND json_type(i.manifest,'$.params')='object' ORDER BY f.flow_id",
        )?
        .query_map(params![package, version, now], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?)
}
