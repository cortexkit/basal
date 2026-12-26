use rusqlite::{Connection, OptionalExtension, params};

use crate::Result;

/// A moved template instance can arrive without a code hash from older senders.
pub(crate) const UNKNOWN_HASH: [u8; 32] = [0; 32];

pub(crate) struct MovementApproval {
    pub(crate) version: u32,
    pub(crate) approved: bool,
    pub(crate) from_catalog: bool,
}

pub(crate) fn catalog_serves_move(
    conn: &Connection,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
) -> Result<bool> {
    Ok(conn.query_row(
        concat!(
            "SELECT EXISTS(SELECT 1 FROM flows f JOIN template_instances t USING(flow_id)
               JOIN catalog_installs i ON i.package=f.package AND i.version=f.approved_version
               WHERE f.flow_id=?1 AND f.approved_version=?2 AND (?4 OR i.code_hash=?3)
                 AND i.revoked_at IS NULL AND json_type(i.manifest,'$.params')='object' AND ",
            active_catalog!(),
            " AND NOT ",
            instance_revoked!("i.version"),
            ")"
        ),
        params![
            flow_id,
            version,
            code_hash.as_slice(),
            *code_hash == UNKNOWN_HASH
        ],
        |r| r.get(0),
    )?)
}

pub(crate) fn movement_approval(
    conn: &Connection,
    flow_id: &str,
    package: Option<&str>,
    awaited_version: u32,
    code_hash: &[u8; 32],
) -> Result<MovementApproval> {
    if let Some(package) = package {
        if catalog_serves_move(conn, flow_id, awaited_version, code_hash)? {
            return Ok(MovementApproval {
                version: awaited_version,
                approved: true,
                from_catalog: true,
            });
        }
        // A local ensure or instantiate can advance the approved version, so
        // the awaited hash applies only when the two versions still agree.
        return Ok(conn.query_row(
            concat!(
                "SELECT f.approved_version,EXISTS(SELECT 1 FROM package_approvals a
                   JOIN package_versions v ON ",
                registered_approval_matches!("a", "v"),
                " WHERE a.package=?1 AND a.version=f.approved_version AND a.state='approved'
                     AND (a.version<>?2 OR a.code_hash=?3) AND NOT ",
                instance_revoked!("a.version"),
                ") FROM flows f WHERE f.flow_id=?4"
            ),
            params![package, awaited_version, code_hash.as_slice(), flow_id],
            |r| {
                Ok(MovementApproval {
                    version: r.get::<_, Option<u32>>(0)?.unwrap_or(awaited_version),
                    approved: r.get(1)?,
                    from_catalog: false,
                })
            },
        )?);
    }
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM installs i JOIN flows f USING(flow_id)
           WHERE i.flow_id=?1 AND i.version=?2 AND i.code_hash=?3 AND i.state='approved'
             AND i.revoked_at IS NULL AND f.approved_version=i.version)",
        params![flow_id, awaited_version, code_hash.as_slice()],
        |r| {
            Ok(MovementApproval {
                version: awaited_version,
                approved: r.get(0)?,
                from_catalog: false,
            })
        },
    )?)
}

// Export also preserves code that is no longer approved. Neither of these
// lookups is evidence that the version can run here.
pub(crate) fn stored_package_hash(conn: &Connection, flow_id: &str) -> Result<Option<Vec<u8>>> {
    Ok(conn
        .query_row(
            "SELECT p.code_hash FROM flows f JOIN package_versions p ON p.package=f.package AND p.version=f.approved_version WHERE f.flow_id=?1
             UNION ALL
             SELECT i.code_hash FROM flows f JOIN catalog_installs i ON i.package=f.package AND i.version=f.approved_version WHERE f.flow_id=?1",
            [flow_id],
            |r| r.get(0),
        )
        .optional()?)
}

pub(crate) struct WithdrawnCode {
    pub(crate) version: i64,
    pub(crate) script: String,
    pub(crate) manifest: String,
}

pub(crate) fn withdrawn_code(conn: &Connection, flow_id: &str) -> Result<Option<WithdrawnCode>> {
    let instance: Option<(Option<String>, i64)> = conn
        .query_row(
            "SELECT f.package,t.current_version FROM template_instances t JOIN flows f USING(flow_id)
             WHERE t.flow_id=?1 AND f.approved_version IS NULL AND t.current_version IS NOT NULL",
            [flow_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((package, version)) = instance else {
        return Ok(None);
    };
    Ok(conn
        .query_row(
            "SELECT script,manifest FROM package_versions WHERE package=?1 AND version=?2
             UNION ALL SELECT script,manifest FROM catalog_installs WHERE package=?1 AND version=?2
             UNION ALL SELECT script,manifest FROM run_snapshots WHERE flow_id=?3 AND flow_version=?2
             LIMIT 1",
            params![package, version, flow_id],
            |r| {
                Ok(WithdrawnCode {
                    version,
                    script: r.get(0)?,
                    manifest: r.get(1)?,
                })
            },
        )
        .optional()?)
}

#[cfg(test)]
#[path = "movement_tests.rs"]
mod tests;
