use rusqlite::{Connection, OptionalExtension, params};

use crate::Result;

/// A moved template instance can arrive without a code hash from older senders.
pub(crate) const UNKNOWN_HASH: [u8; 32] = [0; 32];

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MoveProof {
    Missing,
    /// The local version is approved but an older sender omitted its hash.
    /// The worker must check the carried settings before lifting the hold.
    CheckSettings,
    Approved,
}

pub(crate) struct MovementApproval {
    pub(crate) version: u32,
    pub(crate) proof: MoveProof,
    pub(crate) from_catalog: bool,
}

pub(crate) fn catalog_serves_move(
    conn: &Connection,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
) -> Result<bool> {
    Ok(catalog_move_pin(conn, flow_id, version, code_hash)? == Some((true, true)))
}

fn catalog_move_pin(
    conn: &Connection,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
) -> Result<Option<(bool, bool)>> {
    Ok(conn
        .query_row(
            concat!(
                "SELECT ",
                checked_catalog!(),
                ", (?4 OR i.code_hash=?3)
                FROM flows f JOIN template_instances t USING(flow_id)
               JOIN catalog_installs i ON i.package=f.package AND i.version=f.approved_version
                WHERE f.flow_id=?1 AND f.approved_version=?2
                 AND i.revoked_at IS NULL AND json_type(i.manifest,'$.params')='object' AND ",
                active_catalog!(),
                " AND NOT ",
                instance_revoked!("i.version")
            ),
            params![
                flow_id,
                version,
                code_hash.as_slice(),
                *code_hash == UNKNOWN_HASH
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}

pub(crate) fn movement_approval(
    conn: &Connection,
    flow_id: &str,
    package: Option<&str>,
    awaited_version: u32,
    code_hash: &[u8; 32],
) -> Result<MovementApproval> {
    if let Some(package) = package {
        if let Some((checked, hash_matches)) =
            catalog_move_pin(conn, flow_id, awaited_version, code_hash)?
            && (!checked || hash_matches)
        {
            return Ok(MovementApproval {
                version: awaited_version,
                proof: if checked {
                    MoveProof::Approved
                } else {
                    MoveProof::Missing
                },
                from_catalog: true,
            });
        }
        // A local ensure or instantiate can advance the approved version, so
        // the awaited hash applies only when the two versions still agree.
        return Ok(conn.query_row(
            concat!(
                "SELECT f.approved_version,(SELECT CASE
                      WHEN a.version<>?2 THEN 1
                      WHEN ?5 AND EXISTS(SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id) THEN 0
                      WHEN a.code_hash=?3 THEN 1
                    END FROM package_approvals a
                   JOIN package_versions v ON ",
                registered_approval_matches!("a", "v"),
                " WHERE a.package=?1 AND a.version=f.approved_version AND a.state='approved'
                     AND NOT ",
                instance_revoked!("a.version"),
                ") FROM flows f WHERE f.flow_id=?4"
            ),
            params![
                package,
                awaited_version,
                code_hash.as_slice(),
                flow_id,
                *code_hash == UNKNOWN_HASH
            ],
            |r| {
                Ok(MovementApproval {
                    version: r.get::<_, Option<u32>>(0)?.unwrap_or(awaited_version),
                    proof: match r.get::<_, Option<bool>>(1)? {
                        Some(true) => MoveProof::Approved,
                        Some(false) => MoveProof::CheckSettings,
                        None => MoveProof::Missing,
                    },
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
                proof: if r.get(0)? {
                    MoveProof::Approved
                } else {
                    MoveProof::Missing
                },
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
