use rusqlite::{Connection, OptionalExtension, params};

use crate::Result;

pub(crate) fn approved_display_manifest(
    conn: &Connection,
    package: &str,
    version: Option<u32>,
) -> Result<Option<String>> {
    // The requested Catalog version names the flow even if that version is
    // stale or revoked and can no longer serve runs.
    Ok(conn
        .prepare_cached(concat!(
            "SELECT manifest FROM (
                SELECT 1 AS registered,a.version AS version,v.manifest AS manifest
                FROM package_versions v JOIN package_approvals a ON ",
            registered_approval_matches!("a", "v"),
            " WHERE a.package=?1 AND a.state='approved'
                UNION ALL
                SELECT 0,version,manifest FROM catalog_installs WHERE package=?1 AND version=?2
             ) ORDER BY registered DESC,version DESC LIMIT 1",
        ))?
        .query_row(params![package, version], |r| r.get(0))
        .optional()?)
}

#[cfg(test)]
#[path = "display_tests.rs"]
mod tests;
