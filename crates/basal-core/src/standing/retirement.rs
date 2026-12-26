use rusqlite::Connection;

use crate::Result;

/// Versions considered at retirement, including work no longer serving.
pub(crate) fn live_versions(conn: &Connection, agent: &str) -> Result<Vec<(String, u32, bool)>> {
    Ok(conn
        .prepare(concat!(
            "WITH busy(flow_id,version) AS (",
            retained_work!("", ""),
            ")
             SELECT i.flow_id,i.version,COALESCE(f.approved_version=i.version,0)
             FROM installs i JOIN flows f USING(flow_id)
             WHERE i.author=?1 AND i.revoked_at IS NULL AND (i.state IN ('validated','approved') OR
                 (i.state='superseded' AND (i.flow_id,i.version) IN (SELECT flow_id,version FROM busy)))
             UNION ALL
             SELECT i.flow_id,i.version,COALESCE(f.approved_version=i.version,0)
             FROM instance_install_ids i JOIN flows f USING(flow_id)
             WHERE f.package IS NOT NULL AND f.owner=?1 AND (f.approved_version=i.version OR
                 ((i.flow_id,i.version) IN (SELECT flow_id,version FROM busy) AND NOT ",
            instance_revoked!("i.version"),
            ")) ORDER BY 1,2"
        ))?
        .query_map([agent], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

#[cfg(test)]
#[path = "retirement_tests.rs"]
mod tests;
