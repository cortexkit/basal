//! Stored installation facts for a flow's current version and versions retained by work.

use std::collections::HashSet;

use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key};
use rusqlite::{Connection, OptionalExtension, Row, params, types};

use crate::Result;

// The predicates for one flow belong inside each source and work lookup, not
// just on the final result. The unary plus makes SQLite start the history
// lookup at the open obligations and look up their runs by run_id.
macro_rules! work_ctes {
    // Serving rows don't need a work lookup. Empty relations keep the same
    // source joins without opening any run or obligation tables.
    (serving, $live:literal, $history:literal) => {
        "work(flow_id, version) AS (SELECT NULL, NULL WHERE 0),
         catalog_work(flow_id, version, install_id) AS (SELECT NULL, NULL, NULL WHERE 0)"
    };
    ($projection:ident, $live:literal, $history:literal) => {
        concat!(
            "work AS (
    SELECT flow_id,flow_version AS version FROM live_runs l",
            $live,
            "
    UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id)
    WHERE o.state<>'settled'",
            $history,
            "
), catalog_work AS (
    SELECT l.flow_id,l.flow_version AS version,p.install_id
    FROM live_runs l JOIN catalog_run_installs p USING(run_id,flow_id)",
            $live,
            "
)"
        )
    };
}

macro_rules! projected {
    (serving, $current:literal, $required:literal) => {
        $current
    };
    (kept, $current:literal, $required:literal) => {
        $required
    };
    (all, $current:literal, $required:literal) => {
        concat!("(", $current, " OR ", $required, ")")
    };
}

// Status filters here are specific to scopes. In particular a pending package
// can retain a scope for its own work, but not get a scope for idle service.
// Group Catalog copy routes by install because the serving install can also be
// pinned by a live run. Keep both flags on that single row.
macro_rules! scope_facts {
    ($projection:ident, $columns:expr, one flow) => {
        scope_facts!(
            $projection, $columns,
            live: " WHERE l.flow_id=?2", history: " AND +h.flow_id=?2", flow: " AND f.flow_id=?2"
        )
    };
    ($projection:ident, $columns:expr, every flow) => {
        scope_facts!($projection, $columns, live: "", history: "", flow: "")
    };
    ($projection:ident, $columns:expr, live: $live:literal, history: $history:literal, flow: $flow:literal) => {
        concat!("WITH ", work_ctes!($projection, $live, $history), ", catalog_routes AS (
    SELECT flow_id,version,install_id,MAX(current) AS current,MAX(required) AS required FROM (
        SELECT f.flow_id,i.version,c.serving_install_id AS install_id,1 AS current,0 AS required
        FROM catalog_copies c JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
        JOIN catalog_installs i ON i.package=c.package AND i.version=c.version AND i.version=f.approved_version
        WHERE f.removed=0", $flow, " AND c.intent='on' AND c.serving_install_id IS NOT NULL
          AND (c.approved_card_id IS NOT NULL OR c.approved_via='catalog_install')
          AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=c.package AND active.installed=1)
          AND c.detach_generation IS NULL
        UNION ALL SELECT flow_id,version,install_id,0,1 FROM catalog_work
    ) GROUP BY flow_id,version,install_id
), facts AS (
    SELECT f.flow_id,i.version,i.code_hash,i.install_id,i.author AS owner,i.manifest,
        NULL AS bindings,0 AS incarnation,COALESCE(f.approved_version=i.version,0) AS current,
        w.version IS NOT NULL AS required,1 AS approved,0 AS held,0 AS revoked,'own' AS source
    FROM installs i JOIN flows f USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND f.package IS NULL AND i.revoked_at IS NULL AND i.install_id IS NOT NULL
      AND (i.state='approved' OR (i.state='superseded' AND i.approved_at IS NOT NULL))
      AND ", projected!($projection, "f.approved_version=i.version", "w.version IS NOT NULL"), "
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        COALESCE(t.incarnation,0),COALESCE(f.approved_version=i.version,0),
        w.version IS NOT NULL,a.state='approved',CASE WHEN a.catalog_held THEN 1 ELSE 0 END,0,'package'
    FROM instance_install_ids i JOIN flows f USING(flow_id)
    JOIN package_versions v ON v.package=f.package AND v.version=i.version
    JOIN package_approvals a ON a.package=v.package AND a.version=v.version AND a.code_hash=v.code_hash
    LEFT JOIN template_instances t USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND (t.expires_at IS NULL OR t.expires_at>?1)
      AND ", projected!($projection, "f.approved_version=i.version", "w.version IS NOT NULL"), "
      AND (a.state='approved' OR (a.state='pending' AND w.version IS NOT NULL))
      AND NOT EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=a.install_id)
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        t.incarnation,COALESCE(t.current_version=i.version,0),w.version IS NOT NULL,1,0,0,'catalog_template'
    FROM instance_install_ids i JOIN flows f USING(flow_id) JOIN template_instances t USING(flow_id)
    JOIN catalog_installs v ON v.package=f.package AND v.version=i.version
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND t.expires_at>?1 AND v.revoked_at IS NULL
      AND ", projected!($projection, "t.current_version=i.version", "w.version IS NOT NULL"), "
      AND json_type(v.manifest,'$.params')='object'
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=v.package AND active.installed=1)
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT r.flow_id,i.version,i.code_hash,r.install_id,c.agent_id,i.manifest,
        NULL,0,r.current,r.required,1,0,0,'catalog_copy'
    FROM catalog_routes r JOIN flows f USING(flow_id)
    JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
    JOIN catalog_installs i ON i.package=c.package AND i.version=r.version
    WHERE i.revoked_at IS NULL", $flow, "
      AND ", projected!($projection, "r.current", "r.required"), "
      AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
) SELECT ", $columns, " FROM facts c WHERE NOT EXISTS(
    SELECT 1 FROM revoked_install_ids r WHERE r.install_id=c.install_id
)")
    };
}

macro_rules! scope_columns {
    () => {
        "flow_id,version,code_hash,install_id,owner,manifest,bindings,incarnation,current,required,approved,held,revoked,source"
    };
}

const SCOPE_ALL: &str = concat!(
    scope_facts!(all, scope_columns!(), every flow),
    " ORDER BY flow_id,version,install_id"
);
const SCOPE_ONE: &str = concat!(
    scope_facts!(all, scope_columns!(), one flow),
    " AND c.version=?3 AND
      ((?4 IS NULL AND c.source<>'catalog_copy') OR (c.source='catalog_copy' AND c.install_id=?4))"
);
pub(crate) const FLOW_ROUTES: &str =
    scope_facts!(all, "flow_id,version,install_id,source", one flow);

#[cfg(test)]
pub(crate) const SCOPE_SERVING: &str = scope_facts!(serving, scope_columns!(), one flow);
#[cfg(test)]
pub(crate) const SCOPE_KEPT: &str = scope_facts!(kept, scope_columns!(), one flow);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Own,
    Package,
    CatalogCopy,
    CatalogTemplate,
}

impl types::FromSql for Source {
    fn column_result(value: types::ValueRef<'_>) -> types::FromSqlResult<Self> {
        match value.as_str()? {
            "own" => Ok(Self::Own),
            "package" => Ok(Self::Package),
            "catalog_copy" => Ok(Self::CatalogCopy),
            "catalog_template" => Ok(Self::CatalogTemplate),
            _ => Err(types::FromSqlError::InvalidType),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ScopeRow {
    pub flow: String,
    pub version: u32,
    pub hash: Vec<u8>,
    pub install: String,
    pub owner: Option<String>,
    pub manifest: String,
    pub bindings: Option<String>,
    pub incarnation: u64,
    pub current: bool,
    pub required: bool,
    pub approved: bool,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "Scopes are retained even while a package is held")
    )]
    pub held: bool,
    pub revoked: bool,
    pub source: Source,
}

#[cfg(test)]
thread_local! {
    /// Candidates read from SQLite on this thread, for tests that bound them.
    pub(crate) static CANDIDATES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn count_read() {
    #[cfg(test)]
    CANDIDATES_READ.with(|read| read.set(read.get() + 1));
}

pub(crate) fn scope_row(row: &Row<'_>) -> rusqlite::Result<ScopeRow> {
    count_read();
    Ok(ScopeRow {
        flow: row.get(0)?,
        version: row.get(1)?,
        hash: row.get(2)?,
        install: row.get(3)?,
        owner: row.get(4)?,
        manifest: row.get(5)?,
        bindings: row.get(6)?,
        incarnation: crate::store::read_unsigned(row, 7)?,
        current: row.get(8)?,
        required: row.get(9)?,
        approved: row.get(10)?,
        held: row.get(11)?,
        revoked: row.get(12)?,
        source: row.get(13)?,
    })
}

pub(crate) fn scope_all(conn: &Connection, now: i64) -> Result<Vec<ScopeRow>> {
    Ok(conn
        .prepare_cached(SCOPE_ALL)?
        .query_map([now], scope_row)?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn scope_one(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    catalog_install: Option<&str>,
) -> Result<Option<ScopeRow>> {
    Ok(conn
        .prepare_cached(SCOPE_ONE)?
        .query_row(params![now, flow, version, catalog_install], scope_row)
        .optional()?)
}

pub(crate) fn scope_route_keys(conn: &Connection, now: i64, flow: &str) -> Result<HashSet<String>> {
    Ok(conn
        .prepare_cached(FLOW_ROUTES)?
        .query_map(params![now, flow], |row| {
            count_read();
            let install: String = row.get(2)?;
            let source: Source = row.get(3)?;
            Ok(route_key(
                &row.get::<_, String>(0)?,
                row.get(1)?,
                (source == Source::CatalogCopy).then_some(install.as_str()),
            ))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// `catalog_install` is set for a version that a Catalog copy runs.
pub(crate) fn route_key(flow: &str, version: u32, catalog_install: Option<&str>) -> String {
    match catalog_install {
        Some(install) => catalog_flow_route_key(flow, version, install),
        None => flow_route_key(flow, version),
    }
}
