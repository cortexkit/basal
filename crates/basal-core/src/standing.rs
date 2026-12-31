//! Stored installation facts for serving, work retention and historical previews.

use std::collections::HashSet;

use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key};
use rusqlite::{Connection, OptionalExtension, Row, params, types};

use crate::{
    CoreError, Result,
    install::Approved,
    model::digest,
    restore_at_rest::undo::denial::{denied, run_denied},
};

// Share the source joins. Scopes can join an older pinned version for work;
// the serving readers join at the approved version instead. Eligibility and
// precedence remain properties of the individual projections.
macro_rules! own_rows {
    ($from:literal, $at:literal) => {
        concat!(
            " FROM ",
            $from,
            " f JOIN installs i ON i.flow_id=f.flow_id",
            $at
        )
    };
}

macro_rules! registered_approval_matches {
    ($approval:literal, $version:literal) => {
        concat!(
            $approval,
            ".package=",
            $version,
            ".package AND ",
            $approval,
            ".version=",
            $version,
            ".version AND ",
            $approval,
            ".code_hash=",
            $version,
            ".code_hash"
        )
    };
}

macro_rules! package_rows {
    ($from:literal, $at:literal) => {
        concat!(
            " FROM ",
            $from,
            " JOIN instance_install_ids pin ON pin.flow_id=f.flow_id",
            $at,
            "
    JOIN package_versions v ON v.package=f.package AND v.version=pin.version
    JOIN package_approvals a ON ",
            registered_approval_matches!("a", "v")
        )
    };
}

macro_rules! template_rows {
    ($from:literal, $at:literal) => {
        concat!(
            " FROM ",
            $from,
            " JOIN template_instances t ON t.flow_id=f.flow_id
    JOIN instance_install_ids pin ON pin.flow_id=t.flow_id",
            $at,
            "
    JOIN catalog_installs i ON i.package=f.package AND i.version=pin.version"
        )
    };
}

macro_rules! copy_rows {
    ($from:literal, $version:literal) => {
        concat!(
            " FROM ",
            $from,
            "
    JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
    JOIN catalog_installs i ON i.package=c.package AND i.version=",
            $version
        )
    };
}

macro_rules! active_catalog {
    () => {
        "EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=i.package AND active.installed=1)"
    };
}

// SQLite authorizes every column in a SELECT * view, even inside EXISTS.
// Publishing a flow access record needs the installation state, never the script text.
macro_rules! checked_catalog {
    () => {
        "i.awaiting_local_check=0 AND EXISTS(SELECT 1 FROM catalog_installs active
          WHERE active.package=i.package AND active.installed=1
            AND active.awaiting_local_check=0 AND active.revoked_at IS NULL)"
    };
}

macro_rules! catalog_waiting {
    () => {
        "EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=i.package
          AND active.installed=1 AND (active.awaiting_local_check=1 OR i.awaiting_local_check=1))"
    };
}

macro_rules! active_catalog_revoked {
    () => {
        "EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=i.package
          AND active.installed=1 AND active.revoked_at IS NOT NULL)"
    };
}

// Match only the flow's own Catalog source and pin, never unrelated history.
// Keep removed/denied installs out of the wait so ordinary refusal rules apply.
fn waiting_catalog_pin(version: &str) -> String {
    format!(
        concat!("EXISTS(SELECT 1 FROM catalog_installs i
         JOIN catalog_installs active ON active.package=i.package AND active.installed=1
         WHERE catalog_flow.removed=0 AND i.package=catalog_flow.package AND i.version={version}
           AND i.revoked_at IS NULL AND active.revoked_at IS NULL
           AND (i.awaiting_local_check=1 OR active.awaiting_local_check=1)
           AND NOT EXISTS(SELECT 1 FROM instance_revocations r
                          WHERE r.flow_id=catalog_flow.flow_id AND r.version=i.version)
           AND (EXISTS(SELECT 1 FROM catalog_copies c
                       WHERE c.flow_id=catalog_flow.flow_id AND c.package=catalog_flow.package
                          AND c.agent_id=catalog_flow.owner AND NOT ", denied!("c.serving_install_id", "i.version"), ")
                 OR (EXISTS(SELECT 1 FROM instance_install_ids p JOIN template_instances t USING(flow_id)
                             WHERE p.flow_id=catalog_flow.flow_id AND p.version=i.version
                               AND NOT ", denied!("p.install_id", "p.version"), ")
                     AND NOT EXISTS(SELECT 1 FROM package_versions p
                                     WHERE p.package=catalog_flow.package AND p.version=i.version))))"),
        version = version
    )
}

/// A scheduler uses the flow's approved pin even while replacing an older schedule.
pub(crate) fn not_waiting_catalog(flow: &str) -> String {
    format!(
        "NOT EXISTS(SELECT 1 FROM flows catalog_flow WHERE catalog_flow.flow_id={flow} AND {})",
        waiting_catalog_pin("catalog_flow.approved_version")
    )
}

pub(crate) fn flow_catalog_wait(conn: &Connection, flow: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!("SELECT NOT ({})", not_waiting_catalog("?1")))?
        .query_row([flow], |r| r.get(0))?)
}

pub(crate) fn pin_catalog_wait(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 FROM flows catalog_flow WHERE catalog_flow.flow_id=?1 AND {})",
            waiting_catalog_pin("?2")
        ))?
        .query_row(params![flow, version], |r| r.get(0))?)
}

macro_rules! attached_copy {
    () => {
        "c.intent='on' AND c.detach_generation IS NULL"
    };
}

macro_rules! approved_copy {
    () => {
        concat!(
            attached_copy!(),
            " AND c.serving_install_id IS NOT NULL
          AND (c.approved_card_id IS NOT NULL OR c.approved_via='catalog_install')
          AND ",
            active_catalog!()
        )
    };
}

macro_rules! instance_revoked {
    ($version:literal) => {
        concat!(
            "EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=f.flow_id AND r.version=",
            $version,
            ")"
        )
    };
}

macro_rules! id_revoked {
    ($id:literal) => {
        concat!(
            "EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=",
            $id,
            ")"
        )
    };
}

macro_rules! own_previously_approved {
    () => {
        "i.approved_at IS NOT NULL"
    };
}

macro_rules! retained_work {
    ($live:expr, $history:expr) => {
        concat!(
            "SELECT flow_id,flow_version AS version FROM live_runs l",
            $live,
            " UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id)
     WHERE o.state<>'settled'",
            $history
        )
    };
}

// The predicates for one flow belong inside each source and work lookup, not
// just on the final result. The unary plus makes SQLite start the history
// lookup at the open obligations and look up their runs by run_id.
macro_rules! work_ctes {
    // At dispatch the live, admitted run itself retains this version and any
    // Catalog copy install it pinned. No other work can add a matching route.
    (dispatch, $live:literal, $history:literal) => {
        concat!(
            "work AS (
                SELECT l.run_id,l.flow_id,l.flow_version AS version FROM live_runs l
                WHERE l.run_id=?5 AND l.flow_id=?2 AND l.flow_version=?3 AND NOT ",
            run_denied!("l.run_id"),
            "), catalog_work AS (
                SELECT w.flow_id,w.version,p.install_id FROM work w
                JOIN catalog_run_installs p USING(run_id,flow_id)
            )"
        )
    };
    // Serving rows don't need a work lookup. Empty relations keep the same
    // source joins without opening any run or obligation tables.
    (serving, $live:literal, $history:literal) => {
        "work(flow_id, version) AS (SELECT NULL, NULL WHERE 0),
         catalog_work(flow_id, version, install_id) AS (SELECT NULL, NULL, NULL WHERE 0)"
    };
    ($projection:ident, $live:literal, $history:literal) => {
        concat!(
            "work AS (",
            retained_work!(
                concat!(" WHERE NOT ", run_denied!("l.run_id"), $live),
                concat!(" AND NOT ", run_denied!("h.run_id"), $history)
            ),
            "), catalog_work AS (
    SELECT l.flow_id,l.flow_version AS version,p.install_id
     FROM live_runs l JOIN catalog_run_installs p USING(run_id,flow_id) WHERE NOT ",
            run_denied!("l.run_id"),
            $live,
            "
)"
        )
    };
}

macro_rules! projected {
    (serving, $current:expr, $required:literal) => {
        $current
    };
    (kept, $current:expr, $required:literal) => {
        $required
    };
    (dispatch, $current:expr, $required:literal) => {
        projected!(all, $current, $required)
    };
    (all, $current:expr, $required:literal) => {
        concat!("((", $current, ") OR ", $required, ")")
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
            live: " AND l.flow_id=?2", history: " AND +h.flow_id=?2", flow: " AND f.flow_id=?2"
        )
    };
    ($projection:ident, $columns:expr, every flow) => {
        scope_facts!($projection, $columns, live: "", history: "", flow: "")
    };
    ($projection:ident, $columns:expr, live: $live:literal, history: $history:literal, flow: $flow:literal) => {
        concat!("WITH ", work_ctes!($projection, $live, $history), ", catalog_routes AS (
    SELECT flow_id,version,install_id,MAX(current) AS current,MAX(required) AS required FROM (
         SELECT f.flow_id,i.version,c.serving_install_id AS install_id,1 AS current,0 AS required",
         copy_rows!("flows f", "c.version"), "
          WHERE f.removed=0", $flow, " AND i.version=f.approved_version AND ", approved_copy!(),
          " AND ", checked_catalog!(), "
        UNION ALL SELECT flow_id,version,install_id,0,1 FROM catalog_work
    ) GROUP BY flow_id,version,install_id
), facts AS (
    SELECT f.flow_id,i.version,i.code_hash,i.install_id,i.author AS owner,i.manifest,
        NULL AS bindings,0 AS incarnation,COALESCE(f.approved_version=i.version,0) AS current,
        w.version IS NOT NULL AS required,1 AS approved,0 AS held,0 AS revoked,'own' AS source",
    own_rows!("flows", ""), "
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND f.package IS NULL AND i.revoked_at IS NULL AND i.install_id IS NOT NULL
      AND (i.state='approved' OR (i.state='superseded' AND ", own_previously_approved!(), "))
      AND ", projected!($projection, "f.approved_version=i.version", "w.version IS NOT NULL"), "
      AND (f.approved_version IS NOT NULL OR NOT EXISTS (
           SELECT 1 FROM restored_customs r WHERE r.flow_id=f.flow_id))
    UNION ALL
    SELECT f.flow_id,pin.version,v.code_hash,pin.install_id,f.owner,v.manifest,t.params,
        COALESCE(t.incarnation,0),COALESCE(f.approved_version=pin.version,0),
        w.version IS NOT NULL,a.state='approved',CASE WHEN a.catalog_held THEN 1 ELSE 0 END,0,'package'",
    package_rows!("flows f", ""), "
    LEFT JOIN template_instances t ON t.flow_id=f.flow_id
    LEFT JOIN work w ON w.flow_id=pin.flow_id AND w.version=pin.version
    WHERE f.removed=0", $flow, " AND (t.expires_at IS NULL OR t.expires_at>?1)
      AND ", projected!($projection, "f.approved_version=pin.version", "w.version IS NOT NULL"), "
      AND (a.state='approved' OR (a.state='pending' AND w.version IS NOT NULL))
      AND NOT ", id_revoked!("a.install_id"), "
      AND NOT ", instance_revoked!("pin.version"), "
    UNION ALL
    SELECT f.flow_id,pin.version,i.code_hash,pin.install_id,f.owner,i.manifest,t.params,
         t.incarnation,COALESCE(t.current_version=pin.version,0) AND (", checked_catalog!(), "),
         w.version IS NOT NULL,(", checked_catalog!(), "),0,0,'catalog_template'",
    template_rows!("flows f", ""), "
    LEFT JOIN work w ON w.flow_id=pin.flow_id AND w.version=pin.version
    WHERE f.removed=0", $flow, " AND t.expires_at>?1 AND i.revoked_at IS NULL
       AND ", projected!($projection, concat!("t.current_version=pin.version AND ", checked_catalog!()), "w.version IS NOT NULL"), "
      AND json_type(i.manifest,'$.params')='object'
      AND ", active_catalog!(), "
      AND NOT ", instance_revoked!("pin.version"), "
    UNION ALL
    SELECT r.flow_id,i.version,i.code_hash,r.install_id,c.agent_id,i.manifest,
         NULL,0,r.current,r.required,(", checked_catalog!(), "),0,0,'catalog_copy'",
    copy_rows!("catalog_routes r JOIN flows f USING(flow_id)", "r.version"), "
    WHERE i.revoked_at IS NULL", $flow, "
      AND ", projected!($projection, "r.current", "r.required"), "
      AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
  ) SELECT ", $columns, " FROM facts c WHERE NOT ", id_revoked!("c.install_id"),
            " AND NOT ", denied!("c.install_id", "c.version"))
    };
}

macro_rules! scope_columns {
    () => {
        "flow_id,version,code_hash,install_id,owner,manifest,bindings,incarnation,current,required,approved,held,revoked,source"
    };
}

mod status;
pub(crate) use status::{
    History, VersionStatus, instance_version, own_status, package_status, visit_holds,
};
mod display;
pub(crate) use display::approved_display_manifest;
mod movement;
pub(crate) use movement::{
    MoveProof, MovementApproval, UNKNOWN_HASH, catalog_serves_move, movement_approval,
    stored_package_hash, withdrawn_code,
};
pub(crate) mod preview;
mod retirement;
pub(crate) use retirement::live_versions;

const SCOPE_ALL: &str = scope_facts!(all, scope_columns!(), every flow);
macro_rules! scope_one_pin {
    () => {
        " AND c.version=?3 AND
          ((?4 IS NULL AND c.source<>'catalog_copy') OR (c.source='catalog_copy' AND c.install_id=?4))"
    };
}
const SCOPE_ONE: &str = concat!(
    scope_facts!(all, scope_columns!(), one flow),
    scope_one_pin!()
);
const SCOPE_DISPATCH: &str = concat!(
    scope_facts!(dispatch, scope_columns!(), one flow),
    scope_one_pin!()
);
pub(crate) const FLOW_ROUTES: &str =
    scope_facts!(all, "flow_id,version,install_id,source", one flow);

#[cfg(test)]
pub(crate) const SCOPE_SERVING: &str = scope_facts!(serving, scope_columns!(), one flow);
#[cfg(test)]
pub(crate) const SCOPE_KEPT: &str = scope_facts!(kept, scope_columns!(), one flow);

// Read the packaged flow's key first: the version is decoded even if neither
// packaged source has a matching row. A registered package needs no approval
// row or pin here; those affect scopes and recovery, not this lookup.
pub(crate) const PACKAGED_KEY: &str = concat!(
    "SELECT f.package,f.approved_version,",
    denied!("p.install_id", "p.version"),
    " FROM flows f
     LEFT JOIN instance_install_ids p ON p.flow_id=f.flow_id AND p.version=f.approved_version
     WHERE f.flow_id=?1 AND f.package IS NOT NULL AND f.approved_version IS NOT NULL
       AND f.removed=0 AND NOT ",
    instance_revoked!("f.approved_version")
);

macro_rules! template_approval {
    ($catalog:expr) => {
        concat!(
            "SELECT EXISTS(SELECT 1",
            template_rows!(
                "(SELECT ?1 AS package, ?3 AS flow_id) f",
                " AND pin.version=?2"
            ),
            " WHERE t.current_version=i.version AND i.revoked_at IS NULL
                     AND json_type(i.manifest,'$.params')='object' AND ",
            $catalog,
            ")"
        )
    };
}

pub(crate) const TEMPLATE_APPROVAL: &str = template_approval!(checked_catalog!());
const STORED_TEMPLATE_APPROVAL: &str = template_approval!(active_catalog!());

// UNION ALL streams the copy before the own install. Keep payload selection
// in this statement and decode only the first row.
pub(crate) const LOCAL_APPROVAL: &str = concat!(
    "SELECT 'catalog_copy',i.version,i.code_hash,i.script,i.manifest,NOT (",
    checked_catalog!(),
    "),",
    denied!("c.serving_install_id", "i.version"),
    copy_rows!("flows f", "c.version"),
    " WHERE f.flow_id=?1 AND i.version=f.approved_version AND f.removed=0
        AND i.revoked_at IS NULL AND ",
    attached_copy!(),
    " UNION ALL SELECT 'own',i.version,i.code_hash,i.script,i.manifest,0,",
    denied!("i.install_id", "i.version"),
    own_rows!("flows", " AND i.version=f.approved_version"),
    " WHERE f.flow_id=?1 AND i.state='approved'"
);

// Recovery prefers the Catalog copy because admission pins its runs to the
// copy's install. Keep held and revoked rows here: the flags explain the state
// of the route, but do not grant permission to run.
macro_rules! current_sql {
    ($held:literal, $revoked:literal) => { concat!(
    "WITH flow AS (
    SELECT flow_id,package,owner,approved_version FROM flows
     WHERE flow_id=?1 AND (removed=0 OR ?2) AND approved_version IS NOT NULL
), facts AS (
    SELECT 0 AS priority,'catalog_copy' AS source,f.approved_version AS version,i.code_hash,
        0 AS held,i.revoked_at IS NOT NULL AS revoked,c.serving_install_id AS install_id,
        ", catalog_waiting!(), " AS waiting,", active_catalog_revoked!(), " AS active_revoked",
    copy_rows!("flow f", "c.version"),
    " WHERE i.version=f.approved_version AND ", approved_copy!(), "
    UNION ALL SELECT 1,'package',f.approved_version,v.code_hash,a.catalog_held,
        a.state='revoked' OR ", instance_revoked!("f.approved_version"), ",pin.install_id,0,0",
    package_rows!("flow f", " AND pin.version=f.approved_version"),
    " WHERE a.state IN ('approved','revoked')
    UNION ALL SELECT 2,'catalog_template',f.approved_version,i.code_hash,0,
        i.revoked_at IS NOT NULL OR ", instance_revoked!("f.approved_version"), ",pin.install_id,",
        catalog_waiting!(), ",", active_catalog_revoked!(),
    template_rows!("flow f", " AND pin.version=f.approved_version"),
    " WHERE t.current_version=f.approved_version AND json_type(i.manifest,'$.params')='object'
      AND ", active_catalog!(), "
     UNION ALL SELECT 3,'own',f.approved_version,i.code_hash,0,i.revoked_at IS NOT NULL,i.install_id,0,0",
    own_rows!("flow", " AND i.version=f.approved_version"),
    " WHERE f.package IS NULL AND i.state='approved'
  ) SELECT s.source,s.version,s.code_hash,", $held, ",", $revoked, " OR ", id_revoked!("s.install_id"), ",s.install_id,",
       denied!("s.install_id", "s.version"), "
  FROM facts s ORDER BY s.priority LIMIT 1"
    ) };
}

pub(crate) const CURRENT: &str = current_sql!(
    "s.held OR (s.waiting AND NOT (s.revoked OR s.active_revoked))",
    "s.revoked OR s.active_revoked"
);
const STORED_CURRENT: &str = current_sql!("s.held", "s.revoked");

pub(crate) fn serving_packaged_approval(
    conn: &Connection,
    flow: &str,
) -> Result<Option<(Source, Approved)>> {
    Ok(match packaged_approval(conn, flow, false)? {
        PackagedApproval::Approved(source, approval) => Some((source, approval)),
        PackagedApproval::Missing | PackagedApproval::Unavailable => None,
    })
}

enum PackagedApproval {
    Missing,
    Unavailable,
    Approved(Source, Approved),
}

fn packaged_approval(conn: &Connection, flow: &str, for_review: bool) -> Result<PackagedApproval> {
    let key = conn
        .prepare_cached(PACKAGED_KEY)?
        .query_row([flow], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u32>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .optional()?;
    let Some((package, version, denied)) = key else {
        return Ok(PackagedApproval::Missing);
    };
    if denied {
        return Ok(PackagedApproval::Unavailable);
    }
    if let Some(approval) = crate::packages::get(conn, &package, version)? {
        return Ok(PackagedApproval::Approved(Source::Package, approval));
    }
    let matches_template = |sql| {
        conn.prepare_cached(sql)?
            .query_row(params![package, version, flow], |row| row.get::<_, bool>(0))
    };
    if for_review {
        if !matches_template(STORED_TEMPLATE_APPROVAL)? {
            return Ok(PackagedApproval::Missing);
        }
    } else if !matches_template(TEMPLATE_APPROVAL)? {
        return Ok(if matches_template(STORED_TEMPLATE_APPROVAL)? {
            PackagedApproval::Unavailable
        } else {
            PackagedApproval::Missing
        });
    }
    let approval = if for_review {
        crate::catalog_templates::get_for_restore_review(conn, &package, version)?
    } else {
        crate::catalog_templates::get(conn, &package, version)?
    };
    Ok(approval.map_or(PackagedApproval::Missing, |approval| {
        PackagedApproval::Approved(Source::CatalogTemplate, approval)
    }))
}

pub(crate) fn serving_approval(
    conn: &Connection,
    flow: &str,
) -> Result<Option<(Source, Approved)>> {
    approval(conn, flow, false)
}

pub(crate) fn approval_for_restore_review(
    conn: &Connection,
    flow: &str,
) -> Result<Option<(Source, Approved)>> {
    approval(conn, flow, true)
}

fn approval(conn: &Connection, flow: &str, for_review: bool) -> Result<Option<(Source, Approved)>> {
    match packaged_approval(conn, flow, for_review)? {
        PackagedApproval::Approved(source, approval) => return Ok(Some((source, approval))),
        PackagedApproval::Unavailable => return Ok(None),
        PackagedApproval::Missing => {}
    }
    let row = conn
        .prepare_cached(LOCAL_APPROVAL)?
        .query_row([flow], |row| {
            if row.get::<_, bool>(6)? || (!for_review && row.get::<_, bool>(5)?) {
                return Ok(None);
            }
            Ok(Some((
                row.get(0)?,
                row.get::<_, i64>(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            )))
        })
        .optional()?;
    row.flatten()
        .map(|(source, version, hash, script, manifest)| {
            let version = u32::try_from(version)
                .map_err(|_| CoreError::Corrupt(format!("version {version}")))?;
            Ok((
                source,
                Approved {
                    version,
                    code_hash: digest(hash)?,
                    script,
                    manifest,
                },
            ))
        })
        .transpose()
}

pub(crate) struct CurrentRow {
    pub source: Source,
    pub version: u32,
    pub hash: [u8; 32],
    pub held: bool,
    pub revoked: bool,
    pub denied: bool,
    pub install: Option<String>,
}

pub(crate) fn serving_current(conn: &Connection, flow: &str) -> Result<Option<CurrentRow>> {
    current(conn, flow, false, false)
}

pub(crate) fn current_for_restore_review(
    conn: &Connection,
    flow: &str,
) -> Result<Option<CurrentRow>> {
    current(conn, flow, true, false)
}

/// A departure tombstone does not itself revoke the approval underneath it.
pub(crate) fn approved_under_move_tombstone(conn: &Connection, flow: &str) -> Result<bool> {
    Ok(current(conn, flow, false, true)?.is_some_and(|row| !row.revoked))
}

fn current(
    conn: &Connection,
    flow: &str,
    for_review: bool,
    include_removed: bool,
) -> Result<Option<CurrentRow>> {
    let row = conn
        .prepare_cached(if for_review { STORED_CURRENT } else { CURRENT })?
        .query_row(params![flow, include_removed], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get::<_, bool>(6)?,
            ))
        })
        .optional()?;
    row.map(|(source, version, hash, held, revoked, install, denied)| {
        Ok(CurrentRow {
            source,
            version,
            hash: digest(hash)?,
            held: held && !denied,
            revoked: denied || revoked,
            denied,
            install,
        })
    })
    .transpose()
}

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
    let waiting = crate::restore_at_rest::home_wait::blocks_execution_sql("c.flow_id");
    Ok(conn
        .prepare_cached(&format!(
            "{SCOPE_ALL} AND NOT {waiting} ORDER BY flow_id,version,install_id"
        ))?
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

pub(crate) fn has_catalog_template_pin(
    conn: &Connection,
    flow: &str,
    version: u32,
) -> Result<bool> {
    Ok(conn
        .prepare_cached(concat!(
            "SELECT EXISTS(SELECT 1",
            template_rows!("flows f", " AND pin.version=?2"),
            " WHERE f.flow_id=?1)"
        ))?
        .query_row(params![flow, version], |row| row.get(0))?)
}

/// A dispatch is authorized while its non-denied run is still live.
pub(crate) fn scope_dispatch(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    catalog_install: Option<&str>,
    run: &str,
) -> Result<Option<ScopeRow>> {
    Ok(conn
        .prepare_cached(SCOPE_DISPATCH)?
        .query_row(params![now, flow, version, catalog_install, run], scope_row)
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
