//! Test-only parity baseline for the scope and approval source readers.
//!
//! Every function in `reference` below holds its own copy of one old reader's SQL,
//! call chain and row decoding, and labels the branch that produced each answer
//! with its source. The matrix in this file compares each production reader with
//! its own reference, never with another reader. Production changes to the shared
//! source query must keep matching these references. The Catalog readers also
//! distinguish a retained run's identity from permission to publish a route
//! or admit more work after the package is removed.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use basal_host::flow_scope::{
    FlowScope, RegisteredScope, ScopedRoutes, basal_principal, catalog_flow_route_key,
    flow_route_key,
};
use basal_host::transport::{Transport, WireError};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::admission::{Admission, AdmitContext};
use crate::flow_scope::source;
use crate::install;
use crate::packages;
use crate::rate::{RateLimits, Take};
use crate::runtime_authorization_regressions::{TestRuntime, connection};
use crate::serving_install;
use crate::{CoreError, Runtime, standing};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Source {
    Own,
    Package,
    CatalogCopy,
    CatalogTemplate,
}

impl From<standing::Source> for Source {
    fn from(source: standing::Source) -> Self {
        match source {
            standing::Source::Own => Self::Own,
            standing::Source::Package => Self::Package,
            standing::Source::CatalogCopy => Self::CatalogCopy,
            standing::Source::CatalogTemplate => Self::CatalogTemplate,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Labelled<T> {
    pub source: Source,
    pub value: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CandidateView {
    pub flow: String,
    pub version: u32,
    pub hash: Vec<u8>,
    pub install: String,
    pub owner: Option<String>,
    pub manifest: String,
    pub bindings: Option<String>,
    pub incarnation: u64,
    pub required: bool,
    pub approved: bool,
    pub instance: bool,
    pub catalog: bool,
}

impl CandidateView {
    fn from_source(c: &source::Candidate) -> Self {
        Self {
            flow: c.flow.clone(),
            version: c.version,
            hash: c.hash.clone(),
            install: c.install.clone(),
            owner: c.owner.clone(),
            manifest: c.manifest.clone(),
            bindings: c.bindings.clone(),
            incarnation: c.incarnation,
            required: c.required,
            approved: c.approved,
            instance: c.instance,
            catalog: c.catalog,
        }
    }

    fn route_key(&self) -> String {
        match self.catalog_install() {
            Some(install) => catalog_flow_route_key(&self.flow, self.version, install),
            None => flow_route_key(&self.flow, self.version),
        }
    }

    fn catalog_install(&self) -> Option<&str> {
        self.catalog.then_some(self.install.as_str())
    }
}

fn same_candidate(a: &CandidateView, b: &CandidateView) -> bool {
    a.flow == b.flow
        && a.version == b.version
        && a.hash == b.hash
        && a.install == b.install
        && a.owner == b.owner
        && a.manifest == b.manifest
        && a.bindings == b.bindings
        && a.incarnation == b.incarnation
        && a.required == b.required
        && a.approved == b.approved
        && a.instance == b.instance
        && a.catalog == b.catalog
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ApprovalView {
    pub version: u32,
    pub code_hash: [u8; 32],
    pub script: String,
    pub manifest: String,
}

impl ApprovalView {
    fn from_approved(a: &install::Approved) -> Self {
        Self {
            version: a.version,
            code_hash: a.code_hash,
            script: a.script.clone(),
            manifest: a.manifest.clone(),
        }
    }
}

fn same_approval(a: &ApprovalView, b: &ApprovalView) -> bool {
    a.version == b.version
        && a.code_hash == b.code_hash
        && a.script == b.script
        && a.manifest == b.manifest
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServingView {
    pub version: u32,
    pub code_hash: [u8; 32],
    pub held: bool,
    pub revoked: bool,
    pub catalog_install: Option<String>,
    pub route: String,
}

impl ServingView {
    fn from_serving(s: &serving_install::ServingInstall) -> Self {
        Self {
            version: s.version,
            code_hash: s.code_hash,
            held: s.held,
            revoked: s.revoked,
            catalog_install: s.catalog_install.clone(),
            route: s.route.clone(),
        }
    }
}

fn same_serving(a: &ServingView, b: &ServingView) -> bool {
    a.version == b.version
        && a.code_hash == b.code_hash
        && a.held == b.held
        && a.revoked == b.revoked
        && a.catalog_install == b.catalog_install
        && a.route == b.route
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ErrorKind {
    Store,
    TerminalConstraint,
    Cut,
    RunRecordTooLarge,
    OwnerLost,
    NoSuchRun,
    WrongState,
    Corrupt,
    Worker,
    Invalid,
    Unavailable,
    AgentHeld,
    RestoreHomePending,
    SlotBusy,
    Timeout,
}

fn error_kind(error: &CoreError) -> ErrorKind {
    match error {
        CoreError::Store(_) | CoreError::StoreFault { .. } => ErrorKind::Store,
        CoreError::TerminalConstraint(_) => ErrorKind::TerminalConstraint,
        CoreError::Cut => ErrorKind::Cut,
        CoreError::RunRecordTooLarge { .. } => ErrorKind::RunRecordTooLarge,
        CoreError::OwnerLost { .. } => ErrorKind::OwnerLost,
        CoreError::NoSuchRun(_) => ErrorKind::NoSuchRun,
        CoreError::WrongState { .. } => ErrorKind::WrongState,
        CoreError::Corrupt(_) => ErrorKind::Corrupt,
        CoreError::Worker(_) => ErrorKind::Worker,
        CoreError::Invalid(_) => ErrorKind::Invalid,
        CoreError::Unavailable(_) => ErrorKind::Unavailable,
        CoreError::AgentHeld(_) => ErrorKind::AgentHeld,
        CoreError::RestoreHomePending => ErrorKind::RestoreHomePending,
        CoreError::SlotBusy { .. } => ErrorKind::SlotBusy,
        CoreError::Timeout { .. } => ErrorKind::Timeout,
    }
}

type Outcome<T> = std::result::Result<T, ErrorKind>;

fn classify<T>(r: crate::Result<T>) -> Outcome<T> {
    r.map_err(|e| error_kind(&e))
}

/// Test-only copies of the old readers. The production source modules are not
/// imported here, so no reference can call a production source reader, reuse a
/// production SQL constant, or pick up a later change to production decoding.
mod reference {
    use super::{ApprovalView, CandidateView, Labelled, ServingView, Source};
    use crate::{CoreError, Result};
    use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key};
    use rusqlite::{Connection, OptionalExtension, params};
    use std::collections::HashSet;

    // Same text as `candidates!` in flow_scope_source.rs, with a 13th column in
    // each UNION ALL arm that names the branch. The outer filters, predicates and
    // parameter positions are unchanged.
    macro_rules! ref_candidates {
        (one flow: $columns:literal) => {
            ref_candidates!(
                $columns,
                live: " WHERE l.flow_id=?2",
                history: " AND +h.flow_id=?2",
                flow: " AND f.flow_id=?2"
            )
        };
        ($columns:literal, live: $live:literal, history: $history:literal, flow: $flow:literal) => {
            concat!(
                "WITH work AS (
    SELECT flow_id,flow_version AS version FROM live_runs l",
                $live,
                "
    UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id)
        WHERE o.state<>'settled'",
                $history,
                "
), catalog_work AS (
    SELECT DISTINCT l.flow_id,l.flow_version AS version,p.install_id
    FROM live_runs l JOIN catalog_run_installs p USING(run_id,flow_id)",
                $live,
                "
), catalog_routes AS (
    SELECT f.flow_id,i.version,c.serving_install_id AS install_id
    FROM catalog_copies c JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
    JOIN catalog_installs i ON i.package=c.package AND i.version=c.version AND i.version=f.approved_version
    WHERE f.removed=0",
                $flow,
                " AND c.intent='on' AND c.serving_install_id IS NOT NULL
      AND (c.approved_card_id IS NOT NULL OR c.approved_via='catalog_install')
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=c.package AND active.installed=1)
      AND c.detach_generation IS NULL
    UNION SELECT flow_id,version,install_id FROM catalog_work
), candidates AS (
    SELECT f.flow_id,i.version,i.code_hash,i.install_id,i.author AS owner,i.manifest,
        NULL AS bindings,0 AS incarnation,w.version IS NOT NULL AS required,1 AS approved,0 AS instance,0 AS catalog,0 AS ref_source
    FROM installs i JOIN flows f USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0",
                $flow,
                " AND f.package IS NULL AND i.revoked_at IS NULL AND i.install_id IS NOT NULL
      AND (i.state='approved' OR (i.state='superseded' AND i.approved_at IS NOT NULL))
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        COALESCE(t.incarnation,0),w.version IS NOT NULL,a.state='approved',1,0,1
    FROM instance_install_ids i JOIN flows f USING(flow_id)
    JOIN package_versions v ON v.package=f.package AND v.version=i.version
    JOIN package_approvals a ON a.package=v.package AND a.version=v.version AND a.code_hash=v.code_hash
    LEFT JOIN template_instances t USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0",
                $flow,
                " AND (t.expires_at IS NULL OR t.expires_at>?1)
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
      AND (a.state='approved' OR (a.state='pending' AND w.version IS NOT NULL))
       AND NOT EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=a.install_id)
       AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        t.incarnation,w.version IS NOT NULL,1,1,0,2
    FROM instance_install_ids i JOIN flows f USING(flow_id) JOIN template_instances t USING(flow_id)
    JOIN catalog_installs v ON v.package=f.package AND v.version=i.version
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0",
                $flow,
                " AND t.expires_at>?1 AND v.revoked_at IS NULL
      AND (t.current_version=i.version OR w.version IS NOT NULL)
      AND json_type(v.manifest,'$.params')='object'
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=v.package AND active.installed=1)
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT r.flow_id,i.version,i.code_hash,r.install_id,c.agent_id,i.manifest,
        NULL,0,w.install_id IS NOT NULL,
        EXISTS(SELECT 1 FROM catalog_installs installed WHERE installed.package=c.package
               AND installed.installed=1 AND installed.revoked_at IS NULL),1,1,3
    FROM catalog_routes r JOIN flows f USING(flow_id)
    JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
    JOIN catalog_installs i ON i.package=c.package AND i.version=r.version
    LEFT JOIN catalog_work w ON w.flow_id=r.flow_id AND w.version=r.version AND w.install_id=r.install_id
    WHERE i.revoked_at IS NULL",
                $flow,
                "
      AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
) SELECT ",
                $columns,
                " FROM candidates c WHERE NOT EXISTS(
    SELECT 1 FROM revoked_install_ids r WHERE r.install_id=c.install_id
)"
            )
        };
    }

    const ALL: &str = ref_candidates!("*", live: "", history: "", flow: "");
    const ONE: &str = concat!(
        ref_candidates!(one flow: "*"),
        " AND c.version=?3 AND
      ((?4 IS NULL AND c.catalog=0) OR (c.catalog=1 AND c.install_id=?4))"
    );
    const FLOW_ROUTES: &str = ref_candidates!(one flow: "flow_id,version,install_id,catalog");

    fn source_tag(tag: i64) -> rusqlite::Result<Source> {
        match tag {
            0 => Ok(Source::Own),
            1 => Ok(Source::Package),
            2 => Ok(Source::CatalogTemplate),
            3 => Ok(Source::CatalogCopy),
            other => Err(rusqlite::Error::IntegralValueOutOfRange(12, other)),
        }
    }

    fn candidate(row: &rusqlite::Row<'_>) -> rusqlite::Result<Labelled<CandidateView>> {
        Ok(Labelled {
            source: source_tag(row.get(12)?)?,
            value: CandidateView {
                flow: row.get(0)?,
                version: row.get(1)?,
                hash: row.get(2)?,
                install: row.get(3)?,
                owner: row.get(4)?,
                manifest: row.get(5)?,
                bindings: row.get(6)?,
                incarnation: crate::store::read_unsigned(row, 7)?,
                required: row.get(8)?,
                approved: row.get(9)?,
                instance: row.get(10)?,
                catalog: row.get(11)?,
            },
        })
    }

    pub(super) fn scope_all(conn: &Connection, now: i64) -> Result<Vec<Labelled<CandidateView>>> {
        Ok(conn
            .prepare(&format!("{ALL} ORDER BY flow_id,version,install_id"))?
            .query_map([now], candidate)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub(super) fn scope_route_keys(
        conn: &Connection,
        now: i64,
        flow: &str,
    ) -> Result<HashSet<String>> {
        Ok(conn
            .prepare_cached(FLOW_ROUTES)?
            .query_map(params![now, flow], |row| {
                let install: String = row.get(2)?;
                let catalog: bool = row.get(3)?;
                let version: u32 = row.get(1)?;
                let flow: String = row.get(0)?;
                Ok(match catalog.then_some(install.as_str()) {
                    Some(install) => catalog_flow_route_key(&flow, version, install),
                    None => flow_route_key(&flow, version),
                })
            })?
            .collect::<rusqlite::Result<HashSet<_>>>()?)
    }

    pub(super) fn scope_one(
        conn: &Connection,
        now: i64,
        flow: &str,
        version: u32,
        catalog_install: Option<&str>,
    ) -> Result<Option<Labelled<CandidateView>>> {
        Ok(conn
            .prepare_cached(ONE)?
            .query_row(params![now, flow, version, catalog_install], candidate)
            .optional()?)
    }

    fn catalog_run_install(conn: &Connection, flow: &str, run: &str) -> Result<Option<String>> {
        Ok(conn
            .query_row(
                "SELECT install_id FROM catalog_run_installs WHERE run_id=?1 AND flow_id=?2",
                params![run, flow],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub(super) fn scope_for_run(
        conn: &Connection,
        now: i64,
        flow: &str,
        version: u32,
        run: &str,
    ) -> Result<Option<Labelled<CandidateView>>> {
        let install = catalog_run_install(conn, flow, run)?;
        scope_one(conn, now, flow, version, install.as_deref())
    }

    // Copy of packages::get.
    fn package_get(conn: &Connection, package: &str, version: u32) -> Result<Option<ApprovalView>> {
        let row = conn
            .prepare_cached(
                "SELECT code_hash, script, manifest FROM package_versions WHERE package=?1 AND version=?2",
            )?
            .query_row(
                params![package, version],
                |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
            )
            .optional()?;
        row.map(|(hash, script, manifest)| {
            Ok(ApprovalView {
                version,
                code_hash: crate::model::digest(hash)?,
                script,
                manifest,
            })
        })
        .transpose()
    }

    // Copy of catalog_templates::get.
    fn catalog_template_get(
        conn: &Connection,
        package: &str,
        version: u32,
    ) -> Result<Option<ApprovalView>> {
        let row = conn
            .prepare_cached(
                "SELECT code_hash,script,manifest FROM catalog_installs
         WHERE package=?1 AND version=?2 AND json_type(manifest,'$.params')='object'",
            )?
            .query_row(params![package, version], |r| {
                Ok((r.get::<_, Vec<u8>>(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()?;
        row.map(|(hash, script, manifest)| {
            Ok(ApprovalView {
                version,
                code_hash: crate::model::digest(hash)?,
                script,
                manifest,
            })
        })
        .transpose()
    }

    // Copy of catalog_templates::approved.
    fn catalog_template_approved(
        conn: &Connection,
        flow: &str,
        package: &str,
        version: u32,
    ) -> Result<Option<ApprovalView>> {
        let serving: bool = conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM catalog_installs i JOIN template_instances t ON t.flow_id=?3
         JOIN instance_install_ids pin ON pin.flow_id=t.flow_id AND pin.version=i.version
         WHERE i.package=?1 AND i.version=?2 AND t.current_version=i.version AND i.revoked_at IS NULL
            AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=i.package AND active.installed=1))",
            )?
            .query_row(params![package, version, flow], |r| r.get(0))?;
        if serving {
            catalog_template_get(conn, package, version)
        } else {
            Ok(None)
        }
    }

    // Copy of packages::approved, keeping its packages::get -> catalog_templates::approved chain.
    pub(super) fn packages_approved(
        conn: &Connection,
        flow_id: &str,
    ) -> Result<Option<Labelled<ApprovalView>>> {
        let pair = conn
            .prepare_cached(
                "SELECT package, approved_version FROM flows WHERE flow_id=?1 AND package IS NOT NULL AND approved_version IS NOT NULL AND removed=0 AND NOT EXISTS (SELECT 1 FROM instance_revocations r WHERE r.flow_id=flows.flow_id AND r.version=flows.approved_version)",
            )?
            .query_row(
                [flow_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
            )
            .optional()?;
        match pair {
            Some((p, v)) => match package_get(conn, &p, v)? {
                Some(approved) => Ok(Some(Labelled {
                    source: Source::Package,
                    value: approved,
                })),
                None => Ok(
                    catalog_template_approved(conn, flow_id, &p, v)?.map(|value| Labelled {
                        source: Source::CatalogTemplate,
                        value,
                    }),
                ),
            },
            None => Ok(None),
        }
    }

    // Copy of install::approved. The extra constant column labels which UNION arm
    // supplied the row that query_row returned; both rows are decoded in Rust only
    // for that first row, exactly as before.
    pub(super) fn install_approved(
        conn: &Connection,
        flow_id: &str,
    ) -> Result<Option<Labelled<ApprovalView>>> {
        if let Some(approved) = packages_approved(conn, flow_id)? {
            return Ok(Some(approved));
        }
        let row: Option<(i64, Vec<u8>, String, String, i64)> = conn
            .prepare_cached(
                "SELECT i.version,i.code_hash,i.script,i.manifest,0 FROM flows f
             JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
             JOIN catalog_installs i ON i.package=c.package AND i.version=c.version AND i.version=f.approved_version
             WHERE f.flow_id=?1 AND c.intent='on' AND c.detach_generation IS NULL AND f.removed=0 AND i.revoked_at IS NULL
               AND EXISTS(SELECT 1 FROM catalog_installs installed WHERE installed.package=c.package
                          AND installed.installed=1 AND installed.revoked_at IS NULL)
              UNION ALL
              SELECT i.version, i.code_hash, i.script, i.manifest,1 FROM flows f \
              JOIN installs i ON i.flow_id = f.flow_id AND i.version = f.approved_version \
              WHERE f.flow_id = ?1 AND i.state = 'approved'",
            )?
            .query_row(
                [flow_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                    ))
                },
            )
            .optional()?;
        row.map(|(version, hash, script, manifest, branch)| {
            Ok(Labelled {
                source: if branch == 0 {
                    Source::CatalogCopy
                } else {
                    Source::Own
                },
                value: ApprovalView {
                    version: u32::try_from(version)
                        .map_err(|_| CoreError::Corrupt(format!("version {version}")))?,
                    code_hash: crate::model::digest(hash)?,
                    script,
                    manifest,
                },
            })
        })
        .transpose()
    }

    // Copy of serving_install::current. Column 0 is s.source instead of s.source=0
    // so the branch label survives; ORDER BY s.source and LIMIT 1 are unchanged.
    const CURRENT: &str = "WITH flow AS (
    SELECT flow_id,package,owner,approved_version AS version FROM flows
    WHERE flow_id=?1 AND removed=0 AND approved_version IS NOT NULL
), sources AS (
    SELECT 0 AS source,f.version,i.code_hash,0 AS held,i.revoked_at IS NOT NULL AS revoked,
        c.serving_install_id AS install_id
    FROM flow f
    JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package
        AND c.agent_id=f.owner AND c.version=f.version
    JOIN catalog_installs i ON i.package=c.package AND i.version=c.version
    WHERE c.intent='on' AND c.detach_generation IS NULL AND c.serving_install_id IS NOT NULL
      AND (c.approved_card_id IS NOT NULL OR c.approved_via='catalog_install')
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=c.package AND active.installed=1)
    UNION ALL
    SELECT 1,f.version,v.code_hash,a.catalog_held,
        a.state='revoked' OR EXISTS(SELECT 1 FROM instance_revocations r
            WHERE r.flow_id=f.flow_id AND r.version=f.version),
        pin.install_id
    FROM flow f
    JOIN instance_install_ids pin ON pin.flow_id=f.flow_id AND pin.version=f.version
    JOIN package_versions v ON v.package=f.package AND v.version=f.version
    JOIN package_approvals a ON a.package=v.package AND a.version=v.version AND a.code_hash=v.code_hash
    WHERE a.state IN ('approved','revoked')
    UNION ALL
    SELECT 2,f.version,i.code_hash,0,
        i.revoked_at IS NOT NULL OR EXISTS(SELECT 1 FROM instance_revocations r
            WHERE r.flow_id=f.flow_id AND r.version=f.version),
        pin.install_id
    FROM flow f
    JOIN template_instances t ON t.flow_id=f.flow_id AND t.current_version=f.version
    JOIN instance_install_ids pin ON pin.flow_id=f.flow_id AND pin.version=f.version
    JOIN catalog_installs i ON i.package=f.package AND i.version=f.version
    WHERE json_type(i.manifest,'$.params')='object'
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=i.package AND active.installed=1)
    UNION ALL
    SELECT 3,f.version,i.code_hash,0,i.revoked_at IS NOT NULL,i.install_id
    FROM flow f JOIN installs i ON i.flow_id=f.flow_id AND i.version=f.version
    WHERE f.package IS NULL AND i.state='approved'
) SELECT s.source,s.version,s.code_hash,s.held,
    s.revoked OR EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=s.install_id),
    s.install_id
  FROM sources s ORDER BY s.source LIMIT 1";

    pub(super) fn serving_current(
        conn: &Connection,
        flow: &str,
    ) -> Result<Option<Labelled<ServingView>>> {
        let row = conn
            .prepare_cached(CURRENT)?
            .query_row([flow], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, u32>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                    r.get::<_, bool>(3)?,
                    r.get::<_, bool>(4)?,
                    r.get::<_, Option<String>>(5)?,
                ))
            })
            .optional()?;
        row.map(|(source, version, hash, held, revoked, install)| {
            let (label, copy) = match source {
                0 => (Source::CatalogCopy, true),
                1 => (Source::Package, false),
                2 => (Source::CatalogTemplate, false),
                3 => (Source::Own, false),
                other => return Err(CoreError::Corrupt(format!("serving source {other}"))),
            };
            let catalog_install = install.filter(|_| copy);
            Ok(Labelled {
                source: label,
                value: ServingView {
                    version,
                    code_hash: crate::model::digest(hash)?,
                    held,
                    revoked,
                    route: match &catalog_install {
                        Some(install) => catalog_flow_route_key(flow, version, install),
                        None => flow_route_key(flow, version),
                    },
                    catalog_install,
                },
            })
        })
        .transpose()
    }
}

type CmpResult = std::result::Result<(), String>;

fn cmp_opt<T: std::fmt::Debug>(
    what: &str,
    expected: &Outcome<Option<T>>,
    actual: &Outcome<Option<T>>,
    same: impl Fn(&T, &T) -> bool,
) -> CmpResult {
    match (expected, actual) {
        (Ok(None), Ok(None)) => Ok(()),
        (Ok(Some(e)), Ok(Some(a))) if same(e, a) => Ok(()),
        (Err(ee), Err(ae)) if ee == ae => Ok(()),
        _ => Err(format!("{what}: expected {expected:?}, got {actual:?}")),
    }
}

fn cmp_vec<T: std::fmt::Debug>(
    what: &str,
    expected: &Outcome<Vec<T>>,
    actual: &Outcome<Vec<T>>,
    same: impl Fn(&T, &T) -> bool,
) -> CmpResult {
    match (expected, actual) {
        (Ok(e), Ok(a)) => {
            if e.len() == a.len() && e.iter().zip(a).all(|(x, y)| same(x, y)) {
                Ok(())
            } else {
                Err(format!(
                    "{what}: ordered sequence (with duplicates) differs\nexpected={e:?}\nactual={a:?}"
                ))
            }
        }
        (Err(ee), Err(ae)) if ee == ae => Ok(()),
        _ => Err(format!("{what}: expected {expected:?}, got {actual:?}")),
    }
}

fn cmp_routes(
    what: &str,
    expected: &Outcome<HashSet<String>>,
    actual: &Outcome<HashSet<String>>,
) -> CmpResult {
    match (expected, actual) {
        (Ok(e), Ok(a)) => {
            let e: BTreeSet<_> = e.iter().map(String::as_str).collect();
            let a: BTreeSet<_> = a.iter().map(String::as_str).collect();
            if e == a {
                Ok(())
            } else {
                Err(format!(
                    "{what}: route set differs: expected {e:?}, got {a:?}"
                ))
            }
        }
        (Err(ee), Err(ae)) if ee == ae => Ok(()),
        _ => Err(format!("{what}: expected {expected:?}, got {actual:?}")),
    }
}

fn cmp_labelled<T: std::fmt::Debug>(
    what: &str,
    expected: &Labelled<T>,
    actual: &Labelled<T>,
    same: impl Fn(&T, &T) -> bool,
) -> CmpResult {
    if expected.source != actual.source {
        return Err(format!(
            "{what}: source label differs: expected {:?}, got {:?} (value={:?})",
            expected.source, actual.source, expected.value
        ));
    }
    if !same(&expected.value, &actual.value) {
        return Err(format!(
            "{what}: value differs for source {:?}:\nexpected={expected:?}\nactual={actual:?}",
            expected.source
        ));
    }
    Ok(())
}

fn cmp_selected_source<T>(
    context: &str,
    expected: &Outcome<Option<Labelled<T>>>,
    actual: crate::Result<Option<standing::Source>>,
) -> CmpResult {
    let expected = expected
        .as_ref()
        .map(|o| o.as_ref().map(|l| l.source))
        .map_err(|e| *e);
    let actual = classify(actual).map(|o| o.map(Source::from));
    cmp_opt(context, &expected, &actual, Source::eq)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct MatrixStats {
    pub checks: usize,
    pub accepted: usize,
    pub rejected: usize,
    pub errors: usize,
}

impl MatrixStats {
    fn record_opt<T>(&mut self, r: &Outcome<Option<T>>) {
        self.checks += 1;
        match r {
            Ok(Some(_)) => self.accepted += 1,
            Ok(None) => self.rejected += 1,
            Err(_) => self.errors += 1,
        }
    }

    fn record_vec<T>(&mut self, r: &Outcome<Vec<T>>) {
        self.checks += 1;
        match r {
            Ok(v) if !v.is_empty() => self.accepted += 1,
            Ok(_) => self.rejected += 1,
            Err(_) => self.errors += 1,
        }
    }

    fn record_routes(&mut self, r: &Outcome<HashSet<String>>) {
        self.checks += 1;
        match r {
            Ok(v) if !v.is_empty() => self.accepted += 1,
            Ok(_) => self.rejected += 1,
            Err(_) => self.errors += 1,
        }
    }

    fn merge(&mut self, other: Self) {
        self.checks += other.checks;
        self.accepted += other.accepted;
        self.rejected += other.rejected;
        self.errors += other.errors;
    }
}

fn query_strings(
    conn: &Connection,
    sql: &str,
    flow: &str,
) -> std::result::Result<Vec<String>, String> {
    conn.prepare(sql)
        .and_then(|mut stmt| {
            stmt.query_map([flow], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(|e| format!("probe query {sql}: {e}"))
}

fn query_versions(
    conn: &Connection,
    sql: &str,
    flow: &str,
) -> std::result::Result<Vec<i64>, String> {
    conn.prepare(sql)
        .and_then(|mut stmt| {
            stmt.query_map([flow], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(|e| format!("probe query {sql}: {e}"))
}

fn query_run_probes(
    conn: &Connection,
    flow: &str,
    extra_runs: &[(u32, &str)],
) -> std::result::Result<BTreeSet<(u32, String)>, String> {
    let mut probes = BTreeSet::new();
    for sql in [
        "SELECT flow_version,run_id FROM live_runs WHERE flow_id=?1",
        "SELECT l.flow_version,p.run_id FROM catalog_run_installs p LEFT JOIN live_runs l USING(run_id,flow_id) WHERE p.flow_id=?1",
    ] {
        let rows: Vec<(Option<i64>, String)> = conn
            .prepare(sql)
            .and_then(|mut stmt| {
                stmt.query_map([flow], |r| {
                    Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|e| format!("run probe query {sql}: {e}"))?;
        for (version, run) in rows {
            if let Some(version) = version.and_then(|v| u32::try_from(v).ok()) {
                probes.insert((version, run.clone()));
                probes.insert((if version == 1 { 2 } else { 1 }, run));
            } else {
                probes.insert((1, run));
            }
        }
    }
    probes.insert((1, "missing-run".to_owned()));
    for (version, run) in extra_runs {
        probes.insert((*version, (*run).to_owned()));
    }
    Ok(probes)
}

fn compare_flow_readers(
    conn: &Connection,
    now: i64,
    flow: &str,
    extra_installs: &[&str],
    extra_runs: &[(u32, &str)],
    ref_all: Option<&[Labelled<CandidateView>]>,
    stats: &mut MatrixStats,
) -> CmpResult {
    let prod_routes = classify(source::route_keys(conn, now, flow));
    let ref_routes = classify(reference::scope_route_keys(conn, now, flow));
    stats.record_routes(&ref_routes);
    cmp_routes(
        &format!("source::route_keys({flow}, now={now})"),
        &ref_routes,
        &prod_routes,
    )?;

    let mut versions = BTreeSet::from([1_u32, 2, 3]);
    for v in query_versions(
        conn,
        "SELECT version FROM installs WHERE flow_id=?1
         UNION SELECT version FROM instance_install_ids WHERE flow_id=?1
         UNION SELECT flow_version FROM live_runs WHERE flow_id=?1
         UNION SELECT current_version FROM template_instances WHERE flow_id=?1 AND current_version IS NOT NULL",
        flow,
    )? {
        if let Ok(v) = u32::try_from(v) {
            versions.insert(v);
        }
    }
    let flow_approved: Option<Option<i64>> = conn
        .query_row(
            "SELECT approved_version FROM flows WHERE flow_id=?1",
            [flow],
            |r| r.get::<_, Option<i64>>(0),
        )
        .optional()
        .map_err(|e| format!("approved_version probe for {flow}: {e}"))?;
    if let Some(v) = flow_approved.flatten().and_then(|v| u32::try_from(v).ok()) {
        versions.insert(v);
    }

    let mut install_probes: BTreeSet<Option<String>> =
        BTreeSet::from([None, Some("missing-install".to_owned())]);
    for sql in [
        "SELECT install_id FROM instance_install_ids WHERE flow_id=?1",
        "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1 AND serving_install_id IS NOT NULL",
        "SELECT install_id FROM catalog_run_installs WHERE flow_id=?1",
    ] {
        for id in query_strings(conn, sql, flow)? {
            install_probes.insert(Some(id));
        }
    }
    for id in extra_installs {
        install_probes.insert(Some((*id).to_owned()));
    }
    if let Some(all) = ref_all {
        for labelled in all.iter().filter(|l| l.value.flow == flow) {
            versions.insert(labelled.value.version);
            install_probes.insert(Some(labelled.value.install.clone()));
        }
    }

    for version in &versions {
        for install in &install_probes {
            let prod = classify(source::one(conn, now, flow, *version, install.as_deref()))
                .map(|o| o.map(|c| CandidateView::from_source(&c)));
            let refr = classify(reference::scope_one(
                conn,
                now,
                flow,
                *version,
                install.as_deref(),
            ));
            let actual_label = classify(standing::scope_one(
                conn,
                now,
                flow,
                *version,
                install.as_deref(),
            ))
            .map(|o| o.map(|row| Source::from(row.source)));
            let expected_label = refr
                .as_ref()
                .map(|o| o.as_ref().map(|l| l.source))
                .map_err(|e| *e);
            cmp_opt(
                &format!("standing scope_one source ({flow}, {version}, {install:?}, now={now})"),
                &expected_label,
                &actual_label,
                Source::eq,
            )?;
            let refr = refr.map(|o| o.map(|l| l.value));
            stats.record_opt(&refr);
            cmp_opt(
                &format!("source::one({flow}, {version}, {install:?}, now={now})"),
                &refr,
                &prod,
                same_candidate,
            )?;
        }
    }

    for (version, run) in query_run_probes(conn, flow, extra_runs)? {
        let prod = classify(source::for_run(conn, now, flow, version, &run))
            .map(|o| o.map(|c| CandidateView::from_source(&c)));
        let refr = classify(reference::scope_for_run(conn, now, flow, version, &run));
        let selected = source::catalog_run_install(conn, flow, &run)
            .and_then(|pin| standing::scope_one(conn, now, flow, version, pin.as_deref()));
        let actual_label = classify(selected).map(|o| o.map(|row| Source::from(row.source)));
        let expected_label = refr
            .as_ref()
            .map(|o| o.as_ref().map(|l| l.source))
            .map_err(|e| *e);
        cmp_opt(
            &format!("standing scope_for_run source ({flow}, {version}, {run}, now={now})"),
            &expected_label,
            &actual_label,
            Source::eq,
        )?;
        let refr = refr.map(|o| o.map(|l| l.value));
        stats.record_opt(&refr);
        cmp_opt(
            &format!("source::for_run({flow}, {version}, {run}, now={now})"),
            &refr,
            &prod,
            same_candidate,
        )?;
    }

    let prod_install =
        classify(install::approved(conn, flow)).map(|o| o.map(|a| ApprovalView::from_approved(&a)));
    let ref_install = classify(reference::install_approved(conn, flow));
    cmp_selected_source(
        &format!("standing admission source ({flow})"),
        &ref_install,
        standing::serving_approval(conn, flow).map(|o| o.map(|(source, _)| source)),
    )?;
    let ref_install = ref_install.map(|o| o.map(|l| l.value));
    stats.record_opt(&ref_install);
    cmp_opt(
        &format!("install::approved({flow})"),
        &ref_install,
        &prod_install,
        same_approval,
    )?;

    let prod_pkg = classify(packages::approved(conn, flow))
        .map(|o| o.map(|a| ApprovalView::from_approved(&a)));
    let ref_pkg = classify(reference::packages_approved(conn, flow));
    cmp_selected_source(
        &format!("standing packaged admission source ({flow})"),
        &ref_pkg,
        standing::serving_packaged_approval(conn, flow).map(|o| o.map(|(source, _)| source)),
    )?;
    let ref_pkg = ref_pkg.map(|o| o.map(|l| l.value));
    stats.record_opt(&ref_pkg);
    cmp_opt(
        &format!("packages::approved({flow})"),
        &ref_pkg,
        &prod_pkg,
        same_approval,
    )?;

    let prod_current = classify(serving_install::current(conn, flow))
        .map(|o| o.map(|s| ServingView::from_serving(&s)));
    let ref_current = classify(reference::serving_current(conn, flow));
    cmp_selected_source(
        &format!("standing recovery source ({flow})"),
        &ref_current,
        standing::serving_current(conn, flow).map(|o| o.map(|row| row.source)),
    )?;
    let ref_current = ref_current.map(|o| o.map(|l| l.value));
    stats.record_opt(&ref_current);
    cmp_opt(
        &format!("serving_install::current({flow})"),
        &ref_current,
        &prod_current,
        same_serving,
    )?;

    Ok(())
}

/// Compares every reader with its own reference on `conn`. `source::all` is
/// compared once as the whole ordered sequence (duplicates included); the other
/// readers are compared per flow over probes from their tables and `extra_*`.
/// Errors are compared by `CoreError` variant, never by message text.
pub(super) fn compare_readers(
    conn: &Connection,
    now: i64,
    extra_installs: &[&str],
    extra_runs: &[(u32, &str)],
) -> std::result::Result<MatrixStats, String> {
    let mut stats = MatrixStats::default();
    let ref_all = classify(reference::scope_all(conn, now));
    let ref_labels = ref_all
        .as_ref()
        .map(|v| v.iter().map(|l| l.source).collect())
        .map_err(|e| *e);
    let actual_labels = classify(standing::scope_all(conn, now))
        .map(|v| v.into_iter().map(|row| Source::from(row.source)).collect());
    cmp_vec(
        &format!("standing scope_all sources (now={now})"),
        &ref_labels,
        &actual_labels,
        Source::eq,
    )?;
    let ref_all_views: Outcome<Vec<CandidateView>> = ref_all
        .as_ref()
        .map(|v| {
            v.iter()
                .filter(|l| l.source != Source::CatalogCopy || l.value.approved)
                .map(|l| l.value.clone())
                .collect()
        })
        .map_err(|e| *e);
    let prod_all: Outcome<Vec<CandidateView>> = classify(source::all(conn, now))
        .map(|v| v.iter().map(CandidateView::from_source).collect());
    stats.record_vec(&ref_all_views);
    cmp_vec(
        &format!("source::all(now={now})"),
        &ref_all_views,
        &prod_all,
        same_candidate,
    )?;

    let mut flows = conn
        .prepare("SELECT flow_id FROM flows ORDER BY flow_id")
        .and_then(|mut stmt| {
            stmt.query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(|e| format!("flow list query: {e}"))?;
    flows.push("no-such-flow".to_owned());
    let ref_slice = ref_all.as_ref().ok().map(Vec::as_slice);
    for flow in &flows {
        compare_flow_readers(
            conn,
            now,
            flow,
            extra_installs,
            extra_runs,
            ref_slice,
            &mut stats,
        )?;
    }
    Ok(stats)
}

pub(super) fn assert_readers(
    conn: &Connection,
    now: i64,
    extra_installs: &[&str],
    extra_runs: &[(u32, &str)],
) -> MatrixStats {
    compare_readers(conn, now, extra_installs, extra_runs)
        .unwrap_or_else(|message| panic!("{message}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum GateOutcome {
    Granted { version: u32, code_hash: [u8; 32] },
}

type GateAnswer = std::result::Result<GateOutcome, Admission>;

/// The unchanged admission gate (`admission.rs:175-215`), fed the flow's approval
/// from production `install::approved` just as `run_admission` does. Like
/// `admits_creation`, it only reads rate state and never consumes a token.
fn run_gate(conn: &Connection, flow: &str, now: i64) -> Outcome<GateAnswer> {
    let approved = install::approved(conn, flow).map_err(|e| error_kind(&e))?;
    let ctx = AdmitContext {
        now_ms: now,
        rate: RateLimits::default(),
        default_deadline_ms: 60_000,
    };
    match crate::admission::gate_with_slots(
        conn,
        flow,
        approved.as_ref(),
        &ctx,
        || -> crate::Result<bool> {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1)",
                [flow],
                |r| r.get(0),
            )?)
        },
        || -> crate::Result<Take> {
            Ok(if crate::rate::run_fits(conn, flow, now, &ctx.rate)? {
                Take::Allowed
            } else {
                Take::Refused { disabled: false }
            })
        },
    ) {
        Ok(Ok(grant)) => Ok(Ok(GateOutcome::Granted {
            version: grant.version,
            code_hash: grant.code_hash,
        })),
        Ok(Err(refused)) => Ok(Err(refused)),
        Err(error) => Err(error_kind(&error)),
    }
}

/// Raw answers of each production reader for one flow, kept apart from `run_gate`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RawAnswers {
    all: Outcome<Vec<CandidateView>>,
    routes: Outcome<BTreeSet<String>>,
    ones: Vec<Outcome<Option<CandidateView>>>,
    fors: Vec<Outcome<Option<CandidateView>>>,
    admission: Outcome<Option<ApprovalView>>,
    packages: Outcome<Option<ApprovalView>>,
    current: Outcome<Option<ServingView>>,
}

fn raw_answers(
    conn: &Connection,
    now: i64,
    flow: &str,
    probes: &[(u32, Option<String>)],
    runs: &[(u32, String)],
) -> RawAnswers {
    RawAnswers {
        all: classify(source::all(conn, now)).map(|v| {
            v.into_iter()
                .filter(|c| c.flow == flow)
                .map(|c| CandidateView::from_source(&c))
                .collect()
        }),
        routes: classify(source::route_keys(conn, now, flow))
            .map(|s| s.into_iter().collect::<BTreeSet<_>>()),
        ones: probes
            .iter()
            .map(|(version, install)| {
                classify(source::one(conn, now, flow, *version, install.as_deref()))
                    .map(|o| o.map(|c| CandidateView::from_source(&c)))
            })
            .collect(),
        fors: runs
            .iter()
            .map(|(version, run)| {
                classify(source::for_run(conn, now, flow, *version, run.as_str()))
                    .map(|o| o.map(|c| CandidateView::from_source(&c)))
            })
            .collect(),
        admission: classify(install::approved(conn, flow))
            .map(|o| o.map(|a| ApprovalView::from_approved(&a))),
        packages: classify(packages::approved(conn, flow))
            .map(|o| o.map(|a| ApprovalView::from_approved(&a))),
        current: classify(serving_install::current(conn, flow))
            .map(|o| o.map(|s| ServingView::from_serving(&s))),
    }
}

fn assert_scope_absent(raw: &RawAnswers) {
    assert_eq!(raw.all, Ok(Vec::new()), "scope all for flow");
    assert_eq!(raw.routes, Ok(BTreeSet::new()), "scope routes for flow");
    assert!(
        raw.ones.iter().all(|r| r == &Ok(None)),
        "one probes should be empty: {:?}",
        raw.ones
    );
    assert!(
        raw.fors.iter().all(|r| r == &Ok(None)),
        "for_run probes should be empty: {:?}",
        raw.fors
    );
}

const NOW: i64 = 10;
const FAR_EXPIRY: i64 = 1_000;
const BIG_VERSION: i64 = 5_000_000_000;
const SHORT_HASH_LEN: usize = 31;

fn pin_id(flow: &str, version: i64) -> String {
    format!("pin-{flow}-{version}")
}

fn own_id(flow: &str, version: i64) -> String {
    format!("own-{flow}-{version}")
}

fn app_id(package: &str, version: i64) -> String {
    format!("app-{package}-{version}")
}

fn serv_id(flow: &str) -> String {
    format!("serv-{flow}")
}

fn flow_agent(flow: &str) -> String {
    format!("agent-{flow}")
}

fn check_install_id(id: &str) {
    assert!(
        (1..=64).contains(&id.len()),
        "install id length out of range: {id}"
    );
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "install id has characters SQLite CHECK refuses: {id}"
    );
}

#[derive(Clone, Copy)]
struct OwnOpts {
    state: &'static str,
    approved_at: Option<i64>,
    revoked_at: Option<i64>,
    with_id: bool,
    short_hash: bool,
}

impl OwnOpts {
    const APPROVED: Self = Self {
        state: "approved",
        approved_at: Some(1),
        revoked_at: None,
        with_id: true,
        short_hash: false,
    };

    fn superseded(approved_at: Option<i64>) -> Self {
        Self {
            state: "superseded",
            approved_at,
            revoked_at: None,
            with_id: true,
            short_hash: false,
        }
    }

    fn revoked(mut self) -> Self {
        self.revoked_at = Some(4);
        self
    }

    fn no_id(mut self) -> Self {
        self.with_id = false;
        self
    }

    fn bad_hash(mut self) -> Self {
        self.short_hash = true;
        self
    }
}

#[derive(Clone, Copy)]
struct CatOpts {
    installed: bool,
    revoked: bool,
    params: bool,
    short_hash: bool,
}

impl CatOpts {
    const ACTIVE: Self = Self {
        installed: true,
        revoked: false,
        params: false,
        short_hash: false,
    };

    fn template(mut self) -> Self {
        self.params = true;
        self
    }

    fn inactive(mut self) -> Self {
        self.installed = false;
        self
    }

    fn revoked(mut self) -> Self {
        self.revoked = true;
        self
    }

    fn bad_hash(mut self) -> Self {
        self.short_hash = true;
        self
    }
}

#[derive(Clone, Copy)]
struct CopySpec<'a> {
    package: &'a str,
    agent: &'a str,
    version: i64,
    intent: &'static str,
    approved: bool,
    card: bool,
    serving: bool,
    detached: bool,
}

impl<'a> CopySpec<'a> {
    fn on(package: &'a str, agent: &'a str, version: i64) -> Self {
        Self {
            package,
            agent,
            version,
            intent: "on",
            approved: true,
            card: false,
            serving: true,
            detached: false,
        }
    }

    fn off(mut self) -> Self {
        self.intent = "off";
        self
    }

    fn unapproved(mut self) -> Self {
        self.approved = false;
        self
    }

    fn by_card(mut self) -> Self {
        self.card = true;
        self
    }

    fn no_serving(mut self) -> Self {
        self.serving = false;
        self
    }

    fn detached(mut self) -> Self {
        self.detached = true;
        self
    }
}

struct FixtureBuilder<'a> {
    conn: &'a Connection,
    seq: u32,
    active_catalog: HashSet<String>,
    approved_own: HashSet<String>,
}

impl<'a> FixtureBuilder<'a> {
    fn new(conn: &'a Connection) -> Self {
        Self {
            conn,
            seq: 0,
            active_catalog: HashSet::new(),
            approved_own: HashSet::new(),
        }
    }

    fn next(&mut self) -> u32 {
        self.seq += 1;
        self.seq
    }

    /// Returns (script, manifest, code_hash) with real, matching hash bytes.
    fn fresh_payload(&mut self, with_params: bool) -> (String, String, Vec<u8>) {
        let n = self.next();
        let mut value = json!({
            "id": "parityflow",
            "version": 1,
            "state_epoch": 1,
            "title": format!("Parity row {n}"),
            "purpose": format!("Purpose text for parity fixture row {n}."),
            "trigger": {"schedule": {"interval": "1h"}}
        });
        if with_params {
            value["params"] = json!({"module": {"type": "string", "max_bytes": 64}});
            value["template"] = json!({"max_per_agent": 1, "max_lifetime": "1h"});
        }
        let manifest = serde_json::to_string(&value).unwrap();
        crate::manifest::Manifest::parse_stored(&manifest)
            .unwrap_or_else(|e| panic!("fixture manifest {n} failed parse_stored: {e}"));
        let script = format!("return {n};");
        let hash = crate::ids::code_hash(&script, &manifest).to_vec();
        (script, manifest, hash)
    }

    fn flow(
        &self,
        id: &str,
        owner: &str,
        package: Option<&str>,
        approved_version: Option<i64>,
        removed: bool,
    ) {
        self.conn
            .execute(
                "INSERT INTO flows(flow_id,owner,approved_version,created_at,package,removed) VALUES(?1,?2,?3,0,?4,?5)",
                params![id, owner, approved_version, package, removed],
            )
            .unwrap_or_else(|e| panic!("insert flow {id}: {e}"));
    }

    fn set_removed(&self, flow: &str, removed: bool) {
        self.conn
            .execute(
                "UPDATE flows SET removed=?2 WHERE flow_id=?1",
                params![flow, removed],
            )
            .unwrap();
    }

    fn set_flow_disabled(&self, flow: &str) {
        self.conn
            .execute(
                "UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused',disabled_at=1 WHERE flow_id=?1",
                [flow],
            )
            .unwrap();
    }

    fn set_flow_expiry(&self, flow: &str, expires_at: i64) {
        self.conn
            .execute(
                "UPDATE template_instances SET expires_at=?2 WHERE flow_id=?1",
                params![flow, expires_at],
            )
            .unwrap();
    }

    fn own_row(&mut self, flow: &str, version: i64, opts: OwnOpts) -> (Vec<u8>, String, String) {
        if opts.state == "approved" {
            assert!(
                self.approved_own.insert(flow.to_owned()),
                "two approved own installs for {flow}"
            );
        }
        let (script, manifest, good_hash) = self.fresh_payload(false);
        let hash = if opts.short_hash {
            vec![0x5A; SHORT_HASH_LEN]
        } else {
            good_hash
        };
        let install_id = opts.with_id.then(|| own_id(flow, version));
        if let Some(id) = &install_id {
            check_install_id(id);
        }
        let approval_ref = if opts.state == "validated" {
            None
        } else {
            Some("ref")
        };
        let revoked_reason = opts.revoked_at.map(|_| "row revoked");
        let author: String = self
            .conn
            .query_row(
                "SELECT COALESCE(owner, 'operator') FROM flows WHERE flow_id=?1",
                [flow],
                |r| r.get(0),
            )
            .unwrap();
        self.conn
            .execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,revoked_at,revoked_reason,install_id)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,0,?9,?10,?11,?12)",
                params![
                    flow,
                    version,
                    hash.as_slice(),
                    manifest,
                    script,
                    author,
                    approval_ref,
                    opts.state,
                    opts.approved_at,
                    opts.revoked_at,
                    revoked_reason,
                    install_id,
                ],
            )
            .unwrap_or_else(|e| panic!("insert own install {flow} v{version}: {e}"));
        (hash, script, manifest)
    }

    fn pkg_version(
        &mut self,
        package: &str,
        version: i64,
        short_hash: bool,
    ) -> (Vec<u8>, String, String) {
        let (script, manifest, good_hash) = self.fresh_payload(false);
        let hash = if short_hash {
            vec![0x5A; SHORT_HASH_LEN]
        } else {
            good_hash
        };
        self.conn
            .execute(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES(?1,?2,?3,?4,?5,0)",
                params![package, version, script, manifest, hash.as_slice()],
            )
            .unwrap_or_else(|e| panic!("insert package version {package} v{version}: {e}"));
        (hash, script, manifest)
    }

    fn pkg_approval(
        &self,
        package: &str,
        version: i64,
        code_hash: &[u8],
        state: &str,
        catalog_held: bool,
    ) -> String {
        let id = app_id(package, version);
        check_install_id(&id);
        self.conn
            .execute(
                "INSERT INTO package_approvals(package,version,code_hash,state,install_id,catalog_held)
                 VALUES(?1,?2,?3,?4,?5,?6)",
                params![package, version, code_hash, state, id, catalog_held],
            )
            .unwrap_or_else(|e| panic!("insert package approval {package} v{version}: {e}"));
        id
    }

    fn pin(&self, flow: &str, version: i64) -> String {
        let id = pin_id(flow, version);
        check_install_id(&id);
        self.conn
            .execute(
                "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES(?1,?2,?3)",
                params![flow, version, id],
            )
            .unwrap_or_else(|e| panic!("insert pin {flow} v{version}: {e}"));
        id
    }

    fn catalog_row(
        &mut self,
        package: &str,
        version: i64,
        opts: CatOpts,
    ) -> (Vec<u8>, String, String) {
        if opts.installed {
            assert!(
                self.active_catalog.insert(package.to_owned()),
                "two installed=1 catalog_installs rows for package {package}"
            );
        }
        let (script, manifest, good_hash) = self.fresh_payload(opts.params);
        let hash = if opts.short_hash {
            vec![0x5A; SHORT_HASH_LEN]
        } else {
            good_hash
        };
        let revoked_at = opts.revoked.then_some(3_i64);
        self.conn
            .execute(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,revoked_at)
                 VALUES(?1,?2,'item','inc',?3,?4,?5,1,'[]',1,?6,?7)",
                params![
                    package,
                    version,
                    hash.as_slice(),
                    script,
                    manifest,
                    opts.installed,
                    revoked_at,
                ],
            )
            .unwrap_or_else(|e| panic!("insert catalog install {package} v{version}: {e}"));
        (hash, script, manifest)
    }

    fn template(
        &self,
        flow: &str,
        expires_at: i64,
        current_version: Option<i64>,
        incarnation: i64,
    ) {
        let params_json = format!("{{\"module\":\"plexus\",\"label\":\"{flow}\"}}");
        self.conn
            .execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version)
                 VALUES(?1,?2,'[]',?3,?4,?5)",
                params![flow, params_json, expires_at, incarnation, current_version],
            )
            .unwrap_or_else(|e| panic!("insert template_instances {flow}: {e}"));
    }

    fn copy_row(&self, flow: &str, spec: CopySpec) {
        let card_id = if spec.approved && spec.card {
            Some("card-parity")
        } else {
            None
        };
        let via = if spec.approved && !spec.card {
            Some("catalog_install")
        } else {
            None
        };
        let serving = spec.serving.then(|| serv_id(flow));
        let detach = spec.detached.then_some(7_i64);
        self.conn
            .execute(
                "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_card_id,approved_via,serving_install_id,detach_generation,kv_epoch)
                 VALUES(?1,?2,?3,?4,0,?5,?6,?7,?8,?9,1)",
                params![
                    flow,
                    spec.package,
                    spec.agent,
                    spec.intent,
                    spec.version,
                    card_id,
                    via,
                    serving,
                    detach,
                ],
            )
            .unwrap_or_else(|e| panic!("insert catalog copy {flow}: {e}"));
    }

    fn copy_flow(&self, flow: &str, spec: CopySpec) {
        self.flow(
            flow,
            spec.agent,
            Some(spec.package),
            Some(spec.version),
            false,
        );
        self.copy_row(flow, spec);
    }

    fn live_run(&mut self, run: &str, flow: &str, version: i64, catalog_install: Option<&str>) {
        let seq = i64::from(self.next());
        self.insert_snapshot(seq, run, flow, version);
        self.conn
            .execute(
                "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
                 VALUES(?1,?2,?3,?4,'t','manual','{}',0,0,?5,1,0,0,0,'{}','{}','[]',0)",
                params![run, flow, version, seq, seq],
            )
            .unwrap_or_else(|e| panic!("insert live run {run}: {e}"));
        if let Some(install) = catalog_install {
            self.conn
                .execute(
                    "INSERT INTO catalog_run_installs(run_id,flow_id,install_id) VALUES(?1,?2,?3)",
                    params![run, flow, install],
                )
                .unwrap_or_else(|e| panic!("insert catalog_run_installs {run}: {e}"));
        }
    }

    fn insert_snapshot(&self, seq: i64, run: &str, flow: &str, version: i64) {
        let snap_hash = crate::ids::code_hash(run, flow);
        self.conn
            .execute(
                "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
                 VALUES(?1,?2,?3,?4,?5,'{}')",
                params![seq, flow, version, snap_hash.as_slice(), run],
            )
            .unwrap_or_else(|e| panic!("insert run_snapshots for {run}: {e}"));
    }

    fn history_run(&mut self, run: &str, flow: &str, version: i64, settled: bool) {
        let seq = i64::from(self.next());
        self.insert_snapshot(seq, run, flow, version);
        self.conn
            .execute(
                "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
                 VALUES(?1,?2,?3,?4,'t','manual','{}',0,?5,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,?5)",
                params![run, flow, version, seq, seq],
            )
            .unwrap_or_else(|e| panic!("insert run_history {run}: {e}"));
        if settled {
            self.conn
                .execute(
                    "INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at)
                     VALUES(?1,0,'settled',0,'{}',1,1)",
                    [run],
                )
                .unwrap();
        } else {
            self.conn
                .execute(
                    "INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at)
                     VALUES(?1,0,'open',0,'{}',0,NULL)",
                    [run],
                )
                .unwrap();
        }
    }

    fn revoke_id(&self, install_id: &str) {
        check_install_id(install_id);
        self.conn
            .execute(
                "INSERT INTO revoked_install_ids(install_id) VALUES(?1)",
                [install_id],
            )
            .unwrap();
    }

    fn revoke_instance(&self, flow: &str, version: i64, reason: &str) {
        self.conn
            .execute(
                "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES(?1,?2,?3,1)",
                params![flow, version, reason],
            )
            .unwrap();
    }

    fn hold_agent(&self, agent: &str, kind: &str) {
        let holder = if kind == "frozen" {
            None
        } else {
            Some("holder-machine")
        };
        self.conn
            .execute(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES(?1,?2,'cut-1',?3,1)",
                params![agent, kind, holder],
            )
            .unwrap();
    }

    fn retire_agent(&self, agent: &str) {
        self.conn
            .execute(
                "INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms) VALUES(?1,'retired',1)",
                [agent],
            )
            .unwrap();
    }
}

fn with_fixture<T>(conn: &Connection, seed: impl FnOnce(&mut FixtureBuilder) -> T) -> T {
    conn.execute_batch("PRAGMA foreign_keys=OFF; PRAGMA ignore_check_constraints=ON;")
        .unwrap();
    let mut builder = FixtureBuilder::new(conn);
    let out = seed(&mut builder);
    conn.execute_batch("PRAGMA ignore_check_constraints=OFF;")
        .unwrap();
    out
}

fn seed_simple_own(b: &mut FixtureBuilder, id: &str) -> (Vec<u8>, String, String) {
    b.flow(id, &flow_agent(id), None, Some(1), false);
    b.own_row(id, 1, OwnOpts::APPROVED)
}

fn seed_simple_pkg(b: &mut FixtureBuilder, id: &str) -> (Vec<u8>, String, String) {
    let package = format!("p-{id}");
    b.flow(id, &flow_agent(id), Some(&package), Some(1), false);
    let out = b.pkg_version(&package, 1, false);
    b.pkg_approval(&package, 1, &out.0, "approved", false);
    b.pin(id, 1);
    out
}

fn seed_simple_template(b: &mut FixtureBuilder, id: &str) -> (Vec<u8>, String, String) {
    let package = format!("ct-{id}");
    b.flow(id, &flow_agent(id), Some(&package), Some(1), false);
    let out = b.catalog_row(&package, 1, CatOpts::ACTIVE.template());
    b.pin(id, 1);
    b.template(id, FAR_EXPIRY, Some(1), 3);
    out
}

fn seed_simple_copy(b: &mut FixtureBuilder, id: &str) -> (Vec<u8>, String, String) {
    let package = format!("cp-{id}");
    let agent = flow_agent(id);
    b.copy_flow(id, CopySpec::on(&package, &agent, 1));
    b.catalog_row(&package, 1, CatOpts::ACTIVE)
}

fn seed_base_cases(b: &mut FixtureBuilder) {
    // Own sources.
    seed_simple_own(b, "own-current");

    b.flow(
        "own-sup-live",
        &flow_agent("own-sup-live"),
        None,
        Some(2),
        false,
    );
    b.own_row("own-sup-live", 1, OwnOpts::superseded(Some(5)));
    b.own_row("own-sup-live", 2, OwnOpts::APPROVED);
    b.live_run("run-own-sup-live", "own-sup-live", 1, None);

    b.flow(
        "own-sup-obl",
        &flow_agent("own-sup-obl"),
        None,
        Some(2),
        false,
    );
    b.own_row("own-sup-obl", 1, OwnOpts::superseded(Some(5)));
    b.own_row("own-sup-obl", 2, OwnOpts::APPROVED);
    b.history_run("hist-own-owed", "own-sup-obl", 1, false);
    b.history_run("hist-own-settled", "own-sup-obl", 3, true);

    b.flow(
        "own-sup-idle",
        &flow_agent("own-sup-idle"),
        None,
        Some(2),
        false,
    );
    b.own_row("own-sup-idle", 1, OwnOpts::superseded(Some(5)));
    b.own_row("own-sup-idle", 2, OwnOpts::APPROVED);

    b.flow(
        "own-sup-never-approved",
        &flow_agent("own-sup-never-approved"),
        None,
        Some(2),
        false,
    );
    b.own_row("own-sup-never-approved", 1, OwnOpts::superseded(None));
    b.own_row("own-sup-never-approved", 2, OwnOpts::APPROVED);
    b.live_run("run-own-never", "own-sup-never-approved", 1, None);

    b.flow(
        "own-removed",
        &flow_agent("own-removed"),
        None,
        Some(1),
        true,
    );
    b.own_row("own-removed", 1, OwnOpts::APPROVED);

    b.flow(
        "own-approved-row-revoked",
        &flow_agent("own-approved-row-revoked"),
        None,
        Some(1),
        false,
    );
    b.own_row("own-approved-row-revoked", 1, OwnOpts::APPROVED.revoked());

    b.flow(
        "own-no-install-id",
        &flow_agent("own-no-install-id"),
        None,
        Some(1),
        false,
    );
    b.own_row("own-no-install-id", 1, OwnOpts::APPROVED.no_id());

    b.flow(
        "own-validated-current",
        &flow_agent("own-validated-current"),
        None,
        Some(1),
        false,
    );
    b.own_row(
        "own-validated-current",
        1,
        OwnOpts {
            state: "validated",
            approved_at: None,
            ..OwnOpts::APPROVED
        },
    );

    // Registered package sources.
    seed_simple_pkg(b, "pkg-basic");
    seed_simple_pkg(b, "pkg-params");
    b.template("pkg-params", FAR_EXPIRY, Some(1), 7);

    let p_two = "p-pkg-two-versions-work";
    b.flow(
        "pkg-two-versions-work",
        &flow_agent("pkg-two-versions-work"),
        Some(p_two),
        Some(1),
        false,
    );
    let (h1, _, _) = b.pkg_version(p_two, 1, false);
    b.pkg_approval(p_two, 1, &h1, "approved", false);
    let (h2, _, _) = b.pkg_version(p_two, 2, false);
    b.pkg_approval(p_two, 2, &h2, "pending", false);
    b.pin("pkg-two-versions-work", 1);
    b.pin("pkg-two-versions-work", 2);
    b.template("pkg-two-versions-work", FAR_EXPIRY, Some(1), 2);
    b.live_run("run-pkg-two-v2", "pkg-two-versions-work", 2, None);

    let p_pend_idle = "p-pkg-pending-idle";
    b.flow(
        "pkg-pending-idle",
        &flow_agent("pkg-pending-idle"),
        Some(p_pend_idle),
        Some(2),
        false,
    );
    let (hp, _, _) = b.pkg_version(p_pend_idle, 2, false);
    b.pkg_approval(p_pend_idle, 2, &hp, "pending", false);
    b.pin("pkg-pending-idle", 2);
    b.template("pkg-pending-idle", FAR_EXPIRY, Some(2), 1);

    let p_held = "p-pkg-catalog-held";
    b.flow(
        "pkg-catalog-held",
        &flow_agent("pkg-catalog-held"),
        Some(p_held),
        Some(1),
        false,
    );
    let (hh, _, _) = b.pkg_version(p_held, 1, false);
    b.pkg_approval(p_held, 1, &hh, "approved", true);
    b.pin("pkg-catalog-held", 1);

    let p_mis = "p-pkg-hash-mismatch";
    b.flow(
        "pkg-hash-mismatch",
        &flow_agent("pkg-hash-mismatch"),
        Some(p_mis),
        Some(1),
        false,
    );
    let _ = b.pkg_version(p_mis, 1, false);
    let other_hash = crate::ids::code_hash("other-hash-script", "{}").to_vec();
    b.pkg_approval(p_mis, 1, &other_hash, "approved", false);
    b.pin("pkg-hash-mismatch", 1);

    let p_rstate = "p-pkg-revoked-state";
    b.flow(
        "pkg-revoked-state",
        &flow_agent("pkg-revoked-state"),
        Some(p_rstate),
        Some(1),
        false,
    );
    let (hr, _, _) = b.pkg_version(p_rstate, 1, false);
    b.pkg_approval(p_rstate, 1, &hr, "revoked", false);
    b.pin("pkg-revoked-state", 1);

    seed_simple_pkg(b, "pkg-revoked-pin-id");
    b.revoke_id(&pin_id("pkg-revoked-pin-id", 1));

    seed_simple_pkg(b, "pkg-revoked-approval-id");
    b.revoke_id(&app_id("p-pkg-revoked-approval-id", 1));

    seed_simple_pkg(b, "pkg-instance-revoked");
    b.revoke_instance("pkg-instance-revoked", 1, "instance revoked");

    seed_simple_pkg(b, "pkg-expired");
    b.template("pkg-expired", NOW, Some(1), 1);

    seed_simple_pkg(b, "pkg-expired-work");
    b.template("pkg-expired-work", NOW, Some(1), 1);
    b.live_run("run-pkg-exp-work", "pkg-expired-work", 1, None);

    // Catalog template sources.
    seed_simple_template(b, "tmpl-current");

    let ct_null = "ct-tmpl-null-approved";
    b.flow(
        "tmpl-null-approved",
        &flow_agent("tmpl-null-approved"),
        Some(ct_null),
        None,
        false,
    );
    b.catalog_row(ct_null, 2, CatOpts::ACTIVE.template());
    b.pin("tmpl-null-approved", 2);
    b.template("tmpl-null-approved", FAR_EXPIRY, Some(2), 4);

    let ct_moved = "ct-tmpl-moved-work";
    b.flow(
        "tmpl-moved-work",
        &flow_agent("tmpl-moved-work"),
        Some(ct_moved),
        None,
        false,
    );
    b.catalog_row(ct_moved, 1, CatOpts::ACTIVE.inactive().template());
    b.catalog_row(ct_moved, 2, CatOpts::ACTIVE.template());
    b.pin("tmpl-moved-work", 1);
    b.pin("tmpl-moved-work", 2);
    b.template("tmpl-moved-work", FAR_EXPIRY, Some(2), 2);
    b.live_run("run-tmpl-moved", "tmpl-moved-work", 1, None);

    seed_simple_template(b, "tmpl-expired");
    b.set_flow_expiry("tmpl-expired", NOW);
    seed_simple_template(b, "tmpl-expired-work");
    b.set_flow_expiry("tmpl-expired-work", NOW);
    b.live_run("run-tmpl-exp-work", "tmpl-expired-work", 1, None);

    let ct_rrev = "ct-tmpl-revoked-row";
    b.flow(
        "tmpl-revoked-row",
        &flow_agent("tmpl-revoked-row"),
        Some(ct_rrev),
        Some(1),
        false,
    );
    b.catalog_row(ct_rrev, 1, CatOpts::ACTIVE.template().revoked());
    b.pin("tmpl-revoked-row", 1);
    b.template("tmpl-revoked-row", FAR_EXPIRY, Some(1), 1);

    seed_simple_template(b, "tmpl-revoked-id");
    b.revoke_id(&pin_id("tmpl-revoked-id", 1));

    seed_simple_template(b, "tmpl-instance-revoked");
    b.revoke_instance("tmpl-instance-revoked", 1, "template instance revoked");

    let ct_noact = "ct-tmpl-no-active";
    b.flow(
        "tmpl-no-active",
        &flow_agent("tmpl-no-active"),
        Some(ct_noact),
        Some(1),
        false,
    );
    b.catalog_row(ct_noact, 1, CatOpts::ACTIVE.inactive().template());
    b.pin("tmpl-no-active", 1);
    b.template("tmpl-no-active", FAR_EXPIRY, Some(1), 1);

    // Catalog copy sources and edges.
    seed_simple_copy(b, "copy-basic");

    let cp_card = "cp-copy-card";
    let card_agent = flow_agent("copy-card");
    b.copy_flow("copy-card", CopySpec::on(cp_card, &card_agent, 1).by_card());
    b.catalog_row(cp_card, 1, CatOpts::ACTIVE);

    seed_simple_copy(b, "copy-two-inst");
    b.live_run(
        "live-copy-two-old",
        "copy-two-inst",
        1,
        Some("runinst-copy-two-old"),
    );

    let cp_off = "cp-copy-off";
    let off_agent = flow_agent("copy-off");
    b.copy_flow("copy-off", CopySpec::on(cp_off, &off_agent, 1).off());
    b.catalog_row(cp_off, 1, CatOpts::ACTIVE);

    let cp_det = "cp-copy-detached";
    let det_agent = flow_agent("copy-detached");
    b.copy_flow(
        "copy-detached",
        CopySpec::on(cp_det, &det_agent, 1).detached(),
    );
    b.catalog_row(cp_det, 1, CatOpts::ACTIVE);

    let cp_off_live = "cp-copy-off-live";
    let off_live_agent = flow_agent("copy-off-live");
    b.copy_flow(
        "copy-off-live",
        CopySpec::on(cp_off_live, &off_live_agent, 1).off(),
    );
    b.catalog_row(cp_off_live, 1, CatOpts::ACTIVE);
    b.live_run(
        "live-copy-off-work",
        "copy-off-live",
        1,
        Some("runinst-copy-off-live"),
    );

    let cp_det_live = "cp-copy-detached-live";
    let det_live_agent = flow_agent("copy-detached-live");
    b.copy_flow(
        "copy-detached-live",
        CopySpec::on(cp_det_live, &det_live_agent, 1).detached(),
    );
    b.catalog_row(cp_det_live, 1, CatOpts::ACTIVE);
    b.live_run(
        "live-copy-det-work",
        "copy-detached-live",
        1,
        Some("runinst-copy-det-live"),
    );

    seed_simple_copy(b, "copy-removed-live");
    b.set_removed("copy-removed-live", true);
    b.live_run(
        "live-copy-rem-work",
        "copy-removed-live",
        1,
        Some("runinst-copy-rem-work"),
    );

    seed_simple_copy(b, "copy-removed-same-pin");
    b.set_removed("copy-removed-same-pin", true);
    b.live_run(
        "live-copy-rem-same",
        "copy-removed-same-pin",
        1,
        Some(&serv_id("copy-removed-same-pin")),
    );

    let cp_noappr = "cp-copy-no-approval";
    let noappr_agent = flow_agent("copy-no-approval");
    b.copy_flow(
        "copy-no-approval",
        CopySpec::on(cp_noappr, &noappr_agent, 1).unapproved(),
    );
    b.catalog_row(cp_noappr, 1, CatOpts::ACTIVE);

    let cp_noappr_w = "cp-copy-no-approval-live";
    let noappr_w_agent = flow_agent("copy-no-approval-live");
    b.copy_flow(
        "copy-no-approval-live",
        CopySpec::on(cp_noappr_w, &noappr_w_agent, 1).unapproved(),
    );
    b.catalog_row(cp_noappr_w, 1, CatOpts::ACTIVE);
    b.live_run(
        "live-copy-noappr-work",
        "copy-no-approval-live",
        1,
        Some("runinst-copy-noappr"),
    );

    let cp_noact = "cp-copy-no-active";
    let noact_agent = flow_agent("copy-no-active");
    b.copy_flow("copy-no-active", CopySpec::on(cp_noact, &noact_agent, 1));
    b.catalog_row(cp_noact, 1, CatOpts::ACTIVE.inactive());

    let cp_noact_w = "cp-copy-no-active-live";
    let noact_w_agent = flow_agent("copy-no-active-live");
    b.copy_flow(
        "copy-no-active-live",
        CopySpec::on(cp_noact_w, &noact_w_agent, 1),
    );
    b.catalog_row(cp_noact_w, 1, CatOpts::ACTIVE.inactive());
    b.live_run(
        "live-copy-noact-work",
        "copy-no-active-live",
        1,
        Some("runinst-copy-noact"),
    );

    let cp_noserv = "cp-copy-no-serving";
    let noserv_agent = flow_agent("copy-no-serving");
    b.copy_flow(
        "copy-no-serving",
        CopySpec::on(cp_noserv, &noserv_agent, 1).no_serving(),
    );
    b.catalog_row(cp_noserv, 1, CatOpts::ACTIVE);

    let cp_noserv_w = "cp-copy-no-serving-live";
    let noserv_w_agent = flow_agent("copy-no-serving-live");
    b.copy_flow(
        "copy-no-serving-live",
        CopySpec::on(cp_noserv_w, &noserv_w_agent, 1).no_serving(),
    );
    b.catalog_row(cp_noserv_w, 1, CatOpts::ACTIVE);
    b.live_run(
        "live-copy-noserv-work",
        "copy-no-serving-live",
        1,
        Some("runinst-copy-noserv"),
    );

    let cp_rv = "cp-copy-revoked-version";
    let rv_agent = flow_agent("copy-revoked-version");
    b.copy_flow("copy-revoked-version", CopySpec::on(cp_rv, &rv_agent, 1));
    b.catalog_row(cp_rv, 1, CatOpts::ACTIVE.revoked());
    b.live_run(
        "live-copy-revv-work",
        "copy-revoked-version",
        1,
        Some("runinst-copy-revv"),
    );

    seed_simple_copy(b, "copy-revoked-serving-id");
    b.revoke_id(&serv_id("copy-revoked-serving-id"));

    seed_simple_copy(b, "copy-revoked-work-id");
    b.revoke_id("runinst-rev-work");
    b.live_run(
        "live-copy-rev-work",
        "copy-revoked-work-id",
        1,
        Some("runinst-rev-work"),
    );

    // Overlaps for one flow and one version.
    let ov_pc = "p-ov-pkg-copy";
    let ov_pc_agent = flow_agent("ov-pkg-copy");
    b.flow("ov-pkg-copy", &ov_pc_agent, Some(ov_pc), Some(1), false);
    let (ov_pc_ph, _, _) = b.pkg_version(ov_pc, 1, false);
    b.pkg_approval(ov_pc, 1, &ov_pc_ph, "approved", false);
    b.pin("ov-pkg-copy", 1);
    b.copy_row("ov-pkg-copy", CopySpec::on(ov_pc, &ov_pc_agent, 1));
    b.catalog_row(ov_pc, 1, CatOpts::ACTIVE);

    let ov_pt = "p-ov-pkg-tmpl";
    let ov_pt_agent = flow_agent("ov-pkg-tmpl");
    b.flow("ov-pkg-tmpl", &ov_pt_agent, Some(ov_pt), Some(1), false);
    let (ov_pt_ph, _, _) = b.pkg_version(ov_pt, 1, false);
    b.pkg_approval(ov_pt, 1, &ov_pt_ph, "approved", false);
    b.pin("ov-pkg-tmpl", 1);
    b.catalog_row(ov_pt, 1, CatOpts::ACTIVE.template());
    b.template("ov-pkg-tmpl", FAR_EXPIRY, Some(1), 5);

    let ov_ptf = "p-ov-pkg-tmpl-fb";
    let ov_ptf_agent = flow_agent("ov-pkg-tmpl-fb");
    b.flow(
        "ov-pkg-tmpl-fb",
        &ov_ptf_agent,
        Some(ov_ptf),
        Some(1),
        false,
    );
    b.catalog_row(ov_ptf, 1, CatOpts::ACTIVE.template());
    b.pin("ov-pkg-tmpl-fb", 1);
    b.template("ov-pkg-tmpl-fb", FAR_EXPIRY, Some(1), 6);
    let (ov_ptf_h2, _, _) = b.pkg_version(ov_ptf, 2, false);
    b.pkg_approval(ov_ptf, 2, &ov_ptf_h2, "approved", false);
    b.pin("ov-pkg-tmpl-fb", 2);
    b.live_run("run-ov-pkg-tmpl-fb-v2", "ov-pkg-tmpl-fb", 2, None);

    let ov_co = "cp-ov-copy-on-own";
    let ov_co_agent = flow_agent("ov-copy-on-own");
    b.copy_flow("ov-copy-on-own", CopySpec::on(ov_co, &ov_co_agent, 1));
    b.catalog_row(ov_co, 1, CatOpts::ACTIVE);
    b.own_row("ov-copy-on-own", 1, OwnOpts::APPROVED);

    let ov_coff = "cp-ov-copy-off-own";
    let ov_coff_agent = flow_agent("ov-copy-off-own");
    b.copy_flow(
        "ov-copy-off-own",
        CopySpec::on(ov_coff, &ov_coff_agent, 1).off(),
    );
    b.catalog_row(ov_coff, 1, CatOpts::ACTIVE);
    b.own_row("ov-copy-off-own", 1, OwnOpts::APPROVED);

    let ov_cdet = "cp-ov-copy-detached-own";
    let ov_cdet_agent = flow_agent("ov-copy-detached-own");
    b.copy_flow(
        "ov-copy-detached-own",
        CopySpec::on(ov_cdet, &ov_cdet_agent, 1).detached(),
    );
    b.catalog_row(ov_cdet, 1, CatOpts::ACTIVE);
    b.own_row("ov-copy-detached-own", 1, OwnOpts::APPROVED);

    let ov_cdetl = "cp-ov-copy-det-own-live";
    let ov_cdetl_agent = flow_agent("ov-copy-det-own-live");
    b.copy_flow(
        "ov-copy-det-own-live",
        CopySpec::on(ov_cdetl, &ov_cdetl_agent, 1).detached(),
    );
    b.catalog_row(ov_cdetl, 1, CatOpts::ACTIVE);
    b.own_row("ov-copy-det-own-live", 1, OwnOpts::APPROVED);
    b.live_run(
        "live-ov-det-own",
        "ov-copy-det-own-live",
        1,
        Some("runinst-ov-det-own"),
    );
}

/// Bad-hash rows only: `source::all` and `route_keys` still return Ok.
fn seed_malformed_cases(b: &mut FixtureBuilder) {
    b.flow(
        "mal-hash-own",
        &flow_agent("mal-hash-own"),
        None,
        Some(1),
        false,
    );
    b.own_row("mal-hash-own", 1, OwnOpts::APPROVED.bad_hash());

    let mh_pkg = "p-mal-hash-package";
    b.flow(
        "mal-hash-package",
        &flow_agent("mal-hash-package"),
        Some(mh_pkg),
        Some(1),
        false,
    );
    let (h_pkg, _, _) = b.pkg_version(mh_pkg, 1, true);
    b.pkg_approval(mh_pkg, 1, &h_pkg, "approved", false);
    b.pin("mal-hash-package", 1);

    let mh_tmpl = "ct-mal-hash-template";
    b.flow(
        "mal-hash-template",
        &flow_agent("mal-hash-template"),
        Some(mh_tmpl),
        Some(1),
        false,
    );
    b.catalog_row(mh_tmpl, 1, CatOpts::ACTIVE.template().bad_hash());
    b.pin("mal-hash-template", 1);
    b.template("mal-hash-template", FAR_EXPIRY, Some(1), 1);

    let mh_copy = "cp-mal-hash-copy";
    b.copy_flow(
        "mal-hash-copy",
        CopySpec::on(mh_copy, &flow_agent("mal-hash-copy"), 1),
    );
    b.catalog_row(mh_copy, 1, CatOpts::ACTIVE.bad_hash());

    // Malformed lower-precedence rows behind a valid higher one.
    let hide_pkg = "p-mal-hide-under-pkg";
    let hide_pkg_agent = flow_agent("mal-hide-under-pkg");
    b.flow(
        "mal-hide-under-pkg",
        &hide_pkg_agent,
        Some(hide_pkg),
        Some(1),
        false,
    );
    let (good_ph, _, _) = b.pkg_version(hide_pkg, 1, false);
    b.pkg_approval(hide_pkg, 1, &good_ph, "approved", false);
    b.pin("mal-hide-under-pkg", 1);
    b.catalog_row(hide_pkg, 1, CatOpts::ACTIVE.bad_hash());
    b.copy_row(
        "mal-hide-under-pkg",
        CopySpec::on(hide_pkg, &hide_pkg_agent, 1),
    );
    b.own_row("mal-hide-under-pkg", 1, OwnOpts::APPROVED.bad_hash());

    let hide_copy = "p-mal-hide-pkg-under-copy";
    let hide_copy_agent = flow_agent("mal-hide-pkg-under-copy");
    b.flow(
        "mal-hide-pkg-under-copy",
        &hide_copy_agent,
        Some(hide_copy),
        Some(1),
        false,
    );
    b.catalog_row(hide_copy, 1, CatOpts::ACTIVE);
    b.copy_row(
        "mal-hide-pkg-under-copy",
        CopySpec::on(hide_copy, &hide_copy_agent, 1),
    );
    let (bad_ph, _, _) = b.pkg_version(hide_copy, 1, true);
    b.pkg_approval(hide_copy, 1, &bad_ph, "approved", false);
    b.pin("mal-hide-pkg-under-copy", 1);

    let hide_own = "cp-mal-hide-own-under-copy";
    b.copy_flow(
        "mal-hide-own-under-copy",
        CopySpec::on(hide_own, &flow_agent("mal-hide-own-under-copy"), 1),
    );
    b.catalog_row(hide_own, 1, CatOpts::ACTIVE);
    b.own_row("mal-hide-own-under-copy", 1, OwnOpts::APPROVED.bad_hash());

    let exp_own = "cp-mal-own-under-rev-copy";
    b.copy_flow(
        "mal-own-under-rev-copy",
        CopySpec::on(exp_own, &flow_agent("mal-own-under-rev-copy"), 1),
    );
    b.catalog_row(exp_own, 1, CatOpts::ACTIVE.revoked());
    b.own_row("mal-own-under-rev-copy", 1, OwnOpts::APPROVED.bad_hash());
}

fn seed_healthy_pair(b: &mut FixtureBuilder) {
    seed_simple_own(b, "ok-own");
    seed_simple_pkg(b, "ok-pkg");
}

fn seed_bad_version(b: &mut FixtureBuilder, kind: &str) {
    match kind {
        "own-big" => {
            b.flow(
                "bv-own",
                &flow_agent("bv-own"),
                None,
                Some(BIG_VERSION),
                false,
            );
            b.own_row("bv-own", BIG_VERSION, OwnOpts::APPROVED);
        }
        "pkg-big" => {
            let p = "p-bv-pkg";
            b.flow(
                "bv-pkg",
                &flow_agent("bv-pkg"),
                Some(p),
                Some(BIG_VERSION),
                false,
            );
            let (h, _, _) = b.pkg_version(p, BIG_VERSION, false);
            b.pkg_approval(p, BIG_VERSION, &h, "approved", false);
            b.pin("bv-pkg", BIG_VERSION);
        }
        "tmpl-big" => {
            let p = "ct-bv-tmpl";
            b.flow(
                "bv-tmpl",
                &flow_agent("bv-tmpl"),
                Some(p),
                Some(BIG_VERSION),
                false,
            );
            b.catalog_row(p, BIG_VERSION, CatOpts::ACTIVE.template());
            b.pin("bv-tmpl", BIG_VERSION);
            b.template("bv-tmpl", FAR_EXPIRY, Some(BIG_VERSION), 1);
        }
        "tmpl-big-null-approved" => {
            let p = "ct-bv-tmpl-null";
            b.flow(
                "bv-tmpl-null",
                &flow_agent("bv-tmpl-null"),
                Some(p),
                None,
                false,
            );
            b.catalog_row(p, BIG_VERSION, CatOpts::ACTIVE.template());
            b.pin("bv-tmpl-null", BIG_VERSION);
            b.template("bv-tmpl-null", FAR_EXPIRY, Some(BIG_VERSION), 1);
        }
        "copy-big" | "copy-big-rev-instance" => {
            let p = "cp-bv-copy";
            b.copy_flow(
                "bv-copy",
                CopySpec::on(p, &flow_agent("bv-copy"), BIG_VERSION),
            );
            b.catalog_row(p, BIG_VERSION, CatOpts::ACTIVE);
            if kind == "copy-big-rev-instance" {
                b.revoke_instance("bv-copy", BIG_VERSION, "revoked big version");
            }
        }
        other => panic!("unknown bad version case {other}"),
    }
}

const STATE_FLOWS: [&str; 5] = [
    "state-own",
    "state-pkg",
    "state-tmpl",
    "state-copy",
    "state-copy-work",
];

fn seed_state_flows(b: &mut FixtureBuilder) {
    for flow in STATE_FLOWS {
        let owner = flow_agent(flow);
        match flow {
            "state-own" => {
                b.flow(flow, &owner, None, Some(1), false);
                b.own_row(flow, 1, OwnOpts::APPROVED);
                b.template(flow, FAR_EXPIRY, None, 1);
            }
            "state-pkg" => {
                let p = "p-state-pkg";
                b.flow(flow, &owner, Some(p), Some(1), false);
                let (h, _, _) = b.pkg_version(p, 1, false);
                b.pkg_approval(p, 1, &h, "approved", false);
                b.pin(flow, 1);
                b.template(flow, FAR_EXPIRY, None, 1);
            }
            "state-tmpl" => {
                let p = "ct-state-tmpl";
                b.flow(flow, &owner, Some(p), Some(1), false);
                b.catalog_row(p, 1, CatOpts::ACTIVE.template());
                b.pin(flow, 1);
                b.template(flow, FAR_EXPIRY, Some(1), 1);
            }
            "state-copy" | "state-copy-work" => {
                let p = if flow == "state-copy" {
                    "cp-state-copy"
                } else {
                    "cp-state-copy-work"
                };
                b.copy_flow(flow, CopySpec::on(p, &owner, 1));
                b.catalog_row(p, 1, CatOpts::ACTIVE);
                b.template(flow, FAR_EXPIRY, None, 1);
                if flow == "state-copy-work" {
                    b.live_run(
                        "live-state-copy-work",
                        flow,
                        1,
                        Some("runinst-state-copy-work"),
                    );
                }
            }
            other => panic!("unknown state flow {other}"),
        }
    }
}

type OneProbes = Vec<(u32, Option<String>)>;
type RunProbes = Vec<(u32, String)>;

fn state_probes(flow: &str) -> (OneProbes, RunProbes) {
    let probes = match flow {
        "state-own" => vec![
            (1, None),
            (1, Some(own_id(flow, 1))),
            (1, Some(serv_id(flow))),
            (2, None),
        ],
        "state-copy" | "state-copy-work" => vec![
            (1, None),
            (1, Some(serv_id(flow))),
            (1, Some("runinst-state-copy-work".to_owned())),
            (2, None),
        ],
        _ => vec![
            (1, None),
            (1, Some(pin_id(flow, 1))),
            (1, Some(serv_id(flow))),
            (2, None),
        ],
    };
    let runs = if flow == "state-copy-work" {
        vec![
            (1, "live-state-copy-work".to_owned()),
            (1, "missing-run".to_owned()),
        ]
    } else {
        vec![(1, "missing-run".to_owned()), (2, "missing-run".to_owned())]
    };
    (probes, runs)
}

fn digest32(bytes: &[u8]) -> [u8; 32] {
    crate::model::digest(bytes.to_vec()).unwrap()
}

fn expect_store<T: std::fmt::Debug>(r: crate::Result<T>, what: &str) {
    assert!(matches!(r, Err(CoreError::Store(_))), "{what}: {r:?}");
}

fn expect_corrupt<T: std::fmt::Debug>(r: crate::Result<T>, what: &str) {
    assert!(matches!(r, Err(CoreError::Corrupt(_))), "{what}: {r:?}");
}

fn expect_none<T: std::fmt::Debug>(r: crate::Result<Option<T>>, what: &str) {
    assert!(matches!(r, Ok(None)), "{what}: {r:?}");
}

fn ref_scope_for(conn: &Connection, now: i64, flow: &str) -> Vec<Labelled<CandidateView>> {
    reference::scope_all(conn, now)
        .unwrap()
        .into_iter()
        .filter(|l| l.value.flow == flow)
        .collect()
}

fn assert_scope_sources(conn: &Connection, now: i64, flow: &str, expected: &[Source]) {
    let mut got: Vec<Source> = ref_scope_for(conn, now, flow)
        .iter()
        .map(|l| l.source)
        .collect();
    got.sort();
    let mut want = expected.to_vec();
    want.sort();
    assert_eq!(got, want, "reference scope source labels for {flow}");

    let prod_all = scope_candidates_for(conn, now, flow);
    assert_eq!(
        prod_all.len(),
        expected.len(),
        "production source::all candidate count for {flow}"
    );
}

fn scope_candidates_for(conn: &Connection, now: i64, flow: &str) -> Vec<CandidateView> {
    source::all(conn, now)
        .unwrap()
        .into_iter()
        .filter(|c| c.flow == flow)
        .map(|c| CandidateView::from_source(&c))
        .collect()
}

fn own_payload(conn: &Connection, flow: &str, version: i64) -> (Vec<u8>, String, String) {
    conn.query_row(
        "SELECT code_hash,script,manifest FROM installs WHERE flow_id=?1 AND version=?2",
        params![flow, version],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn package_payload(conn: &Connection, package: &str, version: i64) -> (Vec<u8>, String, String) {
    conn.query_row(
        "SELECT code_hash,script,manifest FROM package_versions WHERE package=?1 AND version=?2",
        params![package, version],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn catalog_payload(conn: &Connection, package: &str, version: i64) -> (Vec<u8>, String, String) {
    conn.query_row(
        "SELECT code_hash,script,manifest FROM catalog_installs WHERE package=?1 AND version=?2",
        params![package, version],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn assert_approval_payload(
    approved: &install::Approved,
    version: u32,
    hash: &[u8],
    script: &str,
    manifest: &str,
) {
    assert_eq!(approved.version, version, "approved version");
    assert_eq!(approved.code_hash.as_slice(), hash, "approved hash");
    assert_eq!(approved.script, script, "approved script");
    assert_eq!(approved.manifest, manifest, "approved manifest");
}

fn assert_view_approval_payload(
    approved: &ApprovalView,
    version: u32,
    hash: &[u8],
    script: &str,
    manifest: &str,
) {
    assert_eq!(approved.version, version);
    assert_eq!(approved.code_hash.as_slice(), hash);
    assert_eq!(approved.script, script);
    assert_eq!(approved.manifest, manifest);
}

fn ref_install_for(conn: &Connection, flow: &str) -> Option<Labelled<ApprovalView>> {
    reference::install_approved(conn, flow).unwrap()
}

fn ref_pkg_for(conn: &Connection, flow: &str) -> Option<Labelled<ApprovalView>> {
    reference::packages_approved(conn, flow).unwrap()
}

fn ref_current_for(conn: &Connection, flow: &str) -> Option<Labelled<ServingView>> {
    reference::serving_current(conn, flow).unwrap()
}

fn prod_install_view(conn: &Connection, flow: &str) -> Option<ApprovalView> {
    install::approved(conn, flow)
        .unwrap()
        .map(|a| ApprovalView::from_approved(&a))
}

fn prod_pkg_view(conn: &Connection, flow: &str) -> Option<ApprovalView> {
    packages::approved(conn, flow)
        .unwrap()
        .map(|a| ApprovalView::from_approved(&a))
}

fn prod_current_view(conn: &Connection, flow: &str) -> Option<ServingView> {
    serving_install::current(conn, flow)
        .unwrap()
        .map(|s| ServingView::from_serving(&s))
}

fn assert_ref_install_matches_prod(conn: &Connection, flow: &str, label: Source) {
    let refr = reference::install_approved(conn, flow).unwrap();
    let prod = install::approved(conn, flow).unwrap();
    let prod_view = prod.as_ref().map(ApprovalView::from_approved);
    assert_eq!(
        refr.as_ref().map(|l| l.source),
        Some(label),
        "reference install::approved label for {flow}"
    );
    let prod_labelled = prod_view.map(|value| Labelled {
        source: label,
        value,
    });
    match (refr.as_ref(), prod_labelled.as_ref()) {
        (Some(r), Some(p)) => {
            cmp_labelled("install::approved labelled", r, p, same_approval).unwrap()
        }
        (None, None) => {}
        _ => panic!("install::approved presence mismatch for {flow}"),
    }
}

#[test]
fn matrix_compares_each_reader_with_its_own_reference_on_new_fixture() {
    let c = connection();
    with_fixture(&c, |b| {
        seed_base_cases(b);
        seed_malformed_cases(b);
    });

    let mut total = assert_readers(&c, NOW, &[], &[]);
    let at_earlier = assert_readers(&c, NOW - 1, &[], &[]);
    total.merge(at_earlier);
    assert!(total.checks > 1_000, "{total:?}");
    assert!(total.accepted > 0, "{total:?}");
    assert!(total.rejected > 0, "{total:?}");
    assert!(total.errors > 0, "{total:?}");

    assert_scope_sources(&c, NOW, "own-current", &[Source::Own]);
    assert_scope_sources(&c, NOW, "pkg-basic", &[Source::Package]);
    assert_scope_sources(&c, NOW, "tmpl-current", &[Source::CatalogTemplate]);
    assert_scope_sources(&c, NOW, "copy-basic", &[Source::CatalogCopy]);
}

#[test]
fn own_and_package_cases_keep_their_old_answers() {
    let c = connection();
    with_fixture(&c, seed_base_cases);
    let stats = assert_readers(&c, NOW, &[], &[]);
    assert!(stats.accepted > 0 && stats.rejected > 0);
    assert_eq!(
        stats.errors, 0,
        "base cases have no malformed rows: {stats:?}"
    );

    // Own: current, superseded with/without work, never approved, removed, revoked, no id.
    {
        let f = "own-current";
        assert_scope_sources(&c, NOW, f, &[Source::Own]);
        assert_ref_install_matches_prod(&c, f, Source::Own);
        assert_eq!(ref_pkg_for(&c, f), None);
        assert_eq!(prod_pkg_view(&c, f), None);
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::Own);
        let cur = prod_current_view(&c, f).unwrap();
        assert!(!cur.held && !cur.revoked && cur.catalog_install.is_none());
        assert_eq!(cur.route, flow_route_key(f, 1));
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "own-sup-live";
        assert_scope_sources(&c, NOW, f, &[Source::Own, Source::Own]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(
            all.iter().map(|c| c.version).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(all[0].required && !all[1].required);
        assert_eq!(all[0].install, own_id(f, 1));
        let for_run = source::for_run(&c, NOW, f, 1, "run-own-sup-live").unwrap();
        assert_eq!(for_run.unwrap().install, own_id(f, 1));
        // for_run only looks up catalog_run_installs for (run, flow); without a
        // row there it delegates to one(flow, version_arg, None).
        assert_eq!(
            source::for_run(&c, NOW, f, 2, "run-own-sup-live")
                .unwrap()
                .unwrap()
                .version,
            2
        );
        assert_eq!(install::approved(&c, f).unwrap().unwrap().version, 2);
        assert_eq!(serving_install::current(&c, f).unwrap().unwrap().version, 2);
    }

    {
        let f = "own-sup-obl";
        assert_scope_sources(&c, NOW, f, &[Source::Own, Source::Own]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all[0].version, 1);
        assert!(all[0].required, "open obligation retains version 1");
        assert_eq!(all[1].version, 2);
        assert!(!all[1].required);
        assert!(source::one(&c, NOW, f, 3, None).unwrap().is_none());
    }

    {
        let f = "own-sup-idle";
        assert_scope_sources(&c, NOW, f, &[Source::Own]);
        assert_eq!(scope_candidates_for(&c, NOW, f)[0].version, 2);
        assert!(source::one(&c, NOW, f, 1, None).unwrap().is_none());
    }

    {
        let f = "own-sup-never-approved";
        assert_scope_sources(&c, NOW, f, &[Source::Own]);
        assert_eq!(scope_candidates_for(&c, NOW, f)[0].version, 2);
        assert!(
            source::for_run(&c, NOW, f, 1, "run-own-never")
                .unwrap()
                .is_none(),
            "superseded with approved_at NULL is not retained by work"
        );
    }

    {
        let f = "own-removed";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[(1, "missing-run".to_owned())]);
        assert_scope_absent(&raw);
        let (hash, script, manifest) = own_payload(&c, f, 1);
        let a = install::approved(&c, f).unwrap().unwrap();
        assert_approval_payload(&a, 1, &hash, &script, &manifest);
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Own);
        expect_none(packages::approved(&c, f), "own-removed packages::approved");
        expect_none(serving_install::current(&c, f), "own-removed current");
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "own-approved-row-revoked";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        let (hash, script, manifest) = own_payload(&c, f, 1);
        assert_approval_payload(
            &install::approved(&c, f).unwrap().unwrap(),
            1,
            &hash,
            &script,
            &manifest,
        );
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(cur.revoked && !cur.held);
        assert_eq!(
            crate::install::revocation(&c, f, 1).unwrap().as_deref(),
            Some("row revoked")
        );
        assert_eq!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted {
                version: 1,
                code_hash: digest32(&hash),
            }))
        );
    }

    {
        let f = "own-no-install-id";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        assert!(install::approved(&c, f).unwrap().is_some());
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(!cur.revoked && cur.catalog_install.is_none());
        assert_eq!(cur.route, flow_route_key(f, 1));
    }

    {
        let f = "own-validated-current";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), "validated own admission");
        expect_none(serving_install::current(&c, f), "validated own current");
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    // Package: baseline, bindings/incarnation, pending work/no-work, held, revocations, expiry.
    {
        let f = "pkg-basic";
        assert_scope_sources(&c, NOW, f, &[Source::Package]);
        let cand = &scope_candidates_for(&c, NOW, f)[0];
        assert!(cand.approved && !cand.required && cand.instance && !cand.catalog);
        assert_eq!(cand.bindings, None);
        assert_eq!(cand.incarnation, 0);
        assert_eq!(cand.route_key(), flow_route_key(f, 1));
        assert_eq!(cand.catalog_install(), None);
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Package);
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::Package);
        assert!(prod_pkg_view(&c, f).is_some());
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::Package);
        let cur = prod_current_view(&c, f).unwrap();
        assert!(!cur.held && !cur.revoked && cur.catalog_install.is_none());
        assert_eq!(cur.route, flow_route_key(f, 1));
    }

    {
        let f = "pkg-params";
        let cand = &scope_candidates_for(&c, NOW, f)[0];
        assert_eq!(cand.incarnation, 7);
        assert!(cand.bindings.is_some());
    }

    {
        let f = "pkg-two-versions-work";
        assert_scope_sources(&c, NOW, f, &[Source::Package, Source::Package]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all[0].version, 1);
        assert!(all[0].approved && !all[0].required);
        assert_eq!(all[1].version, 2);
        assert!(!all[1].approved && all[1].required);
        assert_eq!(source::route_keys(&c, NOW, f).unwrap().len(), 2);
        let one2 = source::one(&c, NOW, f, 2, None).unwrap().unwrap();
        assert!(!one2.approved && one2.required);
        let run_cand = source::for_run(&c, NOW, f, 2, "run-pkg-two-v2")
            .unwrap()
            .unwrap();
        assert!(!run_cand.approved && run_cand.version == 2);
        assert_eq!(install::approved(&c, f).unwrap().unwrap().version, 1);
        assert_eq!(serving_install::current(&c, f).unwrap().unwrap().version, 1);
    }

    {
        let f = "pkg-pending-idle";
        let raw = raw_answers(&c, NOW, f, &[(2, None), (2, Some(pin_id(f, 2)))], &[]);
        assert_scope_absent(&raw);
        let a = install::approved(&c, f).unwrap().unwrap();
        assert_eq!(a.version, 2);
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Package);
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::Package);
        expect_none(serving_install::current(&c, f), "pending idle current");
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 2, .. }))
        ));
    }

    {
        let f = "pkg-catalog-held";
        assert_scope_sources(&c, NOW, f, &[Source::Package]);
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(cur.held && !cur.revoked);
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "pkg-hash-mismatch";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(serving_install::current(&c, f), "hash mismatch current");
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(packages::approved(&c, f).unwrap().is_some());
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "pkg-revoked-state";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(cur.revoked && !cur.held);
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "pkg-revoked-pin-id";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        assert!(serving_install::current(&c, f).unwrap().unwrap().revoked);
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "pkg-revoked-approval-id";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(
            !cur.revoked,
            "current checks revoked_install_ids on pin.install_id"
        );
        assert!(install::approved(&c, f).unwrap().is_some());
    }

    {
        let f = "pkg-instance-revoked";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), "pkg instance revoked admission");
        expect_none(packages::approved(&c, f), "pkg instance revoked packages");
        assert!(serving_install::current(&c, f).unwrap().unwrap().revoked);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    for f in ["pkg-expired", "pkg-expired-work"] {
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(packages::approved(&c, f).unwrap().is_some());
        assert!(serving_install::current(&c, f).unwrap().is_some());
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
        assert_scope_sources(&c, NOW - 1, f, &[Source::Package]);
        assert!(matches!(
            run_gate(&c, f, NOW - 1),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }
    assert!(
        source::for_run(&c, NOW, "pkg-expired-work", 1, "run-pkg-exp-work")
            .unwrap()
            .is_none()
    );
}

#[test]
fn template_and_copy_cases_keep_their_old_answers() {
    let c = connection();
    with_fixture(&c, seed_base_cases);
    assert_readers(&c, NOW, &[], &[]);

    {
        let f = "tmpl-current";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogTemplate]);
        let cand = &scope_candidates_for(&c, NOW, f)[0];
        assert!(cand.instance && !cand.catalog && cand.approved && !cand.required);
        assert_eq!(cand.incarnation, 3);
        assert_eq!(
            ref_install_for(&c, f).unwrap().source,
            Source::CatalogTemplate
        );
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::CatalogTemplate);
        assert_eq!(prod_pkg_view(&c, f), ref_pkg_for(&c, f).map(|l| l.value));
        assert_eq!(
            ref_current_for(&c, f).unwrap().source,
            Source::CatalogTemplate
        );
        let cur = prod_current_view(&c, f).unwrap();
        assert_eq!(cur.catalog_install, None);
        assert_eq!(cur.route, flow_route_key(f, 1));
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "tmpl-null-approved";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogTemplate]);
        assert_eq!(scope_candidates_for(&c, NOW, f)[0].version, 2);
        expect_none(install::approved(&c, f), "null approved template admission");
        expect_none(packages::approved(&c, f), "null approved template packages");
        expect_none(
            serving_install::current(&c, f),
            "null approved template current",
        );
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "tmpl-moved-work";
        assert_scope_sources(
            &c,
            NOW,
            f,
            &[Source::CatalogTemplate, Source::CatalogTemplate],
        );
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all[0].version, 1);
        assert!(all[0].required && !all[1].required);
        assert_eq!(all[1].version, 2);
    }

    for f in ["tmpl-expired", "tmpl-expired-work"] {
        assert_scope_sources(&c, NOW, f, &[]);
        assert_eq!(
            ref_install_for(&c, f).unwrap().source,
            Source::CatalogTemplate
        );
        assert!(prod_install_view(&c, f).is_some());
        assert!(prod_pkg_view(&c, f).is_some());
        let cur = prod_current_view(&c, f).unwrap();
        assert!(!cur.revoked);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
        assert_scope_sources(&c, NOW - 1, f, &[Source::CatalogTemplate]);
    }
    assert!(
        source::for_run(&c, NOW, "tmpl-expired-work", 1, "run-tmpl-exp-work")
            .unwrap()
            .is_none()
    );

    {
        let f = "tmpl-revoked-row";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), "revoked template row admission");
        expect_none(packages::approved(&c, f), "revoked template row packages");
        assert!(serving_install::current(&c, f).unwrap().unwrap().revoked);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "tmpl-revoked-id";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        assert_ref_install_matches_prod(&c, f, Source::CatalogTemplate);
        assert!(prod_pkg_view(&c, f).is_some());
        assert!(prod_current_view(&c, f).unwrap().revoked);
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "tmpl-instance-revoked";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(
            install::approved(&c, f),
            "template instance revoked admission",
        );
        expect_none(
            packages::approved(&c, f),
            "template instance revoked packages",
        );
        assert!(prod_current_view(&c, f).unwrap().revoked);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "tmpl-no-active";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), "template no active admission");
        expect_none(packages::approved(&c, f), "template no active packages");
        expect_none(
            serving_install::current(&c, f),
            "template no active current",
        );
    }

    {
        let f = "copy-basic";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy]);
        let cand = &scope_candidates_for(&c, NOW, f)[0];
        assert_eq!(cand.install, serv_id(f));
        assert_eq!(cand.catalog_install(), Some(serv_id(f).as_str()));
        assert!(cand.catalog && cand.instance && cand.approved && !cand.required);
        assert_ref_install_matches_prod(&c, f, Source::CatalogCopy);
        expect_none(
            packages::approved(&c, f),
            "copy packages::approved is never copy",
        );
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::CatalogCopy);
        let cur = prod_current_view(&c, f).unwrap();
        assert_eq!(cur.catalog_install.as_deref(), Some(serv_id(f).as_str()));
        assert_eq!(cur.route, catalog_flow_route_key(f, 1, &serv_id(f)));
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    assert_scope_sources(&c, NOW, "copy-card", &[Source::CatalogCopy]);

    {
        let f = "copy-two-inst";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy, Source::CatalogCopy]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].install, "runinst-copy-two-old");
        assert!(all[0].required);
        assert_eq!(all[1].install, serv_id(f));
        assert!(!all[1].required);
        assert_eq!(all[0].version, 1);
        assert_eq!(all[1].version, 1);
        assert_eq!(source::route_keys(&c, NOW, f).unwrap().len(), 2);
        assert!(source::one(&c, NOW, f, 1, None).unwrap().is_none());
        assert_eq!(
            source::one(&c, NOW, f, 1, Some("runinst-copy-two-old"))
                .unwrap()
                .unwrap()
                .install,
            "runinst-copy-two-old"
        );
        assert_eq!(
            source::for_run(&c, NOW, f, 1, "live-copy-two-old")
                .unwrap()
                .unwrap()
                .install,
            "runinst-copy-two-old"
        );
        assert!(
            source::for_run(&c, NOW, f, 2, "live-copy-two-old")
                .unwrap()
                .is_none()
        );
        assert!(
            source::for_run(&c, NOW, f, 1, "missing-run")
                .unwrap()
                .is_none(),
            "for_run without a catalog_run_installs row passes None install to one"
        );
    }

    for f in ["copy-off", "copy-detached"] {
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), f);
        expect_none(serving_install::current(&c, f), f);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    for (f, work_install, run) in [
        (
            "copy-off-live",
            "runinst-copy-off-live",
            "live-copy-off-work",
        ),
        (
            "copy-detached-live",
            "runinst-copy-det-live",
            "live-copy-det-work",
        ),
        (
            "copy-no-approval-live",
            "runinst-copy-noappr",
            "live-copy-noappr-work",
        ),
        (
            "copy-no-serving-live",
            "runinst-copy-noserv",
            "live-copy-noserv-work",
        ),
    ] {
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].install, work_install);
        assert!(all[0].required);
        assert!(
            source::one(&c, NOW, f, 1, Some(&serv_id(f)))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            source::for_run(&c, NOW, f, 1, run)
                .unwrap()
                .unwrap()
                .install,
            work_install
        );
        let admission = prod_install_view(&c, f);
        match f {
            "copy-off-live" | "copy-detached-live" => assert!(admission.is_none()),
            _ => assert!(admission.is_some()),
        }
        expect_none(serving_install::current(&c, f), f);
        if matches!(f, "copy-off-live" | "copy-detached-live") {
            assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
        } else {
            assert!(matches!(
                run_gate(&c, f, NOW),
                Ok(Ok(GateOutcome::Granted { version: 1, .. }))
            ));
        }
    }

    {
        let f = "copy-removed-live";
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].install, "runinst-copy-rem-work");
        assert!(
            source::one(&c, NOW, f, 1, Some(&serv_id(f)))
                .unwrap()
                .is_none()
        );
        expect_none(install::approved(&c, f), "removed copy admission");
        expect_none(serving_install::current(&c, f), "removed copy current");
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "copy-removed-same-pin";
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].install, serv_id(f));
        assert!(
            all[0].required,
            "live run on serving install marks it required"
        );
        assert!(install::approved(&c, f).unwrap().is_none());
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    for f in ["copy-no-active", "copy-no-active-live"] {
        assert!(scope_candidates_for(&c, NOW, f).is_empty());
        assert!(ref_install_for(&c, f).is_none());
        assert!(prod_install_view(&c, f).is_none());
        expect_none(packages::approved(&c, f), f);
        expect_none(serving_install::current(&c, f), f);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
        expect_none(source::one(&c, NOW, f, 1, Some(&serv_id(f))), f);
    }
    assert_scope_absent(&raw_answers(&c, NOW, "copy-no-active", &[(1, None)], &[]));
    let retained = source::for_run(&c, NOW, "copy-no-active-live", 1, "live-copy-noact-work")
        .unwrap()
        .unwrap();
    assert_eq!(retained.install, "runinst-copy-noact");
    assert!(retained.required && !retained.approved);

    for f in ["copy-no-approval", "copy-no-serving"] {
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::CatalogCopy);
        assert!(prod_install_view(&c, f).is_some());
        expect_none(packages::approved(&c, f), f);
        expect_none(serving_install::current(&c, f), f);
        assert!(matches!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted { version: 1, .. }))
        ));
    }

    {
        let f = "copy-revoked-version";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_none(install::approved(&c, f), "revoked copy version admission");
        let cur = prod_current_view(&c, f).unwrap();
        assert!(cur.revoked);
        assert_eq!(run_gate(&c, f, NOW), Ok(Err(Admission::NotApproved)));
    }

    {
        let f = "copy-revoked-serving-id";
        let raw = raw_answers(&c, NOW, f, &[(1, None), (1, Some(serv_id(f)))], &[]);
        assert_scope_absent(&raw);
        assert!(install::approved(&c, f).unwrap().is_some());
        let cur = prod_current_view(&c, f).unwrap();
        assert!(cur.revoked);
        assert_eq!(cur.catalog_install.as_deref(), Some(serv_id(f).as_str()));
    }

    {
        let f = "copy-revoked-work-id";
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].install, serv_id(f));
        assert!(!all[0].required);
        assert!(
            source::for_run(&c, NOW, f, 1, "live-copy-rev-work")
                .unwrap()
                .is_none()
        );
        assert!(install::approved(&c, f).unwrap().is_some());
        assert!(!prod_current_view(&c, f).unwrap().revoked);
    }
}

#[test]
fn overlap_cases_keep_each_readers_own_answer() {
    let c = connection();
    with_fixture(&c, seed_base_cases);
    assert_readers(&c, NOW, &[], &[]);

    {
        let f = "ov-pkg-copy";
        assert_scope_sources(&c, NOW, f, &[Source::Package, Source::CatalogCopy]);
        let (pk_hash, _, _) = package_payload(&c, "p-ov-pkg-copy", 1);
        let (cat_hash, _, _) = catalog_payload(&c, "p-ov-pkg-copy", 1);
        let a = install::approved(&c, f).unwrap().unwrap();
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Package);
        assert_eq!(a.code_hash.as_slice(), pk_hash.as_slice());
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::Package);
        let cur_ref = ref_current_for(&c, f).unwrap();
        assert_eq!(cur_ref.source, Source::CatalogCopy);
        let cur = prod_current_view(&c, f).unwrap();
        assert_eq!(cur.code_hash, digest32(&cat_hash));
        assert_eq!(cur.catalog_install.as_deref(), Some(serv_id(f).as_str()));
        assert_eq!(cur.route, catalog_flow_route_key(f, 1, &serv_id(f)));
    }

    {
        let f = "ov-pkg-tmpl";
        assert_scope_sources(&c, NOW, f, &[Source::Package, Source::CatalogTemplate]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].route_key(), flow_route_key(f, 1));
        assert_eq!(all[1].route_key(), flow_route_key(f, 1));
        assert_ne!(all[0].hash, all[1].hash);
        assert_eq!(
            source::route_keys(&c, NOW, f).unwrap(),
            HashSet::from([flow_route_key(f, 1)])
        );
        let one_ref = reference::scope_one(&c, NOW, f, 1, None).unwrap().unwrap();
        assert_eq!(one_ref.source, Source::Package);
        assert_eq!(
            source::one(&c, NOW, f, 1, None).unwrap().unwrap().hash,
            one_ref.value.hash
        );
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Package);
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::Package);
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::Package);
    }

    {
        let f = "ov-pkg-tmpl-fb";
        assert_scope_sources(&c, NOW, f, &[Source::Package, Source::CatalogTemplate]);
        let all = scope_candidates_for(&c, NOW, f);
        assert_eq!(all.len(), 2);
        let pkg = all.iter().find(|c| c.version == 2).unwrap();
        assert_eq!(pkg.install, pin_id(f, 2));
        assert!(pkg.required);
        let tmpl = all.iter().find(|c| c.version == 1).unwrap();
        assert_eq!(tmpl.install, pin_id(f, 1));
        assert!(!tmpl.required);

        let (cat_hash, cat_script, cat_manifest) = catalog_payload(&c, "p-ov-pkg-tmpl-fb", 1);
        assert_eq!(
            ref_install_for(&c, f).unwrap().source,
            Source::CatalogTemplate
        );
        assert_approval_payload(
            &install::approved(&c, f).unwrap().unwrap(),
            1,
            &cat_hash,
            &cat_script,
            &cat_manifest,
        );
        assert_eq!(ref_pkg_for(&c, f).unwrap().source, Source::CatalogTemplate);
        assert_eq!(
            ref_current_for(&c, f).unwrap().source,
            Source::CatalogTemplate
        );
        let cur = prod_current_view(&c, f).unwrap();
        assert_eq!(cur.version, 1);
        assert_eq!(cur.code_hash, digest32(&cat_hash));
    }

    {
        let f = "ov-copy-on-own";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy]);
        let (cat_hash, cat_script, cat_manifest) = catalog_payload(&c, "cp-ov-copy-on-own", 1);
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::CatalogCopy);
        assert_approval_payload(
            &install::approved(&c, f).unwrap().unwrap(),
            1,
            &cat_hash,
            &cat_script,
            &cat_manifest,
        );
        expect_none(packages::approved(&c, f), "ov-copy-on-own packages");
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::CatalogCopy);
        assert_eq!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted {
                version: 1,
                code_hash: digest32(&cat_hash),
            }))
        );
    }

    for (f, run) in [
        ("ov-copy-off-own", None),
        ("ov-copy-detached-own", None),
        ("ov-copy-det-own-live", Some("runinst-ov-det-own")),
    ] {
        let raw = raw_answers(
            &c,
            NOW,
            f,
            &[(1, None), (1, Some(serv_id(f)))],
            &[(1, "live-ov-det-own".to_owned())],
        );
        if let Some(work_install) = run {
            assert_eq!(raw.all.as_ref().unwrap().len(), 1);
            assert_eq!(raw.all.as_ref().unwrap()[0].install, work_install);
        } else {
            assert_scope_absent(&raw);
        }
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::Own);
        let own = install::approved(&c, f).unwrap().unwrap();
        let (hash, script, manifest) = own_payload(&c, f, 1);
        assert_approval_payload(&own, 1, &hash, &script, &manifest);
        assert_eq!(prod_pkg_view(&c, f), None);
        expect_none(serving_install::current(&c, f), f);
        assert_eq!(
            run_gate(&c, f, NOW),
            Ok(Ok(GateOutcome::Granted {
                version: 1,
                code_hash: digest32(&hash),
            }))
        );
    }
}

type HealthyReaders = (
    Vec<CandidateView>,
    HashSet<String>,
    Option<ApprovalView>,
    Option<ApprovalView>,
    Option<ServingView>,
);

fn snapshot_healthy(
    conn: &Connection,
    now: i64,
    flows: &[String],
) -> BTreeMap<String, HealthyReaders> {
    let all: Vec<CandidateView> = source::all(conn, now)
        .unwrap()
        .iter()
        .map(CandidateView::from_source)
        .collect();
    flows
        .iter()
        .map(|flow| {
            let row = (
                all.iter()
                    .filter(|c| c.flow == *flow)
                    .cloned()
                    .collect::<Vec<_>>(),
                source::route_keys(conn, now, flow).unwrap(),
                prod_install_view(conn, flow),
                prod_pkg_view(conn, flow),
                prod_current_view(conn, flow),
            );
            (flow.clone(), row)
        })
        .collect()
}

#[test]
fn malformed_hashes_and_lower_precedence_rows_keep_reader_answers() {
    let c = connection();
    with_fixture(&c, seed_base_cases);

    let before_flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows ORDER BY flow_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let before_all_len = source::all(&c, NOW).unwrap().len();
    let before = snapshot_healthy(&c, NOW, &before_flows);

    // Add malformed rows among healthy flows after the healthy baseline is known.
    with_fixture(&c, seed_malformed_cases);

    let stats = assert_readers(&c, NOW, &[], &[]);
    assert!(stats.accepted > 0 && stats.rejected > 0 && stats.errors > 0);

    let after_flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows ORDER BY flow_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let after = snapshot_healthy(&c, NOW, &before_flows);
    assert_eq!(
        after, before,
        "every previously healthy flow keeps its exact reader answers"
    );
    assert!(after_flows.len() > before_flows.len());
    let all_after = source::all(&c, NOW).unwrap();
    assert!(all_after.len() > before_all_len);
    assert_eq!(
        all_after
            .iter()
            .filter(|c| c.hash.len() == SHORT_HASH_LEN)
            .count(),
        6,
        "scope all returns non-32-byte hashes unchecked"
    );

    {
        let f = "mal-hash-own";
        let cand = scope_candidates_for(&c, NOW, f);
        assert_eq!(cand.len(), 1);
        assert_eq!(cand[0].hash.len(), SHORT_HASH_LEN);
        assert_eq!(ref_scope_for(&c, NOW, f)[0].source, Source::Own);
        expect_corrupt(install::approved(&c, f), "own short hash admission");
        expect_none(packages::approved(&c, f), "own short hash packages");
        expect_corrupt(serving_install::current(&c, f), "own short hash current");
        assert_eq!(run_gate(&c, f, NOW), Err(ErrorKind::Corrupt));
    }

    {
        let f = "mal-hash-package";
        assert_scope_sources(&c, NOW, f, &[Source::Package]);
        assert_eq!(
            scope_candidates_for(&c, NOW, f)[0].hash.len(),
            SHORT_HASH_LEN
        );
        expect_corrupt(install::approved(&c, f), "package short hash admission");
        expect_corrupt(packages::approved(&c, f), "package short hash packages");
        expect_corrupt(
            serving_install::current(&c, f),
            "package short hash current",
        );
        assert_eq!(run_gate(&c, f, NOW), Err(ErrorKind::Corrupt));
    }

    {
        let f = "mal-hash-template";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogTemplate]);
        assert_eq!(
            scope_candidates_for(&c, NOW, f)[0].hash.len(),
            SHORT_HASH_LEN
        );
        expect_corrupt(install::approved(&c, f), "template short hash admission");
        expect_corrupt(packages::approved(&c, f), "template short hash packages");
        expect_corrupt(
            serving_install::current(&c, f),
            "template short hash current",
        );
        assert_eq!(run_gate(&c, f, NOW), Err(ErrorKind::Corrupt));
    }

    {
        let f = "mal-hash-copy";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy]);
        assert_eq!(
            scope_candidates_for(&c, NOW, f)[0].hash.len(),
            SHORT_HASH_LEN
        );
        expect_corrupt(install::approved(&c, f), "copy short hash admission");
        expect_none(packages::approved(&c, f), "copy short hash packages");
        expect_corrupt(serving_install::current(&c, f), "copy short hash current");
        assert_eq!(run_gate(&c, f, NOW), Err(ErrorKind::Corrupt));
    }

    // Valid higher-precedence row in front of malformed lower-precedence rows.
    {
        let f = "mal-hide-under-pkg";
        assert_scope_sources(&c, NOW, f, &[Source::Package, Source::CatalogCopy]);
        let (good_hash, script, manifest) = package_payload(&c, "p-mal-hide-under-pkg", 1);
        let view = prod_pkg_view(&c, f).unwrap();
        assert_view_approval_payload(&view, 1, &good_hash, &script, &manifest);
        assert_ref_install_matches_prod(&c, f, Source::Package);
        expect_corrupt(
            serving_install::current(&c, f),
            "current picks copy bad hash",
        );
    }

    {
        let f = "mal-hide-pkg-under-copy";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy, Source::Package]);
        let (cat_hash, _, _) = catalog_payload(&c, "p-mal-hide-pkg-under-copy", 1);
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert_eq!(cur.code_hash, digest32(&cat_hash));
        assert_eq!(ref_current_for(&c, f).unwrap().source, Source::CatalogCopy);
        expect_corrupt(install::approved(&c, f), "admission picks package bad hash");
        expect_corrupt(packages::approved(&c, f), "packages bad hash");
        let one = source::one(&c, NOW, f, 1, None).unwrap().unwrap();
        assert_eq!(one.hash.len(), SHORT_HASH_LEN);
    }

    {
        let f = "mal-hide-own-under-copy";
        assert_scope_sources(&c, NOW, f, &[Source::CatalogCopy]);
        let (cat_hash, script, manifest) = catalog_payload(&c, "cp-mal-hide-own-under-copy", 1);
        assert_approval_payload(
            &install::approved(&c, f).unwrap().unwrap(),
            1,
            &cat_hash,
            &script,
            &manifest,
        );
        assert_eq!(ref_install_for(&c, f).unwrap().source, Source::CatalogCopy);
    }

    {
        let f = "mal-own-under-rev-copy";
        let raw = raw_answers(&c, NOW, f, &[(1, None)], &[]);
        assert_scope_absent(&raw);
        expect_corrupt(
            install::approved(&c, f),
            "copy revoked exposes own bad hash",
        );
        let (cat_hash, _, _) = catalog_payload(&c, "cp-mal-own-under-rev-copy", 1);
        let cur = serving_install::current(&c, f).unwrap().unwrap();
        assert!(cur.revoked);
        assert_eq!(cur.code_hash, digest32(&cat_hash));
    }
}

#[test]
fn malformed_versions_keep_each_readers_error_variant() {
    for (kind, flow) in [
        ("own-big", "bv-own"),
        ("pkg-big", "bv-pkg"),
        ("tmpl-big", "bv-tmpl"),
        ("tmpl-big-null-approved", "bv-tmpl-null"),
        ("copy-big", "bv-copy"),
        ("copy-big-rev-instance", "bv-copy"),
    ] {
        let c = connection();
        with_fixture(&c, |b| {
            seed_healthy_pair(b);
            seed_bad_version(b, kind);
        });

        let stats = assert_readers(&c, NOW, &[], &[]);
        assert!(stats.accepted > 0 && stats.rejected > 0 && stats.errors > 0);

        expect_store(source::all(&c, NOW), "source::all");
        expect_store(source::route_keys(&c, NOW, flow), "route_keys");
        assert_eq!(source::one(&c, NOW, flow, 1, None).unwrap(), None);
        assert_eq!(
            source::one(&c, NOW, flow, 1, Some("any-install")).unwrap(),
            None
        );

        // Healthy flows still answer single-flow queries; only whole-store all fails.
        assert!(install::approved(&c, "ok-own").unwrap().is_some());
        assert!(install::approved(&c, "ok-pkg").unwrap().is_some());
        assert!(serving_install::current(&c, "ok-own").unwrap().is_some());
        assert!(source::one(&c, NOW, "ok-own", 1, None).unwrap().is_some());

        match kind {
            "own-big" => {
                expect_corrupt(
                    install::approved(&c, flow),
                    "own big version install::approved",
                );
                expect_none(packages::approved(&c, flow), "own big packages");
                expect_store(serving_install::current(&c, flow), "own big current");
            }
            "pkg-big" | "tmpl-big" | "copy-big" => {
                expect_store(
                    install::approved(&c, flow),
                    "big approved_version install::approved",
                );
                expect_store(packages::approved(&c, flow), "big packages::approved");
                expect_store(serving_install::current(&c, flow), "big current");
            }
            "tmpl-big-null-approved" => {
                expect_none(
                    install::approved(&c, flow),
                    "null approved install::approved",
                );
                expect_none(packages::approved(&c, flow), "null approved packages");
                expect_none(serving_install::current(&c, flow), "null approved current");
            }
            "copy-big-rev-instance" => {
                expect_none(
                    packages::approved(&c, flow),
                    "instance revoked packages skips pair",
                );
                expect_corrupt(
                    install::approved(&c, flow),
                    "copy arm u32::try_from -> Corrupt",
                );
                expect_store(
                    serving_install::current(&c, flow),
                    "copy big current u32 -> Store",
                );
            }
            _ => unreachable!(),
        }
    }
}

use super::routes::{EVERY_KIND as ROUTE_CASES_SQL, OTHER_FLOWS as ROUTE_OTHER_FLOWS_SQL};

#[test]
fn existing_route_test_cases_are_compared_against_references() {
    let c = connection();
    c.execute_batch(ROUTE_CASES_SQL).unwrap();

    let s10 = assert_readers(
        &c,
        10,
        &["off-a", "detached-b", "retired-a", "own-1"],
        &[
            (1, "live-copy-card"),
            (1, "live-copy-detached"),
            (1, "no-such-run"),
        ],
    );
    assert!(s10.accepted > 0 && s10.rejected > 0);
    assert_eq!(source::all(&c, 10).unwrap().len(), 18);
    assert_eq!(
        source::for_run(&c, 10, "copy-card", 1, "live-copy-card")
            .unwrap()
            .map(|c| c.install)
            .as_deref(),
        Some("card-a")
    );

    let s11 = assert_readers(&c, 11, &["off-a", "detached-b"], &[]);
    assert!(s11.accepted > 0 && s11.rejected > 0);
    assert_eq!(source::all(&c, 11).unwrap().len(), 14);

    c.execute_batch(ROUTE_OTHER_FLOWS_SQL).unwrap();
    let ref_all = reference::scope_all(&c, 10).unwrap();
    let ref_views: Vec<CandidateView> = ref_all.iter().map(|l| l.value.clone()).collect();
    let prod_views: Vec<CandidateView> = source::all(&c, 10)
        .unwrap()
        .iter()
        .map(CandidateView::from_source)
        .collect();
    assert_eq!(prod_views.len(), 18 + 600);
    cmp_vec(
        "source::all with OTHER_FLOWS",
        &Ok(ref_views),
        &Ok(prod_views),
        same_candidate,
    )
    .unwrap();

    let sample_flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows WHERE flow_id GLOB 'more-*' ORDER BY flow_id LIMIT 15")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sample_flows.len(), 15);
    let mut sample_stats = MatrixStats::default();
    for flow in &sample_flows {
        compare_flow_readers(
            &c,
            10,
            flow,
            &[],
            &[],
            Some(ref_all.as_slice()),
            &mut sample_stats,
        )
        .unwrap();
    }
    assert!(sample_stats.accepted > 0 && sample_stats.rejected > 0);
}

#[test]
fn fonso_states_assert_raw_answers_and_admission_gate_separately() {
    let mut total_stats = MatrixStats::default();
    for state in ["frozen", "moved", "paused", "removed", "expired", "retired"] {
        let c = connection();
        with_fixture(&c, seed_state_flows);

        let mut raw0 = BTreeMap::new();
        let mut gate0 = BTreeMap::new();
        let mut install_label0 = BTreeMap::new();
        for flow in STATE_FLOWS {
            let (probes, runs) = state_probes(flow);
            raw0.insert(flow, raw_answers(&c, NOW, flow, &probes, &runs));
            let gate = run_gate(&c, flow, NOW).unwrap();
            assert!(
                matches!(gate, Ok(GateOutcome::Granted { version: 1, .. })),
                "active baseline gate for {flow}: {gate:?}"
            );
            gate0.insert(flow, gate);

            let expected_install_label = match flow {
                "state-own" => Source::Own,
                "state-pkg" => Source::Package,
                "state-tmpl" => Source::CatalogTemplate,
                _ => Source::CatalogCopy,
            };
            assert_eq!(
                ref_install_for(&c, flow).unwrap().source,
                expected_install_label,
                "{state} baseline install label {flow}"
            );
            install_label0.insert(flow, expected_install_label);
            assert_eq!(
                ref_current_for(&c, flow).unwrap().source,
                expected_install_label
            );
            match flow {
                "state-pkg" => assert_eq!(ref_pkg_for(&c, flow).unwrap().source, Source::Package),
                "state-tmpl" => assert_eq!(
                    ref_pkg_for(&c, flow).unwrap().source,
                    Source::CatalogTemplate
                ),
                _ => assert_eq!(ref_pkg_for(&c, flow), None),
            }
        }

        with_fixture(&c, |b| {
            for flow in STATE_FLOWS {
                match state {
                    "frozen" => b.hold_agent(&flow_agent(flow), "frozen"),
                    "moved" => b.hold_agent(&flow_agent(flow), "moved"),
                    "paused" => b.set_flow_disabled(flow),
                    "removed" => b.set_removed(flow, true),
                    "expired" => b.set_flow_expiry(flow, NOW),
                    "retired" => b.retire_agent(&flow_agent(flow)),
                    _ => unreachable!(),
                }
            }
        });

        total_stats.merge(assert_readers(&c, NOW, &[], &[]));

        for flow in STATE_FLOWS {
            let (probes, runs) = state_probes(flow);
            let raw = raw_answers(&c, NOW, flow, &probes, &runs);
            let gate = run_gate(&c, flow, NOW).unwrap();
            match state {
                "frozen" | "moved" => {
                    assert_eq!(&raw, &raw0[flow], "{state} raw readers for {flow}");
                    assert_eq!(
                        run_gate(&c, flow, NOW),
                        Ok(Err(Admission::Frozen)),
                        "{state} gate {flow}"
                    );
                    assert_eq!(
                        ref_install_for(&c, flow).unwrap().source,
                        install_label0[flow]
                    );
                }
                "paused" => {
                    assert_eq!(&raw, &raw0[flow], "paused raw readers for {flow}");
                    assert_eq!(gate, Err(Admission::Disabled), "paused gate {flow}");
                }
                "removed" => {
                    assert_eq!(gate, Err(Admission::NotApproved), "removed gate {flow}");
                    match flow {
                        "state-own" => {
                            assert_scope_absent(&raw);
                            assert_eq!(raw.admission, raw0[flow].admission);
                            assert!(matches!(raw.admission, Ok(Some(_))));
                            assert_eq!(raw.packages, Ok(None));
                            assert_eq!(raw.current, Ok(None));
                        }
                        "state-copy-work" => {
                            let all = raw.all.as_ref().unwrap();
                            assert_eq!(all.len(), 1);
                            assert_eq!(all[0].install, "runinst-state-copy-work");
                            assert!(all[0].required);
                            assert!(raw.routes.as_ref().unwrap().contains(
                                &catalog_flow_route_key(flow, 1, "runinst-state-copy-work")
                            ));
                            assert_eq!(raw.admission, Ok(None));
                            assert_eq!(raw.current, Ok(None));
                        }
                        _ => {
                            assert_scope_absent(&raw);
                            assert_eq!(raw.admission, Ok(None));
                            assert_eq!(raw.packages, Ok(None));
                            assert_eq!(raw.current, Ok(None));
                        }
                    }
                }
                "expired" => {
                    // expires_at = NOW: not expired at NOW-1, expired at NOW.
                    assert!(matches!(
                        run_gate(&c, flow, NOW - 1),
                        Ok(Ok(GateOutcome::Granted { version: 1, .. }))
                    ));
                    assert_eq!(gate, Err(Admission::NotApproved), "expired gate {flow}");
                    match flow {
                        "state-own" | "state-copy" | "state-copy-work" => {
                            assert_eq!(&raw, &raw0[flow], "expired raw readers for {flow}");
                        }
                        "state-pkg" | "state-tmpl" => {
                            assert_scope_absent(&raw);
                            assert_eq!(raw.admission, raw0[flow].admission);
                            assert_eq!(raw.packages, raw0[flow].packages);
                            assert_eq!(raw.current, raw0[flow].current);
                        }
                        _ => unreachable!(),
                    }
                }
                "retired" => {
                    assert_eq!(gate, gate0[flow], "retired gate unchanged for {flow}");
                    if matches!(flow, "state-copy" | "state-copy-work") {
                        assert_scope_absent(&raw);
                        assert_eq!(ref_scope_for(&c, NOW, flow), Vec::new());
                        assert_eq!(raw.admission, raw0[flow].admission);
                        assert_eq!(raw.packages, raw0[flow].packages);
                        assert_eq!(raw.current, raw0[flow].current);
                    } else {
                        assert_eq!(&raw, &raw0[flow], "non-copy raw unchanged for {flow}");
                    }
                }
                _ => unreachable!(),
            }
        }

        if state == "retired" {
            // Reference labels confirm what disappeared from scope was CatalogCopy.
            // (Fresh check on a pre-retirement fixture.)
            let fresh = connection();
            with_fixture(&fresh, seed_state_flows);
            for flow in ["state-copy", "state-copy-work"] {
                let before: Vec<Source> = ref_scope_for(&fresh, NOW, flow)
                    .iter()
                    .map(|l| l.source)
                    .collect();
                assert!(!before.is_empty());
                assert!(before.iter().all(|s| *s == Source::CatalogCopy));
            }
        }
    }
    assert!(total_stats.accepted > 0 && total_stats.rejected > 0);
    assert_eq!(total_stats.errors, 0);
}

fn gate_version(conn: &Connection, flow: &str, now: i64) -> std::result::Result<u32, Admission> {
    run_gate(conn, flow, now).unwrap().map(|g| {
        let GateOutcome::Granted { version, .. } = g;
        version
    })
}

#[test]
fn revoked_own_install_id_keeps_payload_and_later_refusals_unchanged() {
    let c = connection();
    with_fixture(&c, |b| {
        for flow in ["own-rev-id-t", "own-rev-id-twin"] {
            b.flow(flow, &flow_agent(flow), None, Some(1), false);
            b.own_row(flow, 1, OwnOpts::APPROVED);
        }
    });

    let flow = "own-rev-id-t";
    let twin = "own-rev-id-twin";
    let (hash, script, manifest) = own_payload(&c, flow, 1);
    let (probes, runs) = state_probes(flow);
    let r0 = raw_answers(&c, NOW, flow, &probes, &runs);
    let g0 = run_gate(&c, flow, NOW).unwrap();
    assert_eq!(
        g0,
        Ok(GateOutcome::Granted {
            version: 1,
            code_hash: digest32(&hash),
        })
    );
    assert_eq!(crate::install::revocation(&c, flow, 1).unwrap(), None);

    with_fixture(&c, |b| b.revoke_id(&own_id(flow, 1)));

    let stats = assert_readers(&c, NOW, &[], &[]);
    assert!(stats.accepted > 0 && stats.rejected > 0);

    let raw = raw_answers(&c, NOW, flow, &probes, &runs);
    // Scope source has no route for an id on revoked_install_ids.
    assert_scope_absent(&raw);

    // Admission still returns the payload, and packages::approved still says None.
    assert_eq!(raw.admission, r0.admission);
    let view = raw.admission.as_ref().unwrap().as_ref().unwrap();
    assert_view_approval_payload(view, 1, &hash, &script, &manifest);
    assert_eq!(raw.packages, Ok(None));

    // current reports the install revoked.
    let cur0 = r0.current.as_ref().unwrap().as_ref().unwrap();
    assert!(!cur0.revoked);
    let cur = raw.current.as_ref().unwrap().as_ref().unwrap();
    assert!(cur.revoked && !cur.held);
    assert_eq!(cur.version, 1);
    assert_eq!(cur.code_hash, digest32(&hash));
    assert_eq!(cur.catalog_install, None);
    assert_eq!(cur.route, flow_route_key(flow, 1));

    // Later refusal and gate outcome are unchanged from before the id was added,
    // and identical to the twin flow whose id is not on revoked_install_ids.
    assert_eq!(run_gate(&c, flow, NOW).unwrap(), g0);
    assert_eq!(gate_version(&c, flow, NOW), gate_version(&c, twin, NOW));
    assert_eq!(gate_version(&c, flow, NOW), Ok(1));
    assert_eq!(
        crate::install::revocation(&c, flow, 1).unwrap(),
        crate::install::revocation(&c, twin, 1).unwrap()
    );
    assert!(!source::route_keys(&c, NOW, twin).unwrap().is_empty());
    assert!(!serving_install::current(&c, twin).unwrap().unwrap().revoked);

    // Adding a real later revocation cause produces the same later refusal on both.
    with_fixture(&c, |b| {
        b.revoke_instance(flow, 1, "later refusal");
        b.revoke_instance(twin, 1, "later refusal");
    });
    assert_eq!(
        crate::install::revocation(&c, flow, 1).unwrap().as_deref(),
        Some("later refusal")
    );
    assert_eq!(
        crate::install::revocation(&c, flow, 1).unwrap(),
        crate::install::revocation(&c, twin, 1).unwrap()
    );
    assert_eq!(gate_version(&c, flow, NOW), gate_version(&c, twin, NOW));
    assert_eq!(
        install::approved(&c, flow)
            .unwrap()
            .unwrap()
            .code_hash
            .as_slice(),
        hash.as_slice()
    );
}

#[test]
fn matrix_controls_accept_and_reject_source_and_id_changes() {
    let c = connection();
    with_fixture(&c, seed_base_cases);
    let stats = assert_readers(&c, NOW, &[], &[]);
    assert!(stats.accepted > 0 && stats.rejected > 0);

    // Reference branch labels cover the expected source sets for each reader.
    let all_sources: BTreeSet<Source> = reference::scope_all(&c, NOW)
        .unwrap()
        .iter()
        .map(|l| l.source)
        .collect();
    assert_eq!(
        all_sources,
        BTreeSet::from([
            Source::Own,
            Source::Package,
            Source::CatalogCopy,
            Source::CatalogTemplate,
        ])
    );
    let flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let install_labels: BTreeSet<Source> = flows
        .iter()
        .filter_map(|f| ref_install_for(&c, f))
        .map(|l| l.source)
        .collect();
    assert_eq!(install_labels, all_sources);
    let current_labels: BTreeSet<Source> = flows
        .iter()
        .filter_map(|f| ref_current_for(&c, f))
        .map(|l| l.source)
        .collect();
    assert_eq!(current_labels, all_sources);
    let pkg_labels: BTreeSet<Source> = flows
        .iter()
        .filter_map(|f| ref_pkg_for(&c, f))
        .map(|l| l.source)
        .collect();
    assert_eq!(
        pkg_labels,
        BTreeSet::from([Source::Package, Source::CatalogTemplate]),
        "packages::approved reference only labels Package or CatalogTemplate"
    );

    // Comparator accepts identical values and rejects value, presence, or variant changes.
    let approval = prod_install_view(&c, "own-current").unwrap();
    cmp_opt(
        "equal approvals",
        &Ok(Some(approval.clone())),
        &Ok(Some(approval.clone())),
        same_approval,
    )
    .unwrap();
    let mut changed_script = approval.clone();
    changed_script.script.push(' ');
    assert!(
        cmp_opt(
            "script change",
            &Ok(Some(approval.clone())),
            &Ok(Some(changed_script)),
            same_approval
        )
        .is_err()
    );
    let mut changed_version = approval.clone();
    changed_version.version += 1;
    assert!(
        cmp_opt(
            "version change",
            &Ok(Some(approval.clone())),
            &Ok(Some(changed_version)),
            same_approval
        )
        .is_err()
    );
    cmp_opt::<ApprovalView>(
        "same error variant",
        &Err(ErrorKind::Corrupt),
        &Err(ErrorKind::Corrupt),
        same_approval,
    )
    .unwrap();
    assert!(
        cmp_opt::<ApprovalView>(
            "different error variant",
            &Err(ErrorKind::Corrupt),
            &Err(ErrorKind::Store),
            same_approval,
        )
        .is_err()
    );
    assert!(
        cmp_opt::<ApprovalView>(
            "absence vs error",
            &Ok(None),
            &Err(ErrorKind::Corrupt),
            same_approval,
        )
        .is_err()
    );
    assert!(
        cmp_opt(
            "absence vs present",
            &Ok(None),
            &Ok(Some(approval.clone())),
            same_approval
        )
        .is_err()
    );
    cmp_opt::<ApprovalView>("both absent", &Ok(None), &Ok(None), same_approval).unwrap();

    // Swapping Package and CatalogTemplate with every other compared field equal fails.
    let lp = Labelled {
        source: Source::Package,
        value: approval.clone(),
    };
    let lt = Labelled {
        source: Source::CatalogTemplate,
        value: approval.clone(),
    };
    cmp_labelled("same label P", &lp, &lp.clone(), same_approval).unwrap();
    cmp_labelled("same label T", &lt, &lt.clone(), same_approval).unwrap();
    assert!(cmp_labelled("P to T swap", &lp, &lt, same_approval).is_err());
    assert!(cmp_labelled("T to P swap", &lt, &lp, same_approval).is_err());

    // Same swap on a real reference approval (every value field identical).
    let real_adm = ref_install_for(&c, "ov-pkg-tmpl").unwrap();
    assert_eq!(real_adm.source, Source::Package);
    let swapped_adm = Labelled {
        source: Source::CatalogTemplate,
        value: real_adm.value.clone(),
    };
    cmp_labelled(
        "real approval unchanged",
        &real_adm,
        &real_adm,
        same_approval,
    )
    .unwrap();
    assert!(
        cmp_labelled(
            "real approval P/T swap",
            &real_adm,
            &swapped_adm,
            same_approval
        )
        .is_err()
    );
    let selected = || standing::serving_approval(&c, "ov-pkg-tmpl").map(|o| o.map(|(s, _)| s));
    cmp_selected_source("actual approval source", &Ok(Some(real_adm)), selected()).unwrap();
    assert!(
        cmp_selected_source("wrong expected source", &Ok(Some(swapped_adm)), selected()).is_err()
    );

    // Source-only swaps on candidate and serving values, with every field equal.
    let cand = scope_candidates_for(&c, NOW, "ov-pkg-tmpl")
        .into_iter()
        .next()
        .unwrap();
    let cp = Labelled {
        source: Source::Package,
        value: cand.clone(),
    };
    let ct = Labelled {
        source: Source::CatalogTemplate,
        value: cand,
    };
    assert!(cmp_labelled("candidate P/T swap", &cp, &ct, same_candidate).is_err());
    cmp_labelled("candidate same label", &cp, &cp.clone(), same_candidate).unwrap();

    let serv = prod_current_view(&c, "copy-basic").unwrap();
    let sc = Labelled {
        source: Source::CatalogCopy,
        value: serv.clone(),
    };
    let so = Labelled {
        source: Source::Own,
        value: serv,
    };
    assert!(cmp_labelled("serving source swap", &sc, &so, same_serving).is_err());
    cmp_labelled("serving same source", &sc, &sc.clone(), same_serving).unwrap();

    // Real reference `one` source label change is caught even with equal value.
    let real_one = reference::scope_one(&c, NOW, "ov-pkg-tmpl", 1, None)
        .unwrap()
        .unwrap();
    let other_label = if real_one.source == Source::Package {
        Source::CatalogTemplate
    } else {
        Source::Package
    };
    let mut swapped_one = real_one.clone();
    swapped_one.source = other_label;
    assert!(cmp_labelled("one source swap", &real_one, &swapped_one, same_candidate).is_err());

    // Changing an expected install id fails against real production output.
    let prod_one = source::one(&c, NOW, "copy-basic", 1, Some(&serv_id("copy-basic")))
        .unwrap()
        .map(|c| CandidateView::from_source(&c));
    let ref_one_view = reference::scope_one(&c, NOW, "copy-basic", 1, Some(&serv_id("copy-basic")))
        .unwrap()
        .map(|l| l.value);
    cmp_opt(
        "copy one equal",
        &Ok(ref_one_view.clone()),
        &Ok(prod_one.clone()),
        same_candidate,
    )
    .unwrap();
    let mut tampered_one = ref_one_view.clone().unwrap();
    tampered_one.install = "tampered-install-id".to_owned();
    assert!(
        cmp_opt(
            "copy one install id changed",
            &Ok(Some(tampered_one)),
            &Ok(prod_one),
            same_candidate,
        )
        .is_err()
    );
    let mut tampered_label = ref_one_view.unwrap();
    tampered_label.install = "tampered-install-2".to_owned();
    let orig_ref_one = reference::scope_one(&c, NOW, "copy-basic", 1, Some(&serv_id("copy-basic")))
        .unwrap()
        .unwrap();
    assert!(
        cmp_labelled(
            "labelled id change",
            &orig_ref_one,
            &Labelled {
                source: orig_ref_one.source,
                value: tampered_label,
            },
            same_candidate,
        )
        .is_err()
    );

    // Route set comparisons accept equal sets and reject missing or extra routes.
    let ref_routes = reference::scope_route_keys(&c, NOW, "copy-two-inst").unwrap();
    let prod_routes = source::route_keys(&c, NOW, "copy-two-inst").unwrap();
    cmp_routes(
        "equal route sets",
        &Ok(ref_routes.clone()),
        &Ok(prod_routes),
    )
    .unwrap();
    let mut changed_routes = ref_routes.clone();
    changed_routes.insert("bogus-route".to_owned());
    assert!(cmp_routes("extra route", &Ok(changed_routes), &Ok(ref_routes.clone())).is_err());
    let mut missing_route = ref_routes.clone();
    let first_route = missing_route.iter().next().unwrap().clone();
    missing_route.remove(&first_route);
    assert!(cmp_routes("missing route", &Ok(missing_route), &Ok(ref_routes)).is_err());

    // `all` compares ordered sequences with duplicates; route keys compare sets.
    let pair = scope_candidates_for(&c, NOW, "ov-pkg-tmpl");
    assert_eq!(pair.len(), 2);
    cmp_vec(
        "identical pair",
        &Ok(pair.clone()),
        &Ok(pair.clone()),
        same_candidate,
    )
    .unwrap();
    let one_only = vec![pair[0].clone()];
    assert!(
        cmp_vec(
            "dropped duplicate",
            &Ok(one_only.clone()),
            &Ok(pair.clone()),
            same_candidate
        )
        .is_err()
    );
    let keys_one: HashSet<String> = one_only.iter().map(CandidateView::route_key).collect();
    let keys_pair: HashSet<String> = pair.iter().map(CandidateView::route_key).collect();
    cmp_routes("same route set", &Ok(keys_one), &Ok(keys_pair)).unwrap();
    let mut reversed = pair.clone();
    reversed.reverse();
    assert!(cmp_vec("reordered pair", &Ok(reversed), &Ok(pair), same_candidate).is_err());
}

const SERVING_FLOWS: [(&str, bool); 4] = [
    ("own", false),
    ("package", true),
    ("template", true),
    ("copy", false),
];

fn seed_serving_flows(b: &mut FixtureBuilder<'_>) {
    seed_simple_own(b, "own");
    seed_simple_pkg(b, "package");
    seed_simple_template(b, "template");
    seed_simple_copy(b, "copy");
}

type ServingReader = fn(&Connection, &str) -> bool;
const SERVING_READERS: [ServingReader; 3] = [
    |conn, flow| install::approved(conn, flow).unwrap().is_some(),
    |conn, flow| packages::approved(conn, flow).unwrap().is_some(),
    |conn, flow| serving_install::current(conn, flow).unwrap().is_some(),
];

#[test]
fn serving_plans_do_not_read_work_tables() {
    const WORK_TABLES: [&str; 4] = [
        "live_runs",
        "run_history",
        "obligations",
        "catalog_run_installs",
    ];

    let mut c = connection();
    with_fixture(&c, seed_serving_flows);
    // The authorizer sees the base table even when the plan displays an alias.
    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read { table_name, .. } if WORK_TABLES.contains(&table_name) => {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }))
    .unwrap();
    for (sql, args) in [
        (standing::PACKAGED_KEY, params!["package"]),
        (
            standing::TEMPLATE_APPROVAL,
            params!["ct-template", 1, "template"],
        ),
        (standing::LOCAL_APPROVAL, params!["copy"]),
        (standing::CURRENT, params!["copy", false]),
    ] {
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(args, |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(!plan.is_empty());
        assert!(
            plan.iter()
                .all(|step| !WORK_TABLES.iter().any(|table| step.contains(*table))),
            "{plan:?}"
        );
    }
    // Exercise the entry points as well, including the package/version payload lookups.
    for (flow, packaged) in SERVING_FLOWS {
        assert_eq!(
            SERVING_READERS.map(|read| read(&c, flow)),
            [true, packaged, true],
            "{flow}"
        );
    }
}

#[test]
fn unrelated_work_adds_no_sqlite_steps_to_warmed_serving_reads() {
    let mut c = connection();
    with_fixture(&c, |b| {
        seed_serving_flows(b);
        // Start with nonempty revocation indexes: an empty tree can skip a
        // comparison even when both plans use the same point lookup.
        seed_simple_template(b, "revoked");
        b.revoke_instance("revoked", 1, "test");
        b.revoke_id(&pin_id("revoked", 1));
    });
    let steps = Arc::new(AtomicU64::new(0));
    let counted = steps.clone();
    c.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let measure = || {
        ["own", "package", "template", "copy", "revoked", "missing"].map(|flow| {
            [false, true].map(|_| {
                SERVING_READERS.map(|read| {
                    steps.store(0, Ordering::Relaxed);
                    let _ = read(&c, flow);
                    steps.load(Ordering::Relaxed)
                })
            })[1]
        })
    };
    let before = measure();
    assert!(
        before.iter().flatten().all(|count| *count > 0),
        "{before:?}"
    );

    with_fixture(&c, |b| {
        seed_simple_copy(b, "unrelated-copy");
        let pin = serv_id("unrelated-copy");
        for n in 0..200 {
            b.history_run(&format!("settled-{n}"), "unrelated-copy", 1, true);
            b.history_run(&format!("open-{n}"), "unrelated-copy", 1, false);
            b.live_run(&format!("live-{n}"), "unrelated-copy", 1, Some(&pin));
        }
    });
    assert_eq!(measure(), before);

    // A scan of approvals or of the template and its pins costs nothing
    // extra in the work-only case above. Grow those tables independently.
    with_fixture(&c, |b| {
        for n in 0..200 {
            seed_simple_own(b, &format!("other-own-{n}"));
            seed_simple_pkg(b, &format!("other-package-{n}"));
            seed_simple_copy(b, &format!("other-copy-{n}"));
            let id = format!("other-template-{n}");
            seed_simple_template(b, &id);
            b.revoke_id(&pin_id(&id, 1));
            b.revoke_instance(&id, 1, "test");
        }
    });
    assert_eq!(measure(), before);
}

#[derive(Default)]
struct RetentionTransport {
    routes: Mutex<ScopedRoutes<u64>>,
    live_sets: Mutex<BTreeMap<String, BTreeSet<String>>>,
}

impl Transport for RetentionTransport {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"generation": 1, "modules": []}))
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        Err(WireError::NeverSent("unused".into()))
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        Err(WireError::NeverSent("unused".into()))
    }

    fn configure_flow(&self, key: &str, scope: Option<RegisteredScope>) {
        self.routes.lock().unwrap().configure(key, scope);
    }

    fn retain_flow_routes(&self, flow_id: &str, live: &HashSet<String>) {
        self.live_sets
            .lock()
            .unwrap()
            .insert(flow_id.to_owned(), live.iter().cloned().collect());
        self.routes
            .lock()
            .unwrap()
            .retain_flow_routes_for(flow_id, live);
    }

    fn flow_head_configured(&self, key: &str) -> bool {
        self.routes.lock().unwrap().targets(key).is_some()
    }
}

#[test]
fn unmanaged_route_retention_pins_todays_routes() {
    let mut wire_slot = None;
    let fixture = TestRuntime::with_host_factory(|_store| {
        let wire = Arc::new(RetentionTransport::default());
        wire_slot = Some(wire.clone());
        let dyn_wire: Arc<dyn Transport> = wire;
        let catalog = Arc::new(basal_host::subc_catalog::SubcCatalog::new(dyn_wire.clone()));
        Arc::new(basal_host::routing::ModuleOpsHost::new(dyn_wire, catalog))
    });
    let wire = wire_slot.unwrap();
    let rt: &Runtime = &fixture.rt;
    assert!(!rt.manages_flow_scopes(), "managed scopes must be off");

    rt.store()
        .write(|tx| {
            let mut b = FixtureBuilder::new(tx);
            let f = "ret-main";
            b.flow(f, &flow_agent(f), None, Some(1), false);
            b.own_row(f, 1, OwnOpts::APPROVED);
            // Version 2 is held by a live run but its install row is revoked.
            b.own_row(f, 2, OwnOpts::superseded(Some(5)).revoked());
            b.live_run("run-ret-live2", f, 2, None);
            // Version 3 is held by a live run and not revoked (no installs row needed).
            b.live_run("run-ret-live3", f, 3, None);
            // Version 4 has a live run and an instance revocation.
            b.live_run("run-ret-live4", f, 4, None);
            b.revoke_instance(f, 4, "live version revoked");
            // Version 5 has an open obligation; 6 only a settled obligation;
            // 7 an open obligation on a revoked version.
            b.history_run("hist-ret-open5", f, 5, false);
            b.history_run("hist-ret-settled6", f, 6, true);
            b.history_run("hist-ret-open7", f, 7, false);
            b.revoke_instance(f, 7, "owed version revoked");

            // Current version's own install is revoked -> install::approved still
            // returns it, but retention's revocation check drops it.
            let rc = "ret-rev-cur";
            b.flow(rc, &flow_agent(rc), None, Some(1), false);
            b.own_row(rc, 1, OwnOpts::APPROVED.revoked());

            // Catalog copy current version: unmanaged retention uses plain flow_route_key.
            let cp = "cp-ret-copy";
            b.copy_flow("ret-copy", CopySpec::on(cp, &flow_agent("ret-copy"), 1));
            b.catalog_row(cp, 1, CatOpts::ACTIVE);

            seed_simple_own(&mut b, "ret-other");
            Ok(())
        })
        .unwrap();

    let live_main = BTreeSet::from([
        flow_route_key("ret-main", 1),
        flow_route_key("ret-main", 3),
        flow_route_key("ret-main", 5),
    ]);
    let dropped_main = BTreeSet::from([
        flow_route_key("ret-main", 2),
        flow_route_key("ret-main", 4),
        flow_route_key("ret-main", 6),
        flow_route_key("ret-main", 7),
        catalog_flow_route_key("ret-main", 3, "runinst-ret-old"),
    ]);

    let plain_copy = flow_route_key("ret-copy", 1);
    let catalog_copy = catalog_flow_route_key("ret-copy", 1, &serv_id("ret-copy"));
    let other_current = flow_route_key("ret-other", 1);
    let other_stale = flow_route_key("ret-other", 9);

    let configure_keys = |keys: &BTreeSet<String>| {
        for key in keys {
            let scope = RegisteredScope {
                selector: FlowScope {
                    owner: basal_principal(),
                    scope_ref: key.clone(),
                    epoch: 1,
                },
                targets: BTreeSet::from(["plexus".to_owned()]),
            };
            rt.shared.host.configure_flow(key, Some(scope));
            rt.shared
                .flow_head_slots
                .lock()
                .unwrap()
                .insert(key.clone());
        }
    };

    let all_main: BTreeSet<String> = live_main.union(&dropped_main).cloned().collect();
    configure_keys(&all_main);
    let dropped_cur = BTreeSet::from([flow_route_key("ret-rev-cur", 1)]);
    configure_keys(&dropped_cur);
    let copy_candidates = BTreeSet::from([plain_copy.clone(), catalog_copy.clone()]);
    configure_keys(&copy_candidates);
    let other_candidates = BTreeSet::from([other_current.clone(), other_stale.clone()]);
    configure_keys(&other_candidates);

    let assert_routes = |flow: &str, live: &BTreeSet<String>, dropped: &BTreeSet<String>| {
        assert_eq!(
            wire.live_sets.lock().unwrap().get(flow),
            Some(live),
            "live set passed to retain_flow_routes for {flow}"
        );
        for key in live {
            assert!(
                wire.routes.lock().unwrap().targets(key).is_some(),
                "{flow} host kept {key}"
            );
            assert!(
                rt.shared.flow_head_slots.lock().unwrap().contains(key),
                "{flow} head slots kept {key}"
            );
        }
        for key in dropped {
            assert!(
                wire.routes.lock().unwrap().targets(key).is_none(),
                "{flow} host dropped {key}"
            );
            assert!(
                !rt.shared.flow_head_slots.lock().unwrap().contains(key),
                "{flow} head slots dropped {key}"
            );
        }
        let prefix = format!("flow:{}:{flow}:", flow.len());
        let slots_for_flow: BTreeSet<String> = rt
            .shared
            .flow_head_slots
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        assert_eq!(&slots_for_flow, live, "exact head slots for {flow}");
    };

    rt.release_unused_flow_routes_for("ret-main").unwrap();
    assert_routes("ret-main", &live_main, &dropped_main);

    // Releasing other flows did not touch ret-other's configured routes at all.
    assert!(wire.live_sets.lock().unwrap().get("ret-other").is_none());
    assert!(
        wire.routes
            .lock()
            .unwrap()
            .targets(&other_current)
            .is_some()
    );
    assert!(wire.routes.lock().unwrap().targets(&other_stale).is_some());

    rt.release_unused_flow_routes_for("ret-rev-cur").unwrap();
    assert_routes("ret-rev-cur", &BTreeSet::new(), &dropped_cur);

    rt.release_unused_flow_routes_for("ret-copy").unwrap();
    assert_routes(
        "ret-copy",
        &BTreeSet::from([plain_copy]),
        &BTreeSet::from([catalog_copy]),
    );

    rt.release_unused_flow_routes_for("ret-other").unwrap();
    assert_routes(
        "ret-other",
        &BTreeSet::from([other_current]),
        &BTreeSet::from([other_stale]),
    );

    // The matrix also passes on this store-backed connection.
    let stats = rt
        .store()
        .read(|c| Ok(assert_readers(c, 10, &[], &[])))
        .unwrap();
    assert!(stats.accepted > 0 && stats.rejected > 0);
}

#[test]
fn undo_denial_drops_routes_retained_by_live_or_unsettled_work() {
    use crate::restore_at_rest::undo::denial::fixture_denial;

    for managed in [false, true] {
        for (old_version, selector, all_versions) in [
            (1, 1, false),
            (1, 1, true),
            (2, 2, false),
            (2, 1, false),
            (2, 1, true),
        ] {
            let mut wire_slot = None;
            let fixture = TestRuntime::with_host_factory(|_store| {
                let wire = Arc::new(RetentionTransport::default());
                wire_slot = Some(wire.clone());
                let dyn_wire: Arc<dyn Transport> = wire;
                let catalog =
                    Arc::new(basal_host::subc_catalog::SubcCatalog::new(dyn_wire.clone()));
                Arc::new(basal_host::routing::ModuleOpsHost::new(dyn_wire, catalog))
            });
            let wire = wire_slot.unwrap();
            let rt = &fixture.rt;
            if managed {
                let transport: Arc<dyn Transport> = wire.clone();
                rt.start_flow_scope_authority(&transport);
            }
            let flow = "undo-route";
            rt.store()
                .write(|tx| {
                    let mut b = FixtureBuilder::new(tx);
                    b.flow(flow, &flow_agent(flow), None, Some(3), false);
                    b.own_row(flow, 1, OwnOpts::superseded(Some(5)));
                    b.own_row(flow, 2, OwnOpts::superseded(Some(5)));
                    b.own_row(flow, 3, OwnOpts::APPROVED);
                    b.live_run("denied-live", flow, 1, None);
                    b.history_run("denied-history", flow, 2, false);
                    tx.execute(
                        "UPDATE installs SET install_id='old-id' WHERE flow_id=?1 AND version=?2",
                        params![flow, old_version],
                    )?;
                    Ok(())
                })
                .unwrap();
            let key = |version| flow_route_key(flow, version);
            let retained = || {
                rt.release_unused_flow_routes_for(flow).unwrap();
                wire.live_sets.lock().unwrap()[flow].clone()
            };
            assert_eq!(retained(), BTreeSet::from([key(1), key(2), key(3)]));
            rt.store()
                .write(|tx| fixture_denial(tx, flow, "old-id", selector, all_versions))
                .unwrap();
            let mut expected = BTreeSet::from([key(1), key(2), key(3)]);
            if all_versions || old_version == selector {
                expected.remove(&key(old_version));
            }
            assert_eq!(retained(), expected);
        }
    }
}

#[test]
fn undo_denial_retains_only_successor_routes_after_same_version_id_rotation() {
    use crate::restore_at_rest::undo::denial::fixture_denial;

    for managed in [false, true] {
        let mut wire_slot = None;
        let fixture = TestRuntime::with_host_factory(|_store| {
            let wire = Arc::new(RetentionTransport::default());
            wire_slot = Some(wire.clone());
            let dyn_wire: Arc<dyn Transport> = wire;
            let catalog = Arc::new(basal_host::subc_catalog::SubcCatalog::new(dyn_wire.clone()));
            Arc::new(basal_host::routing::ModuleOpsHost::new(dyn_wire, catalog))
        });
        let wire = wire_slot.unwrap();
        let rt = &fixture.rt;
        if managed {
            let transport: Arc<dyn Transport> = wire.clone();
            rt.start_flow_scope_authority(&transport);
        }
        let flow = "undo-rotate";
        rt.store()
            .write(|tx| {
                let mut b = FixtureBuilder::new(tx);
                b.flow(flow, &flow_agent(flow), None, Some(2), false);
                b.own_row(flow, 1, OwnOpts::superseded(Some(5)));
                b.own_row(flow, 2, OwnOpts::APPROVED);
                b.live_run("old-live", flow, 1, None);
                b.history_run("old-unsettled", flow, 1, false);
                tx.execute(
                    "UPDATE installs SET install_id='old-id' WHERE flow_id=?1 AND version=1",
                    [flow],
                )?;
                Ok(())
            })
            .unwrap();
        let retained = || {
            rt.release_unused_flow_routes_for(flow).unwrap();
            wire.live_sets.lock().unwrap()[flow].clone()
        };
        let key = |version| flow_route_key(flow, version);
        assert_eq!(retained(), BTreeSet::from([key(1), key(2)]));
        rt.store()
            .write(|tx| {
                fixture_denial(tx, flow, "old-id", 1, false)?;
                tx.execute(
                    "UPDATE installs SET install_id='new-id' WHERE flow_id=?1 AND version=1",
                    [flow],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(retained(), BTreeSet::from([key(2)]), "managed={managed}");
        rt.store()
            .write(|tx| {
                let mut b = FixtureBuilder::new(tx);
                b.seq = 100;
                b.live_run("new-live", flow, 1, None);
                Ok(())
            })
            .unwrap();
        assert_eq!(retained(), BTreeSet::from([key(1), key(2)]));
        rt.store()
            .read(|c| {
                assert!(source::for_run(c, NOW, flow, 1, "old-live")?.is_none());
                assert!(source::for_run(c, NOW, flow, 1, "old-unsettled")?.is_none());
                assert!(source::for_run(c, NOW, flow, 1, "new-live")?.is_some());
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn undo_denial_membership_matches_exact_pins_scope_and_unsettled_deliveries() {
    use crate::restore_at_rest::undo::denial::{fixture_denial, is_run_denied};

    let mut conn = crate::runtime_authorization_regressions::connection();
    let tx = conn.transaction().unwrap();
    let mut b = FixtureBuilder::new(&tx);
    let flow = "undo-pin";
    b.flow(flow, &flow_agent(flow), None, Some(2), false);
    b.own_row(flow, 1, OwnOpts::superseded(Some(5)));
    b.own_row(flow, 2, OwnOpts::APPROVED);
    let pin = b.pin(flow, 1);
    b.live_run("instance-run", flow, 1, None);
    b.live_run("catalog-matching", flow, 1, Some(&pin));
    b.live_run("catalog-nonmatching", flow, 1, Some("another-pin"));
    b.live_run("catalog-other-version", flow, 2, Some(&pin));
    b.history_run("closed-with-open-delivery", flow, 1, false);
    b.history_run("closed-without-open-delivery", flow, 1, true);
    b.history_run("catalog-closed-with-open-delivery", flow, 1, false);
    tx.execute(
        "INSERT INTO catalog_run_installs VALUES ('catalog-closed-with-open-delivery',?1,?2)",
        params![flow, pin],
    )
    .unwrap();
    fixture_denial(&tx, flow, &pin, 1, false).unwrap();
    tx.commit().unwrap();
    for (run, expected) in [
        ("instance-run", true),
        ("catalog-matching", true),
        ("catalog-nonmatching", false),
        ("catalog-other-version", false),
        ("closed-with-open-delivery", true),
        ("closed-without-open-delivery", false),
        ("catalog-closed-with-open-delivery", true),
    ] {
        assert_eq!(is_run_denied(&conn, run).unwrap(), expected, "{run}");
    }
}
