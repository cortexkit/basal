//! Which install of a flow serves now, whichever way it was approved.
//!
//! The public answer of `flow.install_status` can't stand in for this: it
//! doesn't know a per-agent copy from the Catalog, and it can't name the route
//! that the flow's calls go out on.

use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key};
use rusqlite::{Connection, OptionalExtension};

use crate::Result;

// The sources are the ones admission reads (`install::approved`), under the
// conditions the access publisher sets for their records
// (`flow_scope_source.rs`). A copy from the Catalog comes first, because a run
// admitted while it is on is pinned to its install.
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
) SELECT s.source=0,s.version,s.code_hash,s.held,
    s.revoked OR EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=s.install_id),
    s.install_id
  FROM sources s ORDER BY s.source LIMIT 1";

/// Two equal values are the same install under the same approval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServingInstall {
    pub version: u32,
    pub code_hash: [u8; 32],
    /// The Catalog's confirmation of the version is stale, so its runs wait.
    pub held: bool,
    pub revoked: bool,
    /// Set for a per-agent copy from the Catalog. A new approval of the same
    /// version changes it.
    pub catalog_install: Option<String>,
    /// The key the access publisher registers this install's scope under.
    pub route: String,
}

/// The install of `flow` that serves now. `None` means that nothing stored
/// shows one, not that the flow lost its approval.
pub(crate) fn current(conn: &Connection, flow: &str) -> Result<Option<ServingInstall>> {
    let row = conn
        .prepare_cached(CURRENT)?
        .query_row([flow], |r| {
            Ok((
                r.get::<_, bool>(0)?,
                r.get::<_, u32>(1)?,
                r.get::<_, Vec<u8>>(2)?,
                r.get::<_, bool>(3)?,
                r.get::<_, bool>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        })
        .optional()?;
    row.map(|(copy, version, hash, held, revoked, install)| {
        let catalog_install = install.filter(|_| copy);
        Ok(ServingInstall {
            version,
            code_hash: crate::model::digest(hash)?,
            held,
            revoked,
            route: match &catalog_install {
                Some(install) => catalog_flow_route_key(flow, version, install),
                None => flow_route_key(flow, version),
            },
            catalog_install,
        })
    })
    .transpose()
}
