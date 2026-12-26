//! Which install of a flow serves now, whichever way it was approved.
//!
//! The public answer of `flow.install_status` can't stand in for this: it
//! doesn't know a per-agent copy from the Catalog, and it can't name the route
//! that the flow's calls go out on.

use rusqlite::Connection;

use crate::{Result, standing};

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
    Ok(standing::serving_current(conn, flow)?.map(|row| {
        let catalog_install = row
            .install
            .filter(|_| row.source == standing::Source::CatalogCopy);
        ServingInstall {
            version: row.version,
            code_hash: row.hash,
            held: row.held,
            revoked: row.revoked,
            route: standing::route_key(flow, row.version, catalog_install.as_deref()),
            catalog_install,
        }
    }))
}
