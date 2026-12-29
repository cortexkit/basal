use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Transaction, params};

use super::refuse_selected;
use crate::Result;
use crate::catalog_consumer::held::release::is_withdrawn;
use crate::restore_at_rest::{
    catalog::{Marker, PackageIdentity},
    review::Kind,
};

pub(super) fn assign(
    tx: &Transaction<'_>,
    marker: &Marker,
    confirmed: &[(&PackageIdentity, i64)],
) -> Result<()> {
    // Every Catalog row needs a fresh check for this restore.
    tx.execute("UPDATE catalog_installs SET awaiting_local_check=1", [])?;
    let mut check = tx.prepare(
        "UPDATE catalog_installs SET awaiting_local_check=0
         WHERE package=?1 AND version=?2 AND installed=1 AND generation=?3
           AND item_id=?4 AND catalog_semver=?5 AND archive_sha256=?6
           AND incarnation=?7 AND code_hash=?8 AND revoked_at IS NULL",
    )?;
    for (identity, sequence) in confirmed {
        // A revocation or withdrawal may have changed a row that matched the selection.
        if marker.pin_denied(identity) || is_withdrawn(marker, &identity.package) {
            continue;
        }
        check.execute(params![
            identity.package,
            identity.version,
            sequence,
            identity.item_id,
            identity.catalog_semver,
            identity.archive_sha256,
            identity.incarnation,
            identity.code_hash,
        ])?;
    }
    Ok(())
}

pub(super) fn check_selected(
    tx: &Transaction<'_>,
    selected: &BTreeSet<String>,
    pins: &BTreeMap<String, (Kind, PackageIdentity)>,
) -> Result<()> {
    // The pinned row qualified only as the installed version. Check that the
    // flow still uses that exact checked install before changing its pause.
    let mut checked = tx.prepare(
        "SELECT EXISTS (SELECT 1 FROM flows f
         JOIN checked_catalog_installs i ON i.package=f.package AND i.version=f.approved_version
         WHERE f.flow_id=?1 AND f.package=?2 AND f.approved_version=?3
           AND i.installed=1 AND i.revoked_at IS NULL
           AND i.item_id=?4 AND i.catalog_semver=?5 AND i.archive_sha256=?6
           AND i.incarnation=?7 AND i.code_hash=?8
           AND CASE WHEN ?9 THEN EXISTS (SELECT 1 FROM catalog_copies c
               WHERE c.flow_id=f.flow_id AND c.package=i.package AND c.version=i.version)
             ELSE EXISTS (SELECT 1 FROM template_instances t
               WHERE t.flow_id=f.flow_id AND t.current_version=i.version) END)",
    )?;
    for (flow, (kind, pin)) in pins {
        if !checked.query_row(
            params![
                flow,
                pin.package,
                pin.version,
                pin.item_id,
                pin.catalog_semver,
                pin.archive_sha256,
                pin.incarnation,
                pin.code_hash,
                *kind == Kind::CatalogCopy
            ],
            |row| row.get::<_, bool>(0),
        )? {
            refuse_selected(selected, flow)?;
        }
    }
    Ok(())
}
