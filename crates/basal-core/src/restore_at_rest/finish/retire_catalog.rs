use std::collections::BTreeSet;

use rusqlite::{Transaction, params};

use crate::restore_at_rest::catalog::Marker;
use crate::{CoreError, Result, catalog_templates, packages::catalog_copies, schedule::table};

/// Apply the durable negative evidence without running the ordinary Catalog
/// lifecycle, which can publish events and queue work for other services.
pub(super) fn apply(
    tx: &Transaction<'_>,
    marker: &Marker,
    selected: &BTreeSet<String>,
    now: i64,
) -> Result<()> {
    let mut revoke = tx.prepare(
        "UPDATE catalog_installs SET revoked_at=?4
         WHERE item_id=?1 AND catalog_semver=?2 AND archive_sha256=?3 AND revoked_at IS NULL",
    )?;
    for pin in &marker.denials {
        revoke.execute(params![
            pin.item_id,
            pin.catalog_semver,
            pin.archive_sha256,
            now
        ])?;
    }

    // Previously revoked versions (including rows with no complete pin) can
    // still have copied schedules or instances to retire.
    let revoked = tx
        .prepare("SELECT package, version FROM catalog_installs WHERE revoked_at IS NOT NULL")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (package, version) in revoked {
        for flow in catalog_copies::revoked_version_copies(tx, &package, version)? {
            refuse_selected(selected, &flow)?;
            table::remove(tx, &flow)?;
        }
        retire_instances(tx, &package, Some(version), selected, now)?;
    }
    Ok(())
}

fn retire_instances(
    tx: &Transaction<'_>,
    package: &str,
    version: Option<u32>,
    selected: &BTreeSet<String>,
    now: i64,
) -> Result<()> {
    for flow in catalog_templates::ending_instance_ids(tx, package, version, now)? {
        refuse_selected(selected, &flow)?;
        crate::templates::mark_instance_removed(tx, &flow, now)?;
        table::disable_at_ms(tx, &flow, now)?;
    }
    Ok(())
}

fn refuse_selected(selected: &BTreeSet<String>, flow: &str) -> Result<()> {
    if selected.contains(flow) {
        return Err(CoreError::Corrupt(format!(
            "selected Catalog flow {flow} cannot be rearmed"
        )));
    }
    Ok(())
}
