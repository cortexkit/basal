use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::{Result, restore_at_rest::undo::denial::denied};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum History {
    Replaced,
    Unanswered,
    Legacy,
}

pub(crate) struct VersionStatus {
    pub(crate) code_hash: Vec<u8>,
    pub(crate) state: String,
    pub(crate) approval_kind: Option<String>,
    pub(crate) approval_rule: Option<String>,
    pub(crate) card_state: Option<String>,
    pub(crate) rejected_reason: Option<String>,
    pub(crate) history: Option<History>,
}

impl VersionStatus {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            code_hash: row.get(0)?,
            state: row.get(1)?,
            approval_kind: row.get(2)?,
            approval_rule: row.get(3)?,
            card_state: row.get(4)?,
            rejected_reason: row.get(5)?,
            history: None,
        })
    }
}

pub(crate) struct OwnStatus {
    pub(crate) version: VersionStatus,
    pub(crate) revoked: bool,
    pub(crate) disposition: Option<String>,
}

pub(crate) fn own_status(
    conn: &Connection,
    flow: &str,
    version: Option<u32>,
) -> Result<Option<OwnStatus>> {
    Ok(conn.query_row(
        concat!(
            "SELECT CASE WHEN i.version IS w.version THEN w.code_hash ELSE i.code_hash END,
                    i.state,i.approval_kind,i.approval_rule,c.state,c.rejected_reason,
                    i.revoked_at IS NOT NULL,c.disposition,",
            own_previously_approved!(), ",i.approval_ref IS 'basal:superseded',
                    i.version IS w.version OR (i.version<w.version AND (i.state='approved' OR i.approved_at IS NOT NULL)),
                    i.version IS w.version AND EXISTS (
                        SELECT 1 FROM local_install_ids l WHERE l.install_id=c.install_id),
                    c.install_id IS w.install_id,",
             denied!("i.install_id", "i.version"), "
             FROM installs i JOIN flows f USING(flow_id) LEFT JOIN install_cards c USING(flow_id,version)
             LEFT JOIN restored_customs w USING(flow_id)
             WHERE i.flow_id=?1 AND (?2 IS NULL OR i.version=?2)
             ORDER BY (i.version IS w.version) DESC,
                (i.revoked_at IS NULL AND i.version IS f.approved_version) DESC,i.version DESC LIMIT 1"
        ),
        params![flow, version],
        |row| {
            let mut status = VersionStatus::read(row)?;
            let revoked = row.get(6)?;
            let mut disposition = row.get(7)?;
            if row.get::<_, Option<bool>>(10)?.unwrap_or(false) {
                // A source approval is history. Only a card minted here can
                // describe the outcome of an attempt to Resume the pin.
                status.state = "validated".into();
                status.approval_kind = None;
                status.approval_rule = None;
                if !row.get::<_, bool>(11)? {
                    status.card_state = None;
                    status.rejected_reason = None;
                }
                // A terminal card can retain its disposition. Only the open,
                // linked attempt can still be waiting for saved keys.
                if status.card_state.as_deref() != Some("pending") || !row.get::<_, bool>(12)? {
                    disposition = None;
                }
            } else if row.get::<_, bool>(13)? && status.state != "revoked" {
                // Denying an installation identity does not permanently revoke the version.
                status.state = "validated".into();
                status.card_state = None;
                status.rejected_reason = None;
                disposition = None;
            } else if status.state == "superseded" {
                status.history = Some(match (row.get(8)?, row.get(9)?) {
                    (true, _) => History::Replaced,
                    (false, true) => History::Unanswered,
                    (false, false) => History::Legacy,
                });
            }
            Ok(OwnStatus { version: status, revoked, disposition })
        },
    ).optional()?)
}

pub(crate) struct PackageStatus {
    pub(crate) version: VersionStatus,
    pub(crate) held: bool,
    pub(crate) catalog: Option<String>,
}

pub(crate) fn package_status(
    conn: &Connection,
    package: &str,
    version: Option<u32>,
) -> Result<Option<PackageStatus>> {
    Ok(conn
        .query_row(
            "SELECT a.code_hash,a.state,
                CASE WHEN a.approval_kind='policy' AND a.approval_rule='persona' AND EXISTS (
                    SELECT 1 FROM package_personas p WHERE p.package=a.package AND p.version=a.version
                ) THEN 'persona' ELSE a.approval_kind END,a.approval_rule,c.state,c.rejected_reason,
                a.catalog_held,a.catalog
         FROM package_approvals a LEFT JOIN package_cards c USING(package,version)
         WHERE a.package=?1 AND (?2 IS NULL OR a.version=?2)
         ORDER BY (a.state='approved') DESC,a.version DESC LIMIT 1",
            params![package, version],
            |row| {
                Ok(PackageStatus {
                    version: VersionStatus::read(row)?,
                    held: row.get(6)?,
                    catalog: row.get(7)?,
                })
            },
        )
        .optional()?)
}

pub(crate) struct InstanceVersion {
    pub(crate) version: u32,
    pub(crate) revoked: bool,
}

pub(crate) fn instance_version(
    conn: &Connection,
    flow: &str,
    version: Option<u32>,
) -> Result<Option<InstanceVersion>> {
    Ok(conn
        .query_row(
            concat!(
            "SELECT i.version,", instance_revoked!("i.version"), " OR ", denied!("i.install_id", "i.version"), " AS revoked
             FROM instance_install_ids i JOIN flows f USING(flow_id)
             WHERE i.flow_id=?1 AND (?2 IS NULL OR i.version=?2)
             ORDER BY (NOT revoked AND i.version IS f.approved_version) DESC,i.version DESC LIMIT 1"
        ),
            params![flow, version],
            |row| {
                Ok(InstanceVersion {
                    version: row.get(0)?,
                    revoked: row.get(1)?,
                })
            },
        )
        .optional()?)
}

pub(crate) struct HoldRow<'row, 'stmt> {
    row: &'row Row<'stmt>,
    pub(crate) catalog: Option<String>,
}

impl HoldRow<'_, '_> {
    // The catalog text can cause the caller to skip the row before using its id.
    pub(crate) fn flow(&self) -> rusqlite::Result<String> {
        self.row.get(0)
    }
}

pub(crate) fn visit_holds(
    conn: &Connection,
    flows: &str,
    mut visit: impl FnMut(HoldRow<'_, '_>) -> Result<()>,
) -> Result<()> {
    let mut statement = conn.prepare(concat!(
        "SELECT f.flow_id,a.catalog FROM flows f
         JOIN instance_install_ids i ON i.flow_id=f.flow_id AND i.version=f.approved_version
         JOIN package_approvals a ON a.package=f.package AND a.version=f.approved_version
         WHERE a.catalog_held AND a.state='approved' AND NOT ",
        instance_revoked!("f.approved_version"),
        " AND f.flow_id IN (SELECT value FROM json_each(?1))"
    ))?;
    let mut rows = statement.query([flows])?;
    while let Some(row) = rows.next()? {
        visit(HoldRow {
            row,
            catalog: row.get(1)?,
        })?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "status_tests.rs"]
mod tests;
