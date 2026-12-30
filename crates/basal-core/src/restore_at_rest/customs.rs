use std::collections::BTreeSet;

use basal_host::consent::InstallKind;
use rusqlite::{Connection, OptionalExtension, Transaction, types};

use crate::{Result, cards};

pub(crate) mod resume;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoredCustomOrigin {
    OwnComputer,
    AnotherComputer,
}

impl types::FromSql for RestoredCustomOrigin {
    fn column_result(value: types::ValueRef<'_>) -> types::FromSqlResult<Self> {
        match value.as_str()? {
            "own_computer" => Ok(Self::OwnComputer),
            "another_computer" => Ok(Self::AnotherComputer),
            _ => Err(types::FromSqlError::InvalidType),
        }
    }
}

pub(crate) fn pin(conn: &Connection, flow: &str) -> Result<Option<u32>> {
    Ok(conn
        .prepare_cached("SELECT version FROM restored_customs WHERE flow_id=?1")?
        .query_row([flow], |row| row.get(0))
        .optional()?)
}

/// Distinguish this store's open Resume from historical cards for the pin.
pub(crate) fn is_linked(conn: &Connection, flow: &str, version: u32, id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM restored_customs w JOIN local_install_ids l USING(install_id)
         WHERE w.flow_id=?1 AND w.version=?2 AND w.install_id=?3)",
        rusqlite::params![flow, version, id],
        |r| r.get(0),
    )?)
}

pub(crate) fn end_link(tx: &Transaction<'_>, flow: &str, version: u32, id: &str) -> Result<()> {
    tx.execute(
        "UPDATE restored_customs SET install_id=NULL, revision=revision+1
         WHERE flow_id=?1 AND version=?2 AND install_id=?3",
        rusqlite::params![flow, version, id],
    )?;
    Ok(())
}

/// End only the attempt linked to this wait. Advance the revision even when
/// there is no attempt, so an earlier Resume preparation cannot reserve one.
pub(crate) fn displace_attempt(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<()> {
    let linked: Option<String> = tx
        .query_row(
            "SELECT c.card_id FROM restored_customs w JOIN install_cards c USING(flow_id,version)
             JOIN local_install_ids l ON l.install_id=w.install_id
             WHERE w.flow_id=?1 AND c.install_id=w.install_id AND c.state='pending'",
            [flow],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(card_id) = linked
        && let Some(card) = cards::load(tx, &card_id)?
    {
        cards::enqueue_withdrawals(tx, InstallKind::Flow, "card_id=?1", [&card_id])?;
        cards::finish_attempt(tx, InstallKind::Flow, &card, "stale", None, now)?;
        return Ok(());
    }
    tx.execute(
        "UPDATE restored_customs SET install_id=NULL,revision=revision+1 WHERE flow_id=?1",
        [flow],
    )?;
    Ok(())
}

pub(super) fn finish(
    tx: &Transaction<'_>,
    replacement_checks_pending: bool,
    proven: &BTreeSet<String>,
) -> Result<()> {
    // Restore release has already closed copied approval cards and cleared
    // their providers. Keep each wait, but detach its attempt without adding
    // a withdrawal in the new store. A replacement supersedes the old origin;
    // a restore on this computer must not erase a previous move to it.
    tx.execute(
        "UPDATE restored_customs SET install_id=NULL, revision=revision+1,
             origin=CASE WHEN ?1 THEN 'another_computer' ELSE origin END",
        [replacement_checks_pending],
    )?;
    if !replacement_checks_pending {
        return Ok(());
    }

    // Restore preparation has already disabled the flows. Read each approved
    // version, not the newest version or just the flows paused by the restore.
    let candidates = tx
        .prepare(
            "SELECT f.flow_id FROM flows f
             JOIN installs i ON i.flow_id=f.flow_id AND i.version=f.approved_version
             WHERE f.package IS NULL AND f.removed=0 AND i.state='approved' AND i.revoked_at IS NULL
               AND NOT EXISTS (SELECT 1 FROM revoked_install_ids r WHERE r.install_id=i.install_id)
               AND NOT EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
               AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut save = tx.prepare(
        "INSERT INTO restored_customs (flow_id,version,code_hash,origin)
         SELECT flow_id,version,code_hash,'another_computer' FROM installs
         WHERE flow_id=?1 AND version=(SELECT approved_version FROM flows WHERE flow_id=?1)",
    )?;
    let mut clear_head = tx.prepare("UPDATE flows SET approved_version=NULL WHERE flow_id=?1")?;
    for flow in candidates {
        // The restore review's findings stay the same even if the operator
        // chooses to keep cleared flows off.
        if !proven.contains(&flow) {
            save.execute([&flow])?;
            clear_head.execute([&flow])?;
        }
    }
    Ok(())
}
