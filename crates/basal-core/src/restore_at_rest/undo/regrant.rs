use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::denial::{denied, is_denied};
use crate::{Result, cards, install::InstallError};

const ORDINARY: &str = "f.package IS NULL AND f.removed=0 AND f.owner=i.author
    AND f.agent_retirement IS NULL AND i.revoked_at IS NULL
    AND NOT EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
    AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)
    AND NOT EXISTS (SELECT 1 FROM restored_customs r WHERE r.flow_id=f.flow_id)
    AND NOT EXISTS (SELECT 1 FROM revoked_install_ids r WHERE r.install_id=i.install_id)";

/// Called only by checked local intake for the exact bytes stored for this version.
pub(crate) fn open(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    hash: &[u8; 32],
    requester: &str,
    now: i64,
) -> std::result::Result<bool, InstallError> {
    let target: Option<(String, String)> = tx
        .prepare_cached(&format!(
            "SELECT i.install_id,i.author FROM installs i JOIN flows f USING(flow_id)
             WHERE i.flow_id=?1 AND i.version=?2 AND i.code_hash=?3 AND f.approved_version=?2
               AND i.state='approved' AND i.approved_at IS NOT NULL AND {ORDINARY} AND {}
               AND NOT EXISTS (SELECT 1 FROM undo_regrant_guards g WHERE g.flow_id=i.flow_id
                               AND (g.attempt_install_id IS NOT NULL OR g.version>i.version))",
            denied!("i.install_id", "i.version"),
        ))?
        .query_row(params![flow, version, hash], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((old_id, author)) = target else {
        return Ok(false);
    };
    crate::agent_move::refuse_held(tx, &author)?;
    crate::agent_retirement::check_author(tx, flow, &author)?;
    cards::refuse_waiting_flow_filing(tx, flow, version, requester, &cards::Filing::New)?;
    cards::retire_denied_flow_card(tx, flow, version, now)?;
    tx.execute(
        "UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=?4
         WHERE flow_id=?1 AND version=?2 AND install_id=?3 AND state='approved'",
        params![flow, version, old_id, now],
    )?;
    let new_id = cards::mint_proven_install_id(tx)?;
    tx.execute("DELETE FROM undo_regrant_guards WHERE flow_id=?1", [flow])?;
    tx.execute(
        "INSERT INTO undo_regrant_guards(flow_id,version,code_hash,denied_install_id,attempt_install_id)
         VALUES (?1,?2,?3,?4,?5)",
        params![flow, version, hash, old_id, new_id],
    )?;
    tx.execute(
        "UPDATE installs SET state='validated',approved_at=NULL,approval_ref=NULL,
             approval_kind=NULL,approval_rule=NULL,install_check_error=NULL,install_id=?3
         WHERE flow_id=?1 AND version=?2",
        params![flow, version, new_id],
    )?;
    // Keep rejecting older versions without leaving any version approved to run.
    tx.execute(
        "UPDATE flows SET approved_version=NULL WHERE flow_id=?1",
        [flow],
    )?;
    Ok(true)
}

pub(crate) fn permits_filing(
    conn: &Connection,
    flow: &str,
    version: u32,
    hash: &[u8; 32],
    install_id: Option<&str>,
) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM undo_regrant_guards g JOIN installs i USING(flow_id,version)
         JOIN flows f USING(flow_id) JOIN local_install_ids l ON l.install_id=i.install_id
         WHERE g.flow_id=?1 AND g.version=?2 AND g.code_hash=?3 AND i.code_hash=g.code_hash
           AND i.install_id=?4 AND i.install_id=g.attempt_install_id AND i.state='validated'
           AND f.approved_version IS NULL AND {ORDINARY} AND {} AND NOT {})",
        denied!("g.denied_install_id", "g.version"),
        denied!("i.install_id", "i.version"),
    ))?
        .query_row(params![flow, version, hash, install_id], |r| r.get(0))?)
}

pub(crate) fn rotate_attempt(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    old_id: &str,
    new_id: &str,
) -> Result<()> {
    tx.prepare_cached(
        "UPDATE undo_regrant_guards SET attempt_install_id=?4
         WHERE flow_id=?1 AND version=?2 AND attempt_install_id=?3",
    )?
    .execute(params![flow, version, old_id, new_id])?;
    Ok(())
}

pub(crate) fn has_guard(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM undo_regrant_guards WHERE flow_id=?1 AND version=?2)",
        )?
        .query_row(params![flow, version], |r| r.get(0))?)
}

pub(crate) fn finish(tx: &Transaction<'_>, flow: &str, version: u32) -> Result<()> {
    // Close the regrant without dropping its version floor. Revoking a newer
    // approval must not let the earlier version be approved again.
    tx.prepare_cached(
        "UPDATE undo_regrant_guards SET attempt_install_id=NULL
         WHERE flow_id=?1 AND version<=?2 AND attempt_install_id IS NOT NULL",
    )?
    .execute(params![flow, version])?;
    Ok(())
}

pub(crate) fn install_is_denied(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    let install_id: Option<String> = conn
        .prepare_cached("SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2")?
        .query_row(params![flow, version], |r| r.get(0))?;
    Ok(match install_id {
        Some(install_id) => is_denied(conn, &install_id, version)?,
        None => false,
    })
}
