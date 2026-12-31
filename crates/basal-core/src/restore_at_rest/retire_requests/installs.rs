use rusqlite::{Transaction, params};

use crate::{Result, cards, packages::RESTORE_APPROVAL_PENDING};

pub(super) fn retire(tx: &Transaction<'_>, now: i64, replacement: bool) -> Result<()> {
    // Keep the copied id on the card as history. Only a pending target still
    // using that same id could inherit a key approval from the copied attempt.
    replace_ids(
        tx,
        "SELECT i.rowid FROM installs i JOIN install_cards c USING (flow_id, version)
         WHERE c.state='pending' AND i.state='validated' AND i.approved_at IS NULL AND i.revoked_at IS NULL
           AND i.install_id=c.install_id",
        "UPDATE installs SET install_id=?1 WHERE rowid=?2",
    )?;
    replace_ids(
        tx,
        "SELECT p.rowid FROM package_approvals p JOIN package_cards c USING (package, version)
         WHERE c.state='pending' AND p.state='pending' AND p.install_id=c.install_id",
        "UPDATE package_approvals SET install_id=?1 WHERE rowid=?2",
    )?;
    if replacement {
        // A registered version can ask for approval locally when it is used.
        // Do not open cards for every version the backup ever approved.
        let approved = tx
            .prepare("SELECT rowid FROM package_approvals WHERE state='approved'")?
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for row in approved {
            tx.execute(
                "UPDATE package_approvals SET install_id=?1,state='pending',approval_ref=NULL,
                        approval_kind=NULL,approval_rule=?2 WHERE rowid=?3",
                params![cards::mint_install_id(tx)?, RESTORE_APPROVAL_PENDING, row],
            )?;
        }
    }

    for table in ["install_cards", "package_cards", "catalog_copy_cards"] {
        tx.execute(
            &format!(
                "UPDATE {table} SET state='refused', decided_by='basal', decided_at=?1,
                        rejected_reason='backup_restored', request=NULL, statements=NULL,
                        statements_expires_at_ms=NULL, disposition=NULL,
                        send_result=CASE WHEN sending=1 THEN 'unknown' ELSE send_result END,
                        sending=0
                 WHERE state='pending'"
            ),
            [now],
        )?;
        tx.execute(
            &format!("UPDATE {table} SET provider=NULL WHERE provider IS NOT NULL"),
            [],
        )?;
    }
    tx.execute(
        "UPDATE install_cards SET retry_at=NULL, retry_failures=NULL, checked_at=NULL
         WHERE retry_at IS NOT NULL OR retry_failures IS NOT NULL OR checked_at IS NOT NULL",
        [],
    )?;
    Ok(())
}

fn replace_ids(tx: &Transaction<'_>, select: &str, update: &str) -> Result<()> {
    let rows = tx
        .prepare(select)?
        .query_map([], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut statement = tx.prepare(update)?;
    for rowid in rows {
        statement.execute(params![cards::mint_install_id(tx)?, rowid])?;
    }
    Ok(())
}
