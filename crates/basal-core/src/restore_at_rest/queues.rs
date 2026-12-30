use rusqlite::{Connection, Transaction, params};

use super::{
    binding,
    undo::{
        denial::denied,
        tracking::{
            self,
            transfer::{self, QueuedBody, TransferCheck},
        },
    },
};
use crate::{CoreError, Result, bus_outbox::BUS_KINDS, owner_cards, store::sqlite_integer};

/// Undo can return to a prepared store before its first serving open. Only
/// removals transferred by Undo can then be newer than the copied outbox.
/// Preparation clears transfer authority, so each proof must also have a job.
pub(super) fn check_before_first_start(conn: &Connection, summary: &super::Summary) -> Result<()> {
    let invalid = || CoreError::Corrupt("outbox: copied position above restore floor".into());
    let floor = sqlite_integer(summary.old_rows_through.outbox)?;
    let mut statement = conn.prepare(
        "SELECT seq,flow_id,body,kind='secret.revoke_flow_grants' AND attempts=0
                AND delivered_at IS NULL AND bus_published_at IS NULL
                AND failed_at IS NULL AND failure_code IS NULL AND EXISTS (
                    SELECT 1 FROM undo_transfer_authority t JOIN undo_exchanges e USING(exchange_id)
                    WHERE t.seq=outbox.seq AND e.undone_at_ms=outbox.at AND outbox.retry_at=outbox.at)
         FROM outbox WHERE seq>?1",
    )?;
    let binding = tracking::binding(conn)?;
    let mut rows = statement.query([floor])?;
    let mut count = 0_i64;
    while let Some(row) = rows.next()? {
        if !row.get::<_, bool>(3)? {
            return Err(invalid());
        }
        let binding = binding.as_ref().ok_or_else(invalid)?;
        if !binding.matches(&summary.run_id, summary.restored_at_ms) {
            return Err(invalid());
        }
        let flow: String = row.get(1)?;
        let queued = transfer::decode(&row.get::<_, String>(2)?);
        let checked = transfer::check(conn, row.get(0)?, &flow, &queued, Some(binding))?;
        if !matches!(checked, TransferCheck::Verified(_)) {
            return Err(invalid());
        }
        count += 1;
    }
    let proofs: i64 =
        conn.query_row("SELECT count(*) FROM undo_transfer_authority", [], |row| {
            row.get(0)
        })?;
    if proofs != count {
        return Err(CoreError::Corrupt(
            "missing Undo removal before first start".into(),
        ));
    }
    Ok(())
}

/// A pending revoke belongs to the source vault. Preserve the request for
/// inspection, but never send it from this computer or claim it succeeded.
/// A cleanup should name a retired installation. If the backup still uses
/// that identity, refuse the staged copy before it can replace the local data.
pub(super) fn quarantine_revocations(tx: &Transaction<'_>, through: u64, now: i64) -> Result<()> {
    const PENDING: &str = "kind='secret.revoke_flow_grants' AND seq<=?1
         AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL";
    let through = sqlite_integer(through)?;
    let tracking = tracking::binding(tx)?;
    let mut pending = tx.prepare(&format!(
        "SELECT seq,flow_id,body,failure_code IS 'restore_source_only' FROM outbox WHERE {PENDING}"
    ))?;
    let mut current = tx.prepare(concat!(
        "SELECT EXISTS(
            SELECT 1 FROM installs i JOIN flows f USING(flow_id)
              WHERE i.install_id=?1 AND f.approved_version=i.version AND f.removed=0
              AND (?2 IS NULL OR i.version=?2) AND NOT ",
        denied!("i.install_id", "i.version"),
        "
            UNION ALL SELECT 1 FROM instance_install_ids i JOIN flows f USING(flow_id)
              WHERE i.install_id=?1 AND f.approved_version=i.version AND f.removed=0
              AND (?2 IS NULL OR i.version=?2) AND NOT ",
        denied!("i.install_id", "i.version"),
        "
            UNION ALL SELECT 1 FROM catalog_copies c WHERE c.serving_install_id=?1 AND c.intent='on'
              AND (?2 IS NULL OR c.version=?2) AND NOT ",
        denied!("c.serving_install_id", "c.version"),
        "
          )",
    ))?;
    let mut rows = pending.query([through])?;
    while let Some(row) = rows.next()? {
        let invalid = || CoreError::Corrupt("invalid copied key revocation".into());
        if row.get::<_, bool>(3)? {
            return Err(invalid());
        }
        let flow: String = row.get(1)?;
        let text: String = row.get(2)?;
        let queued = transfer::decode(&text);
        let body = match transfer::check(tx, row.get(0)?, &flow, &queued, tracking.as_ref())? {
            TransferCheck::Verified(job) => job.body,
            TransferCheck::Ordinary => match queued {
                QueuedBody::Decoded(body) => body,
                _ => return Err(invalid()),
            },
            TransferCheck::Damaged => return Err(invalid()),
        };
        let request = &body["request"];
        let id = request["flow_install_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(invalid)?;
        let version = request
            .get("flow_version")
            .map(|v| {
                v.as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .filter(|v| *v != 0)
                    .ok_or_else(invalid)
            })
            .transpose()?;
        if current.query_row(params![id, version], |r| r.get::<_, bool>(0))? {
            return Err(CoreError::Corrupt(
                "the backup still uses a key permission awaiting revocation".into(),
            ));
        }
    }
    tx.execute(
        &format!(
            "UPDATE outbox SET failed_at=?2,failure_code='restore_source_only' WHERE {PENDING}"
        ),
        params![through, now],
    )?;
    Ok(())
}

/// Retire copied deliveries using the held binding validated in this writer.
pub(super) fn retire(tx: &Transaction<'_>, binding: &binding::Binding) -> Result<()> {
    let floors = &binding.summary.old_rows_through;
    let outbox_floor = sqlite_integer(floors.outbox).map_err(queue_error)?;
    // The senders for these kinds don't check failed_at. Grant revocations
    // do check it, but are not selected here.
    // Frozen and backed-off owner cards are still unsent. Eligibility to send
    // now is irrelevant when the message belongs to the copy.
    tx.execute(
        &format!(
            "DELETE FROM outbox
             WHERE seq <= ?1 AND bus_published_at IS NULL AND (
                 kind IN {BUS_KINDS} OR (
                     delivered_at IS NULL AND kind IN (?2, 'run.removed',
                         'refusal_committed', 'secret.flow_install_status')
                 )
             )"
        ),
        params![outbox_floor, owner_cards::KIND],
    )
    .map_err(queue_error)?;

    // These tables hold temporary payloads that event notices refer to, not
    // history. Even notices published on the source computer must no longer
    // lead to a copied payload.
    let mut template = tx
        .prepare("DELETE FROM template_event_outbox WHERE flow_id = ?1 AND seq <= ?2")
        .map_err(queue_error)?;
    for (flow_id, &floor) in &floors.template_event_outbox {
        let floor = sqlite_integer(floor).map_err(queue_error)?;
        template
            .execute(params![flow_id, floor])
            .map_err(queue_error)?;
    }
    tx.execute(
        "DELETE FROM flow_version_event_outbox WHERE position <= ?1",
        [sqlite_integer(floors.flow_version_event_outbox).map_err(queue_error)?],
    )
    .map_err(queue_error)?;
    Ok(())
}

fn queue_error(_: rusqlite::Error) -> CoreError {
    CoreError::Store("could not retire copied delivery queues".into())
}

#[cfg(test)]
mod tests;
