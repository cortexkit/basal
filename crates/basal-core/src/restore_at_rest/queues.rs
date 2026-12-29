use rusqlite::{Transaction, params};

use super::binding;
use crate::{CoreError, Result, bus_outbox::BUS_KINDS, owner_cards, store::sqlite_integer};

/// A pending revoke belongs to the source vault. Preserve the request for
/// inspection, but never send it from this computer or claim it succeeded.
/// A cleanup should name a retired installation. If the backup still uses
/// that identity, refuse the staged copy before it can replace the local data.
pub(super) fn quarantine_revocations(tx: &Transaction<'_>, through: u64, now: i64) -> Result<()> {
    const PENDING: &str = "kind='secret.revoke_flow_grants' AND seq<=?1
         AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL";
    let through = sqlite_integer(through)?;
    let mut pending = tx.prepare(&format!("SELECT body FROM outbox WHERE {PENDING}"))?;
    let mut current = tx.prepare(
        "SELECT EXISTS(
            SELECT 1 FROM installs i JOIN flows f USING(flow_id)
              WHERE i.install_id=?1 AND f.approved_version=i.version AND f.removed=0
            UNION ALL SELECT 1 FROM instance_install_ids i JOIN flows f USING(flow_id)
              WHERE i.install_id=?1 AND f.approved_version=i.version AND f.removed=0
            UNION ALL SELECT 1 FROM catalog_copies WHERE serving_install_id=?1 AND intent='on'
         )",
    )?;
    for row in pending.query_map([through], |row| row.get::<_, String>(0))? {
        let invalid = || CoreError::Corrupt("invalid copied key revocation".into());
        let body: serde_json::Value = serde_json::from_str(&row?).map_err(|_| invalid())?;
        let id = body["request"]["flow_install_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(invalid)?;
        if current.query_row([id], |r| r.get::<_, bool>(0))? {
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
