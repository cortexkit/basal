use rusqlite::{Transaction, params};

use super::binding;
use crate::{CoreError, Result, bus_outbox::BUS_KINDS, owner_cards, store::sqlite_integer};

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
