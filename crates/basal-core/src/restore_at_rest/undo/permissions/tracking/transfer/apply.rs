use std::num::NonZeroU32;

use rusqlite::{Transaction, params};

use super::{authority_digest, envelope};
use crate::Result;
use crate::restore_at_rest::undo::{
    RemovalDisposition, RemovalSource, ReplacementUse, UndoEffects, mark_used_in_tx,
    tracking::{self, Removal},
};

/// Called once after the receipt and its denials have been inserted in the
/// same transaction. Only the new receipt and position identify a transfer
/// here: an outgoing job number or exchange may belong to another store.
pub(in crate::restore_at_rest::undo) fn apply_in_tx(
    tx: &Transaction<'_>,
    exchange_id: &str,
    effects: &UndoEffects,
) -> Result<()> {
    let binding = tracking::binding(tx)?;
    if binding.is_some() && effects.replacement_use() == ReplacementUse::Used {
        mark_used_in_tx(tx)?;
    }
    for (position, record) in (0u64..).zip(effects.removals()) {
        let removal = Removal {
            flow: &record.flow_id,
            install_id: &record.install_id,
            version: record.version,
            scope: record.scope,
            catalog: record.catalog,
            retirement: record.retirement,
        };
        let disposition = match record.disposition {
            RemovalDisposition::Waiting | RemovalDisposition::Unknown => {
                let seq = queue(tx, exchange_id, position, &removal, effects.undone_at_ms())?;
                if let Some(binding) = &binding {
                    // A previously unknown obligation has an outstanding job again.
                    tracking::record_job(tx, binding, seq, &removal)?;
                }
                continue;
            }
            RemovalDisposition::Confirmed => "confirmed",
            RemovalDisposition::DefiniteFailure => "definite_failure",
            RemovalDisposition::DenialOnly => "denial_only",
        };
        if let Some(binding) = &binding {
            tracking::insert(
                tx,
                binding,
                RemovalSource::Transferred {
                    exchange_id: exchange_id.to_owned(),
                    position,
                },
                &removal,
                disposition,
            )?;
        }
    }
    Ok(())
}

fn queue(
    tx: &Transaction<'_>,
    exchange_id: &str,
    position: u64,
    removal: &Removal<'_>,
    now: i64,
) -> Result<i64> {
    let body = envelope(exchange_id, position, removal).to_string();
    let seq = tx.prepare_cached(
        "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES (?1,?2,?3,?4,?1) RETURNING seq",
    )?.query_row(params![now, crate::secret_revocation::KIND, removal.flow, body], |row| row.get(0))?;

    let digest = authority_digest(seq, exchange_id, position, removal);
    let position = crate::store::sqlite_integer(position)?;
    let (scope, scope_version) = removal.scope.sql_fields();
    tx.prepare_cached(
        "INSERT INTO undo_transfer_authority(seq,exchange_id,position,flow_id,install_id,scope,scope_version,version,catalog,retirement,digest)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
    )?.execute(params![seq, exchange_id, position, removal.flow, removal.install_id, scope,
        scope_version.map(NonZeroU32::get), removal.version.get(), removal.catalog, removal.retirement,
        digest.as_slice()])?;
    Ok(seq)
}
