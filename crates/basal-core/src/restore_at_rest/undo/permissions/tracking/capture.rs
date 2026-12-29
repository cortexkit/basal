use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, OptionalExtension, Row, types::ValueRef};

use super::super::{RemovalDisposition, RemovalRecord};
use super::{Binding, Removal, RemovalSource, StoredRemoval, record_digest, transfer};
use crate::{CoreError, Result};

pub(in crate::restore_at_rest::undo) fn capture_records(
    conn: &Connection,
    run_id: &str,
    restored_at_ms: i64,
) -> Result<Vec<RemovalRecord>> {
    let (binding, count) = conn
        .query_row(
            "SELECT run_id,restored_at_ms,record_count FROM undo_tracking WHERE singleton=1",
            [],
            |row| {
                Ok((
                    Binding {
                        run_id: row.get(0)?,
                        restored_at_ms: row.get(1)?,
                    },
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()
        .map_err(read_error)?
        .ok_or_else(|| permission_evidence("missing tracking header"))?;
    if binding.run_id != run_id || binding.restored_at_ms != restored_at_ms {
        return Err(permission_evidence("tracking header has the wrong binding"));
    }

    let mut records = BTreeMap::new();
    let mut statement = conn.prepare(
        "SELECT seq,exchange_id,position,flow_id,install_id,scope,scope_version,version,
                catalog,retirement,disposition,digest FROM undo_removals",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let record = read_record(row, &binding)?;
        if records.insert(record.source.clone(), record).is_some() {
            return Err(permission_evidence("duplicate removal identity"));
        }
    }
    if usize::try_from(count) != Ok(records.len()) {
        return Err(permission_evidence(
            "tracking count does not match removals",
        ));
    }

    let pending = check_pending(conn, &binding, &records)?;
    Ok(records
        .into_values()
        .map(|mut record| {
            if record.disposition == RemovalDisposition::Waiting
                && !matches!(record.source, RemovalSource::LocalJob { seq } if pending.contains(&seq))
            {
                record.disposition = RemovalDisposition::Unknown;
            }
            record
        })
        .collect())
}

fn read_record(row: &Row<'_>, binding: &Binding) -> Result<RemovalRecord> {
    let stored = StoredRemoval::read(row, 3)
        .map_err(read_error)?
        .ok_or_else(|| permission_evidence("invalid removal fields"))?;
    let removal = stored.as_removal();
    let source = match (
        row.get::<_, Option<i64>>(0).map_err(read_error)?,
        row.get::<_, Option<String>>(1).map_err(read_error)?,
        row.get::<_, Option<i64>>(2).map_err(read_error)?,
    ) {
        (Some(seq), None, None) => RemovalSource::LocalJob { seq },
        (None, Some(exchange_id), Some(position)) => RemovalSource::Transferred {
            exchange_id,
            position: u64::try_from(position)
                .map_err(|_| permission_evidence("invalid transfer position"))?,
        },
        (None, None, None) => RemovalSource::DenialOnly {
            install_id: removal.install_id.into(),
            scope: removal.scope,
        },
        _ => return Err(permission_evidence("invalid removal identity")),
    };
    let disposition: String = row.get(10).map_err(read_error)?;
    let digest: Vec<u8> = row.get(11).map_err(read_error)?;
    if digest != record_digest(binding, &source, &removal, &disposition) {
        return Err(permission_evidence(
            "removal digest does not match its record",
        ));
    }
    let disposition = match disposition.as_str() {
        "waiting" => RemovalDisposition::Waiting,
        "unknown" => RemovalDisposition::Unknown,
        "confirmed" => RemovalDisposition::Confirmed,
        "definite_failure" => RemovalDisposition::DefiniteFailure,
        "denial_only" => RemovalDisposition::DenialOnly,
        "unclassified" => return Err(permission_evidence("unclassified removal")),
        _ => return Err(permission_evidence("invalid removal disposition")),
    };
    let record = RemovalRecord {
        source,
        flow_id: stored.flow,
        install_id: stored.install_id,
        scope: stored.scope,
        version: stored.version,
        catalog: stored.catalog,
        retirement: stored.retirement,
        disposition,
    };
    record.validate().map_err(permission_evidence)?;
    Ok(record)
}

fn check_pending(
    conn: &Connection,
    binding: &Binding,
    records: &BTreeMap<RemovalSource, RemovalRecord>,
) -> Result<BTreeSet<i64>> {
    let mut pending = BTreeSet::new();
    let mut statement = conn.prepare(
        "SELECT seq,flow_id,body,failure_code IS 'restore_source_only'
         FROM outbox WHERE kind='secret.revoke_flow_grants'
         AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        // Quarantine sets failed_at with the code. A code on its own must not
        // hide a job that the delivery path still considers outstanding.
        if row.get::<_, bool>(3).map_err(read_error)? {
            return Err(permission_evidence(
                "outstanding removal job has a source-only failure code",
            ));
        }
        let seq: i64 = row.get(0).map_err(read_error)?;
        let flow: String = row.get(1).map_err(read_error)?;
        let record = records
            .get(&RemovalSource::LocalJob { seq })
            .ok_or_else(|| permission_evidence("outstanding removal job has no record"))?;
        if record.disposition != RemovalDisposition::Waiting || record.flow_id != flow {
            return Err(permission_evidence(
                "outstanding removal job disagrees with its record",
            ));
        }
        let queued = match row.get_ref(2)? {
            ValueRef::Text(text) => std::str::from_utf8(text)
                .map(transfer::decode)
                .unwrap_or(transfer::QueuedBody::Unreadable),
            _ => transfer::QueuedBody::Invalid,
        };
        let expected = Removal {
            flow: &record.flow_id,
            install_id: &record.install_id,
            version: record.version,
            scope: record.scope,
            catalog: record.catalog,
            retirement: record.retirement,
        };
        let matches =
            match transfer::check(conn, seq, &flow, &queued, Some(binding)).map_err(read_error)? {
                transfer::TransferCheck::Verified(job) => job.body == expected.body(),
                transfer::TransferCheck::Damaged => false,
                transfer::TransferCheck::Ordinary => match queued {
                    transfer::QueuedBody::Decoded(body) => body == expected.body(),
                    // Independent evidence preserves an ordinary obligation even
                    // when its outbox text can't be read for sending.
                    transfer::QueuedBody::Unreadable => true,
                    transfer::QueuedBody::Invalid => false,
                },
            };
        if !matches {
            return Err(permission_evidence(
                "outstanding removal job disagrees with its record or transfer authority",
            ));
        }
        pending.insert(seq);
    }
    Ok(pending)
}

pub(in crate::restore_at_rest::undo) fn permission_evidence(reason: &str) -> CoreError {
    CoreError::Corrupt(format!("Undo permission evidence: {reason}"))
}

fn read_error(error: rusqlite::Error) -> CoreError {
    use rusqlite::Error;
    match error {
        Error::FromSqlConversionFailure(..)
        | Error::IntegralValueOutOfRange(..)
        | Error::InvalidColumnType(..)
        | Error::Utf8Error(..) => permission_evidence("invalid stored field type or value"),
        _ => error.into(),
    }
}
