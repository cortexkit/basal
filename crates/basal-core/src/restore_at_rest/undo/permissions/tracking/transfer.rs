use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{Binding, Removal, StoredRemoval, check_job};

#[cfg(test)]
mod apply;
#[cfg(test)]
pub(in crate::restore_at_rest::undo) use apply::apply_in_tx;

const MARKER: &str = "undo_transfer";

pub(crate) fn envelope(exchange_id: &str, position: u64, removal: &Removal<'_>) -> Value {
    json!({ MARKER: {"exchange_id": exchange_id, "position": position, "removal": removal.body()} })
}

pub(crate) fn authority_digest(
    seq: i64,
    exchange_id: &str,
    position: u64,
    removal: &Removal<'_>,
) -> [u8; 32] {
    let fields = serde_json::to_vec(&(seq, exchange_id, position, removal))
        .expect("transfer authority contains only serializable primitives");
    let mut hash = Sha256::new();
    hash.update(b"basal undo transfer v1\0");
    hash.update(fields);
    hash.finalize().into()
}

pub(crate) enum QueuedBody {
    Decoded(Value),
    Unreadable,
    Invalid,
}

pub(crate) fn decode(text: &str) -> QueuedBody {
    match serde_json::from_str::<JobValue>(text) {
        Ok(JobValue(value)) => QueuedBody::Decoded(value),
        Err(error) if error.is_data() => QueuedBody::Invalid,
        Err(_) => QueuedBody::Unreadable,
    }
}

pub(crate) enum TransferCheck {
    /// There is neither a transfer marker nor an authority row. The ordinary
    /// path must still check its own evidence before acting on the body.
    Ordinary,
    Damaged,
    Verified(Verified),
}

#[derive(PartialEq, Eq)]
pub(crate) struct Authority {
    pub exchange_id: String,
    pub position: i64,
    pub digest: [u8; 32],
}

pub(crate) struct Verified {
    /// The vault job body reconstructed from evidence, without the transfer envelope.
    pub body: Value,
    pub authority: Authority,
    pub record_digest: Option<[u8; 32]>,
}

/// Checks the transfer marker and authority row together, without allowing either one to
/// fall through to ordinary handling if the other has been lost or altered.
pub(crate) fn check(
    conn: &Connection,
    seq: i64,
    flow: &str,
    queued: &QueuedBody,
    tracking: Option<&Binding>,
) -> rusqlite::Result<TransferCheck> {
    let authority = conn
        .prepare_cached(
            "SELECT a.exchange_id,a.position,a.flow_id,a.install_id,a.scope,a.scope_version,
                    a.version,a.catalog,a.retirement,a.digest,EXISTS (
                SELECT 1 FROM undo_denials d
                WHERE d.exchange_id=a.exchange_id AND d.position=a.position
                  AND d.flow_id=a.flow_id AND d.install_id=a.install_id
                  AND d.scope=a.scope AND d.scope_version IS a.scope_version
             ) FROM undo_transfer_authority a WHERE a.seq=?1",
        )?
        .query_row([seq], |row| {
            let QueuedBody::Decoded(queued) = queued else {
                return Ok(TransferCheck::Damaged);
            };
            let Some(stored) = StoredRemoval::read(row, 2)? else {
                return Ok(TransferCheck::Damaged);
            };
            let removal = stored.as_removal();
            let exchange_id: String = row.get(0)?;
            let position = row.get::<_, i64>(1)?;
            let Ok(index) = u64::try_from(position) else {
                return Ok(TransferCheck::Damaged);
            };
            let digest = authority_digest(seq, &exchange_id, index, &removal);
            if exchange_id.is_empty()
                || !row.get::<_, bool>(10)?
                || removal.flow != flow
                || row.get_ref(9)?.as_blob()? != digest
                || *queued != envelope(&exchange_id, index, &removal)
            {
                return Ok(TransferCheck::Damaged);
            }
            let body = removal.body();
            let (body, record_digest) = if let Some(binding) = tracking {
                let Some(job) = check_job(conn, binding, seq, flow, &body)? else {
                    return Ok(TransferCheck::Damaged);
                };
                (job.body, Some(job.digest))
            } else {
                (body, None)
            };
            Ok(TransferCheck::Verified(Verified {
                body,
                authority: Authority {
                    exchange_id,
                    position,
                    digest,
                },
                record_digest,
            }))
        })
        .optional()?;
    Ok(authority.unwrap_or_else(|| match queued {
        QueuedBody::Decoded(body) if body.get(MARKER).is_some() => TransferCheck::Damaged,
        QueuedBody::Invalid => TransferCheck::Damaged,
        _ => TransferCheck::Ordinary,
    }))
}

// Only objects, strings, booleans, and integers can appear in either stored
// job shape. Reject duplicate keys before comparison; Value alone keeps only
// the last occurrence, hiding a second installation id or version selector.
struct JobValue(Value);

impl<'de> Deserialize<'de> for JobValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> de::Visitor<'de> for Visitor {
            type Value = JobValue;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a job value with unambiguous fields")
            }

            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<JobValue, A::Error> {
                let mut fields = Map::new();
                while let Some((key, JobValue(value))) = map.next_entry::<String, JobValue>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate job field"));
                    }
                }
                Ok(JobValue(Value::Object(fields)))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<JobValue, E> {
                Ok(JobValue(value.into()))
            }

            fn visit_bool<E: de::Error>(self, value: bool) -> Result<JobValue, E> {
                Ok(JobValue(value.into()))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<JobValue, E> {
                Ok(JobValue(value.into()))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<JobValue, E> {
                Ok(JobValue(value.into()))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}
