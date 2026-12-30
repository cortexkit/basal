use std::collections::{BTreeMap, HashSet};

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::policy::{BatchTime, Debit, MAX_DEBITS, batch_id, prune_debits};
use super::types::{
    AssignmentIdentity, BatchTuple, Disposition, Revision, valid_id, valid_opaque, valid_utc_ms,
};
use crate::store::Store;

const KEY_PREFIX: &str = "mail_notice:";
// SQLite's BINARY key order places all keys starting with ':' before ';'.
const KEY_END: &str = "mail_notice;";
const FORMAT_VERSION: u32 = 1;
pub const MAX_RECORD_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    version: u32,
    pub identity: AssignmentIdentity,
    pub revision: Revision,
    pub state: RowState,
    #[serde(with = "stored_debits")]
    pub debits: Vec<Debit>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum RowState {
    Live { work: Work },
    EditFence { work: Work },
    AbsenceFence { work: Work },
    Absent {},
}

impl RowState {
    pub fn work(&self) -> Option<&Work> {
        match self {
            Self::Live { work } | Self::EditFence { work } | Self::AbsenceFence { work } => {
                Some(work)
            }
            Self::Absent {} => None,
        }
    }

    pub fn work_mut(&mut self) -> Option<&mut Work> {
        match self {
            Self::Live { work } | Self::EditFence { work } | Self::AbsenceFence { work } => {
                Some(work)
            }
            Self::Absent {} => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Work {
    pub safe_position: Option<String>,
    pub reset_pending: bool,
    pub phase: Phase,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    Idle {},
    Intent { batch: PendingBatch },
    Accepted { batch: PendingBatch, obsolete: bool },
    Closing { batch: PendingBatch },
    Discarding { batch: PendingBatch },
    Previous { batch: PendingBatch },
}

impl Default for Phase {
    fn default() -> Self {
        Self::Idle {}
    }
}

impl Phase {
    pub fn batch(&self) -> Option<&PendingBatch> {
        match self {
            Self::Idle {} => None,
            Self::Intent { batch }
            | Self::Accepted { batch, .. }
            | Self::Closing { batch }
            | Self::Discarding { batch }
            | Self::Previous { batch } => Some(batch),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingBatch {
    pub revision: Revision,
    pub position: String,
    pub batch_ref: String,
    pub batch_id: String,
    #[serde(with = "StoredBatchTime")]
    pub time: BatchTime,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    pub acceptance_recorded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disposition: Option<Disposition>,
}

impl PendingBatch {
    pub fn tuple(&self) -> BatchTuple<'_> {
        BatchTuple {
            revision: self.revision,
            position: &self.position,
            batch_ref: &self.batch_ref,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "BatchTime")]
enum StoredBatchTime {
    #[serde(rename = "checked_at_ms")]
    CheckedAt(i64),
    #[serde(rename = "first_observed_at_ms")]
    FirstObservedAt(i64),
}

mod stored_debits {
    use super::Debit;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(remote = "Debit", deny_unknown_fields)]
    struct Fields {
        batch_id: String,
        accepted_at_ms: i64,
    }

    pub(super) fn serialize<S: Serializer>(
        debits: &[Debit],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(transparent)]
        struct Stored<'a>(#[serde(with = "Fields")] &'a Debit);

        serializer.collect_seq(debits.iter().map(Stored))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<Debit>, D::Error> {
        #[derive(Deserialize)]
        #[serde(transparent)]
        struct Stored(#[serde(with = "Fields")] Debit);

        Vec::<Stored>::deserialize(deserializer)
            .map(|debits| debits.into_iter().map(|d| d.0).collect())
    }
}

impl Record {
    pub fn live(identity: AssignmentIdentity, revision: Revision) -> Self {
        Self {
            version: FORMAT_VERSION,
            identity,
            revision,
            state: RowState::Live {
                work: Work::default(),
            },
            debits: Vec::new(),
        }
    }

    fn decode(assignment_id: &str, bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_RECORD_BYTES {
            return None;
        }
        let record: Self = serde_json::from_slice(bytes).ok()?;
        record.valid(assignment_id).then_some(record)
    }

    fn valid(&self, assignment_id: &str) -> bool {
        if self.version != FORMAT_VERSION
            || self.identity.assignment_id != assignment_id
            || self.identity.validate().is_err()
            || self.debits.len() > MAX_DEBITS
        {
            return false;
        }
        let mut debit_ids = HashSet::new();
        if !self.debits.iter().all(|debit| {
            valid_hash(&debit.batch_id)
                && valid_utc_ms(debit.accepted_at_ms)
                && debit_ids.insert(debit.batch_id.as_str())
        }) {
            return false;
        }
        let Some(work) = self.state.work() else {
            return true;
        };
        if work
            .safe_position
            .as_deref()
            .is_some_and(|p| !valid_opaque(p))
        {
            return false;
        }
        let Some(batch) = work.phase.batch() else {
            return true;
        };
        if !valid_opaque(&batch.position)
            || !valid_opaque(&batch.batch_ref)
            || !valid_utc_ms(batch.time.origin_ms())
            || batch.batch_id != batch_id(&self.identity, batch.tuple())
            || batch
                .fingerprint
                .as_deref()
                .is_some_and(|fp| !valid_hash(fp) || !matches!(batch.time, BatchTime::CheckedAt(_)))
        {
            return false;
        }
        let previous = matches!(work.phase, Phase::Previous { .. });
        if previous {
            if batch.revision >= self.revision || work.safe_position.is_some() {
                return false;
            }
        } else if batch.revision != self.revision {
            return false;
        }
        if batch.disposition.is_some() && !previous && matches!(self.state, RowState::Live { .. }) {
            return false;
        }
        if batch.disposition == Some(Disposition::Accepted) && !batch.acceptance_recorded {
            return false;
        }
        match work.phase {
            Phase::Intent { .. } => batch.fingerprint.is_some() && !batch.acceptance_recorded,
            Phase::Closing { .. } => !batch.acceptance_recorded,
            Phase::Accepted { .. } => batch.acceptance_recorded,
            _ => true,
        }
    }
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A storage failure never exposes a SQLite diagnostic or the offending value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordError {
    StoreUnavailable,
    InvalidRecord,
    RowNotWritable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CachedRow<'a> {
    NotLoaded,
    Ready(&'a Record),
    Missing,
    Malformed,
    NeedsReload,
}

enum Entry {
    Ready(Box<Record>),
    Malformed,
    NeedsReload,
}

impl Entry {
    fn decode(assignment_id: &str, bytes: Option<Vec<u8>>) -> Self {
        match bytes.and_then(|bytes| Record::decode(assignment_id, &bytes)) {
            Some(record) => Self::Ready(Box::new(record)),
            None => Self::Malformed,
        }
    }
}

/// Single-owner cache. Malformed entries are retained by key and never reloaded
/// or modified. A write error removes the cached record regardless of whether
/// the transaction committed; callers must drop any held batch and authority.
#[derive(Default)]
pub struct Records {
    loaded: bool,
    rows: BTreeMap<String, Entry>,
}

impl Records {
    pub fn load(&mut self, store: &Store) -> Result<(), RecordError> {
        if self.loaded {
            return Ok(());
        }
        self.rows = store
            .read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT CAST(key AS BLOB),
                            CASE WHEN typeof(value) = 'text' AND length(CAST(value AS BLOB)) <= ?3
                                 THEN CAST(value AS BLOB) END
                     FROM meta WHERE key >= ?1 AND key < ?2",
                )?;
                let mut rows = stmt.query(params![KEY_PREFIX, KEY_END, MAX_RECORD_BYTES as i64])?;
                let mut loaded = BTreeMap::new();
                while let Some(row) = rows.next()? {
                    let key: Vec<u8> = row.get(0)?;
                    // A key without a valid assignment ID cannot name any row
                    // in a valid snapshot. Leave it untouched without exposing it.
                    if let Some(id) = std::str::from_utf8(&key)
                        .ok()
                        .and_then(|key| key.strip_prefix(KEY_PREFIX))
                        .filter(|id| valid_id(id))
                    {
                        loaded.insert(id.to_owned(), Entry::decode(id, row.get(1)?));
                    }
                }
                Ok(loaded)
            })
            .map_err(|_| RecordError::StoreUnavailable)?;
        self.loaded = true;
        Ok(())
    }

    pub fn assignment_ids(&self) -> impl Iterator<Item = &str> {
        self.rows.keys().map(String::as_str)
    }

    pub fn row(&self, assignment_id: &str) -> CachedRow<'_> {
        if !self.loaded {
            return CachedRow::NotLoaded;
        }
        match self.rows.get(assignment_id) {
            Some(Entry::Ready(record)) => CachedRow::Ready(record),
            Some(Entry::Malformed) => CachedRow::Malformed,
            Some(Entry::NeedsReload) => CachedRow::NeedsReload,
            None => CachedRow::Missing,
        }
    }

    /// Only ambiguous writes need a reload. Unavailable reads leave the entry
    /// suspended so the caller can retry with the assignment's backoff.
    pub fn reload(
        &mut self,
        store: &Store,
        assignment_id: &str,
    ) -> Result<CachedRow<'_>, RecordError> {
        if matches!(self.row(assignment_id), CachedRow::NeedsReload) {
            let key = format!("{KEY_PREFIX}{assignment_id}");
            let entry = store
                .read(|conn| {
                    let value = conn
                        .query_row(
                            "SELECT CASE WHEN typeof(value) = 'text' AND length(CAST(value AS BLOB)) <= ?2
                                         THEN CAST(value AS BLOB) END
                             FROM meta WHERE key = ?1",
                            params![key, MAX_RECORD_BYTES as i64],
                            |row| row.get::<_, Option<Vec<u8>>>(0),
                        )
                        .optional()?;
                    Ok(value.map(|value| Entry::decode(assignment_id, value)))
                })
                .map_err(|_| RecordError::StoreUnavailable)?;
            match entry {
                Some(entry) => self.rows.insert(assignment_id.to_owned(), entry),
                None => self.rows.remove(assignment_id),
            };
        }
        Ok(self.row(assignment_id))
    }

    pub fn commit(
        &mut self,
        store: &Store,
        mut record: Record,
        now_ms: i64,
    ) -> Result<(), RecordError> {
        let id = record.identity.assignment_id.as_str();
        if !record.valid(id) {
            return Err(RecordError::InvalidRecord);
        }
        if matches!(record.state, RowState::Absent {}) {
            prune_debits(&mut record.debits, now_ms);
        }
        match self.row(id) {
            CachedRow::Ready(saved) if saved == &record => return Ok(()),
            CachedRow::Ready(_) | CachedRow::Missing => (),
            _ => return Err(RecordError::RowNotWritable),
        }
        let value = serde_json::to_string(&record).map_err(|_| RecordError::InvalidRecord)?;
        if value.len() > MAX_RECORD_BYTES {
            return Err(RecordError::InvalidRecord);
        }
        let key = format!("{KEY_PREFIX}{id}");
        let result = store.write(|tx| {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![key, value],
            )?;
            Ok(())
        });
        let id = id.to_owned();
        self.finish_write(id, Some(Entry::Ready(Box::new(record))), result)
    }

    /// Delete only an absent marker whose rate debits have all expired.
    pub fn delete_absent(
        &mut self,
        store: &Store,
        id: &str,
        now_ms: i64,
    ) -> Result<(), RecordError> {
        match self.row(id) {
            CachedRow::Missing => return Ok(()),
            CachedRow::Ready(record) if matches!(record.state, RowState::Absent {}) => {
                let mut debits = record.debits.clone();
                prune_debits(&mut debits, now_ms);
                if !debits.is_empty() {
                    return Err(RecordError::RowNotWritable);
                }
            }
            _ => return Err(RecordError::RowNotWritable),
        }
        let key = format!("{KEY_PREFIX}{id}");
        let result = store.write(|tx| {
            tx.execute("DELETE FROM meta WHERE key = ?1", [key])?;
            Ok(())
        });
        self.finish_write(id.to_owned(), None, result)
    }

    fn finish_write(
        &mut self,
        id: String,
        entry: Option<Entry>,
        result: crate::Result<()>,
    ) -> Result<(), RecordError> {
        if result.is_err() {
            self.rows.insert(id, Entry::NeedsReload);
            return Err(RecordError::StoreUnavailable);
        }
        match entry {
            Some(entry) => self.rows.insert(id, entry),
            None => self.rows.remove(&id),
        };
        Ok(())
    }
}

#[cfg(test)]
#[path = "record_tests.rs"]
mod tests;
