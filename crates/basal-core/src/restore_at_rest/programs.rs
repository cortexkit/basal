use std::fmt;

use rusqlite::{Connection, Transaction};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer},
};

use super::{Summary, binding, positions};
use crate::{CoreError, Result};

pub(super) mod release;

pub(super) const KEY: &str = "restore.program_exclusions";
const VERSION: u32 = 1;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProgramExclusions {
    version: u32,
    pub(super) run_id: String,
    disposition: Disposition,
    restored_programs_count: u64,
    restored_programs_digest: String,
    pub(crate) codemode_late_results: u64,
    checksum: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Disposition {
    Held {
        identity: LocalIdentity,
    },
    Released {
        store_id: String,
        #[serde(deserialize_with = "decode_result")]
        result: ReleaseResult,
    },
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ReleaseResult {
    NoReviewNeeded {
        // Older releases stored this variant without a pending list. Keep the
        // same encoding when empty so their stored checksums still match.
        #[serde(
            default,
            deserialize_with = "decode_pending",
            skip_serializing_if = "Vec::is_empty"
        )]
        pending: Vec<PendingCause>,
    },
    Reviewed {
        review_id: String,
        #[serde(deserialize_with = "decode_choice")]
        choice: ReleaseChoice,
        #[serde(deserialize_with = "decode_pending")]
        pending: Vec<PendingCause>,
    },
}

impl fmt::Debug for ReleaseResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReleaseResult").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReleaseChoice {
    SwitchBackOn,
    KeepAllOff,
}

// Match the cause codes in Summary::todo, in lexicographic order.
#[derive(Clone, Copy, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) enum PendingCause {
    #[serde(rename = "restore_automations_paused")]
    AutomationsPaused,
    #[serde(rename = "restore_reminders_due")]
    RemindersDue,
    #[serde(rename = "restore_reminders_unfinished")]
    RemindersUnfinished,
}

fn decode_result<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<ReleaseResult, D::Error> {
    struct ResultObject;

    impl<'de> Visitor<'de> for ResultObject {
        type Value = ReleaseResult;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a release result object")
        }

        fn visit_map<A: MapAccess<'de>>(
            self,
            map: A,
        ) -> std::result::Result<ReleaseResult, A::Error> {
            ReleaseResult::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(ResultObject)
}

// Serde's enum decoder can also accept single-key objects. Only strings are
// valid for a stored choice or pending cause code.
fn decode_choice<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<ReleaseChoice, D::Error> {
    ReleaseChoice::deserialize(String::deserialize(deserializer)?.into_deserializer())
}

fn decode_pending<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<PendingCause>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .into_iter()
        .map(|code| PendingCause::deserialize(code.into_deserializer()))
        .collect()
}

impl ReleaseResult {
    fn validate(&self) -> Result<()> {
        if let Self::Reviewed { review_id, .. } = self
            && (review_id.len() != 64
                || !review_id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')))
        {
            return Err(record_error("invalid released review id"));
        }
        if self.pending().windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(record_error("invalid released pending causes"));
        }
        Ok(())
    }

    fn pending(&self) -> &[PendingCause] {
        match self {
            Self::NoReviewNeeded { pending } | Self::Reviewed { pending, .. } => pending,
        }
    }

    fn pending_mut(&mut self) -> &mut Vec<PendingCause> {
        match self {
            Self::NoReviewNeeded { pending } | Self::Reviewed { pending, .. } => pending,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum LocalIdentity {
    Pending {},
    Initialized { store_id: String },
}

impl ProgramExclusions {
    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(super) fn released_store_id(&self) -> Option<&str> {
        match &self.disposition {
            Disposition::Released { store_id, .. } => Some(store_id),
            Disposition::Held { .. } => None,
        }
    }

    pub(super) fn load(conn: &Connection) -> Result<Option<Self>> {
        let Some(text) = binding::meta(conn, KEY)? else {
            return Ok(None);
        };
        let record: Self = binding::decode(KEY, &text)?;
        if record.version != VERSION {
            return Err(record_error("unknown version"));
        }
        if record.checksum != record.checksum()? {
            return Err(record_error("checksum does not match"));
        }
        Ok(Some(record))
    }

    pub(super) fn save_held(
        tx: &Transaction<'_>,
        summary: &Summary,
        store_id: Option<&str>,
    ) -> Result<()> {
        Self {
            version: VERSION,
            run_id: summary.run_id.clone(),
            disposition: Self::held(store_id),
            restored_programs_count: summary.restored_programs_count,
            restored_programs_digest: summary.restored_programs_digest.clone(),
            codemode_late_results: summary.old_rows_through.codemode_late_results,
            checksum: String::new(),
        }
        .save(tx)
    }

    pub(super) fn check_held(&self, summary: &Summary, store_id: Option<&str>) -> Result<()> {
        if self.disposition != Self::held(store_id)
            || self.run_id != summary.run_id
            || self.restored_programs_count != summary.restored_programs_count
            || self.restored_programs_digest != summary.restored_programs_digest
            || self.codemode_late_results != summary.old_rows_through.codemode_late_results
        {
            return Err(record_error("does not match the restore hold binding"));
        }
        Ok(())
    }

    pub(super) fn check_released(&self, conn: &Connection) -> Result<()> {
        let Disposition::Released { store_id, result } = &self.disposition else {
            return Err(CoreError::Corrupt(format!(
                "restored_programs exists without {}: {KEY} is held",
                super::MARKER_KEY
            )));
        };
        if self.run_id.is_empty() {
            return Err(record_error("missing restore run id"));
        }
        if store_id.len() != 16
            || !store_id
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            || binding::meta(conn, "store_id")?.as_ref() != Some(store_id)
        {
            return Err(record_error("does not match the stored store_id"));
        }
        result.validate()?;
        check_fingerprint(
            conn,
            self.restored_programs_count,
            &self.restored_programs_digest,
            KEY,
        )?;
        positions::check_late_floor(conn, self.codemode_late_results)
    }

    fn held(store_id: Option<&str>) -> Disposition {
        Disposition::Held {
            identity: match store_id {
                None => LocalIdentity::Pending {},
                Some(id) => LocalIdentity::Initialized {
                    store_id: id.into(),
                },
            },
        }
    }

    fn save(mut self, tx: &Transaction<'_>) -> Result<()> {
        self.checksum = self.checksum()?;
        binding::save_meta(tx, KEY, &binding::encode(KEY, &self)?)
    }

    pub(super) fn checksum(&self) -> Result<String> {
        // Check the whole record for accidental damage, including a changed
        // floor or disposition that would still be valid in isolation.
        let body = binding::encode(
            KEY,
            &(
                self.version,
                &self.run_id,
                &self.disposition,
                self.restored_programs_count,
                &self.restored_programs_digest,
                self.codemode_late_results,
            ),
        )?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"basal.restore.program_exclusions.v1\0");
        hash.update(body.as_bytes());
        Ok(hash.finalize().to_hex().to_string())
    }
}

pub(super) fn exclude_programs(tx: &Transaction<'_>) -> Result<(u64, String)> {
    tx.execute_batch(
        "INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_runs;
         INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_tool_calls;
         INSERT OR IGNORE INTO restored_programs SELECT run_id FROM codemode_scopes;",
    )?;
    fingerprint(tx)
}

pub(super) fn check_fingerprint(
    conn: &Connection,
    expected_count: u64,
    expected_digest: &str,
    key: &str,
) -> Result<()> {
    let (count, digest) = fingerprint(conn)?;
    if count != expected_count || digest != expected_digest {
        return Err(CoreError::Corrupt(format!(
            "restored_programs does not match {key}"
        )));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    pub(super) static FINGERPRINT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn fingerprint(conn: &Connection) -> Result<(u64, String)> {
    #[cfg(test)]
    FINGERPRINT_READS.set(FINGERPRINT_READS.get() + 1);
    let mut statement = conn.prepare("SELECT run_id FROM restored_programs ORDER BY run_id")?;
    let mut ids = statement.query([])?;
    let mut hash = blake3::Hasher::new();
    let mut count = 0;
    while let Some(row) = ids.next()? {
        let id: String = row.get(0)?;
        // Frame each UTF-8 id so different boundaries cannot hash to the same input.
        hash.update(&(id.len() as u64).to_le_bytes());
        hash.update(id.as_bytes());
        count += 1;
    }
    Ok((count, hash.finalize().to_hex().to_string()))
}

fn record_error(message: &str) -> CoreError {
    CoreError::Corrupt(format!("{KEY}: {message}"))
}
