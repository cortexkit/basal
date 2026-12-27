//! Stores the review cutoff and template ends captured during offline restore.

use std::{collections::BTreeSet, fmt};

use rusqlite::{Connection, OptionalExtension, Transaction, types::ValueRef};
use serde::{Deserialize, Serialize};

use super::{ReminderOutcome, Summary, binding};
use crate::{CoreError, Result, templates};

// The snapshot read and advancement have no production callers yet.
#[cfg(test)]
pub(super) mod advance;
#[cfg(test)]
pub(super) mod read;
#[cfg(test)]
mod tests;

const KEY: &str = "restore.review_watermark";
const VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Watermark {
    version: u32,
    run_id: String,
    summary_digest: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    cutoff: Option<i64>,
    end_facts: Vec<EndFact>,
    checksum: String,
}

impl fmt::Debug for Watermark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watermark").finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EndFact {
    pub(super) flow_id: String,
    pub(super) incarnation: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(super) end_ms: Option<i64>,
}

impl fmt::Debug for EndFact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndFact").finish_non_exhaustive()
    }
}

impl Watermark {
    /// `summary_digest` is the digest of the exact stored summary text.
    pub(super) fn new(
        summary: &Summary,
        summary_digest: &str,
        mut end_facts: Vec<EndFact>,
        cutoff: Option<i64>,
    ) -> Result<Self> {
        end_facts.sort_unstable_by(|a, b| a.flow_id.cmp(&b.flow_id));
        let mut record = Self {
            version: VERSION,
            run_id: summary.run_id.clone(),
            summary_digest: summary_digest.into(),
            cutoff,
            end_facts,
            checksum: String::new(),
        };
        record.check_boundaries(summary)?;
        record.checksum = record.checksum()?;
        Ok(record)
    }

    /// Reads the record against the held summary in the same SQLite snapshot.
    pub(super) fn load_held(
        conn: &Connection,
        summary: &Summary,
        summary_digest: &str,
    ) -> Result<Self> {
        // SQLite's TEXT affinity still permits blobs; they are corrupt evidence.
        let text = conn
            .query_row("SELECT value FROM meta WHERE key=?1", [KEY], |row| {
                Ok(match row.get_ref(0)? {
                    ValueRef::Text(text) => String::from_utf8(text.to_owned()).ok(),
                    _ => None,
                })
            })
            .optional()?
            .ok_or_else(|| corrupt("missing record"))?
            .ok_or_else(|| corrupt("expected JSON text"))?;
        let record: Self = binding::decode(KEY, &text)?;
        if record.version != VERSION {
            return Err(corrupt("unknown version"));
        }
        if record.checksum != record.checksum()? {
            return Err(corrupt("checksum does not match"));
        }
        if record.run_id != summary.run_id || record.summary_digest != summary_digest {
            return Err(corrupt("does not match the restore hold binding"));
        }
        record.check_boundaries(summary)?;
        Ok(record)
    }

    pub(super) fn save(&self, tx: &Transaction<'_>) -> Result<()> {
        binding::save_meta(tx, KEY, &binding::encode(KEY, self)?)
    }

    #[cfg(test)]
    pub(super) fn summary_digest(&self) -> &str {
        &self.summary_digest
    }

    pub(super) fn end_facts(&self) -> &[EndFact] {
        &self.end_facts
    }

    pub(super) fn effective_cutoff(&self, summary: &Summary) -> i64 {
        self.cutoff
            .unwrap_or(summary.restored_at_ms)
            .max(summary.restored_at_ms)
    }

    #[cfg(test)]
    pub(super) fn latest_crossing(&self, summary: &Summary, observed_at_ms: i64) -> Option<i64> {
        self.uncrossed_boundaries(summary)
            .filter(|&boundary| boundary <= observed_at_ms)
            .max()
    }

    #[cfg(test)]
    pub(super) fn next_boundary(&self, summary: &Summary) -> Option<i64> {
        self.uncrossed_boundaries(summary).min()
    }

    #[cfg(test)]
    fn uncrossed_boundaries(&self, summary: &Summary) -> impl Iterator<Item = i64> {
        let cutoff = self.effective_cutoff(summary);
        self.boundaries(summary).filter(move |&ms| ms > cutoff)
    }

    fn boundaries(&self, summary: &Summary) -> impl Iterator<Item = i64> {
        summary
            .reminders
            .iter()
            .filter(|reminder| reminder.outcome == ReminderOutcome::Upcoming)
            .map(|reminder| reminder.due_ms)
            .chain(self.end_facts.iter().filter_map(|fact| fact.end_ms))
    }

    fn check_boundaries(&self, summary: &Summary) -> Result<()> {
        let held: BTreeSet<_> = summary.held_flow_ids.iter().map(String::as_str).collect();
        if self
            .end_facts
            .windows(2)
            .any(|pair| pair[0].flow_id >= pair[1].flow_id)
            || self
                .end_facts
                .iter()
                .any(|fact| !held.contains(fact.flow_id.as_str()) || fact.end_ms == Some(i64::MAX))
        {
            return Err(corrupt("invalid bound instance ends"));
        }
        if self
            .cutoff
            .is_some_and(|cutoff| !self.boundaries(summary).any(|ms| ms == cutoff))
        {
            return Err(corrupt("cutoff does not match a review boundary"));
        }
        Ok(())
    }

    fn checksum(&self) -> Result<String> {
        let body = binding::encode(
            KEY,
            &(
                self.version,
                &self.run_id,
                &self.summary_digest,
                self.cutoff,
                &self.end_facts,
            ),
        )?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"basal.restore.review_watermark.v1\0");
        hash.update(body.as_bytes());
        Ok(hash.finalize().to_hex().to_string())
    }
}

/// Capture only the supplied held ids, omitting ids with no template instance.
pub(super) fn capture_end_facts(
    conn: &Connection,
    held_flow_ids: &[String],
) -> Result<Vec<EndFact>> {
    let mut statement = conn
        .prepare_cached("SELECT incarnation,expires_at FROM template_instances WHERE flow_id=?1")?;
    let ids: BTreeSet<_> = held_flow_ids.iter().collect();
    let mut facts = Vec::new();
    for flow_id in ids {
        if let Some(fact) = statement
            .query_row([flow_id], |row| {
                Ok(EndFact {
                    flow_id: flow_id.clone(),
                    incarnation: row.get(0)?,
                    end_ms: templates::instance_deadline(row.get(1)?),
                })
            })
            .optional()?
        {
            facts.push(fact);
        }
    }
    Ok(facts)
}

fn corrupt(reason: &str) -> CoreError {
    CoreError::Corrupt(format!("{KEY}: {reason}"))
}
