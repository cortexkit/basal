//! Stores the review cutoff and template ends captured during offline restore.

use std::{collections::BTreeSet, fmt};

use rusqlite::{Connection, OptionalExtension, Transaction, types::ValueRef};
use serde::{Deserialize, Serialize};

use super::{Reminder, ReminderOutcome, Summary, binding};
use crate::{CoreError, Result, templates};

pub(super) mod advance;
pub(super) mod read;
#[cfg(test)]
mod tests;

const KEY: &str = "restore.review_watermark";
const VERSION: u32 = 1;

/// A pending occurrence may have been called missed solely because the
/// placement clock was ahead. A run that had started is never retried here.
pub(super) fn reminder_outcome(
    reminder: &Reminder,
    summary: &Summary,
    cutoff: i64,
) -> ReminderOutcome {
    match reminder.outcome {
        ReminderOutcome::StartedUnknown => ReminderOutcome::StartedUnknown,
        _ if reminder.due_ms <= cutoff => ReminderOutcome::NotStarted,
        ReminderOutcome::NotStarted if cutoff >= summary.restored_at_ms => {
            ReminderOutcome::NotStarted
        }
        _ => ReminderOutcome::Upcoming,
    }
}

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

    pub(super) fn latest_crossing(&self, summary: &Summary, observed_at_ms: i64) -> Option<i64> {
        self.uncrossed_boundaries(summary, self.review_cutoff(summary, observed_at_ms))
            .filter(|&boundary| boundary <= observed_at_ms)
            .max()
    }

    pub(super) fn review_cutoff(&self, summary: &Summary, now: i64) -> i64 {
        if summary.restored_at_ms > now {
            // The placement clock was ahead. A boundary witnessed by the
            // review still counts, but the wrong placement time does not.
            self.cutoff.unwrap_or(i64::MIN)
        } else {
            self.effective_cutoff(summary)
        }
    }

    pub(super) fn next_review_boundary(&self, summary: &Summary, cutoff: i64) -> Option<i64> {
        self.uncrossed_boundaries(summary, cutoff).min()
    }

    #[cfg(test)]
    pub(super) fn next_boundary(&self, summary: &Summary) -> Option<i64> {
        self.next_review_boundary(summary, self.effective_cutoff(summary))
    }

    fn uncrossed_boundaries(&self, summary: &Summary, cutoff: i64) -> impl Iterator<Item = i64> {
        summary
            .reminders
            .iter()
            .filter(move |r| reminder_outcome(r, summary, cutoff) == ReminderOutcome::Upcoming)
            .map(|r| r.due_ms)
            .chain(
                self.end_facts
                    .iter()
                    .filter_map(|fact| fact.end_ms)
                    .filter(move |&end| end > cutoff),
            )
    }

    fn boundaries(&self, summary: &Summary) -> impl Iterator<Item = i64> {
        summary
            .reminders
            .iter()
            .filter(|reminder| match reminder.outcome {
                ReminderOutcome::Upcoming => true,
                ReminderOutcome::NotStarted => reminder.due_ms <= summary.restored_at_ms,
                ReminderOutcome::StartedUnknown => false,
            })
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
