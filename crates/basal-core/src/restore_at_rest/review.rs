//! Read-only projection of verified restore evidence for a held store.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use serde_json::{Value, json};

use super::{Reminder, ReminderOutcome, Summary};
use crate::{CoreError, Result};

pub(crate) mod candidates;
#[cfg(test)]
pub(super) mod cause_tests;
mod checks;
mod composition;
mod custom;
mod digest;
pub(crate) mod findings;
mod own_keys;
mod reason;
mod residence;
mod watches;

use reason::Reason;

pub use candidates::{Kind, Owner};
pub(super) use composition::recompute_with_evidence;
#[cfg(test)]
pub(crate) use composition::tests::{cleared, confirm_fixture_key};
#[cfg(test)]
pub(super) use composition::tests::{findings_with_permission, own_payload};
pub use composition::{
    Advancement, CandidateDescriptor, CatalogEpoch, Recompute, Snapshot, SnapshotRead,
    read_snapshot, read_store, recompute,
};
pub use findings::{Finding, Join, Permission, Rejection, Replacement};
pub use own_keys::OwnKeyCache;
pub use residence::Checks;

const MAX_PAGE_ROWS: usize = 100;
const MAX_PAGE_BYTES: usize = 64 * 1024;

/// A held flow's identity and eligibility in the caller's local snapshot.
#[derive(Clone, Copy)]
pub struct Evidence {
    pub identity_digest: [u8; 32],
    pub eligible: bool,
}

impl fmt::Debug for Evidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Evidence").finish_non_exhaustive()
    }
}

/// A snapshot of the exact set that would resume and of the missed occurrences.
pub struct Review {
    run: String,
    review_id: String,
    held_flow_ids: BTreeSet<String>,
    would_resume: BTreeSet<String>,
    extra_facts: Option<Box<ExtraFacts>>,
    pub(super) catalog_pins: BTreeMap<String, (Kind, super::catalog::PackageIdentity)>,
    reasons: HashMap<String, Reason>,
    missed: Vec<Reminder>,
}

#[derive(Default)]
struct ExtraFacts {
    confirmed_keys: BTreeSet<String>,
    unknown_times: BTreeSet<String>,
}

impl fmt::Debug for Review {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Review").finish_non_exhaustive()
    }
}

/// A refused page contains no restore or reminder data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageError {
    Stale,
    InvalidOffset,
    EnvelopeTooLarge,
    RowTooLarge,
}

impl fmt::Display for PageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Stale => "stale restore review",
            Self::InvalidOffset => "invalid restore review page offset",
            Self::EnvelopeTooLarge => "restore review page header exceeds the byte limit",
            Self::RowTooLarge => "a restore review reminder cannot fit on a page",
        })
    }
}

impl std::error::Error for PageError {}

impl Review {
    pub(super) fn is_held(&self, flow_id: &str) -> bool {
        self.held_flow_ids.contains(flow_id)
    }

    /// Whether the copied installation's keys were confirmed, independently
    /// of whether the automation can resume.
    pub fn key_confirmed(&self, flow_id: &str) -> bool {
        self.extra_facts
            .as_ref()
            .is_some_and(|facts| facts.confirmed_keys.contains(flow_id))
    }

    #[cfg(test)]
    pub(super) fn new(
        summary: &Summary,
        now_ms: i64,
        evidence: &BTreeMap<String, Evidence>,
    ) -> Result<Self> {
        Self::new_with_veto(summary, now_ms, evidence, false)
    }

    /// Project the held set with the replacement decision from the same snapshot.
    /// The clock affects when occurrences become due but is not itself part of
    /// the revision.
    fn new_with_veto(
        summary: &Summary,
        now_ms: i64,
        evidence: &BTreeMap<String, Evidence>,
        replacement_veto: bool,
    ) -> Result<Self> {
        let held_flow_ids: BTreeSet<_> = summary.held_flow_ids.iter().cloned().collect();
        if summary.run_id.is_empty()
            || held_flow_ids.contains("")
            || held_flow_ids.len() != summary.held_flow_ids.len()
        {
            return Err(CoreError::Corrupt(
                "invalid restore review identifiers".into(),
            ));
        }
        if !held_flow_ids.iter().eq(evidence.keys()) {
            return Err(CoreError::Invalid(
                "restore review evidence does not match the held flows".into(),
            ));
        }

        // The summary's serialized fields and ordered collections bind even
        // evidence that is not shown in the projection.
        let serialized = serde_json::to_vec(summary)
            .map_err(|_| CoreError::Corrupt("cannot encode restore review summary".into()))?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"basal-restore-review-v1\0");
        frame(&mut hash, &serialized);
        hash.update(&(evidence.len() as u64).to_le_bytes());
        let mut would_resume = BTreeSet::new();
        let mut reasons = HashMap::new();
        for (flow_id, flow) in evidence {
            frame(&mut hash, flow_id.as_bytes());
            hash.update(&flow.identity_digest);
            let eligible = flow.eligible && !replacement_veto;
            hash.update(&[u8::from(eligible)]);
            if eligible {
                would_resume.insert(flow_id.clone());
            } else {
                reasons.insert(flow_id.clone(), Reason::NotVerified);
            }
        }

        let cutoff = now_ms.max(summary.restored_at_ms);
        let mut occurrences = BTreeSet::new();
        let mut missed = Vec::new();
        hash.update(&(summary.reminders.len() as u64).to_le_bytes());
        for reminder in &summary.reminders {
            if reminder.flow_id.is_empty()
                || reminder.trigger_id.is_empty()
                || !occurrences.insert((&reminder.flow_id, &reminder.trigger_id))
            {
                return Err(CoreError::Corrupt(
                    "invalid restore review occurrences".into(),
                ));
            }
            let outcome = match reminder.outcome {
                ReminderOutcome::Upcoming if reminder.due_ms <= cutoff => {
                    ReminderOutcome::NotStarted
                }
                saved => saved,
            };
            // Each byte refers to the same occurrence position in the hashed summary.
            hash.update(&[match outcome {
                ReminderOutcome::Upcoming => 0,
                ReminderOutcome::NotStarted => 1,
                ReminderOutcome::StartedUnknown => 2,
            }]);
            if outcome != ReminderOutcome::Upcoming {
                if would_resume.remove(&reminder.flow_id) {
                    reasons.insert(reminder.flow_id.clone(), Reason::ReminderMissed);
                } else if let Some(reason) = reasons.get_mut(&reminder.flow_id) {
                    *reason = Reason::ReminderMissed;
                }
                missed.push(Reminder {
                    outcome,
                    ..reminder.clone()
                });
            }
        }
        missed.sort_unstable_by(|a, b| {
            (a.due_ms, &a.flow_id, &a.trigger_id).cmp(&(b.due_ms, &b.flow_id, &b.trigger_id))
        });
        // A veto must invalidate the old review even when no flow's eligibility changes.
        if replacement_veto {
            frame(&mut hash, b"replacement-veto");
        }

        Ok(Self {
            run: summary.run_id.clone(),
            review_id: hash.finalize().to_hex().to_string(),
            held_flow_ids,
            would_resume,
            extra_facts: None,
            catalog_pins: BTreeMap::new(),
            reasons,
            missed,
        })
    }

    pub fn review_id(&self) -> &str {
        &self.review_id
    }

    /// The held flows that would resume if this exact review were approved.
    pub fn would_resume(&self) -> &BTreeSet<String> {
        &self.would_resume
    }

    /// The saved data cannot establish when this automation would run or end.
    pub fn timing_unknown(&self, flow_id: &str) -> bool {
        self.extra_facts
            .as_ref()
            .is_some_and(|facts| facts.unknown_times.contains(flow_id))
    }

    pub fn status(&self) -> Value {
        json!({
            "restore": {
                "run": self.run,
                "review_id": self.review_id,
                "count": self.would_resume.len(),
                "missed": self.missed.len(),
            },
        })
    }

    /// Fetch a page for this exact run and review. For an empty review the
    /// only valid offset is zero; otherwise the offset must name an occurrence.
    pub fn page(
        &self,
        run: &str,
        review_id: &str,
        offset: usize,
    ) -> std::result::Result<Value, PageError> {
        if run != self.run || review_id != self.review_id {
            return Err(PageError::Stale);
        }
        if offset >= self.missed.len().max(1) {
            return Err(PageError::InvalidOffset);
        }

        let mut answer = self.status();
        answer["reminders"] = json!([]);
        answer["next_offset"] = Value::Null;
        let empty_bytes = answer.to_string().len();
        if empty_bytes > MAX_PAGE_BYTES {
            return Err(PageError::EnvelopeTooLarge);
        }

        // Use the compact JSON size, including string escaping, array commas
        // and the actual cursor value (whose width can change with each row).
        let mut bytes = empty_bytes - "null".len();
        let mut rows = Vec::new();
        let mut next_offset = Value::Null;
        for (index, reminder) in self
            .missed
            .iter()
            .enumerate()
            .skip(offset)
            .take(MAX_PAGE_ROWS)
        {
            let row = reminder_row(reminder);
            let addition = row.to_string().len() + usize::from(!rows.is_empty());
            let next = if index + 1 == self.missed.len() {
                Value::Null
            } else {
                json!(index + 1)
            };
            if bytes + addition + next.to_string().len() > MAX_PAGE_BYTES {
                if rows.is_empty() {
                    return Err(PageError::RowTooLarge);
                }
                break;
            }
            bytes += addition;
            rows.push(row);
            next_offset = next;
        }
        answer["reminders"] = Value::Array(rows);
        answer["next_offset"] = next_offset;
        Ok(answer)
    }

    /// The decision and, if it stays off, the cause for a held flow.
    pub fn row(&self, flow_id: &str) -> Option<Value> {
        self.held_flow_ids.contains(flow_id).then(|| {
            let row = json!({
                "run": self.run,
                "review_id": self.review_id,
                "would_resume": self.would_resume.contains(flow_id),
            });
            match self.reasons.get(flow_id) {
                Some(reason) => reason.add_to_row(row),
                None => row,
            }
        })
    }
}

fn reminder_row(reminder: &Reminder) -> Value {
    let mut row = json!({
        "flow_id": reminder.flow_id,
        "at_ms": reminder.due_ms,
        "outcome": reminder.outcome,
    });
    if let Some(agent_id) = &reminder.agent_id {
        row["agent_id"] = json!(agent_id);
    }
    if let Some(note) = reminder.note.as_deref().filter(|note| !note.is_empty()) {
        let mut params = json!({"note": note});
        if let Some(title) = crate::display::instance_title("remind-at", &params) {
            row["title"] = json!(title);
        }
        row["note"] = params["note"].take();
    }
    row
}

fn frame(hash: &mut blake3::Hasher, bytes: &[u8]) {
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}
