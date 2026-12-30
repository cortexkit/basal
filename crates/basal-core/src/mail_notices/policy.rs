use serde::{Deserialize, Serialize};

use super::types::{
    AssignmentIdentity, BatchTuple, FUTURE_TOLERANCE_MS, SubmitRequest, ValidationError, valid_time,
};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const SOURCE_VALIDITY_MS: i64 = 30 * DAY_MS;
const RECEIPT_VALIDITY_MS: i64 = 90 * DAY_MS;
const FIRST_BACKOFF_MS: i64 = 5 * 1000;
const MAX_BACKOFF_MS: i64 = 5 * 60 * 1000;

pub const NOTICE_INTERVAL_MS: i64 = 30 * 60 * 1000;
pub const MAX_DEBITS: usize = 20;

pub fn batch_id(identity: &AssignmentIdentity, tuple: BatchTuple<'_>) -> String {
    framed_hash(
        b"basal/mail-notice/batch/v1\0",
        [
            identity.source.as_str(),
            &identity.computer_id,
            &identity.assignment_id,
            &tuple.revision.to_string(),
            tuple.position,
            tuple.batch_ref,
        ],
    )
}

pub fn submit_fingerprint(request: &SubmitRequest<'_>) -> String {
    let assignment = request.assignment();
    framed_hash(
        b"basal/mail-notice/submit/v1\0",
        [
            request.batch_id(),
            &assignment.identity.assignment_id,
            &assignment.revision.to_string(),
            assignment.identity.source.as_str(),
            &assignment.address,
            &request.count().to_string(),
            &request.checked_at_ms().to_string(),
            request.reference(),
        ],
    )
}

fn framed_hash<const N: usize>(domain: &[u8], fields: [&str; N]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(domain);
    for field in fields {
        hasher.update(&(field.len() as u64).to_be_bytes());
        hasher.update(field.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Debit {
    pub batch_id: String,
    pub accepted_at_ms: i64,
}

fn unexpired(debit: &Debit, now_ms: i64) -> bool {
    now_ms < debit.accepted_at_ms.saturating_add(DAY_MS)
}

pub fn prune_debits(debits: &mut Vec<Debit>, now_ms: i64) {
    debits.retain(|debit| unexpired(debit, now_ms));
}

/// Insert the inbox's original acceptance time. The durable tuple's acceptance
/// marker, not the rate window, tracks acceptance once a debit has expired.
pub fn record_acceptance(
    debits: &mut Vec<Debit>,
    batch_id: &str,
    accepted_at_ms: i64,
    now_ms: i64,
) -> Result<(), ValidationError> {
    if !valid_time(accepted_at_ms, now_ms) {
        return Err(ValidationError::InvalidTime);
    }
    let duplicate = debits.iter().any(|debit| debit.batch_id == batch_id);
    prune_debits(debits, now_ms);
    if !duplicate && now_ms < accepted_at_ms.saturating_add(DAY_MS) {
        debits.push(Debit {
            batch_id: batch_id.to_owned(),
            accepted_at_ms,
        });
        if debits.len() > MAX_DEBITS {
            debits.sort_by_key(|debit| debit.accepted_at_ms);
            debits.drain(..debits.len() - MAX_DEBITS);
        }
    }
    Ok(())
}

/// Return `now_ms` when eligible, otherwise when to reconsider eligibility.
/// Stored debits are left untouched, including after a clock rollback.
pub fn eligible_at_ms(debits: &[Debit], now_ms: i64) -> i64 {
    let mut newest = None;
    let mut oldest = i64::MAX;
    let mut active = 0;
    for debit in debits.iter().filter(|debit| unexpired(debit, now_ms)) {
        let time = debit.accepted_at_ms;
        newest = Some(newest.map_or(time, |latest: i64| latest.max(time)));
        oldest = oldest.min(time);
        active += 1;
    }
    let Some(newest) = newest else { return now_ms };
    let mut due = newest.saturating_add(NOTICE_INTERVAL_MS);
    if active >= MAX_DEBITS {
        due = due.max(oldest.saturating_add(DAY_MS));
    }
    if now_ms < newest {
        due.min(now_ms.saturating_add(NOTICE_INTERVAL_MS))
    } else {
        now_ms.max(due)
    }
}

/// An in-memory deadline for a fixed interval. If the clock moves back, cap
/// the remaining wait rather than retaining a deadline far in the future.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline {
    at_ms: i64,
    interval_ms: i64,
}

impl Deadline {
    pub fn after(now_ms: i64, interval_ms: i64) -> Self {
        Self {
            at_ms: now_ms.saturating_add(interval_ms),
            interval_ms,
        }
    }

    pub fn due_at_ms(&mut self, now_ms: i64) -> i64 {
        self.at_ms = self.at_ms.min(now_ms.saturating_add(self.interval_ms));
        self.at_ms
    }
}

/// Use a separate instance for each assignment and for snapshot reads.
#[derive(Debug, Default)]
pub struct Backoff {
    last_delay_ms: i64,
    retry: Option<Deadline>,
}

impl Backoff {
    pub fn back_off(&mut self, now_ms: i64) -> i64 {
        self.last_delay_ms = (2 * self.last_delay_ms).clamp(FIRST_BACKOFF_MS, MAX_BACKOFF_MS);
        let retry = Deadline::after(now_ms, self.last_delay_ms);
        self.retry = Some(retry);
        retry.at_ms
    }

    pub fn retry_at_ms(&mut self, now_ms: i64) -> Option<i64> {
        let at_ms = self.retry.as_mut()?.due_at_ms(now_ms);
        if at_ms <= now_ms {
            self.retry = None;
            None
        } else {
            Some(at_ms)
        }
    }

    /// Reset snapshot escalation after a valid snapshot. Reset assignment
    /// escalation after a commit changes row state, phase, tuple, disposition
    /// or safe position, or after a source query from `Idle` returns a valid
    /// batch or `nothing`.
    /// Progress made by an immediate reconciling call does not shorten a wait.
    pub fn reset_delay(&mut self) {
        self.last_delay_ms = 0;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BatchTime {
    #[serde(rename = "checked_at_ms")]
    CheckedAt(i64),
    /// The source returned only a settlement tuple, not a submit-ready batch.
    #[serde(rename = "first_observed_at_ms")]
    FirstObservedAt(i64),
}

impl BatchTime {
    pub fn origin_ms(self) -> i64 {
        match self {
            Self::CheckedAt(time) | Self::FirstObservedAt(time) => time,
        }
    }

    pub fn proof_expires_at_ms(self) -> i64 {
        let proof_ms = match self {
            Self::CheckedAt(_) => RECEIPT_VALIDITY_MS,
            // The source guarantees the tuple was less than 30 days old when
            // first observed, but its original check time is not known.
            Self::FirstObservedAt(_) => RECEIPT_VALIDITY_MS - SOURCE_VALIDITY_MS,
        };
        self.origin_ms().saturating_add(proof_ms)
    }

    /// Only a timestamp from the original batch establishes its submit window.
    pub fn source_expires_at_ms(self) -> Option<i64> {
        match self {
            Self::CheckedAt(time) => Some(time.saturating_add(SOURCE_VALIDITY_MS)),
            Self::FirstObservedAt(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Age {
    ClockBehind,
    UnderThirtyDays,
    BeforeProofBound,
    AtOrBeyondProofBound,
}

/// Classify age relative to the retained time, without changing it. An
/// observation time classifies proof age but never authorizes a submit.
pub fn age(time: BatchTime, now_ms: i64) -> Age {
    let origin_ms = time.origin_ms();
    if origin_ms > now_ms.saturating_add(FUTURE_TOLERANCE_MS) {
        Age::ClockBehind
    } else if now_ms >= time.proof_expires_at_ms() {
        Age::AtOrBeyondProofBound
    } else if time.source_expires_at_ms().is_some_and(|end| now_ms < end) {
        Age::UnderThirtyDays
    } else {
        Age::BeforeProofBound
    }
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
