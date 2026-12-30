use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

const MAX_UTC_MS: i64 = 253_402_300_799_999;
pub(super) const FUTURE_TOLERANCE_MS: i64 = 5 * 60 * 1000;

/// A refusal reason contains no values from the offending input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidationError {
    InvalidAssignmentId,
    InvalidAgentId,
    InvalidComputerId,
    InvalidModuleId,
    InvalidSource,
    InvalidAddress,
    InvalidRevision,
    InvalidPosition,
    InvalidBatchRef,
    InvalidBatchId,
    InvalidCount,
    InvalidTime,
    NoPositionProgress,
    ReusedBatchRef,
    UnexpectedSettlementRefusal,
    DuplicateAssignment,
    DuplicateAddress,
    WrongComputer,
}

pub fn valid_id(value: &str) -> bool {
    (1..=256).contains(&value.len()) && !value.chars().any(char::is_control)
}

pub fn valid_address(value: &str) -> bool {
    (1..=100).contains(&value.len()) && value.bytes().all(|byte| matches!(byte, b'!'..=b'~'))
}

pub fn valid_opaque(value: &str) -> bool {
    (1..=256).contains(&value.len()) && value.bytes().all(|byte| matches!(byte, b' '..=b'~'))
}

pub fn valid_count(count: u32) -> bool {
    (1..=9999).contains(&count)
}

pub fn valid_utc_ms(time_ms: i64) -> bool {
    (0..=MAX_UTC_MS).contains(&time_ms)
}

pub fn valid_time(time_ms: i64, now_ms: i64) -> bool {
    valid_utc_ms(time_ms) && time_ms <= now_ms.saturating_add(FUTURE_TOLERANCE_MS)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Gmail,
    AppleMail,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gmail => "gmail",
            Self::AppleMail => "apple_mail",
        }
    }
}

impl FromStr for Source {
    type Err = ValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "gmail" => Ok(Self::Gmail),
            "apple_mail" => Ok(Self::AppleMail),
            _ => Err(ValidationError::InvalidSource),
        }
    }
}

/// Ordered numerically and rendered as exact canonical unsigned decimal text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Revision(u64);

impl From<u64> for Revision {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<Revision> for u64 {
    fn from(revision: Revision) -> Self {
        revision.0
    }
}

impl FromStr for Revision {
    type Err = ValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if (value.starts_with('0') && value.len() > 1)
            || !value.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(ValidationError::InvalidRevision);
        }
        value
            .parse::<u64>()
            .map(Self)
            .map_err(|_| ValidationError::InvalidRevision)
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for Revision {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Revision {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(|_| serde::de::Error::custom("invalid mail notice revision"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignmentIdentity {
    pub assignment_id: String,
    pub agent_id: String,
    pub source: Source,
    pub computer_id: String,
    pub module_id: String,
}

impl AssignmentIdentity {
    pub fn validate(&self) -> Result<(), ValidationError> {
        for (value, error) in [
            (&self.assignment_id, ValidationError::InvalidAssignmentId),
            (&self.agent_id, ValidationError::InvalidAgentId),
            (&self.computer_id, ValidationError::InvalidComputerId),
            (&self.module_id, ValidationError::InvalidModuleId),
        ] {
            if !valid_id(value) {
                return Err(error);
            }
        }
        Ok(())
    }
}

/// The address belongs to the in-memory route, not to the durable identity.
#[derive(Clone, PartialEq, Eq)]
pub struct Assignment {
    pub identity: AssignmentIdentity,
    pub revision: Revision,
    pub address: String,
}

impl Assignment {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.identity.validate()?;
        if !valid_address(&self.address) {
            return Err(ValidationError::InvalidAddress);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotVersion {
    pub log_position: u64,
    pub residence_revision: u64,
}

pub struct ActiveSnapshot {
    pub version: SnapshotVersion,
    pub assignments: Vec<Assignment>,
}

impl ActiveSnapshot {
    /// Validate the complete list before using any row or treating one as absent.
    pub fn validate(&self, local_computer_id: &str) -> Result<(), ValidationError> {
        if !valid_id(local_computer_id) {
            return Err(ValidationError::InvalidComputerId);
        }
        let mut assignments = HashSet::new();
        let mut addresses = HashSet::new();
        for row in &self.assignments {
            row.validate()?;
            if row.identity.computer_id != local_computer_id {
                return Err(ValidationError::WrongComputer);
            }
            if !assignments.insert(row.identity.assignment_id.as_str()) {
                return Err(ValidationError::DuplicateAssignment);
            }
            if !addresses.insert(row.address.to_ascii_lowercase()) {
                return Err(ValidationError::DuplicateAddress);
            }
        }
        Ok(())
    }
}

pub enum SnapshotAnswer {
    /// All pages were current and read at the same pair of snapshot counters.
    Current(ActiveSnapshot),
    Stale,
    /// A snapshot field could not be represented as a typed value.
    Invalid(ValidationError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    Accepted,
    Discard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchTuple<'a> {
    pub revision: Revision,
    pub position: &'a str,
    pub batch_ref: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceOperation<'a> {
    Read {
        accepted_position: Option<&'a str>,
        /// A reference from the current revision only.
        discard_batch_ref: Option<&'a str>,
    },
    /// There is no accepted position or ordinary discard on this operation.
    SettlePrevious {
        tuple: BatchTuple<'a>,
        disposition: Disposition,
    },
}

pub struct SourceRequest<'a> {
    assignment: &'a Assignment,
    operation: SourceOperation<'a>,
}

impl<'a> SourceRequest<'a> {
    pub fn read(
        assignment: &'a Assignment,
        accepted_position: Option<&'a str>,
        discard_batch_ref: Option<&'a str>,
    ) -> Result<Self, ValidationError> {
        if accepted_position.is_some_and(|position| !valid_opaque(position)) {
            return Err(ValidationError::InvalidPosition);
        }
        if discard_batch_ref.is_some_and(|batch_ref| !valid_opaque(batch_ref)) {
            return Err(ValidationError::InvalidBatchRef);
        }
        Ok(Self {
            assignment,
            operation: SourceOperation::Read {
                accepted_position,
                discard_batch_ref,
            },
        })
    }

    pub fn settle_previous(
        assignment: &'a Assignment,
        tuple: BatchTuple<'a>,
        disposition: Disposition,
    ) -> Result<Self, ValidationError> {
        if tuple.revision >= assignment.revision {
            return Err(ValidationError::InvalidRevision);
        }
        validate_tuple_fields(tuple.position, tuple.batch_ref)?;
        Ok(Self {
            assignment,
            operation: SourceOperation::SettlePrevious { tuple, disposition },
        })
    }

    pub fn assignment(&self) -> &'a Assignment {
        self.assignment
    }

    pub fn operation(&self) -> SourceOperation<'a> {
        self.operation
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    pub position: String,
    pub batch_ref: String,
    pub count: u32,
    pub checked_at_ms: i64,
}

impl Batch {
    pub fn validate(&self, now_ms: i64) -> Result<(), ValidationError> {
        validate_tuple_fields(&self.position, &self.batch_ref)?;
        if !valid_count(self.count) {
            return Err(ValidationError::InvalidCount);
        }
        if !valid_time(self.checked_at_ms, now_ms) {
            return Err(ValidationError::InvalidTime);
        }
        Ok(())
    }
}

fn validate_tuple_fields(position: &str, batch_ref: &str) -> Result<(), ValidationError> {
    if !valid_opaque(position) {
        return Err(ValidationError::InvalidPosition);
    }
    if !valid_opaque(batch_ref) {
        return Err(ValidationError::InvalidBatchRef);
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchChanged {
    pub previous_revision: Option<Revision>,
    pub position: String,
    pub batch_ref: String,
}

impl BatchChanged {
    pub fn tuple(&self, current_revision: Revision) -> Result<BatchTuple<'_>, ValidationError> {
        if self
            .previous_revision
            .is_some_and(|rev| rev >= current_revision)
        {
            return Err(ValidationError::InvalidRevision);
        }
        validate_tuple_fields(&self.position, &self.batch_ref)?;
        Ok(BatchTuple {
            revision: self.previous_revision.unwrap_or(current_revision),
            position: &self.position,
            batch_ref: &self.batch_ref,
        })
    }
}

pub enum SourceAnswer {
    Batch(Batch),
    Nothing {
        position: Option<String>,
        more: bool,
    },
    BatchChanged(BatchChanged),
    PositionReset,
    StaleRevision,
    /// A definite refusal of the tuple in a `settle_previous` request.
    SettlementRefused,
    NotNow,
}

/// A checked request borrowing the fresh route and frozen batch. It cannot be
/// constructed directly from durable facts without the batch contents.
pub struct SubmitRequest<'a> {
    batch_id: &'a str,
    assignment: &'a Assignment,
    batch: &'a Batch,
}

impl<'a> SubmitRequest<'a> {
    pub fn new(
        batch_id: &'a str,
        assignment: &'a Assignment,
        batch: &'a Batch,
        now_ms: i64,
    ) -> Result<Self, ValidationError> {
        assignment.validate()?;
        batch.validate(now_ms)?;
        Ok(Self {
            batch_id,
            assignment,
            batch,
        })
    }

    pub fn batch_id(&self) -> &'a str {
        self.batch_id
    }

    pub fn assignment(&self) -> &'a Assignment {
        self.assignment
    }

    pub fn count(&self) -> u32 {
        self.batch.count
    }

    pub fn checked_at_ms(&self) -> i64 {
        self.batch.checked_at_ms
    }

    pub fn reference(&self) -> &'a str {
        &self.batch.batch_ref
    }
}

pub enum SubmitAnswer {
    Accepted { accepted_at_ms: i64, replayed: bool },
    Closed,
    EarlierWaiting { batch_id: String },
    AssignmentNotCurrent,
    AssignmentsUnknown,
    BatchConflict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Waiting,
    Delivered,
    Withdrawn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub accepted_at_ms: i64,
    pub delivery: Delivery,
}

pub enum ReadAnswer {
    Receipt(Receipt),
    Closed,
    Unknown,
}

pub enum CloseAnswer {
    Receipt(Receipt),
    Closed,
    Unknown,
    BatchConflict,
}

pub struct WithdrawRequest<'a> {
    pub assignment_id: &'a str,
    pub revision: Revision,
}

/// Withdrawal completed. Only an inbox receipt establishes delivery state.
pub struct WithdrawDone;

/// The call did not return a definite outcome, including a lost reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unavailable;

/// Synchronous calls supplied by the owning service, with no wire payloads.
pub trait Port {
    fn active_snapshot(&mut self) -> Result<SnapshotAnswer, Unavailable>;
    fn next_batch(&mut self, request: SourceRequest<'_>) -> Result<SourceAnswer, Unavailable>;
    fn submit(&mut self, request: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable>;
    fn read(&mut self, batch_id: &str) -> Result<ReadAnswer, Unavailable>;
    fn close(&mut self, batch_id: &str) -> Result<CloseAnswer, Unavailable>;
    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable>;
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
