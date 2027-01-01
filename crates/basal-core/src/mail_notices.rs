//! Typed boundary, scheduling policy and durable state for the built-in mail notice driver.

mod driver;
mod fences;
mod policy;
mod record;
mod transitions;
mod types;

#[cfg(test)]
mod absence_tests;
#[cfg(test)]
mod delivery_tests;
#[cfg(test)]
mod edit_tests;
#[cfg(test)]
mod expiry_tests;
#[cfg(test)]
mod test_port;

pub use driver::{AssignmentReport, Driver, Report, Step, Suspension};
pub use policy::{
    Age, Backoff, BatchTime, Deadline, Debit, MAX_DEBITS, NOTICE_INTERVAL_MS, age, batch_id,
    eligible_at_ms, prune_debits, record_acceptance, submit_fingerprint,
};
pub(crate) use record::clear_copied_in_tx;
pub use record::{
    CachedRow, MAX_RECORD_BYTES, PendingBatch, Phase, Record, RecordError, Records, RowState, Work,
};
pub use types::{
    ActiveSnapshot, Assignment, AssignmentIdentity, Batch, BatchChanged, BatchTuple, CloseAnswer,
    Delivery, Disposition, Port, ReadAnswer, Receipt, Revision, SnapshotAnswer, SnapshotVersion,
    Source, SourceAnswer, SourceOperation, SourceRequest, SubmitAnswer, SubmitRequest, Unavailable,
    ValidationError, WithdrawDone, WithdrawRequest, valid_address, valid_count, valid_id,
    valid_opaque, valid_time, valid_utc_ms,
};
