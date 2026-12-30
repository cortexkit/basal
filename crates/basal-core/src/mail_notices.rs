//! Typed boundary and scheduling policy for the built-in mail notice driver.

mod policy;
mod types;

pub use policy::{
    Age, Backoff, BatchTime, Deadline, Debit, MAX_DEBITS, NOTICE_INTERVAL_MS, age, batch_id,
    eligible_at_ms, prune_debits, record_acceptance, submit_fingerprint,
};
pub use types::{
    ActiveSnapshot, Assignment, AssignmentIdentity, Batch, BatchChanged, BatchTuple, CloseAnswer,
    Delivery, Disposition, Port, ReadAnswer, Receipt, Revision, SnapshotAnswer, SnapshotVersion,
    Source, SourceAnswer, SourceOperation, SourceRequest, SubmitAnswer, SubmitRequest, Unavailable,
    ValidationError, WithdrawDone, WithdrawRequest, valid_address, valid_count, valid_id,
    valid_opaque, valid_time, valid_utc_ms,
};
