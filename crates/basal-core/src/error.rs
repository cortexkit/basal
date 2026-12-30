//! Errors from the runtime core.

use std::fmt;

use cortexkit_store::{LeaseError, MarkedOutcome, StoreError};

use crate::model::RunState;

/// Store failures that require different handling than an ordinary I/O error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFault {
    Damaged,
    Full,
    LeaseHeld,
    Newer(MarkedOutcome),
}

/// Everything that can stop a core operation.
///
/// Storage failures are never retried silently: every caller that is about
/// to dispatch a call or acknowledge something stops when the store fails,
/// so nothing leaves basal that the journal did not record first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
    /// The database refused or failed an operation.
    Store(String),
    StoreFault {
        kind: StoreFault,
        detail: String,
    },
    /// A SQLite constraint rejected the history or other rows written to close one run.
    TerminalConstraint(String),
    /// The store was cut on purpose (a simulated crash); every later
    /// operation through it fails.
    Cut,
    /// One run supplied more bytes than fit in a single log frame.
    RunRecordTooLarge {
        run_id: String,
        bytes: usize,
    },
    /// The run is no longer owned by this activation: another activation
    /// took it over, or it was cancelled. Nothing more may be written for
    /// the old activation.
    OwnerLost {
        run_id: String,
        generation: u64,
    },
    NoSuchRun(String),
    /// The run is not in a state that allows the operation.
    WrongState {
        run_id: String,
        state: RunState,
        operation: &'static str,
    },
    /// A stored value failed to decode. The store holds something this
    /// binary did not write, so it refuses to act on it.
    Corrupt(String),
    /// The worker broke the protocol or its channel failed.
    Worker(String),
    /// A request to the core was malformed.
    Invalid(String),
    /// Core could not answer a status read; retrying the operation is safe.
    Unavailable(String),
    /// The agent's flows are being moved to another computer, or live there or
    /// in an archive now, so they can't be changed here.
    AgentHeld(String),
    /// A restored Fonso must be confirmed here before its automations can run.
    RestoreHomePending,
    /// The run cannot start yet: an earlier run of its flow has not reached
    /// a terminal state and holds the flow's concurrency slot.
    SlotBusy {
        run_id: String,
        holder: String,
    },
    /// The requested state was not reached before the wait's deadline.
    Timeout {
        run_id: String,
        state: RunState,
    },
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(e) | Self::StoreFault { detail: e, .. } | Self::TerminalConstraint(e) => {
                write!(f, "store: {e}")
            }
            Self::Cut => write!(f, "the store was cut"),
            Self::RunRecordTooLarge { run_id, bytes } => write!(
                f,
                "run {run_id} log record is {bytes} bytes, exceeding the {}-byte cap",
                crate::run_log::MAX_RECORD
            ),
            Self::OwnerLost { run_id, generation } => write!(
                f,
                "activation generation {generation} no longer owns run {run_id}"
            ),
            Self::NoSuchRun(r) => write!(f, "no run {r}"),
            Self::WrongState {
                run_id,
                state,
                operation,
            } => write!(f, "run {run_id} is {}; cannot {operation}", state.as_str()),
            Self::Corrupt(e) => write!(f, "corrupt store value: {e}"),
            Self::Worker(e) => write!(f, "worker: {e}"),
            Self::Invalid(e) => write!(f, "invalid request: {e}"),
            Self::Unavailable(e) => write!(f, "core unavailable: {e}"),
            Self::AgentHeld(agent) => {
                write!(f, "agent {agent} is moving or no longer lives here")
            }
            Self::RestoreHomePending => f.write_str("This Fonso's location is not yet confirmed."),
            Self::SlotBusy { run_id, holder } => {
                write!(
                    f,
                    "run {run_id} waits for run {holder}, which holds its flow's slot"
                )
            }
            Self::Timeout { run_id, state } => write!(
                f,
                "timed out waiting for run {run_id}; last state: {}",
                state.as_str()
            ),
        }
    }
}

impl std::error::Error for CoreError {}

impl CoreError {
    pub fn is_storage(&self) -> bool {
        matches!(self, Self::Store(_) | Self::StoreFault { .. } | Self::Cut)
    }

    pub fn is_database_damage(&self) -> bool {
        matches!(
            self,
            Self::StoreFault {
                kind: StoreFault::Damaged,
                ..
            }
        )
    }

    pub fn newer_store(outcome: MarkedOutcome) -> Self {
        Self::StoreFault {
            kind: StoreFault::Newer(outcome),
            detail: format!(
                "the store's schema is at version {} but this build knows only up to {}",
                outcome.migrated.recorded, outcome.migrated.chain_max
            ),
        }
    }
}

impl From<StoreError> for CoreError {
    fn from(error: StoreError) -> Self {
        fn full(error: &std::io::Error) -> bool {
            matches!(
                error.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            )
        }
        let kind = match &error {
            StoreError::Damaged(_) => StoreFault::Damaged,
            StoreError::StorageFull(_) => StoreFault::Full,
            StoreError::Io(error) | StoreError::Lease(LeaseError::Io(error)) if full(error) => {
                StoreFault::Full
            }
            StoreError::Lease(LeaseError::Held { .. }) => StoreFault::LeaseHeld,
            _ => return Self::Store(error.to_string()),
        };
        Self::StoreFault {
            kind,
            detail: error.to_string(),
        }
    }
}

thread_local! {
    static TERMINAL_PROJECTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Preserve the SQLite error code through helpers that return CoreError. Only
// the opted-in projection gets this treatment, never the surrounding commit.
pub(crate) fn classify_terminal_constraints<T>(apply: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            TERMINAL_PROJECTION.set(self.0);
        }
    }
    let _reset = Reset(TERMINAL_PROJECTION.replace(true));
    apply()
}

impl From<rusqlite::Error> for CoreError {
    fn from(e: rusqlite::Error) -> Self {
        match e {
            rusqlite::Error::QueryReturnedNoRows => {
                Self::Invalid("the requested row does not exist".into())
            }
            rusqlite::Error::SqliteFailure(code, _)
                if code.code == rusqlite::ErrorCode::ConstraintViolation
                    && TERMINAL_PROJECTION.get() =>
            {
                Self::TerminalConstraint(e.to_string())
            }
            error if cortexkit_store::sqlite_error_is_damaged(&error) => Self::StoreFault {
                kind: StoreFault::Damaged,
                detail: error.to_string(),
            },
            error if cortexkit_store::sqlite_error_is_storage_full(&error) => Self::StoreFault {
                kind: StoreFault::Full,
                detail: error.to_string(),
            },
            other => Self::Store(other.to_string()),
        }
    }
}

pub type Result<T> = std::result::Result<T, CoreError>;
