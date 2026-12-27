use std::fmt;

use cortexkit_restore::answer::{Answer, codes};

/// A restore-command refusal category. Contains no service or filesystem data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RestoreErrorKind {
    RunUnknown,
    NoDestination,
}

/// A restore-command error safe to display or serialize as a refusal.
#[derive(Debug)]
pub struct RestoreError(RestoreErrorKind);

impl RestoreError {
    pub(super) const fn new(kind: RestoreErrorKind) -> Self {
        Self(kind)
    }

    pub const fn kind(&self) -> RestoreErrorKind {
        self.0
    }

    pub const fn code(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown => codes::RUN_UNKNOWN,
            RestoreErrorKind::NoDestination => codes::NO_DESTINATION,
        }
    }

    fn sentence(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown => {
                "The restore service did not confirm this step. The original data is unchanged."
            }
            RestoreErrorKind::NoDestination => {
                "The restore service did not say where to put the copy. The original data is unchanged."
            }
        }
    }

    pub fn refusal(&self) -> Answer {
        Answer::refused(self.code(), self.sentence())
    }
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.sentence())
    }
}

impl std::error::Error for RestoreError {}
