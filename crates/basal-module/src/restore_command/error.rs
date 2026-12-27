use std::fmt;

use cortexkit_causes::{Cause, Causes};
use cortexkit_restore::answer::{Answer, codes};

const RESTORE_STAGE_FAILED: &str = "restore_stage_failed";

/// A restore-command refusal category. Contains no service or filesystem data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RestoreErrorKind {
    RunUnknown,
    InUse,
    LockUnavailable,
    NoDestination,
    FolderUnreadable,
    OtherModule,
    UpdateRequired,
    NoRoom,
    StageFailed,
}

/// A restore-command error safe to display or serialize as a refusal.
#[derive(Debug)]
pub struct RestoreError(RestoreErrorKind, Option<u64>);

impl RestoreError {
    pub(super) const fn new(kind: RestoreErrorKind) -> Self {
        Self(kind, None)
    }

    pub(super) const fn no_room(needs_bytes: Option<u64>) -> Self {
        Self(RestoreErrorKind::NoRoom, needs_bytes)
    }

    pub const fn kind(&self) -> RestoreErrorKind {
        self.0
    }

    pub const fn needs_bytes(&self) -> Option<u64> {
        self.1
    }

    pub const fn code(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown => codes::RUN_UNKNOWN,
            RestoreErrorKind::InUse => codes::IN_USE,
            RestoreErrorKind::LockUnavailable => codes::HERE_UNREADABLE,
            RestoreErrorKind::NoDestination => codes::NO_DESTINATION,
            RestoreErrorKind::FolderUnreadable => codes::FOLDER_UNREADABLE,
            RestoreErrorKind::OtherModule => codes::OTHER_MODULE,
            RestoreErrorKind::UpdateRequired => codes::UPDATE_REQUIRED,
            RestoreErrorKind::NoRoom => codes::NO_ROOM,
            RestoreErrorKind::StageFailed => RESTORE_STAGE_FAILED,
        }
    }

    fn sentence(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown => {
                "The restore service did not confirm this step. The original data is unchanged."
            }
            RestoreErrorKind::InUse => {
                "The Automations data is in use. The original data is unchanged."
            }
            RestoreErrorKind::LockUnavailable => {
                "Automations could not lock its data folder. The original data is unchanged."
            }
            RestoreErrorKind::NoDestination => {
                "The restore service did not say where to put the copy. The original data is unchanged."
            }
            RestoreErrorKind::FolderUnreadable | RestoreErrorKind::OtherModule => {
                "The copy could not be used. The original data is unchanged."
            }
            RestoreErrorKind::UpdateRequired => {
                "This copy needs a newer version of the program. The original data is unchanged."
            }
            RestoreErrorKind::NoRoom => {
                "There is not enough space to prepare the copy. The original data is unchanged."
            }
            RestoreErrorKind::StageFailed => {
                "Could not prepare the copy. The original data is unchanged."
            }
        }
    }

    pub fn refusal(&self) -> Answer {
        match self.0 {
            RestoreErrorKind::NoRoom => Answer::no_room(self.sentence(), self.needs_bytes(), None),
            RestoreErrorKind::StageFailed => {
                let causes = Causes::new(vec![Cause::new(self.code(), "disk")])
                    .expect("one fixed restore cause");
                Answer::refused(self.code(), self.sentence()).with_causes(&causes)
            }
            _ => Answer::refused(self.code(), self.sentence()),
        }
    }
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.sentence())
    }
}

impl std::error::Error for RestoreError {}
