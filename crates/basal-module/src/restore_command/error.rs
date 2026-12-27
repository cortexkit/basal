use std::fmt;

use cortexkit_causes::{Cause, Causes};
use cortexkit_restore::answer::{Answer, codes};
use cortexkit_restore::plan::NotInPlan;

const RESTORE_STAGE_FAILED: &str = "restore_stage_failed";
const RESTORE_SWAP_FAILED: &str = "restore_swap_failed";

/// A restore-command refusal category. Contains no service or filesystem data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RestoreErrorKind {
    RunUnknown,
    SwapRunUnknown,
    InUse,
    LockUnavailable,
    NoDestination,
    FolderUnreadable,
    OtherModule,
    UpdateRequired,
    NoRoom,
    StageFailed,
    SwapFailed,
    HereUnreadable,
    PlanChanged,
}

/// A restore-command error safe to display or serialize as a refusal.
pub struct RestoreError(RestoreErrorKind, Option<u64>, Option<Box<NotInPlan>>);

impl RestoreError {
    pub(super) const fn new(kind: RestoreErrorKind) -> Self {
        Self(kind, None, None)
    }

    pub(super) const fn no_room(needs_bytes: Option<u64>) -> Self {
        Self(RestoreErrorKind::NoRoom, needs_bytes, None)
    }

    pub(super) fn plan_changed(denied: NotInPlan) -> Self {
        Self(RestoreErrorKind::PlanChanged, None, Some(Box::new(denied)))
    }

    pub const fn kind(&self) -> RestoreErrorKind {
        self.0
    }

    pub const fn needs_bytes(&self) -> Option<u64> {
        self.1
    }

    pub const fn code(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown | RestoreErrorKind::SwapRunUnknown => codes::RUN_UNKNOWN,
            RestoreErrorKind::InUse => codes::IN_USE,
            RestoreErrorKind::LockUnavailable => codes::HERE_UNREADABLE,
            RestoreErrorKind::NoDestination => codes::NO_DESTINATION,
            RestoreErrorKind::FolderUnreadable => codes::FOLDER_UNREADABLE,
            RestoreErrorKind::OtherModule => codes::OTHER_MODULE,
            RestoreErrorKind::UpdateRequired => codes::UPDATE_REQUIRED,
            RestoreErrorKind::NoRoom => codes::NO_ROOM,
            RestoreErrorKind::StageFailed => RESTORE_STAGE_FAILED,
            RestoreErrorKind::SwapFailed => RESTORE_SWAP_FAILED,
            RestoreErrorKind::HereUnreadable => codes::HERE_UNREADABLE,
            RestoreErrorKind::PlanChanged => codes::PLAN_CHANGED,
        }
    }

    fn sentence(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown => {
                "The restore service did not confirm this step. The original data is unchanged."
            }
            RestoreErrorKind::SwapRunUnknown => {
                "The restore step could not be confirmed. Nothing further was moved."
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
            RestoreErrorKind::SwapFailed => {
                "Could not finish moving the restore data. Run undo; you can repeat undo if needed."
            }
            RestoreErrorKind::HereUnreadable => {
                "Could not read the local automation records. The original data is unchanged."
            }
            RestoreErrorKind::PlanChanged => {
                "What would be deleted on this computer changed since the plan was confirmed."
            }
        }
    }

    pub fn refusal(&self) -> Answer {
        if let Some(denied) = &self.2 {
            return denied.refusal();
        }
        match self.0 {
            RestoreErrorKind::NoRoom => Answer::no_room(self.sentence(), self.needs_bytes(), None),
            RestoreErrorKind::StageFailed | RestoreErrorKind::SwapFailed => {
                let causes = Causes::new(vec![Cause::new(self.code(), "disk")])
                    .expect("one fixed restore cause");
                Answer::refused(self.code(), self.sentence()).with_causes(&causes)
            }
            _ => Answer::refused(self.code(), self.sentence()),
        }
    }
}

impl fmt::Debug for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RestoreError")
            .field(&self.0)
            .field(&self.1)
            .finish()
    }
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.sentence())
    }
}

impl std::error::Error for RestoreError {}
