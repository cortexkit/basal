use std::fmt;
use std::io::{self, ErrorKind};
use std::path::Path;

use basal_core::CoreError;
use basal_core::error::StoreFault;
use cortexkit_causes::{Cause, Causes};
use cortexkit_restore::answer::{Answer, WaitsFor, codes};
use cortexkit_restore::plan::NotInPlan;
use cortexkit_restore::run::HereReply;
use serde_json::Value;

use crate::health_summary::Unhealthy;
use crate::restore_lock::{LockAttempt, RestoreLock};

const RESTORE_STAGE_FAILED: &str = "restore_stage_failed";
const RESTORE_SWAP_FAILED: &str = "restore_swap_failed";
const RESTORE_UNDO_PENDING: &str = "restore_undo_pending";
pub(super) use crate::restore_lock::UNDO_PENDING_SENTENCE;

pub(super) fn is_full(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::StorageFull | ErrorKind::QuotaExceeded)
}

/// A restore-command refusal category. Contains no service or filesystem data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RestoreErrorKind {
    RunUnknown,
    SwapRunUnknown,
    InUse,
    LockUnavailable,
    LockParentUnwritable,
    NoDestination,
    FolderUnreadable,
    OtherModule,
    UpdateRequired,
    NoRoom,
    PlaceNeedsUndoSpace,
    StageFailed,
    SwapFailed,
    UndoPending,
    UndoStore(StoreFault),
    EarlierDataDamaged,
    UnknownUndoLink,
    UnknownUndoDirectory,
    UnknownUndoSpecialFile,
    HereUnreadable,
    Undelivered,
    PlanChanged,
}

/// A failure while consuming the ready record, stripped of paths and SQLite text.
#[derive(Debug)]
pub(super) enum ConsumeError {
    Io(ErrorKind),
    Store(StoreFault),
}

impl ConsumeError {
    pub(super) fn store_io(error: io::Error) -> Self {
        match error.kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Self::Store(StoreFault::Full),
            kind => Self::Io(kind),
        }
    }
}

impl From<CoreError> for ConsumeError {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::StoreFault { kind, .. } => Self::Store(kind),
            CoreError::Corrupt(_) => Self::Store(StoreFault::Damaged),
            _ => Self::Io(ErrorKind::InvalidData),
        }
    }
}

impl From<io::Error> for ConsumeError {
    fn from(error: io::Error) -> Self {
        Self::store_io(error)
    }
}

impl From<ErrorKind> for ConsumeError {
    fn from(kind: ErrorKind) -> Self {
        Self::Io(kind)
    }
}

impl fmt::Display for ConsumeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(kind) => write!(f, "I/O error: {kind}"),
            Self::Store(kind) => write!(f, "store fault: {kind:?}"),
        }
    }
}

/// A restore-command error safe to display or serialize as a refusal.
pub struct RestoreError(RestoreErrorKind, Option<u64>, Option<PlanChange>);

enum PlanChange {
    Loss(Box<NotInPlan>),
    Requests,
}

impl RestoreError {
    pub(super) const fn new(kind: RestoreErrorKind) -> Self {
        Self(kind, None, None)
    }

    pub(super) const fn no_room(needs_bytes: Option<u64>) -> Self {
        Self(RestoreErrorKind::NoRoom, needs_bytes, None)
    }

    pub(super) fn acquire_lock(
        folder: &Path,
        missing: RestoreErrorKind,
    ) -> Result<RestoreLock, Self> {
        match RestoreLock::acquire_for_command(folder) {
            Ok(LockAttempt::Locked(lock)) => Ok(lock),
            Ok(LockAttempt::UnwritableParent { .. }) => {
                Err(Self::new(RestoreErrorKind::LockParentUnwritable))
            }
            Err(error) if is_full(error.kind()) => Err(Self::no_room(None)),
            Err(error) => Err(Self::new(match error.kind() {
                ErrorKind::WouldBlock => RestoreErrorKind::InUse,
                ErrorKind::NotFound => missing,
                _ => RestoreErrorKind::LockUnavailable,
            })),
        }
    }

    pub(super) fn plan_changed(denied: NotInPlan) -> Self {
        Self(
            RestoreErrorKind::PlanChanged,
            None,
            Some(PlanChange::Loss(Box::new(denied))),
        )
    }

    pub(super) const fn requests_changed() -> Self {
        Self(
            RestoreErrorKind::PlanChanged,
            None,
            Some(PlanChange::Requests),
        )
    }

    pub(crate) const fn pending_revocation() -> Self {
        Self::new(RestoreErrorKind::Undelivered)
    }

    pub(crate) fn pending_revocation_here_reply() -> HereReply {
        let mut answer = Self::pending_revocation().refusal();
        let Some(Value::Object(values)) = answer.extra.remove("values") else {
            unreachable!("undelivered with a recipient has values");
        };
        HereReply::refused(answer.code, values.into_iter().collect())
    }

    pub const fn kind(&self) -> RestoreErrorKind {
        self.0
    }

    pub const fn needs_bytes(&self) -> Option<u64> {
        self.1
    }

    pub const fn code(&self) -> &'static str {
        match self.0 {
            RestoreErrorKind::RunUnknown
            | RestoreErrorKind::SwapRunUnknown
            | RestoreErrorKind::UnknownUndoLink
            | RestoreErrorKind::UnknownUndoDirectory
            | RestoreErrorKind::UnknownUndoSpecialFile => codes::RUN_UNKNOWN,
            RestoreErrorKind::InUse => codes::IN_USE,
            RestoreErrorKind::LockUnavailable | RestoreErrorKind::LockParentUnwritable => {
                codes::HERE_UNREADABLE
            }
            RestoreErrorKind::NoDestination => codes::NO_DESTINATION,
            RestoreErrorKind::FolderUnreadable => codes::FOLDER_UNREADABLE,
            RestoreErrorKind::OtherModule => codes::OTHER_MODULE,
            RestoreErrorKind::UpdateRequired => codes::UPDATE_REQUIRED,
            RestoreErrorKind::NoRoom | RestoreErrorKind::PlaceNeedsUndoSpace => codes::NO_ROOM,
            RestoreErrorKind::StageFailed => RESTORE_STAGE_FAILED,
            RestoreErrorKind::SwapFailed | RestoreErrorKind::UndoStore(StoreFault::LeaseHeld) => {
                RESTORE_SWAP_FAILED
            }
            RestoreErrorKind::UndoPending => RESTORE_UNDO_PENDING,
            RestoreErrorKind::UndoStore(StoreFault::Damaged)
            | RestoreErrorKind::EarlierDataDamaged => "store_damaged",
            RestoreErrorKind::UndoStore(StoreFault::Newer(_)) => "store_unavailable",
            RestoreErrorKind::UndoStore(StoreFault::Full) => codes::NO_ROOM,
            RestoreErrorKind::HereUnreadable => codes::HERE_UNREADABLE,
            RestoreErrorKind::Undelivered => codes::UNDELIVERED,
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
            RestoreErrorKind::LockParentUnwritable => {
                "Automations can't write beside its data folder. Nothing further was moved."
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
            RestoreErrorKind::PlaceNeedsUndoSpace => {
                "There is not enough space to finish placing the copy. Free some space, then run Undo."
            }
            RestoreErrorKind::StageFailed => {
                "Could not prepare the copy. The original data is unchanged."
            }
            RestoreErrorKind::SwapFailed | RestoreErrorKind::UndoStore(StoreFault::LeaseHeld) => {
                "Could not finish moving the restore data. Run undo; you can repeat undo if needed."
            }
            RestoreErrorKind::UndoPending => UNDO_PENDING_SENTENCE,
            RestoreErrorKind::EarlierDataDamaged => {
                "The earlier data is damaged. Nothing was changed."
            }
            RestoreErrorKind::UnknownUndoLink => {
                "The undo folder contains an unexpected link. Nothing further was moved. Run Undo again once the folder has been checked."
            }
            RestoreErrorKind::UnknownUndoDirectory => {
                "The undo folder contains an unexpected folder. Nothing further was moved. Run Undo again once the folder has been checked."
            }
            RestoreErrorKind::UnknownUndoSpecialFile => {
                "The undo folder contains an unexpected entry that is not a regular file. Nothing further was moved. Run Undo again once the folder has been checked."
            }
            RestoreErrorKind::UndoStore(StoreFault::Damaged) => {
                "The earlier data is damaged. The data from the restore is still in the undo folder. Run Undo again once the damage has been repaired."
            }
            RestoreErrorKind::UndoStore(StoreFault::Newer(_)) => {
                "The earlier data needs a newer version. Update Automations, then run Undo again."
            }
            RestoreErrorKind::UndoStore(StoreFault::Full) => {
                "There is not enough space to finish Undo. Free some space, then run Undo again."
            }
            RestoreErrorKind::HereUnreadable => {
                "Automations can't read its data on this computer, so nobody can tell what already ran. Nothing was changed. Stop it with `ck module stop basal`, move its data folder away, then restore again."
            }
            RestoreErrorKind::Undelivered => {
                "The vault has not confirmed that it removed access to a saved key. No data was replaced."
            }
            RestoreErrorKind::PlanChanged => {
                if matches!(self.2, Some(PlanChange::Requests)) {
                    "Automations accepted something new in the meantime. Make a new restore plan. The original data is unchanged."
                } else {
                    "What would be deleted on this computer changed since the plan was confirmed."
                }
            }
        }
    }

    pub(super) fn undo_refusal(&self) -> Answer {
        let sentence = match self.0 {
            RestoreErrorKind::RunUnknown => {
                "The restore service did not confirm the Undo step. Run Undo again."
            }
            RestoreErrorKind::SwapRunUnknown => {
                "The Undo step could not be confirmed. Nothing further was moved. Run Undo again."
            }
            RestoreErrorKind::InUse => {
                "The data is still in use. Run Undo again after the module has stopped."
            }
            RestoreErrorKind::LockUnavailable => {
                "The data folder could not be locked. Check that the folder is accessible, then run Undo again."
            }
            RestoreErrorKind::NoDestination => {
                "The restore service did not say where the data belongs. Run Undo again."
            }
            RestoreErrorKind::HereUnreadable => {
                "The data from the restore can't be read, so nobody can tell what already ran. Any earlier data is still in the undo folder. Leave the data folder where it is."
            }
            RestoreErrorKind::NoRoom => {
                return Self(
                    RestoreErrorKind::UndoStore(StoreFault::Full),
                    self.needs_bytes(),
                    None,
                )
                .refusal();
            }
            _ => return self.refusal(),
        };
        Answer::refused(self.code(), sentence)
    }

    pub fn refusal(&self) -> Answer {
        if let Some(PlanChange::Loss(denied)) = &self.2 {
            return denied.refusal();
        }
        match self.0 {
            RestoreErrorKind::NoRoom | RestoreErrorKind::PlaceNeedsUndoSpace => {
                Answer::no_room(self.sentence(), self.needs_bytes(), None)
            }
            RestoreErrorKind::Undelivered => Answer::undelivered(
                self.sentence(),
                Some(WaitsFor::Module {
                    id: "claustrum".into(),
                }),
            ),
            RestoreErrorKind::StageFailed
            | RestoreErrorKind::SwapFailed
            | RestoreErrorKind::UndoStore(StoreFault::LeaseHeld) => {
                self.refusal_with_cause(Cause::new(self.code(), "disk"))
            }
            RestoreErrorKind::UndoPending => {
                self.refusal_with_cause(Cause::new(self.code(), "wait"))
            }
            RestoreErrorKind::UndoStore(kind) => self.refusal_with_cause(
                Unhealthy::StoreStart {
                    kind,
                    untouched: false,
                }
                .cause(),
            ),
            RestoreErrorKind::EarlierDataDamaged => self.refusal_with_cause(
                Unhealthy::StoreStart {
                    kind: StoreFault::Damaged,
                    untouched: true,
                }
                .cause(),
            ),
            _ => Answer::refused(self.code(), self.sentence()),
        }
    }

    fn refusal_with_cause(&self, cause: Cause) -> Answer {
        let answer = if self.code() == codes::NO_ROOM {
            Answer::no_room(self.sentence(), self.needs_bytes(), None)
        } else {
            Answer::refused(self.code(), self.sentence())
        };
        answer.with_causes(&Causes::from(cause))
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
