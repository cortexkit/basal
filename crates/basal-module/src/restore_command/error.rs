use std::fmt;

use cortexkit_causes::{Cause, Causes};
use cortexkit_restore::answer::{Answer, WaitsFor, codes};
use cortexkit_restore::plan::NotInPlan;
use cortexkit_restore::run::HereReply;
use serde_json::Value;

const RESTORE_STAGE_FAILED: &str = "restore_stage_failed";
const RESTORE_SWAP_FAILED: &str = "restore_swap_failed";
const RESTORE_UNDO_PENDING: &str = "restore_undo_pending";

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
    UndoPending,
    HereUnreadable,
    Undelivered,
    PlanChanged,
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
            RestoreErrorKind::UndoPending => RESTORE_UNDO_PENDING,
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
            RestoreErrorKind::UndoPending => {
                "An earlier Undo must finish before another restore can start."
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

    pub fn refusal(&self) -> Answer {
        if let Some(PlanChange::Loss(denied)) = &self.2 {
            return denied.refusal();
        }
        match self.0 {
            RestoreErrorKind::NoRoom => Answer::no_room(self.sentence(), self.needs_bytes(), None),
            RestoreErrorKind::Undelivered => Answer::undelivered(
                self.sentence(),
                Some(WaitsFor::Module {
                    id: "claustrum".into(),
                }),
            ),
            RestoreErrorKind::StageFailed | RestoreErrorKind::SwapFailed => {
                self.refusal_with_cause("disk")
            }
            RestoreErrorKind::UndoPending => self.refusal_with_cause("wait"),
            _ => Answer::refused(self.code(), self.sentence()),
        }
    }

    fn refusal_with_cause(&self, group: &str) -> Answer {
        let causes =
            Causes::new(vec![Cause::new(self.code(), group)]).expect("one fixed restore cause");
        Answer::refused(self.code(), self.sentence()).with_causes(&causes)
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
