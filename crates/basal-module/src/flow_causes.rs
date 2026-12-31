//! Operator Flows causes. The legacy fields are rendered separately from the same facts.

use basal_core::RunState;
use basal_core::agent_move::{MOVE_ACTOR, residence, waiting};
use basal_core::flow_actions::ReplacementPause;
use basal_core::install::{RUNTIME_ACTOR, basal_disable};
use basal_host::DisabledReason;
use cortexkit_causes::{Cause, Causes, Group, MAX_MODULE_CHARS, Started, Value as CauseValue};
use serde_json::{Value, json};

use crate::{caller::Caller, ops::OpError};

#[derive(Clone, Copy)]
pub(crate) enum Fact {
    AgentArchived,
    AgentMoved,
    AgentMoving,
    AgentRetired,
    ApprovalDeclined,
    ApprovalExpired,
    AutomationSkippedByUndo,
    ComputerReplaced,
    ChangeUnknown,
    NeedsReconcile,
    NotFound,
    ReadFailed,
    Removed,
    KeyNotGranted,
    ManagedCopy,
    MoveCheckPending,
    MoveInstallFailed,
    MoveNotChecked,
    MovePackageMissing,
    MoveReasonUnknown,
    MoveSettingsInvalid,
    MoveVersionMismatch,
    PermissionLost,
    PersonaOff,
    PersonaUnknown,
    RatePaused,
    ReminderMissedByRestore,
    ReminderSkippedByUndo,
    RestoreChanged,
    RestoreHomeUnconfirmed,
    RestoreReviewNotReady,
    RestoreScheduleUnreadable,
    ReturnedWithoutData,
    RunCancelled,
    RunEngineMismatch,
    RunFailed,
    WaitingForCard,
    WaitingForKey,
}

impl Fact {
    fn cause(self) -> Cause {
        use Fact::*;
        let (code, group) = match self {
            AgentArchived => ("agent_archived", Group::WAIT),
            AgentMoved => ("agent_moved", Group::OTHER),
            AgentMoving => ("agent_moving", Group::WAIT),
            AgentRetired => ("agent_retired", Group::NOT_FOUND),
            ApprovalDeclined => ("approval_declined", Group::PERMISSION),
            ApprovalExpired => ("approval_expired", Group::WAIT),
            AutomationSkippedByUndo => ("automation_skipped_by_undo", Group::OTHER),
            ComputerReplaced => ("computer_replaced", Group::SETTINGS),
            ChangeUnknown => ("flow_change_unknown", Group::OTHER),
            NeedsReconcile => ("flow_needs_reconcile", Group::OTHER),
            NotFound => ("flow_not_found", Group::NOT_FOUND),
            ReadFailed => ("flow_read_failed", Group::OTHER),
            Removed => ("flow_removed", Group::NOT_FOUND),
            KeyNotGranted => ("key_not_granted", Group::PERMISSION),
            ManagedCopy => ("managed_copy", Group::PERMISSION),
            MoveCheckPending => ("move_check_pending", Group::WAIT),
            MoveInstallFailed => ("move_install_failed", Group::SETTINGS),
            MoveNotChecked => ("move_not_checked", Group::WAIT),
            MovePackageMissing => ("move_package_missing", Group::NOT_FOUND),
            MoveReasonUnknown => ("move_reason_unknown", Group::OTHER),
            MoveSettingsInvalid => ("move_settings_invalid", Group::SETTINGS),
            MoveVersionMismatch => ("move_version_mismatch", Group::UPDATE),
            PermissionLost => ("permission_lost", Group::PERMISSION),
            PersonaOff => ("persona_off", Group::SETTINGS),
            PersonaUnknown => ("persona_unknown", Group::NOT_FOUND),
            RatePaused => ("rate_paused", Group::LIMIT),
            ReminderMissedByRestore => ("reminder_missed_by_restore", Group::OTHER),
            ReminderSkippedByUndo => ("reminder_skipped_by_undo", Group::OTHER),
            RestoreChanged => ("restore_changed", Group::SETTINGS),
            RestoreHomeUnconfirmed => ("restore_home_unconfirmed", Group::WAIT),
            RestoreReviewNotReady => ("restore_review_not_ready", Group::WAIT),
            RestoreScheduleUnreadable => ("restore_schedule_unreadable", Group::SETTINGS),
            ReturnedWithoutData => ("returned_without_data", Group::SETTINGS),
            RunCancelled => ("run_cancelled", Group::OTHER),
            RunEngineMismatch => ("run_engine_mismatch", Group::UPDATE),
            RunFailed => ("run_failed", Group::OTHER),
            WaitingForCard => ("waiting_for_card", Group::WAIT),
            WaitingForKey => ("waiting_for_key", Group::WAIT),
        };
        Cause::new(code, group)
    }
}

fn one(cause: Cause) -> Causes {
    Causes::new(vec![cause]).expect("one cause")
}

fn on_row(row: &mut Value, cause: Cause) {
    *row = one(cause).add_to_object(Some(std::mem::take(row)));
}

pub(crate) fn row(row: &mut Value, fact: Fact) {
    on_row(row, fact.cause());
}

// SQLite can test for moved holds once, before looking up owners for any row.
// A legacy flow with no explicit owner belongs to its sole author, not to an
// author who shares it with someone else. Only check for other authors if a
// hold applies to one of this flow's authors in the first place.
pub(crate) const RESIDENCE_HOLD_JOIN: &str = "LEFT JOIN agent_move_holds residence_hold
    ON residence_hold.kind='moved' AND residence_hold.agent_id=CASE
      WHEN EXISTS (SELECT 1 FROM agent_move_holds WHERE kind='moved') THEN COALESCE(f.owner, (
        SELECT own.author FROM installs own JOIN agent_move_holds held ON held.agent_id=own.author
        WHERE own.flow_id=f.flow_id AND held.kind='moved'
          AND NOT EXISTS (SELECT 1 FROM installs other WHERE other.flow_id=own.flow_id AND other.author<>own.author)
        LIMIT 1
      )) END";

pub(crate) fn residence_hold(
    conn: &rusqlite::Connection,
    owner: Option<String>,
) -> basal_core::Result<Option<Value>> {
    if let Some(owner) = owner
        && let Some(hold) = basal_core::agent_move::hold(conn, &owner)?
        && residence::is_hold(&hold)
    {
        let (reason, fact) = if residence::is_archived_hold(&hold) {
            ("This Fonso is archived.", Fact::AgentArchived)
        } else {
            ("This Fonso is on another computer.", Fact::AgentMoved)
        };
        let mut disabled = json!({"by":"move", "reason":reason});
        row(&mut disabled, fact);
        return Ok(Some(disabled));
    }
    Ok(None)
}

pub(crate) const RESTORE_MISSED: &str = "This reminder came due before the restored automations could start. It may already have been sent, so it was not sent again.";
pub(crate) const RESTORE_HOME_UNCONFIRMED: &str = "Automations can't confirm that this Fonso lives on this computer, so this automation stays off.";

pub(crate) fn undo_skip(reminder: bool) -> (&'static str, Fact) {
    if reminder {
        (
            "This reminder came due while a restored copy of the data was in use. It may already have been sent, so it was not sent again.",
            Fact::ReminderSkippedByUndo,
        )
    } else {
        (
            "This automation came due while a restored copy of the data was in use. It may already have run, so it was not run again.",
            Fact::AutomationSkippedByUndo,
        )
    }
}

/// What the handler knows about effects at the point where it failed.
#[derive(Clone, Copy)]
pub(crate) enum Stage {
    Read,
    BeforeChange,
    ChangeMayHaveHappened,
}

pub(crate) fn error(caller: &Caller, error: OpError, fact: Fact, stage: Stage) -> OpError {
    if matches!(caller, Caller::Operator | Caller::OperatorApp) {
        with_error_cause(error, fact, stage)
    } else {
        error
    }
}

pub(crate) fn with_error_cause(mut error: OpError, fact: Fact, stage: Stage) -> OpError {
    if error.detail.as_ref().is_none_or(Value::is_object) {
        let cause = fact.cause();
        let cause = match stage {
            Stage::Read => cause,
            Stage::BeforeChange => cause.with_started(Started::NO),
            Stage::ChangeMayHaveHappened => cause.with_started(Started::UNKNOWN),
        };
        error.detail = Some(one(cause).add_to_detail(error.detail));
    }
    error
}

fn move_cause(reason: Option<&waiting::Reason>) -> Cause {
    use Fact::*;
    let Some(reason) = reason else {
        return MoveReasonUnknown.cause();
    };
    let fact = match reason.code.as_str() {
        waiting::NOT_CHECKED => MoveNotChecked,
        waiting::WAITS_FOR_CARD => WaitingForCard,
        waiting::WAITS_FOR_KEY => WaitingForKey,
        waiting::KEY_MISSING => KeyNotGranted,
        waiting::DECLINED => ApprovalDeclined,
        waiting::CARD_ENDED => ApprovalExpired,
        waiting::NOT_READY => {
            if let Some(id) = reason.module_id.as_deref().filter(|id| {
                !id.is_empty()
                    && id.len() <= MAX_MODULE_CHARS
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            }) {
                return Cause::new("module_not_running", Group::WAIT)
                    .with_value("module", CauseValue::thing(id));
            }
            MoveCheckPending
        }
        waiting::CANT_RUN_HERE => MoveInstallFailed,
        waiting::SETTINGS_DONT_FIT => MoveSettingsInvalid,
        waiting::OTHER_CODE => MoveVersionMismatch,
        waiting::PACKAGE_MISSING => MovePackageMissing,
        _ => MoveReasonUnknown,
    };
    fact.cause()
}

pub(crate) fn disabled(
    row: &mut Value,
    actor: &str,
    code: Option<&str>,
    moved: Option<&waiting::Reason>,
    replacement: ReplacementPause,
) {
    match replacement {
        ReplacementPause::ComputerReplaced => return self::row(row, Fact::ComputerReplaced),
        ReplacementPause::ReturnedWithoutData => return self::row(row, Fact::ReturnedWithoutData),
        _ => {}
    }
    // The actor distinguishes stored codes from a person's free-text reason.
    let fact = match (actor, code) {
        (MOVE_ACTOR, _) => return on_row(row, move_cause(moved)),
        (RUNTIME_ACTOR, Some(code))
            if code == DisabledReason::RunLimitSaturated.as_str()
                || code == DisabledReason::DispatchLimitSaturated.as_str() =>
        {
            Fact::RatePaused
        }
        ("persona-off", _) => Fact::PersonaOff,
        (actor, Some("grant_lost")) if basal_disable(actor) => Fact::PermissionLost,
        (actor, Some("agent_retired")) if basal_disable(actor) => Fact::AgentRetired,
        _ => return,
    };
    self::row(row, fact);
}

pub(crate) fn first_approval(
    row: &mut Value,
    moved: Option<&waiting::Reason>,
    key_declined: bool,
    key_waiting: bool,
    card_waiting: bool,
) {
    let fact = match moved.map(|reason| reason.code.as_str()) {
        Some(waiting::KEY_MISSING) => Fact::KeyNotGranted,
        Some(waiting::WAITS_FOR_KEY) => Fact::WaitingForKey,
        Some(waiting::WAITS_FOR_CARD) => Fact::WaitingForCard,
        Some(_) => return,
        None if key_declined => Fact::KeyNotGranted,
        None if key_waiting => Fact::WaitingForKey,
        None if card_waiting => Fact::WaitingForCard,
        None => return,
    };
    self::row(row, fact);
}

pub(crate) fn run(row: &mut Value, state: RunState) {
    let fact = match state {
        RunState::Failed => Fact::RunFailed,
        RunState::Cancelled => Fact::RunCancelled,
        RunState::EngineMismatch => Fact::RunEngineMismatch,
        RunState::NeedsReconcile => Fact::NeedsReconcile,
        RunState::Pending | RunState::Running | RunState::Suspended | RunState::Succeeded => return,
    };
    // A past run is not an unanswered change request. The app uses `started`
    // to decide whether to offer a retry or warn about a lost reply.
    self::row(row, fact);
}
