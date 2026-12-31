use cortexkit_causes::{Cause, Causes, Group};
use serde_json::Value;

#[derive(Clone, Copy)]
pub(super) enum Reason {
    ReminderMissed,
    TimeEnded,
    AgentRetired,
    PersonaOff,
    KindStaysOff,
    PackageApprovalRequired,
    PackageUnconfirmed,
    PermissionLost,
    NotVerified,
    PermissionNeeded,
    FolderNeeded,
}

impl Reason {
    pub(super) fn add_to_row(self, row: Value) -> Value {
        let (code, group) = match self {
            Self::ReminderMissed => ("restore_reminder_missed", Group::OTHER),
            Self::TimeEnded => ("restore_time_ended", Group::OTHER),
            Self::AgentRetired => ("agent_retired", Group::NOT_FOUND),
            Self::PersonaOff => ("persona_off", Group::SETTINGS),
            Self::KindStaysOff => ("restore_kind_stays_off", Group::SETTINGS),
            Self::PackageApprovalRequired => {
                ("restore_package_approval_required", Group::PERMISSION)
            }
            Self::PackageUnconfirmed => ("restore_package_unconfirmed", Group::WAIT),
            Self::PermissionLost => ("permission_lost", Group::PERMISSION),
            Self::NotVerified => ("restore_not_verified", Group::OTHER),
            Self::PermissionNeeded => ("restore_permission_needed", Group::PERMISSION),
            Self::FolderNeeded => ("restore_folder_needed", Group::SETTINGS),
        };
        Causes::new(vec![Cause::new(code, group)])
            .expect("one cause")
            .add_to_object(Some(row))
    }
}
