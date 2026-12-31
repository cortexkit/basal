//! The health reason and its two representations: a cause for translation and
//! a one-line English summary for older readers.
//!
//! The daemon relays a module's health `summary` to people as is, so it must
//! read as plain words, not as the operator `detail` code beside it. The
//! protocol limits it to one line of at most 200 characters with no control
//! characters, no `{` or `[`, and no backticks except one trailing `ck …`
//! command.

use std::time::Duration;

use basal_core::error::StoreFault;
use cortexkit_causes::{Cause, Group, MAX_SAFE_INTEGER, Value};
use cortexkit_store::StoreError;

use crate::manifest::MODULE_ID;
use crate::restore_lock::UNDO_PENDING_SENTENCE;

/// Why basal is not healthy, as far as a person needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unhealthy {
    /// The store is still being opened after start.
    Starting,
    /// The store could not be opened and will be tried again.
    StartFailed,
    RestoreUndoPending,
    /// A specific store failure with advice the operator can act on.
    StoreStart {
        kind: StoreFault,
        untouched: bool,
    },
    /// The module is shutting down.
    Stopping,
    /// A storage error was recorded as fatal; the process exits so recovery
    /// runs on restart.
    StoreFailed,
    /// The worker pool could not start a worker process.
    WorkerSpawnFailed {
        x64_on_arm: bool,
    },
    /// The daemon refused to register the permissions of this many automations.
    PermissionsRefused(usize),
    /// The bus event reader stopped on its own error and is retrying.
    EventReaderFailed,
    /// The message bus has been unreachable for this long.
    BusUnreachable(Duration),
}

impl Unhealthy {
    pub(crate) fn cause(self) -> Cause {
        match self {
            Self::Starting => Cause::new("starting", Group::WAIT),
            Self::StartFailed => Cause::new("start_failed", Group::DEFECT),
            Self::RestoreUndoPending => Cause::new("restore_undo_pending", Group::WAIT),
            Self::StoreStart { kind, .. } => match kind {
                StoreFault::Damaged => StoreError::Damaged(String::new()).cause(MODULE_ID),
                StoreFault::Full => StoreError::StorageFull(String::new()).cause(MODULE_ID),
                StoreFault::LeaseHeld => StoreError::Lease(cortexkit_lease::LeaseError::Held {
                    key: cortexkit_lease::LeaseKey::new(MODULE_ID, "sqlite", ""),
                })
                .cause(MODULE_ID),
                StoreFault::Newer(outcome) => outcome
                    .cause(MODULE_ID)
                    .expect("a newer store was refused by the migration chain"),
            },
            Self::Stopping => Cause::new("stopping", Group::WAIT),
            Self::StoreFailed => Cause::new("restarting_after_error", Group::DEFECT),
            Self::WorkerSpawnFailed { x64_on_arm: true } => {
                Cause::new("worker_needs_native_program", "not_supported")
            }
            Self::WorkerSpawnFailed { x64_on_arm: false } => {
                Cause::new("worker_start_failed", Group::DEFECT)
            }
            Self::PermissionsRefused(count) => {
                let mut cause = Cause::new("permissions_refused", Group::PERMISSION);
                if let Some(count) = cause_integer(count as u128) {
                    cause = cause.with_value("count", Value::count(count));
                }
                cause
            }
            Self::EventReaderFailed => Cause::new("event_reader_retrying", Group::WAIT),
            Self::BusUnreachable(duration) => {
                let mut cause = Cause::new("bus_unreachable", Group::CONNECTION);
                if let Some(ms) = cause_integer(duration.as_millis()) {
                    cause = cause.with_value("duration", Value::duration(ms));
                }
                cause
            }
        }
    }
}

fn cause_integer(value: u128) -> Option<u64> {
    // Omit an optional value rather than report an integer the reader cannot represent exactly.
    u64::try_from(value)
        .ok()
        .filter(|&value| value <= MAX_SAFE_INTEGER)
}

/// The sentence for `reason`, or none when basal is healthy.
pub(crate) fn health_summary(reason: Option<Unhealthy>) -> Option<String> {
    let text = match reason? {
        Unhealthy::Starting => "Starting up: opening its store".to_owned(),
        Unhealthy::StartFailed => "Automations can't open its database, so automations don't run. It tries again every 30 seconds. Run `ck doctor`".to_owned(),
        Unhealthy::RestoreUndoPending => UNDO_PENDING_SENTENCE.to_owned(),
        Unhealthy::StoreStart { kind: StoreFault::Damaged, untouched: true } => "The database of Automations is damaged, so automations don't run. Nothing in it was changed. Run `ck doctor`".to_owned(),
        Unhealthy::StoreStart { kind: StoreFault::Damaged, untouched: false } => "The database of Automations is damaged, so automations don't run. Run `ck doctor`".to_owned(),
        Unhealthy::StoreStart { kind: StoreFault::Newer(_), .. } => "The database of Automations comes from a newer version, so automations don't run. Update CortexKit.".to_owned(),
        Unhealthy::StoreStart { kind: StoreFault::Full, .. } => "The disk is full, so Automations can't open its database and automations don't run. Free some space; it goes on by itself.".to_owned(),
        Unhealthy::StoreStart { kind: StoreFault::LeaseHeld, .. } => "Another copy of Automations has its database open. This one starts as soon as the other one has ended.".to_owned(),
        Unhealthy::Stopping => "Shutting down".to_owned(),
        Unhealthy::StoreFailed => "Store error; restarting to recover".to_owned(),
        Unhealthy::WorkerSpawnFailed { x64_on_arm: true } => {
            "Automations can't run because the x64 version of CortexKit is installed on an Arm computer. Install the Arm64 version of CortexKit.".to_owned()
        }
        Unhealthy::WorkerSpawnFailed { x64_on_arm: false } => {
            "Cannot start automation workers, so automations may not run".to_owned()
        }
        Unhealthy::PermissionsRefused(1) => {
            "This computer's service refuses the permissions of 1 automation, so it cannot act"
                .to_owned()
        }
        Unhealthy::PermissionsRefused(count) => format!(
            "This computer's service refuses the permissions of {count} automations, so they cannot act"
        ),
        Unhealthy::EventReaderFailed => {
            "Event reader stopped and is retrying; event-triggered automations may be delayed"
                .to_owned()
        }
        Unhealthy::BusUnreachable(for_how_long) => {
            format!("Message bus unreachable for {}", spoken(for_how_long))
        }
    };
    Some(text)
}

/// A duration in the largest whole unit a person would say: minutes up to
/// two hours, hours up to two days, then days. Never less than one minute.
fn spoken(duration: Duration) -> String {
    let minutes = (duration.as_secs() / 60).max(1);
    let (count, unit) = if minutes < 120 {
        (minutes, "minute")
    } else if minutes < 48 * 60 {
        (minutes / 60, "hour")
    } else {
        (minutes / (24 * 60), "day")
    };
    let plural = if count == 1 { "" } else { "s" };
    format!("{count} {unit}{plural}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_causes::{CauseList, Causes};
    use serde_json::json;
    use subc_protocol::session::{HEALTH_CAUSES_MAX_BYTES, HEALTH_SUMMARY_MAX_CHARS};

    fn check_cause(list: &CauseList, reason: Unhealthy, code: &str, values: serde_json::Value) {
        let causes = Causes::from(reason.cause());
        causes.check().unwrap();
        let cause = causes.first();
        list.allows(cause)
            .unwrap_or_else(|e| panic!("{reason:?}: {e}"));
        let bytes = serde_json::to_vec(&causes).unwrap();
        assert!(bytes.len() <= HEALTH_CAUSES_MAX_BYTES, "{reason:?}");
        let mut entry = json!({"code": code, "group": cause.group.as_str()});
        if !values.is_null() {
            entry["values"] = values;
        }
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            json!([entry]),
            "{reason:?}"
        );
    }

    #[test]
    fn full_store_names_the_disk_and_uses_the_shared_cause() {
        let error =
            basal_core::CoreError::from(StoreError::Io(std::io::ErrorKind::StorageFull.into()));
        let basal_core::CoreError::StoreFault { kind, .. } = error else {
            panic!("disk full lost its storage type: {error}");
        };
        let reason = Unhealthy::StoreStart {
            kind,
            untouched: false,
        };
        assert_eq!(
            reason.cause(),
            Cause::new("disk_full", Group::DISK)
                .with_module("cortexkit-store")
                .with_value("module", Value::thing("basal"))
        );
        assert_eq!(
            summary(reason),
            "The disk is full, so Automations can't open its database and automations don't run. Free some space; it goes on by itself."
        );
    }

    #[test]
    fn health_causes_match_the_published_list_and_fit_the_wire_budget() {
        let list = CauseList::parse(include_bytes!("../causes-basal.json")).unwrap();
        assert_eq!(list.owner, "basal");
        for (reason, code, values) in [
            (Unhealthy::Starting, "starting", json!(null)),
            (Unhealthy::StartFailed, "start_failed", json!(null)),
            (Unhealthy::Stopping, "stopping", json!(null)),
            (
                Unhealthy::StoreFailed,
                "restarting_after_error",
                json!(null),
            ),
            (
                Unhealthy::WorkerSpawnFailed { x64_on_arm: false },
                "worker_start_failed",
                json!(null),
            ),
            (
                Unhealthy::WorkerSpawnFailed { x64_on_arm: true },
                "worker_needs_native_program",
                json!(null),
            ),
            (
                Unhealthy::PermissionsRefused(2),
                "permissions_refused",
                json!({"count": 2}),
            ),
            (
                Unhealthy::EventReaderFailed,
                "event_reader_retrying",
                json!(null),
            ),
            (
                Unhealthy::BusUnreachable(Duration::from_millis(61_234)),
                "bus_unreachable",
                json!({"duration": 61_234}),
            ),
        ] {
            check_cause(&list, reason, code, values);
        }
    }

    #[test]
    fn health_causes_omit_unrepresentable_numbers_without_losing_the_reason() {
        let list = CauseList::parse(include_bytes!("../causes-basal.json")).unwrap();
        let max = MAX_SAFE_INTEGER;
        for (duration, values) in [
            (Duration::from_millis(max), json!({"duration": max})),
            (Duration::from_millis(max + 1), json!(null)),
            (Duration::MAX, json!(null)),
        ] {
            check_cause(
                &list,
                Unhealthy::BusUnreachable(duration),
                "bus_unreachable",
                values,
            );
        }
        for (count, values) in [(max, json!({"count": max})), (max + 1, json!(null))] {
            if let Ok(count) = usize::try_from(count) {
                check_cause(
                    &list,
                    Unhealthy::PermissionsRefused(count),
                    "permissions_refused",
                    values,
                );
            }
        }
    }

    fn summary(reason: Unhealthy) -> String {
        health_summary(Some(reason)).expect("an unhealthy reason has a summary")
    }

    /// Checks the protocol's rules for a health summary, so a wording change
    /// that the daemon would drop fails here instead.
    fn check_format(text: &str) -> Result<(), String> {
        if text.trim().is_empty() {
            return Err("empty".into());
        }
        if text.chars().count() > HEALTH_SUMMARY_MAX_CHARS {
            return Err("longer than the protocol allows".into());
        }
        if text.chars().any(char::is_control) {
            return Err("control character or line break".into());
        }
        if text.contains(['{', '[']) {
            return Err("looks like JSON".into());
        }
        let backticks = text.matches('`').count();
        if backticks != 0 {
            let command = text
                .strip_suffix('`')
                .and_then(|rest| rest.rsplit_once('`'))
                .map(|(_, command)| command);
            match command {
                Some(command) if backticks == 2 && command.starts_with("ck ") => {}
                _ => return Err("backticks other than one trailing ck command".into()),
            }
        }
        Ok(())
    }

    #[test]
    fn healthy_sends_no_summary() {
        assert_eq!(health_summary(None), None);
    }

    #[test]
    fn starting() {
        assert_eq!(
            summary(Unhealthy::Starting),
            "Starting up: opening its store"
        );
    }

    #[test]
    fn start_failed() {
        assert_eq!(
            summary(Unhealthy::StartFailed),
            "Automations can't open its database, so automations don't run. It tries again every 30 seconds. Run `ck doctor`"
        );
    }

    #[test]
    fn stopping() {
        assert_eq!(summary(Unhealthy::Stopping), "Shutting down");
    }

    #[test]
    fn store_failed() {
        assert_eq!(
            summary(Unhealthy::StoreFailed),
            "Store error; restarting to recover"
        );
    }

    #[test]
    fn ready_summaries_stay_readable_by_older_services() {
        assert_eq!(
            summary(Unhealthy::WorkerSpawnFailed { x64_on_arm: false }),
            "Cannot start automation workers, so automations may not run"
        );
        let emulated = summary(Unhealthy::WorkerSpawnFailed { x64_on_arm: true });
        assert!(emulated.contains("x64 version"));
        assert!(emulated.contains("Install the Arm64 version"));
        assert_eq!(
            summary(Unhealthy::EventReaderFailed),
            "Event reader stopped and is retrying; event-triggered automations may be delayed"
        );
        assert_eq!(
            summary(Unhealthy::PermissionsRefused(1)),
            "This computer's service refuses the permissions of 1 automation, so it cannot act"
        );
        assert_eq!(
            summary(Unhealthy::PermissionsRefused(2)),
            "This computer's service refuses the permissions of 2 automations, so they cannot act"
        );
    }

    #[test]
    fn bus_unreachable_says_for_how_long() {
        let bus = |secs| summary(Unhealthy::BusUnreachable(Duration::from_secs(secs)));
        assert_eq!(bus(0), "Message bus unreachable for 1 minute");
        assert_eq!(bus(60), "Message bus unreachable for 1 minute");
        assert_eq!(bus(179), "Message bus unreachable for 2 minutes");
        assert_eq!(bus(180), "Message bus unreachable for 3 minutes");
        assert_eq!(bus(119 * 60), "Message bus unreachable for 119 minutes");
        assert_eq!(bus(120 * 60), "Message bus unreachable for 2 hours");
        assert_eq!(
            bus(47 * 3600 + 3599),
            "Message bus unreachable for 47 hours"
        );
        assert_eq!(bus(48 * 3600), "Message bus unreachable for 2 days");
    }

    #[test]
    fn every_summary_meets_the_protocol_format() {
        let reasons = [
            Unhealthy::Starting,
            Unhealthy::StartFailed,
            Unhealthy::Stopping,
            Unhealthy::StoreFailed,
            Unhealthy::WorkerSpawnFailed { x64_on_arm: false },
            Unhealthy::WorkerSpawnFailed { x64_on_arm: true },
            Unhealthy::PermissionsRefused(1),
            Unhealthy::PermissionsRefused(usize::MAX),
            Unhealthy::EventReaderFailed,
            Unhealthy::BusUnreachable(Duration::ZERO),
            Unhealthy::BusUnreachable(Duration::from_secs(3 * 60)),
            Unhealthy::BusUnreachable(Duration::MAX),
        ];
        for reason in reasons {
            let text = summary(reason);
            assert_eq!(check_format(&text), Ok(()), "{reason:?}: {text:?}");
        }
    }

    #[test]
    fn the_format_check_rejects_what_the_protocol_forbids() {
        assert!(check_format(&"x".repeat(HEALTH_SUMMARY_MAX_CHARS)).is_ok());
        assert!(check_format("Run `ck basal status`").is_ok());
        for bad in [
            "",
            "two\nlines",
            "a\ttab",
            "a {json} body",
            "a [list]",
            "`ck basal status` first",
            "Run `basal status`",
            "Run `ck a` and `ck b`",
        ] {
            assert!(check_format(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(check_format(&"x".repeat(HEALTH_SUMMARY_MAX_CHARS + 1)).is_err());
    }
}
