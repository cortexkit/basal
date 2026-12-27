//! The one-line health summary shown to a person.
//!
//! The daemon relays a module's health `summary` to people as is, so it must
//! read as plain words, not as the operator `detail` code beside it. The
//! protocol limits it to one line of at most 200 characters with no control
//! characters, no `{` or `[`, and no backticks except one trailing `ck …`
//! command. A healthy module sends none.

use std::time::Duration;

/// Why basal is not healthy, as far as a person needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unhealthy {
    /// The store is still being opened after start.
    Starting,
    /// The store could not be opened; the process exits so supervision
    /// restarts it.
    StartFailed,
    /// The module is shutting down.
    Stopping,
    /// A storage error was recorded as fatal; the process exits so recovery
    /// runs on restart.
    StoreFailed,
    /// The worker pool could not start a worker process.
    WorkerSpawnFailed { x64_on_arm: bool },
    /// The daemon refused to register the permissions of this many automations.
    PermissionsRefused(usize),
    /// The bus event reader stopped on its own error and is retrying.
    EventReaderFailed,
    /// The message bus has been unreachable for this long.
    BusUnreachable(Duration),
}

/// The sentence for `reason`, or none when basal is healthy.
pub(crate) fn health_summary(reason: Option<Unhealthy>) -> Option<String> {
    let text = match reason? {
        Unhealthy::Starting => "Starting up: opening its store".to_owned(),
        Unhealthy::StartFailed => "Could not open its store; restarting".to_owned(),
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
    use subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS;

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
            "Could not open its store; restarting"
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
