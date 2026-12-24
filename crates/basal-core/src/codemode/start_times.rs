//! How long each step of a program's start took, for one log line per program.

use std::time::{Duration, Instant};

/// A start slower than this is logged as a warning. It takes about a tenth of
/// a second when nothing is in its way.
const SLOW_START: Duration = Duration::from_secs(1);

/// The steps overlap: the worker starts while the scope is opened, so they add
/// up to more than the whole.
#[derive(Debug, Clone)]
pub(super) struct StartTimes {
    /// When the call arrived that asks for the program.
    pub asked_at: Instant,
    /// Until the run had its row, with the wait for a free slot.
    pub slot: Duration,
    /// Core's answer to the scope open.
    pub open: Duration,
    /// The daemon's confirmation of that scope.
    pub confirm: Duration,
    /// Everything read from providers before the start.
    pub tool_lists: Duration,
    /// The provider that took longest to give its tool list, if one was asked.
    pub slowest: Option<(String, Duration)>,
}

impl StartTimes {
    pub fn since(asked_at: Instant) -> Self {
        Self {
            asked_at,
            slot: Duration::ZERO,
            open: Duration::ZERO,
            confirm: Duration::ZERO,
            tool_lists: Duration::ZERO,
            slowest: None,
        }
    }

    /// Logs the line for a program that starts now. `worker` is how long its
    /// worker took to be ready.
    pub fn log(&self, run_id: &str, worker: Duration) {
        self.log_total(run_id, worker, self.asked_at.elapsed());
    }

    fn log_total(&self, run_id: &str, worker: Duration, total: Duration) {
        let ms = |step: Duration| u64::try_from(step.as_millis()).unwrap_or(u64::MAX);
        macro_rules! line {
            ($level:ident, $message:literal) => {
                tracing::$level!(
                    run_id,
                    total_ms = ms(total),
                    slot_ms = ms(self.slot),
                    open_ms = ms(self.open),
                    confirm_ms = ms(self.confirm),
                    tool_lists_ms = ms(self.tool_lists),
                    slowest_module = self.slowest.as_ref().map(|(module, _)| module.as_str()),
                    slowest_module_ms = self.slowest.as_ref().map(|(_, took)| ms(*took)),
                    worker_ms = ms(worker),
                    $message
                )
            };
        }
        if total > SLOW_START {
            line!(warn, "slow program start");
        } else {
            line!(debug, "program start");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use basal_host::test_support::logs::CapturedLogs;

    #[test]
    fn a_start_over_one_second_warns_with_every_step() {
        let times = StartTimes {
            slot: Duration::from_millis(1),
            open: Duration::from_millis(700),
            confirm: Duration::from_millis(3),
            tool_lists: Duration::from_millis(290),
            slowest: Some(("notes".into(), Duration::from_millis(280))),
            ..StartTimes::since(Instant::now())
        };
        let logs = CapturedLogs::new();
        times.log_total("r", Duration::from_millis(17), Duration::from_millis(1_001));
        times.log_total("r", Duration::from_millis(17), Duration::from_millis(1_000));
        let lines = logs.0.lock().unwrap();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(lines[0].0, tracing::Level::WARN);
        assert!(lines[0].1.contains("slow program start"));
        assert_eq!(lines[1].0, tracing::Level::DEBUG);
        for field in [
            "run_id=\"r\"",
            "total_ms=1001",
            "slot_ms=1;",
            "open_ms=700",
            "confirm_ms=3;",
            "tool_lists_ms=290",
            "slowest_module=\"notes\"",
            "slowest_module_ms=280",
            "worker_ms=17",
        ] {
            assert!(lines[0].1.contains(field), "no {field}: {}", lines[0].1);
        }
    }
}
