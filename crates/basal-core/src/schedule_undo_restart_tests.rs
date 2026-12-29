use super::*;

#[test]
fn schedule_undo_restart_with_new_zone_rules_and_clock_below_cutoff() {
    const HOUR: i64 = 3_600_000;
    const DAY: i64 = 24 * HOUR;
    let f = Fixture::new(false);
    f.install(
        "timer",
        1,
        json!({"trigger":{"schedule":{"cron":"0 9 * * *","tz":"UTC"}}}),
    );
    let cutoff = 2 * DAY + 9 * HOUR;
    let first_later = 3 * DAY + 9 * HOUR;
    f.rt.store()
        .write(|tx| {
            crate::schedule::skips::fixture_skip(
                tx,
                "timer",
                "undo",
                Some(1),
                (Some(DAY + 8 * HOUR), Some(DAY + 8 * HOUR), cutoff),
            )?;
            // Undo already advanced this schedule past the cutoff under older
            // rules, which computed the time on the next day an hour later.
            tx.execute(
                "UPDATE schedules SET next_due_ms=?1,updated_at=?2 WHERE flow_id='timer'",
                (first_later + HOUR, cutoff),
            )?;
            tx.execute(
                "UPDATE meta SET value='older-zone-rules' WHERE key='schedule_zone_data'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.clock.set(8 * HOUR);
    let f = f.restart();
    let scheduler = f.rt.scheduler().unwrap();
    let next_due = || {
        scheduler
            .schedule("timer")
            .unwrap()
            .unwrap()
            .next_due
            .unwrap()
            .as_millisecond()
    };
    assert_eq!(next_due(), first_later);
    // The clock is still far below the cutoff and would normally trigger repair.
    let stamp = |ms| jiff::Timestamp::from_millisecond(ms).unwrap();
    assert!(
        scheduler
            .tick_at(stamp(9 * HOUR))
            .unwrap()
            .admitted
            .is_empty()
    );
    assert_eq!(next_due(), first_later);
    let report = scheduler.tick_at(stamp(first_later)).unwrap();
    assert_eq!(report.new_runs().len(), 1);
    assert_eq!(report.admitted[0].due, stamp(first_later));
}
