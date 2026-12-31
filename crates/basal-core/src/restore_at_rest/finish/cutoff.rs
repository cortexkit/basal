use super::{
    Clock, FinishDecision, FinishOutcome, INPUTS, ReleaseChoice, SqlValue, TIMER_DUE,
    WATERMARK_KEY, add_flow, binding, current_review, finish, json, open, prepare, review, seeded,
    serving, snapshot_without_lease,
};
use crate::{
    events::restore,
    schedule::table::{self, ScheduleState},
};

#[test]
fn expiry_stays_recorded_but_the_event_floor_cannot_be_ahead_of_the_clock() {
    const HIGHER_FLOOR: i64 = 80_000;
    for now in [40_000, 60_000] {
        let mut f = seeded("finish-clock-cutoff", true);
        f.store()
            .write(|tx| {
                for (flow, floor) in [("lower-floor", 10_000), ("higher-floor", HIGHER_FLOOR)] {
                    add_flow(tx, flow, "own", Some("operator:person"), false);
                    binding::save_meta(tx, &restore::key(flow), &floor.to_string())?;
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(prepare(f.store(), INPUTS).unwrap().held_flow_ids, ["timer"]);
        let store = serving(&mut f);
        let clock = Clock::manual(INPUTS.read_at_ms);
        store.set_clock(clock.clone());
        let (original, findings) = current_review(&store);
        assert!(original.would_resume().contains("timer"));
        let mut expected = snapshot_without_lease(&store);

        // Only finish observes the crossing, so no review read can save it first.
        clock.set(TIMER_DUE + 1);
        assert_eq!(
            finish(
                &store,
                INPUTS.run_id,
                FinishDecision::Reviewed {
                    review_id: original.review_id(),
                    choice: ReleaseChoice::SwitchBackOn,
                    findings: &findings,
                }
            )
            .unwrap(),
            FinishOutcome::Changed
        );
        drop(store);

        let reopened = open(f.root()).unwrap();
        reopened.set_clock(Clock::manual(now));
        let saved = reopened
            .read(|conn| binding::meta(conn, WATERMARK_KEY))
            .unwrap()
            .unwrap();
        let watermark_row = expected
            .iter_mut()
            .find(|(table, _)| table == "meta")
            .unwrap()
            .1
            .iter_mut()
            .find(|row| row[0] == SqlValue::Text(WATERMARK_KEY.into()))
            .unwrap();
        let SqlValue::Text(original_watermark) = &watermark_row[1] else {
            panic!("expected a text watermark");
        };
        let previous: serde_json::Value = serde_json::from_str(original_watermark).unwrap();
        let persisted: serde_json::Value = serde_json::from_str(&saved).unwrap();
        assert_eq!(previous["cutoff"], json!(null));
        assert_eq!(persisted["cutoff"], json!(TIMER_DUE));
        let mut updated = previous;
        updated["cutoff"] = json!(TIMER_DUE);
        // Changing the cutoff also changes the record's checksum.
        assert_ne!(updated["checksum"], persisted["checksum"]);
        updated["checksum"] = persisted["checksum"].clone();
        assert_eq!(updated, persisted);
        watermark_row[1] = SqlValue::Text(saved);
        assert_eq!(snapshot_without_lease(&reopened), expected);

        let (fresh, findings) = current_review(&reopened);
        assert_ne!(fresh.review_id(), original.review_id());
        assert_eq!(fresh.status()["restore"]["missed"], 1);
        assert!(fresh.would_resume().is_empty());
        assert_eq!(
            review::read_store(&reopened)
                .unwrap()
                .unwrap()
                .effective_cutoff(),
            TIMER_DUE
        );
        assert!(matches!(
            finish(
                &reopened,
                INPUTS.run_id,
                FinishDecision::Reviewed {
                    review_id: fresh.review_id(),
                    choice: ReleaseChoice::SwitchBackOn,
                    findings: &findings,
                }
            )
            .unwrap(),
            FinishOutcome::Recorded { receipt: Some(_) }
        ));
        drop(reopened);

        let released = open(f.root()).unwrap();
        released
            .read(|conn| {
                assert_eq!(
                    table::load(conn, "timer")?.unwrap().state,
                    ScheduleState::Disabled
                );
                assert_eq!(
                    conn.query_row("SELECT state FROM flows WHERE flow_id='timer'", [], |row| {
                        row.get::<_, String>(0)
                    },)?,
                    "disabled"
                );
                for flow in ["timer", "lower-floor", "higher-floor"] {
                    assert_eq!(
                        binding::meta(conn, &restore::key(flow))?,
                        Some(now.to_string()),
                        "{flow} at {now}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn correcting_the_placement_clock_restores_an_upcoming_one_shot() {
    let mut f = seeded("finish-corrected-placement", true);
    let inputs = crate::restore_at_rest::Inputs {
        restored_at_ms: TIMER_DUE + 90_000,
        ..INPUTS
    };
    let summary = prepare(f.store(), inputs).unwrap();
    assert_eq!(summary.counts.reminders_not_started, 1);
    let store = serving(&mut f);
    let (review, findings) = current_review(&store);
    assert_eq!(review.status()["restore"]["missed"], 0);
    assert!(review.would_resume().contains("timer"));
    assert!(matches!(
        finish(
            &store,
            inputs.run_id,
            FinishDecision::Reviewed {
                choice: ReleaseChoice::SwitchBackOn,
                review_id: review.review_id(),
                findings: &findings,
            }
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    store
        .read(|conn| {
            let timer = table::load(conn, "timer")?.unwrap();
            assert_eq!(timer.state, ScheduleState::Active);
            assert_eq!(timer.next_due.unwrap().as_millisecond(), TIMER_DUE);
            assert_eq!(
                binding::meta(conn, &restore::key("timer"))?,
                Some(INPUTS.read_at_ms.to_string())
            );
            Ok(())
        })
        .unwrap();
}
