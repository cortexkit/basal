use super::*;

#[test]
fn schedule_undo_apply_clock_put_back_with_active_and_enabled_repeaters() {
    let operator = Actor::Operator("operator".into());
    for paused in [false, true] {
        let f = runtime(1_000);
        let rt = &f.rt;
        approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
        if paused {
            assert!(
                rt.disable_flow("timer", &operator, "operator pause")
                    .unwrap()
            );
        }
        let state = stored(rt, "timer").0.state;
        rt.config().clock.set(181_000);
        apply(rt, "exchange", &used("restore", 181_000, 181_000));
        assert_eq!(stored(rt, "timer").0.state, state);
        assert_eq!(stored(rt, "timer").0.next_due, Some(at(241_000)));
        assert!(fire_times(rt, 1_000).is_empty());
        if paused {
            assert!(rt.enable_flow_as("timer", &operator).unwrap());
        }
        assert!(fire_times(rt, 181_000).is_empty());
        assert_eq!(stored(rt, "timer").0.next_due, Some(at(241_000)));
        assert_eq!(fire_times(rt, 241_000), [241_000]);
    }
}

#[test]
fn schedule_undo_apply_planned_only_preserves_uncovered_fires() {
    let f = runtime(1_000);
    let rt = &f.rt;
    approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
    rt.store()
        .write(|tx| {
            // The approved flow has only planned debt, not a cursor to repair.
            tx.execute("DELETE FROM schedules WHERE flow_id='timer'", [])?;
            for due in [10_000, 61_000, 121_000, 130_000] {
                plan(tx, "timer", due, 1, None)?;
            }
            Ok(())
        })
        .unwrap();
    apply(rt, "exchange", &used("restore", 61_000, 121_000));
    assert_eq!(skips(rt, "timer"), [(None, None, Some(61_000), 121_000)]);
    assert_eq!(fire_times(rt, 130_000), [10_000, 130_000]);
}

#[test]
fn schedule_undo_apply_removed_schedule_stays_gone_and_recreation_fires() {
    let f = runtime(1_000);
    let rt = &f.rt;
    approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
    apply(rt, "exchange", &used("restore", 61_000, 121_000));
    assert!(!skips(rt, "timer").is_empty());
    rt.store()
        .write(|tx| {
            assert!(table::remove(tx, "timer")?);
            Ok(())
        })
        .unwrap();
    assert!(skips(rt, "timer").is_empty());
    apply(rt, "later", &used("later-restore", 130_000, 181_000));
    assert!(skips(rt, "timer").is_empty());
    assert!(fire_times(rt, 181_000).is_empty());

    // A replacement counts from its own approval, even with the clock back
    // inside the earlier Undo window.
    rt.config().clock.set(2_000);
    approve_version(rt, "timer", 2, json!({"interval":"1m"}));
    assert_eq!(fire_times(rt, 62_000), [62_000]);
}
