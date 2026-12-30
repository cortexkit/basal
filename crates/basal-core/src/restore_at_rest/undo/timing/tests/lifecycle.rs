use super::*;

const NOW: i64 = 1_000_000;
const DUE: i64 = NOW + 3_600_000;

#[test]
fn schedule_undo_apply_one_time_close_is_specific_to_template_instances() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, false);
    let instance = instantiate_reminder(rt, DUE);
    approve(rt, "plain-at", json!({"interval":"1h"}));
    // Intake requires a template parameter for `at`. Exercise the persisted
    // non-template shape directly: Undo reads schedules, not install requests.
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET spec=?1,next_due_ms=?2 WHERE flow_id='plain-at'",
                params![json!({"at":at(DUE).to_string()}).to_string(), DUE],
            )?;
            Ok(())
        })
        .unwrap();

    apply(rt, "used", &used("restore", DUE, DUE));

    let notices = lifecycle(rt);
    assert_eq!(notices.len(), 2);
    assert_eq!(notices[1].0, "flow_instance_ended");
    assert_eq!(notices[1].1["flow_id"], instance);
    assert_eq!(notices[1].1["fire_is_due"], false);
    assert_eq!(rt.live_instances().unwrap()["instances"], json!([]));
    let plain = stored(rt, "plain-at").0;
    assert_eq!(plain.state, schedule::ScheduleState::Active);
    assert_eq!(plain.next_due, None);
    assert!(fire_times(rt, DUE).is_empty());
}

#[test]
fn schedule_undo_apply_unused_keeps_one_time_reminder_due() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, true);
    let flow = instantiate_reminder(rt, DUE);
    let before = stored(rt, &flow);
    let notices = lifecycle(rt);
    let unused = UndoEffects::never_started("restore", DUE, DUE + 1).unwrap();
    assert_eq!(
        apply_exchange(rt, "unused", &unused.effects),
        ApplyOutcome::Applied
    );
    assert_eq!(stored(rt, &flow), before);
    assert!(skips(rt, &flow).is_empty());
    assert_eq!(lifecycle(rt), notices);
    assert_eq!(fire_times(rt, DUE + 1), [DUE]);
}

#[test]
fn schedule_undo_apply_one_shot_with_uncovered_plan_stays_open() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, true);
    let flow = instantiate_reminder(rt, DUE);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET generation=2 WHERE flow_id=?1",
                [&flow],
            )?;
            plan(tx, &flow, DUE - 1, 1, Some(1))
        })
        .unwrap();
    let notices = lifecycle(rt);

    apply(rt, "used", &used("restore", DUE, DUE));

    let row = stored(rt, &flow).0;
    assert_eq!(row.state, schedule::ScheduleState::Active);
    assert_eq!(row.next_due, None);
    assert_eq!(lifecycle(rt), notices);
    assert_eq!(
        rt.live_instances().unwrap()["instances"][0]["flow_id"],
        flow
    );
    assert_eq!(rt.store().read(|c| planned(c, &flow)).unwrap(), [DUE - 1]);
    assert_eq!(fire_times(rt, DUE), [DUE - 1]);
}

#[test]
fn schedule_undo_apply_one_shot_with_live_run_stays_open() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, true);
    let flow = instantiate_reminder(rt, DUE);
    // An earlier planned fire is already running when Undo skips the cursor.
    rt.store()
        .write(|tx| plan(tx, &flow, DUE - 1, 1, Some(1)))
        .unwrap();
    assert_eq!(fire_times(rt, DUE - 1), [DUE - 1]);
    let run = |c: &Connection| {
        Ok(c.query_row(
            "SELECT run_id FROM live_runs WHERE flow_id=?1",
            [&flow],
            |r| r.get::<_, String>(0),
        )?)
    };
    let admitted = rt.store().read(run).unwrap();
    let notices = lifecycle(rt);
    assert_eq!(stored(rt, &flow).0.next_due, Some(at(DUE)));

    apply(rt, "used", &used("restore", DUE, DUE));

    assert_eq!(rt.store().read(run).unwrap(), admitted);
    assert_eq!(stored(rt, &flow).0.state, schedule::ScheduleState::Active);
    assert_eq!(stored(rt, &flow).0.next_due, None);
    assert_eq!(
        rt.live_instances().unwrap()["instances"][0]["flow_id"],
        flow
    );
    assert_eq!(lifecycle(rt), notices);
}

#[test]
fn schedule_undo_apply_admitted_one_shot_is_not_a_skipped_plan() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, true);
    let flow = instantiate_reminder(rt, DUE);
    assert_eq!(fire_times(rt, DUE), [DUE]);
    let before = stored(rt, &flow);
    assert_eq!(before.0.next_due, None);
    assert!(rt.store().read(|c| planned(c, &flow)).unwrap().is_empty());
    let notices = lifecycle(rt);

    apply(rt, "used", &used("restore", DUE, DUE));

    assert_eq!(stored(rt, &flow), before);
    assert_eq!(
        rt.live_instances().unwrap()["instances"][0]["flow_id"],
        flow
    );
    assert_eq!(lifecycle(rt), notices);
    assert!(fire_times(rt, DUE + 1).is_empty());
}

#[test]
fn schedule_undo_apply_one_shot_leaves_expiry_to_the_normal_pass() {
    let f = runtime(NOW);
    let rt = &f.rt;
    register_reminder(rt, true);
    let skipped = instantiate_reminder(rt, DUE);
    let expired_in_window = instantiate_reminder(rt, DUE + 1);
    let expired_outside_window = instantiate_reminder(rt, DUE - 1);
    let cutoff = DUE + 1;
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE template_instances SET expires_at=?1 WHERE flow_id IN (?2,?3)",
                params![cutoff, expired_in_window, expired_outside_window],
            )?;
            Ok(())
        })
        .unwrap();
    let outside = stored(rt, &expired_outside_window);

    apply(rt, "used", &used("restore", DUE, cutoff));

    let notices = lifecycle(rt);
    assert_eq!(notices.len(), 4);
    assert_eq!(notices[3].0, "flow_instance_ended");
    assert_eq!(notices[3].1["flow_id"], skipped);
    assert_eq!(stored(rt, &expired_outside_window), outside);
    assert_eq!(
        stored(rt, &expired_in_window).0.state,
        schedule::ScheduleState::Active
    );
    assert!(fire_times(rt, cutoff).is_empty());
    let notices = lifecycle(rt);
    assert_eq!(notices.len(), 6);
    for (name, body) in &notices[4..] {
        assert_eq!(name, "flow_instance_expired");
        let flow = body["flow_id"].as_str().unwrap();
        assert!(flow == expired_in_window || flow == expired_outside_window);
    }
    assert_ne!(notices[4].1["flow_id"], notices[5].1["flow_id"]);
}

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
