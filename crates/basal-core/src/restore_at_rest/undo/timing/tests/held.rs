use super::*;

fn hold(tx: &Transaction<'_>, kind: &str) -> Result<()> {
    let holder = (kind != "frozen").then_some("destination");
    tx.execute(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
         SELECT COALESCE(owner,'operator'),?1,'cut',?2,1000 FROM flows WHERE flow_id='timer'",
        params![kind, holder],
    )?;
    assert!(crate::agent_move::flow_held(tx, "timer")?);
    Ok(())
}

fn unhold(rt: &Runtime) {
    rt.store()
        .write(|tx| Ok(tx.execute("DELETE FROM agent_move_holds", [])?))
        .unwrap();
}

fn cut_rows(rt: &Runtime) -> Vec<Vec<rusqlite::types::Value>> {
    rt.store()
        .read(|c| {
            let mut rows = Vec::new();
            for sql in [
                "SELECT * FROM schedules WHERE flow_id='timer'",
                "SELECT * FROM schedule_fires WHERE flow_id='timer' ORDER BY seq",
                "SELECT * FROM installs WHERE flow_id='timer' ORDER BY version",
                "SELECT * FROM flows WHERE flow_id='timer'",
                "SELECT * FROM agent_move_holds ORDER BY agent_id",
            ] {
                let mut stmt = c.prepare(sql)?;
                let columns = stmt.column_count();
                for row in stmt.query_map([], |r| (0..columns).map(|i| r.get(i)).collect())? {
                    rows.push(row?);
                }
            }
            Ok(rows)
        })
        .unwrap()
}

#[test]
fn schedule_undo_apply_all_hold_kinds_keep_exact_windows_and_cut_rows() {
    for kind in ["frozen", "moved", "archived"] {
        let f = runtime(1);
        let rt = &f.rt;
        approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
        rt.store()
            .write(|tx| {
                hold(tx, kind)?;
                for due in [15, 25, 35] {
                    plan(tx, "timer", due, 1, Some(1))?;
                }
                Ok(())
            })
            .unwrap();
        let before = cut_rows(rt);
        apply(rt, "first", &used("restore-first", 10, 20));
        apply(rt, "second", &used("restore-second", 30, 40));
        assert_eq!(
            skips(rt, "timer"),
            [
                (Some(1), Some(10), Some(10), 20),
                (Some(1), Some(30), Some(30), 40),
            ],
            "{kind}"
        );
        // Even a regular fire that is due while held cannot plan or run.
        let held = tick(rt, 60_000);
        assert!(
            held.planned.is_empty() && held.admitted.is_empty(),
            "{kind}"
        );
        assert_eq!(cut_rows(rt), before, "{kind}");

        unhold(rt);
        assert_eq!(fire_times(rt, 40), [25], "{kind}");
        assert_eq!(fire_times(rt, 60_000), [60_000], "{kind}");
    }
}

#[test]
fn schedule_undo_apply_mixed_debt_before_new_approval_and_first_tick() {
    for held in [false, true] {
        let f = runtime(1_000);
        let rt = &f.rt;
        approve(
            rt,
            "timer",
            json!({"interval":"2m","missed":"each","each_cap":8}),
        );
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE schedules SET generation=3 WHERE flow_id='timer'",
                    [],
                )?;
                if held {
                    hold(tx, "frozen")?;
                }
                for (due, version, generation) in [
                    (1_000, 1, None),      // Legacy fire at the anchor: earlier spec.
                    (2_000, 1, None),      // Legacy fire after the anchor: current spec.
                    (3_000, 1, Some(2)),   // Tagged earlier spec, same version.
                    (4_000, 2, None),      // Legacy, a different version.
                    (5_000, 2, Some(1)),   // Tagged, a different version.
                    (6_000, 1, Some(3)),   // Tagged earlier due from the current spec.
                    (120_999, 1, Some(2)), // Earlier spec, outside the lower bound.
                    (121_000, 2, Some(1)), // Different version, at the lower bound.
                    (125_000, 1, None),    // Current legacy, at the cutoff.
                ] {
                    plan(tx, "timer", due, version, generation)?;
                }
                Ok(())
            })
            .unwrap();
        let before = cut_rows(rt);
        apply(rt, "exchange", &used("restore", 121_000, 125_000));
        assert_eq!(
            skips(rt, "timer"),
            [(Some(3), None, Some(121_000), 125_000)]
        );
        if held {
            assert_eq!(cut_rows(rt), before);
            unhold(rt);
        }

        // Approval plans the old schedule before retirement, with no scheduler
        // tick yet to have cleaned up the held owner's queued fires.
        rt.config().clock.set(125_000);
        approve_version(
            rt,
            "timer",
            2,
            json!({"interval":"1m","missed":"each","each_cap":8}),
        );
        assert!(skips(rt, "timer").is_empty());
        assert_eq!(stored(rt, "timer").0.generation, 4);
        assert_eq!(
            fire_times(rt, 125_000),
            [1_000, 3_000, 4_000, 5_000, 120_999]
        );
        assert_eq!(fire_times(rt, 185_000), [185_000]);
        rt.store()
            .read(|c| {
                let versions = c
                    .prepare("SELECT DISTINCT flow_version FROM live_runs WHERE flow_id='timer'")?
                    .query_map([], |r| r.get::<_, u32>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(versions, [2]);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn schedule_undo_apply_held_repeating_catch_up_counts_only_owed_times() {
    for (policy, expected) in [
        ("each", &[181_000, 241_000, 301_000][..]),
        ("once", &[241_000, 301_000]),
        ("skip", &[301_000]),
    ] {
        let f = runtime(1_000);
        let rt = &f.rt;
        approve(rt, "timer", json!({"interval":"1m","missed":policy}));
        rt.store().write(|tx| hold(tx, "frozen")).unwrap();
        let before = stored(rt, "timer");
        apply(rt, "exchange", &used("restore", 61_000, 121_000));
        assert_eq!(stored(rt, "timer"), before);
        unhold(rt);

        let report = tick(rt, 301_000);
        assert_eq!(report.new_runs().len(), expected.len(), "{policy}");
        let [plan] = &report.planned[..] else {
            panic!("expected one plan for {policy}");
        };
        let due: Vec<_> = plan
            .fires
            .iter()
            .map(|fire| fire.due.as_millisecond())
            .collect();
        assert_eq!(due, expected, "{policy}");
        for fire in &plan.fires[..plan.fires.len() - 1] {
            assert_eq!(
                fire.payload["catch_up"],
                json!({
                    "policy": policy,
                    "missed_count": 2,
                    "missed_window": {"first": at(181_000).to_string(), "last": at(241_000).to_string()}
                })
            );
        }
        assert!(plan.fires.last().unwrap().payload.get("catch_up").is_none());
    }
}

#[test]
fn schedule_undo_apply_clock_repair_does_not_reclassify_earlier_legacy_debt() {
    for (planned_version, anchor, next_due) in [(1, 600_000, 720_000), (2, 1_000, 661_000)] {
        let f = runtime(600_000);
        let rt = &f.rt;
        approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
        rt.store()
            .write(|tx| {
                hold(tx, "frozen")?;
                plan(tx, "timer", 540_000, planned_version, None)?;
                Ok(())
            })
            .unwrap();
        apply(rt, "exchange", &used("restore", 660_000, 660_000));
        assert_eq!(
            skips(rt, "timer"),
            [(Some(1), None, Some(660_000), 660_000)]
        );
        assert_eq!(stored(rt, "timer").0.next_due, Some(at(660_000)));
        unhold(rt);

        // Keep the fire queued during repair. A matching version must keep
        // the anchor to preserve this debt; a different version need not.
        let draining = |on| {
            rt.store()
                .write(|tx| crate::admission::set_draining(tx, on))
                .unwrap();
        };
        draining(true);
        assert!(tick(rt, 1_000).new_runs().is_empty());
        draining(false);
        assert_eq!(fire_times(rt, 1_000), [540_000]);
        let (row, _) = stored(rt, "timer");
        assert_eq!((row.anchor, row.next_due), (at(anchor), Some(at(next_due))));
        assert!(fire_times(rt, 1_000).is_empty());
        assert_eq!(fire_times(rt, next_due), [next_due]);
    }
}

#[test]
fn schedule_undo_apply_later_exchange_keeps_pre_anchor_legacy_debt() {
    let f = runtime(600_000);
    let rt = &f.rt;
    approve(rt, "timer", json!({"interval":"1m","missed":"each"}));
    rt.store()
        .write(|tx| {
            plan(tx, "timer", 540_000, 1, None)?;
            crate::admission::set_draining(tx, true)
        })
        .unwrap();
    let first = UndoEffects::never_started("first-restore", 600_000, 610_000).unwrap();
    apply(rt, "first", &first.effects);
    assert!(skips(rt, "timer").is_empty());

    let repair = tick(rt, 1_000);
    assert!(repair.new_runs().is_empty());
    assert_eq!(repair.waiting, 1);

    // Both possible anchors have a regular occurrence in this window. Only
    // the original anchor still distinguishes the queued fire as earlier debt.
    apply(rt, "second", &used("second-restore", 660_000, 661_000));
    rt.store()
        .write(|tx| crate::admission::set_draining(tx, false))
        .unwrap();

    assert_eq!(fire_times(rt, 661_000), [540_000]);
    assert!(fire_times(rt, 661_000).is_empty());
    let (row, _) = stored(rt, "timer");
    assert_eq!(row.anchor, at(600_000));
    assert_eq!(row.next_due, Some(at(720_000)));
    assert_eq!(fire_times(rt, 720_000), [720_000]);
}
