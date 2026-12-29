use super::*;
use crate::schedule::{ScheduledFlow, skips::fixture_skip, table, tick::fire_trigger_id};

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap()
}

fn fired(report: &TickReport) -> Vec<i64> {
    assert_eq!(report.new_runs().len(), report.admitted.len());
    report
        .admitted
        .iter()
        .map(|f| f.due.as_millisecond())
        .collect()
}

fn planned(
    tx: &Transaction,
    flow: &str,
    due: i64,
    version: i64,
    generation: Option<i64>,
) -> Result<()> {
    tx.execute(
        "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq,generation)
         VALUES (?1,?2,?3,?4,'{}',0,?5,?6)",
        params![flow, fire_trigger_id(at(due)), version, due, next_sequence(tx)?, generation],
    )?;
    Ok(())
}

#[test]
fn schedule_undo_plans_and_counts_only_uncovered_occurrences() {
    let f = Fixture::new("undo-plan-gaps");
    f.approve(
        "flow",
        1,
        1,
        json!({"schedule":{"interval":"1m","missed":"each","each_cap":2}}),
    );
    f.schema();
    f.store
        .write(|tx| {
            fixture_skip(
                tx,
                "flow",
                "first",
                Some(1),
                (Some(121_000), Some(121_000), 121_000),
            )?;
            fixture_skip(
                tx,
                "flow",
                "second",
                Some(1),
                (Some(241_000), Some(241_000), 241_000),
            )?;
            admission::set_draining(tx, true)
        })
        .unwrap();
    let report = tick(&f.path(Arc::new(NoHooks)), 301_000).unwrap();
    let [plan] = &report.planned[..] else {
        panic!("expected one plan");
    };
    let [first, gap, last] = &plan.fires[..] else {
        panic!("expected three fires, got {plan:?}");
    };
    assert_eq!(
        [first.due, gap.due, last.due],
        [at(61_000), at(181_000), at(301_000)]
    );
    assert_eq!(plan.next_due, Some(at(361_000)));
    for fire in [first, gap] {
        assert_eq!(
            fire.payload["catch_up"],
            json!({
                "policy":"each", "missed_count":2,
                "missed_window":{"first":at(61_000).to_string(),"last":at(181_000).to_string()}
            })
        );
    }
    assert_eq!(report.waiting, 3);
    assert_eq!(
        f.store
            .read(|c| Ok(c.query_row(
                "SELECT count(*) FROM schedule_fires WHERE generation=1",
                [],
                |r| r.get::<_, i64>(0)
            )?))
            .unwrap(),
        3
    );
}

#[test]
fn schedule_undo_keeps_the_exact_cron_tail_after_counting_stops_at_a_clock_change() {
    // At 01:00 UTC Madrid skips an hour in March and repeats it in October.
    // The skipped hour maps to just one fire. The repeated hour adds none.
    for (midnight, next_hour) in [("2026-03-29T00:00:00Z", 1), ("2026-10-25T00:00:00Z", 2)] {
        let zero = midnight.parse::<Timestamp>().unwrap().as_millisecond();
        let later = zero + next_hour * HOUR;
        let now = later + HOUR;
        let f = Fixture::new("undo-cron-tail");
        f.approve(
            "flow",
            1,
            1,
            json!({"schedule":{"cron":"*/30 * * * *","tz":"Europe/Madrid","missed":"each","each_cap":3}}),
        );
        f.schema();
        let first = zero - 2 * HOUR;
        f.store
            .write(|tx| {
                tx.execute(
                    "UPDATE schedules SET next_due_ms=?1 WHERE flow_id='flow'",
                    [first],
                )?;
                for (id, due) in [("before", zero - HOUR / 2), ("after", zero + HOUR / 2)] {
                    fixture_skip(tx, "flow", id, Some(1), (Some(due), Some(due), due))?;
                }
                Ok(())
            })
            .unwrap();
        let config = SchedulerConfig {
            count_limit: 3,
            ..Default::default()
        };
        let path = f.path(Arc::new(NoHooks));
        let report = path.tick_at(at(now), &config, &ctx(100)).unwrap();
        assert_eq!(fired(&report), [zero, later, later + HOUR / 2, now]);
        let plan = &report.planned[0];
        assert_eq!(plan.next_due, Some(at(now + HOUR / 2)));
        for fire in &plan.fires[..3] {
            let missed = &fire.payload["catch_up"];
            assert_eq!(missed["missed_count_is_lower_bound"], true);
            assert_eq!(missed["missed_count"], 2);
            assert_eq!(missed["missed_window"]["first"], at(first).to_string());
            assert_eq!(
                missed["missed_window"]["last"],
                at(now - HOUR / 2).to_string()
            );
        }
        assert!(plan.fires[3].payload.get("catch_up").is_none());
    }
}

#[test]
fn schedule_undo_admits_only_the_gap_and_earlier_generations_after_a_hold() {
    let f = Fixture::new("undo-held-gaps");
    f.approve(
        "flow",
        1,
        1,
        json!({"schedule":{"interval":"1h","missed":"each","each_cap":5}}),
    );
    f.schema();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE schedules SET generation=2, anchor_ms=2 WHERE flow_id='flow';
             UPDATE flows SET owner='agent_a' WHERE flow_id='flow';
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
             VALUES ('agent_a','archived','cut','file',1);",
            )?;
            for (due, version, generation) in [
                (2, 1, None),     // At the anchor: legacy, earlier generation.
                (3, 1, None),     // After the anchor and matching: current.
                (4, 1, Some(1)),  // Same version, different generation.
                (5, 2, None),     // Different version: legacy, earlier generation.
                (6, 1, Some(2)),  // Explicit current generation, before the window.
                (10, 1, Some(1)), // Every generation is skipped in the window.
                (25, 1, Some(2)), // Owed gap between the two windows.
                (35, 1, Some(1)), // A second skipped window, older generation.
            ] {
                planned(tx, "flow", due, version, generation)?;
            }
            fixture_skip(tx, "flow", "first", Some(2), (None, Some(10), 20))?;
            fixture_skip(tx, "flow", "second", Some(2), (Some(30), Some(30), 40))?;
            Ok(())
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    let before = f.store.read(|c| table::load(c, "flow")).unwrap();
    let held = tick(&path, 40).unwrap();
    assert!(held.admitted.is_empty());
    assert_eq!(f.count("schedule_fires"), 8);
    assert_eq!(f.store.read(|c| table::load(c, "flow")).unwrap(), before);
    assert_eq!(f.count("agent_move_holds"), 1);
    f.store
        .write(|tx| Ok(tx.execute("DELETE FROM agent_move_holds", [])?))
        .unwrap();
    let resumed = tick(&path, 40).unwrap();
    assert_eq!(fired(&resumed), [2, 4, 5, 25]);
    assert_eq!(resumed.waiting, 0);
    assert_eq!(f.count("trigger_inbox"), 4);
    assert_eq!(f.count("schedule_dropped"), 0);
    assert_eq!(f.count("tombstones"), 0);
}

#[test]
fn schedule_undo_replacement_retires_only_suppressed_debt_and_advances_generation() {
    let f = Fixture::new("undo-replacement");
    f.approve("flow", 1, 1, json!({"schedule":{"interval":"1h"}}));
    f.approve(
        "flow",
        2,
        1,
        json!({"schedule":{"interval":"1m","missed":"each"}}),
    );
    f.schema();
    f.store
        .write(|tx| {
            // The acquired hold defers both planning and admitting the new debt.
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a' WHERE flow_id='flow';
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
             VALUES ('agent_a','frozen','cut',NULL,1);",
            )?;
            planned(tx, "flow", 91_000, 2, None)?;
            planned(tx, "flow", 110_000, 2, Some(2))?;
            fixture_skip(
                tx,
                "flow",
                "undo",
                Some(2),
                (Some(80_000), Some(80_000), 130_000),
            )?;
            Ok(())
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    let held = tick(&path, 131_000).unwrap();
    assert_eq!(f.count("schedule_fires"), 2);
    assert!(held.planned.is_empty());
    assert!(held.admitted.is_empty());

    let mut definition = ScheduledFlow {
        flow_id: "flow".into(),
        version: 2,
        spec: serde_json::from_value(json!({"interval":"2m"})).unwrap(),
    };
    f.store
        .write(|tx| {
            tx.execute("DELETE FROM agent_move_holds", [])?;
            assert_eq!(
                table::rebind_instance(tx, &definition, at(131_000), &SchedulerConfig::default())?,
                schedule::Approval::Replaced {
                    previous_version: 2
                }
            );
            let row = table::load(tx, "flow")?.unwrap();
            assert_eq!(
                (row.version, row.generation, row.next_due),
                (2, 3, Some(at(251_000)))
            );
            assert_eq!(
                tx.query_row("SELECT due_ms,generation FROM schedule_fires", [], |r| Ok(
                    (r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)
                ))?,
                (61_000, 2)
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(f.count("undo_schedule_skips"), 0);
    assert_eq!(fired(&tick(&path, 131_000).unwrap()), [61_000]);
    assert_eq!(fired(&tick(&path, 251_000).unwrap()), [251_000]);

    definition.version = 1;
    f.store
        .write(|tx| {
            assert_eq!(
                table::approve_instance(tx, &definition, at(251_000), &SchedulerConfig::default())?,
                schedule::Approval::Replaced {
                    previous_version: 2
                }
            );
            let row = table::load(tx, "flow")?.unwrap();
            assert_eq!((row.version, row.generation), (1, 4));
            Ok(())
        })
        .unwrap();
}

#[test]
fn schedule_undo_enable_and_clock_back_keep_an_owed_gap() {
    let f = Fixture::new("undo-clock-gap");
    f.scheduled("flow");
    f.schema();
    f.store
        .write(|tx| {
            table::disable(tx, "flow", at(241_000))?;
            fixture_skip(tx, "flow", "first", Some(1), (None, Some(50_000), 121_000))?;
            fixture_skip(
                tx,
                "flow",
                "second",
                Some(1),
                (Some(200_000), Some(200_000), 241_000),
            )?;
            table::enable(tx, "flow", at(1_000))?;
            // Simulate a later write while the clock was ahead, without changing
            // which time remains owed. Repair may not revive the first window,
            // or skip the gap on account of the second window.
            tx.execute(
                "UPDATE schedules SET updated_at=241000 WHERE flow_id='flow'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(schedule_of(&f, "flow").0, 181_000);
    let path = f.path(Arc::new(NoHooks));
    assert!(fired(&tick(&path, 1_000).unwrap()).is_empty());
    assert_eq!(schedule_of(&f, "flow").0, 181_000);
    assert_eq!(fired(&tick(&path, 181_000).unwrap()), [181_000]);
    assert_eq!(schedule_of(&f, "flow").0, 301_000);
    f.store
        .write(|tx| {
            table::remove(tx, "flow")?;
            table::approve(
                tx,
                &ScheduledFlow {
                    flow_id: "flow".into(),
                    version: 1,
                    spec: serde_json::from_value(json!({"interval":"1m"})).unwrap(),
                },
                at(1_000),
                &SchedulerConfig::default(),
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.count("undo_schedule_skips"), 0);
    assert_eq!(fired(&tick(&path, 61_000).unwrap()), [61_000]);
}

#[test]
fn schedule_undo_creation_over_planned_only_debt_is_atomic() {
    let f = Fixture::new("undo-create-over-plans");
    f.event("flow");
    f.schema();
    f.store
        .write(|tx| {
            planned(tx, "flow", 61_000, 1, None)?;
            planned(tx, "flow", 70_000, 1, None)?;
            planned(tx, "flow", 85_000, 1, Some(4))?;
            fixture_skip(tx, "flow", "first", None, (None, Some(60_000), 65_000))?;
            fixture_skip(tx, "flow", "second", None, (None, Some(80_000), 90_000))?;
            tx.execute_batch(
                "CREATE TRIGGER fail_schedule_creation BEFORE INSERT ON schedules
             BEGIN SELECT RAISE(ABORT, 'fixture failed schedule insertion'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let create = || {
        f.store.write(|tx| {
            table::approve(
                tx,
                &ScheduledFlow {
                    flow_id: "flow".into(),
                    version: 1,
                    spec: serde_json::from_value(json!({"interval":"1m"})).unwrap(),
                },
                at(1_000),
                &SchedulerConfig::default(),
            )
        })
    };
    let error = create().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fixture failed schedule insertion")
    );
    assert_eq!(f.count("schedules"), 0);
    assert_eq!(f.count("schedule_fires"), 3);
    assert_eq!(f.count("undo_schedule_skips"), 2);

    f.store
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail_schedule_creation")?))
        .unwrap();
    assert_eq!(create().unwrap(), schedule::Approval::Created);
    assert_eq!(f.count("undo_schedule_skips"), 0);
    f.store
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT due_ms,generation FROM schedule_fires", [], |r| Ok(
                    (r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)
                ))?,
                (70_000, 4)
            );
            let row = table::load(c, "flow")?.unwrap();
            assert_eq!((row.generation, row.next_due), (5, Some(at(61_000))));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        fired(&tick(&f.path(Arc::new(NoHooks)), 61_000).unwrap()),
        [70_000, 61_000]
    );
}

#[test]
fn schedule_undo_zone_repair_preserves_a_promised_time_in_a_gap() {
    let f = Fixture::new("undo-zone-gap");
    f.approve(
        "flow",
        1,
        1,
        json!({"schedule":{"cron":"0 9 * * *","tz":"UTC"}}),
    );
    f.schema();
    let owed = DAY + 10 * HOUR;
    let cutoff = 2 * DAY + 9 * HOUR;
    by_older_rules(&f, "flow", owed, None, cutoff);
    f.store
        .write(|tx| {
            fixture_skip(tx, "flow", "first", Some(1), (None, Some(1), 9 * HOUR))?;
            fixture_skip(
                tx,
                "flow",
                "second",
                Some(1),
                (Some(2 * DAY + 8 * HOUR), Some(2 * DAY + 8 * HOUR), cutoff),
            )?;
            Ok(())
        })
        .unwrap();
    table::follow_zone_data(&f.store, "new-fixture-rules", at(8 * HOUR)).unwrap();
    assert_eq!(schedule_of(&f, "flow").0, owed);
    let path = f.path(Arc::new(NoHooks));
    assert!(fired(&tick(&path, 8 * HOUR).unwrap()).is_empty());
    assert_eq!(schedule_of(&f, "flow").0, owed);
    assert_eq!(fired(&tick(&path, owed).unwrap()), [owed]);
    assert_eq!(schedule_of(&f, "flow").0, 3 * DAY + 9 * HOUR);
}
