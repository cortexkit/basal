use std::sync::Arc;

use jiff::Timestamp;
use rusqlite::{Connection, Transaction, params};
use serde_json::{Value, json};

use super::super::{ApplyInputs, ApplyOutcome, ReplacementUse, Requests, UndoEffects, capture};
use super::apply_in_tx;
use crate::restore_at_rest::{Inputs, interrupted::tests::Fixture, prepare};
use crate::runtime_authorization_regressions::TestRuntime;
use crate::schedule::{self, ScheduleRow, table};
use crate::{Actor, Clock, InstallGate, InstallRequest, Result, Runtime};

mod held;
mod lifecycle;

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap()
}

fn millis(timestamp: &str) -> i64 {
    timestamp.parse::<Timestamp>().unwrap().as_millisecond()
}

fn runtime(now: i64) -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(now);
    config.install_gate = InstallGate::Off;
    f
}

fn approve(rt: &Runtime, flow: &str, schedule: Value) {
    approve_version(rt, flow, 1, schedule);
}

fn approve_version(rt: &Runtime, flow: &str, version: u32, schedule: Value) {
    let mut manifest = json!({
        "id":flow,"version":version,"purpose":"Test a timer.",
        "explanation":"Exercises the timer's stored schedule.",
        "trigger":{"schedule":schedule}
    });
    if version > 1 {
        manifest["changes"] = json!("Runs on the new schedule.");
    }
    let installed = rt
        .install(&InstallRequest {
            script: "return true;".into(),
            manifest: manifest.to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    rt.approve(flow, version, &installed.code_hash, "approval")
        .unwrap();
}

fn used(run: &str, restored: i64, undone: i64) -> UndoEffects {
    UndoEffects::from_parts(
        run.into(),
        restored,
        undone,
        ReplacementUse::Used,
        vec![],
        Requests::empty(undone).unwrap(),
    )
    .unwrap()
}

fn apply(rt: &Runtime, exchange: &str, effects: &UndoEffects) {
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO undo_exchanges(exchange_id,run_id,restored_at_ms,undone_at_ms,effects_digest)
                 VALUES (?1,?2,?3,?4,?5)",
                params![exchange, effects.run_id(), effects.restored_at_ms(), effects.undone_at_ms(), effects.digest().as_slice()],
            )?;
            apply_in_tx(tx, exchange, effects)
        })
        .unwrap();
}

fn plan(
    tx: &Transaction<'_>,
    flow: &str,
    due: i64,
    version: i64,
    generation: Option<i64>,
) -> Result<()> {
    tx.execute(
        "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq,generation)
         VALUES (?1,?2,?3,?4,'{}',?4,?5,?6)",
        params![flow, schedule::fire_trigger_id(at(due)), version, due, crate::run_admission::next_sequence(tx)?, generation],
    )?;
    Ok(())
}

fn planned(c: &Connection, flow: &str) -> Result<Vec<i64>> {
    Ok(
        c.prepare("SELECT due_ms FROM schedule_fires WHERE flow_id=?1 ORDER BY due_ms")?
            .query_map([flow], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?,
    )
}

fn stored(rt: &Runtime, flow: &str) -> (ScheduleRow, i64) {
    rt.store()
        .read(|c| {
            let written = c.query_row(
                "SELECT updated_at FROM schedules WHERE flow_id=?1",
                [flow],
                |r| r.get(0),
            )?;
            Ok((table::load(c, flow)?.unwrap(), written))
        })
        .unwrap()
}

type Skip = (Option<i64>, Option<i64>, Option<i64>, i64);

fn skips(rt: &Runtime, flow: &str) -> Vec<Skip> {
    rt.store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT generation,current_from_ms,other_from_ms,through_ms
                      FROM undo_schedule_skips WHERE flow_id=?1 ORDER BY through_ms",
            )?
            .query_map([flow], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn fire_times(rt: &Runtime, now: i64) -> Vec<i64> {
    let report = tick(rt, now);
    assert_eq!(report.new_runs().len(), report.admitted.len());
    report
        .admitted
        .iter()
        .map(|fire| fire.due.as_millisecond())
        .collect()
}

fn tick(rt: &Runtime, now: i64) -> schedule::TickReport {
    rt.config().clock.set(now);
    rt.scheduler().unwrap().tick().unwrap()
}

#[test]
fn schedule_undo_apply_keeps_future_cursor_and_earlier_generations() {
    let f = runtime(1_000);
    approve(&f.rt, "timer", json!({"interval":"1m"}));
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(
                "UPDATE schedules SET generation=2,next_due_ms=301000,updated_at=250000",
            )?;
            for (due, version, generation) in [
                (1_000, 1, None),      // At the anchor: legacy, earlier generation.
                (2_000, 1, None),      // Matching version and after the anchor: current.
                (3_000, 1, Some(1)),   // Same version, different spec.
                (4_000, 2, None),      // Different version: legacy, earlier generation.
                (61_000, 1, Some(2)),  // Current backlog before placement.
                (121_000, 1, Some(1)), // Lower bound, earlier generation.
                (181_000, 1, None),    // Cutoff, current legacy.
                (241_000, 1, Some(2)), // Future planned fire.
            ] {
                plan(tx, "timer", due, version, generation)?;
            }
            for due in [120_000, 121_000, 181_000, 182_000] {
                plan(tx, "planned-only", due, 1, None)?;
            }
            Ok(())
        })
        .unwrap();
    let before = stored(&f.rt, "timer");
    apply(&f.rt, "exchange", &used("restore", 121_000, 181_000));

    assert_eq!(stored(&f.rt, "timer"), before);
    assert_eq!(
        skips(&f.rt, "timer"),
        [(Some(2), None, Some(121_000), 181_000)]
    );
    assert_eq!(
        skips(&f.rt, "planned-only"),
        [(None, None, Some(121_000), 181_000)]
    );
    f.rt.store()
        .read(|c| {
            assert_eq!(planned(c, "timer")?, [1_000, 3_000, 4_000, 241_000]);
            assert_eq!(planned(c, "planned-only")?, [120_000, 182_000]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn schedule_undo_apply_unused_then_missing_use_preserves_only_owed_debt() {
    let f = runtime(1_000);
    approve(&f.rt, "frequent", json!({"interval":"1m","missed":"each"}));
    approve(
        &f.rt,
        "infrequent",
        json!({"interval":"3m","missed":"each"}),
    );
    let rt = &f.rt;
    assert_eq!(fire_times(rt, 61_000), [61_000]);
    let admitted = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT run_id FROM live_runs WHERE flow_id='frequent'",
                [],
                |r| r.get::<_, String>(0),
            )?)
        })
        .unwrap();
    let frequent = stored(rt, "frequent");
    let infrequent = stored(rt, "infrequent");
    let restored = 190_000;
    let cutoff = 241_000;
    let unused = UndoEffects::never_started("unused", restored, cutoff).unwrap();
    apply(rt, "unused-exchange", &unused.effects);
    assert_eq!(stored(rt, "frequent"), frequent);
    assert_eq!(stored(rt, "infrequent"), infrequent);
    assert!(skips(rt, "frequent").is_empty());

    let outgoing = Fixture::new("missing-use-timers");
    let inputs = Inputs {
        run_id: "missing-use",
        this_computer: true,
        restored_at_ms: restored,
        read_at_ms: cutoff,
    };
    prepare(outgoing.store(), inputs).unwrap();
    outgoing
        .store()
        .write(|tx| Ok(tx.execute("DELETE FROM undo_use", [])?))
        .unwrap();
    let conn = Connection::open_with_flags(
        outgoing.root().join("core.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let captured = capture(&conn, inputs.run_id, restored, cutoff).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Used);
    apply(rt, "used-exchange", &captured.effects);

    let (schedule, written) = stored(rt, "frequent");
    assert_eq!(schedule.next_due, Some(at(301_000)));
    assert_eq!(written, cutoff);
    assert_eq!(schedule.anchor, frequent.0.anchor);
    assert_eq!(schedule.last_fired_due, frequent.0.last_fired_due);
    assert_eq!(stored(rt, "infrequent"), infrequent);
    assert!(skips(rt, "infrequent").is_empty());
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT run_id FROM live_runs", [], |r| r
                    .get::<_, String>(0))?,
                admitted
            );
            assert_eq!(
                c.query_row("SELECT count(*) FROM trigger_inbox", [], |r| r
                    .get::<_, i64>(0))?,
                1
            );
            assert_eq!(
                c.query_row("SELECT count(*) FROM tombstones", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(fire_times(rt, cutoff), [181_000]);
}

#[test]
fn schedule_undo_apply_clock_reversal_skips_old_debt_but_not_after_cutoff() {
    let f = runtime(1_000);
    approve(&f.rt, "timer", json!({"interval":"1m","missed":"each"}));
    f.rt.store()
        .write(|tx| {
            for (due, generation) in [
                (1_000, None),
                (120_000, Some(1)),
                (121_000, None),
                (122_000, Some(1)),
            ] {
                plan(tx, "timer", due, 1, generation)?;
            }
            Ok(())
        })
        .unwrap();
    apply(&f.rt, "clock-reversal", &used("restore", 181_000, 121_000));
    assert_eq!(skips(&f.rt, "timer"), [(Some(1), None, None, 121_000)]);
    assert_eq!(
        f.rt.store().read(|c| planned(c, "timer")).unwrap(),
        [122_000]
    );
    let (row, written) = stored(&f.rt, "timer");
    assert_eq!((row.next_due, written), (Some(at(181_000)), 121_000));

    f.rt.config().clock.set(181_000);
    let f = f.reopen_serving().reopen_serving();
    assert_eq!(fire_times(&f.rt, 181_000), [122_000, 181_000]);
}

#[test]
fn schedule_undo_apply_held_rows_survive_and_separate_windows_keep_the_gap() {
    let f = runtime(1_000);
    approve(&f.rt, "held", json!({"interval":"1m","missed":"each"}));
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a' WHERE flow_id='held';
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
             VALUES ('agent_a','frozen','cut',NULL,1000);",
            )?;
            for due in [61_000, 85_000, 120_000] {
                plan(tx, "held", due, 1, Some(1))?;
            }
            Ok(())
        })
        .unwrap();
    let before = stored(&f.rt, "held");
    apply(&f.rt, "first", &used("first-restore", 60_000, 70_000));
    apply(&f.rt, "second", &used("second-restore", 120_000, 120_000));
    assert_eq!(stored(&f.rt, "held"), before);
    assert_eq!(
        skips(&f.rt, "held"),
        [
            (Some(1), None, Some(60_000), 70_000),
            (Some(1), Some(120_000), Some(120_000), 120_000),
        ]
    );
    assert!(fire_times(&f.rt, 120_000).is_empty());
    assert_eq!(
        f.rt.store().read(|c| planned(c, "held")).unwrap(),
        [61_000, 85_000, 120_000]
    );
    assert!(
        f.rt.store()
            .read(|c| crate::agent_move::flow_held(c, "held"))
            .unwrap()
    );
    f.rt.store()
        .write(|tx| Ok(tx.execute("DELETE FROM agent_move_holds", [])?))
        .unwrap();
    assert_eq!(fire_times(&f.rt, 120_000), [85_000]);
    assert_eq!(fire_times(&f.rt, 121_000), [121_000]);
}

fn lifecycle(rt: &Runtime) -> Vec<(String, Value)> {
    let rows = rt
        .store()
        .read(|c| {
            Ok(
                c.prepare("SELECT event_name,body FROM template_event_outbox ORDER BY seq")?
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            )
        })
        .unwrap();
    rows.into_iter()
        .map(|(name, body)| (name, serde_json::from_str(&body).unwrap()))
        .collect()
}

#[test]
fn schedule_undo_apply_ends_active_one_shot_with_next_due() {
    ends_active_one_shot(false);
}

#[test]
fn schedule_undo_apply_ends_active_one_shot_with_only_a_plan() {
    ends_active_one_shot(true);
}

fn register_reminder(rt: &Runtime, fire_is_due: bool) {
    let mut manifest = json!({
        "id":"remind-at","version":1,"purpose":"Send a reminder.",
        "explanation":"Exercises the next date announced by a resumed reminder.",
        "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
        "params":{"at":{"type":"timestamp","max_ahead":"7d"}},
        "template":{"max_per_agent":4,"max_lifetime":"7d"},
        "sinks":[{"kind":"wait"}]
    });
    if fire_is_due {
        manifest["template"]["fire_is_due"] = json!(true);
    }
    rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
}

fn instantiate_reminder(rt: &Runtime, due: i64) -> String {
    let reply = rt
        .instantiate(
            "remind-at",
            1,
            "BASAL",
            &json!({"at":at(due).to_string()}),
            "1h",
        )
        .unwrap();
    reply["flow_id"].as_str().unwrap().into()
}

fn apply_exchange(rt: &Runtime, exchange_id: &str, effects: &UndoEffects) -> ApplyOutcome {
    super::super::apply(
        rt.store(),
        ApplyInputs {
            exchange_id,
            run_id: effects.run_id(),
            restored_at_ms: effects.restored_at_ms(),
            undone_at_ms: effects.undone_at_ms(),
            effects_digest: effects.digest(),
        },
        effects,
    )
    .unwrap()
}

fn ends_active_one_shot(planned_only: bool) {
    let now = 1_000_000;
    let due = now + 3_600_000;
    let cutoff = due + 1;
    let f = runtime(now);
    let rt = &f.rt;
    register_reminder(rt, true);
    let flow = instantiate_reminder(rt, due);
    if planned_only {
        rt.store()
            .write(|tx| {
                schedule::tick::plan_flow(
                    tx,
                    &flow,
                    at(due),
                    &schedule::SchedulerConfig::default(),
                )?;
                assert_eq!(planned(tx, &flow)?, [due]);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(
        stored(rt, &flow).0.next_due,
        (!planned_only).then(|| at(due))
    );
    let before = lifecycle(rt);
    assert_eq!(before.len(), 1);
    let effects = used("restore", due, cutoff);
    assert_eq!(
        apply_exchange(rt, "exchange", &effects),
        ApplyOutcome::Applied
    );

    let notices = lifecycle(rt);
    assert_eq!(
        notices.len(),
        2,
        "expected one lifecycle event for the skipped reminder"
    );
    assert_eq!(&notices[..1], before);
    let (name, body) = &notices[1];
    assert_eq!(name, "flow_instance_ended");
    let seq = body["seq"].as_i64().unwrap();
    assert!(seq > before[0].1["seq"].as_i64().unwrap() && seq >= cutoff);
    assert_eq!(
        body,
        &json!({
            "flow_id": flow, "template": "remind-at", "version": 1, "agent_id": "BASAL",
            "expires_at": before[0].1["expires_at"], "seq": seq, "next_fire_at_ms": null,
            "fire_is_due": true,
        })
    );
    assert_eq!(rt.live_instances().unwrap()["instances"], json!([]));
    let ended = stored(rt, &flow);
    assert_eq!(ended.0.state, schedule::ScheduleState::Disabled);
    assert_eq!(ended.0.next_due, None);
    assert!(rt.store().read(|c| planned(c, &flow)).unwrap().is_empty());

    rt.config().clock.set(cutoff);
    let f = f.reopen_serving();
    let rt = &f.rt;
    assert!(fire_times(rt, cutoff).is_empty());
    assert_eq!(
        apply_exchange(rt, "exchange", &effects),
        ApplyOutcome::AlreadyApplied
    );
    assert_eq!(
        apply_exchange(rt, "later", &used("another-restore", due, cutoff + 1)),
        ApplyOutcome::Applied
    );
    assert_eq!(stored(rt, &flow), ended);
    assert!(fire_times(rt, cutoff + 1).is_empty());
    assert_eq!(lifecycle(rt), notices);
    rt.store()
        .read(|c| {
            for table in ["trigger_inbox", "live_runs", "run_history"] {
                assert_eq!(
                    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))?,
                    0,
                    "{table}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn schedule_undo_apply_paused_one_shots_keep_instance_and_skip_even_on_resume() {
    let now = 1_000_000;
    let due = now + 3_600_000;
    let operator = Actor::Operator("operator".into());
    for before_placement in [false, true] {
        let f = runtime(now);
        let rt = &f.rt;
        register_reminder(rt, true);
        let flow = &instantiate_reminder(rt, due);
        assert!(rt.disable_flow(flow, &operator, "manual stop").unwrap());
        let notices = lifecycle(rt);
        let state = stored(rt, flow).0.state;
        let cutoff = due + 1;
        let restored = if before_placement { cutoff } else { due };
        apply(rt, "exchange", &used("restore", restored, cutoff));
        assert_eq!(stored(rt, flow).0.state, state);
        assert_eq!(lifecycle(rt), notices);
        let live = rt.live_instances().unwrap();
        assert_eq!(live["instances"][0]["flow_id"], flow.as_str());
        assert_eq!(live["instances"][0]["next_fire_at_ms"], Value::Null);
        assert!(rt.store().read(|c| planned(c, flow)).unwrap().is_empty());

        rt.config().clock.set(cutoff);
        assert!(rt.enable_flow_as(flow, &operator).unwrap());
        if before_placement {
            assert_eq!(stored(rt, flow).0.next_due, Some(at(due)));
            assert_eq!(fire_times(rt, cutoff), [due]);
        } else {
            assert_eq!(stored(rt, flow).0.next_due, None);
            assert!(fire_times(rt, cutoff).is_empty());
            assert_eq!(lifecycle(rt), notices);
        }
    }
}

#[test]
fn schedule_undo_apply_cron_advances_across_dst_and_notifies_next_due() {
    let now = millis("2025-03-08T08:00:00Z");
    let cutoff = millis("2025-03-09T07:00:00Z");
    let next = millis("2025-03-10T06:30:00Z");
    let f = runtime(now);
    let rt = &f.rt;
    let manifest = json!({
        "id":"repeating","version":1,"purpose":"Test ongoing copies.",
        "explanation":"Runs daily for the assigned Fonso.",
        "trigger":{"schedule":{"cron":"30 2 * * *","tz":"America/New_York"}},
        "params":{},"template":{"max_per_agent":10,"max_lifetime":"7d"},
        "sinks":[{"kind":"wait"}]
    });
    rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
    let reply = rt
        .instantiate("repeating", 1, "BASAL", &json!({}), "7d")
        .unwrap();
    let flow = reply["flow_id"].as_str().unwrap();
    let before = stored(rt, flow).0;
    // The nonexistent 02:30 local match is due at the end of the spring gap.
    assert_eq!(before.next_due, Some(at(cutoff)));
    apply(rt, "exchange", &used("restore", cutoff, cutoff));
    let (row, written) = stored(rt, flow);
    assert_eq!((row.next_due, written), (Some(at(next)), cutoff));
    assert_eq!((row.anchor, row.spec), (before.anchor, before.spec));
    let notices = lifecycle(rt);
    assert_eq!(notices.len(), 2);
    assert_eq!(notices[1].0, "flow_instance_rescheduled");
    assert_eq!(notices[1].1["next_fire_at_ms"], next);
    assert!(fire_times(rt, cutoff).is_empty());
    assert_eq!(fire_times(rt, next), [next]);
}

#[test]
fn schedule_undo_apply_repeating_advance_respects_an_earlier_exchange() {
    let f = runtime(1_000);
    let rt = &f.rt;
    let manifest = json!({
        "id":"repeating","version":1,"purpose":"Test ongoing copies.",
        "explanation":"Runs once a minute for the assigned Fonso.",
        "trigger":{"schedule":{"interval":"1m"}},
        "params":{},"template":{"max_per_agent":10,"max_lifetime":"7d"},
        "sinks":[{"kind":"wait"}]
    });
    rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
    let reply = rt
        .instantiate("repeating", 1, "BASAL", &json!({}), "7d")
        .unwrap();
    let flow = reply["flow_id"].as_str().unwrap();
    let before = stored(rt, flow);
    assert_eq!(before.0.next_due, Some(at(61_000)));
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
                 SELECT owner,'frozen','cut',NULL,1000 FROM flows WHERE flow_id=?1",
                [flow],
            )?;
            assert!(crate::agent_move::flow_held(tx, flow)?);
            Ok(())
        })
        .unwrap();

    rt.config().clock.set(181_000);
    apply(rt, "first", &used("first-restore", 181_000, 181_000));
    assert_eq!(stored(rt, flow), before);
    assert_eq!(lifecycle(rt).len(), 1);
    rt.store()
        .write(|tx| Ok(tx.execute("DELETE FROM agent_move_holds", [])?))
        .unwrap();

    rt.config().clock.set(61_000);
    apply(rt, "second", &used("second-restore", 61_000, 61_000));
    let (schedule, written) = stored(rt, flow);
    let notices = lifecycle(rt);
    assert_eq!(notices.len(), 2);
    assert_eq!(notices[1].0, "flow_instance_rescheduled");
    assert_eq!(
        (
            schedule.next_due.map(|due| due.as_millisecond()),
            written,
            &notices[1].1["next_fire_at_ms"],
        ),
        (Some(241_000), 61_000, &json!(241_000)),
    );
    assert!(
        notices
            .iter()
            .all(|(_, body)| body["next_fire_at_ms"] != 121_000)
    );
}
