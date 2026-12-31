use super::*;
use crate::clock::Clock;
use crate::restore_at_rest::{
    Inputs,
    binding::Evidence,
    interrupted::tests::Fixture,
    load_binding, prepare,
    stopped::tests::{add_flow, fire, one_shot, schedule},
    watermark::advance,
};
use crate::schedule::table::ScheduleState;

fn timers(name: &str) -> Fixture {
    let f = Fixture::new(name);
    f.store()
        .write(|tx| {
            for (id, due, pause) in [
                ("due", 20_000, None),
                ("later", 30_000, None),
                ("prior", 20_000, Some("operator:operator")),
            ] {
                add_flow(tx, id, "template", pause, false);
                schedule(tx, id, &one_shot(due), Some(due), pause.is_some());
            }
            add_flow(tx, "cycle", "own", None, false);
            schedule(tx, "cycle", r#"{"interval":"1h"}"#, Some(12), false);
            Ok(())
        })
        .unwrap();
    prepare(
        f.store(),
        Inputs {
            run_id: "restore-timers",
            this_computer: true,
            restored_at_ms: 10_000,
            read_at_ms: 10_000,
        },
    )
    .unwrap();
    f.store().set_clock(Clock::manual(20_000));
    f
}

fn binding(tx: &Transaction<'_>) -> Result<Box<Binding>> {
    let Evidence::Held(b) = load_binding(tx)? else {
        panic!("expected a held snapshot")
    };
    Ok(b)
}

#[test]
fn both_choices_end_only_the_due_lifetime_and_never_schedule_catch_up() {
    for on in [true, false] {
        let f = timers(if on { "switch-back" } else { "keep-off" });
        f.store()
            .write(|tx| {
                let selected = if on {
                    BTreeSet::from(["cycle".into(), "later".into()])
                } else {
                    BTreeSet::new()
                };
                let b = binding(tx)?;
                apply(tx, &b, &selected, None)?;
                let states = tx
                    .prepare(
                        "SELECT flow_id,state,removed,disabled_by,disabled_reason FROM flows ORDER BY flow_id",
                    )?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, bool>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(states.len(), 4);
                for (id, state, removed, by, reason) in states {
                    let enabled = selected.contains(&id);
                    assert_eq!(removed, id == "due");
                    assert_eq!(reason.as_deref() == Some("restore_missed"), id == "due");
                    assert_eq!(state, if enabled { "enabled" } else { "disabled" });
                    assert_eq!(
                        by.as_deref(),
                        if id == "prior" {
                            Some("operator:operator")
                        } else {
                            (!enabled).then_some(RESTORE_HOLD)
                        }
                    );
                    let row = table::load(tx, &id)?.unwrap();
                    assert_eq!(row.state == ScheduleState::Active, enabled);
                    if enabled {
                        assert_eq!(
                            row.next_due.unwrap().as_millisecond(),
                            if id == "later" { 30_000 } else { 3_600_012 }
                        );
                    }
                }
                assert_eq!(
                    tx.query_row("SELECT count(*) FROM template_event_outbox", [], |r| r
                        .get::<_, i64>(0))?,
                    0
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn stale_selection_or_new_independent_pause_rolls_back_the_whole_set() {
    let f = timers("rearm-rollback");
    for id in ["prior", "due", "later"] {
        let result = f.store().write(|tx| {
            let b = binding(tx)?;
            if id == "later" {
                tx.execute(
                    "UPDATE flows SET disabled_by='operator:operator' WHERE flow_id='later'",
                    [],
                )?;
            }
            apply(tx, &b, &BTreeSet::from(["cycle".into(), id.into()]), None)
        });
        assert!(matches!(result, Err(CoreError::Corrupt(_))));
        f.store()
            .read(|c| {
                assert_eq!(
                    table::load(c, "cycle")?.unwrap().state,
                    ScheduleState::Disabled
                );
                assert_eq!(
                    c.query_row(
                        "SELECT count(*) FROM flows WHERE removed=1 OR state='enabled'",
                        [],
                        |r| r.get::<_, i64>(0)
                    )?,
                    0
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn a_separate_stop_prevents_the_entire_selection_from_starting() {
    use crate::replacement_stop::{self, Stop};

    for replacement in [true, false] {
        let f = timers("rearm-replacement");
        let stop = Stop {
            replacement,
            donor_pause: !replacement,
            returned_without_data: false,
            at_ms: 15_000,
        };
        f.store()
            .write(|tx| replacement_stop::write(tx, "later", stop))
            .unwrap();
        let result = f.store().write(|tx| {
            let b = binding(tx)?;
            apply(
                tx,
                &b,
                &BTreeSet::from(["cycle".into(), "later".into()]),
                None,
            )
        });
        assert!(
            matches!(result, Err(CoreError::Corrupt(ref s)) if s == "restore pause no longer matches")
        );
        f.store()
            .read(|c| {
                assert_eq!(replacement_stop::read(c, "later")?, Some(stop));
                assert_eq!(
                    c.query_row(
                        "SELECT count(*) FROM flows JOIN schedules USING(flow_id)
                 WHERE flows.disabled_by=?1 AND flows.removed=0 AND schedules.state='disabled'",
                        [RESTORE_HOLD],
                        |r| r.get::<_, i64>(0),
                    )?,
                    3
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn release_cannot_inherit_a_live_schedule_or_an_old_planned_fire() {
    let f = timers("rearm-planned");
    for planned in [true, false] {
        let result = f.store().write(|tx| {
            let b = binding(tx)?;
            if planned {
                fire(tx, "cycle", 2, 12);
            } else {
                tx.execute(
                    "UPDATE schedules SET state='active' WHERE flow_id='cycle'",
                    [],
                )?;
            }
            apply(tx, &b, &BTreeSet::from(["cycle".into()]), None)
        });
        assert!(
            matches!(result,Err(CoreError::Corrupt(ref reason)) if reason.contains("scheduled work"))
        );
    }
}

#[test]
fn setting_the_clock_back_cannot_revive_a_missed_reminder_or_an_expired_watch() {
    let f = Fixture::new("rearm-setback");
    f.store()
        .write(|tx| {
            for id in ["watch", "reminder", "cycle"] {
                add_flow(
                    tx,
                    id,
                    if id == "cycle" { "own" } else { "template" },
                    None,
                    false,
                );
            }
            tx.execute(
                "UPDATE template_instances SET expires_at=180000 WHERE flow_id='reminder'",
                [],
            )?;
            schedule(tx, "watch", r#"{"interval":"1h"}"#, Some(12), false);
            schedule(tx, "reminder", &one_shot(20_000), Some(20_000), false);
            schedule(tx, "cycle", r#"{"interval":"1m"}"#, Some(12), false);
            Ok(())
        })
        .unwrap();
    prepare(
        f.store(),
        Inputs {
            run_id: "restore-setback",
            this_computer: false,
            restored_at_ms: 10_000,
            read_at_ms: 10_000,
        },
    )
    .unwrap();
    f.store().set_clock(Clock::manual(75_000));
    assert!(matches!(
        f.store().write(|tx| advance::advance(tx, None)).unwrap(),
        advance::Outcome::Ready {
            effective_cutoff: 75_000,
            recorded: true,
            ..
        }
    ));
    f.store().set_clock(Clock::manual(12_000));
    f.store().write(|tx| {
        let b = binding(tx)?;
        apply(tx, &b, &BTreeSet::from(["cycle".into()]), None)?;
        assert_eq!(tx.query_row("SELECT count(*) FROM flows WHERE removed=1 AND flow_id IN ('watch','reminder')", [], |r| r.get::<_,i64>(0))?, 2);
        assert_eq!(table::load(tx, "cycle")?.unwrap().next_due.unwrap().as_millisecond(),120_012);
        Ok(())
    }).unwrap();
}
