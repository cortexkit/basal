use std::collections::BTreeSet;

use rusqlite::{Connection, Transaction, params, types::Value as SqlValue};

use super::{
    FinishDecision, FinishOutcome, Fixture, INPUTS, Inputs, ReleaseChoice, WATERMARK_KEY, binding,
    check_repeat, confirm_literal_one_shot_fixture, current_review, finish, json, keyless_manifest,
    one_shot, open, outbox, pending_tasks, prepare, released_receipt, review, schedule,
};
use crate::{
    Durability, RestoreHold, Result, Store,
    agent_move::restored_use::tests::use_records,
    bus_outbox::enqueue_late_result_wake,
    clock::Clock,
    codemode::store::{insert_run, is_restored_program},
    events::restore,
    restore_at_rest::{
        detach::tests::{deferred_backup, stage},
        interrupted::tests::{dump, new_program},
        moved::tests::{ENABLED, seed_wait},
        review::{Join, Owner, Permission},
        stopped::{
            RESTORE_HOLD,
            tests::{add_flow, fire},
        },
    },
    schedule::table::{self, ScheduleState},
};

const CUTOFF: i64 = 20_000;
const FUTURE: i64 = 50_000;
const MISSED: i64 = 8_000;
const INTERVAL: &str = r#"{"interval":"1h"}"#;

fn seed_timers(tx: &Transaction<'_>) -> Result<()> {
    for (id, spec, due) in [
        ("future", one_shot(FUTURE), FUTURE),
        ("refused", INTERVAL.into(), FUTURE),
        ("other-refused", INTERVAL.into(), FUTURE),
    ] {
        add_flow(tx, id, "own", None, false);
        review::own_payload(tx, id, "return 1;", &keyless_manifest(id, &spec))?;
        schedule(tx, id, &spec, Some(due), false);
    }
    add_flow(tx, "missed", "template", None, false);
    schedule(tx, "missed", &one_shot(MISSED), Some(MISSED), false);
    fire(tx, "missed", 2, MISSED);
    add_flow(tx, "human-paused", "own", Some("operator:person"), false);
    schedule(tx, "human-paused", INTERVAL, None, true);
    add_flow(tx, "pending-move", "own", None, false);
    review::own_payload(
        tx,
        "pending-move",
        "return 1;",
        &keyless_manifest("pending-move", INTERVAL),
    )?;
    schedule(tx, "pending-move", INTERVAL, Some(FUTURE), false);
    tx.execute_batch(
        "UPDATE flows SET owner='agent-b' WHERE flow_id IN ('missed','other-refused','pending-move');
         INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
              VALUES ('future','fixture','copied-trigger','{}','backlog',1);",
    )?;
    seed_wait(tx, "pending-move", "copied-cut", 2, ENABLED, 1)?;
    tx.execute("UPDATE agent_move_pending SET retries=3,retry_at=2", [])?;
    Ok(())
}

#[test]
fn release_completes_only_unheld_catalog_removals_without_creating_work() {
    let (source, old_answer) = deferred_backup();
    let flow = old_answer.subject;
    source.rt.store().write(|tx| {
        tx.execute(
            "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation)
             VALUES ('held-copy','held-package','archived','on',5,'moving',3)", [],
        )?;
        Ok(())
    }).unwrap();
    let serving = stage(source.rt.store());
    serving.set_clock(Clock::manual(CUTOFF));
    let RestoreHold::Held(summary) = serving.restore_hold() else {
        panic!("expected a held backup");
    };
    assert!(summary.held_flow_ids.contains(&flow));
    let (review, findings) = current_review(&serving);
    assert!(review.would_resume().is_empty());
    assert_eq!(
        check_repeat(&serving, &summary.run_id, FinishDecision::NoReview),
        FinishOutcome::Changed,
    );
    let (path, untouched_ids, catalog_use, history, holds, cards) = serving.read(|conn| {
        assert_eq!(conn.query_row(
            "SELECT detach_generation FROM catalog_copies WHERE flow_id=?1 AND detach_deferred='moving'
             AND NOT EXISTS (SELECT 1 FROM agent_move_holds WHERE agent_id=catalog_copies.agent_id)",
            [&flow], |row| row.get::<_, i64>(0),
        )?, 3);
        let untouched_ids = conn.prepare(
            "SELECT flow_id FROM catalog_copies WHERE detach_deferred='archived'
             OR (flow_id='held-copy' AND detach_deferred='moving' AND EXISTS
                 (SELECT 1 FROM agent_move_holds WHERE agent_id=catalog_copies.agent_id)) ORDER BY flow_id",
        )?.query_map([], |row| row.get::<_, SqlValue>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(untouched_ids.len(), 2);
        assert_eq!(binding::meta(conn, &restore::key(&flow))?, None);
        let cards = dump(conn, "catalog_copy_cards");
        assert_eq!(conn.query_row(
            "SELECT count(*) FROM catalog_copy_cards WHERE state='pending'", [], |row| row.get::<_, i64>(0),
        )?, 4);
        Ok((conn.path().unwrap().to_owned(), untouched_ids, dump(conn, "catalog_use_calls"),
            dump(conn, "catalog_copy_history"), dump(conn, "agent_move_holds"), cards))
    }).unwrap();
    let preserved_copies = |conn: &Connection| {
        dump(conn, "catalog_copies")
            .into_iter()
            .filter(|row| untouched_ids.contains(&row[0]))
            .collect::<Vec<_>>()
    };
    let untouched = serving.read(|conn| Ok(preserved_copies(conn))).unwrap();
    let copied_outbox = outbox(&serving);
    let outcome = finish(
        &serving,
        &summary.run_id,
        FinishDecision::Reviewed {
            review_id: review.review_id(),
            choice: ReleaseChoice::SwitchBackOn,
            findings: &findings,
        },
    )
    .unwrap();
    assert!(matches!(
        outcome,
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
    drop(serving);

    let reopened = Store::open_serving(path, Durability::throwaway()).unwrap();
    reopened.read(|conn| {
        assert!(enabled(conn)?.is_empty());
        assert!(dump(conn, "live_runs").is_empty());
        assert_eq!(preserved_copies(conn), untouched);
        assert_eq!(dump(conn, "agent_move_holds"), holds);
        assert_eq!(dump(conn, "catalog_use_calls"), catalog_use);
        assert_eq!(dump(conn, "catalog_copy_history"), history);
        assert_eq!(dump(conn, "catalog_copy_cards").len(), cards.len());
        assert_eq!(conn.query_row(
            "SELECT count(*) FROM catalog_copy_cards WHERE state='refused' AND rejected_reason='backup_restored'",
            [], |row| row.get::<_, i64>(0),
        )?, 4);
        assert_eq!(conn.query_row(
            "SELECT count(*) FROM catalog_copies WHERE intent='off' AND removed_by='catalog'
             AND detach_deferred IS NULL AND detach_generation IS NULL", [], |row| row.get::<_, i64>(0),
        )?, 3);
        assert_eq!(conn.query_row(
            "SELECT removed_at FROM flows WHERE flow_id=?1 AND removed=1 AND removed_by='catalog' AND approved_version IS NULL",
            [&flow], |row| row.get::<_, i64>(0),
        )?, CUTOFF);
        assert!(table::load(conn, &flow)?.is_none());
        assert_eq!(binding::meta(conn, &restore::key(&flow))?, Some(CUTOFF.to_string()));
        Ok(())
    }).unwrap();
    assert!(
        outbox(&reopened)
            .iter()
            .all(|row| copied_outbox.contains(row))
    );
}

pub(super) fn seed_program(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    assert!(insert_run(tx, &new_program(id, now), None)?);
    tx.execute(
        "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
         VALUES ('reserved:broca','{}',?1,?2)",
        params![id, now],
    )?;
    enqueue_late_result_wake(tx, "reserved:broca", id, "ok", id, now)
}

pub(super) fn enabled(conn: &Connection) -> Result<BTreeSet<String>> {
    Ok(conn
        .prepare("SELECT flow_id FROM flows WHERE state='enabled'")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn assert_timers_after_release(conn: &Connection, resume: bool) -> Result<()> {
    let active = conn
        .prepare("SELECT flow_id FROM schedules WHERE state='active' ORDER BY flow_id")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if resume {
        assert_eq!(active, ["future"]);
        let next = table::load(conn, "future")?
            .unwrap()
            .next_due
            .unwrap()
            .as_millisecond();
        assert_eq!(next, FUTURE);
        assert!(next > CUTOFF);
    } else {
        assert!(active.is_empty());
    }
    assert_eq!(
        table::load(conn, "missed")?.unwrap().state,
        ScheduleState::Disabled
    );
    for (flow, paused_by) in [
        ("future", (!resume).then_some(RESTORE_HOLD)),
        ("refused", Some(RESTORE_HOLD)),
        ("other-refused", Some(RESTORE_HOLD)),
        ("pending-move", Some("move")),
    ] {
        let (by, removed): (Option<String>, bool) = conn.query_row(
            "SELECT disabled_by,removed FROM flows WHERE flow_id=?1",
            [flow],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!((by.as_deref(), removed), (paused_by, false), "{flow}");
    }
    assert_eq!(conn.query_row(
        "SELECT removed_at FROM flows WHERE flow_id='missed' AND removed=1 AND state='disabled'",
        [], |row| row.get::<_, i64>(0),
    )?, CUTOFF);
    for table in ["schedule_fires", "live_runs", "run_history"] {
        assert!(dump(conn, table).is_empty(), "{table}");
    }
    assert_eq!(conn.query_row(
        "SELECT state FROM event_receipts WHERE flow_id='future' AND event_key='copied-trigger'",
        [], |row| row.get::<_, String>(0),
    )?, "refused");
    assert!(conn.query_row(
        "SELECT json_extract(restore,'$.copied_pending') AND json_extract(last_check,'$.told')
                AND retry_at IS NULL AND retries=0
         FROM agent_move_pending WHERE flow_id='pending-move' AND cut_id='copied-cut'",
        [],
        |row| row.get::<_, bool>(0),
    )?);
    Ok(())
}

#[test]
fn reviewed_choices_record_exact_selection_and_preserve_local_delivery_on_reopen() {
    for this_computer in [true, false] {
        for choice in [ReleaseChoice::SwitchBackOn, ReleaseChoice::KeepAllOff] {
            let mut f = Fixture::new("finish-restart-reviewed");
            let inputs = Inputs {
                this_computer,
                ..INPUTS
            };
            f.store()
                .write(|tx| {
                    seed_timers(tx)?;
                    seed_program(tx, "copied-program", 1)?;
                    Ok(())
                })
                .unwrap();
            let summary = prepare(f.store(), inputs).unwrap();
            assert_eq!(
                summary.held_flow_ids,
                ["future", "missed", "other-refused", "refused"]
            );
            assert_eq!(summary.restored_programs_count, 1);
            assert_eq!(summary.old_rows_through.codemode_late_results, 1);
            assert_eq!(summary.counts.fires_cleared, 1);
            assert_eq!(summary.counts.event_receipts_retired, 1);
            drop(f.take_reopened());

            let serving = open(f.root()).unwrap();
            serving.set_clock(Clock::manual(CUTOFF));
            assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
            let watermark = serving
                .read(|conn| binding::meta(conn, WATERMARK_KEY))
                .unwrap()
                .unwrap();
            serving
                .write(|tx| seed_program(tx, "local-program", CUTOFF))
                .unwrap();
            let (marks, installs, programs, feed, local_wake, prior_pause) = serving.read(|conn| {
                let mut outbox = dump(conn, "outbox");
                assert_eq!(outbox.len(), 2, "copied and local wakes must both exist before release");
                let local_wake = outbox.pop().unwrap();
                let prior_pause = dump(conn, "flows").into_iter()
                    .find(|row| row[0] == SqlValue::Text("human-paused".into())).unwrap();
                assert_eq!(conn.query_row(
                    "SELECT retries FROM agent_move_pending WHERE flow_id='pending-move' AND retry_at=2",
                    [], |row| row.get::<_, i64>(0),
                )?, 3);
                Ok((use_records(conn)?, dump(conn, "installs"), dump(conn, "codemode_runs"),
                    dump(conn, "codemode_late_results"), local_wake, prior_pause))
            }).unwrap();
            assert_eq!(
                marks,
                [
                    ("restore.agent.use:agent-a".into(), "unused".into()),
                    ("restore.agent.use:agent-b".into(), "unused".into()),
                ]
                .into()
            );

            let snapshot = review::read_store(&serving).unwrap().unwrap();
            for candidate in snapshot
                .candidates()
                .filter(|row| matches!(row.flow_id, "future" | "refused"))
            {
                assert!(matches!(candidate.owner, Owner::Agent(owner) if owner == "agent-a"));
                assert!(candidate.locally_eligible);
            }
            let mut findings = review::findings_with_permission(&snapshot, |flow| match flow {
                "refused" | "other-refused" => Permission::Refused,
                _ => Permission::Cleared,
            });
            confirm_literal_one_shot_fixture(&mut findings, "future");
            let Join::Review(review) = snapshot.join(&findings).unwrap() else {
                panic!("expected a current review");
            };
            assert_eq!(review.would_resume(), &BTreeSet::from(["future".into()]));
            let review_id = review.review_id();
            let run = inputs.run_id;
            let receipt = Some(json!({
                "restore": null, "released": true, "run": run, "review_id": review_id,
                "choice": if choice == ReleaseChoice::SwitchBackOn { "switch_back_on" } else { "keep_all_off" },
            }));
            assert_eq!(
                serving.read(|conn| released_receipt(conn, run)).unwrap(),
                None
            );
            assert_eq!(
                finish(
                    &serving,
                    run,
                    FinishDecision::Reviewed {
                        review_id,
                        choice,
                        findings: &findings
                    }
                )
                .unwrap(),
                FinishOutcome::Recorded {
                    receipt: receipt.clone()
                },
            );
            assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
            assert_eq!(
                serving.read(|conn| released_receipt(conn, run)).unwrap(),
                receipt
            );
            assert_eq!(
                check_repeat(
                    &serving,
                    run,
                    FinishDecision::Reviewed {
                        review_id,
                        choice,
                        findings: &[]
                    }
                ),
                FinishOutcome::Repeat {
                    receipt: receipt.clone()
                },
            );
            assert!(matches!(serving.restore_hold(), RestoreHold::Held(_)));
            drop(serving);

            let reopened = open(f.root()).unwrap();
            assert!(matches!(reopened.restore_hold(), RestoreHold::Absent));
            let resume = choice == ReleaseChoice::SwitchBackOn;
            let selection = if resume {
                review.would_resume().clone()
            } else {
                BTreeSet::new()
            };
            reopened
                .read(|conn| {
                    assert_eq!(released_receipt(conn, run)?, receipt);
                    assert_eq!(enabled(conn)?, selection);
                    assert_timers_after_release(conn, resume)?;
                    assert_eq!(
                        conn.prepare("SELECT flow_id FROM restored_customs ORDER BY flow_id")?
                            .query_map([], |r| r.get::<_, String>(0))?
                            .collect::<rusqlite::Result<Vec<_>>>()?,
                        if this_computer {
                            vec![]
                        } else {
                            vec!["other-refused", "pending-move", "refused"]
                        },
                    );
                    assert_eq!(
                        dump(conn, "flows")
                            .into_iter()
                            .find(|row| row[0] == prior_pause[0]),
                        Some(prior_pause)
                    );
                    assert_eq!(dump(conn, "installs"), installs);
                    assert_eq!(dump(conn, "codemode_runs"), programs);
                    assert_eq!(dump(conn, "codemode_late_results"), feed);
                    assert_eq!(dump(conn, "outbox"), [local_wake]);
                    assert!(is_restored_program(conn, "copied-program")?);
                    assert!(!is_restored_program(conn, "local-program")?);
                    let mut expected_marks = marks;
                    if resume {
                        expected_marks.insert("restore.agent.use:agent-a".into(), "used".into());
                    }
                    assert_eq!(use_records(conn)?, expected_marks);
                    assert_eq!(
                        pending_tasks(conn)?
                            .iter()
                            .map(|task| (task.run(), task.code()))
                            .collect::<Vec<_>>(),
                        [
                            (run, "restore_automations_paused"),
                            (run, "restore_reminders_due")
                        ]
                    );
                    Ok(())
                })
                .unwrap();
            assert_eq!(reopened.restored_program_floor().unwrap(), Some(1));
            assert_eq!(
                reopened
                    .read(|conn| binding::meta(conn, WATERMARK_KEY))
                    .unwrap(),
                Some(watermark.clone())
            );
            let next = prepare(
                &reopened,
                Inputs {
                    run_id: "finish-next-restore",
                    restored_at_ms: CUTOFF + 1,
                    ..inputs
                },
            )
            .unwrap();
            assert_eq!(
                next.held_flow_ids,
                selection.into_iter().collect::<Vec<_>>()
            );
            assert_eq!(next.restored_programs_count, 2);
            assert_ne!(
                reopened
                    .read(|conn| binding::meta(conn, WATERMARK_KEY))
                    .unwrap()
                    .unwrap(),
                watermark
            );
        }
    }
}
