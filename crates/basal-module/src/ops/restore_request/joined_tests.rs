use std::{sync::mpsc, time::Duration};

use basal_core::{
    RestoreHold, Store,
    codemode::{store as programs, supervisor::Supervisor},
    restore_at_rest::{
        pending_tasks, released_receipt,
        review::{self, Checks, Join, Permission, Replacement},
    },
};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::{
    evidence::CheckBatch,
    read_tests::{
        FLOW, assert_error, checks, finished, no_checks, projection, projection_with, request, send,
    },
    *,
};
use crate::{
    catalog_consumer::tests::RestoreEvidenceFixture,
    restore_service::tests::{
        RUN, Reply, exercise_at, exercise_at_with_barrier, restart, run_report,
    },
};

const TIMEOUT: Duration = Duration::from_secs(5);
const KEEP: &str = "keep_all_off";
const SWITCH: &str = "switch_back_on";
const PROGRAM: &str = "invented-copied-program";
const NOTE: &str = "invented-joined-reminder";
const CHANGED_PIN: &str = "invented-new-pin";

async fn submit(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    id: &str,
    choice: &str,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> OpResult {
    send(
        fixture,
        service,
        &Caller::OperatorApp,
        "flow.restore_resume",
        &json!({"run": RUN, "review_id": id, "choice": choice}).to_string(),
        check,
    )
    .await
}

fn saved(store: &Store) -> Option<Value> {
    store.read(|conn| released_receipt(conn, RUN)).unwrap()
}

fn receipt(id: &str, choice: &str) -> Value {
    json!({"restore":null, "released":true, "run":RUN, "review_id":id, "choice":choice})
}

fn scheduled() -> Reply {
    Reply::Response(json!({"op":"module.restart_self", "state":"scheduled"}))
}

fn cleared() -> Checks {
    Checks {
        permission: Permission::Cleared,
        replacement: Replacement::Cleared,
        facts_digest: [17; 32],
    }
}

fn eligible_checks(snapshot: &Snapshot, _: Instant) -> CheckBatch {
    Ok(snapshot
        .candidates()
        .map(|candidate| (candidate.digest, cleared()))
        .collect())
}

fn eligible_fixture(setup: impl FnOnce(&Module)) -> RestoreEvidenceFixture {
    RestoreEvidenceFixture::with_setup(
        Some(RUN),
        &[FLOW],
        Box::new(|_, _, params, _| {
            Ok(json!({"agents":[{
                "agent_id": params["agentIds"][0], "known":true, "stale":false,
                "status":"held_here", "epoch":1
            }]}))
        }),
        setup,
    )
}

fn seed_copied_program(module: &Module) {
    let now = module.rt.config().clock.now_ms();
    module
        .rt
        .store()
        .write(|tx| {
            assert!(programs::insert_run(
                tx,
                &programs::NewRun {
                    run_id: PROGRAM,
                    agent_id: "invented-program-owner",
                    program: "return 42;",
                    catalog: "[]",
                    catalog_digest: &"a".repeat(64),
                    description: None,
                    limits: "{}",
                    scope: "{}",
                    admitted_at: now - 5,
                    deadline_ms: now + 60_000,
                },
                None
            )?);
            Ok(())
        })
        .unwrap();
}

fn assert_program_excluded(module: &Module) {
    let store = module.rt.store();
    assert!(matches!(
        store.read(|conn| programs::lookup(conn, PROGRAM)).unwrap(),
        programs::Lookup::Found(_)
    ));
    assert_eq!(
        Supervisor::result_for(store, &module.rt.config().clock, PROGRAM).unwrap(),
        None
    );
}

fn quiet_rows(store: &Store) -> (i64, i64, i64, i64, i64) {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT approved_version, first_approved_at,
                 (SELECT count(*) FROM decision_cards),
                 (SELECT count(*) FROM schedule_fires),
                 (SELECT count(*) FROM live_runs)
             FROM flows WHERE flow_id=?1",
                [FLOW],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )?)
        })
        .unwrap()
}

async fn replay(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    id: &str,
    expected: &Value,
) {
    let store = fixture.module().rt.store();
    let writes = store.write_transactions_for_test();
    assert_eq!(
        &request(fixture, service, json!({"run": RUN}), no_checks)
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        &submit(fixture, service, id, SWITCH, no_checks)
            .await
            .unwrap(),
        expected
    );
    assert_error(
        submit(fixture, service, id, KEEP, no_checks).await,
        "restore_changed",
        &[id],
    );
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[tokio::test]
async fn lost_replies_leave_the_exact_receipt_readable_before_and_after_reopen() {
    for lose_submission in [false, true] {
        let fixture = eligible_fixture(seed_copied_program);
        let module = fixture.module();
        let store = module.rt.store();
        let review = projection_with(&fixture, |_| cleared()).0;
        assert!(review.would_resume().contains(FLOW));
        let id = review.review_id();
        let expected = receipt(id, SWITCH);
        let quiet = quiet_rows(store);
        let writes = store.write_transactions_for_test();
        let (seen, restart_seen) = oneshot::channel();
        let (resume, permit) = oneshot::channel();
        let mut barrier = Some((seen, permit));
        let mut script = finished(run_report(RUN, "finished"));
        script.push(restart(if lose_submission {
            scheduled()
        } else {
            Reply::Disconnect
        }));
        exercise_at_with_barrier(
            None,
            true,
            true,
            script,
            async |index| {
                if index == 2 {
                    assert_eq!(saved(store).as_ref(), Some(&expected));
                    if lose_submission {
                        let (seen, permit) = barrier.take().unwrap();
                        seen.send(()).unwrap();
                        permit.await.unwrap();
                    }
                }
            },
            async |service| {
                if lose_submission {
                    let mut caller = Box::pin(submit(&fixture, service, id, SWITCH, eligible_checks));
                    tokio::select! {
                        seen = tokio::time::timeout(TIMEOUT, restart_seen) => seen.unwrap().unwrap(),
                        result = &mut caller => panic!("submit returned before the blocked restart: {result:?}"),
                    }
                    drop(caller);
                    resume.send(()).unwrap();
                } else {
                    assert_eq!(submit(&fixture, service, id, SWITCH, eligible_checks).await.unwrap(), expected);
                }
            },
        ).await;

        assert_eq!(store.write_transactions_for_test(), writes + 1);
        assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
        assert!(module.event_reader.lock().unwrap().is_none());
        assert_eq!(quiet_rows(store), quiet);
        assert_program_excluded(module);
        assert!(
            store
                .read(pending_tasks)
                .unwrap()
                .iter()
                .any(|task| task.run() == RUN && task.code() == "restore_automations_paused")
        );

        exercise_at(
            None,
            true,
            true,
            vec![],
            |_| {},
            async |service| {
                replay(&fixture, service, id, &expected).await;
            },
        )
        .await;
        let reopened = fixture.reopen();
        assert!(matches!(
            reopened.module().rt.store().restore_hold(),
            RestoreHold::Absent
        ));
        assert_program_excluded(reopened.module());
        exercise_at(
            None,
            false,
            true,
            vec![],
            |_| {},
            async |service| {
                replay(&reopened, service, id, &expected).await;
            },
        )
        .await;
    }
}

#[tokio::test]
async fn simultaneous_conflicting_submits_record_only_one_choice_and_restart() {
    let fixture = eligible_fixture(|_| {});
    let store = fixture.module().rt.store();
    let review = projection_with(&fixture, |_| cleared()).0;
    assert!(review.would_resume().contains(FLOW));
    let id = review.review_id();
    let expected = receipt(id, KEEP);
    let (begin_second, start_second) = oneshot::channel();
    let (ready, second_has_snapshot) = oneshot::channel();
    let (open_checker, checker_permit) = mpsc::channel();
    let (open_writer, writer_permit) = mpsc::channel();
    store.on_next_write_for_test(move || {
        open_checker.send(()).unwrap();
        writer_permit
            .recv_timeout(TIMEOUT)
            .expect("second submit did not reach the service");
    });
    let mut at_first_active = Some((begin_second, second_has_snapshot));
    let mut at_second_active = Some(open_writer);
    let mut script = finished(run_report(RUN, "finished"));
    script.extend(finished(run_report(RUN, "finished")));
    script.push(restart(scheduled()));
    exercise_at_with_barrier(
        None,
        true,
        true,
        script,
        async |index| match index {
            1 => {
                // Give both submissions a snapshot of the held review before the first can commit.
                let (begin_second, second_has_snapshot) = at_first_active.take().unwrap();
                begin_second.send(()).unwrap();
                tokio::time::timeout(TIMEOUT, second_has_snapshot)
                    .await
                    .unwrap()
                    .unwrap();
            }
            3 => at_second_active.take().unwrap().send(()).unwrap(),
            4 => assert_eq!(saved(store).as_ref(), Some(&expected)),
            _ => {}
        },
        async |service| {
            let (winner, loser) = tokio::join!(
                submit(&fixture, service, id, KEEP, eligible_checks),
                async {
                    start_second.await.unwrap();
                    submit(&fixture, service, id, SWITCH, move |snapshot, deadline| {
                        ready.send(()).unwrap();
                        checker_permit
                            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                            .unwrap();
                        eligible_checks(snapshot, deadline)
                    })
                    .await
                },
            );
            assert_eq!(winner.unwrap(), expected);
            match loser.as_ref().unwrap_err().code.as_str() {
                "restore_pending" => assert_error(loser, "restore_pending", &[id]),
                _ => assert_error(loser, "restore_changed", &[id]),
            }
        },
    )
    .await;
    assert_eq!(saved(store), Some(expected));
}

async fn change_while_service_checks(
    fixture: &RestoreEvidenceFixture,
    id: &str,
    private: &str,
    change: impl FnOnce(&Store) + Send + 'static,
) {
    let store = fixture.module().rt.store();
    let mut change = Some(change);
    exercise_at_with_barrier(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        async |index| {
            if index == 1 {
                let change = change.take().unwrap();
                let module = fixture.module().clone();
                tokio::time::timeout(
                    TIMEOUT,
                    tokio::task::spawn_blocking(move || {
                        let store = module.rt.store();
                        assert_eq!(saved(store), None);
                        change(store);
                    }),
                )
                .await
                .expect("service peer could not read the store before replying")
                .unwrap();
            }
        },
        async |service| {
            let module = fixture.module().clone();
            let result = submit(fixture, service, id, KEEP, move |snapshot, deadline| {
                // A separate store reader must finish while the checker is still waiting.
                let (read, observed) = mpsc::channel();
                tokio::task::spawn_blocking(move || read.send(saved(module.rt.store())).unwrap());
                assert_eq!(
                    observed
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .expect("checker could not read the store"),
                    None
                );
                checks(snapshot, deadline)
            })
            .await;
            assert_error(result, "restore_changed", &[id, private]);
        },
    )
    .await;
    assert_eq!(saved(store), None);
}

#[tokio::test]
async fn reminder_crossing_while_submit_checks_the_service_records_only_the_crossing() {
    const DUE: i64 = 25_000;
    let fixture = RestoreEvidenceFixture::with_setup(
        Some(RUN),
        &[],
        Box::new(|_, _, _, _| Ok(json!({"agents": []}))),
        |module| {
            let at = jiff::Timestamp::from_millisecond(DUE).unwrap().to_string();
            let params = json!({"at": at, "note": NOTE}).to_string();
            let spec = json!({"at": at}).to_string();
            module.rt.store().write(|tx| {
                tx.execute("INSERT INTO flows(flow_id,package,created_at) VALUES(?1,'remind-at',1)", [FLOW])?;
                tx.execute(
                    "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES(?1,?2,'[]',?3)",
                    rusqlite::params![FLOW, params, i64::MAX],
                )?;
                tx.execute(
                    "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                     VALUES(?1,1,?2,'active',1,?3,1)",
                    rusqlite::params![FLOW, spec, DUE],
                )?;
                Ok(())
            }).unwrap();
        },
    );
    let module = fixture.module();
    let store = module.rt.store();
    let before = projection(&fixture).0;
    assert_eq!(before.status()["restore"]["missed"], 0);
    let clock = module.rt.config().clock.clone();
    let initial_ms = clock.now_ms();
    let writes = store.write_transactions_for_test();
    change_while_service_checks(&fixture, before.review_id(), NOTE, move |_| clock.set(DUE)).await;
    assert_eq!(store.write_transactions_for_test(), writes + 1);
    module.rt.config().clock.set(initial_ms);
    let after = projection(&fixture).0;
    assert_eq!(after.status()["restore"]["missed"], 1);
    assert_ne!(before.review_id(), after.review_id());
    assert_eq!(store.write_transactions_for_test(), writes + 1);
}

#[tokio::test]
async fn catalog_pin_change_while_submit_checks_the_service_never_records_a_choice() {
    let fixture = RestoreEvidenceFixture::with_catalog_pin(
        RUN,
        Box::new(|_, _, _, _| Ok(json!({"agents": []}))),
    );
    let store = fixture.module().rt.store();
    let (before, findings) = projection(&fixture);
    change_while_service_checks(&fixture, before.review_id(), CHANGED_PIN, |store| {
        store
            .write(|tx| {
                assert_eq!(
                    tx.execute("UPDATE catalog_installs SET incarnation=?1", [CHANGED_PIN])?,
                    1
                );
                Ok(())
            })
            .unwrap();
    })
    .await;
    let after = review::read_store(store).unwrap().unwrap();
    assert!(matches!(after.join(&findings).unwrap(), Join::Rejected(_)));
}
