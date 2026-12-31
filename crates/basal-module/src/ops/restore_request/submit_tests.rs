use std::{sync::mpsc, time::Duration};

use basal_core::{
    RestoreHold, Store,
    restore_at_rest::{
        pending_tasks, released_receipt,
        review::{self, Finding, Permission, Replacement, Review},
    },
};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::{
    evidence::CheckBatch,
    read_tests::{
        FLOW, STALE, assert_error, checks, finished, fixture, no_checks, projection,
        projection_with, release, request, send,
    },
    *,
};
use crate::{
    catalog_consumer::tests::RestoreEvidenceFixture,
    restore_service::tests::{
        RUN, Reply, error, exercise_at, get_active, get_run, restart, run_report,
    },
};

const TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const KEEP: &str = "keep_all_off";
pub(super) const SWITCH: &str = "switch_back_on";

fn saved_projection(fixture: &RestoreEvidenceFixture) -> (Review, Vec<Finding>) {
    let (review, findings) = projection(fixture);
    save_for_submit(fixture, &review, &findings);
    (review, findings)
}

pub(super) fn save_for_submit(
    fixture: &RestoreEvidenceFixture,
    review: &Review,
    findings: &[Finding],
) {
    assert!(matches!(
        fixture
            .module()
            .remember_restore_review(RUN, review.review_id(), findings)
            .unwrap(),
        super::rows::Rechecked::Current(_)
    ));
}

pub(super) async fn submit(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    review_id: &str,
    choice: &str,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> OpResult {
    let params = json!({"run":RUN,"review_id":review_id,"choice":choice});
    send(
        fixture,
        service,
        &Caller::OperatorApp,
        "flow.restore_resume",
        &params.to_string(),
        check,
    )
    .await
}

pub(super) fn saved(store: &Store) -> Option<Value> {
    store.read(|conn| released_receipt(conn, RUN)).unwrap()
}

pub(super) fn receipt(review_id: &str, choice: &str) -> Value {
    json!({"restore":null,"released":true,"run":RUN,"review_id":review_id,"choice":choice})
}

pub(super) fn scheduled() -> Reply {
    Reply::Response(json!({"op":"module.restart_self","state":"scheduled"}))
}

#[tokio::test]
async fn both_choices_keep_the_committed_receipt_when_restart_is_refused_or_lost() {
    for (choice, reply) in [
        (KEEP, Some(error("restart_refused"))),
        (SWITCH, Some(Reply::Disconnect)),
        (KEEP, None),
    ] {
        let fixture = RestoreEvidenceFixture::new(
            Some(RUN),
            &[FLOW],
            Box::new(move |_, _, params, _| {
                if choice == SWITCH {
                    Ok(
                        json!({"agents":[{"agent_id":params["agentIds"][0],"known":true,"stale":false,"status":"held_here","epoch":1}]}),
                    )
                } else {
                    Ok(json!({"agents":[]}))
                }
            }),
        );
        let store = fixture.module().rt.store();
        let answer = move || review::Checks {
            permission: if choice == KEEP {
                Permission::Unavailable
            } else {
                Permission::Cleared
            },
            key_confirmed: false,
            replacement: if choice == KEEP {
                Replacement::Unavailable
            } else {
                Replacement::Cleared
            },
            facts_digest: [17; 32],
        };
        let (review, findings) = projection_with(&fixture, |_| answer());
        save_for_submit(&fixture, &review, &findings);
        assert_eq!(review.would_resume().contains(FLOW), choice == SWITCH);
        let id = review.review_id();
        let expected = receipt(id, choice);
        let writes = store.write_transactions_for_test();
        let mut script = finished(error("run_unknown"));
        let supports_restart = reply.is_some();
        script.extend(reply.map(restart));
        exercise_at(
            None,
            true,
            supports_restart,
            script,
            |index| {
                if index == 2 {
                    assert_eq!(saved(store).as_ref(), Some(&expected));
                } else {
                    assert_eq!(saved(store), None);
                    assert_eq!(store.write_transactions_for_test(), writes);
                }
            },
            async |service| {
                let result = submit(&fixture, service, id, choice, move |snapshot, _| {
                    Ok(snapshot
                        .candidates()
                        .map(|candidate| (candidate.digest, answer()))
                        .collect())
                })
                .await;
                assert_eq!(result.unwrap(), expected);
            },
        )
        .await;
        assert_eq!(store.write_transactions_for_test(), writes + 1);
        assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
        assert!(
            store
                .read(pending_tasks)
                .unwrap()
                .iter()
                .any(|task| task.code() == "restore_automations_paused")
        );
        let state = store
            .read(|conn| {
                Ok(
                    conn.query_row("SELECT state FROM flows WHERE flow_id=?1", [FLOW], |row| {
                        row.get::<_, String>(0)
                    })?,
                )
            })
            .unwrap();
        assert_eq!(
            state,
            if choice == SWITCH {
                "enabled"
            } else {
                "disabled"
            }
        );

        let reopened = fixture.reopen();
        exercise_at(
            None,
            false,
            false,
            vec![],
            |_| {},
            async |service| {
                assert_eq!(
                    request(&reopened, service, json!({"run":RUN}), no_checks)
                        .await
                        .unwrap(),
                    expected
                );
                assert_eq!(
                    submit(&reopened, service, id, choice, no_checks)
                        .await
                        .unwrap(),
                    expected
                );
            },
        )
        .await;
    }
}

#[tokio::test]
async fn committed_review_retries_restart_without_resubmitting_the_choice() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let (review, _) = saved_projection(&fixture);
    let id = review.review_id();
    let expected = receipt(id, KEEP);
    let store = fixture.module().rt.store();
    let writes = store.write_transactions_for_test();
    let mut script = finished(run_report(RUN, "finished"));
    script.extend([restart(error("restart_refused")), restart(scheduled())]);
    exercise_at(None, true, true, script, |index| {
        if index >= 2 {
            assert_eq!(saved(store).as_ref(), Some(&expected));
            assert_eq!(store.write_transactions_for_test(), writes + 1);
        }
    }, async |service| {
        let connection = restore_service::Connection::new(service);
        let frame = json!({"method":"flow.restore_resume", "params":{"run":RUN,"review_id":id,"choice":KEEP}}).to_string();
        let wire = serde_json::from_str(&frame).unwrap();
        assert_eq!(handle_with_checks(fixture.module().clone(), &Caller::OperatorApp, &wire,
            frame.as_bytes(), &connection, checks).await.unwrap(), expected);
        assert!(crate::restore_service::tests::join_job(&connection).await);
        connection.stop().await;
    }).await;
}

#[tokio::test]
async fn unsupported_or_unproven_service_never_reaches_the_writer() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let (review, _) = saved_projection(&fixture);
    let id = review.review_id();
    let writes = store.write_transactions_for_test();
    for (supports, script) in [
        (false, vec![]),
        (true, vec![get_run(run_report(RUN, "stopped"))]),
        (
            true,
            vec![get_run(Reply::Response(
                json!({"op":"restore.run","state":42}),
            ))],
        ),
        (
            true,
            vec![
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Response(
                    json!({"op":"restore.active","run":"invented-active-run"}),
                )),
            ],
        ),
        (
            true,
            vec![
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Disconnect),
            ],
        ),
    ] {
        exercise_at(
            None,
            supports,
            true,
            script,
            |_| {},
            async |service| {
                assert_error(
                    submit(&fixture, service, id, KEEP, checks).await,
                    "restore_pending",
                    &[id],
                );
            },
        )
        .await;
        assert_eq!(store.write_transactions_for_test(), writes);
        assert_eq!(saved(store), None);
    }
}

#[tokio::test]
async fn invalid_checker_batches_never_contact_the_service_or_record_a_decision() {
    let fixture = fixture(Some(RUN), &[FLOW, "invented-second-flow"]);
    let store = fixture.module().rt.store();
    let (review, _) = projection(&fixture);
    let id = review.review_id();
    let writes = store.write_transactions_for_test();
    exercise_at(
        None,
        true,
        true,
        vec![],
        |_| {},
        async |service| {
            for fault in [
                "missing",
                "extra",
                "mismatched",
                "duplicate",
                "not_required",
                "failed",
            ] {
                let result = submit(&fixture, service, id, SWITCH, move |snapshot, deadline| {
                    let mut batch = checks(snapshot, deadline)?;
                    assert_eq!(batch.len(), 2);
                    match fault {
                        "missing" => {
                            batch.pop();
                        }
                        "extra" | "duplicate" => {
                            let digest = if fault == "extra" {
                                [0; 32]
                            } else {
                                batch[0].0
                            };
                            batch.push((
                                digest,
                                review::Checks {
                                    facts_digest: [17; 32],
                                    permission: Permission::Cleared,
                                    key_confirmed: false,
                                    replacement: Replacement::Cleared,
                                },
                            ));
                        }
                        "mismatched" => batch[0].0 = [0; 32],
                        "not_required" => {
                            assert!(snapshot.replacement_checks_pending());
                            batch[0].1.replacement = Replacement::NotRequired;
                        }
                        "failed" => {
                            return Err(basal_core::CoreError::Invalid(
                                "synthetic checker error".into(),
                            ));
                        }
                        _ => unreachable!(),
                    }
                    Ok(batch)
                })
                .await;
                assert_error(result, "internal", &[id]);
            }
        },
    )
    .await;
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(saved(store), None);
}

#[tokio::test]
async fn stale_revision_and_freshly_changed_evidence_refuse_the_choice() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let (review, _) = projection(&fixture);
    let id = review.review_id();
    let script = (0..2)
        .flat_map(|_| finished(run_report(RUN, "finished")))
        .collect();
    let writes = store.write_transactions_for_test();
    exercise_at(
        None,
        true,
        true,
        script,
        |_| {},
        async |service| {
            assert_error(
                submit(&fixture, service, STALE, SWITCH, checks).await,
                "restore_changed",
                &[id],
            );
            let changed = submit(&fixture, service, id, SWITCH, |snapshot, deadline| {
                let mut batch = checks(snapshot, deadline)?;
                batch[0].1.facts_digest = [19; 32];
                Ok(batch)
            })
            .await;
            assert_error(changed, "restore_changed", &[id]);
        },
    )
    .await;
    assert_eq!(saved(store), None);
    assert_eq!(store.write_transactions_for_test(), writes + 2);
}

#[tokio::test]
async fn release_during_the_service_check_returns_repeat_without_restart() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let (review, findings) = saved_projection(&fixture);
    let id = review.review_id();
    let expected = receipt(id, KEEP);
    let writes = store.write_transactions_for_test();
    exercise_at(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        |index| {
            if index == 1 {
                assert_eq!(release(fixture.module(), &review, &findings), expected);
            }
        },
        async |service| {
            assert_eq!(
                submit(&fixture, service, id, KEEP, checks).await.unwrap(),
                expected
            );
        },
    )
    .await;
    assert_eq!(store.write_transactions_for_test(), writes + 2);
    assert_eq!(saved(store), Some(expected));
}

#[tokio::test]
async fn failed_finish_redacts_the_storage_cause_and_never_restarts() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let module = fixture.module();
    let store = module.rt.store();
    let (review, _) = saved_projection(&fixture);
    let id = review.review_id();
    let private = "invented-private-storage-cause";
    store.write(|tx| {
        tx.execute_batch(&format!(
            "CREATE TRIGGER reject_finish BEFORE DELETE ON meta
             WHEN OLD.key='restore.local_initialization' BEGIN SELECT RAISE(ABORT, '{private}'); END;"
        ))?;
        Ok(())
    }).unwrap();
    let writes = store.write_transactions_for_test();
    exercise_at(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        |_| {},
        async |service| {
            let result = submit(&fixture, service, id, KEEP, checks).await;
            assert_eq!(
                result.as_ref().unwrap_err().message,
                "Restore review storage failed."
            );
            assert_error(result, "store_failure", &[id, private]);
        },
    )
    .await;
    assert!(matches!(module.fatal.get(), Some(message) if !message.contains(private)));
    assert_eq!(saved(store), None);
    assert_eq!(store.write_transactions_for_test(), writes + 1);
}

#[tokio::test]
async fn busy_handoff_refuses_a_conflicting_submit_without_retrying() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let (review, findings) = projection(&fixture);
    let id = review.review_id().to_owned();
    let expected = receipt(&id, KEEP);
    let writes = store.write_transactions_for_test();
    let (start, ready) = mpsc::channel();
    let (entered, waiting) = mpsc::channel();
    let (permit, resume) = mpsc::channel();
    let module = fixture.module().clone();
    let other = tokio::task::spawn_blocking(move || {
        ready.recv_timeout(TIMEOUT).unwrap();
        module.rt.store().on_next_write_for_test(move || {
            entered.send(()).unwrap();
            resume.recv_timeout(TIMEOUT).unwrap();
        });
        release(&module, &review, &findings)
    });
    exercise_at(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        |index| {
            if index == 1 {
                // Start the competing writer only after the submit has read its evidence.
                start.send(()).unwrap();
                waiting.recv_timeout(TIMEOUT).unwrap();
            }
        },
        async |service| {
            let result =
                tokio::time::timeout(TIMEOUT, submit(&fixture, service, &id, SWITCH, checks))
                    .await
                    .expect("competing submit waited for the Catalog handoff");
            assert_error(result, "restore_pending", &[&id]);
            permit.send(()).unwrap();
        },
    )
    .await;
    assert_eq!(other.await.unwrap(), expected);
    assert_eq!(store.write_transactions_for_test(), writes + 1);
    assert_eq!(saved(store), Some(expected));
}

#[tokio::test]
async fn dropping_submit_during_commit_still_requests_one_restart() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let (review, _) = saved_projection(&fixture);
    let id = review.review_id();
    let expected = receipt(id, KEEP);
    let writes = store.write_transactions_for_test();
    let (entered, waiting) = oneshot::channel();
    let (permit, resume) = mpsc::channel();
    store.on_next_write_for_test(move || {
        entered.send(()).unwrap();
        resume
            .recv_timeout(TIMEOUT)
            .expect("test did not release the finish writer");
    });
    let (observed, restart_seen) = oneshot::channel();
    let mut observed = Some(observed);
    let mut script = finished(run_report(RUN, "finished"));
    script.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        script,
        |index| {
            if index == 2 {
                assert_eq!(saved(store).as_ref(), Some(&expected));
                observed.take().unwrap().send(()).unwrap();
            }
        },
        async |service| {
            let mut pending = Box::pin(submit(&fixture, service, id, KEEP, checks));
            tokio::select! {
                entered = tokio::time::timeout(TIMEOUT, waiting) => entered.unwrap().unwrap(),
                result = &mut pending => panic!("submit returned before the blocked write: {result:?}"),
            }
            drop(pending);
            permit.send(()).unwrap();
            tokio::time::timeout(TIMEOUT, restart_seen).await.expect("detached submit did not request restart").unwrap();
            assert_eq!(submit(&fixture, service, id, KEEP, no_checks).await.unwrap(), expected);
        },
    )
    .await;
    assert_eq!(store.write_transactions_for_test(), writes + 1);
}
