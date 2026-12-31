use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use basal_core::restore_at_rest::{
    FinishDecision, FinishOutcome,
    review::{self, Checks, Finding, Join, PageError, Permission, Replacement, Review},
};
use serde_json::{Value, json};

use super::{evidence::CheckBatch, *};
use crate::{
    catalog_consumer::tests::RestoreEvidenceFixture,
    restore_service::tests::{
        RUN, Reply, Step, error, exercise_at, get_active, get_run, run_report,
    },
};

const STATUS: &str = "flow.restore_status";
const SUBMIT: &str = "flow.restore_resume";
pub(super) const FLOW: &str = "invented-held-flow";
const OTHER: &str = "invented-other-run";
pub(super) const STALE: &str = "invented-stale-review";
const NOTE: &str = "invented-private-note";
pub(super) const REMINDER_DUE: i64 = 25_000;

pub(super) fn fixture(run: Option<&str>, flows: &[&str]) -> RestoreEvidenceFixture {
    RestoreEvidenceFixture::new(run, flows, Box::new(|_, _, _, _| Ok(json!({"agents": []}))))
}

pub(super) fn checks(snapshot: &Snapshot, _: Instant) -> CheckBatch {
    Ok(snapshot
        .candidates()
        .map(|candidate| (candidate.digest, unavailable()))
        .collect())
}

fn unavailable() -> Checks {
    Checks {
        permission: Permission::Unavailable,
        key_confirmed: false,
        replacement: Replacement::Unavailable,
        facts_digest: [17; 32],
    }
}

pub(super) fn no_checks(_: &Snapshot, _: Instant) -> CheckBatch {
    panic!("a local answer must not gather evidence")
}

pub(super) async fn request(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    params: Value,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> OpResult {
    send(
        fixture,
        service,
        &Caller::OperatorApp,
        STATUS,
        &params.to_string(),
        check,
    )
    .await
}

pub(super) async fn send(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    caller: &Caller,
    method: &str,
    params: &str,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> OpResult {
    let frame = format!(r#"{{"method":"{method}","params":{params}}}"#);
    let wire = serde_json::from_str(&frame).unwrap();
    handle_with_checks(
        fixture.module().clone(),
        caller,
        &wire,
        frame.as_bytes(),
        &restore_service::Connection::new(service),
        check,
    )
    .await
}

pub(super) fn assert_error(result: OpResult, code: &str, private: &[&str]) {
    let error = result.unwrap_err();
    assert_eq!(error.code, code);
    let detail = (code == "restore_pending").then(|| json!({"retryable": true}));
    assert_eq!(error.detail, detail);
    for text in [RUN, OTHER, FLOW, STALE, NOTE]
        .into_iter()
        .chain(private.iter().copied())
    {
        assert!(!format!("{error:?}").contains(text));
    }
}

pub(super) fn finished(run_reply: Reply) -> Vec<Step> {
    vec![
        get_run(run_reply),
        get_active(Reply::Response(json!({"op":"restore.active"}))),
    ]
}

pub(super) fn projection(fixture: &RestoreEvidenceFixture) -> (Review, Vec<Finding>) {
    projection_with(fixture, |_| unavailable())
}

pub(super) fn projection_with(
    fixture: &RestoreEvidenceFixture,
    check: impl FnMut(&review::CandidateDescriptor<'_>) -> Checks,
) -> (Review, Vec<Finding>) {
    let module = fixture.module();
    let snapshot = review::read_store(module.rt.store()).unwrap().unwrap();
    let findings = snapshot.gather(
        module.flow_transport.as_ref(),
        Instant::now() + Duration::from_secs(5),
        check,
    );
    let Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a core review");
    };
    (review, findings)
}

pub(super) fn release(module: &Module, review: &Review, findings: &[Finding]) -> Value {
    let expected = json!({"restore":null, "released":true, "run":RUN,
                          "review_id":review.review_id(), "choice":"keep_all_off"});
    assert_eq!(
        module
            .finish_restore(
                RUN,
                FinishDecision::Reviewed {
                    review_id: review.review_id(),
                    findings,
                    choice: ReleaseChoice::KeepAllOff,
                }
            )
            .unwrap(),
        FinishOutcome::Recorded {
            receipt: Some(expected.clone())
        }
    );
    expected
}

#[tokio::test]
async fn only_an_idle_service_after_a_finished_or_unknown_run_proves_completion() {
    let fixture = fixture(Some(RUN), &[FLOW]);
    let store = fixture.module().rt.store();
    let expected = projection(&fixture).0.status();
    let writes = store.write_transactions_for_test();
    for (params, report) in [
        (json!({}), run_report(RUN, "finished")),
        (json!({"run":RUN}), error("run_unknown")),
    ] {
        exercise_at(
            None,
            true,
            true,
            finished(report),
            |_| {},
            async |service| {
                assert_eq!(
                    request(&fixture, service, params, checks).await.unwrap(),
                    expected
                );
            },
        )
        .await;
    }
    for (supports, script) in [
        (false, vec![]),
        (true, vec![get_run(run_report(RUN, "stopped"))]),
        (true, vec![get_run(run_report(RUN, "running"))]),
        (
            true,
            vec![get_run(Reply::Response(
                json!({"op":"restore.run", "state":42}),
            ))],
        ),
        (
            true,
            vec![
                get_run(run_report(RUN, "finished")),
                get_active(Reply::Response(json!({"op":"restore.active", "run":OTHER}))),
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
                    request(&fixture, service, json!({"run":RUN}), checks).await,
                    "restore_pending",
                    &[],
                );
            },
        )
        .await;
    }
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[tokio::test]
async fn local_answers_send_no_controls_and_replay_still_requires_authority() {
    let held = fixture(Some(RUN), &[FLOW]);
    let (review, findings) = projection(&held);
    let review_id = review.review_id();
    let submit = json!({"run":RUN,"review_id":review_id,"choice":"keep_all_off"}).to_string();
    exercise_at(
        None,
        true,
        true,
        vec![],
        |_| {},
        async |service| {
            assert_error(
                request(&held, service, json!({"run":OTHER}), no_checks).await,
                "restore_changed",
                &[],
            );
            let other = json!({"run":OTHER,"review_id":review_id,"choice":"keep_all_off"});
            assert_error(
                send(
                    &held,
                    service,
                    &Caller::Operator,
                    SUBMIT,
                    &other.to_string(),
                    no_checks,
                )
                .await,
                "restore_changed",
                &[review_id],
            );
        },
    )
    .await;
    let receipt = release(held.module(), &review, &findings);
    exercise_at(
        None,
        false,
        true,
        vec![],
        |_| {},
        async |service| {
            assert_error(
                request(&held, service, json!({}), no_checks).await,
                "restore_pending",
                &[],
            );
            assert_eq!(
                request(&held, service, json!({"run":RUN}), no_checks)
                    .await
                    .unwrap(),
                receipt
            );
            assert_eq!(
                send(
                    &held,
                    service,
                    &Caller::Operator,
                    SUBMIT,
                    &submit,
                    no_checks
                )
                .await
                .unwrap(),
                receipt
            );
        },
    )
    .await;

    // Making the store unavailable lets us detect even a read-only access.
    held.module().shutdown();
    held.module().rt.store().cut();
    exercise_at(
        None,
        true,
        true,
        vec![],
        |_| {},
        async |service| {
            for caller in [
                Caller::Core,
                Caller::Local,
                Caller::Other("unknown".into()),
                Caller::Module {
                    module_id: "invented-package-service".into(),
                },
                Caller::Agent {
                    agent_id: "invented-agent".into(),
                    scope_ref: "head".into(),
                    scope_kind: subc_protocol::scope::ScopeKind::Head,
                },
            ] {
                for (method, params) in [(STATUS, "{}"), (SUBMIT, submit.as_str())] {
                    assert_eq!(
                        send(&held, service, &caller, method, params, no_checks)
                            .await
                            .unwrap_err(),
                        phone_flows::operator(&caller, method).unwrap_err()
                    );
                }
            }
            let duplicate = format!(r#"{{"run":"{RUN}","run":"{RUN}"}}"#);
            assert_error(
                send(
                    &held,
                    service,
                    &Caller::Operator,
                    STATUS,
                    &duplicate,
                    no_checks,
                )
                .await,
                "invalid_params",
                &[],
            );
            assert_eq!(held.module().fatal.get(), None);
            assert_error(
                request(&held, service, json!({}), no_checks).await,
                "store_failure",
                &[],
            );
        },
    )
    .await;
}

#[tokio::test]
async fn bad_checker_answers_do_not_reach_the_service() {
    let fixture = fixture(Some(RUN), &[FLOW, "invented-second-flow"]);
    let store = fixture.module().rt.store();
    let writes = store.write_transactions_for_test();
    exercise_at(
        None,
        true,
        true,
        vec![],
        |_| {},
        async |service| {
            for fault in 0..5 {
                let result = request(&fixture, service, json!({}), move |snapshot, deadline| {
                    let mut batch = checks(snapshot, deadline)?;
                    assert_eq!(batch.len(), 2);
                    match fault {
                        0 => {
                            batch.pop();
                        }
                        1 => batch.push(([0; 32], unavailable())),
                        2 => batch[0].0 = [0; 32],
                        3 => batch.push((
                            batch[0].0,
                            Checks {
                                permission: Permission::Cleared,
                                key_confirmed: false,
                                replacement: Replacement::Cleared,
                                ..unavailable()
                            },
                        )),
                        4 => {
                            assert!(snapshot.replacement_checks_pending());
                            batch[0].1.replacement = Replacement::NotRequired;
                        }
                        _ => unreachable!(),
                    }
                    Ok(batch)
                })
                .await;
                assert_error(result, "internal", &[]);
            }
        },
    )
    .await;
    assert_eq!(store.write_transactions_for_test(), writes);
}

pub(super) fn reminder(run: &str, flow: &str, note: &str) -> RestoreEvidenceFixture {
    RestoreEvidenceFixture::with_setup(
        Some(run),
        &[],
        Box::new(|_, _, _, _| Ok(json!({"agents": []}))),
        |module| {
            let at = jiff::Timestamp::from_millisecond(REMINDER_DUE)
                .unwrap()
                .to_string();
            let params = json!({"at": at, "note": note}).to_string();
            let spec = json!({"at": at}).to_string();
            module.rt.store().write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,package,created_at) VALUES(?1,'remind-at',1)", [flow])?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES(?1,?2,'[]',?3)",
                rusqlite::params![flow, params, i64::MAX],
            )?;
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES(?1,1,?2,'active',1,?3,1)",
                rusqlite::params![flow, spec, REMINDER_DUE],
            )?;
            Ok(())
        }).unwrap();
        },
    )
}

#[tokio::test]
async fn named_pages_use_the_core_projection_and_refuse_stale_or_invalid_offsets() {
    let fixture = reminder(RUN, FLOW, NOTE);
    fixture.module().rt.config().clock.set(REMINDER_DUE);
    let (review, _) = projection(&fixture);
    let id = review.review_id();
    let page = review.page(RUN, id, 0).unwrap();
    assert_eq!(page["reminders"][0]["note"], NOTE);
    assert_eq!(page["reminders"][0]["outcome"], "not_started");
    assert_eq!(page["next_offset"], Value::Null);
    let script = (0..3)
        .flat_map(|_| finished(run_report(RUN, "finished")))
        .collect();
    exercise_at(
        None,
        true,
        true,
        script,
        |_| {},
        async |service| {
            assert_eq!(
                request(
                    &fixture,
                    service,
                    json!({"run":RUN,"review_id":id,"offset":0}),
                    checks
                )
                .await
                .unwrap(),
                page
            );
            assert_error(
                request(
                    &fixture,
                    service,
                    json!({"run":RUN,"review_id":id,"offset":1}),
                    checks,
                )
                .await,
                "invalid_params",
                &[id],
            );
            assert_error(
                request(
                    &fixture,
                    service,
                    json!({"run":RUN,"review_id":STALE,"offset":0}),
                    checks,
                )
                .await,
                "restore_changed",
                &[id],
            );
        },
    )
    .await;
}

#[tokio::test]
async fn pages_that_do_not_fit_return_internal_without_private_data() {
    // Restore bounds the size of copied notes. Use a row where adding a note
    // within that bound pushes the rendered page over its limit.
    let flow = "f".repeat(62 * 1024);
    let note = NOTE.repeat(190);
    let long_run = "r".repeat(64 * 1024);
    for (run, flow, note, failure) in [
        (RUN, flow.as_str(), note.as_str(), PageError::RowTooLarge),
        (long_run.as_str(), FLOW, NOTE, PageError::EnvelopeTooLarge),
    ] {
        let fixture = reminder(run, flow, note);
        fixture.module().rt.config().clock.set(REMINDER_DUE);
        let (review, _) = projection(&fixture);
        let id = review.review_id();
        assert_eq!(review.page(run, id, 0), Err(failure));
        let mut script = finished(error("run_unknown"));
        script[0].0["run"] = json!(run);
        exercise_at(
            None,
            true,
            true,
            script,
            |_| {},
            async |service| {
                assert_error(
                    request(
                        &fixture,
                        service,
                        json!({"run":run,"review_id":id,"offset":0}),
                        checks,
                    )
                    .await,
                    "internal",
                    &[run, flow, note, id],
                );
            },
        )
        .await;
    }
}

async fn raced_read<T: Send + 'static>(
    fixture: &RestoreEvidenceFixture,
    params: Value,
    change: impl FnOnce() -> T + Send + 'static,
) -> (OpResult, T) {
    let (seen, waiting) = mpsc::channel();
    let (permit, blocked) = mpsc::channel();
    let job = tokio::task::spawn_blocking(move || {
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let result = change();
        permit.send(()).unwrap();
        result
    });
    let checks_called = Arc::new(AtomicUsize::new(0));
    let counted = checks_called.clone();
    let mut result = None;
    exercise_at(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        |index| {
            if index == 0 {
                assert_eq!(checks_called.load(Ordering::SeqCst), 1);
                seen.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        },
        async |service| {
            result = Some(
                request(fixture, service, params, move |snapshot, deadline| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    checks(snapshot, deadline)
                })
                .await,
            );
        },
    )
    .await;
    assert_eq!(checks_called.load(Ordering::SeqCst), 1);
    (result.unwrap(), job.await.unwrap())
}

fn read_params(review_id: &str) -> [Value; 3] {
    [
        json!({}),
        json!({"run":RUN}),
        json!({"run":RUN,"review_id":review_id,"offset":0}),
    ]
}

#[tokio::test]
async fn deadline_crossing_while_the_service_read_is_blocked_invalidates_the_review() {
    for index in 0..3 {
        let fixture = reminder(RUN, FLOW, NOTE);
        let (before, _) = projection(&fixture);
        assert_eq!(before.status()["restore"]["missed"], 0);
        let store = fixture.module().rt.store();
        let writes = store.write_transactions_for_test();
        let clock = fixture.module().rt.config().clock.clone();
        let initial_ms = clock.now_ms();
        let (result, ()) = raced_read(
            &fixture,
            read_params(before.review_id())[index].clone(),
            move || clock.set(REMINDER_DUE),
        )
        .await;
        assert_error(
            result,
            ["restore_pending", "restore_pending", "restore_changed"][index],
            &[before.review_id()],
        );
        assert_eq!(store.write_transactions_for_test(), writes + 1);
        fixture.module().rt.config().clock.set(initial_ms);
        let (after, _) = projection(&fixture);
        assert_eq!(after.status()["restore"]["missed"], 1);
        assert_ne!(before.review_id(), after.review_id());
        assert_eq!(store.write_transactions_for_test(), writes + 1);
    }
}

#[tokio::test]
async fn release_while_the_service_read_is_blocked_returns_the_current_local_answer() {
    for index in 0..3 {
        let fixture = fixture(Some(RUN), &[FLOW]);
        let (review, findings) = projection(&fixture);
        let review_id = review.review_id().to_owned();
        let params = read_params(&review_id)[index].clone();
        let module = fixture.module().clone();
        let (result, (receipt, writes)) = raced_read(&fixture, params, move || {
            let receipt = release(&module, &review, &findings);
            (receipt, module.rt.store().write_transactions_for_test())
        })
        .await;
        match index {
            0 => assert_error(result, "restore_pending", &[]),
            1 => assert_eq!(result.unwrap(), receipt),
            2 => assert_error(result, "restore_changed", &[&review_id]),
            _ => unreachable!(),
        }
        assert_eq!(
            fixture.module().rt.store().write_transactions_for_test(),
            writes
        );
    }
}

#[tokio::test]
async fn a_catalog_pin_change_rejects_the_original_findings_on_reread() {
    let fixture = RestoreEvidenceFixture::with_catalog_pin(
        RUN,
        Box::new(|_, _, _, _| Ok(json!({"agents": []}))),
    );
    let store = fixture.module().rt.store();
    let before = review::read_store(store).unwrap().unwrap();
    assert_eq!(
        before.candidates().next().unwrap().catalog_qualified,
        Some(true)
    );
    let (review, findings) = projection(&fixture);
    let id = review.review_id();
    let module = fixture.module().clone();
    let (result, ()) = raced_read(
        &fixture,
        json!({"run":RUN,"review_id":id,"offset":0}),
        move || {
            module
                .rt
                .store()
                .write(|tx| {
                    assert_eq!(
                        tx.execute(
                            "UPDATE catalog_installs SET incarnation='changed-catalog-pin'",
                            []
                        )?,
                        1
                    );
                    Ok(())
                })
                .unwrap();
        },
    )
    .await;
    assert_error(result, "restore_changed", &[id]);
    let after = review::read_store(store).unwrap().unwrap();
    assert!(matches!(after.join(&findings).unwrap(), Join::Rejected(_)));
}
