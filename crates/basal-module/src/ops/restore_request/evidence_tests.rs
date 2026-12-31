use super::*;
use crate::catalog_consumer::tests::RestoreEvidenceFixture;
use basal_core::restore_at_rest::{
    FinishDecision, FinishOutcome,
    review::{Permission, Replacement},
};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const RUN: &str = "invented-restore-run";
const OTHER_RUN: &str = "invented-other-run";
const FLOW: &str = "invented-flow";
const REVIEW: &str = "invented-review";
const STATUS: &str = "flow.restore_status";
const SUBMIT: &str = "flow.restore_resume";

async fn request(
    fixture: &RestoreEvidenceFixture,
    method: &str,
    params: Value,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> Result<Prepared, OpError> {
    let frame = json!({"method": method, "params": params}).to_string();
    prepare(
        fixture.module().clone(),
        &Caller::OperatorApp,
        &serde_json::from_str(&frame).unwrap(),
        frame.as_bytes(),
        check,
    )
    .await
}

fn no_checks(_: &Snapshot, _: Instant) -> CheckBatch {
    panic!("a local answer must not gather evidence")
}

fn local_fixture(run: Option<&str>, flows: &[&str]) -> RestoreEvidenceFixture {
    RestoreEvidenceFixture::new(
        run,
        flows,
        Box::new(|_, _, _, _| panic!("unexpected residence read")),
    )
}

fn assert_error<T>(outcome: Result<T, OpError>, code: &str) -> OpError {
    let error = outcome.err().expect("expected a refusal");
    assert_eq!(error.code, code);
    for private in [RUN, OTHER_RUN, FLOW, REVIEW, "invented-private-note"] {
        assert!(!format!("{error:?}").contains(private));
    }
    match code {
        "restore_changed" => assert_eq!(
            error.detail,
            Some(json!({"causes":[{"code":"restore_changed","group":"settings"}]}))
        ),
        "restore_pending" if error.message == OpError::RESTORE_RESTART_PENDING => {
            assert_eq!(error.detail, Some(json!({"retryable":true})));
        }
        "restore_pending" => assert_eq!(
            error.detail,
            Some(
                json!({"retryable":true,"causes":[{"code":"restore_review_not_ready","group":"wait"}]})
            )
        ),
        _ => assert_eq!(error.detail, None),
    }
    error
}

fn answer(outcome: Result<Prepared, OpError>) -> Value {
    match outcome.unwrap() {
        Prepared::Answer(value) => value,
        Prepared::Held { .. } => panic!("expected a local answer"),
    }
}

fn batch(
    snapshot: &Snapshot,
    permission: Permission,
    replacement: Replacement,
) -> Vec<([u8; 32], Checks)> {
    snapshot
        .candidates()
        .map(|row| {
            (
                row.digest,
                Checks {
                    facts_digest: [17; 32],
                    permission,
                    key_confirmed: false,
                    replacement,
                },
            )
        })
        .collect()
}

fn cleared(snapshot: &Snapshot, _: Instant) -> CheckBatch {
    Ok(batch(snapshot, Permission::Cleared, Replacement::Cleared))
}

fn unavailable(snapshot: &Snapshot, _: Instant) -> CheckBatch {
    Ok(batch(
        snapshot,
        Permission::Unavailable,
        Replacement::Unavailable,
    ))
}

#[tokio::test]
async fn pristine_and_empty_holds_answer_without_gathering() {
    for run in [None, Some(RUN)] {
        let fixture = local_fixture(run, &[]);
        let store = fixture.module().rt.store();
        let writes = store.write_transactions_for_test();
        let status = request(&fixture, STATUS, json!({}), no_checks).await;
        let named = if run.is_none() {
            assert_eq!(answer(status), json!({"restore": null}));
            "restore_changed"
        } else {
            assert_error(status, "restore_pending");
            "restore_pending"
        };

        for (method, params) in [
            (STATUS, json!({"run": RUN})),
            (
                STATUS,
                json!({"run": RUN, "review_id": REVIEW, "offset": 0}),
            ),
            (
                SUBMIT,
                json!({"run": RUN, "review_id": REVIEW, "choice": "keep_all_off"}),
            ),
        ] {
            let code = if params.get("offset").is_some() {
                "restore_changed"
            } else {
                named
            };
            assert_error(
                request(&fixture, method, params.clone(), no_checks).await,
                code,
            );
            let mut other = params;
            other["run"] = json!(OTHER_RUN);
            assert_error(
                request(&fixture, method, other, no_checks).await,
                "restore_changed",
            );
        }
        assert_eq!(store.write_transactions_for_test(), writes);
    }
}

#[tokio::test]
async fn released_store_returns_only_the_matching_receipt_even_after_reopen() {
    let fixture = RestoreEvidenceFixture::new(
        Some(RUN),
        &[FLOW],
        Box::new(|_, _, _, _| Ok(json!({"agents": []}))),
    );
    let Prepared::Held {
        run,
        findings,
        review,
        request: parsed,
    } = request(&fixture, STATUS, json!({}), unavailable)
        .await
        .unwrap()
    else {
        panic!("a held flow is reviewed even when none can resume");
    };
    assert_eq!(parsed, Request::Status {});
    assert_eq!(run, RUN);
    assert!(review.would_resume().is_empty());
    let review_id = review.review_id();
    let decision = FinishDecision::Reviewed {
        review_id,
        findings: &findings,
        choice: ReleaseChoice::KeepAllOff,
    };
    let receipt = json!({"restore": null, "released": true, "run": RUN, "review_id": review_id, "choice": "keep_all_off"});
    assert_eq!(
        fixture.module().finish_restore(RUN, decision).unwrap(),
        FinishOutcome::Recorded {
            receipt: Some(receipt.clone())
        }
    );

    async fn assert_local(fixture: &RestoreEvidenceFixture, review_id: &str, receipt: &Value) {
        let store = fixture.module().rt.store();
        let writes = store.write_transactions_for_test();
        let current = request(fixture, STATUS, json!({}), no_checks).await;
        if fixture.module().automations_held() {
            let error = assert_error(current, "restore_pending");
            assert_eq!(error.detail, Some(json!({"retryable":true})));
        } else {
            assert_eq!(answer(current), json!({"restore": null}));
        }
        assert_eq!(
            &answer(request(fixture, STATUS, json!({"run": RUN}), no_checks).await),
            receipt
        );
        assert_eq!(
            &answer(
                request(
                    fixture,
                    SUBMIT,
                    json!({"run": RUN, "review_id": review_id, "choice": "keep_all_off"}),
                    no_checks
                )
                .await
            ),
            receipt
        );
        for (method, params) in [
            (STATUS, json!({"run": OTHER_RUN})),
            (
                STATUS,
                json!({"run": RUN, "review_id": review_id, "offset": 0}),
            ),
            (
                SUBMIT,
                json!({"run": OTHER_RUN, "review_id": review_id, "choice": "keep_all_off"}),
            ),
            (
                SUBMIT,
                json!({"run": RUN, "review_id": REVIEW, "choice": "keep_all_off"}),
            ),
            (
                SUBMIT,
                json!({"run": RUN, "review_id": review_id, "choice": "switch_back_on"}),
            ),
        ] {
            let error = assert_error(
                request(fixture, method, params, no_checks).await,
                "restore_changed",
            );
            assert!(!error.message.contains(review_id));
        }
        assert_eq!(store.write_transactions_for_test(), writes);
    }

    assert_local(&fixture, review_id, &receipt).await;
    assert_local(&fixture.reopen(), review_id, &receipt).await;
}

#[tokio::test]
async fn malformed_checker_batches_never_clear_a_read_or_submission() {
    let lookups = Arc::new(AtomicUsize::new(0));
    let peer = lookups.clone();
    let fixture = RestoreEvidenceFixture::new(
        Some(RUN),
        &[FLOW, "invented-second-flow"],
        Box::new(move |_, _, _, _| {
            peer.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"agents": []}))
        }),
    );
    let store = fixture.module().rt.store();
    let writes = store.write_transactions_for_test();

    for (method, params) in [
        (STATUS, json!({})),
        (
            SUBMIT,
            json!({"run": RUN, "review_id": REVIEW, "choice": "switch_back_on"}),
        ),
    ] {
        let before = lookups.load(Ordering::SeqCst);
        for fault in ["missing", "extra", "mismatched", "duplicate", "failed"] {
            let result = request(&fixture, method, params.clone(), move |snapshot, _| {
                assert_eq!(snapshot.held_count(), 2);
                let mut answers = batch(snapshot, Permission::Cleared, Replacement::Cleared);
                match fault {
                    "missing" => {
                        answers.pop();
                    }
                    "extra" => answers.push((
                        [0; 32],
                        Checks {
                            facts_digest: [17; 32],
                            permission: Permission::Cleared,
                            key_confirmed: false,
                            replacement: Replacement::Cleared,
                        },
                    )),
                    "mismatched" => answers[0].0 = [0; 32],
                    "duplicate" => {
                        answers[0].1.permission = Permission::Unavailable;
                        answers.push((
                            answers[0].0,
                            Checks {
                                facts_digest: [17; 32],
                                permission: Permission::Cleared,
                                key_confirmed: false,
                                replacement: Replacement::Cleared,
                            },
                        ));
                    }
                    "failed" => return Err(CoreError::Invalid("synthetic checker error".into())),
                    _ => unreachable!(),
                }
                Ok(answers)
            })
            .await;
            assert_error(result, "internal");
        }
        assert_eq!(lookups.load(Ordering::SeqCst), before);

        let result = request(&fixture, method, params, |snapshot, _| {
            assert!(snapshot.replacement_checks_pending());
            Ok(batch(
                snapshot,
                Permission::Cleared,
                Replacement::NotRequired,
            ))
        })
        .await;
        assert_error(result, "internal");
        assert_eq!(lookups.load(Ordering::SeqCst), before + 1);
    }
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[tokio::test]
async fn a_displaced_run_never_reaches_the_checker_or_residence() {
    let fixture = local_fixture(Some(RUN), &[FLOW]);
    for (method, params) in [
        (STATUS, json!({"run": OTHER_RUN})),
        (
            STATUS,
            json!({"run": OTHER_RUN, "review_id": REVIEW, "offset": 0}),
        ),
        (
            SUBMIT,
            json!({"run": OTHER_RUN, "review_id": REVIEW, "choice": "switch_back_on"}),
        ),
    ] {
        assert_error(
            request(&fixture, method, params, no_checks).await,
            "restore_changed",
        );
    }
}

#[test]
fn unavailable_checks_returned_after_the_deadline_do_not_discard_the_review() {
    let fixture = local_fixture(Some(RUN), &[FLOW]);
    let module = fixture.module();
    let snapshot = read_snapshot(module).unwrap().unwrap();
    let deadline = Instant::now() - Duration::from_secs(1);
    let mut checked = false;
    let (_, review) = gather(module, &snapshot, deadline, |snapshot, received| {
        assert_eq!(received, deadline);
        checked = true;
        unavailable(snapshot, received)
    })
    .unwrap();
    assert!(checked);
    assert!(review.would_resume().is_empty());
}

#[tokio::test]
async fn ordinary_held_reads_join_fresh_residence_without_a_writer() {
    let epoch = Arc::new(AtomicU64::new(0));
    let observed = epoch.clone();
    let fixture = RestoreEvidenceFixture::new(
        Some(RUN),
        &[FLOW],
        Box::new(move |module, method, params, timeout| {
            assert_eq!((module, method), ("entorhinal", "agent.where_many"));
            assert!(timeout <= Duration::from_secs(5));
            let ids = params["agentIds"].as_array().unwrap();
            assert_eq!(ids.len(), 1);
            Ok(
                json!({"agents": [{"agent_id": ids[0], "known": true, "stale": false, "status": "held_here", "epoch": observed.load(Ordering::SeqCst)}]}),
            )
        }),
    );
    let store = fixture.module().rt.store();
    let writes = store.write_transactions_for_test();
    let mut review_ids = Vec::new();
    for (claim, eligible) in [(0, false), (1, true), (2, true)] {
        epoch.store(claim, Ordering::SeqCst);
        let module = fixture.module().clone();
        let Prepared::Held { review, .. } = request(
            &fixture,
            STATUS,
            json!({"run": RUN}),
            move |snapshot, deadline| {
                assert_eq!(
                    read_snapshot(&module).unwrap().unwrap().run_id(),
                    snapshot.run_id()
                );
                cleared(snapshot, deadline)
            },
        )
        .await
        .unwrap() else {
            panic!("expected a held review");
        };
        assert_eq!(review.row(FLOW).unwrap()["would_resume"], eligible);
        assert!(!review_ids.iter().any(|id| id == review.review_id()));
        review_ids.push(review.review_id().to_owned());
    }
    assert_eq!(store.write_transactions_for_test(), writes);
}

#[tokio::test]
async fn authentication_and_raw_decoding_precede_store_access() {
    let fixture = local_fixture(Some(RUN), &[FLOW]);
    // Stop background readers so they cannot report the simulated storage failure first.
    fixture.module().shutdown();
    fixture.module().rt.store().cut();
    let body = format!(
        r#"{{"method":"{SUBMIT}","params":{{"run":"{RUN}","review_id":"{REVIEW}","choice":"switch_back_on","choice":"keep_all_off"}}}}"#
    );
    let wire: WireRequest = serde_json::from_str(&body).unwrap();
    let denied = prepare(
        fixture.module().clone(),
        &Caller::Local,
        &wire,
        body.as_bytes(),
        no_checks,
    )
    .await;
    assert_eq!(
        denied.err().unwrap(),
        super::super::phone_flows::operator(&Caller::Local, SUBMIT).unwrap_err()
    );
    assert_error(
        prepare(
            fixture.module().clone(),
            &Caller::Operator,
            &wire,
            body.as_bytes(),
            no_checks,
        )
        .await,
        "invalid_params",
    );
    assert_eq!(fixture.module().fatal.get(), None);

    assert_error(
        request(&fixture, STATUS, json!({}), no_checks).await,
        "store_failure",
    );
    assert!(fixture.module().fatal.get().is_some());
}

#[tokio::test]
async fn core_and_blocking_errors_hide_private_causes() {
    let fixture = local_fixture(None, &[]);
    let module = fixture.module();
    let private = "invented-private-note";
    for (error, code) in [
        (CoreError::Invalid(private.into()), "internal"),
        (CoreError::Unavailable(private.into()), "restore_pending"),
    ] {
        assert_error::<()>(Err(core_error(module, error)), code);
        assert_eq!(module.fatal.get(), None);
    }
    let error = assert_error::<()>(
        Err(core_error(module, CoreError::Store(private.into()))),
        "store_failure",
    );
    assert_eq!(error.message, "Restore review storage failed.");
    assert!(!module.fatal.get().unwrap().contains(private));
    assert_error(
        blocking::<()>(|| panic!("scripted blocking failure")).await,
        "internal",
    );
}
