use super::*;
use basal_host::{
    Sent, UnknownReason,
    flow_refusal::{FlowRefusal, RefusalReason},
};

fn catalog_copy(f: &Fixture, version: u32) {
    f.install(
        "cutover",
        version,
        json!({"ops":[{"module":"test","op":"keyed"}]}),
    );
    f.rt.store().write(|tx| {
        tx.execute_batch("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
            SELECT 'catalog',version,'item','incarnation',code_hash,script,manifest,1,'[]',1,1 FROM installs WHERE flow_id='cutover';
            UPDATE flows SET package='catalog',owner='agent_reader' WHERE flow_id='cutover';
            INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_via,serving_install_id)
            SELECT 'cutover','catalog','agent_reader','on',1,version,'catalog_install','catalog-install'
            FROM catalog_installs WHERE package='catalog' AND installed=1;")?;
        Ok(())
    }).unwrap();
}

fn catalog_wait(store: &Store, waiting: bool) {
    store
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET awaiting_local_check=?1 WHERE package='catalog'",
                [waiting],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn waiting_catalog_dispatch_records_unsent_through_restart() {
    struct CutBeforeSend(Mutex<Option<Arc<Store>>>);
    impl crate::Hooks for CutBeforeSend {
        fn at(&self, _: &str, boundary: &crate::Boundary) -> crate::Step {
            if matches!(boundary, crate::Boundary::DriverSynced { .. })
                && let Some(store) = self.0.lock().unwrap().take()
            {
                catalog_wait(&store, true);
            }
            crate::Step::Continue
        }
    }
    for prior_send in [false, true] {
        let hooks = Arc::new(CutBeforeSend(Mutex::new(None)));
        let f = Fixture::with_hooks(true, hooks.clone());
        catalog_copy(&f, 1);
        let id = f.admit("cutover", "first");
        let blocked = WorkerMessage::Blocked { awaiting: vec![0] };
        let first = || {
            vec![
                op(0, "keyed", json!({})),
                blocked.clone(),
                suspended(vec![0]),
            ]
        };
        if prior_send {
            f.host
                .transports
                .lock()
                .unwrap()
                .push_back(Err(TransportError::Unavailable {
                    sent: Sent::Maybe(UnknownReason::ConnectionLost),
                    detail: "route lost".into(),
                }));
            assert_eq!(
                f.rt.activate(&id, &mut ScriptedWorker::new(first()))
                    .unwrap(),
                ActivationEnd::Suspended { awaited: vec![0] }
            );
            f.rt.quiesce();
            let retry =
                f.rt.fixture_call_state(&id, 0)
                    .unwrap()
                    .deferred
                    .unwrap()
                    .retry_not_before;
            f.clock.set(retry);
        }
        *hooks.0.lock().unwrap() = Some(f.rt.shared.store.clone());
        let started = f.clock.now_ms();
        let messages = if prior_send {
            vec![blocked.clone(), suspended(vec![0])]
        } else {
            first()
        };
        assert_eq!(
            f.rt.activate(&id, &mut ScriptedWorker::new(messages))
                .unwrap(),
            ActivationEnd::Suspended { awaited: vec![0] }
        );
        f.rt.quiesce();
        assert_eq!(f.host.sent.lock().unwrap().len(), usize::from(prior_send));
        let state = f.rt.fixture_call_state(&id, 0).unwrap();
        let deferred = state.deferred.clone().unwrap();
        assert!(deferred.proven_unsent && deferred.refund_dispatch);
        assert!(
            deferred.retry_not_before
                >= started + f.rt.config.install_gate_retry.as_millis() as i64
        );
        assert_eq!(state.prior_maybe_sent(), prior_send);

        let f = f.restart();
        let recovered = f.rt.fixture_call_state(&id, 0).unwrap();
        assert_eq!(recovered.deferred, Some(deferred.clone()));
        assert_eq!(recovered.prior_maybe_sent(), prior_send);
        assert!(!f.rt.startable().unwrap().iter().any(|(run, _)| run == &id));
        catalog_wait(f.rt.store(), false);
        f.clock.set(deferred.retry_not_before);
        let mut worker = ScriptedWorker::new(vec![blocked, finished()]);
        assert!(matches!(
            f.rt.activate(&id, &mut worker).unwrap(),
            ActivationEnd::Succeeded { .. }
        ));
        assert_eq!(
            f.host.sent.lock().unwrap().len(),
            usize::from(prior_send) + 1
        );
        assert_eq!(f.host.committed.lock().unwrap().len(), 1);
    }
}

#[test]
fn waiting_catalog_dispatch_ready_cutover_distinguishes_authorization_and_drains_other_events() {
    use crate::catalog_consumer::{Commit, Root};

    type SendGate = (
        String,
        std::sync::mpsc::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );
    struct BeforeAuthorization(Mutex<Option<SendGate>>);
    impl crate::Hooks for BeforeAuthorization {
        fn at(&self, id: &str, boundary: &crate::Boundary) -> crate::Step {
            if matches!(boundary, crate::Boundary::DriverSynced { .. }) {
                let mut gate = self.0.lock().unwrap();
                if gate.as_ref().is_some_and(|(run, _, _)| run == id) {
                    let (_, entered, release) = gate.take().unwrap();
                    drop(gate);
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(10)).unwrap();
                }
            }
            crate::Step::Continue
        }
    }

    let hooks = Arc::new(BeforeAuthorization(Mutex::new(None)));
    let f = Fixture::with_hooks(true, hooks.clone());
    let old =
        f.rt.prepare_catalog_root(Root {
            package: "catalog".into(),
            version: 1,
            item_id: "@example/catalog".into(),
            incarnation: "test".into(),
            catalog_semver: "1.0.0".into(),
            archive_sha256: "old-archive".into(),
            manifest: json!({"id":"catalog","version":1,"purpose":"Test ready cutover",
            "explanation":"An older version used to test a return to a waiting pin.",
            "trigger":{"schedule":{"interval":"1h"}}})
            .to_string(),
            script: "return 1;".into(),
        })
        .unwrap();
    assert!(matches!(
        f.rt.commit_catalog_generation(0, "old", std::slice::from_ref(&old), &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    f.rt.store().write(|tx| {
        tx.execute("UPDATE catalog_installs SET awaiting_local_check=1,installed=0 WHERE package='catalog' AND version=1", [])?;
        Ok(())
    }).unwrap();
    catalog_copy(&f, 2);
    f.catalog.add_agent("agent_later");
    f.install(
        "cutover-later",
        2,
        json!({"ops":[{"module":"test","op":"keyed"}]}),
    );
    f.rt.store().write(|tx| {
        tx.execute_batch("UPDATE flows SET package='catalog',owner='agent_later' WHERE flow_id='cutover-later';
            INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_via,serving_install_id)
            VALUES('cutover-later','catalog','agent_later','on',1,2,'catalog_install','catalog-install');")?;
        Ok(())
    }).unwrap();
    f.catalog.set_event(
        "test",
        "received",
        1,
        basal_host::EventDecl {
            headers: vec![],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Resolved {
                resolve_op: "query".into(),
            },
        },
    );
    f.install(
        "subscriber",
        1,
        json!({"trigger":{"events":[{"module":"test","name":"received","version":1}]}}),
    );
    let max = f.rt.config().rate.max_runs;
    let events = (0..=max)
        .map(|key| crate::events::Notice {
            published_at_ms: f.clock.now_ms(),
            subject: "ck.account.event.test.received.v1".into(),
            event_key: format!("{key:064x}"),
            digest: "0".repeat(64),
            headers: Default::default(),
        })
        .collect::<Vec<_>>();
    let report = f.rt.admit_events(&events).unwrap();
    assert_eq!(report.admitted, max as usize);
    assert_eq!(report.queued, 1);
    let id = f.admit("cutover", "first");
    let later = f.admit("cutover-later", "later");
    let (entered, at) = std::sync::mpsc::channel();
    let (release, paused) = std::sync::mpsc::channel();
    *f.host.before_send.lock().unwrap() = Some(Box::new(move || {
        entered.send(()).unwrap();
        paused.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    std::thread::scope(|s| {
        let run = s.spawn(|| {
            let mut worker = ScriptedWorker::new(vec![
                op(0, "keyed", json!({})),
                WorkerMessage::Blocked { awaiting: vec![0] },
                finished(),
            ]);
            f.rt.activate(&id, &mut worker).unwrap()
        });
        at.recv_timeout(Duration::from_secs(10)).unwrap();
        let (entered, at) = std::sync::mpsc::channel();
        let (authorize, blocked) = std::sync::mpsc::channel();
        *hooks.0.lock().unwrap() = Some((later.clone(), entered, blocked));
        let later_run = s.spawn(|| {
            let mut worker = ScriptedWorker::new(vec![
                op(0, "keyed", json!({})),
                WorkerMessage::Blocked { awaiting: vec![0] },
                suspended(vec![0]),
            ]);
            f.rt.activate(&later, &mut worker).unwrap()
        });
        at.recv_timeout(Duration::from_secs(10)).unwrap();
        // The commit and the subsequent reads finish while transport waits:
        // the earlier dispatch holds neither the actor nor SQLite lock.
        assert!(matches!(
            f.rt.commit_catalog_generation(1, "cutover", &[old], &[])
                .unwrap(),
            Commit::Applied {
                reserved_cards: false,
                ..
            }
        ));
        assert_eq!(
            f.rt.admit_trigger("cutover", "after-cutover", JsonText::new("{}").unwrap())
                .unwrap(),
            Admission::Frozen
        );
        assert!(
            f.rt.store()
                .read(|conn| crate::standing::serving_approval(conn, "cutover"))
                .unwrap()
                .is_none()
        );
        assert!(f.rt.fixture_call_state(&id, 0).unwrap().intent.is_some());
        authorize.send(()).unwrap();
        assert_eq!(
            later_run.join().unwrap(),
            ActivationEnd::Suspended { awaited: vec![0] }
        );
        assert!(f.host.sent.lock().unwrap().is_empty());
        f.clock
            .set(f.clock.now_ms() + f.rt.config().rate.window.as_millis() as i64);
        assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
        assert_eq!(f.rt.drain_event_backlog().unwrap(), 0);
        release.send(()).unwrap();
        assert!(matches!(
            run.join().unwrap(),
            ActivationEnd::Succeeded { .. }
        ));
    });
    f.rt.quiesce();
    let deferred =
        f.rt.fixture_call_state(&later, 0)
            .unwrap()
            .deferred
            .unwrap();
    assert!(deferred.proven_unsent && deferred.refund_dispatch);
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    assert_eq!(f.host.committed.lock().unwrap().len(), 1);
}

#[test]
fn keyed_transport_retries_keep_the_key_and_acknowledge_the_actual_attempt() {
    let f = Fixture::new(true);
    f.install("retry", 1, json!({"ops":[{"module":"test","op":"keyed"}]}));
    let id = f.admit("retry", "first");
    f.host.transports.lock().unwrap().extend([
        Err(TransportError::Unavailable {
            sent: Sent::Maybe(UnknownReason::ConnectionLost),
            detail: "route restarting".into(),
        }),
        Err(TransportError::Unavailable {
            sent: Sent::Maybe(UnknownReason::ConnectionLost),
            detail: "route restarting".into(),
        }),
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new("7").unwrap(),
        ))),
    ]);
    for attempt in 1..=3 {
        assert!(f.rt.startable().unwrap().iter().any(|(run, _)| run == &id));
        let mut messages = Vec::new();
        if attempt == 1 {
            messages.push(op(0, "keyed", json!({})));
        }
        messages.push(WorkerMessage::Blocked { awaiting: vec![0] });
        messages.push(if attempt == 3 {
            finished()
        } else {
            suspended(vec![0])
        });
        let mut worker = ScriptedWorker::new(messages);
        let end = f.rt.activate(&id, &mut worker).unwrap();
        if attempt < 3 {
            assert_eq!(end, ActivationEnd::Suspended { awaited: vec![0] });
            let deferred = f.rt.fixture_call_state(&id, 0).unwrap().deferred.unwrap();
            // The deferral is recorded before the old dispatch thread exits.
            // Join it, or the next activation could find the call still in
            // flight and requeue instead of sending the retry.
            f.rt.quiesce();
            f.clock.set(deferred.retry_not_before);
        } else {
            assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
        }
    }
    let sent = f.host.sent.lock().unwrap();
    assert_eq!(
        sent.iter().map(|r| r.attempt).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert!(
        sent.iter()
            .all(|r| r.idempotency_key == sent[0].idempotency_key)
    );
    assert_eq!(f.host.committed.lock().unwrap()[0].attempt, 3);
}

#[test]
fn ambiguous_unkeyed_transport_is_not_retried_and_readers_show_reconciliation() {
    let f = Fixture::new(false);
    f.install(
        "uncertain",
        1,
        json!({"ops":[{"module":"test","op":"write"}]}),
    );
    let id = f.admit("uncertain", "first");
    f.host
        .transports
        .lock()
        .unwrap()
        .push_back(Err(TransportError::Unavailable {
            sent: Sent::Maybe(UnknownReason::ConnectionLost),
            detail: "route closed".into(),
        }));
    let mut worker = ScriptedWorker::new(vec![
        op(0, "write", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::NeedsReconcile { positions: vec![0] }
    );
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);
    assert_eq!(f.rt.run(&id).unwrap().state, RunState::NeedsReconcile);
    assert_eq!(
        f.rt.unknown_reason(&id, 0).unwrap(),
        Some(UnknownReason::ConnectionLost)
    );
    assert_eq!(f.rt.health().unwrap().unknown_calls, vec![(id.clone(), 0)]);
    let candidates = f.rt.reconcile_candidates();
    assert_eq!(candidates, [id.clone()].into());
    assert_eq!(
        f.rt.store()
            .read(|c| crate::ops::reconcile_flows(c, &candidates))
            .unwrap(),
        ["uncertain".to_owned()].into()
    );
    assert_eq!(
        f.rt.flow_health().unwrap()[0].needs_reconcile,
        vec![id.clone()]
    );
    assert_eq!(f.rt.decisions_due().unwrap().len(), 1);
    f.rt.cancel(&id, "operator").unwrap();
    assert!(
        f.rt.store()
            .read(|c| crate::ops::reconcile_flows(c, &candidates))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn exhausted_query_transport_is_a_typed_rejection_not_an_unknown_write() {
    struct HoldDispatch {
        reached: std::sync::mpsc::Sender<()>,
        resume: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl crate::Hooks for HoldDispatch {
        fn at(&self, _: &str, _: &crate::Boundary) -> crate::Step {
            crate::Step::Continue
        }
        fn before_dispatch_drop(&self, _: &str, _: u64) {
            let resume = self.resume.lock().unwrap().take();
            if let Some(resume) = resume {
                self.reached.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }
    }
    let (reached, at) = std::sync::mpsc::channel();
    let (resume, wait) = std::sync::mpsc::channel();
    let f = Fixture::with_hooks(
        true,
        Arc::new(HoldDispatch {
            reached,
            resume: Mutex::new(Some(wait)),
        }),
    );
    f.install("unavailable", 1, json!({}));
    let id = f.admit("unavailable", "first");
    for _ in 0..=f.rt.config.unavailable_retries {
        f.host
            .transports
            .lock()
            .unwrap()
            .push_back(Err(TransportError::Unavailable {
                sent: Sent::Maybe(UnknownReason::ReplyTimeout),
                detail: "route timed out".into(),
            }));
    }
    for attempt in 0..=f.rt.config.unavailable_retries {
        assert!(f.rt.startable().unwrap().iter().any(|(run, _)| run == &id));
        let last = attempt == f.rt.config.unavailable_retries;
        let mut messages = Vec::new();
        if attempt == 0 {
            messages.push(op(0, "query", json!({})));
        }
        messages.push(WorkerMessage::Blocked { awaiting: vec![0] });
        messages.push(if last { finished() } else { suspended(vec![0]) });
        let mut worker = ScriptedWorker::new(messages);
        let end = f.rt.activate(&id, &mut worker).unwrap();
        if attempt == 0 {
            at.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        if !last {
            assert_eq!(end, ActivationEnd::Suspended { awaited: vec![0] });
            let deferred = f.rt.fixture_call_state(&id, 0).unwrap().deferred.unwrap();
            if attempt == 0 {
                // Deferred is visible while the old send is still registered
                // as in flight. An activation in that gap cannot start the due
                // retry, but must requeue instead of parking with ready work.
                f.clock.set(deferred.retry_not_before);
                let mut early = ScriptedWorker::new(vec![
                    WorkerMessage::Blocked { awaiting: vec![0] },
                    suspended(vec![0]),
                ]);
                assert_eq!(
                    f.rt.activate(&id, &mut early).unwrap(),
                    ActivationEnd::Requeued,
                );
                assert_eq!(f.host.sent.lock().unwrap().len(), 1);
                let call = f.rt.fixture_call_state(&id, 0).unwrap();
                assert_eq!(call.deferred, Some(deferred.clone()));
                assert!(call.arrival.is_none());
                assert!(call.unknown.is_none());
                resume.send(()).unwrap();
            }
            // A suspension records the deferral, not dispatch-thread exit.
            // Join the old dispatch before expecting the next activation to
            // send another attempt and suspend on its new, future deferral.
            f.rt.quiesce();
            f.clock.set(deferred.retry_not_before);
        } else {
            assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
            assert!(worker.sent.iter().any(|message| matches!(
                message,
                basal_proto::ParentMessage::Deliver(outcome)
                    if outcome.position == 0 && outcome.settlement == Settlement::Rejected
            )));
        }
    }
    f.rt.quiesce();
    assert_eq!(
        f.host
            .sent
            .lock()
            .unwrap()
            .iter()
            .map(|request| request.attempt)
            .collect::<Vec<_>>(),
        (1..=f.rt.config.unavailable_retries + 1).collect::<Vec<_>>()
    );
    let calls = f.rt.calls(&id).unwrap();
    let outcome = calls[0].outcome.as_ref().unwrap();
    assert_eq!(outcome.settlement, Settlement::Rejected);
    assert_eq!(
        serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"],
        "unavailable"
    );
    assert!(f.rt.health().unwrap().unknown_calls.is_empty());
    assert!(f.host.committed.lock().unwrap().is_empty());
}

#[test]
fn cancelling_a_deferred_provider_call_commits_and_delivers_its_refusal_receipt() {
    let f = Fixture::new(false);
    f.install("deferred", 1, json!({}));
    let id = f.admit("deferred", "first");
    f.host
        .transports
        .lock()
        .unwrap()
        .push_back(Err(TransportError::Refused(FlowRefusal::new(
            RefusalReason::ResourceBusy,
            "test",
            "query",
        ))));
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    assert!(f.host.refused.lock().unwrap().is_empty());
    f.rt.cancel(&id, "operator").unwrap();
    let refused = f.host.refused.lock().unwrap();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].run_id, id);
    assert_eq!(refused[0].position, 0);
    assert_eq!(f.rt.run(&id).unwrap().state, RunState::Cancelled);
    assert!(matches!(
        f.rt.cancel(&id, "operator"),
        Err(CoreError::WrongState {
            state: RunState::Cancelled,
            operation: "cancel",
            ..
        })
    ));
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT actor FROM audit WHERE action='cancel' AND run_id=?1",
                    [&id],
                    |r| r.get::<_, String>(0)
                )?,
                "operator"
            );
            Ok(())
        })
        .unwrap();
    f.rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM outbox WHERE kind='refusal_committed'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn owner_failure_streak_uses_history_and_its_deadline_exemption_flag() {
    let f = Fixture::new(false);
    f.install("streak", 1, json!({}));
    for trigger in ["failure-1", "failure-2", "failure-3"] {
        let id = f.admit("streak", trigger);
        let mut worker = ScriptedWorker::new(vec![WorkerMessage::Finished {
            activation_id: 0,
            result: ActivationResult::Failed(basal_proto::Failure::Script {
                message: "script failed".into(),
            }),
        }]);
        assert!(
            matches!(f.rt.activate(&id,&mut worker).unwrap(),ActivationEnd::Failed {kind,..} if kind=="script")
        );
    }
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 3);
    f.rt.store()
        .read(|c| {
            assert!(
                c.query_row(
                    "SELECT failing_episode FROM flow_owner_notice_latches WHERE flow_id='streak'",
                    [],
                    |r| r.get::<_, Option<i64>>(0)
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let id = f.admit("streak", "scope-deadline");
    f.host
        .transports
        .lock()
        .unwrap()
        .push_back(Err(TransportError::Refused(FlowRefusal::new(
            RefusalReason::NoFlowScope,
            "test",
            "query",
        ))));
    let mut waiting = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&id, &mut waiting).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    // The sweep leaves a run to its call while the dispatch is still leaving.
    f.rt.quiesce();
    f.clock.advance(600_001);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), vec![id.clone()]);
    assert_eq!(
        f.rt.run(&id).unwrap().error_kind.as_deref(),
        Some("deadline")
    );
    assert!(
        f.rt.store()
            .read(|c| Ok(sql::history(c, &id)?.unwrap().deadline_exempt))
            .unwrap()
    );
    assert_eq!(
        f.rt.flow_health().unwrap()[0].consecutive_failures,
        3,
        "an exempt deadline neither increments nor resets the streak"
    );
    let id = f.admit("streak", "recovered");
    assert!(matches!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![finished()]))
            .unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.rt.flow_health().unwrap()[0].consecutive_failures, 0);
    f.rt.store()
        .read(|c| {
            assert!(
                c.query_row(
                    "SELECT failing_episode FROM flow_owner_notice_latches WHERE flow_id='streak'",
                    [],
                    |r| r.get::<_, Option<i64>>(0)
                )?
                .is_none()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn secret_retirement_waits_for_live_runs_and_releases_after_terminal_commit() {
    let f = Fixture::new(false);
    f.install("secret-reader", 1, json!({}));
    let id = f.admit("secret-reader", "first");
    // The synthetic vault request carries no credentials. Retirement liveness
    // is exercised by a run admitted through the staged runtime.
    f.rt.store().write(|tx|{tx.execute("INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES(?1,'secret.revoke_flow_grants','secret-reader',?2,?1)",params![f.clock.now_ms(),json!({"request":{"flow_install_id":"synthetic-install"},"retirement":true,"version":1}).to_string()])?;Ok(())}).unwrap();
    f.rt.drain_secret_revocations().unwrap();
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 0);
    let retry =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT retry_at FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap();
    f.clock.set(retry);
    assert!(matches!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![finished()]))
            .unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    f.rt.drain_secret_revocations().unwrap();
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 1);
    f.rt.store()
        .read(|c| {
            assert!(
                c.query_row(
                    "SELECT delivered_at FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |r| r.get::<_, Option<i64>>(0)
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_busy_retirement_backs_off_and_waits_only_for_live_runs() {
    let f = Fixture::new(false);
    f.install("secret-reader", 1, json!({}));
    let id = f.admit("secret-reader", "first");
    let start = f.clock.now_ms();
    f.rt.store().write(|tx|{tx.execute("INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES(?1,'secret.revoke_flow_grants','secret-reader',?2,?1)",params![start,json!({"request":{"flow_install_id":"synthetic-install"},"retirement":true,"version":1}).to_string()])?;Ok(())}).unwrap();
    let outbox = || {
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT retry_at,attempts FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                )?)
            })
            .unwrap()
    };
    // A live run keeps the version busy. Draining at every due time for an
    // hour must cost a bounded number of writes, not one a second.
    while f.clock.now_ms() < start + 3_600_000 {
        f.rt.drain_secret_revocations().unwrap();
        f.clock.set(outbox().0);
    }
    let (_, attempts) = outbox();
    assert!(attempts <= 24, "{attempts} writes in an hour");
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 0);
    assert!(matches!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![finished()]))
            .unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    // A closed run's unsettled call and open card cannot use a vault secret,
    // so they do not hold the version's grants.
    f.rt.store()
        .write(|tx| {
            tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES(?1,9,'unknown',?2,'{}')", params![id, start])?;
            tx.execute("INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at) VALUES('held','reconcile','secret-reader',1,?1,9,'',1,'{}','open',?2)", params![id, start])?;
            Ok(())
        })
        .unwrap();
    f.clock.set(outbox().0);
    f.rt.drain_secret_revocations().unwrap();
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 1);
}

#[test]
fn a_zero_classifier_ceiling_does_not_hide_measured_spend() {
    let f = Fixture::new(false);
    f.install("measured",1,json!({"ops":[{"module":"test","op":"classify"}],"model_cost_usd":{"per_run":1.0,"usd":100.0,"window":"1d"}}));
    let id = f.admit("measured", "first");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "classify", json!({"max_cost_usd":0.0})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        finished(),
    ]);
    assert!(matches!(
        f.rt.activate(&id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert!((f.rt.classify_cost_spent(&id).unwrap() - 0.9).abs() < 0.000001);
}

#[test]
fn explicit_null_optional_caps_keep_the_manifest_none_semantics() {
    let f = Fixture::new(false);
    f.install("null-caps", 1, json!({"model_cost_usd":null}));
    let id = f.admit("null-caps", "first");
    assert!(matches!(
        f.rt.activate(&id, &mut ScriptedWorker::new(vec![finished()]))
            .unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.rt.classify_cost_spent(&id).unwrap(), 0.0);
}
