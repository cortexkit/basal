use super::*;
use crate::{
    gate::RevokeCause, restore_at_rest::undo::denial::fixture_denial, run_driver::Issued,
    run_records::Body, run_store_sql::ObligationState,
};

fn exact_request(f: &Fixture, flow: &str, version: u32) -> crate::InstallRequest {
    f.rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT script,manifest,author FROM installs WHERE flow_id=?1 AND version=?2",
                rusqlite::params![flow, version],
                |r| {
                    Ok(crate::InstallRequest {
                        script: r.get(0)?,
                        manifest: r.get(1)?,
                        author: r.get(2)?,
                        loop_override: false,
                    })
                },
            )?)
        })
        .unwrap()
}

fn regrant_card(
    f: &Fixture,
    version: u32,
) -> (
    crate::cards::FilingAttempt,
    basal_host::consent::InstallAnswer,
) {
    use crate::cards::{Filing, FilingOrigin};
    use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
    let Filing::Send(attempt) =
        f.rt.begin_install_filing(
            InstallKind::Flow,
            "undo-flow",
            version,
            "approvals",
            &json!({}),
            FilingOrigin::LocalRequest { author: "operator" },
        )
        .unwrap()
    else {
        panic!("the exact request must require a fresh card");
    };
    let hash = crate::ids::hex(&attempt.card.code_hash);
    assert!(f.rt.store_install_request(&attempt, &json!({
        "dedup_key":format!("undo-flow/{}/{}", version, attempt.attempt),
        "binding":{"flow_id":"undo-flow","version":version,"code_hash":hash,"attempt":attempt.attempt},
        "require_presence":true,
    }), &[]).unwrap());
    let sent = f.rt.mark_install_sending(&attempt).unwrap().unwrap();
    assert!(
        !f.rt
            .finish_install_send(&attempt, &Ok("regrant".into()))
            .unwrap()
    );
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: "regrant".into(),
        dedup_key: sent["dedup_key"].as_str().map(str::to_owned),
        subject: "undo-flow".into(),
        version,
        code_hash: hash,
        binding: sent["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    };
    (attempt, answer)
}

#[test]
fn undo_denial_same_version_regrant_requires_exact_local_intake_and_a_fresh_card() {
    use crate::cards::{Filing, FilingOrigin};
    use basal_host::{DecisionPath, consent::InstallKind};
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    let old = f.admit("undo-flow", "old-before-undo");
    f.rt.store()
        .write(|tx| fixture_denial(tx, "undo-flow", "old-id", 1, false))
        .unwrap();
    let req = exact_request(&f, "undo-flow", 1);
    let begin = || {
        f.rt.begin_install_filing(
            InstallKind::Flow,
            "undo-flow",
            1,
            "approvals",
            &json!({}),
            FilingOrigin::LocalRequest { author: "operator" },
        )
    };
    assert!(matches!(begin().unwrap(), Filing::Idle));
    let mut altered = req.clone();
    altered.script = "return 8;".into();
    assert!(matches!(
        f.rt.install(&altered),
        Err(crate::InstallError::VersionExists { .. })
    ));
    let mut unowned = req.clone();
    unowned.author = "agent_reader".into();
    assert!(matches!(
        f.rt.install_for_owner(&unowned),
        Err(crate::InstallError::NotOwner { .. })
    ));
    assert_eq!(
        f.rt.flow("undo-flow").unwrap().unwrap().approved_version,
        Some(1)
    );
    let installed = f.rt.install_for_owner(&req).unwrap();
    assert_eq!(
        f.rt.flow("undo-flow").unwrap().unwrap().approved_version,
        None
    );
    assert!(matches!(
        f.rt.begin_install_filing(
            InstallKind::Flow,
            "undo-flow",
            1,
            "approvals",
            &json!({}),
            FilingOrigin::Basal
        )
        .unwrap(),
        Filing::Idle
    ));
    let (fresh, answer) = regrant_card(&f, 1);
    assert_ne!(fresh.install_id, "old-id");
    assert!(matches!(
        f.rt.admit_trigger("undo-flow", "during-regrant", JsonText::new("{}").unwrap())
            .unwrap(),
        Admission::NotApproved
    ));
    assert!(matches!(
        f.rt.approve("undo-flow", 1, &installed.code_hash, "unbound"),
        Err(crate::InstallError::StaleVersion { .. })
    ));
    assert!(
        f.rt.answer_install_on(&DecisionPath::Consent("approvals".into()), &answer)
            .unwrap()
    );
    let new = f.admit("undo-flow", "fresh-after-card");
    let mut worker = ScriptedWorker::new(vec![op(0, "query", json!({})), finished()]);
    assert!(matches!(
        f.rt.activate(&old, &mut worker).unwrap(),
        ActivationEnd::Revoked {
            cause: RevokeCause::AlreadyRevoked,
            ..
        }
    ));
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert!(matches!(
        f.rt.activate(&new, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.host.sent.lock().unwrap()[0].run_id, new);
    assert!(
        f.rt.store()
            .read(|c| Ok(crate::restore_at_rest::undo::denial::is_denied(
                c, "old-id", 1
            )?))
            .unwrap()
    );
}

#[test]
fn undo_denial_regrant_preserves_the_version_floor_before_and_after_decline() {
    use basal_host::{
        DecisionPath,
        consent::{InstallChoice, InstallKind},
    };
    let f = Fixture::new(false);
    f.install("undo-flow", 3, json!({}));
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET install_id='old-id' WHERE flow_id='undo-flow'",
                [],
            )?;
            fixture_denial(tx, "undo-flow", "old-id", 3, false)
        })
        .unwrap();
    let exact = exact_request(&f, "undo-flow", 3);
    f.rt.install(&exact).unwrap();
    let mut older = exact.clone();
    let mut manifest: Value = serde_json::from_str(&older.manifest).unwrap();
    manifest["version"] = json!(2);
    older.manifest = manifest.to_string();
    let assert_stale = || {
        assert!(matches!(
            f.rt.install(&older),
            Err(crate::InstallError::StaleVersion { approved: 3, .. })
        ))
    };
    let (_, mut answer) = regrant_card(&f, 3);
    assert_stale();
    answer.choice = InstallChoice::Declined;
    assert!(
        f.rt.answer_install_on(&DecisionPath::Consent("approvals".into()), &answer)
            .unwrap()
    );
    assert_stale();
    assert!(matches!(
        f.rt.install_filing(InstallKind::Flow, "undo-flow", 3)
            .unwrap(),
        crate::cards::Filing::Declined(_)
    ));
}

#[test]
fn undo_denial_regrant_cannot_reopen_after_a_newer_approval_is_revoked() {
    use basal_host::{DecisionPath, consent::InstallKind};
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    f.rt.store()
        .write(|tx| fixture_denial(tx, "undo-flow", "old-id", 1, false))
        .unwrap();
    let original = exact_request(&f, "undo-flow", 1);
    f.rt.install(&original).unwrap();
    let (_, late) = regrant_card(&f, 1);
    f.install("undo-flow", 2, json!({}));
    assert_eq!(
        f.rt.flow("undo-flow").unwrap().unwrap().approved_version,
        Some(2)
    );
    f.rt.store()
        .write(|tx| crate::install::revoke(tx, "undo-flow", 2, "revoked", f.clock.now_ms()))
        .unwrap();

    let f = f.restart();
    let _ =
        f.rt.answer_install_on(&DecisionPath::Consent("approvals".into()), &late)
            .unwrap();
    f.rt.install(&original).unwrap();
    assert!(matches!(
        f.rt.install_filing(InstallKind::Flow, "undo-flow", 1),
        Err(crate::InstallError::StaleVersion { approved: 1, .. })
    ));
    assert_eq!(
        f.rt.flow("undo-flow").unwrap().unwrap().approved_version,
        None
    );
}

fn flow_with_identity(f: &Fixture, extra: Value) {
    f.install("undo-flow", 1, extra);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET install_id='old-id' WHERE flow_id='undo-flow'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

fn deny_and_rotate(f: &Fixture) {
    f.rt.store()
        .write(|tx| {
            fixture_denial(tx, "undo-flow", "old-id", 1, false)?;
            tx.execute(
                "UPDATE installs SET install_id='new-id' WHERE flow_id='undo-flow'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

fn assert_no_revocation(f: &Fixture) {
    f.rt.store()
        .read(|c| {
            assert_eq!(crate::install::revocation(c, "undo-flow", 1)?, None);
            assert!(!crate::restore_at_rest::undo::denial::is_denied(
                c, "new-id", 1
            )?);
            assert!(!c.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE kind='secret.revoke_flow_grants')",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
    assert_eq!(f.host.revokes.load(Ordering::SeqCst), 0);
}

#[test]
fn undo_denial_revokes_actual_claim_before_route_gate_without_revoking_successor() {
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    let old = f.admit("undo-flow", "old");
    let before = f.rt.staged_snapshot(&old).unwrap();
    deny_and_rotate(&f);
    assert_eq!(f.rt.run(&old).unwrap().state, RunState::Pending);
    assert_eq!(f.rt.staged_snapshot(&old).unwrap(), before);

    let mut f = f.restart();
    let new = f.admit("undo-flow", "successor");
    Arc::make_mut(&mut f.rt.config).install_gate = crate::InstallGate::Core;
    let mut worker = ScriptedWorker::new(vec![op(0, "query", json!({})), finished()]);
    assert!(matches!(
        f.rt.activate(&old, &mut worker).unwrap(),
        ActivationEnd::Revoked {
            version: 1,
            cause: RevokeCause::AlreadyRevoked,
            ..
        }
    ));
    assert!(worker.sent.is_empty());
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert_eq!(f.rt.run(&old).unwrap().state, RunState::Cancelled);
    // The test bypass still cannot reopen the closed run, and the successor
    // may run with the same version even though the old identity was denied.
    Arc::make_mut(&mut f.rt.config).install_gate = crate::InstallGate::Off;
    assert_eq!(
        f.rt.activate(&old, &mut worker).unwrap(),
        ActivationEnd::NotRunnable {
            state: RunState::Cancelled
        }
    );
    assert!(matches!(
        f.rt.activate(&new, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(f.host.sent.lock().unwrap()[0].run_id, new);
    assert_no_revocation(&f);
}

#[test]
fn undo_denial_refuses_a_recovered_dispatch_with_a_frozen_request() {
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    let id = f.admit("undo-flow", "old");
    let lease = f.rt.staged_claim(&id).unwrap().unwrap();
    let live = f.rt.store().read(|c| sql::live(c, &id)).unwrap().unwrap();
    let activation =
        f.rt.staged_driver(&id)
            .unwrap()
            .owned(live, lease.generation)
            .unwrap();
    let WorkerMessage::HostCall(call) = op(0, "query", json!({"saved":true})) else {
        unreachable!();
    };
    let Issued::Dispatch(dispatch) = activation.issue(call).unwrap() else {
        panic!("expected a durable dispatch intent");
    };
    drop(dispatch);
    deny_and_rotate(&f);
    // Replay the saved intent without going back through the install gate.
    let mut recovered = activation.recover_dispatches().unwrap();
    assert_eq!(recovered.len(), 1);
    recovered.pop().unwrap().send().unwrap();
    assert!(f.host.sent.lock().unwrap().is_empty());
    assert!(activation.recover_dispatches().unwrap().is_empty());
    let state = activation.state().unwrap();
    let arrival = state.calls[&0].arrival.as_ref().unwrap();
    let refusal: Value = serde_json::from_str(arrival.value.as_str()).unwrap();
    assert_eq!(refusal["code"], "version_revoked");
    assert_no_revocation(&f);
}

fn saved_refusal(flow: &str, id: &str) -> String {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    let request = CallRequest {
        flow_id: flow.into(),
        flow_version: Some(1),
        run_id: id.into(),
        position: 0,
        kind: CallKind::Op {
            module: "test".into(),
            op: "query".into(),
        },
        args: JsonText::new("{}").unwrap(),
        idempotency_key: "synthetic-key".into(),
        attempt: 1,
    };
    serde_json::to_string(
        &crate::refusal_receipt::SavedRefusal::new(
            &request,
            &FlowRefusal::new(RefusalReason::NoFlowScope, "test", "query"),
        )
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn undo_denial_closes_event_retries_before_and_after_the_deadline() {
    for expired in [false, true] {
        let (f, _, old, _) = waiting_for_event_body();
        let sent = f.host.sent.lock().unwrap().len();
        assert_eq!(sent, 1);
        f.rt.store()
            .write(|tx| {
                let install: String = tx.query_row(
                    "SELECT install_id FROM installs WHERE flow_id='events' AND version=1",
                    [],
                    |r| r.get(0),
                )?;
                fixture_denial(tx, "events", &install, 1, false)?;
                tx.execute(
                    "UPDATE installs SET install_id='new-id' WHERE flow_id='events'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        if expired {
            f.clock.advance(600_001);
        }
        let f = f.restart();
        assert_eq!(f.rt.run(&old).unwrap().state, RunState::Cancelled);
        assert_eq!(f.host.sent.lock().unwrap().len(), sent);
        let new = f.admit("events", "successor");
        assert_eq!(f.rt.startable().unwrap(), [(new, "events".into())]);
    }
}

#[test]
fn undo_denial_recovery_closes_blocked_runs_and_preserves_unknown_effects() {
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    let parked = f.admit("undo-flow", "parked");
    f.host.accept.store(true, Ordering::SeqCst);
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&parked, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    f.rt.quiesce();
    let unknown = f.admit("undo-flow", "unknown");
    let WorkerMessage::HostCall(call) = op(0, "write", json!({})) else {
        unreachable!()
    };
    f.rt.fixture_append(
        &unknown,
        Body::Intent(Intent {
            call: CallIdentity::new(call, StoredClass::Mutation),
            idempotency_key: None,
            frozen_request: JsonText::new("{}").unwrap(),
            audit_at: f.clock.now_ms(),
            attempts: 1,
            dispatch_count_window: None,
            reservation: None,
        }),
    )
    .unwrap();
    f.rt.fixture_append(
        &unknown,
        Body::Unknown {
            position: 0,
            reason: "connection_lost".into(),
        },
    )
    .unwrap();
    f.rt.store().write(|tx| {
        tx.execute("INSERT INTO outbox(at,kind,flow_id,body) VALUES(0,'refusal_committed','undo-flow',?1)", [saved_refusal("undo-flow", &parked)])?;
        Ok(())
    }).unwrap();
    deny_and_rotate(&f);
    let successor = f.admit("undo-flow", "successor");
    assert!(matches!(
        f.rt.run(&parked).unwrap().state,
        RunState::Suspended
    ));
    assert_eq!(f.rt.run(&unknown).unwrap().state, RunState::NeedsReconcile);

    let f = f.restart();
    assert_eq!(f.rt.run(&parked).unwrap().state, RunState::Cancelled);
    assert_eq!(f.rt.run(&unknown).unwrap().state, RunState::Cancelled);
    f.rt.store()
        .read(|c| {
            let accepted = sql::obligation(c, &parked, 0)?.unwrap();
            assert_eq!(accepted.state, ObligationState::Open);
            assert_eq!(
                accepted.handle.as_deref(),
                Some(format!("handle:{parked}").as_str())
            );
            let unknown = sql::obligation(c, &unknown, 0)?.unwrap();
            assert_eq!(unknown.state, ObligationState::Unknown);
            assert_eq!(unknown.detail["unknown"], "connection_lost");
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.host.sent.lock().unwrap().len(),
        1,
        "only the original send"
    );
    assert!(f.host.refused.lock().unwrap().is_empty());
    assert_eq!(
        f.rt.startable().unwrap(),
        [(successor.clone(), "undo-flow".into())]
    );
    let mut worker = ScriptedWorker::new(vec![finished()]);
    assert!(matches!(
        f.rt.activate(&successor, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_no_revocation(&f);
}

#[test]
fn undo_denial_retirement_uses_only_the_denials_runs_and_persists_pending_work() {
    let f = Fixture::new(false);
    flow_with_identity(&f, json!({}));
    let old = f.admit("undo-flow", "old");
    f.rt.cancel(&old, "fixture").unwrap();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO classify_costs VALUES('flow',?1,0,'undo-flow',0,1,NULL,'{}')",
                [&old],
            )?;
            Ok(())
        })
        .unwrap();
    deny_and_rotate(&f);
    let new = f.admit("undo-flow", "successor");
    let f = f.restart();
    let busy = || {
        f.rt.store()
            .read(|c| crate::run_readers::undo_retirement_busy(c, "undo-undo-flow", 0))
            .unwrap()
    };
    assert!(
        busy(),
        "a charge belonging to the closed denied run is still pending"
    );
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE classify_costs SET charged=1 WHERE kind='flow' AND run_id=?1",
                [&old],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        !busy(),
        "a same-version successor cannot delay the transferred cleanup"
    );
    assert_eq!(f.rt.run(&new).unwrap().state, RunState::Pending);
    assert!(
        f.rt.store()
            .read(|c| crate::run_readers::retirement_busy(c, "undo-flow", 1))
            .unwrap()
    );
    assert_no_revocation(&f);
}
