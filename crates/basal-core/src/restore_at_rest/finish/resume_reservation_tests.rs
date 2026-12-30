use super::{
    DONOR, FLOW, InstallAnswer, InstallChoice, InstallError, InstallKind, PIN, Runtime, json,
    released, request, runtime, wait,
};
use crate::cards::{Filing, FilingAttempt, FilingOrigin};
use basal_host::DecisionPath;
use basal_host::transport::WireError;
use serde_json::Value;

const PROVIDER: &str = "approvals";

fn begin(
    rt: &Runtime,
    target: &crate::restore_at_rest::RestoredResumeTarget,
) -> std::result::Result<Filing, InstallError> {
    let validated = rt.validate_restored_resume(target)?;
    rt.begin_install_filing(
        InstallKind::Flow,
        FLOW,
        PIN,
        PROVIDER,
        &json!({"wire_author":{"operator":true}}),
        FilingOrigin::RestoredResume(&validated),
    )
}

fn reserve(rt: &Runtime) -> FilingAttempt {
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let Filing::Send(attempt) = begin(rt, &target).unwrap() else {
        panic!("expected a new reservation");
    };
    attempt
}

#[test]
fn restored_resume_reservation_is_atomic_and_replaces_an_interrupted_preparation() {
    let fixture = released("resume-reservation-atomic");
    let rt = runtime(&fixture, DONOR);
    let before = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,approval_ref,approved_at,approval_kind,approval_rule,install_id
                        FROM installs WHERE flow_id='paused' AND version=2",
                [],
                |r| {
                    Ok([
                        r.get::<_, rusqlite::types::Value>(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ])
                },
            )?)
        })
        .unwrap();
    assert_eq!(before[0], rusqlite::types::Value::Text("approved".into()));
    let original_card = rt.cards(FLOW).unwrap();
    rt.store().write(|tx| {
        crate::replacement_stop::write(tx, FLOW, crate::replacement_stop::Stop {
            at_ms: 99, replacement: true, donor_pause: false, returned_without_data: false,
        })?;
        tx.execute_batch("UPDATE flows SET disabled_by='operator:replacement',disabled_reason='computer_replaced',disabled_at=99 WHERE flow_id='paused';
            CREATE TRIGGER reject_test_reservation BEFORE UPDATE OF install_id ON restored_customs WHEN NEW.install_id IS NOT NULL
                BEGIN SELECT RAISE(ABORT, 'reservation fault'); END;")?;
        Ok(())
    }).unwrap();
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let expected = crate::InstallRequest {
        loop_override: true,
        ..request(PIN)
    };
    assert_eq!(target.request(), &expected);
    assert!(
        begin(&rt, &target)
            .unwrap_err()
            .to_string()
            .contains("reservation fault")
    );
    let (unchanged, still_stopped) = rt
        .store()
        .read(|c| {
            let unchanged = c.query_row(
                "SELECT state,approval_ref,approved_at,approval_kind,approval_rule,install_id
                        FROM installs WHERE flow_id='paused' AND version=2",
                [],
                |r| {
                    Ok([
                        r.get::<_, rusqlite::types::Value>(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ])
                },
            )?;
            Ok((unchanged, crate::replacement_stop::read(c, FLOW)?.is_some()))
        })
        .unwrap();
    assert_eq!(unchanged, before);
    assert_eq!(rt.cards(FLOW).unwrap()[0].card, original_card[0].card);
    assert_eq!(wait(&rt), Some((PIN, 0, None)));
    assert!(still_stopped);
    rt.store()
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_test_reservation")?;
            Ok(())
        })
        .unwrap();
    let first = reserve(&rt);
    let second = reserve(&rt);
    assert_ne!(first.install_id, second.install_id);
    assert_eq!(second.attempt, first.attempt + 1);
    assert_eq!(wait(&rt), Some((PIN, 3, Some(second.install_id.clone()))));
    assert!(
        !rt.store_install_request(&first, &json!({"binding":{}}), &[])
            .unwrap()
    );
    let (pause, stop) = rt
        .store()
        .read(|c| {
            let pause = c.query_row(
                "SELECT disabled_by,disabled_reason,disabled_at FROM flows WHERE flow_id='paused'",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                },
            )?;
            Ok((pause, crate::replacement_stop::read(c, FLOW)?))
        })
        .unwrap();
    assert_eq!(pause, ("operator:operator".into(), "paused".into(), 99));
    assert!(stop.is_none());
    assert!(matches!(begin(&rt, &target).unwrap(), Filing::Idle));
}

#[test]
fn restored_resume_does_not_reserve_after_a_revision_only_displacement() {
    let fixture = released("resume-reservation-revision");
    let rt = runtime(&fixture, DONOR);
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let validated = rt.validate_restored_resume(&target).unwrap();
    rt.store()
        .write(|tx| crate::restore_at_rest::customs::displace_attempt(tx, FLOW, 20_000))
        .unwrap();
    assert!(
        matches!(
            rt.begin_install_filing(
                InstallKind::Flow,
                FLOW,
                PIN,
                PROVIDER,
                &json!({}),
                FilingOrigin::RestoredResume(&validated),
            )
            .unwrap(),
            Filing::Idle
        ),
        "a stale preparation reserved despite the revision changing"
    );
    assert_eq!(wait(&rt), Some((PIN, 1, None)));
    assert_eq!(reserve(&rt).card.version, PIN);
}

fn stored_request(rt: &Runtime, attempt: &FilingAttempt) -> Value {
    let request = json!({"dedup_key":"ordinary-formatter-key",
        "binding":{"flow_id":FLOW,"version":PIN,"attempt":attempt.attempt,"code_hash":crate::ids::hex(&attempt.card.code_hash)}});
    assert!(rt.store_install_request(attempt, &request, &[]).unwrap());
    rt.mark_install_sending(attempt).unwrap().unwrap()
}

#[test]
fn restored_resume_uses_one_key_without_stealing_a_pending_older_card() {
    let fixture = released("resume-reservation-shared-key");
    let rt = runtime(&fixture, DONOR);
    let key = format!("flow_resume:{FLOW}");
    let older = || {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT dedup_key, request_id, request, binding FROM install_cards
                        WHERE flow_id='paused' AND version=1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, Option<String>>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    },
                )?)
            })
            .unwrap()
    };
    rt.store().write(|tx| {
        tx.execute("INSERT INTO install_cards(flow_id,version,card_id,code_hash,author,card,state,created_at,dedup_key,request_id,request,binding)
            SELECT flow_id,version,'old-resume-card',code_hash,author,'{}','pending',0,?1,'older-id','{}','{}'
            FROM installs WHERE flow_id='paused' AND version=1", [&key])?;
        Ok(())
    }).unwrap();
    let (old_key, provider_id, request, binding) = older();
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    assert!(matches!(begin(&rt, &target).unwrap(), Filing::Idle));
    assert_eq!(older().0, old_key);
    rt.store().write(|tx| {
        tx.execute("UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=1 WHERE card_id='old-resume-card'", [])?;
        Ok(())
    }).unwrap();
    let first = reserve(&rt);
    let first_request = stored_request(&rt, &first);
    assert_eq!(first_request["dedup_key"], key);
    assert_eq!(older(), (None, provider_id, request, binding));
    assert!(
        rt.finish_install_send(&first, &Err(WireError::NeverSent("not available".into())))
            .unwrap()
    );
    let second = reserve(&rt);
    let second_request = stored_request(&rt, &second);
    assert_eq!(second_request["dedup_key"], first_request["dedup_key"]);
    assert_ne!(
        second_request["binding"]["install_id"],
        first_request["binding"]["install_id"]
    );
}

#[test]
fn restored_resume_ignores_rollback_answers_during_unknown_delivery() {
    let fixture = released("resume-reservation-rollback-binding");
    let rt = runtime(&fixture, DONOR);
    let current = reserve(&rt);
    let sent = stored_request(&rt, &current);
    assert!(
        !rt.finish_install_send(&current, &Err(WireError::Unknown("receipt lost".into())))
            .unwrap()
    );
    let path = DecisionPath::Consent(PROVIDER.into());
    for version in [PIN, PIN + 1] {
        // A restored store can repeat the count, or not know that the other
        // version existed at all. The key alone may find the current card.
        let mut old = sent["binding"].clone();
        old["install_id"] = json!("previous-resume-identity");
        old["version"] = json!(version);
        let answer = InstallAnswer {
            kind: InstallKind::Flow,
            elicitation_id: "forgotten-id".into(),
            dedup_key: Some(sent["dedup_key"].as_str().unwrap().into()),
            subject: FLOW.into(),
            version,
            code_hash: crate::ids::hex(&current.card.code_hash),
            binding: old,
            attempt: current.attempt,
            choice: InstallChoice::Approved,
            presence_verified: true,
        };
        assert!(rt.answer_install_on(&path, &answer).unwrap());
        assert_eq!(wait(&rt), Some((PIN, 1, Some(current.install_id.clone()))));
        let Filing::Send(recovery) = rt
            .recover_install_filing(InstallKind::Flow, FLOW, PIN)
            .unwrap()
        else {
            panic!("the current request should still be open");
        };
        assert_eq!(recovery.request, Some(sent.clone()));
    }
    assert_eq!(
        rt.mark_install_sending(&current).unwrap(),
        Some(sent.clone())
    );
    assert!(
        !rt.finish_install_send(&current, &Ok("confirmed".into()))
            .unwrap()
    );
    assert_eq!(
        rt.decide_card(
            &current.card.card_id,
            crate::cards::Decision::Reject,
            "operator"
        )
        .unwrap_err(),
        InstallError::RestoredApprovalRequired(
            crate::restore_at_rest::RestoredCustomOrigin::AnotherComputer
        )
    );
    assert_eq!(wait(&rt), Some((PIN, 1, Some(current.install_id.clone()))));
    let mut broken = sent["binding"].clone();
    broken["install_id"] = json!("wrong-binding-on-confirmed-card");
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: "confirmed".into(),
        dedup_key: None,
        subject: FLOW.into(),
        version: PIN,
        code_hash: crate::ids::hex(&current.card.code_hash),
        binding: broken,
        attempt: current.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    };
    assert!(rt.answer_install_on(&path, &answer).unwrap());
    assert_eq!(wait(&rt), Some((PIN, 2, None)));
}
