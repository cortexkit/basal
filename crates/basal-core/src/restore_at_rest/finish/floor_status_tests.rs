use super::{DONOR, FinishDecision, Fixture, finish, json, open_at, paused, prepare, runtime};
use basal_host::{
    DecisionPath,
    consent::{InstallAnswer, InstallChoice, InstallKind},
};
use rusqlite::params;
use serde_json::Value;

use crate::{
    InstallRequest, Runtime, cards,
    install::{self, ApprovalProof, ApprovalProvenance, InstallError},
    restore_at_rest::{RestoredCustomOrigin, customs},
};

const FLOW: &str = "paused";
const PIN: u32 = 2;

#[path = "resume_reservation_tests.rs"]
mod resume_reservation;

fn request(version: u32) -> InstallRequest {
    let mut manifest = json!({
        "id": FLOW, "version": version,
        "purpose": "Prepare a report.", "explanation": "Collects report inputs.",
        "trigger": {"schedule":{"interval":"1h"}}
    });
    if version > 1 {
        manifest["changes"] = json!("Change the report inputs.");
    }
    if version == PIN {
        manifest["secrets"] = json!([{
            "name":"key", "methods":["GET"], "target":{"scheme":"https","host":"x.test","path":"/"}
        }]);
    }
    InstallRequest {
        script: format!("return {version};"),
        manifest: manifest.to_string(),
        author: "operator".into(),
        loop_override: false,
    }
}

fn hash(version: u32) -> [u8; 32] {
    let req = request(version);
    crate::ids::code_hash(&req.script, &req.manifest)
}

fn released(name: &str) -> Fixture {
    let mut f = Fixture::new(name);
    f.store().write(|tx| {
        paused(tx)?;
        tx.execute_batch(
            "UPDATE flows SET owner='operator',disabled_by='operator:person' WHERE flow_id='paused';
             DELETE FROM installs WHERE flow_id='paused' AND version=3;",
        )?;
        for version in [1, PIN] {
            let req = request(version);
            tx.execute(
                "UPDATE installs SET manifest=?2,script=?3,code_hash=?4,author='operator' WHERE flow_id='paused' AND version=?1",
                params![version,req.manifest,req.script,hash(version).as_slice()],
            )?;
        }
        tx.execute(
            "UPDATE install_cards SET code_hash=?1,author='operator' WHERE flow_id='paused' AND version=2",
            [hash(PIN).as_slice()],
        )?;
        Ok(())
    }).unwrap();
    prepare(f.store(), DONOR).unwrap();
    drop(f.take_reopened());
    finish(&open_at(&f, DONOR), DONOR.run_id, FinishDecision::NoReview).unwrap();
    f
}

fn status(rt: &Runtime, version: u32, state: &str) -> Value {
    let actual = rt.install_status(FLOW, Some(version)).unwrap();
    assert_eq!(actual["state"], state, "{actual}");
    assert_eq!(actual["code_hash"], crate::ids::hex(&hash(version)));
    actual
}

fn wait(rt: &Runtime) -> Option<(u32, i64, Option<String>)> {
    use rusqlite::OptionalExtension;
    rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT version,revision,install_id FROM restored_customs WHERE flow_id=?1",
                [FLOW],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?)
        })
        .unwrap()
}

// Model only the persisted reservation; the Resume handler is not needed to
// exercise a newer install or the status of the pinned version.
fn seed_resume(rt: &Runtime) -> (String, InstallAnswer) {
    rt.store().write(|tx| {
        let id = cards::mint_install_id(tx)?;
        let binding = json!({"attempt":2,"install_id":id});
        tx.execute("UPDATE restored_customs SET install_id=?1,revision=revision+1 WHERE flow_id='paused'", [&id])?;
        tx.execute("UPDATE installs SET state='validated',approval_ref=NULL,approved_at=NULL,approval_kind=NULL,install_id=?1
                    WHERE flow_id='paused' AND version=2", [&id])?;
        tx.execute("UPDATE install_cards SET state='pending',provider='approvals',request_id='resume-card',
                           dedup_key='resume-key',install_id=?1,attempt=2,binding=?2,send_result='filed',decided_by=NULL,decided_at=NULL
                    WHERE flow_id='paused' AND version=2", params![id,binding.to_string()])?;
        Ok((id, InstallAnswer {
            kind: InstallKind::Flow, elicitation_id:"resume-card".into(), dedup_key:Some("resume-key".into()),
            subject:FLOW.into(), version: PIN, code_hash:crate::ids::hex(&hash(PIN)),
            binding, attempt:2, choice:InstallChoice::Approved, presence_verified:true,
        }))
    }).unwrap()
}

#[test]
fn restored_pin_is_the_floor_for_new_and_already_validated_versions() {
    let f = released("floor-for-restored-pin");
    let rt = runtime(&f, DONOR);
    for version in [1, PIN] {
        assert_eq!(
            rt.install(&request(version)).unwrap_err(),
            InstallError::RestoredApprovalRequired(RestoredCustomOrigin::AnotherComputer)
        );
        assert_eq!(
            rt.install_filing(InstallKind::Flow, FLOW, version)
                .unwrap_err(),
            InstallError::RestoredApprovalRequired(RestoredCustomOrigin::AnotherComputer)
        );
    }
    let stale = InstallError::StaleVersion {
        flow_id: FLOW.into(),
        version: 1,
        approved: PIN,
    };
    rt.store().write(|tx| {
        tx.execute("UPDATE installs SET state='validated',approved_at=NULL,approval_ref=NULL WHERE flow_id='paused' AND version=1", [])?;
        Ok(())
    }).unwrap();
    assert_eq!(rt.install(&request(1)).unwrap_err(), stale);
    assert_eq!(
        rt.approve(FLOW, 1, &hash(1), "older-card").unwrap_err(),
        stale
    );
    rt.store()
        .write(|tx| {
            tx.execute(
                "DELETE FROM installs WHERE flow_id='paused' AND version=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(rt.install(&request(1)).unwrap_err(), stale);
    assert_eq!(wait(&rt), Some((PIN, 0, None)));
}

#[test]
fn restored_install_status_shows_only_local_attempt_outcomes_and_revocation_wins() {
    let f = released("local-resume-status");
    let rt = runtime(&f, DONOR);
    for version in [1, PIN] {
        assert_eq!(
            status(&rt, version, "pending"),
            json!({
                "state":"pending", "code_hash":crate::ids::hex(&hash(version)),
            })
        );
    }
    rt.install(&request(3)).unwrap();
    assert_eq!(
        rt.install_status(FLOW, None).unwrap(),
        status(&rt, PIN, "pending")
    );
    assert_eq!(status(&rt, 3, "pending")["waiting_on"], Value::Null);
    let (id, _) = seed_resume(&rt);

    for (card_state, send_result, decline_reason, state, keys) in [
        ("pending", "unknown", None, "pending", false),
        ("pending", "filed", None, "pending", true),
        ("stale", "filed", None, "pending", false),
        ("withdrawn", "never_sent", None, "pending", false),
        ("refused", "refused", None, "pending", false),
        ("declined", "filed", None, "declined", false),
        (
            "declined",
            "filed",
            Some(crate::secret_install_wait::ENDED),
            "declined",
            false,
        ),
        ("expired", "filed", None, "expired", false),
    ] {
        rt.store().write(|tx| {
            tx.execute("UPDATE restored_customs SET install_id=?1 WHERE flow_id='paused'",
                [(card_state == "pending").then_some(&id)])?;
            tx.execute("UPDATE install_cards SET state=?1,send_result=?2,rejected_reason=?3,disposition=?4,
                        decided_by=CASE WHEN ?1='pending' THEN NULL ELSE 'basal' END,
                        decided_at=CASE WHEN ?1='pending' THEN NULL ELSE 20000 END
                        WHERE flow_id='paused' AND version=2",
                params![card_state,send_result,decline_reason,
                    (keys || card_state == "stale").then_some(cards::WAITING_ON_KEYS)])?;
            Ok(())
        }).unwrap();
        let reply = status(&rt, PIN, state);
        assert_eq!(rt.install_status(FLOW, None).unwrap(), reply);
        assert!(reply.get("approval").is_none());
        assert_eq!(reply["waiting_on"].as_str(), keys.then_some("keys"));
        assert_eq!(reply["reason"].as_str(), decline_reason);
    }
    rt.store()
        .write(|tx| {
            assert!(install::revoke(
                tx,
                FLOW,
                PIN,
                "operator revoked",
                DONOR.read_at_ms
            )?);
            Ok(())
        })
        .unwrap();
    let revoked = status(&rt, PIN, "revoked");
    assert!(revoked.get("approval").is_none());
    assert_eq!(rt.install_status(FLOW, None).unwrap(), revoked);
    assert!(matches!(
        rt.install(&request(PIN)),
        Err(InstallError::Revoked { version: PIN, .. })
    ));
}

#[test]
fn restored_undemoted_pin_is_superseded_by_card_or_policy_without_lifting_the_pause() {
    for policy in [false, true] {
        let f = released(if policy {
            "new-policy-over-pin"
        } else {
            "new-card-over-pin"
        });
        let rt = runtime(&f, DONOR);
        let version = 3;
        let new = rt.install(&request(version)).unwrap();
        assert!(new.new);
        assert_eq!(wait(&rt), Some((PIN, 0, None)));
        if policy {
            rt.store()
                .write(|tx| {
                    Ok(install::approve(
                        tx,
                        FLOW,
                        version,
                        &new.code_hash,
                        ("policy", ApprovalProvenance::Policy("self")),
                        ApprovalProof::Other,
                        DONOR.read_at_ms,
                        &rt.config().schedule,
                    ))
                })
                .unwrap()
                .unwrap();
        } else {
            let card = rt
                .record_card(FLOW, version, &new.code_hash, "operator", "{}")
                .unwrap();
            assert_eq!(
                rt.decide_card(&card.card_id, cards::Decision::Approve, "operator")
                    .unwrap(),
                cards::Decided::Applied(cards::CardState::Approved)
            );
        }
        assert_eq!(wait(&rt), None);
        drop(rt);
        let rt = runtime(&f, DONOR);
        let flow = rt.flow(FLOW).unwrap().unwrap();
        assert_eq!(flow.approved_version, Some(version));
        assert!(!flow.enabled);
        assert_eq!(flow.disabled_by.as_deref(), Some("operator:person"));
        assert_eq!(flow.disabled_reason.as_deref(), Some("prior reason"));
        for older in [1, PIN] {
            assert!(status(&rt, older, "active").get("approval").is_some());
            assert!(!rt.install(&request(older)).unwrap().new);
        }
        rt.store()
            .read(|c| {
                assert!(c.query_row(
                    "SELECT state='superseded' FROM installs WHERE flow_id='paused' AND version=2",
                    [],
                    |r| r.get::<_, bool>(0)
                )?);
                assert!(c.query_row(
                    "SELECT count(*)=0 FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |r| r.get::<_, bool>(0)
                )?);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            rt.flow(FLOW).unwrap().unwrap().approved_version,
            Some(version)
        );
        assert!(!rt.flow(FLOW).unwrap().unwrap().enabled);
    }
}

fn assert_displaced(rt: &Runtime, id: &str, answer: &InstallAnswer) {
    let job_count = || {
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |r| r.get::<_, u32>(0),
                )?)
            })
            .unwrap()
    };
    assert_eq!(job_count(), 1);
    assert!(
        rt.answer_install_on(&DecisionPath::Consent("approvals".into()), answer)
            .unwrap()
    );
    rt.store()
        .read(|c| {
            assert!(c.query_row(
                "SELECT c.state='stale' AND i.state='validated' FROM install_cards c
             JOIN installs i USING(flow_id,version) WHERE c.flow_id='paused' AND c.version=2",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            assert!(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM decision_withdrawals
             WHERE consent_path='consent:approvals' AND elicitation_id='resume-card')",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            assert!(c.query_row(
                "SELECT count(*)=2 AND count(CASE WHEN json_extract(body,'$.request.flow_install_id')=?1
                    AND json_extract(body,'$.request.flow_version')=2 THEN 1 END)=2
             FROM outbox WHERE kind='secret.revoke_flow_grants'",
                [id],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn restored_link_survives_new_pending_declined_and_expired_versions_until_approval() {
    let f = released("newer-filing-over-restored-attempt");
    let rt = runtime(&f, DONOR);
    let (id, answer) = seed_resume(&rt);
    for (version, terminal) in [(3, "declined"), (4, "expired"), (5, "approve")] {
        let installed = rt.install(&request(version)).unwrap();
        let card = rt
            .record_card(FLOW, version, &installed.code_hash, "operator", "{}")
            .unwrap();
        assert_eq!(wait(&rt), Some((PIN, 1, Some(id.clone()))));
        assert!(rt.flow(FLOW).unwrap().unwrap().approved_version.is_none());
        if terminal == "approve" {
            rt.decide_card(&card.card_id, cards::Decision::Approve, "operator")
                .unwrap();
        } else {
            rt.store()
                .write(|tx| {
                    cards::finish_attempt(
                        tx,
                        InstallKind::Flow,
                        &card,
                        terminal,
                        None,
                        DONOR.read_at_ms,
                    )
                })
                .unwrap();
            assert_eq!(wait(&rt), Some((PIN, 1, Some(id.clone()))));
            status(&rt, version, terminal);
        }
    }
    assert_eq!(wait(&rt), None);
    assert_displaced(&rt, &id, &answer);
    drop(rt);
    let rt = runtime(&f, DONOR);
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(5));
    assert!(!rt.flow(FLOW).unwrap().unwrap().enabled);
    assert!(!rt.install(&request(PIN)).unwrap().new);
    assert!(matches!(
        rt.install_filing(InstallKind::Flow, FLOW, PIN),
        Err(InstallError::StaleVersion { approved: 5, .. })
    ));
    status(&rt, 1, "active");
    status(&rt, PIN, "pending");
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(5));
}

#[test]
fn restored_uninstall_preserves_the_floor_and_displaces_only_the_linked_attempt() {
    for (phase, revision) in [("none", 1), ("open", 2), ("declined", 3)] {
        let f = released(&format!("removed-restored-{phase}"));
        let rt = runtime(&f, DONOR);
        let attempt = (phase != "none").then(|| seed_resume(&rt));
        if phase == "declined" {
            let mut answer = attempt.as_ref().unwrap().1.clone();
            answer.choice = InstallChoice::Declined;
            let path = DecisionPath::Consent("approvals".into());
            assert!(rt.answer_install_on(&path, &answer).unwrap());
            assert_eq!(wait(&rt), Some((PIN, 2, None)));
            assert!(rt.answer_install_on(&path, &answer).unwrap());
            assert_eq!(wait(&rt), Some((PIN, 2, None)));
        }
        assert!(rt.uninstall_flow(FLOW).unwrap());
        assert_eq!(wait(&rt), Some((PIN, revision, None)));
        if phase == "open" {
            let (id, answer) = attempt.unwrap();
            assert_displaced(&rt, &id, &answer);
        } else {
            assert!(
                rt.store()
                    .read(|c| Ok(c.query_row(
                        "SELECT count(*)=?1 FROM outbox WHERE kind='secret.revoke_flow_grants'",
                        [i64::from(attempt.is_some())],
                        |r| r.get::<_, bool>(0),
                    )?))
                    .unwrap()
            );
        }
        for version in [1, PIN] {
            assert_eq!(
                rt.install(&request(version)).unwrap_err(),
                InstallError::RestoredVersionRemoved
            );
        }
        let new = rt.install(&request(3)).unwrap();
        assert!(new.new);
        assert!(rt.store().read(|c| install::uninstalled(c, FLOW)).unwrap());
        rt.approve(FLOW, 3, &new.code_hash, "new-approval").unwrap();
        assert_eq!(wait(&rt), None);
        assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(3));
    }
}

#[test]
fn older_restored_versions_remain_read_only_when_the_pin_is_approved_first() {
    let f = released("pin-serves-before-new-version");
    let rt = runtime(&f, DONOR);
    let new = rt.install(&request(3)).unwrap();
    let card = rt
        .record_card(FLOW, 3, &new.code_hash, "operator", "{}")
        .unwrap();
    // Seed the commit from a successful Resume, to test ordinary retries and
    // approval of the higher card independently of the Resume handler.
    rt.store()
        .write(|tx| {
            customs::displace_attempt(tx, FLOW, DONOR.read_at_ms)?;
            tx.execute("DELETE FROM restored_customs WHERE flow_id=?1", [FLOW])?;
            install::write_flow_approval(tx, FLOW, PIN, "operator", DONOR.read_at_ms)
        })
        .unwrap();
    drop(rt);
    let rt = runtime(&f, DONOR);
    status(&rt, 1, "active");
    assert!(!rt.install(&request(1)).unwrap().new);
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(PIN));
    assert!(!rt.flow(FLOW).unwrap().unwrap().enabled);
    assert_eq!(
        rt.decide_card(&card.card_id, cards::Decision::Approve, "operator")
            .unwrap(),
        cards::Decided::Applied(cards::CardState::Approved)
    );
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(3));
}
