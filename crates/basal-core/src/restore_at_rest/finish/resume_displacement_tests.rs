use super::{
    END, FLOW, PIN, PROVIDER, Vault, answer, file, fixture, interval, json, key_ref, manifest,
    pause, reserve, runtime, tracked, waiting,
};
use crate::cards::{Filing, FilingOrigin};
use crate::install::{self, Actor};
use crate::restore_at_rest::RestoredResumeTarget;
use crate::{InstallRequest, Runtime};
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use basal_host::flow_install_keys::Kind;
use basal_host::mock::MockHost;
use basal_host::transport::WireError;
use std::sync::Arc;

fn begin(rt: &Runtime, target: &RestoredResumeTarget) -> Filing {
    let validated = rt.validate_restored_resume(target).unwrap();
    rt.begin_install_filing(
        InstallKind::Flow,
        FLOW,
        PIN,
        PROVIDER,
        &json!({}),
        FilingOrigin::RestoredResume(&validated),
    )
    .unwrap()
}

fn revision(rt: &Runtime) -> i64 {
    rt.store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT revision FROM restored_customs WHERE flow_id=?1",
                [FLOW],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn cleanup(rt: &Runtime) -> Vec<String> {
    rt.store()
        .read(|conn| {
            Ok(conn
                .prepare(
                    "SELECT json_extract(body,'$.request.flow_install_id') FROM outbox
                     WHERE kind='secret.revoke_flow_grants' AND flow_id=?1 ORDER BY seq",
                )?
                .query_map([FLOW], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn withdrawn(rt: &Runtime) -> Vec<String> {
    rt.store()
        .read(|conn| {
            Ok(conn
                .prepare("SELECT elicitation_id FROM decision_withdrawals ORDER BY elicitation_id")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn higher_card(rt: &Runtime) -> InstallAnswer {
    rt.install(&InstallRequest {
        script: "return 3;".into(),
        manifest: manifest(PIN + 1, interval(), json!([])).to_string(),
        author: "operator".into(),
        loop_override: false,
    })
    .unwrap();
    let Filing::Send(higher) = rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            PIN + 1,
            PROVIDER,
            &json!({}),
            FilingOrigin::LocalRequest { author: "operator" },
        )
        .unwrap()
    else {
        panic!("expected a higher card");
    };
    file(rt, &higher, &[], "newer-card")
}

#[test]
fn operator_noop_pause_invalidates_preparation_and_preserves_the_pause() {
    let f = fixture(
        "noop-pause-preparation",
        interval(),
        json!([]),
        "operator:person",
    );
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let before = pause(&rt);
    assert!(
        !rt.disable_flow(FLOW, &Actor::Operator("person".into()), "paused")
            .unwrap()
    );
    assert_eq!(pause(&rt), before);
    assert_eq!(revision(&rt), 1);
    assert!(matches!(begin(&rt, &target), Filing::Idle));
    waiting(&rt, None);
    let attempt = reserve(&rt);
    assert_eq!(revision(&rt), 2);
    waiting(&rt, Some(&attempt.install_id));
}

#[test]
fn superseding_stops_consume_late_answers_after_reopen() {
    for stop in [
        "no-op",
        "takeover",
        "replacement",
        "uninstall",
        "revocation",
        "retirement",
    ] {
        let host = Arc::new(MockHost::new());
        let paused_by = if matches!(stop, "takeover" | "retirement") {
            "agent:agent-a"
        } else {
            "operator:person"
        };
        let f = fixture(stop, interval(), json!([key_ref("key")]), paused_by);
        let rt = runtime(&f, host.clone());
        rt.store()
            .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent-a"))
            .unwrap();
        let first = reserve(&rt);
        let approved = file(&rt, &first, &[tracked(Kind::Grant, "key")], "late-card");
        let before = pause(&rt);
        let now = rt.config().clock.now_ms();
        match stop {
            "no-op" | "takeover" => {
                assert_eq!(
                    rt.disable_flow(FLOW, &Actor::Operator("person".into()), "paused")
                        .unwrap(),
                    stop == "takeover"
                );
            }
            "replacement" => rt
                .store()
                .write(|tx| crate::replacement::mark_copy(tx, FLOW, now))
                .unwrap(),
            "uninstall" => assert!(rt.uninstall_flow(FLOW).unwrap()),
            "revocation" => assert!(
                rt.store()
                    .write(|tx| install::revoke(tx, FLOW, PIN, "revoked", now))
                    .unwrap()
            ),
            "retirement" => rt
                .observe_agent_identity(
                    "agent-a",
                    basal_host::identity_watch::AgentIdentity::Retired,
                )
                .unwrap(),
            _ => unreachable!(),
        }
        let stopped = pause(&rt);
        if stop == "takeover" {
            assert_ne!(before, stopped);
        } else {
            assert_eq!(before, stopped);
        }
        drop(rt);

        let rt = runtime(&f, host);
        waiting(&rt, None);
        assert_eq!(revision(&rt), 2);
        assert_eq!(
            rt.cards(FLOW).unwrap()[0].state,
            crate::cards::CardState::Stale
        );
        assert_eq!(withdrawn(&rt), ["late-card"]);
        assert_eq!(cleanup(&rt), [first.install_id]);
        assert!(
            answer(&rt, &approved),
            "late answer not acknowledged after {stop}"
        );
        waiting(&rt, None);
        assert_eq!(pause(&rt), stopped);
        assert_eq!(revision(&rt), 2);
        assert_eq!(
            rt.store()
                .read(|conn| crate::packages::removed(conn, FLOW))
                .unwrap(),
            stop == "uninstall"
        );
        let version = rt.install_status(FLOW, Some(PIN)).unwrap();
        assert_eq!(
            version["state"],
            if matches!(stop, "revocation" | "retirement") {
                "revoked"
            } else {
                "pending"
            }
        );
    }
}

#[test]
fn retiring_a_different_owner_cancels_the_card_but_not_the_authors_version() {
    use basal_host::identity_watch::AgentIdentity;

    let f = fixture(
        "resume-owner-retired",
        interval(),
        json!([key_ref("key")]),
        "agent:agent-a",
    );
    let rt = runtime(&f, Arc::new(MockHost::new()));
    rt.store()
        .write(|tx| {
            crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent-a")?;
            tx.execute("UPDATE flows SET owner='agent-b' WHERE flow_id=?1", [FLOW])?;
            Ok(())
        })
        .unwrap();
    assert!(rt.retirement_candidates(None).unwrap().contains("agent-b"));
    let attempt = reserve(&rt);
    let approved = file(&rt, &attempt, &[tracked(Kind::Grant, "key")], "owner-card");
    let before = pause(&rt);
    rt.observe_agent_identity("agent-b", AgentIdentity::Retired)
        .unwrap();
    waiting(&rt, None);
    assert_eq!(revision(&rt), 2);
    assert_eq!(withdrawn(&rt), ["owner-card"]);
    assert_eq!(cleanup(&rt), [attempt.install_id]);
    drop(rt);

    let rt = runtime(&f, Arc::new(MockHost::new()));
    assert!(answer(&rt, &approved));
    waiting(&rt, None);
    assert_eq!(pause(&rt), before);
    assert!(matches!(
        rt.restored_resume_target(FLOW),
        Err(install::InstallError::AgentRetired { .. })
    ));
    assert!(rt.store().read(|c| Ok(c.query_row(
        "SELECT author='agent-a' AND revoked_at IS NULL FROM installs WHERE flow_id=?1 AND version=?2",
        rusqlite::params![FLOW, PIN],
        |r| r.get::<_, bool>(0),
    )?)).unwrap());
}

#[test]
fn uninstall_keeps_the_wait_without_revoking_the_source_or_repeating_a_cleanup() {
    for declined in [false, true] {
        let f = fixture(
            "uninstall-source-cleanup",
            interval(),
            json!([key_ref("key")]),
            "operator:person",
        );
        let rt = runtime(&f, Arc::new(MockHost::new()));
        let expected = if declined {
            let attempt = reserve(&rt);
            let mut decision = file(
                &rt,
                &attempt,
                &[tracked(Kind::Grant, "key")],
                "declined-card",
            );
            decision.choice = InstallChoice::Declined;
            assert!(answer(&rt, &decision));
            vec![attempt.install_id]
        } else {
            Vec::new()
        };
        assert_eq!(cleanup(&rt), expected);
        let before = revision(&rt);
        assert!(rt.uninstall_flow(FLOW).unwrap());
        assert_eq!(revision(&rt), before + 1);
        assert_eq!(cleanup(&rt), expected);
        assert!(withdrawn(&rt).is_empty());
    }
}

#[test]
fn newer_card_displaces_the_keyed_resume_and_its_late_answer_is_consumed() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = fixture(
        "newer-card-over-key-wait",
        interval(),
        json!([key_ref("key")]),
        "operator:person",
    );
    let rt = runtime(
        &f,
        Vault::new(|_| panic!("a displaced attempt must not poll the vault")),
    );
    let attempt = reserve(&rt);
    let pin = file(&rt, &attempt, &[tracked(Kind::Grant, "key")], "keyed-card");
    let higher = higher_card(&rt);
    waiting(&rt, Some(&attempt.install_id));
    assert_eq!(revision(&rt), 1);
    assert!(answer(&rt, &pin));
    assert_eq!(rt.install_status(FLOW, None).unwrap()["waiting_on"], "keys");
    assert!(cleanup(&rt).is_empty());
    let original_pause = pause(&rt);
    assert!(answer(&rt, &higher));
    drop(rt);

    let rt = runtime(
        &f,
        Vault::new(|_| panic!("a displaced attempt must not poll the vault")),
    );
    replacement::seed_unused(rt.store());
    assert!(answer(&rt, &pin));
    assert!(answer(&rt, &higher));
    rt.poll_flow_install_keys().unwrap();
    replacement::assert_use(rt.store(), ReplacementUse::Unused);
    let flow = rt.flow(FLOW).unwrap().unwrap();
    assert!(!flow.enabled);
    assert_eq!(flow.approved_version, Some(PIN + 1));
    assert!(rt.restored_resume_target(FLOW).unwrap().is_none());
    assert_eq!(pause(&rt), original_pause);
    assert_eq!(cleanup(&rt), [attempt.install_id]);
    assert_eq!(withdrawn(&rt), ["keyed-card"]);
}

#[test]
fn freeze_displaces_unsent_resumes_but_refuses_a_card_that_may_have_arrived() {
    use crate::agent_move::{freeze, lift};

    for mode in ["preparing", "reserved", "unknown", "confirmed", "keys"] {
        let f = fixture(mode, interval(), json!([key_ref("key")]), "agent:agent-a");
        let rt = runtime(&f, Arc::new(MockHost::new()));
        let agent = "agent-a";
        rt.store()
            .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, agent))
            .unwrap();
        let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
        let attempt = (mode != "preparing").then(|| reserve(&rt));
        if let Some(attempt) = &attempt {
            if mode == "unknown" {
                assert!(
                    rt.store_install_request(
                        attempt,
                        &json!({"binding":{},"dedup_key":"fixture"}),
                        &[tracked(Kind::Grant, "key")]
                    )
                    .unwrap()
                );
                assert!(rt.mark_install_sending(attempt).unwrap().is_some());
                assert!(
                    !rt.finish_install_send(
                        attempt,
                        &Err(WireError::Unknown("receipt lost".into()))
                    )
                    .unwrap()
                );
            } else if matches!(mode, "confirmed" | "keys") {
                let approved = file(&rt, attempt, &[tracked(Kind::Grant, "key")], "visible-card");
                if mode == "keys" {
                    assert!(answer(&rt, &approved));
                }
            }
        }
        let revision_before = revision(&rt);
        let cut = "fixture-cut";
        let now = rt.config().clock.now_ms();
        let result = rt.store().write(|tx| freeze(tx, agent, cut, now)).unwrap();
        if matches!(mode, "unknown" | "confirmed" | "keys") {
            assert_eq!(result.unwrap_err().code, "approval_open");
            assert_eq!(revision(&rt), revision_before);
            waiting(&rt, attempt.as_ref().map(|a| a.install_id.as_str()));
        } else {
            result.unwrap();
            waiting(&rt, None);
            assert_eq!(revision(&rt), revision_before + 1);
            if let Some(attempt) = attempt {
                assert_eq!(cleanup(&rt), [attempt.install_id]);
            }
            assert!(withdrawn(&rt).is_empty());
            rt.store().write(|tx| lift(tx, agent, cut, now)).unwrap();
            assert!(matches!(begin(&rt, &target), Filing::Idle));
            waiting(&rt, None);
            assert!(matches!(
                begin(&rt, &rt.restored_resume_target(FLOW).unwrap().unwrap()),
                Filing::Send(_)
            ));
        }
    }
}

#[test]
fn expired_vault_statements_never_reopen_the_resume_on_startup() {
    let f = fixture(
        "resume-expired-vault-statements",
        interval(),
        json!([key_ref("key")]),
        "operator:person",
    );
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let attempt = reserve(&rt);
    assert!(
        rt.store_install_request(
            &attempt,
            &json!({"binding":{},"dedup_key":"fixture"}),
            &[tracked(Kind::Grant, "key")]
        )
        .unwrap()
    );
    let original = rt.mark_install_sending(&attempt).unwrap().unwrap();
    assert!(
        !rt.finish_install_send(&attempt, &Err(WireError::Unknown("receipt lost".into())))
            .unwrap()
    );
    drop(rt);

    let rt = runtime(&f, Arc::new(MockHost::new()));
    let Filing::Send(recovered) = rt
        .recover_install_filing(InstallKind::Flow, FLOW, PIN)
        .unwrap()
    else {
        panic!("expected the original unconfirmed request");
    };
    assert_eq!(recovered.install_id, attempt.install_id);
    assert_eq!(recovered.attempt, attempt.attempt);
    assert_eq!(recovered.request, Some(original));
    rt.config().clock.set(END);
    rt.replace_expired_flow_attempts(|_| false).unwrap();
    waiting(&rt, Some(&attempt.install_id));
    rt.replace_expired_flow_attempts(|_| true).unwrap();
    waiting(&rt, None);
    assert_eq!(rt.install_status(FLOW, None).unwrap()["state"], "expired");
    drop(rt);

    let rt = runtime(&f, Arc::new(MockHost::new()));
    rt.config().clock.set(END + 1);
    rt.recover_unprepared_install_attempts().unwrap();
    assert!(rt.flow_card_renewals_to_file().unwrap().is_empty());
    assert!(rt.restored_cards_to_send().unwrap().is_empty());
    assert_eq!(rt.install_status(FLOW, None).unwrap()["state"], "expired");
    assert_eq!(cleanup(&rt), [attempt.install_id]);
}

#[test]
fn older_plain_or_approvals_store_replays_only_the_stored_request() {
    for went_back in [None, Some(PROVIDER)] {
        let f = fixture(
            "resume-rollback-replay",
            interval(),
            json!([]),
            "operator:person",
        );
        let rt = runtime(&f, Arc::new(MockHost::new()));
        let attempt = reserve(&rt);
        let original = file(&rt, &attempt, &[], "before-rollback");
        rt.store()
            .write(|tx| crate::cards::ask_again_after_restore(tx, went_back, None))
            .unwrap();
        drop(rt);

        let rt = runtime(&f, Arc::new(MockHost::new()));
        assert_eq!(rt.restored_cards_to_send().unwrap().len(), 1);
        let Filing::Send(replay) = rt
            .recover_install_filing(InstallKind::Flow, FLOW, PIN)
            .unwrap()
        else {
            panic!("expected a replay of the confirmed request");
        };
        assert_eq!(replay.install_id, attempt.install_id);
        assert_eq!(replay.attempt, attempt.attempt);
        let request = replay.request.as_ref().unwrap();
        assert_eq!(request["dedup_key"].as_str(), original.dedup_key.as_deref());
        assert_eq!(request["binding"], original.binding);
        assert_eq!(
            rt.mark_install_sending(&replay).unwrap().as_ref(),
            Some(request)
        );
        assert_eq!(revision(&rt), 1);
        assert!(cleanup(&rt).is_empty());
    }
}
