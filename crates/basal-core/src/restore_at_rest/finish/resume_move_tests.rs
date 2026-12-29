use super::*;
use crate::agent_move::{self, Cut, stream};

const AGENT: &str = "operator";
const CUT: &str = "11111111111111111111111111111111";
const BACK: &str = "22222222222222222222222222222222";

fn move_runtime(f: &Fixture) -> Runtime {
    let rt = runtime(f, Arc::new(MockHost::new()));
    let older_manifest = manifest(1, interval(), json!([])).to_string();
    let older_hash = crate::ids::code_hash("return 1;", &older_manifest);
    // The shared restore fixture uses placeholder template params and an
    // older version with a placeholder hash. The stream checks both.
    rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET params=NULL WHERE flow_id=?1", [FLOW])?;
            tx.execute(
                "UPDATE installs SET manifest=?2,code_hash=?3 WHERE flow_id=?1 AND version=1",
                params![FLOW, older_manifest, older_hash.as_slice()],
            )?;
            Ok(())
        })
        .unwrap();
    rt
}

fn staged(rt: &Runtime, cut: &str) -> stream::Staged {
    let bytes = rt
        .store()
        .read(|conn| agent_move::encode(conn, AGENT, cut))
        .unwrap()
        .unwrap();
    stream::decode(&bytes).unwrap()
}

#[test]
fn restored_wait_exports_the_same_saved_version_before_resume_and_after_decline_or_expiry() {
    let f = fixture(
        "move-wait-version",
        interval(),
        json!([]),
        "operator:person",
    );
    let mut rt = move_runtime(&f);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET loop_override=1 WHERE flow_id=?1 AND version=?2",
                params![FLOW, PIN],
            )?;
            Ok(())
        })
        .unwrap();
    let before = staged(&rt, CUT);
    let frame = before.of_kind("flow").next().unwrap();
    assert_eq!(frame["approved_version"], PIN);
    assert_eq!(frame["state"], "disabled");
    assert_eq!(frame["disabled_by"], "operator:person");

    for (choice, provider_id) in [
        (InstallChoice::Declined, "declined-card"),
        (InstallChoice::Expired, "expired-card"),
    ] {
        let attempt = reserve(&rt);
        let mut decision = file(&rt, &attempt, &[], provider_id);
        decision.choice = choice;
        assert!(answer(&rt, &decision));
        waiting(&rt, None);

        let after = staged(&rt, CUT);
        let mut after_frame = Value::Object(after.of_kind("flow").next().unwrap().clone());
        let version = after_frame["versions"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|version| version["version"] == PIN)
            .unwrap();
        assert_eq!(version["state"], "approved");
        assert_eq!(version["approval_ref"], "basal:moved");
        let before_version = frame["versions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|version| version["version"] == PIN)
            .unwrap();
        assert_eq!(before_version["loop_override"], 1);
        for field in ["approved_at", "approval_kind", "approval_rule"] {
            assert!(version[field].is_null(), "{field}");
        }
        for field in [
            "approval_ref",
            "approved_at",
            "approval_kind",
            "approval_rule",
        ] {
            version[field] = before_version[field].clone();
        }
        assert_eq!(after_frame.as_object().unwrap(), frame);

        let destination = Fixture::new(provider_id);
        destination
            .store()
            .write(|tx| {
                agent_move::activate(tx, AGENT, CUT, &after, 1000)?.unwrap();
                assert_eq!(agent_move::pending(tx, Some(FLOW))?.len(), 1);
                assert_eq!(customs::pin(tx, FLOW)?, None);
                Ok(())
            })
            .unwrap();

        let now = rt.config().clock.now_ms();
        rt.store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT, CUT, now)?.unwrap();
                agent_move::archive(tx, AGENT, CUT, "archive-id", now)?;
                Ok(())
            })
            .unwrap();
        drop(rt);
        rt = runtime(&f, Arc::new(MockHost::new()));
        rt.store()
            .write(|tx| {
                assert!(agent_move::reopen(tx, AGENT, CUT, now)?);
                crate::flow_card_renewal::ask_again(tx, Some(AGENT), now)
            })
            .unwrap();
        waiting(&rt, None);
        assert!(rt.flow_card_renewals_to_file().unwrap().is_empty());
        assert_eq!(staged(&rt, CUT).records, after.records);
    }

    let destination = Fixture::new("saved-pin-before-attempt");
    destination
        .store()
        .write(|tx| {
            agent_move::activate(tx, AGENT, CUT, &before, 1000)?.unwrap();
            assert_eq!(agent_move::pending(tx, Some(FLOW))?.len(), 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_pause_reason_alone_does_not_replace_a_persons_stop_on_export() {
    let f = fixture("move-user-reason", interval(), json!([]), "operator:person");
    let rt = move_runtime(&f);
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET disabled_reason='grant_lost' WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    for replacement in [false, true] {
        if replacement {
            rt.store()
                .write(|tx| crate::replacement::mark_copy(tx, FLOW, 42))
                .unwrap();
        }
        let export = staged(&rt, CUT);
        let frame = export.of_kind("flow").next().unwrap();
        assert_eq!(frame["disabled_by"], "operator:person");
        assert_eq!(frame["disabled_reason"], "grant_lost");
        assert_eq!(frame["state"], "disabled");
    }
}

#[test]
fn restored_removed_or_revoked_pins_export_without_a_head() {
    for removed in [true, false] {
        let f = fixture(
            "move-ineligible-pin",
            interval(),
            json!([]),
            "operator:person",
        );
        let rt = move_runtime(&f);
        if removed {
            assert!(rt.uninstall_flow(FLOW).unwrap());
        } else {
            assert!(
                rt.store()
                    .write(|tx| crate::install::revoke(tx, FLOW, PIN, "revoked", 500))
                    .unwrap()
            );
        }
        let staged = staged(&rt, CUT);
        let frame = staged.of_kind("flow").next().unwrap();
        assert!(frame["approved_version"].is_null());
        assert_eq!(frame["removed"], i32::from(removed));
    }
}

#[test]
fn restored_wait_move_archive_and_replacing_import_clean_up_before_changing_rows() {
    for action in ["move", "archive", "import"] {
        let f = fixture(
            action,
            interval(),
            json!([key_ref("key")]),
            "operator:person",
        );
        let rt = move_runtime(&f);
        let incoming = staged(&rt, BACK);
        let attempt = reserve(&rt);
        let decision = file(&rt, &attempt, &[tracked(Kind::Grant, "key")], "late-card");
        let now = rt.config().clock.now_ms();
        rt.store()
            .write(|tx| {
                match action {
                    "move" => {
                        agent_move::release(tx, AGENT, CUT, "destination", now)?;
                    }
                    "archive" => {
                        agent_move::archive(tx, AGENT, CUT, "archive-id", now)?;
                    }
                    "import" => {
                        // This copy has not diverged from its last cut. A different
                        // incoming archive replaces rather than reopens its rows.
                        agent_move::save_cut(
                            tx,
                            &Cut {
                                cut_id: CUT.into(),
                                agent: Some(AGENT.into()),
                                side: "receiver".into(),
                                step: "activated".into(),
                                refs: json!([]),
                                session_ref: Some("fixture-session".into()),
                                end_offset: None,
                                digest: None,
                                fingerprint: Some(agent_move::fingerprint(tx, AGENT)?),
                                dropped: None,
                            },
                            now,
                        )?;
                        agent_move::activate(tx, AGENT, BACK, &incoming, now)?.unwrap();
                    }
                    _ => unreachable!(),
                }
                assert_eq!(
                    customs::pin(tx, FLOW)?,
                    (action == "archive").then_some(PIN)
                );
                let withdrawal: String =
                    tx.query_row("SELECT elicitation_id FROM decision_withdrawals", [], |r| {
                        r.get(0)
                    })?;
                assert_eq!(withdrawal, "late-card");
                let cleanup: bool = tx.query_row(
                    "SELECT count(*)=1 AND min(json_extract(body,'$.request.flow_install_id'))=?2
                     FROM outbox WHERE kind='secret.revoke_flow_grants' AND flow_id=?1",
                    params![FLOW, attempt.install_id],
                    |r| r.get(0),
                )?;
                assert!(cleanup);
                if action == "import" {
                    assert_eq!(agent_move::pending(tx, Some(FLOW))?.len(), 1);
                    let schedule: String = tx.query_row(
                        "SELECT state FROM schedules WHERE flow_id=?1",
                        [FLOW],
                        |r| r.get(0),
                    )?;
                    assert_eq!(schedule, "disabled");
                } else {
                    let card = crate::cards::load(tx, &attempt.card.card_id)?.unwrap();
                    assert_eq!(card.state, crate::cards::CardState::Stale);
                }
                Ok(())
            })
            .unwrap();
        let saved_pause = pause(&rt);
        // Even when import deleted the old card, its answer cleans up only
        // that install. A repeat cannot add another job or approve the import.
        assert!(answer(&rt, &decision));
        assert!(answer(&rt, &decision));
        let both_for_old = rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*)=2 AND count(CASE WHEN json_extract(body,'$.request.flow_install_id')=?2
                AND json_extract(body,'$.request.flow_version')=?3 THEN 1 END)=2
             FROM outbox WHERE kind='secret.revoke_flow_grants' AND flow_id=?1",
                    params![FLOW, attempt.install_id, PIN],
                    |r| r.get::<_, bool>(0),
                )?)
            })
            .unwrap();
        assert!(both_for_old);
        assert_eq!(pause(&rt), saved_pause);
        let flow = rt.flow(FLOW).unwrap().unwrap();
        assert_eq!(flow.approved_version, None);
        assert!(!flow.enabled);
        if action == "archive" {
            waiting(&rt, None);
        }
    }
}
