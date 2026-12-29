use super::*;
use crate::restore_at_rest::undo::denial::fixture_denial;

fn deny(rt: &Runtime, attempt: &cards::FilingAttempt) {
    rt.store()
        .write(|tx| fixture_denial(tx, &attempt.card.flow_id, &attempt.install_id, 1, false))
        .unwrap();
}

fn assert_ended(rt: &Runtime, attempt: &cards::FilingAttempt) {
    assert_eq!(
        rt.card(&attempt.card.card_id).unwrap().unwrap().state,
        cards::CardState::Withdrawn
    );
    rt.store()
        .read(|c| {
            let current: String = c.query_row(
                "SELECT install_id FROM installs WHERE flow_id=?1 AND version=1",
                [&attempt.card.flow_id],
                |r| r.get(0),
            )?;
            assert_ne!(current, attempt.install_id);
            Ok(())
        })
        .unwrap();
}

#[test]
fn undo_denied_card_refuses_unsent_and_recovered_resends_without_vault_cleanup() {
    for (state, restart) in [("unsent", false), ("unconfirmed", false), ("resend", true)] {
        let mut f = Fixture::new(state);
        let vault = Arc::new(Vault::default());
        let rt = runtime(f.take_reopened(), vault.clone(), Clock::manual(NOW));
        let attempt = if state == "unsent" {
            rt.install(&crate::InstallRequest {
                script: "return 1;".into(),
                manifest: json!({"id":"keys","version":1,"purpose":"Test denied grant",
                    "explanation":"Tests a card withdrawn before reaching the consent provider.",
                    "trigger":{"schedule":{"interval":"1h"}},
                    "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]}).to_string(),
                author: "operator".into(),
                loop_override: false,
            }).unwrap();
            let attempt = begin_ordinary(&rt, "keys");
            prepare_ordinary(&rt, &attempt);
            attempt
        } else {
            let (attempt, _) = send_ordinary(&rt, "keys", restart);
            attempt
        };
        if restart {
            rt.store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE install_cards SET send_result='unknown' WHERE flow_id='keys'",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        deny(&rt, &attempt);
        let rt = if restart {
            drop(rt);
            let rt = runtime(
                Arc::new(open(f.root()).unwrap()),
                vault.clone(),
                Clock::manual(NOW),
            );
            rt.recover_unprepared_install_attempts().unwrap();
            rt
        } else {
            rt
        };
        assert!(rt.mark_install_sending(&attempt).unwrap().is_none());
        assert_ended(&rt, &attempt);
        assert_ne!(begin_ordinary(&rt, "keys").install_id, attempt.install_id);
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
    }
}

#[test]
fn undo_denied_card_queues_only_one_cleanup_for_an_exact_locally_filed_approval() {
    for (known, replace, choice, local) in [
        (true, false, InstallChoice::Approved, true),
        (false, true, InstallChoice::Approved, true),
        (true, false, InstallChoice::Declined, true),
        (true, false, InstallChoice::Expired, true),
        (true, false, InstallChoice::Approved, false),
    ] {
        let mut f = Fixture::new("denied-card-answer");
        let vault = Arc::new(Vault::default());
        let rt = runtime(f.take_reopened(), vault.clone(), Clock::manual(NOW));
        let (attempt, mut answer) = send_ordinary(&rt, "keys", known);
        deny(&rt, &attempt);
        if !local {
            rt.store()
                .write(|tx| {
                    tx.execute(
                        "DELETE FROM local_install_ids WHERE install_id=?1",
                        [&attempt.install_id],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        let successor = replace.then(|| {
            assert!(rt.mark_install_sending(&attempt).unwrap().is_none());
            assert_ended(&rt, &attempt);
            begin_ordinary(&rt, "keys")
        });
        rt.drain_secret_revocations().unwrap();
        if replace {
            let mut unrelated = answer.clone();
            unrelated.binding["attempt"] = json!(999);
            let _ = deliver(&rt, &unrelated);
            rt.drain_secret_revocations().unwrap();
        }
        answer.choice = choice;
        assert!(deliver(&rt, &answer));
        assert_eq!(rt.flow("keys").unwrap().unwrap().approved_version, None);
        if let Some(successor) = successor {
            assert_eq!(
                rt.card(&successor.card.card_id).unwrap(),
                Some(successor.card)
            );
        } else {
            assert_ended(&rt, &attempt);
        }
        if choice == InstallChoice::Approved && local {
            vault.expect(
                json!({"flow_install_id":attempt.install_id,"flow_version":1}),
                Ok(json!({"status":"revoked","grants":1})),
            );
        }
        let _ = deliver(&rt, &answer);
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
    }
}
