use super::*;
use basal_host::consent::InstallChoice;
use basal_host::transport::WireError;
use basal_proto::JsonText;
use rusqlite::params;

use crate::admission::Admission;
use crate::cards::{self, FilingAttempt};
use crate::restore_at_rest::undo::denial;
use crate::{Actor, InstallRequest};

pub(super) fn approve_local(rt: &Runtime, flow: &str, version: u32) {
    let mut manifest = json!({
        "id":flow,"version":version,"purpose":"Test local approval",
        "explanation":"This installation has no external grants.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    if version > 1 {
        manifest["changes"] = json!("Update the local script.");
    }
    let installed = rt
        .install(&InstallRequest {
            script: format!("return {version};"),
            manifest: manifest.to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    rt.approve(flow, version, &installed.code_hash, "local-approval")
        .unwrap();
}

pub(super) fn seed_keyed(store: &Store, flow: &str) -> String {
    store
        .write(|tx| {
            let id = cards::mint_install_id(tx)?;
            approved(tx, flow, 1, &id)?;
            tx.execute("UPDATE flows SET owner='operator' WHERE flow_id=?1", [flow])?;
            let manifest: String = tx.query_row(
                "SELECT manifest FROM installs WHERE flow_id=?1 AND version=1",
                [flow],
                |r| r.get(0),
            )?;
            let hash = crate::ids::code_hash("return 1", &manifest);
            tx.execute(
                "UPDATE installs SET author='operator',code_hash=?2 WHERE flow_id=?1",
                params![flow, hash.as_slice()],
            )?;
            tx.execute(
                "UPDATE install_cards SET author='operator',code_hash=?2 WHERE flow_id=?1",
                params![flow, hash.as_slice()],
            )?;
            Ok(id)
        })
        .unwrap()
}

fn admit(rt: &Runtime, flow: &str) -> Admission {
    rt.admit_trigger(flow, "test-trigger", JsonText::null())
        .unwrap()
}

#[test]
fn exchange_own_backup_uninstall_before_or_after_resume_denies_locally_on_restart() {
    for after_resume in [false, true] {
        let original = Disk::new("own-original");
        let vault = Arc::new(Vault::default());
        let rt = original.runtime(&vault, 1_000);
        let old_id = seed_keyed(rt.store(), "copied-keys");
        let backup = Disk::backup(rt.store(), "own-backup");
        let Admission::Admitted { run_id } = rt
            .admit_trigger("copied-keys", "before-undo", JsonText::null())
            .unwrap()
        else {
            panic!("expected a returning live run under the copied id");
        };
        drop(rt);

        backup.prepare_with_confirmed_key(
            PLACEMENT,
            ReleaseChoice::KeepAllOff,
            Some("copied-keys"),
        );
        let replacement = backup.runtime(&vault, PLACED + 2);
        assert!(!replacement.flow("copied-keys").unwrap().unwrap().enabled);
        if after_resume {
            assert!(
                replacement
                    .enable_flow_as("copied-keys", &Actor::Operator("test".into()))
                    .unwrap()
            );
            assert!(replacement.flow("copied-keys").unwrap().unwrap().enabled);
        }
        assert!(replacement.uninstall_flow("copied-keys").unwrap());
        replacement.drain_secret_revocations().unwrap();
        drop(replacement);

        let handoff = backup.capture(PLACEMENT, UNDONE);
        let [record] = handoff.effects.removals() else {
            panic!("expected only a copied-id denial");
        };
        assert_eq!(record.install_id, old_id);
        assert_eq!(record.scope, RemovalScope::AllVersions {});
        assert_eq!(record.disposition, RemovalDisposition::DenialOnly);
        original.apply("own-uninstall", PLACEMENT, UNDONE, &handoff);

        for now in [UNDONE, UNDONE + 10_000] {
            let returned = original.runtime(&vault, now);
            assert_eq!(admit(&returned, "copied-keys"), Admission::NotApproved);
            assert!(
                returned
                    .store()
                    .read(|c| Ok(denial::is_denied(c, &old_id, 2)?))
                    .unwrap()
            );
            assert_eq!(
                returned
                    .flow("copied-keys")
                    .unwrap()
                    .unwrap()
                    .approved_version,
                Some(1)
            );
            if now == UNDONE {
                let mut worker = crate::test_support::ScriptedWorker::new(Vec::new());
                assert!(matches!(
                    returned.activate(&run_id, &mut worker).unwrap(),
                    crate::ActivationEnd::Revoked {
                        cause: crate::gate::RevokeCause::AlreadyRevoked,
                        ..
                    }
                ));
            }
            returned.drain_secret_revocations().unwrap();
        }
        vault.assert_done();
    }
}

#[test]
fn exchange_review_rotation_startup_update_and_local_uninstall_carry_no_denial() {
    let original = Disk::new("update-original");
    let vault = Arc::new(Vault::default());
    let rt = original.runtime(&vault, 1_000);
    let original_id = seed_keyed(rt.store(), "copied-keys");
    approve_local(&rt, "local-only", 1);
    let _ = send_ordinary(&rt, "rotate", true);
    let backup = Disk::backup(rt.store(), "update-backup");
    drop(rt);

    backup.prepare_with_confirmed_key(PLACEMENT, ReleaseChoice::KeepAllOff, Some("copied-keys"));
    let replacement = backup.runtime(&vault, PLACED + 2);
    replacement.recover_unprepared_install_attempts().unwrap();
    let rotation = begin_ordinary(&replacement, "rotate");
    let after_startup = backup.capture(PLACEMENT, UNDONE);
    assert!(after_startup.effects.removals().is_empty());
    assert!(matches!(rotation.card.state, cards::CardState::Pending));
    approve_local(&replacement, "copied-keys", 2);
    assert_eq!(
        replacement
            .flow("copied-keys")
            .unwrap()
            .unwrap()
            .approved_version,
        Some(2)
    );
    assert!(replacement.uninstall_flow("local-only").unwrap());
    replacement.drain_secret_revocations().unwrap();
    drop(replacement);

    let handoff = backup.capture(PLACEMENT, UNDONE);
    assert_eq!(handoff.effects.replacement_use(), ReplacementUse::Used);
    assert!(handoff.effects.removals().is_empty());
    original.apply("own-updated", PLACEMENT, UNDONE, &handoff);
    let returned = original.runtime(&vault, UNDONE);
    assert_eq!(
        returned
            .flow("copied-keys")
            .unwrap()
            .unwrap()
            .approved_version,
        Some(1)
    );
    assert!(
        !returned
            .store()
            .read(|c| Ok(denial::is_denied(c, &original_id, 1)?))
            .unwrap()
    );
    for flow in ["copied-keys", "local-only"] {
        assert!(
            matches!(admit(&returned, flow), Admission::Admitted { .. }),
            "{flow}"
        );
    }
    returned.drain_secret_revocations().unwrap();
    vault.assert_done();
}

fn rotated(rt: &Runtime, attempt: &FilingAttempt) {
    assert_eq!(
        rt.card(&attempt.card.card_id).unwrap().unwrap().state,
        cards::CardState::Withdrawn
    );
    assert_ne!(
        begin_ordinary(rt, "pending-keys").install_id,
        attempt.install_id
    );
}

#[test]
fn exchange_denial_only_pending_card_cleans_up_only_its_original_approved_answer() {
    for choice in [
        InstallChoice::Declined,
        InstallChoice::Expired,
        InstallChoice::Approved,
    ] {
        let original = Disk::new("pending-original");
        let vault = Arc::new(Vault::default());
        let rt = original.runtime(&vault, 1_000);
        let resend = choice == InstallChoice::Approved;
        let (attempt, mut answer) = send_ordinary(&rt, "pending-keys", !resend);
        if resend {
            assert!(
                !rt.finish_install_send(
                    &attempt,
                    &Err(WireError::TimedOut("card reply lost".into()))
                )
                .unwrap()
            );
        }
        let backup = Disk::backup(rt.store(), "pending-backup");
        drop(rt);

        backup.prepare(PLACEMENT, ReleaseChoice::KeepAllOff);
        let replacement = backup.runtime(&vault, PLACED + 2);
        assert!(replacement.uninstall_flow("pending-keys").unwrap());
        replacement.drain_secret_revocations().unwrap();
        drop(replacement);
        let handoff = backup.capture(PLACEMENT, UNDONE);
        let [record] = handoff.effects.removals() else {
            panic!("expected only a card denial");
        };
        assert_eq!(record.install_id, attempt.install_id);
        assert_eq!(record.disposition, RemovalDisposition::DenialOnly);
        original.apply("pending-denial", PLACEMENT, UNDONE, &handoff);

        let returned = original.runtime(&vault, UNDONE);
        assert_eq!(admit(&returned, "pending-keys"), Admission::NotApproved);
        returned.drain_secret_revocations().unwrap();
        if resend {
            assert!(returned.mark_install_sending(&attempt).unwrap().is_none());
            rotated(&returned, &attempt);
            returned.drain_secret_revocations().unwrap();
        }
        answer.choice = choice;
        assert!(deliver(&returned, &answer));
        let _ = deliver(&returned, &answer);
        if choice == InstallChoice::Approved {
            vault.expect(
                json!({"flow_install_id":attempt.install_id,"flow_version":1}),
                Ok(json!({"status":"revoked","grants":1})),
            );
        } else {
            rotated(&returned, &attempt);
        }
        returned.drain_secret_revocations().unwrap();
        returned.drain_secret_revocations().unwrap();
        vault.assert_done();
    }
}
