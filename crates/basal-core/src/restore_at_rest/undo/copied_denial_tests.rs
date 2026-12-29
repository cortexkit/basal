use std::sync::Arc;

use basal_host::consent::{CarriedApproval, PreparedStatement, VaultGrant};
use basal_host::flow_install_keys::{Identity, Key, Kind};
use rusqlite::Transaction;

use super::{
    Clock, Fixture, INPUTS, InstallAnswer, InstallChoice, InstallKind, NOW, PROVIDER, Record,
    Result, Runtime, Store, Vault, approved, cards, deliver, finish_and_reopen, install, json,
    open, params, prepare, records, release, runtime,
};
use crate::catalog_copy_cards::{CopyApproval, PreparedCopy, ServingCopy, serve};
use crate::packages::catalog_copies;

const FLOW: &str = "copied-flow";
const PINNED_ID: &str = "copied-keys";
const OLDER_ID: &str = "older-copied-keys";
const GRANT_RECORD: &str =
    "eyJpZCI6ImZpeHR1cmUtZ3JhbnQtcmVjb3JkIiwia2luZCI6ImZsZWV0LWdyYW50L3YxIn0";

#[test]
fn undo_denied_card_ends_a_restored_resume_without_approving_the_pin() {
    let mut f = donor_flow("denied-resume-card");
    let inputs = super::Inputs {
        this_computer: false,
        ..INPUTS
    };
    prepare(f.store(), inputs).unwrap();
    drop(f.take_reopened());
    let vault = Arc::new(Vault::default());
    let rt = runtime(
        Arc::new(finish_and_reopen(&f, inputs.run_id)),
        vault.clone(),
        Clock::manual(NOW),
    );
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let validated = rt.validate_restored_resume(&target).unwrap();
    let cards::Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            2,
            PROVIDER,
            &json!({}),
            cards::FilingOrigin::RestoredResume(&validated),
        )
        .unwrap()
    else {
        panic!("expected a Resume card");
    };
    let hash = crate::ids::hex(&attempt.card.code_hash);
    let request = json!({"dedup_key":"resume", "require_presence":true,
        "binding":{"flow_id":FLOW,"version":2,"attempt":attempt.attempt,"code_hash":hash}});
    assert!(rt.store_install_request(&attempt, &request, &[]).unwrap());
    let sent = rt.mark_install_sending(&attempt).unwrap().unwrap();
    assert!(
        !rt.finish_install_send(&attempt, &Ok("denied-resume".into()))
            .unwrap()
    );
    rt.store()
        .write(|tx| {
            crate::restore_at_rest::undo::denial::fixture_denial(
                tx,
                FLOW,
                &attempt.install_id,
                2,
                false,
            )
        })
        .unwrap();
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: "denied-resume".into(),
        dedup_key: sent["dedup_key"].as_str().map(str::to_owned),
        subject: FLOW.into(),
        version: 2,
        code_hash: hash,
        binding: sent["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    };
    assert!(deliver(&rt, &answer));
    assert!(deliver(&rt, &answer));
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, None);
    assert!(matches!(
        rt.recover_install_filing(InstallKind::Flow, FLOW, 2)
            .unwrap(),
        cards::Filing::New
    ));
    vault.expect(
        json!({"flow_install_id":attempt.install_id,"flow_version":2}),
        Ok(json!({"status":"revoked","grants":1})),
    );
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
}

fn denial(id: &str, version: Option<u32>, catalog: bool) -> Record {
    let scope = if version.is_some() {
        "one_version"
    } else {
        "all_versions"
    };
    (
        None,
        id.into(),
        scope.into(),
        version,
        catalog,
        "denial_only".into(),
    )
}

fn donor_flow(name: &str) -> Fixture {
    let f = Fixture::new(name);
    f.store()
        .write(|tx| {
            approved(tx, FLOW, 1, OLDER_ID)?;
            tx.execute(
                "UPDATE installs SET state='superseded' WHERE flow_id=?1 AND version=1",
                [FLOW],
            )?;
            approved(tx, FLOW, 2, PINNED_ID)?;
            tx.execute_batch(
                "UPDATE installs SET author='operator' WHERE flow_id='copied-flow';
             UPDATE install_cards SET author='operator' WHERE flow_id='copied-flow';
             UPDATE flows SET owner='operator',state='disabled',disabled_by='operator:person',
                 disabled_at=1,disabled_reason='paused' WHERE flow_id='copied-flow';",
            )?;
            let manifest: String = tx.query_row(
                "SELECT manifest FROM installs WHERE flow_id=?1 AND version=2",
                [FLOW],
                |r| r.get(0),
            )?;
            let hash = crate::ids::code_hash("return 1", &manifest);
            for table in ["installs", "install_cards"] {
                tx.execute(
                    &format!("UPDATE {table} SET code_hash=?2 WHERE flow_id=?1 AND version=2"),
                    params![FLOW, hash.as_slice()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    f
}

fn resume(rt: &Runtime, vault: &Vault) -> String {
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let validated = rt.validate_restored_resume(&target).unwrap();
    let cards::Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            2,
            PROVIDER,
            &json!({}),
            cards::FilingOrigin::RestoredResume(&validated),
        )
        .unwrap()
    else {
        panic!("expected a fresh Resume filing");
    };
    assert_ne!(attempt.install_id, PINNED_ID);
    let hash = crate::ids::hex(&attempt.card.code_hash);
    let statement = PreparedStatement {
        request_id: "prepared-key".into(),
        carried: CarriedApproval::Grant {
            grant: VaultGrant {
                record_b64url: GRANT_RECORD.into(),
                payload_b64url: "fixture-payload".into(),
            },
        },
        expires_at_ms: NOW + 100_000,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: Some(Key {
            kind: Kind::Grant,
            name: "key".into(),
        }),
    };
    let request = json!({"dedup_key":"resume-copy","require_presence":true,
        "binding":{"flow_id":FLOW,"version":2,"attempt":attempt.attempt,"code_hash":hash}});
    assert!(
        rt.store_install_request(&attempt, &request, &[statement])
            .unwrap()
    );
    let sent = rt.mark_install_sending(&attempt).unwrap().unwrap();
    assert!(
        !rt.finish_install_send(&attempt, &Ok("resumed".into()))
            .unwrap()
    );
    assert!(deliver(
        rt,
        &InstallAnswer {
            kind: InstallKind::Flow,
            elicitation_id: "resumed".into(),
            dedup_key: sent["dedup_key"].as_str().map(str::to_owned),
            subject: FLOW.into(),
            version: 2,
            code_hash: hash.clone(),
            binding: sent["binding"].clone(),
            attempt: attempt.attempt,
            choice: InstallChoice::Approved,
            presence_verified: true,
        }
    ));
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, None);
    let granted = json!([{"kind":"grant","name":"key","state":"granted",
        "record_id":"fixture-grant-record"}]);
    *vault.expected_key_status.lock().unwrap() = Some((
        Identity {
            flow_install_id: attempt.install_id.clone(),
            flow_version: 2,
            flow_code_hash: hash,
        },
        serde_json::from_value(granted).unwrap(),
    ));
    rt.poll_flow_install_keys().unwrap();
    vault.assert_done();
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(2));
    attempt.install_id
}

fn queued(store: &Store) -> Vec<String> {
    store
        .read(|conn| {
            Ok(conn
                .prepare(
                    "SELECT json_extract(body,'$.request.flow_install_id') FROM outbox
                         WHERE kind='secret.revoke_flow_grants' ORDER BY seq",
                )?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

#[test]
fn copied_uninstall_before_or_after_resume_denies_every_saved_id_without_sending() {
    for (this_computer, after_resume) in [(true, false), (false, false), (false, true)] {
        let mut f = donor_flow("copied-uninstall");
        let inputs = super::Inputs {
            this_computer,
            ..INPUTS
        };
        prepare(f.store(), inputs).unwrap();
        assert!(records(f.store()).is_empty());
        drop(f.take_reopened());
        let vault = Arc::new(Vault::default());
        let rt = runtime(
            Arc::new(finish_and_reopen(&f, inputs.run_id)),
            vault.clone(),
            Clock::manual(NOW),
        );
        assert!(records(rt.store()).is_empty());
        assert_eq!(
            rt.restored_resume_target(FLOW).unwrap().is_some(),
            !this_computer
        );
        let local = after_resume.then(|| resume(&rt, &vault));
        assert!(
            records(rt.store()).is_empty(),
            "Resume alone is not removal"
        );
        assert!(rt.uninstall_flow(FLOW).unwrap());
        assert!(!rt.uninstall_flow(FLOW).unwrap());
        let evidence = records(rt.store());
        let expected = [
            denial(PINNED_ID, None, false),
            denial(OLDER_ID, None, false),
        ];
        let denials: Vec<_> = evidence
            .iter()
            .filter(|record| record.0.is_none())
            .cloned()
            .collect();
        assert_eq!(
            denials, expected,
            "same computer: {this_computer}; after Resume: {after_resume}"
        );
        assert_eq!(evidence.len(), 2 + usize::from(after_resume));
        assert_eq!(
            queued(rt.store()),
            local.clone().into_iter().collect::<Vec<_>>()
        );
        drop(rt);

        if let Some(local) = local {
            vault.expect(
                json!({"flow_install_id":local}),
                Ok(json!({"status":"revoked","grants":1})),
            );
        }
        let restarted = runtime(
            Arc::new(open(f.root()).unwrap()),
            vault.clone(),
            Clock::manual(NOW),
        );
        restarted.drain_secret_revocations().unwrap();
        restarted.drain_secret_revocations().unwrap();
        vault.assert_done();
        assert_eq!(records(restarted.store())[..2], expected);

        install_higher(&restarted);
        let cards::Filing::Send(fresh) = restarted
            .begin_install_filing(
                InstallKind::Flow,
                FLOW,
                3,
                PROVIDER,
                &json!({}),
                cards::FilingOrigin::LocalRequest { author: "operator" },
            )
            .unwrap()
        else {
            panic!("expected a fresh filing after uninstall");
        };
        assert_ne!(fresh.install_id, PINNED_ID);
        assert_ne!(fresh.install_id, OLDER_ID);
        assert!(!evidence.iter().any(|record| record.1 == fresh.install_id));
    }
}

fn install_higher(rt: &Runtime) -> [u8; 32] {
    rt.install(&crate::InstallRequest {
        script: "return 3;".into(),
        manifest: json!({"id":FLOW,"version":3,"purpose":"Test a local-only version",
            "explanation":"Updates the flow without requesting vault grants.","changes":"Update the flow.",
            "trigger":{"schedule":{"interval":"1h"}}}).to_string(),
        author: "operator".into(),
        loop_override: false,
    }).unwrap().code_hash
}

#[test]
fn copied_ordinary_update_and_local_only_uninstall_leave_no_removal_evidence() {
    let mut f = donor_flow("copied-newer-approval");
    let vault = Arc::new(Vault::default());
    let rt = runtime(Arc::new(release(&mut f)), vault.clone(), Clock::manual(NOW));
    let hash = install_higher(&rt);
    rt.approve(FLOW, 3, &hash, "replacement-approval").unwrap();
    assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(3));

    let local = rt
        .install(&crate::InstallRequest {
            script: "return 1;".into(),
            manifest: json!({"id":"local-only","version":1,"purpose":"Test a local-only approval",
            "explanation":"This flow has no grants held by the vault.",
            "trigger":{"schedule":{"interval":"1h"}}})
            .to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    rt.approve("local-only", 1, &local.code_hash, "local-approval")
        .unwrap();
    assert!(rt.uninstall_flow("local-only").unwrap());
    assert!(records(rt.store()).is_empty());
    assert!(queued(rt.store()).is_empty());
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
}

fn catalog_manifest(version: u32) -> serde_json::Value {
    json!({"id":"copy-pkg","version":version,"state_epoch":1,
        "purpose":"Test a Catalog copy","explanation":"Exercises removal of a saved serving identity.",
        "trigger":{"schedule":{"interval":"1h"}},
        "secrets":[{"provider":"example","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]})
}

fn catalog_install(tx: &Transaction<'_>, version: u32, manifest: &serde_json::Value) -> Result<()> {
    tx.execute(
        "UPDATE catalog_installs SET installed=0 WHERE package='copy-pkg'",
        [],
    )?;
    tx.execute(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
         VALUES ('copy-pkg',?1,'copy-pkg','synthetic',zeroblob(32),'return 1;',?2,1,'[]',?1,1,?3,'fixture-archive')",
        params![version, manifest.to_string(), format!("{version}.0.0")],
    )?;
    Ok(())
}

fn catalog_donor(name: &str) -> Fixture {
    let f = Fixture::new(name);
    f.store().write(|tx| {
        catalog_install(tx, 1, &catalog_manifest(1))?;
        tx.execute_batch(
            "UPDATE catalog_generation SET committed=1,acked=1,committed_id='test-catalog';
             INSERT INTO flows(flow_id,created_at,owner,package,approved_version) VALUES
                ('keyed-copy',1,'agent-keys','copy-pkg',1),('local-copy',1,'agent-local','copy-pkg',1);
             UPDATE flows SET state='disabled',disabled_by='operator:person',disabled_at=1,
                 disabled_reason='paused' WHERE package='copy-pkg';
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,serving_install_id,serving_had_statements) VALUES
                ('keyed-copy','copy-pkg','agent-keys','on',1,1,'saved-catalog-id',1),
                ('local-copy','copy-pkg','agent-local','on',1,1,'local-only-catalog-id',0);",
        )?;
        Ok(())
    }).unwrap();
    f
}

#[test]
fn copied_catalog_removal_denies_only_the_serving_id_that_held_statements() {
    for remove_package in [true, false] {
        let mut f = catalog_donor("copied-catalog-removal");
        let store = release(&mut f);
        assert!(records(&store).is_empty());
        store
            .write(|tx| {
                if remove_package {
                    let mut flows = Vec::new();
                    catalog_copies::detach_package(
                        tx,
                        "copy-pkg",
                        2,
                        NOW,
                        &mut Vec::new(),
                        &mut flows,
                    )?;
                    assert_eq!(flows, ["keyed-copy", "local-copy"]);
                } else {
                    assert_eq!(
                        catalog_copies::end_agent_copies(tx, "agent-keys", NOW)?,
                        ["keyed-copy"]
                    );
                    assert_eq!(
                        catalog_copies::end_agent_copies(tx, "agent-local", NOW)?,
                        ["local-copy"]
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(records(&store), [denial("saved-catalog-id", None, true)]);
        assert!(queued(&store).is_empty());
        drop(store);
        let vault = Arc::new(Vault::default());
        runtime(
            Arc::new(open(f.root()).unwrap()),
            vault.clone(),
            Clock::manual(NOW),
        )
        .drain_secret_revocations()
        .unwrap();
        vault.assert_done();
    }
}

#[test]
fn copied_catalog_approval_supersession_is_not_removal() {
    let mut f = catalog_donor("copied-catalog-update");
    let store = release(&mut f);
    store
        .write(|tx| {
            let manifest = catalog_manifest(2);
            catalog_install(tx, 2, &manifest)?;
            let fresh = cards::mint_install_id(tx)?;
            serve(
                tx,
                ServingCopy {
                    flow: "keyed-copy",
                    agent: "agent-keys",
                    package: "copy-pkg",
                    install_id: &fresh,
                    approval: CopyApproval::Card("new-approval", true),
                },
                PreparedCopy {
                    manifest: crate::Manifest::parse_stored(&manifest.to_string()).unwrap(),
                    params: None,
                },
                NOW,
                &Default::default(),
                crate::grant_loss::CopyReconciliation::Ordinary,
            )?;
            Ok(())
        })
        .unwrap();
    assert!(records(&store).is_empty());
    assert!(queued(&store).is_empty());
}

#[test]
fn copied_instance_revoke_records_only_the_revoked_version() {
    let mut f = Fixture::new("copied-instance-revoke");
    f.store().write(|tx| {
        for version in [1, 2] {
            let mut manifest = catalog_manifest(version);
            manifest["params"] = json!({});
            manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"until_stopped"});
            assert!(crate::Manifest::parse_stored(&manifest.to_string()).unwrap().has_provider_secrets());
            catalog_install(tx, version, &manifest)?;
        }
        tx.execute_batch(
            "UPDATE catalog_generation SET committed=2,acked=2,committed_id='test-catalog';
             INSERT INTO flows(flow_id,created_at,owner,package,approved_version)
                VALUES ('copied-instance',1,'agent-keys','copy-pkg',2);
             UPDATE flows SET state='disabled',disabled_by='operator:person',disabled_at=1,
                 disabled_reason='paused' WHERE flow_id='copied-instance';
             INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES
                ('copied-instance',1,'copied-instance-old'),('copied-instance',2,'copied-instance-current');",
        )?;
        Ok(())
    }).unwrap();
    let store = release(&mut f);
    store
        .write(|tx| {
            assert!(install::revoke(tx, "copied-instance", 1, "test", NOW)?);
            assert!(!install::revoke(tx, "copied-instance", 1, "test", NOW)?);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        records(&store),
        [denial("copied-instance-old", Some(1), false)]
    );
    assert!(queued(&store).is_empty());
}

#[test]
fn copied_uninstall_rolls_back_denial_and_count_with_the_local_write() {
    let mut f = donor_flow("copied-uninstall-rollback");
    let vault = Arc::new(Vault::default());
    let rt = runtime(Arc::new(release(&mut f)), vault.clone(), Clock::manual(NOW));
    rt.store().write(|tx| {
        tx.execute_batch(
            "CREATE TRIGGER reject_test_denial BEFORE INSERT ON undo_removals
             WHEN NEW.install_id='copied-keys' BEGIN SELECT RAISE(ABORT, 'test denial fault'); END;",
        )?;
        Ok(())
    }).unwrap();
    let error = rt.uninstall_flow(FLOW).unwrap_err();
    assert!(error.to_string().contains("test denial fault"), "{error}");
    assert!(!rt.store().read(|c| install::uninstalled(c, FLOW)).unwrap());
    assert!(records(rt.store()).is_empty());
    assert!(queued(rt.store()).is_empty());
    vault.assert_done();
}
