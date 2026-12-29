use super::*;
use crate::{
    Actor, Durability, InstallRequest, admission::Admission, install::InstallError,
    restore_at_rest::undo::denial::fixture_denial,
};

fn set_current(store: &Store, version: u32, install_id: &str) {
    store
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET state='superseded' WHERE flow_id='keys' AND state='approved' AND version<>?1",
                [version],
            )?;
            tx.execute(
                "UPDATE flows SET approved_version=?1 WHERE flow_id='keys'",
                [version],
            )?;
            tx.execute(
                "UPDATE installs SET install_id=?2,state='approved' WHERE flow_id='keys' AND version=?1",
                params![version, install_id],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn undo_denial_blocks_admission_and_resume_without_revoking_the_version_or_calling_vault() {
    for all_versions in [false, true] {
        let root = crate::test_support::timestamp_scratch("undo-denial", "returning-store");
        let path = root.join("core.db");
        let store = Arc::new(Store::open_serving(&path, Durability::throwaway()).unwrap());
        let config = Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        };
        drop(Runtime::recover_hosts(store.clone(), Arc::new(crate::NoHooks), &config).unwrap());
        store
            .write(|tx| {
                approved(tx, "keys", 2, "other-id")?;
                tx.execute(
                    "UPDATE installs SET state='superseded' WHERE flow_id='keys' AND version=2",
                    [],
                )?;
                approved(tx, "keys", 1, "same-id")?;
                let mut rows =
                    tx.prepare("SELECT version,manifest FROM installs WHERE flow_id='keys'")?;
                for row in
                    rows.query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?)))?
                {
                    let (version, manifest) = row?;
                    let hash = crate::ids::code_hash("return 1", &manifest);
                    tx.execute(
                        "UPDATE installs SET code_hash=?1 WHERE flow_id='keys' AND version=?2",
                        params![hash, version],
                    )?;
                    tx.execute(
                        "UPDATE install_cards SET code_hash=?1 WHERE flow_id='keys' AND version=?2",
                        params![hash, version],
                    )?;
                }
                fixture_denial(tx, "keys", "same-id", 1, all_versions)
            })
            .unwrap();

        drop(store);
        let vault = Arc::new(Vault::default());
        let store = Arc::new(Store::open_serving(&path, Durability::throwaway()).unwrap());
        let recovered =
            Runtime::recover_hosts(store.clone(), Arc::new(crate::NoHooks), &config).unwrap();
        let rt = Runtime::for_restore_probe(
            store,
            Some(recovered),
            vault.clone(),
            Arc::new(MockCatalog::standard()),
            vault.clone(),
            config,
        )
        .unwrap();
        rt.drain_secret_revocations().unwrap();
        let trigger = |id| {
            rt.admit_trigger("keys", id, basal_proto::JsonText::null())
                .unwrap()
        };
        assert_eq!(trigger("denied"), Admission::NotApproved);
        let status = rt.install_status("keys", Some(1)).unwrap();
        assert_eq!(status["state"], "pending");
        assert!(status.get("approval").is_none());
        let request = rt.store().read(|c| Ok(c.query_row(
            "SELECT manifest,script,author,state,revoked_at FROM installs WHERE flow_id='keys' AND version=1", [],
            |r| {
                assert_eq!(r.get::<_, String>(3)?, "approved");
                assert_eq!(r.get::<_, Option<i64>>(4)?, None);
                Ok(InstallRequest { manifest: r.get(0)?, script: r.get(1)?, author: r.get(2)?, loop_override: false })
            },
        )?)).unwrap();
        assert!(!rt.install(&request).unwrap().new);
        assert!(matches!(
            rt.store()
                .read(|c| Ok(cards::filing(c, InstallKind::Flow, "keys", 1)))
                .unwrap()
                .unwrap(),
            cards::Filing::Idle
        ));

        let actor = Actor::Operator("test".into());
        rt.disable_flow("keys", &actor, "test pause").unwrap();
        assert!(matches!(
            rt.enable_flow_as("keys", &actor),
            Err(InstallError::Revoked { version: 1, .. })
        ));
        assert!(!rt.flow("keys").unwrap().unwrap().enabled);
        let check_current = |denied| {
            let current = rt
                .store()
                .read(|c| crate::serving_install::current(c, "keys"))
                .unwrap()
                .unwrap();
            assert_eq!(current.revoked, denied);
        };
        check_current(true);

        set_current(rt.store(), 1, "newer-id");
        set_current(rt.store(), 2, "same-id");
        check_current(all_versions);
        assert_eq!(
            rt.install_status("keys", Some(2)).unwrap()["state"],
            if all_versions { "pending" } else { "active" }
        );
        if all_versions {
            assert!(matches!(
                rt.enable_flow_as("keys", &actor),
                Err(InstallError::Revoked { version: 2, .. })
            ));
        } else {
            assert!(rt.enable_flow_as("keys", &actor).unwrap());
            assert!(matches!(
                trigger("outside-scope"),
                Admission::Admitted { .. }
            ));
        }

        set_current(rt.store(), 1, "newer-id");
        check_current(false);
        assert_eq!(
            rt.install_status("keys", Some(1)).unwrap()["state"],
            "active"
        );
        if all_versions {
            assert!(rt.enable_flow_as("keys", &actor).unwrap());
        }
        assert!(matches!(
            trigger("newer-install"),
            Admission::Admitted { .. }
        ));
        rt.drain_secret_revocations().unwrap();
        let jobs = rt
            .store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |row| row.get::<_, u32>(0),
                )?)
            })
            .unwrap();
        assert_eq!(jobs, 0);
        vault.assert_done();
        drop(rt);
        std::fs::remove_dir_all(&root).unwrap();
    }
}

#[test]
fn undo_denial_prevents_materializing_an_existing_instance_pin() {
    for all_versions in [false, true] {
        let f = Fixture::new("undo-instance-pin");
        let store = f.store();
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,package,approved_version,created_at)
                 VALUES('instance','parent',1,0);
                 INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES('parent',1,'return 1','{}',zeroblob(32),0),('parent',2,'return 1','{}',zeroblob(32),0);
                 INSERT INTO package_approvals(package,version,state,code_hash,install_id)
                 VALUES('parent',1,'approved',zeroblob(32),'parent1'),('parent',2,'approved',zeroblob(32),'parent2');
                 INSERT INTO instance_install_ids(flow_id,version,install_id)
                 VALUES('instance',1,'same-id'),('instance',2,'other-id');",
            )?;
            fixture_denial(tx, "instance", "same-id", 1, all_versions)
        }).unwrap();
        let assert_can_serve = |version, allowed| {
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE flows SET approved_version=?1 WHERE flow_id='instance'",
                        [version],
                    )?;
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                store
                    .write(|tx| crate::packages::materialize_version(tx, "instance", version, NOW))
                    .is_ok(),
                allowed
            );
            assert_eq!(
                store
                    .read(|c| install::approved(c, "instance"))
                    .unwrap()
                    .is_some(),
                allowed
            );
        };
        assert_can_serve(1, false);
        store.write(|tx| {
            tx.execute("UPDATE instance_install_ids SET install_id='new-id' WHERE flow_id='instance' AND version=1", [])?;
            tx.execute("UPDATE instance_install_ids SET install_id='same-id' WHERE flow_id='instance' AND version=2", [])?;
            Ok(())
        }).unwrap();
        assert_can_serve(2, !all_versions);
        assert_can_serve(1, true);
    }
}
