use std::sync::{Arc, mpsc};

use super::*;
use crate::{install::InstallRequest, residence_epoch};

fn manifest(id: &str, version: u32) -> Value {
    let mut m = json!({
        "id":id,"version":version,"purpose":"Test residence membership",
        "explanation":"An automation with no external effects for testing residence.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    if version > 1 {
        m["changes"] = json!("A follow-up version for verifying the approval's new owner.");
    }
    m
}

fn install(rt: &Runtime, id: &str, version: u32, author: &str) -> [u8; 32] {
    rt.install(&InstallRequest {
        script: "return 1;".into(),
        manifest: manifest(id, version).to_string(),
        author: author.into(),
        loop_override: false,
    })
    .unwrap()
    .code_hash
}

#[test]
fn install_without_residence_listener_skips_membership_but_clears_the_epoch() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let f = runtime();
    let store = f.rt.store();
    let now = f.rt.config().clock.now_ms();
    store
        .write(|tx| {
            residence_epoch::record(tx, AGENT, 1)?;
            residence_epoch::record(tx, "untouched-fonso", 2)
        })
        .unwrap();
    store
        .with_writer_for_test(|conn| {
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "agent_move_flow_agents",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
        })
        .unwrap();

    let request = InstallRequest {
        script: "return 1;".into(),
        manifest: manifest("test-residence", 1).to_string(),
        author: AGENT.into(),
        loop_override: false,
    };
    let parsed = crate::Manifest::parse(&request.manifest).unwrap();
    store
        .write(|tx| {
            let validation = crate::install::Validation {
                warnings: Vec::new(),
                tool_policies: Default::default(),
                changes_elsewhere: false,
            };
            crate::install::record(tx, &parsed, &request, validation, now).unwrap();
            Ok(())
        })
        .unwrap();
    store
        .with_writer_for_test(|conn| conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>))
        .unwrap();
    store
        .read(|conn| {
            assert!(residence::is_member(conn, AGENT, now)?);
            assert_eq!(residence_epoch::read(conn, AGENT)?, None);
            assert_eq!(
                residence_epoch::read(conn, "untouched-fonso")?
                    .unwrap()
                    .epoch,
                2
            );
            Ok(())
        })
        .unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Change {
    SoleAuthor,
    ApprovalAfterRemoval,
    OwnershipByApproval,
    Package,
    Template,
    CatalogIntent,
    MoveArrival,
    ArchiveRestoreArrival,
    ReleaseHold,
    ArchiveHold,
    RolledBackInstall,
}

#[test]
fn residence_membership_commits_the_exact_entry_wake_and_epoch_reset() {
    use Change::*;
    for change in [
        SoleAuthor,
        ApprovalAfterRemoval,
        OwnershipByApproval,
        Package,
        Template,
        CatalogIntent,
        MoveArrival,
        ArchiveRestoreArrival,
        ReleaseHold,
        ArchiveHold,
        RolledBackInstall,
    ] {
        let f = runtime();
        let rt = &f.rt;
        let store = rt.store();
        let now = rt.config().clock.now_ms();
        let (sender, wake) = mpsc::channel();
        let listener: Arc<dyn Fn(BTreeSet<String>) + Send + Sync> =
            Arc::new(move |ids| sender.send(ids).unwrap());
        let flow = "test-residence";
        let approval = match change {
            ApprovalAfterRemoval => {
                install(rt, flow, 1, AGENT);
                assert!(rt.uninstall_flow(flow).unwrap());
                Some(install(rt, flow, 2, AGENT))
            }
            OwnershipByApproval => {
                let version = install(rt, flow, 1, "operator");
                rt.approve(flow, 1, &version, "old-card").unwrap();
                Some(install(rt, flow, 2, AGENT))
            }
            _ => None,
        };
        store
            .write(|tx| residence_epoch::record(tx, AGENT, 1))
            .unwrap();
        assert!(
            !store.read(|c| residence::is_member(c, AGENT, now)).unwrap(),
            "{change:?}"
        );
        assert!(store.residence_wake().register(&listener));

        match change {
            SoleAuthor => {
                install(rt, flow, 1, AGENT);
            }
            ApprovalAfterRemoval | OwnershipByApproval => {
                rt.approve(flow, 2, &approval.unwrap(), "new-card").unwrap();
            }
            Package => {
                rt.register_approved_package_fixture(
                    "return 1;",
                    &manifest(PACKAGE, 1).to_string(),
                )
                .unwrap();
                rt.ensure_instance(PACKAGE, 1, AGENT, 1).unwrap();
            }
            Template => {
                let mut m = manifest(PACKAGE, 1);
                m["trigger"] = json!({"schedule":{"cron":"$params.at"}});
                m["params"] = json!({"at":{"type":"cron","max_per_day":1}});
                m["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
                rt.register_approved_package_fixture("return 1;", &m.to_string())
                    .unwrap();
                rt.instantiate(PACKAGE, 1, AGENT, &json!({"at":"0 9 * * 1-5"}), "1h")
                    .unwrap();
            }
            CatalogIntent => {
                roots(rt, 1, Some((1, 1, false)));
                pending(rt, 1);
                assert!(rt.flow(&instance_id(PACKAGE, AGENT)).unwrap().is_none());
            }
            MoveArrival | ArchiveRestoreArrival => {
                let source = runtime();
                let hash = install(&source.rt, flow, 1, AGENT);
                source.rt.approve(flow, 1, &hash, "source-card").unwrap();
                if matches!(change, ArchiveRestoreArrival) {
                    source
                        .rt
                        .store()
                        .write(|tx| archive(tx, AGENT, CUT, "archive", now))
                        .unwrap();
                }
                let staged = source
                    .rt
                    .store()
                    .read(|c| {
                        let bytes = encode(c, AGENT, CUT)?.unwrap();
                        Ok(stream::decode(&bytes).unwrap())
                    })
                    .unwrap();
                store
                    .write(|tx| {
                        activate(tx, AGENT, CUT, &staged, now)?.unwrap();
                        Ok(())
                    })
                    .unwrap();
            }
            ReleaseHold => {
                store
                    .write(|tx| release(tx, AGENT, CUT, "Pine", now))
                    .unwrap();
            }
            ArchiveHold => {
                store
                    .write(|tx| archive(tx, AGENT, CUT, "archive", now))
                    .unwrap();
            }
            RolledBackInstall => {
                let m = manifest(flow, 1).to_string();
                let request = InstallRequest {
                    script: "return 1;".into(),
                    manifest: m.clone(),
                    author: AGENT.into(),
                    loop_override: false,
                };
                let result = store.write::<()>(|tx| {
                    let validation = crate::install::Validation {
                        warnings: Vec::new(),
                        tool_policies: Default::default(),
                        changes_elsewhere: false,
                    };
                    crate::install::record(
                        tx,
                        &crate::Manifest::parse(&m).unwrap(),
                        &request,
                        validation,
                        now,
                    )
                    .unwrap();
                    Err(CoreError::Invalid("rollback".into()))
                });
                assert!(result.is_err());
            }
        }

        if matches!(change, RolledBackInstall) {
            assert_eq!(
                store
                    .read(|c| residence_epoch::read(c, AGENT))
                    .unwrap()
                    .unwrap()
                    .epoch,
                1
            );
        } else {
            assert_eq!(
                wake.try_recv().unwrap(),
                BTreeSet::from([AGENT.to_owned()]),
                "{change:?}"
            );
            assert_eq!(
                store.read(|c| residence_epoch::read(c, AGENT)).unwrap(),
                None,
                "{change:?}"
            );
        }
        assert!(
            matches!(wake.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "{change:?}"
        );
    }
}
