use super::*;
use crate::restore_at_rest::{
    interrupted::tests::Fixture,
    prepare,
    review::{candidates::tests::INPUTS, own_payload, read_store},
    stopped::tests::add_flow,
};
use basal_host::{
    catalog::MockCatalog,
    install_settings::{InstallMode, WorkspaceCheck},
};
use serde_json::{Value, json};
use std::time::Duration;

struct Placement(Option<&'static str>);

impl WorkspaceAuthority for Placement {
    fn verify(&self, installer: &str, workspace: &str) -> WorkspaceCheck {
        assert_eq!((installer, workspace), ("agent-a", "space"));
        match self.0 {
            Some(project) => WorkspaceCheck::Verified {
                project: project.into(),
            },
            None => WorkspaceCheck::Unavailable("offline".into()),
        }
    }
}

fn manifest() -> Value {
    json!({"id":"project-watch","version":2,"purpose":"Report on a project",
        "explanation":"Checks the project's jobs once an hour.",
        "trigger":{"schedule":{"interval":"1h"}},
        "audience":{"kind":"agent","id":"agent-a"},
        "sinks":[{"agent":"$audience","digest_max":"piggyback"}]})
}

fn check(
    manifest: Value,
    settings: Option<InstallSettings>,
    workspace: Placement,
    author: &str,
    allow_loop: bool,
) -> Checks {
    let fixture = Fixture::new("ordinary-review");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "project-watch", "own", None, false);
            own_payload(tx, "project-watch", "return 1;", &manifest.to_string())?;
            tx.execute(
                "UPDATE installs SET author=?1,loop_override=?2",
                rusqlite::params![author, allow_loop],
            )?;
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    let snapshot = read_store(store).unwrap().unwrap();
    let catalog = MockCatalog::standard();
    catalog.add_agent("agent-a");
    catalog.add_workspace("space");
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let destination = Destination {
        store,
        catalog: &catalog,
        denylist: &ShellDenylist::default(),
        settings: settings.as_ref(),
        workspaces: &workspace,
        deadline: Instant::now() + Duration::from_secs(30),
    };
    let row = &snapshot.candidates.rows[0];
    assert!(row.locally_eligible);
    let writes = store.write_transactions_for_test();
    let checks = destination.check(row).unwrap();
    assert_eq!(store.write_transactions_for_test(), writes);
    checks
}

#[test]
fn only_the_destination_rule_can_waive_the_card() {
    let run = |settings, author, allow_loop| {
        check(manifest(), settings, Placement(None), author, allow_loop).permission
    };
    let defaults = Some(InstallSettings::default());
    assert_eq!(run(defaults.clone(), "agent-a", false), Permission::Cleared);
    assert_eq!(run(defaults.clone(), "agent-a", true), Permission::Refused);
    assert_eq!(run(defaults.clone(), "agent-b", false), Permission::Refused);
    assert_eq!(run(None, "agent-a", false), Permission::Unavailable);
    let ask = InstallSettings {
        self_install: Some(InstallMode::Ask),
        ..Default::default()
    };
    assert_eq!(run(Some(ask), "agent-a", false), Permission::Refused);
    let mut web = manifest();
    web["net"] = json!({"fetch":[{"host":"example.com"}]});
    assert_eq!(
        check(web.clone(), defaults, Placement(None), "agent-a", false).permission,
        Permission::Refused
    );
    let allowed = InstallSettings {
        net_hosts: Some(vec!["example.com".into()]),
        ..Default::default()
    };
    assert_eq!(
        check(web, Some(allowed), Placement(None), "agent-a", false).permission,
        Permission::Cleared
    );
}

#[test]
fn changing_projects_in_the_same_workspace_invalidates_the_review() {
    let mut shared = manifest();
    shared["audience"] = json!({"kind":"workspace","id":"space"});
    let run = |project| {
        check(
            shared.clone(),
            Some(InstallSettings::default()),
            Placement(project),
            "agent-a",
            false,
        )
    };
    assert_eq!(run(None).permission, Permission::Unavailable);
    let before = run(Some("project-a"));
    let after = run(Some("project-b"));
    assert_eq!(before.permission, Permission::Cleared);
    assert_eq!(after.permission, Permission::Cleared);
    assert_ne!(before.facts_digest, after.facts_digest);
}
