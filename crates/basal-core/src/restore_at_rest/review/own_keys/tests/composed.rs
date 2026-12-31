use std::path::Path;

use basal_host::{
    MockCatalog,
    install_settings::{InstallSettings, WorkspaceAuthority, WorkspaceCheck},
    mock::MockHost,
    project_folders::ProjectFolders,
};

use super::*;
use crate::{
    Clock, Config, Durability, NoHooks, Runtime,
    install::Actor,
    restore_at_rest::{
        FinishDecision, FinishOutcome, Inputs, ReleaseChoice, finish,
        review::composition::tests::confirm_copied_catalog,
    },
    templates,
};

struct NoWorkspace;

impl WorkspaceAuthority for NoWorkspace {
    fn verify(&self, _: &str, _: &str) -> WorkspaceCheck {
        panic!("the review has no workspace rules")
    }
}

const WATCH: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../templates/watch-file/manifest.json"
));

fn catalog_payload(tx: &Transaction<'_>, package: &str, text: &str) -> Result<()> {
    let hash = ids::code_hash(SCRIPT, text);
    tx.execute(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
              state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
         VALUES (?1,2,'item-' || ?1,'inc',?2,?3,?4,1,'[]',0,1,'1.0.0',?5)",
        params![package, hash.as_slice(), SCRIPT, text, "ab".repeat(32)],
    )?;
    Ok(())
}

fn seed_watch(tx: &Transaction<'_>, project: &Path) -> Result<String> {
    let mut watch: Value = serde_json::from_str(WATCH).unwrap();
    watch["version"] = json!(2);
    let text = watch.to_string();
    let manifest = Manifest::parse_stored(&text).unwrap();
    let projects = ProjectFolders::from_registered(&[project.to_str().unwrap().into()]).unwrap();
    let values = templates::validate_values_in(
        &manifest,
        &json!({"path":project.join("later.txt"),
            "every":"5m", "condition":"exists", "text":"", "note":"Ready"}),
        INPUTS.read_at_ms,
        &projects,
    )
    .unwrap();
    let guards =
        serde_json::to_string(&templates::grant_guards(&manifest, &values, &projects)).unwrap();
    let flow = templates::instance_id(&manifest.id, "agent-a", &values);
    add_flow(tx, &flow, "template", None, false);
    tx.execute(
        "UPDATE flows SET package=?2,params=NULL WHERE flow_id=?1",
        params![flow, manifest.id],
    )?;
    tx.execute(
        "UPDATE template_instances SET params=?2,grant_guards=?3 WHERE flow_id=?1",
        params![flow, templates::canonical_params(&values), guards],
    )?;
    tx.execute("INSERT INTO instance_install_ids VALUES (?1,2,?1)", [&flow])?;
    catalog_payload(tx, &manifest.id, &text)?;
    Ok(flow)
}

fn seed_other(tx: &Transaction<'_>, flow: &str, kind: Kind, text: &str) -> Result<()> {
    let fixture_kind = match kind {
        Kind::Ordinary => "own",
        Kind::Packaged => "packaged",
        Kind::CatalogTemplate => "template",
        Kind::CatalogCopy => "catalog",
    };
    add_flow(tx, flow, fixture_kind, None, false);
    match kind {
        Kind::Ordinary => own_payload(tx, flow, SCRIPT, text)?,
        Kind::Packaged => {
            let hash = ids::code_hash(SCRIPT, text);
            tx.execute(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES (?1,2,?2,?3,?4,1)",
                params![flow, SCRIPT, text, hash.as_slice()],
            )?;
            tx.execute(
                "INSERT INTO package_approvals(package,version,code_hash,state,install_id)
                 VALUES (?1,2,?2,'approved','package-' || ?1)",
                params![flow, hash.as_slice()],
            )?;
            tx.execute("INSERT INTO instance_install_ids VALUES (?1,2,?1)", [flow])?;
        }
        Kind::CatalogTemplate => {
            catalog_payload(tx, flow, text)?;
            tx.execute("INSERT INTO instance_install_ids VALUES (?1,2,?1)", [flow])?;
        }
        Kind::CatalogCopy => {
            catalog_payload(tx, flow, text)?;
            tx.execute(
                "UPDATE catalog_copies SET serving_install_id=?1,approved_via='catalog_install' WHERE flow_id=?1",
                [flow],
            )?;
        }
    }
    Ok(())
}

const NON_ORDINARY: [(&str, Kind, bool); 5] = [
    ("package-keyless", Kind::Packaged, false),
    ("package-keyed", Kind::Packaged, true),
    ("copy-keyless", Kind::CatalogCopy, false),
    ("copy-keyed", Kind::CatalogCopy, true),
    ("template-keyed", Kind::CatalogTemplate, true),
];
const UNREADABLE: [(&str, Kind); 4] = [
    ("invalid-ordinary", Kind::Ordinary),
    ("invalid-package", Kind::Packaged),
    ("invalid-copy", Kind::CatalogCopy),
    ("invalid-template", Kind::CatalogTemplate),
];

fn open(fixture: &Fixture) -> Arc<Store> {
    let store =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    Arc::new(store)
}

fn config() -> Config {
    Config {
        clock: Clock::manual(INPUTS.read_at_ms),
        ..Config::default()
    }
}

#[test]
fn composed_checks_cover_each_kind_for_both_restore_locations() {
    use Permission::{Cleared, Refused, Unavailable, Unreadable};

    for own in [true, false] {
        let inputs = Inputs {
            this_computer: own,
            ..INPUTS
        };
        let mut fixture = Fixture::new("mixed-checks");
        let project = fixture.root().join("project");
        std::fs::create_dir(&project).unwrap();
        let watch = fixture
            .store()
            .write(|tx| {
                save(tx, "ordinary-keyless", &[], None)?;
                save(tx, "ordinary-keyed", &["key"], Some(json!([grant("key")])))?;
                tx.execute("UPDATE installs SET author='agent-a'", [])?;
                for (flow, kind, keyed) in NON_ORDINARY {
                    let keys: &[&str] = if keyed { &["key"] } else { &[] };
                    let mut text = manifest(flow, keys);
                    if kind == Kind::CatalogTemplate {
                        text["params"] = json!({});
                        text["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
                    }
                    seed_other(tx, flow, kind, &text.to_string())?;
                }
                if own {
                    for (flow, kind) in UNREADABLE {
                        let text = if kind == Kind::CatalogTemplate {
                            r#"{"params":{}}"#
                        } else {
                            "{}"
                        };
                        seed_other(tx, flow, kind, text)?;
                    }
                }
                seed_watch(tx, &project)
            })
            .unwrap();
        prepare(fixture.store(), inputs).unwrap();
        drop(fixture.take_reopened());

        let store = open(&fixture);
        confirm_copied_catalog(&store);
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_agent("agent-a");
        catalog.set_project_folders(&[&project]);
        let runtime = Runtime::new_held(
            store.clone(),
            Arc::new(MockHost::new()),
            catalog.clone(),
            Arc::new(NoHooks),
            config(),
        )
        .unwrap();
        let snapshot = read_store(&store).unwrap().unwrap();
        let vault = Vault::new(own.then(|| {
            script(
                "ordinary-keyed",
                &["key"],
                Ok(json!({"items":[item("key", "ended", RECORD)]})),
            )
        }));
        let deadline = deadline();
        let batch = snapshot
            .restoration_checks(
                &runtime,
                &vault,
                Some(&InstallSettings::default()),
                &NoWorkspace,
                deadline,
                &OwnKeyCache::default(),
            )
            .unwrap();
        let expected = [
            ("ordinary-keyless", Kind::Ordinary, Cleared),
            ("ordinary-keyed", Kind::Ordinary, Refused),
            (&watch, Kind::CatalogTemplate, Cleared),
            (
                "template-keyed",
                Kind::CatalogTemplate,
                if own { Unavailable } else { Refused },
            ),
            (
                "package-keyless",
                Kind::Packaged,
                if own { Cleared } else { Unavailable },
            ),
            ("package-keyed", Kind::Packaged, Unavailable),
            (
                "copy-keyless",
                Kind::CatalogCopy,
                if own { Cleared } else { Unavailable },
            ),
            ("copy-keyed", Kind::CatalogCopy, Unavailable),
        ];
        let expected: BTreeMap<_, _> = expected
            .into_iter()
            .map(|(flow, kind, permission)| (flow, (kind, permission)))
            .chain(
                UNREADABLE
                    .into_iter()
                    .filter(|_| own)
                    .map(|(flow, kind)| (flow, (kind, Unreadable))),
            )
            .collect();
        assert_eq!(batch.len(), expected.len());
        assert_eq!(snapshot.held_count(), expected.len());
        let mut batch: BTreeMap<_, _> = batch.into_iter().collect();
        let findings = snapshot.gather(&vault, deadline, |row| {
            assert!(row.locally_eligible, "{}", row.flow_id);
            let (kind, permission) = expected[row.flow_id];
            assert_eq!(row.kind, kind, "{}", row.flow_id);
            let check = batch.remove(&row.digest).unwrap();
            assert_eq!(check.permission, permission, "{}", row.flow_id);
            let replacement = if own {
                Replacement::NotRequired
            } else {
                match permission {
                    Cleared => Replacement::Cleared,
                    Refused => Replacement::Refused,
                    Unavailable | Unreadable => Replacement::Unavailable,
                }
            };
            assert_eq!(check.replacement, replacement, "{}", row.flow_id);
            assert!(!check.key_confirmed);
            check
        });
        assert!(batch.is_empty());
        vault.assert_finished(usize::from(own));
        assert_eq!(catalog.project_folder_reads(), usize::from(!own));

        let Join::Review(review) = snapshot.join(&findings).unwrap() else {
            panic!("expected a review")
        };
        for (flow, (kind, permission)) in expected {
            let row = review.row(flow).unwrap();
            assert_eq!(row["would_resume"], permission == Cleared, "{flow}");
            match permission {
                Cleared => assert!(row.get("causes").is_none(), "{flow}"),
                Refused => assert_eq!(
                    row["causes"][0]["code"], "restore_permission_needed",
                    "{flow}"
                ),
                Unavailable | Unreadable => {
                    let code = match kind {
                        Kind::CatalogCopy if !own => "restore_kind_stays_off",
                        Kind::Packaged if !own => "restore_package_approval_required",
                        _ => "restore_not_verified",
                    };
                    assert_eq!(row["causes"][0]["code"], code, "{flow}")
                }
            }
        }
        if own {
            release_and_resume(&fixture, runtime, store, &review, &findings);
        }
    }
}

fn release_and_resume(
    fixture: &Fixture,
    runtime: Runtime,
    store: Arc<Store>,
    review: &Review,
    findings: &[super::super::super::Finding],
) {
    assert!(matches!(
        finish(
            &store,
            INPUTS.run_id,
            FinishDecision::Reviewed {
                choice: ReleaseChoice::SwitchBackOn,
                review_id: review.review_id(),
                findings,
            }
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    drop(runtime);
    drop(store);
    let runtime = Runtime::new(
        open(fixture),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        config(),
    )
    .unwrap();
    for (flow, _, _) in NON_ORDINARY.into_iter().filter(|(_, _, keyed)| *keyed) {
        assert!(!runtime.flow(flow).unwrap().unwrap().enabled, "{flow}");
        assert!(
            runtime.restored_resume_target(flow).unwrap().is_none(),
            "{flow}"
        );
        assert!(
            runtime
                .enable_flow_as(flow, &Actor::Operator("operator".into()))
                .unwrap(),
            "{flow}"
        );
    }
}
