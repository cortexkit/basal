use super::*;
use crate::restore_at_rest::{
    interrupted::tests::Fixture,
    prepare,
    review::{candidates::tests::INPUTS, composition::tests::confirm_copied_catalog, read_store},
    stopped::tests::add_flow,
};
use basal_host::catalog::MockCatalog;
use rusqlite::params;
use serde_json::json;
use std::{path::Path, time::Duration};

const FILE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../templates/watch-file/manifest.json"
));

fn watch() -> (Fixture, std::path::PathBuf) {
    let f = Fixture::new("saved-file-watch");
    let project = f.root().join("project");
    std::fs::create_dir(&project).unwrap();
    let manifest = Manifest::parse_stored(FILE).unwrap();
    let projects = ProjectFolders::from_registered(&[project.to_str().unwrap().into()]).unwrap();
    let values = templates::validate_values_in(
        &manifest,
        &json!({"path":project.join("later.txt"),
        "every":"5m", "condition":"exists", "text":"", "note":"Ready"}),
        0,
        &projects,
    )
    .unwrap();
    let guards =
        serde_json::to_string(&templates::grant_guards(&manifest, &values, &projects)).unwrap();
    let id = templates::instance_id(&manifest.id, "agent-a", &values);
    let hash = crate::ids::code_hash("return 1;", FILE);
    f.store().write(|tx| {
        add_flow(tx, &id, "template", None, false);
        tx.execute("UPDATE flows SET package=?1,approved_version=?2,params=NULL", params![manifest.id,manifest.version])?;
        tx.execute("UPDATE template_instances SET current_version=?1,params=?2,grant_guards=?3",params![manifest.version,templates::canonical_params(&values),guards])?;
        tx.execute("INSERT INTO instance_install_ids VALUES (?1,?2,'instance')", params![id,manifest.version])?;
        tx.execute("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
            VALUES (?1,?2,'catalog-item','inc',?3,'return 1;',?4,1,'[]',0,1,'1.0.0',?5)", params![manifest.id,manifest.version,hash.as_slice(),FILE,"ab".repeat(32)])?;
        Ok(())
    }).unwrap();
    f.store()
        .set_clock(crate::clock::Clock::manual(INPUTS.read_at_ms));
    prepare(f.store(), INPUTS).unwrap();
    (f, project)
}

fn registry(paths: Option<&[&Path]>) -> (Arc<MockCatalog>, Arc<Folders>) {
    let catalog = Arc::new(MockCatalog::standard());
    if let Some(paths) = paths {
        catalog.set_project_folders(paths);
    }
    let folders = Arc::new(Folders {
        catalog: catalog.clone(),
        projects: OnceLock::new(),
    });
    (catalog, folders)
}

fn result(f: &Fixture, folders: &Arc<Folders>) -> Checks {
    let snapshot = read_store(f.store()).unwrap().unwrap();
    let row = &snapshot.candidates.rows[0];
    assert_eq!(row.kind, Kind::CatalogTemplate);
    check(
        row,
        folders,
        snapshot.effective_cutoff(),
        Instant::now() + Duration::from_secs(30),
    )
}

#[test]
fn a_new_project_around_the_path_cannot_replace_the_recorded_project() {
    let (f, project) = watch();
    let (catalog, folders) = registry(Some(&[&project]));
    assert_eq!(result(&f, &folders).replacement, Replacement::Unavailable);
    assert_eq!(catalog.project_folder_reads(), 0);
    confirm_copied_catalog(f.store());
    let before = result(&f, &folders);
    assert_eq!(before.replacement, Replacement::Cleared);
    std::fs::write(project.join("later.txt"), b"ready").unwrap();
    assert_eq!(result(&f, &folders).replacement, Replacement::Cleared);
    assert_eq!(catalog.project_folder_reads(), 1);
    let (_, added) = registry(Some(&[f.root(), &project]));
    let after = result(&f, &added);
    assert_eq!(after.replacement, Replacement::Cleared);
    assert_eq!(before.facts_digest, after.facts_digest);
    let (_, moved) = registry(Some(&[f.root()]));
    assert_eq!(result(&f, &moved).replacement, Replacement::FolderNeeded);
    let (_, unavailable) = registry(None);
    assert_eq!(
        result(&f, &unavailable).replacement,
        Replacement::Unavailable
    );
}

#[test]
fn a_missing_guard_or_rewritten_binding_cannot_clear_a_watch() {
    let (f, project) = watch();
    confirm_copied_catalog(f.store());
    let (_, folders) = registry(Some(&[&project]));
    assert_eq!(result(&f, &folders).replacement, Replacement::Cleared);
    for sql in [
        "UPDATE template_instances SET grant_guards='[]'",
        "UPDATE template_instances SET params=json_set(params,'$.note','Changed')",
    ] {
        let original = f
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT params,grant_guards FROM template_instances",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )?)
            })
            .unwrap();
        f.store().write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
        assert_eq!(result(&f, &folders).replacement, Replacement::Refused);
        f.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE template_instances SET params=?1,grant_guards=?2",
                    original,
                )?;
                Ok(())
            })
            .unwrap();
    }
}
