use std::{fs, io, path::PathBuf, sync::Arc};

use basal_core::{
    Config, Durability, NoHooks, Runtime, Store,
    catalog_consumer::Root,
    ids::{code_hash, hex},
    test_support::timestamp_scratch,
};
use basal_host::{
    EventBody, EventDecl, EventOrigin, MockCatalog, OpDecl, OpKind,
    catalog_consumer::{map_name, sha256},
    mock::MockHost,
};
use serde_json::{Value, json};

#[path = "../examples/catalog-packages/generate.rs"]
mod generate;
use generate::{REPO_URL, generate, revision, root};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct WorkRoot(Option<PathBuf>);

impl WorkRoot {
    fn new() -> Self {
        // Intake requires the watch templates' declared path and repo root to exist.
        let path = basal_host::builtins::expand_home("~/Work").unwrap();
        match fs::create_dir(&path) {
            Ok(()) => Self(Some(path)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Self(None),
            Err(error) => panic!("create {}: {error}", path.display()),
        }
    }
}

impl Drop for WorkRoot {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            // Never remove any files another process placed in the directory.
            let _ = fs::remove_dir(path);
        }
    }
}

fn plexus_catalog() -> MockCatalog {
    let catalog = MockCatalog::new();
    for (op, kind) in [
        ("events_get", OpKind::Query),
        ("github_read", OpKind::Query),
        ("github_watch", OpKind::Mutate),
    ] {
        catalog.set_op(
            "plexus",
            op,
            OpDecl {
                kind: Some(kind),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    // github_watch is a mutation on a trigger module. Intake needs Plexus's
    // declaration that the call itself does not emit events.
    let github_watch = include_str!(
        "../../../test-vectors/plexus-github-watch-v1/catalog/github_watch.entry.json"
    );
    catalog.set_tool_contract(
        "plexus",
        "github_watch",
        serde_json::from_str(github_watch).unwrap(),
    );
    for (event, versions) in [
        ("github_pr_changed", &[1, 2][..]),
        ("github_issue_changed", &[1, 2]),
        ("github_release_published", &[1, 2]),
        ("github_pr_review_comment_created", &[1]),
        ("github_pr_review_submitted", &[1]),
    ] {
        for &version in versions {
            catalog.set_event(
                "plexus",
                event,
                version,
                EventDecl {
                    headers: vec!["repo".into()],
                    origin: EventOrigin::External,
                    body: EventBody::Resolved {
                        resolve_op: "events_get".into(),
                    },
                },
            );
        }
    }
    catalog
}

#[test]
fn catalog_packages_match_basal_intake() {
    let scratch = Scratch(timestamp_scratch("catalog-packages", "intake"));
    let _work_root = WorkRoot::new();
    let out = scratch.0.join("out");
    let again = scratch.0.join("again");
    let root = root();
    let rev = revision(&root).unwrap();
    generate(&root, &rev, &out).unwrap();
    generate(&root, &rev, &again).unwrap();

    let rt = Runtime::new(
        Arc::new(Store::open(scratch.0.join("basal.db"), Durability::throwaway()).unwrap()),
        Arc::new(MockHost::new()),
        Arc::new(plexus_catalog()),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();

    let templates = [
        "remind-at",
        "watch-file",
        "watch-git",
        "watch-github",
        "review-findings",
        "github-repo-events",
    ];
    assert_eq!(fs::read_dir(&out).unwrap().count(), templates.len());
    for template in templates {
        let dir = format!("flow-{template}");
        let package = out.join(&dir);
        let source = root.join("templates").join(template);
        assert_eq!(fs::read_dir(&package).unwrap().count(), 3, "{template}");
        let read = |file| {
            let bytes = fs::read_to_string(package.join(file)).unwrap();
            assert_eq!(
                bytes,
                fs::read_to_string(again.join(&dir).join(file)).unwrap(),
                "{template}/{file} is not reproducible"
            );
            bytes
        };
        let script = read("flow.js");
        let manifest = read("flow.json");
        let ck: Value = serde_json::from_str(&read("ck.json")).unwrap();
        let flow: Value = serde_json::from_str(&manifest).unwrap();
        let mut original: Value =
            serde_json::from_slice(&fs::read(source.join("manifest.json")).unwrap()).unwrap();

        let name = format!("@cortexkit/flow-{template}");
        let id = map_name(&name).unwrap();
        let version = u32::try_from(original["version"].as_u64().unwrap()).unwrap();
        let semver = format!("{version}.0.0");
        assert_eq!(script.as_bytes(), fs::read(source.join("flow.js")).unwrap());
        original["id"] = json!(id);
        assert_eq!(
            flow, original,
            "only the manifest id may change: {template}"
        );
        assert!(flow["params"].is_object(), "{template} lost its params");

        assert_eq!(ck.as_object().unwrap().len(), 10);
        assert_eq!(ck["schema"], "ck-package/v1");
        assert_eq!(ck["name"], name);
        assert_eq!(ck["version"], semver);
        assert_eq!(ck["kind"], "flow");
        assert_eq!(ck["license"], "MIT");
        assert_eq!(
            ck["source"],
            format!("{REPO_URL}/tree/{rev}/templates/{template}")
        );
        let summary = ck["summary"].as_str().unwrap();
        assert!(!summary.is_empty());
        assert!(
            original["explanation"]
                .as_str()
                .unwrap()
                .starts_with(summary)
        );
        assert_eq!(ck["requires"], json!({"capabilities": [], "packages": {}}));
        assert_eq!(
            ck["body"],
            json!({"manifest": "flow.json", "script": "flow.js"})
        );
        assert_eq!(
            ck["files"],
            json!([
                {"path": "flow.js", "sha256": sha256(&script), "bytes": script.len()},
                {"path": "flow.json", "sha256": sha256(&manifest), "bytes": manifest.len()},
            ])
        );

        let expected_hash = code_hash(&script, &manifest);
        let prepared = rt
            .prepare_catalog_root(Root {
                item_id: name,
                catalog_semver: semver,
                package: id.clone(),
                version,
                incarnation: String::new(),
                archive_sha256: String::new(),
                script,
                manifest,
            })
            .unwrap_or_else(|err| panic!("{id} v{version} failed catalog intake: {err:?}"));
        let review = rt.review_catalog_root(&prepared).unwrap();
        assert_eq!(review.code_hash, expected_hash);
        println!("{id} {version} {}", hex(&review.code_hash));
    }
}
