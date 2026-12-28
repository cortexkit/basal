use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use basal_core::{
    Config, Durability, NoHooks, Runtime, Store, card_render,
    catalog_consumer::Root,
    ids::{code_hash, hex},
    packages::{PackageError, PackageReconciler},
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
use generate::{REPO_URL, VersionOverride, generate_from_worktree, root};

const MAIL_DESCRIPTION: &str = "Whether new mail arrived for the address you chose for this Fonso, without its sender, subject or text.";

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn mock_catalog() -> MockCatalog {
    let catalog = MockCatalog::new();
    catalog.set_flow_capable("prefrontal", true);
    catalog.set_flow_capable("magic-context", true);
    catalog.set_flow_capable("cerebellum", true);
    for (module, op, kind) in [
        ("cerebellum", "mail_address_new", OpKind::Query),
        ("magic-context", "events_get", OpKind::Query),
        ("magic-context", "docs_proposals.state", OpKind::Query),
        ("plexus", "events_get", OpKind::Query),
        ("plexus", "github_read", OpKind::Query),
        ("plexus", "github_watch", OpKind::Mutate),
        ("prefrontal", "board.read", OpKind::Query),
        ("prefrontal", "board.reports_check_in", OpKind::Query),
        ("prefrontal", "board.waits_on_me", OpKind::Query),
        ("prefrontal", "work.unsettled", OpKind::Query),
    ] {
        catalog.set_op(
            module,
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
    let repo = &["repo"][..];
    let ci = &["kind", "repo", "project", "pr", "branch", "conclusion"][..];
    for (event, versions, headers) in [
        ("github_pr_changed", &[1, 2][..], repo),
        ("github_issue_changed", &[1, 2], repo),
        ("github_release_published", &[1, 2], repo),
        ("github_pr_review_comment_created", &[1], repo),
        ("github_pr_review_submitted", &[1], repo),
        ("github_ci_job_failed", &[2], ci),
        ("github_ci_run_completed", &[2], ci),
    ] {
        for &version in versions {
            catalog.set_event(
                "plexus",
                event,
                version,
                EventDecl {
                    headers: headers.iter().map(|&name| name.to_owned()).collect(),
                    origin: EventOrigin::External,
                    body: EventBody::Resolved {
                        resolve_op: "events_get".into(),
                    },
                },
            );
        }
    }
    for event in ["memory_keeper_list", "docs_proposal"] {
        catalog.set_event(
            "magic-context",
            event,
            1,
            EventDecl {
                headers: ["agent", "event_key", "project_id"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                origin: EventOrigin::External,
                body: EventBody::Resolved {
                    resolve_op: "events_get".into(),
                },
            },
        );
    }
    catalog
}

#[test]
fn catalog_packages_match_basal_intake() {
    let scratch = Scratch(timestamp_scratch("catalog-packages", "intake"));
    let out = scratch.0.join("out");
    let again = scratch.0.join("again");
    let patched = scratch.0.join("patched");
    let root = root();
    let rev = "0123456789abcdef0123456789abcdef01234567";
    generate_from_worktree(&root, rev, &out, None).unwrap();
    generate_from_worktree(&root, rev, &again, None).unwrap();
    let patch = VersionOverride::parse("board-tidy=9.0.2").unwrap();
    generate_from_worktree(&root, rev, &patched, Some(patch)).unwrap();

    let rt = Runtime::new(
        Arc::new(Store::open(scratch.0.join("basal.db"), Durability::throwaway()).unwrap()),
        Arc::new(MockHost::new()),
        Arc::new(mock_catalog()),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();

    let packages = [
        ("remind-at", 8, "6.0.2", true, None),
        ("watch-file", 7, "5.1.0", true, None),
        ("watch-git", 8, "5.2.0", true, None),
        ("watch-github", 9, "7.0.2", true, None),
        (
            "review-findings",
            6,
            "2.1.0",
            true,
            Some("03417a0b9b7db579360d4ecbc1910de0e5e90fdb4a6a0b0233fa66b0e2e19e36"),
        ),
        (
            "github-repo-events",
            9,
            "5.3.0",
            true,
            Some("bcf0e9406d143b691dbabc78734424e8d2b1bbe907ba1ab127914b304ddcce06"),
        ),
        (
            "github-ci-watch",
            6,
            "3.1.0",
            true,
            Some("0b5c4dd279c03bd6ee5163c6b16b76b5c5731ae8603210d71cc87f14b23c757a"),
        ),
        ("board-tidy", 13, "9.0.4", false, None),
        (
            "daily-check-in",
            5,
            "2.1.0",
            true,
            Some("2dff781a901488d237062cbd87f8c20cfaa9c8a06b3ed89d46b938d818e1895f"),
        ),
        ("mail-address", 1, "1.0.0", false, None),
    ];
    assert_eq!(fs::read_dir(&out).unwrap().count(), packages.len());
    for (flow_name, version, catalog_version, is_template, ongoing_hash) in packages {
        let dir = format!("flow-{flow_name}");
        let package = out.join(&dir);
        let source = root.join("templates").join(flow_name);
        assert_eq!(fs::read_dir(&package).unwrap().count(), 3, "{flow_name}");
        let read = |file| {
            let bytes = fs::read_to_string(package.join(file)).unwrap();
            assert_eq!(
                bytes,
                fs::read_to_string(again.join(&dir).join(file)).unwrap(),
                "{flow_name}/{file} is not reproducible"
            );
            bytes
        };
        let script = read("flow.js");
        let manifest = read("flow.json");
        let mut ck: Value = serde_json::from_str(&read("ck.json")).unwrap();
        let flow: Value = serde_json::from_str(&manifest).unwrap();
        let mut original: Value =
            serde_json::from_slice(&fs::read(source.join("manifest.json")).unwrap()).unwrap();

        let name = format!("@cortexkit/{dir}");
        let id = map_name(&name).unwrap();
        assert_eq!(flow["version"], version, "{flow_name}");
        assert_eq!(ck["version"], catalog_version, "{flow_name}");
        let semver = if flow_name == "board-tidy" {
            "9.0.2".to_owned()
        } else {
            catalog_version.to_owned()
        };
        ck["version"] = json!(semver);
        let patched = patched.join(&dir);
        assert_eq!(
            serde_json::from_str::<Value>(&fs::read_to_string(patched.join("ck.json")).unwrap())
                .unwrap(),
            ck,
            "only board-tidy's catalog version may change: {flow_name}"
        );
        assert_eq!(
            fs::read(patched.join("flow.js")).unwrap(),
            script.as_bytes()
        );
        assert_eq!(
            fs::read(patched.join("flow.json")).unwrap(),
            manifest.as_bytes()
        );
        assert_eq!(script.as_bytes(), fs::read(source.join("flow.js")).unwrap());
        original["id"] = json!(id);
        assert_eq!(
            flow, original,
            "only the manifest id may change: {flow_name}"
        );
        if is_template {
            assert!(flow["params"].is_object(), "{flow_name} lost its params");
            assert_eq!(
                flow["template"]["max_lifetime"] == "until_stopped",
                ongoing_hash.is_some(),
                "{flow_name}"
            );
        } else {
            assert!(flow.get("params").is_none(), "{flow_name} has params");
            assert!(flow.get("template").is_none(), "{flow_name} is a template");
        }

        assert_eq!(ck.as_object().unwrap().len(), 11);
        assert_eq!(ck["schema"], "ck-package/v1");
        assert_eq!(ck["name"], name);
        assert_eq!(ck["kind"], "flow");
        assert_eq!(ck["title"], original["title"]);
        assert_eq!(ck["license"], "MIT");
        assert_eq!(
            ck["source"],
            format!("{REPO_URL}/tree/{rev}/templates/{flow_name}")
        );
        let summary = ck["summary"].as_str().unwrap();
        assert!(!summary.is_empty());
        assert!(
            original["explanation"]
                .as_str()
                .unwrap()
                .starts_with(summary)
        );
        let capabilities = if flow_name == "mail-address" {
            assert_eq!(ck["name"], "@cortexkit/flow-mail-address");
            json!(["cap/mail.address@1"])
        } else if matches!(flow_name, "watch-file" | "watch-git") {
            json!(["cap/basal.projects@1"])
        } else if ongoing_hash.is_some() {
            json!(["cap/basal.ongoing@1"])
        } else {
            json!([])
        };
        assert_eq!(
            ck["requires"],
            json!({"capabilities": capabilities, "packages": {}}),
            "{flow_name}"
        );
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
        if let Some(hash) = ongoing_hash {
            assert_eq!(hex(&review.code_hash), hash, "{flow_name}");
        }
        if !is_template {
            assert!(review.previous.is_none());
            assert!(review.update.is_none());
            let root = prepared.root();
            let section = card_render::catalog_install_section(
                card_render::Version {
                    manifest_json: &root.manifest,
                    script: &root.script,
                },
                card_render::History::default(),
                &[],
            )
            .unwrap();
            assert!(
                section.lines().any(|line| {
                    line == "Runs as: nothing runs until you turn it on for a Fonso"
                }),
                "{id} v{version} did not review as a per-Fonso flow: {section}"
            );
            if flow_name == "mail-address" {
                let catalog = [json!({
                    "module_id": "cerebellum",
                    "display_name": "Browser and Computer Use",
                    "capabilities": {"provides": ["cap-mail-address/v1"]},
                    "roles": [{"role": "tool_provider", "tools": [{
                        "name": "mail_address_new",
                        "execution_mode": "pure",
                        "description": MAIL_DESCRIPTION
                    }]}]
                })];
                let view = card_render::catalog_install_flow_view_v2(
                    card_render::Version {
                        manifest_json: &root.manifest,
                        script: &root.script,
                    },
                    ck["body"]["script"].as_str().unwrap(),
                    &catalog,
                )
                .unwrap();
                assert_eq!(
                    view["can_read"],
                    json!([format!("Browser and Computer Use: {MAIL_DESCRIPTION}")])
                );
            }
        }
        println!("{id} {version} {}", hex(&review.code_hash));
    }
}

fn copy_package_inputs(checkout: &Path) {
    let page = "script/README.catalog-packages.md";
    fs::create_dir_all(checkout.join("script")).unwrap();
    fs::copy(root().join(page), checkout.join(page)).unwrap();
    for flow in fs::read_dir(root().join("templates")).unwrap() {
        let flow = flow.unwrap();
        if !flow.path().is_dir() {
            continue;
        }
        let copy = checkout.join("templates").join(flow.file_name());
        fs::create_dir_all(&copy).unwrap();
        for file in ["manifest.json", "flow.js"] {
            fs::copy(flow.path().join(file), copy.join(file)).unwrap();
        }
    }
}

/// Refuse to guess a Catalog version: a guess could fall outside the package
/// version ranges declared by personas that install the flow.
#[test]
fn a_flow_version_without_a_catalog_version_makes_no_package() {
    let scratch = Scratch(timestamp_scratch("catalog-packages", "unnamed"));
    let (checkout, out) = (scratch.0.join("checkout"), scratch.0.join("out"));
    copy_package_inputs(&checkout);
    let page = "script/README.catalog-packages.md";
    let reminder = checkout.join("templates/remind-at/manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&reminder).unwrap()).unwrap();
    let next = manifest["version"].as_u64().unwrap() + 1;
    manifest["version"] = json!(next);
    fs::write(&reminder, manifest.to_string()).unwrap();

    let generate = |version| generate_from_worktree(&checkout, "0123", &out, version);
    let tried = VersionOverride::parse("board-tidy=9.0.9").unwrap();
    for version in [None, Some(tried)] {
        assert_eq!(
            generate(version).unwrap_err().to_string(),
            format!(
                "remind-at: no Catalog version is written down for flow version {next}. Write it into the table of {page} and commit that page."
            )
        );
        assert!(!out.exists());
    }

    // Once the page names it, the packages are made with that number.
    let text = fs::read_to_string(checkout.join(page)).unwrap();
    let row = format!("| `cortexkit--flow-remind-at` | {next} | 6.0.77 | `hash` |\n");
    fs::write(checkout.join(page), text + &row).unwrap();
    generate(None).unwrap();
    let ck = fs::read(out.join("flow-remind-at/ck.json")).unwrap();
    let ck: Value = serde_json::from_slice(&ck).unwrap();
    assert_eq!(ck["version"], "6.0.77");
}

#[test]
fn ongoing_manifest_adds_to_the_existing_package_capabilities() {
    let scratch = Scratch(timestamp_scratch(
        "catalog-packages",
        "combined-capabilities",
    ));
    let (checkout, out) = (scratch.0.join("checkout"), scratch.0.join("out"));
    copy_package_inputs(&checkout);
    let file = checkout.join("templates/watch-file/manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    manifest["template"]["max_lifetime"] = json!("until_stopped");
    fs::write(file, manifest.to_string()).unwrap();

    generate_from_worktree(&checkout, "0123", &out, None).unwrap();
    let ck: Value =
        serde_json::from_slice(&fs::read(out.join("flow-watch-file/ck.json")).unwrap()).unwrap();
    assert_eq!(
        ck["requires"]["capabilities"],
        json!(["cap/basal.projects@1", "cap/basal.ongoing@1"])
    );
}

#[test]
fn memory_keeper_list_package_matches_basal_catalog_intake() {
    let scratch = Scratch(timestamp_scratch("catalog-packages", "memory-keeper-list"));
    let rt = Runtime::new(
        Arc::new(Store::open(scratch.0.join("basal.db"), Durability::throwaway()).unwrap()),
        Arc::new(MockHost::new()),
        Arc::new(mock_catalog()),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();

    let item_id = "@cortexkit/flow-memory-keeper-list";
    let package = map_name(item_id).unwrap();
    let version = 5;
    let script = include_str!("../../../packages/flow-memory-keeper-list/flow.js").to_owned();
    let manifest =
        include_str!("../../../packages/flow-memory-keeper-list/manifest.json").to_owned();
    let expected_hash = code_hash(&script, &manifest);
    let prepared = rt
        .prepare_catalog_root(Root {
            item_id: item_id.into(),
            catalog_semver: "2.1.0".into(),
            package: package.clone(),
            version,
            incarnation: String::new(),
            archive_sha256: String::new(),
            script,
            manifest,
        })
        .unwrap_or_else(|error| panic!("{package} v{version} failed catalog intake: {error:?}"));
    let review = rt.review_catalog_root(&prepared).unwrap();
    assert_eq!(review.code_hash, expected_hash);
    assert_eq!(
        hex(&review.code_hash),
        "d9ed8352801d6c9f11538edaffd9309662ff6adff3a79f4549adcb0616ccba23"
    );
    assert!(review.previous.is_none());
    assert!(review.update.is_none());

    let root = prepared.root();
    let section = card_render::catalog_install_section(
        card_render::Version {
            manifest_json: &root.manifest,
            script: &root.script,
        },
        card_render::History::default(),
        &[],
    )
    .unwrap();
    assert!(
        section
            .lines()
            .any(|line| { line == "Runs as: nothing runs until you turn it on for a Fonso" }),
        "{package} v{version} did not review as a per-Fonso flow: {section}"
    );
    println!("{package} {version} {}", hex(&review.code_hash));
}

/// Every shipped flow that a persona can switch on runs without a card of its
/// own once the person has approved the installation. The others are templates
/// that a Fonso starts with its own settings.
#[test]
fn an_installation_covers_every_shipped_flow_that_a_persona_can_switch_on() {
    const AGENT: &str = "agent_0123456789abcdef";
    let scratch = Scratch(timestamp_scratch("catalog-packages", "covered"));
    let catalog = mock_catalog();
    catalog.add_agent(AGENT);
    let rt = Runtime::new(
        Arc::new(Store::open(scratch.0.join("basal.db"), Durability::throwaway()).unwrap()),
        Arc::new(MockHost::new()),
        Arc::new(catalog),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();

    let mut covered = Vec::new();
    let mut roots = Vec::new();
    for folder in ["templates", "packages"] {
        for entry in fs::read_dir(root().join(folder)).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            // Service Connections registers its bot's flow itself.
            if !entry.file_type().unwrap().is_dir() || name == "github-bot" {
                continue;
            }
            let read = |file| fs::read_to_string(entry.path().join(file)).unwrap();
            let mut manifest: Value = serde_json::from_str(&read("manifest.json")).unwrap();
            let item_id = format!("@cortexkit/flow-{}", name.trim_start_matches("flow-"));
            // The template and the package for proposals share one published name.
            let item_id = if name == "docs-proposals" {
                format!("{item_id}-template")
            } else {
                item_id
            };
            let package = map_name(&item_id).unwrap();
            manifest["id"] = json!(package);
            let version = u32::try_from(manifest["version"].as_u64().unwrap()).unwrap();
            let settings = manifest["params"].as_object();
            covered.push((
                package.clone(),
                settings.is_none_or(|settings| {
                    settings
                        .values()
                        .all(|setting| setting.get("default").is_some())
                }),
            ));
            roots.push(
                rt.prepare_catalog_root(Root {
                    item_id,
                    catalog_semver: format!("{version}.0.0"),
                    package: package.clone(),
                    version,
                    incarnation: package,
                    archive_sha256: "00".repeat(32),
                    script: read("flow.js"),
                    manifest: manifest.to_string(),
                })
                .unwrap_or_else(|error| panic!("{name} failed catalog intake: {error:?}")),
            );
        }
    }
    rt.commit_catalog_generation(
        rt.catalog_progress().unwrap().committed,
        "shipped",
        &roots,
        &[],
    )
    .unwrap();

    for (package, switchable) in &covered {
        let ensured = rt.ensure_catalog_instance(
            PackageReconciler::Core,
            package,
            AGENT,
            1,
            Default::default(),
        );
        if *switchable {
            let ensured = ensured.unwrap_or_else(|error| panic!("{package}: {error:?}"));
            assert_eq!(ensured["state"], "ensured", "{package}");
            assert_eq!(
                ensured["approval"],
                json!({"kind":"catalog_install"}),
                "{package}"
            );
        } else {
            assert!(
                matches!(
                    ensured,
                    Err(PackageError::Refused {
                        code: "package_has_params",
                        ..
                    })
                ),
                "{package}: {ensured:?}"
            );
        }
    }
    let switchable = covered.iter().filter(|(_, switchable)| *switchable).count();
    assert_eq!((covered.len(), switchable), (13, 5));
}
