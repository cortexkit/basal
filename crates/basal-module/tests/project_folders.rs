//! Path and repo parameters bound to the projects registered on this computer:
//! what creation accepts and records, and what each run still allows.
mod common;

use std::path::Path;

use basal_core::RunState;
use basal_host::transport::WireError;
use basal_module::caller::Caller;
use basal_proto::JsonText;
use common::{Fixture, Options, agent, canonical, events_manifest, fixture};
use serde_json::{Value, json};

const OWNER: &str = "agent_47120287c700722b";
const MINUTE: i64 = 60_000;
/// Reports what the run could see of its path instead of failing on a refusal.
const LOOK: &str = "try { const stat = await fs.stat(params.path); if (!stat.exists) return { missing: true }; return { text: (await fs.read(params.path)).text }; } catch (e) { return { code: e.data.code, message: e.data.message }; }";

fn setup(tag: &str, under: Value, script: &str) -> Fixture {
    let f = fixture(tag, Options::with_worker());
    f.catalog.add_named_agent(OWNER, "Owner");
    let mut m = events_manifest("watch");
    m["sinks"][0]["agent"] = json!("$self");
    m["params"] = json!({"path":{"type":"path","under":under,"title":"File"}});
    m["fs"] = json!({"read":["$params.path"]});
    m["template"] = json!({"max_per_agent":9,"max_lifetime":"1d"});
    common::register_approved_package(&f, script, &m);
    f
}

fn create(f: &Fixture, path: &Path) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &agent(OWNER),
        "flow.instantiate",
        json!({"template":"watch","version":1,"params":{"path":path},"expires_in":"1d"}),
    )
}

fn admit(f: &Fixture, instance: &Value, key: &str) -> String {
    f.module
        .rt
        .admit_trigger(instance["flow_id"].as_str().unwrap(), key, JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned()
}

fn result(f: &Fixture, run: &str) -> Value {
    f.module.engine.run_until_idle(50).unwrap();
    let run = f.module.rt.run(run).unwrap();
    assert_eq!(run.state, RunState::Succeeded, "{run:?}");
    serde_json::from_str(run.result.as_deref().unwrap()).unwrap()
}

fn failures(f: &Fixture, instance: &Value) -> u64 {
    let flow = instance["flow_id"].as_str().unwrap();
    let health = f.module.rt.flow_health().unwrap();
    health
        .iter()
        .find(|h| h.flow_id == flow)
        .unwrap()
        .consecutive_failures
}

fn instances(f: &Fixture) -> i64 {
    f.module
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT count(*) FROM template_instances", [], |r| r.get(0))?))
        .unwrap()
}

fn dir(f: &Fixture, name: &str) -> std::path::PathBuf {
    let path = f.dir.join(name);
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn a_copy_in_a_registered_project_reads_its_file_and_records_only_that_project() {
    let f = setup("projects-create", json!(["$projects"]), LOOK);
    let (site, other) = (dir(&f, "site"), dir(&f, "other-project"));
    std::fs::write(site.join("report.txt"), "ready").unwrap();
    f.catalog.set_project_folders(&[&other, &site]);
    let instance = create(&f, &site.join("report.txt")).unwrap();
    let run = admit(&f, &instance, "first");
    let guards: Value =
        serde_json::from_str(f.module.rt.run(&run).unwrap().grant_guards.as_str()).unwrap();
    assert_eq!(guards[0]["under"], json!([canonical(&site)]));
    assert_eq!(result(&f, &run), json!({"text":"ready"}));
}

#[test]
fn a_path_outside_every_project_is_refused_without_naming_the_projects() {
    let f = setup("projects-outside", json!(["$projects"]), LOOK);
    let (site, outside) = (dir(&f, "secret-site"), dir(&f, "outside"));
    f.catalog.set_project_folders(&[&site]);
    let error = create(&f, &outside.join("report.txt")).unwrap_err();
    assert_eq!(error.code, "param_out_of_bounds");
    assert_eq!(
        error.message,
        "parameter `path` must be in a project on this computer, and this path isn't. watch takes: path (file path in a project on this computer). All parameters are required."
    );
    let detail = error.detail.unwrap();
    assert_eq!(detail["bound"]["under"], json!(["$projects"]));
    assert!(!detail.to_string().contains("secret-site"));
    assert_eq!(instances(&f), 0);
}

#[test]
fn a_literal_root_beside_the_projects_still_admits_paths() {
    let f = fixture("projects-literal-probe", Options::default());
    let literal = dir(&f, "literal");
    let site = dir(&f, "site");
    let g = setup("projects-literal", json!(["$projects", literal]), LOOK);
    g.catalog.set_project_folders(&[&site]);
    std::fs::write(literal.join("a"), "literal").unwrap();
    std::fs::write(site.join("a"), "project").unwrap();
    let from_literal = create(&g, &literal.join("a")).unwrap();
    let from_project = create(&g, &site.join("a")).unwrap();
    let error = create(&g, &f.dir.join("a")).unwrap_err();
    assert!(
        error
            .message
            .starts_with("parameter `path` must be in a project on this computer or under ["),
        "{}",
        error.message
    );
    // Only the access that came from the project ends with it.
    g.catalog.set_project_folders(&[]);
    g.clock.advance(MINUTE);
    let run = admit(&g, &from_literal, "literal");
    assert_eq!(result(&g, &run), json!({"text":"literal"}));
    let run = admit(&g, &from_project, "project");
    assert_eq!(result(&g, &run)["code"], "denied");
}

#[test]
fn folders_too_wide_to_be_a_bound_leave_no_project() {
    let f = setup("projects-wide", json!(["$projects"]), LOOK);
    let home = basal_host::builtins::canonical_root("~").unwrap();
    let root = home.ancestors().last().unwrap();
    let own = cortexkit_folder(&home);
    f.catalog
        .set_project_folders(&[&home, home.parent().unwrap_or(root), root, &own]);
    // Every one of these paths is in a registered folder.
    for path in [f.dir.join("report.txt"), home.join("report.txt")] {
        let error = create(&f, &path).unwrap_err();
        assert_eq!(error.code, "param_out_of_bounds");
        assert_eq!(
            error.message,
            "parameter `path` must be in a project on this computer, and no project has a folder here yet. Add the folder to a project first. watch takes: path (file path in a project on this computer). All parameters are required."
        );
    }
    assert_eq!(instances(&f), 0);
}

fn cortexkit_folder(home: &Path) -> std::path::PathBuf {
    std::env::var_os("XDG_DATA_HOME").map_or_else(
        || {
            if cfg!(windows) {
                home.join("AppData").join("Local").join("cortexkit")
            } else {
                home.join(".local/share/cortexkit")
            }
        },
        |data| std::path::PathBuf::from(data).join("cortexkit"),
    )
}

#[test]
fn a_removed_project_ends_access_within_a_minute_and_is_no_missing_file() {
    let f = setup("projects-removed", json!(["$projects"]), LOOK);
    let (site, other) = (dir(&f, "site"), dir(&f, "other"));
    let file = site.join("report.txt");
    f.catalog.set_project_folders(&[&site, &other]);
    let instance = create(&f, &file).unwrap();
    f.catalog.set_project_folders(&[&other]);
    // The list read at creation may serve runs for less than a minute.
    f.clock.advance(MINUTE - 1);
    let run = admit(&f, &instance, "recent");
    assert_eq!(result(&f, &run), json!({"missing":true}));
    f.clock.advance(1);
    let denied = json!({
        "code":"denied",
        "message":"the folder of the setting `path` no longer belongs to a project on this computer",
    });
    let run = admit(&f, &instance, "missing file");
    assert_eq!(result(&f, &run), denied);
    std::fs::write(&file, "ready").unwrap();
    let run = admit(&f, &instance, "present file");
    assert_eq!(result(&f, &run), denied);
    // Registering the project again gives the access back.
    f.catalog.set_project_folders(&[&site]);
    f.clock.advance(MINUTE);
    let run = admit(&f, &instance, "registered again");
    assert_eq!(result(&f, &run), json!({"text":"ready"}));
}

#[test]
#[cfg(unix)]
fn a_project_folder_replaced_by_a_symlink_is_refused_even_with_a_recent_list() {
    let f = setup("projects-symlink", json!(["$projects"]), LOOK);
    let (site, elsewhere) = (dir(&f, "site"), dir(&f, "elsewhere"));
    std::fs::write(elsewhere.join("report.txt"), "private").unwrap();
    f.catalog.set_project_folders(&[&site]);
    let instance = create(&f, &site.join("report.txt")).unwrap();
    let preview = || {
        let reads = f.catalog.project_folder_reads();
        let reply = f
            .module
            .handle(
                &agent(OWNER),
                "flow.dry_run",
                json!({
                    "flow_id":instance["flow_id"], "trigger":{},
                }),
            )
            .unwrap();
        assert_eq!(f.catalog.project_folder_reads(), reads + 1);
        reply["summary"]["runs"][0]["result"].clone()
    };
    assert_eq!(preview()["code"], "captured");
    std::fs::remove_dir(&site).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &site).unwrap();
    // Before the minute is over the old list is used; after it, the registered
    // path is read again and now leads to the other folder.
    for key in ["recent list", "new list"] {
        let run = admit(&f, &instance, key);
        let actual = result(&f, &run);
        assert_eq!(
            actual,
            json!({
                "code":"denied",
                "message":"the folder of the setting `path` no longer belongs to a project on this computer",
            }),
            "{key}"
        );
        assert_eq!(
            preview(),
            actual,
            "a preview must recheck the same bound path"
        );
        f.clock.advance(MINUTE);
    }
}

#[test]
fn an_unreadable_project_list_refuses_creation_and_dry_run_as_retryable() {
    let f = setup("projects-unreadable", json!(["$projects"]), LOOK);
    let site = dir(&f, "site");
    let file = site.join("report.txt");
    let dry = |params: Value| f.module.handle(&agent(OWNER), "flow.dry_run", params);
    let of_template = json!({"flow_id":"watch","params":{"path":file},"trigger":{}});
    for failure in [
        WireError::NeverSent("offline".into()),
        WireError::TimedOut("enumerate timed out".into()),
        WireError::Unreadable("reply undecodable".into()),
    ] {
        f.catalog.fail_project_folders(failure);
        for error in [
            create(&f, &file).unwrap_err(),
            dry(of_template.clone()).unwrap_err(),
        ] {
            assert_eq!(error.code, "project_folders_unavailable");
            assert_eq!(error.detail, Some(json!({"retryable": true})));
            assert_eq!(
                error.message,
                "The folders of this computer's projects can't be read right now. Nothing was created; try again in a moment."
            );
        }
        assert_eq!(instances(&f), 0);
        assert!(f.module.rt.pending_template_events(32).unwrap().is_empty());
    }
    f.catalog.set_project_folders(&[&site]);
    let instance = create(&f, &file).unwrap();
    assert_eq!(instance["new"], true);
    // A dry run reads the list once, for the values and for all its runs.
    let of_copy = json!({"flow_id":instance["flow_id"],"trigger":{}});
    for params in [of_template.clone(), of_copy.clone()] {
        let reads = f.catalog.project_folder_reads();
        let reply = dry(params).unwrap();
        assert_eq!(f.catalog.project_folder_reads(), reads + 1);
        assert_eq!(reply["summary"]["runs"][0]["result"]["code"], "captured");
    }
    let reads = f.catalog.project_folder_reads();
    let stranger = agent("agent_d1e7002e2c9b9f43");
    for (caller, request, code) in [
        (&stranger, of_copy.clone(), "not_permitted"),
        (&stranger, of_template.clone(), "agent_unknown"),
    ] {
        let error = f
            .module
            .handle(caller, "flow.dry_run", request)
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(f.catalog.project_folder_reads(), reads);
    }
    f.catalog
        .fail_agent_registry(Some(WireError::NeverSent("offline".into())));
    assert_eq!(
        dry(of_template).unwrap_err().code,
        "agent_registry_unavailable"
    );
    assert_eq!(f.catalog.project_folder_reads(), reads);
    // A selected copy trusts its stored owner, not the agent registry.
    for caller in [agent(OWNER), Caller::Operator] {
        let reads = f.catalog.project_folder_reads();
        let reply = f
            .module
            .handle(&caller, "flow.dry_run", of_copy.clone())
            .unwrap();
        assert_eq!(reply["summary"]["runs"][0]["result"]["code"], "captured");
        assert_eq!(f.catalog.project_folder_reads(), reads + 1);
    }
    f.catalog.fail_agent_registry(None);
    f.catalog.set_project_folders(&[]);
    let reply = dry(of_copy.clone()).unwrap();
    assert_eq!(reply["summary"]["runs"][0]["result"]["code"], "denied");
    f.catalog
        .fail_project_folders(WireError::NeverSent("offline".into()));
    assert_eq!(
        dry(of_copy).unwrap_err().code,
        "project_folders_unavailable"
    );
}

#[test]
fn a_run_waits_for_an_unreadable_project_list_and_continues() {
    let f = setup("projects-wait", json!(["$projects"]), LOOK);
    let site = dir(&f, "site");
    std::fs::write(site.join("report.txt"), "ready").unwrap();
    f.catalog.set_project_folders(&[&site]);
    let instance = create(&f, &site.join("report.txt")).unwrap();
    f.clock.advance(MINUTE);
    f.catalog
        .fail_project_folders(WireError::NeverSent("offline".into()));
    let run = admit(&f, &instance, "waits");
    f.module.engine.run_until_idle(50).unwrap();
    f.clock.advance(MINUTE / 2);
    f.module.engine.run_until_idle(50).unwrap();
    let waiting = f.module.rt.run(&run).unwrap();
    assert!(!waiting.state.is_terminal(), "{waiting:?}");
    assert_eq!(failures(&f, &instance), 0);
    f.catalog.set_project_folders(&[&site]);
    f.clock.advance(MINUTE / 4);
    assert_eq!(result(&f, &run), json!({"text":"ready"}));
}

#[test]
fn a_run_that_waited_a_minute_ends_without_counting_as_a_failure() {
    // The script lets the rejection end the run.
    let f = setup(
        "projects-wait-out",
        json!(["$projects"]),
        "return (await fs.stat(params.path)).exists;",
    );
    let site = dir(&f, "site");
    f.catalog.set_project_folders(&[&site]);
    let instance = create(&f, &site.join("report.txt")).unwrap();
    f.clock.advance(MINUTE);
    f.catalog
        .fail_project_folders(WireError::NeverSent("offline".into()));
    let run = admit(&f, &instance, "waits");
    f.module.engine.run_until_idle(50).unwrap();
    f.clock.advance(MINUTE);
    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, RunState::Failed, "{ended:?}");
    assert_eq!(ended.error_kind.as_deref(), Some("readiness_rejection"));
    assert_eq!(failures(&f, &instance), 0);
}

#[test]
fn a_repo_setting_is_bound_to_the_projects_too() {
    let f = fixture("projects-repo", Options::default());
    f.catalog.add_named_agent(OWNER, "Owner");
    let mut m = events_manifest("watch");
    m["sinks"][0]["agent"] = json!("$self");
    m["params"] = json!({"repo":{"type":"repo","under":["$projects"],"title":"Repository"}});
    m["git"] = json!({"read":["$params.repo"]});
    m["template"] = json!({"max_per_agent":9,"max_lifetime":"1d"});
    common::register_approved_package(&f, "return 1;", &m);
    let layout = |name: &str| {
        let repo = dir(&f, name);
        std::fs::create_dir_all(repo.join(".git/objects")).unwrap();
        std::fs::create_dir_all(repo.join(".git/refs")).unwrap();
        std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        repo
    };
    let (inside, outside) = (layout("site"), layout("outside"));
    f.catalog.set_project_folders(&[&inside]);
    let create = |repo: &Path| {
        f.module.handle(
            &agent(OWNER),
            "flow.instantiate",
            json!({"template":"watch","params":{"repo":repo},"expires_in":"1d"}),
        )
    };
    // The project folder itself can be the repository.
    assert_eq!(
        create(&inside).unwrap()["params"]["repo"],
        json!(canonical(&inside))
    );
    assert_eq!(
        create(&outside).unwrap_err().message,
        "parameter `repo` must be in a project on this computer, and this path isn't. watch takes: repo (Git repository in a project on this computer). All parameters are required."
    );
    // In a project but no repository: the general refusal, not the wrong reason.
    assert_eq!(
        create(&dir(&f, "site/docs")).unwrap_err().message,
        "parameter `repo` does not meet the bounds for watch. watch takes: repo (Git repository in a project on this computer). All parameters are required."
    );
}
