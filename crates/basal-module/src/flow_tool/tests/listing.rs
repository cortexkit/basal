//! The `list` text and the short template ids, through the real tool.

use super::*;
use crate::unconfigured::ongoing::Coordination;
use basal_core::schedule::spec::with_system_zone_for_test;

/// 2026-05-01T00:00:00Z.
const NOW: i64 = 1_777_593_600_000;
const ME: &str = "fixture-agent";
const PREFIX: &str = "cortexkit--flow-";

fn module(name: &str) -> (Module, Arc<MockCatalog>, std::path::PathBuf) {
    let dir = basal_testkit::harness::scratch(name);
    let catalog = Arc::new(MockCatalog::standard());
    let module = start_with_catalog(
        &dir,
        Arc::new(Coordination(Mutex::new(Some(true)))),
        Clock::manual(NOW),
        catalog.clone(),
    );
    (module, catalog, dir)
}

fn call(module: &Module, arguments: Value) -> Result<Value, ErrorBody> {
    with_system_zone_for_test(Some("UTC"), || {
        module.flow_tool(&head_context(), &ToolCallRequest::new("flow", arguments))
    })
}

fn text(module: &Module, arguments: Value) -> String {
    let reply = call(module, arguments).unwrap();
    reply["content"][0]["text"].as_str().unwrap().to_owned()
}

/// Puts a package in the store as the Catalog does.
fn from_catalog(module: &Module, mut manifest: Value, package: &str) {
    manifest["id"] = json!(package);
    let script = "return 1;";
    let text = manifest.to_string();
    let hash = basal_core::ids::code_hash(script, &text);
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,
                     state_epoch,op_kinds,generation,installed)
                 VALUES (?1,?2,?3,?4,?5,?1,'incarnation',1,'[]',1,1)",
                rusqlite::params![package, manifest["version"].as_i64(), hash.as_slice(), text, script],
            )?;
            Ok(())
        })
        .unwrap();
}

/// CortexKit's own templates with their real manifests. The one whose source is
/// in another repository gets a made-up manifest.
fn own_templates(module: &Module) {
    let manifest = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    macro_rules! shipped {
        ($($name:literal),*) => {
            [$(($name, manifest(include_str!(concat!("../../../../../templates/", $name, "/manifest.json"))))),*]
        };
    }
    for (name, manifest) in shipped![
        "daily-check-in",
        "github-ci-watch",
        "github-repo-events",
        "remind-at",
        "remind-every",
        "review-findings",
        "watch-file",
        "watch-git",
        "watch-github"
    ] {
        from_catalog(module, manifest, &format!("{PREFIX}{name}"));
    }
    let mut commit = manifest(include_str!(
        "../../../../../templates/github-repo-events/manifest.json"
    ));
    commit["params"]["commit"] = json!({"type":"string","max_bytes":64});
    from_catalog(module, commit, &format!("{PREFIX}github-commit-ci"));
}

fn install(module: &Module, author: &str, id: &str, fields: Value) {
    let mut manifest = json!({
        "id":id,"version":1,"purpose":"Test the list of automations.",
        "explanation":"Send what the test needs to the Fonso that the test names.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    for (key, value) in fields.as_object().unwrap() {
        manifest[key] = value.clone();
    }
    let installed = module
        .rt
        .install(&basal_core::InstallRequest {
            script: SCRIPT.into(),
            manifest: manifest.to_string(),
            author: author.into(),
            loop_override: false,
        })
        .unwrap();
    module
        .rt
        .approve(id, 1, &installed.code_hash, "fixture")
        .unwrap();
}

fn sql(module: &Module, statement: &str) {
    module
        .rt
        .store()
        .write(|tx| Ok(tx.execute_batch(statement)?))
        .unwrap();
}

#[test]
fn the_list_of_a_busy_agent_is_short() {
    let (module, _, dir) = module("list-short");
    own_templates(&module);
    let start = |template: &str, params: Value, expires_in: Option<&str>| {
        let mut arguments = json!({"action":"instantiate","template":template,"params":params});
        if let Some(expires_in) = expires_in {
            arguments["expires_in"] = json!(expires_in);
        }
        let reply = call(&module, arguments).unwrap();
        let id = reply["structuredContent"]["flow_id"].as_str().unwrap();
        assert!(id.starts_with(PREFIX), "{id}");
        id.to_owned()
    };
    let reminders = [
        (
            "2026-05-01T21:30:00Z",
            "Order filters for the coffee machine before the shop closes for the weekend.",
        ),
        (
            "2026-05-02T09:00:00Z",
            "Ask Mango whether the shipment has left the harbour, and tell Kiwi.",
        ),
        ("2026-05-04T07:15:00Z", "Water the plants."),
    ]
    .map(|(at, note)| start("remind-at", json!({"at":at,"note":note}), Some("10d")));
    for (at, note) in [
        ("0 9 * * 1", "Send the weekly numbers"),
        ("0 17 * * 5", "Tidy the board"),
    ] {
        start("remind-every", json!({"at":at,"note":note}), None);
    }
    for (id, title) in [
        ("shipment-news", Some("Shipment news")),
        ("price-watch", Some("Price watch")),
        ("invoice-digest", Some("Invoice digest")),
        ("weekly-report", Some("Weekly report")),
        ("backup-check", Some("Backup check")),
        ("stock-check", None),
    ] {
        let fields = title.map_or(json!({}), |title| json!({"title":title}));
        install(&module, ME, id, fields);
    }
    let shown = basal_core::schedule::spec::with_system_zone_for_test(Some("UTC"), || {
        text(&module, json!({"action":"list"}))
    });
    assert_eq!(
        shown,
        format!(
            "Yours (times in UTC):\n\
             - {}: today at 21:30, \"Order filters for the coffee machine…\"\n\
             - {}: tomorrow at 09:00, \"Ask Mango whether the shipment has left…\"\n\
             - {}: 2026-05-04 at 07:15, \"Water the plants.\"\n\
             Running well: Backup check, Invoice digest, Price watch, \
             Remind Fixture Agent again and again: Send the weekly…, \
             Remind Fixture Agent again and again: Tidy the board, \
             Shipment news, Weekly report, stock-check.\n\
             Start with instantiate (* = needed):\n\
             - remind-at: wake once (at*, note*)\n\
             - remind-every: wake again and again (at*, note*, zone)\n\
             - daily-check-in: once a day, if something changed (at, zone)\n\
             - watch-file: a file appears, or has or loses a text (condition*, every*, note*, path*, text*)\n\
             - watch-git: a branch, tag or commit arrives (condition*, every*, note*, pattern*, ref*, repo*)\n\
             - watch-github: one PR, issue or release changes (kind*, note*, number*, repo*, state*)\n\
             - github-repo-events: all news of a repository (repo*)\n\
             - github-ci-watch: failed tests of a repository (branch*, main_branch*, note*, repo*)\n\
             - github-commit-ci: tests of one commit end (commit*, repo*)\n\
             - review-findings: review feedback on PRs of a repository (repo*)\n\
             Details of one: flow_ids.",
            reminders[0], reminders[1], reminders[2]
        )
    );
    assert!(shown.chars().count() < 1600, "{}", shown.chars().count());
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_flows_of_others_that_may_write_to_the_agent_are_named() {
    let (module, catalog, dir) = module("list-others");
    catalog.add_named_agent("agent_mango", "Mango");
    catalog.add_workspace("ws-shop");
    let to = |agent: &str| json!([{"agent":agent,"digest_max":"wake"}]);
    let global =
        |title: &str| json!({"title":title,"audience":{"kind":"global"},"sinks":to("$audience")});
    let named = |title: &str| json!({"title":title,"audience":{"kind":"agent","id":ME},"sinks":to("$audience")});
    install(&module, "agent_mango", "news", global("Shipment news"));
    install(
        &module,
        "agent_mango",
        "untitled",
        json!({
            "audience":{"kind":"agent","id":"agent_mango"},
            "sinks":[{"kind":"room","room_id":"rm_shop","mentions":[ME]}]
        }),
    );
    install(&module, "operator", "all", named("Notes for one"));
    install(&module, "operator", "kept-news", named("Kept news"));
    // Everything from here on must stay out.
    install(&module, "agent_mango", "kept", global("Kept for all"));
    install(&module, "agent_mango", "off", global("Switched off"));
    install(&module, "agent_mango", "quiet", json!({"title":"Quiet"}));
    install(
        &module,
        "agent_mango",
        "others",
        json!({"sinks":to("agent_mango")}),
    );
    install(
        &module,
        "agent_mango",
        "shop",
        json!({"title":"Shop","audience":{"kind":"workspace","id":"ws-shop"},"sinks":to("$audience")}),
    );
    install(&module, ME, "own", global("My own"));
    module
        .handle(&Caller::Operator, "flow.disable", json!({"flow_id":"off"}))
        .unwrap();
    sql(
        &module,
        r#"UPDATE flows SET made_by='{"kind":"module","module":"keeper"}' WHERE flow_id IN ('kept','kept-news');"#,
    );
    let list = || text(&module, json!({"action":"list"}));
    assert_eq!(
        list(),
        "Running well: My own.\n\
         Also write to you: Kept news, Notes for one, Shipment news (Mango), untitled (Mango).\n\
         Details of one: flow_ids."
    );
    catalog.fail_agent_registry(Some(WireError::TimedOut("registry".into())));
    assert!(
        list()
            .contains("\nAlso write to you: Kept news, Notes for one, Shipment news, untitled.\n")
    );
    catalog.fail_agent_registry(None);
    sql(
        &module,
        "UPDATE flows SET state='disabled',disabled_by='operator:x' WHERE state='enabled' AND flow_id<>'own';",
    );
    assert!(!list().contains("Also write to you"));
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn templates_that_start_by_themselves_are_not_offered() {
    let (module, _, dir) = module("list-offers");
    let template = |title: &str| {
        json!({
            "id":"set-below","version":1,"title":title,"purpose":"Watch a shelf. It says so once.",
            "explanation":"Tell the Fonso when a shelf runs low.",
            "trigger":{"schedule":{"interval":"1h"}},
            "template":{"max_lifetime":"30d","max_per_agent":2},
            "params":{"shelf":{"type":"string","max_bytes":40},"note":{"type":"string","max_bytes":40,"default":"low"}}
        })
    };
    from_catalog(&module, template("Shelf watch"), "acme--flow-shelf");
    from_catalog(&module, template("From a persona"), "acme--flow-persona");
    from_catalog(&module, template("Old"), "acme--flow-old");
    let mut registered = template("From a module");
    registered["id"] = json!("module-shelf");
    module
        .rt
        .register_approved_package_fixture("return 1;", &registered.to_string())
        .unwrap();
    sql(
        &module,
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq) VALUES ('kept','acme--flow-persona','agent_mango','on',1);
         INSERT INTO package_owners(package,owner,superseded_by) VALUES ('acme--flow-old','operator','acme--flow-shelf');",
    );
    assert_eq!(
        text(&module, json!({"action":"list"})),
        "No automations.\n\
         Start with instantiate (* = needed):\n\
         - acme--flow-shelf: Shelf watch (note, shelf*)\n\
         Details of one: flow_ids."
    );
    // One that isn't offered can still be looked at and started.
    assert_eq!(
        text(
            &module,
            json!({"action":"list","flow_ids":["module-shelf"]})
        ),
        "From a module (module-shelf): Watch a shelf. It says so once. \
         Params: note (text, up to 40 bytes, default low), shelf (text, up to 40 bytes). expires_in: up to 30d."
    );
    call(
        &module,
        json!({"action":"instantiate","template":"module-shelf","params":{"shelf":"tea"},"expires_in":"1d"}),
    )
    .unwrap();
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_short_id_of_a_template_works_wherever_its_full_id_does() {
    let (module, _, dir) = module("list-short-ids");
    own_templates(&module);
    let start = |template: &str, params: Value| {
        call(
            &module,
            json!({"action":"instantiate","template":template,"params":params,"expires_in":"2d"}),
        )
    };
    let params = json!({"at":"2026-05-01T21:30:00Z","note":"Order filters"});
    let short = start("remind-at", params.clone()).unwrap();
    let full = start(&format!("{PREFIX}remind-at"), params).unwrap();
    assert_eq!(short["structuredContent"]["new"], true);
    assert_eq!(
        short["structuredContent"]["template"],
        format!("{PREFIX}remind-at")
    );
    assert_eq!(
        full["structuredContent"]["flow_id"],
        short["structuredContent"]["flow_id"]
    );
    assert_eq!(full["structuredContent"]["new"], false);

    let described = "Reminder (cortexkit--flow-remind-at): Wakes a Fonso once at a set time with its own note. Use it to come back to something later. \
                     Params: at (time like 2026-11-26T16:33:30Z or 2026-11-26T17:33:30+01:00, up to 365 days ahead), note (text, up to 4096 bytes). expires_in: up to 365d.";
    for id in ["remind-at", "cortexkit--flow-remind-at"] {
        assert_eq!(
            text(&module, json!({"action":"list","flow_ids":[id,"nothing"]})),
            described
        );
    }

    let missing = start("remind-at", json!({"note":"Order filters"})).unwrap_err();
    assert_eq!(missing.code, "param_missing");
    assert!(
        missing.message.contains(
            "at (time like 2026-11-26T16:33:30Z or 2026-11-26T17:33:30+01:00, up to 365 days ahead), note (text, up to 4096 bytes)"
        ),
        "{}",
        missing.message
    );
    for (version, code) in [(None, "version_not_approved"), (Some(1), "not_found")] {
        let mut arguments =
            json!({"action":"instantiate","template":"watch-fil","params":{},"expires_in":"2d"});
        if let Some(version) = version {
            arguments["version"] = json!(version);
        }
        let unknown = call(&module, arguments).unwrap_err();
        assert_eq!(unknown.code, code);
        assert_eq!(
            unknown.message,
            "\"watch-fil\" isn't installed on this computer. The templates here: remind-at, remind-every, \
             daily-check-in, watch-file, watch-git, watch-github, github-repo-events, github-ci-watch, \
             github-commit-ci, review-findings."
        );
    }
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
