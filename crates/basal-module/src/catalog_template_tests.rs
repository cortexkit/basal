use super::*;

#[path = "../../basal-core/examples/catalog-packages/generate.rs"]
mod catalog_packages;

const LEGACY: &str = "remind-at";
const ITEM: &str = "@cortexkit/flow-remind-at";
const TEMPLATE: &str = "cortexkit--flow-remind-at";
const SCRIPT: &str = "return 1;";

fn template_manifest(id: &str, version: u32) -> Value {
    let mut m = manifest(version);
    m["id"] = json!(id);
    m["params"] = json!({"count":{"type":"integer","min":1,"max":5}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
    if version > 1 {
        m["changes"] = json!("Change the result returned by the flow.");
    }
    m
}

#[test]
fn catalog_template_defaults_refuse_invalid_defaults_at_intake() {
    let f = Fixture::new();
    let mut manifest = template_manifest(TEMPLATE, 1);
    manifest["params"]["count"]["default"] = json!(6);
    let package = f.version(ITEM, "1.0.0", manifest, SCRIPT);
    let reply = f
        .module
        .handle(
            &caller(),
            "catalog_consumer.check",
            check_params(&[package]),
        )
        .unwrap();
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["refusals"][0]["field"], "params.count");
    assert!(
        reply["refusals"][0]["reason"]
            .as_str()
            .unwrap()
            .starts_with("template_bound_invalid: ")
    );
}

#[test]
fn catalog_template_defaults_instantiate_without_params() {
    let f = Fixture::new();
    let mut manifest = template_manifest(TEMPLATE, 1);
    manifest["params"]["count"]["default"] = json!(2);
    let package = f.version(ITEM, "1.0.0", manifest, SCRIPT);
    f.generation(1, vec![package]);
    f.apply().unwrap();
    let reply = f
        .module
        .handle(
            &Caller::Core,
            "flow.instantiate",
            json!({"template":ITEM,"agent_id":AGENT,"expires_in":"30m"}),
        )
        .unwrap();
    assert_eq!(reply["params"], json!({"count":2}));
    assert_eq!(reply["flow_id"], start(&f, ITEM, 2).unwrap()["flow_id"]);
}

fn archive(f: &Fixture, version: u32) -> Value {
    f.version(
        ITEM,
        &format!("{version}.0.0"),
        template_manifest(TEMPLATE, version),
        &format!("return {version};"),
    )
}

fn install(f: &Fixture, version: u32) {
    f.generation(i64::from(version), vec![archive(f, version)]);
    f.apply().unwrap();
}

fn params(template: &str, count: u32) -> Value {
    json!({"template":template,"agent_id":AGENT,"params":{"count":count},"expires_in":"30m"})
}

fn start(f: &Fixture, template: &str, count: u32) -> OpResult {
    f.module
        .handle(&Caller::Core, "flow.instantiate", params(template, count))
}

#[test]
fn waiting_catalog_template_is_visible_but_not_startable() {
    let f = Fixture::new();
    install(&f, 1);
    let caller = Caller::Agent {
        agent_id: AGENT.into(),
        scope_ref: "scope_test".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    };
    let startable = || {
        f.module
            .handle_flow_list(&caller, json!({}), true)
            .unwrap()
            .1
            .offers
    };
    assert!(startable().iter().any(|offer| offer.id == "remind-at"));
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package=?1",
                [TEMPLATE],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(startable().is_empty());
    let display = f
        .module
        .handle(&Caller::Core, "flow.templates", json!({}))
        .unwrap();
    assert_eq!(display["templates"][0]["name"], TEMPLATE);
    let refusal = start(&f, ITEM, 1).unwrap_err();
    assert_eq!(refusal.code, "restore_pending");
    assert_eq!(refusal.detail.unwrap()["retryable"], true);
    assert_eq!(
        refusal.message,
        "The Catalog has not confirmed this automation on this computer yet."
    );
}

fn move_legacy_template(f: &Fixture) {
    f.module
        .rt
        .register_approved_package_fixture(SCRIPT, &template_manifest(LEGACY, 1).to_string())
        .unwrap();
    f.module
        .handle(
            &Caller::Core,
            "package.supersede",
            json!({"package":LEGACY,"by":TEMPLATE}),
        )
        .unwrap();
}

fn flow_tool(f: &Fixture, arguments: Value) -> Result<Value, subc_protocol::ErrorBody> {
    use cortexkit_role_tool_provider::CallMode;
    use subc_protocol::{
        BindIdentity, Principal,
        scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    };

    let context = crate::tool::Context {
        principal: Principal::Direct,
        scope: Some(
            ScopeStamp::new(
                Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "head/fixture",
                1,
                ScopeKind::Head,
            )
            .with_attributes(ScopeAttributes::new().with_agent_id(Some(AGENT.into())))
            .with_owner_authorized(true),
        ),
        bind_identity: BindIdentity::new("fixture-harness", "fixture-session"),
        call_mode: CallMode::Classic,
        consumer_capabilities: None,
    };
    let request = serde_json::from_value(json!({"name":"flow","arguments":arguments})).unwrap();
    f.module.flow_tool(&context, &request)
}

#[test]
fn catalog_template_name_creates_the_same_instance_as_the_basal_id() {
    let f = Fixture::new();
    install(&f, 1);

    let created = flow_tool(
        &f,
        json!({"action":"instantiate","template":ITEM,"params":{"count":1},"expires_in":"30m"}),
    )
    .unwrap();
    let instance = &created["structuredContent"];
    assert_eq!(instance["new"], true);
    assert_eq!(instance["template"], TEMPLATE);
    assert!(
        created["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{} is on.", instance["flow_id"].as_str().unwrap()))
    );

    let repeated = start(&f, TEMPLATE, 1).unwrap();
    assert_eq!(repeated["flow_id"], instance["flow_id"]);
    assert_eq!(repeated["new"], false);

    let listed = flow_tool(
        &f,
        json!({"action":"list","flow_ids":[instance["flow_id"]]}),
    )
    .unwrap();
    assert_eq!(
        listed["structuredContent"]["flows"][0]["template"],
        TEMPLATE
    );
    assert!(
        listed["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&format!(
                "Made from {TEMPLATE} with params {{\"count\":1}}."
            ))
    );
}

#[test]
fn the_tool_says_why_an_instance_is_paused_and_who_can_resume_it() {
    let f = Fixture::new();
    install(&f, 1);
    let instantiate = || {
        flow_tool(
            &f,
            json!({"action":"instantiate","template":ITEM,"params":{"count":1},"expires_in":"30m"}),
        )
        .unwrap()
    };
    let started = instantiate();
    let flow = started["structuredContent"]["flow_id"].clone();
    for (caller, method, words) in [
        (
            Caller::Operator,
            "flow.uninstall",
            "It is paused, because the person removed an automation for this target. Don't create another copy. Wait for the person to press Resume; until then it never runs.",
        ),
        (
            Caller::Agent {
                agent_id: AGENT.into(),
                scope_ref: "head/fixture".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            "flow.disable",
            "It is paused, because its own Fonso switched it off. Switch it on again with the flow tool's enable action; until then it never runs.",
        ),
    ] {
        f.module
            .handle(&caller, method, json!({"flow_id":flow}))
            .unwrap();
        let paused = instantiate();
        assert_eq!(paused["structuredContent"]["flow_id"], flow);
        assert_eq!(paused["structuredContent"]["paused"], true);
        let text = paused["content"][0]["text"].as_str().unwrap();
        assert!(text.ends_with(words), "{text}");
        f.module
            .handle(&Caller::Operator, "flow.enable", json!({"flow_id":flow}))
            .unwrap();
        let text = instantiate()["content"][0]["text"].to_string();
        assert!(!text.contains("paused"), "{text}");
    }
}

/// A template can arrange something elsewhere when an instance starts, for
/// example a watch with an end of its own. Extending the instance leaves that be.
#[test]
fn extending_an_instance_says_that_its_setup_is_not_repeated() {
    const KEPT: &str = "Setup won't run again.";
    for sets_up in [true, false] {
        let f = Fixture::new();
        let mut m = template_manifest(TEMPLATE, 1);
        if sets_up {
            m["trigger"]["on_create"] = json!(true);
        }
        f.generation(1, vec![f.version(ITEM, "1.0.0", m, SCRIPT)]);
        f.apply().unwrap();
        let start = |expires_in: &str| {
            let reply = flow_tool(
                &f,
                json!({"action":"instantiate","template":ITEM,"params":{"count":1},"expires_in":expires_in}),
            )
            .unwrap();
            let text = reply["content"][0]["text"].as_str().unwrap().to_owned();
            (reply["structuredContent"].clone(), text)
        };
        let (created, text) = start("30m");
        assert!(!text.contains(KEPT), "{text}");
        let (extended, text) = start("1h");
        assert_eq!(extended["flow_id"], created["flow_id"]);
        assert!(
            text.starts_with(&format!("{} is on.", extended["flow_id"].as_str().unwrap())),
            "{text}"
        );
        assert_eq!(text.ends_with(KEPT), sets_up, "{text}");
        // Only the sentence is new: programs read the same members as before.
        let members = |reply: &Value| {
            reply
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(members(&extended), members(&created));

        // An instance that starts over runs its setup again.
        flow_tool(&f, json!({"action":"end","flow_id":created["flow_id"]})).unwrap();
        let (_, text) = start("30m");
        assert!(!text.contains(KEPT), "{text}");
    }
}

/// A copy created by `flow.instance.ensure` keeps its settings with the flow or
/// the Catalog's record of the copy. The apps and the tool show those settings
/// and use them in the copy's name, falling back to the owner's ID if unnamed.
#[test]
fn an_ensured_copy_has_one_name_on_cards_in_the_apps_and_in_the_tool() {
    const PACKAGE: &str = "zoned-report";
    for registered in [false, true] {
        let f = Fixture::new();
        let mut m = manifest(1);
        m["audience"] = json!({"kind":"agent","id":"$self"});
        m["sinks"] = json!([{"agent":"$audience","digest_max":"wake"}]);
        m["params"] = json!({"zone":{"type":"tz","default":"Europe/Madrid"}});
        m["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
        m["display"] = json!({"name":["{agent} in {zone}"]});
        let request = if registered {
            m["id"] = json!(PACKAGE);
            f.module
                .rt
                .register_approved_package_fixture(SCRIPT, &m.to_string())
                .unwrap();
            json!({"package":PACKAGE,"version":1,"agent_id":AGENT,"generation":1})
        } else {
            f.generation(1, vec![f.version(NAME, "1.0.0", m, SCRIPT)]);
            f.apply().unwrap();
            ensure_params(1)
        };
        let ensured = ensure(&f.module, request).unwrap();
        let flow = ensured["flow_id"].as_str().unwrap();
        let name = format!("{AGENT} in Europe/Madrid");

        assert_eq!(
            f.module
                .rt
                .shown_flow_name(flow, &jiff::tz::TimeZone::UTC)
                .unwrap(),
            name
        );
        let overview = f
            .module
            .handle(&Caller::OperatorApp, "flow.overview", json!({}))
            .unwrap();
        let row = &overview["flows"][0];
        assert_eq!(row["flow_id"], flow);
        assert_eq!(row["name"]["text"], name);
        assert_eq!(row["params"], json!({"zone":"Europe/Madrid"}));
        assert!(row.get("expires_at_ms").is_none());
        let listed = flow_tool(&f, json!({"action":"list"})).unwrap();
        let text = listed["content"][0]["text"].as_str().unwrap();
        let shown = format!("Running well: {name}.\n");
        assert!(text.starts_with(&shown), "registered={registered}: {text}");
        let details = flow_tool(&f, json!({"action":"list","flow_ids":[flow]})).unwrap();
        let text = details["content"][0]["text"].as_str().unwrap();
        let package = if registered { PACKAGE } else { ID };
        let shown = format!("Made from {package} with params {{\"zone\":\"Europe/Madrid\"}}.");
        assert!(
            text.starts_with(&format!("{name} ({flow}): on, ")),
            "{text}"
        );
        assert!(text.contains(&shown), "registered={registered}: {text}");
        let hint =
            format!("instantiate {package} without expires_in; omitted params use their defaults");
        assert!(text.contains(&hint), "registered={registered}: {text}");
    }
}

#[test]
fn cron_template_catalog_instantiate_uses_canonical_values() {
    let f = Fixture::new();
    let mut m = template_manifest(TEMPLATE, 1);
    m["params"] = json!({"at":{"type":"cron","max_per_day":1},"zone":{"type":"tz"}});
    m["trigger"] = json!({"schedule":{"cron":"$params.at","tz":"$params.zone"}});
    let archive = f.version(ITEM, "1.0.0", m, SCRIPT);
    f.generation(1, vec![archive]);
    f.apply().unwrap();

    let instantiate = |template, at| {
        f.module.handle(
            &Caller::Core,
            "flow.instantiate",
            json!({
                "template":template,"agent_id":AGENT,"expires_in":"30m",
                "params":{"at":at,"zone":"Europe/Madrid"}
            }),
        )
    };
    let first = instantiate(ITEM, "0  9 * * 1-5").unwrap();
    assert_eq!(first["new"], true);
    assert_eq!(
        first["params"],
        json!({"at":"0 9 * * 1-5","zone":"Europe/Madrid"})
    );
    let second = instantiate(TEMPLATE, "0 9 * * 1-5").unwrap();
    assert_eq!(second["new"], false);
    assert_eq!(second["flow_id"], first["flow_id"]);
    assert_eq!(
        instantiate(ITEM, "0 9,17 * * 1-5").unwrap_err().code,
        "param_out_of_bounds"
    );
}

#[test]
fn catalog_template_name_refuses_when_not_installed() {
    let f = Fixture::new();
    let error = start(&f, ITEM, 1).unwrap_err();
    assert_eq!(error.code, "not_found");
    assert!(
        error
            .message
            .starts_with(&format!("{ITEM:?} isn't installed on this computer.")),
        "{}",
        error.message
    );

    f.module
        .rt
        .register_approved_package_fixture(SCRIPT, &template_manifest(TEMPLATE, 1).to_string())
        .unwrap();
    let error = flow_tool(
        &f,
        json!({"action":"instantiate","template":ITEM,"params":{"count":1},"expires_in":"30m"}),
    )
    .unwrap_err();
    assert_eq!(error.code, "not_found");
    assert!(error.message.contains(ITEM), "{}", error.message);
    assert_eq!(start(&f, TEMPLATE, 1).unwrap()["new"], true);
}

#[test]
fn catalog_templates_instantiate_moved_name_uses_current_version() {
    let f = Fixture::new();
    install(&f, 1);
    move_legacy_template(&f);
    let mut latest = template_manifest(TEMPLATE, 2);
    latest["params"]["count"]["max"] = json!(3);
    f.generation(2, vec![f.version(ITEM, "2.0.0", latest, "return 2;")]);
    f.apply().unwrap();

    let created = start(&f, LEGACY, 1).unwrap();
    assert_eq!(created["new"], true);
    assert_eq!(created["template"], TEMPLATE);
    assert_eq!(created["moved_from"], LEGACY);
    assert_eq!(created["version"], 2);
    assert_eq!(
        start(&f, LEGACY, 5).unwrap_err().code,
        "param_out_of_bounds"
    );

    let tool = flow_tool(
        &f,
        json!({"action":"instantiate","template":LEGACY,"params":{"count":2},"expires_in":"30m"}),
    )
    .unwrap();
    let instance = &tool["structuredContent"];
    assert_eq!(instance["new"], true);
    assert_eq!(instance["template"], TEMPLATE);
    assert_eq!(instance["moved_from"], LEGACY);
    let direct = start(&f, TEMPLATE, 2).unwrap();
    assert_eq!(direct["flow_id"], instance["flow_id"]);
    assert_eq!(direct["new"], false);
    assert!(direct.get("moved_from").is_none());
}

#[test]
fn catalog_templates_instantiate_moved_name_refuses_second_move() {
    const NEXT: &str = "cortexkit--flow-new-reminder";
    let f = Fixture::new();
    f.generation(
        1,
        vec![
            archive(&f, 1),
            f.version(
                "@cortexkit/flow-new-reminder",
                "1.0.0",
                template_manifest(NEXT, 1),
                SCRIPT,
            ),
        ],
    );
    f.apply().unwrap();
    move_legacy_template(&f);
    // Catalog-owned packages cannot also be registered locally. Seed the
    // second move directly to exercise the one-hop limit.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO package_owners(package,owner,superseded_by) VALUES (?1,'reserved:prefrontal',?2)",
                [TEMPLATE, NEXT],
            )?;
            Ok(())
        })
        .unwrap();

    let error = start(&f, LEGACY, 1).unwrap_err();
    assert_eq!(error.code, "template_moved");
    assert_eq!(error.detail, Some(json!({"use":NEXT})));
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
}

#[test]
fn catalog_templates_instantiate_moved_name_refuses_revoked_target() {
    let f = Fixture::new();
    install(&f, 1);
    move_legacy_template(&f);
    let revoked = f
        .module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({"package":TEMPLATE,"version":1,"state":"revoked","observed_at_ms":20_001}),
        )
        .unwrap();
    assert_eq!(revoked["applied"], true);

    let error = start(&f, LEGACY, 1).unwrap_err();
    assert_eq!(error.code, "version_revoked");
    assert_eq!(error.detail, start(&f, TEMPLATE, 1).unwrap_err().detail);
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
}

fn events(f: &Fixture) -> Vec<(String, i64, String, u32)> {
    f.module
        .rt
        .store()
        .read(|c| {
            let mut stmt = c.prepare(
                "SELECT flow_id,seq,event_name,json_extract(body,'$.version')
             FROM template_event_outbox ORDER BY flow_id,seq",
            )?;
            Ok(stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

#[test]
fn catalog_templates_end_on_both_revocation_paths() {
    for pinned_status in [false, true] {
        let f = Fixture::new();
        install(&f, 1);
        let started_at = f.module.rt.config().clock.now_ms();
        let created = start(&f, TEMPLATE, 1).unwrap();
        let flow = created["flow_id"].as_str().unwrap();
        let active = f.entorhinal.generation.lock().unwrap()["ready"][0].clone();
        f.generation(2, vec![]);
        f.apply().unwrap();
        assert_eq!(
            f.module.rt.live_instances().unwrap()["instances"][0]["flow_id"],
            flow,
            "the ready omission must not end the instance before revocation"
        );
        if pinned_status {
            let mut degraded = case_reply(&status_cases()["degraded_and_ready_blocked"]);
            degraded["active"]["closure"] = active["closure"].clone();
            degraded["active"]["pinned_status"] = json!([{
                "name":ITEM,"version":active["closure"][0]["version"],"state":"revoked"
            }]);
            degraded["ready"] = json!([]);
            *f.entorhinal.generation.lock().unwrap() = degraded;
            f.apply().unwrap();
        } else {
            let result = f
                .module
                .handle(
                    &Caller::Core,
                    "package.catalog_status",
                    json!({
                        "package":TEMPLATE,"version":1,"state":"revoked","observed_at_ms":20_001
                    }),
                )
                .unwrap();
            assert_eq!(result["applied"], true);
        }
        assert_eq!(
            f.module.rt.live_instances().unwrap()["instances"],
            json!([])
        );
        assert_eq!(
            events(&f).last().unwrap(),
            &(flow.into(), started_at + 1, "flow_instance_ended".into(), 1)
        );
        let error = start(&f, TEMPLATE, 2).unwrap_err();
        assert_eq!(error.code, "version_revoked");
        assert_eq!(error.detail.unwrap()["reason"], "revoked");
        assert_eq!(uses(&f)[1].1, "clear");
    }
}

#[test]
fn catalog_consumer_accepts_and_installs_generated_remind_at_template() {
    let f = Fixture::new();
    let root = catalog_packages::root();
    let out = f.dir.0.join("catalog-packages");
    let revision = "0123456789abcdef0123456789abcdef01234567";
    catalog_packages::generate_from_worktree(&root, revision, &out, None).unwrap();
    let dir = out.join("flow-remind-at");
    let read = |file| std::fs::read_to_string(dir.join(file)).unwrap();
    let (ck, manifest, script) = (read("ck.json"), read("flow.json"), read("flow.js"));
    let version = serde_json::from_str::<Value>(&manifest).unwrap()["version"].clone();
    let envelope: Value = serde_json::from_str(&ck).unwrap();
    let archive = ustar(&[
        ("ck.json", &ck),
        ("flow.json", &manifest),
        ("flow.js", &script),
    ]);
    let package = f.add_archive(ITEM, envelope["version"].as_str().unwrap(), &ck, archive);

    let review = f
        .module
        .handle(
            &caller(),
            "catalog_consumer.check",
            check_params(std::slice::from_ref(&package)),
        )
        .unwrap();
    assert_eq!(review["ok"], true, "{review}");
    assert_eq!(review["card_facts"][ITEM]["basal_id"], TEMPLATE);
    assert_eq!(review["card_facts"][ITEM]["version"], version);

    f.generation(1, vec![package]);
    f.apply().unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 1);
    let list = f
        .module
        .handle(&Caller::Operator, "flow.templates", json!({}))
        .unwrap();
    let templates = list["templates"].as_array().unwrap();
    assert_eq!(templates.len(), 1);
    assert_eq!(templates[0]["name"], TEMPLATE);
    assert_eq!(templates[0]["version"], version);
}

#[test]
fn catalog_templates_review_shows_template_bounds() {
    let f = Fixture::new();
    let review = f
        .module
        .handle(
            &caller(),
            "catalog_consumer.check",
            check_params(&[archive(&f, 1)]),
        )
        .unwrap();
    assert_eq!(review["ok"], true);
    let section = review["card_section"].as_str().unwrap();
    for line in [
        "New template",
        "Runs as: Fonsos can start copies of this template for themselves.",
        "Setting: count: A whole number from 1 to 5",
        "How long a copy lives: Up to 1 hour",
    ] {
        assert!(
            section.lines().any(|actual| actual == line),
            "missing {line}: {section}"
        );
    }
    assert!(f.consent.cards().is_empty());
}

fn record_vector(directory: &str, variable: &str, name: &str, value: &Value) {
    use sha2::{Digest, Sha256};

    let text = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    let sum = format!("{:x}  {name}", Sha256::digest(text.as_bytes()));
    if let Some(dir) = std::env::var_os(variable) {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), &text).unwrap();
        println!("{sum}");
    } else {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(directory);
        assert_eq!(
            std::fs::read_to_string(dir.join(name)).unwrap(),
            text,
            "{name}"
        );
        let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
        assert!(sums.lines().any(|line| line == sum), "{name} checksum");
    }
}

fn vector(name: &str, value: &Value) {
    record_vector(
        "catalog-templates-v1",
        "BASAL_RECORD_CATALOG_TEMPLATE_VECTORS",
        name,
        value,
    );
}

#[test]
fn catalog_templates_phone_vectors_use_installed_and_pinned_versions() {
    let f = Fixture::new();
    f.module
        .rt
        .register_approved_package_fixture(SCRIPT, &template_manifest(LEGACY, 1).to_string())
        .unwrap();
    install(&f, 1);
    f.module
        .handle(
            &Caller::Core,
            "package.supersede",
            json!({"package":LEGACY,"by":TEMPLATE}),
        )
        .unwrap();
    let created = start(&f, TEMPLATE, 3).unwrap();
    let flow = created["flow_id"].as_str().unwrap();
    install(&f, 2);

    let list = f
        .module
        .handle(&Caller::Operator, "flow.templates", json!({}))
        .unwrap();
    let templates = list["templates"].as_array().unwrap();
    assert_eq!(templates.len(), 1);
    assert_eq!(templates[0]["name"], TEMPLATE);
    assert_eq!(templates[0]["version"], 2);
    assert_eq!(templates[0]["copies"], 1);
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
        .unwrap();
    assert_eq!(details["manifest"], template_manifest(TEMPLATE, 1));
    assert_eq!(details["version"], 1);
    for (name, mut value) in [
        ("templates-catalog-template.json", list),
        ("details-catalog-template.json", details),
    ] {
        crate::phone_vector_rows::strip_new_phone_fields(&mut value);
        record_vector(
            "flows-phone-v1",
            "BASAL_RECORD_CATALOG_TEMPLATE_PHONE_VECTORS",
            name,
            &value,
        );
    }
}

#[test]
fn catalog_templates_supersede_keeps_live_legacy_instances_and_withdraws_cards() {
    let f = Fixture::new();
    f.module
        .rt
        .register_approved_package_fixture(SCRIPT, &template_manifest(LEGACY, 1).to_string())
        .unwrap();
    let legacy = start(&f, LEGACY, 1).unwrap();
    let register =
        json!({"manifest":template_manifest(LEGACY, 2).to_string(),"script":"return 2;"});
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", register.clone())
            .unwrap()["outcome"],
        "card_raised"
    );
    let elicitation_id: String = f.module.rt.store().read(|c| Ok(c.query_row(
        "SELECT request_id FROM package_cards WHERE package=?1 AND version=2 AND state='pending'", [LEGACY], |r| r.get(0)
    )?)).unwrap();
    f.consent.set_unavailable(true);

    let method = "package.supersede";
    let request = json!({"package":LEGACY,"by":TEMPLATE});
    let error = f
        .module
        .handle(&Caller::Core, method, request.clone())
        .unwrap_err();
    assert_eq!(error.code, "supersede_target_not_installed");
    vector(
        "supersede-not-installed.json",
        &json!({"request":{"method":method,"params":request.clone()},"response":{"error":{"code":error.code,"message":error.message,"detail":error.detail}}}),
    );
    install(&f, 1);
    let error = f
        .module
        .handle(&Caller::Operator, method, request.clone())
        .unwrap_err();
    assert_eq!(error.code, "package_owned_by_other_module");
    assert_eq!(error.detail.unwrap()["owner"], "reserved:prefrontal");
    let mut ordinary = manifest(1);
    ordinary["id"] = json!("ordinary");
    f.module
        .rt
        .register_approved_package_fixture(SCRIPT, &ordinary.to_string())
        .unwrap();
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                method,
                json!({"package":"ordinary","by":TEMPLATE})
            )
            .unwrap_err()
            .code,
        "package_not_template"
    );

    let result = f
        .module
        .handle(&Caller::Core, method, request.clone())
        .unwrap();
    assert_eq!(result, request);
    assert_eq!(
        f.module
            .handle(&Caller::Core, method, request.clone())
            .unwrap(),
        result
    );
    vector(
        "supersede.json",
        &json!({"request":{"method":method,"params":request},"response":{"result":result}}),
    );
    let error = f
        .module
        .handle(
            &Caller::Core,
            method,
            json!({"package":LEGACY,"by":"other"}),
        )
        .unwrap_err();
    // The replacement is checked first, so an unknown target reports the
    // missing install even though the package is already superseded.
    assert_eq!(error.code, "supersede_target_not_installed");

    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.register", register)
            .unwrap_err()
            .code,
        "template_moved"
    );
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"][0]["flow_id"],
        legacy["flow_id"]
    );
    assert_eq!(
        f.module.rt.decision_withdrawals_on().unwrap(),
        [(MockConsent::path(), elicitation_id.clone())]
    );
    let state: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state FROM package_cards WHERE package=?1 AND version=2",
                [LEGACY],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(state, "withdrawn");
    f.consent.set_unavailable(false);
    f.module.engine.pass().unwrap();
    f.module.engine.pass().unwrap();
    assert_eq!(f.consent.withdrawn_decisions(), [elicitation_id]);

    let request = params(LEGACY, 2);
    let instance = f
        .module
        .handle(&Caller::Core, "flow.instantiate", request.clone())
        .unwrap();
    assert_eq!(instance["template"], TEMPLATE);
    assert_eq!(instance["moved_from"], LEGACY);
    vector(
        "template-moved.json",
        &json!({"request":{"method":"flow.instantiate","params":request},"response":{"result":instance}}),
    );

    f.generation(2, vec![]);
    f.activate();
    f.apply().unwrap();
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                method,
                json!({"package":LEGACY,"by":TEMPLATE})
            )
            .unwrap(),
        result
    );
    let error = start(&f, LEGACY, 2).unwrap_err();
    assert_eq!(error.code, "version_not_approved");
    assert_eq!(error.detail, start(&f, TEMPLATE, 2).unwrap_err().detail);
}

#[test]
fn catalog_templates_supersede_reports_missing_target_before_missing_package() {
    let f = Fixture::new();
    let method = "package.supersede";
    let request = json!({"package":LEGACY,"by":TEMPLATE});
    // Neither the old package nor the catalog template is present here: the
    // missing install is reported first so the caller waits for the install
    // instead of assuming there is nothing to move.
    assert_eq!(
        f.module
            .handle(&Caller::Core, method, request.clone())
            .unwrap_err()
            .code,
        "supersede_target_not_installed"
    );
    install(&f, 1);
    // The template is installed but the old package was never registered on
    // this computer: there is nothing to move.
    let error = f
        .module
        .handle(&Caller::Core, method, request.clone())
        .unwrap_err();
    assert_eq!(error.code, "package_unregistered");
    vector(
        "supersede-unregistered.json",
        &json!({"request":{"method":method,"params":request},"response":{"error":{"code":error.code,"message":error.message,"detail":error.detail}}}),
    );
}

fn uses(f: &Fixture) -> Vec<(i64, String, String, String)> {
    f.module
        .rt
        .store()
        .read(|c| {
            let mut stmt = c.prepare(
                "SELECT use_rev,call,package,agent_id FROM catalog_use_calls ORDER BY use_rev",
            )?;
            Ok(stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

#[test]
fn catalog_templates_refuse_removed_without_fallback() {
    let f = Fixture::new();
    install(&f, 1);
    assert_eq!(f.installed(), [(TEMPLATE.into(), 1)]);
    f.generation(2, vec![]);
    f.activate();
    f.apply().unwrap();
    let error = start(&f, TEMPLATE, 1).unwrap_err();
    assert_eq!(error.code, "version_not_approved");
    assert_eq!(
        error.detail,
        Some(json!({"template":TEMPLATE,"reason":"removed","source":"catalog"}))
    );
    let alias_error = start(&f, ITEM, 1).unwrap_err();
    assert_eq!(alias_error.code, "not_found");
    assert!(
        alias_error.message.contains(ITEM),
        "{}",
        alias_error.message
    );
}

#[test]
fn catalog_templates_last_expiry_clears_use() {
    let f = Fixture::new();
    install(&f, 1);
    let mut due = params(TEMPLATE, 1);
    due["expires_in"] = json!("1s");
    let short = f
        .module
        .handle(&Caller::Core, "flow.instantiate", due)
        .unwrap();
    let long = start(&f, TEMPLATE, 2).unwrap();
    let clock = &f.module.rt.config().clock;
    let tick = || f.module.rt.scheduler().unwrap().tick().unwrap();
    clock.set(short["expires_at"].as_i64().unwrap());
    tick();
    assert_eq!(uses(&f).len(), 1);
    clock.set(long["expires_at"].as_i64().unwrap());
    tick();
    assert_eq!(
        uses(&f),
        [
            (1, "set".into(), TEMPLATE.into(), AGENT.into()),
            (2, "clear".into(), TEMPLATE.into(), AGENT.into())
        ]
    );
    assert_eq!(
        events(&f)
            .iter()
            .filter(|(_, _, event, _)| event == "flow_instance_expired")
            .count(),
        2
    );

    // The clock ran ahead and is put right: only one of the two still lives.
    let calls = || uses(&f).into_iter().map(|call| call.1).collect::<Vec<_>>();
    clock.set(long["expires_at"].as_i64().unwrap() - 600_000);
    tick();
    assert_eq!(calls(), ["set", "clear", "set"]);
    clock.set(long["expires_at"].as_i64().unwrap());
    tick();
    assert_eq!(calls(), ["set", "clear", "set", "clear"]);
}

#[test]
fn catalog_templates_kind_changes_preserve_live_instances_without_creating_copies() {
    let f = Fixture::new();
    let other = "agent_fedcba9876543210";
    f.catalog.mock.add_agent(other);
    let parameterless =
        |version| f.version(ITEM, &format!("{version}.0.0"), manifest(version), SCRIPT);
    f.generation(1, vec![parameterless(1)]);
    f.apply().unwrap();
    let copy = basal_core::packages::instance_id(TEMPLATE, AGENT);
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,package,owner,approved_version,created_at)
                    VALUES (?1,?2,?3,1,20000)", rusqlite::params![copy,TEMPLATE,AGENT])?;
        tx.execute("INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq,version,approved_card_id,serving_install_id)
                    VALUES (?1,?2,?3,'on',1,1,'legacy-copy-card','legacy-copy-install')",
                   rusqlite::params![copy,TEMPLATE,AGENT])?;
        Ok(())
    }).unwrap();

    let check_finding = |generation, from_version, to_version| {
        let findings = f.diagnostics();
        let finding = findings
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["key"] == "package_kind_changed")
            .unwrap();
        assert_eq!(
            finding["samples"],
            json!([{"generation":generation,"package":TEMPLATE,
            "from_version":from_version,"to_version":to_version}])
        );
    };
    let copy_version = |generation| {
        ensure(
            &f.module,
            json!({"package":TEMPLATE,"agent_id":AGENT,"generation":generation}),
        )
        .unwrap()["version"]
            .clone()
    };
    install(&f, 2);
    check_finding(2, 1, 2);
    assert_eq!(copy_version(1), 1);
    let instance = start(&f, TEMPLATE, 1).unwrap();
    for version in [3, 4] {
        f.generation(i64::from(version), vec![parameterless(version)]);
        f.apply().unwrap();
        check_finding(3, 2, 3);
        let error = ensure(
            &f.module,
            json!({"package":TEMPLATE,"agent_id":other,"generation":1}),
        )
        .unwrap_err();
        assert_eq!(error.code, "package_has_params");
    }
    assert_eq!(copy_version(2), 1);
    assert_eq!(
        start(&f, TEMPLATE, 2).unwrap_err().code,
        "package_not_template"
    );
    let live = f.module.rt.live_instances().unwrap();
    assert_eq!(live["instances"][0]["flow_id"], instance["flow_id"]);
    assert_eq!(live["instances"][0]["version"], 2);
    assert!(f.consent.cards().is_empty());
}

#[test]
fn catalog_templates_use_canonical_id_and_keep_version_until_renewed() {
    let f = Fixture::new();
    install(&f, 1);
    let started_at = f.module.rt.config().clock.now_ms();
    let event = |flow: &str, offset, kind: &str, version| {
        (
            flow.to_owned(),
            started_at + offset,
            kind.to_owned(),
            version,
        )
    };
    let mut request = params(TEMPLATE, 1);
    request.as_object_mut().unwrap().remove("agent_id");
    let caller = Caller::Agent {
        agent_id: AGENT.into(),
        scope_ref: "scope_test".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    };
    let first = f
        .module
        .handle(&caller, "flow.instantiate", request)
        .unwrap();
    let first_id = first["flow_id"].as_str().unwrap();
    assert_eq!(
        first_id,
        basal_core::templates::instance_id(TEMPLATE, AGENT, &json!({"count":1}))
    );
    assert_eq!(first["version"], 1);
    install(&f, 2);
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"][0]["version"],
        1
    );
    assert_eq!(events(&f), [event(first_id, 0, "flow_instance_created", 1)]);

    for (version, code) in [(1, "version_not_approved"), (99, "not_found")] {
        let mut request = params(TEMPLATE, 2);
        request["version"] = json!(version);
        let error = f
            .module
            .handle(&Caller::Core, "flow.instantiate", request)
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.detail.unwrap()["reason"], "not_installed");
    }
    let next = start(&f, TEMPLATE, 2).unwrap();
    let next_id = next["flow_id"].as_str().unwrap();
    assert_eq!(next["version"], 2);
    let renewed = start(&f, TEMPLATE, 1).unwrap();
    assert_eq!(renewed["flow_id"], first_id);
    assert_eq!(renewed["version"], 2);
    assert_eq!(uses(&f), [(1, "set".into(), TEMPLATE.into(), AGENT.into())]);

    f.module
        .handle(&caller, "flow.instance.end", json!({"flow_id":next_id}))
        .unwrap();
    assert_eq!(
        uses(&f).len(),
        1,
        "the renewed instance still uses the template"
    );
    f.generation(3, vec![]);
    f.activate();
    f.apply().unwrap();
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
    assert_eq!(
        uses(&f),
        [
            (1, "set".into(), TEMPLATE.into(), AGENT.into()),
            (2, "clear".into(), TEMPLATE.into(), AGENT.into())
        ]
    );
    let mut expected = [
        event(first_id, 0, "flow_instance_created", 1),
        event(next_id, 0, "flow_instance_created", 2),
        event(first_id, 1, "flow_instance_extended", 2),
        event(next_id, 1, "flow_instance_ended", 2),
        event(first_id, 2, "flow_instance_ended", 2),
    ];
    expected.sort();
    assert_eq!(events(&f), expected);
}

fn two_live_reminders(f: &Fixture) -> Vec<String> {
    let other = "agent_fedcba9876543210";
    f.catalog.mock.add_agent(other);
    let mut ids = Vec::new();
    for agent in [AGENT, other] {
        let mut request = params(TEMPLATE, 1);
        request["agent_id"] = json!(agent);
        let started = f
            .module
            .handle(&Caller::Core, "flow.instantiate", request)
            .unwrap();
        ids.push(started["flow_id"].as_str().unwrap().to_owned());
    }
    ids.sort();
    ids
}

fn assert_reminders_live(f: &Fixture, ids: &[String]) {
    assert_eq!(f.installed(), [(TEMPLATE.into(), 6)]);
    let live = f.module.rt.live_instances().unwrap();
    let mut live: Vec<_> = live["instances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|instance| instance["flow_id"].as_str().unwrap().to_owned())
        .collect();
    live.sort();
    assert_eq!(live, ids);
    assert_eq!(
        events(f),
        ids.iter()
            .map(|id| (
                id.clone(),
                FIXTURE_START_MS,
                "flow_instance_created".into(),
                6
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        uses(f).iter().map(|row| row.1.as_str()).collect::<Vec<_>>(),
        ["set", "set"]
    );
}

fn start_catalog_worker(f: &Fixture) -> Worker {
    Worker::start(&f.module, f.entorhinal.clone(), None)
}

fn pause_catalog_read(f: &Fixture) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (entered, observed) = std::sync::mpsc::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    assert!(
        f.entorhinal
            .delayed_read
            .lock()
            .unwrap()
            .replace((entered, paused))
            .is_none()
    );
    (observed, resume)
}

fn read_entered(entered: std::sync::mpsc::Receiver<()>) {
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
}

fn startup_reminder_archive(f: &Fixture) -> Value {
    let mut manifest = template_manifest(TEMPLATE, 6);
    // Keep the first reminder fire beyond the startup window so advancing
    // the clock tests catalog removal without also starting a scheduled run.
    manifest["trigger"]["schedule"]["interval"] = json!("10m");
    f.version(ITEM, "6.0.0", manifest, "return 6;")
}

fn install_startup_reminders(f: &Fixture) -> Vec<String> {
    f.generation(6, vec![startup_reminder_archive(f)]);
    f.apply().unwrap();
    two_live_reminders(f)
}

#[test]
fn catalog_templates_startup_ready_omission_then_restore_keeps_both_reminders() {
    let f = Fixture::new();
    install(&f, 6);
    let ids = two_live_reminders(&f);
    f.activate();
    let active = f.entorhinal.generation.lock().unwrap()["active"].clone();
    f.generation(1042, vec![]);
    f.entorhinal.generation.lock().unwrap()["active"] = active.clone();
    let f = f.restart();
    f.apply().unwrap();
    assert_reminders_live(&f, &ids);
    assert_eq!(
        f.module
            .rt
            .catalog_progress()
            .unwrap()
            .committed_id
            .as_deref(),
        Some("generation:install:fixture-1042")
    );

    f.generation(1043, vec![archive(&f, 6)]);
    f.entorhinal.generation.lock().unwrap()["active"] = active;
    f.apply().unwrap();
    assert_reminders_live(&f, &ids);
}

#[test]
fn catalog_templates_superseding_ready_generation_preserves_live_reminders() {
    let f = Fixture::new();
    f.generation(1, vec![]);
    f.apply().unwrap();
    f.activate();
    let active = f.entorhinal.generation.lock().unwrap()["active"].clone();

    f.generation(2, vec![archive(&f, 6)]);
    f.entorhinal.generation.lock().unwrap()["active"] = active.clone();
    f.apply().unwrap();
    let ids = two_live_reminders(&f);
    assert_reminders_live(&f, &ids);

    f.generation(3, vec![archive(&f, 6)]);
    f.entorhinal.generation.lock().unwrap()["active"] = active;
    f.apply().unwrap();
    assert_reminders_live(&f, &ids);
    assert_eq!(
        f.module
            .rt
            .catalog_progress()
            .unwrap()
            .committed_id
            .as_deref(),
        Some("generation:install:fixture-3")
    );
}

#[test]
fn catalog_templates_startup_hold_lets_active_omission_recover() {
    let f = Fixture::new();
    let ids = install_startup_reminders(&f);
    f.activate();
    let f = f.restart();

    let (startup, release_startup) = pause_catalog_read(&f);
    let worker = start_catalog_worker(&f);
    read_entered(startup);
    let clock = &f.module.rt.config().clock;
    clock.advance(5_000);
    f.generation(1043, vec![]);
    f.activate();
    let omitted = f.entorhinal.generation.lock().unwrap()["active"].clone();
    let (omission, release_omission) = pause_catalog_read(&f);
    worker.wake().marker();
    release_startup.send(()).unwrap();
    read_entered(omission);

    f.generation(1044, vec![startup_reminder_archive(&f)]);
    f.entorhinal.generation.lock().unwrap()["active"] = omitted;
    let (restoring, release_restoring) = pause_catalog_read(&f);
    worker.wake().marker();
    release_omission.send(()).unwrap();
    read_entered(restoring);
    assert_reminders_live(&f, &ids);

    f.activate();
    let (recheck, release_recheck) = pause_catalog_read(&f);
    clock.advance(115_000);
    release_restoring.send(()).unwrap();
    read_entered(recheck);
    release_recheck.send(()).unwrap();
    drop(worker);
    assert_eq!(
        f.module
            .rt
            .catalog_progress()
            .unwrap()
            .committed_id
            .as_deref(),
        Some("generation:install:fixture-1044")
    );
    assert_reminders_live(&f, &ids);
}

#[test]
fn catalog_templates_startup_hold_rechecks_and_detaches_a_real_uninstall() {
    let f = Fixture::new();
    let ids = install_startup_reminders(&f);
    f.generation(1042, vec![]);
    f.apply().unwrap();
    assert_reminders_live(&f, &ids);

    f.activate();
    let f = f.restart();
    let (startup, release_startup) = pause_catalog_read(&f);
    let worker = start_catalog_worker(&f);
    read_entered(startup);
    // Let the first refresh finish before advancing the clock. The checkpoint
    // read has no active snapshot, so only the timed read can detach.
    let active_omission = std::mem::replace(
        &mut *f.entorhinal.generation.lock().unwrap(),
        json!({"generation":1042,"ready":[],"active":null,"locked":[]}),
    );
    let (checkpoint, release_checkpoint) = pause_catalog_read(&f);
    worker.wake().marker();
    release_startup.send(()).unwrap();
    read_entered(checkpoint);
    assert_reminders_live(&f, &ids);

    *f.entorhinal.generation.lock().unwrap() = active_omission;
    let (recheck, release_recheck) = pause_catalog_read(&f);
    let clock = &f.module.rt.config().clock;
    clock.advance(120_000);
    let now = clock.now_ms();
    release_checkpoint.send(()).unwrap();
    read_entered(recheck);
    release_recheck.send(()).unwrap();
    drop(worker);
    assert!(f.installed().is_empty());
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
    f.apply().unwrap();
    let expected: Vec<_> = ids
        .iter()
        .flat_map(|id| {
            [
                (id.clone(), now - 120_000, "flow_instance_created".into(), 6),
                (id.clone(), now, "flow_instance_ended".into(), 6),
            ]
        })
        .collect();
    assert_eq!(events(&f), expected);
    assert_eq!(
        uses(&f)
            .iter()
            .map(|row| row.1.as_str())
            .collect::<Vec<_>>(),
        ["set", "set", "clear", "clear"]
    );
    f.module.rt.store().read(|c| {
        for id in &ids {
            let recorded: bool = c.query_row(
                "SELECT f.removed=1 AND f.removed_by IS NULL AND f.removed_at=?2 AND f.approved_version=6
                     AND t.current_version=6 AND t.expiry_notified=0
                     AND s.state='disabled' AND s.updated_at=?2 AND s.next_due_ms>?2
                     AND e.retry_at=?2 AND json_type(e.body,'$.next_fire_at_ms')='null'
                 FROM flows f JOIN template_instances t USING(flow_id) JOIN schedules s USING(flow_id)
                 JOIN template_event_outbox e USING(flow_id) WHERE f.flow_id=?1 AND e.seq=?2",
                rusqlite::params![id, now], |r| r.get(0),
            )?;
            assert!(recorded, "both reminders must have the same normal catalog removal record");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn catalog_templates_first_omission_after_startup_hold_detaches_immediately() {
    let f = Fixture::new();
    let ids = install_startup_reminders(&f);
    f.activate();
    let f = f.restart();

    let (startup, release_startup) = pause_catalog_read(&f);
    let worker = start_catalog_worker(&f);
    read_entered(startup);
    f.module.rt.config().clock.advance(120_001);
    f.generation(1042, vec![]);
    f.activate();
    let (omission, release_omission) = pause_catalog_read(&f);
    worker.wake().marker();
    release_startup.send(()).unwrap();
    read_entered(omission);
    assert_reminders_live(&f, &ids);
    release_omission.send(()).unwrap();
    drop(worker);

    assert!(f.installed().is_empty());
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
    assert_eq!(
        events(&f)
            .iter()
            .filter(|row| row.2 == "flow_instance_ended")
            .count(),
        2
    );
}

#[test]
fn catalog_templates_active_omission_without_basal_keeps_reminders_after_hold() {
    let (f, ids, wake) = startup_omission(Some(json!(["prefrontal"])));
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    f.apply_with_wake(&wake).unwrap();
    assert_reminders_live(&f, &ids);
    let recheck = wake.pending.lock().unwrap().reconcile_at_ms;

    wake.clock.advance(STARTUP_OMISSION_HOLD_MS + 1);
    f.apply_with_wake(&wake).unwrap();
    assert_reminders_live(&f, &ids);
    assert_eq!(
        recheck, None,
        "no startup recheck is needed for an omission Basal must ignore"
    );
    let logs = logs.0.lock().unwrap();
    let skips: Vec<_> = logs
        .iter()
        .filter(|(level, fields)| {
            *level == tracing::Level::INFO && fields.contains("skipping catalog detach")
        })
        .collect();
    assert_eq!(skips.len(), 1, "{skips:?}");
    assert!(
        skips[0]
            .1
            .contains("generation_id=\"generation:install:fixture-1042\"")
    );
}

#[test]
fn catalog_templates_active_omission_with_empty_consumers_keeps_reminders_after_hold() {
    let (f, ids, wake) = startup_omission(Some(json!([])));
    wake.clock.advance(STARTUP_OMISSION_HOLD_MS + 1);
    f.apply_with_wake(&wake).unwrap();
    assert_reminders_live(&f, &ids);
}

#[test]
fn catalog_templates_active_omission_with_basal_or_unknown_consumers_obeys_hold() {
    for consumers in [
        Some(json!(["basal", "prefrontal"])),
        None,
        Some(json!(null)),
        Some(json!("prefrontal")),
        Some(json!(["prefrontal", 42])),
    ] {
        let (f, ids, wake) = startup_omission(consumers.clone());
        f.apply_with_wake(&wake).unwrap();
        assert_reminders_live(&f, &ids);

        wake.clock.advance(STARTUP_OMISSION_HOLD_MS + 1);
        f.apply_with_wake(&wake).unwrap();
        assert!(f.installed().is_empty(), "consumers: {consumers:?}");
        assert_eq!(
            f.module.rt.live_instances().unwrap()["instances"],
            json!([])
        );
    }
}

fn startup_omission(consumers: Option<Value>) -> (Fixture, Vec<String>, Wake) {
    let f = Fixture::new();
    let ids = install_startup_reminders(&f);
    f.generation(1042, vec![]);
    f.activate();
    if let Some(consumers) = consumers {
        f.entorhinal.generation.lock().unwrap()["active"]["consumers"] = consumers;
    }
    let f = f.restart();
    let clock = f.module.rt.config().clock.clone();
    let wake = Wake {
        hold_until_ms: Some(clock.now_ms() + STARTUP_OMISSION_HOLD_MS),
        clock,
        ..Wake::default()
    };
    (f, ids, wake)
}

#[test]
fn catalog_templates_revocation_inside_startup_hold_is_immediate() {
    let f = Fixture::new();
    install(&f, 6);
    let ids = two_live_reminders(&f);
    f.activate();
    let f = f.restart();

    let (startup, release_startup) = pause_catalog_read(&f);
    let worker = start_catalog_worker(&f);
    read_entered(startup);
    f.module.rt.config().clock.advance(1_000);
    {
        let mut reply = f.entorhinal.generation.lock().unwrap();
        reply["active"]["state"] = json!("degraded");
        reply["active"]["error"] = json!({"code":"pinned_revoked"});
        reply["active"]["consumers"] = json!(["prefrontal"]);
        reply["active"]["pinned_status"] =
            json!([{"name":ITEM,"version":"6.0.0","state":"revoked"}]);
    }
    let (revocation, release_revocation) = pause_catalog_read(&f);
    worker.wake().marker();
    release_startup.send(()).unwrap();
    read_entered(revocation);
    assert_reminders_live(&f, &ids);
    release_revocation.send(()).unwrap();
    drop(worker);

    assert_eq!(f.installed(), [(TEMPLATE.into(), 6)]);
    assert_eq!(
        f.module.rt.live_instances().unwrap()["instances"],
        json!([])
    );
    assert_eq!(
        events(&f)
            .iter()
            .filter(|row| row.2 == "flow_instance_ended")
            .count(),
        2
    );
    assert_eq!(start(&f, TEMPLATE, 2).unwrap_err().code, "version_revoked");
}
