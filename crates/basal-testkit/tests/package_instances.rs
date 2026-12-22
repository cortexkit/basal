mod common;

use basal_core::{ActivationEnd, Admission, Config, InstallGate, NoHooks, RunState};
use basal_proto::JsonText;
use basal_testkit::harness::{World, test_manifest};
use serde_json::{Value, json};
use std::sync::Arc;

const OWNER: &str = "agent_47120287c700722b";
fn manifest(version: u32) -> Value {
    let mut m = test_manifest();
    m["id"] = json!("dark-wake");
    m["version"] = json!(version);
    m["sinks"][0]["agent"] = json!("$self");
    m["status"] = json!(["$self"]);
    m["facts"]["targets"] = json!(["$self"]);
    m
}
fn runtime(world: &World, gate: InstallGate) -> basal_core::Runtime {
    world.catalog.add_named_agent(OWNER, "RenameMe");
    world
        .runtime(
            Arc::new(NoHooks),
            Config {
                install_gate: gate,
                auto_resume: false,
                ..common::config()
            },
        )
        .unwrap()
}
fn ensure(rt: &basal_core::Runtime, script: &str, version: u32, generation: i64) -> String {
    let mut manifest = manifest(version);
    basal_core::test_support::describe_test_upgrade(rt, &mut manifest, true);
    rt.register_approved_package_fixture(script, &manifest.to_string())
        .unwrap();
    rt.ensure_instance("dark-wake", version, OWNER, generation)
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
fn admit(rt: &basal_core::Runtime, id: &str, trigger: &str) -> String {
    let admission = rt.admit_trigger(id, trigger, JsonText::null()).unwrap();
    assert!(
        matches!(admission, Admission::Admitted { .. }),
        "{admission:?}"
    );
    admission.run_id().unwrap().to_owned()
}

#[test]
fn package_tool_policies_follow_the_runs_version_after_instance_upgrade() {
    let world = World::new("package-tool-policies");
    let rt = runtime(&world, InstallGate::Off);
    world.catalog.set_tool_contract(
        "mock",
        "echo",
        json!({"modes":["flow"],"capabilities":[cortexkit_llm_tools::classify::TAG]}),
    );
    let mut m = manifest(1);
    m["model_cost_usd"] = json!({"per_run":0.30,"usd":1,"window":"1h"});
    rt.register_approved_package_fixture("return 1", &m.to_string())
        .unwrap();
    let id = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    world
        .catalog
        .set_tool_contract("mock", "echo", json!({"modes":["flow"]}));
    m["version"] = json!(2);
    m["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    rt.register_approved_package_fixture("return 2", &m.to_string())
        .unwrap();
    rt.ensure_instance("dark-wake", 2, OWNER, 2).unwrap();
    let reads = world.catalog.tool_contract_reads().len();
    rt.store()
        .read(|conn| {
            let old = basal_core::classify_cost::load(conn, &id, 1)?;
            let new = basal_core::classify_cost::load(conn, &id, 2)?;
            let op = (String::from("mock"), String::from("echo"));
            assert_eq!(old[&op], basal_core::classify_cost::ToolPolicy::Classify);
            assert_eq!(new[&op], basal_core::classify_cost::ToolPolicy::Ordinary);
            Ok(())
        })
        .unwrap();
    assert_eq!(world.catalog.tool_contract_reads().len(), reads);
}

#[test]
fn self_grants_resolve_to_the_owner_and_sink_calls_carry_stable_id() {
    let world = World::new("pkg-resolution");
    let rt = runtime(&world, InstallGate::Core);
    let id = ensure(
        &rt,
        r#"
        await sink.digest('$self', 'digest');
        await sink.status(self.agent_id, 'status');
        const factsResult = await facts('$self');
        let foreign;
        try { await sink.digest('ALF', 'foreign'); } catch(e) { foreign = e.data.code; }
        return {identity:self, factsAgent:factsResult.agent, foreign};
    "#,
        1,
        1,
    );
    let run = admit(&rt, &id, "first");
    rt.set_test_flow_head_ready(&id, 1, true);
    let end = rt.resume(&run).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert_eq!(
        common::result(&rt.run(&run).unwrap()),
        json!({"identity":{"agent_id":OWNER},"factsAgent":OWNER,"foreign":"denied"})
    );
    assert!(world.mock.install_queries().is_empty());
    assert_eq!(world.mock.effects().len(), 2);
    for e in world.mock.effects() {
        let args: Value = serde_json::from_str(&e.args).unwrap();
        assert_eq!(args["agent"], OWNER);
        assert_eq!(args["flow_id"], id);
        assert_eq!(args["flow_version"], 1);
    }
}

#[test]
fn self_replays_from_admission_and_upgrade_keeps_kv_and_old_run_version() {
    let world = World::new("pkg-replay");
    let rt = runtime(&world, InstallGate::Core);
    let id = ensure(
        &rt,
        "await kv.set('identity', self.agent_id); await ops.call('mock','long',{}); return {identity:self, seen:await kv.get('identity')};",
        1,
        1,
    );
    let run = admit(&rt, &id, "first");
    rt.set_test_flow_head_ready(&id, 1, true);
    assert!(matches!(
        rt.resume(&run).unwrap(),
        ActivationEnd::Suspended { .. }
    ));
    ensure(
        &rt,
        "return {identity:self, seen:await kv.get('identity')};",
        2,
        2,
    );
    rt.set_test_flow_head_ready(&id, 2, true);
    assert_eq!(rt.run(&run).unwrap().flow_version, Some(1));
    // A corrupt mutable owner is not activation input: replay uses the snapshot.
    rt.store()
        .write(|tx| Ok(tx.execute("UPDATE flows SET owner='renamed' WHERE flow_id=?1", [&id])?))
        .unwrap();
    world.mock.complete_all();
    assert!(matches!(
        rt.resume(&run).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(
        common::result(&rt.run(&run).unwrap()),
        json!({"identity":{"agent_id":OWNER},"seen":OWNER})
    );
    rt.store()
        .write(|tx| {
            Ok(tx.execute(
                "UPDATE flows SET owner=?2 WHERE flow_id=?1",
                rusqlite::params![id, OWNER],
            )?)
        })
        .unwrap();
    let upgraded = admit(&rt, &id, "second");
    assert_eq!(rt.run(&upgraded).unwrap().flow_version, Some(2));
    assert!(matches!(
        rt.resume(&upgraded).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(common::result(&rt.run(&upgraded).unwrap())["seen"], OWNER);
    world.catalog.add_agent("agent_second");
    let other = rt
        .ensure_instance("dark-wake", 2, "agent_second", 1)
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let other_run = admit(&rt, &other, "first");
    rt.set_test_flow_head_ready(&other, 2, true);
    assert!(matches!(
        rt.resume(&other_run).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    assert_eq!(
        common::result(&rt.run(&other_run).unwrap())["seen"],
        Value::Null
    );
    assert!(world.mock.install_queries().is_empty());
}

#[test]
fn removed_instance_admits_nothing_and_cancels_at_next_activation_without_disabling() {
    let world = World::new("pkg-remove-run");
    let rt = runtime(&world, InstallGate::Off);
    let id = ensure(&rt, "await ops.call('mock','long',{}); return 1;", 1, 1);
    let run = admit(&rt, &id, "first");
    assert!(matches!(
        rt.resume(&run).unwrap(),
        ActivationEnd::Suspended { .. }
    ));
    let before = rt.flow(&id).unwrap();
    rt.remove_instance("dark-wake", OWNER, 2).unwrap();
    assert_eq!(rt.flow(&id).unwrap(), before);
    assert_eq!(
        rt.admit_trigger(&id, "removed", JsonText::null()).unwrap(),
        Admission::NotApproved
    );
    world.mock.complete_all();
    assert!(matches!(
        rt.resume(&run).unwrap(),
        ActivationEnd::Revoked { .. }
    ));
    assert_eq!(rt.run(&run).unwrap().state, RunState::Cancelled);
    assert_eq!(rt.flow(&id).unwrap(), before);
    assert!(rt.outbox().unwrap().is_empty());
    rt.ensure_instance("dark-wake", 1, OWNER, 3).unwrap();
    assert!(matches!(
        rt.admit_trigger(&id, "back", JsonText::null()).unwrap(),
        Admission::Admitted { .. }
    ));
}

#[test]
fn instance_local_revocation_does_not_mutate_package_bytes() {
    let world = World::new("pkg-local-revoke");
    let rt = runtime(&world, InstallGate::Core);
    let id = ensure(&rt, "return 1;", 1, 1);
    let run = admit(&rt, &id, "first");
    let before = rt.get_package("dark-wake", 1).unwrap();
    let flow_before = rt.flow(&id).unwrap().unwrap();
    assert!(
        rt.store()
            .write(|tx| basal_core::install::revoke(
                tx,
                &id,
                1,
                "operator revoked",
                rt.config().clock.now_ms()
            ))
            .unwrap()
    );
    assert!(matches!(
        rt.resume(&run).unwrap(),
        ActivationEnd::Revoked { .. }
    ));
    assert_eq!(rt.get_package("dark-wake", 1).unwrap(), before);
    let mut expected = flow_before.clone();
    expected.approved_version = None;
    assert_eq!(rt.flow(&id).unwrap().unwrap(), expected);
    assert!(matches!(
        rt.ensure_instance("dark-wake", 1, OWNER, 2),
        Err(basal_core::packages::PackageError::Refused { code, .. }) if code == "version_revoked"
    ));
    assert_eq!(rt.flow(&id).unwrap().unwrap(), expected);
    assert_eq!(
        rt.admit_trigger(&id, "revoked", JsonText::null()).unwrap(),
        Admission::NotApproved
    );
    assert!(rt.outbox().unwrap().is_empty());
    ensure(&rt, "return 2;", 2, 3);
    let upgraded = admit(&rt, &id, "upgraded");
    rt.set_test_flow_head_ready(&id, 2, true);
    assert!(matches!(
        rt.resume(&upgraded).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
    let mut expected = flow_before;
    expected.approved_version = Some(2);
    assert_eq!(rt.flow(&id).unwrap().unwrap(), expected);
}

/// A second SQLite connection observes the real writer lock, rather than a
/// flag pretending that the catalog was called outside a transaction.
struct WriterProbeCatalog {
    catalog: basal_host::MockCatalog,
    store_path: std::path::PathBuf,
    lookups: std::sync::atomic::AtomicUsize,
    on_lookup: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl WriterProbeCatalog {
    fn assert_writer_free(&self, read: &str) {
        let conn = basal_core::sqlite::open(&self.store_path).unwrap();
        conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        assert!(
            conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;").is_ok(),
            "{read} must not hold the SQLite writer"
        );
    }
}

impl basal_host::Catalog for WriterProbeCatalog {
    fn project_folders(&self) -> Result<Vec<String>, basal_host::transport::WireError> {
        self.assert_writer_free("reading the project folders");
        self.catalog.project_folders()
    }
    fn supports_flow_scopes(&self, module: &str) -> bool {
        self.catalog.supports_flow_scopes(module)
    }
    fn supports_flow_calls(&self, module: &str) -> bool {
        self.catalog.supports_flow_calls(module)
    }
    fn flow_operations(
        &self,
        module: &str,
    ) -> Result<Option<Vec<String>>, basal_host::transport::WireError> {
        self.catalog.flow_operations(module)
    }
    fn event(&self, module: &str, name: &str, version: u32) -> Option<basal_host::EventDecl> {
        self.catalog.event(module, name, version)
    }
    fn op(&self, module: &str, op: &str) -> Option<basal_host::OpDecl> {
        self.catalog.op(module, op)
    }
    fn agent_known(&self, agent: &str) -> Result<bool, basal_host::transport::WireError> {
        self.catalog.agent_known(agent)
    }
    fn agent_id(&self, agent: &str) -> Result<Option<String>, basal_host::transport::WireError> {
        self.assert_writer_free("agent lookup");
        self.lookups
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(before_reply) = self.on_lookup.lock().unwrap().take() {
            before_reply();
        }
        self.catalog.agent_id(agent)
    }
    fn resolve_agents(
        &self,
        agents: &[&str],
    ) -> Result<Vec<Option<String>>, basal_host::transport::WireError> {
        self.catalog.resolve_agents(agents)
    }
}

#[test]
fn instance_agent_lookup_leaves_the_sqlite_writer_available() {
    let world = World::new("pkg-lookup-lock");
    world.catalog.add_named_agent(OWNER, "RenameMe");
    let store = Arc::new(basal_core::Store::open(world.store_path(), world.durability).unwrap());
    let catalog = Arc::new(WriterProbeCatalog {
        catalog: world.catalog.clone(),
        store_path: world.store_path(),
        lookups: std::sync::atomic::AtomicUsize::new(0),
        on_lookup: Default::default(),
    });
    let rt = {
        let runtime = basal_core::Runtime::new(
            store,
            Arc::new(world.mock.clone()),
            catalog.clone(),
            Arc::new(NoHooks),
            None,
            Config {
                auto_resume: false,
                ..common::config()
            },
        )
        .expect("runtime startup");
        runtime.retain_detail_for_test().expect("rig inspection");
        runtime
    };
    rt.register_approved_package_fixture("return 1;", &manifest(1).to_string())
        .unwrap();
    let first = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap();
    assert_eq!(rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap(), first);
    assert_eq!(catalog.lookups.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn project_folder_reads_leave_the_sqlite_writer_available() {
    let world = World::new("pkg-projects-lock");
    world.catalog.add_agent(OWNER);
    let catalog = Arc::new(WriterProbeCatalog {
        catalog: world.catalog.clone(),
        store_path: world.store_path(),
        lookups: Default::default(),
        on_lookup: Default::default(),
    });
    let clock = basal_core::Clock::manual(1_777_593_600_000);
    let rt = basal_core::Runtime::new(
        Arc::new(basal_core::Store::open(world.store_path(), world.durability).unwrap()),
        Arc::new(world.mock.clone()),
        catalog,
        Arc::new(NoHooks),
        Some(world.source.clone()),
        Config {
            auto_resume: false,
            install_gate: InstallGate::Off,
            clock: clock.clone(),
            ..common::config()
        },
    )
    .unwrap();
    let site = world.dir.join("site");
    std::fs::create_dir(&site).unwrap();
    world.catalog.set_project_folders(&[&site]);
    let mut template = manifest(1);
    template["id"] = json!("watch");
    template["params"] = json!({"path":{"type":"path","under":["$projects"]}});
    template["fs"] = json!({"read":["$params.path"]});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    rt.register_approved_package_fixture(
        "return (await fs.stat(params.path)).exists;",
        &template.to_string(),
    )
    .unwrap();
    let values = json!({"path":site.join("report.txt")});
    let instance = rt.instantiate("watch", 1, OWNER, &values, "1h").unwrap();
    assert_eq!(world.catalog.project_folder_reads(), 1);
    // A run after the list has aged reads it again.
    clock.advance(60_000);
    let run = admit(&rt, instance["flow_id"].as_str().unwrap(), "later");
    let end = rt.resume(&run).unwrap();
    assert!(
        matches!(&end, ActivationEnd::Succeeded { value } if value == "false"),
        "{end:?}"
    );
    assert_eq!(world.catalog.project_folder_reads(), 2);
}

#[test]
fn package_gate_rechecks_eligibility_after_registry_read_before_instance_writes() {
    let world = World::new("package-gate-revoke-during-lookup");
    world.catalog.add_agent(OWNER);
    let store = Arc::new(basal_core::Store::open(world.store_path(), world.durability).unwrap());
    let catalog = Arc::new(WriterProbeCatalog {
        catalog: world.catalog.clone(),
        store_path: world.store_path(),
        lookups: Default::default(),
        on_lookup: Default::default(),
    });
    let rt = basal_core::Runtime::new(
        store.clone(),
        Arc::new(world.mock.clone()),
        catalog.clone(),
        Arc::new(NoHooks),
        None,
        Config {
            auto_resume: false,
            ..common::config()
        },
    )
    .unwrap();
    let mut package = manifest(1);
    package["trigger"] = json!({"schedule":{"interval":"1h"}});
    let mut template = package.clone();
    template["id"] = json!("watch");
    template["params"] = json!({});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1h"});
    for m in [&package, &template] {
        rt.register_approved_package_fixture("return 1;", &m.to_string())
            .unwrap();
    }
    let configure_revoke = |package| {
        let store = store.clone();
        let now = rt.config().clock.now_ms();
        *catalog.on_lookup.lock().unwrap() = Some(Box::new(move || {
            assert!(
                store
                    .write(|tx| basal_core::install::revoke(tx, package, 1, "racing revoke", now))
                    .unwrap()
            );
        }));
    };
    configure_revoke("watch");
    let refused = rt
        .instantiate("watch", 1, OWNER, &json!({}), "1h")
        .unwrap_err();
    assert!(
        matches!(refused, basal_core::templates::TemplateError::Refused(e) if e.code == "version_revoked")
    );
    let first = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap();
    configure_revoke("dark-wake");
    let refused = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap_err();
    assert!(matches!(
        refused,
        basal_core::packages::PackageError::Refused {
            code: "version_revoked",
            ..
        }
    ));
    let id = first["flow_id"].as_str().unwrap();
    assert_eq!(rt.flow(id).unwrap().unwrap().approved_version, None);
    store
        .read(|conn| {
            for table in ["template_instances", "template_event_outbox"] {
                let count: u32 =
                    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                assert_eq!(count, 0, "{table}");
            }
            let active: u32 = conn.query_row(
                "SELECT count(*) FROM schedules WHERE state='active'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(active, 0);
            Ok(())
        })
        .unwrap();
}

#[test]
fn removed_instance_schedule_pauses_and_resumes_without_catch_up() {
    let world = World::new("pkg-schedule-removal");
    let start: jiff::Timestamp = "2026-05-01T00:00:00Z".parse().unwrap();
    let clock = basal_core::Clock::manual(start.as_millisecond());
    world.catalog.add_named_agent(OWNER, "RenameMe");
    let rt = world
        .runtime(
            Arc::new(NoHooks),
            Config {
                clock: clock.clone(),
                auto_resume: false,
                ..common::config()
            },
        )
        .unwrap();
    let mut m = manifest(1);
    m["trigger"] = json!({"schedule":{"interval":"15m"}});
    rt.register_approved_package_fixture("return trigger;", &m.to_string())
        .unwrap();
    let id = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let scheduler = rt.scheduler().unwrap();
    let before = rt.flow(&id).unwrap();
    rt.remove_instance("dark-wake", OWNER, 2).unwrap();
    assert_eq!(rt.flow(&id).unwrap(), before);
    for minute in [15, 30, 45, 60] {
        clock.set(start.as_millisecond() + minute * 60_000);
        let tick = scheduler.tick().unwrap();
        assert!(
            tick.planned.is_empty() && tick.admitted.is_empty() && tick.waiting == 0,
            "{tick:?}"
        );
        assert!(scheduler.dropped().unwrap().is_empty());
    }
    clock.set(start.as_millisecond() + 65 * 60_000);
    rt.ensure_instance("dark-wake", 1, OWNER, 3).unwrap();
    assert_eq!(rt.flow(&id).unwrap(), before);
    let resumed = scheduler.schedule(&id).unwrap().unwrap();
    assert_eq!(resumed.anchor, start);
    assert_eq!(
        resumed.next_due.unwrap().as_millisecond(),
        start.as_millisecond() + 75 * 60_000
    );
    assert!(scheduler.tick().unwrap().admitted.is_empty());
    clock.set(start.as_millisecond() + 75 * 60_000);
    let tick = scheduler.tick().unwrap();
    assert_eq!(tick.new_runs().len(), 1);
    let run = rt.run(tick.new_runs()[0]).unwrap();
    let trigger: Value = serde_json::from_str(run.trigger.as_str()).unwrap();
    assert_eq!(
        trigger,
        json!({"kind":"schedule","due":"2026-05-01T01:15:00Z"})
    );
    assert!(scheduler.dropped().unwrap().is_empty());

    // Neither removal nor reconciliation can undo an operator's disable.
    rt.disable_flow(&id, &basal_core::Actor::Operator("operator".into()), "stop")
        .unwrap();
    let disabled = rt.flow(&id).unwrap();
    rt.remove_instance("dark-wake", OWNER, 4).unwrap();
    clock.set(start.as_millisecond() + 120 * 60_000);
    rt.ensure_instance("dark-wake", 1, OWNER, 5).unwrap();
    assert_eq!(rt.flow(&id).unwrap(), disabled);
    assert_eq!(
        scheduler.schedule(&id).unwrap().unwrap().state,
        basal_core::schedule::ScheduleState::Disabled
    );
    assert!(scheduler.tick().unwrap().admitted.is_empty());
    assert!(scheduler.dropped().unwrap().is_empty());

    // Enabling while removed changes the flow's brake, not its membership.
    rt.remove_instance("dark-wake", OWNER, 6).unwrap();
    rt.enable_flow(&id).unwrap();
    clock.set(start.as_millisecond() + 180 * 60_000);
    let tick = scheduler.tick().unwrap();
    assert!(tick.planned.is_empty() && tick.admitted.is_empty());
    assert!(scheduler.dropped().unwrap().is_empty());
    rt.ensure_instance("dark-wake", 1, OWNER, 7).unwrap();
    assert_eq!(
        scheduler
            .schedule(&id)
            .unwrap()
            .unwrap()
            .next_due
            .unwrap()
            .as_millisecond(),
        start.as_millisecond() + 195 * 60_000
    );
}

#[test]
fn generation_and_instance_changes_roll_back_together_and_survive_restart() {
    let world = World::new("pkg-atomic");
    let rt = runtime(&world, InstallGate::Off);
    rt.register_approved_package_fixture("return 1;", &manifest(1).to_string())
        .unwrap();
    let id = basal_core::packages::instance_id("dark-wake", OWNER);
    rt.store().write(|tx| Ok(tx.execute_batch("CREATE TRIGGER fail_generation BEFORE INSERT ON instance_generations BEGIN SELECT RAISE(ABORT,'write failed'); END;")?)).unwrap();
    assert!(rt.ensure_instance("dark-wake", 1, OWNER, 1).is_err());
    assert!(rt.flow(&id).unwrap().is_none());
    rt.store()
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail_generation")?))
        .unwrap();
    let reply = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap();
    rt.store().write(|tx| Ok(tx.execute_batch("CREATE TRIGGER fail_generation BEFORE INSERT ON instance_generations BEGIN SELECT RAISE(ABORT,'write failed'); END;")?)).unwrap();
    assert!(rt.remove_instance("dark-wake", OWNER, 2).is_err());
    assert!(
        !rt.store()
            .read(|c| basal_core::packages::removed(c, &id))
            .unwrap()
    );
    rt.store()
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail_generation")?))
        .unwrap();
    drop(rt);
    let rt = runtime(&world, InstallGate::Off);
    assert_eq!(rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap(), reply);
    assert!(rt.remove_instance("dark-wake", OWNER, 0).is_err());
}

#[test]
fn schedules_and_resource_windows_stay_per_instance_across_changes() {
    let world = World::new("pkg-state");
    let rt = runtime(&world, InstallGate::Off);
    for version in [1, 2] {
        let mut m = manifest(version);
        m["trigger"] = json!({"schedule":{"interval":"15m"}});
        basal_core::test_support::describe_test_upgrade(&rt, &mut m, true);
        rt.register_approved_package_fixture("return 1;", &m.to_string())
            .unwrap();
    }
    let id = rt.ensure_instance("dark-wake", 1, OWNER, 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    rt.store().write(|tx| {
        tx.execute("INSERT INTO token_windows(flow_id,window_ms,window_start,reserved) VALUES (?1,60000,0,17)",[&id])?;
        tx.execute("INSERT INTO rate_windows(flow_id,window_ms,window_start,runs,dispatches) VALUES (?1,60000,0,3,5)",[&id])?;
        Ok(())
    }).unwrap();
    rt.disable_flow(&id, &basal_core::Actor::Runtime, "stop")
        .unwrap();
    let schedule = rt
        .store()
        .read(|c| basal_core::schedule::table::load(c, &id))
        .unwrap();
    rt.ensure_instance("dark-wake", 1, OWNER, 2).unwrap();
    assert_eq!(
        rt.store()
            .read(|c| basal_core::schedule::table::load(c, &id))
            .unwrap(),
        schedule
    );
    rt.remove_instance("dark-wake", OWNER, 3).unwrap();
    assert_eq!(
        rt.store()
            .read(|c| basal_core::schedule::table::load(c, &id))
            .unwrap(),
        schedule
    );
    rt.ensure_instance("dark-wake", 2, OWNER, 4).unwrap();
    rt.ensure_instance("dark-wake", 1, OWNER, 5).unwrap();
    assert!(!rt.flow(&id).unwrap().unwrap().enabled);
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT reserved FROM token_windows WHERE flow_id=?1",
                    [&id],
                    |r| r.get::<_, i64>(0)
                )?,
                17
            );
            assert_eq!(
                c.query_row(
                    "SELECT runs,dispatches FROM rate_windows WHERE flow_id=?1",
                    [&id],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
                )?,
                (3, 5)
            );
            assert_eq!(
                c.query_row(
                    "SELECT COUNT(*) FROM installs WHERE flow_id=?1",
                    [&id],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}
