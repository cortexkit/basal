mod common;

use std::{path::Path, sync::Arc};

use basal_core::{Clock, Config, Durability, InstallGate, NoHooks, agent_move};
use basal_host::{MockCatalog, MockConsent, mock::MockHost};
use basal_module::{
    caller::Caller,
    dryrun::DryRunConfig,
    module::{Hosts, Module, ModuleConfig},
    pool::{PoolConfig, ProcessSpawner},
    process::WorkerLaunch,
    unconfigured::NoWaitingTransport,
};
use serde_json::{Value, json};

const PACKAGE: &str = "restored-persona";
const PERSONA: &str = "test.persona-1";
const AGENT: &str = "agent_47120287c700722b";
const RESTORE_PAUSED_AGENT: &str = "agent_0000000000000032";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW_INSTALL_ID: &str = "0123456789abcdef0123456789abcdef";

fn start(dir: &Path, consent: MockConsent) -> Module {
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(AGENT, "Test persona agent");
    catalog.add_named_agent(RESTORE_PAUSED_AGENT, "Other persona agent");
    let mut pool = PoolConfig::new("missing", WorkerLaunch::Plain);
    pool.warm_spares = 0;
    let spawner = Arc::new(ProcessSpawner::new(&pool));
    Module::start(
        ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: Clock::manual(common::T0),
                install_gate: InstallGate::Off,
                ..Config::default()
            },
            pool,
            engine: Default::default(),
            dry_run: DryRunConfig::new(dir.join("dry-run")),
        },
        Hosts {
            transport: Arc::new(NoWaitingTransport),
            host: Arc::new(MockHost::new()),
            catalog: Arc::new(catalog),
            consent: Arc::new(consent),
            hooks: Arc::new(NoHooks),
        },
        spawner,
    )
    .unwrap()
}

fn persona() -> Value {
    json!({"id":PERSONA,"digest":"a".repeat(64),"source":{"kind":"person"}})
}

fn register(module: &Module, manifest: &Value) -> Value {
    module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":"return 1;","manifest":manifest.to_string(),"persona":persona()}),
        )
        .unwrap()
}

fn switch(module: &Module, on: bool) -> Value {
    module
        .handle(
            &Caller::Operator,
            "flow.persona.switch",
            json!({"package":PACKAGE,"persona_id":PERSONA,"on":on}),
        )
        .unwrap()
}

fn card(module: &Module) -> (String, u32, String, Option<String>, Option<String>) {
    module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT state, attempt, install_id, rejected_reason, provider
                 FROM package_cards WHERE package=?1 AND version=2",
                [PACKAGE],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?)
        })
        .unwrap()
}

fn retire_package_card(module: &Module) {
    module
        .rt
        .store()
        .write(|tx| {
            // Mirror the production transaction's row for a copied, filed
            // package attempt. The ended card keeps its old install identity.
            tx.execute(
                "UPDATE package_approvals SET install_id=?2 WHERE package=?1 AND version=2",
                [PACKAGE, NEW_INSTALL_ID],
            )?;
            tx.execute(
                "UPDATE package_cards SET state='refused', decided_by='basal', decided_at=?2,
                   rejected_reason='backup_restored', provider=NULL, request=NULL,
                   statements=NULL, statements_expires_at_ms=NULL, disposition=NULL, sending=0
                 WHERE package=?1 AND version=2 AND state='pending'",
                rusqlite::params![PACKAGE, common::T0],
            )?;
            Ok(())
        })
        .unwrap();
}

fn set_home_wait(module: &Module, waiting: bool) {
    module
        .rt
        .store()
        .write(|tx| {
            let key = format!("restore.home.wait:{AGENT}");
            if waiting {
                tx.execute("INSERT INTO meta VALUES (?1,'restore')", [key])?;
            } else {
                tx.execute("DELETE FROM meta WHERE key=?1", [key])?;
            }
            Ok(())
        })
        .unwrap();
}

fn home_pending(error: basal_module::ops::OpError) {
    assert_eq!(error.code, "restore_pending");
    assert_eq!(error.message, "This Fonso's location is not yet confirmed.");
    assert_eq!(error.detail.unwrap()["retryable"], true);
}

#[test]
fn mixed_persona_switch_saves_the_choice_and_only_changes_runnable_copies() {
    let dir = common::scratch("persona-home-wait");
    let consent = MockConsent::new();
    let module = start(&dir, consent.clone());
    let mut manifest = json!({"id":PACKAGE,"version":1,"purpose":"Test restored persona requests.",
        "explanation":"Runs for the test agents on a timer.","trigger":{"schedule":{"interval":"15m"}}});
    assert_eq!(register(&module, &manifest)["approval"]["kind"], "persona");
    let [ready, waiting, restored] = ["BASAL", AGENT, RESTORE_PAUSED_AGENT].map(|agent| {
        module.rt.ensure_instance(PACKAGE, 1, agent, 1).unwrap();
        basal_core::packages::instance_id(PACKAGE, agent)
    });
    set_home_wait(&module, true);
    assert_eq!(switch(&module, true)["changed"], false);
    assert_eq!(switch(&module, false)["instances"], 3);
    module.rt.store().write(|tx| {
        tx.execute("UPDATE flows SET disabled_by='operator:restore',disabled_reason='restored' WHERE flow_id=?1", [&restored])?;
        Ok(())
    }).unwrap();
    let switched = switch(&module, true);
    assert_eq!(switched["changed"], true);
    assert_eq!(switched["instances"], 1);
    assert_eq!(switch(&module, true)["changed"], false);
    assert!(module.rt.flow(&ready).unwrap().unwrap().enabled);
    assert!(consent.cards().is_empty());
    let assert_off = || {
        for (flow, by) in [(&waiting, "persona-off"), (&restored, "operator:restore")] {
            let record = module.rt.flow(flow).unwrap().unwrap();
            assert!(!record.enabled);
            assert_eq!(record.disabled_by.as_deref(), Some(by));
        }
    };
    assert_off();

    manifest["version"] = json!(2);
    manifest["changes"] = json!("Adds a query.");
    manifest["ops"] = json!([{"module":"mock","op":"echo"}]);
    let reply = module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":"return 1;","manifest":manifest.to_string()}),
        )
        .unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(consent.cards().len(), 1);
    assert_off();

    assert!(module.rt.flow(&ready).unwrap().unwrap().enabled);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_home_wait_refuses_explicit_activation_without_saving_the_request() {
    let dir = common::scratch("persona-home-requests");
    let consent = MockConsent::new();
    let module = start(&dir, consent.clone());
    let mut manifest = json!({"id":PACKAGE,"version":1,"purpose":"Test restored persona requests.",
        "explanation":"Runs for the test agents on a timer.","trigger":{"schedule":{"interval":"15m"}},
        "params":{"label":{"type":"string","max_bytes":16,"default":"initial"}},
        "template":{"max_per_agent":1,"max_lifetime":"1d"}});
    assert_eq!(register(&module, &manifest)["approval"]["kind"], "persona");
    let copy = module.rt.ensure_instance(PACKAGE, 1, AGENT, 1).unwrap();
    let flow = copy["flow_id"].as_str().unwrap();
    manifest["id"] = json!("fresh-persona");
    assert_eq!(register(&module, &manifest)["approval"]["kind"], "persona");
    let fresh = basal_core::packages::instance_id("fresh-persona", AGENT);

    set_home_wait(&module, true);
    let handle = |caller: &Caller, method: &str, params| module.handle(caller, method, params);
    assert_eq!(
        handle(&Caller::Operator, "flow.disable", json!({"flow_id":flow})).unwrap()["changed"],
        true
    );
    let enable = || handle(&Caller::Operator, "flow.enable", json!({"flow_id":flow}));
    let refusal = enable().unwrap_err();
    assert_eq!(refusal.code, "restore_pending");
    assert_eq!(
        refusal.message,
        "Automations can't confirm that this Fonso lives on this computer, so this automation stays off."
    );
    assert_eq!(
        refusal.detail.unwrap()["causes"][0]["code"],
        "restore_home_unconfirmed"
    );

    let ensure = |agent| {
        handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({
                "package":"fresh-persona","version":1,"agent_id":agent,"generation":1,"persona":persona()
            }),
        )
    };
    home_pending(ensure(AGENT).unwrap_err());
    assert!(module.rt.flow(&fresh).unwrap().is_none());
    assert!(ensure("BASAL").unwrap()["flow_id"].is_string());

    let edit_params = || {
        handle(
            &common::agent(AGENT),
            "flow.instantiate",
            json!({
                "template":PACKAGE,"version":1,"params":{"label":"changed"},"expires_in":"1h"
            }),
        )
    };
    home_pending(edit_params().unwrap_err());
    let instantiate = || {
        handle(
            &Caller::Operator,
            "flow.instantiate",
            json!({
                "template":"fresh-persona","version":1,"agent_id":AGENT,"expires_in":"1h"
            }),
        )
    };
    home_pending(instantiate().unwrap_err());

    let install_manifest = json!({"id":"fresh-flow","version":1,"purpose":"Exercise an explicit install.",
        "explanation":"Exercises the restore wait before filing for an author.","trigger":{"schedule":{"interval":"1h"}}});
    home_pending(
        handle(
            &Caller::Operator,
            "flow.install",
            json!({
                "script":"return 1;","manifest":install_manifest.to_string(),"author":AGENT
            }),
        )
        .unwrap_err(),
    );
    assert!(module.rt.flow("fresh-flow").unwrap().is_none());
    assert!(consent.cards().is_empty());
    assert!(!module.rt.has_open_cards().unwrap());

    set_home_wait(&module, false);
    assert!(!module.rt.flow(flow).unwrap().unwrap().enabled);
    assert!(module.rt.flow(&fresh).unwrap().is_none());
    assert_eq!(enable().unwrap()["changed"], true);
    assert_eq!(edit_params().unwrap()["params"]["label"], "changed");
    assert_eq!(ensure(AGENT).unwrap()["flow_id"], fresh);

    set_home_wait(&module, true);
    assert_eq!(
        handle(
            &Caller::Core,
            "flow.instance.remove",
            json!({
                "package":"fresh-persona","agent_id":AGENT,"generation":2
            })
        )
        .unwrap()["generation"],
        2
    );
    assert!(
        module
            .rt
            .store()
            .read(|c| basal_core::packages::removed(c, &fresh))
            .unwrap()
    );
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_home_wait_allows_read_only_install_replay_but_not_new_or_unsent_cards() {
    use basal_core::{
        InstallRequest,
        cards::{Filing, FilingOrigin},
    };
    use basal_host::consent::InstallKind;

    let dir = common::scratch("restore-install-replay");
    let consent = MockConsent::new();
    let module = start(&dir, consent.clone());
    let request = |id, author, version| {
        let mut manifest = json!({"id":id,"version":version,"purpose":"Test explicit replay.",
            "explanation":"An automation with a conventional schedule.",
            "trigger":{"schedule":{"interval":"1h"}}});
        if version > 1 {
            manifest["changes"] = json!("Change the interval.");
            manifest["trigger"]["schedule"]["interval"] = json!("2h");
        }
        InstallRequest {
            script: "return 1;".into(),
            manifest: manifest.to_string(),
            author,
            loop_override: false,
        }
    };
    let approved = request("approved-flow", AGENT.into(), 1);
    let saved = module.rt.install(&approved).unwrap();
    module
        .rt
        .approve(&saved.flow_id, saved.version, &saved.code_hash, "fixture")
        .unwrap();
    let new = request("new-card", AGENT.into(), 1);
    module.rt.install(&new).unwrap();
    let unsent = request("unsent-card", AGENT.into(), 1);
    module.rt.install(&unsent).unwrap();
    let Filing::Send(attempt) = module
        .rt
        .begin_install_filing(
            InstallKind::Flow,
            "unsent-card",
            1,
            "cingulate",
            &Value::Null,
            FilingOrigin::LocalRequest { author: AGENT },
        )
        .unwrap()
    else {
        panic!("expected a reserved attempt")
    };
    assert!(
        module
            .rt
            .store_install_request(
                &attempt,
                &json!({"dedup_key":"unsent-test","binding":{}}),
                &[]
            )
            .unwrap()
    );
    set_home_wait(&module, true);

    let snapshot = || {
        module.rt.store().read(|c| Ok(c.query_row(
        "SELECT (SELECT json_group_array(json_array(flow_id,version,state,install_id,approval_ref)) FROM installs),
                (SELECT json_group_array(json_array(card_id,attempt,install_id,state,sending,send_result,request)) FROM install_cards),
                (SELECT count(*) FROM outbox)",
        [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)),
    )?)).unwrap()
    };
    let before = snapshot();
    let replay = |req: &InstallRequest| {
        module.handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":req.script,"manifest":req.manifest,"author":req.author}),
        )
    };
    let reply = replay(&approved).unwrap();
    assert_eq!(reply["state"], "approved");
    assert_eq!(reply["new"], false);
    assert_eq!(snapshot(), before);
    home_pending(replay(&new).unwrap_err());
    home_pending(replay(&unsent).unwrap_err());
    home_pending(replay(&request("new-card", "operator".into(), 2)).unwrap_err());
    assert_eq!(snapshot(), before, "no attempt or version changed");
    assert!(consent.cards().is_empty());
    assert!(
        module
            .rt
            .install(&request("unrelated-flow", "local:unverified".into(), 1))
            .unwrap()
            .new
    );

    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn copied_persona_cards_wait_for_registration_or_switch_after_restart_and_lift() {
    for via_switch in [true, false] {
        let dir = common::scratch(if via_switch {
            "persona-restore-switch"
        } else {
            "persona-restore-register"
        });
        let before = MockConsent::new();
        let module = start(&dir, before.clone());
        let base = json!({"id":PACKAGE,"version":1,"purpose":"Test restored persona requests.",
            "explanation":"Runs for the test agent on a timer.","trigger":{"schedule":{"interval":"15m"}}});
        assert_eq!(register(&module, &base)["approval"]["kind"], "persona");
        assert_eq!(
            module
                .handle(
                    &Caller::Core,
                    "flow.instance.ensure",
                    json!({"package":PACKAGE,"version":1,"agent_id":AGENT,"generation":1,"persona":persona()}),
                )
                .unwrap()["flow_id"],
            basal_core::packages::instance_id(PACKAGE, AGENT)
        );
        let mut pending = base;
        pending["version"] = json!(2);
        pending["changes"] = json!("Adds a query.");
        pending["ops"] = json!([{"module":"mock","op":"echo"}]);
        assert_eq!(register(&module, &pending)["outcome"], "card_raised");
        assert_eq!(before.cards().len(), 1);
        let (_, attempt, old_id, _, _) = card(&module);
        if via_switch {
            assert_eq!(switch(&module, false)["changed"], true);
        }
        module
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT, CUT, common::T0)?.unwrap();
                Ok(())
            })
            .unwrap();
        retire_package_card(&module);
        drop(module);

        let consent = MockConsent::new();
        let module = start(&dir, consent.clone());
        let check = || {
            assert_eq!(
                card(&module),
                (
                    "refused".into(),
                    attempt,
                    old_id.clone(),
                    Some("backup_restored".into()),
                    None
                )
            );
            assert!(consent.cards().is_empty());
            assert!(module.rt.restored_cards_to_send().unwrap().is_empty());
        };
        check();
        module.rt.recover_unprepared_install_attempts().unwrap();
        module.engine.pass().unwrap();
        check();

        module
            .rt
            .store()
            .write(|tx| agent_move::lift(tx, AGENT, CUT, common::T0))
            .unwrap();
        module.engine.pass().unwrap();
        check();

        if via_switch {
            let reply = switch(&module, true);
            assert_eq!(reply["cards"], json!([{"version":2,"outcome":"filed"}]));
        } else {
            assert_eq!(register(&module, &pending)["outcome"], "card_raised");
        }
        assert_eq!(consent.cards().len(), 1);
        let (state, fresh_attempt, fresh_id, reason, provider) = card(&module);
        assert_eq!(state, "pending");
        assert_eq!(fresh_attempt, attempt + 1);
        assert_ne!(fresh_id, old_id);
        assert!(reason.is_none());
        assert!(provider.is_some());
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
