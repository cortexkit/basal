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
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW_INSTALL_ID: &str = "0123456789abcdef0123456789abcdef";

fn start(dir: &Path, consent: MockConsent) -> Module {
    let catalog = MockCatalog::standard();
    catalog.add_named_agent(AGENT, "Test persona agent");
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
