//! Local policy and direct Cingulate approval through the production module.

mod common;
mod wire;

use std::sync::Arc;

use basal_core::{InstallGate, InstallRequest, NoHooks, Store, install};
use basal_host::Consent;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::core_host::CoreHost;
use basal_host::install_settings::{InstallMode, InstallSettings};
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use rusqlite::params;
use serde_json::{Value, json};
use subc_protocol::Principal;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use wire::Fake;

const FLOW: &str = "policy-flow";
const SCRIPT: &str = "return 1;";

fn head() -> Caller {
    Caller::Agent {
        agent_id: "ag_synapse".into(),
        scope_ref: wire::LIVE_SYNAPSE_SCOPES[0].into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    }
}

fn stamped_installer(agent: &str, kind: ScopeKind) -> Caller {
    let scope = ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        wire::LIVE_SYNAPSE_SCOPES[0],
        1,
        kind,
    )
    .with_owner_authorized(true)
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())));
    basal_module::caller::from_route(Some(&Principal::Direct), Some(&scope))
}

fn local_policy_manifest(id: &str, audience: Value) -> Value {
    let mut value: Value = serde_json::from_str(&audience_manifest(audience)).unwrap();
    value["id"] = json!(id);
    value
}

fn local_policy_install(f: &common::Fixture, caller: &Caller, manifest: &Value) -> Value {
    install_audience(f, caller, &manifest.to_string()).unwrap()
}

#[test]
fn local_policy_approves_attested_head_with_stable_id_and_no_card() {
    let f = common::fixture(
        "local-policy-self",
        common::Options {
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    f.module
        .install_settings_for_test()
        .apply(InstallSettings::default());
    let caller = stamped_installer("SYNAPSE", ScopeKind::Head);
    let manifest = local_policy_manifest("self-flow", json!({"kind":"agent","id":"SYNAPSE"}));
    let reply = local_policy_install(&f, &caller, &manifest);
    assert_eq!(reply["outcome"], "approved");
    assert_eq!(reply["new"], true);
    assert_eq!(reply["approval"], json!({"kind":"policy","rule":"self"}));
    assert_eq!(reply["card_id"], Value::Null);
    let stored: String = f.module.rt.store().read(|conn| Ok(conn.query_row(
        "SELECT install_id FROM installs WHERE flow_id='self-flow' AND version=1 AND state='approved'", [], |row| row.get(0),
    )?)).unwrap();
    assert!(!stored.is_empty());
    assert_eq!(reply["install_id"], stored);
    assert!(f.module.rt.cards("self-flow").unwrap().is_empty());
    assert!(f.consent.cards().is_empty());

    f.module.install_settings_for_test().unavailable();
    let repeat = local_policy_install(&f, &caller, &manifest);
    assert_eq!(repeat["outcome"], "approved");
    assert_eq!(repeat["new"], false);
    assert_eq!(repeat["install_id"], stored);
    assert!(f.consent.cards().is_empty());
}

#[test]
fn local_policy_other_callers_and_card_only_manifests_ask() {
    let f = common::fixture(
        "local-policy-ask",
        common::Options {
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    f.module
        .install_settings_for_test()
        .apply(InstallSettings::default());
    let audience = json!({"kind":"agent","id":"SYNAPSE"});
    let install = |caller: &Caller, manifest: Value| {
        let reply = f.module.handle(caller, "flow.install", json!({"script":SCRIPT,"manifest":manifest.to_string(),"author":if matches!(caller, Caller::Operator) { Some("SYNAPSE") } else { None }})).unwrap();
        assert_eq!(reply["outcome"], "card_raised", "{caller:?}, {manifest}");
    };
    for (id, caller) in [
        (
            "worker-flow",
            stamped_installer("SYNAPSE", ScopeKind::Worker),
        ),
        (
            "ephemeral-flow",
            stamped_installer("SYNAPSE", ScopeKind::Ephemeral),
        ),
        ("operator-flow", Caller::Operator),
        ("local-flow", Caller::Local),
        ("dev-app-flow", Caller::OperatorApp),
    ] {
        install(&caller, local_policy_manifest(id, audience.clone()));
    }
    let caller = stamped_installer("SYNAPSE", ScopeKind::Head);
    let mut fixed = local_policy_manifest("fixed-flow", audience.clone());
    fixed["sinks"][0] = json!({"kind":"room","room_id":"rm_fleet"});
    install(&caller, fixed);
    install(
        &caller,
        local_policy_manifest("global-flow", json!({"kind":"global"})),
    );
    f.module.install_settings_for_test().unavailable();
    install(&caller, local_policy_manifest("unavailable-flow", audience));
    assert_eq!(f.consent.cards().len(), 8);
}

/// "Don't ask" is meant for an automation that only reports to its Fonso.
#[test]
fn an_automation_that_reaches_further_than_its_fonso_needs_a_card() {
    let f = common::fixture(
        "local-policy-reach",
        common::Options {
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    f.module
        .install_settings_for_test()
        .apply(InstallSettings::default());
    let caller = stamped_installer("SYNAPSE", ScopeKind::Head);
    let folder = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let folder = folder
        .to_str()
        .unwrap()
        .trim_start_matches(r"\\?\")
        .to_owned();
    let cost = json!({"per_run":0.1,"usd":1.0,"window":"1d"});
    let send = json!([{"module":"mock","op":"echo"},{"module":"mock","op":"send"}]);
    for (id, field, value, why) in [
        (
            "writes",
            "fs",
            json!({"write":[folder]}),
            "It can write files on this computer.",
        ),
        (
            "reads",
            "fs",
            json!({"read":[folder]}),
            "It can read files on this computer.",
        ),
        (
            "reads-git",
            "git",
            json!({"read":[folder]}),
            "It can read files on this computer.",
        ),
        (
            "spends",
            "model_cost_usd",
            cost,
            "It can spend money on AI models.",
        ),
        (
            "changes",
            "ops",
            send,
            "It can change something through another part of CortexKit.",
        ),
    ] {
        let mut manifest = local_policy_manifest(id, json!({"kind":"agent","id":"SYNAPSE"}));
        manifest[field] = value;
        let reply = local_policy_install(&f, &caller, &manifest);
        assert_eq!(reply["outcome"], "card_raised", "{id}: {reply}");
        let cards = f.consent.cards();
        let card = cards.iter().find(|card| card.flow_id == id).unwrap();
        let card = format!("{:?}", card.fields["policy_facts"]);
        assert!(card.contains("Why you're asked"), "{id}: {card}");
        assert!(card.contains(why), "{id}: {card}");
    }
    let reports = local_policy_manifest("reports", json!({"kind":"agent","id":"SYNAPSE"}));
    let reply = local_policy_install(&f, &caller, &reports);
    assert_eq!(reply["outcome"], "approved", "{reply}");
}

#[test]
fn local_policy_precedence_is_per_setting_and_hosts_match_exactly() {
    let f = common::fixture(
        "local-policy-precedence",
        common::Options {
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    let settings = f.module.install_settings_for_test();
    let caller = stamped_installer("SYNAPSE", ScopeKind::Head);
    let with_host = |id, host| {
        let mut value = local_policy_manifest(id, json!({"kind":"agent","id":"SYNAPSE"}));
        value["net"] = json!({"fetch":[{"host":host}]});
        value
    };
    settings.apply(InstallSettings::default());
    assert_eq!(
        local_policy_install(&f, &caller, &with_host("default-host", "example.com"))["outcome"],
        "card_raised"
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES(?1,?2)",
                [
                    basal_core::install_policy::IMPORTED_INSTALL_SETTINGS_KEY,
                    r#"{"self":"ask","workspace":"allow","net_hosts":["example.com"]}"#,
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        local_policy_install(&f, &caller, &with_host("imported-ask", "example.com"))["outcome"],
        "card_raised"
    );
    settings.apply(InstallSettings {
        self_install: Some(InstallMode::Allow),
        ..Default::default()
    });
    assert_eq!(
        local_policy_install(&f, &caller, &with_host("daemon-allow", "example.com"))["outcome"],
        "approved"
    );
    assert_eq!(
        local_policy_install(&f, &caller, &with_host("not-a-suffix", "sub.example.com"))["outcome"],
        "card_raised"
    );
    settings.apply(InstallSettings {
        self_install: Some(InstallMode::Allow),
        net_hosts: Some(vec![]),
        ..Default::default()
    });
    assert_eq!(
        local_policy_install(&f, &caller, &with_host("empty-override", "example.com"))["outcome"],
        "card_raised"
    );
    assert_eq!(
        asked_because(&f, "empty-override"),
        ["It reaches example.com, which isn't on your list of allowed websites."]
    );
    assert_eq!(
        asked_because(&f, "not-a-suffix"),
        ["It reaches sub.example.com, which isn't on your list of allowed websites."]
    );
    // The imported setting already says to ask.
    assert!(asked_because(&f, "imported-ask").is_empty());
}

/// The reasons on a flow's newest card. No other label may be among them.
fn asked_because(f: &common::Fixture, id: &str) -> Vec<String> {
    let card = f.module.rt.cards(id).unwrap().pop().unwrap();
    let fields: Value = serde_json::from_str(&card.card).unwrap();
    fields["policy_facts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|fact| {
            assert_eq!(fact["label"], "Why you're asked", "{id}");
            fact["value"].as_str().unwrap().to_owned()
        })
        .collect()
}

const WRITES: &str = "It can write files on this computer.";
const UNLISTED: &str = "It reaches new.example.com, which isn't on your list of allowed websites.";
const UNREAD: &str = "Automations couldn't read your approval settings.";

/// A flow that reaches a listed and two unlisted websites and writes files.
fn reaching_manifest(id: &str, audience: Value) -> Value {
    let folder = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let mut value = local_policy_manifest(id, audience);
    value["net"] = json!({"fetch":[
        {"host":"listed.example.com"},{"host":"new.example.com"},{"host":"other.example.com"}]});
    value["fs"] = json!({"write":[folder.to_str().unwrap().trim_start_matches(r"\\?\")]});
    value
}

#[test]
fn a_card_names_an_unlisted_website_only_if_the_settings_could_have_waived_it() {
    let (fake, _, f) = wire_fixture("policy-reasons");
    let settings = f.module.install_settings_for_test();
    let hosts = InstallSettings {
        net_hosts: Some(vec!["listed.example.com".into()]),
        ..Default::default()
    };
    let me = json!({"kind":"agent","id":"ag_synapse"});
    let install = |id: &str, manifest: &Value| {
        let reply = local_policy_install(&f, &head(), manifest);
        assert_eq!(reply["outcome"], "card_raised", "{reply}");
        asked_because(&f, id)
    };

    settings.apply(hosts.clone());
    let mut removed = local_policy_manifest("removed", me.clone());
    assert_eq!(
        local_policy_install(&f, &head(), &removed)["outcome"],
        "approved"
    );
    let manifest = reaching_manifest("allowed", me.clone());
    assert_eq!(install("allowed", &manifest), [UNLISTED, WRITES]);
    // The card keeps its permission rows, and its manifest is the exact text.
    let sent = fake.install_requests().pop().unwrap();
    assert!(
        sent["facts"]
            .as_array()
            .unwrap()
            .contains(&json!({"label":"Why you're asked","value":UNLISTED}))
    );
    let permissions = sent["capabilities"].to_string();
    for host in ["listed", "new", "other"] {
        assert!(
            permissions.contains(&format!("{host}.example.com")),
            "{permissions}"
        );
    }
    assert_eq!(sent["flow_install"]["manifest_json"], manifest.to_string());

    // A card that comes anyway keeps only what the automation itself can do.
    let global = reaching_manifest("global", json!({"kind":"global"}));
    assert_eq!(install("global", &global), [WRITES]);
    let mut fixed = reaching_manifest("fixed", me.clone());
    fixed["sinks"] = json!([{"kind":"notice","severity_max":"attention"}]);
    assert_eq!(install("fixed", &fixed), [WRITES]);
    f.module
        .handle(
            &Caller::Operator,
            "flow.uninstall",
            json!({"flow_id":"removed"}),
        )
        .unwrap();
    removed["version"] = json!(2);
    removed["changes"] = json!("Reaches a website.");
    removed["net"] = json!({"fetch":[{"host":"new.example.com"}]});
    assert!(install("removed", &removed).is_empty());
    settings.apply(InstallSettings {
        self_install: Some(InstallMode::Ask),
        ..hosts
    });
    let asked = reaching_manifest("asked", me.clone());
    assert_eq!(install("asked", &asked), [WRITES]);
    let sent = fake.install_requests().pop().unwrap();
    let permissions = sent["capabilities"].to_string();
    assert!(permissions.contains("new.example.com"), "{permissions}");
}

#[test]
fn a_card_says_that_the_approval_settings_could_not_be_read() {
    let (_, _, f) = wire_fixture("policy-unread");
    let settings = f.module.install_settings_for_test();
    let me = json!({"kind":"agent","id":"ag_synapse"});
    let install = |manifest: Value| {
        let reply = local_policy_install(&f, &head(), &manifest);
        assert_eq!(reply["outcome"], "card_raised", "{reply}");
        asked_because(&f, manifest["id"].as_str().unwrap())
    };

    settings.unavailable();
    assert_eq!(
        install(local_policy_manifest("unread", me.clone())),
        [UNREAD]
    );
    assert_eq!(
        install(reaching_manifest("unread-reach", me.clone())),
        [UNREAD]
    );
    // No setting covers a global audience.
    let global = json!({"kind":"global"});
    assert!(install(local_policy_manifest("unread-global", global)).is_empty());

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES(?1,'not settings')",
                [basal_core::install_policy::IMPORTED_INSTALL_SETTINGS_KEY],
            )?;
            Ok(())
        })
        .unwrap();
    settings.apply(InstallSettings::default());
    assert_eq!(
        install(local_policy_manifest("imported-unread", me.clone())),
        [UNREAD]
    );
    settings.apply(InstallSettings {
        self_install: Some(InstallMode::Ask),
        ..Default::default()
    });
    assert!(install(local_policy_manifest("imported-unread-ask", me)).is_empty());
}

struct FleetWire(
    std::sync::Mutex<Option<Value>>,
    std::sync::atomic::AtomicUsize,
);

impl Transport for FleetWire {
    fn catalog(&self) -> Result<Value, WireError> {
        unreachable!()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        unreachable!()
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        basal_core::run_store::lock_order::assert_lock_free();
        assert_eq!(
            (module, op, params),
            ("entorhinal", "agent.fleet_identity", json!({}))
        );
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| WireError::NeverSent("fleet unavailable".into()))
    }
}

#[test]
fn local_policy_workspace_requires_live_placed_head_before_writer() {
    use sha2::{Digest, Sha256};
    const BYTES: &[u8] = include_bytes!("fixtures/entorhinal-fleet-identity-v1.3.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(BYTES)),
        "b28ebd11a1a03b214c2f64b8f779c634a9a8d5016773e7a8e2d06b27871db6be"
    );
    let capture: Value = serde_json::from_slice(BYTES).unwrap();
    let live = capture[0]["reply"]["result"].clone();
    let wire = Arc::new(FleetWire(
        std::sync::Mutex::new(Some(live.clone())),
        Default::default(),
    ));
    let catalog = basal_host::MockCatalog::standard();
    for id in ["served-workspace", "other-workspace"] {
        catalog.add_workspace(id);
    }
    let consent = basal_host::MockConsent::new();
    let f = common::fixture(
        "local-policy-workspace",
        common::Options {
            hosts: Some(Hosts {
                transport: wire.clone(),
                catalog: Arc::new(catalog),
                consent: Arc::new(consent.clone()),
                host: Arc::new(basal_host::mock::MockHost::new()),
                hooks: Arc::new(NoHooks),
            }),
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    let head = stamped_installer("agent_0000000000000001", ScopeKind::Head);
    let assistant = stamped_installer("agent_0000000000000002", ScopeKind::Head);
    let workspace = |id, wid| local_policy_manifest(id, json!({"kind":"workspace","id":wid}));
    let install = |caller, manifest| local_policy_install(&f, caller, &manifest);
    let settings = f.module.install_settings_for_test();
    settings.apply(InstallSettings::default());
    let default = install(&head, workspace("workspace-default", "served-workspace"));
    assert_eq!(default["outcome"], "approved");
    assert_eq!(default["approval"]["rule"], "workspace");
    settings.apply(InstallSettings {
        workspace: Some(InstallMode::Ask),
        ..Default::default()
    });
    assert_eq!(
        install(&head, workspace("workspace-ask", "served-workspace"))["outcome"],
        "card_raised"
    );
    settings.apply(InstallSettings::default());
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES(?1,?2)",
                [
                    basal_core::install_policy::IMPORTED_INSTALL_SETTINGS_KEY,
                    r#"{"workspace":"ask"}"#,
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        install(&head, workspace("workspace-imported", "served-workspace"))["outcome"],
        "card_raised"
    );
    settings.apply(InstallSettings {
        workspace: Some(InstallMode::Allow),
        ..Default::default()
    });
    let approved = install(&head, workspace("workspace-live", "served-workspace"));
    assert_eq!(
        approved["approval"],
        json!({"kind":"policy","rule":"workspace"})
    );
    assert_eq!(approved["outcome"], "approved");
    let mut delegated = workspace("workspace-delegated", "served-workspace");
    delegated["ops"][0]["for_target"] = json!("delegate");
    assert_eq!(install(&head, delegated)["outcome"], "card_raised");
    assert_eq!(
        install(&head, workspace("workspace-mismatch", "other-workspace"))["outcome"],
        "card_raised"
    );
    let mut with_placed_assistant = live.clone();
    let first = &live["agents"][0];
    with_placed_assistant["agents"][1]["project"] = first["project"].clone();
    with_placed_assistant["agents"][1]["workspace"] = first["workspace"].clone();
    *wire.0.lock().unwrap() = Some(with_placed_assistant);
    assert_eq!(
        install(
            &assistant,
            workspace("workspace-assistant", "served-workspace")
        )["outcome"],
        "card_raised"
    );
    *wire.0.lock().unwrap() = None;
    assert_eq!(
        install(
            &head,
            workspace("workspace-unavailable", "served-workspace")
        )["outcome"],
        "card_raised"
    );
    assert_eq!(wire.1.load(std::sync::atomic::Ordering::Relaxed), 7);
    assert_eq!(consent.cards().len(), 6);

    *wire.0.lock().unwrap() = Some(live);
    f.module
        .handle(
            &Caller::Operator,
            "flow.uninstall",
            json!({"flow_id":"workspace-live"}),
        )
        .unwrap();
    let mut again = workspace("workspace-live", "served-workspace");
    again["version"] = json!(2);
    again["changes"] = json!("Brings the removed flow back.");
    assert_eq!(install(&head, again)["outcome"], "card_raised");

    let not_confirmed = "Automations couldn't confirm that this Fonso belongs to the workspace.";
    for (id, reasons) in [
        ("workspace-ask", vec![]),
        ("workspace-imported", vec![]),
        ("workspace-delegated", vec!["It can act for other Fonsos."]),
        ("workspace-mismatch", vec![not_confirmed]),
        ("workspace-assistant", vec![not_confirmed]),
        ("workspace-unavailable", vec![not_confirmed]),
        ("workspace-live", vec![]),
    ] {
        assert_eq!(asked_because(&f, id), reasons, "{id}");
    }
}

fn manifest(id: &str, version: u32) -> String {
    let mut value = json!({"id":id,"version":version,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Report to Synapse","trigger":{"schedule":{"interval":"1h"}},"sinks":[{"agent":"SYNAPSE","digest_max":"piggyback"}],"ops":[{"module":"mock","op":"echo"}]});
    if version > 1 {
        value["changes"] = json!("Updates the flow for the policy version-transition test.");
    }
    value.to_string()
}

fn audience_manifest(audience: Value) -> String {
    let mut value: Value = serde_json::from_str(&manifest(FLOW, 1)).unwrap();
    value["audience"] = audience;
    value["sinks"][0]["agent"] = json!("$audience");
    value.to_string()
}

fn install_audience(
    f: &common::Fixture,
    caller: &Caller,
    manifest: &str,
) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        caller,
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest}),
    )
}

fn hosts(fake: &Arc<Fake>, consent: Arc<dyn Consent>) -> Hosts {
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    Hosts {
        transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(fake.clone(), catalog.clone())),
            Arc::new(CoreHost::new(fake.clone())),
        )),
        catalog,
        consent,
        hooks: Arc::new(NoHooks),
    }
}

fn wire_fixture(tag: &str) -> (Arc<Fake>, Arc<CingulateConsent>, common::Fixture) {
    let fake = Fake::new().with_consent_provider();
    let consent = Arc::new(CingulateConsent::new(fake.clone()));
    let f = common::fixture(
        tag,
        common::Options {
            hosts: Some(hosts(&fake, consent.clone())),
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
    );
    (fake, consent, f)
}

fn install_version(f: &common::Fixture, version: u32) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &Caller::Operator,
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest(FLOW,version)}),
    )
}

fn entry(f: &common::Fixture, op: &str, id: &str) -> Value {
    let reply = f.module.handle(&Caller::Operator, op, json!({})).unwrap();
    reply["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == id)
        .unwrap()
        .clone()
}

#[test]
fn declares_flow_approvals_capability() {
    let manifest = basal_module::manifest::manifest();
    assert!(
        manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "flow-approvals/v1")
    );
}

#[test]
fn filed_card_replay_returns_the_same_attempt_without_resending() {
    let (fake, _, f) = wire_fixture("policy-card");
    let first = install_version(&f, 1).unwrap();
    assert_eq!(first["state"], "pending");
    assert!(first["card_id"].is_string());
    assert!(first.get("approval").is_none());
    assert_eq!(first["attempt"], 1);
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].attempt, Some(1));
    let sent = fake.install_requests().remove(0);
    assert_eq!(
        sent["binding"],
        json!({"flow_id":FLOW,"version":1,"code_hash":first["code_hash"],"attempt":1})
    );
    let mut repeated = install_version(&f, 1).unwrap();
    assert_eq!(repeated["new"], false);
    repeated["new"] = json!(true);
    assert_eq!(first, repeated);
    assert_eq!(fake.install_requests(), [sent]);
    assert!(fake.calls("flow.install_status").is_empty());
}

fn stored_install_id(f: &common::Fixture, version: u32) -> String {
    let row = f
        .module
        .rt
        .cards(FLOW)
        .unwrap()
        .into_iter()
        .find(|c| c.version == version)
        .unwrap();
    let id = row.install_id.unwrap();
    assert!((1..=64).contains(&id.len()));
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    );
    id
}

#[test]
fn install_id_is_persisted_and_reused_after_a_lost_reply() {
    let (fake, consent, f) = wire_fixture("install-id-lost");
    fake.decisions.lock().unwrap().lose_install_replies = 1;
    assert_eq!(
        install_version(&f, 1).unwrap_err().code,
        "consent_unavailable"
    );
    let first = stored_install_id(&f, 1);
    consent.poll_once().unwrap();
    assert_eq!(install_version(&f, 1).unwrap()["install_id"], first);
    assert_eq!(install_version(&f, 1).unwrap()["install_id"], first);
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 2, "confirmed replay must not refile");
    assert_eq!(calls[0], calls[1]);
    fake.settle_install(FLOW, 1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(stored_install_id(&f, 1), first);
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        Some(1)
    );
}

#[test]
fn install_id_changes_for_a_new_version() {
    let (fake, _, f) = wire_fixture("install-id-version");
    let first = install_version(&f, 1).unwrap();
    let second = install_version(&f, 2).unwrap();
    assert_ne!(first["install_id"], second["install_id"]);
    assert_eq!(first["install_id"], stored_install_id(&f, 1));
    assert_eq!(second["install_id"], stored_install_id(&f, 2));
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0]["dedup_key"], calls[1]["dedup_key"]);
}

#[test]
fn retry_mints_an_id_for_a_legacy_card_and_advances_its_attempt() {
    let (fake, _, f) = wire_fixture("install-id-legacy");
    seed(f.module.rt.store(), FLOW, true, true);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET install_id=NULL WHERE flow_id=?1",
                [FLOW],
            )?;
            tx.execute(
                "UPDATE installs SET install_id=NULL WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    let first = install_version(&f, 1).unwrap();
    assert_eq!(first["install_id"], stored_install_id(&f, 1));
    assert_eq!(first["attempt"], 8);
    assert_eq!(fake.install_requests()[0]["binding"]["attempt"], 8);
    assert_eq!(
        install_version(&f, 1).unwrap()["install_id"],
        first["install_id"]
    );
    assert_eq!(fake.install_requests().len(), 1);
}

#[test]
fn install_id_does_not_depend_on_prefrontal_capabilities() {
    for advertised in [false, true] {
        let (fake, _, f) = wire_fixture("install-id-local");
        fake.catalog.lock().unwrap()["modules"].as_array_mut().unwrap().push(json!({"module_id":"prefrontal", "capabilities":{"provides":if advertised {vec!["flow-install-id/v1"]} else {vec![]}}, "roles":[]}));
        let first = install_version(&f, 1).unwrap();
        assert_eq!(first["install_id"], stored_install_id(&f, 1));
        assert_eq!(
            install_version(&f, 1).unwrap()["install_id"],
            first["install_id"]
        );
        assert_eq!(fake.install_requests().len(), 1);
        assert!(fake.calls("flow.install_request").is_empty());
    }
}

#[test]
fn lost_reply_survives_restart_without_status_query_or_new_attempt() {
    use basal_module::{
        dryrun::DryRunConfig,
        module::{Module, ModuleConfig},
        pool::ProcessSpawner,
    };
    let fake = Fake::new().with_consent_provider();
    let dir = common::scratch("restart-install-attempt");
    let pool = common::pool_config(&common::Options::default());
    let mut dry_run = DryRunConfig::new(dir.join("dry"));
    dry_run.max_fires = 0;
    let config = ModuleConfig {
        store_path: dir.join("basal.db"),
        durability: basal_core::Durability::throwaway(),
        runtime: basal_core::Config {
            clock: basal_core::Clock::manual(common::T0),
            ..Default::default()
        },
        pool: pool.clone(),
        engine: Default::default(),
        dry_run,
    };
    let start = || {
        let consent = Arc::new(CingulateConsent::new(fake.clone()));
        let module = Module::start(
            config.clone(),
            hosts(&fake, consent.clone()),
            Arc::new(ProcessSpawner::new(&pool)),
        )
        .unwrap();
        (module, consent)
    };
    let call = |m: &Module| {
        m.handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":SCRIPT,"manifest":manifest(FLOW, 1)}),
        )
    };
    let (m, consent) = start();
    fake.decisions.lock().unwrap().lose_install_replies = 1;
    assert_eq!(call(&m).unwrap_err().code, "consent_unavailable");
    let saved = m.rt.cards(FLOW).unwrap().remove(0);
    drop(m);
    drop(consent);
    let (m, consent) = start();
    m.engine.pass().unwrap();
    assert!(fake.calls("flow.install_status").is_empty());
    assert_eq!(
        fake.install_requests().len(),
        1,
        "startup does not refile an interactive attempt"
    );
    assert_eq!(m.rt.cards(FLOW).unwrap()[0], saved);
    consent.poll_once().unwrap();
    let replay = call(&m).unwrap();
    assert_eq!(replay["install_id"], saved.install_id.unwrap());
    assert_eq!(replay["attempt"], 1);
    let requests = fake.install_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    fake.settle_install(FLOW, 1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(m.rt.flow(FLOW).unwrap().unwrap().approved_version, Some(1));
    drop(m);
    drop(consent);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn install_id_pending_retry_survives_uninstall() {
    let (fake, _, f) = wire_fixture("pending-uninstall");
    let first = install_version(&f, 1).unwrap();
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    let again = install_version(&f, 1).unwrap();
    assert_eq!(again["install_id"], first["install_id"]);
    assert_eq!(stored_install_id(&f, 1), first["install_id"]);
    assert_eq!(again["attempt"], 1);
    assert_eq!(fake.install_requests().len(), 1);
}

#[test]
fn install_id_approved_uninstall_requires_a_new_version_for_a_fresh_request() {
    let (fake, consent, f) = wire_fixture("approved-uninstall");
    let first = install_version(&f, 1).unwrap();
    fake.settle_install(FLOW, 1, Some("approve"));
    consent.poll_once().unwrap();
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    let repeated = install_version(&f, 1).unwrap();
    assert_eq!(repeated["new"], false);
    assert_eq!(fake.install_requests().len(), 1);
    assert_eq!(stored_install_id(&f, 1), first["install_id"]);
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(details["state"], "removed");
    let v2 = install_version(&f, 2).unwrap();
    assert_ne!(v2["install_id"], first["install_id"]);
    assert_eq!(fake.install_requests().len(), 2);
}

#[test]
fn global_install_waits_for_cingulate_even_under_allow_policy() {
    for caller in [Caller::Operator, Caller::Local, head()] {
        let (fake, consent, f) = wire_fixture("global-card-only");
        f.module
            .install_settings_for_test()
            .apply(InstallSettings::default());
        let text = audience_manifest(json!({"kind":"global"}));
        let reply = install_audience(&f, &caller, &text).unwrap();
        assert_eq!(reply["state"], "pending");
        assert!(reply["card_id"].is_string());
        let requests = fake.install_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["flow_install"]["manifest_json"], text);
        consent.poll_once().unwrap();
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert!(
            f.module
                .rt
                .store()
                .read(|c| basal_core::schedule::table::load(c, FLOW))
                .unwrap()
                .is_none()
        );
        assert!(f.module.rt.outbox().unwrap().is_empty());
        fake.settle_install(FLOW, 1, Some("approve"));
        consent.poll_once().unwrap();
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            Some(1)
        );
        assert_eq!(
            entry(&f, "flow.health", FLOW)["approval"],
            json!({"kind":"card"})
        );
        assert!(fake.calls("flow.install_status").is_empty());
    }
}
fn seed(store: &Store, id: &str, card: bool, confirmed: bool) {
    seed_manifest(store, id, &manifest(id, 1), card, confirmed);
}

fn seed_manifest(store: &Store, id: &str, manifest: &str, card: bool, confirmed: bool) {
    let request = InstallRequest {
        script: SCRIPT.into(),
        manifest: manifest.into(),
        author: "operator".into(),
        loop_override: false,
    };
    let parsed = basal_core::manifest::Manifest::parse(&request.manifest).unwrap();
    let validation = install::Validation {
        warnings: vec![],
        tool_policies: basal_core::classify_cost::snapshot(
            &parsed,
            &basal_host::MockCatalog::standard(),
        )
        .unwrap(),
        changes_elsewhere: false,
    };
    store
        .write(|tx| {
            let installed = install::record(tx, &parsed, &request, validation, 0).unwrap();
            if card {
                basal_core::cards::record(tx, id, 1, &installed.code_hash, "operator", "{}", 0)?;
            }
            tx.execute(
                "UPDATE install_cards SET attempt=?2 WHERE flow_id=?1",
                params![id, if confirmed { Some(7) } else { None }],
            )?;
            Ok(())
        })
        .unwrap();
}

fn record_v3(store: &Store, approve: bool) {
    let manifest = manifest(FLOW, 3);
    let request = InstallRequest {
        script: SCRIPT.into(),
        manifest: manifest.clone(),
        author: "operator".into(),
        loop_override: false,
    };
    let parsed = basal_core::manifest::Manifest::parse(&manifest).unwrap();
    let validation = install::Validation {
        warnings: vec![],
        tool_policies: basal_core::classify_cost::snapshot(
            &parsed,
            &basal_host::MockCatalog::standard(),
        )
        .unwrap(),
        changes_elsewhere: false,
    };
    store
        .write(|tx| {
            let installed = install::record(tx, &parsed, &request, validation, common::T0).unwrap();
            if approve {
                install::approve(
                    tx,
                    FLOW,
                    3,
                    &installed.code_hash,
                    ("operator", install::ApprovalProvenance::Card),
                    install::ApprovalProof::Card,
                    common::T0,
                    &Default::default(),
                )
                .unwrap();
            } else {
                // This is the on-disk state left by older basal versions, before
                // approving a newer version also closed older pending cards.
                tx.execute(
                    "UPDATE installs SET state='approved', approval_ref='operator', approved_at=?2, approval_kind='card' WHERE flow_id=?1 AND version=3",
                    params![FLOW, common::T0],
                )?;
                tx.execute(
                    "UPDATE flows SET approved_version=3, owner='operator', first_approved_at=?2 WHERE flow_id=?1",
                    params![FLOW, common::T0],
                )?;
                tx.execute(
                    "UPDATE installs SET install_check_error='stale approval remains pending' WHERE flow_id=?1 AND version=1",
                    [FLOW],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn approving_v3_supersedes_an_older_pending_install_card() {
    let fake = Fake::new();
    let f = common::fixture_with_store(
        "approve-supersedes-install-card",
        common::Options {
            hosts: Some(hosts(&fake, Arc::new(CingulateConsent::new(fake.clone())))),
            install_gate: InstallGate::Core,
            ..common::Options::default()
        },
        |store| {
            seed(store.as_ref(), FLOW, true, true);
            record_v3(store.as_ref(), true);
            let states = store
                .read(|conn| {
                    let card: String = conn.query_row(
                        "SELECT state FROM install_cards WHERE flow_id=?1 AND version=1",
                        [FLOW],
                        |row| row.get(0),
                    )?;
                    let install: String = conn.query_row(
                        "SELECT state FROM installs WHERE flow_id=?1 AND version=1",
                        [FLOW],
                        |row| row.get(0),
                    )?;
                    Ok((card, install))
                })
                .unwrap();
            assert_eq!(states, ("stale".into(), "superseded".into()));
            Ok(())
        },
    );

    let cards = f.module.rt.cards(FLOW).unwrap();
    assert_eq!(cards[0].state, basal_core::cards::CardState::Stale);
    assert_eq!(cards[0].decided_by.as_deref(), Some("basal"));
    let states = f
        .module
        .rt
        .store()
        .read(|conn| {
            let v1: String = conn.query_row(
                "SELECT state FROM installs WHERE flow_id=?1 AND version=1",
                [FLOW],
                |row| row.get(0),
            )?;
            let v3: String = conn.query_row(
                "SELECT state FROM installs WHERE flow_id=?1 AND version=3",
                [FLOW],
                |row| row.get(0),
            )?;
            Ok((v1, v3))
        })
        .unwrap();
    assert_eq!(states, ("superseded".into(), "approved".into()));
    assert!(fake.calls("flow.install_status").is_empty());
}
#[test]
fn idle_policy_and_unanswered_install_do_not_call_prefrontal_status() {
    for allow in [false, true] {
        let (fake, _, f) = wire_fixture("policy-idle");
        if allow {
            f.module
                .install_settings_for_test()
                .apply(InstallSettings::default());
        }
        let reply = install_audience(
            &f,
            &head(),
            &audience_manifest(json!({"kind":"agent","id":"ag_synapse"})),
        )
        .unwrap();
        assert_eq!(reply["state"], if allow { "approved" } else { "pending" });
        assert_eq!(fake.install_requests().len(), usize::from(!allow));
        for _ in 0..5 {
            f.module.engine.run_until_idle(10).unwrap();
            entry(&f, "flow.list", FLOW);
            entry(&f, "flow.health", FLOW);
        }
        assert!(fake.calls("flow.install_status").is_empty());
        assert_eq!(fake.install_requests().len(), usize::from(!allow));
    }
}

fn self_version(version: u32) -> String {
    let mut value: Value = serde_json::from_str(&manifest(FLOW, version)).unwrap();
    value["audience"] = json!({"kind":"agent","id":"ag_synapse"});
    value["sinks"][0]["agent"] = json!("$audience");
    value.to_string()
}

fn policy_upgrade_fixture(tag: &str) -> (Arc<Fake>, common::Fixture) {
    let (fake, consent, f) = wire_fixture(tag);
    let v1 = install_audience(&f, &head(), &self_version(1)).unwrap();
    assert_eq!(v1["outcome"], "card_raised");
    fake.settle_install(FLOW, 1, Some("approve"));
    consent.poll_once().unwrap();
    f.module
        .install_settings_for_test()
        .apply(InstallSettings::default());
    (fake, f)
}

#[test]
fn policy_approval_uses_card_version_schedule_and_core_disable_rules() {
    let (fake, f) = policy_upgrade_fixture("policy-version-rules");
    let old_run = common::admit(&f, FLOW, "old");
    f.module
        .rt
        .disable_flow(FLOW, &basal_core::Actor::Core, "install_revoked")
        .unwrap();
    let reply = install_audience(&f, &head(), &self_version(2)).unwrap();
    assert_eq!(reply["approval"], json!({"kind":"policy","rule":"self"}));
    let flow = f.module.rt.flow(FLOW).unwrap().unwrap();
    assert_eq!(flow.approved_version, Some(2));
    assert!(flow.enabled);
    assert!(flow.disabled_by.is_none());
    let new_run = common::admit(&f, FLOW, "new");
    assert_eq!(f.module.rt.run(&old_run).unwrap().flow_version, Some(1));
    assert_eq!(f.module.rt.run(&new_run).unwrap().flow_version, Some(2));
    f.module
        .rt
        .store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT state FROM installs WHERE flow_id=?1 AND version=1",
                    [FLOW],
                    |r| r.get::<_, String>(0)
                )?,
                "superseded"
            );
            assert_eq!(
                basal_core::schedule::table::load(c, FLOW)?.unwrap().version,
                2
            );
            Ok(())
        })
        .unwrap();
    f.module
        .rt
        .disable_flow(
            FLOW,
            &basal_core::Actor::Operator("operator".into()),
            "operator_stop",
        )
        .unwrap();
    let v3 = install_audience(&f, &head(), &self_version(3)).unwrap();
    assert_eq!(v3["outcome"], "approved");
    assert!(!f.module.rt.flow(FLOW).unwrap().unwrap().enabled);
    assert_eq!(fake.install_requests().len(), 1);
    assert!(fake.calls("flow.install_status").is_empty());
}

#[test]
fn an_operator_removed_flow_comes_back_only_by_card_whatever_the_policy() {
    for (tag, remover, removed_by) in [
        ("policy-removed", Caller::Operator, "operator"),
        (
            "policy-removed-app",
            Caller::OperatorApp,
            "operator:local-direct",
        ),
    ] {
        let (fake, consent, f) = wire_fixture(tag);
        f.module
            .install_settings_for_test()
            .apply(InstallSettings::default());
        let install = |version| install_audience(&f, &head(), &self_version(version)).unwrap();
        let flow = || f.module.rt.flow(FLOW).unwrap().unwrap();
        assert_eq!(install(1)["outcome"], "approved");
        f.module
            .handle(&remover, "flow.uninstall", json!({"flow_id":FLOW}))
            .unwrap();
        let stored: String = f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT removed_by FROM flows WHERE flow_id=?1",
                    [FLOW],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(stored, removed_by);

        let reply = install(2);
        assert_eq!(reply["outcome"], "card_raised");
        assert_eq!(reply["state"], "pending");
        assert!(reply["card_id"].is_string());
        assert_eq!(
            reply["note"],
            "The operator removed this automation before, so it runs again only if they approve this card. Don't install it under another id."
        );
        assert_eq!(flow().approved_version, Some(1));
        assert!(!flow().enabled);
        let requests = fake.install_requests();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0]["facts"]
                .as_array()
                .unwrap()
                .contains(&json!({"label":"Removed before",
                "value":"You removed this automation. Approving it lets it run again."}))
        );

        fake.settle_install(FLOW, 2, Some("approve"));
        consent.poll_once().unwrap();
        assert_eq!(flow().approved_version, Some(2));
        assert!(flow().enabled);
        let next = install(3);
        assert_eq!(next["approval"], json!({"kind":"policy","rule":"self"}));
        assert!(next.get("note").is_none());
        assert!(flow().enabled);
        assert_eq!(fake.install_requests().len(), 1);
    }
}

#[test]
fn a_version_pending_when_its_flow_is_removed_cannot_be_approved_by_policy() {
    let (fake, _, f) = wire_fixture("policy-removed-pending");
    // Without readable settings the version is stored, but no policy decides it.
    f.module.install_settings_for_test().unavailable();
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::NeverSent("no card yet".into()))],
    );
    assert_eq!(
        install_audience(&f, &head(), &self_version(1))
            .unwrap_err()
            .code,
        "consent_unavailable"
    );
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    f.module
        .install_settings_for_test()
        .apply(InstallSettings::default());

    let hash = basal_core::ids::code_hash(SCRIPT, &self_version(1));
    let refused = f
        .module
        .rt
        .store()
        .write(|tx| {
            Ok(install::approve(
                tx,
                FLOW,
                1,
                &hash,
                ("policy", install::ApprovalProvenance::Policy("self")),
                install::ApprovalProof::Other,
                common::T0,
                &Default::default(),
            )
            .map(|_| ()))
        })
        .unwrap()
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("a flow that the operator removed requires a card approval"),
        "{refused}"
    );

    let reply = install_audience(&f, &head(), &self_version(1)).unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(reply["new"], false);
    assert!(reply["note"].is_string());
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    let sent = fake.install_requests().pop().unwrap();
    assert!(
        sent["facts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|fact| fact["label"] == "Removed before")
    );
}

#[test]
fn a_flow_removed_by_someone_other_than_the_operator_still_follows_the_policy() {
    let (fake, f) = policy_upgrade_fixture("policy-removed-core");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET removed=1,removed_by=NULL,removed_at=?2 WHERE flow_id=?1",
                params![FLOW, common::T0],
            )?;
            Ok(())
        })
        .unwrap();
    let reply = install_audience(&f, &head(), &self_version(2)).unwrap();
    assert_eq!(reply["approval"], json!({"kind":"policy","rule":"self"}));
    assert_eq!(fake.install_requests().len(), 1);
}

#[test]
fn policy_provenance_and_approval_roll_back_in_one_transaction() {
    let (fake, f) = policy_upgrade_fixture("policy-atomic");
    f.module
        .rt
        .disable_flow(FLOW, &basal_core::Actor::Core, "install_revoked")
        .unwrap();
    f.module.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER refuse_policy_provenance BEFORE UPDATE OF approval_rule ON installs WHEN NEW.approval_rule IS NOT NULL BEGIN SELECT RAISE(ABORT,'provenance unavailable'); END;")?;
        Ok(())
    }).unwrap();
    assert!(install_audience(&f, &head(), &self_version(2)).is_err());
    let flow = f.module.rt.flow(FLOW).unwrap().unwrap();
    assert_eq!(flow.approved_version, Some(1));
    assert!(!flow.enabled);
    assert_eq!(f.module.rt.cards(FLOW).unwrap().len(), 1);
    assert_eq!(fake.install_requests().len(), 1);
    f.module
        .rt
        .store()
        .read(|c| {
            let pending: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM installs WHERE flow_id=?1 AND version=2)",
                [FLOW],
                |r| r.get(0),
            )?;
            assert!(
                !pending,
                "version intake and its policy approval roll back together"
            );
            assert_eq!(
                c.query_row(
                    "SELECT state FROM installs WHERE flow_id=?1 AND version=1",
                    [FLOW],
                    |r| r.get::<_, String>(0)
                )?,
                "approved"
            );
            assert_eq!(
                basal_core::schedule::table::load(c, FLOW)?.unwrap().version,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn cingulate_answer_commits_card_approval_and_schedule_together() {
    let (fake, consent, f) = wire_fixture("install-answer-atomic");
    install_version(&f, 1).unwrap();
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    assert!(f.module.rt.has_open_cards_on(&path).unwrap());
    assert_eq!(fake.calls_to("cingulate", "consent.request").len(), 1);
    assert!(fake.calls("flow.install_request").is_empty());
    f.module.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER refuse_card_approval BEFORE UPDATE OF approval_kind ON installs WHEN NEW.approval_kind='card' BEGIN SELECT RAISE(ABORT,'approval unavailable'); END;")?;
        Ok(())
    }).unwrap();
    fake.settle_install(FLOW, 1, Some("approve"));
    assert!(consent.poll_once().is_err());
    assert!(fake.calls("consent.ack").is_empty());
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Pending
    );
    assert!(
        f.module
            .rt
            .store()
            .read(|c| basal_core::schedule::table::load(c, FLOW))
            .unwrap()
            .is_none()
    );
    assert!(f.module.rt.pending_version_events(8).unwrap().is_empty());
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER refuse_card_approval")?;
            Ok(())
        })
        .unwrap();
    consent.poll_once().unwrap();
    assert_eq!(fake.calls("consent.ack").len(), 1);
    assert!(!f.module.rt.has_open_cards_on(&path).unwrap());
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        Some(1)
    );
    for op in ["flow.list", "flow.health"] {
        let row = entry(&f, op, FLOW);
        assert_eq!(row["approval"], json!({"kind":"card"}));
        assert_eq!(
            row["install_cards"],
            json!([{"version":1,"attempt":1,"state":"approved","rejected_reason":null,"disposition":null}])
        );
    }
    assert_eq!(
        f.module
            .rt
            .store()
            .read(|c| basal_core::schedule::table::load(c, FLOW))
            .unwrap()
            .unwrap()
            .version,
        1
    );
    assert_eq!(f.module.rt.pending_version_events(8).unwrap().len(), 1);
    assert!(f.module.rt.outbox().unwrap().is_empty());
}

#[test]
fn install_answers_without_a_current_binding_do_not_approve() {
    for case in ["other-flow", "other-attempt", "wrong-hash"] {
        let (fake, consent, f) = wire_fixture("install-answer-binding");
        install_version(&f, 1).unwrap();
        fake.settle_install_with(FLOW, 1, Some("approve"), |answer| match case {
            "other-flow" => {
                answer["flow_install"]["flow_id"] = json!("other");
                answer["elicitation_id"] = json!("el-unknown");
                answer["dedup_key"] = json!("unknown-card");
            }
            "other-attempt" => answer["binding"]["attempt"] = json!(19),
            _ => answer["binding"]["code_hash"] = json!("ab".repeat(32)),
        });
        consent.poll_once().unwrap();
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert_eq!(
            entry(&f, "flow.list", FLOW)["install_cards"][0]["state"],
            if case == "wrong-hash" {
                "refused"
            } else {
                "pending"
            }
        );
        assert_eq!(fake.calls("consent.ack").len(), 1);
        assert!(fake.calls("flow.install_status").is_empty());
        assert!(f.module.rt.pending_version_events(8).unwrap().is_empty());
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn cingulate_decline_and_expiry_settle_without_approving_or_replaying() {
    for (state, choice) in [("declined", Some("decline")), ("expired", None)] {
        let (fake, consent, f) = wire_fixture("install-terminal");
        install_version(&f, 1).unwrap();
        let answer = fake.settle_install(FLOW, 1, choice);
        consent.poll_once().unwrap();
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        for op in ["flow.list", "flow.health"] {
            let row = entry(&f, op, FLOW);
            assert_eq!(row["state"], "unapproved");
            assert_eq!(
                row["install_cards"],
                json!([{"version":1,"attempt":1,"state":state,"rejected_reason":null,"disposition":null}])
            );
        }
        let before = f.module.rt.cards(FLOW).unwrap().remove(0);
        // Another pending card lets the consent reader see the replay.
        install_version(&f, 2).unwrap();
        fake.deliver(answer);
        consent.poll_once().unwrap();
        assert_eq!(fake.calls("consent.ack").len(), 2);
        assert_eq!(f.module.rt.cards(FLOW).unwrap()[0], before);
        assert!(f.module.rt.pending_version_events(8).unwrap().is_empty());
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn malformed_filing_reply_does_not_confirm_a_card_or_approve() {
    for bad_id in [Value::Null, json!(""), json!(17)] {
        let (fake, consent, f) = wire_fixture("install-malformed-reply");
        fake.enqueue("consent.request", vec![Ok(json!({"elicitation_id":bad_id,"code_hash":basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT,&manifest(FLOW,1)))}))]);
        assert_eq!(
            install_version(&f, 1).unwrap_err().code,
            "consent_unavailable"
        );
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert!(f.module.rt.pending_version_events(8).unwrap().is_empty());
        let id = stored_install_id(&f, 1);
        // A bad reply does not rule out delivery. Read answers before resending.
        assert_eq!(
            install_version(&f, 1).unwrap_err().code,
            "consent_unavailable"
        );
        assert_eq!(fake.install_requests().len(), 1);
        consent.poll_once().unwrap();
        assert_eq!(install_version(&f, 1).unwrap()["install_id"], id);
        let calls = fake.install_requests();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
        assert!(fake.calls("flow.install_status").is_empty());
    }
}

#[test]
fn definitive_cingulate_refusal_ends_only_the_current_attempt() {
    let (fake, _, f) = wire_fixture("install-refused");
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::Refused {
            code: "elicitation_invalid_request".into(),
            message: "invalid card".into(),
        })],
    );
    let refusal = install_version(&f, 1).unwrap_err();
    assert_eq!(refusal.code, "consent_refused");
    assert!(refusal.message.contains("elicitation_invalid_request"));
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Refused
    );
    let old = stored_install_id(&f, 1);
    for _ in 0..3 {
        f.module.engine.pass().unwrap();
    }
    assert_eq!(fake.install_requests().len(), 1);
    let retry = install_version(&f, 1).unwrap();
    assert_eq!(retry["attempt"], 2);
    assert_ne!(retry["install_id"], old);
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0]["dedup_key"], calls[1]["dedup_key"]);
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
}
