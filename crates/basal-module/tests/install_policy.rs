//! Policy installs use production consent/status JSON encoders and decoders
//! against the fake core transport.

mod common;
mod wire;

use std::sync::Arc;

use basal_core::test_support::logs::CapturedLogs;
use basal_core::{InstallGate, InstallRequest, NoHooks, Store, install};
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::core_consent::{CoreConsent, decode_install_outcome};
use basal_host::core_host::CoreHost;
use basal_host::install_settings::{InstallMode, InstallSettings};
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_host::{Consent, InstallOutcome};
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use rusqlite::params;
use serde_json::{Value, json};
use subc_protocol::Principal;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use wire::Fake;

const FLOW: &str = "policy-flow";
const RULE: &str = "head-self-within-limits";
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
        ("dev-app-flow", Caller::DevOperatorApp),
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
    struct PolicyExport;
    impl Transport for PolicyExport {
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            unreachable!()
        }
        fn catalog(&self) -> Result<Value, WireError> {
            unreachable!()
        }
        fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
            assert_eq!(
                (module, op, params),
                ("prefrontal", "flow.approvals_export", json!({"limit":200}))
            );
            Ok(
                json!({"records":[{"kind":"install_policy","self":"ask","workspace":"allow","net_hosts":["example.com"]}],"next":null}),
            )
        }
    }
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("DELETE FROM meta WHERE key='approvals_import_done'", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.module.rt.import_approvals(&PolicyExport).unwrap(),
        basal_core::approvals_import::Outcome::Committed
    );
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
    let card = f.module.rt.cards("empty-override").unwrap().pop().unwrap();
    let fields: Value = serde_json::from_str(&card.card).unwrap();
    assert_eq!(
        fields["policy_facts"][0]["label"],
        "Failed guard: net_hosts"
    );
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
    assert_eq!(
        install(&head, workspace("workspace-default", "served-workspace"))["outcome"],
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
    assert_eq!(wire.1.load(std::sync::atomic::Ordering::Relaxed), 6);
    assert_eq!(consent.cards().len(), 5);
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

fn hash(id: &str, version: u32) -> String {
    basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest(id, version)))
}

fn hosts(fake: &Arc<Fake>, catalog_consent: bool) -> Hosts {
    hosts_transport(fake.clone(), catalog_consent)
}

fn hosts_transport(transport: Arc<dyn Transport>, catalog_consent: bool) -> Hosts {
    let catalog = Arc::new(SubcCatalog::new(transport.clone()));
    Hosts {
        transport: Arc::new(basal_module::unconfigured::UnconfiguredTransport),
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(transport.clone(), catalog.clone())),
            Arc::new(CoreHost::new(transport.clone())),
        )),
        catalog,
        consent: if catalog_consent {
            Arc::new(CingulateConsent::new(transport)) as Arc<dyn Consent>
        } else {
            Arc::new(CoreConsent::new(transport))
        },
        hooks: Arc::new(NoHooks),
    }
}

fn fixture(fake: &Arc<Fake>, tag: &str) -> common::Fixture {
    common::fixture(
        tag,
        common::Options {
            hosts: Some(hosts(fake, false)),
            install_gate: InstallGate::Core,
            ..common::Options::default()
        },
    )
}

fn install_version(f: &common::Fixture, version: u32) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &Caller::Operator,
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest(FLOW,version)}),
    )
}

fn check_install_change(f: &common::Fixture, flow_id: &str) {
    f.module.rt.install_changed(flow_id).unwrap();
    f.module.rt.check_due_install_cards().unwrap();
}

fn policy_reply(hash: &str) -> Value {
    json!({"outcome":"approved_by_policy","rule":RULE,"code_hash":hash})
}

fn active(hash: &str) -> Value {
    json!({"state":"active","code_hash":hash,"approval":{"kind":"policy","rule":RULE}})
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

fn assert_pending(f: &common::Fixture) {
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    let health = entry(f, "flow.health", FLOW);
    assert_eq!(health["state"], "unapproved");
    assert_eq!(health["install_checks"].as_array().unwrap().len(), 1);
    assert!(
        !health["install_checks"][0]["error"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    assert_eq!(entry(f, "flow.list", FLOW)["pending_version"], 1);
}

#[test]
fn declares_flow_install_policy_capability() {
    let manifest = basal_module::manifest::manifest();
    assert!(
        manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|cap| cap == "flow-install-policy/v1")
    );
}

#[test]
fn card_raised_without_elicitation_id_is_keyed_on_the_triple() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-card");
    fake.enqueue(
        "flow.install_request",
        vec![Ok(
            json!({"outcome":"card_raised","flow_id":FLOW,"version":1,"attempt":7}),
        )],
    );
    let first = install_version(&f, 1).unwrap();
    assert_eq!(first["state"], "pending");
    assert!(first["card_id"].is_string());
    assert!(first.get("approval").is_none());
    assert!(fake.calls("flow.install_status").is_empty());
    assert_eq!(first["attempt"], 7);
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].attempt, Some(7));
    // Repeating core's same card key changes only the `new` field.
    fake.enqueue(
        "flow.install_request",
        vec![Ok(
            json!({"outcome":"card_raised","flow_id":FLOW,"version":1,"attempt":7}),
        )],
    );
    let mut repeated = install_version(&f, 1).unwrap();
    assert_eq!(repeated["new"], false);
    repeated["new"] = json!(true);
    assert_eq!(first, repeated);
    assert!(fake.calls("flow.install_status").is_empty());
    assert!(decode_install_outcome(&json!({"elicitation_id":"retired"})).is_err());
}

fn raised_fixture(tag: &str) -> (Arc<Fake>, common::Fixture) {
    let fake = Fake::new();
    let f = fixture(&fake, tag);
    fake.enqueue(
        "flow.install_request",
        vec![Ok(
            json!({"outcome":"card_raised","flow_id":FLOW,"version":1,"attempt":7}),
        )],
    );
    install_version(&f, 1).unwrap();
    (fake, f)
}

fn install_id_capability(fake: &Fake, supported: bool) {
    let mut catalog = fake.catalog.lock().unwrap();
    let modules = catalog["modules"].as_array_mut().unwrap();
    let capability = basal_host::core_consent::FLOW_INSTALL_ID_V1;
    if let Some(core) = modules.iter_mut().find(|m| m["module_id"] == "prefrontal") {
        let provides = core["capabilities"]["provides"].as_array_mut().unwrap();
        provides.retain(|c| c != capability);
        if supported {
            provides.push(json!(capability));
        }
    } else {
        modules.push(
            json!({"module_id":"prefrontal","roles":[],"capabilities":{"provides":
            if supported { vec![capability] } else { vec![] }}}),
        );
    }
}

fn sent_install_id(fake: &Fake, index: usize) -> String {
    let requests = fake.calls("flow.install_request");
    let params = &requests[index]["params"];
    let id = params["flow_install"]["install_id"]
        .as_str()
        .expect("flow_install.install_id");
    assert!((1..=64).contains(&id.len()), "{id}");
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "{id}"
    );
    assert!(params.get("install_id").is_none());
    id.to_owned()
}

#[test]
fn install_id_is_persisted_and_reused_after_a_lost_reply() {
    let fake = Fake::new();
    install_id_capability(&fake, true);
    let f = fixture(&fake, "install-id-retry");
    fake.enqueue(
        "flow.install_request",
        vec![Err(WireError::Unknown("reply lost".into()))],
    );
    assert!(install_version(&f, 1).is_err());
    let first = sent_install_id(&fake, 0);
    let stored = f.module.rt.cards(FLOW).unwrap().remove(0);
    assert_eq!(stored.install_id.as_deref(), Some(first.as_str()));
    install_version(&f, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 1), first);
    install_version(&f, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 2), first);
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].install_id, Some(first));
}

#[test]
fn install_id_changes_for_a_new_version() {
    let fake = Fake::new();
    install_id_capability(&fake, true);
    let f = fixture(&fake, "install-id-version");
    install_version(&f, 1).unwrap();
    install_version(&f, 2).unwrap();
    let first = sent_install_id(&fake, 0);
    let second = sent_install_id(&fake, 1);
    assert_ne!(first, second);
    let cards = f.module.rt.cards(FLOW).unwrap();
    assert_eq!(cards[0].install_id.as_deref(), Some(first.as_str()));
    assert_eq!(cards[1].install_id.as_deref(), Some(second.as_str()));
}

#[test]
fn install_id_legacy_card_is_backfilled_before_capability_enabled_retry() {
    let fake = Fake::new();
    install_id_capability(&fake, false);
    let f = fixture(&fake, "install-id-legacy");
    install_version(&f, 1).unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET install_id=NULL WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    install_id_capability(&fake, true);
    install_version(&f, 1).unwrap();
    let id = sent_install_id(&fake, 1);
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].install_id.as_deref(),
        Some(id.as_str())
    );
    install_version(&f, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 2), id);
}

#[test]
fn install_id_is_sent_only_with_core_capability() {
    let fake = Fake::new();
    install_id_capability(&fake, false);
    let f = fixture(&fake, "install-id-capability");
    install_version(&f, 1).unwrap();
    let stored = f.module.rt.cards(FLOW).unwrap()[0]
        .install_id
        .clone()
        .unwrap();
    let without = fake.calls("flow.install_request")[0]["params"].clone();
    assert!(without["flow_install"].get("install_id").is_none());
    install_id_capability(&fake, true);
    install_version(&f, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 1), stored);
    let mut with = fake.calls("flow.install_request")[1]["params"].clone();
    with["flow_install"]
        .as_object_mut()
        .unwrap()
        .remove("install_id");
    assert_eq!(with, without);
    install_id_capability(&fake, false);
    install_version(&f, 1).unwrap();
    assert_eq!(fake.calls("flow.install_request")[2]["params"], without);
}

#[test]
fn install_id_survives_startup_and_install_change_status_checks_before_retry() {
    let fake = Fake::new();
    install_id_capability(&fake, true);
    let initial = fixture(&fake, "install-id-initial");
    let reply = install_version(&initial, 1).unwrap();
    let saved = initial.module.rt.cards(FLOW).unwrap().remove(0);
    let first = sent_install_id(&fake, 0);
    let pending = json!({"state":"pending","code_hash":hash(FLOW,1),"attempt":reply["attempt"]});
    fake.enqueue(
        "flow.install_status",
        vec![Ok(pending.clone()), Ok(pending)],
    );
    let recovered = common::fixture_with_store(
        "install-id-recovery",
        common::Options {
            hosts: Some(hosts(&fake, false)),
            install_gate: InstallGate::Core,
            ..common::Options::default()
        },
        |store| {
            seed(&store, FLOW, true, false);
            store.write(|tx| {
                tx.execute("UPDATE install_cards SET card=?1,install_id=?2,attempt=?3 WHERE flow_id=?4",
                    params![saved.card, saved.install_id, saved.attempt, FLOW])?;
                Ok(())
            }).unwrap();
            Ok(())
        },
    );
    assert_eq!(fake.calls("flow.install_status").len(), 1);
    assert_eq!(fake.calls("flow.install_request").len(), 1);
    check_install_change(&recovered, FLOW);
    assert_eq!(fake.calls("flow.install_status").len(), 2);
    assert_eq!(fake.calls("flow.install_request").len(), 1);
    assert_eq!(
        recovered.module.rt.cards(FLOW).unwrap()[0].install_id,
        Some(first.clone())
    );
    install_version(&recovered, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 1), first);
}

#[test]
fn install_id_pending_retry_survives_uninstall() {
    let fake = Fake::new();
    install_id_capability(&fake, true);
    let f = fixture(&fake, "install-id-pending-uninstall");
    install_version(&f, 1).unwrap();
    let first = sent_install_id(&fake, 0);
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    install_version(&f, 1).unwrap();
    assert_eq!(sent_install_id(&fake, 1), first);
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].install_id, Some(first));
}

#[test]
fn install_id_approved_uninstall_requires_a_new_version_for_a_fresh_request() {
    let fake = Fake::new();
    install_id_capability(&fake, true);
    let f = fixture(&fake, "install-id-approved-uninstall");
    install_version(&f, 1).unwrap();
    let first = sent_install_id(&fake, 0);
    fake.enqueue(
        "flow.install_status",
        vec![Ok(
            json!({"state":"active","code_hash":hash(FLOW,1),"approval":{"kind":"card"}}),
        )],
    );
    check_install_change(&f, FLOW);
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    let repeated = install_version(&f, 1).unwrap();
    assert_eq!(repeated["new"], false);
    assert_eq!(fake.calls("flow.install_request").len(), 1);
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].install_id.as_deref(),
        Some(first.as_str())
    );
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(details["state"], "removed");
    install_version(&f, 2).unwrap();
    assert_ne!(sent_install_id(&fake, 1), first);
}

#[test]
fn agent_global_install_waits_for_core_card_answer() {
    let fake = Fake::new();
    let f = fixture(&fake, "agent-global-card");
    let manifest = audience_manifest(json!({"kind":"global"}));
    let hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest));
    let reply = install_audience(&f, &head(), &manifest).unwrap();
    assert_eq!(reply["state"], "pending");
    assert!(reply["card_id"].is_string());
    let requests = fake.calls("flow.install_request");
    assert_eq!(requests.len(), 1);
    let sent_manifest: Value = serde_json::from_str(
        requests[0]["params"]["flow_install"]["manifest_json"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(sent_manifest["audience"], json!({"kind":"global"}));
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    assert!(f.module.rt.outbox().unwrap().is_empty());
    let attempt = reply["attempt"].as_i64().unwrap();
    fake.enqueue(
        "flow.install_status",
        vec![Ok(
            json!({"state":"pending","code_hash":hash,"attempt":attempt}),
        )],
    );
    check_install_change(&f, FLOW);
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    fake.enqueue(
        "flow.install_status",
        vec![Ok(
            json!({"state":"active","code_hash":hash,"approval":{"kind":"card"}}),
        )],
    );
    check_install_change(&f, FLOW);
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        Some(1)
    );
    assert_eq!(
        entry(&f, "flow.health", FLOW)["approval"],
        json!({"kind":"card"})
    );
    assert_eq!(fake.calls("flow.install_status").len(), 2);
}

fn assert_global_policy_refused(f: &common::Fixture) {
    assert_pending(f);
    let health = entry(f, "flow.health", FLOW);
    let error = health["install_checks"][0]["error"].as_str().unwrap();
    for text in [
        "global audience requires a card approval",
        RULE,
        FLOW,
        "version 1",
    ] {
        assert!(error.contains(text), "{error}");
    }
    assert!(f.module.rt.outbox().unwrap().is_empty());
    assert!(
        f.module
            .rt
            .store()
            .read(|c| basal_core::schedule::table::load(c, FLOW))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Pending
    );
}

#[test]
fn global_policy_approval_is_refused_live() {
    for caller in [Caller::Operator, Caller::Local, head()] {
        for policy_reply_first in [true, false] {
            let fake = Fake::new();
            let f = fixture(&fake, "global-policy-live");
            let manifest = audience_manifest(json!({"kind":"global"}));
            let hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest));
            if policy_reply_first {
                fake.enqueue("flow.install_request", vec![Ok(policy_reply(&hash))]);
                // Even a card status cannot legitimize the policy reply's global reach.
                fake.enqueue(
                    "flow.install_status",
                    vec![Ok(
                        json!({"state":"active","code_hash":hash,"approval":{"kind":"card"}}),
                    )],
                );
                assert_eq!(
                    install_audience(&f, &caller, &manifest).unwrap_err().code,
                    "install_policy_unconfirmed"
                );
            } else {
                install_audience(&f, &caller, &manifest).unwrap();
                fake.enqueue("flow.install_status", vec![Ok(active(&hash))]);
                check_install_change(&f, FLOW);
            }
            assert_global_policy_refused(&f);
            assert_eq!(fake.calls("flow.install_status").len(), 1);
        }
    }
}

#[test]
fn self_and_workspace_audiences_accept_policy_approval() {
    for audience in [
        json!({"kind":"agent","id":"ag_synapse"}),
        json!({"kind":"workspace","id":"team"}),
    ] {
        let fake = Fake::new();
        fake.catalog.lock().unwrap()["modules"].as_array_mut().unwrap().push(json!({"module_id":"entorhinal","roles":[{"role":"management_surface","operations":[{"name":"enumerate","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}]}));
        fake.enqueue(
            "enumerate",
            vec![Ok(json!({"workspaces":[{"workspaceId":"team"}]}))],
        );
        let f = fixture(&fake, "audience-policy");
        let manifest = audience_manifest(audience);
        let hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest));
        fake.enqueue("flow.install_request", vec![Ok(policy_reply(&hash))]);
        fake.enqueue("flow.install_status", vec![Ok(active(&hash))]);
        let reply = install_audience(&f, &head(), &manifest).unwrap();
        assert_eq!(reply["state"], "approved");
        assert_eq!(reply["approval"], json!({"kind":"policy","rule":RULE}));
        assert_eq!(entry(&f, "flow.health", FLOW)["install_checks"], json!([]));
    }
}

#[test]
fn install_change_leaves_pending_unknown_or_mismatched_status_unapproved() {
    for status in [
        json!({"state":"unknown","code_hash":null}),
        json!({"state":"pending","code_hash":hash(FLOW,1),"attempt":7}),
        json!({"state":"held","code_hash":"ab".repeat(32),"reason":"scope_stale"}),
        active(&"ab".repeat(32)),
        json!({"state":"active","code_hash":"bad"}),
    ] {
        let (fake, f) = raised_fixture("change-not-approved");
        fake.enqueue("flow.install_status", vec![Ok(status)]);
        check_install_change(&f, FLOW);
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert_eq!(
            entry(&f, "flow.list", FLOW)["install_cards"][0]["state"],
            "pending"
        );
        assert_eq!(fake.calls("flow.install_status").len(), 1);
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn install_change_confirms_card_or_policy_provenance_in_the_shared_transaction() {
    for approval in [json!({"kind":"card"}), json!({"kind":"policy","rule":RULE})] {
        let (fake, f) = raised_fixture("change-approved");
        assert_eq!(
            f.module.rt.cards(FLOW).unwrap()[0].state,
            basal_core::cards::CardState::Pending
        );
        assert!(fake.calls("flow.install_status").is_empty());
        fake.enqueue(
            "flow.install_status",
            vec![Ok(
                json!({"state":"active","code_hash":hash(FLOW,1),"approval":approval}),
            )],
        );
        check_install_change(&f, FLOW);
        assert_eq!(fake.calls("flow.install_status").len(), 1);
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            Some(1)
        );
        for op in ["flow.list", "flow.health"] {
            let row = entry(&f, op, FLOW);
            assert_eq!(row["approval"], approval);
            assert_eq!(
                row["install_cards"],
                json!([{"version":1,"attempt":7,"state":"approved","rejected_reason":null,"disposition":null}])
            );
        }
        let schedules: i64 = f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*) FROM schedules WHERE flow_id=?1",
                    [FLOW],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(schedules, 1);
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn install_change_settles_declined_and_expired_cards_without_approving() {
    for state in ["declined", "expired"] {
        let (fake, f) = raised_fixture("change-terminal");
        fake.enqueue(
            "flow.install_status",
            vec![Ok(
                json!({"state":state,"code_hash":hash(FLOW,1),"attempt":7}),
            )],
        );
        check_install_change(&f, FLOW);
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        for op in ["flow.list", "flow.health"] {
            let row = entry(&f, op, FLOW);
            assert_eq!(row["state"], "unapproved");
            assert_eq!(
                row["install_cards"],
                json!([{"version":1,"attempt":7,"state":state,"rejected_reason":null,"disposition":null}])
            );
        }
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn install_change_skips_unknown_flows_and_settled_cards() {
    for state in ["active", "declined", "expired"] {
        let (fake, f) = raised_fixture("change-duplicate");
        check_install_change(&f, "absent");
        assert!(fake.calls("flow.install_status").is_empty());
        let mut status = json!({"state":state,"code_hash":hash(FLOW,1)});
        if state == "active" {
            status["approval"] = json!({"kind":"card"});
        }
        fake.enqueue("flow.install_status", vec![Ok(status)]);
        check_install_change(&f, FLOW);
        let before = f.module.rt.outbox().unwrap().len();
        for _ in 0..3 {
            check_install_change(&f, FLOW);
        }
        assert_eq!(fake.calls("flow.install_status").len(), 1);
        assert_eq!(f.module.rt.outbox().unwrap().len(), before);
        assert_eq!(before, 0);
    }
}

#[test]
fn install_cards_only_use_core_install_request_and_never_wake_answer_polling() {
    for catalog_consent in [false, true] {
        let fake = Fake::new();
        fake.catalog.lock().unwrap()["modules"]
            .as_array_mut()
            .unwrap()
            .push(json!({"module_id":"cingulate","roles":[],"capabilities":{"provides":["consent/v1"]}}));
        let f = common::fixture(
            "install-route",
            common::Options {
                hosts: Some(hosts(&fake, catalog_consent)),
                ..common::Options::default()
            },
        );
        install_version(&f, 1).unwrap();
        assert_eq!(fake.calls("flow.install_request").len(), 1);
        assert_eq!(fake.calls_to("prefrontal", "flow.install_request").len(), 1);
        assert!(fake.calls("consent.request").is_empty());
        assert!(!f.module.rt.has_open_cards().unwrap());
        assert!(
            !f.module
                .rt
                .has_open_cards_on(&basal_host::DecisionPath::Consent("cingulate".into()))
                .unwrap()
        );
    }
}

#[test]
fn matching_policy_reply_and_active_status_approve_on_both_consent_paths() {
    for catalog_consent in [false, true] {
        let fake = Fake::new();
        let f = common::fixture(
            "policy-active",
            common::Options {
                hosts: Some(hosts(&fake, catalog_consent)),
                install_gate: InstallGate::Core,
                ..common::Options::default()
            },
        );
        fake.enqueue(
            "flow.install_request",
            vec![Ok(policy_reply(&hash(FLOW, 1)))],
        );
        fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 1)))]);
        let reply = install_version(&f, 1).unwrap();
        assert_eq!(reply["state"], "approved");
        assert!(reply["card_id"].is_null());
        assert_eq!(reply["approval"], json!({"kind":"policy","rule":RULE}));
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            Some(1)
        );
        assert!(!f.module.rt.has_open_cards().unwrap());
        assert_eq!(fake.calls("flow.install_status").len(), 1);
        assert_eq!(
            fake.calls("flow.install_status")[0]["params"],
            json!({"flow_id":FLOW,"version":1})
        );
        for op in ["flow.list", "flow.health"] {
            let row = entry(&f, op, FLOW);
            assert_eq!(row["approval"], json!({"kind":"policy","rule":RULE}));
            assert_eq!(row["install_checks"], json!([]));
        }
        assert!(f.module.rt.outbox().unwrap().is_empty());
    }
}

#[test]
fn mismatched_policy_reply_hash_never_asks_status_or_approves() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-reply-mismatch");
    fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&"ab".repeat(32)))],
    );
    fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 1)))]);
    assert_eq!(
        install_version(&f, 1).unwrap_err().code,
        "install_policy_unconfirmed"
    );
    assert_pending(&f);
    assert!(fake.calls("flow.install_status").is_empty());
}

#[test]
fn policy_status_must_be_active_with_the_local_hash() {
    for reply in [
        json!({"state":"unknown","code_hash":null}),
        json!({"state":"revoked","code_hash":hash(FLOW,1)}),
        active(&"ab".repeat(32)),
        json!({"state":"active","code_hash":"malformed"}),
    ] {
        let fake = Fake::new();
        let f = fixture(&fake, "policy-status-refused");
        fake.enqueue(
            "flow.install_request",
            vec![Ok(policy_reply(&hash(FLOW, 1)))],
        );
        fake.enqueue("flow.install_status", vec![Ok(reply)]);
        assert_eq!(
            install_version(&f, 1).unwrap_err().code,
            "install_policy_unconfirmed"
        );
        assert_pending(&f);
        assert_eq!(fake.calls("flow.install_status").len(), 1);
    }
}

#[test]
fn unknown_install_outcome_is_an_error_even_with_a_valid_hash_or_card_id() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-unknown");
    let reply = json!({"outcome":"approved_maybe","elicitation_id":"el-unknown","rule":RULE,"code_hash":hash(FLOW,1)});
    fake.enqueue("flow.install_request", vec![Ok(reply.clone())]);
    assert!(decode_install_outcome(&reply).is_err());
    assert_eq!(
        install_version(&f, 1).unwrap_err().code,
        "consent_unavailable"
    );
    assert_pending(&f);
    assert!(fake.calls("flow.install_status").is_empty());
    for reply in [
        json!({"outcome":"approved_by_policy","rule":RULE}),
        json!({"outcome":"approved_by_policy","code_hash":hash(FLOW,1)}),
        json!({"outcome":"card_raised"}),
        json!({"outcome":null,"elicitation_id":"el"}),
    ] {
        assert!(decode_install_outcome(&reply).is_err());
    }
    assert_eq!(
        decode_install_outcome(&policy_reply(&hash(FLOW, 1))).unwrap(),
        InstallOutcome::ApprovedByPolicy {
            rule: RULE.into(),
            code_hash: hash(FLOW, 1)
        }
    );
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
            hosts: Some(hosts(&fake, false)),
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
fn startup_supersedes_stale_pending_card_without_checking_core_or_warning() {
    let fake = Fake::new();
    let logs = CapturedLogs::default();
    let f = common::fixture_with_store(
        "recover-stale-install-card",
        common::Options {
            hosts: Some(hosts(&fake, false)),
            install_gate: InstallGate::Core,
            ..common::Options::default()
        },
        |store| {
            seed(store.as_ref(), FLOW, true, true);
            record_v3(store.as_ref(), false);
            Ok(())
        },
    );

    let card = f.module.rt.cards(FLOW).unwrap().remove(0);
    assert_eq!(card.state, basal_core::cards::CardState::Stale);
    assert!(fake.calls("flow.install_status").is_empty());
    let state_and_error = f
        .module
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT state, install_check_error FROM installs WHERE flow_id=?1 AND version=1",
                [FLOW],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(state_and_error, ("superseded".into(), None));
    assert!(!logs.0.lock().unwrap().iter().any(|(level, fields)| {
        *level == tracing::Level::WARN && fields.contains("install approval remains pending")
    }));
}

#[test]
fn global_policy_approval_is_refused_at_startup() {
    for (card, confirmed) in [(false, false), (true, false), (true, true)] {
        let fake = Fake::new();
        let manifest = audience_manifest(json!({"kind":"global"}));
        let hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest));
        let f = common::fixture_with_store(
            "global-policy-startup",
            common::Options {
                hosts: Some(hosts(&fake, false)),
                install_gate: InstallGate::Core,
                ..common::Options::default()
            },
            |store| {
                seed_manifest(&store, FLOW, &manifest, card, confirmed);
                fake.enqueue("flow.install_status", vec![Ok(active(&hash))]);
                Ok(())
            },
        );
        assert_pending(&f);
        let health = entry(&f, "flow.health", FLOW);
        let error = health["install_checks"][0]["error"].as_str().unwrap();
        assert!(
            error.contains("global audience requires a card approval"),
            "{error}"
        );
        assert!(error.contains(RULE), "{error}");
        assert!(f.module.rt.outbox().unwrap().is_empty());
        assert!(
            f.module
                .rt
                .store()
                .read(|c| basal_core::schedule::table::load(c, FLOW))
                .unwrap()
                .is_none()
        );
        if card {
            assert_eq!(
                f.module.rt.cards(FLOW).unwrap()[0].state,
                basal_core::cards::CardState::Pending
            );
        }
        assert_eq!(fake.calls("flow.install_status").len(), 1);
        for _ in 0..3 {
            f.module.engine.run_until_idle(10).unwrap();
        }
        assert_eq!(fake.calls("flow.install_status").len(), 1);
    }
}

struct StartupTransport {
    fake: Arc<Fake>,
}

impl Transport for StartupTransport {
    fn catalog(&self) -> Result<Value, WireError> {
        self.fake.catalog()
    }
    fn tool(
        &self,
        module: &str,
        name: &str,
        arguments: Value,
        call_key: &str,
    ) -> Result<Value, WireError> {
        self.fake.tool(module, name, arguments, call_key)
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        let reply = self.fake.management(module, op, params.clone());
        if op != "flow.install_status" {
            return reply;
        }
        let id = params["flow_id"].as_str().unwrap();
        // Reply by flow identity, not query order: an extra query must expose
        // the wrong eligibility decision, not shift another flow's fixture.
        Ok(match id {
            "unknown" => json!({"state":"unknown","code_hash":null}),
            "revoked" => json!({"state":"revoked","code_hash":hash(id,1)}),
            "wrong-hash" => active(&"ab".repeat(32)),
            "legacy" => json!({"state":"active","code_hash":hash(id,1)}),
            "card-provenance" => {
                json!({"state":"active","code_hash":hash(id,1),"approval":{"kind":"card"}})
            }
            _ => active(&hash(id, 1)),
        })
    }
}

#[test]
fn startup_checks_every_undecided_card_and_pending_policy_once() {
    let fake = Fake::new();
    let ids = [
        "active",
        "saved-request",
        "legacy",
        "card-provenance",
        "unknown",
        "revoked",
        "wrong-hash",
        "confirmed-card",
        "rejected",
        "approved",
    ];
    let f = common::fixture_with_store(
        "policy-startup",
        common::Options {
            hosts: Some(hosts_transport(
                Arc::new(StartupTransport { fake: fake.clone() }),
                false,
            )),
            install_gate: InstallGate::Core,
            ..common::Options::default()
        },
        |store| {
            for id in ids {
                seed(
                    &store,
                    id,
                    id != "active" && id != "legacy" && id != "card-provenance",
                    id == "confirmed-card",
                );
            }
            store
                .write(|tx| {
                    tx.execute(
                        "UPDATE install_cards SET state='rejected',decided_by='operator',decided_at=0 WHERE flow_id='rejected'",
                        [],
                    )?;
                    install::approve(
                        tx,
                        "approved",
                        1,
                        &basal_core::ids::code_hash(SCRIPT, &manifest("approved", 1)),
                        ("old", install::ApprovalProvenance::Card),
                        install::ApprovalProof::Card,
                        common::T0,
                        &Default::default(),
                    )
                    .unwrap();
                    Ok(())
                })
                .unwrap();
            Ok(())
        },
    );
    for id in [
        "active",
        "saved-request",
        "legacy",
        "card-provenance",
        "confirmed-card",
        "approved",
    ] {
        assert_eq!(
            f.module.rt.flow(id).unwrap().unwrap().approved_version,
            Some(1),
            "{id}"
        );
    }
    for id in ["unknown", "revoked", "wrong-hash", "rejected"] {
        assert_eq!(
            f.module.rt.flow(id).unwrap().unwrap().approved_version,
            None,
            "{id}"
        );
    }
    assert_eq!(
        entry(&f, "flow.list", "active")["approval"],
        json!({"kind":"policy","rule":RULE})
    );
    assert_eq!(
        entry(&f, "flow.health", "saved-request")["approval"],
        json!({"kind":"policy","rule":RULE})
    );
    assert_eq!(
        entry(&f, "flow.list", "legacy")["approval"],
        json!({"kind":"unknown"})
    );
    assert_eq!(
        entry(&f, "flow.list", "card-provenance")["approval"],
        json!({"kind":"card"})
    );
    let checked: Vec<_> = fake
        .calls("flow.install_status")
        .iter()
        .map(|call| call["params"]["flow_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        checked,
        [
            "active",
            "card-provenance",
            "confirmed-card",
            "legacy",
            "revoked",
            "saved-request",
            "unknown",
            "wrong-hash"
        ]
    );
    for _ in 0..5 {
        f.module.engine.run_until_idle(10).unwrap();
    }
    assert_eq!(fake.calls("flow.install_status").len(), 8);
}

#[test]
fn startup_recovers_declined_expired_and_pending_cards_once() {
    let fake = Fake::new();
    for state in ["declined", "expired", "pending"] {
        let f = common::fixture_with_store(
            "startup-card",
            common::Options {
                hosts: Some(hosts(&fake, false)),
                ..common::Options::default()
            },
            |store| {
                seed(&store, FLOW, true, true);
                fake.enqueue(
                    "flow.install_status",
                    vec![Ok(
                        json!({"state":state,"code_hash":hash(FLOW,1),"attempt":7}),
                    )],
                );
                Ok(())
            },
        );
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        for op in ["flow.list", "flow.health"] {
            assert_eq!(
                entry(&f, op, FLOW)["install_cards"],
                json!([{"version":1,"attempt":7,"state":state,"rejected_reason":null,"disposition":null}])
            );
        }
        let before = fake.calls("flow.install_status").len();
        for _ in 0..5 {
            f.module.engine.run_until_idle(10).unwrap();
        }
        assert_eq!(fake.calls("flow.install_status").len(), before);
    }
    assert_eq!(fake.calls("flow.install_status").len(), 3);
}

#[test]
fn startup_rejected_install_status_settles_once_and_stays_settled() {
    let fake = Fake::new();
    let reason = "store_decode";
    let disposition = "approved_not_executed";
    let f = common::fixture_with_store(
        "startup-rejected-card",
        common::Options {
            hosts: Some(hosts(&fake, false)),
            ..common::Options::default()
        },
        |store| {
            seed(&store, FLOW, true, true);
            fake.enqueue(
                "flow.install_status",
                vec![Ok(json!({
                    "state":"rejected",
                    "code_hash":hash(FLOW,1),
                    "attempt":7,
                    "rejected_reason":reason,
                    "disposition":disposition
                }))],
            );
            Ok(())
        },
    );
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    let card = f.module.rt.cards(FLOW).unwrap().remove(0);
    assert_eq!(card.state, basal_core::cards::CardState::Rejected);
    assert_eq!(card.rejected_reason.as_deref(), Some(reason));
    assert_eq!(card.disposition.as_deref(), Some(disposition));
    let expected = json!([{
        "version":1,
        "attempt":7,
        "state":"rejected",
        "rejected_reason":reason,
        "disposition":disposition
    }]);
    for op in ["flow.list", "flow.health"] {
        let row = entry(&f, op, FLOW);
        assert_eq!(row["state"], "unapproved");
        assert_eq!(row["install_cards"], expected);
    }
    assert!(f.module.rt.outbox().unwrap().is_empty());
    assert_eq!(fake.calls("flow.install_status").len(), 1);

    // Startup recovery only asks about pending cards, even on another restart.
    f.module.rt.recover_cardless_installs().unwrap();
    f.module.engine.run_until_idle(10).unwrap();
    assert_eq!(fake.calls("flow.install_status").len(), 1);
    assert!(f.module.rt.outbox().unwrap().is_empty());
}

#[test]
fn unknown_install_status_keeps_card_pending() {
    let fake = Fake::new();
    let f = common::fixture_with_store(
        "startup-unknown-install-status",
        common::Options {
            hosts: Some(hosts(&fake, false)),
            ..common::Options::default()
        },
        |store| {
            seed(&store, FLOW, true, true);
            fake.enqueue(
                "flow.install_status",
                vec![Ok(json!({
                    "state":"future_state",
                    "code_hash":hash(FLOW,1),
                    "attempt":7
                }))],
            );
            Ok(())
        },
    );
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Pending
    );
    for op in ["flow.list", "flow.health"] {
        assert_eq!(
            entry(&f, op, FLOW)["install_cards"],
            json!([{
                "version":1,
                "attempt":7,
                "state":"pending",
                "rejected_reason":null,
                "disposition":null
            }])
        );
        assert!(
            entry(&f, op, FLOW)["install_checks"][0]["error"]
                .as_str()
                .unwrap()
                .contains("unrecognised install status")
        );
    }
    assert!(f.module.rt.outbox().unwrap().is_empty());
    assert_eq!(fake.calls("flow.install_status").len(), 1);
}

#[test]
fn idle_policy_install_has_zero_status_calls_after_confirmation() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-idle");
    fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&hash(FLOW, 1)))],
    );
    fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 1)))]);
    install_version(&f, 1).unwrap();
    let before = fake.calls("flow.install_status").len();
    assert_eq!(before, 1);
    for _ in 0..5 {
        f.module.engine.run_until_idle(10).unwrap();
        entry(&f, "flow.list", FLOW);
        entry(&f, "flow.health", FLOW);
    }
    assert_eq!(fake.calls("flow.install_status").len(), before);

    // A pending install must not cause idle retries of install_status.
    let pending_fake = Fake::new();
    let pending = fixture(&pending_fake, "policy-idle-pending");
    pending_fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&hash(FLOW, 1)))],
    );
    pending_fake.enqueue(
        "flow.install_status",
        vec![Ok(json!({"state":"unknown","code_hash":null}))],
    );
    assert!(install_version(&pending, 1).is_err());
    let before = pending_fake.calls("flow.install_status").len();
    assert_eq!(before, 1);
    for _ in 0..5 {
        pending.module.engine.run_until_idle(10).unwrap();
    }
    assert_eq!(pending_fake.calls("flow.install_status").len(), before);
}

#[test]
fn policy_approval_uses_card_version_schedule_and_core_disable_rules() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-version-rules");
    let first = install_version(&f, 1).unwrap();
    f.module
        .rt
        .decide_card(
            first["card_id"].as_str().unwrap(),
            basal_core::cards::Decision::Approve,
            "operator",
        )
        .unwrap();
    let old_run = common::admit(&f, FLOW, "old");
    f.module
        .rt
        .disable_flow(FLOW, &basal_core::Actor::Core, "install_revoked")
        .unwrap();
    fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&hash(FLOW, 2)))],
    );
    fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 2)))]);
    install_version(&f, 2).unwrap();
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
    fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&hash(FLOW, 3)))],
    );
    fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 3)))]);
    install_version(&f, 3).unwrap();
    assert!(!f.module.rt.flow(FLOW).unwrap().unwrap().enabled);
}

#[test]
fn policy_provenance_and_approval_roll_back_in_one_transaction() {
    let fake = Fake::new();
    let f = fixture(&fake, "policy-atomic");
    let first = install_version(&f, 1).unwrap();
    f.module
        .rt
        .decide_card(
            first["card_id"].as_str().unwrap(),
            basal_core::cards::Decision::Approve,
            "operator",
        )
        .unwrap();
    f.module
        .rt
        .disable_flow(FLOW, &basal_core::Actor::Core, "install_revoked")
        .unwrap();
    f.module.rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER refuse_policy_provenance BEFORE UPDATE OF approval_rule ON installs WHEN NEW.approval_rule IS NOT NULL BEGIN SELECT RAISE(ABORT,'provenance unavailable'); END;")?;
        Ok(())
    }).unwrap();
    fake.enqueue(
        "flow.install_request",
        vec![Ok(policy_reply(&hash(FLOW, 2)))],
    );
    fake.enqueue("flow.install_status", vec![Ok(active(&hash(FLOW, 2)))]);
    assert!(install_version(&f, 2).is_err());
    let flow = f.module.rt.flow(FLOW).unwrap().unwrap();
    assert_eq!(flow.approved_version, Some(1));
    assert!(!flow.enabled);
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap().last().unwrap().state,
        basal_core::cards::CardState::Pending
    );
    f.module.rt.store().read(|c| {
        let row: (String,Option<String>,Option<String>) = c.query_row("SELECT state,approval_ref,approval_rule FROM installs WHERE flow_id=?1 AND version=2", [FLOW], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        assert_eq!(row,("validated".into(),None,None));
        assert_eq!(c.query_row("SELECT state FROM installs WHERE flow_id=?1 AND version=1",[FLOW],|r|r.get::<_,String>(0))?,"approved");
        assert_eq!(basal_core::schedule::table::load(c,FLOW)?.unwrap().version,1);
        Ok(())
    }).unwrap();
}
