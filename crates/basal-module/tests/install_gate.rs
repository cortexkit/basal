//! End-to-end gate checks against local approvals and catalog reports.

mod common;
mod wire;

use std::sync::Arc;

use basal_core::{InstallGate, NoHooks, RunState};
use basal_host::core_consent::CoreConsent;
use basal_host::core_host::{CoreHost, decode_install_status};
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::WireError;
use basal_host::{Host, InstallStatus};
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use serde_json::{Value, json};
use wire::Fake;

const FLOW: &str = "gate-flow";
const SCRIPT: &str = "return 1;";

fn manifest() -> Value {
    json!({"id":FLOW,"version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Report to Synapse","trigger":{"schedule":{"interval":"1h"}},"sinks":[{"agent":"SYNAPSE","digest_max":"piggyback"}],"ops":[{"module":"mock","op":"echo"}]})
}

fn gated(fake: &Arc<Fake>, tag: &str) -> common::Fixture {
    fake.list_consent_provider();
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    common::fixture(
        tag,
        common::Options {
            hosts: Some(Hosts {
                transport: Arc::new(basal_module::unconfigured::UnconfiguredTransport),
                host: Arc::new(RoutingHost::new(
                    Arc::new(ModuleOpsHost::new(fake.clone(), catalog.clone())),
                    Arc::new(CoreHost::new(fake.clone())),
                )),
                catalog,
                consent: Arc::new(CoreConsent::new(fake.clone())),
                hooks: Arc::new(NoHooks),
            }),
            install_gate: InstallGate::Core,
            dry_run_max_fires: Some(0),
            ..common::Options::with_worker()
        },
    )
}

fn install_approved(f: &common::Fixture) {
    let reply = common::install(f, &Caller::Operator, SCRIPT, &manifest());
    f.module
        .rt
        .decide_card(
            reply["card_id"].as_str().unwrap(),
            basal_core::cards::Decision::Approve,
            "fixture",
        )
        .unwrap();
}

fn health_entry(f: &common::Fixture) -> Value {
    let h = f
        .module
        .handle(&Caller::Operator, "flow.health", Value::Null)
        .expect("health");
    h["flows"]
        .as_array()
        .and_then(|a| a.iter().find(|e| e["flow_id"] == FLOW).cloned())
        .expect("the flow is listed")
}

#[test]
fn retired_revocation_hint_cannot_change_local_approval() {
    let fake = Fake::new();
    let f = gated(&fake, "revoke-hint-removed");
    install_approved(&f);
    for caller in [Caller::Core, Caller::Operator] {
        for (flow, version, hash) in [(FLOW, 1, "cd".repeat(32)), ("unknown", 0, "bad".into())] {
            let result = f.module.handle(
                &caller,
                "flow.install_revoked",
                json!({"flow_id":flow,"version":version,"code_hash":hash}),
            );
            assert_eq!(result.unwrap_err().code, "unknown_method");
        }
    }
    assert!(fake.calls("flow.install_status").is_empty());
    assert_eq!(health_entry(&f)["state"], "enabled");
    assert!(
        f.module
            .rt
            .store()
            .read(|c| basal_core::install::revocation(c, FLOW, 1))
            .unwrap()
            .is_none()
    );
}

#[test]
fn repeating_a_local_revocation_does_not_publish_twice() {
    let f = local_fixture("revoke-repeat");
    revoke_locally(&f);
    let repeated = f
        .module
        .rt
        .store()
        .write(|tx| basal_core::install::revoke(tx, FLOW, 1, "duplicate", common::T0))
        .unwrap();
    assert!(!repeated);
    let events = f.module.rt.pending_version_events(10).unwrap();
    let states: Vec<Value> = events
        .iter()
        .map(|event| serde_json::from_str::<Value>(&event.body).unwrap()["state"].clone())
        .collect();
    assert_eq!(states, ["active", "revoked"]);
    assert_eq!(health_entry(&f)["state"], "unapproved");
}

/// Asserts the run never activated and was cancelled, and that `flow.health`
/// lists the flow as no longer enabled: `unapproved`, disabled by core.
fn assert_cancelled_and_unapproved(f: &common::Fixture, run_id: &str) {
    let run = f.module.rt.run(run_id).expect("run");
    assert_eq!(run.state, RunState::Cancelled, "{run:#?}");
    assert_eq!(f.module.rt.activation_count(run_id).expect("count"), 0);
    let entry = health_entry(f);
    assert_eq!(entry["state"], "unapproved", "{entry:#}");
    assert!(entry["approved_version"].is_null(), "{entry:#}");
    assert_eq!(entry["disabled"]["by"], "core", "{entry:#}");
    let listed = list_entry(f);
    assert_eq!(listed["state"], "unapproved", "{listed:#}");
    assert_eq!(listed["disabled"]["by"], "core", "{listed:#}");
}

fn list_entry(f: &common::Fixture) -> Value {
    let listed = f
        .module
        .handle(&Caller::Operator, "flow.list", json!({}))
        .expect("list");
    listed["flows"]
        .as_array()
        .and_then(|a| a.iter().find(|e| e["flow_id"] == FLOW).cloned())
        .expect("the flow is listed")
}

fn local_fixture(tag: &str) -> common::Fixture {
    let f = common::fixture(
        tag,
        common::Options {
            dry_run_max_fires: Some(0),
            ..common::Options::with_worker()
        },
    );
    common::install_approved(&f, &Caller::Operator, SCRIPT, &manifest());
    f
}

fn revoke_locally(f: &common::Fixture) {
    assert!(
        f.module
            .rt
            .store()
            .write(|tx| basal_core::install::revoke(
                tx,
                FLOW,
                1,
                "operator revoked this version",
                f.module.rt.config().clock.now_ms()
            ))
            .unwrap()
    );
}
#[test]
fn fresh_store_installs_approves_and_runs_without_import_marker() {
    let f = common::fixture(
        "gate-fresh-store",
        common::Options {
            dry_run_max_fires: Some(0),
            ..common::Options::with_worker()
        },
    );
    assert!(
        f.module
            .rt
            .store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM meta WHERE key='approvals_import_done')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .unwrap()
    );
    common::install_approved(&f, &Caller::Operator, SCRIPT, &manifest());
    let run_id = common::admit(&f, FLOW, "one");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Succeeded);
}

#[test]
fn active_with_the_runs_code_hash_activates() {
    let f = local_fixture("gate-local-active");
    let run_id = common::admit(&f, FLOW, "one");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(
        f.module.rt.run(&run_id).expect("run").state,
        RunState::Succeeded
    );
    assert_eq!(health_entry(&f)["state"], "enabled");
}

#[test]
fn active_with_another_code_hash_is_revoked() {
    let f = local_fixture("gate-local-mismatch");
    let run_id = common::admit(&f, FLOW, "one");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET code_hash=?1 WHERE flow_id=?2 AND version=1",
                rusqlite::params![[0xcdu8; 32].as_slice(), FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    f.module.engine.run_until_idle(20).expect("idle");
    assert_cancelled_and_unapproved(&f, &run_id);
    let detail = f.module.rt.run(&run_id).unwrap().error_detail.unwrap();
    assert!(detail.contains(&"cd".repeat(32)), "{detail}");
}

/// Revocation cancels a queued run and stops the next scheduled admission.
#[test]
fn locally_revoked_version_does_not_activate_or_admit_new_runs() {
    let f = local_fixture("gate-local-revoked");
    let queued = common::admit(&f, FLOW, "queued-before-revoke");
    revoke_locally(&f);
    f.clock.advance(common::HOUR);
    f.module.engine.run_until_idle(20).expect("idle");
    let run_count = || {
        f.module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*) FROM run_identities WHERE flow_id=?1",
                    [FLOW],
                    |r| r.get::<_, u32>(0),
                )?)
            })
            .unwrap()
    };
    assert_eq!(run_count(), 1, "the revoked schedule admitted no new run");
    assert_cancelled_and_unapproved(&f, &queued);
    // The schedule stopped with the disable: the next due time admits
    // nothing.
    f.clock.advance(common::HOUR);
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(run_count(), 1);
}

/// Local revocation is not an auto-disable. A new local approval can restore
/// the flow without asking the operator to confirm a re-enable card.
#[test]
fn local_revocation_raises_no_reenable_card_and_new_approval_brings_the_flow_back() {
    let f = local_fixture("gate-local-back");
    let run_id = common::admit(&f, FLOW, "one");
    revoke_locally(&f);
    for _ in 0..3 {
        f.module.engine.run_until_idle(20).expect("idle");
    }
    assert_cancelled_and_unapproved(&f, &run_id);
    assert!(
        f.module.rt.decision_cards().expect("cards").is_empty(),
        "basal recorded no decision card"
    );
    assert!(
        f.consent.decision_cards().is_empty(),
        "no re-enable card was filed"
    );

    let mut v2 = manifest();
    v2["version"] = json!(2);
    v2["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    common::install_approved(&f, &Caller::Operator, "return 2;", &v2);
    let listed = list_entry(&f);
    assert_eq!(listed["state"], "enabled", "{listed:#}");
    assert_eq!(listed["approved_version"], 2);
    assert!(listed["disabled"].is_null(), "{listed:#}");
    let next = common::admit(&f, FLOW, "two");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(
        f.module.rt.run(&next).expect("run").state,
        RunState::Succeeded
    );
}

#[test]
fn unapproved_local_card_states_keep_the_run_pending() {
    use basal_core::run_records::State;
    for state in ["pending", "declined", "expired", "rejected"] {
        let fake = Fake::new();
        let f = gated(&fake, "gate-not-approved");
        common::install(&f, &Caller::Operator, SCRIPT, &manifest());
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE install_cards SET state=?1,
                decided_by=CASE WHEN ?1='pending' THEN NULL ELSE 'operator' END,
                decided_at=CASE WHEN ?1='pending' THEN NULL ELSE ?3 END WHERE flow_id=?2",
                    rusqlite::params![state, FLOW, common::T0],
                )?;
                Ok(())
            })
            .unwrap();
        // Admission normally refuses this version. Simulate a run already
        // queued so we can distinguish a deferred activation from dispatch.
        f.module
            .rt
            .fixture_run(
                "queued",
                FLOW,
                1,
                SCRIPT,
                &manifest().to_string(),
                State::new(common::T0),
            )
            .unwrap();
        f.module.rt.set_test_flow_head_ready(FLOW, 1, true);
        f.module.engine.run_until_idle(20).unwrap();
        assert_eq!(f.module.rt.run("queued").unwrap().state, RunState::Pending);
        assert_eq!(f.module.rt.activation_count("queued").unwrap(), 0);
        assert!(health_entry(&f)["approved_version"].is_null());
        assert!(fake.calls("flow.install_status").is_empty());
    }
}

#[test]
fn missing_head_slot_keeps_run_pending_without_a_hot_loop() {
    let fake = Fake::new();
    let f = gated(&fake, "gate-no-slot");
    install_approved(&f);
    let run_id = common::admit(&f, FLOW, "one");
    f.module
        .engine
        .run_until_idle(20)
        .expect("a deferred run is not progress");
    for _ in 0..10 {
        f.module.engine.pass().unwrap();
        f.module.engine.wait_quiet();
        assert!(f.module.rt.startable().unwrap().is_empty());
    }
    let run = f.module.rt.run(&run_id).unwrap();
    assert_eq!(run.state, RunState::Pending);
    assert_eq!(run.error_kind, None);
    assert_eq!(f.module.rt.activation_count(&run_id).unwrap(), 0);
    f.clock.advance(1_000);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Pending);
    f.module.rt.set_test_flow_head_ready(FLOW, 1, true);
    f.clock.advance(1_999);
    assert!(f.module.rt.startable().unwrap().is_empty());
    f.clock.advance(1);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Succeeded);
    assert_eq!(f.module.rt.activation_count(&run_id).unwrap(), 1);
    assert!(fake.calls("flow.install_status").is_empty());
}

#[test]
fn local_gate_does_not_need_a_prefrontal_status_reply() {
    for upstream in [
        Ok(json!({"state":"unknown","code_hash":null})),
        Ok(json!({"state":"active"})),
        Err(WireError::NeverSent("offline".into())),
    ] {
        let fake = Fake::new();
        let f = gated(&fake, "gate-no-upstream");
        install_approved(&f);
        f.module.rt.set_test_flow_head_ready(FLOW, 1, true);
        fake.enqueue("flow.install_status", vec![upstream]);
        *fake.catalog.lock().unwrap() = json!({"generation":2,"modules":[]});
        let run_id = common::admit(&f, FLOW, "one");
        f.module.engine.run_until_idle(20).unwrap();
        assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Succeeded);
        assert_eq!(health_entry(&f)["state"], "enabled");
        assert!(fake.calls("flow.install_status").is_empty());
    }
}
fn catalog_instance(tag: &str) -> (common::Fixture, String) {
    let f = common::fixture(tag, common::Options::with_worker());
    let manifest = json!({"id":"hold-parent","version":1,"purpose":"Check a local catalog hold",
        "explanation":"A held package delays the run without disabling its instance.",
        "trigger":{"schedule":{"interval":"1h"}}});
    f.module
        .rt
        .register_package(SCRIPT, &manifest.to_string())
        .unwrap();
    f.module
        .rt
        .seed_legacy_package_catalog(
            "hold-parent",
            1,
            "hold-parent-v1",
            &json!({"name":"@example/hold-parent","version":"1.0.0","abilities":[]}),
        )
        .unwrap();
    f.module
        .rt
        .approve_package_fixture("hold-parent", 1)
        .unwrap();
    let instance = f
        .module
        .rt
        .ensure_instance("hold-parent", 1, "ALF", 1)
        .unwrap();
    (f, instance["flow_id"].as_str().unwrap().into())
}

fn catalog_report(f: &common::Fixture, state: &str, at: u32, catalog: Option<Value>) {
    let mut report = json!({"package":"hold-parent","version":1,"state":state,"observed_at_ms":at});
    if let Some(catalog) = catalog {
        report["catalog"] = catalog;
    }
    assert_eq!(
        f.module
            .handle(&Caller::Core, "package.catalog_status", report)
            .unwrap(),
        json!({"applied":true})
    );
}
#[test]
fn held_install_is_visible_in_operator_readers_until_active() {
    let (f, flow) = catalog_instance("gate-local-held");
    let id = common::admit(&f, &flow, "held");
    for (i, since) in [Some(900100), None].into_iter().enumerate() {
        let mut catalog = json!({"code":"catalog_status_stale","state":"held"});
        if let Some(since) = since {
            catalog["stale_since_ms"] = json!(since);
        }
        catalog_report(&f, "stale", i as u32 + 1, Some(catalog));
        f.module.engine.run_until_idle(20).unwrap();
        assert_eq!(f.module.rt.run(&id).unwrap().state, RunState::Pending);
        let mut expected = json!({"reason":"catalog_status_stale"});
        if let Some(since) = since {
            expected["since_ms"] = json!(since);
        }
        let overview = f
            .module
            .handle(&Caller::Operator, "flow.overview", json!({}))
            .unwrap();
        let details = f
            .module
            .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
            .unwrap();
        let list = f
            .module
            .handle(&Caller::Operator, "flow.list", json!({}))
            .unwrap();
        for row in [&overview["flows"][0], &details, &list["flows"][0]] {
            assert_eq!(row["install_hold"], expected, "{row:#}");
            assert_eq!(row["state"], "enabled");
            assert!(row["last_run"].is_null());
            assert!(row["disabled"].is_null());
        }
        f.clock.advance(if since.is_some() { 1_000 } else { 2_000 });
    }
    catalog_report(&f, "fresh", 3, None);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(f.module.rt.run(&id).unwrap().state, RunState::Succeeded);
    let overview = f
        .module
        .handle(&Caller::Operator, "flow.overview", json!({}))
        .unwrap();
    let details = f
        .module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
        .unwrap();
    let list = f
        .module
        .handle(&Caller::Operator, "flow.list", json!({}))
        .unwrap();
    for row in [&overview["flows"][0], &details, &list["flows"][0]] {
        assert!(row.get("install_hold").is_none(), "{row:#}");
        assert_eq!(row["state"], "enabled");
    }
}

#[test]
fn catalog_hold_does_not_revoke_the_instance() {
    let (f, id) = catalog_instance("gate-local-held-revocation");
    catalog_report(&f, "stale", 1, Some(json!({"code":"catalog_status_stale"})));
    let flow = f.module.rt.flow(&id).unwrap().unwrap();
    assert!(flow.enabled);
    assert_eq!(flow.approved_version, Some(1));
    assert!(
        f.module
            .rt
            .store()
            .read(|c| basal_core::install::revocation(c, &id, 1))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.module.rt.install_status(&id, None).unwrap()["state"],
        "held"
    );
}

/// Known `flow.install_status` states are decoded strictly. Active, held,
/// pending, executed, declined and expired states require a valid hash; revoked and
/// rejected may omit the hash but never carry a malformed one, and unknown must
/// have no hash.
#[test]
fn install_status_replies_decode_strictly() {
    let hash = "0123456789abcdef".repeat(4);
    assert_eq!(
        decode_install_status(&json!({"state":"active","code_hash":hash})),
        Ok(InstallStatus::Active {
            code_hash: hash.clone(),
            scope: None,
        })
    );
    assert_eq!(
        decode_install_status(&json!({"state":"revoked","code_hash":hash})),
        Ok(InstallStatus::Revoked {
            code_hash: Some(hash.clone())
        })
    );
    // Core answers a revoked template instance with no hash. That is still a
    // revocation, never an unreadable reply the gate would retry forever.
    assert_eq!(
        decode_install_status(&json!({"state":"revoked","code_hash":null})),
        Ok(InstallStatus::Revoked { code_hash: None })
    );
    assert_eq!(
        decode_install_status(&json!({"state":"revoked"})),
        Ok(InstallStatus::Revoked { code_hash: None })
    );
    for bad in [json!("not-a-hash"), json!(7), json!("")] {
        assert!(
            decode_install_status(&json!({"state":"revoked","code_hash":bad})).is_err(),
            "{bad}"
        );
    }
    assert_eq!(
        decode_install_status(&json!({"state":"unknown","code_hash":null})),
        Ok(InstallStatus::Unknown)
    );
    for (state, expected) in [
        (
            "pending",
            InstallStatus::Pending {
                code_hash: hash.clone(),
            },
        ),
        (
            "declined",
            InstallStatus::Declined {
                code_hash: hash.clone(),
            },
        ),
        (
            "expired",
            InstallStatus::Expired {
                code_hash: hash.clone(),
            },
        ),
    ] {
        assert_eq!(
            decode_install_status(&json!({"state":state,"code_hash":hash,"attempt":1})),
            Ok(expected)
        );
        for bad in [
            json!({"state":state}),
            json!({"state":state,"code_hash":null}),
            json!({"state":state,"code_hash":"bad"}),
        ] {
            assert!(decode_install_status(&bad).is_err());
        }
    }
    assert_eq!(
        decode_install_status(&json!({
            "state":"rejected",
            "code_hash":hash,
            "attempt":7,
            "rejected_reason":"store_decode",
            "disposition":"approved_not_executed",
            "scope":{
                "owner":{"kind":"reserved","module_id":"prefrontal"},
                "ref":"0123456789abcdef0123456789abcdef",
                "epoch":1
            },
            "flow_scope_targets":["broca"]
        })),
        Ok(InstallStatus::Rejected {
            code_hash: Some(hash.clone()),
            attempt: Some(7),
            rejected_reason: Some("store_decode".into()),
            disposition: Some("approved_not_executed".into()),
        })
    );
    assert_eq!(
        decode_install_status(&json!({"state":"rejected","code_hash":null})),
        Ok(InstallStatus::Rejected {
            code_hash: None,
            attempt: None,
            rejected_reason: None,
            disposition: None,
        })
    );
    for bad in [
        json!({"state":"rejected","code_hash":"bad"}),
        json!({"state":"rejected","attempt":0}),
        json!({"state":"rejected","rejected_reason":false}),
        json!({"state":"rejected","disposition":"x".repeat(257)}),
    ] {
        assert!(decode_install_status(&bad).is_err(), "{bad}");
    }
    assert_eq!(
        decode_install_status(&json!({"state":"executed","code_hash":hash})),
        Ok(InstallStatus::Pending {
            code_hash: hash.clone(),
        })
    );
    for bad in [
        json!({"state":"active","code_hash":null}),
        json!({"state":"active","code_hash":hash.to_uppercase()}),
        json!({"state":"active","code_hash":"abc"}),
        json!({"state":"unknown","code_hash":hash}),
        json!({"state":"superseded","code_hash":hash}),
        json!({"code_hash":hash}),
        json!(null),
    ] {
        assert!(decode_install_status(&bad).is_err(), "{bad}");
    }
    // A refusal from core is no answer either.
    let fake = Fake::new();
    fake.enqueue(
        "flow.install_status",
        vec![Err(WireError::Refused {
            code: "elicitation_requester_refused".into(),
            message: "only basal".into(),
        })],
    );
    assert!(CoreHost::new(fake.clone()).install_status(FLOW, 1).is_err());
}

/// A flow install card sent to Cingulate spells an unstated placement as null.
#[test]
fn cingulate_card_renders_only_manifest_placement() {
    let fake = Fake::new();
    let f = gated(&fake, "gate-wire-placement");
    common::install(&f, &Caller::Operator, SCRIPT, &manifest());
    let sent = fake.install_requests().remove(0);
    assert_eq!(sent["flow_install"].get("placement"), Some(&Value::Null));

    let mut placed = manifest();
    placed["id"] = json!("placed-flow");
    placed["placement"] = json!("machine:local");
    common::install(&f, &Caller::Operator, SCRIPT, &placed);
    let sent = fake.install_requests().remove(1);
    assert_eq!(sent["flow_install"]["placement"], "machine:local");
}
