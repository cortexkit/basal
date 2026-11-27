//! End-to-end gate checks against local approvals and catalog reports, plus
//! compatibility fixtures for the former prefrontal install protocol.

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

/// A module whose host reaches the fake core over the wire, with the
/// install gate on, as production runs.
fn gated(fake: &Arc<Fake>, tag: &str) -> (common::Fixture, Arc<CoreConsent>) {
    gated_with_options(fake, tag, common::Options::default())
}

fn gated_with_worker(fake: &Arc<Fake>, tag: &str) -> (common::Fixture, Arc<CoreConsent>) {
    gated_with_options(fake, tag, common::Options::with_worker())
}

fn gated_with_options(
    fake: &Arc<Fake>,
    tag: &str,
    options: common::Options,
) -> (common::Fixture, Arc<CoreConsent>) {
    let consent = Arc::new(CoreConsent::new(fake.clone()));
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    let hosts = Hosts {
        transport: Arc::new(basal_module::unconfigured::UnconfiguredTransport),
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(fake.clone(), catalog.clone())),
            Arc::new(CoreHost::new(fake.clone())),
        )),
        catalog,
        consent: consent.clone(),
        hooks: Arc::new(NoHooks),
    };
    let f = common::fixture(
        tag,
        common::Options {
            hosts: Some(hosts),
            install_gate: InstallGate::Core,
            ..options
        },
    );
    (f, consent)
}

/// Seeds local approval so these tests isolate activation-time status checks.
/// `in_core` says whether core also holds the approved install.
fn install_approved(f: &common::Fixture, fake: &Fake, _consent: &CoreConsent, in_core: bool) {
    let reply = common::install(f, &Caller::Operator, SCRIPT, &manifest());
    f.module
        .rt
        .decide_card(
            reply["card_id"].as_str().unwrap(),
            basal_core::cards::Decision::Approve,
            "fixture",
        )
        .unwrap();
    if in_core {
        fake.approve_install(FLOW, 1);
    }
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

fn status_calls(fake: &Fake) -> Vec<Value> {
    fake.calls("flow.install_status")
}

fn revoke_hint(
    f: &common::Fixture,
    caller: &Caller,
    flow: &str,
) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(caller, "flow.install_revoked", json!({
        "flow_id":flow, "version":1,
        "code_hash":basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest().to_string()))
    }))
}

#[test]
fn revocation_hint_checks_status_and_ignores_active() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "revoke-active");
    install_approved(&f, &fake, &consent, true);
    assert_eq!(revoke_hint(&f, &Caller::Core, FLOW).unwrap(), json!({}));
    assert_eq!(status_calls(&fake).len(), 1);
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
fn revocation_hint_is_core_only_and_strictly_decoded() {
    let fake = Fake::new();
    let (f, _) = gated(&fake, "revoke-caller");
    assert_eq!(
        revoke_hint(&f, &Caller::Operator, FLOW).unwrap_err().code,
        "not_permitted"
    );
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "flow.install_revoked",
                json!({"flow_id":FLOW,"version":0,"code_hash":"bad"})
            )
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert!(status_calls(&fake).is_empty());
}

#[test]
fn revocation_hint_unknown_and_repeated_are_noops() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "revoke-repeat");
    assert_eq!(
        revoke_hint(&f, &Caller::Core, "missing").unwrap(),
        json!({})
    );
    assert!(status_calls(&fake).is_empty());
    install_approved(&f, &fake, &consent, true);
    fake.revoke_install(FLOW, 1);
    assert_eq!(revoke_hint(&f, &Caller::Core, FLOW).unwrap(), json!({}));
    assert_eq!(revoke_hint(&f, &Caller::Core, FLOW).unwrap(), json!({}));
    assert_eq!(status_calls(&fake).len(), 1);
    assert_eq!(health_entry(&f)["state"], "unapproved");
}

#[test]
fn revocation_hint_never_approved_is_a_noop() {
    let fake = Fake::new();
    let (f, _) = gated(&fake, "revoke-unapproved");
    common::install(&f, &Caller::Operator, SCRIPT, &manifest());
    assert_eq!(revoke_hint(&f, &Caller::Core, FLOW).unwrap(), json!({}));
    assert!(status_calls(&fake).is_empty());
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
fn revocation_hint_unknown_status_and_mismatched_core_hash_revoke() {
    for status in [
        json!({"state":"unknown","code_hash":null}),
        json!({"state":"active","code_hash":"cd".repeat(32)}),
    ] {
        let fake = Fake::new();
        let (f, consent) = gated(&fake, "revoke-status");
        install_approved(&f, &fake, &consent, true);
        fake.enqueue("flow.install_status", vec![Ok(status)]);
        assert_eq!(revoke_hint(&f, &Caller::Core, FLOW).unwrap(), json!({}));
        assert_eq!(status_calls(&fake).len(), 1);
        assert_eq!(health_entry(&f)["state"], "unapproved");
    }
}

#[test]
fn revocation_hint_unreachable_is_retryable_and_changes_nothing() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "revoke-offline");
    install_approved(&f, &fake, &consent, true);
    fake.enqueue(
        "flow.install_status",
        vec![Err(WireError::NeverSent("offline".into()))],
    );
    let error = revoke_hint(&f, &Caller::Core, FLOW).unwrap_err();
    assert_eq!(error.code, "core_unavailable");
    assert_eq!(error.detail, Some(json!({"retryable":true})));
    assert_eq!(status_calls(&fake).len(), 1);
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
fn unknown_in_core_cancels_the_run() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "gate-wire-unknown");
    install_approved(&f, &fake, &consent, false);
    let run_id = common::admit(&f, FLOW, "one");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_cancelled_and_unapproved(&f, &run_id);
}

#[test]
fn unapproved_core_states_close_the_activation_gate_like_unknown() {
    for state in ["pending", "declined", "expired", "rejected"] {
        let fake = Fake::new();
        let (f, consent) = gated(&fake, "gate-not-approved");
        install_approved(&f, &fake, &consent, true);
        fake.enqueue("flow.install_status", vec![Ok(json!({"state":state,"code_hash":basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest().to_string()))}))]);
        let run = common::admit(&f, FLOW, "one");
        f.module.engine.run_until_idle(20).unwrap();
        assert_cancelled_and_unapproved(&f, &run);
        assert_eq!(status_calls(&fake).len(), 1);
    }
}

/// Core unreachable: the run stays pending, the engine's passes do not ask
/// again inside the backoff (no loop of questions), and once core answers
/// after the backoff the run activates.
#[test]
fn unreachable_core_keeps_the_run_pending_without_a_hot_loop() {
    let fake = Fake::new();
    let (f, consent) = gated_with_worker(&fake, "gate-wire-unreachable");
    install_approved(&f, &fake, &consent, true);
    fake.enqueue(
        "flow.install_status",
        vec![
            Err(WireError::Unknown("timed out".into())),
            Err(WireError::NeverSent("connection refused".into())),
        ],
    );
    let run_id = common::admit(&f, FLOW, "one");
    f.module
        .engine
        .run_until_idle(20)
        .expect("a deferred run is not progress, so the engine goes idle");
    for _ in 0..10 {
        f.module.engine.pass().expect("pass");
        f.module.engine.wait_quiet();
    }
    assert_eq!(
        status_calls(&fake).len(),
        1,
        "asked once inside the backoff"
    );
    let run = f.module.rt.run(&run_id).expect("run");
    assert_eq!(run.state, RunState::Pending, "{run:#?}");
    assert_eq!(run.error_kind, None);

    f.clock.advance(1_000);
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(status_calls(&fake).len(), 2);
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Pending);

    f.clock.advance(2_000);
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(status_calls(&fake).len(), 3);
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Succeeded);
}

#[test]
fn core_gate_runs_before_the_first_catalog_snapshot() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "gate-before-snapshot");
    install_approved(&f, &fake, &consent, true);
    *fake.catalog.lock().unwrap() = json!({"generation":2,"modules":[]});
    let run_id = common::admit(&f, FLOW, "before-snapshot");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(fake.calls_to("prefrontal", "flow.install_status").len(), 1);
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Succeeded);
}

/// A reply basal cannot read is no answer: the run waits, nothing is
/// revoked.
#[test]
fn an_undecodable_reply_defers_the_run() {
    let fake = Fake::new();
    let (f, consent) = gated(&fake, "gate-wire-undecodable");
    install_approved(&f, &fake, &consent, true);
    fake.enqueue("flow.install_status", vec![Ok(json!({"state": "active"}))]);
    let run_id = common::admit(&f, FLOW, "one");
    f.module.engine.run_until_idle(20).expect("idle");
    assert_eq!(f.module.rt.run(&run_id).unwrap().state, RunState::Pending);
    assert_eq!(health_entry(&f)["state"], "enabled");
}

fn catalog_instance(tag: &str) -> (common::Fixture, String) {
    let f = common::fixture(tag, common::Options::with_worker());
    let manifest = json!({"id":"hold-parent","version":1,"purpose":"Check a local catalog hold",
        "explanation":"A held package delays the run without disabling its instance.",
        "trigger":{"schedule":{"interval":"1h"}}});
    let catalog = serde_json::from_value(json!({"install_id":"hold-parent-v1",
        "name":"@example/hold-parent","version":"1.0.0","abilities":[]}))
    .unwrap();
    f.module
        .rt
        .register_package_with_catalog(SCRIPT, &manifest.to_string(), Some(&catalog))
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

/// `placement` is left out of the `flow_install` request when the manifest
/// states none (core renders "not stated") and sent when it does.
#[test]
fn placement_is_sent_only_when_the_manifest_states_one() {
    let fake = Fake::new();
    let (f, _consent) = gated(&fake, "gate-wire-placement");
    common::install(&f, &Caller::Operator, SCRIPT, &manifest());
    let sent = fake.calls("flow.install_request")[0]["params"]["flow_install"].clone();
    assert!(sent.get("placement").is_none(), "{sent:#}");

    let mut placed = manifest();
    placed["id"] = json!("placed-flow");
    placed["placement"] = json!("machine:local");
    common::install(&f, &Caller::Operator, SCRIPT, &placed);
    let sent = fake.calls("flow.install_request")[1]["params"]["flow_install"].clone();
    assert_eq!(sent["placement"], "machine:local");
}
