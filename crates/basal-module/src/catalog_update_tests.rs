use super::*;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, HostOutcome, TransportError,
    routing::ModuleOpsHost,
};
use basal_proto::{CallKind, JsonText, Primitive};

#[path = "catalog_phone_tests.rs"]
mod phone;

fn generation(f: &Fixture, number: i64, manifest: Value, script: &str) {
    let version = manifest["version"].as_u64().unwrap();
    f.generation(
        number,
        vec![f.version(NAME, &format!("{version}.0.0"), manifest, script)],
    );
    f.apply().unwrap();
}

fn update_manifest(version: u32) -> Value {
    let mut m = manifest(version);
    m["changes"] = json!("The catalog fixture has a new version.");
    m
}

fn pointers(module: &Module, flow: &str) -> (u32, u32, Option<u32>, Option<String>) {
    module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT c.version,f.approved_version,c.update_version,c.update_code
         FROM catalog_copies c JOIN flows f USING(flow_id) WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .unwrap()
}

fn update_card(module: &Module, flow: &str, version: u32) -> String {
    let card: String = module.rt.store().read(|c| Ok(c.query_row(
        "SELECT card_id FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2 AND origin='update' ORDER BY attempt DESC LIMIT 1",
        rusqlite::params![flow, version], |r| r.get(0),
    )?)).unwrap();
    wait_for(|| read_state(module, &card).2);
    card
}

fn decision(peer: &CardPeer, consent: &CoreConsent, n: usize, choice: &str) {
    peer.answer(n, Some(choice));
    consent.poll_once().unwrap();
}

#[test]
fn catalog_ready_update_cutover_supersedes_first_use_and_update_cards() {
    const BOB: &str = "agent_fedcba9876543210";
    let f = Fixture::new();
    f.catalog.mock.add_agent(BOB);
    install(&f, manifest(1), "return 1;");
    generation(&f, 2, update_manifest(2), "return 2;");
    // The restored history waits; v2 is already checked and can serve here.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET awaiting_local_check=1 WHERE package=?1 AND version=1",
                [ID],
            )?;
            Ok(())
        })
        .unwrap();

    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let alice_use = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &alice_use);
    decision(&peer, &consent, 1, "approve");
    let alice = alice_use["flow_id"].as_str().unwrap();
    let serving_run = admit(&f.module, alice, "before-ready-cutover");

    let mut v3 = update_manifest(3);
    v3["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    generation(&f, 3, v3.clone(), "return 3;");
    let update = update_card(&f.module, alice, 3);
    let bob_use = ensure(
        &f.module,
        json!({"package":ID,"agent_id":BOB,"generation":1}),
    )
    .unwrap();
    let first_use = filed(&f.module, &bob_use);
    let bob = bob_use["flow_id"].as_str().unwrap();
    let update_install = read_state(&f.module, &update).1;
    // Exercise vault cleanup for a filed card that already has statements.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1",
                [&update],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(f.count("catalog.ack_activation"), 3);
    generation(&f, 4, manifest(1), "return 1;");
    f.apply().unwrap();
    assert_eq!(f.count("catalog.ack_activation"), 4);
    let progress = f.module.rt.catalog_progress().unwrap();
    assert_eq!((progress.committed, progress.acked), (4, 4));
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    let status = |module: &Module, card: &str| {
        module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT state,rejected_reason FROM catalog_copy_cards WHERE card_id=?1",
                    [card],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )?)
            })
            .unwrap()
    };
    for card in [&update, first_use] {
        assert_eq!(
            status(&f.module, card),
            ("superseded".into(), "catalog_check_pending".into())
        );
    }
    assert_eq!(count(&f.module, "catalog_copy_cards"), 3);
    assert_eq!(peer.requests.lock().unwrap().len(), 3);
    f.module.rt.store().read(|c| {
        let cleanup: i64 = c.query_row(
            "SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants' AND json_extract(body,'$.install_id')=?1",
            [&update_install], |r| r.get(0),
        )?;
        assert_eq!(cleanup, 1);
        Ok(())
    }).unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "restore_pending"
    );
    assert_eq!(
        f.module
            .rt
            .admit_trigger(alice, "after-ready-cutover", JsonText::new("{}").unwrap())
            .unwrap(),
        basal_core::admission::Admission::Frozen
    );
    assert!(f.module.rt.run(&serving_run).is_ok());

    decision(&peer, &consent, 2, "approve");
    assert_eq!(
        status(&f.module, &update),
        ("stale".into(), "catalog_check_pending".into())
    );
    assert_eq!(pointers(&f.module, alice), (2, 2, Some(3), None));

    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    generation(&f, 5, v3, "return 3;");
    assert_eq!(f.installed(), [(ID.into(), 3)]);
    // Model later active confirmation without creating the successor cards.
    f.module.rt.store().write(|tx| {
        assert_eq!(tx.execute("UPDATE catalog_installs SET awaiting_local_check=0 WHERE package=?1 AND version=3 AND installed=1 AND awaiting_local_check=1", [ID])?, 1);
        Ok(())
    }).unwrap();
    decision(&peer, &consent, 3, "approve");
    assert_eq!(
        status(&f.module, first_use),
        ("stale".into(), "catalog_check_pending".into())
    );
    assert!(f.module.rt.flow(bob).unwrap().is_none());
    assert_eq!(pointers(&f.module, alice), (2, 2, Some(3), None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 3);
    assert_eq!(f.count("catalog.ack_activation"), 5);
}

#[test]
fn catalog_install_approval_updates_without_card_until_grants_leave_bound() {
    let f = Fixture::new();
    install(&f, bound_manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let first = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = first["flow_id"].as_str().unwrap();
    let mut v2 = bound_manifest(2);
    v2["status"] = json!(["$audience"]);
    generation(&f, 2, v2, "return 2;");
    assert_eq!(pointers(&f.module, flow), (2, 2, None, None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
    let install = catalog_install_serving(&f.module, flow, 2);
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap()["approval"]["kind"],
        "catalog_install"
    );
    let pinned = admit(&f.module, flow, "before-update-card");
    assert_eq!(pinned_install(&f.module, &pinned), install);
    assert!(f.module.rt.run(&pinned).unwrap().deadline_at.is_none());

    let mut wider = bound_manifest(3);
    wider["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    generation(&f, 3, wider, "return 3;");
    assert_eq!(pointers(&f.module, flow), (2, 2, Some(3), None));
    let card = update_card(&f.module, flow, 3);
    decision(&peer, &consent, 1, "approve");
    assert_eq!(read_state(&f.module, &card).0, "approved");
    assert_eq!(pointers(&f.module, flow), (3, 3, None, None));
    assert!(ensure(&f.module, ensure_params(3)).unwrap()["approval"].is_null());
    assert_ne!(read_state(&f.module, &card).1, install);
    // The approval of a newer version doesn't take back what the installation
    // approved, so the run that started under it isn't cancelled.
    let mut worker = basal_core::test_support::ScriptedWorker::new(vec![]);
    let end = f.module.rt.activate(&pinned, &mut worker).unwrap();
    assert!(
        !matches!(end, basal_core::ActivationEnd::Revoked { .. }),
        "{end:?}"
    );
    assert_ne!(
        f.module.rt.run(&pinned).unwrap().state,
        basal_core::RunState::Cancelled
    );
}

#[test]
fn catalog_update_compares_each_copy_after_decline_and_approval() {
    const BOB: &str = "fixture-bob";
    let f = Fixture::new();
    f.catalog.mock.add_agent(BOB);
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);

    let alice_use = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &alice_use);
    decision(&peer, &consent, 1, "approve");
    let alice = alice_use["flow_id"].as_str().unwrap();
    let bob_use = ensure(
        &f.module,
        json!({"package":ID,"agent_id":BOB,"generation":1}),
    )
    .unwrap();
    filed(&f.module, &bob_use);
    decision(&peer, &consent, 2, "approve");
    let bob = bob_use["flow_id"].as_str().unwrap();

    let mut v2 = update_manifest(2);
    v2["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    generation(&f, 2, v2.clone(), "return 2;");
    let alice_update = update_card(&f.module, alice, 2);
    let bob_update = update_card(&f.module, bob, 2);
    assert_eq!(pointers(&f.module, alice), (1, 1, Some(2), None));
    assert_eq!(pointers(&f.module, bob), (1, 1, Some(2), None));
    let n_for = |flow: &str| {
        1 + peer
            .requests
            .lock()
            .unwrap()
            .iter()
            .rposition(|r| r["binding"]["flow_id"] == flow)
            .unwrap()
    };
    decision(&peer, &consent, n_for(alice), "decline");
    assert_eq!(read_state(&f.module, &alice_update).0, "declined");
    assert_eq!(pointers(&f.module, alice), (1, 1, None, None));
    assert_eq!(
        ensure(
            &f.module,
            json!({"package":ID,"agent_id":BOB,"generation":2})
        )
        .unwrap()["version"],
        1
    );
    decision(&peer, &consent, n_for(bob), "approve");
    assert_eq!(read_state(&f.module, &bob_update).0, "approved");
    assert_eq!(pointers(&f.module, bob), (2, 2, None, None));
    assert_eq!(pointers(&f.module, alice), (1, 1, None, None));

    let mut v3 = v2;
    v3["version"] = json!(3);
    let target = f.version(NAME, "3.0.0", v3, "return 3;");
    let review = f
        .module
        .handle(
            &caller(),
            "catalog_consumer.check",
            check_params(std::slice::from_ref(&target)),
        )
        .unwrap();
    assert_eq!(
        review["card_facts"][NAME]["update"],
        json!({"wider":false,"clears_values":false,"growth":[]})
    );
    f.generation(3, vec![target]);
    f.apply().unwrap();
    let alice_v3 = update_card(&f.module, alice, 3);
    assert_eq!(pointers(&f.module, alice), (1, 1, Some(3), None));
    assert_eq!(pointers(&f.module, bob), (3, 3, None, None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 5);
    assert_eq!(count(&f.module, "catalog_use_calls"), 2);
    let request = peer.requests.lock().unwrap()[4].clone();
    assert_eq!(request["binding"]["flow_id"], alice);
    assert!(request["facts"].as_array().unwrap().contains(
        &json!({"label":"Permissions","value":"Can contact another site: api.example.com"})
    ));

    turn_off(&f.module, 2).unwrap();
    decision(&peer, &consent, 5, "approve");
    assert_eq!(read_state(&f.module, &alice_v3).0, "stale");
    assert_eq!(pointers(&f.module, alice), (1, 1, None, None));
}

const SUSPENDING_SCRIPT: &str = "await ops.call('mock', 'long', {prompt:'fixture'}); return 'v1';";

struct SuspendedCopy {
    fixture: Fixture,
    peer: Arc<CardPeer>,
    host: Arc<MockHost>,
    flow: String,
    first_card: String,
    old_run: String,
}

fn advance_suspended_copy() -> SuspendedCopy {
    let f = Fixture::new();
    let mut v1 = manifest(1);
    v1["ops"] = json!([{"module":"mock","op":"long"}]);
    install(&f, v1, SUSPENDING_SCRIPT);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(MockHost::new());
    let f = reopen(f, consent.clone(), host.clone(), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let first_card = filed(&f.module, &pending).to_owned();
    decision(&peer, &consent, 1, "approve");
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let flow = pending["flow_id"].as_str().unwrap().to_owned();
    let old_run = admit(&f.module, &flow, "before-update");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&old_run).unwrap().state,
        basal_core::RunState::Suspended
    );

    let mut v2 = manifest(2);
    v2["trigger"]["schedule"]["interval"] = json!("2m");
    generation(&f, 2, v2, "return 'v2';");
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    SuspendedCopy {
        fixture: f,
        peer,
        host,
        flow,
        first_card,
        old_run,
    }
}

#[test]
fn catalog_update_rearms_schedule_and_preserves_a_suspended_run() {
    use basal_core::RunState;

    let SuspendedCopy {
        fixture: f,
        peer,
        host,
        flow,
        first_card,
        old_run,
    } = advance_suspended_copy();
    let flow = flow.as_str();
    let rt = &f.module.rt;
    assert_eq!(pointers(&f.module, flow), (2, 2, None, None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    let (schedule, history) = rt.store().read(|c| {
        let schedule = c.query_row("SELECT version,state,json_extract(spec,'$.interval') FROM schedules WHERE flow_id=?1", [flow], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?;
        let history = c.query_row("SELECT version,via,from_version,card_id,requested_at,decided_at FROM catalog_copy_history WHERE flow_id=?1 AND seq=2", [flow], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?, r.get::<_, u32>(2)?, r.get::<_, String>(3)?, r.get::<_, i64>(4)?, r.get::<_, i64>(5)?)))?;
        Ok((schedule, history))
    }).unwrap();
    assert_eq!(schedule, (2, "active".into(), "2m".into()));
    assert_eq!(
        history,
        (2, "no_growth".into(), 1, first_card, 20_000, 20_000)
    );

    host.complete_all();
    f.module.engine.run_until_idle(50).unwrap();
    let finished = rt.run(&old_run).unwrap();
    assert_eq!(finished.state, RunState::Succeeded);
    assert_eq!(finished.flow_version, Some(1));
    assert_eq!(finished.result.as_deref(), Some("\"v1\""));
    let new_run = admit(&f.module, flow, "after-update");
    assert_eq!(
        pinned_install(&f.module, &new_run),
        pinned_install(&f.module, &old_run)
    );
    f.module.engine.run_until_idle(50).unwrap();
    let finished = rt.run(&new_run).unwrap();
    assert_eq!(finished.state, RunState::Succeeded);
    assert_eq!(finished.flow_version, Some(2));
    assert_eq!(finished.result.as_deref(), Some("\"v2\""));

    let mut v3 = update_manifest(3);
    v3["ops"] = json!([{"module":"mock","op":"long"}]);
    generation(&f, 3, v3, SUSPENDING_SCRIPT);
    update_card(&f.module, flow, 3);
    assert_eq!(pointers(&f.module, flow), (2, 2, Some(3), None));
    assert!(
        peer.requests.lock().unwrap()[1]["facts"]
            .as_array()
            .unwrap()
            .contains(
                &json!({"label":"Permissions","value":"Can use a new operation of mock: long"})
            )
    );
}

#[test]
fn catalog_update_does_not_resume_a_revoked_version_after_the_copy_advances() {
    let SuspendedCopy {
        fixture: f,
        host,
        flow,
        old_run,
        ..
    } = advance_suspended_copy();
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
    revoke(&f, 1);
    assert_eq!(scheduled(&f, &flow), (2, "active".into()));
    host.complete_all();
    f.module.engine.run_until_idle(50).unwrap();
    let end = f.module.rt.run(&old_run).unwrap();
    assert_eq!(end.flow_version, Some(1));
    assert_eq!(end.state, basal_core::RunState::Cancelled);
    assert_eq!(end.result, None);

    let next = admit(&f.module, &flow, "after-revoke");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&next).unwrap().result.as_deref(),
        Some("\"v2\"")
    );
}

fn revoke(f: &Fixture, version: u32) {
    assert_eq!(
        f.module
            .handle(
                &Caller::Core,
                "package.catalog_status",
                json!({
                    "package":ID,"version":version,"state":"revoked","observed_at_ms":20001
                }),
            )
            .unwrap(),
        json!({"applied":true})
    );
}

fn scheduled(f: &Fixture, flow: &str) -> (u32, String) {
    f.module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT version,state FROM schedules WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap()
}

fn next_run(f: &Fixture, flow: &str, trigger: &str) -> basal_core::Admission {
    f.module
        .rt
        .admit_trigger(flow, trigger, basal_proto::JsonText::null())
        .unwrap()
}

fn recorded_kv(f: &Fixture, flow: &str) -> (Option<u32>, Option<String>) {
    f.module.rt.store().read(|c| Ok(c.query_row(
        "SELECT c.kv_epoch,k.value FROM catalog_copies c LEFT JOIN kv k ON k.flow_id=c.flow_id AND k.key='count' WHERE c.flow_id=?1",
        [flow], |r| Ok((r.get(0)?,r.get(1)?)),
    )?)).unwrap()
}

#[test]
fn catalog_epoch_waits_for_a_suspended_run_before_resetting_kv() {
    let f = Fixture::new();
    let mut v1 = manifest(1);
    v1["ops"] = json!([{"module":"mock","op":"long"}]);
    let script = "if (await kv.get('count') === null) { await kv.set('count', 17); return; }
        await ops.call('mock', 'long', {prompt:'fixture'}); return await kv.get('count');";
    install(&f, v1.clone(), script);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(MockHost::new());
    let f = reopen(f, consent.clone(), host.clone(), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let (flow, _) = approve_first(&f, &peer, &consent);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    admit(&f.module, &flow, "seed");
    f.module.engine.run_until_idle(50).unwrap();
    let old_run = admit(&f.module, &flow, "before-epoch-change");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&old_run).unwrap().state,
        basal_core::RunState::Suspended
    );

    v1["version"] = json!(2);
    v1["changes"] = json!("The catalog fixture starts a new state epoch.");
    v1["state_epoch"] = json!(2);
    generation(&f, 2, v1, script);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert!(matches!(
        next_run(&f, &flow, "after-epoch-change"),
        basal_core::Admission::StateBusy
    ));
    assert_eq!(recorded_kv(&f, &flow), (Some(1), Some("17".into())));

    host.complete_all();
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&old_run).unwrap().result.as_deref(),
        Some("17")
    );
    let new_run = admit(&f.module, &flow, "after-epoch-change");
    assert_eq!(f.module.rt.run(&new_run).unwrap().flow_version, Some(2));
    assert_eq!(recorded_kv(&f, &flow), (Some(2), None));
}

#[test]
fn catalog_epoch_follows_the_values_across_restart_and_skipped_version() {
    let f = Fixture::new();
    install(&f, manifest(1), "await kv.set('count', 17); return true;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(MockHost::new());
    let f = reopen(f, consent.clone(), host.clone(), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let (flow, _) = approve_first(&f, &peer, &consent);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    admit(&f.module, &flow, "seed-before-restart");
    f.module.engine.run_until_idle(50).unwrap();
    let mut v2 = update_manifest(2);
    v2["state_epoch"] = json!(2);
    generation(&f, 2, v2.clone(), "return await kv.get('count');");
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
    assert_eq!(recorded_kv(&f, &flow), (Some(1), Some("17".into())));

    let f = reopen(f, consent, host, false);
    v2["version"] = json!(3);
    generation(&f, 3, v2, "return await kv.get('count');");
    assert_eq!(pointers(&f.module, &flow), (3, 3, None, None));
    assert_eq!(recorded_kv(&f, &flow), (Some(1), Some("17".into())));
    let run = admit(&f.module, &flow, "first-v3");
    assert_eq!(f.module.rt.run(&run).unwrap().flow_version, Some(3));
    assert_eq!(recorded_kv(&f, &flow), (Some(2), None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
}

#[test]
fn catalog_revocation_stops_the_serving_schedule_and_fences_kv_with_an_update_open() {
    use basal_proto::{CallKind, HostCall, JsonText, Primitive, Settlement};

    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let (flow, _) = approve_first(&f, &peer, &consent);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run = admit(&f.module, &flow, "active-before-revoke");
    let activation = f.module.rt.fixture_activation(&run).unwrap();
    let mut v2 = update_manifest(2);
    v2["ops"] = json!([{"module":"mock","op":"echo"}]);
    generation(&f, 2, v2, "return 2;");
    let card = update_card(&f.module, &flow, 2);
    assert_eq!(scheduled(&f, &flow), (1, "active".into()));

    revoke(&f, 1);
    assert_eq!(count(&f.module, "schedules"), 0);
    assert!(matches!(
        next_run(&f, &flow, "after-revoke"),
        basal_core::Admission::NotApproved
    ));
    assert_eq!(read_state(&f.module, &card).0, "pending");
    activation
        .issue(HostCall {
            position: 0,
            kind: CallKind::Primitive(Primitive::KvGet),
            args: JsonText::new(r#"{"key":"count"}"#).unwrap(),
        })
        .unwrap();
    let call = f.module.rt.fixture_call_state(&run, 0).unwrap();
    let refused = call.arrival.unwrap();
    assert_eq!(refused.settlement, Settlement::Rejected);
    assert_eq!(
        serde_json::from_str::<Value>(refused.value.as_str()).unwrap()["code"],
        "version_revoked"
    );
    assert!(activation.release(&[0]).unwrap().is_none());

    decision(&peer, &consent, 2, "approve");
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
    assert_eq!(scheduled(&f, &flow), (2, "active".into()));
}

#[test]
fn catalog_revocation_of_the_open_update_target_fences_its_approval() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let (flow, _) = approve_first(&f, &peer, &consent);
    let mut v2 = update_manifest(2);
    v2["ops"] = json!([{"module":"mock","op":"echo"}]);
    generation(&f, 2, v2, "return 2;");
    let card = update_card(&f.module, &flow, 2);
    revoke(&f, 2);
    decision(&peer, &consent, 2, "approve");
    assert_eq!(read_state(&f.module, &card).0, "stale");
    assert_eq!(pointers(&f.module, &flow), (1, 1, Some(2), None));
    assert_eq!(scheduled(&f, &flow), (1, "active".into()));
    assert_eq!(count(&f.module, "catalog_copy_history"), 1);
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
}

#[test]
fn catalog_update_uses_each_versions_recorded_kind_and_tool_policy() {
    let f = Fixture::new();
    model_op(&f, OpKind::Query);
    f.catalog
        .mock
        .set_tool_contract("mock", "get", json!({"modes":["flow"]}));
    install(&f, model_manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &pending);
    decision(&peer, &consent, 1, "approve");
    let flow = pending["flow_id"].as_str().unwrap();

    model_op(&f, OpKind::Mutate);
    let mut v2 = model_manifest(2);
    v2["changes"] = json!("The operation now mutates and can spend on models.");
    generation(&f, 2, v2, "return 2;");
    update_card(&f.module, flow, 2);
    assert_eq!(pointers(&f.module, flow), (1, 1, Some(2), None));
    let request = peer.requests.lock().unwrap()[1].clone();
    let facts = request["facts"].as_array().unwrap();
    for change in [
        "Can now change data with mock: get",
        "Can spend money on model calls with mock: get",
    ] {
        assert!(
            facts.contains(&json!({"label":"Permissions","value":change})),
            "{facts:?}"
        );
    }
    let findings = f.diagnostics();
    assert!(
        findings
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["key"] == "observation_changed"
                && finding["samples"] == json!([{"generation":2}])),
        "{findings}"
    );
    let kinds = f.module.rt.store().read(|c| {
        let mut stmt = c.prepare("SELECT json_extract(op_kinds,'$[0].kind') FROM catalog_installs WHERE package=?1 ORDER BY version")?;
        Ok(stmt.query_map([ID], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
    }).unwrap();
    assert_eq!(kinds, ["query", "mutate"]);
}

fn approve_first(f: &Fixture, peer: &CardPeer, consent: &CoreConsent) -> (String, String) {
    let reply = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &reply);
    let install_id = read_state(&f.module, card).1;
    decision(peer, consent, 1, "approve");
    (reply["flow_id"].as_str().unwrap().into(), install_id)
}

#[test]
fn a_catalog_copy_has_one_name_until_an_update_is_approved() {
    let named = |mut manifest: Value, name: &str| {
        manifest["display"] = json!({"name":[name]});
        manifest
    };
    let wider = |version, name| {
        let mut manifest = named(update_manifest(version), name);
        manifest["net"] = json!({"fetch":[{"host":"api.example.com"}]});
        manifest
    };
    let f = Fixture::new();
    install(&f, named(manifest(1), "First words"), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let (flow, _) = approve_first(&f, &peer, &consent);
    let names = || {
        let listed = f
            .module
            .handle(&Caller::OperatorApp, "flow.overview", json!({}))
            .unwrap();
        (
            listed["flows"][0]["name"]["text"].clone(),
            f.module
                .rt
                .shown_flow_name(&flow, &jiff::tz::TimeZone::UTC)
                .unwrap(),
        )
    };
    let both = |name: &str| (json!(name), name.to_owned());
    assert_eq!(names(), both("First words"));

    generation(&f, 2, wider(2, "Second words"), "return 2;");
    update_card(&f.module, &flow, 2);
    assert_eq!(names(), both("First words"), "v2 is waiting");
    decision(&peer, &consent, 2, "decline");
    assert_eq!(names(), both("First words"), "v2 is declined");

    generation(&f, 3, wider(3, "Third words"), "return 3;");
    update_card(&f.module, &flow, 3);
    decision(&peer, &consent, 3, "approve");
    assert_eq!(names(), both("Third words"), "v3 is approved");
}

#[test]
fn catalog_update_vault_refusal_keeps_serving_and_retries_the_next_version() {
    let f = Fixture::with_catalog_secrets();
    for version in [2, 3] {
        generation(
            &f,
            i64::from(version - 1),
            update_manifest(version),
            "return 2;",
        );
        bind_stored_secret(&f, update_manifest(version), "return 2;");
    }
    generation(&f, 3, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer {
        refuse_version: Some(2),
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let (flow, _) = approve_first(&f, &peer, &consent);

    generation(
        &f,
        4,
        stored_secret_manifest(update_manifest(2)),
        "return 2;",
    );
    let code = "secret_vault_choice_required";
    wait_for(|| pointers(&f.module, &flow).3.as_deref() == Some(code));
    assert_eq!(
        pointers(&f.module, &flow),
        (1, 1, Some(2), Some(code.into()))
    );
    assert_eq!(
        peer.requests.lock().unwrap().len(),
        1,
        "no v2 card was filed"
    );
    assert_eq!(peer.vault.lock().unwrap().len(), 1);
    let reply = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(
        (reply["state"].as_str(), reply["version"].as_u64()),
        (Some("ensured"), Some(1))
    );
    assert_eq!(
        f.module
            .rt
            .run(&admit(&f.module, &flow, "serve-old"))
            .unwrap()
            .flow_version,
        Some(1)
    );
    let findings = f.diagnostics();
    assert!(
        findings
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["key"] == "update_preparation_failed"
                && finding["samples"][0]["code"] == code
                && finding["samples"][0]["flow_id"] == flow
                && finding["samples"][0]["version"] == 2),
        "{findings}"
    );

    generation(
        &f,
        5,
        stored_secret_manifest(update_manifest(3)),
        "return 2;",
    );
    update_card(&f.module, &flow, 3);
    assert_eq!(pointers(&f.module, &flow), (1, 1, Some(3), None));
    let versions: Vec<_> = peer
        .vault
        .lock()
        .unwrap()
        .iter()
        .map(|request| request["flow"]["version"].as_u64().unwrap())
        .collect();
    assert_eq!(versions, [2, 3]);
    assert_eq!(peer.requests.lock().unwrap().len(), 2);
}

struct ScopedVaultHost {
    scopes: ModuleOpsHost,
    long: MockHost,
}

impl Host for ScopedVaultHost {
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.long.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        self.long.dispatch(request)
    }

    fn dispatch_classified_on_route(
        &self,
        request: &CallRequest,
        _: CallClass,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        if request.kind != CallKind::Primitive(Primitive::NetFetch) {
            return self.dispatch(request);
        }
        // Replace the external HTTPS step only. Scope selection and the vault
        // call still use the real attested route and the test vault's grant.
        let envelope: Value = serde_json::from_str(request.args.as_str()).unwrap();
        let name = &envelope["args"]["options"]["secret"];
        let released = self.scopes.secret_use_on_route(request, route,
            envelope["flow_code_hash"].as_str().unwrap(),
            json!({"name":name,"method":"GET","target":{"scheme":"https","host":"api.example.com","path":"/data","port":443}}),
        );
        let released = match released {
            Ok(released) => released,
            Err(error) => {
                return Ok(Dispatched::Completed(HostOutcome::rejected(
                    basal_host::rejection_text("test_vault", &format!("{error:?}")).unwrap(),
                )));
            }
        };
        assert_eq!(released["status"], "released");
        Ok(Dispatched::Completed(HostOutcome::fulfilled(
            JsonText::new(name.to_string()).unwrap(),
        )))
    }

    fn secret_revoke(&self, params: Value) -> Result<Value, WireError> {
        self.scopes.secret_revoke(params)
    }

    fn configure_flow(&self, route: &str, scope: Option<basal_host::flow_scope::RegisteredScope>) {
        self.scopes.configure_flow(route, scope);
    }

    fn retain_flow_routes(&self, flow: &str, live: &std::collections::HashSet<String>) {
        self.scopes.retain_flow_routes(flow, live);
    }

    fn now_ms(&self) -> f64 {
        self.long.now_ms()
    }

    fn random(&self) -> f64 {
        self.long.random()
    }

    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.long.attach(sink);
    }
}

#[test]
fn catalog_update_resumes_with_the_old_grant_and_retires_it_after_the_run() {
    use basal_host::subc_catalog::SubcCatalog;
    let f = Fixture::with_catalog_secrets();
    let v2_script =
        "return await net.fetch('https://api.example.com/data', {secret:'replacement-key'});";
    let mut v2 = stored_secret_manifest(update_manifest(2));
    v2["secrets"][0]["name"] = json!("replacement-key");
    generation(&f, 1, update_manifest(2), v2_script);
    bind_manifest(&f, v2.clone(), v2_script);

    let mut v1 = manifest(1);
    v1["ops"] = json!([{"module":"mock","op":"long"}]);
    let v1_script = "await ops.call('mock','long',{prompt:'fixture'});
        return await net.fetch('https://api.example.com/data', {secret:'example-key'});";
    generation(&f, 2, v1.clone(), v1_script);
    bind_stored_secret(&f, v1, v1_script);

    let peer = Arc::new(CardPeer {
        check_secret_grants: true,
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let describe_peer = peer.clone();
    let host = Arc::new(ScopedVaultHost {
        long: MockHost::new(),
        scopes: ModuleOpsHost::new(peer.clone(), Arc::new(SubcCatalog::new(peer.clone())))
            .with_test_scope_describer(Box::new(move |owner, reference| {
                describe_peer.describe(owner, reference)
            })),
    });
    let f = reopen(f, consent.clone(), host.clone(), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let (flow, old) = approve_first(&f, &peer, &consent);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run1 = admit(&f.module, &flow, "old-grant");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&run1).unwrap().state,
        basal_core::RunState::Suspended
    );

    generation(&f, 3, v2, v2_script);
    let card = update_card(&f.module, &flow, 2);
    let new = read_state(&f.module, &card).1;
    assert_ne!(old, new);
    decision(&peer, &consent, 2, "approve");
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
    f.module.rt.drain_secret_revocations().unwrap();
    assert!(peer.revokes.lock().unwrap().is_empty());

    host.long.complete_all();
    f.module.engine.run_until_idle(50).unwrap();
    let finished = f.module.rt.run(&run1).unwrap();
    assert_eq!(
        finished.result.as_deref(),
        Some("\"example-key\""),
        "{:?}: {:?}",
        finished.state,
        finished.error_detail
    );
    let run2 = admit(&f.module, &flow, "new-grant");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&run2).unwrap().result.as_deref(),
        Some("\"replacement-key\"")
    );
    assert_eq!(pinned_install(&f.module, &run1), old);
    assert_eq!(pinned_install(&f.module, &run2), new);
    f.module.rt.config().clock.advance(1_000);
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *peer.revokes.lock().unwrap(),
        [json!({"flow_install_id":old})]
    );
    let calls = peer.secret_uses.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["stamp"]["attributes"]["flow_install_id"], old);
    assert_eq!(calls[1]["stamp"]["attributes"]["flow_install_id"], new);
}

#[test]
fn catalog_update_vault_gate_uses_a_card_with_or_without_target_secrets() {
    for keeps_secret in [false, true] {
        let f = Fixture::with_catalog_secrets();
        let mut v2 = update_manifest(2);
        if keeps_secret {
            // Seed the bound secret before any copy can authorize these bytes.
            generation(&f, 1, v2.clone(), "return 2;");
            bind_stored_secret(&f, v2.clone(), "return 2;");
            v2 = stored_secret_manifest(v2);
        }
        generation(&f, 2, manifest(1), "return 1;");
        bind_stored_secret(&f, manifest(1), "return 1;");
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let host = Arc::new(RevokeHost::default());
        let f = reopen(f, consent.clone(), host.clone(), false);
        let (flow, old) = approve_first(&f, &peer, &consent);
        generation(&f, 3, v2, "return 2;");
        let update = update_card(&f.module, &flow, 2);
        let new = read_state(&f.module, &update).1;
        assert_eq!(pointers(&f.module, &flow), (1, 1, Some(2), None));
        assert_ne!(new, old);
        let requests = peer.vault.lock().unwrap().clone();
        assert_eq!(requests.len(), 1 + usize::from(keeps_secret));
        if keeps_secret {
            assert_eq!(requests[1]["flow"]["install_id"], new);
        }
        only_revokes(&f.module, &host, &[]);
        decision(&peer, &consent, 2, "approve");
        assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
        assert_eq!(
            pinned_install(&f.module, &admit(&f.module, &flow, "new-grant")),
            new
        );
        only_revokes(&f.module, &host, &[&old]);
    }
}

#[test]
fn catalog_update_card_that_lapsed_is_asked_again_by_itself() {
    let f = Fixture::with_catalog_secrets();
    generation(&f, 1, update_manifest(2), "return 2;");
    bind_stored_secret(&f, update_manifest(2), "return 2;");
    generation(&f, 2, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let (flow, _) = approve_first(&f, &peer, &consent);
    generation(
        &f,
        3,
        stored_secret_manifest(update_manifest(2)),
        "return 2;",
    );
    let card = update_card(&f.module, &flow, 2);

    peer.answer(2, None);
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, &card).0, "expired");
    let new = update_card(&f.module, &flow, 2);
    assert_ne!(new, card);
    assert_eq!(peer.requests.lock().unwrap().len(), 3);
    only_revokes(&f.module, &host, &[&read_state(&f.module, &card).1]);
    let overview = f
        .module
        .handle(&Caller::OperatorApp, "flow.overview", json!({}))
        .unwrap();
    assert_eq!(
        overview["flows"][0]["update_pending"],
        json!({"version":2,"card_id":new})
    );

    decision(&peer, &consent, 3, "approve");
    assert_eq!(pointers(&f.module, &flow), (2, 2, None, None));
}

#[test]
fn catalog_update_late_answer_to_superseded_card_cleans_up_only_its_grant() {
    use basal_host::{
        core_host::CoreHost,
        routing::{ModuleOpsHost, RoutingHost},
        subc_catalog::SubcCatalog,
    };

    let f = Fixture::with_catalog_secrets();
    let mut v2 = update_manifest(2);
    v2["ops"] = json!([{"module":"mock","op":"echo"}]);
    generation(&f, 1, v2.clone(), "return 2;");
    bind_stored_secret(&f, v2.clone(), "return 2;");
    let v2 = stored_secret_manifest(v2);
    let script = "return await net.fetch('https://api.example.com/data', {secret:'example-key'}).catch(error => error.data.code);";
    generation(&f, 2, manifest(1), script);
    bind_stored_secret(&f, manifest(1), script);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let describe_peer = peer.clone();
    let ops = Arc::new(
        ModuleOpsHost::new(peer.clone(), Arc::new(SubcCatalog::new(peer.clone())))
            .with_test_scope_describer(Box::new(move |owner, reference| {
                describe_peer.describe(owner, reference)
            })),
    );
    let host = Arc::new(RoutingHost::new(ops, Arc::new(CoreHost::new(peer.clone()))));
    let f = reopen(f, consent.clone(), host, true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let (flow, old) = approve_first(&f, &peer, &consent);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    generation(&f, 3, v2, "return 2;");
    let stale = update_card(&f.module, &flow, 2);
    let stale_grant = read_state(&f.module, &stale).1;
    generation(&f, 4, update_manifest(3), "return 3;");
    let fresh = update_card(&f.module, &flow, 3);
    assert_eq!(read_state(&f.module, &stale).0, "superseded");
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *peer.revokes.lock().unwrap(),
        [json!({"flow_install_id":stale_grant})]
    );

    decision(&peer, &consent, 2, "approve");
    assert_eq!(read_state(&f.module, &stale).0, "stale");
    assert_eq!(read_state(&f.module, &fresh).0, "pending");
    assert_eq!(pointers(&f.module, &flow), (1, 1, Some(3), None));
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *peer.revokes.lock().unwrap(),
        [
            json!({"flow_install_id":stale_grant}),
            json!({"flow_install_id":stale_grant})
        ]
    );
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run = admit(&f.module, &flow, "serving-grant");
    assert_eq!(pinned_install(&f.module, &run), old);
    f.module.engine.run_until_idle(50).unwrap();
    let calls = peer.secret_uses.lock().unwrap();
    assert_eq!(calls[0]["stamp"]["attributes"]["flow_install_id"], old);
    assert_eq!(calls[0]["stamp"]["attributes"]["flow_version"], 1);
}

#[test]
fn catalog_update_reinstalling_revoked_bytes_does_not_move_or_arm() {
    let f = Fixture::new();
    let mut v2 = update_manifest(2);
    v2["trigger"]["schedule"]["interval"] = json!("2m");
    generation(&f, 1, v2.clone(), "return 2;");
    generation(&f, 2, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let (flow, _) = approve_first(&f, &peer, &consent);
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({
                "package":ID,"version":2,"state":"revoked","observed_at_ms":20001
            }),
        )
        .unwrap();
    generation(&f, 3, v2, "return 2;");
    assert_eq!(pointers(&f.module, &flow), (1, 1, None, None));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert_eq!(count(&f.module, "catalog_copy_history"), 1);
    let (revoked_at, scheduled) = f.module.rt.store().read(|c| {
        let revoked_at = c.query_row("SELECT revoked_at FROM catalog_installs WHERE package=?1 AND version=2 AND installed=1", [ID], |r| r.get::<_, i64>(0))?;
        let scheduled = c.query_row("SELECT version FROM schedules WHERE flow_id=?1", [&flow], |r| r.get::<_, u32>(0))?;
        Ok((revoked_at, scheduled))
    }).unwrap();
    assert_eq!((revoked_at, scheduled), (20_000, 1));
}
