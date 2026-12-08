use super::*;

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
    assert!(
        request["facts"].as_array().unwrap().contains(
            &json!({"label":"Permission growth","value":"web host added: api.example.com"})
        )
    );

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
            .contains(&json!({"label":"Permission growth","value":"op added: mock.long"}))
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
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({
                "package":ID,"version":1,"state":"revoked","observed_at_ms":20001
            }),
        )
        .unwrap();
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
    for change in ["op mutate: mock.get", "op model spend: mock.get"] {
        assert!(
            facts.contains(&json!({"label":"Permission growth","value":change})),
            "{facts:?}"
        );
    }
}

fn approve_first(f: &Fixture, peer: &CardPeer, consent: &CoreConsent) -> (String, String) {
    let reply = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &reply);
    let install_id = read_state(&f.module, card).1;
    decision(peer, consent, 1, "approve");
    (reply["flow_id"].as_str().unwrap().into(), install_id)
}

#[test]
fn catalog_update_vault_gate_uses_a_card_with_or_without_target_secrets() {
    for keeps_secret in [false, true] {
        let f = Fixture::new();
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
fn catalog_update_late_answer_to_superseded_card_cleans_up_only_its_grant() {
    use basal_host::{
        core_host::CoreHost,
        routing::{ModuleOpsHost, RoutingHost},
        subc_catalog::SubcCatalog,
    };

    let f = Fixture::new();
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
