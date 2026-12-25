use super::*;
use basal_core::agent_move;
use basal_core::schedule::spec::with_system_zone_for_test;
use basal_host::identity_watch::AgentIdentity;

const OTHER: &str = "agent_0fedcba987654321";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn retire(f: &Fixture) {
    f.module
        .rt
        .observe_agent_identity(AGENT, AgentIdentity::Retired)
        .unwrap();
}

/// Rows written since the store was opened.
fn written(module: &Module) -> i64 {
    module
        .rt
        .store()
        .write(|tx| Ok(tx.query_row("SELECT total_changes()", [], |r| r.get(0))?))
        .unwrap()
}

fn holds(module: &Module, sql: &str) -> bool {
    module
        .rt
        .store()
        .read(|c| Ok(c.query_row(&format!("SELECT {sql}"), [], |r| r.get(0))?))
        .unwrap()
}

fn use_calls(module: &Module) -> Vec<String> {
    module
        .rt
        .store()
        .read(|c| {
            Ok(
                c.prepare("SELECT call FROM catalog_use_calls ORDER BY use_rev")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap()
}

/// A copy with a vault grant that serves after its card was approved.
fn keyed_copy() -> (Fixture, Arc<RevokeHost>, String, String) {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    // Runs need an access record, and no test here publishes one.
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap().to_owned();
    let grant = read_state(&f.module, filed(&f.module, &pending)).1;
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert!(holds(&f.module, SERVING));
    (f, host, flow, grant)
}

const SERVING: &str = "EXISTS(SELECT 1 FROM catalog_copies c JOIN flows f USING(flow_id) JOIN schedules s USING(flow_id)
    WHERE c.agent_id='agent_0123456789abcdef' AND c.intent='on' AND c.version=1 AND f.removed=0 AND s.state='active')";
/// Like a copy that was turned off, and without its approval.
const ENDED: &str = "EXISTS(SELECT 1 FROM catalog_copies c JOIN flows f USING(flow_id)
    WHERE c.agent_id='agent_0123456789abcdef' AND c.intent='off' AND c.version IS NULL AND c.serving_install_id IS NULL
      AND c.serving_had_statements=0 AND c.removed_by IS NULL AND c.detach_generation IS NULL
      AND f.removed=1 AND f.removed_by IS NULL AND json_extract(c.event_state,'$.state')='not_installed'
      AND NOT EXISTS(SELECT 1 FROM schedules s WHERE s.flow_id=c.flow_id))";

#[test]
fn retirement_ends_a_keyed_copy_and_its_waiting_run() {
    let (f, host, flow, grant) = keyed_copy();
    let run = admit(&f.module, &flow, "waiting");
    assert_eq!(
        f.module.rt.run(&run).unwrap().state,
        basal_core::RunState::Pending
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO event_receipts VALUES (?1,'subject','key','{}','backlog',1)",
                [&flow],
            )?;
            Ok(())
        })
        .unwrap();
    while let Some(event) = copy_bus_events(&f.module).first() {
        f.module.rt.bus_event_published(event).unwrap();
    }

    retire(&f);
    assert!(holds(&f.module, ENDED));
    assert!(holds(
        &f.module,
        "state='refused' FROM event_receipts WHERE subject='subject'"
    ));
    assert_eq!(use_calls(&f.module), ["set", "clear"]);
    let events = copy_bus_events(&f.module);
    assert_eq!(events.len(), 1);
    let event = copy_bus_body(&events[0]);
    assert_eq!(
        (&event["flow_id"], &event["state"]),
        (&json!(flow), &json!("not_installed"))
    );

    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, basal_core::RunState::Cancelled);
    assert_eq!(ended.error_kind.as_deref(), Some("removed"));
    f.module.rt.config().clock.advance(10_000);
    only_revokes(&f.module, &host, &[&grant]);

    let before = written(&f.module);
    retire(&f);
    assert_eq!(written(&f.module), before, "nothing is left to end");
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "agent_retired"
    );
}

#[test]
fn retirement_ends_a_copy_whose_card_is_still_open() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let grant = read_state(&f.module, card).1;
    // The copy has no flow yet, but its agent is still asked about.
    let asked = |fleet: &[&str]| {
        let fleet = fleet.iter().map(|agent| (*agent).to_owned()).collect();
        f.module
            .rt
            .retirement_candidates(Some(&fleet))
            .unwrap()
            .contains(AGENT)
    };
    assert!(asked(&[OTHER]));
    assert!(!asked(&[AGENT]));

    retire(&f);
    assert_eq!(read_state(&f.module, card).0, "superseded");
    assert!(holds(
        &f.module,
        "intent='off' AND json_extract(event_state,'$.state')='not_installed' FROM catalog_copies"
    ));
    only_revokes(&f.module, &host, &[&grant]);
    // An approval that was on its way serves nothing.
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(count(&f.module, "schedules"), 0);
    assert!(use_calls(&f.module).is_empty());
}

#[test]
fn retirement_ends_a_run_that_is_running() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run = admit(&f.module, pending["flow_id"].as_str().unwrap(), "running");
    let _activation = f.module.rt.fixture_activation(&run).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().state,
        basal_core::RunState::Running
    );

    retire(&f);
    f.module.engine.run_until_idle(50).unwrap();
    let ended = f.module.rt.run(&run).unwrap();
    assert_eq!(ended.state, basal_core::RunState::Cancelled);
    assert_eq!(ended.error_kind.as_deref(), Some("removed"));
    assert!(holds(&f.module, ENDED));
}

#[test]
fn retirement_confirmed_before_the_start_still_ends_a_missed_copy() {
    let (f, host, _, grant) = keyed_copy();
    // Earlier versions confirmed the retirement without ending the copy.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms) VALUES (?1,'retired',1)",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    let f = reopen(f, Arc::new(MockConsent::default()), host.clone(), false);
    assert!(holds(&f.module, SERVING));
    assert!(
        f.module
            .rt
            .retirement_candidates(None)
            .unwrap()
            .contains(AGENT)
    );
    retire(&f);
    assert!(holds(&f.module, ENDED));
    assert_eq!(use_calls(&f.module), ["set", "clear"]);
    only_revokes(&f.module, &host, &[&grant]);
}

#[test]
fn retirement_leaves_the_copies_of_living_agents_alone() {
    let f = Fixture::new();
    f.catalog.mock.add_agent(OTHER);
    install(&f, bound_manifest(1), "return 1;");
    let mut other = ensure_params(1);
    other["agent_id"] = json!(OTHER);
    for params in [ensure_params(1), other] {
        assert_eq!(ensure(&f.module, params).unwrap()["state"], "ensured");
    }
    let before = written(&f.module);
    for identity in [AgentIdentity::Live, AgentIdentity::Unknown] {
        f.module.rt.observe_agent_identity(AGENT, identity).unwrap();
    }
    assert_eq!(written(&f.module), before);

    f.module
        .rt
        .observe_agent_identity(OTHER, AgentIdentity::Merged(AGENT.into()))
        .unwrap();
    assert!(holds(&f.module, SERVING));
    let live = "SELECT 1 FROM flows WHERE removed=0 AND owner";
    assert!(holds(&f.module, &format!("EXISTS({live}='{AGENT}')")));
    assert!(holds(&f.module, &format!("NOT EXISTS({live}='{OTHER}')")));
}

#[test]
fn retirement_waits_until_a_move_or_archive_is_settled() {
    for archived in [false, true] {
        let (f, host, _, grant) = keyed_copy();
        f.module
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT, CUT, 20_000)?.unwrap();
                if archived {
                    agent_move::archive(tx, AGENT, CUT, "archive-fixture", 20_000)?;
                }
                Ok(())
            })
            .unwrap();
        retire(&f);
        assert!(holds(&f.module, SERVING), "archived: {archived}");
        let before = written(&f.module);
        retire(&f);
        assert_eq!(written(&f.module), before);
        only_revokes(&f.module, &host, &[]);

        f.module
            .rt
            .store()
            .write(|tx| {
                if archived {
                    assert!(agent_move::reopen(tx, AGENT, CUT, 20_000)?);
                } else {
                    agent_move::lift(tx, AGENT, CUT, 20_000)?;
                }
                Ok(())
            })
            .unwrap();
        assert!(holds(&f.module, ENDED), "archived: {archived}");
        assert_eq!(use_calls(&f.module), ["set", "clear"]);
        only_revokes(&f.module, &host, &[&grant]);
    }

    // The move already ended the copy here.
    let (f, _, _, _) = keyed_copy();
    f.module
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, AGENT, CUT, 20_000)?.unwrap();
            Ok(())
        })
        .unwrap();
    f.module
        .rt
        .release_agent(AGENT, CUT, "elsewhere", |_, _| Ok(()))
        .unwrap();
    let calls = use_calls(&f.module);
    retire(&f);
    assert_eq!(use_calls(&f.module), calls);
    assert!(holds(
        &f.module,
        "removed_by='moved:elsewhere' FROM flows WHERE removed=1"
    ));
}

#[test]
fn retirement_ends_template_instances_from_the_catalog() {
    let f = Fixture::new();
    let mut m = defaulted_cron_manifest(1);
    m["template"]["max_per_agent"] = json!(2);
    install(&f, m, "return 1;");
    let instance = with_system_zone_for_test(Some("Europe/Madrid"), || {
        ensure(&f.module, ensure_params(1)).unwrap();
        instantiate_defaulted_catalog_template(&f).unwrap()
    });
    let run = admit(&f.module, instance["flow_id"].as_str().unwrap(), "waiting");

    retire(&f);
    assert!(holds(&f.module, ENDED));
    assert!(!holds(
        &f.module,
        "EXISTS(SELECT 1 FROM flows WHERE removed=0)"
    ));
    let cleared = use_calls(&f.module);
    assert_eq!(cleared.iter().filter(|call| *call == "clear").count(), 1);
    assert_eq!(cleared.last().map(String::as_str), Some("clear"));
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().error_kind.as_deref(),
        Some("removed")
    );
    let before = written(&f.module);
    retire(&f);
    assert_eq!(written(&f.module), before);
}
