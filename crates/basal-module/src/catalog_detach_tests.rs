use super::*;

fn detach(f: &Fixture) -> Result<(), Failure> {
    f.generation(2, vec![]);
    f.apply()?;
    f.activate();
    f.apply()
}

fn reinstall(f: &Fixture) {
    f.generation(3, vec![f.version(NAME, "2.0.0", manifest(2), "return 2;")]);
    f.apply().unwrap();
}

fn seed_kv(module: &Module, flow: &str) {
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES (?1,'old','7',4,1)",
                [flow],
            )?;
            tx.execute(
                "UPDATE catalog_copies SET kv_epoch=1 WHERE flow_id=?1",
                [flow],
            )?;
            Ok(())
        })
        .unwrap();
}

fn serving(module: &Module) -> Option<String> {
    module
        .rt
        .store()
        .read(|c| {
            Ok(
                c.query_row("SELECT serving_install_id FROM catalog_copies", [], |r| {
                    r.get(0)
                })?,
            )
        })
        .unwrap()
}

fn assert_detached(module: &Module) {
    module.rt.store().read(|c| {
        let reset: bool = c.query_row("SELECT c.intent='off' AND c.version IS NULL AND c.approved_card_id IS NULL
            AND c.serving_install_id IS NULL AND c.serving_had_statements=0 AND c.kv_epoch IS NULL
            AND c.update_version IS NULL AND c.update_code IS NULL AND c.first_use_code IS NULL
            AND c.declined_card_id IS NULL AND c.declined_generation IS NULL
            AND c.detach_deferred IS NULL AND c.detach_generation IS NULL
            AND c.removed_by='catalog' AND f.removed=1 AND f.removed_by='catalog' AND f.approved_version IS NULL
            FROM catalog_copies c JOIN flows f USING(flow_id)", [], |r| r.get(0))?;
        assert!(reset, "detached copy must have no authority or state epoch");
        Ok(())
    }).unwrap();
    assert_eq!(count(module, "kv"), 0);
    assert_eq!(count(module, "schedules"), 0);
}

#[test]
fn catalog_detach_parameterless_copy_waits_for_active_omission() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap();
    filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    seed_kv(&f.module, flow);
    let installed = serving(&f.module).unwrap();

    f.generation(2, vec![]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(serving(&f.module).as_deref(), Some(installed.as_str()));
    assert_eq!(count(&f.module, "kv"), 1);
    assert_eq!(count(&f.module, "schedules"), 1);
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);

    f.activate();
    f.apply().unwrap();
    assert!(f.installed().is_empty());
    assert_detached(&f.module);
    assert_eq!(count(&f.module, "catalog_use_calls"), 2);
}

#[test]
fn catalog_detach_turned_off_copy_does_not_wait_for_vault_and_reinstall_starts_empty() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap();
    let card = filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    let old = serving(&f.module).unwrap();
    seed_kv(&f.module, flow);
    assert_eq!(turn_off(&f.module, 2).unwrap()["removed"], true);
    assert_eq!(count(&f.module, "kv"), 1);

    detach(&f).unwrap();
    assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 2);
    assert_detached(&f.module);
    assert_eq!(count(&f.module, "catalog_use_calls"), 3);
    assert!(
        host.calls.lock().unwrap().is_empty(),
        "detach does not drain vault traffic"
    );
    assert_eq!(
        ensure(&f.module, ensure_params(3)).unwrap()["state"],
        "not_installed"
    );

    host.refusals.store(1, Ordering::Release);
    f.module.rt.drain_secret_revocations().unwrap();
    f.module
        .rt
        .store()
        .read(|c| {
            let (failed, code): (bool, String) = c.query_row(
                "SELECT failed_at IS NOT NULL,failure_code FROM outbox
            WHERE kind='secret.revoke_flow_grants'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert!(failed);
            assert_eq!(code, "fixture_permanent");
            Ok(())
        })
        .unwrap();
    assert!(
        f.diagnostics().as_array().unwrap().iter().any(|entry| {
            entry["check"] == "outbox_stuck"
                && entry["key"] == "secret_revocations"
                && entry["severity"] == "error"
        }),
        "findings: {}",
        f.diagnostics()
    );

    reinstall(&f);
    assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 3);
    f.module.rt.config().clock.advance(10_000);
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *host.calls.lock().unwrap(),
        [json!({"flow_install_id":old})]
    );
    let fresh = ensure(&f.module, ensure_params(4)).unwrap();
    assert_eq!(fresh["state"], "pending");
    assert_ne!(filed(&f.module, &fresh), card);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(count(&f.module, "kv"), 0);
    assert_eq!(count(&f.module, "schedules"), 1);
    assert_eq!(ensure(&f.module, ensure_params(5)).unwrap()["version"], 2);
}

#[test]
fn catalog_detach_late_approval_revokes_only_the_removed_attempt_after_reinstall() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;

    detach(&f).unwrap();
    assert_eq!(read_state(&f.module, card).0, "superseded");
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    only_revokes(&f.module, &host, &[&old]);
    reinstall(&f);
    assert_eq!(
        count(&f.module, "catalog_copy_cards"),
        1,
        "reinstall must not replace the detached card"
    );
    bind_stored_secret(&f, manifest(2), "return 2;");
    let fresh = ensure(&f.module, ensure_params(2)).unwrap();
    let new_card = filed(&f.module, &fresh);
    let fresh_before = read_state(&f.module, new_card);

    // The consent answer can mint an old grant after the first revoke answered zero.
    host.grants.lock().unwrap().insert(old.clone());
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    only_revokes(&f.module, &host, &[&old, &old]);
    assert_eq!(read_state(&f.module, new_card), fresh_before);
    assert_eq!(read_state(&f.module, card).0, "stale");
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(count(&f.module, "schedules"), 0);
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);

    let new = fresh_before.1;
    host.grants.lock().unwrap().insert(new.clone());
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    only_revokes(&f.module, &host, &[&old, &old]);
    assert_eq!(serving(&f.module), Some(new.clone()));
    assert_eq!(*host.grants.lock().unwrap(), [new].into());
}

#[test]
fn catalog_detach_waits_for_move_or_archive_to_settle_even_after_reinstall_and_restart() {
    use basal_core::agent_move;
    let cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for archived in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let host = Arc::new(RevokeHost::default());
        let f = reopen(f, consent.clone(), host.clone(), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let flow = pending["flow_id"].as_str().unwrap();
        filed(&f.module, &pending);
        peer.answer(1, Some("approve"));
        consent.poll_once().unwrap();
        let grant = serving(&f.module).unwrap();
        seed_kv(&f.module, flow);
        f.module
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT, cut, 20_000)?.unwrap();
                if archived {
                    agent_move::archive(tx, AGENT, cut, "archive-fixture", 20_000)?;
                }
                Ok(())
            })
            .unwrap();
        detach(&f).unwrap();
        assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 2);
        let f = reopen(f, consent, host.clone(), false);
        reinstall(&f);
        assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 3);
        let reason = if archived { "archived" } else { "moving" };
        f.module
            .rt
            .store()
            .read(|c| {
                let deferred: (String, i64) = c.query_row(
                    "SELECT detach_deferred,detach_generation FROM catalog_copies",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(deferred, (reason.into(), 2));
                Ok(())
            })
            .unwrap();
        assert_eq!(serving(&f.module).as_deref(), Some(grant.as_str()));
        assert_eq!(count(&f.module, "kv"), 1);
        assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
        only_revokes(&f.module, &host, &[]);

        if archived {
            f.module
                .rt
                .store()
                .write(|tx| {
                    assert!(agent_move::reopen(tx, AGENT, cut, 20_000)?);
                    Ok(())
                })
                .unwrap();
        } else {
            f.module
                .rt
                .release_agent(AGENT, cut, "fixture-destination", |_, _| Ok(()))
                .unwrap();
        }
        assert_detached(&f.module);
        assert_eq!(count(&f.module, "catalog_use_calls"), 2);
        only_revokes(&f.module, &host, &[&grant]);
    }
}

#[test]
fn catalog_first_use_replacement_supersedes_the_old_card_and_needs_no_new_ensure() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    f.generation(2, vec![f.version(NAME, "2.0.0", manifest(2), "return 2;")]);
    f.apply().unwrap();
    let replacement: String = f.module.rt.store().read(|c| Ok(c.query_row(
        "SELECT card_id FROM catalog_copy_cards WHERE version=2 AND state='pending' AND origin='replacement'", [], |r| r.get(0))?)).unwrap();
    wait_for(|| read_state(&f.module, &replacement).2);
    assert_eq!(read_state(&f.module, card).0, "superseded");
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(count(&f.module, "schedules"), 0);
    assert_eq!(count(&f.module, "catalog_use_calls"), 0);
    only_revokes(&f.module, &host, &[]);

    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, &replacement).0, "approved");
    assert_eq!(count(&f.module, "schedules"), 1);
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    assert_eq!(ensure(&f.module, ensure_params(2)).unwrap()["version"], 2);
}

#[test]
fn catalog_first_use_revoked_target_cannot_materialize_on_approval() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    f.module
        .handle(
            &Caller::Core,
            "package.catalog_status",
            json!({
                "package":ID,"version":1,"state":"revoked","observed_at_ms":20001
            }),
        )
        .unwrap();
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "stale");
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(count(&f.module, "schedules"), 0);
    assert_eq!(count(&f.module, "catalog_use_calls"), 0);
    only_revokes(&f.module, &host, &[&read_state(&f.module, card).1]);
}

#[test]
fn catalog_first_use_expired_attempt_revokes_late_grant_with_pending_or_closed_replacement() {
    for replacement_approved in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let host = Arc::new(RevokeHost::default());
        let f = reopen(f, consent.clone(), host.clone(), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = filed(&f.module, &pending);
        let old = read_state(&f.module, card).1;
        peer.answer(1, None);
        consent.poll_once().unwrap();
        assert_eq!(read_state(&f.module, card).0, "expired");
        only_revokes(&f.module, &host, &[&old]);

        let fresh = ensure(&f.module, ensure_params(2)).unwrap();
        let new_card = filed(&f.module, &fresh);
        let new = read_state(&f.module, new_card).1;
        let approve_replacement = || {
            host.grants.lock().unwrap().insert(new.clone());
            peer.answer(2, Some("approve"));
            consent.poll_once().unwrap();
            assert_eq!(serving(&f.module).as_deref(), Some(new.as_str()));
        };
        if replacement_approved {
            approve_replacement();
        }
        let before = read_state(&f.module, new_card);
        let reads = peer.answer_reads.load(Ordering::Relaxed);
        host.grants.lock().unwrap().insert(old.clone());
        peer.answer(1, Some("approve"));
        if replacement_approved {
            // An idle poll must not read expired cards without a pointer.
            consent.poll_once().unwrap();
            assert_eq!(peer.answer_reads.load(Ordering::Relaxed), reads);
        }
        crate::events::wake_settled_cards(&f.module.rt, consent.as_ref(), &["card-1".into()])
            .unwrap();
        consent.poll_once().unwrap();
        assert!(peer.answer_reads.load(Ordering::Relaxed) > reads);
        only_revokes(&f.module, &host, &[&old, &old]);
        assert_eq!(read_state(&f.module, new_card), before);
        if !replacement_approved {
            approve_replacement();
        }
        assert_eq!(*host.grants.lock().unwrap(), [new].into());
        let reads = peer.answer_reads.load(Ordering::Relaxed);
        consent.poll_once().unwrap();
        assert_eq!(peer.answer_reads.load(Ordering::Relaxed), reads);
    }
}

struct CrashAfterDetach;

impl basal_core::Hooks for CrashAfterDetach {
    fn at(&self, _: &str, boundary: &basal_core::Boundary) -> basal_core::Step {
        if *boundary == basal_core::Boundary::RemovalCaptured {
            basal_core::Step::Crash
        } else {
            basal_core::Step::Continue
        }
    }
}

#[test]
fn catalog_detach_drains_captured_overlay_even_after_crash() {
    use basal_core::{RunState, run_driver::Issued};
    use basal_proto::{CallKind, HostCall, JsonText, Primitive};

    for crash in [false, true] {
        let f = Fixture::new();
        let mut m = manifest(1);
        m["audience"] = json!({"kind":"agent","id":AGENT});
        m["ops"] = json!([{"module":"mock","op":"post"}]);
        install(&f, m, "return 1;");
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let host = Arc::new(MockHost::new());
        let hooks: Arc<dyn basal_core::Hooks> = if crash {
            Arc::new(CrashAfterDetach)
        } else {
            Arc::new(NoHooks)
        };
        drop(f.module);
        let module = Fixture::open_configured(
            &f.entorhinal.db,
            f.catalog.clone(),
            f.entorhinal.clone(),
            consent.clone(),
            host.clone(),
            false,
            (
                Config {
                    clock: basal_core::Clock::manual(20_000),
                    install_gate: basal_core::InstallGate::Off,
                    ..Config::default()
                },
                hooks,
            ),
        );
        let f = Fixture { module, ..f };
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let flow = pending["flow_id"].as_str().unwrap();
        filed(&f.module, &pending);
        peer.answer(1, Some("approve"));
        consent.poll_once().unwrap();
        seed_kv(&f.module, flow);
        let run = admit(&f.module, flow, "staged-overlay");
        let activation = f.module.rt.fixture_activation(&run).unwrap();
        activation
            .issue(HostCall {
                position: 0,
                kind: CallKind::Primitive(Primitive::KvSet),
                args: JsonText::new(r#"{"key":"staged","value":17}"#).unwrap(),
            })
            .unwrap();
        assert!(activation.release(&[0]).unwrap().is_some());
        assert!(activation.state().unwrap().overlay.contains_key("staged"));
        assert_eq!(count(&f.module, "kv"), 1, "the overlay has not committed");

        host.inject(
            "mock",
            "post",
            &[basal_host::mock::Fault {
                proven_unsent: false,
                effect_applied: true,
            }],
        );
        let Issued::Dispatch(dispatch) = activation
            .issue(HostCall {
                position: 1,
                kind: CallKind::Op {
                    module: "mock".into(),
                    op: "post".into(),
                },
                args: JsonText::new("{}").unwrap(),
            })
            .unwrap()
        else {
            panic!("expected a mutation dispatch");
        };
        dispatch.send().unwrap();
        drop(activation);
        let card = f
            .module
            .rt
            .decisions_due()
            .unwrap()
            .into_iter()
            .find(|c| c.run_id.as_deref() == Some(&run))
            .unwrap();
        let queued = admit(&f.module, flow, "queued-before-removal");

        let applied = detach(&f);
        let f = if crash {
            assert!(matches!(
                applied,
                Err(Failure::Store(basal_core::CoreError::Cut))
            ));
            assert_eq!(
                f.count("catalog.ack_activation"),
                2,
                "the ready target was already acknowledged"
            );
            let f = reopen(f, consent, host.clone(), false);
            f.apply().unwrap();
            f
        } else {
            applied.unwrap();
            f
        };
        assert_eq!(f.module.rt.catalog_progress().unwrap().acked, 2);
        assert_eq!(f.count("catalog.ack_activation"), 2);
        assert_eq!(
            host.total_sends(),
            1,
            "the mutation outcome is still unknown"
        );
        assert_detached(&f.module);
        for (id, activations) in [(&run, 1), (&queued, 0)] {
            assert_eq!(f.module.rt.run(id).unwrap().state, RunState::Cancelled);
            assert_eq!(f.module.rt.activation_count(id).unwrap(), activations);
        }
        f.module.rt.store().read(|c| {
            let removals = c.prepare("SELECT json_extract(body,'$.run_id'),json_extract(body,'$.install_generation'),
                delivered_at IS NOT NULL FROM outbox WHERE kind='run.removed' ORDER BY seq")?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, bool>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(removals, [(run, 2, true), (queued, 2, true)]);
            let state: String = c.query_row("SELECT state FROM decision_cards WHERE dedup_key=?1", [&card.dedup_key], |r| r.get(0))?;
            assert_eq!(state, "open", "the unknown mutation keeps its original card");
            Ok(())
        }).unwrap();
    }
}
