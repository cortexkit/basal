use super::*;
use crate::catalog_consumer::tests::copy_cards::{CardPeer, bound_manifest, filed, wait_for};
use basal_core::{
    admission::Admission,
    agent_move,
    test_support::{BeforeDispatchAuthorization, ScriptedWorker},
};
use basal_proto::{ActivationResult, CallKind, HostCall, JsonText, WorkerMessage};

fn held_read(held: &Held, reply: Value) {
    *lock(&held.transport.entorhinal.generation) = reply;
    held_refresh::Refresh::default()
        .read_and_apply(
            &held.module.rt,
            held.transport.as_ref(),
            &held.module.catalog_findings,
            &Wake::default(),
            &held.module.held_catalog_handoff,
        )
        .unwrap();
}

fn ack_ids(f: &Released) -> Vec<String> {
    lock(&f.entorhinal.requests)
        .iter()
        .filter(|request| request["method"] == ACK)
        .map(|request| request["params"]["generation"].as_str().unwrap().into())
        .collect()
}

fn ensure_copy(module: &Module, name: &str, generation: i64) -> OpResult {
    ensure(
        module,
        json!({"package":wire::map_name(name).unwrap(),"agent_id":AGENT,"generation":generation}),
    )
}

fn assert_wait(module: &Module, name: &str, generation: i64) {
    let refusal = ensure_copy(module, name, generation).unwrap_err();
    assert_eq!(refusal.code, "restore_pending");
    assert_eq!(refusal.detail.unwrap()["retryable"], true);
    assert_eq!(
        refusal.message,
        "The Catalog has not confirmed this automation on this computer yet."
    );
}

fn covered_package(f: &Fixture, name: &str, version: u32) -> Value {
    f.version(
        name,
        &format!("{version}.0.0"),
        bound_manifest(version),
        SCRIPT,
    )
}

fn serving_copy(module: &Module, name: &str, version: u32) -> String {
    let reply = ensure_copy(module, name, 1).unwrap();
    assert_eq!(reply["state"], "ensured");
    assert_eq!(reply["version"], version);
    reply["flow_id"].as_str().unwrap().into()
}

#[test]
fn joined_offline_release_confirms_already_committed_or_unrecorded_active() {
    for (held_ready, copied_id) in [(true, false), (false, true), (false, false)] {
        let fixture = Fixture::new();
        let a = package(&fixture, A, 1);
        if !held_ready {
            seed(&fixture, G1, std::slice::from_ref(&a));
            if !copied_id {
                // A copied install can have its bytes but no recorded generation id.
                sql(
                    &fixture.module,
                    "UPDATE catalog_generation SET committed_id=NULL",
                );
            }
            let copied = fixture.module.rt.catalog_progress().unwrap();
            assert_eq!(copied.committed_id.as_deref(), copied_id.then_some(G1));
        }
        let held = stage_release(fixture);
        if held_ready {
            held_read(&held, generation(G1, false, std::slice::from_ref(&a)));
        } else {
            held_read(
                &held,
                json!({"generation":0,"ready":[],"active":null,"locked":[]}),
            );
        }
        let held_progress = held.module.rt.catalog_progress().unwrap();
        // Preparation discards the other computer's generation id. Only a
        // local install during the hold can put it back.
        assert_eq!(
            held_progress.committed_id.as_deref(),
            held_ready.then_some(G1)
        );
        *lock(&held.transport.entorhinal.generation) = Value::Null;
        let f = finish_offline(held);
        assert_eq!(flags(&f, A), [(1, true, true)]);
        assert_eq!(progress(&f), held_progress);
        let acks = ack_ids(&f);
        assert_eq!(acks, if held_ready { vec![G1] } else { vec![] });
        let rows = || {
            f.module
                .rt
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT (SELECT count(*) FROM catalog_copies),
                                   (SELECT count(*) FROM catalog_copy_cards),
                                   (SELECT count(*) FROM outbox)",
                        [],
                        |r| {
                            Ok((
                                r.get::<_, i64>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, i64>(2)?,
                            ))
                        },
                    )?)
                })
                .unwrap()
        };
        let before = rows();
        assert_wait(&f.module, A, 1);
        assert_eq!(rows(), before);

        publish(&f, generation(G1, true, &[a]));
        let blobs = f.count(BLOB);
        let writes = f.module.rt.store().write_transactions_for_test();
        f.apply().unwrap();
        assert_eq!(flags(&f, A), [(1, true, false)]);
        assert_eq!(progress(&f), held_progress);
        assert_eq!(f.count(BLOB), blobs + 1);
        assert!(f.module.rt.store().write_transactions_for_test() > writes);
        let writes = f.module.rt.store().write_transactions_for_test();
        f.apply().unwrap();
        assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
        assert_eq!(f.count(BLOB), blobs + 1);
        assert_eq!(ack_ids(&f), acks);
    }
}

#[test]
fn joined_confirmation_admits_the_next_occurrence_of_an_enabled_moved_copy_once() {
    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let source = Fixture::new();
    let serving = covered_package(&source, A, 2);
    seed(&source, G2, &[serving]);
    let flow = serving_copy(&source.module, A, 2);
    assert!(source.module.rt.flow(&flow).unwrap().unwrap().enabled);
    let bytes = source
        .module
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, AGENT, CUT, FIXTURE_START_MS)?.unwrap();
            Ok(agent_move::encode(tx, AGENT, CUT)?.unwrap())
        })
        .unwrap();
    let staged = agent_move::stream::decode(&bytes).unwrap();

    let destination = Fixture::new();
    let old = covered_package(&destination, A, 1);
    let serving = covered_package(&destination, A, 2);
    seed(&destination, G1, std::slice::from_ref(&old));
    seed(&destination, G2, std::slice::from_ref(&serving));
    let f = release(destination);
    publish(&f, generation(G2, true, &[serving]));
    f.apply().unwrap();
    let rt = &f.module.rt;
    rt.store()
        .write(|tx| {
            agent_move::activate(tx, AGENT, CUT, &staged, FIXTURE_START_MS)?.unwrap();
            Ok(())
        })
        .unwrap();
    // The move brings neither this computer's approval to run the copy nor
    // its schedule. Request both while the package is confirmed here.
    let reply = ensure_copy(&f.module, A, 2).unwrap();
    assert_eq!(reply["state"], "ensured");
    assert_eq!(reply["flow_id"], flow);
    assert!(rt.flow(&flow).unwrap().unwrap().enabled);

    let due = rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT next_due_ms FROM schedules WHERE flow_id=?1",
                [&flow],
                |r| r.get::<_, i64>(0),
            )?)
        })
        .unwrap();
    assert_eq!(due, FIXTURE_START_MS + 60_000);
    let ready = "generation:install:move-return";
    publish(&f, generation(ready, false, std::slice::from_ref(&old)));
    f.apply().unwrap();
    assert_eq!(flags(&f, A), [(1, true, true), (2, false, false)]);
    assert!(rt.flow(&flow).unwrap().unwrap().enabled);
    assert_eq!(
        admit(&f.module, &flow, "moved-while-waiting"),
        Admission::Frozen
    );
    rt.config().clock.set(due);
    let scheduler = rt.scheduler().unwrap();
    let writes = rt.store().write_transactions_for_test();
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert_eq!(rt.store().write_transactions_for_test(), writes);

    publish(&f, generation(ready, true, &[old]));
    let baseline = progress(&f);
    let wakes = Arc::new(AtomicUsize::new(0));
    let observed = wakes.clone();
    rt.on_work(Arc::new(move || {
        observed.fetch_add(1, Ordering::Relaxed);
    }));
    f.apply().unwrap();
    assert_eq!(flags(&f, A), [(1, true, false), (2, false, false)]);
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
    assert!(rt.flow(&flow).unwrap().unwrap().enabled);
    let tick = scheduler.tick().unwrap();
    let runs = tick.new_runs();
    let [run] = runs.as_slice() else {
        panic!("expected one moved occurrence")
    };
    let run = rt.run(run).unwrap();
    assert_eq!(run.flow_id, flow);
    assert_eq!(run.flow_version, Some(1));
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    let writes = rt.store().write_transactions_for_test();
    let wake_count = wakes.load(Ordering::Relaxed);
    f.apply().unwrap();
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::Relaxed), wake_count);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert_eq!(progress(&f), baseline);
    assert_eq!(ack_ids(&f), [ready]);
}

fn admit(module: &Module, flow: &str, trigger: &str) -> Admission {
    module
        .rt
        .admit_trigger(flow, trigger, JsonText::new("{}").unwrap())
        .unwrap()
}

#[test]
fn joined_mixed_active_confirmation_settles_each_packages_owed_update_once() {
    let fixture = Fixture::new();
    let old = [
        covered_package(&fixture, A, 2),
        covered_package(&fixture, B, 2),
    ];
    let current = [
        covered_package(&fixture, A, 3),
        covered_package(&fixture, B, 3),
    ];
    seed(&fixture, G1, &old);
    seed(&fixture, G2, &current);
    let mut f = release(fixture);
    publish(&f, generation(G2, true, &current));
    f.apply().unwrap();
    let a = serving_copy(&f.module, A, 3);
    let b = serving_copy(&f.module, B, 3);
    let ready = "generation:install:return";
    publish(
        &f,
        attach_ready(
            generation(G2, true, &current),
            generation(ready, false, &old),
        ),
    );
    f.apply().unwrap();
    for package in [A, B] {
        assert_eq!(flags(&f, package), [(2, true, true), (3, false, false)]);
    }
    assert_eq!(ack_ids(&f), [ready]);
    f = f.restart();
    let baseline = progress(&f);
    let version = |flow| f.module.rt.flow(flow).unwrap().unwrap().approved_version;
    assert_eq!((version(&a), version(&b)), (Some(3), Some(3)));
    assert_eq!(admit(&f.module, &a, "held-a"), Admission::Frozen);
    assert_eq!(admit(&f.module, &b, "held-b"), Admission::Frozen);

    let archive = change_blob(&f, &old[1], b"bad archive for B".to_vec());
    publish(&f, generation(ready, true, &old));
    f.apply().unwrap();
    assert_eq!(flags(&f, A), [(2, true, false), (3, false, false)]);
    assert_eq!(flags(&f, B), [(2, true, true), (3, false, false)]);
    assert_eq!((version(&a), version(&b)), (Some(2), Some(3)));
    assert!(matches!(
        admit(&f.module, &a, "checked-a"),
        Admission::Admitted { .. }
    ));
    assert_eq!(admit(&f.module, &b, "still-held-b"), Admission::Frozen);
    assert!(
        lock(&f.module.catalog_findings)
            .package_content
            .contains_key("example--b")
    );

    let blobs = f.count(BLOB);
    change_blob(&f, &old[1], archive);
    f.apply().unwrap();
    assert_eq!(flags(&f, B), [(2, true, false), (3, false, false)]);
    assert_eq!((version(&a), version(&b)), (Some(2), Some(2)));
    assert!(matches!(
        admit(&f.module, &b, "checked-b"),
        Admission::Admitted { .. }
    ));
    assert_eq!(
        f.count(BLOB),
        blobs + 1,
        "only the failed package is fetched again"
    );
    assert!(lock(&f.module.catalog_findings).package_content.is_empty());
    let writes = f.module.rt.store().write_transactions_for_test();
    f.apply().unwrap();
    assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
    assert_eq!(f.count(BLOB), blobs + 1);
    assert_eq!(progress(&f), baseline);
    assert_eq!(ack_ids(&f), [ready]);
}

fn reopen_with_cards(
    f: Released,
    consent: Arc<CoreConsent>,
    host: Arc<MockHost>,
    hooks: Arc<BeforeDispatchAuthorization>,
) -> Released {
    drop(f.module);
    let module = Fixture::open_configured(
        &f.entorhinal.db,
        f.catalog.clone(),
        f.transport.clone(),
        consent,
        host,
        false,
        (
            Config {
                install_gate: basal_core::InstallGate::Off,
                ..Fixture::config()
            },
            hooks,
        ),
    );
    Released { module, ..f }
}

type UpdateAttempt = (String, u32, String, Option<String>, bool);

fn update_attempts(f: &Released) -> Vec<UpdateAttempt> {
    f.module
        .rt
        .store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT card_id,version,state,rejected_reason,send_result IS 'filed'
                       FROM catalog_copy_cards WHERE origin='update' ORDER BY rowid",
            )?
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

#[test]
fn joined_ready_cutover_defers_dispatch_and_confirmation_wakes_the_filer_after_reopen() {
    use basal_core::ActivationEnd;

    let fixture = Fixture::new();
    let archive = |version| {
        let mut m = card_manifest(version);
        m["ops"] = json!([{"module":"mock","op":"send"}]);
        m["changes"] = json!("Change the fixture's result.");
        if version != 2 {
            m["net"] = json!({"fetch":[{"host":format!("v{version}.example.org")}]});
        }
        fixture.version(NAME, &format!("{version}.0.0"), m, SCRIPT)
    };
    let (old, serving, next) = (archive(1), archive(2), archive(3));
    seed(&fixture, G1, std::slice::from_ref(&old));
    seed(&fixture, G2, std::slice::from_ref(&serving));
    let f = release(fixture);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(MockHost::new());
    let hooks = Arc::new(BeforeDispatchAuthorization::default());
    let f = reopen_with_cards(f, consent.clone(), host.clone(), hooks.clone());
    publish(&f, generation(G2, true, &[serving]));
    f.apply().unwrap();
    assert_eq!(flags(&f, NAME), [(1, false, true), (2, true, false)]);
    let first = ensure_copy(&f.module, NAME, 1).unwrap();
    filed(&f.module, &first);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    let flow = first["flow_id"].as_str().unwrap();
    let Admission::Admitted { run_id } = admit(&f.module, flow, "before-cutover") else {
        panic!("the checked copy must admit a run");
    };

    let g3 = "generation:install:three";
    publish(&f, generation(g3, false, &[next]));
    f.apply().unwrap();
    wait_for(|| update_attempts(&f).iter().any(|row| row.4));
    let [(old_card, 3, state, None, true)]: [_; 1] = update_attempts(&f).try_into().unwrap() else {
        panic!("expected one filed update");
    };
    assert_eq!(state, "pending");
    assert_eq!(ack_ids(&f), [g3]);

    let cut = "generation:install:old";
    let rt = &f.module.rt;
    let (entered, authorize) = hooks.pause(&run_id);
    std::thread::scope(|s| {
        let activation = s.spawn(|| {
            rt.activate(
                &run_id,
                &mut ScriptedWorker::new(vec![
                    WorkerMessage::HostCall(HostCall {
                        position: 0,
                        kind: CallKind::Op {
                            module: "mock".into(),
                            op: "send".into(),
                        },
                        args: JsonText::new("{}").unwrap(),
                    }),
                    WorkerMessage::Blocked { awaiting: vec![0] },
                    WorkerMessage::Finished {
                        activation_id: 0,
                        result: ActivationResult::Suspended { awaited: vec![0] },
                    },
                ]),
            )
            .unwrap()
        });
        if let Err(error) = entered.recv_timeout(TIMEOUT) {
            panic!(
                "dispatch did not reach authorization: {error}: {:?}",
                activation.join().unwrap()
            );
        }
        publish(&f, generation(cut, false, std::slice::from_ref(&old)));
        lock(&f.entorhinal.ack_replies)
            .insert(cut.into(), Err(WireError::NeverSent("ack not sent".into())));
        assert!(f.apply().is_err());
        assert_eq!(
            flags(&f, NAME),
            [(1, true, true), (2, false, false), (3, false, false)]
        );
        assert_eq!(admit(&f.module, flow, "during-cutover"), Admission::Frozen);
        assert_wait(&f.module, NAME, 2);
        assert_eq!(
            update_attempts(&f),
            [(
                old_card.clone(),
                3,
                "superseded".into(),
                Some("catalog_check_pending".into()),
                true
            )]
        );
        assert_eq!(peer.request_count(), 2);
        authorize.send(()).unwrap();
        assert_eq!(
            activation.join().unwrap(),
            ActivationEnd::Suspended { awaited: vec![0] }
        );
    });
    rt.quiesce();
    let deferred = rt.fixture_call_state(&run_id, 0).unwrap().deferred.unwrap();
    assert!(deferred.proven_unsent && deferred.refund_dispatch);
    assert!(
        deferred.retry_not_before
            >= FIXTURE_START_MS + rt.config().install_gate_retry.as_millis() as i64
    );
    assert!(host.effects().is_empty());
    let unacked = progress(&f);
    assert_eq!(unacked.committed_id.as_deref(), Some(cut));
    assert_eq!(unacked.committed, unacked.acked + 1);
    assert_eq!(ack_ids(&f), [g3, cut]);

    let f = reopen_with_cards(f, consent.clone(), host.clone(), hooks);
    let rt = &f.module.rt;
    assert_eq!(progress(&f), unacked);
    assert_eq!(
        rt.fixture_call_state(&run_id, 0).unwrap().deferred,
        Some(deferred)
    );
    assert_wait(&f.module, NAME, 2);
    assert_eq!(peer.request_count(), 2);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(update_attempts(&f)[0].2, "stale");
    assert_eq!(rt.flow(flow).unwrap().unwrap().approved_version, Some(2));

    lock(&f.entorhinal.ack_replies).remove(cut);
    publish(&f, generation(cut, true, &[old]));
    let (sent, received) = std::sync::mpsc::channel();
    peer.on_next_request(move || sent.send(()).unwrap());
    let mut reader = released_refresh::Refresh::default();
    let wakes = AtomicUsize::new(0);
    let refresh = |reader: &mut _| {
        refresh_serial(
            rt,
            f.transport.as_ref(),
            &f.module.catalog_findings,
            &Wake::default(),
            reader,
            || {
                wakes.fetch_add(1, Ordering::Relaxed);
                f.module.wake_catalog_filer();
            },
        )
        .unwrap()
    };
    refresh(&mut reader);
    received.recv_timeout(TIMEOUT).unwrap();
    wait_for(|| update_attempts(&f).iter().any(|row| row.1 == 1 && row.4));
    assert_eq!(
        flags(&f, NAME),
        [(1, true, false), (2, false, false), (3, false, false)]
    );
    let attempts = update_attempts(&f);
    assert_eq!(attempts.len(), 2);
    assert_eq!(
        (&attempts[0].0, attempts[0].2.as_str()),
        (&old_card, "stale")
    );
    assert_eq!(
        (attempts[1].1, attempts[1].2.as_str(), attempts[1].4),
        (1, "pending", true)
    );
    assert_eq!(rt.flow(flow).unwrap().unwrap().approved_version, Some(2));
    assert_eq!(progress(&f).committed, unacked.committed);
    assert_eq!(progress(&f).acked, unacked.committed);
    assert_eq!(ack_ids(&f), [g3, cut, cut]);

    let writes = rt.store().write_transactions_for_test();
    refresh(&mut reader);
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
    assert_eq!(peer.request_count(), 3);
    assert_eq!(update_attempts(&f), attempts);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(ack_ids(&f), [g3, cut, cut]);
}
