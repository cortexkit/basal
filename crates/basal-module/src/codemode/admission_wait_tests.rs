use std::sync::mpsc;

use basal_core::codemode::store::{self, NewRun};
use basal_host::transport::{Transport, WireError};
use cortexkit_role_tool_provider::call::ToolCallRequestExt;
use cortexkit_role_tool_provider::stop_session::{StopSessionArguments, StopSessionReply};

use super::*;

const GUARD: Duration = Duration::from_secs(5);

fn stamp(context: &mut Context, worker: bool) {
    let (kind, attributes) = if worker {
        ("worker", json!({"on_behalf_of_agent":"agent"}))
    } else {
        ("head", json!({"agent_id":"agent"}))
    };
    context.scope = Some(
        serde_json::from_value(json!({
            "owner":{"kind":"reserved","module_id":"prefrontal"},
            "ref":"invoking-scope","scope_epoch":7,"kind":kind,
            "attributes":attributes,"owner_authorized":true,
        }))
        .unwrap(),
    );
}

fn program(key: &str) -> ToolCallRequest {
    ToolCallRequest::new(
        "codemode",
        json!({"code":"return 42;","description":"Count"}),
    )
    .with_call_key(key)
}

fn assert_no_admission(store: &Store, id: &str, key: &str) {
    store
        .read(|conn| {
            assert!(matches!(store::lookup(conn, id)?, store::Lookup::Unknown));
            let records: i64 = conn.query_row(
                "SELECT (SELECT COUNT(*) FROM codemode_scopes WHERE run_id=?1)
                    + (SELECT COUNT(*) FROM codemode_tool_calls WHERE call_key=?2)",
                rusqlite::params![id, key],
                |row| row.get(0),
            )?;
            assert_eq!(records, 0);
            Ok(())
        })
        .unwrap();
}

struct ParkedOpens {
    entered: mpsc::Sender<String>,
    pauses: Mutex<BTreeMap<String, mpsc::Receiver<()>>>,
}

impl Transport for ParkedOpens {
    fn catalog(&self) -> Result<Value, WireError> {
        Err(WireError::NeverSent("not used in this test".into()))
    }

    fn management(&self, _: &str, op: &str, request: Value) -> Result<Value, WireError> {
        if op == "codemode.run_scope.open" {
            let id = request["run_id"].as_str().unwrap();
            let pause = self.pauses.lock().unwrap().remove(id);
            self.entered.send(id.into()).unwrap();
            if let Some(pause) = pause {
                pause.recv_timeout(3 * GUARD).unwrap();
            }
        }
        Err(WireError::Refused {
            code: "fixture_refused".into(),
            message: "fixture does not open run scopes".into(),
        })
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        self.catalog()
    }

    fn tool_for_flow(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: Value,
        _: &str,
    ) -> Result<Value, WireError> {
        self.catalog()
    }
}

#[test]
fn third_agent_admission_waits_for_a_terminal_commit() {
    let (entered, opened) = mpsc::channel();
    let (finish_first, first) = mpsc::channel();
    let (finish_second, second) = mpsc::channel();
    let first_id = run_id("agent", "first");
    let second_id = run_id("agent", "second");
    let third_id = run_id("agent", "third");
    let (store, clock, codemode, mut context, root) =
        fixture_with_transport(Arc::new(ParkedOpens {
            entered,
            pauses: Mutex::new(BTreeMap::from([
                (first_id.clone(), first),
                (second_id.clone(), second),
            ])),
        }));
    stamp(&mut context, false);
    let waiting = codemode.admission_changes.observe_wait();

    std::thread::scope(|threads| {
        threads.spawn(|| codemode.begin(&context, &program("first")).unwrap());
        assert_eq!(opened.recv_timeout(GUARD).unwrap(), first_id);
        threads.spawn(|| codemode.begin(&context, &program("second")).unwrap());
        assert_eq!(opened.recv_timeout(GUARD).unwrap(), second_id);
        let (send, reply) = mpsc::channel();
        let codemode = &codemode;
        let context = &context;
        threads.spawn(move || {
            send.send(codemode.begin(context, &program("third")))
                .unwrap()
        });
        if waiting.recv_timeout(GUARD).is_err() {
            let reply = reply.try_recv().ok().and_then(Result::err);
            let _ = finish_first.send(());
            let _ = finish_second.send(());
            panic!("third admission did not wait for capacity; refusal: {reply:?}");
        }

        // A store writer can finish while the third call is waiting.
        store.write(|_| Ok(())).unwrap();
        assert_no_admission(&store, &third_id, "third");
        clock.advance(10_000);
        finish_first.send(()).unwrap();
        assert_eq!(opened.recv_timeout(GUARD).unwrap(), third_id);
        assert_eq!(reply.recv_timeout(GUARD).unwrap().unwrap().id, third_id);
        finish_second.send(()).unwrap();
        let store::Lookup::Found(run) = store.read(|conn| store::lookup(conn, &third_id)).unwrap()
        else {
            panic!("the third call never got a run row");
        };
        assert_eq!(run.admitted_at, clock.now_ms());
    });
    drop((codemode, store));
    std::fs::remove_dir_all(root).unwrap();
}

/// A call can be answered from the moment its program has a row, while core
/// still opens its scope, and not before. A program that core then refuses still
/// reaches the caller that was told it runs.
#[test]
fn a_call_can_be_answered_once_its_program_is_stored_and_not_before() {
    let (entered, opened) = mpsc::channel();
    let (refuse, parked) = mpsc::channel();
    let id = run_id("agent", "setup");
    let (store, clock, codemode, mut context, root) =
        fixture_with_transport(Arc::new(ParkedOpens {
            entered,
            pauses: Mutex::new(BTreeMap::from([(id.clone(), parked)])),
        }));
    stamp(&mut context, false);
    seed_running(&store, &clock, "agent", 2);
    let waiting = codemode.admission_changes.observe_wait();
    std::thread::scope(|threads| {
        let (tell, stored) = mpsc::channel();
        let (codemode, context) = (&codemode, &context);
        let started = threads.spawn(move || {
            codemode.begin_watched(
                context,
                &program("setup"),
                || false,
                |invocation| tell.send(invocation).unwrap(),
            )
        });
        waiting.recv_timeout(GUARD).unwrap();
        assert!(stored.try_recv().is_err(), "it still waits for a slot");
        assert_no_admission(&store, &id, "setup");
        assert!(codemode.supervisor.cancel_run("running-0").unwrap());
        assert_eq!(opened.recv_timeout(GUARD).unwrap(), id);

        let invocation = stored.recv_timeout(GUARD).unwrap();
        assert_eq!(invocation.id, id);
        assert!(matches!(
            store.read(|conn| store::lookup(conn, &id)).unwrap(),
            store::Lookup::Found(_)
        ));
        let reply = codemode.wait(&invocation, Duration::ZERO).unwrap();
        assert!(reply.is_none(), "core has not answered: {reply:?}");
        let running = codemode.running(&invocation, None);
        assert!(running.to_string().contains("running"), "{running}");

        // Whoever waits for the run hears of its end, too.
        let ended = threads.spawn(|| codemode.supervisor.wait(&id, 3 * GUARD).unwrap());
        refuse.send(()).unwrap();
        assert_eq!(started.join().unwrap().unwrap().id, id);
        let reply = ended.join().unwrap().unwrap();
        assert_eq!(reply["status"], "fixture_refused");
        assert_eq!(reply["error"]["code"], "fixture_refused");
        assert_eq!(
            reply["error"]["message"],
            "fixture does not open run scopes"
        );
    });
    let owed: i64 = store
        .read(|conn| {
            Ok(
                conn.query_row("SELECT COUNT(*) FROM codemode_late_results", [], |row| {
                    row.get(0)
                })?,
            )
        })
        .unwrap();
    assert_eq!(owed, 1);
    drop((codemode, store));
    std::fs::remove_dir_all(root).unwrap();
}

/// The store can fail after the program has its row. Nothing runs the program
/// then, so it ends and frees its slot.
#[test]
fn a_program_ends_when_the_store_fails_after_its_row_was_written() {
    let (entered, _opened) = mpsc::channel();
    let id = run_id("agent", "lost");
    let (store, _, codemode, mut context, root) = fixture_with_transport(Arc::new(ParkedOpens {
        entered,
        pauses: Mutex::default(),
    }));
    stamp(&mut context, false);
    // Core refuses the scope. Only the write that records this refusal and the
    // end of the program together fails.
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER fail_refusal BEFORE UPDATE OF refusal ON codemode_scopes
                 BEGIN SELECT RAISE(ABORT, 'store failed'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let told = std::cell::Cell::new(false);
    let started = codemode.begin_watched(&context, &program("lost"), || false, |_| told.set(true));
    assert!(started.is_err());
    assert!(told.get(), "the program had its row");
    let (run, running) = store
        .read(|conn| {
            Ok((
                store::lookup(conn, &id)?,
                store::running_counts(conn, store::RunOwner::Agent("agent"))?,
            ))
        })
        .unwrap();
    let store::Lookup::Found(run) = run else {
        panic!("the program has no row");
    };
    assert_eq!(run.status, store::Status::Cancelled);
    assert_eq!(running, (0, 0));
    drop((codemode, store));
    std::fs::remove_dir_all(root).unwrap();
}

fn seed_running(store: &Store, clock: &Clock, scope: &str, count: u64) {
    store
        .write(|tx| {
            for index in 0..count {
                let id = format!("running-{index}");
                let agent = match scope {
                    "worker" => "",
                    "agent" => "agent",
                    _ => &id,
                };
                assert!(store::insert_run(
                    tx,
                    &NewRun {
                        run_id: &id,
                        agent_id: agent,
                        program: "return 1;",
                        catalog: "[]",
                        catalog_digest: &"a".repeat(64),
                        description: None,
                        limits: "{}",
                        scope: "{}",
                        admitted_at: clock.now_ms(),
                        deadline_ms: clock.now_ms() + 60_000,
                    },
                    None,
                )?);
                if scope == "worker" {
                    tx.execute(
                        "UPDATE codemode_runs SET worker_scope='invoking-scope' WHERE run_id=?1",
                        [&id],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn admission_timeout_reports_the_saturated_scope_and_count() {
    for (scope, limit) in [("agent", 2), ("worker", 2), ("basal", 16)] {
        let (store, clock, codemode, mut context, root) = late_fixture();
        stamp(&mut context, scope == "worker");
        seed_running(&store, &clock, scope, limit);
        let waiting = codemode.admission_changes.observe_wait();
        std::thread::scope(|threads| {
            let (send, reply) = mpsc::channel();
            let codemode = &codemode;
            let context = &context;
            threads.spawn(move || {
                send.send(codemode.begin(context, &program("waiting")))
                    .unwrap()
            });
            waiting.recv_timeout(GUARD).unwrap();
            codemode.admission_changes.advance(Duration::from_secs(10));
            waiting
                .recv_timeout(GUARD)
                .expect("the first wake must not end the window");
            codemode.admission_changes.advance(Duration::from_secs(10));
            let error = reply
                .recv_timeout(GUARD)
                .unwrap()
                .err()
                .expect("cap is still full");
            assert_eq!(error.code, "busy");
            assert_eq!(
                error.detail,
                Some(json!({"limit":limit,"scope":scope,"running":limit,"waited_ms":20_000}))
            );
            let subject = match scope {
                "agent" => "an agent",
                "worker" => "a worker scope",
                _ => "Basal",
            };
            assert_eq!(
                error.message,
                format!(
                    "{subject} can run {limit} codemode programs at once; {limit} are still running after 20 s"
                )
            );
        });
        let id = if scope == "worker" {
            worker_run_id("invoking-scope", "waiting")
        } else {
            run_id("agent", "waiting")
        };
        assert_no_admission(&store, &id, "waiting");
        let stopped = codemode
            .stop_session(
                &context,
                &StopSessionArguments::new("after-timeout").into_request(),
            )
            .unwrap();
        assert!(
            serde_json::from_value::<StopSessionReply>(stopped)
                .unwrap()
                .items
                .is_empty()
        );
        drop((codemode, store));
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn global_wait_is_woken_by_the_supervisors_terminal_commit() {
    let (store, clock, codemode, mut context, root) = late_fixture();
    stamp(&mut context, false);
    seed_running(&store, &clock, "basal", 16);
    let waiting = codemode.admission_changes.observe_wait();
    std::thread::scope(|threads| {
        let (send, reply) = mpsc::channel();
        let codemode = &codemode;
        let context = &context;
        threads.spawn(move || {
            send.send(codemode.begin(context, &program("waiting")))
                .unwrap()
        });
        waiting.recv_timeout(GUARD).unwrap();
        assert!(codemode.supervisor.cancel_run("running-0").unwrap());
        assert_eq!(
            reply.recv_timeout(GUARD).unwrap().unwrap().id,
            run_id("agent", "waiting")
        );
    });
    drop((codemode, store));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cancelled_admission_wait_leaves_no_run_or_stop_registration() {
    let (store, clock, codemode, mut context, root) = late_fixture();
    stamp(&mut context, false);
    seed_running(&store, &clock, "agent", 2);
    let waiting = codemode.admission_changes.observe_wait();
    std::thread::scope(|threads| {
        let (send, reply) = mpsc::channel();
        let codemode = &codemode;
        let context = &context;
        let cancellation = codemode.admission_cancellation();
        let abandoned = cancellation.flag();
        threads.spawn(move || {
            send.send(codemode.begin_guarded(context, &program("abandoned"), || {
                abandoned.load(std::sync::atomic::Ordering::Acquire)
            }))
            .unwrap();
        });
        waiting.recv_timeout(GUARD).unwrap();
        drop(cancellation);
        assert_eq!(
            reply.recv_timeout(GUARD).unwrap().err().unwrap().code,
            "cancelled"
        );
    });
    assert_no_admission(&store, &run_id("agent", "abandoned"), "abandoned");
    let stopped = codemode
        .stop_session(
            &context,
            &StopSessionArguments::new("after-cancel").into_request(),
        )
        .unwrap();
    assert!(
        serde_json::from_value::<StopSessionReply>(stopped)
            .unwrap()
            .items
            .is_empty()
    );
    drop((codemode, store));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn stop_session_stops_an_admission_wait_without_recording_it() {
    let (store, clock, codemode, mut context, root) = late_fixture();
    stamp(&mut context, false);
    seed_running(&store, &clock, "agent", 2);
    let stop_reported = codemode
        .sessions
        .lock()
        .unwrap()
        .pause_after_next_stop_report();
    let waiting = codemode.admission_changes.observe_wait();
    std::thread::scope(|threads| {
        let (send, reply) = mpsc::channel();
        let codemode = &codemode;
        let context = &context;
        threads.spawn(move || {
            send.send(codemode.begin(context, &program("stopped")))
                .unwrap()
        });
        waiting.recv_timeout(GUARD).unwrap();
        let request = StopSessionArguments::new("stop-queued").into_request();
        let stopped = codemode.stop_session(context, &request).unwrap();
        let stopped: StopSessionReply = serde_json::from_value(stopped).unwrap();
        let [item] = stopped.items.as_slice() else {
            panic!("expected one queued call, got {stopped:?}");
        };
        assert_eq!(item.outcome, "stopped");
        assert_eq!(
            item.id.as_deref(),
            Some(run_id("agent", "stopped").as_str())
        );
        assert_eq!(
            reply.recv_timeout(GUARD).unwrap().err().unwrap().code,
            "cancelled"
        );
    });
    assert_no_admission(&store, &run_id("agent", "stopped"), "stopped");
    let resume_stop_worker = stop_reported.recv_timeout(GUARD).unwrap();
    drop(codemode);
    assert_eq!(
        Arc::strong_count(&store),
        1,
        "stop worker retained the store after confirming cancellation"
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
    drop(resume_stop_worker);
}
