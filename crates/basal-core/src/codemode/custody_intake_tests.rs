use super::*;
use crate::codemode::store::tests::temp_store;
use std::sync::atomic::AtomicUsize;

type ReplyFn = dyn Fn(&str, Value) -> std::result::Result<Value, WireError> + Send + Sync;
struct Provider {
    reply: Box<ReplyFn>,
}
impl Transport for Provider {
    fn role_for_run(
        &self,
        _: &str,
        _: &str,
        name: &str,
        arguments: Value,
        _: &basal_host::transport::RunToolOptions,
    ) -> std::result::Result<Value, WireError> {
        (self.reply)(name, arguments)
    }
    fn catalog(&self) -> std::result::Result<Value, WireError> {
        panic!("no catalog")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> std::result::Result<Value, WireError> {
        panic!("no management")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("no action resend")
    }
}
fn options() -> basal_host::transport::RunToolOptions {
    basal_host::transport::RunToolOptions {
        routed: false,
        identity: subc_protocol::BindIdentity::new("basal", "test"),
        reply_timeout: Duration::from_secs(1),
        preset: None,
    }
}
fn target(custody: &Custody, run: &str) -> mpsc::Receiver<Event> {
    let (events, receiver) = mpsc::channel();
    custody.register(
        "provider",
        Target {
            run: run.into(),
            scope: ScopeIdentity {
                owner: "reserved:core".into(),
                scope_ref: run.into(),
                scope_epoch: 7,
            },
            call: HostCall {
                position: 0,
                kind: CallKind::Tool {
                    name: "read".into(),
                },
                args: JsonText::null(),
            },
            events,
            options: options(),
            held: false,
            person: false,
        },
    );
    custody.mark_held("provider", run, 0, true);
    receiver
}
fn entry(run: &str, value: &str) -> Value {
    serde_json::to_value(
        LateEntry::new(
            "result",
            "reserved:core",
            run,
            7,
            "reserved:basal",
            store::call_key(run, 0),
            format!("e-{value}"),
            100,
        )
        .with_result(json!(value)),
    )
    .unwrap()
}
fn page(entries: Vec<Value>) -> Value {
    json!({"entries":entries,"cursor":{"provider_incarnation":"i1","seq":10},"more":false})
}

#[derive(Clone, Default)]
struct IntakeLogs(Arc<Mutex<Vec<(tracing::Level, String)>>>);

impl tracing::Subscriber for IntakeLogs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{value:?};"));
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message.0));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn skip_entry(bad: Value) -> Vec<(tracing::Level, String)> {
    let t = temp_store();
    let logs = IntakeLogs::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    let custody = Arc::new(Custody::new(t.store.clone()));
    let receiver = target(&custody, "a");
    let acked = Arc::new(AtomicUsize::new(0));
    let count = acked.clone();
    let provider = Provider {
        reply: Box::new(move |name, _| match name {
            "late_results" => Ok(page(vec![bad.clone(), entry("a", "good")])),
            "late_results.ack" => {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(json!({}))
            }
            _ => panic!("unexpected op"),
        }),
    };
    let taking = custody.clone();
    let driver = thread::spawn(move || {
        let Event::LateAnswer { entry, ack, .. } =
            receiver.recv_timeout(Duration::from_secs(5)).unwrap()
        else {
            panic!("expected final")
        };
        assert_eq!(
            entry.as_ref().unwrap().result,
            Some(json!("good")),
            "bad identity entries must not be delivered"
        );
        let Some(held::Update::Final(mapped)) = held::map_entry(*entry.unwrap(), None) else {
            panic!("expected final")
        };
        assert_eq!(mapped.outcome, Outcome::Ok);
        assert_eq!(mapped.value.unwrap().as_str(), "\"good\"");
        taking.remove("provider", "a", 0);
        ack.send(()).unwrap();
    });
    assert!(
        !custody
            .pull(&provider, "codemode:a", "provider", &options())
            .unwrap()
    );
    driver.join().unwrap();
    assert_eq!(
        acked.load(Ordering::SeqCst),
        1,
        "the cursor advances past the skipped entry"
    );
    logs.0.lock().unwrap().clone()
}
#[test]
fn foreign_scope_entry_is_skipped_and_the_page_is_acked() {
    let mut bad = entry("a", "wrong-scope");
    bad["ref"] = json!("other");
    skip_entry(bad);
}
#[test]
fn foreign_custodian_entry_is_skipped_and_the_page_is_acked() {
    let mut bad = entry("a", "wrong-custodian");
    bad["custodian"] = json!("reserved:other");
    skip_entry(bad);
}
#[test]
fn malformed_entry_does_not_poison_the_following_valid_entry() {
    let logs = skip_entry(json!({"kind":"result","result":"bad"}));
    assert!(
        logs.iter().any(|(level, _)| *level == tracing::Level::WARN),
        "{logs:?}"
    );
}

#[test]
fn progress_before_result_on_the_same_key_is_consumed_without_malformed_logging() {
    for kind in ["progress", "future_update"] {
        let mut progress = entry("a", "progress");
        progress["kind"] = json!(kind);
        progress.as_object_mut().unwrap().remove("result");
        progress["text"] = json!("Still working");
        let logs = skip_entry(progress);
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert_eq!(logs[0].0, tracing::Level::DEBUG);
    }
}

#[test]
fn another_ending_driver_cannot_fail_a_live_runs_intake() {
    let t = temp_store();
    let custody = Arc::new(Custody::new(t.store.clone()));
    let a = target(&custody, "a");
    let b = target(&custody, "b");
    let acked = Arc::new(AtomicUsize::new(0));
    let count = acked.clone();
    let provider = Provider {
        reply: Box::new(move |name, _| match name {
            "late_results" => Ok(page(vec![entry("b", "ending"), entry("a", "live")])),
            "late_results.ack" => {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(json!({}))
            }
            _ => panic!("unexpected op"),
        }),
    };
    let ending = custody.clone();
    let b_driver = thread::spawn(move || {
        let Event::LateAnswer { ack, .. } = b.recv_timeout(Duration::from_secs(5)).unwrap() else {
            panic!("expected b")
        };
        ending.end("b");
        drop(ack);
    });
    let live = custody.clone();
    let a_driver = thread::spawn(move || {
        let Event::LateAnswer { ack, entry, .. } = a.recv_timeout(Duration::from_secs(5)).unwrap()
        else {
            panic!("expected a")
        };
        assert_eq!(entry.unwrap().result, Some(json!("live")));
        live.remove("provider", "a", 0);
        ack.send(()).unwrap();
    });
    assert!(
        custody
            .pull(&provider, "codemode:a", "provider", &options())
            .is_ok(),
        "another driver's dropped ack is not a provider failure"
    );
    b_driver.join().unwrap();
    a_driver.join().unwrap();
    assert_eq!(acked.load(Ordering::SeqCst), 1);
}

#[test]
fn one_provider_reuses_one_polling_thread_for_all_held_runs() {
    let t = temp_store();
    let custody = Arc::new(Custody::new(t.store.clone()));
    let a = target(&custody, "a");
    let b = target(&custody, "b");
    let threads = Arc::new(Mutex::new(BTreeSet::new()));
    let seen = threads.clone();
    let reads = Arc::new(AtomicUsize::new(0));
    let polls = reads.clone();
    let (ack, done) = mpsc::channel();
    let provider = Arc::new(Provider {
        reply: Box::new(move |name, _| {
            seen.lock()
                .unwrap()
                .insert(format!("{:?}", thread::current().id()));
            match name {
                "late_results" => {
                    let count = polls.fetch_add(1, Ordering::SeqCst);
                    Ok(if count < 2 {
                        page(vec![])
                    } else {
                        page(vec![entry("a", "a"), entry("b", "b")])
                    })
                }
                "late_results.ack" => {
                    ack.send(()).unwrap();
                    Ok(json!({}))
                }
                _ => panic!("unexpected op"),
            }
        }),
    });
    let mut drivers = Vec::new();
    for (run, receiver) in [("a", a), ("b", b)] {
        let custody = custody.clone();
        drivers.push(thread::spawn(move || {
            loop {
                if let Event::LateAnswer { ack, .. } =
                    receiver.recv_timeout(Duration::from_secs(5)).unwrap()
                {
                    custody.remove("provider", run, 0);
                    ack.send(()).unwrap();
                    break;
                }
            }
        }));
    }
    custody.ensure_worker("provider", provider.clone()).unwrap();
    custody.ensure_worker("provider", provider).unwrap();
    done.recv_timeout(Duration::from_secs(5)).unwrap();
    for driver in drivers {
        driver.join().unwrap();
    }
    custody.shutdown();
    assert_eq!(reads.load(Ordering::SeqCst), 3);
    assert_eq!(
        threads.lock().unwrap().len(),
        1,
        "the same worker performs every poll and ack for both runs"
    );
}

#[test]
fn an_awake_provider_worker_with_no_held_targets_makes_zero_requests() {
    let t = temp_store();
    let custody = Arc::new(Custody::new(t.store.clone()));
    let _receiver = target(&custody, "a");
    custody.mark_held("provider", "a", 0, false);
    let (idle, idled) = mpsc::channel();
    custody.on_idle(Arc::new(move || {
        let _ = idle.send(());
    }));
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    let provider = Arc::new(Provider {
        reply: Box::new(move |name, _| {
            count.fetch_add(1, Ordering::SeqCst);
            assert_eq!(name, "late_results");
            Ok(page(vec![]))
        }),
    });
    custody.ensure_worker("provider", provider).unwrap();
    // The worker has looked for a held target, found none, and is going to
    // sleep: any request it was going to make has been made by now.
    idled
        .recv_timeout(Duration::from_secs(5))
        .expect("the intake worker did not go idle");
    custody.shutdown();
    assert_eq!(
        reads.load(Ordering::SeqCst),
        0,
        "awake is not permission to poll without a held target"
    );
}

#[test]
fn a_panic_of_an_intake_worker_is_reported_and_its_end_is_not() {
    for broken in [true, false] {
        let t = temp_store();
        let custody = Arc::new(Custody::new(t.store.clone()));
        let _receiver = target(&custody, "a");
        let (told, reports) = mpsc::channel();
        custody.on_panic(Arc::new(move |why: &str| {
            told.send(why.to_owned()).unwrap();
        }));
        let (asked, asking) = mpsc::channel();
        let provider = Arc::new(Provider {
            reply: Box::new(move |_, _| {
                let _ = asked.send(());
                assert!(!broken, "the page can't be read");
                Ok(page(vec![]))
            }),
        });
        custody.ensure_worker("provider", provider).unwrap();
        let timeout = Duration::from_secs(30);
        asking.recv_timeout(timeout).unwrap();
        if broken {
            let why = reports.recv_timeout(timeout).unwrap();
            assert!(why.contains("codemode:late:provider"), "{why}");
            assert!(why.contains("the page can't be read"), "{why}");
        }
        custody.shutdown();
        assert!(reports.try_recv().is_err());
    }
}

mod restore {
    use super::*;
    use crate::codemode::retention;
    use crate::codemode::store::tests::{TempStore, completed, new_run, prepare_restore};

    #[derive(Default)]
    struct Feed {
        pulls: Mutex<VecDeque<(Value, std::result::Result<Value, WireError>)>>,
        acks: Mutex<Vec<Value>>,
    }

    impl Feed {
        fn transport(self: &Arc<Self>) -> Provider {
            let feed = self.clone();
            Provider {
                reply: Box::new(move |name, args| match name {
                    "late_results" => {
                        let (since, reply) = feed.pulls.lock().unwrap().pop_front().unwrap();
                        assert_eq!(args["since"], since);
                        reply
                    }
                    "late_results.ack" => {
                        feed.acks.lock().unwrap().push(args["through"].clone());
                        Ok(json!({}))
                    }
                    _ => panic!("unexpected provider operation {name}"),
                }),
            }
        }

        fn reply(&self, since: Value, result: std::result::Result<Value, WireError>) {
            self.pulls.lock().unwrap().push_back((since, result));
        }
    }

    fn cursor(incarnation: &str, seq: u64) -> Value {
        json!({"provider_incarnation":incarnation,"seq":seq})
    }

    fn page(entries: Vec<Value>, cursor: Value, more: bool) -> Value {
        json!({"entries":entries,"cursor":cursor,"more":more})
    }

    fn store_call(store: &Store, run: &str, ended: bool) {
        store
            .write(|tx| {
                assert!(store::insert_run(tx, &new_run(run), None)?);
                assert!(store::start_call(
                    tx,
                    run,
                    0,
                    "read",
                    0,
                    100,
                    Some("provider")
                )?);
                if ended {
                    assert!(store::commit_terminal(tx, run, &completed(), 100)?);
                }
                Ok(())
            })
            .unwrap();
    }

    fn pull(custody: &Custody, provider: &Provider, run: &str) -> bool {
        custody
            .pull(provider, &format!("codemode:{run}"), "provider", &options())
            .unwrap()
    }

    fn settle(
        custody: &Arc<Custody>,
        provider: &Provider,
        run: &str,
        receiver: mpsc::Receiver<Event>,
    ) {
        let driver = {
            let custody = custody.clone();
            let run = run.to_owned();
            thread::spawn(move || {
                loop {
                    match receiver.recv_timeout(Duration::from_secs(5)).unwrap() {
                        Event::CustodyChanged => continue,
                        Event::LateAnswer { entry, ack, .. } => {
                            assert_eq!(entry.unwrap().result, Some(json!(run)));
                            custody.remove("provider", &run, 0);
                            ack.send(()).unwrap();
                            break;
                        }
                        _ => panic!("expected a late answer"),
                    }
                }
            })
        };
        assert!(!pull(custody, provider, run));
        driver.join().unwrap();
        assert!(custody.is_idle(run), "intake must release the run's route");
        custody.end(run);
    }

    #[test]
    fn unsafe_prefix_survives_empty_pages_idle_time_and_basal_restart_until_provider_reset() {
        let TempStore { store, dir } = temp_store();
        store_call(&store, "copied", true);
        prepare_restore(&store, dir.path());
        drop(store);
        let open = || {
            Arc::new(
                Store::open_serving(dir.path().join("core.db"), crate::Durability::throwaway())
                    .unwrap(),
            )
        };
        let feed = Arc::new(Feed::default());
        let provider = feed.transport();
        let i1 = |seq| cursor("i1", seq);
        let old_page = page(vec![entry("copied", "old")], i1(1), true);

        let store = open();
        let custody = Arc::new(Custody::new(store.clone()));
        store_call(&store, "first", false);
        let first = target(&custody, "first");
        feed.reply(Value::Null, Ok(old_page.clone()));
        assert!(pull(&custody, &provider, "first"));
        assert!(custody.is_idle("first"));
        feed.reply(i1(1), Ok(page(vec![], i1(1), false)));
        assert!(!pull(&custody, &provider, "first"));
        feed.reply(i1(1), Ok(page(vec![entry("first", "first")], i1(2), false)));
        settle(&custody, &provider, "first", first);
        assert!(!pull(&custody, &provider, "first"));

        store_call(&store, "second", false);
        let second = target(&custody, "second");
        feed.reply(
            i1(2),
            Ok(page(vec![entry("second", "second")], i1(3), false)),
        );
        settle(&custody, &provider, "second", second);
        assert!(feed.acks.lock().unwrap().is_empty());
        drop(custody);
        drop(store);

        let store = open();
        let custody = Arc::new(Custody::new(store.clone()));
        store_call(&store, "after-reopen", false);
        let after_reopen = target(&custody, "after-reopen");
        feed.reply(Value::Null, Ok(old_page));
        assert!(pull(&custody, &provider, "after-reopen"));
        feed.reply(
            i1(1),
            Ok(page(vec![entry("second", "second")], i1(3), true)),
        );
        assert!(pull(&custody, &provider, "after-reopen"));
        feed.reply(
            i1(3),
            Ok(page(
                vec![entry("after-reopen", "after-reopen")],
                i1(4),
                false,
            )),
        );
        settle(&custody, &provider, "after-reopen", after_reopen);
        assert!(feed.acks.lock().unwrap().is_empty());

        store_call(&store, "new-incarnation", false);
        let new_incarnation = target(&custody, "new-incarnation");
        feed.reply(
            i1(4),
            Err(WireError::Refused {
                code: CURSOR_INCARNATION_CHANGED.into(),
                message: "provider restarted".into(),
            }),
        );
        assert!(pull(&custody, &provider, "new-incarnation"));
        let fresh = cursor("i2", 1);
        feed.reply(
            Value::Null,
            Ok(page(
                vec![entry("new-incarnation", "new-incarnation")],
                fresh.clone(),
                false,
            )),
        );
        settle(&custody, &provider, "new-incarnation", new_incarnation);
        assert_eq!(*feed.acks.lock().unwrap(), [fresh]);
    }

    #[test]
    fn pruned_and_unreadable_entries_block_ack_without_blocking_live_delivery() {
        for unreadable in [false, true] {
            let t = temp_store();
            prepare_restore(&t.store, t.dir.path());
            let bad = if unreadable {
                json!({"kind":"progress", "custodian":"reserved:basal", "call_key":{}})
            } else {
                store_call(&t.store, "pruned", true);
                assert_eq!(
                    retention::sweep(&t.store, 101 + retention::RETENTION_MS).unwrap(),
                    ["pruned"]
                );
                entry("pruned", "expired")
            };
            store_call(&t.store, "live", false);
            let custody = Arc::new(Custody::new(t.store.clone()));
            let live = target(&custody, "live");
            let feed = Arc::new(Feed::default());
            feed.reply(
                Value::Null,
                Ok(page(
                    vec![bad, entry("live", "live")],
                    cursor("i1", 2),
                    false,
                )),
            );
            settle(&custody, &feed.transport(), "live", live);
            assert!(
                feed.acks.lock().unwrap().is_empty(),
                "unreadable: {unreadable}"
            );
        }
    }

    #[test]
    fn a_held_store_acks_a_fully_matched_page_and_an_unmarked_store_still_acks_unmatched_entries() {
        for held in [true, false] {
            let t = temp_store();
            if held {
                prepare_restore(&t.store, t.dir.path());
                store_call(&t.store, "no-live-target", true);
            }
            store_call(&t.store, "live", false);
            let custody = Arc::new(Custody::new(t.store.clone()));
            let live = target(&custody, "live");
            let feed = Arc::new(Feed::default());
            let head = cursor("i1", 2);
            feed.reply(
                Value::Null,
                Ok(page(
                    vec![entry("no-live-target", "recorded"), entry("live", "live")],
                    head.clone(),
                    false,
                )),
            );
            settle(&custody, &feed.transport(), "live", live);
            assert_eq!(*feed.acks.lock().unwrap(), [head], "held: {held}");
        }
    }
}
