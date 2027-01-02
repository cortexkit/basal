
use super::*;
use crate::UnknownReason;
use subc_protocol::{Flags, Frame, FrameType, Priority};

#[test]
fn only_a_disabled_module_the_daemon_does_not_expect_back_is_turned_off() {
    let refusal = |code: &str, detail: Option<Value>| {
        let body = subc_protocol::ErrorBody::new(code, "module_id 'plexus' is not active");
        module_off_refusal(&match detail {
            Some(detail) => body.with_detail(detail),
            None => body,
        })
    };
    // The shape the daemon sends for a module the operator disabled.
    assert!(refusal(
        "target_unavailable",
        Some(json!({"state":"disabled","expected_back":false}))
    ));
    // Stopped for an update: same state, but the daemon expects it back.
    assert!(!refusal(
        "target_unavailable",
        Some(
            json!({"state":"disabled","expected_back":true,"reason":"updating","until_ms":1_800_000_600_000_u64})
        )
    ));
    // A restore stops callers from waiting, not from keeping their packages.
    assert!(!refusal(
        "target_unavailable",
        Some(json!({"reason":"restoring","state":"disabled","expected_back":false}))
    ));
    // A daemon that could not read its recovery verdict omits it.
    assert!(!refusal(
        "target_unavailable",
        Some(json!({"state":"disabled"}))
    ));
    assert!(!refusal("target_unavailable", None));
    // A crashed module that will not restart is broken, not turned off.
    assert!(!refusal(
        "target_unavailable",
        Some(json!({"state":"failed","expected_back":false}))
    ));
    // A live module without the requested role is not turned off either.
    assert!(!refusal(
        "target_unavailable",
        Some(json!({"reason":"role_not_provided","expected_back":false}))
    ));
    assert!(!refusal(
        "unknown_module",
        Some(json!({"state":"disabled","expected_back":false}))
    ));
    assert!(!refusal(
        "target_unavailable",
        Some(json!({"state":"disabled","expected_back":"false"}))
    ));
}
#[test]
fn observed_catalog_generation_wakes_once_per_change() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let changes = CatalogChanges::default();
    let wakes = Arc::new(AtomicUsize::new(0));
    let count = wakes.clone();
    changes.subscribe(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
    }));
    changes.observe(json!(1));
    changes.observe(json!(1));
    changes.observe(json!(2));
    assert_eq!(wakes.load(Ordering::SeqCst), 2);
}

#[test]
fn observed_catalog_generation_wakes_both_subscribers() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let changes = CatalogChanges::default();
    let wakes = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    for count in &wakes {
        let count = count.clone();
        changes.subscribe(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        }));
    }
    changes.observe(json!(1));
    changes.observe(json!(1));
    for count in &wakes {
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}

fn registered() -> crate::flow_scope::RegisteredScope {
    crate::flow_scope::RegisteredScope {
        selector: crate::flow_scope::FlowScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            scope_ref: "flow:stale".into(),
            epoch: 1,
        },
        targets: ["broca".into()].into_iter().collect(),
    }
}
#[test]
fn opening_a_route_does_not_hold_the_control_table_lock() {
    let (entered, received) = std::sync::mpsc::sync_channel(1);
    let (release, paused) = tokio::sync::oneshot::channel();
    with_paused_open(Some((entered, paused)), |transport, _, _, _| {
        transport.configure_flow("a", Some(registered()));
        let opening = transport.clone();
        let thread = std::thread::spawn(move || {
            opening.scoped_handle(
                "a",
                &RouteTarget::ManagementSurface {
                    module_id: "broca".into(),
                },
                "echo",
            )
        });
        received.recv_timeout(Duration::from_secs(10)).unwrap();
        // The daemon has not replied yet; control pushes must still be able
        // to acquire the table. Release and join before reporting failure.
        let unlocked = transport.routes.try_lock().is_ok();
        release.send(()).unwrap();
        thread.join().unwrap().unwrap();
        assert!(
            unlocked,
            "route open held the control table while awaiting the daemon"
        );
    });
}
#[test]
fn stale_handle_does_not_leave_a_scope_tombstone() {
    with_scoped_transport(|transport, _, _, _| {
        let scope = registered();
        transport.configure_flow("a", Some(scope.clone()));
        let target = RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        };
        let handle = transport
            .scoped_handle("a", &target, "echo")
            .unwrap()
            .unwrap();
        transport
            .handle
            .block_on(
                transport
                    .consumer()
                    .unwrap()
                    .close_handle(&handle, Default::default()),
            )
            .unwrap();
        assert!(matches!(
            transport.management_for_flow("a", "broca", "echo", json!({})),
            Err(WireError::NeverSent(_))
        ));
        // A reconnect and the same core selector must not preserve a local stale handle.
        transport.routes.lock().unwrap().connection_restored();
        transport.configure_flow("a", Some(scope));
        assert_eq!(
            transport
                .management_for_flow("a", "broca", "echo", json!({"n":1}))
                .unwrap(),
            json!({"n":1})
        );
    });
}
#[test]
fn stale_handle_mapping_keeps_the_client_handle_detail() {
    with_scoped_transport(|transport, _, _, _| {
        transport.configure_flow("a", Some(registered()));
        let handle = transport
            .scoped_handle(
                "a",
                &RouteTarget::ManagementSurface {
                    module_id: "broca".into(),
                },
                "echo",
            )
            .unwrap()
            .unwrap();
        assert!(
            matches!(map_error(CallError::StaleRouteHandle(handle)), WireError::NeverSent(detail) if detail.contains(&format!("{handle:?}")))
        );
    });
}
#[test]
fn malformed_management_errors_are_unreadable_not_connection_loss() {
    for bytes in [
        br#"{"error":{}}"#.as_slice(),
        br#"{"error":{"code":"resource_busy","message":"busy"}}"#.as_slice(),
    ] {
        assert_eq!(
            decode_response(bytes, true).unwrap_err().unknown_reason(),
            Some(UnknownReason::ReplyUnreadable)
        );
    }
}

fn with_scoped_transport(
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_paused_open(None, test);
}

fn with_paused_open(
    pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_paused_open_timeout(pause, Duration::from_secs(10), test);
}

/// How long the fixture daemon holds a `slow_echo` reply. A test that
/// passes a shorter `call_timeout` to `with_paused_open_timeout` gets the
/// reply only if the call's own `reply_timeout` replaces that timeout.
const SLOW_ECHO_DELAY: Duration = Duration::from_millis(500);

/// `with_paused_open` with `call_timeout` as the consumer's default
/// per-call timeout instead of 10 s.
fn with_paused_open_timeout(
    pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    call_timeout: Duration,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_request_observer(pause, call_timeout, |_, _| {}, test);
}

fn with_request_observer(
    pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    call_timeout: Duration,
    observe: impl Fn(u16, &[u8]) + Send + 'static,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_reply_override(pause, call_timeout, observe, |_| None, test);
}

pub(crate) fn with_secret_use_reply(
    ty: subc_protocol::FrameType,
    bytes: &'static [u8],
    test: impl FnOnce(Arc<SubcTransport>),
) {
    with_reply_override(
        None,
        Duration::from_secs(10),
        |_, _| {},
        move |body| (body["method"] == "secret.use").then(|| (ty, bytes.to_vec())),
        |transport, opens, calls, _| {
            test(transport);
            assert_eq!(opens.lock().unwrap()[0]["target"]["module_id"], "claustrum");
            let calls = calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(_, body)| body["method"] == "secret.use")
                    .count(),
                1,
                "{calls:?}"
            );
        },
    );
}

/// `answer` can give a request's reply. An empty one means that the module
/// never answers.
pub(super) fn with_reply_override(
    pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    call_timeout: Duration,
    observe: impl Fn(u16, &[u8]) + Send + 'static,
    answer: impl Fn(&Value) -> Option<(subc_protocol::FrameType, Vec<u8>)> + Send + 'static,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_reply_frames(
        pause,
        call_timeout,
        observe,
        move |body| {
            answer(body).map(|(ty, bytes)| {
                if bytes.is_empty() {
                    Vec::new()
                } else {
                    vec![(ty, bytes)]
                }
            })
        },
        test,
    );
}

/// Reply to one request with zero or more frames on its correlation id.
pub(crate) fn with_reply_frames(
    pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    call_timeout: Duration,
    observe: impl Fn(u16, &[u8]) + Send + 'static,
    answer: impl Fn(&Value) -> Option<Vec<(FrameType, Vec<u8>)>> + Send + 'static,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    with_scripted_daemon(
        pause,
        call_timeout,
        observe,
        move |frame, body| {
            if frame.header.ty != FrameType::Request {
                return None;
            }
            answer(body).map(|frames| {
                frames
                    .into_iter()
                    .map(|(ty, bytes)| reply_frame(frame, ty, bytes))
                    .collect()
            })
        },
        test,
    );
}

fn reply_frame(request: &Frame, ty: FrameType, bytes: Vec<u8>) -> Frame {
    Frame::build(
        ty,
        Flags::new(false, Priority::Passive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        bytes,
    )
    .unwrap()
}

fn with_scripted_daemon(
    mut pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    call_timeout: Duration,
    observe: impl Fn(u16, &[u8]) + Send + 'static,
    mut script: impl FnMut(&Frame, &Value) -> Option<Vec<Frame>> + Send + 'static,
    test: impl FnOnce(
        Arc<SubcTransport>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Vec<(u16, Value)>>>,
        std::sync::mpsc::Receiver<()>,
    ),
) {
    use std::sync::atomic::{AtomicU64, Ordering};
    use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
    use subc_transport::{authenticate_server, read_frame, write_frame};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "basal-scoped-wire-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("subc-connection.json");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind(("127.0.0.1", 0)))
        .unwrap();
    let address = listener.local_addr().unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: address.port(),
        }],
        key: vec![7; 32],
        daemon_id: [9; 16],
        pid: std::process::id(),
        daemon_ver: "0.44.5".into(),
    };
    write_atomic(&file, &info).unwrap();
    let opens = Arc::new(Mutex::new(Vec::<Value>::new()));
    let records = opens.clone();
    let calls = Arc::new(Mutex::new(Vec::<(u16, Value)>::new()));
    let recorded_calls = calls.clone();
    let scope_closed = Arc::new(tokio::sync::Notify::new());
    let close_applied = scope_closed.clone();
    let daemon = runtime.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                &info.key,
                &info.daemon_id,
                "0.44.5",
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            while let Some(frame) = read_frame(&mut stream).await.unwrap() {
                let body = if frame.header.ty == FrameType::Request {
                    observe(frame.header.channel, &frame.body);
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    recorded_calls.lock().unwrap().push((frame.header.channel, body.clone()));
                    body
                } else {
                    Value::Null
                };
                if let Some(replies) = script(&frame, &body) {
                    for reply in replies {
                        write_frame(&mut stream, &reply).await.unwrap();
                    }
                    continue;
                }
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                if body["method"] == "cut_scope" {
                    let push=Frame::build(FrameType::Push,Flags::new(false,Priority::Passive,false),0,0,0,
                        serde_json::to_vec(&json!({"op":"route.closed","channels":[frame.header.channel],"reason":"scope_ended"})).unwrap()).unwrap();
                    write_frame(&mut stream,&push).await.unwrap();
                    scope_closed.notified().await;
                    break;
                }
                let end_scope = body["method"] == "end_scope";
                if body["name"] == "changed_after_send" {
                    // The provider received the request and answers with an
                    // Error frame whose code is scope_changed.
                    let error = Frame::build(
                        FrameType::Error,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({"code":"scope_changed","message":"changed"}))
                            .unwrap(),
                    )
                    .unwrap();
                    write_frame(&mut stream, &error).await.unwrap();
                    continue;
                }
                if body["op"] == "route.open" && let Some((entered, release)) = pause.take() {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                if body["op"] == "route.open"
                    && let Some(code) = body["target"]["module_id"].as_str().and_then(|id| id.strip_prefix("refuse-"))
                {
                    records.lock().unwrap().push(body.clone());
                    let error = Frame::build(
                        FrameType::Error,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({"code":code,"message":"opaque route refusal"})).unwrap(),
                    ).unwrap();
                    write_frame(&mut stream, &error).await.unwrap();
                    continue;
                }
                let reply = if body["op"] == "route.open" {
                    let mut records = records.lock().unwrap();
                    records.push(body);
                    json!({"op":"route.open","route_channel":10+records.len(),"route_epoch":1})
                } else if body["method"] == "grants.would_ask" {
                    json!({"result":{"items":[{"grant":body["params"]["items"][0]["grant"],"verdict":"yes","reason":"allowed"}]}})
                } else if body["method"] == "refuse" {
                    json!({"error":{"code":"scope_ended","message":"ended"}})
                } else if body["op"] == "file.read_exact" {
                    // AFT answers the flat read with a bare object, unwrapped.
                    json!({"path":body["path"]})
                } else if body["name"] == "display.write" {
                    json!({"result":"stored"})
                } else if body["name"] == "echo" || body["name"] == "slow_echo" {
                    if body["name"] == "slow_echo" { tokio::time::sleep(SLOW_ECHO_DELAY).await; }
                    body["arguments"].clone()
                } else {
                    json!({"result":body["params"]})
                };
                let response = Frame::build(
                    FrameType::Response,
                    Flags::new(false, Priority::Passive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &response).await.unwrap();
                if end_scope {
                    let push = Frame::build(
                        FrameType::Push,
                        Flags::new(false, Priority::Passive, false),
                        0,
                        0,
                        0,
                        serde_json::to_vec(
                            &json!({"op":"route.closed","channels":[11],"reason":"scope_expired"}),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                    write_frame(&mut stream, &push).await.unwrap();
                }
            }
        });
    let (closed, close_seen) = std::sync::mpsc::sync_channel(1);
    let transport = SubcTransport::connect_with_file(
        call_timeout,
        Some(&file),
        Some(Arc::new(move || {
            closed.send(()).unwrap();
            close_applied.notify_one();
        })),
    )
    .unwrap();
    test(transport.clone(), opens, calls, close_seen);
    daemon.abort();
    drop(transport);
    drop(runtime);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn display_write_uses_basal_unscoped_tool_provider_route() {
    with_scoped_transport(|transport, opens, calls, _| {
        let args = json!({"call_key":"synthetic-call"});
        assert_eq!(
            transport.display_write("chat-views", args.clone()).unwrap(),
            json!({"result":"stored"})
        );
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 1);
        assert_eq!(
            opens[0]["target"],
            json!({"kind":"tool_provider","module_id":"chat-views"})
        );
        assert!(opens[0]["scope"].is_null());
        assert_eq!(
            opens[0]["identity"],
            serde_json::to_value(&transport.identity).unwrap()
        );
        let calls = calls.lock().unwrap();
        let writes: Vec<_> = calls
            .iter()
            .filter(|(_, body)| body["name"] == "display.write")
            .collect();
        assert_eq!(
            writes,
            vec![&(11, json!({"name":"display.write","arguments":args}))]
        );
    });
}

#[test]
fn flow_file_reads_open_aft_on_the_exact_invoking_scope() {
    with_scoped_transport(|transport, opens, calls, _| {
        let selector = subc_protocol::scope::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            "flow-read/call",
            Some(1),
        );
        let identity = BindIdentity::new("agent", "session");
        for path in ["flow.js", "flow.json"] {
            assert_eq!(
                transport
                    .flow_read_exact(&selector, &identity, path)
                    .unwrap(),
                json!({"path":path})
            );
        }
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 2);
        for open in opens.iter() {
            assert_eq!(
                open["target"],
                json!({"kind":"tool_provider","module_id":"aft"})
            );
            assert_eq!(open["scope"], serde_json::to_value(&selector).unwrap());
            assert_eq!(open["identity"], serde_json::to_value(&identity).unwrap());
        }
        let calls = calls.lock().unwrap();
        let reads: Vec<_> = calls
            .iter()
            .filter(|(_, body)| body["op"] == "file.read_exact")
            .collect();
        assert_eq!(reads.len(), 2);
        assert_eq!(reads[0].0, 11);
        assert_eq!(reads[1].0, 12);
    });
}

#[test]
fn flow_file_reads_share_a_route_until_the_last_reply() {
    let timeout = Duration::from_secs(10);
    let (first_seen, first_sent) = std::sync::mpsc::channel();
    let (mut first, mut second) = (None, None);
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    with_scripted_daemon(
        None,
        timeout,
        |_, _| {},
        move |frame, body| {
            if frame.header.ty == FrameType::Goodbye {
                recorded
                    .lock()
                    .unwrap()
                    .push(("goodbye", frame.header.channel));
            }
            match (body["op"].as_str(), body["path"].as_str()) {
                (Some("file.read_exact"), Some("flow.js")) => {
                    first = Some(reply_frame(
                        frame,
                        FrameType::Response,
                        br#"{"path":"flow.js"}"#.to_vec(),
                    ));
                    first_seen.send(()).unwrap();
                    Some(vec![])
                }
                (Some("file.read_exact"), Some("flow.json")) => {
                    second = Some(reply_frame(
                        frame,
                        FrameType::Response,
                        br#"{"path":"flow.json"}"#.to_vec(),
                    ));
                    Some(vec![first.take().unwrap()])
                }
                (Some("catalog.list"), _) => {
                    // The control request follows all previously queued goodbyes.
                    recorded.lock().unwrap().push(("barrier", 0));
                    let reply = reply_frame(
                        frame,
                        FrameType::Response,
                        br#"{"op":"catalog.list","generation":1,"modules":[],"subc_ops":[]}"#
                            .to_vec(),
                    );
                    Some(second.take().into_iter().chain([reply]).collect())
                }
                _ => None,
            }
        },
        |transport, opens, calls, _| {
            let selector = ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "head/parallel",
                Some(1),
            );
            let identity = BindIdentity::new("runner", "head-session");
            let barrier = || {
                transport
                    .handle
                    .block_on(transport.consumer().unwrap().catalog_list())
                    .unwrap();
            };
            std::thread::scope(|threads| {
                let first =
                    threads.spawn(|| transport.flow_read_exact(&selector, &identity, "flow.js"));
                first_sent.recv_timeout(timeout).unwrap();
                let second =
                    threads.spawn(|| transport.flow_read_exact(&selector, &identity, "flow.json"));
                assert_eq!(first.join().unwrap().unwrap(), json!({"path":"flow.js"}));
                barrier();
                assert_eq!(second.join().unwrap().unwrap(), json!({"path":"flow.json"}));
            });
            barrier();
            assert_eq!(opens.lock().unwrap().len(), 1);
            let read_channels: Vec<_> = calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["op"] == "file.read_exact")
                .map(|(channel, _)| *channel)
                .collect();
            assert_eq!(read_channels, [11, 11]);
            assert_eq!(
                *events.lock().unwrap(),
                [("barrier", 0), ("goodbye", 11), ("barrier", 0)]
            );
        },
    );
}

#[test]
fn flow_file_reads_reopen_after_goodbye_with_at_most_two_retries() {
    for closes in [1, 3] {
        let mut remaining = closes;
        with_scripted_daemon(
            None,
            Duration::from_secs(10),
            |_, _| {},
            move |frame, body| {
                if body["op"] != "file.read_exact" || remaining == 0 {
                    return None;
                }
                remaining -= 1;
                Some(vec![
                    Frame::build(
                        FrameType::Goodbye,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        0,
                        Vec::new(),
                    )
                    .unwrap(),
                ])
            },
            |transport, opens, calls, _| {
                let scope = ScopeSelector::new(
                    subc_protocol::Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    "head/reopen",
                    Some(1),
                );
                let identity = BindIdentity::new("runner", "head-session");
                let result = transport.flow_read_exact(&scope, &identity, "flow.js");
                let channels: &[u16] = if closes == 1 {
                    assert_eq!(result.unwrap(), json!({"path":"flow.js"}));
                    &[11, 12]
                } else {
                    assert!(matches!(result, Err(WireError::Unknown(_))), "{result:?}");
                    &[11, 12, 13]
                };
                let reads: Vec<_> = calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, body)| body["op"] == "file.read_exact")
                    .cloned()
                    .collect();
                let expected: Vec<_> = channels
                    .iter()
                    .map(|&channel| (channel, json!({"op":"file.read_exact","path":"flow.js"})))
                    .collect();
                assert_eq!(reads, expected);
                let opens = opens.lock().unwrap();
                assert_eq!(opens.len(), channels.len());
                assert!(opens.windows(2).all(|pair| pair[0] == pair[1]));
            },
        );
    }
}

#[test]
fn flow_file_reads_do_not_repeat_a_provider_refusal() {
    with_reply_override(
        None,
        Duration::from_secs(10),
        |_, _| {},
        |body| {
            (body["op"] == "file.read_exact").then(|| {
                (
                    FrameType::Error,
                    br#"{"code":"path_outside_root","message":"outside the project"}"#.to_vec(),
                )
            })
        },
        |transport, opens, calls, _| {
            let scope = ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "head/refusal",
                Some(1),
            );
            let identity = BindIdentity::new("runner", "head-session");
            let error = transport
                .flow_read_exact(&scope, &identity, "flow.js")
                .unwrap_err();
            assert_eq!(error.refusal_code(), Some("path_outside_root"));
            assert_eq!(opens.lock().unwrap().len(), 1);
            assert_eq!(
                calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, body)| body["op"] == "file.read_exact")
                    .count(),
                1
            );
        },
    );
}

#[test]
fn flow_file_reads_pin_head_scope_request_bytes() {
    use sha2::{Digest, Sha256};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeSelector, ScopeStamp};

    let frames = Arc::new(Mutex::new(Vec::new()));
    let captured = frames.clone();
    with_request_observer(
        None,
        Duration::from_secs(10),
        move |channel, body| captured.lock().unwrap().push((channel, body.to_vec())),
        |transport, _, _, _| {
            let stamp = ScopeStamp::new(
                subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "head/fixture",
                37,
                ScopeKind::Head,
            )
            .with_attributes(ScopeAttributes::new().with_agent_id(Some("fixture-agent".into())))
            .with_owner_authorized(true);
            let scope = ScopeSelector::new(stamp.owner, stamp.scope_ref, Some(stamp.scope_epoch));
            // A head's install reads carry the head's own bind identity;
            // Thalamus-hosted heads bind as `runner`.
            let identity = BindIdentity::new("runner", "fixture-session");
            assert_eq!(
                transport
                    .flow_read_exact(&scope, &identity, "flows/sample.js")
                    .unwrap(),
                json!({"path":"flows/sample.js"})
            );

            let frames = frames.lock().unwrap();
            let body_for = |channel, op| {
                let mut matches = frames.iter().filter(|(ch, body)| {
                    *ch == channel && serde_json::from_slice::<Value>(body).unwrap()["op"] == op
                });
                let body = &matches.next().expect("request not captured").1;
                assert!(matches.next().is_none(), "duplicate {op} request");
                std::str::from_utf8(body).unwrap()
            };
            let open = body_for(0, "route.open");
            let request = body_for(11, "file.read_exact");
            let sample = format!("{{\n  \"route_open\": {open},\n  \"request\": {request}\n}}\n");
            let sums = format!("{:x}  request.json\n", Sha256::digest(sample.as_bytes()));
            let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/flow-head-read-v1");
            let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some_and(|v| v == "1");
            for (name, bytes) in [("request.json", sample), ("SHA256SUMS", sums)] {
                let path = dir.join(name);
                if write {
                    std::fs::write(&path, &bytes).unwrap();
                }
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    bytes.as_bytes(),
                    "{}",
                    path.display()
                );
            }
        },
    );
}

#[test]
fn role_on_run_scope_binds_the_run_scope_with_no_call_key_and_closes_it() {
    with_scoped_transport(|transport, opens, calls, _| {
        let identity = BindIdentity::new("runner", "basal:codemode:run-1");
        let scope = subc_protocol::scope::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            "run-1",
            Some(19),
        );
        assert_eq!(
            transport
                .role_on_run_scope(&scope, &identity, "aft", "echo", json!({"n":1}))
                .unwrap(),
            json!({"n":1})
        );
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 1);
        assert_eq!(opens[0]["scope"], serde_json::to_value(&scope).unwrap());
        assert_eq!(
            opens[0]["identity"],
            serde_json::to_value(&identity).unwrap()
        );
        let calls = calls.lock().unwrap();
        let sent = calls
            .iter()
            .find(|(_, body)| body["name"] == "echo")
            .unwrap();
        assert_eq!(sent.0, 11, "sent on the route opened under the run scope");
        assert!(sent.1.get("call_key").is_none(), "{}", sent.1);
    });
}

#[test]
fn management_on_run_scope_uses_the_run_selector_and_management_surface() {
    let observe = |channel, body: &[u8]| {
        if channel != 0 {
            let expected = include_bytes!(
                "../../../test-vectors/ability-access-v1/list.codemode.request.json"
            );
            assert_eq!(body, expected.strip_suffix(b"\n").unwrap());
        }
    };
    let timeout = Duration::from_secs(10);
    with_request_observer(None, timeout, observe, |transport, opens, calls, _| {
        let identity = crate::run_scope::catalog_read_identity("run-1");
        let scope = subc_protocol::scope::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            "run-1",
            Some(19),
        );
        let params = json!({"agent_id":"agent"});
        // Repeat the request to check that the first read released its
        // route rather than leaving a cached handle for the same scope.
        for _ in 0..2 {
            assert_eq!(
                transport
                    .management_on_run_scope(
                        &scope,
                        &identity,
                        "cerebellum",
                        "ability_access.list",
                        params.clone(),
                    )
                    .unwrap(),
                params
            );
        }
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 2);
        for open in opens.iter() {
            assert_eq!(open["scope"], serde_json::to_value(&scope).unwrap());
            assert_eq!(open["identity"], serde_json::to_value(&identity).unwrap());
            assert_eq!(
                open["target"],
                serde_json::to_value(RouteTarget::ManagementSurface {
                    module_id: "cerebellum".into(),
                })
                .unwrap()
            );
        }
        let calls = calls.lock().unwrap();
        for channel in [11, 12] {
            let on_route: Vec<_> = calls.iter().filter(|(ch, _)| *ch == channel).collect();
            assert_eq!(on_route.len(), 1);
            assert_eq!(
                on_route[0].1,
                json!({"method":"ability_access.list", "params":params})
            );
        }
    });
}

#[test]
fn grant_polling_never_uses_an_unscoped_route() {
    with_scoped_transport(|transport, opens, calls, _| {
        // A copy from the Catalog has its install id in the key, so the
        // ordinary key of the same flow and version finds no route.
        let route = crate::flow_scope::catalog_flow_route_key("flow-a", 1, "install-a");
        assert!(
            transport
                .grant_would_ask("flow-a", &route, Some("owner"), "mock", "g1.ref")
                .is_err()
        );
        assert!(opens.lock().unwrap().is_empty());
        let mut scope = registered();
        scope.targets.insert("mock".into());
        transport.configure_flow(&route, Some(scope));
        assert!(
            transport
                .grant_would_ask("flow-a", &route, Some("owner"), "mock", "g1.ref")
                .unwrap()
        );
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 1);
        assert!(opens[0].get("scope").is_some());
        let calls = calls.lock().unwrap();
        let poll = calls
            .iter()
            .find(|(_, body)| body["method"] == "grants.would_ask")
            .unwrap();
        assert_eq!(poll.0, 11);
        assert_eq!(
            poll.1["params"],
            json!({"agent_id":"owner","flow_id":"flow-a","items":[{"grant":"g1.ref"}]})
        );
    });
}

#[test]
fn grant_reply_must_name_the_requested_reference_and_known_verdict() {
    assert!(
        grant_verdict(
            &json!({"items":[{"grant":"g","verdict":"yes","reason":"allowed"}]}),
            "g"
        )
        .unwrap()
    );
    for verdict in ["no", "would_ask"] {
        assert!(
            !grant_verdict(
                &json!({"items":[{"grant":"g","verdict":verdict,"reason":"blocked"}]}),
                "g"
            )
            .unwrap()
        );
    }
    for reply in [
        json!({"items":[]}),
        json!({"items":[{"grant":"foreign","verdict":"yes","reason":"allowed"}]}),
        json!({"items":[{"grant":"g","verdict":"unknown","reason":"allowed"}]}),
    ] {
        assert!(grant_verdict(&reply, "g").is_err());
    }
}

#[test]
fn run_tool_routes_carry_no_project_fields_and_outlive_transport_fallback_wait() {
    // The 200 ms consumer call timeout is shorter than SLOW_ECHO_DELAY,
    // so the reply comes back only because the 2 s per-call
    // reply_timeout replaces the consumer's fallback wait.
    let call_timeout = Duration::from_millis(200);
    with_paused_open_timeout(None, call_timeout, |transport, opens, calls, _| {
        let selector = crate::flow_scope::FlowScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            scope_ref: "run-scope".into(),
            epoch: 19,
        };
        transport.configure_flow(
            "codemode:run",
            Some(crate::flow_scope::RegisteredScope {
                selector: selector.clone(),
                targets: ["mock".into()].into_iter().collect(),
            }),
        );
        let identity = BindIdentity::new("agent:other", "invoking-session");
        let options = RunToolOptions {
            identity: identity.clone(),
            reply_timeout: Duration::from_secs(2),
            preset: None,
            routed: false,
        };
        assert_eq!(
            transport
                .tool_for_run(
                    "codemode:run",
                    "mock",
                    "slow_echo",
                    json!({"n":7}),
                    "run:call:1",
                    &options
                )
                .unwrap(),
            json!({"n":7})
        );
        assert_eq!(
            opens.lock().unwrap()[0]["identity"],
            json!({"harness":"agent:other","session":"invoking-session"})
        );
        assert_eq!(
            opens.lock().unwrap()[0]["scope"],
            serde_json::to_value(selector.selector()).unwrap()
        );
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["name"] == "slow_echo")
                .count(),
            1
        );
        transport.configure_flow("codemode:run", None);
    });
}

#[test]
fn run_custody_reuses_the_declared_route_and_never_resends_the_tool() {
    with_scoped_transport(|transport, opens, calls, _| {
        let options = run_scope(&transport);
        transport
            .tool_for_run(
                "codemode:run",
                "mock",
                "echo",
                json!(7),
                "stable-key",
                &options,
            )
            .unwrap();
        assert_eq!(
            opens.lock().unwrap()[0]["consumer_capabilities"],
            json!(["held-reply/v1", "held-update/v1", "tool-result/v1"])
        );
        for name in ["late_results", "late_results.ack", "tool.withdraw"] {
            transport
                .role_for_run(
                    "codemode:run",
                    "mock",
                    name,
                    json!({"call_key":"stable-key"}),
                    &options,
                )
                .unwrap();
        }
        let recorded = calls.lock().unwrap();
        let tool = recorded
            .iter()
            .find(|(_, body)| body["name"] == "echo")
            .unwrap();
        for name in ["late_results", "late_results.ack", "tool.withdraw"] {
            let call = recorded
                .iter()
                .find(|(_, body)| body["name"] == name)
                .unwrap();
            assert_eq!(call.0, tool.0);
            assert!(call.1.get("call_key").is_none());
            assert!(call.1.get("method").is_none());
        }
        drop(recorded);
        assert_eq!(opens.lock().unwrap().len(), 1);
        transport.configure_flow("codemode:run", None);
        assert!(
            transport
                .role_for_run(
                    "codemode:run",
                    "mock",
                    "late_results",
                    json!({"since":null}),
                    &options
                )
                .is_err()
        );
        assert_eq!(
            opens.lock().unwrap().len(),
            1,
            "custody never opens a replacement route"
        );
    });
}

#[test]
fn custody_reconnect_reopens_the_same_scope_for_metadata_without_resending_the_tool() {
    with_scoped_transport(|transport, opens, calls, _| {
        let options = run_scope(&transport);
        transport
            .tool_for_run("codemode:run", "mock", "echo", json!(7), "once", &options)
            .unwrap();
        let handle = cached_run_route(&transport, &options);
        transport
            .handle
            .block_on(
                transport
                    .consumer()
                    .unwrap()
                    .close_handle(&handle, Default::default()),
            )
            .unwrap();
        transport.routes.lock().unwrap().connection_restored();
        for name in ["late_results", "late_results.ack", "tool.withdraw"] {
            transport
                .role_for_run("codemode:run", "mock", name, json!({}), &options)
                .unwrap();
        }
        let opened = opens.lock().unwrap();
        assert_eq!(opened.len(), 2);
        assert_eq!(
            opened[0]["scope"], opened[1]["scope"],
            "reconnect keeps the same scope epoch"
        );
        assert_eq!(opened[0]["identity"], opened[1]["identity"]);
        assert_eq!(
            requests_named(&calls, "echo"),
            1,
            "the tool action is never resent"
        );
        drop(opened);
        transport.configure_flow("codemode:run", None);
    });
}

#[test]
fn custody_deadline_includes_waiting_for_a_shared_route_open() {
    let (entered, received) = std::sync::mpsc::sync_channel(1);
    let (release, paused) = tokio::sync::oneshot::channel();
    with_paused_open(Some((entered, paused)), |transport, _, calls, _| {
        let options = run_scope(&transport);
        let action_transport = transport.clone();
        let action_options = options.clone();
        let action = std::thread::spawn(move || {
            action_transport.tool_for_run(
                "codemode:run",
                "mock",
                "echo",
                json!(7),
                "once",
                &action_options,
            )
        });
        received.recv_timeout(Duration::from_secs(10)).unwrap();
        let custody_transport = transport.clone();
        let mut custody_options = options;
        custody_options.reply_timeout = Duration::from_millis(50);
        let (finished, done) = std::sync::mpsc::sync_channel(1);
        let custody = std::thread::spawn(move || {
            let reply = custody_transport.role_for_run(
                "codemode:run",
                "mock",
                "late_results",
                json!({"since":null}),
                &custody_options,
            );
            finished.send(reply).unwrap();
        });
        let reply = done.recv_timeout(Duration::from_millis(500));
        release.send(()).unwrap();
        action.join().unwrap().unwrap();
        custody.join().unwrap();
        assert!(
            matches!(reply, Ok(Err(WireError::TimedOut(_)))),
            "custody must time out while the unrelated route opener is still waiting"
        );
        assert_eq!(requests_named(&calls, "echo"), 1);
        assert_eq!(requests_named(&calls, "late_results"), 0);
        transport.configure_flow("codemode:run", None);
    });
}

/// Registers the run scope `codemode:run` targeting `mock`, and the
/// options a codemode tool call carries.
pub(super) fn run_scope(transport: &SubcTransport) -> RunToolOptions {
    transport.configure_flow(
        "codemode:run",
        Some(crate::flow_scope::RegisteredScope {
            selector: crate::flow_scope::FlowScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                scope_ref: "run-scope".into(),
                epoch: 19,
            },
            targets: ["mock".into()].into_iter().collect(),
        }),
    );
    RunToolOptions {
        identity: BindIdentity::new("agent:other", "invoking-session"),
        reply_timeout: Duration::from_secs(5),
        preset: None,
        routed: false,
    }
}

fn requests_named(calls: &Mutex<Vec<(u16, Value)>>, name: &str) -> usize {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == name)
        .count()
}

/// The route basal has cached for `mock` on the run scope.
fn cached_run_route(
    transport: &SubcTransport,
    options: &RunToolOptions,
) -> subc_client_rs::RouteHandle {
    transport
        .routes
        .lock()
        .unwrap()
        .prepare(
            "codemode:run",
            &RouteTarget::ToolProvider {
                module_id: "mock".into(),
            },
            Some(&options.identity),
        )
        .unwrap()
        .handle
        .expect("an earlier call's route is cached")
}

/// What `send_run_request` did: how many opens and sends it made.
fn reopen_trace(
    mut opens: Vec<Result<u8, WireError>>,
    mut sends: Vec<Result<Vec<u8>, CallError>>,
) -> (Result<Vec<u8>, WireError>, usize, usize) {
    opens.reverse();
    sends.reverse();
    let (mut opened, mut sent) = (0, 0);
    let result = send_run_request(
        || {
            opened += 1;
            opens.pop().expect("no more opens expected")
        },
        |_| {
            sent += 1;
            sends.pop().expect("no more sends expected")
        },
        |_, _| {},
        run_scope_error,
        |error| error,
    );
    (result, opened, sent)
}

fn bind_refused(reason: crate::flow_refusal::RefusalReason) -> WireError {
    WireError::Typed(crate::flow_refusal::FlowRefusal::new(
        reason, "mock", "echo",
    ))
}

#[test]
fn routed_run_tool_bind_refusal_does_not_send_a_request() {
    let result = send_run_request::<u8>(
        || {
            Err(WireError::Refused {
                code: "fed_unreachable".into(),
                message: "target unavailable".into(),
            })
        },
        |_| panic!("a refused bind must not send"),
        |_, _| {},
        run_scope_error,
        routed_bind_error,
    );
    assert_eq!(
        result,
        Err(WireError::NeverSent(
            "fed_unreachable: target unavailable".into()
        ))
    );
}

#[test]
fn run_tool_bind_refused_scope_changed_reopens_once_and_sends_one_request() {
    use crate::flow_refusal::RefusalReason::{ScopeChanged, ScopeNotSynced};
    for reason in [ScopeChanged, ScopeNotSynced] {
        for error in [
            bind_refused(reason),
            WireError::Refused {
                code: reason.as_str().into(),
                message: "refused bind".into(),
            },
        ] {
            let (result, opened, sent) =
                reopen_trace(vec![Err(error), Ok(1)], vec![Ok(b"{}".to_vec())]);
            assert_eq!(result, Ok(b"{}".to_vec()), "{reason:?}");
            assert_eq!((opened, sent), (2, 1), "{reason:?}");
        }
    }
}

#[test]
fn run_tool_waits_for_a_restarting_module_and_sends_the_request_again() {
    use crate::flow_refusal::RefusalReason::ModuleReloading;
    let reloading = || {
        Err(CallError::Module(subc_protocol::ErrorBody::new(
            subc_protocol::error_codes::MODULE_RELOADING,
            "mock is restarting",
        )))
    };
    let (result, opened, sent) =
        reopen_trace(vec![Ok(1), Ok(2)], vec![reloading(), Ok(b"{}".to_vec())]);
    assert_eq!(result, Ok(b"{}".to_vec()));
    assert_eq!((opened, sent), (2, 2));

    let still_restarting = |result: &Result<Vec<u8>, WireError>| {
        matches!(result, Err(WireError::Typed(refusal))
                if refusal.reason == ModuleReloading
                    && refusal.message.as_deref() == Some("mock is restarting"))
    };
    let (result, opened, sent) = reopen_trace(vec![Ok(1), Ok(2)], vec![reloading(), reloading()]);
    assert!(still_restarting(&result), "{result:?}");
    assert_eq!((opened, sent), (2, 2));

    // The route can't be opened again either.
    let mut bind = crate::flow_refusal::FlowRefusal::new(ModuleReloading, "", "");
    bind.message = Some("mock is restarting".into());
    let bind = bind_error(WireError::Typed(bind), true);
    let (result, opened, sent) = reopen_trace(vec![Ok(1), Err(bind)], vec![reloading()]);
    assert!(still_restarting(&result), "{result:?}");
    assert_eq!((opened, sent), (2, 1));
}

#[test]
fn run_tool_second_bind_refusal_is_returned_without_a_send() {
    use crate::flow_refusal::RefusalReason::ScopeChanged;
    let (result, opened, sent) = reopen_trace(
        vec![
            Err(bind_refused(ScopeChanged)),
            Err(bind_refused(ScopeChanged)),
        ],
        vec![],
    );
    assert!(matches!(result, Err(WireError::Typed(ref refusal)) if refusal.reason == ScopeChanged));
    assert_eq!((opened, sent), (2, 0));
}

#[test]
fn run_tool_other_bind_refusals_and_sent_requests_are_never_retried() {
    use crate::flow_refusal::RefusalReason::{ScopeChanged, ScopeEnded, ScopeNotLive};
    // A terminal bind refusal is not re-opened.
    for reason in [ScopeEnded, ScopeNotLive] {
        let error = bind_error(bind_refused(reason), true);
        let (result, opened, sent) = reopen_trace(vec![Err(error)], vec![]);
        assert!(matches!(result, Err(WireError::Typed(ref refusal)) if refusal.reason == reason));
        assert_eq!((opened, sent), (1, 0));
    }
    // The provider received the request and answered scope_changed: the
    // answer is returned as the scope reason the supervisor reads, never
    // followed by a second request.
    let (result, opened, sent) = reopen_trace(
        vec![Ok(1)],
        vec![Err(CallError::Module(subc_protocol::ErrorBody::new(
            "scope_changed",
            "changed",
        )))],
    );
    assert!(
        matches!(&result, Err(WireError::Typed(refusal)) if refusal.reason == ScopeChanged),
        "{result:?}"
    );
    assert_eq!((opened, sent), (1, 1));
}

#[test]
fn run_tool_provider_scope_changed_frame_after_send_is_not_resent() {
    with_scoped_transport(|transport, opens, calls, _| {
        let options = run_scope(&transport);
        let result = transport.tool_for_run(
            "codemode:run",
            "mock",
            "changed_after_send",
            json!({}),
            "run:call:1",
            &options,
        );
        // A scope-state refusal keeps its typed reason.
        assert!(
            matches!(&result, Err(WireError::Typed(refusal)) if refusal.reason == crate::flow_refusal::RefusalReason::ScopeChanged),
            "{result:?}"
        );
        assert_eq!(requests_named(&calls, "changed_after_send"), 1);
        assert_eq!(opens.lock().unwrap().len(), 1);
        transport.configure_flow("codemode:run", None);
    });
}

#[test]
fn run_tool_retries_daemon_marked_reload_on_a_fresh_route() {
    let mut refused_channel = None;
    let mut closed = false;
    with_scripted_daemon(
        None,
        Duration::from_secs(5),
        |_, _| {},
        move |frame, body| {
            if frame.header.ty == FrameType::Goodbye
                && Some(frame.header.channel) == refused_channel
            {
                closed = true;
            }
            if body["name"] != "echo" {
                return None;
            }
            if let Some(channel) = refused_channel {
                assert!(closed, "the draining route must close before retrying");
                assert_ne!(frame.header.channel, channel);
                return None;
            }
            refused_channel = Some(frame.header.channel);
            let mut reply = reply_frame(
                frame,
                FrameType::Error,
                serde_json::to_vec(&subc_protocol::ErrorBody::new(
                    subc_protocol::error_codes::MODULE_RELOADING,
                    "mock is restarting",
                ))
                .unwrap(),
            );
            reply.header.flags = reply.header.flags.with_daemon_origin();
            Some(vec![reply])
        },
        |transport, opens, calls, _| {
            let options = run_scope(&transport);
            let result = transport.tool_for_run(
                "codemode:run",
                "mock",
                "echo",
                json!({"value": 7}),
                "run:call:1",
                &options,
            );
            assert_eq!(result.unwrap(), json!({"value": 7}));
            assert_eq!(opens.lock().unwrap().len(), 2);
            assert_eq!(requests_named(&calls, "echo"), 2);
            transport.configure_flow("codemode:run", None);
        },
    );
}

/// A cached route that died (closed here; a dropped connection leaves its
/// handle stale the same way) is refused `StaleRouteHandle` before any
/// frame is written, so the same call re-opens a fresh route and the
/// provider still sees the request exactly once.
#[test]
fn run_tool_dead_route_reopens_once_and_the_provider_sees_one_request() {
    with_scoped_transport(|transport, opens, calls, _| {
        let options = run_scope(&transport);
        let call = |key: &str| {
            transport.tool_for_run(
                "codemode:run",
                "mock",
                "echo",
                json!({"k":key}),
                key,
                &options,
            )
        };
        assert_eq!(call("run:call:1").unwrap(), json!({"k":"run:call:1"}));
        let handle = cached_run_route(&transport, &options);
        transport
            .handle
            .block_on(
                transport
                    .consumer()
                    .unwrap()
                    .close_handle(&handle, Default::default()),
            )
            .unwrap();
        assert_eq!(call("run:call:2").unwrap(), json!({"k":"run:call:2"}));
        assert_eq!(opens.lock().unwrap().len(), 2, "a fresh route was opened");
        assert_eq!(requests_named(&calls, "echo"), 2, "one request per call");
        transport.configure_flow("codemode:run", None);
    });
}

/// After a connection is restored, a later call in the same run opens a
/// fresh route instead of reusing the handle from the old connection.
#[test]
fn run_tool_after_a_reconnect_opens_a_fresh_route() {
    with_scoped_transport(|transport, opens, calls, _| {
        let options = run_scope(&transport);
        let call = |key: &str| {
            transport.tool_for_run(
                "codemode:run",
                "mock",
                "echo",
                json!({"k":key}),
                key,
                &options,
            )
        };
        assert_eq!(call("run:call:1").unwrap(), json!({"k":"run:call:1"}));
        assert_eq!(call("run:call:2").unwrap(), json!({"k":"run:call:2"}));
        assert_eq!(opens.lock().unwrap().len(), 1, "a live route is reused");
        // A dropped connection takes its routes with it; the restore then
        // clears every handle basal cached for the old connection.
        let handle = cached_run_route(&transport, &options);
        transport
            .handle
            .block_on(
                transport
                    .consumer()
                    .unwrap()
                    .close_handle(&handle, Default::default()),
            )
            .unwrap();
        transport.routes.lock().unwrap().connection_restored();
        assert!(
            transport
                .routes
                .lock()
                .unwrap()
                .prepare(
                    "codemode:run",
                    &RouteTarget::ToolProvider {
                        module_id: "mock".into()
                    },
                    Some(&options.identity)
                )
                .unwrap()
                .handle
                .is_none(),
            "no handle from the old connection is kept"
        );
        assert_eq!(call("run:call:3").unwrap(), json!({"k":"run:call:3"}));
        assert_eq!(opens.lock().unwrap().len(), 2, "a fresh route was opened");
        assert_eq!(requests_named(&calls, "echo"), 3);
        transport.configure_flow("codemode:run", None);
    });
}

#[test]
fn management_route_misses_keep_ordinary_never_sent_mapping() {
    // The daemon refuses the open at once, so the call never waits on its
    // deadline. A short deadline here could expire during connection setup
    // on a loaded runner, before the open is sent, and hide the refusal.
    with_paused_open_timeout(None, Duration::from_secs(5), |transport, opens, _, _| {
        let error = transport
            .management("refuse-unknown_module", "echo", json!({}))
            .unwrap_err();
        assert!(matches!(error, WireError::NeverSent(_)));
        assert!(!opens.lock().unwrap().is_empty());
    });
}

#[test]
fn bounded_management_read_times_out_during_route_open() {
    let (entered, opening) = std::sync::mpsc::sync_channel(1);
    let (release, paused) = tokio::sync::oneshot::channel();
    with_paused_open(Some((entered, paused)), |transport, _, calls, _| {
        let (finished, done) = std::sync::mpsc::sync_channel(1);
        let reader = transport.clone();
        let read = std::thread::spawn(move || {
            let reply = reader.management_with_timeout(
                "entorhinal",
                "agent.fleet_identity",
                json!({"read":"blocked"}),
                Duration::from_millis(250),
            );
            finished.send(reply).unwrap();
        });
        let opened = opening.recv_timeout(Duration::from_secs(2));
        let result = done.recv_timeout(Duration::from_secs(2));
        release.send(()).unwrap();
        read.join().unwrap();
        opened.expect("the fleet read started opening its route");
        // The daemon saw the open and never answered it before the read
        // ended. Either our deadline fired or the client abandoned the open.
        assert!(
            matches!(
                &result,
                Ok(Err(WireError::TimedOut(_) | WireError::NeverSent(_)))
            ),
            "fleet identity read must time out before the daemon opens its route: {result:?}"
        );
        // Wait for a complete exchange on the same connection. Merely
        // inspecting the queue while the daemon is paused proves nothing.
        let after = json!({"read":"after"});
        assert_eq!(
            transport
                .management("entorhinal", "agent.fleet_identity", after.clone())
                .unwrap(),
            after
        );
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, body)| body["method"] == "agent.fleet_identity")
                .map(|(_, body)| &body["params"])
                .collect::<Vec<_>>(),
            [&after]
        );
    });
}

#[test]
fn real_subc_transport_opens_scoped_ops_and_reuses_routes() {
    use crate::flow_scope::{FlowScope, RegisteredScope};
    with_scoped_transport(|transport, opens, _, close_seen| {
        let selector = FlowScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            scope_ref: "registered-flow".into(),
            epoch: 7,
        };
        let registered = RegisteredScope {
            selector: selector.clone(),
            targets: ["mock".into(), "broca".into()].into_iter().collect(),
        };
        transport.configure_flow("flow-a", Some(registered));
        let (scope_ended, scope_events) = std::sync::mpsc::channel();
        transport.watch_run_scope(
            "flow-a",
            Arc::new(move |code| {
                scope_ended.send(code.to_owned()).unwrap();
            }),
        );
        for _ in 0..2 {
            assert_eq!(
                transport
                    .management_for_flow("flow-a", "mock", "echo", json!({"n":7}))
                    .unwrap(),
                json!({"n":7})
            );
        }
        assert_eq!(
            transport
                .management("entorhinal", "agent.fleet_identity", json!({}))
                .unwrap(),
            json!({})
        );
        let records = opens.lock().unwrap().clone();
        assert_eq!(
            records.len(),
            2,
            "scoped ops share a route; the fleet lookup has a separate route"
        );
        assert_eq!(
            records[0]["scope"],
            serde_json::to_value(selector.selector()).unwrap()
        );
        assert!(
            records[1].get("scope").is_none(),
            "the fleet lookup uses basal's own unscoped route"
        );
        transport
            .management_for_flow("flow-a", "mock", "end_scope", json!({}))
            .unwrap();
        close_seen.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            scope_events.recv_timeout(Duration::from_secs(10)).unwrap(),
            "scope_expired"
        );
        transport.configure_flow(
            "flow-a",
            Some(RegisteredScope {
                selector: selector.clone(),
                targets: ["mock".into(), "broca".into()].into_iter().collect(),
            }),
        );
        assert!(
            matches!(
                transport.management_for_flow("flow-a", "mock", "echo", json!({})),
                Err(WireError::Typed(_))
            ),
            "a daemon scope close must not trigger an automatic reopen"
        );
        assert_eq!(opens.lock().unwrap().len(), 2);
        let mut next = selector;
        next.epoch += 1;
        transport.configure_flow(
            "flow-a",
            Some(RegisteredScope {
                selector: next.clone(),
                targets: ["mock".into(), "broca".into()].into_iter().collect(),
            }),
        );
        transport
            .management_for_flow("flow-a", "mock", "echo", json!({}))
            .unwrap();
        transport.configure_flow("flow-a", None);
        assert!(
            !transport
                .run_watchers
                .lock()
                .unwrap()
                .contains_key("flow-a")
        );
        assert_eq!(
            opens.lock().unwrap()[2]["scope"],
            serde_json::to_value(next.selector()).unwrap()
        );
    });
}

#[test]
fn event_body_bind_refusal_keeps_provider_code_and_message() {
    with_scoped_transport(|transport, opens, calls, _| {
        let module = "refuse-scope_owner_mismatch";
        let mut scope = registered();
        scope.selector.owner = crate::flow_scope::basal_principal();
        scope.targets.insert(module.into());
        let selector = serde_json::to_value(scope.selector.selector()).unwrap();
        // Install the route-table entry basal publishes once the daemon
        // accepts this flow's access record.
        transport
            .routes
            .lock()
            .unwrap()
            .configure("flow-a", Some(scope));

        assert_eq!(
            transport.management_for_flow(
                "flow-a",
                module,
                crate::catalog::EVENT_BODY_OP,
                json!({"event_key":"fixture"}),
            ),
            Err(WireError::Refused {
                code: "scope_owner_mismatch".into(),
                message: "opaque route refusal".into(),
            })
        );
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 1);
        assert_eq!(opens[0]["scope"], selector);
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| { body["method"] == crate::catalog::EVENT_BODY_OP })
        );
    });
}

/// A flow waits for Prefrontal during an update, but not during a restore.
#[test]
fn a_flow_call_waits_for_a_module_that_is_stopped_for_now() {
    use crate::flow_refusal::RefusalReason::ModuleReloading;
    for (module, detail, waits) in [
        (
            "broca",
            json!({"state":"disabled","expected_back":true}),
            true,
        ),
        (
            "broca",
            json!({"state":"disabled","expected_back":false}),
            false,
        ),
        (
            "prefrontal",
            json!({"state":"disabled","expected_back":false}),
            true,
        ),
        (
            "prefrontal",
            json!({"reason":"restoring","state":"disabled","expected_back":false}),
            false,
        ),
        (
            "prefrontal",
            json!({"reason":"restoring","expected_back":false}),
            false,
        ),
        (
            "prefrontal",
            json!({"reason":"role_not_provided","expected_back":false}),
            false,
        ),
    ] {
        let sent = detail.clone();
        with_reply_override(
            None,
            Duration::from_secs(10),
            |_, _| {},
            move |body| {
                (body["op"] == "route.open" && body["scope"].is_object()).then(|| {
                    (
                        subc_protocol::FrameType::Error,
                        serde_json::to_vec(&json!({"code":"target_unavailable",
                                "message":"supervised but not available","detail":sent}))
                        .unwrap(),
                    )
                })
            },
            |transport, _, calls, _| {
                let mut scope = registered();
                scope.targets.insert(module.into());
                transport.configure_flow("flow-a", Some(scope));
                let error = transport
                    .management_for_flow("flow-a", module, "sink.digest", json!({}))
                    .unwrap_err();
                let case = format!("{module} {detail}");
                if waits {
                    let WireError::Typed(refusal) = error else {
                        panic!("{case}: {error:?}")
                    };
                    assert_eq!(refusal.reason, ModuleReloading, "{case}");
                    assert_eq!(refusal.provider, module);
                    assert_eq!(refusal.detail, Some(detail));
                } else {
                    assert!(
                        matches!(error, WireError::NeverSent(_)),
                        "{case}: {error:?}"
                    );
                }
                let calls = calls.lock().unwrap();
                assert!(
                    !calls
                        .iter()
                        .any(|(_, body)| body["method"] == "sink.digest")
                );
            },
        );
    }
}

#[test]
fn malformed_typed_busy_is_unreadable_not_provably_unsent() {
    let error = map_error(CallError::Module(subc_protocol::ErrorBody::new(
        "resource_busy",
        "retry safely",
    )));
    assert_eq!(error.unknown_reason(), Some(UnknownReason::ReplyUnreadable));
}

fn boxed(text: &str) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(std::io::Error::other(text.to_owned()))
}

/// One case per subc-client-rs 0.26.1 `CallError` variant basal can build
/// (a `StaleRouteHandle` needs a route handle only the client can make;
/// it maps to never sent). Each names whether the call can have been
/// sent and, if so, the unknown reason recorded for it. An
/// `OutcomeUnknown` built here carries no cause; the client offers no
/// public way to attach one, so the tests below check each cause on
/// `outcome_unknown` directly.
#[test]
fn only_the_daemons_reloading_answer_is_a_restart_wait() {
    let body = subc_protocol::ErrorBody::new(
        "module_reloading",
        "route channel 7 is draining; reopen the route",
    );
    let refusal = reloading(&body).unwrap();
    assert_eq!(refusal.reason.as_str(), "module_reloading");
    assert_eq!(refusal.message.as_deref(), Some(body.message.as_str()));
    let other = subc_protocol::ErrorBody::new("module_warming", "starting");
    assert!(reloading(&other).is_none());
    // A provider can pass this code on from a call of its own, after it has
    // done part of the work. That reply must not be repeated as unsent.
    let relayed = contextual(
        WireError::Refused {
            code: "module_reloading".into(),
            message: "a module I called is restarting".into(),
        },
        "plexus",
        "github_write",
    );
    assert!(matches!(relayed, WireError::Refused { .. }), "{relayed:?}");
}

#[test]
fn every_call_error_variant_maps_to_never_sent_or_one_unknown_reason() {
    let cases: Vec<(CallError, Option<UnknownReason>, bool)> = vec![
        (CallError::NotSent(boxed("never wrote")), None, true),
        (
            CallError::OutcomeUnknown(boxed("no cause attached")),
            Some(UnknownReason::ConnectionLost),
            false,
        ),
        (
            CallError::SubscriptionBackpressure(boxed(
                "subscription event receiver closed before the stream ended",
            )),
            Some(UnknownReason::ConnectionLost),
            false,
        ),
        (
            CallError::CapabilityUnprovided {
                capability: "x/v1".into(),
            },
            None,
            true,
        ),
        (
            CallError::CapabilityAmbiguous {
                capability: "x/v1".into(),
                claimants: vec!["a".into(), "b".into()],
            },
            None,
            true,
        ),
        (
            CallError::InvalidCapabilityIdentifier {
                capability: "not a capability".into(),
            },
            None,
            true,
        ),
    ];
    for (error, reason, never_sent) in cases {
        let label = format!("{error}");
        let mapped = map_error(error);
        assert_eq!(mapped.unknown_reason(), reason, "{label}");
        assert_eq!(
            matches!(mapped, WireError::NeverSent(_)),
            never_sent,
            "{label}"
        );
    }
    let refused = serde_json::from_value(json!({"code":"provider_denied","message":"no"})).unwrap();
    let mapped = map_error(CallError::Module(refused));
    assert_eq!(mapped.unknown_reason(), None);
    assert!(matches!(mapped, WireError::Refused { .. }));
}

/// The reason recorded for an unknown outcome with this cause; the
/// client's message is kept as the error's text.
fn reason_for(cause: Option<OutcomeUnknownCause>) -> Option<UnknownReason> {
    let mapped = outcome_unknown(cause, "the client's message".into());
    match &mapped {
        WireError::TimedOut(m) | WireError::Unknown(m) | WireError::Unreadable(m) => {
            assert_eq!(m, "the client's message")
        }
        other => panic!("an unknown outcome mapped to {other:?}"),
    }
    mapped.unknown_reason()
}

#[test]
fn deadline_is_a_reply_timeout() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::Deadline)),
        Some(UnknownReason::ReplyTimeout)
    );
}

#[test]
fn writer_closed_is_a_lost_connection() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::WriterClosed)),
        Some(UnknownReason::ConnectionLost)
    );
}

#[test]
fn consumer_closed_is_a_lost_connection() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::ConsumerClosed)),
        Some(UnknownReason::ConnectionLost)
    );
}

#[test]
fn connection_failed_is_a_lost_connection() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::ConnectionFailed)),
        Some(UnknownReason::ConnectionLost)
    );
}

#[test]
fn route_ended_is_a_lost_connection() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::RouteEnded)),
        Some(UnknownReason::ConnectionLost)
    );
}
#[test]
fn target_route_end_is_a_scope_cut_even_before_the_control_push() {
    assert!(target_route_ended(
        "target:ref",
        Some(OutcomeUnknownCause::RouteEnded)
    ));
    assert!(!target_route_ended(
        "flow-test",
        Some(OutcomeUnknownCause::RouteEnded)
    ));
    assert!(!target_route_ended(
        "target:ref",
        Some(OutcomeUnknownCause::ConnectionFailed)
    ));
    assert!(!target_route_ended("target:ref", None));
}

#[test]
fn real_target_scope_cut_is_unknown_while_ordinary_flow_keeps_connection_loss() {
    for (flow, reference, targeted) in [
        ("flow-a", "ordinary", false),
        ("target:target-ref", "target-ref", true),
    ] {
        with_scoped_transport(|transport, opens, _calls, closed| {
            let mut scope = registered();
            scope.selector.scope_ref = reference.into();
            scope.targets.insert("mock".into());
            transport.configure_flow(flow, Some(scope));
            let error = transport
                .management_for_flow(flow, "mock", "cut_scope", json!({}))
                .unwrap_err();
            if targeted {
                assert!(matches!(error, WireError::ScopeCut(_)), "{error:?}");
            } else {
                assert!(matches!(error, WireError::Unknown(_)), "{error:?}");
            }
            assert_eq!(
                error.unknown_reason(),
                Some(crate::UnknownReason::ConnectionLost)
            );
            closed.recv_timeout(Duration::from_secs(5)).unwrap();
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1);
            assert_eq!(opens[0]["scope"]["ref"], reference);
        });
    }
}

#[test]
fn completion_failed_is_an_unreadable_reply() {
    assert_eq!(
        reason_for(Some(OutcomeUnknownCause::CompletionFailed)),
        Some(UnknownReason::ReplyUnreadable)
    );
}

#[test]
fn no_cause_is_a_lost_connection() {
    assert_eq!(reason_for(None), Some(UnknownReason::ConnectionLost));
}

#[test]
fn workspace_registry_reads_the_real_decoded_management_payload() {
    struct RegistryReply(Vec<u8>);
    impl Transport for RegistryReply {
        fn catalog(&self) -> Result<Value, WireError> {
            Ok(
                serde_json::json!({"modules":[{"module_id":"entorhinal","roles":[{
                    "role":"management_surface","operations":[{"name":"enumerate","kind":"query"}],
                    "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"
                }]}]}),
            )
        }
        fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
            assert_eq!((module, op), ("entorhinal", "enumerate"));
            assert_eq!(params, serde_json::json!({"workspaceId":"team"}));
            // Use the production decoder so a fake cannot retain the wire
            // envelope that SubcTransport removes before catalog reads it.
            decode_response(&self.0, true)
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("workspace lookup must use management")
        }
    }
    for (raw, known) in [
        (
            r#"{"result":{"workspaces":[{"workspaceId":"team"}],"projects":[],"generation":1,"incarnation":"isolated"}}"#,
            true,
        ),
        (
            r#"{"result":{"workspaces":[{"workspaceId":"other","name":"team"}],"projects":[],"generation":2}}"#,
            false,
        ),
        (
            r#"{"result":{"workspaces":[],"projects":[],"generation":3}}"#,
            false,
        ),
    ] {
        let catalog = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(RegistryReply(
            raw.as_bytes().to_vec(),
        )));
        assert_eq!(catalog.known_workspace("team").unwrap(), known);
    }
}

#[test]
fn fleet_membership_reads_the_real_decoded_management_payload() {
    use crate::Catalog;
    struct FleetReply(Value);
    impl Transport for FleetReply {
        fn catalog(&self) -> Result<Value, WireError> {
            Ok(
                serde_json::json!({"modules":[{"module_id":"entorhinal","roles":[{
                    "role":"management_surface","operations":[{"name":"agent.fleet_identity","kind":"query"}],
                    "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"
                }]}]}),
            )
        }
        fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
            assert_eq!((module, op), ("entorhinal", "agent.fleet_identity"));
            assert_eq!(params, serde_json::json!({}));
            decode_response(&serde_json::to_vec(&self.0).unwrap(), true)
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("membership must use management")
        }
    }
    let payload = serde_json::json!({"agents":[
            {"agentId":"agent_placed","displayName":"Placed","role":"engineer","tag":"P","labels":[],
             "project":{"id":"project_synthetic","name":"Synthetic","canonicalRoot":null},
             "workspace":{"id":"workspace_synthetic","name":"Synthetic workspace"}},
             {"agentId":"agent_unplaced","displayName":"Unplaced","role":"engineer","tag":"U","labels":[]},
             {"agentId":"agent_no_project","workspace":{"id":"workspace_synthetic"}}
        ],"generation":1,"incarnation":"synthetic","logPosition":1,"token":"synthetic","unchanged":false});
    let catalog = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
        serde_json::json!({"result":payload}),
    )));
    assert_eq!(
        catalog.workspaces_of("agent_placed").unwrap(),
        ["workspace_synthetic"]
    );
    assert!(catalog.workspaces_of("agent_unplaced").unwrap().is_empty());
    assert!(catalog.workspaces_of("agent_unknown").unwrap().is_empty());
    assert_eq!(
        catalog.project_workspaces_of("agent_placed").unwrap(),
        ["workspace_synthetic"]
    );
    assert!(
        catalog
            .project_workspaces_of("agent_no_project")
            .unwrap()
            .is_empty()
    );
    let double = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
        serde_json::json!({"result":{"result":payload}}),
    )));
    assert!(double.workspaces_of("agent_placed").is_err());
    let failed = crate::subc_catalog::SubcCatalog::new(std::sync::Arc::new(FleetReply(
        serde_json::json!({"error":{"code":"offline","message":"unavailable"}}),
    )));
    assert!(failed.workspaces_of("agent_placed").is_err());
}
