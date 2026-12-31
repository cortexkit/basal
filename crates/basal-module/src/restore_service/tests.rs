use std::{path::Path, sync::Arc, time::Duration};

use basal_core::{Durability, Store, restore_at_rest::pending_tasks};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{Value, json};
use subc_client_rs::{HandlerOutcome, ModuleHandle, ModuleHandler, RequestCtx, serve_with_handle};
use subc_protocol::{Flags, Frame, FrameType, PROTOCOL_VERSION, Priority};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION, write_atomic};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use super::{Connection, Unavailable, check_finished, mark_done, request_restart};

async fn acknowledge(handle: ModuleHandle, store: std::sync::Weak<Store>) {
    let (_stop, stopped) = oneshot::channel();
    super::acknowledge(handle, store, stopped).await;
}

pub(crate) const RUN: &str = "rr_9da95001c17845e88500869270afb3aa";
const OTHER_RUN: &str = "rr_c9d7fe29c88d47dea687fd82c7df3369";
const PAUSED: &str = "restore_automations_paused";
const DUE: &str = "restore_reminders_due";
const UNFINISHED: &str = "restore_reminders_unfinished";
const HANG_GUARD: Duration = Duration::from_secs(60);

struct NoRoutes;

#[async_trait::async_trait]
impl ModuleHandler for NoRoutes {
    async fn handle(&self, _: RequestCtx, _: Vec<u8>) -> HandlerOutcome {
        panic!("the restore peer must not route any request to the module")
    }
}

pub(crate) enum Reply {
    Response(Value),
    Error(Value),
    Silent,
    Disconnect,
}

pub(crate) type Step = (Value, Reply);

fn frame(kind: FrameType, corr: u64, body: Vec<u8>) -> Frame {
    Frame::build(
        kind,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        body,
    )
    .unwrap()
}

async fn register(
    listener: TcpListener,
    info: ConnectionInfo,
    supports_restore: bool,
    supports_restart: bool,
    db: Option<&Path>,
) -> TcpStream {
    let (mut socket, _) = listener.accept().await.unwrap();
    authenticate_server(
        &mut socket,
        &info.key,
        &info.daemon_id,
        &info.daemon_ver,
        HANG_GUARD,
    )
    .await
    .unwrap();
    let hello = read_frame(&mut socket).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let capabilities: &[&str] = if supports_restore {
        &["restore-run/v1"]
    } else {
        &[]
    };
    let ops: &[&str] = if supports_restart {
        &["module.restart_self"]
    } else {
        &[]
    };
    let storage = db.map(|db| StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: db.to_str().unwrap().into(),
        },
    });
    let ack = json!({
        "negotiated_ver": PROTOCOL_VERSION,
        "subc_ops": ops,
        "subc_capabilities": capabilities,
        "storage": storage,
        "machine_id": null,
    });
    write_frame(
        &mut socket,
        &frame(
            FrameType::HelloAck,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        ),
    )
    .await
    .unwrap();
    socket
}

async fn run_script(
    mut socket: TcpStream,
    script: Vec<Step>,
    mut on_request: impl AsyncFnMut(usize),
    returned: oneshot::Receiver<()>,
) {
    let (mut reader, mut writer) = socket.split();
    let mut disconnected = false;
    let mut unanswered = None;
    for (index, (expected, reply)) in script.into_iter().enumerate() {
        let request = read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(request.header.ty, FrameType::Request);
        assert_eq!(request.header.channel, 0);
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap(),
            expected
        );
        on_request(index).await;

        let (kind, body) = match reply {
            Reply::Response(body) => (FrameType::Response, body),
            Reply::Error(body) => (FrameType::Error, body),
            Reply::Silent => {
                unanswered = Some(request.header.corr);
                continue;
            }
            Reply::Disconnect => {
                writer.shutdown().await.unwrap();
                disconnected = true;
                continue;
            }
        };
        write_frame(
            &mut writer,
            &frame(
                kind,
                request.header.corr,
                serde_json::to_vec(&body).unwrap(),
            ),
        )
        .await
        .unwrap();
    }

    // Keep reading until the client closes. A timed-out request can leave one
    // correlated Cancel on the wire, but must not be sent again.
    tokio::join!(
        async {
            if let Some(extra) = read_frame(&mut reader).await.unwrap() {
                assert_eq!(
                    extra.header.ty,
                    FrameType::Cancel,
                    "unexpected frame: {extra:?}"
                );
                assert_eq!(Some(extra.header.corr), unanswered);
                assert_eq!(extra.header.channel, 0);
                assert!(extra.body.is_empty());
                let extra = read_frame(&mut reader).await.unwrap();
                assert!(extra.is_none(), "unexpected frame after Cancel: {extra:?}");
            }
        },
        async {
            returned.await.unwrap();
            if !disconnected {
                write_frame(&mut writer, &frame(FrameType::Goodbye, 0, Vec::new()))
                    .await
                    .unwrap();
            }
        },
    );
}

async fn exercise(
    supports_restore: bool,
    supports_restart: bool,
    script: Vec<Step>,
    calls: impl AsyncFnOnce(&ModuleHandle),
) {
    exercise_at(
        None,
        supports_restore,
        supports_restart,
        script,
        |_| {},
        calls,
    )
    .await;
}

pub(crate) async fn exercise_at(
    db: Option<&Path>,
    supports_restore: bool,
    supports_restart: bool,
    script: Vec<Step>,
    mut on_request: impl FnMut(usize),
    calls: impl AsyncFnOnce(&ModuleHandle),
) {
    exercise_at_with_barrier(
        db,
        supports_restore,
        supports_restart,
        script,
        async |index| on_request(index),
        calls,
    )
    .await;
}

pub(crate) async fn exercise_at_with_barrier(
    db: Option<&Path>,
    supports_restore: bool,
    supports_restart: bool,
    script: Vec<Step>,
    on_request: impl AsyncFnMut(usize),
    calls: impl AsyncFnOnce(&ModuleHandle),
) {
    tokio::time::timeout(HANG_GUARD, async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        let connection_file = temp.path().join("connection.json");
        let info = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![0x45; 32],
            daemon_id: [0x67; 16],
            pid: std::process::id(),
            daemon_ver: "0.52.41".into(),
        };
        write_atomic(&connection_file, &info).unwrap();
        let (socket, registered) = tokio::join!(
            register(listener, info, supports_restore, supports_restart, db),
            serve_with_handle(&connection_file, crate::manifest::manifest(), NoRoutes),
        );
        let (handle, serving) = registered.unwrap();
        let expect_goodbye = !script
            .iter()
            .any(|(_, reply)| matches!(reply, Reply::Disconnect));
        let (finished, returned) = oneshot::channel();
        let (served, _, ()) = tokio::join!(
            serving,
            run_script(socket, script, on_request, returned),
            async move {
                calls(&handle).await;
                drop(handle);
                finished.send(()).unwrap();
            },
        );
        if expect_goodbye {
            served.unwrap();
        }
    })
    .await
    .expect("registered client and scripted peer did not finish");
}

pub(crate) fn get_run(reply: Reply) -> Step {
    (json!({"op":"restore.run", "run":RUN}), reply)
}

pub(crate) fn run_report(run: &str, state: &str) -> Reply {
    Reply::Response(json!({"op":"restore.run", "run":run, "state":state}))
}

pub(crate) fn get_active(reply: Reply) -> Step {
    (json!({"op":"restore.active"}), reply)
}

fn todo(code: &str, reply: Reply) -> Step {
    (
        json!({"op":"restore.todo", "run":RUN, "code":code, "done":true}),
        reply,
    )
}

pub(crate) fn restart(reply: Reply) -> Step {
    (
        json!({"op":"module.restart_self", "reason":"restore_released"}),
        reply,
    )
}

pub(crate) fn error(code: &str) -> Reply {
    Reply::Error(json!({"code":code, "message":"synthetic refusal"}))
}

pub(crate) async fn join_job(connection: &Connection) -> bool {
    let running = {
        let mut jobs = basal_proto::util::lock(&connection.jobs);
        jobs.restart.take().or_else(|| jobs.startup.take())
    };
    if let Some((_stop, task)) = running {
        task.await.unwrap();
        true
    } else {
        false
    }
}

fn released_store(dir: &tempfile::TempDir, codes: &[&str]) -> Arc<Store> {
    let path = dir.path().join("store.db");
    let store = Store::open(&path, Durability::throwaway()).unwrap();
    let store_id = store.store_id();
    let review_id = "a".repeat(64);
    let pending = serde_json::to_string(codes).unwrap();
    let digest = blake3::hash(b"");
    // Seed a synthetic receipt directly: there is no production release writer yet.
    // The checksum covers the serialized fields in their stored order.
    let disposition = format!(
        r#"{{"state":"released","store_id":"{store_id}","result":{{"state":"reviewed","review_id":"{review_id}","choice":"keep_all_off","pending":{pending}}}}}"#
    );
    let body = format!(r#"[1,"{RUN}",{disposition},0,"{digest}",0]"#);
    let mut hash = blake3::Hasher::new();
    hash.update(b"basal.restore.program_exclusions.v1\0");
    hash.update(body.as_bytes());
    let receipt = json!({
        "version": 1,
        "run_id": RUN,
        "disposition": serde_json::from_str::<Value>(&disposition).unwrap(),
        "restored_programs_count": 0,
        "restored_programs_digest": digest.to_string(),
        "codemode_late_results": 0,
        "checksum": hash.finalize().to_string(),
    });
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES('restore.program_exclusions',?1)",
                [receipt.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);
    let store = Arc::new(Store::open_serving(path, Durability::throwaway()).unwrap());
    assert_eq!(pending_codes(&store), codes);
    store
}

fn pending_codes(store: &Store) -> Vec<&'static str> {
    store
        .read(pending_tasks)
        .unwrap()
        .into_iter()
        .map(|task| task.code())
        .collect()
}

fn done() -> Reply {
    Reply::Response(json!({"op":"restore.todo"}))
}

#[tokio::test]
async fn shutdown_wins_over_the_next_service_request_and_keeps_the_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED]);
    exercise(true, false, vec![], async |handle| {
        let connection = Connection::new(handle);
        connection.start(Arc::downgrade(&store));
        connection.stop().await;
        connection.stop().await;
        assert_eq!(pending_codes(&store), [PAUSED]);
    })
    .await;
}

#[test]
fn a_commit_cut_does_not_make_a_confirmed_task_pending_again() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED, DUE]);
    let tasks = store.read(pending_tasks).unwrap();
    let weak = Arc::downgrade(&store);
    let cut = weak.clone();
    store.on_next_write_for_test(move || cut.upgrade().unwrap().cut());
    assert!(matches!(
        super::confirm(&weak, &tasks[0]),
        super::Confirmation::Uncertain
    ));
    drop(store);
    let reopened =
        Store::open_serving(dir.path().join("store.db"), Durability::throwaway()).unwrap();
    assert_eq!(pending_codes(&reopened), [DUE]);
}

#[tokio::test]
async fn acknowledge_reloads_and_retries_only_the_failed_code() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED, DUE, UNFINISHED]);
    let reads = store.burst_reads_for_test().0;
    exercise(
        true,
        false,
        vec![
            todo(PAUSED, done()),
            todo(DUE, error("unknown_control_op")),
            todo(UNFINISHED, error("run_unknown")),
            todo(DUE, done()),
        ],
        async |handle| {
            acknowledge(handle.clone(), Arc::downgrade(&store)).await;
            assert!(pending_codes(&store).is_empty(), "receipt still has tasks");
            assert_eq!(store.burst_reads_for_test().0, reads + 3);
        },
    )
    .await;
}

#[tokio::test]
async fn acknowledge_without_capability_or_pending_tasks_sends_no_requests() {
    for (capable, codes) in [(false, [PAUSED].as_slice()), (true, [].as_slice())] {
        let dir = tempfile::tempdir().unwrap();
        let store = released_store(&dir, codes);
        let reads = store.burst_reads_for_test().0;
        exercise(capable, false, vec![], async |handle| {
            acknowledge(handle.clone(), Arc::downgrade(&store)).await;
            assert_eq!(store.burst_reads_for_test().0, reads + u64::from(capable));
            assert_eq!(pending_codes(&store), codes);
        })
        .await;
    }
}

#[tokio::test]
async fn acknowledge_with_gone_store_sends_no_requests() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED]);
    let weak = Arc::downgrade(&store);
    drop(store);
    exercise(true, false, vec![], async |handle| {
        acknowledge(handle.clone(), weak).await;
    })
    .await;
}

#[tokio::test]
async fn acknowledge_on_unreadable_receipt_stops_before_sending() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED]);
    store
        .write(|tx| {
            tx.execute_batch("UPDATE meta SET value='{}' WHERE key='restore.program_exclusions'")?;
            Ok(())
        })
        .unwrap();
    let reads = store.burst_reads_for_test().0;
    exercise(true, false, vec![], async |handle| {
        acknowledge(handle.clone(), Arc::downgrade(&store)).await;
        assert_eq!(store.burst_reads_for_test().0, reads + 1);
    })
    .await;
}

#[tokio::test]
async fn acknowledge_stops_when_the_confirmation_cannot_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = released_store(&dir, &[PAUSED, DUE]);
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER refuse_confirmation BEFORE UPDATE ON meta
                 WHEN NEW.key = 'restore.program_exclusions'
                 BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    exercise(true, false, vec![todo(PAUSED, done())], async |handle| {
        acknowledge(handle.clone(), Arc::downgrade(&store)).await;
        assert_eq!(pending_codes(&store), [PAUSED, DUE]);
    })
    .await;
}

#[tokio::test]
async fn missing_restore_capability_sends_no_requests() {
    exercise(false, true, vec![], async |handle| {
        assert_eq!(check_finished(handle, RUN).await, Err(Unavailable));
        assert_eq!(mark_done(handle, RUN, PAUSED).await, Err(Unavailable));
        assert_eq!(request_restart(handle).await, Err(Unavailable));
    })
    .await;
}

#[tokio::test]
async fn empty_run_and_unrecognized_cause_send_no_requests() {
    exercise(true, true, vec![], async |handle| {
        assert_eq!(check_finished(handle, "").await, Err(Unavailable));
        assert_eq!(mark_done(handle, "", PAUSED).await, Err(Unavailable));
        assert_eq!(mark_done(handle, RUN, "").await, Err(Unavailable));
        assert_eq!(
            mark_done(handle, RUN, "restore_other").await,
            Err(Unavailable)
        );
    })
    .await;
}

#[tokio::test]
async fn finished_or_explicitly_unknown_run_requires_idle_service() {
    for run_reply in [run_report(RUN, "finished"), error("run_unknown")] {
        exercise(
            true,
            false,
            vec![
                get_run(run_reply),
                get_active(Reply::Response(json!({"op":"restore.active"}))),
            ],
            async |handle| assert_eq!(check_finished(handle, RUN).await, Ok(())),
        )
        .await;
    }
}

#[tokio::test]
async fn refuses_nonfinished_mismatched_malformed_and_unsupported_run_answers() {
    for reply in [
        run_report(RUN, "running"),
        run_report(RUN, "stopped"),
        run_report(RUN, "expired"),
        run_report(OTHER_RUN, "finished"),
        run_report(RUN, "future-state"),
        Reply::Response(json!({"op":"restore.active", "run":RUN, "state":"finished"})),
        Reply::Response(json!({"op":"restore.run", "run":RUN, "state":"finished", "plan":17})),
        Reply::Response(json!({"op":"restore.run", "code":"run_unknown"})),
        error("unknown_control_op"),
    ] {
        exercise(true, false, vec![get_run(reply)], async |handle| {
            assert_eq!(check_finished(handle, RUN).await, Err(Unavailable));
        })
        .await;
    }
}

#[tokio::test]
async fn refuses_active_run_even_when_the_stored_run_is_finished_or_unknown() {
    for run_reply in [run_report(RUN, "finished"), error("run_unknown")] {
        exercise(
            true,
            false,
            vec![
                get_run(run_reply),
                get_active(Reply::Response(
                    json!({"op":"restore.active", "run":OTHER_RUN}),
                )),
            ],
            async |handle| assert_eq!(check_finished(handle, RUN).await, Err(Unavailable)),
        )
        .await;
    }
}

#[tokio::test]
async fn malformed_or_refused_active_checks_are_not_idle() {
    for reply in [
        Reply::Response(json!({"op":"restore.active", "run":17})),
        Reply::Response(json!({"op":"restore.run"})),
        error("run_unknown"),
        error("unknown_control_op"),
    ] {
        exercise(
            true,
            false,
            vec![get_run(run_report(RUN, "finished")), get_active(reply)],
            async |handle| assert_eq!(check_finished(handle, RUN).await, Err(Unavailable)),
        )
        .await;
    }
}

#[tokio::test]
async fn todo_accepts_all_three_receipt_causes_and_a_missing_row_is_done() {
    exercise(
        true,
        false,
        vec![
            todo(PAUSED, Reply::Response(json!({"op":"restore.todo"}))),
            todo(DUE, Reply::Response(json!({"op":"restore.todo"}))),
            todo(UNFINISHED, error("run_unknown")),
        ],
        async |handle| {
            for code in [PAUSED, DUE, UNFINISHED] {
                assert_eq!(mark_done(handle, RUN, code).await, Ok(()));
            }
        },
    )
    .await;
}

#[tokio::test]
async fn todo_never_reports_foreign_or_refused_answers_done() {
    for reply in [
        Reply::Response(json!({"op":"restore.active"})),
        error("unknown_control_op"),
    ] {
        exercise(true, false, vec![todo(PAUSED, reply)], async |handle| {
            assert_eq!(mark_done(handle, RUN, PAUSED).await, Err(Unavailable));
        })
        .await;
    }
}

#[tokio::test]
async fn unsupported_restart_is_unavailable_without_a_request() {
    exercise(true, false, vec![], async |handle| {
        assert_eq!(request_restart(handle).await, Err(Unavailable));
    })
    .await;
}

#[tokio::test]
async fn restart_requires_a_scheduled_reply() {
    exercise(
        true,
        true,
        vec![
            restart(Reply::Error(json!({
                "code":"restart_self_refused", "message":"no", "detail":{"reason":"candidate"},
            }))),
            restart(Reply::Response(
                json!({"op":"module.restart_self", "state":"scheduled"}),
            )),
        ],
        async |handle| {
            assert_eq!(request_restart(handle).await, Err(Unavailable));
            assert_eq!(request_restart(handle).await, Ok(()));
        },
    )
    .await;
}

#[tokio::test]
async fn timed_out_and_disconnected_requests_do_not_retry() {
    for disconnect in [false, true] {
        let failure = || {
            if disconnect {
                Reply::Disconnect
            } else {
                Reply::Silent
            }
        };
        tokio::join!(
            exercise(
                true,
                false,
                vec![get_run(run_report(RUN, "finished")), get_active(failure())],
                async |handle| assert_eq!(check_finished(handle, RUN).await, Err(Unavailable)),
            ),
            exercise(true, false, vec![todo(PAUSED, failure())], async |handle| {
                assert_eq!(mark_done(handle, RUN, PAUSED).await, Err(Unavailable));
            }),
            exercise(true, true, vec![restart(failure())], async |handle| {
                assert_eq!(request_restart(handle).await, Err(Unavailable));
            }),
        );
    }
}
