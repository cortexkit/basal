use super::*;
use cortexkit_role_tool_provider::stop_session::{StopSessionArguments, StopSessionReply};
use cortexkit_role_tool_provider_conformance::StopSessionFixture;

fn stop_request(id: &str) -> Value {
    serde_json::to_value(StopSessionArguments::new(id).into_request()).unwrap()
}

async fn stop(route: &Route, request_id: &str) -> StopSessionReply {
    serde_json::from_value(response(route, stop_request(request_id)).await).unwrap()
}

async fn session_route(
    subject: &Subject,
    live: &Live,
    principal: &str,
    session: &str,
    scope: Option<ScopeStamp>,
) -> Route {
    subject
        .bind_surface(
            live,
            (
                &RouteStamp {
                    principal: principal.into(),
                    scope: None,
                },
                BindIdentity::new("test", session),
            ),
            None,
            scope,
            Some(vec!["tool-result/v1".into(), "held-reply/v1".into()]),
            RouteTarget::ToolProvider {
                module_id: "basal".into(),
            },
        )
        .await
        .unwrap()
}

fn head_scope(agent: &str) -> Option<ScopeStamp> {
    let identities = principals();
    let scope = if agent == "agent" {
        identities.scope
    } else {
        identities.other_scope
    };
    Some(
        ScopeStamp::new(
            principal(&scope.owner),
            scope.scope_ref,
            scope.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(serde_json::from_value(json!({"agent_id":agent})).unwrap())
        .with_owner_authorized(true),
    )
}

fn read_db(live: &Live) -> rusqlite::Connection {
    basal_core::sqlite::open_with_flags(&live.db_file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap()
}

pub(super) fn status(live: &Live, id: &str) -> Result<String, HarnessError> {
    read_db(live)
        .query_row(
            "SELECT status FROM codemode_runs WHERE run_id=?1",
            [id],
            |row| row.get(0),
        )
        .map_err(|error| HarnessError::new(format!("read run {id}: {error}")))
}

fn program(key: &str, description: Option<&str>, code: &str) -> Value {
    let mut args = json!({"code":code});
    if let Some(description) = description {
        args["description"] = json!(description);
    }
    json!({"name":"codemode","arguments":args,"call_key":key})
}

async fn start(route: &Route, key: &str, description: Option<&str>, code: &str) -> String {
    let reply = response(route, program(key, description, code)).await;
    assert_eq!(reply["held"]["reason"], "running", "{reply}");
    assert_eq!(reply["structuredContent"]["status"], "running", "{reply}");
    reply["structuredContent"]["run_id"]
        .as_str()
        .unwrap()
        .into()
}

const SLEEP: &str = "await sleep(10000);";

pub(super) async fn fixture(
    subject: &Subject,
    live: &Live,
) -> Result<StopSessionFixture<Route>, HarnessError> {
    // The kit leaves the other session running. Retire the last case's work
    // before seeding another pair under Basal's per-agent concurrency cap.
    let previous = std::mem::take(&mut *live.previous_stop_fixture.lock().unwrap());
    for route in previous {
        stop(&route, "fixture-cleanup").await;
    }
    let case = live.stop_fixture_sequence.fetch_add(1, Ordering::SeqCst);
    let session = format!("fixture-primary-{case}");
    let runner = session_route(
        subject,
        live,
        "reserved:broca",
        &session,
        head_scope("agent"),
    )
    .await;
    let other_principal =
        session_route(subject, live, "reserved:aft", &session, head_scope("agent")).await;
    let other_session = session_route(
        subject,
        live,
        "reserved:broca",
        &format!("fixture-other-{case}"),
        head_scope("agent"),
    )
    .await;
    let primary_work = start(
        &runner,
        &format!("fixture-program-{case}"),
        Some(&"é".repeat(121)),
        SLEEP,
    )
    .await;
    let other_work = start(
        &other_session,
        &format!("fixture-neighbor-{case}"),
        None,
        SLEEP,
    )
    .await;
    *live.previous_stop_fixture.lock().unwrap() = vec![runner.clone(), other_session];
    Ok(StopSessionFixture::new(
        runner,
        other_principal,
        primary_work,
        other_work,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_session_cancels_the_held_chat_and_preserves_other_work() {
    let root = common::scratch("stop-held-chat");
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let main = session_route(
        &subject,
        &live,
        "reserved:broca",
        "main",
        head_scope("agent"),
    )
    .await;
    let other_chat = session_route(
        &subject,
        &live,
        "reserved:broca",
        "other",
        head_scope("agent"),
    )
    .await;
    let other_agent = session_route(
        &subject,
        &live,
        "reserved:broca",
        "different-agent",
        head_scope("other-agent"),
    )
    .await;
    let worker_scope = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"worker-scope","scope_epoch":8,"kind":"worker",
        "attributes":{"on_behalf_of_agent":"agent"},"owner_authorized":true
    })).unwrap();
    let worker = session_route(
        &subject,
        &live,
        "reserved:broca",
        "worker",
        Some(worker_scope),
    )
    .await;
    let chat_id = start(&other_chat, "chat", None, SLEEP).await;
    let agent_id = start(&other_agent, "agent", None, SLEEP).await;
    let worker_id = start(&worker, "worker", None, SLEEP).await;

    *live.core.action_gate.lock().unwrap() = Some(false);
    let marker = root.join("in-flight.marker");
    let code = format!(
        "return await tools.write_marker({{path:{}}});",
        json!(marker)
    );
    let held = start(&main, "held-chat", Some("Update the index"), &code).await;
    bounded("tool action entry", live.core.action_entered.notified()).await;

    let reply = stop(&main, "stop-held").await;
    *live.core.action_gate.lock().unwrap() = Some(true);
    live.core.action_changed.notify_all();
    assert_eq!(
        serde_json::to_value(&reply).unwrap(),
        json!({"items":[{
            "id":held,"kind":"program","label":"Update the index","outcome":"stopped"
        }]})
    );
    assert_eq!(status(&live, &held).unwrap(), "cancelled");
    let outcome: String = read_db(&live)
        .query_row(
            "SELECT outcome FROM codemode_calls WHERE run_id=?1",
            [&held],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(outcome, "outcome_unknown");
    let late = response(
        &main,
        json!({"name":"late_results","arguments":{"since":null}}),
    )
    .await;
    let entry = &late["entries"][0];
    assert_eq!(entry["call_key"], "held-chat");
    assert_eq!(entry["result"]["structuredContent"]["status"], "cancelled");
    assert!(stop(&main, "empty").await.items.is_empty());

    for id in [&chat_id, &agent_id, &worker_id] {
        assert_eq!(status(&live, id).unwrap(), "running");
    }
    let worker_reply = stop(&worker, "stop-worker").await;
    assert_eq!(
        serde_json::to_value(worker_reply).unwrap(),
        json!({"items":[{
            "id":worker_id,"kind":"program","label":"Code program","outcome":"stopped"
        }]})
    );
    assert_eq!(status(&live, &chat_id).unwrap(), "running");

    let later = start(&main, "later", None, SLEEP).await;
    assert_eq!(stop(&main, "stop-held").await, reply);
    assert_eq!(status(&live, &later).unwrap(), "running");
    for route in [main, other_chat, other_agent] {
        stop(&route, "cleanup").await;
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_session_reports_unconfirmed_keyless_work_then_cancels_it() {
    let root = common::scratch("stop-keyless");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let route = session_route(
        &subject,
        &live,
        "reserved:broca",
        "main",
        head_scope("agent"),
    )
    .await;
    live.core.scopes.hold_next_open();
    let running = tokio::spawn({
        let route = route.clone();
        async move {
            response(
                &route,
                json!({"name":"codemode","arguments":{"code":"return 42;"}}),
            )
            .await
        }
    });
    let core = live.core.clone();
    tokio::task::spawn_blocking(move || core.scopes.await_held())
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(8), stop(&route, "unconfirmed")).await;
    live.core.scopes.release();
    let reply = reply.expect("stop waited on the held scope open");
    let [item] = reply.items.as_slice() else {
        panic!("expected one keyless program: {reply:?}")
    };
    assert_eq!(item.outcome, "could_not_stop");
    assert_eq!(
        item.reason.as_deref(),
        Some("Cancellation did not confirm in time")
    );
    let result = bounded("the keyless program's terminal reply", running)
        .await
        .unwrap();
    assert_eq!(
        result["structuredContent"]["status"], "cancelled",
        "{result}"
    );
    assert_eq!(
        status(&live, item.id.as_deref().unwrap()).unwrap(),
        "cancelled"
    );
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_session_refuses_unbound_routes_and_call_keys() {
    let root = common::scratch("stop-request-grammar");
    let subject = Subject::default();
    let live = subject.spawn(&root).await.unwrap();
    let unbound = session_route(&subject, &live, "reserved:broca", "", None).await;
    let bound = session_route(&subject, &live, "reserved:broca", "bound", None).await;
    let mut keyed = stop_request("test");
    keyed["call_key"] = Value::Null;
    for (route, request, field) in [
        (&unbound, stop_request("test"), "route"),
        (&bound, keyed, "call_key"),
    ] {
        let exchange = route.request(request).await.unwrap();
        let ObservedFrame::Error(error) =
            cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap()
        else {
            panic!("expected a refusal for {field}: {exchange:?}");
        };
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.detail.as_ref().unwrap()["field"], field);
    }
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// Runs a program that waits for a tool, cuts its request with `cut`, and
/// returns the run's stored status and error code. `cut` answers whether the
/// provider ends by itself after that.
async fn cut_request(
    name: &str,
    cut: impl AsyncFnOnce(&Route, u64) -> bool,
) -> (String, Option<String>) {
    let root = common::scratch(name);
    let subject = Subject {
        foreground: Some(Duration::from_secs(25)),
        ..Default::default()
    };
    let mut live = subject.spawn(&root).await.unwrap();
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    *live.core.action_gate.lock().unwrap() = Some(false);
    let code = format!(
        "return await tools.write_marker({{path:{}}});",
        json!(root.join("cut.marker"))
    );
    let (corr, mut reply) = route
        .wire
        .send(route.channel, program("cut", None, &code))
        .await;
    bounded("tool action entry", live.core.action_entered.notified()).await;
    let provider_ends = cut(&route, corr).await;
    // Either the answer to the cut request or the end of the connection.
    bounded("the end of the request", reply.recv()).await;
    let read = || {
        read_db(&live)
            .query_row("SELECT status,error_code FROM codemode_runs", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap()
    };
    let stored = tokio::time::timeout(HARNESS_WAIT, async {
        loop {
            let stored: (String, Option<String>) = read();
            if stored.0 != "running" {
                return stored;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the program never ended");
    *live.core.action_gate.lock().unwrap() = Some(true);
    live.core.action_changed.notify_all();
    // Windows can't delete the folder while the store in it is open. A provider
    // that is shutting down must finish: an abort would end the wait for its
    // shutdown, not the shutdown itself.
    let provider = live.provider.take().unwrap();
    if !provider_ends {
        provider.abort();
    }
    let _ = bounded("the end of the provider", provider).await;
    drop(live);
    subject.join_stopped().await;
    std::fs::remove_dir_all(root).unwrap();
    stored
}

async fn send_control(route: &Route, kind: FrameType, body: Value) {
    write_frame(
        &mut *route.wire.writer.lock().await,
        &frame(kind, 0, 0, body),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_in_the_first_seconds_of_a_call_interrupts_its_program() {
    let stored = cut_request("cut-by-restart", async |route, _| {
        let notice = subc_protocol::session::ModuleControlCommand::Draining {
            reason: subc_protocol::RouteCloseReason::Restart,
            deadline_ms: 0,
        };
        send_control(
            route,
            FrameType::Push,
            serde_json::to_value(notice).unwrap(),
        )
        .await;
        send_control(route, FrameType::Goodbye, json!({})).await;
        true
    })
    .await;
    assert_eq!(
        stored,
        ("interrupted".into(), Some("basal_restarted".into()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_that_cancels_its_request_cancels_the_program() {
    let stored = cut_request("cut-by-caller", async |route, corr| {
        write_frame(
            &mut *route.wire.writer.lock().await,
            &frame(FrameType::Cancel, route.channel, corr, json!({})),
        )
        .await
        .unwrap();
        false
    })
    .await;
    assert_eq!(stored, ("cancelled".into(), None));
}
