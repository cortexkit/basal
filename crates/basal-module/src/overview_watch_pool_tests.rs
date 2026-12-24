//! Open watches hold handler slots of their own pool only.
use super::*;
use subc_client_rs::{ModuleHandle, RequestPool};

/// The slots in use, and the pool's size.
fn slots(module: &ModuleHandle, pool: RequestPool) -> (usize, usize) {
    module
        .request_pool_snapshots()
        .into_iter()
        .find(|snapshot| snapshot.pool == pool)
        .map(|snapshot| (snapshot.in_use, snapshot.limit))
        .expect("pool")
}

fn refusal(frame: &Frame) -> Value {
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    serde_json::from_slice(&frame.body).unwrap()
}

#[tokio::test]
async fn overview_watches_at_the_limit_leave_every_shared_slot_free() {
    let f = Fixture::new();
    let mut module = None;
    let mut harness = ModuleHarness::start(
        |handle| {
            module = Some(handle);
            f.handler.clone()
        },
        [],
    )
    .await;
    let module = module.unwrap();
    let app = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let stranger = route(&mut harness, 2, Principal::Unverified, "unknown", false).await;
    let mut open = Vec::new();
    for _ in 0..MAX_WATCHES {
        let corr = request(&mut harness, app, METHOD, json!({})).await;
        snapshot(&mut harness, corr).await;
        open.push(corr);
    }
    assert_eq!(slots(&module, RequestPool::Default), (0, 64));
    assert_eq!(slots(&module, RequestPool::LongHeld), (MAX_WATCHES, SLOTS));

    // At the limit each request still gets the refusal that fits it.
    for (route, params, code) in [
        (stranger, json!({}), "not_permitted"),
        (app, json!({"extra":true}), "invalid_params"),
        (app, json!({}), "watch_limit_reached"),
    ] {
        let corr = request(&mut harness, route, METHOD, params).await;
        let frame = harness.read_reply(route, corr).await;
        assert_eq!(refusal(&frame)["code"], code);
    }
    // A place is free again as soon as its watch has ended.
    for corr in open {
        cancel(&mut harness, app, corr).await;
        let corr = request(&mut harness, app, METHOD, json!({})).await;
        snapshot(&mut harness, corr).await;
    }
    harness.shutdown().await;
}

#[test]
fn only_an_overview_watch_uses_the_watch_slots() {
    // What the handler takes for a watch, in any form it accepts.
    let handled = |body: &str| {
        serde_json::from_str::<crate::serve::WireRequest>(body)
            .is_ok_and(|request| request.method == METHOD)
    };
    for body in [
        json!({"method":METHOD}).to_string(),
        json!({"method":METHOD,"params":{"agent_id":"agent_watch"}}).to_string(),
        json!({"method":METHOD,"extra":true}).to_string(),
        json!([METHOD, {}]).to_string(),
        r#"{"params":null,"method":"flow.overview\u005fwatch"}"#.into(),
    ] {
        assert!(handled(&body) && is_watch(body.as_bytes()), "{body}");
    }
    for (method, _, _) in crate::manifest::OPERATIONS {
        let body = json!({"method":method,"params":{"method":METHOD}}).to_string();
        assert_eq!(is_watch(body.as_bytes()), *method == METHOD, "{method}");
    }
    for body in [
        json!({"name":"codemode","arguments":{"method":METHOD,"code":METHOD}}).to_string(),
        json!([METHOD, {}, 1]).to_string(),
        json!(METHOD).to_string(),
        String::new(),
    ] {
        assert!(!handled(&body) && !is_watch(body.as_bytes()), "{body}");
    }
}

#[test]
fn a_full_pool_refuses_like_the_registry() {
    let registry = Arc::new(Registry::default());
    let slots: Vec<_> = (0..MAX_WATCHES)
        .map(|_| registry.open(RouteHandle::detached(1, 1)).ok().flatten())
        .collect();
    let Err(HandlerOutcome::Error { code, message }) = registry.open(RouteHandle::detached(1, 1))
    else {
        panic!("the limit is reached");
    };
    let refused = limit_reached();
    assert_eq!((refused.code, refused.message), (code, message));
    assert_eq!(slots.iter().flatten().count(), MAX_WATCHES);
    assert_eq!(request_pools().long_held_limit(), Some(SLOTS));
}
