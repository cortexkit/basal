use std::sync::mpsc;

use serde_json::json;
use subc_protocol::{FrameType, RouteTarget};

use super::*;
use crate::transport::tests::with_reply_frames;

const BUDGET: Duration = Duration::from_secs(5);
const NAMED_ID: &str = "9f8405f81a72fafbba4d45fb33404834";

fn cases() -> Value {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/replacement-v1/cases.json"
    ))
    .unwrap();
    assert_eq!(vectors["version"], "replacement-v1");
    vectors
}

fn studio(state: State) -> Replacement {
    Replacement {
        id: NAMED_ID.into(),
        at_ms: 1798286400000,
        by: Some("Studio".into()),
        state,
    }
}

struct ReadReply(Result<Value, WireError>);

impl Transport for ReadReply {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("a local read needs no catalog lookup")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("the read must have a deadline")
    }

    fn replacement_read(&self, timeout: Duration) -> Result<Value, WireError> {
        assert_eq!(timeout, BUDGET);
        self.0.clone()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("a local read does not call a tool")
    }
}

#[test]
fn replays_each_bare_read_response_as_a_standalone_answer() {
    let vectors = cases();
    let reads: Vec<_> = vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["request"]["method"] == READ)
        .collect();
    let expected = [
        ("read_null", None),
        ("read_replaced_named", Some(studio(State::Replaced))),
        // A kept row can be the first answer, without any previously observed notice.
        ("read_kept", Some(studio(State::Kept))),
        (
            "read_replaced_without_name",
            Some(Replacement {
                id: "742033eb583fa53b346977c61420e9c3".into(),
                at_ms: 1798286460000,
                by: None,
                state: State::Replaced,
            }),
        ),
    ];
    assert_eq!(reads.len(), expected.len());
    for (case, (name, expected)) in reads.into_iter().zip(expected) {
        assert_eq!(case["name"], name);
        with_read_reply(&case["request"], response_frame(&case["reply"]), |result| {
            assert_eq!(result, Ok(expected), "{name}")
        });
    }
}

fn response_frame(body: &Value) -> (FrameType, Vec<u8>) {
    (FrameType::Response, serde_json::to_vec(body).unwrap())
}

fn with_read_reply(
    request: &Value,
    frame: (FrameType, Vec<u8>),
    check: impl FnOnce(Result<Option<Replacement>, WireError>),
) {
    with_reply_frames(
        None,
        BUDGET,
        |_, _| {},
        move |body| (body["method"] == "callosum.replacement_read").then(|| vec![frame.clone()]),
        |transport, opens, calls, _| {
            check(read(transport.as_ref(), BUDGET));
            let opens = opens.lock().unwrap();
            assert_eq!(opens.len(), 1, "{opens:?}");
            assert_eq!(
                opens[0]["target"],
                serde_json::to_value(RouteTarget::ManagementSurface {
                    module_id: "callosum".into(),
                })
                .unwrap()
            );
            assert!(opens[0].get("scope").is_none_or(Value::is_null));
            let calls = calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(channel, _)| *channel != 0)
                    .map(|(_, body)| body)
                    .collect::<Vec<_>>(),
                [request]
            );
        },
    );
}

#[test]
fn read_preserves_the_daemons_not_ready_error_frame() {
    with_read_reply(
        &json!({"method": "callosum.replacement_read", "params": {}}),
        not_ready_frame(),
        |result| assert_eq!(result, Err(not_ready())),
    );
}

#[test]
fn read_rejects_a_management_result_envelope() {
    with_read_reply(
        &json!({"method": "callosum.replacement_read", "params": {}}),
        response_frame(&json!({"result": {"replacement": null}})),
        |result| {
            assert!(
                matches!(result, Err(WireError::Unreadable(_))),
                "{result:?}"
            )
        },
    );
}

#[test]
fn read_budget_includes_route_open() {
    let (entered, opening) = mpsc::sync_channel(1);
    let (release, paused) = tokio::sync::oneshot::channel();
    with_reply_frames(
        Some((entered, paused)),
        BUDGET,
        |_, _| {},
        |_| None,
        |transport, _, calls, _| {
            let (finished, done) = mpsc::sync_channel(1);
            let reader = transport.clone();
            let thread = std::thread::spawn(move || {
                let result = read(reader.as_ref(), Duration::from_millis(500));
                finished.send(result).unwrap();
            });
            let opened = opening.recv_timeout(Duration::from_secs(2));
            let result = done.recv_timeout(Duration::from_secs(2));
            release.send(()).unwrap();
            thread.join().unwrap();
            opened.expect("the replacement read started opening its route");
            assert!(
                matches!(
                    result,
                    Ok(Err(WireError::TimedOut(_) | WireError::NeverSent(_)))
                ),
                "the read must fail before the daemon answers the route open: {result:?}"
            );
            // A complete call after release proves the connection is still usable
            // and the ordinary bounded helper still unwraps management results.
            assert_eq!(
                transport.management_with_timeout("callosum", "echo", json!({"ok": true}), BUDGET),
                Ok(json!({"ok": true}))
            );
            assert!(
                !calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, body)| body["method"] == READ)
            );
        },
    );
}

fn not_ready() -> WireError {
    WireError::RefusedDetails {
        code: "fed_not_ready".into(),
        message: "replacement store is not open".into(),
        detail: json!({"reason": "store_unavailable"}),
    }
}

#[test]
fn preserves_read_errors_and_defaults_to_no_subscription() {
    for error in [
        not_ready(),
        WireError::TimedOut("budget exhausted".into()),
        WireError::NeverSent("connection unavailable".into()),
        WireError::Unreadable("invalid management envelope".into()),
    ] {
        let transport = ReadReply(Err(error.clone()));
        assert_eq!(read(&transport, BUDGET), Err(error));
        assert!(matches!(
            transport.open_replacement_watch(),
            Err(WireError::NeverSent(_))
        ));
    }
}

fn assert_unreadable(body: Value) {
    let notice = serde_json::to_vec(&body).unwrap();
    assert!(
        matches!(
            read(&ReadReply(Ok(body.clone())), BUDGET),
            Err(WireError::Unreadable(_))
        ),
        "{body}"
    );
    assert!(
        matches!(decode_notice(&notice), Err(WireError::Unreadable(_))),
        "{body}"
    );
}

#[test]
fn rejects_malformed_read_bodies_and_watch_notices() {
    for body in [
        Value::Null,
        json!([]),
        json!({}),
        json!({"replacement": []}),
        json!({"replacement": {}}),
    ] {
        assert_unreadable(body);
    }
    let good = cases()["watch"]["notices"][1].clone();
    for field in ["id", "at_ms", "state"] {
        let mut bad = good.clone();
        bad["replacement"].as_object_mut().unwrap().remove(field);
        assert_unreadable(bad);
    }
    for (field, invalid) in [
        ("id", json!(123)),
        ("id", json!("0")),
        ("id", json!(NAMED_ID.to_ascii_uppercase())),
        ("id", json!("g0000000000000000000000000000000")),
        ("at_ms", json!(-1)),
        ("at_ms", json!(1.5)),
        ("at_ms", json!(i64::MAX as u64 + 1)),
        ("at_ms", json!("1798286400000")),
        ("state", json!("unknown")),
        ("state", Value::Null),
        ("by", json!(false)),
        ("by", Value::Null),
    ] {
        let mut bad = good.clone();
        bad["replacement"][field] = invalid;
        assert_unreadable(bad);
    }
    assert!(matches!(decode_notice(b"{"), Err(WireError::Unreadable(_))));
}

#[test]
fn ignores_additive_members_and_accepts_nonnegative_i64_bounds() {
    for at_ms in [0, i64::MAX] {
        let body = json!({
            "other": null,
            "replacement": {
                "id": NAMED_ID, "at_ms": at_ms, "by": "Studio", "state": "kept",
                "extra": ["additive"]
            }
        });
        let expected = Some(Replacement {
            at_ms,
            ..studio(State::Kept)
        });
        let notice = serde_json::to_vec(&body).unwrap();
        assert_eq!(read(&ReadReply(Ok(body)), BUDGET), Ok(expected.clone()));
        assert_eq!(decode_notice(&notice), Ok(expected));
    }
}

fn with_watch_frames(
    frames: Vec<(FrameType, Vec<u8>)>,
    check: impl FnOnce(Box<dyn Subscription>) + Send + 'static,
) {
    with_reply_frames(
        None,
        BUDGET,
        |_, _| {},
        move |body| (body["method"] == WATCH).then(|| frames.clone()),
        |transport, opens, calls, _| {
            let (finished, done) = mpsc::channel::<()>();
            let waiter = std::thread::spawn(move || {
                check(transport.open_replacement_watch().unwrap());
                drop(finished);
            });
            assert_ne!(
                done.recv_timeout(2 * BUDGET),
                Err(mpsc::RecvTimeoutError::Timeout),
                "replacement watch did not finish"
            );
            waiter.join().unwrap();

            let opens = opens.lock().unwrap();
            let target = serde_json::to_value(RouteTarget::ManagementSurface {
                module_id: "callosum".into(),
            })
            .unwrap();
            let [(index, open)] = opens
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry["target"] == target)
                .collect::<Vec<_>>()[..]
            else {
                panic!("expected one local Callosum management route: {opens:?}");
            };
            assert!(open.get("scope").is_none_or(Value::is_null));
            let calls = calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(channel, _)| usize::from(*channel) == 11 + index)
                    .map(|(_, body)| body.clone())
                    .collect::<Vec<_>>(),
                [cases()["watch"]["request"].clone()]
            );
        },
    );
}

fn not_ready_frame() -> (FrameType, Vec<u8>) {
    (
        FrameType::Error,
        serde_json::to_vec(&json!({
            "code": "fed_not_ready",
            "message": "replacement store is not open",
            "detail": {"reason": "store_unavailable"}
        }))
        .unwrap(),
    )
}

#[test]
fn replays_watch_notices_and_preserves_a_later_refusal() {
    let vectors = cases();
    let notices = vectors["watch"]["notices"].as_array().unwrap();
    let frames = notices
        .iter()
        .map(|body| (FrameType::StreamData, serde_json::to_vec(body).unwrap()))
        .chain([not_ready_frame()])
        .collect();
    with_watch_frames(frames, |mut subscription| {
        let (_stop, mut receiver) = watch::channel(false);
        for expected in [
            None,
            Some(studio(State::Replaced)),
            Some(studio(State::Kept)),
        ] {
            assert_eq!(subscription.next(&mut receiver), Ok(Next::Notice(expected)));
        }
        assert_eq!(subscription.next(&mut receiver), Err(not_ready()));
    });
}

#[test]
fn watch_refusal_before_any_notice_is_not_null() {
    with_watch_frames(vec![not_ready_frame()], |mut subscription| {
        let (_stop, mut receiver) = watch::channel(false);
        assert_eq!(subscription.next(&mut receiver), Err(not_ready()));
    });
}

#[test]
fn watch_rejects_malformed_stream_data() {
    with_watch_frames(
        vec![(FrameType::StreamData, b"{}".to_vec())],
        |mut subscription| {
            let (_stop, mut receiver) = watch::channel(false);
            assert!(matches!(
                subscription.next(&mut receiver),
                Err(WireError::Unreadable(_))
            ));
        },
    );
}

#[test]
fn watch_end_is_not_a_null_notice() {
    with_watch_frames(vec![(FrameType::StreamEnd, vec![])], |mut subscription| {
        let (_stop, mut receiver) = watch::channel(false);
        assert!(matches!(
            subscription.next(&mut receiver),
            Err(WireError::Unknown(_))
        ));
    });
}

#[test]
fn watch_stops_on_cancellation_even_when_the_stream_stays_open() {
    with_watch_frames(
        vec![(FrameType::StreamData, br#"{"replacement":null}"#.to_vec())],
        |mut subscription| {
            let (stop, mut receiver) = watch::channel(false);
            assert_eq!(subscription.next(&mut receiver), Ok(Next::Notice(None)));
            stop.send(true).unwrap();
            assert_eq!(subscription.next(&mut receiver), Ok(Next::Stop));

            let (stop, mut receiver) = watch::channel(false);
            drop(stop);
            assert_eq!(subscription.next(&mut receiver), Ok(Next::Stop));
        },
    );
}
