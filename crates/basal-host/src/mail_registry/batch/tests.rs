use super::*;
use crate::catalog_snapshot::CatalogSnapshot;
use crate::mail_registry::Source;
use crate::test_support::logs::CapturedLogs;
use crate::transport::decode_response;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BUDGET: Duration = Duration::from_secs(5);
const FIRST: Request<'_> = from_position(None);
const DISCARD: Request<'_> = Request::FromPosition {
    accepted_position: None,
    discard_batch_ref: Some("batch-a"),
};

const fn from_position(position: Option<&str>) -> Request<'_> {
    Request::FromPosition {
        accepted_position: position,
        discard_batch_ref: None,
    }
}

fn assignment(source: Source, revision: u64) -> Assignment {
    Assignment {
        agent_id: "agent-unneeded".into(),
        assignment_id: "assignment-1".into(),
        revision,
        address: "synthetic@example.test".into(),
        source,
        computer_id: "computer-unneeded".into(),
        module_id: match source {
            Source::AppleMail => "cerebellum".into(),
            Source::Gmail => "plexus".into(),
        },
    }
}

struct Peer {
    catalog: Option<Arc<CatalogSnapshot>>,
    reply: Result<Value, WireError>,
    calls: Mutex<Vec<(String, String, Value, Duration)>>,
}

impl Peer {
    fn new(module: &str, envelope: Value) -> Self {
        Self {
            catalog: Some(catalog(json!({
                "module_id":module, "state":"running", "capabilities":{"provides":["mail-source/v1"]}
            }))),
            reply: decode_response(&serde_json::to_vec(&envelope).unwrap(), true),
            calls: Mutex::default(),
        }
    }

    fn assert_call(&self, module: &str, params: Value) {
        let calls = self.calls.lock().unwrap();
        let [(target, method, sent, timeout)] = calls.as_slice() else {
            panic!("expected one bounded management call, got {}", calls.len());
        };
        assert_eq!(target, module);
        assert_eq!(method, "mail.next_batch");
        assert_eq!(sent, &params);
        assert!(!timeout.is_zero() && *timeout <= BUDGET);
    }
}

fn catalog(module: Value) -> Arc<CatalogSnapshot> {
    CatalogSnapshot::from_value(json!({"modules":[module]})).unwrap()
}

impl Transport for Peer {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.catalog.clone()
    }

    fn catalog(&self) -> Result<Value, WireError> {
        panic!("batch uses only the cached catalog")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("batch uses bounded management")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), method.into(), params, timeout));
        self.reply.clone()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("batch is a management operation")
    }
}

fn run(peer: &Peer, assignment: &Assignment, request: &Request<'_>) -> Result<Outcome, Error> {
    next_batch(peer, assignment, request, Instant::now() + BUDGET)
}

fn ordinary_params(revision: &str, position: Option<&str>) -> Value {
    json!({"assignment_id":"assignment-1","revision":revision,"accepted_position":position})
}

fn batch_result(position: &str, batch_ref: &str, count: u32, checked_at_ms: u64) -> Value {
    json!({
        "outcome":"batch", "position":position, "batch_ref":batch_ref,
        "count":count, "checked_at_ms":checked_at_ms,
    })
}

fn batch(position: &str, batch_ref: &str, count: u32, checked_at_ms: u64) -> Outcome {
    Outcome::Batch {
        position: position.into(),
        batch_ref: batch_ref.into(),
        count,
        checked_at_ms,
    }
}

fn nothing(position: Option<&str>, more: bool) -> Outcome {
    Outcome::Nothing {
        position: position.map(str::to_owned),
        more,
    }
}

fn changed(revision: u64) -> Outcome {
    Outcome::Changed {
        revision,
        position: "pos-7".into(),
        batch_ref: "batch-a".into(),
    }
}

fn wait_result(state: Value) -> Value {
    json!({"outcome":"not_now","state":state})
}

struct Example {
    name: &'static str,
    request: Request<'static>,
    params: Value,
    envelope: Value,
    expected: Result<Outcome, Error>,
}

fn result(
    name: &'static str,
    request: Request<'static>,
    params: Value,
    body: Value,
    expected: Outcome,
) -> Example {
    Example {
        name,
        request,
        params,
        envelope: json!({"result":body}),
        expected: Ok(expected),
    }
}

fn examples(source: Source, module: &str, examples: impl IntoIterator<Item = Example>) {
    for example in examples {
        let revision = example.params["revision"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let peer = Peer::new(module, example.envelope);
        let actual = run(&peer, &assignment(source, revision), &example.request);
        assert!(actual == example.expected, "{}", example.name);
        peer.assert_call(module, example.params);
    }
}

const FIRST_CHECK: u64 = 1_798_586_540_000;
const APPLE_REPLACEMENT_CHECK: u64 = 1_798_586_840_000;
const EDIT_CHECK: u64 = 1_798_587_140_000;

fn discard_params() -> Value {
    json!({"assignment_id":"assignment-1","revision":"7","accepted_position":null,
           "discard_batch_ref":"batch-a"})
}

fn changed_result(revision: Option<&str>) -> Value {
    let mut body = json!({"outcome":"not_now", "state":{"code":"batch_changed"},
                         "position":"pos-7", "batch_ref":"batch-a"});
    if let Some(revision) = revision {
        body["state"]["revision"] = json!(revision);
    }
    body
}

fn stale(name: &'static str, message: &str, not_sent: bool) -> Example {
    let mut error = json!({"code":"assignment_not_current", "message":message});
    if not_sent {
        error["transmission"] = json!("not_sent");
    }
    Example {
        name,
        request: FIRST,
        params: ordinary_params("6", None),
        envelope: json!({"error":error}),
        expected: Err(Error::AssignmentNotCurrent),
    }
}

fn first_result(name: &'static str) -> Example {
    result(
        name,
        FIRST,
        ordinary_params("7", None),
        batch_result("pos-7", "batch-a", 2, FIRST_CHECK),
        batch("pos-7", "batch-a", 2, FIRST_CHECK),
    )
}

#[test]
fn apple_management_examples() {
    examples(
        Source::AppleMail,
        "cerebellum",
        [
            first_result("first"),
            first_result("first-repeat"),
            result(
                "changed",
                FIRST,
                ordinary_params("7", None),
                changed_result(None),
                changed(7),
            ),
            result(
                "closed-without-acceptance",
                DISCARD,
                discard_params(),
                batch_result("pos-8", "batch-b", 1, APPLE_REPLACEMENT_CHECK),
                batch("pos-8", "batch-b", 1, APPLE_REPLACEMENT_CHECK),
            ),
            result(
                "advance",
                from_position(Some("pos-8")),
                ordinary_params("7", Some("pos-8")),
                json!({"outcome":"nothing", "position":"pos-9", "more":true}),
                nothing(Some("pos-9"), true),
            ),
            result(
                "at-end",
                from_position(Some("pos-9")),
                ordinary_params("7", Some("pos-9")),
                json!({"outcome":"nothing", "position":"pos-9", "more":false}),
                nothing(Some("pos-9"), false),
            ),
            result(
                "lost-position",
                from_position(Some("pos-lost")),
                ordinary_params("7", Some("pos-lost")),
                wait_result(json!({"code":"position_reset"})),
                Outcome::PositionReset,
            ),
            result(
                "mail-closed",
                from_position(Some("pos-9")),
                ordinary_params("7", Some("pos-9")),
                wait_result(json!({"code":"mail_closed"})),
                Outcome::Wait,
            ),
            stale(
                "wrong-revision",
                "Read the current assignment before checking this address.",
                false,
            ),
        ],
    );
}

// These recordings use synthetic messages and stable substitutes for opaque
// references. Identical requests can have different replies after a restart.
fn replay(
    source: Source,
    recordings: &str,
    count: usize,
    expected: impl Fn(&str) -> Result<Outcome, Error>,
) {
    let mut cases = std::collections::HashSet::new();
    for line in recordings.lines() {
        let (name, params, envelope): (String, Value, Value) = serde_json::from_str(line).unwrap();
        let peer = Peer::new(source.module_id(), envelope);
        let revision = params["revision"].as_str().unwrap().parse().unwrap();
        let mut route = assignment(source, revision);
        route.assignment_id = params["assignment_id"].as_str().unwrap().into();
        let request = match params.get("settle_previous") {
            Some(old) => Request::SettlePrevious {
                revision: old["revision"].as_str().unwrap().parse().unwrap(),
                position: old["position"].as_str().unwrap(),
                batch_ref: old["batch_ref"].as_str().unwrap(),
                disposition: match old["disposition"].as_str().unwrap() {
                    "accepted" => Disposition::Accepted,
                    "discard" => Disposition::Discard,
                    _ => panic!("unknown settlement"),
                },
            },
            None => Request::FromPosition {
                accepted_position: params["accepted_position"].as_str(),
                discard_batch_ref: params["discard_batch_ref"].as_str(),
            },
        };
        assert!(run(&peer, &route, &request) == expected(&name), "{name}");
        peer.assert_call(source.module_id(), params);
        assert!(cases.insert(name));
    }
    assert_eq!(cases.len(), count);
}

#[test]
fn gmail_handler_replies_and_repeated_settlements() {
    replay(
        Source::Gmail,
        include_str!("gmail.jsonl"),
        16,
        |name| match name {
            "batch" | "batch-repeated" => Ok(batch("opaque-4", "opaque-3", 2, 1_798_586_160_000)),
            "batch-discarded" => Ok(batch("opaque-8", "opaque-7", 1, 1_798_586_160_000)),
            "nothing" => Ok(nothing(Some("opaque-8"), false)),
            "position-reset" | "expired-proof" => Ok(Outcome::PositionReset),
            "not-now" => Ok(Outcome::Wait),
            "stale-revision" => Err(Error::AssignmentNotCurrent),
            "settlement-refused" => Err(Error::SettlementRefused),
            "batch-changed" => Ok(Outcome::Changed {
                revision: 7,
                position: "opaque-4".into(),
                batch_ref: "opaque-3".into(),
            }),
            "edited-twice" | "wrong-old-reference" => Ok(Outcome::Changed {
                revision: 7,
                position: "opaque-11".into(),
                batch_ref: "opaque-10".into(),
            }),
            "delivered" | "delivered-repeat" => Ok(nothing(None, false)),
            "withdrawn-or-closed" | "withdrawn-or-closed-repeat" => {
                Ok(batch("opaque-15", "opaque-14", 1, 1_798_586_160_000))
            }
            _ => panic!("unexpected case: {name}"),
        },
    );
}

#[test]
fn apple_saved_state_and_repeated_settlements() {
    replay(Source::AppleMail, include_str!("apple.jsonl"), 15, |name| {
        let changed = |revision, position: &str, reference: &str| {
            Ok(Outcome::Changed {
                revision,
                position: position.into(),
                batch_ref: reference.into(),
            })
        };
        match name {
            "edited-twice" | "wrong-old-reference" => changed(7, "opaque-2", "opaque-1"),
            "delivered" | "delivered-repeat" => Ok(nothing(None, false)),
            "withdrawn-or-closed" | "withdrawn-or-closed-repeat" | "known" => {
                Ok(batch("opaque-4", "opaque-3", 1, 1_798_587_140_000))
            }
            "unrecognized" => Err(Error::SettlementRefused),
            "other" => changed(8, "opaque-6", "opaque-5"),
            "lost" | "expired-proof" => Ok(Outcome::PositionReset),
            "same-revision-change" => changed(9, "opaque-8", "opaque-7"),
            "same-revision-discard" => Ok(batch("opaque-10", "opaque-9", 1, 1_798_587_140_000)),
            "same-revision-delivered" => Ok(nothing(Some("opaque-10"), false)),
            "source-unavailable" => Ok(Outcome::Wait),
            _ => panic!("unexpected case: {name}"),
        }
    });
}

fn settlement(batch_ref: &str, disposition: Disposition) -> Request<'_> {
    Request::SettlePrevious {
        revision: 7,
        position: "pos-7",
        batch_ref,
        disposition,
    }
}

fn settlement_params(batch_ref: &str, disposition: &str) -> Value {
    json!({"assignment_id":"assignment-1", "revision":"9", "accepted_position":null,
           "settle_previous":{"revision":"7", "position":"pos-7", "batch_ref":batch_ref,
                              "disposition":disposition}})
}

#[test]
fn apple_edit_examples() {
    let delivered = |name| {
        result(
            name,
            settlement("batch-a", Disposition::Accepted),
            settlement_params("batch-a", "accepted"),
            json!({"outcome":"nothing", "position":null, "more":false}),
            nothing(None, false),
        )
    };
    let discarded = |name| {
        result(
            name,
            settlement("batch-a", Disposition::Discard),
            settlement_params("batch-a", "discard"),
            batch_result("pos-9", "batch-c", 1, EDIT_CHECK),
            batch("pos-9", "batch-c", 1, EDIT_CHECK),
        )
    };
    examples(
        Source::AppleMail,
        "cerebellum",
        [
            result(
                "edited-twice",
                FIRST,
                ordinary_params("9", None),
                changed_result(Some("7")),
                changed(7),
            ),
            result(
                "wrong-old-reference",
                settlement("batch-other", Disposition::Discard),
                settlement_params("batch-other", "discard"),
                changed_result(Some("7")),
                changed(7),
            ),
            delivered("delivered"),
            delivered("delivered-repeat"),
            discarded("withdrawn-or-closed"),
            discarded("withdrawn-or-closed-repeat"),
            result(
                "expired-proof",
                FIRST,
                ordinary_params("9", None),
                wait_result(json!({"code":"position_reset"})),
                Outcome::PositionReset,
            ),
        ],
    );
}

#[test]
fn unavailable_never_sends_without_catalog_proof_or_time() {
    let assignment = assignment(Source::Gmail, 7);
    let mut peer = Peer::new(
        "plexus",
        json!({"result":wait_result(json!({"code":"starting"}))}),
    );
    for snapshot in [
        None,
        Some(catalog(json!({"module_id":"plexus", "state":"running"}))),
        Some(catalog(json!({"module_id":"cerebellum", "state":"running",
                            "capabilities":{"provides":["mail-source/v1"]}}))),
        Some(catalog(json!({"module_id":"plexus", "state":"disabled",
                            "capabilities":{"provides":["mail-source/v1"]}}))),
    ] {
        peer.catalog = snapshot;
        assert_eq!(
            run(&peer, &assignment, &FIRST).err(),
            Some(Error::Unavailable)
        );
    }
    assert!(peer.calls.lock().unwrap().is_empty());

    let peer = Peer::new(
        "plexus",
        json!({"result":wait_result(json!({"code":"starting"}))}),
    );
    assert_eq!(
        next_batch(&peer, &assignment, &FIRST, Instant::now()).err(),
        Some(Error::Unavailable)
    );
    let mut assignment = assignment;
    assignment.module_id = "cerebellum".into();
    assert_eq!(
        run(&peer, &assignment, &FIRST).err(),
        Some(Error::Unavailable)
    );
    assert!(peer.calls.lock().unwrap().is_empty());
}

#[test]
fn bad_request_identifiers_and_non_earlier_settlements_never_send() {
    let mut assignment = assignment(Source::Gmail, 7);
    let peer = Peer::new(
        "plexus",
        json!({"result":wait_result(json!({"code":"starting"}))}),
    );
    let too_long = "a".repeat(257);
    for request in [
        from_position(Some("")),
        from_position(Some(&too_long)),
        Request::FromPosition {
            accepted_position: None,
            discard_batch_ref: Some("not ascii é"),
        },
        settlement("batch-a", Disposition::Accepted),
        Request::SettlePrevious {
            revision: 8,
            position: "pos-a",
            batch_ref: "batch-a",
            disposition: Disposition::Discard,
        },
        Request::SettlePrevious {
            revision: 6,
            position: "pos\ntwo",
            batch_ref: "batch-a",
            disposition: Disposition::Discard,
        },
        Request::SettlePrevious {
            revision: 6,
            position: "pos-a",
            batch_ref: "",
            disposition: Disposition::Discard,
        },
    ] {
        assert_eq!(
            run(&peer, &assignment, &request).err(),
            Some(Error::InvalidRequest)
        );
    }
    assignment.assignment_id = "bad id".into();
    assert_eq!(
        run(&peer, &assignment, &FIRST).err(),
        Some(Error::InvalidRequest)
    );
    assert!(peer.calls.lock().unwrap().is_empty());
}

fn invalid_reply(request: &Request<'_>, body: Value) {
    let peer = Peer::new("plexus", json!({"result":body}));
    assert_eq!(
        run(&peer, &assignment(Source::Gmail, 9), request).err(),
        Some(Error::InvalidReply)
    );
    assert_eq!(peer.calls.lock().unwrap().len(), 1);
}

#[test]
fn malformed_results_cannot_advance_or_reuse_a_reference() {
    let valid_batch = batch_result("pos-7", "batch-a", 2, FIRST_CHECK);
    for (field, bad) in [
        ("position", Value::Null),
        ("position", json!(" ")),
        ("batch_ref", json!("")),
        ("batch_ref", json!("a".repeat(257))),
        ("count", json!(0)),
        ("count", json!(10_000)),
        ("count", json!(-1)),
        ("count", json!(4_294_967_296_u64)),
        ("count", json!(1.5)),
        ("count", json!("1")),
        ("checked_at_ms", json!(-1)),
        ("checked_at_ms", json!(253_402_300_800_000_u64)),
        ("checked_at_ms", json!(u64::MAX)),
        ("checked_at_ms", json!("1798586540000")),
        ("state", json!({"code":"ok"})),
        ("more", json!(false)),
    ] {
        let mut malformed = valid_batch.clone();
        malformed[field] = bad;
        invalid_reply(&FIRST, malformed);
    }
    invalid_reply(&from_position(Some("pos-7")), valid_batch.clone());
    invalid_reply(&DISCARD, valid_batch.clone());
    invalid_reply(
        &settlement("batch-a", Disposition::Discard),
        batch_result("pos-9", "batch-a", 2, FIRST_CHECK),
    );
    invalid_reply(
        &settlement("other-batch", Disposition::Accepted),
        batch_result("pos-7", "new-batch", 1, FIRST_CHECK),
    );
    invalid_reply(
        &settlement("batch-a", Disposition::Accepted),
        json!({"outcome":"nothing", "position":"pos-7", "more":false}),
    );
    invalid_reply(
        &from_position(Some("pos-7")),
        json!({"outcome":"nothing", "position":"pos-7", "more":true}),
    );
    invalid_reply(
        &from_position(Some("pos-7")),
        json!({"outcome":"nothing", "position":null, "more":false}),
    );
    for malformed in [
        json!({"outcome":"nothing", "position":null, "more":true}),
        json!({"outcome":"nothing", "position":null, "more":false, "batch_ref":"batch-a"}),
        json!({"outcome":"nothing", "more":false}),
        json!({"outcome":"nothing", "position":"pos-7", "more":"false"}),
        json!({"outcome":"batch", "position":"pos-7", "batch_ref":"batch-a", "count":2}),
        json!({"outcome":"new-result"}),
        json!(["nothing", null, false]),
    ] {
        invalid_reply(&FIRST, malformed);
    }
}

#[test]
fn batch_count_and_checked_time_include_their_endpoints() {
    let assignment = assignment(Source::Gmail, 7);
    for (count, time) in [(1, 0), (9_999, 253_402_300_799_999)] {
        let body = batch_result("pos-7", "batch-a", count, time);
        let peer = Peer::new("plexus", json!({"result":body}));
        assert!(run(&peer, &assignment, &FIRST) == Ok(batch("pos-7", "batch-a", count, time)));
    }
}

#[test]
fn a_refused_settlement_is_not_an_outage_or_a_caller_refusal() {
    let assignment = assignment(Source::AppleMail, 9);
    let peer = Peer::new(
        "cerebellum",
        json!({"error":{"code":"settlement_refused","message":"The old batch is no longer pending."}}),
    );
    let request = settlement("batch-a", Disposition::Discard);
    assert_eq!(
        run(&peer, &assignment, &request).err(),
        Some(Error::SettlementRefused)
    );
    peer.assert_call("cerebellum", settlement_params("batch-a", "discard"));
    assert_eq!(run(&peer, &assignment, &FIRST).err(), Some(Error::Refused));
}

#[test]
fn malformed_waits_do_not_fall_back_to_the_current_revision() {
    for bad in [
        Value::Null,
        json!(7),
        json!(""),
        json!("07"),
        json!("+7"),
        json!("-1"),
        json!("18446744073709551616"),
        json!("9"),
        json!("10"),
    ] {
        let mut malformed = changed_result(None);
        malformed["state"]["revision"] = bad;
        invalid_reply(&FIRST, malformed);
    }
    for malformed in [
        wait_result(json!({"code":"batch_changed"})),
        wait_result(json!({"code":"starting", "revision":"7"})),
        wait_result(json!({"code":"position_reset", "revision":null})),
        wait_result(json!(["starting"])),
        wait_result(json!({"code":""})),
        wait_result(json!({"code":42})),
        json!({"outcome":"not_now", "state":{"code":"batch_changed"}, "position":null, "batch_ref":"batch-a"}),
        json!({"outcome":"not_now", "state":{"code":"starting"}, "batch_ref":"batch-a"}),
        json!({"outcome":"not_now", "state":{"code":"starting"}, "position":null}),
        json!({"outcome":"not_now", "state":{"code":"position_reset"}, "position":"pos-7"}),
    ] {
        invalid_reply(&FIRST, malformed);
    }
}

#[test]
fn envelope_refusals_and_wait_details_do_not_escape_or_get_retried() {
    let assignment = assignment(Source::Gmail, 7);
    let logs = CapturedLogs::new();
    assert!(tracing::enabled!(tracing::Level::DEBUG));

    let sensitive = "synthetic payload never logged";
    let body = wait_result(json!({"code":"unknown_provider_state", "message":sensitive,
                                  "detail":{"account_name":sensitive}}));
    let peer = Peer::new("plexus", json!({"result":body}));
    assert!(run(&peer, &assignment, &FIRST) == Ok(Outcome::Wait));
    peer.assert_call("plexus", ordinary_params("7", None));

    for (envelope, expected) in [
        (
            json!({"error":{"code":"caller_not_allowed", "message":sensitive, "detail":{"subject":sensitive}}}),
            Error::Refused,
        ),
        (
            json!({"error":{"code":"assignment_not_current", "message":sensitive, "detail":{"subject":sensitive}}}),
            Error::AssignmentNotCurrent,
        ),
        (
            json!({"result":body, "error":{"code":"caller_not_allowed", "message":sensitive}}),
            Error::Refused,
        ),
        (json!({"result":body, "error":null}), Error::InvalidReply),
        (body, Error::InvalidReply),
        (
            json!({"type":"Response", "body":batch_result("pos-7", "batch-a", 2, FIRST_CHECK)}),
            Error::InvalidReply,
        ),
    ] {
        let peer = Peer::new("plexus", envelope);
        assert_eq!(run(&peer, &assignment, &FIRST).err(), Some(expected));
        peer.assert_call("plexus", ordinary_params("7", None));
    }

    let mut peer = Peer::new("plexus", Value::Null);
    peer.reply = Err(WireError::TimedOut(sensitive.into()));
    assert_eq!(
        run(&peer, &assignment, &FIRST).err(),
        Some(Error::Unavailable)
    );
    peer.assert_call("plexus", ordinary_params("7", None));
    assert!(logs.0.lock().unwrap().is_empty());
}
