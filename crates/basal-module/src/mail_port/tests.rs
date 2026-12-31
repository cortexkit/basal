use super::*;
use basal_core::mail_notices::{
    ActiveSnapshot, Assignment, Batch, CloseAnswer, Delivery, Disposition, ReadAnswer, Receipt,
    SnapshotAnswer, SnapshotVersion, Source, SourceAnswer, SourceRequest, SubmitAnswer,
    SubmitRequest, WithdrawDone, WithdrawRequest,
};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::transport::WireError;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::Mutex;

mod apple_recordings;

const LOCAL: &str = "01010101010101010101010101010101";
const FOREIGN: &str = "02020202020202020202020202020202";

type Step = (&'static str, &'static str, Value, Result<Value, WireError>);

#[derive(Default)]
struct Peer {
    catalog: Mutex<Option<Arc<CatalogSnapshot>>>,
    expected: Mutex<VecDeque<Step>>,
    timeouts: Mutex<Vec<Duration>>,
}

impl Peer {
    fn set_catalog(&self, modules: Value) {
        *self.catalog.lock().unwrap() =
            Some(CatalogSnapshot::from_value(json!({"modules": modules})).unwrap());
    }

    fn ready(&self) {
        self.set_catalog(json!([
            registry_entry("running", json!(["mail-assignments/v1"])),
            {"module_id":"prefrontal", "state":"running", "capabilities":{"provides":["mail-notices/v1"]}},
            {"module_id":"plexus", "state":"running", "capabilities":{"provides":["mail-source/v1"]}},
            {"module_id":"cerebellum", "state":"running", "capabilities":{"provides":["mail-source/v1"]}},
        ]));
    }

    fn expect_snapshot(&self, params: Value, result: Result<Value, WireError>) {
        self.expected
            .lock()
            .unwrap()
            .push_back(("entorhinal", "mail.active", params, result));
    }

    fn expect_batch(&self, module: &'static str, params: Value, result: Result<Value, WireError>) {
        self.expected
            .lock()
            .unwrap()
            .push_back((module, "mail.next_batch", params, result));
    }

    fn assert_done(&self) {
        assert!(self.expected.lock().unwrap().is_empty());
    }
}

impl Transport for Peer {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.catalog.lock().unwrap().clone()
    }

    fn catalog(&self) -> Result<Value, WireError> {
        panic!("mail uses the cached catalog")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("mail uses bounded management calls")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        let (target, operation, expected, reply) = self
            .expected
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected management call");
        assert_eq!((module, method, params), (target, operation, expected));
        assert!(!timeout.is_zero() && timeout <= Duration::from_secs(5));
        self.timeouts.lock().unwrap().push(timeout);
        reply
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("mail does not call tools")
    }
}

#[derive(Default)]
struct RecordingInbox {
    submissions: Vec<(Assignment, String, u32, i64, String)>,
    replies: VecDeque<Result<SubmitAnswer, Unavailable>>,
    reconciliations: Vec<Reconciliation>,
}

#[derive(Debug, PartialEq, Eq)]
enum Reconciliation {
    Read(String),
    Close(String),
    Withdraw(String, notices::Revision),
}

impl Inbox for RecordingInbox {
    fn submit(&mut self, request: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        self.submissions.push((
            request.assignment().clone(),
            request.batch_id().into(),
            request.count(),
            request.checked_at_ms(),
            request.reference().into(),
        ));
        self.replies.pop_front().expect("unexpected submit")
    }

    fn read(&mut self, batch_id: &str) -> Result<ReadAnswer, Unavailable> {
        self.reconciliations
            .push(Reconciliation::Read(batch_id.into()));
        Ok(ReadAnswer::Receipt(Receipt {
            accepted_at_ms: 100,
            delivery: Delivery::Waiting,
        }))
    }

    fn close(&mut self, batch_id: &str) -> Result<CloseAnswer, Unavailable> {
        self.reconciliations
            .push(Reconciliation::Close(batch_id.into()));
        Ok(CloseAnswer::Closed)
    }

    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        self.reconciliations.push(Reconciliation::Withdraw(
            request.assignment_id.into(),
            request.revision,
        ));
        Ok(WithdrawDone)
    }
}

fn registry_entry(state: &str, capabilities: Value) -> Value {
    json!({"module_id":"entorhinal", "state":state, "capabilities":{"provides":capabilities}})
}

fn port(peer: &Arc<Peer>) -> MailPort<RecordingInbox> {
    MailPort::new(peer.clone(), LOCAL.into(), RecordingInbox::default())
}

fn apple() -> Value {
    json!({"assignment_id":"rule-apple", "agent_id":"owner-a", "source":"apple_mail",
           "computer_id":LOCAL, "module_id":"cerebellum", "address":"apple@example.test", "revision":"9"})
}

fn gmail() -> Value {
    json!({"assignment_id":"rule-gmail", "agent_id":"owner-g", "source":"gmail",
           "computer_id":LOCAL, "module_id":"plexus", "address":"gmail@example.test", "revision":"7"})
}

fn page(assignments: impl IntoIterator<Item = Value>) -> Value {
    let rows: Vec<_> = assignments.into_iter().collect();
    json!({"assignments":rows, "residence_revision":"12", "log_position":"42", "sync_state":"current"})
}

fn current(port: &mut impl Port) -> ActiveSnapshot {
    let Ok(SnapshotAnswer::Current(snapshot)) = port.active_snapshot() else {
        panic!("expected a complete current snapshot");
    };
    snapshot
}

fn current_apple(peer: &Peer, port: &mut impl Port) -> Assignment {
    peer.expect_snapshot(json!({}), Ok(page([apple()])));
    current(port).assignments.remove(0)
}

fn params(id: &str, revision: &str, position: Option<&str>) -> Value {
    json!({"assignment_id":id, "revision":revision, "accepted_position":position})
}

fn source_read(assignment: &Assignment) -> SourceRequest<'_> {
    SourceRequest::read(assignment, None, None).unwrap()
}

fn frozen_batch() -> Batch {
    Batch {
        position: "position-new".into(),
        batch_ref: "ref-new".into(),
        count: 2,
        checked_at_ms: 100,
    }
}

fn submit<'a>(assignment: &'a Assignment, batch: &'a Batch) -> SubmitRequest<'a> {
    SubmitRequest::new("delivery-test", assignment, batch, 100).unwrap()
}

#[test]
fn complete_paged_snapshot_routes_both_sources_and_preserves_typed_submissions() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let cursor = json!({"agent_id":"owner-a", "assignment_id":"rule-apple"});
    let mut first = page([apple()]);
    first["next_cursor"] = cursor.clone();
    peer.expect_snapshot(json!({}), Ok(first));
    peer.expect_snapshot(json!({"cursor":cursor}), Ok(page([gmail()])));
    let snapshot = current(&mut port);
    assert_eq!(
        snapshot.version,
        SnapshotVersion {
            log_position: 42,
            residence_revision: 12
        }
    );
    let [apple, gmail] = snapshot.assignments.as_slice() else {
        panic!("expected both assignments");
    };
    assert_eq!(apple.identity.source, Source::AppleMail);
    assert_eq!(gmail.identity.source, Source::Gmail);
    assert_eq!(apple.identity.module_id, "cerebellum");
    assert_eq!(gmail.identity.module_id, "plexus");
    assert_eq!(gmail.identity.computer_id, LOCAL);
    assert_eq!(gmail.identity.agent_id, "owner-g");
    assert_eq!(gmail.address, "gmail@example.test");
    assert_eq!(gmail.revision, 7.into());
    {
        let timeouts = peer.timeouts.lock().unwrap();
        assert!(timeouts[1] < timeouts[0], "pages must share a deadline");
    }

    let mut read = params("rule-apple", "9", Some("position-known"));
    read["discard_batch_ref"] = json!("ref-discard");
    peer.expect_batch(
        "cerebellum",
        read,
        Ok(json!({"outcome":"nothing", "position":"position-next", "more":true})),
    );
    assert!(
        matches!(port.next_batch(SourceRequest::read(apple, Some("position-known"), Some("ref-discard")).unwrap()),
        Ok(SourceAnswer::Nothing { position: Some(position), more: true }) if position == "position-next")
    );
    peer.expect_batch("plexus", params("rule-gmail", "7", None), Ok(json!({"outcome":"batch", "position":"position-new", "batch_ref":"ref-new", "count":2, "checked_at_ms":100})));
    let Ok(SourceAnswer::Batch(batch)) = port.next_batch(source_read(gmail)) else {
        panic!("expected a batch");
    };
    assert_eq!(batch, frozen_batch());
    port.inbox.replies.extend([
        Ok(SubmitAnswer::EarlierWaiting {
            batch_id: "earlier-delivery".into(),
        }),
        Err(Unavailable),
    ]);
    assert!(
        matches!(port.submit(submit(gmail, &batch)), Ok(SubmitAnswer::EarlierWaiting { batch_id }) if batch_id == "earlier-delivery")
    );
    assert!(matches!(
        port.submit(submit(apple, &batch)),
        Err(Unavailable)
    ));
    let [
        (recorded_gmail, id, count, time, reference),
        (recorded_apple, ..),
    ] = port.inbox.submissions.as_slice()
    else {
        panic!("expected two typed submits");
    };
    assert!(recorded_gmail == gmail && recorded_apple == apple);
    assert_eq!(
        (id.as_str(), *count, *time, reference.as_str()),
        ("delivery-test", 2, 100, "ref-new")
    );
    peer.assert_done();
}

#[test]
fn lost_submission_is_reconciled_after_reopening_before_either_source_advances() {
    use crate::mail_inbox::MailInbox;
    use basal_core::mail_notices::{BatchTuple, Driver, batch_id};
    use basal_core::{Durability, Store};

    for (assignment, module) in [(gmail(), "plexus"), (apple(), "cerebellum")] {
        let home = tempfile::tempdir().unwrap();
        let open = || Store::open(home.path().join("store.db"), Durability::throwaway()).unwrap();
        let peer = Arc::new(Peer::default());
        peer.ready();
        let connect = || MailPort::new(peer.clone(), LOCAL.into(), MailInbox::new(peer.clone()));
        let key = assignment["assignment_id"].as_str().unwrap();
        let rev = assignment["revision"].as_str().unwrap();
        let inbox = |op, params, reply| {
            peer.expected
                .lock()
                .unwrap()
                .push_back(("prefrontal", op, params, reply));
        };
        let id = {
            let store = open();
            let mut driver = Driver::new(&store, LOCAL.into());
            let mut port = connect();
            peer.expect_snapshot(json!({}), Ok(page([assignment.clone()])));
            driver.step(&mut port, 100);
            let row = to_core(&port.assignments.as_ref().unwrap()[key]);
            let id = batch_id(
                &row.identity,
                BatchTuple {
                    revision: row.revision,
                    position: "position-new",
                    batch_ref: "ref-new",
                },
            );
            peer.expect_batch(
                module,
                params(key, rev, None),
                Ok(json!({"outcome":"batch", "count":2, "checked_at_ms":100,
                    "batch_ref":"ref-new", "position":"position-new"})),
            );
            inbox(
                "mail_notice.read",
                json!({"batch_id":id}),
                Ok(json!({"state":"unknown"})),
            );
            inbox(
                "mail_notice.submit",
                json!({"batch_id":id, "assignment_id":key, "revision":rev,
                    "address":assignment["address"], "source":assignment["source"],
                    "count":2, "checked_at_ms":100, "reference":"ref-new"}),
                Err(WireError::TimedOut("reply lost".into())),
            );
            for _ in 0..3 {
                assert!(driver.step(&mut port, 100).reports.is_empty());
            }
            peer.assert_done();
            id
        };

        // A lost submit reply is not permission to re-send. Only a delivered
        // receipt lets the next source read acknowledge the pending position.
        let store = open();
        let mut driver = Driver::new(&store, LOCAL.into());
        let mut port = connect();
        peer.expect_snapshot(json!({}), Ok(page([assignment.clone()])));
        inbox(
            "mail_notice.read",
            json!({"batch_id":id}),
            Ok(json!({"state":"delivered", "accepted_at_ms":101})),
        );
        peer.expect_batch(
            module,
            params(key, rev, Some("position-new")),
            Ok(json!({"outcome":"nothing", "position":"position-new", "more":false})),
        );
        for _ in 0..3 {
            let now = 101 + notices::NOTICE_INTERVAL_MS;
            assert!(driver.step(&mut port, now).reports.is_empty());
        }
        peer.assert_done();
    }
}

#[test]
fn every_assignment_field_must_match_before_source_or_submit_dispatch() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let assignment = current_apple(&peer, &mut port);
    let edits: [fn(&mut Assignment); 7] = [
        |row| row.identity.assignment_id = "other-rule".into(),
        |row| row.identity.agent_id = "other-owner".into(),
        |row| row.identity.source = Source::Gmail,
        |row| row.identity.computer_id = FOREIGN.into(),
        |row| row.identity.module_id = "plexus".into(),
        |row| row.revision = 8.into(),
        |row| row.address = "other@example.test".into(),
    ];
    for edit in edits {
        let mut row = assignment.clone();
        edit(&mut row);
        assert!(matches!(
            port.next_batch(source_read(&row)),
            Ok(SourceAnswer::StaleRevision)
        ));
        assert!(matches!(
            port.submit(submit(&row, &frozen_batch())),
            Ok(SubmitAnswer::AssignmentNotCurrent)
        ));
    }
    assert!(port.inbox.submissions.is_empty());
    peer.assert_done();
}

fn assert_no_authority(port: &mut impl Port, old: &Assignment) {
    assert!(matches!(
        port.next_batch(source_read(old)),
        Err(Unavailable)
    ));
    assert!(matches!(
        port.submit(submit(old, &frozen_batch())),
        Ok(SubmitAnswer::AssignmentsUnknown)
    ));
}

#[test]
fn failed_or_partial_refresh_never_preserves_or_installs_authority() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let cursor = json!({"agent_id":"owner-a", "assignment_id":"rule-apple"});
    let mut first = page([apple()]);
    first["next_cursor"] = cursor.clone();
    let mut moved = page([gmail()]);
    moved["residence_revision"] = json!("13");
    let mut stale = page([apple()]);
    stale["sync_state"] = json!("stale");
    let mut invalid = page([apple()]);
    invalid["assignments"][0]["module_id"] = json!("plexus");
    let mut foreign = page([apple()]);
    foreign["assignments"][0]["computer_id"] = json!(FOREIGN);
    for (first_page, next, stale) in [
        (Ok(stale), None, true),
        (Ok(first.clone()), Some(Ok(moved)), true),
        (
            Ok(first),
            Some(Err(WireError::TimedOut("test timeout".into()))),
            false,
        ),
        (Ok(invalid), None, false),
        (Ok(foreign), None, false),
    ] {
        let old = current_apple(&peer, &mut port);
        peer.expect_snapshot(json!({}), first_page);
        if let Some(next) = next {
            peer.expect_snapshot(json!({"cursor":cursor}), next);
        }
        let answer = port.active_snapshot();
        if stale {
            assert!(matches!(answer, Ok(SnapshotAnswer::Stale)));
        } else {
            assert!(matches!(answer, Err(Unavailable)));
        }
        assert_no_authority(&mut port, &old);
    }
    peer.assert_done();
}

#[test]
fn missing_catalog_proof_prevents_io_and_losing_registry_proof_clears_authority() {
    let peer = Arc::new(Peer::default());
    let mut port = port(&peer);
    assert!(matches!(port.active_snapshot(), Err(Unavailable)));
    peer.ready();
    let old = current_apple(&peer, &mut port);

    peer.set_catalog(json!([registry_entry(
        "running",
        json!(["mail-assignments/v1"])
    )]));
    assert!(matches!(
        port.next_batch(source_read(&old)),
        Err(Unavailable)
    ));

    for (state, capabilities) in [
        ("running", json!([])),
        ("disabled", json!(["mail-assignments/v1"])),
    ] {
        peer.set_catalog(json!([registry_entry(state, capabilities),
            {"module_id":"cerebellum", "state":"running", "capabilities":{"provides":["mail-assignments/v1", "mail-source/v1"]}}
        ]));
        assert!(matches!(port.active_snapshot(), Err(Unavailable)));
        assert_no_authority(&mut port, &old);
    }
    peer.assert_done();
}

fn wait(code: &str) -> Value {
    json!({"outcome":"not_now", "state":{"code":code}})
}

fn refused(code: &str) -> WireError {
    WireError::Refused {
        code: code.into(),
        message: "synthetic refusal".into(),
    }
}

#[test]
fn changed_batches_preserve_revision_and_only_earlier_tuples_are_settled() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let apple = current_apple(&peer, &mut port);

    for earlier in [false, true] {
        let mut reply = wait("batch_changed");
        reply["position"] = json!("position-old");
        reply["batch_ref"] = json!("ref-old");
        if earlier {
            reply["state"]["revision"] = json!("7");
        }
        peer.expect_batch("cerebellum", params("rule-apple", "9", None), Ok(reply));
        let Ok(SourceAnswer::BatchChanged(changed)) = port.next_batch(source_read(&apple)) else {
            panic!("expected a changed tuple");
        };
        assert_eq!(changed.previous_revision, earlier.then_some(7.into()));
        let tuple = changed.tuple(apple.revision).unwrap();
        assert_eq!(tuple.position, "position-old");
        assert_eq!(tuple.batch_ref, "ref-old");
        if !earlier {
            assert!(SourceRequest::settle_previous(&apple, tuple, Disposition::Accepted).is_err());
            continue;
        }
        for (disposition, wire, reply) in [
            (
                Disposition::Accepted,
                "accepted",
                Ok(json!({"outcome":"nothing", "position":null, "more":false})),
            ),
            (
                Disposition::Discard,
                "discard",
                Err(refused("settlement_refused")),
            ),
        ] {
            let mut expected = params("rule-apple", "9", None);
            expected["settle_previous"] = json!({"revision":"7", "position":"position-old", "batch_ref":"ref-old", "disposition":wire});
            peer.expect_batch("cerebellum", expected, reply);
            let answer = port
                .next_batch(SourceRequest::settle_previous(&apple, tuple, disposition).unwrap());
            match disposition {
                Disposition::Accepted => assert!(matches!(
                    answer,
                    Ok(SourceAnswer::Nothing {
                        position: None,
                        more: false
                    })
                )),
                Disposition::Discard => {
                    assert!(matches!(answer, Ok(SourceAnswer::SettlementRefused)))
                }
            }
        }
    }
    peer.assert_done();
}

#[test]
fn reset_wait_stale_and_errors_stay_distinct() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let apple = current_apple(&peer, &mut port);
    for (reply, expected) in [
        (Ok(wait("position_reset")), Ok(SourceAnswer::PositionReset)),
        (Ok(wait("unknown_provider_state")), Ok(SourceAnswer::NotNow)),
        (
            Err(refused("assignment_not_current")),
            Ok(SourceAnswer::StaleRevision),
        ),
        (Err(refused("settlement_refused")), Err(Unavailable)),
        (Err(refused("caller_forbidden")), Err(Unavailable)),
        (
            Err(WireError::TimedOut("test timeout".into())),
            Err(Unavailable),
        ),
        (Ok(json!({"outcome":"invalid"})), Err(Unavailable)),
    ] {
        peer.expect_batch("cerebellum", params("rule-apple", "9", None), reply);
        let actual = port.next_batch(source_read(&apple));
        assert!(matches!(
            (actual, expected),
            (
                Ok(SourceAnswer::PositionReset),
                Ok(SourceAnswer::PositionReset)
            ) | (Ok(SourceAnswer::NotNow), Ok(SourceAnswer::NotNow))
                | (
                    Ok(SourceAnswer::StaleRevision),
                    Ok(SourceAnswer::StaleRevision)
                )
                | (Err(Unavailable), Err(Unavailable))
        ));
    }
    peer.assert_done();
}

#[test]
fn removed_assignment_cannot_submit_but_pending_delivery_can_be_reconciled() {
    let peer = Arc::new(Peer::default());
    peer.ready();
    let mut port = port(&peer);
    let apple = current_apple(&peer, &mut port);
    let batch = frozen_batch();
    port.inbox.replies.push_back(Ok(SubmitAnswer::Accepted {
        accepted_at_ms: 100,
        replayed: false,
    }));
    assert!(matches!(
        port.submit(submit(&apple, &batch)),
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: 100,
            replayed: false
        })
    ));

    peer.expect_snapshot(json!({}), Ok(page([])));
    assert!(current(&mut port).assignments.is_empty());
    assert!(matches!(
        port.next_batch(source_read(&apple)),
        Ok(SourceAnswer::StaleRevision)
    ));
    assert!(matches!(
        port.submit(submit(&apple, &batch)),
        Ok(SubmitAnswer::AssignmentNotCurrent)
    ));
    assert!(matches!(
        port.read("delivery-test"),
        Ok(ReadAnswer::Receipt(Receipt {
            accepted_at_ms: 100,
            delivery: Delivery::Waiting
        }))
    ));
    assert!(
        port.withdraw(WithdrawRequest {
            assignment_id: "rule-apple",
            revision: 9.into()
        })
        .is_ok()
    );
    assert!(matches!(
        port.close("delivery-test"),
        Ok(CloseAnswer::Closed)
    ));
    assert_eq!(
        port.inbox.reconciliations,
        [
            Reconciliation::Read("delivery-test".into()),
            Reconciliation::Withdraw("rule-apple".into(), 9.into()),
            Reconciliation::Close("delivery-test".into()),
        ]
    );
    peer.assert_done();
}
