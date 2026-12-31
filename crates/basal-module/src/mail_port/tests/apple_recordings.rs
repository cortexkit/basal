use super::*;
use crate::mail_inbox::MailInbox;
use basal_core::mail_notices::{
    AssignmentReport, BatchTuple, CachedRow, Driver, Record, Records, Report, batch_id,
};
use basal_core::{Durability, Store};
use basal_host::transport::refusal;

const RECORDINGS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/mail-source-v1/batches.json"
));
const ID: &str = "first-assignment";
const NOW: i64 = 2_000_000;
const RETRY: i64 = 5_000;

struct Replay {
    frames: Vec<Value>,
    peer: Arc<Peer>,
    port: MailPort<MailInbox>,
}

impl Replay {
    fn new() -> Self {
        let peer = Arc::new(Peer::default());
        peer.ready();
        let port = MailPort::new(peer.clone(), LOCAL.into(), MailInbox::new(peer.clone()));
        Self {
            frames: serde_json::from_str(RECORDINGS).unwrap(),
            peer,
            port,
        }
    }

    fn frame(&self, name: &str) -> &Value {
        self.frames
            .iter()
            .find(|frame| frame["case"] == name)
            .unwrap_or_else(|| panic!("missing recording: {name}"))
    }

    fn snapshot(&self, revision: &str) {
        let mut row = apple();
        row["assignment_id"] = json!(ID);
        row["revision"] = json!(revision);
        self.peer.expect_snapshot(json!({}), Ok(page([row])));
    }

    fn source(&self, name: &str) {
        let frame = self.frame(name);
        assert_eq!(frame["request"]["method"], "mail.next_batch");
        let reply = if let Some(error) = frame["reply"].get("error") {
            Err(refusal(serde_json::from_value(error.clone()).unwrap()))
        } else {
            Ok(frame["reply"].get("result").unwrap().clone())
        };
        self.peer
            .expect_batch("cerebellum", frame["request"]["params"].clone(), reply);
    }

    fn inbox(&self, method: &'static str, params: Value, result: Value) {
        self.peer
            .expected
            .lock()
            .unwrap()
            .push_back(("prefrontal", method, params, Ok(result)));
    }

    fn row(&self) -> Assignment {
        to_core(&self.port.assignments.as_ref().unwrap()[ID])
    }

    fn batch_id(&self, name: &str, revision: u64) -> String {
        let tuple = &self.frame(name)["reply"]["result"];
        batch_id(
            &self.row().identity,
            BatchTuple {
                revision: revision.into(),
                position: tuple["position"].as_str().unwrap(),
                batch_ref: tuple["batch_ref"].as_str().unwrap(),
            },
        )
    }

    fn submit(&self, name: &str, id: &str) {
        let result = &self.frame(name)["reply"]["result"];
        self.inbox(
            "mail_notice.submit",
            json!({
                "batch_id":id, "assignment_id":ID, "revision":"2", "source":"apple_mail",
                "address":"apple@example.test", "count":result["count"],
                "checked_at_ms":result["checked_at_ms"], "reference":result["batch_ref"],
            }),
            json!({"state":"accepted", "accepted_at_ms":NOW, "replayed":false}),
        );
    }

    fn step(&mut self, driver: &mut Driver<'_>, at: i64) -> notices::Step {
        let step = driver.step(&mut self.port, at);
        self.peer.assert_done();
        step
    }

    fn quiet(&mut self, driver: &mut Driver<'_>, at: i64) -> Option<i64> {
        let step = self.step(driver, at);
        assert!(step.reports.is_empty(), "{:?}", step.reports);
        step.next_due_ms
    }
}

fn saved(store: &Store) -> Record {
    let mut records = Records::default();
    records.load(store).unwrap();
    let CachedRow::Ready(row) = records.row(ID) else {
        panic!("expected a durable mail row");
    };
    row.clone()
}

fn open(home: &tempfile::TempDir, name: &str) -> Store {
    Store::open(home.path().join(name), Durability::throwaway()).unwrap()
}

#[test]
fn a_repeated_recorded_batch_does_not_submit_again_after_delivery() {
    let home = tempfile::tempdir().unwrap();
    let mut replay = Replay::new();
    let (id, first_debits) = {
        let first = open(&home, "first.db");
        let mut driver = Driver::new(&first, LOCAL.into());
        replay.snapshot("2");
        replay.quiet(&mut driver, NOW);
        let id = replay.batch_id("frozen-batch", 2);
        replay.source("frozen-batch");
        replay.quiet(&mut driver, NOW);
        replay.inbox(
            "mail_notice.read",
            json!({"batch_id":id}),
            json!({"state":"unknown"}),
        );
        replay.quiet(&mut driver, NOW);
        replay.submit("frozen-batch", &id);
        replay.quiet(&mut driver, NOW);
        (id, saved(&first).debits)
    };
    assert_eq!(first_debits.len(), 1);

    // A caller without its saved position can see the same frozen reply.
    // The durable inbox still knows the first notice was already delivered.
    let reopened = open(&home, "without-position.db");
    let mut driver = Driver::new(&reopened, LOCAL.into());
    replay.snapshot("2");
    replay.quiet(&mut driver, NOW);
    replay.source("frozen-batch-repeated");
    replay.quiet(&mut driver, NOW);
    replay.inbox(
        "mail_notice.read",
        json!({"batch_id":id}),
        json!({"state":"delivered", "accepted_at_ms":NOW}),
    );
    assert!(replay.quiet(&mut driver, NOW).unwrap() > NOW);
    assert_eq!(saved(&reopened).debits, first_debits);
}

#[test]
fn a_recorded_changed_batch_is_closed_then_only_its_replacement_is_submitted() {
    let home = tempfile::tempdir().unwrap();
    let store = open(&home, "changed.db");
    let mut driver = Driver::new(&store, LOCAL.into());
    let mut replay = Replay::new();
    replay.snapshot("2");
    replay.quiet(&mut driver, NOW);

    let old = replay.batch_id("frozen-batch", 2);
    replay.source("frozen-batch");
    replay.quiet(&mut driver, NOW);
    replay.inbox(
        "mail_notice.read",
        json!({"batch_id":old}),
        json!({"state":"unknown"}),
    );
    replay.quiet(&mut driver, NOW);
    driver.hint(ID, 2.into());
    replay.source("batch-changed");
    replay.quiet(&mut driver, NOW);
    replay.inbox(
        "mail_notice.close",
        json!({"batch_id":old}),
        json!({"state":"closed"}),
    );
    replay.quiet(&mut driver, NOW);
    replay.source("discard-changed-batch");
    replay.quiet(&mut driver, NOW);
    let replacement = replay.batch_id("discard-changed-batch", 2);
    assert_ne!(replacement, old);
    replay.inbox(
        "mail_notice.read",
        json!({"batch_id":replacement}),
        json!({"state":"unknown"}),
    );
    replay.quiet(&mut driver, NOW);
    replay.submit("discard-changed-batch", &replacement);
    replay.quiet(&mut driver, NOW);
    assert_eq!(saved(&store).debits.len(), 1);
}

fn assert_position_reset(replay: &mut Replay, driver: &mut Driver<'_>) {
    assert_eq!(
        replay.step(driver, NOW).reports,
        [AssignmentReport {
            assignment_id: ID.into(),
            report: Report::PositionReset,
        }]
    );
}

#[test]
fn a_recorded_lost_position_restarts_at_null_without_a_notice() {
    let home = tempfile::tempdir().unwrap();
    let store = open(&home, "position.db");
    let mut driver = Driver::new(&store, LOCAL.into());
    let mut replay = Replay::new();
    replay.snapshot("2");
    replay.quiet(&mut driver, NOW);
    // The fixture omits the earlier scan that wrote the now-lost position.
    replay.peer.expect_batch(
        "cerebellum",
        params(ID, "2", None),
        Ok(json!({
            "outcome":"nothing", "position":"lost-position", "more":true,
        })),
    );
    replay.quiet(&mut driver, NOW);
    replay.source("position-lost");
    assert_position_reset(&mut replay, &mut driver);
    replay.source("nothing-at-first-position");
    assert!(replay.quiet(&mut driver, NOW).unwrap() > NOW);
    assert!(saved(&store).debits.is_empty());
}

#[test]
fn recorded_lost_settlement_history_restarts_at_null_without_announcing_the_old_batch() {
    for name in [
        "settlement-history-lost",
        "settlement-history-lost-with-mail-closed",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = open(&home, "history.db");
        let mut driver = Driver::new(&store, LOCAL.into());
        let mut replay = Replay::new();
        replay.snapshot("3");
        replay.quiet(&mut driver, NOW);
        replay.source("unsettled-earlier-batch-accepted");
        replay.quiet(&mut driver, NOW);
        let old = replay.batch_id("before-edit-accepted", 2);
        replay.inbox(
            "mail_notice.read",
            json!({"batch_id":old}),
            json!({"state":"delivered", "accepted_at_ms":15_000}),
        );
        replay.quiet(&mut driver, NOW);
        replay.inbox(
            "mail_notice.withdraw",
            json!({"assignment_id":ID, "revision":"2"}),
            json!({"withdrawn":true}),
        );
        replay.quiet(&mut driver, NOW);
        replay.source(name);
        assert_position_reset(&mut replay, &mut driver);

        // The recording stops at the reset. Check that the next request has
        // neither the earlier batch's settlement tuple nor a scan position.
        replay.peer.expect_batch(
            "cerebellum",
            params(ID, "3", None),
            Ok(json!({
                "outcome":"nothing", "position":null, "more":false,
            })),
        );
        assert!(replay.quiet(&mut driver, NOW).unwrap() > NOW, "{name}");
    }
}

#[test]
fn every_recorded_temporary_state_leaves_the_notice_intent_pending() {
    for name in [
        "mail-closed",
        "permission-missing",
        "sign-in-needed",
        "clock-wrong",
        "unknown",
        "pending",
        "fonso-elsewhere",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = open(&home, "waiting.db");
        let mut driver = Driver::new(&store, LOCAL.into());
        let mut replay = Replay::new();
        replay.snapshot("2");
        replay.quiet(&mut driver, NOW);
        replay.source("frozen-batch");
        replay.quiet(&mut driver, NOW);
        let id = replay.batch_id("frozen-batch", 2);
        replay.inbox(
            "mail_notice.read",
            json!({"batch_id":id}),
            json!({"state":"unknown"}),
        );
        replay.quiet(&mut driver, NOW);
        let before = saved(&store);
        assert!(matches!(
            before.state.work().unwrap().phase,
            notices::Phase::Intent { .. }
        ));

        driver.hint(ID, 2.into());
        replay.source(name);
        assert_eq!(replay.quiet(&mut driver, NOW), Some(NOW + RETRY), "{name}");
        assert_eq!(saved(&store), before, "{name}");
        assert_eq!(
            replay.quiet(&mut driver, NOW + RETRY - 1),
            Some(NOW + RETRY),
            "{name}"
        );
        replay.source(name);
        assert_eq!(
            replay.quiet(&mut driver, NOW + RETRY),
            Some(NOW + 3 * RETRY),
            "{name}"
        );
        assert_eq!(saved(&store), before, "{name}");
    }
}

#[test]
fn a_recorded_stale_assignment_requests_a_refresh_without_delivering() {
    let home = tempfile::tempdir().unwrap();
    let store = open(&home, "stale.db");
    let mut driver = Driver::new(&store, LOCAL.into());
    let mut replay = Replay::new();
    replay.snapshot("1");
    replay.quiet(&mut driver, NOW);
    let before = saved(&store);

    replay.source("assignment-not-current");
    assert_eq!(replay.quiet(&mut driver, NOW), Some(NOW));
    replay.snapshot("1");
    assert_eq!(replay.quiet(&mut driver, NOW), Some(NOW + RETRY));
    assert_eq!(saved(&store), before);
}
