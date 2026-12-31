use super::*;
use std::sync::mpsc;

/// The poller's sleep, on a time that a test moves.
#[derive(Default)]
pub(super) struct Waiting {
    /// Where real time stands still, so that a slow machine changes nothing.
    pub stopped: Option<Instant>,
    pub skipped: Duration,
    /// The wake counter and remaining time of the observed sleep. A new
    /// wake can arrive before the reader has cleared the previous sleep.
    pub left: Option<(u64, Duration)>,
}

#[derive(Default)]
struct Wire {
    calls: Arc<Mutex<Vec<&'static str>>>,
    page: Mutex<Value>,
    lost_request: Mutex<Option<Value>>,
    fail_ack: AtomicBool,
    modules: Mutex<Option<Value>>,
    changed: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Wire {
    /// The daemon lists Approvals as its `spawn`th process and tells of it.
    fn lists(&self, spawn: u64, state: &str) {
        *self.modules.lock().unwrap() = Some(json!([{"module_id":"cingulate","state":state,
            "incarnation":"daemon","spawn":spawn,"capabilities":{"provides":["consent/v1"]}}]));
        let changed = self.changed.lock().unwrap().clone();
        if let Some(changed) = changed {
            changed();
        }
    }
}

impl Transport for Wire {
    fn cached_catalog_snapshot(&self) -> Option<Arc<crate::catalog_snapshot::CatalogSnapshot>> {
        let modules = self.modules.lock().unwrap().clone()?;
        Some(
            crate::catalog_snapshot::CatalogSnapshot::from_value(json!({"modules":modules}))
                .unwrap(),
        )
    }
    fn on_catalog_change(&self, notify: Arc<dyn Fn() + Send + Sync>) {
        *self.changed.lock().unwrap() = Some(notify);
    }
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool")
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!(
            module, "cingulate",
            "answers are read from the card's provider"
        );
        match op {
            "consent.request" => {
                *self.lost_request.lock().unwrap() = Some(params);
                Err(WireError::Unknown("accepted but reply lost".into()))
            }
            "consent.answers" => {
                self.calls.lock().unwrap().push("answers");
                Ok(self.page.lock().unwrap().clone())
            }
            "consent.ack" => {
                self.calls.lock().unwrap().push("ack");
                Ok(json!({"ok": !self.fail_ack.swap(false, Ordering::AcqRel)}))
            }
            "consent.get" => {
                self.calls.lock().unwrap().push("get");
                Ok(json!({"state":"pending"}))
            }
            _ => panic!("unexpected management call {op}"),
        }
    }
}

struct Sink {
    confirmed: Mutex<Vec<String>>,
    path_reads: std::sync::atomic::AtomicUsize,
    open: AtomicBool,
    saved_cursors: std::sync::atomic::AtomicUsize,
    calls: Arc<Mutex<Vec<&'static str>>>,
    inventory: mpsc::Sender<()>,
}

fn cingulate() -> DecisionPath {
    DecisionPath::Consent("cingulate".into())
}

impl DecisionSink for Sink {
    fn confirmed_cards_on(&self, _: &DecisionPath) -> Result<Vec<String>, crate::SinkError> {
        Ok(self.confirmed.lock().unwrap().clone())
    }

    fn save_answer_cursor(&self, _: &DecisionPath, _: i64) -> Result<(), crate::SinkError> {
        self.saved_cursors.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn decision_paths(&self) -> Result<Vec<DecisionPath>, crate::SinkError> {
        self.path_reads.fetch_add(1, Ordering::AcqRel);
        Ok(vec![cingulate()])
    }
    fn has_open_cards_on(&self, path: &DecisionPath) -> Result<bool, crate::SinkError> {
        assert_eq!(*path, cingulate());
        if !self.open.load(Ordering::Acquire) {
            let _ = self.inventory.send(());
        }
        Ok(self.open.load(Ordering::Acquire))
    }
    fn decide(&self, _: &crate::DecisionEvent) -> Result<(), crate::SinkError> {
        panic!("install decisions do not use the answer feed")
    }
    fn answer_on(&self, path: &DecisionPath, _: &DecisionAnswer) -> Result<(), crate::SinkError> {
        assert_eq!(*path, cingulate());
        self.calls.lock().unwrap().push("apply");
        self.open.store(false, Ordering::Release);
        Ok(())
    }
}

fn setup(open: bool, answered: bool) -> (Arc<Wire>, Arc<Sink>, mpsc::Receiver<()>) {
    let wire = Arc::new(Wire::default());
    *wire.page.lock().unwrap() = if answered {
        json!({"cursor":1,"records":[{"elicitation_id":"old", "state":"answered", "answered_choice_id":"reenable", "flow_decision":{"decision":"reenable","flow_id":"flow","version":1}}]})
    } else {
        json!({"cursor":0,"records":[]})
    };
    let (tx, rx) = mpsc::channel();
    let sink = Arc::new(Sink {
        confirmed: Mutex::default(),
        path_reads: Default::default(),
        open: AtomicBool::new(open),
        saved_cursors: std::sync::atomic::AtomicUsize::new(0),
        calls: wire.calls.clone(),
        inventory: tx,
    });
    (wire, sink, rx)
}

#[derive(Default)]
struct RestoreSink {
    calls: Mutex<Vec<(String, String)>>,
    cursor: Mutex<i64>,
    acked: Mutex<i64>,
}

impl DecisionSink for RestoreSink {
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, crate::SinkError> {
        Ok(vec![cingulate()])
    }

    fn has_open_cards_on(&self, _: &DecisionPath) -> Result<bool, crate::SinkError> {
        Ok(true)
    }

    fn decide(&self, _: &crate::DecisionEvent) -> Result<(), crate::SinkError> {
        panic!("the feed must use the provider's recorded answer")
    }

    fn answer_install_on(
        &self,
        path: &DecisionPath,
        answer: &InstallAnswer,
    ) -> Result<bool, crate::SinkError> {
        assert_eq!(*path, cingulate());
        assert_eq!(answer.dedup_key.as_deref(), Some("unchanged-key"));
        self.calls
            .lock()
            .unwrap()
            .push(("install".into(), answer.elicitation_id.clone()));
        Ok(true)
    }

    fn answer_on(
        &self,
        path: &DecisionPath,
        answer: &DecisionAnswer,
    ) -> Result<(), crate::SinkError> {
        assert_eq!(*path, cingulate());
        self.calls
            .lock()
            .unwrap()
            .push(("decision".into(), answer.elicitation_id.clone()));
        Ok(())
    }

    fn expire_record_on(&self, path: &DecisionPath, id: &str) -> Result<bool, crate::SinkError> {
        assert_eq!(*path, cingulate());
        self.calls
            .lock()
            .unwrap()
            .push(("expire".into(), id.into()));
        Ok(true)
    }

    fn save_answer_page(
        &self,
        _: &DecisionPath,
        cursor: i64,
        finding: Option<&str>,
    ) -> Result<(), crate::SinkError> {
        assert_eq!(finding, None);
        *self.cursor.lock().unwrap() = cursor;
        Ok(())
    }

    fn answer_acked(&self, _: &DecisionPath, cursor: i64) -> Result<(), crate::SinkError> {
        assert_eq!(*self.cursor.lock().unwrap(), cursor);
        *self.acked.lock().unwrap() = cursor;
        Ok(())
    }
}

#[test]
fn restored_answer_page_skips_foreign_records_even_after_a_lost_filing_reply() {
    let wire = Arc::new(Wire::default());
    let consent = CoreConsent::new(wire.clone());
    let store_id = "0123456789abcdef";
    consent.bind_restore_store(Some(store_id)).unwrap();
    let sink = Arc::new(RestoreSink::default());
    consent.attach(sink.clone());

    let request = json!({
        "kind":"flow_install","dedup_key":"unchanged-key",
        "flow_install":{"flow_id":"flow","version":1,"code_hash":"ab".repeat(32)},
        "binding":{"attempt":1,"restore_store":store_id}
    });
    let card = InstallCard {
        card_id: "local".into(),
        flow_id: "flow".into(),
        version: 1,
        fields: json!({}),
    };
    assert!(matches!(
        consent.file_install("cingulate", &request, &card),
        Err(WireError::Unknown(_))
    ));
    let mut current = wire.lost_request.lock().unwrap().take().unwrap();
    current["elicitation_id"] = json!("current-install");
    current["state"] = json!("answered");
    current["answered_choice_id"] = json!("approve");

    // The old answer has the same dedup key and complete body as the send
    // that lost its reply; its provider id alone cannot distinguish the two.
    let mut old = current.clone();
    old["elicitation_id"] = json!("old-install");
    old["binding"]["restore_store"] = json!("fedcba9876543210");
    let mut unmarked = current.clone();
    unmarked["binding"]
        .as_object_mut()
        .unwrap()
        .remove("restore_store");
    let mut null_mark = current.clone();
    null_mark["binding"]["restore_store"] = Value::Null;

    let decision = json!({"elicitation_id":"current-decision","state":"answered",
        "answered_choice_id":"reenable","flow_decision":{"decision":"reenable","flow_id":"flow","version":1},
        "binding":{"restore_store":store_id}});
    let mut non_string = decision.clone();
    non_string["binding"]["restore_store"] = json!(17);
    let tombstone = json!({"elicitation_id":"retained","state":"expired","settled_at":10});
    let mut not_a_tombstone = tombstone.clone();
    not_a_tombstone["elicitation_id"] = json!("current-decision");
    not_a_tombstone["dedup_key"] = json!("stale-decision-key");

    *wire.page.lock().unwrap() = json!({"cursor":8,"records":[
        old, unmarked, null_mark, non_string, not_a_tombstone, tombstone, current, decision
    ]});
    consent.poll_once().unwrap();
    assert_eq!(
        *sink.calls.lock().unwrap(),
        [
            ("expire".into(), "retained".into()),
            ("install".into(), "current-install".into()),
            ("decision".into(), "current-decision".into()),
        ]
    );
    assert_eq!(*sink.acked.lock().unwrap(), 8);
    assert_eq!(*wire.calls.lock().unwrap(), ["answers", "ack"]);
}

#[test]
fn pristine_answer_page_accepts_only_absent_restore_marks() {
    let wire = Arc::new(Wire::default());
    let consent = CoreConsent::new(wire.clone());
    let sink = Arc::new(RestoreSink::default());
    consent.attach(sink.clone());
    let legacy = json!({"elicitation_id":"legacy","state":"answered","answered_choice_id":"reenable",
        "flow_decision":{"decision":"reenable","flow_id":"flow","version":1}});
    let mut marked = legacy.clone();
    marked["binding"] = json!({"restore_store":"0123456789abcdef"});
    let mut null_mark = legacy.clone();
    null_mark["binding"] = json!({"restore_store":null});
    *wire.page.lock().unwrap() = json!({"cursor":3,"records":[marked, null_mark, legacy]});
    consent.poll_once().unwrap();
    assert_eq!(
        *sink.calls.lock().unwrap(),
        [("decision".into(), "legacy".into())]
    );
    assert_eq!(*sink.acked.lock().unwrap(), 3);
}

#[test]
fn the_wait_grows_to_a_minute_and_a_failed_read_is_retried_soon() {
    let mut delays = PollDelays::default();
    let mut next = |read, notices| delays.next(read, notices).as_millis();
    let open: Vec<_> = (0..6).map(|_| next(true, false)).collect();
    assert_eq!(open, [5_000, 10_000, 20_000, 40_000, 60_000, 60_000]);
    let failed: Vec<_> = (0..7).map(|_| next(false, true)).collect();
    assert_eq!(failed, [250, 500, 1_000, 2_000, 4_000, 5_000, 5_000]);
    assert_eq!(next(true, true), 600_000);
    assert_eq!(next(false, true), 250, "a full read ends the retries");
    assert_eq!(next(true, false), 60_000);
}

/// A poller started like after a restart, with a card that is still open.
fn restarted() -> (CoreConsent, Arc<Wire>, Arc<Sink>) {
    let (wire, sink, _) = setup(true, false);
    let consent = CoreConsent::new(wire.clone()).with_polling();
    consent.state.waiting.lock().unwrap().stopped = Some(Instant::now());
    consent.attach(sink.clone());
    (consent, wire, sink)
}

fn questions(wire: &Wire) -> usize {
    let calls = wire.calls.lock().unwrap();
    calls.iter().filter(|call| **call == "answers").count()
}

/// What is left of the poller's sleep once it has asked `asked` times.
fn left_after(consent: &CoreConsent, wire: &Wire, asked: usize) -> Duration {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // The poller holds this lock from its last check until it sleeps.
        let wake = consent.state.wake.lock().unwrap();
        let left = consent.state.waiting.lock().unwrap().left;
        if let Some((seen, left)) = left
            && seen == wake.0
            && questions(wire) >= asked
        {
            assert_eq!(questions(wire), asked, "one question too many");
            return left;
        }
        assert!(Instant::now() < deadline, "the poller never slept");
        drop(wake);
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn skip(consent: &CoreConsent, time: Duration) {
    let _wake = consent.state.wake.lock().unwrap();
    let mut waiting = consent.state.waiting.lock().unwrap();
    waiting.skipped += time;
    waiting.left = None;
    consent.state.cond.notify_all();
}

/// Checks that the poller, which has asked `asked` times, sleeps for `wait`:
/// it still sleeps a millisecond before that, and asks once more after it.
fn asks_after(consent: &CoreConsent, wire: &Wire, asked: usize, wait: Duration) {
    let last = Duration::from_millis(1);
    skip(consent, wait - last);
    assert_eq!(left_after(consent, wire, asked), last);
    skip(consent, last);
    left_after(consent, wire, asked + 1);
}

/// A sink with an open card. Its inventory can be read once when it is
/// attached, and the reader's own read panics if `broken`.
struct Reports {
    broken: bool,
    reads: std::sync::atomic::AtomicUsize,
    read: mpsc::Sender<()>,
    panicked: mpsc::Sender<String>,
}

impl DecisionSink for Reports {
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, crate::SinkError> {
        let first = self.reads.fetch_add(1, Ordering::AcqRel) == 0;
        assert!(first || !self.broken, "the inventory is gone");
        let _ = self.read.send(());
        Ok(vec![cingulate()])
    }
    fn reader_panicked(&self, why: &str) {
        self.panicked.send(why.to_owned()).unwrap();
    }
    fn has_open_cards_on(&self, _: &DecisionPath) -> Result<bool, crate::SinkError> {
        Ok(true)
    }
    fn decide(&self, _: &crate::DecisionEvent) -> Result<(), crate::SinkError> {
        panic!("no card is decided")
    }
    fn answer_on(&self, _: &DecisionPath, _: &DecisionAnswer) -> Result<(), crate::SinkError> {
        panic!("no card is answered")
    }
}

#[test]
fn the_owner_learns_that_the_answer_reader_panicked_but_not_that_it_was_stopped() {
    let timeout = Duration::from_secs(30);
    for broken in [true, false] {
        let (wire, _, _) = setup(true, false);
        let consent = CoreConsent::new(wire).with_polling();
        let (panicked, reports) = mpsc::channel();
        let (read, reads) = mpsc::channel();
        consent.attach(Arc::new(Reports {
            broken,
            reads: Default::default(),
            read,
            panicked,
        }));
        if broken {
            let why = reports.recv_timeout(timeout).unwrap();
            assert!(why.contains("consent-answers"), "{why}");
            assert!(why.contains("the inventory is gone"), "{why}");
            continue;
        }
        // Once by the attach, and once by the reader.
        for _ in 0..2 {
            reads.recv_timeout(timeout).unwrap();
        }
        drop(consent);
        // The reader lets go of the sink when it has ended.
        assert_eq!(
            reports.recv_timeout(timeout),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }
}

#[test]
fn an_old_open_card_is_asked_for_ever_less_often_until_the_first_notice() {
    let (consent, wire, sink) = restarted();
    left_after(&consent, &wire, 1);
    for (asked, seconds) in (1..).zip([5, 10, 20, 40, 60, 60]) {
        asks_after(&consent, &wire, asked, Duration::from_secs(seconds));
    }
    assert_eq!(
        sink.path_reads.load(Ordering::Acquire),
        1 + 7,
        "once at the start, and once for each question"
    );

    consent.card_settled();
    left_after(&consent, &wire, 8);
    asks_after(&consent, &wire, 8, POLL_BACKSTOP);
    asks_after(&consent, &wire, 9, POLL_BACKSTOP);

    // A new card is asked for once right away; its answer is announced.
    consent.raised();
    left_after(&consent, &wire, 11);
    asks_after(&consent, &wire, 11, POLL_BACKSTOP);
}

#[test]
fn a_lost_bus_ends_the_long_wait_for_notices() {
    let (consent, wire, sink) = restarted();
    left_after(&consent, &wire, 1);
    consent.card_settled();
    assert_eq!(left_after(&consent, &wire, 2), POLL_BACKSTOP);
    consent.raised();
    assert_eq!(left_after(&consent, &wire, 3), POLL_BACKSTOP);

    consent.card_notices_lost();
    assert_eq!(left_after(&consent, &wire, 4), OPEN_MIN);
    // Each failed attempt to connect again reports the same loss.
    let epoch = consent.raised_epoch();
    consent.card_notices_lost();
    assert_eq!(consent.raised_epoch(), epoch);
    asks_after(&consent, &wire, 4, OPEN_MIN);

    consent.card_settled();
    assert_eq!(left_after(&consent, &wire, 6), POLL_BACKSTOP);
    consent.card_notices_lost();
    assert_eq!(left_after(&consent, &wire, 7), OPEN_MIN);

    // The answer comes without a notice. Nothing is read once it is applied.
    *wire.page.lock().unwrap() = setup(true, true).0.page.lock().unwrap().clone();
    skip(&consent, OPEN_MIN);
    let deadline = Instant::now() + Duration::from_secs(30);
    let wait_until = |done: &dyn Fn() -> bool| {
        while !done() {
            assert!(Instant::now() < deadline, "the poller did not go on");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    wait_until(&|| !sink.open.load(Ordering::Acquire));
    let paths = sink.path_reads.load(Ordering::Acquire);
    consent.card_settled();
    consent.card_notices_lost();
    wait_until(&|| sink.path_reads.load(Ordering::Acquire) > paths);
    skip(&consent, POLL_BACKSTOP);
    assert_eq!(questions(&wire), 8);
}

#[test]
fn a_new_card_before_the_first_notice_starts_the_short_waits_again() {
    let (consent, wire, _) = restarted();
    left_after(&consent, &wire, 1);
    asks_after(&consent, &wire, 1, OPEN_MIN);
    asks_after(&consent, &wire, 2, OPEN_MIN * 2);
    consent.raised();
    left_after(&consent, &wire, 4);
    asks_after(&consent, &wire, 4, OPEN_MIN);
}

#[test]
fn card_settled_unchanged_page_does_not_save_cursor_and_idle_stays_asleep() {
    let (wire, sink, _) = setup(true, false);
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink.clone());
    consent.card_settled();
    consent.poll_once().unwrap();
    assert_eq!(*wire.calls.lock().unwrap(), ["answers", "ack"]);
    assert_eq!(sink.saved_cursors.load(Ordering::Acquire), 0);

    let (wire, sink, _) = setup(false, false);
    let idle = CoreConsent::new(wire.clone()).with_polling();
    idle.attach(sink);
    idle.card_settled();
    assert!(!idle.state.poll_started.load(Ordering::Acquire));
    idle.poll_once().unwrap();
    assert!(wire.calls.lock().unwrap().is_empty());
}

#[test]
fn idle_consent_makes_zero_rpcs() {
    let (wire, sink, _) = setup(false, false);
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink);
    // Five chances to poll, made directly, without sleeping or asserting elapsed time.
    for _ in 0..5 {
        consent.poll_once().unwrap();
    }
    assert_eq!(wire.calls.lock().unwrap().len(), 0);
}

#[test]
fn no_poller_runs_while_no_card_is_open_and_a_raise_starts_it() {
    // The provider still holds an answered page, but basal has no open card:
    // attaching starts no thread and reads no page, at startup or later.
    let (wire, sink, inventory) = setup(false, true);
    let consent = CoreConsent::new(wire.clone()).with_polling();
    consent.attach(sink.clone());
    assert!(!consent.state.poll_started.load(Ordering::Acquire));
    assert!(wire.calls.lock().unwrap().is_empty());
    while inventory.try_recv().is_ok() {}
    // Raising a card starts the poller, which reads, applies and acknowledges
    // the page, then finds no open card again and parks.
    sink.open.store(true, Ordering::Release);
    consent.raised();
    assert!(consent.state.poll_started.load(Ordering::Acquire));
    inventory.recv_timeout(Duration::from_secs(60)).unwrap();
    assert_eq!(*wire.calls.lock().unwrap(), ["answers", "apply", "ack"]);
}

#[test]
fn a_provider_that_was_started_again_wakes_the_poller_only_while_a_card_is_open() {
    let (wire, sink, _) = setup(true, false);
    sink.confirmed.lock().unwrap().push("el_1".into());
    wire.lists(1, "running");
    let consent = CoreConsent::new(wire.clone()).with_polling();
    consent.state.waiting.lock().unwrap().stopped = Some(Instant::now());
    consent.attach(sink.clone());
    let looked_up = || {
        let calls = wire.calls.lock().unwrap();
        calls.iter().filter(|call| **call == "get").count()
    };
    left_after(&consent, &wire, 1);
    assert_eq!(looked_up(), 1, "a start looks the card up");

    // Other changes of the list, and the end of the process, wake nobody.
    let epoch = consent.raised_epoch();
    wire.lists(1, "running");
    wire.lists(1, "restarting");
    assert_eq!(consent.raised_epoch(), epoch);
    wire.lists(2, "running");
    left_after(&consent, &wire, 2);
    assert_eq!(looked_up(), 2);

    // The last card closes, and the poller sleeps without a timer.
    sink.open.store(false, Ordering::Release);
    consent.raised();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !consent.state.idle.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "the poller never went to sleep");
        std::thread::sleep(Duration::from_millis(1));
    }
    let epoch = consent.raised_epoch();
    wire.lists(3, "running");
    assert_eq!(consent.raised_epoch(), epoch);
    assert_eq!(questions(&wire), 2);

    // A card that is raised after the return was filed with the present store.
    sink.open.store(true, Ordering::Release);
    consent.raised();
    left_after(&consent, &wire, 3);
    assert_eq!(looked_up(), 2);
}

#[test]
fn failed_ack_is_retried_after_the_last_card_closes() {
    let (wire, sink, _) = setup(true, true);
    wire.fail_ack.store(true, Ordering::Release);
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink);
    assert!(consent.poll_once().is_err());
    consent.poll_once().unwrap();
    consent.poll_once().unwrap();
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["answers", "apply", "ack", "answers", "apply", "ack"]
    );
}

/// A provider with its own answer feed, and basal's position in it.
struct Feed {
    highest: std::sync::atomic::AtomicI64,
    /// The one answer that isn't acknowledged yet.
    answer: (i64, Value),
    reads: Mutex<Vec<i64>>,
    acks: Mutex<Vec<i64>>,
    stored: Mutex<i64>,
    store_fails: AtomicBool,
    applied: Mutex<Vec<String>>,
}

impl Transport for Feed {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool")
    }
    fn management(&self, _: &str, op: &str, params: Value) -> Result<Value, WireError> {
        match op {
            "consent.answers" => {
                let since = params["since"].as_i64().unwrap();
                self.reads.lock().unwrap().push(since);
                let (at, answer) = &self.answer;
                let acked = self.acks.lock().unwrap().iter().any(|ack| ack >= at);
                let records: Vec<_> = (*at > since && !acked)
                    .then(|| answer.clone())
                    .into_iter()
                    .collect();
                Ok(json!({"cursor":self.highest.load(Ordering::Acquire),"records":records}))
            }
            "consent.ack" => {
                let cursor = params["cursor"].as_i64().unwrap();
                self.acks.lock().unwrap().push(cursor);
                Ok(json!({"ok":true}))
            }
            _ => panic!("unexpected management call {op}"),
        }
    }
}

struct Position(Arc<Feed>);

impl DecisionSink for Position {
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, crate::SinkError> {
        Ok(vec![cingulate()])
    }
    fn has_open_cards_on(&self, _: &DecisionPath) -> Result<bool, crate::SinkError> {
        Ok(true)
    }
    fn answer_cursor(&self, _: &DecisionPath) -> Result<i64, crate::SinkError> {
        Ok(*self.0.stored.lock().unwrap())
    }
    fn save_answer_cursor(&self, _: &DecisionPath, cursor: i64) -> Result<(), crate::SinkError> {
        let mut stored = self.0.stored.lock().unwrap();
        assert!(cursor > *stored, "this write can't lower the position");
        *stored = cursor;
        Ok(())
    }
    fn answers_went_back(&self, _: &DecisionPath, from: i64) -> Result<(), crate::SinkError> {
        let mut stored = self.0.stored.lock().unwrap();
        assert_eq!(*stored, from);
        *stored = 0;
        Ok(())
    }
    fn decide(&self, _: &crate::DecisionEvent) -> Result<(), crate::SinkError> {
        panic!("install decisions do not use the answer feed")
    }
    fn answer_on(&self, _: &DecisionPath, a: &DecisionAnswer) -> Result<(), crate::SinkError> {
        if self.0.store_fails.swap(false, Ordering::AcqRel) {
            return Err(crate::SinkError("the store is busy".into()));
        }
        self.0
            .applied
            .lock()
            .unwrap()
            .push(a.elicitation_id.clone());
        Ok(())
    }
}

#[test]
fn a_feed_that_went_back_is_read_once_from_its_start() {
    let feed = Arc::new(Feed {
        highest: 39.into(),
        answer: (
            39,
            json!({"elicitation_id":"el", "state":"answered", "answered_choice_id":"reenable",
                "flow_decision":{"decision":"reenable","flow_id":"flow","version":1}}),
        ),
        reads: Mutex::default(),
        acks: Mutex::default(),
        stored: Mutex::new(40),
        store_fails: AtomicBool::new(true),
        applied: Mutex::default(),
    });
    let consent = CoreConsent::new(feed.clone());
    consent.attach(Arc::new(Position(feed.clone())));
    assert!(!consent.answers_read(&cingulate()));

    // An answer of the page can't be applied. The owed ack of the old position
    // isn't sent: the provider would take 40 as an ack of answer 39.
    assert!(consent.poll_once().is_err());
    assert_eq!(*feed.stored.lock().unwrap(), 0);
    assert!(feed.acks.lock().unwrap().is_empty());
    assert!(!consent.answers_read(&cingulate()));

    // By the next poll the provider counts as far as before it went back.
    feed.highest.store(40, Ordering::Release);
    consent.poll_once().unwrap();
    assert_eq!(*feed.applied.lock().unwrap(), ["el"]);
    assert_eq!(*feed.stored.lock().unwrap(), 40);
    assert_eq!(*feed.reads.lock().unwrap(), [40, 0, 0]);
    assert_eq!(*feed.acks.lock().unwrap(), [40]);

    assert!(consent.answers_read(&cingulate()));
    consent.poll_once().unwrap();
    assert_eq!(feed.reads.lock().unwrap()[3..], [40]);

    // The provider goes back again, and the first read after it fails.
    *feed.stored.lock().unwrap() = 41;
    feed.acks.lock().unwrap().clear();
    feed.store_fails.store(true, Ordering::Release);
    assert!(consent.poll_once().is_err());
    assert!(!consent.answers_read(&cingulate()));
    consent.poll_once().unwrap();
    assert!(consent.answers_read(&cingulate()));
    consent.attach(Arc::new(Position(feed.clone())));
    assert!(!consent.answers_read(&cingulate()), "a new start");
}

/// Whoever waits for the answers of a path orders their read, even if the owner
/// has no open card there that a poll would look for.
#[test]
fn a_read_that_is_ordered_happens_without_an_open_card() {
    let (wire, sink, _rx) = setup(false, false);
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink);
    consent.poll_once().unwrap();
    assert_eq!(questions(&wire), 0);
    let seen = consent.raised_epoch();
    assert!(!consent.answers_read(&cingulate()));
    assert_ne!(consent.raised_epoch(), seen);
    assert!(!consent.answers_read(&cingulate()));
    assert_eq!(consent.raised_epoch(), seen.wrapping_add(1), "one wake");
    consent.poll_once().unwrap();
    assert_eq!(questions(&wire), 1);
    assert!(consent.answers_read(&cingulate()));
}

/// Goes back again on the page after its first one.
struct Sinking(Arc<Feed>);

impl Transport for Sinking {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool")
    }
    fn management(&self, _: &str, op: &str, params: Value) -> Result<Value, WireError> {
        if op == "consent.ack" {
            return Ok(json!({"ok":true}));
        }
        let since = params["since"].as_i64().unwrap();
        self.0.reads.lock().unwrap().push(since);
        Ok(if since == 0 {
            json!({"cursor":5,"continuation":5,"records":[{}]})
        } else {
            json!({"cursor":3,"records":[]})
        })
    }
}

#[test]
fn a_feed_that_goes_back_again_ends_the_poll() {
    let feed = Arc::new(Feed {
        highest: 0.into(),
        answer: (0, Value::Null),
        reads: Mutex::default(),
        acks: Mutex::default(),
        stored: Mutex::new(40),
        store_fails: AtomicBool::default(),
        applied: Mutex::default(),
    });
    let consent = CoreConsent::new(Arc::new(Sinking(feed.clone())));
    consent.attach(Arc::new(Position(feed.clone())));
    assert!(consent.poll_once().is_err());
    assert_eq!(*feed.reads.lock().unwrap(), [40, 0, 5]);
}

#[test]
fn an_empty_page_is_acknowledged_and_a_raise_wakes_the_poller() {
    let (wire, sink, _) = setup(true, false);
    let consent = CoreConsent::new(wire.clone());
    consent.attach(sink);
    consent.poll_once().unwrap();
    // An empty final page is still acknowledged: it can cover other owners'
    // rows and withdrawals.
    assert_eq!(*wire.calls.lock().unwrap(), ["answers", "ack"]);
    let seen = consent.state.wake.lock().unwrap().0;
    consent.raised();
    assert_ne!(consent.state.wake.lock().unwrap().0, seen);
}

#[test]
fn grant_lost_request_has_closed_body_and_choice_ids() {
    let mut card = crate::DecisionCard {
        dedup_key: None,
        flow_id: "flow".into(),
        version: 9,
        context: crate::DecisionContext::GrantLost {
            provider: "plexus".into(),
            grant: "opaque".into(),
            grant_label: "restore grant".into(),
            refused_at_ms: 0,
        },
        title: "Decide".into(),
        prompt: "Check the existing grant".into(),
        no_answer: None,
        args_digest: None,
        expires_in_ms: 60_000,
        require_presence: false,
        time_zone: jiff::tz::TimeZone::UTC,
        options: vec![
            crate::DecisionOption {
                id: "check_now".into(),
                label: "Check now".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "keep_disabled".into(),
                label: "Keep disabled".into(),
                decline: true,
            },
        ],
    };
    assert_eq!(
        crate::core_consent::decision_request(&card).unwrap()["flow_decision"],
        serde_json::json!({"decision":"grant_lost","flow_id":"flow","provider":"plexus","grant":"opaque","grant_label":"restore grant","refused_at_ms":0})
    );
    card.options[0].id = "offer".into();
    assert!(crate::core_consent::decision_request(&card).is_err());
}

fn flow_decision_card(context: crate::DecisionContext) -> crate::DecisionCard {
    let options = match &context {
        crate::DecisionContext::Reconcile { .. } => vec![
            crate::DecisionOption {
                id: "not_applied".into(),
                label: "Send the call again".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "applied".into(),
                label: "Continue as applied".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "cancel".into(),
                label: "Cancel the run".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "leave".into(),
                label: "Leave it unresolved".into(),
                decline: true,
            },
        ],
        crate::DecisionContext::Reenable { .. } => vec![
            crate::DecisionOption {
                id: "reenable".into(),
                label: "Re-enable the automation".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "keep".into(),
                label: "Keep disabled".into(),
                decline: true,
            },
        ],
        crate::DecisionContext::ResumeRemoved { .. } => vec![
            crate::DecisionOption {
                id: "reenable".into(),
                label: "Resume".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "keep".into(),
                label: "Keep it off".into(),
                decline: true,
            },
        ],
        crate::DecisionContext::GrantLost { .. } => vec![
            crate::DecisionOption {
                id: "check_now".into(),
                label: "Check now".into(),
                decline: false,
            },
            crate::DecisionOption {
                id: "keep_disabled".into(),
                label: "Keep disabled".into(),
                decline: true,
            },
        ],
    };
    crate::DecisionCard {
        dedup_key: Some("flow_decision:fixture".into()),
        flow_id: "flow-x".into(),
        version: 3,
        context,
        title: "Decision".into(),
        prompt: "Decide".into(),
        no_answer: None,
        args_digest: None,
        expires_in_ms: 60_000,
        require_presence: false,
        time_zone: jiff::tz::TimeZone::UTC,
        options,
    }
}

#[test]
fn reconcile_facts_are_plain_text_and_omit_an_absent_step() {
    let make = |step, unknown_reason| {
        flow_decision_card(crate::DecisionContext::Reconcile {
            run_id: "run-x".into(),
            run_admitted_at_ms: 1_777_593_600_000,
            step,
            call_key: "call-x".into(),
            op: "prefrontal.sink.digest".into(),
            attempts: 2,
            unknown_reason,
        })
    };
    let absent_step =
        crate::core_consent::decision_request(&make(None, crate::UnknownReason::ConnectionLost))
            .unwrap();
    assert_eq!(
        absent_step["facts"],
        json!([
            {"label":"Run","value":"2026-05-01 00:00 UTC"},
            {"label":"Call in doubt","value":"prefrontal.sink.digest, attempt 2"},
            {"label":"Why unknown","value":"The connection closed before a reply came."}
        ])
    );
    let with_step = crate::core_consent::decision_request(&make(
        Some("writer/send".into()),
        crate::UnknownReason::ConnectionLost,
    ))
    .unwrap();
    assert_eq!(
        with_step["facts"][1],
        json!({"label":"Step","value":"writer/send"})
    );

    for (reason, expected) in [
        (
            crate::UnknownReason::ReplyTimeout,
            "No reply came before the call's deadline.",
        ),
        (
            crate::UnknownReason::ReplyUnreadable,
            "The reply could not be read.",
        ),
        (
            crate::UnknownReason::BasalRestarted,
            "Basal restarted before the reply was saved.",
        ),
        (
            crate::UnknownReason::RetriesExhausted,
            "The retries ended without a clear answer.",
        ),
        (
            crate::UnknownReason::ProviderLostRun,
            "The provider lost track of the run.",
        ),
    ] {
        let request = crate::core_consent::decision_request(&make(None, reason)).unwrap();
        assert_eq!(request["facts"][2]["value"], expected);
    }
}

#[test]
fn reenable_facts_explain_run_and_dispatch_limits_with_plural_counts() {
    for (reason, limit, windows, why) in [
        (
            crate::DisabledReason::DispatchLimitSaturated,
            1,
            1,
            "It hit its limit of 1 call per 60-second window in 1 window in a row.",
        ),
        (
            crate::DisabledReason::RunLimitSaturated,
            3,
            2,
            "It hit its limit of 3 runs per 60-second window in 2 windows in a row.",
        ),
    ] {
        let card = flow_decision_card(crate::DecisionContext::Reenable {
            disabled_at_ms: 1_777_593_600_000,
            disabled_reason: reason,
            limit,
            window_ms: 60_000,
            saturated_windows: windows,
        });
        let request = crate::core_consent::decision_request(&card).unwrap();
        assert_eq!(
            request["facts"],
            json!([
                {"label":"Disabled at","value":"2026-05-01 00:00 UTC"},
                {"label":"Why disabled","value":why}
            ])
        );
    }
}

#[test]
fn grant_lost_facts_show_the_label_not_the_opaque_grant() {
    let card = flow_decision_card(crate::DecisionContext::GrantLost {
        provider: "plexus".into(),
        grant: "opaque:do-not-display-this".into(),
        grant_label: "Read GitHub for cortexkit/basal".into(),
        refused_at_ms: 1_777_593_600_000,
    });
    let request = crate::core_consent::decision_request(&card).unwrap();
    assert_eq!(
        request["facts"],
        json!([
            {"label":"Provider","value":"plexus"},
            {"label":"Grant","value":"Read GitHub for cortexkit/basal"},
            {"label":"Refused at","value":"2026-05-01 00:00 UTC"}
        ])
    );
    assert!(
        !request["facts"]
            .to_string()
            .contains("opaque:do-not-display-this")
    );
}

#[test]
fn phone_fact_values_are_truncated_on_utf8_boundaries() {
    let grant_label = "界".repeat(100);
    let card = flow_decision_card(crate::DecisionContext::GrantLost {
        provider: "plexus".into(),
        grant: "opaque".into(),
        grant_label,
        refused_at_ms: 1_777_593_600_000,
    });
    let request = crate::core_consent::decision_request(&card).unwrap();
    let grant = request["facts"][1]["value"].as_str().unwrap();
    assert!(grant.len() <= 200);
    assert!(grant.ends_with('…'));
    assert!(grant.is_char_boundary(grant.len()));
}

#[test]
fn consent_request_envelope_over_the_requester_limit_is_refused() {
    let card = flow_decision_card(crate::DecisionContext::GrantLost {
        provider: "plexus".into(),
        grant: "opaque".into(),
        grant_label: "g".repeat(1_310_720),
        refused_at_ms: 1_777_593_600_000,
    });
    assert!(crate::core_consent::decision_request(&card).is_err());
}

fn resume_card(template: &str, params: Value, expires_at: Option<i64>) -> crate::DecisionCard {
    flow_decision_card(crate::DecisionContext::ResumeRemoved {
        disabled_at_ms: 1_777_593_600_000,
        agent_id: "agent-athena".into(),
        template: template.into(),
        incarnation: 2,
        params,
        expires_at,
        code_hash: "ab".repeat(32),
    })
}

fn resume_rows(template: &str, params: Value) -> Vec<(String, String)> {
    let request =
        crate::core_consent::decision_request(&resume_card(template, params, None)).unwrap();
    request["facts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|fact| {
            assert_eq!(fact.as_object().unwrap().len(), 2);
            let text = |name: &str| fact[name].as_str().unwrap().to_owned();
            (text("label"), text("value"))
        })
        .collect()
}

fn rows(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(label, value)| ((*label).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn a_removed_automation_card_has_exactly_its_own_body_fields() {
    let mut card = resume_card("watch-file", json!({"path":"/work/a.log"}), Some(7));
    let request = crate::core_consent::decision_request(&card).unwrap();
    assert_eq!(
        request["flow_decision"],
        json!({"decision":"reenable","flow_id":"flow-x","version":3,
            "disabled_reason":"removed_by_person","disabled_at_ms":1_777_593_600_000_i64,
            "agent_id":"agent-athena","template":"watch-file","incarnation":2,
            "params":{"path":"/work/a.log"},"expires_at":7,"code_hash":"ab".repeat(32)})
    );
    assert_eq!(request["default"], "keep");
    assert_eq!(request["on_expiry"], "deny");
    assert_eq!(
        request["options"],
        json!([{"id":"reenable","label":"Resume","effect":"choose"},
            {"id":"keep","label":"Keep it off","effect":"decline"}])
    );

    let endless = resume_card("watch-file", json!({}), None);
    let request = crate::core_consent::decision_request(&endless).unwrap();
    assert_eq!(
        request["flow_decision"].get("expires_at"),
        Some(&Value::Null)
    );

    card.options[0].id = "resume".into();
    assert!(crate::core_consent::decision_request(&card).is_err());
}

#[test]
fn a_removed_automation_card_shows_every_setting_in_plain_words() {
    assert_eq!(
        resume_rows(
            "watch-file",
            json!({"note":"Look at it","every":"15m","text":"FAILED","condition":"lacks",
                "path":"/work/basal/build.log"})
        ),
        rows(&[
            ("Automation", "File watch"),
            ("File", "/work/basal/build.log"),
            ("Wake when the file", "lacks"),
            ("Text", "FAILED"),
            ("Check every", "15 minutes"),
            ("Ends", "Until stopped"),
            ("Note for the Fonso", "Look at it"),
        ])
    );
    assert_eq!(
        resume_rows(
            "watch-git",
            json!({"repo":"/work/basal","ref":"","condition":"commit_matching",
                "pattern":"release","every":"1h","note":""})
        ),
        rows(&[
            ("Automation", "Git watch"),
            ("Repository", "/work/basal"),
            ("Ref", "Not set"),
            ("Wake when", "new commit"),
            ("Commit subject contains", "release"),
            ("Check every", "1 hour"),
            ("Ends", "Until stopped"),
            ("Note for the Fonso", "Not set"),
        ])
    );
    assert_eq!(
        resume_rows(
            "cortexkit--flow-watch-github",
            json!({"repo":"cortexkit/basal","kind":"pr","number":412,"state":"any_change"})
        ),
        rows(&[
            ("Automation", "GitHub watch"),
            ("Repository", "cortexkit/basal"),
            ("Kind", "PR"),
            ("Number", "412"),
            ("Wake when", "changed"),
            ("Ends", "Until stopped"),
        ])
    );
    // In an unknown template a familiar name can mean something else, so each
    // setting has only its type and name, and its value is shown as stored.
    assert_eq!(
        resume_rows(
            "lab-watch",
            json!({"repo":"a/b","every":"1d","mail_box":"none","note":"Hi","number":3,
                "at":"2026-05-01T07:00:00Z"})
        ),
        rows(&[
            ("Template", "lab-watch"),
            ("Text setting: at", "2026-05-01T07:00:00Z"),
            ("Text setting: every", "1d"),
            ("Text setting: mail_box", "none"),
            ("Text setting: note", "Hi"),
            ("Number setting: number", "3"),
            ("Text setting: repo", "a/b"),
            ("Ends", "Until stopped"),
        ])
    );
    assert_eq!(
        resume_rows("watch-file", json!({"path":"/a","mode":"x"})),
        rows(&[
            ("Automation", "File watch"),
            ("File", "/a"),
            ("Text setting: mode", "x"),
            ("Ends", "Until stopped"),
        ])
    );
    assert_eq!(
        resume_rows("daily-check-in", json!({"at":"0 9 * * 1-5","zone":"UTC"}))[1..3],
        rows(&[("Daily time and days", "0 9 * * 1-5"), ("Time zone", "UTC")])
    );
    let at = |at: &str| resume_rows("remind-at", json!({"at":at}))[1].1.clone();
    assert_eq!(at("2026-05-01T07:00:00Z"), "2026-05-01 07:00 UTC");
    assert_eq!(at("2026-05-01T07:00:30.250Z"), "2026-05-01 07:00:30.25 UTC");
}

/// The card's labels and enum values are the titles and labels in the manifests of
/// the templates, under their names here and in the Catalog.
#[test]
fn a_removed_automation_card_uses_the_words_of_the_templates_manifests() {
    for template in [
        "watch-file",
        "watch-git",
        "watch-github",
        "github-ci-watch",
        "github-repo-events",
        "review-findings",
        "remind-at",
        "remind-every",
        "daily-check-in",
    ] {
        let path = format!(
            "{}/../../templates/{template}/manifest.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let manifest: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        for (name, setting) in manifest["params"].as_object().unwrap() {
            let title = match name.as_str() {
                "note" => "Note for the Fonso",
                _ => setting["title"].as_str().unwrap(),
            };
            let values: Vec<&str> = match setting["values"].as_array() {
                Some(values) => values.iter().map(|value| value.as_str().unwrap()).collect(),
                None => vec!["x"],
            };
            for value in values {
                let shown = setting["labels"][value].as_str().unwrap_or(value);
                for id in [template.to_owned(), format!("cortexkit--flow-{template}")] {
                    let rows = resume_rows(&id, json!({name:value}));
                    assert_eq!(rows.len(), 3, "{id} {name}");
                    assert_eq!(rows[0].0, "Automation");
                    assert!(
                        rows.contains(&(title.into(), shown.into())),
                        "{id} {rows:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn a_removed_automation_card_says_when_it_ends_in_the_given_zone() {
    let mut card = resume_card("remind-at", json!({}), Some(1_798_304_400_000));
    card.time_zone = jiff::tz::TimeZone::get("Europe/Madrid").unwrap();
    let request = crate::core_consent::decision_request(&card).unwrap();
    assert_eq!(
        request["facts"][1],
        json!({"label":"Ends","value":"2026-12-26 18:00 CET"})
    );
}

#[test]
fn a_removed_automation_card_never_cuts_a_value() {
    // The longest note a template takes is shown even if every byte of it has to
    // be written out.
    for (note, shown) in [
        ("n".repeat(4096), "n".repeat(4096)),
        (" ".repeat(4096), "\\u{20}".repeat(4096)),
        ("\u{200b}".repeat(1365), "\\u{200b}".repeat(1365)),
    ] {
        let rows = resume_rows("watch-file", json!({"note":note}));
        assert_eq!(rows.last().unwrap().1, shown);
    }

    let refused = |template: &str, params: Value| {
        crate::core_consent::decision_request(&resume_card(template, params, None)).is_err()
    };
    assert!(refused(
        "watch-file",
        json!({"text":"x".repeat(6 * 4096 + 1)})
    ));
    let many = |count: usize| {
        let settings = (0..count).map(|n| (format!("s{n}"), json!("v")));
        Value::Object(settings.collect())
    };
    assert!(!refused("lab-watch", many(22)));
    assert!(refused("lab-watch", many(23)));
}

#[test]
fn a_removed_automation_card_that_cannot_be_shown_is_refused() {
    let refused = |card: &crate::DecisionCard| crate::core_consent::decision_request(card).is_err();
    for value in [
        json!(null),
        json!(true),
        json!(1.5),
        json!(["a"]),
        json!({"a":1}),
    ] {
        assert!(refused(&resume_card("lab-watch", json!({"x":value}), None)));
    }
    for name in ["", "Repository", "a b", "x\u{202e}"] {
        assert!(refused(&resume_card("lab-watch", json!({name:"v"}), None)));
    }
    assert!(refused(&resume_card("lab-watch", json!([]), None)));
    assert!(refused(&resume_card("", json!({}), None)));
    assert!(refused(&resume_card(
        "watch-file",
        json!({}),
        Some(i64::MAX)
    )));
    let good = resume_card("watch-file", json!({}), None);
    assert!(!refused(&good));
    let changed = |change: &dyn Fn(&mut String, &mut String)| {
        let mut card = good.clone();
        let crate::DecisionContext::ResumeRemoved {
            agent_id,
            code_hash,
            ..
        } = &mut card.context
        else {
            unreachable!()
        };
        change(agent_id, code_hash);
        card
    };
    assert!(refused(&changed(&|agent, _| *agent = " ".into())));
    assert!(refused(&changed(&|_, hash| *hash = "AB".repeat(32))));
    assert!(refused(&changed(&|_, hash| *hash = "ab".repeat(31))));
}

#[test]
fn hidden_and_directional_characters_are_written_out() {
    use crate::consent::visible_text;
    for (text, shown) in [
        ("plain text, C:\\work\\u", "plain text, C:\\work\\u"),
        ("Grüße, 東京 🙂", "Grüße, 東京 🙂"),
        ("a\u{202e}b", "a\\u{202e}b"),
        (
            "a\u{2066}\u{200b}\n\u{a0}b",
            "a\\u{2066}\\u{200b}\\u{a}\\u{a0}b",
        ),
        (" two  words ", "\\u{20}two  words\\u{20}"),
        ("  ", "\\u{20}\\u{20}"),
        ("a\\u{202e}b", "a\\u{5c}u{202e}b"),
        ("", ""),
    ] {
        assert_eq!(visible_text(text), shown, "{text:?}");
    }
    assert_eq!(
        resume_rows("watch-file", json!({"text":"ERROR ","path":"/a\u{202e}b"}))[1..3],
        rows(&[("File", "/a\\u{202e}b"), ("Text", "ERROR\\u{20}")])
    );
    // A text that says "not set" isn't an empty one.
    assert_eq!(
        resume_rows("watch-file", json!({"text":"Not set"}))[1].1,
        "“Not set”"
    );
}

#[test]
fn an_answer_about_a_removed_automation_repeats_its_whole_context() {
    let card = resume_card("watch-file", json!({"path":"/work/a.log"}), None);
    let body = crate::core_consent::flow_decision_body(&card);
    let record = |body: &Value| {
        json!({"elicitation_id":"el","state":"answered","answered_choice_id":"reenable",
            "presence":"verified","flow_decision":body})
    };
    let answer = crate::core_consent::decision_answer(&record(&body)).unwrap();
    assert_eq!(answer.decision, crate::DecisionKind::Reenable);
    assert_eq!(answer.grant_context.as_ref(), Some(&card.context));

    for name in body.as_object().unwrap().keys() {
        if name == "disabled_reason" {
            continue;
        }
        let mut short = body.clone();
        short.as_object_mut().unwrap().remove(name);
        assert!(
            crate::core_consent::decision_answer(&record(&short)).is_err(),
            "without {name}"
        );
    }
    for (name, value) in [
        ("limit", json!(1)),
        ("incarnation", json!(-1)),
        ("params", json!([])),
        ("expires_at", json!("soon")),
    ] {
        let mut bad = body.clone();
        bad[name] = value;
        assert!(
            crate::core_consent::decision_answer(&record(&bad)).is_err(),
            "with another {name}"
        );
    }

    // An answer about a saturated limit carries no context, as before.
    let ordinary = flow_decision_card(crate::DecisionContext::Reenable {
        disabled_at_ms: 0,
        disabled_reason: crate::DisabledReason::RunLimitSaturated,
        limit: 1,
        window_ms: 60_000,
        saturated_windows: 1,
    });
    let body = crate::core_consent::flow_decision_body(&ordinary);
    let answer = crate::core_consent::decision_answer(&record(&body)).unwrap();
    assert_eq!(answer.grant_context, None);
}
