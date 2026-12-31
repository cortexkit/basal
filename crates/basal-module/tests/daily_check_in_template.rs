//! Runs the shipped template through the real worker and durable KV.
mod common;

use std::sync::{Arc, Mutex};

use basal_core::{CallRow, RunState};
use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, HostOutcome, InstallStatus,
    MockCatalog, MockConsent, OpDecl, OpKind, TransportError,
};
use basal_module::{caller::Caller, module::Hosts};
use basal_proto::{CallKind, JsonText, Primitive};
use common::{Fixture, Options};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = include_str!("../../../templates/daily-check-in/manifest.json");
const SCRIPT: &str = include_str!("../../../templates/daily-check-in/flow.js");
const VERSION: u32 = 6;
const SAMPLE: &str =
    include_str!("../../../test-vectors/board-reports-check-in-v1/reports-check-in.json");
const SAMPLE_SHA256: &str = "6ffd6ac7960f45f08d10326af2b754f4287caabcf278e62269e8cee543d76f17";
const OWNER: &str = "agent_supervisor";
const OTHER: &str = "agent_operations";
const NOW: u64 = 1_800_000_000_000;
const DUE: &str = "2027-01-15T08:00:00Z";

fn parse(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn sample(case: &str) -> Value {
    let vectors = parse(SAMPLE);
    vectors.get(case).unwrap().clone()
}

fn outcome(result: Result<Value, Value>) -> Dispatched {
    let text = |value: Value| JsonText::new(value.to_string()).unwrap();
    Dispatched::Completed(match result {
        Ok(value) => HostOutcome::fulfilled(text(value)),
        Err(error) => HostOutcome::rejected(text(error)),
    })
}

struct CheckInHost {
    mock: MockHost,
    reports: Mutex<Result<Value, Value>>,
    board: Mutex<Value>,
    digest_error: Mutex<Option<Value>>,
    requests: Mutex<Vec<(CallKind, Value)>>,
}

impl CheckInHost {
    fn answer(&self, request: &CallRequest) -> Option<Dispatched> {
        let result = match &request.kind {
            CallKind::Op { module, op } if module == "prefrontal" => match op.as_str() {
                "board.reports_check_in" => self.reports.lock().unwrap().clone(),
                "board.read" => Ok(self.board.lock().unwrap().clone()),
                _ => return None,
            },
            CallKind::Primitive(Primitive::SinkDigest) => self
                .digest_error
                .lock()
                .unwrap()
                .take()
                .map_or_else(|| Ok(json!({"ok":true})), Err),
            _ => return None,
        };
        self.requests
            .lock()
            .unwrap()
            .push((request.kind.clone(), parse(request.args.as_str())));
        Some(outcome(result))
    }
}

impl Host for CheckInHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
    }

    fn classify(&self, kind: &CallKind) -> CallClass {
        if matches!(kind, CallKind::Op { module, .. } if module == "prefrontal") {
            CallClass::Query
        } else {
            self.mock.classify(kind)
        }
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        self.answer(request)
            .map_or_else(|| self.mock.dispatch(request), Ok)
    }

    fn dispatch_classified(
        &self,
        request: &CallRequest,
        class: CallClass,
    ) -> Result<Dispatched, TransportError> {
        self.answer(request)
            .map_or_else(|| self.mock.dispatch_classified(request, class), Ok)
    }

    fn dispatch_committed(&self, request: &CallRequest) {
        self.mock.dispatch_committed(request);
    }

    fn now_ms(&self) -> f64 {
        self.mock.now_ms()
    }

    fn random(&self) -> f64 {
        self.mock.random()
    }

    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.mock.attach(sink);
    }

    fn install_status(&self, flow: &str, version: u32) -> Result<InstallStatus, TransportError> {
        self.mock.install_status(flow, version)
    }
}

struct Test {
    f: Fixture,
    host: Arc<CheckInHost>,
    flow: String,
    runs: usize,
}

struct Run {
    result: Value,
    requests: Vec<(CallKind, Value)>,
    calls: Vec<CallRow>,
}

impl Run {
    fn digest(&self) -> Option<&Value> {
        let mut digests = self.requests.iter().filter_map(|(kind, args)| {
            (*kind == CallKind::Primitive(Primitive::SinkDigest)).then_some(args)
        });
        let first = digests.next();
        assert!(digests.next().is_none(), "sent more than one digest");
        first
    }

    fn body(&self) -> &str {
        let wake = self.digest().expect("expected one wake digest");
        assert_eq!(wake["agent"], OWNER);
        assert_eq!(wake["action"], "wake");
        wake["item"]["body"].as_str().unwrap()
    }

    fn op(&self, expected: &str) -> &Value {
        self.requests
            .iter()
            .find_map(|(kind, args)| match kind {
                CallKind::Op { module, op } if module == "prefrontal" && op == expected => {
                    Some(args)
                }
                _ => None,
            })
            .expect("expected the prefrontal call")
    }

    fn saves(&self) -> Vec<Value> {
        self.calls
            .iter()
            .filter(|row| row.kind == CallKind::Primitive(Primitive::KvSet))
            .map(|row| parse(row.args.as_str()))
            .collect()
    }
}

impl Test {
    fn new() -> Self {
        let host = Arc::new(CheckInHost {
            mock: MockHost::new(),
            reports: Mutex::new(Ok(sample("full_snapshot"))),
            board: Mutex::new(board_read(&[])),
            digest_error: Mutex::new(None),
            requests: Mutex::new(Vec::new()),
        });
        let catalog = MockCatalog::standard();
        catalog.add_named_agent(OWNER, "Supervisor");
        catalog.add_named_agent(OTHER, "Operations");
        catalog.set_flow_capable("prefrontal", true);
        for op in ["board.read", "board.reports_check_in"] {
            catalog.set_op(
                "prefrontal",
                op,
                OpDecl {
                    kind: Some(OpKind::Query),
                    cause_echo: false,
                    shell_capable: false,
                },
            );
        }
        let f = common::fixture(
            "daily-check-in",
            Options {
                hosts: Some(Hosts {
                    host: host.clone(),
                    catalog: Arc::new(catalog),
                    consent: Arc::new(MockConsent::new()),
                    transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                    hooks: Arc::new(basal_core::NoHooks),
                }),
                dry_run_max_fires: Some(0),
                ..Options::with_worker()
            },
        );
        let package = f
            .module
            .handle(
                &Caller::Core,
                "package.register",
                json!({"script":SCRIPT,"manifest":MANIFEST}),
            )
            .unwrap();
        assert_eq!(package["package"], "daily-check-in");
        assert_eq!(package["version"], VERSION);
        assert_eq!(package["new"], true);
        f.module
            .rt
            .approve_package_fixture("daily-check-in", VERSION)
            .unwrap();
        let instance =
            basal_core::schedule::spec::with_system_zone_for_test(Some("Europe/Berlin"), || {
                f.module
                    .handle(
                        &common::agent(OWNER),
                        "flow.instantiate",
                        json!({"template":"daily-check-in","version":VERSION,"expires_in":"365d"}),
                    )
                    .unwrap()
            });
        assert_eq!(
            instance["params"],
            json!({"at":"0 9 * * 1-5","zone":"Europe/Berlin"})
        );
        Self {
            f,
            host,
            flow: instance["flow_id"].as_str().unwrap().to_owned(),
            runs: 0,
        }
    }

    fn reports(&self, reply: Result<Value, Value>) {
        *self.host.reports.lock().unwrap() = reply;
    }

    fn run(&mut self, now: u64, due: &str, state: RunState) -> Run {
        self.host.requests.lock().unwrap().clear();
        self.host.mock.set_clock(now as f64);
        self.runs += 1;
        let trigger = JsonText::new(json!({"kind":"schedule","due":due}).to_string()).unwrap();
        let run = self
            .f
            .module
            .rt
            .admit_trigger(&self.flow, &format!("run-{}", self.runs), trigger)
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned();
        self.f.module.engine.run_until_idle(1000).unwrap();
        let done = self.f.module.rt.run(&run).unwrap();
        assert_eq!(done.state, state, "{done:#?}");
        Run {
            result: done.result.as_deref().map_or(Value::Null, parse),
            requests: self.host.requests.lock().unwrap().clone(),
            calls: self.f.module.rt.calls(&run).unwrap(),
        }
    }

    fn check(&mut self) -> Run {
        self.run(NOW, DUE, RunState::Succeeded)
    }
}

/// A persona brings the check-in with the template's own values. Core keeps such a
/// copy, so it has no instance row.
#[test]
fn a_check_in_from_a_persona_shows_when_it_comes() {
    let t = Test::new();
    let copy = basal_core::schedule::spec::with_system_zone_for_test(Some("Europe/Berlin"), || {
        t.f.module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({"package":"daily-check-in","version":VERSION,"agent_id":OTHER,"generation":1}),
            )
            .unwrap()
    });
    let details =
        t.f.module
            .handle(
                &Caller::Operator,
                "flow.details",
                json!({"flow_id":copy["flow_id"]}),
            )
            .unwrap();
    let overview =
        t.f.module
            .handle(&Caller::Operator, "flow.overview", json!({}))
            .unwrap();
    let row = overview["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == copy["flow_id"])
        .unwrap();
    for row in [row, &details] {
        assert_eq!(
            row["params"],
            json!({"at":"0 9 * * 1-5","zone":"Europe/Berlin"}),
            "{row}"
        );
        assert_eq!(row["trigger"], "cron 0 9 * * 1-5, Europe/Berlin", "{row}");
        assert_eq!(
            row["when"]["schedule"],
            json!({"cron":"0 9 * * 1-5","tz":"Europe/Berlin"}),
            "{row}"
        );
    }
}

/// The person says "check in at half past seven, on Saturdays too", and the Fonso
/// changes the check-in that its persona brought.
#[test]
fn a_fonso_moves_the_check_in_that_its_persona_brings() {
    let t = Test::new();
    let handle = |caller: &Caller, method: &str, params: Value| {
        basal_core::schedule::spec::with_system_zone_for_test(Some("Europe/Berlin"), || {
            t.f.module.handle(caller, method, params).unwrap()
        })
    };
    let ensure = |generation: i64| {
        handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"daily-check-in","version":VERSION,"agent_id":OTHER,"generation":generation}),
        )
    };
    let copy = ensure(1);
    let set = handle(
        &common::agent(OTHER),
        "flow.instantiate",
        json!({"template":"daily-check-in","params":{"at":"30 7 * * 1-6"},"expires_in":"30d"}),
    );
    assert_eq!(set["flow_id"], copy["flow_id"]);
    assert_eq!(set["new"], false);
    let details = handle(
        &Caller::Operator,
        "flow.details",
        json!({"flow_id":copy["flow_id"]}),
    );
    assert_eq!(details["trigger"], "cron 30 7 * * 1-6, Europe/Berlin");
    assert_eq!(ensure(2)["params"], set["params"]);
}

fn board_read(items: &[Value]) -> Value {
    let mut reply = parse(include_str!(
        "../../../test-vectors/board-read-v1/reply.json"
    ));
    let mut owner = reply["boards"][0].clone();
    owner["agent_id"] = json!(OWNER);
    owner["board"]["sessionId"] = json!(OWNER);
    owner["board"]["laneBlocks"] = json!([
        {"id":"work","title":"Work","status":"active","items":items},
        {"id":"retired","title":"Retired","status":"retired","items":[
            own_item("Retired item", "active", NOW - 1)
        ]}
    ]);
    reply["boards"] = json!([reply["boards"][1], owner]);
    reply["boards"][0]["board"]["laneBlocks"] = json!([
        {"id":"other","status":"active","items":[own_item("Other board item", "active", NOW - 1)]}
    ]);
    reply
}

fn own_item(id: &str, state: &str, eta: u64) -> Value {
    json!({"id":id,"text":id,"state":state,"eta_ms":eta})
}

fn quiet_delta(cursor: &str) -> Value {
    let mut reply = sample("full_snapshot");
    reply["cursor"] = json!(cursor);
    reply["reset"] = json!(false);
    reply
}

#[test]
fn reports_check_in_vector_is_pinned() {
    let hash = format!("{:x}", Sha256::digest(SAMPLE.as_bytes()));
    assert_eq!(hash, SAMPLE_SHA256);
    assert_eq!(
        format!("{hash}  reports-check-in.json\n"),
        include_str!("../../../test-vectors/board-reports-check-in-v1/SHA256SUMS")
    );
    assert_eq!(
        sample("empty_report"),
        sample("full_snapshot")["reports"][1]
    );
}

#[test]
fn first_check_in_wakes_with_a_full_summary_and_owner_only_grants() {
    let manifest = parse(MANIFEST);
    assert_eq!(manifest["audience"], json!({"kind":"agent","id":"$self"}));
    assert_eq!(manifest["board_read"], json!(["$audience"]));
    assert_eq!(
        manifest["sinks"],
        json!([{"agent":"$audience","digest_max":"wake"}])
    );
    assert_eq!(
        manifest["ops"],
        json!([
            {"module":"prefrontal","op":"board.reports_check_in"},
            {"module":"prefrontal","op":"board.read"}
        ])
    );
    for grant in ["net", "fs", "git", "rooms", "board", "facts", "status"] {
        assert!(manifest.get(grant).is_none(), "unexpected grant {grant}");
    }

    let mut t = Test::new();
    *t.host.board.lock().unwrap() = board_read(&[
        own_item("My late task", "pending", NOW - 7_200_000),
        own_item("Already done", "done", NOW - 1),
        own_item("Not yet due", "blocked", NOW + 1),
    ]);
    let run = t.check();
    assert_eq!(run.op("board.reports_check_in"), &json!({}));
    let read = run.op("board.read");
    assert_eq!(
        read,
        &json!({"stamp":read["stamp"],"audience":{"agents":[OWNER]},"limit":1})
    );
    assert_eq!(read["stamp"]["agent_id"], OWNER);
    assert_eq!(read["stamp"]["flow_id"], t.flow);
    assert_eq!(
        run.digest().unwrap()["replace_key"],
        format!("daily-check-in:{DUE}")
    );
    assert_eq!(
        run.body(),
        concat!(
            "PLEX\n",
            "- Overdue: Ship release notes (less than 1 min overdue)\n",
            "- Overdue: Cancel backup task (less than 1 min overdue)\n",
            "- Blocked: Confirm staging handoff (waiting on Supervisor)\n",
            "- Asks waiting on the person: Should I publish the notes now?\n",
            "Quiet: QUIET\n",
            "Your overdue items\n",
            "- Overdue: My late task (2 h overdue)",
        )
    );
    assert_eq!(
        run.saves()[0]["value"]["cursor"],
        sample("full_snapshot")["cursor"]
    );
}

#[test]
fn delta_with_changed_rows_wakes_and_renders_transitions() {
    let mut t = Test::new();
    let mut before = sample("full_snapshot");
    // Keep the tracked memberships equal so only changed rows can wake the delta.
    before["reports"][0]["overdue"] = json!([]);
    t.reports(Ok(before.clone()));
    t.check();
    t.reports(Ok(sample("delta")));
    let run = t.check();
    assert_eq!(
        run.op("board.reports_check_in"),
        &json!({"cursor":before["cursor"]})
    );
    let body = run.body();
    assert!(
        body.contains("Release notes shipped (active → done)"),
        "{body}"
    );
    assert!(body.contains("Send announcement (new → pending)"), "{body}");
    assert!(
        body.contains("Cancel backup task (active → removed)"),
        "{body}"
    );
    assert!(body.contains("Quiet: New report, QUIET"), "{body}");
}

#[test]
fn unchanged_second_check_in_saves_the_cursor_without_a_wake() {
    let mut t = Test::new();
    t.check();
    let mut reply = quiet_delta("unchanged");
    reply["reports"][0]["overdue"]
        .as_array_mut()
        .unwrap()
        .reverse();
    reply["reports"].as_array_mut().unwrap().reverse();
    t.reports(Ok(reply));
    let run = t.check();
    assert!(run.digest().is_none());
    assert_eq!(run.saves()[0]["value"]["cursor"], "unchanged");
}

#[test]
fn overdue_membership_change_wakes_without_changed_rows() {
    let mut t = Test::new();
    t.check();
    let mut reply = quiet_delta("one-currently-overdue");
    reply["reports"][0]["overdue"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    t.reports(Ok(reply));
    let run = t.check();
    let body = run.body();
    assert!(body.contains("Cancel backup task"), "{body}");
    assert!(!body.contains("Ship release notes"), "{body}");
    assert_eq!(run.saves()[0]["value"]["cursor"], "one-currently-overdue");
}

#[test]
fn wait_target_open_ask_and_own_overdue_changes_each_wake() {
    let mut t = Test::new();
    t.check();
    let mut reply = quiet_delta("wait-repointed");
    reply["reports"][0]["blocked"][0]["wait"]["ref"] = json!("peer:agent_other");
    // The label stays the same; the dependency identity changes.
    t.reports(Ok(reply.clone()));
    t.check().body();
    reply["reports"][0]["asks_to_person"] = json!([]);
    t.reports(Ok(reply));
    let closed = t.check();
    assert!(!closed.body().contains("Asks waiting on the person"));

    *t.host.board.lock().unwrap() = board_read(&[own_item("My late task", "active", NOW - 1)]);
    assert!(t.check().body().contains("Your overdue items"));
    assert!(t.check().digest().is_none());
}

#[test]
fn reset_with_no_changes_wakes_and_same_due_reuses_the_replace_key() {
    let mut t = Test::new();
    let first = t.check();
    let later = t.run(NOW + 24 * 3_600_000, DUE, RunState::Succeeded);
    assert!(later.body().contains("Ship release notes"));
    assert_eq!(
        later.digest().unwrap()["replace_key"],
        first.digest().unwrap()["replace_key"]
    );
    let next_due = t.run(
        NOW + 24 * 3_600_000,
        "2027-01-16T08:00:00Z",
        RunState::Succeeded,
    );
    assert_ne!(
        next_due.digest().unwrap()["replace_key"],
        first.digest().unwrap()["replace_key"]
    );
}

#[test]
fn omitted_rows_are_counted_per_list_and_empty_reports_are_quiet() {
    let mut t = Test::new();
    t.reports(Ok(sample("omitted")));
    let run = t.check();
    let body = run.body();
    assert!(body.contains("BULK\n"), "{body}");
    assert!(body.contains("- Overdue: +2 more"), "{body}");
    assert!(
        body.contains("- Asks waiting on the person: +2 more"),
        "{body}"
    );
    assert!(body.contains("Quiet: New report, QUIET"), "{body}");
}

#[test]
fn failed_digest_does_not_save_the_cursor_or_memberships() {
    let mut t = Test::new();
    t.check();
    let delta = sample("delta");
    t.reports(Ok(delta.clone()));
    *t.host.digest_error.lock().unwrap() =
        Some(json!({"code":"unavailable","message":"digest failed"}));
    let failed = t.run(NOW, DUE, RunState::Failed);
    assert!(failed.digest().is_some());
    assert!(failed.saves().is_empty());

    let retried = t.check();
    assert_eq!(
        retried.op("board.reports_check_in"),
        failed.op("board.reports_check_in")
    );
    assert_eq!(
        retried.op("board.reports_check_in")["cursor"],
        sample("full_snapshot")["cursor"]
    );
    assert_eq!(
        retried.digest().unwrap()["replace_key"],
        failed.digest().unwrap()["replace_key"]
    );
    assert_eq!(retried.saves()[0]["value"]["cursor"], delta["cursor"]);
}

#[test]
fn a_check_in_that_cannot_read_the_reports_fails_and_saves_nothing() {
    let mut t = Test::new();
    t.check();
    for refusal in [
        json!({"code":"unavailable","message":"reports unavailable"}),
        sample("not_permitted"),
    ] {
        t.reports(Err(refusal.clone()));
        let run = t.run(NOW, DUE, RunState::Failed);
        assert_eq!(
            run.requests.len(),
            1,
            "called another service after refusal"
        );
        assert!(run.saves().is_empty());
    }
    t.reports(Ok(quiet_delta("recovered")));
    let recovered = t.check();
    assert_eq!(
        recovered.op("board.reports_check_in")["cursor"],
        sample("full_snapshot")["cursor"]
    );
    assert!(recovered.digest().is_none());
    assert_eq!(recovered.saves()[0]["value"]["cursor"], "recovered");
}

#[test]
fn a_check_in_that_cannot_read_its_own_board_fails_and_saves_nothing() {
    let mut t = Test::new();
    let mut unreadable = board_read(&[]);
    let own = &mut unreadable["boards"][1];
    let agent = own["agent_id"].clone();
    *own = json!({"agent_id":agent,"error":{"code":"board_read_too_large"}});
    *t.host.board.lock().unwrap() = unreadable;
    let run = t.run(NOW, DUE, RunState::Failed);
    assert!(run.digest().is_none());
    assert!(run.saves().is_empty());
}

#[test]
fn too_many_reports_wakes_once_for_each_distinct_count() {
    let mut t = Test::new();
    t.check();
    for (count, expect_wake) in [(31, true), (31, false), (32, true), (31, false)] {
        t.reports(Err(
            json!({"code":"too_many_reports","message":"too many reports",
            "detail":{"report_count":count}}),
        ));
        let run = t.check();
        assert_eq!(run.result["refusal"], "too_many_reports");
        if expect_wake {
            assert!(run.body().contains(&format!("({count} direct reports)")));
            assert_eq!(run.saves().len(), 1);
        } else {
            assert!(run.digest().is_none());
            assert!(run.saves().is_empty());
        }
        assert_eq!(
            run.op("board.reports_check_in")["cursor"],
            sample("full_snapshot")["cursor"]
        );
    }
}

#[test]
fn digest_trims_whole_lines_and_counts_omissions_under_the_utf8_cap() {
    let mut t = Test::new();
    let mut replies = sample("omitted");
    let report = &mut replies["reports"][0];
    let name = "BULK – 予定の確認";
    report["name"] = json!(name);
    for (key, field) in [("overdue", "text"), ("asks_to_person", "question")] {
        for (index, row) in report[key].as_array_mut().unwrap().iter_mut().enumerate() {
            row[field] = json!(format!("{index}: {}", "🗓".repeat(60)));
        }
    }
    t.reports(Ok(replies));
    let run = t.check();
    let body = run.body();
    assert!(body.len() <= 4000, "{} bytes: {body}", body.len());
    assert!(body.starts_with(&format!("{name}\n")));
    assert!(body.contains("\nPLEX\n"));
    assert!(body.contains("Quiet: New report, QUIET"));
    let bulk = body.split("\nPLEX\n").next().unwrap();
    for label in ["Overdue", "Asks waiting on the person"] {
        let lines: Vec<_> = bulk
            .lines()
            .filter_map(|line| line.strip_prefix(&format!("- {label}: ")))
            .collect();
        let (more, shown) = lines.split_last().unwrap();
        assert!(!shown.is_empty() && shown.len() < 20, "{bulk}");
        assert_eq!(*more, format!("+{} more", 22 - shown.len()));
        for (index, line) in shown.iter().enumerate() {
            assert!(
                line.starts_with(&format!("{index}: {}", "🗓".repeat(60))),
                "{line}"
            );
        }
    }
}
