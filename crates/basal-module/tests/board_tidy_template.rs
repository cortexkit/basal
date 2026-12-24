//! Offline execution of the shipped package through the real worker and durable KV.
mod common;

use std::sync::{Arc, Mutex};

use basal_core::{Manifest, NoHooks, RunState};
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

const MANIFEST: &str = include_str!("../../../templates/board-tidy/manifest.json");
const SCRIPT: &str = include_str!("../../../templates/board-tidy/flow.js");
const VERSION: u32 = 13;
const V1_MANIFEST: &str = include_str!("fixtures/board-tidy-v1/manifest.json");
const V1_SCRIPT: &str = include_str!("fixtures/board-tidy-v1/flow.js");
const V10_MANIFEST: &str = include_str!("fixtures/board-tidy-v10/manifest.json");
const V10_SCRIPT: &str = include_str!("fixtures/board-tidy-v10/flow.js");
const LEGACY_MANIFEST: &str = include_str!("../../../flows/board-hygiene/manifest.json");
const LEGACY_SCRIPT: &str = include_str!("../../../flows/board-hygiene/flow.js");
const OWNER: &str = "ag_test";
const WAIT_ROOT_REPLY: &str = include_str!("fixtures/board-wait-root-v1/read.json");
const WAIT_ROOT_AGENT: &str = "ag_root_waiter";
const WAIT_ROOT_SHA256: &str = "3c33d9f9dbd913425006cc786d2a2cd44e72a8e92d3a9a6a92ce09d2c5227bb9";
const MIN: u64 = 60_000;
const HOUR: u64 = 60 * MIN;
const NOW: u64 = 1_700_000_000_000;

macro_rules! waits_vector {
    ($name:literal) => {
        include_str!(concat!(
            "../../../test-vectors/board-waits-on-me-v1/",
            $name
        ))
    };
}

macro_rules! unsettled_vector {
    ($name:literal) => {
        include_str!(concat!("../../../test-vectors/work-unsettled-v1/", $name))
    };
}

fn parse(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn empty_waits() -> Value {
    parse(waits_vector!("empty.json"))["reply"].clone()
}

fn page(pages: &[Value], args: &Value, empty: Value) -> Value {
    match args.get("cursor") {
        None => pages.first().cloned().unwrap_or(empty),
        Some(cursor) => pages
            .iter()
            .position(|page| page["next_cursor"] == *cursor)
            .and_then(|index| pages.get(index + 1))
            .cloned()
            .unwrap_or(json!({"unexpected_cursor":cursor})),
    }
}

#[derive(Default)]
struct BoardHost {
    mock: MockHost,
    boards: Mutex<Vec<Value>>,
    waits: Mutex<Vec<Value>>,
    unsettled: Mutex<Vec<Value>>,
    activity: Mutex<Value>,
    calls: Mutex<Vec<(String, Value)>>,
}

impl BoardHost {
    fn answer(&self, request: &CallRequest) -> Option<Dispatched> {
        let args = parse(request.args.as_str());
        let (op, result) = match &request.kind {
            CallKind::Op { module, op } if module == "prefrontal" => {
                let result = match op.as_str() {
                    "board.read" => json!({"boards":*self.boards.lock().unwrap(),
                        "next_cursor":null,"page_cap":16}),
                    "board.waits_on_me" => page(&self.waits.lock().unwrap(), &args, empty_waits()),
                    "work.unsettled" => {
                        page(&self.unsettled.lock().unwrap(), &args, json!({"items":[]}))
                    }
                    _ => return None,
                };
                (op.as_str(), result)
            }
            CallKind::Primitive(Primitive::Facts) => (
                "facts",
                json!({"activity":{"primary_turn_end_at":*self.activity.lock().unwrap()}}),
            ),
            CallKind::Primitive(Primitive::SinkDigest) => ("sink.digest", json!({"ok":true})),
            _ => return None,
        };
        self.calls.lock().unwrap().push((op.into(), args));
        let outcome = HostOutcome::fulfilled(JsonText::new(result.to_string()).unwrap());
        Some(Dispatched::Completed(outcome))
    }

    fn args(&self, op: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == op)
            .map(|(_, args)| args.clone())
            .collect()
    }
}

impl Host for BoardHost {
    fn supports_core_capability(&self, capability: &str) -> bool {
        matches!(
            capability,
            basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1
                | basal_host::core_host::FLOW_DIGEST_WITHDRAW_V1
        )
    }
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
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
    host: Arc<BoardHost>,
    flow: String,
    owner: String,
    runs: usize,
    result: Value,
    hash: Value,
}

impl Test {
    fn new(boards: Vec<Value>) -> Self {
        Self::new_for(OWNER, boards)
    }

    fn new_for(owner: &str, boards: Vec<Value>) -> Self {
        Self::with_package_for(owner, boards, SCRIPT, MANIFEST, VERSION)
    }

    fn with_package(boards: Vec<Value>, script: &str, manifest: &str, version: u32) -> Self {
        Self::with_package_for(OWNER, boards, script, manifest, version)
    }

    fn with_package_for(
        owner: &str,
        boards: Vec<Value>,
        script: &str,
        manifest: &str,
        version: u32,
    ) -> Self {
        let host = Arc::new(BoardHost::default());
        *host.boards.lock().unwrap() = boards;
        let catalog = MockCatalog::standard();
        catalog.add_named_agent(owner, "TEST");
        catalog.set_flow_capable("prefrontal", true);
        for op in ["board.read", "board.waits_on_me", "work.unsettled"] {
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
            "board-tidy",
            Options {
                hosts: Some(Hosts {
                    host: host.clone(),
                    catalog: Arc::new(catalog),
                    consent: Arc::new(MockConsent::new()),
                    transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                    hooks: Arc::new(NoHooks),
                }),
                dry_run_max_fires: Some(0),
                ..Options::with_worker()
            },
        );
        let hash = register_package(&f, script, manifest, version);
        let ensured = ensure_instance_for(&f, owner, version, 1);
        let flow = basal_core::packages::instance_id("board-tidy", owner);
        assert_eq!(ensured["flow_id"], flow);
        assert_eq!(ensured["new"], true);
        assert!(f.module.rt.cards(&flow).unwrap().is_empty());
        Self {
            f,
            host,
            flow,
            owner: owner.into(),
            runs: 0,
            result: Value::Null,
            hash,
        }
    }

    fn run(&mut self, now: u64) -> Vec<Value> {
        self.run_flow(&self.flow.clone(), now)
    }

    fn run_flow(&mut self, flow: &str, now: u64) -> Vec<Value> {
        self.host.calls.lock().unwrap().clear();
        self.host.mock.set_clock(now as f64);
        self.runs += 1;
        let run = common::admit(&self.f, flow, &format!("run-{}", self.runs));
        self.f.module.engine.run_until_idle(1000).unwrap();
        let done = self.f.module.rt.run(&run).unwrap();
        assert_eq!(done.state, RunState::Succeeded, "{done:#?}");
        self.result = parse(done.result.as_deref().unwrap());
        let writes = self.host.args("sink.digest");
        assert!(
            writes.iter().all(|args| args["agent"] == self.owner),
            "{writes:#?}"
        );
        writes
    }
}

fn register_package(f: &Fixture, script: &str, manifest: &str, version: u32) -> Value {
    let registered = f
        .module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":script,"manifest":manifest}),
        )
        .unwrap();
    assert_eq!(registered["package"], "board-tidy");
    assert_eq!(registered["version"], version);
    assert_eq!(registered["new"], true);
    let stored = f
        .module
        .handle(
            &Caller::Core,
            "package.get",
            json!({"package":"board-tidy","version":version}),
        )
        .unwrap();
    assert_eq!(stored["manifest"], manifest);
    assert_eq!(stored["script"], script);
    // Approve without an operator so the test can create or upgrade an
    // instance against an approved package version.
    f.module
        .rt
        .approve_package_fixture("board-tidy", version)
        .unwrap();
    registered["code_hash"].clone()
}

fn ensure_instance(f: &Fixture, version: u32, generation: i64) -> Value {
    ensure_instance_for(f, OWNER, version, generation)
}

fn ensure_instance_for(f: &Fixture, owner: &str, version: u32, generation: i64) -> Value {
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({
                "package":"board-tidy","version":version,"agent_id":owner,"generation":generation,
            }),
        )
        .unwrap()
}

fn item(id: &str, state: &str, changed: u64) -> Value {
    json!({"id":id,"state":state,"text":id,"changed_at_ms":changed})
}

fn waiting(id: &str, changed: u64, wait: Value, eta: Option<u64>) -> Value {
    let mut item = item(id, "blocked", changed);
    item["wait"] = wait;
    item["eta_ms"] = json!(eta);
    item
}

fn lane(id: &str, items: Vec<Value>) -> Value {
    json!({"id":id,"title":id,"status":"active","items":items})
}

fn board(agent: &str, lanes: Vec<Value>) -> Value {
    let pinned = parse(include_str!(
        "../../../test-vectors/board-read-v1/reply.json"
    ));
    let mut board = pinned["boards"][0].clone();
    board["agent_id"] = json!(agent);
    board["board"]["sessionId"] = json!(agent);
    board["board"]["laneBlocks"] = json!(lanes);
    board
}

fn digest<'a>(writes: &'a [Value], rule: &str) -> &'a Value {
    &writes
        .iter()
        .find(|write| write["item"]["data"]["rule"] == rule)
        .unwrap_or_else(|| panic!("missing {rule} digest: {writes:#?}"))["item"]
}

fn item_ids(digest: &Value) -> Vec<&str> {
    digest["data"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["item_id"].as_str().unwrap())
        .collect()
}

#[test]
fn package_registers_and_runs_with_only_owner_grants() {
    let manifest = serde_json::to_value(Manifest::parse(MANIFEST).unwrap()).unwrap();
    assert_eq!(manifest["id"], "board-tidy");
    assert_eq!(manifest["version"], VERSION);
    assert!(!manifest["title"].as_str().unwrap().is_empty());
    assert!(!manifest["explanation"].as_str().unwrap().is_empty());
    assert_eq!(manifest["audience"], json!({"kind":"agent","id":"$self"}));
    assert_eq!(
        manifest["trigger"],
        json!({"schedule":{"cron":"*/5 * * * *","tz":"UTC","missed":"once"}})
    );
    assert_eq!(manifest["board_read"], json!(["$audience"]));
    assert_eq!(manifest["facts"]["targets"], json!(["$self"]));
    assert_eq!(
        manifest["sinks"],
        json!([{"agent":"$audience","digest_max":"wake","break_through":false}])
    );
    assert_eq!(
        manifest["ops"],
        json!([
            {"module":"prefrontal","op":"board.read"},
            {"module":"prefrontal","op":"board.waits_on_me"},
            {"module":"prefrontal","op":"work.unsettled"},
        ])
    );
    let source = parse(MANIFEST);
    for key in [
        "params", "template", "llm", "net", "secrets", "fs", "board", "status", "claims",
    ] {
        assert!(source.get(key).is_none(), "unexpected {key}");
    }

    let mut overdue = item("own", "pending", NOW);
    overdue["eta_ms"] = json!(NOW);
    let mut other = overdue.clone();
    other["id"] = json!("not-own");
    let mut t = Test::new(vec![
        board(OWNER, vec![lane("work", vec![overdue])]),
        board("ag_other", vec![lane("work", vec![other])]),
    ]);
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1);
    assert_eq!(item_ids(digest(&writes, "eta_passed")), ["own"]);
    assert_eq!(writes[0]["action"], "wake");
    let read = t.host.args("board.read");
    let stamp = &read[0]["stamp"];
    assert_eq!(stamp["agent_id"], OWNER);
    assert_eq!(stamp["flow_id"], t.flow);
    assert_eq!(stamp["flow_version"], VERSION);
    assert_eq!(stamp["code_hash"], t.hash);
    let code_hash = basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, MANIFEST));
    assert_eq!(t.hash, code_hash);
    println!("board-tidy code_hash: {code_hash}");
    println!("flow.js sha256: {:x}", Sha256::digest(SCRIPT));
    println!("manifest.json sha256: {:x}", Sha256::digest(MANIFEST));
    assert!(!stamp["flow_install_id"].as_str().unwrap().is_empty());
    assert_eq!(
        read,
        [json!({"stamp":stamp,"audience":{"agents":[OWNER]},"limit":1})]
    );
    assert_eq!(
        t.host.args("board.waits_on_me"),
        [json!({"stamp":stamp,"limit":16})]
    );
    let unsettled = t.host.args("work.unsettled");
    assert_eq!(unsettled, [json!({"stamp":stamp})]);
    // The agent-stamped capture pins the wire shape: a stamp-only body whose
    // stamp echoes the route's agent alongside the flow-scoped identity.
    let sample = parse(unsettled_vector!("request-agent-stamped.json"));
    let mut outgoing_keys: Vec<_> = unsettled[0].as_object().unwrap().keys().cloned().collect();
    outgoing_keys.sort();
    let mut sample_keys: Vec<_> = sample.as_object().unwrap().keys().cloned().collect();
    sample_keys.sort();
    assert_eq!(outgoing_keys, sample_keys, "work.unsettled request shape");
    let mut stamp_keys: Vec<_> = unsettled[0]["stamp"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    stamp_keys.sort();
    let mut sample_stamp_keys: Vec<_> = sample["stamp"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    sample_stamp_keys.sort();
    assert_eq!(stamp_keys, sample_stamp_keys, "work.unsettled stamp shape");
    assert!(t.run(NOW + 5 * MIN).is_empty());
}

fn own_board_due_at_now() -> Value {
    let mut manual = item("manual-eta", "pending", NOW - HOUR);
    manual["eta_ms"] = json!(NOW);
    let mut inherited = waiting(
        "inherited-eta",
        NOW - 25 * HOUR,
        json!({"ref":"work:a","since_ms":NOW-25*HOUR}),
        Some(NOW),
    );
    inherited["eta_source"] = json!("wait");
    let old = NOW - 25 * HOUR;
    let items = vec![
        manual,
        inherited,
        item("stale-active", "active", NOW - 3 * HOUR),
        item("stale-planned", "pending", NOW - 6 * HOUR),
        waiting(
            "done-wait",
            NOW - 30 * MIN,
            json!({"ref":"ask:answered",
            "ref_state":"terminal","ref_terminal_at_ms":NOW-40*MIN}),
            None,
        ),
        waiting(
            "user-wait-no-ask",
            NOW - 24 * HOUR,
            json!({"on":"user","since_ms":NOW-24*HOUR}),
            None,
        ),
        waiting(
            "open-ask-eta",
            old,
            json!({"on":"user","ref":"ask:open"}),
            Some(NOW),
        ),
        waiting(
            "open-ask-no-eta",
            old,
            json!({"on":"user","ref":"ask:open"}),
            None,
        ),
        waiting("live-flow", old, json!({"ref":"flow:run"}), None),
        waiting(
            "live-flow-hand-eta",
            old,
            json!({"ref":"flow:run"}),
            Some(NOW),
        ),
        waiting(
            "item-wait-eta",
            old,
            json!({"ref":"item:ag_other/wait"}),
            Some(NOW),
        ),
        waiting(
            "item-wait-no-eta",
            old,
            json!({"ref":"item:ag_other/wait"}),
            None,
        ),
        waiting("legacy-peer-eta", old, json!({"on":"ag_other"}), Some(NOW)),
    ];
    let mut retired = lane("retired", vec![item("retired-ignored", "pending", old)]);
    retired["status"] = json!("retired");
    board(
        OWNER,
        vec![
            lane("Work", items),
            lane(
                "Ready to retire",
                vec![item("all-done", "done", NOW - 30 * MIN)],
            ),
            retired,
        ],
    )
}

#[test]
fn owner_rules_match_v22_wording_and_age_thresholds() {
    let mut t = Test::new(vec![own_board_due_at_now()]);
    *t.host.activity.lock().unwrap() = json!({"status":"ok","value":NOW-MIN});
    assert!(t.run(NOW - 1).is_empty());
    assert!(t.host.args("facts").is_empty());
    let mut captured = owner_work(unsettled_vector!("reply-agent-stamped.json"));
    captured["items"][0]["delivered_at_ms"] = json!(NOW - 31 * MIN);
    captured["items"]
        .as_array_mut()
        .unwrap()
        .push(review_delivery("newest", NOW - 30 * MIN));
    *t.host.unsettled.lock().unwrap() = vec![captured];
    let tidy = t.run(NOW);
    assert_eq!(tidy.len(), 7, "{tidy:#?}");
    assert_eq!(t.host.args("facts").len(), 1);
    assert_eq!(t.host.args("facts")[0]["agent"], OWNER);
    assert_eq!(t.host.args("facts")[0]["fields"], json!(["activity"]));
    for (rule, ids) in [
        (
            "eta_passed",
            &["legacy-peer-eta", "live-flow-hand-eta", "manual-eta"][..],
        ),
        ("wait_ended", &["done-wait"]),
        ("stale_active", &["stale-active"]),
        ("stale_pending", &["stale-planned"]),
        ("stale_wait", &["user-wait-no-ask"]),
    ] {
        assert_eq!(item_ids(digest(&tidy, rule)), ids, "{rule}");
    }
    let stale_wait = digest(&tidy, "stale_wait")["body"].as_str().unwrap();
    assert!(stale_wait.contains("waiting 24 h on the user with no ask"));
    assert!(stale_wait.contains("file an ask so the user receives the question"));
    assert_eq!(
        digest(&tidy, "lane_done")["data"]["entries"][0]["lane_title"],
        "Ready to retire"
    );
    assert!(tidy.iter().all(|write| write["action"] == "wake"));
    assert!(t.run(NOW + 5 * MIN).is_empty());

    basal_core::test_support::seed_stored_version(
        &t.f.module.rt,
        LEGACY_SCRIPT,
        LEGACY_MANIFEST,
        false,
    )
    .unwrap();
    let global = t.run_flow("board-hygiene", NOW);
    assert_eq!(global.len(), tidy.len());
    for write in &tidy {
        let rule = write["item"]["data"]["rule"].as_str().unwrap();
        let prior = digest(&global, rule);
        assert_eq!(prior["title"], write["item"]["title"], "{rule}");
        if rule == "unreviewed_delivery" {
            // The review digest keeps the legacy wording but lists the newest delivery first.
            let legacy = prior["body"].as_str().unwrap().lines().collect::<Vec<_>>();
            let current = write["item"]["body"]
                .as_str()
                .unwrap()
                .lines()
                .collect::<Vec<_>>();
            assert_eq!(legacy.len(), 3);
            assert_eq!(current, [legacy[0], legacy[2], legacy[1]]);
        } else if rule == "wait_ended" {
            let (instruction, entries) = write["item"]["body"]
                .as_str()
                .unwrap()
                .split_once('\n')
                .unwrap();
            assert_eq!(
                instruction,
                "Mark each item done, make it active, or point it at what you wait for now."
            );
            assert_eq!(
                prior["body"].as_str().unwrap(),
                format!("Update each item to done.\n{entries}")
            );
        } else if matches!(rule, "eta_passed" | "stale_pending") {
            // Planned items have new instructions, but their entry lines stay the same.
            let entries = |body: &Value| {
                body.as_str()
                    .unwrap()
                    .lines()
                    .skip(1)
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            assert_eq!(
                entries(&prior["body"]),
                entries(&write["item"]["body"]),
                "{rule}"
            );
        } else {
            assert_eq!(prior["body"], write["item"]["body"], "{rule}");
        }
    }
}

#[test]
fn waiting_lanes_need_three_days_and_only_repeat_due_entries_in_a_daily_batch() {
    let waiting_lane = |id| {
        lane(
            id,
            vec![waiting(
                id,
                NOW,
                json!({"ref":"ask:ask_open","ref_state":"pending"}),
                None,
            )],
        )
    };
    let mut t = Test::new(vec![board(
        OWNER,
        vec![waiting_lane("first"), waiting_lane("second")],
    )]);
    let writes = t.run(NOW);
    assert!(writes.is_empty(), "new all-waiting lanes: {writes:#?}");
    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][1]["status"] = json!("Review queued");
    assert!(t.run(NOW + HOUR).is_empty());

    let first_due = NOW + 72 * HOUR;
    for (time, expected) in [
        (first_due, &[("first", NOW)][..]),
        (first_due + HOUR, &[("second", NOW + HOUR)][..]),
        (first_due + 24 * HOUR, &[("first", NOW)][..]),
        (
            first_due + 48 * HOUR,
            &[("first", NOW), ("second", NOW + HOUR)][..],
        ),
    ] {
        assert!(t.run(time - 1).is_empty());
        let writes = t.run(time);
        assert_eq!(writes.len(), 1, "{writes:#?}");
        assert_eq!(writes[0]["action"], "wake");
        let entries = digest(&writes, "stale_lane")["data"]["entries"]
            .as_array()
            .unwrap();
        assert_eq!(entries.len(), expected.len(), "{entries:#?}");
        for (entry, &(id, unchanged_since)) in entries.iter().zip(expected) {
            assert_eq!(entry["lane_id"], id);
            assert_eq!(entry["status_seen_since_ms"], unchanged_since);
            assert_eq!(entry["reasons"], json!(["status_unchanged", "all_waiting"]));
        }
        if time == first_due + 24 * HOUR {
            assert!(t.run(time + HOUR).is_empty(), "repeats share a daily batch");
        }
    }
}

#[test]
fn open_questions_suppress_deadline_reminders_on_both_sides_of_item_waits() {
    let direct = waiting(
        "direct",
        NOW - HOUR,
        json!({"ref":"ask:ask_open","ref_state":"pending"}),
        Some(NOW),
    );
    let mut chain = waiting(
        "chain",
        NOW - HOUR,
        json!({"ref":"item:ag_bridge/handoff","ref_state":"pending",
               "root":{"kind":"ask","ref":"ask:ask_open","ask":{"id":"ask_open"}}}),
        Some(NOW),
    );
    chain["eta_source"] = json!("wait");
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![direct, chain])])]);
    let mut inbound = parse(waits_vector!("item-wait.json"))["reply"].clone();
    let template = inbound["items"][0].clone();
    inbound["items"] = json!(["direct", "chain"].map(|target| {
        let mut peer = template.clone();
        peer["item_id"] = json!(format!("waiting-on-{target}"));
        peer["eta_ms"] = json!(NOW);
        peer["wait_ref"] = json!(format!("item:{OWNER}/{target}"));
        peer
    }));
    *t.host.waits.lock().unwrap() = vec![inbound];

    let writes = t.run(NOW);
    assert!(
        writes.is_empty(),
        "an open question owns both waits: {writes:#?}"
    );

    // The ref can still name an ask after the answer. Without an open ask in
    // the root, reminders about the still-pending item dependency resume.
    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][0]["items"][1]["wait"]["root"]
        .as_object_mut()
        .unwrap()
        .remove("ask");
    let writes = t.run(NOW + MIN);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    let mut ids = item_ids(digest(&writes, "item_wait_overdue"));
    ids.sort_unstable();
    assert_eq!(ids, ["chain", "waiting-on-chain"]);
}

#[test]
fn item_wait_removed_target_updates_the_ended_wait_digest() {
    let target = "item:ag_other/dropped";
    let blocked = waiting(
        "removed-wait",
        NOW - 4 * HOUR,
        json!({"ref":target,"since_ms":NOW-4*HOUR,"ref_state":"terminal",
            "ref_terminal_at_ms":NOW-3*HOUR,"ref_end":"removed"}),
        None,
    );
    let finished = waiting(
        "finished-wait",
        NOW - 4 * HOUR,
        json!({"ref":"item:ag_other/finished","since_ms":NOW-4*HOUR,"ref_state":"terminal",
            "ref_terminal_at_ms":NOW-2*HOUR,"ref_end":"finished"}),
        None,
    );
    let mut t = Test::new(vec![board(
        OWNER,
        vec![lane("Work", vec![blocked, finished])],
    )]);

    let writes = t.run(NOW);
    let ended = digest(&writes, "wait_ended");
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:wait_ended");
    assert_eq!(ended["data"]["total_count"], 2);
    assert_eq!(item_ids(ended), ["removed-wait", "finished-wait"]);
    let body = ended["body"].as_str().unwrap();
    assert!(
        body.contains("the item it waits on (item:ag_other/dropped) was removed 3 h ago"),
        "{body}"
    );
    assert!(
        body.contains("wait on item:ag_other/finished ended 2 h ago"),
        "{body}"
    );
    assert!(body.contains("Re-point the wait at what you now wait for, or mark the item done if it no longer needs it."), "{body}");
    assert!(
        body.starts_with("For ended waits: Mark each item done, make it active, or point it at what you wait for now. For waits on removed items: "),
        "{body}"
    );

    // Older board replies did not distinguish a removed target from other ended waits.
    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][0]["items"][0]["wait"]
        .as_object_mut()
        .unwrap()
        .remove("ref_end");
    let writes = t.run(NOW + MIN);
    let ended = digest(&writes, "wait_ended");
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:wait_ended");
    assert_eq!(item_ids(ended), ["removed-wait", "finished-wait"]);
    assert!(ended["body"].as_str().unwrap().starts_with(
        "Mark each item done, make it active, or point it at what you wait for now.\n"
    ));
}

#[test]
fn ended_wait_wakes_every_two_hours_until_the_item_moves() {
    let blocked = waiting(
        "ended-wait",
        NOW - HOUR,
        json!({"ref":"item:ag_other/finished","ref_state":"terminal",
            "ref_terminal_at_ms":NOW-30*MIN,"ref_end":"finished"}),
        None,
    );
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![blocked])])]);

    for now in [NOW, NOW + 2 * HOUR, NOW + 4 * HOUR] {
        assert!(t.run(now - 1).is_empty(), "woke before {now}");
        let writes = t.run(now);
        assert_eq!(writes.len(), 1, "expected an ended-wait wake at {now}");
        assert_eq!(writes[0]["action"], "wake");
        assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:wait_ended");
        assert_eq!(item_ids(digest(&writes, "wait_ended")), ["ended-wait"]);
    }

    let moved = NOW + 5 * HOUR;
    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][0]["items"][0] =
        item("ended-wait", "active", moved);
    let writes = t.run(moved);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:wait_ended");
    assert_eq!(writes[0]["withdraw"], true);
    assert!(t.run(NOW + 6 * HOUR).is_empty());
}

#[test]
fn item_wait_unresolved_nudges_at_the_effective_eta() {
    let since = NOW - 6 * HOUR;
    let mut blocked = waiting(
        "unresolved-wait",
        since,
        json!({"ref":"item:ag_other/missing","since_ms":since}),
        Some(NOW),
    );
    blocked["eta_source"] = json!("wait_unresolved");
    // Keep an active item in the lane so the all-waiting reminder does not
    // overlap with the unresolved item's ETA boundary.
    let active = item("in-progress", "active", NOW - MIN);
    let mut t = Test::new(vec![board(
        OWNER,
        vec![lane("Work", vec![blocked, active])],
    )]);

    assert!(t.run(NOW - 1).is_empty());
    let writes = t.run(NOW);
    let overdue = digest(&writes, "eta_passed");
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:eta_passed");
    assert_eq!(item_ids(overdue), ["unresolved-wait"]);
    assert_eq!(overdue["data"]["entries"][0]["since_ms"], NOW);
    let body = overdue["body"].as_str().unwrap();
    assert!(body.contains("waits on item:ag_other/missing, which can't be found; check with its owner or re-point the wait"), "{body}");
}

#[test]
fn item_wait_other_eta_sources_still_do_not_nudge() {
    let since = NOW - 7 * HOUR;
    let mut items: Vec<_> = [None, Some("wait"), Some("manual")]
        .into_iter()
        .map(|source| {
            let mut blocked = waiting(
                source.unwrap_or("no-source"),
                since,
                json!({"ref":"item:ag_other/existing","since_ms":since}),
                Some(NOW - MIN),
            );
            if let Some(source) = source {
                blocked["eta_source"] = json!(source);
            }
            blocked
        })
        .collect();
    // This test checks item reminders, not lanes where every item waits.
    items.push(item("in-progress", "active", NOW - MIN));
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", items)])]);

    assert!(t.run(NOW).is_empty());
}

#[test]
fn undated_dependencies_need_a_board_deadline_not_running_work() {
    let since = NOW - 6 * HOUR;
    let running = waiting(
        "running-work",
        since,
        json!({"ref":"item:ag_other/in-progress","since_ms":since,"ref_state":"pending",
            "target_item":{"state":"blocked"},
            "root":{"kind":"work","ref":"work:wi_running","agent_id":"ag_other","since_ms":since}}),
        None,
    );
    let mut unstarted = waiting(
        "unstarted-plan",
        since,
        json!({"ref":"item:ag_other/planned","since_ms":since,"ref_state":"pending",
            "target_item":{"state":"pending"}}),
        Some(NOW),
    );
    unstarted["eta_source"] = json!("wait_item_no_eta");
    let mut t = Test::new(vec![board(
        OWNER,
        vec![lane("Work", vec![running, unstarted])],
    )]);

    assert!(t.run(NOW - 1).is_empty());
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "wake");
    let overdue = digest(&writes, "item_wait_overdue");
    assert_eq!(item_ids(overdue), ["unstarted-plan"]);
    assert_eq!(overdue["data"]["entries"][0]["since_ms"], NOW);
    assert!(overdue["body"].as_str().unwrap().contains("has no ETA"));
}

fn dated_dependency(id: &str, due: u64) -> Value {
    let since = NOW - MIN;
    let mut dependency = waiting(
        id,
        since,
        json!({"ref":format!("item:ag_other/{id}"),"since_ms":since,"ref_state":"pending",
            "target_item":{"state":"active","eta_ms":due}}),
        Some(due),
    );
    dependency["eta_source"] = json!("wait");
    dependency
}

#[test]
fn a_new_overdue_dependency_does_not_repeat_recent_entries() {
    let mut t = Test::new(vec![board(
        OWNER,
        vec![lane(
            "Work",
            vec![
                dated_dependency("first", NOW),
                dated_dependency("second", NOW + HOUR),
            ],
        )],
    )]);
    let day = 24 * HOUR;
    for (when, ids) in [
        (NOW, &["first"][..]),
        (NOW + HOUR, &["second"][..]),
        (NOW + day, &["first"][..]),
        (NOW + 2 * day, &["first", "second"][..]),
    ] {
        let writes = t.run(when);
        assert_eq!(writes.len(), 1, "{writes:#?}");
        assert_eq!(writes[0]["action"], "wake");
        let overdue = digest(&writes, "item_wait_overdue");
        assert_eq!(item_ids(overdue), ids);
        if when == NOW + HOUR {
            assert!(
                overdue["body"]
                    .as_str()
                    .unwrap()
                    .contains("1 other entry from earlier reminders is still open")
            );
            assert!(t.run(NOW + day - 1).is_empty());
        } else if when == NOW + day {
            assert!(t.run(when + HOUR).is_empty());
        }
    }
}

#[test]
fn upgrade_keeps_reminder_clocks_written_by_v10() {
    let boards = vec![board(
        OWNER,
        vec![lane(
            "Work",
            vec![
                dated_dependency("first", NOW),
                dated_dependency("second", NOW),
            ],
        )],
    )];
    let mut t = Test::with_package(boards, V10_SCRIPT, V10_MANIFEST, 10);
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(
        item_ids(digest(&writes, "item_wait_overdue")),
        ["first", "second"]
    );

    let hash = register_package(&t.f, SCRIPT, MANIFEST, VERSION);
    let upgraded = ensure_instance(&t.f, VERSION, 2);
    assert_eq!(upgraded["flow_id"], t.flow);
    assert_eq!(upgraded["previous_version"], 10);
    let writes = t.run(NOW + 10 * MIN);
    assert!(
        writes.is_empty(),
        "the upgrade should not resend reminders: {writes:#?}"
    );
    let read = t.host.args("board.read");
    assert_eq!(read[0]["stamp"]["flow_version"], VERSION);
    assert_eq!(read[0]["stamp"]["code_hash"], hash);

    // Rescheduling a dependency removes it from the digest, but must not
    // erase the clock copied from v10 when it becomes overdue again.
    let rescheduled = NOW + 2 * HOUR;
    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][0]["items"][1] =
        dated_dependency("second", rescheduled);
    let writes = t.run(NOW + HOUR);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(item_ids(digest(&writes, "item_wait_overdue")), ["first"]);
    let writes = t.run(rescheduled);
    assert!(
        writes.is_empty(),
        "same-day repeat after the upgrade: {writes:#?}"
    );
    assert!(t.run(NOW + 24 * HOUR - 1).is_empty());
    let writes = t.run(NOW + 24 * HOUR);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(
        item_ids(digest(&writes, "item_wait_overdue")),
        ["first", "second"]
    );
}

#[test]
fn board_wait_root_sample_nudges_removed_unresolved_and_overdue_items() {
    // The fixture is pinned byte for byte to the published prefrontal reply.
    assert_eq!(
        format!("{:x}", Sha256::digest(WAIT_ROOT_REPLY.as_bytes())),
        WAIT_ROOT_SHA256
    );
    let reply = parse(WAIT_ROOT_REPLY);
    assert_eq!(reply["agentId"], WAIT_ROOT_AGENT);
    let items = reply["laneBlocks"][0]["items"].as_array().unwrap();
    assert_eq!(items.len(), 5);
    // Both pending chains are overdue, but only the first ends at an open question.
    assert_eq!(items[0]["wait"]["root"]["kind"], "ask");
    assert!(items[0]["wait"]["root"]["ask"].is_object());
    assert_eq!(items[1]["wait"]["root"]["kind"], "peer");
    // The published reply is the single-board form; the harness answers the
    // paged form, so wrap it as the paged entry for its agent.
    let mut t = Test::new_for(
        WAIT_ROOT_AGENT,
        vec![json!({"agent_id": WAIT_ROOT_AGENT, "board": reply})],
    );
    // Past the removed target's 30-minute grace (ref_terminal_at_ms
    // 1700000000025) and at the unresolved item's eta_ms, six hours after
    // its wait started.
    let now = 1_700_021_600_000u64;
    let writes = t.run(now);
    assert_eq!(t.result["boards_scanned"], 1);
    assert_eq!(writes.len(), 3, "{writes:#?}");
    assert!(
        writes.iter().all(|write| write["action"] == "wake"),
        "{writes:#?}"
    );
    let ended = digest(&writes, "wait_ended");
    assert_eq!(item_ids(ended), ["it_0000000000000003"]);
    let body = ended["body"].as_str().unwrap();
    assert!(
        body.contains("the item it waits on (item:ag_root_leaf/it_0000000000000008) was removed"),
        "{body}"
    );
    let overdue = digest(&writes, "eta_passed");
    assert_eq!(item_ids(overdue), ["it_0000000000000004"]);
    assert_eq!(overdue["data"]["entries"][0]["since_ms"], now);
    let body = overdue["body"].as_str().unwrap();
    assert!(
        body.contains("waits on item:ag_root_leaf/it_0000000000000099, which can't be found; check with its owner or re-point the wait"),
        "{body}"
    );
    // The question keeps its own timing. Only the peer chain belongs in this
    // digest, which names its directly referenced item and owner, not the root.
    let overdue = digest(&writes, "item_wait_overdue");
    assert_eq!(item_ids(overdue), ["it_0000000000000002"]);
    let entry = &overdue["data"]["entries"][0];
    assert_eq!(entry["ref"], "item:ag_root_bridge/it_0000000000000007");
    assert_eq!(entry["target_agent_id"], "ag_root_bridge");
}

#[test]
fn idle_pending_starts_at_a_day_and_yields_to_eta_passed() {
    let mut planned = item("planned", "pending", NOW - 24 * HOUR);
    planned["eta_ms"] = json!(NOW + HOUR);
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![planned])])]);

    assert!(t.run(NOW - HOUR).is_empty(), "23 hours is not a day");
    let writes = t.run(NOW);
    let idle = digest(&writes, "idle_pending");
    assert_eq!(item_ids(idle), ["planned"]);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(idle["data"]["entries"][0]["since_ms"], NOW - 24 * HOUR);
    assert_eq!(idle["title"], "1 planned board item untouched for a day.");
    assert!(
        idle["body"]
            .as_str()
            .unwrap()
            .contains("planned, unchanged 24 h, due 23:13Z")
    );
    assert!(t.run(NOW + MIN).is_empty());

    let writes = t.run(NOW + HOUR);
    let overdue = digest(&writes, "eta_passed");
    assert_eq!(item_ids(overdue), ["planned"]);
    assert!(overdue["body"].as_str().unwrap().starts_with(
        "Start each planned item, or block it on what it waits for (a peer, or an ask for the user). Moving the date doesn't count.\n"
    ));
    let withdrawn = writes
        .iter()
        .find(|write| write["replace_key"] == "board_nudge:ag_test:idle_pending")
        .expect("the idle digest should be withdrawn when the ETA passes");
    assert_eq!(withdrawn["withdraw"], true);
    assert!(t.run(NOW + HOUR + MIN).is_empty());
}

#[test]
fn pending_uses_content_age_after_a_date_change() {
    let mut dated = item("pushed", "pending", NOW - MIN);
    dated["eta_ms"] = json!(NOW + HOUR);
    dated["content_changed_at_ms"] = json!(NOW - 25 * HOUR);
    let mut undated = item("cleared", "pending", NOW - MIN);
    undated["content_changed_at_ms"] = json!(NOW - 6 * HOUR);
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![dated, undated])])]);

    let writes = t.run(NOW);
    for (rule, id, since) in [
        ("idle_pending", "pushed", NOW - 25 * HOUR),
        ("stale_pending", "cleared", NOW - 6 * HOUR),
    ] {
        let reminder = digest(&writes, rule);
        assert_eq!(item_ids(reminder), [id]);
        assert_eq!(reminder["data"]["entries"][0]["since_ms"], since);
        assert!(reminder["body"].as_str().unwrap().starts_with(
            "Start each, or block it on what it waits for (a peer, or an ask for the user). Moving the date doesn't count. If an item is no longer wanted, remove it.\n"
        ));
    }
}

#[test]
fn stale_planned_item_without_eta_wakes_daily_after_six_hours() {
    let day = 24 * HOUR;
    let mut planned = item("planned", "pending", NOW - MIN);
    planned["content_changed_at_ms"] = json!(NOW - 6 * HOUR);
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![planned])])]);

    for now in [NOW, NOW + day, NOW + 2 * day] {
        assert!(t.run(now - 1).is_empty(), "woke before {now}");
        let writes = t.run(now);
        assert_eq!(writes.len(), 1, "expected a stale-planned wake at {now}");
        assert_eq!(writes[0]["action"], "wake");
        assert_eq!(
            writes[0]["replace_key"],
            "board_nudge:ag_test:stale_pending"
        );
        let stale = digest(&writes, "stale_pending");
        assert_eq!(item_ids(stale), ["planned"]);
        assert_eq!(stale["data"]["entries"][0]["since_ms"], NOW - 6 * HOUR);
    }

    let edited = NOW + 2 * day + HOUR;
    {
        let mut boards = t.host.boards.lock().unwrap();
        let planned = &mut boards[0]["board"]["laneBlocks"][0]["items"][0];
        planned["text"] = json!("Edited plan");
        planned["content_changed_at_ms"] = json!(edited);
    }
    let writes = t.run(edited);
    assert_eq!(writes.len(), 1);
    assert_eq!(
        writes[0]["replace_key"],
        "board_nudge:ag_test:stale_pending"
    );
    assert_eq!(writes[0]["withdraw"], true);
    assert!(t.run(edited + 6 * HOUR - 1).is_empty());
    let writes = t.run(edited + 6 * HOUR);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    let stale = digest(&writes, "stale_pending");
    assert_eq!(item_ids(stale), ["planned"]);
    assert_eq!(stale["data"]["entries"][0]["since_ms"], edited);
}

#[test]
fn eta_passed_separates_planned_from_active_actions() {
    let mut active = item("active", "active", NOW);
    active["eta_ms"] = json!(NOW);
    let mut planned = item("planned", "pending", NOW);
    planned["eta_ms"] = json!(NOW + MIN);
    let mut t = Test::new(vec![board(
        OWNER,
        vec![lane("Work", vec![active, planned])],
    )]);

    let writes = t.run(NOW);
    let active_only = digest(&writes, "eta_passed");
    assert_eq!(item_ids(active_only), ["active"]);
    assert!(
        active_only["body"]
            .as_str()
            .unwrap()
            .starts_with("Mark each done, or set a new ETA.\n")
    );

    let writes = t.run(NOW + MIN);
    let mixed = digest(&writes, "eta_passed");
    assert_eq!(item_ids(mixed), ["active", "planned"]);
    assert!(mixed["body"].as_str().unwrap().starts_with(concat!(
        "Start each planned item, or block it on what it waits for (a peer, or an ask for the user). Moving the date doesn't count. ",
        "For other items on your board, mark each done or set a new ETA.\n"
    )));
}

#[test]
fn second_eta_pushback_changes_the_digest_for_an_existing_item() {
    let mut active = item("active", "active", NOW);
    active["eta_ms"] = json!(NOW);
    active["eta_pushback_count"] = json!(1);
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", vec![active])])]);

    let writes = t.run(NOW);
    let once = digest(&writes, "eta_passed");
    assert!(
        once["data"]["entries"][0]
            .get("eta_pushback_count")
            .is_none()
    );
    assert!(!once["body"].as_str().unwrap().contains("date pushed back"));

    t.host.boards.lock().unwrap()[0]["board"]["laneBlocks"][0]["items"][0]["eta_pushback_count"] =
        json!(2);
    let writes = t.run(NOW + MIN);
    let twice = digest(&writes, "eta_passed");
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(twice["data"]["entries"][0]["eta_pushback_count"], 2);
    assert!(
        twice["body"]
            .as_str()
            .unwrap()
            .contains(", date pushed back 2 times")
    );
    assert!(t.run(NOW + 2 * MIN).is_empty());
}

#[test]
fn stale_active_requires_owner_activity_and_explicit_peer_waits_stay_peer_side() {
    let old = NOW - 3 * HOUR;
    let lanes = vec![lane(
        "Work",
        vec![
            item("stale-active", "active", old),
            waiting("peer", old, json!({"ref":"peer:ag_other"}), Some(NOW)),
            waiting(
                "declined",
                old,
                json!({"ref":"peer:ag_other","declined_by":"ag_other"}),
                Some(NOW),
            ),
        ],
    )];
    let mut t = Test::new(vec![board(OWNER, lanes)]);
    *t.host.activity.lock().unwrap() = json!({"status":"ok","value":old});
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1);
    assert_eq!(item_ids(digest(&writes, "eta_passed")), ["declined"]);
    *t.host.activity.lock().unwrap() = json!({"status":"ok","value":old+1});
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1);
    assert_eq!(item_ids(digest(&writes, "stale_active")), ["stale-active"]);
}

#[test]
fn waits_on_me_vectors_are_pinned() {
    let sums = [
        ("empty.json", waits_vector!("empty.json")),
        ("item-wait.json", waits_vector!("item-wait.json")),
        ("no-agent.json", waits_vector!("no-agent.json")),
        ("page-1.json", waits_vector!("page-1.json")),
        ("page-2.json", waits_vector!("page-2.json")),
        ("peer-wait.json", waits_vector!("peer-wait.json")),
    ]
    .into_iter()
    .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())))
    .collect::<String>();
    assert_eq!(sums, waits_vector!("SHA256SUMS"));
}

#[test]
fn waits_on_me_skips_an_existing_own_item_even_in_a_retired_lane() {
    let mut retired = lane("old", vec![item("e21c1804", "done", 9000)]);
    retired["status"] = json!("retired");
    let mut t = Test::new(vec![board(OWNER, vec![retired])]);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];

    let writes = t.run(9000);
    assert!(writes.is_empty(), "unexpected nudge: {writes:#?}");
}

#[test]
fn waits_on_me_upgrade_withdraws_the_previous_own_item_nudge() {
    let own_item = item("e21c1804", "pending", 9000);
    let boards = vec![board(OWNER, vec![lane("work", vec![own_item])])];
    let mut t = Test::with_package(boards, V1_SCRIPT, V1_MANIFEST, 1);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];
    let writes = t.run(9000);
    assert_eq!(item_ids(digest(&writes, "eta_passed")), ["caaa87c5"]);

    let hash = register_package(&t.f, SCRIPT, MANIFEST, VERSION);
    let upgraded = ensure_instance(&t.f, VERSION, 2);
    assert_eq!(upgraded["flow_id"], t.flow);
    assert_eq!(upgraded["previous_version"], 1);
    let writes = t.run(9001);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["withdraw"], true);
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:eta_passed");
    let read = t.host.args("board.read");
    assert_eq!(read[0]["stamp"]["flow_version"], VERSION);
    assert_eq!(read[0]["stamp"]["code_hash"], hash);
}

#[test]
fn waits_on_me_upgrade_rewords_a_missing_item_without_another_wake() {
    let boards = vec![board(OWNER, vec![])];
    let mut t = Test::with_package(boards, V1_SCRIPT, V1_MANIFEST, 1);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];
    let writes = t.run(9000);
    assert_eq!(writes[0]["action"], "wake");
    let before = digest(&writes, "eta_passed");
    assert!(before["body"].as_str().unwrap().contains("decline"));

    register_package(&t.f, SCRIPT, MANIFEST, VERSION);
    ensure_instance(&t.f, VERSION, 2);
    let writes = t.run(9001);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(writes[0]["action"], "silent");
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:eta_passed");
    let after = digest(&writes, "eta_passed");
    assert_eq!(item_ids(after), ["caaa87c5"]);
    assert_eq!(after["data"]["entries"][0]["rule"], "missing_wait_item");
    assert!(!after["body"].as_str().unwrap().contains("decline"));
    assert!(t.run(9002).is_empty());
}

#[test]
fn an_unreadable_board_keeps_its_reminders_and_calls_nothing_missing() {
    let mut late = item("late", "active", 9000);
    late["eta_ms"] = json!(9000);
    let waited_on = item("e21c1804", "pending", 9000);
    let readable = board(OWNER, vec![lane("work", vec![late, waited_on])]);
    let mut t = Test::new(vec![readable.clone()]);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];
    let writes = t.run(9000);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(item_ids(digest(&writes, "eta_passed")), ["late"]);

    // Core leaves out a board that doesn't fit in one reply. What it says about
    // deliveries still counts.
    let mut oversized = parse(include_str!(
        "../../../test-vectors/board-read-v1/oversized-entry.json"
    ))["boards"][0]
        .clone();
    oversized["agent_id"] = json!(OWNER);
    *t.host.boards.lock().unwrap() = vec![oversized];
    *t.host.unsettled.lock().unwrap() = vec![json!({"items":[review_delivery("delivery", 0)]})];
    let writes = t.run(9000 + 3 * HOUR);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    assert_eq!(
        item_ids(digest(&writes, "unreviewed_delivery")),
        ["delivery"]
    );
    assert_eq!(t.result["boards_scanned"], 0);
    assert_eq!(
        t.result["refusals"][0]["message"],
        "board too large to read"
    );

    *t.host.boards.lock().unwrap() = vec![readable];
    let writes = t.run(9000 + 3 * HOUR + 5 * MIN);
    assert!(writes.is_empty(), "nothing changed: {writes:#?}");
}

#[test]
fn waits_on_me_keeps_direct_peer_waits() {
    let own_item = item("e21c1804", "pending", 21_600_200);
    let mut t = Test::new(vec![board(OWNER, vec![lane("work", vec![own_item])])]);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("peer-wait.json"))["reply"].clone()];

    let writes = t.run(21_600_200);
    let reminder = digest(&writes, "eta_passed");
    assert_eq!(item_ids(reminder), ["62968ff2", "ac54ea9d"]);
    assert_eq!(
        reminder["body"],
        concat!(
            "For your items, mark each done or set a new ETA; for peer waits, commit with an item on your own board with an ETA, or decline with the ref shown.\n",
            "- \"Review\": \"Confirm the handoff\" (62968ff2): OTHER waits on you (item on OTHER's board), ETA passed 06:00Z. Commit with an item of your own, or decline with ref item:ag_other/62968ff2.\n",
            "- \"Review\": \"Get a review\" (ac54ea9d): OTHER waits on you (item on OTHER's board), ETA passed 06:00Z. Commit with an item of your own, or decline with ref item:ag_other/ac54ea9d."
        )
    );
}

#[test]
fn eta_passed_overflow_points_to_the_full_list_when_peers_wait() {
    let items = (0..35)
        .map(|n| {
            let mut active = item(&format!("own-{n}"), "active", NOW);
            active["text"] = json!("x".repeat(220));
            active["eta_ms"] = json!(NOW - MIN);
            active
        })
        .collect();
    let mut t = Test::new(vec![board(OWNER, vec![lane("Work", items)])]);

    let writes = t.run(NOW);
    let own = digest(&writes, "eta_passed");
    let more = own["data"]["more_count"].as_u64().unwrap();
    assert!(more > 0);
    assert_eq!(
        own["body"].as_str().unwrap().lines().last().unwrap(),
        format!("and {more} more")
    );

    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("peer-wait.json"))["reply"].clone()];
    let writes = t.run(NOW + MIN);
    let mixed = digest(&writes, "eta_passed");
    let more = mixed["data"]["more_count"].as_u64().unwrap();
    assert!(more > 0);
    let body = mixed["body"].as_str().unwrap();
    assert!(body.contains("OTHER waits on you"));
    assert_eq!(
        body.lines().last().unwrap(),
        format!("and {more} more; board(verb=\"show\", waits_on_me=true) lists every wait on you")
    );
}

#[test]
fn waits_on_me_follows_the_opaque_cursor_and_uses_the_waiters_id_when_unnamed() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let first = parse(waits_vector!("page-1.json"))["reply"].clone();
    let mut second = parse(waits_vector!("page-2.json"));
    let cursor = second["request"]["params"]["cursor"].clone();
    assert_eq!(first["next_cursor"], cursor);
    second["reply"]["items"][1]
        .as_object_mut()
        .unwrap()
        .remove("name");
    let mut no_eta = second["reply"]["items"][0].clone();
    no_eta["item_id"] = json!("no-eta");
    no_eta["eta_ms"] = Value::Null;
    second["reply"]["items"]
        .as_array_mut()
        .unwrap()
        .push(no_eta);
    *t.host.waits.lock().unwrap() = vec![first, second["reply"].clone()];

    assert!(t.run(8999).is_empty());
    let writes = t.run(9000);
    let asks = t.host.args("board.waits_on_me");
    assert_eq!(asks.len(), 2);
    assert!(asks[0].get("cursor").is_none());
    assert_eq!(asks[1]["cursor"], cursor);
    let first = digest(&writes, "eta_passed");
    assert_eq!(item_ids(first), ["caaa87c5"]);
    assert!(first["body"].as_str().unwrap().contains(
        "OTHER waits on your item e21c1804, which wasn't found on your board. Restore it, or tell OTHER it's dropped."
    ));
    assert!(!first["body"].as_str().unwrap().contains("decline"));
    assert_eq!(first["data"]["kind"], "board_nudge");
    assert_eq!(first["data"]["entries"][0]["kind"], "board_nudge");
    assert_eq!(first["data"]["entries"][0]["rule"], "missing_wait_item");
    let writes = t.run(21_600_200);
    assert_eq!(writes.len(), 1, "{writes:#?}");
    let all = digest(&writes, "eta_passed");
    assert_eq!(item_ids(all), ["caaa87c5", "62968ff2", "ac54ea9d"]);
    assert_eq!(all["data"]["entries"][1]["rule"], "eta_passed");
    assert!(all["body"].as_str().unwrap().starts_with(
        "For direct peer waits, commit with an item on your own board with an ETA, or decline with the ref shown. Restore the missing items, or tell the waiting agents they are dropped."
    ));
    assert!(all["body"].as_str().unwrap().contains(
        "ag_other waits on you (item on ag_other's board), ETA passed 06:00Z. Commit with an item of your own, or decline with ref item:ag_other/ac54ea9d."
    ));
    assert_eq!(writes[0]["action"], "wake");
    t.host.waits.lock().unwrap()[1]["items"][0]["waited_ms"] = json!(123_456);
    assert!(t.run(21_600_200 + 5 * MIN).is_empty());

    // The own board is empty, so this dangling item reference still gets a nudge.
    let mut item_wait = parse(waits_vector!("item-wait.json"))["reply"].clone();
    item_wait["items"][0]["name"] = json!("");
    *t.host.waits.lock().unwrap() = vec![item_wait];
    let writes = t.run(21_600_200 + 10 * MIN);
    assert_eq!(writes[0]["action"], "silent");
    let unnamed = digest(&writes, "eta_passed");
    assert_eq!(item_ids(unnamed), ["caaa87c5"]);
    assert!(unnamed["body"].as_str().unwrap().contains(
        "ag_other waits on your item e21c1804, which wasn't found on your board. Restore it, or tell ag_other it's dropped."
    ));
    *t.host.waits.lock().unwrap() = vec![empty_waits()];
    let writes = t.run(21_600_200 + 15 * MIN);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["withdraw"], true);
    assert_eq!(writes[0]["replace_key"], "board_nudge:ag_test:eta_passed");
}

#[test]
fn waits_on_me_caps_reads_without_clearing_the_last_complete_digest() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];
    assert_eq!(t.run(9000).len(), 1);
    *t.host.waits.lock().unwrap() = (1..=17)
        .map(|n| {
            json!({
                "items":[],"next_cursor":format!("page-{n}"),"page_cap":16,
            })
        })
        .collect();
    assert!(t.run(9001).is_empty());
    assert_eq!(t.host.args("board.waits_on_me").len(), 16);
    assert!(
        t.result["waits_on_me_read_error"]
            .as_str()
            .unwrap()
            .contains("exceeded its page limit")
    );
    *t.host.waits.lock().unwrap() = vec![parse(waits_vector!("item-wait.json"))["reply"].clone()];
    assert!(t.run(9002).is_empty());
}

fn owner_work(sample: &str) -> Value {
    let reply = parse(sample);
    let items: Vec<Value> = reply["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|mut item| {
            // Captures name ag_owner; retarget to this run's owner. The
            // agent-stamped reply already lists only its route owner's
            // deliveries, so no filtering is needed.
            item["agent_id"] = json!(OWNER);
            item
        })
        .collect();
    let mut out = json!({"items": items});
    if let Some(cursor) = reply.get("next_cursor") {
        out["next_cursor"] = cursor.clone();
    }
    out
}

fn review_delivery(id: &str, delivered: u64) -> Value {
    json!({"agent_id":OWNER,"item_id":id,"title":id,"delivery":"unmerged",
        "delivered_at_ms":delivered,"blocks":[]})
}

#[test]
fn unreviewed_delivery_joins_wake_at_most_once_every_three_hours() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let later = NOW + 3 * HOUR;
    *t.host.unsettled.lock().unwrap() = vec![json!({"items":[
        review_delivery("first", NOW - 30 * MIN),
        review_delivery("second", NOW - 10 * MIN),
        review_delivery("third", NOW + 10 * MIN),
    ]})];

    let first = t.run(NOW);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["action"], "wake");
    assert_eq!(item_ids(digest(&first, "unreviewed_delivery")), ["first"]);
    let key = &first[0]["replace_key"];
    assert_eq!(key, "board_nudge:ag_test:unreviewed_delivery");

    let second = t.run(NOW + 20 * MIN);
    assert!(second.is_empty(), "join during cooldown sent {second:#?}");
    assert!(t.run(later - 1).is_empty());

    let after_cooldown = t.run(later);
    assert_eq!(after_cooldown.len(), 1);
    assert_eq!(after_cooldown[0]["action"], "wake");
    assert_eq!(after_cooldown[0]["replace_key"], *key);
    assert_eq!(
        item_ids(digest(&after_cooldown, "unreviewed_delivery")),
        ["third", "second", "first"]
    );
    assert!(t.run(later + 3 * HOUR).is_empty());
}

#[test]
fn unreviewed_delivery_cooldown_survives_withdrawing_the_list() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let first = review_delivery("first", NOW - 40 * MIN);
    let second = review_delivery("second", NOW - 30 * MIN);
    *t.host.unsettled.lock().unwrap() = vec![json!({"items":[first, second]})];
    let writes = t.run(NOW);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    let key = &writes[0]["replace_key"];

    *t.host.unsettled.lock().unwrap() = vec![json!({"items":[second]})];
    assert!(t.run(NOW + 5 * MIN).is_empty());

    t.host.unsettled.lock().unwrap().clear();
    let writes = t.run(NOW + 10 * MIN);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["withdraw"], true);
    assert_eq!(writes[0]["replace_key"], *key);
    assert!(t.run(NOW + 15 * MIN).is_empty());

    let third = review_delivery("third", NOW - 10 * MIN);
    *t.host.unsettled.lock().unwrap() = vec![json!({"items":[third]})];
    assert!(t.run(NOW + 20 * MIN).is_empty());
    let writes = t.run(NOW + 3 * HOUR);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0]["action"], "wake");
    assert_eq!(writes[0]["replace_key"], *key);
    assert_eq!(item_ids(digest(&writes, "unreviewed_delivery")), ["third"]);
}

#[test]
fn unreviewed_delivery_digest_shows_only_the_ten_newest() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let items = [3, 11, 5, 0, 7, 2, 6, 4, 10, 8, 1, 9]
        .map(|n| review_delivery(&format!("delivery-{n}"), NOW - (30 + n) * MIN));
    *t.host.unsettled.lock().unwrap() = vec![json!({"items":items})];

    let writes = t.run(NOW);
    let entry = digest(&writes, "unreviewed_delivery");
    assert_eq!(entry["title"], "12 deliveries are waiting for review.");
    assert_eq!(entry["data"]["total_count"], 12);
    assert_eq!(entry["data"]["more_count"], 2);
    assert_eq!(
        item_ids(entry),
        (0..10).map(|n| format!("delivery-{n}")).collect::<Vec<_>>()
    );
    let lines: Vec<_> = entry["body"].as_str().unwrap().lines().collect();
    assert_eq!(lines.len(), 12);
    for (n, line) in lines[1..11].iter().enumerate() {
        assert_eq!(
            *line,
            format!(
                "- \"delivery-{n}\" (delivery-{n}): delivered {} min ago, unmerged",
                30 + n
            )
        );
    }
    assert_eq!(lines[11], "and 2 more waiting for review");
}

#[test]
fn owner_deliveries_follow_empty_pages_and_keep_review_and_settlement_thresholds() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let mut merged = owner_work(unsettled_vector!("reply-merged-blocked.json"));
    let mut unreviewed = owner_work(unsettled_vector!("reply-agent-stamped.json"));
    // Retarget the capture clock to this test's timeline so the 30-minute
    // review threshold shares one `now` with the merged settlement threshold;
    // the sample's own delivered_at_ms is 5000.
    unreviewed["items"][0]["delivered_at_ms"] = json!(9_200_000);
    let delivered = unreviewed["items"][0]["delivered_at_ms"].as_u64().unwrap();
    let review = delivered + 30 * MIN;
    merged["next_cursor"] = json!("short-page");
    *t.host.unsettled.lock().unwrap() = vec![
        json!({"items":[],"next_cursor":"empty-page"}),
        merged,
        unreviewed,
    ];
    assert!(t.run(review - 1).is_empty());
    let writes = t.run(review);
    let args = t.host.args("work.unsettled");
    assert_eq!(args.len(), 3);
    assert!(args[0].get("cursor").is_none());
    assert_eq!(args[1]["cursor"], "empty-page");
    assert_eq!(args[2]["cursor"], "short-page");
    assert_eq!(writes.len(), 1);
    let entry = digest(&writes, "unreviewed_delivery");
    assert_eq!(entry["title"], "1 delivery is waiting for review.");
    assert_eq!(item_ids(entry), ["wi_owner"]);
    assert!(
        entry["body"]
            .as_str()
            .unwrap()
            .contains("delivered 30 min ago, not known merged (unknown)")
    );
    assert!(t.run(review + 20 * MIN - 2).is_empty());
    let writes = t.run(review + 20 * MIN - 1);
    let entry = digest(&writes, "unsettled_merged");
    assert_eq!(
        entry["title"],
        "1 merged delivery is waiting to be settled."
    );
    assert_eq!(item_ids(entry), ["wi_merged_slice"]);
    assert!(
        entry["body"]
            .as_str()
            .unwrap()
            .contains("merged into main, unsettled 20 min")
    );
    assert!(t.run(review + 25 * MIN).is_empty());
}

#[test]
fn agent_stamped_empty_page_with_cursor_is_followed() {
    let mut t = Test::new(vec![board(OWNER, vec![])]);
    let mut delivery = owner_work(unsettled_vector!("reply-agent-stamped.json"));
    // The server already filters to the route owner's deliveries; an
    // ownerless item and another agent's delivery must still be left out if
    // they ever appear.
    let mut other = delivery["items"][0].clone();
    other["agent_id"] = json!("ag_other");
    other["item_id"] = json!("wi_other");
    let mut ownerless = delivery["items"][0].clone();
    ownerless["agent_id"] = Value::Null;
    ownerless["item_id"] = json!("wi_ownerless");
    delivery["items"]
        .as_array_mut()
        .unwrap()
        .extend([other, ownerless]);
    let delivered = delivery["items"][0]["delivered_at_ms"].as_u64().unwrap();
    let review = delivered + 30 * MIN;
    *t.host.unsettled.lock().unwrap() =
        vec![json!({"items":[],"next_cursor":"empty-page"}), delivery];
    assert!(t.run(review - 1).is_empty());
    let writes = t.run(review);
    // An empty page can still carry next_cursor: the filter runs after page
    // selection, so the flow must follow the cursor to the delivery.
    let args = t.host.args("work.unsettled");
    assert_eq!(args.len(), 2);
    assert!(args[0].get("cursor").is_none());
    assert_eq!(args[1]["cursor"], "empty-page");
    assert_eq!(t.result["unsettled_scanned"].as_u64().unwrap(), 3);
    assert_eq!(t.result["skipped_unsettled_unowned"].as_u64().unwrap(), 1);
    assert_eq!(writes.len(), 1);
    let entry = digest(&writes, "unreviewed_delivery");
    assert_eq!(entry["title"], "1 delivery is waiting for review.");
    assert_eq!(item_ids(entry), ["wi_owner"]);
    assert!(
        entry["body"]
            .as_str()
            .unwrap()
            .contains("delivered 30 min ago, not known merged (unknown)")
    );
}
